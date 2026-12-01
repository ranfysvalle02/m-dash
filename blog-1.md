# The Live Layer: Running Multiplayer on MongoDB Change Streams and Zero Redis

*14 min read*

Multiplayer prototypes have never been cheaper to assemble—or faster to collapse once two strangers join the same room. Teams stitch together a managed auth service, a Redis pub/sub cluster, a presence cache, and a handful of optimistic REST endpoints to ship a playable weekend demo, then spend the next six months debugging torn lobbies, ghost players, and split-brain state whenever a socket drops.

Every game that grows past single-player discovers it actually needs **two distinct backends**, and trying to force one engine to impersonate the other is where systems rot.

## Two Shapes of State, Two Distinct Jobs

Everything clicks when each layer respects its boundary.

The first backend owns **durable identity and personal state**: sign-up, login, save slots, unlocked cosmetics, and app-wide catalogs. That is **m-stash**'s job. A save file belongs to one player, changes deliberately, and must survive years of refreshes with strict server-enforced ownership.

The moment two players share a screen, a second category of state appears that behaves nothing like a save file:

- A leaderboard rank shifts hundreds of times a minute across thousands of contenders.
- A four-seat room fills under concurrent matchmaking, migrates its host mid-session, and vanishes ninety seconds later.
- A chat message matters right now and becomes dead weight tomorrow.
- A kicked player must lose channel access immediately—not whenever their client feels like honoring a UI prompt.

This is **live state**: contested, ordered, high-frequency, and ephemeral. Cramming live rooms and optimistic concurrency loops into an ownership store pollutes the identity layer. Reaching for the opposite extreme—bolting on Redis for pub/sub, a second Redis for presence TTLs, a message broker for cross-node fan-out, and glue workers to reconcile memory with disk—multiplies your failure modes before you have a hundred players.

**m-dash** takes a sharper bet: one Rust binary (`axum` + `tokio` + the official MongoDB driver) that uses the MongoDB replica set you already run as both the atomic referee and the real-time backplane. **No Redis. No sidecar broker. No duplicated state.**

## Two Change Streams, Thousands of Sockets

The naive way to build real-time fan-out on a database is to open a listener per connected user. Ten thousand concurrent players turns into ten thousand database cursors, starving connection pools and melting the primary.

m-dash opens **two MongoDB change streams per process**, no matter how many players are connected: a *rooms* feed and an *activity* feed covering `scores`, `messages`, `presence`, `signals`, and `ephemeral`, plus two low-volume control collections every node caches (`room_hooks` and `profiles`). Every mutation fans out in memory through an internal `Hub`.

Inside the `Hub`, subscriptions live in concurrent maps keyed by `(appId, channel)`. Each connected WebSocket or Server-Sent Events (SSE) consumer owns a bounded queue (`mpsc::channel(256)`). When a score lands or a room mutates, the single watcher first asks whether *any local socket cares* about that channel. If none does, it moves on without sanitizing or serializing anything. Otherwise it strips internal storage fields (`expiresAt`, `instanceId`, `appPk`), serializes the frame **once**, and hands every subscriber a reference-counted pointer to the same bytes:

- **The watcher never waits on a slow client.** If a browser tab background-throttles and fills its 256-frame buffer, non-critical frames shed at the edge rather than stalling the change-stream reader that feeds everyone else.
- **Per-node cost tracks local players, not global traffic.** Delivering a 9 KB room update to 64 sockets costs roughly 45–65 µs on one core: one serialization and 64 reference-count bumps, after which the WebSocket writer sends the shared bytes without copying them.
- **Horizontal scale requires zero new infrastructure.** Run three `m-dash` instances behind a load balancer against the same replica set. Players connected to `dash-a` and `dash-b` share rooms, chat, presence, and WebRTC signaling without sticky sessions, because every node can see every committed mutation. But no node *has* to.

## Let the Data Model Do the Routing

A change stream that sees everything turns every node into a reader of the entire cluster's write volume. Ten nodes means ten copies of every room update decoded, and, with `updateLookup`, ten extra reads of the room document per write. Interest-gating inside the process saves the serialization but not the database work.

m-dash moves the routing decision into MongoDB by making each document's `_id` its address:

| Collection | `_id` |
| --- | --- |
| `rooms` | `{appId}:r:{code}` |
| `presence` | `{appId}:p:{uid}` |
| `scores` | `{appId}:b:{board}:{period}:{uid}` |

That one choice unlocks the rest. `documentKey._id` is on every change event (inserts, updates, *and* deletes) and MongoDB evaluates predicates on it inside the oplog scan itself, before it fetches any post-image or runs `updateLookup`. A change stream `explain` on MongoDB 8 shows a range like `{ documentKey._id: { $gte: "app:r:", $lt: "app:r;" } }` rewritten into `o2._id` predicates on `local.oplog.rs`, with the lookup stages behind it. So each node's stream filter is simply the set of rooms, boards, and apps its own players watch: exact room ids, board prefixes, app ranges. Another app's traffic, or another node's rooms, costs this node nothing: no read, no network byte, no decode. In the integration suite, two nodes share one database; twenty room writes reach the node whose player watches the room, and exactly zero reach the other.

Interest changes constantly, so the filter has to change without dropping a frame. When a channel gains its first local subscriber, the hub records the stream position at that instant. The feed then reopens with the widened filter, resuming *from that recorded position*, so events the narrower filter skipped are replayed. Events the old stream already delivered are recognized by resume-token id and skipped. MongoDB refuses to resume after an event the new filter would exclude, so every rebuilt pipeline also matches the resume event's own `documentKey`. A test writes to a room in the window between subscribing and rebuilding, and asserts every event arrives exactly once and in order. Mutating either the replay or the dedupe makes it fail.

The same idea removes the noisiest writes in any multiplayer backend. Presence is a lease, renewed every few seconds by every player. m-dash writes it with a pipeline update that bumps a `rev` field *only* when something visible changes (status, room, name, or meta). The oplog records only changed fields, so a pure renewal's delta has no `rev`, and the activity feed drops it before any lookup. A heartbeat costs one write and zero fan-out, anywhere. When a lease finally expires, the TTL delete carries no document, but the `_id` alone says which app and player went `offline`.

Player profiles ride the same rails. A player's card (display name, generated avatar) lives at `{appId}:u:{uid}`, and avatars are tiny codes like `"orbit:3f9a1c2b"` that the browser draws locally, never URLs. Renaming yourself is one write to the card plus one write each to your open rooms, your presence lease, and your leaderboard rows. Every one of those is an ordinary change event that the existing filters already route, so everyone watching your room or your board sees the new name through subscriptions they already have. No separate profile pub/sub, no fan-out code, and nothing to keep in sync.

Rooms get one more upgrade for free. `rooms` already stores change-stream pre-images to detect kicks, so the rooms feed asks for *post-images*: the stored pre-image plus the oplog delta, exactly as of that event. `updateLookup` returns whatever the document looks like when the lookup runs, so a lagging consumer sees the newest version repeated. Post-images mean every `room.updated` carries its own `stateVersion`, in order, with no extra read.

## Settling Contention Inside the Document Engine

Real-time multiplayer fails in the microseconds between reading state and writing it back. Rather than serializing turns through single-node memory locks—which break the instant you run a second server—`m-dash` pushes every contested decision into single-document atomic operations in MongoDB.

**Capacity-safe matchmaking without overfill.** Joining a room or entering `quick-match` executes as one `findOneAndUpdate` guarded by `$expr`:

```javascript
db.rooms.findOneAndUpdate(
  {
    appId,
    visibility: "public",
    status: "open",
    mode: "duel",
    "members.userId": { $ne: uid },
    $expr: { $lt: ["$memberCount", "$maxPlayers"] }
  },
  {
    $push: { members: memberDoc },
    $inc: { memberCount: 1 },
    $set: { updatedAt: now, expiresAt: nextExpiry }
  },
  { sort: { createdAt: 1 }, returnDocument: "after" }
)
```

Twenty concurrent players racing into two-seat `duel` queues never overfill a room and never duplicate a seat. Capacity verification and seat allocation happen in the same WiredTiger document lock; if no open room matches, `m-dash` atomically provisions a new room with the caller as `hostId`.

**Aggregation-pipeline host migration.** Leaving a room is notoriously bug-prone when two players disconnect at once. `m-dash` runs room departures as a single aggregation-pipeline update: filter `members` to remove the departing `uid`, recompute `memberCount` from `$size`, promote `members[0].userId` to `hostId` if seats remain, or flip `status` to `"closed"` with a 60-second reaper TTL when the room empties. No orphaned rooms, no phantom hosts.

**Optimistic Compare-And-Swap (CAS) room state.** Shared match state carries a monotonic `stateVersion`. Every `PUT /v1/rooms/{code}/state` (or WebSocket `room.state` frame) includes `ifVersion`. The update matches `{ appId, code, stateVersion: ifVersion }` and increments `stateVersion` atomically. A writer working off stale state receives an immediate `409 Conflict` carrying the authoritative `state` and `stateVersion` so it can reconcile cleanly instead of silently overwriting a peer's move.

**Read-free leaderboard writes.** Score submissions never read the current high score into application memory. Depending on board configuration, `m-dash` executes an atomic `$max` (high score), `$min` (speedrun time), `$inc` (cumulative XP), or `$set` upsert keyed by `(appId, board, period, userId)`. Period keys (`2026-11-30`, true ISO-8601 weeks like `2026-W49`, or `2026-11`) pair with a TTL index on `expiresAt`, so seasonal ladders rotate and garbage-collect themselves without cron jobs.

## Enforcing Boundaries on the Wire

Transport protocols are where real-time systems usually cut corners. `m-dash` enforces four rules across WebSockets, SSE, and WebRTC:

1. **Credentials never touch URLs.** Browser `WebSocket` and `EventSource` APIs cannot attach custom `Authorization` headers during the initial handshake, tempting teams to stuff bearer tokens into query strings where reverse proxies and access logs record them forever. `m-dash` refuses that shortcut: WebSockets authenticate via a mandatory first JSON frame (`{ op: "auth", app, token }`) within five seconds of connect, and SSE streams exchange a bearer-authenticated `POST /v1/live/ticket` call for a 30-second, single-use opaque ticket.
2. **Server-enforced kick eviction via pre-images.** When a room host kicks a disruptive player, polite UI notifications aren't enough—a modified client will simply ignore them. `m-dash` enables `changeStreamPreAndPostImages` on the `rooms` collection. When membership shrinks, the change-stream watcher diffs `fullDocumentBeforeChange` against `fullDocument`, immediately strips `room:{code}` from every active connection owned by the evicted `uid`, and emits `room.removed`. Subsequent room broadcasts from that socket fail with `403 Forbidden`.
3. **Bounded `Last-Event-ID` replay.** Every SSE payload carries the change stream's serialized resume token as its `id:`. Each channel with live subscribers retains a bounded ring buffer (`128` events), evicted five minutes after its last subscriber leaves so memory never grows with the number of rooms ever played. Reconnecting clients present `Last-Event-ID` on a fresh ticket to replay missed frames in order—or receive an explicit `resync` control event if their cursor aged out of the buffer.
4. **Keep 60 Hz physics off the database.** Databases coordinate turns, lobbies, chat, and scores; they are not frame-by-frame physics relays. For 30–60 Hz positions, inputs, or voice, `m-dash` provides authenticated `rtc.signal` routing (`offer`, `answer`, `ice`) scoped strictly to fellow room members so peers can open a direct WebRTC DataChannel while `m-dash` steps out of the hot loop.

## Authoritative Rooms Without Deploying a Game Server

Optimistic Compare-And-Swap (`writePolicy: "any"` or `"host"`) is ideal when peers cooperate, and useless the moment a competitive game meets devtools. If a browser client can call `PUT /v1/rooms/{code}/state` with `{ "winner": "me" }`, rules exist only by polite agreement.

Traditionally, moving rules off the client meant standing up a fleet of custom stateful game servers per title—destroying the multi-tenant simplicity we just earned. **`m-dash` closes that gap two ways, and neither needs a game server.**

The first runs the rules inside MongoDB itself. A creator writes a JSON rulebook (each action's parameters, `require` checks, and `set` steps as aggregation expressions over `$state`) or picks a built-in one (`tic-tac-toe`, `sealed-rps`, `blackjack`, `dice-race`). Every move compiles to a single `findOneAndUpdate`: the checks become the filter's `$expr`, the state changes become an update pipeline, client parameters enter only as `$literal`, and shuffles and dice use `$rand`. MongoDB evaluates the rules and writes the result in one atomic operation, so two racing moves can't both apply, and the Blackjack dealer is literally the database. [RULES.md](./RULES.md) covers the format.

The second, for logic aggregation expressions can't express, **embeds `wasmtime` directly inside the room mutation loop.** A creator attaches a WebAssembly referee module—either human-readable `.wat` edited live in **m-dash Studio** or a compiled `.wasm` binary from Rust, Zig, C, or AssemblyScript—to any room mode (`PUT /v1/rooms/modes/{mode}/hook`). From that instant, four invariants lock into place:

- **Clients submit intentions, never outcomes.** When `enforcePolicy: true` (the default), every room created in that mode is stamped with `writePolicy: "wasm"` and seeded *only* from the hook's server-side `initialState` (or `{}` when none is set)—a client-supplied starting blob is discarded, so nobody can open a room they've already won. Direct `PUT /v1/rooms/{code}/state` calls fail with `403 Forbidden`, quick-match never pairs players into older unrefereed rooms of that mode, and actions against such rooms are refused. Clients can only call `POST /v1/rooms/{code}/action` or WebSocket `room.action`.
- **Capability-free sandboxing.** Each action instantiates the module against a bare `wasmtime::Linker` with **zero WASI**—no sockets, no filesystem, no environment variables, no system clock. The guest sees only `"mdash"` buffer and state helpers (`caller_seat`, `member_count`, `read_input`, `set_output`, `board_get`, `board_set`, `secret_*`, `private_*`, `random_u32`, `reject`), bounded by a `2 MB` `StoreLimits` linear-memory ceiling, a `256 KB` call stack, and a strict instruction fuel budget (`MDASH_WASM_FUEL`, `1,000,000` instructions by default). A runaway loop traps with `422 wasm_fuel_exhausted` (`mdash_wasm_traps_total`) once the budget is spent.
- **Referees never run on the async workers.** Compilation and execution happen on Tokio's blocking thread pool behind a bounded executor (`MDASH_WASM_CONCURRENCY`, CPU count by default). A heavy hook queues for a slot—or returns `503 wasm_busy` after five seconds—instead of stalling the workers that serve chat, scores, and every other room.
- **Hidden information is enforced at the wire.** `state.secret` is visible only to the referee (or, in `host` rooms, the host), and `state.private` is keyed by player `uid` so each player receives only their own entry. That projection runs on every outbound path: HTTP responses, per-subscriber WebSocket and SSE fan-out, and `Last-Event-ID` replay. Keying by `uid` instead of seat index matters, because seat indices shift when someone leaves and would silently hand one player's hand to another. A per-action server-seeded `random_u32` covers shuffles and dice.

Each uploaded module is compiled once, import-checked against the host API, and cached by SHA-256 as a pre-linked `InstancePre`. An action then only claims a warm slot from wasmtime's pooling allocator, so a cached Tic-Tac-Toe move runs in roughly 10 µs on one laptop core, on the order of 100,000 referee decisions per second per core. Every node's activity feed always watches `room_hooks`, whatever its players' interest, so deploying a referee in Studio invalidates stale mode metadata on every `m-dash` replica. A 90-line WAT referee validates turn order, checks board bounds, computes win conditions, and commits through the same `stateVersion` CAS loop and Change Stream fan-out as every other room write.

Same-room actions on one node queue on an in-process FIFO lane rather than racing each other into the CAS and re-running the referee on a stale version. Lanes are an optimization, not a correctness mechanism: two nodes acting on one room are still settled by `stateVersion`, so routing never has to be sticky.

## The Operational Taxes We Chose to Pay

Every architecture has a bill. Naming the trade-offs upfront is what separates an operable system from a benchmark slide.

**Oplog retention under burst load.** Because real-time fan-out rides MongoDB's change stream, a severe traffic spike or downstream stall that lags the watcher past the cluster's oplog retention window triggers `ChangeStreamHistoryLost`. `m-dash` cannot invent events the oplog already aged out. Instead of hiding the gap, it drops the stale resume token, reopens the stream at the present, increments `mdash_changestream_resets_total`, marks `/readyz` unhealthy during recovery, and broadcasts `resync` to connected clients so games re-fetch authoritative state. Operators run this safely by sizing oplog retention hours for peak burst throughput and alerting on the reset counter.

**Pre-image write amplification.** Recording `fullDocumentBeforeChange` writes prior document snapshots into MongoDB's internal pre-image storage on mutations. Enabling it database-wide would punish high-volume collections like `scores` and `messages`. `m-dash` restricts `changeStreamPreAndPostImages` exclusively to `rooms`, where documents stay capped at `32 KB` and aggressive sliding TTLs purge idle and closed rooms automatically.

**Linear rank counting at massive scale.** Computing an exact 1-based player rank uses a compound index count (`{ appId: 1, board: 1, period: 1, score: -1, updatedAt: 1 }`). Index-only scans stay fast into tens of thousands of contenders per period, but degrade linearly (`O(rank)`) once a single leaderboard period crosses hundreds of thousands of active players. When a title hits that scale, bucketed histogram trees belong on top; building them before product-market fit is premature complexity.

**Ephemeral cross-node writes.** Unpersisted room relays (`room.broadcast` for cursors or emotes) cross `m-dash` instances via a 5-second TTL `ephemeral` collection so rooms never require sticky load-balancer routing. That buys stateless horizontal scaling at the cost of one small write per broadcast, bounded by per-user token-bucket rate limits (`20` broadcasts/sec).

**Cold JIT compilation and request-driven execution.** Compiling an uploaded WebAssembly module through Cranelift takes milliseconds of CPU work, paid once per module per node and then cached by SHA-256. Referee throughput per node is bounded by cores (`MDASH_WASM_CONCURRENCY`), but referees are pure functions of `(state, action)` that keep nothing in process memory, so throughput scales linearly with replicas and no room is pinned to a node. Hooks execute in response to player actions rather than running background 60 Hz simulation loops, which keeps idle rooms free in CPU and memory.

**Filters are rebuilt, not streamed.** A node's change-stream filter changes by reopening the cursor, at most every 150 ms by default, and it widens from exact rooms to whole apps once it would exceed 5,000 keys. A brand-new subscription's first events can therefore arrive a rebuild interval late (never lost), and a node hosting tens of thousands of rooms reads its apps' full room traffic. Routing players by room code at the load balancer keeps every node's room set small and exact. The routing `_id`s are also ready-made shard keys for the day one replica set's write throughput is the limit.

The bill is measurable. In the repository's three-node load test (300 WebSockets, 2,400 room writes, one laptop running every node plus MongoDB), room-affinity placement delivered all 9,600 frames exactly once and in order, with a 12 ms median from HTTP write to socket. Each node read about half the cluster's change events. The p95 rose to about 90 ms because late joiners forced filter rebuilds in the middle of the burst. That test also caught a real bug: stacked rebuilds could rewind past events an earlier replay had already deduplicated. That is exactly the kind of failure a design like this has to prove it doesn't have, rather than assume.

**Hidden state costs one splice per private viewer.** Rooms with `secret` or `private` keys serialize the public body once around a random placeholder and splice each viewer's own entry into the bytes; viewers with no private entry share a single frame. Delivering such an update to 64 players takes about 130 µs, down from 3.4 ms when every viewer got a separately projected JSON tree.

## Where This Goes Next

Today, `m-dash` ships the full real-time runtime, **game rules that run inside MongoDB** and **sandboxed `wasmtime` room referees**, both with hidden-information projection and simulators inside **m-dash Studio** (`/studio`), and a zero-build `<script>` embed (`/mdash-embed.js`) that exposes framework-neutral `window.mStash` and `window.mDash` globals across plain HTML, TypeScript, React, and Vue. A creator signs in, mints a game `pk_`, picks built-in rules or deploys a rulebook, downloads a tailored `integration.md` for their AI coding assistant, and ships a cheat-resistant multiplayer game in minutes.

With authoritative turns and sealed state live, the next horizon compounds straight on top: **scheduled room timers** so turn clocks can advance without waiting on a client packet, **referee-driven leaderboard awards** so a finished match writes its result without a trusted worker, **skill-bucketed matchmaking policies**, and **prompt-to-referee synthesis** inside Studio where describing a game's rules compiles and simulates the referee automatically.

Production backends rarely fail for lack of a clever client wrapper. They fail at the seams between duplicated stores. Keeping live coordination atomic, sandboxed, and honest about its operational costs leaves creators free to focus on the only thing players actually care about: whether the game is fun.

---

### Appendix: Change-Stream Backpressure, Pre-Image Eviction, and WASM Isolation

Under concurrent room churn, `m-dash` separates **ingestion liveness**, **client delivery speed**, and **untrusted rule execution**:

- **Two readers, non-blocking dispatch:** `stream.rs` runs the rooms feed with `FullDocumentType::Required` post-images plus `WhenAvailable` pre-images, and the activity feed with `UpdateLookup`. Each reads with `next_if_any` and a 100 ms `maxAwaitTimeMS`, so the watcher always knows its exact resume position. Dispatch iterates `DashMap` shards and calls `try_send` on each connection's bounded 256-slot channel so slow sockets shed frames at the edge without stalling either cursor.
- **Routing in the pipeline:** `routing.rs` turns `(appId, channel)` interest into `$match` stages. The first stage only references `ns`, `operationType`, and `documentKey`, so it runs in the oplog scan. Presence renewals are dropped on `updateDescription` before any lookup, and insert-only collections are matched on `fullDocument` fields. A final `$unset` strips `updateDescription` and the pre-image's game state, since dispatch never reads them.
- **Immediate subscription revocation:** Before emitting `room.updated` or `room.closed`, `dispatch_change_event` diffs member `userId` sets between pre- and post-images. Any removed `uid` has all active connection IDs in `user_conns[(appId, uid)]` unsubscribed from `room:{code}` in memory before the next frame can route.
- **Fuel- and memory-bounded `Store` per action:** `wasm.rs` instantiates a cached `InstancePre` into a fresh `wasmtime::Store` per invocation, drawn from a pooling allocator sized to twice the executor's permits, with `StoreLimitsBuilder::new().memory_size(2 * 1024 * 1024).instances(1)` and `store.set_fuel(MDASH_WASM_FUEL)`. It runs inside `spawn_blocking` after acquiring an executor permit and exports `mdash_wasm_executions_total`, `mdash_wasm_rejections_total`, and `mdash_wasm_traps_total`.
- **Spliced per-viewer frames in the hub:** `projection::split_room_wire` replaces `state.private` with a random 128-bit sentinel and serializes the public body once; `Hub::publish_spliced` splits the bytes at the sentinel and memoizes one frame per private viewer (`prefix + {uid: entry} + suffix`). If the sentinel is ever missing, the event fails closed. The replay ring stores the split event so `Last-Event-ID` reconnects re-splice the viewer's own frame.
- **Self-cleaning connections:** an SSE stream's connection slot and subscriptions are released by a drop guard owned by the stream itself, so a closed browser tab frees its slot immediately instead of locking the player out at the five-connection cap.

### Further Reading

- **[MongoDB Manual: Change Streams](https://www.mongodb.com/docs/manual/changeStreams/)** — Details oplog-backed event ordering, resume tokens, and recovery semantics when resume history ages out.
- **[MongoDB Manual: Change Streams with Document Pre- and Post-Images](https://www.mongodb.com/docs/manual/changeStreams/#change-streams-with-document-pre--and-post-images)** — Covers `changeStreamPreAndPostImages` collection configuration, storage trade-offs, and retention behavior.
- **[Wasmtime Guide: Security and Deterministic Fuel Metering](https://docs.wasmtime.dev/security.html)** — Documents Cranelift sandboxing guarantees, linear-memory `StoreLimits`, and instruction fuel enforcement for untrusted guest modules.
- **[WHATWG HTML Standard: Server-Sent Events](https://html.spec.whatwg.org/multipage/server-sent-events.html)** — Specifies the `EventSource` wire format and `Last-Event-ID` reconnection contract.
- **[RFC 8829: JavaScript Session Establishment Protocol (JSEP)](https://datatracker.ietf.org/doc/html/rfc8829)** — Explains the offer/answer/ICE signaling lifecycle `m-dash` relays to bootstrap peer-to-peer WebRTC DataChannels.
- **[Tokio Documentation: Bounded Channels and Backpressure](https://tokio.rs/tokio/tutorial/channels)** — Walks through bounded `mpsc` queue design for isolating slow network consumers from shared producers.
