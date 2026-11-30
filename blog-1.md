# The Live Layer: Running Multiplayer on One Change Stream and Zero Redis

*7 min read*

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

## One Change Stream, Thousands of Sockets

The naive way to build real-time fan-out on a database is to open a listener per connected user. Ten thousand concurrent players turns into ten thousand database cursors, starving connection pools and melting the primary.

m-dash opens **exactly one MongoDB Change Stream per process**, scoped to its operational collections (`rooms`, `scores`, `messages`, `presence`, `signals`, and `ephemeral`), and fans every mutation out in memory through an internal `Hub`.

Inside the `Hub`, subscriptions live in concurrent maps keyed by `(appId, channel)`. Each connected WebSocket or Server-Sent Events (SSE) consumer owns a bounded queue (`mpsc::channel(256)`). When a score lands or a room mutates, the single watcher classifies the document once, strips internal storage fields (`expiresAt`, `instanceId`, `appPk`), and pushes the wire frame into each subscriber's queue without blocking:

- **The watcher never waits on a slow client.** If a browser tab background-throttles and fills its 256-frame buffer, non-critical frames shed at the edge rather than stalling the change-stream reader that feeds everyone else.
- **Horizontal scale requires zero new infrastructure.** Run three `m-dash` instances behind a load balancer against the same replica set and all three observe every committed mutation on their own single stream. Players connected to `dash-a` and `dash-b` share rooms, chat, presence, and WebRTC signaling without sticky sessions.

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
3. **Bounded `Last-Event-ID` replay.** Every SSE payload carries the change stream's serialized resume token as its `id:`. Each active channel retains a bounded ring buffer (`256` events). Reconnecting clients present `Last-Event-ID` on a fresh ticket to replay missed frames in order—or receive an explicit `resync` control event if their cursor aged out of the buffer.
4. **Keep 60 Hz physics off the database.** Databases coordinate turns, lobbies, chat, and scores; they are not frame-by-frame physics relays. For 30–60 Hz positions, inputs, or voice, `m-dash` provides authenticated `rtc.signal` routing (`offer`, `answer`, `ice`) scoped strictly to fellow room members so peers can open a direct WebRTC DataChannel while `m-dash` steps out of the hot loop.

## The Operational Taxes We Chose to Pay

Every architecture has a bill. Naming the trade-offs upfront is what separates an operable system from a benchmark slide.

**Oplog retention under burst load.** Because real-time fan-out rides MongoDB's change stream, a severe traffic spike or downstream stall that lags the watcher past the cluster's oplog retention window triggers `ChangeStreamHistoryLost`. `m-dash` cannot invent events the oplog already aged out. Instead of hiding the gap, it drops the stale resume token, reopens the stream at the present, increments `mdash_changestream_resets_total`, marks `/readyz` unhealthy during recovery, and broadcasts `resync` to connected clients so games re-fetch authoritative state. Operators run this safely by sizing oplog retention hours for peak burst throughput and alerting on the reset counter.

**Pre-image write amplification.** Recording `fullDocumentBeforeChange` writes prior document snapshots into MongoDB's internal pre-image storage on mutations. Enabling it database-wide would punish high-volume collections like `scores` and `messages`. `m-dash` restricts `changeStreamPreAndPostImages` exclusively to `rooms`, where documents stay capped at `32 KB` and aggressive sliding TTLs purge idle and closed rooms automatically.

**Linear rank counting at massive scale.** Computing an exact 1-based player rank uses a compound index count (`{ appId: 1, board: 1, period: 1, score: -1, updatedAt: 1 }`). Index-only scans stay fast into tens of thousands of contenders per period, but degrade linearly (`O(rank)`) once a single leaderboard period crosses hundreds of thousands of active players. When a title hits that scale, bucketed histogram trees belong on top; building them before product-market fit is premature complexity.

**Ephemeral cross-node writes.** Unpersisted room relays (`room.broadcast` for cursors or emotes) cross `m-dash` instances via a 5-second TTL `ephemeral` collection so rooms never require sticky load-balancer routing. That buys stateless horizontal scaling at the cost of one small write per broadcast, bounded by per-user token-bucket rate limits (`20` broadcasts/sec).

## Where This Goes Next

Today, `m-dash` pairs its Rust runtime with **m-dash Studio** (`/studio`) and a zero-build `<script>` embed (`/mdash-embed.js`) that exposes framework-neutral `window.mStash` and `window.mDash` globals across plain HTML, TypeScript, React, and Vue. A creator signs in, mints a game `pk_`, downloads a tailored `integration.md` for their AI coding assistant, and ships a working multiplayer loop in minutes.

The foundation is deliberately shaped for the next horizon: **vibecoding authoritative multiplayer games end to end**. Adding sandboxed WebAssembly room hooks (`wasmtime`) with zero network or database capabilities will let creators—or AI agents—upload deterministic turn validators and hidden-information rules (fog-of-war, deck shuffles, legal chess moves) that run server-side inside `m-dash` without deploying custom infrastructure. Declarative state schemas, skill-bucketed matchmaking policies, and automated durable-to-live season archival into `m-stash` compound cleanly on the exact same spine.

Production backends rarely fail for lack of a clever client wrapper. They fail at the seams between duplicated stores. Keeping live coordination atomic, bounded, and honest about its operational costs leaves creators free to focus on the only thing players actually care about: whether the game is fun.

---

### Appendix: Change-Stream Backpressure and Eviction Mechanics

Under concurrent room churn, `m-dash` separates **ingestion liveness** from **client delivery speed**:

- **Single reader, non-blocking dispatch:** `stream.rs` awaits `Database::watch()` with `FullDocumentType::UpdateLookup` and `FullDocumentBeforeChangeType::WhenAvailable`. Dispatch iterates `DashMap` shards and calls `try_send` on each connection's bounded 256-slot channel; slow sockets increment `mdash_frames_dropped_slow_consumer_total` without applying backpressure to the MongoDB cursor.
- **Immediate subscription revocation:** Before emitting `room.updated` or `room.closed`, `dispatch_change_event` diffs member `userId` sets between pre- and post-images. Any removed `uid` has all active connection IDs in `user_conns[(appId, uid)]` unsubscribed from `room:{code}` in memory before the next frame can route.

### Further Reading

- **[MongoDB Manual: Change Streams](https://www.mongodb.com/docs/manual/changeStreams/)** — Details oplog-backed event ordering, resume tokens, and recovery semantics when resume history ages out.
- **[MongoDB Manual: Change Streams with Document Pre- and Post-Images](https://www.mongodb.com/docs/manual/changeStreams/#change-streams-with-document-pre--and-post-images)** — Covers `changeStreamPreAndPostImages` collection configuration, storage trade-offs, and retention behavior.
- **[WHATWG HTML Standard: Server-Sent Events](https://html.spec.whatwg.org/multipage/server-sent-events.html)** — Specifies the `EventSource` wire format and `Last-Event-ID` reconnection contract.
- **[RFC 8829: JavaScript Session Establishment Protocol (JSEP)](https://datatracker.ietf.org/doc/html/rfc8829)** — Explains the offer/answer/ICE signaling lifecycle `m-dash` relays to bootstrap peer-to-peer WebRTC DataChannels.
- **[Tokio Documentation: Bounded Channels and Backpressure](https://tokio.rs/tokio/tutorial/channels)** — Walks through bounded `mpsc` queue design for isolating slow network consumers from shared producers.
