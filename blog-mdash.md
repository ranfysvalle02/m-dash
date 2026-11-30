# The Live Layer

### How m-dash runs leaderboards, rooms, and real-time multiplayer on one MongoDB change stream — and zero Redis

*~11 min read*

---

Every game that grows up needs a second backend.

The first one is easy to name: accounts, profiles, saves, inventory — the durable, owned, "this is mine" data. That's **m-stash**, an ownership layer that enforces who-owns-what on the server so you never write another security rule. It's the right tool for state that must survive a refresh.

But the moment two players share a screen, a whole second category of state appears, and it behaves nothing like a save file. A leaderboard rank changes thousands of times a minute. A room fills, migrates its host, and empties in ninety seconds. A chat message is interesting for an hour and worthless after a day. A cursor position matters for 16 milliseconds. This is **live state** — ephemeral, contested, high-frequency, and ordered — and if you try to cram it into an ownership store, you'll feel the mismatch immediately.

**m-dash is that second backend.** It owns *what you're doing right now*. This is the story of how it does that on a single MongoDB change stream, a pile of atomic document operations, and deliberately nothing else.

## The layer nobody wants to own

Live multiplayer state is where backends go to die, and it usually dies one of two deaths.

The first is **feature creep into the wrong layer**. You bolt leaderboards and rooms onto your ownership store, and now your identity service is doing optimistic concurrency on a shared JSON blob under heavy write contention. The abstractions fight each other. The thing built for decades-stable durable records is suddenly a tick server.

The second is **infrastructure sprawl**. You reach for Redis for pub/sub, then a second Redis for presence TTLs, then a message bus to fan out across instances, then a sync job to reconcile the cache with the database of record. Four moving parts, four failure modes, four on-call pages, and a demo that works on Friday and stalls the first time real traffic and a network partition arrive together.

m-dash refuses both. It is a single Rust binary — `axum` + `tokio` + the MongoDB driver — that treats the database you already run as the coordination fabric. **No Redis. No message broker. No sidecar.** The bet is that MongoDB, used precisely, is enough.

## One stream, many clients

Here is the load-bearing idea.

A naive real-time server opens a database listener per connected client. Ten thousand players, ten thousand change streams — a stampede that melts the primary. m-dash opens **exactly one change stream per process**, watching its whole database, and fans every event out in memory.

That fan-out is a `Hub`: a couple of concurrent maps from `(appId, channel)` to the set of connected senders. When a score is written, a room mutates, a message lands, the single change-stream reader classifies the event and pushes it to the handful of sockets that care — a WebSocket player in `room:ABCD`, an SSE dashboard on `board:weekly`, the exact user who is the target of a WebRTC offer. One database read becomes thousands of client deliveries without thousands of database connections.

**The reader never blocks on a slow client.** Each connection drains a bounded channel; a backed-up consumer gets frames dropped or disconnected, but it can never stall the stream that feeds everyone else. Backpressure is contained at the edge, where it belongs, instead of propagating back into the one component that must stay live.

And because the backplane *is* the database, horizontal scaling is free of extra infrastructure: run three m-dash processes against the same cluster, and all three see every event through their own single stream. Presence leases, WebRTC handshakes, and ephemeral room broadcasts all ride short-TTL collections, so instances coordinate through MongoDB rather than through a service you had to stand up and babysit.

## Primitives that can't be raced

Real-time is where correctness quietly dies, because everything happens at once. m-dash leans on MongoDB's atomic document operations so the dangerous moments are decided by the database, not by a read-modify-write race in application code.

**Joining a room is a single atomic act.** A capacity-safe join is one `findOneAndUpdate`:

```js
findOneAndUpdate(
  { appId, code, status: { $ne: "closed" },
    "members.userId": { $ne: uid },
    $expr: { $lt: ["$memberCount", "$maxPlayers"] } },
  { $push: { members }, $inc: { memberCount: 1 } }
)
```

Twenty players racing into a two-seat duel room produce exactly one pair and eighteen clean misses — no overfill, no torn membership, because the capacity check and the insert are the same operation. Quick-match is the same move with a sort, so matchmaking is literally "atomically join the oldest open room, or create one."

**Shared room state uses optimistic concurrency.** Writes carry an `ifVersion`; the update only lands if `stateVersion` still matches, incrementing it in the same breath. A stale writer gets a `409` with the current state attached, so a turn-based game can never commit on top of a move it didn't see.

**Leaderboards never read before they write.** A score submission is a `$max`, `$min`, or `$inc` upsert — the ranking rule enforced by the operator itself. Period resets (daily, weekly by true ISO week, monthly) fall out of a computed period key plus a TTL index, so "this week's board" expires itself. Host migration when a player leaves — promote `members[0]`, or close the room if it's now empty — is one aggregation-pipeline update, so a room can't get wedged with a departed host or a stale count even if two players quit simultaneously.

**These aren't claims; they're tests.** Concurrent quick-match pairing, CAS `409` conflicts, cross-tenant isolation, and privileged-write enforcement each run as integration tests against a real replica set on every push.

## Real-time, honestly

The transport layer is where "real-time" usually hides its asterisks. m-dash tries to earn the word.

**Two front doors, one hub.** Browsers that can speak WebSocket get a bidirectional frame protocol — subscribe, push room state, broadcast cursors, send chat, relay WebRTC signals, set presence — with a mandatory first-frame auth handshake so tokens never ride in URLs. Everything else gets Server-Sent Events via a single-use ticket, so an `EventSource` works with the same security posture.

**Kicks are enforced server-side, not requested politely.** When a host removes a player, the change stream carries the room's *before* image (MongoDB pre-images), m-dash diffs the membership, and the departed player's connection is unsubscribed from the room channel and told it's out. A kicked client can't keep broadcasting by ignoring a message — the server simply stops routing to it.

**Reconnects don't lose the thread.** SSE events carry IDs; a client that drops and reconnects with `Last-Event-ID` gets the events it missed replayed from a bounded per-channel buffer, or a clean `resync` signal if it was gone too long. The change-stream reader itself resumes from its last token across transient blips and tells subscribers to resync when it can't.

**High-frequency action stays off the database.** The 20–60 Hz stuff — positions, physics, voice — belongs on a WebRTC DataChannel. m-dash doesn't try to be a tick server; it just authenticates and relays the offer/answer/ICE handshake between room peers, then gets out of the way.

## Identity it borrows, never stores

m-dash holds no auth secret of its own — no copied signing key, no service account, no `sk_`. Every request carries the caller's own m-stash credentials; m-dash forwards them to m-stash for a live verdict, caches that verdict briefly (bounded by the token's own expiry), and scopes every row and channel to the *verified* `uid` and `appId` — never to anything the client typed. The payoff is a blast radius that stops at m-dash's own database: compromise the process and there's still no identity to forge and no secret to leak, because none was ever stored. That trade — borrowing trust per request instead of holding it — has its own companion essay, *The Secret We Never Keep*, linked at the end.

## The taxes we chose to pay

Every design has a bill, and the honest ones read it aloud.

**Rank is a count, and counts scale linearly.** A player's exact rank comes from counting the entries ahead of them — index-only and fast into the tens of thousands per period, but `O(rank)` past roughly 100k active entries on a single board period. For most games that ceiling never arrives; for the ones that do, the fix is bucketed or approximate ranking, and the time to add it is when the numbers demand it, not before.

**The change stream is a live dependency with hard edges.** If the stream drops, fan-out pauses until it resumes — a reset broadcasts a `resync` and `/readyz` turns red the instant the watcher isn't healthy. The sharper edge is the oplog: under a heavy write spike, a reader that falls behind can have its resume token age out of the oplog retention window (`ChangeStreamHistoryLost`). m-dash cannot replay what the oplog has already discarded, so instead of silently skipping events it resets the stream from the present, increments `stream_resets`, and tells every subscriber to `resync` — turning an invisible data-loss gap into a visible, recoverable signal. The operational answers are the classic ones: size the oplog for peak write volume, and watch the reset counter as your early-warning gauge rather than waiting for a page.

**Pre-images aren't free.** Kick eviction needs a room's *before* state, which means `changeStreamPreAndPostImages` on the `rooms` collection — and that adds write amplification and storage overhead, because MongoDB now records a pre-image for every mutation it tracks. We pay it deliberately and narrowly: pre-images are enabled on `rooms` **only**, never on the high-churn `scores` or `messages` collections, and the room TTL that reaps closed rooms keeps the pre-image footprint proportional to *live* rooms rather than to all history.

**Cross-node broadcasts cost a write.** Ephemeral in-room relays (cursors, typing, emotes) fan out across instances by riding a 5-second TTL collection through the same change stream — correct across nodes without sticky sessions, at the cost of one tiny insert per broadcast, which is exactly why they're rate-limited. We chose correctness-by-default over a free-but-single-node shortcut.

## Built like it's going on-call

A real-time backend is only as good as the night it misbehaves, so m-dash is built to be operated.

It's split into a library and a thin binary, which is why the full server — router, state, change stream — can be stood up inside a test. The suite pairs fast unit tests for the pure logic (ISO-week math, channel authorization, rate limiting, replay buffers) with integration tests that boot the whole app plus a mock m-stash against a live replica set and exercise the scary paths: concurrent matchmaking, CAS conflicts, tenant isolation, kick eviction over real change streams, and SSE replay over real HTTP. CI runs `cargo fmt --check`, `clippy -D warnings`, that whole suite against a MongoDB service, and a Docker build — on every push.

Operationally it ships what you'd want at 3 a.m.: `/healthz` and `/readyz` that actually check Mongo, the change stream, and m-stash reachability; Prometheus metrics for active connections, verify-cache hit rate, change-stream throughput and reset count, and rate-limiting; graceful shutdown; a non-root multi-stage container; and a Compose stack that stands up a MongoDB replica set and the service together. The browser SDK (`mdash.js`, with full TypeScript types) handles auto-reconnect, re-subscription, and the SSE fallback, so the client never hand-rolls the protocol.

## What m-dash is

Strip it down and m-dash is a single idea executed without flinching: **the live layer of a game is a distinct kind of state, and it deserves primitives built for it — not a durable store bent sideways, and not a rack of caches and brokers bolted together.**

One stream to move the events. Atomic documents to settle the races. A borrowed identity so there's no secret to leak. And a short, honest list of the taxes we chose to pay. That's the whole backend — the second one your game was always going to need, built so the interesting failures happen in tests instead of in production.

---

### Appendix: room for improvement — the road to a vibecoding platform

m-dash today is a sharp, honest backend for leaderboards, rooms, chat, presence, and real-time fan-out. But the real ambition is bigger: **turn m-dash into the platform where anyone can vibecode a multiplayer game into existence** — describe the game they want, and get a running, authenticated, real-time backend without touching infrastructure. Here's the gap between what we shipped and that future, laid out as honestly as the taxes above.

**Authoritative game logic (sandboxed room hooks).** Today rooms are a shared state blob with optimistic CAS — the clients are trusted to play fair. The next leap is *server-authoritative* rooms: small, sandboxed WASM hooks (via `wasmtime`) that run a developer's turn resolver or tick function with zero database access, so a chess server can reject an illegal move and a card game can keep hands secret. This is the single biggest unlock for "vibecode a real game," because it moves rules enforcement off the client without making the developer stand up a server.

**Matchmaking that's more than FIFO.** Quick-match pairs the oldest open room today. A platform needs skill-based buckets, party/group matching, region and latency hints, and configurable fill rules — all expressible as data, so a creator picks a matchmaking *policy* instead of writing one.

**Durable-to-live bridges.** m-dash owns the live layer and m-stash owns durable ownership; the magic is in the seam. First-class primitives for "persist this leaderboard season into m-stash shared records," "hydrate a room from a saved match," and "award this ranked result to a player's permanent profile" would let creators move state across the boundary declaratively instead of by hand.

**A richer, typed schema layer.** Boards, rooms, and channels are conventions today. A platform wants declarable game schemas — "a `duel` room has these state fields, these events, these limits" — so the SDK can generate typed clients, the server can validate state transitions, and the vibecoding model has a contract to target.

**The vibecoding front door itself.** The endgame is a prompt-to-backend loop: a creator describes "a 2-player speed-chess ladder with global chat and weekly resets," and m-dash provisions the boards, room modes, channels, and limits, hands back a ready `mdash.js` snippet and a live preview, and lets them iterate in natural language. m-stash already has a "vibe lab" shape to borrow from; m-dash's job is to expose its primitives as composable, model-friendly building blocks.

**Scale and cost primitives for the long tail.** To host thousands of tiny creator games cheaply: approximate/bucketed leaderboard ranking past the `O(rank)` ceiling, per-app quotas and fair-use limits, local JWT verification via an m-stash JWKS endpoint to shed the per-request round-trip, and sharded or room-pinned fan-out so a single viral game can't crowd the shared change stream.

**Observability creators can actually read.** Per-game dashboards — concurrent players, match rates, chat volume, p99 state-write latency — surfaced in plain language, because a vibecoder shouldn't need a Prometheus query to know their game is healthy.

None of this changes the spine: one change stream, atomic documents, borrowed identity, taxes named out loud. These are extensions of the same discipline, not a rewrite. **The goal is to keep the dangerous parts boring and the creative parts limitless** — so the only thing a game maker has to think about is the game.

### Appendix: the life of one event

A player submits a score. Here's the full path, with nothing hidden:

1. `POST /v1/boards/weekly/scores` arrives with the player's m-stash token. m-dash verifies it live (cached ~60s, bounded by token expiry) and resolves the display name from the player's namespace.
2. The score is written with an atomic `$max` upsert, tenant-scoped to the **verified** `appId` and `uid`. A client-supplied `userId` is ignored on client-written boards.
3. MongoDB emits a change event. The *single* per-process change stream reads it, tags it with its resume token as an `eventId`, and classifies it as a `scores` insert/update on `board:weekly`.
4. The `Hub` looks up subscribers for `(appId, "board:weekly")` and pushes the serialized event into each one's bounded channel — WebSocket and SSE alike. Slow consumers are dropped, never allowed to stall the reader.
5. SSE subscribers also get the event buffered for `Last-Event-ID` replay; a reconnecting client resumes exactly where it left off, or receives a `resync`.

One write. One stream. Many clients. No Redis.

### Further reading

- **Companion essay — *The Secret We Never Keep*** — m-dash's secret-less authentication bridge and why the "missing" credential is a security feature. (Published alongside this post.)
- **MongoDB Change Streams** — the single primitive the whole fan-out is built on: <https://www.mongodb.com/docs/manual/changeStreams/>
- **Change stream pre- and post-images** — how kick eviction sees a room's *before* state: <https://www.mongodb.com/docs/manual/changeStreams/#change-streams-with-document-pre--and-post-images>
- **WHATWG Server-Sent Events (`Last-Event-ID`)** — the reconnect-and-replay contract m-dash implements: <https://html.spec.whatwg.org/multipage/server-sent-events.html>
