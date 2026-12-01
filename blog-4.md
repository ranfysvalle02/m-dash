# One Engine, Every Job: Why m-dash Bets the Whole Backend on MongoDB

Open the architecture diagram of almost any multiplayer game and count the datastores. There is a SQL database for accounts and purchases. A Redis for sessions and pub/sub. A second Redis for presence TTLs. A message broker for cross-node fan-out. A job queue for rewards and payouts. A bespoke game server holding authoritative match state in process memory. Six engines, six failure modes, six things to deploy, secure, back up, and reconcile with each other at 3 a.m.

**m-dash runs all of it on the MongoDB replica set you already have.** One Rust binary (`axum` + `tokio` + the official MongoDB driver) is the identity-adjacent store, the real-time backplane, the matchmaker, the leaderboard, the authoritative referee, *and* the place your server code runs. No Redis, no broker, no job queue, no game server.

That is not a cost-cutting trick. It is a bet that one data model — MongoDB's document, with its atomic operations, its aggregation framework, and its change streams — is genuinely the right shape for every job a multiplayer backend has. This post is the case for that bet, and a tour of the magic that makes it hold.

## The job a backend actually has

Strip away the frameworks and a multiplayer backend does four things:

1. **Keep state** that must survive — profiles, wallets, inventories, scores.
2. **Change state safely** when many players contend for it at once — seat me in the room, take my coins only if I can afford them, record my move only if it's my turn.
3. **Tell everyone** what changed, in order, right now.
4. **Run logic** that a browser can't be trusted with — the rules of the game, and the rewards around it.

The industry answer is a different specialized engine for each, glued together. MongoDB's answer is that they are all the same three primitives wearing different hats — a **document**, an **aggregation pipeline**, and a **change stream** — and m-dash is what you get when you refuse to add a second engine until one of those genuinely can't do the job.

## The document is the unit of truth

The first magic is the least flashy and the most important: **a single MongoDB document update is atomic, and you can make its application conditional on its own contents.** That one property collapses most of the "change state safely" problem into queries with no application-side locking, no read-modify-write window, and no second server to serialize through.

Matchmaking is a `findOneAndUpdate` whose filter *is* the capacity check:

```javascript
db.rooms.findOneAndUpdate(
  { appId, status: "open", mode: "duel",
    "members.userId": { $ne: uid },
    $expr: { $lt: ["$memberCount", "$maxPlayers"] } },   // the room decides, not the server
  { $push: { members: seat }, $inc: { memberCount: 1 } },
  { sort: { createdAt: 1 }, returnDocument: "after" },
)
```

Twenty players racing into two-seat queues never overfill a room and never double-book a seat, because capacity verification and seat allocation happen inside the same WiredTiger document lock. Shared room state carries a monotonic `stateVersion` and updates compare-and-swap against it, so a stale writer gets a clean `409` with the authoritative state instead of silently clobbering a peer. Leaderboard writes never read the current high score into memory at all — they're an atomic `$max`, `$min`, `$inc`, or upsert keyed by `(appId, board, period, userId)`, with a TTL index that rotates seasons on its own.

The deeper trick is that every document's `_id` is also its *address* (`{appId}:r:{code}`, `{appId}:b:{board}:{period}:{uid}`), and that is how each node filters the change stream down to exactly its own players' traffic — MongoDB evaluates those `_id` predicates inside the oplog scan, before it fetches a post-image or runs a lookup, so another app's writes cost a node nothing: no read, no byte, no decode. The same field is the unit of truth, the routing key, and a ready-made shard key. **One choice, three jobs.** That is the pattern this whole system rhymes on.

## The aggregation pipeline is a compute engine

The second magic is the one most backends never discover: **MongoDB's aggregation pipeline is a real, sandboxed, deterministic computation engine**, and you can run it as part of a write.

The rules engine is the long version of exactly this — a game's rulebook is a filter and an update pipeline, so every move is one `findOneAndUpdate` where the `require` checks become the filter's `$expr` and the `set` steps become pipeline stages. The Blackjack dealer is a `$reduce`. The shuffle is `$map` → `$sortArray` → `$map` over MongoDB's own `$rand`. The check and the write are the same operation, so two racing moves can't both apply and there is no browser to cheat from. A referee, with no referee process.

The point worth drawing out here is *why that works at all*: aggregation expressions are powerful enough to express the rules, and **constrained enough to be safe to accept from a creator.** There are no unbounded loops, no recursion, no I/O, no ambient clock — just `$map`, `$cond`, `$let`, `$reduce`, `$switch` over the document in front of them. That is exactly the envelope you want for untrusted-but-expressive logic. MongoDB built a lambda calculus for documents and then spent fifteen years hardening it; m-dash just points it at game rules.

## Server code that never leaves the database

So rules live in MongoDB. But every game also needs logic *outside* a room — a daily reward, a shop that can't go negative, XP, an inventory, checking a score before it's allowed to rank. That's imperative code, not a turn rulebook. The traditional answer is, again, a server: a Node service, a Lambda, a cron worker, each with its own database connection and its own blast radius.

m-dash's answer is **server functions**: one JavaScript file you deploy in Studio, called from the browser with `await mDash.fn("dailyReward")`, that runs on m-dash with the player already verified — and whose only window to the world is the game's own MongoDB.

```js
export default async function ({ user, db }) {
  const today = new Date().toISOString().slice(0, 10);
  const wallet = await db.collection("wallets").findOneAndUpdate(
    { _id: user.id, lastClaim: { $ne: today } },   // the condition is the lock
    { $inc: { coins: 50 }, $set: { lastClaim: today } },
    { upsert: true },
  );
  if (!wallet) throw new Error("Already claimed today");
  return { coins: wallet.coins };
}
```

A player who opens devtools can call this a thousand times a second and still collect fifty coins once a day, because the check and the write are one atomic operation on code they can't touch. It's the golden pattern from the rules engine, now in your hands as plain JavaScript.

Three MongoDB-shaped decisions make this safe without a second server:

- **The code is sandboxed, but the *data access* is MongoDB's.** Each call gets a fresh [QuickJS](https://quickjs-ng.github.io/quickjs/) runtime on its own thread with a memory cap, a stack cap, and a deadline interrupt — standard JavaScript and nothing else: no `fetch`, no timers, no filesystem. The only way out is `ctx`, and `ctx.db` is MongoDB's query language, nearly whole.
- **One shared collection, invisibly partitioned.** Every game's documents live in one `fn_data` collection as `{ a: gameId, c: collection, d: yourDocument }`. The host writes `a` and `c` into every filter itself and rewrites every field path you name under `d.`, so a function can only ever match, project, or mutate the inside of its own game's documents. A filter like `{ coins: { $gte: 30 } }` becomes `{ a: thisGame, c: "wallets", "d.coins": { $gte: 30 } }` before MongoDB sees it. MongoDB's own document-size validator caps growth, so even a runaway `$push` can't blow past the limit.
- **The query language stays expressive anyway.** This is the part this release pushed hard. Functions don't get a toy subset — they get `findOne`, `find`, `insertOne`, `updateOne`/`updateMany`, `findOneAndUpdate`, `deleteOne`/`deleteMany`, **and now `aggregate`**. Filters take the full operator set *plus* `$expr` for comparing two of a document's own fields. Updates take the operator form *or* an aggregation pipeline (`[{ $set: { coins: { $multiply: ["$coins", 2] } } }]`) so a new value can be computed from the old one. The same rewrite that scopes a filter also scopes an `$expr`, a pipeline update, and a whole aggregation: the stages are wrapped in a `$match`/`$replaceWith` pair that pins them to this game before the first user stage runs, so you write `"$coins"` and MongoDB sees `"$d.coins"`, inside its game and nowhere else.

What's refused is exactly what MongoDB makes dangerous across a shared collection: the code operators `$where` / `$function` / `$accumulator`, the whole-document variables `$$ROOT` / `$$CURRENT` in filters, and the cross-collection or writing aggregation stages (`$lookup`, `$unionWith`, `$graphLookup`, `$out`, `$merge`) — because a function only ever sees its own game. Guarded there, the full aggregation framework is safe to hand a stranger.

And because rules raise `room.end` and server-written boards raise `board.best` *inside the same transaction as the move that caused them*, a function can carry `export const on = "room.end"` and run by itself when MongoDB ends a game — paying the winner and putting XP on every card, with no worker, no queue, and no code in the page. The job queue is a collection; the cron is a change stream.

## The backplane is already running

The third magic — that the same database broadcasts every change — could fill a post of its own, so one paragraph here. m-dash opens two change streams per process no matter how many players connect, filters them in the oplog scan down to each node's own rooms and boards, and fans out in memory with per-viewer projection of hidden state. Rename yourself and your new name reaches every room and board you're in through subscriptions that already exist, because a profile edit is just another change event on rails the system already rides. There is no separate pub/sub to run, because the thing that stores the change is the thing that announces it.

## Giving people a reason: the query language as the product

Everything above is why *we* chose MongoDB. Why *you* might choose m-dash is subtler: **it makes you fluent in the most widely deployed query language in the world by showing it to you while you build.** That skill runs an enormous share of the software you touch every day, and most tools bury it under an ORM. m-dash does the opposite:

- **Every function run shows the MongoDB it actually ran** — each `db` call's real filter, pipeline, or update, scoped as the server saw it, with an `explain` summary: docs examined, index keys, rows returned, and the index (or a blunt `COLLSCAN`) that answered it.
- **A MongoDB Playground sits in the Functions tab.** Run a read-only `find`, `countDocuments`, or `aggregate` against your game's real data and get the result, the exact query, and its `explain` — a REPL pointed at data you understand because you made it.
- **An AI builder teaches as it writes.** Describe what you want — "a daily login streak with a weekly bonus," "two-player Connect Four" — and the 🤖 builder proposes a complete function or rulebook, *runs it* (rules on a scratch room; functions on your say-so), repairs it from the real error if it failed, and annotates the MongoDB it used with a line on *why*. It drops a reviewed draft in the editor; it never deploys on its own.

That's the flywheel: a developer comes for "multiplayer in one script tag," ships a game, and leaves having genuinely learned `findOneAndUpdate` with `$expr`, an aggregation pipeline, and how to read an `explain` — on the database that will still be the right answer when their next project has nothing to do with games.

## The costs we chose to pay

A single engine for every job buys enormous simplicity, and the honest bill is concentration:

- **Compute lands on the primary.** Rules pipelines, `$expr` filters, and function aggregations evaluate on the replica-set primary. For turn-based games and the occasional reward that's a handful of small writes a second per room — exactly what rooms already cost. For 60 Hz physics it's the wrong tool, which is why m-dash relays those over WebRTC and keeps them off the database entirely.
- **A function sees one game, by design.** No `$lookup` across collections, no joining another tenant's data — the partition that makes a shared collection safe for strangers is also a ceiling. Aggregate within your game; that's the whole surface. Richer analytics across your own collections are on the roadmap behind the same scoping.
- **Aggregation is verbose, and expressions aren't programs.** `{ "$arrayElemAt": ["$state.board", "$$action.cell"] }` will never be `board[cell]`, and there are no unbounded loops or recursion. Helpers, `define`s, and the AI builder take the edge off, but the trade for safety is real — deep search still belongs in a sandboxed WASM referee (a compiled module m-dash runs under a strict memory and fuel budget), which m-dash keeps for exactly that.
- **`$rand` is fair, not cryptographic.** Perfect for cards and dice; not what you'd deal real money with.
- **One database means one blast radius to operate.** Size oplog retention for burst, alert on change-stream resets, run least-privilege DB credentials — and accept that borrowing player identity live, rather than storing a secret, couples you to the auth service answering within a few seconds. We'd rather pay a known operational bill on one well-understood engine than an unknown integration bill across six.

None of these is a surprise, and that's the point: the failure modes of one document database are legible. The failure modes of six glued services are not.

Take the bet seriously and the six engines fall away one at a time, each replaced by something the database already did — until the backend is just the MongoDB you already had. What's left to build is the only thing players ever cared about: whether the game is fun.

---

### Appendix: the same primitive, five hats

| Backend job | Usual engine | In m-dash | MongoDB primitive |
| --- | --- | --- | --- |
| Safe contention (seat, spend, move) | App locks / a game server | Conditional `findOneAndUpdate`, CAS on `stateVersion` | Single-document atomicity + `$expr` |
| Authoritative rules | Custom game server | A rulebook: filter `$expr` + update pipeline | Aggregation pipeline as compute |
| Server logic (rewards, shops, XP) | Node service / Lambda | A sandboxed function over `ctx.db` (full MQL, `aggregate`, `$expr`, pipeline updates) | Query language on a partitioned collection |
| Real-time fan-out | Redis pub/sub + broker | Two filtered change streams, in-memory hub | Change streams + `_id` routing |
| Jobs / payouts on game end | A queue + a worker | `export const on = "room.end"`, queued in the move's transaction | Transactions + change streams |

### Appendix: what a scoped function query becomes

A function writes a filter against its own documents:

```js
await db.collection("wallets").find({ $expr: { $gt: ["$spent", "$budget"] } });
```

Before MongoDB sees it, the host pins it to this game and rewrites every field path under the document body:

```js
db.fn_data.find({
  a: "<gameId>", c: "wallets",
  $expr: { $gt: ["$d.spent", "$d.budget"] },
}, { projection: { d: 1 } });
```

An `aggregate` is wrapped so the creator's stages run against the bare document, inside one game, and can't reach another collection or write:

```js
db.fn_data.aggregate([
  { $match: { a: "<gameId>", c: "wallets" } },   // host-inserted scope
  { $replaceWith: "$d" },                          // the creator's stages see the bare doc
  /* ...the pipeline you wrote, "$coins" and all... */
  { $limit: 100 },                                 // host-inserted ceiling
]);
```

Studio shows you the scoped form and its `explain`, which is the whole pedagogy: the query you wrote, the query MongoDB ran, and what it cost, side by side.

### Appendix: the live layer — how one write becomes thousands of frames

m-dash opens exactly two MongoDB change streams per process — a *rooms* feed and an *activity* feed (`scores`, `messages`, `presence`, `signals`, `ephemeral`) — no matter how many players connect. The routing is the trick: because every document's `_id` encodes its app, kind, and key, each node's stream filter is a set of `_id` ranges MongoDB evaluates *inside the oplog scan*, before it reads a post-image — so another app's traffic, or another node's rooms, cost this node zero reads and zero bytes.

From there it is all in memory. A single watcher serializes each frame once and hands every local subscriber a reference-counted pointer to the same bytes, through a bounded 256-slot queue that sheds frames at a slow tab's edge rather than stalling the reader that feeds everyone else. Hidden state (`state.secret`, `state.private[uid]`) is spliced in per viewer on the way out, so one player's hand never rides in another's frame.

The honest cost: a sustained burst that lags the watcher past the oplog's retention window can't be invented back, so the stream resets to the present, `/readyz` goes unhealthy, and clients receive a `resync` — the price of using the database itself as the backplane instead of a separate broker.

### Appendix: the zero-credential boundary — why there is no secret to steal

m-dash holds no identity-service signing key or platform token; grep its configuration and the only thing you find pointing at the identity service is a public URL. Every authenticated call forwards the caller's own publishable-key-and-bearer pair to the identity service's `/v1/auth/verify` and binds the operation to the verified `{ uid, appId, role }`, caching that verdict by `hex(sha256(pk + "\0" + token))` with the entry evicted the moment the token's own expiry nears. A tampered token earns a `401`; an upstream timeout earns a `502` — never a `401`, which would silently log active players out mid-game.

The payoff is a blast radius with a hole in its center: compromise an m-dash host and you get its MongoDB and its operational keys, but no power to forge a token, impersonate an admin, read a player's private saves, or pivot into the identity service — because the credential that would grant any of that was never on the machine. The tax, paid on purpose, is availability coupling: an uncached verification depends on the identity service answering within three seconds.

### Further Reading

- **[MongoDB Manual: Atomicity and Transactions](https://www.mongodb.com/docs/manual/core/write-operations-atomicity/)** — Why a single-document update is the concurrency primitive matchmaking, CAS, and the golden spend-pattern are built on.
- **[MongoDB Manual: Aggregation Pipeline](https://www.mongodb.com/docs/manual/core/aggregation-pipeline/)** — The compute engine behind rules, pipeline updates, and `ctx.db.aggregate`.
- **[MongoDB Manual: Updates with Aggregation Pipeline](https://www.mongodb.com/docs/manual/tutorial/update-documents-with-aggregation-pipeline/)** — The update form that lets a new value be computed from the old one.
- **[MongoDB Manual: `$expr`](https://www.mongodb.com/docs/manual/reference/operator/query/expr/)** — Aggregation expressions inside a query filter, in both rules and functions.
- **[MongoDB Manual: Change Streams](https://www.mongodb.com/docs/manual/changeStreams/)** — The event backbone that replaces pub/sub, brokers, and the job queue.
- **[MongoDB Manual: Explain Results](https://www.mongodb.com/docs/manual/reference/explain-results/)** — How to read the `docsExamined` / `keysExamined` / index numbers Studio surfaces on every query.
