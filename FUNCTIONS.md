# Server functions

Some game logic belongs on a server but doesn't belong in a room: a daily reward, a shop, an inventory, or a check that a score is real before it reaches the leaderboard. **Server functions** are for that. A function is one JavaScript file you deploy in Studio. Players call it with one line, and it runs on m-dash with the player already verified and the game's own MongoDB data at hand. There is no server to write, deploy, or keep running.

```js
// Studio → ⚡ Functions → dailyReward
export default async function ({ user, db }) {
  const today = new Date().toISOString().slice(0, 10);
  const wallet = await db.collection("wallets").findOneAndUpdate(
    { _id: user.id, lastClaim: { $ne: today } },
    { $inc: { coins: 50 }, $set: { lastClaim: today } },
    { upsert: true },
  );
  return { coins: wallet.coins };
}
```

```js
// In the game
const { coins } = await mDash.fn("dailyReward");
```

A player who opens devtools can call `mDash.fn("dailyReward")` as often as they like. They still get 50 coins once a day, because the check and the write happen in MongoDB, in one operation, on code they can't change.

A function can also run **by itself when something happens in the game**. Add one line and nobody calls it:

```js
// Studio → ⚡ Functions → awardXp. XP for every game, with no game code.
export const on = ["room.end", "board.best"];

export default async function ({ event, players }) {
  if (event.type === "board.best") return players.addXp(event.userId, 5);
  for (const uid of event.players) {
    await players.addXp(uid, event.winners.includes(uid) ? 25 : 10);
  }
}
```

When MongoDB ends a game of Tic-Tac-Toe, Blackjack, or Sealed RPS, the players' cards gain XP and their level follows. The drop-in profile chip shows the "+25 XP" live. Neither the game page nor the player can fake who won, and an event is never lost or paid twice.

- [Getting started](#getting-started)
- [What a function receives](#what-a-function-receives)
- [Run on game events](#run-on-game-events)
- [The database](#the-database)
- [Aggregations](#aggregations)
- [See the query, learn MQL](#see-the-query-learn-mql)
- [The AI builder](#the-ai-builder)
- [Errors](#errors)
- [Limits](#limits)
- [How it stays safe](#how-it-stays-safe)
- [Templates](#templates)
- [Deploying without Studio](#deploying-without-studio)
- [Functions, rules, or browser code?](#functions-rules-or-browser-code)

## Getting started

1. Open **m-dash Studio → ⚡ Functions**, and press **Template: dailyReward**.
2. Press **Run draft**. It runs the editor's code as the test player `studio-test`, against this game's real data, and shows what it returned, its logs, and its time. Run it again and you'll see the "Already claimed today" error.
3. Press **Deploy**. Deploying compiles the module first, so a syntax error or a missing `export default` fails here rather than in a player's game.
4. In your game: `await mDash.fn("dailyReward")`.

**Recent Calls** in the same tab shows the last 50 calls from players, admins, and Studio (kept for 3 days), each with its result, error, logs, and time.

## What a function receives

A function is an ES module whose default export takes one argument, `ctx`:

```js
export default async function ({ user, args, game, event, db, rooms, boards, players, ai, log }) { … }
```

| `ctx` | What it is |
| --- | --- |
| `user` | The verified caller: `{ id, username, displayName, avatar }`. Players can't pretend to be someone else. In Studio runs it's `studio-test`; for [event functions](#run-on-game-events) it's `null`. |
| `args` | Whatever the game passed as the second argument to `mDash.fn` (JSON, up to 8 KB). Treat it as untrusted input and check it. |
| `game` | `{ id }`: this game's id. |
| `event` | What happened, for [event functions](#run-on-game-events); `null` when a player called the function. |
| `db` | This game's data. `db.collection(name)` returns a collection; see [The database](#the-database). |
| `rooms.get(code)` | A room in this game, with its full `state` (including `state.secret`), `members`, `rulesSeats`, `status`, and `rules`. `null` when there's no such room. Read-only. |
| `boards.submit(board, score, { meta, for })` | Posts a score as a trusted server write, so it works on `writer: "server"` boards that players can't post to. It posts for the caller, or for the player `for` names. Returns `{ rank, improved, score }`. |
| `players.get(userId)` | A player's card in this game: `{ userId, username, displayName, avatar, bio, xp, level }`, or `null`. |
| `players.addXp(userId, amount)` | Adds 1 to 1,000 XP to a player's card in one atomic update; MongoDB recomputes `level` (1 + ⌊√(xp / 50)⌋: level 2 at 50 XP, 3 at 200, 4 at 450) in the same write. Returns `{ userId, xp, level, gained, leveledUp }`. Everyone watching the game's profiles sees it live. In an event function each award counts once, even if the event is retried (the call's place in the run is its key, so two awards to one player both pay, and a retry that repeats them pays nothing more); the marker and the XP commit in one transaction. Players can't set `xp` themselves. |
| `ai.ask(prompt, { system, schema, json, temperature, maxTokens })` | A language-model call, like `mDash.ai.ask` but on the server, so its answer can stay secret (the `trivia` template keeps the right answer in `db` and sends only the question). Returns `{ text, json?, usage }`. Counts against the game's AI quota and the caller's AI rate limit; at most 2 per function call, and the time spent waiting on the model is added to the function's time limit (up to 30 s). Throws `ai_disabled` when the m-dash has no model key, so keep a fallback. |
| `log(...)` | Adds a line to this call's log in Studio (50 lines, 500 characters each). `console.log` does the same. |

What you return becomes the result of `mDash.fn` in the game (JSON, up to 256 KB). Return nothing and the game gets `null`.

A function has plain modern JavaScript (`Date`, `Math.random`, `JSON`, `Map`, async/await, optional chaining) and nothing else: no `fetch`, no timers, no `require` or imports, no filesystem, and no state kept between calls. Every call starts in a fresh sandbox.

## Run on game events

Export `on`, and the function runs when that happens instead of when a player calls it:

```js
export const on = "room.end";             // or "board.best", or both: ["room.end", "board.best"]
export default async function ({ event, db, players, boards, log }) { … }
```

| Event | When | `event` |
| --- | --- | --- |
| `room.end` | A [rules](./RULES.md) room reaches its rulebook's [`end`](./RULES.md#when-a-game-ends): a winner or a draw in Tic-Tac-Toe and Sealed RPS, every settled Blackjack round, a finished Dice Race | `{ type, id, key, room: { code, mode, rules, state, seats, members, stateVersion, createdAt }, players, winners }`. `players` and `winners` are userIds, and MongoDB worked them out in the same update as the final move. |
| `board.best` | A player's entry on a `writer: "server"` board improves (a new best on `best` boards, any increase on `sum` boards). Only server-written boards raise it: a function checked the score (like `submitRun`), so players can't farm it by posting to a board of their own | `{ type, id, board, period, userId, username, displayName, avatar, score, previous }` |

`event.id` is unique per event, so it's a ready-made idempotency key (the `payWinner` template uses it as a payout's `_id`).

`room.end` exists only for rules rooms. There MongoDB decided the outcome, so a function can pay out on it. A room that players write with `room.update` has no trustworthy "end": anything in its state, a player could have written.

**Delivery.** The move that ends the game (or the score that improves) and one queued record per listening function commit in the same MongoDB transaction. A game that ends always reaches its functions, and a move that fails never does. Every m-dash server runs a small worker that claims queued records with a 90-second lease, runs the function, and deletes the record. The node that committed the event starts on it right away; the others check every second. If a server dies mid-run, its lease runs out and another server takes over.

Events run at least once:

- A function that throws, or runs out of time or memory, is retried after 5 s and again after 20 s. After the third failure it's dropped, and every attempt stays in **Recent Calls** (`via: event`).
- A retry runs the whole function again. `players.addXp` already pays each award once; for your own writes, use `event.id` (an `insertOne` with `_id: event.id` fails with `duplicate_key` the second time).
- Scores an event function posts with `boards.submit` raise no new events, so handlers can't trigger each other in a loop.
- Event runs count against the game's daily call quota. Players can't call an event function: `mDash.fn` gets `403 fn_event_only`.

**Testing.** In Studio, loading an event function fills the Run box with a sample event. Press **Run** to replay it as if it just happened (put real player ids in `players` or `userId` to see XP land). Event calls show in **Recent Calls** with `via: event`.

## The database

Each game gets its own collections, created the first time you write to them. Documents are JSON with an `_id` (a string or a number; `insertOne` makes one up if you leave it out).

| Method | Returns |
| --- | --- |
| `findOne(filter, { projection, sort })` | The document, or `null` |
| `find(filter, { projection, sort, limit, skip })` | An array (at most 100; `skip` up to 10,000) |
| `aggregate(pipeline)` | An array (at most 100). A single-collection [aggregation pipeline](#aggregations) over this game's own documents |
| `countDocuments(filter, { limit })` | A number (counts up to 10,000) |
| `insertOne(doc)` | `{ insertedId }` |
| `updateOne(filter, update, { upsert })` | `{ matchedCount, modifiedCount, upserted }` |
| `updateMany(filter, update, { upsert })` | The same |
| `findOneAndUpdate(filter, update, { upsert, sort, projection, returnDocument })` | The document after the update (or before, with `returnDocument: "before"`), or `null` |
| `deleteOne(filter)` / `deleteMany(filter)` | `{ deletedCount }` |

Filters and updates are ordinary MongoDB:

- **Filters**: field conditions with query operators (`$eq`, `$ne`, `$gt`, `$gte`, `$lt`, `$lte`, `$in`, `$nin`, `$exists`, `$regex`, `$elemMatch`, `$size`, `$all`, …) combined with `$and`, `$or`, and `$nor`, plus **`$expr`** — an aggregation expression over the same document's own fields, for when a check compares two of a document's fields (`{ $expr: { $lt: ["$spent", "$budget"] } }`).
- **Updates**: the update operators `$set`, `$unset`, `$inc`, `$mul`, `$min`, `$max`, `$push` (with `$each`, `$slice`, `$sort`), `$addToSet`, `$pull`, `$pullAll`, `$pop`, `$rename`, `$setOnInsert`, `$currentDate`, and the positional `$` / `$[]`; **or an aggregation pipeline** of `$set` / `$addFields` / `$unset` stages, so a new value can be computed from the document's current one (`[{ $set: { coins: { $multiply: ["$coins", 2] } } }]`).

Not supported: `$where`, `$function`, `$accumulator`, `$jsonSchema`, `$text`, replacement documents, and changing `_id`. Inside `$expr` and pipelines, the whole-document variables `$$ROOT` and `$$CURRENT` are refused in filters (they'd reach past the document's body), and code operators are refused everywhere.

**Atomic patterns.** Each method is one MongoDB operation, so put the condition in the filter and let MongoDB decide:

```js
// Spend coins only if the player can afford it. Two simultaneous purchases can't both succeed.
const wallet = await db.collection("wallets").findOneAndUpdate(
  { _id: user.id, coins: { $gte: price } },
  { $inc: { coins: -price, [`items.${item}`]: 1 } },
);
if (!wallet) throw new Error("Not enough coins");
```

```js
// Exactly once: an _id that names the thing makes a second insert fail with "duplicate_key".
await db.collection("payouts").insertOne({ _id: `${room.code}:${room.createdAt}`, to: user.id });
```

```js
// Keep the last 10 entries per player in one document instead of one document per entry.
await db.collection("runs").findOneAndUpdate(
  { _id: user.id },
  { $push: { at: { $each: [Date.now()], $slice: -10 } } },
  { upsert: true },
);
```

Upserts work as in MongoDB: put `_id` in the filter to upsert by id (the dailyReward pattern), or leave it out and m-dash gives the new document an id.

Dates are stored as you send them: `Date.now()` (a number) or `new Date().toISOString()` (a string) both work and sort correctly. Values read back from `rooms.get` give dates as ISO strings.

Collection names are 1–64 letters, digits, `_`, or `-`, starting with a letter. Nothing indexes your fields yet, so keep collections small per game, or key documents by the id you look them up by (`_id: user.id`), which is indexed.

## Aggregations

`db.collection(name).aggregate(pipeline)` runs a MongoDB aggregation over this game's documents and returns an array (at most 100). This is how you answer questions about your data — totals, leaderboards, histograms, per-day counts — in the database instead of pulling documents into the function and looping:

```js
// The top 5 spenders, computed in MongoDB.
const top = await db.collection("wallets").aggregate([
  { $match: { coins: { $gt: 0 } } },
  { $sort: { coins: -1 } },
  { $limit: 5 },
  { $project: { _id: 1, coins: 1 } },
]);
```

```js
// One document with the whole economy's shape.
const [summary] = await db.collection("wallets").aggregate([
  { $group: { _id: null, players: { $sum: 1 }, coins: { $sum: "$coins" }, richest: { $max: "$coins" } } },
  { $project: { _id: 0, players: 1, coins: 1, richest: 1 } },
]);
```

Supported stages: `$match`, `$project`, `$set` / `$addFields`, `$unset`, `$group`, `$sort`, `$limit`, `$skip`, `$unwind`, `$count`, `$facet`, `$bucket`, `$bucketAuto`, `$sortByCount`, `$sample`, `$setWindowFields`, `$fill`, `$replaceWith`, `$replaceRoot` (up to 40 stages). You write the pipeline over the bare document — `"$coins"`, not `"$d.coins"` — exactly as you'd write it against a normal collection; m-dash scopes it to your game and strips the envelope for you.

The stages that reach other collections — `$lookup`, `$unionWith`, `$graphLookup` — and the ones that write — `$out`, `$merge` — are refused, because a function only ever sees its own game's data. Code operators (`$function`, `$accumulator`, `$where`) are refused too.

## See the query, learn MQL

m-dash is a fast way to get fluent in MongoDB's query language, because it shows you the real thing:

- **The MongoDB Playground** (⚡ Functions tab) runs a read-only `find`, `findOne`, `countDocuments`, or `aggregate` against this game's data and shows the result, the exact MongoDB it ran, and its `explain` — how many documents and index keys MongoDB examined, how many it returned, and which index (if any) it used.
- **Every Run** of a function lists the MongoDB each `db` call turned into, with the same `explain` summary, under *The MongoDB this actually ran*. The filter you wrote with field names becomes the filter MongoDB saw, scoped to your game, so you can see how `$expr`, a pipeline update, or an aggregation is really expressed.

Reading those traces is the point: the queries you learn here are plain MongoDB and work anywhere MongoDB does.

## The AI builder

The **🤖 Function Builder AI** (⚡ Functions tab, when the m-dash has a model key) writes and fixes functions for you. Describe what you want in plain words — "a daily login streak with a bonus every 7 days", "a shop that can't go negative" — and it proposes a complete function, grounded in this guide and the shipped templates, with short notes on the MongoDB it used so you learn as you go. It can run the draft against real data (when you ask it to) and repair it from the real error, and *Use this draft →* drops it into the editor for you to review and Deploy. It never deploys on its own. The same builder writes [rulebooks](./RULES.md) from the 📜 Game Rules tab. See [DEPLOY.md](./DEPLOY.md) for the model key and daily caps.

## Errors

Throw an `Error` to refuse a call. Its message reaches the game as `err.message`, and a `code` you set reaches it as `err.code`:

```js
// In the function
const e = new Error("Already claimed today");
e.code = "already_claimed";
throw e;
```

```js
// In the game
try {
  await mDash.fn("dailyReward");
} catch (err) {
  if (err.code === "already_claimed") showCountdown();
  else toast(err.message);
}
```

When a `ctx` call fails, it throws an `Error` with a `code` the function can catch:

| `err.code` inside the function | Meaning |
| --- | --- |
| `duplicate_key` | `insertOne`, or an upsert, hit an `_id` that already exists |
| `doc_too_large` | The write would make a document larger than 16 KB |
| `storage_full` | The game already stores 25,000 documents |
| `bad_request` | A filter, update, or name the host refused (the message says why) |
| `fn_limit` | The call used up its 50 `ctx` calls, or its 2 `ai.ask` calls |
| `no_player` | `players.addXp` named a player this game has never seen |
| `ai_disabled`, `ai_quota`, `rate_limited`, `ai_unavailable`, `ai_bad_output` | `ai.ask` couldn't answer: no model key, the game's daily AI quota, the caller's AI rate limit, or a model error |
| `fn_timeout` | Out of time |
| `board_error` | `boards.submit` refused the score (for example, below `minScore`) |
| `db_error` | MongoDB rejected the operation (the message is MongoDB's) |

What `mDash.fn` rejects with in the game:

| Status | `err.code` | Meaning |
| --- | --- | --- |
| `422` | your `code`, or `fn_error` | The function threw. `err.message` is its message. |
| `422` | `fn_limit` | Ran out of memory (32 MB), recursed too deeply, made more than 50 `ctx` calls, or returned more than 256 KB |
| `504` | `fn_timeout` | Ran past its time limit (2 s by default) |
| `500` | `fn_invalid` | The deployed module is broken, or its promise never settled |
| `404` | `fn_not_found` | No function by that name in this game |
| `403` | `fn_event_only` | The function exports `on`; it runs on game events, not when called |
| `403` | `forbidden` | The function is admin-only |
| `429` | `rate_limited`, `fn_quota` | Too many calls from this player (bursts of 20, then 5 a second), or the game's daily quota is used up |
| `503` | `fn_busy` | Every function slot on this server is busy; retry shortly |

## Limits

| | Limit |
| --- | --- |
| Time per call | 2 s (`MDASH_FN_TIMEOUT`), including time spent waiting on MongoDB, plus up to 30 s waiting on `ai.ask` |
| Memory per call | 32 MB |
| `ctx` calls per call | 50, at most 2 of them `ai.ask` |
| `args` / result | 8 KB / 256 KB |
| Source | 64 KB per function, 50 functions per game |
| Documents | 16 KB each, 25,000 per game |
| Calls | 20 per player burst, 5 per second sustained; 20,000 per game per day (`MDASH_FN_APP_DAILY_CAP`), event runs included |
| XP | 1 to 1,000 per `players.addXp` |
| Event retries | 3 attempts (5 s, then 20 s apart); 8 event runs at once per server |
| Logs | 50 lines per call, kept 3 days |
| Concurrency | `MDASH_FN_CONCURRENCY` calls at once per server (twice the CPU count by default); more wait up to 3 s for a slot |

## How it stays safe

A function is code the game's creator wrote, run on behalf of players who might be hostile. m-dash keeps three promises:

**A function can't escape its sandbox.** Every call gets a brand-new [QuickJS-NG](https://quickjs-ng.github.io/quickjs/) runtime (embedded through [`rquickjs`](https://github.com/DelSkayn/rquickjs)) on a dedicated thread, with a memory cap, a stack cap, and an interrupt that stops the code at the deadline, even in the middle of `while (true) {}`. The runtime has standard JavaScript and nothing else. The only way out is `ctx`, and every `ctx` call is a JSON message that m-dash validates before acting on it. The sandbox is thrown away when the call ends.

**A game can't touch another game's data.** There is no database handle inside the sandbox. All games share one collection, `fn_data`, where each document is `{ a: gameId, c: collection, d: yourDocument }`. m-dash writes `a` and `c` into every filter itself and moves every field the function names under `d.`, so a function can match, update, or project only the inside of its own documents. A filter like `{ a: "other-game" }` matches the field `d.a`, and an update like `$set: { a: … }` sets `d.a`. The same rewrite runs inside `$expr`, aggregation-pipeline updates, and `aggregate` pipelines: field paths you write (`"$coins"`) are moved under `d.`, an aggregation is wrapped in `$match`/`$replaceWith` stages that pin it to this game before your stages ever run, and the whole-document variables `$$ROOT` / `$$CURRENT` (in filters), the code operators `$where` / `$function` / `$accumulator`, the cross-collection stages `$lookup` / `$unionWith` / `$graphLookup`, and the writing stages `$out` / `$merge` are all refused before MongoDB sees them. MongoDB itself enforces the document size with a collection validator, so even a `$push` loop can't grow a document past the cap.

**Players can only do what the function allows.** Players never get direct access to `fn_data`; the function is the only way in, and `user` is the verified caller. Mark a function **admin only** and players get `403`; only game admins (owner logins) and Studio can call it. `rooms.get` shows a function the room's hidden state so it can check results, which means a function that returns `rooms.get(code)` to a player hands them the secrets. Return only what the player should see.

QuickJS-NG runs inside the m-dash process. The memory, stack, and time limits bound what a function can consume, but a bug in the engine itself would be a bug in m-dash. That is the same trade-off every embedded-interpreter platform makes; m-dash keeps the engine current and gives it nothing but `ctx`.

## Templates

Studio's ⚡ Functions tab has six templates. The sources are in [`functions/`](./functions):

| Template | Shows |
| --- | --- |
| [`dailyReward`](./functions/daily-reward.js) | 50 coins once per player per day, in one atomic write. A second claim fails with `already_claimed`. |
| [`buyItem`](./functions/buy-item.js) | A shop: spend coins on an item. The filter only matches a wallet that can afford it, so coins never go negative. |
| [`submitRun`](./functions/submit-run.js) | Checking a result before it reaches a `writer: "server"` leaderboard: plausible times only, at most 10 runs a minute. |
| [`trivia`](./functions/trivia.js) | `ctx.ai` writes a multiple-choice question on the server, the answer is stored in `db`, and only the question reaches the player. Answering checks it, once. Falls back to built-in questions when AI is off. |
| [`payWinner`](./functions/pay-winner.js) | Runs on `room.end`: pays 25 coins to the winners of every finished [rules](./RULES.md) game, once each (the payout's `_id` is `event.id`), and counts their wins on a board. MongoDB named the winners, so nobody can claim a win they didn't get. |
| [`awardXp`](./functions/award-xp.js) | Runs on `room.end` and `board.best`: 10 XP for playing, 25 for winning, 5 for a new personal best on a server-written board, on every player's card, in every game. Every starter deploys it. |

Studio's ▶ Play (and 👥 2-Player Preview, CodePen, 🚀 Host) on a starter deploys the functions it uses if the game doesn't have them yet (yours win): `awardXp` for every starter, and `submitRun` for [Reaction Rush](./starters/reaction-rush.html), whose `reaction` board Studio also makes server-written. `submitRun` needs a server-written board, so players can't post to it directly and the function is the only way in. To set a board up yourself: `await mDash.boards.configure("reaction", { writer: "server" })` from a game admin login, or `PUT /v1/studio/apps/{id}/boards/{board}/writer` with `{ "writer": "server" }` from Studio (that one changes only `writer`).

## Deploying without Studio

Game admins (owner logins) can manage functions over HTTP, for example from CI:

| Method | Path | |
| --- | --- | --- |
| `PUT` | `/v1/fn/{name}` | Body `{ "source": "…", "access": "player" \| "admin" }`. Compiles, then saves; an `on` export subscribes it to events. |
| `GET` | `/v1/fn/{name}` | The function's source and settings |
| `DELETE` | `/v1/fn/{name}` | Removes it. Its data stays. |
| `POST` | `/v1/fn/{name}` | Calls it, body `{ "args": … }` → `{ "result": … }`. This is what `mDash.fn` sends; any signed-in player can call player functions. |

Studio uses `GET /v1/studio/function-templates`, `PUT /v1/studio/apps/{id}/boards/{board}/writer`, `GET /v1/studio/apps/{id}/functions`, `PUT|DELETE /v1/studio/apps/{id}/functions/{name}`, `POST /v1/studio/apps/{id}/functions/{name}/run` (body `{ args, source? }`; a `source` runs that draft without deploying, and for an event function `args` is the event to replay), and `GET /v1/studio/apps/{id}/functions/logs?name=…`.

Functions live in the `functions` collection (unique per game and name, with the events they listen for in `on`), their data in `fn_data`, per-game document counts in `fn_quota`, and call logs in `function_logs` (a TTL index deletes them after 3 days). Queued event runs live in `fn_events` until they finish, and `fn_once` remembers which event already paid which player XP (3 days). Each call reads the function's current source, so a deploy takes effect on the next call on every server.

## Functions, rules, or browser code?

| You want | Use |
| --- | --- |
| Turn-by-turn game logic inside a room (moves, cards, dice, a dealer) | [Rules](./RULES.md): each move is one atomic MongoDB update on the room |
| Logic outside a room: rewards, shops, inventories, XP and levels, checking results, paying winners | **Server functions** (`on: "room.end"` to react when a game ends) |
| Co-op or casual state among friends | Browser JS with `room.update()` ([BEST-PRACTICES.md](./BEST-PRACTICES.md)) |
| Logic expressions can't express, inside a room | A [WASM referee](./REFEREE.md) |

They combine: rules decide a game of Tic-Tac-Toe, and when MongoDB ends it, `payWinner` and `awardXp` run on their own.

Not yet: scheduled functions (timers, daily resets) and outbound `fetch`. Scheduled functions will run on the same worker as events.
