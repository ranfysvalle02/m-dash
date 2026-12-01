# The Database Is the Referee: Game Rules as One Atomic MongoDB Update

Every multiplayer game eventually asks the same question: **who decides?**

When player one hits, somebody has to check it's their turn, draw the card, add it up, and decide whether they busted. If a player's browser decides, the rules hold only until someone opens devtools. If a server decides, someone has to write, deploy, scale, and babysit that server for every game they ship.

**m-dash** went through three answers to this question in one week. The first two were reasonable. The third one is the reason this post exists: the rules now run inside MongoDB, as part of the same write that saves the move.

## Three Answers to "Who Decides?"

**1. A WebAssembly referee.** Our first authoritative mode compiled a rules module and ran it in `wasmtime` on every action — fast, fully authoritative, and sandboxed against a bare host ABI with a strict memory and instruction-fuel budget (the appendix *The referee we kept for the hard cases* sketches how it's bounded). It also asks a web developer who wanted to build Blackjack to write Rust or WAT, understand a host ABI, and think about fuel budgets. Nobody we showed it to wanted to.

**2. The host's browser.** So we moved the rules into ordinary JavaScript. One player's tab runs `room.host(handler)`, everyone else sends actions with `room.dispatch(action)`, and a server-side **Blind Vault** keeps shuffled decks and face-down cards out of every browser, including the host's. We added durable action queues and automatic host takeover so a closed tab never strands the table. It is easy to write and pleasant to use.

It still has a hole you can drive a truck through. The host's code decides what happens. The vault can hide the hole card from the host, but it can't stop the host's tab from paying itself 3:2 on a busted hand. For a party game among friends, fine. For a public table, no.

**3. The database.** The question that unlocked the third answer: *what does a referee actually do?* It reads the current state, checks some conditions, and computes the next state. MongoDB has done exactly that, atomically, for years. A query filter checks conditions. An update pipeline computes new fields from old ones. `findOneAndUpdate` does both in one operation, on one document, with no window between them.

A game's rules are a filter and a pipeline.

## A Rulebook Is a Filter and a Pipeline

Here is Tic-Tac-Toe without the win check:

```json
{
  "seats": 2,
  "state": { "board": [0, 0, 0, 0, 0, 0, 0, 0, 0], "turn": 0 },
  "actions": {
    "move": {
      "params": { "cell": { "type": "int", "min": 0, "max": 8 } },
      "require": [
        { "if": { "$eq": ["$state.turn", "$$seat"] }, "else": "Not your turn" },
        { "if": { "$eq": [{ "$arrayElemAt": ["$state.board", "$$action.cell"] }, 0] }, "else": "That square is taken" }
      ],
      "set": {
        "board": { "$setAt": ["$state.board", "$$action.cell", { "$add": ["$$seat", 1] }] },
        "turn": { "$subtract": [1, "$state.turn"] }
      }
    }
  }
}
```

When a player calls `room.act("move", { cell: 4 })`, m-dash builds one `findOneAndUpdate` against the room document:

- **The filter** matches this room, still open, with the mover as a member, at the `stateVersion` they last saw, and with `$expr` set to every `require` check joined by `$and`.
- **The update pipeline** has a `$set` stage per step that rewrites `state.board` and `state.turn`, then a stage that bumps `stateVersion`.

If the document matches, MongoDB applies the pipeline and returns the new document, which goes back to the mover and out to everyone else through the same change-stream fan-out every room already uses. If it doesn't match, nothing was written, and m-dash runs the same checks once more in an aggregation with `$switch` to find the first one that failed, so the player sees `"Not your turn"` instead of a generic error. If no check failed, someone else moved first; m-dash re-reads the room and tries again.

The `require` and `set` blocks are plain MongoDB aggregation expressions. A JSON author already knows most of them, and the rest are in the manual. m-dash adds a handful of helpers that expand into standard operators: `$setAt` (an array with one element replaced), `$setKey` / `$getKey` (computed object keys), `$roll`, `$shuffle`, `$lineWinner` (any grid game's line check), and `$call` for reusable `define`s. None of them is a new runtime. By the time MongoDB sees the pipeline, it is all `$map`, `$cond`, `$let`, and `$reduce`.

## Why It Can't Be Cheated

**The check and the write are the same operation.** There is no moment where the rules have said yes and the database hasn't written yet. Two players racing for the same turn both send a filter that requires `turn == my seat` at `stateVersion == 7`; MongoDB lets exactly one of them match. Our test suite fires eight copies of one roll at two different m-dash nodes and asserts that exactly one applies.

**Player input never becomes code.** This was the part we were most careful about, because "build a MongoDB pipeline from what the user sent" is the opening line of every injection post-mortem. Two layers stop it:

1. Every parameter is declared (`int` 0–8, `string` up to 64 characters, `oneOf` a list) and checked before anything reaches MongoDB. Undeclared parameters are rejected.
2. Validated parameters reach the pipeline only as a `$let` variable bound to `{ $literal: … }`. A player who sends `{ "cell": "$state.secret" }` gets a `400` for the wrong type, and even a declared string parameter containing `"$state.secret"` is stored as those thirteen characters. Expressions read `$$action.cell`; they never splice the value in.

The rulebook itself is the creator's code, so it is checked differently: field paths must start at `$state` or `$members`, system variables like `$$ROOT` are refused, and server-side JavaScript (`$function`, `$accumulator`, `$where`) is rejected at deploy time.

**Hidden information is filtered on the way out, not trusted on the way in.** Rules read and write `state.secret` freely, and the projection layer m-dash already had removes it from every HTTP response, WebSocket frame, and SSE replay. `state.private[uid]` reaches only that player. In Blackjack the shoe and the hole card live in `secret`; no browser ever receives them, because nothing in the rules room can ask for them.

**Every other door is closed.** In a rules room, direct state writes, the Blind Vault, and host action queues all return `403`. `room.act` is the only way in.

## The Dealer Is a `$reduce`

Blackjack was the test of whether this idea was real or a toy. It needs a shuffle, hidden cards, turn order across up to four players, ace arithmetic, a dealer who draws until 17, and payouts.

- **The shuffle** is `$map` each card to `{ r: $rand, v: card }`, `$sortArray` by `r`, and `$map` back. MongoDB rolls the dice.
- **Hand values** are a `define` with a parameter: sum the ranks counting aces as 1, then add 10 if there's an ace and it doesn't bust.
- **Turn order** is an `after` step that runs following every action: `turn` becomes the first seat whose status is still `playing`.
- **The dealer** is a second `after` step that fires only when no seat is still playing. It's a `$reduce` over twelve iterations that keeps drawing from the shoe while the total is under 17 (twelve is enough for any hand, and `$reduce` never runs away). A third step settles every seat with a `$switch` and pays out.

All of that happens inside the write that saves the last player's `stand`. No tab is "the dealer." The dealer is the database.

The starter page that plays it is mostly rendering. The game logic on the client is `room.act("deal")`, `room.act("hit")`, `room.act("stand")`, and `room.act("rebuy")`.

## What a Code Review Caught

We had a second reviewer read the change before we called it done. It found four real bugs, and two of them are worth sharing because they're the kind of thing that only shows up when a database is the referee.

**Seats shifted when someone left.** We first computed `$$seat` as the mover's index in the room's `members` array. When a player leaves, m-dash removes them from that array, so everyone after them moves down one. In Sealed Rock-Paper-Scissors, if seat 0 left after seat 1 had thrown, the remaining player became seat 0 and could throw *again*, while a newcomer in seat 1 was told they'd already thrown. Seat numbers are identities; array indexes are not. Seats are now settled inside every move: the previous seating is kept, leavers become `null`, and newcomers take the first empty chair. The result is stored on the room, and the browser computes the same function for `room.seats` so pages and rules always agree.

**Object values merged instead of replacing.** In an update pipeline, `$set: { "state.secret": { "deck": [...] } }` with a bare object doesn't replace `secret`; it treats the object as a nested field spec and merges it, and against an array it applies to every element. A "reset" action would quietly keep the old hole card. The compiler now always emits values as expressions, so a `set` means what it says.

The other two were game logic: finished games stayed `open`, so quick match could seat a newcomer in a decided match (rulebooks can now set the room's status), and a dealer blackjack only pushed against a player's three-card 21 instead of beating it.

## Testing Rules Before Players Do

Because the rules are MongoDB expressions, MongoDB can test them without touching a room. Two places use the `$documents` stage, which runs a pipeline against documents you provide inline:

- **At deploy time**, m-dash runs every action's guard and update pipeline against a scratch room with a filter that matches nothing. MongoDB parses every expression, so `$addd` or a wrong argument count fails at deploy with MongoDB's own error message, not halfway through a match.
- **In Studio**, the **📜 Game Rules** tab runs a move against any state you type, with the exact pipeline a live room would use, and shows the next state plus what each player would receive. Nothing is saved.

Deployed rulebooks live in a `room_rules` collection. Every node caches them and drops its copy when the change stream reports an edit, so a redeploy reaches live rooms within moments, which makes fixing a rule mid-playtest unremarkable.

## The Costs We Chose to Pay

**Rules are expressions, not programs.** There are no loops beyond bounded `$map` and `$reduce`, no recursion, and no early return. That's a feature for safety and a cost for anything like a chess engine. Deep search and long simulations still belong in a sandboxed WASM referee, which m-dash keeps for exactly that — the appendix *The referee we kept for the hard cases* covers it.

**Aggregation syntax is verbose.** `{ "$arrayElemAt": ["$state.board", "$$action.cell"] }` is not `board[cell]`. Helpers and `define`s take the edge off, and generative models write this syntax fluently, but a game in a rulebook is longer than the same game in JavaScript.

**Nothing happens until someone acts.** A rulebook can't run a timer. Blackjack stores a `deadline` from MongoDB's own `$$NOW` and lets any player stand for a seat whose clock ran out; the page sends that move when its clock says time's up. Scheduled server-side moves are future work.

**The work moves to the primary.** Each move is one write, and the pipeline evaluates on the replica set primary. For turn-based games that's a few writes a second per room, which is what rooms already cost. For 60 Hz movement it's the wrong tool; m-dash relays those over WebRTC, as before.

**`$rand` is fair, not cryptographic.** It is fine for cards and dice in a game. It is not what you'd use to deal real-money poker.

**There are a few sharp MongoDB edges.** A missing field is not `null`. `$arrayElemAt` with `-1` returns the last element. A conditional `set` on a nested path creates its parent even when skipped, so the compiler now requires that parent to be declared. There are a handful more like these, and Studio's simulator — which runs your move against a state you type and shows the next state — is the fastest way to find them.

## Who Decides, Now

| Your game | Where the rules run |
| --- | --- |
| Anything a player would cheat at: turns, cards, dice, sealed picks, a dealer | Inside MongoDB, from a rulebook |
| Co-op, party, casual, among friends | In the browser, with `room.update()` or a host tab and the Blind Vault |
| Logic expressions can't express | A sandboxed WASM referee |
| Logic outside a room: rewards, shops, XP, paying the winner | A **server function**: one JS file, sandboxed, with the game's own collections; add `export const on = "room.end"` and it runs by itself when MongoDB ends a game |

Four rulebooks ship built in, so the most common games need no deploy at all:

```js
mDash.ui.lobby(el, { mode: "blackjack", maxPlayers: 4, solo: true, rules: "blackjack",
  onEnter(room) { return room.sync(() => render(room.state)); } });
```

That line gets you sign-in, matchmaking, invite links, a shuffled shoe nobody can see, enforced turns, and a dealer that plays itself. Even the AI game generator in Studio picks these rulebooks on its own when asked for Blackjack, so a vibe-coded table is as cheat-proof as a hand-written one.

The best server is the one you don't have to run. For game rules, it turns out we already had it.

---

### Appendix: Anatomy of One Move

`room.act("hit")` in a Blackjack room becomes, roughly:

```js
db.rooms.findOneAndUpdate(
  {
    _id: "<appId>:r:K7Q2M", status: { $ne: "closed" }, "members.userId": "<uid>",
    writePolicy: "rules", stateVersion: 12,
    $expr: { $and: [
      /* each require, wrapped in $let { me: {$literal: uid}, action: {$literal: params}, seats, seat, players } */
    ] }
  },
  [
    { $set: { __rulesPrev: "$state", rulesSeats: /* settle seats */ } },
    { $set: { "state.seats": /* the hit */, "state.secret.shoe": /* one card shorter */ } },
    { $set: { "state.turn": /* next playing seat */, "state.deadline": /* $$NOW + 30 s */ } },   // after
    { $set: { "state.secret.run": /* dealer $reduce, only when nobody is playing */ } },        // after
    { $set: { "state.phase": /* settled? */, "state.seats": /* payouts */ } },                 // after
    { $set: { __rulesOver: { $gt: [{ $bsonSize: "$state" }, 32768] }, __rulesStatus: /* status */,
              __rulesEnd: /* end.when ? { key: round, winners, players } : null */ } },
    { $set: { state: { $cond: ["$__rulesOver", "$__rulesPrev", "$state"] },
              stateVersion: { $cond: ["$__rulesOver", "$stateVersion", { $add: ["$stateVersion", 1] }] },
              status: /* rulebook status */, rulesEnd: "$__rulesEnd", updatedAt: "$$NOW" } },
    { $unset: ["__rulesPrev", "__rulesOver", "__rulesStatus", "__rulesEnd"] }
  ],
  { returnDocument: "after" }
)
```

- The size guard runs inside the pipeline: a move that would grow `state` past 32 KB restores the previous state and leaves `stateVersion` alone, which the caller detects and reports.
- Each `$set` stage reads the state as the previous stage left it, which is why a rulebook's list of steps runs in order.
- The post-image goes out through the rooms change stream with per-viewer projection, so the mover's response and everyone's live frame come from the same document.
- `rulesEnd` is the rulebook's `end` block — who played and who won, decided in the same write. When its key changes (a settled round) and the game has a server function listening for `room.end`, the move runs inside a transaction that also queues the event, so payouts and XP follow every finished hand without the page reporting anything.

### Appendix: the referee we kept for the hard cases

A rulebook is a filter and a pipeline, which is perfect for turns, cards, and dice but can't run a chess search or a long physics rollout — there are no unbounded loops in aggregation. So m-dash keeps the WebAssembly referee from its first authoritative mode for exactly those. A creator attaches a compiled `.wasm` module (or `.wat` edited live in Studio's simulator) to a room mode; from that moment, clients in that mode can only submit *actions*, never *outcomes*, and a direct state write returns `403`. Each action instantiates the cached module into a fresh `wasmtime::Store` against a bare `Linker` with **zero WASI** — no sockets, no filesystem, no clock — bounded by a 2 MB linear-memory ceiling, a 256 KB call stack, and an instruction-fuel budget that *traps* a runaway loop instead of hanging the node. Modules compile once and are cached by SHA-256 as a pre-linked instance, so a warm Tic-Tac-Toe move runs in roughly 10 µs. It commits through the same `stateVersion` compare-and-swap and change-stream fan-out as a rulebook move — the only difference is a Turing-complete referee for the rare game that earns one. The guest module sees nothing but a narrow buffer-and-state ABI the host provides — `caller_seat`, `member_count`, `read_input`, `set_output`, `board_get`/`board_set`, `secret_*`, `private_*`, `random_u32`, and `reject` — so a referee can read the move and the board, write the next state, keep hidden cards hidden, and roll server-seeded dice, and do nothing else at all.

### Further Reading

- **[MongoDB Manual: Updates with Aggregation Pipeline](https://www.mongodb.com/docs/manual/tutorial/update-documents-with-aggregation-pipeline/)** — The update form every move compiles to.
- **[MongoDB Manual: `$expr`](https://www.mongodb.com/docs/manual/reference/operator/query/expr/)** — Aggregation expressions inside a query filter, which is where `require` checks run.
- **[MongoDB Manual: `$documents`](https://www.mongodb.com/docs/manual/reference/operator/aggregation/documents/)** — Running a pipeline on inline documents, used for deploy-time checks and Studio's simulator.
- **[MongoDB Manual: `$rand`](https://www.mongodb.com/docs/manual/reference/operator/aggregation/rand/)** and **[`$sortArray`](https://www.mongodb.com/docs/manual/reference/operator/aggregation/sortArray/)** — The two operators behind every shuffle.
