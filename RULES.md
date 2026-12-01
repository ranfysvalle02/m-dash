# Game rules that run inside MongoDB

Your game's rules live in a JSON **rulebook**. When a player moves, m-dash turns the move into **one atomic MongoDB update**: the checks go in the query filter, the state changes go in an update pipeline, and MongoDB applies both together or not at all. No player's browser decides anything, there is no host to trust, and there is no game server for you to write or run.

```js
mDash.ui.lobby(document.getElementById("lobby"), {
  mode: "ttt", maxPlayers: 2,
  rules: "tic-tac-toe",                              // built in: nothing to deploy
  onEnter(room) {
    const stop = room.sync(() => render(room.state));
    board.onclick = (e) => room.act("move", { cell: Number(e.target.dataset.cell) })
      .catch((err) => say(err.message));             // "Not your turn", "That square is taken", …
    return stop;
  },
});
```

That is the whole multiplayer part of [Neon Tic-Tac-Toe](./starters/tic-tac-toe.html). Open devtools and call `room.act("move", { cell: 0 })` out of turn, or try to write the board directly: MongoDB refuses both.

Don't want to write the JSON by hand? Studio's **🤖 Rules Builder AI** (📜 Game Rules tab, when the m-dash has a model key) turns a plain-words description — "two-player Connect Four", "a dice game, first to 50" — into a complete rulebook, simulates it safely on a scratch room, fixes it from the real error, and shows the MongoDB behind each check so you learn as you go. *Use this draft →* drops it into the editor; you review and Deploy.

- [Use a built-in rulebook](#built-in-rulebooks)
- [Write your own in five minutes](#write-your-own)
- [How a move runs](#how-a-move-runs)
- [Reference](#reference)
- [Deploying and which rooms follow which rules](#deploying)
- [When to use something else](#when-to-use-something-else)

## Built-in rulebooks

Pass `rules: "<id>"` to `mDash.ui.lobby`, `mDash.rooms.create`, or `mDash.rooms.quickMatch`. The room mode is still yours to pick; the rulebook travels with the room. Quick match only pairs players who asked for the same rules, and Tic-Tac-Toe, Sealed RPS, and a running Dice Race mark their room `playing` after the first move, so nobody is matched into a game already under way. The sources are in [`rules/`](./rules) and are good templates for your own.

| `rules` | Seats | Moves (`room.act`) | `room.state` |
| --- | --- | --- | --- |
| [`tic-tac-toe`](./rules/tic-tac-toe.json) | 2 | `"move", { cell: 0..8 }` | `board` (9 × `0` empty, `1` seat 0, `2` seat 1), `turn` (seat), `winner` (`0` none, `1`, `2`, `3` draw), `moves` |
| [`sealed-rps`](./rules/sealed-rps.json) | 2 | `"throw", { move: 1 \| 2 \| 3 }` (rock, paper, scissors) | `locked` (how many threw), `winner` (`0`, `1`, `2`, `3` draw), `reveal0` / `reveal1` once both threw, `private[yourUid].move` (only your own) |
| [`blackjack`](./rules/blackjack.json) | 1–4 | `"deal"`, `"hit"`, `"stand"`, `"rebuy"` | `phase` (`betting`, `playing`, `settled`), `round`, `turn` (index into `seats`), `deadline` (epoch ms), `seats[]` (`uid`, `chips`, `bet`, `cards`, `value`, `status`, `outcome`), `dealer` (`cards`, `value`, `busted`, `hidden`) |
| [`dice-race`](./rules/dice-race.json) | 2–4 | `"roll"` on your turn, `"reset"` after a win | `scores` (uid → total), `turn` (uid, `null` before the first roll), `lastRoll` (`uid`, `value`), `winner` (uid or `null`) |

In Blackjack the database is the dealer: `deal` shuffles a 52-card shoe with MongoDB's `$rand` into `state.secret`, deals two cards per seat and one face-up dealer card, and keeps the hole card secret. When the last seat stands or busts, the same write reveals the hole card, draws to 17, and pays out (blackjack 3:2). The shoe and the hole card never reach any browser. Each turn has a 30-second clock (`deadline`), checked against MongoDB's own `$$NOW`: once it runs out, or if the player left the room, any player may `stand` for that seat, so a closed tab never stalls the table.

Every built-in rulebook declares an [`end`](#when-a-game-ends), so a game's [server functions](./FUNCTIONS.md#run-on-game-events) can pay winners or award XP when one finishes, with no code in the page.

## Write your own

A rulebook for Tic-Tac-Toe without the win check:

```json
{
  "name": "Tic-Tac-Toe",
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

Read it top to bottom:

1. **`state`** is what every new room in this mode starts with. Players can't supply their own.
2. **`seats: 2`**: the table has two seats; anyone else in the room watches. `$$seat` is the mover's seat, and seats never shift (see [Seats](#seats)).
3. **`params`** declare what a move carries. `room.act("move", { cell: 9 })` is rejected before MongoDB sees it, and so is any parameter you didn't declare.
4. **`require`** lists checks in order. The first one that fails rejects the move, and its `else` text is the error message the player sees.
5. **`set`** says what changes, as MongoDB aggregation expressions. `$state.board` reads the current board, `$$seat` is the mover's seat, `$$action.cell` is their parameter, and `$setAt` returns the board with one square replaced.

Then:

1. In **m-dash Studio → 📜 Game Rules**, paste it, set the room mode (say `ttt`), and press **Run in MongoDB** with `{ "type": "move", "cell": 4 }` to see the next state and exactly what each player receives. Change the seat or the state and try again.
2. Press **Deploy to Mode**. m-dash asks MongoDB to parse every expression first, so a typo like `$addd` fails now, with MongoDB's own error, not halfway through a match.
3. In your game, open rooms in that mode (`mDash.ui.lobby(el, { mode: "ttt", … })`). No `rules` option is needed: rules deployed to a mode govern every new room in it.

Redeploying applies to live rooms immediately, so you can fix a rule mid-playtest.

To add the win check and draw, the built-in [`tic-tac-toe`](./rules/tic-tac-toe.json) uses a second step (a list of steps runs in order, each seeing the previous one's result):

```json
"set": [
  { "board": { "$setAt": ["$state.board", "$$action.cell", { "$add": ["$$seat", 1] }] },
    "turn": { "$subtract": [1, "$state.turn"] },
    "moves": { "$add": ["$state.moves", 1] } },
  { "winner": { "$ifNull": [
      { "$lineWinner": { "board": "$state.board", "empty": 0,
                         "lines": [[0,1,2],[3,4,5],[6,7,8],[0,3,6],[1,4,7],[2,5,8],[0,4,8],[2,4,6]] } },
      { "$cond": [{ "$eq": ["$state.moves", 9] }, 3, 0] } ] } }
]
```

## How a move runs

`room.act("move", { cell: 4 })` (HTTP `POST /v1/rooms/{code}/action` or WebSocket `room.action`) does this:

1. **Validate.** m-dash finds the action, checks every parameter against its declared type and range, and rejects unknown ones (`400`).
2. **Bind.** The parameters become `$$action` inside `{ $literal: … }`, and the mover's uid becomes `$$me` the same way. A player who sends `{ cell: "$state.secret" }` gets a `400` for the wrong type, and even a declared string parameter is only ever data, never a field path or an operator.
3. **One write.** A single `findOneAndUpdate`:
   - **filter**: this room, still open, the mover is a member, the `stateVersion` they were looking at, and `$expr` = every `require` check.
   - **update pipeline**: settle the [seats](#seats), one `$set` stage per step (yours, then the rulebook's `after` steps), the size check, the rulebook's `status` and [`end`](#when-a-game-ends), and `stateVersion + 1`.
4. **Result.** If it matched, the new state goes back to the mover and fans out to everyone else through the normal change-stream path, projected per player. If it didn't, m-dash asks MongoDB which `require` failed first and returns its message as `422 rule_rejected`. If none failed, someone else moved first; m-dash re-reads the room and tries again.

Because MongoDB evaluates the checks and writes the result in the same operation, two players racing for the same turn can't both win: exactly one move applies (the test suite fires eight copies of one move at two servers and checks that). A move that would grow `state` past 32 KB is undone inside the same write and rejected. A rule that breaks at runtime (say, `$arrayElemAt` on something that isn't an array) returns `400 rule_error` with MongoDB's message and changes nothing.

## Reference

### Rulebook

| Key | Required | Meaning |
| --- | --- | --- |
| `name` | No | Shown in Studio (1–80 characters). |
| `description` | No | Up to 500 characters. |
| `seats` | No | How many seats the table has; members without one get "You're watching". Without it every member gets a seat. See [Seats](#seats). |
| `state` | No | Starting state for every new room (an object, ≤ 32 KB). |
| `define` | No | Reusable expressions, called with `$call`. |
| `actions` | Yes | `name → { params, require, set }`. Names start with a letter; letters, digits, `_`, `-`. |
| `after` | No | Steps appended to every action (turn advance, scoring, a dealer that plays when the last seat is done). |
| `status` | No | An expression evaluated after every accepted move. `"open"`, `"playing"`, or `"closed"` becomes the room's status (quick match only seats players in `open` rooms; `closed` ends the room a minute later); anything else leaves it unchanged. |
| `end` | No | `{ when, key, winners, players }`: when the game (or a round) is over and who won. Raises `room.end` for the game's [server functions](./FUNCTIONS.md#run-on-game-events). See [When a game ends](#when-a-game-ends). |

### Actions

- **`params`**: `name → { type, min, max, maxLength, oneOf, optional }`. Types: `int`, `number`, `string` (default `maxLength` 64, up to 1024), `bool`. `oneOf` lists the allowed values (and implies the type when `type` is omitted). Missing optional params are `null`.
- **`require`**: a list of `{ "if": <expression>, "else": "message" }`, checked in order. The move goes through only if every `if` is truthy (not `false`, `null`, `0`, or missing).
- **`set`**: an object of `"state.path": <expression>`, or a list of such steps. A step may be conditional: `{ "if": <expression>, "set": { … } }` changes those paths only when the condition holds.
  - Paths are names joined by dots, written relative to `state` (`"board"`, `"secret.shoe"`, `"dealer.value"`). To change an array element, set the whole array with `$setAt`.
  - Every expression in one step reads the state as it was **before** that step; the next step sees the result. One step can't write both a path and something inside it (`"dealer"` and `"dealer.cards"`); split them.
  - Setting a path to `"$$REMOVE"` deletes it.
  - A conditional step that sets a nested path (`"secret.run"`) needs its parent (`secret`) declared as an object in `state`; MongoDB would otherwise create the parent even when the step is skipped, so deploy refuses it.

Calling an action from the game:

```js
await room.act("hit");                        // no params
await room.act("move", { cell: 4 });          // type + params
await room.act({ type: "move", cell: 4 });    // the same, as one object
await room.act({ cell: 4 });                  // rulebooks with exactly one action may omit the type
```

`room.act` resolves with `{ state, stateVersion, status, action }` and rejects with an `Error` whose `.code` is `rule_rejected` (and `.message` is your `else` text), `unknown_action`, `bad_request`, or `version_conflict`.

### What expressions can read

| Name | Value |
| --- | --- |
| `$state`, `$state.<path>` | The room's state, including `secret` and `private`. |
| `$members`, `$members.userId` | Room members in join order: `userId`, `username`, `displayName`, `avatar`, `joinedAt`. |
| `$$me` | The mover's uid. |
| `$$seats` | One uid per seat, `null` where a player left. |
| `$$seat` | The mover's seat index (`-1` when watching). |
| `$$players` | How many seats are filled. |
| `$$action` | The validated parameters, e.g. `$$action.cell`. |
| `$$NOW` | The current time (MongoDB's). |

Any other field path (`"$board"`) is rejected at deploy time with a hint to write `"$state.board"`.

### Helpers

| Helper | Does |
| --- | --- |
| `{ "$setAt": [array, index, value] }` | The array with one element replaced (out-of-range indexes change nothing). |
| `{ "$setKey": [object, key, value] }` | The object with one key set; the key can be computed, e.g. `$$me` for `private`. |
| `{ "$getKey": [object, key] }` | The value at a computed key, or `null`. |
| `{ "$roll": 6 }` | A random integer 1–6, rolled by MongoDB. |
| `{ "$shuffle": array }` | A shuffled copy, using MongoDB's `$rand`. A literal list is shuffled as written: `{ "$shuffle": ["A", "B", "C"] }`. |
| `{ "$lineWinner": { "board", "lines", "empty"? } }` | The value that fills any listed line of board indexes, else `null`. `empty` (default `null`) never wins. Works for any grid game you can list lines for. |
| `{ "$call": "name" }`, `{ "$call": ["name", arg, …] }` | Expands a `define`. |

Defines are either a plain expression (`"turnUid": { … }`) or a function with named params (`"total": { "params": ["cards"], "in": { … "$$cards" … } }`). They can call each other but not recursively.

Everything else is ordinary MongoDB aggregation: `$cond`, `$switch`, `$let`, `$map`, `$filter`, `$reduce`, `$arrayElemAt`, `$slice`, `$concatArrays`, `$size`, `$in`, `$indexOfArray`, `$mergeObjects`, `$sum`, `$add`, `$mod`, `$toInt`, `$substrCP`, and the rest. Server-side JavaScript (`$function`, `$accumulator`, `$where`) and the system variables `$$ROOT`, `$$CURRENT`, `$$USER_ROLES`, `$$CLUSTER_TIME`, `$$SEARCH_META` are refused.

Things that trip people up, because they're how MongoDB works:

- A missing field is not `null`: `{ "$eq": ["$state.winner", null] }` is `false` when `winner` doesn't exist. Put every field you test in `state`, even as `null`.
- `{ "$arrayElemAt": [array, -1] }` is the **last** element. Check an index with `$gte: [i, 0]` before using one that came from `$indexOfArray`.
- Three-argument `$slice` needs a positive count: `{ "$slice": [array, start, 52] }` is fine when fewer remain.

### Seats

Seats are chairs at the table, not positions in the member list. When a player leaves, their seat stays empty (`null` in `$$seats`) instead of everyone moving down one, so state keyed by seat (`board`, `moves`, `turn`) keeps belonging to the right players. The next player to join, in join order, takes the first empty seat. With `seats: N`, members beyond N seats watch until a seat frees up.

m-dash settles seats inside every move and stores them on the room as `rulesSeats`. In the game, read them as `room.seats` (one userId per seat, `null` when empty) and `room.mySeat` (your seat, `-1` when watching); the embed computes them the same way the server does, joins and leaves included.

State keyed by uid (`private`, the Blackjack `seats[].uid`, the Dice Race `scores`) never depends on seats at all, which is the most robust choice for games where players come and go.

### When a game ends

`end` tells m-dash when a game is over and who won, so [server functions](./FUNCTIONS.md#run-on-game-events) can pay out, award XP, or record results without any code in the page:

```json
"end": {
  "when": { "$ne": ["$state.winner", 0] },
  "winners": { "$cond": [{ "$in": ["$state.winner", [1, 2]] }, [{ "$arrayElemAt": ["$$seats", { "$subtract": ["$state.winner", 1] }] }], []] }
}
```

| Key | Required | Meaning |
| --- | --- | --- |
| `when` | Yes | True once the game (or round) is over. |
| `key` | No | Tells one end from the next. Blackjack uses `"$state.round"`, so every settled round is its own end, even when a round settles on the deal. Without it, a room ends once until `when` turns false again (a Dice Race `reset`). |
| `winners` | No | An array of userIds. Default: none (a draw). |
| `players` | No | An array of userIds who took part. Default: every seated player. Blackjack counts only the seats dealt into the round. |

The expressions read the state after the move, with the same variables as a `set` (`$$seats`, `$$me`, …) and the same checks. MongoDB evaluates them in the same update as the move and stores the result on the room as `rulesEnd`. When `key` changes, and the game has a function listening for `room.end`, the move and the event commit in one transaction: an ended game always reaches its functions, and a rejected move never does.

### Hidden information

| Key | Who receives it |
| --- | --- |
| `state.secret` | Nobody. Only your rules read it: shoes, hole cards, sealed picks, answers. |
| `state.private[uid]` | Only that player (everyone else gets `private: {}` without it). Write it with `{ "$setKey": ["$state.private", "$$me", …] }`. |
| Everything else in `state` | Every player. |

The filtering happens on every path out of the server: HTTP responses, WebSocket and SSE fan-out, and `Last-Event-ID` replay.

### Limits

| | Limit |
| --- | --- |
| Rulebook source | 64 KB |
| Actions / defines | 32 / 32 |
| `require` checks per action | 32 |
| Steps per action (plus `after`) | 16 each |
| Params per action | 16 |
| Expression nesting | 64 levels |
| Room `state` | 32 KB |
| Action payload | 8 KB |
| Moves per player | 40 burst, 4 per second |

## Deploying

**Studio → 📜 Game Rules** lists the rules deployed to each mode, loads templates, deploys, and runs moves in MongoDB against a scratch room (`$documents`) without saving anything, showing the full next state and each player's view.

Over HTTP with a game admin token (owner/admin role):

| Method | Path | |
| --- | --- | --- |
| `PUT` | `/v1/rooms/modes/{mode}/rules` | Body `{ "rules": { … } }`. Validates, asks MongoDB to parse it, saves, and applies to live rooms. |
| `GET` | `/v1/rooms/modes/{mode}/rules` | Name, seats, and each action's params (any player); plus `source` for admins. |
| `DELETE` | `/v1/rooms/modes/{mode}/rules` | Removes them. Live rooms in that mode stop accepting moves (`409 rules_missing`). |

From the SDK, `mDash.rooms.rules.get(mode)`, `.put(mode, rules)`, and `.remove(mode)` call the same endpoints. Studio uses `GET /v1/studio/rules-templates`, `GET /v1/studio/apps/{id}/rules`, `PUT|DELETE /v1/studio/apps/{id}/rules/{mode}`, and `POST /v1/studio/apps/{id}/rules/simulate`.

Rulebooks are stored in the `room_rules` collection (unique per game and mode). Every node caches them and drops its copy when the change stream reports an edit, so a deploy reaches every server within moments.

### Which rooms follow which rules

When a room is created (directly, by the lobby, or by quick match), m-dash picks its governance in this order:

1. **Rules deployed to the room's mode.** Always win; a requested built-in is ignored (`room.rules === "deployed"`).
2. **An enforced WASM referee on the mode.** The mode keeps its referee. A mode can't have both: deploying one while the other exists returns `409` (`mode_has_referee` / `mode_has_rules`).
3. **The built-in the client asked for** (`rules: "blackjack"`; `room.rules === "blackjack"`).
4. Otherwise the requested `writePolicy` (`any` or `host`).

A rules room has `writePolicy: "rules"`. In it, `PUT /state` (`room.update` / `setState`), the Blind Vault, and host intents (`room.dispatch`) return `403`: `room.act` is the only way in. Rooms opened before rules were deployed to their mode reject `room.act` with `403`; open a new room.

### Errors

| Status | `code` | Meaning |
| --- | --- | --- |
| `422` | `rule_rejected` | A `require` check failed. `err.message` is its `else` text. |
| `400` | `bad_request`, `unknown_action` | Bad or undeclared parameter, no such action, or a move that would grow `state` past 32 KB. |
| `400` | `rule_error` | The rule itself failed inside MongoDB (message included). Nothing changed. |
| `400` | `invalid_rules` | Deploy rejected: the message says where. |
| `403` | `forbidden` | Not a member, a state write in a rules room, or a room opened before the mode's rules. |
| `409` | `rules_missing` | The room's rules were deleted. |
| `409` | `no_rules` | `room.act` in a room without rules (open it with `rules`, or use `room.update()`). |
| `409` | `version_conflict` | Lost a race three times in a row, or `ifVersion` was stale. Retry. |

## When to use something else

| Your game | Use |
| --- | --- |
| Turn-based, cards, dice, sealed picks, a dealer, anything competitive | **Rules** (this guide) |
| Co-op, party, drawing, casual; you trust the players | Browser JS with `room.update()` ([BEST-PRACTICES.md](./BEST-PRACTICES.md)) |
| 30–60 Hz movement and physics | WebRTC via `room.signal`, with rules or `room.update` for checkpoints |
| Logic aggregation expressions can't express (deep search, long simulations) | A [WASM referee](./REFEREE.md) |
| Rewards, shops, inventories, XP, or paying the winner after a game | A [server function](./FUNCTIONS.md) on `room.end` (`payWinner` and `awardXp` run by themselves when MongoDB ends the game) |

Rules have no timers: nothing happens until someone acts. For turn clocks, store a deadline in state (`{ "$add": [{ "$toLong": "$$NOW" }, 30000] }`) and let a `require` allow any player to skip a seat whose deadline passed, exactly as `blackjack` does; the page just sends that move when its own clock says the time is up.
