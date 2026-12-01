# Where Game Logic Runs

Pick by how much you need to trust the players:

| Your game | Where the rules run | Guide |
| --- | --- | --- |
| Competitive: turns, cards, dice, sealed picks, a dealer, ranked play with strangers | **Inside MongoDB**, from a JSON rulebook. Every `room.act(...)` is one atomic update; no player, not even whoever opened the room, can bend a rule | **[RULES.md](./RULES.md)** (Option 1) |
| Casual, co-op, party; you trust the table | **In the browser**: `room.update()`, or a host tab with `room.host()` + the Blind Vault for hidden cards | Option 2 below |
| Logic aggregation expressions can't express (deep search, long simulations) | **A sandboxed WebAssembly referee** on the server | Option 3 below |
| Logic outside any room: rewards, shops, inventories, result checks, payouts, XP | **A server function**: one JS file, called with `mDash.fn(name, args)`, or run by itself on `room.end` when a rules game finishes, with the game's own MongoDB collections | **[FUNCTIONS.md](./FUNCTIONS.md)** |

---

## Option 1 (Recommended for competitive games): Rules That Run Inside MongoDB

```js
mDash.ui.lobby(el, {
  mode: "blackjack", maxPlayers: 4, solo: true,
  rules: "blackjack",                        // built in: tic-tac-toe, sealed-rps, blackjack, dice-race
  onEnter(room) {
    const stop = room.sync(() => render(room.state));
    hitBtn.onclick = () => room.act("hit").catch((err) => say(err.message));
    return stop;
  },
});
```

MongoDB shuffles with `$rand`, keeps the shoe and hole card in `state.secret` (never sent to any browser), enforces turn order, plays the dealer, and pays out, all inside the same write as each move. Your own game is a rulebook of `params`, `require` checks, and `set` steps deployed in Studio → **📜 Game Rules**. [RULES.md](./RULES.md) is the full guide, and [Neon Blackjack](./starters/blackjack.html) is the complete example.

---

## Option 2: Browser JS + Server-Blind Vault

Here your JavaScript runs the rules. In `any` rooms every player writes state with `room.update()`; in `host` rooms the host's tab runs a handler and everyone else sends it actions. The Blind Vault still keeps decks and face-down cards out of every browser, but the host's code decides what happens, so a host could bend the rules. When that matters, use Option 1.

### Tutorial: Blackjack against a bot dealer in browser JS, in 3 steps

**1. Open a host-governed room and sync automatically:**

```js
await mDash.auth.guest();                                   // a player, no sign-up form
const room = (await mDash.rooms.joinInvite())               // followed a friend's invite?
  ?? await mDash.rooms.create({ mode: "blackjack", visibility: "private", writePolicy: "host", maxPlayers: 4 });
room.pinInvite();                                           // the page URL is the invite link
const stopSync = room.sync(() => render(room.state));
await stopSync.ready;
```

**2. Register your host game loop (and the bot dealer) in plain JavaScript. Bots are ordinary code: no AI service, no key:**

```js
room.host(async (action, { state, callerId, reject }) => {
  if (action.type === "deal") {
    // Runs atomically on the server; the shuffled 52-card shoe & dealerHole never touch any browser!
    await room.vault.run([
      { op: "shuffle", deck: "shoe" },
      { op: "draw", deck: "shoe", count: 2, to: `players.${callerId}.cards` },
      { op: "draw", deck: "shoe", count: 1, to: "dealer.cards" },
      { op: "drawHidden", deck: "shoe", key: "dealerHole", count: 1 },
      { op: "patch", set: { phase: "playing" } },
    ]);
  }
  if (action.type === "stand") {
    await room.deck.reveal("dealerHole", { to: "dealer.cards", append: true });
    while (handValue(room.state.dealer.cards) < 17) {
      await room.deck.draw("shoe", { count: 1, to: "dealer.cards", append: true });
    }
    await room.patch({ phase: "settled" });
  }
});
```

**3. Any player (solo host or remote friend) triggers actions with one line:**

```js
await room.dispatch({ type: "deal" });
```

Every player registers the same `room.host(...)` handler. Dispatched actions are queued on the server, so they survive reconnects, and if the host's tab disappears the next player takes over within `MDASH_HOST_STALE` (15 s) and carries on with the queue. Skip the menu screens entirely with `mDash.ui.lobby(el, { mode: "blackjack", writePolicy: "host", solo: true, onEnter(room) { … } })`.

### Blind Vault quick reference

| Helper | What it does (invisible to all browsers, even the host) |
| --- | --- |
| `room.deck.shuffle(name, cards?)` | Shuffles `cards` (defaults to standard 52-card deck) into `vault.decks[name]` |
| `room.deck.deal(name, { to, count, key })` | Pops `count` cards into `state.private[uid][key]` (`to: "*"` deals to everyone) |
| `room.deck.draw(name, { count, to, append })` | Pops `count` public cards into `state.<to>` |
| `room.deck.drawHidden(name, { key, count })` | Pops face-down card(s) into `vault.sealed[key]` (sets `state.hidden[key] = true`) |
| `room.deck.reveal(key, { to, append })` | Moves `vault.sealed[key]` into public `state.<to>` |
| `room.seal(key, value)` | Any member seals their own pick into `vault` + `state.private[myUid]` |
| `room.revealSealed(key, { to })` | Moves every player's sealed pick into public `state.<to>` |
| `room.roll({ sides, count, to })` | Rolls fair server dice (`rand::thread_rng`) into `state.<to>` |
| `room.vault.run([...])` | Runs up to 25 vault steps + `patch` in **one atomic MongoDB write** |

---

## Option 3 (Advanced): Authoritative WASM Referees (`writePolicy: "wasm"`)

A **WASM referee** is a small WebAssembly module that runs on `m-dash` (`wasmtime`) in response to `room.act(action)`. Like rules, it is fully authoritative; reach for it only when your logic needs loops or math that aggregation expressions can't express. A room mode has rules or a referee, never both (deploying one while the other exists returns `409`).

### Easiest way to write one: the JSON ABI

Export `memory` and `on_action () -> i32`, read the full room + action JSON with `read_input`, and write `{ state, status }` or `{ ok: false, error }` with `set_output` (works cleanly from Rust + `serde_json`, AssemblyScript, Zig, or TinyGo):

```json
// Input from read_input():
{ "roomCode": "K7Q2M", "mode": "ttt", "hostId": "…", "callerId": "…", "callerUsername": "ace",
  "callerSeat": 0, "memberCount": 2, "members": ["<uid>", "<uid>"], "stateVersion": 12,
  "state": { … }, "action": { … } }
```

`set_output` accepts `{ "state": { … }, "status": "open" | "playing" | "closed" }`, a bare state object `{ … }`, or `{ "ok": false, "error": "Not your turn" }`.

### Deploy & simulate

**In Studio:** open your game → **Advanced: WASM**, pick a template (*Race to 21*, *Tic-Tac-Toe*, *Sealed Rock-Paper-Scissors*), test it in the simulator, and deploy to a room mode.

**Over the API** (builder session, or game owner `role: "admin"`):

```http
PUT /v1/studio/apps/{appId}/hooks/{mode}
{ "name": "Race to 21", "wat": "(module …)", "enforcePolicy": true, "initialState": { "turn": 0, "total": 0, "winner": 0 } }
```

With `enforcePolicy: true` (the default), every new room in that mode gets `writePolicy: "wasm"`, starts from `initialState`, blocks `PUT /state` with `403`, and only accepts `room.act(action)`. Saving a referee invalidates cached copies on every `m-dash` node via the `room_hooks` change stream.

---

## Advanced Reference: Low-Level WASM Host API & Limits

Export `memory` and `(func (export "on_action") (result i32))` (return `0` to accept, or call `reject(ptr, len)` and return non-zero). There is no WASI: no clock, filesystem, network, or ambient randomness.

For zero-allocation `.wat` or `#![no_std]` Rust modules (roughly 10–20k fuel / ~10 µs per action):

Keys are passed as `(ptr, len)` pairs pointing into your memory (at most 64 bytes, never containing `.` or starting with `$`). Setters return `0` on success and `-1` on a bad key, or when an object already has 256 keys.

| Function | Signature | What it does |
| --- | --- | --- |
| `caller_seat` | `() → i32` | The acting player's index in `members` (join order) |
| `member_count` | `() → i32` | Players in the room |
| `state_get_i64` | `(key_ptr, key_len, default: i64) → i64` | Top-level `state[key]` as an integer (floats are truncated), else `default` |
| `state_set_i64` | `(key_ptr, key_len, val: i64) → i32` | Sets `state[key]` |
| `action_get_i64` | `(key_ptr, key_len, default: i64) → i64` | Reads `action[key]` |
| `board_len` | `() → i32` | Length of the `state.board` array |
| `board_get` | `(idx) → i64` | `state.board[idx]`, or `-1` if missing |
| `board_set` | `(idx, val: i64) → i32` | Sets `state.board[idx]` (growing it with `0`s); `idx < 4096` |
| `secret_get_i64` / `secret_set_i64` | like `state_*` | `state.secret[key]`: seen only by the referee |
| `private_get_i64` / `private_set_i64` | `(seat, key_ptr, key_len, …)` | `state.private[<uid of seat>][key]`: seen only by that player |
| `random_u32` | `() → i32` | Server randomness, freshly seeded per action (dice, shuffles) |
| `set_room_status` | `(code) → i32` | `0` open, `1` playing, `2` closed. Close the room when a match is decided |
| `reject` | `(msg_ptr, msg_len)` | Refuse with a message (≤ 256 bytes) |
| `input_len` / `read_input` | `() → i32` / `(dst_ptr) → i32` | The full input as JSON (built only if you ask) |
| `set_output` | `(ptr, len) → i32` | Replace the next state with JSON (see below) |

`state` reflects the room *before* this action, even if you already called a setter. Setters and `set_output` can be mixed; `set_output` wins.

## Limits

| Limit | Value | When exceeded |
| --- | --- | --- |
| Module size | 256 KB (`wat` or `wasm`) | `400` at upload |
| Linear memory | 2 MB | `memory.grow` returns `-1`; a module that declares more fails to instantiate (`422 wasm_trap`) |
| Call stack | 256 KB | trap → `422 wasm_trap` |
| Fuel (instructions) per action | `MDASH_WASM_FUEL`, default 1,000,000 | `422 wasm_fuel_exhausted` |
| Next state | 32 KB JSON, nesting ≤ 16, keys without `.` or a leading `$` | `422 wasm_trap` |
| Action payload | 8 KB | `400` |
| Actions per player | bursts of 40, refilling 4 per second | `429` |
| Concurrent referees per node | `MDASH_WASM_CONCURRENCY` (CPU count) | queued, then `503 wasm_busy` after 5 s |
| Pending actions per room per node | queued FIFO | `503 room_busy` after 10 s |

A tight Rust or WAT referee spends roughly 10–20k fuel per action and about 10 µs of CPU, so the budget leaves plenty of headroom for real rules.

## Hidden information

Two top-level keys are filtered on every path a client can read: HTTP responses, WebSocket and SSE fan-out, and `Last-Event-ID` replay.

- `state.secret` is visible only to the referee. Use it for the deck, the other hand, the hidden word.
- `state.private[uid]` is delivered only to the player with that `uid`. Use it for "your hand".

Write them with `secret_set_i64` and `private_set_i64(seat, …)`. Private data is keyed by player id, not seat, so a player leaving never shifts someone else's hand into view. **Sealed Rock-Paper-Scissors** shows the full pattern: each throw goes to `secret` and is echoed to its owner through `private`, then both are revealed once the second player locks in.

## Determinism and correctness

- A referee is a pure function of `(state, action, members, seed)`. It keeps nothing between calls, so throughput scales with nodes and no room is pinned to one.
- Two players acting at once on the same node queue on a per-room lane. Across nodes, the `stateVersion` compare-and-swap settles the race and the loser retries against the new state. Correctness never depends on routing.
- Always check whose turn it is with `caller_seat()`, and check the match isn't already decided. These are the first two lines of every template.
- Close the room (`set_room_status(2)`) when a match ends, so quick-match never seats a newcomer in a finished game.

## Test before you ship

Studio's simulator runs a draft against any state and action without saving it:

```http
POST /v1/studio/apps/{appId}/hooks/{mode}/simulate
{ "wat": "…", "state": { "turn": 0, "total": 19 }, "action": { "step": 2 },
  "callerSeat": 0, "memberCount": 2, "seed": 42 }
```

```json
{ "data": { "accepted": true, "state": { "turn": 0, "total": 21, "winner": 1 }, "status": "closed",
            "fuelUsed": 16441, "fuelLimit": 1000000, "durationUs": 31, "seed": "42" } }
```

Pass a fixed `seed` to replay `random_u32` exactly. Omit `wat`/`wasmBase64` to test the saved referee.

## A complete referee in Rust

Race to 21: players alternate adding 1–3, and whoever reaches 21 wins. It compiles to about 1.3 KB.

```toml
# Cargo.toml
[package]
name = "race21"
version = "0.1.0"
edition = "2024"

[lib]
crate-type = ["cdylib"]

[profile.release]
opt-level = "s"
lto = true
panic = "abort"
```

```rust
// src/lib.rs
#![no_std]

#[link(wasm_import_module = "mdash")]
unsafe extern "C" {
    fn caller_seat() -> i32;
    fn member_count() -> i32;
    fn state_get_i64(key: *const u8, len: i32, default: i64) -> i64;
    fn state_set_i64(key: *const u8, len: i32, val: i64) -> i32;
    fn action_get_i64(key: *const u8, len: i32, default: i64) -> i64;
    fn set_room_status(code: i32) -> i32;
    fn reject(msg: *const u8, len: i32);
}

fn get(key: &str) -> i64 {
    unsafe { state_get_i64(key.as_ptr(), key.len() as i32, 0) }
}
fn set(key: &str, val: i64) {
    unsafe { state_set_i64(key.as_ptr(), key.len() as i32, val) };
}
fn refuse(msg: &str) -> i32 {
    unsafe { reject(msg.as_ptr(), msg.len() as i32) };
    1
}

#[unsafe(no_mangle)]
pub extern "C" fn on_action() -> i32 {
    let seat = unsafe { caller_seat() } as i64;
    if unsafe { member_count() } != 2 {
        return refuse("Need exactly 2 players");
    }
    if get("winner") != 0 {
        return refuse("Match is over");
    }
    if get("turn") != seat {
        return refuse("Not your turn");
    }
    let step = unsafe { action_get_i64("step".as_ptr(), 4, 0) };
    if !(1..=3).contains(&step) {
        return refuse("Step must be 1, 2, or 3");
    }
    let total = get("total") + step;
    set("total", total);
    if total >= 21 {
        set("winner", seat + 1);
        unsafe { set_room_status(2) }; // closed: quick-match never seats anyone here
    } else {
        set("turn", 1 - seat);
    }
    0
}

#[panic_handler]
fn panic(_: &core::panic::PanicInfo) -> ! {
    core::arch::wasm32::unreachable()
}
```

```bash
rustup target add wasm32-unknown-unknown
cargo build --release --target wasm32-unknown-unknown
base64 -i target/wasm32-unknown-unknown/release/race21.wasm   # → "wasmBase64"
```

On the client:

```js
const room = await mDash.rooms.quickMatch({ mode: "race", maxPlayers: 2 });
room.on("state", (r) => render(r.state));
try {
  await room.act({ step: 3 });
} catch (err) {
  if (err.code === "rule_rejected") showHint(err.message); // "Not your turn"
}
```

Any language that targets `wasm32` works the same way: AssemblyScript, Zig, C, TinyGo. Import the functions you need from `"mdash"`, export `memory` and `on_action`, and nothing else.
