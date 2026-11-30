# Writing WASM Referees

A **referee** is a small WebAssembly module that decides, on the server, whether a player's move is legal and what the room looks like afterward. Clients send *intentions* (`{ "cell": 4 }`); the referee produces *outcomes*. Nobody can win from devtools, and you never deploy or operate a game server.

This guide covers when to use a referee, the host API, limits, hidden information, testing, and a complete Rust example. The three built-in templates (Studio → **WASM Referees**) are the best reading after this page.

## When you need one

Every room has a `writePolicy`:

| Policy | Who writes state | Use it for |
| --- | --- | --- |
| `any` | Any member, with optimistic concurrency (`setState(next, { ifVersion })`) | Co-op, party games, anything where players don't gain by cheating |
| `host` | Only the host; members read | Listen-server games where the host's browser is the authority |
| `wasm` | Only the referee, in response to `room.act(action)` | Competitive games: turns, scoring, dice, hidden hands |

If a player could benefit from writing a state you didn't intend, use a referee.

## Deploy one

**In Studio:** open your game → **WASM Referees**, pick a template (*Race to 21*, *Tic-Tac-Toe*, *Sealed Rock-Paper-Scissors*), edit the WAT, run it in the simulator, and save it to a room mode. **▶ Play** on a starter does this for you.

**Over the API** (builder session, from Studio's backend):

```http
PUT /v1/studio/apps/{appId}/hooks/{mode}
{ "name": "Race to 21", "wat": "(module …)", "enforcePolicy": true, "initialState": { "turn": 0, "total": 0, "winner": 0 } }
```

Or with the game's owner login (`role: "admin"`, set under Studio → **Origins & Access** → *Game Owner Login*): `PUT /v1/rooms/modes/{mode}/hook` with the same body. Send compiled modules as `wasmBase64` instead of `wat`.

With `enforcePolicy: true` (the default):

- Every new room in that mode gets `writePolicy: "wasm"` and starts from `initialState` (or `{}`). A client-supplied starting state is ignored, so nobody can open a room they've already won.
- `PUT /v1/rooms/{code}/state` returns `403`. Players call `room.act(action)` (HTTP `POST /v1/rooms/{code}/action`, or WebSocket `room.action`).
- Quick-match only seats players in referee-governed rooms of that mode. Actions in rooms opened before the referee was enforced return `403`.

Saving a referee takes effect for the next action on every node: modules live in `room_hooks`, and every node's change stream watches that collection and drops its cached copy.

## The contract

A module must export its linear memory as `memory` and one function:

```wat
(func (export "on_action") (result i32))
```

`on_action` runs once per action. It reads the room and the action through host functions, writes the next state, and returns:

- **`0`**: accept. The new state is committed with `stateVersion + 1` and fanned out to every player.
- **anything else**, or a call to `reject(msg)`: refuse. The caller gets `422 rule_rejected` with your message, and nothing changes.

There is no WASI: no clock, filesystem, network, environment, or ambient randomness. A module that imports anything other than the functions below fails at upload with `400`.

## Host API (`import "mdash" …`)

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

**The JSON ABI**, for referees that are easier to write with a JSON library (Rust + `serde_json`, AssemblyScript, TinyGo). `read_input` copies this document into your memory:

```json
{ "roomCode": "K7Q2M", "mode": "ttt", "hostId": "…", "callerId": "…", "callerUsername": "ace",
  "callerSeat": 0, "memberCount": 2, "members": ["<uid>", "<uid>"], "stateVersion": 12,
  "state": { … }, "action": { … } }
```

`set_output` accepts one of three shapes (≤ 40 KB):

- the complete next state, e.g. `{ "turn": 1, "board": [ … ] }`
- `{ "state": { … }, "status": "open" | "playing" | "closed" }`
- `{ "ok": false, "error": "Not your turn" }` to refuse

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
