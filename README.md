# m-dash

**Ship real-time rooms, matchmaking, leaderboards, chat, and presence in one `<script>` tag—powered by Rust, MongoDB Change Streams, and m-stash.**

`m-dash` is the live multiplayer companion to [`m-stash`](https://github.com/ranfysvalle02/m-stash). Where `m-stash` owns *who you are and what you keep* (accounts, personal saves, app-wide records), `m-dash` owns *what happens between players right now*: atomic rooms, compare-and-swap (CAS) match state, ranked leaderboards, chat, presence leases, WebRTC signaling, and real-time WebSocket/SSE fan-out over a single MongoDB Change Stream—with **zero Redis** and **zero stored `m-stash` secrets**.

The same single binary also serves **m-dash Studio** (`/studio`) and a framework-neutral **one-tag browser embed** (`/mdash-embed.js`) that works across plain HTML, TypeScript, React, and Vue without separate SDK packages.

---

## Quickstart

### 1. Standalone Local Stack (Docker Compose + Mock m-stash)

Boot MongoDB 8 (single-node replica set), a local mock `m-stash`, and `m-dash` in one command:

```bash
docker compose -f docker-compose.yml -f docker-compose.mock.yml up --build
```

Open **`http://localhost:8090/studio`**, create a builder account, click **+ New Game**, and playtest rooms, scores, and live WebSockets directly inside the Studio Testbench.

### 2. Against a Live `m-stash` Deployment

```bash
cp .env.example .env
# Point MSTASH_API_URL at your m-stash instance (e.g. https://m-stash.com)
# and MDASH_MONGO_URI at a MongoDB replica set or Atlas cluster.
cargo run
```

Or via Docker Compose:

```bash
docker compose up --build
```

---

## How Games, Creators, and Players Fit Together

```text
┌───────────────────────────┐          ┌──────────────────────────────┐
│   Creator (m-dash Studio) │          │     Player Browser / Game    │
│    GET / or GET /studio   │          │   <script src="/mdash-embed">│
└─────────────┬─────────────┘          └──────┬────────────────┬──────┘
              │ Builder Bearer                │ HTTPS          │ WSS / HTTPS
              │ (/v1/studio/*)                │ (pk_ + JWT)    │ (pk_ + JWT)
              ▼                               ▼                ▼
┌──────────────────────────────────┐          │      ┌────────────────────┐
│             m-stash              │◀─────────┴──────│       m-dash       │
│               (Go)               │  /v1/auth/verify│       (Rust)       │
├──────────────────────────────────┤  /v1/builder/*  ├────────────────────┤
│ • Builder accounts & apps (pk/sk)│                 │ • Creator Studio   │
│ • Player Auth / OAuth            │                 │ • 1-Tag Embed SDK  │
│ • Personal & Shared Namespaces   │                 │ • Leaderboards     │
│ • Transactional Outbox / Webhooks│                 │ • Rooms & CAS State│
└────────────────┬─────────────────┘                 │ • Chat & Presence  │
                 │                                   │ • WS / SSE / WebRTC│
                 ▼                                   └─────────┬──────────┘
            DB: m_stash                                        ▼
           (Replica Set)                                  DB: m_dash
                                                (Same Cluster, Separate DB)
```

- **Creators (`m-stash` builders):** Sign into **m-dash Studio** (`/studio`) with their `m-stash` builder account. Studio relays control-plane actions statelessly to `{MSTASH_API_URL}/v1/builder/*`—never storing passwords, builder tokens, or `sk_` secrets.
- **Games (`m-stash` apps):** Clicking **+ New Game** provisions an isolated `m-stash` tenant with its own publishable key (`pk_…`), browser-origin allowlist, one-time server secret (`sk_…`), and tailored `integration.md` for AI coding agents.
- **Players (`m-stash` app members):** Sign up against a specific game's `pk_…`. `m-dash` verifies `(pk_, bearer)` live via `GET /v1/auth/verify`, caches verdicts strictly within token expiry (`60s` for players, `10s` for privileged roles), and scopes every score, room, message, and channel subscription to the verified `(appId, uid)`.

---

## One Client Across HTML, TypeScript, React, & Vue

Drop one `<script>` tag into your game's `index.html`:

```html
<script
  src="https://m-dash.example/mdash-embed.js"
  data-app-key="pk_…"
  data-persist="session"
></script>
```

It synchronously initializes two framework-neutral globals:

- `window.mStash` — `signup`, `login`, `logout`, `me.*` (private saves), `shared.*` (app-wide config), `public.*`
- `window.mDash` — `boards.*`, `rooms.*`, `chat.*`, `presence.*`, `live()`, `connect()`, `disconnect()` (automatically resetting active WebSockets on `mStash.logout()` or account switch)

### Plain HTML

```html
<script src="http://localhost:8090/mdash-embed.js" data-app-key="pk_…" data-persist="session"></script>
<script type="module">
  await mStash.signup({ email: "ada@example.com", password: "correct-horse-battery", username: "ada" });
  await mDash.boards.submit("weekly", 1840, { ship: "manta" });

  const room = await mDash.rooms.quickMatch({ mode: "duel", maxPlayers: 2 });
  room.on("state", ({ state }) => render(state));
  room.on("chat", (msg) => renderChat(msg));
  await room.chat("glhf");
</script>
```

### TypeScript, React, & Vue (Typed Globals, Zero npm Packages)

Save `mdash.d.ts` into your `src/` folder (`curl -fsSL http://localhost:8090/mdash.d.ts -o src/mdash.d.ts`). It declares `window.mStash` and `window.mDash` globally with generic state types:

```tsx
// React example (with <script src=".../mdash-embed.js" ...> in index.html)
import { useEffect, useState } from "react";

interface DuelState { turn: number; winner?: string }

export function DuelArena() {
  const [state, setState] = useState<DuelState>({ turn: 0 });

  useEffect(() => {
    let activeRoom: Awaited<ReturnType<typeof window.mDash.rooms.quickMatch<DuelState>>> | null = null;
    let off: (() => void) | null = null;

    window.mDash.rooms
      .quickMatch<DuelState>({ mode: "duel", maxPlayers: 2, initialState: { turn: 0 } })
      .then((room) => {
        activeRoom = room;
        setState(room.state);
        off = room.on("state", (next) => setState(next.state));
      });

    return () => {
      off?.();
      activeRoom?.leave().catch(() => {});
    };
  }, []);

  return <div>Turn {state.turn}</div>;
}
```

*(Vue `<script setup lang="ts">`, TypeScript, and ES Module quickstarts are built right into **m-dash Studio** under **1-Tag Embed & AI Kit**.)*

### ES Module Alternative (Deno, Node 18+, Bundlers)

```js
import { createClient } from "https://m-stash.example/mstash.js";
import { createDash } from "https://m-dash.example/mdash.js";

const stash = createClient({ api: "https://m-stash.example", app: "pk_…" });
const dash = createDash({ url: "https://m-dash.example", app: "pk_…", stash });
```

---

## Core Capabilities & MongoDB Guarantees

- **Leaderboards (`board_configs`, `scores`):** Atomic `$max`, `$min`, `$inc`, or `$set` score upserts; `never`, `daily`, `weekly` (true ISO-8601 week), and `monthly` periods with automatic TTL expiration; `client` vs. privileged `server` (`role: "admin"`) write policies; index-backed `top`, `me`, `around`, and opt-in `publicTop` queries.
- **Rooms, Matchmaking, & Sandboxed WASM Referees (`rooms`, `room_hooks`):** Unambiguous room codes, capacity-safe `$expr` atomic joins, FIFO `quick-match`, aggregation-pipeline host migration on leave, host kick with automatic channel eviction via `rooms` collection pre-images (`changeStreamPreAndPostImages`), optimistic `stateVersion` CAS updates (`409 version_conflict`), and **server-authoritative WebAssembly room referees (`wasmtime`)** with zero WASI, `2 MB` memory ceilings, deterministic instruction fuel metering, and `writePolicy: "wasm"` forgery protection.
- **Chat & Presence (`messages`, `presence`):** Global, `lobby:{mode}`, `room:{code}`, and canonical `dm:{minUid}:{maxUid}` channels with strict subscribe/read/write authorization, rate limits, cursor history, and 45-second presence leases.
- **Single-Stream Real-Time Engine (`stream.rs`, `hub.rs`):** Exactly **one** MongoDB Change Stream per `m-dash` process watches `rooms`, `scores`, `messages`, `presence`, `signals`, and `ephemeral` (5s TTL cross-node broadcast relay), fanning out through bounded `mpsc::channel(256)` queues so slow clients never stall the watcher.
- **WebSocket + Ticketed SSE + WebRTC Signaling:** First-frame WebSocket auth (`GET /v1/ws?app=pk_…`), single-use 30s SSE tickets (`POST /v1/live/ticket` + `GET /v1/live`) with bounded per-channel `Last-Event-ID` replay, and targeted peer-to-peer `rtc.signal` relay so 30–60 Hz game physics stay on WebRTC DataChannels.

---

## HTTP & WebSocket API Summary

### Studio & SDK
- `GET /`, `GET /studio` — Embedded **m-dash Studio** web UI
- `GET /mdash-embed.js` — Self-contained one-tag browser embed (`window.mStash` + `window.mDash`)
- `GET /mdash.js`, `GET /mdash.d.ts` — ES Module client and full TypeScript declarations
- `GET /.well-known/m-dash.json`, `GET /v1/studio/config` — Service & upstream discovery
- `GET /v1/studio/integration.md?app=pk_…&name=…` — Tailored AI coding agent guide
- `/v1/studio/auth/{signup,login}`, `/v1/studio/me`, `/v1/studio/apps`, `/v1/studio/apps/claim`, `/v1/studio/apps/{id}`, `/v1/studio/apps/{id}/{owner,rotate-secret,pulse}`, `/v1/studio/wasm-templates`, `/v1/studio/apps/{id}/hooks[/{mode}[/simulate]]` — Stateless Studio control-plane bridge + WASM referee editor & simulator

### Gameplay Runtime (`X-M-Stash-App: pk_…` + `Authorization: Bearer <jwt>`)
- **Leaderboards:** `PUT|GET /v1/boards/{board}/config`, `POST /v1/boards/{board}/scores`, `GET /v1/boards/{board}/{top,me,around}`, `GET /v1/public/boards/{board}/top?app=pk_…`
- **Rooms & WASM Referees:** `POST|GET /v1/rooms`, `POST /v1/rooms/quick-match`, `PUT|GET|DELETE /v1/rooms/modes/{mode}/hook`, `GET /v1/rooms/{code}`, `POST /v1/rooms/{code}/{join,leave,kick,action,status}`, `PUT /v1/rooms/{code}/state`
- **Chat & Presence:** `GET|POST /v1/chat/{channel}/messages`, `PUT|GET /v1/presence`
- **Real-Time:** `POST /v1/live/ticket`, `GET /v1/live?app=pk_…&ticket=sse_…`, `GET /v1/ws?app=pk_…`
- **Operations:** `GET /healthz`, `GET /readyz`, `GET /metrics`

### WebSocket JSON Frames (`GET /v1/ws?app=pk_…`)
```json
{ "id": "1", "op": "auth", "app": "pk_...", "token": "<jwt>" }
{ "id": "2", "op": "sub", "channels": ["room:ABCD", "board:weekly"] }
{ "id": "3", "op": "unsub", "channels": ["board:weekly"] }
{ "id": "4", "op": "room.state", "code": "ABCD", "ifVersion": 12, "state": { "turn": "p2" } }
{ "id": "5", "op": "room.action", "code": "ABCD", "action": { "cell": 4 } }
{ "id": "6", "op": "room.broadcast", "code": "ABCD", "event": "cursor", "data": { "x": 10, "y": 20 } }
{ "id": "6", "op": "chat.send", "channel": "room:ABCD", "text": "glhf" }
{ "id": "7", "op": "rtc.signal", "code": "ABCD", "to": "674c...", "payload": { "kind": "offer", "sdp": "..." } }
{ "id": "8", "op": "presence.set", "status": "in_game", "roomCode": "ABCD" }
{ "op": "ping" }
```

---

## Configuration & Safety Caps

| Variable | Required | Default | Purpose |
| --- | --- | --- | --- |
| `MDASH_PORT` | No | `8090` | HTTP / WebSocket listen port |
| `MDASH_MONGO_URI` | Yes | `mongodb://localhost:27017/?replicaSet=rs0` | MongoDB replica-set or sharded cluster URI |
| `MDASH_MONGO_DB` | No | `m_dash` | Dedicated `m-dash` database name |
| `MSTASH_API_URL` | Yes | `http://localhost:4000` | Upstream `m-stash` URL for server-to-server calls |
| `MSTASH_PUBLIC_URL` | No | `MSTASH_API_URL` | Browser-facing `m-stash` URL stamped into `mdash-embed.js` when `MSTASH_API_URL` is container-internal |
| `MDASH_ALLOWED_ORIGINS` | No | `*` | Comma-separated CORS allowlist (restrict in production) |
| `MDASH_VERIFY_CACHE_TTL` | No | `60s` | Max verification cache TTL for regular players |
| `MDASH_ADMIN_CACHE_TTL` | No | `10s` | Max verification cache TTL for privileged roles |
| `MDASH_ROOM_TTL` | No | `30m` | Sliding TTL for active rooms |
| `MDASH_CHAT_ROOM_TTL` | No | `24h` | Retention TTL for room chat messages |
| `MDASH_CHAT_GLOBAL_TTL` | No | `168h` | Retention TTL for global & DM chat messages |
| `MDASH_METRICS_TOKEN` | No | `""` | Optional bearer token protecting `GET /metrics` |
| `MDASH_REQUIRE_BOARD_CONFIG` | No | `false` | Require explicit `PUT /v1/boards/{board}/config` before score writes |
| `MDASH_WASM_FUEL` | No | `1000000` | Deterministic instruction fuel ceiling per WASM room action |

**Hard runtime bounds:** HTTP body `<= 512 KB`, WASM module `<= 256 KB` (`<= 2 MB` linear memory, `<= 256 KB` stack), WS frame `<= 64 KB`, room `state` `<= 32 KB`, room `action` `<= 8 KB`, WebRTC signal `<= 16 KB`, chat `<= 500` chars, board `meta` `<= 512 B`, presence `meta` `<= 256 B`, max `64` players/room, max `5` concurrent WS connections per `(appId, uid)`, max `20` subscriptions per socket.

---

## Testing & CI

```bash
# Fast pure-Rust unit suite (no external services needed)
cargo test --lib

# Full end-to-end integration suite against a MongoDB 8 replica set
docker run -d --rm --name mdash-mongo -p 37017:27017 mongo:8 mongod --replSet rs0 --bind_ip_all
docker exec mdash-mongo mongosh --quiet --eval 'rs.initiate()'
MDASH_TEST_MONGO_URI='mongodb://localhost:37017/?directConnection=true' cargo test --all-targets
```

CI ([`.github/workflows/ci.yml`](./.github/workflows/ci.yml)) enforces `cargo fmt --all --check`, `cargo clippy --all-targets -- -D warnings`, all unit and replica-set integration tests, and a clean multi-stage Docker build on every push.

---

## Deep Dives

- **[The Live Layer](./blog-1.md)** — Why multiplayer games need a second backend, and how `m-dash` runs rooms, leaderboards, and fan-out on one MongoDB Change Stream with zero Redis.
- **[One Script Tag, Zero Stored Secrets](./blog-2.md)** — How borrowed trust, `m-dash` Studio, and a framework-neutral browser embed eliminate both developer friction and cross-service credential blast radius.

