# m-dash

**Player two has entered the game.** *Paste one `<script>` tag and your browser game gets players, a lobby with invite links, game rules that MongoDB enforces so nobody can cheat, server functions for rewards and shops, hidden cards and fair dice, XP and levels, leaderboards, chat, and optional AI. No backend to write, no Redis, no game server to babysit.*

[![Two players at one Blackjack table, side by side](./docs/demo.jpg)](https://m-dash.dev/demo)

**[▶ Try the live demo](https://m-dash.dev/demo)**: two real players in one window, no sign-up. Deal a hand and play both seats, then open devtools and try to cheat: every move is checked by MongoDB, and the shoe never reaches a browser. Close one side mid-hand: when its 30-second turn clock runs out, the other side stands for it and the table plays on. Running your own m-dash? Studio → Starter Games → Neon Blackjack → **🔗 Demo link** gives you the same page for your game at `/demo?app=pk_…`.

```html
<script src="https://your-m-dash.example/mdash-embed.js" data-app-key="pk_…" data-persist="session"></script>
<script type="module">
  mDash.ui.lobby(document.getElementById("lobby"), {     // sign-in, profiles, quick match, invite links
    mode: "blackjack", maxPlayers: 4, solo: true,
    rules: "blackjack",                                  // the rules run inside MongoDB
    onEnter(room) {
      const stop = room.sync(() => render(room.state));  // live, ordered, reconnect-safe
      hit.onclick = () => room.act("hit");               // checked and applied in one atomic write
      stand.onclick = () => room.act("stand");
      return stop;
    },
  });
</script>
```

That is a complete multiplayer Blackjack table minus your `render()`: guest sign-in, matchmaking, invite links, a shuffled shoe no browser can see, turn order, and a dealer that the database itself plays. Open it in two windows (or press **👥 2-Player Preview** in Studio) and both seats update live.

### Pick your path

Every game uses the same lobby, rooms, and live sync. What differs is **who decides** what happens:

| Your game | Write this | Who decides | Example | Guide |
| --- | --- | --- | --- | --- |
| **Casual or co-op**: drawing, party, sandbox | `await room.update((s) => { s.score++; return s; })` | The players' browsers, with conflict-free retries | Reaction Rush party rooms | [BEST-PRACTICES.md](./BEST-PRACTICES.md) |
| **Competitive**: turns, cards, dice, a dealer | `rules: "blackjack"` (built in) or your JSON rulebook, then `room.act("hit")` | MongoDB: each move is one atomic update, so nobody can cheat | Blackjack, Tic-Tac-Toe, Sealed RPS | [RULES.md](./RULES.md) |
| **Outside a room**: rewards, shops, inventories, XP, checked scores, AI trivia | One JS file in Studio → **⚡ Functions**, then `await mDash.fn("dailyReward")`, or `export const on = "room.end"` and it runs by itself when a game ends | Your server code, sandboxed, with the player verified and the game's own collections | Reaction Rush's leaderboard (only checked times get on); `awardXp` in every starter | [FUNCTIONS.md](./FUNCTIONS.md) |

They combine: rules decide a game, and when MongoDB ends it, a function pays the winner and puts XP on every player's card, with no code in the page. Studio lets you try both before deploying: **📜 Game Rules** runs moves inside MongoDB, and **⚡ Functions** runs a draft against your game's data with its logs.

### What you get

| You want | You write | m-dash does |
| --- | --- | --- |
| Players | `await mDash.auth.guest()` | Guest accounts, sign-in, display names, generated avatars |
| A lobby | `mDash.ui.lobby(el, { mode, rules, onEnter })` | Sign-in, profile editor, solo / quick match / private rooms, join-by-code, invite links |
| Live state | `room.sync(render)` | Ordered fan-out, catch-up after reconnects, per-player views of hidden state |
| Cards, dice, secret picks | `state.secret` / `state.private` in your rules, `$shuffle`, `$roll` | Shuffles and rolls with MongoDB's `$rand`; `secret` never reaches a browser, `private[uid]` only that player |
| A bot or dealer to play against | Rules (the [Blackjack](./starters/blackjack.html) dealer is the database) or plain JS | Nothing extra. Bots are free and instant |
| Language AI (trivia host, judge, NPCs) | `mDash.ai.ask(prompt, { schema })` in the page, or `ctx.ai.ask` in a function so answers stay secret | Holds the model key, caps usage per player and per game |
| XP and levels | Nothing in the page: the `awardXp` function runs when a game ends or a player beats their best on a server-written board | `players.addXp` puts XP on the player's card, MongoDB computes the level, and the drop-in profile chip pops "+25 XP" live |
| Leaderboards, chat, presence | `mDash.boards.*`, `room.chat()`, `mDash.presence.*` | Ranked, periodic boards (server-written ones only take what a function posts); channels; 45 s presence leases |
| Somewhere to put it | Studio → **🚀 Host** or **✨ Vibe Code** | A public link on its own sandboxed origin, or a game written for you |

**Advanced**, for when the three paths don't fit: a **host tab** runs your JS rules for the table (`room.host` + `room.dispatch`, with automatic takeover when the host leaves) and the **Blind Vault** (`room.deck`, `room.seal`, `room.roll`) hides cards even from the host; a sandboxed **WASM referee** handles room logic aggregation expressions can't express. [REFEREE.md](./REFEREE.md) compares all of them.

Under the hood it is one Rust binary on the MongoDB replica set you already run. `m-dash` is the live companion to [`m-stash`](https://github.com/ranfysvalle02/m-stash): `m-stash` owns *who you are and what you keep* (accounts, saves), `m-dash` owns *what happens between players right now*. Rooms use compare-and-swap state, fan-out rides MongoDB change streams that each node filters to its own players, and `m-dash` stores **zero `m-stash` secrets**. The same binary serves **m-dash Studio** (`/studio`), the one-tag embed (`/mdash-embed.js`, typed via `/mdash.d.ts` for TypeScript, React, and Vue), 5-day **game hosting** on per-game origins, and **vibe coding** that turns a description into a reviewed, hosted multiplayer game.

**Guides:** [Game rules in MongoDB](./RULES.md) · [Server functions](./FUNCTIONS.md) · [Best practices](./BEST-PRACTICES.md) · [Where game logic runs (incl. advanced)](./REFEREE.md) · [Hosting](./HOSTING.md) · [Vibe coding](./VIBES.md) · [Deploying](./DEPLOY.md)

---

## Quickstart

### 1. Standalone Local Stack (Docker Compose + Mock m-stash)

Boot MongoDB 8 (single-node replica set), a local mock `m-stash`, and `m-dash` in one command:

```bash
docker compose -f docker-compose.yml -f docker-compose.mock.yml up --build
```

Open **`http://localhost:8090/studio`**, create a builder account, click **+ New Game**, then open **Starter Games** and press **👥 2-Player Preview**. Two players appear side by side in one window; open a private room on one side and the other joins automatically.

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

### 3. Production

[`DEPLOY.md`](./DEPLOY.md) is the runbook for a public deployment (m-dash.dev runs on Render with MongoDB Atlas). It covers environment variables, wildcard DNS and TLS for per-game origins, Atlas roles, verification, and troubleshooting.

---

## Starter Games

Four complete games, each **one HTML file** with no build step and no backend code, built on the one-tag embed. Fork one and you have a working multiplayer game in minutes.

| Starter | What it shows | Room mode | Governed by |
| --- | --- | --- | --- |
| [**Neon Blackjack**](./starters/blackjack.html) | Solo or 4-player table on the drop-in `mDash.ui.lobby`. MongoDB shuffles, deals, enforces turns, plays the dealer to 17, and pays out; the shoe and hole card never reach a browser. The page is just rendering plus `room.act("hit")`. Every settled round earns XP | `blackjack` | rules: `blackjack` + `awardXp` |
| [**Neon Tic-Tac-Toe**](./starters/tic-tac-toe.html) | The drop-in lobby plus rules that reject out-of-turn moves even from devtools and call the winner, in about 170 lines. The winner gets 25 XP, the other player 10 | `ttt` | rules: `tic-tac-toe` + `awardXp` |
| [**Sealed Rock-Paper-Scissors**](./starters/sealed-rps.html) | The drop-in lobby plus hidden state: each throw sits in `state.secret` until both players lock in | `rps` | rules: `sealed-rps` + `awardXp` |
| [**Reaction Rush**](./starters/reaction-rush.html) | Solo-first: a global leaderboard that only takes times the `submitRun` server function checked (impossible times and spam are turned away), XP for every new personal best, chat, and optional party rooms with live standings (`room.update`) | `reaction-party` | `any` + `submitRun`, `awardXp` |

Every starter opens on a **lobby**: ⚡ quick match, ＋ create a private room, or join by code. A private room puts `?room=CODE` in the address bar, so the page's own URL is the invite link: send it to a friend and they land straight in your room.

Five ways to run them:

- **Preview both seats.** In Studio → **Starter Games**, press **👥 2-Player Preview**: two independent guests side by side in one window. Each pane loads with `?mdash_player=N`, which gives it its own player even though both share the tab.
- **Play hosted.** In Studio → **Starter Games**, press **▶ Play**. Studio allows its own origin for player logins, deploys the starter's server functions if the game doesn't have them yet (`awardXp` for every starter; Reaction Rush also gets `submitRun` and a server-written board), and opens `/play/{id}?app=pk_…`, served by this m-dash. Rules are built in.
- **Remix in CodePen.** **Open in CodePen** prefills a new pen (HTML, CSS, and JS panels) with your game key and m-dash URL already filled in, and allows CodePen's preview origin (`https://cdpn.io`) for player logins.
- **Host it for 5 days.** **🚀 Host** deploys the starter to this m-dash's hosting (see below) and opens a public link you can share right away.
- **Ship the file.** **Download .html** gives you the starter wired to your game. Host it anywhere and add that origin under **Origins & Access**. To use a file straight from this repo, replace `__MDASH_URL__` and `__APP_KEY__` in its `<script>` tag.

Every starter follows the same SDK pattern: `mDash.auth.guest()` for a one-click guest player, a profile chip (tap it to pick a display name and a generated avatar; it shows the player's level and pops XP as it lands), `room.pinInvite()` / `mDash.rooms.joinInvite()` for invite links, `room.sync()` to subscribe + snapshot + resync cleanly, and then either `room.act(...)` against rules that run in MongoDB (Blackjack, Tic-Tac-Toe, Sealed RPS) or `room.update(...)` for browser-side writes (Reaction Rush's parties), plus `mDash.fn(...)` for server code outside a room (Reaction Rush's leaderboard). [RULES.md](./RULES.md), [FUNCTIONS.md](./FUNCTIONS.md), and [BEST-PRACTICES.md](./BEST-PRACTICES.md) walk through each pattern.

### Hosting: share a game without a server

**Studio → Hosting** deploys any single HTML file (a starter, a download you edited, or something your AI agent wrote) and gives it a public link on **its own origin**: with `MDASH_SITES_URL=https://*.play.example.com`, a site lives at `https://k3x9….play.example.com/` for 5 days after its last deploy (5 sites per game, 192 KB each).

- **Isolated from Studio and from each other.** Every game gets its own subdomain, so games can never read each other's storage or player sessions, and the sites zone serves hosted games and nothing else.
- **Locked to the platform.** A strict CSP and sandbox let a page load the embed only from this m-dash and talk only to m-dash and m-stash: no `eval`, remote scripts or images, popups, forms, frames, or navigation.
- **Checked on upload.** Every deploy runs the same security audit as vibe coding and is refused with `422 unsafe_html` (and the reasons) if it fails.
- **Logins just work.** Studio adds each site's origin to the game's allowed origins, and removes it on delete.

Hosting is on when both `MDASH_PUBLIC_URL` and `MDASH_SITES_URL` are set. Locally, `http://*.localhost:8090` works with no DNS setup. **[HOSTING.md](./HOSTING.md)** has the full policy, the audit rules, the API, and setup.

### Vibe coding: describe a game, play it, ship it

**Studio → ✨ Vibe Code** turns a description into a complete multiplayer game on the one-tag embed: guest sign-in, profiles and avatars, lobbies with invite links, live state, leaderboards, and chat. It is hosted on its own origin so you can play it in a live preview and send invite links right away. You refine it by describing changes, and export it as an installable PWA `.zip`. Set `GEMINI_API_KEY` (with hosting on) to enable it.

Nothing the model writes reaches players unverified. Each request is a server-side job: **generate** (the creator's words fenced as untrusted data) → **normalize** (exactly one canonical embed tag) → **policy audit** (deterministic security and contract rules) → **AI review** (a second model call, temperature 0, fails closed, and treats any text addressing the reviewer as an attack) → **repair** (up to 3 rounds) → **deploy** under the hosting CSP. A game that still fails is never deployed. Generations are capped per game and per day, one job per game runs at a time, and the API key never leaves the server. **[VIBES.md](./VIBES.md)** covers the pipeline, the prompt contract, limits, and PWA export.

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
│ • Transactional Outbox / Webhooks│                 │ • Rooms & Referees │
└────────────────┬─────────────────┘                 │ • Chat & Presence  │
                 │                                   │ • Profiles/Avatars │
                 │                                   │ • WS / SSE / WebRTC│
                 ▼                                   └─────────┬──────────┘
            DB: m_stash                                        ▼
           (Replica Set)                                  DB: m_dash
                                                (Same Cluster, Separate DB)
```

- **Creators (`m-stash` builders):** Sign into **m-dash Studio** (`/studio`) with their `m-stash` builder account. Studio relays control-plane actions statelessly to `{MSTASH_API_URL}/v1/builder/*`—never storing passwords, builder tokens, or `sk_` secrets.
- **Games (`m-stash` apps):** Clicking **+ New Game** provisions an isolated `m-stash` tenant with its own publishable key (`pk_…`), browser-origin allowlist, one-time server secret (`sk_…`), and tailored `integration.md` for AI coding agents.
- **Players (`m-stash` app members):** Sign up against a specific game's `pk_…`. `m-dash` verifies `(pk_, bearer)` live via `GET /v1/auth/verify`, caches verdicts strictly within token expiry (`60s` for players, `10s` for privileged roles), and scopes every score, room, message, and channel subscription to the verified `(appId, uid)`.

### Player Profiles & Generated Avatars

Identity stays in `m-stash`; presentation lives in `m-dash`. The first time a player shows up in a game, `m-dash` creates their **profile card**: their `m-stash` handle as an unchangeable `username`, a `displayName` seeded from `m-stash`, a generated `avatar`, and an optional `bio`.

```js
const me = await mDash.profile.me();
await mDash.profile.update({ displayName: "Ace Pilot", avatar: mDash.avatars.random("pixels") });
img.src = mDash.avatars.url(mDash.avatars.of(member), 64);   // any member, board entry, or card
```

- **Avatars are codes, not URLs.** `"pixels:3f9a1c2b"` is a style plus a seed. The embed draws it locally as an SVG data URL in four styles: GitHub-style `pixels` identicons, `rings`, `orbit`, and `bauhaus`. Every player has a default derived from their id (the server and embed agree on it), avatars render under the strict hosted-game CSP, and they can never be used as tracking pixels.
- **One write, live everywhere.** `PATCH /v1/profiles/me` updates the card, then copies the new name and avatar onto the player's open rooms, presence lease, and leaderboard rows. Each of those is an ordinary change event, so everyone watching sees the new look through subscriptions they already have. Chat messages keep the name and avatar they were sent with.
- **Every node stays fresh.** Cards are channel-addressed (`{appId}:u:{uid}`) and every node's activity feed watches `profiles`, so a change on one node refreshes the cached card on all of them and is announced as `profile.updated` on the game's `profiles` channel.
- **XP and levels.** Cards carry `xp` and `level`, which only [server functions](./FUNCTIONS.md) can change (`players.addXp`; players can't patch them). MongoDB recomputes the level in the same update (level 2 at 50 XP, 3 at 200, 4 at 450), and the change reaches everyone through `profile.updated`, so the drop-in profile chip shows the level and pops "+25 XP" (a corner toast while you're mid-game).
- **Names are cleaned.** 1–24 characters with at least one letter or digit; control, bidi-override, and invisible characters are stripped; staff-like names (`admin`, `moderator`, `m-dash`, …) are refused. Bios are up to 140 characters. Profile updates are limited to 6 per minute.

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
- `window.mDash` — `boards.*`, `rooms.*`, `chat.*`, `presence.*`, `profile.*`, `avatars.*`, `live()`, `connect()`, `disconnect()` (automatically resetting active WebSockets on `mStash.logout()` or account switch)

### Plain HTML

```html
<script src="http://localhost:8090/mdash-embed.js" data-app-key="pk_…" data-persist="session"></script>
<script type="module">
  const me = await mDash.auth.guest();          // or mStash.login({ email, password }) for real accounts
  await mDash.boards.submit("weekly", 1840, { ship: "manta" });

  const room = await mDash.rooms.quickMatch({ mode: "duel", maxPlayers: 2 });
  room.sync(() => render(room.state));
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
- **Rules That Run Inside MongoDB (`room_rules`):** JSON rulebooks compiled into one `findOneAndUpdate` per move: `require` checks become the filter's `$expr`, `set` steps become an update pipeline, client parameters are schema-checked and bound only through `$literal`, shuffles and dice use `$rand`, and a deploy is parsed by MongoDB (`$documents`) before it is saved. Exactly one of any set of racing moves applies, across nodes. See [RULES.md](./RULES.md).
- **Server Functions (`functions`, `fn_data`, `function_logs`, `fn_events`):** One JavaScript module per function, run in a fresh QuickJS-NG sandbox per call (memory, stack, and wall-clock interrupt limits; no network, timers, or imports) on a bounded blocking pool (`MDASH_FN_CONCURRENCY`). `ctx.db` is a validated JSON bridge into one shared collection where m-dash pins every filter to the game and collection and moves every field under the document body; code-running operators are refused, and a collection validator caps documents at 16 KB. Per-call ctx budgets, per-player rate limits, per-game daily quotas, and 3-day call logs. Functions that export `on` run on `room.end` and `board.best`: the move or score and one `fn_events` record per listener commit in one MongoDB transaction, and every node's worker claims due records with a lease (`findOneAndUpdate` on `due`), retries failures twice with backoff, and resumes a crashed node's work when its lease expires. See [FUNCTIONS.md](./FUNCTIONS.md#run-on-game-events).
- **Rooms, Matchmaking, & Sandboxed WASM Referees (`rooms`, `room_hooks`):** Unambiguous room codes, capacity-safe `$expr` atomic joins, FIFO `quick-match`, aggregation-pipeline host migration on leave, host kick with automatic channel eviction via `rooms` collection pre-images (`changeStreamPreAndPostImages`), optimistic `stateVersion` CAS updates (`409 version_conflict`), the **Blind Vault** (`rooms.vault`, stripped from every wire path; each player's own cards and sealed picks projected only to them as `myVault`), and **server-authoritative WebAssembly room referees (`wasmtime`)** with zero WASI, `2 MB` memory ceilings, instruction fuel metering, and execution on Tokio's blocking pool behind a bounded executor (`MDASH_WASM_CONCURRENCY`, `503 wasm_busy` when saturated).
- **In-game AI (`/v1/ai/ask`):** Server-held model key, platform rules ahead of each game's instructions, JSON-schema replies, a per-player rate limit, and per-game and global daily quotas (`vibe_usage` counters).
- **Chat & Presence (`messages`, `presence`):** Global, `lobby:{mode}`, `room:{code}`, and canonical `dm:{minUid}:{maxUid}` channels with strict subscribe/read/write authorization, rate limits, cursor history, and 45-second presence leases.
- **Player Profiles (`profiles`):** One card per player per game (display name, generated avatar, bio), seeded on first sight, validated server-side, and propagated live to rooms, presence, and leaderboards (see [above](#player-profiles--generated-avatars)).
- **Interest-Filtered Real-Time Engine (`routing.rs`, `stream.rs`, `hub.rs`):** Each `m-dash` process runs two MongoDB change streams: a **rooms** feed with exact per-event post-images, and an **activity** feed for `scores`, `messages`, `presence`, `signals`, `ephemeral` (5s TTL cross-node broadcast relay), `room_hooks`, `room_rules`, and `profiles`. Each feed's server-side filter is exactly what that node's players watch. Events fan out through bounded `mpsc::channel(256)` queues so slow clients never stall the watcher. See [Scaling](#scaling-without-swapping-backends).
- **WebSocket + Ticketed SSE + WebRTC Signaling:** First-frame WebSocket auth (`GET /v1/ws?app=pk_…`), single-use 30s SSE tickets (`POST /v1/live/ticket` + `GET /v1/live`) with bounded per-channel `Last-Event-ID` replay, and targeted peer-to-peer `rtc.signal` relay so 30–60 Hz game physics stay on WebRTC DataChannels.

### Authoritative Rules Rooms

A room is governed by rules when its mode has rules deployed (`PUT /v1/rooms/modes/{mode}/rules`, or **Studio → 📜 Game Rules**), or when it was opened with a built-in rulebook (`rules: "blackjack"`). It then has `writePolicy: "rules"`:

- It starts from the rulebook's `state`; client-supplied starting state is ignored.
- `PUT /v1/rooms/{code}/state`, the Blind Vault, and host intents return `403`; players call `room.act(type, params)` (`POST /v1/rooms/{code}/action` or WS `room.action`) and MongoDB applies the move or rejects it with the rule's message (`422 rule_rejected`).
- Seats never shift: a player who leaves leaves an empty seat for the next joiner (`room.seats`, `room.mySeat`), so seat-keyed state stays with the right players.
- Quick-match only pairs players asking for the same rules into `open` rooms (a rulebook's `status` can mark a started game `playing`), and actions against rooms opened before a mode's rules were deployed return `403`.

[RULES.md](./RULES.md) is the full guide: the rulebook format, helpers, built-ins, deploying, and errors.

### Authoritative WASM Rooms

For logic that aggregation expressions can't express. Deploy a referee to a room mode (`PUT /v1/rooms/modes/{mode}/hook`, or **Studio → Advanced: WASM**). A mode has rules or a referee, never both. With `enforcePolicy: true` (default):

- Every new room in that mode gets `writePolicy: "wasm"` and starts from the hook's `initialState` (or `{}`); client-supplied starting state is ignored.
- `PUT /v1/rooms/{code}/state` returns `403`; players call `room.act(action)` (`POST /v1/rooms/{code}/action` or WS `room.action`) and the referee decides the next state.
- Quick-match only pairs into referee-governed rooms, and actions against rooms opened before enforcement return `403`.
- Requesting `writePolicy: "wasm"` for a mode with no referee returns `400`.

**Hidden information.** In every room, two top-level state keys are filtered on every outbound path (HTTP, WebSocket/SSE fan-out, and `Last-Event-ID` replay):

| Key | Who sees it | Who writes it |
| --- | --- | --- |
| `state.secret` | No player in `rules` and `wasm` rooms (only the rules or referee read it); the host in `host` rooms. | Rules, referee, or host. In `any` rooms only the creator can seed it; later member writes cannot touch it. |
| `state.private[uid]` | The player with that `uid` (plus the host in `host` rooms). Others receive `private: {}` without their entries. | Rules, referee, host, or (in `any` rooms) only that player, merged server-side. |

- **`rules` and `wasm` rooms** are fully authoritative: only the rules (or referee) read `secret`.
- **`host` rooms** follow the listen-server model: the host receives and writes the full state (deal cards into `private[uid]`), everyone else gets their own view.
- **`any` rooms** merge member writes in one aggregation-pipeline update: a member can only replace public keys and their own `private[uid]`; `secret` and other players' entries are preserved, and all client values are wrapped in `$literal` so strings like `"$state.secret"` are stored verbatim, never evaluated.

Keys are by `uid` (not seat index) so a player leaving never shifts another player's private data into view. Referees write them with `secret_get_i64` / `secret_set_i64(key, …)` and `private_get_i64` / `private_set_i64(seat, key, …)`, or directly via the raw JSON ABI (`read_input` / `set_output`). `random_u32()` returns server-seeded randomness per action for shuffles and dice. The **Sealed Rock-Paper-Scissors** Studio template shows the pattern end to end. **[REFEREE.md](./REFEREE.md)** documents the full host API and limits, and includes a complete referee written in Rust.

---

## Scaling Without Swapping Backends

Every `m-dash` node is stateless: it holds sockets and caches, while MongoDB holds rooms, CAS versions, and the event log. Add nodes behind any load balancer (no sticky sessions); a game that outgrows one box keeps the same API and the same database.

What keeps per-node cost proportional to *local* players instead of global traffic:

- **Channel-addressed documents.** Every document that fans out carries its route in `_id`:

  | Collection | `_id` | Watched by a node when a local player subscribes to |
  | --- | --- | --- |
  | `rooms` | `{appId}:r:{code}` | `room:{code}` (exact id) or any `lobby:*` (the app's `:r:` range) |
  | `presence` | `{appId}:p:{uid}` | `presence` or any `room:*` in that app |
  | `scores` | `{appId}:b:{board}:{period}:{uid}` | `board:{board}` (the board's prefix range) |
  | `profiles` | `{appId}:u:{uid}` | Always (low volume; every node caches cards). Published on `profiles` |

  `documentKey._id` is on every change event, including updates and deletes, and MongoDB evaluates `_id` predicates **inside the oplog scan, before any post-image or `updateLookup` read** (visible in a change stream `explain`). Each node's filter is the exact set of rooms, boards, and apps its players watch, so another app's traffic, or another node's rooms, never costs this node a database read, a network byte, or a decode. Insert-only collections (`messages`, `signals`, `ephemeral`) are filtered on `fullDocument.appId`/`channel`/`roomCode`, which MongoDB also pushes into the oplog scan for inserts. The `_id` doubles as the natural-key unique index, so routing costs no extra index.
- **Gapless filter rebuilds.** When a channel gets its first local subscriber, the hub records the stream position at that instant. The feed reopens with the widened filter (at most every `MDASH_STREAM_REBUILD_MS`), resuming from that recorded position, so events the old filter skipped are replayed. Events it already delivered are skipped by id. Narrowing happens lazily once a minute. Past `MDASH_STREAM_FILTER_MAX_KEYS` exact keys, a feed widens to whole apps rather than sending huge filters. Operators watch `mdash_changestream_filter_keys{feed}`, `mdash_changestream_rebuilds_total`, and `mdash_changestream_replay_skips_total`.
- **Lease renewals never leave the database.** Presence writes are pipeline updates that bump `rev` only when a visible field (status, room, name, avatar, meta) changes. The stream drops presence updates without `rev` in their delta, so a heartbeat costs one write and zero fan-out. TTL expiry is routed from the `_id` alone and published as `status: "offline"`.
- **Exact per-event room snapshots.** The rooms feed reads post-images (the pre-image that `rooms` already stores for kick detection plus the oplog delta) instead of `updateLookup`. Every `room.updated` carries its own `stateVersion`, never a later one, and costs no extra collection read.
- **Interest-gated dispatch.** Even within a feed, the dispatcher checks whether any local socket (or live replay ring) cares about a channel *before* sanitizing or serializing anything.
- **Serialize once, share by reference.** Each event becomes one immutable frame (`Utf8Bytes`); delivering it to 64 sockets is 64 reference-count bumps, and the WebSocket writer sends it without copying.
- **Spliced hidden-state frames.** Rooms with `secret`/`private` serialize the public body once with a random placeholder, then splice each viewer's own `private` entry into the byte string. Viewers with no private entry share one frame. No per-viewer JSON tree is ever built.
- **Per-room action lanes.** Concurrent actions on one room queue in-process (FIFO, 10s timeout → `503 room_busy`) instead of racing the CAS and re-running the referee for nothing. Cross-node races are still settled by the `stateVersion` CAS, so correctness never depends on routing.
- **Pre-linked, pooled referees.** Uploaded modules are compiled and import-checked once (`InstancePre`, cached by SHA-256), then instantiated from a pooled allocator with pre-reserved memory slots. Input JSON is built only if the guest asks for it, and untouched state moves through without a clone.
- **Bounded memory.** Replay rings exist only for channels with subscribers and are evicted 5 minutes after the last one leaves; dropped SSE streams release their connection slot and subscriptions immediately; closed subscribers are pruned on the next delivery.

Measured on one laptop core (`cargo test --release --lib -- --ignored bench_ --nocapture`):

| Hot path | Before | After |
| --- | --- | --- |
| Tic-Tac-Toe referee action (compile cached) | ~17 µs | ~9–13 µs |
| Fan-out, 64 subscribers × 9 KB room frame | ~105 µs | ~45–65 µs |
| Same, hidden-state room (per-viewer frames) | ~3,450 µs | ~125–140 µs |

Two `m-dash` nodes sharing one database are covered by an integration test (`nodes_only_read_the_change_events_their_players_watch`): 20 room writes reach the node whose player watches the room and **zero** reach the other node, until one of its players subscribes. A second test writes during a filter rebuild and asserts every event arrives exactly once, in order.

### Multi-node load test

[`tests/load.rs`](./tests/load.rs) starts three `m-dash` nodes on one replica set and drives 60 rooms × 4 WebSocket players. Each room's host writes 40 state versions back to back. Halfway through, a late joiner subscribes on a *different* node, so filters rebuild in the middle of the burst. It runs two placements: **spread** (each room's players spread over all nodes, the worst case) and **affinity** (a room's players share a node, as with room-code routing at the load balancer). Every socket must see every version exactly once and in order, or the test fails.

```bash
MDASH_TEST_MONGO_URI='mongodb://127.0.0.1:27017/?directConnection=true' \
  cargo test --release --test load -- --ignored --nocapture
# knobs: LOAD_NODES LOAD_ROOMS LOAD_PLAYERS LOAD_WRITES LOAD_REBUILD_MS
```

Result on one Apple M4 Max laptop: all three nodes, the test client, and a single-member MongoDB 8.3 replica set in Docker share 14 cores (300 sockets, 2,400 writes, rebuild throttle 150 ms, median of 3 runs):

| Placement | Writes/s | Write p50 / p99 | Fan-out p50 / p95 / p99 | Deliveries | Change events read per node |
| --- | --- | --- | --- | --- | --- |
| spread | ~5,400 | 7.8 / 26 ms | 28 / 55 / 63 ms | 9,600 / 9,600 | 2,460 each (all rooms + late joins) |
| affinity | ~5,900 | 7.3 / 22 ms | 12 / 89 / 104 ms | 9,600 / 9,600 | ~1,250 each (≈ half) |

How to read it:
- **Fan-out** is the time from the HTTP write to the frame on each subscriber's socket: MongoDB commit, change stream, filter, serialize, send.
- **Interest filtering halves each node's reads** with room affinity. A node reads only its own rooms plus the late joiners it hosts, and the other half of the cluster's traffic never leaves MongoDB. With one-third of rooms per node and no late joiners, it would be one-third.
- **The affinity p95 is the cost of a rebuild.** A late joiner's subscription widens a node's filter, and the reopened stream replays from the subscribe position so nothing is missed. Events in that window arrive up to one throttle interval late. Spread placement already watches every room on every node, so it rarely rebuilds; about one run in three still shows a 250–300 ms p95 when a rebuild lands mid-burst.
- **It found a real bug.** With `LOAD_REBUILD_MS=25`, stacked rebuilds could rewind past events that an earlier replay had already deduplicated, which duplicated or reordered a single frame in about one run out of three. Rebuilds now rebase the stream cursor and keep replayed ids suppressed until the dedupe window closes. A deterministic unit test pins the case, and `interest_churn_keeps_delivery_exactly_once` (two nodes, 25 ms throttle) runs on every CI push.

**Where the ceiling moves next.**
- **Database writes.** A single replica set's write throughput is the limit. The routing `_id`s are ready-made shard keys: shard `rooms`, `presence`, and `scores` on `_id` and each app's documents stay contiguous, with no code changes.
- **Very large per-node room counts.** Past `MDASH_STREAM_FILTER_MAX_KEYS` rooms on one node, its rooms feed widens to whole apps. Routing players by room code at the load balancer keeps every node's room set small and exact.

---

## HTTP & WebSocket API Summary

### Studio & SDK
- `GET /`, `GET /studio` — Embedded **m-dash Studio** web UI
- `GET /mdash-embed.js` — Self-contained one-tag browser embed (`window.mStash` + `window.mDash`)
- `GET /mdash.js`, `GET /mdash.d.ts` — ES Module client and full TypeScript declarations
- `GET /.well-known/m-dash.json`, `GET /v1/studio/config` — Service & upstream discovery
- `GET /v1/studio/integration.md?app=pk_…&name=…` — Tailored AI coding agent guide
- `GET /v1/studio/starters`, `GET /play/{id}?app=pk_…` — Starter game catalog and hosted, playable starters
- `GET /demo[?app=pk_…]` — Two-player Blackjack demo for a game (without `?app=`, the operator's `MDASH_DEMO_APP_KEY`)
- `GET /v1/studio/apps/{id}/sites`, `PUT|DELETE /v1/studio/apps/{id}/sites/{name}`, `GET /` on `{id}.<sites zone>` — 5-day game hosting
- `POST /v1/studio/apps/{id}/vibe`, `GET /v1/studio/apps/{id}/vibe/jobs/{job}` — Vibe coding jobs (generate → audit → AI review → repair → deploy)
- `/v1/studio/auth/{signup,login}`, `/v1/studio/me`, `/v1/studio/apps`, `/v1/studio/apps/claim`, `/v1/studio/apps/{id}`, `/v1/studio/apps/{id}/{owner,rotate-secret,pulse}`, `/v1/studio/rules-templates`, `/v1/studio/apps/{id}/rules[/{mode}]`, `/v1/studio/apps/{id}/rules/simulate`, `/v1/studio/function-templates`, `/v1/studio/apps/{id}/functions[/{name}[/run]]`, `/v1/studio/apps/{id}/functions/logs`, `/v1/studio/apps/{id}/boards/{board}/writer`, `/v1/studio/wasm-templates`, `/v1/studio/apps/{id}/hooks[/{mode}[/simulate]]` — Stateless Studio control-plane bridge, Game Rules editor & MongoDB simulator, Functions editor, runner & logs, WASM referee editor & simulator

### Gameplay Runtime (`X-M-Stash-App: pk_…` + `Authorization: Bearer <jwt>`)
- **Leaderboards:** `PUT|GET /v1/boards/{board}/config`, `POST /v1/boards/{board}/scores`, `GET /v1/boards/{board}/{top,me,around}`, `GET /v1/public/boards/{board}/top?app=pk_…`
- **Rooms, Rules, Blind Vault & WASM Referees:** `POST|GET /v1/rooms`, `POST /v1/rooms/quick-match`, `PUT|GET|DELETE /v1/rooms/modes/{mode}/rules`, `PUT|GET|DELETE /v1/rooms/modes/{mode}/hook`, `GET /v1/rooms/{code}` (`mDash.rooms.get`), `POST /v1/rooms/{code}/{join,leave,kick,action,status,vault}`, `PUT /v1/rooms/{code}/state`
- **Host authority (`room.host` / `room.dispatch`):** `POST /v1/rooms/{code}/pulse` or WebSocket `room.pulse` (host heartbeat; other members' takeover check; over the socket, the server keeps beating for the host while the socket answers pings), `POST /v1/rooms/{code}/intents` (queue an action), `POST /v1/rooms/{code}/intents/next` (host claims the oldest), `POST /v1/rooms/{code}/intents/{id}/done`, `GET /v1/rooms/{code}/intents/{id}` (sender reads the outcome)
- **Server functions:** `POST /v1/fn/{name}` (`mDash.fn`): `{ args }` → `{ result }`; game admins `PUT|GET|DELETE /v1/fn/{name}` to deploy
- **In-game AI:** `POST /v1/ai/ask` (`mDash.ai.ask`): `{ prompt, system?, schema?, json?, temperature?, maxTokens? }` → `{ text, json?, usage }`
- **Chat & Presence:** `GET|POST /v1/chat/{channel}/messages`, `PUT|GET /v1/presence`
- **Profiles & Avatars:** `GET|PATCH /v1/profiles/me`, `GET /v1/profiles?ids=…&usernames=…`, `GET /v1/avatars` (styles and code format); live `profile.updated` events on the `profiles` channel
- **Real-Time:** `POST /v1/live/ticket`, `GET /v1/live?app=pk_…&ticket=sse_…`, `GET /v1/ws?app=pk_…`
- **Operations:** `GET /healthz`, `GET /readyz`, `GET /metrics`

### WebSocket JSON Frames (`GET /v1/ws?app=pk_…`)
```json
{ "id": "1", "op": "auth", "app": "pk_...", "token": "<jwt>" }
{ "id": "2", "op": "sub", "channels": ["room:ABCD", "board:weekly", "profiles"] }
{ "id": "3", "op": "unsub", "channels": ["board:weekly"] }
{ "id": "4", "op": "room.state", "code": "ABCD", "ifVersion": 12, "state": { "turn": "p2" } }
{ "id": "5", "op": "room.action", "code": "ABCD", "action": { "type": "move", "cell": 4 } }
{ "id": "6", "op": "room.broadcast", "code": "ABCD", "event": "cursor", "data": { "x": 10, "y": 20 } }
{ "id": "7", "op": "chat.send", "channel": "room:ABCD", "text": "glhf" }
{ "id": "8", "op": "rtc.signal", "code": "ABCD", "to": "674c...", "payload": { "kind": "offer", "sdp": "..." } }
{ "id": "9", "op": "presence.set", "status": "in_game", "roomCode": "ABCD" }
{ "op": "ping" }
```

---

## Configuration & Safety Caps

| Variable | Required | Default | Purpose |
| --- | --- | --- | --- |
| `MDASH_PORT` | No | `8090` | HTTP / WebSocket listen port |
| `MDASH_MONGO_URI` | Yes | `mongodb://localhost:27017/?replicaSet=rs0` | MongoDB 6.0+ replica-set or sharded cluster URI (change-stream pre/post-images) |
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
| `MDASH_WASM_CONCURRENCY` | No | CPU count | Max simultaneous referee executions per process (one blocking thread each) |
| `MDASH_PUBLIC_URL` | No | unset (hosting off) | This m-dash's public address; hosted pages may only load the embed from and connect to it |
| `MDASH_SITES_URL` | No | unset (hosting off) | Wildcard origin for hosted games, e.g. `https://*.play.example.com`; each site is served at `{id}.play.example.com`. Its zone must not contain the Studio host |
| `GEMINI_API_KEY` | No | unset (vibe coding and in-game AI off) | Enables Studio vibe coding and `mDash.ai.ask`; never sent to browsers |
| `MDASH_VIBE_MODEL` / `MDASH_VIBE_JUDGE_MODEL` | No | `gemini-flash-latest` | Generator and reviewer models |
| `MDASH_VIBE_APP_DAILY_CAP` / `MDASH_VIBE_DAILY_CAP` | No | `40` / `500` | Generations per game per day / across all games per day |
| `MDASH_AI_MODEL` | No | `MDASH_VIBE_MODEL` | Model behind `mDash.ai.ask` |
| `MDASH_AI_APP_DAILY_CAP` / `MDASH_AI_DAILY_CAP` | No | `300` / `5000` | In-game AI calls per game per day / across all games per day (plus 6-call bursts per player, refilling one every 5 s) |
| `MDASH_ASSISTANT_MODEL` | No | `MDASH_VIBE_MODEL` | Model behind the 🤖 AI builder for functions and rules |
| `MDASH_ASSISTANT_APP_DAILY_CAP` / `MDASH_ASSISTANT_DAILY_CAP` | No | `40` / `500` | AI-builder turns per game per day / across all games per day |
| `MDASH_HOST_STALE` | No | `15s` | A room host whose heartbeat is older than this is replaced by the next player (only hosts that have been pulsing, i.e. using `room.host` / `room.sync` in host rooms) |
| `MDASH_WS_PING` | No | `15s` | WebSocket ping cadence. Browsers answer pings even in throttled background tabs, so a host's live socket keeps its heartbeat fresh; a socket silent for two pings plus 5 s counts as gone |
| `MDASH_FN_TIMEOUT` | No | `2s` | Wall-clock limit per server function call, including time waiting on MongoDB (whole seconds, up to 30) |
| `MDASH_FN_CONCURRENCY` | No | 2 × CPU count | Server function calls running at once per process; more wait up to 3 s, then get `503 fn_busy` |
| `MDASH_FN_APP_DAILY_CAP` | No | `20000` | Server function calls per game per day |
| `MDASH_DEMO_APP_KEY` | No | unset | Game key (`pk_…`) behind `/demo` when no `?app=` is given; its game must allow this m-dash's origin |
| `MDASH_STREAM_FILTER` | No | `interest` | `interest` filters each node's change streams to what its players watch; `all` watches everything |
| `MDASH_STREAM_REBUILD_MS` | No | `150` | Minimum time between change-stream filter rebuilds |
| `MDASH_STREAM_FILTER_MAX_KEYS` | No | `5000` | Exact rooms/boards/channels per filter before it widens to whole apps |

**Hard runtime bounds:** HTTP body `<= 512 KB`, WASM module `<= 256 KB` (`<= 2 MB` linear memory, `<= 256 KB` stack), WS frame `<= 64 KB`, room `state` `<= 32 KB`, room `action` `<= 8 KB`, rulebook `<= 64 KB`, server function source `<= 64 KB` (50 per game; per call `<= 32 MB` memory, 50 ctx calls, 8 KB args, 256 KB result; documents `<= 16 KB`, 25,000 per game), WebRTC signal `<= 16 KB`, chat `<= 500` chars, board `meta` `<= 512 B`, presence `meta` `<= 256 B`, profile `displayName` `<= 24` chars and `bio` `<= 140` chars (6 updates/min), max `64` players/room, max `5` concurrent WS connections per `(appId, uid)`, max `20` subscriptions per socket.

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

- **[The Live Layer](./blog-1.md)** — Why multiplayer games need a second backend, and how `m-dash` runs rooms, leaderboards, and fan-out on interest-filtered MongoDB change streams with zero Redis.
- **[One Script Tag, Zero Stored Secrets](./blog-2.md)** — How borrowed trust, `m-dash` Studio, and a framework-neutral browser embed eliminate both developer friction and cross-service credential blast radius.
- **[The Database Is the Referee](./blog-3.md)** — Why game rules moved from WASM to the host's browser to MongoDB itself, how a move becomes one atomic `findOneAndUpdate`, what a code review caught, and the costs.

## Guides

- **[BEST-PRACTICES.md](./BEST-PRACTICES.md)** — Write policies, rooms that never miss an update, shareable invite links, CAS retries, hidden information, profiles and avatars, sessions, fast-moving data, leaderboards, and error handling.
- **[RULES.md](./RULES.md)** — Game rules that run inside MongoDB: built-in rulebooks, writing your own, how a move becomes one atomic update, the full reference, deploying, and errors.
- **[FUNCTIONS.md](./FUNCTIONS.md)** — Server functions: one JS file per function, `mDash.fn`, the scoped `db`, errors, limits, the sandbox, templates, and deploying from CI.
- **[REFEREE.md](./REFEREE.md)** — Where game logic runs (rules, browser JS, or WASM), and writing sandboxed WebAssembly referees: the host API, limits, hidden state, the simulator, and a complete Rust example.
- **[HOSTING.md](./HOSTING.md)** — 5-day game hosting on per-game origins: the CSP, the upload audit, the API, and setup.
- **[VIBES.md](./VIBES.md)** — Vibe coding: the generate → audit → review → repair pipeline, the prompt contract, limits, and PWA export.
- **[DEPLOY.md](./DEPLOY.md)** — Production runbook: Render, wildcard DNS and TLS, MongoDB Atlas, verification, and troubleshooting.

