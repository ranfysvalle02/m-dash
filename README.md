# m-dash: Technical Implementation Specification

> **Status:** Draft architecture & implementation blueprint (temporary design doc)  
> **Companion to:** `m-stash` (Go + MongoDB)  
> **Language / Runtime:** Rust (`axum` + `tokio` + `mongodb`)  
> **Core Rule:** *Make the insecure version inexpressible.* Every identity (`uid`), tenant (`appId`), and role (`role`) comes strictly from verified `m-stash` credentials—never from client input.

---

## 1. Purpose & Boundaries

`m-dash` is a standalone, single-binary Rust game backend layered on top of `m-stash` and MongoDB. It provides the stateful, real-time, and ranked primitives that intentionally do **not** belong in `m-stash` (per `vision.md`):

- **Leaderboards (`boards`)** — sorted top-N, surrounding ranks, atomic best/sum/latest scoring, automatic period resets.
- **Rooms & Matchmaking (`rooms`)** — room codes, atomic capacity-safe joins, quick-match queues, versioned shared state (CAS), host/member roles.
- **Chat (`chat`)** — global, lobby, room, and DM channels with cursor history, TTL retention, and rate limiting.
- **Presence (`presence`)** — cross-instance online/status/current-room leases.
- **Live Fan-out (`ws` & `live`)** — single MongoDB Change Stream per `m-dash` process fanning updates to WebSocket and SSE subscribers with zero Redis dependency.
- **WebRTC Signaling (`rtc.signal`)** — authenticated offer/answer/ICE relay between room peers for high-frequency P2P DataChannel games.
- **Optional Authoritative Room Logic (Phase 4+)** — sandboxed WASM room hooks (`wasmtime`) with zero database access.

### Strict Division of Ownership

```text
┌───────────────────────────┐          ┌──────────────────────────────┐
│      Browser / Game       │          │   Trusted Game Server (opt)  │
└──────┬─────────────┬──────┘          └──────────────┬───────────────┘
       │             │                                │
       │ HTTPS       │ WSS / HTTPS                    │ HTTPS (admin / sk_)
       │ (pk_ + JWT) │ (pk_ + JWT)                    │
       ▼             ▼                                ▼
┌──────────────┐   GET /v1/auth/verify   ┌────────────────────────────┐
│   m-stash    │◀────────────────────────│           m-dash           │
│     (Go)     │   GET /v1/me/namespace  │           (Rust)           │
├──────────────┤                         ├────────────────────────────┤
│ • Apps (pk/sk)                         │ • Leaderboards (scores)    │
│ • Auth/OAuth │                         │ • Rooms & Matchmaking      │
│ • Namespaces │                         │ • Chat & Presence          │
│ • Me / Shared│                         │ • WS / SSE Change-Stream   │
│ • Outbox/WH  │                         │ • WebRTC Signaling         │
└──────┬───────┘                         └─────────────┬──────────────┘
       │                                               │
       ▼                                               ▼
  DB: m_stash                                     DB: m_dash
 (Replica Set)                          (Same Cluster, Separate DB)
```

- `m-dash` **never** reads or writes `m-stash` collections (`_users`, `_m_stash_apps`, `namespaces`, `resources`, `_m_stash_outbox`).
- `m-dash` stores only `appId` (hex string from `claims.appId`) and `userId` (hex string from `claims.uid`) on its own documents in its own MongoDB database (`MDASH_MONGO_DB`, default `m_dash`).
- `m-stash` keeps `JWT_SECRET` strictly to itself. `m-dash` never signs or symmetrically verifies `m-stash` HS256 JWTs directly.

---

## 2. Authentication & Identity Bridge

### 2.1 How `m-stash` Tokens Work Today

`m-stash` verifies bearer tokens at `GET /v1/auth/verify` (`application.go:94`, `auth.go:322`):

- **Required request headers:**
  - `X-M-Stash-App: pk_...` (validated by `resolveApp` against `_m_stash_apps`)
  - `Authorization: Bearer <jwt>` (validated by `authenticate` with HS256, `iss`, `aud`, `exp`, `uid == sub`, `claims.appId == app._id`, and `privilegedTokenCurrent` for `admin`/`builder`/`operator`)
- **Success response (`200 OK`):**
  ```json
  {
    "active": true,
    "claims": {
      "sub": "674a...",
      "uid": "674a...",
      "appId": "6749...",
      "email": "player@example.com",
      "role": "user",
      "iss": "m-stash",
      "aud": ["m-stash"],
      "jti": "674b...",
      "issuedAt": 1732900000,
      "expiresAt": 1733504800
    }
  }
  ```

### 2.2 Verification Flow in `m-dash`

1. **Extract credentials:**
   - **REST / SSE:** Read `X-M-Stash-App` header (or `?app=` for browser `EventSource`, matching `m-stash`) and `Authorization: Bearer <token>`. (Note: `EventSource` cannot set custom headers; support `?app=pk_...` + a short-lived `?ticket=` obtained via `POST /v1/live/ticket` so raw JWTs never appear in query strings or proxy logs.)
   - **WebSocket (`GET /v1/ws?app=pk_...`):** Accept the upgrade with `app=pk_...`, then require an initial `auth` client frame `{ "op": "auth", "app": "pk_...", "token": "<jwt>" }` within 5 seconds before any other frame is processed. This keeps JWTs out of URLs/logs while keeping standard browser `new WebSocket(...)` zero-dependency.
2. **Verify against `m-stash` (`GET /v1/auth/verify`):**
   - Compute cache key: `sha256(app_pk + "\0" + token)`.
   - On cache hit (where `now < min(cached_until, claims.expires_at)`), return cached `VerifiedPlayer` immediately.
   - Cache TTL policy:
     - `role == "user"`: cache for `min(60s, exp - now)` (plus optional JTI blacklist/eviction).
     - `role == "admin"` (or other privileged roles): cache for `min(10s, exp - now)` so `m-stash`'s `CredentialsChangedAt` owner-revocation check propagates promptly.
   - On cache miss, call `GET {MSTASH_API_URL}/v1/auth/verify` with `X-M-Stash-App` and `Authorization: Bearer <token>` (timeout: 3s).
   - Never log the bearer token or cache key unhashed.
3. **Resolve player display handle (`username` / `displayName`):**
   - `Claims` does **not** include the player's `username`; `email` must **never** be exposed to other players in leaderboards, rooms, or chat.
   - On first sight of `(appId, uid)` (or when display cache expires, e.g. 5m TTL), `m-dash` calls `GET {MSTASH_API_URL}/v1/me/namespace` using the caller's token and extracts:
     - `data.slug` -> `username` (immutable handle in `m-stash`)
     - `data.displayName` -> `displayName`
     - `data.avatarURL` -> `avatarUrl`
   - Store this in an in-memory profile cache keyed by `(appId, uid)`. If a user is an app `admin` without a personal namespace (`404` on `/v1/me/namespace`), assign `username: "admin"`, `displayName: "Admin"`.

### 2.3 Trusted Server-Side Writes (`writer: "server"`)

For anti-cheat leaderboards or authoritative match awards, a game's backend needs to write scores without pretending to be a player:

- **Works today with zero `m-stash` changes:** Authenticate the game backend using the app's `admin` user JWT (`claims.role == "admin"`). `m-dash` treats `claims.role == "admin"` as trusted for `appId` (same as `m-stash` shared resources).
- **Recommended `m-stash` addition (Phase 4):** Add `POST /v1/auth/verify-secret` on `m-stash` (accepting `X-M-Stash-App: pk_...` + `Authorization: Bearer sk_...` and calling `matchesAppSecret`) returning `{ active: true, claims: { uid: "000000000000000000000000", role: "service", appId: "..." } }`. Then `m-dash` can verify `sk_...` tokens identically to JWTs without exposing bcrypt hashes or `SecretKeyHash`.

### 2.4 Recommended Future `m-stash` Enhancements (Non-Blocking)

1. **EdDSA (Ed25519) + `GET /.well-known/jwks.json`:** Allows `m-dash` to verify member JWTs locally with zero HTTP round-trip, keeping `/v1/auth/verify` only as a fallback or for privileged revocation checks.
2. **Guest Accounts (`POST /v1/auth/guest`):** Provisions a `kind: "guest"` user + personal namespace in `m-stash` with a random handle (e.g. `player-7f3a`) so players can play immediately and later link email/GitHub/Google via `/v1/me/identities` without changing `uid`.
3. **App Limits Exposure:** Expose `{ sandbox: bool, active: bool }` on `/v1/auth/verify` (or an internal `/v1/internal/apps/{pk}` endpoint) so `m-dash` can automatically apply tighter room/connection/message quotas to `m-stash` sandbox tenants.

---

## 3. MongoDB Data Model & Indexes (`m_dash` Database)

All collections live in `m_dash`. Every document carries `appId: String` (the 24-char hex `ObjectID` from `claims.appId`). Every query and index starts with `appId`.

### 3.1 `board_configs` (Leaderboard Definitions)

Optional configuration per `(appId, board)`. If absent when a score is submitted, `m-dash` uses sensible defaults (`order: "desc"`, `mode: "best"`, `writer: "client"`, `reset: "never"`), unless `MDASH_REQUIRE_BOARD_CONFIG=true` is set.

```json
{
  "_id": "ObjectId",
  "appId": "6749...",
  "board": "weekly",
  "order": "desc",          // "desc" (high score) | "asc" (speedrun / golf)
  "mode": "best",           // "best" ($max/$min) | "sum" ($inc) | "latest" ($set)
  "writer": "client",       // "client" (any user writes own uid) | "server" (admin/service only)
  "reset": "weekly",        // "never" | "daily" | "weekly" | "monthly"
  "retainPeriods": 4,       // how many past periods to keep before TTL reaps them
  "minScore": 0,            // optional sanity bounds
  "maxScore": 1000000,
  "updatedAt": "ISODate"
}
```

**Indexes:**
- `{ appId: 1, board: 1 }` — `unique: true`

### 3.2 `scores` (Leaderboard Entries)

One document per `(appId, board, period, userId)`.

```json
{
  "_id": "ObjectId",
  "appId": "6749...",
  "board": "weekly",
  "period": "2026-W49",     // "all" for never | "2026-11-30" for daily | "2026-W49" for weekly | "2026-11" for monthly
  "userId": "674a...",
  "username": "ada",
  "displayName": "Ada",
  "score": 1840.0,          // f64 or i64 (stored consistently as BSON Double or Int64; use Int64 or Double cleanly — prefer f64/Double or explicit numeric)
  "meta": { "character": "knight" }, // optional small JSON <= 512 bytes
  "updatedAt": "ISODate",
  "expiresAt": "ISODate"    // omitted when reset == "never"
}
```

**Indexes:**
- `{ appId: 1, board: 1, period: 1, userId: 1 }` — `unique: true`
- `{ appId: 1, board: 1, period: 1, score: -1, updatedAt: 1 }` — top-N descending + rank count
- `{ appId: 1, board: 1, period: 1, score: 1, updatedAt: 1 }` — top-N ascending + rank count
- `{ expiresAt: 1 }` — TTL `expireAfterSeconds: 0`

**Atomic Update Semantics:**
- `mode == "best"` & `order == "desc"`: `updateOne(filter, { $max: { score }, $set: { username, displayName, meta, updatedAt, expiresAt }, $setOnInsert: { appId, board, period, userId } }, upsert: true)`
- `mode == "best"` & `order == "asc"`: same with `$min: { score }`.
- `mode == "sum"`: `$inc: { score: delta }`.
- `mode == "latest"`: `$set: { score }`.
- **Rank Query (index-only count):**
  - For `desc`: `countDocuments({ appId, board, period, $or: [{ score: { $gt: myScore } }, { score: myScore, updatedAt: { $lt: myUpdatedAt } }] }) + 1`
  - For `asc`: invert `$gt` -> `$lt`.

### 3.3 `rooms` (Lobbies, Matchmaking, & Shared Room State)

```json
{
  "_id": "ObjectId",
  "appId": "6749...",
  "code": "ABCD",           // 4-6 char uppercase unambiguous alphanumeric (no 0/O/1/I)
  "mode": "duel",           // developer-defined matchmaking bucket
  "visibility": "public",   // "public" (discoverable/quickMatch) | "private" (code-only)
  "status": "open",         // "open" | "playing" | "closed"
  "hostId": "674a...",
  "maxPlayers": 4,
  "memberCount": 2,         // maintained atomically alongside members[]
  "members": [
    { "userId": "674a...", "username": "ada", "displayName": "Ada", "joinedAt": "ISODate" },
    { "userId": "674c...", "username": "bob", "displayName": "Bob", "joinedAt": "ISODate" }
  ],
  "writePolicy": "any",     // "any" (any member can CAS state) | "host" (only hostId can CAS state)
  "state": { "turn": "bob", "board": [0, 1, 0] }, // max 32 KB serialized JSON
  "stateVersion": 12,       // monotonically incremented on every state write
  "createdAt": "ISODate",
  "updatedAt": "ISODate",
  "expiresAt": "ISODate"    // sliding TTL (e.g. now + 30m on activity; 5m after empty/closed)
}
```

**Indexes:**
- `{ appId: 1, code: 1 }` — `unique: true`
- `{ appId: 1, visibility: 1, status: 1, mode: 1, memberCount: 1, createdAt: 1 }` — quick-match & lobby browser
- `{ appId: 1, "members.userId": 1 }` — find rooms a player belongs to
- `{ expiresAt: 1 }` — TTL `expireAfterSeconds: 0`

**Race-Free Join & Quick-Match:**
- **Join by code:**
  ```js
  findOneAndUpdate(
    {
      appId,
      code,
      status: { $ne: "closed" },
      "members.userId": { $ne: uid },
      $expr: { $lt: ["$memberCount", "$maxPlayers"] }
    },
    {
      $push: { members: memberDoc },
      $inc: { memberCount: 1 },
      $set: { updatedAt: now, expiresAt: now + roomTTL }
    },
    { returnDocument: "after" }
  )
  ```
  *(If the caller is already in `members`, handle idempotently by returning the current room document instead of erroring.)*
- **Quick-match:** Same `findOneAndUpdate` sorted by `{ createdAt: 1 }` against `{ appId, visibility: "public", status: "open", mode, "members.userId": { $ne: uid }, $expr: { $lt: ["$memberCount", "$maxPlayers"] } }`. If `None`, atomically create a new room with `memberCount: 1`.
- **Host migration on leave:** If `hostId == uid` leaves and `members` is non-empty, promote `members[0].userId` to `hostId`. If `memberCount == 0`, set `status: "closed"` and `expiresAt: now + 60s`.
- **State CAS write:**
  Filter includes `{ appId, code, "members.userId": uid, stateVersion: expectedVersion }` (plus `hostId: uid` when `writePolicy == "host"`). Update applies `{ $set: { state, updatedAt, expiresAt }, $inc: { stateVersion: 1 } }`. Zero match -> `409 Conflict` with current `{ state, stateVersion }`.

### 3.4 `messages` (Chat & System Room Events)

```json
{
  "_id": "ObjectId",
  "appId": "6749...",
  "channel": "room:ABCD",   // "global" | "lobby:<id>" | "room:<CODE>" | "dm:<minUid>:<maxUid>"
  "senderId": "674a...",
  "senderName": "ada",
  "kind": "chat",           // "chat" | "system"
  "text": "gg!",            // validated <= 500 UTF-8 chars, trimmed
  "createdAt": "ISODate",
  "expiresAt": "ISODate"
}
```

**Indexes:**
- `{ appId: 1, channel: 1, _id: -1 }` — fast recent history & cursor pagination
- `{ expiresAt: 1 }` — TTL `expireAfterSeconds: 0` (24h for rooms, 7d for global/dm)

### 3.5 `presence` (Online & Room Presence)

```json
{
  "_id": "ObjectId",
  "appId": "6749...",
  "userId": "674a...",
  "username": "ada",
  "status": "in_game",      // "online" | "away" | "in_game"
  "roomCode": "ABCD",       // optional
  "meta": { "map": "dust" },// optional <= 256 bytes
  "instanceId": "dash-01",
  "updatedAt": "ISODate",
  "expiresAt": "ISODate"    // now + 45s; renewed by server heartbeat while WS/SSE active
}
```

**Indexes:**
- `{ appId: 1, userId: 1 }` — `unique: true`
- `{ appId: 1, status: 1, updatedAt: -1 }`
- `{ expiresAt: 1 }` — TTL `expireAfterSeconds: 0`

### 3.6 `signals` (Multi-Node Ephemeral WebRTC Handshake Bus)

Used only for relaying `offer` / `answer` / `ice` across multiple `m-dash` instances without Redis. If target peer is connected to the *same* `m-dash` instance, optionally short-circuit in memory or always route through `signals` (sub-10ms on local replica set) for uniform ordering.

```json
{
  "_id": "ObjectId",
  "appId": "6749...",
  "roomCode": "ABCD",
  "from": "674a...",
  "to": "674c...",
  "payload": { "kind": "offer", "sdp": "..." }, // max 16 KB
  "createdAt": "ISODate",
  "expiresAt": "ISODate"    // now + 15s
}
```

**Indexes:**
- `{ expiresAt: 1 }` — TTL `expireAfterSeconds: 0`

---

## 4. Real-Time Engine & MongoDB Change-Stream Fan-Out

### 4.1 Architecture Rules

1. **One Change Stream per `m-dash` process** (on `m_dash` database), **never** one change stream per client.
2. Open with `FullDocumentOption::UpdateLookup` and `FullDocumentBeforeChangeOption::WhenAvailable` (useful for detecting room kicks/leaves).
3. Pipeline filter restricts events to `ns.coll` in `["rooms", "scores", "messages", "presence", "signals"]` and `operationType` in `["insert", "update", "replace", "delete"]`.
4. Maintain an in-memory `Hub`:
   - `channels: DashMap<(String /* appId */, String /* channel */), DashMap<ConnId, mpsc::Sender<ServerEvent>>>`
   - `user_conns: DashMap<(String /* appId */, String /* userId */), Vec<ConnId>>`
   - Bounded per-connection `mpsc::channel(256)` so a slow client never stalls the change-stream reader! On `TrySendError::Full`, drop non-critical frames or disconnect slow consumers with `slow_consumer`.

### 4.2 Change-Stream Event Mapping

| Collection | Operation | Target Hub Channel(s) | Event Name |
| --- | --- | --- | --- |
| `rooms` | `insert` | `room:{code}` (creator) + `lobby:{mode}` (if `visibility == "public"`) | `room.created` |
| `rooms` | `update` / `replace` | `room:{code}` + (if `visibility == "public"` & metadata changed) `lobby:{mode}` | `room.state` / `room.members` |
| `rooms` | `delete` | `room:{code}` + `lobby:{mode}` | `room.closed` |
| `scores` | `insert` / `update` | `board:{board}` | `board.score` |
| `messages` | `insert` | `{channel}` (e.g. `room:ABCD`, `global`, `dm:...`) | `chat.message` |
| `presence` | `insert` / `update` / `delete` | `presence:{appId}` or `room:{roomCode}` | `presence.update` |
| `signals` | `insert` | `user:{to}` (direct delivery only to target `uid`) | `rtc.signal` |

### 4.3 Channel Authorization Matrix (Enforced on Subscribe AND Membership Removal)

| Channel Pattern | Who May Subscribe | Enforcement |
| --- | --- | --- |
| `global` | Any verified user in `appId` | `claims.appId == channel.appId` |
| `lobby:{mode}` | Any verified user in `appId` | `claims.appId == channel.appId` |
| `board:{name}` | Any verified user in `appId` | `claims.appId == channel.appId` |
| `presence` | Any verified user in `appId` | `claims.appId == channel.appId` |
| `user:{uid}` | Only the user whose `claims.uid == uid` | Exact `uid` match |
| `dm:{a}:{b}` | Only `claims.uid == a` or `claims.uid == b` | Canonical sorted pair check |
| `room:{code}` | Only current members of `rooms` `(appId, code)` | DB membership check on subscribe; auto-unsubscribed on leave/kick |

### 4.4 Ephemeral vs. Durable Data Rule (WebRTC Guidance)

| Update Frequency / Durability | Path |
| --- | --- |
| Survives refresh / account-bound (inventory, currency, profiles) | `m-stash` (`/v1/me/resources`, `/v1/shared/resources`) |
| Turn-based state, room joins, chat, leaderboards (~<= 2 Hz) | `m-dash` + MongoDB Change Stream |
| 20–60 Hz action frames (positions, physics, voice/video) | WebRTC DataChannel (using `m-dash` `rtc.signal` for handshake only) |

*(Note: Developer brings their own TURN server such as Cloudflare Calls, Twilio, or coturn when symmetric NAT traversal is required.)*

---

## 5. HTTP & WebSocket API Specification

All HTTP routes require `X-M-Stash-App: pk_...` and `Authorization: Bearer <jwt>` (except `/healthz`, `/readyz`, `/metrics`, and public read endpoints where enabled).

### 5.1 REST Endpoints

#### Leaderboards
- `PUT /v1/boards/{board}/config` — *(Admin/Service only)* Upsert `board_configs` (`order`, `mode`, `writer`, `reset`, `retainPeriods`, `minScore`, `maxScore`).
- `GET /v1/boards/{board}/config` — Read board configuration (returns effective defaults if unconfigured).
- `POST /v1/boards/{board}/scores` — Submit score `{ "score": 1840, "meta": {...}, "userId"?: "..." }`.
  - If `writer == "client"`: `userId` is **ignored** and forced to `claims.uid`.
  - If `writer == "server"`: requires `claims.role == "admin" | "service"` and explicit `userId`.
  - Returns `{ entry, rank, improved }`.
- `GET /v1/boards/{board}/top?period=current&limit=20&cursor=...` — Top N entries (`limit` 1..100).
- `GET /v1/boards/{board}/me?period=current` — Caller's entry + 1-based `rank` + `totalEntries`.
- `GET /v1/boards/{board}/around?period=current&radius=5` — Caller's neighbors (`radius` 1..25) above and below.
- `GET /v1/public/boards/{board}/top?app=pk_...&limit=20` — Anonymous public read (when board is public).

#### Rooms & Matchmaking
- `POST /v1/rooms` — Create room `{ "mode": "duel", "visibility": "public"|"private", "maxPlayers": 4, "writePolicy": "any"|"host", "state": {...} }`. Auto-joins creator as `hostId`.
- `GET /v1/rooms?mode=duel&limit=20` — List `public` + `open` rooms in `appId`.
- `POST /v1/rooms/quick-match` — `{ "mode": "duel", "maxPlayers": 2, "initialState"?: {...} }`. Atomically joins oldest open public room or creates one.
- `GET /v1/rooms/{code}` — Read room (members only; or public metadata if `visibility == "public"`).
- `POST /v1/rooms/{code}/join` — Atomic join.
- `POST /v1/rooms/{code}/leave` — Leave room (migrates host or closes room).
- `POST /v1/rooms/{code}/kick` — *(Host only)* `{ "userId": "..." }`.
- `PUT /v1/rooms/{code}/state` — `{ "state": {...}, "ifVersion": 12 }`. Optimistic CAS update -> `200 { state, stateVersion }` or `409 Conflict`.
- `POST /v1/rooms/{code}/status` — *(Host only)* `{ "status": "open" | "playing" | "closed" }`.

#### Chat
- `GET /v1/chat/{channel}/messages?limit=50&before=<objectId>` — Cursor-paginated history (enforces channel authorization).
- `POST /v1/chat/{channel}/messages` — `{ "text": "..." }` (rate-limited, <= 500 chars).

#### Presence & Live
- `PUT /v1/presence` — `{ "status": "online"|"away"|"in_game", "roomCode"?: "ABCD", "meta"?: {...} }`.
- `GET /v1/presence?users=uid1,uid2,...` — Batch lookup up to 100 `userId`s in `appId`.
- `POST /v1/live/ticket` — Issues a 30s single-use SSE ticket (`sse_...`) bound to `(appId, uid, channels)` so `EventSource` never leaks JWTs in query strings.
- `GET /v1/live?app=pk_...&ticket=sse_...` — Server-Sent Events stream with `id:` event IDs and `Last-Event-ID` support.

#### Operations
- `GET /healthz` — Liveness (`200 OK`).
- `GET /readyz` — Checks MongoDB ping + change-stream active + `m-stash` reachability.
- `GET /metrics` — Prometheus metrics (bearer-protected via `MDASH_METRICS_TOKEN`, matching `m-stash`).

### 5.2 WebSocket Wire Protocol (`GET /v1/ws?app=pk_...`)

JSON text frames (compact, debuggable, zero-build browser friendly):

**Client -> Server:**
```json
{ "id": "1", "op": "auth", "app": "pk_...", "token": "<jwt>" }
{ "id": "2", "op": "sub", "channels": ["room:ABCD", "board:weekly"] }
{ "id": "3", "op": "unsub", "channels": ["board:weekly"] }
{ "id": "4", "op": "room.state", "code": "ABCD", "ifVersion": 12, "state": { "turn": "p2" } }
{ "id": "5", "op": "room.broadcast", "code": "ABCD", "event": "cursor", "data": { "x": 10, "y": 20 } }
{ "id": "6", "op": "chat.send", "channel": "room:ABCD", "text": "glhf" }
{ "id": "7", "op": "rtc.signal", "code": "ABCD", "to": "674c...", "payload": { "kind": "offer", "sdp": "..." } }
{ "id": "8", "op": "presence.set", "status": "in_game", "roomCode": "ABCD" }
{ "op": "ping" }
```

**Server -> Client:**
```json
{ "op": "ack", "id": "1", "ok": true, "data": { "uid": "674a...", "username": "ada" } }
{ "op": "err", "id": "4", "code": "version_conflict", "error": "Room state changed", "data": { "stateVersion": 13, "state": {...} } }
{ "op": "event", "channel": "room:ABCD", "event": "room.state", "data": { "stateVersion": 13, "state": {...}, "by": "674c..." } }
{ "op": "event", "channel": "user:674c...", "event": "rtc.signal", "data": { "code": "ABCD", "from": "674a...", "payload": {...} } }
{ "op": "pong" }
```

*Note on `room.broadcast`:* Ephemeral in-room relay (cursor, emote, typing) without MongoDB persistence—rate-limited per socket (e.g. 20 msg/sec) and only relayed to subscribers currently on `room:{code}` (local node immediately; cross-node optional via a 5s TTL `ephemeral` collection or single-node room pinning).

---

## 6. Rust Project Layout & Crates

```text
m-dash/
├── Cargo.toml
├── .env.example
├── Dockerfile
├── README.md
└── src/
    ├── main.rs          # Boot, config, MongoDB indexes, Change Stream task, Axum server + graceful shutdown
    ├── config.rs        # Env parsing & validation
    ├── error.rs         # Unified HTTP + WS error codes mapped cleanly to JSON
    ├── auth.rs          # m-stash /v1/auth/verify & /v1/me/namespace client + TTL cache + Axum extractors
    ├── db.rs            # Mongo client setup, index creation, app-scoped query helpers
    ├── hub.rs           # In-memory channel subscriptions & backpressure-safe fan-out
    ├── stream.rs        # Single MongoDB Change Stream watcher + resume token + Hub dispatch
    ├── boards.rs        # Leaderboard config, atomic score upsert, top/me/around queries
    ├── rooms.rs         # Create, join, quick-match, leave, kick, CAS state, host migration
    ├── chat.rs          # Channel auth, message persistence, cursor pagination
    ├── presence.rs      # Presence heartbeat leases & batch query
    ├── ws.rs            # WebSocket upgrade, auth timeout, frame dispatcher, keepalive
    ├── sse.rs           # /v1/live/ticket & /v1/live SSE endpoint
    ├── limits.rs        # Per-connection token bucket + per-app quotas (rooms, WS, msg/min, state bytes)
    ├── metrics.rs       # Prometheus counters/histograms (active WS, change-stream lag, verify cache hit rate)
    └── client/          # Static served client assets: /mdash.js and /mdash.d.ts
```

### Recommended `Cargo.toml` Dependencies

```toml
[dependencies]
axum = { version = "0.8", features = ["ws", "macros"] }
tokio = { version = "1", features = ["full"] }
tokio-stream = "0.1"
futures-util = "0.3"
mongodb = "3"
bson = "2"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
reqwest = { version = "0.12", default-features = false, features = ["json", "rustls-tls"] }
dashmap = "6"
moka = { version = "0.12", features = ["future"] }
sha2 = "0.10"
hex = "0.4"
rand = "0.8"
tower-http = { version = "0.6", features = ["cors", "trace", "limit"] }
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter", "json"] }
prometheus-client = "0.23"
```

---

## 7. Configuration & Limits

### Environment Variables

| Variable | Required | Default | Purpose |
| --- | --- | --- | --- |
| `MDASH_PORT` | No | `8090` | HTTP/WS listen port |
| `MDASH_MONGO_URI` | Yes | — | Replica-set or sharded MongoDB URI |
| `MDASH_MONGO_DB` | No | `m_dash` | Dedicated database name |
| `MSTASH_API_URL` | Yes | — | Base URL of `m-stash` (e.g. `http://localhost:8080` or internal URL) |
| `MDASH_ALLOWED_ORIGINS` | No | `*` (dev warning) | Comma-separated CORS / WS `Origin` allowlist |
| `MDASH_VERIFY_CACHE_TTL` | No | `60s` | Max cache TTL for `user` token verification |
| `MDASH_ADMIN_CACHE_TTL` | No | `10s` | Max cache TTL for `admin` token verification |
| `MDASH_ROOM_TTL` | No | `30m` | Sliding TTL for active rooms |
| `MDASH_CHAT_ROOM_TTL` | No | `24h` | TTL for room chat history |
| `MDASH_CHAT_GLOBAL_TTL` | No | `168h` | TTL for global/DM chat history |
| `MDASH_METRICS_TOKEN` | No | `""` | Bearer token guarding `/metrics` |

### Hard Safety Caps (Preventing Abuse)

- **WebSocket frame size:** max `64 KB`
- **Room `state` payload:** max `32 KB` serialized JSON
- **Chat message text:** max `500` UTF-8 chars; rate limit `10` messages / 10s per `(appId, uid)`
- **WebRTC signal payload:** max `16 KB`; rate limit `30` signals / 10s per `(appId, uid)`
- **Max players per room:** `64` (default `8`)
- **Max concurrent WS connections per `(appId, uid)`:** `5`
- **Max channel subscriptions per WS:** `20`
- **Board `meta` payload:** max `512` bytes

---

## 8. Client SDK (`mdash.js` & `mdash.d.ts`)

Mirrors `vibe_starter/mstash.js` — zero dependencies, works in browsers and Node 18+, and pairs directly with an `mstash` client instance:

```js
import { createClient } from "https://m-stash.example/mstash.js";
import { createDash } from "https://m-dash.example/mdash.js";

const stash = createClient({ api: "https://m-stash.example", app: "pk_…" });
await stash.login({ email, password });

const dash = createDash({ url: "https://m-dash.example", app: "pk_…", stash });

// Durable profile/save in m-stash
await stash.me.update("save", "slot-1", {
  title: "Slot 1",
  visibility: "private",
  data: { level: 4, coins: 220 },
});

// Ranked leaderboard in m-dash
await dash.boards.submit("weekly", 1840);
const { data: top } = await dash.boards.top("weekly", { limit: 10 });
const { data: myRank } = await dash.boards.me("weekly");

// Realtime room + WebRTC signaling in m-dash
const room = await dash.rooms.quickMatch({ mode: "duel", maxPlayers: 2 });
room.on("state", ({ state, stateVersion }) => render(state, stateVersion));
room.on("chat", (msg) => appendChat(msg));
room.on("signal", ({ from, payload }) => rtc.handleSignal(from, payload));

await room.chat("glhf");
await room.setState({ turn: "p2" }, { ifVersion: room.stateVersion });
await room.signal(opponentUid, { kind: "offer", sdp });
```

### Key SDK Guarantees
- **Auto-reconnect with backoff** on WebSocket drop, automatically re-authenticating with the latest `stash.token` and re-subscribing active rooms/channels.
- **No manual `userId` plumbing:** The SDK never asks the developer to pass `userId` for score submission, chat sending, or room joins.
- **Full TypeScript definitions (`mdash.d.ts`):** Distributed with `@ts-self-types="./mdash.d.ts"` and `X-TypeScript-Types`, matching `mstash.js` (`vibe_starter/mstash.d.ts`).

---

## 9. Phased Delivery & Verification Plan

### Phase 1 — Core Skeleton & Leaderboards
- Boot `axum` + `mongodb` + `m-stash` `/v1/auth/verify` + `/v1/me/namespace` cache.
- Implement `board_configs` and `scores` endpoints (`submit`, `top`, `me`, `around`, `public`).
- **Verify:** Unit tests for rank ties, `$max`/`$min`/`$inc` modes, `writer: "server"` rejection for regular users, and cross-`appId` isolation.

### Phase 2 — Rooms, Chat, & Change-Stream SSE
- Implement `rooms` and `messages` CRUD + atomic CAS + quick-match.
- Implement single-process MongoDB Change Stream watcher -> `Hub` -> `GET /v1/live` (SSE with `POST /v1/live/ticket`).
- **Verify:** Concurrent quick-match integration test (e.g. 20 concurrent joins to `maxPlayers: 2` rooms -> exact pairs, zero overfill), CAS `409` test, unauthorized room-channel subscribe rejection.

### Phase 3 — WebSocket, Presence, & WebRTC Signaling
- Implement `/v1/ws` frame protocol, `presence` leases + heartbeats, and `signals` collection relay.
- **Verify:** End-to-end 2-instance test (Client A on `m-dash-1`, Client B on `m-dash-2`, shared MongoDB): state updates, chat, presence expiry, and WebRTC offer/answer relay succeed across instances.

### Phase 4 — SDK, Starter Game, & Optional `m-stash` Upgrades
- Publish `mdash.js` + `mdash.d.ts` and a playable zero-build multiplayer starter (e.g. Tic-Tac-Toe or real-time P2P Pong).
- Optional `m-stash` PRs: `POST /v1/auth/guest`, `POST /v1/auth/verify-secret` (`sk_...`), and EdDSA JWKS.
- Optional `wasmtime` sandbox for authoritative server-tick rooms.





**Score: 9 / 10**

This is an exceptionally clean, production-minded architecture spec. It avoids the classic traps of distributed game backends (Redis sprawl, N+1 change streams, client-trusted IDs, race conditions on room joins) and stays ruthlessly disciplined about scope.

---

### What Works Really Well

* **Security-by-Construction:** Deriving `appId`, `uid`, and `role` strictly from `m-stash` verification—and explicitly ignoring client-supplied `userId` on client-writable boards—is the exact right posture. Keeping `JWT_SECRET` isolated to `m-stash` and using short-lived SSE tickets + first-frame WebSocket auth prevents credential leakage in URLs and proxy logs.
* **Zero-Redis Horizontal Scaling:** Using a **single MongoDB Change Stream per process** feeding a bounded in-memory `DashMap` + `mpsc` hub is a huge operational win. Paired with TTL-backed `signals` and `presence` collections, multiple `m-dash` instances coordinate cleanly without extra infrastructure.
* **Race-Free MongoDB Primitives:** The atomic `findOneAndUpdate` with `$expr: { $lt: ["$memberCount", "$maxPlayers"] }` for room joins/quick-match, optimistic CAS (`stateVersion`) for shared room state, and `$max`/`$min`/`$inc` upserts for leaderboards are textbook MongoDB concurrency patterns.
* **Pragmatic Latency Tiering:** Separating durable state (`m-stash`), ~2 Hz coordinated state (`m-dash` + Change Streams), and 20–60 Hz action data (WebRTC DataChannels via `rtc.signal`) avoids forcing MongoDB to act like an in-memory tick server.

---

### Edge Cases & Tightening Opportunities (What Keeps It From a 10)

1. **Change-Stream Resume Token & Reconnect Gap**
* `stream.rs` mentions a resume token, but if an `m-dash` instance restarts or experiences a transient network blip, in-memory `Hub` subscribers won't automatically know they missed events unless you emit a `resync` / `gap` control frame when a change stream resets or invalidates (`Invalidate` event / `ChangeStreamHistoryLost`).


2. **Leaderboard Rank Query Scale (`countDocuments`)**
* The index-only `countDocuments` query for `/me` and `/around` works great up to ~50k–100k entries per board period. Above that, `countDocuments` scans index keys linearly (`O(rank)`). Worth documenting a soft cap or note that very large boards (>100k active entries) will eventually want bucketing/skip-list approximation.


3. **Room Leave / Kick Race Conditions & Cleanup**
* In `3.3`, host migration (`promote members[0]`) and empty-room closing (`memberCount == 0` -> `status: "closed"`) are tricky to express in a single atomic MongoDB update if two players leave simultaneously. Using `findOneAndUpdate` with pipeline updates (MongoDB 4.2+) lets you compute `memberCount: { $size: "$members" }`, `hostId`, and `status` atomically in one round trip so a room never gets stuck with a departed `hostId` or stale `memberCount`.


4. **In-Memory Profile Cache Stale State**
* Caching `displayName` and `avatarUrl` in memory per process means if a player updates their profile in `m-stash`, different `m-dash` instances can show different names for up to 5 minutes, and existing `scores` documents still hold denormalized `username`/`displayName`. Totally fine for an MVP—just make sure `displayName` updates refresh on subsequent score submissions.


5. **Ephemeral `room.broadcast` Cross-Node Behavior**
* Section 5.2 notes `room.broadcast` delivers locally immediately and leaves cross-node relay optional. In a multi-instance deployment without sticky sessions, two players in the same room on different `m-dash` nodes would silently miss each other's `room.broadcast` frames. Either route `room.broadcast` through a short-TTL `ephemeral` collection by default or document sticky-session routing by `roomCode` as required for multi-node setups.


6. **Guest Accounts Priority**
* Section 2.4 lists `POST /v1/auth/guest` as a "Future / Non-Blocking" enhancement. For web/indie games—the exact target audience of this stack—frictionless guest play before account linking is usually Day-1 critical. Pulling that into Phase 1 or 2 will dramatically improve developer adoption.



---

### Summary Verdict

The boundaries between `m-stash` (identity + durable storage) and `m-dash` (ephemeral + real-time + ranked state) are razor-sharp, the Rust crate choices (`axum`, `tokio`, `moka`, `dashmap`, `mongodb`) are spot-on, and the phased verification plan tests the exact failure modes that break multiplayer backends (concurrent joins, CAS conflicts, cross-node fan-out). Fix the atomic leave pipeline and change-stream gap handling during implementation, and this is ready to build.
