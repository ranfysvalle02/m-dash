# Deploying m-dash

This is the production runbook for **m-dash.dev** on [Render](https://render.com) with MongoDB Atlas and Namecheap DNS. Most steps apply to any host that runs the [`Dockerfile`](./Dockerfile). For a local stack, use [`docker-compose.yml`](./docker-compose.yml) (see the README quickstart).

## The shape of a deployment

```
               m-dash.dev ─┐                    ┌─ MongoDB Atlas (replica set)
           www.m-dash.dev ─┼─► Render service ──┤
   <site-id>.play.m-dash.dev ─┘   (Docker, :8090)  └─ m-stash.com (player + builder identity)
```

One service answers on two kinds of host:

| Host | Serves |
| --- | --- |
| `m-dash.dev` (and `www.`) | Studio, the embed (`/mdash-embed.js`), every API and WebSocket, `/play/{id}` starters |
| `<12-char-id>.play.m-dash.dev` | Exactly one hosted game at `/`, plus `/healthz` and `/readyz`. Everything else, including any other host in the zone, returns 404 |

Every hosted game gets its own origin, so a game can never read Studio's session or another game's storage. This only works if the wildcard DNS record and certificate exist (see [DNS](#2-dns-namecheap)).

## 1. Render service

Create a **Web Service** from this repo with **Runtime: Docker** (Render builds the `Dockerfile`).

| Setting | Value | Why |
| --- | --- | --- |
| Health check path | `/healthz` | Liveness only. `/readyz` also checks Mongo, both change streams, and m-stash, so a short m-stash outage would otherwise take m-dash down with it |
| Instance | Starter (0.5 CPU, 512 MB) is enough to start | See [Sizing](#sizing-and-scaling) |
| Auto-deploy | On, from `main` | CI runs fmt, clippy, all tests, and the Docker build on every push |

### Environment variables

Required in production:

| Key | Value | Notes |
| --- | --- | --- |
| `PORT` | `8090` | The image listens on `MDASH_PORT=8090`. Render expects port `10000` unless `PORT` says otherwise. It *usually* detects other ports, but set this to be explicit |
| `MDASH_MONGO_URI` | `mongodb+srv://…` | Atlas connection string (secret). Must be a replica set (all Atlas clusters are) |
| `MDASH_MONGO_DB` | `m_dash` | |
| `MSTASH_API_URL` | `https://m-stash.com` | Server-to-server identity calls |
| `MDASH_PUBLIC_URL` | `https://m-dash.dev` | This service's own address. Hosted pages may load the embed from it and connect only to it (and m-stash) |
| `MDASH_SITES_URL` | `https://*.play.m-dash.dev` | Wildcard zone for hosted games. Must include `*.` and must **not** contain the public host: `https://*.m-dash.dev` would cover `m-dash.dev`'s own subdomains and is refused (hosting turns off) |

Recommended:

| Key | Value | Notes |
| --- | --- | --- |
| `MDASH_METRICS_TOKEN` | a long random string | Without it, `GET /metrics` is **public** |
| `GEMINI_API_KEY` | from Google AI Studio (secret) | Enables Studio → ✨ Vibe Code, the 🤖 AI builder for functions and rules, and in-game `mDash.ai.ask`. Never sent to browsers |
| `RUST_LOG` | `info` | Request logs are JSON lines |

Optional (defaults are fine): `MSTASH_PUBLIC_URL` (the m-stash URL browsers use, if different from `MSTASH_API_URL`), `MDASH_ALLOWED_ORIGINS` (CORS, default `*`; per-game origins are still enforced by m-stash), `MDASH_WASM_CONCURRENCY`, `MDASH_WASM_FUEL`, `MDASH_VIBE_MODEL`, `MDASH_VIBE_JUDGE_MODEL`, `MDASH_AI_MODEL`, `MDASH_AI_APP_DAILY_CAP` / `MDASH_AI_DAILY_CAP` (in-game AI quotas, default 300 per game and 5,000 overall per day), `MDASH_ASSISTANT_MODEL` / `MDASH_ASSISTANT_APP_DAILY_CAP` / `MDASH_ASSISTANT_DAILY_CAP` (the 🤖 AI builder for functions and rules; defaults follow the Vibe model and caps), `MDASH_HOST_STALE` (host takeover, default 15 s), `MDASH_WS_PING` (WebSocket pings that keep background-tab hosts alive, default 15 s), `MDASH_FN_TIMEOUT` / `MDASH_FN_CONCURRENCY` / `MDASH_FN_APP_DAILY_CAP` (server functions: 2 s per call, 2 × CPU calls at once, 20,000 calls per game per day), `MDASH_DEMO_APP_KEY` (see *The public demo*), `MDASH_STREAM_*`, TTLs. The full list is in the README's *Configuration & Safety Caps* table and [`.env.example`](./.env.example).

`.env` is for local runs only. It is git-ignored; never commit it. In Docker, Render injects the environment and `.env` is not read.

## 2. DNS (Namecheap)

First add the domains in Render (**Settings → Custom Domains**):

1. `m-dash.dev` (Render adds `www.m-dash.dev` and redirects it to the root)
2. `*.play.m-dash.dev`

Then, in Namecheap → **Advanced DNS**:

| Type | Host | Value | Purpose |
| --- | --- | --- | --- |
| **A** | `@` | `216.24.57.1` | Root → Render's load balancer. Namecheap can't CNAME the root, and Render's wildcard support requires the root to point at Render |
| CNAME | `www` | `m-dash.onrender.com.` | |
| CNAME | `*.play` | `m-dash.onrender.com.` | Every hosted game |
| CNAME | `_acme-challenge.play` | `m-dash.verify.renderdns.com.` | Lets Render issue and renew the wildcard TLS certificate (Let's Encrypt DNS-01) |
| CNAME | `_cf-custom-hostname.play` | `m-dash.hostname.renderdns.com.` | Lets Render's edge (Cloudflare) validate the wildcard |

- Copy the exact values of the last two from the Render dashboard; they are derived from the service's `onrender.com` name.
- Delete any **AAAA** records. Render is IPv4-only and they cause intermittent failures.
- If the domain has **CAA** records, allow `letsencrypt.org` and `pki.goog`, for both `issue` and `issuewild`.
- Use a 1-minute TTL while setting up, then press **Verify** on each domain in Render. Hosted games show certificate errors until `*.play.m-dash.dev` says **Verified**.
- Plan note: Hobby includes 2 custom domains; the root, `www`, and the wildcard may count as 3 ($0.25/month each beyond the plan).

Why `*.play.m-dash.dev` and not `*.m-dash.dev`: the sites zone serves hosted games and nothing else, so Studio's host must sit outside it. A dedicated subdomain also keeps game origins from ever sharing cookies with `m-dash.dev`.

## 3. MongoDB Atlas

- **Network access:** allow Render's outbound IPs (service → **Connect → Outbound**) or `0.0.0.0/0`.
- **User role:** `readWrite` **and** `dbAdmin` on `m_dash`, or `atlasAdmin`. At startup m-dash creates indexes and runs `collMod` on `rooms` (to enable change-stream pre- and post-images) and on `fn_data` (to add the document-size validator for server functions). `readWrite` alone can't, and the process exits with `fatal: …` before it listens.
- **Version:** 6.0 or newer (change-stream pre- and post-images; game rules use `$sortArray` and `$documents`); 8 recommended, and CI tests on 8. Event functions (`export const on = "room.end"`) commit a move and its queued event in one multi-document transaction, which every Atlas cluster (a replica set) supports.

There are no migrations to run: indexes, TTLs, and collection options are created idempotently on every boot.

## 4. m-stash

m-dash holds no identity of its own: builders and players are m-stash accounts, and every game is an m-stash app.

- `MSTASH_API_URL` must reach m-stash's `/healthz`, or `/readyz` reports `mstash_unreachable`.
- Player logins from a browser are allowed only from a game's **allowed origins** in m-stash. Studio manages these: hosting a site adds `https://<id>.play.m-dash.dev`, deleting it removes it, and **▶ Play** on a starter adds `https://m-dash.dev`.

### The public demo (`/demo`)

`/demo?app=pk_…` shows two players at one Blackjack table, side by side, with no sign-up, for any game. The table runs on the built-in `blackjack` rules, so nothing needs deploying. In Studio, **Starter Games → Neon Blackjack → 🔗 Demo link** allows this origin for the game's player logins and copies the link, so it works without any server setup.

To make the bare `https://m-dash.dev/demo` (the link in the README) work too:

1. In Studio, create a game for it (for example "m-dash demo") and press **🔗 Demo link** on Neon Blackjack once.
2. Set `MDASH_DEMO_APP_KEY` to that game's `pk_…` on the Render service and redeploy.

Visitors play as guests of that game. Its rooms, players, and boards are ordinary game data, so keep it separate from games you care about.

The demo game keeps itself set up: the first demo player on each server installs any function the Blackjack starter uses that the game doesn't have yet (today `awardXp`, so every settled hand pops "+10 XP"). A function you deployed under the same name always wins, and nothing needs pressing again after a deploy that adds starter functions.

## 5. Verify a deploy

```bash
curl -fsS https://m-dash.dev/healthz            # ok
curl -fsS https://m-dash.dev/readyz             # {"status":"ready",...}
curl -fsS https://m-dash.dev/.well-known/m-dash.json
curl -fsS -H "Authorization: Bearer $MDASH_METRICS_TOKEN" https://m-dash.dev/metrics | head
```

Then in a browser:

1. `https://m-dash.dev/studio`: sign in with an m-stash builder account and create a game.
2. **Starter Games → 🚀 Host** on Tic-Tac-Toe. It opens `https://<id>.play.m-dash.dev/` with a valid certificate.
3. **Play as guest**, create a room, and open the invite link in a second browser. Moves show up live on both.
4. Tap your profile chip, pick a new avatar and name, and save. The other browser shows the change live, which exercises profiles, propagation, and the change streams.
5. Open `https://m-dash.dev/demo`, press **＋ Private room** on Player 1, and deal a hand. In Player 2's pane, run `room.act("hit")` from devtools while it isn't Player 2's turn: MongoDB rejects it with "Wait for your turn". Then remove Player 1's pane with the browser's devtools on Player 1's turn: about 30 seconds later its turn clock runs out, Player 2's page stands for it, and the hand finishes.
6. Optional: **✨ Vibe Code** a small game (needs `GEMINI_API_KEY`).

Startup log lines worth knowing:

| Log | Meaning |
| --- | --- |
| `m-dash listening` | Booted; indexes and change streams are set up |
| `MDASH_SITES_URL must be a wildcard …; hosting is off` | Pattern is missing `*.`, has a path, or isn't http(s) |
| `MDASH_PUBLIC_URL is inside the MDASH_SITES_URL zone; hosting is off` | E.g. `https://*.m-dash.dev`; use `*.play.m-dash.dev` |
| `Failed to open change stream (will retry)` | Mongo unreachable or not a replica set; `/readyz` returns 503 until it recovers |
| `fatal: … collMod …` / `not authorized` | Atlas user lacks `dbAdmin` |

## Troubleshooting

| Symptom | Likely cause | Fix |
| --- | --- | --- |
| Deploy fails: no open port detected | `PORT` doesn't match `MDASH_PORT` | Set `PORT=8090` (or set both to `10000`) |
| `m-dash.dev` works, game links show a certificate error | Wildcard not verified yet | Check the `_acme-challenge.play` and `_cf-custom-hostname.play` CNAMEs, flush public DNS caches, press Verify |
| Game link returns 404 | Site expired (5 days after its last deploy) or deleted, or the URL isn't a 12-character id | Redeploy from Studio → Hosting (same name keeps the URL) |
| Studio says "Game hosting is off" | `MDASH_PUBLIC_URL` or `MDASH_SITES_URL` unset or rejected | See the startup log table above |
| Hosted game: player login fails with an origin/CORS error | The site's origin isn't in the game's m-stash allowed origins | Redeploy from Studio (re-adds it) or add it under **Origins & Access** |
| Upload rejected with `422 unsafe_html` | The HTML tripped a security rule (remote URLs, `fetch`, `eval`, obfuscated access, navigation, …) | The response lists each finding; use the embed's APIs instead |
| `/readyz` 503 `changestream_down` | Mongo connection lost or resume token aged out | Self-heals; clients get a `resync` and refetch. Check Atlas status if it persists |
| Players briefly disconnect on deploy | Expected: each deploy replaces the instance | The embed reconnects and resubscribes automatically; room state lives in MongoDB |

## Sizing and scaling

- **One instance** (0.5 CPU, 512 MB) comfortably serves hobby traffic. Game rules run inside MongoDB, so they cost m-dash almost nothing; WASM referees run on a bounded blocking pool sized to the CPU count, and server functions on one twice that size (each call holds a thread for at most `MDASH_FN_TIMEOUT`). Set `MDASH_WASM_CONCURRENCY=2` if the container sees more cores than its quota.
- **More instances** need no extra infrastructure: every node is stateless and MongoDB is the backplane. Raise the instance count in Render; no sticky sessions required. Rooms, chat, and presence work across nodes.
- **Room affinity** (routing a room's players to the same node, e.g. by room code at a proxy) halves the change events each node reads in the [load test](./README.md#multi-node-load-test). It is an optimization, never a requirement for correctness.
- **When one replica set's writes are the limit**, shard `rooms`, `presence`, and `scores` on `_id`. The ids are already channel-addressed (`{appId}:r:{code}`, …), so no code changes are needed.

## Updating

Push to `main`. CI must pass, then Render rebuilds and swaps the instance. Hosted sites, rooms, and leaderboards live in MongoDB and survive deploys. Rooms in progress continue; sockets reconnect.

Rotating secrets: change the value in Render; it applies on the next deploy, which Render triggers on save. Rotating `MDASH_METRICS_TOKEN` also means updating whatever scrapes `/metrics`.
