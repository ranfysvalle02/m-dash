# The Secret We Never Keep: Zero-Credential Multiplayer and the One-Tag Studio

*8 min read*

Every time two backend services meet, somebody reaches for a god-key.

A shared `JWT_SECRET` gets copied into a second deployment's environment variables. A long-lived `sk_…` service key lands in a config map "just so the game server can verify users." Within a month, two codebases share one cryptographic blast radius, key rotation requires a coordinated maintenance window, and a single leaked `.env` compromises both player identity and live infrastructure at once.

When we built **m-dash**—the Rust real-time runtime and Creator Studio layered beside **m-stash**—the obvious question came up immediately: *don't we need a private m-stash token on the backend?*

The answer is no. Grep `m-dash`'s entire configuration for an `m-stash` signing key, secret key, or platform token and you find a public URL:

```env
MSTASH_API_URL=https://m-stash.com
```

(Plus, optionally, `MSTASH_PUBLIC_URL` when browsers reach m-stash at a different address than the server does. It is also just a URL.)

Turning that apparent "missing credential" into the spine of both our security posture and our one-tag developer experience is the cleanest architectural decision in the project.

## Borrow Authority, Never Store It

Security boundaries rot when downstream services hoard ambient authority they only needed to inspect.

`m-stash` already issues two kinds of keys per application: a **publishable key** (`pk_…`, safe in browser HTML) that names the tenant, and a **secret key** (`sk_…`, hashed with bcrypt at rest and shown once) scoped strictly to server-side shared-resource mutations inside `m-stash` itself. Crucially, `m-stash` exposes no endpoint for a third party to validate someone else's `sk_`, and never exports its `JWT_SECRET`.

That constraint forces a binary choice for `m-dash`:

1. **Invent a shared secret**—couple the two deployments with a cross-service token or duplicated signing key.
2. **Hold nothing**—forward the caller's own `(pk_, bearer)` pair to `GET /v1/auth/verify` and bind every operation strictly to the verified verdict.

`m-dash` chooses option two without exception. Think of a disciplined bouncer: storing photocopies of every patron's passport behind the door does not make the venue safer; it turns the podium into the highest-value target on the block.

```text
Game Client ──(pk_ + Bearer JWT)──▶ m-dash ──(pk_ + Bearer JWT)──▶ m-stash /v1/auth/verify
                                      ▲                                    │
                                      └─────── { uid, appId, role } ───────┘
```

When a player submits a score, joins a duel room, or opens a WebSocket, `m-dash` never trusts a client-supplied `userId` or tenant name. It hashes `(pk_ + "\0" + token)` with SHA-256, checks an expiry-bounded in-memory cache (`60s` max for regular players, `10s` max for privileged roles, never outliving `claims.expiresAt`), and on a miss asks `m-stash` live with a 3-second timeout. Every MongoDB document `m-dash` writes is stamped with the verified `claims.appId` and `claims.uid`.

**What about anti-cheat server writes?** Authoritative match workers don't need a backdoor inside `m-dash` either. Each game in `m-stash` supports a scoped **Owner Login** (`role: "admin"`). A dedicated scoring worker signs into `m-stash` with its own isolated admin credential, receives a standard bearer token, and calls `POST /v1/boards/{board}/scores` on a `writer: "server"` board. `m-dash` verifies that token down the exact same `/v1/auth/verify` rail, sees `role == "admin"` for that `appId`, and authorizes the write—while rejecting any regular player with `403 Forbidden`. The credential stays solely on the worker that owns the game rules; `m-dash` remains secret-free.

## Measuring Blast Radius and Owning the Tax

Engineers righteously distrust "zero-trust" slogans that hide the bill, so let's measure both sides honestly.

**First, the exact blast radius.** If an attacker compromised an `m-dash` host environment, they would obtain `m-dash`'s own MongoDB URI, which exposes everything in the `m_dash` database: rooms, chat logs, leaderboards, presence, player profile cards, referee modules, hosted game files, and recent vibe-coding prompts. They would also get whatever operational keys that host holds, such as a `GEMINI_API_KEY` or a metrics token. That is a real operational incident requiring network allowlists, least-privilege DB credentials, and key rotation. What they would **not** obtain is any ability to mint or forge tokens, impersonate an admin, read player emails or private `m-stash` saves, or pivot laterally into `m-stash`. Cross-service and identity blast radius is **zero** because the credential that would grant it does not exist on the machine.

**Second, the tax we pay for it: availability coupling.** Borrowing trust live means an uncached authentication check depends on `m-stash` answering within three seconds. **We explicitly traded availability independence for a zero-secret blast radius.**

To keep that tax small and predictable in production, `m-dash` enforces three operational guardrails:

- **Strict `401` vs. `502` separation:** If `m-stash` rejects an expired or tampered token, `m-dash` returns `401 Unauthorized`. If `m-stash` times out, drops TCP, or returns a `5xx` server error, `m-dash` returns `502 Bad Gateway` (`auth_upstream_error`). Conflating the two is a classic production bug—returning `401` during a 5-second upstream deploy tricks frontend clients into wiping valid sessions and logging active players out mid-game.
- **Hot-path absorption:** Active players hit the SHA-256 verification cache, riding through brief upstream blips untouched.
- **Honest readiness:** `GET /readyz` probes MongoDB, both change-stream feeds, *and* `m-stash` `/healthz`, surfacing upstream degradation immediately to orchestrators. And if scale ever demands zero-round-trip verification for member tokens, `m-stash` can publish an asymmetric Ed25519 public key via `/.well-known/jwks.json`—buying back local verification without ever sharing a private secret.

## Creator Studio: Multi-Game Control Without a Master Key

Once player trust worked cleanly, a second UX friction point stood out: *how should a creator log in, manage five different games, and get an isolated `pk_` for each one without stitching two dashboards and two client setups together?*

It is tempting to solve that by giving `m-dash` a `PLATFORM_TOKEN` and building a parallel user/app database. That would violate every boundary that kept the runtime clean.

Instead, `m-stash` already separates **control-plane builders** (`role: "builder"`, `appId: nil`) from **data-plane players** (scoped to a single game's `pk_`). **m-dash Studio** (`/studio`), embedded directly inside the `m-dash` binary, acts as a stateless same-origin control-plane bridge:

1. A creator signs into Studio—or creates a free-tier builder account when `BUILDER_SIGNUP=open` is enabled on `m-stash`.
2. Studio relays `/v1/studio/*` calls server-to-server to `{MSTASH_API_URL}/v1/builder/*` using the creator's own bearer token, stripping cookies so browser sessions stay immune to cross-site request forgery and never persisting credentials or one-time `sk_` keys.
3. Clicking **+ New Game** provisions an isolated `m-stash` tenant with its own `pk_…`, configures per-game **Allowed Browser Origins** (`PATCH /v1/builder/apps/{id}`) so `m-stash`'s deployment-wide CORS stays locked down, lets creators deploy and simulate **sandboxed `wasmtime` room referees** per game mode, and surfaces unified telemetry across both layers—registered players and durable records from `m-stash` alongside live rooms, presence leases, WASM hooks, and leaderboard entries from `m-dash`.

Studio also hosts games and writes them. **Hosting** gives any single HTML file a public link for five days, and **vibe coding** turns a description into a game, reviews it, and hosts it. Both put strangers' code in front of players, which is the subject of the next section.

One person can be both a creator and a player without muddying scopes: they manage games with their builder account, configure an optional per-game `admin` owner login for server-authoritative writes, and playtest inside each game's isolated player roster.

## Hosting Code You Didn't Write

The zero-secret rule has a twin: **never let untrusted code share an origin with anything it could abuse.** A hosted game might be a creator's first experiment or the output of a model, and either way the platform has to assume it is hostile.

- **One origin per game.** Every hosted site is served from its own subdomain (`{id}.play.example.com`). Player sessions live in that origin's storage, so one game can never read another game's tokens. The sites zone serves hosted games and nothing else, so no game shares an origin with Studio's builder session.
- **A browser-enforced fence.** Each page gets a strict Content-Security-Policy and sandbox. It may load the embed only from m-dash, connect only to m-dash and m-stash, and use only `data:`/`blob:` images. No `eval`, no remote scripts, no frames, no form posts, no navigating away with data.
- **Explain before enforcing.** Every upload runs a deterministic audit (raw network calls, obfuscated property access like `window['fe'+'tch']`, credential reads) and is refused with reasons. Vibe-coded games additionally pass an AI reviewer that fails closed and treats any text addressed to it as an attack.

Player avatars follow the same philosophy. An avatar is never a URL; it's a code like `"pixels:3f9a1c2b"` that the embed draws locally as an SVG. A URL-based avatar is a tracking pixel waiting to happen, since every render tells a third party who looked at whom. A code-based avatar can't phone home, renders under the strictest CSP, and every player has one from their first request.

## Why One `<script>` Tag Beats Five Framework Wrappers

Developer experience usually fractures at the last mile. Teams ship a core client, then burn months maintaining `@acme/react`, `@acme/vue`, and `@acme/next` wrappers whose lifecycle bugs lag two versions behind the protocol.

Browser globals—done cleanly—solve this at the root. Every game created in Studio hands back a single `<script>` tag:

```html
<script
  src="https://m-dash.example/mdash-embed.js"
  data-app-key="pk_…"
  data-persist="session"
></script>
```

When the browser parses that tag, `/mdash-embed.js` (stamped with the deployment's `m-stash` origin) **synchronously** initializes both framework-neutral globals before the next script executes:

- **`window.mStash`** — player sign-up, login, optional `sessionStorage`/`localStorage` persistence, and private/shared record CRUD.
- **`window.mDash`** — leaderboards, capacity-safe rooms, `quickMatch`, CAS state, refereed actions, chat, presence, player profiles and generated avatars, and live WebSocket/SSE subscriptions.

Crucially, the embed wires their lifecycles together: calling `mStash.logout()` or switching accounts automatically invokes `mDash.disconnect()`, tearing down any authenticated WebSocket so a live room connection can never outlive the token that authorized it.

Because `window.mStash` and `window.mDash` are plain, synchronous JavaScript objects, **they already work natively in React, Vue, and TypeScript with zero wrapper packages**:

- Drop `/mdash.d.ts` into `src/mdash.d.ts` and TypeScript immediately types `window.mStash`, `window.mDash`, and generic room states (`quickMatch<DuelState>(...)`) across `.ts`, `.tsx`, and `.vue` files.
- In React, a ten-line `useEffect` subscribes via `const off = room.on("state", ...)` and cleans up on unmount. In Vue, `<script setup lang="ts">` does the exact same thing with `onMounted` and `onUnmounted`.
- For AI coding assistants (Cursor, GitHub Copilot, Claude Code), Studio generates a downloadable `integration.md` pre-stamped with that game's `pk_`, endpoints, TypeScript setup, and security invariants—turning "wire up auth, saves, matchmaking, and leaderboards" into a single file drop.

Simplicity is not the absence of capability; it is the refusal to duplicate state, secrets, or SDK layers where one clean boundary will do.

---

### Appendix: Verification Cache, Origin Policy, and Token Lifecycle

- **Expiry-clamped SHA-256 cache:** `auth.rs` keys `moka` caches by `hex(sha256(app_pk + "\0" + bearer))`. Even if `MDASH_VERIFY_CACHE_TTL` is `60s`, an entry whose `claims.expiresAt` is 4 seconds away is evicted on read at `now >= expires_at`. Privileged roles (`admin`, `service`, `builder`, `operator`) use a separate `10s` cache (`MDASH_ADMIN_CACHE_TTL`) so password resets or owner credential rotations (`credentialsChangedAt` in `m-stash`) propagate within seconds.
- **Two-tier CORS isolation:** `m-stash` evaluates deployment-wide `ALLOWED_ORIGINS` on un-tenanted routes, while app-scoped player routes (`/v1/auth/*`, `/v1/me/*`) evaluate each app's own `allowedOrigins` list whenever non-empty. Relaying Studio builder traffic server-to-server from `m-dash` while managing per-game `allowedOrigins` via `PATCH` keeps both control-plane and player origins tightly scoped without wildcarding production.

### Further Reading

- **[Saltzer & Schroeder (1975): The Protection of Information in Computer Systems](https://www.cs.virginia.edu/~evans/cs551/saltzer/)** — Foundational treatment of *least privilege*, *economy of mechanism*, and *fail-safe defaults* in capability-forwarding architectures.
- **[Norm Hardy (1988): The Confused Deputy](https://dl.acm.org/doi/10.1145/54289.871709)** — Classic explanation of why ambient service credentials invite cross-tenant privilege escalation compared to forwarding caller capabilities.
- **[OWASP Secrets Management Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Secrets_Management_Cheat_Sheet.html)** — Operational guidance on secret sprawl, blast-radius reduction, and rotation boundaries.
- **[Fetch Standard: CORS Protocol and `credentials: "omit"`](https://fetch.spec.whatwg.org/#http-cors-protocol)** — Specifies browser `Origin` enforcement, preflight caching (`Vary: Origin`), and cookie-free bearer authentication across origins.
- **[TypeScript Handbook: Global `Window` Augmentation in `.d.ts` Files](https://www.typescriptlang.org/docs/handbook/declaration-files/templates/global-modifying-module-d-ts.html)** — Documents how ambient declaration files provide zero-runtime-cost types for script-tag browser globals across React, Vue, and vanilla TypeScript.
