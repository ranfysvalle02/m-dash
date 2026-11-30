# The Secret We Never Keep

### How m-dash turned a "missing" backend credential into its best security feature

*~6 min read*

---

There's a moment in every backend's life when someone leans over and asks the question that feels like a trap:

> "Wait — don't we need the secret key for this?"

It came up while wiring **m-dash**, the real-time and ranked game backend that lives next to **m-stash**, the identity-and-storage service. m-dash runs the stateful machinery that doesn't belong in an ownership layer: leaderboards, rooms, matchmaking, chat, presence, live fan-out, WebRTC signaling. m-stash owns *who you are*. m-dash owns *what you're doing right now*.

The question was fair. Every backend you've ever built wanted a god-key — a long-lived `sk_…`, a shared `JWT_SECRET`, a database password — some privileged token in an environment variable that unlocks everything. It's the default shape of server-to-server trust. So when you find that m-dash holds none of them, the instinct is alarm. Something must be missing.

Nothing is missing. That absence is the design. Here's why the secret we never keep is the most secure one we have.

## The shape of the "gap"

Here is everything m-dash needs to talk to m-stash:

```env
MSTASH_API_URL=https://m-stash.com
```

No secret key. No shared signing secret. No service account. Grep the entire configuration for a credential that could impersonate a user or reach into another service, and you come up empty.

Contrast that with m-stash's own secret key. The `sk_…` is real and powerful — a trusted backend can use it to write app-wide records without a user's password. But it is deliberately narrow: **mutation-only**, validated **only inside m-stash** on its own `/v1/shared/resources` routes, and — crucially — *there is no endpoint for a third party to verify someone else's `sk_`*. m-stash's `GET /v1/auth/verify` accepts exactly one thing: a short-lived user token.

That leaves two ways for m-dash to trust a caller:

1. **Hold a secret of its own** — embed the app's `sk_`, or copy m-stash's signing key, and judge tokens locally.
2. **Hold nothing** — and ask m-stash, live, on every request: *is this caller who they claim to be, and what may they do?*

Option 1 feels complete. It also plants a second source of truth, a long-lived secret with a blast radius, and a rotation chore spanning two services. m-dash chose option 2. The "gap" is that choice, made visible.

## Borrow trust, never store it

Think of it less like a password and more like a **capability you forward**.

A good bouncer doesn't keep a filing cabinet of everyone's ID. He reads the one in front of him and trusts the issuing authority that stamped it. Storing copies wouldn't make him *more* secure — it would just make the filing cabinet the thing worth stealing.

m-dash is that bouncer. When a request arrives, it already carries the only two things that matter: the app's publishable key (`pk_…`, safe in a browser) and the player's bearer token. m-dash doesn't interpret them. It forwards them, unchanged, to the one service allowed to render a verdict:

```
Browser / Game ──pk_ + token──▶  m-dash  ──pk_ + token──▶  m-stash /v1/auth/verify
                                    ▲                              │
                                    └──────  verified claims  ─────┘
                                 { uid, appId, role, expiresAt }
```

m-dash never decides who you are. It *asks*, then scopes everything — every leaderboard row, every room membership, every message — to the `uid` and `appId` that came back **verified**, never to anything the client typed. Identity isn't minted here; it's borrowed, for one request, from the service that owns it.

## Why it holds up

A principle is only as good as its mechanics. Three make this one production-grade.

**The verdict is live, so revocation is real.** Because m-dash re-verifies instead of decoding a token it could have been handed a forged copy of, m-stash stays the single source of truth. A disabled app, a changed role, an expired session — m-dash sees it on the next check. To keep that cheap, verifications are cached with tight, expiry-bounded TTLs (60s for players, 10s for privileged roles), so the hot path is fast but a privileged change still lands in seconds.

**It fails closed — and says *why*.** Anything short of a `200` with `active: true` is a rejection. Pointed at a live deployment, a bad token gets the only correct answer:

```
POST /v1/boards/weekly/scores    Authorization: Bearer garbage
→ 401
```

There is no local fallback that could ever decide "the signature looks fine" — because there is no signing secret here to be fooled with. Crucially, m-dash separates the two ways trust can fail: an **invalid or expired token is a `401`**, while an **unreachable or timed-out m-stash is a `502`** (`auth_upstream_error`). That distinction matters operationally — a transient upstream blip must not masquerade as a `401`, or clients would discard perfectly good tokens and log players out mid-match over a hiccup. "Fail closed" isn't a policy we remembered to write; it's the only behavior the architecture *can* have.

**Multi-tenancy comes for free.** One m-dash process serves many apps. A stored per-app secret would mean a secret store, a rotation pipeline, and a nasty day the first time they drift. By forwarding each request's own `pk_` + token, m-dash is tenant-correct by construction: the `appId` it scopes to is the one m-stash just verified, every single time.

## The tax we chose to pay

Every architectural choice has a tax, and pretending otherwise is how you lose the room. Ours is explicit: **we traded availability independence for a zero-secret blast radius.**

Because trust is borrowed live, m-dash's write path is coupled to m-stash's availability. If m-stash is slow, cold-starting, or down, an *uncached* request fails closed rather than guessing. That is a real cost, and we pay it deliberately — a brief 401 is a better failure than a leaky local shortcut that quietly accepts a stale or forged identity.

We also bound the cost rather than ignore it. The short-TTL cache absorbs upstream blips for already-seen tokens, so a 10-second m-stash hiccup is invisible to active players. Verification calls carry a 3-second timeout so a cold upstream can't wedge a connection. And `/readyz` reports the coupling honestly — it is green only when MongoDB answers, the change stream is live, **and** m-stash is reachable — so the dependency shows up on a dashboard instead of in an incident.

If a deployment ever needs to sever that coupling, the escape hatch preserves the model instead of breaking it: m-stash can publish signing keys (EdDSA + a JWKS endpoint), letting m-dash verify member tokens locally with zero round-trip and keeping `/v1/auth/verify` only for privileged revocation. That buys back availability **without buying a secret** — the public half of a keypair is not a credential. The trade-off is a dial, not a dogma.

## Authority is not a secret

The sharpest test of the "gap" is the backend that *must* write — anti-cheat leaderboards, authoritative match awards. Surely *that* needs a key?

It needs **authority**, which is not the same thing as a secret.

m-dash's server-written boards (`writer: "server"`) accept writes only from a privileged m-stash identity — `admin`, `service`, `builder`, or `operator` — established the exact same way everyone else's is: an ordinary m-stash login, verified live, scoped to the verified `appId`, with an explicit `userId` on the write. The scoring worker signs in as the app admin, gets a normal bearer token, and presents it. m-dash sees `role: "admin"`, confirms it upstream, allows the write — and rejects the identical call from a regular player with a `403`. One rail, one thing to monitor, one thing to revoke. The privileged write and the humblest read travel the same path, so there is exactly one trust boundary to reason about.

So where does the worker's authority come from, if not from m-dash? From *its own* credential — a scoped m-stash login held by the worker alone, isolated from the game server and never shipped to a browser. That's the point, not a loophole: the secret lives with the single component that actually needs it, instead of being hoisted into m-dash as an ambient, cross-service god-key. m-dash still stores nothing; the worker authenticates as itself and receives a token m-dash can verify like any other. Least privilege isn't "no credentials anywhere" — it's "each credential exactly where it belongs, and nowhere else."

## The blast radius, measured precisely

Be precise about what an attacker gains from a full compromise of m-dash's environment, because the honest version is more convincing than the slogan.

They would get m-dash's **own** MongoDB connection string — and with it, read/write access to m-dash's operational data: leaderboards, room state, chat history. That is a genuine incident; we don't wave it away. Encrypt at rest, scope the database user, rotate it.

What they would **not** get is anything that crosses a boundary. No user can be forged. The admin cannot be impersonated. No token can be signed. No other tenant can be reached. No write can be pushed back into m-stash. The **identity and cross-service blast radius is zero**, because the credential that would grant it was never on the machine to take. A stored `sk_` or shared `JWT_SECRET` inverts that math: one leak, two services, and a cross-service rotation under fire.

## The proof, end to end

Principles are cheap, so here is the whole loop against the live m-stash deployment and a real MongoDB cluster, driven by a freshly minted player token:

```
POST /v1/boards/weekly/scores        (player's real m-stash token)
→ 200
{
  "entry": {
    "appId":    "6b0d66ff...",   ← from verified claims, not the client
    "userId":   "6b0d690e...",   ← from verified claims, not the client
    "username": "mdashe2e...",   ← resolved from the player's m-stash namespace
    "score": 1840.0
  },
  "rank": 1, "improved": true
}
```

The player never sent a `userId` — it's ignored on client-written boards and taken only from the verified token. The `appId` that tenants the row is the one m-stash signed. And the only credential m-dash used to make all of that safe was the one the caller already carried.

## What we shipped

The thing most worth bragging about in m-dash is what *isn't* in it. No stored key, because it borrows authority per request, verifies live, scopes to verified claims, and fails closed. We named the tax — availability coupling — and bounded it with caching, timeouts, honest readiness, and a keypair escape hatch.

The most secure secret is the one you never hold. So the next time someone leans over and asks, "don't we need the secret key?" — the strongest answer a backend can give is a calm, verifiable *no.*

---

### Appendix: the verification cache and its failure modes

The live-trust model lives or dies on the hot path. The mechanics:

- **Two caches, both bounded by token expiry.** Player verifications are cached ~60s, privileged ones ~10s, and never past the token's own `expiresAt`. A shorter privileged TTL means an admin's revoked authority propagates in seconds, not minutes.
- **Deterministic cache keys.** The key is a SHA-256 of `pk + "\0" + token`; the raw token is never logged or stored in the clear.
- **Timeouts that fail closed — with the right status.** Verification and namespace lookups carry a 3-second timeout; readiness probes m-stash with a 2-second timeout. A rejected or expired token returns `401`; an unreachable, timed-out, or malformed upstream returns `502` (`auth_upstream_error`) — never a silent allow, and never a `401` that would wrongly push a client to discard a valid token during a transient blip.
- **Readiness surfaces the coupling.** `/readyz` is green only when MongoDB, the change stream, and m-stash are all healthy — so a dependency problem is observable before it is an outage.
- **Cold starts are a known edge.** Serverless m-stash can take seconds to wake; the cache and timeouts contain the blast, and uncached calls during a cold start fail closed by design.

### Further reading

- **Saltzer & Schroeder, *The Protection of Information in Computer Systems*** — the origin of *fail-safe defaults*, *least privilege*, and *economy of mechanism*, the three principles this design leans on: <https://www.cs.virginia.edu/~evans/cs551/saltzer/>
- **The confused deputy problem** — why forwarding a caller's own capability beats holding an ambient one: <https://en.wikipedia.org/wiki/Confused_deputy_problem>
- **OWASP Secrets Management Cheat Sheet** — the costs of the long-lived secret we chose not to keep: <https://cheatsheetseries.owasp.org/cheatsheets/Secrets_Management_Cheat_Sheet.html>
- **m-stash integration reference** (`/v1/auth/verify`, publishable vs. secret keys): <https://m-stash.com/llms.txt>
