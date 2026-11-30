# The Secret We Never Keep

### How m-dash turned a "missing" backend credential into its best security feature

*~7 min read*

---

There's a moment in every backend's life when someone leans over and asks the question that feels like a trap:

> "Wait — don't we need the secret key for this?"

It came up while wiring **m-dash**, the real-time and ranked game backend that sits next to **m-stash** (the identity-and-storage service). m-dash runs leaderboards, rooms, matchmaking, chat, presence, WebRTC signaling — all the stateful, high-frequency machinery that doesn't belong inside an ownership layer. m-stash owns *who you are*. m-dash owns *what you're doing right now*.

And the question was fair. Every backend you've ever built wanted a god-key: a long-lived `sk_…`, a `JWT_SECRET`, a database password — some privileged token stuffed into an environment variable that unlocks everything. It's the default shape of server-to-server trust. So when you discover that m-dash holds *none* of them, the instinct is alarm. Something must be missing.

Nothing is missing. That absence is the whole design. Let me show you why the secret we never keep is the most secure one we have.

---

## The shape of the "gap"

Here's what m-dash stores to talk to m-stash:

```env
MSTASH_API_URL=https://m-stash.com
```

That's it. No secret key. No shared signing secret. No service account. No copy of m-stash's `JWT_SECRET`. If you grepped m-dash's entire configuration for a credential that could impersonate a user or mutate another service, you'd come up empty.

Now compare that to how m-stash's own secret key works. The `sk_…` key is real, and it's powerful — a trusted backend can use it to write app-wide shared records without ever touching a user's password. But it is deliberately narrow: it is **mutation-only**, it is validated **only inside m-stash** on its own `/v1/shared/resources` routes, and critically — *there is no endpoint for a third party to verify someone else's `sk_`.* m-stash's `GET /v1/auth/verify` accepts one thing: a short-lived user JWT.

So m-dash has two theoretical options for trusting a caller:

1. **Hold a secret of its own** — embed the app's `sk_`, or share m-stash's signing key, and check tokens locally.
2. **Hold nothing** — and ask m-stash, live, on every request: *"Is this caller who they claim to be, and what may they do?"*

Option 1 is the one that feels complete. It's also the one that quietly plants a second source of truth, a long-lived secret with a blast radius, and a rotation headache that spans two services. m-dash chose option 2. The "gap" is that choice, made visible.

---

## The reframe: trust you borrow, never trust you store

Think of it less like a password and more like a **capability you forward**.

When a browser calls m-dash, it already carries the only two things that matter: the app's publishable key (`pk_…`, safe in frontend code) and the player's bearer token. m-dash doesn't try to *interpret* those. It forwards them, unchanged, to the one service allowed to render a verdict:

```
Browser / Game ──pk_ + JWT──▶  m-dash  ──pk_ + JWT──▶  m-stash /v1/auth/verify
                                  ▲                              │
                                  └────── verified claims ───────┘
                               { uid, appId, role, expiresAt }
```

m-dash never decides who you are. It *asks*, and then scopes everything — every leaderboard row, every room membership, every chat message — to the `uid` and `appId` that came back **verified**, never to anything the client typed. The identity isn't minted here; it's borrowed, for exactly one request, from the service that owns it.

This is the difference between a lock that stores a copy of every key (and becomes the thing attackers want), and a lock that phones the key's issuer and asks "is this one still good?" The first is convenient until the day it isn't. The second has nothing worth stealing.

---

## Why it actually works

A good principle is only as good as its mechanics. Here's why this one holds up in production, not just on a whiteboard.

**The verdict is live, so revocation is real.** Because m-dash re-verifies against m-stash instead of trusting a locally-decodable token, m-stash stays the single source of truth. A disabled app, a changed role, an expired session — m-dash sees it on the next miss. To keep that cheap, verification is cached with a tight, expiry-bounded TTL (60s for players, 10s for privileged roles), so the hot path is fast but a privileged change still propagates in seconds. Fast *and* fresh, with no secret in the middle.

**It fails closed.** Anything short of a `200` with `active: true` is a rejection. We ran a bogus token straight at a live deployment:

```
POST /v1/boards/weekly/scores   Authorization: Bearer garbage
→ 401
```

No token, no identity, no write. There is no local fallback that could ever say "well, the signature looks fine" — because m-dash holds no signing secret to be fooled with.

**The blast radius is a rounding error.** Leak m-dash's entire environment and an attacker gets… a MongoDB connection string and a public URL. They cannot forge a user, cannot impersonate the admin, cannot sign a token, cannot write to another tenant. The credential that would let them do those things was never there to take. Compare that to a world where m-dash cached `sk_` or shared `JWT_SECRET`: one leak, two services compromised, and a cross-service rotation to coordinate under pressure.

**Multi-tenancy comes for free.** One m-dash process serves many apps. A stored per-app secret would mean a secret store, a rotation pipeline, and a nasty failure mode the first time they drift. By forwarding each request's own `pk_` + token, m-dash is tenant-correct by construction: the `appId` it scopes to is the one m-stash just verified, every time.

---

## But what about the backend that *does* need to write?

This is where the "gap" usually gets its sharpest test. Anti-cheat leaderboards and authoritative match awards need a *server* to write scores — a trusted process, not a player. Surely *that* needs a secret?

It needs **authority**, which is not the same thing as a secret.

m-dash's server-written boards (`writer: "server"`) accept writes only from a **privileged m-stash identity** — `admin`, `service`, `builder`, or `operator` — and that identity is established the exact same way everyone else's is: a normal m-stash login, verified live, scoped to the verified `appId`, with an explicit `userId` on the write. The game's scoring worker signs into m-stash as the app admin, gets an ordinary bearer token, and presents it. m-dash sees `role: "admin"`, confirms it against m-stash, and allows the write — then rejects the identical call from a regular player with a `403`.

No new credential system. No second verification path. No secret embedded in the worker that couldn't already be rotated by… logging in again. The privileged write rides the same rails as the humblest leaderboard read, which means there's exactly one thing to reason about, one thing to monitor, and one thing to revoke.

And if a deployment ever *wants* the ergonomics of a dedicated `sk_` for this, the door is open without reopening the model: m-stash could add a `verify-secret` endpoint, m-dash would route `sk_` to it just like a JWT, and the `"service"` role it already honors would light up — **still without m-dash ever storing the secret.** The architecture bends to the feature; the feature never bends the architecture.

---

## The proof, end to end

Principles are cheap. Here's the whole loop, run against the live m-stash deployment and a real MongoDB cluster, with a freshly-minted player token:

```
POST /v1/boards/weekly/scores        (player's real m-stash token)
→ 200
{
  "entry": {
    "appId":  "6b0d66ff17556b0315d83b43",   ← from verified claims, not the client
    "userId": "6b0d690e17556b0315d83b5d",   ← from verified claims, not the client
    "username": "mdashe2e...",               ← resolved from the player's m-stash namespace
    "score": 1840.0
  },
  "rank": 1,
  "improved": true
}
```

The player never sent a `userId`. They couldn't have — it's ignored on client-written boards and taken only from the verified token. The `appId` that tenants the row is the one m-stash signed. The display name was resolved from the player's own namespace using the player's own token. And the only credential m-dash used to make all of that safe was the one the caller already carried.

Readiness tells the same story from the operations side: `/readyz` is green only when MongoDB answers, the change stream is live, **and** m-stash is reachable — because m-dash's correctness is, by design, inseparable from the service that owns identity.

---

## The principle worth keeping

We shipped m-dash wired to a real m-stash app, serving leaderboards, rooms, chat, presence, and live fan-out — and the thing most worth bragging about is what *isn't* in it.

The most secure secret is the one you never hold. m-dash doesn't store a key because it doesn't need one: it borrows authority per request from the service that owns it, verifies live, scopes to verified claims, and fails closed. What looked like a missing credential turned out to be the feature — the deliberate, load-bearing absence that keeps the blast radius tiny, the trust boundary honest, and the whole system easy to reason about.

So the next time someone leans over and asks, "don't we need the secret key?" — the best possible answer a backend can give is a calm, verifiable *no.*
