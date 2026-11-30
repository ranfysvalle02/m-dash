# m-dash & Games: Who Creates, Who Plays, and Where m-dash Fits

A mental-model guide to how **games**, **creators**, and **players** map onto the
m-stash + m-dash stack — what exists today, and where it's headed.

---

## TL;DR

m-dash **owns neither games nor user accounts.** It borrows both from m-stash and
supplies only the *live gameplay runtime* on top.

| Concept | Lives in | Identified by | m-dash's view of it |
| --- | --- | --- | --- |
| **A game** | m-stash **app** | `appId` / publishable key `pk_…` | the tenant key on every row |
| **A game creator / developer** | m-stash **builder / app owner** (+ the app **admin** user) | builder account + admin `uid` | an identity with `role: "admin"` |
| **A player** | m-stash **app member** | `uid` (scoped to one `appId`) | the owner of a score / room seat |
| **Live gameplay state** | **m-dash** | keyed by `(appId, uid)` | *this is the only thing m-dash owns* |

A "game" to m-dash is just an `appId`. A "player" is just a `uid`. Both arrive
**already verified** on every request. m-dash never creates either one.

---

## The three tiers

```text
┌─────────────────────────────────────────────────────────────┐
│ 1. PLATFORM OPERATOR  (holds PLATFORM_TOKEN)                 │
│    Runs the m-stash + m-dash deployment. Provisions apps.    │
└───────────────┬─────────────────────────────────────────────┘
                │ POST /v1/apps   (or self-serve builder signup)
                ▼
┌─────────────────────────────────────────────────────────────┐
│ 2. GAME CREATORS  (builders / app owners)                   │
│    Own one or more apps = games. Each app gets:              │
│      • a publishable key  pk_…   (safe in the browser)      │
│      • a one-time secret  sk_…   (server-only)              │
│      • an admin user      role: "admin"                     │
└───────────────┬─────────────────────────────────────────────┘
                │ players sign up INTO a specific app with its pk_
                ▼
┌─────────────────────────────────────────────────────────────┐
│ 3. PLAYERS  (app members, scoped to one appId)             │
│    POST /v1/auth/signup  (X-M-Stash-App: pk_…)             │
│    Get a uid + personal namespace + a 7-day bearer token.   │
└─────────────────────────────────────────────────────────────┘
                │ player's pk_ + token on every request
                ▼
        ┌───────────────────────────────┐
        │  m-dash  (the live layer)     │
        │  verifies the token live,     │
        │  scopes state to (appId, uid) │
        └───────────────────────────────┘
```

**m-dash reacts; it never provisions.** It sits strictly downstream of tier 2 and
tier 3. By the time a request reaches m-dash, the game (app) already exists and the
player is already authenticated.

---

## m-dash owns neither games nor users

This is the part that surprises people, so it's worth stating plainly.

- **Game creation is an m-stash operation.** Creating a game means creating an
  *app* — either the platform operator calling `POST /v1/apps` with the
  `PLATFORM_TOKEN`, or a builder provisioning/claiming one through
  `/v1/builder/...`. That call returns the `pk_`, a one-time `sk_`, and an admin
  user. m-dash has no equivalent endpoint; it has no app registry at all.
- **Player accounts are m-stash members.** A player signs up with
  `POST /v1/auth/signup` while naming the game via `X-M-Stash-App: pk_…`. m-stash
  stores the user with that game's `appId` and `role: "user"`, and hands back a
  bearer token. m-dash has no user store and no signup route.
- **m-dash's only job starts after both exist.** Given a verified
  `(appId, uid, role)`, m-dash provides leaderboards, rooms, matchmaking, chat,
  presence, and real-time fan-out — all tenant-scoped to that `appId` and
  player-scoped to that `uid`.

If you grep m-dash's routes you'll find boards, rooms, chat, presence, live/SSE,
and WebSocket — and nothing that mints an app or an account.

---

## Can one person be a creator *and* a player?

Yes — but as **different identities in different scopes**, not one universal account.

- A **builder** account lives on the *control plane* (it isn't tied to any single
  game) and exists to create and own games.
- A **player** account lives *inside* a single game (it carries that game's
  `appId`) and exists to play it.
- The one account that is genuinely both is the app **admin**: it's a member-tier
  identity (`role: "admin"`) that both *owns* a game and can *act inside* it — play
  it, and perform trusted server-side writes (anti-cheat leaderboards,
  authoritative awards) that m-dash accepts because the role is privileged.

So a single human can absolutely create a game and also play it. They just do so
through the identity appropriate to each action: build with the builder/admin
identity, play with a player identity.

### Players are scoped per game

This is the most important caveat for designing a multi-game platform:

> A player of **Game A** is **not** automatically a player of **Game B**.

Each app is its own tenant. The same email can register separately under two
different `pk_` keys and will become **two distinct user records with two distinct
`uid`s**. There is no global, cross-game player identity by default. If a creator
wants "one login across all my games," they federate it themselves (e.g. shared
OAuth, or a single app that hosts multiple game modes). m-dash simply honors
whatever `appId`/`uid` m-stash verified — it never assumes players are shared.

---

## Where m-dash's data actually lives

Every document m-dash writes carries the game and (where relevant) the player:

- **Leaderboards** — `scores` keyed by `(appId, board, period, userId)`.
- **Rooms** — `(appId, code)`, with members carrying `userId`.
- **Chat** — `(appId, channel)`, messages carrying `senderId`.
- **Presence** — `(appId, userId)`.
- **Real-time channels** — subscriptions keyed by `(appId, channel)`, authorized
  against the verified `uid`.

Because `appId` is on everything and every query starts with it, one m-dash
deployment serves **all** games on its m-stash cleanly — no game can see another's
leaderboards, rooms, or chat.

---

## Today vs. the vibecoding future

**Today**, creating a game is a deliberate act: a creator provisions an m-stash app,
grabs the `pk_`, drops in the `mdash.js` SDK, and ships. m-dash is the powerful
runtime they build *against* — it doesn't yet offer a "make me a game" button.

**The vision** (see the roadmap appendix in *The Live Layer*) is to close that loop
so **anyone can vibecode a game**. That doesn't change where m-dash plays; it adds
an *orchestration layer* above it. A vibecoding front door would, from a single
prompt like *"a 2-player speed-chess ladder with global chat and weekly resets"*:

1. **Create the game** — provision an m-stash app (the creator becomes a builder/
   admin, gets a `pk_`).
2. **Provision the live layer** — declare the m-dash boards, room modes, channels,
   and limits that game needs.
3. **Hand back a running game** — a ready `mdash.js` snippet, a live preview, and a
   `pk_` that the creator's players sign up against.

In that world the tiers are unchanged — operator, creators, players — but the
*creator* experience collapses from "wire up two services" to "describe the game."
m-dash's role stays exactly what it is now: the live, ranked, multiplayer runtime,
keyed by `(appId, uid)`, that everything above it provisions and plays on.

---

## Exactly where m-dash plays — in one sentence

m-dash is the **multi-tenant live-gameplay runtime**: it does not create games
(that's an m-stash app) and it does not create players (those are m-stash members),
but once a verified player touches a verified game, m-dash owns everything that
happens *between* players in real time — scores, rooms, matches, chat, and presence.
