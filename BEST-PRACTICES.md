# Building great games on m-dash

A field guide to the patterns the starters use and the mistakes they avoid. Each section is short; the linked starter shows it working.

## 1. Choose who decides the state

| Your game | `writePolicy` | Why |
| --- | --- | --- |
| Co-op, party, drawing, trivia | `any` | Every player writes with optimistic concurrency; nobody gains by cheating |
| One player runs the show (dealer, quiz master) | `host` | Only the host writes; everyone else reads |
| Competitive: turns, scores, dice, hidden hands | `wasm` | A server-side referee decides every move; see [REFEREE.md](./REFEREE.md) |

When in doubt, ask whether a player would ever want to write a state you didn't intend. If yes, use a referee.

## 2. Rooms that never miss an update

```js
const room = await mDash.rooms.join(code);          // or create / quickMatch
room.on("state", apply);
room.on("room.closed", apply);
await mDash.subscribe(`room:${room.code}`);          // 1. subscribe…
apply(await mDash.rooms.get(room.code));             // 2. …then snapshot

function apply(doc) {
  if (doc.code !== room.code || doc.stateVersion < room.stateVersion) return; // drop stale frames
  Object.assign(room, doc);
  render();
}
```

- **Subscribe, then snapshot.** The other order leaves a gap where a join or move can slip past.
- **Ignore older versions.** `stateVersion` only goes up; joins and leaves resend the current version with new members.
- **Refetch on `resync`.** `mDash.on("resync", () => mDash.rooms.get(code).then(apply))`. The server sends it when it can't guarantee continuity (a long disconnect, a stream reset). Refetching when the tab becomes visible again is cheap insurance.
- **Closed means finished.** Referees close a room when the match is decided, and quick-match never seats anyone in a closed room. Offer "Play again" instead.
- **Leave on purpose.** Call `room.leave()` when the player goes back to the lobby; it migrates the host and frees the seat immediately. Abandoned rooms expire on their own (`MDASH_ROOM_TTL`, 30 minutes idle).

## 3. Shareable rooms

Every starter opens on a lobby with ⚡ **Quick match**, ＋ **Private room**, and **join by code**. Mirror private rooms into the URL so the address bar *is* the invite link:

```js
const url = new URL(location.href);
url.searchParams.set("room", room.code);
history.replaceState(null, "", url);                  // share location.href
// on load, after sign-in:
const invited = new URLSearchParams(location.search).get("room");
if (invited) enterRoom(() => mDash.rooms.join(invited.toUpperCase()));
```

## 4. Writing state (in `any` rooms)

Write on events (a move, a round end), at most a few times a second per player, never every animation frame. Keep state small: it's capped at 32 KB, and every write fans out to every player.

```js
async function update(change) {
  for (let attempt = 0; attempt < 5; attempt++) {
    const next = change(structuredClone(room.state));
    try {
      return apply({ code: room.code, ...(await room.setState(next, { ifVersion: room.stateVersion })) });
    } catch (err) {
      if (err.code !== "version_conflict") throw err;
      apply({ code: room.code, ...err.data });          // the latest state comes back with the 409
    }
  }
}
```

- `change` is a function of the *current* state, so a retry merges your change into whatever the other player just wrote instead of overwriting it.
- Keys can't contain `.` or start with `$`. Values are stored literally, never evaluated.
- For anything faster than a few Hz (cursors, positions), see [section 7](#7-fast-moving-data).

## 5. Hidden information

- `state.private[uid]` reaches only that player: hands, secret picks, roles. In `any` rooms each player can write only their own entry.
- `state.secret` reaches nobody (only the referee, or the host in `host` rooms): the deck, the answer.
- Key by `uid`, never seat index, because seats shift when someone leaves.

The server filters these on every path: HTTP, live updates, and reconnect replay. [Sealed RPS](./starters/sealed-rps.html) shows the pattern end to end.

## Players: names and avatars

Every player has a profile in each game, created the first time they show up:

| Field | Changes? | Use it for |
| --- | --- | --- |
| `userId` | Never | Keys in your state, "is this me?" checks |
| `username` | Never (the m-stash handle) | Mentions, lookups, a stable fallback name |
| `displayName` | Whenever the player likes (1–24 characters) | What you show |
| `avatar` | Whenever the player likes | What you show next to the name |

Room members, leaderboard entries, and presence carry `displayName` and `avatar`, and they update live when a player changes them. Chat messages keep the `senderDisplayName` and `senderAvatar` they were sent with.

```js
function tag(player) {                                  // member, board entry, or profile
  const img = document.createElement("img");
  img.src = mDash.avatars.url(mDash.avatars.of(player), 48);
  img.width = img.height = 24;
  img.alt = "";
  const span = document.createElement("span");
  span.append(img, player.displayName || player.username);   // text, never innerHTML
  return span;
}

// A profile editor: the current avatar plus fresh candidates, and a Shuffle button.
const me = await mDash.profile.me();
const options = [me.avatar, ...Array.from({ length: 7 }, () => mDash.avatars.random())];
await mDash.profile.update({ displayName: "Ace", avatar: options[3] });
```

- **Avatars are codes, not images.** `"orbit:3f9a1c2b"` (style plus seed) is drawn locally as an SVG data URL in four styles: `pixels` (GitHub-style identicons), `rings`, `orbit`, and `bauhaus`. Nothing is fetched, so avatars work under the hosted-game CSP and can never become a tracking pixel. Every player gets a default from their id, and `mDash.avatars.of(player)` always returns something drawable.
- **Never key state by display name.** It changes; use `userId` (or `username`).
- **Insert names as text.** Use `textContent`, `append`, or escape. Names are cleaned on the server (control and invisible characters stripped, staff-like names such as "admin" or "moderator" refused), but your page is the last line of defense.
- **Player directory:** `mDash.profile.get({ usernames: [...] })` or `{ ids: [...] }` returns up to 50 cards, and `mDash.profile.watch(fn)` calls `fn` on every change in the game.
- **Richer profiles:** for stats, badges, or a bio page, store a public record in m-stash (`mStash.me.create("profile", …)`) and read others' with `mStash.public.user(username, "profile", slug)`.

## 6. Sign-in and sessions

- **Guest first.** One button: `mStash.signup({ email: "guest-x@guest.m-dash.dev", password: crypto.randomUUID(), username: "guest-x" })`. Offer `mStash.login` for real accounts.
- **Persistence:** `data-persist="session"` (per tab, the default in starters) or `"local"` (survives restarts). Never read the token from storage yourself.
- **Handle `401` everywhere by signing out.** `mStash.logout()` also disconnects `mDash`'s socket, so a live connection never outlives its session.
- **Allow your origins.** Every origin your game runs on needs to be under Studio → **Origins & Access**, or player logins fail. Hosted sites, ▶ Play, and CodePen are added for you.
- **Never put `sk_…` in a page.** The embed refuses secret keys.

## 7. Fast-moving data

| Data | Tool | Limits |
| --- | --- | --- |
| Who's online, in which room | `mDash.presence.set("in_game", code, meta)` | 45 s lease; renew every 15–30 s. Renewals cost no fan-out |
| Cursors, emotes, "typing…" | `room.broadcast("cursor", { x, y })`; others get it via `room.on("cursor", ({ from, data }) => …)` | 20/s per player; relayed across nodes, never stored |
| 30–60 Hz positions, voice | `room.signal(peer, payload)` to set up a WebRTC DataChannel | m-dash steps out of the hot loop |
| Authoritative checkpoints | `room.setState` / `room.act` | A few per second |

## 8. Leaderboards

```js
await mDash.boards.configure("speedrun", { order: "asc", mode: "best", reset: "weekly", minScore: 1000 }); // owner/admin
const { rank, improved } = await mDash.boards.submit("speedrun", 18234);
await mDash.subscribe("board:speedrun");
mDash.on("board:speedrun:board.score", refreshTop);
```

- `mode`: `best` (keep the max, or the min with `order: "asc"`), `sum` (XP), `latest`. `reset`: `never`, `daily`, `weekly` (ISO weeks), `monthly`; old periods expire on their own.
- Set `minScore`/`maxScore` to reject impossible scores, and `writer: "server"` when only a trusted worker (owner login) may submit, for example match results from a referee-checked game.
- `publicRead: true` enables `mDash.boards.publicTop` for signed-out visitors.

## 9. Errors worth handling

Every failure is an `Error` with `.status`, `.code`, and `.message` (and `.data` for conflicts and rejections).

| Code | Meaning | Do this |
| --- | --- | --- |
| `401` | Session expired or invalid | Sign out, show the sign-in view |
| `403` | Not a member, or not allowed (e.g. `setState` in a referee room) | Refetch the room; use `room.act` |
| `409 version_conflict` | Someone wrote first | Merge into `err.data.state` and retry ([section 4](#4-writing-state-in-any-rooms)) |
| `422 rule_rejected` | The referee refused the move | Show `err.message` ("Not your turn") |
| `429` | Rate limited | Back off; you're writing too often |
| `502 auth_upstream_error` | m-stash is briefly unreachable | Retry. **Don't** sign the player out |
| `503 wasm_busy` / `room_busy` | Referees saturated | Retry shortly |

## 10. A security checklist for game code

Hosted games run under a strict CSP (see [HOSTING.md](./HOSTING.md)), but good habits keep exported games safe anywhere:

- Talk to the network only through `mStash` and `mDash`.
- Escape or `textContent` every player-controlled string: names, chat, room state, URL parameters.
- No `eval`, `new Function`, string timers, remote scripts, or remote images.
- Validate what you read from room state before trusting it; another player wrote it (unless a referee did).

## 11. When you scale

You don't change backends. Add m-dash nodes behind any load balancer; MongoDB is the backplane. Two optional optimizations:

- **Route by room code** at the load balancer so a room's players share a node. Each node then reads only its own rooms' changes, roughly half the reads in the [load test](./README.md#multi-node-load-test).
- **Shard `rooms`, `presence`, `scores`, and `profiles` on `_id`** when one replica set's write throughput is the limit. The ids are already channel-addressed (`{appId}:r:{code}`, …), so no code changes.

Operations, metrics, and deployment live in [DEPLOY.md](./DEPLOY.md).
