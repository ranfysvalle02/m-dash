# Building great games on m-dash

A field guide to the patterns the starters use and the mistakes they avoid. Each section is short; the linked starter shows it working.

## 1. Choose who decides the state

| Your game | `writePolicy` | How you build it |
| --- | --- | --- |
| Turn-based, cards, dice, sealed picks, a dealer, anything competitive | `rules` | Rules run inside MongoDB: pass `rules: "blackjack"` (built in) or deploy a JSON rulebook to the mode, and send moves with `room.act("hit")`. See [RULES.md](./RULES.md) |
| Co-op, party, drawing, trivia | `any` | Every player writes with `room.update(state => ...)` |
| A quiz host, hidden roles, or table games where you trust the host | `host` + **Blind Vault** | The host's tab runs your JS (`room.host` + `room.dispatch`), while `room.deck` / `room.seal` / `room.roll` keep decks, hole cards, and dice blind on the server |
| Logic aggregation expressions can't express | `wasm` | A sandboxed WASM referee (`room.act`); see [REFEREE.md](./REFEREE.md) |

Logic that lives outside any room (daily rewards, a shop, inventories, checking a result before it reaches a leaderboard) goes in a **server function**: one JS file deployed in Studio → ⚡ Functions, called with `await mDash.fn("name", args)`. What should happen *after* a game (paying the winner, XP, stats) goes in a function with `export const on = "room.end"`: it runs by itself when MongoDB ends a rules game, so the page doesn't report results and players can't fake them. See [FUNCTIONS.md](./FUNCTIONS.md).

If a player could gain anything by cheating, use `rules`: MongoDB checks and applies every move in one atomic write, so not even the player who opened the room can bend a rule. The built-in `blackjack` rulebook even plays the dealer.

## 2. Rooms that never miss an update

`room.sync()` handles the whole lifecycle for you (subscribe → snapshot catch-up → drop stale `stateVersion` → refetch on `resync`):

```js
const room = await mDash.rooms.join(code);          // or create / quickMatch
const stopSync = room.sync(() => render(room));
await stopSync.ready;
```

What `room.sync()` does under the hood (if you prefer wiring it manually):
- **Subscribe, then snapshot.** `await mDash.subscribe("room:" + room.code)`, then `await mDash.rooms.get(room.code)` so no join or move slips past.
- **Ignore older versions.** `stateVersion` only goes up; joins and leaves resend the current version with new members.
- **Refetch on `resync`.** `mDash.on("resync", () => mDash.rooms.get(code).then(apply))`.
- **Closed means finished.** Referees or host patches can close a room (`status: "closed"`) when the match is decided, and quick-match never seats anyone in a closed room. Offer "Play again" instead.
- **Leave on purpose.** Call `room.leave()` when the player goes back to the lobby; it migrates the host and frees the seat immediately. Abandoned rooms expire on their own (`MDASH_ROOM_TTL`, 30 minutes idle).

## 3. Shareable rooms

Every starter opens on a lobby with ⚡ **Quick match**, ＋ **Private room**, and **join by code**. The fastest way to get one is the drop-in lobby:

```js
const lobby = mDash.ui.lobby(document.getElementById("lobby"), {
  title: "Pick a table", mode: "blackjack", maxPlayers: 4, rules: "blackjack", solo: true,
  onEnter(room) {
    showGame(room);                                        // the lobby hides itself
    gameEl.prepend(mDash.ui.invite(room));                 // link + Copy, for private rooms
    const stop = room.sync(render);
    return () => { stop(); hideGame(); };                  // runs on lobby.leave() / sign-out
  },
});
leaveButton.onclick = () => lobby.leave();                 // back to the lobby; lobby.again() replays
```

It handles guest sign-in (and email sign-in), the profile editor, `?room=` invites, and Studio's two-player preview. Theme it with `--mdash-accent`, `--mdash-accent-2`, `--mdash-panel`, `--mdash-line`, `--mdash-text`, and `--mdash-muted`. To build your own instead, put private rooms in the URL so the address bar *is* the invite link:

```js
const room = await mDash.rooms.create({ mode: "duel", visibility: "private" });
room.pinInvite();                          // ?room=CODE in the address bar
copyButton.onclick = () => navigator.clipboard.writeText(room.inviteUrl());

// On load, right after sign-in: follow an invite if the page has one.
const invited = await mDash.rooms.joinInvite();   // null when there is no ?room=
```

`room.leave()` removes `?room=` again, and `mDash.rooms.clearInvite()` does it by hand.

**Test both seats at once.** Studio → Starter Games → **👥 2-Player Preview** shows two players side by side. Each pane loads your page with `?mdash_player=1` or `2`, which gives it its own player even though both panes share a tab. Your own games get the same isolation for free, as long as they keep identity in `mDash.auth` instead of their own storage keys. When `mDash.player` is set, skip the sign-in screen and call `mDash.auth.guest()` right away.

### Hosts that leave (or vanish)

In `host` rooms the host's tab runs the rules, so a host that closes the tab, crashes, or loses wifi used to freeze the table. Now:

- **Every player registers the same rules** with `room.host(rules)`. Only the current host's copy runs.
- **`room.dispatch(action)` is durable.** The action is stored on the server first, then handed to the host in arrival order. A reconnect never loses it, and the sender's promise resolves with what the rules returned (or rejects with `reject("Not your turn")`'s message).
- **The host heartbeats; the next player watches.** If the heartbeat goes quiet for `MDASH_HOST_STALE` (15 s by default), the next player in join order becomes host, picks up the waiting actions, and keeps going. The old host keeps their seat and plays on as a guest if they come back.
- **Background tabs are safe.** The host pulses over its WebSocket, and while that socket answers the server's pings (browsers do this without running page JavaScript), the server keeps the heartbeat fresh itself. A host who switches tabs for an hour stays host; a closed tab or a dead connection is replaced within about `MDASH_HOST_STALE` plus two pings.
- **Resume a stalled turn** on `room.on("host.changed", ({ previousHostId }) => …)`, for example by standing the vanished host's hand so the table never waits on someone who left. (Rules rooms have no host at all: the `blackjack` rulebook lets any player stand for a seat whose player left.)
- Across a takeover an action can run twice (the old host may have applied it just before vanishing). Turn checks like `callerSeat !== state.turn` absorb that; for anything else, record `ctx.intentId` in state and skip repeats.

## 4. Writing state (in `any` or `host` rooms)

Write on events (a move, a round end), at most a few times a second per player, never every animation frame. Keep state small (capped at 32 KB). Use `room.update()` for automatic `ifVersion` + `version_conflict` retries:

```js
await room.update((state) => {
  state.scores[myUid] = (state.scores[myUid] || 0) + 1;
  return state;
});
```

- `room.update` passes a fresh clone of the *latest* state on every retry, so concurrent writes merge cleanly instead of overwriting each other.
- Keys can't contain `.` or start with `$`. Values are stored literally, never evaluated.
- For anything faster than a few Hz (cursors, positions), see [section 7](#7-fast-moving-data).

## 5. Hidden information, Blind Vault, & bot dealers

**In rules rooms** your rulebook keeps secrets in `state.secret` (never sent to any player) and per-player data in `state.private[uid]` (only that player), shuffles with `$shuffle`, and rolls with `$roll`, all inside MongoDB. [RULES.md](./RULES.md#hidden-information) has the details; the built-in `blackjack` and `sealed-rps` rulebooks show the pattern.

**In browser-JS rooms** you have two layers of hidden state:

1. **Per-player state (`state.private[uid]`):** Delivered only to that player (hands, secret roles). Keyed by `uid`, never seat index.
2. **Server-Blind Vault (`room.deck`, `room.seal`, `room.roll`):** Lives in `rooms.vault` on MongoDB and is **never sent to any browser—not even the host**. The host's JS still decides what to do with the cards:

```js
// Host runs game rules + the bot dealer in plain JS; guests call room.dispatch({ type: "hit" })
room.host(async (action, { state, callerId, reject }) => {
  if (action.type === "deal") {
    await room.vault.run([
      { op: "shuffle", deck: "shoe" },                              // 52 cards, blind on server
      { op: "deal", deck: "shoe", to: "*", count: 2, key: "hand" }, // into state.private[uid].hand
      { op: "drawHidden", deck: "shoe", key: "dealerHole" },        // blind even to the host!
    ]);
  }
  if (action.type === "stand") {
    await room.deck.reveal("dealerHole", { to: "dealer.cards", append: true });
    while (handValue(room.state.dealer.cards) < 17) {
      await room.deck.draw("shoe", { count: 1, to: "dealer.cards", append: true });
    }
  }
});
```

- `room.seal("move", "rock")` lets any member lock in a secret pick into the Blind Vault; `room.revealSealed("move", { to: "revealed" })` flips all picks at once.
- `room.roll({ sides: 6, count: 2, to: "lastRoll" })` rolls fair dice on the server.
- The vault is refused in `rules` rooms (`403`): rules shuffle and roll themselves.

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

- **Guest first.** One line: `const me = await mDash.auth.guest()` resumes this tab's player or creates a guest, and returns their profile (`userId`, `username`, `displayName`, `avatar`). Offer `mStash.login({ email, password })` for real accounts, then `mDash.auth.me()`.
- **Don't store identity yourself.** Key game state by `me.userId`; `mDash.auth.me()` gives it back after a reload. `mDash.auth.signOut()` ends the session.
- **Persistence:** `data-persist="session"` (per tab, the default in starters) or `"local"` (survives restarts). Never read the token from storage yourself.
- **Handle `401` everywhere by signing out.** `mDash.auth.signOut()` (or `mStash.logout()`) also disconnects `mDash`'s socket, so a live connection never outlives its session.
- **Allow your origins.** Every origin your game runs on needs to be under Studio → **Origins & Access**, or player logins fail. Hosted sites, ▶ Play, and CodePen are added for you.
- **Never put `sk_…` in a page.** The embed refuses secret keys.

## Bots and AI

Two very different things get called "AI" in games, and only one of them costs anything:

| | Examples | Needs a model key? | Where it runs |
| --- | --- | --- | --- |
| **Bots** | A Blackjack dealer that hits to 17, a Connect Four opponent, a racing ghost | No. Free and instant | Your rules (inside MongoDB), plain JS in `room.host(...)`, or locally for solo play |
| **Language AI** | A trivia host, a judge for funny answers, an NPC who talks back | Yes, held by the server | `mDash.ai.ask(...)` |

**Bots** are ordinary game logic. In [Neon Blackjack](./starters/blackjack.html) the dealer is part of the `blackjack` rulebook: when the last seat stands, the same MongoDB write reveals the hole card, draws to 17, and pays out, so nobody's tab is in charge of it. A bot can also be plain JS in `room.host(...)`, with the Blind Vault keeping its deck out of every browser.

**Language AI** goes through m-dash, so the key never reaches a browser:

```js
try {
  const { json } = await mDash.ai.ask("One trivia question about the ocean, with four options.", {
    system: "You are a cheerful pirate quizmaster.",
    schema: {
      type: "object",
      properties: { question: { type: "string" }, options: { type: "array", items: { type: "string" } }, answer: { type: "integer" } },
      required: ["question", "options", "answer"],
    },
  });
  showQuestion(json);
} catch (err) {
  showQuestion(LOCAL_QUESTIONS[round % LOCAL_QUESTIONS.length]);   // ai_disabled, ai_quota, or a hiccup
}
```

- **Keep rules deterministic.** Let the model write words and judge answers; let your code shuffle, score, and decide turns.
- **Keep answers off the page.** `mDash.ai.ask` in the browser means the player can read the reply, answer included. Call `ctx.ai.ask` from a [server function](./FUNCTIONS.md) instead, store the answer in `db`, and return only the question; the `trivia` template does exactly that and checks the answer later.
- **Call it from one player** (the host, in `host` rooms) once per round, and write the result into room state so every player sees the same question. Rules rooms only change through `room.act`, so declare a string param for it (for example `"question": { "type": "string", "maxLength": 300 }`) or keep AI text outside the rules.
- **Always have a fallback.** It is off unless the operator sets `GEMINI_API_KEY`, and it is capped: 6-call bursts per player (one more every 5 s) and a daily limit per game (`MDASH_AI_APP_DAILY_CAP`, 300). Failures carry `err.code` `ai_disabled`, `ai_quota`, or `ai_unavailable`.
- Platform rules run before your `system` text: replies stay suitable for a general audience, and player-typed text can't rewrite them.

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

- `mode`: `best` (keep the max, or the min with `order: "asc"`), `sum` (totals like wins), `latest`. For XP and levels, use the player's card (`players.addXp` in a function; the `awardXp` template) rather than a board. `reset`: `never`, `daily`, `weekly` (ISO weeks), `monthly`; old periods expire on their own.
- Set `minScore`/`maxScore` to reject impossible scores, and `writer: "server"` when players must not post directly. Then submit through a [server function](./FUNCTIONS.md) that checks the result first (`ctx.boards.submit`; the `submitRun` and `payWinner` templates show it), or from a trusted worker with an owner login.
- `publicRead: true` enables `mDash.boards.publicTop` for signed-out visitors.

## 9. Errors worth handling

Every failure is an `Error` with `.status`, `.code`, and `.message` (and `.data` for conflicts and rejections).

| Code | Meaning | Do this |
| --- | --- | --- |
| `401` | Session expired or invalid | Sign out, show the sign-in view |
| `403` | Not a member, or not allowed (e.g. `setState` in a rules or referee room) | Refetch the room; use `room.act` |
| `409 version_conflict` | Someone wrote first | Merge into `err.data.state` and retry ([section 4](#4-writing-state-in-any-or-host-rooms)) |
| `409 rules_missing` | The rules this room was opened under were removed | Start a new room |
| `409 no_rules` | `room.act` in a room without rules | Open the room with `rules: "…"`, or write with `room.update()` |
| `422 rule_rejected` | A rule (or a referee, or your `room.host` handler) refused the move | Show `err.message` ("Not your turn") |
| `400 rule_error` | A rulebook expression failed inside MongoDB; nothing changed | Fix the rule (Studio → 📜 Game Rules → Run in MongoDB) |
| `429` | Rate limited | Back off; you're writing too often |
| `502 auth_upstream_error` | m-stash is briefly unreachable | Retry. **Don't** sign the player out |
| `503 wasm_busy` / `room_busy` | Referees saturated | Retry shortly |
| `422` from `mDash.fn` | Your function threw; `err.code` is the code it set (or `fn_error`, `fn_limit`) | Show `err.message` |
| `504 fn_timeout` / `503 fn_busy` / `429 fn_quota` | A function ran out of time, the server's function slots are full, or the game used today's calls | Retry later; see [FUNCTIONS.md](./FUNCTIONS.md#errors) |

## 10. A security checklist for game code

Hosted games run under a strict CSP (see [HOSTING.md](./HOSTING.md)), but good habits keep exported games safe anywhere:

- Talk to the network only through `mStash` and `mDash`.
- Escape or `textContent` every player-controlled string: names, chat, room state, URL parameters.
- No `eval`, `new Function`, string timers, remote scripts, or remote images.
- Validate what you read from room state before trusting it; another player wrote it (unless rules or a referee did).

## 11. When you scale

You don't change backends. Add m-dash nodes behind any load balancer; MongoDB is the backplane. Two optional optimizations:

- **Route by room code** at the load balancer so a room's players share a node. Each node then reads only its own rooms' changes, roughly half the reads in the [load test](./README.md#multi-node-load-test).
- **Shard `rooms`, `presence`, `scores`, and `profiles` on `_id`** when one replica set's write throughput is the limit. The ids are already channel-addressed (`{appId}:r:{code}`, …), so no code changes.

Operations, metrics, and deployment live in [DEPLOY.md](./DEPLOY.md).
