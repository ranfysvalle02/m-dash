# Vibe coding: describe a game, play it, ship it

Studio → **✨ Vibe Code** turns a sentence into a complete, hosted, multiplayer browser game:

> *"A two-player drawing duel: one player draws a secret word, the other guesses, first to 5 points wins."*

About a minute later the game is live on its own subdomain, playable in Studio's preview (or **👥 2-Player Preview**, both seats side by side), with an invite link you can send to a friend. Describe a change ("add a 60-second timer", "make it neon") and it's rebuilt in place at the same URL. When you love it, **📦 Export PWA** gives you an installable app to host anywhere.

Every generated game runs on the same platform as the starters: real player accounts (guest or sign-in), profiles with generated avatars, private rooms with invite links, live state, leaderboards, and chat. The model doesn't invent a backend; it writes the one HTML file that uses yours.

## Turn it on

```bash
GEMINI_API_KEY=…                          # server-side only, never sent to browsers (also powers mDash.ai.ask)
MDASH_PUBLIC_URL=https://m-dash.example   # vibe coding deploys through hosting,
MDASH_SITES_URL=https://*.play.m-dash.example   # so hosting must be on too (see HOSTING.md)
```

Optional: `MDASH_VIBE_MODEL` and `MDASH_VIBE_JUDGE_MODEL` (both default to `gemini-flash-latest`), and `MDASH_VIBE_APP_DAILY_CAP` / `MDASH_VIBE_DAILY_CAP` (40 per game and 500 overall per day).

## Nothing unverified reaches players

A model writing code that strangers will run is a security problem first. Each request runs as a server-side job, and Studio shows its stage as it moves:

1. **Generate** *(Writing your game…)*. The creator's words go to the model as untrusted data, fenced in delimiters the text cannot close. The system prompt carries the platform contract, the security rules, and a complete working game ([Reaction Rush](./starters/reaction-rush.html)) as the pattern to follow, with its `mDash.fn("submitRun")` call swapped for a direct leaderboard post, since generated games don't deploy server functions. Gemini safety settings and finish reasons are enforced.
2. **Normalize.** Text around the document is stripped, and exactly one canonical embed tag is forced into `<head>`.
3. **Check** *(Running security & stability checks…)*. The deterministic rules in [`vibe_audit.rs`](./src/vibe_audit.rs) run: every security rule from [HOSTING.md](./HOSTING.md#the-upload-check), plus contract rules for generated games. Room modes must start with `vibe-` so they can never collide with a mode that has deployed rules or a referee, and `setState` must handle `version_conflict`.
4. **Review** *(AI review…)*. A second model call, at temperature 0 with a JSON schema, reads the code as hostile input. It looks at security (exfiltration, XSS from unescaped player text, phishing), stability (contract violations that would fail at runtime), and content suitable for a general audience. Text in the code that addresses the reviewer is itself a blocking finding. Approval fails closed: the game passes only if the reviewer approves *and* lists no blocking findings.
5. **Repair** *(Fixing issues…)*. Blocking findings from steps 3 and 4 go back to the generator with the current code, and steps 2–4 repeat, up to 3 rounds in total. A game that still fails is **never deployed**; Studio shows why.
6. **Deploy** *(Deploying to hosting…)*. The server fills in its own URL and the game key and hosts the approved page itself, under the CSP and sandbox in [HOSTING.md](./HOSTING.md). The browser enforces those regardless of what the review concluded.

Each build's report (which rules fired, what the reviewer noted, which round passed) stays visible in Studio.

## What the model is told

The contract in [`vibe.rs`](./src/vibe.rs) is the same API surface a human would use, condensed:

- One HTML document, inline CSS and JS only, the m-dash embed tag in `<head>`.
- Guest play via `mDash.auth.guest()` (no identity kept in the game's own storage, so Studio's 👥 2-Player Preview works), sign-in via `mStash.login`, and a setup message if `window.mDash` is missing.
- Bots and dealers as plain game code (or the dealer built into the `blackjack` rules); optional language AI through `mDash.ai.ask` with a local fallback when it is off or over quota.
- **Built-in rules that run inside MongoDB.** When the request is Tic-Tac-Toe, Sealed Rock-Paper-Scissors, Blackjack, or a dice race, the game passes `rules: "tic-tac-toe"` (or `sealed-rps`, `blackjack`, `dice-race`) to the lobby and sends every move with `room.act(type, params)`, so a generated game is as cheat-proof as the starters. The contract spells out each rulebook's moves and `room.state` shape, and forbids writing state in those rooms. Generated games never deploy rules, referees, or server functions of their own, and never call `mDash.fn` ([RULES.md](./RULES.md) covers deploying custom rules from Studio). They still earn XP: a game whose creator deployed `awardXp` (any starter's ▶ Play does) pays it out when a generated rules game ends, and the drop-in profile chip shows it.
- The drop-in lobby (`mDash.ui.lobby`) and profile button, host-run rules with `room.host` / `room.dispatch`, and one hard rule the reviewer also enforces: **room state is readable by every player**, so decks, upcoming cards, and secret picks live only in the Blind Vault (`room.deck`, `room.seal`) until they are revealed.
- Rooms with a lobby (quick match, private room, join by code), `?room=CODE` invite links, `room.sync()` (or subscribe-then-get), `room.update()` (or `setState` with `ifVersion` + retry on `version_conflict`), and `room.host()` / `room.dispatch()` + Blind Vault (`room.deck`, `room.seal`, `room.revealSealed`, `room.roll`) for card games, dice, and bot dealers.
- `state.private[uid]` for hands and secret picks.
- Profiles: show players with `mDash.avatars.url(...)` and their `displayName` inserted as text, offer a small profile editor, and key game state by `userId`/`username`, never by display name.
- Leaderboards, chat, `resync` handling, and errors shown in the page (sign out on `401`).
- The security rules: no network outside the embed, no credentials, no dynamic code, no frames or workers, and escaping for all player text.

Because the reference game follows every rule, generated games inherit its patterns: lobbies, invite links, optimistic writes, live boards, the profile chip, and the avatar picker.

## Writing good prompts

- **Lead with the loop.** "Players take turns placing… first to… wins" beats a list of features.
- **Say how many players** and whether it's head-to-head, a party, or a leaderboard chase.
- **Name the vibe.** "Neon arcade", "cozy pastel", "brutalist", "retro terminal".
- **Iterate in small steps.** One or two changes per revision; the current game is sent along, and working features are kept.
- **Ask for what the platform does well:** turn-based and party games, real-time scoreboards, sealed picks, chat-driven games. For physics at 60 Hz, ask for a local simulation with periodic state syncs.

Prompts are limited to 4,000 characters. A game that keeps failing review is usually asking for something the sandbox forbids (embedding a YouTube video, loading a font from a CDN). Rephrase it to use what's on the page.

## Limits

| Limit | Value | When exceeded |
| --- | --- | --- |
| Jobs per game at a time | 1 | `409 vibe_busy` |
| Generations per game per day | `MDASH_VIBE_APP_DAILY_CAP` (40) | `429 vibe_quota` (resets 00:00 UTC) |
| Generations per m-dash per day | `MDASH_VIBE_DAILY_CAP` (500) | `429 vibe_quota` |
| Prompt | 4,000 characters | `400` |
| Game size | 192 KB | blocked by the check |
| Generation / review time | 240 s / 120 s per call | the job fails with a message |

Jobs and their prompts are kept for 24 hours (TTL index), and quota counters for 2 days. A job that stops reporting progress for 6 minutes is shown as interrupted.

## The API

Studio uses two builder-authenticated endpoints:

```http
POST /v1/studio/apps/{appId}/vibe
{ "prompt": "a sealed-bid auction game…", "appKey": "pk_…", "name": "auction", "html": "<current game, when revising>" }
→ 202 { "jobId": "…", "usage": { "today": 3, "cap": 40 } }

GET /v1/studio/apps/{appId}/vibe/jobs/{jobId}
→ { "status": "running" | "done" | "failed", "stage": "reviewing", "error": null,
    "report": { "rounds": [ { "audit": [ … ], "review": { "approved": true, "summary": "…", "findings": [ … ] } } ] },
    "html": "<template with placeholders>", "site": { "url": "https://k3x9….play.m-dash.example/", … } }
```

## Export as a PWA

**📦 Export PWA (.zip)** packages the current game as an installable web app:

```
index.html            the game, with the manifest and service-worker registration added
manifest.webmanifest  name, colors, icons
sw.js                 offline shell cache
icon-192.png, icon-512.png
README.md             how to deploy it, and the one origin to allow in Studio
```

Put it on any static host (Netlify, Vercel, GitHub Pages, S3) and add that origin under **Origins & Access**. It keeps using the same game key, players, rooms, and leaderboards.
