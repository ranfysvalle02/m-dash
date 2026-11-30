# Hosting: share a game without a server

Studio → **Hosting** turns one HTML file into a public link in a few seconds. It's for starters you remixed, a file your AI agent wrote, or anything vibe coded. There's no build step, no bucket, and no CDN to configure. Each site lives for 5 days after its last deploy, which is long enough to playtest with friends, and then it cleans itself up.

When a game outgrows that, export it (Studio → **✨ Vibe Code** → **📦 Export PWA**, or **Download .html** on a starter) and put it on any static host. The game keeps working against the same m-dash; just add its new origin under **Origins & Access**.

## What you get

| Rule | Value |
| --- | --- |
| Address | `https://{id}.play.example.com/`: every site gets **its own origin** (`id` is 12 lowercase letters and digits) |
| Lifetime | 5 days after the last deploy. Redeploying the same name keeps the URL and restarts the clock |
| Sites per game | 5 (`409 site_limit` beyond that; delete one first) |
| Size | 192 KB of HTML per site |
| Names | 1–40 lowercase letters, digits, or hyphens |
| Upload check | m-dash's security audit; unsafe pages are refused with `422 unsafe_html` |
| Logins | Studio adds each site's origin to the game's allowed browser origins, and removes it when you delete the site |

Deploy from Studio (pick a file, or press **🚀 Host** on a starter), or over the builder API:

```http
GET    /v1/studio/apps/{appId}/sites            # list + limits
PUT    /v1/studio/apps/{appId}/sites/{name}     # { "html": "<!doctype html>…" } → { data: { id, url, expiresAt, … } }
DELETE /v1/studio/apps/{appId}/sites/{name}
```

Studio fills in the embed tag's `__MDASH_URL__` and `__APP_KEY__` placeholders for you, so files straight from [`starters/`](./starters) deploy as they are. Over the API, send the finished HTML.

## Why every game gets its own origin

A hosted page is untrusted code: you didn't write it, or a model did. The browser's same-origin policy is the strongest wall the web has, so m-dash puts each game behind its own:

- **Games can't read each other.** Player sessions live in `sessionStorage`/`localStorage`, which is scoped per origin. Two games on one domain would share them; on separate subdomains they can't see each other at all.
- **Games can't touch Studio.** The sites zone serves hosted games and nothing else. On a site's host, m-dash answers `/` (that one site) and `/healthz` / `/readyz`; every other path, every API, and every unknown host in the zone returns 404. The main origin never serves hosted HTML. m-dash refuses to start hosting if the zone would contain the Studio host.
- **Games can only talk to the platform.** Every page is served with this policy (abbreviated):

```
Content-Security-Policy:
  default-src 'none';
  script-src 'unsafe-inline' https://m-dash.example;        # inline code + the embed, nothing else
  connect-src https://m-dash.example wss://m-dash.example https://m-stash.example;
  img-src data: blob:;  media-src data: blob:;  font-src data:;
  style-src 'unsafe-inline';  base-uri 'none';  form-action 'none';
  frame-src 'none';  object-src 'none';  worker-src 'none';  manifest-src 'none';
  sandbox allow-scripts allow-same-origin allow-forms allow-modals allow-pointer-lock
```

So a page can load the embed only from this m-dash and connect only to m-dash and m-stash. It can't `eval`, pull remote scripts, images, or fonts, post forms elsewhere, open popups, frame anything, or navigate the page that embeds it. Images must be `data:` or `blob:` URLs, which is exactly how player avatars are drawn (see [BEST-PRACTICES.md](./BEST-PRACTICES.md#players-names-and-avatars)).

## The upload check

The CSP is the hard boundary; the upload check tells creators *why* before anything ships. Every deploy (Studio, API, or vibe coding) runs the deterministic rules in [`vibe_audit.rs`](./src/vibe_audit.rs). Any **security** finding blocks the deploy:

| Rule | Catches |
| --- | --- |
| `raw-network` | `fetch`, `XMLHttpRequest`, `new WebSocket`, `EventSource`, `sendBeacon`, `importScripts`, dynamic `import()` |
| `remote-url` | Any `http(s)://host` or protocol-relative `//host` reference, other than SVG/XML namespaces |
| `dynamic-code` | `eval`, `Function(…)`, string timers, `javascript:` URLs |
| `obfuscation` | `atob`, `String.fromCharCode`, `\x` escapes, `.constructor`, `Reflect.*`, computed globals like `window['fe'+'tch']` |
| `navigation` | `location = …`, `location.href = …`, `location.assign/replace(…)` |
| `escape-page` | `window.top/parent/opener`, `document.domain` |
| `foreign-frames` | `<iframe>`, `<frame>`, `<object>`, `<embed>`, `<applet>`, `<base>`, `http-equiv` (meta refresh) |
| `credentials` | Reading tokens from storage, `document.cookie`, `sk_…` secret keys |
| `workers` | Service workers, web workers |

A refused upload returns every finding with its line:

```json
{ "code": "unsafe_html", "error": "Blocked by security checks: …",
  "data": { "findings": [ { "rule": "obfuscation", "category": "security", "severity": "block",
                            "detail": "Obfuscated or computed access (…) (line 41: `window[`)" } ] } }
```

The rules are deliberately strict and a little blunt. If one flags code you need, there's almost always a platform API for it: `mDash`/`mStash` instead of `fetch`, DOM methods instead of `innerHTML` with script, `mDash.avatars.url()` instead of remote images.

## Setting it up

Hosting needs two settings, and is off until both are present:

```bash
MDASH_PUBLIC_URL=https://m-dash.example           # this m-dash; hosted pages load the embed from here
MDASH_SITES_URL=https://*.play.m-dash.example     # wildcard zone; each site is {id}.play.m-dash.example
```

Point a wildcard DNS record and a wildcard TLS certificate for the zone at the same m-dash. [DEPLOY.md](./DEPLOY.md#2-dns-namecheap) has the exact records for Render. The zone must not contain the public host: `https://*.m-dash.example` would cover the Studio domain, so m-dash logs an error and leaves hosting off. Use a dedicated subdomain like `*.play.m-dash.example`.

**Locally,** browsers resolve `*.localhost` to loopback, so per-site origins need no DNS. The Docker Compose stack uses `MDASH_PUBLIC_URL=http://localhost:8090` and `MDASH_SITES_URL=http://*.localhost:8090`, and sites appear at `http://{id}.localhost:8090/`.

## Storage and cleanup

Sites live in the `sites` collection, one document per `(game, name)`, holding the HTML. A TTL index deletes each one at its `expiresAt`, and reads also ignore expired documents, so a site disappears on time even if the TTL monitor runs late. Nothing to cron, nothing to garbage-collect.
