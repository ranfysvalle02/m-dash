//! Starter games: complete single-file HTML games built on the one-tag embed.
//!
//! Each file in `starters/` loads `__MDASH_URL__/mdash-embed.js` with
//! `data-app-key="__APP_KEY__"`. `/play/{id}?app=pk_…` serves a starter from
//! this m-dash with both filled in, and Studio fills them client-side for
//! downloads and CodePen.

use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{config::AppState, studio::is_valid_app_key};

pub const MDASH_URL_PLACEHOLDER: &str = "__MDASH_URL__";
pub const APP_KEY_PLACEHOLDER: &str = "__APP_KEY__";

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Starter {
    pub id: &'static str,
    pub name: &'static str,
    pub tagline: &'static str,
    /// What the starter demonstrates, shown as chips in Studio.
    pub features: &'static [&'static str],
    /// Room mode the game plays in.
    pub mode: Option<&'static str>,
    /// Built-in rulebook (`rules/*.json`) the game asks for; it runs inside MongoDB,
    /// so there is nothing to deploy.
    pub rules: Option<&'static str>,
    /// Server function templates (`functions/*.js`) Studio deploys when the game
    /// doesn't have them yet.
    pub functions: &'static [&'static str],
    /// Leaderboard Studio makes server-written, so only the function can post to it.
    pub server_board: Option<&'static str>,
    pub html: &'static str,
}

pub const STARTERS: &[Starter] = &[
    Starter {
        id: "blackjack",
        name: "Neon Blackjack",
        tagline: "Solo or up to 4 seats against a dealer that MongoDB plays. The shoe and the hole card never reach a browser, and no player's tab runs the table.",
        features: &["rules in MongoDB", "hidden cards", "XP & levels"],
        mode: Some("blackjack"),
        rules: Some("blackjack"),
        functions: &["awardXp"],
        server_board: None,
        html: include_str!("../starters/blackjack.html"),
    },
    Starter {
        id: "tic-tac-toe",
        name: "Neon Tic-Tac-Toe",
        tagline: "Send a friend a link or quick-match a stranger. MongoDB checks every move and calls the winner.",
        features: &["quick-match", "rules in MongoDB", "XP & levels"],
        mode: Some("ttt"),
        rules: Some("tic-tac-toe"),
        functions: &["awardXp"],
        server_board: None,
        html: include_str!("../starters/tic-tac-toe.html"),
    },
    Starter {
        id: "sealed-rps",
        name: "Sealed Rock-Paper-Scissors",
        tagline: "Throws stay sealed on the server until both players lock in. Hidden state, zero trust.",
        features: &["hidden state", "rules in MongoDB", "XP & levels"],
        mode: Some("rps"),
        rules: Some("sealed-rps"),
        functions: &["awardXp"],
        server_board: None,
        html: include_str!("../starters/sealed-rps.html"),
    },
    Starter {
        id: "reaction-rush",
        name: "Reaction Rush",
        tagline: "Tap on green. Race friends in a party room and chat. The global leaderboard only takes times a server function has checked.",
        features: &["server function", "live leaderboard", "XP & levels"],
        mode: None,
        rules: None,
        functions: &["submitRun", "awardXp"],
        server_board: Some("reaction"),
        html: include_str!("../starters/reaction-rush.html"),
    },
];

pub fn find(id: &str) -> Option<&'static Starter> {
    STARTERS.iter().find(|s| s.id == id)
}

/// A starter wired to an m-dash origin (empty = same origin) and a game key.
pub fn render(starter: &Starter, mdash_url: &str, app_key: &str) -> String {
    starter
        .html
        .replace(MDASH_URL_PLACEHOLDER, mdash_url)
        .replace(APP_KEY_PLACEHOLDER, app_key)
}

pub async fn get_starters() -> Json<Value> {
    Json(json!({ "data": STARTERS }))
}

#[derive(Deserialize)]
pub struct PlayQuery {
    app: Option<String>,
}

/// `GET /play/{id}?app=pk_…`: a playable starter served from this m-dash, so
/// the embed loads same-origin and the player's browser origin is this host.
pub async fn get_play_starter(Path(id): Path<String>, Query(q): Query<PlayQuery>) -> Response {
    let Some(starter) = find(id.trim_end_matches(".html")) else {
        return html_page(StatusCode::NOT_FOUND, "Unknown starter game.");
    };
    match q.app.as_deref().filter(|pk| is_valid_app_key(pk)) {
        Some(pk) => html_response(StatusCode::OK, render(starter, "", pk)),
        None => html_page(
            StatusCode::BAD_REQUEST,
            "Add your game key: /play/{id}?app=pk_… (or press Play in m-dash Studio → Starter Games).",
        ),
    }
}

/// The public demo: two players at one Blackjack table, side by side, no sign-up.
const DEMO_HTML: &str = r##"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>m-dash · Player two has entered the game</title>
<meta name="description" content="Two players, one window, zero backend code. A live multiplayer Blackjack table built with one script tag." />
<style>
  :root { --bg:#070a0d; --text:#eef1f7; --muted:#8b9bb0; --mint:#00ed64; --cyan:#22d3ee; --line:rgba(255,255,255,.1); }
  * { box-sizing: border-box; }
  body { margin:0; background: radial-gradient(1000px 520px at 10% -10%, rgba(0,237,100,.13), transparent 60%), radial-gradient(900px 480px at 95% -10%, rgba(34,211,238,.12), transparent 60%), var(--bg); color:var(--text); font:15px/1.55 Inter, ui-sans-serif, system-ui, -apple-system, "Segoe UI", sans-serif; }
  header, section { max-width: 1280px; margin: 0 auto; padding: 0 20px; }
  header { padding-top: 36px; display:grid; gap:10px; }
  h1 { margin:0; font-size: clamp(30px, 4.4vw, 48px); letter-spacing:-.035em; line-height:1.08; background: linear-gradient(120deg,#fff 20%, #a5f3cf 60%, #7de8f5); -webkit-background-clip:text; background-clip:text; color:transparent; }
  .lede { margin:0; color:var(--muted); font-size:17px; max-width: 760px; }
  .steps { display:flex; gap:10px; flex-wrap:wrap; margin-top:6px; }
  .step { padding:6px 12px; border:1px solid var(--line); border-radius:999px; font-size:13px; color:var(--muted); }
  .step b { color: var(--mint); }
  .panes { display:grid; grid-template-columns: 1fr 1fr; gap:16px; margin-top:22px; }
  @media (max-width: 960px) { .panes { grid-template-columns: 1fr; } }
  .pane { display:grid; gap:6px; }
  .pane span { font-size:12px; font-weight:600; color:var(--muted); letter-spacing:.04em; text-transform:uppercase; }
  iframe { width:100%; height: 780px; border:1px solid var(--line); border-radius:18px; background:#070a0d; }
  .cta { display:flex; gap:10px; flex-wrap:wrap; align-items:center; margin: 22px auto 0; }
  .btn { display:inline-flex; align-items:center; padding:11px 16px; border-radius:12px; border:1px solid var(--line); color:var(--text); text-decoration:none; font-weight:600; }
  .btn.primary { border:0; color:#05140c; background: linear-gradient(135deg, var(--mint), var(--cyan)); }
  pre { margin: 22px 0 48px; padding:18px; border-radius:16px; border:1px solid var(--line); background: rgba(0,0,0,.35); overflow-x:auto; font: 13px/1.6 "SF Mono", ui-monospace, Menlo, monospace; color:#d7e8f0; }
  .toast { position:fixed; bottom:18px; left:50%; transform:translateX(-50%); padding:10px 16px; border-radius:12px; background:#0f1a14; border:1px solid rgba(0,237,100,.4); color:var(--mint); font-size:14px; opacity:0; transition:opacity .2s; }
  .toast.on { opacity:1; }
</style>
</head>
<body>
<header>
  <h1>Player two has entered the game.</h1>
  <p class="lede">Two real players, one window, no sign-up, no game server. The rules of this Blackjack table run inside MongoDB: every Hit is checked and applied in one atomic write, the shoe never reaches a browser, and the database itself plays the dealer.</p>
  <div class="steps">
    <span class="step"><b>1</b> Player 1: <b>＋ Private room</b> (or Play solo)</span>
    <span class="step"><b>2</b> Player 2 follows the invite automatically</span>
    <span class="step"><b>3</b> Deal, Hit, Stand on either side</span>
  </div>
</header>
<section>
  <div class="panes">
    <div class="pane"><span>Player 1</span><iframe id="p1" title="Player 1" allow="clipboard-write"></iframe></div>
    <div class="pane"><span>Player 2</span><iframe id="p2" title="Player 2" allow="clipboard-write"></iframe></div>
  </div>
  <div class="cta">
    <a class="btn primary" href="/studio">Build yours in m-dash Studio →</a>
    <a class="btn" href="https://github.com/ranfysvalle02/m-dash" rel="noopener">Source on GitHub</a>
    <a class="btn" id="solo" href="#">Open the table in a new tab ↗</a>
  </div>
  <pre>&lt;script src="__ORIGIN__/mdash-embed.js" data-app-key="pk_…"&gt;&lt;/script&gt;
&lt;script type="module"&gt;
  mDash.ui.lobby(document.getElementById("lobby"), {    // sign-in, profile, matchmaking, invites
    mode: "blackjack", maxPlayers: 4, solo: true,
    rules: "blackjack",                                 // the rules run inside MongoDB
    onEnter(room) {
      room.sync(() =&gt; render(room.state));              // live, ordered, reconnect-safe
      hitButton.onclick = () =&gt; room.act("hit");       // checked + applied in one atomic write
    },
  });
&lt;/script&gt;</pre>
</section>
<div class="toast" id="toast"></div>
<script>
  // Each pane is its own player (?mdash_player=N). When one opens a private
  // room, the other follows the invite, as if a friend clicked the link.
  const base = "/play/blackjack?app=__APP_KEY__";
  const frames = [document.getElementById("p1"), document.getElementById("p2")];
  frames.forEach((f, i) => (f.src = `${base}&mdash_player=demo${i + 1}`));
  document.getElementById("solo").href = base;
  const toast = (text) => {
    const t = document.getElementById("toast");
    t.textContent = text;
    t.classList.add("on");
    setTimeout(() => t.classList.remove("on"), 2600);
  };
  const roomIn = (frame) => {
    try { return new URL(frame.contentWindow.location.href).searchParams.get("room"); } catch { return null; }
  };
  let paired = null;
  setInterval(() => {
    const codes = frames.map(roomIn);
    for (const [from, to] of [[0, 1], [1, 0]]) {
      if (codes[from] && codes[from] !== paired && codes[to] !== codes[from]) {
        paired = codes[from];
        frames[to].src = `${base}&mdash_player=demo${to + 1}&room=${encodeURIComponent(paired)}`;
        toast(`Player ${to + 1} followed Player ${from + 1}'s invite to table ${paired}`);
        return;
      }
    }
  }, 700);
</script>
</body>
</html>"##;

/// Installs the functions a starter uses that the game doesn't have yet (the
/// game's own versions win). Returns the names it installed.
pub async fn ensure_functions(
    state: &AppState,
    app_id: &str,
    starter_id: &str,
) -> Result<Vec<String>, crate::error::ApiError> {
    let Some(starter) = STARTERS.iter().find(|s| s.id == starter_id) else {
        return Ok(Vec::new());
    };
    let mut installed = Vec::new();
    for name in starter.functions {
        if crate::functions::install_template(state, app_id, name).await? {
            installed.push(name.to_string());
        }
    }
    Ok(installed)
}

/// The operator's public demo (`MDASH_DEMO_APP_KEY`) sets itself up: m-dash only
/// learns a game's id when one of its players signs in, so the first demo player
/// on each server installs the Blackjack starter's missing functions (`awardXp`)
/// in the background. Nobody has to press anything in Studio, and a deploy that
/// adds a starter function reaches the demo by itself.
pub fn prepare_demo(state: &AppState, player: &crate::auth::VerifiedPlayer) {
    if state.cfg.demo_app_key.as_deref() != Some(player.app_pk.as_str())
        || state
            .demo_ready
            .swap(true, std::sync::atomic::Ordering::AcqRel)
    {
        return;
    }
    let state = state.clone();
    let app_id = player.app_id.clone();
    tokio::spawn(async move {
        match ensure_functions(&state, &app_id, "blackjack").await {
            Ok(installed) if !installed.is_empty() => {
                tracing::info!(app = %app_id, ?installed, "demo game: installed starter functions");
            }
            Ok(_) => {}
            Err(e) => {
                tracing::warn!(app = %app_id, "demo game setup failed (will retry): {}", e.message);
                state
                    .demo_ready
                    .store(false, std::sync::atomic::Ordering::Release);
            }
        }
    });
}

/// `GET /demo[?app=pk_…]`: the two-player demo for a game. Without `?app=`
/// it uses `MDASH_DEMO_APP_KEY`, the operator's public demo.
pub async fn get_demo(State(state): State<AppState>, Query(q): Query<PlayQuery>) -> Response {
    let requested = q.app.as_deref();
    if requested.is_some_and(|pk| !is_valid_app_key(pk)) {
        return html_page(
            StatusCode::BAD_REQUEST,
            "That isn't a valid game key (pk_…).",
        );
    }
    let Some(pk) = requested.or_else(|| {
        state
            .cfg
            .demo_app_key
            .as_deref()
            .filter(|pk| is_valid_app_key(pk))
    }) else {
        return html_page(
            StatusCode::NOT_FOUND,
            "No demo here yet. Open /demo?app=pk_… with your game key (Studio → Starter Games → Neon Blackjack → 🔗 Demo link), or set MDASH_DEMO_APP_KEY (see DEPLOY.md).",
        );
    };
    let origin = state
        .cfg
        .public_url
        .as_deref()
        .filter(|o| !o.is_empty())
        .unwrap_or("https://your-m-dash.example")
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;");
    html_response(
        StatusCode::OK,
        DEMO_HTML
            .replace("__APP_KEY__", pk)
            .replace("__ORIGIN__", &origin),
    )
}

fn html_page(status: StatusCode, message: &str) -> Response {
    html_response(
        status,
        format!(
            "<!doctype html><meta charset=\"utf-8\"><title>m-dash</title>\
             <body style=\"background:#07080d;color:#eef1f7;font:16px system-ui;display:grid;place-items:center;min-height:100vh;margin:0\">\
             <p>{}</p></body>",
            message.replace('<', "&lt;")
        ),
    )
}

fn html_response(status: StatusCode, body: String) -> Response {
    (
        status,
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/html; charset=utf-8"),
            ),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-cache")),
        ],
        body,
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_starter_is_a_complete_single_file_game_on_the_embed() {
        for starter in STARTERS {
            let html = render(starter, "https://dash.example", "pk_test_key");
            assert!(html.starts_with("<!doctype html>"), "{}", starter.id);
            assert!(
                html.contains(
                    r#"<script src="https://dash.example/mdash-embed.js" data-app-key="pk_test_key""#
                ),
                "{} must load the one-tag embed",
                starter.id
            );
            assert!(
                !html.contains("__"),
                "{} has an unfilled placeholder",
                starter.id
            );
            assert!(
                !html.contains("sk_"),
                "{} must never reference a secret key",
                starter.id
            );
            if let Some(mode) = starter.mode {
                assert!(
                    html.contains(&format!("const MODE = \"{mode}\"")),
                    "{}",
                    starter.id
                );
            }
        }
    }

    #[test]
    fn starter_functions_are_templates_the_page_calls() {
        for starter in STARTERS {
            assert!(
                starter.functions.contains(&"awardXp"),
                "{} earns XP",
                starter.id
            );
            for name in starter.functions {
                let source = crate::functions::TEMPLATES
                    .iter()
                    .find(|t| t.0 == *name)
                    .unwrap_or_else(|| panic!("{}: no template {name}", starter.id))
                    .4;
                // Event functions run on their own; the rest are called by the page.
                if source.contains("export const on") {
                    continue;
                }
                assert!(
                    starter.html.contains(&format!("mDash.fn(\"{name}\"")),
                    "{} must call {name}",
                    starter.id
                );
                let board = starter
                    .server_board
                    .expect("a function starter names its board");
                assert!(starter.html.contains(&format!("const BOARD = \"{board}\"")));
            }
        }
    }

    #[test]
    fn starter_rules_are_built_in_and_requested_by_the_page() {
        for starter in STARTERS.iter().filter(|s| s.rules.is_some()) {
            let id = starter.rules.unwrap();
            assert!(crate::rules::builtin(id).is_some(), "{}", starter.id);
            assert!(
                starter.html.contains(&format!("const RULES = \"{id}\"")),
                "{} must ask for its rules",
                starter.id
            );
        }
    }
}
