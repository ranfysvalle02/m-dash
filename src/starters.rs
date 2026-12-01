//! Starter games: complete single-file HTML games built on the one-tag embed.
//!
//! Each file in `starters/` loads `__MDASH_URL__/mdash-embed.js` with
//! `data-app-key="__APP_KEY__"`. `/play/{id}?app=pk_…` serves a starter from
//! this m-dash with both filled in, and Studio fills them client-side for
//! downloads and CodePen.

use axum::{
    Json,
    extract::{Path, Query},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::studio::is_valid_app_key;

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
    /// WASM template (from `/v1/studio/wasm-templates`) Studio deploys to `mode`.
    pub referee: Option<&'static str>,
    pub html: &'static str,
}

pub const STARTERS: &[Starter] = &[
    Starter {
        id: "blackjack",
        name: "Neon Blackjack vs AI Dealer",
        tagline: "Solo or up to 4 seats at one table. Deck and dealer hole card stay blind on the server via m-dash's Blind Vault—zero WASM required.",
        features: &["blind vault", "AI dealer", "invite links"],
        mode: Some("blackjack"),
        referee: None,
        html: include_str!("../starters/blackjack.html"),
    },
    Starter {
        id: "tic-tac-toe",
        name: "Neon Tic-Tac-Toe",
        tagline: "Send a friend a link or quick-match a stranger. Every move is validated by a server-side WASM referee.",
        features: &["invite links", "quick-match", "WASM referee"],
        mode: Some("ttt"),
        referee: Some("tic-tac-toe"),
        html: include_str!("../starters/tic-tac-toe.html"),
    },
    Starter {
        id: "sealed-rps",
        name: "Sealed Rock-Paper-Scissors",
        tagline: "Throws stay sealed on the server until both players lock in. Hidden state, zero trust.",
        features: &["hidden state", "invite links", "WASM referee"],
        mode: Some("rps"),
        referee: Some("sealed-rps"),
        html: include_str!("../starters/sealed-rps.html"),
    },
    Starter {
        id: "reaction-rush",
        name: "Reaction Rush",
        tagline: "Tap on green. Race friends in a party room, climb a global leaderboard that updates live, and chat.",
        features: &["party rooms", "live leaderboard", "global chat"],
        mode: None,
        referee: None,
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
    fn starter_referees_exist_and_target_their_mode() {
        let templates = crate::wasm::builtin_templates();
        for starter in STARTERS.iter().filter(|s| s.referee.is_some()) {
            let tpl = templates
                .iter()
                .find(|t| Some(t.id) == starter.referee)
                .unwrap_or_else(|| panic!("{} references a missing template", starter.id));
            assert_eq!(Some(tpl.suggested_mode), starter.mode, "{}", starter.id);
        }
    }
}
