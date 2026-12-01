use std::time::Duration;

use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    response::IntoResponse,
};
use bson::{Document, doc};
use mongodb::Collection;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    boards,
    config::{AppState, bson_now},
    error::ApiError,
    functions, rules,
    wasm::{self, SimulateHookReq, UpsertHookReq},
};

const STUDIO_HTML: &str = include_str!("studio.html");

/// A short hash of this build's Studio page. The page carries it, and
/// `/v1/studio/config` reports it, so a tab left open across a deploy notices it
/// is running old Studio code and asks to reload.
pub fn studio_build() -> &'static str {
    static BUILD: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    BUILD.get_or_init(|| {
        use sha2::{Digest, Sha256};
        hex::encode(&Sha256::digest(STUDIO_HTML.as_bytes())[..6])
    })
}

fn studio_page() -> &'static str {
    static PAGE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    PAGE.get_or_init(|| STUDIO_HTML.replace("__STUDIO_BUILD__", studio_build()))
}
const UPSTREAM_TIMEOUT: Duration = Duration::from_secs(15);

pub async fn get_studio_ui() -> impl IntoResponse {
    (
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/html; charset=utf-8"),
            ),
            (
                header::CACHE_CONTROL,
                HeaderValue::from_static("no-cache, no-store, must-revalidate"),
            ),
        ],
        studio_page(),
    )
}

pub async fn get_studio_config(State(state): State<AppState>) -> Result<Json<Value>, ApiError> {
    let manifest_url = format!("{}/.well-known/m-stash.json", state.cfg.mstash_api_url);
    let mut upstream_reachable = false;
    let mut builder_signup_enabled = false;
    let mut try_sandbox_enabled = false;

    if let Ok(resp) = state
        .http
        .get(&manifest_url)
        .timeout(Duration::from_millis(2500))
        .send()
        .await
        && resp.status().is_success()
    {
        upstream_reachable = true;
        if let Ok(body) = resp.json::<Value>().await {
            builder_signup_enabled = body
                .pointer("/capabilities/builderSignup/enabled")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            try_sandbox_enabled = body
                .pointer("/capabilities/trySandbox/enabled")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
        }
    }

    if !upstream_reachable {
        let health_url = format!("{}/healthz", state.cfg.mstash_api_url);
        if let Ok(resp) = state
            .http
            .get(&health_url)
            .timeout(Duration::from_secs(2))
            .send()
            .await
            && resp.status().is_success()
        {
            upstream_reachable = true;
            // Standalone mock-mstash has no manifest endpoint; enable signup in mock mode.
            builder_signup_enabled = true;
        }
    }

    Ok(Json(json!({
        "service": "m-dash",
        "instanceId": state.cfg.instance_id,
        "studioBuild": studio_build(),
        "mstashApiUrl": state.cfg.mstash_public_url,
        "publicUrl": state.cfg.public_url,
        "upstreamReachable": upstream_reachable,
        "builderSignupEnabled": builder_signup_enabled,
        "trySandboxEnabled": try_sandbox_enabled,
        "vibe": {
            "enabled": state.cfg.gemini_api_key.is_some() && state.cfg.hosting_enabled(),
            "model": state.cfg.vibe_model,
        },
        "ai": {
            "enabled": state.cfg.gemini_api_key.is_some(),
            "model": state.cfg.ai_model,
            "appDailyCap": state.cfg.ai_app_daily_cap,
        },
        "assistant": {
            "enabled": state.cfg.gemini_api_key.is_some(),
            "model": state.cfg.assistant_model,
        },
        "functions": {
            "timeoutMs": state.cfg.fn_timeout.as_millis() as u64,
            "appDailyCap": state.cfg.fn_app_daily_cap,
        },
        "sdk": {
            "embed": "/mdash-embed.js",
            "module": "/mdash.js",
            "types": "/mdash.d.ts",
        }
    })))
}

#[derive(Deserialize)]
pub struct IntegrationQuery {
    pub app: String,
    pub name: Option<String>,
    pub dash_url: Option<String>,
}

pub async fn get_integration_md(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<IntegrationQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let app_pk = q.app.trim();
    if !is_valid_app_key(app_pk) {
        return Err(ApiError::bad_request(
            "Valid ?app=pk_... publishable key required",
        ));
    }

    let game_name = q
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 80)
        .unwrap_or("My Game")
        .replace(['\r', '\n'], " ");

    let dash_base = q
        .dash_url
        .as_deref()
        .map(str::trim)
        .filter(|u| (u.starts_with("http://") || u.starts_with("https://")) && u.len() <= 200)
        .map(|u| u.trim_end_matches('/').to_string())
        .unwrap_or_else(|| infer_origin(&headers, state.cfg.port));

    let markdown =
        render_integration_markdown(&game_name, app_pk, &state.cfg.mstash_public_url, &dash_base);

    Ok((
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/markdown; charset=utf-8"),
            ),
            (
                header::CONTENT_DISPOSITION,
                HeaderValue::from_static("attachment; filename=\"integration.md\""),
            ),
        ],
        markdown,
    ))
}

pub async fn post_studio_signup(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ApiError> {
    relay_mstash(
        &state,
        Method::POST,
        "/v1/builder/auth/signup",
        None,
        Some(body),
    )
    .await
}

pub async fn post_studio_login(
    State(state): State<AppState>,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ApiError> {
    relay_mstash(
        &state,
        Method::POST,
        "/v1/builder/auth/login",
        None,
        Some(body),
    )
    .await
}

pub async fn get_studio_me(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let bearer = extract_bearer(&headers)?;
    relay_mstash(&state, Method::GET, "/v1/builder/me", Some(bearer), None).await
}

pub async fn get_studio_apps(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let bearer = extract_bearer(&headers)?;
    relay_mstash(&state, Method::GET, "/v1/builder/apps", Some(bearer), None).await
}

pub async fn post_studio_apps(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ApiError> {
    let bearer = extract_bearer(&headers)?;
    relay_mstash(
        &state,
        Method::POST,
        "/v1/builder/apps",
        Some(bearer),
        Some(body),
    )
    .await
}

pub async fn post_studio_claim(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ApiError> {
    let bearer = extract_bearer(&headers)?;
    relay_mstash(
        &state,
        Method::POST,
        "/v1/builder/apps/claim",
        Some(bearer),
        Some(body),
    )
    .await
}

pub async fn patch_studio_app(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ApiError> {
    validate_resource_id(&id)?;
    let bearer = extract_bearer(&headers)?;
    relay_mstash(
        &state,
        Method::PATCH,
        &format!("/v1/builder/apps/{id}"),
        Some(bearer),
        Some(body),
    )
    .await
}

pub async fn delete_studio_app(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    validate_resource_id(&id)?;
    let bearer = extract_bearer(&headers)?;
    relay_mstash(
        &state,
        Method::DELETE,
        &format!("/v1/builder/apps/{id}"),
        Some(bearer),
        None,
    )
    .await
}

pub async fn get_studio_app_owner(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    validate_resource_id(&id)?;
    let bearer = extract_bearer(&headers)?;
    relay_mstash(
        &state,
        Method::GET,
        &format!("/v1/builder/apps/{id}/owner"),
        Some(bearer),
        None,
    )
    .await
}

pub async fn put_studio_app_owner(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<Value>,
) -> Result<impl IntoResponse, ApiError> {
    validate_resource_id(&id)?;
    let bearer = extract_bearer(&headers)?;
    relay_mstash(
        &state,
        Method::PUT,
        &format!("/v1/builder/apps/{id}/owner"),
        Some(bearer),
        Some(body),
    )
    .await
}

pub async fn post_studio_rotate_secret(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    validate_resource_id(&id)?;
    let bearer = extract_bearer(&headers)?;
    relay_mstash(
        &state,
        Method::POST,
        &format!("/v1/builder/apps/{id}/rotate-secret"),
        Some(bearer),
        None,
    )
    .await
}

/// Verifies builder ownership of `id` via m-stash `/v1/builder/apps/{id}/usage`,
/// then combines m-stash durable counts with m-dash live telemetry for `appId == id`.
pub async fn get_studio_app_pulse(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    validate_resource_id(&id)?;
    let bearer = extract_bearer(&headers)?;
    let (status, Json(upstream)) = relay_mstash(
        &state,
        Method::GET,
        &format!("/v1/builder/apps/{id}/usage"),
        Some(bearer),
        None,
    )
    .await?;

    if !status.is_success() {
        return Ok((status, Json(upstream)));
    }

    let now = bson_now();
    let rooms: Collection<Document> = state.db.collection("rooms");
    let presence: Collection<Document> = state.db.collection("presence");
    let scores: Collection<Document> = state.db.collection("scores");
    let messages: Collection<Document> = state.db.collection("messages");
    let room_hooks: Collection<Document> = state.db.collection("room_hooks");

    let open_rooms = rooms
        .count_documents(doc! {
            "appId": &id,
            "status": { "$in": ["open", "playing"] },
            "expiresAt": { "$gt": now },
        })
        .await
        .unwrap_or(0);

    let online_players = presence
        .count_documents(doc! {
            "appId": &id,
            "expiresAt": { "$gt": now },
        })
        .await
        .unwrap_or(0);

    let ranked_scores = scores
        .count_documents(doc! { "appId": &id })
        .await
        .unwrap_or(0);

    let chat_messages = messages
        .count_documents(doc! { "appId": &id })
        .await
        .unwrap_or(0);

    let active_hooks = room_hooks
        .count_documents(doc! { "appId": &id })
        .await
        .unwrap_or(0);

    let durable = upstream.get("data").cloned().unwrap_or(upstream);

    Ok((
        StatusCode::OK,
        Json(json!({
            "data": {
                "durable": durable,
                "live": {
                    "openRooms": open_rooms,
                    "onlinePlayers": online_players,
                    "rankedScores": ranked_scores,
                    "chatMessages": chat_messages,
                    "activeHooks": active_hooks,
                }
            }
        })),
    ))
}

pub async fn get_studio_wasm_templates() -> Json<Value> {
    Json(json!({ "data": wasm::builtin_templates() }))
}

pub(crate) async fn verify_builder_owns_app(
    state: &AppState,
    headers: &HeaderMap,
    app_id: &str,
) -> Result<(), (StatusCode, Json<Value>)> {
    if let Err(e) = validate_resource_id(app_id) {
        return Err((
            e.status,
            Json(json!({ "code": e.code, "error": e.message })),
        ));
    }
    let bearer = match extract_bearer(headers) {
        Ok(b) => b,
        Err(e) => {
            return Err((
                e.status,
                Json(json!({ "code": e.code, "error": e.message })),
            ));
        }
    };
    let (status, payload) = match relay_mstash(
        state,
        Method::GET,
        &format!("/v1/builder/apps/{app_id}/usage"),
        Some(bearer),
        None,
    )
    .await
    {
        Ok(res) => res,
        Err(e) => {
            return Err((
                e.status,
                Json(json!({ "code": e.code, "error": e.message })),
            ));
        }
    };
    if !status.is_success() {
        return Err((status, payload));
    }
    Ok(())
}

#[derive(Deserialize)]
pub struct BoardWriterReq {
    writer: String,
}

pub async fn put_studio_board_writer(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((id, board)): Path<(String, String)>,
    Json(req): Json<BoardWriterReq>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let cfg = boards::set_board_writer(&state, &id, &board, &req.writer).await?;
    Ok((StatusCode::OK, Json(json!({ "data": cfg }))))
}

pub async fn get_studio_functions(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let list = functions::list(&state, &id).await?;
    Ok((StatusCode::OK, Json(json!({ "data": list }))))
}

pub async fn put_studio_function(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((id, name)): Path<(String, String)>,
    Json(req): Json<functions::DeployReq>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let saved = functions::deploy(&state, &id, &name, req.source, req.access).await?;
    Ok((StatusCode::OK, Json(json!({ "data": saved }))))
}

pub async fn delete_studio_function(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((id, name)): Path<(String, String)>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let deleted = functions::remove(&state, &id, &name).await?;
    Ok((StatusCode::OK, Json(json!({ "deleted": deleted }))))
}

pub async fn post_studio_run_function(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((id, name)): Path<(String, String)>,
    Json(req): Json<functions::StudioRunReq>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let out = functions::studio_run(&state, &id, &name, req).await?;
    Ok((StatusCode::OK, Json(json!({ "data": out }))))
}

pub async fn post_studio_fn_query(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<functions::StudioQueryReq>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let out = functions::studio_query(&state, &id, req).await?;
    Ok((StatusCode::OK, Json(json!({ "data": out }))))
}

pub async fn get_studio_fn_collections(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let out = functions::studio_collections(&state, &id).await?;
    Ok((StatusCode::OK, Json(json!({ "data": out }))))
}

#[derive(Deserialize)]
pub struct FunctionLogsQuery {
    name: Option<String>,
}

pub async fn get_studio_function_logs(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(q): Query<FunctionLogsQuery>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let logs = functions::recent_logs(&state, &id, q.name.as_deref()).await?;
    Ok((StatusCode::OK, Json(json!({ "data": logs }))))
}

pub async fn get_studio_app_rules(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let list = rules::list_internal(&state, &id).await?;
    Ok((StatusCode::OK, Json(json!({ "data": list }))))
}

pub async fn put_studio_app_rules(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((id, mode)): Path<(String, String)>,
    Json(req): Json<rules::PutRulesReq>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let saved = rules::upsert_internal(&state, &id, &mode, req.rules).await?;
    Ok((StatusCode::OK, Json(json!({ "data": saved }))))
}

pub async fn delete_studio_app_rules(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((id, mode)): Path<(String, String)>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let deleted = rules::delete_internal(&state, &id, &mode).await?;
    Ok((StatusCode::OK, Json(json!({ "deleted": deleted }))))
}

pub async fn post_studio_simulate_rules(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(req): Json<rules::SimulateReq>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let sim = rules::simulate_internal(&state, &id, req).await?;
    Ok((StatusCode::OK, Json(json!({ "data": sim }))))
}

pub async fn get_studio_app_hooks(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let hooks = wasm::list_app_hooks_internal(&state, &id).await?;
    Ok((StatusCode::OK, Json(json!({ "data": hooks }))))
}

pub async fn put_studio_app_hook(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((id, mode)): Path<(String, String)>,
    Json(req): Json<UpsertHookReq>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let saved = wasm::upsert_mode_hook_internal(&state, &id, &mode, req).await?;
    Ok((StatusCode::OK, Json(json!({ "data": saved }))))
}

pub async fn delete_studio_app_hook(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((id, mode)): Path<(String, String)>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let deleted = wasm::delete_mode_hook_internal(&state, &id, &mode).await?;
    Ok((StatusCode::OK, Json(json!({ "deleted": deleted }))))
}

pub async fn post_studio_simulate_hook(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((id, mode)): Path<(String, String)>,
    Json(req): Json<SimulateHookReq>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &id).await {
        return Ok(resp);
    }
    let sim = wasm::simulate_hook_internal(&state, &id, &mode, req).await?;
    Ok((StatusCode::OK, Json(json!({ "data": sim }))))
}

fn extract_bearer(headers: &HeaderMap) -> Result<&str, ApiError> {
    headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| ApiError::unauthorized("Missing builder Authorization bearer token"))
}

fn validate_resource_id(id: &str) -> Result<(), ApiError> {
    if id.is_empty()
        || id.len() > 64
        || !id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(ApiError::bad_request("Invalid application identifier"));
    }
    Ok(())
}

pub(crate) fn is_valid_app_key(pk: &str) -> bool {
    pk.starts_with("pk_")
        && pk.len() >= 6
        && pk.len() <= 80
        && pk
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

fn infer_origin(headers: &HeaderMap, fallback_port: u16) -> String {
    let proto = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(',').next())
        .map(str::trim)
        .filter(|p| *p == "http" || *p == "https")
        .unwrap_or("http");

    if let Some(host) = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|h| !h.is_empty() && h.len() <= 120)
    {
        return format!("{proto}://{host}");
    }
    format!("http://localhost:{fallback_port}")
}

async fn relay_mstash(
    state: &AppState,
    method: Method,
    upstream_path: &str,
    bearer: Option<&str>,
    body: Option<Value>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let url = format!("{}{}", state.cfg.mstash_api_url, upstream_path);
    let mut req = state.http.request(method, &url).timeout(UPSTREAM_TIMEOUT);

    if let Some(token) = bearer {
        req = req.bearer_auth(token);
    }
    if let Some(json_body) = body {
        req = req.json(&json_body);
    }

    let resp = req.send().await.map_err(|e| {
        ApiError::new(
            StatusCode::BAD_GATEWAY,
            "studio_upstream_error",
            format!("Could not reach m-stash control plane: {e}"),
        )
    })?;

    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    let payload = if text.trim().is_empty() {
        json!({ "ok": status.is_success() })
    } else {
        serde_json::from_str::<Value>(&text).unwrap_or_else(|_| json!({ "error": text }))
    };

    Ok((status, Json(payload)))
}

pub fn render_integration_markdown(
    game_name: &str,
    app_pk: &str,
    mstash_url: &str,
    mdash_url: &str,
) -> String {
    format!(
        r#"# {game_name} — m-dash + m-stash Integration Guide

Paste this file into your AI coding assistant (Cursor, GitHub Copilot, Claude Code) or drop it in your repo root and ask it to build your game.

- **m-stash** (`{mstash_url}`) handles player sign-up, login, and durable ownership-scoped saves.
- **m-dash** (`{mdash_url}`) handles live multiplayer rooms, quick-match, leaderboards, chat, presence, player profiles (display name + generated avatar), and WebRTC signaling.
- **Publishable Game Key (safe in browser code):** `{app_pk}`

## 1. One-Tag Browser Setup (No Build Step Required)

Add this single `<script>` tag to any HTML page:

```html
<script src="{mdash_url}/mdash-embed.js" data-app-key="{app_pk}" data-persist="session"></script>
```

It synchronously initializes **both** framework-neutral globals for this game:
- `window.mStash` — player auth + durable personal/shared records
- `window.mDash` — real-time rooms, matchmaking, leaderboards, chat, and presence (automatically wired to `window.mStash`'s session)

### TypeScript, React, & Vue (Same Single Client — No Separate SDK Needed)

Drop `{mdash_url}/mdash.d.ts` into `src/mdash.d.ts` (`curl -fsSL {mdash_url}/mdash.d.ts -o src/mdash.d.ts`). It declares typed `window.mStash` and `window.mDash` globals out of the box:
- **React:** Call `window.mDash.rooms.quickMatch<GameState>(...)` inside `useEffect`, subscribe via `const unsub = room.on("state", ...)`, and return `() => {{ unsub(); room.leave(); }}` on unmount.
- **Vue:** Use `ref` + `onMounted` / `onUnmounted` against `window.mStash` and `window.mDash`.

### Bundler / ES Module Alternative (Deno, Node 18+, SSR)

```js
import {{ createClient }} from "{mstash_url}/mstash.js";
import {{ createDash }} from "{mdash_url}/mdash.js";

const stash = createClient({{ api: "{mstash_url}", app: "{app_pk}" }});
const dash = createDash({{ url: "{mdash_url}", app: "{app_pk}", stash }});
```

## 2. Players, Auth & Durable Saves

- **Guests in one line:** `const me = await mDash.auth.guest()` resumes this tab's player or creates a guest and returns their profile (`userId`, `username`, `displayName`, `avatar`). Key game state by `me.userId`; never store identity yourself. `mDash.auth.me()` re-reads it, `mDash.auth.signOut()` ends it.
- **Two players in one tab:** pages loaded with `?mdash_player=N` (Studio's 👥 2-Player Preview) get a separate player per N. When `mDash.player` is set, call `mDash.auth.guest()` on load instead of showing a sign-in screen.
- **Show players safely:** `mDash.ui.playerTag(player)` returns an avatar + name element (text, never HTML); `mDash.ui.avatar(player, size)` returns just the image.
- **Drop-in lobby (recommended):** `const lobby = mDash.ui.lobby(el, {{ title, mode, maxPlayers, rules, writePolicy, initialState, solo, onEnter(room) {{ …start the game…; return cleanup; }} }})` renders sign-in, the profile editor, solo / quick match / private rooms, join-by-code, and invite links, and follows `?room=` invites. Use `lobby.leave()` / `lobby.again()`, and `mDash.ui.invite(room)` for an invite panel in private rooms.

Real accounts and saves go through `window.mStash`:

- `await mStash.signup({{ email, password, username }})` → `{{ token, user, namespace }}` (password 12–72 chars; username 3–32 lowercase letters, digits, `-` or `_`).
- `await mStash.login({{ email, password }})`, `mStash.logout()`, `mStash.token` (`null` when signed out).
- `await mStash.me.create(type, {{ slug, title, visibility: "private", data }})`, `.get(type, slug)`, `.update(type, slug, record)`, `.list(type)`, `.increment(type, slug, field, by)`, `.remove(type, slug)`.
- `mStash.shared.*` — app-wide config/catalogs (any signed-in player reads; only the game's owner admin or server `sk_` writes).
- `mStash.public.list(type)`, `.get(type, slug)`, `.user(username, type, slug?)` — anonymous public reads.

## 3. Live Multiplayer & Leaderboards (`window.mDash`)

### Ranked Leaderboards
- `await mDash.boards.submit("weekly", 1840, {{ character: "nova" }})` → `{{ entry, rank, improved }}`
- `await mDash.boards.top("weekly", {{ period: "current", limit: 20 }})` → `{{ board, period, entries }}`
- `await mDash.boards.me("weekly")` → `{{ entry, rank, totalEntries }}`
- `await mDash.boards.around("weekly", {{ radius: 5 }})` → `{{ entries }}`

### Game Rules That Run Inside MongoDB (cheat-proof, no game server)

For competitive games, put the rules in a JSON **rulebook**. Every move is one `room.act(...)`; MongoDB checks it and writes the next state in a single atomic update, so no browser (not even whoever opened the room) decides anything.

```js
// Built-in rulebooks need zero setup: "tic-tac-toe", "sealed-rps", "blackjack", "dice-race".
mDash.ui.lobby(el, {{
  mode: "blackjack", maxPlayers: 4, solo: true,
  rules: "blackjack",
  onEnter(room) {{
    const stop = room.sync(() => render(room.state)); // the shoe and hole card never arrive
    hitBtn.onclick = () => room.act("hit").catch((err) => say(err.message)); // e.g. "Wait for your turn"
    return stop;
  }},
}});
```

Your own game: deploy a rulebook to a room mode in **m-dash Studio → 📜 Game Rules** (or `PUT /v1/rooms/modes/{{mode}}/rules` with an admin token). Every new room in that mode follows it, and redeploys apply to live rooms immediately.

```json
{{
  "seats": 2,
  "state": {{ "board": [0,0,0,0,0,0,0,0,0], "turn": 0 }},
  "actions": {{
    "move": {{
      "params": {{ "cell": {{ "type": "int", "min": 0, "max": 8 }} }},
      "require": [
        {{ "if": {{ "$eq": ["$state.turn", "$$seat"] }}, "else": "Not your turn" }},
        {{ "if": {{ "$eq": [{{ "$arrayElemAt": ["$state.board", "$$action.cell"] }}, 0] }}, "else": "Taken" }}
      ],
      "set": {{
        "board": {{ "$setAt": ["$state.board", "$$action.cell", {{ "$add": ["$$seat", 1] }}] }},
        "turn": {{ "$subtract": [1, "$state.turn"] }}
      }}
    }}
  }}
}}
```

- Expressions are MongoDB aggregation expressions over `$state` (and `$members`). Variables: `$$me` (uid), `$$seat` (your seat; seats never shift when someone leaves), `$$seats` (uid per seat), `$$players` (filled seats), `$$action` (validated params). In the page, `room.seats` and `room.mySeat` match them. Helpers: `$setAt`, `$setKey`, `$getKey`, `$roll`, `$shuffle` (MongoDB's `$rand`), `$lineWinner`, `$call` (your `define`s). `after` steps run after every action, and an optional `status` expression can mark the room `playing` or `closed`.
- `state.secret` is never sent to any player; `state.private[uid]` only to that player. Rejected moves throw with the rule's message (`err.code === "rule_rejected"`).
- In rules rooms, state writes, the vault, and host intents are refused: `room.act` is the only way in.

### Server Functions (rewards, shops, inventories, result checks)

Logic outside a room runs as a **server function**: one JavaScript file deployed in **m-dash Studio → ⚡ Functions** (or `PUT /v1/fn/{{name}}` with an admin token), called from the game with one line:

```js
// functions/dailyReward.js — runs on m-dash, sandboxed, with the caller verified
export default async function ({{ user, args, db, rooms, boards, ai, log }}) {{
  const today = new Date().toISOString().slice(0, 10);
  const wallet = await db.collection("wallets").findOneAndUpdate(
    {{ _id: user.id, lastClaim: {{ $ne: today }} }},
    {{ $inc: {{ coins: 50 }}, $set: {{ lastClaim: today }} }},
    {{ upsert: true }},
  );
  return {{ coins: wallet.coins }};
}}

// In the game
const {{ coins }} = await mDash.fn("dailyReward");   // a second claim the same day rejects: err.code === "duplicate_key"
```

- `db.collection(name)` is this game's own data: `findOne`, `find`, `countDocuments`, `insertOne`, `updateOne`, `updateMany`, `findOneAndUpdate`, `deleteOne`, `deleteMany` with ordinary MongoDB filters and update operators (no `$where`, `$expr`, or pipelines). Documents ≤ 16 KB; put conditions in the filter so each write is atomic.
- `rooms.get(code)` reads a room in this game (including hidden state, so return only what the player should see); `boards.submit(board, score, {{ meta, for }})` posts as a trusted server write, so `writer: "server"` boards accept it.
- `ai.ask(prompt, {{ system, schema }})` is `mDash.ai.ask` on the server: keep answers (trivia, a judge's verdict) in `db` and return only what the player may see. At most 2 per call; the wait doesn't count against the time limit; throws `ai_disabled` without a model key, so keep a fallback.
- `players.addXp(userId, amount)` puts XP on a player's card (MongoDB recomputes `level`; the drop-in profile chip pops "+N XP" live); `players.get(userId)` reads a card. Players can't set XP themselves.
- `export const on = "room.end"` (or `"board.best"`, or both in an array) makes a function run by itself when a rules game ends or a player beats their best; nobody calls it. `ctx.event` has `players`, `winners` (MongoDB decided them), `room`, and a unique `id`. `board.best` fires only for `writer: "server"` boards (scores a function checked). Delivery is at least once (retried on failure); `players.addXp` pays each award once, and `event.id` makes a good `_id` for your own one-time writes. The `awardXp` template gives every game XP with no page code.
- Throw `new Error("message")` (optionally with `e.code = "…"`) to refuse a call: the game gets `err.message` and `err.code`. Limits per call: 2 s, 32 MB, 50 ctx calls, no network, timers, or imports.
- Full guide: FUNCTIONS.md in the m-dash repo.

### Rooms, Matchmaking, Blind Vault & Host Authority (browser-JS games)
```js
// 1. Join/create a room and let `room.sync()` handle subscribe -> snapshot -> resync:
const room = await mDash.rooms.quickMatch({{
  mode: "duel",
  maxPlayers: 2,
  writePolicy: "host", // or "any" for co-op/party
  initialState: {{ turn: 0, phase: "ready" }},
}});

const stopSync = room.sync((r) => renderGame(r.state, r.stateVersion));
await stopSync.ready;
room.on("chat", (msg) => renderChat(msg));

// 2. Co-op / party (`writePolicy: "any"`): automatic CAS merge-and-retry:
await room.update((draft) => ({{ ...draft, score: (draft.score || 0) + 1 }}));

// 3. Listen-server (`writePolicy: "host"`): run game rules + AI dealer in host JS,
//    while non-hosts send intents via `room.dispatch(action)`:
const stopHost = room.host(async (action, {{ state, callerId, callerSeat, reject }}) => {{
  if (action.type === "deal") {{
    // Shuffled deck + hidden hole card live in MongoDB Vault—blind even to the host's DevTools!
    await room.vault.run([
      {{ op: "shuffle", deck: "shoe" }},
      {{ op: "deal", deck: "shoe", to: "*", count: 2, key: "hand" }},
      {{ op: "drawHidden", deck: "shoe", key: "dealerHole", count: 1 }},
      {{ op: "patch", set: {{ phase: "playing" }} }},
    ]);
  }}
  if (action.type === "reveal") {{
    await room.deck.reveal("dealerHole", {{ to: "dealer.cards", append: true }});
  }}
}});

// Any player (or solo host) triggers host logic with:
await room.dispatch({{ type: "deal" }});
await room.seal("secretPick", "rock");                  // any member seals a pick in Blind Vault
await room.revealSealed("secretPick", {{ to: "picks" }}); // host reveals everyone's sealed picks
await room.roll({{ sides: 6, count: 2, to: "dice" }});   // server-side fair dice
```

- **Server-Blind Vault (`room.vault`, `room.deck`, `room.seal`, `room.roll`):** Decks, face-down hole cards, and sealed picks live in `rooms.vault` on MongoDB and are **never sent to any browser (not even the host)**. Use them for Blackjack, Poker, Sealed RPS, dice, or hidden roles without writing a single line of WASM.
- **Hidden information:** `state.private[uid]` is delivered only to that player (`room.deck.deal` and `room.seal` write there automatically). In `any` rooms, a player's state write can only change public keys and their own `private[uid]`.
- **Host trust:** in `host` rooms the host's tab runs the rules, so a host could bend them. When that matters (ranked play with strangers), use a rulebook instead. For logic aggregation expressions can't express, a sandboxed WASM referee (`writePolicy: "wasm"`, **Studio → Advanced: WASM**) also takes moves via `room.act`.
- **Host-run rules survive the host:** every player calls `room.host(rules)` with the same handler; `room.dispatch(action)` queues the action on the server and resolves with the handler's result. If the host's tab vanishes, the next player becomes host automatically (`room.on("host.changed", ({{ previousHostId }}) => …)` to resume a stalled turn) and works through the queue.
- **Invite links:** `room.pinInvite()` puts `?room=CODE` in the address bar, `room.inviteUrl()` returns the link to share, and on load `await mDash.rooms.joinInvite()` follows an invite (or returns `null`). `room.leave()` clears it.
- **Bots vs. language AI:** computer opponents and dealers are rules (the `blackjack` rulebook plays its own dealer) or plain JS in `room.host(...)`, and need no AI service. For words (trivia, judging, NPC lines) use `const {{ text, json }} = await mDash.ai.ask(prompt, {{ system, schema }})`; the model key stays on the server, calls are capped per player and per game, and it can fail with `err.code` `ai_disabled` / `ai_quota`, so always keep a local fallback.
- Also available: `mDash.rooms.create({{ mode, visibility, maxPlayers, rules, writePolicy, state }})`, `mDash.rooms.join(code)`, `mDash.rooms.list(mode)`, `mDash.rooms.get(code)`, `room.chat("gg!")`, `room.leave()`.
- Complete single-file examples: m-dash Studio → Starter Games (Blackjack, Tic-Tac-Toe, and Sealed RPS on built-in rules; Reaction Rush on browser JS).
- Global/lobby chat: `await mDash.chat.send("global", "anyone up for a match?")`, `await mDash.chat.history("global", 50)`.
- Presence: `await mDash.presence.set("in_game", room.code, {{ map: "vice-bay" }})`.
- SSE fallback (when WebSockets are blocked): `const feed = await mDash.live(["board:weekly", "global"])`.

### Player Profiles & Generated Avatars
Every player has a card in this game: an unchangeable `username` (their m-stash handle), a `displayName` they choose, a generated `avatar`, and an optional `bio`. Room members, leaderboard entries, and presence carry `displayName` + `avatar`; chat messages carry `senderDisplayName` + `senderAvatar` as they were when sent.
- `await mDash.profile.me()`, `await mDash.profile.update({{ displayName: "Ace", avatar: mDash.avatars.random() }})` (1–24 characters; `null` resets a field). Rooms, presence, and leaderboard rows update live for everyone.
- `await mDash.profile.get({{ usernames: ["ace"] }})` (or `{{ ids: [...] }}`), and `await mDash.profile.watch((card) => …)` for every change in this game.
- Avatars are codes like `"orbit:3f9a1c2b"`, drawn locally: `img.src = mDash.avatars.url(mDash.avatars.of(member), 64)`. `mDash.avatars.random(style?)` makes a new one for a "shuffle" button; styles are `pixels`, `rings`, `orbit`, `bauhaus`. Never use image URLs for avatars.

## 4. Rules (Do Not Break)

1. **Never put a secret key (`sk_…`) in browser code.** Only `{app_pk}` belongs in the client.
2. **Never pass client-invented `userId`s.** Both `m-stash` and `m-dash` derive `uid` and `appId` strictly from the verified bearer token.
3. **Always add your game's exact browser origin** (e.g. `http://localhost:5173` and your production URL) under **Origins & Access** in m-dash Studio so browser logins succeed.
4. **Show players by `displayName` + avatar, but key game state by `userId` or `username`.** Display names change; handles and ids don't. Insert names with `textContent`, never `innerHTML`.
5. **Keep >2 Hz physics/positions off the database:** use `room.signal(peerUid, payload)` to negotiate a WebRTC DataChannel for 30–60 Hz action frames, and use `room.setState` + `mDash.boards.submit` for authoritative checkpoints and match results.
"#
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_app_ids_and_keys() {
        assert!(validate_resource_id("6749a0b1c2d3e4f5a6b7c8d9").is_ok());
        assert!(validate_resource_id("../admin").is_err());
        assert!(validate_resource_id("bad/path").is_err());
        assert!(is_valid_app_key("pk_vFt4yyBFkungj87c0qbLADJzAyM2-Obi"));
        assert!(!is_valid_app_key("sk_secret_should_fail"));
        assert!(!is_valid_app_key("pk_bad space"));
    }

    #[test]
    fn renders_tailored_integration_markdown() {
        let md = render_integration_markdown(
            "Miami Drift",
            "pk_test_12345",
            "https://m-stash.com",
            "https://dash.example.com",
        );
        assert!(md.contains("# Miami Drift"));
        assert!(
            md.contains(
                r#"<script src="https://dash.example.com/mdash-embed.js" data-app-key="pk_test_12345" data-persist="session"></script>"#
            )
        );
        assert!(md.contains("window.mStash"));
        assert!(md.contains("window.mDash"));
        assert!(md.contains("mDash.profile.update({ displayName"));
        assert!(
            md.contains("await mDash.auth.guest()")
                && md.contains("mDash.ai.ask(prompt, { system, schema })")
        );
        assert!(md.contains("mDash.ui.lobby(el, {") && md.contains("room.on(\"host.changed\""));
    }
}
