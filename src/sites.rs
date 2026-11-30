//! Temporary game hosting. A builder deploys a single HTML file per name; it is
//! served at `{MDASH_SITES_URL}/s/{id}` and expires 5 days after its last
//! deploy. Hosted pages run untrusted creator code, so they are only ever
//! served from the separate sites origin: they can never read Studio's session
//! or call Studio APIs with a builder's credentials.

use std::time::Duration;

use axum::{
    Json,
    extract::{Path, Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Redirect, Response},
};
use bson::{Document, doc};
use futures_util::StreamExt;
use mongodb::{
    Collection,
    options::{FindOneAndUpdateOptions, ReturnDocument},
};
use rand::{Rng, distributions::Alphanumeric};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    config::{AppState, bson_after, bson_now, url_origin},
    error::ApiError,
    studio::verify_builder_owns_app,
};

pub const SITES: &str = "sites";
pub const SITE_TTL: Duration = Duration::from_secs(5 * 24 * 3600);
pub const MAX_SITES_PER_APP: u64 = 5;
pub const MAX_SITE_BYTES: usize = 192 * 1024;

fn sites_coll(state: &AppState) -> Collection<Document> {
    state.db.collection(SITES)
}

fn site_url(state: &AppState, id: &str) -> Option<String> {
    state
        .cfg
        .sites_url
        .as_ref()
        .map(|base| format!("{base}/s/{id}"))
}

fn valid_site_name(name: &str) -> bool {
    (1..=40).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn hosting_disabled() -> ApiError {
    ApiError::new(
        StatusCode::SERVICE_UNAVAILABLE,
        "hosting_disabled",
        "Game hosting is off. Set MDASH_PUBLIC_URL to this m-dash's address and MDASH_SITES_URL to a second origin that points at it.",
    )
}

/// Browser-enforced policy for hosted pages. Whatever the HTML contains, it can
/// only load the embed from this m-dash, only talk to this m-dash and m-stash,
/// cannot eval, cannot open popups or navigate the page that embeds it, and
/// cannot frame, post forms to, or pull images from anywhere else.
fn hosted_page_csp(state: &AppState) -> Option<String> {
    let dash = url_origin(state.cfg.public_url.as_deref()?)?;
    let dash_ws = dash.replacen("http", "ws", 1);
    let stash = url_origin(&state.cfg.mstash_public_url)?;
    Some(format!(
        "default-src 'none'; script-src 'unsafe-inline' {dash}; style-src 'unsafe-inline'; \
         img-src data: blob:; media-src data: blob:; font-src data:; \
         connect-src {dash} {dash_ws} {stash}; base-uri 'none'; form-action 'none'; \
         frame-src 'none'; object-src 'none'; worker-src 'none'; manifest-src 'none'; \
         sandbox allow-scripts allow-same-origin allow-forms allow-modals allow-pointer-lock"
    ))
}

pub fn site_summary(state: &AppState, doc: &Document) -> Value {
    let id = doc.get_str("_id").unwrap_or_default();
    json!({
        "id": id,
        "name": doc.get_str("name").unwrap_or_default(),
        "url": site_url(state, id),
        "bytes": doc.get_i64("bytes").unwrap_or(0),
        "updatedAt": doc.get_datetime("updatedAt").ok().map(|d| d.timestamp_millis()),
        "expiresAt": doc.get_datetime("expiresAt").ok().map(|d| d.timestamp_millis()),
    })
}

fn limits(state: &AppState) -> Value {
    json!({
        "enabled": state.cfg.hosting_enabled(),
        "sitesUrl": state.cfg.sites_url,
        "maxSites": MAX_SITES_PER_APP,
        "maxBytes": MAX_SITE_BYTES,
        "ttlHours": SITE_TTL.as_secs() / 3600,
    })
}

pub async fn get_studio_sites(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(app_id): Path<String>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &app_id).await {
        return Ok(resp);
    }
    let mut cursor = sites_coll(&state)
        .find(doc! { "appId": &app_id, "expiresAt": { "$gt": bson_now() } })
        .projection(doc! { "html": 0 })
        .sort(doc! { "updatedAt": -1 })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    let mut sites = Vec::new();
    while let Some(Ok(doc)) = cursor.next().await {
        sites.push(site_summary(&state, &doc));
    }
    Ok((
        StatusCode::OK,
        Json(json!({ "data": sites, "limits": limits(&state) })),
    ))
}

#[derive(Deserialize)]
pub struct DeploySiteReq {
    html: String,
}

/// Deploys (or redeploys) `name`. Redeploying keeps the URL and restarts the 5-day clock.
pub async fn put_studio_site(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((app_id, name)): Path<(String, String)>,
    Json(req): Json<DeploySiteReq>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &app_id).await {
        return Ok(resp);
    }
    let saved = upsert_site(&state, &app_id, &name, &req.html).await?;
    Ok((
        StatusCode::OK,
        Json(json!({ "data": site_summary(&state, &saved), "limits": limits(&state) })),
    ))
}

/// Deploys (or redeploys) `name` for `app_id`, enforcing every hosting cap.
pub async fn upsert_site(
    state: &AppState,
    app_id: &str,
    name: &str,
    html: &str,
) -> Result<Document, ApiError> {
    if !state.cfg.hosting_enabled() {
        return Err(hosting_disabled());
    }
    if !valid_site_name(name) {
        return Err(ApiError::bad_request(
            "Site name must be 1–40 lowercase letters, digits, or hyphens",
        ));
    }
    if html.trim().is_empty() || html.len() > MAX_SITE_BYTES {
        return Err(ApiError::bad_request(format!(
            "HTML must be between 1 byte and {} KB",
            MAX_SITE_BYTES / 1024
        )));
    }

    let coll = sites_coll(state);
    let live = doc! { "appId": app_id, "expiresAt": { "$gt": bson_now() } };
    let exists = coll
        .count_documents(doc! { "appId": app_id, "name": name })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        > 0;
    if !exists
        && coll
            .count_documents(live)
            .await
            .map_err(|e| ApiError::internal(e.to_string()))?
            >= MAX_SITES_PER_APP
    {
        return Err(ApiError::conflict(
            "site_limit",
            format!("Each game can host {MAX_SITES_PER_APP} sites; delete one first"),
            json!({ "maxSites": MAX_SITES_PER_APP }),
        ));
    }

    let now = bson_now();
    let id: String = rand::thread_rng()
        .sample_iter(&Alphanumeric)
        .take(12)
        .map(char::from)
        .collect();
    let saved = coll
        .find_one_and_update(
            doc! { "appId": app_id, "name": name },
            doc! {
                "$set": {
                    "html": html,
                    "bytes": html.len() as i64,
                    "updatedAt": now,
                    "expiresAt": bson_after(SITE_TTL),
                },
                "$setOnInsert": { "_id": id, "createdAt": now },
            },
        )
        .with_options(
            FindOneAndUpdateOptions::builder()
                .upsert(true)
                .projection(doc! { "html": 0 })
                .return_document(ReturnDocument::After)
                .build(),
        )
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?
        .ok_or_else(|| ApiError::internal("Site deploy failed"))?;

    Ok(saved)
}

pub async fn delete_studio_site(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((app_id, name)): Path<(String, String)>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if let Err(resp) = verify_builder_owns_app(&state, &headers, &app_id).await {
        return Ok(resp);
    }
    let res = sites_coll(&state)
        .delete_one(doc! { "appId": &app_id, "name": &name })
        .await
        .map_err(|e| ApiError::internal(e.to_string()))?;
    Ok((
        StatusCode::OK,
        Json(json!({ "deleted": res.deleted_count > 0 })),
    ))
}

/// `GET /s/{id}`: a hosted game, served only on the sites origin.
pub async fn get_site(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let found = if id.len() == 12 && id.bytes().all(|b| b.is_ascii_alphanumeric()) {
        sites_coll(&state)
            .find_one(doc! { "_id": &id, "expiresAt": { "$gt": bson_now() } })
            .await
            .ok()
            .flatten()
    } else {
        None
    };
    let (status, html) = match found.as_ref().and_then(|d| d.get_str("html").ok()) {
        Some(html) => (StatusCode::OK, html.to_string()),
        None => (
            StatusCode::NOT_FOUND,
            "<!doctype html><meta charset=\"utf-8\"><title>m-dash</title>\
             <body style=\"background:#07080d;color:#eef1f7;font:16px system-ui;display:grid;place-items:center;min-height:100vh;margin:0\">\
             <p>This game has expired or was removed.</p></body>"
                .to_string(),
        ),
    };
    let mut response = (
        status,
        [
            (
                header::CONTENT_TYPE,
                HeaderValue::from_static("text/html; charset=utf-8"),
            ),
            (header::CACHE_CONTROL, HeaderValue::from_static("no-cache")),
            (
                header::X_CONTENT_TYPE_OPTIONS,
                HeaderValue::from_static("nosniff"),
            ),
            (
                header::REFERRER_POLICY,
                HeaderValue::from_static("no-referrer"),
            ),
        ],
        html,
    )
        .into_response();
    match hosted_page_csp(&state).and_then(|csp| HeaderValue::from_str(&csp).ok()) {
        Some(csp) => {
            response
                .headers_mut()
                .insert(header::CONTENT_SECURITY_POLICY, csp);
            response
        }
        // Without a policy to enforce, hosted code is never served.
        None => (StatusCode::SERVICE_UNAVAILABLE, "Hosting is not configured").into_response(),
    }
}

/// The sites origin serves hosted games and nothing else; the main origin
/// never serves them. That separation is what keeps creator code away from
/// Studio sessions, so it is enforced for every request.
pub async fn sites_origin_guard(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let (Some(sites_url), Some(sites_host)) = (&state.cfg.sites_url, &state.cfg.sites_host) else {
        return next.run(req).await;
    };
    let host = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .map(|h| {
            h.rsplit_once(':')
                .map_or(h, |(name, _)| name)
                .to_ascii_lowercase()
        });
    let on_sites_origin = host.as_deref() == Some(sites_host.as_str());
    let path = req.uri().path();
    if matches!(path, "/healthz" | "/readyz") {
        return next.run(req).await;
    }
    match (on_sites_origin, path.starts_with("/s/")) {
        (true, true) | (false, false) => next.run(req).await,
        (true, false) => (StatusCode::NOT_FOUND, "Not found").into_response(),
        (false, true) => Redirect::permanent(&format!("{sites_url}{path}")).into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn site_names_are_url_safe() {
        assert!(valid_site_name("tic-tac-toe"));
        assert!(!valid_site_name(""));
        assert!(!valid_site_name("Tic"));
        assert!(!valid_site_name("../etc"));
        assert!(!valid_site_name(&"a".repeat(41)));
    }
}
