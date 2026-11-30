//! Temporary game hosting. A builder deploys a single HTML file per name; it is
//! served at its own origin, `https://{id}.play.example.com/` (from the
//! `MDASH_SITES_URL` wildcard), and expires 5 days after its last deploy.
//!
//! Hosted pages run untrusted creator code, so isolation comes from the browser:
//! - Every site is its own origin, so one game can never read another game's
//!   storage (and with it, that game's player tokens).
//! - The sites zone serves hosted games and nothing else, so creator code never
//!   shares an origin with Studio.
//! - Every page carries a strict CSP + sandbox (see `hosted_page_csp`).

use std::time::Duration;

use axum::{
    Json,
    extract::{Path, Request, State},
    http::{HeaderMap, HeaderValue, Method, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use bson::{Document, doc};
use futures_util::StreamExt;
use mongodb::{
    Collection,
    options::{FindOneAndUpdateOptions, ReturnDocument},
};
use rand::Rng;
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    config::{AppState, SITE_ID_LEN, bson_after, bson_now, url_origin},
    error::ApiError,
    studio::verify_builder_owns_app,
    vibe_audit,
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
        .sites
        .as_ref()
        .map(|pattern| format!("{}/", pattern.origin_for(id)))
}

/// A fresh site id: one DNS label, so it works as a subdomain on any host.
fn new_site_id() -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut rng = rand::thread_rng();
    (0..SITE_ID_LEN)
        .map(|_| ALPHABET[rng.gen_range(0..ALPHABET.len())] as char)
        .collect()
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
        "Game hosting is off. Set MDASH_PUBLIC_URL to this m-dash's address and MDASH_SITES_URL to a wildcard (https://*.play.example.com) that points at it.",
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
        "sitesPattern": state.cfg.sites.as_ref().map(ToString::to_string),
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
    // Uploaded HTML gets the same security rules as AI-generated games. The
    // contract rules (room-mode namespace and so on) apply only to generated games.
    let findings = vibe_audit::audit(&req.html);
    let blocked: Vec<&vibe_audit::Finding> = vibe_audit::blockers(&findings)
        .filter(|f| f.category == "security")
        .collect();
    if !blocked.is_empty() {
        let details: Vec<&str> = blocked.iter().map(|f| f.detail.as_str()).collect();
        return Err(ApiError::new(
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsafe_html",
            format!("Blocked by security checks: {}", details.join("; ")),
        )
        .with_data(json!({ "findings": blocked })));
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
    let id = new_site_id();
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

/// A hosted game, served at the root of its own origin.
async fn serve_site(state: &AppState, id: &str) -> Response {
    let found = if id.is_empty() {
        None
    } else {
        sites_coll(state)
            .find_one(doc! { "_id": id, "expiresAt": { "$gt": bson_now() } })
            .await
            .ok()
            .flatten()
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
    match hosted_page_csp(state).and_then(|csp| HeaderValue::from_str(&csp).ok()) {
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

/// Routes every request by `Host`. Inside the sites zone, a site's origin
/// serves exactly that site at `/` (plus health probes) and nothing else: no
/// Studio, no API. Outside the zone, requests reach the normal router, which
/// never serves hosted HTML.
pub async fn sites_origin_guard(
    State(state): State<AppState>,
    req: Request,
    next: Next,
) -> Response {
    let Some(pattern) = &state.cfg.sites else {
        return next.run(req).await;
    };
    let site = req
        .headers()
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .and_then(|host| pattern.site_in_host(host));
    let path = req.uri().path();
    match site {
        None => next.run(req).await,
        Some(_) if matches!(path, "/healthz" | "/readyz") => next.run(req).await,
        Some(id) if path == "/" && matches!(*req.method(), Method::GET | Method::HEAD) => {
            serve_site(&state, &id).await
        }
        Some(_) => (StatusCode::NOT_FOUND, "Not found").into_response(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn site_ids_are_single_dns_labels() {
        let id = new_site_id();
        assert_eq!(id.len(), SITE_ID_LEN);
        assert!(
            id.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        );
    }

    #[test]
    fn site_names_are_url_safe() {
        assert!(valid_site_name("tic-tac-toe"));
        assert!(!valid_site_name(""));
        assert!(!valid_site_name("Tic"));
        assert!(!valid_site_name("../etc"));
        assert!(!valid_site_name(&"a".repeat(41)));
    }
}
