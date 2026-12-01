use std::{sync::atomic::Ordering, time::Duration};

use axum::{
    extract::FromRequestParts,
    http::{StatusCode, header, request::Parts},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::{
    config::{AppState, now_unix_secs},
    error::ApiError,
    profiles,
};

#[derive(Clone, Debug)]
pub struct CachedAuth {
    pub player: VerifiedPlayer,
    pub expires_at: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct VerifiedPlayer {
    pub app_id: String,
    pub app_pk: String,
    pub uid: String,
    pub role: String,
    pub expires_at: u64,
}

impl VerifiedPlayer {
    pub fn is_privileged(&self) -> bool {
        matches!(
            self.role.as_str(),
            "admin" | "service" | "builder" | "operator"
        )
    }

    pub fn is_expired(&self) -> bool {
        self.expires_at > 0 && now_unix_secs() >= self.expires_at
    }
}

/// Who a player is, according to m-stash.
#[derive(Clone, Debug)]
pub struct Identity {
    /// The m-stash handle (namespace slug); never changes.
    pub username: String,
    pub display_name: String,
    /// False for a stand-in used while m-stash could not be asked. Stand-ins
    /// are never cached and never seed a profile.
    pub verified: bool,
}

/// How a player appears in this game (see `profiles.rs`). Stamped on room
/// members, chat messages, presence leases, and leaderboard rows.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlayerProfile {
    pub username: String,
    pub display_name: String,
    /// A generated-avatar code, `"{style}:{seed}"` (see `avatars.rs`).
    pub avatar: String,
}

pub async fn verify_token_with_mstash(
    state: &AppState,
    app_pk: &str,
    token: &str,
) -> Result<(VerifiedPlayer, Identity), ApiError> {
    if !app_pk.starts_with("pk_") || token.is_empty() {
        return Err(ApiError::unauthorized(
            "Missing or malformed X-M-Stash-App / Bearer token",
        ));
    }

    let mut hasher = Sha256::new();
    hasher.update(app_pk.as_bytes());
    hasher.update(b"\0");
    hasher.update(token.as_bytes());
    let cache_key = hex::encode(hasher.finalize());
    let now = now_unix_secs();

    let cached_hit = if let Some(c) = state.user_auth_cache.get(&cache_key).await {
        Some(c)
    } else {
        state.admin_auth_cache.get(&cache_key).await
    };

    let player = if let Some(entry) = cached_hit.filter(|e| e.expires_at == 0 || now < e.expires_at)
    {
        state.metrics.verify_hits.fetch_add(1, Ordering::Relaxed);
        entry.player
    } else {
        state.metrics.verify_misses.fetch_add(1, Ordering::Relaxed);

        #[derive(Deserialize)]
        struct VerifyResponse {
            active: bool,
            claims: Option<VerifyClaims>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct VerifyClaims {
            uid: String,
            app_id: String,
            role: String,
            #[serde(default)]
            expires_at: u64,
        }

        let resp = state
            .http
            .get(format!("{}/v1/auth/verify", state.cfg.mstash_api_url))
            .header("X-M-Stash-App", app_pk)
            .bearer_auth(token)
            .timeout(Duration::from_secs(3))
            .send()
            .await
            .map_err(|e| {
                ApiError::new(
                    StatusCode::BAD_GATEWAY,
                    "auth_upstream_error",
                    e.to_string(),
                )
            })?;

        if resp.status().is_server_error() {
            return Err(ApiError::new(
                StatusCode::BAD_GATEWAY,
                "auth_upstream_error",
                format!("m-stash verify returned {}", resp.status()),
            ));
        }

        if !resp.status().is_success() {
            return Err(ApiError::unauthorized("Credentials rejected by m-stash"));
        }

        let payload: VerifyResponse = resp.json().await.map_err(|_| {
            ApiError::new(
                StatusCode::BAD_GATEWAY,
                "auth_invalid_json",
                "Invalid verify response",
            )
        })?;

        let claims = payload
            .claims
            .filter(|_| payload.active)
            .ok_or_else(|| ApiError::unauthorized("Token is inactive"))?;

        if claims.expires_at > 0 && now >= claims.expires_at {
            return Err(ApiError::unauthorized("Token expired"));
        }

        let vp = VerifiedPlayer {
            app_id: claims.app_id,
            app_pk: app_pk.to_string(),
            uid: claims.uid,
            role: claims.role,
            expires_at: claims.expires_at,
        };

        let cached = CachedAuth {
            player: vp.clone(),
            expires_at: claims.expires_at,
        };
        if vp.is_privileged() {
            state.admin_auth_cache.insert(cache_key, cached).await;
        } else {
            state.user_auth_cache.insert(cache_key, cached).await;
        }
        vp
    };

    let key = (player.app_id.clone(), player.uid.clone());
    if let Some(identity) = state.identity_cache.get(&key).await {
        return Ok((player, identity));
    }
    let identity = fetch_identity(state, &player, app_pk, token).await;
    if identity.verified {
        state.identity_cache.insert(key, identity.clone()).await;
    }
    Ok((player, identity))
}

/// The player's m-stash namespace: their handle and display name.
async fn fetch_identity(
    state: &AppState,
    player: &VerifiedPlayer,
    app_pk: &str,
    token: &str,
) -> Identity {
    let short = &player.uid[..4.min(player.uid.len())];
    let stand_in = |verified: bool| {
        if player.is_privileged() {
            Identity {
                username: "admin".into(),
                display_name: "Admin".into(),
                verified,
            }
        } else {
            Identity {
                username: format!("player-{short}"),
                display_name: format!("Player {short}"),
                verified,
            }
        }
    };
    let response = state
        .http
        .get(format!("{}/v1/me/namespace", state.cfg.mstash_api_url))
        .header("X-M-Stash-App", app_pk)
        .bearer_auth(token)
        .timeout(Duration::from_secs(3))
        .send()
        .await;
    match response {
        Ok(r) if r.status().is_success() => {
            let v: Value = r.json().await.unwrap_or_default();
            let data = v.get("data").unwrap_or(&v);
            let text = |key: &str| {
                data.get(key)
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            };
            let username = text("slug").unwrap_or_else(|| "player".into());
            Identity {
                display_name: text("displayName").unwrap_or_else(|| username.clone()),
                username,
                verified: true,
            }
        }
        // m-stash answered: this player has no namespace (e.g. a server role).
        Ok(r) if r.status().is_client_error() => stand_in(true),
        // m-stash is unreachable: play on under a stand-in, but don't remember it.
        _ => stand_in(false),
    }
}

pub struct AuthedUser {
    pub player: VerifiedPlayer,
    pub profile: PlayerProfile,
}

impl FromRequestParts<AppState> for AuthedUser {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let app_pk = parts
            .headers
            .get("X-M-Stash-App")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let bearer = parts
            .headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or("");

        let (player, identity) = verify_token_with_mstash(state, app_pk, bearer).await?;
        crate::starters::prepare_demo(state, &player);
        let profile = profiles::resolve(state, &player, &identity).await;
        Ok(AuthedUser { player, profile })
    }
}
