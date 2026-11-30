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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PlayerProfile {
    pub username: String,
    pub display_name: String,
    pub avatar_url: Option<String>,
}

pub async fn verify_token_with_mstash(
    state: &AppState,
    app_pk: &str,
    token: &str,
) -> Result<(VerifiedPlayer, PlayerProfile), ApiError> {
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

    let prof_key = (player.app_id.clone(), player.uid.clone());
    let profile = if let Some(prof) = state.profile_cache.get(&prof_key).await {
        prof
    } else {
        let ns_resp = state
            .http
            .get(format!("{}/v1/me/namespace", state.cfg.mstash_api_url))
            .header("X-M-Stash-App", app_pk)
            .bearer_auth(token)
            .timeout(Duration::from_secs(3))
            .send()
            .await;

        let (prof, should_cache) = match ns_resp {
            Ok(r) if r.status().is_success() => {
                let v: Value = r.json().await.unwrap_or_default();
                let data = v.get("data").unwrap_or(&v);
                let slug = data
                    .get("slug")
                    .and_then(|s| s.as_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("player")
                    .to_string();
                let display_name = data
                    .get("displayName")
                    .and_then(|s| s.as_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&slug)
                    .to_string();
                let avatar_url = data
                    .get("avatarURL")
                    .and_then(|s| s.as_str())
                    .map(|s| s.to_string());
                (
                    PlayerProfile {
                        username: slug,
                        display_name,
                        avatar_url,
                    },
                    true,
                )
            }
            Ok(r) if r.status().is_client_error() && player.is_privileged() => (
                PlayerProfile {
                    username: "admin".into(),
                    display_name: "Admin".into(),
                    avatar_url: None,
                },
                true,
            ),
            Ok(r) if r.status().is_client_error() => {
                let short = &player.uid[..4.min(player.uid.len())];
                (
                    PlayerProfile {
                        username: format!("player-{short}"),
                        display_name: format!("Player {short}"),
                        avatar_url: None,
                    },
                    true,
                )
            }
            _ => {
                let short = &player.uid[..4.min(player.uid.len())];
                let fallback = if player.is_privileged() {
                    PlayerProfile {
                        username: "admin".into(),
                        display_name: "Admin".into(),
                        avatar_url: None,
                    }
                } else {
                    PlayerProfile {
                        username: format!("player-{short}"),
                        display_name: format!("Player {short}"),
                        avatar_url: None,
                    }
                };
                // Avoid caching transient upstream errors for 5 minutes
                (fallback, false)
            }
        };

        if should_cache {
            state.profile_cache.insert(prof_key, prof.clone()).await;
        }
        prof
    };

    Ok((player, profile))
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

        let (player, profile) = verify_token_with_mstash(state, app_pk, bearer).await?;
        Ok(AuthedUser { player, profile })
    }
}
