//! Generated player avatars.
//!
//! An avatar is a short code, `"{style}:{seed}"` (for example `"pixels:3f9a1c2b"`),
//! never a URL or an upload. The embed turns a code into an inline SVG data
//! URL (`mDash.avatars.url`), drawn from the seed like a GitHub identicon:
//!
//! - `pixels`: a mirrored 5×5 identicon
//! - `rings`: off-center concentric circles
//! - `orbit`: a planet with a ring and moons
//! - `bauhaus`: overlapping geometric shapes
//!
//! Codes stay a few bytes on every surface that shows a player (room members,
//! chat, presence, leaderboards). They can't be used as tracking pixels or to
//! carry data off the page, and they render under the hosted-game CSP
//! (`img-src data: blob:`) without loading anything.
//!
//! Every player has an avatar from their first request: [`default_for`]
//! derives one from the player's id, and the embed (`mDash.avatars.defaultFor`)
//! uses the same hash, so a client can draw someone it has never fetched.

use serde_json::{Value, json};

/// Avatar styles. Stable API: append only, never rename or reorder, because
/// stored codes and the default hash refer to them.
pub const STYLES: &[&str] = &["pixels", "rings", "orbit", "bauhaus"];

const SEED_LEN: usize = 8;

/// FNV-1a (32-bit) over UTF-8 bytes, matching the embed.
fn fnv1a(text: &str) -> u32 {
    let mut hash: u32 = 0x811c_9dc5;
    for byte in text.bytes() {
        hash ^= u32::from(byte);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

/// `"{style}:{8 lowercase hex digits}"` with a known style.
pub fn is_valid(code: &str) -> bool {
    let Some((style, seed)) = code.split_once(':') else {
        return false;
    };
    STYLES.contains(&style)
        && seed.len() == SEED_LEN
        && seed
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// A player's avatar until they choose one, derived from their id.
pub fn default_for(uid: &str) -> String {
    let hash = fnv1a(uid);
    format!("{}:{hash:08x}", STYLES[hash as usize % STYLES.len()])
}

/// `GET /v1/avatars`: the code format, for tools that don't load the embed.
pub async fn get_avatars() -> axum::Json<Value> {
    axum::Json(json!({
        "styles": STYLES,
        "format": "{style}:{seed}, where seed is 8 lowercase hex digits",
        "render": "mDash.avatars.url(code) in the m-dash embed",
    }))
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn codes_are_a_known_style_and_an_eight_digit_hex_seed() {
        for good in ["pixels:3f9a1c2b", "bauhaus:00000000", "orbit:ffffffff"] {
            assert!(is_valid(good), "{good}");
        }
        for bad in [
            "pixels:3F9A1C2B",
            "pixels:3f9a1c2",
            "pixels:3f9a1c2bb",
            "pixels:zzzzzzzz",
            "emoji:3f9a1c2b",
            "pixels3f9a1c2b",
            "https://evil.example/x.png",
            "",
        ] {
            assert!(!is_valid(bad), "{bad}");
        }
    }

    #[test]
    fn default_avatar_is_stable_valid_and_spread_across_styles() {
        // Pinned values computed by the embed's `defaultFor`: both sides must agree.
        for (uid, code) in [
            ("", "rings:811c9dc5"),
            ("u1", "bauhaus:0442a7f3"),
            ("6749a0b1c2d3e4f5a6b7c8d9", "rings:73061675"),
            ("Zoë", "pixels:c2a2bddc"),
        ] {
            assert_eq!(default_for(uid), code, "{uid}");
        }
        let defaults: Vec<String> = (0..400).map(|i| default_for(&format!("p{i}"))).collect();
        assert!(defaults.iter().all(|c| is_valid(c)));
        let styles: HashSet<&str> = defaults
            .iter()
            .map(|c| c.split(':').next().unwrap())
            .collect();
        assert_eq!(styles.len(), STYLES.len());
    }
}
