//! Shared MongoDB-expression safety: the guardrails that keep aggregation
//! expressions from running JavaScript or escaping the document they're given.
//!
//! Both rules ([`crate::rules`]) and server functions ([`crate::functions`]) let
//! a creator write MongoDB aggregation expressions. Neither may run code inside
//! MongoDB (`$function`, `$accumulator`, `$where`) or read the whole server
//! context (`$$ROOT`, `$$CURRENT`, …). Functions additionally run their
//! expressions against a storage envelope (`{ a, c, d }`), so a field path the
//! author writes as `$coins` has to become `$d.coins` before MongoDB sees it.
//!
//! This module is the one place those two concerns live, so the rules compiler
//! and the functions host share exactly the same definition of "safe".

use serde_json::{Map, Value};

/// Operators that run JavaScript inside MongoDB. Never allowed from a creator.
pub const FORBIDDEN_EXPR_OPS: [&str; 3] = ["$function", "$accumulator", "$where"];

/// System variables that would expose data outside the document being matched.
pub const FORBIDDEN_VARS: [&str; 5] = [
    "ROOT",
    "CURRENT",
    "USER_ROLES",
    "CLUSTER_TIME",
    "SEARCH_META",
];

const MAX_DEPTH: usize = 60;

/// Rejects a variable reference (`$$name…`) that would reach outside the
/// document, mirroring the rules compiler's `check_reference`.
pub fn check_var(reference: &str) -> Result<(), String> {
    if let Some(var) = reference.strip_prefix("$$") {
        let name = var.split('.').next().unwrap_or("");
        if FORBIDDEN_VARS.contains(&name) {
            return Err(format!(
                "'$${name}' isn't available here: read your own fields with field paths, not the whole document"
            ));
        }
    }
    Ok(())
}

/// Walks an arbitrary aggregation expression and refuses anything that could run
/// code (`$function`, …) or read beyond the current document (`$$ROOT`, …). Use
/// this for expressions that run against a storage envelope, like `$expr` in a
/// function's filter or a function's update pipeline.
pub fn guard_expr(v: &Value) -> Result<(), String> {
    guard(v, 0, true)
}

/// Like [`guard_expr`], but allows document-level variables (`$$ROOT`,
/// `$$CURRENT`). Use this only where the expression already runs against the
/// bare document (a function's `aggregate`, after `$replaceWith: "$d"`), so
/// `$$ROOT` is that document and reveals nothing extra.
pub fn guard_no_code(v: &Value) -> Result<(), String> {
    guard(v, 0, false)
}

fn guard(v: &Value, depth: usize, check_vars: bool) -> Result<(), String> {
    if depth > MAX_DEPTH {
        return Err("Expression nests too deeply".into());
    }
    match v {
        Value::String(s) => {
            if check_vars {
                check_var(s)?;
            }
            Ok(())
        }
        Value::Array(items) => {
            for item in items {
                guard(item, depth + 1, check_vars)?;
            }
            Ok(())
        }
        Value::Object(map) => {
            for (k, child) in map {
                if FORBIDDEN_EXPR_OPS.contains(&k.as_str()) {
                    return Err(format!(
                        "{k} runs JavaScript inside MongoDB and isn't allowed"
                    ));
                }
                // The argument of `$literal` is data, not an expression: a string
                // like "$$ROOT" inside it is just text, so don't police it.
                if k == "$literal" {
                    continue;
                }
                guard(child, depth + 1, check_vars)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// Rewrites every field-path reference in an expression so it reads from under
/// `prefix` (for functions, `"d"`): `"$coins"` becomes `"$d.coins"`. Variables
/// (`$$this`, `$$NOW`, a `$let` binding) and `$literal` data are left untouched.
///
/// Callers must have already run [`guard_expr`]; this only moves field paths.
pub fn rewrite_paths(v: &Value, prefix: &str) -> Value {
    match v {
        Value::String(s) => Value::String(rewrite_path_str(s, prefix)),
        Value::Array(items) => {
            Value::Array(items.iter().map(|i| rewrite_paths(i, prefix)).collect())
        }
        Value::Object(map) => {
            // `$literal` wraps data; copy it verbatim so "$x" inside it stays text.
            if map.len() == 1 && map.contains_key("$literal") {
                return Value::Object(map.clone());
            }
            let mut out = Map::new();
            for (k, child) in map {
                out.insert(k.clone(), rewrite_paths(child, prefix));
            }
            Value::Object(out)
        }
        other => other.clone(),
    }
}

/// `"$coins"` -> `"$d.coins"`, leaving variables and non-paths alone.
fn rewrite_path_str(s: &str, prefix: &str) -> String {
    if s.starts_with("$$") {
        return s.to_string(); // a variable, not a field path
    }
    match s.strip_prefix('$') {
        Some(path) if !path.is_empty() => format!("${prefix}.{path}"),
        _ => s.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rejects_code_running_operators_anywhere() {
        assert!(guard_expr(&json!({ "$where": "true" })).is_err());
        assert!(guard_expr(&json!({ "$expr": { "$function": { "body": "1" } } })).is_err());
        assert!(guard_expr(&json!([{ "$gt": ["$a", { "$accumulator": {} }] }])).is_err());
        assert!(guard_expr(&json!({ "$gt": ["$a", 1] })).is_ok());
    }

    #[test]
    fn rejects_context_escaping_variables() {
        assert!(guard_expr(&json!("$$ROOT")).is_err());
        assert!(guard_expr(&json!({ "x": "$$CURRENT.secret" })).is_err());
        assert!(guard_expr(&json!({ "$let": { "vars": { "v": 1 }, "in": "$$v" } })).is_ok());
        assert!(guard_expr(&json!("$$NOW")).is_ok());
    }

    #[test]
    fn literal_contents_are_data_not_expressions() {
        assert!(guard_expr(&json!({ "$literal": "$$ROOT" })).is_ok());
        let kept = rewrite_paths(&json!({ "$literal": "$coins" }), "d");
        assert_eq!(kept, json!({ "$literal": "$coins" }));
    }

    #[test]
    fn rewrites_field_paths_under_the_prefix() {
        assert_eq!(rewrite_paths(&json!("$coins"), "d"), json!("$d.coins"));
        assert_eq!(rewrite_paths(&json!("$a.b.c"), "d"), json!("$d.a.b.c"));
        assert_eq!(rewrite_paths(&json!("$$this"), "d"), json!("$$this"));
        assert_eq!(rewrite_paths(&json!("plain"), "d"), json!("plain"));
        assert_eq!(
            rewrite_paths(&json!({ "$gt": ["$coins", "$spent"] }), "d"),
            json!({ "$gt": ["$d.coins", "$d.spent"] })
        );
    }
}
