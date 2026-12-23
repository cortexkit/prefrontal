//! RFC 8785 (JSON Canonicalization Scheme) serialization.
//!
//! Independent digest producers must agree on the canonical bytes for a value:
//!   - object keys sorted by UTF-16 code units (the ECMAScript string order),
//!   - arrays keep their order,
//!   - strings escaped exactly like `JSON.stringify` (short escapes for the
//!     canonical control characters, lowercase `\u00xx` for the rest),
//!   - numbers in ECMAScript shortest positional form.
//!
//! Number domain guard: ECMAScript switches to exponent notation for
//! `|x| >= 1e21` or `0 < |x| < 1e-6`, where the two runtimes' formatters can
//! disagree. Digest payloads are strings, small integers, booleans, and null,
//! so both runtimes REJECT floats in the exponent ranges instead of silently
//! diverging: a rejected value can never produce a digest only one runtime
//! believes in.

use std::cmp::Ordering;

use serde_json::Value;
use sha2::{Digest, Sha256};

/// A value outside the portable canonicalization domain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalizationError(pub String);

impl std::fmt::Display for CanonicalizationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "canonicalization error: {}", self.0)
    }
}

impl std::error::Error for CanonicalizationError {}

/// ECMAScript string comparison operates on UTF-16 code units, which differs
/// from Rust's `str` ordering for supplementary-plane characters, so key
/// sorting must compare through UTF-16 explicitly.
fn utf16_cmp(a: &str, b: &str) -> Ordering {
    a.encode_utf16().cmp(b.encode_utf16())
}

fn push_escaped_string(out: &mut String, value: &str) {
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{09}' => out.push_str("\\t"),
            '\u{0a}' => out.push_str("\\n"),
            '\u{0c}' => out.push_str("\\f"),
            '\u{0d}' => out.push_str("\\r"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

fn push_number(out: &mut String, number: &serde_json::Number) -> Result<(), CanonicalizationError> {
    if let Some(u) = number.as_u64() {
        out.push_str(&u.to_string());
        return Ok(());
    }
    if let Some(i) = number.as_i64() {
        out.push_str(&i.to_string());
        return Ok(());
    }
    let Some(f) = number.as_f64() else {
        return Err(CanonicalizationError(format!(
            "number {number} cannot be represented as f64"
        )));
    };
    if !f.is_finite() {
        return Err(CanonicalizationError(
            "non-finite numbers cannot be canonicalized".to_string(),
        ));
    }
    let magnitude = f.abs();
    if magnitude >= 1e21 || (magnitude > 0.0 && magnitude < 1e-6) {
        return Err(CanonicalizationError(format!(
            "number {f} is in the exponent-notation range and is not portable across runtimes"
        )));
    }
    // Rust's `Display` for f64 is the shortest round-trip form in positional
    // notation: identical to the ECMAScript output inside the guarded range
    // (integral doubles print without a trailing `.0`).
    out.push_str(&format!("{f}"));
    Ok(())
}

fn canonicalize_into(out: &mut String, value: &Value) -> Result<(), CanonicalizationError> {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Number(number) => push_number(out, number)?,
        Value::String(text) => push_escaped_string(out, text),
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                canonicalize_into(out, item)?;
            }
            out.push(']');
        }
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort_by(|a, b| utf16_cmp(a, b));
            out.push('{');
            for (index, key) in keys.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                push_escaped_string(out, key);
                out.push(':');
                canonicalize_into(out, &map[key.as_str()])?;
            }
            out.push('}');
        }
    }
    Ok(())
}

/// RFC 8785 canonical JSON text for a value. Errors for values outside the
/// portable number domain.
pub fn canonical_json(value: &Value) -> Result<String, CanonicalizationError> {
    let mut out = String::new();
    canonicalize_into(&mut out, value)?;
    Ok(out)
}

/// Lowercase hex SHA-256 over the UTF-8 bytes of `text`.
pub fn sha256_hex_utf8(text: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(text.as_bytes());
    let digest = hasher.finalize();
    let mut hex = String::with_capacity(64);
    for byte in digest {
        hex.push_str(&format!("{byte:02x}"));
    }
    hex
}

/// SHA-256 over the canonical JSON encoding of `value`: the digest primitive
/// both seat digests are built from.
pub fn canonical_digest(value: &Value) -> Result<String, CanonicalizationError> {
    Ok(sha256_hex_utf8(&canonical_json(value)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn jcs_sorts_astral_member_names_by_utf16_code_units_mutation_proof() {
        // U+1D306 (surrogate pair D834 DF06) sorts BELOW U+FF01 in UTF-16
        // order, though it is above in code-point order.
        let value = json!({ "\u{ff01}": 1, "\u{1d306}": 2, "a": 3 });
        let canonical = canonical_json(&value).unwrap();
        assert_eq!(
            canonical, "{\"a\":3,\"\u{1d306}\":2,\"\u{ff01}\":1}",
            "supplementary-plane key must sort by its surrogate pair"
        );
    }

    #[test]
    fn control_characters_use_short_escapes_then_lowercase_hex() {
        let value = json!("a\u{08}\t\n\u{0c}\r\u{01}\u{1f}b");
        assert_eq!(
            canonical_json(&value).unwrap(),
            "\"a\\b\\t\\n\\f\\r\\u0001\\u001fb\""
        );
    }

    #[test]
    fn integral_floats_print_without_trailing_zero() {
        let value = json!(1.0_f64);
        assert_eq!(canonical_json(&value).unwrap(), "1");
    }

    #[test]
    fn exponent_range_numbers_are_rejected() {
        assert!(canonical_json(&json!(1e21_f64)).is_err());
        assert!(canonical_json(&json!(1e-7_f64)).is_err());
        assert!(canonical_json(&json!(0.000001_f64)).is_ok());
    }

    #[test]
    fn arrays_keep_order_and_empty_values_encode() {
        let value = json!({ "b": [], "a": ["y", "x"], "c": "", "d": null });
        assert_eq!(
            canonical_json(&value).unwrap(),
            "{\"a\":[\"y\",\"x\"],\"b\":[],\"c\":\"\",\"d\":null}"
        );
    }

    #[test]
    fn sha256_is_lowercase_hex() {
        let digest = sha256_hex_utf8("abc");
        assert_eq!(
            digest,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
    }
}
