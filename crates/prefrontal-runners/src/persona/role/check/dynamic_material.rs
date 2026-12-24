//! Detection of round-varying or retry-varying dynamic material in role templates.
//!
//! A role file carrying round-varying or retry-varying text is refused with `role_dynamic_material`.
//! Dynamic messages must be assembled by the caller outside the cached prefix.

use serde_json::json;

use crate::persona::template::TemplateFailure;
use crate::persona::wire::codes::ROLE_DYNAMIC_MATERIAL;

const DYNAMIC_IDENTIFIERS: &[&str] = &[
    "round",
    "round_number",
    "round_index",
    "round_payload",
    "retry",
    "retry_count",
    "retry_text",
    "retry_instruction",
    "correction",
    "correction_instruction",
    "correction_retry",
    "dynamic_message",
    "turn_id",
];

const DYNAMIC_TEXT_PATTERNS: &[&str] = &[
    "round-varying",
    "retry-varying",
    "round varying",
    "retry varying",
];

/// Checks if a template source text contains round-varying or retry-varying dynamic material.
pub fn check_dynamic_material(
    role_id: &str,
    template_name: &str,
    source: &str,
) -> Result<(), TemplateFailure> {
    // 1. Check textual patterns
    let lower = source.to_ascii_lowercase();
    for pattern in DYNAMIC_TEXT_PATTERNS {
        if lower.contains(pattern) {
            return Err(TemplateFailure {
                code: ROLE_DYNAMIC_MATERIAL,
                message: format!(
                    "role template `{template_name}` contains dynamic pattern `{pattern}`: role material must be fixed prefix only"
                ),
                details: json!({
                    "role": role_id,
                    "template": template_name,
                    "pattern": pattern,
                }),
            });
        }
    }

    // 2. Check Jinja expression tags {{ ... }} and {% ... %} for dynamic identifiers
    let mut remaining = source;
    while let Some(open) = remaining.find("{{") {
        remaining = &remaining[open + 2..];
        if let Some(close) = remaining.find("}}") {
            let expr = remaining[..close].trim();
            for ident in DYNAMIC_IDENTIFIERS {
                if contains_word(expr, ident) {
                    return Err(TemplateFailure {
                        code: ROLE_DYNAMIC_MATERIAL,
                        message: format!(
                            "role template `{template_name}` references dynamic variable `{ident}`: role material must be fixed prefix only"
                        ),
                        details: json!({
                            "role": role_id,
                            "template": template_name,
                            "variable": ident,
                        }),
                    });
                }
            }
            remaining = &remaining[close + 2..];
        } else {
            break;
        }
    }

    let mut remaining_tags = source;
    while let Some(open) = remaining_tags.find("{%") {
        remaining_tags = &remaining_tags[open + 2..];
        if let Some(close) = remaining_tags.find("%}") {
            let tag = remaining_tags[..close].trim();
            for ident in DYNAMIC_IDENTIFIERS {
                if contains_word(tag, ident) {
                    return Err(TemplateFailure {
                        code: ROLE_DYNAMIC_MATERIAL,
                        message: format!(
                            "role template `{template_name}` references dynamic identifier `{ident}` in tag `{{% {tag} %}}`: role material must be fixed prefix only"
                        ),
                        details: json!({
                            "role": role_id,
                            "template": template_name,
                            "variable": ident,
                        }),
                    });
                }
            }
            remaining_tags = &remaining_tags[close + 2..];
        } else {
            break;
        }
    }

    Ok(())
}

fn contains_word(text: &str, word: &str) -> bool {
    let bytes = text.as_bytes();
    let word_bytes = word.as_bytes();
    if word_bytes.is_empty() || bytes.len() < word_bytes.len() {
        return false;
    }

    let mut start = 0;
    while let Some(pos) = text[start..].find(word) {
        let actual_pos = start + pos;
        let before_ok = actual_pos == 0 || !is_ident_char(bytes[actual_pos - 1]);
        let after_pos = actual_pos + word_bytes.len();
        let after_ok = after_pos == bytes.len() || !is_ident_char(bytes[after_pos]);

        if before_ok && after_ok {
            return true;
        }
        start = actual_pos + 1;
    }
    false
}

fn is_ident_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}
