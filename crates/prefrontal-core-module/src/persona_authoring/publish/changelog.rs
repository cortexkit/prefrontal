//! The `CHANGELOG.md` of a released persona. The Catalog refuses a file that
//! breaks its rules (contract `ck-catalog-v1`, Amendment 21), so a person hears
//! of a mistake here, before the upload.

use prefrontal_core_store::local_persona::release::ReleaseChanges;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::super::refusal;

pub(super) const FILE: &str = "CHANGELOG.md";
const MAX_BYTES: usize = 32 * 1024;
const MAX_ENTRIES: usize = 10;
const MAX_ENTRY_CHARS: usize = 200;

/// The entries in a request. `None` when the app doesn't know the member: then
/// the release has no changelog. An empty list means that the person wrote
/// nothing, which only a first release may do.
pub(super) fn requested(params: &Value) -> Result<Option<Vec<String>>, ErrorBody> {
    let Some(changes) = params.get("changes") else {
        return Ok(None);
    };
    let changes = changes
        .as_array()
        .ok_or_else(|| invalid("changes", "entry"))?;
    if changes.len() > MAX_ENTRIES {
        return Err(invalid("changes", "too_many_entries"));
    }
    changes
        .iter()
        .enumerate()
        .map(|(index, change)| {
            let change = change.as_str().unwrap_or_default().trim_matches(' ');
            match entry_fault(change) {
                Some(reason) => Err(invalid(&format!("changes[{index}]"), reason)),
                None => Ok(change.to_owned()),
            }
        })
        .collect::<Result<_, _>>()
        .map(Some)
}

pub(super) fn missing() -> ErrorBody {
    invalid("changes", "missing")
}

fn invalid(field: &str, reason: &str) -> ErrorBody {
    refusal(
        "release_invalid",
        "A release field is invalid; `field` names it.",
        json!({"field": field, "reason": reason}),
    )
}

/// The rule that an entry breaks, by the Catalog's name for it.
fn entry_fault(text: &str) -> Option<&'static str> {
    if text.is_empty()
        || text.starts_with(' ')
        || text.ends_with(' ')
        || text.chars().count() > MAX_ENTRY_CHARS
    {
        return Some("entry");
    }
    let hidden = |c: char| {
        c.is_control()
            || matches!(c, '\u{061c}' | '\u{200e}' | '\u{200f}'
                | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
    };
    let tag = |pair: &[u8]| {
        pair[0] == b'<' && (pair[1].is_ascii_alphabetic() || matches!(pair[1], b'/' | b'!'))
    };
    let lower = text.to_ascii_lowercase();
    (text.chars().any(hidden)
        || text.as_bytes().windows(2).any(tag)
        || ["](", "![", "http://", "https://"]
            .iter()
            .any(|part| lower.contains(part)))
    .then_some("text_not_plain")
}

/// Puts the new entries in front of the last release's, so that a person who
/// skips versions still reads all of them. The oldest versions go first when
/// the file would become too large; the Catalog allows a file that starts late.
pub(super) fn extend(
    version: &str,
    changes: Vec<String>,
    earlier: Vec<ReleaseChanges>,
) -> Vec<ReleaseChanges> {
    let mut sections = vec![ReleaseChanges {
        version: version.to_owned(),
        changes,
    }];
    sections.extend(earlier);
    while text(&sections).len() > MAX_BYTES {
        sections.pop();
    }
    sections
}

pub(super) fn text(sections: &[ReleaseChanges]) -> String {
    let sections = sections.iter().map(|section| {
        let entries = section.changes.iter().map(|change| format!("- {change}\n"));
        format!("## {}\n{}", section.version, entries.collect::<String>())
    });
    sections.collect::<Vec<_>>().join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vectors() -> Value {
        serde_json::from_str(include_str!(
            "../../../../../test-vectors/ck-catalog-v1/changelog-v1/changelog.json"
        ))
        .unwrap()
    }

    #[test]
    fn an_entry_breaks_the_same_rule_here_and_in_the_catalog() {
        let mut checked = 0;
        for case in vectors()["parse"].as_array().unwrap() {
            // Cases with one plain-text entry in line 2; the others are about the file.
            let Some(entry) = case["input"]
                .as_str()
                .and_then(|input| input.strip_prefix("## 1.0.3\n- "))
                .filter(|entry| !entry.contains('\n'))
            else {
                continue;
            };
            let reason = case["refusal"]["reason"].as_str();
            if reason == Some("encoding") {
                continue;
            }
            assert_eq!(entry_fault(entry), reason, "{}", case["name"]);
            checked += 1;
        }
        assert!(checked >= 20, "{checked}");
        assert_eq!(entry_fault(&"界".repeat(200)), None);
        assert_eq!(entry_fault(&"界".repeat(201)), Some("entry"));
    }

    #[test]
    fn a_long_history_loses_its_oldest_versions_only() {
        let earlier = (0..60)
            .rev()
            .map(|patch| ReleaseChanges {
                version: format!("1.0.{patch}"),
                changes: vec!["x".repeat(200); 10],
            })
            .collect::<Vec<_>>();
        let sections = extend("1.0.60", vec!["New.".into()], earlier.clone());
        assert!(text(&sections).len() <= MAX_BYTES);
        assert_eq!(sections[0].version, "1.0.60");
        assert_eq!(sections[1..], earlier[..sections.len() - 1]);
        assert!(sections.len() > 10);
        assert_eq!(
            text(&sections[..2]),
            format!(
                "## 1.0.60\n- New.\n\n## 1.0.59\n{}",
                format!("- {}\n", "x".repeat(200)).repeat(10)
            )
        );
    }
}
