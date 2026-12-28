//! The tool-free reviewer's reply contract.

mod target;
pub(super) use target::{inventory, resolve, RangeCommits, Target};
pub use target::{is_revision, pin_revision, PinnedRevision};

use serde::Deserialize;
use serde_json::{json, Value};

use crate::changed_text::{CapturedFile, ReviewTarget};
use crate::structured_output::OneshotContract;

use super::Flag;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Reply {
    pub flags: Vec<Flag>,
    #[serde(default)]
    pub notes: Vec<String>,
}

pub(super) fn unique_quote_location<'a>(
    quote: &str,
    files: impl Iterator<Item = (&'a str, &'a [ReviewTarget])>,
) -> Option<(&'a str, usize)> {
    if quote.trim().is_empty() {
        return None;
    }
    let multiline = quote.split_once('\n');
    let mut found = None;
    for (path, targets) in files {
        for target in targets {
            let mut start = 0;
            for (index, line) in target.text.split_inclusive('\n').enumerate() {
                let matches = match multiline {
                    Some((first, _)) => line
                        .strip_suffix('\n')
                        .and_then(|line| line.strip_suffix(first))
                        .is_some_and(|prefix| {
                            target.text[start + prefix.len()..].starts_with(quote)
                        }),
                    None => line.contains(quote),
                };
                if matches && found.replace((path, target.start + index)).is_some() {
                    return None;
                }
                start += line.len();
            }
        }
    }
    found
}

/// Clear a suggestion that only repeats the comment it wants to repair. A reviewer quotes
/// one line, so the repeated text can run on over the lines after it, and the caller would
/// look for a difference that isn't there. The flag's reason stays.
pub(super) fn forget_repeated_suggestion(targets: &[ReviewTarget], flag: &mut Flag) {
    let words = |text: &str| -> Vec<String> {
        text.lines()
            .flat_map(|line| {
                line.trim_start()
                    .trim_start_matches(['/', '!', '#', '*', '-', ';', '<'])
                    .split_whitespace()
            })
            .map(str::to_owned)
            .collect()
    };
    let suggested = words(&flag.suggestion);
    if suggested.is_empty() {
        return;
    }
    let repeated = targets.iter().any(|target| {
        words(&target.text)
            .windows(suggested.len())
            .any(|written| written == suggested)
    });
    if repeated {
        flag.suggestion.clear();
    }
}

/// Distinguish a quote of retained, unchanged source from a bad anchor that
/// still needs the caller's attention.
pub(super) fn quotes_unchanged_context(file: &CapturedFile, flag: &Flag) -> bool {
    let quote = flag.quote.trim();
    if quote.is_empty() {
        return false;
    }
    file.hunks.iter().any(|hunk| {
        (hunk.start..=hunk.end).contains(&flag.line)
            && quote.lines().enumerate().all(|(offset, quoted)| {
                let Some(line) = flag.line.checked_add(offset) else {
                    return false;
                };
                line <= hunk.end
                    && hunk.changed_lines.binary_search(&line).is_err()
                    && file.line(line).is_some_and(|source| {
                        let source = String::from_utf8_lossy(source);
                        let quoted = quoted.trim_start();
                        if quoted.is_empty() {
                            source.trim().is_empty()
                        } else {
                            source.contains(quoted)
                        }
                    })
            })
    })
}

pub const CONTRACT: OneshotContract =
    OneshotContract::new("sidekick.reviewer", "sidekick_review", schema, reply_parses);

fn reply_parses(text: &str) -> bool {
    serde_json::from_str::<Reply>(text).is_ok()
}

fn schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["flags"],
        "properties": {
            "flags": {"type": "array", "items": {
                "type": "object",
                "additionalProperties": false,
                "required": ["path", "line", "quote", "reason"],
                "properties": {
                    "path": {"type": "string"},
                    // No `minimum`: Anthropic refuses a whole request whose answer
                    // schema bounds a number. The reader below refuses a negative line.
                    "line": {"type": "integer"},
                    "quote": {"type": "string"},
                    "reason": {"type": "string"},
                    "suggestion": {"type": "string"}
                }
            }},
            "notes": {"type": "array", "items": {"type": "string"}}
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_suggestion_that_repeats_the_comment_is_dropped() {
        let targets = [ReviewTarget {
            id: "gate.sh:7".into(),
            start: 7,
            end: 8,
            text: "# Tests stay on the registered\n# servers, so runs compare.\n".into(),
        }];
        for (suggestion, kept) in [
            ("Tests stay on the registered servers, so runs compare.", ""),
            ("servers, so\nruns compare.", ""),
            (
                "Tests stay on our own servers, so runs compare.",
                "Tests stay on our own servers, so runs compare.",
            ),
        ] {
            let mut flag: Flag = serde_json::from_value(json!({
                "path":"gate.sh","line":7,"quote":"Tests stay on the registered",
                "reason":"which servers?","suggestion":suggestion,
            }))
            .unwrap();
            forget_repeated_suggestion(&targets, &mut flag);
            assert_eq!(flag.suggestion, kept);
        }
    }

    #[test]
    fn reviewer_requires_flags_and_refuses_unknown_members() {
        for text in [
            "{}",
            r#"{"unknown": []}"#,
            r#"{"flags": [], "job": "review"}"#,
            r#"{"flags": null}"#,
            r#"{"flags": [{"path":"a.rs","line":1,"quote":"a","reason":"b","extra":true}]}"#,
        ] {
            assert!(!CONTRACT.reply_parses(text), "{text}");
        }
        assert!(CONTRACT.reply_parses(r#"{"flags":[]}"#));
        assert!(CONTRACT.reply_parses(r#"{"flags":[],"notes":["Context"]}"#));
        assert_eq!(CONTRACT.send_member()["mode"], "final_text");
        let schema = CONTRACT.schema();
        assert_eq!(schema["required"], json!(["flags"]));
        assert_eq!(schema["additionalProperties"], false);
        let flag = &schema["properties"]["flags"]["items"];
        assert_eq!(flag["additionalProperties"], false);
        assert_eq!(flag["required"], json!(["path", "line", "quote", "reason"]));
        assert_eq!(flag["properties"]["line"], json!({"type": "integer"}));
        assert!(!CONTRACT
            .reply_parses(r#"{"flags":[{"path":"a","line":-1,"quote":"q","reason":"r"}]}"#));
    }
}
