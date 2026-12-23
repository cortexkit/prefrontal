//! Link discovery in ask text. Discovery never opens files or fetches URLs,
//! and never guesses a repository: a number with no `owner/repo` adds no link.

use std::sync::OnceLock;

use regex::Regex;
use serde_json::Value;

pub(crate) fn ask_route_project_id(
    binding: Option<&super::RouteBindingSnapshot>,
) -> Result<Option<&str>, crate::op_error::OpError> {
    match binding {
        Some(binding) if binding.is_well_formed() => Ok(Some(binding.project_id.as_str())),
        Some(_) => Err(crate::op_error::OpError {
            detail: None,
            code: "artifact_scope_unresolved",
            message: "the ask artifact route binding is malformed".to_string(),
            retry_after_ms: None,
        }),
        None => Ok(None),
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Link {
    pub url: String,
    pub title: String,
}

pub(super) fn normalized_url(value: &str) -> Option<String> {
    let url = reqwest::Url::parse(value).ok()?;
    (matches!(url.scheme(), "http" | "https") && url.host_str().is_some()).then(|| url.to_string())
}

fn text_links(text: &str) -> Vec<Link> {
    static PATTERNS: OnceLock<Vec<Regex>> = OnceLock::new();
    let patterns = PATTERNS.get_or_init(|| {
        [
            r#"(?i)\bhttps?://[^\s<>"'`]+"#,
            r"(?i)\b(?P<kind>issue|pr)://(?:(?P<repo>[a-z0-9_.-]+/[a-z0-9_.-]+)[/#])?(?P<number>[1-9][0-9]*)\b",
            r"(?i)\b(?:(?P<kind>issue|pr|pull[ \t]+request)[ \t]+)?(?P<repo>[a-z0-9_.-]+/[a-z0-9_.-]+)#(?P<number>[1-9][0-9]*)\b",
            r"(?i)\b(?P<kind>issue|pr|pull[ \t]+request)[ \t]+#?(?P<number>[1-9][0-9]*)\b",
            r"(?i)#(?P<number>[1-9][0-9]*)[ \t]+(?P<kind>issue|pr|pull[ \t]+request)\b",
        ]
        .into_iter()
        .map(|pattern| Regex::new(pattern).expect("ask evidence regex"))
        .collect()
    });
    let mut matches = Vec::new();
    for (index, pattern) in patterns.iter().enumerate() {
        for capture in pattern.captures_iter(text) {
            let found = capture.get(0).unwrap();
            if index > 0 && text[..found.start()].ends_with(['/', '\\', ':', '@']) {
                continue;
            }
            let link = if index == 0 {
                let mut raw = found
                    .as_str()
                    .trim_end_matches(['.', ',', ';', ':', '!', '?']);
                // Prose and Markdown often wrap a URL; balanced parentheses can
                // also be part of the URL itself and must not be stripped.
                while raw.ends_with(')') && raw.matches(')').count() > raw.matches('(').count() {
                    raw = &raw[..raw.len() - 1];
                }
                raw = raw.trim_end_matches([']', '}']);
                normalized_url(raw).map(|url| Link {
                    title: url.clone(),
                    url,
                })
            } else {
                capture.name("repo").map(|repo| {
                    let repo = repo.as_str();
                    let number = capture.name("number").unwrap().as_str();
                    let pull = capture
                        .name("kind")
                        .is_some_and(|kind| !kind.as_str().eq_ignore_ascii_case("issue"));
                    let (path, label) = if pull {
                        ("pull", "PR")
                    } else {
                        ("issues", "issue")
                    };
                    Link {
                        url: format!("https://github.com/{repo}/{path}/{number}"),
                        title: format!("GitHub {label} {number}"),
                    }
                })
            };
            // No link is added when the reference names no repository, or when
            // a URL does not parse. The match still reserves its span so those
            // digits are not read again as a different reference.
            matches.push((found.start(), found.end(), link));
        }
    }
    matches.sort_by_key(|(start, end, _)| (*start, std::cmp::Reverse(*end)));
    let mut end = 0;
    matches
        .into_iter()
        .filter_map(|(start, next_end, link)| {
            if start < end {
                return None;
            }
            end = next_end;
            link
        })
        .collect()
}

pub(super) fn discover(fields: &Value) -> Vec<Link> {
    let mut links = Vec::new();
    fn visit(value: &Value, links: &mut Vec<Link>) {
        if let Some(text) = value.as_str() {
            links.extend(text_links(text));
        } else if let Some(values) = value.as_array() {
            for value in values {
                visit(value, links);
            }
        } else if let Some(object) = value.as_object() {
            for key in [
                "question",
                "context",
                "whyItMatters",
                "why_it_matters",
                "scope",
                "title",
                "subtitle",
                "label",
                "detail",
                "description",
                "options",
                "questions",
            ] {
                if let Some(value) = object.get(key) {
                    visit(value, links);
                }
            }
        }
    }
    visit(fields, &mut links);
    links
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn ask_evidence_reference_spellings_and_url_boundaries() {
        for (text, path) in [
            ("issue://other/repo/788", "issues/788"),
            ("pr://other/repo#123", "pull/123"),
            ("other/repo#788", "issues/788"),
            ("issue other/repo#788", "issues/788"),
            ("PR other/repo#123", "pull/123"),
            ("pull request other/repo#123", "pull/123"),
        ] {
            let links = discover(&json!({"question": text}));
            assert_eq!(links.len(), 1, "{text}");
            assert_eq!(
                links[0].url,
                format!("https://github.com/other/repo/{path}")
            );
        }
        for text in [
            "GitHub issue 788",
            "issue #788",
            "issue 788",
            "#788 issue",
            "PR 123",
            "PR #123",
            "pull request 123",
            "#123 pull request",
            "issue://788",
            "pr://123",
        ] {
            assert!(discover(&json!({"context": text})).is_empty(), "{text}");
        }
        assert!(discover(&json!({"context": "See #788, build 123 and issue 788"})).is_empty());
        assert!(discover(&json!({"question": "See #788"})).is_empty());
        assert!(
            discover(&json!({"context": "/tmp/owner/repo#788 file:///owner/repo#789"})).is_empty()
        );
        let links = discover(&json!({
            "context": "[draft](https://example.com/a_(b)). https://example.com/end, file:///private/log"
        }));
        assert_eq!(
            links
                .iter()
                .map(|link| link.url.as_str())
                .collect::<Vec<_>>(),
            ["https://example.com/a_(b)", "https://example.com/end"]
        );
    }

    /// A number with no repository is not a link. "the vault (issue #91)" must
    /// not become a card; an explicit repository beside it still does.
    #[test]
    fn ask_evidence_does_not_guess_the_askers_repository() {
        for text in ["issue #788", "PR 123", "#788 issue", "issue://788"] {
            assert!(discover(&json!({"context": text})).is_empty(), "{text}");
        }
        assert!(discover(&json!({"context": "the vault (issue #91)"})).is_empty());
        let mixed = discover(&json!({
            "context": "the vault (issue #91) and cortexkit/claustrum#91"
        }));
        assert_eq!(
            mixed
                .iter()
                .map(|link| link.url.as_str())
                .collect::<Vec<_>>(),
            ["https://github.com/cortexkit/claustrum/issues/91"]
        );
    }

    #[test]
    fn ask_evidence_scans_decision_fields_not_metadata_or_paths() {
        let links = discover(&json!({
            "question": "owner/repo#1", "context": "owner/repo#2", "whyItMatters": "owner/repo#3", "scope": "owner/repo#4",
            "options": [{"label": "owner/repo#5", "description": "owner/repo#6"}],
            "title": "owner/repo#7", "questions": [{"title": "owner/repo#8", "subtitle": "owner/repo#9", "options": [{"label": "owner/repo#10", "detail": "owner/repo#11"}]}],
            "requestID": "https://ignore.example", "attachments": [{"path": "owner/repo#12"}], "recommended": "owner/repo#13"
        }));
        assert_eq!(links.len(), 11);
    }
}
