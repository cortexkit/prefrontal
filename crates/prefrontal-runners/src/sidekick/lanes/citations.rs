//! The check of a research answer's citations: every `path:line` or
//! `path:start-end` in an explore answer must point at lines that its own
//! session read. The check reads only citations; prose
//! around them ("not found", "could not settle") is never checked, and the
//! answer text is never changed.

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use super::reads::{covers, key_path, SourceRead};

/// Why a citation failed; the texts explain the failure to the session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureReason {
    /// Nobody in the call read the cited file.
    FileNotRead,
    /// The file was read, but the cited lines were not among those returned.
    LinesNotRead,
}

impl FailureReason {
    pub fn as_str(self) -> &'static str {
        match self {
            FailureReason::FileNotRead => "no one read this file",
            FailureReason::LinesNotRead => "the file was read, but not these lines",
        }
    }
}

/// One citation that points at lines nobody read, as the answer wrote it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CitationFailure {
    pub citation: String,
    pub reason: FailureReason,
}

/// One `path:line` or `path:start-end` citation found in an answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Citation {
    /// The citation as written, `path:line` or `path:start-end`.
    pub text: String,
    pub path: String,
    pub start: usize,
    pub end: usize,
}

fn path_char(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '/' | '.' | '_' | '-' | '~' | '@' | '+')
}

fn citation_path(prefix: &str) -> &str {
    let path_char = |c| path_char(c) || (cfg!(windows) && matches!(c, '\\' | ':' | '?'));
    let start = prefix
        .char_indices()
        .rev()
        .take_while(|(_, c)| path_char(*c))
        .last()
        .map_or(prefix.len(), |(at, _)| at);
    let path = &prefix[start..];
    #[cfg(windows)]
    {
        // A drive colon and the question mark in a verbatim prefix belong to the path.
        // In other contexts they still delimit prose or a URL scheme.
        if !Path::new(trim_citation_punctuation(path)).is_absolute() {
            return path.rsplit([':', '?']).next().unwrap_or(path);
        }
    }
    path
}

fn trim_citation_punctuation(mut path: &str) -> &str {
    // Single and double dots can begin paths; only an ellipsis is punctuation.
    // Unicode ellipses already delimit the backward scan through path characters.
    while let Some(rest) = path.strip_prefix('-').or_else(|| path.strip_prefix("...")) {
        path = rest;
    }
    path
}

/// Whether `path` reads as a file path rather than a word, a time or a
/// version: it has a directory separator, a file extension or a hidden-file name.
fn looks_like_path(path: &str) -> bool {
    let is_separator = |c| c == '/' || (cfg!(windows) && c == '\\');
    let name = path.rsplit(is_separator).next().unwrap_or(path);
    let dotted_name = name
        .rsplit_once('.')
        .is_some_and(|(_, ext)| ext.chars().any(char::is_alphabetic));
    (path.contains(is_separator) || dotted_name) && path.chars().any(char::is_alphabetic)
}

fn digits(text: &str) -> &str {
    let end = text
        .char_indices()
        .find(|(_, c)| !c.is_ascii_digit())
        .map_or(text.len(), |(at, _)| at);
    &text[..end]
}

/// `text` with each Markdown link's label dropped and its target kept, so a
/// link such as `[mod.rs:12](crates/x/src/mod.rs:12)` counts once, by the
/// path it points at. The label is only what a reader sees; read as a
/// citation, its short name would resolve to a file nobody read.
fn without_link_labels(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(open) = rest.find('[') {
        let after_open = &rest[open + 1..];
        let Some(close) = after_open.find("](") else {
            break;
        };
        let label = &after_open[..close];
        let target_start = close + 2;
        let Some(target_len) = after_open[target_start..].find(')') else {
            break;
        };
        if label.contains('[') || label.contains('\n') {
            out.push_str(&rest[..=open]);
            rest = after_open;
            continue;
        }
        out.push_str(&rest[..open]);
        out.push_str(" (");
        out.push_str(&after_open[target_start..target_start + target_len]);
        out.push(')');
        rest = &after_open[target_start + target_len + 1..];
    }
    out.push_str(rest);
    out
}

/// The contents of each code span, as offsets. Markdown doesn't count one space on
/// each side, which writers add when the contents start or end with a backtick.
fn code_spans(text: &str) -> impl Iterator<Item = (usize, usize)> + '_ {
    let mut runs = text.match_indices('`').peekable();
    let mut open = None;
    std::iter::from_fn(move || {
        while let Some((start, _)) = runs.next() {
            let mut end = start + 1;
            while runs.next_if(|(at, _)| *at == end).is_some() {
                end += 1;
            }
            let width = end - start;
            match open {
                Some((body, opening_width)) if opening_width == width => {
                    open = None;
                    let contents = &text[body..start];
                    if !contents.contains('\n') {
                        let padded = contents.starts_with(' ')
                            && contents.ends_with(' ')
                            && !contents.trim().is_empty();
                        return Some(if padded {
                            (body + 1, start - 1)
                        } else {
                            (body, start)
                        });
                    }
                }
                None => open = Some((end, width)),
                _ => {}
            }
        }
        None
    })
}

/// Every `path:line` and `path:start-end` in `text`, in order, each once. A
/// URL's `host:port` is not a citation, and neither is a word, a time or a
/// version number before a colon. A Markdown link counts by its target.
pub fn citations(text: &str) -> Vec<Citation> {
    let text = without_link_labels(text);
    let text = text.as_str();
    let mut spans = code_spans(text).peekable();
    let mut found: Vec<Citation> = Vec::new();
    for (colon, _) in text.match_indices(':') {
        let after = &text[colon + 1..];
        let first = digits(after);
        if first.is_empty() {
            continue;
        }
        let Ok(start) = first.parse::<usize>() else {
            continue;
        };
        let mut end = start;
        let mut length = first.len();
        let rest = &after[first.len()..];
        for dash in ['-', '–'] {
            if let Some(tail) = rest.strip_prefix(dash) {
                let second = digits(tail);
                if let Ok(last) = second.parse::<usize>() {
                    end = last;
                    length += dash.len_utf8() + second.len();
                }
                break;
            }
        }
        let citation_end = colon + 1 + length;
        while spans.next_if(|&(_, end)| end <= colon).is_some() {}
        let path = match spans.peek().copied() {
            Some((body, end)) if body <= colon => {
                // In a code span the closing backticks distinguish the line selector
                // from colons that are part of the filename.
                if citation_end != end {
                    continue;
                }
                &text[body..colon]
            }
            _ => trim_citation_punctuation(citation_path(&text[..colon])),
        };
        let path_start = colon - path.len();
        if path.is_empty() || !looks_like_path(path) {
            continue;
        }
        // A URL: the path is preceded by `scheme:` or `//`.
        if text[..path_start].ends_with(':') || path.starts_with("//") || path.contains("://") {
            continue;
        }
        #[cfg(windows)]
        if Path::new(path).is_absolute()
            && after[length..]
                .strip_prefix(':')
                .is_some_and(|tail| !digits(tail).is_empty())
        {
            // Only the trailing numeric selector is a line reference.
            continue;
        }
        let written = &text[path_start..citation_end];
        if !found.iter().any(|seen| seen.text == written) {
            found.push(Citation {
                text: written.to_owned(),
                path: path.to_owned(),
                start,
                end,
            });
        }
    }
    found
}

/// The absolute path a citation names: absolute as written, `~/` under the
/// home directory, anything else relative to `root`, the folder the task is
/// bound at.
fn resolve(path: &str, root: &Path) -> PathBuf {
    if let Some(rest) = path.strip_prefix("~/") {
        if let Some(home) = crate::user_home() {
            return key_path(&home, Path::new(rest));
        }
    }
    key_path(root, Path::new(path))
}

/// The same file, looking through symlinks when both paths exist
/// (`/var` and `/private/var` on macOS).
fn same_file(
    left: &Path,
    right: &Path,
    canonicalize: &mut impl FnMut(&Path) -> Option<PathBuf>,
) -> bool {
    left == right
        || matches!(
            (canonicalize(left), canonicalize(right)),
            (Some(left), Some(right)) if left == right
        )
}

/// The citations of `answer` that point at lines nobody in this call read.
/// A relative path is taken from `root` first: the folder the task is bound
/// at, which is the caller's directory unless the request named another
/// checkout of the same repository. When no read
/// file sits there, it may name a file in another repository the call
/// researched, so it counts if exactly one file read in this call ends with
/// that relative path; two such files leave it unresolved.
pub fn check(answer: &str, root: &Path, reads: &[SourceRead]) -> Vec<CitationFailure> {
    check_with_canonicalize(answer, root, reads, |path| path.canonicalize().ok())
}

fn check_with_canonicalize(
    answer: &str,
    root: &Path,
    reads: &[SourceRead],
    mut canonicalize: impl FnMut(&Path) -> Option<PathBuf>,
) -> Vec<CitationFailure> {
    // Reuse the call's recorded ranges. Canonicalization only supplies alias
    // identity, and failures must be cached too: missing paths recur in answers.
    let mut paths = HashMap::<PathBuf, Option<PathBuf>>::new();
    let mut canonicalize = |path: &Path| {
        paths
            .entry(path.to_path_buf())
            .or_insert_with(|| canonicalize(path))
            .clone()
    };
    citations(answer)
        .into_iter()
        .filter_map(|citation| {
            let path = resolve(&citation.path, root);
            let mut ranges: Vec<(usize, usize)> = reads
                .iter()
                .filter(|read| same_file(&read.path, &path, &mut canonicalize))
                .flat_map(|read| read.ranges.iter().copied())
                .collect();
            let relative = Path::new(&citation.path);
            if ranges.is_empty() && relative.is_relative() && !citation.path.starts_with("~/") {
                let mut matches: Vec<&Path> = reads
                    .iter()
                    .map(|read| read.path.as_path())
                    .filter(|read_path| read_path.ends_with(relative))
                    .collect();
                matches.sort();
                matches.dedup();
                if let [only] = matches.as_slice() {
                    ranges = reads
                        .iter()
                        .filter(|read| read.path.as_path() == *only)
                        .flat_map(|read| read.ranges.iter().copied())
                        .collect();
                }
            }
            let reason = if ranges.is_empty() {
                FailureReason::FileNotRead
            } else if covers(&ranges, citation.start, citation.end) {
                return None;
            } else {
                FailureReason::LinesNotRead
            };
            Some(CitationFailure {
                citation: citation.text,
                reason,
            })
        })
        .collect()
}

/// Feedback for an answer that cites unread lines.
pub fn feedback(failures: &[CitationFailure]) -> String {
    let lines = failures
        .iter()
        .map(|failure| format!("- {} ({})", failure.citation, failure.reason.as_str()))
        .collect::<Vec<_>>()
        .join("\n");
    format!(
        "Some citations point at lines no one in this request read:\n{lines}\nRead those lines and fix the citations, or remove the claims, then send the complete answer again."
    )
}

/// How many unread citations the caller's note names before it counts the
/// rest, so one bad answer cannot bury the answer under its own check.
const CALLER_NOTE_NAMED: usize = 5;

/// The line the caller gets under an answer whose citations still point at
/// unread lines after citation checking.
pub fn caller_note(failures: &[CitationFailure]) -> String {
    let count = if failures.len() == 1 {
        "1 citation points".to_owned()
    } else {
        format!("{} citations point", failures.len())
    };
    let mut named = failures
        .iter()
        .take(CALLER_NOTE_NAMED)
        .map(|failure| failure.citation.clone())
        .collect::<Vec<_>>();
    if failures.len() > CALLER_NOTE_NAMED {
        named.push(format!("and {} more", failures.len() - CALLER_NOTE_NAMED));
    }
    format!(
        "Citation check: {count} at lines this request did not read: {}.",
        named.join(", ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(path: &str, ranges: &[(usize, usize)]) -> SourceRead {
        SourceRead {
            path: PathBuf::from(path),
            ranges: ranges.to_vec(),
            revision: None,
            text: String::new(),
        }
    }

    #[test]
    fn a_leading_dot_citation_checks_the_dotfile_itself() {
        let caller = Path::new("/repo");
        let reads = [read("/repo/.cargo/config.toml", &[(1, 10)])];
        let found: Vec<_> = citations("See .cargo/config.toml:4.")
            .into_iter()
            .map(|c| (c.text, c.path))
            .collect();
        assert_eq!(
            found,
            [(
                ".cargo/config.toml:4".to_owned(),
                ".cargo/config.toml".to_owned()
            )]
        );
        assert!(check("See .cargo/config.toml:4.", caller, &reads).is_empty());
        assert_eq!(
            check("See .cargo/config.toml:40.", caller, &reads),
            [CitationFailure {
                citation: ".cargo/config.toml:40".into(),
                reason: FailureReason::LinesNotRead
            }]
        );
    }

    #[test]
    fn citations_are_paths_with_lines_not_urls_times_or_words() {
        let text = "See `src/lib.rs:12` and src/a/b.rs:3-9, also /abs/x.ts:7–8.\n\
                    Not these: http://localhost:8080/x, at 12:30, note: 5 items, v1.2:3, \
                    https://example.com/a.rs:4, foo:12.";
        let found: Vec<_> = citations(text).into_iter().map(|c| c.text).collect();
        assert_eq!(found, ["src/lib.rs:12", "src/a/b.rs:3-9", "/abs/x.ts:7–8"]);
    }

    #[test]
    fn a_code_span_citation_requires_evidence_for_the_full_filename() {
        let root = Path::new("/repo");
        let answer = "See `notes/Design Review.md:4` and `` notes/Design Review.md:7-8 ``.";
        let intended = read("/repo/notes/Design Review.md", &[(4, 8)]);
        assert!(check(answer, root, &[intended]).is_empty());
        let unrelated = read("/repo/Review.md", &[(4, 8)]);
        let failures = check(answer, root, &[unrelated]);
        assert_eq!(
            failures,
            ["notes/Design Review.md:4", "notes/Design Review.md:7-8"].map(|text| {
                CitationFailure {
                    citation: text.into(),
                    reason: FailureReason::FileNotRead,
                }
            })
        );
    }

    #[cfg(windows)]
    #[test]
    fn windows_absolute_citations_match_only_the_exact_recorded_file() {
        let root = Path::new(r"C:\bound");
        let bound = read(r"C:\bound\facts.json", &[(1, 4)]);
        for (path, lines, start, end) in [
            (r"C:\foreign\facts.json", "2", 2, 2),
            ("D:/foreign/facts.json", "2-3", 2, 3),
            (r"\\server\share\facts.json", "2", 2, 2),
            (r"\\?\C:\foreign\facts.json", "2-3", 2, 3),
            (r"C:\foreign\facts.json:1", "2", 2, 2),
        ] {
            let citation = format!("{path}:{lines}");
            let answer = format!("See `{citation}`.");
            assert_eq!(
                citations(&answer),
                [Citation {
                    text: citation.clone(),
                    path: path.into(),
                    start,
                    end,
                }]
            );
            assert_eq!(
                check_with_canonicalize(&answer, root, std::slice::from_ref(&bound), |_| None),
                [CitationFailure {
                    citation,
                    reason: FailureReason::FileNotRead,
                }]
            );
            assert!(
                check_with_canonicalize(&answer, root, &[read(path, &[(1, 4)])], |_| None)
                    .is_empty()
            );
        }
        assert!(citations(r"See C:\foreign\facts.json.").is_empty());
    }

    #[test]
    fn dot_prefixed_paths_and_ellipsis_punctuation_are_distinguished() {
        for (text, path, written) in [
            (
                ".cargo/config.toml:1-2",
                ".cargo/config.toml",
                ".cargo/config.toml:1-2",
            ),
            (".gitignore:3", ".gitignore", ".gitignore:3"),
            ("./src/a.rs:3", "./src/a.rs", "./src/a.rs:3"),
            ("../other/a.rs:3", "../other/a.rs", "../other/a.rs:3"),
            ("-src/a.rs:3", "src/a.rs", "src/a.rs:3"),
            ("...src/a.rs:3", "src/a.rs", "src/a.rs:3"),
            ("…src/a.rs:3", "src/a.rs", "src/a.rs:3"),
            ("-...src/a.rs:3", "src/a.rs", "src/a.rs:3"),
            ("...-src/a.rs:3", "src/a.rs", "src/a.rs:3"),
            (
                "....cargo/config.toml:1-2",
                ".cargo/config.toml",
                ".cargo/config.toml:1-2",
            ),
        ] {
            let found = citations(text);
            assert_eq!(found.len(), 1, "{text}");
            assert_eq!(found[0].path, path, "{text}");
            assert_eq!(found[0].text, written, "{text}");
        }
    }

    #[test]
    fn dot_directory_citations_match_only_recorded_reads() {
        let root = Path::new("/repo");
        let reads = [
            read("/repo/.cargo/config.toml", &[(1, 2)]),
            read("/repo/.github/workflows/ci.yml", &[(120, 140)]),
        ];
        assert!(check(
            ".cargo/config.toml:1-2 .github/workflows/ci.yml:131-133",
            root,
            &reads
        )
        .is_empty());
        let unread = check(".cargo/config.toml:1-2", root, &[]);
        assert_eq!(
            unread,
            [CitationFailure {
                citation: ".cargo/config.toml:1-2".into(),
                reason: FailureReason::FileNotRead,
            }]
        );
        assert_eq!(unread[0].reason.as_str(), "no one read this file");
        assert_eq!(
            check(".cargo/config.toml:2-3", root, &reads),
            [CitationFailure {
                citation: ".cargo/config.toml:2-3".into(),
                reason: FailureReason::LinesNotRead,
            }]
        );
        assert_eq!(
            check(
                ".cargo/config.toml:1-2",
                root,
                &[read("/repo/cargo/config.toml", &[(1, 2)])]
            ),
            [CitationFailure {
                citation: ".cargo/config.toml:1-2".into(),
                reason: FailureReason::FileNotRead,
            }]
        );
    }

    #[test]
    fn relative_dot_paths_resolve_from_the_leads_root() {
        let root = Path::new("/repo/worktree");
        let reads = [
            read("/repo/worktree/src/a.rs", &[(3, 3)]),
            read("/repo/other/a.rs", &[(3, 3)]),
            read("/repo/worktree/.gitignore", &[(3, 3)]),
        ];
        assert_eq!(
            resolve("./src/a.rs", root),
            Path::new("/repo/worktree/src/a.rs")
        );
        assert_eq!(
            resolve("../other/a.rs", root),
            Path::new("/repo/other/a.rs")
        );
        assert!(check("./src/a.rs:3 ../other/a.rs:3 .gitignore:3", root, &reads).is_empty());
    }

    #[test]
    fn ellipsis_prefixed_citations_match_recorded_reads() {
        assert!(check(
            "...src/a.rs:3 …src/a.rs:3",
            Path::new("/repo"),
            &[read("/repo/src/a.rs", &[(3, 3)])]
        )
        .is_empty());
    }

    #[test]
    fn a_citation_passes_only_when_its_lines_were_read() {
        let caller = Path::new("/repo");
        let reads = [
            read("/repo/src/lib.rs", &[(10, 20)]),
            read("/other/x.rs", &[(1, 1)]),
        ];
        let answer = "A src/lib.rs:12. B src/lib.rs:18-25. C src/gone.rs:1. D /other/x.rs:1.";
        assert_eq!(
            check(answer, caller, &reads),
            [
                CitationFailure {
                    citation: "src/lib.rs:18-25".into(),
                    reason: FailureReason::LinesNotRead
                },
                CitationFailure {
                    citation: "src/gone.rs:1".into(),
                    reason: FailureReason::FileNotRead
                },
            ]
        );
    }

    #[test]
    fn not_found_prose_is_not_a_citation() {
        assert!(
            citations("RetryPolicy — not found. Searched for `RetryPolicy` in src/.").is_empty()
        );
        assert!(check("Not settled: X — not found.", Path::new("/repo"), &[]).is_empty());
    }

    #[test]
    fn feedback_and_caller_note_use_the_fixed_wording() {
        let failures = [
            CitationFailure {
                citation: "src/a.rs:3".into(),
                reason: FailureReason::FileNotRead,
            },
            CitationFailure {
                citation: "src/b.rs:4-5".into(),
                reason: FailureReason::LinesNotRead,
            },
        ];
        assert_eq!(
            feedback(&failures),
            "Some citations point at lines no one in this request read:\n\
             - src/a.rs:3 (no one read this file)\n\
             - src/b.rs:4-5 (the file was read, but not these lines)\n\
             Read those lines and fix the citations, or remove the claims, then send the complete answer again."
        );
        assert_eq!(
            caller_note(&failures),
            "Citation check: 2 citations point at lines this request did not read: src/a.rs:3, src/b.rs:4-5."
        );
        assert_eq!(
            caller_note(&failures[..1]),
            "Citation check: 1 citation points at lines this request did not read: src/a.rs:3."
        );
        let many: Vec<_> = (1..=7)
            .map(|line| CitationFailure {
                citation: format!("src/c.rs:{line}"),
                reason: FailureReason::FileNotRead,
            })
            .collect();
        assert_eq!(
            caller_note(&many),
            "Citation check: 7 citations point at lines this request did not read: \
             src/c.rs:1, src/c.rs:2, src/c.rs:3, src/c.rs:4, src/c.rs:5, and 2 more."
        );
    }

    #[test]
    fn a_relative_citation_into_another_researched_repository_counts_when_one_read_file_matches() {
        let caller = Path::new("/work/prefrontal");
        let reads = [
            read(
                "/work/cerebellum/crates/cerebellum/src/bounds.rs",
                &[(1, 50)],
            ),
            read("/work/cerebellum/crates/a/tests/it/x.rs", &[(1, 9)]),
            read("/work/cerebellum/crates/b/tests/it/x.rs", &[(1, 9)]),
        ];
        let answer = "Cadence at crates/cerebellum/src/bounds.rs:10-20, \
                      bounds.rs:60 and tests/it/x.rs:3.";
        assert_eq!(
            check(answer, caller, &reads),
            [
                CitationFailure {
                    citation: "bounds.rs:60".into(),
                    reason: FailureReason::LinesNotRead
                },
                CitationFailure {
                    citation: "tests/it/x.rs:3".into(),
                    reason: FailureReason::FileNotRead
                },
            ]
        );
    }

    #[test]
    fn a_markdown_link_counts_by_its_target_not_its_label() {
        let caller = Path::new("/repo");
        let reads = [read("/repo/crates/x/src/mod.rs", &[(10, 20)])];
        let answer = "Sends go through [mod.rs:12-14](crates/x/src/mod.rs:12-14) \
                      and [mod.rs:30](crates/x/src/mod.rs:30).";
        let found: Vec<_> = citations(answer).into_iter().map(|c| c.text).collect();
        assert_eq!(
            found,
            ["crates/x/src/mod.rs:12-14", "crates/x/src/mod.rs:30"]
        );
        assert_eq!(
            check(answer, caller, &reads),
            [CitationFailure {
                citation: "crates/x/src/mod.rs:30".into(),
                reason: FailureReason::LinesNotRead
            }]
        );
    }
    #[test]
    fn citation_resolution_cost() {
        let reads: Vec<_> = (0..20)
            .map(|i| read(&format!("/repo/file{i}.rs"), &[(1, 100)]))
            .collect();
        let answer = (1..=20)
            .map(|line| format!("file0.rs:{line} missing.rs:{line} "))
            .collect::<String>();
        let mut calls = std::collections::BTreeMap::new();
        let failures = check_with_canonicalize(&answer, Path::new("/repo"), &reads, |path| {
            *calls.entry(path.to_path_buf()).or_insert(0usize) += 1;
            None
        });
        assert_eq!(failures.len(), 20);
        println!(
            "citation canonicalizations: total={}, distinct={}",
            calls.values().sum::<usize>(),
            calls.len()
        );
        assert_eq!(calls.len(), 21);
        assert!(calls.values().all(|count| *count == 1));
    }

    #[test]
    fn citation_aliases_share_recorded_ranges_without_reopening_contents() {
        let reads = [
            read("/real/src/lib.rs", &[(1, 4)]),
            read("/alias/src/lib.rs", &[(5, 8)]),
        ];
        let mut calls = std::collections::BTreeMap::new();
        let failures = check_with_canonicalize(
            "src/lib.rs:1-8 src/lib.rs:9 missing.rs:1 missing.rs:2",
            Path::new("/alias"),
            &reads,
            |path| {
                *calls.entry(path.to_path_buf()).or_insert(0usize) += 1;
                path.ends_with("src/lib.rs")
                    .then(|| PathBuf::from("/real/src/lib.rs"))
            },
        );
        assert_eq!(
            failures.iter().map(|f| f.reason).collect::<Vec<_>>(),
            [
                FailureReason::LinesNotRead,
                FailureReason::FileNotRead,
                FailureReason::FileNotRead
            ]
        );
        assert!(calls.values().all(|count| *count == 1));
    }
}
