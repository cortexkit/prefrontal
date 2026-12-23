use crate::revision_token::is_commit_id;
use std::{cell::OnceCell, collections::BTreeSet, path::Path};

/// File extensions that make a backticked name without a directory a file
/// reference (`Cargo.toml`), as opposed to an identifier (`role.describe`).
const BARE_FILE_EXTENSIONS: &[&str] = &[
    "md", "rs", "toml", "json", "jsonc", "jcs", "yaml", "yml", "ts", "tsx", "js", "mjs", "py",
    "sh", "txt", "sql", "proto", "go", "lock", "sha256", "csv",
];

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum Revision {
    Commit(String),
    Unpinned(String),
}

impl Revision {
    pub fn describe(&self) -> String {
        match self {
            Revision::Commit(sha) => format!("commit {sha}"),
            Revision::Unpinned(reference) => format!("ref {reference}"),
        }
    }
}

/// A path the reviewed spec cites together with the revision that pins it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PinnedReference {
    /// The candidate repository word next to the revision ("commons"), if any.
    pub root_hint: Option<String>,
    /// Explicit root syntax must resolve to its named checkout, never a default.
    pub explicit_root_hint: bool,
    /// The entire line names this repository, commit and evidence path.
    pub standalone: bool,
    pub revision: Revision,
    /// Repository-relative path, directory or glob, without its range suffix.
    pub path: String,
    /// Cited `:START-END` ranges; empty means the whole file.
    pub ranges: Vec<(u32, u32)>,
    /// The directory of the path cited just before this one at the same
    /// revision: "`vectors/README.md` and `c9/*.json`" names `vectors/c9/`.
    pub context_dir: Option<String>,
}

impl PinnedReference {
    pub fn describe(&self) -> String {
        let ranges = if self.ranges.is_empty() {
            String::new()
        } else {
            format!(
                ":{}",
                self.ranges
                    .iter()
                    .map(|(start, end)| format!("{start}-{end}"))
                    .collect::<Vec<_>>()
                    .join(",")
            )
        };
        format!(
            "`{}{ranges}` at {}{}",
            self.path,
            self.root_hint
                .as_deref()
                .map(|hint| format!("{hint} "))
                .unwrap_or_default(),
            self.revision.describe()
        )
    }
}

/// Byte positions keep attachment checks local to the text between code spans.
struct Token<'a> {
    text: &'a str,
    code: bool,
    start: usize,
    end: usize,
}

fn tokens(line: &str) -> Vec<Token<'_>> {
    fn prose<'a>(out: &mut Vec<Token<'a>>, text: &'a str, offset: usize) {
        let mut consumed = 0;
        for word in text.split_whitespace() {
            let start = consumed + text[consumed..].find(word).unwrap();
            consumed = start + word.len();
            out.push(Token {
                text: word,
                code: false,
                start: offset + start,
                end: offset + consumed,
            });
        }
    }
    let mut out = Vec::new();
    let mut offset = 0;
    while let Some(open) = line[offset..].find('`').map(|index| offset + index) {
        prose(&mut out, &line[offset..open], offset);
        let Some(close) = line[open + 1..].find('`').map(|index| open + 1 + index) else {
            return out;
        };
        out.push(Token {
            text: &line[open + 1..close],
            code: true,
            start: open,
            end: close + 1,
        });
        offset = close + 1;
    }
    prose(&mut out, &line[offset..], offset);
    out
}

/// Only recognized file extensions or slash-containing code spans name paths.
pub(super) fn path_candidate(raw: &str) -> Option<(String, Vec<(u32, u32)>)> {
    parse_path(raw, false)
}

fn parse_path(raw: &str, explicit: bool) -> Option<(String, Vec<(u32, u32)>)> {
    if raw.chars().any(char::is_whitespace) {
        return None;
    }
    let raw = raw.strip_prefix("./").unwrap_or(raw);
    if raw.is_empty()
        || raw.starts_with(['/', '~', '-'])
        || raw.contains("://")
        || raw.contains("::")
    {
        return None;
    }
    let (base, ranges) = match raw.rsplit_once(':') {
        Some((base, suffix)) if !suffix.is_empty() => {
            let ranges = suffix
                .split(',')
                .map(|part| {
                    let (start, end) = part.split_once('-').unwrap_or((part, part));
                    let (start, end) = (start.parse::<u32>().ok()?, end.parse::<u32>().ok()?);
                    (start >= 1 && start <= end).then_some((start, end))
                })
                .collect::<Option<Vec<_>>>()?;
            (base, ranges)
        }
        Some(_) => return None,
        None => (raw, Vec::new()),
    };
    if !base.chars().all(|c| {
        c.is_ascii_alphanumeric()
            || matches!(
                c,
                '.' | '_' | '-' | '/' | '*' | '?' | '{' | '}' | ',' | '@' | '+'
            )
    }) {
        return None;
    }
    let last = base.rsplit('/').next().unwrap_or_default();
    let extension = last.rsplit_once('.').is_some_and(|(stem, extension)| {
        !stem.is_empty() && BARE_FILE_EXTENSIONS.contains(&extension.to_lowercase().as_str())
    });
    (!base.is_empty() && (explicit || base.contains('/') || extension))
        .then(|| (base.to_string(), ranges))
}

#[derive(Clone)]
struct Pin {
    revision: Revision,
    root_hint: Option<String>,
    explicit_root_hint: bool,
}

fn named_root(word: &str) -> Option<String> {
    if Path::new(word).is_absolute() {
        return Some(word.to_string());
    }
    (!word.is_empty()
        && word
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')))
    .then(|| word.to_lowercase())
}

fn pin(revision: &str, root_hint: Option<String>, explicit_root_hint: bool) -> Pin {
    let explicit_root_hint = explicit_root_hint
        || root_hint
            .as_deref()
            .is_some_and(|root| Path::new(root).is_absolute());
    Pin {
        revision: if is_commit_id(revision) {
            Revision::Commit(revision.to_string())
        } else {
            Revision::Unpinned(revision.to_string())
        },
        root_hint,
        explicit_root_hint,
    }
}

/// A revision is a commit ID or a Git-ref-shaped word. Deictic prose and
/// punctuation can follow a path in ordinary sentences; neither names a ref.
fn is_revision_token(word: &str) -> bool {
    !matches!(word.to_ascii_lowercase().as_str(), "this" | "the" | "that")
        && word.bytes().any(|byte| byte.is_ascii_alphanumeric())
        && word.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'/' | b'~' | b'^')
        })
}

fn revision_token(token: &str) -> Option<&str> {
    let word = token.trim_end_matches([':', ',', '.', ';']);
    is_revision_token(word).then_some(word)
}

/// Ref namespaces recognized without surrounding Git wording. Load the local
/// remote names only if a token needs them, and reuse them throughout the scan.
#[derive(Default)]
pub struct RefPrefixes<'a> {
    root: Option<&'a Path>,
    remotes: OnceCell<BTreeSet<String>>,
}

impl<'a> RefPrefixes<'a> {
    pub fn new(root: &'a Path) -> Self {
        Self {
            root: Some(root),
            remotes: OnceCell::new(),
        }
    }

    pub(super) fn matches(&self, word: &str) -> bool {
        let Some((prefix, tail)) = word.split_once('/') else {
            return false;
        };
        if word.split('/').any(str::is_empty) {
            return false;
        }
        match prefix {
            "refs" => tail.contains('/'),
            "origin" => true,
            _ => self
                .remotes
                .get_or_init(|| {
                    self.root
                        .and_then(Path::to_str)
                        .and_then(|root| crate::worktree::configured_remotes(root).ok())
                        .unwrap_or_default()
                })
                .iter()
                .any(|remote| {
                    word.strip_prefix(remote)
                        .is_some_and(|rest| rest.starts_with('/'))
                }),
        }
    }
}

/// Without `commit` or `REPO@COMMIT` syntax, attach only commit IDs, HEAD
/// forms, refs in a recognized namespace and conventional branch names.
fn direct_revision_token<'a>(token: &'a str, prefixes: &RefPrefixes<'_>) -> Option<&'a str> {
    let word = revision_token(token)?;
    let head = word == "HEAD"
        || word == "HEAD^"
        || word.strip_prefix("HEAD~").is_some_and(|distance| {
            !distance.is_empty() && distance.bytes().all(|byte| byte.is_ascii_digit())
        });
    (is_commit_id(word)
        || head
        || prefixes.matches(word)
        || matches!(word, "main" | "master" | "trunk" | "develop"))
    .then_some(word)
}

/// Parse only the revision phrase following an `at`, never a nearby hash.
fn attached_revision(
    tokens: &[Token<'_>],
    at: usize,
    direct_prefixes: Option<&RefPrefixes<'_>>,
) -> Option<(Pin, std::ops::Range<usize>)> {
    let token = tokens.get(at)?;
    if token.code || !token.text.eq_ignore_ascii_case("at") {
        return None;
    }
    let next = tokens.get(at + 1)?;
    if let Some((root, revision)) = next.text.split_once('@') {
        let root = named_root(root)?;
        let revision = revision_token(revision)?;
        return Some((pin(revision, Some(root), false), next.start..next.end));
    }
    let (root, commit) = if next.text.eq_ignore_ascii_case("commit") {
        (None, at + 1)
    } else if tokens
        .get(at + 2)
        .is_some_and(|token| token.text.eq_ignore_ascii_case("commit"))
    {
        (Some(named_root(next.text)?), at + 2)
    } else if let Some(prefixes) = direct_prefixes {
        let revision = direct_revision_token(next.text, prefixes)?;
        return Some((pin(revision, None, false), next.start..next.end));
    } else {
        return None;
    };
    let revision = tokens.get(commit + 1)?;
    let word = revision_token(revision.text)?;
    Some((pin(word, root, false), revision.start..revision.end))
}

fn is_list_item(line: &str) -> bool {
    let trimmed = line.trim_start();
    if trimmed.starts_with("- ") || trimmed.starts_with("* ") || trimmed.starts_with("+ ") {
        return true;
    }
    let digits = trimmed.chars().take_while(char::is_ascii_digit).count();
    digits > 0 && (trimmed[digits..].starts_with(". ") || trimmed[digits..].starts_with(") "))
}

fn indent(line: &str) -> usize {
    line.len() - line.trim_start().len()
}

fn reference(
    pin: &Pin,
    path: String,
    ranges: Vec<(u32, u32)>,
    context_dir: &mut Option<String>,
) -> PinnedReference {
    // A path prefixed with the root name deliberately names that repository.
    let root_prefixed = pin.root_hint.as_deref().is_some_and(|hint| {
        path.split_once('/')
            .is_some_and(|(prefix, _)| prefix.eq_ignore_ascii_case(hint))
    });
    let reference = PinnedReference {
        root_hint: pin.root_hint.clone(),
        explicit_root_hint: pin.explicit_root_hint || root_prefixed,
        standalone: false,
        revision: pin.revision.clone(),
        path: path.clone(),
        ranges,
        context_dir: context_dir.clone(),
    };
    if !path.contains(['*', '?', '{']) {
        *context_dir = path
            .trim_end_matches('/')
            .rsplit_once('/')
            .map(|(directory, _)| directory.to_string());
    }
    reference
}

struct ListPin {
    parent_indent: usize,
    parent_is_list: bool,
    item_indent: Option<usize>,
    pin: Pin,
    revision_span: std::ops::Range<usize>,
    context_dir: Option<String>,
}

pub fn extract_pinned_references(text: &str) -> Vec<PinnedReference> {
    extract_pinned_references_with_prefixes(text, &RefPrefixes::default())
}

/// Extract only attached pins, including `REPO at FULL_SHA: PATH` on its own
/// line. A colon lead-in governs the rest of its line;
/// when it ends the line, it also governs the list items directly beneath it.
/// Fenced code blocks and unattached paths never contribute citations.
pub fn extract_pinned_references_with_prefixes(
    text: &str,
    prefixes: &RefPrefixes<'_>,
) -> Vec<PinnedReference> {
    spanned_citations(text, prefixes)
        .into_iter()
        .map(|citation| citation.reference)
        .collect()
}

pub(super) struct SpannedCitation {
    pub reference: PinnedReference,
    pub path_span: std::ops::Range<usize>,
    pub revision_span: std::ops::Range<usize>,
}

fn standalone_citation(line: &str) -> Option<SpannedCitation> {
    let mut words = line.split_whitespace();
    let root_word = words.next()?;
    if !words.next()?.eq_ignore_ascii_case("at") {
        return None;
    }
    let sha = words.next()?.strip_suffix(':')?;
    if !matches!(sha.len(), 40 | 64) || !is_commit_id(sha) {
        return None;
    }
    let path_word = words.next()?;
    if words.next().is_some() {
        return None;
    }
    let root = named_root(root_word)?;
    let (path, ranges) = parse_path(path_word, true)?;
    let mut reference = reference(&pin(sha, Some(root), true), path, ranges, &mut None);
    reference.standalone = true;
    let span = |word: &str| {
        let start = word.as_ptr() as usize - line.as_ptr() as usize;
        start..start + word.len()
    };
    Some(SpannedCitation {
        reference,
        path_span: span(path_word),
        revision_span: span(sha),
    })
}

pub fn is_standalone_pinned_reference(line: &str) -> bool {
    standalone_citation(line).is_some()
}

pub(super) fn spanned_citations(text: &str, prefixes: &RefPrefixes<'_>) -> Vec<SpannedCitation> {
    let mut fenced = false;
    let mut lists: Vec<ListPin> = Vec::new();
    let mut references = Vec::new();
    let lines = text.lines().collect::<Vec<_>>();
    for (line_index, line) in lines.iter().enumerate() {
        let line_start = line.as_ptr() as usize - text.as_ptr() as usize;
        let absolute =
            |span: std::ops::Range<usize>| line_start + span.start..line_start + span.end;
        if line.trim_start().starts_with("```") {
            fenced = !fenced;
            lists.clear();
            continue;
        }
        if fenced {
            continue;
        }
        if let Some(mut citation) = standalone_citation(line) {
            lists.clear();
            citation.path_span = absolute(citation.path_span);
            citation.revision_span = absolute(citation.revision_span);
            references.push(citation);
            continue;
        }
        let list_item = is_list_item(line);
        let indentation = indent(line);
        if !list_item {
            lists.clear();
        } else {
            lists.retain(|list| {
                indentation > list.parent_indent
                    || (!list.parent_is_list && indentation == list.parent_indent)
            });
            for list in &mut lists {
                list.item_indent.get_or_insert(indentation);
            }
        }
        let tokens = tokens(line);
        // A suffix has at most four tokens: at, optional root, commit, revision.
        // Soft wrapping may separate those tokens but cannot cross a block boundary.
        let mut suffix_end = line_start + line.len();
        for next in lines[line_index + 1..].iter().take(4) {
            if next.trim().is_empty()
                || is_list_item(next)
                || next.trim_start().starts_with('#')
                || next.trim_start().starts_with("```")
            {
                break;
            }
            suffix_end = next.as_ptr() as usize - text.as_ptr() as usize + next.len();
        }
        let suffix_text = &text[line_start..suffix_end];
        let suffix_tokens = self::tokens(suffix_text);
        let mut lead_ins = Vec::new();
        for index in 0..tokens.len() {
            let Some((pin, span)) = attached_revision(&tokens, index, None) else {
                continue;
            };
            let end = span.end;
            // A colon may be on the revision token or just after its backtick.
            let colon = if line[..end].ends_with(':') {
                Some(end - 1)
            } else {
                line[end..]
                    .find(|c: char| !c.is_whitespace())
                    .filter(|offset| line.as_bytes()[end + offset] == b':')
                    .map(|offset| end + offset)
            };
            if let Some(colon) = colon {
                lead_ins.push((colon, pin, absolute(span), None));
            }
        }
        for (index, token) in tokens.iter().enumerate().filter(|(_, token)| token.code) {
            if token.text.chars().any(char::is_whitespace) {
                continue;
            }
            let path_span = absolute(token.start..token.end);
            let mut push = |reference, revision_span| {
                references.push(SpannedCitation {
                    reference,
                    path_span: path_span.clone(),
                    revision_span,
                });
            };
            if let Some((root, citation)) = token.text.split_once('@') {
                if let Some((revision, path)) = citation.split_once(':') {
                    if let (Some(root), Some((path, ranges))) =
                        (named_root(root), path_candidate(path))
                    {
                        push(
                            reference(&pin(revision, Some(root), true), path, ranges, &mut None),
                            path_span.clone(),
                        );
                        continue;
                    }
                }
            }
            let Some((path, ranges)) = path_candidate(token.text) else {
                continue;
            };
            if let Some((pin, span)) = attached_revision(&suffix_tokens, index + 1, Some(prefixes))
            {
                // Punctuation or other text between the path and `at` breaks attachment.
                if suffix_text[token.end..suffix_tokens[index + 1].start]
                    .chars()
                    .all(char::is_whitespace)
                {
                    push(reference(&pin, path, ranges, &mut None), absolute(span));
                    continue;
                }
            }
            if let Some((_, pin, span, context)) = lead_ins
                .iter_mut()
                .rev()
                .find(|(colon, _, _, _)| *colon < token.start)
            {
                push(reference(pin, path, ranges, context), span.clone());
            } else if let Some(list) = lists
                .iter_mut()
                .rev()
                .find(|list| list.item_indent == Some(indentation))
            {
                push(
                    reference(&list.pin, path, ranges, &mut list.context_dir),
                    list.revision_span.clone(),
                );
            }
        }
        if let Some((_, pin, revision_span, _)) = lead_ins.into_iter().find(|(colon, _, _, _)| {
            line[colon + 1..].trim().is_empty() && !line.trim_start().starts_with('#')
        }) {
            lists.push(ListPin {
                parent_indent: indentation,
                parent_is_list: list_item,
                item_indent: None,
                pin,
                revision_span,
                context_dir: None,
            });
        }
    }
    references
}

#[cfg(test)]
mod tests {
    use super::{path_candidate, spanned_citations, RefPrefixes, Revision};

    #[test]
    fn standalone_pins_require_a_full_commit_and_their_own_line() {
        let sha = "633ecb898a7b1ec1830ac5e13916073ba848d67c";
        let text = format!(
            "Read these fixtures:\n\n  Sibling at {sha}: nested/vectors/\nSibling at {sha}: SHA256SUMS\n\n\
             ```text\nignored at {sha}: example/\n```\n\
             Read sibling at {sha}: prose/\nsibling at {sha}: prose/ and more\n\
             sibling at 633ecb8: abbreviated/\nsibling at main: moving/"
        );
        let pins = spanned_citations(&text, &RefPrefixes::default());
        assert_eq!(pins.len(), 2);
        for (pin, path) in pins.iter().zip(["nested/vectors/", "SHA256SUMS"]) {
            assert!(pin.reference.explicit_root_hint && pin.reference.standalone);
            assert_eq!(pin.reference.root_hint.as_deref(), Some("sibling"));
            assert_eq!(pin.reference.revision, Revision::Commit(sha.into()));
            assert_eq!(pin.reference.path, path);
            assert_eq!(&text[pin.path_span.clone()], path);
            assert_eq!(&text[pin.revision_span.clone()], sha);
        }
    }

    #[test]
    fn path_spans_require_no_whitespace_and_a_slash_or_extension() {
        for path in [
            "src/ledger",
            "Cargo.toml",
            "src/custom.longextension",
            "src/*",
            "src/",
        ] {
            assert!(path_candidate(path).is_some(), "{path}");
        }
        for path in [
            "the",
            "open_ledger",
            "lease",
            "role.describe",
            "route.select",
            "session.read",
            "custom.longextension",
            " src/main.rs",
            "src/main.rs ",
            "src/my file.rs",
        ] {
            assert!(path_candidate(path).is_none(), "{path}");
        }
    }
}
