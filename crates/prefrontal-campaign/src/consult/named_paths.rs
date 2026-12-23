//! Files a consult prompt mentions, and how each one reaches the panel.
//!
//! A file passed in `evidence.include` is part of the object of review: it goes
//! to the panel whole (or as the requested ranges) or the consult is refused.
//! Comparison diffs do not replace explicit includes. A file the prompt only mentions
//! is not a requirement. It goes whole when it fits its share of the panel's
//! package budget; otherwise the panel gets the full source of the symbols the
//! prompt names next to it, or, when it names none, the path is handed to the
//! gatherer to read selectively. A mention that names no file in the repository
//! (a path inside an installed package, a file from another checkout) is not an
//! error either: it is recorded as mentioned but not in the repository and left
//! to the gatherer as prose. The consult records which of these each mentioned
//! path got, so its caller can see it in the consult detail.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Source tool stamped on the evidence units that record how a mentioned file
/// was placed; the consult detail and gather prompt read the placement back from
/// these units.
pub const NAMED_PATH_SOURCE_TOOL: &str = "prompt.named_path";

/// Mentioned files may take at most this fraction (1 / divisor) of what the
/// package ceiling leaves after the `evidence.include` files. The rest stays free
/// for what the gatherer adds around them, so a large mention cannot crowd out
/// the context the panel needs to judge it.
const NAMED_PATH_BUDGET_DIVISOR: usize = 2;

/// How a file the prompt mentions was sent to the panel.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NamedPathMode {
    /// The whole file is in the package.
    Whole,
    /// Only the full source of the symbols the prompt names next to it.
    Symbols,
    /// Not in the package; the gatherer is told to read it selectively.
    Pointer,
    /// Too large to be sure of at fire time: placed once the seated panel's
    /// package ceiling is known.
    Deferred,
    /// Reads like a path but names no file at the pinned commit. Nothing is
    /// sent for it; the gatherer reads the mention as prose.
    NotInRepository,
    NotAttached,
    AttachedForeign,
    SkippedBinary,
    SkippedSymlink,
}

impl NamedPathMode {
    pub fn token(self) -> &'static str {
        match self {
            Self::Whole => "whole",
            Self::Symbols => "symbols",
            Self::Pointer => "pointer",
            Self::Deferred => "deferred",
            Self::NotInRepository => "not_in_repository",
            Self::NotAttached => "mentioned, not attached",
            Self::AttachedForeign => "attached foreign",
            Self::SkippedBinary => "skipped (binary)",
            Self::SkippedSymlink => "skipped (symlink)",
        }
    }
}

/// One file the prompt mentions, as recorded in the consult's prompt envelope
/// under `namedPaths`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NamedPath {
    pub path: String,
    pub bytes: u64,
    /// Empty for a mention that is not in the repository: there are no bytes.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub sha256: String,
    /// Backticked identifiers the prompt names next to the path.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub symbols: Vec<String>,
    pub mode: NamedPathMode,
    /// What the caller should know about the mention, such as a file that exists
    /// in the working tree but not at the pinned commit.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

impl NamedPath {
    pub fn tokens(&self) -> u64 {
        estimated_tokens(self.bytes)
    }
}

/// The same bytes-to-tokens estimate the package ceiling checks use.
pub fn estimated_tokens(bytes: u64) -> u64 {
    bytes.div_ceil(3)
}

/// The tokens every mentioned file together may use under a package ceiling,
/// after the `evidence.include` files have taken theirs.
pub fn named_path_budget(ceiling_tokens: usize, include_tokens: usize) -> u64 {
    (ceiling_tokens.saturating_sub(include_tokens) / NAMED_PATH_BUDGET_DIVISOR) as u64
}

/// Split `budget` across files of the given token sizes, smallest first: each
/// file's share is what is left divided by the files still waiting, and a file
/// that fits its share is sent whole and spends only what it uses, so the files
/// after it get the rest. Returns, in input order, each file's share and whether
/// it fits. A file that does not fit keeps its share as the room for its symbols.
pub fn share_named_path_budget(tokens: &[u64], budget: u64) -> Vec<(u64, bool)> {
    let mut order = (0..tokens.len()).collect::<Vec<_>>();
    order.sort_by_key(|index| (tokens[*index], *index));
    let mut remaining = budget;
    let mut shares = vec![(0, false); tokens.len()];
    for (position, index) in order.into_iter().enumerate() {
        let waiting = (tokens.len() - position) as u64;
        let share = remaining / waiting;
        let fits = tokens[index] <= share;
        remaining = remaining.saturating_sub(if fits { tokens[index] } else { share });
        shares[index] = (share, fits);
    }
    shares
}

pub use prefrontal_base::prompt_path_tokens::{non_path_reason, prompt_tokens};

/// A piece of one prompt sentence, in order.
#[derive(Debug, Clone, PartialEq, Eq)]
enum SentenceItem {
    Path(String),
    Symbol(String),
    /// The word `in`, which joins a symbol to the path after it.
    In,
    Word,
}

/// The symbols the prompt names next to each path it mentions. A backticked
/// identifier belongs to the path in "`symbol` in `path`" form; otherwise to the
/// nearest path before it in the same sentence, or failing that the nearest one
/// after it. `path_of` resolves a prompt token to a repository path, the same way
/// the evidence intake does.
pub fn prompt_path_symbols(
    prompt: &str,
    path_of: &dyn Fn(&str) -> Option<String>,
) -> BTreeMap<String, Vec<String>> {
    let mut symbols = BTreeMap::<String, Vec<String>>::new();
    for sentence in prompt_sentences(prompt) {
        let items = sentence_items(sentence, path_of);
        for (index, item) in items.iter().enumerate() {
            let SentenceItem::Symbol(symbol) = item else {
                continue;
            };
            let explicit = match (items.get(index + 1), items.get(index + 2)) {
                (Some(SentenceItem::In), Some(SentenceItem::Path(path))) => Some(path),
                _ => None,
            };
            let before = || {
                items[..index].iter().rev().find_map(|item| match item {
                    SentenceItem::Path(path) => Some(path),
                    _ => None,
                })
            };
            let after = || {
                items[index + 1..].iter().find_map(|item| match item {
                    SentenceItem::Path(path) => Some(path),
                    _ => None,
                })
            };
            if let Some(path) = explicit.or_else(before).or_else(after) {
                let listed = symbols.entry(path.clone()).or_default();
                if !listed.contains(symbol) {
                    listed.push(symbol.clone());
                }
            }
        }
    }
    symbols
}

/// Sentences end at a line break, or at `.`, `!` or `?` followed by whitespace,
/// so the dots inside `control.rs` or `route.open` do not split one.
fn prompt_sentences(prompt: &str) -> Vec<&str> {
    let mut sentences = Vec::new();
    let mut start = 0;
    let mut chars = prompt.char_indices().peekable();
    while let Some((index, ch)) = chars.next() {
        let next_is_space = chars.peek().is_none_or(|(_, next)| next.is_whitespace());
        let end = match ch {
            '\n' => Some(index),
            '.' | '!' | '?' if next_is_space => Some(index + ch.len_utf8()),
            _ => None,
        };
        if let Some(end) = end {
            sentences.push(&prompt[start..end]);
            start = index + ch.len_utf8();
        }
    }
    sentences.push(&prompt[start..]);
    sentences
}

fn sentence_items(sentence: &str, path_of: &dyn Fn(&str) -> Option<String>) -> Vec<SentenceItem> {
    let mut items = Vec::new();
    // Odd-numbered pieces sit between backticks.
    for (piece_index, piece) in sentence.split('`').enumerate() {
        if piece_index % 2 == 1 {
            let quoted = piece.trim();
            if let Some(path) = path_of(quoted) {
                items.push(SentenceItem::Path(path));
            } else if let Some(symbol) = prompt_symbol(quoted) {
                items.push(SentenceItem::Symbol(symbol));
            } else {
                items.push(SentenceItem::Word);
            }
            continue;
        }
        for token in prompt_tokens(piece) {
            if let Some(path) = path_of(&token) {
                items.push(SentenceItem::Path(path));
            } else if token == "in" {
                items.push(SentenceItem::In);
            } else {
                items.push(SentenceItem::Word);
            }
        }
    }
    items
}

/// A backticked span that names a code symbol: an identifier, optionally
/// qualified with `::` or `.`, optionally written as a call (`name()`). A span
/// that reads as a file name (`router.rs`) is not a symbol.
fn prompt_symbol(quoted: &str) -> Option<String> {
    let symbol = quoted.strip_suffix("()").unwrap_or(quoted);
    if symbol.is_empty() {
        return None;
    }
    let segments = symbol
        .split("::")
        .flat_map(|part| part.split('.'))
        .collect::<Vec<_>>();
    let identifier = |segment: &&str| {
        let mut chars = segment.chars();
        chars
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
            && chars.all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    };
    if !segments.iter().all(identifier) {
        return None;
    }
    const FILE_EXTENSIONS: &[&str] = &[
        "rs", "ts", "tsx", "js", "jsx", "mjs", "md", "py", "go", "toml", "json", "yaml", "yml",
        "sh", "sql", "txt", "swift", "kt", "java", "c", "h", "cpp", "hpp", "lock",
    ];
    if !symbol.contains("::") && segments.len() == 2 && FILE_EXTENSIONS.contains(&segments[1]) {
        return None;
    }
    Some(symbol.to_string())
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    /// Test stand-in for AFT's `zoom` replies, keyed by (path, symbol). A symbol
    /// absent from the map reads as not found.
    static ZOOM_FOR_TEST: std::cell::RefCell<Option<BTreeMap<(String, String), serde_json::Value>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(any(test, feature = "test-support"))]
pub fn set_named_symbol_zoom_for_test(
    replies: Option<BTreeMap<(String, String), serde_json::Value>>,
) {
    ZOOM_FOR_TEST.with(|slot| *slot.borrow_mut() = replies);
}

/// The scripted `zoom` reply for a symbol, when a test installed a script.
#[cfg(any(test, feature = "test-support"))]
pub fn named_symbol_zoom_for_test(
    path: &str,
    symbol: &str,
) -> Option<Result<serde_json::Value, String>> {
    ZOOM_FOR_TEST.with(|slot| {
        slot.borrow().as_ref().map(|replies| {
            replies
                .get(&(path.to_string(), symbol.to_string()))
                .cloned()
                .ok_or_else(|| format!("no symbol {symbol} in {path}"))
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path_of(token: &str) -> Option<String> {
        (token.contains('/') && std::path::Path::new(token).extension().is_some())
            .then(|| token.to_string())
    }

    #[test]
    fn symbol_in_path_form_and_same_sentence_symbols_attach_to_their_path() {
        let symbols = prompt_path_symbols(
            "Read only these symbols:\n- crates/d/src/control.rs: `handle_route_open` (admission), and the bind path.\n- crates/d/src/forwarding.rs: route registration and teardown.\nAlso check `commit_bind` in crates/d/src/bind.rs for context.",
            &path_of,
        );
        assert_eq!(
            symbols.get("crates/d/src/control.rs"),
            Some(&vec!["handle_route_open".to_string()])
        );
        assert_eq!(
            symbols.get("crates/d/src/bind.rs"),
            Some(&vec!["commit_bind".to_string()])
        );
        assert!(!symbols.contains_key("crates/d/src/forwarding.rs"));
    }

    #[test]
    fn a_symbol_in_another_sentence_or_a_file_name_is_not_attached() {
        let symbols = prompt_path_symbols(
            "Read crates/d/src/control.rs for context. Consider `direct` principals and `router.rs`.",
            &path_of,
        );
        assert!(symbols.is_empty(), "{symbols:?}");
    }

    #[test]
    fn package_specs_urls_and_empty_tokens_are_never_paths() {
        for (token, reason) in [
            ("", "empty"),
            ("https://github.com/vercel/ai/blob/main/src/index.ts", "url"),
            ("git@github.com:vercel/ai.git", "url"),
            ("npm:left-pad/index.js", "url"),
            ("@ai-sdk/openai@3.0.88", "package_version"),
            ("left-pad@^1.3.0", "package_version"),
            ("@scope/pkg@1.0.0-beta.1+build.5", "package_version"),
            ("@scope/pkg@latest", "package_version"),
            ("@scope/name.js", "package_name"),
        ] {
            assert_eq!(non_path_reason(token), Some(reason), "{token}");
        }
        for token in [
            "dist/index.mjs",
            "crates/d/src/control.rs",
            "assets/icon@2x.png",
            "node_modules/.bun/@ai-sdk+openai@3.0.88+d6123d32/node_modules/@ai-sdk/openai/dist/index.mjs",
            "/work/repo/src/a.rs",
        ] {
            assert_eq!(non_path_reason(token), None, "{token}");
        }
    }

    #[test]
    fn budget_is_shared_smallest_first_and_unused_share_passes_on() {
        // 100 tokens for three files: 10 fits a share of 33, then 30 fits a share
        // of 45, and 200 does not fit the 60 left.
        assert_eq!(
            share_named_path_budget(&[200, 10, 30], 100),
            vec![(60, false), (33, true), (45, true)]
        );
        assert_eq!(named_path_budget(210_000, 10_000), 100_000);
    }
}
