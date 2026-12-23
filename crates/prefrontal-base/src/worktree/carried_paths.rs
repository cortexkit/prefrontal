//! Literal path citations under the carried internal-doc and script roots.

use super::{hydration_context::inside_nested_worktree, is_safe_relative_path};
use crate::internal_docs::CARRIED_ROOTS;
use std::borrow::Cow;
use std::path::Path;

const LOOKAHEAD_BYTES: usize = 256;
const DIRECTORY_ENTRIES: usize = 512;
pub const SPACED_PATH_OMISSION_REASON: &str =
    "the start of a file name with spaces; put the whole path in backticks";

pub struct PromptWord<'a> {
    pub text: &'a str,
    pub quoted_space: bool,
    pub offset: usize,
    following: &'a str,
}

impl<'a> PromptWord<'a> {
    pub fn path_prefix(&self) -> Option<&'a str> {
        let word = self.text.trim_start_matches(['(', '[', '<']);
        let drive = match Path::new(word).components().next() {
            Some(std::path::Component::Prefix(prefix)) => prefix.as_os_str().len(),
            _ => 0,
        };
        (!self.quoted_space
            && literal_path(word)
            && !word.contains(['(', ')'])
            && !word[drive..].contains(':')
            && !word.ends_with(['/', '\\'])
            && word.contains(".cortexkit"))
        .then_some(word)
    }

    /// Only bare words can be the start of an unquoted spaced path. Keep at
    /// least one byte beyond any candidate so truncation is not a delimiter.
    pub fn path_lookahead(&self) -> &'a str {
        bounded_lookahead(self.following)
    }
}

/// Share the hydration backtick rule without changing how either caller
/// interprets ordinary words outside the carried roots.
pub fn prompt_words(text: &str) -> Vec<PromptWord<'_>> {
    fn words<'a>(mut text: &'a str, mut offset: usize, tokens: &mut Vec<PromptWord<'a>>) {
        while !text.is_empty() {
            let rest = text.trim_start();
            offset += text.len() - rest.len();
            let Some(word) = rest.split_whitespace().next() else {
                break;
            };
            text = &rest[word.len()..];
            tokens.push(PromptWord {
                text: word,
                quoted_space: false,
                offset,
                following: text,
            });
            offset += word.len();
        }
    }

    let mut tokens = Vec::new();
    let mut rest = text;
    let mut scan = 0;
    while let Some(start) = rest[scan..].find('`').map(|start| scan + start) {
        let Some(end) = rest[start + 1..].find('`').map(|end| start + 1 + end) else {
            break;
        };
        let quoted = &rest[start + 1..end];
        if quoted.contains(' ') && !quoted.contains(['\n', '\r', '\t']) {
            let offset = text.len() - rest.len();
            words(&rest[..start], offset, &mut tokens);
            tokens.push(PromptWord {
                text: quoted,
                quoted_space: true,
                offset: offset + start,
                following: "",
            });
            rest = &rest[end + 1..];
            scan = 0;
        } else {
            scan = end + 1;
        }
    }
    words(rest, text.len() - rest.len(), &mut tokens);
    tokens
}

fn literal_path(path: &str) -> bool {
    !path.contains('\'') && quoted_literal_path(path)
}

pub fn quoted_literal_path(path: &str) -> bool {
    !path.contains([
        '`', '"', ',', '=', '$', '&', '|', ';', '*', '?', '<', '>', '{', '}', '[', ']',
    ]) && !path
        .chars()
        .any(|ch| ch.is_control() || (ch.is_whitespace() && ch != ' '))
}

pub fn render_path(path: &str) -> Cow<'_, str> {
    if path.contains(' ') {
        Cow::Owned(format!("`{path}`"))
    } else {
        Cow::Borrowed(path)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum SpacedPath {
    Unchanged,
    /// The number of bytes of the following text that belong to the basename.
    Exact(usize),
    /// Do not select a file from this prefix or reinterpret the matched words.
    Omitted(usize),
}

/// Probe only the named directory and compare its filenames to the literal
/// text at this position. A name match alone never authorizes reading a file;
/// the normal inspection and copy checks still run on the selected path.
pub fn resolve_spaced_path(root: &Path, relative: &str, following: &str) -> SpacedPath {
    let following = bounded_lookahead(following);
    let path = Path::new(relative);
    if relative.contains([' ', '\\'])
        || !literal_path(relative)
        || !is_safe_relative_path(relative)
        || !CARRIED_ROOTS.iter().any(|root| {
            relative
                .strip_prefix(root)
                .is_some_and(|tail| tail.starts_with('/'))
        })
    {
        return SpacedPath::Unchanged;
    }
    let Some((parent, name)) = path.parent().zip(path.file_name().and_then(|n| n.to_str())) else {
        return SpacedPath::Unchanged;
    };
    let parent = root.join(parent);
    if inside_nested_worktree(root, &parent) {
        return SpacedPath::Unchanged;
    }
    let shorter_is_directory = match parent.join(name).symlink_metadata() {
        Ok(metadata) if metadata.is_dir() => true,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        // A complete file citation stands on its own. Don't scan siblings or
        // consume any of the prose (which may contain another citation).
        _ => return SpacedPath::Unchanged,
    };
    if shorter_is_directory && !following.starts_with(' ') {
        return SpacedPath::Unchanged;
    }
    let Ok(entries) = std::fs::read_dir(parent) else {
        return SpacedPath::Unchanged;
    };
    let mut saw_prefix = false;
    let mut exact = 0;
    let mut longest = 0;
    let mut matched_words = 0;
    for (index, entry) in entries.take(DIRECTORY_ENTRIES + 1).enumerate() {
        let entry = match entry {
            Ok(entry) if index < DIRECTORY_ENTRIES => entry,
            _ => {
                // An incomplete listing can't establish uniqueness.
                return if saw_prefix || shorter_is_directory {
                    SpacedPath::Omitted(matched_words.max(longest))
                } else {
                    SpacedPath::Unchanged
                };
            }
        };
        let filename = entry.file_name();
        let Some(tail) = filename.to_str().and_then(|file| file.strip_prefix(name)) else {
            continue;
        };
        if !tail.starts_with(' ') {
            continue;
        }
        let is_regular = entry.file_type().is_ok_and(|kind| kind.is_file());
        if !is_regular && !shorter_is_directory {
            continue;
        }
        saw_prefix = true;
        // Don't reinterpret the written fragment of an omitted basename as
        // independent bare citations to files beside other named documents.
        matched_words = matched_words.max(written_fragment(following, tail));
        if tail.len() <= LOOKAHEAD_BYTES
            && literal_path(tail)
            && !tail.contains(['/', '\\', ':', '(', ')'])
            && filename
                .to_str()
                .and_then(|name| Path::new(name).extension())
                .and_then(|ext| ext.to_str())
                .is_some_and(|ext| {
                    ext.bytes().all(|b| b.is_ascii_alphanumeric())
                        && ext.bytes().any(|b| b.is_ascii_alphabetic())
                })
            && following.strip_prefix(tail).is_some_and(delimiter)
        {
            exact += usize::from(is_regular);
            longest = longest.max(tail.len());
        }
    }
    if !shorter_is_directory && exact == 1 {
        SpacedPath::Exact(longest)
    } else if (shorter_is_directory && matched_words.max(longest) > 0)
        || (!shorter_is_directory && saw_prefix)
    {
        SpacedPath::Omitted(matched_words.max(longest))
    } else {
        SpacedPath::Unchanged
    }
}

fn bounded_lookahead(text: &str) -> &str {
    let bounded = &text[..text.ceil_char_boundary(LOOKAHEAD_BYTES + 2)];
    &bounded[..bounded.find(['\n', '\r']).unwrap_or(bounded.len())]
}

fn written_fragment(following: &str, tail: &str) -> usize {
    if !following.starts_with(' ') {
        return 0;
    }
    let mut end = 0;
    let mut rest = following;
    for (written, expected) in following.split_whitespace().zip(tail.split_whitespace()) {
        if !expected.starts_with(written) && !written.starts_with(expected) {
            break;
        }
        rest = &rest.trim_start()[written.len()..];
        end = following.len() - rest.len();
        if written != expected {
            break;
        }
    }
    end
}

fn delimiter(rest: &str) -> bool {
    rest.strip_prefix('.')
        .unwrap_or(rest)
        .chars()
        .next()
        .is_none_or(|ch| ch.is_whitespace() || ",;:!)]}>".contains(ch))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn spaced_path_refuses_ambiguous_truncated_and_unbounded_spellings() {
        let scratch = prefrontal_test_support::ScratchDir::new("carried-spaced-path");
        let root = scratch.path();
        let dir = ".cortexkit/internal-docs";
        let prefix = format!("{dir}/Fonso");
        let file = format!("{prefix} details.png");
        std::fs::create_dir_all(root.join(dir)).unwrap();
        std::fs::write(root.join(&file), b"image").unwrap();

        let resolve = |text: &str| {
            let words = prompt_words(text);
            let word = &words[0];
            resolve_spaced_path(root, word.path_prefix().unwrap(), word.path_lookahead())
        };
        assert_eq!(
            resolve(&format!("{file}.")),
            SpacedPath::Exact(" details.png".len())
        );
        for text in [
            format!("{prefix} details"),
            format!("{prefix}\n details.png"),
            format!("{file}.bak"),
            format!("{prefix}{} details.png", " ".repeat(4 * LOOKAHEAD_BYTES)),
        ] {
            let words = prompt_words(&text);
            assert!(words[0].path_lookahead().len() <= LOOKAHEAD_BYTES + 5);
            assert!(matches!(resolve(&text), SpacedPath::Omitted(_)), "{text}");
        }
        std::fs::write(root.join(format!("{file} and notes.md")), b"notes").unwrap();
        let ambiguous = format!("{file} and notes.md");
        assert!(matches!(resolve(&ambiguous), SpacedPath::Omitted(_)));
        std::fs::create_dir(root.join(&prefix)).unwrap();
        assert!(matches!(resolve(&ambiguous), SpacedPath::Omitted(_)));
        std::fs::remove_dir(root.join(&prefix)).unwrap();
        std::fs::write(root.join(&prefix), b"explicit short file").unwrap();
        assert_eq!(resolve(&ambiguous), SpacedPath::Unchanged);
    }

    #[test]
    fn spaced_path_does_not_select_other_roots_or_nested_repositories() {
        let scratch = prefrontal_test_support::ScratchDir::new("carried-spaced-safety");
        let root = scratch.path();
        for dir in ["docs", ".cortexkit/internal-docs/nested"] {
            std::fs::create_dir_all(root.join(dir)).unwrap();
            std::fs::write(root.join(dir).join("Fonso details.png"), b"image").unwrap();
        }
        std::fs::create_dir(root.join(".cortexkit/internal-docs/nested/.git")).unwrap();
        for prefix in [
            "docs/Fonso",
            ".cortexkit/internal-docs/nested/Fonso",
            ".cortexkit/internal-docs/../internal-docs/nested/Fonso",
        ] {
            assert_eq!(
                resolve_spaced_path(root, prefix, " details.png"),
                SpacedPath::Unchanged
            );
        }
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(
                root.join("docs"),
                root.join(".cortexkit/internal-docs/link"),
            )
            .unwrap();
            assert_eq!(
                resolve_spaced_path(root, ".cortexkit/internal-docs/link/Fonso", " details.png"),
                SpacedPath::Unchanged,
            );
        }
    }
}
