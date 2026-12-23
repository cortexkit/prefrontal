//! Short display titles for delegated work.
//!
//! The operator app's agent page lists every kind of delegated work (Mason
//! runs, sidekick research, Athena consults, spec campaigns) with a one-line
//! title. Callers often give no title, so the title is derived from what core
//! stored, with one deterministic rule and no model call:
//!
//! 1. a title the caller gave;
//! 2. for a campaign, the title of its stored draft or pre-draft;
//! 3. the first sentence of the request, cleaned of Markdown markers, label
//!    prefixes such as `draft:` and absolute paths (shortened to file names);
//! 4. the kind's own name.
//!
//! Every title is at most [`MAX_TITLE_CHARS`] Unicode scalars. A longer one
//! ends with an ellipsis and is cut at a word boundary, unless its first word
//! alone is too long to fit.

/// Longest title, counted in Unicode scalars and including the ellipsis.
pub const MAX_TITLE_CHARS: usize = 60;

/// Leading labels that describe the request rather than summarise it. They are
/// matched case-insensitively and must be followed by a colon.
const LABEL_PREFIXES: &[&str] = &[
    "repository worktree",
    "worktree",
    "repository",
    "repo",
    "pre-draft",
    "predraft",
    "draft",
    "request",
    "task",
    "brief",
    "prompt",
    "question",
    "goal",
    "title",
];

/// Everything core may know about one piece of work, in rule order.
#[derive(Clone, Copy, Debug, Default)]
pub struct TitleSources<'a> {
    /// A title the caller supplied explicitly.
    pub given: Option<&'a str>,
    /// Stored campaign documents (draft first, then pre-draft) to take a title from.
    pub drafts: &'a [&'a str],
    /// The full request text the work was started with.
    pub request: Option<&'a str>,
    /// Name of the work kind, used when nothing else yields a title.
    pub kind_name: &'a str,
}

/// The display title for one piece of work.
pub fn work_title(sources: TitleSources<'_>) -> String {
    uncut_title(sources).map_or_else(|| sources.kind_name.to_owned(), |title| cut(&title))
}

/// Resolve the title before the caller applies its own display limit.
pub(crate) fn uncut_title(sources: TitleSources<'_>) -> Option<String> {
    if let Some(given) = sources.given.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(given.to_owned());
    }
    sources
        .drafts
        .iter()
        .find_map(|draft| uncut_draft_title(draft))
        .or_else(|| sources.request.and_then(uncut_request_title))
}

fn uncut_request_title(request: &str) -> Option<String> {
    let mut path_only = None;
    for line in content_lines(request) {
        let Some(line) = clean_line(line) else {
            continue;
        };
        let mut rest = line.as_str();
        while !rest.is_empty() {
            let (sentence, tail) = split_sentence(rest);
            rest = tail.trim_start();
            if sentence.is_empty() {
                continue;
            }
            let shortened = shorten_paths(sentence);
            if is_single_path(sentence) {
                path_only.get_or_insert(shortened);
                continue;
            }
            return Some(shortened);
        }
    }
    path_only
}

/// A campaign document's title: its front matter `title:` when present, else
/// its first Markdown heading.
pub fn draft_title(markdown: &str) -> Option<String> {
    uncut_draft_title(markdown).map(|title| cut(&title))
}

fn uncut_draft_title(markdown: &str) -> Option<String> {
    let (front, body) = split_front_matter(markdown);
    let from_front = front.and_then(|front| {
        front.lines().find_map(|line| {
            let value = line.strip_prefix("title:")?.trim();
            let value = value
                .strip_prefix('"')
                .and_then(|v| v.strip_suffix('"'))
                .or_else(|| value.strip_prefix('\'').and_then(|v| v.strip_suffix('\'')))
                .unwrap_or(value);
            inline_text(value)
        })
    });
    from_front.or_else(|| {
        content_lines(body).find_map(|line| {
            let text = atx_heading(line)?;
            inline_text(text)
        })
    })
}

/// Lines outside fenced code blocks.
fn content_lines(text: &str) -> impl Iterator<Item = &str> {
    let mut fence: Option<&str> = None;
    text.lines().filter(move |line| {
        let trimmed = line.trim_start();
        let marker = ["```", "~~~"]
            .into_iter()
            .find(|marker| trimmed.starts_with(marker));
        match (fence, marker) {
            (None, Some(marker)) => {
                fence = Some(marker);
                false
            }
            (Some(open), Some(marker)) if open == marker => {
                fence = None;
                false
            }
            (Some(_), _) => false,
            (None, None) => true,
        }
    })
}

fn split_front_matter(text: &str) -> (Option<&str>, &str) {
    let Some(rest) = text
        .strip_prefix("---\n")
        .or_else(|| text.strip_prefix("---\r\n"))
    else {
        return (None, text);
    };
    match rest.find("\n---") {
        Some(end) => {
            let after = &rest[end + 4..];
            (
                Some(&rest[..end]),
                after.split_once('\n').map_or("", |(_, body)| body),
            )
        }
        None => (None, text),
    }
}

/// The text of an ATX heading (`# Title`, up to six `#`, optional closing `#`s).
fn atx_heading(line: &str) -> Option<&str> {
    let line = line.trim_start();
    let hashes = line.chars().take_while(|ch| *ch == '#').count();
    if !(1..=6).contains(&hashes) {
        return None;
    }
    let rest = &line[hashes..];
    if !(rest.is_empty() || rest.starts_with([' ', '\t'])) {
        return None;
    }
    let rest = rest.trim();
    let closing = rest.trim_end_matches('#');
    Some(if closing.is_empty() || closing.ends_with([' ', '\t']) {
        closing.trim_end()
    } else {
        rest
    })
}

/// Strips block markers, emphasis and label prefixes from one line, or returns
/// `None` when nothing readable is left (a rule, a bare marker or a blank line).
fn clean_line(line: &str) -> Option<String> {
    let mut text = strip_block_markers(line);
    loop {
        let stripped = strip_label_prefix(text);
        if stripped.len() == text.len() {
            break;
        }
        text = strip_block_markers(stripped);
    }
    inline_text(text)
}

fn strip_block_markers(line: &str) -> &str {
    let mut text = line.trim();
    loop {
        let before = text.len();
        if let Some(heading) = atx_heading(text) {
            text = heading;
        }
        if let Some(rest) = text.strip_prefix('>') {
            text = rest.trim_start();
        }
        for task in ["- [ ] ", "- [x] ", "- [X] ", "* [ ] ", "* [x] ", "* [X] "] {
            if let Some(rest) = text.strip_prefix(task) {
                text = rest.trim_start();
            }
        }
        for bullet in ["- ", "* ", "+ "] {
            if let Some(rest) = text.strip_prefix(bullet) {
                text = rest.trim_start();
            }
        }
        let digits = text.chars().take_while(char::is_ascii_digit).count();
        if digits > 0 {
            let rest = &text[digits..];
            if let Some(rest) = rest.strip_prefix(". ").or_else(|| rest.strip_prefix(") ")) {
                text = rest.trim_start();
            }
        }
        if text.len() == before {
            return text;
        }
    }
}

fn strip_label_prefix(text: &str) -> &str {
    // Emphasis around a label (`**Task:**`) must not hide it.
    let bare = text.trim_start_matches(['*', '_']);
    for label in LABEL_PREFIXES {
        let Some(head) = bare.get(..label.len()) else {
            continue;
        };
        if !head.eq_ignore_ascii_case(label) {
            continue;
        }
        let rest = bare[label.len()..].trim_start_matches(['*', '_']);
        if let Some(rest) = rest.strip_prefix(':') {
            return rest.trim_start_matches(['*', '_']).trim_start();
        }
    }
    text
}

/// Removes inline emphasis and code markers, collapsing whitespace.
fn inline_text(text: &str) -> Option<String> {
    let text = text.replace("**", "").replace("__", "").replace('`', "");
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if text
        .chars()
        .all(|ch| matches!(ch, '-' | '*' | '_' | '=' | '#' | '>' | '|' | '~' | '+'))
    {
        return None;
    }
    Some(text)
}

/// The first sentence of `text` and the remainder. A sentence ends at `.`, `?`
/// or `!` followed by a space, so file names such as `lib.rs` stay whole.
fn split_sentence(text: &str) -> (&str, &str) {
    let end = text
        .char_indices()
        .find_map(|(index, ch)| match ch {
            '.' | '?' | '!' if text[index + 1..].starts_with(' ') => Some(index + 1),
            _ => None,
        })
        .unwrap_or(text.len());
    (text[..end].trim(), &text[end..])
}

/// Splits a token into leading punctuation, its core and trailing punctuation.
fn token_parts(token: &str) -> (&str, &str, &str) {
    let core_start = token
        .find(|ch: char| !matches!(ch, '(' | '[' | '<' | '"' | '\''))
        .unwrap_or(token.len());
    let (lead, rest) = token.split_at(core_start);
    let core_end = rest
        .rfind(|ch: char| {
            !matches!(
                ch,
                ')' | ']' | '>' | '"' | '\'' | ',' | '.' | ';' | ':' | '!' | '?'
            )
        })
        .map_or(0, |index| {
            index + rest[index..].chars().next().map_or(1, char::len_utf8)
        });
    let (core, trail) = rest.split_at(core_end);
    (lead, core, trail)
}

/// The file name of an absolute (`/…`) or home-relative (`~/…`) path.
fn path_name(core: &str) -> Option<&str> {
    if !(core.starts_with('/') || core.starts_with("~/")) {
        return None;
    }
    core.trim_end_matches('/')
        .rsplit('/')
        .next()
        .filter(|name| !name.is_empty() && *name != "~")
}

/// Replaces every absolute path in `text` with its file name.
fn shorten_paths(text: &str) -> String {
    text.split_whitespace()
        .map(|token| {
            let (lead, core, trail) = token_parts(token);
            match path_name(core) {
                Some(name) => format!("{lead}{name}{trail}"),
                None => token.to_owned(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

fn is_single_path(sentence: &str) -> bool {
    let mut tokens = sentence.split_whitespace();
    matches!((tokens.next(), tokens.next()), (Some(token), None) if path_name(token_parts(token).1).is_some())
}

/// Cuts `text` to [`MAX_TITLE_CHARS`] scalars, reserving one for the ellipsis
/// and keeping the last complete word unless the first word alone is too long.
fn cut(text: &str) -> String {
    if text.chars().count() <= MAX_TITLE_CHARS {
        return text.to_owned();
    }
    let mut chars = text.chars();
    let mut title: String = chars.by_ref().take(MAX_TITLE_CHARS - 1).collect();
    if !chars.next().is_some_and(char::is_whitespace) {
        if let Some((boundary, _)) = title.char_indices().rfind(|(_, ch)| ch.is_whitespace()) {
            title.truncate(boundary);
        }
    }
    format!("{}…", title.trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn from_request(request: &str) -> String {
        work_title(TitleSources {
            request: Some(request),
            kind_name: "Sidekick research",
            ..TitleSources::default()
        })
    }

    #[test]
    fn a_caller_title_wins_over_drafts_and_requests() {
        let title = work_title(TitleSources {
            given: Some("  Retry  handling — 日本語 "),
            drafts: &["# Draft heading"],
            request: Some("Find retry handling. Explain it."),
            kind_name: "Mason work",
        });
        assert_eq!(title, "Retry  handling — 日本語");
        let long = format!("{} {}", "word ".repeat(15).trim_end(), "tail");
        let title = work_title(TitleSources {
            given: Some(&long),
            kind_name: "Mason work",
            ..TitleSources::default()
        });
        assert_eq!(title.chars().count(), MAX_TITLE_CHARS);
        assert!(title.ends_with('…'));
        let blank = work_title(TitleSources {
            given: Some("   "),
            request: Some("Find retry handling."),
            kind_name: "Mason work",
            ..TitleSources::default()
        });
        assert_eq!(blank, "Find retry handling.");
    }

    #[test]
    fn a_campaign_takes_its_stored_draft_heading_before_the_request() {
        let request = Some("draft: Rework the language library refire. Keep the tests.");
        let with_heading = work_title(TitleSources {
            drafts: &[
                "Intro text\n\n```md\n# Not a heading\n```\n\n## Example library refire\n\n# Later",
            ],
            request,
            kind_name: "Spec campaign",
            ..TitleSources::default()
        });
        assert_eq!(with_heading, "Example library refire");
        // Front matter can name the document even when its sections have headings too.
        let frontmatter = work_title(TitleSources {
            drafts: &["---\ntitle: \"Rich UI design\"\n---\n## Goal\nShip it\n"],
            request,
            kind_name: "Spec campaign",
            ..TitleSources::default()
        });
        assert_eq!(frontmatter, "Rich UI design");
        // The current draft is tried first, then the pre-draft.
        let fallback_document = work_title(TitleSources {
            drafts: &["no heading here", "# Pre-draft heading #"],
            request,
            kind_name: "Spec campaign",
            ..TitleSources::default()
        });
        assert_eq!(fallback_document, "Pre-draft heading");
        let without_heading = work_title(TitleSources {
            drafts: &["plain text only\n#hashtag is not a heading"],
            request,
            kind_name: "Spec campaign",
            ..TitleSources::default()
        });
        assert_eq!(without_heading, "Rework the language library refire.");
        let no_draft = work_title(TitleSources {
            request,
            kind_name: "Spec campaign",
            ..TitleSources::default()
        });
        assert_eq!(no_draft, "Rework the language library refire.");
    }

    #[test]
    fn requests_use_their_first_sentence() {
        for (request, expected) in [
            ("Read this. Then that.", "Read this."),
            ("Why retry? Explain it.", "Why retry?"),
            ("Check retry! Then report.", "Check retry!"),
            ("Read src/lib.rs for retries", "Read src/lib.rs for retries"),
            ("Read this\nThen that", "Read this"),
            ("  Read this\r\nThen that  ", "Read this"),
            ("\n\nShort   request", "Short request"),
        ] {
            assert_eq!(from_request(request), expected, "{request:?}");
        }
    }

    #[test]
    fn requests_drop_markdown_markers_and_label_prefixes() {
        for (request, expected) in [
            (
                "# Design review of the parser\nBody",
                "Design review of the parser",
            ),
            ("> - Check the build", "Check the build"),
            ("1. Run the gate", "Run the gate"),
            ("- [ ] Port the test", "Port the test"),
            (
                "**Task:** Review the `parser` change",
                "Review the parser change",
            ),
            ("Draft: Rich UI design note", "Rich UI design note"),
            ("Task: draft: Nested labels go", "Nested labels go"),
            (
                "---\n\n```sh\ncargo test\n```\n## Fix retries",
                "Fix retries",
            ),
            (
                "Repository worktree: /Users/example/worktrees/bg_1\nWhere is retry handled?",
                "Where is retry handled?",
            ),
            (
                "Repository worktree: /Users/example/worktrees/bg_1. Where is retry handled? Cite it.",
                "Where is retry handled?",
            ),
            (
                "Tasks: label words need a colon right after",
                "Tasks: label words need a colon right after",
            ),
        ] {
            assert_eq!(from_request(request), expected, "{request:?}");
        }
    }

    #[test]
    fn absolute_paths_shorten_to_their_file_names() {
        for (request, expected) in [
            (
                "Review /Users/example/proj/src/lib.rs for retries",
                "Review lib.rs for retries",
            ),
            (
                "Read `/abs/notes/plan.md`, then decide",
                "Read plan.md, then decide",
            ),
            (
                "Compare (~/specs/a.md) with /tmp/out/",
                "Compare (a.md) with out",
            ),
            ("draft: /Users/example/specs/example.md", "example.md"),
            (
                "Fetch https://example.com/a/b and 1/2 of it",
                "Fetch https://example.com/a/b and 1/2 of it",
            ),
        ] {
            assert_eq!(from_request(request), expected, "{request:?}");
        }
    }

    #[test]
    fn titles_cut_at_a_word_boundary_within_sixty_scalars() {
        assert_eq!(from_request(&"🦀".repeat(60)), "🦀".repeat(60));
        assert_eq!(
            from_request(&"🦀".repeat(61)),
            format!("{}…", "🦀".repeat(59))
        );
        let words = format!("{} {} extra", "a".repeat(29), "b".repeat(29));
        assert_eq!(
            from_request(&words),
            format!("{} {}…", "a".repeat(29), "b".repeat(29))
        );
        let partial_word = format!("{} {} extra", "a".repeat(29), "b".repeat(30));
        assert_eq!(from_request(&partial_word), format!("{}…", "a".repeat(29)));
        let sentence = "Investigate the provider catalog and the host registration lifecycle before changing anything.";
        let title = from_request(sentence);
        assert_eq!(
            title,
            "Investigate the provider catalog and the host registration…"
        );
        assert!(title.chars().count() <= MAX_TITLE_CHARS);
    }

    #[test]
    fn the_kind_name_is_used_when_nothing_is_left() {
        for request in [None, Some(""), Some("  \n---\n```\ncode only\n```\n> ")] {
            let title = work_title(TitleSources {
                request,
                kind_name: "Athena consult",
                ..TitleSources::default()
            });
            assert_eq!(title, "Athena consult", "{request:?}");
        }
    }
}
