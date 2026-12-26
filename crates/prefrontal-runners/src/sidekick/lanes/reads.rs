//! What a sidekick call read: the file lines that successful tool results of
//! a task's session returned, taken from its transcript, never from
//! model prose. The citation check compares an answer against these.

use std::path::{Component, Path, PathBuf};

use prefrontal_core::manager::canonical::CanonicalPart;
use serde_json::Value;

use crate::llm_runner_consumer::{
    LlmRunnerReadPage, LlmRunnerReadPageMessage, LlmRunnerReadPagePart,
};

/// Lines delivered by a successful tool.
/// Search headings and symbol ranges alone are not source contents.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub struct SourceRead {
    pub path: PathBuf,
    pub ranges: Vec<(usize, usize)>,
    pub revision: Option<String>,
    /// Returned bytes only; never reopened from disk for content checks.
    pub(super) text: String,
}

impl SourceRead {
    /// Pair returned source lines with their credited numbers, without filling
    /// gaps between search hits or including the tool's surrounding metadata.
    pub(super) fn returned_lines(&self) -> Vec<(usize, &str)> {
        let lines: Vec<_> = self
            .text
            .lines()
            .filter_map(|line| {
                let number = numbered(line)
                    .or_else(|| line.split_once(':').and_then(|(_, rest)| numbered(rest)))?;
                self.ranges
                    .iter()
                    .any(|(start, end)| *start <= number && number <= *end)
                    .then_some((number, line))
            })
            .collect();
        // Ranked search stores the single unnumbered body below its path:line
        // heading. Its line number is carried separately in the credited range.
        if lines.is_empty() && self.text.lines().count() == 1 {
            if let [(start, end)] = self.ranges.as_slice() {
                if start == end {
                    return vec![(*start, self.text.as_str())];
                }
            }
        }
        lines
    }
}

/// Accept a range only when every line is covered, including adjoining reads.
pub(super) fn covers(ranges: &[(usize, usize)], start: usize, end: usize) -> bool {
    if start == 0 || end < start {
        return false;
    }
    let mut ranges = ranges.to_vec();
    ranges.sort_unstable();
    let mut next = start;
    for (first, last) in ranges {
        if first > next {
            return false;
        }
        if last >= next {
            if last >= end {
                return true;
            }
            next = last + 1;
        }
    }
    false
}

pub fn key(root: &Path, path: &str) -> PathBuf {
    key_path(root, Path::new(path))
}

pub fn key_path(root: &Path, path: &Path) -> PathBuf {
    let path = root.join(path);
    // Evidence belongs to the absolute path the tool read, not to today's
    // symlink target. A returned file may since have changed or disappeared.
    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            _ => normalized.push(component.as_os_str()),
        }
    }
    normalized
}

fn output_text(value: &Value) -> Option<&str> {
    value
        .as_str()
        .or_else(|| value.get("text").and_then(Value::as_str))
}

fn numbered(line: &str) -> Option<usize> {
    let trimmed = line.trim_start();
    // Grep context neighbours arrive as `N- text` beside `N: text` hits; a
    // `N-M` span is a range statement, not one returned line.
    let end = trimmed.bytes().take_while(u8::is_ascii_digit).count();
    let (number, rest) = trimmed.split_at(end);
    let has_delimiter = rest.starts_with(':')
        || rest
            .strip_prefix('-')
            .is_some_and(|body| !body.starts_with(|c: char| c.is_ascii_digit()));
    if number.is_empty()
        || !has_delimiter
        || line.contains("[line truncated]")
        || line.ends_with("... (truncated)")
    {
        return None;
    }
    number.parse().ok().filter(|n| *n > 0)
}

/// Paths that can identify unlabelled numbered lines in a tool result.
/// Zoom's batch entries carry their own target; outline can name several
/// targets. A multi-file call must bind each section separately.
fn input_files(input: &Value) -> Vec<&str> {
    let mut files = Vec::new();
    for field in ["filePath", "path", "target", "paths", "targets", "batch"] {
        if let Some(value) = input.get(field) {
            let entries = value
                .as_array()
                .map_or_else(|| vec![value], |entries| entries.iter().collect());
            for entry in entries {
                if let Some(path) = entry.as_str().or_else(|| {
                    entry
                        .get("target")
                        .or_else(|| entry.get("path"))
                        .and_then(Value::as_str)
                }) {
                    files.push(path);
                }
            }
        }
    }
    files.sort();
    files.dedup();
    files
}

/// The one file an input scopes its hits to, when it names exactly one.
/// Bare `N: text` hits of a single-file grep or search belong to that file; hits scoped
/// to several files stay unattributed instead of guessed.
fn singular_input_file(input: &Value) -> Option<&str> {
    let files = input_files(input);
    (files.len() == 1).then(|| files[0])
}

/// Whether `text` reads as a file on its own: a directory separator, or a
/// file extension.
fn looks_like_file(text: &str) -> bool {
    let name = text.rsplit('/').next().unwrap_or(text);
    let dotted = name
        .rsplit_once('.')
        .is_some_and(|(_, ext)| ext.chars().any(char::is_alphabetic));
    (text.contains('/') || dotted) && text.chars().any(char::is_alphabetic)
}

/// A `path [kind]` file-group heading (`src/record.rs [exact]`): the path it
/// names. Symbol sections (`Record [struct] lines 20-80`) name no file and
/// return None; they keep the current file instead of ending its section.
fn file_kind_heading(line: &str) -> Option<&str> {
    let mut path = line;
    let mut stripped = false;
    while path.ends_with(']') {
        let open = path.rfind(" [")?;
        path = path[..open].trim_end();
        stripped = true;
    }
    if !stripped || path.is_empty() || path.contains(':') || !looks_like_file(path) {
        return None;
    }
    Some(path)
}

/// The file part of a zoom section, not the symbol's advertised range.
fn zoom_heading(line: &str) -> Option<&str> {
    let (path, rest) = line.split_once(':')?;
    let (range, _) = rest.split_once(" [")?;
    (looks_like_file(path)
        && !range.is_empty()
        && range.bytes().all(|c| c.is_ascii_digit() || c == b'-'))
    .then_some(path)
}

/// Whether `line` is a symbol section heading (`Record [struct] lines
/// 20-80`): it carries a line range but names no new file, so numbered
/// lines beneath it still belong to the current file.
fn is_symbol_section(line: &str) -> bool {
    line.contains(" [") && mentions_numbered_lines(line)
}

/// Whether `line` states a `line N` or `lines A-B` bound. Prose that merely
/// holds the word "line" does not count without the number after it.
fn mentions_numbered_lines(line: &str) -> bool {
    let bytes = line.as_bytes();
    let mut i = 0;
    while i + 4 <= bytes.len() {
        if bytes[i..].starts_with(b"line") {
            let mut j = i + 4;
            if bytes.get(j) == Some(&b's') {
                j += 1;
            }
            let start = j;
            while bytes.get(j) == Some(&b' ') {
                j += 1;
            }
            if j > start && bytes.get(j).is_some_and(u8::is_ascii_digit) {
                return true;
            }
            i = j.max(i + 1);
        } else {
            i += 1;
        }
    }
    false
}

pub fn paths_from_result(root: &Path, name: &str, input: &Value, output: &str) -> Vec<SourceRead> {
    let mut paths = Vec::new();
    let numbered_ranges = |text: &str| {
        text.lines()
            .filter_map(numbered)
            .map(|n| (n, n))
            .collect::<Vec<_>>()
    };
    let mut push =
        |path: &str, ranges: Vec<(usize, usize)>, revision: Option<String>, text: &str| {
            if !path.contains("://") && !ranges.is_empty() {
                paths.push(SourceRead {
                    path: key(root, path),
                    ranges,
                    revision,
                    text: text.to_string(),
                });
            }
        };
    match name {
        "read" | "read_json" | "zoom" | "outline" => {
            // A directory listing is not evidence of every file below it.
            // Only returned numbered content counts; do not reopen the path to
            // decide whether it is still a file when parsing the transcript.
            let files = input_files(input);
            if let [path] = files.as_slice() {
                push(path, numbered_ranges(output), None, output);
            } else {
                let mut heading = None;
                for line in output.lines() {
                    if let Some(n) = numbered(line) {
                        if let Some(path) = heading {
                            push(path, vec![(n, n)], None, line);
                        }
                    } else if !line.starts_with(char::is_whitespace) {
                        // Source lines are numbered, so a reference inside one
                        // cannot rebind the next batch section.
                        let section = zoom_heading(line).or_else(|| file_kind_heading(line));
                        if let Some(section) = section {
                            // A tool may print a root-relative heading even when
                            // the request named the same file absolutely.
                            heading = files
                                .iter()
                                .copied()
                                .find(|path| key(root, path) == key(root, section));
                        } else if files.contains(&line) {
                            heading = Some(line);
                        }
                    }
                }
            }
        }
        "git_history" if input.get("op").and_then(Value::as_str) == Some("show") => {
            if output.lines().any(|line| numbered(line).is_some()) {
                if let Some(path) = input
                    .get("rev")
                    .and_then(Value::as_str)
                    .and_then(|rev| rev.split_once(':').map(|(_, path)| path))
                    .or_else(|| input.get("path").and_then(Value::as_str))
                {
                    let rev = input.get("rev").and_then(Value::as_str).unwrap_or("HEAD");
                    let revision = (rev.split_once(':').map_or(rev, |(revision, _)| revision)
                        != "WORKTREE")
                        .then(|| {
                            rev.split_once(':')
                                .map_or(rev, |(revision, _)| revision)
                                .to_string()
                        });
                    // With rev:file, an absolute path argument selects a linked
                    // checkout before the tool resolves file. Record that same
                    // scope, not a same-named file in the reader's default root.
                    let selected = if input
                        .get("rev")
                        .and_then(Value::as_str)
                        .is_some_and(|rev| rev.contains(':'))
                        && input
                            .get("path")
                            .and_then(Value::as_str)
                            .is_some_and(|path| Path::new(path).is_absolute())
                    {
                        crate::forwarding_provider::reader_tools::history_scope(root, input)
                            .ok()
                            .map(|(root, _)| root)
                    } else {
                        Some(root.to_path_buf())
                    };
                    if let Some(selected) = selected {
                        // The tool's identity notice also credits the checkout
                        // path, but only for complete numbered lines it returned.
                        if let Some((copy, checkout)) = output
                            .lines()
                            .next()
                            .and_then(|line| line.strip_prefix("Same as the checkout's copy of "))
                            .and_then(|line| line.strip_suffix("; read it there."))
                            .zip(
                                output
                                    .lines()
                                    .find_map(|line| line.strip_prefix("Checkout: ")),
                            )
                        {
                            push(
                                &key(Path::new(checkout), copy).to_string_lossy(),
                                numbered_ranges(output),
                                None,
                                output,
                            );
                        }
                        push(
                            &key(&selected, path).to_string_lossy(),
                            numbered_ranges(output),
                            revision,
                            output,
                        );
                    }
                }
            }
        }
        "grep" | "search" => {
            let mut heading: Option<&str> = None;
            // A search scoped to one file returns bare `N: text` hits with the
            // file only in the input. Attribute those hits to that file; hits
            // scoped to several files stay unattributed instead of guessed.
            let scoped = singular_input_file(input);
            let lines: Vec<_> = output.lines().collect();
            for (index, line) in lines.iter().enumerate() {
                // Grep emits a file heading then numbered matches; search emits
                // path:line [match kind]. Do not parse references inside source
                // lines as new reads, nor admit the searched directory itself.
                if let Some(n) = numbered(line) {
                    if let Some(path) = heading.or(scoped) {
                        push(path, vec![(n, n)], None, line);
                    }
                    continue;
                }
                if line.starts_with(char::is_whitespace) {
                    continue;
                }
                if line.is_empty() {
                    heading = None;
                    continue;
                }
                if lines
                    .get(index + 1)
                    .is_some_and(|next| numbered(next).is_some())
                    && !line.contains(" [")
                {
                    heading = Some(*line);
                    continue;
                }
                if let Some((path, rest)) = line.split_once(':') {
                    // Ranked search returns one numbered source line below a
                    // path:N [match kind] heading. A heading without text does
                    // not prove the line was seen. Flat grep emits path:N:text.
                    let number = rest
                        .split(|c: char| !c.is_ascii_digit())
                        .next()
                        .unwrap_or("");
                    if let Ok(n) = number.parse::<usize>() {
                        let tail = &rest[number.len()..];
                        if tail.starts_with(':') && !line.contains("[line truncated]") {
                            push(path, vec![(n, n)], None, line);
                        } else if tail.starts_with(" [")
                            && lines.get(index + 1).is_some_and(|next| {
                                next.starts_with(char::is_whitespace)
                                    && !next.trim().is_empty()
                                    && !next.contains("[line truncated]")
                                    && !next.ends_with("... (truncated)")
                            })
                        {
                            push(path, vec![(n, n)], None, lines[index + 1]);
                        }
                    }
                    heading = None;
                    continue;
                }
                // A `path [kind]` file group heads its file's hits; a symbol
                // section (`Name [kind] lines X-Y`) keeps the current file.
                // Anything else ends the section instead of inheriting it.
                if let Some(file) = file_kind_heading(line) {
                    heading = Some(file);
                } else if !is_symbol_section(line) {
                    heading = None;
                }
            }
        }
        _ => {}
    }
    paths
}

/// Failed, unanswered and listing-only calls do not authorize source citations.
pub(super) fn successful_calls(page: &LlmRunnerReadPage) -> Vec<(&str, &Value, &str)> {
    successful_message_calls(&page.messages)
}

fn successful_message_calls(messages: &[LlmRunnerReadPageMessage]) -> Vec<(&str, &Value, &str)> {
    paired_calls(messages)
        .into_iter()
        .flat_map(|call| {
            call.content
                .text(call.is_error)
                .map(move |output| (call.name, call.input, output))
        })
        .collect()
}

struct AnsweredCall<'a> {
    name: &'a str,
    input: &'a Value,
    content: ResultContent<'a>,
    is_error: bool,
}

#[derive(Clone, Copy)]
enum ResultContent<'a> {
    Inline(&'a Value),
    Blocks(&'a Value),
}

impl<'a> ResultContent<'a> {
    fn text(self, is_error: bool) -> impl Iterator<Item = &'a str> {
        let (inline, blocks) = match self {
            Self::Inline(value) => (result_text(value, is_error), None),
            Self::Blocks(value) => (None, value.as_array().filter(|_| !is_error)),
        };
        // Don't merge separate blocks into a source line the reader never saw.
        inline.into_iter().chain(
            blocks
                .into_iter()
                .flatten()
                .filter(|part| part["type"] == "text")
                .filter_map(|part| part["text"].as_str()),
        )
    }
}

/// The absolute paths named by calls whose result was an error: a read the
/// session's tools refused, typically because the path lies outside the
/// checkout the task is bound at. Only relative paths that go above the binding
/// can name another checkout.
pub fn refused_paths(root: &Path, page: &LlmRunnerReadPage) -> Vec<PathBuf> {
    refused_message_paths(root, &page.messages)
}

/// [`refused_paths`] of a message range that starts at a step boundary.
pub fn refused_message_paths(root: &Path, messages: &[LlmRunnerReadPageMessage]) -> Vec<PathBuf> {
    let mut paths: Vec<PathBuf> = paired_calls(messages)
        .into_iter()
        .filter(|call| {
            call.is_error
                || matches!(call.content, ResultContent::Inline(value) if value["kind"] == "error")
        })
        .flat_map(|call| input_paths(call.input))
        .filter_map(|path| {
            if let Some(rest) = path.strip_prefix("~/") {
                return crate::user_home().map(|home| key_path(&home, Path::new(rest)));
            }
            let input = Path::new(&path);
            let path = key_path(root, input);
            (input.is_absolute() || !path.starts_with(root)).then_some(path)
        })
        .collect();
    paths.sort();
    paths.dedup();
    paths
}

/// Every input path, including the file part of a `rev:path` revision.
fn input_paths(input: &Value) -> Vec<String> {
    let mut paths: Vec<String> = input_files(input).into_iter().map(str::to_owned).collect();
    if let Some((_, path)) = input
        .get("rev")
        .and_then(Value::as_str)
        .and_then(|rev| rev.split_once(':'))
    {
        paths.push(path.to_owned());
    }
    paths
}

/// Each answered call's name, input, result content and error flag.
/// Broca stores a result block per call in the step's planned order, so prefer
/// the matching block at that position even when the model repeated an id.
/// An out-of-order result answers the first unanswered call with the same id.
/// A result without an id pairs with nothing.
fn paired_calls(messages: &[LlmRunnerReadPageMessage]) -> Vec<AnsweredCall<'_>> {
    // The current step's calls: id, name, input, and whether a block answered it.
    let mut step: Vec<(Option<&str>, &str, &Value, bool)> = Vec::new();
    // Result blocks seen since the step's assistant message.
    let mut position = 0;
    let mut results = Vec::new();
    for message in messages {
        if message.role == "assistant" {
            step.clear();
            position = 0;
        }
        for (index, part) in message.parts.iter().enumerate() {
            let id = message.tool_call_ids.get(&index).map(String::as_str);
            match part {
                LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall {
                    name,
                    input,
                    call_id,
                    ..
                }) => {
                    step.push((id.or(call_id.as_deref()), name.as_str(), input, false));
                }
                LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult {
                    content,
                    is_error,
                    ..
                }) => {
                    let at = position;
                    position += 1;
                    let Some(id) = id else {
                        continue;
                    };
                    let answers =
                        |call: &(Option<&str>, &str, &Value, bool)| !call.3 && call.0 == Some(id);
                    let Some(call) = step
                        .get(at)
                        .filter(|call| answers(call))
                        .map(|_| at)
                        .or_else(|| step.iter().position(answers))
                    else {
                        continue;
                    };
                    step[call].3 = true;
                    // OpenCode, Claude Code and Pi return typed text blocks.
                    let content = if content.is_array()
                        && matches!(message.role.as_str(), "assistant" | "user" | "toolResult")
                    {
                        ResultContent::Blocks(content)
                    } else {
                        ResultContent::Inline(content)
                    };
                    results.push(AnsweredCall {
                        name: step[call].1,
                        input: step[call].2,
                        content,
                        is_error: *is_error,
                    });
                }
                _ => {}
            }
        }
    }
    results
}

/// The text of a tool result that may serve as evidence: none for an error
/// result or for content that is not text.
pub fn result_text(content: &Value, is_error: bool) -> Option<&str> {
    if is_error || content.get("kind").and_then(Value::as_str) == Some("error") {
        return None;
    }
    output_text(content)
}

pub fn from_transcript(root: &Path, page: &LlmRunnerReadPage) -> Vec<SourceRead> {
    from_calls(root, successful_calls(page))
}

/// Extract evidence from a message range that starts at a step boundary.
pub fn from_transcript_messages(
    root: &Path,
    messages: &[LlmRunnerReadPageMessage],
) -> Vec<SourceRead> {
    from_calls(root, successful_message_calls(messages))
}

/// The sources that successful calls returned.
pub fn from_calls<'a>(
    root: &Path,
    calls: impl IntoIterator<Item = (&'a str, &'a Value, &'a str)>,
) -> Vec<SourceRead> {
    let mut sources: Vec<_> = calls
        .into_iter()
        .flat_map(|(name, input, output)| paths_from_result(root, name, input, output))
        .collect();
    sources.sort();
    sources.dedup();
    sources
}

#[cfg(test)]
mod thalamus_reads_tests;

#[cfg(any(test, feature = "test-support"))]
#[cfg_attr(not(test), allow(dead_code, unused_imports))]
pub mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn thalamus_tool_result_errors_sidekick_counts_only_the_successful_call() {
        use crate::thalamus_tool_result_errors_samples::{samples, RESULT_TEXT};

        for (name, sample) in samples() {
            let failed = name.ends_with("-true");
            let page =
                crate::llm_runner_consumer::contract_read_reply(sample["session_read"].clone())
                    .unwrap_or_else(|error| panic!("{name}: {error}"));
            let answered = paired_calls(&page.messages);
            let errors: Vec<_> = answered.iter().map(|call| call.is_error).collect();
            assert_eq!(
                errors,
                if failed {
                    vec![false, true]
                } else {
                    vec![false]
                },
                "{name}"
            );
            // The failed capture includes the earlier successful call as a control.
            assert_eq!(
                successful_calls(&page),
                [("probe_no_properties", &json!({}), RESULT_TEXT)],
                "{name}"
            );
        }
    }

    pub fn tool_read(root: &Path, name: &str, input: Value, output: &str) -> Vec<SourceRead> {
        let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({"history_version":1,"incarnation":"sources-record","lineage_state":{},"messages":[
            {"ordinal":1,"mid":"m1","message":{"role":"assistant","content":[{"type":"tool_call","tool_call_id":"evidence","tool_name":name,"input":input}]}},
            {"ordinal":2,"mid":"m2","message":{"role":"tool","content":[{"type":"tool_result","tool_call_id":"evidence","output":{"kind":"text","text":output}}]}}
        ]})).unwrap();
        from_transcript(root, &page)
    }

    #[test]
    fn search_evidence_contains_only_returned_lines_not_heading_ranges_or_prose_paths() {
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-search-lines");
        let reads = tool_read(scratch.path(), "search", json!({"pattern":"expires_at_ms"}),
            "crates/credentials-module/src/bin/credentials_cli.rs:1790 [lexical match]\n      let expires_at_ms = parse_expiry();\n\nsrc/record.rs [exact]\n  Record [struct] lines 20-80\n      struct Record {\n\nsrc/empty.rs:3 [lexical match]\n\nFound 3 result(s).");
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0].ranges, [(1790, 1790)]);
        assert!(!covers(&reads[0].ranges, 1771, 1797));
    }

    #[test]
    fn single_file_grep_hits_without_a_path_heading_count_for_that_file() {
        // A grep scoped to one file returns bare `N: text` hits with the file
        // only in the input, GNU-style. Those lines were returned; dropping
        // them flags every citation of the file.
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-solo-grep");
        let reads = tool_read(
            scratch.path(),
            "grep",
            json!({"path":"solo.rs","pattern":"expiry"}),
            "10: one\n11: two\n",
        );
        let ranges: Vec<_> = reads
            .iter()
            .filter(|r| r.path == key(scratch.path(), "solo.rs"))
            .flat_map(|r| r.ranges.iter().copied())
            .collect();
        assert_eq!(ranges, [(10, 10), (11, 11)]);
    }

    #[test]
    fn exact_file_sections_attribute_their_numbered_lines() {
        // A `path [exact]` file-group heading carries no `path:N` to parse,
        // but the numbered lines beneath it are that file's returned lines.
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-exact-section");
        let reads = tool_read(
            scratch.path(),
            "search",
            json!({"pattern":"Exact"}),
            "src/exact.rs [exact]\n  20: struct Exact {\n  21: }\n",
        );
        let ranges: Vec<_> = reads
            .iter()
            .filter(|r| r.path == key(scratch.path(), "src/exact.rs"))
            .flat_map(|r| r.ranges.iter().copied())
            .collect();
        assert_eq!(ranges, [(20, 20), (21, 21)]);
    }

    #[test]
    fn symbol_sections_attribute_their_numbered_lines_to_the_scoped_file() {
        // An outline names symbols with ranges, not file paths. Numbered
        // source lines beneath a symbol section belong to the scoped file.
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-symbol-section");
        let reads = tool_read(
            scratch.path(),
            "outline",
            json!({"path":"sym.rs"}),
            "Thing [struct] lines 30-31\n30: struct Thing {\n31: }\n",
        );
        let ranges: Vec<_> = reads
            .iter()
            .filter(|r| r.path == key(scratch.path(), "sym.rs"))
            .flat_map(|r| r.ranges.iter().copied())
            .collect();
        assert_eq!(ranges, [(30, 30), (31, 31)]);
    }

    #[test]
    fn grep_context_lines_count_as_returned_lines() {
        // `grep -C` marks neighbours `N-`: they are returned lines too.
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-grep-context");
        let reads = tool_read(
            scratch.path(),
            "grep",
            json!({"path":"ctx.rs","pattern":"hit"}),
            "10: hit\n11- context with a colon: and src/unread.rs:99\n12- context\n",
        );
        let ranges: Vec<_> = reads
            .iter()
            .filter(|r| r.path == key(scratch.path(), "ctx.rs"))
            .flat_map(|r| r.ranges.iter().copied())
            .collect();
        assert_eq!(ranges, [(10, 10), (11, 11), (12, 12)]);
    }

    #[test]
    fn ambiguous_scopes_and_bare_ranges_stay_unattributed() {
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-ambiguous-scope");
        // Bare hits across several scoped files cannot be told apart: guess none.
        assert!(tool_read(
            scratch.path(),
            "grep",
            json!({"paths":["a.rs","b.rs"],"pattern":"x"}),
            "10: x\n",
        )
        .is_empty());
        // A range statement alone returns no source lines.
        assert!(tool_read(
            scratch.path(),
            "search",
            json!({"pattern":"Rec"}),
            "src/r.rs [exact]\n  Rec [struct] lines 20-80\n",
        )
        .is_empty());
    }

    #[test]
    fn read_ranges_and_disjoint_grep_matches_do_not_authorize_unseen_lines() {
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-returned-lines");
        let reads = tool_read(scratch.path(), "grep", json!({"path":"src","pattern":"expiry"}),
            "src/cli.rs\n1771: cookie_kind\n1797: rejects_expiry\n\nsrc/other.rs:9: expiry\n\nFound 3 matches");
        let ranges: Vec<_> = reads
            .iter()
            .filter(|r| r.path == key(scratch.path(), "src/cli.rs"))
            .flat_map(|r| r.ranges.iter().copied())
            .collect();
        assert!(covers(&ranges, 1771, 1771));
        assert!(!covers(&ranges, 1771, 1797));
        assert_eq!(
            tool_read(
                scratch.path(),
                "read",
                json!({"filePath":"src/cli.rs","startLine":1771,"endLine":1797}),
                "1771: only one line returned"
            )[0]
            .ranges,
            [(1771, 1771)]
        );
    }

    #[test]
    fn batch_zoom_attributes_numbered_sections_not_embedded_filenames() {
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-batch-zoom");
        let reads = tool_read(scratch.path(),"zoom",json!({"targets":[{"path":"src/one.rs","symbol":"one"},{"path":"src/two.rs","symbol":"two"}]}),
            "src/one.rs:10-11 [function one]\n10: // reference src/two.rs:20\n11: fn one() {}\n\nsrc/two.rs:30 [function two]\n30: fn two() {}");
        assert!(reads
            .iter()
            .filter(|r| r.path == key(scratch.path(), "src/one.rs"))
            .all(|r| r.ranges[0].0 <= 11));
        assert_eq!(
            reads
                .iter()
                .filter(|r| r.path == key(scratch.path(), "src/two.rs"))
                .flat_map(|r| r.ranges.iter().copied())
                .collect::<Vec<_>>(),
            [(30, 30)]
        );
    }

    #[test]
    fn current_batch_and_array_targets_keep_each_files_returned_lines() {
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-current-targets");
        let root = scratch.path();
        for (tool, input) in [
            (
                "zoom",
                json!({"batch":[{"target":root.join("src/one.rs"),"symbols":"one"},{"target":"src/two.rs","symbols":"two"}]}),
            ),
            ("outline", json!({"target":["src/one.rs","src/two.rs"]})),
        ] {
            let reads = tool_read(root, tool, input,
                "src/one.rs:10-12 [function one]\n10: // mentions src/two.rs:99\n11: fn one() {}\n\nsrc/two.rs:30-40 [function two]\n30: fn two() {}\n");
            let ranges = |path| {
                reads
                    .iter()
                    .filter(|read| read.path == key(root, path))
                    .flat_map(|read| read.ranges.iter().copied())
                    .collect::<Vec<_>>()
            };
            assert_eq!(ranges("src/one.rs"), [(10, 10), (11, 11)], "{tool}");
            assert_eq!(ranges("src/two.rs"), [(30, 30)], "{tool}");
        }
    }

    #[test]
    fn range_headings_and_truncated_search_lines_do_not_credit_unseen_contents() {
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-unseen-search");
        assert!(tool_read(scratch.path(), "search", json!({"pattern":"foo"}),
            "src/one.rs:10 [lexical match]\n      fn foo() { [line truncated]\n\nsrc/two.rs [exact]\n  café [function] lines 30-40\n").is_empty());
    }

    #[test]
    fn reader_sources_require_successful_content_reads_not_inputs_or_embedded_references() {
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-reader-sources");
        let root = scratch.path();
        for file in ["read.json", "failed.json", "unread.json", "search.rs"] {
            std::fs::write(root.join(file), "source\n").unwrap();
        }
        let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({"history_version":1,"incarnation":"sources-record","lineage_state":{},"messages":[
            {"ordinal":1,"mid":"m1","message":{"role":"assistant","content":[
                {"type":"text","text":"unread.json:1"},
                {"type":"tool_call","tool_call_id":"ok","tool_name":"read","input":{"filePath":"read.json"}},
                {"type":"tool_call","tool_call_id":"bad","tool_name":"read","input":{"filePath":"failed.json"}},
                {"type":"tool_call","tool_call_id":"listing","tool_name":"read","input":{"filePath":"."}},
                {"type":"tool_call","tool_call_id":"grep","tool_name":"grep","input":{"path":".","pattern":"unread.json"}}
            ]}},
            {"ordinal":2,"mid":"m2","message":{"role":"tool","content":[
                {"type":"tool_result","tool_call_id":"bad","is_error":true,"output":{"kind":"error","message":"file not found"}},
                {"type":"tool_result","tool_call_id":"ok","output":{"kind":"text","text":"1: reference unread.json:1, not a read"}},
                {"type":"tool_result","tool_call_id":"listing","output":{"kind":"text","text":"read.json\nfailed.json\nunread.json"}},
                {"type":"tool_result","tool_call_id":"grep","output":{"kind":"text","text":"search.rs\n1: // refers to unread.json:1"}}
            ]}}
        ]})).unwrap();
        let paths = from_transcript(root, &page);
        assert_eq!(
            paths.iter().map(|read| &read.path).collect::<Vec<_>>(),
            vec![&key(root, "read.json"), &key(root, "search.rs")]
        );
        assert!(paths
            .iter()
            .all(|read| read.ranges == [(1, 1)] && read.revision.is_none()));
    }

    #[test]
    fn broca_tool_routes_1128_location_line_is_not_citation_evidence() {
        use crate::llm_runner_consumer::{parse_envelope, read_page_from_wire_value};

        let root = Path::new("/checkout");
        let complete = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-tool-routes-1128/session_read.reply.json"
        ));
        let interrupted = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-tool-routes-1128/interrupted_session_read.reply.json"
        ));
        let answered_error = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-tool-routes-1128/session_read_answered_error.reply.json"
        ));
        let complete =
            read_page_from_wire_value(parse_envelope("session.read", complete).unwrap()).unwrap();
        let interrupted =
            read_page_from_wire_value(parse_envelope("session.read", interrupted).unwrap())
                .unwrap();
        let answered_error =
            read_page_from_wire_value(parse_envelope("session.read", answered_error).unwrap())
                .unwrap();
        assert!(successful_calls(&complete).contains(&(
            "read",
            &serde_json::json!({"machine":"laptop","path":"notes.txt"}),
            "file contents\nRan on laptop.",
        )));
        assert!(successful_calls(&interrupted).is_empty());
        assert!(
            matches!(paired_calls(&answered_error.messages).as_slice(), [call] if call.is_error)
        );
        assert!(successful_calls(&answered_error).is_empty());
        for page in [complete, interrupted, answered_error] {
            let evidence = from_transcript(root, &page);
            assert!(
                evidence.is_empty(),
                "unnumbered outputs cannot authorize a citation"
            );
            assert!(
                !super::super::citations::check("See notes.txt:1.", root, &evidence).is_empty()
            );
        }
    }

    #[test]
    fn broca_read_role_sidekick_source_scan() {
        use crate::broca_read_role_samples as samples;
        let scratch = prefrontal_core_store::ScratchDir::new("broca-read-role-sidekick-scan");
        for (name, answer) in samples::reads() {
            let page =
                crate::llm_runner_consumer::read_page_from_wire_value(answer.clone()).unwrap();
            let legacy = crate::llm_runner_consumer::read_page_from_wire_value(
                samples::without_roles(answer),
            )
            .unwrap();
            assert_eq!(successful_calls(&page), successful_calls(&legacy), "{name}");
            assert_eq!(
                from_transcript(scratch.path(), &page),
                from_transcript(scratch.path(), &legacy),
                "{name}"
            );
            let calls = successful_calls(&page);
            if page.messages.len() == 4 {
                assert_eq!(
                    calls,
                    [("work", &serde_json::json!({}), "worked")],
                    "{name}"
                );
            } else {
                assert!(
                    calls.is_empty(),
                    "single-entry pages cannot pair calls and results: {name}"
                );
            }
        }
    }

    #[test]
    fn broca_send_ids_sidekick_source_scan() {
        use crate::broca_send_ids_samples as samples;
        use crate::llm_runner_consumer::read_snapshot_from_page;
        let scratch = prefrontal_core_store::ScratchDir::new("broca-send-ids-sidekick-scan");
        for name in samples::READS {
            let before = crate::llm_runner_consumer::read_page_from_wire_value(samples::body(
                "before", name,
            ))
            .unwrap();
            let after =
                crate::llm_runner_consumer::read_page_from_wire_value(samples::body("after", name))
                    .unwrap();
            assert_eq!(after.messages.len(), 15);
            assert_eq!(
                read_snapshot_from_page(before.clone()).messages,
                read_snapshot_from_page(after.clone()).messages,
                "{name}"
            );
            assert!(
                before
                    .messages
                    .iter()
                    .all(|row| row.delivery_origin.send_id().is_none()),
                "{name}"
            );
            assert_eq!(
                after
                    .messages
                    .iter()
                    .filter_map(|row| row.delivery_origin.send_id())
                    .collect::<Vec<_>>(),
                [
                    "keyed-send",
                    "steer-send",
                    "ordered-steer-send",
                    "system-send",
                    "sub-unkeyed",
                    "queued-send",
                    "idle-send"
                ],
                "{name}"
            );
            assert_eq!(
                successful_calls(&before),
                successful_calls(&after),
                "{name}"
            );
            assert_eq!(
                from_transcript(scratch.path(), &before),
                from_transcript(scratch.path(), &after),
                "{name}"
            );
            assert!(
                successful_calls(&after).is_empty(),
                "text-only samples contain no source calls: {name}"
            );
        }
    }

    #[test]
    fn refused_paths_are_the_absolute_paths_of_failed_calls_only() {
        let scratch = prefrontal_test_support::ScratchDir::new("sidekick-refused-paths");
        let sibling = scratch.join("example-sibling/docs/contract.md");
        let history = scratch.join("ios/Quotas/Q.swift");
        let accepted = scratch.join("desktop/a.rs");
        let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({"history_version":1,"incarnation":"sources-record","lineage_state":{},"messages":[
            {"ordinal":1,"mid":"m1","message":{"role":"assistant","content":[
                {"type":"tool_call","tool_call_id":"sibling","tool_name":"read","input":{"filePath":sibling}},
                {"type":"tool_call","tool_call_id":"relative","tool_name":"read","input":{"filePath":"missing.rs"}},
                {"type":"tool_call","tool_call_id":"history","tool_name":"git_history","input":{"op":"show","rev":format!("WORKTREE:{}", history.display())}},
                {"type":"tool_call","tool_call_id":"ok","tool_name":"read","input":{"filePath":accepted}}
            ]}},
            {"ordinal":2,"mid":"m2","message":{"role":"tool","content":[
                {"type":"tool_result","tool_call_id":"sibling","is_error":true,"output":{"kind":"error","message":"path outside project root"}},
                {"type":"tool_result","tool_call_id":"relative","is_error":true,"output":{"kind":"error","message":"file not found"}},
                {"type":"tool_result","tool_call_id":"history","is_error":true,"output":{"kind":"error","message":"path outside sidekick binding checkout"}},
                {"type":"tool_result","tool_call_id":"ok","output":{"kind":"text","text":"1: fn a() {}"}}
            ]}}
        ]})).unwrap();
        assert_eq!(
            refused_paths(&scratch.join("desktop"), &page),
            [sibling, history]
        );
    }

    #[test]
    fn a_repeated_call_id_takes_the_result_at_its_own_position() {
        // Broca dispatches the first of two calls sharing a model id and gives the
        // repeat a synthetic error block of its own, in planned order. Only the first
        // call's file was read; the repeat's file must not inherit that text.
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-repeated-call-id");
        let root = scratch.path();
        let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({"history_version":1,"incarnation":"sources-record","lineage_state":{},"messages":[
            {"ordinal":1,"mid":"m1","message":{"role":"assistant","content":[
                {"type":"tool_call","tool_call_id":"dup","tool_name":"read","input":{"filePath":"a.rs"}},
                {"type":"tool_call","tool_call_id":"dup","tool_name":"read","input":{"filePath":"b.rs"}}
            ]}},
            {"ordinal":2,"mid":"m2","message":{"role":"tool","content":[
                {"type":"tool_result","tool_call_id":"dup","output":{"kind":"text","text":"1: fn a() {}"}},
                {"type":"tool_result","tool_call_id":"dup","is_error":true,"output":{"kind":"error","message":"duplicate tool_call_id from provider"}}
            ]}},
            // A later step may reuse the id; its result answers its own call.
            {"ordinal":3,"mid":"m3","message":{"role":"assistant","content":[
                {"type":"tool_call","tool_call_id":"dup","tool_name":"read","input":{"filePath":"c.rs"}}
            ]}},
            {"ordinal":4,"mid":"m4","message":{"role":"tool","content":[
                {"type":"tool_result","tool_call_id":"dup","output":{"kind":"text","text":"1: fn c() {}"}}
            ]}}
        ]})).unwrap();
        let reads = from_transcript(root, &page);
        assert_eq!(
            reads
                .iter()
                .map(|read| (&read.path, read.text.as_str()))
                .collect::<Vec<_>>(),
            [
                (&key(root, "a.rs"), "1: fn a() {}"),
                (&key(root, "c.rs"), "1: fn c() {}"),
            ]
        );
    }
    #[test]
    fn reader_sources_include_numbered_historical_blobs_absent_from_working_tree() {
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-historical-sources");
        let page = crate::llm_runner_consumer::read_page_from_wire_value(json!({"history_version":1,"incarnation":"sources-record","lineage_state":{},"messages":[
            {"ordinal":1,"mid":"m1","message":{"role":"assistant","content":[
                {"type":"tool_call","tool_call_id":"history","tool_name":"git_history","input":{"op":"show","rev":"abc123:src/deleted.rs"}}
            ]}},
            {"ordinal":2,"mid":"m2","message":{"role":"tool","content":[
                {"type":"tool_result","tool_call_id":"history","output":{"kind":"text","text":"1: historical blob"}}
            ]}}
        ]})).unwrap();
        assert_eq!(
            from_transcript(scratch.path(), &page),
            vec![SourceRead {
                path: key(scratch.path(), "src/deleted.rs"),
                ranges: vec![(1, 1)],
                revision: Some("abc123".into()),
                text: "1: historical blob".into()
            }]
        );
    }

    // Retargets a real file symlink, which Windows cannot create without enabling developer mode or granting a privilege.
    #[cfg(unix)]
    #[test]
    fn returned_sources_keep_the_tool_path_without_reopening_it() {
        let scratch = prefrontal_core_store::ScratchDir::new("sidekick-stable-read-path");
        let root = scratch.path();
        let original = root.join("original.ts");
        let replacement = root.join("replacement.ts");
        let alias = root.join("read.ts");
        std::fs::write(&original, "original\n").unwrap();
        std::fs::write(&replacement, "replacement\n").unwrap();
        std::os::unix::fs::symlink(&original, &alias).unwrap();
        let observed = tool_read(root, "read", json!({"filePath":alias}), "1: original");
        assert_eq!(observed[0].path, alias);
        std::fs::remove_file(&alias).unwrap();
        std::os::unix::fs::symlink(&replacement, &alias).unwrap();
        assert_eq!(
            tool_read(root, "read", json!({"filePath":alias}), "1: original"),
            observed
        );
        std::fs::remove_file(&alias).unwrap();
        std::fs::create_dir(&alias).unwrap();
        assert_eq!(
            tool_read(root, "read", json!({"filePath":alias}), "1: original"),
            observed
        );
        assert!(tool_read(
            root,
            "read",
            json!({"filePath":root}),
            "original.ts\nread.ts/\nreplacement.ts"
        )
        .is_empty());
    }
}
