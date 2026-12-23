use super::validation::{EvidenceRuntimeError, RECORD_EVIDENCE_TEXT_FIELD_LIMIT};
use crate::consult::service_items::{EvidenceIncludeRecord, EvidenceSelection};
use prefrontal_base::text_bounds::truncate_utf8_bytes;
use prefrontal_core::consult::MAX_READ_HARD_LINE_CEILING;
use prefrontal_core::evidence::types::{
    EvidencePayload, EvidenceUnitDraft, LineRange, SnippetEvidence, REPLY_SNIPPET_ID_KEY,
    REPLY_SNIPPET_PART_OF_KEY,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const MAX_SNIPPET_TOKENS: usize = 8_000;

const MIN_SNIPPET_TOKENS: usize = 500;

pub const TRUNCATION_MARKER_PREFIX: &str = "[truncated at line ";

pub fn snippet_token_ceiling(remaining_package_budget: usize, requested: Option<u32>) -> usize {
    let budget_ceiling = remaining_package_budget
        .saturating_div(4)
        .min(MAX_SNIPPET_TOKENS)
        .max(MIN_SNIPPET_TOKENS);
    requested
        .map(|tokens| (tokens as usize).max(1).min(budget_ceiling))
        .unwrap_or(budget_ceiling)
}

#[derive(Debug)]
pub struct ResolvedSnippet {
    pub text: String,
    pub actual_end_line: u32,
    pub total_lines: usize,
    /// Relative path actually read. Differs from the citation only when a
    /// crate- or package-relative path was rebased onto one workspace member.
    pub resolved_path: String,
    /// Workspace member or `packages/<name>` directory that supplied the file.
    /// `None` means the citation already existed under the gather root.
    pub resolved_via: Option<String>,
    /// sha256 of the whole file the text was cut from, taken from the same
    /// read.
    pub source_sha256: String,
}

struct ResolvedSnippetPath {
    abs_path: PathBuf,
    rel_path: String,
    resolved_via: Option<String>,
}

pub fn mechanical_omitted_ranges(
    start_line: u32,
    actual_end_line: u32,
    total_lines: usize,
    text: &str,
) -> Vec<LineRange> {
    if !text
        .lines()
        .any(|line| line.starts_with(TRUNCATION_MARKER_PREFIX))
    {
        return Vec::new();
    }
    let total_lines = u32::try_from(total_lines).unwrap_or(u32::MAX);
    let range_start = if actual_end_line == start_line && total_lines == actual_end_line {
        actual_end_line
    } else {
        actual_end_line.saturating_add(1)
    };
    vec![LineRange {
        start_line: range_start,
        end_line: total_lines.max(range_start),
    }]
}

pub fn stamp_resolved_snippet(draft: &mut EvidenceUnitDraft, resolved: ResolvedSnippet) {
    let EvidencePayload::Snippet(snippet) = &mut draft.payload else {
        return;
    };
    let total_lines = resolved.total_lines;
    snippet.text = resolved.text;
    snippet.end_line = resolved.actual_end_line;
    snippet.file_total_lines = total_lines as u32;
    snippet.source_sha256 = Some(resolved.source_sha256);
    if let Some(via) = resolved.resolved_via {
        snippet.path = resolved.resolved_path;
        if let Some(args) = draft.source.args.as_object_mut() {
            args.insert("resolvedVia".to_string(), json!(via));
        }
    }
    apply_resolved_snippet_extent(snippet, total_lines);
}

pub fn apply_resolved_snippet_extent(snippet: &mut SnippetEvidence, total_lines: usize) {
    snippet.truncated = snippet
        .text
        .lines()
        .any(|line| line.starts_with(TRUNCATION_MARKER_PREFIX));
    snippet.complete = Some(
        snippet.start_line == 1 && snippet.end_line as usize >= total_lines && !snippet.truncated,
    );
    snippet.omitted_line_ranges = mechanical_omitted_ranges(
        snippet.start_line,
        snippet.end_line,
        total_lines,
        &snippet.text,
    );
}

pub fn verify_snippet_total_lines(
    root: &SnippetRoot,
    draft: &mut EvidenceUnitDraft,
) -> Result<(), EvidenceRuntimeError> {
    let EvidencePayload::Snippet(snippet) = &mut draft.payload else {
        return Ok(());
    };
    let total_lines = count_snippet_lines(root, &snippet.path)?;
    let model_declared_incomplete = snippet.complete == Some(false);

    snippet.file_total_lines = total_lines as u32;
    apply_resolved_snippet_extent(snippet, total_lines);
    if model_declared_incomplete {
        snippet.complete = Some(false);
    }
    Ok(())
}

pub fn read_snippet_from_root(
    root: &Path,
    rel_path: &str,
    start_line: u32,
    end_line: u32,
    max_tokens: Option<u32>,
) -> Result<(String, u32), EvidenceRuntimeError> {
    let resolved =
        read_snippet_from_root_with_metadata(root, rel_path, start_line, end_line, max_tokens)?;
    Ok((resolved.text, resolved.actual_end_line))
}

pub fn read_snippet_from_root_with_metadata(
    root: &Path,
    rel_path: &str,
    start_line: u32,
    end_line: u32,
    max_tokens: Option<u32>,
) -> Result<ResolvedSnippet, EvidenceRuntimeError> {
    read_snippet_with_metadata(
        &SnippetRoot::new(root),
        rel_path,
        start_line,
        end_line,
        max_tokens,
    )
}

pub(super) fn find_frozen_excerpt<'a>(
    root: &Path,
    path: &str,
    excerpts: &'a [EvidenceIncludeRecord],
) -> Option<(&'a EvidenceIncludeRecord, &'a EvidenceSelection)> {
    if excerpts.is_empty() {
        return None;
    }
    let root = prefrontal_core::stored_path::resolve_stored_path(root);
    let requested = root.join(prefrontal_core::stored_path::resolve_stored_path(path));
    let mut matched = requested.strip_prefix(&root).ok().and_then(|relative| {
        excerpts
            .iter()
            .find(|record| relative == Path::new(&record.path))
    });
    if matched.is_none() {
        // A workspace-relative pointer or an alias can reach the same overlay.
        let located = resolve_snippet_file(&SnippetRoot::new(&root), path).ok()?;
        let canonical = checked_snippet_path(&root, path, &located.abs_path).ok()?;
        let canonical_root = root.canonicalize().ok()?;
        let relative = canonical.strip_prefix(&canonical_root).ok()?;
        matched = excerpts
            .iter()
            .find(|record| relative == Path::new(&record.path));
    }
    let record = matched?;
    let selection = record
        .selection
        .as_ref()
        .filter(|selection| selection.excerpt)?;
    Some((record, selection))
}

pub(super) fn read_frozen_excerpt_snippet(
    root: &Path,
    record: &EvidenceIncludeRecord,
    selection: &EvidenceSelection,
    start: u32,
    end: u32,
    max_tokens: u32,
) -> Result<ResolvedSnippet, EvidenceRuntimeError> {
    let mut window = SnippetWindow::new(start, end, Some(max_tokens))?;
    // The overlay has one numbered line per source line and one separator per
    // gap. Containment must be checked before translating to overlay positions.
    let mut offset = 0;
    let mut ranges = selection.ranges.iter().copied();
    let physical_start = loop {
        let Some((first, last)) = ranges.next() else {
            return Err(EvidenceRuntimeError::OutsideFrozenExcerpt {
                path: record.path.clone(),
                start,
                end,
            });
        };
        if first <= start && end <= last {
            break offset + u64::from(start - first);
        }
        offset += u64::from(last - first) + 2;
    };
    let root = prefrontal_core::stored_path::resolve_stored_path(root);
    let path = &record.path;
    let mut lines = open_resolved_snippet_file(&root, path, &root.join(path))?;
    let invalid_excerpt = || {
        EvidenceRuntimeError::Invalid(format!(
            "The frozen excerpt of {path} doesn't match the evidence manifest, so its lines can't be cited."
        ))
    };
    let mut physical = 0_u64;
    let mut read = 0;
    loop {
        let source = u64::from(start) + physical.saturating_sub(physical_start);
        let collecting = physical >= physical_start
            && source <= u64::from(window.hard_capped_end_line)
            && !window.token_truncated;
        let prefix = collecting.then(|| format!("{source}: "));
        let keep = prefix
            .as_ref()
            .map_or(0, |prefix| window.keep().saturating_add(prefix.len()));
        let Some(line) = lines
            .next_line(keep)
            .map_err(|error| snippet_read_error(path, error))?
        else {
            break;
        };
        if let Some(prefix) = prefix {
            let content = line
                .kept
                .strip_prefix(prefix.as_bytes())
                .ok_or_else(invalid_excerpt)?;
            window.push(&SnippetLine {
                kept: content.to_vec(),
                len: line.len - prefix.len(),
            });
            read += 1;
        }
        physical += 1;
    }
    let digest = lines
        .finish()
        .map_err(|error| snippet_read_error(path, error))?;
    if digest != record.sha256 || read == 0 {
        return Err(invalid_excerpt());
    }
    let total_lines = selection.total_lines as usize;
    let (text, actual_end_line) = window.finish(path, total_lines)?;
    Ok(ResolvedSnippet {
        text,
        actual_end_line,
        total_lines,
        resolved_path: path.clone(),
        resolved_via: None,
        source_sha256: record.file_sha256.clone().ok_or_else(invalid_excerpt)?,
    })
}

/// Cut `rel_path:start_line-end_line` out of a file under the gather root.
///
/// The file is streamed rather than loaded whole. Only lines inside the window
/// and inside the byte budget are kept, while every byte still feeds the
/// whole-file line count and sha256. Memory therefore follows the snippet
/// budget, not the size of whatever file a citation happens to name.
pub fn read_snippet_with_metadata(
    root: &SnippetRoot,
    rel_path: &str,
    start_line: u32,
    end_line: u32,
    max_tokens: Option<u32>,
) -> Result<ResolvedSnippet, EvidenceRuntimeError> {
    let mut window = SnippetWindow::new(start_line, end_line, max_tokens)?;
    let located = resolve_snippet_file(root, rel_path)?;
    let mut lines = open_resolved_snippet_file(root.path(), rel_path, &located.abs_path)?;
    let mut total_lines = 0_usize;
    loop {
        let collecting = window.collects_at(total_lines);
        let keep = if collecting { window.keep() } else { 0 };
        let Some(line) = lines
            .next_line(keep)
            .map_err(|error| snippet_read_error(rel_path, error))?
        else {
            break;
        };
        total_lines += 1;
        if collecting {
            window.push(&line);
        }
    }
    let source_sha256 = lines
        .finish()
        .map_err(|error| snippet_read_error(rel_path, error))?;
    let (text, actual_end_line) = window.finish(rel_path, total_lines)?;
    Ok(ResolvedSnippet {
        text,
        actual_end_line,
        total_lines,
        resolved_path: located.rel_path,
        resolved_via: located.resolved_via,
        source_sha256,
    })
}

struct SnippetWindow {
    start_line: u32,
    end_line: u32,
    start: usize,
    hard_capped_end_line: u32,
    max_bytes: usize,
    text: Vec<u8>,
    included_lines: u32,
    token_truncated: bool,
}

impl SnippetWindow {
    fn new(
        start_line: u32,
        end_line: u32,
        max_tokens: Option<u32>,
    ) -> Result<Self, EvidenceRuntimeError> {
        if start_line == 0 || end_line < start_line {
            return Err(EvidenceRuntimeError::Invalid(format!(
                "snippet line range {start_line}-{end_line} is invalid (1-based, endLine >= startLine)"
            )));
        }
        Ok(Self {
            start_line,
            end_line,
            start: (start_line as usize).saturating_sub(1),
            hard_capped_end_line: end_line
                .min(start_line.saturating_add(MAX_READ_HARD_LINE_CEILING.saturating_sub(1))),
            max_bytes: max_tokens
                .map(|tokens| tokens as usize)
                .unwrap_or(MAX_SNIPPET_TOKENS)
                .max(1)
                .saturating_mul(4),
            text: Vec::new(),
            included_lines: 0,
            token_truncated: false,
        })
    }

    fn collects_at(&self, line: usize) -> bool {
        !self.token_truncated && line >= self.start && line < self.hard_capped_end_line as usize
    }

    fn keep(&self) -> usize {
        // Keep the byte after the budget to find a valid UTF-8 cut in a long line.
        self.max_bytes.saturating_add(1)
    }

    fn push(&mut self, line: &SnippetLine) {
        let required = line.len.saturating_add(1);
        if !self.text.is_empty() && self.text.len().saturating_add(required) > self.max_bytes {
            self.token_truncated = true;
        } else if self.text.is_empty() && required > self.max_bytes {
            let mut boundary = self.max_bytes.min(line.len);
            while boundary > 0 && boundary < line.len && is_utf8_continuation(line.kept[boundary]) {
                boundary -= 1;
            }
            self.text.extend_from_slice(&line.kept[..boundary]);
            self.included_lines = 1;
            self.token_truncated = true;
        } else {
            self.text.extend_from_slice(&line.kept[..line.len]);
            self.text.push(b'\n');
            self.included_lines += 1;
        }
    }

    fn finish(
        self,
        rel_path: &str,
        total_lines: usize,
    ) -> Result<(String, u32), EvidenceRuntimeError> {
        if self.start >= total_lines {
            let start_line = self.start_line;
            return Err(EvidenceRuntimeError::Invalid(format!(
                "snippet startLine {start_line} is past the end of {rel_path} ({total_lines} lines)"
            )));
        }
        let mut text = String::from_utf8(self.text)
            .map_err(|_| snippet_read_error(rel_path, invalid_utf8_error()))?;
        let actual_end_line = self
            .start_line
            .saturating_add(self.included_lines.saturating_sub(1));
        let line_truncated = self.hard_capped_end_line < self.end_line
            && total_lines > self.hard_capped_end_line as usize;
        if self.token_truncated || line_truncated {
            if !text.ends_with('\n') {
                text.push('\n');
            }
            text.push_str(&format!(
                "[truncated at line {actual_end_line} of {total_lines}: request expand_around this file to continue]\n"
            ));
        }
        Ok((text, actual_end_line))
    }
}

fn is_utf8_continuation(byte: u8) -> bool {
    byte & 0b1100_0000 == 0b1000_0000
}

fn invalid_utf8_error() -> std::io::Error {
    // The same wording `read_to_string` used when snippet files were read whole.
    std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "stream did not contain valid UTF-8",
    )
}

fn snippet_read_error(rel_path: &str, error: std::io::Error) -> EvidenceRuntimeError {
    EvidenceRuntimeError::Invalid(format!(
        "snippet path {rel_path} could not be read: {error}"
    ))
}

/// Count the lines of a cited file without holding it in memory.
fn count_snippet_lines(root: &SnippetRoot, rel_path: &str) -> Result<usize, EvidenceRuntimeError> {
    let located = resolve_snippet_file(root, rel_path)?;
    let mut lines = open_resolved_snippet_file(root.path(), rel_path, &located.abs_path)?;
    let mut total_lines = 0_usize;
    while lines
        .next_line(0)
        .map_err(|error| snippet_read_error(rel_path, error))?
        .is_some()
    {
        total_lines += 1;
    }
    lines
        .finish()
        .map_err(|error| snippet_read_error(rel_path, error))?;
    Ok(total_lines)
}

fn open_resolved_snippet_file(
    root: &Path,
    rel_path: &str,
    abs_path: &Path,
) -> Result<SnippetLines<std::io::BufReader<std::fs::File>>, EvidenceRuntimeError> {
    let canonical = checked_snippet_path(root, rel_path, abs_path)?;
    open_checked_snippet_file(rel_path, &canonical)
}

fn checked_snippet_path(
    root: &Path,
    rel_path: &str,
    abs_path: &Path,
) -> Result<PathBuf, EvidenceRuntimeError> {
    let canonical = abs_path.canonicalize().map_err(|error| {
        EvidenceRuntimeError::Invalid(format!(
            "snippet path {rel_path} could not be resolved under the gather root: {error}"
        ))
    })?;
    let canonical_root = root.canonicalize().map_err(|error| {
        EvidenceRuntimeError::Invalid(format!("gather root unresolvable: {error}"))
    })?;
    if !canonical.starts_with(&canonical_root) {
        return Err(EvidenceRuntimeError::Invalid(format!(
            "snippet path {rel_path} escapes the gather root"
        )));
    }
    Ok(canonical)
}

fn open_checked_snippet_file(
    rel_path: &str,
    canonical: &Path,
) -> Result<SnippetLines<std::io::BufReader<std::fs::File>>, EvidenceRuntimeError> {
    let file =
        std::fs::File::open(canonical).map_err(|error| snippet_read_error(rel_path, error))?;
    #[cfg(test)]
    SNIPPET_STREAM_COUNTS.set((
        SNIPPET_STREAM_COUNTS.get().0 + 1,
        SNIPPET_STREAM_COUNTS.get().1,
    ));
    Ok(SnippetLines::new(std::io::BufReader::new(file)))
}

struct FileWindows<'a> {
    path: PathBuf,
    windows: Vec<(usize, &'a str, SnippetWindow)>,
}

/// Verify each citation, then stream each canonical file once. Windows keep
/// their own line and byte budgets even when they overlap.
pub(super) fn read_signature_ranges(
    root: &Path,
    ranges: &[(&str, u32, u32)],
) -> Result<Vec<(String, u32)>, EvidenceRuntimeError> {
    let root = SnippetRoot::new(root);
    let mut citations = HashMap::new();
    let mut files = HashMap::new();
    let mut groups: Vec<FileWindows<'_>> = Vec::new();
    for (index, &(path, start, end)) in ranges.iter().enumerate() {
        let window = SnippetWindow::new(start, end, None)?;
        let group = match citations.get(path) {
            Some(&group) => group,
            None => {
                let located = resolve_snippet_file(&root, path)?;
                let canonical = checked_snippet_path(root.path(), path, &located.abs_path)?;
                let group = *files.entry(canonical.clone()).or_insert_with(|| {
                    let group = groups.len();
                    groups.push(FileWindows {
                        path: canonical,
                        windows: Vec::new(),
                    });
                    group
                });
                citations.insert(path, group);
                group
            }
        };
        groups[group].windows.push((index, path, window));
    }

    let mut result = vec![None; ranges.len()];
    for FileWindows { path, mut windows } in groups {
        let first = windows[0].1;
        let mut lines = open_checked_snippet_file(first, &path)?;
        windows.sort_unstable_by_key(|(_, _, window)| window.start);
        let mut next = 0;
        let mut active: Vec<usize> = Vec::new();
        let mut total_lines = 0;
        loop {
            while next < windows.len() && windows[next].2.start <= total_lines {
                active.push(next);
                next += 1;
            }
            active.retain(|&i| windows[i].2.collects_at(total_lines));
            let keep = active
                .iter()
                .map(|&i| windows[i].2.keep())
                .max()
                .unwrap_or(0);
            let Some(line) = lines
                .next_line(keep)
                .map_err(|error| snippet_read_error(first, error))?
            else {
                break;
            };
            for &i in &active {
                windows[i].2.push(&line);
            }
            total_lines += 1;
        }
        lines
            .finish()
            .map_err(|error| snippet_read_error(first, error))?;
        for (index, citation, window) in windows {
            result[index] = Some(window.finish(citation, total_lines)?);
        }
    }
    Ok(result
        .into_iter()
        .map(|result| result.expect("each range belongs to a file"))
        .collect())
}

#[cfg(test)]
thread_local! {
    pub(super) static SNIPPET_STREAM_COUNTS: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}

/// One line read by [`SnippetLines`]: the first `keep` bytes of its content
/// and the full byte length of that content, both without the line ending.
pub struct SnippetLine {
    pub kept: Vec<u8>,
    pub len: usize,
}

/// Reads a snippet source line by line with the split `str::lines` uses: a
/// line ends at `\n`, a `\r` directly before that `\n` is dropped with it, and
/// a last line without `\n` keeps any trailing `\r`. Every byte is hashed and
/// checked as UTF-8, so a file is accepted or refused exactly as reading it
/// whole into a `String` would.
pub struct SnippetLines<R> {
    reader: R,
    hasher: sha2::Sha256,
    /// Leading bytes of a multi-byte character cut by a read-buffer boundary.
    utf8_tail: Vec<u8>,
}

impl<R: std::io::BufRead> SnippetLines<R> {
    pub fn new(reader: R) -> Self {
        use sha2::Digest;
        Self {
            reader,
            hasher: sha2::Sha256::new(),
            utf8_tail: Vec::new(),
        }
    }

    /// The next line, keeping at most `keep` bytes of it; `None` at end of file.
    pub fn next_line(&mut self, keep: usize) -> std::io::Result<Option<SnippetLine>> {
        use sha2::Digest;
        let mut kept = Vec::new();
        let mut len = 0_usize;
        let mut ends_with_cr = false;
        let mut started = false;
        loop {
            let chunk = self.reader.fill_buf()?;
            if chunk.is_empty() {
                return Ok(started.then_some(SnippetLine { kept, len }));
            }
            started = true;
            let (content_len, consumed, terminated) =
                match chunk.iter().position(|byte| *byte == b'\n') {
                    Some(newline) => (newline, newline + 1, true),
                    None => (chunk.len(), chunk.len(), false),
                };
            let content = &chunk[..content_len];
            if let Some(last) = content.last() {
                ends_with_cr = *last == b'\r';
            }
            let room = keep.saturating_sub(kept.len()).min(content.len());
            kept.extend_from_slice(&content[..room]);
            len += content.len();
            self.hasher.update(&chunk[..consumed]);
            #[cfg(test)]
            {
                let (opens, bytes) = SNIPPET_STREAM_COUNTS.get();
                SNIPPET_STREAM_COUNTS.set((opens, bytes + consumed));
            }
            check_utf8_chunk(&mut self.utf8_tail, &chunk[..consumed])?;
            self.reader.consume(consumed);
            if terminated {
                if ends_with_cr {
                    len -= 1;
                    kept.truncate(len);
                }
                return Ok(Some(SnippetLine { kept, len }));
            }
        }
    }

    /// Hex sha256 of every byte read. Call after `next_line` returned `None`.
    pub fn finish(self) -> std::io::Result<String> {
        use sha2::Digest;
        if !self.utf8_tail.is_empty() {
            return Err(invalid_utf8_error());
        }
        let digest = self.hasher.finalize();
        Ok(prefrontal_base::digest_hex::lower_hex(&digest))
    }
}

/// Check one chunk of a UTF-8 stream. `tail` carries the start of a character
/// that the previous chunk ended inside; a character this chunk leaves open is
/// stored there for the next one.
fn check_utf8_chunk(tail: &mut Vec<u8>, mut bytes: &[u8]) -> std::io::Result<()> {
    while !tail.is_empty() {
        let Some((first, rest)) = bytes.split_first() else {
            return Ok(());
        };
        tail.push(*first);
        bytes = rest;
        match std::str::from_utf8(tail) {
            Ok(_) => tail.clear(),
            Err(error) if error.error_len().is_none() => {}
            Err(_) => return Err(invalid_utf8_error()),
        }
    }
    match std::str::from_utf8(bytes) {
        Ok(_) => Ok(()),
        Err(error) if error.error_len().is_none() => {
            tail.extend_from_slice(&bytes[error.valid_up_to()..]);
            Ok(())
        }
        Err(_) => Err(invalid_utf8_error()),
    }
}

/// A gather root, plus the workspace member directories that a crate- or
/// package-relative citation may be rebased onto.
///
/// The member directories are discovered the first time a citation misses the
/// root and are then shared by every clone. An active gather keeps one value
/// from open to close, so it reads the workspace manifests once rather than
/// once per citation. A member added after that first discovery is not seen
/// by the same value; the next gather discovers it.
#[derive(Debug, Clone)]
pub struct SnippetRoot {
    root: PathBuf,
    rebase_prefixes: Arc<std::sync::OnceLock<Vec<String>>>,
}

impl SnippetRoot {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            rebase_prefixes: Arc::default(),
        }
    }

    pub fn path(&self) -> &Path {
        &self.root
    }

    fn rebase_prefixes(&self, translated_root: &Path) -> &[String] {
        self.rebase_prefixes
            .get_or_init(|| snippet_rebase_prefixes(translated_root))
    }
}

/// Locate a cited snippet under the gather root, then (only on a miss) under
/// Cargo workspace members and `packages/<name>` directories that hold a
/// package.json. A root hit is never rewritten. Two or more member hits are
/// refused as ambiguous rather than picking one.
fn resolve_snippet_file(
    snippet_root: &SnippetRoot,
    rel_path: &str,
) -> Result<ResolvedSnippetPath, EvidenceRuntimeError> {
    let translated_root = prefrontal_core::stored_path::resolve_stored_path(snippet_root.path());
    let root = translated_root.as_path();
    let translated = prefrontal_core::stored_path::resolve_stored_path(rel_path);
    let rel_path = translated
        .to_str()
        .ok_or_else(|| EvidenceRuntimeError::Invalid("snippet path is not UTF-8".into()))?;
    let joined = root.join(rel_path);
    if joined.exists() {
        return Ok(ResolvedSnippetPath {
            abs_path: joined,
            rel_path: rel_path.to_string(),
            resolved_via: None,
        });
    }

    let mut hits = Vec::new();
    for prefix in snippet_root.rebase_prefixes(root) {
        let candidate_rel = format!(
            "{}/{}",
            prefix.trim_end_matches('/'),
            rel_path.trim_start_matches('/')
        );
        let candidate = root.join(&candidate_rel);
        if candidate.is_file() {
            hits.push(ResolvedSnippetPath {
                abs_path: candidate,
                rel_path: candidate_rel,
                resolved_via: Some(prefix.clone()),
            });
        }
    }
    hits.sort_by(|left, right| left.rel_path.cmp(&right.rel_path));
    match hits.len() {
        0 => {
            let error = joined
                .canonicalize()
                .err()
                .map(|error| error.to_string())
                .unwrap_or_else(|| "no such file".to_string());
            Err(EvidenceRuntimeError::Invalid(format!(
                "snippet path {rel_path} could not be resolved under the gather root: {error}"
            )))
        }
        1 => Ok(hits.remove(0)),
        _ => {
            // Two workspace members can share the same relative path. Picking the
            // first would silently cite the wrong file, so name every candidate.
            let named = hits
                .iter()
                .map(|hit| hit.rel_path.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            Err(EvidenceRuntimeError::Invalid(format!(
                "snippet path {rel_path} is ambiguous; matches {named}"
            )))
        }
    }
}

pub(super) fn resolved_snippet_path(root: &Path, path: &str) -> Option<PathBuf> {
    resolve_snippet_file(&SnippetRoot::new(root), path)
        .ok()
        .map(|resolved| resolved.abs_path)
}

fn snippet_rebase_prefixes(root: &Path) -> Vec<String> {
    let mut prefixes = cargo_workspace_member_dirs(root);
    for package_dir in package_json_dirs(root) {
        if !prefixes.iter().any(|existing| existing == &package_dir) {
            prefixes.push(package_dir);
        }
    }
    prefixes
}

/// Directories, relative to `root`, of the Cargo workspace members that
/// `root/Cargo.toml` declares.
///
/// The manifest is read with the TOML parser and members follow Cargo's own
/// rules: every `workspace.members` entry is a glob relative to the workspace
/// root, a match counts only when it is a directory holding a `Cargo.toml`,
/// and a match under a `workspace.exclude` path is dropped unless a members
/// entry names it exactly. A missing or unparsable manifest has no members, so
/// a citation then has nothing to be rebased onto. Members outside the root
/// are skipped because a snippet may never be read from there.
pub fn cargo_workspace_member_dirs(root: &Path) -> Vec<String> {
    let Ok(text) = std::fs::read_to_string(root.join("Cargo.toml")) else {
        return Vec::new();
    };
    let Ok(manifest) = toml::from_str::<toml::Value>(&text) else {
        return Vec::new();
    };
    let Some(workspace) = manifest.get("workspace") else {
        return Vec::new();
    };
    let string_list = |key: &str| -> Vec<String> {
        workspace
            .get(key)
            .and_then(toml::Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(toml::Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default()
    };
    let members = string_list("members");
    let excludes = string_list("exclude")
        .into_iter()
        .map(|exclude| root.join(exclude))
        .collect::<Vec<_>>();
    let escaped_root = glob::Pattern::escape(&root.to_string_lossy());
    let mut dirs = Vec::new();
    for member in &members {
        let pattern = Path::new(&escaped_root).join(member);
        let Ok(paths) = glob::glob(&pattern.to_string_lossy()) else {
            continue;
        };
        for path in paths.flatten() {
            if !path.join("Cargo.toml").is_file() {
                continue;
            }
            let named_exactly = members.iter().any(|named| path == root.join(named));
            if !named_exactly && excludes.iter().any(|exclude| path.starts_with(exclude)) {
                continue;
            }
            let Some(relative) = workspace_relative_dir(root, &path) else {
                continue;
            };
            if !dirs.contains(&relative) {
                dirs.push(relative);
            }
        }
    }
    dirs
}

/// `path` as a `/`-separated path below `root`, or `None` when it is the root
/// itself or leaves it.
fn workspace_relative_dir(root: &Path, path: &Path) -> Option<String> {
    let relative = path.strip_prefix(root).ok()?;
    let mut parts = Vec::new();
    for component in relative.components() {
        match component {
            std::path::Component::Normal(part) => parts.push(part.to_str()?.to_string()),
            std::path::Component::CurDir => {}
            _ => return None,
        }
    }
    (!parts.is_empty()).then(|| parts.join("/"))
}

fn list_immediate_subdirs(root: &Path, relative: &str) -> Vec<String> {
    let dir = if relative.is_empty() {
        root.to_path_buf()
    } else {
        root.join(relative)
    };
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return Vec::new();
    };
    let mut names = entries.filter_map(|entry| entry.ok()).collect::<Vec<_>>();
    names.sort_by_key(|entry| entry.file_name());
    names
        .into_iter()
        .filter(|entry| entry.path().is_dir())
        .map(|entry| {
            let name = entry.file_name().to_string_lossy().replace('\\', "/");
            if relative.is_empty() {
                name
            } else {
                format!("{}/{name}", relative.trim_end_matches('/'))
            }
        })
        .collect()
}

fn package_json_dirs(root: &Path) -> Vec<String> {
    list_immediate_subdirs(root, "packages")
        .into_iter()
        .filter(|relative| root.join(relative).join("package.json").is_file())
        .collect()
}

/// Split disk-resolved pointed snippets into validator-sized, line-aligned units.
/// Model-echoed text still takes the normal per-field validation path; only bytes
/// resolved by this module are packaged into multiple units instead of rejected.
pub fn split_resolved_pointed_snippet(
    draft: EvidenceUnitDraft,
    total_lines: usize,
) -> Vec<EvidenceUnitDraft> {
    let EvidencePayload::Snippet(snippet) = &draft.payload else {
        return vec![draft];
    };
    if snippet.text.len() <= RECORD_EVIDENCE_TEXT_FIELD_LIMIT {
        return vec![draft];
    }

    let mut source_lines = Vec::new();
    let mut existing_marker = None;
    for segment in snippet.text.split_inclusive('\n') {
        let line = segment.strip_suffix('\n').unwrap_or(segment);
        if line.starts_with(TRUNCATION_MARKER_PREFIX) {
            existing_marker = Some(segment.to_string());
        } else {
            source_lines.push(segment);
        }
    }

    let mut chunks = Vec::new();
    let mut current_start = None;
    let mut current_end = 0_u32;
    let mut current_text = String::new();
    for (index, segment) in source_lines.iter().enumerate() {
        let line_number = snippet
            .start_line
            .saturating_add(u32::try_from(index).unwrap_or(u32::MAX));
        // `read_snippet_from_root` normally terminates every source line. Keep
        // the splitter safe for a resolved final line without that terminator.
        let normalized_owned = (!segment.ends_with('\n')).then(|| format!("{segment}\n"));
        let line = normalized_owned.as_deref().unwrap_or(*segment);
        let is_last_source_line = index + 1 == source_lines.len();
        let marker_suffix_len = if is_last_source_line {
            existing_marker.as_ref().map_or(0, String::len)
        } else {
            0
        };
        let line_limit = RECORD_EVIDENCE_TEXT_FIELD_LIMIT.saturating_sub(marker_suffix_len);
        if line.len() > line_limit {
            if let Some(start) = current_start.take() {
                chunks.push((start, current_end, std::mem::take(&mut current_text), false));
            }
            let marker = if is_last_source_line {
                existing_marker.clone().unwrap_or_else(|| {
                    format!(
                        "[truncated at line {line_number} of {total_lines}: request expand_around this file to continue]\n"
                    )
                })
            } else {
                format!(
                    "[truncated at line {line_number} of {total_lines}: request expand_around this file to continue]\n"
                )
            };
            let raw_line = line.strip_suffix('\n').unwrap_or(line);
            let prefix_limit = RECORD_EVIDENCE_TEXT_FIELD_LIMIT
                .saturating_sub(marker.len())
                .saturating_sub(1);
            let mut truncated = truncate_utf8_bytes(raw_line, prefix_limit).to_string();
            truncated.push('\n');
            truncated.push_str(&marker);
            chunks.push((line_number, line_number, truncated, true));
            continue;
        }
        if !current_text.is_empty() && current_text.len().saturating_add(line.len()) > line_limit {
            let start = current_start
                .take()
                .expect("non-empty snippet chunk has a start line");
            chunks.push((start, current_end, std::mem::take(&mut current_text), false));
        }
        if current_start.is_none() {
            current_start = Some(line_number);
        }
        current_end = line_number;
        current_text.push_str(line);
    }
    if let Some(start) = current_start {
        if let Some(marker) = &existing_marker {
            current_text.push_str(marker);
        }
        chunks.push((start, current_end, current_text, false));
    }

    if chunks.is_empty() {
        return vec![draft];
    }
    let chunk_count = chunks.len();
    // A snippet the gatherer's reply named keeps its reply id on the first part
    // only; later parts get `<id>.2`, `<id>.3`, ... so every stored unit has its
    // own id, and each part records the reply id it came from so a citation of
    // that id can cover all parts.
    let reply_snippet_id = draft
        .source
        .args
        .get(REPLY_SNIPPET_ID_KEY)
        .and_then(Value::as_str)
        .map(str::to_string);
    chunks
        .into_iter()
        .enumerate()
        .map(
            |(part_index, (start_line, end_line, text, line_truncated))| {
                let mut child = draft.clone();
                if let (Some(reply_id), true, Some(args)) = (
                    reply_snippet_id.as_deref(),
                    chunk_count > 1,
                    child.source.args.as_object_mut(),
                ) {
                    args.insert(REPLY_SNIPPET_PART_OF_KEY.to_string(), json!(reply_id));
                    if part_index > 0 {
                        args.insert(
                            REPLY_SNIPPET_ID_KEY.to_string(),
                            json!(format!("{reply_id}.{}", part_index + 1)),
                        );
                    }
                }
                if let EvidencePayload::Snippet(snippet) = &mut child.payload {
                    // Only the last part inherits lines beyond the read budget. A line
                    // shortened during packaging belongs to its own part's omissions.
                    let carries_read_cut =
                        part_index + 1 == chunk_count && existing_marker.is_some();
                    snippet.start_line = start_line;
                    snippet.end_line = end_line;
                    snippet.truncated = line_truncated || carries_read_cut;
                    snippet.complete = Some(
                        chunk_count == 1 && snippet.complete == Some(true) && !snippet.truncated,
                    );
                    if !carries_read_cut {
                        snippet.omitted_line_ranges.clear();
                    }
                    if line_truncated {
                        let range = LineRange {
                            start_line: end_line,
                            end_line,
                        };
                        if !snippet.omitted_line_ranges.contains(&range) {
                            snippet.omitted_line_ranges.insert(0, range);
                        }
                    }
                    snippet.text = text;
                }
                child
            },
        )
        .collect()
}

pub fn snippet_truncation<'a>(
    drafts: impl IntoIterator<Item = &'a EvidenceUnitDraft>,
) -> Option<(String, u32, u32, String)> {
    let mut truncated = drafts.into_iter().filter_map(|draft| match &draft.payload {
        EvidencePayload::Snippet(snippet) if snippet.truncated => Some(snippet),
        _ => None,
    });
    let first = truncated.next()?;
    let mut end_line = first.end_line;
    let omitted = std::iter::once(first)
        .chain(truncated)
        .flat_map(|snippet| {
            end_line = snippet.end_line;
            &snippet.omitted_line_ranges
        })
        .map(|range| format!("lines {}-{}", range.start_line, range.end_line))
        .collect::<Vec<_>>()
        .join(", ");
    let omitted = if omitted.is_empty() {
        "an unknown source range"
    } else {
        &omitted
    };
    Some((
        first.path.clone(),
        first.start_line,
        end_line,
        format!("mechanical snippet limit omitted {omitted}"),
    ))
}
