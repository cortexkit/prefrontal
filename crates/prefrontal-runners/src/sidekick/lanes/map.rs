//! The map lane: a code walker that returns excerpts, not prose.
//!
//! A map task ends with `submit({ranges})`. Core validates each range in two
//! stages, merges the valid ones, and renders excerpts from disk bytes up to
//! the task's token budget. Invalid items never contribute bytes to the answer.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

mod files;
mod raw;
use files::{CitedFiles, IndexedFile};
pub(super) use raw::render_raw_reads;

/// Smallest accepted per-task inline budget.
pub const MIN_MAP_INLINE_TOKENS: u64 = 1_000;

/// The core-served tool a map session ends with.
pub const SUBMIT_TOOL_NAME: &str = "submit";

/// One range as the model submitted it. Line numbers are signed so a zero or
/// negative value can be reported as invalid rather than rejected by decoding.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubmitItem {
    pub path: String,
    pub start_line: i64,
    pub end_line: i64,
    pub why: String,
}

/// One validated range, with its canonical file identity and its position in
/// the submitted list. The position orders merged output and joins whys.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidRange {
    pub canonical: PathBuf,
    pub relative: String,
    pub start: usize,
    pub end: usize,
    pub why: String,
    pub position: usize,
    correction: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InvalidKind {
    Missing,
    Refused,
    Unavailable,
}

/// Why a submitted range is invalid. The text is plain and names the reason
/// without including any file bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidItem {
    pub path: String,
    pub reason: String,
    kind: InvalidKind,
}

impl std::fmt::Display for InvalidItem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.path, self.reason)
    }
}

/// Parse a session's submit text as JSON. Code fences are stripped so a fenced
/// reply still submits; anything else is not a submit.
pub fn parse_submit_text(text: &str) -> Result<serde_json::Value, String> {
    serde_json::from_str(&submit_body(text))
        .map_err(|_| "no submit: reply is not a submit object".to_string())
}

fn submit_body(text: &str) -> std::borrow::Cow<'_, str> {
    let trimmed = text.trim();
    if trimmed.starts_with("```") {
        let mut lines: Vec<&str> = trimmed.lines().collect();
        if lines.first().is_some_and(|first| first.starts_with("```")) {
            lines.remove(0);
        }
        if lines.last().is_some_and(|last| last.trim() == "```") {
            lines.pop();
        }
        lines.join("\n").into()
    } else {
        trimmed.into()
    }
}

/// A JSON reply that starts with a submit field but ends inside the object is
/// not final prose, even when the runner did not report a stop reason.
pub(super) fn unterminated_submit(text: &str) -> bool {
    let body = submit_body(text);
    body.trim_start().strip_prefix('{').is_some_and(|fields| {
        let fields = fields.trim_start();
        fields.starts_with("\"answer\"") || fields.starts_with("\"ranges\"")
    }) && serde_json::from_str::<serde_json::Value>(&body).is_err_and(|error| error.is_eof())
}

pub const CONTRACT: crate::structured_output::OneshotContract =
    crate::structured_output::OneshotContract::submit_tool(
        "sidekick.map",
        "sidekick_map",
        submit_schema,
        |reply| serde_json::from_str(reply).is_ok_and(|value| decode_submit(&value).is_ok()),
    );

/// The `submit` tool declaration offered to map sessions. Core serves it;
/// programs never see it.
pub fn submit_tool_declaration() -> serde_json::Value {
    serde_json::json!({
        "name": SUBMIT_TOOL_NAME,
        "module": prefrontal_core::MODULE_ID,
        "description": "Submit the file ranges that answer the mapping request, in importance order. Each range covers only what the request asks for: when it asks for signatures or a few examples, a range is that signature or those lines, not the whole definition. Each range holds path, start_line, end_line and why. Paths are relative to the binding root or absolute. Lines are 1-based and inclusive; why is one line.",
        "input_schema": submit_schema()
    })
}

fn submit_schema() -> serde_json::Value {
    serde_json::json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["ranges"],
        "properties": {
            "ranges": {
                "type": "array",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "required": ["path", "start_line", "end_line", "why"],
                    "properties": {
                        "path": {"type": "string"},
                        "start_line": {"type": "integer", "minimum": 1},
                        "end_line": {"type": "integer", "minimum": 1},
                        "why": {"type": "string"}
                    }
                }
            }
        }
    })
}

/// Decode a `submit` call's arguments into ranges. Unknown members are refused
/// so a second lane key cannot silently change which job runs.
pub fn decode_submit(arguments: &serde_json::Value) -> Result<Vec<SubmitItem>, String> {
    let ranges = arguments
        .get("ranges")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| "submit requires ranges: [{path, start_line, end_line, why}]".to_string())?;
    let mut items = Vec::with_capacity(ranges.len());
    for (index, range) in ranges.iter().enumerate() {
        let object = range
            .as_object()
            .ok_or_else(|| format!("ranges[{index}] must be an object"))?;
        for key in object.keys() {
            if !matches!(key.as_str(), "path" | "start_line" | "end_line" | "why") {
                return Err(format!("ranges[{index}] has unknown field {key}"));
            }
        }
        let path = object
            .get("path")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| format!("ranges[{index}].path must be a string"))?;
        let start_line = object
            .get("start_line")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| format!("ranges[{index}].start_line must be an integer"))?;
        let end_line = object
            .get("end_line")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| format!("ranges[{index}].end_line must be an integer"))?;
        let why = object
            .get("why")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| format!("ranges[{index}].why must be a string"))?;
        items.push(SubmitItem {
            path: path.to_string(),
            start_line,
            end_line,
            why: why.to_string(),
        });
    }
    Ok(items)
}

/// Canonicalize `root` once for a task. A root that cannot be canonicalized
/// is used as written; admission already bound it.
fn canonical_root(root: &Path) -> PathBuf {
    root.canonicalize().unwrap_or_else(|_| root.to_path_buf())
}

/// The display path of a canonical file under the canonical root: relative
/// when inside, absolute when the root itself could not be canonicalized.
fn relative_display(canonical: &Path, root: &Path) -> String {
    canonical
        .strip_prefix(root)
        .map(|relative| relative.to_string_lossy().into_owned())
        .unwrap_or_else(|_| canonical.to_string_lossy().into_owned())
}

/// Validate one submitted item. Authorization runs first and opens nothing:
/// the path must canonicalize inside the binding root and name a regular file.
/// Only authorized text files supply excerpts. Normalize positive bounds to
/// the available lines so a bad endpoint does not discard an otherwise useful file.
fn validate_one(
    root: &Path,
    canonical_root: &Path,
    item: &SubmitItem,
    position: usize,
    files: &mut CitedFiles,
) -> Result<ValidRange, InvalidItem> {
    use InvalidKind::{Refused, Unavailable};
    let invalid = |kind, reason| InvalidItem {
        path: item.path.clone(),
        reason,
        kind,
    };
    if item.path.trim().is_empty() {
        return Err(invalid(Refused, "missing: path is blank".into()));
    }
    let joined = if Path::new(&item.path).is_absolute() {
        PathBuf::from(&item.path)
    } else {
        root.join(&item.path)
    };
    let (canonical, file) = files
        .validate(root, canonical_root, joined)
        .map_err(|(kind, reason)| invalid(kind, reason))?;
    if item.start_line < 1 || item.end_line < 1 {
        return Err(invalid(
            Refused,
            "invalid lines: lines are 1-based and inclusive".into(),
        ));
    }
    // Match read_json's line numbering for LF, CRLF, and an unterminated last line.
    let total = file.line_count();
    if total == 0 {
        return Err(invalid(Unavailable, "the file is empty".into()));
    }
    if item.why.trim().is_empty() {
        return Err(invalid(Refused, "missing: why is blank".into()));
    }
    let (start, end, correction) = corrected_bounds(item, total);
    // A why that spans lines is one line per the contract: keep only its first
    // line so the remaining-range trailer stays one line per range.
    let why = item.why.lines().next().unwrap_or("").trim().to_string();
    Ok(ValidRange {
        relative: relative_display(canonical, canonical_root),
        canonical: canonical.to_path_buf(),
        start,
        end,
        why,
        position,
        correction,
    })
}

fn corrected_bounds(item: &SubmitItem, total: usize) -> (usize, usize, Option<String>) {
    let (mut start, mut end) = (item.start_line, item.end_line);
    let reordered = start > end;
    if reordered {
        std::mem::swap(&mut start, &mut end);
    }
    let start = usize::try_from(start).unwrap_or(usize::MAX);
    let end = usize::try_from(end).unwrap_or(usize::MAX);
    let adjustment = match (reordered, end > total) {
        (true, false) => Some("reordered"),
        (false, true) => Some("clamped"),
        (true, true) => Some("reordered and clamped"),
        (false, false) => None,
    };
    let (start, end) = (start.min(total), end.min(total));
    let note = adjustment.map(|kind| {
        format!(
            "cited lines {}-{} were {kind} to {start}-{end}",
            item.start_line, item.end_line
        )
    });
    (start, end, note)
}

/// Validate every submitted range. Authorization precedes content for each
/// item, and outside-root items never reach a content read.
pub fn validate_ranges(root: &Path, items: &[SubmitItem]) -> (Vec<ValidRange>, Vec<InvalidItem>) {
    validate_cited_ranges(root, items, &mut CitedFiles::default())
}

/// What is wrong with the submitted ranges, without writing an answer.
pub fn check_ranges(root: &Path, items: &[SubmitItem]) -> Vec<InvalidItem> {
    validate_cited_ranges(root, items, &mut CitedFiles::lines_only()).1
}

fn validate_cited_ranges(
    root: &Path,
    items: &[SubmitItem],
    files: &mut CitedFiles,
) -> (Vec<ValidRange>, Vec<InvalidItem>) {
    let canonical = canonical_root(root);
    let mut valid = Vec::new();
    let mut invalid = Vec::new();
    for (position, item) in items.iter().enumerate() {
        match validate_one(root, &canonical, item, position, files) {
            Ok(range) => valid.push(range),
            Err(failure) => invalid.push(failure),
        }
    }
    (valid, invalid)
}

/// One merged range: the union of overlapping or touching valid ranges in one
/// file. The union takes its earliest member's position; whys join with `; `
/// in member order with exact duplicates kept once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergedRange {
    pub relative: String,
    pub canonical: PathBuf,
    pub start: usize,
    pub end: usize,
    pub whys: Vec<String>,
    pub position: usize,
    corrections: Vec<String>,
}

impl MergedRange {
    fn explanation(&self) -> String {
        self.whys
            .iter()
            .chain(&self.corrections)
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join("; ")
    }
}

/// Merge valid ranges by canonical file. Ranges that overlap or touch
/// (`end + 1 == start`) become their union.
pub fn merge_ranges(valid: &[ValidRange]) -> Vec<MergedRange> {
    let mut by_file: BTreeMap<PathBuf, Vec<&ValidRange>> = BTreeMap::new();
    for range in valid {
        by_file
            .entry(range.canonical.clone())
            .or_default()
            .push(range);
    }
    let mut merged = Vec::new();
    for (canonical, mut ranges) in by_file {
        ranges.sort_by_key(|range| (range.start, range.end, range.position));
        let mut current: Option<MergedRange> = None;
        for range in ranges {
            match current.as_mut() {
                Some(active) if range.start <= active.end.saturating_add(1) => {
                    if range.end > active.end {
                        active.end = range.end;
                    }
                    if !active.whys.contains(&range.why) {
                        active.whys.push(range.why.clone());
                    }
                    if let Some(note) = &range.correction {
                        if !active.corrections.contains(note) {
                            active.corrections.push(note.clone());
                        }
                    }
                    if range.position < active.position {
                        active.position = range.position;
                    }
                }
                _ => {
                    if let Some(active) = current.take() {
                        merged.push(active);
                    }
                    current = Some(MergedRange {
                        relative: range.relative.clone(),
                        canonical: canonical.clone(),
                        start: range.start,
                        end: range.end,
                        whys: vec![range.why.clone()],
                        position: range.position,
                        corrections: range.correction.iter().cloned().collect(),
                    });
                }
            }
        }
        if let Some(active) = current.take() {
            merged.push(active);
        }
    }
    merged.sort_by_key(|range| (range.position, range.relative.clone(), range.start));
    merged
}

/// Render one merged range as an excerpt block: a `path:start-end` header,
/// the lines bytes as on disk (CRLF kept, with a newline added only when the
/// last line has none), the why line, then a blank line. An excerpt of more than
/// `room` bytes is refused before its lines are copied.
fn render_excerpt(range: &MergedRange, file: Option<&IndexedFile>, room: u64) -> Option<String> {
    let mut out = format!("{}:{}-{}\n", range.relative, range.start, range.end);
    let explanation = range.explanation();
    let end = file.map_or(0, |file| range.end.min(file.line_count()));
    let lines = file.map_or(0, |file| file.bytes_in(range.start, end));
    if (out.len() + lines + explanation.len() + 2) as u64 > room {
        return None;
    }
    if let Some(file) = file {
        for line in range.start..=end {
            file.append_line(line.saturating_sub(1), &mut out);
        }
    }
    out.push_str(&explanation);
    out.push_str("\n\n");
    Some(out)
}

/// Estimated tokens of rendered bytes at four bytes per token, rounded up.
fn excerpt_tokens(rendered: &str) -> u64 {
    rendered.len().div_ceil(4) as u64
}

/// Render merged ranges under `budget` tokens. Excerpts inline while the
/// running total stays within the budget and stop at the first excerpt that
/// does not fit. When the first excerpt is already over budget, nothing is
/// inlined. Every remaining range is listed after the excerpts as one
/// `path:start-end: why` line, outside the budget.
pub fn render_answer(root: &Path, merged: &[MergedRange], budget: u64) -> String {
    let mut files = BTreeMap::new();
    render_ranges(merged, budget, |range, room| {
        let file = files
            .entry(root.join(&range.canonical))
            .or_insert_with_key(|path| files::read_bytes(path).ok().map(IndexedFile::new));
        render_excerpt(range, file.as_ref(), room)
    })
    .text
}

pub(super) struct RenderedMap {
    pub text: String,
    pub range_ends: Vec<usize>,
}

fn render_ranges(
    merged: &[MergedRange],
    budget: u64,
    mut excerpt: impl FnMut(&MergedRange, u64) -> Option<String>,
) -> RenderedMap {
    let mut excerpts = String::new();
    let mut used: u64 = 0;
    let mut range_ends = Vec::with_capacity(merged.len());
    for range in merged {
        let left = budget.saturating_sub(used);
        // An excerpt can turn out larger than its lines in the file, so its real cost counts.
        let Some(rendered) = excerpt(range, left.saturating_mul(4))
            .filter(|rendered| excerpt_tokens(rendered) <= left)
        else {
            break;
        };
        excerpts.push_str(&rendered);
        used = used.saturating_add(excerpt_tokens(&rendered));
        range_ends.push(excerpts.len());
    }
    let mut out = excerpts;
    let remaining = &merged[range_ends.len()..];
    for range in remaining {
        out.push_str(&format!(
            "{}:{}-{}: {}\n",
            range.relative,
            range.start,
            range.end,
            range.explanation()
        ));
        range_ends.push(out.len());
    }
    RenderedMap {
        text: out,
        range_ends,
    }
}

pub(super) fn bounded_section(text: &str, range_ends: &[usize], max_bytes: usize) -> String {
    // Reserve the longest notice before choosing where to stop. Source excerpts
    // and range references are indivisible, even if some of their lines fit.
    let notice = |ranges| {
        format!("[{ranges} more range(s) didn't fit here. The saved answer lists each with its reason; read those lines directly.]")
    };
    let room = max_bytes.saturating_sub(notice(range_ends.len()).len() + 2);
    let kept = range_ends.partition_point(|&end| end <= room);
    let prefix = if let Some(end) = kept.checked_sub(1).map(|last| range_ends[last]) {
        text[..end].trim_end_matches(['\r', '\n'])
    } else if range_ends.is_empty() {
        text.get(..text.floor_char_boundary(room))
            .and_then(|prefix| prefix.rsplit_once('\n').map(|(lines, _)| lines))
            .unwrap_or_default()
            .trim_end_matches(['\r', '\n'])
    } else {
        ""
    };
    let notice = notice(range_ends.len() - kept);
    if prefix.is_empty() {
        notice
    } else {
        format!("{prefix}\n\n{notice}")
    }
}

/// The outcome of a submit: either accepted with its answer, or rejected with
/// per-item reasons. The first submit with invalid items is rejected; the
/// next submit is accepted with errors listed alongside the valid excerpts.
pub enum SubmitOutcome {
    Accepted {
        answer: String,
        dropped: Vec<InvalidItem>,
        range_ends: Vec<usize>,
    },
    Rejected {
        errors: Vec<InvalidItem>,
    },
}

/// Handle one submit under `budget`. A fully valid submit is accepted.
/// Otherwise the caller gets the invalid items back with reasons.
pub fn handle_first_submit(root: &Path, items: &[SubmitItem], budget: u64) -> SubmitOutcome {
    let mut files = CitedFiles::default();
    let (valid, invalid) = validate_cited_ranges(root, items, &mut files);
    if invalid.is_empty() {
        let merged = merge_ranges(&valid);
        let rendered = render_ranges(&merged, budget, |range, room| {
            render_excerpt(range, files.get(&range.canonical), room)
        });
        SubmitOutcome::Accepted {
            answer: rendered.text,
            dropped: Vec::new(),
            range_ends: rendered.range_ends,
        }
    } else {
        SubmitOutcome::Rejected { errors: invalid }
    }
}

/// Handle the follow-up submit. Valid excerpts are kept even if other items
/// are missing, refused, or have no available lines.
pub fn handle_second_submit(
    root: &Path,
    items: &[SubmitItem],
    budget: u64,
) -> (String, Vec<InvalidItem>) {
    let (rendered, invalid) = render_second_submit(root, items, budget);
    (rendered.text, invalid)
}

pub(super) fn render_second_submit(
    root: &Path,
    items: &[SubmitItem],
    budget: u64,
) -> (RenderedMap, Vec<InvalidItem>) {
    let mut files = CitedFiles::default();
    let (valid, invalid) = validate_cited_ranges(root, items, &mut files);
    let merged = merge_ranges(&valid);
    let mut answer = render_ranges(&merged, budget, |range, room| {
        render_excerpt(range, files.get(&range.canonical), room)
    });
    for (kind, label) in [
        (InvalidKind::Missing, "dropped"),
        (InvalidKind::Refused, "refused"),
        (InvalidKind::Unavailable, "unavailable"),
    ] {
        let listed = invalid
            .iter()
            .filter(|item| item.kind == kind)
            .map(|item| item.to_string())
            .collect::<Vec<_>>()
            .join("; ");
        if !listed.is_empty() {
            answer.text.push_str(&format!("{label}: {listed}\n"));
        }
    }
    (answer, invalid)
}

#[cfg(test)]
mod tests;
