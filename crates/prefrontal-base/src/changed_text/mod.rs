//! Immutable, bounded Git subject capture for comment review.
//!
//! Capture creation is separate from session delivery: callers can retain these
//! bytes across paging and route retries without reading a moving index again.

mod capture;
mod detect;
mod git;
mod page;
mod review;
mod session;

use serde::{Deserialize, Serialize};
use std::path::PathBuf;

pub use capture::capture;
pub(crate) use capture::{capture_for_review, ReviewCapture, ReviewCaptureCache, ReviewPartLimits};
#[cfg(test)]
pub(crate) use git::after_untracked_listing;
pub use review::{Flag, ReviewReply};
pub use tool::{tool_description, tool_schema, TOOL_NAME};

mod tool;
pub use session::{
    Args, Attempt, CallConfig, ChangedTextCall, Cursor, FileEntry, Inventory, InventoryPins,
    Lookup, LookupReply, PageItem, PageLimits, PageReply, Reply, ReviewTarget,
};

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum Subject {
    Staged,
    Uncommitted,
    Commit {
        revision: String,
        parent: Option<usize>,
    },
    Range {
        from: String,
        to: String,
        #[serde(default)]
        merge_base: bool,
    },
    Files {
        revision: Option<String>,
    },
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub repo: String,
    pub subject: Subject,
    #[serde(default)]
    pub paths: Vec<String>,
    pub expect: Option<Expect>,
    #[serde(default)]
    pub include_strings: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Expect {
    pub subject_line: String,
}

/// Limits on retained text, not on the size of the Git blobs. Large files keep
/// only changed hunks and their enclosing context; small files may also keep
/// complete versions for lookups. The total counts all retained text.
#[derive(Debug, Clone, Copy)]
pub struct CaptureLimits {
    pub per_file_bytes: u64,
    pub total_bytes: u64,
}

/// A single retained line cannot consume an unbounded page or lookup reply.
pub const MAX_CAPTURE_LINE_BYTES: usize = 32 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectKind {
    Commit,
    Tree,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ObjectPin {
    pub id: String,
    pub kind: ObjectKind,
}

#[derive(Debug, Clone, Serialize)]
pub struct Head {
    pub id: Option<String>,
    pub branch: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct Repository {
    pub toplevel: PathBuf,
    pub linked_worktree: bool,
    pub head: Head,
    pub normalization: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Pins {
    pub base: Option<ObjectPin>,
    pub tip: Option<ObjectPin>,
    pub index: std::collections::BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum Status {
    A,
    M,
    D,
    R,
    T,
    #[serde(rename = "untracked")]
    Untracked,
    #[serde(rename = "ignored-named")]
    IgnoredNamed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Disposition {
    Deleted,
    Binary,
    OutsidePathsLimit,
    Generated,
    LockOrData,
    UnsupportedType,
    HasCommentOrProseHunks,
    NoCommentOrProseChange,
    StringOrHeredocBodyOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CaptureState {
    Kept,
    IdOnly,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Delivery {
    Pending,
    Delivered,
}

/// Byte columns are zero-based, end-exclusive, within a one-based subject line.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Span {
    pub line: usize,
    pub start: usize,
    pub end: usize,
}

/// One kept hunk: subject lines `start..=end` (one-based, inclusive).
///
/// Code context is the enclosing function, clamped to about 40 lines either
/// side of the changed comment lines; `elided_before` and `elided_after` count
/// the function lines the clamp cut off, so a page can show an elision marker.
/// Prose context is the paragraph, plus the enclosing Markdown heading in
/// `heading` when that heading line lies outside `start..=end`.
#[derive(Debug, Clone, Serialize)]
pub struct Hunk {
    pub start: usize,
    pub end: usize,
    pub heading: Option<usize>,
    pub elided_before: usize,
    pub elided_after: usize,
    pub changed_lines: Vec<usize>,
    pub spans: Vec<Span>,
}

#[derive(Debug, Clone, Serialize)]
pub struct FileIdentity {
    pub id: String,
    pub size: u64,
    pub mode: String,
}

#[derive(Debug, Serialize)]
pub struct CapturedFile {
    pub path: String,
    pub old_path: Option<String>,
    pub status: Status,
    pub binary: bool,
    pub additions: u64,
    pub deletions: u64,
    pub kept_hunks: usize,
    pub comment_lines: usize,
    pub est_tokens: u64,
    pub capture: CaptureState,
    pub disposition: Disposition,
    pub delivery: Delivery,
    pub base: Option<FileIdentity>,
    pub tip: Option<FileIdentity>,
    pub hunks: Vec<Hunk>,
    // Sidekick inventories excluded data by path and file size without retaining its contents.
    #[serde(skip)]
    pub(crate) excluded_review_data_bytes: Option<u64>,
    #[serde(skip)]
    pub base_bytes: Option<Vec<u8>>,
    // Review omits old text but charges its size to preserve capture limits.
    #[serde(skip)]
    pub(super) omitted_base_bytes: u64,
    #[serde(skip)]
    pub bytes: Option<Vec<u8>>,
    /// Sparse subject lines for a file too large to keep in full. Keys retain
    /// the original line numbers so paging and quote checks use the pinned tip.
    #[serde(skip)]
    pub context: std::collections::BTreeMap<usize, Vec<u8>>,
    #[serde(skip)]
    pub total_lines: usize,
    #[serde(skip)]
    pub(super) prose: bool,
    #[serde(skip)]
    pub(super) headings: std::collections::BTreeSet<usize>,
}

impl CapturedFile {
    /// Reviewable targets for a complete retained hunk, without page splitting.
    pub fn review_targets(&self, hunk_index: usize) -> Vec<ReviewTarget> {
        let Some(hunk) = self.hunks.get(hunk_index) else {
            return Vec::new();
        };
        page::targets(
            self,
            hunk,
            &page::Piece {
                hunk: hunk_index,
                start: hunk.start,
                end: hunk.end,
                bytes: 0,
            },
        )
    }

    pub fn line(&self, number: usize) -> Option<&[u8]> {
        if number == 0 {
            return None;
        }
        match &self.bytes {
            Some(bytes) => bytes.split_inclusive(|b| *b == b'\n').nth(number - 1),
            None => self.context.get(&number).map(Vec::as_slice),
        }
    }

    pub(super) fn lines(&self) -> Vec<&[u8]> {
        match &self.bytes {
            Some(bytes) => page::lines(bytes),
            None => {
                let mut lines = vec![&b""[..]; self.total_lines];
                for (number, text) in &self.context {
                    lines[number - 1] = text;
                }
                lines
            }
        }
    }

    pub(super) fn retained_bytes(&self) -> u64 {
        self.bytes.as_ref().map_or(0, |b| b.len() as u64)
            + self.base_bytes.as_ref().map_or(0, |b| b.len() as u64)
            + self.omitted_base_bytes
            + self.context.values().map(|b| b.len() as u64).sum::<u64>()
    }

    pub(super) fn compact(&mut self) {
        if self.bytes.is_none() || !self.review_eligible() {
            return;
        }
        let rows = self
            .hunks
            .iter()
            .flat_map(|h| (h.start..=h.end).chain(h.heading))
            .collect::<std::collections::BTreeSet<_>>();
        self.context = rows
            .into_iter()
            .map(|n| (n, self.line(n).unwrap().to_vec()))
            .collect();
        self.bytes = None;
        self.base_bytes = None;
        self.omitted_base_bytes = 0;
    }

    pub(super) fn drop_text(&mut self) {
        self.bytes = None;
        self.base_bytes = None;
        self.omitted_base_bytes = 0;
        self.context.clear();
        self.hunks.clear();
        self.est_tokens = 0;
    }

    pub fn review_eligible(&self) -> bool {
        self.capture == CaptureState::Kept
            && self.disposition == Disposition::HasCommentOrProseHunks
    }

    /// Compare to the digest of the bytes captured for review, not to the Git index.
    pub(crate) fn worktree_content_changed(&self, root: &std::path::Path) -> bool {
        use std::{io::Read, path::Path};

        let Some(tip) = &self.tip else {
            return false;
        };
        let Some(digest) = tip.id.strip_prefix("blake3:") else {
            return false;
        };
        // Rewriting a legacy directory name here could open a different checkout
        // than the one the capture read.
        #[cfg(unix)]
        let checkout = {
            use std::os::unix::fs::OpenOptionsExt;
            std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
                .open(root)
        };
        #[cfg(windows)]
        let checkout = crate::worktree::hydration_fs::windows::open_directory_path(root);
        let file = match checkout
            .and_then(|root| crate::internal_docs::open_relative_file(&root, Path::new(&self.path)))
        {
            Ok(file) => file,
            Err(error) => return error.kind() == std::io::ErrorKind::NotFound,
        };
        if !file.metadata().is_ok_and(|meta| meta.is_file()) {
            return false;
        }
        // One byte beyond the captured length is enough to detect growth.
        let mut hash = blake3::Hasher::new();
        hash.update_reader(file.take(tip.size.saturating_add(1)))
            .is_ok()
            && hash.finalize().to_hex().as_str() != digest
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct UnmatchedPath {
    pub path: String,
    pub exists_at_tip: bool,
    pub candidates: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReviewMode {
    Direct,
    Handoff,
}

#[derive(Debug, Serialize)]
pub struct Capture {
    pub repository: Repository,
    pub subject: Subject,
    pub pins: Pins,
    pub files: Vec<CapturedFile>,
    /// Unique paths selected by the request, including unchanged and missing
    /// paths. Directory and glob selections expand against the captured trees.
    pub named_paths: Vec<String>,
    pub unmatched_paths: Vec<UnmatchedPath>,
    pub notes: Vec<String>,
    #[serde(skip)]
    pub(crate) skipped_untracked: Vec<String>,
    pub unstaged_files: usize,
    pub untracked_files: usize,
    pub staged_files: usize,
    pub staged_differs: Vec<String>,
    pub kept_bytes: u64,
}

impl Capture {
    /// Zero-eligible captures stay direct even when their checkout is foreign.
    pub fn review_mode(&self, planner_toplevel: &std::path::Path, budget: u64) -> ReviewMode {
        let eligible: Vec<_> = self.files.iter().filter(|f| f.review_eligible()).collect();
        let same_root = planner_toplevel
            .canonicalize()
            .ok()
            .is_some_and(|p| p == self.repository.toplevel);
        if eligible.is_empty()
            || (same_root && eligible.iter().map(|f| f.est_tokens).sum::<u64>() <= budget)
        {
            ReviewMode::Direct
        } else {
            ReviewMode::Handoff
        }
    }
}

#[derive(Debug, Serialize)]
pub struct Refusal {
    pub code: String,
    pub message: String,
    pub files: Vec<CapturedFile>,
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}
impl std::error::Error for Refusal {}

impl Refusal {
    pub fn new(code: &str, message: impl Into<String>) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            files: Vec::new(),
        }
    }
}
