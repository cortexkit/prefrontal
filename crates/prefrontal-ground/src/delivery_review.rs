//! Git-backed review-package rendering for completed Mason executions.

use crate::worktree::{integration_branch, TaskWorktree};
use chrono::DateTime;
use declaration_coverage::diff_declaration_divergence_with_paths;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_process::Command;
use serde_json::Value;
use std::cell::OnceCell;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

mod declaration_coverage;

mod candidate_blobs;
mod claims_page;
pub use claims_page::is_claims_page_request;
pub mod declaration;
mod diff_patch;
mod full_review;
use full_review::tool_review_fits;
pub use full_review::FullReviewPlan;
mod hunk_groups;
mod internal_doc_rows;
mod reclaimed;
mod rust_source;
use reclaimed::enrich_reclaimed_error;
pub(crate) use reclaimed::{
    accepted_delivery_ref_if_present, accepted_delivery_sentence, is_reclaimed_branch_error,
    RECLAIMED_WORKTREE,
};
use rust_source::cfg_test_regions;
mod mutation_evidence_summary;
mod mutation_paths;
mod parity_evidence;
pub mod path_history;
use path_history::DeliveryPathHistory;
mod path_selection;
mod path_tier;
mod review_overflow;
pub mod selected_single;
use internal_doc_rows::{append_internal_doc_rows, internal_doc_row};
use review_overflow::{render_over_ceiling, ReviewOverflow};
mod reply_cap_contents;
pub mod report_only;
mod settlement_rollup;
use path_selection::{internal_doc_path_selected, select_review_files};
use reply_cap_contents::cap_reply_value_contents;
pub use settlement_rollup::{settlement_file_rollup, settlement_reply_file_rollup};
#[cfg(any(test, feature = "test-support"))]
#[path = "delivery_review/fixture_tests.rs"]
pub mod fixture;
#[cfg(test)]
mod mutation_review_tests;
#[cfg(test)]
mod path_and_parse_tests;
#[cfg(test)]
mod reply_cap_tests;
pub use mutation_evidence_summary::MutationEvidenceSummary;
use mutation_paths::MutationPaths;
use parity_evidence::render_parity_evidence;
use path_tier::{classify_path, path_glob_matches};
pub mod files_inventory;
pub mod range_snapshot;
mod settlement_view;
pub use settlement_view::{partial_integration_description, unintegrated_settlement_view};
mod test_output;
use test_output::{
    expected_test_failed, looks_like_script_or_command, named_test_lines, run_summary_count,
    test_name_matches, TEST_NAME_LINE_KINDS,
};

const DEFAULT_REVIEW_PACKAGE_TOKEN_BUDGET: usize = 30_000;
pub const TOOL_REPLY_BYTE_LIMIT: usize = 1024 * 1024;
const TOOL_REPLY_STRING_LIMIT: usize = 16 * 1024;
const TOOL_REPLY_COLLECTION_LIMIT: usize = 100;
const TOOL_REPLY_TRUNCATION_RESERVE: usize = 8 * 1024;
const MOVE_MODE_DIFF_BYTE_THRESHOLD: usize = 150_000 * 4;
/// Hard ceiling on what one show reply may EMIT, in rendered bytes, distinct from
/// the tier-3 budget above. The budget decides how much changed logic to show;
/// this decides whether the package can be delivered at all. It applies to
/// every show mode: whole delivery, explicit `range`, explicit `files`, and
/// move mode. The renderer emits "in full" only below this budget, and the
/// reply cap allows a delivery reply exactly this much from the same constant,
/// so the header never claims "in full" for text the cap will cut.
///
/// Tiers 1 and 2 render complete by doctrine, so without a ceiling a delivery
/// carrying large verification or fixture files has no upper bound. Without a
/// ceiling, the transport can cut an oversized package at an arbitrary byte,
/// and generated results files can dominate even a range selection. A
/// reviewer reads a reply alongside the rest of its working context, and 64 KiB
/// of rendered text is about the most it can take in at once without crowding
/// out the claims and the code it is judging. A reviewer also cannot tell which
/// files a truncated package dropped, so a full review admits whole files and
/// names what it left out instead of emitting into the cut.
pub const DELIVERY_REVIEW_BYTE_BUDGET: usize = 64 * 1024;
/// A tool reply normally contains the review both in text and as a structured field.
/// Without explicit paths, budget both escaped copies and leave room for reply metadata.
const TOOL_REVIEW_COPIES_BUDGET: usize = crate::tool_result_pages::PAGE_BYTES - 8 * 1024;
pub const TOOL_REVIEW_FALLBACK_FIELD: &str = "deliveryReviewFallback";

pub struct ReviewPage {
    pub text: String,
    pub next_offset: Option<usize>,
}

impl From<String> for ReviewPage {
    fn from(text: String) -> Self {
        Self {
            text,
            next_offset: None,
        }
    }
}

/// A full tool reply already delivers the claims in the rendered review or on claims pages.
pub fn omit_redundant_delivery_claims(value: &mut Value) {
    if let Some(object) = value.as_object_mut() {
        object.remove("deliveryReview");
    }
    if let Some(delivery) = value.get_mut("delivery").and_then(Value::as_object_mut) {
        for field in [
            "verified",
            "acceptanceSummary",
            "mutationEvidence",
            "leastConfident",
        ] {
            delivery.remove(field);
        }
    }
}
const FILE_LIST_COMPACT_THRESHOLD: usize = 80;
const FILE_LIST_DIRECTORY_THRESHOLD: usize = 10;
const INTERNAL_DOC_DIRECTORY_ROLLUP_THRESHOLD: usize = 10;
const FILE_LIST_PRIORITY_TIER_LIMIT: usize = 40;
const OVER_CEILING_CALL_LIMIT: usize = 15;
const OVER_CEILING_FALLBACK_BYTES: usize = 8 * 1024;
const COVERAGE_EXAMPLE_LIMIT: usize = 10;
pub const FILE_LIST_NARROW_HINT: &str =
    "Narrow with paths: [\"dir/\"] or paths: [\"path/to/file\"] to read a smaller selection.";

#[derive(Default)]
struct ByteCounter(usize);

impl std::io::Write for ByteCounter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub fn serialized_reply_bytes(value: &Value) -> serde_json::Result<usize> {
    #[cfg(test)]
    REPLY_SIZE_COUNTS.with(|counts| counts.set(counts.get() + 1));
    let mut counter = ByteCounter::default();
    serde_json::to_writer(&mut counter, value)?;
    Ok(counter.0)
}

fn tool_review_budget(files_named: bool) -> usize {
    // The final tool envelope can omit the structured duplicate for explicit paths.
    if files_named {
        crate::tool_result_pages::PAGE_BYTES
    } else {
        TOOL_REVIEW_COPIES_BUDGET / 2
    }
}

fn encoded_text_bytes(text: &str) -> usize {
    let mut counter = ByteCounter::default();
    serde_json::to_writer(&mut counter, text).expect("UTF-8 text can be JSON-encoded");
    counter.0
}

#[cfg(test)]
thread_local! {
    static REPLY_SIZE_COUNTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Cap structured replies before they cross the tool transport boundary.
/// Collection and string limits apply even when the full object would fit, so
/// callers never receive an open-ended inventory disguised as a small reply.
pub fn cap_tool_reply(mut value: Value) -> Value {
    let original_size = serialized_reply_bytes(&value);
    let original_bytes = original_size.as_ref().copied().unwrap_or(0);
    let mut omitted = serde_json::Map::new();
    cap_reply_value_contents(
        &mut value,
        "",
        TOOL_REPLY_STRING_LIMIT,
        TOOL_REPLY_COLLECTION_LIMIT,
        &mut omitted,
    );

    let target = TOOL_REPLY_BYTE_LIMIT.saturating_sub(TOOL_REPLY_TRUNCATION_RESERVE);
    let mut current_bytes = if omitted.is_empty() {
        original_size.unwrap_or(usize::MAX)
    } else {
        serialized_reply_bytes(&value).unwrap_or(usize::MAX)
    };
    if current_bytes > target {
        cap_reply_value_contents(&mut value, "", 1024, 20, &mut omitted);
        current_bytes = serialized_reply_bytes(&value).unwrap_or(usize::MAX);
    }

    let mut metadata_added = false;
    if !omitted.is_empty() {
        if let Some(object) = value.as_object_mut() {
            object.insert(
                "replyTruncation".into(),
                serde_json::json!({
                    "limitBytes": TOOL_REPLY_BYTE_LIMIT,
                    "originalBytes": original_bytes,
                    "fields": omitted,
                }),
            );
            metadata_added = true;
        }
    }

    if current_bytes > TOOL_REPLY_BYTE_LIMIT.saturating_sub(1024)
        || (metadata_added
            && serialized_reply_bytes(&value).map_or(true, |size| size > TOOL_REPLY_BYTE_LIMIT))
    {
        let mut compact = serde_json::Map::new();
        for name in ["outcome", "status", "resolvedMergedRef", "nextAction"] {
            if let Some(field) = value.get(name) {
                compact.insert(name.into(), field.clone());
            }
        }
        compact.insert(
            "replyTruncation".into(),
            serde_json::json!({
                "limitBytes": TOOL_REPLY_BYTE_LIMIT,
                "originalBytes": original_bytes,
                "fields": omitted,
                "detail": "reply compacted to fit the transport limit",
            }),
        );
        value = Value::Object(compact);
    }
    value
}

pub fn cap_settlement_reply(mut value: Value) -> Value {
    if let Some(rollup) = value.get("internalDocsRollup").cloned() {
        if let Some(notes) = value.get("notes").and_then(Value::as_str) {
            value["notes"] =
                serde_json::json!(render_settlement_internal_docs_notes(notes, &rollup));
        }
    }
    cap_tool_reply(value)
}

/// Keep rendered show text below the same transport ceiling as structured replies.
pub fn cap_tool_reply_text(mut text: String) -> String {
    if text.len() <= TOOL_REPLY_BYTE_LIMIT {
        return text;
    }
    let notice = "\n[work.show reply truncated at 1 MiB; select delivery=\"files\" or paths=[\"<dir>/\"] to drill down.]";
    let mut end = TOOL_REPLY_BYTE_LIMIT
        .saturating_sub(notice.len())
        .min(text.len());
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    text.push_str(notice);
    text
}

fn internal_doc_cap_overflow(omitted: usize) -> String {
    format!("  … and {omitted} more internal-doc files that settle copies from the worktree; list them with work show delivery=\"files\" paths=[\".cortexkit/internal-docs/\",\".cortexkit/scripts/\"]")
}

/// Largest diff body one file may render when the caller did not name it in
/// `files`, in rendered bytes. Well under the reply budget, so one large file
/// cannot crowd every other file out of the reply. A file over it renders as
/// its stat line plus a `paths: [path]` call that reads it alone.
const PER_FILE_RENDER_LIMIT_BYTES: usize = 40 * 1024;
/// Headroom kept for the header, tier labels, and stat lines when a named file
/// is allowed up to the whole reply budget.
const NAMED_FILE_HEADROOM_BYTES: usize = 8 * 1024;
/// Lines of a newly added file the shortened (first-hunk) view renders before
/// pointing at the rest. A new file's first hunk is the whole file, so without
/// this cap the shortened view of a delivery made of new files is not short.
const NEW_FILE_FIRST_HUNK_LINES: usize = 40;
/// Changed lines past which a data file counts as generated output rather than
/// something a reviewer reads line by line.
const GENERATED_DATA_LINE_THRESHOLD: u64 = 300;
/// Extensions of files written by a run (results, recordings, snapshots), not
/// by hand.
const GENERATED_DATA_EXTENSIONS: &[&str] =
    &["json", "jsonl", "ndjson", "csv", "tsv", "snap", "log"];
/// Directory names whose contents are produced by a run rather than written.
const GENERATED_DATA_DIRS: &[&str] = &[
    "results",
    "artifacts",
    "__snapshots__",
    "snapshots",
    "recordings",
    "cassettes",
];
/// Extensions that mark hand-written code even inside a generated-data directory.
const SOURCE_EXTENSIONS: &[&str] = &[
    "rs", "ts", "tsx", "js", "jsx", "mjs", "cjs", "py", "go", "java", "kt", "swift", "c", "h",
    "cc", "cpp", "hpp", "rb", "sh", "sql", "toml",
];
/// Artifact subtrees stay opt-in even when a vendored or generated file has a
/// source extension. Run directories, unlike those subtrees, can contain code.
const ARTIFACT_DIRECTORY_KINDS: &[(&str, &str)] = &[
    ("vendor", "vendored"),
    ("vendored", "vendored"),
    ("node_modules", "vendored"),
    ("third_party", "vendored"),
    ("third-party", "vendored"),
    ("generated", "generated"),
    ("runs", "data"),
    ("logs", "log"),
    ("archives", "archive"),
];
/// Line prefix every not-rendered placeholder starts with; diff lines are
/// indented by four spaces and then carry a `+`, `-`, space, or `@@`, so this
/// prefix can only come from a placeholder.
const NOT_RENDERED_PREFIX: &str = "    not rendered: ";
pub const MASON_RESULT_OPEN: &str = "<alfonso_background_result>";
pub const MASON_RESULT_CLOSE: &str = "</alfonso_background_result>";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReviewTier {
    Verification,
    TrustBoundary,
    ChangedLogic,
}

/// The doctrine order and path rules are intentionally one table. Classification never consults
/// worker prose, so a test assertion cannot be moved out of the first review tier by relabeling it.
const TIER_GLOB_TABLE: &[(ReviewTier, &[&str])] = &[
    (
        ReviewTier::Verification,
        &[
            "tests/**",
            "**/tests/**",
            "*.test.*",
            "*.spec.ts",
            "*_test.*",
            "**/__tests__/**",
            "**/*Tests/**",
            "*Tests.swift",
            "*Test.swift",
            "**/test/**",
            "**/src/androidTest/**",
            "*Test.kt",
            "*Test.java",
            // Rust in-module test files: every split domain keeps its tests in
            // src/<domain>/tests.rs (and *_tests.rs), which no tests/ directory rule sees.
            "tests.rs",
            "*_tests.rs",
            "ci/gates/**",
            "scripts/census/**",
            "**/fixtures/**",
        ],
    ),
    (
        ReviewTier::TrustBoundary,
        &[
            "**/migrations/**",
            "**/wire*",
            "**/schema*",
            "**/permission*",
            "**/auth*",
            "**/*config*",
            "assets/*.schema.json",
        ],
    ),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LineRange {
    start: usize,
    end: usize,
}

impl LineRange {
    fn contains(self, other: Self) -> bool {
        self.start <= other.start && other.end <= self.end
    }
}

#[derive(Clone, Debug)]
pub struct DiffFile {
    path: String,
    rename_from: Option<String>,
    insertions: u64,
    deletions: u64,
    hunks: String,
    cfg_test_regions: Vec<LineRange>,
}

impl DiffFile {
    fn display_path(&self) -> std::borrow::Cow<'_, str> {
        match &self.rename_from {
            Some(from) => format!("{from} -> {}", self.path).into(),
            None => self.path.as_str().into(),
        }
    }

    fn tier(&self) -> ReviewTier {
        classify_path(&self.path, self.rename_from.as_deref())
    }

    fn stat_row(&self) -> String {
        format!(
            "  {}  +{}/-{}",
            self.display_path(),
            self.insertions,
            self.deletions
        )
    }
}

#[derive(Clone, Copy, Debug)]
pub struct UncommittedWork {
    files: usize,
    insertions: u64,
    deletions: u64,
}

#[derive(Clone, Debug)]
pub struct GitReview {
    pub repo: String,
    pub candidate: String,
    pub base: String,
    pub base_source: String,
    pub tree_state: String,
    pub uncommitted_work: Option<UncommittedWork>,
    pub files: Vec<DiffFile>,
    pub insertions: u64,
    pub deletions: u64,
    pub diff_bytes: usize,
}

#[derive(Clone, Copy)]
pub struct CheckoutMetadata<'a> {
    pub background_task_id: &'a str,
    pub reclaimed_at_ms: Option<i64>,
    pub repository_range: Option<&'a Result<ReviewRange, String>>,
}

#[derive(Clone, Debug)]
pub struct FileStat {
    path: String,
    rename_from: Option<String>,
    insertions: u64,
    deletions: u64,
}

/// Commits a task branch holds beyond the base it was cut from. A worker that dies after
/// committing leaves real work here even when no delivery was declared, so every failure
/// surface names these commits instead of calling the output lost.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskBranchCommits {
    pub branch: String,
    pub count: u64,
    pub tip: String,
    /// Committer time of the tip, in epoch milliseconds.
    pub tip_committed_at_ms: i64,
    /// Newest first, at most [`TASK_BRANCH_COMMITS_LISTED`].
    pub newest: Vec<TaskBranchCommit>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskBranchCommit {
    /// The abbreviated commit id.
    pub sha: String,
    pub subject: String,
    /// Core committed this to keep unsaved changes; the worker didn't write it.
    pub preserved: bool,
}

/// Whether core made a commit to keep a worker's unsaved changes. Core ends
/// the message of such a commit with an `Alfonso-Preserved` trailer; older
/// ones have no trailer and are known by their subject.
pub fn is_preservation_commit(subject: &str, preserved_trailer: &str) -> bool {
    !preserved_trailer.trim().is_empty()
        || crate::worktree::is_preservation_commit_subject(subject.trim())
}

/// What a commit list prints after a commit that core made to keep a worker's
/// unsaved changes.
pub const PRESERVED_COMMIT_MARK: &str =
    " (saved by Prefrontal from the worker's uncommitted files; not a finished delivery)";

/// How many commits a failure notice lists by name; the count and tip cover the rest.
pub const TASK_BRANCH_COMMITS_LISTED: usize = 5;

impl TaskBranchCommits {
    /// One sentence for `work show`; it marks the commits core made to keep
    /// unsaved changes.
    pub fn summary(&self) -> String {
        self.summary_marking(PRESERVED_COMMIT_MARK)
    }

    /// The same sentence with `mark` after each commit core made to keep
    /// unsaved changes. A failure notice passes no mark because it names those
    /// commits in a sentence of its own.
    pub fn summary_marking(&self, mark: &str) -> String {
        let listed = self
            .newest
            .iter()
            .map(|commit| {
                let mark = if commit.preserved { mark } else { "" };
                format!("{} {}{mark}", commit.sha, commit.subject)
            })
            .collect::<Vec<_>>()
            .join("; ");
        let more = self.count.saturating_sub(self.newest.len() as u64);
        let more = if more > 0 {
            format!("; and {more} more")
        } else {
            String::new()
        };
        let noun = if self.count == 1 { "commit" } else { "commits" };
        format!(
            "the task branch {} has {} {noun} beyond base: {listed}{more}, tip {}",
            self.branch, self.count, self.tip
        )
    }

    pub fn to_json(&self) -> Value {
        serde_json::json!({
            "branch": self.branch,
            "count": self.count,
            "tip": self.tip,
            "tipCommittedAtMs": self.tip_committed_at_ms,
            "commits": self
                .newest
                .iter()
                .map(|commit| {
                    let mut value =
                        serde_json::json!({"sha": commit.sha, "subject": commit.subject});
                    if commit.preserved {
                        value["preserved"] = true.into();
                    }
                    value
                })
                .collect::<Vec<_>>(),
            "summary": self.summary(),
        })
    }
}

/// Read the task branch's commits beyond its base. The worktree answers while it exists; once
/// it is reclaimed, the branch still lives in the repository root, so that is read instead.
/// `None` when there are no such commits or git cannot answer.
pub fn task_branch_commits(worktree: &TaskWorktree) -> Option<TaskBranchCommits> {
    let _git = crate::git_policy::worker::task_scope_if_present(worktree, &worktree.branch).ok()?;
    let base = worktree.base_sha.trim();
    if base.is_empty() {
        return None;
    }
    let (repo, rev) = if Path::new(&worktree.path).is_dir() {
        (worktree.path.as_str(), "HEAD".to_string())
    } else if !worktree.branch.trim().is_empty() && Path::new(&worktree.repo_root).is_dir() {
        (worktree.repo_root.as_str(), worktree.branch.clone())
    } else {
        return None;
    };
    let base = resolve_review_commit(repo, base).ok()?;
    let rev = resolve_review_commit(repo, &rev).ok()?;
    let range = format!("{base}..{rev}");
    let count = git_text(
        repo,
        &["rev-list", "--count", "--end-of-options", &range, "--"],
    )
    .ok()?
    .parse::<u64>()
    .ok()?;
    if count == 0 {
        return None;
    }
    let tip_line = git_text(
        repo,
        &[
            "log",
            "-1",
            "--format=%H %ct",
            "--end-of-options",
            &rev,
            "--",
        ],
    )
    .ok()?;
    let (tip, committed_at) = tip_line.split_once(' ')?;
    let tip_committed_at_ms = committed_at
        .trim()
        .parse::<i64>()
        .ok()?
        .saturating_mul(1000);
    let limit = TASK_BRANCH_COMMITS_LISTED.to_string();
    let newest = git_text(
        repo,
        &[
            "log",
            "--format=%h%x1f%s%x1f%(trailers:key=Alfonso-Preserved,valueonly)%x1e",
            "-n",
            &limit,
            "--end-of-options",
            &range,
            "--",
        ],
    )
    .ok()?
    .split('\u{1e}')
    .filter_map(|record| {
        let mut fields = record.trim().splitn(3, '\u{1f}');
        let sha = fields.next().filter(|sha| !sha.is_empty())?;
        let subject = fields.next().unwrap_or_default().trim();
        Some(TaskBranchCommit {
            sha: sha.to_string(),
            subject: subject.to_string(),
            preserved: is_preservation_commit(subject, fields.next().unwrap_or_default()),
        })
    })
    .collect();
    Some(TaskBranchCommits {
        branch: worktree.branch.clone(),
        count,
        tip: tip.to_string(),
        tip_committed_at_ms,
        newest,
    })
}

/// The branch commits of a task row, read only from refs that still resolve.
pub fn task_record_branch_commits(
    task: &prefrontal_core::manager::ManagerTaskRecord,
) -> Option<TaskBranchCommits> {
    let mut worktree = task
        .worktree_json
        .as_deref()
        .filter(|raw| !raw.trim().is_empty())
        .and_then(|raw| serde_json::from_str::<TaskWorktree>(raw).ok())?;
    // HEAD can outlive the recorded branch, but owners need a named ref that
    // another checkout can resolve, not just commits in the worker's checkout.
    worktree.path.clear();
    task_branch_commits(&worktree).or_else(|| {
        worktree.branch = crate::worktree::reclaimed_delivery_ref(&task.background_task_id);
        task_branch_commits(&worktree)
    })
}

/// Name only the durable reclaimed refs of this item's executions that hold commits
/// beyond the commit that execution started from.
/// These refs are owner guidance, never an automatic re-arm continuation.
pub fn saved_slice_work_refs(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    item_id: &str,
) -> Vec<String> {
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::work_graph::store::WorkGraphStore;

    let mut refs = Vec::new();
    for task_id in store.executions(item_id).unwrap_or_default() {
        let Some(task) = store.get_task(&task_id).ok().flatten() else {
            continue;
        };
        let Some(mut worktree) = task
            .worktree_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<TaskWorktree>(raw).ok())
        else {
            continue;
        };
        // Probe named refs in the repository, not HEAD in a live checkout: the
        // owner needs a ref the replacement worker can actually use.
        worktree.path.clear();
        // Task branches can disappear as cancellation finishes reclaiming the
        // checkout. Only advertise the ref the preservation writer keeps.
        worktree.branch = crate::worktree::reclaimed_delivery_ref(&task_id);
        if task_branch_commits(&worktree).is_some() {
            refs.push(worktree.branch);
        }
    }
    refs.sort();
    refs.dedup();
    refs
}

pub const SLICE_WORKTREE_BUSY_PREFIX: &str = "worktree_busy: ";

/// Preserve terminal executions before a reply advertises their saved work.
/// Cancellation can return before asynchronous cleanup has frozen the checkout.
/// Call outside a store write so Git never runs while the writer is held.
pub fn preserve_slice_work_refs(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    item_id: &str,
    claim: impl Fn(&str) -> Option<crate::worktree::op_guard::WorktreeOpGuard>,
) -> Result<Vec<String>, String> {
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::work_graph::store::WorkGraphStore;

    for task_id in store
        .executions(item_id)
        .map_err(|error| error.to_string())?
    {
        let Some(task) = store
            .get_task(&task_id)
            .map_err(|error| error.to_string())?
        else {
            continue;
        };
        if !crate::state_token::is_unsuccessful_stored_state(task.public_state_token()) {
            continue;
        }
        let Some(mut worktree) = task
            .worktree_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<TaskWorktree>(raw).ok())
        else {
            continue;
        };
        let Some(_guard) = claim(&task_id) else {
            return Err(format!("{SLICE_WORKTREE_BUSY_PREFIX}{task_id}"));
        };
        let _git = crate::git_policy::worker::task_scope_if_present(&worktree, &task_id)?;
        if !crate::worktree::retry_has_saved_work(&worktree, &task_id)? {
            continue;
        }
        if Path::new(&worktree.path).is_dir()
            && matches!(
                crate::worktree::classify_reclaim_dirty_status(
                    &worktree.path,
                    &worktree.repo_root
                )?,
                crate::worktree::WorktreeDirtyClassification::Authored
            )
        {
            crate::worktree::preserve_cancelled_worktree(
                &worktree,
                &task_id,
                &crate::worktree::RetryPreservationControl::new(),
            )?;
        }
        worktree.path.clear();
        if let Some(commits) = task_branch_commits(&worktree) {
            let reference = crate::worktree::reclaimed_delivery_ref(&task_id);
            if !crate::worktree::ref_contains_commit(&worktree.repo_root, &commits.tip, &reference)
            {
                crate::worktree::preserve_reclaimed_delivery(
                    &worktree.repo_root,
                    &task_id,
                    &commits.tip,
                )
                .map_err(|error| error.to_string())?;
            }
        }
    }
    Ok(saved_slice_work_refs(store, item_id))
}

pub fn saved_slice_leftovers_patches(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    item_id: &str,
) -> Vec<String> {
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::work_graph::store::WorkGraphStore;

    store
        .executions(item_id)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|task_id| {
            let task = store.get_task(&task_id).ok().flatten()?;
            let worktree = serde_json::from_str(task.worktree_json.as_deref()?).ok()?;
            let path = crate::worktree::op_guard::leftovers_output_dir(Some(&task), &worktree)
                .join(crate::worktree::leftovers_patch_file_name(&task_id));
            path.is_file().then(|| path.to_string_lossy().into_owned())
        })
        .collect()
}

/// Collect cancelled slices' Git refs before graph closure queues the partial-close notice.
pub fn saved_campaign_work_refs(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    campaign_id: &str,
    revision: i64,
    claim: impl Fn(&str) -> Option<crate::worktree::op_guard::WorktreeOpGuard>,
) -> Vec<(String, Vec<String>)> {
    #[cfg(any(test, feature = "test-support"))]
    saved_campaign_work_ref_scans::record(campaign_id);
    store
        .cancelled_campaign_item_ids(campaign_id, revision)
        .unwrap_or_default()
        .into_iter()
        .map(|id| {
            let refs = preserve_slice_work_refs(store, &id, &claim).unwrap_or_else(|error| {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] could not preserve saved work for {}: {error}",
                    id
                );
                saved_slice_work_refs(store, &id)
            });
            (id, refs)
        })
        .collect()
}

/// Counts calls to [`saved_campaign_work_refs`] per campaign, so tests can tell
/// whether a pass paid for the Git preservation work.
#[cfg(any(test, feature = "test-support"))]
pub mod saved_campaign_work_ref_scans {
    use std::collections::HashMap;
    use std::sync::Mutex;

    static SCANS: Mutex<Option<HashMap<String, usize>>> = Mutex::new(None);

    pub fn record(campaign_id: &str) {
        let mut scans = SCANS.lock().unwrap();
        *scans
            .get_or_insert_with(HashMap::new)
            .entry(campaign_id.to_owned())
            .or_default() += 1;
    }

    pub fn count(campaign_id: &str) -> usize {
        SCANS
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|scans| scans.get(campaign_id).copied())
            .unwrap_or(0)
    }
}

/// A terminal execution failure is not a delivery, even if its worktree is clean. When the task
/// branch holds commits beyond its base, the failure names them so the reviewer can settle them.
pub fn execution_failure(task: &prefrontal_core::manager::ManagerTaskRecord) -> Option<Value> {
    let mut failure = execution_failure_facts(task)?;
    if let Some(commits) = task_record_branch_commits(task) {
        failure["branchCommits"] = commits.to_json();
    }
    Some(failure)
}

/// Durable failure facts without repository access. Show's store snapshot uses
/// these before its separately budgeted, binding-verified git enrichment.
pub fn execution_failure_facts(
    task: &prefrontal_core::manager::ManagerTaskRecord,
) -> Option<Value> {
    let state = task.public_state_token();
    if !crate::state_token::is_unsuccessful_stored_state(state) {
        return None;
    }
    Some(serde_json::json!({
        "status": state,
        "terminalReason": task.terminal_reason,
        "error": task.last_error,
        "backgroundTaskId": task.background_task_id,
    }))
}

/// Retain host transcript text and worker-supplied evidence already in the delivery.
/// The task row's terminal status and error fields take precedence.
pub fn apply_execution_failure(delivery: &mut Value, failure: &Value) {
    if let (Some(delivery), Some(failure)) = (delivery.as_object_mut(), failure.as_object()) {
        delivery.extend(failure.clone());
    } else {
        *delivery = failure.clone();
    }
}

pub fn render_execution_failure(item_id: &str, failure: &Value) -> String {
    let mut rendered = format!("DELIVERY FAILED — {item_id}\nExecution: {}\nState: {}\nReason: {}\nError: {}\nNo successful delivery is available for this execution.",
        failure["backgroundTaskId"].as_str().unwrap_or("unknown"),
        failure["status"].as_str().unwrap_or("error"),
        failure["terminalReason"].as_str().unwrap_or("not recorded"),
        failure["error"].as_str().unwrap_or("not recorded"));
    if let Some(summary) = failure["branchCommits"]["summary"].as_str() {
        rendered.push_str("\nWork left behind: ");
        rendered.push_str(summary);
    }
    rendered
}

/// The accepted settlement of a work item, shaped for the head of `work show`.
///
/// A settled item's execution can still carry a terminal failure: the reviewer may ask for a
/// revision, that follow-up run may fail (a provider rate limit, say), and the reviewer may then
/// settle the original delivery anyway. The failure row stays on the task, so without this view
/// `work show` led with "DELIVERY FAILED" for work that was already merged, inviting a resume or
/// relaunch of settled work. `later_failure` is that execution failure, when there is one, and
/// `later_revision` says whether the failed run started after the settled delivery was declared.
pub fn settled_delivery_view(
    settlement: &prefrontal_core::work_graph::types::SettleWorkItemOutcome,
    settled_at: Option<i64>,
    work_quality: Option<i64>,
    later_failure: Option<&Value>,
    later_revision: bool,
) -> Value {
    // Settlement stores the effect of its git policy, not the policy token itself; verify_only
    // and provenance_merge both record a whole-delivery integration and cannot be told apart.
    let policy = if !settlement.integrated {
        "accept_unintegrated"
    } else if !settlement.left_out.is_empty() || !settlement.merged_with_changes.is_empty() {
        "partial"
    } else {
        "integrated"
    };
    let mut view = serde_json::json!({
        "operationId": settlement.operation_id,
        "mergedRef": settlement.resolved_merged_ref,
        "policy": policy,
        "integrated": settlement.integrated,
        "unscored": settlement.unscored,
        "mergedWithChanges": settlement.merged_with_changes,
        "leftOut": settlement.left_out,
        "settledDelivery": settlement.provenance_ref,
        "provenanceRef": settlement.provenance_ref,
        "acceptedRef": settlement.accepted_ref,
        "workQuality": work_quality,
        "settledAt": settled_at,
    });
    if let Some(notes) = settlement.notes.as_deref() {
        view["notes"] = serde_json::json!(bounded_internal_doc_notes(notes, true));
    }
    if let Some(failure) = later_failure {
        view["laterFailure"] = serde_json::json!({
            "backgroundTaskId": failure["backgroundTaskId"],
            "status": failure["status"],
            "terminalReason": failure["terminalReason"],
            "error": failure["error"],
            "laterRevision": later_revision,
        });
    }
    view
}

// The header renderer lives beside the work-view renderer, which is also compiled by file path
// into the render integration tests and so cannot reach back into this crate.
#[path = "render/work_view/settled_delivery.rs"]
mod settled_delivery_render;
pub use settled_delivery_render::render_settled_delivery;

/// Render a completed execution from immutable git objects. The budget can be overridden for a
/// deployed module with `PREFRONTAL_REVIEW_PACKAGE_TOKEN_BUDGET`; invalid values retain the default.
pub fn render_review_package(
    item_id: &str,
    result_text: Option<&str>,
    worktree: Option<&TaskWorktree>,
) -> String {
    append_completion_artifacts(
        render_review_package_settled(
            item_id,
            result_text,
            worktree,
            review_budget(),
            false,
            None,
            None,
        ),
        result_text,
        None,
    )
}

pub fn review_budget() -> usize {
    std::env::var("PREFRONTAL_REVIEW_PACKAGE_TOKEN_BUDGET")
        .ok()
        .and_then(|raw| raw.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(DEFAULT_REVIEW_PACKAGE_TOKEN_BUDGET)
}

/// Rendered-byte budget for the full-vs-abbreviated decision. The token budget
/// above (including its environment override) is converted to bytes so the
/// decision uses the same rendered-bytes measure as the reply cap, and capped
/// at the reply budget the cap allows.
fn review_byte_budget(budget_tokens: usize) -> usize {
    budget_tokens
        .saturating_mul(4)
        .min(DELIVERY_REVIEW_BYTE_BUDGET)
}

/// Render ignored files and deletion warnings captured when the worker delivered.
/// The worker may edit or lose its checkout later, so review never rereads it.
pub fn append_internal_docs(
    mut review: String,
    frozen: &str,
    params: &Value,
    settlement_notes: Option<&str>,
) -> String {
    use base64::Engine;
    let docs = match crate::internal_docs::parse(frozen) {
        Ok(docs) => docs,
        Err(error) => {
            review.push_str(&format!("\n\nINTERNAL DOCS: {error}"));
            return review;
        }
    };
    let selection = params
        .get("files")
        .and_then(Value::as_array)
        .filter(|paths| !paths.is_empty());
    let docs: Vec<_> = docs
        .into_iter()
        .filter(|doc| {
            selection.is_none_or(|paths| {
                paths
                    .iter()
                    .filter_map(Value::as_str)
                    .any(|path| internal_doc_path_selected(path, &doc.path))
            })
        })
        .collect();
    if docs.is_empty() {
        return review;
    }
    let collisions = internal_doc_collision_destinations(settlement_notes);
    if params.get("delivery").is_none() && selection.is_none() {
        return append_internal_doc_summary(review, &docs, &collisions);
    }
    let full = params
        .get("delivery")
        .and_then(Value::as_str)
        .is_some_and(|delivery| delivery != "files");
    let limit = review_budget()
        .saturating_mul(4)
        .min(DELIVERY_REVIEW_BYTE_BUDGET);
    let doc_budget = limit / 2;
    let mut section = String::new();
    let allow_rollups = selection.is_none();
    let carried_docs: Vec<_> = docs.iter().filter(|doc| !doc.uncarried).collect();
    if !carried_docs.is_empty() {
        section.push_str("\n\nINTERNAL DOCS (ignored; copied to the main checkout at settle)\n");
        section.push_str(&format!(
            "  Carried roots: {}\n",
            crate::internal_docs::CARRIED_ROOTS
                .iter()
                .map(|root| format!("{root}/"))
                .collect::<Vec<_>>()
                .join(", ")
        ));
        section.push_str(
            "  Lists show at most 20 rows. Pass paths: [\"<dir>/\"] or an exact file path to narrow them.\n",
        );
        section.push_str("  To keep a file out of the main checkout, delete it from the worktree or name it (or its directory) in settle's left_out.\n");
        let rows = render_internal_doc_rows(&carried_docs, "", &collisions, allow_rollups);
        append_internal_doc_rows(
            &mut section,
            &rows,
            doc_budget,
            "Internal-doc inventory cut to the review budget; narrow with paths.",
            carried_docs
                .iter()
                .filter(|doc| {
                    doc.skip_reason().is_some_and(|reason| {
                        crate::internal_docs::settles_from_worktree(&doc.path, reason, doc.size)
                    })
                })
                .count(),
        );
    }
    let warnings: Vec<_> = docs.iter().filter(|doc| doc.uncarried).collect();
    if !warnings.is_empty() {
        section.push_str("\n\nIGNORED FILES NOT CARRIED (will be deleted with the worktree)\n");
        let rows = if allow_rollups {
            render_internal_doc_rollup_rows(&warnings, &collisions)
        } else {
            render_internal_doc_rows(&warnings, ".cortexkit", &collisions, false)
        };
        append_internal_doc_rows(
            &mut section,
            &rows,
            doc_budget,
            "Ignored-file inventory cut to the review budget; narrow with paths.",
            0,
        );
    }
    if full {
        let mut inlined_lines = 0;
        // Keep raw logs and machine-readable artifacts available by path instead of inlining them into the review.
        for doc in carried_docs
            .iter()
            .filter(|doc| {
                doc.skip_reason().is_none()
                    && doc.refusal.is_none()
                    && is_markdown_internal_doc(&doc.path)
            })
            .take(crate::internal_docs::DISPLAY_ROW_CAP)
        {
            let Some(encoded) = doc.content_base64.as_deref() else {
                continue;
            };
            let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(encoded) else {
                continue;
            };
            let title = format!("\n--- {} (captured) ---\n", doc.path);
            if section.len() + title.len() + 160 > doc_budget {
                break;
            }
            section.push_str(&title);
            match std::str::from_utf8(&bytes) {
                Ok(text) => {
                    let line_limit = INTERNAL_DOC_INLINE_FILE_LINE_CAP
                        .min(INTERNAL_DOC_INLINE_TOTAL_LINE_CAP.saturating_sub(inlined_lines));
                    let mut lines = text.lines();
                    let inline_lines = lines.by_ref().take(line_limit).collect::<Vec<_>>();
                    let omitted_lines = lines.count();
                    inlined_lines += inline_lines.len();
                    let content = inline_lines.join("\n");
                    let available = doc_budget.saturating_sub(section.len() + 160);
                    let mut end = content.len().min(available);
                    while !content.is_char_boundary(end) {
                        end -= 1;
                    }
                    section.push_str(&content[..end]);
                    if end < content.len() {
                        section.push_str("\n[Internal-doc content cut to the review budget; narrow with paths.]\n");
                        break;
                    }
                    if !content.is_empty() {
                        section.push('\n');
                    }
                    if omitted_lines > 0 {
                        section.push_str(&format!(
                            "… {omitted_lines} more lines, open {}\n",
                            doc.path
                        ));
                    }
                }
                Err(_) => section.push_str("[Binary document: content not rendered.]\n"),
            }
        }
    }
    if review.len() + section.len() > limit {
        let notice = "\n[Git review cut to reserve the internal-doc review budget.]\n";
        let mut end = limit
            .saturating_sub(section.len() + notice.len())
            .min(review.len());
        while !review.is_char_boundary(end) {
            end -= 1;
        }
        review.truncate(end);
        review.push_str(notice);
    }
    review.push_str(&section);
    review
}

const INTERNAL_DOC_INLINE_FILE_LINE_CAP: usize = 200;

/// The internal-docs section says carried documents are copied to the main checkout at settle.
/// That holds for documents whose bytes the delivery captured: settlement copies them from the
/// store. Documents listed without bytes exist only in the worker checkout, so once that checkout
/// is gone before settlement they are lost, and the reader must not take the section as a promise
/// to copy them. After settlement the settle notes already record what happened to each file.
pub fn append_lost_uncaptured_internal_docs(
    mut review: String,
    frozen: &str,
    settled: bool,
    checkout_gone: bool,
) -> String {
    if settled || !checkout_gone {
        return review;
    }
    let Ok(lost) = crate::internal_docs::uncaptured_delivery_docs(frozen) else {
        return review;
    };
    let Some(first) = lost.first() else {
        return review;
    };
    let bytes: u128 = lost.iter().map(|doc| u128::from(doc.size)).sum();
    review.push_str(&format!(
        "\n\nInternal docs lost: the worker checkout was removed before settle, and {} files ({}) had no captured copy, starting with {} ({}). Settle carries only the captured files listed above.\n",
        lost.len(),
        internal_doc_size(bytes),
        first.path,
        crate::internal_docs::reason_label(&first.reason),
    ));
    review
}
const INTERNAL_DOC_INLINE_TOTAL_LINE_CAP: usize = 400;

fn is_markdown_internal_doc(path: &str) -> bool {
    path.rsplit('/')
        .next()
        .and_then(|name| name.rsplit_once('.').map(|(_, extension)| extension))
        .is_some_and(|extension| extension.eq_ignore_ascii_case("md"))
}

fn append_internal_doc_summary(
    mut review: String,
    docs: &[crate::internal_docs::InternalDoc],
    collisions: &std::collections::BTreeMap<String, String>,
) -> String {
    let total_size = docs.iter().map(|doc| u128::from(doc.size)).sum::<u128>();
    let size = internal_doc_size(total_size);
    let blocks_settlement = |doc: &&crate::internal_docs::InternalDoc| {
        collisions.contains_key(&doc.path)
            || crate::internal_docs::settlement_blocking_reason(doc).is_some()
    };
    let blocking = docs.iter().filter(blocks_settlement).collect::<Vec<_>>();
    let is_worktree_recoverable = |doc: &&crate::internal_docs::InternalDoc| {
        !doc.uncarried
            && doc.refusal.is_none()
            && crate::internal_docs::settlement_blocking_reason(doc).is_none()
            && doc.skip_reason().is_some_and(|reason| {
                crate::internal_docs::settles_from_worktree(&doc.path, reason, doc.size)
            })
    };
    let worktree_recoverable = docs.iter().filter(is_worktree_recoverable).count();
    let not_carried = docs
        .iter()
        .filter(|doc| {
            (doc.uncarried
                || doc.skip_reason().is_some()
                || crate::internal_docs::settlement_blocking_reason(doc).is_some())
                && !is_worktree_recoverable(&doc)
        })
        .count();
    let uncarried = docs
        .iter()
        .filter(|doc| doc.uncarried || doc.skip_reason() == Some("scratch"))
        .collect::<Vec<_>>();
    if worktree_recoverable > 0 {
        review.push_str(&format!(
            "\n\ninternal docs: {} {} · {size} · {} carried · {worktree_recoverable} copied from the worktree at settle · {not_carried} not carried · {} blocking. Use delivery=\"files\" or paths=[\"<dir>/\"] to list",
            docs.len(),
            if docs.len() == 1 { "file" } else { "files" },
            docs.len() - not_carried - worktree_recoverable,
            blocking.len(),
        ));
    } else {
        review.push_str(&format!(
            "\n\ninternal docs: {} {} · {size} · {} carried · {not_carried} not carried · {} blocking. Use delivery=\"files\" or paths=[\"<dir>/\"] to list",
            docs.len(),
            if docs.len() == 1 { "file" } else { "files" },
            docs.len() - not_carried,
            blocking.len(),
        ));
    }

    if !uncarried.is_empty() {
        let entries = uncarried
            .iter()
            .map(|doc| {
                (
                    doc.path.as_str(),
                    doc.size,
                    doc.skip_reason()
                        .unwrap_or("ignored file outside carried roots"),
                )
            })
            .collect::<Vec<_>>();
        let rollup = settlement_file_rollup(&entries);
        let uncarried_size = rollup["bytes"].as_u64().unwrap_or(0);
        let directory_count = rollup["directories"]
            .as_array()
            .map_or(0, Vec::len)
            .saturating_sub(usize::from(
                rollup["omittedDirectoryCount"].as_u64().unwrap_or(0) > 0,
            ))
            + rollup["omittedDirectoryCount"].as_u64().unwrap_or(0) as usize;
        review.push_str(&format!(
            "\nignored files not carried: {} files · {} · in {} {} · deleted with the worktree. Use delivery=\"files\" or paths=[\"<dir>/\"] to list",
            rollup["fileCount"].as_u64().unwrap_or(0),
            internal_doc_size(u128::from(uncarried_size)),
            directory_count,
            if directory_count == 1 { "directory" } else { "directories" },
        ));
        append_rollup_directory_lines(&mut review, &rollup);

        let mut authored_files = uncarried
            .into_iter()
            .filter(|doc| {
                doc.skip_reason() != Some("scratch") && is_authored_report_or_script(&doc.path)
            })
            .collect::<Vec<_>>();
        authored_files.sort_by(|left, right| left.path.cmp(&right.path));
        for doc in authored_files.iter().take(5) {
            review.push('\n');
            review.push_str(&internal_doc_row(
                doc,
                collisions.get(&doc.path).map(String::as_str),
            ));
        }
        if authored_files.len() > 5 {
            review.push_str(&format!(
                "\n  +{} more authored report or script files",
                authored_files.len() - 5
            ));
        }
    }

    let mut blocking = blocking;
    blocking.sort_by(|left, right| left.path.cmp(&right.path));
    for doc in blocking.iter().take(5) {
        review.push('\n');
        review.push_str(&internal_doc_row(
            doc,
            collisions.get(&doc.path).map(String::as_str),
        ));
    }
    if blocking.len() > 5 {
        review.push_str(&format!("\n  +{} more blocking rows", blocking.len() - 5));
    }
    review
}

fn append_rollup_directory_lines(review: &mut String, rollup: &Value) {
    for row in rollup["directories"]
        .as_array()
        .into_iter()
        .flatten()
        .take(21)
    {
        if row["overflow"].as_bool() == Some(true) {
            review.push_str(&format!(
                "\n  +{} more directories, {} files, {} bytes",
                row["directoryCount"].as_u64().unwrap_or(0),
                row["fileCount"].as_u64().unwrap_or(0),
                row["bytes"].as_u64().unwrap_or(0),
            ));
        } else {
            review.push_str(&format!(
                "\n  {} · {} files · {} bytes · {}",
                row["path"].as_str().unwrap_or(".cortexkit/"),
                row["fileCount"].as_u64().unwrap_or(0),
                row["bytes"].as_u64().unwrap_or(0),
                row["reason"].as_str().unwrap_or("not carried"),
            ));
        }
    }
}

/// Older settlements stored one note per omitted file, without its size. Display those records
/// without inventing byte totals; current settlements use the file sizes saved at delivery.
fn bounded_internal_doc_notes(notes: &str, include_legacy_scratch: bool) -> String {
    let mut file_count = 0;
    let mut omitted = 0;
    let mut scratch = std::collections::BTreeMap::<String, usize>::new();
    let mut lines = Vec::new();
    for line in notes.lines() {
        if let Some(path) = line
            .strip_prefix("Not carried: ")
            .and_then(|line| line.strip_suffix(" (scratch)."))
        {
            *scratch
                .entry(crate::internal_docs::scratch_directory(path))
                .or_default() += 1;
            continue;
        }
        if line.starts_with("Not carried: ")
            || line.starts_with("updated: ")
            || line.starts_with("kept both: ")
        {
            file_count += 1;
            if file_count > crate::internal_docs::DISPLAY_ROW_CAP {
                omitted += 1;
                continue;
            }
        }
        lines.push(line.to_string());
    }
    if include_legacy_scratch {
        let mut rows = scratch
            .into_iter()
            .map(|(directory, count)| {
                format!(
                    "{directory} · {count} files · size not recorded · build output, not carried"
                )
            })
            .collect::<Vec<_>>();
        crate::internal_docs::cap_display_rows(&mut rows);
        lines.extend(rows);
    }
    if omitted > 0 {
        lines.push(format!("… and {omitted} more"));
    }
    lines.join("\n")
}

pub fn render_settlement_internal_docs_notes(notes: &str, rollup: &Value) -> String {
    let skipped = rollup.get("skipped").unwrap_or(&Value::Null);
    let skipped_entries = if let Some(entries) = skipped.as_array() {
        entries
            .iter()
            .filter_map(|entry| {
                Some((
                    entry.get("path")?.as_str()?,
                    entry.get("size")?.as_u64()?,
                    entry.get("reason")?.as_str()?,
                ))
            })
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };
    let normalized = if skipped.is_object() {
        skipped.clone()
    } else {
        settlement_file_rollup(&skipped_entries)
    };
    let skipped_count = normalized["fileCount"].as_u64().unwrap_or(0);
    let skipped_bytes = normalized["bytes"].as_u64().unwrap_or(0);
    let carried_count = rollup["carriedCount"].as_u64().unwrap_or(0);
    let carried_bytes = rollup["carriedBytes"].as_u64().unwrap_or(0);
    if carried_count == 0 && skipped_count == 0 {
        return notes.to_string();
    }
    let notes = bounded_internal_doc_notes(notes, false);
    if notes
        .lines()
        .any(|line| line.starts_with("Internal docs: ") && line.contains("not carried"))
        && notes
            .lines()
            .any(|line| line.starts_with("work show id=") && line.contains("paths=["))
    {
        return notes.to_string();
    }

    let summary = format!(
        "Internal docs: {carried_count} carried · {} · {skipped_count} not carried · {} ({})",
        internal_doc_size(u128::from(carried_bytes)),
        internal_doc_size(u128::from(skipped_bytes)),
        normalized["reason"].as_str().unwrap_or("not carried"),
    );
    let mut compact_rows = vec![summary];
    for file in normalized["capFiles"].as_array().into_iter().flatten() {
        compact_rows.push(format!(
            "  {} · {} bytes · not carried: {}",
            file["path"].as_str().unwrap_or_default(),
            file["bytes"].as_u64().unwrap_or(0),
            file["reason"].as_str().unwrap_or("not carried"),
        ));
    }
    let omitted_cap = normalized["omittedCapFileCount"].as_u64().unwrap_or(0) as usize;
    if omitted_cap > 0 {
        compact_rows.push(internal_doc_cap_overflow(omitted_cap));
    }
    for row in normalized["directories"]
        .as_array()
        .into_iter()
        .flatten()
        .take(21)
    {
        if row["overflow"].as_bool() == Some(true) {
            compact_rows.push(format!(
                "  +{} more directories, {} files, {} bytes",
                row["directoryCount"].as_u64().unwrap_or(0),
                row["fileCount"].as_u64().unwrap_or(0),
                row["bytes"].as_u64().unwrap_or(0),
            ));
        } else {
            compact_rows.push(format!(
                "  {} · {} files · {} bytes · {}",
                row["path"].as_str().unwrap_or(".cortexkit/internal-docs/"),
                row["fileCount"].as_u64().unwrap_or(0),
                row["bytes"].as_u64().unwrap_or(0),
                row["reason"].as_str().unwrap_or("not carried"),
            ));
        }
    }
    for file in normalized["authoredFiles"]
        .as_array()
        .into_iter()
        .flatten()
        .take(5)
    {
        compact_rows.push(format!(
            "  {} · {} bytes · not carried: {}",
            file["path"].as_str().unwrap_or("unknown authored file"),
            file["bytes"].as_u64().unwrap_or(0),
            file["reason"].as_str().unwrap_or("not carried"),
        ));
    }
    let omitted_authored = normalized["omittedAuthoredFileCount"].as_u64().unwrap_or(0);
    if omitted_authored > 0 {
        compact_rows.push(format!(
            "  +{omitted_authored} more authored report or script files"
        ));
    }
    let drill_down = normalized["drillDownPath"]
        .as_str()
        .unwrap_or(".cortexkit/internal-docs/");
    let item_id = rollup["itemId"].as_str().unwrap_or("<id>");
    let paths = serde_json::to_string(&vec![drill_down]).unwrap_or_else(|_| "[\"<dir>/\"]".into());
    compact_rows.push(format!("work show id={item_id} paths={paths} drills in."));

    let mut rendered = Vec::new();
    let mut inserted = false;
    let mut in_inventory = false;
    for line in notes.lines() {
        if line == "Internal docs not carried:" {
            if !inserted {
                rendered.extend(compact_rows.iter().cloned());
                inserted = true;
            }
            in_inventory = true;
            continue;
        }
        if in_inventory && (line.starts_with("  ") || line.is_empty()) {
            continue;
        }
        in_inventory = false;
        rendered.push(line.to_string());
    }
    if !inserted {
        if !rendered.is_empty() {
            rendered.push(String::new());
        }
        rendered.extend(compact_rows);
    }
    rendered.join("\n")
}

fn internal_doc_collision_destinations(
    notes: Option<&str>,
) -> std::collections::BTreeMap<String, String> {
    const PREFIX: &str = "kept both: ";
    const SEPARATOR: &str = " unchanged; incoming written to ";

    notes
        .into_iter()
        .flat_map(str::lines)
        .filter_map(|line| {
            let line = line.trim();
            let line = line.strip_prefix(PREFIX)?;
            let (existing, incoming) = line.split_once(SEPARATOR)?;
            Some((existing.to_string(), incoming.to_string()))
        })
        .collect()
}

#[derive(Default)]
struct InternalDocDirectory<'a> {
    files: Vec<&'a crate::internal_docs::InternalDoc>,
    children: std::collections::BTreeMap<String, InternalDocDirectory<'a>>,
}

impl<'a> InternalDocDirectory<'a> {
    fn file_count(&self) -> usize {
        self.files.len() + self.children.values().map(Self::file_count).sum::<usize>()
    }

    fn total_size(&self) -> u128 {
        self.files
            .iter()
            .map(|doc| u128::from(doc.size))
            .sum::<u128>()
            + self.children.values().map(Self::total_size).sum::<u128>()
    }

    fn skipped_count(&self) -> usize {
        self.files
            .iter()
            .filter(|doc| {
                doc.skip_reason().is_some()
                    && crate::internal_docs::settlement_blocking_reason(doc).is_none()
            })
            .count()
            + self
                .children
                .values()
                .map(Self::skipped_count)
                .sum::<usize>()
    }

    fn not_carried_count(&self) -> usize {
        self.files
            .iter()
            .filter(|doc| {
                doc.uncarried || crate::internal_docs::settlement_blocking_reason(doc).is_some()
            })
            .count()
            + self
                .children
                .values()
                .map(Self::not_carried_count)
                .sum::<usize>()
    }

    fn all_uncarried(&self) -> bool {
        self.files.iter().all(|doc| doc.uncarried)
            && self.children.values().all(Self::all_uncarried)
    }

    fn collect_files(&self, files: &mut Vec<&'a crate::internal_docs::InternalDoc>) {
        files.extend(self.files.iter().copied());
        for child in self.children.values() {
            child.collect_files(files);
        }
    }
}

pub fn render_internal_doc_rows(
    docs: &[&crate::internal_docs::InternalDoc],
    fallback_root: &str,
    collisions: &std::collections::BTreeMap<String, String>,
    allow_rollups: bool,
) -> Vec<String> {
    let (mut capped, documents): (Vec<_>, Vec<_>) = docs.iter().copied().partition(|doc| {
        !doc.uncarried
            && doc.refusal.is_none()
            && doc.skip_reason().is_some_and(|reason| {
                crate::internal_docs::settles_from_worktree(&doc.path, reason, doc.size)
            })
    });
    let (critical, documents): (Vec<_>, Vec<_>) = documents.into_iter().partition(|doc| {
        !capped.is_empty()
            && (collisions.contains_key(&doc.path)
                || doc.refusal.is_some()
                || crate::internal_docs::settlement_blocking_reason(doc).is_some())
    });
    let mut rows = critical
        .iter()
        .map(|doc| internal_doc_row(doc, collisions.get(&doc.path).map(String::as_str)))
        .collect::<Vec<_>>();
    if rows.len() > crate::internal_docs::DISPLAY_ROW_CAP {
        let omitted = rows.len() - crate::internal_docs::DISPLAY_ROW_CAP + capped.len();
        rows.truncate(crate::internal_docs::DISPLAY_ROW_CAP);
        rows.push(internal_doc_cap_overflow(omitted));
        return rows;
    }
    capped.sort_by(|left, right| left.path.cmp(&right.path));
    let available = crate::internal_docs::DISPLAY_ROW_CAP - rows.len();
    rows.extend(
        capped
            .iter()
            .take(available)
            .map(|doc| internal_doc_row(doc, collisions.get(&doc.path).map(String::as_str))),
    );
    if capped.len() > available {
        rows.push(internal_doc_cap_overflow(capped.len() - available));
        return rows;
    }
    let (scratch, documents): (Vec<_>, Vec<_>) = documents
        .iter()
        .copied()
        .partition(|doc| doc.skip_reason() == Some("scratch"));
    let docs = documents.as_slice();
    for root in crate::internal_docs::CARRIED_ROOTS {
        let members = docs
            .iter()
            .copied()
            .filter(|doc| doc.path == *root || doc.path.starts_with(&format!("{root}/")))
            .collect::<Vec<_>>();
        if !members.is_empty() {
            rows.extend(render_internal_doc_tree(
                &members,
                root,
                collisions,
                allow_rollups,
            ));
        }
    }
    let remaining = docs
        .iter()
        .copied()
        .filter(|doc| {
            !crate::internal_docs::CARRIED_ROOTS
                .iter()
                .any(|root| doc.path == *root || doc.path.starts_with(&format!("{root}/")))
        })
        .collect::<Vec<_>>();
    if !remaining.is_empty() {
        let root = if fallback_root.is_empty() {
            ""
        } else {
            fallback_root
        };
        rows.extend(render_internal_doc_tree(
            &remaining,
            root,
            collisions,
            allow_rollups,
        ));
    }
    rows.extend(render_internal_doc_rollup_rows(&scratch, collisions));
    crate::internal_docs::cap_display_rows(&mut rows);
    rows
}

/// Skipped paths can number in the tens of thousands, so show their directory
/// totals and keep only a few authored reports or scripts as named examples.
fn render_internal_doc_rollup_rows(
    docs: &[&crate::internal_docs::InternalDoc],
    collisions: &std::collections::BTreeMap<String, String>,
) -> Vec<String> {
    let entries = docs
        .iter()
        .map(|doc| {
            let reason = doc
                .skip_reason()
                .map(crate::internal_docs::reason_label)
                .map(str::to_string)
                .or_else(|| {
                    crate::internal_docs::settlement_blocking_reason(doc).map(|reason| {
                        let prefix = format!("{}: ", doc.path);
                        reason.strip_prefix(&prefix).unwrap_or(&reason).to_string()
                    })
                })
                .or_else(|| doc.refusal.clone())
                .unwrap_or_else(|| "not carried".to_string());
            (doc.path.as_str(), doc.size, reason)
        })
        .collect::<Vec<_>>();
    let entries = entries
        .iter()
        .map(|(path, bytes, reason)| (*path, *bytes, reason.as_str()))
        .collect::<Vec<_>>();
    let rollup = settlement_file_rollup(&entries);
    let mut rows = rollup["directories"]
        .as_array()
        .into_iter()
        .flatten()
        .take(21)
        .map(|row| {
            if row["overflow"].as_bool() == Some(true) {
                format!(
                    "  +{} more directories, {} files, {} bytes",
                    row["directoryCount"].as_u64().unwrap_or(0),
                    row["fileCount"].as_u64().unwrap_or(0),
                    row["bytes"].as_u64().unwrap_or(0),
                )
            } else {
                format!(
                    "  {} · {} files · {} bytes · {}",
                    row["path"].as_str().unwrap_or(".cortexkit/"),
                    row["fileCount"].as_u64().unwrap_or(0),
                    row["bytes"].as_u64().unwrap_or(0),
                    row["reason"].as_str().unwrap_or("not carried"),
                )
            }
        })
        .collect::<Vec<_>>();
    for authored in rollup["authoredFiles"].as_array().into_iter().flatten() {
        if let Some(doc) = docs
            .iter()
            .find(|doc| doc.path == authored["path"].as_str().unwrap_or_default())
        {
            rows.push(internal_doc_row(
                doc,
                collisions.get(&doc.path).map(String::as_str),
            ));
        }
    }
    let omitted_authored = rollup["omittedAuthoredFileCount"].as_u64().unwrap_or(0);
    if omitted_authored > 0 {
        rows.push(format!(
            "  +{omitted_authored} more authored report or script files"
        ));
    }
    crate::internal_docs::cap_display_rows(&mut rows);
    rows
}

fn render_internal_doc_tree(
    docs: &[&crate::internal_docs::InternalDoc],
    root_path: &str,
    collisions: &std::collections::BTreeMap<String, String>,
    allow_rollups: bool,
) -> Vec<String> {
    use std::collections::VecDeque;

    let mut root = InternalDocDirectory::default();
    let prefix = if root_path.is_empty() {
        String::new()
    } else {
        format!("{}/", root_path.trim_end_matches('/'))
    };
    for doc in docs {
        if !prefix.is_empty() && doc.path == root_path {
            root.files.push(*doc);
            continue;
        }
        let relative = if prefix.is_empty() {
            doc.path.as_str()
        } else if let Some(relative) = doc.path.strip_prefix(&prefix) {
            relative
        } else {
            continue;
        };
        let mut components = relative.split('/').peekable();
        let mut directory = &mut root;
        while let Some(component) = components.next() {
            if components.peek().is_none() {
                directory.files.push(*doc);
            } else {
                directory = directory.children.entry(component.to_string()).or_default();
            }
        }
    }

    let mut pending = VecDeque::from([(prefix, &root)]);
    let mut rows = Vec::new();
    while let Some((directory_path, directory)) = pending.pop_front() {
        let mut files = directory.files.clone();
        files.sort_by(|left, right| left.path.cmp(&right.path));
        if allow_rollups {
            let mut critical = Vec::new();
            let mut skipped = Vec::new();
            let mut authored = Vec::new();
            let mut ordinary = Vec::new();
            for doc in files {
                if collisions.contains_key(&doc.path)
                    || doc.refusal.is_some()
                    || crate::internal_docs::settlement_blocking_reason(doc).is_some()
                {
                    critical.push(doc);
                } else if doc.skip_reason().is_some() || doc.uncarried {
                    skipped.push(doc);
                } else if is_authored_report_or_script(&doc.path) {
                    authored.push(doc);
                } else {
                    ordinary.push(doc);
                }
            }
            rows.extend(ordinary.iter().map(|doc| internal_doc_row(doc, None)));
            rows.extend(
                critical.iter().map(|doc| {
                    internal_doc_row(doc, collisions.get(&doc.path).map(String::as_str))
                }),
            );
            append_authored_internal_doc_rows(&mut rows, &authored, collisions);
            rows.extend(render_internal_doc_rollup_rows(&skipped, collisions));
        } else {
            rows.extend(
                files.iter().map(|doc| {
                    internal_doc_row(doc, collisions.get(&doc.path).map(String::as_str))
                }),
            );
        }

        for (name, child) in &directory.children {
            let child_path = format!("{directory_path}{name}/");
            let file_count = child.file_count();
            if allow_rollups && file_count > INTERNAL_DOC_DIRECTORY_ROLLUP_THRESHOLD {
                let skipped = child.skipped_count();
                let not_carried = child.not_carried_count();
                let mut counts = String::new();
                if skipped > 0 {
                    counts.push_str(&format!(" · {skipped} skipped"));
                }
                if not_carried > 0 {
                    counts.push_str(&format!(" · {not_carried} not carried"));
                }
                let mut members = Vec::new();
                child.collect_files(&mut members);
                let rollup_only_skipped = members.iter().all(|doc| {
                    doc.skip_reason().is_some()
                        && doc.refusal.is_none()
                        && !doc.uncarried
                        && crate::internal_docs::settlement_blocking_reason(doc).is_none()
                        && !collisions.contains_key(&doc.path)
                });
                // One compact skip rollup is clearer than repeating both the directory total and
                // the same all-skipped count for scratch-only trees.
                if !child.all_uncarried() && !rollup_only_skipped {
                    rows.push(format!(
                        "  {child_path} · {file_count} files · {} bytes{counts}",
                        child.total_size(),
                    ));
                }
                if rollup_only_skipped {
                    rows.extend(render_internal_doc_rollup_rows(&members, collisions));
                } else {
                    let mut attention = members.clone();
                    attention.retain(|doc| {
                        doc.skip_reason().is_some()
                            || crate::internal_docs::settlement_blocking_reason(doc).is_some()
                            || doc.refusal.is_some()
                            || doc.uncarried
                            || collisions.contains_key(&doc.path)
                    });
                    rows.extend(render_internal_doc_attention(
                        &attention,
                        &child_path,
                        collisions,
                    ));
                    let authored_carried = members
                        .iter()
                        .copied()
                        .filter(|doc| {
                            is_authored_report_or_script(&doc.path)
                                && doc.skip_reason().is_none()
                                && doc.refusal.is_none()
                                && crate::internal_docs::settlement_blocking_reason(doc).is_none()
                                && !collisions.contains_key(&doc.path)
                        })
                        .collect::<Vec<_>>();
                    append_authored_internal_doc_rows(&mut rows, &authored_carried, collisions);
                }
            } else {
                pending.push_back((child_path, child));
            }
        }
    }
    rows
}

fn render_internal_doc_attention(
    docs: &[&crate::internal_docs::InternalDoc],
    _rollup_path: &str,
    collisions: &std::collections::BTreeMap<String, String>,
) -> Vec<String> {
    let mut critical = Vec::new();
    let mut skipped = Vec::new();
    let mut other = Vec::new();
    for doc in docs {
        if collisions.contains_key(&doc.path)
            || crate::internal_docs::settlement_blocking_reason(doc).is_some()
            || doc.refusal.is_some()
        {
            critical.push(*doc);
        } else if doc.skip_reason().is_some() || doc.uncarried {
            skipped.push(*doc);
        } else {
            other.push(*doc);
        }
    }

    let mut rows = critical
        .iter()
        .map(|doc| internal_doc_row(doc, collisions.get(&doc.path).map(String::as_str)))
        .collect::<Vec<_>>();
    rows.extend(
        other
            .iter()
            .map(|doc| internal_doc_row(doc, collisions.get(&doc.path).map(String::as_str))),
    );
    rows.extend(render_internal_doc_rollup_rows(&skipped, collisions));
    rows.sort();
    rows
}

fn append_authored_internal_doc_rows(
    rows: &mut Vec<String>,
    docs: &[&crate::internal_docs::InternalDoc],
    collisions: &std::collections::BTreeMap<String, String>,
) {
    for doc in docs.iter().take(5) {
        rows.push(internal_doc_row(
            doc,
            collisions.get(&doc.path).map(String::as_str),
        ));
    }
    if docs.len() > 5 {
        rows.push(format!(
            "  +{} more authored report or script files",
            docs.len() - 5
        ));
    }
}

fn is_top_level_report_file(path: &str) -> bool {
    path.rsplit_once('/').is_some_and(|(directory, name)| {
        !name.is_empty() && matches!(directory.rsplit('/').next(), Some("reports" | "reviews"))
    })
}

pub fn is_authored_report_or_script(path: &str) -> bool {
    if is_top_level_report_file(path) || path.starts_with(".cortexkit/scripts/") {
        return true;
    }
    Path::new(path)
        .extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| {
            matches!(
                extension.to_ascii_lowercase().as_str(),
                "bat" | "cjs" | "js" | "lua" | "mjs" | "pl" | "ps1" | "py" | "rb" | "sh" | "ts"
            )
        })
}

pub(crate) fn internal_doc_size(total_size: u128) -> String {
    if total_size >= 1_000_000 {
        format!(
            "{}.{:01} MB",
            total_size / 1_000_000,
            (total_size % 1_000_000) / 100_000
        )
    } else {
        format!("{total_size} bytes")
    }
}

#[cfg(test)]
fn render_review_package_with_budget(
    item_id: &str,
    result_text: Option<&str>,
    worktree: Option<&TaskWorktree>,
    budget_tokens: usize,
) -> String {
    append_completion_artifacts(
        render_review_package_settled(
            item_id,
            result_text,
            worktree,
            budget_tokens,
            false,
            None,
            None,
        ),
        result_text,
        None,
    )
}

fn render_review_package_settled(
    item_id: &str,
    result_text: Option<&str>,
    worktree: Option<&TaskWorktree>,
    budget_tokens: usize,
    settled: bool,
    checkout: Option<CheckoutMetadata<'_>>,
    context: Option<ReviewDeliveryContext<'_>>,
) -> String {
    let claims = delivery_claims(result_text);
    match git_review_for_delivery(worktree, None, checkout) {
        Ok(mut review) => {
            if settled {
                settled_worktree_state(&mut review);
            }
            apply_checkout_state(&mut review, worktree, checkout);
            render_git_review_with_internal_docs(item_id, &claims, &review, budget_tokens, context)
        }
        Err(reason) => render_claims_only(
            item_id,
            &claims,
            &enrich_reclaimed_error(reason, worktree, checkout),
        ),
    }
}

/// Settlement schedules the worktree's reclaim, and a show issued meanwhile sees the reclaim
/// deleting files as uncommitted changes. That is not worker work: telling the reviewer to
/// prompt the worker to commit would resume an execution that is already settled.
fn settled_worktree_state(review: &mut GitReview) {
    if review.uncommitted_work.take().is_some() {
        review.tree_state =
            "being reclaimed after settlement (working-tree changes are not worker work)"
                .to_string();
    }
}

fn apply_checkout_state(
    review: &mut GitReview,
    worktree: Option<&TaskWorktree>,
    checkout: Option<CheckoutMetadata<'_>>,
) {
    let Some(worktree) = worktree else {
        return;
    };
    let Some(checkout) = checkout else {
        return;
    };
    if let Some(reclaimed_at_ms) = checkout.reclaimed_at_ms {
        let at = DateTime::<chrono::Utc>::from_timestamp_millis(reclaimed_at_ms)
            .map(|timestamp| timestamp.format("%Y-%m-%dT%H:%M:%SZ").to_string())
            .unwrap_or_else(|| "unknown time".to_string());
        review.uncommitted_work = None;
        review.tree_state = checkout_state_line(
            &format!("checkout reclaimed at {at}"),
            &review.repo,
            &review.candidate,
            worktree,
            Some(checkout.background_task_id),
        );
    } else if checkout.repository_range.is_some() || !Path::new(&worktree.path).exists() {
        review.tree_state = checkout_state_line(
            "checkout missing",
            &review.repo,
            &review.candidate,
            worktree,
            Some(checkout.background_task_id),
        );
    }
}

fn checkout_state_line(
    status: &str,
    repo: &str,
    candidate: &str,
    worktree: &TaskWorktree,
    background_task_id: Option<&str>,
) -> String {
    let branch = worktree.branch.trim();
    let branch_label = if branch.is_empty() { "unknown" } else { branch };
    let branch_tip = (!branch.is_empty())
        .then(|| {
            let revision = format!("{branch}^{{commit}}");
            git_text(
                repo,
                &["rev-parse", "--verify", "--end-of-options", &revision],
            )
            .ok()
        })
        .flatten()
        .unwrap_or_else(|| candidate.to_string());
    let preserved_ref = background_task_id.and_then(|task_id| {
        let reference = crate::worktree::reclaimed_delivery_ref(task_id);
        git_text(repo, &["rev-parse", "--verify", "--quiet", &reference])
            .ok()
            .map(|_| reference)
    });
    let preserved = preserved_ref
        .map(|reference| format!("; preserved ref {reference}"))
        .unwrap_or_default();
    format!(
        "{status}; delivery kept on branch {branch_label} at {}; review from the branch{preserved}",
        short_sha(&branch_tip),
    )
}

/// Render the same package for all diff-bearing show modes, selecting immutable
/// revisions and files before constructing or budgeting the diff. Full review
/// renders whole-file prefixes; other diff modes use the changed-logic budget
/// and per-file limits.
pub fn render_selected_review_package(
    item_id: &str,
    result_text: Option<&str>,
    worktree: Option<&TaskWorktree>,
    params: &Value,
) -> String {
    append_completion_artifacts(
        render_selected_review_package_for(
            item_id,
            result_text,
            worktree,
            params,
            false,
            None,
            None,
        ),
        result_text,
        None,
    )
}

/// The review package for an item whose delivery is already settled: identical to
/// `render_selected_review_package` except that the worktree's working-tree state is reported as
/// reclamation in progress rather than as uncommitted worker work.
pub fn render_settled_review_package(
    item_id: &str,
    result_text: Option<&str>,
    worktree: Option<&TaskWorktree>,
    params: &Value,
) -> String {
    append_completion_artifacts(
        render_selected_review_package_for(
            item_id,
            result_text,
            worktree,
            params,
            true,
            None,
            None,
        ),
        result_text,
        None,
    )
}

/// Render a work-show review with the task ledger's reclaim timestamp and identity.
/// The checkout path still determines whether a live tree can be inspected. The task id also
/// lets the completion-artifact list point at the copies core preserved when it removed build
/// output holding a declared artifact.
pub fn render_selected_review_package_with_checkout(
    item_id: &str,
    result_text: Option<&str>,
    worktree: Option<&TaskWorktree>,
    params: &Value,
    background_task_id: &str,
    reclaimed_at_ms: Option<i64>,
    settled: bool,
) -> String {
    append_completion_artifacts(
        render_selected_review_package_for(
            item_id,
            result_text,
            worktree,
            params,
            settled,
            Some(CheckoutMetadata {
                background_task_id,
                reclaimed_at_ms,
                repository_range: None,
            }),
            None,
        ),
        result_text,
        Some(background_task_id),
    )
}

/// Render a work-show review with the frozen inventory of files copied at settlement.
/// The snapshot, rather than the disposable worktree, determines which ignored declarations are
/// omitted from Git-path coverage reporting.
pub fn render_selected_review_package_with_checkout_and_internal_docs(
    item_id: &str,
    result_text: Option<&str>,
    worktree: Option<&TaskWorktree>,
    params: &Value,
    background_task_id: &str,
    reclaimed_at_ms: Option<i64>,
    settled: bool,
    internal_docs_json: &str,
    path_history: Option<&DeliveryPathHistory>,
    tool_fallback: Option<&std::cell::OnceCell<String>>,
    evidence_summary: Option<&OnceCell<MutationEvidenceSummary>>,
    full_review: Option<&std::cell::RefCell<Option<FullReviewPlan>>>,
    next_offset: Option<&std::cell::Cell<Option<usize>>>,
    repository_range: Option<&Result<ReviewRange, String>>,
) -> String {
    let review = render_selected_review_package_for(
        item_id,
        result_text,
        worktree,
        params,
        settled,
        Some(CheckoutMetadata {
            background_task_id,
            reclaimed_at_ms,
            repository_range,
        }),
        Some(ReviewDeliveryContext {
            internal_docs_json,
            path_history,
            tool_fallback,
            evidence_summary,
            full_review,
            next_offset,
            whole_files: false,
            claims_source: Some(claims_page::ClaimsSource {
                id: params
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or(background_task_id),
                range: params
                    .get("range")
                    .and_then(Value::as_str)
                    .filter(|_| params.get("files").is_none()),
            }),
        }),
    );
    if is_claims_page_request(params, "files") {
        review
    } else {
        append_completion_artifacts(review, result_text, Some(background_task_id))
    }
}

#[derive(Clone, Copy)]
pub struct ReviewDeliveryContext<'a> {
    pub internal_docs_json: &'a str,
    pub path_history: Option<&'a DeliveryPathHistory>,
    pub tool_fallback: Option<&'a std::cell::OnceCell<String>>,
    pub evidence_summary: Option<&'a OnceCell<MutationEvidenceSummary>>,
    pub claims_source: Option<claims_page::ClaimsSource<'a>>,
    pub full_review: Option<&'a std::cell::RefCell<Option<FullReviewPlan>>>,
    pub next_offset: Option<&'a std::cell::Cell<Option<usize>>>,
    pub whole_files: bool,
}

fn render_selected_review_package_for(
    item_id: &str,
    result_text: Option<&str>,
    worktree: Option<&TaskWorktree>,
    params: &Value,
    settled: bool,
    checkout: Option<CheckoutMetadata<'_>>,
    context: Option<ReviewDeliveryContext<'_>>,
) -> String {
    let claims = delivery_claims(result_text);
    let range = params.get("range").and_then(Value::as_str);
    let files = params.get("files").and_then(Value::as_array);
    let context = if params["delivery"] == "full" {
        Some(ReviewDeliveryContext {
            whole_files: true,
            ..context.unwrap_or(ReviewDeliveryContext {
                internal_docs_json: "[]",
                path_history: None,
                tool_fallback: None,
                evidence_summary: None,
                claims_source: Some(claims_page::ClaimsSource { id: item_id, range }),
                full_review: None,
                next_offset: None,
                whole_files: false,
            })
        })
    } else {
        context
    };
    let path_history = context.and_then(|context| context.path_history);
    let internal_docs_json = context.map(|context| context.internal_docs_json);
    let is_files_mode = params.get("delivery").and_then(Value::as_str) == Some("files");
    if let Some(offset) = params
        .get("offset")
        .and_then(Value::as_u64)
        .and_then(|offset| usize::try_from(offset).ok())
        .filter(|_| claims_page::is_claims_page_request(params, "files"))
    {
        let review = git_review_for_delivery(worktree, range, checkout).ok();
        let (text, _) = render_worker_claims_at(
            &claims,
            review.as_ref().map(|review| review.repo.as_str()),
            review.as_ref().map(|review| review.candidate.as_str()),
        );
        let source = context
            .and_then(|context| context.claims_source)
            .unwrap_or(claims_page::ClaimsSource { id: item_id, range });
        let page = claims_page::render(&text, source, offset);
        if let Some(slot) = context.and_then(|context| context.next_offset) {
            slot.set(page.next_offset);
        }
        return page.text;
    }
    if is_files_mode {
        files_inventory::render_selected(
            item_id,
            result_text,
            worktree,
            params,
            settled,
            checkout,
            path_history,
            internal_docs_json,
        )
    } else if range.is_none() && files.is_none() {
        render_review_package_settled(
            item_id,
            result_text,
            worktree,
            review_budget(),
            settled,
            checkout,
            context,
        )
    } else {
        match git_review_for_delivery(worktree, range, checkout) {
            Ok(mut review) => {
                if settled {
                    settled_worktree_state(&mut review);
                }
                apply_checkout_state(&mut review, worktree, checkout);
                if let Some(requested) = range.filter(|_| {
                    review.files.is_empty()
                        && !(params["delivery"] == "full"
                            && internal_docs_json.is_some_and(report_only::has_carried_docs))
                }) {
                    // An empty range has nothing to judge; the worker's claims describe the whole
                    // delivery, not this range, so they are not repeated here.
                    return format!(
                        "DELIVERY {item_id} · range {requested} has no changes (base {} · candidate {}); nothing to review in this range.",
                        short_sha(&review.base),
                        short_sha(&review.candidate),
                    );
                }
                let notices = select_review_files(&mut review, files, worktree, internal_docs_json);
                let mut rendered = selected_single::render_selection_or_single(
                    item_id,
                    &claims,
                    &review,
                    params,
                    review_budget(),
                    files.is_some(),
                    context,
                );
                if !notices.is_empty() {
                    let selection = format!("FILE SELECTION: {}\n", notices.join("; "));
                    if let Some(plan) = context.and_then(|context| context.full_review) {
                        if let Some(plan) = plan.borrow_mut().as_mut() {
                            plan.before = selection;
                            return rendered;
                        }
                    }
                    rendered.insert_str(0, &selection);
                }
                rendered
            }
            Err(reason) => render_claims_only(
                item_id,
                &claims,
                &enrich_reclaimed_error(reason, worktree, checkout),
            ),
        }
    }
}

/// Append only complete lines that fit; return the number omitted for the trailer.
fn append_bounded_lines(output: &mut String, text: &str, byte_limit: usize) -> usize {
    let mut used = 0;
    let mut omitted = 0;
    for line in text.lines() {
        if line.len() + 1 <= byte_limit.saturating_sub(used) {
            output.push_str(line);
            output.push('\n');
            used += line.len() + 1;
        } else {
            omitted += 1;
        }
    }
    omitted
}

/// Both inventories and refusal rollups follow the same directory boundaries.
/// Refusals group even a single artifact; inventories keep small groups explicit.
fn render_file_directory_rows(
    files: &[&DiffFile],
    directory: &str,
    rows: &mut Vec<String>,
    artifact_kind: Option<&str>,
) {
    let mut direct = Vec::new();
    let mut children = std::collections::BTreeMap::<&str, Vec<&DiffFile>>::new();
    for file in files {
        let path = file.path.as_str();
        if let Some(slash) = path[directory.len()..].find('/') {
            let child = &path[..directory.len() + slash + 1];
            children.entry(child).or_default().push(*file);
        } else {
            direct.push(*file);
        }
    }
    // Keep unrelated subtrees separate, following shared parent components until
    // a useful grouping boundary. Generated-output directories are one boundary
    // even when their files are scattered over many nested run directories.
    // The repository root itself is never collapsed.
    let name = directory
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or("");
    let generated_directory = GENERATED_DATA_DIRS.contains(&name)
        || (artifact_kind.is_some()
            && ARTIFACT_DIRECTORY_KINDS.iter().any(|(dir, _)| *dir == name));
    let threshold = if artifact_kind.is_some() {
        0
    } else {
        FILE_LIST_DIRECTORY_THRESHOLD
    };
    let dense_child = children.values().any(|child| child.len() > threshold);
    if !directory.is_empty()
        && files.len() > threshold
        && (generated_directory || direct.len() > threshold || !dense_child)
    {
        if let Some(kind) = artifact_kind {
            rows.push(format!(
                "  {} files under {directory} ({kind}); narrow with paths: [{}]",
                files.len(),
                serde_json::json!(directory),
            ));
            return;
        }
        let insertions: u64 = files.iter().map(|file| file.insertions).sum();
        let deletions: u64 = files.iter().map(|file| file.deletions).sum();
        let mut largest = files.to_vec();
        largest.sort_by(|a, b| {
            (b.insertions + b.deletions)
                .cmp(&(a.insertions + a.deletions))
                .then_with(|| a.path.cmp(&b.path))
        });
        let examples = largest
            .iter()
            .take(3)
            .map(|file| {
                format!(
                    "{} (+{}/-{})",
                    file.display_path(),
                    file.insertions,
                    file.deletions
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        rows.push(format!(
            "  {directory}  {} files  +{insertions}/-{deletions} · largest: {examples}",
            files.len(),
        ));
        return;
    }
    if let Some(kind) = artifact_kind {
        if !direct.is_empty() {
            let count = direct.len();
            rows.push(if kind == "lockfile" {
                format!("  {count} lockfile{}", if count == 1 { "" } else { "s" })
            } else {
                format!("  {count} files at repository root ({kind})")
            });
        }
    } else {
        rows.extend(direct.iter().map(|file| file.stat_row()));
    }
    for (child, files) in children {
        render_file_directory_rows(&files, child, rows, artifact_kind);
    }
}

fn git_review(worktree: Option<&TaskWorktree>) -> Result<GitReview, String> {
    git_review_for_range(worktree, None)
}

#[derive(Clone)]
pub struct ReviewRange {
    repo: String,
    live_worktree: bool,
    base: String,
    candidate: String,
    base_source: String,
    dispatch_base_is_not_ancestor: bool,
    range: String,
}

impl ReviewRange {
    pub fn extend_claims(&self, claims: &mut Value, history: &DeliveryPathHistory) {
        history.extend_claims(claims, &self.repo, &self.base, &self.candidate);
    }
}

pub fn resolve_review_range(
    worktree: Option<&TaskWorktree>,
    explicit_range: Option<&str>,
) -> Result<ReviewRange, String> {
    resolve_review_target(worktree, explicit_range, false)
}

pub fn resolve_review_target(
    worktree: Option<&TaskWorktree>,
    explicit_range: Option<&str>,
    repository_only: bool,
) -> Result<ReviewRange, String> {
    let worktree = worktree.ok_or_else(|| "execution has no recorded git worktree".to_string())?;
    let _git = if repository_only {
        None
    } else {
        crate::git_policy::worker::task_scope_if_present(worktree, &worktree.branch)?
    };
    let live_worktree = _git.is_some();
    let repo = if live_worktree {
        worktree.path.as_str()
    } else {
        worktree.repo_root.as_str()
    };
    if repo.trim().is_empty() {
        return Err("execution has no recorded repository path".to_string());
    }

    let (base, candidate, base_source, rebased, range) = if let Some(requested) = explicit_range {
        crate::git_input::refuse_option(requested, "range")?;
        let separator = if requested.contains("...") {
            "..."
        } else {
            ".."
        };
        let (from, to) = requested
            .split_once(separator)
            .filter(|(from, to)| !from.is_empty() && !to.is_empty() && !to.contains(".."))
            .ok_or_else(|| {
                format!("range refused: {requested:?}; expected base..tip or base...tip")
            })?;
        let resolve = |revision: &str| {
            crate::git_input::refuse_option(revision, "range endpoint")?;
            resolve_review_commit(repo, revision).map_err(|_| {
                format!("range refused: endpoint {revision:?} does not resolve to a commit")
            })
        };
        let mut base = resolve(from)?;
        let candidate = resolve(to)?;
        let range = format!("{base}{separator}{candidate}");
        if separator == "..." {
            base = git_text(repo, &["merge-base", &base, &candidate])
                .map_err(|error| format!("range refused: {requested:?}: {error}"))?;
        }
        (
            base,
            candidate,
            format!("explicit range {requested}"),
            false,
            range,
        )
    } else {
        let candidate = if live_worktree {
            git_text(repo, &["rev-parse", "HEAD"])
                .map_err(|error| format!("live worktree HEAD is unavailable: {error}"))?
        } else {
            if worktree.branch.trim().is_empty() {
                return Err(format!("{RECLAIMED_WORKTREE} and the execution branch is unknown, so the delivery diff can't be read from it"));
            }
            resolve_review_commit(repo, &worktree.branch).map_err(|_| {
                format!(
                    "{RECLAIMED_WORKTREE} and branch {} no longer exists, so the delivery diff can't be read from it",
                    worktree.branch
                )
            })?
        };
        let (base, base_source, rebased) = delivery_review_base(repo, worktree, &candidate)?;
        let range = format!("{base}..{candidate}");
        (base, candidate, base_source, rebased, range)
    };
    Ok(ReviewRange {
        repo: repo.to_string(),
        live_worktree,
        base,
        candidate,
        base_source,
        dispatch_base_is_not_ancestor: rebased,
        range,
    })
}

fn git_review_for_range(
    worktree: Option<&TaskWorktree>,
    explicit_range: Option<&str>,
) -> Result<GitReview, String> {
    git_review_for_range_with_git(worktree, explicit_range, git_bytes_with_input)
}

fn git_review_for_range_with_git(
    worktree: Option<&TaskWorktree>,
    explicit_range: Option<&str>,
    git: impl Fn(&str, &[&str], &[u8]) -> Result<Vec<u8>, String>,
) -> Result<GitReview, String> {
    git_review_at(worktree, explicit_range, None, git)
}

fn git_review_for_delivery(
    worktree: Option<&TaskWorktree>,
    explicit_range: Option<&str>,
    checkout: Option<CheckoutMetadata<'_>>,
) -> Result<GitReview, String> {
    match (
        checkout.and_then(|checkout| checkout.repository_range),
        explicit_range,
    ) {
        (Some(range), _) => git_review_at(worktree, None, Some(range), git_bytes_with_input),
        (None, Some(range)) => git_review_for_range(worktree, Some(range)),
        (None, None) => git_review(worktree),
    }
}

fn git_review_at(
    worktree: Option<&TaskWorktree>,
    explicit_range: Option<&str>,
    repository_range: Option<&Result<ReviewRange, String>>,
    git: impl Fn(&str, &[&str], &[u8]) -> Result<Vec<u8>, String>,
) -> Result<GitReview, String> {
    let worktree = worktree.ok_or_else(|| "execution has no recorded git worktree".to_string())?;
    let _git = if repository_range.is_some() {
        None
    } else {
        crate::git_policy::worker::task_scope_if_present(worktree, &worktree.branch)?
    };
    let ReviewRange {
        repo,
        live_worktree,
        base,
        candidate,
        base_source,
        range,
        ..
    } = match repository_range {
        Some(range) => range.clone(),
        None => resolve_review_range(Some(worktree), explicit_range),
    }?;
    let repo = repo.as_str();
    let raw_diff = git(
        repo,
        &[
            "diff",
            "--no-ext-diff",
            "--no-color",
            "--find-renames",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            "--unified=3",
            "--end-of-options",
            &range,
            "--",
        ],
        &[],
    )
    .map_err(|error| format!("git could not produce {range}: {error}"))?;
    let raw_numstat = git(
        repo,
        &[
            "diff",
            "--no-ext-diff",
            "--find-renames",
            "--numstat",
            "-z",
            "--end-of-options",
            &range,
            "--",
        ],
        &[],
    )
    .map_err(|error| format!("git could not stat {range}: {error}"))?;
    let stats = parse_numstat(&raw_numstat)?;
    let diff_text = String::from_utf8_lossy(&raw_diff);
    let mut hunks = diff_patch::hunks_by_path(&diff_text)?;
    if stats.len() != hunks.len() {
        return Err(format!(
            "git diff/stat file counts disagree (diff {}, stat {})",
            hunks.len(),
            stats.len()
        ));
    }

    let mut test_regions = candidate_blobs::test_regions(repo, &candidate, &stats, &git)?;
    let files = stats
        .iter()
        .map(|stat| {
            let cfg_test_regions = test_regions.remove(&stat.path).unwrap_or_default();
            Ok(DiffFile {
                path: stat.path.clone(),
                rename_from: stat.rename_from.clone(),
                insertions: stat.insertions,
                deletions: stat.deletions,
                hunks: diff_patch::take_hunks(&mut hunks, &stat.path, stat.rename_from.as_deref())?,
                cfg_test_regions,
            })
        })
        .collect::<Result<Vec<_>, String>>()?;
    let insertions = stats.iter().map(|stat| stat.insertions).sum();
    let deletions = stats.iter().map(|stat| stat.deletions).sum();
    let (tree_state, uncommitted_work) = if live_worktree {
        match inspect_uncommitted_work(repo) {
            Ok(Some(work)) => (format!("dirty:{}", work.files), Some(work)),
            Ok(None) => ("clean".into(), None),
            Err(error) => (
                format!(
                    "unknown (the worker checkout's uncommitted state could not be read, so only the committed diff is shown: {})",
                    clean_claim_line(&error)
                ),
                None,
            ),
        }
    } else {
        let status = if repository_range.is_none() && Path::new(&worktree.path).exists() {
            "checkout unavailable"
        } else {
            "checkout missing"
        };
        (
            checkout_state_line(status, repo, &candidate, worktree, None),
            None,
        )
    };

    Ok(GitReview {
        repo: repo.to_string(),
        candidate,
        base,
        base_source,
        tree_state,
        uncommitted_work,
        files,
        insertions,
        deletions,
        diff_bytes: raw_diff.len(),
    })
}

pub fn delivery_review_base(
    repo: &str,
    worktree: &TaskWorktree,
    candidate: &str,
) -> Result<(String, String, bool), String> {
    delivery_review_base_with_ancestry(repo, worktree, candidate, git_ancestry)
}

fn delivery_review_base_with_ancestry(
    repo: &str,
    worktree: &TaskWorktree,
    candidate: &str,
    probe: impl FnOnce(&str, &str, &str) -> Result<bool, String>,
) -> Result<(String, String, bool), String> {
    let recorded = worktree.base_sha.trim();
    crate::git_input::refuse_option(recorded, "dispatch base ref")?;
    let recorded_commit = (!recorded.is_empty())
        .then(|| resolve_review_commit(repo, recorded).ok())
        .flatten();
    // A commit is its own ancestor. With no new commits the delivery is only
    // the worktree's dirt, not inherited history from an older merge base.
    if recorded_commit.as_deref() == Some(candidate) {
        return Ok((
            candidate.to_string(),
            format!("no commits beyond the dispatch base {candidate}"),
            false,
        ));
    }
    let ancestry = recorded_commit
        .as_deref()
        .map(|recorded| probe(repo, recorded, candidate));
    let dispatch_base_is_not_ancestor = ancestry == Some(Ok(false));
    let integration_repo = if worktree.repo_root.trim().is_empty() {
        repo
    } else {
        worktree.repo_root.as_str()
    };
    // Prefer the integration repository's checked-out branch over the worker's
    // HEAD or a hard-coded main: a rebase can leave the dispatch base far behind.
    // Without a checked-out branch, the recorded dispatch base still defines the review.
    let integration_ref = match integration_branch(integration_repo) {
        Ok(reference) => reference,
        Err(error) if error.code == "integration_branch_unavailable" => {
            return recorded_commit
                .map(|recorded| (
                    recorded,
                    "recorded dispatch base; no integration branch checked out".to_string(),
                    dispatch_base_is_not_ancestor,
                ))
                .ok_or_else(|| format!(
                    "review integration branch is unavailable and no usable recorded dispatch base exists: {error}"
                ));
        }
        Err(error) => return Err(format!("review integration branch is unavailable: {error}")),
    };
    let integration =
        git_text(integration_repo, &["rev-parse", &integration_ref]).map_err(|error| {
            format!("review integration ref {integration_ref} is unavailable: {error}")
        })?;
    let target = integration_ref
        .strip_prefix("refs/heads/")
        .unwrap_or(&integration_ref);
    let base = match (
        git_text(repo, &["merge-base", candidate, &integration]),
        &recorded_commit,
    ) {
        (Ok(base), _) => base,
        // Git fails without a message only when the two commits have no common
        // ancestor, for example after the integration branch's history was rewritten.
        (Err(error), Some(recorded)) if error.is_empty() => {
            return Ok((
                recorded.clone(),
                format!("recorded base; this branch and {target} share no history"),
                dispatch_base_is_not_ancestor,
            ))
        }
        (Err(error), _) => {
            return Err(format!(
                "review merge base with {integration_ref} is unavailable: {error}"
            ))
        }
    };
    // A worker may have been dispatched from a branch ahead of the integration branch.
    // Its inherited commits are not part of the delivery, even when the merge base is older.
    if let Some(recorded) = recorded_commit
        .as_ref()
        .filter(|_| ancestry == Some(Ok(true)))
    {
        let source = if base == candidate {
            format!("recorded dispatch base; the delivery is already in {target}")
        } else {
            "recorded dispatch base; ancestor of delivery".to_string()
        };
        return Ok((recorded.clone(), source, false));
    }
    if base == candidate {
        // Merging before settlement must not erase the review: the integration merge
        // base is now the candidate itself, so use its earlier history instead.
        let first_parent = git_text(
            repo,
            &["rev-parse", "--verify", &format!("{candidate}^1")],
        )
        .map_err(|error| {
            format!(
                "the delivery is already in {target}, but its recorded dispatch base is unusable and the candidate's first parent is unavailable: {error}"
            )
        })?;
        let reason = match recorded_commit.as_deref() {
            Some(_) if matches!(ancestry, Some(Err(_))) => format!(
                "ancestry unknown ({})",
                ancestry.as_ref().unwrap().as_ref().unwrap_err()
            ),
            Some(recorded) => format!(
                "recorded dispatch base {} is not an ancestor",
                short_sha(recorded)
            ),
            None if recorded.is_empty() => "no recorded dispatch base".to_string(),
            None => format!(
                "recorded dispatch base {} is unavailable",
                short_sha(recorded)
            ),
        };
        return Ok((
            first_parent,
            format!(
                "candidate's first parent on worker branch; the delivery is already in {target}; {reason}"
            ),
            dispatch_base_is_not_ancestor,
        ));
    }
    let source = match recorded_commit {
        Some(_) if matches!(ancestry, Some(Err(_))) => format!(
            "merge base with {target}; ancestry unknown ({})",
            ancestry.as_ref().unwrap().as_ref().unwrap_err()
        ),
        Some(recorded) => format!(
            "merge base with {target}; recorded dispatch base {} is not an ancestor (rebased delivery)",
            short_sha(&recorded)
        ),
        None if recorded.is_empty() => {
            format!("merge base with {target}; no recorded dispatch base")
        }
        None => format!(
            "merge base with {target}; recorded dispatch base {} is unavailable",
            short_sha(recorded)
        ),
    };
    Ok((base, source, dispatch_base_is_not_ancestor))
}

#[cfg(test)]
fn render_git_review(
    item_id: &str,
    claims: &Value,
    review: &GitReview,
    budget_tokens: usize,
) -> String {
    render_git_review_with_internal_docs(item_id, claims, review, budget_tokens, None)
}

pub fn render_git_review_with_internal_docs(
    item_id: &str,
    claims: &Value,
    review: &GitReview,
    budget_tokens: usize,
    context: Option<ReviewDeliveryContext<'_>>,
) -> String {
    render_git_review_mode_with_internal_docs(
        item_id,
        claims,
        review,
        budget_tokens,
        true,
        false,
        context,
    )
}

#[cfg(test)]
fn render_git_review_mode(
    item_id: &str,
    claims: &Value,
    review: &GitReview,
    budget_tokens: usize,
    whole_delivery: bool,
    files_named: bool,
) -> String {
    render_git_review_mode_with_internal_docs(
        item_id,
        claims,
        review,
        budget_tokens,
        whole_delivery,
        files_named,
        None,
    )
}

fn render_git_review_mode_with_internal_docs(
    item_id: &str,
    claims: &Value,
    review: &GitReview,
    budget_tokens: usize,
    whole_delivery: bool,
    files_named: bool,
    context: Option<ReviewDeliveryContext<'_>>,
) -> String {
    let (full_claims, evidence_summary) =
        render_worker_claims_at(claims, Some(&review.repo), Some(&review.candidate));
    let claims_source = claims_source(item_id, context);
    if let Some(summary) = context.and_then(|context| context.evidence_summary) {
        let _ = summary.set(evidence_summary);
    }
    // Naming a file lifts the per-file limit, but not the package budget.
    let byte_budget = review_byte_budget(budget_tokens);
    let tool_fallback = context.and_then(|context| context.tool_fallback);
    let limits = if files_named {
        FileLimits {
            named: true,
            per_file_bytes: DELIVERY_REVIEW_BYTE_BUDGET.saturating_sub(NAMED_FILE_HEADROOM_BYTES),
        }
    } else {
        FileLimits::UNNAMED
    };
    let move_mode = whole_delivery
        && (declares_parity_move(claims)
            || (review.diff_bytes > MOVE_MODE_DIFF_BYTE_THRESHOLD
                && summary_declares_relocation(claims)));
    let mut header = format!(
        "DELIVERY {item_id} · candidate {} · base {} ({}) · tree {}",
        short_sha(&review.candidate),
        short_sha(&review.base),
        review.base_source,
        review.tree_state,
    );
    if let Some(work) = review.uncommitted_work {
        header.push_str(&format!(
            "\nUNCOMMITTED WORK IN WORKTREE: {} files (+{}/-{}) not in candidate {} - prompt the worker to commit before judging the diff",
            work.files,
            work.insertions,
            work.deletions,
            short_sha(&review.candidate),
        ));
    }
    if let Some(stray) = stray_dirty_paths_claim(claims) {
        header.push_str(&format!(
            "\nSTRAY DIRTY PATHS: {stray} - not in declared changed_files; harvest proceeded with this caveat",
        ));
    }
    if whole_delivery {
        let coverage_claims = context
            .and_then(|context| context.path_history)
            .filter(|history| !history.is_empty())
            .map(|history| {
                let mut coverage_claims = claims.clone();
                history.extend_claims(
                    &mut coverage_claims,
                    &review.repo,
                    &review.base,
                    &review.candidate,
                );
                coverage_claims
            });
        if let Some(divergence) = diff_declaration_divergence_with_internal_docs(
            coverage_claims.as_ref().unwrap_or(claims),
            &review.files,
            context.map(|context| context.internal_docs_json),
        ) {
            header.push_str(&format!("\n{divergence}"));
        }
    }
    let whole_files = context.is_some_and(|context| context.whole_files);
    let report_only = whole_files
        && context.is_some_and(|context| report_only::has_carried_docs(context.internal_docs_json));
    let (files, changes) = (review.files.len(), (review.insertions, review.deletions));
    header.push_str(&report_only::counts_line(report_only, files, changes));
    if (!move_mode || files == 0) && whole_files {
        let plan = FullReviewPlan::new(
            item_id,
            review,
            header,
            full_claims,
            claims_source,
            files_named,
            byte_budget,
        );
        if let Some(slot) = context.and_then(|context| context.full_review) {
            *slot.borrow_mut() = Some(plan);
            return String::new();
        }
        let escaped_budget =
            tool_fallback.map_or(usize::MAX, |_| crate::tool_result_pages::PAGE_BYTES - 2);
        return plan
            .render(
                escaped_budget,
                crate::tool_result_pages::MAX_MODEL_VISIBLE_LINES - 1,
            )
            .unwrap_or_else(|| plan.fallback());
    }
    let assemble = |body: &str, rendering: &str, claims: &str| {
        let label = format!(" KiB rendered · {rendering}");
        let bytes_without_size = header.len() + label.len() + body.len() + claims.len() + 4;
        let size_digits = (bytes_without_size / 1024).to_string().len();
        let kib = (bytes_without_size + size_digits) / 1024;
        format!("{header}{kib}{label}\n\n{body}\n\n{claims}")
    };
    let rendering_label = |body: &str, over_budget, limits: FileLimits| {
        let not_rendered = body
            .lines()
            .filter(|line| line.starts_with(NOT_RENDERED_PREFIX))
            .count();
        let mut rendering = if move_mode {
            "move mode: parity pin".to_string()
        } else if over_budget {
            "abbreviated: over the 64 KiB reply budget; each shortened file names how to read it"
                .to_string()
        } else if not_rendered > 0 {
            format!(
                "partial: {not_rendered} files abbreviated to stat lines (generated data or over the {} KiB per-file limit; each names how to read it)",
                limits.per_file_bytes / 1024,
            )
        } else {
            "rendered in full".to_string()
        };
        if not_rendered > 0 && (move_mode || over_budget) {
            rendering.push_str(&format!(
                " · {not_rendered} not rendered (generated data or over the {} KiB per-file limit; each names how to read it)",
                limits.per_file_bytes / 1024,
            ));
        }
        rendering
    };
    let (body, rendering) = if move_mode {
        // For relocations, review the recorded evidence that behavior stayed the same instead of
        // constructing a potentially huge changed-logic diff.
        let verification = render_tier(
            &review.files,
            ReviewTier::Verification,
            if whole_files {
                TierRenderMode::GroupedFull
            } else {
                TierRenderMode::Full
            },
            limits,
        );
        let file_stats = render_file_stats(&review.files);
        let body = format!(
            "MOVE MODE: reviewed by parity pin, not by diff\n\n[FILE STAT]\n{file_stats}\n\n[1 VERIFICATION CODE]  {}\n{verification}\n\n[PARITY EVIDENCE]\n{}",
            completeness_label(&verification),
            render_parity_evidence(claims)
        );
        (body, rendering_label(&verification, false, limits))
    } else {
        // Measure all changed-logic hunks in the selection before deciding whether to show only
        // the first per file. Generated data and oversized verification or trust-boundary files
        // that cannot render at full length already use stat lines.
        let full_limits = if files_named {
            FileLimits {
                per_file_bytes: DELIVERY_REVIEW_BYTE_BUDGET,
                ..limits
            }
        } else {
            limits
        };
        let measured = render_doctrine_sections(
            &review.files,
            true,
            full_limits,
            FileLimits {
                per_file_bytes: usize::MAX,
                ..limits
            },
        );
        let label = rendering_label(&measured, false, full_limits);
        let measured_diff = assemble(&measured, &label, "");
        let over_budget = measured_diff.len() > byte_budget
            || (tool_fallback.is_some() && !tool_review_fits(&[&measured_diff], 0, files_named));
        if files_named && !over_budget {
            (measured, label)
        } else {
            let sections = render_doctrine_sections(&review.files, !over_budget, limits, limits);
            let label = rendering_label(&sections, over_budget, limits);
            (sections, label)
        }
    };
    let diff = assemble(&body, &rendering, "");
    let claims_section = if files_named {
        claims_source.omitted(true)
    } else {
        claims_page::after_diff(&full_claims, claims_source, &diff, tool_fallback.is_some())
    };
    let package = assemble(&body, &rendering, &claims_section);
    if let Some(overflow) = ReviewOverflow::measure(&package, tool_fallback.is_some(), files_named)
    {
        let fallback = render_over_ceiling(
            item_id,
            review,
            &claims_source.omitted(files_named),
            overflow,
        );
        if let Some(slot) = tool_fallback {
            let _ = slot.set(fallback.clone());
        }
        return fallback;
    }
    if let Some(slot) = tool_fallback {
        let _ = slot.set(render_over_ceiling(
            item_id,
            review,
            &claims_source.omitted(files_named),
            ReviewOverflow::Envelope,
        ));
    }
    package
}

fn claims_source<'a>(
    item_id: &'a str,
    context: Option<ReviewDeliveryContext<'a>>,
) -> claims_page::ClaimsSource<'a> {
    context
        .and_then(|context| context.claims_source)
        .unwrap_or(claims_page::ClaimsSource {
            id: item_id,
            range: None,
        })
}

fn render_claims_only(item_id: &str, claims: &Value, reason: &str) -> String {
    format!(
        "DELIVERY {item_id} · candidate unavailable · base unavailable · tree unknown\nDIFF UNAVAILABLE: {reason}\nCLAIMS-ONLY FALLBACK: git-unverified worker narrative\n\n{}",
        render_worker_claims(claims)
    )
}

/// `limits` bound files in tiers 1 and 2; `tier_three_limits` bound changed logic, so the budget
/// can measure tier 3 as it would render in full while tiers 1 and 2 stay limited.
fn render_doctrine_sections(
    files: &[DiffFile],
    tier_three_full: bool,
    limits: FileLimits,
    tier_three_limits: FileLimits,
) -> String {
    let tier_three_mode = if tier_three_full {
        TierRenderMode::Full
    } else {
        TierRenderMode::FirstHunk
    };
    let verification = render_tier(
        files,
        ReviewTier::Verification,
        TierRenderMode::Full,
        limits,
    );
    let boundary = render_tier(
        files,
        ReviewTier::TrustBoundary,
        TierRenderMode::Full,
        limits,
    );
    format!(
        "[1 VERIFICATION CODE]  {}\n{verification}\n\n[2 TRUST BOUNDARY]  {}\n{boundary}\n\n[3 CHANGED LOGIC]  (full when total under budget; otherwise per-file stat + first hunk, rest on demand)\n{}",
        completeness_label(&verification),
        completeness_label(&boundary),
        render_tier(files, ReviewTier::ChangedLogic, tier_three_mode, tier_three_limits),
    )
}

/// Tiers 1 and 2 are complete by doctrine; the label stays truthful when a
/// generated or oversized file in them rendered as a stat line instead.
fn completeness_label(tier_text: &str) -> &'static str {
    if tier_text
        .lines()
        .any(|line| line.starts_with(NOT_RENDERED_PREFIX))
    {
        "(complete except files marked not rendered)"
    } else {
        "(always complete)"
    }
}

#[derive(Clone, Copy)]
enum TierRenderMode {
    Full,
    GroupedFull,
    FirstHunk,
}

/// How large one file's rendered diff may be before it is replaced by its stat
/// line and a pointer to read it alone.
#[derive(Clone, Copy, Debug)]
struct FileLimits {
    /// The caller named every file in the package through `files`: generated
    /// data renders, and the limit is the reply budget rather than the
    /// per-file share of it.
    named: bool,
    per_file_bytes: usize,
}

impl FileLimits {
    const UNNAMED: Self = Self {
        named: false,
        per_file_bytes: PER_FILE_RENDER_LIMIT_BYTES,
    };
}

/// Data written by a run (results, recordings, snapshots) is not verification
/// code even when it lives under tests/: a few hundred lines of it renders as a
/// stat line wherever it falls. Schemas are contracts, not run output.
fn is_generated_data(file: &DiffFile) -> bool {
    let path = &file.path;
    if file.insertions + file.deletions <= GENERATED_DATA_LINE_THRESHOLD
        || path.ends_with(".schema.json")
    {
        return false;
    }
    let data_extension = has_extension(path, GENERATED_DATA_EXTENSIONS);
    // A source file under a directory that happens to be named `results` or
    // `artifacts` is still code someone wrote, so the directory rule skips it.
    let source_extension = has_extension(path, SOURCE_EXTENSIONS);
    let generated_directory = path
        .split('/')
        .rev()
        .skip(1)
        .any(|segment| GENERATED_DATA_DIRS.contains(&segment));
    data_extension || (generated_directory && !source_extension)
}

fn has_extension(path: &str, extensions: &[&str]) -> bool {
    path.rsplit('/')
        .next()
        .unwrap_or(path)
        .rsplit_once('.')
        .is_some_and(|(_, extension)| {
            extensions
                .iter()
                .any(|candidate| extension.eq_ignore_ascii_case(candidate))
        })
}

fn not_rendered_line(path: &str, lines: u64, reason: NotRendered) -> String {
    let narrow = serde_json::json!([path]);
    match reason {
        NotRendered::GeneratedData => format!(
            "{NOT_RENDERED_PREFIX}generated data, {lines} lines; narrow with paths: {narrow} to read it"
        ),
        NotRendered::OverFileLimit => {
            format!("{NOT_RENDERED_PREFIX}{lines} lines; narrow with paths: {narrow} to read it")
        }
        NotRendered::OverCeilingAlone => format!(
            "{NOT_RENDERED_PREFIX}{lines} lines exceeds the 64 KiB reply budget on its own; split the range at intermediate commits or read the file locally"
        ),
    }
}

#[derive(Clone, Copy)]
enum NotRendered {
    GeneratedData,
    OverFileLimit,
    OverCeilingAlone,
}

fn render_tier(
    files: &[DiffFile],
    tier: ReviewTier,
    mode: TierRenderMode,
    limits: FileLimits,
) -> String {
    let mut rendered = Vec::new();
    let grouped_candidates = matches!(mode, TierRenderMode::GroupedFull).then(|| {
        files
            .iter()
            .map(|file| {
                if !limits.named && is_generated_data(file) {
                    return Vec::new();
                }
                let selected: Vec<_> = split_unified_hunks(&file.hunks)
                    .into_iter()
                    .filter(|hunk| classify_hunk(file, hunk) == tier)
                    .collect();
                if full_hunks(&selected.join("\n")).len() > limits.per_file_bytes {
                    return Vec::new();
                }
                selected
            })
            .collect::<Vec<_>>()
    });
    let grouped = grouped_candidates
        .as_ref()
        .map(|hunks| hunk_groups::group_tier(files.iter().zip(hunks.iter().map(Vec::as_slice))));
    for (index, file) in files.iter().enumerate() {
        let all_hunks = split_unified_hunks(&file.hunks);
        if all_hunks.is_empty() {
            if file.tier() == tier {
                rendered.push(format!(
                    "  {}  +{}/-{}\n{}",
                    file.display_path(),
                    file.insertions,
                    file.deletions,
                    full_hunks("")
                ));
            }
            continue;
        }

        let selected = all_hunks
            .iter()
            .copied()
            .filter(|hunk| classify_hunk(file, hunk) == tier)
            .collect::<Vec<_>>();
        let selected = if let Some(row) = grouped
            .as_ref()
            .zip(grouped_candidates.as_ref())
            .filter(|(_, hunks)| !hunks[index].is_empty())
            .map(|(rows, _)| &rows[index])
        {
            if !row.shared.is_empty() {
                rendered.push(row.shared.trim_end_matches('\n').to_owned());
            }
            row.unique.as_slice()
        } else {
            selected.as_slice()
        };
        if selected.is_empty() {
            continue;
        }
        let selected_text = selected.join("\n");
        let (insertions, deletions) = if selected.len() == all_hunks.len() {
            (file.insertions, file.deletions)
        } else {
            hunk_stats(&selected_text)
        };
        let fits = |body: &str| body.len() <= limits.per_file_bytes;
        let body = if !limits.named && is_generated_data(file) {
            not_rendered_line(
                &file.path,
                insertions + deletions,
                NotRendered::GeneratedData,
            )
        } else {
            let body = match mode {
                TierRenderMode::Full | TierRenderMode::GroupedFull => full_hunks(&selected_text),
                TierRenderMode::FirstHunk => {
                    abbreviated_hunks(&file.path, &selected_text, !limits.named)
                }
            };
            // Changed logic already has a lighter form than omission: its first hunk with the
            // rest on demand. Tiers 1 and 2 have no partial form, so they go to a stat line.
            let abbreviated = (!fits(&body)
                && tier == ReviewTier::ChangedLogic
                && matches!(mode, TierRenderMode::Full))
            .then(|| abbreviated_hunks(&file.path, &selected_text, !limits.named));
            match abbreviated {
                _ if fits(&body) => body,
                Some(abbreviated) if fits(&abbreviated) => abbreviated,
                _ => not_rendered_line(
                    &file.path,
                    insertions + deletions,
                    if limits.named {
                        NotRendered::OverCeilingAlone
                    } else {
                        NotRendered::OverFileLimit
                    },
                ),
            }
        };
        rendered.push(format!(
            "  {}  +{}/-{}\n{}",
            file.display_path(),
            insertions,
            deletions,
            body
        ));
    }

    if rendered.is_empty() {
        empty_tier_line(files, tier)
    } else {
        rendered.join("\n")
    }
}

fn full_hunks(hunks: &str) -> String {
    if hunks.trim().is_empty() {
        "    (binary or metadata-only change; no unified hunks)".to_string()
    } else {
        indent_hunks(hunks)
    }
}

/// `cap_new_file` limits a newly added file to its first `NEW_FILE_FIRST_HUNK_LINES` lines. It is
/// off when the caller named the file through `files`, because that call is how the pointer
/// below tells the reader to get the rest; capping it too would leave no way to read it whole.
fn abbreviated_hunks(path: &str, hunks: &str, cap_new_file: bool) -> String {
    let (first, remaining) = first_hunk(hunks);
    if first.trim().is_empty() {
        return format!(
            "    (binary or metadata-only change; no unified hunks)\n    remaining hunks: read it with paths: [\"{path}\"]"
        );
    }
    if cap_new_file {
        if let Some(capped) = capped_new_file_hunk(path, &first) {
            return capped;
        }
    }
    let mut rendered = indent_hunks(&first);
    if remaining > 0 {
        rendered.push_str(&format!(
            "\n    remaining hunks: read it with paths: [\"{path}\"]"
        ));
    }
    rendered
}

/// A newly added file arrives as one hunk holding the whole file, so "first hunk" alone does not
/// shorten it: a delivery of many new files rendered tens of thousands of tokens in the shortened
/// view. Git writes a file added from nothing with an empty pre-image (`@@ -0,0 +1,N @@`); such a
/// hunk past the cap renders its header, its first lines, and one line naming how many lines were
/// left out and how to read them. Returns `None` for any hunk the cap does not apply to.
fn capped_new_file_hunk(path: &str, hunk: &str) -> Option<String> {
    let mut lines = hunk.lines();
    let header = lines.next()?;
    if !header.starts_with("@@ -0,0 ") {
        return None;
    }
    let body = lines.collect::<Vec<_>>();
    if body.len() <= NEW_FILE_FIRST_HUNK_LINES {
        return None;
    }
    let shown = &body[..NEW_FILE_FIRST_HUNK_LINES];
    // Count file lines, not diff lines: a trailing "\ No newline at end of file" marker is not
    // a line of the file.
    let remaining = body[NEW_FILE_FIRST_HUNK_LINES..]
        .iter()
        .filter(|line| !line.starts_with('\\'))
        .count();
    let narrow = serde_json::json!([path]);
    let mut rendered = indent_hunks(&format!("{header}\n{}", shown.join("\n")));
    rendered.push_str(&format!(
        "\n    ... {remaining} more lines of this new file not shown; read it whole with paths: {narrow} (optionally with the same range), or read {} at the delivery commit in the worktree",
        path
    ));
    Some(rendered)
}

fn render_file_stats(files: &[DiffFile]) -> String {
    if files.is_empty() {
        return "  none".to_string();
    }
    files
        .iter()
        .map(DiffFile::stat_row)
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn render_worker_claims(claims: &Value) -> String {
    render_worker_claims_with_repo(claims, None)
}

fn render_worker_claims_with_repo(claims: &Value, repo: Option<&str>) -> String {
    render_worker_claims_at(claims, repo, None).0
}

/// `candidate` is the delivered commit in `repo`; a mutation's path is checked there, or in
/// `repo`'s working tree when no commit is known.
fn render_worker_claims_at(
    claims: &Value,
    repo: Option<&str>,
    candidate: Option<&str>,
) -> (String, MutationEvidenceSummary) {
    let mut lines = vec![
        "[4 WORKER CLAIMS]  (unverified until reconciled against 1-3)".to_string(),
        "  disclosed break policy: check whether it invalidates the reported results; do not merely discount it by a notch".to_string(),
        format!(
            "  summary: {}",
            worker_summary(claims).unwrap_or_else(|| "absent".to_string())
        ),
    ];

    // Read once per review, only if a Rust pair is actually compared, and dropped
    // with the review. See same_manifest_target.
    let cargo_targets: OnceCell<Vec<CargoTarget>> = OnceCell::new();
    let mut package_manifests = HashMap::new();
    let mut mutation_paths = MutationPaths::new(repo, candidate);
    let evidence = claims
        .get("mutation_evidence")
        .or_else(|| claims.get("mutationEvidence"))
        .and_then(Value::as_array);
    let has_mutation_evidence = evidence.is_some_and(|entries| !entries.is_empty());
    let mut evidence_summary = MutationEvidenceSummary::default();
    let reddened_paths = evidence
        .into_iter()
        .flatten()
        .filter(|entry| evidence_summary.record(entry, &mut mutation_paths))
        .map(|entry| evidence_path(&claim_field(entry, "applied_evidence", "appliedEvidence")))
        .collect::<Vec<_>>();
    let entries = claim_entries(claims, "verified");
    if entries.is_empty() {
        lines.push("  verified: absent".to_string());
    } else {
        for (index, claim) in entries.iter().enumerate() {
            let mut marks = Vec::new();
            if mutation_claim(claim) && !has_mutation_evidence {
                marks.push("MUTATION CLAIM WITHOUT EVIDENCE");
            }
            if piped_exit_unsound(claim) {
                marks.push("EXIT CODE UNSOUND: piped runner");
            }
            let marks = if marks.is_empty() {
                String::new()
            } else {
                format!(" · {}", marks.join(" · "))
            };
            lines.push(format!("  verified[{}]: {claim}{marks}", index + 1));
        }
    }

    if let Some(evidence) = evidence {
        for (index, entry) in evidence.iter().enumerate() {
            let field = |snake: &str, camel: &str| {
                entry
                    .get(snake)
                    .or_else(|| entry.get(camel))
                    .and_then(Value::as_str)
                    .map(clean_claim_line)
                    .unwrap_or_default()
            };
            let control = field("control", "control");
            let expected_red = field("expected_red", "expectedRed");
            let captured_output_raw = entry
                .get("captured_output")
                .or_else(|| entry.get("capturedOutput"))
                .and_then(Value::as_str)
                .unwrap_or_default()
                .trim();
            let captured_output = clean_claim_line(captured_output_raw);
            let applied_evidence = field("applied_evidence", "appliedEvidence");
            let outcome = field("outcome", "outcome");
            let captured_rendered = if captured_output.is_empty() {
                "CLAIMED-NO-OUTPUT"
            } else {
                &captured_output
            };
            let applied_rendered = nonempty_or_dash(&applied_evidence);
            let expected_failed = expected_test_failed(captured_output_raw, &expected_red);
            let named_tests = named_test_lines(captured_output_raw);
            let collateral = named_tests
                .failed_names()
                .any(|name| !test_name_matches(name, &expected_red));
            let outcome_rendered = match outcome.as_str() {
                "reddened" => "reddened",
                "undefended" => "UNDEFENDED: mutation applied, nothing reddened",
                "not_reached" => "INCONCLUSIVE: mutation not reached",
                "hung" => "INCONCLUSIVE: suite hung",
                _ if outcome.is_empty() && expected_failed => "reddened (inferred)",
                _ => "UNSTATED OUTCOME",
            };
            let mut marks = Vec::new();
            if outcome == "undefended" {
                let undefended_path = evidence_path(&applied_evidence);
                let reached = undefended_path.as_deref().map_or_else(
                    || !reddened_paths.is_empty(),
                    |path| {
                        reddened_paths.iter().flatten().any(|red| red == path)
                            || reddened_paths.iter().flatten().any(|red| {
                                same_manifest_target(
                                    repo,
                                    &cargo_targets,
                                    &mut package_manifests,
                                    red,
                                    path,
                                )
                            })
                    },
                );
                if !reached {
                    marks.push(format!(
                        "UNFALSIFIED: no reddened control reached {}",
                        undefended_path.as_deref().unwrap_or("this package")
                    ));
                }
            }
            if !captured_output.is_empty() && applied_evidence.is_empty() {
                marks.push("HALF-PROVEN: no mutation-applied evidence".to_owned());
            } else if !applied_evidence.is_empty() && !mutation_paths.recorded(&applied_evidence) {
                marks.push("applied evidence doesn't name a delivered file and line as `<path>:<line>` or `<path>:<line>: <code>`".to_owned());
            }
            let line_kinds = || {
                format!(
                    "test lines read: {TEST_NAME_LINE_KINDS:?}; kinds found: {:?}",
                    named_tests.line_kinds
                )
            };
            if !captured_output.is_empty()
                && matches!(outcome.as_str(), "" | "reddened")
                && !expected_failed
            {
                let mark = if expected_red.is_empty() {
                    "expected test name not recorded in structured fields"
                } else if named_tests
                    .names
                    .iter()
                    .any(|(name, _)| test_name_matches(name, &expected_red))
                {
                    "expected test failure not found in captured output"
                } else if looks_like_script_or_command(&expected_red) {
                    "output format not readable: the expected red control is a script or command, and prefrontal reads only test-framework result lines, so this red can't be checked"
                } else if named_tests.names.is_empty() {
                    "unrecognized test output format"
                } else {
                    "expected test name not found in captured output"
                };
                marks.push(format!(
                    "{mark} (looked for {expected_red:?}; tests named in the output, with failed: {:?}; {})",
                    named_tests.names, line_kinds()
                ));
            }
            if expected_failed && collateral {
                marks.push("INVALID MUTATION: collateral failures, re-run with a mutation that perturbs only the property under test".to_owned());
            }
            if let Some(run_count) = run_summary_count(captured_output_raw) {
                let named_count = named_tests.names.len();
                if run_count == 0 {
                    marks.push("FILTER MATCHED NOTHING".to_owned());
                } else if run_count != named_count {
                    marks.push(format!(
                        "TEST NAME COUNT DISAGREEMENT: the run summary counts {run_count} tests, the output names {named_count} ({})",
                        line_kinds()
                    ));
                }
            }
            if piped_exit_unsound(captured_output_raw) {
                marks.push("EXIT CODE UNSOUND: piped runner".to_owned());
            }
            let marks = if marks.is_empty() {
                String::new()
            } else {
                format!(" · {}", marks.join(" · "))
            };
            lines.push(format!(
                "  mutation_evidence[{}]: control: {} · expected_red: {} · captured_output: {} · applied_evidence: {} · outcome: {}{}",
                index + 1,
                nonempty_or_dash(&control),
                nonempty_or_dash(&expected_red),
                captured_rendered,
                applied_rendered,
                outcome_rendered,
                marks,
            ));
        }
    }

    let least_confident = claims.get("least_confident").and_then(Value::as_array);
    if least_confident.is_none_or(|entries| entries.is_empty()) {
        lines.push("  least_confident: absent".to_string());
    } else if let Some(entries) = least_confident {
        for (index, entry) in entries.iter().enumerate() {
            let path = claim_field(entry, "path", "path");
            let hunk = claim_field(entry, "hunk_or_symbol", "hunk_or_symbol");
            let why = claim_field(entry, "why", "why");
            lines.push(format!(
                "  least_confident[{}]: {} · {} · {}",
                index + 1,
                nonempty_or_dash(&path),
                nonempty_or_dash(&hunk),
                nonempty_or_dash(&why)
            ));
        }
    }

    let confidence = claims
        .get("confidence")
        .and_then(Value::as_u64)
        .filter(|value| *value <= 100)
        .map(|value| value.to_string())
        .unwrap_or_else(|| "absent".to_string());
    lines.push(format!("  confidence: {confidence}"));
    (lines.join("\n"), evidence_summary)
}

fn stray_dirty_paths_claim(claims: &Value) -> Option<String> {
    let entries = claims
        .get("stray_dirty_paths")
        .or_else(|| claims.get("strayDirtyPaths"))
        .and_then(Value::as_array)?;
    let paths: Vec<&str> = entries
        .iter()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|path| !path.is_empty())
        .collect();
    (!paths.is_empty()).then(|| paths.join(", "))
}

/// Report where the rendered diff and the worker's own declaration disagree, in
/// BOTH directions, and never act on it. A declaration for a frozen internal document
/// or script that settlement will copy is not Git work and is excluded from this comparison;
/// ignored files that are not carried remain visible as declaration-only paths.
///
/// The review base is the dispatch cut, which can be wrong when a parent hands a slice
/// additional files after it starts. If those files arrive as cherry-picks, they share
/// ancestry with the worker's commits, so merge-base cannot identify which changes came
/// from the parent and which came from the worker. Keep both path sets visible and let
/// the reviewer resolve mismatches from the recorded base and commit provenance.
///
/// Deliberately NOT a filter: an out-of-fence edit is exactly what this package
/// exists to catch, so every diff path is retained and no path is labelled as
/// parent noise or as an unauthorized edit. For paths not explained by carried
/// internal docs, scripts, or the worker's declaration, the cause is genuinely
/// unresolved and the wording must not pretend otherwise.
///
/// This is not a health check: matching sets do not prove attribution, because a
/// declaration can also list paths already present in the recorded review base.
/// The rendered header always names that base and the candidate commit so a reviewer
/// can inspect provenance even when the two path sets match.
#[cfg(test)]
fn diff_declaration_divergence(claims: &Value, files: &[DiffFile]) -> Option<String> {
    let empty = std::collections::BTreeSet::new();
    diff_declaration_divergence_with_paths(claims, files, &empty, &empty)
}

fn diff_declaration_divergence_with_internal_docs(
    claims: &Value,
    files: &[DiffFile],
    internal_docs_json: Option<&str>,
) -> Option<String> {
    let (carried_paths, uncarried_paths) = frozen_internal_doc_paths(internal_docs_json);
    diff_declaration_divergence_with_paths(claims, files, &carried_paths, &uncarried_paths)
}

fn frozen_internal_doc_paths(
    internal_docs_json: Option<&str>,
) -> (
    std::collections::BTreeSet<String>,
    std::collections::BTreeSet<String>,
) {
    use base64::Engine;
    let Some(docs) = internal_docs_json.and_then(|json| crate::internal_docs::parse(json).ok())
    else {
        return (Default::default(), Default::default());
    };
    let mut carried = std::collections::BTreeSet::new();
    let mut uncarried = std::collections::BTreeSet::new();
    for doc in docs {
        let path = doc.path.trim().trim_start_matches("./").to_string();
        if doc.uncarried {
            uncarried.insert(path);
            continue;
        }
        let parsed_path = Path::new(&path);
        if !crate::internal_docs::is_carried_path(&path)
            || crate::internal_docs::CARRIED_ROOTS
                .iter()
                .any(|root| parsed_path == Path::new(root))
            || !parsed_path
                .components()
                .all(|component| matches!(component, std::path::Component::Normal(_)))
            || doc.skip_reason().is_some()
            || doc.refusal.is_some()
        {
            continue;
        }
        let Some(encoded) = doc.content_base64.as_deref() else {
            continue;
        };
        let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(encoded) else {
            continue;
        };
        if bytes.len() as u64 == doc.size {
            carried.insert(path);
        }
    }
    (carried, uncarried)
}

pub fn append_completion_artifacts(
    mut package: String,
    result_text: Option<&str>,
    task_id: Option<&str>,
) -> String {
    if let Some(section) = completion_artifact_section(result_text, task_id) {
        if !package.is_empty() {
            package.push_str("\n\n");
        }
        package.push_str(&section);
    }
    package
}

#[derive(Default)]
struct CompletionArtifact {
    path: String,
    kind: String,
    bytes: Option<u64>,
}

/// The absolute artifact paths a completion declares: exactly the set the COMPLETION ARTIFACTS
/// section lists. Core preserves those of them that sit inside build output it is about to drop.
pub fn declared_completion_artifact_paths(result_text: Option<&str>) -> Vec<String> {
    declared_completion_artifacts(result_text)
        .into_keys()
        .collect()
}

fn declared_completion_artifacts(
    result_text: Option<&str>,
) -> std::collections::BTreeMap<String, CompletionArtifact> {
    let claims = delivery_claims(result_text);
    let mut artifacts = std::collections::BTreeMap::<String, CompletionArtifact>::new();
    if let Some(declared) = claims.get("artifacts") {
        collect_completion_artifacts(declared, None, &mut artifacts);
    }
    artifacts
}

/// Where a declared artifact can be read now. A path that is gone is never listed as present:
/// either core kept a copy when it removed the build output holding it, or the line says the
/// artifact was removed and not preserved.
fn artifact_location(
    artifact: &CompletionArtifact,
    preserved: Option<&crate::artifact_preservation::PreservedArtifactManifest>,
) -> (Option<u64>, Option<String>) {
    let record = preserved.and_then(|manifest| manifest.artifacts.get(&artifact.path));
    if let Some(copy) = record.and_then(|record| {
        record
            .preserved_path
            .as_deref()
            .filter(|copy| std::fs::symlink_metadata(copy).is_ok())
    }) {
        let bytes = artifact.bytes.or_else(|| record.map(|record| record.bytes));
        return (
            bytes,
            Some(format!(
                "preserved at {}, original path removed with build output",
                clean_claim_line(copy)
            )),
        );
    }
    if std::fs::symlink_metadata(&artifact.path).is_ok() {
        return (artifact.bytes, None);
    }
    let reason = record
        .and_then(|record| record.notice.as_deref())
        .map(|notice| format!("removed, not preserved ({})", clean_claim_line(notice)))
        .unwrap_or_else(|| "removed, not preserved".to_string());
    (artifact.bytes, Some(reason))
}

fn completion_artifact_section(result_text: Option<&str>, task_id: Option<&str>) -> Option<String> {
    let claims = delivery_claims(result_text);
    let artifacts = declared_completion_artifacts(result_text);

    if artifacts.is_empty() {
        return result_mentions_artifacts(result_text, &claims).then(|| {
            "[COMPLETION ARTIFACTS]\n  report mentions artifacts, none recorded".to_string()
        });
    }

    let preserved = task_id.and_then(|task_id| {
        crate::artifact_preservation::read_manifest(
            &crate::artifact_preservation::preserved_artifacts_root(),
            task_id,
        )
    });
    let mut lines = vec!["[COMPLETION ARTIFACTS]".to_string()];
    for artifact in artifacts.values() {
        let (bytes, location) = artifact_location(artifact, preserved.as_ref());
        let bytes = bytes
            .map(|bytes| format!("{bytes} bytes"))
            .unwrap_or_else(|| "byte size unavailable".to_string());
        let location = location
            .map(|location| format!(" · {location}"))
            .unwrap_or_default();
        lines.push(format!(
            "  kind: {} · {bytes} · {}{location}",
            clean_claim_line(&artifact.kind),
            clean_claim_line(&artifact.path),
        ));
    }
    Some(lines.join("\n"))
}

fn collect_completion_artifacts(
    value: &Value,
    context: Option<&str>,
    artifacts: &mut std::collections::BTreeMap<String, CompletionArtifact>,
) {
    match value {
        Value::Object(fields) => {
            let explicit_kind = fields
                .get("kind")
                .or_else(|| fields.get("type"))
                .and_then(Value::as_str);
            let explicit_bytes = artifact_byte_size(fields);
            let record_path = ["absolute_path", "absolutePath", "path"]
                .iter()
                .find_map(|key| fields.get(*key).and_then(Value::as_str))
                .filter(|path| Path::new(path).is_absolute());
            let is_artifact_record = record_path.is_some()
                && (explicit_kind.is_some()
                    || explicit_bytes.is_some()
                    || fields.contains_key("absolute_path")
                    || fields.contains_key("absolutePath"));
            if is_artifact_record {
                if let Some(path) = record_path {
                    let kind = explicit_kind
                        .map(str::to_string)
                        .or_else(|| context.map(artifact_kind_from_key))
                        .unwrap_or_else(|| "file".to_string());
                    insert_completion_artifact(artifacts, path, kind, explicit_bytes);
                }
            }
            for (key, child) in fields {
                if matches!(
                    key.as_str(),
                    "kind" | "type" | "path" | "absolute_path" | "absolutePath"
                ) {
                    continue;
                }
                if let Some(path) = child.as_str().filter(|_| is_absolute_path_field(key)) {
                    if Path::new(path).is_absolute() {
                        let stem = artifact_path_field_stem(key);
                        let kind = explicit_kind
                            .map(str::to_string)
                            .or_else(|| (!stem.is_empty()).then(|| artifact_kind_from_key(&stem)))
                            .or_else(|| context.map(artifact_kind_from_key))
                            .unwrap_or_else(|| "file".to_string());
                        insert_completion_artifact(artifacts, path, kind, explicit_bytes);
                    }
                } else {
                    collect_completion_artifacts(child, Some(key), artifacts);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_completion_artifacts(item, context, artifacts);
            }
        }
        Value::String(path) if context.is_some_and(|key| is_absolute_path_field(key)) => {
            if Path::new(path).is_absolute() {
                let kind = context
                    .map(artifact_path_field_stem)
                    .filter(|stem| !stem.is_empty())
                    .map(|stem| artifact_kind_from_key(&stem))
                    .unwrap_or_else(|| "file".to_string());
                insert_completion_artifact(artifacts, path, kind, None);
            }
        }
        _ => {}
    }
}

fn artifact_byte_size(fields: &serde_json::Map<String, Value>) -> Option<u64> {
    ["byte_size", "byteSize", "size_bytes", "sizeBytes", "bytes"]
        .iter()
        .find_map(|key| fields.get(*key).and_then(Value::as_u64))
}

fn is_absolute_path_field(key: &str) -> bool {
    matches!(key, "absolute_path" | "absolutePath")
        || key.ends_with("_absolute_path")
        || key.ends_with("AbsolutePath")
}

fn artifact_path_field_stem(key: &str) -> String {
    key.strip_suffix("_absolute_path")
        .or_else(|| key.strip_suffix("AbsolutePath"))
        .or_else(|| key.strip_suffix("absolute_path"))
        .unwrap_or(key)
        .trim_matches(['_', '-', ' '])
        .to_string()
}

fn artifact_kind_from_key(key: &str) -> String {
    let kind = key
        .replace('_', " ")
        .replace('-', " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if kind.is_empty() {
        "file".to_string()
    } else {
        kind
    }
}

fn insert_completion_artifact(
    artifacts: &mut std::collections::BTreeMap<String, CompletionArtifact>,
    path: &str,
    kind: String,
    declared_bytes: Option<u64>,
) {
    let bytes = declared_bytes.or_else(|| {
        std::fs::metadata(path)
            .ok()
            .filter(|metadata| metadata.is_file())
            .map(|metadata| metadata.len())
    });
    let next = CompletionArtifact {
        path: path.to_string(),
        kind,
        bytes,
    };
    artifacts
        .entry(path.to_string())
        .and_modify(|existing| {
            if existing.kind == "file" && next.kind != "file" {
                existing.kind = next.kind.clone();
            }
            if existing.bytes.is_none() {
                existing.bytes = next.bytes;
            }
        })
        .or_insert(next);
}

fn result_mentions_artifacts(result_text: Option<&str>, claims: &Value) -> bool {
    fn mentions(value: &Value) -> bool {
        match value {
            Value::String(text) => text.split(|ch: char| !ch.is_alphanumeric()).any(|word| {
                word.eq_ignore_ascii_case("artifact") || word.eq_ignore_ascii_case("artifacts")
            }),
            Value::Array(items) => items.iter().any(mentions),
            Value::Object(fields) => fields
                .iter()
                .filter(|(key, _)| key.as_str() != "artifacts")
                .any(|(_, value)| mentions(value)),
            _ => false,
        }
    }

    if mentions(claims) {
        return true;
    }
    let Some(text) = result_text else {
        return false;
    };
    let Some(open) = text.rfind(MASON_RESULT_OPEN) else {
        return text.split(|ch: char| !ch.is_alphanumeric()).any(|word| {
            word.eq_ignore_ascii_case("artifact") || word.eq_ignore_ascii_case("artifacts")
        });
    };
    let start = open + MASON_RESULT_OPEN.len();
    let Some(close) = text[start..].find(MASON_RESULT_CLOSE) else {
        return false;
    };
    let before = &text[..open];
    let after = &text[start + close + MASON_RESULT_CLOSE.len()..];
    [before, after].iter().any(|part| {
        part.split(|ch: char| !ch.is_alphanumeric()).any(|word| {
            word.eq_ignore_ascii_case("artifact") || word.eq_ignore_ascii_case("artifacts")
        })
    })
}

pub fn delivery_claims(text: Option<&str>) -> Value {
    text.and_then(declaration::declaration_value)
        .unwrap_or(Value::Null)
}

fn worker_summary(claims: &Value) -> Option<String> {
    if let Some(summary) = claims.get("summary").and_then(Value::as_str) {
        let summary = clean_claim_line(summary);
        if !summary.is_empty() {
            return Some(summary);
        }
    }
    let notes = claims.get("notes").and_then(Value::as_array)?;
    let summary = notes
        .iter()
        .filter_map(Value::as_str)
        .map(clean_claim_line)
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>()
        .join(" | ");
    (!summary.is_empty()).then_some(summary)
}

fn declares_parity_move(claims: &Value) -> bool {
    let serialized = claims.to_string().to_ascii_lowercase();
    is_parity_marker(&serialized)
}

fn is_parity_marker(text: &str) -> bool {
    text.contains("token-parity")
        || text.contains("token parity")
        || text.contains("parity census")
        || text.contains("parity_census")
        || text.contains("sha-pin")
        || text.contains("sha pin")
        || text.contains("sha_pin")
}

fn summary_declares_relocation(claims: &Value) -> bool {
    worker_summary(claims).is_some_and(|summary| {
        let summary = summary.to_ascii_lowercase();
        summary.contains("relocation")
            || summary.contains("relocated")
            || summary.contains("physical split")
            || summary.contains("move-only")
    })
}

#[derive(Clone, Debug)]
struct CargoTarget {
    key: String,
    kinds: Vec<String>,
    src_path: PathBuf,
}

#[derive(Default)]
struct ContentMatchCounts {
    inside_cfg_test: usize,
    adding_test_attribute: usize,
}

fn tier_globs(tier: ReviewTier) -> &'static [&'static str] {
    TIER_GLOB_TABLE
        .iter()
        .find_map(|(candidate, globs)| (*candidate == tier).then_some(*globs))
        .unwrap_or(&[])
}

fn split_unified_hunks(hunks: &str) -> Vec<&str> {
    let mut starts = Vec::new();
    let mut offset = 0;
    for line in hunks.split_inclusive('\n') {
        if line.starts_with("@@") {
            starts.push(offset);
        }
        offset += line.len();
    }
    starts
        .iter()
        .enumerate()
        .map(|(index, start)| {
            let end = starts.get(index + 1).copied().unwrap_or(hunks.len());
            hunks[*start..end].trim_end_matches('\n')
        })
        .collect()
}

fn hunk_stats(hunks: &str) -> (u64, u64) {
    hunks.lines().fold((0, 0), |(added, deleted), line| {
        if line.starts_with('+') {
            (added + 1, deleted)
        } else if line.starts_with('-') {
            (added, deleted + 1)
        } else {
            (added, deleted)
        }
    })
}

fn classify_hunk(file: &DiffFile, hunk: &str) -> ReviewTier {
    let path_tier = file.tier();
    if path_tier == ReviewTier::Verification || !file.path.ends_with(".rs") {
        return path_tier;
    }
    // A hunk that adds test items belongs in verification even when the file
    // path sits on a trust boundary; other hunks keep the file's own tier.
    let (inside_cfg_test, adding_test_attribute) = content_match(file, hunk);
    if inside_cfg_test || adding_test_attribute {
        ReviewTier::Verification
    } else {
        path_tier
    }
}

fn content_match(file: &DiffFile, hunk: &str) -> (bool, bool) {
    let inside_cfg_test = hunk_post_image_range(hunk).is_some_and(|hunk_range| {
        file.cfg_test_regions
            .iter()
            .any(|region| region.contains(hunk_range))
    });
    let adding_test_attribute = hunk.lines().any(|line| {
        line.strip_prefix('+').is_some_and(|added| {
            let added = added.trim_start();
            added.starts_with("#[test]") || added.starts_with("#[tokio::test")
        })
    });
    (inside_cfg_test, adding_test_attribute)
}

fn content_match_counts(files: &[DiffFile]) -> ContentMatchCounts {
    let mut counts = ContentMatchCounts::default();
    // Count test hunks across every changed Rust file so the empty-tier line
    // stays truthful when a trust-boundary file holds them.
    for file in files {
        if !file.path.ends_with(".rs") {
            continue;
        }
        for hunk in split_unified_hunks(&file.hunks) {
            let (inside, adding) = content_match(file, hunk);
            counts.inside_cfg_test += usize::from(inside);
            counts.adding_test_attribute += usize::from(adding);
        }
    }
    counts
}

fn hunk_post_image_range(hunk: &str) -> Option<LineRange> {
    let header = hunk.lines().next()?;
    let post = header
        .split_whitespace()
        .find(|field| field.starts_with('+'))?
        .trim_start_matches('+');
    let start = post.split(',').next()?.parse::<usize>().ok()?;
    let mut cursor = start;
    let mut changed_start = None;
    let mut changed_end = None;
    for line in hunk.lines().skip(1) {
        match line.as_bytes().first().copied() {
            Some(b'+') => {
                changed_start.get_or_insert(cursor);
                changed_end = Some(cursor);
                cursor += 1;
            }
            Some(b'-') => {
                changed_start.get_or_insert(cursor);
                changed_end = Some(changed_end.map_or(cursor, |end| end.max(cursor)));
            }
            Some(b' ') => cursor += 1,
            _ => {}
        }
    }
    Some(LineRange {
        start: changed_start.unwrap_or(start),
        end: changed_end.unwrap_or(start),
    })
}

fn empty_tier_line(files: &[DiffFile], tier: ReviewTier) -> String {
    match tier {
        ReviewTier::Verification => {
            let counts = content_match_counts(files);
            format!(
                "  none matched (path globs: {} · content: {} hunks inside #[cfg(test)]/#[cfg(any(test,...))] items, {} hunks adding #[test])",
                tier_globs(ReviewTier::Verification).join(", "),
                counts.inside_cfg_test,
                counts.adding_test_attribute,
            )
        }
        ReviewTier::TrustBoundary => format!(
            "  none matched (path globs: {})",
            tier_globs(ReviewTier::TrustBoundary).join(", ")
        ),
        ReviewTier::ChangedLogic => "  none matched (path globs: fallback after verification/trust-boundary rules · content: cfg(test) and test-attribute hunks excluded)".to_string(),
    }
}

fn claim_entries(claims: &Value, key: &str) -> Vec<String> {
    claims
        .get(key)
        .and_then(Value::as_array)
        .map(|entries| {
            entries
                .iter()
                .filter_map(|entry| {
                    entry
                        .as_str()
                        .or_else(|| entry.get("text").and_then(Value::as_str))
                })
                .map(clean_claim_line)
                .filter(|entry| !entry.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

fn mutation_claim(claim: &str) -> bool {
    let claim = claim.to_ascii_lowercase();
    let words: Vec<_> = claim
        .split(|character: char| !character.is_ascii_alphanumeric())
        .filter(|word| !word.is_empty())
        .collect();
    let has_word = |word: &str| words.contains(&word);
    // A skipped check is not evidence that a mutation was exercised, even when
    // the reason for skipping mentions the mutation test by name.
    if [
        "skipped",
        "not run",
        "did not run",
        "didn't run",
        "not performed",
        "not executed",
        "not attempted",
        "prohibited",
        "not authorized",
        "not authorised",
        "unauthorized",
        "unauthorised",
    ]
    .iter()
    .any(|status| claim.contains(status))
    {
        return false;
    }

    let mutation_named = ["mutation", "mutant", "mutating"]
        .iter()
        .any(|word| has_word(word));
    let mutation_outcome = ["applied", "reddened", "turned"]
        .iter()
        .any(|word| has_word(word))
        || words.windows(2).any(|pair| pair == ["red", "proof"]);
    let passed_mutation_check = (claim.contains("mutation check")
        || claim.contains("mutation test"))
        && ["passed", "succeeded", "produced"]
            .iter()
            .any(|word| has_word(word));
    let break_reddened =
        has_word("break") && (has_word("reddened") || (has_word("turned") && has_word("red")));
    let non_vacuity_control =
        claim.contains("non-vacuity") && (has_word("control") || has_word("break"));

    (mutation_named && mutation_outcome)
        || passed_mutation_check
        || break_reddened
        || non_vacuity_control
}

#[derive(Debug)]
enum EvidenceShellToken<'a> {
    Word(String),
    Operator(&'a str, usize),
}

// Keep shell words distinct from operators: test filters and heredoc bodies are
// data, and command substitutions are not part of the top-level pipeline.
fn evidence_shell_tokens(text: &str) -> Vec<EvidenceShellToken<'_>> {
    let mut tokens = Vec::new();
    let mut cursor = 0;
    let mut heredocs = Vec::new();
    while cursor < text.len() {
        let rest = &text[cursor..];
        let character = rest.chars().next().unwrap();
        if character == '\n' {
            cursor += 1;
            tokens.push(EvidenceShellToken::Operator("\n", cursor));
            for (delimiter, strip_tabs) in heredocs.drain(..) {
                while cursor < text.len() {
                    let end = text[cursor..]
                        .find('\n')
                        .map_or(text.len(), |end| cursor + end);
                    let line = &text[cursor..end];
                    cursor = (end + 1).min(text.len());
                    if (if strip_tabs {
                        line.trim_start_matches('\t')
                    } else {
                        line
                    }) == delimiter
                    {
                        break;
                    }
                }
            }
        } else if character.is_whitespace() {
            cursor += character.len_utf8();
        } else if character == '#' {
            cursor = rest.find('\n').map_or(text.len(), |end| cursor + end);
        } else if let Some(operator) = [
            "<<<", "<<-", "<<", ">>", "||", "|&", "&&", "|", ";", "&", "<", ">", "(", ")",
        ]
        .into_iter()
        .find(|operator| rest.starts_with(operator))
        {
            cursor += operator.len();
            tokens.push(EvidenceShellToken::Operator(operator, cursor));
            if matches!(operator, "<<" | "<<-") {
                while text[cursor..].starts_with([' ', '\t']) {
                    cursor += 1;
                }
                let delimiter = evidence_shell_word(text, &mut cursor);
                if !delimiter.is_empty() {
                    heredocs.push((delimiter.clone(), operator == "<<-"));
                    tokens.push(EvidenceShellToken::Word(delimiter));
                }
            } else if operator == "(" {
                // A subshell also has its own exit status, not the outer pipe's.
                skip_shell_group(text, &mut cursor, ')');
            }
        } else {
            tokens.push(EvidenceShellToken::Word(evidence_shell_word(
                text,
                &mut cursor,
            )));
        }
    }
    tokens
}

fn evidence_shell_word(text: &str, cursor: &mut usize) -> String {
    let mut word = String::new();
    let mut quote = None;
    while *cursor < text.len() {
        let character = text[*cursor..].chars().next().unwrap();
        if quote.is_none() && (character.is_whitespace() || "|;&<>()".contains(character)) {
            break;
        }
        *cursor += character.len_utf8();
        match character {
            '\'' | '"' if quote == Some(character) => quote = None,
            '\'' | '"' if quote.is_none() => quote = Some(character),
            '\\' if quote != Some('\'') => {
                if let Some(next) = text[*cursor..].chars().next() {
                    // In double quotes, only shell-special characters are escaped.
                    if quote.is_none() || "$`\"\\\n".contains(next) {
                        *cursor += next.len_utf8();
                        if next != '\n' {
                            word.push(next);
                        }
                    } else {
                        word.push(character);
                    }
                }
            }
            '$' if quote != Some('\'') && text[*cursor..].starts_with('(') => {
                *cursor += 1;
                skip_shell_group(text, cursor, ')');
                word.push_str("$()");
            }
            '`' if quote != Some('\'') => {
                skip_shell_group(text, cursor, '`');
                word.push_str("``");
            }
            _ => word.push(character),
        }
    }
    word
}

fn skip_shell_group(text: &str, cursor: &mut usize, closing: char) {
    let mut quote = None;
    while *cursor < text.len() {
        let character = text[*cursor..].chars().next().unwrap();
        *cursor += character.len_utf8();
        match character {
            '\\' if quote != Some('\'') => {
                if let Some(next) = text[*cursor..].chars().next() {
                    *cursor += next.len_utf8();
                }
            }
            '\'' | '"' if quote == Some(character) => quote = None,
            '\'' | '"' if quote.is_none() => quote = Some(character),
            '$' if quote != Some('\'') && text[*cursor..].starts_with('(') => {
                *cursor += 1;
                skip_shell_group(text, cursor, ')');
            }
            '`' if quote != Some('\'') && closing != '`' => skip_shell_group(text, cursor, '`'),
            '(' if quote.is_none() && closing == ')' => skip_shell_group(text, cursor, ')'),
            c if quote.is_none() && c == closing => break,
            _ => {}
        }
    }
}

fn piped_exit_unsound(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    if lower.contains("pipestatus") || lower.contains("set -o pipefail") {
        return false;
    }
    let mut stage = Vec::new();
    for token in evidence_shell_tokens(text) {
        let pipe_end = match token {
            EvidenceShellToken::Word(word) => {
                stage.push(word.to_ascii_lowercase());
                continue;
            }
            EvidenceShellToken::Operator("|" | "|&", end) => end,
            EvidenceShellToken::Operator(";" | "\n" | "&&" | "||" | "&" | "(" | ")", _) => {
                stage.clear();
                continue;
            }
            EvidenceShellToken::Operator(_, _) => continue,
        };
        let runner_upstream = [
            &["cargo", "test"][..],
            &["cargo", "nextest"],
            &["nextest"],
            &["bun", "test"],
            &["pytest"],
            &["npm", "test"],
            &["npm", "run", "test"],
            &["go", "test"],
            &["python"],
            &["python3"],
            &["bash"],
        ]
        .iter()
        .any(|runner| stage.windows(runner.len()).any(|words| words == *runner));
        stage.clear();
        if !runner_upstream {
            continue;
        }
        let following = text[pipe_end..].to_ascii_lowercase();
        if following.contains("$?")
            || following.contains("exit code")
            || following.contains("exit=")
            || following.contains("status 0")
            || following.contains("passed")
            || following.contains("success")
        {
            return true;
        }
    }
    false
}

fn evidence_entry_reddened(entry: &Value, paths: &mut MutationPaths<'_>) -> bool {
    let outcome = claim_field(entry, "outcome", "outcome");
    if !matches!(outcome.as_str(), "" | "reddened") {
        return false;
    }
    let output = entry
        .get("captured_output")
        .or_else(|| entry.get("capturedOutput"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let expected = claim_field(entry, "expected_red", "expectedRed");
    let applied = claim_field(entry, "applied_evidence", "appliedEvidence");
    let named = named_test_lines(output);
    let summary_sound =
        run_summary_count(output).is_none_or(|count| count > 0 && count == named.names.len());
    expected_test_failed(output, &expected)
        && named
            .failed_names()
            .all(|name| test_name_matches(name, &expected))
        && paths.recorded(&applied)
        && summary_sound
        && !piped_exit_unsound(output)
}

fn evidence_path(applied_evidence: &str) -> Option<String> {
    // A location attaches the line number to the path. Read it before the
    // older whitespace-delimited forms, which can include paths in the code.
    let evidence = applied_evidence.trim();
    let unwrapped = Path::new(evidence.trim_start_matches(['`', '"', '\'', '(']));
    // A Windows drive colon belongs to the filename, not the location.
    let prefix_end = match unwrapped.components().next() {
        Some(std::path::Component::Prefix(prefix)) if unwrapped.is_absolute() => {
            evidence.len() - unwrapped.as_os_str().len() + prefix.as_os_str().len()
        }
        _ => 0,
    };
    let trim_token =
        |character: char| matches!(character, '`' | '"' | '\'' | '(' | ')' | ':' | ';' | ',');
    let source_path = |token: &str| {
        Path::new(token)
            .extension()
            .and_then(|extension| extension.to_str())
            .is_some_and(|extension| SOURCE_EXTENSIONS.contains(&extension))
    };
    if let Some(colon) = evidence[prefix_end..].find(':') {
        let (path, colon_and_location) = evidence.split_at(prefix_end + colon);
        let location = &colon_and_location[1..];
        if !location.is_empty() && !location.starts_with(char::is_whitespace) {
            let line = location.split_once(':').map_or(location, |(line, _)| line);
            let relative = prefix_end == 0
                && !path.is_empty()
                && Path::new(path).components().all(|part| {
                    matches!(
                        part,
                        std::path::Component::Normal(_) | std::path::Component::CurDir
                    )
                });
            return (relative
                && line.bytes().all(|byte| byte.is_ascii_digit())
                && line.parse::<std::num::NonZeroU64>().is_ok())
            .then(|| path.to_owned());
        }
        // A printed absolute path can contain spaces before the colon.
        let path = path.trim_matches(trim_token);
        if Path::new(path).is_absolute() && source_path(path) {
            return Some(path.to_owned());
        }
    }
    applied_evidence
        .split_whitespace()
        .map(|token| token.trim_matches(trim_token))
        .find(|token| token.contains(std::path::is_separator) && source_path(token))
        .map(str::to_string)
}

/// `targets` is read at most once per review and never outlives it. It used to be
/// a process-wide map keyed on the repository directory alone, with no manifest
/// identity, commit, or observation time beside it - so a file moved from a
/// library into its own binary kept its old membership for the life of the
/// daemon, and an unrelated library control went on certifying it as reached.
/// The reviewer cannot ask how old a remembered topology is, so it does not keep
/// one.
fn same_manifest_target(
    repo: Option<&str>,
    targets: &OnceCell<Vec<CargoTarget>>,
    package_manifests: &mut HashMap<PathBuf, Option<PathBuf>>,
    left: &str,
    right: &str,
) -> bool {
    let Some(repo) = repo else { return false };
    if left.ends_with(".rs") && right.ends_with(".rs") {
        let targets = targets.get_or_init(|| load_cargo_targets(repo));
        return resolve_cargo_target(targets, repo, left)
            .zip(resolve_cargo_target(targets, repo, right))
            .is_some_and(|(left, right)| left == right);
    }
    nearest_package_json(repo, package_manifests, left)
        .zip(nearest_package_json(repo, package_manifests, right))
        .is_some_and(|(left, right)| left == right)
}

fn resolve_cargo_target(
    targets: &[CargoTarget],
    repo: &str,
    relative_path: &str,
) -> Option<String> {
    use prefrontal_process::{path_starts_with, paths_equal};

    let candidate = Path::new(repo).join(relative_path);
    let candidate = std::fs::canonicalize(&candidate).unwrap_or(candidate);
    // Cargo metadata spells Windows paths without the verbatim prefix that canonicalize adds.
    if let Some(target) = targets
        .iter()
        .find(|target| paths_equal(&target.src_path, &candidate))
    {
        return Some(target.key.clone());
    }
    if let Some(target) = targets.iter().find(|target| {
        let parent = target.src_path.parent().unwrap_or(Path::new(""));
        let stem = target.src_path.file_stem().and_then(|stem| stem.to_str());
        (target.kinds.iter().any(|kind| kind == "test")
            && stem.is_some_and(|stem| path_starts_with(&candidate, &parent.join(stem))))
            || (target.kinds.iter().any(|kind| kind == "bin")
                && target
                    .src_path
                    .components()
                    .any(|part| part.as_os_str() == "bin")
                && path_starts_with(&candidate, parent))
    }) {
        return Some(target.key.clone());
    }
    if let Some(target) = targets.iter().find(|target| {
        target.kinds.iter().any(|kind| kind.contains("lib"))
            && path_starts_with(
                &candidate,
                target.src_path.parent().unwrap_or(Path::new("")),
            )
    }) {
        return Some(target.key.clone());
    }
    let containing = targets
        .iter()
        .filter(|target| {
            path_starts_with(
                &candidate,
                target.src_path.parent().unwrap_or(Path::new("")),
            )
        })
        .collect::<Vec<_>>();
    (containing.len() == 1).then(|| containing[0].key.clone())
}

#[cfg(test)]
thread_local! {
    static MUTATION_GIT_LOOKUPS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static CARGO_TARGET_LOADS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn load_cargo_targets(repo: &str) -> Vec<CargoTarget> {
    #[cfg(test)]
    CARGO_TARGET_LOADS.with(|count| count.set(count.get() + 1));
    Command::new("cargo")
        // Rustup's Cargo proxy needs the installed toolchains when they live outside HOME.
        .envs(std::env::var_os("RUSTUP_HOME").map(|home| ("RUSTUP_HOME", home)))
        .args(["metadata", "--no-deps", "--format-version", "1"])
        .current_dir(repo)
        .output()
        .ok()
        .filter(|output| output.status.success())
        .and_then(|output| serde_json::from_slice::<Value>(&output.stdout).ok())
        .and_then(|metadata| metadata.get("packages").and_then(Value::as_array).cloned())
        .map(|packages| {
            packages
                .iter()
                .flat_map(|package| {
                    let package_name = package["name"].as_str().unwrap_or("unknown");
                    package
                        .get("targets")
                        .and_then(Value::as_array)
                        .into_iter()
                        .flatten()
                        .filter_map(move |target| {
                            let src_path = target.get("src_path").and_then(Value::as_str)?;
                            let kinds = target
                                .get("kind")
                                .and_then(Value::as_array)?
                                .iter()
                                .filter_map(Value::as_str)
                                .map(str::to_string)
                                .collect::<Vec<_>>();
                            let target_name = target
                                .get("name")
                                .and_then(Value::as_str)
                                .unwrap_or("unknown");
                            Some(CargoTarget {
                                key: format!("{package_name}:{target_name}:{}", kinds.join(",")),
                                kinds,
                                src_path: PathBuf::from(src_path),
                            })
                        })
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default()
}

fn nearest_package_json(
    repo: &str,
    cache: &mut HashMap<PathBuf, Option<PathBuf>>,
    relative_path: &str,
) -> Option<PathBuf> {
    nearest_package_json_with(repo, cache, relative_path, |directory| {
        directory.join("package.json").is_file()
    })
}

// Mutation controls compare many file pairs. Share both hits and misses for
// ancestor directories within one review, but never reuse them in a later
// review: a new or removed manifest can change which package owns a file.
fn nearest_package_json_with(
    repo: &str,
    cache: &mut HashMap<PathBuf, Option<PathBuf>>,
    relative_path: &str,
    mut has_manifest: impl FnMut(&Path) -> bool,
) -> Option<PathBuf> {
    let root = Path::new(repo);
    let mut directory = root.join(relative_path).parent()?.to_path_buf();
    let mut visited = Vec::new();
    let result = loop {
        if let Some(result) = cache.get(&directory) {
            break result.clone();
        }
        visited.push(directory.clone());
        if has_manifest(&directory) {
            break Some(directory);
        }
        if directory == root || !directory.pop() {
            break None;
        }
    };
    for directory in visited {
        cache.insert(directory, result.clone());
    }
    result
}

fn inspect_uncommitted_work(repo: &str) -> Result<Option<UncommittedWork>, String> {
    let status = git_bytes(
        repo,
        &["status", "--porcelain=v1", "-z", "--untracked-files=all"],
    )?;
    let entries = parse_porcelain_entries(&status);
    if entries.is_empty() {
        return Ok(None);
    }

    let tracked = parse_numstat(&git_bytes(
        repo,
        &["diff", "--no-ext-diff", "--numstat", "-z", "HEAD", "--"],
    )?)?;
    let mut insertions = tracked.iter().map(|stat| stat.insertions).sum();
    let deletions = tracked.iter().map(|stat| stat.deletions).sum();
    for (status, path) in &entries {
        if status == "??" {
            if let Ok(bytes) = std::fs::read(prefrontal_core::stored_path::resolve_stored_path(
                Path::new(repo).join(path),
            )) {
                insertions += bytes.iter().filter(|byte| **byte == b'\n').count() as u64;
                if !bytes.is_empty() && !bytes.ends_with(b"\n") {
                    insertions += 1;
                }
            }
        }
    }
    Ok(Some(UncommittedWork {
        files: entries.len(),
        insertions,
        deletions,
    }))
}

fn parse_porcelain_entries(bytes: &[u8]) -> Vec<(String, String)> {
    let fields = bytes.split(|byte| *byte == 0).collect::<Vec<_>>();
    let mut entries = Vec::new();
    let mut index = 0;
    while index < fields.len() {
        let field = fields[index];
        index += 1;
        if field.len() < 4 {
            continue;
        }
        let status = String::from_utf8_lossy(&field[..2]).into_owned();
        let path = String::from_utf8_lossy(&field[3..]).into_owned();
        let renamed_or_copied = field[..2].iter().any(|kind| matches!(*kind, b'R' | b'C'));
        entries.push((status, path));
        if renamed_or_copied {
            index += 1;
        }
    }
    entries
}

fn parse_numstat(bytes: &[u8]) -> Result<Vec<FileStat>, String> {
    Ok(crate::git_numstat::parse(bytes)?
        .into_iter()
        .map(|entry| FileStat {
            path: entry.path,
            rename_from: entry.rename_from,
            insertions: entry.additions,
            deletions: entry.deletions,
        })
        .collect())
}

fn first_hunk(hunks: &str) -> (String, usize) {
    let mut headers = Vec::new();
    let mut offset = 0;
    for line in hunks.split_inclusive('\n') {
        if line.starts_with("@@") {
            headers.push(offset);
        }
        offset += line.len();
    }
    let Some(start) = headers.first().copied() else {
        return (String::new(), 0);
    };
    let end = headers.get(1).copied().unwrap_or(hunks.len());
    (
        hunks[start..end].trim_end_matches('\n').to_string(),
        headers.len().saturating_sub(1),
    )
}

fn indent_hunks(hunks: &str) -> String {
    hunks
        .lines()
        .map(|line| format!("    {line}"))
        .collect::<Vec<_>>()
        .join("\n")
}

pub mod git;
use git::{git_ancestry, git_bytes, git_bytes_with_input, git_text, resolve_review_commit};

#[cfg(test)]
fn estimated_tokens(bytes: usize) -> usize {
    bytes.div_ceil(4)
}

fn short_sha(sha: &str) -> &str {
    sha.get(..sha.len().min(12)).unwrap_or(sha)
}

fn clean_claim_line(value: &str) -> String {
    value
        .trim()
        .replace(['\r', '\n'], " ")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn claim_field(value: &Value, snake: &str, camel: &str) -> String {
    value
        .get(snake)
        .or_else(|| value.get(camel))
        .and_then(Value::as_str)
        .map(clean_claim_line)
        .unwrap_or_default()
}

fn nonempty_or_dash(value: &str) -> &str {
    if value.is_empty() {
        "-"
    } else {
        value
    }
}

#[cfg(test)]
mod tests;
