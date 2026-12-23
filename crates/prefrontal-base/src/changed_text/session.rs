//! Call-scoped capture holding for `changed_text`.
//!
//! One sidekick call holds at most one capture. Every capture-creating call
//! releases the previous capture before it reads Git, so its id is refused
//! from then on. Session attempts read the held capture by id: each attempt
//! has its own delivery record, and a review attempt is bound to one capture
//! and to a file filter that core chose and the session cannot widen.

use super::git::Git;
use super::page::{self, Piece};
use super::*;
use crate::tool_result_pages::ReaderOutcome;
use rand_core::RngCore;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

pub use super::page::PageLimits;

#[cfg(test)]
mod result_tests {
    use super::*;
    use serde_json::{json, Value};

    #[test]
    fn changed_text_small_reply_and_refusal_keep_structured_fields_and_plain_text() {
        let call = ChangedTextCall::new(CallConfig {
            capture: CaptureLimits {
                per_file_bytes: 1000,
                total_bytes: 2000,
            },
            pages: PageLimits {
                per_file_bytes: 1000,
                per_call_bytes: 2000,
            },
            planner_toplevel: PathBuf::new(),
            hunk_budget_tokens: 1000,
        });
        let attempt = call.planner_attempt();
        let note = "quoted \"evidence\"\nsecond line";
        let reply = Reply {
            capture_id: "ct_small".into(),
            inventory: None,
            page: None,
            lookup: None,
            subject_drift: Vec::new(),
            notes: vec![note.into()],
        };
        let result =
            crate::tool_result_pages::reader_result(attempt.render_result(&reply).unwrap(), None);
        assert_eq!(
            result["structuredContent"],
            json!({"capture_id":"ct_small", "notes":[note]})
        );
        let shown = result["content"][0]["text"].as_str().unwrap();
        assert!(shown.contains("capture_id: ct_small\n"));
        assert!(shown.contains(note));
        assert!(serde_json::from_str::<Value>(shown).is_err());

        let refusal = Refusal::new("denied", note);
        let result = crate::tool_result_pages::reader_result(
            attempt.render_error(&refusal).unwrap(),
            Some("changed_text_refused"),
        );
        assert_eq!(result["isError"], true);
        assert_eq!(
            result["structuredContent"],
            serde_json::to_value(refusal).unwrap()
        );
        assert!(result["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains(note));
    }

    #[test]
    fn changed_text_oversized_reply_pages_metadata_and_lookup_losslessly() {
        let call = ChangedTextCall::new(CallConfig {
            capture: CaptureLimits {
                per_file_bytes: 1_000_000,
                total_bytes: 2_000_000,
            },
            pages: PageLimits {
                per_file_bytes: 64_000,
                per_call_bytes: 128_000,
            },
            planner_toplevel: PathBuf::new(),
            hunk_budget_tokens: 1_000_000,
        });
        let attempt = call.planner_attempt();
        let reply = Reply {
            capture_id: "ct_large".into(),
            inventory: None,
            page: None,
            lookup: Some(LookupReply {
                path: "large.md".into(),
                capture: CaptureState::Kept,
                start: 1,
                end: 10_000,
                total_lines: 10_000,
                text: Some("quoted \"évidence\"\n".repeat(10_000)),
                next_start: None,
                note: None,
            }),
            subject_drift: Vec::new(),
            notes: (0..3_000)
                .map(|n| format!("file {n}: {}", "metadata ".repeat(10)))
                .collect(),
        };
        let expected = serde_json::to_value(&reply).unwrap();
        let presentation = crate::tool_result_pages::data_text(&expected);
        let mut result = attempt.render_result(&reply).unwrap();
        let mut joined = String::new();
        let mut pages = 0;
        loop {
            let decoded = crate::tool_result_pages::reader_result(result, None);
            assert!(crate::tool_result_pages::fits_result(
                &decoded,
                crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES
            ));
            assert_eq!(decoded["structuredContent"], expected);
            let shown = decoded["content"][0]["text"].as_str().unwrap();
            assert!(!crate::tool_result_diagnostics::is_json_dump(
                "changed_text",
                shown
            ));
            pages += 1;
            // The page's text ends where its fragment note or the continuation
            // notice begins, whichever the page carries first.
            let fragment_note = format!("\n[{}]", crate::tool_result_pages::FRAGMENT_NOTE);
            let more = format!("\n{}", crate::tool_result_pages::MORE_NOTICE);
            let Some((fragment, notice)) = shown
                .split_once(&fragment_note)
                .or_else(|| shown.split_once(&more))
            else {
                joined.push_str(shown);
                break;
            };
            joined.push_str(fragment);
            let next: Value = serde_json::from_str(notice.rsplit_once('\n').unwrap().1).unwrap();
            assert_eq!(
                next["cursor"]
                    .as_str()
                    .unwrap()
                    .split_once(':')
                    .unwrap()
                    .1
                    .parse::<usize>()
                    .unwrap(),
                joined.len()
            );
            result = attempt.continue_result(&next).unwrap().unwrap();
        }
        assert!(pages > 1);
        assert_eq!(joined, presentation);
        assert_eq!(joined.matches("quoted \"évidence\"\n").count(), 10_000);
        assert!(call
            .planner_attempt()
            .continue_result(&json!({"cursor":"0:1"}))
            .unwrap()
            .is_err());
    }
}

/// Owner-supplied limits and the planner facts that decide `review_mode`.
#[derive(Debug, Clone)]
pub struct CallConfig {
    pub capture: CaptureLimits,
    pub pages: PageLimits,
    /// Toplevel the planner session is bound at. A capture of another
    /// checkout is never reviewed directly.
    pub planner_toplevel: PathBuf,
    /// Largest total `est_tokens` of eligible files one direct review takes.
    pub hunk_budget_tokens: u64,
}

/// The `changed_text` tool input. A call either creates a capture (`repo` and
/// `subject`, with optional `paths`, `expect` and `include_strings`) or reads
/// the held one (`capture_id`, with optional `page` or `lookup`).
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Args {
    pub capture_id: Option<String>,
    pub repo: Option<String>,
    pub subject: Option<Subject>,
    pub paths: Option<Vec<String>>,
    pub expect: Option<Expect>,
    pub include_strings: Option<bool>,
    pub page: Option<Cursor>,
    pub lookup: Option<Lookup>,
}

/// Where the next page starts: a file, the index of one of its kept hunks,
/// and the subject line inside that hunk.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Cursor {
    pub capture_id: String,
    pub file: String,
    pub hunk: usize,
    pub line: usize,
}

/// Read captured subject text of any file in the capture, lines
/// `start..=end` (one-based, inclusive; defaults to the whole file).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Lookup {
    pub path: String,
    #[serde(default)]
    pub start: Option<usize>,
    #[serde(default)]
    pub end: Option<usize>,
}

/// One changed file as a session sees it. `delivery` reflects only the pages
/// served to the `Attempt` making the call; other attempts on the same capture
/// keep their own record.
#[derive(Debug, Clone, Serialize)]
pub struct FileEntry {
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
}

#[derive(Debug, Clone, Serialize)]
pub struct Inventory {
    pub repository: Repository,
    pub subject: Subject,
    pub pins: InventoryPins,
    /// Present only on the reply of the call that created the capture.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub review_mode: Option<ReviewMode>,
    pub files: Vec<FileEntry>,
    pub unmatched_paths: Vec<UnmatchedPath>,
    pub unstaged_files: usize,
    pub untracked_files: usize,
    pub staged_files: usize,
    pub staged_differs: Vec<String>,
}

/// The capture's pins as the model sees them. The held capture keeps the full
/// index pin (one blob id per tracked file) for core's drift checks; a reply
/// carries only how many entries it has, because on a large repository that
/// map alone is well over 100 KB and tells a reviewer nothing.
#[derive(Debug, Clone, Serialize)]
pub struct InventoryPins {
    pub base: Option<ObjectPin>,
    pub tip: Option<ObjectPin>,
    pub index_entries: usize,
}

impl From<&Pins> for InventoryPins {
    fn from(pins: &Pins) -> Self {
        Self {
            base: pins.base.clone(),
            tip: pins.tip.clone(),
            index_entries: pins.index.len(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ReviewTarget {
    pub id: String,
    pub start: usize,
    pub end: usize,
    pub text: String,
}

impl ReviewTarget {
    /// Same-line prose sentences share line numbers, so the quoted words must
    /// also overlap this target. Multi-line quotes may be re-indented.
    pub fn contains_flag(&self, flag: &Flag) -> bool {
        let quote = flag.quote.lines().next().unwrap_or("").trim();
        (self.start..=self.end).contains(&flag.line)
            && (self.text.contains(quote) || quote.contains(self.text.trim()))
    }
}

/// The changed comments and prose of one piece of a file: kept hunk `hunk`,
/// source lines `start..=end`, the positions a page cursor refers to.
/// Surrounding source stays out of pages; a reviewer that needs it reads it
/// with `lookup`.
#[derive(Debug, Clone, Serialize)]
pub struct PageItem {
    pub path: String,
    pub hunk: usize,
    pub start: usize,
    pub end: usize,
    pub targets: Vec<ReviewTarget>,
}

#[derive(Debug, Clone, Serialize)]
pub struct PageReply {
    pub items: Vec<PageItem>,
    /// `None` when no pages remain for the calling `Attempt`'s review-eligible
    /// files (all files for a planner, the filter's files for a review).
    pub next: Option<Cursor>,
}

#[derive(Debug, Clone, Serialize)]
pub struct LookupReply {
    pub path: String,
    pub capture: CaptureState,
    pub start: usize,
    pub end: usize,
    pub total_lines: usize,
    pub text: Option<String>,
    /// Set when the reply stopped at the per-call cap before `end`.
    pub next_start: Option<usize>,
    pub note: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Reply {
    pub capture_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub inventory: Option<Inventory>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub page: Option<PageReply>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lookup: Option<LookupReply>,
    /// Every change to HEAD, the index or a captured worktree file seen since
    /// the capture, each recorded once.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub subject_drift: Vec<String>,
    pub notes: Vec<String>,
}

struct LiveGuard(Arc<AtomicUsize>);

impl Drop for LiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

struct Held {
    id: String,
    capture: Capture,
    /// Pieces per entry of `capture.files`; empty for files that are not
    /// review-eligible.
    pieces: Vec<Vec<Piece>>,
    /// Drift keyed by the changed input, so each input is recorded once.
    drift: Mutex<BTreeMap<String, String>>,
    _live: LiveGuard,
}

#[derive(Default)]
struct CallState {
    captures: Vec<Arc<Held>>,
    capture_refusal: Option<String>,
}

/// The `changed_text` state of one sidekick call.
pub struct ChangedTextCall {
    config: CallConfig,
    state: Mutex<CallState>,
    // Serializes capture creation without holding `state` across Git reads.
    creating: Mutex<()>,
    live: Arc<AtomicUsize>,
    peak: AtomicUsize,
}

enum Role {
    Planner,
    Review {
        capture_id: String,
        filter: BTreeSet<String>,
    },
}

#[derive(Default)]
struct Delivered {
    served: BTreeMap<String, BTreeSet<usize>>,
}

/// One session attempt's view of the call: a planner attempt may create
/// captures; a review attempt reads one capture through its filter. A
/// failover session gets a fresh attempt, so every file starts `pending`; a
/// re-prompt of the same session keeps using the same attempt.
pub struct Attempt {
    call: Arc<ChangedTextCall>,
    role: Role,
    delivery: Mutex<BTreeMap<String, Delivered>>,
    result_pages: Mutex<Vec<ResultSnapshot>>,
}

#[derive(Clone)]
struct ResultSnapshot {
    text: Arc<str>,
    structured: Arc<serde_json::Value>,
    is_error: bool,
}

impl ResultSnapshot {
    fn render(&self, id: usize, offset: usize) -> Result<ReaderOutcome, String> {
        let page = crate::tool_result_pages::page(
            &self.text,
            offset,
            &[],
            crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES,
            |end| serde_json::json!({"cursor": format!("{id}:{end}")}),
        )?;
        Ok(ReaderOutcome::Record {
            text: crate::tool_result_pages::page_text(&page),
            structured: self.structured.as_ref().clone(),
        })
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

impl ChangedTextCall {
    pub fn new(config: CallConfig) -> Arc<Self> {
        Arc::new(Self {
            config,
            state: Mutex::default(),
            creating: Mutex::default(),
            live: Arc::default(),
            peak: AtomicUsize::new(0),
        })
    }

    pub fn planner_attempt(self: &Arc<Self>) -> Attempt {
        Attempt {
            call: self.clone(),
            role: Role::Planner,
            delivery: Mutex::default(),
            result_pages: Mutex::default(),
        }
    }

    /// A review attempt bound to `capture_id` and to `filter`, which must name
    /// files of that capture.
    pub fn review_attempt(
        self: &Arc<Self>,
        capture_id: &str,
        filter: impl IntoIterator<Item = String>,
    ) -> Result<Attempt, Refusal> {
        let held = self.held(capture_id)?;
        let filter = filter.into_iter().collect::<BTreeSet<_>>();
        if let Some(path) = filter
            .iter()
            .find(|p| !held.capture.files.iter().any(|f| &f.path == *p))
        {
            return Err(Refusal::new(
                "filter_path_not_in_capture",
                format!("{path} is not a file of capture {capture_id}"),
            ));
        }
        Ok(Attempt {
            call: self.clone(),
            role: Role::Review {
                capture_id: capture_id.into(),
                filter,
            },
            delivery: Mutex::default(),
            result_pages: Mutex::default(),
        })
    }

    pub fn current_capture_id(&self) -> Option<String> {
        lock(&self.state).captures.last().map(|h| h.id.clone())
    }

    /// Default scopes for direct reviews and additional subjects: the first
    /// capture per repository and subject with a changed file in its paths.
    /// A later focused capture does not narrow a direct review's original scope;
    /// an explicit handoff instead selects the exact capture the lead names.
    pub fn review_capture_ids(&self) -> Vec<String> {
        let state = lock(&self.state);
        let mut subjects = BTreeSet::new();
        let mut ids = Vec::new();
        for held in &state.captures {
            if !held
                .capture
                .files
                .iter()
                .any(|f| f.disposition != Disposition::OutsidePathsLimit)
            {
                continue;
            }
            let key = (
                held.capture.repository.toplevel.clone(),
                serde_json::to_string(&held.capture.subject).unwrap(),
            );
            if subjects.insert(key) {
                ids.push(held.id.clone());
            }
        }
        if ids.is_empty() {
            ids.extend(state.captures.last().map(|h| h.id.clone()));
        }
        ids
    }

    /// Captures whose bytes are still alive.
    pub fn held_captures(&self) -> usize {
        self.live.load(Ordering::SeqCst)
    }

    /// The most captures alive at once over the call's life.
    pub fn peak_held_captures(&self) -> usize {
        self.peak.load(Ordering::SeqCst)
    }

    pub fn held_bytes(&self) -> u64 {
        lock(&self.state)
            .captures
            .iter()
            .map(|h| h.capture.kept_bytes)
            .sum()
    }

    pub fn config(&self) -> &CallConfig {
        &self.config
    }

    /// Read the held capture `capture_id`, for core's coverage check and the
    /// rendered reply. Captures survive subsequent capture-creating calls.
    pub fn with_capture<R>(
        &self,
        capture_id: &str,
        read: impl FnOnce(&Capture) -> R,
    ) -> Result<R, Refusal> {
        let held = self.held(capture_id)?;
        Ok(read(&held.capture))
    }

    /// The `review_mode` the capture-creating reply for `capture_id` carried.
    pub fn review_mode(&self, capture_id: &str) -> Result<ReviewMode, Refusal> {
        self.with_capture(capture_id, |capture| {
            capture.review_mode(
                &self.config.planner_toplevel,
                self.config.hunk_budget_tokens,
            )
        })
    }

    /// Drift recorded against the held capture, for the rendered reply.
    pub fn subject_drift(&self) -> Vec<String> {
        lock(&self.state)
            .captures
            .iter()
            .flat_map(|h| lock(&h.drift).values().cloned().collect::<Vec<_>>())
            .collect()
    }

    fn held(&self, id: &str) -> Result<Arc<Held>, Refusal> {
        let state = lock(&self.state);
        state
            .captures
            .iter()
            .find(|h| h.id == id)
            .cloned()
            .ok_or_else(|| {
                Refusal::new(
                    "unknown_capture_id",
                    format!("capture_id {id} names no capture of this call"),
                )
            })
    }

    fn replace(&self, request: &Request) -> Result<Arc<Held>, Refusal> {
        let _creating = lock(&self.creating);
        // Keep the old inventory and delivery valid even when a repair call is
        // refused. Both the count and retained bytes are bounded across subjects.
        if lock(&self.state).captures.len() >= 16 {
            return Err(Refusal::new(
                "capture_count_limit",
                "this call already holds 16 captures; earlier captures remain available",
            ));
        }
        let capture = capture::capture(request, self.config.capture)?;
        if self.held_bytes().saturating_add(capture.kept_bytes) > self.config.capture.total_bytes {
            return Err(Refusal::new("total_capture_limit", "new capture would exceed the call's retained-text budget; earlier captures remain available"));
        }
        let pieces = capture
            .files
            .iter()
            .map(|f| {
                if f.review_eligible() {
                    page::file_pieces(f, self.config.pages)
                } else {
                    Vec::new()
                }
            })
            .collect();
        let alive = self.live.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(alive, Ordering::SeqCst);
        let held = Arc::new(Held {
            id: format!("ct_{:016x}", rand_core::OsRng.next_u64()),
            capture,
            pieces,
            drift: Mutex::default(),
            _live: LiveGuard(self.live.clone()),
        });
        lock(&self.state).captures.push(held.clone());
        Ok(held)
    }

    /// Compare HEAD, the index and captured worktree files with the capture,
    /// record what changed, and return everything recorded so far.
    fn check_drift(&self, held: &Held) -> Vec<String> {
        let found = detect_drift(&held.capture);
        let mut drift = lock(&held.drift);
        for (input, description) in found {
            drift.entry(input).or_insert(description);
        }
        drift.values().cloned().collect()
    }
}

impl Attempt {
    /// Continue an immutable presentation, without creating another capture
    /// or advancing review-delivery bookkeeping a second time.
    pub fn continue_result(
        &self,
        args: &serde_json::Value,
    ) -> Option<Result<ReaderOutcome, ReaderOutcome>> {
        let cursor = args.get("cursor")?;
        Some((|| {
            let invalid = || {
                "cursor must be passed alone, exactly as a previous changed_text page in this session returned it"
                    .to_string()
            };
            if args.as_object().is_none_or(|args| args.len() != 1) {
                return Err(invalid().into());
            }
            let (id, offset) = cursor
                .as_str()
                .and_then(|s| s.split_once(':'))
                .ok_or_else(invalid)?;
            let id: usize = id.parse().map_err(|_| invalid())?;
            let offset: usize = offset.parse().map_err(|_| invalid())?;
            let snapshot = lock(&self.result_pages)
                .get(id)
                .cloned()
                .ok_or_else(invalid)?;
            let page = snapshot.render(id, offset)?;
            if snapshot.is_error {
                Err(page)
            } else {
                Ok(page)
            }
        })())
    }

    /// Keep the original record in structuredContent. Oversized presentations get a separate
    /// transport cursor because their inventory and lookups can be large even
    /// when the review page's subject-text budget is small.
    pub fn render_result(&self, reply: &Reply) -> Result<ReaderOutcome, String> {
        self.render_snapshot(
            serde_json::to_value(reply).map_err(|e| e.to_string())?,
            false,
        )
    }

    pub fn render_error(&self, refusal: &Refusal) -> Result<ReaderOutcome, String> {
        self.render_snapshot(
            serde_json::to_value(refusal).map_err(|e| e.to_string())?,
            true,
        )
    }

    fn render_snapshot(
        &self,
        structured: serde_json::Value,
        is_error: bool,
    ) -> Result<ReaderOutcome, String> {
        let text = crate::tool_result_pages::data_text(&structured);
        if crate::tool_result_pages::fits(&text, crate::tool_result_pages::MAX_MODEL_VISIBLE_BYTES)
        {
            return Ok(ReaderOutcome::Record { text, structured });
        }
        let snapshot = ResultSnapshot {
            text: text.into(),
            structured: Arc::new(structured),
            is_error,
        };
        let mut pages = lock(&self.result_pages);
        let id = pages
            .iter()
            .position(|held| held.structured == snapshot.structured && held.is_error == is_error)
            .unwrap_or_else(|| {
                let id = pages.len();
                pages.push(snapshot.clone());
                id
            });
        drop(pages);
        snapshot.render(id, 0)
    }

    /// Decode tool arguments, refusing unknown fields, then serve the call.
    pub fn call_json(&self, args: serde_json::Value) -> Result<Reply, Refusal> {
        let args = serde_json::from_value(args).map_err(|e| {
            let refusal = Refusal::new("arguments", e.to_string());
            if matches!(self.role, Role::Planner) {
                lock(&self.call.state).capture_refusal = Some(refusal.to_string());
            }
            refusal
        })?;
        self.call(args)
    }

    pub fn call(&self, args: Args) -> Result<Reply, Refusal> {
        let id = match (&args.capture_id, &args.page) {
            (Some(id), Some(cursor)) if cursor.capture_id != *id => {
                return Err(Refusal::new(
                    "cursor_capture_mismatch",
                    format!(
                        "page cursor belongs to capture {}, not {id}",
                        cursor.capture_id
                    ),
                ))
            }
            (Some(id), _) => Some(id.clone()),
            (None, Some(cursor)) => Some(cursor.capture_id.clone()),
            (None, None) => None,
        };
        match id {
            Some(id) => self.read(&id, args),
            None => {
                let scope = format!(
                    "capture of {} in {}",
                    args.subject
                        .as_ref()
                        .map(|subject| serde_json::to_string(subject).unwrap())
                        .unwrap_or_else(|| "an unspecified subject".into()),
                    args.repo.as_deref().unwrap_or("an unspecified repository"),
                );
                let result = self.create(args);
                if let Err(refusal) = &result {
                    if matches!(self.role, Role::Planner) {
                        lock(&self.call.state).capture_refusal =
                            Some(format!("{scope} refused: {refusal}"));
                    }
                }
                result
            }
        }
    }

    /// Delivery of this attempt's review-eligible files: `delivered` once
    /// every page of the file was served to this attempt.
    pub fn delivery(&self) -> BTreeMap<String, Delivery> {
        let id = match &self.role {
            Role::Planner => self.call.current_capture_id(),
            Role::Review { capture_id, .. } => Some(capture_id.clone()),
        };
        id.map_or_else(BTreeMap::new, |id| self.delivery_for(&id))
    }

    pub fn delivery_for(&self, capture_id: &str) -> BTreeMap<String, Delivery> {
        let Ok(held) = self.call.held(capture_id) else {
            return BTreeMap::new();
        };
        let deliveries = lock(&self.delivery);
        let empty = Delivered::default();
        let delivered = deliveries.get(capture_id).unwrap_or(&empty);
        held.capture
            .files
            .iter()
            .enumerate()
            .filter(|(_, f)| f.review_eligible() && self.in_filter(&f.path))
            .map(|(i, f)| (f.path.clone(), file_delivery(&held, &delivered, i)))
            .collect()
    }

    fn in_filter(&self, path: &str) -> bool {
        match &self.role {
            Role::Planner => true,
            Role::Review { filter, .. } => filter.contains(path),
        }
    }

    fn create(&self, args: Args) -> Result<Reply, Refusal> {
        if let Role::Review { capture_id, .. } = &self.role {
            let named = [
                ("repo", args.repo.is_some()),
                ("subject", args.subject.is_some()),
            ]
            .into_iter()
            .filter_map(|(name, set)| set.then_some(name))
            .collect::<Vec<_>>();
            let refused = if named.is_empty() {
                String::new()
            } else {
                format!("; refused: {}", named.join(", "))
            };
            return Err(Refusal::new(
                "capture_creation_refused",
                format!(
                    "this review session reads capture {capture_id} only and accepts capture_id calls{refused}"
                ),
            ));
        }
        if args.lookup.is_some() {
            return Err(Refusal::new(
                "lookup_requires_capture_id",
                "lookup reads the held capture; pass capture_id",
            ));
        }
        let repo = args
            .repo
            .ok_or_else(|| Refusal::new("repo_required", "a capture needs repo"))?;
        let subject = args
            .subject
            .ok_or_else(|| Refusal::new("subject_required", "a capture needs subject"))?;
        let request = Request {
            repo,
            subject,
            paths: args.paths.unwrap_or_default(),
            expect: args.expect,
            include_strings: args.include_strings.unwrap_or(false),
        };
        let held = self.call.replace(&request)?;
        let config = &self.call.config;
        let mode = held
            .capture
            .review_mode(&config.planner_toplevel, config.hunk_budget_tokens);
        let mut deliveries = lock(&self.delivery);
        let delivered = deliveries.entry(held.id.clone()).or_default();
        let mut notes = held.capture.notes.clone();
        let review_ids = self.call.review_capture_ids();
        if review_ids.first().is_some_and(|id| id != &held.id) {
            notes.push(format!("new capture {}; earlier captures remain available. The original review scope is {} and is not replaced; core reviews additional subjects separately", held.id, review_ids.join(", ")));
        }
        // A handoff result is inventory-only: the review sessions page it.
        let page = if mode == ReviewMode::Direct && held.pieces.iter().any(|p| !p.is_empty()) {
            Some(self.page(&held, None, delivered)?)
        } else {
            None
        };
        if mode == ReviewMode::Handoff {
            notes.push(
                "review_mode handoff: inventory only; core reviews this capture in separate sessions"
                    .into(),
            );
        }
        Ok(Reply {
            capture_id: held.id.clone(),
            inventory: Some(self.inventory(&held, Some(mode), delivered)),
            page,
            lookup: None,
            subject_drift: Vec::new(),
            notes,
        })
    }

    fn read(&self, id: &str, args: Args) -> Result<Reply, Refusal> {
        let excluded = [
            ("repo", args.repo.is_some()),
            ("subject", args.subject.is_some()),
            ("paths", args.paths.is_some()),
            ("expect", args.expect.is_some()),
            ("include_strings", args.include_strings.is_some()),
        ]
        .into_iter()
        .filter_map(|(name, set)| set.then_some(name))
        .collect::<Vec<_>>();
        if !excluded.is_empty() {
            return Err(Refusal::new(
                "capture_id_excludes",
                format!("capture_id excludes {}", excluded.join(", ")),
            ));
        }
        if let Role::Review { capture_id, .. } = &self.role {
            if capture_id != id {
                self.call.held(id)?;
                return Err(Refusal::new(
                    "capture_id_not_bound",
                    format!("this review session reads capture {capture_id}, not {id}"),
                ));
            }
        }
        let held = self.call.held(id)?;
        let drift = self.call.check_drift(&held);
        let mut notes = held.capture.notes.clone();
        if !drift.is_empty() {
            notes.push(format!(
                "subject_drift: {}; pages and lookups keep serving the captured bytes",
                drift.join("; ")
            ));
        }
        if let Some(lookup) = args.lookup {
            if args.page.is_some() {
                return Err(Refusal::new(
                    "lookup_excludes_page",
                    "a call takes either page or lookup",
                ));
            }
            return Ok(Reply {
                capture_id: held.id.clone(),
                inventory: None,
                page: None,
                lookup: Some(self.lookup(&held, &lookup)?),
                subject_drift: drift,
                notes,
            });
        }
        let mut deliveries = lock(&self.delivery);
        let delivered = deliveries.entry(id.into()).or_default();
        let page = self.page(&held, args.page.as_ref(), delivered)?;
        Ok(Reply {
            capture_id: held.id.clone(),
            inventory: Some(self.inventory(&held, None, delivered)),
            page: Some(page),
            lookup: None,
            subject_drift: drift,
            notes,
        })
    }

    fn page(
        &self,
        held: &Held,
        cursor: Option<&Cursor>,
        delivered: &mut Delivered,
    ) -> Result<PageReply, Refusal> {
        let files = held
            .capture
            .files
            .iter()
            .enumerate()
            .filter(|(_, f)| f.review_eligible() && self.in_filter(&f.path))
            .map(|(i, _)| i)
            .collect::<Vec<_>>();
        let pieces = files
            .iter()
            .map(|i| held.pieces[*i].as_slice())
            .collect::<Vec<_>>();
        let start = match cursor {
            None => (0, 0),
            Some(cursor) => {
                let file = files
                    .iter()
                    .position(|i| held.capture.files[*i].path == cursor.file)
                    .ok_or_else(|| {
                        Refusal::new(
                            "cursor_file",
                            format!(
                                "{} is not a review-eligible file of this session",
                                cursor.file
                            ),
                        )
                    })?;
                let piece = pieces[file]
                    .iter()
                    .position(|p| (p.hunk, p.start) >= (cursor.hunk, cursor.line))
                    .unwrap_or(pieces[file].len());
                (file, piece)
            }
        };
        let assembled = page::assemble(&pieces, start, self.call.config.pages);
        let mut items = Vec::new();
        for (file, piece) in assembled.items {
            let captured = &held.capture.files[files[file]];
            let piece_ref = &pieces[file][piece];
            delivered
                .served
                .entry(captured.path.clone())
                .or_default()
                .insert(piece);
            items.push(PageItem {
                path: captured.path.clone(),
                hunk: piece_ref.hunk,
                start: piece_ref.start,
                end: piece_ref.end,
                targets: page::targets(captured, &captured.hunks[piece_ref.hunk], piece_ref),
            });
        }
        let next = assembled.next.map(|(file, piece)| {
            let (hunk, line) = pieces[file]
                .get(piece)
                .map_or((0, 0), |p| (p.hunk, p.start));
            Cursor {
                capture_id: held.id.clone(),
                file: held.capture.files[files[file]].path.clone(),
                hunk,
                line,
            }
        });
        Ok(PageReply { items, next })
    }

    fn inventory(&self, held: &Held, mode: Option<ReviewMode>, delivered: &Delivered) -> Inventory {
        let c = &held.capture;
        Inventory {
            repository: c.repository.clone(),
            subject: c.subject.clone(),
            pins: InventoryPins::from(&c.pins),
            review_mode: mode,
            files: c
                .files
                .iter()
                .enumerate()
                .filter(|(_, f)| self.in_filter(&f.path))
                .map(|(i, f)| FileEntry {
                    path: f.path.clone(),
                    old_path: f.old_path.clone(),
                    status: f.status,
                    binary: f.binary,
                    additions: f.additions,
                    deletions: f.deletions,
                    kept_hunks: f.kept_hunks,
                    comment_lines: f.comment_lines,
                    est_tokens: f.est_tokens,
                    capture: f.capture,
                    disposition: f.disposition,
                    delivery: file_delivery(held, delivered, i),
                })
                .collect(),
            unmatched_paths: c.unmatched_paths.clone(),
            unstaged_files: c.unstaged_files,
            untracked_files: c.untracked_files,
            staged_files: c.staged_files,
            staged_differs: c.staged_differs.clone(),
        }
    }

    /// Lookups read the whole capture, whatever this session's filter, and
    /// leave delivery unchanged.
    fn lookup(&self, held: &Held, lookup: &Lookup) -> Result<LookupReply, Refusal> {
        let c = &held.capture;
        let file = c
            .files
            .iter()
            .find(|f| f.path == lookup.path)
            .or_else(|| {
                c.files
                    .iter()
                    .find(|f| f.old_path.as_deref() == Some(lookup.path.as_str()))
            })
            .ok_or_else(|| {
                Refusal::new(
                    "not_in_capture",
                    format!(
                        "{} is not in capture {}; {}",
                        lookup.path,
                        held.id,
                        uncaptured_hint(c)
                    ),
                )
            })?;
        if file.bytes.is_none() && file.context.is_empty() {
            return Ok(LookupReply {
                path: file.path.clone(),
                capture: file.capture,
                start: 0,
                end: 0,
                total_lines: 0,
                text: None,
                next_start: None,
                note: Some(if file.status == Status::D {
                    "deleted in the subject; there are no subject bytes".into()
                } else {
                    "bytes not kept: the capture holds only this file's object id and size".into()
                }),
            });
        }
        let lines = file.lines();
        let total = lines.len();
        let start = lookup.start.unwrap_or(1).max(1);
        let end = lookup.end.unwrap_or(total).min(total);
        if start > end {
            return Ok(LookupReply {
                path: file.path.clone(),
                capture: file.capture,
                start,
                end,
                total_lines: total,
                text: Some(String::new()),
                next_start: None,
                note: Some(format!(
                    "no lines in {start}..{end}; the file has {total} lines"
                )),
            });
        }
        let cap = self.call.config.pages.per_call_bytes;
        let mut text = String::new();
        let mut size = 0u64;
        let mut last = start - 1;
        for number in start..=end {
            if file.line(number).is_none() {
                if last >= start {
                    break;
                }
                return Ok(LookupReply {
                    path: file.path.clone(), capture: file.capture, start, end: start,
                    total_lines: total, text: None, next_start: file.context.range(start..).next().map(|(n, _)| *n),
                    note: Some("only changed hunks and their context were retained; the requested line is outside that immutable payload".into()),
                });
            }
            let line = lines[number - 1];
            if line.len() > super::MAX_CAPTURE_LINE_BYTES {
                if number == start {
                    return Ok(LookupReply {
                        path: file.path.clone(),
                        capture: file.capture,
                        start,
                        end: start,
                        total_lines: total,
                        text: None,
                        next_start: (start < end).then_some(start + 1),
                        note: Some(format!(
                            "line {start} exceeds the {}-byte single-line lookup limit",
                            super::MAX_CAPTURE_LINE_BYTES
                        )),
                    });
                }
                break;
            }
            if number > start && size + line.len() as u64 > cap {
                break;
            }
            size += line.len() as u64;
            text.push_str(&format!(
                "{number:>6} {}\n",
                String::from_utf8_lossy(line).trim_end_matches(['\n', '\r'])
            ));
            last = number;
        }
        Ok(LookupReply {
            path: file.path.clone(),
            capture: file.capture,
            start,
            end: last,
            total_lines: total,
            text: Some(text),
            next_start: (last < end).then_some(last + 1),
            note: (!file.context.is_empty())
                .then(|| "only changed hunks and their context were retained".into()),
        })
    }
}

fn file_delivery(held: &Held, delivered: &Delivered, index: usize) -> Delivery {
    let pieces = held.pieces[index].len();
    let served = delivered
        .served
        .get(&held.capture.files[index].path)
        .map_or(0, BTreeSet::len);
    if pieces > 0 && served == pieces {
        Delivery::Delivered
    } else {
        Delivery::Pending
    }
}

/// Where a reviewer reads a file that the capture does not list.
fn uncaptured_hint(c: &Capture) -> String {
    match &c.subject {
        Subject::Commit { .. } | Subject::Range { .. } | Subject::Files { revision: Some(_) } => {
            format!(
                "read it with git_history at the pinned tip {}",
                c.pins.tip.as_ref().map_or("", |t| t.id.as_str())
            )
        }
        Subject::Staged | Subject::Uncommitted => format!(
            "a tracked file outside the capture is identical at HEAD: read it with git_history at {}; \
             other worktree text is read through git_history WORKTREE and labelled `worktree, uncaptured`",
            c.repository.head.id.as_deref().unwrap_or("HEAD")
        ),
        Subject::Files { revision: None } => {
            "read it through git_history WORKTREE and label it `worktree, uncaptured`".into()
        }
    }
}

/// Inputs that changed since the capture, keyed by input. Pages keep serving
/// captured bytes either way; this only reports.
fn detect_drift(c: &Capture) -> Vec<(String, String)> {
    let git = Git(&c.repository.toplevel);
    let mut found = Vec::new();
    match git.output(&["rev-parse", "--verify", "--quiet", "HEAD"]) {
        Ok(out) => {
            let now = out
                .status
                .success()
                .then(|| String::from_utf8_lossy(&out.stdout).trim().to_owned());
            if now != c.repository.head.id {
                found.push((
                    "HEAD".into(),
                    format!(
                        "HEAD moved from {} to {}",
                        c.repository.head.id.as_deref().unwrap_or("unborn"),
                        now.as_deref().unwrap_or("unborn")
                    ),
                ));
            }
        }
        Err(e) => found.push(("HEAD".into(), format!("HEAD could not be read: {e}"))),
    }
    if matches!(c.subject, Subject::Staged | Subject::Uncommitted) {
        match index_ids(&git) {
            Ok(now) => {
                let changed = now
                    .keys()
                    .chain(c.pins.index.keys())
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .filter(|p| now.get(*p) != c.pins.index.get(*p))
                    .cloned()
                    .collect::<Vec<_>>();
                if !changed.is_empty() {
                    found.push((
                        "index".into(),
                        format!("index changed at {}", changed.join(", ")),
                    ));
                }
            }
            Err(e) => found.push(("index".into(), format!("index could not be read: {e}"))),
        }
    }
    if matches!(
        c.subject,
        Subject::Uncommitted | Subject::Files { revision: None }
    ) {
        for file in &c.files {
            let changed = match &file.tip {
                None => c
                    .repository
                    .toplevel
                    .join(&file.path)
                    .symlink_metadata()
                    .is_ok(),
                Some(tip) => worktree_changed(&git, &file.path, tip),
            };
            if changed {
                found.push((
                    format!("worktree:{}", file.path),
                    format!("worktree file {} changed", file.path),
                ));
            }
        }
    }
    found
}

/// Stage-zero entries keep their path as the key; conflict stages get their
/// own keys, so a new conflict reads as drift.
fn index_ids(git: &Git<'_>) -> Result<BTreeMap<String, String>, Refusal> {
    let raw = git.bytes(&["ls-files", "-s", "-z"])?;
    let mut ids = BTreeMap::new();
    for record in raw.split(|b| *b == 0).filter(|r| !r.is_empty()) {
        let tab = record
            .iter()
            .position(|b| *b == b'\t')
            .ok_or_else(|| Refusal::new("git_parse", "ls-files row lacks path"))?;
        let fields = String::from_utf8_lossy(&record[..tab]).into_owned();
        let fields = fields.split_whitespace().collect::<Vec<_>>();
        let path = super::git::path_text(&record[tab + 1..])?;
        let key = match fields.get(2) {
            Some(&"0") => path,
            Some(stage) => format!("{path} (stage {stage})"),
            None => return Err(Refusal::new("git_parse", "invalid index row")),
        };
        ids.insert(key, fields.get(1).copied().unwrap_or_default().to_owned());
    }
    Ok(ids)
}

fn worktree_changed(git: &Git<'_>, path: &str, tip: &FileIdentity) -> bool {
    if let Some(hash) = tip.id.strip_prefix("blake3:") {
        if tip.mode.starts_with("100") {
            return std::fs::read(git.0.join(path))
                .map_or(true, |bytes| blake3::hash(&bytes).to_string() != hash);
        }
    }
    match git.worktree_identity(path) {
        Ok(Some(now)) => now.id != tip.id || now.mode != tip.mode,
        _ => true,
    }
}
