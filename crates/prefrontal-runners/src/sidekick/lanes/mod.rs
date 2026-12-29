//! Explicit, independent sidekick tasks. The call engine owns admission,
//! task ordering; lane runners own their answers.

mod admission;
pub mod citations;
mod execute;
pub mod explore;
mod gate;
mod groups;
pub mod map;
pub mod reads;
mod refusals;
mod render;
mod reply_cut;
mod reply_declined;
mod retry;
pub mod review;
mod run;
mod task;
pub mod web_search;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use serde::Serialize;

use crate::changed_text::{CaptureLimits, Disposition};
pub use crate::changed_text::{Flag, ReviewReply};
pub use admission::{
    registered_checkout_matches, same_directory, sibling_root_note, Admission, AdmissionRefusal,
    CheckoutResolver, RosterEntry,
};
pub use execute::{execute_task, execute_task_with_revision, run_session};
pub use groups::cut_groups;
pub use reads::SourceRead;
pub use refusals::{group_refusals, refusal_task_prefix};
pub use render::{render_review, RenderInput};
pub use retry::account_refusal;
pub use retry::transient_failure;
use run::default_map_inline_tokens;
pub use run::{run_lanes, task_section_heading};
pub use task::{validate_tasks, Lane, Task};

pub use map::MIN_MAP_INLINE_TOKENS;

pub const READ_TOOLS: [&str; 6] = ["read", "grep", "glob", "search", "outline", "zoom"];
/// Admission limit on the number of files a single review may cover.
pub const MAX_REVIEW_FILES: usize = 100;
pub const SLOT_ATTEMPTS: usize = 3;
pub const MAX_TASKS: usize = 6;
/// The task shapes, quoted in refusals so a caller whose tool list predates them
/// can still write a valid call.
pub const TASK_FORMS: &str = "Each task is one of: {\"explore\": \"<question>\"}, {\"map\": \"<what to change>\"}, or {\"review\": \"uncommitted\"} (also \"staged\", a commit, or a range A..B; add \"files\": [\"<path>\"] to narrow it).";
/// Sessions started before the lane cutover still advertise `{request}`. Core
/// accepts `tasks` whatever schema the session shows, so the refusal spells out
/// the exact form and the caller's next call succeeds without a relaunch.
pub const REQUEST_FORM_REMOVED: &str = "request_form_removed: sidekick no longer takes `request`. Your tool list shows the older form, but sidekick accepts the new one now. Call it again with `tasks`, a list of one to six tasks. Each task is one of: {\"explore\": \"<question>\"}, {\"map\": \"<what to change>\"}, or {\"review\": \"uncommitted\"} (also \"staged\", a commit, or a range A..B; add \"files\": [\"<path>\"] to narrow it). Example: {\"tasks\": [{\"review\": \"uncommitted\"}]}";

/// A filesystem root or home directory would grant reads over everything.
pub fn caller_directory_refusal(caller_directory: &Path, home: Option<&Path>) -> Option<String> {
    let resolved = caller_directory
        .canonicalize()
        .unwrap_or_else(|_| caller_directory.to_path_buf());
    let too_wide = resolved.parent().is_none()
        || home.is_some_and(|home| admission::same_directory(&resolved, home));
    too_wide.then(|| format!(
        "caller_directory_too_wide: Sidekick can't run from {}: that is the whole filesystem or your home folder. Call it from a project folder.",
        caller_directory.display()
    ))
}

pub fn today() -> String {
    chrono::Local::now().format("%Y-%m-%d").to_string()
}

pub fn task_first_message(text: &str, root: &Path) -> String {
    format!("{text}\n\nWorking root: {}", root.display())
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct StageError {
    pub code: String,
    pub message: String,
    /// Runner detail is logged live but not saved with the turn's reply.
    #[serde(skip)]
    pub detail: Option<serde_json::Value>,
    /// Set when the provider failure is one Broca classes as transient (a
    /// rate limit, an overload, a server error or a cut stream), so the same
    /// route may answer when asked again after a pause.
    pub transient: Option<Transient>,
}

/// Separates core's own words from the quoted reply in [`StageError::incomplete_reply`].
const BEFORE_THE_CUT: &str = "\n\nWhat arrived before the cut";

impl StageError {
    pub fn is_incomplete_reply(&self) -> bool {
        matches!(
            self.code.as_str(),
            "output_limit"
                | "provider_stream_cut"
                | "unterminated_submit"
                | reply_cut::OPEN_CODE_CUT
        )
    }

    pub fn incomplete_reply(code: &str, reason: &str, text: Option<&str>) -> Self {
        let mut message = reason.to_owned();
        if let Some(text) = text.map(str::trim).filter(|text| !text.is_empty()) {
            let excerpt = text.chars().take(240).collect::<String>();
            message.push_str(&format!(
                "{BEFORE_THE_CUT} (first 240 characters):\n{excerpt}"
            ));
        }
        Self {
            detail: None,
            code: code.into(),
            message,
            transient: None,
        }
    }

    /// The message for a log line. The messages of a cut reply, a declined task and an
    /// unsettled run quote what the model or the runner answered; for these the line gets
    /// only what core itself says.
    pub fn log_message(&self) -> std::borrow::Cow<'_, str> {
        if self.is_incomplete_reply() {
            let reason = self.message.split(BEFORE_THE_CUT).next();
            return reason.unwrap_or_default().into();
        }
        match self.code.as_str() {
            reply_declined::ANSWER_DECLINED
            | "ended_run_unsettled"
            | "status_unrecognized"
            | "outcome_unknown" => format!("({} bytes, not logged)", self.message.len()).into(),
            _ => self.message.as_str().into(),
        }
    }

    fn catalog_role_refusal(&self) -> Option<crate::persona::wire::WireError> {
        use crate::catalog_consumer::{CATALOG_ROLES_UNAVAILABLE, CATALOG_ROLE_INVALID};
        use crate::persona::role::contract::sections::ROLE_TEMPLATE_INVALID;
        use crate::persona::role::launch::CAPABILITY_UNAVAILABLE;
        let code = match self.code.as_str() {
            CATALOG_ROLES_UNAVAILABLE => CATALOG_ROLES_UNAVAILABLE,
            CATALOG_ROLE_INVALID => CATALOG_ROLE_INVALID,
            CAPABILITY_UNAVAILABLE => CAPABILITY_UNAVAILABLE,
            ROLE_TEMPLATE_INVALID => ROLE_TEMPLATE_INVALID,
            _ => return None,
        };
        // Runner errors can use the same code. Only role admission supplies
        // the refusal's structured retryability and launch details here.
        let mut details = self.detail.clone()?;
        let retryable = details.as_object_mut()?.remove("retryable")?.as_bool()?;
        Some(crate::persona::wire::WireError {
            code,
            message: self.message.clone(),
            retryable,
            details,
        })
    }
}

/// What a transient provider failure says about asking the same route again.
#[derive(Debug, Clone, PartialEq, Eq, Default, serde::Serialize, serde::Deserialize)]
pub struct Transient {
    /// The pause the provider asked for, when it named one.
    pub retry_after: Option<Duration>,
    /// A terminal capacity refusal requires a fresh admission after this reset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity_reset_at_ms: Option<i64>,
    /// The runner refused to admit the send, so the model did not run.
    #[serde(default)]
    pub admission_refused: bool,
    /// False when the failure is a quota wall: the account will not refill
    /// within a short pause, so only another route can answer.
    pub same_route: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ResearchModel {
    pub provider: String,
    pub model: String,
    pub variant: Option<String>,
}

impl ResearchModel {
    pub fn route_key(&self) -> String {
        match self.variant.as_deref() {
            Some(variant) => format!("{}/{}/{variant}", self.provider, self.model),
            None => format!("{}/{}", self.provider, self.model),
        }
    }

    pub fn exclusion_keys(&self) -> Vec<String> {
        let bare = format!("{}/{}", self.provider, self.model);
        let own = self.route_key();
        if own == bare {
            vec![own]
        } else {
            vec![own, bare]
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RouteChoice {
    #[serde(default, skip_serializing_if = "SpendMode::is_automatic")]
    pub spend: SpendMode,
    pub service_tier: Option<String>,
    pub model: ResearchModel,
    pub family: Option<String>,
    pub decision_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decision_expires_at_ms: Option<u64>,
    /// Runner target and optional account named by selection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner: Option<crate::routing_wire::RunnerModel>,
    /// Routing may name anthropic-platform/model while the runner sends
    /// anthropic/model. Preserve the original names for account selection.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_route: Option<cortexkit_role_llm_runner::send::AccountRoute>,
}

/// Ends a lookup at a spending limit: no other model may take over.
pub const SPEND_LIMIT_NO_MODEL: &str = "spend_limit_no_model";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpendMode {
    #[default]
    Automatic,
    Pinned,
    Restricted,
    Wait,
    WaitRestricted,
}

impl SpendMode {
    fn is_automatic(&self) -> bool {
        *self == Self::Automatic
    }
}

impl RouteChoice {
    pub fn exclusion_keys(&self) -> Vec<String> {
        let Some(route) = &self.account_route else {
            return self.model.exclusion_keys();
        };
        ResearchModel {
            provider: route.provider.clone(),
            model: route.model.clone(),
            variant: self.model.variant.clone(),
        }
        .exclusion_keys()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteSettlement {
    Answered,
    ModelFailed(StageError),
    NotReached(StageError),
}

#[derive(Debug, Clone, Copy)]
pub struct LeadLimits {
    pub capture: CaptureLimits,
    pub hunk_budget_tokens: u64,
    pub max_groups: usize,
    pub map_inline_tokens: Option<u64>,
}

#[derive(Debug, Clone)]
pub struct LaneRequest {
    pub tasks: Vec<Task>,
    pub caller_directory: PathBuf,
    pub today: String,
}

/// A task session or one of a review task's groups. Positions are one-based
/// and remain stable across failover sessions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slot {
    pub task: usize,
    pub lane: Lane,
    pub group: Option<usize>,
}

impl Slot {
    pub fn label(self) -> String {
        match self.group {
            Some(group) => format!("task {} group {group}", self.task),
            None => format!("task {} {}", self.task, self.lane.as_str()),
        }
    }
}

#[derive(Clone)]
pub struct SessionSpec {
    pub slot: Slot,
    pub attempt: usize,
    pub route: RouteChoice,
    pub route_exclusions: Vec<String>,
    pub binding: PathBuf,
}

#[async_trait]
pub trait LaneSession: Send {
    async fn send(&mut self, message: String) -> Result<String, StageError>;

    fn take_spend_retry_route(&mut self) -> Option<RouteChoice> {
        None
    }

    /// A replacement reserved before stopping a run in provider backoff.
    fn take_provider_retry_route(&mut self) -> Option<RouteChoice> {
        None
    }

    /// Only sessions with an unused backstop may stop a run for silence.
    fn allow_silent_reroute(&mut self, _allowed: bool) {}

    fn take_silent_run_route(&mut self) -> Option<RouteChoice> {
        None
    }

    /// The runner refused this session's last send before starting a run, and
    /// the lane sends the same message again on this session at `retry_at_ms`
    /// (Unix milliseconds). `reason` is routing's reason for the refusal when it
    /// named one (`concurrency_full` for a full run cap), otherwise the
    /// refusal's code. Sessions that report progress record the wait there.
    fn note_admission_wait(&mut self, _retry_at_ms: i64, _reason: &str) {}

    fn uses_submit_tool(&self) -> bool {
        false
    }

    async fn citation_reads(&mut self) -> Option<Vec<reads::SourceRead>> {
        None
    }

    fn progress(&self) -> SessionProgress {
        SessionProgress::default()
    }
}

/// Facts from the transcript and run status already read while waiting for a reply.
#[derive(Debug, Clone, Default)]
pub struct SessionProgress {
    /// Absent when the observed transcript page does not cover the whole session.
    pub tool_calls: Option<usize>,
    pub last_text: Option<String>,
    pub ending: Option<&'static str>,
}

#[derive(Debug, Clone)]
pub struct TaskContext {
    pub position: usize,
    pub task: Task,
    pub binding: PathBuf,
    pub limits: LeadLimits,
}

#[async_trait]
pub trait LaneBackend: Send + Sync {
    fn checkout_resolver(&self) -> Arc<Mutex<CheckoutResolver>> {
        Arc::default()
    }
    async fn ready(&self) -> Result<(), String> {
        Ok(())
    }
    /// The sidekick request this backend serves, for cut logs. Test backends
    /// run without a call and report none.
    fn request_id(&self) -> &str {
        ""
    }
    async fn select_route(
        &self,
        slot: Slot,
        exclude_route_keys: Vec<String>,
    ) -> Result<RouteChoice, String>;
    fn settle_route(&self, _choice: &RouteChoice, _settlement: RouteSettlement) {}
    async fn open_session(&self, spec: SessionSpec) -> Result<Box<dyn LaneSession>, StageError>;
    async fn reads(&self, task: usize) -> Vec<SourceRead>;
    async fn run_task(&self, context: TaskContext) -> TaskResult;
    /// Additional review parts already charged by saved answers on recovery.
    fn completed_review_extra_parts(&self, _tasks: &[Task]) -> usize {
        0
    }
    /// Revoke all access for an unfinished task, including program scopes.
    fn stop_task(&self, _position: usize) {}
}

/// Why a slot could not complete after it ran out of routes.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct RouteExhaustion {
    pub retry_at_ms: Option<u64>,
    pub last_attempt_failure: Option<String>,
    pub routing_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InvalidReviewReply {
    pub model: String,
    pub opening: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Incomplete {
    CaptureLimit,
    Deadline,
    RoutesExhausted(RouteExhaustion),
    CheckFailed {
        routes_tried: usize,
        last_reply: Option<InvalidReviewReply>,
    },
    ReviewTooLarge,
    NotReached,
    Unreadable,
}

impl Incomplete {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::CaptureLimit => "capture_limit",
            Self::Deadline => "deadline",
            Self::RoutesExhausted(_) => "routes_exhausted",
            Self::CheckFailed { .. } => "check_failed",
            Self::ReviewTooLarge => "review_too_large",
            Self::NotReached => "not_reached",
            Self::Unreadable => "unreadable",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoverageState {
    Reviewed,
    NoChangesInRange,
    NotReviewed(Disposition),
    Incomplete(Incomplete),
}

impl std::fmt::Display for CoverageState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Reviewed => f.write_str("reviewed"),
            Self::NoChangesInRange => f.write_str("no_changes_in_range"),
            Self::NotReviewed(d) => write!(f, "not_reviewed:{}", disposition_name(*d)),
            Self::Incomplete(i) => write!(f, "incomplete:{}", i.as_str()),
        }
    }
}

pub fn disposition_name(d: Disposition) -> String {
    serde_json::to_value(d)
        .ok()
        .and_then(|v| v.as_str().map(str::to_owned))
        .unwrap_or_default()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoverageEntry {
    pub path: String,
    pub state: CoverageState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteUse {
    pub slot: Slot,
    pub route: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteFailure {
    pub slot: Slot,
    pub route: String,
    pub cause: String,
}

#[derive(Debug, Clone, Default)]
pub struct TaskReport {
    /// Call task slots consumed in addition to the review's original slot.
    pub review_extra_parts: usize,
    /// File membership of a split review, independent of prompt-size groups.
    pub capture_parts: Vec<Vec<String>>,
    pub sessions_opened: usize,
    pub catalog_refusal: Option<crate::persona::wire::WireError>,
    /// A cut turn for which no later attempt produced a usable reply.
    pub incomplete_reply: Option<String>,
    /// The first [`REPORT_ENTRY_LIMIT`] route uses; later ones are only counted in
    /// `routes_omitted`.
    pub routes: Vec<RouteUse>,
    /// The first [`REPORT_ENTRY_LIMIT`] failed attempts; later ones are only counted
    /// in `failures_omitted`.
    pub failures: Vec<RouteFailure>,
    pub routes_omitted: usize,
    pub failures_omitted: usize,
    pub capture_id: Option<String>,
    pub groups: Vec<Vec<String>>,
    pub coverage: Vec<CoverageEntry>,
    pub commits: Vec<CommitCoverage>,
    pub flags: Vec<Flag>,
    /// Number of reviewer flags whose path, line, or quote did not match a captured review target.
    pub dropped_flags: usize,
    /// First 20 unmatched reviewer flags per task, retaining their text for manual checking.
    pub unverified_flags: Vec<Flag>,
    pub notes: Vec<String>,
    pub subject_drift: Vec<String>,
    pub citation_failures: Vec<Vec<citations::CitationFailure>>,
    /// For each slot whose routes ran out because routing refused to select
    /// one, the time that refusal named for retrying, in Unix milliseconds.
    /// A slot whose refusal named no time has no entry.
    pub routing_retry_at_ms: Vec<(Slot, u64)>,
    /// End byte of each merged map range as rendered in the lane's full text.
    pub map_range_ends: Vec<usize>,
}

/// How many route uses and failed attempts a task report keeps of each. A slot
/// retrying on a runner that keeps dropping its sessions adds one of each per
/// round, so later rounds are counted rather than kept.
pub const REPORT_ENTRY_LIMIT: usize = 16;

impl TaskReport {
    pub fn note_route(&mut self, route: RouteUse) {
        if self.routes.len() < REPORT_ENTRY_LIMIT {
            self.routes.push(route);
        } else {
            self.routes_omitted += 1;
        }
    }

    pub fn note_failure(&mut self, failure: RouteFailure) {
        if self.failures.len() < REPORT_ENTRY_LIMIT {
            self.failures.push(failure);
        } else {
            self.failures_omitted += 1;
        }
    }

    /// Add another slot's route uses and failures, under the same limits.
    pub fn absorb_routes(&mut self, part: &TaskReport) {
        if self.catalog_refusal.is_none() {
            self.catalog_refusal = part.catalog_refusal.clone();
        }
        if self.incomplete_reply.is_none() {
            self.incomplete_reply = part.incomplete_reply.clone();
        }
        for route in &part.routes {
            self.note_route(route.clone());
        }
        for failure in &part.failures {
            self.note_failure(failure.clone());
        }
        self.routes_omitted += part.routes_omitted;
        self.failures_omitted += part.failures_omitted;
    }
}

#[derive(Debug, Clone)]
pub struct CommitCoverage {
    pub revision: String,
    pub reviewed: bool,
}

#[derive(Debug, Clone)]
pub struct TaskResult {
    pub text: String,
    pub answered: bool,
    pub timed_out: bool,
    pub report: TaskReport,
}

impl TaskResult {
    pub fn answered(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            answered: true,
            timed_out: false,
            report: TaskReport::default(),
        }
    }
    pub fn refused(code: &str, reason: impl std::fmt::Display) -> Self {
        Self {
            text: format!("Refused ({code}): {reason}"),
            answered: false,
            timed_out: false,
            report: TaskReport::default(),
        }
    }
    pub fn refusal_code(&self) -> Option<&str> {
        if self.answered {
            return None;
        }
        let (code, _) = self.text.strip_prefix("Refused (")?.split_once("): ")?;
        Some(code)
    }
    pub fn failed(code: &str, reason: impl std::fmt::Display) -> Self {
        Self {
            text: format!("Failed ({code}): {reason}"),
            answered: false,
            timed_out: false,
            report: TaskReport::default(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct LaneReport {
    /// One entry for every task, including refusals and failures, in task order.
    pub lanes: Vec<TaskResult>,
    /// Complete rendering to save when the delivered map sections were shortened.
    pub full_map_answer: Option<String>,
}

impl LaneReport {
    pub fn incomplete_reply(&self) -> Option<&str> {
        self.lanes
            .iter()
            .find_map(|lane| lane.report.incomplete_reply.as_deref())
    }

    pub fn status(&self) -> &'static str {
        if self.incomplete_reply().is_some() || !self.lanes.iter().any(|lane| lane.answered) {
            "failed"
        } else {
            "answered"
        }
    }
}

#[derive(Debug, Clone)]
pub enum LeadOutcome {
    /// Catalog admission refused the call, or no task answered and a lane
    /// reported a catalog-role refusal before starting its model session.
    Refused {
        error: crate::persona::wire::WireError,
        report: LaneReport,
    },
    Completed {
        text: String,
        report: LaneReport,
    },
    Partial {
        text: String,
        report: LaneReport,
    },
    /// Setup failed before any task started, so no combined text exists.
    Error {
        cause: String,
        report: LaneReport,
    },
}

impl LeadOutcome {
    pub fn report(&self) -> &LaneReport {
        match self {
            Self::Completed { report, .. }
            | Self::Partial { report, .. }
            | Self::Refused { report, .. }
            | Self::Error { report, .. } => report,
        }
    }
    pub fn text(&self) -> &str {
        match self {
            Self::Completed { text, .. } | Self::Partial { text, .. } => text,
            Self::Refused { error, .. } => &error.message,
            Self::Error { cause, .. } => cause,
        }
    }
}

#[cfg(test)]
mod log_message_tests {
    use super::*;

    #[test]
    fn a_quoted_reply_stays_out_of_the_log_message() {
        let cut = StageError::incomplete_reply(
            "output_limit",
            "The reply hit the limit.",
            Some("marker words"),
        );
        assert!(cut.message.contains("marker words"));
        assert_eq!(cut.log_message(), "The reply hit the limit.");

        let declined = reply_declined::check(Lane::Explore, "I can't help with marker words.")
            .expect_err("a refusal");
        assert!(declined.message.contains("marker words"));
        assert!(!declined.log_message().contains("marker"));

        let refused = StageError {
            code: "send_failed".into(),
            message: "session.send: handler error invalid_params".into(),
            detail: None,
            transient: None,
        };
        assert_eq!(refused.log_message(), refused.message);
    }
}

#[cfg(test)]
mod routed_identity_tests {
    use super::*;

    #[test]
    fn lane_journals_preserve_native_auth_and_routing_names_without_rekeying_legacy_rows() {
        let legacy = serde_json::json!({"service_tier":null,"model":{"provider":"anthropic","model":"model","variant":"high"},"family":null,"decision_id":"decision"});
        let old: RouteChoice = serde_json::from_value(legacy.clone()).unwrap();
        assert!(old.runner.is_none());
        assert!(old.account_route.is_none());
        assert_eq!(serde_json::to_value(&old).unwrap(), legacy);
        let mut selected = old;
        selected.runner = Some(
            crate::routing_wire::RunnerModel::pinned(
                "apikey:anthropic:work",
                "model",
                Some("high"),
            )
            .unwrap(),
        );
        selected.account_route = Some(cortexkit_role_llm_runner::send::AccountRoute::new(
            "anthropic-platform",
            "model",
        ));
        let restored: RouteChoice =
            serde_json::from_str(&serde_json::to_string(&selected).unwrap()).unwrap();
        assert_eq!(restored, selected);
        assert_eq!(
            restored
                .runner
                .as_ref()
                .unwrap()
                .auth
                .as_ref()
                .unwrap()
                .account
                .as_deref(),
            Some("work")
        );
        assert_eq!(
            restored.exclusion_keys(),
            vec!["anthropic-platform/model/high", "anthropic-platform/model"]
        );
        assert!(!restored.exclusion_keys().contains(&"anthropic/model".into()),"a failed paid-key route must not exclude the separate subscription route on the same vendor model");
    }
}
