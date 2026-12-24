use crate::system_reminder::system_reminder;
use crate::task_lifecycle::work_delivery_items::HostStatusProbe;
use crate::task_lifecycle::work_recovery_items::session_error_auto_resume_state;
use crate::work_run_state::parse_llm_runner_run_state;
pub use crate::worker_run_limits::SILENT_HANG_MIN_DURATION_MS;
use crate::worktree::task_checkout::parse_worktree;
use crate::worktree::task_checkout::worktree_commits_ahead;
use crate::worktree::task_checkout::worktree_git_output;
use prefrontal_core::manager::canonical::message_recency_cmp;
use prefrontal_core::manager::canonical::CanonicalMessage;
use prefrontal_core::manager::canonical::CanonicalPart;
use prefrontal_core::manager::canonical::MessageOrder;
use prefrontal_core::manager::canonical::TranscriptOrder;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use serde_json::Value;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// The unconditional declaration sweep is an event-independent floor, not the fast completion
/// path. A three-minute cadence bounds recovery latency without turning transcript reads into
/// continuous background traffic.
pub const UNCONDITIONAL_COMPLETION_SWEEP_INTERVAL_MS: i64 = 3 * 60_000;

/// Ignore recently-mutated rows: their normal event and recovery arms still own the fast path.
pub const UNCONDITIONAL_COMPLETION_SWEEP_STALE_MS: i64 = 3 * 60_000;

/// Caps one sweep, so a large backlog of old tasks whose completion events were lost
/// can't monopolize transcript reads.
pub const UNCONDITIONAL_COMPLETION_SWEEP_LIMIT: usize = 10;

/// How many per-task probes (host session status reads, transcript reads, Broca status reads)
/// one liveness sweep keeps in flight at once. Each probe waits on a host or runner round trip, so
/// running them one after another lets a single slow session hold up every task behind it; the
/// bound keeps a large running set from opening an unbounded fleet of reads against one provider.
pub const LIVENESS_PROBE_CONCURRENCY: usize = 8;

/// Test-only gates on scripted transcript reads: a read for a listed session waits at its barrier
/// before returning, so a test can prove a sweep has several reads in flight at once.
#[cfg(any(test, feature = "test-support"))]
pub static LIVENESS_TRANSCRIPT_TEST_GATES: std::sync::Mutex<
    Vec<(
        String,
        Arc<tokio::sync::Barrier>,
        Option<Arc<tokio::sync::Notify>>,
    )>,
> = std::sync::Mutex::new(Vec::new());

/// Run `probe` for every item, with at most [`LIVENESS_PROBE_CONCURRENCY`] in flight, and return
/// the results in the items' own order. Sweeps probe first and then handle each task one at a
/// time in list order, so every write a task's handling makes lands in the same order as when the
/// probes ran inline.
///
/// Every probe future is built before the returned future is first polled, so neither `probe` nor
/// a closure over borrowed items is held inside it (a sweep future must stay `Send` for spawning).
pub fn probe_liveness_concurrently<'a, T, R, Fut>(
    items: &'a [T],
    probe: impl Fn(&'a T) -> Fut,
) -> impl std::future::Future<Output = Vec<R>> + 'a
where
    Fut: std::future::Future<Output = R> + 'a,
    R: 'a,
{
    use futures_util::StreamExt as _;
    let probes = items
        .iter()
        .enumerate()
        .map(|(index, item)| {
            let probe = probe(item);
            async move { (index, probe.await) }
        })
        .collect::<Vec<_>>();
    async move {
        let mut results = futures_util::stream::iter(probes)
            .buffer_unordered(LIVENESS_PROBE_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        results.sort_unstable_by_key(|(index, _)| *index);
        results.into_iter().map(|(_, result)| result).collect()
    }
}

/// Ten minutes is long enough to leave deep-thinker turns alone (the status gate below also
/// requires IDLE), while bounding a delivered resume or committed worker that never generates.
pub const WORKER_POST_PROMPT_QUIET_MS: i64 = 10 * 60_000;

/// A finalize nudge gets a longer one-shot generation window than an ordinary stale-error probe.
/// After this deadline, an idle or gone worker is failed rather than left permanently running.
pub const COMMITTED_IDLE_FINALIZE_ESCALATION_MS: i64 = 15 * 60_000;

/// A recorded failure detail becomes actionable only after both the activity overlay and the
/// durable row clock have been quiet for this long.
pub const FAILURE_DETAIL_STALE_MS: i64 = 10 * 60_000;

/// Degenerate-output sampling is reserved for sessions that are still generating: a loop streams
/// continuously, so its activity clock stays fresh. Five minutes tolerates hosts that coalesce
/// streaming activity events while leaving quiet sessions to the stall arms.
pub const DEGENERATE_OUTPUT_ACTIVE_WINDOW_MS: i64 = 5 * 60_000;

/// Each generating session's transcript is sampled for a loop at most once a minute. The recorded
/// loop filled the sample window within about a minute of starting and then ran for four more, so
/// a minute bounds the waste without turning the drain cadence into continuous transcript reads.
pub const DEGENERATE_OUTPUT_SAMPLE_INTERVAL_MS: i64 = 60_000;

pub struct UnconditionalCompletionSweepGuard {
    pub in_flight: Arc<AtomicBool>,
}

impl Drop for UnconditionalCompletionSweepGuard {
    fn drop(&mut self) {
        self.in_flight.store(false, Ordering::Release);
    }
}

pub fn completed_undeclared_decision_probe_with<F>(
    worktree: &crate::worktree::TaskWorktree,
    run_started_at: i64,
    mut git_output: F,
) -> Option<CompletedUndeclaredDecisionProbe>
where
    F: FnMut(&crate::worktree::TaskWorktree, &[&str]) -> Option<String>,
{
    // Check the path before the first git command. Deleted worktrees are common recovery input,
    // not git failures worth repeatedly spawning a child process for.
    if !Path::new(&worktree.path).is_dir() {
        return None;
    }
    let tip_commit_at_ms = git_output(worktree, &["show", "-s", "--format=%ct", "HEAD"])?
        .parse::<i64>()
        .ok()?
        .checked_mul(1_000)?;
    if tip_commit_at_ms <= run_started_at {
        return None;
    }
    let clean = git_output(
        worktree,
        &["status", "--porcelain", "--untracked-files=all"],
    )?
    .is_empty();
    Some(CompletedUndeclaredDecisionProbe {
        tip_commit_at_ms,
        clean,
    })
}

pub fn completed_undeclared_worktree_observation(
    worktree: &crate::worktree::TaskWorktree,
) -> Option<CompletedUndeclaredWorktreeObservation> {
    completed_undeclared_worktree_observation_with(worktree, worktree_git_output)
}

pub fn completed_undeclared_worktree_observation_with<F>(
    worktree: &crate::worktree::TaskWorktree,
    mut git_output: F,
) -> Option<CompletedUndeclaredWorktreeObservation>
where
    F: FnMut(&crate::worktree::TaskWorktree, &[&str]) -> Option<String>,
{
    // Check the path before the first git command. Deleted worktrees are common recovery input,
    // not git failures worth repeatedly spawning a child process for.
    if !Path::new(&worktree.path).is_dir() {
        return None;
    }
    let tip_commit_at_ms = git_output(worktree, &["show", "-s", "--format=%ct", "HEAD"])?
        .parse::<i64>()
        .ok()?
        .checked_mul(1_000)?;
    let tip_sha = git_output(worktree, &["rev-parse", "--verify", "HEAD^{commit}"])?;
    let status = git_output(
        worktree,
        &["status", "--porcelain", "--untracked-files=all"],
    )?;
    let clean = status.is_empty();
    let dirty_path_count = status.lines().count();
    let range = format!("{}..{tip_sha}", worktree.base_sha);
    let commits_in_range = git_output(worktree, &["rev-list", "--count", &range])?
        .parse::<u64>()
        .ok()?;
    let changed_paths = git_output(worktree, &["diff", "--name-only", "-z", &range])?
        .split('\0')
        .filter(|path| !path.is_empty())
        .map(str::to_string)
        .collect();
    Some(CompletedUndeclaredWorktreeObservation {
        tip_commit_at_ms,
        clean,
        tip_sha,
        changed_paths,
        dirty_path_count,
        commits_in_range,
    })
}

pub fn synthesized_commit_evidence_delivery(
    worktree: &crate::worktree::TaskWorktree,
    evidence: &CommittedDeliveryEvidence,
) -> String {
    let delivery = json!({
        "status": "completed",
        "delivery_source": "system_synthesized_from_commit_evidence",
        "completion_arm": "completed_undeclared_commit_evidence",
        "commit_sha": evidence.tip_sha,
        "changed_files": evidence.changed_paths,
        "verified": [],
        "artifacts": {
            "worktree_path": worktree.path,
            "branch": worktree.branch,
            "repo_path": worktree.repo_root,
            "executionBinding": worktree.execution_binding,
            "base_sha": worktree.base_sha,
        },
        "notes": [
            "System synthesized this delivery record from committed worktree evidence; no worker report text was available."
        ],
    });
    format!(
        "<alfonso_background_result>\n{}\n</alfonso_background_result>",
        serde_json::to_string(&delivery).expect("commit evidence delivery is serializable")
    )
}

/// Read this only when a transport resume has permanently failed: include the task's worktree in
/// the error so the parent manager can inspect an existing commit before redispatching work that
/// may already be complete.
pub fn transport_resume_dead_error(resume_count: i64, worktree: &str) -> String {
    format!(
        "transport_resume_dead: resumed {resume_count}x, session never generated; worktree: {worktree}"
    )
}

pub fn transport_resume_dead_worktree_trailer(task: &ManagerTaskRecord) -> String {
    let Some(worktree) = parse_worktree(task) else {
        return "worktree unavailable at failure".to_string();
    };
    let ahead = match worktree_commits_ahead(&worktree) {
        Some(1) => "1 commit ahead".to_string(),
        Some(count) => format!("{count} commits ahead"),
        None => "unknown commits ahead".to_string(),
    };
    let subject = worktree_git_output(&worktree, &["log", "-1", "--format=%s", "HEAD", "--"])
        .filter(|subject| !subject.is_empty())
        .unwrap_or_else(|| "subject unavailable".to_string())
        .replace('\'', "’");
    format!("{ahead} ('{subject}')")
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommittedIdleFinalizeState {
    pub nudged_at: Option<i64>,
    pub resumed_session_id: Option<String>,
    pub idle_probe_at: Option<i64>,
    pub baseline_assistant_at: Option<i64>,
    pub baseline_assistant_seq: Option<MessageOrder>,
    pub baseline_assistant_mid: Option<String>,
}

impl CommittedIdleFinalizeState {
    pub(super) fn assistant_baseline(&self) -> AssistantCheckpoint {
        AssistantCheckpoint::baseline(
            self.baseline_assistant_at
                .or(self.nudged_at)
                .unwrap_or_default(),
            self.baseline_assistant_seq.as_ref(),
            self.baseline_assistant_mid.as_deref(),
        )
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UndeclaredIdleFinalizeState {
    pub nudge_count: u32,
    pub last_message_id: Option<String>,
    pub last_nudged_at: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UndeclaredIdleFinalizeAction {
    None,
    Nudge,
    AlreadyNudgedThisStop,
    CapReached,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingToolBusyReason {
    #[cfg(any(test, feature = "test-support"))]
    CurrentHostBoot,
    ProviderBoundaryMissing,
    ExplicitRunningTool,
}

impl PendingToolBusyReason {
    pub fn as_str(self) -> &'static str {
        match self {
            #[cfg(any(test, feature = "test-support"))]
            Self::CurrentHostBoot => "current_host_boot",
            Self::ProviderBoundaryMissing => "provider_boundary_missing",
            Self::ExplicitRunningTool => "explicit_running_tool",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingToolBusy {
    pub tool_age_ms: i64,
    pub reason: PendingToolBusyReason,
}

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PendingToolIdleArm {
    RevivalContinuation,
    SilentStallProbe,
    DeadOpenDetector,
    CompletedUndeclared,
    FinalizeNudge,
    /// Keep this sentinel last. Its discriminant makes the test census array fail to compile when a
    /// new arm is added without also adding it to `ALL`.
    #[allow(dead_code)]
    CensusEnd,
}

impl PendingToolIdleArm {
    #[cfg(any(test, feature = "test-support"))]
    pub const ALL: [Self; Self::CensusEnd as usize] = [
        Self::RevivalContinuation,
        Self::SilentStallProbe,
        Self::DeadOpenDetector,
        Self::CompletedUndeclared,
        Self::FinalizeNudge,
    ];

    #[cfg(any(test, feature = "test-support"))]
    pub fn variant_name(self) -> &'static str {
        match self {
            Self::RevivalContinuation => "RevivalContinuation",
            Self::SilentStallProbe => "SilentStallProbe",
            Self::DeadOpenDetector => "DeadOpenDetector",
            Self::CompletedUndeclared => "CompletedUndeclared",
            Self::FinalizeNudge => "FinalizeNudge",
            Self::CensusEnd => unreachable!("census sentinel is not an idle arm"),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::RevivalContinuation => "revival_continuation",
            Self::SilentStallProbe => "silent_stall_probe",
            Self::DeadOpenDetector => "dead_open_detector",
            Self::CompletedUndeclared => "completed_undeclared",
            Self::FinalizeNudge => "finalize_nudge",
            Self::CensusEnd => unreachable!("census sentinel is not an idle arm"),
        }
    }
}

pub fn pending_tool_suppression_line(
    session_id: &str,
    arm: PendingToolIdleArm,
    observation: PendingToolBusy,
) -> String {
    format!(
        "[{PREFRONTAL_MODULE_ID}] pending-tool-busy session={session_id} arm={} tool_age_ms={} reason={}",
        arm.as_str(),
        observation.tool_age_ms,
        observation.reason.as_str(),
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerLivenessObservation {
    pub host_status: HostStatusProbe,
    pub newest_assistant: Option<(i64, Option<MessageOrder>)>,
    pub assistant_checkpoint: Option<AssistantCheckpoint>,
    pub pending_tool_busy: Option<PendingToolBusy>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MasonReportRetryEvent {
    Attempt,
    Failure(&'static str),
    Active,
    LegacyNudged,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerUnresponsiveTrigger {
    FinalizeNudge,
    FailureDetail,
    SilentStall,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompletedUndeclaredDecisionProbe {
    pub tip_commit_at_ms: i64,
    pub clean: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedUndeclaredWorktreeObservation {
    pub tip_commit_at_ms: i64,
    pub clean: bool,
    pub tip_sha: String,
    pub changed_paths: Vec<String>,
    pub dirty_path_count: usize,
    pub commits_in_range: u64,
}

pub struct CommittedDeliveryEvidence {
    pub tip_sha: String,
    pub changed_paths: Vec<String>,
}

impl CompletedUndeclaredWorktreeObservation {
    pub fn admit(
        self,
        worktree: &crate::worktree::TaskWorktree,
        run_started_at: i64,
    ) -> Result<CommittedDeliveryEvidence, (&'static str, usize)> {
        if !self.clean {
            return Err(("died_with_uncommitted_work", self.dirty_path_count));
        }
        if self.commits_in_range == 0
            || self.tip_sha == worktree.base_sha
            || self.tip_commit_at_ms <= run_started_at
        {
            return Err(("no_commits", self.dirty_path_count));
        }
        Ok(CommittedDeliveryEvidence {
            tip_sha: self.tip_sha,
            changed_paths: self.changed_paths,
        })
    }

    pub fn decision_probe(&self) -> CompletedUndeclaredDecisionProbe {
        CompletedUndeclaredDecisionProbe {
            tip_commit_at_ms: self.tip_commit_at_ms,
            clean: self.clean,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletedUndeclaredAction {
    None,
    Nudge,
    EscalateSuspect,
}

pub fn completed_undeclared_action(
    running_opencode: bool,
    running_transition_at_ms: Option<i64>,
    worktree: Option<CompletedUndeclaredDecisionProbe>,
    delivery_exists: Option<bool>,
    nudged_at: Option<i64>,
) -> CompletedUndeclaredAction {
    let Some(running_transition_at_ms) = running_transition_at_ms else {
        return CompletedUndeclaredAction::None;
    };
    let Some(worktree) = worktree else {
        return CompletedUndeclaredAction::None;
    };
    if !running_opencode
        || worktree.tip_commit_at_ms <= running_transition_at_ms
        || !worktree.clean
        || delivery_exists != Some(false)
    {
        return CompletedUndeclaredAction::None;
    }
    if nudged_at.is_none() {
        CompletedUndeclaredAction::Nudge
    } else {
        CompletedUndeclaredAction::EscalateSuspect
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerLivenessConfig {
    pub stale_after_ms: i64,
    pub probe_interval_ms: i64,
    pub consecutive_stale_probes: u32,
    pub resume_check_ms: i64,
    pub terminalize_after_ms: i64,
}

impl Default for WorkerLivenessConfig {
    fn default() -> Self {
        Self {
            stale_after_ms: SILENT_STALL_STALE_AFTER_MS,
            probe_interval_ms: SILENT_STALL_PROBE_INTERVAL_MS,
            consecutive_stale_probes: SILENT_STALL_CONSECUTIVE_PROBES,
            resume_check_ms: SILENT_STALL_RESUME_CHECK_MS,
            terminalize_after_ms: SILENT_STALL_TERMINALIZE_AFTER_MS,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SilentStallState {
    pub suspect_since: Option<i64>,
    pub last_probe_at: Option<i64>,
    pub consecutive_stale_probes: u32,
    pub last_generated_at: Option<i64>,
    pub last_generated_seq: Option<MessageOrder>,
    pub last_generated_mid: Option<String>,
    pub dead_open_since: Option<i64>,
    pub dead_open_last_probe_at: Option<i64>,
    pub dead_open_assistant_at: Option<i64>,
    pub dead_open_assistant_seq: Option<MessageOrder>,
    pub dead_open_parts_count: Option<usize>,
    pub consecutive_dead_open_probes: u32,
    pub abort_effect_id: Option<String>,
    pub resume_sent_at: Option<i64>,
    pub released_at: Option<i64>,
    pub release_reason: Option<String>,
}

impl SilentStallState {
    pub fn recorded_checkpoint(&self) -> AssistantCheckpoint {
        AssistantCheckpoint::baseline(
            self.last_generated_at.unwrap_or_default(),
            self.last_generated_seq.as_ref(),
            self.last_generated_mid.as_deref(),
        )
    }

    /// The newest assistant generation this record has seen, as `(created_at, order)` in the
    /// shape `newest_assistant_recency` reads from a transcript. A record that never saw one
    /// reads as `(0, None)`, which sorts before every real message.
    pub fn recorded_generation(&self) -> (i64, Option<MessageOrder>) {
        (
            self.last_generated_at.unwrap_or_default(),
            self.last_generated_seq.clone(),
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SilentStallAction {
    None,
    MarkSuspect,
    RecordProbe,
    Resume,
    Terminalize,
}

pub fn silent_stall_observation_state(
    state: &SilentStallState,
    newest: impl Into<AssistantCheckpoint>,
    now: i64,
    generation_resumed: bool,
) -> SilentStallState {
    let newest = newest.into();
    let mut observed = state.clone();
    observed.last_probe_at = Some(now);
    let comparison = newest.compare(&AssistantCheckpoint::baseline(
        observed.last_generated_at.unwrap_or(0),
        observed.last_generated_seq.as_ref(),
        observed.last_generated_mid.as_deref(),
    ));
    if comparison.is_gt() {
        observed.last_generated_at = (newest.at > 0).then_some(newest.at);
        observed.last_generated_seq = newest.seq.clone();
        observed.last_generated_mid = newest.mid.clone();
    } else if comparison.is_eq() && observed.last_generated_mid.is_none() {
        observed.last_generated_mid = newest.mid;
    }
    if generation_resumed {
        observed.suspect_since = None;
        observed.consecutive_stale_probes = 0;
        observed.resume_sent_at = None;
        if observed.abort_effect_id.take().is_some() {
            clear_dead_open_observation(&mut observed);
        }
        observed.released_at = Some(now);
        observed.release_reason = Some("assistant_generation_advanced".to_string());
    }
    observed
}

pub fn released_silent_stall_state(
    state: &SilentStallState,
    newest: &(i64, Option<MessageOrder>),
    now: i64,
    reason: &str,
) -> SilentStallState {
    let mut released = silent_stall_observation_state(state, newest, now, false);
    released.suspect_since = None;
    released.consecutive_stale_probes = 0;
    released.released_at = Some(now);
    released.release_reason = Some(reason.to_string());
    released
}

pub fn silent_stall_release_probe_due(state: &SilentStallState, now: i64) -> bool {
    state.released_at.is_some_and(|released_at| {
        now.saturating_sub(released_at) >= SILENT_STALL_RELEASE_COOLDOWN_MS
    })
}

pub fn silent_stall_probe_due(
    config: WorkerLivenessConfig,
    now: i64,
    last_activity_ms: i64,
    state: &SilentStallState,
    release_probe_due: bool,
) -> bool {
    let interval_due = state
        .last_probe_at
        .is_none_or(|last| now.saturating_sub(last) >= config.probe_interval_ms);
    interval_due
        && (release_probe_due
            || state.dead_open_since.is_some()
            || now.saturating_sub(last_activity_ms) >= config.stale_after_ms)
}

pub fn clear_dead_open_observation(state: &mut SilentStallState) {
    state.dead_open_since = None;
    state.dead_open_last_probe_at = None;
    state.dead_open_assistant_at = None;
    state.dead_open_assistant_seq = None;
    state.dead_open_parts_count = None;
    state.consecutive_dead_open_probes = 0;
}

pub fn dead_open_assistant_is_sustained(
    state: &SilentStallState,
    messages: &[CanonicalMessage],
    now: i64,
) -> bool {
    let Some(message) =
        newest_assistant_message(messages).filter(|message| message.completed_at.is_none())
    else {
        return false;
    };
    state.dead_open_assistant_at == Some(message.created_at)
        && state.dead_open_assistant_seq.as_ref() == message.seq.as_ref()
        && state.consecutive_dead_open_probes >= DEAD_OPEN_CONSECUTIVE_PROBES
        && state
            .dead_open_since
            .is_some_and(|since| now.saturating_sub(since) >= DEAD_OPEN_SUSTAINED_MS)
}

pub fn observe_dead_open_assistant(
    state: &mut SilentStallState,
    messages: &[CanonicalMessage],
    now: i64,
) -> bool {
    let Some(message) =
        newest_assistant_message(messages).filter(|message| message.completed_at.is_none())
    else {
        if state.abort_effect_id.is_none() {
            clear_dead_open_observation(state);
        }
        return false;
    };
    let same_watermark = state.dead_open_assistant_at == Some(message.created_at)
        && state.dead_open_assistant_seq.as_ref() == message.seq.as_ref();
    if same_watermark {
        if state.dead_open_last_probe_at != Some(now) {
            state.consecutive_dead_open_probes =
                state.consecutive_dead_open_probes.saturating_add(1);
            state.dead_open_last_probe_at = Some(now);
        }
    } else {
        state.dead_open_since = Some(now);
        state.dead_open_last_probe_at = Some(now);
        state.dead_open_assistant_at = Some(message.created_at);
        state.dead_open_assistant_seq = message.seq.clone();
        state.consecutive_dead_open_probes = 1;
    }
    state.dead_open_parts_count = Some(message.parts.len());
    dead_open_assistant_is_sustained(state, messages, now)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SilentStallLivenessDisposition {
    Advancing,
    Busy(&'static str),
    Retain,
}

pub fn silent_stall_liveness_disposition(
    host_status: HostStatusProbe,
    generation_resumed: bool,
    live_tool_call: bool,
    _dead_open: bool,
) -> SilentStallLivenessDisposition {
    if generation_resumed {
        SilentStallLivenessDisposition::Advancing
    } else if host_status == HostStatusProbe::Active {
        SilentStallLivenessDisposition::Busy("host_active_fence")
    } else if live_tool_call {
        SilentStallLivenessDisposition::Busy("live_tool_call_fence")
    } else {
        SilentStallLivenessDisposition::Retain
    }
}

pub fn silent_stall_action_for_observation(
    config: WorkerLivenessConfig,
    now: i64,
    last_activity_ms: i64,
    state: &SilentStallState,
    sustained_dead_open: bool,
) -> SilentStallAction {
    if state.released_at.is_some() && !silent_stall_release_probe_due(state, now) {
        return SilentStallAction::None;
    }
    if (!sustained_dead_open && now.saturating_sub(last_activity_ms) < config.stale_after_ms)
        || state
            .last_probe_at
            .is_some_and(|last| now.saturating_sub(last) < config.probe_interval_ms)
    {
        return SilentStallAction::None;
    }
    let Some(_suspect_since) = state.suspect_since else {
        return if config.consecutive_stale_probes <= 1 {
            SilentStallAction::Resume
        } else {
            SilentStallAction::MarkSuspect
        };
    };
    if let Some(resume_sent_at) = state.resume_sent_at {
        return if now.saturating_sub(resume_sent_at) >= config.resume_check_ms
            && now.saturating_sub(last_activity_ms) >= config.terminalize_after_ms
        {
            SilentStallAction::Terminalize
        } else {
            SilentStallAction::RecordProbe
        };
    }
    if state.consecutive_stale_probes.saturating_add(1) >= config.consecutive_stale_probes {
        SilentStallAction::Resume
    } else {
        SilentStallAction::RecordProbe
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevivalGenerationOutcome {
    RevivedAndGenerating,
    DeliveredButNoGeneration,
}

impl RevivalGenerationOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RevivedAndGenerating => "revived_and_generating",
            Self::DeliveredButNoGeneration => "delivered_but_no_generation",
        }
    }

    pub fn from_str(value: &str) -> Option<Self> {
        match value {
            "revived_and_generating" => Some(Self::RevivedAndGenerating),
            "delivered_but_no_generation" => Some(Self::DeliveredButNoGeneration),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RevivalGenerationCheckState {
    pub effect_id: Option<String>,
    pub armed_at: Option<i64>,
    pub delivered_at: Option<i64>,
    pub baseline_assistant_at: Option<i64>,
    pub baseline_assistant_seq: Option<MessageOrder>,
    pub baseline_assistant_mid: Option<String>,
    pub last_probe_at: Option<i64>,
    pub last_generated_at: Option<i64>,
    pub outcome: Option<RevivalGenerationOutcome>,
    pub outcome_at: Option<i64>,
    pub notified: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RevivalWakeRecheck {
    SuppressRecovered,
    DeferLive,
    Deliver,
}

pub fn revival_wake_recheck(
    status: HostStatusProbe,
    baseline: impl Into<AssistantCheckpoint>,
    newest: impl Into<AssistantCheckpoint>,
    declaration_present: bool,
) -> RevivalWakeRecheck {
    if newest.into().compare(&baseline.into()).is_gt() {
        RevivalWakeRecheck::SuppressRecovered
    } else if status == HostStatusProbe::Active || declaration_present {
        RevivalWakeRecheck::DeferLive
    } else {
        RevivalWakeRecheck::Deliver
    }
}

pub fn revival_generation_outcome(
    now: i64,
    delivered_at: i64,
    deadline_ms: i64,
    baseline: impl Into<AssistantCheckpoint>,
    newest: impl Into<AssistantCheckpoint>,
    pending_tool_current_host_boot: bool,
) -> Option<RevivalGenerationOutcome> {
    if pending_tool_current_host_boot {
        return None;
    }
    if newest.into().compare(&baseline.into()).is_gt() {
        Some(RevivalGenerationOutcome::RevivedAndGenerating)
    } else if now.saturating_sub(delivered_at) >= deadline_ms {
        Some(RevivalGenerationOutcome::DeliveredButNoGeneration)
    } else {
        None
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportResumeLivenessAction {
    None,
    ClearLanded,
    ScheduleNext,
    Fail,
}

pub fn transport_resume_liveness_action(
    session_is_idle: bool,
    now: i64,
    landed_at: Option<i64>,
    newest_real_activity: i64,
    resume_count: i64,
) -> TransportResumeLivenessAction {
    let Some(landed_at) = landed_at else {
        return TransportResumeLivenessAction::None;
    };
    if !session_is_idle {
        return TransportResumeLivenessAction::None;
    }
    if newest_real_activity > landed_at {
        return TransportResumeLivenessAction::ClearLanded;
    }
    if now.saturating_sub(landed_at) < WORKER_POST_PROMPT_QUIET_MS {
        return TransportResumeLivenessAction::None;
    }
    if resume_count < TRANSPORT_AUTO_RESUME_MAX {
        TransportResumeLivenessAction::ScheduleNext
    } else {
        TransportResumeLivenessAction::Fail
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommittedIdleFinalizeAction {
    None,
    Observe,
    Harvest,
    Nudge,
}

pub fn worker_post_prompt_needs_host_observation(
    resume_landed: bool,
    has_worktree: bool,
    finalize_nudge_claimed: bool,
    candidacy_activity: Option<i64>,
    now: i64,
) -> bool {
    if resume_landed {
        return true;
    }
    if !has_worktree {
        return false;
    }
    if finalize_nudge_claimed {
        return true;
    }
    match candidacy_activity {
        Some(activity) => now.saturating_sub(activity) >= WORKER_POST_PROMPT_QUIET_MS,
        // Candidacy is process-local and restarts empty. A quiet worker emits no event to rebuild
        // its entry, so boot absence must fall through to the canonical host transcript read.
        None => true,
    }
}

pub fn worker_post_prompt_activity(
    candidacy_activity: Option<i64>,
    messages: &[CanonicalMessage],
) -> (i64, i64) {
    let newest_transcript_message = messages
        .iter()
        .filter(|message| !message.is_compaction)
        .map(|message| message.created_at)
        .max()
        .unwrap_or(0);
    let newest_assistant_message = messages
        .iter()
        .filter(|message| !message.is_compaction && message.role == "assistant")
        .map(|message| message.created_at)
        .max()
        .unwrap_or(0);
    (
        candidacy_activity
            .unwrap_or(newest_assistant_message)
            .max(newest_transcript_message),
        newest_assistant_message,
    )
}

pub fn committed_idle_finalize_action(
    session_is_idle: bool,
    commits_ahead: i64,
    now: i64,
    newest_assistant: impl Into<AssistantCheckpoint>,
    state: &CommittedIdleFinalizeState,
    declaration_present: bool,
    has_live_tool_call: bool,
    newest_assistant_open: bool,
) -> CommittedIdleFinalizeAction {
    let newest_assistant = newest_assistant.into();
    if !session_is_idle
        || state.nudged_at.is_some()
        || has_live_tool_call
        || newest_assistant.at <= 0
    {
        return CommittedIdleFinalizeAction::None;
    }
    if now.saturating_sub(newest_assistant.at) < WORKER_POST_PROMPT_QUIET_MS {
        return CommittedIdleFinalizeAction::None;
    }
    let stable = state.idle_probe_at.is_some()
        && match (
            state.baseline_assistant_mid.as_deref(),
            newest_assistant.mid.as_deref(),
        ) {
            (Some(baseline), Some(current)) => baseline == current,
            _ => {
                state.baseline_assistant_at == Some(newest_assistant.at)
                    && state.baseline_assistant_seq == newest_assistant.seq
            }
        };
    if !stable {
        return CommittedIdleFinalizeAction::Observe;
    }
    if declaration_present {
        // A complete parseable declaration is consumable even while its message is
        // still open: harvest injects nothing, and the declaration is contractually
        // the turn's final content.
        CommittedIdleFinalizeAction::Harvest
    } else if commits_ahead > 0 {
        // An OPEN newest assistant message is BUSY, not quiet: the host persists
        // stream parts only at part boundaries, so a worker mid-stream through its
        // final declaration reads as committed+quiet+undeclared (mint-time watermark
        // frozen, declaration part not yet flushed), and a nudge sent then lands in
        // the middle of the declaration's JSON. The nudge waits for the message to close or age out;
        // the dead-open probe machinery owns the genuinely-dead open case.
        if newest_assistant_open {
            CommittedIdleFinalizeAction::None
        } else {
            CommittedIdleFinalizeAction::Nudge
        }
    } else {
        CommittedIdleFinalizeAction::None
    }
}

pub fn committed_idle_finalize_escalation_due(
    state: &CommittedIdleFinalizeState,
    now: i64,
) -> bool {
    state.nudged_at.is_some_and(|nudged_at| {
        now.saturating_sub(nudged_at) >= COMMITTED_IDLE_FINALIZE_ESCALATION_MS
    })
}

pub fn committed_idle_finalize_generation_advanced(
    state: &CommittedIdleFinalizeState,
    newest: impl Into<AssistantCheckpoint>,
) -> bool {
    newest.into().compare(&state.assistant_baseline()).is_gt()
}

pub fn committed_idle_finalize_has_durable_stale_probe(
    committed: &CommittedIdleFinalizeState,
    progress_json: Option<&str>,
    now: i64,
) -> bool {
    let Some(nudged_at) = committed.nudged_at else {
        return false;
    };
    let stalled = silent_stall_state(progress_json);
    stalled.suspect_since.is_some()
        && stalled.consecutive_stale_probes > 0
        && stalled
            .last_probe_at
            .is_some_and(|probe_at| probe_at >= nudged_at && probe_at <= now)
        && AssistantCheckpoint::baseline(
            stalled.last_generated_at.unwrap_or_default(),
            stalled.last_generated_seq.as_ref(),
            stalled.last_generated_mid.as_deref(),
        )
        .compare(&committed.assistant_baseline())
        .is_le()
}

pub fn failure_detail_detected_at(task: &ManagerTaskRecord) -> i64 {
    let state = session_error_auto_resume_state(task.progress_json.as_deref());
    if state.handled_error.as_deref() == task.last_error.as_deref() {
        state.handled_at.unwrap_or(task.time_updated)
    } else {
        task.time_updated
    }
}

pub fn worker_unresponsive_error(
    task: &ManagerTaskRecord,
    trigger: WorkerUnresponsiveTrigger,
    silent_stall_detail: Option<&str>,
) -> String {
    let marker = match trigger {
        WorkerUnresponsiveTrigger::FinalizeNudge => "worker unresponsive after finalize nudge",
        WorkerUnresponsiveTrigger::FailureDetail => "worker unresponsive after recorded failure",
        WorkerUnresponsiveTrigger::SilentStall => "worker unresponsive after silent-stall probes",
    };
    let marker = silent_stall_detail
        .map(|detail| format!("{marker}: {detail}"))
        .unwrap_or_else(|| marker.to_string());
    let review = parse_worktree(task).map_or_else(
        || {
            "delivery may exist; review the preserved delivery record before relaunching"
                .to_string()
        },
        |worktree| {
            format!(
                "delivery may exist in worktree `{}` on branch `{}`; review it before relaunching",
                worktree.path, worktree.branch
            )
        },
    );
    match task
        .last_error
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some(previous) => format!("{marker}; {review}; prior worker error: {previous}"),
        None => format!("{marker}; {review}"),
    }
}

pub fn undeclared_idle_message_id(newest: &(i64, Option<MessageOrder>)) -> Option<String> {
    newest
        .1
        .as_ref()
        .map(ToString::to_string)
        .or_else(|| (newest.0 > 0).then(|| format!("t{}", newest.0)))
}

/// The one prompt payload every worker nudge sends. Two arms once built this inline and the
/// newer copy dropped `model`: OpenCode then ran the nudged turn on the session default (the
/// operator's primary pin) instead of the task's routed model. Every nudge goes through here so
/// the routed model and agent travel with the text.
///
/// no_reply MUST be false: the nudge exists to make the worker RUN a turn and continue.
/// no_reply:true injects the text WITHOUT running the generation loop (OpenCode prompt.ts),
/// so the worker would stay idle and just burn the nudge budget.
///
/// The payload also carries the worker's `submit_tool` contract: the nudge starts a run of
/// its own, and Broca adds `submit_result` only to a run whose send asks for it.
pub fn worker_nudge_payload(
    task: &ManagerTaskRecord,
    session_id: &str,
    text: &str,
) -> Result<Value, crate::worker_prompt::WorkerPromptError> {
    let mut payload = json!({
        "target_session_id": session_id,
        "no_reply": false,
        "transport": "in_process",
        "parts": [{ "type": "text", "text": system_reminder(text) }],
    });
    crate::worker_prompt::apply_task(&mut payload, task)?;
    crate::llm_runner_consumer::apply_mason_contract_for_task(task, &mut payload);
    Ok(payload)
}

/// Only masons carry the commit-and-declare contract the undeclared-idle nudge enforces.
/// Sidekicks (explore, librarian, ...) answer in prose and never commit, so "you stopped
/// without committing" is wrong for them; an Explore worker can answer without
/// owning a worktree, while a mason's declaration needs a commit.
pub fn task_has_commit_contract(task: &ManagerTaskRecord) -> bool {
    task.agent.as_deref() == Some("mason")
}

pub fn undeclared_idle_finalize_effect_id(task_id: &str, message_id: &str) -> String {
    format!("undeclared-idle-finalize-{task_id}-{message_id}")
}

pub fn undeclared_idle_finalize_action(
    declaration_missing: bool,
    quiet_elapsed: bool,
    pending_tool: bool,
    newest_message_id: Option<&str>,
    state: &UndeclaredIdleFinalizeState,
) -> UndeclaredIdleFinalizeAction {
    if !declaration_missing || pending_tool || !quiet_elapsed {
        return UndeclaredIdleFinalizeAction::None;
    }
    let Some(message_id) = newest_message_id.filter(|id| !id.is_empty()) else {
        return UndeclaredIdleFinalizeAction::None;
    };
    if state.last_message_id.as_deref() == Some(message_id) {
        return UndeclaredIdleFinalizeAction::AlreadyNudgedThisStop;
    }
    if state.nudge_count >= UNDECLARED_IDLE_FINALIZE_MAX_NUDGES {
        return UndeclaredIdleFinalizeAction::CapReached;
    }
    UndeclaredIdleFinalizeAction::Nudge
}

pub fn undeclared_idle_finalize_state(progress_json: Option<&str>) -> UndeclaredIdleFinalizeState {
    let value = progress_json
        .filter(|raw| !raw.is_empty())
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let state = value
        .as_ref()
        .and_then(|root| root.get("undeclaredIdleFinalize"));
    UndeclaredIdleFinalizeState {
        nudge_count: state
            .and_then(|state| state.get("nudgeCount"))
            .and_then(Value::as_u64)
            .and_then(|value| u32::try_from(value).ok())
            .unwrap_or(0),
        last_message_id: state
            .and_then(|state| state.get("lastMessageId"))
            .and_then(Value::as_str)
            .map(str::to_string),
        last_nudged_at: state
            .and_then(|state| state.get("lastNudgedAt"))
            .and_then(Value::as_i64),
    }
}

pub fn committed_idle_finalize_state(progress_json: Option<&str>) -> CommittedIdleFinalizeState {
    let value = progress_json
        .filter(|raw| !raw.is_empty())
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let state = value
        .as_ref()
        .and_then(|root| root.get("committedIdleFinalize"));
    CommittedIdleFinalizeState {
        nudged_at: state
            .and_then(|state| state.get("nudgedAt"))
            .and_then(Value::as_i64),
        resumed_session_id: state
            .and_then(|state| state.get("resumedSessionId"))
            .and_then(Value::as_str)
            .map(str::to_string),
        idle_probe_at: state
            .and_then(|state| state.get("idleProbeAt"))
            .and_then(Value::as_i64),
        baseline_assistant_at: state
            .and_then(|state| state.get("baselineAssistantAt"))
            .and_then(Value::as_i64),
        baseline_assistant_seq: state
            .and_then(|state| state.get("baselineAssistantSeq"))
            .and_then(|checkpoint| {
                checkpoint
                    .as_str()
                    .or_else(|| checkpoint.get("seq").and_then(Value::as_str))
            })
            .and_then(stored_message_order),
        baseline_assistant_mid: state
            .and_then(|state| state.get("baselineAssistantSeq"))
            .and_then(|checkpoint| checkpoint.get("mid"))
            .and_then(Value::as_str)
            .map(str::to_string),
    }
}

pub fn write_committed_idle_finalize_state(
    progress_json: Option<&str>,
    state: &CommittedIdleFinalizeState,
) -> String {
    let mut root = progress_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let mut committed = serde_json::Map::new();
    if let Some(nudged_at) = state.nudged_at {
        committed.insert("nudgedAt".into(), json!(nudged_at));
    }
    if let Some(session_id) = state.resumed_session_id.as_deref() {
        committed.insert("resumedSessionId".into(), json!(session_id));
    }
    if let Some(idle_probe_at) = state.idle_probe_at {
        committed.insert("idleProbeAt".into(), json!(idle_probe_at));
    }
    if let Some(at) = state.baseline_assistant_at {
        committed.insert("baselineAssistantAt".into(), json!(at));
    }
    if let Some(mid) = state.baseline_assistant_mid.as_deref() {
        committed.insert(
            "baselineAssistantSeq".into(),
            json!({"mid": mid, "seq": state.baseline_assistant_seq}),
        );
    } else if let Some(seq) = state.baseline_assistant_seq.as_ref() {
        committed.insert("baselineAssistantSeq".into(), json!(seq.to_string()));
    }
    root.insert("committedIdleFinalize".into(), Value::Object(committed));
    Value::Object(root).to_string()
}

pub fn progress_last_message_at(progress_json: Option<&str>) -> Option<i64> {
    progress_json
        .filter(|raw| !raw.is_empty())
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|root| root.get("lastMessageAt").and_then(Value::as_i64))
}

pub fn silent_stall_generation_activity_ms(
    task: &ManagerTaskRecord,
    state: &SilentStallState,
) -> i64 {
    task.started_at
        .unwrap_or(task.time_created)
        .max(progress_last_message_at(task.progress_json.as_deref()).unwrap_or(0))
        .max(state.last_generated_at.unwrap_or(0))
}

pub fn silent_stall_generation_resumed(
    state: &SilentStallState,
    newest: impl Into<AssistantCheckpoint>,
    last_activity_ms: i64,
) -> bool {
    let newest = newest.into();
    let observed = AssistantCheckpoint::baseline(
        state.last_generated_at.unwrap_or(0),
        state.last_generated_seq.as_ref(),
        state.last_generated_mid.as_deref(),
    );
    newest.compare(&observed).is_gt() && newest.at > 0 && newest.at >= last_activity_ms
}

pub fn silent_stall_state(progress_json: Option<&str>) -> SilentStallState {
    let value = progress_json
        .filter(|raw| !raw.is_empty())
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let state = value.as_ref().and_then(|root| root.get("silentStall"));
    SilentStallState {
        suspect_since: state
            .and_then(|state| state.get("suspectSince"))
            .and_then(Value::as_i64),
        last_probe_at: state
            .and_then(|state| state.get("lastProbeAt"))
            .and_then(Value::as_i64),
        consecutive_stale_probes: state
            .and_then(|state| state.get("consecutiveStaleProbes"))
            .and_then(Value::as_u64)
            .and_then(|value| u32::try_from(value).ok())
            .unwrap_or(0),
        last_generated_at: state
            .and_then(|state| state.get("lastGeneratedAt"))
            .and_then(Value::as_i64),
        last_generated_seq: state
            .and_then(|state| state.get("lastGeneratedSeq"))
            .and_then(Value::as_str)
            .and_then(stored_message_order),
        last_generated_mid: state
            .and_then(|state| state.get("lastGeneratedMid"))
            .and_then(Value::as_str)
            .map(str::to_string),
        dead_open_since: state
            .and_then(|state| state.get("deadOpenSince"))
            .and_then(Value::as_i64),
        dead_open_last_probe_at: state
            .and_then(|state| state.get("deadOpenLastProbeAt"))
            .and_then(Value::as_i64),
        dead_open_assistant_at: state
            .and_then(|state| state.get("deadOpenAssistantAt"))
            .and_then(Value::as_i64),
        dead_open_assistant_seq: state
            .and_then(|state| state.get("deadOpenAssistantSeq"))
            .and_then(Value::as_str)
            .and_then(stored_message_order),
        dead_open_parts_count: state
            .and_then(|state| state.get("deadOpenPartsCount"))
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok()),
        consecutive_dead_open_probes: state
            .and_then(|state| state.get("consecutiveDeadOpenProbes"))
            .and_then(Value::as_u64)
            .and_then(|value| u32::try_from(value).ok())
            .unwrap_or(0),
        abort_effect_id: state
            .and_then(|state| state.get("abortEffectId"))
            .and_then(Value::as_str)
            .map(str::to_string),
        resume_sent_at: state
            .and_then(|state| state.get("resumeSentAt"))
            .and_then(Value::as_i64),
        released_at: state
            .and_then(|state| state.get("releasedAt"))
            .and_then(Value::as_i64),
        release_reason: state
            .and_then(|state| state.get("releaseReason"))
            .and_then(Value::as_str)
            .map(str::to_string),
    }
}

pub fn write_silent_stall_state(
    progress_json: Option<&str>,
    state: Option<&SilentStallState>,
) -> String {
    let mut root = progress_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let Some(state) = state else {
        root.remove("silentStall");
        return Value::Object(root).to_string();
    };
    let mut encoded = serde_json::Map::new();
    if let Some(value) = state.suspect_since {
        encoded.insert("suspectSince".into(), json!(value));
    }
    if let Some(value) = state.last_probe_at {
        encoded.insert("lastProbeAt".into(), json!(value));
    }
    encoded.insert(
        "consecutiveStaleProbes".into(),
        json!(state.consecutive_stale_probes),
    );
    if let Some(value) = state.last_generated_at {
        encoded.insert("lastGeneratedAt".into(), json!(value));
    }
    if let Some(value) = state.last_generated_seq.as_ref() {
        encoded.insert("lastGeneratedSeq".into(), json!(value.to_string()));
    }
    if let Some(value) = state.last_generated_mid.as_deref() {
        encoded.insert("lastGeneratedMid".into(), json!(value));
    }
    if let Some(value) = state.dead_open_since {
        encoded.insert("deadOpenSince".into(), json!(value));
    }
    if let Some(value) = state.dead_open_last_probe_at {
        encoded.insert("deadOpenLastProbeAt".into(), json!(value));
    }
    if let Some(value) = state.dead_open_assistant_at {
        encoded.insert("deadOpenAssistantAt".into(), json!(value));
    }
    if let Some(value) = state.dead_open_assistant_seq.as_ref() {
        encoded.insert("deadOpenAssistantSeq".into(), json!(value.to_string()));
    }
    if let Some(value) = state.dead_open_parts_count {
        encoded.insert("deadOpenPartsCount".into(), json!(value));
    }
    encoded.insert(
        "consecutiveDeadOpenProbes".into(),
        json!(state.consecutive_dead_open_probes),
    );
    if let Some(value) = state.abort_effect_id.as_deref() {
        encoded.insert("abortEffectId".into(), json!(value));
    }
    if let Some(value) = state.resume_sent_at {
        encoded.insert("resumeSentAt".into(), json!(value));
    }
    if let Some(value) = state.released_at {
        encoded.insert("releasedAt".into(), json!(value));
    }
    if let Some(value) = state.release_reason.as_deref() {
        encoded.insert("releaseReason".into(), json!(value));
    }
    root.insert("silentStall".into(), Value::Object(encoded));
    Value::Object(root).to_string()
}

pub fn revival_generation_check_state(progress_json: Option<&str>) -> RevivalGenerationCheckState {
    let value = progress_json
        .filter(|raw| !raw.is_empty())
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let state = value
        .as_ref()
        .and_then(|root| root.get("revivalGenerationCheck"));
    RevivalGenerationCheckState {
        effect_id: state
            .and_then(|state| state.get("effectId"))
            .and_then(Value::as_str)
            .map(str::to_string),
        armed_at: state
            .and_then(|state| state.get("armedAt"))
            .and_then(Value::as_i64),
        delivered_at: state
            .and_then(|state| state.get("deliveredAt"))
            .and_then(Value::as_i64),
        baseline_assistant_at: state
            .and_then(|state| state.get("baselineAssistantAt"))
            .and_then(Value::as_i64),
        baseline_assistant_seq: state
            .and_then(|state| state.get("baselineAssistantSeq"))
            .and_then(|checkpoint| {
                checkpoint
                    .as_str()
                    .or_else(|| checkpoint.get("seq").and_then(Value::as_str))
            })
            .and_then(stored_message_order),
        baseline_assistant_mid: state
            .and_then(|state| state.get("baselineAssistantSeq"))
            .and_then(|checkpoint| checkpoint.get("mid"))
            .and_then(Value::as_str)
            .map(str::to_string),
        last_probe_at: state
            .and_then(|state| state.get("lastProbeAt"))
            .and_then(Value::as_i64),
        last_generated_at: state
            .and_then(|state| state.get("lastGeneratedAt"))
            .and_then(Value::as_i64),
        outcome: state
            .and_then(|state| state.get("outcome"))
            .and_then(Value::as_str)
            .and_then(RevivalGenerationOutcome::from_str),
        outcome_at: state
            .and_then(|state| state.get("outcomeAt"))
            .and_then(Value::as_i64),
        notified: state
            .and_then(|state| state.get("notified"))
            .and_then(Value::as_bool)
            .unwrap_or(false),
    }
}

pub fn write_revival_generation_check_state(
    progress_json: Option<&str>,
    state: &RevivalGenerationCheckState,
) -> String {
    let mut root = progress_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|value| value.as_object().cloned())
        .unwrap_or_default();
    let mut encoded = serde_json::Map::new();
    if let Some(value) = state.effect_id.as_deref() {
        encoded.insert("effectId".into(), json!(value));
    }
    if let Some(value) = state.armed_at {
        encoded.insert("armedAt".into(), json!(value));
    }
    if let Some(value) = state.delivered_at {
        encoded.insert("deliveredAt".into(), json!(value));
    }
    if let Some(value) = state.baseline_assistant_at {
        encoded.insert("baselineAssistantAt".into(), json!(value));
    }
    if let Some(mid) = state.baseline_assistant_mid.as_deref() {
        encoded.insert(
            "baselineAssistantSeq".into(),
            json!({"mid": mid, "seq": state.baseline_assistant_seq}),
        );
    } else if let Some(value) = state.baseline_assistant_seq.as_ref() {
        encoded.insert("baselineAssistantSeq".into(), json!(value.to_string()));
    }
    if let Some(value) = state.last_probe_at {
        encoded.insert("lastProbeAt".into(), json!(value));
    }
    if let Some(value) = state.last_generated_at {
        encoded.insert("lastGeneratedAt".into(), json!(value));
    }
    if let Some(value) = state.outcome {
        encoded.insert("outcome".into(), json!(value.as_str()));
    }
    if let Some(value) = state.outcome_at {
        encoded.insert("outcomeAt".into(), json!(value));
    }
    encoded.insert("notified".into(), json!(state.notified));
    root.insert("revivalGenerationCheck".into(), Value::Object(encoded));
    Value::Object(root).to_string()
}

/// Progress JSON retains its historical string fields. Decode only on read;
/// corrupt decimal ordinals are reported rather than reclassified as ids.
pub fn stored_message_order(value: &str) -> Option<MessageOrder> {
    match MessageOrder::from_stored(value) {
        Ok(order) => Some(order),
        Err(error) => {
            crate::log_throttle::throttled!(warn, "liveness.stored_ordinal", format!("{value} {error}"); value, "invalid stored transcript ordinal: {error}");
            None
        }
    }
}

/// The stall watchdog: a soft-gated task gets a continuation nudge
/// after this long soft-gated, capped at MAX_STALL_NUDGE_ATTEMPTS, then is terminalized
/// `stalled` after STALL_TERMINALIZE_AFTER_MS.
pub const STALL_NUDGE_AFTER_MS: i64 = 5 * 60_000;

/// OpenCode sessions get a host-truth probe after ten quiet minutes. The event-fed watermark is
/// only the cheap trigger; transcript/status observations decide every action.
pub const SILENT_STALL_STALE_AFTER_MS: i64 = 10 * 60_000;

/// Keep stale probes bounded rather than reading every transcript on the 30-second drains tick.
pub const SILENT_STALL_PROBE_INTERVAL_MS: i64 = 2 * 60_000;

/// When this cooldown expires, probe the durable running task again even if no new host event has
/// refreshed its in-memory candidacy. A recovered generation ends the current stall check; it does
/// not disable monitoring for the rest of the module process.
pub const SILENT_STALL_RELEASE_COOLDOWN_MS: i64 = 5 * 60_000;

pub const SILENT_STALL_CONSECUTIVE_PROBES: u32 = 2;

/// An unfinished assistant row becomes dead-open only after repeated reads prove its watermark is
/// frozen. This is independent of the generic stale threshold because a host restart can cut a turn
/// immediately after the assistant row is created.
pub const DEAD_OPEN_CONSECUTIVE_PROBES: u32 = 3;

pub const DEAD_OPEN_SUSTAINED_MS: i64 = 5 * 60_000;

/// A delivered continuation gets a full quiet window to mint a new assistant message.
pub const SILENT_STALL_RESUME_CHECK_MS: i64 = 10 * 60_000;

/// Terminalization requires at least twenty minutes of host-confirmed quiet and can occur only
/// after the worker's single in-place continuation attempt fails to produce generation.
pub const SILENT_STALL_TERMINALIZE_AFTER_MS: i64 = 20 * 60_000;

pub const STALL_TERMINALIZE_AFTER_MS: i64 = 20 * 60_000;

pub const MAX_STALL_NUDGE_ATTEMPTS: u32 = 2;

/// Minimum spacing between successive stall-continuation nudges. Without it the ladder fired a nudge
/// EVERY slow sweep (~30s), so MAX_STALL_NUDGE_ATTEMPTS was consumed within ~1 min and (when
/// terminalize was gated on attempts) the task died at ~6 min instead of the 20-min ceiling. With
/// terminalize gated SOLELY on the time ceiling, this interval spreads the bounded nudge budget
/// across the [nudge-after, terminalize-after] window: nudge N fires at
/// STALL_NUDGE_AFTER_MS + N*interval (5 min, then 10 min), and the task is terminalized only at
/// STALL_TERMINALIZE_AFTER_MS (20 min) if still stalled.
pub const STALL_NUDGE_INTERVAL_MS: i64 = 5 * 60_000;

pub const SILENT_HANG_ROUTE_COOLDOWN_MS: i64 = 15 * 60_000;

pub const TRANSPORT_AUTO_RESUME_MAX: i64 = 2;

/// Neutral continuation: do not replay the last prompt, which would start a second
/// branch if a steering message was already added to this session.
pub const SESSION_ERROR_CONTINUATION_PROMPT: &str = "Continue from the existing session context and complete the requested work. Do not repeat work already done.";

pub const COMMITTED_IDLE_FINALIZE_PROMPT: &str = "You committed work but did not finalize the task. Finish any remaining verification, then emit the required Mason finalize declaration: exactly one <alfonso_background_result> JSON block containing status, changed_files, the full commit_sha, verified checks, notes, confidence and least_confident. Do not stop after committing.";

pub fn undeclared_idle_finalize_prompt() -> String {
    format!(
        "You stopped without declaring. {} Emit the <alfonso_background_result> JSON declaration block now.",
        crate::finalization_contract::carried_artifact_completion_guidance()
    )
}

pub const UNDECLARED_IDLE_FINALIZE_MAX_NUDGES: u32 = 2;

/// The continuation nudge a stalled task receives (TS `STALL_CONTINUATION_PROMPT`).
pub const STALL_CONTINUATION_PROMPT: &str = "Continue with your task.";

/// A checkpoint keeps identity separate from order. Only the current read can establish
/// whether a different runner message follows a saved message id (`mid`); these ids are opaque.
/// If either id is outside the read, creation time and the saved order token remain the fallback.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AssistantCheckpoint {
    pub at: i64,
    pub seq: Option<MessageOrder>,
    pub mid: Option<String>,
    pub ordered_mids: Vec<String>,
}

impl AssistantCheckpoint {
    pub fn read(messages: &[CanonicalMessage]) -> Self {
        Self::from_read(messages, newest_assistant_message(messages))
    }

    pub fn latest_message(messages: &[CanonicalMessage]) -> Self {
        let newest = TranscriptOrder::oldest_first(messages)
            .into_iter()
            .rev()
            .find(|message| !message.is_compaction);
        Self::from_read(messages, newest)
    }

    pub fn from_read(messages: &[CanonicalMessage], newest: Option<&CanonicalMessage>) -> Self {
        let Some(newest) = newest else {
            return Self::default();
        };
        Self {
            at: newest.created_at,
            seq: newest.seq.clone(),
            mid: newest.message_id.clone(),
            ordered_mids: TranscriptOrder::oldest_first(messages)
                .into_iter()
                .filter_map(|message| message.message_id.clone())
                .collect(),
        }
    }

    pub fn baseline(at: i64, seq: Option<&MessageOrder>, mid: Option<&str>) -> Self {
        Self {
            at,
            seq: seq.cloned(),
            mid: mid.map(str::to_string),
            ..Self::default()
        }
    }

    pub fn compare(&self, baseline: &Self) -> std::cmp::Ordering {
        if let Some(mid) = baseline.mid.as_deref() {
            if self.mid.as_deref() == Some(mid) {
                return std::cmp::Ordering::Equal;
            }
            if let Some(order) = self
                .ordered_mids
                .iter()
                .position(|id| id == mid)
                .zip(self.mid.as_ref().and_then(|id| {
                    self.ordered_mids
                        .iter()
                        .position(|candidate| candidate == id)
                }))
                .map(|(old, new)| new.cmp(&old))
            {
                return order;
            }
        }
        message_recency_cmp(
            (self.at, self.seq.as_ref()),
            (baseline.at, baseline.seq.as_ref()),
        )
    }
}

impl From<(i64, Option<MessageOrder>)> for AssistantCheckpoint {
    fn from(value: (i64, Option<MessageOrder>)) -> Self {
        Self {
            at: value.0,
            seq: value.1,
            ..Self::default()
        }
    }
}

impl From<&(i64, Option<MessageOrder>)> for AssistantCheckpoint {
    fn from(value: &(i64, Option<MessageOrder>)) -> Self {
        value.clone().into()
    }
}

impl From<(i64, Option<&MessageOrder>)> for AssistantCheckpoint {
    fn from(value: (i64, Option<&MessageOrder>)) -> Self {
        Self::baseline(value.0, value.1, None)
    }
}

pub fn newest_assistant_recency(
    messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
) -> (i64, Option<MessageOrder>) {
    newest_assistant_message(messages)
        .map(|message| (message.created_at, message.seq.clone()))
        .unwrap_or((0, None))
}

pub fn newest_assistant_message(
    messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
) -> Option<&prefrontal_core::manager::canonical::CanonicalMessage> {
    let order = TranscriptOrder::new(messages);
    messages
        .iter()
        .enumerate()
        .filter(|(_, m)| !m.is_compaction && m.role == "assistant")
        .max_by(|left, right| order.cmp(*left, *right))
        .map(|(_, m)| m)
}

/// True once the newest assistant message closed at least the worker quiet window
/// ago (or there is none to wait on). A worker that just closed a tool-call message
/// is usually opening the next one; only sustained quiet means the turn is over.
pub fn completed_undeclared_quiet_elapsed(messages: &[CanonicalMessage], now: i64) -> bool {
    let (newest_at, _) = newest_assistant_recency(messages);
    newest_at == 0 || now.saturating_sub(newest_at) >= WORKER_POST_PROMPT_QUIET_MS
}

/// Age bound on open-message deferral: past this, an open message is the dead-open
/// machinery's problem (SIGKILL leaves messages open forever), and on harnesses that
/// never stamp `completed_at` (where every message reads open) the nudge still fires,
/// just this much later. Well above any real final-declaration stream duration.
pub const OPEN_ASSISTANT_DEFER_MAX_MS: i64 = 15 * 60 * 1000;

/// True when the newest assistant message has no completion stamp and is recent
/// enough that it may still be streaming (the host persists parts only at part
/// boundaries, so an in-flight stream is invisible to transcript reads).
pub fn newest_assistant_is_open(
    messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
    now: i64,
) -> bool {
    newest_assistant_message(messages).is_some_and(|message| {
        message.completed_at.is_none()
            && message.created_at > 0
            && now.saturating_sub(message.created_at) < OPEN_ASSISTANT_DEFER_MAX_MS
    })
}

/// The current attempt's declaration, once the session has no unfinished next-turn work.
/// A revived task shares its transcript and report history with earlier attempts, so the
/// shared declaration resolver fences both sources on started_at (or time_created).
pub fn run_declaration_block(
    task: &ManagerTaskRecord,
    messages: &[CanonicalMessage],
) -> Option<String> {
    let state = parse_llm_runner_run_state(task);
    run_declaration_block_with_state(task, &state, messages)
}

pub(crate) fn run_declaration_block_with_state(
    task: &ManagerTaskRecord,
    state: &crate::llm_runner_consumer::LlmRunnerRunState,
    messages: &[CanonicalMessage],
) -> Option<String> {
    if state.has_pending_delivery(true)
        || !crate::finalization_contract::mason_declaration_ready_with_state(state)
    {
        return None;
    }
    crate::finalization_contract::mason_delivery_for_task_since_with_state(
        task,
        state,
        messages,
        i64::MIN,
    )
}

/// The current run's declaration block without the pending-delivery fence. Callers
/// apply their own delivery check first: [`run_declaration_block`] checks
/// `has_pending_delivery`, and the Broca terminal backstop checks
/// [`LlmRunnerRunState::holds_completed_run`] after Broca reports the run completed.
pub fn latest_run_declaration_block(
    task: &ManagerTaskRecord,
    messages: &[CanonicalMessage],
) -> Option<String> {
    crate::finalization_contract::mason_delivery_for_task(task, messages)
}

pub fn unconditional_completion_sweep_skip_reason(
    task: &ManagerTaskRecord,
    messages: &[CanonicalMessage],
    now: i64,
    pending_tool_current_host_boot: bool,
) -> Option<&'static str> {
    if run_declaration_block(task, messages).is_none() {
        return Some("declaration_missing");
    }
    // A stored terminal submit-tool report proves a finished turn even when
    // the transcript has no assistant message or completion timestamp.
    if crate::finalization_contract::mason_submission_finishes_turn(task) {
        return pending_tool_current_host_boot.then_some("actively_generating");
    }
    let Some(newest) = newest_assistant_message(messages) else {
        return Some("assistant_message_missing");
    };
    if newest.completed_at.is_some() {
        return None;
    }
    if pending_tool_current_host_boot {
        return Some("actively_generating");
    }
    let state = silent_stall_state(task.progress_json.as_deref());
    if dead_open_assistant_is_sustained(&state, messages, now) {
        return None;
    }
    if newest_assistant_is_open(messages, now) {
        Some("actively_generating")
    } else {
        // An old open timestamp alone is not a frozen-watermark proof. The existing dead-open
        // observer must first establish repeated stable reads before this pass may harvest it.
        Some("open_not_sustained")
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn pending_tool_busy(
    messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
    current_host_boot_observed_at: i64,
    now: i64,
) -> Option<PendingToolBusy> {
    let order = TranscriptOrder::new(messages);
    let (assistant_index, message) = messages
        .iter()
        .enumerate()
        .filter(|(_, message)| !message.is_compaction && message.role == "assistant")
        .max_by(|left, right| order.cmp(*left, *right))?;
    if message.created_at < current_host_boot_observed_at {
        return None;
    }
    let (pending_part_index, has_explicit_running_state) =
        message
            .parts
            .iter()
            .enumerate()
            .rev()
            .find_map(|(index, part)| match part {
                CanonicalPart::ToolCall { name, state, .. }
                    if !name.eq_ignore_ascii_case("notify")
                        && state.is_none_or(|state| !state.is_finished()) =>
                {
                    Some((index, state.is_some()))
                }
                _ => None,
            })?;
    let result_landed = if has_explicit_running_state {
        // OpenCode updates the same tool part from running to completed/error when its matching
        // result lands. A result for a parallel sibling must not clear this still-running part.
        false
    } else {
        message
            .parts
            .iter()
            .skip(pending_part_index.saturating_add(1))
            .any(|part| matches!(part, CanonicalPart::ToolResult { .. }))
            || messages.iter().enumerate().any(|(index, candidate)| {
                !candidate.is_compaction
                    && order
                        .cmp((index, candidate), (assistant_index, message))
                        .is_gt()
                    && candidate
                        .parts
                        .iter()
                        .any(|part| matches!(part, CanonicalPart::ToolResult { .. }))
            })
    };
    (!result_landed).then_some(PendingToolBusy {
        tool_age_ms: now.saturating_sub(message.created_at),
        reason: PendingToolBusyReason::CurrentHostBoot,
    })
}

/// A provider boundary is process-local and can be absent after a core restart even while a
/// durable task still points at that provider. An explicitly unfinished tool is positive busy
/// evidence even if its assistant generation ended or a provider registered during execution.
pub fn pending_tool_busy_without_provider_boundary(
    messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
    now: i64,
) -> Option<PendingToolBusy> {
    let message = newest_assistant_message(messages)?;
    let explicitly_unfinished = message.parts.iter().any(|part| {
        matches!(
            part,
            CanonicalPart::ToolCall {
                name,
                state: Some(state),
                ..
            } if !name.eq_ignore_ascii_case("notify") && !state.is_finished()
        )
    });
    explicitly_unfinished.then_some(PendingToolBusy {
        tool_age_ms: now.saturating_sub(message.created_at),
        reason: PendingToolBusyReason::ProviderBoundaryMissing,
    })
}
