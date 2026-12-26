//! The per-session CANDIDACY tracker + the PURE candidacy transitions
//! (the event fold and the completion-candidate decision). This is candidacy ONLY: it decides WHEN to run the gate, never WHAT
//! the gate answers (the answer is a fresh read, computed by `completion_gate`).
//!
//! Pure + unit-testable; the async `ManagerRuntime` holds these behind a mutex and wires
//! the host reads / tick around them.

use super::canonical::CanonicalEvent;
use super::repeated_calls::{RepeatedCalls, ReportedCall};
use super::session_status::CanonicalStatus;

/// A runner can report a new session as idle before it has taken the worker's first
/// prompt. An idle status this soon after the start says nothing about the work.
pub const FIRST_PROMPT_GRACE_MS: i64 = 5_000;

/// Why a session became a completion candidate. The Idle route (fast tick) vs the
/// SessionGone route (slow sweep) carry different re-check rules: a `SessionGone` candidate
/// has no live Idle status to show, so the pre-Complete re-check must accept it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateReason {
    /// The session is idle (the fast-tick / event route).
    Idle,
    /// The session vanished from the status sweep but has valid output.
    SessionGone,
}

/// The per-session candidacy state. NOT a signal fold (no `has_valid_output` etc.; those
/// are always a fresh read). Just enough to decide WHEN to gate.
#[derive(Debug, Clone)]
pub struct SessionCandidacy {
    /// Last streamed-activity timestamp (the busy signal; bumped by activity events
    /// AND by the slow sweep seeing an active status).
    pub last_activity_ms: i64,
    /// True only after a host event or status poll supplied positive activity evidence. A
    /// store-seeded candidate starts at `started_at`, but that synthetic timestamp is probe
    /// metadata rather than the activity-freshness overlay used by liveness consumers.
    pub has_observed_activity: bool,
    /// Latest canonical status, from events AND the slow status sweep.
    pub last_status: CanonicalStatus,
    /// How many status sweeps in a row haven't listed this session. Any status ends the
    /// row; see `ABSENT_SWEEPS_BEFORE_CHECK`.
    pub absent_sweeps: u32,
    /// The gate-eval once-guard: true while a gate eval is running for this
    /// session; cleared by the RAII guard on EVERY exit.
    pub gate_in_flight: bool,
    /// The ask-coupling guard: a task awaiting a parent answer is
    /// never a completion candidate.
    pub awaiting_parent: bool,
    /// The task's start time; events/messages before this are ignored.
    pub started_at: i64,
    /// The provider that owns this session's runner: the tick gates against it.
    pub owner_provider_id: String,
    /// The execution directory the host must use when probing this session's status map. OpenCode's
    /// busy map is directory-scoped for worktree sessions, so caching it here keeps the poll hot path
    /// store-free while still letting worktree sessions read the right scope.
    pub session_directory: Option<String>,
    /// Stall watchdog: when the gate first returned a Wait* (idle but not completable:
    /// "soft-gated"), epoch-ms. While set, the session is NOT re-gated (only ACTIVITY can
    /// change a Wait outcome, and activity clears this), so a stuck task is not re-read
    /// every fast tick. The slow sweep drives the nudge→terminalize ladder off this.
    pub soft_gate_since: Option<i64>,
    /// The Wait reason that soft-gated the task (the nudge soft-gate type + terminal reason).
    pub soft_gate_reason: Option<String>,
    /// The newest post-start transcript timestamp observed at the LAST gate eval that soft-gated
    /// this session. The stall ladder re-gates and reads a FRESH transcript; if that read shows a
    /// NEWER message (progress the clearing activity/turn event was MISSED for: a restart, a
    /// hidden-reasoning provider) OR a CHANGED wait reason, the soft-gate timer + nudge attempts are
    /// RESET (the task made recent progress → it is not the same stall). `0` = none recorded yet.
    pub soft_gate_watermark_ms: i64,
    /// The fallback order component of the soft-gate watermark. When stable message ids
    /// cannot establish order, this distinguishes newer messages created in the same
    /// millisecond. Without an order token the fallback compares timestamps only.
    pub soft_gate_watermark_seq: Option<super::canonical::MessageOrder>,
    /// Stable native message id for the watermark; timestamp and order remain the fallback
    /// when a later transcript no longer contains the saved message.
    pub soft_gate_watermark_mid: Option<String>,
    /// Stall watchdog: continuation nudges sent so far (capped at MAX_STALL_NUDGE_ATTEMPTS).
    pub stall_nudge_attempts: u32,
    /// When the newest of those nudges was sent. It says something only while
    /// `stall_nudge_attempts` isn't zero.
    pub stall_nudged_at: Option<i64>,
    /// When the ladder first wanted to nudge and couldn't: the send failed, or an older prompt held
    /// it back. A nudge that is sent clears it.
    pub stall_nudge_blocked_at: Option<i64>,
    /// Finalization-contract nudges sent so far (the mason commit+clean-worktree / athena-junior
    /// council-result enforcement). SEPARATE from the stall budget: the contract ladder
    /// terminalizes on attempt exhaustion (`output_contract_missing`), not the stall time
    /// ceiling. Survives activity (a nudged worker's reply is activity: resetting here would
    /// unbound the ladder); resets only with a fresh candidacy or the gate's explicit
    /// active-children re-arm.
    pub contract_nudge_attempts: u32,
    /// The contract-failure nudge text computed by the gate when it soft-gated the session under a
    /// `contract:` reason: the failure details (dirty paths, expected sha, pending member ids)
    /// live here so the sweep ladder does not recompute the git/store reads to build the message.
    pub contract_nudge_text: Option<String>,
    /// The most recent contract refusal as `kind: detail`. Unlike the nudge text it is not
    /// cleared by activity, so when the ladder gives up the terminal record can still say which
    /// check refused the task and why.
    pub contract_refusal: Option<String>,
    /// When the last contract nudge was sent (rate-limits the ladder: the active-children wait
    /// nudges without consuming the attempt budget, so the interval needs its own clock).
    pub contract_last_nudge_ms: Option<i64>,
    /// Error handling: a TERMINAL session error message (neither transient nor a deliberate stop) the
    /// runtime recorded from a `session_error` event; the slow sweep terminalizes the task.
    /// A transient error or a deliberate stop does NOT set this (the worker retries / cancel handles it).
    pub pending_error: Option<String>,
    /// The worker's newest tool call and how often in a row it made the same one. A
    /// worker that is stuck on one call is stopped by the sweep.
    pub repeated_calls: RepeatedCalls,
    /// First-seen timestamp of an unbroken run of status-poll READ ERRORS (provider
    /// unreadable). `None` while reads succeed; set on the first Err and cleared on any
    /// successful read. Anchors the bounded "provider unreadable" escalation so a task does not
    /// strand `running` forever holding its slot when its provider becomes permanently unreadable.
    pub first_read_error_ms: Option<i64>,
    /// First-seen timestamp of an unbroken run of GATE READ errors (transcript/todos fail while
    /// `session_status` still SUCCEEDS, so `first_read_error_ms` above keeps getting cleared and
    /// the provider-unreadable drain never matures). Cleared ONLY by a SUCCESSFUL gate read (not a
    /// status poll), so a session whose transcript is permanently unreadable is bounded-terminalized
    /// rather than retried forever holding its slot.
    pub gate_read_error_since: Option<i64>,
    /// Monotonic generation bumped by EVERY event that can change a completion DECISION input
    /// (activity, active status, compaction, tool call, turn-end, todo update). The gate captures
    /// it BEFORE its host reads and re-checks it UNCHANGED immediately before the running→completing
    /// claim: a decision made on a transcript/todos snapshot must NOT win if completion-affecting
    /// state moved between the read and the claim (an idle→active→idle flip, or a todo that went
    /// incomplete: neither of which the point-in-time `last_status.is_idle()` check can see, and
    /// `TurnEnded`/`TodoUpdated` do not even touch `last_activity_ms`). Prevents a stale-decision
    /// false-completion that would snapshot + terminalize + abort a session with newer unresolved work.
    pub completion_epoch: u64,
    /// The tool part the session's newest events are about, with the time its FIRST event
    /// arrived. A long-running tool (a bash running tests, say) keeps emitting updates of the
    /// same part while it runs, and each of those bumps `last_activity_ms`; this record keeps
    /// the start, so `work show` can say how long the call has been running instead of
    /// reporting the latest update as fresh activity.
    pub in_flight_tool: Option<InFlightTool>,
    /// Set when the last gate evaluation returned because a hold keeps the worker from
    /// completing. The fast tick waits for the stored hold inputs to change or for the
    /// next retry to come due. Completion-affecting events also clear the hold.
    pub held_gate: Option<HeldGate>,
}
crate::held_bytes!(SessionCandidacy {
    owner_provider_id,
    session_directory,
    soft_gate_reason,
    soft_gate_watermark_seq,
    soft_gate_watermark_mid,
    contract_nudge_text,
    contract_refusal,
    pending_error,
    repeated_calls,
    in_flight_tool
});

/// What a held gate evaluation saw: the hold token of the session's task and, when the
/// hold names one, the time it falls due.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldGate {
    /// The store's hold token for the session's task when the evaluation started.
    pub token: [u8; 32],
    /// When the hold's retry falls due, if that is still ahead.
    pub due_at: Option<i64>,
}

impl HeldGate {
    /// Whether the evaluation may now give another answer: the hold fell due, or the
    /// session's task now has a different hold token (`None` when it could not be read).
    pub fn may_have_changed(&self, token: Option<[u8; 32]>, now: i64) -> bool {
        self.due_at.is_some_and(|at| now >= at) || token != Some(self.token)
    }
}

/// One tool call as seen through its stream of `ToolCall` events.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InFlightTool {
    /// The host's part id, when the adapter supplies one. Updates carrying the same id are
    /// the same physical call.
    pub part_id: Option<String>,
    pub name: String,
    /// When the first event for this call arrived.
    pub first_seen_ms: i64,
    /// False after an explicit turn end or non-active status. Generic activity can
    /// describe tool execution and does not prove that the call finished.
    pub active: bool,
    /// The explicit closing event's arrival time. An inactive marker without this
    /// evidence must not override a fresh transcript showing an unfinished call.
    pub closed_at_ms: Option<i64>,
}
crate::held_bytes!(InFlightTool { part_id, name });

impl SessionCandidacy {
    /// The tool call the session is currently inside, as `(name, first_seen_ms)`, or `None`
    /// when the newest event was not a tool update.
    pub fn running_tool(&self) -> Option<(&str, i64)> {
        self.in_flight_tool
            .as_ref()
            .filter(|tool| tool.active)
            .map(|tool| (tool.name.as_str(), tool.first_seen_ms))
    }

    /// A freshly-launched session: status Active, no deferral, not awaiting.
    pub fn new(
        started_at: i64,
        owner_provider_id: String,
        session_directory: Option<String>,
    ) -> Self {
        Self {
            last_activity_ms: started_at,
            has_observed_activity: false,
            last_status: CanonicalStatus::Active,
            absent_sweeps: 0,
            gate_in_flight: false,
            awaiting_parent: false,
            started_at,
            owner_provider_id,
            session_directory,
            soft_gate_since: None,
            soft_gate_reason: None,
            soft_gate_watermark_ms: 0,
            soft_gate_watermark_seq: None,
            soft_gate_watermark_mid: None,
            stall_nudge_attempts: 0,
            stall_nudged_at: None,
            stall_nudge_blocked_at: None,
            contract_nudge_attempts: 0,
            contract_nudge_text: None,
            contract_refusal: None,
            contract_last_nudge_ms: None,
            pending_error: None,
            repeated_calls: RepeatedCalls::default(),
            first_read_error_ms: None,
            gate_read_error_since: None,
            completion_epoch: 0,
            in_flight_tool: None,
            held_gate: None,
        }
    }

    /// Start the stall ladder anew: what it did about the last standstill says nothing any more.
    pub fn reset_stall_nudges(&mut self) {
        self.stall_nudge_attempts = 0;
        self.stall_nudge_blocked_at = None;
    }

    /// Whether the session is idle, and late enough for that to be about its work.
    fn rests_after_work(&self, now: i64) -> bool {
        self.last_status.is_idle() && now.saturating_sub(self.started_at) >= FIRST_PROMPT_GRACE_MS
    }
}

/// Invalidate the STASHED contract nudge text on activity: the next gate eval recomputes the
/// failure fresh if the contract still fails. The ATTEMPT budget and the interval clock survive
/// on purpose: every nudge makes the worker reply, and a reply IS activity: resetting the
/// budget here would let a worker that keeps re-emitting a still-invalid contract loop nudges
/// forever (each reply refilling the budget the cap exists to bound). The budget resets only
/// with a fresh candidacy (a new run / follow-up re-seeds it at zero) or the gate's explicit
/// active-children non-counting re-arm.
fn clear_contract_ladder(c: &mut SessionCandidacy) {
    c.contract_nudge_text = None;
}

/// An explicit end-of-turn or non-active status closes the current tool observation.
fn leave_in_flight_tool(c: &mut SessionCandidacy, now: i64) {
    if let Some(tool) = c.in_flight_tool.as_mut() {
        tool.active = false;
        tool.closed_at_ms = Some(now);
    }
}

/// Fold one tool update into the in-flight record. An update of the call already on record
/// keeps that call's start time; anything else is a new call starting now.
fn note_tool_update(c: &mut SessionCandidacy, name: &str, part_id: Option<&str>, now: i64) {
    let same_call =
        c.in_flight_tool
            .as_ref()
            .is_some_and(|tool| match (part_id, tool.part_id.as_deref()) {
                (Some(id), Some(known)) => id == known,
                // Without part ids, consecutive updates of one tool name with nothing in between
                // are the same call: a model step always separates two calls.
                (None, None) => tool.active && tool.name == name,
                _ => false,
            });
    if same_call {
        let tool = c.in_flight_tool.as_mut().expect("checked above");
        tool.active = true;
        tool.closed_at_ms = None;
        tool.name = name.to_string();
        return;
    }
    c.in_flight_tool = Some(InFlightTool {
        part_id: part_id.map(str::to_string),
        name: name.to_string(),
        first_seen_ms: now,
        active: true,
        closed_at_ms: None,
    });
}

/// Apply a canonical event to the candidacy tracker (CANDIDACY
/// only). Events NEVER set completion signals. `SessionError` is intentionally a no-op
/// here: error/retry/terminalize is a separate concern (the runtime's error path), not a
/// completion-candidacy transition.
pub fn apply_event_to_candidacy(c: &mut SessionCandidacy, event: &CanonicalEvent, now: i64) {
    // Bump the completion generation for ANY event that can change a completion-decision input, so a
    // gate decision computed on an earlier snapshot cannot win the claim if state moved underneath
    // it (the stale-decision guard). SessionError / SessionDeleted are NOT decision inputs (they
    // route through the error/cancel paths, not completion), so they do not bump.
    if matches!(
        event,
        CanonicalEvent::SessionActivity { .. }
            | CanonicalEvent::SessionCompacted { .. }
            | CanonicalEvent::TurnEnded { .. }
            | CanonicalEvent::TodoUpdated { .. }
            | CanonicalEvent::ToolCall { .. }
    ) {
        c.completion_epoch = c.completion_epoch.wrapping_add(1);
    }
    // A status event bumps ONLY when it is an ACTIVE status (a resume): an idle status is the
    // completion signal itself, not a change that should invalidate a concurrent gate decision.
    if let CanonicalEvent::SessionStatus { status, .. } = event {
        if status.is_active() {
            c.completion_epoch = c.completion_epoch.wrapping_add(1);
        }
    }
    match event {
        CanonicalEvent::SessionActivity { .. } => {
            // Activity means the session is working: bump the clock and go Active. Also
            // clear any soft-gate: new activity can change a Wait* gate outcome, so
            // the session becomes re-gateable, and the stall ladder resets.
            c.last_activity_ms = now;
            c.has_observed_activity = true;
            c.last_status = CanonicalStatus::Active;
            c.soft_gate_since = None;
            c.held_gate = None;
            c.soft_gate_reason = None;
            c.reset_stall_nudges();
            clear_contract_ladder(c);
            // Broca emits activity for status and tool-batch progress as well as
            // model output. Only explicit closing evidence can end a tool wait.
            // CLEAR the gate-read-error anchor: streamed activity is positive liveness evidence, so a
            // task that anchored a transcript-read error WHILE IDLE and has since RESUMED must not be
            // terminalized as `gate_unreadable` off that stale anchor (drain_unreadable_providers
            // measures from it). If the transcript is still unreadable, the next failed gate read
            // re-anchors fresh: symmetric with first_read_error_ms clearing on a successful poll.
            c.gate_read_error_since = None;
            // Activity also clears the awaiting-parent candidacy CACHE: a child that resumed
            // (the parent answered, or it kept working) must become a candidate again. The
            // flag only excludes the session from candidacy; the gate's fresh ask-store read
            // is still the authority. Without this clear, the flag is set once when a gate sees
            // an active ask and is ONLY cleared inside a gate eval, which never runs while the
            // session is excluded → the session deadlocks out of candidacy after the answer.
            c.awaiting_parent = false;
        }
        CanonicalEvent::SessionStatus { status, .. } => {
            c.last_status = *status;
            if status.is_active() {
                c.last_activity_ms = now;
                c.has_observed_activity = true;
                // An active status is also activity → clear the awaiting-parent cache (above).
                c.awaiting_parent = false;
                // ...and CLEAR any soft-gate (mirroring the SessionActivity event + the status
                // POLL's active branch): a resume seen via a status EVENT (not a poll) must make
                // the session re-gateable + reset the stall ladder, else a status-event-resumed
                // task stays excluded from candidacy yet eligible for the stall ladder.
                c.soft_gate_since = None;
                c.held_gate = None;
                c.soft_gate_reason = None;
                c.reset_stall_nudges();
                clear_contract_ladder(c);
                // Clear the gate-read-error anchor (see SessionActivity): an active-status resume is
                // positive liveness, so a stale idle-time read anchor must not later kill it.
                c.gate_read_error_since = None;
            }
            if !status.is_active() {
                leave_in_flight_tool(c, now);
            }
        }
        CanonicalEvent::SessionCompacted { .. } => {
            // Compaction is WORK, not idle: the false-completion guard. It is ACTIVITY, so
            // it must CLEAR the soft-gate + reset the stall ladder exactly like SessionActivity and
            // the active-status branch: a task that is actively compacting must NOT stay eligible
            // for a stale stall nudge / terminalization off a soft-gate set before the compaction.
            c.last_status = CanonicalStatus::Active;
            c.last_activity_ms = now;
            c.has_observed_activity = true;
            c.soft_gate_since = None;
            c.held_gate = None;
            c.soft_gate_reason = None;
            c.reset_stall_nudges();
            clear_contract_ladder(c);
            c.awaiting_parent = false;
            // Compaction is active work → clear the gate-read-error anchor (see SessionActivity).
            c.gate_read_error_since = None;
        }
        // TurnEnded: the authoritative idle signal is the status event and `saw_turn_end`
        // is a fresh-read fold (never this event): BUT a new terminal stop can flip a
        // `missing_assistant_stop` Wait* outcome, so it must RE-ARM the soft-gate:
        // otherwise a now-completable task stays soft-gated and is never re-gated.
        CanonicalEvent::TurnEnded { .. } => {
            c.soft_gate_since = None;
            c.held_gate = None;
            c.soft_gate_reason = None;
            c.reset_stall_nudges();
            // A fresh turn-end is the worker RESPONDING to a contract nudge (a re-emitted result
            // block): the nudge text is stale, but the ATTEMPT budget is intentionally NOT reset
            // here: TurnEnded is not evidence of progress on the contract itself (an unchanged
            // failing contract would otherwise nudge forever, each reply resetting the budget).
            // Only real ACTIVITY (a working session) resets attempts via clear_contract_ladder.
            c.contract_nudge_text = None;
            leave_in_flight_tool(c, now);
        }
        // A todo change can flip an `incomplete_todos` Wait* outcome, so it likewise
        // RE-ARMS the soft-gate: the tick re-scans and the gate reads todos fresh.
        CanonicalEvent::TodoUpdated { .. } => {
            c.soft_gate_since = None;
            c.held_gate = None;
            c.soft_gate_reason = None;
            c.reset_stall_nudges();
            c.contract_nudge_text = None;
        }
        // A tool call is activity, and it may be one more of the same call.
        CanonicalEvent::ToolCall {
            name,
            input,
            message_id,
            part_id,
            ..
        } => {
            // A tool call is activity (clears soft-gate, bumps the clock).
            c.last_activity_ms = now;
            c.has_observed_activity = true;
            c.last_status = CanonicalStatus::Active;
            c.soft_gate_since = None;
            c.held_gate = None;
            c.soft_gate_reason = None;
            c.reset_stall_nudges();
            clear_contract_ladder(c);
            // A tool call is unambiguous live work → clear the gate-read-error anchor (see
            // SessionActivity): an active task is never a completion candidate, so its transcript is
            // never re-read to clear the anchor; without this a stale idle-time anchor matures to a
            // false gate_unreadable kill while the task runs.
            c.gate_read_error_since = None;
            note_tool_update(c, name, part_id.as_deref(), now);
            c.repeated_calls.report(ReportedCall {
                tool: name,
                arguments: input,
                message_id: message_id.as_deref(),
                part_id: part_id.as_deref(),
                at_ms: now,
            });
            if c.repeated_calls.stuck().is_some() {
                // The sweep will stop this worker. A completion decision that was
                // taken before must not win against that.
                c.completion_epoch = c.completion_epoch.wrapping_add(1);
            }
        }
        // Error handling: classify a session error. A TRANSIENT connection error or an
        // error of a deliberate stop is NOT terminal here (the worker auto-retries / the
        // cancel owns the stop); only a real terminal error sets pending_error for the sweep to
        // terminalize.
        CanonicalEvent::SessionError { name, message, .. } => {
            let transient = super::error_classifier::is_transient_connection_error(name, message);
            let stopped = super::error_classifier::is_deliberate_stop(name, message);
            if !transient && !stopped {
                c.pending_error = Some(if message.is_empty() {
                    name.clone()
                } else {
                    message.clone()
                });
                // A terminal error is a completion-decision input: bump the generation so a gate
                // decision IN FLIGHT (taken before this error) cannot win the claim and complete a
                // now-failed task. is_completion_candidate also excludes it from the
                // fast tick, and the final claim guard re-checks the flag; this bump closes the
                // window where the gate ALREADY read its transcript before the error arrived.
                c.completion_epoch = c.completion_epoch.wrapping_add(1);
            }
        }
        // SessionDeleted is a lifecycle signal handled by the manager (cancel cascade), not
        // a candidacy fold: it never reaches a tracked candidacy entry's fold meaningfully.
        CanonicalEvent::SessionDeleted { .. } => {}
    }
}

/// Whether a session is a completion CANDIDATE via the Idle route (the fast tick):
/// idle after its first prompt had time to arrive AND not awaiting-parent AND no in-flight gate. The SessionGone route
/// is decided by the slow sweep, not here.
pub fn is_completion_candidate(c: &SessionCandidacy, now: i64) -> bool {
    !c.gate_in_flight
        && !c.awaiting_parent
        && c.rests_after_work(now)
        // A soft-gated session (gate already returned Wait*) is NOT re-gated until activity
        // clears the soft-gate: re-reading every tick cannot change a Wait outcome.
        && c.soft_gate_since.is_none()
        // A session with a TERMINAL FAILURE pending (a non-transient session_error, or a tripped
        // circuit breaker) is NOT a completion candidate: the slow drain
        // (drain_pending_errors / drain_tripped_breakers) will terminalize it as FAILED. Without
        // this, a fast gate tick could see it idle-with-output and COMPLETE it first, turning a
        // failed / death-looping session into `completed` (the drain then no-ops on the terminal
        // row). Excluding it here defers to the failure drain.
        && c.pending_error.is_none()
        && c.repeated_calls.stuck().is_none()
}

#[cfg(test)]
mod tests {
    use super::super::repeated_calls::STUCK_AFTER;
    use super::*;
    use crate::manager::session_status::TerminalKind;

    fn idle_status(session: &str) -> CanonicalEvent {
        CanonicalEvent::SessionStatus {
            session_id: session.into(),
            status: CanonicalStatus::Idle,
        }
    }
    fn activity(session: &str) -> CanonicalEvent {
        CanonicalEvent::SessionActivity {
            session_id: session.into(),
        }
    }

    #[test]
    fn contract_nudge_budget_survives_activity_but_the_stashed_text_does_not() {
        // The unbounded-loop guard: a nudged worker's reply is ACTIVITY, so if activity reset the
        // attempt budget, a worker that keeps re-emitting a still-invalid contract would be nudged
        // forever (each reply refilling the budget). Activity may only invalidate the stashed
        // nudge text (recomputed fresh by the next gate eval).
        let mut c = SessionCandidacy::new(1000, "prov".into(), None);
        c.contract_nudge_attempts = 2;
        c.contract_nudge_text = Some("commit your work".into());
        c.contract_last_nudge_ms = Some(5_000);
        apply_event_to_candidacy(&mut c, &activity("s"), 6_000);
        assert_eq!(c.contract_nudge_attempts, 2, "budget survives activity");
        assert_eq!(c.contract_nudge_text, None, "stale text invalidated");
        assert_eq!(
            c.contract_last_nudge_ms,
            Some(5_000),
            "interval clock survives"
        );
        // Same for a tool call and a compaction (both are activity-class events).
        c.contract_nudge_text = Some("again".into());
        apply_event_to_candidacy(
            &mut c,
            &CanonicalEvent::ToolCall {
                session_id: "s".into(),
                name: "bash".into(),
                input: serde_json::json!({}),
                message_id: None,
                part_id: None,
            },
            7_000,
        );
        assert_eq!(c.contract_nudge_attempts, 2);
        assert_eq!(c.contract_nudge_text, None);
    }

    #[test]
    fn completion_epoch_bumps_on_decision_affecting_events_only() {
        let mut c = SessionCandidacy::new(1000, "prov".into(), None);
        let e0 = c.completion_epoch;
        // An idle status is the completion signal itself: must NOT bump (else it would invalidate
        // the very decision it triggers).
        apply_event_to_candidacy(&mut c, &idle_status("s"), 2000);
        assert_eq!(c.completion_epoch, e0, "idle status does not bump");
        // A resume (active status), activity, compaction, tool-call, turn-end, todo-update each bump:
        // these change a completion-decision input, so a gate decision taken before them is stale.
        apply_event_to_candidacy(&mut c, &activity("s"), 2100);
        assert_eq!(c.completion_epoch, e0 + 1, "activity bumps");
        apply_event_to_candidacy(
            &mut c,
            &CanonicalEvent::TurnEnded {
                session_id: "s".into(),
                stop_reason: crate::manager::canonical::StopReason::Stop,
            },
            2200,
        );
        assert_eq!(
            c.completion_epoch,
            e0 + 2,
            "turn-end bumps (todos/stop can flip a Wait*)"
        );
        apply_event_to_candidacy(
            &mut c,
            &CanonicalEvent::TodoUpdated {
                session_id: "s".into(),
            },
            2300,
        );
        assert_eq!(
            c.completion_epoch,
            e0 + 3,
            "todo-update bumps (a todo can go incomplete)"
        );
        apply_event_to_candidacy(
            &mut c,
            &CanonicalEvent::SessionStatus {
                session_id: "s".into(),
                status: CanonicalStatus::Active,
            },
            2400,
        );
        assert_eq!(c.completion_epoch, e0 + 4, "active status (resume) bumps");
        // A TERMINAL session error bumps: an in-flight gate decision must not complete a now-failed
        // task before the failure drain terminalizes it.
        apply_event_to_candidacy(
            &mut c,
            &CanonicalEvent::SessionError {
                session_id: "s".into(),
                name: "boom".into(),
                message: "fatal".into(),
            },
            2500,
        );
        assert_eq!(c.completion_epoch, e0 + 5, "terminal session-error bumps");
        assert!(
            c.pending_error.is_some(),
            "terminal error sets pending_error"
        );
        // A TRANSIENT connection error does NOT set pending_error and does NOT bump (the worker retries).
        let mut c2 = SessionCandidacy::new(1000, "prov".into(), None);
        let b = c2.completion_epoch;
        apply_event_to_candidacy(
            &mut c2,
            &CanonicalEvent::SessionError {
                session_id: "s".into(),
                name: "ECONNRESET".into(),
                message: "connection reset".into(),
            },
            2600,
        );
        assert_eq!(c2.completion_epoch, b, "transient error does not bump");
        assert!(
            c2.pending_error.is_none(),
            "transient error is not terminal"
        );
    }

    #[test]
    fn fresh_candidacy_is_active_and_not_a_candidate() {
        let c = SessionCandidacy::new(1000, "prov".into(), None);
        assert!(c.last_status.is_active());
        assert!(!c.has_observed_activity);
        assert!(!is_completion_candidate(&c, 1000));
    }

    #[test]
    fn a_soft_gated_session_is_not_a_candidate_until_activity_clears_it() {
        let now = 1000 + FIRST_PROMPT_GRACE_MS;
        let mut c = SessionCandidacy::new(1000, "prov".into(), None);
        apply_event_to_candidacy(&mut c, &idle_status("s"), now);
        assert!(
            is_completion_candidate(&c, now),
            "an idle session is a candidate"
        );
        // The gate soft-gated it (Wait*): no longer re-gated every tick.
        c.soft_gate_since = Some(now);
        c.soft_gate_reason = Some("incomplete_todos".into());
        c.stall_nudge_attempts = 1;
        c.stall_nudge_blocked_at = Some(now);
        assert!(
            !is_completion_candidate(&c, now),
            "soft-gated → not re-gated"
        );
        // Activity clears the soft-gate AND resets the stall ladder.
        apply_event_to_candidacy(&mut c, &activity("s"), now + 100);
        assert_eq!(c.soft_gate_since, None);
        assert_eq!(
            c.stall_nudge_attempts, 0,
            "activity resets the stall ladder"
        );
        assert_eq!(c.stall_nudge_blocked_at, None);
        // Now idle again → re-gateable.
        apply_event_to_candidacy(&mut c, &idle_status("s"), now + 200);
        assert!(is_completion_candidate(&c, now + 200));
    }

    #[test]
    fn a_worker_stuck_on_one_call_is_active_and_never_completes() {
        let mut c = SessionCandidacy::new(1000, "prov".into(), None);
        let call = |turn: u32| CanonicalEvent::ToolCall {
            session_id: "s".into(),
            name: "read".into(),
            input: serde_json::json!({ "filePath": "/src/same.ts" }),
            message_id: Some(format!("msg_{turn}")),
            part_id: Some(format!("prt_{turn}")),
        };
        for turn in 1..STUCK_AFTER {
            apply_event_to_candidacy(&mut c, &call(turn), 2_000 + i64::from(turn) * 3_000);
        }
        assert!(c.last_status.is_active(), "a tool call is activity");
        assert!(c.repeated_calls.stuck().is_none());
        let epoch = c.completion_epoch;
        apply_event_to_candidacy(&mut c, &call(STUCK_AFTER), 70_000);
        assert!(c.repeated_calls.stuck().is_some());
        // Whatever was decided about this worker before is out of date.
        assert_ne!(c.completion_epoch, epoch);
        apply_event_to_candidacy(&mut c, &idle_status("s"), 80_000);
        assert!(!is_completion_candidate(&c, 80_000));
    }

    #[test]
    fn a_terminal_session_error_sets_pending_error_but_a_transient_one_does_not() {
        let mut c = SessionCandidacy::new(1000, "prov".into(), None);
        // A transient connection error → NOT terminal (worker retries).
        apply_event_to_candidacy(
            &mut c,
            &CanonicalEvent::SessionError {
                session_id: "s".into(),
                name: "ProviderConnectionError".into(),
                message: "ECONNRESET".into(),
            },
            2000,
        );
        assert_eq!(c.pending_error, None, "transient error is not terminal");
        // A real terminal error → pending_error set for the sweep.
        apply_event_to_candidacy(
            &mut c,
            &CanonicalEvent::SessionError {
                session_id: "s".into(),
                name: "ModelNotFoundError".into(),
                message: "no such model: glm-5".into(),
            },
            2100,
        );
        assert_eq!(c.pending_error.as_deref(), Some("no such model: glm-5"));
    }

    #[test]
    fn an_idle_status_counts_once_the_first_prompt_had_time_to_arrive() {
        let start = 1_000;
        let mut c = SessionCandidacy::new(start, "prov".into(), None);
        apply_event_to_candidacy(&mut c, &idle_status("s"), start + 1);
        assert!(!is_completion_candidate(&c, start + 1));
        assert!(!is_completion_candidate(
            &c,
            start + FIRST_PROMPT_GRACE_MS - 1
        ));
        // Nothing has to report the same idle session again.
        assert!(is_completion_candidate(&c, start + FIRST_PROMPT_GRACE_MS));
        // The prompt arrived in the meantime.
        apply_event_to_candidacy(&mut c, &activity("s"), start + 2);
        assert!(c.has_observed_activity);
        assert!(!is_completion_candidate(&c, start + FIRST_PROMPT_GRACE_MS));
    }

    #[test]
    fn compaction_is_work_not_idle() {
        let mut c = SessionCandidacy::new(1000, "prov".into(), None);
        apply_event_to_candidacy(&mut c, &idle_status("s"), 1000 + FIRST_PROMPT_GRACE_MS);
        apply_event_to_candidacy(
            &mut c,
            &CanonicalEvent::SessionCompacted {
                session_id: "s".into(),
            },
            1000 + FIRST_PROMPT_GRACE_MS + 1,
        );
        assert!(
            c.last_status.is_active(),
            "compaction goes Active, not Idle"
        );
        assert!(!is_completion_candidate(
            &c,
            1000 + FIRST_PROMPT_GRACE_MS + 1
        ));
    }

    #[test]
    fn awaiting_parent_and_in_flight_block_candidacy() {
        let mut c = SessionCandidacy::new(1000, "prov".into(), None);
        apply_event_to_candidacy(&mut c, &idle_status("s"), 1000 + FIRST_PROMPT_GRACE_MS);
        let now = 1000 + FIRST_PROMPT_GRACE_MS;
        c.awaiting_parent = true;
        assert!(!is_completion_candidate(&c, now));
        c.awaiting_parent = false;
        c.gate_in_flight = true;
        assert!(!is_completion_candidate(&c, now));
    }

    #[test]
    fn activity_clears_the_awaiting_parent_cache_so_an_answered_child_re_gates() {
        // The deadlock fix: awaiting_parent excludes the session from candidacy and is cleared
        // only inside a gate eval (which never runs while excluded). Activity / an active status
        // must clear the cache so an answered (or still-working) child becomes a candidate again.
        let mut c = SessionCandidacy::new(1000, "prov".into(), None);
        apply_event_to_candidacy(&mut c, &idle_status("s"), 1000 + FIRST_PROMPT_GRACE_MS);
        let now = 1000 + FIRST_PROMPT_GRACE_MS;
        c.awaiting_parent = true;
        assert!(
            !is_completion_candidate(&c, now),
            "awaiting blocks candidacy"
        );
        // A SessionActivity event (the child resumed) clears the cache.
        apply_event_to_candidacy(
            &mut c,
            &CanonicalEvent::SessionActivity {
                session_id: "s".into(),
            },
            now + 1,
        );
        assert!(!c.awaiting_parent, "activity cleared the awaiting cache");
        // After it idles again it is a candidate (the gate's fresh ask read is the authority).
        apply_event_to_candidacy(&mut c, &idle_status("s"), now + 2 + FIRST_PROMPT_GRACE_MS);
        assert!(
            is_completion_candidate(&c, now + 2 + FIRST_PROMPT_GRACE_MS),
            "re-gateable after the answer"
        );
    }

    #[test]
    fn a_resume_to_active_after_idle_removes_candidacy() {
        let mut c = SessionCandidacy::new(1000, "prov".into(), None);
        apply_event_to_candidacy(&mut c, &idle_status("s"), 1000 + FIRST_PROMPT_GRACE_MS);
        assert!(is_completion_candidate(&c, 1000 + FIRST_PROMPT_GRACE_MS));
        // The non-monotonic resume: Idle → Active.
        apply_event_to_candidacy(
            &mut c,
            &CanonicalEvent::SessionStatus {
                session_id: "s".into(),
                status: CanonicalStatus::Active,
            },
            1000 + FIRST_PROMPT_GRACE_MS + 10,
        );
        assert!(!is_completion_candidate(
            &c,
            1000 + FIRST_PROMPT_GRACE_MS + 10
        ));
    }

    #[test]
    fn terminal_status_is_not_an_idle_candidate() {
        let mut c = SessionCandidacy::new(1000, "prov".into(), None);
        apply_event_to_candidacy(
            &mut c,
            &CanonicalEvent::SessionStatus {
                session_id: "s".into(),
                status: CanonicalStatus::Terminal {
                    kind: TerminalKind::Interrupted,
                },
            },
            1000 + FIRST_PROMPT_GRACE_MS,
        );
        assert!(!is_completion_candidate(&c, 1000 + FIRST_PROMPT_GRACE_MS));
    }

    fn tool_update(name: &str, part_id: Option<&str>) -> CanonicalEvent {
        CanonicalEvent::ToolCall {
            session_id: "s".into(),
            name: name.into(),
            input: serde_json::json!({"command": "bun test"}),
            message_id: Some("msg_1".into()),
            part_id: part_id.map(str::to_string),
        }
    }

    #[test]
    fn a_running_tool_keeps_its_start_while_its_updates_keep_arriving() {
        // A bash that runs for 71 minutes streams output updates of one part the whole time.
        // Each update is activity, but the call started at the first one.
        let start = 10_000;
        let mut c = SessionCandidacy::new(1_000, "prov".into(), None);
        apply_event_to_candidacy(&mut c, &tool_update("bash", Some("prt_1")), start);
        let late = start + 71 * 60_000;
        apply_event_to_candidacy(&mut c, &tool_update("bash", Some("prt_1")), late - 4_000);
        assert_eq!(
            c.last_activity_ms,
            late - 4_000,
            "updates are still activity"
        );
        assert_eq!(c.running_tool(), Some(("bash", start)));

        // A new part is a new call starting now.
        apply_event_to_candidacy(&mut c, &tool_update("read", Some("prt_2")), late);
        assert_eq!(c.running_tool(), Some(("read", late)));
    }

    #[test]
    fn generic_activity_keeps_the_tool_until_an_explicit_end() {
        let mut c = SessionCandidacy::new(1_000, "prov".into(), None);
        apply_event_to_candidacy(&mut c, &tool_update("bash", Some("prt_1")), 2_000);
        apply_event_to_candidacy(&mut c, &activity("s"), 3_000);
        assert_eq!(
            c.running_tool(),
            Some(("bash", 2_000)),
            "generic activity is not a tool result"
        );
        // A straggling update of the same part reports the original start, not a new one.
        apply_event_to_candidacy(&mut c, &tool_update("bash", Some("prt_1")), 4_000);
        assert_eq!(c.running_tool(), Some(("bash", 2_000)));
        apply_event_to_candidacy(&mut c, &idle_status("s"), 1_000 + FIRST_PROMPT_GRACE_MS + 1);
        assert_eq!(c.running_tool(), None, "an idle session runs no tool");

        // Without part ids, an explicit turn boundary distinguishes a new call.
        apply_event_to_candidacy(&mut c, &tool_update("bash", None), 7_000);
        apply_event_to_candidacy(&mut c, &tool_update("bash", None), 8_000);
        assert_eq!(c.running_tool(), Some(("bash", 7_000)));
        apply_event_to_candidacy(
            &mut c,
            &CanonicalEvent::TurnEnded {
                session_id: "s".into(),
                stop_reason: super::super::canonical::StopReason::Stop,
            },
            9_000,
        );
        apply_event_to_candidacy(&mut c, &tool_update("bash", None), 10_000);
        assert_eq!(c.running_tool(), Some(("bash", 10_000)));
    }
}
