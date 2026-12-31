use crate::board_notices;
use crate::clock::now_ms;
use crate::delivery::branch_commits_notice_line;
use crate::delivery::failure_notice_worktree_line;
use crate::delivery_snapshot::capture_delivery_snapshot;
use crate::llm_runner_consumer::service_items::route_outcome_for_terminal;
use crate::llm_runner_consumer::service_items::silent_provider_hang_duration_ms;
use crate::op_error::ManagerOpError;
use crate::routing_wire::RouteOutcome;
use crate::task_lifecycle::broca_provider_retry::broca_provider_retry;
use crate::task_lifecycle::broca_provider_retry::broca_retry_wait_with_state;
use crate::task_lifecycle::work_delivery_items::annotate_commitless_report_delivery;
use crate::task_lifecycle::work_delivery_items::annotate_completed_delivery_stray_dirty;
use crate::task_lifecycle::work_delivery_items::build_notify_payload_with_state;
use crate::task_lifecycle::work_delivery_items::newest_message_ms;
use crate::task_lifecycle::work_delivery_items::terminal_wake_recovery_advice;
use crate::task_lifecycle::work_delivery_items::GateEvalResult;
use crate::task_lifecycle::work_delivery_items::GateGuard;
use crate::task_lifecycle::work_delivery_items::TerminalTail;
use crate::task_lifecycle::work_launch_items::RunPromptLanding;
use crate::task_lifecycle::work_launch_items::REVIVAL_PROMPT_UNDELIVERED;
use crate::task_lifecycle::work_launch_items::TERMINAL_ABORT_DISPATCH_TIMEOUT_MS;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::clear_ask_read_error_gate;
use crate::task_lifecycle::work_prompt_items::git_probe_off_runtime;
use crate::task_lifecycle::work_prompt_items::is_terminal_state_token;
use crate::task_lifecycle::work_prompt_items::panic_cutpoint;
use crate::task_lifecycle::work_prompt_items::persisted_state_token;
use crate::task_lifecycle::work_prompt_items::prior_generation_has_complete_declaration;
use crate::task_lifecycle::work_prompt_items::AwaitingCheck;
use crate::task_lifecycle::work_prompt_items::CompletionFreshness;
use crate::task_lifecycle::work_prompt_items::ContractCheck;
use crate::task_lifecycle::work_prompt_items::NotifyDeliveryDecision;
use crate::task_lifecycle::work_prompt_items::SessionGoneConfirm;
use crate::task_lifecycle::work_prompt_items::TransitionResult;
use crate::task_lifecycle::work_prompt_items::PARENT_TERMINAL_SUPPRESSED;
use crate::task_lifecycle::work_recovery_items::broca_quota_record;
use crate::task_lifecycle::work_recovery_items::broca_quota_recovery_advice;
use crate::task_lifecycle::work_service::WorkService;
use crate::task_lifecycle::work_settlement_items::run_scoped_finalization_ids;
use crate::work_run_state::route_decision_id_for_task;
use crate::work_run_state::runs_on_llm_runner;
use crate::work_run_state::worker_substrate;
use crate::worker_liveness::completion_retry::RetryWhen;
use crate::worker_liveness::service_items::synthesized_commit_evidence_delivery;
use crate::worker_liveness::service_items::PendingToolIdleArm;
use crate::worker_liveness::worker_liveness_service_stalls::update_stall_soft_gate;
use crate::worker_run_limits::INITIAL_PROMPT_RECONCILE_DEADLINE_MS;
use crate::worker_run_limits::INITIAL_PROMPT_UNDELIVERED;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::effects::types::EffectIntent;
use prefrontal_core::effects::types::EffectStatus;
use prefrontal_core::effects::types::IntentOutcome;
use prefrontal_core::effects::EffectStore;
use prefrontal_core::manager::candidacy::apply_event_to_candidacy;
use prefrontal_core::manager::candidacy::CandidateReason;
use prefrontal_core::manager::candidacy::HeldGate;
use prefrontal_core::manager::canonical::CanonicalEvent;
use prefrontal_core::manager::completion_gate::compute_signals;
use prefrontal_core::manager::completion_gate::decide_completion;
use prefrontal_core::manager::completion_gate::latest_assistant_error;
use prefrontal_core::manager::completion_gate::saw_terminal_stop_strictly_after;
use prefrontal_core::manager::completion_gate::CompletionDecision;
use prefrontal_core::manager::completion_gate::CompletionSignals;
use prefrontal_core::manager::error_classifier::is_deliberate_stop;
use prefrontal_core::manager::error_classifier::is_transient_connection_error;
use prefrontal_core::manager::is_substrate_owner;
use prefrontal_core::manager::session_status::CanonicalStatus;
use prefrontal_core::manager::store::TaskCasOutcome;
use prefrontal_core::manager::store::TaskStateUpdate;
use prefrontal_core::manager::task_record::FinalizationIntentSpec;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_record::SnapshotTaskResultInput;
use prefrontal_core::manager::task_state::transition_token;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
#[cfg(any(test, feature = "test-support"))]
use std::sync::Mutex;
use std::time::Duration;

const AWAITED_WORK_GATE_RECHECK_MS: i64 = 15_000;

impl WorkService {
    /// `Some` when a hold keeps the idle session's worker from completing, holding the
    /// time the hold falls due when it names one: an owner or account pause, a refused
    /// send or account wait, a runner outage, or a scheduled provider or admission retry.
    fn gate_hold(&self, session_id: &str) -> Option<Option<i64>> {
        if self.worker_session_is_paused(session_id) {
            return Some(None);
        }
        let reading = self
            .worker_reads
            .by_session(&self.ctx.store, session_id)
            .ok()
            .flatten();
        if let Some(due_at) = reading
            .as_ref()
            .and_then(|r| self.worker_refused_send_due(&r.task, &r.state))
        {
            return Some(due_at);
        }
        if self.runner_outage_for_session(session_id) {
            return Some(None);
        }
        let reading = reading?;
        broca_retry_wait_with_state(&reading.task, &reading.state).map(Some)
    }

    fn park_awaited_work_gate(
        &self,
        task_id: &str,
        session_id: &str,
        decision_watermark: i64,
        gate_epoch: u64,
        token: [u8; 32],
    ) {
        let store = &self.ctx.store;
        if !matches!(
            store.worker_has_awaited_work_completion_hold(task_id, decision_watermark),
            Ok(true)
        ) {
            return;
        }
        // An open item or missing delivery must change stored state to clear. A
        // delivered result can also clear when the transcript advances, so retry
        // if the worker's activity event was missed.
        let due_at = (!matches!(
            store.awaited_work_is_open_or_undelivered(task_id, None),
            Ok(true)
        ))
        .then(|| now_ms() + AWAITED_WORK_GATE_RECHECK_MS);
        let mut map = crate::session_lock!(self.candidacy, Candidacy);
        if let Some(c) = map.get_mut(session_id) {
            if c.completion_epoch == gate_epoch {
                // Use the token from before the gate read its inputs. A write
                // racing the claim or the hold check still wakes the next tick.
                c.held_gate = Some(HeldGate { token, due_at });
            }
        }
    }

    /// Run the completion GATE for one candidate session: claim the once-guard,
    /// read transcript + todos FRESH, fold → `decide_completion`, and on `Complete` run
    /// the completion path. The guard is ALWAYS cleared
    /// on exit by the RAII `GateGuard`, so an error/timeout never strands the session.
    /// Returns the decision (or None if the guard was already held / session untracked).
    ///
    /// `reason` distinguishes the Idle route from the SessionGone route, which has no live Idle status to re-check.
    pub async fn run_gate_eval(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        provider_id: &str,
        reason: CandidateReason,
    ) -> Result<Option<GateEvalResult>, ManagerOpError> {
        panic_cutpoint("gate_eval", session_id);
        // Claim the once-guard + capture started_at under the candidacy lock, and CONSTRUCT the
        // RAII guard INSIDE the lock block: atomically with setting the flag, so there is no
        // window (not even a panic in a clone/lock-release) where gate_in_flight is set but the
        // guard that clears it does not yet exist (which would strand this session's gate forever).
        let (started_at, gate_epoch, _guard) = {
            let mut map = crate::session_lock!(self.candidacy, Candidacy);
            let Some(c) = map.get_mut(session_id) else {
                return Ok(None); // untracked (terminalized): nothing to gate.
            };
            if c.gate_in_flight {
                return Ok(None); // coalesced; the in-flight eval / next tick handles it.
            }
            c.gate_in_flight = true;
            let started_at = c.started_at;
            // Snapshot the completion generation BEFORE the host reads. If ANY completion-affecting
            // event lands between now and the running→completing claim, the epoch moves and the claim
            // is rejected (a stale decision must not win on a snapshot newer state has invalidated).
            let gate_epoch = c.completion_epoch;
            // RAII: clear gate_in_flight on EVERY exit from here (Ok/err/early-return/panic).
            let guard = GateGuard {
                candidacy: Arc::clone(&self.candidacy),
                session_id: session_id.to_string(),
            };
            (started_at, gate_epoch, guard)
        };
        // A hold (a pause, a refused send, a runner outage, a provider or admission retry)
        // keeps the worker from completing whatever its transcript says, and whether one
        // holds depends only on stored task state. Read the hold token before checking, so
        // a write that lands during the checks moves it: the fast tick then evaluates the
        // session again only once the token moves or the hold's retry falls due.
        let hold_token = self
            .ctx
            .store
            .task_gate_hold_token(session_id)
            .ok()
            .flatten();
        let hold = self.gate_hold(session_id);
        let now = now_ms();
        if let Some(c) = crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id) {
            c.held_gate = hold.and(hold_token).map(|token| HeldGate {
                token,
                due_at: hold.flatten().filter(|at| *at > now),
            });
        }
        if hold.is_some() {
            return Ok(None);
        }

        // 0. AWAITING-PARENT short-circuit BEFORE the expensive host reads: a task blocked
        //    on a parent answer is not completable, so skip the transcript+todos host calls
        //    (cheap local ask-store read instead) and MARK the candidacy so the fast tick
        //    excludes it until activity clears the flag (otherwise it hot-loops both host
        //    reads every tick). An ask-store read ERROR fails CLOSED: do not complete a task
        //    that might be blocked.
        Box::pin(self.refresh_permission_wait_for_session(session_id)).await;
        match self.session_awaiting_parent(session_id) {
            AwaitingCheck::Awaiting => {
                // On the SessionGone route, an awaiting-parent session that has VANISHED is a
                // dead child blocking on an answer that can never be consumed: it would be
                // renudged forever + leak its slot (the stall ladder also skips awaiting tasks).
                // A definitive session_exists confirm decides: truly gone → terminalize as a
                // crash (wakes the parent failed). On the Idle route (the session is live), the
                // awaiting block stands.
                if reason == CandidateReason::SessionGone {
                    if let SessionGoneConfirm::Gone = self
                        .confirm_session_gone(ports, session_id, provider_id)
                        .await
                    {
                        self.fail_crashed(ports, session_id).await;
                        return Ok(Some(GateEvalResult {
                            decision: CompletionDecision::WaitNoOutput,
                            completed: true,
                            silent_hang_duration_ms: None,
                            blocked: false,
                        }));
                    }
                }
                if let Some(c) = crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id)
                {
                    c.awaiting_parent = true;
                    clear_ask_read_error_gate(c); // the ask store WAS readable → clear the blip gate
                }
                return Ok(Some(GateEvalResult {
                    decision: CompletionDecision::WaitMissingStop,
                    completed: false,
                    silent_hang_duration_ms: None,
                    blocked: true,
                }));
            }
            AwaitingCheck::Unknown => {
                // Could not read the ask store → fail closed (do NOT complete a maybe-blocked
                // task). SOFT-GATE under a dedicated reason so the fast tick stops re-selecting an
                // idle mature candidate every tick (a CPU/store hot-loop): mirroring the
                // gate-read-error anchor. A successful poll clears it (self-heals a transient blip);
                // it does NOT feed the unreadable-provider terminalize (an ask-store blip is not a
                // provider outage and must never kill a live session).
                if let Some(c) = crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id)
                {
                    if c.soft_gate_since.is_none() {
                        c.soft_gate_since = Some(now_ms());
                        c.soft_gate_reason = Some("ask_read_error".to_string());
                    }
                }
                return Ok(Some(GateEvalResult {
                    decision: CompletionDecision::WaitMissingStop,
                    completed: false,
                    silent_hang_duration_ms: None,
                    blocked: true,
                }));
            }
            AwaitingCheck::NotAwaiting => {
                if let Some(c) = crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id)
                {
                    c.awaiting_parent = false;
                    clear_ask_read_error_gate(c); // the ask store WAS readable → clear the blip gate
                }
            }
        }

        // FRESH reads (never an event fold), bounded by the host CALL_TIMEOUT. A CHANNEL-OPEN
        // failure is itself a gate-read failure: anchor + soft-gate it the SAME way as a
        // transcript/todos read error below (else an idle candidate on a dead provider hot-loops the
        // fast tick: it would re-select + re-spawn a failing eval every tick, wasting permits, with
        // no escalation, exactly the hole poll_one_session already anchors). Without this the `?`
        // early-returns before the read-error anchoring further down.
        let messages = if let Ok(Some(reading)) =
            self.worker_reads.by_session(&self.ctx.store, session_id)
        {
            let task = &reading.task;
            let substrate = worker_substrate(task);
            let Some(substrate) = substrate else {
                return Ok(None);
            };
            // A steer still owns the turn while its run is live, or while core is still
            // delivering it. One admitted into a Broca run that has since ended can no
            // longer land and is followed read-only, so it must not keep the gate from
            // ever evaluating this worker.
            let state = &reading.state;
            let steer_holds = if substrate.is_llm_runner() && state.active_run_id.is_none() {
                state.steer_delivery_continues()
            } else {
                !state.pending_steers.is_empty()
            };
            if steer_holds {
                return Ok(None);
            }
            // Broca's transcript comes from the substrate, never a host channel.
            let read =
                Box::pin(self.llm_runner_transcript_for_task(task, session_id, "completion_gate"))
                    .await;
            match read {
                Ok(messages) => messages,
                Err(e) => {
                    let now = now_ms();
                    if let Some(c) =
                        crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id)
                    {
                        c.gate_read_error_since.get_or_insert(now);
                        if c.soft_gate_since.is_none() {
                            c.soft_gate_since = Some(now);
                            c.soft_gate_reason = Some("gate_read_error".to_string());
                        }
                    }
                    return Err(e);
                }
            }
        } else {
            return Ok(None);
        };
        // A SUCCESSFUL gate read clears the gate-read-error anchor + its soft-gate (the reads are
        // healthy again). This is the ONLY clearer of gate_read_error_since (a status poll must
        // not clear it: else status-ok-but-transcript-fails would never escalate).
        {
            let mut map = crate::session_lock!(self.candidacy, Candidacy);
            if let Some(c) = map.get_mut(session_id) {
                c.gate_read_error_since = None;
                self.clear_broca_read_failure_if_readable(session_id, c);
                if c.soft_gate_reason.as_deref() == Some("gate_read_error") {
                    c.soft_gate_since = None;
                    c.soft_gate_reason = None;
                }
            }
        }
        let silent_hang_duration_ms = silent_provider_hang_duration_ms(&messages);
        if self.pending_tool_suppresses_arm(
            session_id,
            provider_id,
            &messages,
            PendingToolIdleArm::SilentStallProbe,
            now_ms(),
        ) {
            let activity = CanonicalEvent::SessionActivity {
                session_id: session_id.to_string(),
            };
            if let Some(candidate) =
                crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id)
            {
                apply_event_to_candidacy(candidate, &activity, now_ms());
            }
            return Ok(Some(GateEvalResult {
                decision: CompletionDecision::WaitMissingStop,
                completed: false,
                silent_hang_duration_ms,
                blocked: true,
            }));
        }

        // TRANSCRIPT-DERIVED assistant error: a terminal error that arrived WITHOUT a live
        // event (or after a restart) is still caught by scanning the fresh transcript here
        // (same as the live `session_error` event path). A transient error or a deliberate stop is NOT
        // terminal (the same filter the event fold applies). If found, terminalize now and
        // stop; do not also try to complete.
        if let Some(err) = latest_assistant_error(&messages, started_at) {
            self.spawn_rate_limit_capture(
                ports,
                session_id.to_string(),
                err.name.clone(),
                err.message.clone(),
            );
            let transient = is_transient_connection_error(&err.name, &err.message);
            let stopped = is_deliberate_stop(&err.name, &err.message);
            if !transient && !stopped {
                let msg = if err.message.is_empty() {
                    err.name.clone()
                } else {
                    err.message.clone()
                };
                self.handle_session_error_terminal(ports, session_id, Some(msg), false, now_ms())
                    .await;
                return Ok(Some(GateEvalResult {
                    decision: CompletionDecision::WaitMissingStop,
                    completed: false,
                    silent_hang_duration_ms,
                    blocked: false,
                }));
            }
        }

        let (mut has_valid_output, mut saw_turn_end) = compute_signals(&messages, started_at);
        // The transcript read can capture a terminal report. Validate the task revision
        // after that read before using its run to decide whether the turn ended.
        let reading = self.worker_reads.by_session(&self.ctx.store, session_id);
        // PARENT-ANSWER BOUNDARY: if the task has a RESOLVED ask, the turn that EMITTED that
        // ask ended with a stop ("question" turn). That stale pre-answer stop must NOT complete
        // the task: only a turn-end AFTER the latest answer counts (the child must produce a
        // fresh stop once it resumes with the answer). Floor saw_turn_end to the latest resolved
        // ask time. (Valid-output is NOT floored: pre-answer output is still real work.) Deadlock
        // -proof: a resumed post-answer turn always emits a new stop above the floor; a read error
        // does not floor (best-effort, the awaiting-guard above already fail-closes active asks).
        if saw_turn_end {
            match &reading {
                Ok(Some(task)) => match AskStore::latest_resolved_ask_at(
                    self.ctx.store.as_ref(),
                    &task.background_task_id,
                ) {
                    Ok(Some(ask_floor)) if ask_floor > started_at => {
                        // STRICT `created_at > ask_floor` (NO skew grace): the skew grace is for the
                        // launch started_at scope; at the ask floor it would admit the pre-answer
                        // question-stop (within 30s before the answer) as post-answer → false
                        // completion on the pre-answer transcript when the parent answers quickly.
                        saw_turn_end = saw_terminal_stop_strictly_after(&messages, ask_floor);
                    }
                    Ok(_) => {} // no resolved ask (or floor <= start) → no flooring needed.
                    // FAIL CLOSED on an ask-store READ ERROR: we cannot determine whether a
                    // resolved-ask floor exists, so completing now risks a false-complete on a
                    // STALE pre-answer stop (the error-path hole). Treat as not-done this pass; a
                    // genuinely-done task re-gates and completes once the read recovers.
                    Err(_) => saw_turn_end = false,
                },
                Ok(None) => {} // task gone for the session → the completion path no-ops anyway.
                // Cannot read the task → cannot check the floor → fail closed (as above).
                Err(_) => saw_turn_end = false,
            }
        }
        // A terminal submit-tool report is output and a stop even when the provider's
        // transcript has neither. Only this attempt's declaration with no unfinished turn qualifies.
        // Failed validation proceeds to the contract check below, which refuses it and re-asks.
        if reading.as_ref().is_ok_and(|reading| {
            reading.as_ref().is_some_and(|r| {
                crate::finalization_contract::mason_submission_finishes_turn_with_state(
                    &r.task, &r.state,
                )
            })
        }) {
            has_valid_output = true;
            saw_turn_end = true;
        }
        // Todos: absent (None) ⇒ not blocking; present ⇒ evaluate.
        let has_incomplete_todos = false;

        let decision = decide_completion(&CompletionSignals {
            has_valid_output,
            has_incomplete_todos,
            saw_turn_end,
        });

        // Re-check candidacy under the re-acquired lock BEFORE acting on Complete: the
        // non-monotonic status may have resumed (Idle→Active) between the read and now, and
        // the SessionGone route has no live Idle status to show (so it is exempted).
        //
        // Deliberately NO `!is_active` guard for the SessionGone route (an earlier attempt to add
        // one was a regression): a fresh
        // candidacy defaults last_status=Active, AND a session that CRASHED MID-WORK has its last
        // successful status as Active: both are the NORMAL gone-with-output case, which
        // must complete (the test `session_gone_with_output_completes_not_crashes` pins
        // this). Reaching Complete here already REQUIRES saw_turn_end (a terminal stop in the
        // transcript), so the turn is genuinely finished; a later "resume" is new work the worker
        // chose to start AFTER declaring done, not unfinished work being dropped. Gating SessionGone
        // on `!is_active` would instead break the legitimate crash-with-output completion. (A
        // transient blip is already filtered by ABSENT_SWEEPS_BEFORE_CHECK + the crash path's own
        // confirm_session_gone existence re-check for the no-output branch.)
        if decision == CompletionDecision::Complete {
            // CONFIRM the session is truly gone before granting the SessionGone gone-exemption. The
            // gone route bypasses the epoch/idle freshness checks below (a genuinely-gone session
            // emits no events, so its epoch never bumps even though it is done). But a TRANSIENT
            // status blip on a LIVE session, which may have resumed NEW work after an earlier
            // terminal stop: would otherwise complete-and-ABORT live work on that stale stop. The
            // crash (no-output) path already confirms existence (poll_one_session); the completion
            // (with-output) path must too. Gone → keep the exemption (the real crash-with-
            // output case the gone-with-output test pins, now with exists=false). StillExists → it is
            // a blip, the session is alive: reset the missed-poll streak + DROP the exemption so the
            // normal epoch/idle freshness check applies (a resumed session has a bumped epoch / active
            // status → not completed). Unconfirmed (read error) → defer (never complete-and-abort on
            // unverifiable evidence).
            let mut gone_exempt = false;
            if reason == CandidateReason::SessionGone {
                match self
                    .confirm_session_gone(ports, session_id, provider_id)
                    .await
                {
                    SessionGoneConfirm::Gone => gone_exempt = true,
                    SessionGoneConfirm::StillExists => {
                        self.reset_missed_polls(session_id);
                        let fresh_status = None::<CanonicalStatus>;
                        if let Some(c) =
                            crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id)
                        {
                            match fresh_status {
                                Some(s) if s.is_active() => {
                                    c.completion_epoch = c.completion_epoch.wrapping_add(1);
                                    c.last_status = s;
                                }
                                _ => c.last_status = CanonicalStatus::Idle,
                            }
                        }
                    }
                    SessionGoneConfirm::Unconfirmed => {
                        return Ok(Some(GateEvalResult {
                            decision: CompletionDecision::WaitMissingStop,
                            completed: false,
                            silent_hang_duration_ms,
                            blocked: false,
                        }));
                    }
                }
            }
            let still_valid = {
                let map = crate::session_lock!(self.candidacy, Candidacy);
                match map.get(session_id) {
                    Some(c) => {
                        // STALE-DECISION GUARD: the completion generation must be UNCHANGED since
                        // the gate started its host reads. A bump means a completion-affecting event
                        // (activity / active-status / compaction / tool-call / turn-end / todo-update)
                        // landed underneath this decision: e.g. an idle→active→idle flip or a todo
                        // that went incomplete, neither visible to the point-in-time is_idle() check.
                        // EXEMPT only a CONFIRMED-gone session (gone_exempt): it emits no further
                        // events, so a stale bump must not block completing a crashed-with-output task.
                        let epoch_stable = gone_exempt || c.completion_epoch == gate_epoch;
                        epoch_stable
                            && !c.awaiting_parent
                            && (c.last_status.is_idle() || gone_exempt)
                    }
                    None => false,
                }
            };
            if !still_valid {
                // If candidacy went invalid because the task is awaiting its parent, mark it
                // blocked so the stall ladder skips it (a resumed-but-not-awaiting invalidation
                // is a plain not-decisive, blocked=false).
                let blocked = crate::session_lock!(self.candidacy, Candidacy)
                    .get(session_id)
                    .is_some_and(|c| c.awaiting_parent);
                return Ok(Some(GateEvalResult {
                    decision: CompletionDecision::WaitMissingStop,
                    completed: false,
                    silent_hang_duration_ms,
                    blocked,
                }));
            }
            // FINALIZATION CONTRACT: a mason reporting completed must have every declared
            // changed file committed at a HEAD-matching commit_sha. Unrelated dirty paths
            // are harvest caveats, not refusals.
            // Checked ONLY once the gate decides Complete (the signals gate cheap-first); a failed
            // contract soft-gates the session under a `contract:` reason and the sweep ladder
            // nudges, then parks an ask to the parent. NOT applied on the gone route: a
            // vanished session cannot respond to nudges, and blocking its completion would strand
            // real output behind an unmeetable contract (parity: the TS enforcers only ran on live
            // idle sessions).
            if !gone_exempt {
                match self
                    .check_finalization_contract(ports, session_id, &messages)
                    .await
                {
                    ContractCheck::NotApplicable | ContractCheck::Satisfied => {}
                    ContractCheck::ImmediateTerminal { reason, message } => {
                        self.terminalize_session(
                            ports,
                            session_id,
                            TaskTransitionEvent::StaleTimeout,
                            reason,
                            Some(message),
                        )
                        .await;
                        return Ok(Some(GateEvalResult {
                            decision: CompletionDecision::WaitMissingStop,
                            completed: false,
                            silent_hang_duration_ms,
                            blocked: false,
                        }));
                    }
                    // An unknown contract is not a fresh failure. Block the stall ladder too,
                    // so it cannot reuse an older missing-contract nudge while a report is pending.
                    ContractCheck::Unknown => {
                        return Ok(Some(GateEvalResult {
                            decision: CompletionDecision::WaitMissingStop,
                            completed: false,
                            silent_hang_duration_ms,
                            blocked: true,
                        }));
                    }
                    ContractCheck::Failed {
                        kind,
                        nudge_text,
                        refusal,
                        counts_attempt,
                    } => {
                        // RE-CHECK the freshness fences: the contract check did store reads + git
                        // I/O, and a completion-affecting event landing during that work means this
                        // soft-gate decision is stale evidence: return not-completed WITHOUT
                        // arming contract state; the next tick re-evaluates everything fresh.
                        let fresh = {
                            let map = crate::session_lock!(self.candidacy, Candidacy);
                            map.get(session_id).is_some_and(|c| {
                                c.completion_epoch == gate_epoch
                                    && !c.awaiting_parent
                                    && c.last_status.is_idle()
                            })
                        };
                        if !fresh {
                            return Ok(Some(GateEvalResult {
                                decision: CompletionDecision::WaitMissingStop,
                                completed: false,
                                silent_hang_duration_ms,
                                blocked: false,
                            }));
                        }
                        if let Some(c) =
                            crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id)
                        {
                            if c.soft_gate_since.is_none() {
                                c.soft_gate_since = Some(now_ms());
                            }
                            c.soft_gate_reason = Some(format!(
                                "{}{kind}",
                                crate::finalization_contract::CONTRACT_REASON_PREFIX
                            ));
                            c.contract_nudge_text = Some(nudge_text);
                            c.contract_refusal = Some(refusal);
                            // The active-children wait does not consume the nudge budget (parity:
                            // waiting on members is not the orchestrator misbehaving).
                            if !counts_attempt {
                                c.contract_nudge_attempts = 0;
                            }
                        }
                        return Ok(Some(GateEvalResult {
                            decision: CompletionDecision::WaitMissingStop,
                            completed: false,
                            silent_hang_duration_ms,
                            blocked: false,
                        }));
                    }
                }
            }
            // Run the completion PATH. It takes a fresh snapshot-time transcript read
            // (falling back to this gate-read transcript on a read failure), so the persisted
            // result captures the final message. `completed` reflects whether the path
            // actually terminalized the task (it may return false on a lost CAS / failed
            // terminal write: another path or a later recovery owns it). Pass the CONFIRMED
            // gone_exempt (existence-verified above), not the raw route, so the completion path's
            // own final freshness re-check also drops the exemption for a still-alive blip.
            let freshness = if gone_exempt {
                CompletionFreshness::ConfirmedGone
            } else {
                CompletionFreshness::EventPlane { gate_epoch }
            };
            let terminalized = self
                .run_completion_path_inner(
                    ports,
                    session_id,
                    provider_id,
                    &messages,
                    freshness,
                    hold_token,
                )
                .await?;
            return Ok(Some(GateEvalResult {
                decision,
                completed: terminalized,
                silent_hang_duration_ms,
                blocked: false,
            }));
        }

        // SOFT-GATE: an idle-but-not-completable session (Wait*). Record the soft-gate
        // so the fast tick stops re-reading it (only activity can change a Wait outcome),
        // and the slow sweep drives the stall nudge→terminalize ladder. Set ONCE (keep the
        // original soft_gate_since for the ladder timer); activity clears it. EXCEPTION: RESET the
        // timer + nudge attempts when this re-gate observed PROGRESS the clearing event was missed
        // for: a NEWER post-start transcript message (watermark advanced) OR a CHANGED wait reason.
        // The slow ladder re-gates on a FRESH transcript read, so a task that made real progress
        // (output/tool/todo) whose activity/turn event was dropped (restart, hidden-reasoning
        // provider) would otherwise be nudged/terminalized off its ORIGINAL set-once soft_gate_since.
        if let Some(stall_reason) = decision.stall_reason() {
            let mut map = crate::session_lock!(self.candidacy, Candidacy);
            if let Some(c) = map.get_mut(session_id) {
                update_stall_soft_gate(c, stall_reason, &messages, now_ms(), false);
            }
        }

        Ok(Some(GateEvalResult {
            decision,
            completed: false,
            silent_hang_duration_ms,
            blocked: false,
        }))
    }

    /// `transition_task` that ALSO atomically inserts the terminal's finalization intents
    /// (the durable-finalization keystone via the store's `terminalize_with_intents`): the terminal CAS and the
    /// notify/abort intent inserts commit together, so a crash after this can never lose the
    /// wake/abort: the finalization reconciler finds the durable intents and redrives them.
    /// Returns the same precise `TransitionResult` as `transition_task`; on `Lost`/`Illegal`
    /// NO intents are written (the store rolls back), so a finalize that lost the race is inert.
    pub async fn transition_with_intents(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        event: TaskTransitionEvent,
        intents: &[FinalizationIntentSpec],
        completion: Option<&prefrontal_core_store::inbox::WorkerCompletionNotice>,
        require_unbound: bool,
        preserve_existing_delivery: bool,
        expected_row_version: Option<i64>,
        set_extra: impl FnOnce(&mut TaskStateUpdate),
    ) -> Result<TransitionResult, ManagerOpError> {
        self.transition_terminal(
            ports,
            task_id,
            event,
            intents,
            completion,
            require_unbound,
            preserve_existing_delivery,
            expected_row_version,
            None,
            set_extra,
        )
        .await
    }

    async fn transition_terminal(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        event: TaskTransitionEvent,
        intents: &[FinalizationIntentSpec],
        completion: Option<&prefrontal_core_store::inbox::WorkerCompletionNotice>,
        require_unbound: bool,
        preserve_existing_delivery: bool,
        expected_row_version: Option<i64>,
        run_failure: Option<&super::run_failure::RunFailure>,
        set_extra: impl FnOnce(&mut TaskStateUpdate),
    ) -> Result<TransitionResult, ManagerOpError> {
        use prefrontal_core_store::task_read::{TaskRead, TaskReadKey};

        let gone = || ManagerOpError::store(format!("transition: task {task_id} gone"));
        let (cur, run_revision) = if run_failure.is_some() {
            // A new run can update the observation without bumping the task's row version.
            let TaskRead::Changed(snapshot) = self
                .ctx
                .store
                .task_read_if_changed(TaskReadKey::Id(task_id), None)
                .map_err(|e| ManagerOpError::store(e.to_string()))?
            else {
                return Err(gone());
            };
            (snapshot.task, Some(snapshot.revision))
        } else {
            let task = self
                .ctx
                .store
                .get_task(task_id)
                .map_err(|e| ManagerOpError::store(e.to_string()))?
                .ok_or_else(gone)?;
            (task, None)
        };
        if expected_row_version.is_some_and(|expected| expected != cur.row_version)
            || run_failure.is_some_and(|failure| !failure.matches(&cur))
        {
            return Ok(TransitionResult::Lost);
        }
        let current_token = persisted_state_token(&cur)?;
        // A finalized completed run may have lost its completion outbox before the
        // atomic terminal path existed. Rebuild the effects under the reconciler's
        // explicit row-version fence without reopening or accepting the work item.
        let repair_completed_outbox = expected_row_version.is_some()
            && cur.finalized_at.is_some()
            && current_token == "completed"
            && cur.status_snapshot == "completed"
            && matches!(event, TaskTransitionEvent::SnapshotCommitted);
        // A legacy stranded row can already carry a terminal task token while its
        // public status is nonterminal. Normalize that split only under an explicit CAS;
        // it still needs the same atomic outbox effects as an ordinary completing row.
        let transition_from = if repair_completed_outbox
            || (expected_row_version.is_some()
                && current_token != cur.status_snapshot
                && is_terminal_state_token(current_token)
                && !is_terminal_state_token(&cur.status_snapshot))
        {
            "completing"
        } else {
            current_token
        };
        let tokens = match transition_token(transition_from, event) {
            Ok(t) => t,
            Err(_) => {
                return Ok(TransitionResult::Illegal {
                    observed_state: current_token.to_string(),
                })
            }
        };
        let mut upd = TaskStateUpdate {
            task_state: Some(tokens.task_state.to_string()),
            status_snapshot: Some(tokens.public_status.to_string()),
            ..Default::default()
        };
        if tokens.is_terminal {
            upd.recovery_state = Some("terminal".to_string());
            // PRESERVE the running→completing CLAIM stamp (see transition_task); only set if unset.
            upd.completed_at = Some(cur.completed_at.unwrap_or_else(now_ms));
            // finalized_at is NOT stamped on a terminal transition (terminal != finalized): only the
            // explicit close-out (mark_finalized) latches it, which is what blocks continuation.
        }
        set_extra(&mut upd);
        if let Some(failure) = run_failure {
            upd.progress_json = Some(failure.causes.write_progress(cur.progress_json.as_deref()));
        }
        if repair_completed_outbox {
            upd.terminal_reason = cur.terminal_reason.clone();
            upd.last_error = cur.last_error.clone();
        }
        // A result row is written ONLY by the completion path (finalize_completed_task →
        // snapshot_result, write-once for that run), which then terminalizes via SnapshotCommitted. So
        // SnapshotCommitted normally is the only terminal event allowed beside a result. The one
        // explicit exception is a completion-messenger failure: it terminalizes the still-running
        // worker as failed while preserving its already-durable delivery for owner review. Every
        // cancel/delete/recovery failure keeps the guard, so it cannot overwrite successful work.
        let forbid_if_result =
            !preserve_existing_delivery && !matches!(event, TaskTransitionEvent::SnapshotCommitted);
        // A follow-up reserves under this same lock, even without a project cap. Do not let
        // a successor reserve or reattach between publishing the terminal row and retiring its run.
        let mut slots = self.slot_guards.lock().expect("slot_guards poisoned");
        let now = now_ms();
        let (outcome, notice) = self
            .ctx
            .store
            .terminalize_with_completion_at_run_revision(
                task_id,
                &upd,
                expected_row_version.unwrap_or(cur.row_version),
                intents,
                completion,
                require_unbound,
                forbid_if_result,
                now,
                run_revision.as_ref(),
            )
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        if matches!(outcome, TaskCasOutcome::Applied { .. }) && tokens.is_terminal {
            self.clear_terminal_tracking(ports, task_id, cur.session_id.as_deref(), &mut slots);
            let _ = ports.withdraw_terminal_tool_permissions(task_id, Some(now));
        } else if matches!(outcome, TaskCasOutcome::Applied { .. }) {
            self.working_set.remove(task_id);
        }
        drop(slots);
        if let Some(prefrontal_core_store::inbox::CoreNoticeOutcome::Inserted {
            item_id,
            excerpt: true,
            ..
        }) = &notice
        {
            eprintln!("[inbox] completion notice {item_id} for {task_id} was cut to fit the inbox");
        }
        if matches!(outcome, TaskCasOutcome::Applied { .. }) {
            self.record_worker_transition(&cur, &upd);
            ports.schedule_terminal_worktree_cache_purge(task_id);
            // If this terminal transition was a cancel, it removed the worker's
            // scope in the same commit; sync it now.
            crate::scope_owner::scope_set_changed();
        }
        Ok(match outcome {
            TaskCasOutcome::Applied { .. } => TransitionResult::Applied,
            TaskCasOutcome::Lost => TransitionResult::Lost,
        })
    }

    pub(crate) async fn try_complete_declared_runner_gone(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
    ) -> bool {
        if !crate::finalization_contract::mason_submission_report(task)
            .is_some_and(|report| report.submitted_reply().is_some())
            || !matches!(task.task_state.as_deref(), Some("running" | "starting"))
            || !matches!(
                self.ctx
                    .store
                    .worker_has_awaited_work_completion_hold(&task.background_task_id, i64::MAX),
                Ok(true)
            )
        {
            return false;
        }
        let messages = self
            .unconditional_completion_sweep_transcript(task)
            .await
            .unwrap_or_default();
        if !matches!(
            self.check_finalization_contract(ports, session_id, &messages)
                .await,
            ContractCheck::Satisfied | ContractCheck::NotApplicable
        ) {
            return false;
        }
        self.run_completion_path(
            ports,
            session_id,
            task.owner_provider_id.as_deref().unwrap_or_default(),
            &messages,
            CompletionFreshness::BrocaDeclaredRunnerGone {
                row_version: task.row_version,
                substrate_run_hash: CompletionFreshness::broca_run_hash(task),
            },
        )
        .await
        .unwrap_or(false)
    }

    /// The completion PATH: a single CLAIM (active→completing CAS) is the ownership
    /// token, then ONE finalize that atomically terminalizes + records the finalization
    /// intents (notify + abort) and eagerly dispatches them.
    ///   1. AWAITING-PARENT guard (fail-closed): a task with an active ask is not done.
    ///   2. CLAIM: durable running/starting→completing CAS (closes the crash-resurrection window).
    ///   3. SNAPSHOT result (write-once); a transient write failure leaves `completing` for
    ///      the recovery pass rather than racing to a terminal state.
    ///   4. ATOMIC terminal + intents (terminalize_with_intents): completing→completed AND
    ///      insert the abort + notify intents in one transaction.
    ///   5. EAGER-dispatch the abort (before slot release), then release the slot, then
    ///      EAGER-dispatch the notify under the per-parent lock; drop candidacy.
    /// Returns whether the task was actually TERMINALIZED by this call.
    pub async fn run_completion_path(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        provider_id: &str,
        messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
        freshness: CompletionFreshness,
    ) -> Result<bool, ManagerOpError> {
        self.run_completion_path_inner(ports, session_id, provider_id, messages, freshness, None)
            .await
    }

    async fn run_completion_path_inner(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        provider_id: &str,
        messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
        freshness: CompletionFreshness,
        hold_token: Option<[u8; 32]>,
    ) -> Result<bool, ManagerOpError> {
        let reading = self
            .worker_reads
            .by_session(&self.ctx.store, session_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
            .ok_or_else(|| ManagerOpError::store("completion: task gone for session"))?;
        let task = &reading.task;
        let state = &reading.state;
        let has_submission = || {
            crate::finalization_contract::mason_submission_report_with_state(task, state)
                .is_some_and(|report| report.submitted_reply().is_some())
        };
        let freshness = if freshness == CompletionFreshness::ConfirmedGone && has_submission() {
            CompletionFreshness::BrocaDeclaredRunnerGone {
                row_version: task.row_version,
                substrate_run_hash: CompletionFreshness::broca_run_hash(&task),
            }
        } else {
            freshness
        };

        self.release_permission_wait_from_declaration_with_state(task, state, messages);

        // FINAL candidacy re-check under the lock, immediately before the claim: the gate's
        // still_valid check happened BEFORE the get_task read above, and a completion-affecting event
        // can land in that window. claim_completing's CAS gates on asks/watermark/row_version but NOT
        // candidacy state, so without this a just-changed task could be claimed-and-completed on its
        // stale transcript (lost work). The event-plane checks are exempt for both direct substrate
        // proofs: a confirmed-gone session emits no further events, while the unconditional sweep
        // re-reads transcript truth without consulting process-local candidacy:
        //   (a) COMPLETION EPOCH unchanged since the gate read: catches an idle→active→idle FLIP or
        //       a todo-went-incomplete that the point-in-time is_active() check below cannot see
        //       (TurnEnded/TodoUpdated do not even touch last_status): the stale-decision guard.
        //   (b) last_status not active / not awaiting: the direct still-active case.
        if let Some(gate_epoch) = freshness.gate_epoch() {
            let stale = {
                let map = crate::session_lock!(self.candidacy, Candidacy);
                match map.get(session_id) {
                    Some(c) => {
                        c.completion_epoch != gate_epoch
                            || c.last_status.is_active()
                            || c.awaiting_parent
                    }
                    None => true, // candidacy dropped → not ours to complete
                }
            };
            if stale {
                return Ok(false); // changed/resumed/awaiting between the gate read and here → re-gate
            }
        }

        // A revived run completes only once its own prompt reached the session. Without this an
        // idle session whose follow-up prompt never landed read as "finished" and the previous
        // run's output was recorded as the revision. An undelivered prompt is failed by name
        // after its delivery deadline (`run_revival_prompt_delivery_checks`), never completed.
        match self.run_prompt_landing(&task, Some(messages)) {
            RunPromptLanding::FirstRun | RunPromptLanding::Landed => {}
            landing @ (RunPromptLanding::Pending
            | RunPromptLanding::Undelivered
            | RunPromptLanding::WaitingForAccount { .. }) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] completion held for {}: the revived run's prompt has not landed ({landing:?})",
                    task.background_task_id
                );
                return Ok(false);
            }
        }

        // 1. CLAIM: the awaiting-parent guard + the active→completing CAS are the ownership
        //    token. The FRESH ask-store read is the FINAL authority, done IMMEDIATELY before
        //    the CAS (no transcript/todos reads between them, so it cannot be stale by claim
        //    time) and FAIL-CLOSED. `claim_completion` returns false on awaiting / ask-read
        //    error / lost-CAS / not-completable: in every case another owner or a later tick
        //    handles it, and we touch no shared state.
        // The completion decision was computed against `messages`; bind the claim to that
        // transcript via its newest-message watermark. If an ask RESOLVED after this watermark
        // (the parent answered between the gate's transcript read and the claim), the child has
        // not yet responded to that answer → claim_completion bails (re-gate), so we never finalize
        // on a pre-answer transcript and drop a freshly-delivered answer.
        let decision_watermark = newest_message_ms(messages);
        let submitted_run_start = if matches!(freshness, CompletionFreshness::BrocaTerminal { .. })
        {
            Box::pin(self.reconcile_submitted_awaited_work(task, state, session_id, messages)).await
        } else {
            None
        };
        // Record only transcript evidence of a later worker turn. Synthetic
        // completion callers do not have that evidence and cannot record it.
        if let Some(turn) = crate::awaited_work::worker_turn_watermark(messages) {
            self.ctx
                .store
                .acknowledge_awaited_work_turn(&task.background_task_id, session_id, turn)
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
        }
        let freshness = match freshness {
            CompletionFreshness::BrocaTerminal {
                row_version,
                substrate_run_hash,
            } if has_submission() => {
                if task.row_version != row_version
                    || CompletionFreshness::broca_run_hash(&task) != substrate_run_hash
                {
                    self.retry_completion_with_state(task, state, RetryWhen::Claim);
                    return Ok(false);
                }
                use crate::worker_liveness::worker_liveness_service_recovery::LateWorkCompletion;
                match Box::pin(self.settle_or_wake_late_awaited_work(
                    ports,
                    &task,
                    session_id,
                    provider_id,
                    decision_watermark,
                    submitted_run_start,
                ))
                .await?
                {
                    LateWorkCompletion::Waiting => return Ok(false),
                    LateWorkCompletion::Held(when) => {
                        self.retry_completion_with_state(task, state, when);
                        return Ok(false);
                    }
                    LateWorkCompletion::Ready => freshness,
                    LateWorkCompletion::FollowupUnavailable => {
                        CompletionFreshness::BrocaDeclaredRunnerGone {
                            row_version,
                            substrate_run_hash,
                        }
                    }
                }
            }
            _ => freshness,
        };
        if self
            .claim_completion_row_version_inner(
                &task,
                decision_watermark,
                freshness,
                submitted_run_start,
                Some(state),
                hold_token,
            )
            .await
            .is_none()
        {
            return Ok(false);
        }
        // DROP candidacy immediately on a successful claim: the row is now `completing` (fenced),
        // owned by this finalize (and, on failure, by run_completing_recovery). Leaving it in
        // candidacy makes the fast tick re-gate a fenced row every tick, and claim_completion then
        // rejects each one (wasted host reads). finalize_terminal also drops candidacy at the end;
        // this just stops the churn in the snapshot→terminal window. NOTE: on the NULL-result
        // fallback (finalize_completed_task → Ok(false)), the row stays `completing` WITHOUT
        // candidacy and is recovered by the slow run_completing_recovery cadence (≤ the grace +
        // one tick), NOT the fast tick. RE-ARMING candidacy here would NOT help: the gate's
        // CompletionDetected transition is Illegal from `completing` (the fence), so a fast-tick
        // re-gate would be rejected anyway; run_completing_recovery is the correct (and only) owner
        // of a completing row. The NULL-result case is itself the gate↔snapshot-parity-unreachable
        // corner, so this is bounded latency on a path that should not occur.
        ports.drop_candidacy(session_id);

        // 2. We hold the `completing` claim. Build the FRESH snapshot-time result text + run
        //    the single atomic finalize (per-run snapshot write-once → terminalize_with_intents →
        //    eager dispatch). Extracted so the completing-recovery pass reuses the exact same
        //    finalize after re-claiming a stranded `completing` row.
        let snapshot_since = task.started_at.unwrap_or(task.time_created);
        let result_text = self.task_completion_result_text(&task, messages, snapshot_since);
        // TASK-OUTPUT FILE (write_output_to_file tasks: council members et al): write the
        // transcript document the council finalizer reads. Best-effort by contract: the store
        // snapshot is the source of truth and completion never fails over a disk blip. Uses the
        // up an async worker thread on the terminal path.
        if task.write_output_to_file {
            let transcript = messages.to_vec();
            let t = task.clone();
            let _ = tokio::task::spawn_blocking(move || {
                if let Err(e) = crate::task_output::write_task_output(&t, &transcript, now_ms()) {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: task-output write failed for {} (store snapshot remains authoritative): {e}", t.background_task_id);
                }
            })
            .await;
        }
        self.finalize_completed_task(ports, &task, session_id, provider_id, result_text)
            .await
    }

    /// CLAIM a task for completion: the FINAL fail-closed awaiting-parent read followed by the
    /// running/starting→completing CAS (the ownership token). Returns true iff WE won the claim. The
    /// awaiting read is the authority (an active ask, or an ask-store read error, both block:
    /// never complete a task that may be blocked on its parent). The CAS is validated through
    /// `transition_token` so the fence holds (an already-completing/terminal row is not
    /// re-claimable). Once this returns true the row is `completing` and is the point of no
    /// return: recovery of a claimed row does NOT re-read the ask.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn claim_completion(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        decision_watermark: i64,
        freshness: CompletionFreshness,
    ) -> bool {
        self.claim_completion_row_version(ports, task, decision_watermark, freshness)
            .await
            .is_some()
    }

    /// `claim_completion` that returns the row version its claim wrote, so a caller that goes on
    /// to finalize can fence that finalize on exactly the claimed row instead of guessing it.
    pub async fn claim_completion_row_version(
        &self,
        _ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        decision_watermark: i64,
        freshness: CompletionFreshness,
    ) -> Option<i64> {
        self.claim_completion_row_version_inner(
            task,
            decision_watermark,
            freshness,
            None,
            None,
            None,
        )
        .await
    }

    async fn claim_completion_row_version_inner(
        &self,
        task: &ManagerTaskRecord,
        decision_watermark: i64,
        freshness: CompletionFreshness,
        submitted_run_start: Option<i64>,
        state: Option<&crate::llm_runner_consumer::LlmRunnerRunState>,
        hold_token: Option<[u8; 32]>,
    ) -> Option<i64> {
        let task_id = &task.background_task_id;
        // Run-state JSON writes do not increment the task row version. Hold the
        // same lock as new worker sends so no send can change that JSON between
        // the completion proof's hash check and the completing-state compare-and-set.
        let run_lock = if matches!(
            freshness,
            CompletionFreshness::BrocaTerminal { .. }
                | CompletionFreshness::BrocaDeclaredRunnerGone { .. }
                | CompletionFreshness::OwnerPausedTerminal { .. }
        ) {
            Some(
                crate::llm_runner_consumer::task_run_state_lock(
                    &self.llm_runner_task_locks,
                    task_id,
                )
                .await,
            )
        } else {
            None
        };
        let _run_guard = if let Some(lock) = run_lock.as_ref() {
            Some(lock.lock().await)
        } else {
            None
        };
        let completed_run = matches!(
            freshness,
            CompletionFreshness::BrocaTerminal { .. }
                | CompletionFreshness::BrocaDeclaredRunnerGone { .. }
                | CompletionFreshness::OwnerPausedTerminal { .. }
        );
        let refused = |why: &str| {
            if completed_run {
                eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: completion claim refused task_id={task_id} reason={why}");
            }
        };
        if self.worker_is_paused(task_id)
            && !matches!(freshness, CompletionFreshness::OwnerPausedTerminal { .. })
        {
            refused("paused");
            return None;
        }
        // A held ask blocks completion while the worker may still be waiting on it. Once
        // Broca reports the run completed, no call in it is waiting: an answered ask whose
        // result Broca has not acknowledged yet no longer blocks, or a missing
        // acknowledgement would hold a finished worker forever. An unanswered one still does.
        let held = if completed_run {
            self.ctx.store.task_has_unanswered_held_worker_ask(task_id)
        } else {
            self.ctx.store.task_has_held_worker_ask(task_id)
        };
        if held.unwrap_or(true) {
            refused("held_worker_ask");
            return None;
        }
        // FAIL-CLOSED pre-read: an active ask OR an ask-store READ ERROR blocks the claim (never
        // complete a task that may be blocked on its parent). Early-returning on the active-ask
        // case here also avoids the wasted snapshot read + CAS the atomic guard would reject
        // anyway. The atomic claim below STILL guards no-active-ask in the SAME statement as the
        // CAS, closing the TOCTOU window between this read and the CAS.
        match AskStore::get_active_for_task(self.ctx.store.as_ref(), task_id) {
            Ok(None) => {} // no active ask → may claim
            Ok(Some(_)) | Err(_) => {
                refused("active_ask");
                return None;
            } // awaiting, or unknown → fail-closed
        }
        // RESOLVED-ASK WATERMARK: the gate decided Complete against a transcript whose newest
        // message is `decision_watermark`. If an ask RESOLVED at-or-after that (the parent answered
        // between the gate read and now, INCLUDING the same ms), the child has not yet produced its
        // post-answer turn → the pre-answer stop must NOT complete it. `>=` matches the SQL CAS
        // guard (a same-ms answer is not yet consumed); the forward floor stays strict `>` so a
        // resumed child's later-timestamped turn completes. Fail-closed; a read error also blocks.
        match AskStore::latest_resolved_ask_at(self.ctx.store.as_ref(), task_id) {
            Ok(Some(resolved)) if resolved >= decision_watermark => {
                refused("ask_resolved_after_transcript");
                return None;
            }
            Ok(_) => {} // no resolved ask, or it resolved strictly before the decision transcript.
            Err(_) => {
                refused("ask_read_error");
                return None;
            } // ask-store read error → fail closed.
        }
        // RE-READ the row_version + state immediately before the CAS. `task` was snapshotted at the
        // start of run_completion_path, BEFORE the expensive gate transcript/todos I/O: a benign
        // concurrent metadata write (progress_json, a status bump) during that window advances
        // row_version, so claiming on the STALE version would Lost-CAS while the task is still
        // active (self-heals next tick, but adds an avoidable ~1-tick completion latency under
        // churn). A fresh read closes that. If the row vanished or left a claimable state, bail.
        let (row_version, current, run_hash) = match self.ctx.store.get_task(task_id) {
            Ok(Some(t)) => match persisted_state_token(&t) {
                Ok(state) => (
                    t.row_version,
                    state.to_string(),
                    CompletionFreshness::broca_run_hash(&t),
                ),
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: completion claim refused: {}",
                        error.message
                    );
                    return None;
                }
            },
            _ => return None,
        };
        match freshness {
            CompletionFreshness::BrocaTerminal {
                row_version: proved_version,
                substrate_run_hash,
            }
            | CompletionFreshness::BrocaDeclaredRunnerGone {
                row_version: proved_version,
                substrate_run_hash,
            }
            | CompletionFreshness::OwnerPausedTerminal {
                row_version: proved_version,
                substrate_run_hash,
                ..
            } => {
                if row_version != proved_version || run_hash != substrate_run_hash {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: completion claim refused task_id={task_id} reason=broca_proof_stale row_version={row_version} proved={proved_version} run_hash_changed={}",
                        run_hash != substrate_run_hash);
                    if !matches!(freshness, CompletionFreshness::OwnerPausedTerminal { .. }) {
                        if let Some(state) = state {
                            self.retry_completion_with_state(task, state, RetryWhen::Claim);
                        } else {
                            self.retry_completion(task, RetryWhen::Claim);
                        }
                    }
                    return None;
                }
            }
            CompletionFreshness::AtRowVersion {
                row_version: proved_version,
            } => {
                if row_version != proved_version {
                    return None;
                }
            }
            CompletionFreshness::EventPlane { .. }
            | CompletionFreshness::ConfirmedGone
            | CompletionFreshness::EventIndependentSweep => {}
        }
        let Ok(completing) = transition_token(&current, TaskTransitionEvent::CompletionDetected)
        else {
            return None; // not completable (re-entry / already terminal: the fence)
        };
        let to_completing = TaskStateUpdate {
            task_state: Some(completing.task_state.to_string()),
            status_snapshot: Some(completing.public_status.to_string()),
            // Stamp completed_at at the claim: it is the DURABLE claim timestamp the recovery
            // deadline measures against (NOT time_updated, which any later write to the row
            // would reset → deferring the deadline forever, the exact liveness hole it closes).
            completed_at: Some(now_ms()),
            ..Default::default()
        };
        // ATOMIC claim, with the stale-decision guard made INSEPARABLE from the CAS by holding the
        // CANDIDACY LOCK across BOTH the final epoch re-check AND the synchronous claim_completing CAS.
        // The epoch is mutated ONLY by apply_event_to_candidacy, which needs this same lock, so while
        // we hold it, no completion-affecting event (activity / active-status / compaction / tool-call
        // / turn-end / todo-update) can bump the epoch between the check and the CAS. claim_completing
        // is fully synchronous (no await), so holding a std Mutex across it is sound (no await-with-
        // lock-held). This closes the gap an earlier separate pre-claim check left: the epoch could move
        // AFTER run_completion_path's check but BEFORE this CAS. Direct-substrate freshness modes are
        // exempt: they prove completion without relying on an event map that may be empty or dead.
        // The candidacy map is keyed by SESSION id (the task carries its bound session id).
        let guard = crate::session_lock!(self.candidacy, Candidacy);
        let still_fresh = match freshness.gate_epoch() {
            None => true,
            Some(gate_epoch) => task
                .session_id
                .as_deref()
                .and_then(|sid| guard.get(sid))
                .is_some_and(|c| {
                    c.completion_epoch == gate_epoch
                        && !c.last_status.is_active()
                        && !c.awaiting_parent
                        // A terminal-failure flag set since the gate read blocks completion even if
                        // the epoch matched (the failure drain owns this task → do not complete it).
                        && c.pending_error.is_none()
                        && c.repeated_calls.stuck().is_none()
                }),
        };
        if !still_fresh {
            return None; // an event moved completion state under us between the gate read and here
        }
        #[cfg(any(test, feature = "test-support"))]
        if let Some(before_claim) = self.completion_claim_hook.lock().unwrap().take() {
            before_claim();
        }
        // The same held-ask rule as the pre-read above, inside the claim's own statement.
        let claim = if let CompletionFreshness::OwnerPausedTerminal { paused_at, .. } = freshness {
            let fresh = self.ctx.store.get_task(task_id).ok().flatten()?;
            let (state, _) = self.prepare_completed_pause_messages(&fresh).ok()?;
            self.ctx
                .store
                .claim_owner_paused_completion(
                    task_id,
                    &to_completing,
                    row_version,
                    decision_watermark,
                    paused_at,
                    &serde_json::to_string(&state).ok()?,
                    now_ms(),
                )
                .map_err(|error| error.to_string())
        } else if matches!(
            freshness,
            CompletionFreshness::BrocaDeclaredRunnerGone { .. }
        ) {
            self.ctx.store.claim_completing_after_worker_runner_gone(
                task_id, &to_completing, row_version, decision_watermark, now_ms(),
            ).map(|(outcome, dropped)| {
                if !dropped.is_empty() {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: worker runner unavailable task_id={task_id} dropped={dropped:?}");
                }
                outcome
            }).map_err(|error| error.to_string())
        } else if let Some(run_start) = submitted_run_start {
            self.ctx.store.claim_completing_after_worker_superseded_results(
                task_id, &to_completing, row_version, decision_watermark, run_start, now_ms(),
            ).map(|(outcome, dropped)| {
                for result in dropped {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] INFO: worker {task_id} submitted its result in a run that started after result {result} had already waited past its delivery grace; that result is retired undelivered so the submission can settle");
                }
                outcome
            }).map_err(|error| error.to_string())
        } else if completed_run {
            self.ctx
                .store
                .claim_completing_after_completed_run(
                    task_id,
                    &to_completing,
                    row_version,
                    decision_watermark,
                    now_ms(),
                )
                .map_err(|error| error.to_string())
        } else {
            self.ctx
                .store
                .claim_completing(
                    task_id,
                    &to_completing,
                    row_version,
                    decision_watermark,
                    now_ms(),
                )
                .map_err(|error| error.to_string())
        };
        drop(guard);
        let claimed = match claim {
            Ok(TaskCasOutcome::Applied { row_version }) => Some(row_version),
            other => {
                refused(&format!("claim_cas:{other:?}"));
                if matches!(other, Ok(TaskCasOutcome::Lost))
                    && !matches!(freshness, CompletionFreshness::OwnerPausedTerminal { .. })
                {
                    if let (Some(token), Some(gate_epoch), Some(session_id)) = (
                        hold_token,
                        freshness.gate_epoch(),
                        task.session_id.as_deref(),
                    ) {
                        self.park_awaited_work_gate(
                            task_id,
                            session_id,
                            decision_watermark,
                            gate_epoch,
                            token,
                        );
                    }
                    self.retry_completion(task, RetryWhen::Claim);
                }
                None
            }
        };
        if claimed.is_some() {
            self.working_set
                .update_state(task_id, Some("completing"), None);
        }
        claimed
    }

    /// Fail, by name, every running revived task whose prompt provably never reached its session
    /// once the prompt-delivery deadline has passed. Same shape as the launch path's
    /// `initial_prompt_undeliverable` give-up: measured from the run start, and held while a
    /// worktree operation for the task is in flight. A prompt whose intent is still being
    /// delivered is left to that intent's own reconcile deadline, which settles it and brings the
    /// task back here. A run whose session was once seen working since it began is never looked
    /// at again. Returns how many tasks this pass failed.
    pub async fn task_lifecycle_run_revival_prompt_delivery_checks(
        &self,
        ports: &dyn WorkPorts,
        now: i64,
    ) -> usize {
        let Ok(tasks) =
            Box::pin(self.non_terminal_tasks_off_runtime("task_lifecycle.revival_prompt_checks"))
                .await
        else {
            return 0;
        };
        let run_start = |task: &ManagerTaskRecord| task.started_at.unwrap_or(task.time_created);
        let landed = || {
            self.revival_prompts_landed
                .lock()
                .expect("landed revival prompts poisoned")
        };
        // Forget runs that ended or started again.
        landed().retain(|id, at| {
            tasks
                .iter()
                .any(|task| task.background_task_id == *id && run_start(task) == *at)
        });
        let mut failed = 0;
        for task in tasks {
            if self.worker_is_paused(&task.background_task_id) {
                continue;
            }
            if task.recovery_state == "terminal"
                || task.task_state.as_deref() != Some("running")
                || ports.worktree_op_in_flight(&task.background_task_id)
            {
                continue;
            }
            // Routing explicitly refused this generation's admission. The notice
            // owns the quota reads; neither a retry timer nor transcript silence
            // can turn it into a generic undelivered prompt.
            if let Some(stop) = self.pinned_revival_quota(&task, now) {
                if self
                    .finish_pinned_quota_stop(ports, &task, stop, None, now)
                    .await
                    .unwrap_or(false)
                {
                    failed += 1;
                }
                continue;
            }
            let anchor = run_start(&task);
            if now.saturating_sub(anchor) < INITIAL_PROMPT_RECONCILE_DEADLINE_MS
                || landed().contains_key(&task.background_task_id)
            {
                continue;
            }
            // Only an unproven receipt pays for transcript reads. A live account wait owns its
            // own deadline, not the ordinary prompt delivery deadline measured from revival.
            if self.run_prompt_receipt_at(&task, now) != RunPromptLanding::Undelivered {
                continue;
            }
            let Some(messages) =
                Box::pin(self.liveness_transcript_as(&task, "delivery_review")).await
            else {
                continue; // no transcript: delivery unknown, never fail on a read gap
            };
            match self.run_prompt_landing_at(&task, Some(&messages), now) {
                RunPromptLanding::Undelivered => {}
                RunPromptLanding::Landed => {
                    landed().insert(task.background_task_id.clone(), anchor);
                    continue;
                }
                _ => continue,
            }
            drop(messages);
            // The prompt may have arrived since that read, so one absence is no proof.
            let Some(messages) = crate::llm_runner_consumer::observation::fresh(Box::pin(
                self.liveness_transcript_as(&task, "delivery_review"),
            ))
            .await
            else {
                continue;
            };
            // Act on a fresh row: a completion, a cancel, or another revival since the list read
            // owns the task now.
            let Ok(Some(current)) = self.ctx.store.get_task(&task.background_task_id) else {
                continue;
            };
            if current.task_state.as_deref() != Some("running")
                || current.started_at != task.started_at
            {
                continue;
            }
            if self.run_prompt_landing_at(&current, Some(&messages), now)
                != RunPromptLanding::Undelivered
            {
                continue;
            }
            // The send may have settled while we awaited a fresh transcript.
            if self.pinned_revival_quota(&current, now).is_some() {
                continue;
            }
            let detail = format!(
                "the prompt that revived this task at {anchor} never reached the worker session (no delivered receipt on its prompt intent and no user message in the session since then); nothing was worked on and the previous delivery is unchanged. Send the prompt again."
            );
            if self
                .finalize_terminal(
                    ports,
                    &current,
                    TaskTransitionEvent::SessionError,
                    REVIVAL_PROMPT_UNDELIVERED,
                    Some(detail),
                    false,
                )
                .await
                .unwrap_or(false)
            {
                failed += 1;
            }
        }
        failed
    }

    /// FINALIZE a claimed (`completing`) task: append the run's write-once result, then run
    /// the shared terminal core. The caller must already hold the `completing` claim.
    pub async fn finalize_completed_task(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        provider_id: &str,
        result_text: Option<String>,
    ) -> Result<bool, ManagerOpError> {
        let _ = provider_id;
        self.finalize_completed_task_with_source(ports, task, session_id, result_text)
            .await
    }

    pub async fn finalize_completed_task_with_source(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        source_session_id: &str,
        result_text: Option<String>,
    ) -> Result<bool, ManagerOpError> {
        let result_text = match self
            .ensure_completed_delivery_text(task, source_session_id, result_text)
            .await
        {
            Some(text) => Some(annotate_commitless_report_delivery(
                annotate_completed_delivery_stray_dirty(task, text).await,
            )),
            None => None,
        };
        self.commit_completed_task_result(ports, task, source_session_id, result_text)
            .await
    }

    /// Completing recovery can reuse a current snapshot without harvesting another result.
    pub(super) async fn commit_completed_task_result(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        source_session_id: &str,
        result_text: Option<String>,
    ) -> Result<bool, ManagerOpError> {
        let task_id = task.background_task_id.clone();
        // NULL-RESULT guard (mirror completing-recovery): if the gate declared Complete but we built
        // NO result text (a tool-only final turn whose summary extraction yielded nothing: the
        // gate↔snapshot parity invariant SHOULD make this unreachable, but defend it), do NOT write a
        // NULL snapshot. snapshot_result is write-once for the current run, so a NULL here would
        // block a later completing-recovery pass from storing real text for that run. Leave the row
        // `completing` and let completing-recovery retry against a fresh read (it has the deadline).
        if result_text.is_none() {
            return Ok(false);
        }
        // SNAPSHOT (write-once within this run). Three outcomes, each distinct:
        //   Err  → a real STORE failure: leave the row `completing` for completing-recovery to retry
        //          (the result is written exactly once, by whoever reads a transcript first).
        //   Ok(None) → the task was NOT `completing` (recovery already terminalized it, or we lost
        //          the live-vs-recovery race): a benign SKIP: yield to the winner, do NOT retry
        //          (the old code returned Err here, making the caller spin as if it were transient).
        //   Ok(Some) → written or already present → proceed to commit the terminal.
        match self.ctx.store.snapshot_result(&SnapshotTaskResultInput {
            background_task_id: task_id.clone(),
            result_text,
            snapshotted_at: now_ms(),
            source_session_id: source_session_id.to_string(),
            ..Default::default()
        }) {
            Err(e) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] snapshot write failed for {task_id} (left completing for recovery): {e}");
                return Ok(false);
            }
            Ok(None) => return Ok(false), // not completing → another path owns the terminal; yield
            Ok(Some(_)) => {
                // A newly persisted result can be missing or malformed tags, which is exactly
                // the candidate set the completed-delivery backfill repairs. Only this task can
                // have become a candidate, so the backfill re-checks only this task.
                ports.mark_completed_delivery_backfill_due(&task_id);
            }
        }
        self.finalize_terminal(
            ports,
            task,
            TaskTransitionEvent::SnapshotCommitted,
            "completed",
            None,
            true,
        )
        .await
    }

    /// Gather a worker declaration or synthesize one from commit evidence. The finalizer
    /// stores the result before marking the task terminal and waking its parent.
    pub async fn ensure_completed_delivery_text(
        &self,
        task: &ManagerTaskRecord,
        _source_session_id: &str,
        candidate: Option<String>,
    ) -> Option<String> {
        if candidate.as_deref().is_some_and(|text| {
            crate::delivery::work_surface_delivery_value(Some(text)).is_object()
        }) {
            return candidate;
        }
        let delivery_required = crate::finalization_contract::contract_agent(task.agent.as_deref())
            .is_some()
            || self
                .ctx
                .store
                .work_item_for_execution(&task.background_task_id)
                .ok()
                .flatten()
                .is_some();
        if !delivery_required {
            return candidate;
        }

        if let Some((worktree, evidence)) = self.completed_undeclared_evidence_for_task(task) {
            return Some(synthesized_commit_evidence_delivery(&worktree, &evidence));
        }
        candidate
    }

    /// Check older runs before describing a zombie/session error as a lost execution. Follow-up runs
    /// reuse the same task and session but reset `started_at`, so a complete declaration before that
    /// boundary is durable delivery evidence even when the newest run produced nothing.
    pub async fn prior_generation_has_delivery_declaration(
        &self,
        task: &ManagerTaskRecord,
    ) -> bool {
        let Some(started_at) = task
            .started_at
            .filter(|started| *started > task.time_created)
        else {
            return false;
        };
        let Some(session_id) = task.session_id.as_deref().filter(|id| !id.is_empty()) else {
            return false;
        };
        let messages = if runs_on_llm_runner(task) {
            Box::pin(self.llm_runner_transcript_for_task(task, session_id, "delivery_review"))
                .await
                .ok()
        } else {
            None
        };
        messages
            .as_deref()
            .is_some_and(|messages| prior_generation_has_complete_declaration(messages, started_at))
    }

    pub async fn failure_notice_line(
        &self,
        task: &ManagerTaskRecord,
        terminal_reason: &str,
        succeeded: bool,
        branch_commits: Option<&crate::delivery_review::TaskBranchCommits>,
    ) -> Option<String> {
        if succeeded {
            return None;
        }
        // Whatever ended the run, commits on the task branch are work the parent can still
        // review and settle. Name them on every failure, not only on the reasons below.
        let branch_line = branch_commits.map(branch_commits_notice_line);
        if !matches!(
            terminal_reason,
            "zombie_start" | INITIAL_PROMPT_UNDELIVERED | "session_error" | "declared_uncommitted"
        ) {
            return branch_line;
        }
        // Check for a complete delivery declaration from an earlier generation before inspecting
        // Git. That declaration is stronger than indirect filesystem evidence and tells the parent
        // to review the existing delivery instead of relaunching it.
        let primary = if self.prior_generation_has_delivery_declaration(task).await {
            Some(
                "a prior generation produced a complete declaration; review the preserved delivery before relaunch"
                    .to_string(),
            )
        } else {
            let task = task.clone();
            git_probe_off_runtime(move || failure_notice_worktree_line(&task))
                .await
                .flatten()
        };
        match (primary, branch_line) {
            (Some(primary), Some(branch)) => Some(format!("{primary}\n{branch}")),
            (primary, branch) => primary.or(branch),
        }
    }

    /// The SHARED terminal core: the SOLE way a task becomes terminal, for EVERY reason
    /// (completion AND every drain). It atomically persists the terminal AND its
    /// finalization intents (`terminalize_with_intents`): an `abort_session` intent when the
    /// task has a live child session (every terminal reason that may leave a runner), and
    /// a `notify_parent` intent when the task has a parent (`succeeded` controls the wake
    /// wording: a Failed terminal wakes a hung parent so it learns its child's fate.
    /// Local tracking is retired at the terminal boundary before eager abort dispatch. The
    /// durable intents survive a crash at that boundary. Returns whether THIS call terminalized.
    pub async fn finalize_terminal(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        event: TaskTransitionEvent,
        terminal_reason: &str,
        last_error: Option<String>,
        succeeded: bool,
    ) -> Result<bool, ManagerOpError> {
        self.finalize_terminal_with_notify(
            ports,
            task,
            event,
            terminal_reason,
            last_error,
            succeeded,
            false,
        )
        .await
    }

    /// `finalize_terminal` with explicit parent-notify suppression. Owner-requested
    /// stops already have a synchronous reply; automatic model moves instead
    /// report the successor, not an intermediate failed execution.
    pub async fn finalize_terminal_with_notify(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        event: TaskTransitionEvent,
        terminal_reason: &str,
        last_error: Option<String>,
        succeeded: bool,
        suppress_parent_notify: bool,
    ) -> Result<bool, ManagerOpError> {
        let Some(tail) = self
            .finalize_terminal_durable(
                ports,
                task,
                event,
                terminal_reason,
                last_error,
                succeeded,
                suppress_parent_notify,
                false,
            )
            .await?
        else {
            return Ok(false);
        };
        self.run_terminal_tail(ports, tail).await;
        Ok(true)
    }

    pub async fn finalize_terminal_durable(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        event: TaskTransitionEvent,
        terminal_reason: &str,
        last_error: Option<String>,
        succeeded: bool,
        suppress_parent_notify: bool,
        preserve_existing_delivery: bool,
    ) -> Result<Option<TerminalTail>, ManagerOpError> {
        self.finalize_terminal_durable_at_row_version(
            ports,
            task,
            event,
            terminal_reason,
            last_error,
            succeeded,
            suppress_parent_notify,
            preserve_existing_delivery,
            None,
            false,
        )
        .await
    }

    pub async fn finalize_terminal_durable_at_row_version(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        event: TaskTransitionEvent,
        terminal_reason: &str,
        last_error: Option<String>,
        succeeded: bool,
        suppress_parent_notify: bool,
        preserve_existing_delivery: bool,
        expected_row_version: Option<i64>,
        cancel_scope: bool,
    ) -> Result<Option<TerminalTail>, ManagerOpError> {
        self.finalize_terminal_durable_with_actor(
            ports,
            task,
            event,
            terminal_reason,
            last_error,
            succeeded,
            suppress_parent_notify,
            preserve_existing_delivery,
            expected_row_version,
            cancel_scope,
            false,
        )
        .await
    }

    pub(crate) async fn finalize_terminal_durable_with_actor(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        event: TaskTransitionEvent,
        terminal_reason: &str,
        last_error: Option<String>,
        succeeded: bool,
        suppress_parent_notify: bool,
        preserve_existing_delivery: bool,
        expected_row_version: Option<i64>,
        cancel_scope: bool,
        operator_cancel: bool,
    ) -> Result<Option<TerminalTail>, ManagerOpError> {
        self.finalize_terminal_durable_inner(
            ports,
            task,
            event,
            terminal_reason,
            last_error,
            succeeded,
            suppress_parent_notify,
            preserve_existing_delivery,
            expected_row_version,
            cancel_scope,
            operator_cancel,
            None,
        )
        .await
    }

    pub(super) async fn finalize_runner_failure(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        event: TaskTransitionEvent,
        terminal_reason: &str,
        last_error: Option<String>,
        suppress_parent_notify: bool,
        run_failure: Option<&super::run_failure::RunFailure>,
    ) -> Result<bool, ManagerOpError> {
        let Some(tail) = self
            .finalize_terminal_durable_inner(
                ports,
                task,
                event,
                terminal_reason,
                last_error,
                false,
                suppress_parent_notify,
                false,
                None,
                false,
                false,
                run_failure,
            )
            .await?
        else {
            return Ok(false);
        };
        self.run_terminal_tail(ports, tail).await;
        Ok(true)
    }

    pub(super) async fn finalize_terminal_durable_inner(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        event: TaskTransitionEvent,
        terminal_reason: &str,
        last_error: Option<String>,
        succeeded: bool,
        suppress_parent_notify: bool,
        preserve_existing_delivery: bool,
        expected_row_version: Option<i64>,
        cancel_scope: bool,
        operator_cancel: bool,
        run_failure: Option<&super::run_failure::RunFailure>,
    ) -> Result<Option<TerminalTail>, ManagerOpError> {
        let task_id = task.background_task_id.clone();
        if self.worker_is_paused(&task_id)
            && !matches!(
                event,
                TaskTransitionEvent::CancelTask | TaskTransitionEvent::SessionDeleted
            )
        {
            return Ok(None);
        }
        let run_state = self.worker_reads.run_state(task);
        let open_refusal = run_state
            .permanent_open_refusal
            .as_ref()
            .filter(|_| run_state.status_run_id().is_none() && run_state.run_sends.is_empty());
        let route_outcome = if open_refusal.is_some() {
            Some(RouteOutcome::LaunchFailed)
        } else if terminal_reason == "quota_model_move" {
            Some(RouteOutcome::Interrupted)
        } else if terminal_reason == crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED
            && broca_quota_record(task)
                .is_some_and(|record| record.get("accountScoped") == Some(&Value::Bool(true)))
        {
            // One exhausted account Broca named: the task failed resumably, but the model
            // route's other accounts may still have room. Keep model health neutral;
            // the account reset is reported separately with this decision's outcome.
            Some(RouteOutcome::Interrupted)
        } else if terminal_reason == crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED {
            last_error
                .as_deref()
                .and_then(crate::worker_liveness::parse_host_rate_limit_text)
                .map(|quota| RouteOutcome::QuotaExhausted {
                    retry_after_secs: quota.retry_after_secs,
                })
                // A Broca worker's quota failure records its reset on the task instead of
                // in a host banner.
                .or_else(|| {
                    broca_quota_record(task)
                        .and_then(|record| record.get("retryAfterSecs").and_then(Value::as_u64))
                        .map(|retry_after_secs| RouteOutcome::QuotaExhausted { retry_after_secs })
                })
        } else if terminal_reason == crate::worker_liveness::MODEL_OUTPUT_TRUNCATED {
            // The model failed the turn, not the transport: charge the route.
            Some(RouteOutcome::Error)
        } else {
            route_outcome_for_terminal(terminal_reason, succeeded)
        };
        let route_outcome_error = last_error.clone();
        let provider_id = task.owner_provider_id.clone().unwrap_or_default();
        let session_id = task.session_id.clone().filter(|s| !s.is_empty());
        let parent_session = task.parent_session_id.clone();

        // Build the finalization intents (stamped at the provider's current epoch, born due).
        // RUN-SCOPED ids (see run_scoped_finalization_ids): a run-stable id would let the
        // plugin's durable effect dedup replay an earlier run's result. The parent's completion
        // notice is not an intent any more: it is an inbox item, keyed by the run in the same way.
        let (abort_id, _) = run_scoped_finalization_ids(task);
        let mut intents = Vec::with_capacity(2);
        // Discarding a paused worker also terminalizes it as cancelled, but only
        // the explicit cancel operation stops its commands.
        if cancel_scope {
            intents.extend(ports.scope_kill_intents(task)?);
        }
        // Broca cannot cancel a session whose log requires a newer writer. An ownership
        // mismatch also forbids cancellation: that session belongs to another sender.
        let session_is_gone = terminal_reason == "session_deleted"
            || terminal_reason == "scope_owner_mismatch"
            || run_state.wal_newer_writer.is_some()
            || run_state
                .scope_send_refusal
                .as_ref()
                .and_then(|v| v.get("code"))
                .and_then(Value::as_str)
                == Some("scope_owner_mismatch");
        if let Some(child) = session_id.as_deref().filter(|_| !session_is_gone) {
            let mut payload = json!({ "target_session_id": child });
            if operator_cancel {
                payload["reason"] = json!(crate::llm_runner_consumer::PERSON_STOPPED);
            }
            intents.push(
                self.finalization_intent(
                    abort_id.clone(),
                    "abort_session",
                    child,
                    &provider_id,
                    "in_process",
                    payload.to_string(),
                )
                .await?,
            );
        }

        let orphan_abort: Option<(String, String)> = if session_id.is_none() {
            match self.completed_create_session_id(&task_id) {
                Ok(landed) => landed.map(|l| (format!("abort-orphan-{task_id}-{l}"), l)),
                Err(error)
                    if error.code == "corrupt_data"
                        && is_substrate_owner(&provider_id).is_none() =>
                {
                    None
                }
                // A failed read does not prove an orphan is absent. Leave the task as it is
                // and report the error rather than treating it as a lost race.
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: terminal for {task_id} ({terminal_reason}) deferred: its create result could not be read: {}",
                        error.message
                    );
                    return Err(error);
                }
            }
        } else {
            None
        };
        if let Some((oid, landed)) = orphan_abort.as_ref() {
            intents.push(
                self.finalization_intent(
                    oid.clone(),
                    "abort_session",
                    landed,
                    &provider_id,
                    "in_process",
                    json!({ "target_session_id": landed }).to_string(),
                )
                .await?,
            );
        }

        let parent_deleted = if terminal_reason == "parent_session_deleted" {
            true
        } else if let Some(parent) = parent_session.as_deref() {
            self.ctx
                .store
                .session_has_deleted_tombstone(parent)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
        } else {
            false
        };
        let notify_parent = parent_session
            .as_deref()
            .filter(|_| !parent_deleted && !suppress_parent_notify);
        let mut completion = None;
        let branch_commits = if succeeded {
            None
        } else {
            let task = task.clone();
            git_probe_off_runtime(move || crate::delivery_review::task_record_branch_commits(&task))
                .await
                .flatten()
        };
        // Persist the same observation the failure notice names, even when no
        // parent notice is sent. Reclaim carries these run-stamped fields.
        if let Some(commits) = branch_commits.as_ref() {
            if let Err(error) = self.record_execution_tip(task, &commits.tip) {
                if error.code == "execution_tip_recording_conflict" {
                    return Ok(None);
                }
                return Err(error);
            }
        }
        if let Some(parent) = notify_parent {
            // The optional work-item annotation may fail open because it does not select a wake
            // transport. Target ownership above may not: deferral is safer than a guessed route.
            let linked_work_item = self
                .ctx
                .store
                .work_item_for_execution(&task.background_task_id)
                .unwrap_or(None);
            let linked_item = linked_work_item
                .as_deref()
                .and_then(|item_id| self.ctx.store.get_item(item_id).ok().flatten());
            let linked_work_item_title = linked_item.as_ref().map(|item| item.title.clone());
            // A plain retry reuses the item's model pin, so refusal advice depends on it.
            let linked_work_item_pin = linked_item.and_then(|item| item.model_pin);
            // Build from the error being committed by this terminal CAS, not the stale value on
            // the pre-transition task snapshot. Retry-exhaustion honesty must reach the wake minted
            // in this same transaction.
            let mut notification_task = task.clone();
            notification_task.last_error = last_error.clone();
            let failure_notice = self
                .failure_notice_line(
                    &notification_task,
                    terminal_reason,
                    succeeded,
                    branch_commits.as_ref(),
                )
                .await;
            let current_result = self
                .ctx
                .store
                .get_result(&task.background_task_id)
                .ok()
                .map(|result| {
                    result.filter(|result| {
                        crate::delivery::current_run_delivery(
                            result,
                            task.started_at.unwrap_or(task.time_created),
                        )
                    })
                });
            let has_delivery = current_result.as_ref().map(Option::is_some);
            let declared = current_result.flatten().and_then(|result| {
                crate::delivery::declared_unfinished(result.result_text.as_deref())
            });
            let recovery_advice = match has_delivery {
                _ if !succeeded && terminal_reason == prefrontal_core::manager::provider_policy::PROVIDER_POLICY_REFUSAL => {
                    prefrontal_core::manager::provider_policy::ProviderPolicyRefusal::from_task(&notification_task)
                        .zip(linked_work_item.as_deref()).map(|(refusal, item)| refusal.retry_advice(item, crate::llm_runner_consumer::refused_send_input(&notification_task), linked_work_item_pin.as_deref()))
                        .unwrap_or_else(|| "Relaunch on a different provider; the same provider refused this input.".into())
                }
                // A Broca worker stopped by its provider's quota keeps its session: say how to
                // resume it, not that its output was lost.
                _ if !succeeded
                    && terminal_reason == crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED
                    && broca_quota_record(task).is_some() =>
                {
                    broca_quota_recovery_advice(&broca_quota_record(task).unwrap_or_default(), notification_task.last_error.as_deref())
                }
                Some(false) if branch_commits.is_some() => {
                    "No delivery was declared, but the commits above are on the task branch; inspect them with work(show) before relaunching.".to_string()
                }
                Some(has_delivery) => terminal_wake_recovery_advice(succeeded, has_delivery),
                None => "Current-run delivery availability could not be read; inspect work(show) before retrying.".to_string(),
            };
            // The payload is built as the legacy completion intent's was. The inbox keeps its
            // text and facts; the board line and failure advice are rendered when the notice
            // is delivered, as the effect path rendered them at dispatch.
            let mut notify_payload = build_notify_payload_with_state(
                &notification_task,
                &run_state,
                parent,
                terminal_reason,
                succeeded,
                false,
                linked_work_item.as_deref(),
                linked_work_item_title.as_deref(),
                failure_notice.as_deref(),
                Some(recovery_advice.as_str()),
                declared.as_ref(),
            );
            if let Some(item_id) = linked_work_item.as_deref() {
                board_notices::attach_board_notice_metadata(
                    &mut notify_payload,
                    parent,
                    &[format!("work:{item_id}")],
                );
            }
            let display_id = linked_work_item
                .clone()
                .unwrap_or_else(|| format!("wi_sk_{task_id}"));
            let mut notice = crate::inbox::family_a::worker_completion_notice(
                &notify_payload,
                &task_id,
                task.started_at.unwrap_or(task.time_created),
                &display_id,
                parent,
            );
            if operator_cancel {
                let title = linked_work_item_title
                    .as_deref()
                    .or(task.description.as_deref())
                    .unwrap_or(&task_id);
                notice.notice.text = format!(
                    "The user cancelled your worker {} ({task_id}). Don't start it again unless they ask for it; if other work needs its result, ask them how to go on.",
                    json!(title)
                );
                notice.notice.source["actor"] = json!("operator");
                // This was an explicit cancellation, not a failure requiring recovery.
                notice.notice.template = None;
                notice.notice.slots.clear();
            }
            completion = Some(notice);
        }

        let require_unbound = session_id.is_none();
        let reason = terminal_reason.to_string();
        match self
            .transition_terminal(
                ports,
                &task_id,
                event,
                &intents,
                completion.as_ref(),
                require_unbound,
                preserve_existing_delivery,
                expected_row_version,
                run_failure,
                move |u| {
                    u.terminal_reason = Some(reason);
                    u.last_error = last_error;
                },
            )
            .await
        {
            Ok(TransitionResult::Applied) => {}
            Ok(TransitionResult::Lost) | Ok(TransitionResult::Illegal { .. }) => return Ok(None),
            // A store error is not a lost compare-and-set: it says nothing about whether another
            // writer finished the task. Report it to the caller instead of returning the same
            // answer as a lost race, which reads as "someone else finished it".
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: terminal transition for {task_id} ({terminal_reason}) failed in the store: {}",
                    error.message
                );
                return Err(error);
            }
        }

        // Freeze terminal facts locally before dispatch. Network delivery stays
        // off terminal cleanup and is recovered independently after a restart.
        let provider_outcome = open_refusal
            .map(|code| crate::routing_wire::ProviderOutcome {
                provider_code: Some(code.clone()),
                ..Default::default()
            })
            .or_else(|| {
                (terminal_reason == crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED)
                    .then(|| broca_quota_record(task))
                    .flatten()
                    .and_then(|record| {
                        Some(crate::routing_wire::ProviderOutcome {
                            account_ref: record["accountRef"].as_str()?.to_string(),
                            credential_id: record["credentialId"].as_str().map(str::to_string),
                            resets_at_ms: record["resetsAtMs"].as_i64(),
                            credential_refusal: None,
                            ..Default::default()
                        })
                    })
                    .or_else(|| {
                        if terminal_reason != "session_error" {
                            return None;
                        }
                        let terminal = broca_provider_retry(task).terminal_provider_outcome?;
                        (run_state.status_run_id() == Some(terminal.run_id.as_str()))
                            .then_some(terminal.provider_outcome)
                    })
            });
        let runner_reports = if (provider_outcome.is_some()
            || matches!(route_outcome, Some(RouteOutcome::QuotaExhausted { .. })))
            && !broca_quota_record(task).is_some_and(|record| record["billingWall"] == true)
        {
            self.runner_reports_admissions_for_task(task)
        } else {
            false
        };
        let (report_outcome, provider_outcome) = crate::routing_report::caller_outcome(
            runner_reports,
            route_outcome.unwrap_or(RouteOutcome::Interrupted),
            provider_outcome,
        );
        let route_outcome = route_outcome.map(|_| report_outcome);
        let modern_report = route_decision_id_for_task(task).is_some_and(|decision| {
            if !self.ctx.store.routing_report_is_registered(&decision).unwrap_or(false) { return false; }
            let local_run = run_state.status_run_id().map(str::to_owned)
                .unwrap_or_else(|| format!("unstarted:{}:{}", task.background_task_id, task.started_at.unwrap_or(task.time_created)));
            let result = if run_state.status_run_id().is_some() {
                crate::routing_report::record_end(&self.ctx.store, task, &run_state, &local_run, report_outcome, provider_outcome.as_ref(), now_ms())
            } else {
                crate::routing_report::enqueue_outcome(&self.ctx.store, &decision, &local_run, &task.background_task_id, report_outcome, provider_outcome.as_ref(), None, now_ms(), false)
            };
            if let Err(error) = result { eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not persist route.report for {decision}: {error}"); }
            true
        });
        if modern_report {
            let runtime = self.clone();
            tokio::spawn(async move {
                if let Err(error) = crate::routing_report::sweep(
                    &runtime.ctx.store,
                    &runtime.ctx.route_cooldown_recorder,
                    now_ms(),
                )
                .await
                {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: terminal route.report sweep: {error}"
                    );
                }
            });
        }
        if let (Some(decision_id), Some(outcome)) =
            (route_decision_id_for_task(task), route_outcome)
        {
            // Interrupted runs cannot express account-reset evidence in route.report
            // without changing affinity. Preserve the existing evidence operations
            // for account fences; ordinary registered outcomes use route.report.
            if !modern_report
                || crate::routing_report::legacy_evidence_required(
                    outcome,
                    provider_outcome.as_ref(),
                )
            {
                let recorder =
                    crate::routing_cooldown::task_recorder(&self.ctx.route_cooldown_recorder, task);
                let outcome_task_id = task_id.clone();
                tokio::spawn(async move {
                    let report = if let Some(provider) = provider_outcome {
                        recorder
                            .set_decision_outcome_with_provider(
                                &decision_id,
                                outcome,
                                route_outcome_error,
                                provider,
                            )
                            .await
                    } else {
                        recorder
                            .set_decision_outcome(&decision_id, outcome, route_outcome_error)
                            .await
                    };
                    if let Err(error) = report {
                        eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: dropped route decision outcome for {outcome_task_id}: {error}"
                    );
                    }
                });
            }
        }

        if succeeded && terminal_reason == "completed" {
            #[cfg(any(test, feature = "test-support"))]
            let gate = {
                let mut gate = TERMINAL_SNAPSHOT_GATE.lock().unwrap();
                if gate.as_ref().is_some_and(|(id, _, _)| id == &task_id) {
                    gate.take()
                } else {
                    None
                }
            };
            #[cfg(any(test, feature = "test-support"))]
            if let Some((_, reached, release)) = gate {
                reached.wait().await;
                release.wait().await;
            }
            self.capture_delivery_snapshot_best_effort(&task_id).await;
        }

        // A worker that cannot run another turn cannot consume completion wakes from workers it
        // launched. The terminal CAS already recorded a durable cascade row; drain it through the
        // ordinary cancel path without blocking this parent's terminalization.
        self.enqueue_terminal_child_cancellations(ports, task);

        // A lane pin is caller-held and dies with its frame; the frame is this task, so its
        // in-memory pin and served-material entries go here rather than accumulating for the
        // daemon's lifetime (one entry per sidekick launch otherwise).
        crate::sidekick::task_role_pin::drop_lane_pin(&task_id);
        // Completed and errored runs remain resumable on the same session. Only
        // cancellation or deletion retires that session at the terminal boundary.
        if matches!(
            terminal_reason,
            "cancelled" | "session_deleted" | prefrontal_core_store::replaced_computer::CODE
        ) {
            if let Some(session_id) = session_id.as_deref() {
                crate::persona::role::pin::store::release_spawn_session(session_id);
            }
        }

        Ok(Some(TerminalTail {
            session_id,
            abort_id,
            orphan_abort,
        }))
    }

    /// The terminal transaction leaves a pending request even if this process stops before Git or
    /// the checkout can be read. Publication changes the request and its snapshot together.
    pub async fn capture_delivery_snapshot_best_effort(&self, background_task_id: &str) {
        let request = match self.ctx.store.delivery_capture_request(background_task_id) {
            Ok(Some(request)) => Arc::new(request),
            Ok(None) => return,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN delivery snapshot key lookup failed for {background_task_id}: {error}"
                );
                return;
            }
        };
        let store = Arc::clone(&self.ctx.store);
        let capture_request = Arc::clone(&request);
        let reason = match tokio::task::spawn_blocking(move || {
            capture_delivery_snapshot(store.as_ref(), &capture_request)
        })
        .await
        {
            Ok(Ok(_)) => return,
            Ok(Err(error)) => error.to_string(),
            Err(error) => error.to_string(),
        };
        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN delivery snapshot capture failed for {background_task_id}: {reason}");
        if let Err(error) = self
            .ctx
            .store
            .record_delivery_capture_failure(&request, &reason)
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN delivery snapshot failure could not be recorded for {background_task_id}: {error}");
        }
    }

    pub async fn dispatch_terminal_abort_with_timeout(
        &self,
        ports: &dyn WorkPorts,
        intent_id: &str,
        label: &str,
    ) {
        let Ok(Some(abort)) = self.ctx.store.get_intent(intent_id) else {
            return;
        };
        #[cfg(any(test, feature = "test-support"))]
        if BLOCK_TERMINAL_ABORT_INTENT
            .lock()
            .expect("abort test hook poisoned")
            .as_deref()
            == Some(intent_id)
        {
            std::future::pending::<()>().await;
        }
        let rt = ports.clone_work_ports();
        let watch_intent = intent_id.to_string();
        let mut handle = tokio::spawn(async move {
            rt.dispatch_recorded_intent_by_owner(&abort).await;
        });
        match tokio::time::timeout(
            Duration::from_millis(TERMINAL_ABORT_DISPATCH_TIMEOUT_MS),
            &mut handle,
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(join)) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] terminal {label} abort dispatch {watch_intent} panicked: {join}"
            ),
            Err(_) => {
                handle.abort();
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] terminal {label} abort dispatch {watch_intent} timed out; cleanup continues"
                );
            }
        }
    }

    pub async fn run_terminal_tail(&self, ports: &dyn WorkPorts, tail: TerminalTail) {
        if tail.session_id.is_some() {
            self.dispatch_terminal_abort_with_timeout(ports, &tail.abort_id, "child")
                .await;
        }
        if let Some((oid, _)) = tail.orphan_abort.as_ref() {
            self.dispatch_terminal_abort_with_timeout(ports, oid, "orphan")
                .await;
        }
    }

    pub fn terminal_parent_notify_decision(&self, intent: &EffectIntent) -> NotifyDeliveryDecision {
        if intent.effect_type != "notify_parent" {
            return NotifyDeliveryDecision::Deliver;
        }
        match self
            .ctx
            .store
            .recheck_worker_stall_notice(&intent.effect_id, now_ms())
        {
            Ok(true) => {}
            Ok(false) => return NotifyDeliveryDecision::Suppressed,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] deferring stall notice {}: {error}",
                    intent.effect_id
                );
                return NotifyDeliveryDecision::Deferred;
            }
        }
        match self
            .ctx
            .store
            .recheck_completion_notice(&intent.effect_id, now_ms())
        {
            Ok(true) => {}
            Ok(false) => return NotifyDeliveryDecision::Suppressed,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] deferring completion {}: {error}",
                    intent.effect_id
                );
                return NotifyDeliveryDecision::Deferred;
            }
        }
        let Some(target_session) = intent.target_session.as_deref() else {
            return NotifyDeliveryDecision::Deliver;
        };
        let parent = match self.ctx.store.get_task_by_session(target_session) {
            Ok(parent) => parent,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: deferring notify {} because target task state could not be read: {error}",
                    intent.effect_id
                );
                return NotifyDeliveryDecision::Deferred;
            }
        };
        let Some(parent) = parent else {
            // Human primary sessions are not manager_task rows and remain eligible for delivery.
            return NotifyDeliveryDecision::Deliver;
        };
        let state = parent
            .task_state
            .as_deref()
            .unwrap_or(&parent.status_snapshot);
        if !is_terminal_state_token(state) {
            return NotifyDeliveryDecision::Deliver;
        }

        let outcome = IntentOutcome::Terminal {
            error_code: Some(PARENT_TERMINAL_SUPPRESSED.to_string()),
            error_json: Some(
                json!({
                    "code": PARENT_TERMINAL_SUPPRESSED,
                    "targetSessionId": target_session,
                    "targetTaskId": parent.background_task_id,
                })
                .to_string(),
            ),
        };
        let settled = match intent.status {
            EffectStatus::SentPending => self.ctx.store.settle_intent(
                &intent.effect_id,
                intent.intent_epoch,
                &outcome,
                now_ms(),
            ),
            EffectStatus::OutcomeUnknown | EffectStatus::WaitingOnRun => self
                .ctx
                .store
                .resolve_reconciled_intent(&intent.effect_id, &outcome, now_ms()),
            _ => return NotifyDeliveryDecision::Suppressed,
        };
        match settled {
            Ok(_) => NotifyDeliveryDecision::Suppressed,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: deferring notify {} because terminal-parent suppression could not settle: {error}",
                    intent.effect_id
                );
                NotifyDeliveryDecision::Deferred
            }
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub static BLOCK_TERMINAL_ABORT_INTENT: Mutex<Option<String>> = Mutex::new(None);

#[cfg(any(test, feature = "test-support"))]
type SnapshotGate = (String, Arc<tokio::sync::Barrier>, Arc<tokio::sync::Barrier>);

#[cfg(any(test, feature = "test-support"))]
pub static TERMINAL_SNAPSHOT_GATE: Mutex<Option<SnapshotGate>> = Mutex::new(None);
