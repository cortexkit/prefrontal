use crate::clock::now_ms;
pub use crate::core_config::quiet_hours::{parse_hhmm, QUIET_HOURS_PATH};
use crate::task_lifecycle::work_service::WorkService;
use prefrontal_core::effects::EffectStore;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde::Deserialize;
use std::path::Path;

#[cfg(any(test, feature = "test-support"))]
use crate::effect_dispatch::dispatch_one;
use crate::effect_dispatch::EffectDispatchInput;
#[cfg(any(test, feature = "test-support"))]
use crate::effect_dispatch::EffectExecutor;
use crate::heap_future::heap_future;
use crate::llm_runner_consumer::service_items::route_identity_for_task;
use crate::op_error::ManagerOpError;
use crate::routing_cooldown::RouteCooldownRecorder;
use crate::routing_cooldown::RouteCooldownUpdate;
use crate::task_lifecycle::broca_provider_retry::broca_provider_retry_at;
use crate::task_lifecycle::work_delivery_items::slot_prompt;
use crate::task_lifecycle::work_delivery_items::GateEvalResult;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::is_terminal_state_token;
use crate::task_lifecycle::work_prompt_items::task_project_root;
use crate::task_lifecycle::work_prompt_items::task_session_directory;
use crate::task_lifecycle::work_prompt_items::AwaitingCheck;
use crate::task_lifecycle::work_prompt_items::ContractCheck;
use crate::task_lifecycle::work_session_items::BrocaStallObservation;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::runs_on_llm_runner;
use crate::work_run_state::worker_substrate;
use crate::worker_liveness::service_items::completed_undeclared_worktree_observation;
use crate::worker_liveness::service_items::revival_generation_check_state;
use crate::worker_liveness::service_items::task_has_commit_contract;
use crate::worker_liveness::service_items::worker_nudge_payload;
use crate::worker_liveness::service_items::PendingToolIdleArm;
use crate::worker_liveness::service_items::MAX_STALL_NUDGE_ATTEMPTS;
use crate::worker_liveness::service_items::SILENT_HANG_ROUTE_COOLDOWN_MS;
use crate::worker_liveness::service_items::STALL_CONTINUATION_PROMPT;
use crate::worker_liveness::service_items::STALL_NUDGE_AFTER_MS;
use crate::worker_liveness::service_items::STALL_NUDGE_INTERVAL_MS;
use crate::worker_liveness::service_items::STALL_TERMINALIZE_AFTER_MS;
use crate::worker_liveness::service_items::WORKER_POST_PROMPT_QUIET_MS;
use crate::worker_liveness::stall_watchdog::{ProgressProbe, StallProbe};
use crate::worker_run_limits::INITIAL_PROMPT_UNDELIVERED;
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::AskPurpose;
use prefrontal_core::ask::types::AskRequest;
use prefrontal_core::effects::dispatch::DispatchOutcome;
#[cfg(any(test, feature = "test-support"))]
use prefrontal_core::effects::dispatch::EpochMirror;
use prefrontal_core::effects::types::EffectIntent;
use prefrontal_core::effects::types::EffectStatus;
use prefrontal_core::manager::candidacy::CandidateReason;
use prefrontal_core::manager::canonical::CanonicalMessage;

fn probe_recorded(
    probe: &dyn StallProbe,
    task: &str,
    worktree: &crate::worktree::TaskWorktree,
    deadline: std::time::Instant,
    confirm: bool,
) -> ProgressProbe {
    let root = Path::new(&worktree.path);
    if !root.is_dir() {
        return ProgressProbe::default();
    }
    let unavailable = |reason| ProgressProbe {
        worktree_present: true,
        unavailable: Some(reason),
        ..Default::default()
    };
    let guard = match crate::git_policy::worker::task_scope(worktree, task) {
        Ok(guard) => guard,
        Err(reason) => return unavailable(reason),
    };
    let progress = if confirm {
        probe.confirm_progress(root, &worktree.base_sha, deadline)
    } else {
        probe.progress(root, &worktree.base_sha, deadline)
    };
    guard.refusal().map_or(progress, unavailable)
}
use prefrontal_core::manager::canonical::CanonicalPart;
use prefrontal_core::manager::completion_gate::CompletionDecision;
use prefrontal_core::manager::session_status::CanonicalStatus;
use prefrontal_core::manager::session_status::WaitingOn;
use prefrontal_core::manager::store::TaskCasOutcome;
use prefrontal_core::manager::store::TaskStateUpdate;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::WorkerSubstrate;
use prefrontal_core::manager::BROCA_SUBSTRATE_OWNER;
use serde_json::json;
use serde_json::Value;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
#[cfg(any(test, feature = "test-support"))]
use std::sync::Mutex;

use super::owned_stall::RunnerWait;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StallNoticeOutcome {
    Sent,
    SuppressedOwned,
    Failed,
}

impl WorkService {
    pub fn clear_pending_session_error(&self, session_id: &str) {
        let mut map = crate::session_lock!(self.candidacy, Candidacy);
        if let Some(c) = map.get_mut(session_id) {
            c.pending_error = None;
        }
    }

    /// The stall watchdog ladder: for each SOFT-GATED session
    /// (the gate returned Wait* and no activity has cleared it), once it has been soft-
    /// gated ≥ STALL_NUDGE_AFTER_MS, send up to MAX_STALL_NUDGE_ATTEMPTS continuation
    /// nudges (a `prompt_session` effect re-prompting the worker to finish); past
    /// STALL_TERMINALIZE_AFTER_MS soft-gated, terminalize it `stalled` (resumeAllowed), but
    /// not before a nudge reached it and had its time, or none could be sent for a quarter of an
    /// hour. The computer's sleep doesn't count.
    /// Activity clears the soft-gate (handled in the candidacy fold), resetting the ladder.
    pub async fn worker_liveness_run_stall_ladder(&self, ports: &dyn WorkPorts, now: i64) {
        // Snapshot the soft-gated sessions + their ladder state.
        // `soft_gated_ms` here is only the cheap pre-filter (is it gated long enough to consider);
        // the LADDER decision re-reads the CURRENT age + attempts after the await-heavy re-gate
        // (the snapshot could go stale if activity resets the gate mid-eval).
        struct Stalled {
            session_id: String,
            provider_id: String,
            soft_gated_ms: i64,
            reason: String,
        }
        let stalled: Vec<Stalled> = {
            let map = crate::session_lock!(self.candidacy, Candidacy);
            map.iter()
                .filter_map(|(sid, c)| {
                    let since = c.soft_gate_since?;
                    Some(Stalled {
                        session_id: sid.clone(),
                        provider_id: c.owner_provider_id.clone(),
                        soft_gated_ms: self.awake.awake_between(since, now),
                        reason: c.soft_gate_reason.clone().unwrap_or_default(),
                    })
                })
                .collect()
        };
        for s in stalled {
            let infra_gate = s.reason == "ask_read_error" || s.reason == "gate_read_error";
            let is_contract_gate = s
                .reason
                .starts_with(crate::finalization_contract::CONTRACT_REASON_PREFIX);
            // Only ordinary stalls age into this ladder. Younger stalls have
            // no possible action, so they don't need a pause or send-state read.
            if !infra_gate && !is_contract_gate && s.soft_gated_ms < STALL_NUDGE_AFTER_MS {
                continue;
            }
            if self.worker_session_is_paused(&s.session_id)
                || self.worker_session_delivery_blocked(&s.session_id)
            {
                self.forget_blocked_stall_nudge(&s.session_id);
                continue;
            }
            // INFRASTRUCTURE soft-gates (ask-store / transcript-todos read faults) are NOT
            // workflow stalls: re-probe them EVERY drain tick (not after the 5-min STALL_NUDGE
            // wait) so a transient blip self-heals quickly instead of stranding the session out of
            // the fast tick's candidacy for minutes. The re-gate's own success path clears the
            // soft-gate; a still-failing read returns blocked/Err below → skip (never nudged or
            // stall-terminalized: gate_read_error escalates via drain_unreadable_providers, and an
            // ask-store blip must never terminalize a live session). This both fixes the strand and
            // keeps the stall ladder from acting on an infra-blocked-but-healthy task.
            if infra_gate {
                let _ = self
                    .run_gate_eval_permitted(
                        ports,
                        &s.session_id,
                        &s.provider_id,
                        CandidateReason::Idle,
                    )
                    .await;
                continue;
            }
            // RE-CHECK under the lock immediately before acting: the snapshot above is
            // stale (a fast tick / activity event may have cleared the soft-gate between the
            // snapshot and now, meaning the task RESUMED). also skip a task awaiting a
            // parent answer (it is legitimately blocked, NOT stalled: terminalizing it
            // would cancel a task whose parent just hasn't replied yet).
            if !self.stall_action_still_valid(&s.session_id) {
                continue;
            }
            if self.is_task_awaiting_parent(&s.session_id) {
                continue;
            }
            if let Ok(Some(task)) = self.ctx.store.get_task_by_session(&s.session_id) {
                if self
                    .worker_runner_wait(ports, &task, &s.session_id, now)
                    .await
                {
                    self.forget_blocked_stall_nudge(&s.session_id);
                    continue;
                }
                if let Some(messages) = self.liveness_transcript_as(&task, "stall_ladder").await {
                    if self.pending_tool_suppresses_arm(
                        &s.session_id,
                        &s.provider_id,
                        &messages,
                        PendingToolIdleArm::RevivalContinuation,
                        now,
                    ) {
                        continue;
                    }
                    if crate::worker_liveness::newest_assistant_provider_quota(&messages).is_some()
                    {
                        drop(messages);
                        if let Some(fresh_messages) =
                            crate::llm_runner_consumer::observation::fresh(
                                self.liveness_transcript_as(&task, "stall_ladder"),
                            )
                            .await
                        {
                            if self
                                .terminalize_provider_quota_from_messages(
                                    ports,
                                    &s.session_id,
                                    &fresh_messages,
                                )
                                .await
                            {
                                continue;
                            }
                        } else {
                            continue;
                        }
                    }
                }
            }
            // RE-GATE on the slow cadence: before nudging/terminalizing, run a FRESH gate eval.
            // A task soft-gated on (say) incomplete todos that since produced a stop + completed
            // todos, but whose clearing TurnEnded/TodoUpdated event was MISSED (a restart, a
            // hidden-reasoning provider): would otherwise be nudged or stall-terminalized
            // despite being done. A fresh re-gate completes it instead (self-heal). FAIL-CLOSED:
            // skip the ladder on a COMPLETED gate (handled) AND on Ok(None) (a gate eval is
            // already in flight → do not act on stale soft-gate state) AND on Err (a read error
            // → do not terminalize a live session from a failed read). Only a fresh, decisive,
            // not-complete gate falls through to the nudge/terminalize ladder.
            // Capture the FRESH gate decision: the zombie-kill branch below must key off THIS,
            // not the stale snapshot reason: a task soft-gated `missing_output` whose
            // output-clearing event was missed now re-gates to WaitMissingStop (it HAS output),
            // and zombie-killing it off the stale reason would discard real work.
            let fresh_gate = match self
                .run_gate_eval_permitted(
                    ports,
                    &s.session_id,
                    &s.provider_id,
                    CandidateReason::Idle,
                )
                .await
            {
                Ok(Some(r)) if r.completed => continue, // re-gate completed it → done
                Ok(Some(r)) if r.blocked => continue,   // awaiting parent / ask-read error → skip
                // The gate DECIDED Complete but run_completion_path did NOT terminalize (completed
                // == false): e.g. claim_completion LOST the running→completing CAS to an unrelated
                // metadata write. The task is DONE, not stalled: skip the ladder (the normal gate
                // path retries the claim next tick). Without this, a lost-claim Complete would fall
                // through to nudge/terminalize and CANCEL a task the gate just proved finished.
                Ok(Some(r)) if r.decision == CompletionDecision::Complete => continue,
                Ok(Some(r)) => r, // The task is definitely not complete, so run the nudge and terminalize checks below.
                Ok(None) | Err(_) => continue, // gate in flight / read error → skip pass
            };
            // FINAL re-check after the gate await: activity could have cleared the soft-gate, or
            // an ask could have become active, DURING the gate eval. Re-validate both before any
            // nudge/terminalize so the ladder never acts on state that went stale mid-eval.
            // FAIL-CLOSED on the ask read: an Awaiting OR Unknown (read-error) result skips the
            // ladder; never nudge/terminalize a task that might be blocked on its parent.
            if !self.stall_action_still_valid(&s.session_id)
                || !matches!(
                    self.session_awaiting_parent(&s.session_id),
                    AwaitingCheck::NotAwaiting
                )
            {
                continue;
            }
            // COMPLETING-FENCE for the nudge: a row whose finalize is in progress (or failed and
            // left it `completing` with a lingering soft_gate) must NOT get a continuation nudge
            //: it is about to be aborted. The terminalize drains are already fenced from
            // completing; this fences the nudge path too.
            match self.ctx.store.get_task_by_session(&s.session_id) {
                Ok(Some(task))
                    if task.task_state.as_deref() == Some("completing")
                        || crate::awaited_work::holds_stall_reminders(
                            &self.ctx.store,
                            &task.background_task_id,
                            now,
                        ) =>
                {
                    continue
                }
                Ok(_) => {}
                Err(error) => {
                    eprintln!(
                        "[liveness] completing-task read failed for {}: {error}; holding the ladder",
                        s.session_id
                    );
                    continue;
                }
            }
            // CONTRACT LADDER: a session whose CURRENT soft-gate reason is `contract:{kind}` was
            // gated by the finalization contract (the fresh re-gate above just re-evaluated it:
            // reaching here means the contract STILL fails; a now-satisfied contract would have
            // completed and hit the `continue` above). Its semantics differ from the stall ladder
            // on every axis: nudge IMMEDIATELY (no 5-min stall delay: the worker thinks it is
            // done and will not resume on its own), interval-gate on its own clock, cap at
            // CONTRACT_MAX_NUDGE_ATTEMPTS DELIVERED nudges, then park a blocking parent ask
            // (attempt-based, not the stall time ceiling). The
            // active-children wait never consumes the budget (the gate re-arms attempts=0 for it).
            let contract_state = {
                let map = crate::session_lock!(self.candidacy, Candidacy);
                map.get(&s.session_id).and_then(|c| {
                    let reason = c.soft_gate_reason.as_deref()?;
                    if !reason.starts_with(crate::finalization_contract::CONTRACT_REASON_PREFIX) {
                        return None;
                    }
                    Some((
                        c.contract_nudge_attempts,
                        c.contract_last_nudge_ms,
                        c.contract_nudge_text.clone(),
                        c.contract_refusal.clone(),
                    ))
                })
            };
            if let Some((attempts, last_nudge, nudge_text, refusal)) = contract_state {
                self.drive_contract_stall_action(
                    ports,
                    &s.session_id,
                    &s.provider_id,
                    attempts,
                    last_nudge,
                    nudge_text.as_deref(),
                    refusal.as_deref(),
                    now,
                )
                .await;
                continue; // contract path fully handled; never falls into the stall/zombie ladder
            }
            // ZOMBIE-START (TS handleZombieStartIfNeeded): a task whose FRESH re-gate still shows
            // NO output (WaitNoOutput) produced nothing: the launch itself failed (likely a bad
            // route). Nudging a session that never did anything is pointless, so fail it FAST as
            // zombie_start (no nudge ladder), resumeAllowed so the parent/router can re-dispatch.
            // Keyed on the FRESH decision (NOT the stale snapshot reason): a task soft-gated
            // `missing_output` that since produced output (clearing event missed) now re-gates to
            // WaitMissingStop and falls through to the stall ladder instead of losing its work.
            if fresh_gate.decision == CompletionDecision::WaitNoOutput {
                // EXEMPT a task whose INITIAL PROMPT is still unsettled: it produced no output only
                // because its first task message has not landed yet (a transient send-failure being
                // redriven). Killing it as a zombie here would discard a worker that never actually
                // got its work. The initial-prompt intent has its OWN bounded deadline; if it never
                // lands, it settles terminal and the NEXT sweep (no longer exempt) zombie-fails the
                // task. (Mirrors the stall-nudge unsettled-prompt skip below.)
                if self.prompt_intent_pending_or_unreadable(&s.session_id) {
                    continue;
                }
                self.terminalize_zombie(ports, &s.session_id, fresh_gate.silent_hang_duration_ms)
                    .await;
                continue;
            }
            // RE-READ the CURRENT soft-gate age + attempts before the ladder decision: the snapshot
            // `s.soft_gated_ms`/`s.attempts` were captured BEFORE the await-heavy fresh re-gate, and
            // activity during that await could have cleared the old soft-gate and the gate re-armed a
            // NEW one at `now` (soft_gated_ms ≈ 0). Acting on the stale age would prematurely
            // nudge/terminalize a task that just became active again. stall_action_still_valid only
            // confirms "still soft-gated", not that the age is current. None → resumed/gone (skip).
            let (cur_since, cur_attempts, nudged_at, blocked_at) = {
                let map = crate::session_lock!(self.candidacy, Candidacy);
                match map.get(&s.session_id).and_then(|c| {
                    let since = c.soft_gate_since?;
                    let (nudged, blocked) = (c.stall_nudged_at, c.stall_nudge_blocked_at);
                    Some((since, c.stall_nudge_attempts, nudged, blocked))
                }) {
                    Some(v) => v,
                    None => continue, // no longer soft-gated → resumed/gone; skip the ladder.
                }
            };
            let cur_soft_gated_ms = self.awake.awake_between(cur_since, now);
            if cur_soft_gated_ms < STALL_NUDGE_AFTER_MS {
                continue; // freshly reset by activity during the gate await → not stalled yet.
            }
            // STALL LADDER (task HAS output, just not done): terminalize ONLY past the hard time
            // ceiling. Terminalize must NOT be gated on `attempts >= MAX`: a nudge fires at most
            // once per STALL_NUDGE_INTERVAL_MS, but the slow sweep runs every ~30s, so an
            // attempts-OR-terminalize would have consumed the 2-nudge budget in ~1 min and killed a
            // healthy-but-slow task at ~6 min, making the 20-min ceiling dead. The time ceiling
            // triggers it, and attempts caps how many NUDGES are sent.
            // The ceiling can pass without a nudge, for example while the runner refused to take
            // one. Then the worker still gets one, and the time to answer it. But a worker that no
            // nudge can reach would keep its place forever, so the ladder tries only for as long as
            // it takes from the first nudge to the ceiling.
            let since_nudge = nudged_at
                .filter(|_| cur_attempts > 0)
                .map(|at| self.awake.awake_between(at, now));
            let out_of_reach = blocked_at.is_some_and(|at| {
                self.awake.awake_between(at, now)
                    >= STALL_TERMINALIZE_AFTER_MS - STALL_NUDGE_AFTER_MS
            });
            // A message stuck in a run that has ended never settles, so only a young prompt can
            // keep the worker here.
            if cur_soft_gated_ms >= STALL_TERMINALIZE_AFTER_MS
                && (out_of_reach || since_nudge.is_some_and(|age| age >= STALL_NUDGE_INTERVAL_MS))
                && !self.undeclared_idle_prompt_pending_or_unreadable(&s.session_id, now)
            {
                self.terminalize_stalled(ports, &s.session_id).await;
                continue;
            }
            // NUDGE budget exhausted but not yet at the ceiling → wait out the rest of the window
            // WITHOUT nudging (the task keeps its slot; it is terminalized past the ceiling if it
            // never resumes). Do not nudge again, do not terminalize early.
            if cur_attempts >= MAX_STALL_NUDGE_ATTEMPTS {
                continue;
            }
            // INTERVAL-GATE the next nudge: only nudge once cur_soft_gated_ms has reached
            // STALL_NUDGE_AFTER_MS + cur_attempts*interval, so the bounded budget is SPREAD across
            // the window (nudge #1 at 5 min, #2 at 10 min) instead of fired on consecutive sweeps.
            if cur_soft_gated_ms
                < STALL_NUDGE_AFTER_MS + (cur_attempts as i64) * STALL_NUDGE_INTERVAL_MS
                || since_nudge.is_some_and(|age| age < STALL_NUDGE_INTERVAL_MS)
            {
                continue; // too soon for the next nudge in the ladder
            }
            // SKIP a new nudge if a prior stall nudge to THIS session is still unsettled (a provider
            // outage left the last prompt_session intent sent_pending). Without this, every 30s tick
            // would insert a NEW timestamped stall-nudge effect_id → unbounded effect_intent growth
            // during a sustained outage (the existing unsettled row redrives / hits its deadline).
            // Mirrors run_parent_renudge's has_unsettled_intent_for_target guard.
            let sent = !self.prompt_intent_pending_or_unreadable(&s.session_id)
                && self
                    .send_stall_nudge(ports, &s.session_id, &s.provider_id)
                    .await;
            // Advance the stall-nudge budget ONLY when the nudge was at least sent: a NotSent/
            // errored nudge never reached the worker, so counting it could exhaust
            // MAX_STALL_NUDGE_ATTEMPTS and stall-terminalize a task that never got a reminder.
            if let Some(c) = crate::session_lock!(self.candidacy, Candidacy).get_mut(&s.session_id)
            {
                if sent {
                    c.stall_nudge_attempts += 1;
                    c.stall_nudged_at = Some(now);
                    c.stall_nudge_blocked_at = None;
                } else {
                    c.stall_nudge_blocked_at.get_or_insert(now);
                }
            }
        }
    }

    /// A pause, an account wait or a runner outage explains why a worker stands still. Once it is
    /// over, the worker gets a nudge again before anything ends it.
    fn forget_blocked_stall_nudge(&self, session_id: &str) {
        if let Some(c) = crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id) {
            c.stall_nudge_blocked_at = None;
        }
    }

    pub fn is_finalization_nudge(&self, effect_id: &str) -> bool {
        [
            "contract-nudge-",
            "committed-idle-finalize-",
            "undeclared-idle-finalize-",
            "mason-report-fallback-",
        ]
        .iter()
        .any(|prefix| effect_id.starts_with(prefix))
    }

    // A queued reminder can become obsolete after it was armed. Do not redrive it
    // while a report is unknown, and retire it when the declaration has arrived.
    pub async fn hold_mason_finalization_nudge_intent(
        &self,
        ports: &dyn WorkPorts,
        intent: &EffectIntent,
    ) -> bool {
        if intent.effect_type != "prompt_session" || !self.is_finalization_nudge(&intent.effect_id)
        {
            return false;
        }
        let Some(session_id) = intent.target_session.as_deref() else {
            return true;
        };
        let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) else {
            return true;
        };
        if self.worker_is_paused(&task.background_task_id) {
            return true;
        }
        // The worker already answers this reminder, so its report stays unknown until that run
        // ends. Holding a delivered prompt as unknown would report a delivery backlog meanwhile.
        if crate::llm_runner_consumer::settle_paused_prompt_from_run_record(
            &self.ctx.store,
            intent,
            now_ms(),
        )
        .unwrap_or(false)
        {
            return true;
        }
        match self
            .refresh_mason_nudge_contract(ports, &task, session_id)
            .await
        {
            Some(ContractCheck::Satisfied | ContractCheck::NotApplicable) => {
                let _ = self.ctx.store.supersede_intent_with_reason(
                    &intent.effect_id,
                    "declaration_already_received",
                    now_ms(),
                );
                true
            }
            Some(ContractCheck::Unknown | ContractCheck::ImmediateTerminal { .. }) => true,
            Some(ContractCheck::Failed { .. }) | None => false,
        }
    }

    // None preserves legacy nudges; Unknown means a schema-backed worker must be
    // allowed to finish reporting before any reminder or parent escalation is minted.
    pub async fn refresh_mason_nudge_contract(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
    ) -> Option<ContractCheck> {
        self.refresh_mason_nudge_contract_at(ports, task, session_id, now_ms())
            .await
    }

    pub async fn refresh_mason_nudge_contract_at(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        now: i64,
    ) -> Option<ContractCheck> {
        if self.worker_is_paused(&task.background_task_id) {
            return Some(ContractCheck::Unknown);
        }
        if !runs_on_llm_runner(task) {
            return None;
        }
        if heap_future(|| self.worker_runner_wait(ports, task, session_id, now)).await {
            return Some(ContractCheck::Unknown);
        }
        if !task_has_commit_contract(task) {
            return None;
        }
        let Some(prepared) = self.prepare_mason_report_state(task).await else {
            return Some(ContractCheck::Unknown);
        };
        let task = &prepared;
        let anchor = task.started_at.unwrap_or(task.time_created);
        let state = parse_llm_runner_run_state(task);
        if !state
            .mason_run_anchors
            .iter()
            .chain(state.mason_send_anchors.iter())
            .any(|(run, at)| {
                crate::finalization_contract::mason_run_in_task_window(task, &state, run, *at)
            })
            && !crate::finalization_contract::mason_report_fallback(task)
        {
            return crate::finalization_contract::mason_submit_tool_offered(task)
                .then_some(ContractCheck::Unknown);
        }
        // A cached missing-contract decision can outlive the submitting turn. Read its
        // report before spending a nudge budget or acting on the cached wording.
        heap_future(|| self.capture_pending_mason_reports(task)).await;
        let Ok(Some(fresh)) = self.ctx.store.get_task(&task.background_task_id) else {
            return Some(ContractCheck::Unknown);
        };
        let state = parse_llm_runner_run_state(&fresh);
        // With no live run, a steer admitted into the run that has ended has no turn left to
        // land in. As for the status poll, it must not hold this reminder indefinitely: the
        // reminder's own send first confirms that steer or carries its text forward
        // (`fold_undelivered_steers`).
        if fresh.started_at.unwrap_or(fresh.time_created) > anchor
            || crate::finalization_contract::mason_reports_pending(&fresh)
            || !state.queued_send_ids.is_empty()
            || !state.queued_submission_ids.is_empty()
            || state.delivering_after_completed_run()
            || !state.pending_answer_ids.is_empty()
            || state.active_run_id.is_some()
        {
            return Some(ContractCheck::Unknown);
        }
        let Some(messages) = heap_future(|| self.liveness_transcript(&fresh)).await else {
            return Some(ContractCheck::Unknown);
        };
        let check =
            heap_future(|| self.check_finalization_contract(ports, session_id, &messages)).await;
        if self.worker_is_paused(&task.background_task_id)
            || !matches!(
                self.session_awaiting_parent(session_id),
                AwaitingCheck::NotAwaiting
            )
        {
            return Some(ContractCheck::Unknown);
        }
        if matches!(
            check,
            ContractCheck::Satisfied | ContractCheck::NotApplicable
        ) {
            if let Some(candidate) = self
                .candidacy
                .lock()
                .expect("candidacy poisoned")
                .get_mut(session_id)
            {
                if candidate.soft_gate_reason.as_deref().is_some_and(|reason| {
                    reason.starts_with(crate::finalization_contract::CONTRACT_REASON_PREFIX)
                }) {
                    candidate.soft_gate_since = None;
                    candidate.soft_gate_reason = None;
                    candidate.contract_nudge_text = None;
                    candidate.contract_refusal = None;
                    candidate.contract_nudge_attempts = 0;
                    candidate.contract_last_nudge_ms = None;
                }
            }
        }
        Some(check)
    }

    /// A contract failure cannot distinguish a broken worker from a worker obeying a parent
    /// hold. Keep its session and worktree recoverable; only the parent may decide to cancel it.
    pub async fn drive_contract_stall_action(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        provider_id: &str,
        attempts: u32,
        last_nudge: Option<i64>,
        nudge_text: Option<&str>,
        refusal: Option<&str>,
        now: i64,
    ) {
        if self.worker_session_is_paused(session_id) || self.runner_outage_for_session(session_id) {
            return;
        }
        if !matches!(
            self.session_awaiting_parent(session_id),
            AwaitingCheck::NotAwaiting
        ) || self.undeclared_idle_prompt_pending_or_unreadable(session_id, now)
        {
            return;
        }
        let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) else {
            return;
        };
        if task.task_state.as_deref() != Some("running")
            || crate::awaited_work::holds_stall_reminders(
                &self.ctx.store,
                &task.background_task_id,
                now,
            )
        {
            return;
        }
        let refreshed = self
            .refresh_mason_nudge_contract(ports, &task, session_id)
            .await;
        let (nudge_text, refusal) = match refreshed.as_ref() {
            Some(ContractCheck::Failed {
                nudge_text,
                refusal,
                ..
            }) => (Some(nudge_text.as_str()), Some(refusal.as_str())),
            Some(_) => return,
            None => (nudge_text, refusal),
        };
        if self.finalization_prompt_pending_or_unreadable(session_id, refreshed.as_ref(), now) {
            return;
        }
        // Status and contract reads await I/O. Recheck holds before acting.
        if self.worker_is_paused(&task.background_task_id)
            || crate::awaited_work::holds_stall_reminders(
                &self.ctx.store,
                &task.background_task_id,
                now,
            )
            || !matches!(
                self.session_awaiting_parent(session_id),
                AwaitingCheck::NotAwaiting
            )
        {
            return;
        }
        let run_started_at = task.started_at.unwrap_or(task.time_created);
        let intervention = revival_generation_check_state(task.progress_json.as_deref());
        // Parent prompts arm this durable marker before dispatch, so it also covers the
        // gap before their effect is inserted. A prompt in this run after the last reminder
        // invalidates the old budget even when the host already acknowledged its delivery.
        if let Some(at) = intervention
            .armed_at
            .filter(|at| *at >= run_started_at && last_nudge.is_none_or(|last| *at > last))
        {
            if let Some(c) = crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id) {
                c.contract_nudge_attempts = 0;
                c.contract_last_nudge_ms = Some(at);
            }
            return;
        }
        if attempts >= crate::finalization_contract::CONTRACT_MAX_NUDGE_ATTEMPTS {
            let Some(parent) = task
                .parent_session_id
                .as_deref()
                .filter(|id| !id.is_empty())
            else {
                return; // Without a parent route, preserve the task rather than destroying its work.
            };
            let request_id = format!(
                "contract-stall-{}-r{run_started_at}-n{}",
                task.background_task_id,
                last_nudge.unwrap_or(0)
            );
            let input: prefrontal_core::ask::types::RecordAskInput = serde_json::from_value(json!({
                "requestID": request_id,
                "recipientKind": "parent_session",
                "askerSessionID": session_id,
                "taskID": task.background_task_id,
                "parentSessionID": parent,
                "ownerInstanceID": match worker_substrate(&task) {
                    Some(WorkerSubstrate::Broca) => Some("substrate:broca"),
                    Some(WorkerSubstrate::ThalamusOpencode) => Some(BROCA_SUBSTRATE_OWNER),
                    Some(WorkerSubstrate::Pi) | None => None,
                },
                "question": "Completion is stalled after repeated finalization nudges. Should the worker continue, or remain held pending your approval? Reply with the next authorized step; the worker and its uncommitted work are preserved, not cancelled.",
                "context": crate::finalization_contract::contract_exhausted_error(refusal),
                "whyItMatters": "A missing delivery declaration does not establish permission to commit or cancel work while the parent is holding approval.",
                "blocking": true,
                "askedAt": now,
            })).expect("contract stall ask has a fixed valid shape");
            if AskStore::record(self.ctx.store.as_ref(), &input).is_ok() {
                if let Some(c) = crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id)
                {
                    c.awaiting_parent = true;
                    c.contract_nudge_attempts = 0;
                    c.contract_last_nudge_ms = None;
                }
                // The durable ask remains actionable if this immediate wake fails; the
                // ordinary parent-renudge sweep owns retries and answer delivery.
                let _ = self
                    .task_lifecycle_wake_parent_for_ask_op(json!({"requestId": request_id}))
                    .await;
            }
            return;
        }
        if last_nudge
            .is_some_and(|t| now - t < crate::finalization_contract::CONTRACT_NUDGE_INTERVAL_MS)
        {
            return;
        }
        let Some(text) = nudge_text else { return };
        if self
            .send_worker_prompt(ports, session_id, provider_id, text, "contract-nudge")
            .await
        {
            if let Some(c) = crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id) {
                c.contract_nudge_attempts += 1;
                c.contract_last_nudge_ms = Some(now);
            }
        }
    }

    /// Re-check under the lock that a session is still soft-gated. Activity or an open
    /// parent ask invalidates the ladder's earlier observation.
    pub fn stall_action_still_valid(&self, session_id: &str) -> bool {
        if self.worker_session_is_paused(session_id) {
            return false;
        }
        crate::session_lock!(self.candidacy, Candidacy)
            .get(session_id)
            .is_some_and(|c| c.soft_gate_since.is_some() && !c.awaiting_parent)
    }

    pub fn clear_permission_wait_candidacy(&self, task: &ManagerTaskRecord) {
        if AskStore::get_active_for_task(self.ctx.store.as_ref(), &task.background_task_id)
            .is_ok_and(|ask| ask.is_none())
        {
            if let Some(session) = task.session_id.as_deref() {
                if let Some(candidate) =
                    crate::session_lock!(self.candidacy, Candidacy).get_mut(session)
                {
                    candidate.awaiting_parent = false;
                }
            }
        }
    }

    // A completion declaration or Git commit after the permission request
    // shows that the worker continued instead of waiting. Release its wait, leaving the permission
    // decision pending with Cingulate, the permission provider.
    pub fn release_permission_wait_from_declaration(
        &self,
        task: &ManagerTaskRecord,
        messages: &[CanonicalMessage],
    ) {
        let state = self.worker_reads.run_state(task);
        self.release_permission_wait_from_declaration_with_state(task, &state, messages);
    }

    pub(crate) fn release_permission_wait_from_declaration_with_state(
        &self,
        task: &ManagerTaskRecord,
        state: &crate::llm_runner_consumer::LlmRunnerRunState,
        messages: &[CanonicalMessage],
    ) {
        if super::service_items::run_declaration_block_with_state(task, state, messages).is_none() {
            return;
        }
        let Ok(asks) = AskStore::list_pending_parent_asks_for_task(
            self.ctx.store.as_ref(),
            &task.background_task_id,
        ) else {
            return;
        };
        for ask in asks
            .into_iter()
            .filter(|ask| ask.purpose == AskPurpose::ToolPermission)
        {
            let since = ask
                .asked_at
                .max(task.started_at.unwrap_or(task.time_created));
            if crate::finalization_contract::mason_delivery_for_task_since_with_state(
                task, state, messages, since,
            )
            .is_some()
            {
                let _ = self
                    .ctx
                    .store
                    .release_tool_permission_wait(&task.background_task_id, &ask.request_id);
            }
        }
        self.clear_permission_wait_candidacy(task);
    }

    pub fn release_permission_wait_from_commit(&self, task: &ManagerTaskRecord) {
        let Ok(asks) = AskStore::list_pending_parent_asks_for_task(
            self.ctx.store.as_ref(),
            &task.background_task_id,
        ) else {
            return;
        };
        let asks: Vec<_> = asks
            .into_iter()
            .filter(|ask| ask.purpose == AskPurpose::ToolPermission)
            .collect();
        if asks.is_empty() {
            return;
        }
        let Some(worktree) = parse_worktree(task) else {
            return;
        };
        let Some(observation) = completed_undeclared_worktree_observation(&worktree) else {
            return;
        };
        if observation.commits_in_range == 0 || observation.tip_sha == worktree.base_sha {
            return;
        }
        for ask in asks {
            if observation.tip_commit_at_ms
                > ask
                    .asked_at
                    .max(task.started_at.unwrap_or(task.time_created))
            {
                let _ = self
                    .ctx
                    .store
                    .release_tool_permission_wait(&task.background_task_id, &ask.request_id);
            }
        }
        self.clear_permission_wait_candidacy(task);
    }

    pub async fn refresh_permission_wait_for_session(&self, session_id: &str) {
        let Ok(Some(reading)) = self.worker_reads.by_session(&self.ctx.store, session_id) else {
            return;
        };
        let task = &reading.task;
        if !AskStore::get_active_for_task(self.ctx.store.as_ref(), &task.background_task_id)
            .is_ok_and(|ask| ask.is_some_and(|ask| ask.purpose == AskPurpose::ToolPermission))
        {
            return;
        }
        self.release_permission_wait_from_commit(&task);
        if let Some(messages) = self
            .completed_undeclared_transcript(&task, session_id)
            .await
        {
            self.release_permission_wait_from_declaration(&task, &messages);
        }
    }

    pub fn parent_ask_blocks_display(
        &self,
        task: &ManagerTaskRecord,
        ask: &AskRequest,
        observed_status: Option<CanonicalStatus>,
    ) -> bool {
        if ask.purpose != AskPurpose::ToolPermission {
            return true;
        }
        // Permission calls return access_pending without waiting for an answer,
        // so an open card alone does not establish that the worker stopped.
        // Display a permission wait only for an idle worker; a fresh status read
        // or a tracked live Broca run overrides the cached session status.
        let status = observed_status
            .or_else(|| {
                (runs_on_llm_runner(task)
                    && parse_llm_runner_run_state(task).active_run_id.is_some())
                .then_some(CanonicalStatus::Active)
            })
            .or_else(|| {
                task.session_id.as_deref().and_then(|session| {
                    crate::session_lock!(self.candidacy, Candidacy)
                        .get(session)
                        .map(|candidate| candidate.last_status)
                })
            });
        status == Some(CanonicalStatus::Idle)
    }

    /// Whether the task for a session has an active unanswered parent ask. Such
    /// asks prevent finalizing the task even when it is still running rather
    /// than displaying a permission wait.
    pub fn is_task_awaiting_parent(&self, session_id: &str) -> bool {
        let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) else {
            return false;
        };
        self.task_record_awaits_parent(&task)
    }

    pub fn is_task_awaiting_parent_for(&self, task: &ManagerTaskRecord) -> bool {
        let Some(session_id) = task.session_id.as_deref() else {
            return false;
        };
        // The worker can finish, move sessions or acquire a different checkout
        // after the pass reads it. Validate the decision inputs by session before
        // using the held record, without reading its run document again.
        match self.ctx.store.parent_wait_fields_match(session_id, task) {
            Ok(Some(true)) => self.task_record_awaits_parent(task),
            Ok(Some(false)) => self.is_task_awaiting_parent(session_id),
            Ok(None) | Err(_) => false,
        }
    }

    fn task_record_awaits_parent(&self, task: &ManagerTaskRecord) -> bool {
        if is_terminal_state_token(task.task_state.as_deref().unwrap_or(&task.status_snapshot)) {
            return false;
        }
        if self
            .ctx
            .store
            .task_has_held_worker_ask(&task.background_task_id)
            .unwrap_or(true)
        {
            return true;
        }
        self.release_permission_wait_from_commit(task);
        matches!(
            AskStore::get_active_for_task(self.ctx.store.as_ref(), &task.background_task_id),
            Ok(Some(_))
        )
    }

    /// Tri-state awaiting check used by the gate eval's pre-read short-circuit: Awaiting
    /// (active ask), NotAwaiting (none), or Unknown (the task or ask-store read failed →
    /// the caller fails closed). Distinct from `is_task_awaiting_parent` (a plain bool for
    /// the terminalizers, where a read failure safely means "do not skip").
    pub fn session_awaiting_parent(&self, session_id: &str) -> AwaitingCheck {
        let reading = match self.worker_reads.by_session(&self.ctx.store, session_id) {
            Ok(Some(t)) => t,
            Ok(None) => return AwaitingCheck::NotAwaiting, // untracked → nothing to await
            Err(_) => return AwaitingCheck::Unknown,
        };
        let task = &reading.task;
        if is_terminal_state_token(task.task_state.as_deref().unwrap_or(&task.status_snapshot)) {
            return AwaitingCheck::NotAwaiting;
        }
        match self
            .ctx
            .store
            .task_has_held_worker_ask(&task.background_task_id)
        {
            Ok(true) => return AwaitingCheck::Awaiting,
            Err(_) => return AwaitingCheck::Unknown,
            Ok(false) => {}
        }
        self.release_permission_wait_from_commit(&task);
        match AskStore::get_active_for_task(self.ctx.store.as_ref(), &task.background_task_id) {
            Ok(Some(_)) => AwaitingCheck::Awaiting,
            Ok(None) => AwaitingCheck::NotAwaiting,
            Err(_) => AwaitingCheck::Unknown,
        }
    }

    /// Terminalize a zombie-start task (no output produced, the launch failed) as
    /// `zombie_start` via the state machine (Running --SessionError--> Error). Orphan-safe
    /// via terminalize_session.
    pub async fn terminalize_zombie(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        silent_hang_duration_ms: Option<i64>,
    ) {
        if self.runner_outage_for_session(session_id) {
            return;
        }
        // A session with no output whose first prompt never reached it did not fail as a
        // launch: the host or its transport never delivered the prompt. Name that, and skip
        // the silent-hang route cooldown: charging the model route for a host that never
        // finished booting would teach routing something false.
        if let Some(detail) = self.initial_prompt_undelivered_detail(session_id) {
            self.terminalize_session(
                ports,
                session_id,
                TaskTransitionEvent::SessionError,
                INITIAL_PROMPT_UNDELIVERED,
                Some(detail),
            )
            .await;
            return;
        }
        if let Some(duration_ms) = silent_hang_duration_ms {
            self.spawn_silent_hang_cooldown_capture(session_id.to_string(), duration_ms);
        }
        self.terminalize_session(
            ports,
            session_id,
            TaskTransitionEvent::SessionError,
            "zombie_start",
            Some("session became idle without assistant output (zombie_start)".to_string()),
        )
        .await;
    }

    /// When this session's task is on its first run and that run's initial-prompt effect settled
    /// terminal (the host never confirmed delivery), describe the failure for the parent,
    /// naming the host provider and session the prompt was waiting on. None otherwise,
    /// including on any store read failure (the caller then keeps its zombie-start verdict).
    pub fn initial_prompt_undelivered_detail(&self, session_id: &str) -> Option<String> {
        let task = self.ctx.store.get_task_by_session(session_id).ok()??;
        let intent = self
            .ctx
            .store
            .get_intent(&format!("initial-prompt-{}", task.background_task_id))
            .ok()??;
        if intent.status != EffectStatus::Terminal {
            return None;
        }
        // A revived run starts after its task's initial prompt was minted; that old prompt
        // says nothing about whether the current run's prompt arrived.
        let run_started_at = task.started_at.unwrap_or(task.time_created);
        if intent.created_at < run_started_at {
            return None;
        }
        let directory = task_session_directory(&task).unwrap_or_else(|| "<unknown>".to_string());
        Some(format!(
            "the first prompt never reached worker session {session_id}: host provider {} (directory {directory}) did not confirm delivery ({}); the session produced no output and the model route was not charged",
            intent.owner_provider,
            intent
                .terminal_reason
                .as_deref()
                .or(intent.error_code.as_deref())
                .unwrap_or("terminal"),
        ))
    }

    pub fn spawn_silent_hang_cooldown_capture(&self, session_id: String, duration_ms: i64) {
        let store = Arc::clone(&self.ctx.store);
        let recorder = Arc::clone(&self.ctx.route_cooldown_recorder);
        tokio::spawn(async move {
            let Ok(Some(task)) = store.get_task_by_session(&session_id) else {
                return;
            };
            let _ = Self::record_silent_hang_cooldown_for_task_with_recorder(
                recorder,
                &task,
                duration_ms,
                now_ms(),
            )
            .await;
        });
    }

    pub async fn record_silent_hang_cooldown_for_task_with_recorder(
        recorder: Arc<dyn RouteCooldownRecorder>,
        task: &ManagerTaskRecord,
        duration_ms: i64,
        now: i64,
    ) -> bool {
        let Some(route) = route_identity_for_task(task) else {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: silent provider hang for task {} had no route metadata; dropping cooldown",
                task.background_task_id
            );
            return false;
        };
        let update = RouteCooldownUpdate {
            route_key: route.route_key,
            capacity_key: route.capacity_key,
            credential_id: None,
            cooldown_until: Some((now + SILENT_HANG_ROUTE_COOLDOWN_MS) as f64),
            quota_exhausted_until: None,
            wall_class: None,
            provider_wide: false,
            increment_quota_error: false,
            increment_failure: true,
            last_error: Some(format!(
                "silent provider hang: assistant turn completed with zero parts after {duration_ms}ms"
            )),
        };
        match recorder.record_cooldown(update).await {
            Ok(()) => true,
            Err(e) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: dropped silent-hang route cooldown write: {e}"
                );
                false
            }
        }
    }

    pub async fn worker_runner_wait(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        now: i64,
    ) -> bool {
        !matches!(
            self.classify_worker_runner_wait(ports, task, session_id, now, false)
                .await,
            RunnerWait::None | RunnerWait::Unread
        )
    }

    async fn classify_worker_runner_wait(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        now: i64,
        for_owner_stall: bool,
    ) -> RunnerWait {
        if !runs_on_llm_runner(task) {
            return RunnerWait::None;
        }
        #[cfg(any(test, feature = "test-support"))]
        self.owned_stall_monitor.record_task_read();
        let fresh = self
            .ctx
            .store
            .get_task(&task.background_task_id)
            .ok()
            .flatten()
            .unwrap_or_else(|| task.clone());
        if let Some(wait) = RunnerWait::from_retry(&fresh, now) {
            return wait;
        }
        // Input held for the runner's model catalog is not a stalled worker.
        if matches!(
            self.ctx
                .store
                .inbox_worker_catalog_hold(&fresh.background_task_id),
            Ok(Some(_))
        ) {
            return RunnerWait::catalog(now);
        }
        if let Some(status) = ports
            .cached_broca_status(
                &fresh,
                &self.worker_reads.run_state(&fresh),
                session_id,
                now,
            )
            .filter(|_| !self.runner_outage_for_task(task))
        {
            return RunnerWait::from_status(&fresh, &status, now, for_owner_stall);
        }
        let Ok(Some((_, status))) = self
            .llm_runner_status_snapshot_for_task_as(ports, &fresh, session_id, "watchdog")
            .await
        else {
            // A report/status endpoint can fail while the session remains readable.
            // A fresh session reply proves that the runner is serving this worker.
            if self.runner_outage_for_task(task) {
                self.liveness_transcript_as(&fresh, "runner_availability")
                    .await;
            }
            return if self.runner_outage_for_task(task) {
                RunnerWait::Outage
            } else if crate::task_lifecycle::runner_wait::spend_limit_for_task(&fresh).is_some() {
                RunnerWait::Runner
            } else {
                RunnerWait::Unread
            };
        };
        RunnerWait::from_status(&fresh, &status, now, for_owner_stall)
    }

    /// Send a continuation nudge to a stalled worker (a `prompt_session` effect re-prompting
    /// it to finish). Bounded by the host CALL_TIMEOUT. Returns whether the nudge was AT LEAST
    /// SENT (not a provable NotSent / dispatch error) so the caller only advances the bounded
    /// stall-nudge budget on a real delivery (else a never-sent nudge would burn the budget and
    /// stall-terminalize a task that never actually got a reminder).
    pub async fn send_stall_nudge(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        provider_id: &str,
    ) -> bool {
        self.send_worker_prompt(
            ports,
            session_id,
            provider_id,
            STALL_CONTINUATION_PROMPT,
            "stall-nudge",
        )
        .await
    }

    /// Whether a prompt to this session is already in flight, read the only way
    /// a prompt gate may read it: a failed read counts as pending. Eight gates
    /// asked `matches!(.., Ok(true))`, so an unreadable intent table read as
    /// "nothing pending" and authorized a second prompt on top of the first
    /// (two prompt effects persisted, resume_sent_at consumed).
    pub fn prompt_intent_pending_or_unreadable(&self, session_id: &str) -> bool {
        let pending = match self
            .ctx
            .store
            .has_unsettled_intent_for_target(session_id, "prompt_session")
        {
            Ok(pending) => pending,
            Err(error) => {
                eprintln!(
                    "[liveness] pending prompt read failed for {session_id}: {error}; holding the prompt"
                );
                true
            }
        };
        if pending {
            return true;
        }
        self.worker_prompt_queue_pending_or_unreadable(session_id)
    }

    pub fn undeclared_idle_prompt_pending_or_unreadable(&self, session_id: &str, now: i64) -> bool {
        // A lost receipt is not evidence that a quiet worker is still taking a turn.
        // Give it the normal post-prompt quiet window, without declaring it delivered
        // or bypassing the runner's durable queue.
        match self
            .ctx
            .store
            .has_unsettled_prompt_since(session_id, now.saturating_sub(WORKER_POST_PROMPT_QUIET_MS))
        {
            Ok(false) => self.worker_prompt_queue_pending_or_unreadable(session_id),
            Ok(true) | Err(_) => true,
        }
    }

    pub fn finalization_prompt_pending_or_unreadable(
        &self,
        session_id: &str,
        check: Option<&ContractCheck>,
        now: i64,
    ) -> bool {
        if matches!(
            check,
            Some(ContractCheck::Failed {
                kind: "missing_contract",
                ..
            })
        ) {
            self.undeclared_idle_prompt_pending_or_unreadable(session_id, now)
        } else {
            self.prompt_intent_pending_or_unreadable(session_id)
        }
    }

    pub fn worker_prompt_queue_pending_or_unreadable(&self, session_id: &str) -> bool {
        // A transport's queue receipt can outlive effect settlement. The durable runner
        // journal, not an empty intent query, proves whether the queued prompt was drained.
        match self.ctx.store.get_task_by_session(session_id) {
            Ok(Some(task)) => match task.substrate_run_json.as_deref() {
                Some(raw) => {
                    match serde_json::from_str::<crate::llm_runner_consumer::LlmRunnerRunState>(raw)
                    {
                        Ok(state) => {
                            !state.queued_send_ids.is_empty()
                                || !state.queued_submission_ids.is_empty()
                                || !state.held_sends.is_empty()
                        }
                        Err(_) => true,
                    }
                }
                None => false,
            },
            Ok(None) => false,
            Err(_) => true,
        }
    }

    /// Send a system-authored continuation prompt to a worker session (the stall nudge and the
    /// finalization-contract nudge share this). Returns true when the dispatch reports `Result`,
    /// `OutcomeUnknown` or `WaitingOnRun`; the last means a run accepted the prompt and its
    /// delivery is still pending.
    pub async fn send_worker_prompt(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        provider_id: &str,
        text: &str,
        id_prefix: &str,
    ) -> bool {
        let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) else {
            return false;
        };
        let effect_id = format!(
            "{id_prefix}-{}-{now}",
            task.background_task_id,
            now = now_ms()
        );
        heap_future(|| {
            self.send_worker_prompt_with_effect_id(ports, session_id, provider_id, text, effect_id)
        })
        .await
    }

    pub async fn send_worker_prompt_with_effect_id(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        provider_id: &str,
        text: &str,
        effect_id: String,
    ) -> bool {
        if self.worker_session_is_paused(session_id) || self.runner_outage_for_session(session_id) {
            return false;
        }
        let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) else {
            return false;
        };
        if broca_provider_retry_at(&task, &effect_id).is_some() {
            return false;
        }
        if !matches!(
            AskStore::get_active_for_task(self.ctx.store.as_ref(), &task.background_task_id),
            Ok(None)
        ) {
            return false;
        }
        let refreshed = if self.is_finalization_nudge(&effect_id) {
            self.refresh_mason_nudge_contract(ports, &task, session_id)
                .await
        } else {
            None
        };
        let text = match refreshed.as_ref() {
            Some(ContractCheck::Failed { nudge_text, .. }) => nudge_text.as_str(),
            Some(_) => return false,
            None => text,
        };
        if refreshed.is_some()
            && self.finalization_prompt_pending_or_unreadable(
                session_id,
                refreshed.as_ref(),
                now_ms(),
            )
        {
            return false;
        }
        if self.worker_is_paused(&task.background_task_id)
            || !matches!(
                self.session_awaiting_parent(session_id),
                AwaitingCheck::NotAwaiting
            )
        {
            return false;
        }
        // The contract refresh above awaits status polls and transcript reads, and the worker
        // can finish meanwhile. Its terminal transition settles only the intents that already
        // exist, so a reminder recorded after it would stay open with nobody to deliver it to.
        if self.is_finalization_nudge(&effect_id)
            && !matches!(
                self.ctx.store.get_task(&task.background_task_id),
                Ok(Some(fresh)) if !fresh.task_state.as_deref().is_some_and(
                    crate::task_lifecycle::state_token::is_terminal_stored_state
                )
            )
        {
            return false;
        }
        let mut payload = match worker_nudge_payload(&task, session_id, text) {
            Ok(payload) => payload,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] {error}");
                return false;
            }
        };
        payload["broca_automatic_prompt"] = json!(true);
        let input = EffectDispatchInput {
            effect_id,
            task_id: Some(task.background_task_id.clone()),
            effect_type: "prompt_session".to_string(),
            target_session: Some(session_id.to_string()),
            owner_provider: provider_id.to_string(),
            transport: Some("in_process".to_string()),
            payload,
            reconcile_deadline: None,
        };
        // Delivered = Result/OutcomeUnknown only; NotSent / Err / Terminal (rejected: wrong
        // route or session missing) are NOT deliveries, so a rejected nudge does not consume
        // the nudge budget and terminalize a task that never got a reminder.
        #[cfg(any(test, feature = "test-support"))]
        {
            let outcome = self
                .dispatch_outcome_override
                .lock()
                .expect("dispatch outcome override poisoned")
                .clone();
            if let Some(outcome) = outcome {
                return self.dispatch_scripted_worker_prompt(input, outcome).await;
            }
        }
        // Recovery drains and status polls nest this send beneath their own poll frames, so
        // the dispatch future is built on the heap to keep this function's poll frame small.
        let outcome = heap_future(|| ports.dispatch_effect(provider_id, input)).await;
        if self
            .handle_session_open_refusal(ports, session_id, provider_id)
            .await
        {
            return false;
        }
        matches!(
            outcome,
            Ok(DispatchOutcome::Result { .. })
                | Ok(DispatchOutcome::OutcomeUnknown)
                | Ok(DispatchOutcome::WaitingOnRun { .. })
        )
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn dispatch_scripted_worker_prompt(
        &self,
        input: EffectDispatchInput,
        outcome: DispatchOutcome,
    ) -> bool {
        struct ScriptedExecutor {
            outcome: DispatchOutcome,
        }
        impl EffectExecutor for ScriptedExecutor {
            async fn execute_effect(
                &self,
                _effect_id: &str,
                _effect_type: &str,
                _payload: serde_json::Value,
                _transport: Option<&str>,
            ) -> Result<(DispatchOutcome, Option<i64>), crate::effect_dispatch::DispatchError>
            {
                Ok((self.outcome.clone(), Some(1)))
            }
        }
        self.scripted_dispatch_calls
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mirror = Mutex::new(EpochMirror::new());
        let result = dispatch_one(
            self.ctx.store.as_ref(),
            &ScriptedExecutor { outcome },
            &mirror,
            &input,
            now_ms(),
        )
        .await;
        matches!(
            result,
            Ok(dispatched) if matches!(
                dispatched.outcome,
                DispatchOutcome::Result { .. } | DispatchOutcome::OutcomeUnknown | DispatchOutcome::WaitingOnRun { .. }
            )
        )
    }

    /// Terminalize a stalled task as `stalled` (resumeAllowed) via the state machine
    /// (Running --StaleTimeout--> Cancelled). Orphan-safe via terminalize_session.
    /// (resume_allowed is a recovery column not exposed on TaskStateUpdate; the
    ///  `stalled` terminal_reason is the load-bearing resumable-stall signal.)
    pub async fn terminalize_stalled(&self, ports: &dyn WorkPorts, session_id: &str) {
        if self.runner_outage_for_session(session_id) {
            return;
        }
        self.terminalize_session(
            ports,
            session_id,
            TaskTransitionEvent::StaleTimeout,
            "stalled",
            None,
        )
        .await;
    }

    /// Run a gate eval HOLDING a gate-semaphore permit + bumping the in-flight counter, for callers
    /// (the stall ladder) that are NOT already under a permit. The candidacy tick / poll /
    /// route-terminal acquire the permit before calling run_gate_eval directly; the stall ladder
    /// re-gates twice per stalled session without one, which (a) bypassed the gate-concurrency
    /// invariant and (b) left gate_evals_in_flight under-counted during stall processing. The ladder
    /// is serial, so `acquire_owned().await` adds at most one extra concurrent gate. On a closed
    /// semaphore (shutdown) returns Ok(None) (treated as "no decisive gate this pass").
    pub async fn run_gate_eval_permitted(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        provider_id: &str,
        reason: CandidateReason,
    ) -> Result<Option<GateEvalResult>, ManagerOpError> {
        let Ok(_permit) = Arc::clone(&self.gate_semaphore).acquire_owned().await else {
            return Ok(None);
        };
        let _in_flight = self.gate_eval_in_flight();
        self.run_gate_eval(ports, session_id, provider_id, reason)
            .await
    }

    /// `work(show, tail=true)`: attach the newest transcript part of each execution that has a
    /// session, read from the host the same way the liveness sweeps read it. The show composite
    /// itself does not read a host transcript, so without this the running worker's in-flight part (a
    /// long reasoning stream included) was never visible to the reviewer.
    pub async fn attach_in_flight_tails(&self, response: &mut Value) {
        let Some(executions) = response.get_mut("executions").and_then(Value::as_array_mut) else {
            return;
        };
        for execution in executions.iter_mut() {
            let Some(task_id) = execution
                .get("backgroundTaskId")
                .and_then(Value::as_str)
                .map(str::to_string)
            else {
                continue;
            };
            let task = match self.ctx.store.get_task(&task_id) {
                Ok(Some(task)) => task,
                Ok(None) => continue,
                Err(error) => {
                    execution["tail"] = serde_json::json!({
                        "available": false,
                        "reason": format!("task row read failed: {error}"),
                    });
                    continue;
                }
            };
            if task.session_id.as_deref().is_none_or(str::is_empty) {
                execution["tail"] = serde_json::json!({
                    "available": false,
                    "reason": "no worker session is bound yet",
                });
                continue;
            }
            execution["tail"] = match self.liveness_transcript_as(&task, "in_flight_tail").await {
                Some(messages) => {
                    let tail = crate::task_lifecycle::worker_visibility::in_flight_tail(&messages);
                    // Use the same current-call rule as the watchdog, rather than trusting an
                    // orphaned running part in the displayed tail. Live events may be newer
                    // than the transcript, and a later step closes an older unfinished call.
                    let candidacy = {
                        let candidates = crate::session_lock!(self.candidacy, Candidacy);
                        task.session_id
                            .as_deref()
                            .and_then(|session_id| candidates.get(session_id).cloned())
                    };
                    match crate::task_lifecycle::worker_visibility::visible_running_tool(
                        candidacy.as_ref(),
                        Some(&messages),
                    )
                    .filter(|tool| !tool.pending_empty_input)
                    .and_then(|tool| tool.started_at.map(|at| (tool.name, at)))
                    {
                        Some((name, started_at_ms)) => {
                            execution["runningToolCall"] = serde_json::json!({
                                "name": name,
                                "startedAtMs": started_at_ms,
                                "source": "transcript",
                            });
                        }
                        None => {
                            if let Some(object) = execution.as_object_mut() {
                                object.remove("runningToolCall");
                            }
                        }
                    }
                    tail.unwrap_or_else(|| {
                        serde_json::json!({
                            "available": false,
                            "reason": "the session has no assistant output yet",
                        })
                    })
                }
                None => serde_json::json!({
                    "available": false,
                    "reason": "the host transcript could not be read",
                }),
            };
        }
    }

    /// The due stalls at `now`. The time that the computer slept is no sign of one: whatever
    /// is due because of it starts its wait again at the end of the sleep. A stall that the
    /// owner already heard of stays as it is, because a new start would report its end.
    fn prepare_owned_stalls_after_sleep(
        &self,
        now: i64,
    ) -> Result<
        prefrontal_core_store::owned_execution_stall::OwnedExecutionScan,
        prefrontal_core_store::CoreStoreError,
    > {
        let store = &self.ctx.store;
        let scan = store.prepare_owned_execution_stall_scan(now)?;
        let Some((_, woke)) = self.awake.sleeps(now).pop() else {
            return Ok(scan);
        };
        let woke = woke.min(now);
        let slept = scan.first_notices_from_before(woke);
        if slept.is_empty() {
            return Ok(scan);
        }
        for (kind, id) in slept {
            // Does nothing if an earlier pass has done it for this sleep.
            store.reset_owned_execution_stall_clock(&kind, &id, woke)?;
        }
        store.prepare_owned_execution_stall_scan(now)
    }

    pub async fn run_owned_execution_stalls(&self, ports: &dyn WorkPorts, now: i64) -> usize {
        let Some(_pass) = self.owned_stall_monitor.claim_pass(now) else {
            return 0;
        };
        self.owned_stall_monitor.retain_probes(now);
        let mut scan = match self.prepare_owned_stalls_after_sleep(now) {
            Ok(candidates) => candidates,
            Err(error) => {
                tracing::error!(%error, "owner stall candidates could not be read");
                return 0;
            }
        };
        for id in &scan.probe_task_ids {
            let Ok(Some(_)) = self.ctx.store.owned_execution_probe_input(id) else {
                continue;
            };
            // A task is probed at most once per five minutes, but this pass runs every
            // minute: claim before the full task read, so throttled passes skip it.
            if !self.owned_stall_monitor.claim_probe(id, now) {
                continue;
            }
            let Ok(Some(task)) = self.ctx.store.get_task(id) else {
                continue;
            };
            let Some(worktree) = parse_worktree(&task) else {
                continue;
            };
            let probe = self.stall_watchdog.probe();
            let (_, bound) = self.stall_watchdog.probe_timeouts();
            let deadline = std::time::Instant::now() + bound;
            // Pausing a worker or having the runner reject its next prompt does
            // not prevent a branch commit. Check quiet worktrees independently
            // of the worker watchdog's pause and send-admission filters.
            if let Ok(Ok(progress)) = tokio::time::timeout(
                bound,
                tokio::task::spawn_blocking(move || {
                    probe_recorded(
                        probe.as_ref(),
                        &task.background_task_id,
                        &worktree,
                        deadline,
                        false,
                    )
                }),
            )
            .await
            {
                if let Some(commit) = progress.last_commit {
                    if let Err(error) = self
                        .ctx
                        .store
                        .record_owned_execution_movement("task", id, commit.at, "commit")
                    {
                        tracing::error!(%error, id, "could not record execution commit");
                        return 0;
                    }
                }
            }
        }
        // Read runner waits after the worktree probes, just before the store's
        // final recheck. Only due tasks and previously observed waits need a
        // runner read; ordinary quiet tasks stay on the store's narrow scan.
        for id in scan.task_ids.clone() {
            #[cfg(any(test, feature = "test-support"))]
            self.owned_stall_monitor.record_task_read();
            let Ok(Some(task)) = self.ctx.store.get_task(&id) else {
                continue;
            };
            let was_waiting = scan.task_was_waiting(&id);
            let wait = if let Some(session) = task.session_id.as_deref() {
                self.classify_worker_runner_wait(ports, &task, session, now, true)
                    .await
            } else {
                RunnerWait::None
            };
            match wait {
                RunnerWait::HeldTool(wait) => scan.watch_held_tool(&id, wait),
                RunnerWait::Open(wait) => scan.watch_open_wait(&id, wait),
                // An unanswered status read doesn't show that an open wait ended.
                // Its clock goes on, except that a runner outage has its own notice.
                RunnerWait::Outage if scan.task_had_open_wait(&id) => scan.leave_task(&id),
                RunnerWait::Unread if scan.task_had_open_wait(&id) => {}
                RunnerWait::Runner | RunnerWait::Outage => {
                    scan.skip_task(&id);
                    if !was_waiting || scan.task_had_notice_clock(&id) {
                        if let Err(error) =
                            self.ctx.store.record_owned_execution_wait("task", &id, now)
                        {
                            tracing::error!(%error, id, "could not record execution wait");
                            return 0;
                        }
                    }
                }
                RunnerWait::None | RunnerWait::Unread if was_waiting => {
                    if let Err(error) = self
                        .ctx
                        .store
                        .reset_owned_execution_stall_clock("task", &id, now)
                    {
                        tracing::error!(%error, id, "could not record execution wait ending");
                        return 0;
                    }
                    if scan.task_had_notice_clock(&id) {
                        scan.recheck_task(&id);
                    }
                }
                RunnerWait::None | RunnerWait::Unread => {}
            }
        }
        self.ctx
            .store
            .finish_owned_execution_stall_scan(scan, now)
            .unwrap_or_else(|error| {
                tracing::error!(%error, "owner stall scan failed; the next pass will retry");
                0
            })
    }

    /// The stall watchdog pass (see `worker_liveness::stall_watchdog`): at most once a minute,
    /// look at every running worker on every substrate and tell its parent once when it has sat
    /// inside one tool call, or made no commit and no worktree change, past the configured
    /// thresholds. It only reports; it never kills a process or cancels a task. Returns the
    /// number of notices sent.
    pub async fn worker_liveness_run_stall_watchdog(
        &self,
        ports: &dyn WorkPorts,
        now: i64,
    ) -> usize {
        use crate::worker_liveness::stall_watchdog::StallWatchdogConfig;
        let Some(_pass) = self.stall_watchdog.claim_pass(now) else {
            return 0;
        };
        let Ok(tasks) = self.worker_liveness_non_terminal_tasks().await else {
            return 0;
        };
        let override_config = self.stall_watchdog.config_override();
        let mut configs: HashMap<String, StallWatchdogConfig> = HashMap::new();
        let mut running = HashSet::new();
        let mut sent = 0;
        for task in tasks {
            if self.worker_is_paused(&task.background_task_id) || self.runner_outage_for_task(&task)
            {
                continue;
            }
            if !crate::worker_liveness::stall_watchdog::stall_watch_eligible(&task) {
                continue;
            }
            running.insert(task.background_task_id.clone());
            let config = match override_config {
                Some(config) => config,
                None => {
                    let directory = task.parent_directory.clone().unwrap_or_default();
                    if let Some(config) = configs.get(&directory) {
                        *config
                    } else {
                        let root = (!directory.is_empty()).then(|| Path::new(&directory));
                        if let Some(root) = root {
                            if self.ctx.core_config.ensure_root(root).await.is_err() {
                                continue;
                            }
                        }
                        let Ok(view) = self.ctx.core_config.latest(root) else {
                            continue;
                        };
                        let config =
                            StallWatchdogConfig::default().overlay(&view, "applied settings");
                        configs.insert(directory, config);
                        config
                    }
                }
            };
            if self.observe_worker_stall(ports, &task, &config, now).await {
                sent += 1;
            }
        }
        self.stall_watchdog.retain_tasks(&running);
        sent
    }

    /// One task's watchdog observation. Returns whether a parent notice was sent.
    pub async fn observe_worker_stall(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        config: &crate::worker_liveness::stall_watchdog::StallWatchdogConfig,
        now: i64,
    ) -> bool {
        self.observe_worker_stall_reading(ports, task, config, now, false)
            .await
    }

    /// [`Self::observe_worker_stall`]. It reads only the end of the worker's chat, from the
    /// newest assistant message on. With `fresh` false, a Broca worker that run events
    /// demonstrably serve is observed from the last transcript and run step this core
    /// read, up to the configured probe interval while no lifecycle or content event
    /// invalidates the evidence; a pass whose rules trip on that reused
    /// state repeats itself with `fresh` true before it reports anything.
    ///
    /// The end of the chat may not reach the running call, for example when the step made
    /// many calls at once. Once such a call may have run past the limit of the tool-call
    /// rule, the fresh pass reads the whole chat, at most every few minutes; between those
    /// reads the last finding stands.
    pub async fn observe_worker_stall_reading(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        config: &crate::worker_liveness::stall_watchdog::StallWatchdogConfig,
        now: i64,
        fresh: bool,
    ) -> bool {
        if self.worker_is_paused(&task.background_task_id)
            || self.runner_outage_for_task(task)
            || slot_prompt(task).is_some_and(|prompt| !prompt.refused_sends.is_empty())
        {
            return false;
        }
        use crate::worker_liveness::stall_watchdog::{
            due_notice_kinds, notice_effect_id, record_notices, stall_notice_text,
            stall_watch_state, tripped_kinds, verdict_log_summary, verdict_status, verdict_summary,
            ProgressProbe, StallEvidence, StallVerdict, VerdictStatus, COMPILE_SLOT_RECHECK_MS,
            FIRST_SIGHTING_PERSIST_AFTER_MS,
        };
        if !crate::worker_liveness::stall_watchdog::stall_watch_eligible(task) {
            return false;
        }
        let task_id = task.background_task_id.clone();
        let Some(session_id) = task.session_id.as_deref().filter(|id| !id.is_empty()) else {
            return false;
        };
        let mut state = stall_watch_state(task.progress_json.as_deref());
        let broca = runs_on_llm_runner(task);
        let session_ref = broca.then(|| {
            crate::bus::broca_run_events::worker_session_ref(
                &task.worker_placement(),
                &task_project_root(&self.ctx.project_root, task),
                session_id,
            )
        });
        // Run events report what this pass would otherwise poll for: a run that ended,
        // paused or consumed a steer, and (by the event count) any change at all.
        // Re-observe known waits rather than using a run's cached progress while paused.
        let events_serve = !fresh
            && self.ctx.broca_run_events.source() == crate::bus::broca_run_events::Source::Attached
            && !self.has_substrate_wait(task)
            && session_ref.as_deref().is_some_and(|session_ref| {
                !self.ctx.broca_run_events.worker_status_pending(session_ref)
            });
        let event_count = session_ref.as_deref().map(|session_ref| {
            ((self.ctx.broca_run_events.session_change_count(session_ref) as u128) << 64)
                | self.ctx.broca_run_events.views.revision(session_ref) as u128
        });
        // Missing step telemetry is a supported reply, not a reason to poll every
        // minute. Reuse that absence until the configured stall thresholds' probe
        // interval is due; any possible stall still gets a fresh confirmation below.
        let reuse_status = events_serve
            && self.stall_watchdog.status_read_recently(
                &task_id,
                event_count.unwrap_or(0),
                now,
                config.broca_probe_interval_ms(),
            );
        let cached_step = reuse_status
            .then(|| {
                self.ctx
                    .store
                    .task_run_projection_by_session(session_id)
                    .ok()
                    .flatten()
                    .and_then(|current| {
                        ports.broca_step_for_task(&task_id, current.run_id.as_deref())
                    })
            })
            .flatten();
        let reused = !fresh && broca;
        // Read Broca's current state, not a stale transcript or task timestamp. A graceful
        // restart holds the run between processes; only its own two-minute clock can alert.
        let broca_step = if reuse_status {
            cached_step
        } else if broca {
            let read = if fresh {
                crate::llm_runner_consumer::observation::fresh(
                    self.llm_runner_status_snapshot_for_task_as(
                        ports, task, session_id, "watchdog",
                    ),
                )
                .await
            } else {
                self.llm_runner_status_snapshot_for_task_as(ports, task, session_id, "watchdog")
                    .await
            };
            if self.runner_outage_for_task(task) {
                return false;
            }
            if matches!(read, Ok(Some(_))) {
                self.stall_watchdog
                    .note_status_read(&task_id, event_count.unwrap_or(0), now);
            }
            if let Ok(Some((
                status @ CanonicalStatus::Waiting {
                    on: WaitingOn::Restart | WaitingOn::Paused,
                },
                snapshot,
            ))) = read
            {
                self.observe_substrate_wait(ports, task, session_id, status, Some(&snapshot), now)
                    .await;
                let current = self.ctx.store.get_task(&task_id).ok().flatten();
                let observation = BrocaStallObservation::from_status(
                    current.as_ref().unwrap_or(task),
                    status,
                    Some(&snapshot),
                    now,
                );
                self.observe_broca_episode(ports, task, observation, now)
                    .await;
                if state.verdict.is_some() {
                    self.persist_stall_watch(&task_id, |watch| watch.verdict = None, now);
                }
                return false;
            }
            // The status poll refreshes or clears the ephemeral step cache. Match against
            // the fresh current run so a queued turn or concurrent send cannot borrow it.
            self.ctx
                .store
                .task_run_projection_by_session(session_id)
                .ok()
                .flatten()
                .and_then(|current| ports.broca_step_for_task(&task_id, current.run_id.as_deref()))
        } else {
            None
        };
        // A worker waiting for its parent's answer is blocked by design, not stalled.
        if self.is_task_awaiting_parent_for(task) {
            if state.verdict.is_some() {
                self.persist_stall_watch(&task_id, |watch| watch.verdict = None, now);
            }
            return false;
        }
        // An unreadable transcript still leaves the candidacy's view of the running call and
        // the worktree rule, so it does not end the observation.
        let read = match tokio::time::timeout(
            crate::worker_liveness::stall_watchdog::TRANSCRIPT_READ_TIMEOUT,
            async {
                let read = async {
                    let lease = events_serve
                        .then(|| {
                            let run = self
                                .ctx
                                .store
                                .task_run_projection_by_session(session_id)
                                .ok()??
                                .run_id?;
                            self.ctx
                                .broca_run_events
                                .views
                                .lease(session_ref.as_deref()?, &run)
                        })
                        .flatten();
                    if let Some(lease) = lease {
                        lease
                            .sampled_transcript(
                                &task_id,
                                event_count.unwrap_or(0),
                                now,
                                config.broca_probe_interval_ms(),
                                || self.liveness_transcript_as(task, "watchdog"),
                            )
                            .await
                    } else {
                        self.liveness_transcript_as(task, "watchdog").await
                    }
                };
                if !fresh {
                    return read.await;
                }
                let read = crate::llm_runner_consumer::observation::fresh(read).await;
                let whole = read.is_none()
                    && self
                        .stall_watchdog
                        .tool_wait_diagnostics
                        .newest_step_missed(&task_id)
                    && self.stall_watchdog.claim_whole_read(&task_id, now);
                if whole {
                    self.liveness_transcript_as(task, "watchdog_whole").await
                } else {
                    read
                }
            },
        )
        .await
        {
            Ok(read) => read,
            Err(_) if broca => {
                self.note_runner_unavailable(session_id, now);
                return false;
            }
            Err(_) => None,
        };
        if self.runner_outage_for_task(task) {
            return false;
        }
        let transcript_known = read.is_some();
        let step_missed = !transcript_known
            && self
                .stall_watchdog
                .tool_wait_diagnostics
                .newest_step_missed(&task_id);
        if fresh && step_missed {
            // Nothing confirms a finding until the whole chat may be read again.
            return false;
        }
        let messages = read.unwrap_or_default();
        let candidacy = crate::session_lock!(self.candidacy, Candidacy)
            .get(session_id)
            .cloned();
        let expected_state = state.clone();
        state.rekey_legacy(&task_id, &messages);
        let tool = crate::task_lifecycle::worker_visibility::running_tool(
            candidacy.as_ref(),
            Some(&messages),
        )
        .filter(|tool| !tool.pending_empty_input);
        let tool_key = tool.as_ref().map(|tool| tool.key.clone());
        let run_started_at = task.started_at.unwrap_or(task.time_created);
        // The rules compare a moment with now. Moved on by the computer's sleep since then, it
        // is as old as the time that the worker had.
        let without_sleep = |at: i64| now - self.awake.awake_between(at, now);
        // A call the harness gave no start time is timed from the watchdog's first sighting,
        // which is written down once the call is long enough to matter.
        let (tool_started_at, start_observed, sighting) = match tool.as_ref() {
            Some(tool) => match tool.started_at {
                Some(at) => (Some(at), false, None),
                None => {
                    let sighting = self.stall_watchdog.sighting(
                        &task_id,
                        &tool.key,
                        state.first_sighting.as_ref(),
                        now,
                    );
                    (Some(sighting.at), true, Some(sighting))
                }
            },
            None => (None, false, None),
        };
        if transcript_known {
            self.stall_watchdog
                .note_running_call(&task_id, run_started_at, tool_started_at);
        }
        let unseen_call_overdue = step_missed && {
            let sighting = state.first_sighting.as_ref().map(|sighting| sighting.at);
            let since =
                self.stall_watchdog
                    .unseen_call_since(&task_id, run_started_at, sighting, now);
            !tripped_kinds(config, now, Some(without_sleep(since)), None).is_empty()
        };
        let durable_sighting = if broca && !transcript_known && sighting.is_none() {
            // Not knowing which call runs is no proof that the timed one ended.
            state.first_sighting.clone()
        } else {
            sighting.filter(|sighting| {
                now.saturating_sub(sighting.at) >= FIRST_SIGHTING_PERSIST_AFTER_MS
            })
        };
        let last_stream_activity_at = messages
            .iter()
            .filter(|message| message.role == "assistant" && !message.is_compaction)
            .map(|message| message.completed_at.unwrap_or(message.created_at))
            .chain(
                crate::task_lifecycle::worker_visibility::progress_last_message_at(
                    task.progress_json.as_deref(),
                ),
            )
            .chain(
                candidacy
                    .as_ref()
                    .map(|candidate| candidate.last_activity_ms),
            )
            .max();
        // A report-only worker may never write a file or commit. Tool starts/results and
        // model steps are progress in their own right, not just corroboration of edits.
        let last_worker_activity_at = messages
            .iter()
            .filter(|message| {
                !message.is_compaction && (message.role == "assistant" || message.role == "tool")
            })
            .flat_map(|message| {
                std::iter::once(message.completed_at.unwrap_or(message.created_at)).chain(
                    message.parts.iter().filter_map(|part| match part {
                        CanonicalPart::ToolCall { started_at, .. } => *started_at,
                        _ => None,
                    }),
                )
            })
            .chain(last_stream_activity_at)
            .chain(broca_step.as_ref().and_then(|step| step.last_content_at_ms))
            .chain(
                crate::task_lifecycle::worker_visibility::progress_last_tool(
                    task.progress_json.as_deref(),
                )
                .map(|(_, at)| at),
            )
            .chain(tool_started_at)
            .filter(|at| *at > 0)
            .max();
        let activity_anchor = |progress: &ProgressProbe| {
            progress
                .anchor(run_started_at)
                .map(|anchor| without_sleep(anchor.max(last_worker_activity_at.unwrap_or(0))))
        };
        let call_since = tool_started_at.map(without_sleep);
        let mut progress = match parse_worktree(task) {
            None => ProgressProbe::default(),
            Some(worktree) => match self.stall_watchdog.cached_progress(&task_id, now) {
                Some(progress) => progress,
                None => {
                    let probe = self.stall_watchdog.probe();
                    let probe_task = task_id.clone();
                    let (_, bound) = self.stall_watchdog.probe_timeouts();
                    let deadline = std::time::Instant::now() + bound;
                    // The probe stops its own git children at the deadline; this await stops
                    // waiting at the same bound whatever the probe does, so a wedged probe
                    // cannot hold the pass.
                    let progress = match tokio::time::timeout(
                        bound,
                        tokio::task::spawn_blocking(move || {
                            probe_recorded(probe.as_ref(), &probe_task, &worktree, deadline, false)
                        }),
                    )
                    .await
                    {
                        Ok(Ok(progress)) => progress,
                        Ok(Err(_)) => ProgressProbe {
                            worktree_present: true,
                            unavailable: Some("worktree probe failed".into()),
                            ..ProgressProbe::default()
                        },
                        Err(_) => ProgressProbe::timed_out(bound),
                    };
                    // A timed-out answer is cached too, so a sick machine is asked again only
                    // after the probe interval rather than every pass.
                    self.stall_watchdog
                        .store_progress(&task_id, now, progress.clone());
                    progress
                }
            },
        };
        if let Some(commit) = progress.last_commit.as_ref() {
            if let Err(error) = self
                .ctx
                .store
                .record_owned_execution_movement("task", &task_id, commit.at, "commit")
            {
                tracing::error!(%error, task_id, "could not record execution commit");
            }
        }
        let tool_finished = candidacy
            .as_ref()
            .and_then(|c| c.in_flight_tool.as_ref())
            .is_some_and(|tool| !tool.active);
        let result_read = messages
            .iter()
            .filter(|m| !m.is_compaction)
            .flat_map(|m| &m.parts)
            .any(|part| match part {
                CanonicalPart::ToolResult { .. } => true,
                CanonicalPart::ToolCall { state, .. } => {
                    state.is_some_and(|state| state.is_finished())
                }
                _ => false,
            });
        let result_seen =
            self.stall_watchdog
                .tool_result_seen(&task_id, run_started_at, result_read);
        let transcript_activity = messages
            .iter()
            .filter(|m| !m.is_compaction && (m.role == "assistant" || m.role == "tool"))
            .map(|m| m.completed_at.unwrap_or(m.created_at))
            .filter(|at| *at > 0)
            .max();
        let observed_run = broca.then(|| parse_llm_runner_run_state(task));
        let run = observed_run.as_ref().and_then(|run| run.status_run_id());
        let (transcript_outcome, mut diagnostic) =
            crate::worker_liveness::tool_wait_diagnostics::transcript_outcome(
                transcript_known.then_some(messages.as_slice()),
            );
        let mut outcome = if tool.is_some() {
            "in_flight"
        } else {
            transcript_outcome
        };
        if tool.is_none() && transcript_outcome == "unfinished_transcript_call" {
            outcome = "candidacy_closed_call";
        }
        let write = if tool.is_some()
            || (transcript_known && transcript_activity.is_some())
            || tool_finished
        {
            let since = tool_started_at;
            // Reuse the watchdog's current-call evidence for shell/build tools
            // handled by external providers, which Core's admission ledger omits.
            let finished_at = if since.is_none() {
                if result_seen || tool_finished {
                    Some(now)
                } else {
                    transcript_activity
                }
            } else {
                None
            };
            match self.ctx.store.record_owned_tool_wait_observed(
                session_id,
                run,
                since,
                finished_at,
                Some((&task_id, task.started_at)),
            ) {
                Ok(write) => write,
                Err(error) => {
                    tracing::error!(%error, task_id, "could not record observed tool wait");
                    "write_error"
                }
            }
        } else {
            "not_attempted"
        };
        if matches!(write, "run_fenced" | "stale_result" | "write_error") {
            outcome = write;
        }
        diagnostic.push_str(&format!(
            " store={write} since={tool_started_at:?} candidacy_finished={tool_finished}"
        ));
        if let Some(tool) = tool.as_ref() {
            diagnostic.push_str(&format!(
                " selected_call_id={:?} selected_tool={:?}",
                tool.key, tool.name
            ));
        }
        self.stall_watchdog.tool_wait_diagnostics.log(
            &task_id,
            session_id,
            run,
            outcome,
            &diagnostic,
        );
        let mut kinds = tripped_kinds(config, now, call_since, activity_anchor(&progress));
        if reused && (unseen_call_overdue || !kinds.is_empty()) {
            if step_missed && !self.stall_watchdog.whole_read_due(&task_id, now) {
                return false;
            }
            // Never report a stall from a reused transcript or run step: look again.
            drop(messages);
            return Box::pin(self.observe_worker_stall_reading(ports, task, config, now, true))
                .await;
        }
        if kinds.is_empty() {
            if state.verdict.is_some() || state.first_sighting != durable_sighting {
                self.persist_stall_watch(
                    &task_id,
                    |watch| {
                        watch.verdict = None;
                        watch.first_sighting = durable_sighting.clone();
                    },
                    now,
                );
            }
            return false;
        }
        let mut due = due_notice_kinds(
            &state.notices,
            &task_id,
            tool_key.as_deref(),
            &kinds,
            now,
            config.renotify_ms,
        );
        let previous = state.verdict.as_ref();
        let unchanged = previous.is_some_and(|verdict| {
            verdict.kinds == kinds
                && verdict.tool_key == tool_key
                && verdict.evidence.last_worker_activity_at == last_worker_activity_at
        });
        let recheck_waiting = previous.is_some_and(|verdict| {
            matches!(
                verdict.status,
                VerdictStatus::WaitingForCompileSlot
                    | VerdictStatus::Progressing
                    | VerdictStatus::CheckingBuildSlots
                    | VerdictStatus::BuildSlotsIdle
            ) && now.saturating_sub(verdict.observed_at) >= COMPILE_SLOT_RECHECK_MS
        });
        let notice_wanted = !due.is_empty()
            && previous.is_none_or(|verdict| {
                verdict.status == VerdictStatus::PossiblyStalled || recheck_waiting
            });
        if unchanged && !notice_wanted && !recheck_waiting {
            if state.first_sighting != durable_sighting {
                self.persist_stall_watch(
                    &task_id,
                    |watch| watch.first_sighting = durable_sighting.clone(),
                    now,
                );
            }
            return false;
        }
        // Samples can miss an edit. Only a complete, output-pruned read may support a
        // verdict; keep that expensive confirmation off ordinary healthy-worker ticks.
        if let Some(worktree) = parse_worktree(task).filter(|_| progress.unavailable.is_none()) {
            let probe = self.stall_watchdog.probe();
            let (_, bound) = self.stall_watchdog.probe_timeouts();
            let deadline = std::time::Instant::now() + bound;
            let probe_task = task_id.clone();
            progress = match tokio::time::timeout(
                bound,
                tokio::task::spawn_blocking(move || {
                    probe_recorded(probe.as_ref(), &probe_task, &worktree, deadline, true)
                }),
            )
            .await
            {
                Ok(Ok(progress)) => progress,
                Ok(Err(_)) => ProgressProbe {
                    worktree_present: true,
                    unavailable: Some("worktree confirmation failed".into()),
                    ..Default::default()
                },
                Err(_) => ProgressProbe::timed_out(bound),
            };
            self.stall_watchdog
                .store_progress(&task_id, now, progress.clone());
            kinds = tripped_kinds(config, now, call_since, activity_anchor(&progress));
            if kinds.is_empty() {
                if state.verdict.is_some() {
                    self.persist_stall_watch(&task_id, |watch| watch.verdict = None, now);
                }
                return false;
            }
            due.retain(|kind| kinds.contains(kind));
        }
        // A rule tripped (or its notice is due again): gather the evidence once. Recent
        // stream activity or a commit already proves progress, without cwd/fd probes.
        let newest_progress = last_worker_activity_at
            .into_iter()
            .chain(progress.last_commit.as_ref().map(|commit| commit.at))
            .max();
        let quiet = |age: Option<i64>| {
            age.is_none_or(|age| age >= crate::worker_liveness::stall_watchdog::OUTPUT_QUIET_MS)
        };
        let cheaply_progressing = !quiet(newest_progress.map(|at| now.saturating_sub(at)));
        if !cheaply_progressing
            && !quiet(newest_progress.map(|at| self.awake.awake_between(at, now)))
        {
            // The worker was active until the computer slept, and hasn't had the time since then
            // to show that it goes on. A later pass can tell.
            return false;
        }
        let process_probe = match tool.clone().filter(|_| !cheaply_progressing) {
            Some(tool) => {
                use crate::worker_liveness::stall_watchdog::{describe_bound, ProcessProbe};
                if let Some(outcome) = self.stall_watchdog.cached_process(&task_id, &tool.key, now)
                {
                    Some(outcome)
                } else {
                    let probe = self.stall_watchdog.probe();
                    let (bound, _) = self.stall_watchdog.probe_timeouts();
                    let deadline = std::time::Instant::now() + bound;
                    let worktree = parse_worktree(task)
                        .map(|worktree| std::path::PathBuf::from(worktree.path));
                    let key = tool.key.clone();
                    let outcome = match tokio::time::timeout(
                        bound,
                        tokio::task::spawn_blocking(move || {
                            probe.process(&tool, worktree.as_deref(), now, deadline)
                        }),
                    )
                    .await
                    {
                        Ok(Ok(outcome)) => outcome,
                        Ok(Err(_)) => ProcessProbe::Unavailable("process probe failed".into()),
                        Err(_) => ProcessProbe::Unavailable(format!(
                            "process probe timed out after {}",
                            describe_bound(bound)
                        )),
                    };
                    self.stall_watchdog
                        .store_process(&task_id, &key, now, outcome.clone());
                    Some(outcome)
                }
            }
            None => None,
        };
        let (process, process_probe_unavailable) = match process_probe {
            Some(crate::worker_liveness::stall_watchdog::ProcessProbe::Found(evidence)) => {
                (Some(evidence), None)
            }
            Some(crate::worker_liveness::stall_watchdog::ProcessProbe::Unavailable(why)) => {
                (None, Some(why))
            }
            Some(crate::worker_liveness::stall_watchdog::ProcessProbe::NotFound) | None => {
                (None, None)
            }
        };
        let evidence = StallEvidence {
            model_silence: None,
            last_worker_activity_at,
            last_stream_activity_at,
            session_id: Some(session_id.into()),
            tool_call_cut_off: false,
            tool_name: tool.as_ref().map(|tool| tool.name.clone()),
            tool_arguments: tool.as_ref().and_then(|tool| tool.arguments.clone()),
            tool_started_at,
            tool_start_observed: start_observed,
            process,
            process_probe_unavailable,
            worktree_probe_unavailable: progress.unavailable.clone(),
            last_commit: progress.last_commit.clone(),
            last_file_change_at: progress.last_file_change_at,
            run_started_at: Some(run_started_at),
        };
        let status = verdict_status(&evidence, now);
        // A changed actionable verdict is new evidence, not a repeat of the previous finding.
        // Do not hide a blocked build service behind renotify.
        if status == VerdictStatus::BuildSlotsIdle
            && previous.is_some_and(|verdict| verdict.status != status)
            && due.is_empty()
        {
            due = kinds.clone();
        }
        let since = previous
            .filter(|verdict| verdict.status == status && verdict.tool_key == tool_key)
            .map_or(now, |verdict| verdict.since);
        let mut verdict = StallVerdict {
            status,
            kinds: kinds.clone(),
            tool_key: tool_key.clone(),
            since,
            observed_at: now,
            evidence,
            summary: String::new(),
        };
        verdict.summary = verdict_summary(&verdict, now);
        let mut notified = None;
        // Healthy backpressure and an unconfirmed holder sample give a head nothing to act on.
        // Keep their verdicts visible and recheck them, but wake only on actionable evidence.
        if !matches!(
            status,
            VerdictStatus::WaitingForCompileSlot | VerdictStatus::CheckingBuildSlots
        ) && !due.is_empty()
        {
            let quiet = self.stall_notice_held_by_quiet_hours(task, now).await;
            if matches!(quiet, Ok(true)) {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] stall watchdog: {task_id} {status:?}; parent notice held for quiet hours: {}",
                    verdict_log_summary(&verdict, now)
                );
            } else if matches!(quiet, Ok(false)) {
                let effect_id =
                    notice_effect_id(&state.notices, &task_id, tool_key.as_deref(), &due);
                let work_item = self
                    .ctx
                    .store
                    .work_item_for_execution(&task_id)
                    .ok()
                    .flatten();
                let text = stall_notice_text(
                    work_item.as_deref(),
                    &task_id,
                    &kinds,
                    &verdict.evidence,
                    config,
                    now,
                );
                let mut observation = state.clone();
                observation.verdict = Some(verdict.clone());
                observation.first_sighting = durable_sighting.clone();
                record_notices(
                    &mut observation.notices,
                    &task_id,
                    tool_key.as_deref(),
                    &due,
                    now,
                );
                let quiet_ms = config.no_progress_ms;
                if self.send_worker_stall_observation(ports, task,effect_id,&text,&kinds,Some(json!({"expected":expected_state,"next":observation,"quiet_ms":quiet_ms}))).await == StallNoticeOutcome::Sent {
                    notified = Some(due.clone());
                }
            }
        }
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] FINDING worker_stall: {task_id} {}: {}",
            match status {
                VerdictStatus::PossiblyStalled => "possibly stalled",
                VerdictStatus::WaitingForCompileSlot => "waiting for a compile slot",
                VerdictStatus::Progressing => "still progressing",
                VerdictStatus::CheckingBuildSlots => "checking build-slot holder progress",
                VerdictStatus::BuildSlotsIdle => "stalled: build slots held by idle processes",
                VerdictStatus::ToolCallCutOff => "tool call cut off before it ran",
            },
            verdict_log_summary(&verdict, now)
        );
        if notified.is_none() {
            self.persist_stall_watch(
                &task_id,
                |watch| {
                    watch.rekey_legacy(&task_id, &messages);
                    watch.verdict = Some(verdict.clone());
                    watch.first_sighting = durable_sighting.clone();
                },
                now,
            );
        }
        notified.is_some()
    }

    /// Apply `update` to a running task's stall-watch state, compare-and-set, writing only when
    /// the state changed. Every attempt starts from a fresh read of the row.
    pub fn persist_stall_watch(
        &self,
        task_id: &str,
        update: impl Fn(&mut crate::worker_liveness::stall_watchdog::StallWatchState),
        now: i64,
    ) -> bool {
        use crate::worker_liveness::stall_watchdog::{stall_watch_state, write_stall_watch_state};
        for _ in 0..3 {
            if self.worker_is_paused(task_id) {
                return false;
            }
            let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
                return false;
            };
            if !crate::worker_liveness::stall_watchdog::stall_watch_eligible(&task) {
                return false;
            }
            let current = stall_watch_state(task.progress_json.as_deref());
            let mut next = current.clone();
            update(&mut next);
            if next == current {
                return true;
            }
            match self.ctx.store.update_task_state(
                task_id,
                &TaskStateUpdate {
                    progress_json: Some(write_stall_watch_state(
                        task.progress_json.as_deref(),
                        &next,
                    )),
                    ..Default::default()
                },
                task.row_version,
                now,
            ) {
                Ok(TaskCasOutcome::Applied { .. }) => return true,
                Ok(TaskCasOutcome::Lost) => continue,
                Err(_) => return false,
            }
        }
        false
    }

    /// Refuse to send a notice until the parent's quiet-hours policy is available.
    async fn stall_notice_held_by_quiet_hours(
        &self,
        task: &ManagerTaskRecord,
        now: i64,
    ) -> Result<bool, String> {
        #[cfg(any(test, feature = "test-support"))]
        if crate::test_mode::active() {
            return Ok(self
                .stall_watchdog
                .quiet_hours_override
                .lock()
                .expect("quiet hours override poisoned")
                .unwrap_or(false));
        }
        {
            let Some(directory) = task
                .parent_directory
                .as_deref()
                .filter(|dir| !dir.is_empty())
            else {
                return Ok(false);
            };
            self.ctx
                .core_config
                .ensure_root(Path::new(directory))
                .await
                .map_err(|error| error.message())?;
            merged_quiet_hours_for_directory(directory)
                .and_then(|quiet| quiet_hours_contains_now(now, quiet.as_ref()))
        }
    }

    /// File one replaceable stall notice for the parent. The observation key
    /// deduplicates retries; receipt settlement belongs to the inbox scheduler.
    pub async fn send_worker_stall_notice(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        effect_id: String,
        body: &str,
        kinds: &[crate::worker_liveness::stall_watchdog::StallKind],
    ) -> StallNoticeOutcome {
        self.send_worker_stall_observation(ports, task, effect_id, body, kinds, None)
            .await
    }

    pub async fn send_worker_stall_observation(
        &self,
        _ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        effect_id: String,
        body: &str,
        kinds: &[crate::worker_liveness::stall_watchdog::StallKind],
        observation: Option<Value>,
    ) -> StallNoticeOutcome {
        // Owned executions have one persistent alert cadence. The watchdog
        // still records its diagnostic verdict, but must not send a second alert.
        if self
            .ctx
            .store
            .task_has_stall_owner(&task.background_task_id)
            .unwrap_or(false)
        {
            return StallNoticeOutcome::SuppressedOwned;
        }
        if self.worker_is_paused(&task.background_task_id)
            || self.runner_outage_for_task(&task)
            || crate::awaited_work::holds_stall_reminders(
                &self.ctx.store,
                &task.background_task_id,
                now_ms(),
            )
        {
            return StallNoticeOutcome::Failed;
        }
        // Transcript and machine probes can outlive the running-row snapshot.
        // This prevents queuing an already-obsolete observation; delivery also
        // rechecks the durable source because the parent may be unavailable.
        let observed_run = task.started_at.unwrap_or(task.time_created);
        let Ok(Some(task)) = self.ctx.store.get_task(&task.background_task_id) else {
            return StallNoticeOutcome::Failed;
        };
        if task.started_at.unwrap_or(task.time_created) != observed_run {
            return StallNoticeOutcome::Failed;
        }
        if !crate::worker_liveness::stall_watchdog::stall_watch_eligible(&task) {
            eprintln!("[{PREFRONTAL_MODULE_ID}] stall watchdog: dropped stale observation {} before queuing", task.background_task_id);
            return StallNoticeOutcome::Failed;
        }
        let payload = json!({"worker_run":observed_run,"stall_watch":observation,"worker_stall": kinds.iter().map(|kind| kind.as_str()).collect::<Vec<_>>()});
        let progress = task
            .progress_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .unwrap_or(Value::Null);
        let observed_at = payload
            .pointer("/stall_watch/next/verdict/observedAt")
            .and_then(Value::as_i64)
            .unwrap_or_else(now_ms);
        let Ok(model_content) = self
            .ctx
            .store
            .worker_model_content_at(&task.background_task_id)
        else {
            return StallNoticeOutcome::Failed;
        };
        if prefrontal_core_store::AlfonsoCoreStore::worker_stall_activity_resumed(
            &payload,
            &progress,
            model_content,
            observed_at,
        ) {
            return StallNoticeOutcome::Failed;
        }
        let Some(parent_session_id) = task
            .parent_session_id
            .as_deref()
            .filter(|session| !session.is_empty())
        else {
            return StallNoticeOutcome::Sent;
        };
        let body = match AskStore::list_pending_parent_asks_for_task(self.ctx.store.as_ref(), &task.background_task_id) {
            Ok(asks) if !asks.is_empty() => format!(
                "{body}\nOpen parent ask(s): {}. The worker is waiting for an answer; inspect and answer the ask before considering relaunch or cancellation.",
                asks.iter().map(|ask| ask.request_id.as_str()).collect::<Vec<_>>().join(", ")
            ),
            Ok(_) => body.to_string(),
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] stall watchdog: pending ask read failed for {}: {error}", task.background_task_id);
                format!("{body}\nOpen parent asks could not be checked; inspect the worker's asks before considering relaunch or cancellation.")
            }
        };
        let mut payload = payload;
        payload["parts"] = json!([{"type":"text","text":body}]);
        if crate::inbox::family_f::post(
            self.ctx.store.as_ref(),
            "worker_stall_notice",
            &effect_id,
            Some(&task.background_task_id),
            parent_session_id,
            &payload,
            now_ms(),
        ) {
            StallNoticeOutcome::Sent
        } else {
            StallNoticeOutcome::Failed
        }
    }
}

pub fn merged_quiet_hours_for_directory(
    directory: &str,
) -> Result<Option<QuietHoursConfig>, String> {
    let view = crate::core_config::applied::process_effective(Some(Path::new(directory)))
        .map_err(|refusal| refusal.message())?;
    quiet_hours_in(&view)
}

/// The quiet hours that the effective settings `view` set, if any.
pub fn quiet_hours_in(view: &Value) -> Result<Option<QuietHoursConfig>, String> {
    view.pointer(QUIET_HOURS_PATH)
        .map(|value| serde_json::from_value(value.clone()).map_err(|error| error.to_string()))
        .transpose()
}

pub fn quiet_hours_contains_now(
    now_ms_value: i64,
    quiet: Option<&QuietHoursConfig>,
) -> Result<bool, String> {
    let Some(quiet) = quiet else { return Ok(false) };
    let start = parse_hhmm(&quiet.start)
        .ok_or_else(|| format!("invalid quiet-hours start {}", quiet.start))?;
    let end =
        parse_hhmm(&quiet.end).ok_or_else(|| format!("invalid quiet-hours end {}", quiet.end))?;
    if start == end {
        return Ok(false);
    }
    let cur = local_minutes_since_midnight(now_ms_value)
        .ok_or_else(|| "could not resolve local time for quiet-hours".to_string())?;
    Ok(if start < end {
        cur >= start && cur < end
    } else {
        cur >= start || cur < end
    })
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct QuietHoursConfig {
    pub start: String,
    pub end: String,
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, Default, Deserialize)]
struct NoticesConfigFile {
    #[serde(default)]
    notices: Option<NoticesBlock>,
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, Default, Deserialize)]
struct NoticesBlock {
    #[serde(default)]
    quiet_hours: Option<QuietHoursConfig>,
}

#[cfg(any(test, feature = "test-support"))]
fn read_config_file(path: &Path) -> Result<Option<NoticesConfigFile>, String> {
    let doc = match std::fs::read_to_string(path) {
        Ok(doc) => doc,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("reading {}: {e}", path.display())),
    };
    let json = subc_jsonc::jsonc_to_json(&doc)
        .map_err(|e| format!("invalid jsonc in {}: {e}", path.display()))?;
    serde_json::from_str(&json)
        .map(Some)
        .map_err(|e| format!("invalid config in {}: {e}", path.display()))
}

#[cfg(any(test, feature = "test-support"))]
fn read_notices_block(path: &Path) -> Result<Option<NoticesBlock>, String> {
    Ok(read_config_file(path)?.and_then(|file| file.notices))
}

#[cfg(any(test, feature = "test-support"))]
pub fn merged_quiet_hours_from_paths(
    global: &Path,
    project: &Path,
) -> Result<Option<QuietHoursConfig>, String> {
    let mut quiet = read_notices_block(global)?.and_then(|notices| notices.quiet_hours);
    if let Some(project_notices) = read_notices_block(project)? {
        if project_notices.quiet_hours.is_some() {
            quiet = project_notices.quiet_hours;
        }
    }
    Ok(quiet)
}

#[cfg(unix)]
pub(super) fn local_minutes_since_midnight(now_ms_value: i64) -> Option<i32> {
    let secs: libc::time_t = (now_ms_value / 1000) as libc::time_t;
    let mut out = std::mem::MaybeUninit::<libc::tm>::uninit();
    let ptr = unsafe { libc::localtime_r(&secs, out.as_mut_ptr()) };
    if ptr.is_null() {
        return None;
    }
    let tm = unsafe { out.assume_init() };
    Some(tm.tm_hour * 60 + tm.tm_min)
}

#[cfg(windows)]
pub(super) fn local_minutes_since_midnight(now_ms_value: i64) -> Option<i32> {
    windows_local_minutes(now_ms_value, None)
}

#[cfg(windows)]
fn windows_local_minutes(
    unix_ms: i64,
    zone: Option<&windows_sys::Win32::System::Time::DYNAMIC_TIME_ZONE_INFORMATION>,
) -> Option<i32> {
    use windows_sys::Win32::Foundation::{FILETIME, SYSTEMTIME};
    use windows_sys::Win32::System::Time::{
        FileTimeToSystemTime, SystemTimeToTzSpecificLocalTimeEx,
    };

    // FILETIME counts 100 ns ticks since 1601-01-01 UTC, not the Unix epoch.
    const UNIX_EPOCH_FILETIME_MS: i64 = 11_644_473_600_000;
    let ticks = u64::try_from(unix_ms.checked_add(UNIX_EPOCH_FILETIME_MS)?)
        .ok()?
        .checked_mul(10_000)?;
    let file_time = FILETIME {
        dwLowDateTime: ticks as u32,
        dwHighDateTime: (ticks >> 32) as u32,
    };
    let mut utc = SYSTEMTIME::default();
    let mut local = SYSTEMTIME::default();
    // A null zone selects Windows' active time zone, including its DST rules.
    let zone = zone.map_or(std::ptr::null(), std::ptr::from_ref);
    // SAFETY: The pointers refer to live inputs and separate writable outputs.
    // A null zone is allowed. Only use the output if both conversions succeed.
    let converted = unsafe {
        FileTimeToSystemTime(&file_time, &mut utc) != 0
            && SystemTimeToTzSpecificLocalTimeEx(zone, &utc, &mut local) != 0
    };
    converted.then(|| i32::from(local.wHour) * 60 + i32::from(local.wMinute))
}

#[cfg(not(any(unix, windows)))]
pub(super) fn local_minutes_since_midnight(_now_ms_value: i64) -> Option<i32> {
    None
}

#[cfg(all(test, windows))]
mod quiet_hours_tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use windows_sys::Win32::System::Time::DYNAMIC_TIME_ZONE_INFORMATION;

    #[test]
    fn quiet_hours_windows_conversion_crosses_local_midnight() {
        // UTC+09:00 enters Dec 31 while UTC is still on Dec 30; UTC-09:00
        // does not enter Jan 1 until nine hours after UTC does.
        for (key, bias, midnight) in [
            (
                "Tokyo Standard Time",
                -9 * 60,
                Utc.with_ymd_and_hms(1969, 12, 30, 15, 0, 0).unwrap(),
            ),
            (
                "UTC-09",
                9 * 60,
                Utc.with_ymd_and_hms(2026, 1, 1, 9, 0, 0).unwrap(),
            ),
        ] {
            // The dynamic conversion looks up a registered zone even with DST disabled.
            let mut zone = DYNAMIC_TIME_ZONE_INFORMATION {
                Bias: bias,
                DynamicDaylightTimeDisabled: true,
                ..Default::default()
            };
            let name: Vec<_> = key.encode_utf16().collect();
            zone.TimeZoneKeyName[..name.len()].copy_from_slice(&name);
            let midnight_ms = midnight.timestamp_millis();
            assert_eq!(
                windows_local_minutes(midnight_ms - 1, Some(&zone)),
                Some(1439)
            );
            assert_eq!(windows_local_minutes(midnight_ms, Some(&zone)), Some(0));
        }
    }

    #[test]
    fn quiet_hours_reports_an_unsupported_windows_date() {
        let quiet = QuietHoursConfig {
            start: "22:00".into(),
            end: "07:00".into(),
        };
        // This timestamp fits in u64 FILETIME ticks but exceeds the Win32 API's range.
        let unsupported = Utc.with_ymd_and_hms(31_000, 1, 1, 0, 0, 0).unwrap();
        assert_eq!(
            quiet_hours_contains_now(unsupported.timestamp_millis(), Some(&quiet)),
            Err("could not resolve local time for quiet-hours".into())
        );
    }
}
