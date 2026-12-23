use crate::clock::now_ms;
use crate::heap_future::heap_future;
use crate::llm_runner_consumer::LlmRunnerLineageRunState;
use crate::task_lifecycle::work_delivery_items::GateEvalInFlight;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::empty_commit_sha_contract_decision;
use crate::task_lifecycle::work_prompt_items::is_terminal_state_token;
use crate::task_lifecycle::work_prompt_items::tracked_tree_diff_paths;
use crate::task_lifecycle::work_prompt_items::ContractCheck;
use crate::task_lifecycle::work_service::WorkService;
use crate::task_lifecycle::work_settlement_items::run_scoped_finalization_ids;
use crate::work_run_state::worker_substrate;
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_core::effects::EffectStore;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::sync::Arc;

impl WorkService {
    /// Evaluate the agent finalization contract for a session the gate just decided Complete.
    /// Pure decisions live in `finalization_contract`; this method does the I/O around them:
    /// the task/worktree row read, the council-children store read, and the bounded worktree
    /// git observation (spawn_blocking + timeout: a hung git must not wedge gate eval).
    pub async fn check_finalization_contract(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
    ) -> ContractCheck {
        use crate::finalization_contract as fc;
        if let Ok(Some(task)) = self.worker_reads.by_session(&self.ctx.store, session_id) {
            heap_future(|| Box::pin(self.capture_pending_mason_reports(&task))).await;
        }
        let reading = match self.worker_reads.by_session(&self.ctx.store, session_id) {
            Ok(Some(t)) => t,
            Ok(None) => return ContractCheck::NotApplicable, // no task → nothing to enforce
            Err(_) => return ContractCheck::Unknown,         // fail closed, no state change
        };
        let task = &reading.task;
        let state = &reading.state;
        // A host rate-limit banner is the whole reply for any worker class, not only
        // masons: a sidekick that returns "All 1 account(s) rate-limited" as its answer
        // otherwise completes successfully, the parent receives the banner as research,
        // and the route is never cooled, so the next sidekick lands on the same wall.
        if let Some(quota) = crate::worker_liveness::newest_assistant_provider_quota(messages) {
            return ContractCheck::ImmediateTerminal {
                reason: crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED,
                message: quota.host_text,
            };
        }
        let Some(agent_class) = fc::contract_agent(task.agent.as_deref()) else {
            return ContractCheck::NotApplicable;
        };
        match agent_class {
            fc::ContractAgent::Mason => {
                if state.active_run_id.is_some() {
                    return ContractCheck::Unknown;
                }
                // All runs in this attempt share a declaration, including a nudge after submission.
                // A revived attempt must not inherit it even if the worktree still has the same HEAD.
                let (parsed, parse_refusal) =
                    fc::mason_result_for_task_with_state(task, state, messages);
                if parsed.is_none() && fc::mason_reports_pending_with_state(task, state) {
                    return ContractCheck::Unknown;
                }
                if let Some(repair) = parsed.as_ref().and_then(|parsed| parsed.repair) {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] INFO: mason result block repaired task_id={} repair={repair} (missing close tag)",
                        task.background_task_id
                    );
                }
                let worktree = parse_worktree(task);
                // The worktree observation runs bounded on the blocking pool: status + HEAD
                // (with the branch-ref fallback for a reclaimed directory). A timeout or join
                // failure degrades to "unobserved": the pure check maps a present-directory
                // unobserved status to worktree_uninspectable (a nudgeable failure, not a wedge).
                let observation =
                    match fc::mason_worktree_for_observation(parsed.as_ref(), worktree.as_ref()) {
                        Ok(None) | Err(_) => fc::WorktreeObservation {
                            dirty_status: None,
                            head_sha: None,
                            tracked_tree_paths: None,
                            directory_missing: worktree.is_none(),
                        },
                        Ok(Some((parsed, wt))) => {
                            let wt = wt.clone();
                            let needs_tree_diff = parsed.changed_files.is_empty();
                            let reported_sha = parsed.commit_sha.clone();
                            let obs = tokio::time::timeout(
                                std::time::Duration::from_secs(10),
                                tokio::task::spawn_blocking(move || {
                                    let missing = !std::path::Path::new(&wt.path).is_dir();
                                    let head_sha = crate::worktree::resolve_worktree_head_sha(&wt);
                                    let tracked_tree_paths = if needs_tree_diff
                                        && head_sha.as_deref().is_some_and(|head| {
                                            head != wt.base_sha
                                                && reported_sha.as_deref() == Some(head)
                                        }) {
                                        head_sha
                                            .as_deref()
                                            .and_then(|head| tracked_tree_diff_paths(&wt, head))
                                    } else {
                                        None
                                    };
                                    fc::WorktreeObservation {
                                        dirty_status: if missing {
                                            None
                                        } else {
                                            wt.recorded_dirty_status(&wt.branch)
                                        },
                                        head_sha,
                                        tracked_tree_paths,
                                        directory_missing: missing,
                                    }
                                }),
                            )
                            .await;
                            match obs {
                                Ok(Ok(o)) => o,
                                // Timeout / join error → unobserved with the directory presumed
                                // present: maps to worktree_uninspectable below.
                                _ => fc::WorktreeObservation {
                                    dirty_status: None,
                                    head_sha: None,
                                    tracked_tree_paths: None,
                                    directory_missing: false,
                                },
                            }
                        }
                    };
                let observation_for_check = observation.clone();
                match fc::check_mason_contract(parsed.as_ref(), worktree.as_ref(), move || {
                    observation_for_check
                }) {
                    Ok(_) => {
                        ports
                            .check_background_completion(
                                task,
                                fc::mason_completion_report_id_with_state(task, state, messages),
                            )
                            .await
                    }
                    Err(failure) => {
                        let failure = match failure {
                            fc::MasonContractFailure::MissingContract { .. } => {
                                fc::MasonContractFailure::MissingContract {
                                    refusal: parse_refusal,
                                }
                            }
                            other => other,
                        };
                        if let Some(decision) = empty_commit_sha_contract_decision(
                            parsed.as_ref(),
                            worktree.as_ref(),
                            &observation,
                        )
                        .await
                        {
                            return decision;
                        }
                        ContractCheck::Failed {
                            kind: failure.kind(),
                            nudge_text: fc::mason_nudge_text_with_state(
                                task,
                                state,
                                &failure,
                                worktree.as_ref(),
                                observation.dirty_status.as_deref(),
                            ),
                            refusal: fc::mason_failure_reason_with_state(task, state, &failure),
                            counts_attempt: true,
                        }
                    }
                }
            }
        }
    }

    /// Handle a host `session.deleted`: cancel the task bound to the deleted session (so its
    /// disappearance is recorded as a deliberate cancel, NOT a later silent-crash), and
    /// terminalize every task PARENTED under it (a child can never get its parent answer /
    /// completion wake once the parent session is gone). Each terminal goes through the
    /// orphan-safe shared path (releases the slot, drops candidacy). Mirrors the TS
    /// `session.deleted` cascade.
    /// Returns DURABLE SUCCESS: true only when the cascade is provably complete: the children list
    /// read succeeded AND every child is now terminal or `completing` (which has its own recovery
    /// driver). A false return means a transient store error left a child unhandled (especially a
    /// DETACHED child, which has NO other driver and would strand forever), so the caller MUST keep
    /// the tombstone and let the boot redrive re-run the (idempotent) cascade. The directly-bound
    /// task is NOT gated here: it has its own SessionGone poll-path recovery.
    pub async fn handle_session_deleted(&self, ports: &dyn WorkPorts, session_id: &str) -> bool {
        crate::persona::role::pin::store::release_spawn_session(session_id);
        // 1. The directly-bound task → cancel via the AUTHORITATIVE SessionDeleted event (NOT
        // CancelTask): SessionDeleted resolves a `completing` row too (the session is provably
        // gone, so no live completion to drop), whereas CancelTask is fenced from completing and
        // would silently no-op → the row would strand until the ~15-min recovery deadline failed
        // it as the wrong reason (snapshot_failed instead of session_deleted). NOTE: if the
        // `completing` row already has a SUCCESSFUL result (a live finalizer won the snapshot
        // first), finalize_terminal's forbid_if_result guard makes THIS SessionDeleted terminal CAS
        // intentionally LOSE: the already-recorded success stands, which is correct (a delete that
        // races a just-finished task should not clobber its real result). The completion path then
        // drives it terminal.
        // PROVE the directly-bound task settled before clearing the tombstone (NOT best-effort): a
        // direct `detached_running` task whose own session is deleted has its OWN SessionGone poll
        // recovery, but if its terminal CAS/store write fails once here AND it is detached (no poll
        // driver until restart), it strands. So fold it into the durable-success proof: after
        // terminalizing, re-read it and require terminal / `completing` (own recovery) / gone.
        let mut all_settled = true;
        // Explicit match (NOT `if let Ok(Some(..))`): a STORE ERROR on the direct-task lookup must
        // NOT be swallowed as "no direct task": that would leave all_settled=true and, if children
        // are settled/absent, return true → the caller clears the tombstone while the directly-bound
        // task was never terminalized (a permanent strand on a transient blip, the exact thing the
        // durable-success proof exists to prevent). Treat Err as not-proven → return false (keep the
        // tombstone for the redrive). Ok(None) = no direct task bound → nothing to prove here.
        match self.ctx.store.get_task_by_session(session_id) {
            Err(_) => return false,
            Ok(None) => {}
            Ok(Some(direct)) => {
                self.terminalize_session(
                    ports,
                    session_id,
                    TaskTransitionEvent::SessionDeleted,
                    "session_deleted",
                    Some("host session was deleted".to_string()),
                )
                .await;
                let settled = match self.ctx.store.get_task(&direct.background_task_id) {
                    Ok(Some(t)) => t
                        .task_state
                        .as_deref()
                        .is_some_and(|s| is_terminal_state_token(s) || s == "completing"),
                    Ok(None) => true, // gone → settled
                    Err(_) => false,  // unprovable → keep the tombstone
                };
                if !settled {
                    all_settled = false;
                }
            }
        }
        // 2. Tasks parented under the deleted session → terminalize (by their own session if
        //    bound, else fail the unbound task by id). A list-read ERROR means we cannot prove the
        //    cascade completed → return false so the tombstone survives for the boot redrive.
        let children = match self.ctx.store.live_task_projections_by_parent(session_id) {
            Ok(c) => c,
            Err(_) => return false,
        };
        let mut all_children_settled = all_settled;
        {
            for child in children {
                if child
                    .task_state
                    .as_deref()
                    .is_some_and(is_terminal_state_token)
                {
                    continue;
                }
                match child.session_id.as_deref().filter(|s| !s.is_empty()) {
                    Some(child_session) => {
                        // Use SessionDeleted (NOT CancelTask): CancelTask is fenced from
                        // `completing`, so a child mid-completion would no-op the cascade and then
                        // completion-recovery could finalize it as `completed` with an UNSUPPRESSED
                        // notify toward the now-deleted parent. SessionDeleted is legal from every
                        // non-terminal state (incl completing) and, with reason
                        // parent_session_deleted, finalize_terminal suppresses the parent wake.
                        self.terminalize_session(
                            ports,
                            child_session,
                            TaskTransitionEvent::SessionDeleted,
                            "parent_session_deleted",
                            Some("parent session was deleted before the task finished".to_string()),
                        )
                        .await;
                    }
                    None => {
                        // Unbound child of a deleted parent → terminalize with SessionDeleted (NOT
                        // SessionMissing): the child may be `detached_pending`, which rejects
                        // SessionMissing (Illegal → strand forever) but accepts SessionDeleted →
                        // Cancelled. finalize_terminal owns the slot release.
                        let _ = self
                            .fail_unbound_task_with(
                                ports,
                                &child.background_task_id,
                                TaskTransitionEvent::SessionDeleted,
                                "parent_session_deleted",
                                "parent session was deleted before the task started",
                            )
                            .await;
                    }
                }
                // PROVE the child is now settled before we let the caller clear the tombstone:
                // re-read its state. ONLY a TERMINAL child counts as settled. A `completing` child is
                // NOT settled here (it was, until the tombstone became load-bearing): its racing
                // completion finalizes it `completed` and consults the tombstone in finalize_terminal
                // to SUPPRESS the wake to the deleted parent, so the tombstone MUST survive until the
                // child reaches terminal. Keeping it non-settled makes this cascade return false, the
                // tombstone persists, and the recovery-cadence redrive clears it once the completing
                // child terminalizes. Anything else (store error, non-terminal) is likewise not
                // provably settled. A DETACHED child that did not settle is the critical case (no
                // other driver). A re-read error is also "not provably settled".
                let settled = match self.ctx.store.get_task(&child.background_task_id) {
                    Ok(Some(t)) => t.task_state.as_deref().is_some_and(is_terminal_state_token),
                    _ => false,
                };
                if !settled {
                    all_children_settled = false;
                }
                // SUPPRESS the child's parent-wake unconditionally: the parent is PROVABLY gone (we
                // are handling its deletion), so a notify-{child} can never be consumed. The
                // reason-keyed suppression in finalize_terminal only covers the case where the
                // SessionDeleted cascade WINS the terminal CAS, but a child `completing` WITH a
                // result makes that CAS LOSE (forbid_if_result), and a racing/recovery completion
                // then finalizes it `completed` and creates an UNSUPPRESSED notify toward the
                // deleted parent. Superseding here catches that notify (already created by the
                // winning completion). supersede_intent only retires a sent_pending row → idempotent
                // and harmless if none exists. (A completion that creates the notify AFTER this
                // supersede is a tiny window, and that wake 404-settles at the executor: it cannot
                // redrive forever.)
                // Retire BOTH the current run-scoped notify id AND the legacy un-scoped shape (a
                // pre-scoping row for this child may still sit unsettled in the ledger).
                let now = now_ms();
                let _ = self
                    .ctx
                    .store
                    .retire_intent_for_deleted_target(&run_scoped_finalization_ids(&child).1, now);
                let _ = self.ctx.store.retire_intent_for_deleted_target(
                    &format!("notify-{}", child.background_task_id),
                    now,
                );
            }
        }
        // Remove the deleted session from tracking and queue its KV deletion.
        {
            let emitter = ports.session_liveness_emitter();
            drop(emitter.observe_gone(session_id));
        }
        all_children_settled
    }

    /// Terminalize a silently-crashed task that left no output: the session vanished
    /// and the gate found no valid output, so there is nothing to complete. Routes through
    /// the state machine (Running --SessionMissing--> Error) so the persisted task_state is
    /// a CANONICAL token (NOT a raw "failed" string that parse_state_token rejects, which
    /// would make the row permanently un-routable), and RELEASES the slot (else every
    /// silent crash leaks one slot until the model saturates). Mirrors terminalize_zombie.
    pub async fn fail_crashed(&self, ports: &dyn WorkPorts, session_id: &str) {
        // Missing assistant text is not proof of a crash when Broca has a
        // provider error for the ended run. Gate-driven absence checks can
        // arrive here without passing through the status-poll terminal handler.
        if let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) {
            if worker_substrate(&task).is_llm_runner() {
                if Box::pin(self.try_complete_declared_runner_gone(ports, &task, session_id)).await
                {
                    return;
                }
                match Box::pin(self.llm_runner_status_snapshot_for_task_as(
                    ports,
                    &task,
                    session_id,
                    "crash_confirmation",
                ))
                .await
                {
                    Ok(Some((_, snapshot)))
                        if snapshot.state == Some(LlmRunnerLineageRunState::Error) =>
                    {
                        let provider = task.owner_provider_id.as_deref().unwrap_or_default();
                        heap_future(|| {
                            self.handle_broca_terminal_status(
                                ports,
                                &task,
                                session_id,
                                provider,
                                &snapshot,
                                now_ms(),
                            )
                        })
                        .await;
                        return;
                    }
                    Err(_) | Ok(None) => return,
                    _ => {}
                }
            }
        }
        self.terminalize_session(
            ports,
            session_id,
            TaskTransitionEvent::SessionMissing,
            "crashed",
            Some("session vanished without assistant output (crashed)".to_string()),
        )
        .await;
    }

    /// Count one gate evaluation in `gate_evals_in_flight` until the returned guard drops. Hold the
    /// guard across the evaluation: it uncounts on every exit, including a panic or a cancelled task.
    pub fn gate_eval_in_flight(&self) -> GateEvalInFlight {
        GateEvalInFlight::enter(Arc::clone(&self.ctx.observable))
    }
}
