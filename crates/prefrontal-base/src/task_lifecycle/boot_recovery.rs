//! Restore work state from durable task rows.

use crate::op_error::ManagerOpError;
use crate::task_lifecycle::work_delivery_items::{slot_prompt, QueuedTask};
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::{resolve_model_key, task_session_directory};
use crate::task_lifecycle::work_service::WorkService;
use prefrontal_core::manager::{candidacy::SessionCandidacy, ManagerTaskRecord, ManagerTaskStore};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;

impl WorkService {
    pub fn bootstrap_running_candidacy(
        &self,
        store: &AlfonsoCoreStore,
        ports: &dyn WorkPorts,
        session_id: &str,
    ) {
        if crate::session_lock!(self.candidacy, Candidacy).contains_key(session_id) {
            return;
        }
        // The status poll calls this before every read, so it shares the revision-checked
        // worker reading rather than hydrating the task's run document again.
        let Ok(Some(task)) = self.worker_reads.by_session(store, session_id) else {
            return;
        };
        if task.task_state.as_deref() != Some("running") {
            return;
        }
        let owner = task.owner_provider_id.clone().unwrap_or_default();
        let started = task.started_at.unwrap_or(task.time_created);
        self.working_set.remember(&task);
        self.insert_candidacy_if_absent(
            ports,
            session_id.to_string(),
            SessionCandidacy::new(started, owner, task_session_directory(&task)),
        );
    }

    pub fn rehydrate_boot_tasks(
        &self,
        store: &AlfonsoCoreStore,
        ports: &dyn WorkPorts,
        tasks: Vec<ManagerTaskRecord>,
        now: i64,
    ) -> Result<(usize, usize), ManagerOpError> {
        self.working_set.hydrate(&tasks);
        if let Some(latest) = tasks.iter().filter_map(|task| task.queued_at).max() {
            let mut clock = self.queue_clock.lock().expect("queue clock poisoned");
            *clock = (*clock).max(latest);
        }
        let _ = self.seed_liveness_probe_population_from(ports, &tasks, now);
        let mut reattached = 0;
        let mut requeued = 0;
        let mut detached = 0;
        for task in tasks {
            let task_id = task.background_task_id.clone();
            if self.worker_is_paused(&task_id) {
                if !self.owner_pause_stop_confirmed(&task) {
                    self.acquire_slot_for_recovery(&task_id);
                    continue;
                }
                self.release_slot(&task_id);
                if let Some(queued) = self.queued_owner_resume(&task) {
                    self.queued
                        .lock()
                        .expect("queued poisoned")
                        .insert(task_id, queued);
                    requeued += 1;
                }
                continue;
            }
            let _model = resolve_model_key(&task);
            let provider = task.owner_provider_id.clone().unwrap_or_default();
            let session_id = task.session_id.clone().filter(|s| !s.is_empty());
            let state = task.task_state.as_deref().unwrap_or("");

            // EXHAUSTIVE disposition, no silent auto-continue and no silent drop.
            // A DETACHED task (clean-detach shutdown) must NOT be auto-reattached into active polling: `detached` means
            // "needs an EXPLICIT resume" (the parent decides). It is rehydrated as DORMANT: left in its
            // detached state, no candidacy + no slot, recoverable via an explicit resume
            // (background_prompt). NOT dropped, NOT auto-driven.
            if state.starts_with("detached") || task.recovery_state == "detached" {
                detached += 1;
                continue;
            }

            // A `completing` row (the running→completing CAS already won at crash time):
            // PRESERVE it; do NOT force it to `running` (that would reopen the crash-
            // resurrection window the CAS closed, and the snapshot/abort/notify may already be
            // partly done). It is in-flight, so re-acquire its slot, but do NOT seed candidacy
            // (the gate would hit the `completing` fence). The completing-recovery pass
            // (run_completing_recovery, boot + slow cadence) re-drives it idempotently to
            // terminal via finalize_completed_task.
            if state == "completing" {
                if session_id.is_some() {
                    // acquire_slot_for_recovery is IDEMPOTENT (skips if a guard already exists), so
                    // a re-run / partial-retry of rehydrate does NOT drop+leak the prior SlotGuard
                    // (a bare insert would overwrite it without releasing → a slot under-count). COUNT
                    // only when a slot was ACTUALLY acquired (the call returns false on a pre-existing
                    // guard) so `reattached` is an honest boot-health metric, not an over-count.
                    if self.acquire_slot_for_recovery(&task_id) {
                        reattached += 1;
                    }
                }
                // A no-session `completing` row holds NO slot (it is unrecoverable → the recovery
                // pass SnapshotFailed-terminalizes it), so it is NOT a reattach.
                continue;
            }

            // A `starting` row with NO session but a RECOVERABLE create intent (unsettled, OR
            // settled completed/terminal: anything but a retired superseded/not_sent): PRESERVE
            // `starting` (re-acquire its slot), do NOT force it to `pending`+requeue. Requeuing
            // would (a) re-dispatch a SECOND create_session and (b) let a settled-completed
            // create leave its LIVE session untracked → a DOUBLE SPAWN after the intent prunes.
            // The post-rehydrate run_settled_create_recovery (async, from main) then adopts the
            // landed session or terminalizes a settled failure; the unsettled case is driven by
            // the reconcile loop. Only a no-session `starting` with NO recoverable create intent
            // is a genuine never-dispatched task → requeue (falls through to the match below).
            if state == "starting"
                && session_id.is_none()
                && self.has_recoverable_create_intent(&task_id)?
            {
                if self.acquire_slot_for_recovery(&task_id) {
                    // Rehydrating the same task again should not leak another slot guard.
                    reattached += 1;
                }
                continue;
            }

            // A `starting` row WITH a bound session: the create bound the session, but the durable
            // initial-prompt dispatch + Starting→Running had NOT completed at crash time (the
            // prompt-before-running ordering in start_task_body / recover_one_settled_create). Do
            // NOT force it to `running` via the generic arm below: that would bypass the
            // prompt-before-running invariant and seed candidacy for a worker that never received
            // its first task message (it would idle forever, then zombie-fail). PRESERVE `starting`
            // + re-acquire the slot; run_settled_create_recovery's bound branch dispatches the
            // deterministic initial-prompt-{task_id} (idempotent) and only THEN drives Running.
            if state == "starting" && session_id.is_some() {
                if self.acquire_slot_for_recovery(&task_id) {
                    reattached += 1;
                }
                continue;
            }

            // A row already in the canonical running shape needs no store mutation. In particular,
            // keep `time_updated` at the last durable activity/error write: refreshing it at every
            // module boot would repeatedly postpone the stale-failure consumer.
            if state == "running" {
                if session_id.is_some() {
                    if self.restore_queued_auth_resend(&task) {
                        requeued += 1;
                        continue;
                    }
                    let acquired = self.acquire_slot_for_recovery(&task_id);
                    // `seed_liveness_probe_population_from` already created the candidacy overlay
                    // directly from this row before state-specific recovery began.
                    if acquired {
                        reattached += 1;
                    }
                } else {
                    if !self.force_task_state(&task, "pending", "pending")? {
                        continue;
                    }
                    self.queued
                        .lock()
                        .expect("queued poisoned")
                        .insert(task_id, QueuedTask::from_record(&task, i64::MAX));
                    requeued += 1;
                }
                continue;
            }

            // Any active in-flight token that is not already canonical is normalized so every
            // subsequent transition is legal. Session presence selects the target: bound rows
            // become running; unbound rows become pending and re-enter the normal scheduler path.
            match (state, session_id) {
                (_, Some(session_id)) => {
                    // Only seed the row whose listed version won normalization. A newer writer
                    // owns a changed row, including one that has already become terminal.
                    if !self.force_task_state(&task, "running", "running")? {
                        continue;
                    }
                    // Rehydrating the same task again should not leak another slot guard.; the bool says whether a slot was ACTUALLY
                    // acquired (false = a guard already existed, e.g. a rehydrate re-run) so the
                    // `reattached` metric counts real reattachments, not re-scans (the completing
                    // branch does the same).
                    let acquired = self.acquire_slot_for_recovery(&task_id);
                    // started_at recovery: a row whose started_at was never stamped (a crash
                    // before the running transition) must NOT default to now_ms(): that scopes
                    // the gate's transcript read to post-boot and hides pre-restart output
                    // (false no-output / never-complete). Fall back to the row's creation time.
                    let started = task.started_at.unwrap_or(task.time_created);
                    self.insert_candidacy(
                        ports,
                        session_id,
                        SessionCandidacy::new(started, provider, task_session_directory(&task)),
                    );
                    if acquired {
                        reattached += 1;
                    }
                }
                (_, None) => {
                    if !self.force_task_state(&task, "pending", "pending")? {
                        continue;
                    }
                    self.queued
                        .lock()
                        .expect("queued poisoned")
                        .insert(task_id, QueuedTask::from_record(&task, i64::MAX));
                    requeued += 1;
                }
            }
        }
        for task in store
            .list_slot_prompt_tasks()
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        {
            if slot_prompt(&task).is_some() {
                self.queued.lock().expect("queued poisoned").insert(
                    task.background_task_id.clone(),
                    QueuedTask::from_record(&task, now),
                );
                requeued += 1;
            } else {
                store
                    .clear_slot_prompt(&task.background_task_id, None, now)
                    .map_err(|error| ManagerOpError::store(error.to_string()))?;
            }
        }
        if detached > 0 {
            eprintln!("[{PREFRONTAL_MODULE_ID}] rehydrate: {detached} detached task(s) left dormant (await explicit resume)");
        }
        Ok((reattached, requeued))
    }
}
