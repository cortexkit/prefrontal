use crate::clock::now_ms;
#[cfg(any(test, feature = "test-support"))]
use crate::effect_dispatch::dispatch_one;
#[cfg(any(test, feature = "test-support"))]
use crate::effect_dispatch::EffectDispatchInput;
#[cfg(any(test, feature = "test-support"))]
use crate::effect_dispatch::EffectExecutor;
use crate::op_error::ManagerOpError;
use crate::task_lifecycle::work_delivery_items::remaining_reply_budget;
use crate::task_lifecycle::work_delivery_items::reply_deadline;
use crate::task_lifecycle::work_params::opt_str;
use crate::task_lifecycle::work_params::req_str;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::already_finalized_reply;
use crate::task_lifecycle::work_prompt_items::is_terminal_state_token;
use crate::task_lifecycle::work_prompt_items::CANCEL_REPLY_BUDGET_MS;
use crate::task_lifecycle::work_service::WorkService;
use crate::worktree::task_checkout::parse_worktree;
#[cfg(any(test, feature = "test-support"))]
use prefrontal_core::effects::dispatch::DispatchOutcome;
#[cfg(any(test, feature = "test-support"))]
use prefrontal_core::effects::dispatch::EpochMirror;
use prefrontal_core::manager::store::FinalizeDisposition;
use prefrontal_core::manager::store::TerminalChildCascade;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;
#[cfg(any(test, feature = "test-support"))]
use std::sync::Mutex;

impl WorkService {
    /// Cancel the runner and release its scope without discarding the checkout.
    pub async fn cancel_for_replaced_computer(
        &self,
        ports: Arc<dyn WorkPorts>,
        task_id: &str,
    ) -> Result<Option<String>, ManagerOpError> {
        use prefrontal_core_store::replaced_computer::CODE;
        let Some(task) = self
            .ctx
            .store
            .get_task(task_id)
            .map_err(ManagerOpError::store)?
        else {
            return Ok(Some("not_found".into()));
        };
        let state = task.task_state.as_deref().unwrap_or(&task.status_snapshot);
        if is_terminal_state_token(state) {
            if task.terminal_reason.as_deref() == Some(CODE) {
                return Ok(ports
                    .stop_cancelled_scope(task_id, CANCEL_REPLY_BUDGET_MS)
                    .await?
                    .then(|| "cancelled".into()));
            }
            return Ok(Some(state.into()));
        }
        self.queued.lock().expect("queued poisoned").remove(task_id);
        let event = if state.starts_with("detached") {
            TaskTransitionEvent::SessionDeleted
        } else {
            TaskTransitionEvent::CancelTask
        };
        let Some(tail) = self
            .finalize_terminal_durable_with_actor(
                ports.as_ref(),
                &task,
                event,
                CODE,
                Some(CODE.into()),
                false,
                true,
                false,
                None,
                true,
                false,
            )
            .await?
        else {
            return Ok(None);
        };
        self.run_terminal_tail(ports.as_ref(), tail).await;
        Ok(ports
            .stop_cancelled_scope(task_id, CANCEL_REPLY_BUDGET_MS)
            .await?
            .then(|| "cancelled".into()))
    }

    /// CANCEL a task (`background_finalize(cancel)`): stop the worker AND discard its worktree.
    /// Routes by current state: a TERMINAL task is a pure discard (stop is a no-op); an ACTIVE
    /// (pending/running) or DETACHED task is terminalized through the shared terminal core (which
    /// aborts the runner + wakes the parent), then its worktree+branch are force-removed. Mirrors
    /// TS `cancelTask({discardWorktree})` + `cancelDetachedTask` + the terminal→discard routing the
    /// consolidated `background_finalize` does.
    pub async fn task_lifecycle_cancel_op(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.cancel_op_with_reply_budget(ports.clone(), params, CANCEL_REPLY_BUDGET_MS)
            .await
    }

    pub fn enqueue_terminal_child_cancellations(
        &self,
        ports: &dyn WorkPorts,
        parent: &ManagerTaskRecord,
    ) {
        if parent
            .session_id
            .as_deref()
            .filter(|id| !id.is_empty())
            .is_none()
        {
            return;
        }
        let parent_task_id = parent.background_task_id.clone();
        let Some(cascade) = self
            .ctx
            .store
            .get_terminal_child_cascade(&parent_task_id)
            .ok()
            .flatten()
        else {
            return;
        };
        let runtime = Arc::new(self.clone());
        let runtime_ports = ports.clone_work_ports();
        // Fast path: drain the durable cascade row rather than a process-local child list.
        // The terminal CAS already recorded the row; a crash before this spawn is recovered
        // by the boot/cadence drain of the same outbox.
        tokio::spawn(async move {
            let _ = runtime
                .drain_one_terminal_child_cascade(runtime_ports.clone(), &cascade)
                .await;
        });
    }

    pub async fn drain_one_terminal_child_cascade(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        cascade: &TerminalChildCascade,
    ) -> bool {
        let parent_task_id = cascade.parent_task_id.as_str();
        let parent_session_id = cascade.parent_session_id.as_str();
        let replacing = self
            .ctx
            .store
            .get_task(parent_task_id)
            .ok()
            .flatten()
            .is_some_and(|parent| {
                parent.terminal_reason.as_deref()
                    == Some(prefrontal_core_store::replaced_computer::CODE)
            });
        let children = match self
            .ctx
            .store
            .list_children_admitted_before(parent_session_id, cascade.created_at)
        {
            Ok(children) => children,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: could not enumerate children of terminal task {parent_task_id}: {error}"
                );
                return false;
            }
        };
        for child in children {
            let state = child
                .task_state
                .as_deref()
                .unwrap_or(&child.status_snapshot);
            if is_terminal_state_token(state) {
                continue;
            }
            let child_id = child.background_task_id;
            if replacing {
                if let Err(error) = self
                    .cancel_for_replaced_computer(ports.clone(), &child_id)
                    .await
                {
                    tracing::warn!(task_id = %child_id, message = %error.message, "could not cancel child of a worker on a replaced computer");
                }
                continue;
            }
            let params = json!({
                "backgroundTaskId": child_id,
                "reason": format!("parent task {parent_task_id} terminalized"),
            });
            match self
                .cancel_op_with_reply_budget(ports.clone(), params, CANCEL_REPLY_BUDGET_MS)
                .await
            {
                Ok(reply) if reply.get("ok").and_then(Value::as_bool) == Some(true) => {}
                Ok(reply) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: canceling child {child_id} after parent {parent_task_id} terminalized did not complete: {reply}"
                ),
                Err(error) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: canceling child {child_id} after parent {parent_task_id} terminalized failed: {}",
                    error.message
                ),
            }
        }
        #[cfg(any(test, feature = "test-support"))]
        ports.run_terminal_cascade_between_drain_and_clear_hook();
        match self
            .ctx
            .store
            .try_clear_terminal_child_cascade(parent_task_id)
        {
            Ok(cleared) => cleared,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: could not clear terminal-child cascade for {parent_task_id}: {error}"
                );
                false
            }
        }
    }

    /// BOOT/cadence redrive of the parent-terminal child-cascade outbox: cancel remaining
    /// non-terminal direct children and clear the row only after a re-query proves none remain.
    pub async fn task_lifecycle_drain_terminal_child_cascades(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
    ) -> usize {
        let pending = match self.ctx.store.list_terminal_child_cascades() {
            Ok(v) => v,
            Err(_) => return 0,
        };
        let mut drained = 0;
        for row in pending {
            if self
                .drain_one_terminal_child_cascade(ports.clone(), &row)
                .await
            {
                drained += 1;
            }
        }
        drained
    }

    pub async fn cancel_op_with_reply_budget(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        params: Value,
        reply_budget_ms: u64,
    ) -> Result<Value, ManagerOpError> {
        self.cancel_op_inner(ports, params, reply_budget_ms, false)
            .await
    }

    pub(crate) async fn operator_cancel_op(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        id: &str,
    ) -> Result<Value, ManagerOpError> {
        self.cancel_op_inner(
            ports,
            json!({"backgroundTaskId":id,"reason":"The user cancelled this worker."}),
            CANCEL_REPLY_BUDGET_MS,
            true,
        )
        .await
    }

    async fn cancel_op_inner(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        params: Value,
        reply_budget_ms: u64,
        operator: bool,
    ) -> Result<Value, ManagerOpError> {
        let task_id = req_str(&params, "backgroundTaskId")?;
        let cancel_deadline = reply_deadline(reply_budget_ms);
        let task = self
            .ctx
            .store
            .get_task(&task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
            .ok_or_else(|| ManagerOpError {
                code: "not_found",
                message: format!("Background task not found: {task_id}"),
            })?;

        let closed_older = self
            .ctx
            .store
            .is_closed_older_execution(&task_id)
            .map_err(ManagerOpError::store)?;
        if closed_older
            && is_terminal_state_token(task.task_state.as_deref().unwrap_or(&task.status_snapshot))
        {
            return self
                .reclaim_named_closed_execution(ports, &task, reply_budget_ms)
                .await;
        }

        if task.finalized_at.is_some() {
            if !ports
                .clone()
                .stop_cancelled_scope(&task_id, reply_budget_ms)
                .await?
            {
                return Ok(pending_reply(&task_id));
            }
            return Ok(already_finalized_reply(
                &task,
                format!("Task already finalized: {task_id}"),
            ));
        }

        let state = task
            .task_state
            .clone()
            .unwrap_or_else(|| task.status_snapshot.clone());

        if self
            .ctx
            .store
            .clear_slot_prompt(&task_id, None, now_ms())
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        {
            self.queued
                .lock()
                .expect("queued poisoned")
                .remove(&task_id);
            // Clearing the request changes the row version, so a concurrent prompt
            // cannot restart the worker using its older snapshot. Re-read before cancelling.
            return Box::pin(self.cancel_op_inner(
                ports.clone(),
                params,
                reply_budget_ms,
                operator,
            ))
            .await;
        }

        // TERMINAL already. Only a `cancelled` task is still cancel's to finish: a cancel
        // whose tip capture failed returns before finalization, and a repeat must re-drive
        // that capture and the cleanup. Every other terminal state (`completed`, `error`,
        // `interrupt`) is a delivery or failure that settle, reject or discard decides;
        // cancel reports it untouched and keeps its worktree and branch.
        use prefrontal_core::manager::task_state::CanonicalTaskState;
        if matches!(
            crate::task_lifecycle::state_token::stored_state(&state),
            Some(
                CanonicalTaskState::Completed
                    | CanonicalTaskState::Error
                    | CanonicalTaskState::Interrupt
            )
        ) {
            return Ok(json!({
                "ok": true,
                "backgroundTaskId": task_id,
                "worktreeRemovalScheduled": false,
                "transition": "noop_already_terminal",
                "state": state,
            }));
        }
        if is_terminal_state_token(&state) {
            if !ports
                .clone()
                .stop_cancelled_scope(&task_id, reply_budget_ms)
                .await?
            {
                return Ok(pending_reply(&task_id));
            }
            let mut reply = self.discard_inner(
                ports.as_ref(),
                &task,
                &params,
                "cancelled",
                FinalizeDisposition::Cancel,
            )?;
            if reply.get("ok").and_then(Value::as_bool) == Some(true) {
                reply["transition"] = json!("noop_already_terminal");
                reply["state"] = json!(state);
                if task.started_at.is_none() {
                    reply["neverStarted"] = json!(true);
                }
            }
            return Ok(reply);
        }

        let reason =
            opt_str(&params, "reason").unwrap_or_else(|| "cancelled by its owner".to_string());

        #[cfg(any(test, feature = "test-support"))]
        ports.run_cancel_after_live_read_hook(&task_id);

        // DEQUEUE a pending task waiting on a slot (so the promote pass cannot later start it).
        self.queued
            .lock()
            .expect("queued poisoned")
            .remove(&task_id);

        // Pick the terminal event by state: detached states accept ONLY SessionDeleted→Cancelled;
        // active states take CancelTask→Cancelled. finalize_terminal aborts the runner (when bound)
        // atomically with the terminal CAS. suppress_parent_notify: either the caller is the parent
        // and learns the outcome synchronously, or this operation was enqueued because the parent
        // terminalized and cannot consume another wake. Internal watchdog/breaker/delete terminals
        // use their own call sites and still wake a live parent that does not know the outcome.
        let event = if state.starts_with("detached") {
            TaskTransitionEvent::SessionDeleted
        } else {
            TaskTransitionEvent::CancelTask
        };
        let mut tail_deferred = false;
        let mut abort_intent_ids = Vec::new();
        if let Some(tail) = self
            .finalize_terminal_durable_with_actor(
                ports.as_ref(),
                &task,
                event,
                "cancelled",
                Some(reason),
                false,
                !operator,
                false,
                None,
                true,
                operator,
            )
            .await?
        {
            if tail.session_id.is_some() {
                abort_intent_ids.push(tail.abort_id.clone());
            }
            if let Some((orphan_abort_id, _)) = tail.orphan_abort.as_ref() {
                abort_intent_ids.push(orphan_abort_id.clone());
            }
            let rt = Arc::clone(self);
            let rt_ports = ports.clone();
            let watch_task = task_id.clone();
            let mut handle = tokio::spawn(async move {
                rt.run_terminal_tail(rt_ports.as_ref(), tail).await;
            });
            match tokio::time::timeout(remaining_reply_budget(cancel_deadline), &mut handle).await {
                Ok(Ok(())) => {}
                Ok(Err(join)) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] cancel terminal tail for {watch_task} panicked: {join}"
                ),
                Err(_) => {
                    tail_deferred = true;
                    tokio::spawn(async move {
                        if let Err(join) = handle.await {
                            eprintln!(
                                "[{PREFRONTAL_MODULE_ID}] detached cancel terminal tail for {watch_task} panicked: {join}"
                            );
                        }
                    });
                }
            }
        }

        // CONFIRM terminal before latching finalized + discarding the worktree: a transient
        // finalize_terminal failure (fail-closed Ok(false)) must NOT latch a still-active task as
        // finalized (it would become unpromptable while its worker runs). Re-read the durable state.
        let now_state = self
            .ctx
            .store
            .get_task(&task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        let terminal_state_now = now_state
            .as_ref()
            .map(|t| {
                t.task_state
                    .clone()
                    .unwrap_or_else(|| t.status_snapshot.clone())
            })
            .filter(|state| is_terminal_state_token(state));
        let Some(terminal_state_now) = terminal_state_now else {
            return Ok(json!({
                "ok": false, "code": "cancel_incomplete",
                "error": format!("Could not terminalize task {task_id} this pass (transient); retry."),
            }));
        };

        if closed_older {
            return self
                .reclaim_named_closed_execution(
                    ports,
                    now_state.as_ref().unwrap_or(&task),
                    reply_budget_ms,
                )
                .await;
        }

        // The task reached a different terminal state on its own between the read above
        // and the cancel compare-and-set (a completion won the race). This call did not
        // cancel it, so it captures nothing, finalizes nothing and keeps the worktree and
        // branch: that delivery is settle's, reject's or discard's to decide.
        if terminal_state_now != "cancelled" {
            return Ok(json!({
                "ok": true,
                "backgroundTaskId": task_id,
                "worktreeRemovalScheduled": false,
                "transition": "noop_already_terminal",
                "state": terminal_state_now,
            }));
        }

        if !ports
            .clone()
            .stop_cancelled_scope(&task_id, reply_budget_ms)
            .await?
        {
            return Ok(pending_reply(&task_id));
        }

        // background_finalize(cancel) means stop AND discard. Latch finalized now, but remove the
        // worktree only when this task never had a runner or every runner-abort is durably settled.
        // A deferred abort's settlement continuation schedules cleanup later. Terminal-guarded latch:
        // a follow-up racing this cancel keeps its live worktree. A task that never started has
        // no delivery to observe and no branch of its own work: it skips the tip capture, and
        // its worktree directory is removed with the branch kept.
        let never_started = now_state
            .as_ref()
            .map_or(task.started_at.is_none(), |current| {
                current.started_at.is_none()
            });
        let worktree_for_removal = parse_worktree(&task);
        if let Some(wt) = worktree_for_removal.as_ref().filter(|_| !never_started) {
            self.capture_cancelled_delivery_branch_tip(ports.as_ref(), &task, wt)?;
            if let Err(refusal) = crate::worktree::require_worktree_branch_ready(
                wt,
                "cancel and discard the task worktree",
            ) {
                return Ok(json!({ "ok": false, "code": refusal.code, "error": refusal.message }));
            }
        }
        let now = now_ms();
        let mut worktree_removal_scheduled = false;
        if matches!(
            self.ctx
                .store
                .mark_finalized_if_terminal(&task_id, FinalizeDisposition::Cancel, now)
                .map_err(|e| ManagerOpError::store(e.to_string()))?
                .outcome,
            prefrontal_core::manager::store::FinalizeLatchOutcome::Latched
        ) {
            if never_started {
                // With a runner abort still settling, the directory is left to the
                // inactivity reclaim, which also keeps the branch.
                if let Some(wt) = worktree_for_removal.filter(|_| abort_intent_ids.is_empty()) {
                    let version = now_state
                        .as_ref()
                        .map_or(task.worktree_version, |current| current.worktree_version);
                    ports.schedule_worktree_removal(&task_id, wt, version, false, "discarded");
                    worktree_removal_scheduled = true;
                }
            } else if worktree_for_removal.is_some() {
                let known_abort_ids =
                    (!abort_intent_ids.is_empty()).then_some(abort_intent_ids.as_slice());
                worktree_removal_scheduled =
                    ports.schedule_finalized_cancel_worktree_cleanup(&task_id, known_abort_ids);
            }
        }
        let evaluation = Self::finalize_eval_input(&task, &params, "cancelled", now);
        let closed_item = operator
            && matches!(
                self.ctx
                    .store
                    .close_terminal_work_item(&evaluation, task.started_at)
                    .map_err(ManagerOpError::store)?,
                prefrontal_core_store::TerminalWorkItemCloseOutcome::Closed
            );
        if closed_item {
            crate::scope_owner::scope_set_changed();
        } else {
            self.record_task_evaluation(&evaluation);
        }

        // Same vocabulary as the no-op arms (`transition` + `state`), so a caller
        // branching on `transition` sees it on every successful cancel.
        let mut reply = json!({
            "ok": true,
            "backgroundTaskId": task_id,
            "worktreeRemovalScheduled": worktree_removal_scheduled,
            "transition": "cancelled",
            "state": terminal_state_now,
        });
        if never_started {
            reply["neverStarted"] = json!(true);
        }
        // A deferred delivery keeps its established `state: "delivering"`.
        if tail_deferred {
            reply["state"] = json!("delivering");
            reply["note"] =
                json!("cancel delivery continuing in background (reply budget reached)");
        }
        Ok(reply)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn dispatch_scripted_effect(
        &self,
        input: EffectDispatchInput,
        outcome: DispatchOutcome,
    ) -> Result<DispatchOutcome, ManagerOpError> {
        self.scripted_dispatch_effect_order
            .lock()
            .expect("scripted dispatch order poisoned")
            .push(input.effect_id.clone());
        struct ScriptedExecutor {
            outcome: DispatchOutcome,
        }

        impl EffectExecutor for ScriptedExecutor {
            async fn execute_effect(
                &self,
                _effect_id: &str,
                _effect_type: &str,
                _payload: Value,
                _transport: Option<&str>,
            ) -> Result<(DispatchOutcome, Option<i64>), crate::effect_dispatch::DispatchError>
            {
                Ok((self.outcome.clone(), Some(1)))
            }
        }

        let mirror = Mutex::new(EpochMirror::new());
        dispatch_one(
            self.ctx.store.as_ref(),
            &ScriptedExecutor { outcome },
            &mirror,
            &input,
            now_ms(),
        )
        .await
        .map(|result| result.outcome)
        .map_err(|error| ManagerOpError::executor(error.to_string()))
    }
}

pub fn pending_reply(task_id: &str) -> Value {
    json!({"ok": true, "backgroundTaskId": task_id, "transition": "cancelled", "state": "cancelled",
        "commandStop": "pending",
        "message": "The worker is cancelled, but its commands are not confirmed stopped yet. Core keeps trying to stop them; don't cancel again."})
}
