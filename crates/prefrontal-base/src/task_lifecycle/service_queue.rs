use crate::clock::now_ms;
use crate::op_error::ManagerOpError;
use crate::task_lifecycle::held_launch::queued_campaign_paused;
use crate::task_lifecycle::work_delivery_items::slot_prompt;
use crate::task_lifecycle::work_delivery_items::PromptGuard;
use crate::task_lifecycle::work_delivery_items::QueuedTask;
use crate::task_lifecycle::work_delivery_items::StartGuard;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::model_key_from_json;
use crate::task_lifecycle::work_prompt_items::persisted_state_token;
use crate::task_lifecycle::work_prompt_items::TransitionResult;
use crate::task_lifecycle::work_service::WorkService;
use crate::work_run_state::runs_on_llm_runner;
use crate::work_run_state::worker_substrate;
use crate::worktree::task_checkout::parse_worktree;
use crate::worktree_runtime::service_items::WorktreeMaterializeError;
use prefrontal_core::effects::EffectStore;
use prefrontal_core::effects::ReconcileBackoff;
use prefrontal_core::manager::store::ManagerStoreResult;
use prefrontal_core::manager::store::TaskCasOutcome;
use prefrontal_core::manager::store::TaskStateUpdate;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::transition_token;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::manager::WorkerSubstrate;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;

/// What the promote pass learned about a queued refused send from its last full read of
/// the task: the row's read revision, taken before that read, and the first time a send
/// falls due or a refusal notice is due. While the revision is unchanged so is the row,
/// so until that time the pass would leave the send queued again. The memo lives only in
/// memory; a restart starts it empty, and the first pass reads every queued prompt.
pub(crate) struct RefusedSendWait {
    revision: Vec<u8>,
    not_before: i64,
}

impl WorkService {
    /// Start a slot-holding pending task. Both launch and queue promotion install
    /// the slot guard and start guard before spawning the runner start.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_task(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        task_id: &str,
        provider_id: &str,
        directory: &str,
        model_key: String,
        queued_at: i64,
        mut start_guard: StartGuard,
    ) -> Result<Value, ManagerOpError> {
        let fallback_queued = start_guard
            .queued
            .clone()
            .unwrap_or_else(|| QueuedTask::new(model_key.clone(), queued_at));
        let worktree_include_reply = start_guard.worktree_include_reply.take();
        let _start_guard = start_guard;
        // Run the start body; on ANY error the task did NOT start, so RELEASE the slot here
        // (so a promote-failure requeue can re-acquire cleanly).
        let result = crate::heap_future::heap_future(|| {
            self.start_task_body(
                ports.clone(),
                task_id,
                provider_id,
                directory,
                queued_at,
                worktree_include_reply,
            )
        })
        .await;
        if let Err(error) = &result {
            tracing::warn!(task_id, provider_id, code = error.code, message = %error.message, "worker launch start failed; releasing its slot and requeueing if pending");
            self.release_slot(task_id);
            // REQUEUE-on-error, owned HERE (not just in the promote path): on an error the
            // start_body rolled the row back to `pending`,
            // so the durable row is a legal pending task with no in-memory queue entry. Both
            // callers (launch, which returns this directly: AND promote) would otherwise
            // strand it until a module restart. Re-queue it so the promote pass retries it.
            match self.ctx.store.get_task(task_id) {
                Ok(Some(task)) if task.task_state.as_deref() == Some("pending") => {
                    self.queued.lock().expect("queued poisoned").insert(
                        task_id.to_string(),
                        QueuedTask::from_record(&task, queued_at),
                    );
                }
                Ok(Some(_)) => {} // a non-pending (terminal / running) row → do NOT queue.
                // READ ERROR (or row vanished): the row may be a durable pending with no queue
                // entry → strand-until-restart. CONSERVATIVELY requeue under the known model_key
                // (the slot we just released was acquired under it). promote_queued re-reads and
                // SAFELY DROPS a non-pending row, so an over-eager requeue here cannot start a
                // terminal/running task: it only prevents a real pending row from stranding.
                _ => {
                    self.queued
                        .lock()
                        .expect("queued poisoned")
                        .insert(task_id.to_string(), fallback_queued);
                }
            }
        }
        result
    }

    /// The start body (slot already recorded). Separated so `start_task` can release the
    /// slot on any error path exactly once.
    pub async fn start_task_body(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        task_id: &str,
        provider_id: &str,
        directory: &str,
        queued_at: i64,
        worktree_include_reply: Option<super::worktree_include_notice::ReplySender>,
    ) -> Result<Value, ManagerOpError> {
        ManagerOpError::require_current_computer(&self.ctx.store)?;
        // A failed database read during requeue can leave the in-memory queue
        // without project metadata. Read the durable launch again before creating
        // a worktree or session so incomplete queue metadata cannot bypass its cap.
        let task = self
            .ctx
            .store
            .get_task(task_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::invalid("start: task is absent"))?;
        let campaign = ports.task_campaign(task_id)?;
        let _campaign_launch_guard = if let Some(campaign) = campaign.as_deref() {
            let guard = ports.claim_named_worktree_op_slot(campaign,"campaign slice admission")
                .ok_or_else(|| ManagerOpError::invalid("The campaign is being paused or resumed right now, so this slice stays queued and starts once that finishes."))?;
            if ports.consult_is_paused(campaign) {
                return Err(ManagerOpError::invalid(
                    "The campaign is paused, so this slice stays queued until it resumes.",
                ));
            }
            Some(guard)
        } else {
            None
        };
        if worker_substrate(&task) == Some(WorkerSubstrate::Pi) {
            return Err(ManagerOpError {
                code: "substrate_unsupported",
                message: "Pi worker hosts are retired; routing picks each worker's runner.".into(),
            });
        }
        let queued = QueuedTask::from_record(&task, queued_at);
        self.ensure_queued_project_settings(&queued).await?;
        if queued.project.is_some() && !self.reserve_project_for_revival(&task) {
            self.release_slot(task_id);
            self.queued
                .lock()
                .expect("queued poisoned")
                .insert(task_id.to_string(), queued);
            let mut reply = json!({"ok":true,"backgroundTaskId":task_id,"state":"queued"});
            if let Some(wait) = self.project_cap_wait(&task) {
                reply["projectCapWait"] = json!(wait);
            }
            return Ok(reply);
        }
        // State machine: Pending --SchedulerAcquiredSlot--> Starting. Require APPLIED: a Lost
        // CAS means another path already moved this row (a concurrent launch/recovery owns it),
        // so we must not start a runner session. Return Err so `start_task` releases the slot we took
        // (an Illegal edge already returns Err via transitioned_ok).
        if !self
            .transitioned_ok(
                ports.as_ref(),
                task_id,
                TaskTransitionEvent::SchedulerAcquiredSlot,
                |_u| {},
            )
            .await?
        {
            return Err(ManagerOpError::invalid(
                "start: pending→starting CAS lost (concurrent owner)",
            ));
        }

        // A mason launch records an inspectable pending worktree before the expensive git work.
        // Materialize it now, inside the bounded spawned start, before the runner uses the path.
        let materialized = match ports.materialize_pending_worktree(task_id).await {
            Ok(materialized) => materialized,
            Err(WorktreeMaterializeError::Retry(e)) => {
                let _ = self
                    .transition_task(
                        ports.as_ref(),
                        task_id,
                        TaskTransitionEvent::CreateNotSentRollback,
                        |_u| {},
                    )
                    .await;
                return Err(e);
            }
            Err(WorktreeMaterializeError::Refused(message)) => {
                let code = "internal_doc_input_refused";
                let _ = crate::heap_future::heap_future(|| {
                    self.fail_unbound_task(ports.as_ref(), task_id, code, &message)
                })
                .await;
                return Ok(json!({
                    "ok": false, "backgroundTaskId": task_id, "state": "error",
                    "reason": code, "code": code, "message": message
                }));
            }
            Err(WorktreeMaterializeError::Terminal(message)) => {
                let code = if message.starts_with("worktree_prepare_failed:") {
                    "worktree_prepare_failed"
                } else {
                    "worktree_create_failed"
                };
                let _ = crate::heap_future::heap_future(|| {
                    self.fail_unbound_task(ports.as_ref(), task_id, code, &message)
                })
                .await;
                return Ok(json!({
                    "ok": false, "backgroundTaskId": task_id, "state": "error",
                    "reason": code, "code": code, "message": message
                }));
            }
        };
        let late_report = match worktree_include_reply {
            Some(sender) => sender.send(materialized.worktree_include).err().flatten(),
            None => materialized.worktree_include,
        };
        if let Some(report) = late_report {
            self.post_worktree_include_copy_notice(ports.as_ref(), task_id, &report);
        }
        let with_carry = |mut reply: Value| {
            if let Some(paths) = &materialized.carried_paths {
                reply["retryCarriedPaths"] = json!(paths);
            }
            reply
        };

        let refreshed_task = self
            .ctx
            .store
            .get_task(task_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        if let Some(task) = &refreshed_task {
            self.revalidate_task_root(task).await?;
            if task.session_id.is_none() {
                self.require_task_launch_approval(task, Some(directory))
                    .await?;
            }
        }
        if refreshed_task
            .as_ref()
            .is_some_and(|task| runs_on_llm_runner(task))
        {
            return crate::heap_future::heap_future(|| {
                self.llm_runner_consumer_runtime_start_task_body(ports.as_ref(), task_id)
            })
            .await
            .map(with_carry);
        }

        // Older pending rows can still reach promotion. Retired plugin workers
        // have no create transport; roll back the start so the caller releases
        // its slot rather than leaving an unbound task stuck in starting.
        let _ = self
            .transition_task(
                ports.as_ref(),
                task_id,
                TaskTransitionEvent::CreateNotSentRollback,
                |_| {},
            )
            .await;
        Err(ManagerOpError {
            code: "plugin_host_removed",
            message: format!("Plugin host provider {provider_id} is no longer supported"),
        })
    }

    /// Terminalize an UNBOUND task (a `create_session` that never produced a session) by
    /// task-id: Starting--SessionMissing-->Error. Returns whether the terminal transition
    /// APPLIED (`Ok(true)`). The SLOT RELEASE is owned by `finalize_terminal` (it releases on the
    /// applied terminal CAS): callers MUST NOT release again: on `true` the slot is already
    /// released; on `false` another path owns the task + its slot. Idempotent: a task that bound
    /// a session after all, or already terminalized, is left alone. Without this, a
    /// failed/indeterminate create leaves the task stuck in `starting` and leaks one per-model
    /// slot per failure until the model saturates.
    pub async fn fail_unbound_task(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        reason: &str,
        message: &str,
    ) -> bool {
        // Pick the terminal event by the task's CURRENT state: SessionMissing → Error is correct for
        // a `pending`/`starting` create that produced no session, but it is ILLEGAL from the DETACHED
        // states (from_detached_pending/running accept only SessionDeleted → Cancelled). A create
        // give-up in reconcile_intent_unresolved runs regardless of task state (it is keyed on the
        // INTENT status), so a DETACHED-PENDING task whose create gave up would no-op SessionMissing
        // and strand forever (rehydrate leaves detached tasks dormant: no other recovery owner).
        // Route a detached task through SessionDeleted (legal → Cancelled). A read error falls back to
        // SessionMissing (the common non-detached case).
        let event = match self.ctx.store.get_task(task_id) {
            Ok(Some(t))
                if t.task_state
                    .as_deref()
                    .is_some_and(|s| s.starts_with("detached")) =>
            {
                TaskTransitionEvent::SessionDeleted
            }
            _ => TaskTransitionEvent::SessionMissing,
        };
        self.fail_unbound_task_with(ports, task_id, event, reason, message)
            .await
    }

    /// Terminalize an UNBOUND task (no bound session) with an EXPLICIT transition event. The event
    /// MUST be legal from EVERY state the task can be in at the call site: `SessionMissing` is legal
    /// from pending/starting but NOT from the detached states, so the deleted-parent CASCADE (which
    /// can hit an unbound `detached_pending` child) MUST pass `SessionDeleted` (legal from all four
    /// unbound source states → Cancelled). A hardcoded `SessionMissing` there was Illegal from
    /// detached_pending → the transition no-op'd and the child stranded forever.
    pub async fn fail_unbound_task_with(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        event: TaskTransitionEvent,
        reason: &str,
        message: &str,
    ) -> bool {
        let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
            return false;
        };
        if task.session_id.as_deref().is_some_and(|s| !s.is_empty()) {
            return false; // a session bound after all, not an unbound failure
        }
        // Route through the SHARED terminal core so an unbound async failure still wakes the parent
        // (a Failed notify intent): the parent is otherwise never told its child died.
        // finalize_terminal also handles the SETTLED-create orphan: if the create intent landed a
        // live session, it builds a session-scoped abort INSIDE the require_unbound terminal
        // transaction, so the abort is written + dispatched ONLY when the unbound CAS wins (a
        // concurrent bind that wins makes the CAS lose → no abort fires → we never kill a session
        // another path adopted).
        let applied = self
            .finalize_terminal(
                ports,
                &task,
                event,
                reason,
                Some(message.to_string()),
                false,
            )
            .await
            .unwrap_or(false);
        if applied
            && task
                .routing_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .is_some_and(|routing| routing.get("routing_scope").is_some())
        {
            // A selection scope must not become a phantom session when runner
            // creation fails. No runner session bound, so finalize the failed
            // launch's routing scope without recording a delivery disposition.
            if let Err(error) = self
                .ctx
                .store
                .finalize_unlaunched(task_id, reason, now_ms())
            {
                eprintln!("[{PREFRONTAL_MODULE_ID}] failed routing launch scope cleanup deferred for {task_id}: {error}");
            }
            crate::scope_owner::scope_set_changed();
        }
        applied
    }

    /// Route a state change through the state machine, returning a PRECISE outcome so a
    /// caller cleans up shared state ONLY when it actually won the transition:
    /// - `Applied` : our CAS won; WE own the transition + its side effects.
    /// - `Lost`    : another writer moved the row between our read and write; we own NOTHING.
    /// - `Illegal{observed}`: the (state, event) edge is illegal from the row's CURRENT state
    ///   (carries the observed state so the caller can tell "already terminal" from a real
    ///   wrong-state bug, and recognize the expected `Illegal{completing}` drain case).
    /// `Err` is reserved for a real store read/write failure or a corrupt row (one with no
    /// `task_state`): NEVER an illegal edge.
    pub async fn transition_task(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        event: TaskTransitionEvent,
        set_extra: impl FnOnce(&mut TaskStateUpdate),
    ) -> Result<TransitionResult, ManagerOpError> {
        let cur = self
            .ctx
            .store
            .get_task(task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?
            .ok_or_else(|| ManagerOpError::store(format!("transition: task {task_id} gone")))?;
        let current_token = persisted_state_token(&cur)?;
        let tokens = match transition_token(current_token, event) {
            Ok(t) => t,
            // An illegal edge is NOT an error: it is a first-class outcome the caller inspects
            // (already-terminal vs a real bug vs the expected completing-fence rejection).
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
            // PRESERVE an existing completed_at (the running→completing CLAIM stamp the recovery
            // deadline measures against); only stamp it if unset (a direct terminal that never
            // passed through completing). COALESCE in the store also guards, but not stamping a
            // fresh now here keeps the claim timestamp authoritative.
            upd.completed_at = Some(cur.completed_at.unwrap_or_else(now_ms));
            // NOTE: finalized_at is NOT stamped here. terminal != finalized: a terminal task can
            // still be continued via background_prompt; only the EXPLICIT close-out
            // (mark_finalized, via background_finalize accept/reject/cancel) latches finalized_at,
            // which is what makes a task unpromptable. completed_at is the terminal/retention stamp.
        }
        set_extra(&mut upd);
        let applied = self
            .ctx
            .store
            .update_task_state(task_id, &upd, cur.row_version, now_ms())
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        if matches!(applied, TaskCasOutcome::Applied { .. }) {
            self.record_worker_transition(&cur, &upd);
            if tokens.is_terminal {
                let _ = ports.withdraw_terminal_tool_permissions(task_id, None);
                self.working_set.remove(task_id);
                ports.schedule_terminal_worktree_cache_purge(task_id);
            } else {
                self.working_set.update_state(
                    task_id,
                    upd.task_state.as_deref(),
                    upd.recovery_state.as_deref(),
                );
            }
        }
        Ok(match applied {
            TaskCasOutcome::Applied { .. } => TransitionResult::Applied,
            TaskCasOutcome::Lost => TransitionResult::Lost,
        })
    }

    pub fn record_worker_transition(&self, task: &ManagerTaskRecord, update: &TaskStateUpdate) {
        use crate::activity_ledger::Activity;
        let title = task
            .description
            .as_deref()
            .unwrap_or(&task.background_task_id);
        let item_id = self
            .ctx
            .store
            .work_item_for_execution(&task.background_task_id)
            .ok()
            .flatten();
        let activity = match update.task_state.as_deref() {
            Some("running") if task.task_state.as_deref() == Some("starting") => {
                let model_route = model_key_from_json(task.model_json.as_deref());
                let activity = Activity::worker_launched_with_context(
                    title,
                    item_id.as_deref(),
                    &task.background_task_id,
                    (!model_route.is_empty()).then_some(model_route.as_str()),
                    task.parent_directory.as_deref(),
                );
                self.ctx.activity.record_for_session(
                    activity,
                    Arc::clone(&self.ctx.store),
                    task.parent_session_id.as_deref(),
                );
                if let Some(paths) = crate::work_allow_paths::recorded_list(task)
                    .and_then(|paths| paths.as_array().map(|paths| paths.len()))
                    .filter(|count| *count > 0)
                {
                    self.ctx.activity.record_for_session(
                        Activity::worker_allow_paths_granted(
                            &task.background_task_id,
                            item_id.as_deref(),
                            paths,
                        ),
                        Arc::clone(&self.ctx.store),
                        task.parent_session_id.as_deref(),
                    );
                }
                return;
            }
            Some("error") => Activity::worker_failed(
                &task.background_task_id,
                item_id.as_deref(),
                title,
                update.terminal_reason.as_deref().unwrap_or("error"),
            ),
            Some("completed") => {
                Activity::worker_finished(&task.background_task_id, item_id.as_deref(), title)
            }
            _ => return,
        };
        self.ctx.activity.record_for_session(
            activity,
            Arc::clone(&self.ctx.store),
            task.parent_session_id.as_deref(),
        );
    }

    /// Thin shim for callers that only need "did it apply", preserving the previous bool-return semantics:
    /// `Applied → Ok(true)`, `Lost → Ok(false)`, `Illegal → Err` (illegal was an Err before,
    /// and these sites treated it as a hard error). The terminal/completion paths use the full
    /// `transition_task` enum instead.
    pub async fn transitioned_ok(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        event: TaskTransitionEvent,
        set_extra: impl FnOnce(&mut TaskStateUpdate),
    ) -> Result<bool, ManagerOpError> {
        match self
            .transition_task(ports, task_id, event, set_extra)
            .await?
        {
            TransitionResult::Applied => Ok(true),
            TransitionResult::Lost => Ok(false),
            TransitionResult::Illegal { observed_state } => Err(ManagerOpError::invalid(format!(
                "illegal transition from {observed_state}"
            ))),
        }
    }

    /// Release the concurrency slot a task holds (exactly once, via map removal). Called on
    /// EVERY terminal path. Promotion of a queued task into the freed slot is NOT done here:
    /// it runs on the fast-tick `promote_queued` pass (decoupled so a slow promote never blocks
    /// the terminal path, and a missed promote self-heals next tick).
    pub fn release_slot(&self, task_id: &str) {
        let mut slots = self.slot_guards.lock().expect("slot_guards poisoned");
        self.release_slot_locked(task_id, &mut slots);
    }

    fn release_slot_locked(
        &self,
        task_id: &str,
        slots: &mut std::collections::HashMap<String, crate::project_worker_slots::ProjectSlot>,
    ) {
        self.first_send_plans.remove(task_id);
        self.transient_substrate_waits
            .lock()
            .unwrap()
            .remove(task_id);
        slots.remove(task_id);
        self.launch_started_at
            .lock()
            .expect("launch_started_at poisoned")
            .remove(task_id);
    }

    pub(super) fn clear_terminal_tracking(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        session_id: Option<&str>,
        slots: &mut std::collections::HashMap<String, crate::project_worker_slots::ProjectSlot>,
    ) {
        self.working_set.remove(task_id);
        if let Some(session_id) = session_id {
            ports.drop_candidacy(session_id);
        }
        ports.forget_broca_step(task_id);
        self.release_slot_locked(task_id, slots);
        self.queued.lock().expect("queued poisoned").remove(task_id);
    }

    /// Retire leftover in-memory worker tracking only for confirmed terminal or deleted rows.
    /// The batch read is just a shortlist: a follow-up may start after it returns.
    pub fn reconcile_terminal_slots(&self, ports: &dyn WorkPorts) -> usize {
        // Snapshot the guarded task ids (do not hold the slot_guards lock across store reads).
        // A start or prompt in flight owns its slot transition, so skip it in the shortlist.
        let mut guarded: Vec<String> = self
            .slot_guards
            .lock()
            .expect("slot_guards poisoned")
            .keys()
            .cloned()
            .collect();
        {
            let starts = self
                .starts_in_flight
                .lock()
                .expect("starts_in_flight poisoned");
            guarded.retain(|task_id| !starts.contains(task_id));
        }
        {
            let prompts = self
                .prompts_in_flight
                .lock()
                .expect("prompts_in_flight poisoned");
            guarded.retain(|task_id| !prompts.contains(task_id));
        }
        // Only release on a CONFIRMED-terminal row. A missing row (finalize+delete) also frees:
        // no live task owns the slot. A read failure skips the pass: never free on unknown
        // state. A "completing" row is NOT terminal (recovery owns it) → preserved. The read
        // takes only the two columns used here, not the task's payload or run document.
        let Ok(states) = self.ctx.store.task_slot_states(&guarded) else {
            return 0;
        };
        let mut freed = 0;
        guarded.retain(|id| {
            states
                .get(id)
                .is_none_or(|state| state.recovery_state == "terminal")
        });
        if guarded.is_empty() {
            return 0;
        }
        // The narrow recheck and removal must exclude reservations and their in-flight owners.
        let starts = self
            .starts_in_flight
            .lock()
            .expect("starts_in_flight poisoned");
        let prompts = self
            .prompts_in_flight
            .lock()
            .expect("prompts_in_flight poisoned");
        let mut slots = self.slot_guards.lock().expect("slot_guards poisoned");
        guarded
            .retain(|id| !starts.contains(id) && !prompts.contains(id) && slots.contains_key(id));
        let Ok(current) = self.ctx.store.task_slot_states(&guarded) else {
            return 0;
        };
        for id in guarded {
            let state = current.get(&id);
            if state.is_none_or(|row| row.recovery_state == "terminal") {
                self.clear_terminal_tracking(
                    ports,
                    &id,
                    state.and_then(|row| row.session_id.as_deref()),
                    &mut slots,
                );
                freed += 1;
            }
        }
        freed
    }

    /// One pass over the queue: start every task that is ready and has a place. It waits for no
    /// answer from a runner, Routing or the settings service. What a task still needs is asked
    /// for in the background, and a later pass uses the answer.
    pub async fn promote_queued_now(self: &Arc<Self>, ports: Arc<dyn WorkPorts>) -> usize {
        if self.ctx.store.automatic_work_wait_until(now_ms()).is_some()
            || ManagerOpError::require_current_computer(&self.ctx.store).is_err()
        {
            return 0;
        }
        self.spawn_worker_catalog_pass(&ports);
        if let Err(error) = self.resume_retry_launches(ports.clone()) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] retry preservation recovery: {}",
                error.message
            );
        }
        self.promote_queued_with_task_reader(ports, |task_id| self.ctx.store.get_task(task_id))
            .await
    }

    /// Dispatch ready routing holds and work queued for the project worker pool, and wait for
    /// the answers they need.
    pub async fn promote_queued(self: &Arc<Self>, ports: Arc<dyn WorkPorts>) -> usize {
        self.promote_queued_for(ports, None).await
    }

    /// Run a pass and wait for the answers that keep `task_id` from starting: its own, and those
    /// about earlier tasks that go first. It returns as soon as the task has left the queue.
    /// `None` waits for all answers. A task needs up to three passes: one that asks for its
    /// project's settings, one that asks Routing, and one that starts it. No task is asked
    /// about twice, so a new refusal is not followed by another question right away.
    pub(super) async fn promote_queued_for(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        task_id: Option<&str>,
    ) -> usize {
        let has_left = || {
            task_id.is_some_and(|id| {
                let queue = self.queued.lock().expect("queued poisoned");
                !queue.contains_key(id)
            })
        };
        let mut started = self.launch_asks.started();
        let waiting = self.ctx.store.automatic_work_wait_until(now_ms()).is_some();
        let mut promoted = if waiting {
            self.promote_queued_inner(
                ports.clone(),
                |id| self.ctx.store.get_task(id),
                &Default::default(),
                task_id,
            )
            .await
        } else {
            self.promote_queued_now(ports.clone()).await
        };
        let mut asked = std::collections::HashSet::new();
        for _ in 0..2 {
            let before = std::mem::replace(&mut started, self.launch_asks.started());
            if started == before && !self.question_holds_up(task_id, false) {
                break;
            }
            self.launch_asks.add_open(&mut asked);
            self.launch_asks
                .wait_until(|| !self.question_holds_up(task_id, true))
                .await;
            if has_left() {
                break;
            }
            promoted += self
                .promote_queued_inner(
                    ports.clone(),
                    |task_id| self.ctx.store.get_task(task_id),
                    &asked,
                    task_id,
                )
                .await;
        }
        promoted
    }

    pub async fn promote_queued_with_task_reader<F>(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        read_task: F,
    ) -> usize
    where
        F: Fn(&str) -> ManagerStoreResult<Option<ManagerTaskRecord>>,
    {
        self.promote_queued_inner(ports, read_task, &Default::default(), None)
            .await
    }

    /// Whether the queued refused send of `task_id` is still not due at `now`: its row's
    /// read revision is the one the pass saw before its last full read of the task, and
    /// no send's retry time or refusal notice has come since. Anything else, including a
    /// missing revision, forgets the memo so the pass reads the task again.
    fn refused_send_still_waits(
        &self,
        task_id: &str,
        revision: Option<&Vec<u8>>,
        now: i64,
    ) -> bool {
        let mut waits = self
            .refused_send_waits
            .lock()
            .expect("refused send waits poisoned");
        match waits.get(task_id) {
            Some(wait) if revision == Some(&wait.revision) && now < wait.not_before => true,
            _ => {
                waits.remove(task_id);
                false
            }
        }
    }

    /// Note when the refused sends the pass just read fall due: the earliest retry time,
    /// or the earliest refusal notice while the owner has not been told. A send held for
    /// the runner's model catalog has its own driver, so it never makes the prompt due.
    fn remember_refused_send_wait(
        &self,
        task_id: &str,
        revision: Option<&Vec<u8>>,
        prompt: &crate::llm_runner_consumer::refused_send::SlotPrompt,
    ) {
        let ordinary = || {
            prompt
                .refused_sends
                .iter()
                .filter(|send| send.catalog.is_none())
        };
        let notice_at = (!prompt.refusal_notified)
            .then(|| {
                ordinary()
                    .map(|send| {
                        send.first_refused_at
                            .saturating_add(crate::routing_wait::MAX_ROUTING_WAIT_MS)
                    })
                    .min()
            })
            .flatten();
        let not_before = ordinary()
            .map(|send| send.retry_at)
            .chain(notice_at)
            .min()
            .or((!prompt.refused_sends.is_empty()).then_some(i64::MAX));
        if let (Some(revision), Some(not_before)) = (revision, not_before) {
            self.refused_send_waits
                .lock()
                .expect("refused send waits poisoned")
                .insert(
                    task_id.to_owned(),
                    RefusedSendWait {
                        revision: revision.clone(),
                        not_before,
                    },
                );
        }
    }

    async fn promote_queued_inner<F>(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        read_task: F,
        already_asked: &std::collections::HashSet<String>,
        explicit_task: Option<&str>,
    ) -> usize
    where
        F: Fn(&str) -> ManagerStoreResult<Option<ManagerTaskRecord>>,
    {
        let _promotion = self.queue_promotion.lock().await;
        if ManagerOpError::require_current_computer(&self.ctx.store).is_err() {
            return 0;
        }
        let waiting = self.ctx.store.automatic_work_wait_until(now_ms()).is_some();
        if waiting && explicit_task.is_none() {
            return 0;
        }
        // queued_at is copied into the in-memory index when the task enters the queue, so a
        // saturated tick can reject every candidate without loading any full task rows. Sorting
        // by task id after the durable timestamp makes same-millisecond FIFO ties deterministic.
        let mut ordered: Vec<(String, QueuedTask)> = {
            let map = self.queued.lock().expect("queued poisoned");
            self.launch_asks.keep_queued(&map);
            map.iter()
                .filter(|(id, _)| !waiting || Some(id.as_str()) == explicit_task)
                .map(|(task_id, queued)| (task_id.clone(), queued.clone()))
                .collect()
        };
        ordered.sort_by(|(left_id, left), (right_id, right)| {
            left.queued_at
                .cmp(&right.queued_at)
                .then_with(|| left_id.cmp(right_id))
        });
        // A refused send waits in the slot-prompt queue until its retry time. The pass
        // keeps, from its last full read of each queued prompt, the row's read revision
        // and when a send falls due; while the revision is unchanged it leaves a send that
        // is not due queued without reading the task again. The revisions are read before
        // this pass's own task reads, so a write between the two only causes another read.
        let prompts: std::collections::HashSet<&str> = ordered
            .iter()
            .filter(|(_, queued)| queued.prompt)
            .map(|(task_id, _)| task_id.as_str())
            .collect();
        let revisions = self
            .ctx
            .store
            .task_row_revisions(&prompts.iter().copied().collect::<Vec<_>>())
            .unwrap_or_default();
        self.refused_send_waits
            .lock()
            .expect("refused send waits poisoned")
            .retain(|task_id, _| prompts.contains(&task_id.as_str()));

        let mut promoted = 0;
        let mut settings_ready = std::collections::BTreeMap::new();
        for (task_id, queued_task) in ordered {
            if queued_task.auth_resend {
                promoted += usize::from(self.promote_auth_resend(&ports, &task_id, &queued_task));
                continue;
            }
            // One look per project folder: a project whose settings are still on their way
            // waits for a later pass, and the others go on.
            if !*settings_ready
                .entry((
                    queued_task.project.clone(),
                    queued_task.project_root.clone(),
                ))
                .or_insert_with(|| self.queued_settings_ready(&queued_task))
            {
                continue;
            }
            if queued_task.resume {
                let Ok(Some(task)) = read_task(&task_id) else {
                    continue;
                };
                if self.queued_owner_resume(&task).is_none() {
                    self.queued
                        .lock()
                        .expect("queued poisoned")
                        .remove(&task_id);
                    continue;
                }
                if !self.owner_resume_due(&queued_task) {
                    continue;
                }
                // Claim prompt ownership before the slot: an explicit resume must
                // never share a task-keyed reservation with this detached dispatch.
                if !self
                    .prompts_in_flight
                    .lock()
                    .expect("prompts_in_flight poisoned")
                    .insert(task_id.clone())
                {
                    continue;
                }
                let prompt_guard = PromptGuard {
                    set: Arc::clone(&self.prompts_in_flight),
                    task_id: task_id.clone(),
                };
                let Ok(Some(pause)) = self.ctx.store.get_task_pause(&task_id) else {
                    continue;
                };
                if pause.resumed_at.is_some() || pause.resume_prompt.is_none() {
                    continue;
                }
                // A try without a clear answer has kept its place.
                let has_slot = self
                    .slot_guards
                    .lock()
                    .expect("slot_guards poisoned")
                    .contains_key(&task_id);
                let slot = if has_slot {
                    None
                } else if let Ok(slot) = self.try_task_slot(&task_id, &queued_task) {
                    slot
                } else {
                    continue;
                };
                let Some(guard) = self.claim_queued_start(&task_id, &queued_task, slot, || {})
                else {
                    continue;
                };
                let rt = Arc::clone(self);
                let rt_ports = ports.clone();
                tokio::spawn(async move {
                    let _guard = guard;
                    let _prompt_guard = prompt_guard;
                    if let Err(error) =
                        Box::pin(rt.dispatch_owner_resume(rt_ports.as_ref(), &task, pause)).await
                    {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] queued owner resume {task_id}: {}",
                            error.message
                        );
                        rt.release_slot(&task_id);
                    }
                    rt.requeue_owner_resume(&task, queued_task.resume_tries);
                });
                promoted += 1;
                continue;
            }
            if queued_task.prompt {
                let revision = revisions.get(&task_id);
                if self.refused_send_still_waits(&task_id, revision, now_ms()) {
                    continue;
                }
                if !queued_task.refused_send && !self.place_in_reach(&task_id, &queued_task) {
                    continue;
                }
                match read_task(&task_id).map(|row| row.as_ref().and_then(slot_prompt)) {
                    Ok(Some(prompt)) => {
                        if !prompt.refused_sends.is_empty() {
                            self.remember_refused_send_wait(&task_id, revision, &prompt);
                            if self.worker_is_paused(&task_id) {
                                continue;
                            }
                            let now = now_ms();
                            let notice_due = !prompt.refusal_notified
                                && prompt.refused_sends.iter().any(|send| {
                                    send.catalog.is_none()
                                        && now.saturating_sub(send.first_refused_at)
                                            >= crate::routing_wait::MAX_ROUTING_WAIT_MS
                                });
                            if !notice_due
                                && prompt
                                    .refused_sends
                                    .iter()
                                    .all(|send| send.catalog.is_some() || send.retry_at > now)
                            {
                                continue;
                            }
                            if !self
                                .prompts_in_flight
                                .lock()
                                .expect("prompts_in_flight poisoned")
                                .insert(task_id.clone())
                            {
                                continue;
                            }
                            self.queued
                                .lock()
                                .expect("queued poisoned")
                                .remove(&task_id);
                            let guard = PromptGuard {
                                set: Arc::clone(&self.prompts_in_flight),
                                task_id: task_id.clone(),
                            };
                            let rt = Arc::clone(self);
                            let rt_ports = ports.clone();
                            tokio::spawn(async move {
                                let _guard = guard;
                                for send in prompt.refused_sends {
                                    if send.catalog.is_some() {
                                        continue;
                                    }
                                    if let Ok(Some(intent)) =
                                        rt.ctx.store.get_intent(&send.effect_id)
                                    {
                                        rt_ports
                                            .reconcile_substrate_intent(
                                                &intent,
                                                now_ms(),
                                                &ReconcileBackoff::default(),
                                            )
                                            .await;
                                    }
                                }
                                rt.remember_refused_slot_prompt(&task_id);
                            });
                            promoted += 1;
                            continue;
                        }
                    }
                    Err(_) => continue,
                    _ => {
                        let mut queue = self.queued.lock().expect("queued poisoned");
                        if queue.get(&task_id) == Some(&queued_task) {
                            queue.remove(&task_id);
                        }
                        continue;
                    }
                }
            }
            let (slot, route) = if queued_task.account_retry_at.is_some() {
                let now = now_ms();
                if queued_task.account_retry_at.is_some_and(|at| now < at)
                    || !self.held_launch_needs_row(&task_id, &queued_task, now)
                {
                    continue;
                }
                let Ok(Some(task)) = read_task(&task_id) else {
                    continue;
                };
                let may_ask = !already_asked.contains(&task_id);
                match self
                    .admit_held_launch(&ports, &task, &queued_task, may_ask)
                    .await
                {
                    Some((slot, route)) => (slot, Some(route)),
                    None => continue,
                }
            } else {
                let Ok(slot) = self.try_task_slot(&task_id, &queued_task) else {
                    continue;
                };
                (slot, None)
            };
            let mut admitted = queued_task.clone();
            admitted.account_retry_at = None;
            admitted.routing_outage_deadline = None;
            if let Some((_, model, _)) = &route {
                admitted.model_key = model_key_from_json(Some(model));
            }
            if queued_campaign_paused(ports.as_ref(), &task_id, &queued_task) {
                continue;
            }
            let Some(mut promote_start_guard) = (if let Some((task, model, routing)) = &route {
                self.claim_rerouted_queued_start(task, &queued_task, slot, model, routing)
            } else {
                self.claim_queued_start(&task_id, &queued_task, slot, || {})
            }) else {
                continue;
            };
            promote_start_guard.queued = Some(admitted.clone());
            if queued_task.account_retry_at.is_some() {
                self.persist_launch_hold(&task_id, None, now_ms());
            }
            // Load the task's launch fields only after it wins a slot. Distinguish a transient READ
            // ERROR (re-queue: we already claimed it out, so dropping it would strand a durable
            // pending task until restart) from a confirmed Ok(None) (the row is gone → drop).
            // Each early `continue` drops promote_start_guard → removes from starts_in_flight.
            let task = match read_task(&task_id) {
                Ok(Some(t)) => t,
                Ok(None) => {
                    self.release_slot(&task_id);
                    continue; // gone → drop (guard drop clears starts_in_flight)
                }
                Err(_) => {
                    // Re-queue under the exact model and original FIFO timestamp this attempt
                    // claimed. A transient read must not move an old task behind fresh launches.
                    self.release_slot(&task_id);
                    self.queued
                        .lock()
                        .expect("queued poisoned")
                        .insert(task_id.clone(), admitted.clone());
                    continue; // transient read error → re-queue, retry next tick
                }
            };
            if queued_task.prompt {
                let rt = Arc::clone(self);
                let rt_ports = ports.clone();
                tokio::spawn(async move {
                    rt.dispatch_slot_prompt(rt_ports.clone(), task, promote_start_guard)
                        .await;
                });
                promoted += 1;
                continue;
            }
            // STATE GUARD: only a `pending` task is promotable. A non-pending row (starting /
            // running / terminal) is owned by another path: promoting it would make the
            // Pending→Starting transition illegal → Err → re-queue → a hot-loop every tick.
            // Drop it from the queue (do NOT re-queue) and release the slot.
            if task.task_state.as_deref() != Some("pending") {
                self.release_slot(&task_id);
                continue; // already removed from `queued` by the claim above → dropped
            }
            let model_key = admitted.model_key;
            let queued_at = queued_task.queued_at;
            let rt = Arc::clone(self);
            let rt_ports = ports.clone();
            tokio::spawn(async move {
                let provider_id = task.owner_provider_id.clone().unwrap_or_default();
                let directory = parse_worktree(&task)
                    .map(|wt| wt.path)
                    .unwrap_or_else(|| task.parent_directory.clone().unwrap_or_default());
                // start_task OWNS the requeue-on-error (it re-queues a still-pending row after
                // releasing the slot), covering both the launch and promote callers, so the
                // promote pass does not re-queue here (that would double-insert).
                let _ = rt
                    .start_task(
                        rt_ports.clone(),
                        &task_id,
                        &provider_id,
                        &directory,
                        model_key,
                        queued_at,
                        promote_start_guard,
                    )
                    .await;
            });
            promoted += 1;
        }
        self.launch_asks.pass_ended();
        promoted
    }
}
