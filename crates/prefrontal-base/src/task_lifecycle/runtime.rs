//! Runtime declarations physically owned by the task-lifecycle behavior family.
//!
//! The method macro expands in `manager_runtime.rs` so the remaining lifecycle
//! methods can access private runtime state.

#[macro_export]
macro_rules! task_lifecycle_methods {
    () => {

    fn task_lifecycle_show_reader(&self) -> Result<Self, ManagerOpError> {
        // WAL readers need not take the writer connection's mutex. A slow show
        // query must not hold the connection heartbeat lease renewals write on.
        let mut reader = self.clone();
        reader.store = self.work.show_reads.read_only_store(|| {
            let descriptor = prefrontal_core_store::dev_descriptor("work-show", self.core_ctx.sqlite_path.to_string_lossy());
            prefrontal_core_store::AlfonsoCoreStore::open_read_only(&descriptor)
        }).map_err(ManagerOpError::store)?;
        let store = Arc::clone(&reader.store);
        reader.update_core_context(|ctx| ctx.store = store);
        Ok(reader)
    }

pub async fn ingest_canonical_event(
        self: &Arc<Self>,
        event: CanonicalEvent,
        source: HarnessIngressSource,
    ) -> Result<Value, ManagerOpError> {
        let session_id = event.session_id().to_string();
        let now = now_ms();
        self.resolve_harness_session(&session_id);
        if matches!(&event,
            CanonicalEvent::TurnEnded { stop_reason: prefrontal_core::manager::canonical::StopReason::Aborted, .. }
        ) || matches!(&event,
            CanonicalEvent::SessionError { name, .. } if name == "MessageAbortedError"
        ) || matches!(&event,
            CanonicalEvent::SessionStatus { status: CanonicalStatus::Terminal { kind: prefrontal_core::manager::session_status::TerminalKind::Interrupted }, .. }
        ) {
            self.core_ctx.head_tools.turn_stopped(&session_id);
            if let Ok(scope) = crate::flow_relay::FlowScopeDirectory::resolve_head_scope(self.store.as_ref(), &session_id)
            {
                if self.store.end_head_run_scopes(&scope.scope_ref)
                    .map_err(|e| ManagerOpError::executor(e.to_string()))? > 0
                {
                    crate::scope_owner::scope_set_changed();
                }
            }
            self.core_ctx.head_tools.stop_codemode_runs(&session_id)
                .map_err(|e| ManagerOpError::executor(e.message))?;
        }
        crate::inbox::family_f::observe_activity(self.store.as_ref(), self.core_ctx.session_activity.as_ref(), &event, now);
        let movement = match &event {
            // Broca also emits activity for run starts and admission errors. Its
            // run-scoped status and content heartbeat track actual movement.
            CanonicalEvent::SessionActivity { .. } if source == HarnessIngressSource::LlmRunner => None,
            CanonicalEvent::SessionActivity { .. } | CanonicalEvent::SessionCompacted { .. } => Some("runner_progress"),
            CanonicalEvent::ToolCall { .. } => Some("tool_call"),
            _ => None,
        };
        if let Some(kind) = movement {
            if let Err(error) = self.store.record_owned_execution_movement("session", &session_id, now, kind) {
                tracing::error!(%error, session_id, "could not record execution movement");
            }
        }
        self.fold_transcript_activity_state(&event, now);
        // Flush content before a terminal projection frame so consumers always see the final
        // display chunk before the exactly-once display_end marker.
        if matches!(
            &event,
            CanonicalEvent::SessionStatus {
                status: CanonicalStatus::Idle | CanonicalStatus::Terminal { .. },
                ..
            }
        ) {
            self.flush_display_session(&session_id);
        }
        self.work_context().ports.observe_harness_canonical(&event);
        if matches!(
            &event,
            CanonicalEvent::SessionStatus {
                status: CanonicalStatus::Idle | CanonicalStatus::Terminal { .. },
                ..
            }
        ) {
            self.end_display_session(&session_id);
        }

        if let CanonicalEvent::SessionError { name, message, .. } = &event {
            if name == crate::llm_runner_consumer::refusal_rule::SPENDING_PLACEMENT_CHANGED {
                // This control frame does not identify a run. Let the run-finished
                // status reader settle the right request rather than failing the active one.
                return Ok(json!({"ok": true}));
            }
            self.work.spawn_rate_limit_capture(self.work_context().ports, session_id.clone(), name.clone(), message.clone());
        }
        if self.work.worker_session_is_paused(&session_id) {
            return Ok(json!({"ok":true,"paused":true}));
        }
        if matches!(event, CanonicalEvent::SessionDeleted { .. }) {
            self.core_ctx.session_activity_states
                .lock()
                .expect("session activity states poisoned")
                .remove(&session_id);
            self.drop_session_projection(&session_id);
        }

        // A DELETED session is a terminal lifecycle signal, not a candidacy fold: cancel the
        // task bound to it (and any task parented under it) so the deletion is not later
        // mistaken for a crash. OFFLOAD the cascade to a spawned task so the event-forward sink
        // returns immediately (the cascade does multiple store writes + host aborts; awaiting it
        // inline back-pressures the sink under a delete storm). Each terminalize is CAS-idempotent,
        // so running it async + concurrently with later events is safe.
        if matches!(event, CanonicalEvent::SessionDeleted { .. }) {
            let rt = Arc::clone(self);
            let sid = session_id.clone();
            // DURABLE before async offload: write a cascade tombstone SYNCHRONOUSLY (before the
            // spawn returns) so a crash mid-cascade does not lose the deletion. A `detached` child
            // of a deleted parent would otherwise strand forever: rehydrate leaves detached tasks
            // dormant and the deleted parent can never resume it (the other children converge via
            // the SessionGone poll path + 404-wake-settle + renudge dead-parent cap, but the
            // detached one has no driver). The boot redrive (drain_session_deleted_tombstones)
            // re-runs the idempotent cascade and clears the row.
            // A failed tombstone write must not start an untracked cascade.
            if let Err(e) = self
                .store
                .record_session_deleted_tombstone(&session_id, now)
            {
                return Err(ManagerOpError::store(format!(
                    "record session.deleted tombstone for {session_id} failed: {e}"
                )));
            }
            // BOUND the cascade fan-out under a delete storm: acquire a cascade permit INSIDE the
            // spawned task (so this sink still returns immediately), capping concurrent cascades on the
            // single store Mutex. Clear the tombstone ONLY on a DURABLE-SUCCESS cascade (every child
            // provably settled): a partial cascade keeps the tombstone for the boot redrive, so a
            // detached child is never stranded.
            tokio::spawn(async move {
                let _permit = Arc::clone(&rt.work.cascade_semaphore).acquire_owned().await;
                if rt.work.handle_session_deleted(rt.work_context().ports, &sid).await {
                    let _ = rt.store.clear_session_deleted_tombstone(&sid);
                }
            });
        }

        {
            let mut map = crate::session_lock!(self.work.candidacy, Candidacy);
            if let Some(c) = map.get_mut(&session_id) {
                apply_event_to_candidacy(c, &event, now);
            }
            // An event for an untracked session is ignored (no resurrection); the slow
            // sweep + launch own the tracked set.
        }

        let seq = {
            let mut obs = self.core_ctx.observable.lock().expect("observable poisoned");
            obs.last_event_seq += 1;
            obs.last_event_type = Some(event_type_tag(&event).to_string());
            obs.last_event_seq
        };
        Ok(json!({ "ok": true, "seq": seq }))
    }

    /// The reply budget for one launch; tests that are not about launch latency raise it.
    fn launch_reply_budget_ms(&self) -> u64 {
        #[cfg(any(test, feature = "test-support"))]
        {
            let override_ms = self
                .launch_reply_budget_ms
                .load(std::sync::atomic::Ordering::Relaxed);
            if override_ms > 0 {
                return override_ms;
            }
        }
        LAUNCH_REPLY_BUDGET_MS
    }

/// Snapshot the current liveness emitter.
    pub fn session_liveness_emitter(&self) -> Arc<SessionLivenessEmitter> {
        Arc::clone(
            &self
                .session_liveness_emitter
                .lock()
                .expect("liveness emitter poisoned"),
        )
    }

    pub fn drop_candidacy(&self, session_id: &str) {
        self.work.working_set.remove_by_session(session_id);
        self.broca_run_status.lock().expect("Broca status cache poisoned").remove(session_id);
        crate::session_lock!(self.work.candidacy, Candidacy)
            .remove(session_id);
        self.core_ctx.session_activity.forget(session_id);
        self.core_ctx.session_activity_states.lock().expect("session activity states poisoned").remove(session_id);
        self.inbox.forget_broca_worker_activity(session_id);
        self.drop_session_projection(session_id);
        self.core_ctx.subscription_hub.stop_subscription(session_id);
    }

    fn drop_session_projection(&self, session_id: &str) {
        self.core_ctx.display_batcher.discard_session(session_id);
        let removed = self
            .harness_sessions
            .lock()
            .expect("harness sessions poisoned")
            .remove(session_id)
            .is_some();
        if removed {
            self.work_context().ports.notify_display_projection_change(session_id);
        }
    }

    pub fn rehydrate_boot_tasks(&self, tasks: Vec<ManagerTaskRecord>, now: i64) -> Result<(usize, usize), ManagerOpError> {
        self.work.working_set.hydrate(&tasks);
        if let Some(latest) = tasks.iter().filter_map(|task| task.queued_at).max() {
            let mut clock = self.work.queue_clock.lock().expect("queue clock poisoned");
            *clock = (*clock).max(latest);
        }
        let _ = self.work.seed_liveness_probe_population_from(self.work_context().ports, &tasks, now);
        let mut reattached = 0;
        let mut requeued = 0;
        let mut detached = 0;
        for task in tasks {
            let task_id = task.background_task_id.clone();
            if self.work.worker_is_paused(&task_id) {
                if !self.work.owner_pause_stop_confirmed(&task) {
                    self.work.acquire_slot_for_recovery(&task_id);
                    continue;
                }
                self.work.release_slot(&task_id);
                if let Some(queued) = self.work.queued_owner_resume(&task) {
                    self.work.queued.lock().expect("queued poisoned").insert(task_id, queued);
                    requeued += 1;
                }
                continue;
            }
            let model = resolve_model_key(&task);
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
                    if self.work.acquire_slot_for_recovery(&task_id) {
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
                && self.work.has_recoverable_create_intent(&task_id)?
            {
                if self.work.acquire_slot_for_recovery(&task_id) {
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
                if self.work.acquire_slot_for_recovery(&task_id) {
                    reattached += 1;
                }
                continue;
            }

            // A row already in the canonical running shape needs no store mutation. In particular,
            // keep `time_updated` at the last durable activity/error write: refreshing it at every
            // module boot would repeatedly postpone the stale-failure consumer.
            if state == "running" {
                if session_id.is_some() {
                    if self.work.restore_queued_auth_resend(&task) {
                        requeued += 1;
                        continue;
                    }
                    let acquired = self.work.acquire_slot_for_recovery(&task_id);
                    // `seed_liveness_probe_population_from` already created the candidacy overlay
                    // directly from this row before state-specific recovery began.
                    if acquired {
                        reattached += 1;
                    }
                } else {
                    if !self.work.force_task_state(&task, "pending", "pending")? {
                        continue;
                    }
                    self.work.queued.lock().expect("queued poisoned").insert(
                        task_id,
                         QueuedTask::from_record(&task, i64::MAX),
                    );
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
                    if !self.work.force_task_state(&task, "running", "running")? {
                        continue;
                    }
                    // Rehydrating the same task again should not leak another slot guard.; the bool says whether a slot was ACTUALLY
                    // acquired (false = a guard already existed, e.g. a rehydrate re-run) so the
                    // `reattached` metric counts real reattachments, not re-scans (the completing
                    // branch does the same).
                    let acquired = self.work.acquire_slot_for_recovery(&task_id);
                    // started_at recovery: a row whose started_at was never stamped (a crash
                    // before the running transition) must NOT default to now_ms(): that scopes
                    // the gate's transcript read to post-boot and hides pre-restart output
                    // (false no-output / never-complete). Fall back to the row's creation time.
                    let started = task.started_at.unwrap_or(task.time_created);
                    self.work.insert_candidacy(
                        self.work_context().ports,
                        session_id,
                        SessionCandidacy::new(started, provider, task_session_directory(&task)),
                    );
                    if acquired {
                        reattached += 1;
                    }
                }
                (_, None) => {
                    if !self.work.force_task_state(&task, "pending", "pending")? {
                        continue;
                    }
                    self.work.queued.lock().expect("queued poisoned").insert(
                        task_id,
                         QueuedTask::from_record(&task, i64::MAX),
                    );
                    requeued += 1;
                }
            }
        }
        for task in self.store.list_slot_prompt_tasks().map_err(|error| ManagerOpError::store(error.to_string()))? {
            if slot_prompt(&task).is_some() {
                self.work.queued.lock().expect("queued poisoned").insert(
                    task.background_task_id.clone(), QueuedTask::from_record(&task, now),
                );
                requeued += 1;
            } else {
                self.store.clear_slot_prompt(&task.background_task_id, None, now).map_err(|error| ManagerOpError::store(error.to_string()))?;
            }
        }
        if detached > 0 {
            eprintln!("[{PREFRONTAL_MODULE_ID}] rehydrate: {detached} detached task(s) left dormant (await explicit resume)");
        }
        Ok((reattached, requeued))
    }
    };
}

pub use crate::task_lifecycle_methods;
