//! Task event ingress and boot recovery.

use super::{event_type_tag, ManagerRuntime};
use crate::clock::now_ms;
use crate::manager_runtime::HarnessIngressSource;
use crate::op_error::ManagerOpError;
use crate::projects_consumer::SessionLivenessEmitter;
use prefrontal_core::manager::{
    candidacy::apply_event_to_candidacy, canonical::CanonicalEvent,
    session_status::CanonicalStatus, ManagerTaskRecord, ManagerTaskStore,
};
use serde_json::{json, Value};
use std::sync::Arc;

impl ManagerRuntime {
    pub fn bootstrap_running_candidacy(&self, session_id: &str) {
        self.work
            .bootstrap_running_candidacy(&self.store, self.work_context().ports, session_id);
    }

    pub fn rehydrate_boot_tasks(
        &self,
        tasks: Vec<ManagerTaskRecord>,
        now: i64,
    ) -> Result<(usize, usize), ManagerOpError> {
        self.work
            .rehydrate_boot_tasks(&self.store, self.work_context().ports, tasks, now)
    }

    pub(super) fn task_lifecycle_show_reader(&self) -> Result<Self, ManagerOpError> {
        // WAL readers need not take the writer connection's mutex. A slow show
        // query must not hold the connection heartbeat lease renewals write on.
        let mut reader = self.clone();
        reader.store = self
            .work
            .show_reads
            .read_only_store(|| {
                let descriptor = prefrontal_core_store::dev_descriptor(
                    "work-show",
                    self.core_ctx.sqlite_path.to_string_lossy(),
                );
                prefrontal_core_store::AlfonsoCoreStore::open_read_only(&descriptor)
            })
            .map_err(ManagerOpError::store)?;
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
        if matches!(
            &event,
            CanonicalEvent::TurnEnded {
                stop_reason: prefrontal_core::manager::canonical::StopReason::Aborted,
                ..
            }
        ) || matches!(&event,
            CanonicalEvent::SessionError { name, .. } if name == "MessageAbortedError"
        ) || matches!(
            &event,
            CanonicalEvent::SessionStatus {
                status: CanonicalStatus::Terminal {
                    kind: prefrontal_core::manager::session_status::TerminalKind::Interrupted
                },
                ..
            }
        ) {
            self.core_ctx.head_tools.turn_stopped(&session_id);
            if let Ok(scope) = crate::flow_relay::FlowScopeDirectory::resolve_head_scope(
                self.store.as_ref(),
                &session_id,
            ) {
                if self
                    .store
                    .end_head_run_scopes(&scope.scope_ref)
                    .map_err(|e| ManagerOpError::executor(e.to_string()))?
                    > 0
                {
                    crate::scope_owner::scope_set_changed();
                }
            }
            self.core_ctx
                .head_tools
                .stop_codemode_runs(&session_id)
                .map_err(|e| ManagerOpError::executor(e.message))?;
        }
        crate::inbox::family_f::observe_activity(
            self.store.as_ref(),
            self.core_ctx.session_activity.as_ref(),
            &event,
            now,
        );
        let movement = match &event {
            // Broca also emits activity for run starts and admission errors. Its
            // run-scoped status and content heartbeat track actual movement.
            CanonicalEvent::SessionActivity { .. } if source == HarnessIngressSource::LlmRunner => {
                None
            }
            CanonicalEvent::SessionActivity { .. } | CanonicalEvent::SessionCompacted { .. } => {
                Some("runner_progress")
            }
            CanonicalEvent::ToolCall { .. } => Some("tool_call"),
            _ => None,
        };
        if let Some(kind) = movement {
            if let Err(error) =
                self.store
                    .record_owned_execution_movement("session", &session_id, now, kind)
            {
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
            self.work.spawn_rate_limit_capture(
                self.work_context().ports,
                session_id.clone(),
                name.clone(),
                message.clone(),
            );
        }
        if self.work.worker_session_is_paused(&session_id) {
            return Ok(json!({"ok":true,"paused":true}));
        }
        if matches!(event, CanonicalEvent::SessionDeleted { .. }) {
            self.core_ctx
                .session_activity_states
                .lock()
                .expect("session activity states poisoned")
                .remove(&session_id);
            self.drop_session_projection(&session_id);
        }

        // A DELETED session is a terminal lifecycle signal, not a candidacy fold: cancel the
        // task bound to it (and any task parented under it) so the deletion is not later
        // mistaken for a crash. OFFLOAD the cascade to a spawned task so the event-forward sink
        // returns immediately (the cascade does multiple store writes + host aborts; awaiting it
        // inline back-pressures the sink under a delete storm). Each terminalization uses a
        // compare-and-swap transition, so it is safe to repeat and to run alongside later events.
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
                if rt
                    .work
                    .handle_session_deleted(rt.work_context().ports, &sid)
                    .await
                {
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
            let mut obs = self
                .core_ctx
                .observable
                .lock()
                .expect("observable poisoned");
            obs.last_event_seq += 1;
            obs.last_event_type = Some(event_type_tag(&event).to_string());
            obs.last_event_seq
        };
        Ok(json!({ "ok": true, "seq": seq }))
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
        self.broca_run_status
            .lock()
            .expect("Broca status cache poisoned")
            .remove(session_id);
        crate::session_lock!(self.work.candidacy, Candidacy).remove(session_id);
        self.core_ctx.session_activity.forget(session_id);
        self.core_ctx
            .session_activity_states
            .lock()
            .expect("session activity states poisoned")
            .remove(session_id);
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
            self.work_context()
                .ports
                .notify_display_projection_change(session_id);
        }
    }
}
