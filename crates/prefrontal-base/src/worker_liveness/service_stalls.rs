use crate::clock::now_ms;
use crate::task_lifecycle::broca_provider_retry::broca_retry_pending;
use crate::task_lifecycle::work_delivery_items::HostStatusProbe;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::task_project_root;
use crate::task_lifecycle::work_prompt_items::task_session_directory;
use crate::task_lifecycle::work_prompt_items::AwaitingCheck;
use crate::task_lifecycle::work_prompt_items::CompletionFreshness;
use crate::task_lifecycle::work_prompt_items::ContractCheck;
use crate::task_lifecycle::work_recovery_items::session_error_auto_resume_state;
use crate::task_lifecycle::work_recovery_items::write_session_error_auto_resume_state;
use crate::task_lifecycle::work_service::WorkService;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::runs_on_llm_runner;
use crate::worker_liveness::service_items::committed_idle_finalize_action;
use crate::worker_liveness::service_items::committed_idle_finalize_escalation_due;
use crate::worker_liveness::service_items::committed_idle_finalize_has_durable_stale_probe;
use crate::worker_liveness::service_items::committed_idle_finalize_state;
use crate::worker_liveness::service_items::completed_undeclared_worktree_observation;
use crate::worker_liveness::service_items::failure_detail_detected_at;
use crate::worker_liveness::service_items::newest_assistant_is_open;
use crate::worker_liveness::service_items::newest_assistant_message;
use crate::worker_liveness::service_items::newest_assistant_recency;
use crate::worker_liveness::service_items::probe_liveness_concurrently;
use crate::worker_liveness::service_items::run_declaration_block;
use crate::worker_liveness::service_items::silent_stall_observation_state;
use crate::worker_liveness::service_items::silent_stall_state;
use crate::worker_liveness::service_items::task_has_commit_contract;
use crate::worker_liveness::service_items::transport_resume_dead_error;
use crate::worker_liveness::service_items::transport_resume_dead_worktree_trailer;
use crate::worker_liveness::service_items::transport_resume_liveness_action;
use crate::worker_liveness::service_items::undeclared_idle_finalize_action;
use crate::worker_liveness::service_items::undeclared_idle_finalize_effect_id;
use crate::worker_liveness::service_items::undeclared_idle_finalize_prompt;
use crate::worker_liveness::service_items::undeclared_idle_finalize_state;
use crate::worker_liveness::service_items::undeclared_idle_message_id;
use crate::worker_liveness::service_items::worker_nudge_payload;
use crate::worker_liveness::service_items::worker_post_prompt_activity;
use crate::worker_liveness::service_items::worker_post_prompt_needs_host_observation;
use crate::worker_liveness::service_items::worker_unresponsive_error;
use crate::worker_liveness::service_items::write_committed_idle_finalize_state;
use crate::worker_liveness::service_items::write_revival_generation_check_state;
use crate::worker_liveness::service_items::write_silent_stall_state;
use crate::worker_liveness::service_items::AssistantCheckpoint;
use crate::worker_liveness::service_items::CommittedDeliveryEvidence;
use crate::worker_liveness::service_items::CommittedIdleFinalizeAction;
use crate::worker_liveness::service_items::PendingToolIdleArm;
use crate::worker_liveness::service_items::RevivalGenerationCheckState;
use crate::worker_liveness::service_items::SilentStallState;
use crate::worker_liveness::service_items::TransportResumeLivenessAction;
use crate::worker_liveness::service_items::UndeclaredIdleFinalizeAction;
use crate::worker_liveness::service_items::WorkerLivenessObservation;
use crate::worker_liveness::service_items::WorkerUnresponsiveTrigger;
use crate::worker_liveness::service_items::COMMITTED_IDLE_FINALIZE_PROMPT;
use crate::worker_liveness::service_items::FAILURE_DETAIL_STALE_MS;
use crate::worker_liveness::service_items::UNDECLARED_IDLE_FINALIZE_MAX_NUDGES;
use crate::worker_liveness::service_items::WORKER_POST_PROMPT_QUIET_MS;
use crate::worktree::task_checkout::parse_worktree;
use crate::worktree::task_checkout::worktree_commits_ahead;
use prefrontal_core::manager::candidacy::apply_event_to_candidacy;
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::canonical::CanonicalEvent;
use prefrontal_core::manager::canonical::CanonicalMessage;
use prefrontal_core::manager::canonical::MessageOrder;
use prefrontal_core::manager::session_status::CanonicalStatus;
use prefrontal_core::manager::store::TaskCasOutcome;
use prefrontal_core::manager::store::TaskStateUpdate;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use serde_json::Value;
use std::collections::HashMap;
use std::path::Path;

impl WorkService {
    pub fn candidacy_activity_overlay(&self, session_id: &str) -> Option<i64> {
        crate::session_lock!(self.candidacy, Candidacy)
            .get(session_id)
            .filter(|candidate| candidate.has_observed_activity)
            .map(|candidate| candidate.last_activity_ms)
    }

    pub async fn worker_liveness_run_worker_failure_consumers(
        &self,
        ports: &dyn WorkPorts,
        now: i64,
    ) {
        self.redrive_host_crash_notices(ports).await;
        self.run_worker_failure_consumers_with_observations(ports, now, None)
            .await;
    }

    pub async fn run_worker_failure_consumers_with_observations(
        &self,
        ports: &dyn WorkPorts,
        now: i64,
        scripted: Option<&HashMap<String, WorkerLivenessObservation>>,
    ) {
        let Ok(tasks) = self.worker_liveness_non_terminal_tasks().await else {
            return;
        };
        // This is also the drain-cadence backstop for probe membership. A DEAD session cannot emit
        // the host activity event that used to be required to recreate its candidacy entry.
        let _ = self.seed_liveness_probe_population_from(ports, &tasks, now);
        let mut candidates = Vec::new();
        for task in tasks {
            if broca_retry_pending(&task) {
                continue;
            }
            if self.worker_is_paused(&task.background_task_id) || self.runner_outage_for_task(&task)
            {
                continue;
            }
            if task.recovery_state == "terminal" || task.task_state.as_deref() != Some("running") {
                continue;
            }
            let Some(session_id) = task.session_id.as_deref().filter(|id| !id.is_empty()) else {
                continue;
            };
            let committed = committed_idle_finalize_state(task.progress_json.as_deref());
            let status_only_unless_gone = if committed.nudged_at.is_some() {
                // A stale error must not cut short the finalize nudge's own grace period.
                if !committed_idle_finalize_escalation_due(&committed, now) {
                    continue;
                }
                // Open suspicions can need clearing or supply durable evidence for escalation.
                committed.resumed_session_id.as_deref() == Some(session_id)
                    && silent_stall_state(task.progress_json.as_deref())
                        .suspect_since
                        .is_none()
            } else {
                let last_error_present = task
                    .last_error
                    .as_deref()
                    .is_some_and(|error| !error.trim().is_empty());
                let error_activity = self
                    .candidacy_activity_overlay(session_id)
                    .unwrap_or(task.time_updated);
                if !last_error_present
                    || now.saturating_sub(error_activity) < FAILURE_DETAIL_STALE_MS
                {
                    continue;
                }
                false
            };
            candidates.push((task, committed, status_only_unless_gone));
        }
        // Quota detection and liveness use the same transcript when a probe needs one.
        // Stall recovery and the completion sweep still inspect quota when they read a transcript.
        let probes = probe_liveness_concurrently(
            &candidates,
            |(task, _, status_only_unless_gone)| async move {
                let scripted =
                    scripted.and_then(|observations| observations.get(&task.background_task_id));
                let host_status = match scripted {
                    Some(observation) => observation.host_status,
                    None => self.worker_failure_host_status(ports, task).await,
                };
                // A vanished session can still escalate if its transcript no longer proves progress.
                if *status_only_unless_gone && host_status != HostStatusProbe::Gone {
                    return None;
                }
                let messages = self.liveness_transcript_as(task, "worker_failure").await;
                let observation = match scripted {
                    Some(observation) => observation.clone(),
                    None => self.observe_worker_liveness(
                        task,
                        host_status,
                        messages.as_deref().map(Vec::as_slice),
                    ),
                };
                Some((messages, observation))
            },
        )
        .await;
        for ((task, mut committed, _), probe) in candidates.into_iter().zip(probes) {
            let Some((messages, observation)) = probe else {
                continue;
            };
            let session_id = task.session_id.as_deref().unwrap_or_default();
            if let Some(messages) = messages {
                if self
                    .terminalize_provider_quota_from_messages(ports, session_id, &messages)
                    .await
                {
                    continue;
                }
            }
            if self.runner_outage_for_task(&task) {
                continue;
            }
            let finalize_nudge_claimed = committed.nudged_at.is_some();
            let resumed = if finalize_nudge_claimed {
                observation.newest_assistant.as_ref().and_then(|newest| {
                    let checkpoint = observation
                        .assistant_checkpoint
                        .unwrap_or_else(|| newest.into());
                    checkpoint
                        .compare(&committed.assistant_baseline())
                        .is_gt()
                        .then_some(checkpoint)
                })
            } else {
                None
            };
            if resumed.is_some() && committed.resumed_session_id.as_deref() != Some(session_id) {
                // Only a transcript-proven generation resolves the nudge. A heartbeat or an
                // accepted send doesn't prove the model produced a new assistant message.
                committed.resumed_session_id = Some(session_id.to_string());
                let progress =
                    write_committed_idle_finalize_state(task.progress_json.as_deref(), &committed);
                let _ = self.ctx.store.update_task_state(
                    &task.background_task_id,
                    &TaskStateUpdate {
                        progress_json: Some(progress),
                        ..Default::default()
                    },
                    task.row_version,
                    task.time_updated,
                );
            }
            if let Some(pending) = observation.pending_tool_busy {
                self.log_pending_tool_suppression(
                    session_id,
                    if finalize_nudge_claimed {
                        PendingToolIdleArm::FinalizeNudge
                    } else {
                        PendingToolIdleArm::RevivalContinuation
                    },
                    pending,
                );
                continue;
            }

            if finalize_nudge_claimed {
                if let Some(checkpoint) = resumed {
                    let stalled = silent_stall_state(task.progress_json.as_deref());
                    if stalled.suspect_since.is_some() {
                        self.persist_silent_stall_observation(
                            &task, &stalled, checkpoint, now, true,
                        );
                    }
                    continue;
                }
                let durable_stale_probe = committed_idle_finalize_has_durable_stale_probe(
                    &committed,
                    task.progress_json.as_deref(),
                    now,
                );
                let terminal = match observation.host_status {
                    HostStatusProbe::Gone => true,
                    HostStatusProbe::Active => observation.newest_assistant.is_some(),
                    HostStatusProbe::Idle => {
                        observation.newest_assistant.is_some() || durable_stale_probe
                    }
                    HostStatusProbe::Unconfirmed => durable_stale_probe,
                };
                if terminal {
                    let error =
                        worker_unresponsive_error(&task, WorkerUnresponsiveTrigger::FinalizeNudge);
                    self.terminalize_unresponsive_worker(ports, &task, error)
                        .await;
                }
                continue;
            }

            let newest = observation.newest_assistant.as_ref();
            if newest.is_some_and(|newest| {
                newest.0 > 0 && now.saturating_sub(newest.0) < FAILURE_DETAIL_STALE_MS
            }) {
                // A freshly minted assistant generation is positive liveness even if the event that
                // normally updates candidacy was lost. This is the auto-resume race guard.
                self.note_host_session_activity(
                    ports,
                    session_id,
                    newest.map_or(now, |value| value.0),
                );
                if let Some(newest) =
                    newest.filter(|newest| newest.0 > failure_detail_detected_at(&task))
                {
                    let _ = self.clear_recovered_last_error(&task, newest, now);
                }
                continue;
            }
            if let Some(newest) =
                newest.filter(|newest| newest.0 > failure_detail_detected_at(&task))
            {
                // The durable progress episode retains the old transport failure; the public
                // last_error must describe the current generation, so clear it after recovery.
                let _ = self.clear_recovered_last_error(&task, newest, now);
                continue;
            }
            let terminal = match observation.host_status {
                HostStatusProbe::Gone => true,
                HostStatusProbe::Idle => observation.newest_assistant.is_some(),
                HostStatusProbe::Active | HostStatusProbe::Unconfirmed => false,
            };
            if terminal {
                let error =
                    worker_unresponsive_error(&task, WorkerUnresponsiveTrigger::FailureDetail);
                self.terminalize_unresponsive_worker(ports, &task, error)
                    .await;
            }
        }
    }

    pub fn clear_recovered_last_error(
        &self,
        task: &ManagerTaskRecord,
        newest: &(i64, Option<MessageOrder>),
        now: i64,
    ) -> bool {
        let mut current = task.clone();
        for _ in 0..3 {
            let Some(error) = current
                .last_error
                .as_deref()
                .filter(|error| !error.trim().is_empty())
            else {
                return true;
            };
            if newest.0 <= failure_detail_detected_at(&current) {
                return false;
            }
            match self.ctx.store.clear_task_last_error(
                &current.background_task_id,
                error,
                current.row_version,
                now,
            ) {
                Ok(TaskCasOutcome::Applied { .. }) => {
                    if let Some(session_id) = current.session_id.as_deref() {
                        self.clear_pending_session_error(session_id);
                    }
                    return true;
                }
                Ok(TaskCasOutcome::Lost) => {
                    let Ok(Some(reloaded)) = self.ctx.store.get_task(&current.background_task_id)
                    else {
                        return false;
                    };
                    current = reloaded;
                }
                Err(_) => return false,
            }
        }
        false
    }

    pub fn persist_silent_stall_state(
        &self,
        task_id: &str,
        state: Option<&SilentStallState>,
        status_snapshot: &str,
        now: i64,
    ) -> bool {
        for _ in 0..3 {
            let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
                return false;
            };
            if task.task_state.as_deref() != Some("running") {
                return false;
            }
            let progress = write_silent_stall_state(task.progress_json.as_deref(), state);
            match self.ctx.store.update_task_state(
                task_id,
                &TaskStateUpdate {
                    status_snapshot: Some(status_snapshot.to_string()),
                    progress_json: Some(progress),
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

    pub fn persist_silent_stall_observation(
        &self,
        task: &ManagerTaskRecord,
        state: &SilentStallState,
        newest: impl Into<AssistantCheckpoint>,
        now: i64,
        generation_resumed: bool,
    ) {
        let observed = silent_stall_observation_state(state, newest, now, generation_resumed);
        let status = if generation_resumed || observed.suspect_since.is_none() {
            "running"
        } else {
            "stalled_suspect"
        };
        let _ =
            self.persist_silent_stall_state(&task.background_task_id, Some(&observed), status, now);
    }

    pub fn persist_revival_generation_check(
        &self,
        task_id: &str,
        state: &RevivalGenerationCheckState,
        now: i64,
    ) -> bool {
        for _ in 0..3 {
            let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
                return false;
            };
            if task.task_state.as_deref() != Some("running") {
                return false;
            }
            let progress =
                write_revival_generation_check_state(task.progress_json.as_deref(), state);
            match self.ctx.store.update_task_state(
                task_id,
                &TaskStateUpdate {
                    progress_json: Some(progress),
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

    pub async fn revival_generation_baseline(
        &self,
        task: &ManagerTaskRecord,
    ) -> AssistantCheckpoint {
        self.liveness_transcript_as(task, "revival_baseline")
            .await
            .map(|messages| AssistantCheckpoint::read(&messages))
            .unwrap_or_default()
    }

    pub fn arm_revival_generation_check(
        &self,
        task_id: &str,
        effect_id: String,
        baseline: AssistantCheckpoint,
        now: i64,
    ) {
        let state = RevivalGenerationCheckState {
            effect_id: Some(effect_id),
            armed_at: Some(now),
            baseline_assistant_at: (baseline.at > 0).then_some(baseline.at),
            baseline_assistant_seq: baseline.seq,
            baseline_assistant_mid: baseline.mid,
            ..Default::default()
        };
        let _ = self.persist_revival_generation_check(task_id, &state, now);
    }

    pub fn completed_undeclared_evidence_for_task(
        &self,
        task: &ManagerTaskRecord,
    ) -> Option<(crate::worktree::TaskWorktree, CommittedDeliveryEvidence)> {
        self.completed_undeclared_evidence_or_unreadable(task)
            .ok()
            .flatten()
    }

    /// `completed_undeclared_evidence_for_task`, telling apart a checkout git could not read
    /// (`Err`) from one that has no admissible evidence or no longer exists (`Ok(None)`).
    pub fn completed_undeclared_evidence_or_unreadable(
        &self,
        task: &ManagerTaskRecord,
    ) -> Result<Option<(crate::worktree::TaskWorktree, CommittedDeliveryEvidence)>, ()> {
        let Some(worktree) = parse_worktree(task) else {
            return Ok(None);
        };
        let Some(observation) = completed_undeclared_worktree_observation(&worktree) else {
            // The observation checks the directory before running git, so a present directory
            // means a git read failed.
            return if Path::new(&worktree.path).is_dir() {
                Err(())
            } else {
                Ok(None)
            };
        };
        let evidence =
            match observation.admit(&worktree, task.started_at.unwrap_or(task.time_created)) {
                Ok(evidence) => evidence,
                Err((disposition, dirty_path_count)) => {
                    let mut progress = task
                        .progress_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                        .filter(Value::is_object)
                        .unwrap_or_else(|| json!({}));
                    if let Some(previous) = progress.get("deliveryDisposition").cloned() {
                        let history = progress
                            .as_object_mut()
                            .unwrap()
                            .entry("deliveryDispositionHistory")
                            .or_insert_with(|| json!([]));
                        if let Some(history) = history.as_array_mut() {
                            if history.last() != Some(&previous) {
                                history.push(previous);
                            }
                        }
                    }
                    progress["deliveryDisposition"] = json!({
                        "disposition": disposition,
                        "dirtyPathCount": dirty_path_count,
                        "snapshotted_at": now_ms(),
                        "runStartedAt": task.started_at.unwrap_or(task.time_created),
                    });
                    let _ = self.ctx.store.update_task_state(
                        &task.background_task_id,
                        &TaskStateUpdate {
                            progress_json: Some(progress.to_string()),
                            ..Default::default()
                        },
                        task.row_version,
                        now_ms(),
                    );
                    return Ok(None);
                }
            };
        Ok(Some((worktree, evidence)))
    }

    pub fn persist_committed_idle_probe(
        &self,
        task_id: &str,
        now: i64,
        newest: Option<AssistantCheckpoint>,
    ) -> bool {
        for _ in 0..3 {
            let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
                return false;
            };
            if task.task_state.as_deref() != Some("running") {
                return false;
            }
            let mut state = committed_idle_finalize_state(task.progress_json.as_deref());
            match newest.as_ref() {
                Some(newest) => {
                    state.resumed_session_id = None;
                    state.idle_probe_at = Some(now);
                    state.baseline_assistant_at = Some(newest.at);
                    state.baseline_assistant_seq = newest.seq.clone();
                    state.baseline_assistant_mid = newest.mid.clone();
                }
                None => {
                    state.idle_probe_at = None;
                    if state.nudged_at.is_none() {
                        state.baseline_assistant_at = None;
                        state.baseline_assistant_seq = None;
                        state.baseline_assistant_mid = None;
                    }
                }
            }
            let progress =
                write_committed_idle_finalize_state(task.progress_json.as_deref(), &state);
            match self.ctx.store.update_task_state(
                task_id,
                &TaskStateUpdate {
                    progress_json: Some(progress),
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

    pub async fn mint_undeclared_idle_finalize_nudge(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        message_id: &str,
        legacy_message_id: Option<&str>,
    ) -> bool {
        // Re-read the durable waiting state before recording a reminder, not
        // only before spending its budget.
        if self.worker_is_paused(&task.background_task_id)
            || !matches!(
                self.session_awaiting_parent(session_id),
                AwaitingCheck::NotAwaiting
            )
            || self.undeclared_idle_prompt_pending_or_unreadable(session_id, now_ms())
        {
            return false;
        }
        let refreshed = self
            .refresh_mason_nudge_contract(ports, task, session_id)
            .await;
        let text = match refreshed {
            Some(ContractCheck::Failed {
                kind: "missing_contract",
                nudge_text,
                ..
            }) => nudge_text,
            Some(_) => return false,
            None => crate::finalization_contract::mason_completion_nudge(
                &undeclared_idle_finalize_prompt(),
            ),
        };
        if self.worker_is_paused(&task.background_task_id)
            || !matches!(
                self.session_awaiting_parent(session_id),
                AwaitingCheck::NotAwaiting
            )
            || self.undeclared_idle_prompt_pending_or_unreadable(session_id, now_ms())
        {
            return false;
        }
        let mut payload = match worker_nudge_payload(task, session_id, &text) {
            Ok(payload) => payload,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] {error}");
                return false;
            }
        };
        payload["message_id"] = json!(message_id);
        payload["legacy_message_id"] = json!(legacy_message_id);
        payload["max_nudges"] = json!(UNDECLARED_IDLE_FINALIZE_MAX_NUDGES);
        payload["worker_run"] = json!(task.started_at.unwrap_or(task.time_created));
        let effect_id = undeclared_idle_finalize_effect_id(&task.background_task_id, message_id);
        crate::inbox::family_f::post(
            self.ctx.store.as_ref(),
            "worker_finalize_nudge",
            &effect_id,
            Some(&task.background_task_id),
            session_id,
            &payload,
            now_ms(),
        )
    }

    pub async fn maybe_nudge_undeclared_idle(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        messages: &[CanonicalMessage],
        now: i64,
        pending_tool: bool,
    ) -> bool {
        // A worker waiting on its parent is not missing a delivery. Fail closed on an
        // unreadable ask store and leave the nudge budget untouched while the ask is open.
        if self.worker_is_paused(&task.background_task_id)
            || !matches!(
                self.session_awaiting_parent(session_id),
                AwaitingCheck::NotAwaiting
            )
        {
            return false;
        }
        // Open research and results still within their delivery grace leave the
        // nudge budget untouched: the result can start the worker's next turn.
        if crate::awaited_work::holds_stall_reminders(
            &self.ctx.store,
            &task.background_task_id,
            now,
        ) {
            return false;
        }
        if let Some(check) = self
            .refresh_mason_nudge_contract(ports, task, session_id)
            .await
        {
            if !matches!(
                check,
                ContractCheck::Failed {
                    kind: "missing_contract",
                    ..
                }
            ) {
                return false;
            }
        }
        if self
            .terminalize_provider_quota_from_messages(ports, session_id, messages)
            .await
        {
            return false;
        }
        let newest = newest_assistant_recency(messages);
        // Only a turn this run produced can be missing this run's declaration. When the newest
        // assistant message predates the run anchor, the revived run has produced nothing (its
        // prompt may never have landed); a finalize nudge would make the worker re-declare the
        // previous run's work as if it were the revision.
        if newest.0 < task.started_at.unwrap_or(task.time_created) {
            return false;
        }
        let legacy_message_id = undeclared_idle_message_id(&newest);
        let message_id = newest_assistant_message(messages)
            .and_then(|message| message.message_id.clone())
            .or_else(|| legacy_message_id.clone());
        let quiet_elapsed =
            newest.0 > 0 && now.saturating_sub(newest.0) >= WORKER_POST_PROMPT_QUIET_MS;
        let state = undeclared_idle_finalize_state(task.progress_json.as_deref());
        let comparison_id = if legacy_message_id
            .as_deref()
            .is_some_and(|id| state.last_message_id.as_deref() == Some(id))
        {
            legacy_message_id.as_deref()
        } else {
            message_id.as_deref()
        };
        match undeclared_idle_finalize_action(
            task_has_commit_contract(task),
            quiet_elapsed,
            pending_tool,
            comparison_id,
            &state,
        ) {
            UndeclaredIdleFinalizeAction::Nudge => {
                let Some(message_id) = message_id else {
                    return false;
                };
                if self.undeclared_idle_prompt_pending_or_unreadable(session_id, now) {
                    return false;
                }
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
                    return false;
                }
                self.mint_undeclared_idle_finalize_nudge(
                    ports,
                    task,
                    session_id,
                    &message_id,
                    legacy_message_id.as_deref(),
                )
                .await
            }
            UndeclaredIdleFinalizeAction::AlreadyNudgedThisStop => true,
            UndeclaredIdleFinalizeAction::None | UndeclaredIdleFinalizeAction::CapReached => false,
        }
    }

    pub fn claim_committed_idle_finalize_nudge(
        &self,
        task_id: &str,
        now: i64,
        baseline: AssistantCheckpoint,
    ) -> bool {
        if self.worker_is_paused(task_id) {
            return false;
        }
        for _ in 0..3 {
            let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
                return false;
            };
            if task.task_state.as_deref() != Some("running") {
                return false;
            }
            let mut state = committed_idle_finalize_state(task.progress_json.as_deref());
            if state.nudged_at.is_some() {
                return false;
            }
            state.nudged_at = Some(now);
            state.resumed_session_id = None;
            state.baseline_assistant_at = (baseline.at > 0).then_some(baseline.at);
            state.baseline_assistant_seq = baseline.seq.clone();
            state.baseline_assistant_mid = baseline.mid.clone();
            let progress =
                write_committed_idle_finalize_state(task.progress_json.as_deref(), &state);
            match self.ctx.store.update_task_state(
                task_id,
                &TaskStateUpdate {
                    progress_json: Some(progress),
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

    pub async fn terminalize_provider_quota_from_messages(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        messages: &[CanonicalMessage],
    ) -> bool {
        let Some(quota) = crate::worker_liveness::newest_assistant_provider_quota(messages) else {
            return false;
        };
        let _ = self
            .terminalize_session(
                ports,
                session_id,
                TaskTransitionEvent::SessionError,
                crate::worker_liveness::PROVIDER_QUOTA_EXHAUSTED,
                Some(quota.host_text),
            )
            .await;
        true
    }

    /// Send the one committed-idle finalize reminder, then persist `nudgedAt` only when
    /// dispatch reports delivered (Result or OutcomeUnknown). A definite failure leaves the
    /// marker absent so the next pass retries. The stable effect id makes a crash between
    /// send and the marker write idempotent on redrive.
    pub async fn issue_committed_idle_finalize_nudge(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        session_id: &str,
        provider_id: &str,
        now: i64,
        baseline: AssistantCheckpoint,
    ) -> bool {
        if self.worker_is_paused(task_id) {
            return false;
        }
        let effect_id = format!("committed-idle-finalize-{task_id}");
        if let Ok(Some(task)) = self.ctx.store.get_task(task_id) {
            if self.worker_runner_wait(ports, &task, session_id, now).await {
                return false;
            }
        }
        let text =
            crate::finalization_contract::mason_completion_nudge(COMMITTED_IDLE_FINALIZE_PROMPT);
        let delivered = self
            .send_worker_prompt_with_effect_id(ports, session_id, provider_id, &text, effect_id)
            .await;
        if !delivered {
            return false;
        }
        self.claim_committed_idle_finalize_nudge(task_id, now, baseline)
    }

    /// Transcript for the completed-undeclared arm: the sweep's scripted transcript in
    /// tests, the live host read otherwise.
    pub async fn completed_undeclared_transcript(
        &self,
        task: &ManagerTaskRecord,
        session_id: &str,
    ) -> Option<Vec<CanonicalMessage>> {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(messages) = self
            .unconditional_completion_sweep_transcripts
            .lock()
            .expect("completion sweep transcripts poisoned")
            .get(session_id)
            .cloned()
        {
            return Some(messages);
        }
        #[cfg(not(any(test, feature = "test-support")))]
        let _ = session_id;
        self.liveness_transcript_as(task, "undeclared_completion")
            .await
            .map(|messages| (*messages).clone())
    }

    pub async fn drive_probe_declared_completion(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        provider_id: &str,
        messages: &[CanonicalMessage],
        newest: &(i64, Option<MessageOrder>),
        now: i64,
    ) {
        match self
            .check_finalization_contract(ports, session_id, messages)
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
                return;
            }
            ContractCheck::Failed { .. } | ContractCheck::Unknown => return,
        }
        let _ = self.clear_recovered_last_error(task, newest, now);
        let idle = CanonicalEvent::SessionStatus {
            session_id: session_id.to_string(),
            status: CanonicalStatus::Idle,
        };
        if let Some(candidate) = crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id)
        {
            apply_event_to_candidacy(candidate, &idle, now);
        }
        let gate_epoch = crate::session_lock!(self.candidacy, Candidacy)
            .get(session_id)
            .map(|candidate| candidate.completion_epoch)
            .unwrap_or_default();
        let _ = self
            .run_completion_path(
                ports,
                session_id,
                provider_id,
                messages,
                CompletionFreshness::EventPlane { gate_epoch },
            )
            .await;
    }

    /// Check for a completion declaration independently of stall detection. Return true when this
    /// probe records the first stable-idle observation or consumes the declaration; either outcome
    /// suppresses a competing liveness request on the same pass.
    pub async fn run_probe_declared_completion_arm(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        provider_id: &str,
        session_is_idle: bool,
        messages: &[CanonicalMessage],
        newest: &(i64, Option<MessageOrder>),
        now: i64,
    ) -> bool {
        if self.pending_tool_suppresses_arm(
            session_id,
            provider_id,
            messages,
            PendingToolIdleArm::FinalizeNudge,
            now,
        ) {
            return true;
        }
        if run_declaration_block(task, messages).is_none() {
            return false;
        }
        let committed_idle = committed_idle_finalize_state(task.progress_json.as_deref());
        match committed_idle_finalize_action(
            session_is_idle,
            0,
            now,
            AssistantCheckpoint::read(messages),
            &committed_idle,
            true,
            false,
            newest_assistant_is_open(messages, now),
        ) {
            CommittedIdleFinalizeAction::Observe => {
                let _ = self.persist_committed_idle_probe(
                    &task.background_task_id,
                    now,
                    Some(AssistantCheckpoint::read(messages)),
                );
                true
            }
            CommittedIdleFinalizeAction::Harvest => {
                self.drive_probe_declared_completion(
                    ports,
                    task,
                    session_id,
                    provider_id,
                    messages,
                    newest,
                    now,
                )
                .await;
                true
            }
            CommittedIdleFinalizeAction::None | CommittedIdleFinalizeAction::Nudge => false,
        }
    }

    /// On each normal worker-drain pass, check running workers after a transport-resume
    /// prompt. A durable handled marker alone is insufficient when the worker produces no output,
    /// so activity evidence comes from candidacy `last_activity_ms` and the host's canonical
    /// transcript; elapsed wall-clock time alone never proves that the worker generated.
    pub async fn worker_liveness_run_worker_post_prompt_liveness(
        &self,
        ports: &dyn WorkPorts,
        now: i64,
    ) {
        let Ok(tasks) = self.worker_liveness_non_terminal_tasks().await else {
            return;
        };
        let mut candidates = Vec::new();
        for task in tasks {
            if task.recovery_state == "terminal" || task.task_state.as_deref() != Some("running") {
                continue;
            }
            let Some(session_id) = task.session_id.as_deref().filter(|id| !id.is_empty()) else {
                continue;
            };
            if task.owner_provider_id.is_none() {
                continue;
            }
            if self.worker_is_paused(&task.background_task_id) || self.runner_outage_for_task(&task)
            {
                continue;
            }
            if self
                .ctx
                .store
                .task_has_held_worker_ask(&task.background_task_id)
                .unwrap_or(true)
            {
                continue;
            }
            let auto_resume = session_error_auto_resume_state(task.progress_json.as_deref());
            let committed_idle = committed_idle_finalize_state(task.progress_json.as_deref());
            let candidacy_activity = {
                let map = crate::session_lock!(self.candidacy, Candidacy);
                map.get(session_id)
                    .map(|candidate| candidate.last_activity_ms)
            };
            let has_worktree = parse_worktree(&task).is_some();
            if !worker_post_prompt_needs_host_observation(
                auto_resume.landed_at.is_some(),
                has_worktree,
                committed_idle.nudged_at.is_some(),
                candidacy_activity,
                now,
            ) {
                continue;
            }

            // A fresh host status is the deep-thinker fence: encrypted reasoning may stream no
            // transcript activity for 840s+, but an ACTIVE session is working and is never re-fired.
            // Recent progress beats let this check treat the current run as still
            // active. They never prove generation or prompt delivery.
            if runs_on_llm_runner(&task)
                && parse_llm_runner_run_state(&task).active_run_id.is_some()
                && self.ctx.broca_run_events.worker_event_served(
                    &crate::bus::broca_run_events::worker_session_ref(
                        &task.worker_placement(),
                        &task_project_root(&self.ctx.project_root, &task),
                        session_id,
                    ),
                )
            {
                continue;
            }
            candidates.push((task, auto_resume, committed_idle, candidacy_activity));
        }
        // Host status, then the transcript of an idle session: read for every candidate at
        // once, then handled one task at a time below.
        let probes = probe_liveness_concurrently(&candidates, |(task, ..)| async move {
            let session_id = task.session_id.as_deref().unwrap_or_default();
            let provider_id = task.owner_provider_id.as_deref().unwrap_or_default();
            let directory = task_session_directory(task);
            let session_is_idle = matches!(
                crate::bus::broca_run_events::read_as(
                    "post_prompt",
                    self.session_status_for_provider(
                        ports,
                        session_id,
                        provider_id,
                        directory.as_deref()
                    )
                )
                .await,
                HostStatusProbe::Idle
            );
            let messages = if session_is_idle {
                self.liveness_transcript_as(task, "post_prompt").await
            } else {
                None
            };
            (session_is_idle, messages)
        })
        .await;
        for (
            (task, auto_resume, committed_idle, candidacy_activity),
            (session_is_idle, messages),
        ) in candidates.into_iter().zip(probes)
        {
            let session_id = task.session_id.as_deref().unwrap_or_default();
            let provider_id = task.owner_provider_id.as_deref().unwrap_or_default();
            let directory = task_session_directory(&task);
            if !session_is_idle {
                if committed_idle.idle_probe_at.is_some() {
                    let _ = self.persist_committed_idle_probe(&task.background_task_id, now, None);
                }
                continue;
            }
            let Some(messages) = messages else {
                if candidacy_activity.is_none() {
                    tracing::debug!(
                        session_id,
                        "worker post-prompt liveness has neither restart-cleared candidacy nor a reachable canonical transcript; treating liveness as unknown-not-alive for this pass"
                    );
                }
                continue;
            };
            if let Some(pending) = self.pending_tool_busy_observation(provider_id, &messages, now) {
                for arm in [
                    PendingToolIdleArm::RevivalContinuation,
                    PendingToolIdleArm::FinalizeNudge,
                ] {
                    self.log_pending_tool_suppression(session_id, arm, pending);
                }
                continue;
            }
            let (newest_real_activity, _newest_assistant_message) =
                worker_post_prompt_activity(candidacy_activity, &messages);
            let newest_assistant = newest_assistant_recency(&messages);
            if newest_assistant.0 > failure_detail_detected_at(&task) {
                let _ = self.clear_recovered_last_error(&task, &newest_assistant, now);
            }
            if self
                .run_probe_declared_completion_arm(
                    ports,
                    &task,
                    session_id,
                    provider_id,
                    session_is_idle,
                    &messages,
                    &newest_assistant,
                    now,
                )
                .await
            {
                continue;
            }

            match transport_resume_liveness_action(
                session_is_idle,
                now,
                auto_resume.landed_at,
                newest_real_activity,
                auto_resume.transport_auto_resumes,
            ) {
                TransportResumeLivenessAction::None => {}
                TransportResumeLivenessAction::ClearLanded => {
                    let _ = self.clear_recovered_last_error(&task, &newest_assistant, now);
                    let mut cleared = auto_resume;
                    cleared.landed_at = None;
                    let current = self
                        .ctx
                        .store
                        .get_task(&task.background_task_id)
                        .ok()
                        .flatten()
                        .unwrap_or_else(|| (*task).clone());
                    let progress = write_session_error_auto_resume_state(
                        current.progress_json.as_deref(),
                        &cleared,
                    );
                    let _ = self.ctx.store.update_task_state(
                        &task.background_task_id,
                        &TaskStateUpdate {
                            progress_json: Some(progress),
                            ..Default::default()
                        },
                        current.row_version,
                        now,
                    );
                    continue;
                }
                TransportResumeLivenessAction::ScheduleNext => {
                    if self.prompt_intent_pending_or_unreadable(session_id) {
                        continue;
                    }
                    let error = auto_resume
                        .handled_error
                        .clone()
                        .unwrap_or_else(|| "transport connection failed".to_string());
                    self.handle_session_error_terminal(ports, session_id, Some(error), true, now)
                        .await;
                    continue;
                }
                TransportResumeLivenessAction::Fail => {
                    let worktree = transport_resume_dead_worktree_trailer(&task);
                    let trailer =
                        transport_resume_dead_error(auto_resume.transport_auto_resumes, &worktree);
                    self.terminalize_session(
                        ports,
                        session_id,
                        TaskTransitionEvent::SessionError,
                        "session_error",
                        Some(trailer),
                    )
                    .await;
                    continue;
                }
            }

            let Some(worktree) = parse_worktree(&task) else {
                continue;
            };
            let Some(commits_ahead) = worktree_commits_ahead(&worktree) else {
                continue;
            };
            let declaration_present = run_declaration_block(&task, &messages).is_some();
            let action = committed_idle_finalize_action(
                session_is_idle,
                commits_ahead,
                now,
                AssistantCheckpoint::read(&messages),
                &committed_idle,
                declaration_present,
                false,
                newest_assistant_is_open(&messages, now),
            );
            match action {
                CommittedIdleFinalizeAction::None => {}
                CommittedIdleFinalizeAction::Observe => {
                    let _ = self.persist_committed_idle_probe(
                        &task.background_task_id,
                        now,
                        Some(AssistantCheckpoint::read(&messages)),
                    );
                }
                CommittedIdleFinalizeAction::Harvest => {
                    self.drive_probe_declared_completion(
                        ports,
                        &task,
                        session_id,
                        provider_id,
                        &messages,
                        &newest_assistant,
                        now,
                    )
                    .await;
                }
                CommittedIdleFinalizeAction::Nudge => {
                    // The commits and the newest turn belong to an earlier run when that turn
                    // predates this run's anchor: nothing in this run is waiting to be declared,
                    // and a nudge would have the worker re-declare the previous delivery.
                    if newest_assistant.0 < task.started_at.unwrap_or(task.time_created) {
                        continue;
                    }
                    // Re-read at delivery time: a status flicker or declaration minted after the
                    // probe decision turns the nudge back into observe/harvest instead of
                    // interrupting an active final generation.
                    let fresh_status = self
                        .session_status_for_provider(
                            ports,
                            session_id,
                            provider_id,
                            directory.as_deref(),
                        )
                        .await;
                    let Some(fresh_messages) = self
                        .liveness_transcript_as(&task, "post_prompt_recheck")
                        .await
                    else {
                        continue;
                    };
                    let fresh_newest = newest_assistant_recency(&fresh_messages);
                    if self.pending_tool_suppresses_arm(
                        session_id,
                        provider_id,
                        &fresh_messages,
                        PendingToolIdleArm::FinalizeNudge,
                        now,
                    ) {
                        continue;
                    }
                    let fresh_action = committed_idle_finalize_action(
                        fresh_status == HostStatusProbe::Idle,
                        commits_ahead,
                        now,
                        AssistantCheckpoint::read(&fresh_messages),
                        &committed_idle,
                        run_declaration_block(&task, &fresh_messages).is_some(),
                        false,
                        newest_assistant_is_open(&fresh_messages, now),
                    );
                    if fresh_action != CommittedIdleFinalizeAction::Nudge {
                        match fresh_action {
                            CommittedIdleFinalizeAction::Observe => {
                                let _ = self.persist_committed_idle_probe(
                                    &task.background_task_id,
                                    now,
                                    Some(AssistantCheckpoint::read(&fresh_messages)),
                                );
                            }
                            CommittedIdleFinalizeAction::Harvest => {
                                self.drive_probe_declared_completion(
                                    ports,
                                    &task,
                                    session_id,
                                    provider_id,
                                    &fresh_messages,
                                    &fresh_newest,
                                    now,
                                )
                                .await;
                            }
                            CommittedIdleFinalizeAction::None
                            | CommittedIdleFinalizeAction::Nudge => {}
                        }
                        continue;
                    }
                    if self.prompt_intent_pending_or_unreadable(session_id) {
                        continue;
                    }
                    let _ = self
                        .issue_committed_idle_finalize_nudge(
                            ports,
                            &task.background_task_id,
                            session_id,
                            provider_id,
                            now,
                            AssistantCheckpoint::read(&fresh_messages),
                        )
                        .await;
                }
            }
        }
    }
}

pub fn update_stall_soft_gate(
    candidacy: &mut SessionCandidacy,
    stall_reason: &str,
    messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
    now: i64,
    pending_tool_current_host_boot: bool,
) {
    let watermark = AssistantCheckpoint::latest_message(messages);
    if pending_tool_current_host_boot {
        if candidacy.soft_gate_since.is_some() {
            candidacy.soft_gate_since = None;
            candidacy.soft_gate_reason = None;
            candidacy.soft_gate_watermark_ms = watermark.at;
            candidacy.soft_gate_watermark_seq = watermark.seq;
            candidacy.soft_gate_watermark_mid = watermark.mid;
            candidacy.stall_nudge_attempts = 0;
        }
        return;
    }
    let progressed = watermark
        .compare(&AssistantCheckpoint::baseline(
            candidacy.soft_gate_watermark_ms,
            candidacy.soft_gate_watermark_seq.as_ref(),
            candidacy.soft_gate_watermark_mid.as_deref(),
        ))
        .is_gt()
        || candidacy.soft_gate_reason.as_deref() != Some(stall_reason);
    if candidacy.soft_gate_since.is_none() || progressed {
        candidacy.soft_gate_since = Some(now);
        candidacy.soft_gate_reason = Some(stall_reason.to_string());
        candidacy.soft_gate_watermark_ms = watermark.at;
        candidacy.soft_gate_watermark_seq = watermark.seq;
        candidacy.soft_gate_watermark_mid = watermark.mid;
        candidacy.stall_nudge_attempts = 0;
    }
}
