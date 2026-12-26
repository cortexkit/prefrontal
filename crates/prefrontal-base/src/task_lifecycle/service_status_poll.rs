use crate::clock::now_ms;
use crate::effect_dispatch::EffectDispatchInput;
use crate::heap_future::heap_future;
use crate::llm_runner_consumer::LlmRunnerLineageRunState;
use crate::llm_runner_consumer::LlmRunnerStatusSnapshot;
use crate::op_error::ManagerOpError;
use crate::projects_consumer::SessionLivenessState;
use crate::system_reminder::system_reminder;
use crate::task_lifecycle::broca_resume::broca_interrupt_resume_state;
use crate::task_lifecycle::work_delivery_items::parent_wake_provider_for_task;
use crate::task_lifecycle::work_delivery_items::SUBSTRATE_TRANSFORM_UNAVAILABLE_BOUND_MS;
use crate::task_lifecycle::work_launch_items::ABSENT_SWEEPS_BEFORE_CHECK;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::auth_recovery_replaced_run;
use crate::task_lifecycle::work_prompt_items::task_project_root;
use crate::task_lifecycle::work_prompt_items::AwaitingCheck;
use crate::task_lifecycle::work_prompt_items::SessionGoneConfirm;
use crate::task_lifecycle::work_prompt_items::SessionLivenessMetadata;
use crate::task_lifecycle::work_recovery_items::ProgressEdit;
use crate::task_lifecycle::work_service::{TransientSubstrateWait, WorkService};
use crate::task_lifecycle::work_session_items::broca_digest_state;
use crate::task_lifecycle::work_session_items::broca_episode_state;
use crate::task_lifecycle::work_session_items::broca_resolution_notice_text;
use crate::task_lifecycle::work_session_items::broca_stall_notice_text;
use crate::task_lifecycle::work_session_items::broca_unresumed_resolution_text;
use crate::task_lifecycle::work_session_items::sanitize_broca_text;
use crate::task_lifecycle::work_session_items::substrate_auth_resend_due;
use crate::task_lifecycle::work_session_items::substrate_wait_for_run;
use crate::task_lifecycle::work_session_items::substrate_wait_for_task;
use crate::task_lifecycle::work_session_items::substrate_wait_resumed_state;
use crate::task_lifecycle::work_session_items::substrate_wait_state;
use crate::task_lifecycle::work_session_items::task_model_provider;
use crate::task_lifecycle::work_session_items::transform_unavailable_failure_message;
use crate::task_lifecycle::work_session_items::write_progress_key;
use crate::task_lifecycle::work_session_items::BrocaEpisode;
use crate::task_lifecycle::work_session_items::BrocaNoticeUrgency;
use crate::task_lifecycle::work_session_items::BrocaStallObservation;
use crate::task_lifecycle::work_session_items::SubstrateWaitState;
use crate::task_lifecycle::work_session_items::AUTH_RESEND_MIN_GAP_MS;
use crate::task_lifecycle::work_session_items::BROCA_DIGEST_KEY;
use crate::task_lifecycle::work_session_items::BROCA_EPISODE_KEY;
use crate::task_lifecycle::work_session_items::BROCA_EPISODE_SETTLE_MS;
use crate::task_lifecycle::work_session_items::SUBSTRATE_AUTH_QUICK_RESENDS;
use crate::task_lifecycle::work_session_items::SUBSTRATE_AUTH_REPAUSE_WINDOW_MS;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::runs_on_llm_runner;
use prefrontal_core::effects::types::EffectStatus;
use prefrontal_core::effects::EffectStore;
use prefrontal_core::manager::candidacy::CandidateReason;
use prefrontal_core::manager::completion_gate::CompletionDecision;
use prefrontal_core::manager::is_substrate_owner;
use prefrontal_core::manager::session_status::CanonicalStatus;
use prefrontal_core::manager::session_status::TerminalKind;
use prefrontal_core::manager::session_status::WaitingOn;
use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;

fn paused_with_auth_evidence(snapshot: &LlmRunnerStatusSnapshot, now: i64) -> bool {
    // The pinned provider or a run's auth_selection does not say why it is paused.
    snapshot.state == Some(LlmRunnerLineageRunState::Paused)
        && snapshot.auth.is_some()
        && !snapshot.is_account_limit_pause()
        && !snapshot.runner_wait_at(now)
}

/// Whether the daemon's module list shows `runner` as stopped, or doesn't have it at all.
fn runner_is_down(modules: &[Value], runner: &str) -> bool {
    modules
        .iter()
        .find(|module| module["module_id"] == runner)
        .is_none_or(|module| {
            module["live"] == false
                || module["state"]
                    .as_str()
                    .is_some_and(|state| state != "running")
        })
}

impl WorkService {
    pub fn edit_runner_wait(
        &self,
        task_id: &str,
        now: i64,
        mut edit: impl FnMut(
            Option<crate::task_lifecycle::runner_wait::RunnerWait>,
        ) -> Option<crate::task_lifecycle::runner_wait::RunnerWait>,
    ) -> bool {
        self.update_progress_with_retry(task_id, now, |task| {
            if !matches!(
                task.task_state.as_deref(),
                Some("starting" | "running" | "completing")
            ) {
                return ProgressEdit::Done(false);
            }
            let next = edit(crate::task_lifecycle::runner_wait::for_task(task));
            let progress = write_progress_key(
                task.progress_json.as_deref(),
                crate::task_lifecycle::runner_wait::KEY,
                next.map(|wait| json!(wait)),
            );
            if task.progress_json.as_deref() == Some(progress.as_str()) {
                return ProgressEdit::Done(true);
            }
            ProgressEdit::progress(progress, true)
        })
        .unwrap_or(false)
    }

    pub fn note_runner_unavailable(&self, session_id: &str, now: i64) {
        let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) else {
            return;
        };
        if !runs_on_llm_runner(&task) {
            return;
        }
        let outage = self.runner_outage_for(&task.worker_placement().module);
        let (status_elapsed_ms, gate_elapsed_ms) = crate::session_lock!(self.candidacy, Candidacy)
            .get(session_id)
            .map(|c| {
                (
                    c.first_read_error_ms
                        .map(|at| now.saturating_sub(at).max(0)),
                    c.gate_read_error_since
                        .map(|at| now.saturating_sub(at).max(0)),
                )
            })
            .unwrap_or_default();
        self.edit_runner_wait(&task.background_task_id, now, |known| {
            known.or_else(|| {
                Some(crate::task_lifecycle::runner_wait::RunnerWait {
                    runner: task.worker_placement().module,
                    session_id: Some(session_id.to_string()),
                    since: outage.map_or(now, |outage| now.min(outage.since)),
                    daemon_refusal: outage.is_some(),
                    noticed: false,
                    returned_without_session: false,
                    status_elapsed_ms,
                    gate_elapsed_ms,
                    completion_claim_at: (task.task_state.as_deref() == Some("completing"))
                        .then_some(task.completed_at.unwrap_or(task.time_updated)),
                })
            })
        });
    }

    /// Keep the session clocks, but exclude time when no runner could answer them.
    pub fn runner_session_readable(&self, session_id: &str, now: i64) {
        let Ok(Some((task_id, task))) =
            self.ctx.store.task_progress_identity_by_session(session_id)
        else {
            return;
        };
        let Some(wait) = crate::task_lifecycle::runner_wait::for_progress(
            task.task_state.as_deref(),
            task.session_id.as_deref(),
            task.progress_json.as_deref(),
        ) else {
            return;
        };
        if let Some(c) = crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id) {
            let shift = |at: &mut Option<i64>| {
                if let Some(value) = at {
                    *value = value.saturating_add(now.saturating_sub(wait.since.max(*value)));
                }
            };
            shift(&mut c.first_read_error_ms);
            shift(&mut c.gate_read_error_since);
            if let Some(elapsed) = wait.status_elapsed_ms {
                c.first_read_error_ms = Some(now.saturating_sub(elapsed));
            }
            if let Some(elapsed) = wait.gate_elapsed_ms {
                c.gate_read_error_since = Some(now.saturating_sub(elapsed));
            }
            shift(&mut c.soft_gate_since);
            shift(&mut c.contract_last_nudge_ms);
        }
        self.update_progress_with_retry(&task_id, now, |task| {
            let Some(current) = crate::task_lifecycle::runner_wait::for_task(task) else { return ProgressEdit::Done(()); };
            if current.since != wait.since { return ProgressEdit::Done(()); }
            let mut progress = write_progress_key(task.progress_json.as_deref(), crate::task_lifecycle::runner_wait::KEY, None);
            if current.completion_claim_at.is_some() && current.completion_claim_at == task.completed_at {
                let duration = crate::task_lifecycle::runner_wait::completion_paused_ms(task).saturating_add(now.saturating_sub(current.since).max(0));
                progress = write_progress_key(Some(&progress), crate::task_lifecycle::runner_wait::COMPLETION_PAUSE_KEY,
                    Some(json!({"claimAt":task.completed_at,"durationMs":duration})));
            }
            if matches!(task.task_state.as_deref(), Some("running" | "starting")) {
                // Count the whole recorded outage, even if it began before the task.
                // The run start identifies which run receives the credit.
                let duration = crate::task_lifecycle::runner_wait::plan_paused_ms(task).saturating_add(now.saturating_sub(current.since).max(0));
                progress = write_progress_key(Some(&progress), crate::task_lifecycle::runner_wait::PLAN_PAUSE_KEY,
                    Some(json!({"startedAt":task.started_at.unwrap_or(task.time_created),"durationMs":duration})));
            }
            ProgressEdit::progress(progress, ())
        });
    }

    /// Note an outage for the workers whose own runner is down. Workers on other runners keep
    /// their clocks.
    pub async fn drain_runner_outages(&self, ports: &dyn WorkPorts, now: i64) {
        let modules = crate::task_lifecycle::broca_resume::broca_supervisor_modules(
            &self.ctx.connection_file,
        )
        .await;
        for target in self.working_set.status_targets() {
            // An unreadable list says nothing about any runner.
            if let Some(modules) = &modules {
                let placed = self.ctx.store.task_session_placement(&target.task_id);
                if let Some(task) = placed.ok().flatten() {
                    let runner = WorkerPlacement::for_task(
                        task.model_json.as_deref(),
                        task.substrate.as_deref(),
                    )
                    .module;
                    if let Some(session) =
                        task.session_id.filter(|_| runner_is_down(modules, &runner))
                    {
                        self.note_runner_unavailable(&session, now);
                    }
                }
            }
            self.drain_one_runner_outage(ports, &target.task_id, now)
                .await;
        }
    }

    pub async fn drain_one_runner_outage(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        now: i64,
    ) -> Option<bool> {
        // Take only the id, not a task the caller read: progress can have cleared
        // the outage since then.
        let task = &self.ctx.store.get_task(task_id).ok().flatten()?;
        if !runs_on_llm_runner(task)
            || !matches!(
                task.task_state.as_deref(),
                Some("starting" | "running" | "completing")
            )
        {
            return None;
        }
        if self
            .runner_outage_for(&task.worker_placement().module)
            .is_some_and(|outage| outage.is_gone())
        {
            let event = if task.task_state.as_deref() == Some("completing") {
                TaskTransitionEvent::SnapshotFailed
            } else {
                TaskTransitionEvent::SessionError
            };
            return Some(
                heap_future(|| {
                    self.finalize_terminal(
                        ports,
                        task,
                        event,
                        "runner_unavailable",
                        Some(crate::task_lifecycle::runner_wait::OUTAGE_FAILURE.into()),
                        false,
                    )
                })
                .await
                .unwrap_or(false),
            );
        }
        let wait = crate::task_lifecycle::runner_wait::for_task(task)?;
        if wait.returned_without_session {
            let event = if task.task_state.as_deref() == Some("completing") {
                TaskTransitionEvent::SnapshotFailed
            } else {
                TaskTransitionEvent::SessionError
            };
            return Some(
                heap_future(|| {
                    self.finalize_terminal(
                        ports,
                        task,
                        event,
                        "runner_returned_without_session",
                        Some(format!(
                            "{} runner returned without the session",
                            wait.runner
                        )),
                        false,
                    )
                })
                .await
                .unwrap_or(false),
            );
        }
        if !wait.noticed
            && now.saturating_sub(wait.since) >= crate::task_lifecycle::runner_wait::NOTICE_AFTER_MS
        {
            let effect_id = format!("runner-outage-{}-{}", task.background_task_id, wait.since);
            let body = format!(
                "Worker {} is {}; the worker will not be failed for this runner outage.",
                task.background_task_id,
                wait.label()
            );
            if self
                .send_broca_parent_notice(
                    ports,
                    task,
                    effect_id,
                    &body,
                    BrocaNoticeUrgency::Wake,
                    "runner_outage",
                )
                .await
            {
                self.edit_runner_wait(&task.background_task_id, now, |current| {
                    current.map(|mut current| {
                        if current.since == wait.since {
                            current.noticed = true;
                        }
                        current
                    })
                });
            }
        }
        Some(false)
    }

    /// Unreadable deadlines measure session refusals from a serving runner, never
    /// the time a runner is absent, restarting or unreachable.
    pub async fn drain_unreadable_providers(self: &Arc<Self>, ports: Arc<dyn WorkPorts>, now: i64) {
        self.drain_runner_outages(ports.as_ref(), now).await;
        {
            // Drop failing-read records of sessions that left candidacy or read again.
            let candidacy = crate::session_lock!(self.candidacy, Candidacy);
            self.broca_read_failures
                .lock()
                .expect("broca read failures poisoned")
                .retain(|session_id, _| {
                    candidacy.get(session_id).is_some_and(|c| {
                        c.first_read_error_ms.is_some() || c.gate_read_error_since.is_some()
                    })
                });
        }

        // TWO independent unreadable clocks, both bounded by the same deadline:
        //   - first_read_error_ms: the session STATUS poll is failing (provider unreadable).
        //   - gate_read_error_since: status SUCCEEDS but transcript/todos persistently fail, so
        //     the gate can never decide completion (the gate-read strand: status-poll clearing of
        //     first_read_error_ms would otherwise keep that clock from ever maturing).
        let stale: Vec<(String, &'static str, i64, i64)> =
            crate::session_lock!(self.candidacy, Candidacy)
                .iter()
                .filter_map(|(sid, c)| {
                    if let Some(anchor) = c
                        .first_read_error_ms
                        .filter(|t| now - t >= PROVIDER_UNREADABLE_DEADLINE_MS)
                    {
                        Some((
                            sid.clone(),
                            "provider_unreadable",
                            anchor,
                            c.last_activity_ms,
                        ))
                    } else if let Some(anchor) = c
                        .gate_read_error_since
                        .filter(|t| now - t >= PROVIDER_UNREADABLE_DEADLINE_MS)
                    {
                        Some((sid.clone(), "gate_unreadable", anchor, c.last_activity_ms))
                    } else {
                        None
                    }
                })
                .collect();
        for (session_id, reason, anchor, last_activity_ms) in stale {
            if self.runner_outage_for_session(&session_id) {
                continue;
            }
            // A permanent Broca refusal on a worker that keeps working is held, not failed
            // as unreadable; this also ends a dead one as `broca_history_unreachable`.
            if self
                .hold_live_session_with_permanent_broca_refusal(
                    ports.as_ref(),
                    &session_id,
                    reason,
                    last_activity_ms,
                    now,
                )
                .await
                .is_some()
            {
                continue;
            }
            // A failing read is evidence about the read path, not about the worker. Before the
            // deadline fails the task, look for proof the worker kept going after reads began
            // failing; if there is some, the clock restarts from that proof instead.
            if self.restart_unreadable_clock_on_worker_evidence(
                &session_id,
                reason,
                anchor,
                last_activity_ms,
            ) {
                continue;
            }
            let msg = if reason == "provider_unreadable" {
                "the session's provider was continuously unreadable past the deadline"
            } else {
                "the session's transcript/todos were continuously unreadable past the deadline"
            };
            self.terminalize_session(
                ports.as_ref(),
                &session_id,
                TaskTransitionEvent::SessionError,
                reason,
                Some(msg.to_string()),
            )
            .await;
        }
    }

    /// Remember a failing runner read of `session_id` and log its refusal code, class and
    /// the shared classifier's verdict: once when reads start failing, and once more each
    /// time the code changes. Never logs the refusal's message. Returns the logged line.
    pub fn note_broca_read_failure(
        &self,
        session_id: &str,
        error: &crate::llm_runner_consumer::LlmRunnerConsumerError,
        now: i64,
    ) -> Option<String> {
        if crate::llm_runner_consumer::runner_read_unavailable(error) {
            self.note_runner_unavailable(session_id, now);
        } else {
            let task = self
                .ctx
                .store
                .get_task_by_session(session_id)
                .ok()
                .flatten();
            let wait = task
                .as_ref()
                .and_then(crate::task_lifecycle::runner_wait::for_task);
            if let (Some(task), Some(wait)) = (task.as_ref(), wait) {
                if crate::llm_runner_consumer::session_read_gone(error) {
                    self.edit_runner_wait(&task.background_task_id, now, |current| {
                        current.map(|mut wait| {
                            wait.returned_without_session = true;
                            wait
                        })
                    });
                } else if !wait.returned_without_session {
                    self.runner_session_readable(session_id, now);
                }
            }
        }
        let placement = self
            .ctx
            .store
            .get_task_by_session(session_id)
            .ok()
            .flatten()
            .map(|task| task.worker_placement());
        let runner = placement
            .as_ref()
            .map_or("the runner", |placement| placement.module.as_str());
        let mut failures = self
            .broca_read_failures
            .lock()
            .expect("broca read failures poisoned");
        let observed = crate::llm_runner_consumer::BrocaReadFailure::from_error(error, now);
        let line = match failures.get_mut(session_id) {
            None => {
                let line = format!(
                    "[{PREFRONTAL_MODULE_ID}] {runner} reads of session {session_id} started failing: {}",
                    observed.describe_for_runner(runner)
                );
                failures.insert(session_id.to_string(), observed);
                line
            }
            Some(known) if known.code != observed.code => {
                let line = format!(
                    "[{PREFRONTAL_MODULE_ID}] {runner} reads of session {session_id} now fail with another code (was {}): {}",
                    known.code.as_deref().unwrap_or("none"),
                    observed.describe_for_runner(runner)
                );
                known.code = observed.code;
                known.class = observed.class;
                known.verdict = observed.verdict;
                known.hold_logged = false;
                line
            }
            Some(known) => {
                known.class = observed.class;
                known.verdict = observed.verdict;
                return None;
            }
        };
        eprintln!("{line}");
        Some(line)
    }

    /// A matured unreadable clock on a session whose Broca reads fail with a permanent
    /// refusal (`session_read_refusal`). That refusal is a Broca fault, not a sign that the
    /// worker or its provider died, so while the worker shows activity or a commit made
    /// after the reads began failing, the session is held instead of failed as unreadable,
    /// and the clock restarts so the evidence is checked again one deadline later. Once the
    /// newest evidence is older than `PROVIDER_HOSTLESS_HOLD_MS`, the task fails as
    /// `broca_history_unreachable`. `None` (no permanent refusal, or no evidence since the
    /// reads began failing) leaves the ordinary unreadable deadline in charge.
    pub async fn hold_live_session_with_permanent_broca_refusal(
        &self,
        ports: &dyn WorkPorts,
        session_id: &str,
        reason: &str,
        last_activity_ms: i64,
        now: i64,
    ) -> Option<()> {
        let failure = self
            .broca_read_failures
            .lock()
            .expect("broca read failures poisoned")
            .get(session_id)
            .filter(|failure| failure.verdict.is_some())
            .cloned()?;
        let branch_commit_ms = self
            .ctx
            .store
            .get_task_by_session(session_id)
            .ok()
            .flatten()
            .and_then(|task| crate::delivery_review::task_record_branch_commits(&task))
            .map(|commits| commits.tip_committed_at_ms);
        let newest_evidence = [Some(last_activity_ms), branch_commit_ms]
            .into_iter()
            .flatten()
            .filter(|at| *at > failure.since_ms)
            .max()?;
        if now - newest_evidence >= PROVIDER_HOSTLESS_HOLD_MS {
            let message = format!(
                "broca_history_unreachable: the runner permanently refused to read this session ({}) while its worker kept working; the worker's last activity or commit was more than 4 hours ago, so core stopped holding it. This is a runner read fault, not a worker failure: the task branch holds the work the worker committed.",
                failure.describe()
            );
            self.terminalize_session(
                ports,
                session_id,
                TaskTransitionEvent::SessionError,
                "broca_history_unreachable",
                Some(message),
            )
            .await;
            return Some(());
        }
        {
            let mut candidacy = crate::session_lock!(self.candidacy, Candidacy);
            if let Some(state) = candidacy.get_mut(session_id) {
                if reason == "provider_unreadable" {
                    state.first_read_error_ms = Some(now);
                } else {
                    state.gate_read_error_since = Some(now);
                }
            }
        }
        let mut failures = self
            .broca_read_failures
            .lock()
            .expect("broca read failures poisoned");
        if let Some(known) = failures
            .get_mut(session_id)
            .filter(|known| !known.hold_logged)
        {
            known.hold_logged = true;
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] session {session_id}: the runner refuses its reads permanently ({}) but the worker produced activity or a commit at {newest_evidence}, after reads began failing at {}; holding it as a live session with a runner read fault instead of failing it as {reason}",
                known.describe(),
                known.since_ms
            );
        }
        Some(())
    }

    /// Restart a matured unreadable clock when the worker demonstrably kept working after reads
    /// began failing: session activity streamed in after the anchor (the host event stream can
    /// stay connected while status or transcript reads through the owner provider fail), or the
    /// task branch gained a commit after the anchor. The clock restarts from the newest such
    /// proof, so a worker that later goes quiet is still failed one full deadline after it.
    pub fn restart_unreadable_clock_on_worker_evidence(
        &self,
        session_id: &str,
        reason: &str,
        anchor: i64,
        last_activity_ms: i64,
    ) -> bool {
        let branch_commit_ms = self
            .ctx
            .store
            .get_task_by_session(session_id)
            .ok()
            .flatten()
            .and_then(|task| crate::delivery_review::task_record_branch_commits(&task))
            .map(|commits| commits.tip_committed_at_ms);
        let Some(evidence_ms) = [Some(last_activity_ms), branch_commit_ms]
            .into_iter()
            .flatten()
            .filter(|at| *at > anchor)
            .max()
        else {
            return false;
        };
        let mut candidacy = crate::session_lock!(self.candidacy, Candidacy);
        let Some(state) = candidacy.get_mut(session_id) else {
            return false;
        };
        if reason == "provider_unreadable" {
            state.first_read_error_ms = Some(evidence_ms);
        } else {
            state.gate_read_error_since = Some(evidence_ms);
        }
        drop(candidacy);
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] {reason} clock restarted for session {session_id}: the worker produced activity or a commit at {evidence_ms}, after reads began failing at {anchor}"
        );
        true
    }

    /// A reboot or panic during the run makes an interruption unsafe to retry without
    /// parent inspection; other interruptions fail and wake the parent. Deleted sessions
    /// also end their child tasks. A crashed session fails only after checking for delivered
    /// output and confirming with the host that the session is gone.
    pub async fn route_terminal_status(
        &self,
        ports: Arc<dyn WorkPorts>,
        session_id: &str,
        provider_id: &str,
        kind: TerminalKind,
    ) {
        if self.worker_session_is_paused(session_id) {
            return;
        }
        match kind {
            TerminalKind::Interrupted => {
                if let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) {
                    let now = now_ms();
                    if let Some((at, evidence)) = self.worker_host_crash_evidence(&task, now) {
                        let state = parse_llm_runner_run_state(&task);
                        self.park_host_crash_worker(
                            &task,
                            state.status_run_id().unwrap_or("host-run"),
                            at,
                            &evidence,
                            now,
                        )
                        .await;
                        return;
                    }
                }
                self.terminalize_session(
                    ports.as_ref(),
                    session_id,
                    TaskTransitionEvent::HostInterrupted,
                    "host_interrupted",
                    Some("the host reported the session was interrupted".to_string()),
                )
                .await;
            }
            TerminalKind::Deleted => {
                // A host status of Deleted is ALSO a deletion-cascade trigger (distinct from the
                // ingest SessionDeleted event: e.g. observed via a poll). Make it crash-durable the
                // same way: record a tombstone FIRST, and: exactly like the ingest path; if THAT
                // write fails, do NOT cascade. Cascading without a surviving tombstone means a crash
                // mid-cascade leaves NO redrive source → a detached child of the deleted session
                // strands forever. Skipping lets the NEXT poll/event retry the whole crash-durable
                // sequence. On a durable tombstone, run the cascade and clear ONLY on durable success.
                if self
                    .ctx
                    .store
                    .record_session_deleted_tombstone(session_id, now_ms())
                    .is_err()
                {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: failed to record session.deleted tombstone for {session_id} (status path): skipping cascade (a later poll retries)");
                } else if self
                    .handle_session_deleted(ports.as_ref(), session_id)
                    .await
                {
                    let _ = self.ctx.store.clear_session_deleted_tombstone(session_id);
                }
            }
            TerminalKind::Crashed => {
                // AWAIT the permit (not try_acquire) so a saturated gate semaphore does not
                // silently DROP the crash event (which would leave the task `running` until the
                // next ~30s sweep). route_terminal_status already runs inside a spawned task, so
                // awaiting here is safe (it blocks only this crash-handling task, not the sweep).
                let Ok(permit) = Arc::clone(&self.gate_semaphore).acquire_owned().await else {
                    return;
                };
                let in_flight = self.gate_eval_in_flight();
                let res = self
                    .run_gate_eval(
                        ports.as_ref(),
                        session_id,
                        provider_id,
                        CandidateReason::SessionGone,
                    )
                    .await;
                if matches!(&res, Ok(Some(r)) if r.decision == CompletionDecision::WaitNoOutput) {
                    match self
                        .confirm_session_gone(ports.as_ref(), session_id, provider_id)
                        .await
                    {
                        SessionGoneConfirm::Gone => {
                            self.fail_crashed(ports.as_ref(), session_id).await
                        }
                        SessionGoneConfirm::StillExists => self.reset_missed_polls(session_id),
                        SessionGoneConfirm::Unconfirmed => {}
                    }
                }
                drop(in_flight);
                drop(permit);
            }
        }
    }

    /// Poll ONE session's host status and update its candidacy (the per-session body of the
    /// concurrent sweep). A gone session (absent ≥ ABSENT_SWEEPS_BEFORE_CHECK) spawns the
    /// crash check under the gate semaphore.
    ///
    /// Broca recovery runs nested beneath this frame. Its large child futures are built through
    /// heap_future so the frame does not reserve a stack slot sized like each of them.
    pub async fn poll_one_session(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        session_id: &str,
        provider_id: &str,
    ) {
        // Status targets come from the store-derived working set. Recreate only the candidacy
        // overlay if an event/restart gap removed it; absence from that map is never a membership
        // decision.
        if heap_future(|| self.handle_session_open_refusal(ports.as_ref(), session_id, provider_id))
            .await
        {
            return;
        }
        ports.bootstrap_running_candidacy(session_id);
        let now = now_ms();
        // Host-channel open errors anchor OpenCode's unreadable clock below. Broca's
        // read boundary separately distinguishes a down module from a session refusal.
        // The substrate task row read for the status call, kept for the parked-run bookkeeping
        // below (the wait anchor lives in the row's progress_json).
        let mut substrate_task: Option<Arc<crate::task_lifecycle::worker_read::WorkerReading>> =
            None;
        // What Broca said, verbatim, so a parent notice can quote it.
        let mut substrate_snapshot: Option<LlmRunnerStatusSnapshot> = None;
        let status = if is_substrate_owner(provider_id).is_some() {
            match self.worker_reads.by_session(&self.ctx.store, session_id) {
                Ok(Some(task)) => {
                    Box::pin(self.reconcile_mason_account_pause(ports.as_ref(), &task, now)).await;
                    self.ensure_running_substrate_subscription(ports.as_ref(), session_id, &task);
                    if heap_future(|| {
                        self.drive_pending_broca_context_revival(
                            ports.as_ref(),
                            &task,
                            provider_id,
                            now,
                        )
                    })
                    .await
                    {
                        return;
                    }
                    // Run events drive lifecycle reads. Quiet sessions also get a
                    // bounded lost-event probe. Held sends and owner-paused workers
                    // still poll for release; failed status reads retry until success.
                    let session_ref = crate::bus::broca_run_events::worker_session_ref(
                        &task.worker_placement(),
                        &task_project_root(&self.ctx.project_root, &task),
                        session_id,
                    );
                    self.ctx
                        .broca_run_events
                        .note_worker(&session_ref, session_id, provider_id);
                    let run_state = &task.state;
                    self.ctx
                        .broca_run_events
                        .note_worker_run(&session_ref, run_state.status_run_id());
                    // A session whose last status read failed is never quiet: run events only
                    // ask for a read when a run ends, pauses, consumes a steer or starts without
                    // core knowing it, so a worker
                    // busy in one long run would otherwise never be read again, and the failed
                    // read's unreadable clock would run out although the worker is fine. Reading
                    // on every sweep lets the first successful read clear that clock.
                    let read_failing = crate::session_lock!(self.candidacy, Candidacy)
                        .get(session_id)
                        .is_some_and(|c| c.first_read_error_ms.is_some());
                    // Broca never resumes a run it paused on auth: core re-sends the send that
                    // started the run, on a backoff, and Broca publishes no event when that
                    // re-send falls due. Only a status read
                    // reaches observe_substrate_wait, which makes that re-send, so a due
                    // re-send keeps the sweep cadence instead of waiting for the quiet probe.
                    let auth_resend_due =
                        substrate_wait_for_run(&task, &task.state).is_some_and(|wait| {
                            wait.on == WaitingOn::AuthRequired && self.auth_resend_due(&wait, now)
                        });
                    let quiet = run_state.held_sends.is_empty()
                        && !self.worker_is_paused(&task.background_task_id)
                        && !read_failing
                        && !self.runner_outage_for_task(&task)
                        && !auth_resend_due;
                    if !self
                        .ctx
                        .broca_run_events
                        .worker_status_due(&session_ref, quiet)
                    {
                        return;
                    }
                    let status = match heap_future(|| {
                        crate::bus::broca_run_events::read_as(
                            crate::bus::broca_run_events::read_caller().unwrap_or("worker_sweep"),
                            Box::pin(self.llm_runner_status_snapshot_with_poll(
                                ports.as_ref(),
                                &task,
                                session_id,
                                Some(now),
                            )),
                        )
                    })
                    .await
                    {
                        Ok(Some((status, snapshot))) => {
                            substrate_snapshot = Some(snapshot);
                            Ok(Some(status))
                        }
                        Ok(None) => Ok(None),
                        Err(error) => Err(error),
                    };
                    substrate_task = self
                        .worker_reads
                        .by_id(&self.ctx.store, &task.background_task_id)
                        .ok()
                        .flatten()
                        .or(Some(task));
                    status
                }
                Ok(None) => Ok(None),
                Err(e) => Err(ManagerOpError::store(e.to_string())),
            }
        } else {
            return;
        };
        if self.runner_outage_for_session(session_id) {
            if let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) {
                self.drain_one_runner_outage(ports.as_ref(), &task.background_task_id, now)
                    .await;
            }
            return;
        }
        if let (Some(task), Some(snapshot)) = (substrate_task.as_ref(), substrate_snapshot.as_ref())
        {
            // Queued sends and pending steers can make core report an ended run
            // as active while their delivery is checked. Inspect Broca's raw run
            // state and session ownership before trusting core's mapped status.
            // A snapshot without a run id can't name another run, so only an
            // ended one is checked.
            if (crate::llm_runner_consumer::run_state_has_ended(snapshot.state)
                || (snapshot.run_id.is_some() && !snapshot.matches_current_run(&task.state)))
                && Box::pin(self.broca_terminal_recovery_task(task, snapshot))
                    .await
                    .is_none()
            {
                return;
            }
            if !snapshot.matches_current_run(&task.state) {
                // A send can advance the run after the status reader releases its lock.
                // Do not associate that newer row with the older snapshot's pause.
                return;
            }
            if self.worker_is_paused(&task.background_task_id) {
                if snapshot.state == Some(LlmRunnerLineageRunState::Completed) {
                    heap_future(|| {
                        Box::pin(self.try_complete_owner_paused_run(
                            ports.as_ref(),
                            task,
                            session_id,
                            now,
                        ))
                    })
                    .await;
                }
                return;
            }
        } else if self.worker_session_is_paused(session_id) {
            // A missing or unreadable status cannot end an owner hold.
            return;
        }
        if heap_future(|| self.handle_session_open_refusal(ports.as_ref(), session_id, provider_id))
            .await
        {
            return;
        }
        // A turn stopped by a withdrawn model catalog is held before its undelivered steers
        // are looked at, because its continuation goes out first.
        if let (Some(task), Some(snapshot), true) = (
            substrate_task.as_ref(),
            substrate_snapshot.as_ref(),
            self.catalog_policy.get().is_some(),
        ) {
            if task.task_state.as_deref() == Some("running")
                && !task.state.abort_initiated
                && heap_future(|| {
                    self.settle_catalog_stop(ports.as_ref(), task, session_id, snapshot)
                })
                .await
            {
                return;
            }
        }
        // Dispatch held messages before evaluating whether the previous run completed.
        if let (Some(task), Ok(Some(s))) = (substrate_task.as_ref(), status.as_ref()) {
            if !s.is_waiting() {
                if heap_future(|| {
                    self.observe_substrate_wait(
                        ports.as_ref(),
                        task,
                        session_id,
                        *s,
                        substrate_snapshot.as_ref(),
                        now,
                    )
                })
                .await
                {
                    return;
                }
                // Pending steers hold completion, not new work behind a cleared auth
                // pause. Release that work when Broca itself reports this run active;
                // a terminal run mapped active for reconciliation still waits below.
                if substrate_snapshot.as_ref().is_some_and(|snapshot| {
                    snapshot.state == Some(LlmRunnerLineageRunState::Active)
                }) && heap_future(|| self.flush_held_broca_sends(ports.as_ref(), task, *s, now))
                    .await
                {
                    return;
                }
            }
            let state = &task.state;
            let completed = substrate_snapshot.as_ref().is_some_and(|snapshot| {
                snapshot.state == Some(LlmRunnerLineageRunState::Completed)
            });
            if completed && !state.pending_steers.is_empty() && !state.holds_completed_run() {
                // A completed event must use the same read-only steer follow as
                // terminal recovery, not replay an old admission into a new turn.
                // A steer whose delivery still cannot be confirmed after that follow
                // holds completion and opens a stall episode that names it.
                heap_future(|| {
                    Box::pin(self.worker_liveness_apply_broca_terminal(
                        ports.as_ref(),
                        task,
                        substrate_snapshot.as_ref().unwrap(),
                        now,
                        true,
                    ))
                })
                .await;
                return;
            }
            let pending: std::collections::BTreeMap<_, _> = state
                .pending_steers
                .iter()
                .filter(|(id, pending)| {
                    !completed
                        || (!state.unknown_send_ids.contains(*id)
                            && !pending.request["send_id"]
                                .as_str()
                                .is_some_and(|send| state.unknown_send_ids.contains(send)))
                })
                .map(|(id, pending)| (id.clone(), pending.clone()))
                .collect();
            if !pending.is_empty()
                && substrate_snapshot.as_ref().is_some_and(|snapshot| {
                    snapshot.state == Some(LlmRunnerLineageRunState::Unknown)
                })
            {
                // A lost/unnameable run is not an hours-long live admission. Preserve its
                // existing Broca terminal path instead of hiding it behind the steer wait.
                if !self
                    .handle_broca_terminal_status(
                        ports.as_ref(),
                        task,
                        session_id,
                        provider_id,
                        substrate_snapshot.as_ref().unwrap(),
                        now,
                    )
                    .await
                {
                    heap_future(|| {
                        self.route_terminal_status(
                            ports.clone(),
                            session_id,
                            provider_id,
                            TerminalKind::Interrupted,
                        )
                    })
                    .await;
                }
                return;
            }
            if !pending.is_empty() && !s.is_waiting() {
                // The same logical effect owns both admission and any next-turn fallback.
                // Its executor checks the originating run, not a newer session's active pointer.
                for effect_id in pending.keys() {
                    if let (Some(steer_run), Some(snapshot)) = (
                        pending[effect_id].run_id.as_deref(),
                        substrate_snapshot.as_ref(),
                    ) {
                        if !pending[effect_id].replaying
                            && Some(steer_run) == task.state.status_run_id()
                            && !crate::llm_runner_consumer::run_state_has_ended(snapshot.state)
                        {
                            continue;
                        }
                    }
                    heap_future(|| {
                        self.eager_dispatch_intent(ports.as_ref(), effect_id, provider_id)
                    })
                    .await;
                }
                if let Ok(Some(current)) = self
                    .worker_reads
                    .by_id(&self.ctx.store, &task.background_task_id)
                {
                    let observation = BrocaStallObservation::from_status(
                        &current,
                        *s,
                        substrate_snapshot.as_ref(),
                        now,
                    );
                    heap_future(|| {
                        self.observe_broca_episode(ports.as_ref(), &current, observation, now)
                    })
                    .await;
                }
                return;
            }
            if let Some(snapshot) = substrate_snapshot.as_ref() {
                if let Some(undelivered) = snapshot.undelivered_steers.as_ref().filter(|ids| {
                    ids.iter()
                        .any(|id| !completed || !state.unknown_send_ids.contains(id))
                }) {
                    // Older core processes settled steer admission receipts immediately.
                    // Rebuild pending-steer records from retained payloads so recovery
                    // can combine the instructions into one ordered opening message.
                    let lock = crate::llm_runner_consumer::task_run_state_lock(
                        &self.llm_runner_task_locks,
                        &task.background_task_id,
                    )
                    .await;
                    let guard = lock.lock().await;
                    let Ok(Some(fresh)) = self
                        .worker_reads
                        .by_id(&self.ctx.store, &task.background_task_id)
                    else {
                        return;
                    };
                    let task = &fresh;
                    let mut state = task.state.clone();
                    if !snapshot.matches_current_run(&state) || !state.pending_steers.is_empty() {
                        return;
                    }
                    let mut recovered = Vec::new();
                    for original_id in undelivered {
                        if state.completed_steers.contains(original_id)
                            || state.unknown_send_ids.contains(original_id)
                        {
                            continue;
                        }
                        let original = self.ctx.store.get_intent(original_id).ok().flatten();
                        let Some(original) = original.filter(|intent| {
                            intent.task_id.as_deref() == Some(task.background_task_id.as_str())
                                && intent.target_session.as_deref() == Some(session_id)
                        }) else {
                            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: undelivered Broca steer {original_id} has no local payload; holding completion");
                            continue;
                        };
                        // The ended-run steer follow already asked Broca about this steer, heard it
                        // never landed, and recorded it for the owner's completion notice. Broca's
                        // run.status keeps listing it as undelivered, but it is settled: reviving it
                        // would start the very turn the owner is told did not happen.
                        if original.status == EffectStatus::Terminal
                            && original.error_code.as_deref()
                                == Some(crate::llm_runner_consumer::STEER_NOT_DELIVERED)
                        {
                            continue;
                        }
                        let Ok(mut payload) = serde_json::from_str::<Value>(&original.payload_json)
                        else {
                            continue;
                        };
                        let request = state
                            .send_requests
                            .get(original_id)
                            .map(|send| send.request.as_ref().clone())
                            .or_else(|| {
                                crate::llm_runner_consumer::inherited_send_request(
                                    session_id,
                                    original_id,
                                    payload.clone(),
                                )
                                .ok()
                            });
                        let Some(request) = request else {
                            continue;
                        };
                        state.pending_steers.insert(
                            original_id.clone(),
                            crate::llm_runner_consumer::PendingSteer {
                                request,
                                run_id: state.status_run_id().map(str::to_owned),
                                sent_at_ms: Some(original.created_at),
                                ..Default::default()
                            },
                        );
                        if let Some(object) = payload.as_object_mut() {
                            object.remove(crate::llm_runner_consumer::SEND_DELIVERY_REQUEST_KEY);
                        }
                        payload["revive_undelivered_steers"] = json!(true);
                        recovered.push((original_id.clone(), payload));
                    }
                    if !recovered.is_empty() {
                        if self
                            .ctx
                            .store
                            .set_task_substrate_run_json(
                                &task.background_task_id,
                                serde_json::to_string(&state).ok().as_deref(),
                                now,
                            )
                            .is_err()
                        {
                            return;
                        }
                        drop(guard);
                        let (original_id, payload) = recovered.remove(0);
                        let input = EffectDispatchInput {
                            effect_id: format!("broca-undelivered-steer-{original_id}"),
                            task_id: Some(task.background_task_id.clone()),
                            effect_type: "prompt_session".into(),
                            target_session: Some(session_id.to_string()),
                            owner_provider: provider_id.to_string(),
                            transport: Some("in_process".into()),
                            payload,
                            reconcile_deadline: None,
                        };
                        let _ = heap_future(|| ports.dispatch_effect(provider_id, input)).await;
                    }
                    return;
                }
            }
            if !matches!(s, CanonicalStatus::Waiting { .. })
                && heap_future(|| self.flush_held_broca_sends(ports.as_ref(), task, *s, now)).await
            {
                return;
            }
        }
        // a host TERMINAL status (the host says the session ended) must be ACTED ON,
        // not just stored: else the task strands forever.
        if let Ok(Some(CanonicalStatus::Terminal { kind })) = status {
            // A Broca run that ended without a clean finish gets a Broca-specific path first: a
            // run Broca interrupted (its restart seals every in-flight run that way) is resumed
            // rather than failed, and a cancelled or unnameable run fails with Broca's own words.
            if let (Some(task), Some(snapshot)) =
                (substrate_task.as_ref(), substrate_snapshot.as_ref())
            {
                if self
                    .handle_broca_terminal_status(
                        ports.as_ref(),
                        task,
                        session_id,
                        provider_id,
                        snapshot,
                        now,
                    )
                    .await
                {
                    return;
                }
            }
            heap_future(|| {
                self.route_terminal_status(ports.clone(), session_id, provider_id, kind)
            })
            .await;
            // A run that ended in error leaves a still-running task when the gate found partial
            // output (the stall ladder then nudges it): the parent hears that the run errored.
            if let (TerminalKind::Crashed, Some(task), Some(snapshot)) =
                (kind, substrate_task.as_ref(), substrate_snapshot.as_ref())
            {
                heap_future(|| {
                    self.observe_broca_episode(
                        ports.as_ref(),
                        task,
                        Some(BrocaStallObservation::run_error(task, snapshot)),
                        now,
                    )
                })
                .await;
            }
            return;
        }
        // A parked substrate run is neither progressing nor finished. Track or clear its wait,
        // tell the parent once when a person is needed,
        // and give up by name once the wait outlives its bound. A parked status never reaches the
        // activity bump below (it is not `is_active`), so it cannot keep the task looking busy.
        if let (Some(task), Ok(Some(s))) = (substrate_task.as_ref(), status.as_ref()) {
            heap_future(|| self.observe_broca_resume_progress(task, *s, now)).await;
            if heap_future(|| {
                self.observe_substrate_wait(
                    ports.as_ref(),
                    task,
                    session_id,
                    *s,
                    substrate_snapshot.as_ref(),
                    now,
                )
            })
            .await
            {
                return;
            }
            if self
                .worker_reads
                .by_id(&self.ctx.store, &task.background_task_id)
                .ok()
                .flatten()
                .is_some_and(|fresh| {
                    auth_recovery_replaced_run(&self.worker_reads.run_state(task), &fresh.state)
                })
            {
                // Legacy auth recovery replaced the observed paused run. Its old
                // snapshot must not reopen the wait or stall on this poll.
                return;
            }
            // The stall episode runs after the wait record so an auth pause can adopt the wait
            // notice it just sent instead of sending a second one.
            // The wait anchor was just persisted; use it rather than the pre-poll row.
            let current = self
                .worker_reads
                .by_id(&self.ctx.store, &task.background_task_id)
                .ok()
                .flatten();
            let observation = BrocaStallObservation::from_status(
                current.as_ref().unwrap_or(task),
                *s,
                substrate_snapshot.as_ref(),
                now,
            );
            heap_future(|| self.observe_broca_episode(ports.as_ref(), task, observation, now))
                .await;
            self.note_broca_run_digest(task, *s, substrate_snapshot.as_ref(), now);
        }

        // REVALIDATE the awaiting-parent cache from the AUTHORITY (the ask store), not just the
        // event stream: the flag is set inside a gate eval and cleared on an activity/active
        // EVENT, but if the parent's answer is delivered while live events are missed, the flag
        // would keep the session out of candidacy forever (a deadlock). The poll re-reads the
        // ask store and clears the flag when no active ask remains, so an answered child re-gates
        // even with no activity event. (Only when the flag is set: the read is otherwise free.)
        let cached_awaiting = crate::session_lock!(self.candidacy, Candidacy)
            .get(session_id)
            .is_some_and(|c| c.awaiting_parent);
        if cached_awaiting
            && matches!(
                self.session_awaiting_parent(session_id),
                AwaitingCheck::NotAwaiting
            )
        {
            if let Some(c) = crate::session_lock!(self.candidacy, Candidacy).get_mut(session_id) {
                c.awaiting_parent = false;
            }
        }

        let mut gone_candidate = false;
        {
            let mut map = crate::session_lock!(self.candidacy, Candidacy);
            let Some(c) = map.get_mut(session_id) else {
                return;
            };
            match status {
                Ok(Some(s)) => {
                    c.absent_sweeps = 0;
                    c.first_read_error_ms = None; // a successful STATUS read clears the PROVIDER-unreadable anchor
                                                  // NOTE: a successful status poll must NOT clear gate_read_error_since or the
                                                  // gate_read_error soft-gate; those track TRANSCRIPT/TODO readability, which
                                                  // can fail while status succeeds. Only a successful GATE read clears them (in
                                                  // run_gate_eval). Clearing those fields on a status success would let a
                                                  // status-ok-but-transcript-fail session re-gate every tick and never escalate.
                    self.clear_broca_read_failure_if_readable(session_id, c);
                    c.last_status = s;
                    if s.is_active() {
                        // BUMP the completion generation (the stale-decision guard): the poll-path
                        // TWIN of apply_event_to_candidacy's active-status bump. A resume observed ONLY
                        // via the status POLL (live events missed) must invalidate any in-flight gate
                        // decision: without this, a gate that started on idle@N, read a stale
                        // transcript, then had the session resume→re-idle (epoch still N via the poll)
                        // would claim_completion on the OLD transcript and finalize/abort live work.
                        c.completion_epoch = c.completion_epoch.wrapping_add(1);
                        c.awaiting_parent = false; // active poll = resumed → clear the cache too
                        c.last_activity_ms = now; // busy-bump (a busy session counts as active)
                        c.has_observed_activity = true;
                        // A new turn may unblock completion without changing the stored hold inputs.
                        c.held_gate = None;
                        // A poll observing Active means the session RESUMED: clear any
                        // soft-gate so the fast tick re-evaluates it (the gate's set-once
                        // soft-gate is otherwise only cleared by an activity/turn EVENT, but
                        // a resume seen via the status POLL emits no such event, so without
                        // this a resumed task stays soft-gated and is terminalized as stalled
                        // or locked out of gating forever).
                        if c.soft_gate_since.is_some() {
                            c.soft_gate_since = None;
                            c.soft_gate_reason = None;
                            c.reset_stall_nudges();
                        }
                    }
                }
                Ok(None) => {
                    c.absent_sweeps = c.absent_sweeps.saturating_add(1);
                    c.first_read_error_ms = None; // a successful read (absent IS a read) clears it
                    self.clear_broca_read_failure_if_readable(session_id, c);
                    if c.absent_sweeps >= ABSENT_SWEEPS_BEFORE_CHECK && !c.gate_in_flight {
                        gone_candidate = true;
                    }
                }
                // READ ERROR (provider unreadable): anchor the first one so a bounded escalation
                // can eventually terminalize the task if the provider stays unreadable (else a
                // running task strands forever holding its slot). Leave the other counters.
                Err(_) => {
                    c.first_read_error_ms.get_or_insert(now);
                }
            }
        }
        // Liveness emitter: hook the busy<->idle edge observed by the status poll.
        // The ordered intake forwards every observation to the KV writer.
        if let Ok(Some(ref s)) = status {
            // A parked run still owns its session; the liveness feed keeps showing it as held
            // rather than idle (the task lifecycle alone treats it as not progressing).
            let state = if s.is_active() || s.is_waiting() {
                SessionLivenessState::Active
            } else {
                SessionLivenessState::Idle
            };
            self.emit_session_liveness_transition(
                ports.as_ref(),
                session_id,
                state,
                now,
                SessionLivenessMetadata::ManagedTask,
            );
        }
        if gone_candidate {
            // A gone session is evaluated by the gate (fresh read → completes-or-not). The
            // CRASH path is narrow: a gone session is only crash-failed when it produced NO
            // valid output (WaitNoOutput) AND a session-exists confirm says it is truly gone
            // (a session absent from the status map but still existing is a transient status
            // blip: reset the missed-poll counter and wait, never crash). A gone session
            // WITH output is NOT a crash: it completes (or soft-gates) via the normal gate.
            // AWAIT the gate permit inside a SPAWNED task (not try_acquire here): a saturated gate
            // semaphore must not SILENTLY DROP the crash check (the session would stay un-crash-
            // failed until a later sweep re-trips the gone streak: delayed terminalization under
            // permit pressure). Spawning first lets THIS poll task return + release its status-poll
            // permit while the crash check waits for a gate permit, matching route_terminal_status's
            // Crashed branch (whose comment already records the prior silent-drop bug). gate_in_flight
            // is bumped INSIDE the spawned task after the permit is acquired so the health counter
            // matches actual in-flight evals.
            {
                let rt = Arc::clone(self);
                let rt_ports = ports.clone();
                let sid = session_id.to_string();
                let pid = provider_id.to_string();
                tokio::spawn(heap_future(move || async move {
                    let Ok(permit) = Arc::clone(&rt.gate_semaphore).acquire_owned().await else {
                        return;
                    };
                    let _permit = permit;
                    let _in_flight = rt.gate_eval_in_flight();
                    let res = rt
                        .run_gate_eval(rt_ports.as_ref(), &sid, &pid, CandidateReason::SessionGone)
                        .await;
                    // Crash-fail ONLY on no-output (not WaitMissingStop / WaitIncompleteTodos
                    //; those have output and are handled by the gate/stall ladder).
                    if matches!(&res, Ok(Some(r)) if r.decision == CompletionDecision::WaitNoOutput)
                    {
                        match rt.confirm_session_gone(rt_ports.as_ref(), &sid, &pid).await {
                            SessionGoneConfirm::Gone => {
                                rt.fail_crashed(rt_ports.as_ref(), &sid).await
                            }
                            SessionGoneConfirm::StillExists => rt.reset_missed_polls(&sid),
                            // Could not confirm (read error): leave it for the next sweep.
                            SessionGoneConfirm::Unconfirmed => {}
                        }
                    } else if matches!(&res, Ok(Some(_))) {
                        // A DECISIVE non-crash gate result (output present but not done, or it
                        // completed): RESET the missed-poll counter so the gate is NOT re-spawned
                        // every ~30s sweep (it would otherwise re-trip the >= ABSENT_SWEEPS_BEFORE_CHECK
                        // gate until the stall ladder terminalizes ~10min later). The stall ladder
                        // now owns this soft-gated session; re-arming needs a fresh absence streak.
                        rt.reset_missed_polls(&sid);
                    }
                }));
            }
        }
    }

    /// A known wait forces a live read before prompting or trusting cached progress. Plain pauses
    /// are re-observed from the runner after a core restart; they need no durable anchor.
    pub(crate) fn has_substrate_wait(&self, task: &ManagerTaskRecord) -> bool {
        if substrate_wait_state(task.progress_json.as_deref()).is_some() {
            return true;
        }
        let paused_run = self
            .transient_substrate_waits
            .lock()
            .unwrap()
            .get(&task.background_task_id)
            .map(|wait| wait.run_id.clone());
        paused_run
            .is_some_and(|run| run.as_deref() == self.worker_reads.run_state(task).current_run_id())
    }

    fn auth_resend_due(&self, wait: &SubstrateWaitState, now: i64) -> bool {
        substrate_auth_resend_due(wait, &self.awake, self.supply_changed_at(), now)
    }

    /// Track the latest status of a parked run. Durable waits retain their clocks and notices
    /// across restarts; a held call or runner-owned wait only needs to be remembered in process.
    /// Returns true when this call terminalized the task.
    pub async fn observe_substrate_wait(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        status: CanonicalStatus,
        snapshot: Option<&LlmRunnerStatusSnapshot>,
        now: i64,
    ) -> bool {
        if self
            .handle_session_open_refusal(
                ports,
                session_id,
                task.owner_provider_id.as_deref().unwrap_or_default(),
            )
            .await
        {
            return true;
        }
        let run_id = self
            .worker_reads
            .run_state(task)
            .current_run_id()
            .map(str::to_owned);
        let fresh = self
            .worker_reads
            .by_id(&self.ctx.store, &task.background_task_id)
            .ok()
            .flatten();
        if fresh.as_ref().is_some_and(|fresh| {
            fresh.task_state.as_deref() != Some("running")
                || fresh.state.current_run_id() != run_id.as_deref()
        }) {
            return false;
        }
        let progress = fresh
            .as_ref()
            .map_or(task.progress_json.as_deref(), |fresh| {
                fresh.progress_json.as_deref()
            });
        let recorded = substrate_wait_state(progress);
        let parked_on = match status {
            CanonicalStatus::Waiting { on } => Some(on),
            _ => None,
        };
        let plain_pause = parked_on == Some(WaitingOn::Paused)
            && match snapshot {
                Some(snapshot) => !paused_with_auth_evidence(snapshot, now),
                None => !recorded.as_ref().is_some_and(|wait| {
                    wait.run_id == run_id && wait.on == WaitingOn::Paused && wait.auth.is_some()
                }),
            };
        let previous_pause = {
            let mut waits = self.transient_substrate_waits.lock().unwrap();
            if plain_pause {
                if !waits
                    .get(&task.background_task_id)
                    .is_some_and(|wait| wait.run_id == run_id)
                {
                    waits.insert(
                        task.background_task_id.clone(),
                        TransientSubstrateWait {
                            run_id: run_id.clone(),
                            since: now,
                        },
                    );
                }
                None
            } else {
                waits.remove(&task.background_task_id)
            }
        };
        let Some(on) = parked_on.filter(|_| !plain_pause) else {
            if let Some(recorded) = recorded {
                // A long wait for a sign-in gave the worker's slot back. No limit is asked
                // here, because the run is already working again.
                if !status.is_terminal() {
                    self.acquire_slot_for_recovery(&task.background_task_id);
                }
                // An auth wait that was being resumed by re-sends is remembered for a while: a
                // re-send can let the run go active for a moment and then pause again on the
                // same bad credential, and that pause must carry on with the same backoff
                // instead of starting over.
                let same_run = recorded.run_id == run_id;
                let remembered = (same_run
                    && recorded.on == WaitingOn::AuthRequired
                    && recorded.resend_attempts > 0)
                    .then_some((&recorded, now));
                if self.persist_substrate_wait_records(
                    &task.background_task_id,
                    None,
                    remembered,
                    now,
                ) && same_run
                    && !plain_pause
                {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] Broca run for task {} is no longer waiting on {} (parked {}ms); it resumed without a restart",
                        task.background_task_id,
                        recorded.on.as_str(),
                        now.saturating_sub(recorded.since)
                    );
                }
            }
            if let Some(pause) = previous_pause.filter(|pause| pause.run_id == run_id) {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] Broca run for task {} is no longer waiting on paused (parked {}ms); it resumed without a restart",
                    task.background_task_id,
                    now.saturating_sub(pause.since)
                );
            }
            return false;
        };
        let recorded = recorded.filter(|wait| wait.run_id == run_id);
        let resumed = substrate_wait_resumed_state(progress)
            .filter(|(previous, resumed_at)| {
                previous.on == on
                    && previous.run_id == run_id
                    && now.saturating_sub(*resumed_at) < SUBSTRATE_AUTH_REPAUSE_WINDOW_MS
            })
            .map(|(previous, _)| previous);
        let mut state = match recorded {
            Some(recorded) if recorded.on == on => recorded,
            // Paused again soon after a re-send let the run go: the earlier wait continues.
            None if resumed.is_some() => {
                let previous = resumed.expect("checked above");
                if !self.persist_substrate_wait(&task.background_task_id, Some(&previous), now) {
                    return false;
                }
                previous
            }
            // First sighting, or the run moved from one wait to another: the clock starts now.
            _ => {
                let provider = task_model_provider(task);
                let fresh = SubstrateWaitState {
                    on,
                    run_id: run_id.clone(),
                    since: now,
                    provider,
                    auth: snapshot.and_then(|snapshot| snapshot.auth.clone()),
                    parent_notified_at: None,
                    resend_attempts: 0,
                    last_resend_at: None,
                };
                // The anchor is durable BEFORE any notice so the notice's effect id (derived from
                // `since`) is stable across polls; a lost write retries on the next poll.
                if !self.persist_substrate_wait(&task.background_task_id, Some(&fresh), now) {
                    return false;
                }
                fresh
            }
        };
        // A continuing pause can acquire new auth evidence after a producer
        // upgrade or lose it on a partial reply. Update identity without
        // restarting the backoff clock or duplicating the parent notice.
        if let Some(snapshot) = snapshot {
            if state.auth != snapshot.auth {
                state.auth = snapshot.auth.clone();
                if !self.persist_substrate_wait(&task.background_task_id, Some(&state), now) {
                    return false;
                }
            }
        }
        // A wait for a sign-in has no such end: a person may be away for days, and nothing is
        // lost while the run is paused.
        if on == WaitingOn::TransformUnavailable
            && now.saturating_sub(state.since) >= SUBSTRATE_TRANSFORM_UNAVAILABLE_BOUND_MS
        {
            return self
                .terminalize_session(
                    ports,
                    session_id,
                    TaskTransitionEvent::SessionError,
                    on.as_str(),
                    Some(transform_unavailable_failure_message()),
                )
                .await;
        }
        // Only an auth pause gets this notice: its text names the credential to fix. Every other
        // wait (a pause for another reason, a missing transform) is told to the parent by the
        // Broca stall episode, which quotes Broca's own reason and names the run.
        if on == WaitingOn::AuthRequired && state.parent_notified_at.is_none() {
            if self.send_substrate_wait_notice(ports, task, &state).await {
                state.parent_notified_at = Some(now);
                let _ = self.persist_substrate_wait(&task.background_task_id, Some(&state), now);
            }
        }
        // Broca never resumes a run it paused on auth by itself: the caller has to re-send the
        // paused run's own send. A revoked credential is often healthy again minutes later, so
        // retry on a widening backoff, and for as long as it takes. Other pause reasons are
        // left alone.
        if on == WaitingOn::AuthRequired {
            let run_state = self.worker_reads.run_state(task);
            let root = task_project_root(&self.ctx.project_root, task);
            if let Some(run) = run_id
                .as_deref()
                .filter(|run| run_state.send_for_run(&root, session_id, run).is_none())
            {
                if !run_state.auth_pause_recoveries.contains_key(run) {
                    let result =
                        match Box::pin(self.llm_runner_consumer_for_session(session_id)).await {
                            Ok(consumer) => {
                                self.llm_runner_effect_executor(consumer)
                                    .recover_unjournaled_auth_pause(session_id, run)
                                    .await
                            }
                            Err(error) => Err(error.message),
                        };
                    match result {
                        Ok(true) => {
                            let _ = self.persist_substrate_wait_records(&task.background_task_id, None, None, now);
                            let _ = self.persist_progress_key(&task.background_task_id, BROCA_EPISODE_KEY, None, now);
                        }
                        Ok(false) => {}
                        Err(error) => eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: legacy auth recovery for run {run} failed: {error}"),
                    }
                }
                return false;
            }
        }
        if on != WaitingOn::AuthRequired {
            return false;
        }
        let quick_resends_spent = state.resend_attempts >= SUBSTRATE_AUTH_QUICK_RESENDS;
        if self.auth_resend_due(&state, now) {
            // The re-send can start the run at once, so it needs the slot that a long wait
            // gave back. While none is free, the next poll tries again.
            if quick_resends_spent && !self.reserve_project_for_revival(task) {
                return false;
            }
            state.resend_attempts = state.resend_attempts.saturating_add(1);
            state.last_resend_at = Some(now);
            // The attempt is durable before the send, so a restart cannot re-send in a burst.
            if self.persist_substrate_wait(&task.background_task_id, Some(&state), now) {
                if let Err(error) = self
                    .resend_paused_substrate_send(ports, task, session_id)
                    .await
                {
                    if self
                        .handle_session_open_refusal(
                            ports,
                            session_id,
                            task.owner_provider_id.as_deref().unwrap_or_default(),
                        )
                        .await
                    {
                        return true;
                    }
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: could not re-send the auth-paused Broca send for task {} (attempt {}): {error}",
                        task.background_task_id, state.resend_attempts
                    );
                }
            }
        } else if quick_resends_spent
            && state
                .last_resend_at
                .is_none_or(|at| now.saturating_sub(at) >= AUTH_RESEND_MIN_GAP_MS)
        {
            // The last re-send had its minute to start the run. From here the wait can take
            // days, and other work of the project must be able to start meanwhile.
            self.release_slot(&task.background_task_id);
        }
        false
    }

    /// Keep a Broca worker's stall episode in step with the latest observation and tell the
    /// parent about it. `Some` means the run is not progressing right now; `None` means it is.
    ///
    /// One episode spans a whole stretch of not progressing, however many polls see it and
    /// however the reason changes along the way: the parent gets one wake when it starts and one
    /// when it ends. The end is only declared after the run has kept progressing for
    /// [`BROCA_EPISODE_SETTLE_MS`], so a run that flaps between paused and active inside that
    /// window stays one episode instead of waking the parent on every flap.
    pub async fn observe_broca_episode(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        observation: Option<BrocaStallObservation>,
        now: i64,
    ) {
        let task_id = task.background_task_id.as_str();
        if self.worker_is_paused(task_id) {
            return;
        }
        let Ok(Some(task)) = self.worker_reads.by_id(&self.ctx.store, task_id) else {
            return;
        };
        if task.task_state.as_deref() != Some("running") {
            return;
        }
        let run_state = &task.state;
        let recovered = |run: &str| {
            run_state.auth_pause_recoveries.contains_key(run)
                && run_state.latest_run_id.as_deref() != Some(run)
        };
        if observation
            .as_ref()
            .and_then(|observation| observation.run_id.as_deref())
            .is_some_and(recovered)
        {
            return;
        }
        let recorded = broca_episode_state(task.progress_json.as_deref()).filter(|episode| {
            if episode.run_id.as_deref().is_some_and(recovered) {
                let _ = self.persist_progress_key(task_id, BROCA_EPISODE_KEY, None, now);
                false
            } else {
                true
            }
        });
        match (recorded, observation) {
            (None, None) => {}
            (None, Some(observation)) => {
                let mut episode = BrocaEpisode {
                    kind: observation.kind.clone(),
                    event: observation.event.clone(),
                    reason: observation.reason.clone(),
                    run_id: observation.run_id.clone(),
                    since: now,
                    notified: false,
                    resolved_at: None,
                };
                // Durable before any notice, so the notice id (derived from `since`) is stable.
                if !self.persist_progress_key(
                    task_id,
                    BROCA_EPISODE_KEY,
                    Some(episode.to_value()),
                    now,
                ) {
                    return;
                }
                if self
                    .announce_broca_episode(ports, &task, &mut episode, &observation)
                    .await
                {
                    let _ = self.persist_progress_key(
                        task_id,
                        BROCA_EPISODE_KEY,
                        Some(episode.to_value()),
                        now,
                    );
                }
            }
            (Some(mut episode), Some(observation)) => {
                let before = episode.clone();
                // Still (or again) not progressing: the same episode goes on, and the stored
                // reason follows the latest thing Broca said.
                episode.resolved_at = None;
                episode.kind = observation.kind.clone();
                episode.event = observation.event.clone();
                episode.reason = observation.reason.clone();
                if observation.run_id.is_some() {
                    episode.run_id = observation.run_id.clone();
                }
                if !episode.notified {
                    // The first notice did not go out (no route to the parent yet): retry it.
                    self.announce_broca_episode(ports, &task, &mut episode, &observation)
                        .await;
                }
                if episode != before {
                    let _ = self.persist_progress_key(
                        task_id,
                        BROCA_EPISODE_KEY,
                        Some(episode.to_value()),
                        now,
                    );
                }
            }
            (Some(mut episode), None) => match episode.resolved_at {
                None => {
                    episode.resolved_at = Some(now);
                    let _ = self.persist_progress_key(
                        task_id,
                        BROCA_EPISODE_KEY,
                        Some(episode.to_value()),
                        now,
                    );
                }
                Some(resolved_at) if now.saturating_sub(resolved_at) >= BROCA_EPISODE_SETTLE_MS => {
                    // A parent that was never told about the stall is not told it ended.
                    let settled = !episode.notified
                        || self
                            .send_broca_episode_resolution(&task, &episode, resolved_at)
                            .await;
                    if settled {
                        let _ = self.persist_progress_key(task_id, BROCA_EPISODE_KEY, None, now);
                    }
                }
                Some(_) => {}
            },
        }
    }

    /// Send the wake that opens a stall episode, or adopt the auth-wait notice that already
    /// went out for the same pause. Returns whether the episode changed (and needs persisting).
    pub async fn announce_broca_episode(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        episode: &mut BrocaEpisode,
        observation: &BrocaStallObservation,
    ) -> bool {
        if crate::awaited_work::holds_stall_reminders(
            &self.ctx.store,
            &task.background_task_id,
            now_ms(),
        ) {
            return false;
        }
        if observation.adopts_auth_wait_notice {
            // The auth-wait notice names the credential to fix and is sent by the wait record
            // on the same poll, just before this; a second wake for the same pause would only
            // repeat it. A wait notice from an earlier episode (the wait record outlives a
            // short resume) does not count: the parent was already told that pause ended.
            match substrate_wait_for_task(task).and_then(|wait| wait.parent_notified_at) {
                Some(at) if at >= episode.since => {
                    episode.notified = true;
                    return true;
                }
                // The wait notice has not gone out yet; it retries on the next poll.
                None => return false,
                Some(_) => {}
            }
        }
        let text = broca_stall_notice_text(&task.background_task_id, episode, observation);
        let effect_id = format!("broca-stall-{}-{}", task.background_task_id, episode.since);
        if self
            .send_broca_parent_notice(
                ports,
                task,
                effect_id,
                &text,
                BrocaNoticeUrgency::Wake,
                &episode.kind,
            )
            .await
        {
            episode.notified = true;
            return true;
        }
        false
    }

    pub async fn send_broca_episode_resolution(
        &self,
        task: &ManagerTaskRecord,
        episode: &BrocaEpisode,
        resolved_at: i64,
    ) -> bool {
        let text = broca_resolution_notice_text(&task.background_task_id, episode, resolved_at);
        // An interrupted run is over for good; the worker progresses again only in a new run.
        // Unless core's own resume for that run was accepted, something else started the new
        // run (an owner's prompt, say), and the history must not claim core resumed it.
        let resume = broca_interrupt_resume_state(task.progress_json.as_deref());
        let text = match episode.run_id.as_deref() {
            Some(run)
                if episode.kind == "interrupted"
                    && !resume.resumed_run_ids.iter().any(|id| id == run) =>
            {
                broca_unresumed_resolution_text(&task.background_task_id, episode, resolved_at)
            }
            _ => text,
        };
        self.push_broca_digest(
            &task.background_task_id,
            &format!("resolved-{}", episode.since),
            &text,
            resolved_at,
        );
        true
    }

    /// File an actionable Broca warning in the parent's inbox. Recovered hiccups
    /// stay in execution history. A true result means the producer's obligation
    /// is accounted for; the inbox scheduler owns delivery and any later retry.
    pub async fn send_broca_parent_notice(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        effect_id: String,
        body: &str,
        urgency: BrocaNoticeUrgency,
        notice_kind: &str,
    ) -> bool {
        let Some(parent_session_id) = task
            .parent_session_id
            .as_deref()
            .filter(|session| !session.is_empty())
        else {
            return true;
        };
        let Some(_) = parent_wake_provider_for_task(task) else {
            return false;
        };
        let (target_is_subagent, transport) =
            match ports.classify_prompt_target(parent_session_id, Some(task)) {
                Ok(target) => target,
                Err(error) => {
                    ports.log_prompt_target_classification_skip(
                        "Runner worker notice",
                        parent_session_id,
                        &error,
                    );
                    return false;
                }
            };
        let body = if matches!(
            notice_kind,
            "interrupted" | "interruption_budget" | "host_crash" | "fleet_interruption_limit"
        ) {
            let work_item_id = self
                .ctx
                .store
                .work_item_for_execution(&task.background_task_id)
                .ok()
                .flatten();
            let title = work_item_id
                .as_deref()
                .and_then(|id| self.ctx.store.get_item(id).ok().flatten())
                .map(|item| item.title);
            let identity = crate::delivery::work_execution_identity_line(
                &task.background_task_id,
                work_item_id.as_deref(),
                title.as_deref(),
            );
            format!("{identity}\n{body}")
        } else {
            body.to_string()
        };
        let mut payload = json!({
            "target_session_id": parent_session_id,
            "no_reply": false,
            "source_task_id": task.background_task_id,
            "transport": transport,
            "target_is_subagent": target_is_subagent,
            "resolve_prompt_context": true,
            "broca_notice": notice_kind,
            "worker_run": task.started_at.unwrap_or(task.time_created),
            "notice_urgency": urgency.as_str(),
            "parts": [{ "type": "text", "text": system_reminder(&body) }],
        });
        if let Some(agent) = task.parent_agent.as_deref() {
            payload["agent"] = json!(agent);
        }
        crate::inbox::family_f::post(
            self.ctx.store.as_ref(),
            "broca_worker_notice",
            &effect_id,
            Some(&task.background_task_id),
            parent_session_id,
            &payload,
            now_ms(),
        )
    }

    /// Record one recovered-hiccup line locally, never in a parent turn. Lines are keyed, so
    /// the same event seen on many polls is one line, and the newest text for a key wins.
    pub fn push_broca_digest(&self, task_id: &str, key: &str, line: &str, now: i64) {
        self.update_progress_with_retry(task_id, now, |task| {
            if task.task_state.as_deref() != Some("running") {
                return ProgressEdit::Done(());
            }
            let mut digest = broca_digest_state(task.progress_json.as_deref());
            if !digest.upsert(key, line, now) {
                return ProgressEdit::Done(());
            }
            let progress = write_progress_key(
                task.progress_json.as_deref(),
                BROCA_DIGEST_KEY,
                Some(digest.to_value()),
            );
            ProgressEdit::progress(progress, ())
        });
    }

    /// Digest lines read off a status snapshot: provider retries Broca absorbed inside the run,
    /// a run that stopped at Broca's step limit, and a send Broca refused while the run kept
    /// going. None of these stops the worker, so none of them wakes the parent.
    pub fn note_broca_run_digest(
        &self,
        task: &ManagerTaskRecord,
        status: CanonicalStatus,
        snapshot: Option<&LlmRunnerStatusSnapshot>,
        now: i64,
    ) {
        let run_state = self.worker_reads.run_state(task);
        let run = run_state
            .status_run_id()
            .unwrap_or("(run id not recorded)")
            .to_string();
        let task_id = task.background_task_id.as_str();
        if let Some(snapshot) = snapshot {
            if let Some(usage) =
                crate::llm_runner_consumer::broca_usage_from_value(snapshot.usage.as_ref())
                    .filter(|usage| usage.retries_used > 0)
            {
                self.push_broca_digest(
                    task_id,
                    &format!("retries-{run}"),
                    &format!(
                        "The runner retried provider calls inside run {run} ({} retries so far) and the run carried on.",
                        usage.retries_used
                    ),
                    now,
                );
            }
            if snapshot.state == Some(LlmRunnerLineageRunState::MaxSteps) {
                self.push_broca_digest(
                    task_id,
                    &format!("max-steps-{run}"),
                    &format!(
                        "Run {run} stopped at its step limit (finish reason length). Core treats that as the end of a turn: its completion checks nudge the worker to continue if the work is not done."
                    ),
                    now,
                );
            }
        }
        if status.is_active() {
            if let Some(refusal) = run_state.last_send_refusal.as_ref() {
                self.push_broca_digest(
                    task_id,
                    &format!("refusal-{}", refusal.send_id),
                    &format!(
                        "The runner refused send {} to run {run} ({}) while the run kept working.",
                        refusal.send_id,
                        sanitize_broca_text(&refusal.reason)
                    ),
                    now,
                );
            }
        }
    }
}

/// How long a running task's provider may be CONTINUOUSLY unreadable (every status poll errors)
/// before the task is terminalized as `provider_unreadable` (wakes the parent failed, releases
/// the slot, resumeAllowed). Without this a permanently-unreachable provider strands a running
/// task forever holding its slot. Generous (transient outages recover and clear the anchor).
pub const PROVIDER_UNREADABLE_DEADLINE_MS: i64 = 15 * 60_000;

/// How long the unreadable clock may run while the task's owner provider is gone AND no live
/// provider serves the owner's directory. Reads cannot succeed then because no host is running
/// the session at all (an OpenCode serve that crashed and has not come back), and failing the
/// task gains nothing: the failure notice itself waits for a host to return, and when one does
/// the dead-owner re-home moves the task onto it and the silent-stall probes nudge the session
/// to resume. The hold still ends, so a directory whose host never returns cannot keep a
/// concurrency slot forever.
pub const PROVIDER_HOSTLESS_HOLD_MS: i64 = 4 * 60 * 60_000;
