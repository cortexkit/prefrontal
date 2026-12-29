use super::{BrocaStatusObservation, ManagerRuntime};
use crate::llm_runner_consumer::{LlmRunnerLineageRunState, LlmRunnerStatusSnapshot};
use prefrontal_core::manager::ManagerTaskRecord;
use serde_json::Value;
use std::sync::Arc;

impl ManagerRuntime {
    /// Reuse a status only while its task, session, start time and run id match,
    /// and its age is less than `TERMINAL_BACKSTOP_SILENCE_MS`.
    /// Exact optional-id equality prevents a missing id from matching a known run.
    pub fn cached_broca_status(
        &self,
        task: &ManagerTaskRecord,
        session_id: &str,
        now: i64,
    ) -> Option<LlmRunnerStatusSnapshot> {
        let run = self.work.worker_reads.run_state(task);
        self.cached_broca_status_for_run(task, &run, session_id, now)
    }

    pub(super) fn cached_broca_status_for_run(
        &self,
        task: &ManagerTaskRecord,
        run: &crate::llm_runner_consumer::LlmRunnerRunState,
        session_id: &str,
        now: i64,
    ) -> Option<LlmRunnerStatusSnapshot> {
        let mut readings = self
            .broca_run_status
            .lock()
            .expect("Broca status cache poisoned");
        let observation = readings.get(session_id)?;
        let run_id = if matches!(
            observation.snapshot.state,
            Some(LlmRunnerLineageRunState::Active | LlmRunnerLineageRunState::Paused)
        ) {
            run.current_run_id()
        } else {
            run.status_run_id()
        };
        if observation.task_id == task.background_task_id
            && task.session_id.as_deref() == Some(session_id)
            && observation.started_at == task.started_at.unwrap_or(task.time_created)
            && observation.snapshot.run_id.as_deref() == run_id
            // A pass keeps the time of its start, so a status it read itself is a
            // little newer than its clock. One far ahead means the clock went back.
            && now.abs_diff(observation.observed_at)
                < crate::llm_runner_consumer::TERMINAL_BACKSTOP_SILENCE_MS as u64
        {
            return Some(observation.snapshot.clone());
        }
        readings.remove(session_id);
        None
    }

    pub fn remember_broca_status(
        &self,
        task: &ManagerTaskRecord,
        snapshot: &LlmRunnerStatusSnapshot,
        now: i64,
    ) {
        let Some(session_id) = task.session_id.as_ref() else {
            return;
        };
        if let (Some(run_id), Some(state), Some(usage)) = (
            snapshot.run_id.as_deref(),
            snapshot.state,
            snapshot.usage.as_ref(),
        ) {
            crate::llm_runner_consumer::spawn_broca_run_generation(
                Arc::clone(&self.core_ctx.route_cooldown_recorder),
                task,
                run_id,
                state,
                usage,
                now,
            );
        }
        let run = self.work.worker_reads.run_state(task);
        if snapshot.matches_current_run(&run) {
            // An unrecognized or missing state is not evidence that a pause cleared.
            if !matches!(
                snapshot.state,
                None | Some(
                    LlmRunnerLineageRunState::Unknown | LlmRunnerLineageRunState::Unrecognized
                )
            ) {
                self.work.remember_spend_limit_pause(
                    task,
                    snapshot.is_spend_limit_pause(),
                    snapshot.run_id.as_deref().or_else(|| run.current_run_id()),
                    snapshot.spend_limit.as_ref(),
                    now,
                );
                self.remember_worker_spending_wait(task, snapshot, run.current_run_id(), now);
            }
            let label = snapshot.account_limit_label().map(Value::String);
            let previous = task
                .progress_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .and_then(|progress| progress.get("account_limit_pause").cloned());
            if previous != label {
                let _ = self.work.persist_progress_key(
                    &task.background_task_id,
                    "account_limit_pause",
                    label,
                    now,
                );
            }
        }
        self.broca_run_status
            .lock()
            .expect("Broca status cache poisoned")
            .insert(
                session_id.clone(),
                BrocaStatusObservation {
                    task_id: task.background_task_id.clone(),
                    started_at: task.started_at.unwrap_or(task.time_created),
                    observed_at: now,
                    snapshot: snapshot.clone(),
                },
            );
    }

    fn remember_worker_spending_wait(
        &self,
        task: &ManagerTaskRecord,
        status: &LlmRunnerStatusSnapshot,
        current_run: Option<&str>,
        now: i64,
    ) {
        use prefrontal_base::runner_outage::{spending_wait_for_task, SpendingWaitPause};
        let previous = spending_wait_for_task(task);
        let next = status.spending_wait_pause().and_then(|wait| {
            let run_id = status.run_id.as_deref().or(current_run)?;
            let since_ms = status
                .awaits
                .as_ref()
                .and_then(|wait| i64::try_from(wait.since_ms).ok())
                .or_else(|| {
                    previous
                        .as_ref()
                        .filter(|(kind, pause)| *kind == wait && pause.run_id == run_id)
                        .map(|(_, pause)| pause.since_ms)
                })
                .unwrap_or(now);
            Some((
                wait,
                SpendingWaitPause {
                    session_id: task.session_id.clone()?,
                    run_id: run_id.into(),
                    since_ms,
                    deadline_ms: status.awaits.as_ref().and_then(|awaits| awaits.deadline_ms),
                },
            ))
        });
        if previous != next {
            if let Some((kind, _)) =
                previous.filter(|(kind, _)| next.as_ref().is_none_or(|(new, _)| kind != new))
            {
                self.work.persist_progress_key(
                    &task.background_task_id,
                    kind.progress_key(),
                    None,
                    now,
                );
            }
            if let Some((kind, pause)) = next {
                self.work.persist_progress_key(
                    &task.background_task_id,
                    kind.progress_key(),
                    Some(serde_json::json!(pause)),
                    now,
                );
            }
        }
    }
}
