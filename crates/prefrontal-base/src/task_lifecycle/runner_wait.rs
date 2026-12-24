//! Daemon recovery verdicts and their projection onto waiting workers.

use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde::{Deserialize, Serialize};

pub use crate::runner_outage::{
    spend_limit_for_task, OutageTracker, RunnerOutage, RunnerRecovery, SpendLimitPause,
};
pub(crate) use crate::runner_outage::{
    spend_limit_for_task_from, spend_limit_from_progress, SPEND_LIMIT_PAUSE,
};

pub const KEY: &str = "runner_outage";
pub const NOTICE_AFTER_MS: i64 = 30 * 60_000;
pub const COMPLETION_PAUSE_KEY: &str = "runner_completion_pause";
pub const PLAN_PAUSE_KEY: &str = "runner_plan_pause";
pub const OUTAGE_FAILURE: &str = "The daemon reports this worker's runner as gone: it is no longer installed, or it was stopped after repeated crashes. Prefrontal stopped the work. Retry it once the runner is running again.";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunnerWait {
    pub runner: String,
    #[serde(default)]
    pub session_id: Option<String>,
    pub since: i64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub daemon_refusal: bool,
    #[serde(default)]
    pub noticed: bool,
    #[serde(default)]
    pub returned_without_session: bool,
    #[serde(default)]
    pub status_elapsed_ms: Option<i64>,
    #[serde(default)]
    pub gate_elapsed_ms: Option<i64>,
    #[serde(default)]
    pub completion_claim_at: Option<i64>,
}

pub fn completion_paused_ms(task: &ManagerTaskRecord) -> i64 {
    let progress: serde_json::Value = task
        .progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    let pause = &progress[COMPLETION_PAUSE_KEY];
    if pause["claimAt"].as_i64() == task.completed_at {
        pause["durationMs"].as_i64().unwrap_or(0).max(0)
    } else {
        0
    }
}

pub fn plan_paused_ms(task: &ManagerTaskRecord) -> i64 {
    let progress: serde_json::Value = task
        .progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_default();
    let pause = &progress[PLAN_PAUSE_KEY];
    if pause["startedAt"].as_i64() == Some(task.started_at.unwrap_or(task.time_created)) {
        pause["durationMs"].as_i64().unwrap_or(0).max(0)
    } else {
        0
    }
}

pub fn for_task(task: &ManagerTaskRecord) -> Option<RunnerWait> {
    let progress = task
        .progress_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok());
    for_task_from(task, progress.as_ref())
}

pub(crate) fn for_task_from(
    task: &ManagerTaskRecord,
    progress: Option<&serde_json::Value>,
) -> Option<RunnerWait> {
    let mut wait = for_progress_from(
        task.task_state.as_deref(),
        task.session_id.as_deref(),
        progress,
    )?;
    wait.runner = task.worker_placement().module;
    Some(wait)
}

pub fn for_progress(
    task_state: Option<&str>,
    session_id: Option<&str>,
    progress_json: Option<&str>,
) -> Option<RunnerWait> {
    let progress = progress_json.and_then(|raw| serde_json::from_str(raw).ok());
    for_progress_from(task_state, session_id, progress.as_ref())
}

fn for_progress_from(
    task_state: Option<&str>,
    session_id: Option<&str>,
    progress: Option<&serde_json::Value>,
) -> Option<RunnerWait> {
    if task_state.is_some_and(super::state_token::is_terminal_stored_state) {
        return None;
    }
    let progress = progress?;
    let wait: RunnerWait = serde_json::from_value(progress.get(KEY)?.clone()).ok()?;
    if wait
        .session_id
        .as_deref()
        .is_some_and(|session| session_id != Some(session))
    {
        return None;
    }
    Some(wait)
}

pub fn account_limit_for_task(task: &ManagerTaskRecord) -> Option<String> {
    account_limit_from_progress(task.task_state.as_deref(), task.progress_json.as_deref())
}

impl super::work_service::WorkService {
    /// Record the runner's pause for local reads that do not call the runner.
    /// Keep the first observation time across polls of the same pause.
    pub fn remember_spend_limit_pause(
        &self,
        task: &ManagerTaskRecord,
        paused: bool,
        run_id: Option<&str>,
        detail: Option<&cortexkit_role_budget::SpendLimitReached>,
        now: i64,
    ) {
        let Some(session_id) = task.session_id.as_ref() else {
            return;
        };
        let previous = spend_limit_for_task(task);
        let same_run = previous
            .as_ref()
            .filter(|pause| pause.run_id.as_deref() == run_id);
        let pause = paused.then(|| SpendLimitPause {
            session_id: session_id.clone(),
            run_id: run_id.map(str::to_owned),
            since_ms: same_run.map_or(now, |pause| pause.since_ms),
            detail: detail
                .cloned()
                .or_else(|| same_run.and_then(|pause| pause.detail.clone())),
        });
        if pause != previous {
            self.persist_progress_key(
                &task.background_task_id,
                SPEND_LIMIT_PAUSE,
                pause.map(|pause| serde_json::json!(pause)),
                now,
            );
        }
    }
}

pub fn account_limit_from_progress(
    state: Option<&str>,
    progress_json: Option<&str>,
) -> Option<String> {
    let progress = progress_json.and_then(|raw| serde_json::from_str(raw).ok());
    account_limit_for_state(state, progress.as_ref())
}

pub(crate) fn account_limit_for_task_from(
    task: &ManagerTaskRecord,
    progress: Option<&serde_json::Value>,
) -> Option<String> {
    account_limit_for_state(task.task_state.as_deref(), progress)
}

fn account_limit_for_state(
    state: Option<&str>,
    progress: Option<&serde_json::Value>,
) -> Option<String> {
    if state.is_some_and(super::state_token::is_terminal_stored_state) {
        return None;
    }
    progress?
        .get("account_limit_pause")?
        .as_str()
        .map(str::to_owned)
}

impl RunnerWait {
    pub fn label(&self) -> String {
        let at = chrono::DateTime::from_timestamp_millis(self.since)
            .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
            .unwrap_or_else(|| self.since.to_string());
        if self.daemon_refusal {
            return format!(
                "waiting for {} to finish restarting (refusing calls since {at})",
                self.runner
            );
        }
        format!("waiting for {} to return since {at}", self.runner)
    }
}

impl super::work_service::WorkService {
    pub fn runner_outage_for(&self, module: &str) -> Option<RunnerOutage> {
        #[cfg(any(test, feature = "test-support"))]
        {
            let overrides = self.llm_runner_substrate_overrides.lock().unwrap();
            if let Some((_, Ok(consumer))) = overrides.get(module) {
                return consumer.runner_outage();
            }
            if let Some(consumer) = self.llm_runner_consumer_override.lock().unwrap().as_ref() {
                return consumer.runner_outage();
            }
        }
        OutageTracker::since(&self.ctx.connection_file, module)
    }

    pub(super) fn project_daemon_outage(
        &self,
        task: &ManagerTaskRecord,
        outage: RunnerOutage,
        now: i64,
    ) {
        self.edit_runner_wait(&task.background_task_id, now, |known| {
            let mut wait = known.unwrap_or_else(|| RunnerWait {
                runner: task.worker_placement().module,
                session_id: task.session_id.clone(),
                since: outage.since,
                daemon_refusal: true,
                noticed: false,
                returned_without_session: false,
                status_elapsed_ms: None,
                gate_elapsed_ms: None,
                completion_claim_at: None,
            });
            wait.daemon_refusal = true;
            wait.since = wait.since.min(outage.since);
            Some(wait)
        });
    }

    pub(super) fn initial_prompt_outage(
        &self,
        task: &ManagerTaskRecord,
    ) -> Option<super::work_prompt_items::InitialPromptOutcome> {
        use super::work_prompt_items::InitialPromptOutcome;
        let now = crate::clock::now_ms();
        let outage = self.runner_outage_for(&task.worker_placement().module)?;
        self.project_daemon_outage(task, outage, now);
        Some(if outage.is_gone() {
            InitialPromptOutcome::SendFailure {
                code: "runner_unavailable".into(),
                message: OUTAGE_FAILURE.into(),
            }
        } else {
            InitialPromptOutcome::RetryLater
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn projected_wait_keeps_terminal_and_session_guards() {
        let progress = r#"{"runner_outage":{"runner":"Broca","session_id":"current","since":1}}"#;
        assert!(for_progress(Some("running"), Some("current"), Some(progress)).is_some());
        assert!(for_progress(Some("completed"), Some("current"), Some(progress)).is_none());
        assert!(for_progress(Some("running"), Some("replacement"), Some(progress)).is_none());
        assert!(for_progress(Some("running"), None, Some(progress)).is_none());
        assert!(for_progress(Some("running"), Some("current"), Some("invalid")).is_none());
    }
}
