//! Lets a coding worker go on after a provider's safety filter blocked its reply.

use prefrontal_core::manager::{
    provider_policy::ProviderPolicyRefusal, safety_filter::NOTE, store::ManagerTaskStore,
    substrate::BROCA_SUBSTRATE_OWNER, ManagerTaskRecord,
};
use serde_json::{json, Value};

use super::work_ports::WorkPorts;
use super::work_service::WorkService;
use crate::heap_future::heap_future;
use crate::work_run_state::parse_llm_runner_run_state;

/// The note a worker got since its work last started: that start, and the blocked run.
pub const SAFETY_NOTE_KEY: &str = "safetyFilterNote";
/// A provider's refusal after which the worker went on, with the start of that work.
const EARLIER_REFUSAL_KEY: &str = "earlierPolicyRefusal";

impl WorkService {
    /// Send the worker its one note about the blocked `run`. Returns whether the worker goes on:
    /// `false` leaves the refusal to end its work, as when the turn after the note is blocked too.
    pub(super) async fn continue_after_blocked_reply(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        run: Option<&str>,
        refusal: &ProviderPolicyRefusal,
    ) -> bool {
        let now = refusal.refused_at;
        let Ok(Some(task)) = self.ctx.store.get_task(&task.background_task_id) else {
            return false;
        };
        let state = parse_llm_runner_run_state(&task);
        let Some(run) = run.or(state.status_run_id()) else {
            return false;
        };
        if !task
            .agent
            .as_deref()
            .is_some_and(crate::worktree::is_mason_worktree_eligible)
            || task.task_state.as_deref() != Some("running")
        {
            return false;
        }
        let sent = task
            .progress_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .map(|progress| progress[SAFETY_NOTE_KEY].clone())
            .filter(|note| !note.is_null() && note["startedAt"] == json!(task.started_at));
        if let Some(note) = sent {
            // The same end can be reported again after the note went out.
            return note["blockedRun"] == run;
        }
        let provider = task
            .owner_provider_id
            .as_deref()
            .unwrap_or(BROCA_SUBSTRATE_OWNER);
        // The run names the send, so a note whose record below was lost isn't delivered twice.
        let effect_id = format!("safety-note-{}-{run}", task.background_task_id);
        let sent = heap_future(|| {
            self.send_worker_prompt_with_effect_id(ports, session_id, provider, NOTE, effect_id)
        })
        .await;
        if sent {
            self.persist_progress_key(
                &task.background_task_id,
                SAFETY_NOTE_KEY,
                Some(json!({"startedAt": task.started_at, "blockedRun": run})),
                now,
            );
            self.remember_earlier_refusal(&task, refusal);
        }
        sent
    }

    /// Keep a refusal that didn't end the worker. If its work then fails for another reason, the
    /// failure still counts as a refusal, so that nothing launches the same brief again by itself.
    fn remember_earlier_refusal(&self, task: &ManagerTaskRecord, refusal: &ProviderPolicyRefusal) {
        self.persist_progress_key(
            &task.background_task_id,
            EARLIER_REFUSAL_KEY,
            Some(json!({"startedAt": task.started_at, "refusal": refusal})),
            refusal.refused_at,
        );
    }

    pub(super) fn earlier_refusal(
        &self,
        task: &ManagerTaskRecord,
    ) -> Option<ProviderPolicyRefusal> {
        let progress: Value = serde_json::from_str(task.progress_json.as_deref()?).ok()?;
        let kept = progress.get(EARLIER_REFUSAL_KEY)?;
        (kept["startedAt"] == json!(task.started_at))
            .then(|| serde_json::from_value(kept["refusal"].clone()).ok())
            .flatten()
    }

    /// Whether the error of an ended run arrived after a newer run of the session had started.
    /// A message that waits at the runner, such as a command's result, starts that newer run by
    /// itself. The old error says nothing about it, so the worker goes on.
    pub(super) async fn error_is_of_an_earlier_run(
        &self,
        session_id: &str,
        live_run: Option<&str>,
        now: i64,
    ) -> bool {
        let Some(live) = live_run else {
            return false;
        };
        let Ok(Some(task)) = self.ctx.store.get_task_by_session(session_id) else {
            return false;
        };
        let state = parse_llm_runner_run_state(&task);
        // The error event of `live` itself would have recorded it as ended.
        if state.control_terminal_run_id.as_deref() == Some(live)
            || state.status_run_id() != Some(live)
        {
            return false;
        }
        let Some(at) = state
            .control_started_runs
            .iter()
            .position(|run| run == live)
        else {
            return false;
        };
        let ended = at
            .checked_sub(1)
            .and_then(|before| state.control_started_runs.get(before));
        if let Some(ended) = ended {
            if let Some(refusal) = self.refusal_of_run(&task, session_id, ended, now).await {
                self.remember_earlier_refusal(&task, &refusal);
            }
        }
        true
    }

    async fn refusal_of_run(
        &self,
        task: &ManagerTaskRecord,
        session_id: &str,
        run: &str,
        now: i64,
    ) -> Option<ProviderPolicyRefusal> {
        let consumer = self
            .llm_runner_consumer_for_session(session_id)
            .await
            .ok()?;
        let root = crate::llm_runner_consumer::task_project_root(&self.ctx.project_root, task);
        let result = crate::bus::broca_run_events::read_as(
            "session_error",
            consumer.run_result(&root, session_id, run),
        )
        .await
        .ok()?;
        ProviderPolicyRefusal::from_error(
            &crate::task_lifecycle::work_session_items::task_model_provider(task)?,
            result.error.as_ref()?,
            now,
        )
    }
}
