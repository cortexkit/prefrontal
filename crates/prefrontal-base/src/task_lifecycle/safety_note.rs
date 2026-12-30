//! Lets a coding worker go on after a provider's safety filter blocked its reply.

use prefrontal_core::manager::{
    safety_filter::NOTE, store::ManagerTaskStore, substrate::BROCA_SUBSTRATE_OWNER,
    ManagerTaskRecord,
};
use serde_json::{json, Value};

use super::work_ports::WorkPorts;
use super::work_service::WorkService;
use crate::heap_future::heap_future;
use crate::work_run_state::parse_llm_runner_run_state;

/// The note a worker got since its work last started: that start, and the blocked run.
pub const SAFETY_NOTE_KEY: &str = "safetyFilterNote";

impl WorkService {
    /// Send the worker its one note about the blocked `run`. Returns whether the worker goes on:
    /// `false` leaves the refusal to end its work, as when the turn after the note is blocked too.
    pub(super) async fn continue_after_blocked_reply(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        session_id: &str,
        run: Option<&str>,
        now: i64,
    ) -> bool {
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
        }
        sent
    }
}
