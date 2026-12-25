//! Workers whose session reported an error.

use prefrontal_base::clock::now_ms;
use prefrontal_base::task_lifecycle::work_recovery_items::{
    session_error_auto_resume_state, write_session_error_auto_resume_state,
};
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::store::{ManagerTaskStore, TaskCasOutcome, TaskStateUpdate};
use prefrontal_core::manager::task_record::RecordTaskInput;

use crate::manager_runtime::ManagerRuntime;

pub const CAPACITY_SESSION_ERROR: &str = "The model is currently at capacity, please try again in a few minutes, or consider using priority processing";

pub const WEBSOCKET_1006_SESSION_ERROR: &str =
    "WebSocket closed before response.completed (code 1006: socket closed)";

pub const ACCESS_DENIED_SESSION_ERROR: &str = "Access to model denied";

pub const GENERIC_SESSION_ERROR: &str = "assistant message failed schema validation";

pub fn seed_running_routed_session(
    rt: &ManagerRuntime,
    task_id: &str,
    session_id: &str,
    pending_error: &str,
) {
    rt.store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some("ses_p".into()),
                agent: Some("explore".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                owner_provider_id: Some("prov".into()),
                model_json: Some(r#"{"providerID":"xai","modelID":"grok-4.6"}"#.into()),
                routing_json: Some(r#"{"routeKey":"xai/grok-4.6"}"#.into()),
                ..Default::default()
            },
            1000,
        )
        .unwrap();
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    rt.store
        .set_task_session(task_id, session_id, task.row_version, 1100)
        .unwrap();
    let mut candidacy = SessionCandidacy::new(1000, "prov".into(), None);
    candidacy.pending_error = Some(pending_error.into());
    rt.work
        .candidacy
        .lock()
        .unwrap()
        .insert(session_id.into(), candidacy);
}

pub fn rearm_pending_error(rt: &ManagerRuntime, session_id: &str, error: &str) {
    rt.work
        .candidacy
        .lock()
        .unwrap()
        .get_mut(session_id)
        .expect("candidacy")
        .pending_error = Some(error.into());
}

/// Pretend the scheduled continuation nudge already delivered, so the next pending_error
/// is a fresh worker death rather than the same episode still waiting out backoff.
pub fn mark_session_error_resume_delivered(rt: &ManagerRuntime, task_id: &str) {
    let task = rt.store.get_task(task_id).unwrap().unwrap();
    let mut state = session_error_auto_resume_state(task.progress_json.as_deref());
    state.resume_at = None;
    state.scheduled_class = None;
    let progress = write_session_error_auto_resume_state(task.progress_json.as_deref(), &state);
    assert!(matches!(
        rt.store
            .update_task_state(
                task_id,
                &TaskStateUpdate {
                    progress_json: Some(progress),
                    ..Default::default()
                },
                task.row_version,
                now_ms(),
            )
            .unwrap(),
        TaskCasOutcome::Applied { .. }
    ));
    if let Some(session_id) = task.session_id.as_deref() {
        rt.work.clear_pending_session_error(session_id);
    }
}
