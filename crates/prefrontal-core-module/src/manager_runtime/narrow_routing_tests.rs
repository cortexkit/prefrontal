use super::*;
use crate::llm_runner_consumer::service_items::{RunnerTranscriptRoute, TranscriptRoute};
use prefrontal_core::manager::{ManagerTaskStore, RecordTaskInput};
use std::sync::atomic::{AtomicUsize, Ordering};

#[test]
fn transcript_routing_uses_projection_and_keeps_wrapped_fallback() {
    static DENIED: AtomicUsize = AtomicUsize::new(0);
    let (_scratch, rt, _) = crate::consent_test_support::runtime();
    for (id, session, substrate, directory) in [
        ("bg_narrow_route", "route-session", "broca", "/route"),
        (
            "bg_narrow_wrapped",
            "alfonso:wrapped-session",
            "broca",
            "/wrapped",
        ),
        (
            "bg_narrow_unsupported",
            "unsupported-session",
            "unsupported",
            "/unsupported",
        ),
    ] {
        rt.store
            .record_task(
                &RecordTaskInput {
                    background_task_id: id.into(),
                    substrate: Some(substrate.into()),
                    parent_directory: Some(directory.into()),
                    status_snapshot: "running".into(),
                    task_state: Some("running".into()),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        rt.store.set_task_session(id, session, 1, 2).unwrap();
    }
    rt.store
        .deny_sql_table_read("manager_task_run_heartbeat", &DENIED);
    assert_eq!(
        rt.work
            .resolve_transcript_route("alfonso:route-session")
            .unwrap(),
        Some(TranscriptRoute::Broca(RunnerTranscriptRoute {
            project_root: PathBuf::from("/route"),
            session: "alfonso:route-session".into(),
        }))
    );
    assert_eq!(
        rt.work
            .resolve_transcript_route("alfonso:wrapped-session")
            .unwrap(),
        Some(TranscriptRoute::Broca(RunnerTranscriptRoute {
            project_root: PathBuf::from("/wrapped"),
            session: "alfonso:wrapped-session".into(),
        }))
    );
    assert_eq!(
        rt.work
            .resolve_transcript_route("unsupported-session")
            .unwrap(),
        Some(TranscriptRoute::IdentityUnsupported)
    );
    assert_eq!(DENIED.load(Ordering::SeqCst), 0);
    rt.store.clear_sql_fault();
}
