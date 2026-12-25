use crate::manager_runtime::tests::runtime_with_cooldown_recorder;
use crate::runtime_tests::consult_worktree::consult::FakeRouteCooldownRecorder;
use std::sync::Arc;

#[tokio::test]
async fn attribution_oneshot_keeps_its_callers_project_for_its_run() {
    let rt = runtime_with_cooldown_recorder(Arc::new(FakeRouteCooldownRecorder::default()));

    // The test has no runner; admission still records the one-shot before send.
    let _ = rt
        .llm_oneshot_from_caller(
            super::llm_runner_consumer::oneshot_params(),
            std::future::pending::<()>(),
            Some("pj-caller"),
        )
        .await;
    let facts = rt.store.attribution_read(0, 100).unwrap().facts;
    let fact = facts
        .iter()
        .find(|fact| fact.workload == "oneshot")
        .expect("the call opened a one-shot");
    assert_eq!(fact.project_id.as_deref(), Some("pj-caller"));
    let observation = rt
        .store
        .list_observe_runs(None, 1, Some("oneshot"))
        .unwrap()
        .pop()
        .unwrap();
    rt.store
        .record_attribution_run_for_session(
            &observation.session_id,
            "caller-run",
            observation.started_at_ms + 1,
        )
        .unwrap();
    let facts = rt.store.attribution_read(fact.seq, 100).unwrap().facts;
    let run = facts.iter().find(|fact| matches!(&fact.subject, prefrontal_core_store::attribution::Subject::Run { run_id, .. } if run_id == "caller-run")).unwrap();
    assert_eq!(run.project_id.as_deref(), Some("pj-caller"));
}
