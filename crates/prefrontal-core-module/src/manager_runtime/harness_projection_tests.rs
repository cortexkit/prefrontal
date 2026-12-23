use super::tests::runtime;
use super::{CanonicalEvent, HarnessIngressSource, RecordTaskInput};
use prefrontal_core::manager::store::ManagerTaskStore;
use serde_json::{json, Value};

#[test]
fn harness_capabilities_pins_display_projection_for_opencode_and_pi() {
    let runtime = runtime();
    for (session, substrate, model) in [
        ("ses_opencode", "opencode", None),
        (
            "ses_pi",
            "broca",
            Some(json!({"runner": {"module": "thalamus-harness", "harness": "pi"}})),
        ),
    ] {
        let task = runtime
            .store
            .record_task(
                &RecordTaskInput {
                    background_task_id: format!("bg_{session}"),
                    substrate: Some(substrate.into()),
                    model_json: model.map(|model| model.to_string()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                1,
            )
            .unwrap();
        runtime
            .store
            .set_task_session(&task.background_task_id, session, task.row_version, 2)
            .unwrap();

        assert!(runtime.harness_display_projection(session).is_none());
        let changed = runtime.subscribe_display_projection_changes(session);
        let report = runtime
            .harness_capabilities_op(json!({"session_id": session}))
            .unwrap();
        assert_eq!(report["session_id"], session);
        assert_eq!(report["part_delta"], json!({"kind": "unsupported"}));
        assert!(runtime.harness_display_projection(session).is_some());
        assert!(changed.has_changed().unwrap());
    }
}

#[tokio::test]
async fn missing_harness_projection_keeps_the_stream_refusal() {
    let runtime = runtime();
    let error = runtime
        .next_harness_v1_frame("ses_missing")
        .await
        .unwrap_err();
    assert_eq!(error.code, "arm_not_attached");
    assert_eq!(
        error.message,
        "session 'ses_missing' has no attachment projection"
    );
}

#[tokio::test]
async fn deleting_sessions_reclaims_their_pinned_projections() {
    let runtime = runtime();
    let baseline = runtime.harness_sessions.lock().unwrap().len();
    for cycle in 0..32 {
        let session_id = format!("deleted-head-{cycle}");
        runtime.resolve_harness_session(&session_id);
        assert_eq!(runtime.harness_sessions.lock().unwrap().len(), baseline + 1);
        runtime
            .ingest_canonical_event(
                CanonicalEvent::SessionDeleted { session_id },
                HarnessIngressSource::LlmRunner,
            )
            .await
            .unwrap();
        assert_eq!(runtime.harness_sessions.lock().unwrap().len(), baseline);
    }
}

#[tokio::test]
async fn runner_ingress_records_compaction_and_tool_movement_but_not_activity() {
    use rusqlite::OptionalExtension;

    let runtime = runtime();
    for (event, expected) in [
        (
            CanonicalEvent::SessionActivity {
                session_id: "ses_activity".into(),
            },
            None,
        ),
        (
            CanonicalEvent::SessionCompacted {
                session_id: "ses_compacted".into(),
            },
            Some("runner_progress"),
        ),
        (
            CanonicalEvent::ToolCall {
                session_id: "ses_tool".into(),
                name: "read".into(),
                input: Value::Null,
                message_id: None,
                part_id: None,
            },
            Some("tool_call"),
        ),
    ] {
        let session = event.session_id().to_owned();
        runtime
            .ingest_canonical_event(event, HarnessIngressSource::LlmRunner)
            .await
            .unwrap();
        let db = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
        let movement: Option<String> = db.query_row(
            "SELECT movement FROM owned_execution_movement WHERE kind='session' AND execution_id=?1",
            [&session], |row| row.get(0),
        ).optional().unwrap();
        assert_eq!(movement.as_deref(), expected, "{session}");
    }
}
