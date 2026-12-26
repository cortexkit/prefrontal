use super::*;
use crate::inbox::runner_head::RunnerHeadSender;
use prefrontal_core_store::runner_head::{binding_payload_reads_on_this_thread, RunnerHeadBinding};
use rusqlite::params;

#[tokio::test]
async fn send_status_scope_checks_metadata_without_reading_binding_payload() {
    let runtime = crate::manager_runtime::tests::runtime();
    let store = &runtime.store;
    let binding = RunnerHeadSubscriptionBinding {
        agent_id: "head-status".into(),
        harness: "broca".into(),
        runner_module: "broca".into(),
        native_session: "head-session".into(),
        project_root: "/project".into(),
        plan_identity: "plan".into(),
        adopted_at_ms: Some(1),
    };
    store
        .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
        .unwrap();
    store
        .record_runner_head_plan(
            &RunnerHeadBinding {
                agent_id: binding.agent_id.clone(),
                runner_module: binding.runner_module.clone(),
                harness: binding.harness.clone(),
                native_session: binding.native_session.clone(),
                project_root: binding.project_root.clone(),
                plan: json!({"large_member":"x".repeat(80_000)}),
                model: json!({}),
                plan_identity: binding.plan_identity.clone(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            1,
        )
        .unwrap();
    let epoch = store
        .get_agent_row(&binding.agent_id)
        .unwrap()
        .unwrap()
        .residence
        .unwrap()
        .epoch;
    let address = json!({
        "session": binding.native_session, "runner_module": binding.runner_module,
        "harness": binding.harness, "project_root": binding.project_root,
    });
    let prompt = "x".repeat(96 * 1024);
    let wire = json!({"send_id":"send-status", "prompt":prompt});
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO inbox_attempt (
            attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,
            delivery_mode,phase,created_at_ms,bytes,wire_request_json)
         VALUES ('inbox-send-status','send-status','head',?1,'wake','runner_head',?2,?3,
                 'wake','sending',1,?4,?5)",
                params![
                    binding.agent_id,
                    address.to_string(),
                    epoch,
                    prompt.as_bytes(),
                    wire.to_string()
                ],
            )
        })
        .unwrap();
    let full = store
        .inbox_attempt_by_send_id("send-status")
        .unwrap()
        .unwrap();
    assert_eq!(full.bytes.as_deref(), Some(prompt.as_bytes()));
    assert_eq!(full.wire_request, Some(wire));

    // Keep a large body but make it unreadable as JSON. Scope checks don't use it.
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE inbox_attempt SET wire_request_json=?1 WHERE send_id='send-status'",
                [&prompt],
            )
        })
        .unwrap();
    assert!(store.inbox_attempt_by_send_id("send-status").is_err());
    let authorize = |send_id| {
        RuntimeRunnerHeadSender::require_inbox_send_scope(
            store,
            &binding,
            &json!({"send_id":send_id}),
        )
    };
    for send_id in ["send-status", "send-status-text", "missing", "missing-text"] {
        authorize(send_id).unwrap();
    }
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
        "UPDATE inbox_attempt SET residence_epoch=residence_epoch-1 WHERE send_id='send-status'",
        [],
    )
        })
        .unwrap();
    for send_id in ["send-status", "send-status-text"] {
        assert_eq!(
            authorize(send_id).unwrap_err().code,
            "runner_head_residence_changed"
        );
    }

    let sender = RuntimeRunnerHeadSender(runtime.clone());
    let before = binding_payload_reads_on_this_thread();
    let error = sender
        .queued_status(&binding.agent_id, "send-status")
        .await
        .unwrap_err();
    assert_eq!(error.code, "runner_head_residence_changed");
    assert_eq!(binding_payload_reads_on_this_thread(), before);
}
