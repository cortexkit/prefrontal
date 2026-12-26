use crate::test_support::runner::event;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex},
};

#[derive(Default)]
struct Transport {
    calls: Mutex<BTreeMap<String, usize>>,
}

impl crate::llm_runner_consumer::RawCallTransport for Transport {
    fn call<'a>(
        &'a self,
        _: subc_protocol::RouteTarget,
        _: subc_protocol::BindIdentity,
        body: Vec<u8>,
        _: subc_client_rs::CallOptions,
    ) -> std::pin::Pin<
        Box<dyn Future<Output = Result<Vec<u8>, subc_client_rs::CallError>> + Send + 'a>,
    > {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let method = request["method"].as_str().unwrap();
            *self.calls.lock().unwrap().entry(method.into()).or_default() += 1;
            let result = match method {
                "role.describe" => serde_json::from_slice(include_bytes!(
                    "../../../../../test-vectors/broca-role-describe-v1/role_describe.json"
                ))
                .unwrap(),
                "run.status" => json!({"run_id":"r", "state":"active"}),
                "session.read" => json!({"incarnation":"inc", "history_version":1, "messages":[],
                    "lineage_state":{"last_run_id":"r","state":"active"}}),
                _ => panic!("unexpected wire read: {method}"),
            };
            Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
        })
    }
}

#[tokio::test]
async fn shared_run_view_production_readers_report_each_read_and_reuse_by_purpose() {
    use crate::bus::broca_run_events::session_ref_for;
    use prefrontal_core::manager::store::ManagerTaskStore;
    let transport = Arc::new(Transport::default());
    let rt = crate::runtime_tests::runner::llm_runner_consumer::one_shot_runtime_with_transport(
        transport.clone(),
    );
    let store = Arc::clone(&rt.store);
    let row = store
        .record_task(
            &prefrontal_core::manager::task_record::RecordTaskInput {
                background_task_id: "view-task".into(),
                substrate: Some("broca".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                parent_directory: Some("/work/repo".into()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
    store
        .set_task_session("view-task", "worker", row.row_version, 2)
        .unwrap();
    store
        .set_task_substrate_run_json("view-task", Some("{\"active_run_id\":\"r\"}"), 3)
        .unwrap();
    let consumer =
        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
            transport.clone(),
        )
        .with_worker_store(store);
    let hub = &rt.core_ctx.broca_run_events;
    hub.attached();
    consumer.set_read_events(&hub);
    let consumer = Arc::new(consumer);
    rt.work
        .set_llm_runner_consumer_for_test(Arc::clone(&consumer));
    let root = std::path::Path::new("/work/repo");
    let key = session_ref_for(root, "worker");
    crate::subscription_hub::SubscriptionConsumer::observe_control(
        rt.as_ref(),
        "worker",
        None,
        &event(1, "r", "run_started", "inc"),
    );
    assert!(hub.views.revision(&key) > 0);
    // An open stream passes the root it was opened with, so the frame needs no task
    // read: the view is keyed by that root even for a session with no task row.
    let opened = std::path::Path::new("/opened/root");
    let opened_key = session_ref_for(opened, "session-without-task");
    crate::subscription_hub::SubscriptionConsumer::observe_control(
        rt.as_ref(),
        "session-without-task",
        Some(opened),
        &event(1, "r", "run_started", "inc"),
    );
    assert!(hub.views.revision(&opened_key) > 0);
    let task = rt.store.get_task("view-task").unwrap().unwrap();
    for purpose in ["worker_event", "watchdog", "worker_status"] {
        rt.work
            .llm_runner_status_snapshot_for_task_as(
                rt.work_context().ports,
                &task,
                "worker",
                purpose,
            )
            .await
            .unwrap();
    }
    assert_eq!(transport.calls.lock().unwrap()["run.status"], 1);
    let mut transcripts = Vec::new();
    for _ in 0..2 {
        transcripts.push(
            rt.work
                .liveness_transcript_as(&task, "stall_ladder")
                .await
                .unwrap(),
        );
    }
    assert!(Arc::ptr_eq(&transcripts[0], &transcripts[1]));
    assert_eq!(transport.calls.lock().unwrap()["session.read"], 1);
    // These two read only the end of the chat. Each reads it for itself, so that no
    // reader of whole chats is ever given that part instead.
    for purpose in ["delivery_review", "watchdog"] {
        rt.work
            .liveness_transcript_as(&task, purpose)
            .await
            .unwrap();
    }
    assert_eq!(transport.calls.lock().unwrap()["session.read"], 3);
    for _ in 0..2 {
        consumer
            .observed_page(root, "worker", None, 20)
            .await
            .unwrap();
    }
    assert_eq!(transport.calls.lock().unwrap()["session.read"], 4);
    // Completion-gate readers require independent evidence despite a warm view.
    for _ in 0..2 {
        rt.work
            .llm_runner_transcript_for_task(&task, "worker", "completion_gate")
            .await
            .unwrap();
    }
    assert_eq!(transport.calls.lock().unwrap()["session.read"], 6);
    let counts = hub.health()["read_calls"].clone();
    assert_eq!(counts["attached/shared_view.worker_event.read/status"], 1);
    assert_eq!(counts["attached/shared_view.watchdog.reuse/status"], 1);
    assert_eq!(counts["attached/shared_view.worker_status.reuse/status"], 1);
    assert_eq!(
        counts["attached/shared_view.stall_ladder.read/transcript"],
        1
    );
    assert_eq!(counts["attached/delivery_review/session.read"], 1);
    assert_eq!(counts["attached/watchdog/session.read"], 1);
    assert_eq!(
        counts["attached/shared_view.stall_ladder.reuse/transcript"],
        1
    );
    assert_eq!(
        counts["attached/shared_view.transcript_summary.read/page"],
        1
    );
    assert_eq!(
        counts["attached/shared_view.transcript_summary.reuse/page"],
        1
    );
    assert_eq!(counts["attached/completion_gate/session.read"], 2);
}
