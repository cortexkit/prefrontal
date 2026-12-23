use crate::effect_dispatch::EffectExecutor;
use crate::llm_runner_consumer::{
    now_ms, parse_run_state, LlmRunnerEffectExecutor, LlmRunnerRunState, RawCallTransport,
    SendDelivery, SessionSendFrame, OP_RUN_STATUS, OP_SESSION_READ, OP_SESSION_SEND,
};
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::{json, Value};
use std::sync::Arc;
use std::sync::Mutex;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

#[derive(Default)]
struct CutRun {
    sends: Mutex<Vec<Value>>,
    cut: Mutex<bool>,
    landed: bool,
    step_receipt: bool,
    permanent_read_refusal: bool,
    interrupted: bool,
}

impl RawCallTransport for CutRun {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let call: Value = serde_json::from_slice(&body).unwrap();
            let result = match call["method"].as_str().unwrap() {
                "role.describe" => json!({"majors":[{"version":"llm-runner/v1"}],
                    "capabilities":if self.interrupted { vec!["delivery_order", "step_boundary_cancel", "send_status"] }
                        else { vec!["delivery_order", "step_boundary_cancel"] }}),
                "session.send_status" if self.interrupted => {
                    json!({"state":"not_delivered", "reason":"run_ended"})
                }
                OP_SESSION_SEND => {
                    let params = call["params"].clone();
                    self.sends.lock().unwrap().push(params.clone());
                    if SendDelivery::of_request(&params) == SendDelivery::Steer {
                        if self.step_receipt {
                            json!({"state":"active", "run_id":"cut-run", "delivered":{"as":"step", "ref":"step-181"}})
                        } else {
                            json!({"state":"active", "run_id":"cut-run"})
                        }
                    } else {
                        json!({"state":"active", "run_id":"opening-run", "delivered":{"as":"turn", "ref":"opening-run"}})
                    }
                }
                OP_RUN_STATUS => {
                    if *self.cut.lock().unwrap() {
                        if self.permanent_read_refusal {
                            json!({"state":"cancelled", "run_id":"cut-run", "reason":"cancelled"})
                        } else {
                            // Terminal array order is deliberately unrelated to acceptance order.
                            json!({"state":if self.interrupted { "interrupted" } else { "cancelled" }, "run_id":"cut-run", "reason":if self.interrupted { "interrupted" } else { "cancelled" },
                                "undelivered_steers":if self.landed { Vec::<String>::new() } else {
                                    self.sends.lock().unwrap().iter().filter(|send| SendDelivery::of_request(send) == SendDelivery::Steer)
                                        .rev().map(|send| send["send_id"].as_str().unwrap().to_owned()).collect() }})
                        }
                    } else {
                        json!({"state":"active", "run_id":"cut-run"})
                    }
                }
                OP_SESSION_READ => {
                    if self.permanent_read_refusal {
                        return Err(CallError::Module(serde_json::from_value(json!({
                            "code":"history_unreachable", "message":"history unavailable", "detail":{"class":"permanent"}
                        })).unwrap()));
                    }
                    json!({"history_version":1,"incarnation":"cut-record","messages":[], "lineage_state":{"state":"active", "last_run_id":"cut-run"}})
                }
                "run.cancel" => json!({"state":"ack"}),
                "session.baseline" => {
                    json!({"state":"ready", "baseline":{"items":[],"tool_names":[]}})
                }
                other => panic!("unexpected cut-run call {other}"),
            };
            Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
        })
    }
}

enum Continuation {
    Resume,
    OwnerPrompt,
    None,
}

enum SteerEvidence {
    Undelivered,
    TerminalLanded,
    StepLanded,
    Refused,
}

async fn specimen(next: Continuation, resume_before_cut: bool, evidence: SteerEvidence) {
    let landed = matches!(
        evidence,
        SteerEvidence::TerminalLanded | SteerEvidence::StepLanded
    );
    let refusal = matches!(evidence, SteerEvidence::Refused);
    let with_resume = !matches!(next, Continuation::None);
    let scratch = prefrontal_test_support::ScratchDir::new("steer-cut-opening");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "steer-cut-opening",
            scratch.path().join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    let model = json!({"providerID":"openai", "modelID":"gpt-5"});
    let task = store
        .record_task(
            &RecordTaskInput {
                background_task_id: "cut-worker".into(),
                parent_session_id: Some("head".into()),
                parent_directory: Some(scratch.path().to_string_lossy().into()),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                owner_provider_id: Some("substrate:broca".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                model_json: Some(model.to_string()),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store
        .set_task_session("cut-worker", "worker", task.row_version, now_ms())
        .unwrap();
    let state = LlmRunnerRunState {
        active_run_id: Some("cut-run".into()),
        latest_run_id: Some("cut-run".into()),
        session_send_frame: Some(SessionSendFrame::capture(
            &json!({"model":model, "work_class":"mason"}),
        )),
        plan: Some(crate::fetch_plan::admission::PlanRecord {
            identity: "loaded".into(),
            composition_digest: "composition".into(),
            send_id: "initial".into(),
            baseline: Some(json!({})),
            granted_capabilities: vec![],
        }),
        ..Default::default()
    };
    store
        .set_task_substrate_run_json(
            "cut-worker",
            Some(&serde_json::to_string(&state).unwrap()),
            now_ms(),
        )
        .unwrap();
    let wire = Arc::new(CutRun {
        landed,
        step_receipt: matches!(evidence, SteerEvidence::StepLanded),
        permanent_read_refusal: refusal,
        ..Default::default()
    });
    let consumer = Arc::new(
        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
            wire.clone(),
        ),
    );
    let runtime = Arc::new(crate::manager_runtime::ManagerRuntime::new_for_tests(
        store.clone(),
        scratch.path().join("conn.json"),
        scratch.path().join("store.db"),
        scratch.path().to_owned(),
    ));
    runtime
        .work
        .set_llm_runner_consumer_for_test(consumer.clone());
    let executor = LlmRunnerEffectExecutor::new(
        consumer,
        store.clone(),
        scratch.path().to_owned(),
        Arc::new(tokio::sync::Mutex::new(std::collections::HashMap::new())),
    );
    let texts = [
        ("steer-01L8", "continue the design"),
        ("steer-012Q", "vendor the dependency"),
    ];
    for (id, text) in texts {
        let result = runtime
            .dispatch(
                "manager.prompt",
                json!({
                    "backgroundTaskId":"cut-worker", "prompt":text, "idempotencyKey":id
                }),
            )
            .await
            .unwrap();
        assert_eq!(result["ok"], true, "{result}");
    }
    assert_eq!(
        wire.sends.lock().unwrap().len(),
        2,
        "both steers must be accepted before the cut"
    );
    let admitted = parse_run_state(&store.get_task("cut-worker").unwrap().unwrap());
    if matches!(evidence, SteerEvidence::StepLanded) {
        assert!(
            admitted.pending_steers.is_empty(),
            "step landing receipts must settle before pause"
        );
        assert_eq!(admitted.completed_steers.len(), 2);
    } else {
        assert_eq!(
            admitted.pending_steers.len(),
            2,
            "terminal evidence must reconcile actual pending admissions"
        );
    }
    runtime
        .dispatch(
            "manager.pause",
            json!({"backgroundTaskId":"cut-worker", "callerSessionID":"head"}),
        )
        .await
        .unwrap();
    if !resume_before_cut {
        *wire.cut.lock().unwrap() = true;
    }
    if with_resume {
        let reply = if matches!(next, Continuation::OwnerPrompt) {
            store
                .end_task_pause("cut-worker", "external_cancel", now_ms())
                .unwrap();
            runtime.dispatch("manager.prompt", json!({"backgroundTaskId":"cut-worker", "prompt":"report only; do not edit", "idempotencyKey":"later-owner-prompt"})).await.unwrap()
        } else {
            runtime.dispatch("manager.resume", json!({"backgroundTaskId":"cut-worker", "callerSessionID":"head", "prompt":"report only; do not edit"})).await.unwrap()
        };
        if matches!(next, Continuation::Resume) && !resume_before_cut && !refusal && !landed {
            assert_eq!(
                reply["earlierUndeliveredSteersFolded"],
                if landed { 0 } else { 2 },
                "{reply}"
            );
            assert!(reply["rendered_text"]
                .as_str()
                .unwrap()
                .contains("earlier undelivered steers folded"));
        }
        if resume_before_cut {
            assert_eq!(
                wire.sends.lock().unwrap().len(),
                2,
                "resume must be held locally until the cut has delivery evidence"
            );
        }
    } else {
        // Remove the owner hold to simulate cancellation without a manager pause;
        // accepted instructions still need ordered recovery.
        store
            .end_task_pause("cut-worker", "external_cancel", now_ms())
            .unwrap();
    }
    *wire.cut.lock().unwrap() = true;
    for _ in 0..3 {
        for (id, text) in texts {
            executor.execute_effect(id, "prompt_session", json!({
                "target_session_id":"worker", "parts":[{"type":"text", "text":text}], "substrate_send_delivery":"steer"
            }), None).await.unwrap();
        }
    }
    let sends = wire.sends.lock().unwrap().clone();
    assert_eq!(
        sends.len(),
        if refusal && !with_resume { 2 } else { 3 },
        "exactly one opening message after the cut: {sends:?}"
    );
    if !refusal {
        let opening = sends[2]["prompt"].as_str().unwrap();
        if !landed {
            assert!(
                opening.find(texts[0].1).unwrap() < opening.find(texts[1].1).unwrap(),
                "acceptance order: {opening}"
            );
            assert_eq!(opening.matches("Earlier instruction from the owner that never reached the worker (sent at ").count(), 2, "{opening}");
            if with_resume {
                assert!(
                    opening.find(texts[1].1).unwrap()
                        < opening.find("report only; do not edit").unwrap()
                );
                assert!(opening.contains("Latest instruction from the owner (takes precedence where instructions conflict):"));
            }
        } else {
            for (_, text) in texts {
                assert!(
                    !opening.contains(text),
                    "landed instructions must not be revived: {opening}"
                );
            }
        }
        for (id, _) in texts {
            assert_eq!(sends.iter().filter(|send| send["send_id"] == id).count(), 1);
        }
        use prefrontal_core::effects::{store::EffectStore, types::EffectStatus};
        for (id, _) in texts {
            assert_eq!(
                store.get_intent(id).unwrap().unwrap().status,
                EffectStatus::Completed,
                "folded effects settle only on the opening's delivery evidence"
            );
        }
        for turn in 0..2 {
            executor.execute_effect(&format!("later-turn-{turn}"), "prompt_session", json!({
                "target_session_id":"worker", "parts":[{"type":"text", "text":format!("later turn {turn}")}]
            }), None).await.unwrap();
            for (id, text) in texts {
                executor.execute_effect(id, "prompt_session", json!({"target_session_id":"worker", "parts":[{"type":"text", "text":text}]}), None).await.unwrap();
            }
        }
        let sends = wire.sends.lock().unwrap();
        assert_eq!(
            sends.len(),
            5,
            "two later turns must not drain independent steer revivals"
        );
        assert!(sends[3..].iter().all(|send| !send["send_id"]
            .as_str()
            .unwrap()
            .starts_with("broca-undelivered-steer-")));
        for (_, text) in texts {
            assert!(sends[3..]
                .iter()
                .all(|send| !send["prompt"].as_str().unwrap().contains(text)));
        }
    } else {
        let state = parse_run_state(&store.get_task("cut-worker").unwrap().unwrap());
        if with_resume {
            let opening = sends[2]["prompt"].as_str().unwrap();
            assert!(opening.contains("report only; do not edit"));
            assert!(texts.iter().all(|(_, text)| !opening.contains(text)),
                "unresolved earlier steers must not be replayed, but must not block the explicit continuation");
        }
        assert!(
            !state.unknown_send_ids.is_empty(),
            "permanent read refusal is unknown, never absent"
        );
    }
}

#[tokio::test]
async fn cut_steers_fold_in_acceptance_order_before_resume() {
    specimen(Continuation::Resume, false, SteerEvidence::Undelivered).await;
}
#[tokio::test]
async fn cut_steers_without_resume_share_one_opening() {
    specimen(Continuation::None, false, SteerEvidence::Undelivered).await;
}
#[tokio::test]
async fn resume_queued_before_cut_waits_and_folds_steers() {
    specimen(Continuation::Resume, true, SteerEvidence::Undelivered).await;
}
#[tokio::test]
async fn landed_steers_are_never_folded_after_pause() {
    specimen(Continuation::Resume, false, SteerEvidence::TerminalLanded).await;
}
#[tokio::test]
async fn landed_step_receipts_are_never_folded_after_pause() {
    specimen(Continuation::Resume, false, SteerEvidence::StepLanded).await;
}
#[tokio::test]
async fn refused_landing_read_never_revives_steers() {
    specimen(Continuation::Resume, false, SteerEvidence::Refused).await;
}
#[tokio::test]
async fn later_owner_prompt_folds_cut_steers_before_its_latest_instruction() {
    specimen(Continuation::OwnerPrompt, false, SteerEvidence::Undelivered).await;
}

#[tokio::test]
async fn interrupted_recovery_replays_admitted_steers_once_in_the_next_turn() {
    let scratch = prefrontal_test_support::ScratchDir::new("interrupted-steer-recovery");
    let database = scratch.path().join("store.db");
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "interrupted-steer-recovery",
            database.to_string_lossy(),
        ))
        .unwrap(),
    );
    let now = now_ms();
    let task = store
        .record_task(
            &RecordTaskInput {
                background_task_id: "cut-worker".into(),
                parent_session_id: Some("head".into()),
                parent_directory: Some(scratch.path().to_string_lossy().into()),
                agent: Some("mason".into()),
                substrate: Some("broca".into()),
                owner_provider_id: Some("substrate:broca".into()),
                status_snapshot: "running".into(),
                task_state: Some("running".into()),
                model_json: Some(json!({"providerID":"openai", "modelID":"gpt-5"}).to_string()),
                ..Default::default()
            },
            now,
        )
        .unwrap();
    store
        .set_task_session("cut-worker", "worker", task.row_version, now)
        .unwrap();
    let state = LlmRunnerRunState {
        active_run_id: Some("cut-run".into()),
        latest_run_id: Some("cut-run".into()),
        session_send_frame: Some(SessionSendFrame::capture(&json!({
            "model":{"providerID":"openai", "modelID":"gpt-5"}, "work_class":"mason"}))),
        plan: Some(crate::fetch_plan::admission::PlanRecord {
            identity: "loaded".into(),
            composition_digest: "composition".into(),
            send_id: "initial".into(),
            baseline: Some(json!({})),
            granted_capabilities: vec![],
        }),
        ..Default::default()
    };
    store
        .set_task_substrate_run_json(
            "cut-worker",
            Some(&serde_json::to_string(&state).unwrap()),
            now,
        )
        .unwrap();
    let wire = Arc::new(CutRun {
        interrupted: true,
        ..Default::default()
    });
    let consumer = Arc::new(
        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
            wire.clone(),
        ),
    );
    let runtime = Arc::new(crate::manager_runtime::ManagerRuntime::new_for_tests(
        store.clone(),
        scratch.path().join("conn.json"),
        database,
        scratch.path().to_owned(),
    ));
    runtime
        .work
        .set_llm_runner_consumer_for_test(consumer.clone());
    let steers = [
        ("steer-03", "first research answer"),
        ("steer-01", "second research answer"),
        ("steer-02", "third research answer"),
    ];
    for (id, text) in steers {
        let result = runtime
            .dispatch(
                "manager.prompt",
                json!({"backgroundTaskId":"cut-worker", "prompt":text, "idempotencyKey":id}),
            )
            .await
            .unwrap();
        assert_eq!(result["ok"], true, "{result}");
    }
    assert_eq!(
        parse_run_state(&store.get_task("cut-worker").unwrap().unwrap())
            .pending_steers
            .len(),
        3
    );
    *wire.cut.lock().unwrap() = true;
    let snapshot = consumer
        .status_snapshot(scratch.path(), "worker", Some("cut-run"))
        .await
        .unwrap();
    for pass in 0..4 {
        let task = store.get_task("cut-worker").unwrap().unwrap();
        runtime
            .work
            .worker_liveness_apply_broca_terminal(
                runtime.work_context().ports,
                &task,
                &snapshot,
                now + pass * 300_000,
                false,
            )
            .await;
    }
    let sends = wire.sends.lock().unwrap();
    assert_eq!(
        sends.len(),
        4,
        "three admitted steers and exactly one continuation: {sends:?}"
    );
    let opening = sends[3]["prompt"].as_str().unwrap();
    for (_, text) in steers {
        assert_eq!(
            opening.matches(text).count(),
            1,
            "each answer lands once: {opening}"
        );
    }
    assert!(opening.find(steers[0].1).unwrap() < opening.find(steers[1].1).unwrap());
    assert!(opening.find(steers[1].1).unwrap() < opening.find(steers[2].1).unwrap());
    assert!(sends[3]["send_id"]
        .as_str()
        .unwrap()
        .starts_with("broca-interrupt-resume-"));
    let state = parse_run_state(&store.get_task("cut-worker").unwrap().unwrap());
    assert!(state.pending_steers.is_empty());
    for (id, _) in steers {
        assert!(state.completed_steers.iter().any(|done| done == id));
    }
}
