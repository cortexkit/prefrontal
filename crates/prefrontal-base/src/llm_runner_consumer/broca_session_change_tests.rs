use super::*;
use crate::broca_session_change_fixtures as samples;

struct Captured {
    describe: Vec<u8>,
    send: &'static [u8],
    baseline: &'static [u8],
    calls: std::sync::Mutex<Vec<Value>>,
}

impl RawCallTransport for Captured {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let bytes = match request["method"].as_str().unwrap() {
                "role.describe" => samples::envelope(&self.describe),
                "session.baseline" => samples::envelope(self.baseline),
                "session.send" | "session.send_status" => samples::envelope(self.send),
                other => panic!("unexpected request {other}"),
            };
            self.calls.lock().unwrap().push(request);
            Ok(bytes)
        })
    }
}

fn captured(send: &'static [u8], baseline: &'static [u8]) -> (LlmRunnerConsumer, Arc<Captured>) {
    captured_with_describe(samples::DESCRIBE, send, baseline)
}

fn captured_with_describe(
    describe: &[u8],
    send: &'static [u8],
    baseline: &'static [u8],
) -> (LlmRunnerConsumer, Arc<Captured>) {
    let transport = Arc::new(Captured {
        describe: describe.to_vec(),
        send,
        baseline,
        calls: Default::default(),
    });
    let core = crate::test_support::runner::consumer_with_raw_call_transport(transport.clone());
    (core, transport)
}

#[tokio::test]
async fn broca_plan_notes_worker_describe_and_baseline_readers() {
    use crate::broca_plan_notes_samples as notes;
    let root = Path::new("/work/repo");
    let describe = notes::result(notes::DESCRIBE);
    let before = serde_json::to_vec(&notes::describe_without_plan_notes()).unwrap();
    let initial = json!({"send_id":"send-1","message":"continue","delivery":"steer"});
    for (name, bytes) in notes::BASELINES {
        let (core, transport) = captured_with_describe(notes::DESCRIBE, samples::SENDS[1].1, bytes);
        let (control, _) = captured_with_describe(&before, samples::SENDS[1].1, bytes);
        let projected_before = control
            .prepare_raw_send_in(root, "worker", None, initial.clone())
            .await
            .unwrap();
        core.require_plans_admission().await.unwrap();
        core.require_worker_fit(&Default::default(), root, "worker", WorkerNeeds::Mason)
            .await
            .unwrap();
        assert!(core.optional_tools_advertised().await);
        assert!(core.step_boundary_cancel_advertised().await);
        assert!(control.step_boundary_cancel_advertised().await);
        assert!(core.mode3_feature_advertised("plan_notes").await);
        assert_eq!(core.cached_role_description().as_deref(), Some(&describe));
        let prepared = core
            .prepare_raw_send_in(root, "worker", None, initial.clone())
            .await
            .unwrap();
        // First sends lose their steer mode, so retaining it shows the ready
        // baseline was read as a continuation, not a new admission.
        assert_eq!(
            prepared["delivery"],
            json!(["steer", "idle_start"]),
            "{name}"
        );
        assert_eq!(prepared, projected_before, "{name}");
        assert_eq!(
            core.session_baseline_read(root, "worker", None)
                .await
                .unwrap(),
            crate::fetch_plan::admission::BaselineAnswer::Ready(
                notes::result(bytes)["baseline"].clone()
            ),
            "{name}"
        );
        let calls = transport.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|call| call["method"] == "session.baseline")
                .count(),
            2
        );
        assert!(calls.iter().all(|call| matches!(
            call["method"].as_str(),
            Some("role.describe" | "session.baseline")
        )));
    }
}

#[tokio::test]
async fn broca_plan_notes_worker_records_only_the_applied_refresh() {
    use crate::broca_plan_notes_samples as notes;
    let scratch = prefrontal_core_store::ScratchDir::new("worker-plan-notes-baseline");
    let store = crate::test_support::runner::store_with_broca_task(&scratch, "worker");
    let refreshed = notes::plan(false);
    let mut plan =
        crate::fetch_plan::admission::PlanRecord::from_plan(&notes::plan(true), "first").unwrap();
    let admitted = notes::result(notes::PENDING)["baseline"].clone();
    plan.record_baseline(&notes::plan(true), admitted.clone())
        .unwrap();
    let mut state = LlmRunnerRunState {
        plan: Some(plan),
        refreshed_plan: Some(refreshed.clone()),
        plan_refresh_generation: 1,
        ..Default::default()
    };
    let send_receipt = br#"{"result":{"state":"active","run_id":"run-1"}}"#;
    for (name, bytes) in notes::BASELINES {
        let (core, transport) = captured_with_describe(notes::DESCRIBE, samples::SENDS[1].1, bytes);
        let executor = LlmRunnerEffectExecutor::new(
            Arc::new(core),
            store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        executor
            .record_plan_baseline(
                &mut state,
                &refreshed,
                send_receipt,
                scratch.path(),
                "worker",
                None,
            )
            .await
            .unwrap();
        let observed = notes::result(bytes)["baseline"].clone();
        let expected = if name == &"applied" {
            &observed
        } else {
            &admitted
        };
        assert_eq!(
            state.plan.as_ref().unwrap().baseline.as_ref(),
            Some(expected),
            "{name}"
        );
        let calls = transport.calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "{name}");
        assert_eq!(calls[0]["method"], "session.baseline", "{name}");
    }
}

#[tokio::test]
async fn broca_plan_notes_snapshotless_non_broca_send_policy_reads_ready_baseline() {
    use crate::broca_plan_notes_samples as notes;
    for (name, bytes) in notes::BASELINES {
        let (mut core, transport) =
            captured_with_describe(notes::DESCRIBE, samples::SENDS[1].1, bytes);
        core.target = RouteTarget::ManagementSurface {
            module_id: THALAMUS_MODULE_ID.into(),
        };
        let mut request = json!({"send_id":"send-1","prompt":"continue",
            "model":{"provider":"test","model":"model"},"plan":{"composition_digest":"admitted"}});
        core.apply_wire_send_policy(Path::new("/work/repo"), "worker", None, &mut request)
            .await
            .unwrap();
        assert_eq!(
            request,
            json!({"send_id":"send-1","prompt":"continue"}),
            "{name}"
        );
        let calls = transport.calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "{name}");
        assert_eq!(calls[0]["method"], "session.baseline", "{name}");
    }
}

#[tokio::test]
async fn broca_session_change_consumer_send_and_follow_up() {
    for (name, bytes) in samples::SENDS {
        let (core, transport) = captured(bytes, samples::BASELINES[0].1);
        let response = core
            .send_frozen(
                Path::new("/work/repo"),
                "worker",
                r#"{"send_id":"send-1","prompt":"hello"}"#,
            )
            .await
            .unwrap();
        assert_eq!(
            response,
            LlmRunnerSendResponse::Active {
                run_id: "run-1".into()
            },
            "{name}"
        );
        let followed = core
            .follow_send(Path::new("/work/repo"), "worker", "send-1", None, None)
            .await
            .unwrap();
        assert_eq!(followed, response, "{name}");
        let calls = transport.calls.lock().unwrap();
        assert!(calls.iter().any(|call| call["method"] == "session.send"));
        assert!(calls
            .iter()
            .any(|call| call["method"] == "session.send_status"));
    }
}

#[tokio::test]
async fn frozen_knowhow_search_lane_falls_back_to_plain_send() {
    use crate::short_model_calls::{for_lane, FROZEN_LANE_KEY};

    let send = json!({"send_id":"send-1","prompt":"hello",
        "model":{"provider":"test","model":"model","variant":"low"}});
    let mut stored = send.clone();
    stored[FROZEN_LANE_KEY] = json!("knowhow.search");
    assert!(for_lane(stored[FROZEN_LANE_KEY].as_str().unwrap()).is_none());

    async fn send_on_wire(request: Value) -> Value {
        let (core, transport) = captured(samples::SENDS[0].1, samples::BASELINES[0].1);
        let response = core
            .send_frozen(Path::new("/work/repo"), "worker", &request.to_string())
            .await
            .unwrap();
        assert_eq!(
            response,
            LlmRunnerSendResponse::Active {
                run_id: "run-1".into()
            }
        );
        let calls = transport.calls.lock().unwrap();
        let mut sends = calls.iter().filter(|call| call["method"] == "session.send");
        let params = sends.next().expect("expected session.send")["params"].clone();
        assert!(sends.next().is_none(), "expected only one session.send");
        params
    }

    let fallback = send_on_wire(stored).await;
    assert!(fallback.get(FROZEN_LANE_KEY).is_none());
    assert_eq!(fallback, send_on_wire(send).await);
}

#[tokio::test]
async fn broca_session_change_worker_effect_and_recorded_replay() {
    use crate::effect_dispatch::EffectExecutor;
    use prefrontal_core::effects::DispatchOutcome;
    use prefrontal_core::manager::store::ManagerTaskStore;

    for (name, bytes) in samples::SENDS {
        let scratch = prefrontal_core_store::ScratchDir::new("broca-session-change-effect");
        let store = crate::test_support::runner::store_with_broca_task(&scratch, "worker");
        let state = LlmRunnerRunState {
            plan: Some(crate::fetch_plan::admission::PlanRecord {
                identity: "existing-plan".into(),
                composition_digest: "existing-digest".into(),
                send_id: "prior-send".into(),
                baseline: Some(samples::result(samples::BASELINES[0].1)["baseline"].clone()),
                granted_capabilities: vec![],
            }),
            ..Default::default()
        };
        store
            .set_task_substrate_run_json(
                "bg_scope_refusal",
                Some(&serde_json::to_string(&state).unwrap()),
                1002,
            )
            .unwrap();
        let (core, transport) = captured(bytes, samples::BASELINES[0].1);
        let executor = LlmRunnerEffectExecutor::new(
            Arc::new(core.with_worker_store(store.clone())),
            store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        let (outcome, _) = executor
            .execute_effect(
                "follow-up",
                "prompt_session",
                json!({
                    "target_session_id":"worker", "parts":[{"type":"text","text":"Continue"}],
                    "model":{"providerID":"openai","modelID":"gpt-5"}
                }),
                None,
            )
            .await
            .unwrap();
        assert!(
            matches!(outcome, DispatchOutcome::Result { .. }),
            "{name}: {outcome:?}"
        );
        let before = parse_run_state(&store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert_eq!(before.current_run_id(), Some("run-1"), "{name}");
        let recorded = before.run_sends.get("run-1").unwrap();
        executor
            .resend_recorded_send("worker", recorded)
            .await
            .unwrap();
        let after = parse_run_state(&store.get_task("bg_scope_refusal").unwrap().unwrap());
        assert_eq!(after.run_sends["run-1"], *recorded, "{name}");
        assert_eq!(after.plan, before.plan, "{name}");
        let calls = transport.calls.lock().unwrap();
        let sends: Vec<_> = calls
            .iter()
            .filter(|call| call["method"] == "session.send")
            .collect();
        assert_eq!(sends.len(), 2, "{name}");
        assert_eq!(sends[0]["params"], sends[1]["params"], "{name}");
    }
}

#[tokio::test]
async fn broca_session_change_consumer_baseline_reader_and_reopened_session() {
    for (name, bytes) in samples::BASELINES {
        let (core, transport) = captured(samples::SENDS[1].1, bytes);
        // The first send after a core restart must not reopen an already admitted session.
        let params = core
            .prepare_raw_send_in(
                Path::new("/work/repo"),
                "worker",
                None,
                json!({"send_id":"send-1","prompt":"hello"}),
            )
            .await
            .unwrap();
        assert!(params.get("session_class").is_none(), "{name}");
        let answer = core
            .session_baseline_read(Path::new("/work/repo"), "worker", None)
            .await
            .unwrap();
        assert_eq!(
            answer,
            crate::fetch_plan::admission::BaselineAnswer::Ready(
                samples::result(bytes)["baseline"].clone()
            ),
            "{name}"
        );
        assert!(transport
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call["method"] == "session.baseline"));
    }
}

#[tokio::test]
async fn broca_session_change_consumer_capability_discovery() {
    let (core, transport) = captured(samples::SENDS[1].1, samples::BASELINES[0].1);
    core.require_plans_admission().await.unwrap();
    assert!(core.plans_advertised().await);
    assert!(core.optional_tools_advertised().await);
    assert!(core.mode3_feature_advertised("session_change").await);
    assert!(core.mode3_feature_advertised("send_status").await);
    assert!(!core.mode3_feature_advertised("user_commands").await);
    let role = core
        .role_description(core.connection_epoch())
        .await
        .unwrap();
    assert_eq!(*role, samples::result(samples::DESCRIBE));
    assert!(core.plans_advertised().await);
    assert!(core.optional_tools_advertised().await);
    // Each admission gate probes once; repeated checks reuse that gate's result.
    assert_eq!(
        transport
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == "role.describe")
            .count(),
        2
    );
}

#[test]
fn broca_session_change_send_reply_decoder_preserves_admission() {
    for (name, bytes) in samples::SENDS {
        let reply = decode_send_reply_envelope("session.send", &samples::envelope(bytes)).unwrap();
        assert_eq!(
            reply,
            LlmRunnerSendReply {
                response: LlmRunnerSendResponse::Active {
                    run_id: "run-1".into()
                },
                delivered: None,
                unreceipted_run_id: Some("run-1".into()),
                correlation: LlmRunnerSendCorrelation {
                    run_id: Some("run-1".into()),
                    ..Default::default()
                },
            },
            "{name}"
        );
        let response: LlmRunnerSendResponse = serde_json::from_slice(bytes).unwrap();
        assert_eq!(response, reply.response, "{name}");
    }
}

#[test]
fn broca_session_change_model_mismatch_is_permanent_without_class() {
    let refusal: Value = serde_json::from_slice(samples::MISMATCH).unwrap();
    for detail in [
        Some(refusal["detail"].clone()),
        None,
        Some(json!({"class": "transient"})),
    ] {
        let mut body: subc_protocol::ErrorBody = serde_json::from_value(refusal.clone()).unwrap();
        body.detail = detail.clone();
        assert!(!refused_send::retryable_send_refusal(&body));
        let error = LlmRunnerConsumerError::Module {
            method: "session.send".into(),
            code: refusal["code"].as_str().unwrap().into(),
            message: refusal["message"].as_str().unwrap().into(),
            detail,
        };
        assert!(is_permanent_send_refusal(&error), "{error:?}");
    }
}
