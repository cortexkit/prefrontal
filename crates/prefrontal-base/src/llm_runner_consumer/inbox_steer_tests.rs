//! An inbox steer into a running worker inherits the run's fixed settings.

use super::*;
use crate::inbox::broca::BrocaWire;
use prefrontal_core::manager::store::ManagerTaskStore;

/// A runner that admits the first send and advertises runner-owned OAuth.
struct Wire;

impl RawCallTransport for Wire {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let body: Value = serde_json::from_slice(&body).unwrap();
            let result = match body["method"].as_str().unwrap() {
                "role.describe" => {
                    let mut description: Value =
                        cortexkit_role_llm_runner::wire::read_reply(include_bytes!(
                        "../../../../test-vectors/broca-service-tiers-v1/role-describe-live.json"
                    ))
                        .unwrap();
                    description["capabilities"]
                        .as_array_mut()
                        .unwrap()
                        .extend([json!("routed_accounts"), json!("account_route")]);
                    description["routed_accounts"] = json!(["oauth"]);
                    description
                }
                "session.baseline" => json!({"state":"ready", "baseline":{}}),
                OP_RUN_STATUS => json!({"state":"active", "run_id":"r30-run"}),
                OP_SESSION_SEND => json!({"state":"active", "run_id":"r30-run"}),
                method => panic!("unexpected method {method}"),
            };
            Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
        })
    }
}

#[tokio::test]
async fn inbox_steer_inherits_the_active_run_settings_after_rerouting() {
    use crate::effect_dispatch::EffectExecutor;
    use prefrontal_core::manager::task_record::RecordTaskInput;
    let scratch = prefrontal_core_store::ScratchDir::new("r30-inbox-steer");
    let store = crate::test_support::runner::store_with_broca_task(&scratch, "unused");
    let active_pin = json!({"method":"apikey","account":"admitting-key"});
    let model = json!({"providerID":"openai","modelID":"test","auth":active_pin}).to_string();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "r30-worker".into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                substrate: Some("broca".into()),
                model_json: Some(model.clone()),
                routing_json: Some(json!({"decisionID":"run-decision"}).to_string()),
                ..Default::default()
            },
            1000,
        )
        .unwrap();
    let task = store.get_task("r30-worker").unwrap().unwrap();
    store
        .set_task_session("r30-worker", "r30-session", task.row_version, 1001)
        .unwrap();
    let consumer =
        Arc::new(crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(Wire)));
    consumer.role_description(consumer.connection_epoch()).await;
    let executor = LlmRunnerEffectExecutor::new(
        consumer.clone(),
        store.clone(),
        scratch.path().into(),
        Default::default(),
    );
    // The worker's run is admitted under the task's decision at that time.
    let mut first =
        json!({"target_session_id":"r30-session", "parts":[{"type":"text","text":"brief"}]});
    first[SESSION_SEND_FRAME_KEY] = json!(true);
    executor
        .execute_effect("r30-first", "prompt_session", first, Some("in_process"))
        .await
        .unwrap();
    let task = store.get_task("r30-worker").unwrap().unwrap();
    let state = parse_run_state(&task);
    let run = state
        .active_run_id
        .clone()
        .expect("the first send admitted a run");
    let frozen = state.run_sends[&run]
        .request
        .get("route_decision_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    assert_eq!(frozen.as_deref(), Some("run-decision"), "precondition");
    assert_eq!(state.run_sends[&run].request["auth"], active_pin);
    // The task is rerouted while the admitting run is still active.
    let next_model = json!({"providerID":"openai","modelID":"next-model",
        "auth":{"method":"oauth","account":"next-account"},"service_tier_chosen":"fast"});
    assert!(matches!(
        store
            .set_live_task_model_and_routing(
                "r30-worker",
                &next_model.to_string(),
                &json!({"decisionID":"next-decision","service_tier":"fast"}).to_string(),
                task.row_version,
                1002,
            )
            .unwrap(),
        prefrontal_core::manager::store::TaskCasOutcome::Applied { .. }
    ));
    // An awaited-work result, a parent's answer or a notice reaches the running
    // worker as an inbox steer.
    let request = executor
        .inbox_worker_request("r30-worker", "r30-session", "r30-inbox", "a result")
        .unwrap();
    assert_eq!(
        SendDelivery::of_request(&request),
        SendDelivery::Steer,
        "{request}"
    );
    let typed: cortexkit_role_llm_runner::send::SendRequest =
        serde_json::from_value(request.clone()).unwrap();
    // Broca validates a joining send against the active run with the contract's own
    // check: an explicit different decision is invalid_params, and nothing is written.
    assert_eq!(
        typed.check_route_decision_id(Some(frozen.as_deref())),
        Ok(()),
        "the inbox steer would be refused by the run it joins: {request}"
    );
    for field in [
        "route_decision_id",
        "account_route",
        "service_tier",
        "model",
    ] {
        assert!(request.get(field).is_none(), "{field} leaked: {request}");
    }
    assert_eq!(request["auth"], active_pin);

    let queued = BrocaWire::request(
        &executor,
        "r30-worker",
        "r30-session",
        "next-send",
        "a result",
        SendDelivery::Queue,
    )
    .unwrap();
    assert_eq!(SendDelivery::of_request(&queued), SendDelivery::Queue);
    assert_eq!(queued["route_decision_id"], "next-decision");
    assert_eq!(
        queued["account_route"],
        json!({"provider":"openai","model":"next-model"})
    );
    assert_eq!(queued["service_tier"], "fast");
    assert_eq!(
        queued["model"],
        json!({"provider":"openai","model":"next-model"})
    );
    assert_eq!(queued["auth"], json!({"method":"oauth"}));
}
