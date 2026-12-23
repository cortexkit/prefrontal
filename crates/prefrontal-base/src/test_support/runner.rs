use crate::llm_runner_consumer::send_delivery::SendDeliveryGateCell;
use crate::llm_runner_consumer::{
    parse_subscription_event, ConsumerConnections, LlmRunnerConsumer, LlmRunnerSubscriptionEvent,
    RawCallTransport, RecordedScope, CORE_MODULE_ID, MODULE_ID, OP_SESSION_READ,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use std::{
    collections::{BTreeSet, VecDeque},
    sync::{Arc, Mutex},
};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

pub const NO_DISPLAY_FACTS_DESCRIBE: &[u8] = br#"{"result":{"majors":[],"capabilities":[]}}"#;

pub fn consumer_with_raw_call_transport(
    transport: std::sync::Arc<dyn RawCallTransport>,
) -> LlmRunnerConsumer {
    LlmRunnerConsumer {
        raw_send_requests: Default::default(),
        inbox_step_receipts: Default::default(),
        send_evidence: Default::default(),
        opened_sessions: Default::default(),
        send_policy_logged: Default::default(),
        connections: ConsumerConnections::RawCallTest(transport),
        target: RouteTarget::ManagementSurface {
            module_id: MODULE_ID.to_string(),
        },
        describe_identity: BindIdentity::new(CORE_MODULE_ID, "test-describe"),
        placement: None,
        project_ids: None,
        worker_store: None,
        read_events: Default::default(),
        queued_send_polls: Default::default(),
        session_registrations: crate::entorhinal_sessions::BrocaRegistrations::default(),
        send_delivery_gate: SendDeliveryGateCell::default(),
        role_describe_cache:
            crate::llm_runner_consumer::send_delivery::RoleDescribeCacheCell::default(),
        worker_describe_cache:
            crate::llm_runner_consumer::send_delivery::RoleDescribeCacheCell::default(),
        plan_gate: SendDeliveryGateCell::default().quiet(),
        optional_tools_gate: SendDeliveryGateCell::default().quiet(),
        call_failures: Default::default(),
        outage_tracker: Default::default(),
    }
}

pub fn transcript_claim_consumer_for_test(
    read: std::sync::Arc<dyn Fn(&Value) -> Value + Send + Sync>,
) -> LlmRunnerConsumer {
    struct TranscriptReadTransport(std::sync::Arc<dyn Fn(&Value) -> Value + Send + Sync>);

    impl RawCallTransport for TranscriptReadTransport {
        fn call<'a>(
            &'a self,
            _target: RouteTarget,
            _bind: BindIdentity,
            body: Vec<u8>,
            _options: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                if request["method"] == "role.describe" {
                    return Ok(NO_DISPLAY_FACTS_DESCRIBE.to_vec());
                }
                assert_eq!(request["method"], OP_SESSION_READ);
                Ok(serde_json::to_vec(&json!({"result": (self.0)(&request["params"])})).unwrap())
            })
        }
    }

    consumer_with_raw_call_transport(std::sync::Arc::new(TranscriptReadTransport(read)))
}

/// A store holding one running Broca task bound to `session`, so a refusal Broca returns
/// for that session is written to the task's run state.
pub fn store_with_broca_task(
    scratch: &prefrontal_core_store::ScratchDir,
    session: &str,
) -> Arc<AlfonsoCoreStore> {
    use prefrontal_core::manager::{store::ManagerTaskStore, task_record::RecordTaskInput};
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "scope-refusal-latch",
            scratch.path().join("store.sqlite").to_string_lossy(),
        ))
        .unwrap(),
    );
    let task = store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_scope_refusal".into(),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                substrate: Some("broca".into()),
                ..Default::default()
            },
            1000,
        )
        .unwrap();
    store
        .set_task_session("bg_scope_refusal", session, task.row_version, 1001)
        .unwrap();
    store
}

struct SendIdsCaptured {
    version: &'static str,
    name: &'static str,
}

impl RawCallTransport for SendIdsCaptured {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        request: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&request).unwrap();
            match request["method"].as_str().unwrap() {
                "session.open" => Ok(br#"{"result":{"opened":true}}"#.to_vec()),
                "role.describe" | "session.history" | OP_SESSION_READ => {
                    assert!(request["params"].get("include_display_facts").is_none());
                    Ok(crate::broca_send_ids_samples::reply(
                        self.version,
                        self.name,
                    ))
                }
                method => panic!("unexpected method {method}"),
            }
        })
    }
}

pub fn send_ids_consumer(version: &'static str, name: &'static str) -> LlmRunnerConsumer {
    consumer_with_raw_call_transport(Arc::new(SendIdsCaptured { version, name }))
}

/// Broca's refusal of inline provider tools on a scoped session. A fetch plan
/// is required there, because tool providers need a per-call preset.
pub fn refuse_scoped_inline_tools(
    scope: Option<&subc_client_rs::ScopeSelector>,
    body: &[u8],
) -> Result<(), CallError> {
    if scope.is_none() {
        return Ok(());
    }
    let Ok(request) = serde_json::from_slice::<Value>(body) else {
        return Ok(());
    };
    if request["method"] != "session.send" {
        return Ok(());
    }
    let params = &request["params"];
    let inline_tools = params["tools"]
        .as_array()
        .is_some_and(|tools| !tools.is_empty());
    let has_plan = params.get("plan").is_some_and(|plan| !plan.is_null());
    if inline_tools && !has_plan {
        return Err(CallError::Module(
            serde_json::from_value(json!({
                "code": "scoped_tools_require_plan",
                "message": "scoped provider tools require a fetch plan with per-call presets"
            }))
            .expect("refusal body"),
        ));
    }
    Ok(())
}

/// A Broca whose replies a test computes: `handler` gets the bound session
/// and the whole request (`method`, `params`) and answers with the request's
/// `result`, or with an error body. `role.describe` answers `{}`.
pub type BrocaHandler = Arc<
    dyn Fn(
            String,
            Value,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, Value>> + Send>>
        + Send
        + Sync,
>;

pub struct ScriptedBroca {
    handler: BrocaHandler,
    live: Mutex<BTreeSet<String>>,
    pub description: Mutex<Value>,
    pub describe_replies: Mutex<VecDeque<Vec<u8>>>,
    pub describe_error: Mutex<Option<Value>>,
    pub calls: Mutex<Vec<(RouteTarget, BindIdentity, Value)>>,
    pub scoped_calls: Mutex<Vec<(String, Value, RecordedScope)>>,
}

impl ScriptedBroca {
    pub fn placed_consumer(
        self: &Arc<Self>,
        store: Arc<AlfonsoCoreStore>,
        placement: prefrontal_core::manager::substrate::WorkerPlacement,
    ) -> Arc<LlmRunnerConsumer> {
        Arc::new(
            consumer_with_raw_call_transport(self.clone())
                .with_worker_store(store)
                .with_worker_placement_for_test(placement),
        )
    }

    pub fn new(handler: BrocaHandler) -> Arc<Self> {
        Arc::new(Self {
            handler,
            live: Mutex::default(),
            description: Mutex::new(json!({})),
            describe_replies: Mutex::default(),
            describe_error: Mutex::default(),
            calls: Mutex::default(),
            scoped_calls: Mutex::default(),
        })
    }

    pub fn consumer(self: &Arc<Self>) -> Arc<LlmRunnerConsumer> {
        Arc::new(consumer_with_raw_call_transport(self.clone()))
    }

    pub fn consumer_with_store(
        self: &Arc<Self>,
        store: Arc<AlfonsoCoreStore>,
    ) -> Arc<LlmRunnerConsumer> {
        Arc::new(consumer_with_raw_call_transport(self.clone()).with_worker_store(store))
    }

    pub fn consumer_for_runner(
        self: &Arc<Self>,
        store: Arc<AlfonsoCoreStore>,
        module: &str,
    ) -> Arc<LlmRunnerConsumer> {
        let mut consumer = consumer_with_raw_call_transport(self.clone()).with_worker_store(store);
        consumer.target = RouteTarget::ManagementSurface {
            module_id: module.into(),
        };
        Arc::new(consumer)
    }
}

impl RawCallTransport for ScriptedBroca {
    fn call<'a>(
        &'a self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            self.calls
                .lock()
                .unwrap()
                .push((target, identity.clone(), request.clone()));
            if request["method"] == "role.describe" {
                if let Some(reply) = self.describe_replies.lock().unwrap().pop_front() {
                    return Ok(reply);
                }
                if let Some(error) = self.describe_error.lock().unwrap().clone() {
                    return Err(CallError::Module(serde_json::from_value(error).unwrap()));
                }
                return Ok(serde_json::to_vec(
                    &json!({"result": self.description.lock().unwrap().clone()}),
                )
                .unwrap());
            }
            self.live.lock().unwrap().insert(identity.session.clone());
            match (self.handler)(identity.session.clone(), request).await {
                Ok(result) => Ok(serde_json::to_vec(&json!({ "result": result })).unwrap()),
                Err(body) => Err(CallError::Module(serde_json::from_value(body).unwrap())),
            }
        })
    }

    fn call_scoped<'a>(
        &'a self,
        target: RouteTarget,
        identity: BindIdentity,
        scope: Option<&subc_client_rs::ScopeSelector>,
        body: Vec<u8>,
        options: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        if let Err(error) = refuse_scoped_inline_tools(scope, &body) {
            return Box::pin(async move { Err(error) });
        }
        if let Some(scope) = scope {
            self.scoped_calls.lock().unwrap().push((
                identity.session.clone(),
                serde_json::from_slice(&body).unwrap(),
                RecordedScope::capture(scope),
            ));
        }
        self.call(target, identity, body, options)
    }

    fn close_route<'a>(
        &'a self,
        identity: BindIdentity,
        _subscription: bool,
        _options: subc_client_rs::CloseRouteOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            self.live.lock().unwrap().remove(&identity.session);
        })
    }
}

pub fn event(seq: u64, run: &str, kind: &str, incarnation: &str) -> LlmRunnerSubscriptionEvent {
    parse_subscription_event(
        "worker",
        &serde_json::to_vec(&json!({
            "kind":"control", "cursor":{"wal_seq":seq,"sub_index":0,"incarnation":incarnation},
            "state":"active", "unit":{"type":kind,"run_id":run}
        }))
        .unwrap(),
        false,
    )
    .unwrap()
}
