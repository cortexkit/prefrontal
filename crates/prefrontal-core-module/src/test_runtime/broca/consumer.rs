//! Broca's consumer on a transport that records what it was asked.

use std::sync::Arc;

use prefrontal_base::llm_runner_consumer::{
    LlmRunnerConsumer, RawCallTransport, OP_RUN_CANCEL, OP_SESSION_RETRACT, OP_SESSION_SEND,
};
use prefrontal_base::test_support::runner::consumer_with_raw_call_transport;
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

pub const BROCA_REQUEST_INVALID_GOLDEN: &[u8] = include_bytes!(
    "../../../../../test-vectors/broca-request-invalid-v1/run_status.request_invalid_openai.json"
);

pub const BROCA_ROLE_DESCRIBE_0_3_214: &[u8] =
    include_bytes!("../../../../../test-vectors/broca-role-describe-v1/role_describe.json");

pub struct CapturedAbortCall {
    pub method: String,
    pub params: Value,
    pub bind: BindIdentity,
    pub options: CallOptions,
}

#[derive(Default)]
pub struct CapturingAbortTransport {
    pub calls: std::sync::Mutex<Vec<CapturedAbortCall>>,
    scope_owner_mismatch_method: std::sync::Mutex<Option<String>>,
    pub describe: std::sync::Mutex<Value>,
    pub cancel_reply: std::sync::Mutex<Option<Vec<u8>>>,
}

impl CapturingAbortTransport {
    pub fn scope_owner_mismatch_for(method: &str) -> Self {
        Self {
            calls: std::sync::Mutex::new(Vec::new()),
            scope_owner_mismatch_method: std::sync::Mutex::new(Some(method.to_string())),
            describe: std::sync::Mutex::new(json!({})),
            cancel_reply: std::sync::Mutex::new(None),
        }
    }

    pub fn take_calls(&self) -> Vec<CapturedAbortCall> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }
}

impl RawCallTransport for CapturingAbortTransport {
    fn call<'a>(
        &'a self,
        _target: RouteTarget,
        bind: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).expect("valid raw call body");
            let method = request["method"].as_str().expect("method").to_string();
            self.calls.lock().unwrap().push(CapturedAbortCall {
                method: method.clone(),
                params: request["params"].clone(),
                bind,
                options,
            });
            if self.scope_owner_mismatch_method.lock().unwrap().as_deref() == Some(method.as_str())
            {
                return Err(CallError::Module(
                    serde_json::from_slice(include_bytes!(
                        "../../../tests/fixtures/broca/scope_owner_mismatch.cancel.json"
                    ))
                    .expect("the captured Broca owner refusal is an error body"),
                ));
            }
            match method.as_str() {
                "role.describe" => Ok(serde_json::to_vec(
                    &json!({"result":self.describe.lock().unwrap().clone()}),
                )
                .unwrap()),
                OP_SESSION_RETRACT => Ok(br#"{"result":"retracted"}"#.to_vec()),
                OP_SESSION_SEND => {
                    Ok(br#"{"result":{"state":"active","run_id":"run-panel"}}"#.to_vec())
                }
                OP_RUN_CANCEL => self
                    .cancel_reply
                    .lock()
                    .unwrap()
                    .clone()
                    .map(Ok)
                    .unwrap_or_else(|| Ok(br#"{"result":"ack"}"#.to_vec())),
                other => panic!("unexpected fake Broca call {other}"),
            }
        })
    }
}

pub fn consumer_with_capturing_abort_transport(
    transport: std::sync::Arc<CapturingAbortTransport>,
) -> LlmRunnerConsumer {
    consumer_with_raw_call_transport(transport)
}

pub fn plan_consumer_for_test(available: bool) -> LlmRunnerConsumer {
    let transport = std::sync::Arc::new(CapturingAbortTransport::default());
    if available {
        *transport.describe.lock().unwrap() =
            serde_json::from_slice(BROCA_ROLE_DESCRIBE_0_3_214).unwrap();
    }
    consumer_with_capturing_abort_transport(transport)
}

pub fn one_shot_runtime_with_transport(
    transport: Arc<dyn RawCallTransport>,
) -> Arc<crate::manager_runtime::ManagerRuntime> {
    let scratch = prefrontal_test_support::ScratchDir::new("oneshot-owner-mismatch");
    let directory = scratch.path().to_path_buf();
    let descriptor = prefrontal_core_store::dev_descriptor(
        "oneshot-owner-mismatch-test",
        directory.join("store.db").to_string_lossy().to_string(),
    );
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&descriptor)
            .expect("open one-shot test store")
            .with_test_scratch(scratch),
    );
    let runtime = Arc::new(crate::manager_runtime::ManagerRuntime::new_for_tests(
        store,
        directory.join("conn.json"),
        directory.join("store.db"),
        directory,
    ));
    runtime
        .work
        .set_llm_runner_consumer_for_test(Arc::new(consumer_with_raw_call_transport(transport)));
    runtime
}
