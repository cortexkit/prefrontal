//! A runner that refuses sends because it is shutting down.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prefrontal_base::llm_runner_consumer::{LlmRunnerConsumer, RawCallTransport};
use prefrontal_base::test_support::runner::consumer_with_raw_call_transport;
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, ErrorBody, RouteTarget};
use tokio::time::Instant;

pub struct DrainingRunner {
    resumes_at: Instant,
    /// Let earlier calls, such as capability discovery, succeed until this method is called.
    first_refusal: Option<&'static str>,
    pub began: Mutex<bool>,
    pub gone: bool,
    pub deadline_before_send: AtomicBool,
    pub accepted: Mutex<Vec<Value>>,
    pub refused: Mutex<Vec<String>>,
}

impl DrainingRunner {
    pub fn new(minutes: u64, first_refusal: Option<&'static str>) -> Arc<Self> {
        Arc::new(Self {
            resumes_at: Instant::now() + Duration::from_secs(minutes * 60),
            first_refusal,
            began: Mutex::new(false),
            gone: false,
            deadline_before_send: AtomicBool::new(false),
            accepted: Mutex::default(),
            refused: Mutex::default(),
        })
    }

    pub fn gone(first_refusal: Option<&'static str>) -> Arc<Self> {
        let mut runner = Self::new(0, first_refusal);
        Arc::get_mut(&mut runner).unwrap().gone = true;
        runner
    }

    pub fn consumer(self: &Arc<Self>) -> LlmRunnerConsumer {
        consumer_with_raw_call_transport(self.clone())
    }
}

impl RawCallTransport for DrainingRunner {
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
            let method = call["method"].as_str().unwrap();
            if method == "session.send" && self.deadline_before_send.swap(false, Ordering::SeqCst) {
                self.refused.lock().unwrap().push(method.into());
                return Err(CallError::NotSent(
                    "the request deadline passed before the request was sent".into(),
                ));
            }
            let mut began = self.began.lock().unwrap();
            *began |= self.first_refusal.is_none_or(|first| method == first);
            if *began && (self.gone || Instant::now() < self.resumes_at) {
                self.refused.lock().unwrap().push(method.into());
                if self.gone {
                    let mut error = ErrorBody::new("target_unavailable", "runner stopped");
                    error.detail = Some(json!({"expected_back": false}));
                    return Err(CallError::Module(error));
                }
                return Err(CallError::Module(ErrorBody::new(
                    "module_reloading",
                    "scripted drain",
                )));
            }
            let reply = match method {
                "role.describe" => serde_json::from_slice(
                    crate::test_runtime::broca::consumer::BROCA_ROLE_DESCRIBE_0_3_214,
                )
                .unwrap(),
                "run.status" => json!({"state":"active","run_id":"live-run"}),
                "session.read" | "session.read_page" => {
                    json!({"messages":[],"lineage_state":{"state":"active","run_id":"live-run"}})
                }
                "session.baseline" => json!({"state":"ready","baseline":{}}),
                "session.send_status" => json!({"state":"unknown"}),
                "session.send" => {
                    self.accepted.lock().unwrap().push(call["params"].clone());
                    json!({"state":"active","run_id":"live-run"})
                }
                "session.release" | "session.retract" | "run.cancel" => json!({}),
                _ => panic!("unexpected scripted runner call {call}"),
            };
            Ok(serde_json::to_vec(&json!({"result":reply})).unwrap())
        })
    }
}
