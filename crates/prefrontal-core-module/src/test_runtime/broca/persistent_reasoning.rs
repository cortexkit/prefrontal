//! Recorded runs whose reasoning items stay in the session.

use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;

use prefrontal_base::llm_runner_consumer::{LlmRunnerConsumer, RawCallTransport};
use serde_json::Value;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

pub struct Capture {
    pub name: &'static str,
    pub read: &'static [u8],
    pub history: Option<&'static [u8]>,
    pub head: &'static [u8],
    pub status: &'static [u8],
    pub result: Option<&'static [u8]>,
    pub subscribe: &'static [u8],
    pub answer: &'static str,
}

macro_rules! run_capture {
    ($name:literal, $answer:literal) => {
        Capture {
            name: $name,
            read: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/broca-persistent-reasoning-v1/",
                $name,
                ".session_read.json"
            )),
            history: Some(include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/broca-persistent-reasoning-v1/",
                $name,
                ".session_history.json"
            ))),
            head: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/broca-persistent-reasoning-v1/",
                $name,
                ".session_head.json"
            )),
            status: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/broca-persistent-reasoning-v1/",
                $name,
                ".run_status.json"
            )),
            result: Some(include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/broca-persistent-reasoning-v1/",
                $name,
                ".run_result.json"
            ))),
            subscribe: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/broca-persistent-reasoning-v1/",
                $name,
                ".subscribe.jsonl"
            )),
            answer: $answer,
        }
    };
}

pub static API_DEADLINE: Capture = run_capture!("api_deadline", "Partial findings so far");

pub static CHATGPT: Capture = run_capture!("chatgpt", "Measured; the work took under a second.");

pub const SESSION: &str = "captured-reasoning-session";

pub fn root() -> &'static Path {
    Path::new("/synthetic")
}

impl Capture {
    pub fn consumer(&'static self) -> LlmRunnerConsumer {
        prefrontal_base::test_support::runner::consumer_with_raw_call_transport(Arc::new(self))
    }
}

impl RawCallTransport for &'static Capture {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        request: Vec<u8>,
        _: CallOptions,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>> {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&request).unwrap();
            let reply = match request["method"].as_str().unwrap() {
                "session.read" => self.read,
                "session.history" => {
                    assert_eq!(request["params"]["form"], "raw");
                    self.history.expect("no session.history capture")
                }
                "session.head" => self.head,
                "run.status" => self.status,
                "run.result" => self.result.expect("no run.result capture"),
                "role.describe" => br#"{"result":{"capabilities":[]}}"#,
                method => panic!("{}: unexpected method {method}", self.name),
            };
            Ok(reply.to_vec())
        })
    }
}
