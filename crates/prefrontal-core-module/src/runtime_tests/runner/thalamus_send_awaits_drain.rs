use prefrontal_base::llm_runner_consumer::{LlmRunnerConsumer, RawCallTransport, RunnerSendWait};
use prefrontal_base::test_support::runner::{consumer_with_raw_call_transport, ScriptedBroca};
use prefrontal_core::manager::substrate::WorkerPlacement;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use subc_client_rs::{CallError, CallOptions, ScopeSelector};
use subc_protocol::{BindIdentity, RouteTarget};

pub(crate) const MODULE: &str = "thalamus-harness";
pub(crate) const HARNESS: &str = "opencode2";
pub(crate) const SINCE: i64 = 1_000_500;
pub(crate) const DEADLINE: i64 = 1_660_000;
pub(crate) const SUBMISSION: &str = r#"["prefrontal-core","during-update"]"#;
pub(crate) const SEND: &[u8] =
    include_bytes!("../../../tests/fixtures/thalamus-send-awaits-drain-v1/session-send.json");
pub(crate) const STATUS: &[u8] = include_bytes!(
    "../../../tests/fixtures/thalamus-send-awaits-drain-v1/session-send-status.json"
);

pub(crate) fn describe() -> Value {
    let reply: Value = serde_json::from_slice(include_bytes!(
        "../../llm_runner_consumer/fixtures/thalamus-role-describe.json"
    ))
    .unwrap();
    reply["result"].clone()
}

pub(crate) fn expected_wait() -> RunnerSendWait {
    RunnerSendWait {
        party: "runner".into(),
        reason: "runner_restart".into(),
        since_ms: SINCE,
        deadline_ms: DEADLINE,
    }
}

pub(crate) fn envelope(body: &[u8]) -> Vec<u8> {
    // The sample is the bare RPC result. Add the module RESPONSE envelope without
    // decoding, re-serializing or changing the captured result bytes.
    [b"{\"result\":".as_slice(), body, b"}"].concat()
}

pub(crate) struct DrainTransport {
    fallback: Arc<ScriptedBroca>,
    use_send_sample: bool,
    use_status_sample: bool,
    pub(crate) sends_and_reads: Mutex<Vec<Value>>,
}

impl DrainTransport {
    pub(crate) fn new(
        fallback: Arc<ScriptedBroca>,
        use_send_sample: bool,
        use_status_sample: bool,
    ) -> Arc<Self> {
        *fallback.description.lock().unwrap() = describe();
        Arc::new(Self {
            fallback,
            use_send_sample,
            use_status_sample,
            sends_and_reads: Mutex::default(),
        })
    }

    pub(crate) fn consumer(
        self: &Arc<Self>,
        store: Arc<AlfonsoCoreStore>,
    ) -> Arc<LlmRunnerConsumer> {
        Arc::new(
            consumer_with_raw_call_transport(self.clone())
                .with_worker_store(store)
                .with_worker_placement_for_test(WorkerPlacement::new(MODULE, Some(HARNESS))),
        )
    }
}

type WireReply<'a> = Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>;

impl RawCallTransport for DrainTransport {
    fn call<'a>(
        &'a self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> WireReply<'a> {
        self.call_scoped(target, identity, None, body, options)
    }

    fn call_scoped<'a>(
        &'a self,
        target: RouteTarget,
        identity: BindIdentity,
        scope: Option<&ScopeSelector>,
        body: Vec<u8>,
        options: CallOptions,
    ) -> WireReply<'a> {
        let frame: Value = serde_json::from_slice(&body).unwrap();
        if matches!(
            frame["method"].as_str(),
            Some("session.send" | "session.send_status")
        ) {
            assert_eq!(
                target,
                RouteTarget::ManagementSurface {
                    module_id: MODULE.into()
                }
            );
            self.sends_and_reads.lock().unwrap().push(frame.clone());
        }
        let sample = match frame["method"].as_str() {
            Some("session.send") if self.use_send_sample => Some(SEND),
            Some("session.send_status") if self.use_status_sample => Some(STATUS),
            _ => None,
        };
        match sample {
            Some(bytes) => Box::pin(async move { Ok(envelope(bytes)) }),
            None => self
                .fallback
                .call_scoped(target, identity, scope, body, options),
        }
    }
}
