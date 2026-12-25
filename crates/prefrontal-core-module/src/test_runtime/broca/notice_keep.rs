//! Recorded reads of a session whose notices Broca keeps.

use std::sync::Arc;

use prefrontal_base::llm_runner_consumer::{LlmRunnerConsumer, RawCallTransport, OP_SESSION_READ};
use serde_json::Value;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

macro_rules! sample {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../../../test-vectors/broca-notice-keep-1122/",
            $name
        ))
    };
}

pub const DESCRIBE: &[u8] = sample!("role-describe.json");

pub const READ: &[u8] = sample!("keep-read.json");

pub const DEFAULT_READ: &[u8] = sample!("keep-default-read.json");

pub struct CapturedReply {
    pub method: &'static str,
    pub reply: &'static [u8],
    pub read_display_facts: bool,
}

impl RawCallTransport for CapturedReply {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        bytes: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&bytes).unwrap();
            if self.method == OP_SESSION_READ && request["method"] == "role.describe" {
                return Ok(if self.read_display_facts {
                    DESCRIBE.to_vec()
                } else {
                    br#"{"result":{"majors":[{"version":"llm-runner/v1"}],"capabilities":[]}}"#
                        .to_vec()
                });
            }
            assert_eq!(request["method"], self.method);
            if self.method == OP_SESSION_READ {
                if request["params"]["include_display_facts"] == true {
                    assert!(self.read_display_facts);
                    return Ok(READ.to_vec());
                }
                assert!(request["params"].get("include_display_facts").is_none());
            }
            Ok(self.reply.to_vec())
        })
    }
}

pub fn captured_read_consumer(read_display_facts: bool) -> LlmRunnerConsumer {
    crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(CapturedReply {
        method: OP_SESSION_READ,
        reply: DEFAULT_READ,
        read_display_facts,
    }))
}
