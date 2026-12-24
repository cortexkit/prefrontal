use super::*;
use crate::broca_turn_system_samples as samples;

struct Captured {
    revision: &'static str,
    head: &'static str,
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
                "role.describe" => samples::bytes(self.revision, "role-describe"),
                "session.head" => samples::bytes(self.revision, self.head),
                "session.send" => samples::bytes(self.revision, "session-send"),
                other => panic!("unexpected sample request {other}"),
            };
            self.calls.lock().unwrap().push(request);
            Ok(bytes.to_vec())
        })
    }
}

fn captured(revision: &'static str, head: &'static str) -> (Arc<LlmRunnerConsumer>, Arc<Captured>) {
    let transport = Arc::new(Captured {
        revision,
        head,
        calls: Default::default(),
    });
    let consumer = crate::test_support::runner::consumer_with_raw_call_transport(transport.clone());
    (Arc::new(consumer), transport)
}

#[tokio::test]
async fn broca_turn_system_consumer_discovery_and_session_head() {
    for revision in samples::REVISIONS {
        for name in samples::HEADS {
            let (core, transport) = captured(revision, name);
            core.require_plans_admission().await.unwrap();
            assert!(core.plans_advertised().await);
            assert!(core.optional_tools_advertised().await);
            assert!(core.mode3_feature_advertised("delivery_order").await);
            assert!(core.system_text_default_advertised().await);
            assert!(!core.tool_upfront_advertised().await);
            assert_eq!(
                core.step_hooks_advertised().await,
                crate::fetch_plan::plan::StepHooks::default()
            );
            assert!(core.step_boundary_cancel_advertised().await);
            assert!(!core.mode3_feature_advertised("run_cause").await);
            let describe = core
                .role_description(core.connection_epoch())
                .await
                .unwrap();
            assert_eq!(*describe, samples::reply(revision, "role-describe"));
            let head = core
                .session_head(Path::new("/synthetic"), "worker")
                .await
                .unwrap();
            assert_eq!(head, samples::reply(revision, name), "{revision}/{name}");
            let calls = transport.calls.lock().unwrap();
            assert!(calls.iter().any(|call| call["method"] == "role.describe"));
            assert_eq!(
                calls
                    .iter()
                    .find(|call| call["method"] == "session.head")
                    .unwrap(),
                &json!({"method":"session.head", "params":{}})
            );
        }
    }
}

#[test]
fn broca_turn_system_send_reply_control() {
    for revision in samples::REVISIONS {
        let reply =
            decode_send_reply_envelope("session.send", samples::bytes(revision, "session-send"))
                .unwrap();
        assert_eq!(
            reply.response,
            LlmRunnerSendResponse::Active {
                run_id: samples::reply(revision, "session-send")["run_id"]
                    .as_str()
                    .unwrap()
                    .into(),
            }
        );
        assert!(reply.delivered.is_none());
    }
}
