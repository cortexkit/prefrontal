use super::*;
use crate::not_delivered_step2_samples::{Sample, SAMPLES};

struct CapturedAnswer(&'static [u8]);

impl RawCallTransport for CapturedAnswer {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        _: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move { Ok(Sample::reply(self.0)) })
    }
}

#[test]
fn not_delivered_step2_send_reply_decoder_preserves_delivery_evidence() {
    for sample in SAMPLES {
        for (body, method) in [
            (sample.send_first, "session.send"),
            (sample.send_repeat, "session.send"),
            (sample.send_status, "session.send_status"),
        ] {
            let reply = decode_send_reply_envelope(method, &Sample::reply(body)).unwrap();
            let value = Sample::value(body);
            match value["state"].as_str().unwrap() {
                "pending" => {
                    assert!(matches!(
                        reply.response,
                        LlmRunnerSendResponse::Pending { .. }
                    ));
                    assert!(reply.delivered.is_none());
                }
                "not_delivered" => {
                    assert_eq!(
                        reply.response,
                        LlmRunnerSendResponse::NotDelivered {
                            reason: "handover_failed".into(),
                        },
                        "{}",
                        sample.name
                    );
                    assert!(reply.delivered.is_none());
                    assert!(!reply.response.queued());
                }
                "finished" => {
                    // An unknown receipt must not be promoted into evidence of delivery.
                    assert_eq!(reply.response, LlmRunnerSendResponse::Unknown);
                    assert!(reply.delivered.is_none());
                }
                state => panic!("unexpected sample state: {state}"),
            }
        }
    }
}

#[test]
fn not_delivered_step2_subscribe_parser_ends_error_runs_without_account_wait() {
    for sample in SAMPLES {
        for initiated in [false, true] {
            let event = parse_subscription_event("sample", sample.finished, initiated).unwrap();
            let outcome = event
                .run_outcome
                .as_ref()
                .expect("run_finished ends the run");
            assert_eq!(
                outcome.state,
                LlmRunnerLineageRunState::Error,
                "{}",
                sample.name
            );
            assert_eq!(
                outcome.run_id.as_deref(),
                Sample::value(sample.result)["run_id"].as_str()
            );
            assert!(event.run_observation.is_some(), "{}", sample.name);
        }
    }
}

#[tokio::test]
async fn not_delivered_step2_run_status_result_and_head_keep_permanent_errors_terminal() {
    for sample in SAMPLES {
        let consumer = |body| {
            crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(CapturedAnswer(
                body,
            )))
        };
        let root = Path::new("/synthetic");
        let run_id = Sample::value(sample.result)["run_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let status = consumer(sample.status)
            .status_snapshot(root, "sample", Some(&run_id))
            .await
            .unwrap();
        let result = consumer(sample.result)
            .run_result(root, "sample", &run_id)
            .await
            .unwrap();
        let head = consumer(sample.head)
            .session_head(root, "sample")
            .await
            .unwrap();
        for error in [
            status.error.as_ref().unwrap(),
            result.error.as_ref().unwrap(),
        ] {
            assert_eq!(error["class"], sample.class, "{}", sample.name);
            assert_eq!(error["provider_code"], sample.code, "{}", sample.name);
            assert_eq!(error["cause"].as_str(), sample.cause, "{}", sample.name);
            assert_eq!(error, &Sample::value(sample.status)["error"]);
        }
        assert_eq!(result.state, LlmRunnerLineageRunState::Error);
        assert_eq!(status.run_id.as_deref(), Some(run_id.as_str()));
        assert!(run_state_has_ended(status.state), "{}", sample.name);
        for initiated in [false, true] {
            assert_eq!(
                map_status_snapshot(&status, initiated),
                CanonicalStatus::Terminal {
                    kind: TerminalKind::Crashed,
                },
                "{}",
                sample.name
            );
        }
        for now in [0, 1_794_531_209_000, i64::MAX] {
            assert!(!status.runner_wait_at(now), "{}", sample.name);
            assert!(!status.account_limit_wait_at(now), "{}", sample.name);
        }
        assert!(!status.provider_refused(), "{}", sample.name);
        assert!(!status.cut_at_output_limit(), "{}", sample.name);
        assert!(status.resource_limit_end().is_none(), "{}", sample.name);
        let typed: cortexkit_role_llm_runner::read::HeadMeta =
            parse_envelope("session.head", &Sample::reply(sample.head)).unwrap();
        let summary = serde_json::to_value(typed.last_run_error.unwrap()).unwrap();
        assert_eq!(summary["class"], sample.class, "{}", sample.name);
        assert_eq!(summary["provider_code"], sample.code, "{}", sample.name);
        assert_eq!(summary, head["last_run_error"]);
        assert!(
            crate::entorhinal_sessions::broca_head_finished(&head).is_ok(),
            "{}",
            sample.name
        );
    }
}
