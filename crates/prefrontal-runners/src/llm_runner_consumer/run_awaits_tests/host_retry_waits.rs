#[cfg(any(test, feature = "test-support"))]
use super::super::*;

pub struct Capture {
    pub host: &'static str,
    pub status: &'static [u8],
    pub head: &'static [u8],
    pub run_id: &'static str,
    pub reason: &'static str,
    pub since_ms: i64,
    pub next_ms: i64,
    pub attempt: u64,
}

macro_rules! capture {
    ($host:literal, $run:literal, $reason:literal, $since:literal, $next:literal, $attempt:literal) => {
        Capture {
            host: $host,
            status: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/host-retry-waits-v1/",
                $host,
                "-run-status.json"
            )),
            head: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/host-retry-waits-v1/",
                $host,
                "-session-head.json"
            )),
            run_id: $run,
            reason: $reason,
            since_ms: $since,
            next_ms: $next,
            attempt: $attempt,
        }
    };
}

pub const CAPTURES: [Capture; 3] = [
    capture!(
        "claude-code",
        "run_5050fe13bde34e9e2f221c3a",
        "server_busy",
        1_796_126_024_133,
        1_796_126_027_327,
        1
    ),
    capture!(
        "opencode2",
        "run_ecc06d3dbe165d30fd5f8240",
        "server_busy",
        1_796_126_033_661,
        1_796_126_036_653,
        2
    ),
    capture!(
        "pi",
        "run_b1279420c0f9a1cc7b1b28f7",
        "provider_retry",
        1_796_126_033_507,
        1_796_126_035_507,
        1
    ),
];

pub fn envelope(body: &[u8]) -> Vec<u8> {
    [b"{\"result\":".as_slice(), body, b"}"].concat()
}

#[cfg(any(test, feature = "test-support"))]
impl Capture {
    #[cfg(test)]
    fn expected_awaits(&self) -> Value {
        json!({
            "party": "runner", "reason": self.reason, "since_ms": self.since_ms,
            "next_ms": self.next_ms, "attempt": self.attempt,
        })
    }

    #[cfg(test)]
    fn assert_live_snapshot(&self, reader: &str, status: &LlmRunnerStatusSnapshot) {
        let label = format!("{} {reader}", self.host);
        assert_eq!(
            status.state,
            Some(LlmRunnerLineageRunState::Active),
            "{label}"
        );
        assert!(!run_state_has_ended(status.state), "{label}");
        assert!(status.error.is_none(), "{label}");
        assert!(status.pause_reason.is_none(), "{label}");
        assert_eq!(
            status.awaits,
            Some(run_awaits::LlmRunnerRunAwaits {
                party: "runner".into(),
                reason: Some(self.reason.into()),
                since_ms: self.since_ms as u64,
                next_ms: Some(self.next_ms as u64),
                deadline_ms: None,
            }),
            "{label}"
        );
        for at in [self.since_ms, self.next_ms, self.next_ms + 1] {
            assert!(
                status.runner_wait_at(at),
                "{label}: next_ms is not a deadline"
            );
            assert!(status.non_tool_runner_wait_at(at), "{label}");
            assert!(!status.account_limit_wait_at(at), "{label}");
        }
        assert_eq!(status.account_limit_resume_ms(), None, "{label}");
        assert!(!status.is_account_limit_pause(), "{label}");
        assert!(
            crate::routing_wait::mason_run_wait(
                status.error.as_ref().unwrap_or(&Value::Null),
                status.awaits.as_ref(),
                self.since_ms,
            )
            .is_none(),
            "{label}: not a routing or capacity wait"
        );
        assert_eq!(
            status.orphan_live_run_hold(self.next_ms - 1),
            (true, Some(self.next_ms)),
            "{label}: next_ms can advance a liveness recheck"
        );
        assert_eq!(
            status.orphan_live_run_hold(self.next_ms),
            (true, Some(self.next_ms + 1_000)),
            "{label}: a passed hint does not end the live hold"
        );
        let read = LlmRunnerReadSnapshot {
            messages: Vec::new(),
            lineage_state: Default::default(),
        };
        assert!(
            service_items::llm_oneshot_status_outcome("probe", &read, status).is_none(),
            "{label}: one-shot and Sidekick readers must keep waiting for the reply"
        );
    }
}

#[cfg(any(test, feature = "test-support"))]
struct Runner(&'static Capture);

#[cfg(any(test, feature = "test-support"))]
impl RawCallTransport for Runner {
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
            let reply = match request["method"].as_str().unwrap() {
                OP_RUN_STATUS => self.0.status,
                "session.head" => self.0.head,
                cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS => {
                    return Err(CallError::Module(subc_protocol::ErrorBody::new(
                        "unknown_send",
                        "No delivery receipt found",
                    )));
                }
                "role.describe" => {
                    return Ok(crate::broca_contract_0748_fixtures::envelope(
                        crate::broca_contract_0748_fixtures::DESCRIBES[0].1,
                    ))
                }
                method => panic!("{}: unexpected {method}", self.0.host),
            };
            Ok(envelope(reply))
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn consumer(capture: &'static Capture) -> LlmRunnerConsumer {
    crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(Runner(capture)))
}

#[cfg(test)]
#[tokio::test]
async fn host_retry_waits_run_status_readers_keep_the_run_active_and_runner_owned() {
    let root = Path::new("/synthetic");
    let scope =
        subc_client_rs::ScopeSelector::new(subc_protocol::Principal::Direct, "sample", Some(2));
    for capture in &CAPTURES {
        let consumer = consumer(capture);
        let session = capture.host;
        let reply = envelope(capture.status);
        let wire: RunStatusEnvelope = parse_envelope(OP_RUN_STATUS, &reply).unwrap();
        let expected = capture.expected_awaits();
        assert_eq!(wire.awaits.as_ref(), Some(&expected), "{session}");
        let head_status: Value = cortexkit_role_llm_runner::wire::read_reply(&reply).unwrap();
        assert_eq!(head_status["state"], "active", "{session}");
        assert_eq!(head_status["awaits"], expected, "{session}");
        assert!(
            crate::inbox::runner_head::run_status_prewrite_refusal(&head_status).is_none(),
            "{session}: an active retry is not a prewrite refusal"
        );

        for (reader, status) in [
            (
                "run",
                consumer
                    .status_snapshot(root, session, Some(capture.run_id))
                    .await
                    .unwrap(),
            ),
            (
                "scoped run",
                consumer
                    .status_snapshot_in(root, session, Some(capture.run_id), Some(&scope))
                    .await
                    .unwrap(),
            ),
            (
                "prompt preflight",
                consumer
                    .prompt_status_snapshot(root, session)
                    .await
                    .unwrap(),
            ),
            (
                "run or session",
                consumer
                    .run_or_session_status_snapshot(root, session, Some(capture.run_id))
                    .await
                    .unwrap(),
            ),
        ] {
            capture.assert_live_snapshot(reader, &status);
            if matches!(reader, "run" | "scoped run") {
                assert_eq!(status.run_id.as_deref(), Some(capture.run_id), "{session}");
            }
        }
        assert_eq!(
            consumer
                .status(root, session, Some(capture.run_id), true)
                .await
                .unwrap(),
            Some(CanonicalStatus::Waiting {
                on: WaitingOn::Paused
            }),
            "{session}: canonical status is a wait, not terminal"
        );
        assert!(
            matches!(
                consumer
                    .confirm_cancel_target_ended(root, session, capture.run_id)
                    .await
                    .unwrap(),
                LlmRunnerCancelOutcome::Missed {
                    state: Some(LlmRunnerLineageRunState::Active)
                }
            ),
            "{session}: confirming a cancel must not treat a live wait as ended"
        );
        assert!(
            consumer
                .unknown_send_resolution(root, session, "send", None, Some(capture.run_id))
                .await
                .unwrap()
                .is_none(),
            "{session}: an active status alone is not delivery or refusal evidence"
        );
        assert!(
            matches!(
                crate::runner_session_release::release_former_head(&consumer, session, None).await,
                Ok(crate::runner_session_release::CleanupOutcome::AwaitingRunEnd { .. })
            ),
            "{session}: a live wait is not safe to release"
        );
    }
}

#[cfg(test)]
#[tokio::test]
async fn host_retry_waits_session_head_reader_preserves_the_active_run_and_wire_wait() {
    use crate::entorhinal_sessions::{broca_head_finished, session_released};

    for capture in &CAPTURES {
        let consumer = consumer(capture);
        let head = consumer
            .session_head(Path::new("/synthetic"), capture.host)
            .await
            .unwrap();
        assert_eq!(
            head,
            serde_json::from_slice::<Value>(capture.head).unwrap(),
            "{}",
            capture.host
        );
        assert_eq!(
            head["last_run_state"]["awaits"],
            capture.expected_awaits(),
            "{}",
            capture.host
        );
        let typed: cortexkit_role_llm_runner::read::HeadMeta =
            serde_json::from_value(head.clone()).unwrap();
        let run = typed.last_run_state.unwrap();
        assert_eq!(run.run_id, capture.run_id, "{}", capture.host);
        assert_eq!(run.state, "active", "{}", capture.host);
        assert_eq!(
            broca_head_finished(&head).unwrap_err().code,
            "session_not_finished",
            "{}",
            capture.host
        );
        assert!(session_released(&head).is_none(), "{}", capture.host);
    }
}
