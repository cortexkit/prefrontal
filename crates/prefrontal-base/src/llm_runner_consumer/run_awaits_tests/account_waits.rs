#[cfg(test)]
use super::super::*;

pub struct WaitingCapture {
    pub host: &'static str,
    pub status: &'static [u8],
    pub send_status: &'static [u8],
    pub subscribe: &'static [u8],
    pub run_id: &'static str,
    pub since_ms: i64,
    pub next_ms: i64,
}

pub struct SigninCapture {
    pub host: &'static str,
    pub status: &'static [u8],
    pub result: &'static [u8],
    pub send_status: &'static [u8],
    pub subscribe: &'static [u8],
    pub run_id: &'static str,
    pub since_ms: i64,
    pub cursor_seq: u64,
}

macro_rules! waiting {
    ($host:literal, $run:literal, $since:literal, $next:literal) => {
        WaitingCapture {
            host: $host,
            status: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/account-waits-v2/",
                $host,
                "-waiting-for-account-run-status.json"
            )),
            send_status: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/account-waits-v2/",
                $host,
                "-waiting-for-account-session-send-status.json"
            )),
            subscribe: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/account-waits-v2/",
                $host,
                "-waiting-for-account-session-subscribe.json"
            )),
            run_id: $run,
            since_ms: $since,
            next_ms: $next,
        }
    };
}

macro_rules! signin {
    ($host:literal, $run:literal, $since:literal, $seq:literal) => {
        SigninCapture {
            host: $host,
            status: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/account-waits-v2/",
                $host,
                "-sign-in-needed-run-status.json"
            )),
            result: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/account-waits-v2/",
                $host,
                "-sign-in-needed-run-result.json"
            )),
            send_status: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/account-waits-v2/",
                $host,
                "-sign-in-needed-session-send-status.json"
            )),
            subscribe: include_bytes!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../test-vectors/account-waits-v2/",
                $host,
                "-sign-in-needed-session-subscribe.json"
            )),
            run_id: $run,
            since_ms: $since,
            cursor_seq: $seq,
        }
    };
}

pub const WAITING: [WaitingCapture; 3] = [
    waiting!(
        "claude-code",
        "run_3a10ce683eb3d95b1a141a78",
        1_796_346_105_051,
        1_796_346_106_051
    ),
    waiting!(
        "opencode2",
        "run_ef369eb93412715ebe357914",
        1_796_346_112_224,
        1_796_346_115_231
    ),
    waiting!(
        "pi",
        "run_778c930aae945e3f07f58c99",
        1_796_346_108_028,
        1_796_346_111_038
    ),
];

pub const SIGNIN: [SigninCapture; 3] = [
    signin!(
        "claude-code",
        "run_30185921a73a92ce2bd67fa2",
        1_796_346_104_192,
        5
    ),
    signin!(
        "opencode2",
        "run_0c9ea265131e9fea60f7b9ae",
        1_796_346_112_313,
        4
    ),
    signin!("pi", "run_eb1910117f1f15515ab94662", 1_796_346_107_855, 8),
];

pub const SIGNIN_MESSAGE: &str = "the account for the run's model request needs a new sign-in; continue the work once the person has signed in";

pub fn envelope(body: &[u8]) -> Vec<u8> {
    [b"{\"result\":".as_slice(), body, b"}"].concat()
}

#[cfg(test)]
enum Bodies {
    Waiting(&'static WaitingCapture),
    Signin(&'static SigninCapture),
}

#[cfg(test)]
impl Bodies {
    fn host(&self) -> &'static str {
        match self {
            Bodies::Waiting(capture) => capture.host,
            Bodies::Signin(capture) => capture.host,
        }
    }

    fn status(&self) -> &'static [u8] {
        match self {
            Bodies::Waiting(capture) => capture.status,
            Bodies::Signin(capture) => capture.status,
        }
    }

    fn send_status(&self) -> &'static [u8] {
        match self {
            Bodies::Waiting(capture) => capture.send_status,
            Bodies::Signin(capture) => capture.send_status,
        }
    }

    fn result(&self) -> &'static [u8] {
        match self {
            Bodies::Waiting(_) => panic!("an account wait has no terminal result body"),
            Bodies::Signin(capture) => capture.result,
        }
    }
}

#[cfg(test)]
struct Runner(Bodies);

#[cfg(test)]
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
                OP_RUN_STATUS => self.0.status(),
                OP_RUN_RESULT => self.0.result(),
                cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS => self.0.send_status(),
                "role.describe" => {
                    return Ok(crate::broca_contract_0748_fixtures::envelope(
                        crate::broca_contract_0748_fixtures::DESCRIBES[0].1,
                    ))
                }
                method => panic!("{}: unexpected {method}", self.0.host()),
            };
            Ok(envelope(reply))
        })
    }
}

#[cfg(test)]
pub(crate) fn waiting_consumer(capture: &'static WaitingCapture) -> LlmRunnerConsumer {
    crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(Runner(
        Bodies::Waiting(capture),
    )))
}

#[cfg(test)]
pub(crate) fn signin_consumer(capture: &'static SigninCapture) -> LlmRunnerConsumer {
    crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(Runner(Bodies::Signin(
        capture,
    ))))
}

#[cfg(test)]
impl WaitingCapture {
    fn expected_awaits(&self) -> Value {
        json!({
            "party": "runner", "reason": "account_selection_unavailable",
            "since_ms": self.since_ms, "next_ms": self.next_ms,
        })
    }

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
                reason: Some("account_selection_unavailable".into()),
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
            "{label}: an account wait is a live runner wait, not a routing wait"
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

#[cfg(test)]
#[tokio::test]
async fn account_waits_pinned_samples_match_their_manifest() {
    use sha2::{Digest, Sha256};

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors");
    let folder = root.join("account-waits-v2");
    let manifest = std::fs::read_to_string(folder.join("SHA256SUMS")).unwrap();
    assert_eq!(
        manifest.lines().count(),
        21,
        "three hosts, seven bodies each"
    );
    for line in manifest.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(folder.join(name)).unwrap())
            ),
            digest,
            "{name}"
        );
    }
}

#[cfg(test)]
#[tokio::test]
async fn account_waits_run_status_readers_keep_the_wait_live_and_runner_owned() {
    let root = Path::new("/synthetic");
    let scope =
        subc_client_rs::ScopeSelector::new(subc_protocol::Principal::Direct, "sample", Some(2));
    for capture in &WAITING {
        let consumer = waiting_consumer(capture);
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
            "{session}: an active account wait is not a prewrite refusal"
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
        assert_eq!(
            consumer
                .unknown_send_resolution(root, session, "send", None, Some(capture.run_id))
                .await
                .unwrap(),
            Some(LlmRunnerSendResponse::Active {
                run_id: capture.run_id.into()
            }),
            "{session}: the send-status receipt confirms delivery to the waiting run"
        );
    }
}

#[cfg(test)]
#[tokio::test]
async fn account_waits_send_status_reader_confirms_delivery_to_the_waiting_run() {
    for capture in &WAITING {
        let reply: LlmRunnerSendReply = parse_envelope(
            cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS,
            &envelope(capture.send_status),
        )
        .unwrap_or_else(|error| panic!("{}: {error}", capture.host));
        assert_eq!(
            reply.response,
            LlmRunnerSendResponse::Active {
                run_id: capture.run_id.into()
            },
            "{}",
            capture.host
        );
        assert_eq!(
            reply.delivered,
            Some(LlmRunnerDeliveredAs::Turn),
            "{}",
            capture.host
        );
    }
}

#[cfg(test)]
#[tokio::test]
async fn account_waits_subscribe_reader_accepts_the_wait_announcement() {
    for capture in &WAITING {
        for our_initiated in [false, true] {
            let event = parse_subscription_event(capture.host, capture.subscribe, our_initiated)
                .unwrap_or_else(|error| panic!("{}: {error}", capture.host));
            assert!(event.cursor.is_none(), "{}", capture.host);
            assert!(event.run_observation.is_none(), "{}", capture.host);
            assert!(event.run_outcome.is_none(), "{}", capture.host);
            assert!(!event.status_changed, "{}", capture.host);
            assert!(event.display.is_none(), "{}", capture.host);
            assert!(event.run_id.is_none(), "{}", capture.host);
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn account_sign_in_run_readers_settle_the_error_without_retrying_it() {
    let root = Path::new("/synthetic");
    for capture in &SIGNIN {
        let consumer = signin_consumer(capture);
        let session = capture.host;
        let reply = envelope(capture.status);
        let wire: RunStatusEnvelope = parse_envelope(OP_RUN_STATUS, &reply).unwrap();
        assert_eq!(
            wire.state,
            Some(LlmRunnerLineageRunState::Error),
            "{session}"
        );
        let error = wire.error.as_ref().unwrap();
        assert!(!error.is_null(), "{session}: the ending keeps its error");
        assert_eq!(
            error["provider_code"].as_str(),
            Some("auth_required"),
            "{session}"
        );
        assert_eq!(
            error["routing_code"].as_str(),
            Some("auth_required"),
            "{session}"
        );
        assert_eq!(error["class"].as_str(), Some("auth_required"), "{session}");
        assert_eq!(error["message"].as_str(), Some(SIGNIN_MESSAGE), "{session}");
        // An ended run now carries a wait record: a person must sign in. The
        // additive member decodes but must not revive the run below.
        assert_eq!(
            wire.awaits.as_ref(),
            Some(
                &json!({"party": "person", "person": {"action": "sign_in"}, "since_ms": capture.since_ms})
            ),
            "{session}"
        );

        let result: LlmRunnerRunResult = parse_envelope(OP_RUN_RESULT, &envelope(capture.result))
            .unwrap_or_else(|error| panic!("{session}: {error}"));
        assert_eq!(result.state, LlmRunnerLineageRunState::Error, "{session}");
        assert_eq!(result.run_id, capture.run_id, "{session}");
        assert_eq!(result.error.as_ref(), Some(error), "{session}");
        assert!(result.final_message.is_none(), "{session}");

        for (reader, status, expected_run) in [
            (
                "run",
                consumer
                    .status_snapshot(root, session, Some(capture.run_id))
                    .await
                    .unwrap(),
                Some(capture.run_id),
            ),
            (
                "prompt preflight",
                consumer
                    .prompt_status_snapshot(root, session)
                    .await
                    .unwrap(),
                None,
            ),
            (
                "run or session",
                consumer
                    .run_or_session_status_snapshot(root, session, Some(capture.run_id))
                    .await
                    .unwrap(),
                Some(capture.run_id),
            ),
        ] {
            let label = format!("{session} {reader}");
            assert_eq!(status.run_id.as_deref(), expected_run, "{label}");
            assert_eq!(
                status.state,
                Some(LlmRunnerLineageRunState::Error),
                "{label}"
            );
            assert!(run_state_has_ended(status.state), "{label}");
            assert_eq!(status.error.as_ref(), Some(error), "{label}");
            assert_eq!(
                status.awaits,
                Some(run_awaits::LlmRunnerRunAwaits {
                    party: "person".into(),
                    reason: None,
                    since_ms: capture.since_ms as u64,
                    next_ms: None,
                    deadline_ms: None,
                }),
                "{label}: an ended run keeps its person wait record without waiting on it"
            );
            for now in [0, 1_796_346_100_000, i64::MAX] {
                assert!(!status.runner_wait_at(now), "{label}");
                assert!(!status.non_tool_runner_wait_at(now), "{label}");
                assert!(!status.account_limit_wait_at(now), "{label}");
                assert_eq!(status.orphan_live_run_hold(now), (false, None), "{label}");
            }
            assert!(
                crate::routing_wait::mason_run_wait(
                    status.error.as_ref().unwrap(),
                    status.awaits.as_ref(),
                    1_796_346_100_000,
                )
                .is_none(),
                "{label}: an auth ending is terminal, not a routing wait"
            );
            assert_eq!(
                map_status_snapshot(&status, false),
                CanonicalStatus::Terminal {
                    kind: TerminalKind::Crashed
                },
                "{label}"
            );
            assert_eq!(
                map_status_snapshot(&status, true),
                CanonicalStatus::Terminal {
                    kind: TerminalKind::Crashed
                },
                "{label}"
            );
            let read = LlmRunnerReadSnapshot {
                messages: Vec::new(),
                lineage_state: Default::default(),
            };
            assert!(
                service_items::llm_oneshot_status_outcome("probe", &read, &status).is_some(),
                "{label}: one-shot readers must surface the terminal error, not wait"
            );
            assert!(
                crate::llm_runner_consumer::broca_quota_exhaustion(
                    status.error.as_ref().unwrap(),
                    1_796_346_100_000
                )
                .is_none(),
                "{label}: an auth ending is not a quota wait"
            );
        }
        assert!(
            matches!(
                consumer
                    .confirm_cancel_target_ended(root, session, capture.run_id)
                    .await
                    .unwrap(),
                LlmRunnerCancelOutcome::AlreadyEnded {
                    state: Some(LlmRunnerLineageRunState::Error)
                }
            ),
            "{session}: confirming a cancel must see the ended run"
        );
        assert_eq!(
            consumer
                .unknown_send_resolution(root, session, "send", None, Some(capture.run_id))
                .await
                .unwrap(),
            Some(LlmRunnerSendResponse::Active {
                run_id: capture.run_id.into()
            }),
            "{session}: the send-status receipt still names the ended run"
        );

        let parsed =
            crate::task_lifecycle::broca_provider_retry::BrocaProviderError::from_wire(error);
        assert_eq!(parsed.class, Some("auth_required"), "{session}");
        assert_eq!(
            parsed.provider_code.as_deref(),
            Some("auth_required"),
            "{session}"
        );
        assert_eq!(
            parsed.detail(),
            format!("class auth_required; provider code auth_required"),
            "{session}: the ending is classified, never an unknown provider error"
        );
        let expected_notice = format!(
            "class auth_required; provider code auth_required; the runner said: {SIGNIN_MESSAGE}"
        );
        assert_eq!(
            crate::llm_runner_consumer::describe_broca_run_error(error).as_deref(),
            Some(expected_notice.as_str()),
            "{session}: the worker notice names the sign-in, not a bare stream error"
        );
        assert!(
            !cortexkit_role_llm_runner::errors::is_account_wait("auth_required"),
            "{session}: an auth ending queues no account-wait continuation"
        );
    }
}

#[cfg(test)]
#[tokio::test]
async fn account_sign_in_send_status_reader_reports_the_finished_delivery() {
    for capture in &SIGNIN {
        let reply: LlmRunnerSendReply = parse_envelope(
            cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS,
            &envelope(capture.send_status),
        )
        .unwrap_or_else(|error| panic!("{}: {error}", capture.host));
        assert_eq!(
            reply.response,
            LlmRunnerSendResponse::Finished {
                run_id: capture.run_id.into(),
                reason: String::new(),
            },
            "{}",
            capture.host
        );
        assert_eq!(
            reply.delivered,
            Some(LlmRunnerDeliveredAs::Turn),
            "{}",
            capture.host
        );
    }
}

#[cfg(test)]
#[tokio::test]
async fn account_sign_in_subscribe_reader_announces_the_run_end() {
    for capture in &SIGNIN {
        for our_initiated in [false, true] {
            let event = parse_subscription_event(capture.host, capture.subscribe, our_initiated)
                .unwrap_or_else(|error| panic!("{}: {error}", capture.host));
            let cursor = event
                .cursor
                .as_ref()
                .expect("control frames carry a cursor");
            assert_eq!(cursor.wal_seq, capture.cursor_seq, "{}", capture.host);
            assert_eq!(cursor.sub_index, 0, "{}", capture.host);
            assert_eq!(
                event.run_id.as_deref(),
                Some(capture.run_id),
                "{}",
                capture.host
            );
            let outcome = event
                .run_outcome
                .as_ref()
                .expect("run_finished ends the run");
            assert_eq!(
                outcome.state,
                LlmRunnerLineageRunState::Error,
                "{}",
                capture.host
            );
            assert_eq!(
                outcome.run_id.as_deref(),
                Some(capture.run_id),
                "{}",
                capture.host
            );
            assert_eq!(
                event.run_observation,
                Some(map_llm_runner_lineage(LlmRunnerLineageRunState::Error)),
                "{}",
                capture.host
            );
            assert!(!event.status_changed, "{}", capture.host);
            assert!(event.display.is_none(), "{}", capture.host);
        }
    }
}
