use super::*;
use crate::broca_run_provider_code_samples::{Case, Sample, PAIRS};

struct OpenRefusal(&'static [u8]);

#[tokio::test]
async fn broca_samples_session_read_and_transcript_pages() {
    for sample in crate::broca_refusal_samples::CONVERTING {
        let consumer = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
            OpenRefusal(sample.bytes),
        ));
        let root = Path::new("/synthetic");
        for error in [
            consumer.read(root, "sample").await.unwrap_err(),
            consumer
                .read_page(root, "sample", None, 100)
                .await
                .unwrap_err(),
            consumer.read_snapshot(root, "sample").await.unwrap_err(),
        ] {
            let LlmRunnerConsumerError::Module {
                code,
                message,
                detail,
                ..
            } = &error
            else {
                panic!("{}: {error}", sample.name);
            };
            let body = sample.body();
            assert_eq!(code, body["code"].as_str().unwrap());
            assert_eq!(message, body["message"].as_str().unwrap());
            assert_eq!(detail.as_ref(), body.get("detail"));
            assert_eq!(
                runner_read_unavailable(&error),
                sample.retryable,
                "{}",
                sample.name
            );
            // Read finality recognizes only history_unreachable and open_failed.
            // These codes do not prove that a future read cannot succeed.
            assert!(
                BrocaReadFailure::from_error(&error, 1_000)
                    .verdict
                    .is_none(),
                "{}",
                sample.name
            );
        }
    }
}

impl RawCallTransport for OpenRefusal {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        _: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            Err(CallError::Module(
                crate::broca_open_transient_samples::refusal(self.0),
            ))
        })
    }
}

#[tokio::test]
async fn open_transient_1113_transcript_and_status_readers() {
    use crate::broca_open_transient_samples::{refusal, value, QUEUED, READ};
    for bytes in [READ.before, READ.after] {
        let consumer = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
            OpenRefusal(bytes),
        ));
        let error = consumer
            .read(Path::new("/synthetic"), "sample")
            .await
            .unwrap_err();
        let LlmRunnerConsumerError::Module {
            code,
            message,
            detail,
            ..
        } = &error
        else {
            panic!("{error}")
        };
        let body = refusal(bytes);
        assert_eq!(code, &body.code);
        assert_eq!(message, &body.message);
        assert_eq!(detail, &body.detail);
        assert_eq!(
            session_read_refusal(&error),
            (bytes == READ.before).then_some(SessionReadRefusal::PermanentOpenFailure)
        );
        assert_eq!(
            BrocaReadFailure::from_error(&error, 1_000)
                .verdict
                .is_none(),
            bytes == READ.after
        );
    }
    for pair in QUEUED {
        for bytes in [pair.before, pair.after] {
            let status_body =
                serde_json::to_vec(&json!({"run_id":"r1", "state":"error", "error":value(bytes)}))
                    .unwrap();
            // CapturedAnswer requires static captures; this transport owns the enclosing reply.
            struct Reply(Vec<u8>);
            impl RawCallTransport for Reply {
                fn call<'a>(
                    &'a self,
                    _: RouteTarget,
                    _: BindIdentity,
                    _: Vec<u8>,
                    _: CallOptions,
                ) -> std::pin::Pin<
                    Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
                > {
                    Box::pin(async move { Ok(Sample::reply(&self.0)) })
                }
            }
            let consumer = crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
                Reply(status_body),
            ));
            let status = consumer
                .status_snapshot(Path::new("/synthetic"), "sample", Some("r1"))
                .await
                .unwrap();
            assert_eq!(status.error, Some(value(bytes)), "{}", pair.name);
            assert_eq!(
                map_status_snapshot(&status, false),
                CanonicalStatus::Terminal {
                    kind: TerminalKind::Crashed
                }
            );
            assert!(!status.runner_wait_at(1_000));
            assert!(!status.account_limit_wait_at(1_000));
        }
    }
}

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

#[tokio::test]
async fn run_provider_code_response_decoders_preserve_errors() {
    let mut bodies = 0;
    for pair in PAIRS {
        for (sample, after) in [(&pair.before, false), (&pair.after, true)] {
            let consumer = |body| {
                crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(
                    CapturedAnswer(body),
                ))
            };
            let status = consumer(sample.status)
                .status_snapshot(Path::new("/synthetic"), "sample", Some("r1"))
                .await
                .unwrap_or_else(|error| panic!("{}: {error}", pair.name));
            let result = consumer(sample.result)
                .run_result(Path::new("/synthetic"), "sample", "r1")
                .await
                .unwrap_or_else(|error| panic!("{}: {error}", pair.name));
            let head = consumer(sample.head)
                .session_head(Path::new("/synthetic"), "sample")
                .await
                .unwrap_or_else(|error| panic!("{}: {error}", pair.name));
            assert_eq!(status, sample.status(), "{}", pair.name);
            assert_eq!(result, sample.result(), "{}", pair.name);
            assert_eq!(head, sample.head(), "{}", pair.name);
            let code = after.then_some(match pair.case {
                Case::Permanent => "provider_error",
                Case::Transient => "transient",
                Case::Auth => "auth_required",
            });
            for error in [
                status.error.as_ref().unwrap(),
                result.error.as_ref().unwrap(),
            ] {
                assert_eq!(error["provider_code"].as_str(), code, "{}", pair.name);
                assert_eq!(
                    error["provider_subcode"], "upstream_detail",
                    "{}",
                    pair.name
                );
                assert_eq!(error["message"], "synthetic codeless provider refusal");
            }
            let typed: cortexkit_role_llm_runner::read::HeadMeta =
                parse_envelope("session.head", &Sample::reply(sample.head)).unwrap();
            let summary = typed
                .last_run_error
                .map(|error| serde_json::to_value(error).unwrap());
            if pair.case == Case::Auth {
                assert!(summary.is_none(), "{}", pair.name);
            } else {
                assert_eq!(summary.as_ref().unwrap()["provider_code"].as_str(), code);
                assert_eq!(summary.as_ref().unwrap(), &head["last_run_error"]);
            }
            bodies += 3;
        }
    }
    assert_eq!(bodies, 36);
}

#[test]
fn run_provider_code_status_decisions_match() {
    for pair in PAIRS {
        let before = pair.before.status();
        let after = pair.after.status();
        for snapshot in [&before, &after] {
            assert_eq!(run_state_has_ended(snapshot.state), pair.case != Case::Auth);
            assert!(!snapshot.provider_refused());
            assert!(!snapshot.cut_at_output_limit());
            assert!(!is_account_changed(snapshot));
            assert!(snapshot.resource_limit_end().is_none());
            for now in [0, 1_794_531_209_000, i64::MAX] {
                assert!(!snapshot.runner_wait_at(now), "{}", pair.name);
                assert!(!snapshot.account_limit_wait_at(now), "{}", pair.name);
            }
        }
        for initiated in [false, true] {
            let expected = if pair.case == Case::Auth {
                CanonicalStatus::Waiting {
                    on: WaitingOn::AuthRequired,
                }
            } else {
                CanonicalStatus::Terminal {
                    kind: TerminalKind::Crashed,
                }
            };
            assert_eq!(
                map_status_snapshot(&before, initiated),
                expected,
                "{}",
                pair.name
            );
            assert_eq!(
                map_status_snapshot(&after, initiated),
                expected,
                "{}",
                pair.name
            );
        }
        assert_eq!(before.pause_reason, after.pause_reason, "{}", pair.name);
        assert_eq!(
            before.orphan_live_run_hold(0),
            after.orphan_live_run_hold(0)
        );
        let end = |sample: &Sample| {
            crate::entorhinal_sessions::broca_head_finished(&sample.head())
                .map_err(|error| error.code)
        };
        assert_eq!(end(&pair.before), end(&pair.after), "{}", pair.name);
        assert_eq!(end(&pair.after).is_ok(), pair.case != Case::Auth);
        assert_eq!(
            crate::entorhinal_sessions::session_released(&pair.after.head()),
            None
        );
    }
}

#[test]
fn run_provider_code_is_not_promoted_to_send_refusal_code() {
    use crate::broca_run_provider_code_samples::PAIRS;

    // `transient` permits retry as an outer send refusal, not as a nested run error.
    assert!(cortexkit_role_llm_runner::errors::is_retryable("transient"));
    assert!(!cortexkit_role_llm_runner::errors::is_retryable(
        "provider_error"
    ));
    for pair in PAIRS {
        for (code, retryable, wait) in [
            ("invalid_params", false, false),
            ("transient", true, false),
            ("account_selection_refused", true, true),
        ] {
            let mut decisions = Vec::new();
            for sample in [&pair.before, &pair.after] {
                let status = sample.status();
                let result = sample.result();
                let control: Value = serde_json::from_slice(sample.control).unwrap();
                for error in [
                    status.error.as_ref().unwrap(),
                    result.error.as_ref().unwrap(),
                    &control["unit"]["error"],
                    &sample.head()["last_run_error"],
                ] {
                    let mut refusal = subc_protocol::ErrorBody::new(code, "send refused");
                    refusal.detail = Some(error.clone());
                    let retry = refused_send::retryable_send_refusal(&refusal);
                    let account = refused_send::account_wait(&refusal, 1_000, 0).is_some();
                    assert_eq!((retry, account), (retryable, wait), "{}: {code}", pair.name);
                    decisions.push((retry, account));
                    assert!(!error["provider_code"]
                        .as_str()
                        .is_some_and(cortexkit_role_llm_runner::errors::is_account_wait));
                }
            }
            assert_eq!(decisions[..4], decisions[4..], "{}: {code}", pair.name);
        }
    }
}

#[test]
fn run_provider_code_subscribe_decisions_and_owner_wording() {
    let mut bodies = 0;
    for pair in PAIRS {
        for (before_bytes, after_bytes) in
            std::iter::once((pair.before.control, pair.after.control))
                .chain(pair.before.finished.zip(pair.after.finished))
        {
            for initiated in [false, true] {
                let before = parse_subscription_event("sample", before_bytes, initiated).unwrap();
                let after = parse_subscription_event("sample", after_bytes, initiated).unwrap();
                assert_eq!(
                    before.run_observation, after.run_observation,
                    "{}",
                    pair.name
                );
                assert_eq!(before.run_outcome, after.run_outcome, "{}", pair.name);
                assert_eq!(before.run_usage, after.run_usage, "{}", pair.name);
                assert_eq!(before.status_changed, after.status_changed, "{}", pair.name);
                assert_eq!(before.display, after.display, "{}", pair.name);
                assert_eq!(before.display_flush, after.display_flush, "{}", pair.name);
                assert_eq!(before.run_id, after.run_id, "{}", pair.name);
                assert_eq!(
                    before.run_outcome.as_ref().and_then(run_outcome_report),
                    after.run_outcome.as_ref().and_then(run_outcome_report),
                    "{}",
                    pair.name
                );
                let mut expected_events = before.events.clone();
                for event in &mut expected_events {
                    if let CanonicalEvent::SessionError { name, message, .. } = event {
                        if pair.case == Case::Permanent && name == "permanent" {
                            // The `provider_error` label replaces `permanent`.
                            // The actionable provider message remains unchanged.
                            assert_eq!(message, "synthetic codeless provider refusal");
                            *name = "provider_error".into();
                        }
                    }
                }
                assert_eq!(after.events, expected_events, "{}", pair.name);
            }
            bodies += 2;
        }
    }
    assert_eq!(bodies, 20);
}
