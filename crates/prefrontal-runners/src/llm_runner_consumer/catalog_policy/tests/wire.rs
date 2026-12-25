use std::path::Path;

use serde::Deserialize;
use serde_json::value::RawValue;

use super::*;
use crate::llm_runner_consumer::{
    decode_head_reply, parse_envelope, parse_subscription_event,
    refusal_rule::{retryable_refusal_code, wait_refusal_code},
    run_awaits::decode_run_result,
    LlmRunnerConsumerError, LlmRunnerLineageError, LlmRunnerSendFollow, LlmRunnerSendResponse,
    RunStatusEnvelope, OP_RUN_RESULT, OP_RUN_STATUS,
};
use crate::test_support::runner::ScriptedBroca;
use cortexkit_role_llm_runner::{
    ops::SESSION_SEND_STATUS,
    run::{RunResult, RunStatus},
    subscribe::SubscribeEvent,
};

#[derive(Deserialize)]
struct Samples<'a> {
    #[serde(borrow)]
    refused_sends: Vec<&'a RawValue>,
    #[serde(borrow)]
    runs: Vec<Run<'a>>,
}

#[derive(Deserialize)]
struct Run<'a> {
    #[serde(borrow)]
    status: &'a RawValue,
    #[serde(borrow)]
    send_status: Option<&'a RawValue>,
    #[serde(borrow)]
    head: &'a RawValue,
    #[serde(borrow)]
    last_run_error: &'a RawValue,
    #[serde(borrow)]
    subscribe: &'a RawValue,
    #[serde(borrow)]
    result: &'a RawValue,
}

fn framed(prefix: &str, body: &RawValue, suffix: &str) -> Vec<u8> {
    [prefix.as_bytes(), body.get().as_bytes(), suffix.as_bytes()].concat()
}

#[test]
fn recorded_catalog_wire_fragments_through_locked_readers() {
    use sha2::{Digest, Sha256};
    let bytes = include_bytes!("../../../../test-vectors/runner-catalog-withdrawn.json");
    assert_eq!(
        format!("{:x}", Sha256::digest(bytes)),
        "01a88e85efa71a6c120663b67d6363e6490efce6fe01ea15ae72df264a521301"
    );
    let samples: Samples<'_> = serde_json::from_slice(bytes).unwrap();
    let (policy, _) = test_policy(vec![], "synthetic continuation");
    // Error bodies are bare. The snippets omit the required message; add it
    // without re-encoding the recorded code, retryable bit, or detail.
    for (index, error) in samples.refused_sends.into_iter().enumerate() {
        let body = format!(
            "{{\"message\":\"synthetic envelope field\",{}",
            &error.get()[1..]
        );
        let body: subc_protocol::ErrorBody = serde_json::from_str(&body).unwrap();
        let mapped = mapped_module_error(OP_SESSION_SEND, body);
        let block = policy
            .direct_send_refusal(&send("synthetic-direct-id"), &mapped)
            .unwrap();
        assert_eq!(block.cause(), &CatalogCause::Unobserved);
        let CatalogProof::Direct {
            code,
            detail: Some(detail),
            ..
        } = block.proof()
        else {
            panic!("direct RPC error")
        };
        assert_eq!(code, "catalog_withdrawn");
        assert_eq!(
            detail["cause"].as_str(),
            [
                None,
                Some("trust_record_unreadable"),
                Some("model_list_refresh_failed")
            ][index]
        );
    }
    for (index, run) in samples.runs.into_iter().enumerate() {
        // Only the result envelope and the bind/request correlation are
        // supplied here: session ID, per-run request ID, and queried send ID.
        let status_bytes = framed("{\"result\":", run.status, "}");
        let result_bytes = framed("{\"result\":", run.result, "}");
        let status: RunStatus = parse_envelope(OP_RUN_STATUS, &status_bytes).unwrap();
        let result: RunResult = parse_envelope(OP_RUN_RESULT, &result_bytes).unwrap();
        assert_eq!(status.error.unwrap().provider_code, "catalog_withdrawn");
        assert_eq!(result.error.unwrap().provider_code, "catalog_withdrawn");
        let status: RunStatusEnvelope = parse_envelope(OP_RUN_STATUS, &status_bytes).unwrap();
        let result =
            decode_run_result(parse_envelope(OP_RUN_RESULT, &result_bytes).unwrap()).unwrap();
        assert_eq!(result.awaits.as_ref().unwrap().party, "caller");
        assert_eq!(result.awaits.as_ref().unwrap().since_ms, 1_790_000_000_000);

        let run_id = format!("run-{}", 31 + index);
        let sent = send("synthetic-queried-id");
        let full = policy
            .full_run_status(&sent.session_id, &run_id, &status)
            .unwrap();
        assert_eq!(
            Some(full.clone()),
            policy.full_run_result(&sent.session_id, &run_id, &result)
        );
        // The two queued sends never started a step.
        assert_eq!(
            full.completed_steps(),
            run.send_status.is_none().then_some(1)
        );
        assert_eq!(
            full.withdrawal_cause(),
            Some(&match index {
                2 => CatalogCause::ModelListReplaced,
                3 => CatalogCause::TrustRecordUnreadable,
                4 => CatalogCause::Other("model_list_refresh_failed".into()),
                _ => CatalogCause::Withdrawn,
            })
        );

        if let Some(queued) = run.send_status {
            let reply = decode_send_reply_envelope(
                SESSION_SEND_STATUS,
                &framed("{\"result\":", queued, "}"),
            )
            .unwrap();
            let proof = policy.queued_refusal(&sent, &sent, &reply).unwrap();
            assert!(proof.proof().spends_send_id());
            assert_eq!(proof.send().run_id.as_deref(), Some(run_id.as_str()));
            let submission_id = format!("sub-{}", 31 + index);
            assert_eq!(
                proof.send().submission_id.as_deref(),
                Some(submission_id.as_str())
            );
            assert!(policy.stopped_turn(&sent, &sent, &reply, &full).is_none());
        }

        // Head snippets are last_run_state, not full heads. The head reader
        // also needs session history_version and incarnation.
        let head = framed(
            "{\"result\":{\"history_version\":0,\"incarnation\":\"synthetic\",\"last_run_state\":",
            run.head,
            "}}",
        );
        let head = decode_head_reply(parse_envelope("session.head", &head).unwrap()).unwrap();
        assert_eq!(head["last_run_state"]["run_id"], run_id);
        assert_eq!(head["last_run_state"]["awaits"]["party"], "caller");
        let error = format!(
            "{{\"message\":\"synthetic envelope field\",{}",
            &run.last_run_error.get()[1..]
        );
        let error: LlmRunnerLineageError = serde_json::from_str(&error).unwrap();
        assert!(policy.observes_run_code(error.provider_code.as_deref()));

        let control: SubscribeEvent = serde_json::from_str(run.subscribe.get()).unwrap();
        assert_eq!(control.kind, "control");
        assert_eq!(control.body["run_id"], run_id);
        assert_eq!(control.body["awaits"]["party"], "caller");
        // Prefrontal's legacy cursor additionally needs wal_seq and
        // sub_index. The bare control still does not become a full run view.
        let control = run.subscribe.get().replacen(
            "\"cursor\": {",
            &format!("\"cursor\": {{\"wal_seq\":{},\"sub_index\":0,", 31 + index),
            1,
        );
        let event = parse_subscription_event(&sent.session_id, control.as_bytes(), true).unwrap();
        assert_eq!(event.cursor.unwrap().wal_seq, 31 + index as u64);
        assert!(event.run_outcome.is_none());
    }
}

/// What Model Runner's own session actor and runner wrote when the list was
/// withdrawn under them.
#[test]
fn a_withdrawal_recorded_by_model_runner_holds_the_turn_and_the_waiting_send() {
    macro_rules! sample {
        ($name:literal) => {
            serde_json::from_slice::<Value>(include_bytes!(concat!(
                "../../../../../../test-vectors/broca-catalog-withdrawn-v1/",
                $name
            )))
            .unwrap()
        };
    }
    let (policy, _) = test_policy(vec![], "synthetic continuation");
    let read = |run: &Value, run_id: &str| {
        let sent = send("synthetic-queried-id");
        let status: RunStatusEnvelope = serde_json::from_value(run["status"].clone()).unwrap();
        let result =
            decode_run_result(serde_json::from_value(run["result"].clone()).unwrap()).unwrap();
        let facts = policy
            .full_run_status(&sent.session_id, run_id, &status)
            .unwrap();
        assert_eq!(
            Some(facts.clone()),
            policy.full_run_result(&sent.session_id, run_id, &result)
        );
        assert!(policy.observes_run_code(run["last_run_error"]["provider_code"].as_str()));
        facts
    };

    // A turn that had sent a request: it goes on once the list is trusted. Only a list
    // that is already there again is asked about at once.
    for (run, cause, first_look) in [
        (
            sample!("started-withdrawn.json"),
            CatalogCause::Withdrawn,
            30_000,
        ),
        (
            sample!("started-replaced.json"),
            CatalogCause::ModelListReplaced,
            0,
        ),
        (
            sample!("started-unreadable.json"),
            CatalogCause::TrustRecordUnreadable,
            30_000,
        ),
    ] {
        let facts = read(&run, "r1");
        assert_eq!(facts.withdrawal_cause(), Some(&cause));
        assert_eq!(facts.completed_steps(), Some(1));
        let sent = send("synthetic-queried-id");
        let block = policy
            .stopped_turn(&sent, &sent, &delivered("r1"), &facts)
            .unwrap();
        let hold = CatalogHold::new("hold".into(), block, 0);
        assert_eq!(hold.next_check_at_ms(), Some(first_look), "{cause:?}");
        assert!(
            matches!(hold.kind(), CatalogHoldKind::Continuation { stopped_run_id } if stopped_run_id == "r1")
        );
    }

    // A message whose turn came while the list was away: nothing ran, so the message
    // itself is held and goes out again.
    let refresh_failed = sample!("queued-refresh-failed.json");
    let mut replaced = sample!("pending-frozen-due.json");
    let replaced_send = replaced["send"].take();
    for (run, queued, cause) in [
        (
            &refresh_failed,
            &refresh_failed["send"],
            CatalogCause::Other("model_list_refresh_failed".into()),
        ),
        (
            &replaced["run"],
            &replaced_send,
            CatalogCause::ModelListReplaced,
        ),
    ] {
        let facts = read(run, "due");
        assert_eq!(facts.withdrawal_cause(), Some(&cause));
        assert_eq!(facts.completed_steps(), Some(0));
        let sent = send("synthetic-queried-id");
        let reply = receipt(queued.clone());
        let block = policy.queued_refusal(&sent, &sent, &reply).unwrap();
        assert!(block.proof().spends_send_id());
        assert_eq!(block.send().submission_id.as_deref(), Some("sub-due"));
        assert_eq!(block.send().run_id.as_deref(), Some("due"));
        assert!(policy.stopped_turn(&sent, &sent, &reply, &facts).is_none());
        let hold = CatalogHold::new("hold".into(), block, 0);
        assert_eq!(hold.kind(), &CatalogHoldKind::Input);
    }

    let refusal =
        |body: Value| mapped_module_error(OP_SESSION_SEND, serde_json::from_value(body).unwrap());
    let new_send = refusal(sample!("withdrawn-new-send.json"));
    let block = policy
        .direct_send_refusal(&send("synthetic-direct-id"), &new_send)
        .unwrap();
    assert!(!block.proof().spends_send_id());
    // While the runner still loads the new list, the ordinary retry is right.
    let loading = refusal(sample!("pending-new-send.json"));
    assert!(policy
        .direct_send_refusal(&send("synthetic-direct-id"), &loading)
        .is_none());
    assert!(
        matches!(&loading, LlmRunnerConsumerError::Module { code, .. } if retryable_refusal_code(code))
    );
}

#[test]
fn synthetic_controls_require_typed_evidence_and_matching_ids() {
    let (policy, _) = test_policy(vec![], "synthetic continuation");
    let sent = CatalogSend {
        run_id: Some("run".into()),
        submission_id: Some("sub".into()),
        ..send("send-text")
    };
    let err = |method: &str, code: &str| {
        mapped_module_error(
            method,
            subc_protocol::ErrorBody::new(code, "catalog_withdrawn"),
        )
    };
    assert!(policy
        .direct_send_refusal(&sent, &err("routing.select", "catalog_withdrawn"))
        .is_none());
    assert!(policy
        .direct_send_refusal(&sent, &err(OP_SESSION_SEND, "other"))
        .is_none());
    assert!(policy
        .direct_send_refusal(
            &sent,
            &LlmRunnerConsumerError::Unavailable("catalog_withdrawn".into())
        )
        .is_none());
    // The code alone must never resend: it also ends runs that had started.
    assert!(!retryable_refusal_code("catalog_withdrawn"));
    assert!(!wait_refusal_code("catalog_withdrawn"));

    let status = |patch: Value| {
        let mut status = json!({"state":"not_delivered", "reason":"catalog_withdrawn", "run_id":"run", "submission_id":"sub"});
        status
            .as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        receipt(status)
    };
    assert!(policy
        .queued_refusal(&sent, &send("send-photo"), &status(json!({})))
        .is_none());
    let other = receipt(json!({"state":"unknown", "delivered":{"as":"unknown"}, "run_id":"other"}));
    assert_eq!(other.response, LlmRunnerSendResponse::Unknown);
    assert!(!policy.status_matches(&sent, &sent, &other));
    for wrong in [
        json!({"run_id":"other"}),
        json!({"submission_id":"other"}),
        json!({"session_id":"other"}),
        json!({"send_id":"send-photo"}),
        json!({"state":"pending"}),
        json!({"submission_id":17}),
    ] {
        assert!(
            policy
                .queued_refusal(&sent, &sent, &status(wrong.clone()))
                .is_none(),
            "{wrong}"
        );
    }
    for cause in [None, Some("future_reason")] {
        let mut full = json!({"state":"error", "awaits":{"party":"caller","since_ms":0},"usage":{"steps":0},
            "error":{"class":"transient","provider_code":"catalog_withdrawn", "message":"synthetic: nothing was written"}});
        if let Some(cause) = cause {
            full["error"]["cause"] = json!(cause);
        }
        let full = policy
            .full_run_status(
                &sent.session_id,
                "run",
                &serde_json::from_value(full).unwrap(),
            )
            .unwrap();
        assert_eq!(full.completed_steps(), Some(0));
        for reply in [
            json!({"state":"finished","run_id":"run"}),
            json!({"state":"finished","run_id":"run","delivered":{"as":"turn"}}),
            json!({"state":"finished","run_id":"run","delivered":{"as":"step","ref":"step"}}),
            json!({"state":"finished","run_id":"run","delivered":{"as":"turn","ref":"other"}}),
        ] {
            assert!(policy
                .stopped_turn(&sent, &sent, &receipt(reply), &full)
                .is_none());
        }
        let block = policy
            .stopped_turn(&sent, &sent, &delivered("run"), &full)
            .unwrap();
        assert_eq!(
            block.cause(),
            &cause.map_or(CatalogCause::Withdrawn, |cause| CatalogCause::Other(
                cause.into()
            ))
        );
        assert_eq!(
            CatalogHold::new("hold".into(), block, 0).next_check_at_ms(),
            Some(30_000)
        );
    }
}

#[tokio::test]
async fn synthetic_status_reader_never_sends_and_keeps_unknown_distinct() {
    for advertised in [false, true] {
        let runner = ScriptedBroca::new(Arc::new(|_, request| {
            Box::pin(async move {
                assert_eq!(request["method"], SESSION_SEND_STATUS);
                if request["params"]["send_id"] == "unknown-send" {
                    Err(json!({"code":"unknown_send", "message":"synthetic"}))
                } else {
                    assert_eq!(request["params"]["send_id"], "unknown-reply");
                    Ok(json!({"state":"unknown"}))
                }
            })
        }));
        *runner.description.lock().unwrap() = json!({"majors":[{"version":"llm-runner/v1"}], "capabilities": if advertised { vec!["send_status"] } else { vec![] }});
        let consumer = runner.consumer();
        let root = Path::new("/synthetic");
        let unknown_send = consumer
            .read_send_status_once(root, "session", None, "unknown-send")
            .await
            .unwrap();
        let unknown_reply = consumer
            .read_send_status_once(root, "session", None, "unknown-reply")
            .await
            .unwrap();
        let calls = runner.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|(_, _, call)| call["method"] == SESSION_SEND_STATUS)
                .count(),
            if advertised { 2 } else { 0 }
        );
        assert!(!calls
            .iter()
            .any(|(_, _, call)| call["method"] == OP_SESSION_SEND));
        if advertised {
            assert_eq!(unknown_send, Some(LlmRunnerSendFollow::UnknownSend));
            assert!(
                matches!(unknown_reply, Some(LlmRunnerSendFollow::Reply(reply)) if reply.response == LlmRunnerSendResponse::Unknown)
            );
        } else {
            assert_eq!((unknown_send, unknown_reply), (None, None));
        }
    }
}
