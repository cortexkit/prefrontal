//! Reader compatibility with Broca's named-speaker serializer captures.

use crate::llm_runner_consumer::{
    contract_read_page, contract_read_reply, decode_send_reply_envelope, is_permanent_send_refusal,
    map_status_snapshot, mapped_module_error, parse_envelope, read_page_from_wire_value,
    read_snapshot_from_wire_value, status_snapshot_from_advertised_envelope, subscribe_params,
    LlmRunnerConsumer, LlmRunnerConsumerError, LlmRunnerLineageRunState, LlmRunnerReadEnvelope,
    LlmRunnerReadPage, LlmRunnerReadPagePart, LlmRunnerSendResponse, LlmRunnerSubscribeFrom,
    RawCallTransport, RunStatusEnvelope, CORE_MODULE_ID, OP_RUN_STATUS, OP_SESSION_READ,
    OP_SESSION_SEND,
};
use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart, StopReason};
use prefrontal_core::manager::session_status::CanonicalStatus;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

macro_rules! captures {
    ($($name:literal),+ $(,)?) => {
        const CAPTURES: &[(&str, &[u8])] = &[$(
            ($name, include_bytes!(concat!(
                "../../../../../test-vectors/broca-speaks-for-name-v1/", $name
            ))),
        )+];
    };
}

captures!(
    "named-marks-send.json",
    "named-marks-read.json",
    "named-marks-run-status.json",
    "named-marks-reuse.json",
    "named-marks-reuse-2.json",
);

fn capture(path: &str) -> &'static [u8] {
    CAPTURES.iter().find(|(name, _)| *name == path).unwrap().1
}

fn reply(path: &str) -> Value {
    cortexkit_role_llm_runner::wire::read_reply(capture(path)).unwrap()
}

#[test]
fn broca_contract_named_speaker_capture_integrity() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../../../test-vectors/broca-speaks-for-name-v1/SHA256SUMS");
    assert_eq!(CAPTURES.len(), 5);
    assert_eq!(sums.lines().count(), CAPTURES.len());
    for (path, bytes) in CAPTURES {
        let expected = format!("{:x}  {path}", Sha256::digest(bytes));
        assert_eq!(
            sums.lines().filter(|line| *line == expected).count(),
            1,
            "{path}"
        );
    }
    assert_eq!(
        capture("named-marks-reuse.json"),
        capture("named-marks-reuse-2.json")
    );
}

#[derive(Default)]
struct Captured {
    requests: Mutex<Vec<Value>>,
    refusals: Mutex<VecDeque<&'static str>>,
}

impl RawCallTransport for Captured {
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
            self.requests.lock().unwrap().push(request.clone());
            let path = match request["method"].as_str().unwrap() {
                OP_SESSION_SEND => {
                    if let Some(path) = self.refusals.lock().unwrap().pop_front() {
                        return Err(CallError::Module(serde_json::from_slice(capture(path)).unwrap()));
                    }
                    "named-marks-send.json"
                }
                OP_SESSION_READ => "named-marks-read.json",
                OP_RUN_STATUS => "named-marks-run-status.json",
                "role.describe" => return Ok(include_bytes!(
                    "../../../../../test-vectors/broca-llm-runner-0821-writer-v1/role-describe.after.json"
                ).to_vec()),
                "session.baseline" => return Ok(crate::broca_session_change_fixtures::envelope(
                    crate::broca_session_change_fixtures::BASELINES[0].1,
                )),
                method => panic!("unexpected request: {method}"),
            };
            Ok(capture(path).to_vec())
        })
    }
}

fn consumer(transport: Arc<Captured>) -> LlmRunnerConsumer {
    crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(transport)
}

const RUN: &str = "run-sid-Example0000000000003e8";

#[tokio::test]
async fn broca_contract_named_speaker_head_and_worker_send_replies() {
    let bytes = capture("named-marks-send.json");
    let raw = reply("named-marks-send.json");
    assert_eq!(
        parse_envelope::<Value>(OP_SESSION_SEND, bytes).unwrap(),
        raw
    );
    let receipt = decode_send_reply_envelope(OP_SESSION_SEND, bytes).unwrap();
    let active = LlmRunnerSendResponse::Active { run_id: RUN.into() };
    assert_eq!(receipt.response, active);
    assert!(receipt.delivered.is_none(), "admission is not delivery");
    assert_eq!(
        crate::inbox::broca::reply_verdict(&receipt),
        crate::inbox::broca::BrocaVerdict::InCustody
    );
    assert_eq!(
        crate::inbox::runner_head::verdict(&Ok(raw.clone())),
        crate::inbox::runner_head::Verdict::Landed
    );
    assert_eq!(
        crate::fetch_plan::admission::baseline_from_send_reply(&raw).unwrap(),
        raw["baseline"]
    );
    assert_eq!(raw["baseline"]["items"].as_array().unwrap().len(), 3);
    assert_eq!(raw["baseline"]["accepted_generation"], 0);

    let core = consumer(Arc::new(Captured::default()));
    let request = serde_json::to_string(&json!({
        "send_id":"captured", "prompt":"words of another agent",
        (crate::message_marks::USER_TURN):true,
    }))
    .unwrap();
    let response = core
        .send_frozen(Path::new("/work/repo"), "sample", &request)
        .await
        .unwrap();
    assert_eq!(response, active);
}

#[tokio::test]
async fn broca_contract_named_speaker_run_status() {
    let raw = reply("named-marks-run-status.json");
    let typed: RunStatusEnvelope =
        parse_envelope(OP_RUN_STATUS, capture("named-marks-run-status.json")).unwrap();
    let snapshot = status_snapshot_from_advertised_envelope(typed, false);
    let core = consumer(Arc::new(Captured::default()));
    let status = core
        .status_snapshot(Path::new("/work/repo"), "sample", Some(RUN))
        .await
        .unwrap();
    for status in [&snapshot, &status] {
        assert_eq!(status.state, Some(LlmRunnerLineageRunState::Completed));
        assert_eq!(status.final_step_finish_reason.as_deref(), Some("stop"));
        assert_eq!(status.undelivered_steers, Some(vec![]));
        assert_eq!(status.usage.as_ref(), Some(&raw["usage"]));
        assert_eq!(map_status_snapshot(status, false), CanonicalStatus::Idle);
    }
    assert_eq!(status.run_id.as_deref(), Some(RUN));
    assert_eq!(raw["retries_used"], 0);
    assert!(
        raw.get("speaks_for").is_none(),
        "run status does not carry message marks"
    );
}

const TEXTS: [&str; 3] = [
    "prefrontal-core guidance\n\naft guidance\n\nmagic-context guidance",
    "words of another agent",
    "answer",
];
const ROLES: [&str; 3] = ["system", "user", "assistant"];
const MIDS: [&str; 3] = ["m0", "m1", "m2"];

fn assert_page(page: &LlmRunnerReadPage) {
    assert_eq!(page.messages.len(), 3);
    assert_eq!(page.history_version, Some(1794251254169));
    assert_eq!(
        page.incarnation.as_deref(),
        Some("00000000-0000-4000-8000-0000000003e8")
    );
    assert!(page.next_from_ordinal.is_none());
    let cursor = page.head.clone().unwrap().into_stream_cursor().unwrap();
    let head = json!({"wal_seq":4, "sub_index":0,
        "incarnation":"00000000-0000-4000-8000-0000000003e8", "digest":"c4e265c8c2874a71"});
    assert_eq!(serde_json::to_value(&cursor).unwrap(), head);
    assert_eq!(
        subscribe_params(LlmRunnerSubscribeFrom::After(cursor))["from"],
        head
    );
    for (index, message) in page.messages.iter().enumerate() {
        assert_eq!(message.ordinal, index as u64 + 1);
        assert_eq!(message.mid.as_deref(), Some(MIDS[index]));
        assert_eq!(message.role, ROLES[index]);
        assert_eq!(
            message.parts,
            [LlmRunnerReadPagePart::Canonical(CanonicalPart::Text {
                text: TEXTS[index].into(),
            })]
        );
    }
}

fn assert_transcript(messages: &[CanonicalMessage]) {
    use prefrontal_core::manager::canonical::MessageOrder;
    assert_eq!(messages.len(), 3);
    for (index, message) in messages.iter().enumerate() {
        assert_eq!(message.message_id.as_deref(), Some(MIDS[index]));
        assert_eq!(message.role, ROLES[index]);
        assert_eq!(message.seq, Some(MessageOrder::Ordinal(index as u64 + 1)));
        assert_eq!(
            message.created_at,
            if index == 2 {
                1794251254126
            } else {
                1794251254100
            }
        );
        assert_eq!(message.completed_at, (index == 2).then_some(1794251254126));
        let mut expected = vec![CanonicalPart::Text {
            text: TEXTS[index].into(),
        }];
        if index == 2 {
            expected.push(CanonicalPart::TurnEnd {
                stop_reason: StopReason::Stop,
            });
        }
        assert_eq!(message.parts, expected);
        assert!(!message.is_compaction);
        assert!(message.error.is_none());
    }
}

#[tokio::test]
async fn broca_contract_named_speaker_read_pages_cursors_and_transcripts() {
    let root = Path::new("/work/repo");
    let bytes = capture("named-marks-read.json");
    let raw: Value = parse_envelope(OP_SESSION_READ, bytes).unwrap();
    assert_eq!(raw, reply("named-marks-read.json"));
    let typed: cortexkit_role_llm_runner::read::ReadPage =
        serde_json::from_value(raw.clone()).unwrap();
    assert_eq!(typed.messages.len(), 3);
    for entry in &typed.messages[..2] {
        assert!(entry.notice);
        assert_eq!(entry.speaks_for.as_ref().unwrap().agent_id, "agent-a");
    }
    assert!(!typed.messages[2].notice);
    assert!(typed.messages[2].speaks_for.is_none());
    for row in &raw["messages"].as_array().unwrap()[..2] {
        assert_eq!(
            row["speaks_for"],
            json!({"agent_id":"agent-a", "name":"Ada"})
        );
        assert_eq!(row["notice"], true);
    }
    let _: LlmRunnerReadEnvelope = serde_json::from_value(raw.clone()).unwrap();
    let transport = Arc::new(Captured::default());
    let core = consumer(transport.clone());
    let scope = subc_client_rs::ScopeSelector::new(
        subc_protocol::Principal::Reserved {
            module_id: CORE_MODULE_ID.into(),
        },
        "named-speaker",
        Some(1),
    );
    for page in [
        contract_read_page(typed),
        contract_read_reply(raw.clone()).unwrap(),
        read_page_from_wire_value(raw.clone()).unwrap(),
        core.read_page(root, "sample", None, 100).await.unwrap(),
        core.read_page(root, "sample", Some(0), 100).await.unwrap(),
        core.read_page_in(root, "sample", None, 100, Some(&scope))
            .await
            .unwrap(),
        core.observed_page(root, "sample", None, 100).await.unwrap(),
    ] {
        assert_page(&page);
    }
    // Transcript and liveness projections keep words, order and closure times;
    // attribution-sensitive reads use ReadMessage rather than CanonicalMessage.
    for snapshot in [
        read_snapshot_from_wire_value(raw).unwrap(),
        core.read_snapshot(root, "sample").await.unwrap(),
        core.read_snapshot_in(root, "sample", Some(&scope))
            .await
            .unwrap(),
    ] {
        assert_eq!(
            snapshot.lineage_state.state,
            Some(LlmRunnerLineageRunState::Completed)
        );
        assert_eq!(snapshot.lineage_state.last_run_id.as_deref(), Some(RUN));
        assert_eq!(snapshot.lineage_state.reason.as_deref(), Some("completed"));
        assert_transcript(&snapshot.messages);
    }
    assert_transcript(&core.read(root, "sample").await.unwrap());
    let requests = transport.requests.lock().unwrap();
    let reads: Vec<_> = requests
        .iter()
        .filter(|r| r["method"] == OP_SESSION_READ)
        .collect();
    assert!(
        reads
            .iter()
            .any(|r| r["params"].get("from_ordinal").is_none()),
        "tail read"
    );
    assert!(
        reads.iter().any(|r| r["params"]["from_ordinal"] == 0),
        "full transcript starts at ordinal zero"
    );
}

#[tokio::test]
async fn broca_contract_named_speaker_reuse_mapping_and_permanence() {
    let root = Path::new("/work/repo");
    for path in ["named-marks-reuse.json", "named-marks-reuse-2.json"] {
        let raw: Value = serde_json::from_slice(capture(path)).unwrap();
        let body: subc_protocol::ErrorBody = serde_json::from_slice(capture(path)).unwrap();
        assert_eq!(body.code, "send_id_reuse");
        assert_eq!(body.detail.as_ref().unwrap()["field"], "speaks_for");
        assert_eq!(
            crate::message_marks::refused_field(&body),
            Some("speaks_for")
        );
        assert!(
            matches!(crate::inbox::runner_head::verdict(&Err(body.clone())),
            crate::inbox::runner_head::Verdict::Refused(error)
                if error == format!("{}: {}", body.code, body.message))
        );
        let mapped = mapped_module_error(OP_SESSION_SEND, body);
        assert!(is_permanent_send_refusal(&mapped));
        let wire = Arc::new(Captured {
            refusals: Mutex::new(VecDeque::from([path])),
            ..Default::default()
        });
        let request = serde_json::to_string(&json!({"send_id":"captured", "prompt":"words",
            (crate::message_marks::USER_TURN):true}))
        .unwrap();
        let error = consumer(wire.clone())
            .send_frozen(root, "sample", &request)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, LlmRunnerConsumerError::Module {method, code, message, detail}
            if method == OP_SESSION_SEND && code == "send_id_reuse"
            && message == raw["message"].as_str().unwrap() && detail.as_ref() == raw.get("detail"))
        );
        assert!(is_permanent_send_refusal(&error));
        assert_eq!(
            wire.requests
                .lock()
                .unwrap()
                .iter()
                .filter(|r| r["method"] == OP_SESSION_SEND)
                .count(),
            1,
            "without an alternate mark projection the refusal propagates: {path}"
        );
    }
}

#[tokio::test]
async fn broca_contract_named_speaker_reuse_prepared_and_scoped_retries() {
    for path in ["named-marks-reuse.json", "named-marks-reuse-2.json"] {
        for scoped in [false, true] {
            for refuse_twice in [false, true] {
                let refusals = if refuse_twice {
                    vec![path, path]
                } else {
                    vec![path]
                };
                let wire = Arc::new(Captured {
                    refusals: Mutex::new(refusals.into()),
                    ..Default::default()
                });
                let core = consumer(wire.clone());
                let scope = subc_client_rs::ScopeSelector::new(
                    subc_protocol::Principal::Reserved {
                        module_id: CORE_MODULE_ID.into(),
                    },
                    "named-speaker",
                    Some(1),
                );
                let request = json!({"send_id":"same", "prompt":"unchanged words", "notice":true});
                let response = core
                    .send_call(
                        Path::new("/work/repo"),
                        "sample",
                        scoped.then_some(&scope),
                        OP_SESSION_SEND,
                        request,
                    )
                    .await;
                if refuse_twice {
                    let CallError::Module(body) = response.unwrap_err() else {
                        panic!("expected the two module refusals");
                    };
                    let error = mapped_module_error(OP_SESSION_SEND, body);
                    let raw: Value = serde_json::from_slice(capture(path)).unwrap();
                    assert!(
                        matches!(&error, LlmRunnerConsumerError::Module {code, detail, ..}
                        if code == "invalid_params" && detail.as_ref() == Some(&json!({
                            "first_refusal":raw, "retry_refusal":raw,
                        })))
                    );
                    assert!(is_permanent_send_refusal(&error));
                } else {
                    assert_eq!(
                        parse_envelope::<Value>(OP_SESSION_SEND, &response.unwrap()).unwrap(),
                        reply("named-marks-send.json")
                    );
                }
                let requests = wire.requests.lock().unwrap();
                let sends: Vec<_> = requests
                    .iter()
                    .filter(|r| r["method"] == OP_SESSION_SEND)
                    .collect();
                assert_eq!(
                    sends.len(),
                    2,
                    "one alternate-mark attempt only: {path}, scoped={scoped}"
                );
                let mut expected = sends[0].clone();
                assert_eq!(expected["params"]["notice"], true);
                expected["params"].as_object_mut().unwrap().remove("notice");
                assert_eq!(
                    *sends[1], expected,
                    "retry must not change send id or words"
                );
            }
        }
    }
}

#[tokio::test]
async fn broca_contract_named_speaker_reuse_shared_head_and_worker_mark_fallback() {
    for path in ["named-marks-reuse.json", "named-marks-reuse-2.json"] {
        let body: subc_protocol::ErrorBody = serde_json::from_slice(capture(path)).unwrap();
        let mut sends = Vec::new();
        let request = json!({"send_id":"same", "prompt":"words of another agent",
            "notice":true, "speaks_for":{"agent_id":"agent-a", "name":"Ada"}});
        let result = crate::message_marks::send_with_fallback(
            "named-speaker",
            request.clone(),
            crate::message_marks::refused_field,
            crate::message_marks::both_refused,
            |request| {
                sends.push(request);
                std::future::ready(if sends.len() == 1 {
                    Err(body.clone())
                } else {
                    Ok(reply("named-marks-send.json"))
                })
            },
        )
        .await
        .unwrap();
        assert_eq!(result["run_id"], RUN);
        assert_eq!(sends.len(), 2);
        assert_eq!(sends[0], request);
        assert_eq!(
            sends[1],
            json!({"send_id":"same", "prompt":"words of another agent"})
        );
    }
    let prompt_reuse: subc_protocol::ErrorBody = serde_json::from_slice(include_bytes!(
        "../../../../../test-vectors/broca-llm-runner-0811-v1/core-after/session.send.refused.json"
    ))
    .unwrap();
    assert!(
        crate::message_marks::refused_field(&prompt_reuse).is_none(),
        "unrelated send-id fields do not trigger alternate-mark retries"
    );
    assert!(is_permanent_send_refusal(&mapped_module_error(
        OP_SESSION_SEND,
        prompt_reuse
    )));
}

#[tokio::test]
async fn broca_contract_named_speaker_worker_liveness_fresh_and_observed_transcripts() {
    let root = Path::new("/work/repo");
    let core = consumer(Arc::new(Captured::default()));
    let (fresh, gap) =
        crate::llm_runner_consumer::observation::fresh(core.read_with_diagnostics(root, "sample"))
            .await
            .unwrap();
    assert!(gap.is_none());
    assert_transcript(&fresh);
    let (observed, gap, reused) = core.observed_transcript(root, "sample").await.unwrap();
    assert!(gap.is_none());
    assert!(!reused);
    assert_transcript(&observed);
}

#[tokio::test]
async fn broca_contract_named_speaker_transcript_page_and_full_message() {
    let core = consumer(Arc::new(Captured::default()));
    let root = Path::new("/work/repo");
    let page = core.read_page(root, "sample", None, 100).await.unwrap();
    let rendered = crate::manager_runtime::runner_transcript_page(page);
    let rows = rendered["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rendered["history_version"], 1794251254169_u64);
    assert_eq!(
        rendered["lastRun"],
        json!({"lastRunId":RUN, "state":"completed", "reason":"completed"})
    );
    assert!(rendered["nextBeforeOrdinal"].is_null());
    for (index, row) in rows.iter().enumerate() {
        assert_eq!(row["ordinal"], index as u64 + 1);
        assert_eq!(row["role"], ROLES[index]);
        assert_eq!(row["messageId"], MIDS[index]);
        assert_eq!(row["text"], TEXTS[index]);
        assert_eq!(row["parts"], json!([{"type":"text", "text":TEXTS[index]}]));
        let full = crate::llm_runner_consumer::full_message::broca_message(
            &core,
            root,
            "sample",
            index as u64 + 1,
        )
        .await
        .unwrap();
        let mut expected = json!({"ordinal":index as u64 + 1,
            "role":ROLES[index], "parts":[{"type":"text", "text":TEXTS[index]}]});
        // The first two sample messages are marked as notices, and the full
        // message keeps that mark so they never read as the person's words.
        if index < 2 {
            expected["notice"] = json!(true);
        }
        assert_eq!(full, json!({"messages":[expected]}));
    }
}
