use crate::llm_runner_consumer::{
    decode_head_reply, decode_read_page, finish_read_pages, full_message,
    is_permanent_send_refusal, prepare_task_worker_send, prepare_task_worker_send_or_replay,
    read_page_from_wire_value, read_snapshot_from_page, safe_stop_params, scope_refusal_latches,
    send_request, subscribe_params, LlmRunnerConsumerError, LlmRunnerReadPagePart,
    LlmRunnerRunState, LlmRunnerStreamCursor, LlmRunnerSubscribeFrom, RawCallTransport,
    SendDelivery, SendToolMode, OP_SESSION_SEND,
};
use cortexkit_role_llm_runner as contract;
use prefrontal_core::manager::canonical::CanonicalPart;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

fn sample(name: &str) -> Value {
    serde_json::from_str(contract::vectors::file(name).expect("published sample")).unwrap()
}

#[test]
fn published_mode3_heads_and_pages_use_real_readers() {
    for row in sample("head.json")["answers"].as_array().unwrap() {
        decode_head_reply(row["answer"].clone()).unwrap();
    }
    decode_head_reply(sample("head-incarnation.json")).unwrap();
    let mut pages = 0;
    // Raw history entries share read-page message identities. Exercise every
    // published raw read/history sample, including optional extension fields.
    fn visit(value: &Value, pages: &mut usize) {
        if let Some(messages) = value.get("messages").and_then(Value::as_array) {
            if value.get("history_version").is_some()
                && value.get("incarnation").is_some()
                && messages
                    .iter()
                    .all(|message| message.get("message").is_some())
            {
                let page = decode_read_page(value.clone()).unwrap();
                assert_eq!(page.history_version, value["history_version"].as_u64());
                assert_eq!(page.incarnation.as_deref(), value["incarnation"].as_str());
                assert_eq!(page.messages.len(), messages.len());
                for (actual, wire) in page.messages.iter().zip(messages) {
                    assert_eq!(actual.mid.as_deref(), wire["mid"].as_str());
                    assert_eq!(actual.ordinal, wire["ordinal"].as_u64().unwrap());
                }
                *pages += 1;
                return;
            }
        }
        match value {
            Value::Object(object) => object.values().for_each(|v| visit(v, pages)),
            Value::Array(array) => array.iter().for_each(|v| visit(v, pages)),
            _ => {}
        }
    }
    for name in ["history.json", "read-pages.json"] {
        let before = pages;
        visit(&sample(name)["pages"], &mut pages);
        assert!(pages > before, "no pages exercised from {name}");
    }
    visit(&sample("read-renumbering-switch.json")["after"], &mut pages);
    assert!(pages >= 8, "only {pages} pages decoded");
}

#[test]
fn renumbering_switch_keeps_stable_mids_and_expires_cached_ordinals() {
    let switch = sample("read-renumbering-switch.json");
    assert!(decode_read_page(switch["before"].clone()).is_err());
    let page = decode_read_page(switch["after"].clone()).unwrap();
    let snapshot = read_snapshot_from_page(page.clone());
    for (message, before) in snapshot
        .messages
        .iter()
        .zip(switch["before"]["messages"].as_array().unwrap())
    {
        assert_eq!(message.message_id.as_deref(), before["mid"].as_str());
    }
    assert_eq!(
        page.messages.iter().map(|m| m.ordinal).collect::<Vec<_>>(),
        [1, 2]
    );
    let mapped = crate::manager_runtime::runner_transcript_page(page);
    assert_eq!(
        mapped["history_version"],
        switch["after"]["history_version"]
    );
    assert_ne!(
        mapped["history_version"],
        switch["history_version_before_switch"]
    );
}

#[tokio::test]
async fn paging_rejects_either_snapshot_component_changing() {
    let original = sample("read-renumbering-switch.json")["after"].clone();
    for field in ["history_version", "incarnation"] {
        let mut first = decode_read_page(original.clone()).unwrap();
        first.next_from_ordinal = Some(3);
        let mut changed = original.clone();
        changed[field] = if field == "history_version" {
            json!(6)
        } else {
            json!("replacement-record")
        };
        let changed = decode_read_page(changed).unwrap();
        assert!(
            matches!(
                finish_read_pages(first, 1, |_| std::future::ready(Ok(changed.clone()))).await,
                Err(LlmRunnerConsumerError::HistoryChanged)
            ),
            "{field}"
        );
    }
}

#[test]
fn required_snapshot_fields_are_not_optional() {
    for field in ["history_version", "incarnation"] {
        let mut head = sample("head-incarnation.json");
        head.as_object_mut().unwrap().remove(field);
        assert!(decode_head_reply(head).is_err(), "head {field}");
        let mut page = sample("read-renumbering-switch.json")["after"].clone();
        page.as_object_mut().unwrap().remove(field);
        assert!(decode_read_page(page).is_err(), "page {field}");
    }
}

#[tokio::test]
async fn real_runner_request_builders_decode_as_mode3_requests() {
    use std::sync::Mutex;
    struct Requests(Mutex<BTreeSet<String>>);
    impl RawCallTransport for Requests {
        fn call<'a>(
            &'a self,
            _: RouteTarget,
            _: BindIdentity,
            body: Vec<u8>,
            _: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                let method = request["method"].as_str().unwrap();
                let params = request["params"].clone();
                macro_rules! decode {
                    ($ty:ty) => {
                        let _: $ty = serde_json::from_value(params.clone()).unwrap();
                    };
                }
                match method {
                    "role.describe" => {}
                    "session.head" => {
                        decode!(contract::read::HeadRequest);
                    }
                    "session.read" => {
                        decode!(contract::read::ReadRequest);
                        assert!(params.get("lineage_id").is_none());
                    }
                    "session.baseline" => {
                        decode!(contract::baseline::BaselineRequest);
                    }
                    "run.status" => {
                        decode!(contract::run::RunStatusRequest);
                    }
                    "run.result" => {
                        decode!(contract::run::RunResultRequest);
                    }
                    "run.cancel" => {
                        decode!(contract::run::RunCancelRequest);
                    }
                    "session.retract" => {
                        decode!(contract::retract::RetractRequest);
                    }
                    "session.release" => {
                        decode!(contract::session_retention::ReleaseRequest);
                    }
                    "session.send_status" => {
                        decode!(contract::send_status::SendStatusRequest);
                    }
                    other => panic!("unvalidated runner request {other}"),
                }
                self.0.lock().unwrap().insert(method.into());
                let result = if method == "role.describe" {
                    json!({"majors":[{"version":"llm-runner/v1","ops":["session.send_status"]}],
                        "capabilities":["send_status"]})
                } else {
                    json!({})
                };
                Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
            })
        }
    }
    let requests = Arc::new(Requests(Mutex::new(BTreeSet::new())));
    let consumer =
        crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
            requests.clone(),
        );
    let root = Path::new("/mode3-contract");
    let _ = consumer.session_head(root, "session").await;
    let _ = consumer.read_page(root, "session", None, 10).await;
    let _ = consumer.read_page(root, "session", Some(1), 10).await;
    let _ = consumer
        .read_page_in(root, "session", Some(1), 10, None)
        .await;
    let _ = consumer.session_baseline_read(root, "session", None).await;
    let _ = consumer.status_snapshot(root, "session", Some("run")).await;
    let _ = consumer.run_result(root, "session", "run").await;
    let _ = consumer.cancel(root, "session", "run").await;
    let _ = consumer.retract(root, "session", "submission", None).await;
    let _ = consumer.release_session(root, "session").await;
    let _ = consumer
        .read_send_status_once(root, "session", None, "send")
        .await;
    assert_eq!(
        *requests.0.lock().unwrap(),
        [
            "role.describe",
            "session.head",
            "session.read",
            "session.baseline",
            "run.status",
            "run.result",
            "run.cancel",
            "session.retract",
            "session.release",
            "session.send_status"
        ]
        .into_iter()
        .map(str::to_string)
        .collect()
    );

    for mode in [
        SendToolMode::Empty,
        SendToolMode::Inherit,
        SendToolMode::Custom(json!([])),
        SendToolMode::Worker,
    ] {
        let wire = send_request("session", "send", json!({"prompt":"p","model":{"provider":"p","model":"m"},"route_decision_id":"decision"}), mode).unwrap();
        let typed: contract::send::SendRequest = serde_json::from_value(wire).unwrap();
        assert_eq!(typed.route_decision_id.as_deref(), Some("decision"));
        assert!(!typed.runner_params.contains_key("route_decision_id"));
        typed.check_prompt().unwrap();
        typed.check_compaction_item().unwrap();
    }
    for from in [
        LlmRunnerSubscribeFrom::Start,
        LlmRunnerSubscribeFrom::Live,
        LlmRunnerSubscribeFrom::After(LlmRunnerStreamCursor {
            wal_seq: 1,
            sub_index: 0,
            incarnation: None,
            digest: None,
        }),
    ] {
        let _: contract::subscribe::SubscribeRequest =
            serde_json::from_value(subscribe_params(from)).unwrap();
    }
    for supported in [false, true] {
        let _: contract::run::RunCancelRequest =
            serde_json::from_value(safe_stop_params("run", supported, false)).unwrap();
    }
}

#[test]
fn worker_route_decision_is_frozen_in_each_recorded_run_start() {
    use prefrontal_core::manager::ManagerTaskStore;
    let scratch = prefrontal_core_store::ScratchDir::new("mode3-route-decision");
    let store = crate::runtime_tests::runner::llm_runner_consumer::store_with_broca_task(
        &scratch, "session",
    );
    let mut task = store.get_task("bg_scope_refusal").unwrap().unwrap();
    task.routing_json = Some(json!({"decisionID":"decision-original"}).to_string());
    let mut state = LlmRunnerRunState::default();
    let request = prepare_task_worker_send(
        &task,
        "session",
        "send",
        json!({"prompt":"p","model":{"provider":"p","model":"m"}}),
        SendDelivery::Queue,
        &mut state,
    )
    .unwrap();
    let typed: contract::send::SendRequest = serde_json::from_value(request.clone()).unwrap();
    assert_eq!(
        typed.route_decision_id.as_deref(),
        Some("decision-original")
    );
    task.routing_json = Some(json!({"decisionID":"decision-new"}).to_string());
    let replay = prepare_task_worker_send_or_replay(
        &task,
        None,
        "session",
        "send",
        json!({}),
        SendDelivery::Queue,
        Some(&request),
        &mut state,
    )
    .unwrap();
    assert_eq!(replay["route_decision_id"], "decision-original");
    let steer = prepare_task_worker_send(
        &task,
        "session",
        "steer",
        json!({"prompt":"p"}),
        SendDelivery::Steer,
        &mut state,
    )
    .unwrap();
    assert!(steer.get("route_decision_id").is_none());
    for (frozen, expected) in [
        (
            json!({"send_id":"old","prompt":"p","model":{"provider":"p","id":"m"}}),
            "decision-new",
        ),
        (request, "decision-original"),
    ] {
        let next = prepare_task_worker_send_or_replay(
            &task,
            None,
            "session",
            "next",
            json!({"broca_frozen_request":frozen}),
            SendDelivery::Queue,
            None,
            &mut state,
        )
        .unwrap();
        let next: contract::send::SendRequest = serde_json::from_value(next).unwrap();
        assert_eq!(next.route_decision_id.as_deref(), Some(expected));
    }
}

#[test]
fn head_decoder_preserves_history_intake_for_tool_result_scan() {
    let value =
        json!({"history_version":1,"incarnation":"history-intake","history_intake":"running"});
    let decoded = decode_head_reply(value.clone()).unwrap();
    assert_eq!(decoded, value);
    let typed: contract::read::HeadMeta = serde_json::from_value(decoded).unwrap();
    assert_eq!(typed.history_intake.as_deref(), Some("running"));
}

#[test]
fn published_reader_extensions_match_the_contract_decoders() {
    fn visit(value: &Value, pages: &mut usize, heads: &mut usize) {
        if value.get("history_version").is_some() && value.get("incarnation").is_some() {
            if value.get("messages").is_some() {
                let expected = serde_json::from_value::<contract::read::ReadPage>(value.clone());
                let actual = decode_read_page(value.clone());
                match expected {
                    Ok(expected) => {
                        let actual = actual.unwrap();
                        assert_eq!(actual.history_version, Some(expected.history_version));
                        assert_eq!(
                            actual.incarnation.as_deref(),
                            Some(expected.incarnation.as_str())
                        );
                        assert_eq!(
                            actual
                                .messages
                                .iter()
                                .map(|m| m.mid.as_deref())
                                .collect::<Vec<_>>(),
                            expected
                                .messages
                                .iter()
                                .map(|m| Some(m.mid.as_str()))
                                .collect::<Vec<_>>()
                        );
                    }
                    Err(_) => assert!(actual.is_err()),
                }
                *pages += 1;
                return;
            } else if value.get("first_ordinal").is_some() || value.get("updated_at").is_some() {
                let expected = serde_json::from_value::<contract::read::HeadMeta>(value.clone());
                assert_eq!(decode_head_reply(value.clone()).is_ok(), expected.is_ok());
                *heads += 1;
                return;
            }
        }
        match value {
            Value::Object(object) => object.values().for_each(|v| visit(v, pages, heads)),
            Value::Array(array) => array.iter().for_each(|v| visit(v, pages, heads)),
            _ => {}
        }
    }
    let (mut pages, mut heads) = (0, 0);
    for (name, bytes) in contract::vectors::FILES {
        if (name.starts_with("read-") || name.starts_with("head") || name.starts_with("history"))
            && name.ends_with(".json")
        {
            visit(
                &serde_json::from_str::<Value>(bytes).unwrap(),
                &mut pages,
                &mut heads,
            );
        }
    }
    assert!(
        pages >= 10 && heads >= 5,
        "decoded {pages} pages and {heads} heads"
    );
}

#[tokio::test]
async fn exact_message_reads_do_not_pair_results_across_snapshots() {
    use std::sync::Mutex;
    struct Pages(Mutex<std::collections::VecDeque<Value>>);
    impl RawCallTransport for Pages {
        fn call<'a>(
            &'a self,
            _: RouteTarget,
            _: BindIdentity,
            body: Vec<u8>,
            _: CallOptions,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>,
        > {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                if request["method"] == "role.describe" {
                    return Ok(crate::test_support::runner::NO_DISPLAY_FACTS_DESCRIBE.to_vec());
                }
                assert_eq!(request["method"], "session.read");
                let _: contract::read::ReadRequest =
                    serde_json::from_value(request["params"].clone()).unwrap();
                Ok(serde_json::to_vec(
                    &json!({"result":self.0.lock().unwrap().pop_front().unwrap()}),
                )
                .unwrap())
            })
        }
    }
    for changed in [None, Some("history_version"), Some("incarnation")] {
        let first = json!({"history_version":1,"incarnation":"record","next_from_ordinal":2,
            "messages":[{"ordinal":1,"mid":"call-mid","message":{"role":"assistant","content":[
                {"type":"tool_call","tool_name":"read","tool_call_id":"call","input":{}}]}}]});
        let mut second = json!({"history_version":1,"incarnation":"record",
            "messages":[{"ordinal":2,"mid":"result-mid","message":{"role":"tool","content":[
                {"type":"tool_result","tool_call_id":"call","output":"complete","is_error":false}]}}]});
        if let Some(field) = changed {
            second[field] = if field == "history_version" {
                json!(2)
            } else {
                json!("other-record")
            };
        }
        let consumer =
            crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
                Arc::new(Pages(Mutex::new([first, second].into()))),
            );
        let reply =
            full_message::broca_message(&consumer, Path::new("/mode3-contract"), "session", 1)
                .await;
        if changed.is_some() {
            assert!(reply
                .unwrap_err()
                .contains("history changed while it was being read page by page"));
        } else {
            assert_eq!(
                reply.unwrap()["messages"][0]["parts"][0]["content"],
                "complete"
            );
        }
    }
}

#[test]
fn runner_head_request_builders_decode_as_mode3_requests() {
    let plan = json!({"tool_items":[],"system_text_items":[]});
    let _: contract::adopt::AdoptRequest =
        serde_json::from_value(crate::runner_head::adopt_request(&plan, "plan-id")).unwrap();
    for required in [None, Some(false), Some(true)] {
        let request = crate::runner_head_refresh::refresh_request(
            plan.as_object().unwrap().clone(),
            "immediately",
            1,
        );
        let params = crate::runner_head_refresh::refresh_send_params(request, required);
        if required.is_some() {
            let _: contract::session_change::RelaunchRefreshRequest =
                serde_json::from_value(params).unwrap();
        } else {
            let _: contract::session_change::RefreshRequest =
                serde_json::from_value(params).unwrap();
        }
    }
    let _: contract::session_change::RefreshPolicyRequest = serde_json::from_value(json!(
        crate::runner_head_refresh::refresh_policy_request(1, "immediately", "policy".into())
    ))
    .unwrap();
    let _: contract::session_change::FlushPrefixRequest = serde_json::from_value(json!(
        crate::runner_head_refresh::flush_prefix_request("flush".into())
    ))
    .unwrap();
    for harness in ["pi", "opencode"] {
        let wire = crate::inbox::runner_head::send_request(
            "send",
            "prompt",
            harness,
            &json!({"provider":"p","model":"m"}),
        );
        assert!(wire.get("retention").is_none());
        assert!(wire.get("retention_policy").is_none());
        let request: contract::send::SendRequest = serde_json::from_value(wire).unwrap();
        request.check_prompt().unwrap();
    }
}

#[test]
fn persisted_fork_refusals_remain_permanent_without_the_retired_fork_protocol() {
    let error = LlmRunnerConsumerError::Module {
        method: OP_SESSION_SEND.into(),
        code: "fork_unsupported".into(),
        message: "refused".into(),
        detail: None,
    };
    assert!(is_permanent_send_refusal(&error));
}

#[test]
fn frozen_scope_mismatches_end_the_send_without_latching_session_ownership() {
    use contract::errors::{
        SCOPE_AGENT_ID_MISMATCH, SCOPE_FLOW_ID_MISMATCH, SCOPE_RUN_ID_MISMATCH,
        SCOPE_SENDER_MISMATCH,
    };
    for (code, field) in [
        (SCOPE_SENDER_MISMATCH, "sender"),
        (SCOPE_FLOW_ID_MISMATCH, "flow_id"),
        (SCOPE_RUN_ID_MISMATCH, "run_id"),
        (SCOPE_AGENT_ID_MISMATCH, "agent_id"),
    ] {
        let error = LlmRunnerConsumerError::Module {
            method: OP_SESSION_SEND.into(),
            code: code.into(),
            message: "refused".into(),
            detail: Some(json!({"field":field})),
        };
        assert!(is_permanent_send_refusal(&error), "{code}");
        assert!(!scope_refusal_latches(code), "{code}");
    }
}

#[test]
fn read_display_completion_and_reasoning_summaries_are_additive() {
    use contract::read::{ReadMessage, ReadPage, ReasoningSummary};
    let body = json!({"role":"assistant","content":[
        {"type":"redacted_reasoning","provider_format":"open_ai_responses",
         "data":json!({"type":"reasoning","id":"rs","summary":[{"type":"summary_text","text":"readable summary"}]}).to_string()},
        {"type":"text","text":"answer"}
    ]});
    let entry = ReadMessage::new(1, "finished-mid", body.clone())
        .with_role("assistant")
        .with_written_at(100)
        .with_completed_at(200)
        .with_reasoning_summaries(vec![ReasoningSummary::new(0, "readable summary")]);
    let wire = json!(ReadPage::new(1, "additive-record", vec![entry]));
    assert_eq!(wire["messages"][0]["message"], body);
    let page = read_page_from_wire_value(wire).unwrap();
    let message = &page.messages[0];
    assert_eq!(message.mid.as_deref(), Some("finished-mid"));
    assert_eq!(message.created_at_ms, Some(100));
    assert_eq!(message.completed_at_ms, Some(200));
    assert!(
        matches!(&message.parts[..], [LlmRunnerReadPagePart::Canonical(CanonicalPart::Text {text})] if text == "answer")
    );
}

/// A chat that changed its program is read from its sealed file from then on.
/// Its messages must stay the same ones, in the same places, with the same answer.
#[test]
fn sealed_and_open_reads_of_one_chat_agree() {
    use crate::llm_runner_consumer::service_items::latest_assistant_text;
    for (harness, open, sealed) in [
        (
            "pi",
            include_str!("../../../../../test-vectors/thalamus-sealed-pairs-v1.5/pi/session-read.harness.json"),
            include_str!("../../../../../test-vectors/thalamus-sealed-pairs-v1.5/pi/session-read.sealed.json"),
        ),
        (
            "claude-code",
            include_str!("../../../../../test-vectors/thalamus-sealed-pairs-v1.5/claude-code/session-read.harness.json"),
            include_str!("../../../../../test-vectors/thalamus-sealed-pairs-v1.5/claude-code/session-read.sealed.json"),
        ),
        (
            "opencode2",
            include_str!("../../../../../test-vectors/thalamus-sealed-pairs-v1.5/opencode2/session-read.harness.json"),
            include_str!("../../../../../test-vectors/thalamus-sealed-pairs-v1.5/opencode2/session-read.sealed.json"),
        ),
        (
            "antigravity",
            include_str!("../../../../../test-vectors/thalamus-sealed-pairs-v1.5/antigravity/session-read.harness.json"),
            include_str!("../../../../../test-vectors/thalamus-sealed-pairs-v1.5/antigravity/session-read.sealed.json"),
        ),
    ] {
        let read = |raw: &str| {
            let page = decode_read_page(serde_json::from_str(raw).unwrap())
                .unwrap_or_else(|error| panic!("{harness}: {error:?}"));
            let places = page
                .messages
                .iter()
                .map(|message| (message.mid.clone(), message.ordinal))
                .collect::<Vec<_>>();
            let answer = latest_assistant_text(&read_snapshot_from_page(page).messages);
            (places, answer)
        };
        let (open, sealed) = (read(open), read(sealed));
        assert!(!open.0.is_empty(), "{harness}");
        // The Antigravity sample ends in a call and holds no answer.
        assert_eq!(open.1.is_some(), harness != "antigravity", "{harness}");
        assert_eq!(open, sealed, "{harness}");
    }
}

/// A model that changes during a turn leaves rows of its own in the chat. Every program's
/// reads keep their messages, places and speakers, and end in the turn's answer.
#[test]
fn reads_after_a_model_change_keep_messages_speakers_and_answer() {
    use crate::llm_runner_consumer::service_items::latest_assistant_text;
    for (name, raw) in [
        (
            "antigravity_refuses",
            include_str!("../../../../../test-vectors/thalamus-model-reads-v2/antigravity_refuses.json"),
        ),
        (
            "antigravity_takes_a_picked_model_at_its_next_request",
            include_str!("../../../../../test-vectors/thalamus-model-reads-v2/antigravity_takes_a_picked_model_at_its_next_request.json"),
        ),
        (
            "antigravity_takes_another_effort_at_its_next_request",
            include_str!("../../../../../test-vectors/thalamus-model-reads-v2/antigravity_takes_another_effort_at_its_next_request.json"),
        ),
        (
            "claude_code_refuses",
            include_str!("../../../../../test-vectors/thalamus-model-reads-v2/claude_code_refuses.json"),
        ),
        (
            "claude_code_takes_a_picked_model_at_its_next_request",
            include_str!("../../../../../test-vectors/thalamus-model-reads-v2/claude_code_takes_a_picked_model_at_its_next_request.json"),
        ),
        (
            "claude_code_takes_another_effort_at_its_next_request",
            include_str!("../../../../../test-vectors/thalamus-model-reads-v2/claude_code_takes_another_effort_at_its_next_request.json"),
        ),
        (
            "opencode2_refuses",
            include_str!("../../../../../test-vectors/thalamus-model-reads-v2/opencode2_refuses.json"),
        ),
        (
            "opencode2_takes_a_picked_model_at_its_next_request",
            include_str!("../../../../../test-vectors/thalamus-model-reads-v2/opencode2_takes_a_picked_model_at_its_next_request.json"),
        ),
        (
            "opencode2_takes_another_effort_at_its_next_request",
            include_str!("../../../../../test-vectors/thalamus-model-reads-v2/opencode2_takes_another_effort_at_its_next_request.json"),
        ),
        (
            "pi_refuses",
            include_str!("../../../../../test-vectors/thalamus-model-reads-v2/pi_refuses.json"),
        ),
        (
            "pi_takes_a_picked_model_at_its_next_request",
            include_str!("../../../../../test-vectors/thalamus-model-reads-v2/pi_takes_a_picked_model_at_its_next_request.json"),
        ),
        (
            "pi_takes_another_thinking_level_at_its_next_request",
            include_str!("../../../../../test-vectors/thalamus-model-reads-v2/pi_takes_another_thinking_level_at_its_next_request.json"),
        ),
    ] {
        let wire: Value = serde_json::from_str(raw).unwrap();
        let recorded = wire["messages"].as_array().unwrap();
        let page = decode_read_page(wire.clone()).unwrap_or_else(|error| panic!("{name}: {error:?}"));
        let places = page
            .messages
            .iter()
            .map(|message| (message.mid.clone(), message.ordinal))
            .collect::<Vec<_>>();
        let expected = recorded
            .iter()
            .map(|message| {
                (
                    message["mid"].as_str().map(str::to_owned),
                    message["ordinal"].as_u64().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(places, expected, "{name}");
        for (message, recorded) in page.messages.iter().zip(recorded) {
            let result = message.parts.iter().any(|part| {
                matches!(
                    part,
                    LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult { .. })
                )
            });
            assert!(result || recorded["role"] != "tool", "{name}: {recorded}");
        }
        let snapshot = read_snapshot_from_page(page);
        let speakers = snapshot
            .messages
            .iter()
            .map(|message| message.role.as_str())
            .collect::<Vec<_>>();
        let expected = recorded
            .iter()
            .map(|message| message["role"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(speakers, expected, "{name}");
        assert!(latest_assistant_text(&snapshot.messages).is_some(), "{name}");
    }
}
