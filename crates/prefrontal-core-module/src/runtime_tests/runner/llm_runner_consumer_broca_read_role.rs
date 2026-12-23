use crate::broca_read_role_samples as samples;
use crate::broca_send_ids_samples as send_ids;
use crate::llm_runner_consumer::{
    contract_read_page, contract_read_reply, full_message, parse_envelope,
    parse_subscription_event, read_envelope_to_page, read_page_from_wire_value,
    read_snapshot_from_wire_value, subscribe_params, LlmRunnerConsumer, LlmRunnerLineageRunState,
    LlmRunnerReadEnvelope, LlmRunnerReadHead, LlmRunnerReadPagePart, LlmRunnerSubscribeFrom,
    RawCallTransport, CORE_MODULE_ID, OP_SESSION_READ,
};
use prefrontal_core::manager::canonical::CanonicalPart;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

#[test]
fn broca_send_ids_capture_integrity_and_exact_delta() {
    use sha2::{Digest, Sha256};
    let root = send_ids::root();
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    let mut checked = 0;
    for line in sums.lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
        checked += 1;
    }
    assert_eq!(checked, 11);
    for name in send_ids::READS {
        let before = send_ids::body("before", name);
        let after = send_ids::body("after", name);
        assert_eq!(
            send_ids::stable_identity(name, before.clone()),
            send_ids::stable_identity(name, send_ids::without_send_ids(after.clone())),
            "{name}"
        );
        assert_eq!(after["messages"].as_array().unwrap().len(), 15);
        let expected = [
            None,
            None,
            Some("keyed-send"),
            Some("steer-send"),
            Some("ordered-steer-send"),
            Some("system-send"),
            None,
            Some("sub-unkeyed"),
            None,
            Some("queued-send"),
            None,
            Some("idle-send"),
            None,
            None,
            None,
        ];
        for (index, expected) in expected.into_iter().enumerate() {
            let entry = &after["messages"][index];
            assert_eq!(entry["ordinal"], json!(index + 1), "{name}");
            assert_eq!(
                entry.get("send_id").and_then(Value::as_str),
                expected,
                "{name}"
            );
            assert!(before["messages"][index].get("send_id").is_none(), "{name}");
        }
        // Sender and run identity alone cannot identify an unkeyed direct send.
        assert_eq!(after["messages"][13]["sender"], "sample-sender");
        assert_eq!(after["messages"][13]["run"]["run_id"], "unkeyed-direct-run");
        assert!(after["messages"][13].get("send_id").is_none());
    }
}

#[tokio::test]
async fn broca_send_ids_all_read_and_history_decoders() {
    let root = Path::new("/work/repo");
    let scope = subc_client_rs::ScopeSelector::new(
        subc_protocol::Principal::Reserved {
            module_id: CORE_MODULE_ID.into(),
        },
        "send-ids",
        Some(1),
    );
    for name in send_ids::READS {
        let mut decoded = Vec::new();
        let mut transcripts = Vec::new();
        for version in ["before", "after"] {
            let raw = send_ids::body(version, name);
            let method = if name.contains("history") {
                "session.history"
            } else {
                OP_SESSION_READ
            };
            let parsed: Value = parse_envelope(method, &send_ids::reply(version, name)).unwrap();
            assert_eq!(parsed, raw);
            let envelope: LlmRunnerReadEnvelope = serde_json::from_value(parsed.clone()).unwrap();
            let typed: cortexkit_role_llm_runner::read::ReadPage =
                serde_json::from_value(parsed.clone()).unwrap();
            let core = send_ids_consumer(version, name);
            let page = contract_read_reply(parsed.clone()).unwrap();
            for other in [
                read_envelope_to_page(envelope),
                read_page_from_wire_value(parsed.clone()).unwrap(),
                core.read_page(root, "sample", None, 100).await.unwrap(),
                core.read_page(root, "sample", Some(0), 100).await.unwrap(),
                core.read_page_in(root, "sample", None, 100, Some(&scope))
                    .await
                    .unwrap(),
                core.observed_page(root, "sample", None, 100).await.unwrap(),
            ] {
                assert_eq!(page, other, "{version}/{name}");
            }
            let contract = contract_read_page(typed);
            assert_eq!(contract.messages.len(), 15);
            assert_eq!(
                contract
                    .messages
                    .iter()
                    .map(|m| (&m.mid, &m.role, &m.parts))
                    .collect::<Vec<_>>(),
                page.messages
                    .iter()
                    .map(|m| (&m.mid, &m.role, &m.parts))
                    .collect::<Vec<_>>()
            );
            let snapshot = read_snapshot_from_wire_value(parsed).unwrap();
            for other in [
                core.read_snapshot(root, "sample").await.unwrap(),
                core.read_snapshot_in(root, "sample", Some(&scope))
                    .await
                    .unwrap(),
            ] {
                assert_eq!(snapshot, other, "{version}/{name}");
            }
            assert_eq!(snapshot.messages, core.read(root, "sample").await.unwrap());
            assert_eq!(snapshot.messages.len(), 15);
            assert_eq!(
                page.messages.iter().map(|m| m.ordinal).collect::<Vec<_>>(),
                (1..=15).collect::<Vec<_>>()
            );
            assert_eq!(
                page.messages[13].parts,
                vec![LlmRunnerReadPagePart::Canonical(CanonicalPart::Text {
                    text: "unkeyed direct module send".into()
                })]
            );
            let serialized = serde_json::to_value(&page).unwrap();
            assert!(serialized["messages"]
                .as_array()
                .unwrap()
                .iter()
                .all(|m| m.get("send_id").is_none()));
            if name.contains("history") {
                let history: Value = core
                    .call_typed(root, "sample", method, json!({"form":"raw"}))
                    .await
                    .unwrap();
                // Generic passthrough retains known ids and leaves unknown ids absent.
                assert_eq!(history, raw);
            }
            let full_messages = page
                .messages
                .iter()
                .map(|message| full_message::message_page(&page.messages, message.ordinal).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(full_messages.len(), 15);
            assert_eq!(
                full_message::broca_message(&core, root, "sample", 14)
                    .await
                    .unwrap(),
                full_messages[13],
            );
            let summary = crate::manager_runtime::runner_transcript_page(page.clone());
            transcripts.push(snapshot.messages);
            decoded.push((
                send_ids::stable_identity(name, serialized),
                send_ids::stable_identity(name, serde_json::to_value(contract).unwrap()),
                send_ids::stable_identity(name, summary),
                full_messages,
            ));
        }
        assert_eq!(decoded[0], decoded[1], "{name}");
        assert_eq!(transcripts[0], transcripts[1], "{name}");
    }
}

#[tokio::test]
async fn broca_send_ids_describe_capability_readers() {
    let before = send_ids::body("before", "role.describe.json");
    let after = send_ids::body("after", "role.describe.json");
    let mut without_added = after.clone();
    without_added["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|v| v != "send_ids");
    assert_eq!(before, without_added);
    assert_eq!(
        after["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|v| *v == "send_ids")
            .count(),
        1
    );
    let mut differences = Vec::new();
    crate::llm_runner_consumer::broca_role_describe_0_3_261::compare_pair(
        &mut differences,
        "send_ids",
        &before,
        &after,
        &["send_ids"],
    );
    assert!(differences.is_empty(), "{differences:#?}");
    for version in ["before", "after"] {
        let core = send_ids_consumer(version, "role.describe.json");
        let describe = core.read_role_description().await.unwrap();
        assert_eq!(describe, send_ids::body(version, "role.describe.json"));
        cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
        core.require_plans_admission().await.unwrap();
        let hooks = core.step_hooks_advertised().await;
        assert!(!hooks.pre_user && !hooks.pre_tool && !hooks.post_tool && !hooks.post_assistant);
    }
}

struct Captured {
    name: &'static str,
    strip_roles: bool,
    paged: bool,
    requested: std::sync::Mutex<Vec<u64>>,
}

impl RawCallTransport for Captured {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        request: Vec<u8>,
        _: CallOptions,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>>
    {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&request).unwrap();
            let method = request["method"].as_str().unwrap();
            if method == "session.open" {
                return Ok(br#"{"result":{"opened":true}}"#.to_vec());
            }
            if self.paged && method == "role.describe" {
                return Ok(crate::test_support::runner::NO_DISPLAY_FACTS_DESCRIBE.to_vec());
            }
            let name = if self.paged {
                assert_eq!(method, OP_SESSION_READ);
                let from = request["params"]["from_ordinal"].as_u64().unwrap();
                self.requested.lock().unwrap().push(from);
                match from {
                    0 | 1 => "read-page-1",
                    2 => "read-page-2",
                    3 => "read-page-3",
                    4 => "read-page-4",
                    _ => panic!("unexpected page: {request}"),
                }
            } else {
                self.name
            };
            if self.strip_roles {
                Ok(serde_json::to_vec(
                    &json!({"result":samples::without_roles(samples::answer(name))}),
                )
                .unwrap())
            } else {
                Ok(samples::bytes(name).to_vec())
            }
        })
    }
}

fn consumer(
    name: &'static str,
    strip_roles: bool,
    paged: bool,
) -> (LlmRunnerConsumer, Arc<Captured>) {
    let transport = Arc::new(Captured {
        name,
        strip_roles,
        paged,
        requested: Default::default(),
    });
    let core = crate::runtime_tests::runner::llm_runner_consumer::consumer_with_raw_call_transport(
        transport.clone(),
    );
    (core, transport)
}

#[tokio::test]
async fn broca_read_role_page_and_snapshot_decoders() {
    let root = Path::new("/work/repo");
    for (name, answer) in samples::reads() {
        let method = if name == "history-raw" {
            "session.history"
        } else {
            OP_SESSION_READ
        };
        let parsed: Value = parse_envelope(method, samples::bytes(name)).unwrap();
        assert_eq!(parsed, answer, "{name}");
        let _: LlmRunnerReadEnvelope = serde_json::from_value(parsed.clone()).unwrap();
        let typed: cortexkit_role_llm_runner::read::ReadPage =
            serde_json::from_value(parsed.clone()).unwrap();
        let legacy = samples::without_roles(parsed.clone());
        assert_eq!(
            contract_read_page(typed),
            contract_read_page(serde_json::from_value(legacy.clone()).unwrap()),
            "{name}"
        );
        let page = contract_read_reply(parsed.clone()).unwrap();
        assert_eq!(page, contract_read_reply(legacy.clone()).unwrap(), "{name}");
        assert_eq!(
            page,
            read_page_from_wire_value(parsed.clone()).unwrap(),
            "{name}"
        );
        let (core, _) = consumer(name, false, false);
        assert_eq!(
            page,
            core.read_page(root, "sample", None, 100).await.unwrap(),
            "{name}"
        );
        assert_eq!(
            page,
            core.read_page_in(root, "sample", None, 100, None)
                .await
                .unwrap(),
            "{name}"
        );
        let snapshot = read_snapshot_from_wire_value(parsed).unwrap();
        assert_eq!(
            snapshot.messages,
            read_snapshot_from_wire_value(legacy).unwrap().messages,
            "{name}"
        );
        assert_eq!(
            snapshot.messages,
            core.read_snapshot(root, "sample").await.unwrap().messages,
            "{name}"
        );
        assert_eq!(
            snapshot,
            core.read_snapshot_in(root, "sample", None).await.unwrap(),
            "{name}"
        );
        for message in &page.messages {
            let expected = match message.ordinal {
                1 => "user",
                2 | 4 => "assistant",
                3 => "tool",
                ordinal => panic!("unexpected ordinal {ordinal}"),
            };
            assert_eq!(message.role, expected, "{name}");
            assert!(!message.parts.is_empty(), "{name}");
        }
    }
}

#[tokio::test]
async fn broca_read_role_full_transcript_and_cursor_identity() {
    let root = Path::new("/work/repo");
    for (name, answer) in samples::reads() {
        let page = read_page_from_wire_value(answer.clone()).unwrap();
        let legacy = read_page_from_wire_value(samples::without_roles(answer.clone())).unwrap();
        assert_eq!(
            page.snapshot_identity(),
            legacy.snapshot_identity(),
            "{name}"
        );
        if let Some(head) = page.head.clone() {
            let cursor = head.into_stream_cursor().unwrap();
            assert_eq!(
                subscribe_params(LlmRunnerSubscribeFrom::After(cursor))["from"],
                answer["head"],
                "{name}"
            );
        }
        if page.next_from_ordinal.is_none() {
            let (core, _) = consumer(name, false, false);
            let (old, _) = consumer(name, true, false);
            assert_eq!(
                core.read(root, "sample").await.unwrap(),
                old.read(root, "sample").await.unwrap(),
                "{name}"
            );
        }
    }
    let (core, transport) = consumer("read-page-1", false, true);
    let messages = core.read(root, "sample").await.unwrap();
    assert_eq!(*transport.requested.lock().unwrap(), [0, 2, 3, 4]);
    let (old, _) = consumer("read-page-1", true, true);
    assert_eq!(messages, old.read(root, "sample").await.unwrap());
    assert_eq!(
        messages
            .iter()
            .map(|message| message.role.as_str())
            .collect::<Vec<_>>(),
        ["user", "assistant", "tool", "assistant"]
    );
    assert_eq!(
        messages[0].parts[0],
        CanonicalPart::Text {
            text: "synthetic role prompt".into()
        }
    );
    assert_eq!(
        messages[3].parts[0],
        CanonicalPart::Text {
            text: "synthetic role answer".into()
        }
    );
}

#[tokio::test]
async fn broca_read_role_full_message_and_app_summary() {
    let root = Path::new("/work/repo");
    for (name, answer) in samples::reads() {
        let page = read_page_from_wire_value(answer.clone()).unwrap();
        let legacy = read_page_from_wire_value(samples::without_roles(answer)).unwrap();
        assert_eq!(
            crate::manager_runtime::runner_transcript_page(page.clone()),
            crate::manager_runtime::runner_transcript_page(legacy.clone()),
            "{name}"
        );
        for message in &page.messages {
            let full = full_message::message_page(&page.messages, message.ordinal).unwrap();
            assert_eq!(
                full,
                full_message::message_page(&legacy.messages, message.ordinal).unwrap(),
                "{name}"
            );
            assert_eq!(full["messages"][0]["role"], message.role, "{name}");
        }
    }
    for name in [
        "read-default",
        "read-head",
        "read-range",
        "read-facts",
        "read-descriptors",
        "history-raw",
    ] {
        let (core, _) = consumer(name, false, false);
        let full = full_message::broca_message(&core, root, "sample", 2)
            .await
            .unwrap();
        assert_eq!(full["messages"][0]["parts"][0]["tool"], "work", "{name}");
        assert_eq!(
            full["messages"][0]["parts"][0]["content"], "worked",
            "{name}"
        );
        assert!(full.get("fullContentUnavailable").is_none(), "{name}");
    }
    let (core, _) = consumer("read-page-2", false, true);
    let full = full_message::broca_message(&core, root, "sample", 2)
        .await
        .unwrap();
    assert_eq!(full["messages"][0]["parts"][0]["content"], "worked");
    assert!(full.get("fullContentUnavailable").is_none());
}

#[tokio::test]
async fn broca_read_role_raw_history_passthrough() {
    let root = Path::new("/work/repo");
    let (core, _) = consumer("history-raw", false, false);
    let history: Value = core
        .call_typed(root, "sample", "session.history", json!({"limit":4}))
        .await
        .unwrap();
    assert_eq!(history, samples::answer("history-raw"));
    assert_eq!(history["messages"][0]["role"], "user");
}

#[test]
fn broca_read_role_stall_watchdog_tool_wait() {
    use crate::worker_liveness::stall_watchdog::in_flight_tool;
    for (name, answer) in samples::reads() {
        let snapshot = read_snapshot_from_wire_value(answer.clone()).unwrap();
        let legacy = read_snapshot_from_wire_value(samples::without_roles(answer)).unwrap();
        assert_eq!(
            in_flight_tool(&snapshot.messages),
            in_flight_tool(&legacy.messages),
            "{name}"
        );
        if name == "read-page-2" {
            assert_eq!(
                in_flight_tool(&snapshot.messages).unwrap().key,
                "role-call",
                "{name}"
            );
        } else {
            assert!(in_flight_tool(&snapshot.messages).is_none(), "{name}");
        }
        if snapshot.messages.len() == 4 {
            assert_eq!(
                in_flight_tool(&snapshot.messages[..2]).unwrap().key,
                "role-call",
                "{name}"
            );
            assert!(in_flight_tool(&snapshot.messages[..3]).is_none(), "{name}");
        }
    }
}

#[test]
fn broca_read_role_transcript_projection_preserves_serialized_bytes() {
    for (name, answer) in samples::reads() {
        let page = read_page_from_wire_value(answer.clone()).unwrap();
        let legacy = read_page_from_wire_value(samples::without_roles(answer)).unwrap();
        let summary = crate::manager_runtime::runner_transcript_page(page);
        let old_summary = crate::manager_runtime::runner_transcript_page(legacy);
        assert_eq!(
            serde_json::to_vec(&summary).unwrap(),
            serde_json::to_vec(&old_summary).unwrap(),
            "{name}"
        );
    }
}

#[tokio::test]
async fn broca_read_role_display_history_and_diagnostics_control() {
    use crate::runner_head::RunnerHeadPort;
    use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};
    struct Port;
    #[async_trait::async_trait]
    impl RunnerHeadPort for Port {
        async fn call(&self, method: &str, _: Value) -> Result<Value, subc_protocol::ErrorBody> {
            let name = match method {
                "session.head" => "head-control",
                "session.history" => "history-display",
                _ => panic!("unexpected diagnostics method: {method}"),
            };
            Ok(cortexkit_role_llm_runner::wire::read_reply(samples::bytes(name)).unwrap())
        }
    }
    let history = samples::answer("history-display");
    let display: cortexkit_role_llm_runner::display::DisplayPage =
        serde_json::from_value(history.clone()).unwrap();
    assert_eq!(
        display
            .messages
            .iter()
            .map(|message| message.row.role.as_str())
            .collect::<Vec<_>>(),
        ["user", "assistant", "tool", "assistant"]
    );
    let port = Port;
    let source = RunnerSource {
        session_id: "sample".into(),
        source_key: "runner:sample".into(),
        port: &port,
        max_bytes: 64 * 1024,
    };
    let initial = source.scan(Value::Null, 4).await.unwrap();
    assert!(initial.rows.is_empty());
    assert_eq!(
        initial.cursor,
        json!({"next_ordinal":5,"history_version":history["history_version"],"incarnation":history["incarnation"]})
    );
    let scan = source.scan(json!({"next_ordinal":0}), 4).await.unwrap();
    assert!(!scan.reset);
    assert_eq!(scan.cursor["next_ordinal"], 5);
    assert_eq!(scan.rows.len(), 1);
    assert_eq!(scan.rows[0].id, "m2:0");
    assert_eq!(scan.rows[0].tool, "work");
    assert_eq!(scan.rows[0].text, "worked");
}

#[tokio::test]
async fn broca_read_role_head_result_and_subscribe_controls() {
    let root = Path::new("/work/repo");
    let (core, _) = consumer("head-control", false, false);
    let head = core.session_head(root, "sample").await.unwrap();
    assert_eq!(head, samples::answer("head-control"));
    assert_eq!(head["last_ordinal"], 4);
    crate::entorhinal_sessions::broca_head_finished(&head).unwrap();
    let cursor: LlmRunnerReadHead = serde_json::from_value(head["head"].clone()).unwrap();
    assert_eq!(
        subscribe_params(LlmRunnerSubscribeFrom::After(
            cursor.into_stream_cursor().unwrap()
        ))["from"],
        head["head"]
    );
    let (core, _) = consumer("run-result-control", false, false);
    let result = core.run_result(root, "sample", "sample-run").await.unwrap();
    assert_eq!(result.state, LlmRunnerLineageRunState::Completed);
    assert_eq!(result.final_message.unwrap().text, "synthetic role answer");
    let mut frames = 0;
    let mut outcomes = 0;
    let mut results = 0;
    for (name, bytes) in samples::CAPTURES
        .iter()
        .filter(|(name, _)| name.starts_with("subscribe-control-"))
    {
        let raw: Value = serde_json::from_slice(bytes).unwrap();
        let event = parse_subscription_event("sample", bytes, false).unwrap();
        if let Some(cursor) = event.cursor {
            assert_eq!(
                cursor.wal_seq,
                raw["cursor"]["wal_seq"].as_u64().unwrap(),
                "{name}"
            );
            assert_eq!(
                cursor.digest.as_deref(),
                raw["cursor"]["digest"].as_str(),
                "{name}"
            );
        }
        outcomes += usize::from(event.run_outcome.is_some());
        results += usize::from(event.tool_result_id.is_some());
        frames += 1;
    }
    assert_eq!(frames, 16);
    assert_eq!(outcomes, 1);
    assert_eq!(results, 1);
}

#[test]
fn template_datetime_session_read_preserves_notice() {
    let sample: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/template-datetime-v1/session-read-opencode2.json"
    ))
    .unwrap();
    let page = contract_read_reply(sample.clone()).unwrap();
    assert_eq!(page.messages.len(), 1);
    assert_eq!(page.messages[0].role, "user");
    assert!(page.messages[0].notice);
    let transcript = crate::manager_runtime::runner_transcript_page(page.clone());
    let full = full_message::message_page(&page.messages, page.messages[0].ordinal).unwrap();
    assert_eq!(full["messages"][0]["notice"], true);
    assert_eq!(transcript["messages"][0]["notice"], true);
    let mut unmarked = page.clone();
    unmarked.messages[0].notice = false;
    let full =
        full_message::message_page(&unmarked.messages, unmarked.messages[0].ordinal).unwrap();
    assert!(full["messages"][0].get("notice").is_none());
    assert!(
        crate::manager_runtime::runner_transcript_page(unmarked)["messages"][0]
            .get("notice")
            .is_none()
    );
    let snapshot = read_snapshot_from_wire_value(sample).unwrap();
    assert_eq!(snapshot.messages.len(), 1);
    assert_eq!(snapshot.messages[0].role, "user");
    assert!(snapshot.messages[0].notice);
}

#[test]
#[ignore = "worker placement on Agent Runner needs a verified serializer profile for native OpenCode 2 rows"]
fn template_datetime_native_opencode2_text_projection() {
    let sample: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/template-datetime-v1/session-read-opencode2.json"
    ))
    .unwrap();
    let page = contract_read_reply(sample.clone()).unwrap();
    assert_eq!(
        page.messages[0].parts,
        vec![LlmRunnerReadPagePart::Canonical(CanonicalPart::Text {
            text: "Now: Wed 18 Nov 22:52Z".into(),
        })]
    );
    let snapshot = read_snapshot_from_wire_value(sample).unwrap();
    assert_eq!(
        snapshot.messages[0].parts,
        vec![CanonicalPart::Text {
            text: "Now: Wed 18 Nov 22:52Z".into()
        }]
    );
}

use crate::test_support::runner::send_ids_consumer;
