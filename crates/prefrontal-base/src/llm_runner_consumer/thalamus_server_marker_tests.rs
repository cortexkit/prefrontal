use super::{
    full_message, parse_envelope, parse_subscription_event, service_items,
    steer_delivered_in_transcript, CanonicalPart, LlmRunnerReadPagePart, PendingSteer,
};
use crate::runner_head::RunnerHeadPort;
use crate::task_lifecycle::work_delivery_items::build_completion_result_text;
use crate::test_support::runner::transcript_claim_consumer_for_test;
use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};
use cortexkit_role_llm_runner::{display::DisplayPage, read::ReadPage, subscribe::SubscribeEvent};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use std::{path::Path, sync::Arc};

const ROOT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/thalamus-reader-checks/server-marker-display-v1"
);
const HOSTS: [&str; 2] = ["opencode-v2", "pi"];

fn capture(name: &str) -> Value {
    let bytes =
        std::fs::read(Path::new(ROOT).join(name)).unwrap_or_else(|error| panic!("{name}: {error}"));
    serde_json::from_slice(&bytes).unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn reply<T: DeserializeOwned>(method: &str, name: &str, answer: &Value) -> T {
    parse_envelope(
        method,
        &serde_json::to_vec(&json!({"result": answer})).unwrap(),
    )
    .unwrap_or_else(|error| panic!("{name}: {error}"))
}

#[test]
fn pinned_capture_checksums() {
    use sha2::{Digest, Sha256};

    let root = Path::new(ROOT);
    let manifest = std::fs::read(root.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "80f39f15d9870add617e9cd9c27b24f2957831affc2470aaca5d42f19bd170ee"
    );
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(root.join(name)).unwrap())
            ),
            digest,
            "{name}"
        );
    }
}

#[tokio::test]
async fn native_read_entries_deliver_plain_text_to_worker_completion() {
    let root = Path::new("/synthetic");
    for host in HOSTS {
        let name = format!("{host}-read.json");
        let entry = capture(&name);
        let ordinal = entry["ordinal"].as_u64().unwrap();
        let body = json!({"messages":[entry], "incarnation":"server-marker", "history_version":0});

        let typed: ReadPage = reply("session.read", &name, &body);
        assert_eq!(typed.messages.len(), 1, "{name}");
        let row = &typed.messages[0];
        assert_eq!(row.message, entry["message"], "{name}: native parts");
        row.check_host_parts("assistant", &["0", "1", "2", "3"])
            .unwrap_or_else(|error| panic!("{name}: {error:?}"));
        row.check_model_fallback("assistant")
            .unwrap_or_else(|error| panic!("{name}: {error:?}"));
        let encoded = serde_json::to_value(row).unwrap();
        for field in ["host_parts", "model_fallback"] {
            assert_eq!(encoded[field], entry[field], "{name}: {field}");
        }

        let plain = without_read_marker(host, &body);
        let runner = transcript_claim_consumer_for_test(Arc::new(move |_| body.clone()));
        let snapshot = runner.read_snapshot(root, "sample").await.unwrap();
        let complete = runner.read(root, "sample").await.unwrap();
        assert_eq!(snapshot.messages, complete, "{name}");
        assert_eq!(
            build_completion_result_text(&complete, 0).as_deref(),
            Some("Synthetic reply."),
            "{name}: worker completion"
        );
        assert_eq!(complete.len(), 1, "{name}: canonical rows");
        let answer = CanonicalPart::Text {
            text: "Synthetic reply.".into(),
        };
        assert_eq!(complete[0].parts, vec![answer.clone()], "{name}");
        assert_eq!(
            service_items::latest_assistant_text(&complete).as_deref(),
            Some("Synthetic reply."),
            "{name}"
        );

        let page = runner
            .read_page(root, "sample", None, 10)
            .await
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(page.messages.len(), 1, "{name}");
        assert_eq!(page.messages[0].ordinal, ordinal, "{name}");
        assert_eq!(page.messages[0].role, "assistant", "{name}");
        assert_eq!(page, super::contract_read_reply(plain).unwrap(), "{name}");
        assert_eq!(page.messages[0].parts, vec![answer.into()], "{name}");

        let transcript = service_items::runner_transcript_page(page.clone());
        let text_parts = json!([{"type":"text", "text":"Synthetic reply."}]);
        assert_eq!(
            transcript["messages"][0]["text"], "Synthetic reply.",
            "{name}"
        );
        assert_eq!(transcript["messages"][0]["parts"], text_parts, "{name}");
        let full = full_message::message_page(&page.messages, ordinal).unwrap();
        assert_eq!(full["messages"][0]["parts"], text_parts, "{name}");

        let pending = PendingSteer {
            request: json!({"prompt":"Synthetic reply."}),
            ..Default::default()
        };
        assert!(
            !steer_delivered_in_transcript(&pending, Some(0), &page).unwrap(),
            "{name}: assistant parts are not evidence of steer delivery"
        );
    }
}

#[test]
fn native_text_uses_the_stored_part_key_after_ignored_reasoning() {
    for host in HOSTS {
        let mut entry = capture(&format!("{host}-read.json"));
        // Attribute the sample's text slot, not the reasoning slots before it.
        entry["part_keys"] = json!(["boundary", "thinking", "reminder", "usage"]);
        entry["host_parts"] = json!([{"part": "reminder"}]);
        let page = super::contract_read_reply(json!({
            "messages": [entry], "incarnation": "server-marker", "history_version": 0
        }))
        .unwrap();
        assert_eq!(
            page.messages[0].parts,
            vec![LlmRunnerReadPagePart::Host {
                kind: "text".into(),
                text: "Synthetic reply.".into(),
                host_code: None,
            }],
            "{host}"
        );
        let snapshot = super::read_snapshot_from_page(page);
        assert!(snapshot.messages[0].parts.is_empty(), "{host}");
        assert_eq!(
            build_completion_result_text(&snapshot.messages, 0),
            None,
            "{host}"
        );
    }
}

fn without_read_marker(host: &str, body: &Value) -> Value {
    let mut plain = body.clone();
    let row = plain["messages"][0].as_object_mut().unwrap();
    row.remove("host_parts");
    row.remove("model_fallback");
    let (content, signature) = if host == "pi" {
        (
            &mut row.get_mut("message").unwrap()["message"]["content"],
            "thinkingSignature",
        )
    } else {
        (&mut row.get_mut("message").unwrap()["content"], "native")
    };
    for index in [0, 3] {
        content[index].as_object_mut().unwrap().remove(signature);
    }
    plain
}

struct HistoryPort(Value);

#[async_trait::async_trait]
impl RunnerHeadPort for HistoryPort {
    async fn call(&self, method: &str, params: Value) -> Result<Value, subc_protocol::ErrorBody> {
        assert_eq!(method, "session.history");
        assert_eq!(params["form"], "display");
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn history_preserves_each_part_and_diagnostics_ignore_prose() {
    for (host, requested, answered) in [
        (
            "opencode-v2",
            "anthropic/claude-fable-5-2",
            "anthropic/claude-opus-4-8",
        ),
        ("pi", "claude-fable-5-2", "claude-opus-4-8"),
    ] {
        let name = format!("{host}-display.json");
        let row = capture(&name);
        let read = capture(&format!("{host}-read.json"));
        let ordinal = read["ordinal"].as_u64().unwrap();
        let body = json!({
            "messages":[{
                "ordinal":ordinal, "mid":read["mid"], "written_at":read["written_at"], "row":row
            }],
            "incarnation":"server-marker", "history_version":0
        });
        let raw: Value = reply("session.history", &name, &body);
        assert_eq!(raw, body, "{name}: raw relay");
        let page: DisplayPage = reply("session.history", &name, &body);
        assert_eq!(page.messages.len(), 1, "{name}");
        let decoded = serde_json::to_value(&page.messages[0].row).unwrap();
        assert_eq!(decoded["parts"], row["parts"], "{name}: typed parts");
        assert_eq!(decoded["text"], "Synthetic reply.", "{name}");
        assert_eq!(
            decoded["model_fallback"],
            json!({"requested":requested, "answered":answered}),
            "{name}: model attribution has no actor or cause"
        );
        assert_eq!(decoded["model_fallback"], read["model_fallback"], "{name}");
        let marked: Vec<_> = decoded["parts"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|part| part["host"] == true)
            .map(|part| json!({"part":part["part"], "host_code":part["host_code"]}))
            .collect();
        assert_eq!(json!(marked), read["host_parts"], "{name}: matching keys");

        let port = HistoryPort(raw);
        let source = RunnerSource {
            session_id: "sample".into(),
            source_key: "runner:sample".into(),
            port: &port,
            max_bytes: 64 * 1024,
        };
        let scan = source
            .scan(json!({"next_ordinal":ordinal}), 8)
            .await
            .unwrap();
        assert!(scan.rows.is_empty(), "{name}: prose is not a tool result");
        assert_eq!(scan.cursor["next_ordinal"], ordinal + 1, "{name}");
    }
}

#[test]
fn live_display_reader_skips_rows_with_or_without_markers() {
    for host in HOSTS {
        let name = format!("{host}-display.json");
        let row = capture(&name);
        let mut plain = row.clone();
        plain.as_object_mut().unwrap().remove("model_fallback");
        for part in plain["parts"].as_array_mut().unwrap() {
            let fields = part.as_object_mut().unwrap();
            fields.remove("host");
            fields.remove("host_code");
        }
        // The bundle has history rows, not captured stream events. Wrapping a
        // row checks the live boundary without claiming that the runner emits it.
        for member in ["unit", "event"] {
            let decode = |row: &Value| {
                let mut frame = json!({"kind":"display"});
                frame[member] = row.clone();
                let typed: SubscribeEvent = serde_json::from_value(frame.clone()).unwrap();
                assert_eq!(serde_json::to_value(typed).unwrap(), frame, "{name}");
                parse_subscription_event(host, &serde_json::to_vec(&frame).unwrap(), false)
                    .unwrap_or_else(|error| panic!("{name} in {member}: {error}"))
            };
            let marked = decode(&row);
            assert_eq!(marked, decode(&plain), "{name} in {member}");
            assert!(marked.display.is_none(), "{name} in {member}");
            assert!(marked.events.is_empty(), "{name} in {member}");
        }
    }
}
