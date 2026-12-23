use super::{
    contract_read_reply, first_skipped_display_event, mode3_capability_advertised, parse_envelope,
    parse_subscription_event, read_snapshot_from_page, LlmRunnerDisplayEvent, RawCallTransport,
};
use crate::entorhinal_sessions::{broca_head_finished, session_released, BrocaSessionEndState};
use crate::runner_head::RunnerHeadPort;
use crate::tool_result_diagnostics::{RunnerSource, ToolResultSource};
use cortexkit_role_llm_runner::{
    capabilities::REPLY_METHOD,
    describe::{check_describe, RoleDescribe},
    display::DisplayPage,
    live::LiveEvent,
    plan_view::PlanView,
    read::{HeadMeta, ReadPage},
    reply_method::ReplyMethod::{Say, Text},
    subscribe::SubscribeEvent,
};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use std::{future::Future, path::Path, pin::Pin, sync::Arc};
use subc_client_rs::{CallError, CallOptions};
use subc_protocol::{BindIdentity, RouteTarget};

const ROOT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/broca-reader-checks/reply-method-v1"
);

fn capture(name: &str) -> Vec<u8> {
    std::fs::read(Path::new(ROOT).join(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

fn reply<T: DeserializeOwned>(method: &str, name: &str) -> T {
    parse_envelope(method, &capture(name)).unwrap_or_else(|error| panic!("{name}: {error}"))
}

struct ReplayPort {
    method: &'static str,
    name: &'static str,
}

impl RawCallTransport for ReplayPort {
    fn call<'a>(
        &'a self,
        _: RouteTarget,
        _: BindIdentity,
        body: Vec<u8>,
        _: CallOptions,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, CallError>> + Send + 'a>> {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            if request["method"] == "role.describe" {
                return Ok(capture("role.describe.reply.json"));
            }
            assert_eq!(request["method"], self.method);
            assert!(request["params"].get("include_reply_method").is_none());
            Ok(capture(self.name))
        })
    }
}

#[test]
fn pinned_capture_checksums() {
    use sha2::{Digest, Sha256};
    use std::collections::BTreeSet;

    let mut files: BTreeSet<_> = std::fs::read_dir(ROOT)
        .unwrap()
        .map(|file| file.unwrap().file_name().into_string().unwrap())
        .collect();
    assert!(files.remove("SHA256SUMS"));
    assert_eq!(files.len(), 11);
    let manifest = capture("SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(&manifest)),
        "ff198bb16445cbe7fd01782b332daed4aa7453a2554ae8aea7d3ccd2600b97d0"
    );
    for line in std::str::from_utf8(&manifest).unwrap().lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert!(files.remove(name), "unexpected manifest entry: {name}");
        assert_eq!(
            format!("{:x}", Sha256::digest(capture(name))),
            digest,
            "{name}"
        );
    }
    assert!(files.is_empty(), "unlisted files: {files:?}");
}

#[test]
fn describe_advertises_reply_method() {
    let name = "role.describe.reply.json";
    let raw: Value = reply("role.describe", name);
    let typed: RoleDescribe = reply("role.describe", name);
    let checked = check_describe(&raw).unwrap();
    assert!(typed.declares(REPLY_METHOD));
    assert!(checked.declares(REPLY_METHOD));
    assert!(crate::runner_head::declares_group(&raw, REPLY_METHOD));
    assert!(mode3_capability_advertised(&raw, REPLY_METHOD));
}

#[tokio::test]
async fn heads_keep_the_run_stamp_without_changing_lifecycle() {
    for (name, method, state, ordinal, wal_seq) in [
        ("session.head.say.reply.json", Some(Say), "active", 3, 14),
        ("session.head.text.reply.json", Some(Text), "active", 4, 22),
        ("session.head.cleared.reply.json", None, "completed", 7, 41),
    ] {
        let raw: Value = reply("session.head", name);
        let typed: HeadMeta = reply("session.head", name);
        let consumer =
            crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(ReplayPort {
                method: "session.head",
                name,
            }));
        let received = consumer
            .session_head(Path::new("/synthetic"), "reply-method")
            .await
            .unwrap();
        assert_eq!(received, raw, "{name}");
        assert_eq!(typed.last_run_reply_method, method, "{name}");
        assert_eq!(
            raw.get("last_run_reply_method").is_some(),
            method.is_some(),
            "{name}"
        );
        assert_eq!(raw["last_run_state"]["state"], state, "{name}");
        assert_eq!(typed.last_ordinal, Some(ordinal), "{name}");
        assert_eq!(raw["head"]["wal_seq"], wal_seq, "{name}");
        if state == "active" {
            assert_eq!(
                broca_head_finished(&raw).unwrap_err().code,
                "session_not_finished",
                "{name}"
            );
        } else {
            assert!(
                matches!(
                    broca_head_finished(&raw).unwrap(),
                    BrocaSessionEndState::Finished
                ),
                "{name}"
            );
        }
        assert_eq!(session_released(&raw), None, "{name}");
    }
}

#[test]
fn plan_views_distinguish_pending_from_applied_method() {
    for (name, method, generation, pending, system) in [
        (
            "session.plan_view.pending.reply.json",
            Say,
            0,
            Some(1),
            "Use the message tool.",
        ),
        (
            "session.plan_view.applied.reply.json",
            Text,
            1,
            None,
            "Answer in plain text.",
        ),
    ] {
        let raw: Value = reply("session.plan_view", name);
        let view: PlanView = reply("session.plan_view", name);
        assert_eq!(view.reply_method, Some(method), "{name}");
        assert_eq!(view.generation, generation, "{name}");
        assert_eq!(
            view.pending.map(|change| change.generation),
            pending,
            "{name}"
        );
        assert!(raw["pending"].get("reply_method").is_none(), "{name}");
        assert_eq!(raw["system"]["text"], system, "{name}");
        assert_eq!(view.turn_end_word, None, "{name}");
    }
}

const ASSISTANTS: [(&str, u64, &str); 3] = [
    (
        "g7aa3f6656575ab72.8",
        3,
        "Notes under the message-tool plan.",
    ),
    (
        "g7aa3f6656575ab72.21",
        5,
        "Plain-text answer under the second plan.",
    ),
    ("g7aa3f6656575ab72.35", 7, "Answer with an unknown method."),
];

struct HistoryPort(Value);

#[async_trait::async_trait]
impl RunnerHeadPort for HistoryPort {
    async fn call(&self, method: &str, params: Value) -> Result<Value, subc_protocol::ErrorBody> {
        assert_eq!(method, "session.history");
        assert_eq!(params["form"], "display");
        assert_eq!(params["from_ordinal"], 1);
        Ok(self.0.clone())
    }
}

#[tokio::test]
async fn history_preserves_row_stamps_and_diagnostics_read_the_tool_results() {
    let name = "session.history.display.reply.json";
    let raw: Value = reply("session.history", name);
    let page: DisplayPage = reply("session.history", name);
    let stamps: Vec<_> = page
        .messages
        .iter()
        .filter_map(|entry| {
            entry
                .row
                .reply_method
                .map(|method| (entry.mid.as_str(), entry.ordinal, method))
        })
        .collect();
    assert_eq!(
        stamps,
        [(ASSISTANTS[0].0, 3, Say), (ASSISTANTS[1].0, 5, Text)]
    );
    assert_eq!(page.messages.len(), 7);
    for (mid, ordinal, text) in ASSISTANTS {
        let entry = &raw["messages"][(ordinal - 1) as usize];
        assert_eq!(entry["mid"], mid);
        assert_eq!(entry["row"]["text"], text);
    }

    let mut unstamped = raw.clone();
    for entry in unstamped["messages"].as_array_mut().unwrap() {
        entry["row"].as_object_mut().unwrap().remove("reply_method");
    }
    let mut scans = Vec::new();
    for page in [raw, unstamped] {
        let port = HistoryPort(page);
        let source = RunnerSource {
            session_id: "broca-reply-method".into(),
            source_key: "runner:broca-reply-method".into(),
            port: &port,
            max_bytes: 64 * 1024,
        };
        let scan = source.scan(json!({"next_ordinal": 1}), 8).await.unwrap();
        assert_eq!(scan.cursor["next_ordinal"], 8);
        assert!(!scan.reset);
        scans.push(scan);
    }
    let results = |scan: &crate::tool_result_diagnostics::Scan| {
        scan.rows
            .iter()
            .map(|row| (row.id.clone(), row.tool.clone(), row.text.clone()))
            .collect::<Vec<_>>()
    };
    let expected = ["g7aa3f6656575ab72.13:0", "g7aa3f6656575ab72.27:0"]
        .map(|id| (id.to_owned(), "work".to_owned(), "worked".to_owned()));
    assert_eq!(results(&scans[0]), expected);
    assert_eq!(results(&scans[1]), expected);
    assert_eq!(scans[0].cursor, scans[1].cursor);
}

#[tokio::test]
async fn canonical_reads_match_with_and_without_opt_in_stamps() {
    let plain = "session.read.plain.reply.json";
    let opted_in = "session.read.opt-in.reply.json";
    let [plain_page, opted_in_page] = [plain, opted_in].map(|name| {
        let typed: ReadPage = reply("session.read", name);
        let stamps: Vec<_> = typed
            .messages
            .iter()
            .filter_map(|entry| {
                entry
                    .reply_method
                    .map(|method| (entry.mid.as_str(), entry.ordinal, method))
            })
            .collect();
        if name == plain {
            assert!(stamps.is_empty());
        } else {
            assert_eq!(
                stamps,
                [(ASSISTANTS[0].0, 3, Say), (ASSISTANTS[1].0, 5, Text)]
            );
        }
        let page = contract_read_reply(reply("session.read", name)).unwrap();
        assert_eq!(page.messages.len(), 7);
        assert_eq!(page.messages.len(), typed.messages.len());
        for (row, entry) in page.messages.iter().zip(&typed.messages) {
            assert_eq!(row.mid.as_deref(), Some(entry.mid.as_str()), "{name}");
            assert_eq!(row.ordinal, entry.ordinal, "{name}");
        }
        page
    });
    assert_eq!(plain_page, opted_in_page);
    for (name, expected) in [(plain, plain_page), (opted_in, opted_in_page.clone())] {
        let consumer =
            crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(ReplayPort {
                method: "session.read",
                name,
            }));
        let page = consumer
            .read_page(Path::new("/synthetic"), "reply-method", None, 100)
            .await
            .unwrap();
        assert_eq!(page, expected, "{name}");
        let transcript = super::service_items::runner_transcript_page(page.clone());
        assert_eq!(
            transcript["messages"].as_array().unwrap().len(),
            7,
            "{name}"
        );
        for (_, ordinal, text) in ASSISTANTS {
            let full = super::full_message::message_page(&page.messages, ordinal).unwrap();
            let message = &full["messages"][0];
            assert_eq!(message["parts"][0]["text"], text, "{name}");
            assert!(message.get("reply_method").is_none(), "{name}");
            assert!(full.get("fullContentUnavailable").is_none(), "{name}");
        }
    }
    let snapshot = read_snapshot_from_page(opted_in_page);
    let prose: Vec<_> = snapshot
        .messages
        .iter()
        .filter(|row| row.role.as_str() == "assistant")
        .flat_map(|row| {
            row.parts.iter().filter_map(|part| match part {
                super::CanonicalPart::Text { text } => Some(text.as_str()),
                _ => None,
            })
        })
        .collect();
    assert_eq!(prose, ASSISTANTS.map(|(_, _, text)| text));

    let mut raw: Value = reply("session.read", opted_in);
    for entry in raw["messages"].as_array_mut().unwrap() {
        entry.as_object_mut().unwrap().remove("reply_method");
    }
    assert_eq!(raw, reply::<Value>("session.read", plain));
}

#[test]
fn live_replay_keeps_changes_ordered_without_a_worker_display_warning() {
    const SESSION: &str = "broca-captured-reply-method";
    let frames = String::from_utf8(capture("session.subscribe.live.frames.jsonl")).unwrap();
    let mut method = None;
    let mut starts = Vec::new();
    let mut changes = Vec::new();
    let mut assistant_starts = Vec::new();
    let mut deltas = Vec::new();
    let mut results = Vec::new();
    let mut ends = Vec::new();
    let mut resets = Vec::new();
    for (line, frame) in frames.lines().enumerate() {
        let seq = line as u64 + 2;
        let wire: SubscribeEvent = serde_json::from_str(frame).unwrap();
        assert_eq!(wire.body["seq"], seq);
        let mut worker = parse_subscription_event(SESSION, frame.as_bytes(), false).unwrap();
        if wire.kind == "control" {
            let cursor = worker.cursor.as_ref().unwrap();
            let wire_cursor = wire.cursor.as_ref().unwrap();
            assert_eq!(wire_cursor["wal_seq"], cursor.wal_seq, "#{seq}");
            assert_eq!(wire_cursor["sub_index"], cursor.sub_index, "#{seq}");
        }
        if let Some(id) = worker.tool_result_id.as_deref() {
            results.push((seq, id.to_owned()));
        }
        let Some(raw) = wire.body.get("event") else {
            continue;
        };
        match LiveEvent::decode_strict(raw).unwrap_or_else(|error| panic!("#{seq}: {error:?}")) {
            LiveEvent::RunStarted(started) => {
                assert!(worker.run_start);
                assert_eq!(worker.run_started.as_ref(), Some(&started));
                method = started.reply_method;
                starts.push((seq, method));
                let mut unstamped: Value = serde_json::from_str(frame).unwrap();
                unstamped["event"]
                    .as_object_mut()
                    .unwrap()
                    .remove("reply_method");
                worker.run_started.as_mut().unwrap().reply_method = None;
                assert_eq!(
                    worker,
                    parse_subscription_event(
                        SESSION,
                        &serde_json::to_vec(&unstamped).unwrap(),
                        false
                    )
                    .unwrap()
                );
            }
            LiveEvent::ReplyMethodChanged(change) => {
                assert_eq!(
                    raw["reply_method"],
                    serde_json::to_value(change.reply_method).unwrap()
                );
                assert!(
                    raw.get("reply_method").is_some(),
                    "#{seq}: clear must be explicit"
                );
                method = change.reply_method;
                changes.push((seq, method));
                assert!(worker.display.is_none());
                let mut cursor_only: Value = serde_json::from_str(frame).unwrap();
                cursor_only.as_object_mut().unwrap().remove("event");
                assert_eq!(
                    worker,
                    parse_subscription_event(
                        SESSION,
                        &serde_json::to_vec(&cursor_only).unwrap(),
                        false
                    )
                    .unwrap()
                );
            }
            LiveEvent::MessageStarted(started) if worker.step_started => {
                assistant_starts.push((seq, started.mid, method));
            }
            LiveEvent::TextDelta(delta) => {
                let Some(LlmRunnerDisplayEvent::Delta {
                    message_id,
                    delta_text,
                    ..
                }) = &worker.display
                else {
                    panic!("#{seq}: worker lost text delta");
                };
                assert_eq!(Some(message_id.as_str()), delta.mid.as_deref());
                assert_eq!(delta_text, &delta.delta);
                deltas.push((seq, message_id.clone(), delta_text.clone()));
            }
            LiveEvent::DisplayReset => {
                assert_eq!(worker.display, Some(LlmRunnerDisplayEvent::Reset));
                resets.push(seq);
            }
            LiveEvent::RunFinished(finished) => {
                assert!(worker.run_outcome.is_some());
                assert_eq!(worker.run_id.as_deref(), Some(finished.run_id.as_str()));
                assert!(worker.display_flush);
                ends.push(seq);
            }
            _ => {}
        }
    }
    assert_eq!(starts, [(2, Some(Say))]);
    assert_eq!(changes, [(16, Some(Text)), (27, None)]);
    assert_eq!(
        assistant_starts,
        [
            (8, ASSISTANTS[0].0.to_owned(), Some(Say)),
            (17, ASSISTANTS[1].0.to_owned(), Some(Text)),
            (28, ASSISTANTS[2].0.to_owned(), None),
        ]
    );
    assert_eq!(
        deltas,
        [
            (18, ASSISTANTS[1].0.to_owned(), ASSISTANTS[1].2.to_owned()),
            (29, ASSISTANTS[2].0.to_owned(), ASSISTANTS[2].2.to_owned()),
        ]
    );
    assert_eq!(
        results,
        [
            (14, "reply-tool-1".to_owned()),
            (25, "reply-tool-2".to_owned())
        ]
    );
    assert_eq!(resets, [7]);
    assert_eq!(ends, [32]);
    // A warning would have registered this session and event in the deduplicator.
    assert!(first_skipped_display_event(SESSION, "reply_method_changed"));
}
