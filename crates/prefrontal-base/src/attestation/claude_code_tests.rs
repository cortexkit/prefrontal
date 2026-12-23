use super::*;
use cortexkit_role_llm_runner::{read::ReadPage, wire::read_reply};
use serde_json::json;
use std::sync::Mutex;

const DESCRIBE: &[u8] =
    include_bytes!("../../../../test-vectors/claude-code-attest-v1/role-describe.json");
const TAG_READ: &[u8] =
    include_bytes!("../../../../test-vectors/claude-code-attest-v1/tag-read.json");
const UNKNOWN_TAG: &[u8] =
    include_bytes!("../../../../test-vectors/claude-code-attest-v1/unknown-tag.json");
const MARKS_READ: &[u8] =
    include_bytes!("../../../../test-vectors/claude-code-attest-v1/read-with-marks.json");

// The recording contains replies, not the request key. Use Claude Code's key
// shape to check that core forwards both components and their slash unchanged.
const CALL_KEY: &str = "msg_claude_code_attest/toolu_claude_code_attest";

fn recorded_reply<T: serde::de::DeserializeOwned>(body: &[u8]) -> T {
    // The recorder stores result bodies. Add only the transport envelope,
    // leaving every recorded byte intact for the production wire reader.
    let wire = [b"{\"result\":".as_slice(), body, b"}"].concat();
    read_reply(&wire).unwrap()
}

struct RecordedRunner {
    description: Value,
    plan: Value,
    reply: &'static [u8],
    refused: bool,
    calls: Mutex<Vec<Value>>,
}

impl RecordedRunner {
    fn new(reply: &'static [u8], refused: bool) -> Self {
        Self {
            description: recorded_reply(DESCRIBE),
            plan: json!({"senders":[{"module":prefrontal_core::MODULE_ID, "person":true}]}),
            reply,
            refused,
            calls: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl TagReadPort for RecordedRunner {
    fn description(&self) -> &Value {
        &self.description
    }

    fn plan(&self) -> &Value {
        &self.plan
    }

    async fn read_tag(&self, request: TagReadRequest) -> Result<TagReadReply, ErrorBody> {
        let body =
            crate::message_marks::wire_body("session.read", serde_json::to_value(request).unwrap())
                .unwrap();
        self.calls
            .lock()
            .unwrap()
            .push(serde_json::from_slice(&body).unwrap());
        if self.refused {
            let error: ErrorBody = serde_json::from_slice(self.reply).unwrap();
            return Err(crate::runner_head::call_error(
                "session.read",
                subc_client_rs::CallError::Module(error),
            ));
        }
        // Match the production runner port: decode the wire reply as JSON,
        // then decode the tag answer before attestation validates its row.
        let value: Value = recorded_reply(self.reply);
        Ok(serde_json::from_value(value).unwrap())
    }
}

#[test]
fn claude_code_attest_describe_declares_all_required_groups() {
    let description: Value = recorded_reply(DESCRIBE);
    for group in [
        "tag_read",
        "message_senders",
        "message_marks",
        "client_message_id",
        "read_display_facts",
        "notice_with_speaks_for",
        "notice_keep",
    ] {
        assert!(
            crate::runner_head::declares_group(&description, group),
            "{group}"
        );
    }
    assert!(declares_tag_read(&description));
}

#[tokio::test]
async fn claude_code_attest_tag_read_resolves_recorded_message_and_part() {
    let runner = RecordedRunner::new(TAG_READ, false);
    let reply: TagReadReply = recorded_reply(TAG_READ);
    assert_eq!(
        reply.entry.mid,
        "90648371886a666c037c197a5eba44403f5384e091510d18fd5560f450d9ff74"
    );
    assert_eq!(
        reply.entry.client_message_id.as_deref(),
        Some("person-message-1")
    );
    assert_eq!(reply.part, 0);
    assert!(!reply.host);

    let result = resolve_tag(7, Some(CALL_KEY), Some(&runner)).await;
    assert_eq!(
        *runner.calls.lock().unwrap(),
        [json!({"method":"session.read", "params":{"tag":7, "call_key":CALL_KEY}})]
    );
    assert_eq!(
        result.unwrap(),
        VerifiedWords::UserMessage {
            message_id: "person-message-1".into(),
            part_index: 0,
            text: "[[script:plain]] the person's original words".into(),
        }
    );
}

#[test]
fn claude_code_attest_string_content_has_only_part_zero() {
    let runner = RecordedRunner::new(TAG_READ, false);
    for part in [1, u32::MAX] {
        let mut reply: TagReadReply = recorded_reply(TAG_READ);
        reply.part = part;
        assert_eq!(
            validate_row(reply, &runner.plan, Some(ANTHROPIC_MESSAGES))
                .unwrap_err()
                .code,
            "attest_not_text",
            "part {part}"
        );
    }
}

#[test]
fn claude_code_attest_string_content_keeps_provenance_and_mark_checks() {
    let runner = RecordedRunner::new(TAG_READ, false);
    for (case, expected) in [
        ("host", "attest_host_written"),
        ("sender", "attest_not_person_message"),
        ("role", "attest_not_person_message"),
        ("plan_person", "attest_not_person_message"),
        ("notice", "attest_marked_message"),
        ("speaks_for", "attest_marked_message"),
        ("message_notice", "attest_marked_message"),
        ("message_speaks_for", "attest_marked_message"),
        ("client_message_id", "attest_client_message_id_missing"),
        ("parts_precedence", "attest_not_text"),
    ] {
        let mut reply: TagReadReply = recorded_reply(TAG_READ);
        let mut plan = runner.plan.clone();
        match case {
            "host" => reply.host = true,
            "sender" => reply.entry.sender = None,
            "role" => reply.entry.role = Some("assistant".into()),
            "plan_person" => plan["senders"][0]["person"] = json!(false),
            "notice" => reply.entry.notice = true,
            "speaks_for" => {
                reply.entry.speaks_for = Some(
                    cortexkit_role_llm_runner::message_marks::SpeaksFor::new("agent-a"),
                );
            }
            "message_notice" => reply.entry.message["notice"] = json!(true),
            "message_speaks_for" => {
                reply.entry.message["speaks_for"] = json!({"agent_id":"agent-a"});
            }
            "client_message_id" => reply.entry.client_message_id = None,
            "parts_precedence" => reply.entry.message["parts"] = json!([]),
            _ => unreachable!(),
        }
        assert_eq!(
            validate_row(reply, &plan, Some(ANTHROPIC_MESSAGES))
                .unwrap_err()
                .code,
            expected,
            "{case}"
        );
    }
}

#[tokio::test]
async fn claude_code_attest_unknown_tag_is_the_existing_nonretryable_refusal() {
    let runner = RecordedRunner::new(UNKNOWN_TAG, true);
    let error = resolve_tag(999_999, Some(CALL_KEY), Some(&runner))
        .await
        .unwrap_err();
    assert_eq!(error.code, "attest_unknown_tag");
    assert_eq!(error.message, refusal("attest_unknown_tag").message);
    assert_ne!(error.code, "attest_runner_unavailable");
    assert_eq!(
        *runner.calls.lock().unwrap(),
        [json!({"method":"session.read", "params":{"tag":999_999, "call_key":CALL_KEY}})]
    );
}

#[test]
fn claude_code_attest_marks_read_decodes_the_recorded_notice() {
    let value: Value = recorded_reply(MARKS_READ);
    let page: ReadPage = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(page.messages.len(), 1);
    let entry = &page.messages[0];
    assert_eq!(
        entry.mid,
        "426eebe18e10df3840266c63208552a09c9b7a3846fab10b4fd33ad54c10e3de"
    );
    assert!(entry
        .sender
        .as_deref()
        .is_some_and(prefrontal_core::identity::is_self));
    assert!(entry.notice);
    assert_eq!(entry.speaks_for.as_ref().unwrap().agent_id, "agent-a");
    assert_eq!(value["messages"][0]["speaks_for"]["name"], "Ada");
    assert_eq!(
        entry.message["content"],
        "[[script:attest-call]] a relayed agent notice"
    );
    assert_eq!(
        validate_row(
            TagReadReply::new(entry.clone(), 0),
            &RecordedRunner::new(TAG_READ, false).plan,
            Some(ANTHROPIC_MESSAGES),
        )
        .unwrap_err()
        .code,
        "attest_marked_message"
    );
}

#[test]
fn pi_attachments_recorded_read_pages_attestation() {
    for name in [
        "read.json",
        "read-inline.json",
        "read-descriptors.json",
        "read-blocks.json",
    ] {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/thalamus-pi-attachments-v1")
            .join(name);
        let body: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let page: ReadPage = serde_json::from_value(body.clone()).unwrap();
        assert!(
            serde_json::from_value::<TagReadReply>(body).is_err(),
            "{name}: a page is not a tag reply"
        );
        let entry = page.messages[0].clone();
        let plan = json!({"senders":[{"module":"apps","person":true}]});
        assert_eq!(
            validate_row(TagReadReply::new(entry, 0), &plan, Some(PI))
                .unwrap_err()
                .code,
            "attest_not_person_message",
            "{name}"
        );
    }
}

use crate::test_support::{host_frame_lists, steer_frame_claude_code};

#[test]
fn steer_frame_claude_code_tag_read_refuses_an_explicit_host_part() {
    for sample in steer_frame_claude_code::steer_frames() {
        let reply = serde_json::from_value(json!({
            "entry": sample.entry, "part": 0, "host": true
        }))
        .unwrap();
        let plan = json!({"senders": [{"module": "occipital", "person": true}]});
        assert_eq!(
            validate_row(reply, &plan, Some(ANTHROPIC_MESSAGES))
                .unwrap_err()
                .code,
            "attest_host_written",
            "steer-{}",
            sample.number
        );
    }
}

#[test]
fn steer_frame_claude_code_tag_read_attests_only_person_words_when_framed() {
    // The runner does not assign attestation tags to native system messages.
    // Wrap the captured session.read entry in a synthetic session.tag_read reply.
    for sample in steer_frame_claude_code::steer_frames() {
        let message_id = sample.entry["client_message_id"]
            .as_str()
            .unwrap()
            .to_owned();
        let plan = json!({"senders": [{"module": "occipital", "person": true}]});
        for (entry, text) in [
            (sample.entry.clone(), sample.words.as_str()),
            (
                sample.without_host_frame(),
                sample.entry["message"]["content"].as_str().unwrap(),
            ),
        ] {
            let reply = decode_tag_read(json!({"entry": entry, "part": 0})).unwrap();
            assert_eq!(
                validate_row(reply, &plan, Some(ANTHROPIC_MESSAGES)).unwrap(),
                VerifiedWords::UserMessage {
                    message_id: message_id.clone(),
                    part_index: 0,
                    text: text.into()
                },
                "steer-{}",
                sample.number,
            );
        }
    }
}

#[test]
fn host_frame_list_tag_read_attests_the_selected_verified_part_only() {
    let plan = json!({"senders": [{"module": "occipital", "person": true}]});
    for mut case in host_frame_lists::host_frame_lists() {
        case.entry["sender"] = json!("occipital");
        case.entry["client_message_id"] = json!("from-apps");
        for part in 0..=2 {
            let decoded = decode_tag_read(json!({"entry":case.entry, "part":part}));
            let Some(expected) = case.words else {
                assert!(decoded.is_err(), "{}", case.name);
                continue;
            };
            let decoded = decoded.unwrap();
            assert_eq!(decoded.part, part);
            let actual = validate_row(decoded, &plan, Some(ANTHROPIC_MESSAGES));
            if let Some((_, text)) = expected.iter().find(|(index, _)| *index == part) {
                assert_eq!(
                    actual.unwrap(),
                    VerifiedWords::UserMessage {
                        message_id: "from-apps".into(),
                        part_index: part as usize,
                        text: (*text).into(),
                    },
                    "{}",
                    case.name
                );
            } else {
                assert_eq!(actual.unwrap_err().code, "attest_not_text", "{}", case.name);
            }
        }
    }
}

#[test]
fn recorded_host_frames_tag_read_attests_each_words_part() {
    let plan = json!({"senders": [{"module": "occipital", "person": true}]});
    for case in host_frame_lists::recorded_host_frames() {
        let words = case.words.unwrap();
        // These captures contain session.read entries, not tag replies. Supply
        // only the tag reply's selection; leave the recorded entry untouched.
        let read = |part, host| {
            let reply =
                decode_tag_read(json!({"entry":case.entry, "part":part, "host":host})).unwrap();
            validate_row(reply, &plan, Some(ANTHROPIC_MESSAGES))
        };
        let actual: Vec<_> = words
            .iter()
            .map(|(part, _)| {
                assert_eq!(read(*part, true).unwrap_err().code, "attest_host_written");
                read(*part, false)
                    .map(|verified| match verified {
                        VerifiedWords::UserMessage {
                            message_id,
                            part_index,
                            text,
                        } => (message_id, part_index, text),
                        other => panic!("{} part {part}: {other:?}", case.name),
                    })
                    .map_err(|err| err.code)
            })
            .collect();
        let expected: Vec<_> = words
            .iter()
            .map(|(part, text)| {
                let id = match case.entry["client_message_id"].as_str() {
                    Some(id) => id.to_owned(),
                    None => format!(
                        "{}#host_frame:{}:{part}",
                        case.entry["mid"].as_str().unwrap(),
                        case.entry["ordinal"].as_u64().unwrap()
                    ),
                };
                Ok((id, *part as usize, (*text).to_owned()))
            })
            .collect();
        assert_eq!(actual, expected, "{}", case.name);
        if words.len() == 2 {
            assert_eq!(read(0, false).unwrap_err().code, "attest_not_text");
        }
    }
}

#[test]
fn recorded_host_frames_id_fallback_requires_a_verified_list_part() {
    let case = host_frame_lists::recorded_host_frames().next().unwrap();
    let mut entry = case.entry;
    let plan = json!({"senders": [{"module": "occipital", "person": true}]});
    let read = |entry: &Value| {
        let reply = decode_tag_read(json!({"entry":entry, "part":0})).unwrap();
        validate_row(reply, &plan, Some(ANTHROPIC_MESSAGES))
    };

    entry["client_message_id"] = json!(" ");
    assert_eq!(
        read(&entry).unwrap_err().code,
        "attest_client_message_id_missing"
    );
    entry.as_object_mut().unwrap().remove("client_message_id");
    assert_eq!(
        read(&entry).unwrap(),
        VerifiedWords::UserMessage {
            message_id: format!("{}#host_frame:7:0", entry["mid"].as_str().unwrap()),
            part_index: 0,
            text: "please also check the logs".into(),
        }
    );

    let frames = entry
        .as_object_mut()
        .unwrap()
        .remove("host_frames")
        .unwrap();
    assert_eq!(
        read(&entry).unwrap_err().code,
        "attest_client_message_id_missing"
    );
    entry["host_frame"] = frames[0].clone();
    assert_eq!(
        read(&entry).unwrap_err().code,
        "attest_client_message_id_missing"
    );
}
