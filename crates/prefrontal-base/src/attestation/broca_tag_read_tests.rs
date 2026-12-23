use super::*;
use cortexkit_role_llm_runner::wire::read_reply;
use serde_json::json;
use std::sync::Mutex;

const APP_USER: &[u8] =
    include_bytes!("../../../../test-vectors/broca-tag-read-v1/answer-app-user.json");
const USER: &[u8] = include_bytes!("../../../../test-vectors/broca-tag-read-v1/answer-user.json");
const ASSISTANT: &[u8] =
    include_bytes!("../../../../test-vectors/broca-tag-read-v1/answer-assistant.json");
const UNKNOWN_TAG: &[u8] =
    include_bytes!("../../../../test-vectors/broca-tag-read-v1/refused-unknown-tag.json");
const UNKNOWN_CALL: &[u8] =
    include_bytes!("../../../../test-vectors/broca-tag-read-v1/refused-unknown-call.json");
const SCOPE_OWNER_MISMATCH: &[u8] =
    include_bytes!("../../../../test-vectors/broca-tag-read-v1/refused-scope-owner-mismatch.json");
const CALL_KEY: &str = "58a9813b48ad958f21d07817cdf94510:21";

struct RecordedRunner {
    description: Value,
    plan: Value,
    reply: Vec<u8>,
    refused: bool,
    calls: Mutex<Vec<Value>>,
}

impl RecordedRunner {
    fn new(reply: &[u8], refused: bool) -> Self {
        Self {
            // Broca supplied reply bodies, not a role description. These tests
            // exercise attestation once the runner declares all prerequisites.
            description: json!({"capabilities":[
                "tag_read", "message_senders", "message_marks",
                "client_message_id", "read_display_facts"
            ]}),
            plan: json!({"senders":[{"module":"occipital", "person":true}]}),
            reply: reply.to_vec(),
            refused,
            calls: Mutex::new(Vec::new()),
        }
    }

    fn assert_request(&self, tag: u64, call_key: &str) {
        assert_eq!(
            *self.calls.lock().unwrap(),
            [json!({"method":"session.read", "params":{"tag":tag, "call_key":call_key}})]
        );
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
            let error: ErrorBody = serde_json::from_slice(&self.reply).unwrap();
            return Err(crate::runner_head::call_error(
                "session.read",
                subc_client_rs::CallError::Module(error),
            ));
        }
        // Broca's success samples already include the result envelope. Decode
        // their exact bytes through the production wire and tag-answer readers.
        let value: Value = read_reply(&self.reply).unwrap();
        Ok(serde_json::from_value(value).unwrap())
    }
}

fn recorded_answer(body: &[u8]) -> TagReadReply {
    let value: Value = read_reply(body).unwrap();
    serde_json::from_value(value).unwrap()
}

fn assert_refusal(error: ErrorBody, expected: &str) {
    assert_eq!(error.code, expected);
    assert_eq!(error.message, refusal(expected).message);
}

#[tokio::test]
async fn broca_tag_read_user_sample_has_no_app_message_id() {
    let mut runner = RecordedRunner::new(USER, false);
    // Even a plan that admits the prefrontal-core sender cannot supply a missing app id.
    runner.plan["senders"][0]["module"] = json!(prefrontal_core::MODULE_ID);
    assert!(declares_tag_read(runner.description()));
    let reply = recorded_answer(USER);
    assert_eq!(reply.entry.mid, "gbb05462659600d15.5");
    assert!(reply
        .entry
        .sender
        .as_deref()
        .is_some_and(prefrontal_core::identity::is_self));
    assert_eq!(reply.entry.role.as_deref(), Some("user"));
    assert_eq!(reply.entry.client_message_id, None);
    assert_eq!(reply.part, 0);
    assert!(!reply.host);
    assert!(!reply.entry.notice);
    assert!(reply.entry.speaks_for.is_none());
    assert!(reply.entry.notices.is_empty());

    // A user-role row alone does not prove that the user typed it in the apps.
    // Broca's recorded row has no app id, so it must not become verified words.
    assert_refusal(
        resolve_tag(1, Some(CALL_KEY), Some(&runner))
            .await
            .unwrap_err(),
        "attest_client_message_id_missing",
    );
    runner.assert_request(1, CALL_KEY);
}

#[tokio::test]
async fn broca_tag_read_assistant_sample_is_not_person_words() {
    let runner = RecordedRunner::new(ASSISTANT, false);
    let reply = recorded_answer(ASSISTANT);
    assert_eq!(reply.entry.mid, "gbb05462659600d15.6");
    assert_eq!(reply.entry.role.as_deref(), Some("assistant"));
    assert_eq!(reply.entry.message["content"][0]["text"], "Done.");
    assert_eq!(reply.part, 0);
    assert!(!reply.host);
    assert_refusal(
        resolve_tag(2, Some(CALL_KEY), Some(&runner))
            .await
            .unwrap_err(),
        "attest_not_person_message",
    );
    runner.assert_request(2, CALL_KEY);
}

#[tokio::test]
async fn broca_tag_read_unknown_tag_is_the_existing_nonretryable_refusal() {
    let runner = RecordedRunner::new(UNKNOWN_TAG, true);
    let error = resolve_tag(4, Some(CALL_KEY), Some(&runner))
        .await
        .unwrap_err();
    assert_ne!(error.code, "attest_runner_unavailable");
    assert_refusal(error, "attest_unknown_tag");
    runner.assert_request(4, CALL_KEY);
}

#[tokio::test]
async fn broca_tag_read_unknown_call_is_the_existing_nonretryable_refusal() {
    let runner = RecordedRunner::new(UNKNOWN_CALL, true);
    let error = resolve_tag(1, Some("no-such-call"), Some(&runner))
        .await
        .unwrap_err();
    assert_ne!(error.code, "attest_runner_unavailable");
    assert_refusal(error, "attest_unknown_call");
    runner.assert_request(1, "no-such-call");
}

#[tokio::test]
async fn broca_tag_read_scope_owner_mismatch_keeps_the_existing_refusal() {
    let runner = RecordedRunner::new(SCOPE_OWNER_MISMATCH, true);
    assert_refusal(
        resolve_tag(1, Some(CALL_KEY), Some(&runner))
            .await
            .unwrap_err(),
        "attest_runner_unavailable",
    );
    runner.assert_request(1, CALL_KEY);
}

#[tokio::test]
async fn broca_tag_read_app_user_sample_verifies_only_the_selected_text() {
    let runner = RecordedRunner::new(APP_USER, false);
    assert!(declares_tag_read(runner.description()));
    let reply = recorded_answer(APP_USER);
    assert_eq!(reply.entry.mid, "gb18f5786f7344b45.15");
    assert_eq!(reply.entry.sender.as_deref(), Some("occipital"));
    assert_eq!(reply.entry.role.as_deref(), Some("user"));
    assert_eq!(reply.entry.client_message_id.as_deref(), Some("app-msg-1"));
    assert_eq!(reply.part, 0);
    assert!(!reply.host);
    assert!(!reply.entry.notice);
    assert!(reply.entry.speaks_for.is_none());
    assert!(reply.entry.notices.is_empty());
    assert_eq!(
        resolve_tag(1, Some(CALL_KEY), Some(&runner)).await.unwrap(),
        VerifiedWords::UserMessage {
            message_id: "app-msg-1".into(),
            part_index: 0,
            text: "please read a".into(),
        }
    );
    runner.assert_request(1, CALL_KEY);
}

#[tokio::test]
async fn broca_tag_read_app_user_keeps_provenance_and_mark_checks() {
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
        (
            "blank_client_message_id",
            "attest_client_message_id_missing",
        ),
        ("part_notice", "attest_not_text"),
        ("part_speaks_for", "attest_not_text"),
        ("part_index", "attest_not_text"),
    ] {
        // Guard controls modify a copy in test code, never the pinned sample.
        let mut body: Value = serde_json::from_slice(APP_USER).unwrap();
        let reply = &mut body["result"];
        match case {
            "host" => reply["host"] = json!(true),
            "sender" => reply["entry"]["sender"] = Value::Null,
            "role" => reply["entry"]["role"] = json!("assistant"),
            "plan_person" => {}
            "notice" => reply["entry"]["notice"] = json!(true),
            "speaks_for" => reply["entry"]["speaks_for"] = json!({"agent_id":"agent-a"}),
            "message_notice" => reply["entry"]["message"]["notice"] = json!(true),
            "message_speaks_for" => {
                reply["entry"]["message"]["speaks_for"] = json!({"agent_id":"agent-a"});
            }
            "client_message_id" => reply["entry"]["client_message_id"] = Value::Null,
            "blank_client_message_id" => reply["entry"]["client_message_id"] = json!("  "),
            "part_notice" => reply["entry"]["message"]["content"][0]["notice"] = json!(true),
            "part_speaks_for" => {
                reply["entry"]["message"]["content"][0]["speaks_for"] =
                    json!({"agent_id":"agent-a"});
            }
            "part_index" => reply["part"] = json!(1),
            _ => unreachable!(),
        }
        let mut runner = RecordedRunner::new(&serde_json::to_vec(&body).unwrap(), false);
        if case == "plan_person" {
            runner.plan["senders"][0]["person"] = json!(false);
        }
        let error = resolve_tag(1, Some(CALL_KEY), Some(&runner))
            .await
            .unwrap_err();
        assert_eq!(error.code, expected, "{case}");
        assert_refusal(error, expected);
        runner.assert_request(1, CALL_KEY);
    }
}
