//! Tag answers whose message was closed into a sealed part. It holds Model
//! Runner's schema, whichever harness runs the chat.

use super::*;
use serde_json::json;

const HARNESS_PROFILES: [Option<&str>; 5] = [
    Some(OPENCODE_V2),
    Some(ANTHROPIC_MESSAGES),
    Some(PI),
    Some(OWNED_BROCA),
    None,
];

fn answer(content: Value, part: u32, row_shape: Option<&str>) -> Value {
    let mut answer = json!({
        "entry": {
            "ordinal": 1649, "mid": "msg-1649", "role": "user",
            "sender": "callosum", "client_message_id": "app-message",
            "message": {"role": "user", "content": content},
        },
        "part": part,
    });
    if let Some(shape) = row_shape {
        answer["row_shape"] = json!(shape);
    }
    answer
}

fn verify(answer: Value, profile: Option<&str>) -> Result<VerifiedUserMessage, ErrorBody> {
    let plan = json!({"senders": [{"module": "callosum", "person": true}]});
    verify_user_message(&decode_tag_read(answer).unwrap(), &plan, profile)
}

fn text(message: &VerifiedUserMessage) -> &str {
    let VerifiedWords::UserMessage { text, .. } = &message.words else {
        panic!("a cited message gives a message's words")
    };
    text
}

#[test]
fn a_closed_message_is_read_as_model_runners_whichever_harness_runs_the_chat() {
    let plain = json!([{"type": "text", "text": "What colors are available?"}]);
    // The picture comes first, so the text is the row's second block. A reader of
    // OpenCode's or Pi's own rows would look for it elsewhere.
    let picture = json!([
        {"type": "media", "kind": "image", "mime": "image/png", "byte_size": 3,
            "sha256": "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},
        {"type": "text", "text": "Which of these colors?"},
    ]);
    for profile in HARNESS_PROFILES {
        let read =
            |content: &Value, part| verify(answer(content.clone(), part, Some("broca")), profile);
        assert_eq!(
            text(&read(&plain, 0).unwrap()),
            "What colors are available?"
        );
        assert_eq!(text(&read(&picture, 1).unwrap()), "Which of these colors?");
        // The picture itself has no words, and no other block stands in for it.
        assert_eq!(read(&picture, 0).err().unwrap().code, "attest_not_text");
        assert_eq!(read(&picture, 2).err().unwrap().code, "attest_not_text");
    }
}

#[test]
fn a_closed_message_behind_host_frames_gives_only_the_persons_words() {
    use cortexkit_role_llm_runner::attribution::{host_frames, HostFrame};
    let head = host_frames::CLAUDE_CODE_MID_TURN_HEAD;
    let tail = host_frames::CLAUDE_CODE_MID_TURN_TAIL;
    let words = "Use blue instead.";
    for profile in HARNESS_PROFILES {
        let mut row = answer(
            json!([{"type": "text", "text": format!("{head}{words}{tail}")}]),
            0,
            Some("broca"),
        );
        row["entry"]["host_frame"] = json!(HostFrame::new(
            0,
            host_frames::CLAUDE_CODE_MID_TURN,
            head.len() as u32,
            tail.len() as u32,
        ));
        assert_eq!(text(&verify(row, profile).unwrap()), words);
    }
}

#[test]
fn a_row_without_a_shape_is_the_harness_own_and_an_unknown_shape_is_refused() {
    let own = json!({
        "entry": {
            "ordinal": 7, "mid": "own", "role": "user", "sender": "callosum",
            "client_message_id": "app-message", "message": {"text": "A new question."},
        },
        "part": 0,
    });
    assert_eq!(
        text(&verify(own.clone(), Some(OPENCODE_V2)).unwrap()),
        "A new question."
    );
    // The same row can't be read as a closed one, so the shape decides.
    let mut closed = own.clone();
    closed["row_shape"] = json!("broca");
    assert_eq!(
        verify(closed, Some(OPENCODE_V2)).err().unwrap().code,
        "attest_not_text"
    );

    let mut unknown = own;
    unknown["row_shape"] = json!("a-later-shape");
    let reply = decode_tag_read(unknown.clone()).unwrap();
    assert_eq!(answered_text(&reply, Some(OPENCODE_V2)), None);
    assert_eq!(
        verify(unknown, Some(OPENCODE_V2)).err().unwrap().code,
        "attest_runner_reply_invalid"
    );
}

struct Unreadable(&'static str);

#[async_trait]
impl TagReadPort for Unreadable {
    fn description(&self) -> &Value {
        static DESCRIPTION: std::sync::LazyLock<Value> = std::sync::LazyLock::new(|| {
            json!({"capabilities": [
                "tag_read", "message_senders", "message_marks", "client_message_id",
                "read_display_facts"
            ]})
        });
        &DESCRIPTION
    }

    fn plan(&self) -> &Value {
        &Value::Null
    }

    async fn read_tag(&self, _: TagReadRequest) -> Result<TagReadReply, ErrorBody> {
        let mut error = ErrorBody::new(SEALED_PART_UNREADABLE, "the part can't be opened");
        error.detail = Some(json!({
            "reason": self.0,
            "through": {"ordinal": 1650, "mid": "msg-1650", "tag_checkpoint": 1140},
        }));
        Err(error)
    }
}

#[tokio::test]
async fn only_a_part_that_may_open_later_asks_the_agent_to_try_again() {
    for (reason, code) in [
        ("key_unavailable", "attest_runner_unavailable"),
        ("io", "attest_runner_unavailable"),
        ("missing", "attest_message_unreadable"),
        ("damaged", "attest_message_unreadable"),
    ] {
        let error = resolve_tag(4, Some("call"), Some(&Unreadable(reason)))
            .await
            .unwrap_err();
        assert_eq!(error.code, code, "{reason}");
    }
}
