use super::*;
use cortexkit_role_llm_runner::wire::read_reply;
use serde_json::json;
use sha2::{Digest, Sha256};
use std::path::Path;

const DESCRIBE: &[u8] =
    include_bytes!("../../../../test-vectors/pi-attest-photo-v1/role-describe.json");
const TAG_READ: &[u8] =
    include_bytes!("../../../../test-vectors/pi-attest-photo-v1/read-tag-text.json");
const MEDIA_REFS: &[u8] =
    include_bytes!("../../../../test-vectors/pi-attest-photo-v1/read-media-refs.json");
const CALL_KEY: &str = "attest-photo-call";

#[test]
fn pi_attest_recording_checksums_are_pinned() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/pi-attest-photo-v1");
    let manifest = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    assert_eq!(
        format!("{:x}", Sha256::digest(manifest.as_bytes())),
        "51e8092086a9f285539c05b279e143fc91cc0e3d72c75c68397cad1d0b1d2b6f"
    );
    assert_eq!(manifest.lines().count(), 4);
    for line in manifest.lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = std::fs::read(root.join(name)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), expected, "{name}");
    }
}

fn recorded_reply(body: &[u8]) -> Value {
    // The recording contains result bodies; the wire reader expects an envelope.
    let wire = [b"{\"result\":".as_slice(), body, b"}"].concat();
    read_reply(&wire).unwrap()
}

struct RecordedRunner<'a> {
    description: Value,
    plan: Value,
    harness: &'a str,
    tag: u64,
    reply: &'a [u8],
}

#[async_trait]
impl TagReadPort for RecordedRunner<'_> {
    fn description(&self) -> &Value {
        &self.description
    }

    fn plan(&self) -> &Value {
        &self.plan
    }

    fn serializer_profile(&self) -> Option<&str> {
        serializer_profile_for_harness(self.harness)
    }

    async fn read_tag(&self, request: TagReadRequest) -> Result<TagReadReply, ErrorBody> {
        let wire =
            crate::message_marks::wire_body("session.read", serde_json::to_value(request).unwrap())
                .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&wire).unwrap(),
            json!({"method":"session.read", "params":{"tag":self.tag, "call_key":CALL_KEY}})
        );
        Ok(serde_json::from_value(recorded_reply(self.reply)).unwrap())
    }
}

async fn attest(harness: &str, tag: u64, reply: &[u8]) -> Result<VerifiedWords, ErrorBody> {
    let runner = RecordedRunner {
        description: recorded_reply(DESCRIBE),
        plan: json!({"senders":[{"module":"occipital", "person":true}]}),
        harness,
        tag,
        reply,
    };
    resolve_tag(tag, Some(CALL_KEY), Some(&runner)).await
}

#[tokio::test]
async fn pi_attest_tag_read_verifies_exact_recorded_text() {
    assert_eq!(
        attest("pi", 7, TAG_READ).await.unwrap(),
        VerifiedWords::UserMessage {
            message_id: "app-photo-attest-1".into(),
            part_index: 0,
            text: "Here is a photo of the blue horizon.".into(),
        }
    );
    assert_eq!(
        attest("broca", 7, TAG_READ).await.unwrap_err().code,
        "attest_not_text"
    );
}

#[tokio::test]
async fn pi_attest_tag_read_refuses_the_attachment_position() {
    let mut reply = recorded_reply(TAG_READ);
    // A different tag can resolve to part 1 of the same message. Refuse that
    // position even when the runner represents the attachment as text.
    reply["part"] = json!(1);
    let body = serde_json::to_vec(&reply).unwrap();
    assert_eq!(
        attest("pi", 8, &body).await.unwrap_err().code,
        "attest_not_text"
    );

    reply["entry"]["message"]["message"]["content"][1]["text"] = json!("Not the person's text.");
    let body = serde_json::to_vec(&reply).unwrap();
    assert_eq!(
        attest("pi", 8, &body).await.unwrap_err().code,
        "attest_not_text"
    );
}

#[tokio::test]
async fn pi_attest_tag_read_refuses_generated_or_nontext_first_parts() {
    let mut reply = recorded_reply(TAG_READ);
    let placeholder = reply["entry"]["message"]["message"]["content"][1].clone();
    let media_refs = recorded_reply(MEDIA_REFS);
    let image = media_refs["messages"][0]["message"]["message"]["content"][1].clone();
    assert_eq!(image["type"], "image");
    for (case, part) in [
        ("media placeholder", placeholder),
        (
            "Pi image note",
            json!({"type":"text", "text":"[Image: original 2000x8, displayed at 1600x6.]"}),
        ),
        ("image", image),
        ("file", json!({"type":"file", "text":"A file name"})),
    ] {
        reply["entry"]["message"]["message"]["content"] = json!([part]);
        let body = serde_json::to_vec(&reply).unwrap();
        assert_eq!(
            attest("pi", 7, &body).await.unwrap_err().code,
            "attest_not_text",
            "{case}"
        );
    }
}

#[tokio::test]
async fn pi_attest_tag_read_refuses_empty_text_in_a_photo_only_send() {
    let mut reply = recorded_reply(TAG_READ);
    // Pi still journals a text block for an app send without typed text.
    reply["entry"]["message"]["message"]["content"][0]["text"] = json!("");
    let body = serde_json::to_vec(&reply).unwrap();
    assert_eq!(
        attest("pi", 7, &body).await.unwrap_err().code,
        "attest_not_text"
    );
}

#[tokio::test]
async fn pi_attest_tag_read_requires_app_provenance() {
    for (field, expected) in [
        ("sender", "attest_not_person_message"),
        ("client_message_id", "attest_client_message_id_missing"),
    ] {
        let mut reply = recorded_reply(TAG_READ);
        assert!(reply["entry"]
            .as_object_mut()
            .unwrap()
            .remove(field)
            .is_some());
        let body = serde_json::to_vec(&reply).unwrap();
        assert_eq!(attest("pi", 7, &body).await.unwrap_err().code, expected);
    }
}
