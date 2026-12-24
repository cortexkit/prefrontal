//! Replay Broca's tagged and cleaned read bodies through core's readers.

use super::*;
#[cfg(test)]
use sha2::{Digest, Sha256};

macro_rules! captures {
    ($($side:literal),+) => {
        pub const CAPTURES: &[(&str, &[u8])] = &[$(
            (concat!($side, "/run-result.json"), include_bytes!(concat!(
                "../../../../test-vectors/broca-reply-tags-v1/", $side, "/run-result.json"))),
            (concat!($side, "/session-entries.json"), include_bytes!(concat!(
                "../../../../test-vectors/broca-reply-tags-v1/", $side, "/session-entries.json"))),
            (concat!($side, "/session-head.json"), include_bytes!(concat!(
                "../../../../test-vectors/broca-reply-tags-v1/", $side, "/session-head.json"))),
            (concat!($side, "/session-history-raw.json"), include_bytes!(concat!(
                "../../../../test-vectors/broca-reply-tags-v1/", $side, "/session-history-raw.json"))),
            (concat!($side, "/session-history-display.json"), include_bytes!(concat!(
                "../../../../test-vectors/broca-reply-tags-v1/", $side, "/session-history-display.json"))),
            (concat!($side, "/session-read-inline.json"), include_bytes!(concat!(
                "../../../../test-vectors/broca-reply-tags-v1/", $side, "/session-read-inline.json"))),
            (concat!($side, "/session-read-blocks.json"), include_bytes!(concat!(
                "../../../../test-vectors/broca-reply-tags-v1/", $side, "/session-read-blocks.json"))),
            (concat!($side, "/session-read-media_refs.json"), include_bytes!(concat!(
                "../../../../test-vectors/broca-reply-tags-v1/", $side, "/session-read-media_refs.json"))),
            (concat!($side, "/session-read-descriptors.json"), include_bytes!(concat!(
                "../../../../test-vectors/broca-reply-tags-v1/", $side, "/session-read-descriptors.json"))),
            (concat!($side, "/SHA256SUMS"), include_bytes!(concat!(
                "../../../../test-vectors/broca-reply-tags-v1/", $side, "/SHA256SUMS"))),
        )+];
    };
}
captures!("base", "fix");

pub fn body(side: &str, name: &str) -> Value {
    let path = format!("{side}/{name}.json");
    serde_json::from_slice(CAPTURES.iter().find(|(p, _)| *p == path).unwrap().1).unwrap()
}

pub fn assistant_texts(side: &str) -> [&'static str; 4] {
    match side {
        "base" => [
            "§2§ Done.",
            "let me look",
            "§5§ §6§ It says file contents.",
            "As §3§ shows, the file §4§ holds it.",
        ],
        "fix" => [
            "Done.",
            "let me look",
            "It says file contents.",
            "As  shows, the file  holds it.",
        ],
        _ => panic!("unknown capture side: {side}"),
    }
}

#[cfg(any(test, feature = "test-support"))]
pub struct Captured {
    pub method: &'static str,
    pub body: Value,
}

#[cfg(any(test, feature = "test-support"))]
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
            if request["method"] == self.method {
                Ok(serde_json::to_vec(&json!({"result": self.body})).unwrap())
            } else if request["method"] == "role.describe" {
                Ok(super::broca_contract_0811_tests::CAPTURES
                    .iter()
                    .find(|(path, _)| *path == "after/role.describe.json")
                    .unwrap()
                    .1
                    .to_vec())
            } else {
                panic!("unexpected request: {request}");
            }
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn consumer(body: Value, method: &'static str) -> LlmRunnerConsumer {
    crate::test_support::runner::consumer_with_raw_call_transport(Arc::new(Captured {
        method,
        body,
    }))
}

#[cfg(test)]
#[test]
fn broca_reply_tags_capture_integrity() {
    let sums = include_str!("../../../../test-vectors/broca-reply-tags-v1/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums.as_bytes())),
        "eb4743644dc96ac80c3d6476641d177ea2a60428c4f015c96215e452b15c58ec"
    );
    assert_eq!(CAPTURES.len(), 20);
    assert_eq!(sums.lines().count(), CAPTURES.len());
    for (path, bytes) in CAPTURES {
        assert!(
            sums.lines()
                .any(|line| line == format!("{:x}  {path}", Sha256::digest(bytes))),
            "{path}"
        );
    }
}

#[cfg(test)]
#[test]
fn broca_reply_tags_descriptor_digests_do_not_rewrite_compaction_entries() {
    let base = body("base", "session-read-descriptors");
    let fix = body("fix", "session-read-descriptors");
    for index in 0..8 {
        let old = &base["messages"][index];
        let new = &fix["messages"][index];
        let cleaned = [1, 5, 7].contains(&index);
        assert_eq!(old["digest"] != new["digest"], cleaned);
        assert_eq!(old["part_digests"] != new["part_digests"], cleaned);
    }
    let base = body("base", "session-entries");
    let fix = body("fix", "session-entries");
    assert_eq!(base["entries"].as_array().unwrap().len(), 8);
    for index in 0..8 {
        let old = &base["entries"][index];
        let new = &fix["entries"][index];
        assert_eq!(old["digest"], new["digest"]);
        assert_eq!(old["parts"], new["parts"]);
    }
}

#[cfg(test)]
#[tokio::test]
async fn broca_reply_tags_all_read_modes_and_canonical_transcript() {
    let root = Path::new("/work/repo");
    for side in ["base", "fix"] {
        for mode in ["inline", "blocks", "media_refs", "descriptors"] {
            let raw = body(side, &format!("session-read-{mode}"));
            let core = consumer(raw.clone(), OP_SESSION_READ);
            let typed: cortexkit_role_llm_runner::read::ReadPage =
                serde_json::from_value(raw.clone()).unwrap();
            assert_eq!(typed.history_version, u64::from(side == "fix"));
            for page in [
                contract_read_reply(raw.clone()).unwrap(),
                read_page_from_wire_value(raw.clone()).unwrap(),
                core.read_page(root, "sample", None, 100).await.unwrap(),
            ] {
                assert_eq!(page.history_version, Some(u64::from(side == "fix")));
                assert_eq!(page.incarnation.as_deref(), raw["incarnation"].as_str());
                assert_eq!(page.messages.len(), 8);
                assert_eq!(page.next_from_ordinal, None);
                let text: Vec<_> = page
                    .messages
                    .iter()
                    .filter(|m| m.role == "assistant")
                    .map(|m| match &m.parts[0] {
                        LlmRunnerReadPagePart::Canonical(CanonicalPart::Text { text }) => {
                            text.as_str()
                        }
                        other => panic!("unexpected assistant part: {other:?}"),
                    })
                    .collect();
                assert_eq!(text, assistant_texts(side), "{side}/{mode}");
                assert!(
                    matches!(&page.messages[3].parts[1], LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall { name, input, call_id: Some(id), .. }) if name == "read" && input == &json!({"path":"a"}) && id == "c1")
                );
                assert!(
                    matches!(&page.messages[4].parts[0], LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult { call_id: Some(id), content, is_error: false }) if id == "c1" && content["text"] == "file contents")
                );
                for (index, message) in page.messages.iter().enumerate() {
                    assert_eq!(message.ordinal, index as u64 + 1);
                    assert_eq!(
                        message.mid.as_deref(),
                        raw["messages"][index]["mid"].as_str()
                    );
                }
            }
            let snapshot = core.read_snapshot(root, "sample").await.unwrap();
            assert_eq!(snapshot.messages, core.read(root, "sample").await.unwrap());
            assert_eq!(
                snapshot.lineage_state.state,
                Some(LlmRunnerLineageRunState::Completed)
            );
            let texts: Vec<_> = snapshot
                .messages
                .iter()
                .filter(|m| m.role == "assistant")
                .map(|m| {
                    m.parts
                        .iter()
                        .filter_map(|p| match p {
                            CanonicalPart::Text { text } => Some(text.as_str()),
                            _ => None,
                        })
                        .collect::<String>()
                })
                .collect();
            assert_eq!(texts, assistant_texts(side));
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn broca_reply_tags_run_result_remains_clean() {
    for side in ["base", "fix"] {
        let results = body(side, "run-result");
        for (raw, expected) in results.as_array().unwrap().iter().zip([
            "Done.",
            "It says file contents.",
            "As  shows, the file  holds it.",
        ]) {
            let run = raw["run_id"].as_str().unwrap();
            let result = consumer(raw.clone(), OP_RUN_RESULT)
                .run_result(Path::new("/work/repo"), "sample", run)
                .await
                .unwrap();
            assert_eq!(result.state, LlmRunnerLineageRunState::Completed);
            assert_eq!(result.final_message.unwrap().text, expected);
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn broca_reply_tags_submitted_values_do_not_depend_on_assistant_text() {
    use crate::structured_output::{ContractReply, RunReport};
    use cortexkit_role_llm_runner::structured_output::Mode;

    for side in ["base", "fix"] {
        // The captures have no submission. Add one to exercise the structured
        // reply channel independently of the final assistant text.
        let mut raw = body(side, "run-result")[0].clone();
        let submitted = json!({"answer":"§2§ is literal tool input"});
        raw["structured_output"] = json!({
            "enforcement":"enforced", "validation":"passed", "mode":"submit_tool",
            "value":submitted
        });
        let result = consumer(raw, OP_RUN_RESULT)
            .run_result(Path::new("/work/repo"), "sample", "r1")
            .await
            .unwrap();
        let report = RunReport::from_status_member(result.structured_output.as_ref()).unwrap();
        match ContractReply::from_report(Some(&report), Mode::SubmitTool) {
            ContractReply::Submitted(text) => {
                assert_eq!(serde_json::from_str::<Value>(&text).unwrap(), submitted)
            }
            _ => panic!("submitted value must take precedence over assistant text"),
        }
    }
}

#[cfg(test)]
#[test]
fn broca_reply_tags_sidekick_submit_inputs_are_opaque() {
    for side in ["base", "fix"] {
        let answer = "§2§ A literal tag inside a submitted answer";
        for input in [
            json!({"answer":answer}),
            json!({"ranges":[{"path":"src/lib.rs", "start_line":1, "end_line":2, "why":answer}]}),
        ] {
            // The captured tool call is a read, not a lane submission. Substitute
            // submit arguments while keeping the captured assistant prose intact.
            let mut raw = body(side, "session-read-inline");
            raw["messages"][3]["message"]["content"][1]["tool_name"] = json!("submit");
            raw["messages"][3]["message"]["content"][1]["input"] = input.clone();
            let page = read_page_from_wire_value(raw).unwrap();
            let LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall {
                name,
                input: decoded,
                ..
            }) = &page.messages[3].parts[1]
            else {
                panic!("submission must remain a tool call");
            };
            assert_eq!(name, "submit");
            assert_eq!(decoded, &input);
            if input.get("answer").is_some() {
                assert_eq!(
                    crate::sidekick::lanes::explore::decode_submit(decoded).unwrap(),
                    answer
                );
            } else {
                let ranges = crate::sidekick::lanes::map::decode_submit(decoded).unwrap();
                assert_eq!(ranges.len(), 1);
                assert_eq!(ranges[0].path, "src/lib.rs");
                assert_eq!(ranges[0].why, answer);
                assert_eq!((ranges[0].start_line, ranges[0].end_line), (1, 2));
            }
        }
    }
}
