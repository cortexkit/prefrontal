//! Byte-for-byte serve replies from Broca's llm-runner 0.8.4 / 0.8.5 rollout.

use serde_json::Value;

macro_rules! pairs {
    ($($name:literal),+ $(,)?) => {
        const PAIRS: &[(&str, &[u8], &[u8])] = &[$((
            $name,
            include_bytes!(concat!("../../../test-vectors/broca-contract-0085-v1/before/", $name)),
            include_bytes!(concat!("../../../test-vectors/broca-contract-0085-v1/after/", $name)),
        )),+];
    };
}

pairs!(
    "runner-role.describe.jsonl",
    "runner-session.head.known-limits.jsonl",
    "runner-session.head.unknown-limits.jsonl",
    "runner-photo-only.send.jsonl",
    "runner-photo-only.stored-message.jsonl",
    "runner-media_too_large.dimension.jsonl",
    "runner-media_too_large.bytes.jsonl",
    "runner-media_too_large.both.jsonl",
    "plan.senders.send.json",
    "plan.senders.refresh.json",
    "session.read.created_at.json",
    "session.read.display_facts.json",
);

fn check_checksums() {
    use sha2::{Digest, Sha256};
    let sums = include_str!("../../../test-vectors/broca-contract-0085-v1/SHA256SUMS");
    assert_eq!(
        format!("{:x}", Sha256::digest(sums.as_bytes())),
        "065b544add6fc8a3b1d3cc88c0df3bde0ba81c8920d72b7149e9d36408b0b742"
    );
    assert_eq!(sums.lines().count(), 25);
    for (name, before, after) in PAIRS {
        for (directory, bytes) in [("before", *before), ("after", *after)] {
            assert!(
                sums.lines().any(|line| {
                    line == format!("{:x}  {directory}/{name}", Sha256::digest(bytes))
                }),
                "{directory}/{name}"
            );
        }
    }
    let readme = include_bytes!("../../../test-vectors/broca-contract-0085-v1/README.md");
    assert!(sums
        .lines()
        .any(|line| { line == format!("{:x}  README.md", Sha256::digest(readme)) }));
}

fn result(bytes: &[u8]) -> Value {
    cortexkit_role_llm_runner::wire::read_reply(bytes).unwrap()
}

pub(crate) fn pair(name: &str) -> (&'static [u8], &'static [u8]) {
    let (_, before, after) = PAIRS.iter().find(|(file, _, _)| *file == name).unwrap();
    (before, after)
}

fn check_display_facts() {
    let (before, after) = pair("session.read.display_facts.json");
    let before = result(before);
    let after = result(after);
    assert_eq!(after["messages"][1]["completed_at"], 505);
    assert_eq!(
        after["messages"][1]["reasoning_summaries"],
        serde_json::json!([{"part": 1, "text": "I checked the arithmetic."}])
    );
    for index in 0..2 {
        for field in ["message", "digest", "part_digests", "part_keys"] {
            assert_eq!(
                before["messages"][index][field],
                after["messages"][index][field]
            );
        }
    }
    let (_, after) = pair("session.read.created_at.json");
    let after = result(after);
    assert_eq!(after["messages"][0]["created_at"], 250);
    assert_eq!(after["messages"][1]["created_at"], 600);
    assert_eq!(after["messages"][1]["completed_at"], 505);
}

#[tokio::test]
async fn broca_contract_0085_all_decoder_paths() {
    use crate::llm_runner_consumer::{
        is_permanent_send_refusal, LlmRunnerConsumerError, LlmRunnerSendResponse,
    };
    use crate::runtime_tests::runner::llm_runner_consumer_broca_contract_0085 as consumer;
    check_checksums();
    check_display_facts();
    for (name, before, after) in PAIRS {
        match *name {
            "runner-role.describe.jsonl" => consumer::describe(before, after).await,
            "runner-session.head.known-limits.jsonl"
            | "runner-session.head.unknown-limits.jsonl" => {
                let before = consumer::head(before).await;
                let after = consumer::head(after).await;
                for head in [&before, &after] {
                    crate::manager_runtime::sidekick_lanes_runtime::check_contract_0085_head_completeness(head);
                    let unfinished =
                        crate::entorhinal_sessions::broca_head_finished(head).unwrap_err();
                    assert_eq!(unfinished.code, "session_not_finished");
                    assert!(crate::entorhinal_sessions::session_released(head).is_none());
                }
                let mut input = after["input"].clone();
                for (field, bound) in [
                    ("max_image_bytes", 7_500_000),
                    ("max_image_dimension", 8_000),
                ] {
                    assert!(before["input"].get(field).is_none(), "{name}: {field}");
                    if *name == "runner-session.head.known-limits.jsonl" {
                        assert_eq!(
                            input.as_object_mut().unwrap().remove(field),
                            Some(bound.into())
                        );
                    } else {
                        assert!(input.get(field).is_none(), "{name}: {field}");
                    }
                }
                assert_eq!(before["input"], input, "{name}");
                for field in ["head", "model", "sender", "first_ordinal", "last_ordinal"] {
                    assert_eq!(before[field], after[field], "{name}: {field}");
                }
            }
            "runner-photo-only.send.jsonl" => {
                let error = consumer::send(before).await.unwrap_err();
                assert!(
                    matches!(error, LlmRunnerConsumerError::Module { ref code, .. } if code == "config")
                );
                assert!(is_permanent_send_refusal(&error));
                assert_eq!(
                    consumer::send(after).await.unwrap(),
                    LlmRunnerSendResponse::Active {
                        run_id: "run-sid-57mtOG5rdOMs4Vgq04KXt5".into(),
                    }
                );
            }
            "runner-photo-only.stored-message.jsonl"
            | "session.read.created_at.json"
            | "session.read.display_facts.json" => {
                let before = consumer::read(before).await;
                let mut after = consumer::read(after).await;
                if name.starts_with("runner-photo") {
                    assert!(before.messages.is_empty());
                    assert_eq!(after.messages.len(), 1);
                    assert_eq!(after.messages[0].ordinal, 3);
                    assert_eq!(after.messages[0].role, "user");
                    assert!(after.messages[0].parts.is_empty());
                } else {
                    assert_eq!(after.messages.len(), 2);
                    assert_eq!(after.messages[1].completed_at_ms, Some(505), "{name}");
                    if *name == "session.read.created_at.json" {
                        assert_eq!(before.messages[1].created_at_ms, Some(505));
                        assert_eq!(before.messages[1].completed_at_ms, Some(505));
                        assert_eq!(after.messages[0].created_at_ms, Some(250));
                        assert_eq!(after.messages[1].created_at_ms, Some(600));
                        after.messages[1].created_at_ms = before.messages[1].created_at_ms;
                        // The delivery time comes from the same field, so it moves with it.
                        assert_eq!(
                            after.messages[0].delivery_origin.accepted_at_ms(),
                            Some(250)
                        );
                        assert_eq!(
                            after.messages[1].delivery_origin.accepted_at_ms(),
                            Some(600)
                        );
                        for (after, before) in after.messages.iter_mut().zip(&before.messages) {
                            after.delivery_origin = before.delivery_origin.clone();
                        }
                    } else {
                        assert_eq!(before.messages[1].completed_at_ms, None);
                        after.messages[1].completed_at_ms = None;
                    }
                    assert_eq!(before.messages, after.messages, "{name}");
                }
            }
            "runner-media_too_large.dimension.jsonl"
            | "runner-media_too_large.bytes.jsonl"
            | "runner-media_too_large.both.jsonl"
            | "plan.senders.send.json"
            | "plan.senders.refresh.json" => {
                if name.starts_with("runner-media") {
                    let body: Value = serde_json::from_slice(after).unwrap();
                    assert_eq!(body["code"], "media_too_large");
                    let expected = match *name {
                        "runner-media_too_large.dimension.jsonl" => {
                            serde_json::json!({"max_image_dimension": 8000})
                        }
                        "runner-media_too_large.bytes.jsonl" => {
                            serde_json::json!({"max_image_bytes": 7500000})
                        }
                        _ => {
                            serde_json::json!({"max_image_bytes": 7500000, "max_image_dimension": 8000})
                        }
                    };
                    assert_eq!(body["detail"], expected);
                    // Retryability is decided by the code alone (llm-runner 0.8.41): the
                    // contract marks `media_too_large` not retryable, since the same image
                    // meets the same limit again, whatever class the detail carries.
                    assert!(is_permanent_send_refusal(&consumer::refusal(after).0));
                }
                if *name == "plan.senders.refresh.json" {
                    let request = crate::runner_head_refresh::refresh_request(
                        Default::default(),
                        "immediately",
                        1,
                    );
                    let before_reply = crate::runner_head_refresh::validate_refresh_reply(
                        &request,
                        Ok(result(before)),
                    )
                    .unwrap();
                    assert_eq!(before_reply["accepted_generation"], 1);
                    let refusal = serde_json::from_slice(after).unwrap();
                    let error =
                        crate::runner_head_refresh::validate_refresh_reply(&request, Err(refusal))
                            .unwrap_err();
                    assert_eq!(error.code, "invalid_params");
                    assert_eq!(error.detail.unwrap()["field"], "plan.senders");
                }
                for bytes in [*before, *after] {
                    let body: Value = serde_json::from_slice(bytes).unwrap();
                    if body.get("result").is_some() {
                        assert_eq!(result(bytes)["accepted_generation"], 1);
                        continue;
                    }
                    let (error, retryable) = consumer::refusal(bytes);
                    assert!(!retryable, "{name}: {error:?}");
                    let sent_error = consumer::send(bytes).await.unwrap_err();
                    assert!(
                        matches!(&sent_error, LlmRunnerConsumerError::Module { code, detail, .. }
                        if code == body["code"].as_str().unwrap() && detail.as_ref() == body.get("detail")),
                        "{name}: {sent_error:?}"
                    );
                    if body["code"] == "invalid_params" {
                        assert_eq!(body["detail"]["field"], "plan.senders");
                        assert!(is_permanent_send_refusal(&error), "{name}: {error:?}");
                        consumer::worker_plan_refusal(bytes).await;
                    }
                }
            }
            _ => panic!("uncovered capture: {name}"),
        }
    }
}
