//! Broca Model Runner `head_fallback` captures (`test-vectors/broca-head-fallback-v1`).
//!
//! Runner 0.10.29 serves a `fallback` member on `session.head` while the
//! session runs on a replacement model (`requested`, `answered`, `since_ms`,
//! `until: "idle"`, `until_ms`, `category`, `remaining_replies`), and per-message
//! `model_fallback` facts (`by: "client"`, `category`, `cause: "refused_here"`
//! then `round`) on `session.read` display-fact rows. The tests replay each
//! sample through the readers prefrontal actually uses and pin the spellings
//! those readers accept, so a renamed member fails here instead of being
//! silently dropped or refused.

use cortexkit_role_llm_runner::read::HeadMeta;
use serde_json::{json, Value};

macro_rules! vector {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/broca-head-fallback-v1/",
            $name
        ))
    };
}

const HEAD_IDLE: &[u8] = vector!("session-head-idle.json");
const HEAD_PASSED: &[u8] = vector!("session-head-idle-passed.json");
const HEAD_USED_UP: &[u8] = vector!("session-head-used-up.json");
const READ_FACTS: &[u8] = vector!("session-read-display-facts.json");

/// The unwrapped `result` of an enveloped `{"result": ...}` capture, read
/// through the role crate's own envelope reader: the first gate every runner
/// reply passes before its op-specific decoder runs.
fn result(bytes: &[u8]) -> Value {
    cortexkit_role_llm_runner::wire::read_reply(bytes).unwrap()
}

#[test]
fn broca_head_fallback_pinned_checksums() {
    let files = [
        ("session-head-idle.json", HEAD_IDLE),
        ("session-head-idle-passed.json", HEAD_PASSED),
        ("session-head-used-up.json", HEAD_USED_UP),
        ("session-read-display-facts.json", READ_FACTS),
    ];
    let manifest = std::str::from_utf8(vector!("SHA256SUMS")).unwrap();
    assert_eq!(manifest.lines().count(), files.len());
    for line in manifest.lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = files
            .iter()
            .find(|(file, _)| *file == name)
            .unwrap_or_else(|| panic!("unexpected manifest entry {name}"))
            .1;
        assert_eq!(
            crate::persona::revision::sha256_hex_bytes(bytes),
            expected,
            "{name}"
        );
    }
    assert_eq!(
        crate::persona::revision::sha256_hex_bytes(vector!("SHA256SUMS")),
        "2e0f397723be7f4c3f41fa9cca743dc461681a2cd3d4185aca7efa2f6be865d9"
    );
}

#[test]
fn broca_head_fallback_every_head_decoder_accepts_the_new_member() {
    use crate::entorhinal_sessions::{broca_head_finished, session_released, BrocaSessionEndState};
    use crate::llm_runner_consumer::{decode_head_reply, parse_envelope};

    let samples = [
        ("session-head-idle.json", HEAD_IDLE, true, 2),
        ("session-head-idle-passed.json", HEAD_PASSED, false, 2),
        ("session-head-used-up.json", HEAD_USED_UP, false, 20),
    ];
    for (name, bytes, has_fallback, last_ordinal) in samples {
        // The consumer envelope reader agrees with the role crate's: the
        // sample is a well-formed single-`result` reply.
        let head: Value =
            parse_envelope("session.head", bytes).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(head, result(bytes), "{name}");

        // The consumer's typed check behind `session_head` and the sidekick
        // lane fetch: it validates but keeps the whole answer, fallback included.
        let decoded =
            decode_head_reply(head.clone()).unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(decoded, head, "{name}");

        // The typed `HeadMeta` decode shared by the say reply-link stamp
        // (`say/`), the runner-head history read (`runner_head_runtime.rs`)
        // and the residence flip (`residence_flip.rs`): the new member is
        // additive on the wire, so history identity reads unchanged.
        let typed: HeadMeta = serde_json::from_value(head.clone())
            .unwrap_or_else(|error| panic!("{name}: decode {error}"));
        assert_eq!(typed.history_version, 1, "{name}");
        assert!(!typed.incarnation.is_empty(), "{name}");
        // The head-cut reader's field: every sample still starts the model's
        // view at ordinal 1.
        assert_eq!(typed.first_ordinal, Some(1), "{name}");
        assert_eq!(typed.last_ordinal, Some(last_ordinal), "{name}");

        // The say reply-link guard keys tags on history version plus
        // incarnation only, so all three samples stamp like any head without
        // the member; the fallback rides beside that identity.
        assert_eq!(head["history_version"], 1, "{name}");
        assert!(head["incarnation"].is_string(), "{name}");
        if has_fallback {
            assert_eq!(
                head["fallback"],
                json!({
                    "requested": "anthropic/claude-opus-5",
                    "answered": "anthropic/claude-opus-4-8",
                    "since_ms": 1800000000000u64,
                    "until": "idle",
                    "until_ms": 1800000300000u64,
                    "category": "cyber",
                    "remaining_replies": 9,
                }),
                "{name}"
            );
        } else {
            assert!(head.get("fallback").is_none(), "{name}");
        }

        // The entorhinal finished/release readers see completed runs through
        // the member; no sample is a release.
        assert_eq!(
            broca_head_finished(&head).unwrap(),
            BrocaSessionEndState::Finished,
            "{name}"
        );
        assert_eq!(session_released(&head), None, "{name}");

        // The sidekick lane completeness rule keys on the
        // (history_version, incarnation) pair the window carries: each head
        // serves a well-formed pair, so a window read from its own pages
        // still completes against it. (The idle-passed head is a different
        // session from the read capture, so its incarnation differs.)
        assert_eq!(head["history_version"], 1, "{name}");
        assert!(head["incarnation"].is_string(), "{name}");
        assert_eq!(
            result(READ_FACTS)["history_version"],
            1,
            "read capture carries the same pair shape"
        );
        assert!(
            result(READ_FACTS)["incarnation"].is_string(),
            "read capture carries the same pair shape"
        );
    }
}

#[test]
fn broca_head_fallback_read_facts_decode_and_project_unchanged() {
    use crate::llm_runner_consumer::service_items::{runner_tool_outcomes, runner_transcript_page};
    use crate::llm_runner_consumer::{
        decode_read_page, read_page_from_wire_value, read_snapshot_from_page,
    };

    // The envelope unwraps, then the production `session.read` reader admits
    // the page: the per-message `model_fallback` facts are known members of
    // the role crate's `ReadMessage`, not unknown fields.
    let wire = result(READ_FACTS);
    let page = decode_read_page(wire.clone())
        .unwrap_or_else(|error| panic!("session.read display facts refused: {error}"));
    assert_eq!(page.messages.len(), 4);
    let ordinals: Vec<u64> = page.messages.iter().map(|entry| entry.ordinal).collect();
    assert_eq!(ordinals, vec![1, 2, 3, 4]);

    // The fallback facts ride only the assistant entries, with the refusal
    // cause on the entry placed here and the round cause on the later one.
    // This is the role crate's typed `ReadPage` decode, the same admission
    // `decode_read_page` runs first: `ModelFallback` deserializes through a
    // validating wire type, so an unknown `by` or `cause` spelling is refused
    // here, and `check_model_fallback` re-validates each fact found.
    let typed: cortexkit_role_llm_runner::read::ReadPage = serde_json::from_value(wire.clone())
        .unwrap_or_else(|error| panic!("typed read page refused: {error}"));
    for (ordinal, cause) in [(2, "refused_here"), (4, "round")] {
        let entry = typed
            .messages
            .iter()
            .find(|entry| entry.ordinal == ordinal)
            .unwrap();
        let fallback = entry
            .model_fallback
            .as_ref()
            .unwrap_or_else(|| panic!("ordinal {ordinal} carries no model_fallback"));
        assert_eq!(fallback.requested, "anthropic/claude-opus-5");
        assert_eq!(fallback.answered, "anthropic/claude-opus-4-8");
        assert_eq!(fallback.by.as_deref(), Some("client"));
        assert_eq!(fallback.category.as_deref(), Some("cyber"));
        assert_eq!(fallback.cause.as_deref(), Some(cause));
        entry
            .check_model_fallback("assistant")
            .unwrap_or_else(|reason| panic!("ordinal {ordinal}: {reason}"));
    }
    for ordinal in [1, 3] {
        let entry = typed
            .messages
            .iter()
            .find(|entry| entry.ordinal == ordinal)
            .unwrap();
        assert!(
            entry.model_fallback.is_none(),
            "user ordinal {ordinal} must not carry a fallback"
        );
    }

    // The canonical snapshot behind the worker liveness reads, the run
    // watchdog's projection and the sidekick worker-progress read keeps the
    // bodies; the entry-level fact never leaks into message text.
    let snapshot = read_snapshot_from_page(
        read_page_from_wire_value(wire)
            .unwrap_or_else(|error| panic!("wire page refused: {error}")),
    );
    assert_eq!(snapshot.messages.len(), 4);
    for message in &snapshot.messages {
        for part in &message.parts {
            if let prefrontal_core::manager::canonical::CanonicalPart::Text { text } = part {
                assert!(
                    !text.contains("model_fallback"),
                    "metadata leaked into canonical text"
                );
            }
        }
    }
    let texts: Vec<&str> = snapshot
        .messages
        .iter()
        .flat_map(|message| message.parts.iter())
        .filter_map(|part| match part {
            prefrontal_core::manager::canonical::CanonicalPart::Text { text } => {
                Some(text.as_str())
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        texts,
        vec!["hello", "Synthetic answer.", "hello", "Synthetic answer."]
    );

    // The display projection behind transcript reads renders both assistant
    // rows; with no tool calls on the page the watchdog's pairing projection
    // stays empty, as before.
    let display = runner_transcript_page(
        read_page_from_wire_value(result(READ_FACTS))
            .unwrap_or_else(|error| panic!("wire page refused: {error}")),
    );
    assert_eq!(display["messages"].as_array().unwrap().len(), 4);
    assert_eq!(display["messages"][1]["text"], json!("Synthetic answer."));
    assert_eq!(display["messages"][3]["text"], json!("Synthetic answer."));
    let outcomes = runner_tool_outcomes(
        &read_page_from_wire_value(result(READ_FACTS))
            .unwrap_or_else(|error| panic!("wire page refused: {error}"))
            .messages,
    );
    assert!(outcomes.is_empty());

    // The sidekick citation read keeps only answered successful tool calls:
    // a page with none yields no sources, fallback facts or not.
    let page = read_page_from_wire_value(result(READ_FACTS)).unwrap();
    let sources = crate::sidekick::lanes::reads::from_transcript(
        std::path::Path::new("/nonexistent-head-fallback"),
        &page,
    );
    assert!(sources.is_empty());
}
