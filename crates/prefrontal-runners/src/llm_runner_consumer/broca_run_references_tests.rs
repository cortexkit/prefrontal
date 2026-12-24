//! Reader check for Model Runner (BROCA) `broca-run-references-v1` samples.
//!
//! The samples record one lifecycle outbox body pair (`run.started.v1` /
//! `run.ended.v1`), the stored `model_attempt` fact bodies, and the whole-chat
//! `session.read` reply with `include_display_facts: true` for seven cases.
//! New additive members under check: `session`, `start_mid` and `system_mid`
//! on `run.started.v1` (absent members are left out, never `null`; an
//! over-long name leaves `session` out while the mids stay), and `reply_mid`
//! on the served `model_attempt` fact of a step. `run.ended.v1` is unchanged.
//!
//! What this pins down, per file kind:
//! - `session.read.reply.json`: the real consumer projection
//!   ([`decode_read_page`], the typed [`LlmRunnerReadEnvelope`] decode, and
//!   the snapshot decode liveness reads through) must accept every reply,
//!   with message identities matching the sibling lifecycle bodies.
//! - `run.started.v1` / `run.ended.v1`: prefrontal has no serde decoder for
//!   these bodies on purpose; the bus reader ([`decode_notice`]) is
//!   header-only. The test derives each message's bus headers and id from
//!   the body the way Broca's publisher builds them and passes them through
//!   that real decoder, so added body members cannot break the run waiters.
//! - `model_attempt` facts: no prefrontal serde struct claims these export
//!   bodies either; the cost path reads usage field-by-field
//!   ([`broca_usage_from_value`]) and generation rows as plain JSON. The test
//!   replays the embedded usage shapes through those readers and ties every
//!   `reply_mid` to a displayed message.
//! None of the decoders above uses `deny_unknown_fields` (or an equivalent
//! strict mode); the role crate keeps strictness on request types only.

use super::*;
use std::path::PathBuf;

const CASES: [&str; 7] = [
    "head-tool",
    "retry",
    "summary-first",
    "summary-next",
    "no-reply",
    "idle-steer",
    "long-session",
];

/// Messages per case in `*.session.read.reply.json`, in ordinal order.
const MESSAGE_COUNTS: [usize; 7] = [4, 2, 3, 5, 1, 2, 2];

fn vectors_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/broca-run-references-v1")
}

fn case_bytes(case: &str, suffix: &str) -> Vec<u8> {
    let path = vectors_dir().join(format!("{case}.{suffix}"));
    std::fs::read(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

fn started(case: &str) -> Value {
    serde_json::from_slice(&case_bytes(case, "run.started.v1.json")).unwrap()
}

fn ended(case: &str) -> Value {
    serde_json::from_slice(&case_bytes(case, "run.ended.v1.json")).unwrap()
}

fn attempts(case: &str) -> Vec<Value> {
    let raw = case_bytes(case, "model_attempt.jsonl");
    let text = String::from_utf8(raw).unwrap();
    text.lines()
        .filter(|line| !line.trim().is_empty())
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

fn read_result(case: &str) -> Value {
    let bytes = case_bytes(case, "session.read.reply.json");
    let wire: Value = parse_envelope(OP_SESSION_READ, &bytes).unwrap();
    assert!(
        wire["messages"].is_array(),
        "{case}: session.read reply carries no message page"
    );
    wire
}

#[test]
fn broca_run_references_pinned_samples_match_their_manifest() {
    use sha2::{Digest, Sha256};

    let folder = vectors_dir();
    let manifest = std::fs::read_to_string(folder.join("SHA256SUMS")).unwrap();
    // Twenty-eight sample files plus the README the manifest also pins.
    assert_eq!(manifest.lines().count(), 29, "unexpected sample set");
    for line in manifest.lines() {
        let (digest, name) = line.split_once("  ").unwrap();
        assert_eq!(
            format!(
                "{:x}",
                Sha256::digest(std::fs::read(folder.join(name)).unwrap())
            ),
            digest,
            "{name}"
        );
    }
    for case in CASES {
        for suffix in [
            "run.started.v1.json",
            "run.ended.v1.json",
            "model_attempt.jsonl",
            "session.read.reply.json",
        ] {
            assert!(
                folder.join(format!("{case}.{suffix}")).exists(),
                "{case}.{suffix}"
            );
        }
    }
}
#[test]
fn broca_run_references_session_read_replies_decode() {
    for (case, expected_messages) in CASES.into_iter().zip(MESSAGE_COUNTS) {
        let wire = read_result(case);
        let rows = wire["messages"].as_array().unwrap();

        // The typed inline-body projection and the contract projection both
        // accept the reply; the reply-side contract is lenient by design.
        let envelope: LlmRunnerReadEnvelope = serde_json::from_value(wire.clone())
            .unwrap_or_else(|error| panic!("{case}: typed session.read decode failed: {error}"));
        assert_eq!(envelope.messages.len(), expected_messages, "{case}");
        let page = decode_read_page(wire.clone())
            .unwrap_or_else(|error| panic!("{case}: page decode failed: {error}"));
        assert_eq!(page.messages.len(), expected_messages, "{case}");
        let snapshot = read_snapshot_from_wire_value(wire.clone())
            .unwrap_or_else(|error| panic!("{case}: snapshot decode failed: {error}"));
        assert_eq!(snapshot.messages.len(), expected_messages, "{case}");

        // The projection keeps wire order, ordinals and message ids.
        for (index, (message, row)) in page.messages.iter().zip(rows).enumerate() {
            assert_eq!(message.ordinal, (index + 1) as u64, "{case}");
            assert_eq!(
                message.mid.as_deref(),
                row["mid"].as_str(),
                "{case}: message {index}"
            );
        }

        // Liveness keys off the lineage state: the read names the run the
        // lifecycle bodies below describe.
        let run_id = started(case)["run_id"].as_str().unwrap().to_owned();
        assert_eq!(
            wire["lineage_state"]["last_run_id"].as_str(),
            Some(run_id.as_str()),
            "{case}: lineage run"
        );
        assert_eq!(
            serde_json::from_value::<LlmRunnerLineageState>(wire["lineage_state"].clone())
                .unwrap()
                .last_run_id
                .as_deref(),
            Some(run_id.as_str()),
            "{case}: lineage state decode"
        );

        // Every run reference names a displayed message: the start entry (and
        // the prior system entry when the run placed one first) plus each
        // served attempt's reply.
        let mids: Vec<&str> = rows
            .iter()
            .map(|row| row["mid"].as_str().unwrap())
            .collect();
        let body = started(case);
        for member in ["start_mid", "system_mid"] {
            if let Some(mid) = body[member].as_str() {
                assert!(mids.contains(&mid), "{case}: {member} {mid} not displayed");
            }
        }
        assert_eq!(
            body.get("system_mid").is_some(),
            case == "summary-first",
            "{case}: only a run that placed a system entry first names one"
        );
        for attempt in attempts(case) {
            if let Some(mid) = attempt["reply_mid"].as_str() {
                assert!(mids.contains(&mid), "{case}: reply {mid} not displayed");
            }
        }
    }
}

#[test]
fn broca_run_references_lifecycle_bodies_pass_the_bus_decoder() {
    use crate::bus::broca_run_events::{decode_notice, event_key, BrocaEvent, RunEventKind};
    use cortexkit_bus_naming::AccountNames;
    use cortexkit_bus_trait::{ContentDigest, Headers, Message};

    let account = AccountNames::derive("box_test").unwrap();
    // The epoch is transport state, not part of the pinned bodies; any
    // non-empty epoch exercises the header decoder the same way.
    let epoch = "broca-run-references";
    for case in CASES {
        for (file, kind, body) in [
            ("run.started.v1", RunEventKind::Started, started(case)),
            ("run.ended.v1", RunEventKind::Ended, ended(case)),
        ] {
            assert_eq!(body["v"], 1, "{case}.{file}");
            let run_id = body["run_id"].as_str().unwrap().to_owned();
            let seq = body["seq"].as_u64().unwrap();
            assert!(seq > 0, "{case}.{file}");
            // Added members stay additive: a long session name leaves
            // `session` out rather than sending it null.
            assert!(
                body.get("session").is_none_or(Value::is_string),
                "{case}.{file}: session must be a name or absent, never null"
            );
            let subject = account.event_subject("broca", kind.name(), 1).unwrap();
            let raw = serde_json::to_vec(&body).unwrap();
            let message = Message {
                id: event_key(epoch, &run_id, seq, &subject, None),
                digest: ContentDigest::of_bytes(&raw),
                headers: Headers::from([
                    ("kind".into(), kind.name().into()),
                    ("run_id".into(), run_id.clone()),
                    (
                        "session_ref".into(),
                        body["session_ref"].as_str().unwrap().into(),
                    ),
                    ("epoch".into(), epoch.into()),
                    ("seq".into(), seq.to_string()),
                ]),
                subject,
            };
            match decode_notice(&message, &account)
                .unwrap_or_else(|error| panic!("{case}.{file}: {error}"))
                .unwrap_or_else(|| panic!("{case}.{file}: bus reader ignored a known run event"))
            {
                BrocaEvent::Run(notice) => {
                    assert_eq!(notice.kind, kind, "{case}.{file}");
                    assert_eq!(notice.run_id, run_id, "{case}.{file}");
                    assert_eq!(
                        notice.session_ref,
                        body["session_ref"].as_str().unwrap(),
                        "{case}.{file}"
                    );
                    assert_eq!(notice.seq, seq, "{case}.{file}");
                }
                other => panic!("{case}.{file}: not a run event: {other:?}"),
            }
        }
        // `run.ended.v1` is unchanged by the release: terminal outcome only.
        // `run.ended.v1` carries only the terminal outcome, with the reply-less
        // with the reply-less run the single error.
        assert_eq!(
            ended(case)["terminal"].as_str(),
            Some(if case == "no-reply" {
                "error"
            } else {
                "completed"
            }),
            "{case}: terminal outcome"
        );
    }
}
#[test]
fn broca_run_references_model_attempts_link_replies_and_cost_readers() {
    use crate::llm_runner_consumer::routing_usage::broca_run_generation_facts;
    use prefrontal_core::manager::ManagerTaskRecord;

    let task = ManagerTaskRecord {
        background_task_id: "bg_broca_run_references".into(),
        model_json: Some(r#"{"providerID":"fake","modelID":"fake"}"#.into()),
        ..Default::default()
    };
    for case in CASES {
        let run_id = started(case)["run_id"].as_str().unwrap().to_owned();
        let facts = attempts(case);
        assert!(!facts.is_empty(), "{case}: at least one attempt fact");
        for fact in &facts {
            assert_eq!(fact["kind"], "model_attempt", "{case}");
            assert_eq!(fact["run_id"].as_str(), Some(run_id.as_str()), "{case}");
            // The fact names the chat's plain session name even when the
            // start body left `session` out for length.
            if case == "long-session" {
                assert!(started(case).get("session").is_none(), "{case}");
                assert!(
                    fact["session"]["session"]
                        .as_str()
                        .unwrap()
                        .starts_with("long-session-"),
                    "{case}: fact keeps the full session name"
                );
            } else {
                assert_eq!(
                    fact["session"]["session"].as_str(),
                    started(case)["session"].as_str(),
                    "{case}: fact session matches the start body"
                );
            }
            // Only a served attempt names its reply: the retry's failed first
            // attempt and the reply-less run name none.
            let served = fact["outcome"] == "complete";
            assert_eq!(
                fact.get("reply_mid").is_some(),
                served,
                "{case}: reply_mid on served attempts only: {fact}"
            );
            // The cost path reads usage field-by-field, never through a
            // strict struct: the empty per-model usage totals in these
            // facts measure nothing and must not fail that read.
            for entry in fact["usage_by_model"].as_array().into_iter().flatten() {
                assert!(
                    broca_usage_from_value(Some(&entry["usage"])).is_none(),
                    "{case}: empty model usage measures nothing"
                );
            }
            // No generation timing rows ship with the facts, so the speed
            // accounting the cost path derives from run results stays empty.
            assert!(
                broca_run_generation_facts(&task, &run_id, &Value::Null, 1_797_272_977_000)
                    .is_empty(),
                "{case}: no generation samples without generation rows"
            );
        }
        // The retry's first attempt failed before any reply; every other
        // fact in the set is a served step with exactly one reply each.
        let served = facts
            .iter()
            .filter(|fact| fact.get("reply_mid").is_some())
            .count();
        assert_eq!(
            served,
            facts.len() - usize::from(case == "retry" || case == "no-reply"),
            "{case}: served attempt count"
        );
    }
}

/// `reply_model` names the model that wrote a reply. Nothing here reads it, so a
/// page with it must give the same messages as the page without it.
#[test]
fn a_reply_that_names_its_model_reads_like_one_that_does_not() {
    let read = |name: &str| -> (Value, String) {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/broca-reply-model-v1")
            .join(name);
        let wire: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let page = decode_read_page(wire.clone()).unwrap();
        let snapshot = read_snapshot_from_wire_value(wire.clone()).unwrap();
        assert_eq!(page.messages.len(), 10);
        (wire, format!("{page:?}\n{snapshot:?}"))
    };
    let (with, read_with) = read("read-with-reply-model.json");
    let (_, read_without) = read("read-without-reply-model.json");
    let named = with["messages"].as_array().unwrap().iter();
    assert_eq!(
        named.filter(|row| row.get("reply_model").is_some()).count(),
        4
    );
    assert_eq!(read_with, read_without);
}
