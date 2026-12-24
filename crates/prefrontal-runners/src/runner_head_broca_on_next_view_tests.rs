//! Broca Model Runner `on_next_view` captures (`test-vectors/broca-on-next-view-v1`).
//! One `session.refresh` acceptance with `pending.policy: "on_next_view"`, one
//! `session.plan_view` with it pending, `send.status` baselines before and
//! after the rung appears, and the stored `RefreshApplied` with
//! `reason: "next_view"`. The tests replay each sample through the reader
//! prefrontal actually uses for it and pin the rung spelling the next-view
//! policy check compares against.

use super::super::runner_applied_generation;
use super::super::{refresh_policy_request, refresh_request, validate_refresh_reply};
use crate::fetch_plan::admission::{applied_refresh_baseline, baseline_from_send_reply};
use crate::llm_runner_consumer::{decode_send_reply_envelope, LlmRunnerSendResponse};
use crate::persona::revision::sha256_hex_bytes;
use cortexkit_role_llm_runner::plan_view::PlanView;
use cortexkit_role_llm_runner::session_change::RefreshPolicyReply as PolicyReply;
use prefrontal_core_store::runner_head_typed::{Baseline, Policy};
use serde_json::{json, Value};

macro_rules! vector {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/broca-on-next-view-v1/",
            $name
        ))
    };
}

const REFRESH_ACCEPTED: &[u8] = vector!("session.refresh.accepted.json");
const PLAN_VIEW: &[u8] = vector!("session.plan_view.reply.json");
const STATUS_BEFORE: &[u8] = vector!("send.status.admitting.before.reply.json");
const STATUS_AFTER: &[u8] = vector!("send.status.admitting.after.reply.json");
const REFRESH_APPLIED: &[u8] = vector!("RefreshApplied.json");

/// The unwrapped `result` of an enveloped `{"result": ...}` capture, read
/// through the role crate's own envelope reader: the same unwrapping every
/// runner reply goes through before its op-specific decoder runs.
fn result(bytes: &[u8]) -> Value {
    cortexkit_role_llm_runner::wire::read_reply(bytes).unwrap()
}

fn value(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

/// The same per-surface rung lookup `runner_head_next_view::select_policy`
/// runs: whether the `rungs` member the runner wrote for `surface` names the
/// next-view policy. `select_policy` itself stays private to the refresh pass;
/// the expected spelling comes from the published `rungs::ON_NEXT_VIEW`, so a renamed
/// rung would fail here instead of silently falling back to `immediately`.
fn declares_next_view(baseline: &Baseline, surface: &str) -> bool {
    baseline
        .extensions
        .get("rungs")
        .and_then(|rungs| rungs[surface].as_array())
        .is_some_and(|rungs| {
            rungs
                .iter()
                .any(|rung| rung == cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW)
        })
}

/// The typed baseline behind a `send.status` capture: prefrontal's send
/// reader accepts the envelope, then `baseline_from_send_reply` lifts the
/// `baseline` member and the production `Baseline` decodes it.
fn status_baseline(name: &str, bytes: &[u8]) -> (Value, Baseline) {
    let reply = decode_send_reply_envelope("send.status", bytes)
        .unwrap_or_else(|error| panic!("{name}: prefrontal's send reader refuses it: {error}"));
    let finished = match &reply.response {
        LlmRunnerSendResponse::Finished { run_id, reason } => (run_id.clone(), reason.clone()),
        other => panic!("{name}: expected a finished send.status, got {other:?}"),
    };
    assert_eq!(finished.1, "completed", "{name}");
    assert!(finished.0.starts_with("run-"), "{name}");
    let raw = result(bytes);
    let baseline_value = baseline_from_send_reply(&raw)
        .unwrap_or_else(|| panic!("{name}: the send.status reply carries no baseline"));
    let typed: Baseline = serde_json::from_value(baseline_value.clone())
        .unwrap_or_else(|error| panic!("{name}: typed Baseline refuses it: {error}"));
    (baseline_value, typed)
}

#[test]
fn broca_on_next_view_pinned_checksums() {
    let files = [
        ("RefreshApplied.json", REFRESH_APPLIED),
        ("send.status.admitting.after.reply.json", STATUS_AFTER),
        ("send.status.admitting.before.reply.json", STATUS_BEFORE),
        ("session.plan_view.reply.json", PLAN_VIEW),
        ("session.refresh.accepted.json", REFRESH_ACCEPTED),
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
        assert_eq!(sha256_hex_bytes(bytes), expected, "{name}");
    }
    assert_eq!(
        sha256_hex_bytes(vector!("SHA256SUMS")),
        "6d575090c3657a4e6141209209200f66df246e1ea9bf599db3fc5be409a9a646"
    );
}

#[test]
fn broca_on_next_view_refresh_acceptance_matches_the_sent_generation_and_policy() {
    // Prefrontal sent generation 1 with the next-view policy; the runner
    // accepted exactly that pair. `validate_refresh_reply` is the production
    // `session.refresh` reader: it decodes the reply as a `RefreshReply` and
    // refuses an answer for another generation or policy.
    let inner = result(REFRESH_ACCEPTED);
    assert_eq!(inner["accepted_generation"], 1);
    assert_eq!(inner["pending"]["generation"], 1);
    assert_eq!(
        inner["pending"]["policy"],
        cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW
    );
    let request = refresh_request(
        serde_json::Map::new(),
        cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW,
        1,
    );
    validate_refresh_reply(&request, Ok(inner.clone())).unwrap_or_else(|error| {
        panic!("session.refresh acceptance should match generation 1 on_next_view: {error:?}")
    });
    // The next-view pass promotes through `session.refresh_policy` with the
    // same generation and policy pair. Its reader keeps only `pending`, so the
    // acceptance also matches that request: this is the `send_policy` check in
    // `runner_head_next_view.rs` (pending generation and policy equal the sent
    // ones) replayed against the captured acceptance.
    let policy_request = refresh_policy_request(
        1,
        cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW,
        format!(
            "head-refresh-next-view:1:{}",
            cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW
        )
        .into(),
    );
    let answer: PolicyReply = serde_json::from_value(inner.clone()).unwrap_or_else(|error| {
        panic!("the acceptance should decode as a refresh-policy answer: {error}")
    });
    assert_eq!(answer.pending.generation, policy_request.generation);
    assert_eq!(answer.pending.policy, policy_request.policy);
    // Negative control: the same reader refuses an answer for another change,
    // so the test would fail if the decoder ignored generation or policy.
    let wrong_generation = refresh_request(
        serde_json::Map::new(),
        cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW,
        2,
    );
    assert!(
        validate_refresh_reply(&wrong_generation, Ok(inner.clone())).is_err(),
        "generation 2 must not match the generation-1 acceptance"
    );
    let wrong_policy = refresh_request(serde_json::Map::new(), Policy::Immediately.as_str(), 1);
    assert!(
        validate_refresh_reply(&wrong_policy, Ok(inner)).is_err(),
        "immediately must not match the on_next_view acceptance"
    );
}

#[test]
fn broca_on_next_view_baselines_decode_and_name_the_rung_only_after() {
    for (name, bytes) in [("before", STATUS_BEFORE), ("after", STATUS_AFTER)] {
        let (baseline, typed) = status_baseline(name, bytes);
        assert_eq!(typed.applied_generation, 0, "{name}");
        assert_eq!(typed.accepted_generation, Some(0), "{name}");
        assert!(baseline["composition_digest"].is_string(), "{name}");
        assert!(baseline["tool_names"].as_array().is_some(), "{name}");
        // These captures carry no `effective` block, so a refreshed plan can
        // only be verified against the live baseline, never refused from it.
        assert_eq!(applied_refresh_baseline(&baseline, 0), None, "{name}");
        // Prefrontal learns application from the observed baseline only: both
        // captures still show nothing applied.
        assert_eq!(runner_applied_generation(&json!({"baseline": baseline})), 0);
    }
    let (_, before) = status_baseline("before", STATUS_BEFORE);
    for surface in ["tools", "system_text"] {
        assert!(
            !declares_next_view(&before, surface),
            "before: prefrontal would fall back to immediately on {surface}"
        );
    }
    let (_, after) = status_baseline("after", STATUS_AFTER);
    for surface in ["tools", "system_text"] {
        assert!(
            declares_next_view(&after, surface),
            "after: prefrontal would fall back to immediately on {surface}"
        );
    }
    // Before names only the older rungs; after inserts `on_next_view` between
    // them and `immediately` on both surfaces. That is the ladder
    // `select_policy` compares against: before selects `immediately`, after
    // can select `on_next_view` once the touched surfaces all declare it.
    let (_, before) = status_baseline("before", STATUS_BEFORE);
    let (_, after) = status_baseline("after", STATUS_AFTER);
    for surface in ["tools", "system_text"] {
        assert_eq!(
            before.extensions["rungs"][surface],
            json!(["on_prefix_rebuild", "immediately"]),
            "{surface}"
        );
        assert_eq!(
            after.extensions["rungs"][surface],
            json!([
                "on_prefix_rebuild",
                cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW,
                "immediately"
            ]),
            "{surface}"
        );
    }
    // The check is sensitive to the rung, not just present: without it the
    // same reader reports the surface unsupported, which selects `immediately`.
    let mut without_rung = after;
    for surface in ["tools", "system_text"] {
        let list = without_rung.extensions.get_mut("rungs").unwrap()[surface]
            .as_array_mut()
            .unwrap();
        list.retain(|rung| rung != cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW);
        assert!(
            !declares_next_view(&without_rung, surface),
            "{surface} without the rung must read as unsupported"
        );
    }
}

#[test]
fn broca_on_next_view_plan_view_is_not_read_by_prefrontal() {
    // No production code in prefrontal reads `session.plan_view`: it is pinned
    // here as open data, not through a reader. The capture still decodes as
    // the role crate's closed `PlanView`, so a future reader would start from
    // a well-formed sample.
    let inner = result(PLAN_VIEW);
    let view: PlanView = serde_json::from_value(inner.clone())
        .unwrap_or_else(|error| panic!("session.plan_view should decode: {error}"));
    assert_eq!(view.generation, 0);
    assert_eq!(inner["pending"]["generation"], 1);
    assert_eq!(inner["system"]["text"], "original system");
    assert!(inner["tools"].as_array().is_some());
    assert_eq!(inner["as_planned"], true);
    assert_eq!(view.as_planned, true);
}

#[test]
fn broca_on_next_view_refresh_applied_is_not_read_by_prefrontal() {
    // Prefrontal has no event decoder for this stored record: it learns that a
    // generation applied only from the observed baseline (`applied_generation`
    // in `session.baseline` or the admitting send's `baseline`). The record
    // still replays as open data (any reason string decodes), and both baselines
    // above show the generation not yet applied. No decoder is added.
    let record = value(REFRESH_APPLIED);
    assert_eq!(record["generation"], 1);
    assert_eq!(record["applied_by"], "fold");
    assert_eq!(record["reason"], "next_view");
    assert!(record["manifest_digest"].is_string());
    assert!(record["composition_digest"].is_string());
    for (name, bytes) in [("before", STATUS_BEFORE), ("after", STATUS_AFTER)] {
        let (baseline, _) = status_baseline(name, bytes);
        assert_eq!(
            runner_applied_generation(&json!({"baseline": baseline})),
            0,
            "{name}: the stored application is not observed through the baseline"
        );
    }
}
