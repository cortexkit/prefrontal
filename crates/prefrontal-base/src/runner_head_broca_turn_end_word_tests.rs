//! Model Runner (BROCA) `turn_end_word` samples
//! (`test-vectors/broca-reader-checks/turn-end-word-v1`): three real
//! `session.plan_view` replies (before the word, the word accepted but still
//! pending, the word applied at generation 1) and the `session.refresh`
//! refusal of a plan whose word is invalid.
//!
//! Prefrontal has no production reader for `session.plan_view`: it learns the
//! applied generation from the observed baseline (`session.baseline` or the
//! admitting send's `baseline`), never from the plan view. The views are
//! therefore checked through the role crate's closed `PlanView` decoder, the
//! one a future reader would use. The refusal is fed through the head refresh
//! pass, which is the production `session.refresh` reader.

use super::{
    accepted, applied_internal_only_fixture, baseline_reply, internal_only_composition, json,
    notes_runner, pending_changes, pending_plan_changes, plan, refresh, refresh_composed, runner,
    session_change_samples, typed_state, ErrorBody, Policy, Value,
};
use crate::persona::revision::sha256_hex_bytes;
use cortexkit_role_llm_runner::plan_view::PlanView;

macro_rules! vector {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/broca-reader-checks/turn-end-word-v1/",
            $name
        ))
    };
}

const BEFORE_WORD: &[u8] = vector!("session.plan_view.before_word.json");
const WORD_PENDING: &[u8] = vector!("session.plan_view.word_pending.json");
const WORD_APPLIED: &[u8] = vector!("session.plan_view.word_applied.json");
const REFRESH_INVALID: &[u8] = vector!("session.refresh.turn_end_word_invalid.json");

/// The `result` of an enveloped reply, read through the role crate's envelope
/// reader that every runner reply passes before its op-specific decoder.
fn result(bytes: &[u8]) -> Value {
    cortexkit_role_llm_runner::wire::read_reply(bytes).unwrap()
}

fn plan_view(name: &str, bytes: &[u8]) -> PlanView {
    serde_json::from_value(result(bytes))
        .unwrap_or_else(|error| panic!("{name}: PlanView refuses it: {error}"))
}

fn refusal() -> ErrorBody {
    serde_json::from_slice(REFRESH_INVALID).expect("the refusal decodes as an ErrorBody")
}

#[test]
fn broca_turn_end_word_pinned_checksums() {
    let files = [
        ("README.md", &vector!("README.md")[..]),
        ("session.plan_view.before_word.json", BEFORE_WORD),
        ("session.plan_view.word_applied.json", WORD_APPLIED),
        ("session.plan_view.word_pending.json", WORD_PENDING),
        (
            "session.refresh.turn_end_word_invalid.json",
            REFRESH_INVALID,
        ),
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
        "bf709e03f21ed20e0be2b52353bf79c43d0c0ccda538717ab4e82a40e1d9ee59"
    );
}

#[test]
fn broca_turn_end_word_plan_views_decode_with_the_word_only_once_applied() {
    let before = plan_view("before_word", BEFORE_WORD);
    assert_eq!(before.generation, 0);
    assert!(before.pending.is_none());
    assert_eq!(before.turn_end_word, None);

    // Accepted at generation 1 but not applied: the view still describes
    // generation 0 and does not serve the pending plan's word.
    let pending = plan_view("word_pending", WORD_PENDING);
    assert_eq!(pending.generation, 0);
    assert_eq!(pending.pending.as_ref().map(|p| p.generation), Some(1));
    assert_eq!(pending.turn_end_word, None);
    assert_eq!(pending.system, before.system);
    assert_eq!(pending.tools, before.tools);

    let applied = plan_view("word_applied", WORD_APPLIED);
    assert_eq!(applied.generation, 1);
    assert!(applied.pending.is_none());
    // The served word is the one head composition puts in the plan.
    assert_eq!(
        applied.turn_end_word.as_deref(),
        Some(crate::fetch_plan::plan::SAY_TURN_END_WORD)
    );
    assert_eq!(applied.system, before.system);
    assert_eq!(applied.tools, before.tools);
    for (name, view) in [
        ("before_word", &before),
        ("word_pending", &pending),
        ("word_applied", &applied),
    ] {
        assert!(view.as_planned, "{name}");
        assert_eq!(view.applied_at_ms, Some(1), "{name}");
        println!(
            "{name}: decoded OK; generation={} pending={:?} turn_end_word={:?}",
            view.generation,
            view.pending.as_ref().map(|p| p.generation),
            view.turn_end_word
        );
    }

    // The decoder checks the word rather than passing any string through: the
    // applied view with the refused spelling no longer decodes.
    let mut invalid = result(WORD_APPLIED);
    invalid["turn_end_word"] = json!("sent ");
    assert!(serde_json::from_value::<PlanView>(invalid).is_err());
}

#[tokio::test]
async fn broca_turn_end_word_refresh_refusal_is_kept_and_not_resent() {
    let refused = refusal();
    assert_eq!(refused.code, "invalid_params");
    assert_eq!(
        refused.detail.as_ref().unwrap()["field"],
        cortexkit_role_llm_runner::turn_end_word::PLAN_TURN_END_WORD_FIELD
    );

    let (store, binding) = super::setup();
    let baseline = session_change_samples::result(session_change_samples::BASELINES[1].1);
    // One refusal, then each later pass only reads the baseline.
    let runner = runner(vec![
        Err(refused.clone()),
        Ok(baseline.clone()),
        Ok(baseline),
    ]);
    let mut new = plan("new", &["a", "b"]);
    new["turn_end_word"] = json!("sent ");
    for now in [2, 3, 4] {
        let error = refresh(&store, &binding, &runner, &new, None, false, now)
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_params", "pass {now}");
        assert_eq!(
            error.detail.as_ref().unwrap()["field"],
            "plan.turn_end_word",
            "pass {now}"
        );
        // The head keeps the plan it had; the refused generation is recorded.
        assert_eq!(
            store.runner_head_binding("head").unwrap().unwrap().plan,
            binding.plan,
            "pass {now}"
        );
        let state = typed_state(&store, "head");
        assert_eq!(state["generation"], 1, "pass {now}");
        assert_eq!(state["outcome"], "refused", "pass {now}");
    }
    let state = typed_state(&store, "head");
    // A refused generation never counts as waiting to apply.
    assert_eq!(pending_plan_changes(&state), (0, None));
    // The stored refusal keeps the runner's field so it can name the plan member.
    assert_eq!(state["reply"]["detail"]["field"], "plan.turn_end_word");
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    assert_eq!(
        pending_changes(&store, &binding).await.unwrap()["pending"],
        false
    );
    assert_eq!(
        runner
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        ["session.refresh", "session.baseline", "session.baseline"]
    );
    assert_eq!(*runner.accepted_plans.lock().unwrap(), 0);
    println!(
        "session.refresh.turn_end_word_invalid.json: decoded OK; outcome={} generation={} reply={}",
        state["outcome"], state["generation"], state["reply"]
    );
}

#[tokio::test]
async fn broca_turn_end_word_only_refresh_refusal_falls_back_once_then_stays_refused() {
    // The realistic case: the head plan only gains the word. That change is
    // internal-only, so it is first sent to apply now; a refusal makes the
    // refresh pass resend the same generation once under the waiting policy,
    // and the runner refuses that send for the same field.
    let runner = notes_runner(vec![
        accepted(1, Policy::Immediately),
        baseline_reply(1, 1, None),
        Err(refusal()),
        Err(refusal()),
        baseline_reply(1, 1, None),
    ]);
    let (store, binding, applied, definitions) = applied_internal_only_fixture(&runner).await;
    let mut candidate = applied.clone();
    candidate["turn_end_word"] = json!("sent ");
    let composition = internal_only_composition(&candidate, "catalog-one", &definitions);
    for now in [3, 4] {
        let error = refresh_composed(&store, &binding, &runner, &composition, None, false, now)
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_params", "pass {now}");
        assert_eq!(
            error.detail.as_ref().unwrap()["field"],
            "plan.turn_end_word",
            "pass {now}"
        );
        let head = store.runner_head_binding("head").unwrap().unwrap();
        assert_eq!(head.plan, binding.plan, "pass {now}");
        let state = typed_state(&store, "head");
        assert_eq!(state["generation"], 2, "pass {now}");
        assert_eq!(state["outcome"], "refused", "pass {now}");
        assert_eq!(pending_plan_changes(&state), (0, None), "pass {now}");
        assert_eq!(
            pending_changes(&store, &head).await.unwrap()["pending"],
            false,
            "pass {now}"
        );
    }
    let calls = runner.runner.calls.lock().unwrap();
    let methods = calls
        .iter()
        .map(|(method, params)| {
            (
                method.as_str(),
                params["generation"].clone(),
                params["policy"].clone(),
            )
        })
        .collect::<Vec<_>>();
    println!("turn_end_word-only refusal calls: {methods:?}");
    let refreshes = calls
        .iter()
        .filter(|(method, _)| method == "session.refresh")
        .skip(1)
        .collect::<Vec<_>>();
    assert_eq!(refreshes.len(), 2);
    assert_eq!(refreshes[0].1["policy"], "immediately");
    assert_eq!(refreshes[1].1["policy"], "notes_until_rebuild");
    assert!(refreshes
        .iter()
        .all(|(_, params)| params["generation"] == 2));
    assert_eq!(calls.last().unwrap().0, "session.baseline");
}
