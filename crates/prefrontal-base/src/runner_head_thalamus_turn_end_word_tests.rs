//! Thalamus turn-end-word samples. Prefrontal does not read session.plan_view;
//! the role crate's PlanView decoder is checked instead.

use super::{json, plan, refresh, runner, session_change_samples, typed_state, ErrorBody};
use crate::persona::revision::sha256_hex_bytes;
use cortexkit_role_llm_runner::plan_view::PlanView;

macro_rules! vector {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/thalamus-reader-checks/turn-end-word-v1/",
            $name
        ))
    };
}

#[test]
fn thalamus_turn_end_word_pinned_checksums() {
    let files: &[(&str, &[u8])] = &[
        ("README.md", vector!("README.md")),
        (
            "admission-refusal-claude-code.json",
            vector!("admission-refusal-claude-code.json"),
        ),
        (
            "admission-refusal-opencode2.json",
            vector!("admission-refusal-opencode2.json"),
        ),
        (
            "admission-refusal-pi.json",
            vector!("admission-refusal-pi.json"),
        ),
        (
            "plan-view-applied-claude-code.json",
            vector!("plan-view-applied-claude-code.json"),
        ),
        (
            "plan-view-applied-opencode2.json",
            vector!("plan-view-applied-opencode2.json"),
        ),
        (
            "plan-view-applied-pi.json",
            vector!("plan-view-applied-pi.json"),
        ),
        (
            "plan-view-applied-word-pending-change-claude-code.json",
            vector!("plan-view-applied-word-pending-change-claude-code.json"),
        ),
        (
            "plan-view-applied-word-pending-change-opencode2.json",
            vector!("plan-view-applied-word-pending-change-opencode2.json"),
        ),
        (
            "plan-view-applied-word-pending-change-pi.json",
            vector!("plan-view-applied-word-pending-change-pi.json"),
        ),
        (
            "plan-view-pending-claude-code.json",
            vector!("plan-view-pending-claude-code.json"),
        ),
        (
            "plan-view-pending-opencode2.json",
            vector!("plan-view-pending-opencode2.json"),
        ),
        (
            "plan-view-pending-pi.json",
            vector!("plan-view-pending-pi.json"),
        ),
        (
            "role-describe-claude-code.json",
            vector!("role-describe-claude-code.json"),
        ),
        (
            "role-describe-opencode2.json",
            vector!("role-describe-opencode2.json"),
        ),
        ("role-describe-pi.json", vector!("role-describe-pi.json")),
    ];
    let manifest = std::str::from_utf8(vector!("SHA256SUMS")).unwrap();
    assert_eq!(manifest.lines().count(), files.len());
    for line in manifest.lines() {
        let (expected, name) = line.split_once("  ").unwrap();
        let bytes = files.iter().find(|(file, _)| *file == name).unwrap().1;
        assert_eq!(sha256_hex_bytes(bytes), expected, "{name}");
    }
    assert_eq!(
        sha256_hex_bytes(vector!("SHA256SUMS")),
        "b3a59077a072a18c054f03e2c972a8988135bf7ba9c791837d2ddaf595ea8212"
    );
}

#[test]
fn thalamus_turn_end_word_plan_views_decode() {
    for (name, pending, applied, changing) in [
        (
            "opencode2",
            &vector!("plan-view-pending-opencode2.json")[..],
            &vector!("plan-view-applied-opencode2.json")[..],
            &vector!("plan-view-applied-word-pending-change-opencode2.json")[..],
        ),
        (
            "pi",
            &vector!("plan-view-pending-pi.json")[..],
            &vector!("plan-view-applied-pi.json")[..],
            &vector!("plan-view-applied-word-pending-change-pi.json")[..],
        ),
        (
            "claude-code",
            &vector!("plan-view-pending-claude-code.json")[..],
            &vector!("plan-view-applied-claude-code.json")[..],
            &vector!("plan-view-applied-word-pending-change-claude-code.json")[..],
        ),
    ] {
        for (bytes, generation, pending_generation, word) in [
            (pending, 0, Some(1), None),
            (applied, 1, None, Some("sent")),
            (changing, 1, Some(2), Some("sent")),
        ] {
            let view: PlanView =
                serde_json::from_slice(bytes).unwrap_or_else(|e| panic!("{name}: {e}"));
            assert!(view.as_planned, "{name}");
            assert_eq!(view.generation, generation, "{name}");
            assert_eq!(
                view.pending.as_ref().map(|p| p.generation),
                pending_generation,
                "{name}"
            );
            assert_eq!(view.turn_end_word.as_deref(), word, "{name}");
        }
    }
}

#[tokio::test]
async fn thalamus_turn_end_word_admission_refusal_survives_refresh() {
    for (name, bytes) in [
        (
            "opencode2",
            &vector!("admission-refusal-opencode2.json")[..],
        ),
        ("pi", &vector!("admission-refusal-pi.json")[..]),
        (
            "claude-code",
            &vector!("admission-refusal-claude-code.json")[..],
        ),
    ] {
        let refused: ErrorBody = serde_json::from_slice(bytes).unwrap();
        let (store, binding) = super::setup();
        let baseline = session_change_samples::result(session_change_samples::BASELINES[1].1);
        let runner = runner(vec![Err(refused), Ok(baseline)]);
        let mut candidate = plan("new", &["a", "b"]);
        candidate["turn_end_word"] = json!("sent ");
        for now in [2, 3] {
            let error = refresh(&store, &binding, &runner, &candidate, None, false, now)
                .await
                .unwrap_err();
            assert_eq!(error.code, "invalid_params", "{name}");
            assert_eq!(
                error.detail.unwrap()["field"],
                "plan.turn_end_word",
                "{name}"
            );
            let state = typed_state(&store, "head");
            assert_eq!(state["outcome"], "refused", "{name}");
            assert_eq!(
                state["reply"]["detail"]["field"], "plan.turn_end_word",
                "{name}"
            );
        }
        assert_eq!(
            runner
                .calls
                .lock()
                .unwrap()
                .iter()
                .map(|(method, _)| method.as_str())
                .collect::<Vec<_>>(),
            ["session.refresh", "session.baseline"],
            "{name}"
        );
    }
}
