//! Thalamus `on_next_view` captures (`test-vectors/thalamus-on-next-view-v1`).
//! One `role.describe` and one `session.baseline` per host (OpenCode 2, Pi,
//! Claude Code), plus the `plan_applied` notice Thalamus emits when a pending
//! plan lands mid-run. The tests replay each sample through the reader
//! prefrontal actually uses for it and pin the rung spelling the next-view
//! policy check compares against.

use super::super::runner_applied_generation;
use crate::fetch_plan::admission::{
    applied_refresh_baseline, baseline_from_baseline_reply, describe_advertises_plans,
    BaselineAnswer,
};
use crate::persona::revision::sha256_hex_bytes;
use cortexkit_role_llm_runner::describe::{check_describe, RoleDescribe};
use prefrontal_core_store::runner_head_typed::Baseline;
use serde_json::{json, Value};

macro_rules! vector {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/thalamus-on-next-view-v1/",
            $name
        ))
    };
}

const HOSTS: [&str; 3] = ["opencode2", "pi", "claude-code"];

const DESCRIBE_FILES: [&[u8]; 3] = [
    vector!("opencode2-role.describe.json"),
    vector!("pi-role.describe.json"),
    vector!("claude-code-role.describe.json"),
];

const BASELINE_FILES: [&[u8]; 3] = [
    vector!("opencode2-session.baseline.json"),
    vector!("pi-session.baseline.json"),
    vector!("claude-code-session.baseline.json"),
];

const PLAN_APPLIED: &[u8] = vector!("plan_applied.json");

fn value(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

/// The same rung lookup `runner_head_next_view::select_policy` runs: whether
/// the `rungs` member Thalamus wrote for `surface` names the next-view policy.
/// `select_policy` itself stays private to the refresh pass; the expected
/// spelling comes from the published `rungs::ON_NEXT_VIEW`, so a renamed rung would fail
/// here instead of silently falling back to `immediately`.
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

fn ready_baseline(host: &str, bytes: &[u8]) -> (Value, Baseline) {
    let reply = value(bytes);
    let baseline = match baseline_from_baseline_reply(&reply).unwrap() {
        BaselineAnswer::Ready(baseline) => baseline,
        BaselineAnswer::NotYet => panic!("{host}: the captured baseline is not ready"),
    };
    let typed: Baseline = serde_json::from_value(baseline.clone()).unwrap();
    (baseline, typed)
}

#[test]
fn thalamus_on_next_view_pinned_checksums() {
    let files = [
        ("claude-code-role.describe.json", DESCRIBE_FILES[2]),
        ("claude-code-session.baseline.json", BASELINE_FILES[2]),
        ("opencode2-role.describe.json", DESCRIBE_FILES[0]),
        ("opencode2-session.baseline.json", BASELINE_FILES[0]),
        ("pi-role.describe.json", DESCRIBE_FILES[1]),
        ("pi-session.baseline.json", BASELINE_FILES[1]),
        ("plan_applied.json", PLAN_APPLIED),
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
        "11cf0c582c0af11d26531264c114a9abbed01e103c98ed922b63bb4ccc3dfb8c"
    );
}

#[test]
fn thalamus_on_next_view_baselines_decode_and_name_the_rung_on_both_surfaces() {
    let mut ladders = Vec::new();
    for (host, bytes) in HOSTS.iter().zip(BASELINE_FILES) {
        let (baseline, typed) = ready_baseline(host, bytes);
        assert_eq!(typed.applied_generation, 0, "{host}");
        assert_eq!(typed.accepted_generation, Some(0), "{host}");
        assert!(baseline["composition_digest"].is_string(), "{host}");
        assert!(baseline["tool_names"].as_array().is_some(), "{host}");
        // These captures carry no `effective` block, so a refreshed plan can
        // only be verified against the live baseline, never refused from it.
        assert_eq!(applied_refresh_baseline(&baseline, 0), None, "{host}");
        for surface in ["tools", "system_text"] {
            assert!(
                declares_next_view(&typed, surface),
                "{host}: prefrontal would fall back to immediately on {surface}"
            );
            ladders.push((host, surface, baseline["rungs"][surface].clone()));
        }
    }
    // Every host writes the same rung ladder on both surfaces.
    for (host, surface, ladder) in &ladders {
        assert_eq!(
            ladder,
            &json!([
                "on_prefix_rebuild",
                "on_system_rebuild",
                "on_history_rebuild",
                cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW,
                "immediately"
            ]),
            "{host} {surface}"
        );
    }
    // The check is sensitive to the rung, not just present: without it the
    // same reader reports the surface unsupported, which selects `immediately`.
    let (_, typed) = ready_baseline(HOSTS[0], BASELINE_FILES[0]);
    let mut without_rung = typed;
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
fn thalamus_on_next_view_mid_run_support_matches_the_captured_capabilities() {
    // OpenCode 2 and Claude Code advertise mid-run apply; Pi omits the member.
    // The rung check does not depend on it, so all three still select the
    // next-view policy when a touched surface names the rung.
    for (host, bytes) in HOSTS.iter().zip(BASELINE_FILES) {
        let (baseline, _) = ready_baseline(host, bytes);
        let mid_run = baseline
            .pointer("/session_capabilities/mid_run_apply")
            .and_then(Value::as_bool);
        let expected = if *host == "pi" { None } else { Some(true) };
        assert_eq!(mid_run, expected, "{host}");
    }
}

#[test]
fn thalamus_on_next_view_role_describes_decode_unchanged() {
    for (host, bytes) in HOSTS.iter().zip(DESCRIBE_FILES) {
        let describe = value(bytes);
        serde_json::from_value::<RoleDescribe>(describe.clone())
            .unwrap_or_else(|error| panic!("{host}: {error}"));
        assert!(
            check_describe(&describe).is_ok(),
            "{host}: contract check failed"
        );
        assert!(
            describe_advertises_plans(&describe),
            "{host}: plans admission must stay advertised"
        );
    }
}

#[test]
fn thalamus_on_next_view_plan_applied_records_the_generation_as_applied() {
    // Prefrontal has no event decoder for this notice: it learns that a
    // generation applied only from the observed baseline. The notice still
    // replays as open data (any reason string decodes), and its generation is
    // what the baseline observation then records.
    let notice = value(PLAN_APPLIED);
    assert_eq!(notice["event"], "plan_applied");
    let generation = notice["generation"].as_u64().unwrap();
    assert_eq!(generation, 1);
    assert_eq!(notice["reason"].as_str().unwrap(), "mid_run_next_view");
    assert_eq!(notice["restarted"], false);
    assert!(notice["run_id"].is_string());
    assert!(notice["step"].is_string());
    for (host, bytes) in HOSTS.iter().zip(BASELINE_FILES) {
        let (mut baseline, _) = ready_baseline(host, bytes);
        baseline["applied_generation"] = json!(generation);
        baseline["accepted_generation"] = json!(generation);
        let advanced: Baseline = serde_json::from_value(baseline.clone()).unwrap();
        assert_eq!(advanced.applied_generation, generation as i64, "{host}");
        assert_eq!(
            advanced.accepted_generation,
            Some(generation as i64),
            "{host}"
        );
        assert_eq!(
            runner_applied_generation(&json!({"baseline": baseline})),
            generation,
            "{host}"
        );
    }
}
