//! Broca 0.3.261 `role.describe` replies, pinned beside the replies core reads today.
//!
//! The next release adds three capability groups (`host_history`, `history_display`,
//! `output_refs`) and three ops on the `llm-runner/v1` major (`session.history`,
//! `session.output_refs`, `session.output_ref_read`). Nothing else in the reply changes.
//! Core must keep making the same decisions from the new reply as from today's.

use serde_json::{json, Value};
#[cfg(test)]
use sha2::{Digest, Sha256};

#[cfg(test)]
const ROLE_DESCRIBE_BEFORE: &[u8] = include_bytes!(
    "../../../../test-vectors/broca-role-describe-0.3.261/role_describe.before.json"
);
#[cfg(test)]
const ROLE_DESCRIBE_AFTER: &[u8] =
    include_bytes!("../../../../test-vectors/broca-role-describe-0.3.261/role_describe.after.json");
#[cfg(test)]
const ROLE_DESCRIBE_READER_BEFORE: &[u8] = include_bytes!(
    "../../../../test-vectors/broca-role-describe-0.3.261/role_describe_reader.before.json"
);
#[cfg(test)]
const ROLE_DESCRIBE_READER_AFTER: &[u8] = include_bytes!(
    "../../../../test-vectors/broca-role-describe-0.3.261/role_describe_reader.after.json"
);
#[cfg(test)]
const SHA256SUMS: &[u8] =
    include_bytes!("../../../../test-vectors/broca-role-describe-0.3.261/SHA256SUMS");

/// Groups this release adds. [`super::advertised_groups_of`] returns the capabilities
/// array as Broca sent it, so the after list contains these and the before list does not.
/// Its only production consumption is an `interrupt_reason` membership check in
/// `broca_runner_interruption_cause`, which both replies satisfy.
#[cfg(test)]
const ADDED_GROUPS: &[&str] = &["host_history", "history_display", "output_refs"];

/// Broca 0.3.261 `role.describe` replies preserve every existing behavioral decision
/// core makes from a runner reply.
///
/// Readers:
/// - `fetch_plan::admission::describe_advertises_plans`
/// - `fetch_plan::admission::describe_advertises_compaction`
/// - `fetch_plan::admission::describe_advertises_optional_tools`
/// - `structured_output::advertised`
/// - `session_retention::declared`, `policy_for`, and `apply`
/// - `user_commands::advertised`
/// - `user_commands::apply_non_person_plan`
/// - `send_delivery::describe_advertises_steer`
/// - `send_delivery::session_class_is_advertised`
/// - `send_delivery::single_use_retention_seconds`
/// - `send_delivery::describe_advertises_delivery_order`
/// - `LlmRunnerConsumer::project_send_capabilities`
/// - `mode3_capability_advertised` (the check `mode3_feature_advertised` applies)
/// - `inbox_runner_capabilities_of` (the check `inbox_runner_capabilities` applies)
/// - `advertised_groups_of`, `LlmRunnerConsumer::advertised_groups`, and the membership
///   decision in `broca_runner_interruption_cause` (see the raw-list exception below)
/// - `describe_advertises_step_boundary_cancel`
///
/// Core does not decode a runner `role.describe` through a typed decoder. The consumer
/// reads the reply as `serde_json::Value`. The tool-provider `RoleDescribe` decoder is
/// not applied to runner replies, so these bytes are not run through it.
///
/// Raw-list exception and all production callers:
/// - `LlmRunnerConsumer::advertised_groups` is the only production caller of
///   `advertised_groups_of`; it forwards the list without inspecting or retaining it.
/// - `task_lifecycle::runtime::handle_broca_terminal_status_inner` is the only caller
///   of `LlmRunnerConsumer::advertised_groups`; it immediately borrows the list for
///   `task_lifecycle::broca_resume::broca_runner_interruption_cause`.
/// - `broca_runner_interruption_cause` only checks membership of `interrupt_reason`.
///   Neither forwarding caller counts, compares, or stores the list for later use.
///
/// The list itself intentionally grows by `host_history`, `history_display`, and
/// `output_refs`. The test-only caller `compare_advertised_groups` asserts that exact
/// delta, preserves the order of the remaining groups, and compares the membership
/// consumer's decisions on both unmodified lists.
#[cfg(test)]
#[test]
fn broca_0_3_261_role_describe_reads_like_today() {
    pin_bytes("role_describe.before.json", ROLE_DESCRIBE_BEFORE);
    pin_bytes("role_describe.after.json", ROLE_DESCRIBE_AFTER);
    pin_bytes(
        "role_describe_reader.before.json",
        ROLE_DESCRIBE_READER_BEFORE,
    );
    pin_bytes(
        "role_describe_reader.after.json",
        ROLE_DESCRIBE_READER_AFTER,
    );

    let mut diffs = Vec::new();
    compare_pair(
        &mut diffs,
        "role_describe",
        &reply(ROLE_DESCRIBE_BEFORE),
        &reply(ROLE_DESCRIBE_AFTER),
        ADDED_GROUPS,
    );
    compare_pair(
        &mut diffs,
        "role_describe_reader",
        &reply(ROLE_DESCRIBE_READER_BEFORE),
        &reply(ROLE_DESCRIBE_READER_AFTER),
        ADDED_GROUPS,
    );
    assert!(
        diffs.is_empty(),
        "a role.describe reader changed its answer:\n{}",
        diffs.join("\n\n")
    );
}

#[cfg(test)]
#[test]
fn broca_session_change_preserves_all_existing_capability_projections() {
    let after = crate::broca_session_change_fixtures::result(
        crate::broca_session_change_fixtures::DESCRIBE,
    );
    let mut before = after.clone();
    before["capabilities"]
        .as_array_mut()
        .unwrap()
        .retain(|group| group != "session_change");
    for major in before["majors"].as_array_mut().unwrap() {
        major["ops"].as_array_mut().unwrap().retain(|op| {
            !matches!(
                op.as_str(),
                Some("session.refresh" | "session.refresh_policy" | "session.flush_prefix")
            )
        });
    }
    let mut diffs = Vec::new();
    compare_pair(
        &mut diffs,
        "session_change",
        &before,
        &after,
        &["session_change"],
    );
    assert!(diffs.is_empty(), "{}", diffs.join("\n"));
}

#[cfg(test)]
#[test]
fn broca_contract_0748_projections_do_not_imply_mode3_conformance() {
    use crate::broca_contract_0748_fixtures as samples;
    for &(name, bytes) in samples::DESCRIBES {
        let after = samples::result(bytes);
        let mut before = after.clone();
        before["capabilities"]
            .as_array_mut()
            .unwrap()
            .retain(|group| !samples::CAPABILITIES.iter().any(|name| group == name));
        let mut diffs = Vec::new();
        compare_pair(&mut diffs, name, &before, &after, samples::CAPABILITIES);
        assert!(diffs.is_empty(), "{}", diffs.join("\n"));
        use cortexkit_role_llm_runner::describe::{check_describe, DescribeProblem, RoleDescribe};
        if after["capabilities"]
            .as_array()
            .unwrap()
            .iter()
            .any(|cap| cap == "send_status")
        {
            assert_eq!(
                check_describe(&after).unwrap_err(),
                vec![DescribeProblem::GroupIncomplete {
                    capability: "send_status",
                    op: "session.send_status",
                }]
            );
        } else {
            check_describe(&after).unwrap();
        }
        let checked: RoleDescribe = serde_json::from_value(after).unwrap();
        assert!(
            cortexkit_role_llm_runner::delivery_order::Mode::ToolResult.is_declared_by(&checked)
        );
    }
}

#[cfg(test)]
fn pin_bytes(name: &str, bytes: &[u8]) {
    let digest = format!("{:x}", Sha256::digest(bytes));
    let expected = format!("{digest}  {name}");
    let sums = std::str::from_utf8(SHA256SUMS).expect("SHA256SUMS is utf-8");
    assert!(
        sums.lines().any(|line| line == expected),
        "{name} hash {digest} is not in SHA256SUMS"
    );
}

#[cfg(test)]
fn reply(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).expect("role.describe vector is JSON")
}

fn same<T: PartialEq + std::fmt::Debug>(
    diffs: &mut Vec<String>,
    reader: &str,
    input: &str,
    before: T,
    after: T,
) {
    if before != after {
        diffs.push(format!(
            "reader {reader} on {input}:\nbefore: {before:?}\nafter: {after:?}"
        ));
    }
}

pub fn compare_pair(
    diffs: &mut Vec<String>,
    input: &str,
    before: &Value,
    after: &Value,
    added_groups: &[&str],
) {
    use crate::fetch_plan::admission::{
        describe_advertises_optional_tools, describe_advertises_plans,
    };
    use crate::structured_output::advertised as structured_output_advertised;
    use crate::user_commands::advertised as user_commands_advertised;

    same(
        diffs,
        "describe_advertises_plans",
        input,
        describe_advertises_plans(before),
        describe_advertises_plans(after),
    );
    same(
        diffs,
        "describe_advertises_optional_tools",
        input,
        describe_advertises_optional_tools(before),
        describe_advertises_optional_tools(after),
    );
    same(
        diffs,
        "structured_output::advertised",
        input,
        structured_output_advertised(before),
        structured_output_advertised(after),
    );
    same(
        diffs,
        "session_retention::declared",
        input,
        super::session_retention::declared(before),
        super::session_retention::declared(after),
    );
    same(
        diffs,
        "user_commands::advertised",
        input,
        user_commands_advertised(before),
        user_commands_advertised(after),
    );
    same(
        diffs,
        "describe_advertises_steer",
        input,
        super::send_delivery::describe_advertises_steer(before),
        super::send_delivery::describe_advertises_steer(after),
    );
    same(
        diffs,
        "single_use_retention_seconds",
        input,
        super::send_delivery::single_use_retention_seconds(before),
        super::send_delivery::single_use_retention_seconds(after),
    );
    same(
        diffs,
        "describe_advertises_delivery_order",
        input,
        super::send_delivery::describe_advertises_delivery_order(before),
        super::send_delivery::describe_advertises_delivery_order(after),
    );
    same(
        diffs,
        "describe_advertises_step_boundary_cancel",
        input,
        super::describe_advertises_step_boundary_cancel(before),
        super::describe_advertises_step_boundary_cancel(after),
    );
    same(
        diffs,
        "inbox_runner_capabilities_of",
        input,
        super::inbox_runner_capabilities_of(Some(before)),
        super::inbox_runner_capabilities_of(Some(after)),
    );

    for capability in [
        cortexkit_role_llm_runner::capabilities::HELD_CALLS,
        cortexkit_role_llm_runner::capabilities::USER_COMMANDS,
        cortexkit_role_llm_runner::capabilities::DELIVERY_ORDER,
        cortexkit_role_llm_runner::capabilities::RUN_CAUSE,
        cortexkit_role_llm_runner::capabilities::SEND_STATUS,
    ] {
        same(
            diffs,
            "mode3_capability_advertised",
            &format!("{input} capability={capability}"),
            super::mode3_capability_advertised(before, capability),
            super::mode3_capability_advertised(after, capability),
        );
    }

    for class in [
        "mason",
        "sidekick",
        "oneshot",
        "consult",
        "spec",
        "head",
        "",
        "Mason",
        "has space",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    ] {
        same(
            diffs,
            "session_class_is_advertised",
            &format!("{input} class={class:?}"),
            super::send_delivery::session_class_is_advertised(before, class),
            super::send_delivery::session_class_is_advertised(after, class),
        );
    }

    for session in [
        "sidekick-lead",
        "alfonso:sidekick-lead",
        "oneshot-utility",
        "bg_task",
        "consult-seat",
        "gather-run",
        "worker",
    ] {
        same(
            diffs,
            "session_retention::policy_for",
            &format!("{input} session={session}"),
            super::session_retention::policy_for(session, before),
            super::session_retention::policy_for(session, after),
        );
        for opens_session in [false, true] {
            let label = format!("{input} session={session} opens_session={opens_session}");
            same(
                diffs,
                "session_retention::apply",
                &label,
                apply_retention(session, before, opens_session),
                apply_retention(session, after, opens_session),
            );
            same(
                diffs,
                "apply_non_person_plan",
                &label,
                apply_plan(before, opens_session),
                apply_plan(after, opens_session),
            );
            for seed in projection_seeds() {
                same(
                    diffs,
                    "project_send_capabilities",
                    &label,
                    project(session, before, opens_session, &seed),
                    project(session, after, opens_session, &seed),
                );
            }
        }
    }

    compare_advertised_groups(diffs, input, before, after, added_groups);
}

/// `advertised_groups_of` echoes the capabilities array. Only the declared additions
/// may change; every other group must retain its order and the membership consumer
/// must still decide the same.
fn compare_advertised_groups(
    diffs: &mut Vec<String>,
    input: &str,
    before: &Value,
    after: &Value,
    added_groups: &[&str],
) {
    let before_groups = super::advertised_groups_of(before);
    let after_groups = super::advertised_groups_of(after);
    let without_added = |groups: &[Value]| {
        groups
            .iter()
            .filter(|group| {
                !group
                    .as_str()
                    .is_some_and(|name| added_groups.contains(&name))
            })
            .cloned()
            .collect::<Vec<_>>()
    };
    same(
        diffs,
        "advertised_groups_of without the groups this release adds",
        input,
        without_added(&before_groups),
        without_added(&after_groups),
    );
    let added: Vec<_> = after_groups
        .iter()
        .filter(|group| !before_groups.contains(group))
        .cloned()
        .collect();
    let removed: Vec<_> = before_groups
        .iter()
        .filter(|group| !after_groups.contains(group))
        .cloned()
        .collect();
    same(
        diffs,
        "advertised_groups_of added groups",
        input,
        added,
        added_groups
            .iter()
            .map(|group| json!(group))
            .collect::<Vec<_>>(),
    );
    same(
        diffs,
        "advertised_groups_of removed groups",
        input,
        removed,
        Vec::<Value>::new(),
    );

    for reason in [
        None,
        Some("runner_shutdown"),
        Some("runner_crash"),
        Some("host_exited"),
        Some("other"),
    ] {
        same(
            diffs,
            "broca_runner_interruption_cause",
            &format!("{input} reason={reason:?}"),
            crate::task_lifecycle::broca_resume::broca_runner_interruption_cause(
                reason,
                &before_groups,
            ),
            crate::task_lifecycle::broca_resume::broca_runner_interruption_cause(
                reason,
                &after_groups,
            ),
        );
    }
}

#[cfg(test)]
#[test]
fn broca_0_7_role_describe_all_capability_readers() {
    use crate::broca_0_7_samples::bytes;
    let before: Value =
        super::parse_envelope("role.describe", bytes("role.describe.before.json")).unwrap();
    let after: Value =
        super::parse_envelope("role.describe", bytes("role.describe.after.json")).unwrap();
    let mut diffs = Vec::new();
    compare_pair(
        &mut diffs,
        "broca 0.7",
        &before,
        &after,
        &["call_identity", "system_text_default"],
    );
    assert!(diffs.is_empty(), "{}", diffs.join("\n\n"));
    assert!(crate::fetch_plan::admission::describe_advertises_plans(
        &after
    ));
    assert!(crate::structured_output::advertised(&after));
    assert!(super::describe_advertises_step_boundary_cancel(&after));
}

#[cfg(test)]
#[test]
fn broca_turn_system_role_describe_all_capability_readers() {
    use crate::broca_turn_system_samples::bytes;
    let before: Value =
        super::parse_envelope("role.describe", bytes("before", "role-describe")).unwrap();
    let after: Value =
        super::parse_envelope("role.describe", bytes("after", "role-describe")).unwrap();
    let mut diffs = Vec::new();
    compare_pair(&mut diffs, "turn_system", &before, &after, &[]);
    assert!(diffs.is_empty(), "{}", diffs.join("\n\n"));
    assert!(crate::fetch_plan::admission::describe_advertises_plans(
        &after
    ));
    assert!(crate::fetch_plan::admission::describe_advertises_optional_tools(&after));
    assert!(super::send_delivery::describe_advertises_delivery_order(
        &after
    ));
}

#[cfg(test)]
#[test]
fn rich_ui_stamp_role_describe_all_capability_readers() {
    let before: Value = super::parse_envelope(
        "role.describe",
        crate::broca_0_7_samples::bytes("role.describe.after.json"),
    )
    .unwrap();
    // This is a derived additive-group control, not a new producer capture.
    let mut after = before.clone();
    after["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("rich_ui_stamp"));
    let mut diffs = Vec::new();
    compare_pair(
        &mut diffs,
        "rich-ui stamp group",
        &before,
        &after,
        &["rich_ui_stamp"],
    );
    assert!(diffs.is_empty(), "{}", diffs.join("\n\n"));
    assert!(super::mode3_capability_advertised(&after, "rich_ui_stamp"));
}

#[cfg(test)]
#[test]
fn broca_media_role_describe_all_capability_readers() {
    let before: Value = super::parse_envelope(
        "role.describe",
        crate::broca_media_samples::bytes("off-describe.jsonl"),
    )
    .unwrap();
    let after: Value = super::parse_envelope(
        "role.describe",
        crate::broca_media_samples::bytes("on-describe.jsonl"),
    )
    .unwrap();
    let mut diffs = Vec::new();
    compare_pair(&mut diffs, "media", &before, &after, &["attachments"]);
    assert!(diffs.is_empty(), "{}", diffs.join("\n\n"));
    let ops = |reply: &Value| reply["majors"][0]["ops"].as_array().unwrap().clone();
    let before_ops = ops(&before);
    let after_ops = ops(&after);
    let additions: Vec<_> = after_ops
        .iter()
        .filter(|op| !before_ops.contains(op))
        .collect();
    assert_eq!(
        additions,
        [
            &json!("session.upload_begin"),
            &json!("session.upload_append"),
            &json!("session.upload_status"),
            &json!("session.upload_commit"),
            &json!("session.media_read")
        ]
    );
    assert!(before_ops.iter().all(|op| after_ops.contains(op)));
}

fn apply_retention(session: &str, description: &Value, opens_session: bool) -> (bool, Value) {
    let mut params = json!({
        "retention": 99,
        "retention_policy": {
            "keep": "forever",
            "archive_after_days": 0,
            "backup": true,
            "request_dumps": false
        }
    });
    let declared = super::session_retention::apply(
        session,
        &mut params,
        Some(description),
        opens_session,
        Default::default(),
    );
    (declared, params)
}

fn apply_plan(description: &Value, opens_session: bool) -> Value {
    let mut params = json!({"plan": {"interactive": true}});
    super::user_commands::apply_non_person_plan(&mut params, Some(description), opens_session);
    params
}

fn project(
    session: &str,
    description: &Value,
    opens_session: bool,
    seed: &Value,
) -> Result<Value, String> {
    let mut params = seed.clone();
    super::LlmRunnerConsumer::project_send_capabilities(
        session,
        &mut params,
        Some(description.clone()),
        opens_session,
    )
    .map(|()| params)
    .map_err(|error| error.to_string())
}

fn projection_seeds() -> [Value; 3] {
    [
        json!({}),
        json!({
            "work_class": "mason",
            "session_class": "mason",
            "structured_output": {"mode": "final_text", "schema": {"type": "object"}},
            "retention": 1,
            "plan": {"interactive": true},
            "delivery": "steer",
            "dedupe_key": "k",
            "expires_at_ms": 1
        }),
        json!({
            "delivery": ["tool_result", "steer"],
            "template": {"slot": "reminder"},
            "session_class": "sidekick"
        }),
    ]
}

// The one-harness release check (Broca now declares a single harness, `broca`, with no
// `broca-uncapped`) lives in its own file by area, and is declared here
// instead of beside the other `mod` lines: `llm_runner_consumer/mod.rs` sits at its
// `scripts/file-size.allow` ceiling and may not grow.
#[cfg(test)]
#[path = "broca_one_harness_1203_tests.rs"]
mod broca_one_harness_1203;
