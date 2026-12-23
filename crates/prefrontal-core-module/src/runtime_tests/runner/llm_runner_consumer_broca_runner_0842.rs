//! Broca on llm-runner 0.8.42 changes two default replies: `role.describe` adds the
//! `plan_view` capability and op, and `session.head` adds
//! `last_run_state.resume_not_before_ms` while a run is paused for an account limit.
//! These bytes come from Broca's own serializers; core's readers must take both.

use crate::llm_runner_consumer::decode_head_reply;
use cortexkit_role_llm_runner::describe::{check_describe, RoleDescribe};
use serde_json::Value;

const DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/broca-runner-0842-v1/"
);

fn sample(name: &str) -> Value {
    serde_json::from_slice(&std::fs::read(format!("{DIR}{name}")).unwrap()).unwrap()
}

#[test]
fn describe_with_plan_view_changes_no_core_reader() {
    let before = sample("role-describe-before.json");
    let after = sample("role-describe-after.json");
    for description in [&before, &after] {
        let _: RoleDescribe = serde_json::from_value(description.clone()).unwrap();
        check_describe(description).unwrap();
        crate::runner_head_runtime::check_runner_head_describe("broca", Ok(description.clone()))
            .unwrap();
    }
    let mut diffs = Vec::new();
    crate::llm_runner_consumer::broca_role_describe_0_3_261::compare_pair(
        &mut diffs,
        "Broca plan_view",
        &before,
        &after,
        &["plan_view"],
    );
    assert!(diffs.is_empty(), "{}", diffs.join("\n"));
}

#[test]
fn session_head_with_account_limit_resume_time_decodes() {
    for name in [
        "session-head-account-limit-before.json",
        "session-head-account-limit-after.json",
        "session-head-completed.json",
    ] {
        let head =
            decode_head_reply(sample(name)).unwrap_or_else(|error| panic!("{name}: {error:?}"));
        assert_eq!(head["last_run_state"]["run_id"], "run-1", "{name}");
    }
    assert_eq!(
        sample("session-head-account-limit-after.json")["last_run_state"]["resume_not_before_ms"],
        1_790_000_600_000_i64
    );
}
