//! Reader check for Model Runner's one-harness release, pinned beside the replies
//! core reads today.
//!
//! The release declares a single harness (`broca`, with no `broca-uncapped`), adds a
//! `serves` snapshot whose `broca` list covers provider `openai` with an `except` list,
//! and declares the `max_output_tokens` capability group (the per-response output cap
//! a send carries as `generation.max_output_tokens`). Core must keep making the same
//! worker-placement, capability and plan-admission decisions from these replies as it
//! does from today's.
//!
//! Readers driven here, with what each decision rests on:
//! - `fetch_plan::admission::describe_advertises_plans`: the fit predicate worker
//!   placement applies (`require_worker_fit`) and the plan-admission predicate. Both
//!   need the `llm-runner/v1` major to serve `session.baseline` plus the `plans` group.
//! - `structured_output::advertised`: the second half of `require_worker_fit`.
//! - the typed `RoleDescribe` decode plus `check_describe`: the two gates
//!   `check_runner_head_describe` applies before starting a head on Broca. The decode
//!   is lenient (unknown members are ignored), while `check_describe` fails a group
//!   whose required op is missing from the major.
//! - `mode3_capability_advertised` and `advertised_groups_of`: the group-membership
//!   checks behind runner capability reads.
//! - `agent_details::runner_harnesses_from_catalog` and
//!   `cortexkit_role_routing::parse_consumer_declarations`: the two prefrontal readers
//!   of hello-routing-slot-shaped data. `runner.harness_limits` and consumer
//!   `workload` have no prefrontal reader; the harness list is routing's placement
//!   input and the workload picks routing's effort policy.
//!
//! Deliberate deltas this release introduces, pinned below rather than rejected:
//! - `max_output_tokens` is now advertised. Prefrontal still reads that declaration
//!   as runner capability metadata, but leaves model limits to routing and the runner
//!   instead of putting its own `generation.max_output_tokens` on either substrate.
//! - `role.describe` gains a `serves` snapshot. No prefrontal code reads that member
//!   (there is no `["serves"]` reader in core); serves replies stay routing's answer,
//!   not the runner's.
//! - the hello slot carries a consumer `workload` member. The ownership reader checks
//!   the runner's declaration against the members the pinned routing role accepts
//!   (routing's catalog `provides` carries only role names, so the declaration
//!   groups are not visible there), so the routing-accepted member no longer breaks
//!   the read and the slot yields its declared `true`.

#[cfg(any(test, feature = "test-support"))]
use serde_json::{json, Value};
#[cfg(test)]
use sha2::{Digest, Sha256};

#[cfg(test)]
const ROLE_DESCRIBE: &[u8] =
    include_bytes!("../../../../test-vectors/broca-one-harness-1203/role-describe.json");
#[cfg(any(test, feature = "test-support"))]
pub const ROLE_DESCRIBE_SERVES: &[u8] =
    include_bytes!("../../../../test-vectors/broca-one-harness-1203/role-describe-serves.json");
#[cfg(any(test, feature = "test-support"))]
pub const HELLO_ROUTING_SLOT: &[u8] =
    include_bytes!("../../../../test-vectors/broca-one-harness-1203/hello-routing-slot.json");
#[cfg(test)]
const SHA256SUMS: &[u8] =
    include_bytes!("../../../../test-vectors/broca-one-harness-1203/SHA256SUMS");

/// The head gate refuses to start on a runner whose description is missing a feature
/// it needs, so the new replies must keep declaring every one of these groups.
#[cfg(test)]
const HEAD_REQUIRED_GROUPS: &[&str] = &[
    "plans",
    "head_selection",
    "transcript_reads",
    "host_history",
    "history_display",
    "live_events",
    "run_ops",
    "session_change",
    "delivery_order",
    "sender_succession",
];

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

#[cfg(any(test, feature = "test-support"))]
pub fn reply(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).expect("role.describe vector is JSON")
}

#[cfg(test)]
#[test]
fn broca_one_harness_role_describe_reads_like_today() {
    pin_bytes("role-describe.json", ROLE_DESCRIBE);
    pin_bytes("role-describe-serves.json", ROLE_DESCRIBE_SERVES);
    pin_bytes("hello-routing-slot.json", HELLO_ROUTING_SLOT);

    let default = reply(ROLE_DESCRIBE);
    let serves = reply(ROLE_DESCRIBE_SERVES);

    // Worker fit and plan admission rest on the plans predicate.
    assert!(crate::fetch_plan::admission::describe_advertises_plans(
        &default
    ));
    assert!(crate::fetch_plan::admission::describe_advertises_plans(
        &serves
    ));
    // The second half of the worker-fit predicate.
    assert!(crate::structured_output::advertised(&default));
    assert!(crate::structured_output::advertised(&serves));

    for (name, reply) in [
        ("role-describe.json", &default),
        ("role-describe-serves.json", &serves),
    ] {
        // The head gate's typed decode accepts the new members.
        let checked: cortexkit_role_llm_runner::describe::RoleDescribe =
            serde_json::from_value(reply.clone())
                .unwrap_or_else(|error| panic!("{name}: typed decode failed: {error}"));
        // ... and the contract check passes: every declared group is complete.
        // The added `max_output_tokens` group only needs `session.send`, which the
        // major serves.
        cortexkit_role_llm_runner::describe::check_describe(reply)
            .unwrap_or_else(|problems| panic!("{name}: check_describe failed: {problems:?}"));
        for group in HEAD_REQUIRED_GROUPS {
            assert!(checked.declares(group), "{name} must declare {group}");
        }
        assert!(
            checked
                .major("llm-runner/v1")
                .is_some_and(|major| major.serves("session.send")),
            "{name} major must serve session.send"
        );
    }

    // The release delta: the output-cap group is now advertised on both replies.
    for (name, reply) in [
        ("role-describe.json", &default),
        ("role-describe-serves.json", &serves),
    ] {
        assert!(
            super::super::mode3_capability_advertised(reply, "max_output_tokens"),
            "{name} must advertise max_output_tokens"
        );
        assert!(
            super::super::advertised_groups_of(reply)
                .iter()
                .any(|group| group == "max_output_tokens"),
            "{name} group list must carry max_output_tokens"
        );
    }

    // The serves snapshot is additive: absent by default, present in the variant, and
    // shaped as the contract spells it (the openai entry keeps its except list).
    assert!(default.get("serves").is_none());
    let broca = serves["serves"]["harnesses"]["broca"]
        .as_array()
        .expect("serves variant lists the broca harness");
    assert_eq!(serves["serves"]["generation"].as_str().unwrap().len(), 64);
    let openai = broca
        .iter()
        .find(|entry| entry["provider"] == "openai")
        .expect("serves variant covers provider openai");
    assert_eq!(openai["models"], json!("all"));
    assert_eq!(openai["except"], json!(["decision-fixture"]));
}
