//! Contract derivation for sidekick family roles:
//! - `sidekick.gather`
//! - `wake.author`

use prefrontal_core::wake_plan::WakePlanKind;

/// Derive the gather output contract from the strict model reply decoder.
pub fn derive_sidekick_gather_contract() -> String {
    crate::gather::reply::derive_gather_reply_contract("Sidekick Gather Reply")
}

/// Derive the output contract for `wake.author` from `WakePlan` decoder types and the closed
/// reply schema core sends with the call, so the key lists the model reads are the keys the
/// schema requires.
pub fn derive_wake_author_contract() -> String {
    let plan_kinds = [WakePlanKind::Schedule, WakePlanKind::ExistingWatch]
        .iter()
        .map(|k| {
            serde_json::to_string(k)
                .unwrap()
                .trim_matches('"')
                .to_string()
        })
        .collect::<Vec<_>>()
        .join("\" | \"");

    let schema = crate::wake_author::WAKE_AUTHOR_CONTRACT.schema();
    let keys = |pointer: &str| {
        schema
            .pointer(pointer)
            .and_then(serde_json::Value::as_object)
            .unwrap_or_else(|| panic!("the wake plan schema has no {pointer}"))
            .keys()
            .map(|key| format!("\"{key}\""))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let top = keys("/properties");
    let policy_row = keys("/$defs/WakePlanPolicyRow/properties");
    let schedule = keys("/$defs/WakePlanSchedule/properties");

    format!(
        r#"OUTPUT CONTRACT (Wake Author)
Reply with exactly one JSON object and no other text. Every key listed here is always present: give null to a key that does not apply, an empty string to source_key, and false to a flag that is not set.
- Top-level keys: {top}. "intent_prose" is the ask, verbatim; "plan_kind" is "{plan_kinds}"; "explanation" is one short plain sentence previewing the plan.
- "policy_row" keys: {policy_row}.
- "schedule" keys, or null: {schedule}.
No markdown fences, no commentary."#
    )
}
