use crate::runner_head_refresh::tests::journal::{ack, reserve_plan};
use crate::runner_head_refresh::tests::{plan, setup_with_scratch};
use crate::runner_head_refresh::*;
use prefrontal_core_store::runner_head_typed::{Outcome, Policy};
use serde_json::json;

#[test]
fn status_golden_pending_and_in_flight() {
    let scratch = prefrontal_core_store::ScratchDir::new("head-refresh-status");
    let (store, binding) = setup_with_scratch(scratch);
    let (_, one) = reserve_plan(
        &store,
        &binding,
        "p1",
        &plan("old", &["other"]),
        Policy::OnPrefixRebuild,
        11,
    );
    assert!(ack(&store, &binding, one, Outcome::Refused, None, 11));
    let (p2, two) = reserve_plan(
        &store,
        &binding,
        "p2",
        &plan("old", &["a", "c"]),
        Policy::OnPrefixRebuild,
        12,
    );
    assert!(ack(&store, &binding, two, Outcome::Accepted, Some(&p2), 12));
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let mut newest = plan("old", &["a", "d"]);
    newest["system_text_items"] = json!([{"provider":"new-text"}]);
    reserve_plan(&store, &binding, "p3", &newest, Policy::Immediately, 13);
    let head = json!({"agent_id":"head","applied_generation":0,
        "accepted_generation":2,"pending_generation":2,"in_flight_generation":3,"pending_policy":"on_prefix_rebuild",
        "wait_age_ms":null,"wait_cause":null,"failure":null,"applied_plan_unknown":false});
    assert_eq!(
        status(&store, json!({}), 20).unwrap(),
        json!({"agents":[head]})
    );
    let detail = status(&store, json!({"agent_id":"head","history_limit":1}), 20).unwrap();
    assert_eq!(
        detail,
        json!({"agent":head,"tool_diff":{"added":["d"],"removed":["b"]},
        "text_diff":{"added":["new-text"],"removed":["provider"]},"provider_issues":[],"provider_removals":[],
        "history":[{"generation":2,"outcome":"accepted","policy":"on_prefix_rebuild","requested_at_ms":12,
            "deferred_at_ms":null,"plan_identity":"p2","body_pruned":false}], "next_before":2})
    );
    let last = status(
        &store,
        json!({"agent_id":"head","history_before":2,"history_limit":1}),
        20,
    )
    .unwrap();
    assert_eq!(
        last["history"],
        json!([{"generation":1,"outcome":"refused","policy":"on_prefix_rebuild","requested_at_ms":11,
        "deferred_at_ms":null,"plan_identity":"p1","body_pruned":true}])
    );
    assert!(last["next_before"].is_null());
    let refusal = status(&store, json!({"agent_id":"missing"}), 20).unwrap_err();
    assert_eq!(
        (refusal.code.as_str(), refusal.message.as_str()),
        ("runner_head_not_adopted", NOT_ADOPTED)
    );
}
