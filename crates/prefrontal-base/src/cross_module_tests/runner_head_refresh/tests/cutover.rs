use super::diagnostics;
use crate::runner_head_refresh::tests::cutover::{ack, reserve_plan};
use crate::runner_head_refresh::tests::{plan, setup_with_conversion};
use crate::runner_head_refresh::*;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::runner_head_typed::{Outcome, Policy};
use serde_json::json;

#[tokio::test]
async fn status_golden_mixed_conversion_pending_and_in_flight() {
    let scratch = prefrontal_core_store::ScratchDir::new("head-status-cutover");
    let path = scratch.path().join("core.sqlite");
    let (store, binding) = setup_with_conversion(scratch, false);
    for (agent, conversion) in [("blocked", "blocked"), ("working", "in_progress")] {
        store
            .register_inbox_test_head(agent, "opencode", agent)
            .unwrap();
        store
            .record_runner_head_plan(
                &RunnerHeadBinding {
                    agent_id: agent.into(),
                    native_session: agent.into(),
                    ..binding.clone()
                },
                1,
            )
            .unwrap();
        rusqlite::Connection::open(&path).unwrap().execute("INSERT INTO runner_head_conversion_state (agent_id,state,runner_module,harness,native_session) VALUES (?1,?2,'runner','opencode',?1)", [agent, conversion]).unwrap();
    }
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
    let blank = |agent, conversion| {
        json!({"agent_id":agent,"conversion":conversion,"applied_generation":null,
        "accepted_generation":null,"pending_generation":null,"in_flight_generation":null,"pending_policy":null,
        "wait_age_ms":null,"wait_cause":null,"failure":null,"applied_plan_unknown":false})
    };
    let head = json!({"agent_id":"head","conversion":"converted","applied_generation":0,
        "accepted_generation":2,"pending_generation":2,"in_flight_generation":3,"pending_policy":"on_prefix_rebuild",
        "wait_age_ms":null,"wait_cause":null,"failure":null,"applied_plan_unknown":false});
    assert_eq!(
        status(&store, json!({}), 20).unwrap(),
        json!({"agents":[blank("blocked", "blocked"), head, blank("working", "in_progress")]})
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
    for (agent, code, message) in [
        (
            "blocked",
            "runner_head_conversion_blocked",
            crate::runner_head_refresh::CONVERSION_BLOCKED,
        ),
        (
            "working",
            "runner_head_conversion_in_progress",
            crate::runner_head_refresh::CONVERSION_IN_PROGRESS,
        ),
        (
            "missing",
            "runner_head_not_adopted",
            crate::runner_head_refresh::NOT_ADOPTED,
        ),
    ] {
        let refusal = status(&store, json!({"agent_id":agent}), 20).unwrap_err();
        assert_eq!(
            (refusal.code.as_str(), refusal.message.as_str()),
            (code, message)
        );
    }
    assert!(
        scope_parking::run_automatic::<()>(&store, "blocked", async {
            panic!("blocked head must not refresh")
        })
        .await
        .unwrap()
        .is_none()
    );
    let findings = diagnostics(&std::sync::Arc::new(store), 20);
    let blocked = findings["findings"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["check"] == "runner_head_conversion_blocked")
        .unwrap();
    assert_eq!(blocked["samples"], json!([{"agent_id":"blocked"}]));
}
