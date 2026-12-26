//! Export real `fleet.status` replies to stdout for contract fixtures.

use std::sync::Arc;

use prefrontal_core_module::{fleet_status::FleetView, session_activity::SessionActivityTracker};
use serde_json::{json, Value};

use super::fleet_status::{
    fresh_store, read, ready_residence_cut_with_ids, seed_fleet_summary_with_agent,
    seed_residence_vector_with_ids,
};

fn contract_agent_id(id: &str) -> &str {
    match id {
        "agent-dormant" => "agent_0000000000000001",
        "agent-missing" => "agent_0000000000000002",
        "agent-project" => "agent_0000000000000003",
        "agent-session" => "agent_0000000000000004",
        "agent-core-only" => "agent_0000000000000005",
        _ => panic!("unexpected fleet fixture identity {id}"),
    }
}

async fn served_records() -> Value {
    let (store, path) = fresh_store("contract-export");
    let store = Arc::new(store);
    // Use the final wire IDs before writing boards or attributing asks.
    seed_residence_vector_with_ids(&store, contract_agent_id);
    seed_fleet_summary_with_agent(&store, &path, contract_agent_id("agent-project"));
    ready_residence_cut_with_ids(&store, &path, contract_agent_id);
    store.activate_agent_identity_replica(10000).unwrap();
    // Record all three activity values: the active project head is mid-turn,
    // the session-scoped head finished its last turn, the other rows have no
    // resident session and read unknown.
    let activity = Arc::new(SessionActivityTracker::default());
    let view = FleetView::new_manual_for_test(Arc::clone(&store), Arc::clone(&activity));
    for (event, at) in [
        (
            json!({"type":"session_activity","sessionID":"session-current"}),
            12_000,
        ),
        (
            json!({"type":"session_activity","sessionID":"session-unscoped"}),
            11_000,
        ),
        (
            json!({"type":"turn_ended","sessionID":"session-unscoped","stop_reason":"stop"}),
            11_500,
        ),
    ] {
        activity.observe(&serde_json::from_value(event).unwrap(), at);
    }
    let full = read(&view, json!({})).await.unwrap();
    let unchanged = read(&view, json!({"token":full["token"]})).await.unwrap();
    assert_eq!(full["agents"].as_array().unwrap().len(), 4);
    assert_eq!(full["agents"][0]["residence"], Value::Null);
    assert_eq!(full["agents"][0]["activity"], "unknown");
    assert_eq!(full["agents"][1]["board"]["statusState"], "focused");
    assert_eq!(full["agents"][1]["activity"], "busy");
    assert_eq!(full["agents"][2]["activity"], "idle");
    assert_eq!(unchanged, json!({"token":full["token"],"unchanged":true}));
    let bad = read(&view, json!({"unexpected":true})).await.unwrap_err();
    let (unready, _) = fresh_store("contract-unready");
    prefrontal_core_module::identity_test_support::await_first_identity_import(&unready);
    let unready = FleetView::new_manual_for_test(
        Arc::new(unready),
        Arc::new(SessionActivityTracker::default()),
    );
    let unavailable = read(&unready, json!({})).await.unwrap_err();
    assert_eq!(unavailable.code, "registry_not_activated");
    json!({
        "module":prefrontal_core::MODULE_ID, "op":"fleet.status",
        "full":{"request":{},"result":full},
        "unchanged":{"request":{"token":unchanged["token"]},"result":unchanged},
        "invalid_request":{"request":{"unexpected":true},"error":{"code":bad.code,"message":bad.message}},
        "unavailable":{"request":{},"error":{"code":unavailable.code,"message":unavailable.message}}
    })
}

#[tokio::test]
async fn served_payload_matches_published_vectors() {
    let actual = served_records().await;
    let pinned: serde_json::Value = serde_json::from_str(include_str!(
        "../../../../test-vectors/fleet-two-call-v3/core-served.json"
    ))
    .unwrap();
    assert_eq!(
        actual["full"]["result"]["agents"],
        pinned["full"]["result"]["agents"]
    );
    assert_eq!(actual["full"]["result"]["unreadNoticeCount"], 0);
    assert_eq!(
        actual["full"]["result"]["unreadNoticeCount"],
        pinned["full"]["result"]["unreadNoticeCount"]
    );
    assert_eq!(actual["invalid_request"], pinned["invalid_request"]);
    assert_eq!(actual["unavailable"], pinned["unavailable"]);
    // The process epoch is random. Compare the unchanged reply's row omission
    // and token equality with the full reply, rather than pinning its nonce.
    assert_eq!(actual["unchanged"]["result"]["unchanged"], true);
    assert!(actual["unchanged"]["result"].get("agents").is_none());
    assert_eq!(
        actual["unchanged"]["result"]["token"],
        actual["full"]["result"]["token"]
    );
}

#[tokio::test]
#[ignore = "requires FLEET_VECTOR_OUTPUT for explicit fixture regeneration"]
async fn export_contract_vectors() {
    let path = std::env::var_os("FLEET_VECTOR_OUTPUT").expect("set FLEET_VECTOR_OUTPUT");
    let records = served_records().await;
    std::fs::write(path, serde_json::to_string_pretty(&records).unwrap() + "\n").unwrap();
}
