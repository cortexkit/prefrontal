//! Agent creates over a route are tied to the route's own session.

use super::*;

/// A session bound on a real route may register only its own residence.
/// Naming another session's address is refused before anything is written,
/// and a caller identity forged into the params cannot change that because
/// the route's own identity overwrites it.
#[tokio::test(flavor = "multi_thread")]
async fn agent_create_on_a_real_route_is_tied_to_the_route_session() {
    let (store, manager) = agent_create_fixture("real-route");
    // Creates commit in Entorhinal; a refused create must never reach it.
    let relay = Arc::new(
        prefrontal_core_module::identity_test_support::AcceptingIdentityRelay::new(store.clone()),
    );
    manager.set_identity_relay(relay.clone());
    let attacker =
        authority_tests::with_head_stamp(route("opencode", "ses_attacker"), "agent_00000001");

    let mut forged = assistant_create_params(&store, "ses_victim");
    forged["callerHarness"] = json!("opencode");
    forged["callerSession"] = json!("ses_victim");
    let refusal = dispatch_agent_registry_for_route(
        &manager,
        &store,
        agent_registry_ops::OP_CREATE,
        forged,
        Some(&attacker),
    )
    .await
    .expect_err("another session's residence is refused even with a forged caller");
    assert_eq!(refusal.code, "identity_conflict");
    assert_eq!(
        live_agent_at(&store, "ses_victim"),
        None,
        "no row is written"
    );
    assert!(relay.ops().is_empty());

    let created = dispatch_agent_registry_for_route(
        &manager,
        &store,
        agent_registry_ops::OP_CREATE,
        assistant_create_params(&store, "ses_attacker"),
        Some(&attacker),
    )
    .await
    .expect("a session may register its own residence");
    assert_eq!(
        live_agent_at(&store, "ses_attacker").as_deref(),
        created.pointer("/agent/agent_id").and_then(Value::as_str)
    );

    let unbound = dispatch_agent_registry_for_route(
        &manager,
        &store,
        agent_registry_ops::OP_CREATE,
        assistant_create_params(&store, "ses_unbound"),
        None,
    )
    .await
    .expect_err("no transport identity fails closed");
    assert_eq!(unbound.code, "identity_conflict");
    assert_eq!(live_agent_at(&store, "ses_unbound"), None);
    assert_eq!(relay.ops(), ["agent.create"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn agent_create_cross_session_registration_requires_operator_route() {
    let (store, manager) = agent_create_fixture("operator");
    // Creates commit in Entorhinal; a refused create must never reach it.
    let relay = Arc::new(
        prefrontal_core_module::identity_test_support::AcceptingIdentityRelay::new(store.clone()),
    );
    manager.set_identity_relay(relay.clone());
    store
        .seed_board_boot_agent_for_tests(
            "test-operator",
            "ses_operator",
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .expect("mark primary board");
    let primary =
        authority_tests::with_head_stamp(route("opencode", "ses_operator"), "test-operator");
    let params = assistant_create_params(&store, "ses_new_head");
    let refusal = dispatch_agent_registry_for_route(
        &manager,
        &store,
        agent_registry_ops::OP_CREATE,
        params.clone(),
        Some(&primary),
    )
    .await
    .unwrap_err();
    assert_eq!(refusal.code, "identity_conflict");
    assert!(relay.ops().is_empty());
    dispatch_agent_registry_for_route(
        &manager,
        &store,
        agent_registry_ops::OP_CREATE,
        params,
        Some(&fed_route("operator-device")),
    )
    .await
    .expect("the operator may register another session");
    assert!(live_agent_at(&store, "ses_new_head").is_some());
    assert_eq!(relay.ops(), ["agent.create"]);
}
