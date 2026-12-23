use super::*;

#[test]
fn oneshot_consumer_is_independent_of_explore_target_agent() {
    for consumer in [
        prefrontal_core::module_name!(".sidekick"),
        prefrontal_core::module_name!(".wake"),
    ] {
        let input = core_oneshot_route_input(consumer, None, vec!["failed/route".into()]);
        assert_eq!(input.target_agent, "explore");
        assert_eq!(input.consumer.as_deref(), Some(consumer));
        assert_eq!(input.substrate, None);
        let params = crate::routing_cooldown::public_select_body(input);
        assert_eq!(params["consumer"], consumer);
        assert!(params.get("runners").is_none());
        assert!(params.get("workload").is_none());
        assert_eq!(params["exclude"], json!(["failed/route"]));
    }
}

#[test]
fn comment_review_oneshot_names_runner_without_internal_workload() {
    let params = crate::routing_cooldown::public_select_body(core_oneshot_route_input(
        prefrontal_core::module_name!(".sidekick"),
        Some("sidekick.comments"),
        Vec::new(),
    ));
    assert_eq!(
        params["consumer"],
        prefrontal_core::module_name!(".sidekick")
    );
    assert!(params.get("runners").is_none());
    assert!(params.get("workload").is_none());
    assert!(params.get("available_routes").is_none());
}

#[test]
fn oneshot_select_serializes_final_text_and_plans() {
    use cortexkit_role_routing::{capabilities::KNOWN, select::parse_select_request_serving};

    let input = core_oneshot_route_input(prefrontal_core::module_name!(".wake"), None, vec![]);
    let params = crate::routing_cooldown::public_select_body(input);
    parse_select_request_serving(&params, KNOWN).unwrap();
    assert_eq!(
        params["requirements"]["harness_capabilities"],
        json!(["final_text", "plans"])
    );
}
