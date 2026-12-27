use super::*;
use subc_protocol::scope::{FederatedAttributes, ScopeAttributes, ScopeStamp};
use subc_protocol::Principal;

fn with_changed_facts(
    route: &RouteContext,
    change: impl FnOnce(&mut FederatedAttributes),
) -> RouteContext {
    let mut route = route.clone();
    change(
        route
            .scope
            .as_mut()
            .unwrap()
            .attributes
            .federated
            .as_mut()
            .unwrap(),
    );
    route
}

#[test]
fn fleet_share_relay_admits_recorded_computer_binds_only_for_prefrontal_origin() {
    let recording: Value = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/fleet-share-relay-v1/cases.json"
    ))
    .unwrap();
    let cases = recording["cases"].as_array().unwrap();
    let excluded_classes: Vec<FederatedPeerClass> = cases
        .iter()
        .filter(|case| case["case"] == "excluded_from_catalog")
        .map(|case| serde_json::from_value(case["peer_class"].clone()).unwrap())
        .collect();
    assert_eq!(excluded_classes.len(), 2);

    for method in [BOARD_ITEM, WAITS_ON, WORKSPACE_READ] {
        let case = cases.iter().find(|case| case["case"] == method).unwrap();
        assert_eq!(case["request"]["method"], method);
        let bind = &case["bind"];
        let carrier: Principal = serde_json::from_value(bind["principal"].clone()).unwrap();
        let harness = bind["harness"].as_str().unwrap();
        let mut attributes = bind["scope"]["attributes"].clone();
        // The recording keeps the admission facts, not the pairing labels or
        // full scope stamp. Supply only the missing metadata needed to decode it.
        let facts = attributes["federated"].as_object_mut().unwrap();
        facts.entry("pairing_id").or_insert(json!("test-pairing"));
        facts.entry("peer_name").or_insert(json!("Test peer"));
        let attributes: ScopeAttributes = serde_json::from_value(attributes).unwrap();
        let facts = attributes.federated.as_ref().unwrap();
        facts.validate().unwrap();
        assert!(facts.peer_box_id.is_some(), "{method}");
        assert_eq!(harness, format!("fed-computer:{}", facts.peer_fingerprint));

        let scope = ScopeStamp::new(carrier.clone(), "fleet-relay-test", 1, ScopeKind::Federated)
            .with_attributes(attributes);
        let route = RouteContext {
            route_origin_path: "/".into(),
            classified_project_id: None,
            provisional: false,
            provisional_since: None,
            generation: None,
            active_identity_aware: false,
            harness: harness.into(),
            session: "fleet-relay-test".into(),
            surface: RouteSurface::Management,
            fed_operator: bind_is_fed_operator(Some(&carrier)),
            daemon_stamped_desktop: false,
            held_reply_v1: false,
            tool_result_v1: false,
            call_keepalive_v1: false,
            call_yield_v1: false,
            principal: route_principal_label(Some(&carrier)),
            carrier: Some(carrier),
            scope: Some(scope),
        };
        assert!(admitted(&route), "{method}: recorded bind");

        let other_origin = with_changed_facts(&route, |facts| {
            facts.origin_principal = Some(Principal::Reserved {
                module_id: "other-module".into(),
            });
        });
        assert!(!admitted(&other_origin), "{method}: different origin");

        for &peer_class in &excluded_classes {
            let other_class = with_changed_facts(&route, |facts| facts.peer_class = peer_class);
            assert!(!admitted(&other_class), "{method}: {peer_class:?}");
        }
    }
}
