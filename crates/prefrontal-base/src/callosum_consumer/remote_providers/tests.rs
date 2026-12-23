use super::*;
use crate::fetch_plan::plan::{build_plan, PlanItem, PlanSpec, RunnerCapabilities, ToolItem};
use crate::runner_head_tools::{machines_reply, machines_reply_at};

fn computer(index: u8, name: &str, reachable: bool, modules: &[&str]) -> serde_json::Value {
    json!({"fingerprint": format!("{index:032x}"), "name": name, "reachable": reachable, "modules": modules})
}

fn decode(computers: &[serde_json::Value]) -> Inventory {
    Inventory::decode(&serde_json::to_vec(&json!({"version":"1", "computers":computers})).unwrap())
        .unwrap()
}

#[test]
fn callosum_reader_uses_the_local_management_request_and_accepts_unbound_peers() {
    assert!(
        matches!(target(), RouteTarget::ManagementSurface { module_id } if module_id == "callosum")
    );
    assert_eq!(
        request(READ),
        br#"{"method":"callosum.remote_providers_read","params":{}}"#
    );
    assert_eq!(
        request(WATCH),
        br#"{"method":"callosum.remote_providers_watch","params":{}}"#
    );
    let mut bound = computer(1, "Desktop", true, &["aft", "occipital"]);
    bound["box_id"] = json!("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
    let roster = decode(&[computer(2, "Laptop", false, &["aft"]), bound]);
    assert_eq!(roster.computers[0].name, "Desktop");
    assert_eq!(roster.computers[1].name, "Laptop");
    assert!(decode(&[]).computers.is_empty());
    assert!(Inventory::decode(br#"{"version":1,"computers":[]}"#).is_err());
}

#[test]
fn callosum_watch_compares_inventory_not_reachability_or_process_revision() {
    let reader = RemoteProviders::new(PathBuf::new());
    assert!(reader.publish(decode(&[computer(1, "Desktop", true, &["aft"])])));
    let mut desktop = computer(1, "Desktop", false, &["aft"]);
    desktop["away_since_ms"] = json!("1735689600000");
    let mut sleeping = decode(&[desktop]);
    sleeping.version = "2".into();
    assert!(!reader.publish(sleeping));
    {
        let latest = reader.latest.read().unwrap();
        let snapshot = latest.as_ref().unwrap();
        assert_eq!(snapshot.version, "2");
        assert!(!snapshot.computers[0].reachable);
        assert_eq!(
            snapshot.computers[0].away_since.unwrap().timestamp_millis(),
            1_735_689_600_000
        );
    }
    let mut back = decode(&[computer(1, "Desktop", true, &["aft"])]);
    back.version = "3".into();
    assert!(!reader.publish(back));
    {
        let latest = reader.latest.read().unwrap();
        let snapshot = latest.as_ref().unwrap();
        assert_eq!(snapshot.version, "3");
        assert!(snapshot.computers[0].reachable);
        assert_eq!(snapshot.computers[0].away_since, None);
    }
    assert!(reader.publish(decode(&[computer(
        1,
        "Desktop",
        false,
        &["aft", "occipital"]
    )])));
    assert!(reader.publish(decode(&[])));
    assert!(reader
        .latest
        .read()
        .unwrap()
        .as_ref()
        .unwrap()
        .computers
        .is_empty());
}

#[test]
fn machines_lists_reachability_and_refuses_duplicate_names() {
    let inventory = decode(&[
        computer(1, "Desktop", true, &["aft", "occipital"]),
        computer(2, "Laptop", false, &["aft"]),
        computer(3, "Duplicate", false, &["aft"]),
        computer(4, "Duplicate", true, &["other"]),
    ]);
    assert_eq!(
        machines_reply(&inventory),
        "Desktop: reachable; runs tools from aft, occipital\nLaptop: unreachable; runs tools from aft"
    );
    let routes = inventory.tool_routes();
    assert_eq!(routes["aft"].values.len(), 2);
    assert!(!routes.contains_key("other"));
    assert_eq!(routes["occipital"].values[0].value, "Desktop");
}

#[test]
fn callosum_reader_ignores_malformed_away_since_without_failing_the_snapshot() {
    for malformed in [
        "null",
        "1735689600000",
        "1e999",
        "true",
        "[]",
        "{}",
        r#""nonsense""#,
        r#""+123""#,
        r#""9223372036854775807""#,
        r#""9223372036854775808""#,
    ] {
        let reply = format!(
            r#"{{"version":"2","computers":[{{"fingerprint":"11111111111111111111111111111111","name":"Desktop","reachable":false,"modules":["aft"],"away_since_ms":{malformed}}}]}}"#
        );
        let inventory = Inventory::decode(reply.as_bytes())
            .unwrap_or_else(|error| panic!("{malformed}: {error}"));
        assert_eq!(inventory.computers[0].away_since, None, "{malformed}");
        assert_eq!(
            machines_reply(&inventory),
            "Desktop: unreachable; runs tools from aft",
            "{malformed}"
        );
    }
}

#[test]
fn machines_renders_all_pinned_callosum_remote_provider_replies() {
    let vectors: serde_json::Value = serde_json::from_slice(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../test-vectors/remote-providers-v1/cases-v1.2.json"
    )))
    .unwrap();
    let cases = vectors["cases"].as_array().unwrap();
    let now = DateTime::parse_from_rfc3339("2025-01-01T00:12:59Z")
        .unwrap()
        .to_utc();
    let read_request: serde_json::Value = serde_json::from_slice(&request(READ)).unwrap();
    assert_eq!(cases.len(), 7);
    for case in cases {
        let name = case["name"].as_str().unwrap();
        assert_eq!(case["request"], read_request, "{name}");
        let expected = match name {
            "empty" => "No paired computer shares tools with this one.",
            "one-computer" => "Fixture desktop: unreachable; runs tools from aft, occipital",
            "one-computer-away" => {
                "Fixture desktop: away since 00:00Z (12 min ago); runs tools from aft, occipital"
            }
            "one-computer-back" => "Fixture desktop: reachable; runs tools from aft, occipital",
            "two-computers-one-unbound" => concat!(
                "Fixture desktop: unreachable; runs tools from aft, occipital\n",
                "Fixture laptop: unreachable; runs tools from aft"
            ),
            "refused-caller" | "retired-caller" => {
                let refusal = &case["refusal"];
                assert_eq!(refusal["code"], "fed_not_authorized", "{name}");
                assert!(case.get("reply").is_none(), "{name}");
                // Transport refusals do not produce an inventory to render.
                assert!(Inventory::decode(&serde_json::to_vec(refusal).unwrap()).is_err());
                continue;
            }
            _ => panic!("unhandled vector: {name}"),
        };
        let inventory = Inventory::decode(&serde_json::to_vec(&case["reply"]).unwrap())
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        assert_eq!(machines_reply_at(&inventory, now), expected, "{name}");
    }
}

#[test]
fn machines_names_an_older_away_start_with_its_date_and_hours_or_days() {
    let mut desktop = computer(1, "Desktop", false, &["aft"]);
    desktop["away_since_ms"] = json!("1735689600000"); // 2025-01-01 00:00Z
    let inventory = decode(&[desktop]);
    let at = |text: &str| DateTime::parse_from_rfc3339(text).unwrap().to_utc();
    assert_eq!(
        machines_reply_at(&inventory, at("2025-01-01T05:30:00Z")),
        "Desktop: away since 00:00Z (5 h ago); runs tools from aft"
    );
    assert_eq!(
        machines_reply_at(&inventory, at("2025-01-04T01:00:00Z")),
        "Desktop: away since 2025-01-01 00:00Z (3 days ago); runs tools from aft"
    );
}

#[test]
fn fetch_plan_only_routes_items_shared_by_a_paired_computer_and_declared_by_runner() {
    let roster = decode(&[computer(1, "Desktop", false, &["aft", "other"])]);
    let mut spec = PlanSpec {
        tool_items: ["aft", "occipital"]
            .into_iter()
            .map(|module| ToolItem {
                item: PlanItem::new(module, "head", json!({})),
                tools: vec![],
            })
            .collect(),
        runner_capabilities: RunnerCapabilities {
            declares_tool_routes: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let local = build_plan(&spec).unwrap();
    spec.tool_routes = roster.tool_routes();
    let routed = build_plan(&spec).unwrap();
    let mut expected = local.value.clone();
    expected["tool_items"][0]["routes"] = json!({
        "argument":"machine", "description":"Run this tool on another computer in your fleet: give that computer's name, as the machines tool lists it. Leave it out to run here. Paths resolve against that computer's own checkout of this project. A computer that is away refuses the call at once.",
        "values":[{"value":"Desktop", "provider":"fed:00000000000000000000000000000001:aft"}]
    });
    assert_eq!(
        serde_json::to_vec(&routed.value).unwrap(),
        serde_json::to_vec(&expected).unwrap()
    );
    cortexkit_role_llm_runner::tool_routes::check_plan(&routed.value, true).unwrap();
    assert_ne!(routed.identity, local.identity);
    assert_eq!(routed.composition_digest, local.composition_digest);
    spec.runner_capabilities.declares_tool_routes = false;
    assert_eq!(
        serde_json::to_vec(&build_plan(&spec).unwrap().value).unwrap(),
        serde_json::to_vec(&local.value).unwrap()
    );
}

#[test]
fn callosum_reader_caps_each_provider_and_drops_oversize_names_without_truncation() {
    let mut computers = vec![computer(0, &"é".repeat(33), false, &["unique"])];
    computers.extend((1..=33).map(|i| computer(i, &format!("Machine {i}"), true, &["aft"])));
    let routes = decode(&computers).tool_routes();
    assert!(!routes.contains_key("unique"));
    assert_eq!(routes["aft"].values.len(), 32);
    assert_eq!(routes["aft"].values.last().unwrap().value, "Machine 32");
}
