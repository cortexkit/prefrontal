use super::*;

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
fn callosum_reader_caps_each_provider_and_drops_oversize_names_without_truncation() {
    let mut computers = vec![computer(0, &"é".repeat(33), false, &["unique"])];
    computers.extend((1..=33).map(|i| computer(i, &format!("Machine {i}"), true, &["aft"])));
    let routes = decode(&computers).tool_routes();
    assert!(!routes.contains_key("unique"));
    assert_eq!(routes["aft"].values.len(), 32);
    assert_eq!(routes["aft"].values.last().unwrap().value, "Machine 32");
}
