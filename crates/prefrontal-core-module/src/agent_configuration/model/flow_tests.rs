use super::*;
use crate::agent_configuration::inventory::add_flows;
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::catalog_flow::{CopyChanged, ListedFlow, Need};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

fn lists() -> PersonaLists {
    PersonaLists {
        flows: serde_json::from_value(json!([
            {"package":"sample", "version":1, "winning_tier":"registry", "need":"recommended"}
        ]))
        .unwrap(),
        ..Default::default()
    }
}

#[test]
fn agent_configuration_mandatory_disabled_override_can_only_be_turned_on() {
    let lists = PersonaLists {
        flows: serde_json::from_value(json!([{"package":"sample", "version":1, "winning_tier":"registry", "need":"mandatory"}])).unwrap(),
        ..Default::default()
    };
    let mut inventory = Inventory::default();
    inventory.disabled_persona_flows.insert("sample".into());
    let row = inventory.read(&lists, &[])["flows"][0].clone();
    assert_eq!(row["need"], "mandatory");
    assert_eq!(row["checked"], false);
    assert_eq!(row["locked"], false);
    assert_eq!(row["can_turn_on"], true);
    assert_eq!(row["can_turn_off"], false);
    assert_eq!(
        inventory
            .validate(&lists, &[], &[flow_change(json!({"checked":false}))])
            .unwrap_err()
            .code,
        "item_locked"
    );
    inventory
        .validate(&lists, &[], &[flow_change(json!({"checked":true}))])
        .unwrap();
    inventory.disabled_persona_flows.clear();
    let row = inventory.read(&lists, &[])["flows"][0].clone();
    assert_eq!(row["checked"], true);
    assert_eq!(row["locked"], true);
    assert_eq!(row["can_turn_on"], false);
    assert_eq!(row["can_turn_off"], false);
}

#[test]
fn catalog_template_ids_match_name_vectors() {
    let names: Value = serde_json::from_str(include_str!(
        "../../../../../test-vectors/ck-catalog-v1/names.json"
    ))
    .unwrap();
    let short = "@a/b";
    let hashed = "@cortexkit/a-very-long-package-name-that-needs-hashing";
    let lists = PersonaLists {
        catalog_flows: vec![ListedFlow {
            package: short.into(),
            need: Need::Recommended,
        }],
        ..Default::default()
    };
    let mut inventory = Inventory::default();
    for package in [hashed, "plain-flow"] {
        inventory.flows.insert(
            package.into(),
            FlowInfo {
                title: None,
                summary: None,
                modules: vec![],
                runs: None,
                template: false,
                state: State::Served,
            },
        );
    }
    let reply = inventory.read(&lists, &[]);
    for package in [short, hashed] {
        let row = reply["flows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["package"] == package)
            .unwrap();
        let vector = names["valid"]
            .as_array()
            .unwrap()
            .iter()
            .find(|vector| vector["canonical"] == package)
            .unwrap();
        assert_eq!(row["template_id"], vector["basal_id"], "{package}");
    }
    let plain = reply["other"]["flows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["package"] == "plain-flow")
        .unwrap();
    assert!(plain.get("template_id").is_none());
}

fn flow_change(fields: Value) -> RequestedChange {
    let mut change = json!({"kind":"flow", "id":"sample"});
    change
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    serde_json::from_value(change).unwrap()
}

#[test]
fn persona_flow_can_be_enabled_before_its_package_is_available() {
    let lists = lists();
    let inventory = Inventory::default();
    let off = flow_change(json!({"checked":false}));
    let stored = with_changes(&[], &inventory.validate(&lists, &[], &[off]).unwrap());
    let reply = inventory.read(&lists, &stored);
    assert_eq!(reply["flows"][0]["state"], "provider_missing");
    assert_eq!(reply["flows"][0]["can_turn_on"], true);
    let on = flow_change(json!({"checked":true}));
    inventory.validate(&lists, &stored, &[on]).unwrap();
}

#[test]
fn extra_flow_can_be_enabled_only_with_a_classified_package_and_its_modules() {
    let lists = PersonaLists::default();
    let templates = || {
        Some(
            serde_json::from_value(json!({"templates":[
                {"name":"sample", "version":1, "requires":{"modules":["test-module"]},
                    "params":[{"name":"tone", "required":true}], "made_by":{"agents":true}}
            ]}))
            .unwrap(),
        )
    };
    let mut inventory = Inventory::default();
    for (present, available) in [
        (BTreeSet::new(), false),
        (BTreeSet::from(["test-module"]), true),
    ] {
        add_flows(
            &mut inventory,
            templates(),
            &lists,
            &present,
            &BTreeSet::new(),
            State::Served,
        );
        let reply = inventory.read(&lists, &[]);
        let row = &reply["other"]["flows"][0];
        assert_eq!(row["can_turn_on"], available);
        assert_eq!(row["can_turn_off"], false);

        let changes = inventory.validate(&lists, &[], &[flow_change(json!({"checked":true}))]);
        if available {
            let saved = with_changes(&[], &changes.unwrap());
            let reply = inventory.read(&lists, &saved);
            assert_eq!(reply["other"]["flows"][0]["can_turn_on"], false);
            assert_eq!(reply["other"]["flows"][0]["can_turn_off"], true);
            inventory
                .validate(&lists, &saved, &[flow_change(json!({"checked":false}))])
                .unwrap();
        } else {
            assert_eq!(changes.unwrap_err().code, "flow_unavailable");
        }
    }
}

#[test]
fn flow_settings_are_still_accepted_and_preserved_but_not_projected() {
    let inventory = Inventory::default();
    let lists = lists();
    let change = flow_change(json!({"settings":{"tone":"short"}}));
    let saved = with_changes(&[], &inventory.validate(&lists, &[], &[change]).unwrap());
    let settings = json!({"tone":"short"}).as_object().cloned();
    assert_eq!(saved[0].settings, settings);
    assert!(inventory.read(&lists, &saved)["flows"][0]
        .get("settings")
        .is_none());

    let toggle = flow_change(json!({"checked":false}));
    let changes = inventory.validate(&lists, &saved, &[toggle]).unwrap();
    let toggled = with_changes(&saved, &changes);
    assert!(!toggled[0].checked);
    assert_eq!(toggled[0].settings, settings);
}

#[test]
fn enabled_flow_settings_refusal_rejects_settings_but_allows_toggles() {
    let inventory = Inventory::default();
    let lists = lists();
    let change = flow_change(json!({"settings":{"tone":"short"}, "checked":false}));
    let error = inventory
        .validate_with_flow_settings_policy(&lists, &[], &[change], true)
        .unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(error.message, super::FLOW_SETTINGS_REFUSED);

    let toggle = flow_change(json!({"checked":false}));
    let changes = inventory
        .validate_with_flow_settings_policy(&lists, &[], &[toggle], true)
        .unwrap();
    assert!(!with_changes(&[], &changes)[0].checked);
}

#[test]
fn flow_runs_is_omitted_if_basal_cannot_classify_the_declared_version() {
    let lists = lists();
    let choices = |row| Some(serde_json::from_value(json!({"templates":[row]})).unwrap());
    let other_version = choices(json!({
        "name":"sample", "version":2, "requires":{"modules":[]}, "params":[],
        "made_by":{"agents":true},
    }));
    let no_makers = choices(json!({
        "name":"sample", "version":1, "requires":{"modules":[]}, "params":[],
    }));
    let ineligible_template = choices(json!({
        "name":"sample", "version":1, "requires":{"modules":[]},
        "params":[{"name":"tone", "required":true}], "made_by":{},
    }));
    for (choices, basal_state, expected_state) in [
        (None, State::ProviderDown, "provider_down"),
        (other_version, State::Served, "needs_setup"),
        (no_makers, State::Served, "served"),
        (ineligible_template, State::Served, "served"),
    ] {
        let mut inventory = Inventory::default();
        add_flows(
            &mut inventory,
            choices,
            &lists,
            &BTreeSet::new(),
            &BTreeSet::new(),
            basal_state,
        );
        let reply = inventory.read(&lists, &[]);
        let row = &reply["flows"][0];
        assert_eq!(row["package"], "sample");
        assert_eq!(row["state"], expected_state);
        assert!(row.get("runs").is_none());
    }
}

#[test]
fn catalog_persona_flow_ids_follow_copy_receipts() {
    let ensured: CopyChanged = serde_json::from_str(include_str!(
        "../../../../../test-vectors/flow-copy-changed-v1/04-ensured-event.json"
    ))
    .unwrap();
    let removed: CopyChanged = serde_json::from_str(include_str!(
        "../../../../../test-vectors/flow-copy-changed-v1/05-turned-off-event.json"
    ))
    .unwrap();
    let scratch = ScratchDir::new("catalog-persona-flow-ids");
    let descriptor = dev_descriptor(
        "catalog-persona-flow-ids",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = open_migrated_for_tests(&descriptor).unwrap();
    store
        .seed_board_boot_agent_for_tests(&ensured.agent_id, "sample-session", AgentRole::Head)
        .unwrap();
    let agent = store.get_agent_row(&ensured.agent_id).unwrap().unwrap();
    let package = "@example/flow-watch";
    let lists = PersonaLists {
        catalog_flows: vec![ListedFlow {
            package: package.into(),
            need: Need::Recommended,
        }],
        ..Default::default()
    };
    let read = |lists: &PersonaLists, stored: &[AgentConfigurationItem]| {
        let mut inventory = Inventory {
            catalog_flow_status: store.catalog_flow_status(&agent.agent_id).unwrap(),
            ..Default::default()
        };
        inventory
            .read_persona_flow_inventory(&store, Some(&agent), lists, false)
            .unwrap();
        inventory.read(lists, stored)
    };

    assert_eq!(read(&lists, &[])["flows"][0]["flow_ids"], json!([]));
    assert_eq!(read(&lists, &[])["flows"][0]["state"], "provider_missing");
    store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO agent_catalog_flow_desired
                    (agent_id, package, desired, generation, answered, last_state)
                 VALUES (?1, ?2, 'on', 1, 1, 'ensured')",
                (&agent.agent_id, package),
            )
        })
        .unwrap();
    assert_eq!(
        read(&lists, &[])["flows"][0]["flow_ids"],
        json!([ensured.flow_id])
    );
    assert_eq!(read(&lists, &[])["flows"][0]["state"], "served");
    assert!(store.record_catalog_flow_copy(&ensured).unwrap());
    assert_eq!(
        read(&lists, &[])["flows"][0]["flow_ids"],
        json!([ensured.flow_id])
    );
    let stored = Item {
        kind: Flow,
        id: package,
        need: PersonaNeed::Optional,
        default_delivery: None,
        other: false,
    }
    .defaults();
    let unlisted = read(&PersonaLists::default(), &[stored]);
    assert_eq!(unlisted["flows"][0]["package"], package);
    assert!(unlisted["flows"][0].get("flow_ids").is_none());

    assert!(store.record_catalog_flow_copy(&removed).unwrap());
    assert_eq!(read(&lists, &[])["flows"][0]["flow_ids"], json!([]));
}
