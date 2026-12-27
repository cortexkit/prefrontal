use std::collections::BTreeSet;

use prefrontal_base::persona::manifest::{PersonaNeed, PersonaSkill, SkillDelivery};
use prefrontal_core_store::agent_configuration::{
    AgentConfigurationItem, ConfigurationDelivery, ConfigurationItemChange, ConfigurationItemKind,
};
use serde_json::{json, Value};

use super::*;
use crate::agent_configuration::model::Inventory;
use crate::agent_configuration::RequestedChange;

impl CatalogSkills {
    pub(in crate::agent_configuration::model) fn add_test_package(
        &mut self,
        package: String,
        skill: ServedSkill,
    ) {
        use skill_inventory::{
            PackageInstallation, PackageMember, PackageRevision, SkillMetadata, VerifiedDisplay,
        };
        self.packages.push(PackagePin::Member {
            member: PackageMember {
                package: package.clone(),
                member_key: "skill".into(),
            },
            installation: PackageInstallation::Installed {
                revision: PackageRevision {
                    version: "1.0.0".into(),
                    manifest_sha256: "1".repeat(64),
                    archive_sha256: "2".repeat(64),
                },
                metadata: SkillMetadata {
                    readable_title: skill.title.clone(),
                    description: String::new(),
                },
                display: VerifiedDisplay::default(),
            },
        });
        self.served.insert(package, skill);
    }
}

fn served(standalone: bool) -> ServedSkill {
    ServedSkill {
        incarnation: Some("incarnation-a".into()),
        standalone,
        ..Default::default()
    }
}

fn row(id: &str, checked: bool, delivery: Option<ConfigurationDelivery>) -> AgentConfigurationItem {
    AgentConfigurationItem {
        kind: ConfigurationItemKind::Skill,
        item_id: id.into(),
        incarnation: None,
        checked,
        delivery,
        served_by: None,
        unticked_tools: None,
        settings: None,
    }
}

fn listed(id: &str, need: PersonaNeed, default_delivery: SkillDelivery) -> PersonaSkill {
    PersonaSkill {
        skill: id.into(),
        need,
        default_delivery,
    }
}

fn change(value: Value) -> RequestedChange {
    serde_json::from_value(value).unwrap()
}

fn skill_rows(read: &Value) -> Vec<&Value> {
    read["skills"]
        .as_array()
        .unwrap()
        .iter()
        .chain(read["other"]["skills"].as_array().unwrap())
        .collect()
}

fn ids<'a>(rows: impl IntoIterator<Item = &'a &'a Value>) -> BTreeSet<String> {
    rows.into_iter()
        .map(|row| row["id"].as_str().unwrap().to_owned())
        .collect()
}

fn pinned(id: &str) -> AgentConfigurationItem {
    row(id, true, Some(ConfigurationDelivery::Pinned))
}

#[test]
fn pins_past_the_limit_count_as_search_with_the_same_survivors_in_plan_read_and_uses() {
    let mut inventory = Inventory::default();
    let mut lists = PersonaLists::default();
    let mandatory: Vec<String> = (0..56)
        .map(|index| format!("@example/mandatory-{index:02}"))
        .collect();
    for id in &mandatory {
        lists
            .skills
            .push(listed(id, PersonaNeed::Mandatory, SkillDelivery::Pinned));
        lists.explicit_skills.insert(id.clone());
        inventory
            .catalog
            .add_test_package(id.clone(), served(false));
    }
    let default_pin = "@example/default-pin";
    lists.skills.push(listed(
        default_pin,
        PersonaNeed::Recommended,
        SkillDelivery::Pinned,
    ));
    lists.explicit_skills.insert(default_pin.into());
    inventory
        .catalog
        .add_test_package(default_pin.into(), served(false));
    // Unpadded numbers, so byte order (pin-10 before pin-9) differs from
    // numeric order, and rows are stored in reverse so neither decides rank.
    let explicit: Vec<String> = (0..200)
        .map(|index| format!("@example/pin-{index}"))
        .collect();
    for id in &explicit {
        inventory.catalog.add_test_package(id.clone(), served(true));
    }
    let stored: Vec<_> = explicit.iter().rev().map(|id| pinned(id)).collect();

    let mut by_name = explicit.clone();
    by_name.sort();
    let surviving: Vec<String> = mandatory
        .iter()
        .chain(&by_name[..PIN_LIMIT - mandatory.len()])
        .cloned()
        .collect();
    let surviving_set: BTreeSet<String> = surviving.iter().cloned().collect();
    let over_limit: BTreeSet<String> = by_name[PIN_LIMIT - mandatory.len()..]
        .iter()
        .cloned()
        .chain([default_pin.to_owned()])
        .collect();

    let pins = inventory.catalog.effective(&lists, &stored);
    assert_eq!(pins.surviving, surviving);
    assert_eq!(pins.explicit, 200);
    // The use report is the persona plus each surviving pin.
    assert_eq!(1 + pins.surviving.len(), 201);

    let plan = inventory.head_selection(&lists, &stored).unwrap();
    assert_eq!(
        plan.pinned_skills.keys().cloned().collect::<BTreeSet<_>>(),
        surviving_set
    );

    let read = inventory.read(&lists, &stored);
    let rows = skill_rows(&read);
    let read_pins: Vec<_> = rows
        .iter()
        .filter(|row| row["delivery"] == "pinned" && row.get("over_limit").is_none())
        .collect();
    assert_eq!(ids(read_pins), surviving_set);
    let read_over: Vec<_> = rows
        .iter()
        .filter(|row| row["over_limit"] == true)
        .collect();
    assert!(read_over
        .iter()
        .all(|row| row["delivery"] == "pinned" && row["notice"].is_string()));
    assert_eq!(ids(read_over), over_limit);
}

#[test]
fn only_a_write_raising_explicit_pins_past_the_limit_is_refused() {
    let lists = PersonaLists::default();
    let mut inventory = Inventory::default();
    let id = |index: usize| format!("@example/pin-{index:03}");
    for index in 0..=PIN_LIMIT {
        inventory.catalog.add_test_package(id(index), served(true));
    }
    let pin =
        |index: usize| change(json!({"kind": "skill", "id": id(index), "delivery": "pinned"}));

    let stored: Vec<_> = (0..PIN_LIMIT - 1).map(|index| pinned(&id(index))).collect();
    let accepted = inventory
        .validate(&lists, &stored, &[pin(PIN_LIMIT - 1)])
        .unwrap();
    assert_eq!(accepted.len(), 1);

    let stored: Vec<_> = (0..PIN_LIMIT).map(|index| pinned(&id(index))).collect();
    let refused = inventory
        .validate(&lists, &stored, &[pin(PIN_LIMIT)])
        .unwrap_err();
    assert_eq!(refused.code, "catalog_pin_limit");
    assert_eq!(refused.detail.unwrap()["most"], 200);

    // Rows stored before the limit existed can sit above it; a write that
    // doesn't add to them still goes through.
    let stored: Vec<_> = (0..=PIN_LIMIT).map(|index| pinned(&id(index))).collect();
    let unpinned = inventory
        .validate(
            &lists,
            &stored,
            &[change(
                json!({"kind": "skill", "id": id(0), "delivery": "search"}),
            )],
        )
        .unwrap();
    assert_eq!(unpinned.len(), 1);

    // Dormant rows (served only as another package's dependency, not listed)
    // don't count: 150 visible plus 60 dormant pins accept a 151st.
    let mut inventory = Inventory::default();
    for index in 0..=150 {
        inventory.catalog.add_test_package(id(index), served(true));
    }
    let dormant = |index: usize| format!("@example/dependency-{index:02}");
    for index in 0..60 {
        inventory
            .catalog
            .add_test_package(dormant(index), served(false));
    }
    let stored: Vec<_> = (0..150)
        .map(|index| pinned(&id(index)))
        .chain((0..60).map(|index| pinned(&dormant(index))))
        .collect();
    assert_eq!(inventory.catalog.effective(&lists, &stored).explicit, 150);
    inventory.validate(&lists, &stored, &[pin(150)]).unwrap();
}

#[test]
fn off_applies_to_reachable_catalog_skills_only_and_is_stored_unchecked_without_delivery() {
    let mut inventory = Inventory::default();
    let mut lists = PersonaLists::default();
    let standalone = "@example/standalone";
    let mandatory = "@example/mandatory";
    inventory
        .catalog
        .add_test_package(standalone.into(), served(true));
    inventory
        .catalog
        .add_test_package(mandatory.into(), served(false));
    lists.skills.push(listed(
        mandatory,
        PersonaNeed::Mandatory,
        SkillDelivery::Pinned,
    ));
    inventory
        .skills
        .insert("fixture-extra".into(), Some("Extra fixture skill".into()));

    let off = |stored: &[AgentConfigurationItem], value: Value| {
        inventory
            .validate(&lists, stored, &[change(value)])
            .unwrap()
    };
    let stored_off = vec![ConfigurationItemChange::Set(AgentConfigurationItem {
        incarnation: Some("incarnation-a".into()),
        ..row(standalone, false, None)
    })];
    assert_eq!(
        off(
            &[],
            json!({"kind": "skill", "id": standalone, "delivery": "off"})
        ),
        stored_off
    );
    assert_eq!(
        off(
            &[],
            json!({"kind": "skill", "id": standalone, "checked": false})
        ),
        stored_off
    );

    // With no row a catalog skill is never off; a stored unchecked row is off
    // whatever delivery an older version left in it, while a non-catalog row
    // keeps reading as before.
    let fresh = inventory.read(&lists, &[]);
    let rows = skill_rows(&fresh);
    let row_for =
        |rows: &[&Value], id: &str| (*rows.iter().find(|row| row["id"] == id).unwrap()).clone();
    assert_eq!(row_for(&rows, standalone)["delivery"], "search");
    assert_eq!(row_for(&rows, standalone)["checked"], true);
    let legacy = [
        row(standalone, false, Some(ConfigurationDelivery::Pinned)),
        row("fixture-extra", false, Some(ConfigurationDelivery::Pinned)),
    ];
    let read = inventory.read(&lists, &legacy);
    let rows = skill_rows(&read);
    let catalog = row_for(&rows, standalone);
    assert_eq!(catalog["checked"], false);
    assert_eq!(catalog["delivery"], "off");
    assert_eq!(catalog["deliveries"], json!(["pinned", "search", "off"]));
    let file = row_for(&rows, "fixture-extra");
    assert_eq!(file["checked"], false);
    assert_eq!(file["delivery"], "pinned");
    assert_eq!(file["deliveries"], json!(["pinned", "search"]));
    let plan = inventory.head_selection(&lists, &legacy).unwrap();
    assert!(!plan.pinned_skills.contains_key(standalone));

    // `checked: true` alone puts an off item back to its default; a delivery
    // without `checked` turns it back on with that delivery.
    assert_eq!(
        off(
            &legacy,
            json!({"kind": "skill", "id": standalone, "checked": true})
        ),
        vec![ConfigurationItemChange::Remove {
            kind: ConfigurationItemKind::Skill,
            item_id: standalone.into(),
        }]
    );
    assert!(off(
        &[],
        json!({"kind": "skill", "id": standalone, "checked": true})
    )
    .is_empty());
    let repinned = off(
        &legacy,
        json!({"kind": "skill", "id": standalone, "delivery": "pinned"}),
    );
    let ConfigurationItemChange::Set(repinned) = &repinned[0] else {
        panic!("expected a stored choice");
    };
    assert!(repinned.checked);
    assert_eq!(repinned.delivery, Some(ConfigurationDelivery::Pinned));
    assert_eq!(
        inventory.read(&lists, std::slice::from_ref(repinned))["other"]["skills"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == standalone)
            .unwrap()["delivery"],
        "pinned"
    );

    let refused = |value: Value| {
        inventory
            .validate(&lists, &[], &[change(value)])
            .unwrap_err()
            .code
    };
    assert_eq!(
        refused(json!({"kind": "skill", "id": standalone, "checked": false, "delivery": "pinned"})),
        "invalid_params"
    );
    assert_eq!(
        refused(json!({"kind": "skill", "id": standalone, "checked": true, "delivery": "off"})),
        "invalid_params"
    );
    assert_eq!(
        refused(json!({"kind": "skill", "id": mandatory, "delivery": "off"})),
        "item_locked"
    );
    assert_eq!(
        refused(json!({"kind": "skill", "id": mandatory, "delivery": "search"})),
        "item_locked"
    );
    assert!(off(
        &[],
        json!({"kind": "skill", "id": mandatory, "delivery": "pinned"})
    )
    .is_empty());
    assert_eq!(
        refused(json!({"kind": "skill", "id": "fixture-extra", "delivery": "off"})),
        "delivery_not_allowed"
    );
}

#[test]
fn dormant_and_unserved_rows_are_left_out_and_a_missing_listed_skill_carries_a_notice() {
    let mut inventory = Inventory::default();
    let mut lists = PersonaLists::default();
    let standalone = "@example/standalone";
    let dependency = "@example/dependency";
    let missing = "@example/listed-missing";
    let blocked = "@example/listed-blocked";
    inventory
        .catalog
        .add_test_package(standalone.into(), served(true));
    inventory
        .catalog
        .add_test_package(dependency.into(), served(false));
    inventory.catalog.blocked.insert(blocked.into());
    for id in [missing, blocked] {
        lists
            .skills
            .push(listed(id, PersonaNeed::Recommended, SkillDelivery::Pinned));
        lists.explicit_skills.insert(id.into());
    }
    let stored = [
        pinned(standalone),
        pinned(dependency),
        pinned("@example/uninstalled"),
        pinned(missing),
    ];

    let read = inventory.read(&lists, &stored);
    let rows = skill_rows(&read);
    assert_eq!(
        ids(&rows),
        BTreeSet::from([standalone.into(), missing.into(), blocked.into()])
    );
    let row_for = |id: &str| *rows.iter().find(|row| row["id"] == id).unwrap();
    assert_eq!(row_for(standalone)["delivery"], "pinned");
    for (id, flag) in [(missing, "not_installed"), (blocked, "blocked")] {
        let row = row_for(id);
        assert_eq!(row[flag], true, "{row}");
        assert_eq!(row["checked"], false);
        assert_eq!(row["delivery"], Value::Null);
        assert_eq!(row["deliveries"], json!([]));
        assert!(!row["notice"].as_str().unwrap().is_empty(), "{row}");
    }

    let plan = inventory.head_selection(&lists, &stored).unwrap();
    assert_eq!(
        plan.pinned_skills.keys().cloned().collect::<BTreeSet<_>>(),
        BTreeSet::from([standalone.to_owned()])
    );
    assert_eq!(inventory.catalog.effective(&lists, &stored).explicit, 1);

    let refused = |id: &str, value: Value| {
        let mut value = value;
        value["kind"] = json!("skill");
        value["id"] = json!(id);
        inventory
            .validate(&lists, &stored, &[change(value)])
            .unwrap_err()
            .code
    };
    assert_eq!(
        refused(dependency, json!({"checked": false})),
        "invalid_params"
    );
    assert_eq!(
        refused("@example/uninstalled", json!({"delivery": "search"})),
        "invalid_params"
    );
    assert_eq!(
        refused(missing, json!({"checked": true})),
        "item_not_installed"
    );
    assert_eq!(
        refused(blocked, json!({"delivery": "pinned"})),
        "item_not_installed"
    );

    // A dormant row applies again once the persona lists its skill.
    lists.skills.push(listed(
        dependency,
        PersonaNeed::Optional,
        SkillDelivery::Search,
    ));
    lists.explicit_skills.insert(dependency.into());
    let plan = inventory.head_selection(&lists, &stored).unwrap();
    assert!(plan.pinned_skills.contains_key(dependency));
}

#[test]
fn an_unready_persona_reads_its_stored_choices_with_no_persona_lists() {
    let mut inventory = Inventory::default();
    let lists = PersonaLists::default();
    for (id, standalone) in [
        ("@example/pinned", true),
        ("@example/off", true),
        ("@example/dependency", false),
    ] {
        inventory
            .catalog
            .add_test_package(id.into(), served(standalone));
    }
    let stored = [
        pinned("@example/pinned"),
        row("@example/off", false, None),
        pinned("@example/dependency"),
    ];
    let read = inventory.read(&lists, &stored);
    for field in ["capabilities", "flows", "skills"] {
        assert_eq!(read[field], json!([]), "{field}");
    }
    let other = read["other"]["skills"].as_array().unwrap();
    let delivery = |id: &str| {
        other
            .iter()
            .find(|row| row["id"] == id)
            .map(|row| row["delivery"].clone())
    };
    assert_eq!(delivery("@example/pinned"), Some(json!("pinned")));
    assert_eq!(delivery("@example/off"), Some(json!("off")));
    assert_eq!(delivery("@example/dependency"), None);
    assert_eq!(
        inventory.catalog.effective(&lists, &stored).surviving,
        vec!["@example/pinned".to_owned()]
    );
}
