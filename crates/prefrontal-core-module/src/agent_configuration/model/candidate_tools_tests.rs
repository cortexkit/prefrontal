use super::*;

const TAG: &str = "code.read/v1";

fn candidate(state: State, names: &[&str]) -> Candidate {
    Candidate {
        tools: names
            .iter()
            .map(|name| Tool {
                name: (*name).into(),
                codemode: true,
                classic: true,
            })
            .collect(),
        state,
        can_defer: true,
        guide: None,
    }
}

/// One capability with two readable modules, one module whose catalog gave
/// no tools, and one module that isn't installed.
fn inventory() -> Inventory {
    let mut inventory = Inventory {
        codemode: true,
        ..Inventory::default()
    };
    inventory.capabilities.insert(
        TAG.into(),
        BTreeMap::from([
            (
                "mod-a".into(),
                candidate(State::Served, &["read", "outline"]),
            ),
            ("mod-b".into(), candidate(State::Served, &["grep"])),
            ("mod-down".into(), candidate(State::CatalogUnavailable, &[])),
            (
                "mod-missing".into(),
                candidate(State::ProviderMissing, &["gone"]),
            ),
        ]),
    );
    inventory.preferred.insert(TAG.into(), "mod-a".into());
    inventory
}

fn saved(served_by: &str, unticked: &[&str]) -> AgentConfigurationItem {
    AgentConfigurationItem {
        kind: Capability,
        item_id: TAG.into(),
        incarnation: None,
        checked: true,
        delivery: None,
        served_by: Some(served_by.into()),
        unticked_tools: Some(unticked.iter().map(|name| (*name).into()).collect()),
        settings: None,
    }
}

fn row(inventory: &Inventory, stored: &[AgentConfigurationItem]) -> Value {
    let reply = inventory.read(&PersonaLists::default(), stored);
    reply["other"]["capabilities"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["tag"] == TAG)
        .unwrap()
        .clone()
}

fn change(fields: Value) -> RequestedChange {
    let mut change = json!({"kind":"capability", "id":TAG});
    change
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    serde_json::from_value(change).unwrap()
}

#[test]
fn candidate_tools_lists_every_readable_candidate() {
    let row = row(&inventory(), &[saved("mod-a", &["outline"])]);
    assert_eq!(row["served_by"], "mod-a");
    assert_eq!(row["candidates"], json!(["mod-a", "mod-b", "mod-down"]));
    assert_eq!(
        row["tools"],
        json!([{"name":"read", "unticked":false}, {"name":"outline", "unticked":true}])
    );
    assert_eq!(
        row["candidate_tools"],
        json!({
            "mod-a": [{"name":"read", "unticked":false}, {"name":"outline", "unticked":true}],
            "mod-b": [{"name":"grep", "unticked":false}],
        })
    );
    assert_eq!(row["candidate_tools"]["mod-a"], row["tools"]);
}

#[test]
fn candidate_tools_leaves_out_a_serving_module_without_readable_tools() {
    let row = row(&inventory(), &[saved("mod-down", &[])]);
    assert_eq!(row["served_by"], "mod-down");
    assert_eq!(row["tools"], json!([]));
    let modules: Vec<_> = row["candidate_tools"]
        .as_object()
        .unwrap()
        .keys()
        .cloned()
        .collect();
    assert_eq!(modules, ["mod-a", "mod-b"]);
}

#[test]
fn configure_checks_unticked_tools_against_the_new_serving_module() {
    let inventory = inventory();
    let lists = PersonaLists::default();
    let stored = [saved("mod-a", &["outline"])];

    let changes = inventory
        .validate(
            &lists,
            &stored,
            &[change(
                json!({"served_by":"mod-b", "unticked_tools":["grep"]}),
            )],
        )
        .unwrap();
    let after = with_changes(&stored, &changes);
    assert_eq!(after, [saved("mod-b", &["grep"])]);
    let row = row(&inventory, &after);
    assert_eq!(row["served_by"], "mod-b");
    assert_eq!(row["tools"], json!([{"name":"grep", "unticked":true}]));
    assert_eq!(row["candidate_tools"]["mod-b"], row["tools"]);
    assert_eq!(
        row["candidate_tools"]["mod-a"],
        json!([{"name":"read", "unticked":false}, {"name":"outline", "unticked":false}])
    );

    // `outline` belongs only to the module being replaced.
    let refused = inventory
        .validate(
            &lists,
            &stored,
            &[change(
                json!({"served_by":"mod-b", "unticked_tools":["outline"]}),
            )],
        )
        .unwrap_err();
    assert_eq!(refused.code, "invalid_params");
}
