use super::*;
use prefrontal_core_store::catalog_flow::AbilityFlow;

const ABILITY: &str = "@example/ability-watch";

fn give(runtime: &ManagerRuntime, agent: &str) {
    assert!(runtime
        .store
        .replace_ability_flows(&[AbilityFlow {
            agent_id: agent.into(),
            ability: ABILITY.into(),
            package: PACKAGE.into(),
        }])
        .unwrap());
}

fn methods(basal: &Basal) -> Vec<String> {
    let calls = basal.calls.lock().unwrap();
    calls
        .iter()
        .map(|call| call["method"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test(start_paused = true)]
async fn an_ability_turned_on_and_off_wakes_the_follower() {
    let _fixture = test_support::use_configuration_fixture(true);
    let root = ScratchDir::new("ability-flow-follower");
    let runtime = open(&root);
    let agent = seed(&runtime);
    apply_read(&runtime);
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));
    let (_selection, selections) = watch::channel(0);
    let mut follower = Box::pin(runtime.follow_catalog_flow_changes(selections, &client));
    assert!(poll!(&mut follower).is_pending());

    basal.reply(Reply::Result(json!({"templates": []})));
    basal.reply(ensured(1));
    give(&runtime, &agent);
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(methods(&basal), ["flow.templates", "flow.instance.ensure"]);
    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());

    basal.reply(Reply::Result(
        json!({"flow_id": "copy", "generation": 2, "removed": true}),
    ));
    assert!(runtime.store.replace_ability_flows(&[]).unwrap());
    assert!(poll!(&mut follower).is_pending());
    assert_eq!(
        methods(&basal)[2..],
        ["flow.instance.remove".to_owned()],
        "one removal"
    );
}

/// The person never sees an approval or a refused setup for a package that
/// turns out to need a setting: it is left out like a persona's own.
#[tokio::test(start_paused = true)]
async fn an_ability_package_that_needs_a_setting_is_not_ensured() {
    let _fixture = test_support::use_configuration_fixture(true);
    let root = ScratchDir::new("ability-flow-needs-setting");
    let runtime = open(&root);
    let agent = seed(&runtime);
    apply_read(&runtime);
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));
    give(&runtime, &agent);
    basal.reply(Reply::Result(json!({"templates": [{
        "name": "example--flow-watch", "version": 1, "requires": {"modules": []},
        "params": [{"name": "tone", "required": true}],
    }]})));
    let (_, projection) = runtime.store.catalog_projection_version();
    let read = read_templates(&client, projection).await;
    let waits = runtime
        .advance_catalog_flows(&agent, &mut Retries::new(), &client, Some(&read))
        .await
        .unwrap();
    assert!(!waits);
    assert_eq!(methods(&basal), ["flow.templates"]);
}

#[tokio::test(start_paused = true)]
async fn an_ability_automation_shows_its_ability_and_refuses_changes() {
    let _fixture = test_support::use_configuration_fixture(true);
    let root = ScratchDir::new("ability-flow-configuration");
    let runtime = open(&root);
    let agent = seed(&runtime);
    apply_read(&runtime);
    let rows = || async {
        let reply = runtime
            .read_agent_configuration(ReadRequest {
                agent_id: agent.clone(),
            })
            .await
            .unwrap();
        [&reply["flows"], &reply["other"]["flows"]]
            .into_iter()
            .flat_map(|rows| rows.as_array().unwrap().clone())
            .collect::<Vec<_>>()
    };
    assert!(rows()
        .await
        .iter()
        .all(|row| row.get("from_ability").is_none() && row["package"] != PACKAGE));

    give(&runtime, &agent);
    // Before the package is installed, and after.
    for installed in [false, true] {
        if installed {
            test_support::publish_flow_fixture(&runtime, PACKAGE, Some("Sample summary")).await;
        }
        let rows = rows().await;
        let (ours, others): (Vec<_>, Vec<_>) =
            rows.iter().partition(|row| row["package"] == PACKAGE);
        assert_eq!(ours.len(), 1, "{rows:?}");
        let row = ours[0];
        assert_eq!(row["from_ability"], ABILITY);
        assert_eq!(row["locked"], true);
        assert_eq!(row["checked"], true);
        assert_eq!(row["can_turn_on"], false);
        assert_eq!(row["can_turn_off"], false);
        assert_eq!(row.get("summary").is_some(), installed);
        assert!(others.iter().all(|row| row.get("from_ability").is_none()));
    }

    let change = |checked: bool| {
        let mut request = turn_on(&agent, "ability-change");
        let Change::Local(change) = &mut request.changes[0] else {
            panic!("a flow change uses the local configuration request format");
        };
        change.checked = Some(checked);
        request
    };
    for checked in [true, false] {
        let refused = runtime.configure_agent(change(checked)).await.unwrap_err();
        assert_eq!(refused.code, "item_locked");
    }
    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());

    assert!(runtime.store.replace_ability_flows(&[]).unwrap());
    let mut on = Box::pin(runtime.configure_agent(change(true)));
    assert!(poll!(&mut on).is_pending(), "the person decides again");
}

#[test]
fn an_ability_automation_has_one_row_when_automations_lists_the_package_too() {
    use super::super::super::{inventory::add_flows, PersonaLists};
    use std::collections::BTreeSet;

    let root = ScratchDir::new("ability-flow-one-row");
    let runtime = open(&root);
    let agent = seed(&runtime);
    give(&runtime, &agent);
    let agent = runtime.store.get_agent_row(&agent).unwrap().unwrap();
    let lists = PersonaLists::default();
    let mut inventory = super::super::super::model::Inventory::default();
    add_flows(
        &mut inventory,
        Some(
            serde_json::from_value(json!({"templates": [{
                "name": "example--flow-watch", "version": 1,
                "requires": {"modules": []}, "params": [], "made_by": {},
            }]}))
            .unwrap(),
        ),
        &lists,
        &BTreeSet::new(),
        &BTreeSet::new(),
        super::super::super::model::State::Served,
    );
    runtime
        .read_catalog_flow_inventory(&mut inventory, Some(&agent))
        .unwrap();
    let reply = inventory.read(&lists, &[]);
    assert_eq!(reply["other"]["flows"], json!([]));
    let rows = reply["flows"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["package"], PACKAGE);
}
