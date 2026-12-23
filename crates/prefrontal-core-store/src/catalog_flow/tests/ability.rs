use super::*;

const ABILITY: &str = "@example/ability-watch";

fn row_for(agent: &str, ability: &str, package: &str) -> AbilityFlow {
    AbilityFlow {
        agent_id: agent.into(),
        ability: ability.into(),
        package: package.into(),
    }
}

fn give(store: &AlfonsoCoreStore, agent: &str) {
    assert!(store
        .replace_ability_flows(&[row_for(agent, ABILITY, PACKAGE)])
        .unwrap());
}

fn recommended() -> [ListedFlow; 1] {
    [ListedFlow {
        package: PACKAGE.into(),
        need: Need::Recommended,
    }]
}

fn save_choice(store: &AlfonsoCoreStore, agent: &str, checked: bool) {
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by)
                 VALUES (?1,'swe-head',1,3,'person')",
                [agent],
            )?;
            c.execute(
                "INSERT INTO agent_configuration_item(agent_id,kind,item_id,checked)
                 VALUES (?1,'flow',?2,?3)",
                params![agent, PACKAGE, checked],
            )
        })
        .unwrap();
}

fn saved_choice(store: &AlfonsoCoreStore, agent: &str) -> Option<bool> {
    store
        .agent_configuration(agent)
        .unwrap()?
        .items
        .iter()
        .find(|item| item.item_id == PACKAGE)
        .map(|item| item.checked)
}

fn answer(store: &AlfonsoCoreStore, send: &Send, answer: Answer) {
    assert!(store.settle_catalog_flow(send, answer, 4).unwrap());
}

fn ensured(store: &AlfonsoCoreStore, send: &Send) {
    answer(store, send, Answer::State(State::Ensured, None, None));
}

#[test]
fn ability_alone_turns_the_package_on_without_a_saved_configuration() {
    let scratch = crate::ScratchDir::new("ability-flow-alone");
    let store = open(&scratch);
    let agent = seed(&store, false);
    apply_read(&store);
    assert!(store.catalog_flow_agents().unwrap().is_empty());

    give(&store, &agent);
    assert_eq!(store.catalog_flow_agents().unwrap(), [agent.as_str()]);
    let send = claim(&store, &agent, &[]).expect("the ability turns the package on");
    assert_eq!(send.package, PACKAGE);
    assert!(send.ensure);
    assert!(!send.require_covered);
    ensured(&store, &send);
    assert!(store.agent_configuration(&agent).unwrap().is_none());

    let writes = store.writer_access_call_count();
    assert!(claim(&store, &agent, &[]).is_none());
    assert_eq!(
        store.writer_access_call_count(),
        writes,
        "the read-only look must see the ability row the write sees"
    );
}

#[test]
fn a_saved_off_does_not_win_over_the_ability_and_counts_again_after_it() {
    let scratch = crate::ScratchDir::new("ability-flow-saved-off");
    let store = open(&scratch);
    let agent = seed(&store, false);
    apply_read(&store);
    save_choice(&store, &agent, false);
    give(&store, &agent);

    let send = claim(&store, &agent, &recommended()).unwrap();
    assert!(send.ensure);
    answer(
        &store,
        &send,
        Answer::State(State::NotInstalled, None, None),
    );
    assert_eq!(saved_choice(&store, &agent), Some(false));
    store.retry_ability_flows([PACKAGE]).unwrap();
    let send = claim(&store, &agent, &recommended()).unwrap();
    assert!(send.ensure);
    ensured(&store, &send);

    assert!(store.replace_ability_flows(&[]).unwrap());
    let remove = claim(&store, &agent, &recommended()).expect("the saved off counts again");
    assert!(!remove.ensure);
    assert_eq!(saved_choice(&store, &agent), Some(false));
}

#[test]
fn a_package_there_only_through_the_ability_is_removed_once() {
    let scratch = crate::ScratchDir::new("ability-flow-removed");
    let store = open(&scratch);
    let agent = seed(&store, false);
    apply_read(&store);
    // Either of two abilities is enough to keep the package.
    let other = row_for(&agent, "@example/ability-also", PACKAGE);
    assert!(store
        .replace_ability_flows(&[row_for(&agent, ABILITY, PACKAGE), other.clone()])
        .unwrap());
    assert_eq!(
        store.agent_ability_flows(&agent).unwrap()[PACKAGE],
        other.ability
    );
    ensured(&store, &claim(&store, &agent, &[]).unwrap());
    give(&store, &agent);
    assert!(claim(&store, &agent, &[]).is_none());

    assert!(store.replace_ability_flows(&[]).unwrap());
    let remove = claim(&store, &agent, &[]).expect("the last ability row is gone");
    assert_eq!((remove.ensure, remove.generation), (false, 2));
    answer(&store, &remove, Answer::Removed(None));
    assert!(claim(&store, &agent, &[]).is_none());
    assert!(store.catalog_flow_agents().unwrap().is_empty());
}

#[test]
fn a_package_the_persona_recommends_stays_when_the_ability_goes() {
    let scratch = crate::ScratchDir::new("ability-flow-recommended");
    let store = open(&scratch);
    let agent = seed(&store, false);
    apply_read(&store);
    give(&store, &agent);
    ensured(&store, &claim(&store, &agent, &recommended()).unwrap());
    assert!(store.replace_ability_flows(&[]).unwrap());
    assert!(claim(&store, &agent, &recommended()).is_none());
    assert_eq!(row(&store, &agent, PACKAGE), ("on".into(), 1, true));
}

#[test]
fn installing_the_package_sends_a_waiting_or_refused_ability_once_more() {
    for (first, generation) in [
        (Answer::State(State::NotInstalled, None, None), 2),
        (Answer::Refused("module_missing".into()), 1),
    ] {
        let scratch = crate::ScratchDir::new("ability-flow-installed");
        let store = open(&scratch);
        let agent = seed(&store, false);
        apply_read(&store);
        give(&store, &agent);
        answer(&store, &claim(&store, &agent, &[]).unwrap(), first);
        assert!(claim(&store, &agent, &[]).is_none());

        store.retry_ability_flows(["@example/flow-other"]).unwrap();
        assert!(claim(&store, &agent, &[]).is_none());

        store.retry_ability_flows([PACKAGE]).unwrap();
        assert_eq!(
            claim_with(&store, &agent, &[], FlowTemplates::Unread),
            Claim::ReadTemplates
        );
        let again = claim(&store, &agent, &[]).expect("the package is installed now");
        assert_eq!((again.ensure, again.generation), (true, generation));
        ensured(&store, &again);
        assert!(claim(&store, &agent, &[]).is_none());

        // The copy runs, so another install has nothing to repeat.
        store.retry_ability_flows([PACKAGE]).unwrap();
        assert!(claim(&store, &agent, &[]).is_none());
    }
}

#[test]
fn an_ability_package_that_is_only_a_template_is_not_ensured() {
    let scratch = crate::ScratchDir::new("ability-flow-template");
    let store = open(&scratch);
    let agent = seed(&store, false);
    apply_read(&store);
    give(&store, &agent);
    let templates = [PACKAGE.to_owned()];
    assert_eq!(
        claim_with(&store, &agent, &[], FlowTemplates::Read(&templates)),
        Claim::Nothing
    );
    assert_eq!(row(&store, &agent, PACKAGE), ("absent".into(), 1, true));
}

#[test]
fn the_same_ability_list_twice_writes_nothing() {
    let scratch = crate::ScratchDir::new("ability-flow-same");
    let store = open(&scratch);
    let agent = seed(&store, false);
    let changes = store.change_feed().subscribe(Some(&["agent_ability_flow"]));
    let list = [
        row_for(&agent, ABILITY, PACKAGE),
        row_for(&agent, ABILITY, "@example/flow-other"),
    ];
    assert!(store.replace_ability_flows(&list).unwrap());
    assert!(changes.take().is_some());
    let [first, second] = list;
    assert!(!store
        .replace_ability_flows(&[second.clone(), first, second])
        .unwrap());
    assert!(changes.take().is_none());
}

#[test]
fn bad_ability_rows_do_not_block_the_good_ones() {
    let scratch = crate::ScratchDir::new("ability-flow-bad-rows");
    let store = open(&scratch);
    let agent = seed(&store, false);
    assert!(store
        .replace_ability_flows(&[
            row_for(&agent, ABILITY, "flow-without-scope"),
            row_for(&agent, ABILITY, "@example/Not_A_Name"),
            row_for(&agent, ABILITY, "@other/flow-watch"),
            row_for(&agent, "ability-without-scope", "@example/flow-other"),
            row_for("agent_unknown", ABILITY, PACKAGE),
            row_for(&agent, ABILITY, PACKAGE),
        ])
        .unwrap());
    let stored: Vec<(String, String)> = store
        .with_read(|c| {
            c.prepare("SELECT agent_id,package FROM agent_ability_flow")?
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
                .collect()
        })
        .unwrap();
    assert_eq!(stored, [(agent, PACKAGE.to_owned())]);
}

#[test]
fn an_ability_package_never_requires_install_coverage() {
    let scratch = crate::ScratchDir::new("ability-flow-covered");
    let store = open(&scratch);
    let agent = seed(&store, false);
    apply_read(&store);
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by)
                 VALUES (?1,?2,1,3,'system')",
                [agent.as_str(), catalog_reconcile::SWE_HEAD_CATALOG_PERSONA],
            )?;
            c.execute(
                "INSERT INTO swe_head_catalog_rollout(agent_id,at_ms,persona_version,covered)
                 VALUES (?1,1,'1.0.0',1)",
                [&agent],
            )
        })
        .unwrap();
    let default = claim(&store, &agent, &recommended()).unwrap();
    assert!(default.require_covered, "a persona default still does");
    give(&store, &agent);
    assert!(
        !claim(&store, &agent, &recommended())
            .unwrap()
            .require_covered
    );
}
