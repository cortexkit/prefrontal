use super::*;
use crate::agent_registry::{
    AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
};

mod ability;

const PACKAGE: &str = "@example/flow-watch";

fn open(scratch: &crate::ScratchDir) -> AlfonsoCoreStore {
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        "catalog-flow",
        scratch.join("db.sqlite").to_string_lossy(),
    ))
    .unwrap()
}

fn seed(store: &AlfonsoCoreStore, legacy_instance: bool) -> String {
    seed_in_project(store, legacy_instance, "project")
}

fn seed_in_project(store: &AlfonsoCoreStore, legacy_instance: bool, project: &str) -> String {
    let machine = store.ensure_local_machine_binding().unwrap();
    let row = CreateAgentRow {
        name: "head".into(),
        tag: "fixture".into(),
        role: AgentRole::Head,
        project_id: Some(project.into()),
        workspace_id: None,
        persona_ref: None,
        residence: AgentResidence {
            machine_id: machine.machine_id,
            harness: ResidenceHarness::OpenCode2,
            address_json: format!(r#"{{"session":"ses_fixture_{project}"}}"#),
            epoch: 0,
            state: ResidenceState::Live,
        },
        created_at_ms: 1,
    };
    let agent = if legacy_instance {
        store.claim_for_create(&row, Some("ws-catalog-flow"))
    } else {
        store.create_agent_row(&row)
    }
    .unwrap()
    .agent_id;
    store.with_conn(|c| c.execute(
        "INSERT INTO entorhinal_residence (agent_id,status,epoch,observed_at_ms) VALUES (?1,'held_here',1,1)", [&agent],
    )).unwrap();
    agent
}

fn apply_read(store: &AlfonsoCoreStore) {
    store
        .reconcile_catalog_selections(Default::default(), 1)
        .unwrap();
}

fn claim(store: &AlfonsoCoreStore, agent: &str, list: &[ListedFlow]) -> Option<Send> {
    store
        .claim_catalog_flow(
            &FlowSelection {
                agent,
                inputs: &store.catalog_plan_inputs(agent).unwrap(),
                projection: store.catalog_projection_version().1,
                listed: Some(list),
                fallback_persona: "swe-head",
            },
            &BTreeMap::new(),
        )
        .unwrap()
}

fn begin(store: &AlfonsoCoreStore, agent: &str, key: &str) -> TurnOnOutcome {
    store
        .begin_catalog_flow_turn_on(TurnOn {
            selection: FlowSelection {
                agent,
                inputs: &store.catalog_plan_inputs(agent).unwrap(),
                projection: store.catalog_projection_version().1,
                listed: Some(&[]),
                fallback_persona: "swe-head",
            },
            package: PACKAGE,
            request_key: key,
            expected_revision: 0,
        })
        .unwrap()
}

#[test]
fn quiet_catalog_flow_roster_and_backoff_do_not_take_writer() {
    let scratch = crate::ScratchDir::new("catalog-flow-quiet-roster");
    let store = open(&scratch);
    apply_read(&store);
    let list = [ListedFlow {
        package: PACKAGE.into(),
        need: Need::Mandatory,
    }];
    for n in 0..16 {
        let agent = seed_in_project(&store, false, &format!("project-{n}"));
        let first = claim(&store, &agent, &list).expect("materialize the mandatory default");
        assert!(first.ensure);
        assert!(store
            .settle_catalog_flow(&first, Answer::State(State::Ensured, None, None), 2)
            .unwrap());
    }
    let roster = store.catalog_flow_agents().unwrap();
    assert_eq!(roster.len(), 16);
    let before = store.writer_access_call_count();
    for agent in &roster {
        assert!(claim(&store, agent, &list).is_none());
    }
    assert_eq!(
        store.writer_access_call_count() - before,
        0,
        "settled residents must not enter the writer"
    );

    // Dropping a package from the installed manifest still materializes a remove.
    let agent = &roster[0];
    let remove = claim(&store, agent, &[]).expect("retire the omitted package");
    assert!(!remove.ensure);
    let inputs = store.catalog_plan_inputs(agent).unwrap();
    let selection = FlowSelection {
        agent,
        inputs: &inputs,
        projection: store.catalog_projection_version().1,
        listed: None,
        fallback_persona: "swe-head",
    };
    let before = store.writer_access_call_count();
    let skip = BTreeMap::from([(PACKAGE.to_owned(), remove.generation)]);
    assert!(store
        .claim_catalog_flow(&selection, &skip)
        .unwrap()
        .is_none());
    assert_eq!(
        store.writer_access_call_count(),
        before,
        "backoff must not enter the writer"
    );
    let retry = store
        .claim_catalog_flow(&selection, &BTreeMap::new())
        .unwrap()
        .expect("send when backoff ends");
    assert_eq!(retry.generation, remove.generation);
    assert_eq!(retry.attempt, remove.attempt + 1);
    assert_eq!(store.writer_access_call_count(), before + 1);

    let agent = &roster[1];
    store.with_conn(|c| {
        c.execute("INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by)
                   VALUES (?1,'swe-head',1,3,'person')", [agent])?;
        c.execute("INSERT INTO agent_configuration_item(agent_id,kind,item_id,checked)
                   VALUES (?1,'flow',?2,0)", params![agent, PACKAGE])?;
        Ok(())
    }).unwrap();
    let recommended = [ListedFlow {
        package: PACKAGE.into(),
        need: Need::Recommended,
    }];
    let remove = claim(&store, agent, &recommended).expect("apply an explicit off choice");
    assert!(!remove.ensure);
}

#[test]
fn catalog_flow_claim_rechecks_residence_and_revision_after_the_read() {
    let scratch = crate::ScratchDir::new("catalog-flow-read-write-race");
    let store = open(&scratch);
    apply_read(&store);
    let list = [ListedFlow {
        package: PACKAGE.into(),
        need: Need::Mandatory,
    }];
    for (project, supersede) in [
        (
            "moving",
            "UPDATE entorhinal_residence SET moving=1 WHERE agent_id=?1",
        ),
        (
            "revised",
            "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by)
                     VALUES (?1,'new-persona',1,2,'person')",
        ),
    ] {
        let agent = seed_in_project(&store, false, project);
        let selection = FlowSelection {
            agent: &agent,
            inputs: &store.catalog_plan_inputs(&agent).unwrap(),
            projection: store.catalog_projection_version().1,
            listed: Some(&list),
            fallback_persona: "swe-head",
        };
        let claim = || {
            store
                .claim_catalog_flow(&selection, &BTreeMap::new())
                .unwrap()
        };
        std::thread::scope(|scope| {
            let attempt = store
                .with_conn(|c| {
                    let before = store.writer_access_call_count();
                    let attempt = scope.spawn(claim);
                    // The counter increments before locking the writer. Once it
                    // advances, the claim has passed the read and is waiting to write.
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                    while store.writer_access_call_count() == before {
                        assert!(
                            std::time::Instant::now() < deadline,
                            "claim did not reach the writer"
                        );
                        std::thread::yield_now();
                    }
                    c.execute(supersede, [&agent])?;
                    Ok(attempt)
                })
                .unwrap();
            assert!(attempt.join().unwrap().is_none(), "{project}");
        });
        let before = store.writer_access_call_count();
        assert!(claim().is_none(), "{project}");
        assert_eq!(store.writer_access_call_count(), before);
        assert!(
            store
                .catalog_flow_status(&agent)
                .unwrap()
                .get(PACKAGE)
                .is_none(),
            "{project}"
        );
    }
}

#[test]
fn stale_catalog_flow_absence_does_not_uncheck_a_newer_copy() {
    let scratch = crate::ScratchDir::new("catalog-flow-stale-absence");
    let store = open(&scratch);
    let agent = seed(&store, false);
    apply_read(&store);
    assert_eq!(begin(&store, &agent, "first"), TurnOnOutcome::Pending);
    let send = claim(&store, &agent, &[]).unwrap();
    assert!(store
        .settle_catalog_flow(&send, Answer::State(State::Pending, None, Some(1)), 2)
        .unwrap());
    store
        .with_conn(|c| reconcile(c, &agent, &[], true))
        .unwrap();
    let replay = claim(&store, &agent, &[]).unwrap();
    assert!(store
        .record_catalog_flow_copy(&CopyChanged {
            agent_id: agent.clone(),
            package: mapped_id(PACKAGE).unwrap(),
            flow_id: "copy".into(),
            seq: 2,
            state: State::Ensured,
            card_id: None,
        })
        .unwrap());
    assert!(store
        .settle_catalog_flow(
            &replay,
            Answer::State(State::NotInstalled, None, Some(0)),
            3
        )
        .unwrap());
    let config = store.agent_configuration(&agent).unwrap().unwrap();
    assert!(config
        .items
        .iter()
        .any(|item| item.item_id == PACKAGE && item.checked));
    let statuses = store.catalog_flow_status(&agent).unwrap();
    let status = statuses.get(PACKAGE).unwrap();
    assert_eq!(status.state.as_deref(), Some("ensured"));
    assert!(!status.ensure_absent);
}

#[test]
fn catalog_flow_rebuild_replays_default_and_rejects_an_older_attempt() {
    let scratch = crate::ScratchDir::new("catalog-flow-rebuild");
    let store = open(&scratch);
    let agent = seed(&store, false);
    let list = [ListedFlow {
        package: PACKAGE.into(),
        need: Need::Recommended,
    }];
    assert!(claim(&store, &agent, &list).is_none());
    apply_read(&store);
    let lost = claim(&store, &agent, &list).unwrap();
    let retry = claim(&store, &agent, &list).unwrap();
    assert_eq!((lost.generation, retry.generation), (1, 1));
    assert!(!store
        .settle_catalog_flow(
            &lost,
            Answer::State(State::Pending, Some("old-card".into()), None),
            2
        )
        .unwrap());
    assert!(store
        .settle_catalog_flow(&retry, Answer::State(State::NotInstalled, None, None), 2)
        .unwrap());
    assert!(
        claim(&store, &agent, &list).is_none(),
        "do not retry absence on every poll"
    );

    for (generation, state) in [
        (2, State::NotInstalled),
        (3, State::Pending),
        (3, State::Ensured),
        (3, State::Ensured),
    ] {
        store
            .with_conn(|c| reconcile(c, &agent, &list, true))
            .unwrap();
        let current = claim(&store, &agent, &list).unwrap();
        assert_eq!(current.generation, generation);
        assert!(store
            .settle_catalog_flow(&current, Answer::State(state, None, None), 3)
            .unwrap());
    }
    let remove = claim(&store, &agent, &[]).unwrap();
    assert!(!remove.ensure);
    assert_eq!(remove.generation, 4);
    let again = claim(&store, &agent, &list).unwrap();
    assert!(again.ensure);
    assert_eq!(again.generation, 5);
    assert!(!store
        .settle_catalog_flow(&remove, Answer::Removed(None), 4)
        .unwrap());
    store
        .with_conn(|c| {
            c.execute(
        "UPDATE agent_catalog_flow_desired SET last_event_seq=2 WHERE agent_id=?1 AND package=?2",
        params![agent, PACKAGE],
    )
        })
        .unwrap();
    assert!(!store
        .settle_catalog_flow(&again, Answer::State(State::NotInstalled, None, None), 4)
        .unwrap());
}

#[test]
fn catalog_flow_unlisted_recovery_keeps_each_request_outcome_across_restarts() {
    let scratch = crate::ScratchDir::new("catalog-flow-unlisted");
    let store = open(&scratch);
    let agent = seed(&store, false);
    apply_read(&store);
    assert_eq!(begin(&store, &agent, "one"), TurnOnOutcome::Pending);
    assert!(store.agent_configuration(&agent).unwrap().is_none());
    drop(store); // crash before dispatch

    let store = open(&scratch);
    assert!(
        claim(&store, &agent, &[]).is_none(),
        "startup read is owed again"
    );
    apply_read(&store);
    let inputs = store.catalog_plan_inputs(&agent).unwrap();
    assert!(
        store
            .claim_catalog_flow(
                &FlowSelection {
                    agent: &agent,
                    inputs: &inputs,
                    projection: store.catalog_projection_version().1,
                    listed: None,
                    fallback_persona: "swe-head",
                },
                &BTreeMap::new(),
            )
            .unwrap()
            .is_none(),
        "a pending intent must still wait for a served persona"
    );
    let send = claim(&store, &agent, &[]).unwrap();
    assert_eq!(send.generation, 1);
    assert!(store
        .settle_catalog_flow(&send, Answer::State(State::NotInstalled, None, None), 2)
        .unwrap());
    assert!(store.agent_configuration(&agent).unwrap().is_none());
    assert_eq!(begin(&store, &agent, "two"), TurnOnOutcome::Pending);
    let lost = claim(&store, &agent, &[]).unwrap();
    assert_eq!(lost.generation, 2);
    drop(store); // Basal may have answered, but the reply was not applied

    let store = open(&scratch);
    apply_read(&store);
    let replay = claim(&store, &agent, &[]).unwrap();
    assert_eq!(replay.generation, lost.generation);
    assert!(store
        .settle_catalog_flow(
            &replay,
            Answer::State(State::Pending, Some("card".into()), None),
            3
        )
        .unwrap());
    let saved = store.agent_configuration(&agent).unwrap().unwrap();
    assert_eq!(saved.revision, 1);
    assert!(saved
        .items
        .iter()
        .any(|item| item.item_id == PACKAGE && item.checked));
    assert_eq!(begin(&store, &agent, "one"), TurnOnOutcome::NotInstalled);
    assert_eq!(
        begin(&store, &agent, "two"),
        TurnOnOutcome::Applied(ConfigurationOutcome { revision: 1 })
    );
    assert!(!store
        .settle_catalog_flow(&lost, Answer::State(State::NotInstalled, None, None), 4)
        .unwrap());
    assert_eq!(store.agent_configuration(&agent).unwrap().unwrap(), saved);
    assert!(claim(&store, &agent, &[]).is_none());
}

#[test]
fn catalog_flow_unlisted_error_supersedes_legacy_marker_with_remove() {
    let scratch = crate::ScratchDir::new("catalog-flow-error");
    let store = open(&scratch);
    let agent = seed(&store, true);
    apply_read(&store);
    let row = store
        .upsert_flow_instance("example--flow-watch", &agent, None, None, 1)
        .unwrap();
    // The old instance table still references the retired registry table.
    // Seed its persisted counter without checking that obsolete foreign key.
    let legacy = Connection::open(scratch.join("db.sqlite")).unwrap();
    legacy.pragma_update(None, "foreign_keys", false).unwrap();
    legacy
        .execute(
            "UPDATE flow_instance SET generation=5 WHERE flow_id=?1",
            [&row.flow_id],
        )
        .unwrap();
    drop(legacy);
    assert_eq!(begin(&store, &agent, "refused"), TurnOnOutcome::Pending);
    let send = claim(&store, &agent, &[]).unwrap();
    assert_eq!(send.generation, 6);
    let causes = serde_json::json!([{"code":"package_revoked", "group":"permission"}]);
    assert!(store
        .settle_catalog_flow(
            &send,
            Answer::Refused {
                code: "version_revoked".into(),
                causes: Some(causes.clone()),
            },
            2
        )
        .unwrap());
    assert_eq!(
        begin(&store, &agent, "refused"),
        TurnOnOutcome::Refused {
            code: "version_revoked".into(),
            causes: Some(causes),
        }
    );
    assert!(store.agent_configuration(&agent).unwrap().is_none());
    let remove = claim(&store, &agent, &[]).unwrap();
    assert_eq!((remove.ensure, remove.generation), (false, 7));
}

#[test]
fn superseded_catalog_default_preserves_copy_and_does_not_replay_on_rebuild() {
    let scratch = crate::ScratchDir::new("catalog-flow-superseded-default");
    let store = open(&scratch);
    let agent = seed(&store, false);
    apply_read(&store);
    let list = [ListedFlow {
        package: PACKAGE.into(),
        need: Need::Mandatory,
    }];
    let send = claim(&store, &agent, &list).unwrap();
    store
        .record_catalog_flow_copy(&CopyChanged {
            agent_id: agent.clone(),
            package: mapped_id(PACKAGE).unwrap(),
            flow_id: "copy".into(),
            seq: 1,
            state: State::Ensured,
            card_id: Some("observed".into()),
        })
        .unwrap();
    assert!(store
        .settle_catalog_flow(&send, Answer::Superseded { current: 7 }, 2)
        .unwrap());
    let status = store.catalog_flow_status(&agent).unwrap();
    let flow = status.get(PACKAGE).unwrap();
    assert_eq!(flow.state.as_deref(), Some("ensured"));
    assert_eq!(flow.card_id.as_deref(), Some("observed"));
    assert_eq!(flow.error, None);

    store
        .with_conn(|c| reconcile(c, &agent, &list, true))
        .unwrap();
    assert!(claim(&store, &agent, &list).is_none());
    let remove = claim(&store, &agent, &[]).expect("new selection removes the flow");
    assert_eq!((remove.ensure, remove.generation), (false, 8));
    assert!(!store
        .settle_catalog_flow(&send, Answer::Superseded { current: 10 }, 3)
        .unwrap());
    assert_eq!(claim(&store, &agent, &[]).unwrap().generation, 8);
}

const TEMPLATE: &str = "@example/flow-on-demand";

fn claim_with(
    store: &AlfonsoCoreStore,
    agent: &str,
    list: &[ListedFlow],
    templates: FlowTemplates<'_>,
) -> Claim {
    store
        .claim_catalog_flow_with(
            &FlowSelection {
                agent,
                inputs: &store.catalog_plan_inputs(agent).unwrap(),
                projection: store.catalog_projection_version().1,
                listed: Some(list),
                fallback_persona: "swe-head",
            },
            &BTreeMap::new(),
            templates,
        )
        .unwrap()
}

fn row(store: &AlfonsoCoreStore, agent: &str, package: &str) -> (String, i64, bool) {
    let row = store
        .with_conn(|c| Ok(desired(c, agent)?.remove(package).unwrap()))
        .unwrap();
    (row.desired, row.generation, row.answered)
}

#[test]
fn choices_and_removals_do_not_wait_for_the_template_read() {
    let scratch = crate::ScratchDir::new("catalog-flow-template-read");
    let store = open(&scratch);
    let agent = seed(&store, false);
    apply_read(&store);
    let removed = "@example/flow-removed";
    let list = [removed, TEMPLATE].map(|package| ListedFlow {
        package: package.into(),
        need: Need::Recommended,
    });
    let templates = [TEMPLATE.to_owned()];

    // Nothing was ever sent for either default, so both wait for the answer.
    assert_eq!(
        claim_with(&store, &agent, &list, FlowTemplates::Unread),
        Claim::ReadTemplates
    );
    let writes = store.writer_access_call_count();
    assert_eq!(
        claim_with(&store, &agent, &list, FlowTemplates::Unread),
        Claim::ReadTemplates
    );
    assert_eq!(store.writer_access_call_count(), writes);
    let Claim::Send(send) = claim_with(&store, &agent, &list, FlowTemplates::Read(&templates))
    else {
        panic!("a flow that is not a template must be ensured");
    };
    assert_eq!(send.package, removed);
    store
        .settle_catalog_flow(&send, Answer::State(State::Ensured, None, None), 2)
        .unwrap();
    assert_eq!(
        claim_with(&store, &agent, &list, FlowTemplates::Read(&templates)),
        Claim::Nothing
    );
    assert_eq!(
        row(&store, &agent, TEMPLATE),
        ("absent".into(), 1, true),
        "a new Fonso records the template without asking Basal for a copy"
    );

    // The rebuilt persona drops one flow, and the person turns on another.
    store
        .with_conn(|c| reconcile(c, &agent, &list, true))
        .unwrap();
    let list = &list[1..];
    assert_eq!(
        store
            .begin_catalog_flow_turn_on(TurnOn {
                selection: FlowSelection {
                    agent: &agent,
                    inputs: &store.catalog_plan_inputs(&agent).unwrap(),
                    projection: store.catalog_projection_version().1,
                    listed: Some(list),
                    fallback_persona: "swe-head",
                },
                package: PACKAGE,
                request_key: "on",
                expected_revision: 0,
            })
            .unwrap(),
        TurnOnOutcome::Pending
    );
    let mut sent = Vec::new();
    loop {
        match claim_with(&store, &agent, list, FlowTemplates::Unread) {
            Claim::Send(send) => {
                let answer = if send.ensure {
                    Answer::State(State::Ensured, None, None)
                } else {
                    Answer::Removed(None)
                };
                assert!(store.settle_catalog_flow(&send, answer, 3).unwrap());
                sent.push((send.package, send.ensure));
            }
            other => {
                assert_eq!(other, Claim::ReadTemplates);
                break;
            }
        }
    }
    assert_eq!(sent, [(removed.into(), false), (PACKAGE.into(), true)]);

    // Checking the template itself is also a person's choice.
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO agent_configuration_item(agent_id,kind,item_id,checked)
                 VALUES (?1,'flow',?2,1)",
                params![agent, TEMPLATE],
            )
        })
        .unwrap();
    let Claim::Send(send) = claim_with(&store, &agent, list, FlowTemplates::Read(&templates))
    else {
        panic!("a saved choice is always sent");
    };
    assert_eq!((send.package.as_str(), send.generation), (TEMPLATE, 2));
}

#[test]
fn template_answer_keeps_a_copy_that_may_still_run() {
    let scratch = crate::ScratchDir::new("catalog-flow-template-copy");
    let store = open(&scratch);
    let agent = seed(&store, false);
    apply_read(&store);
    let list = [ListedFlow {
        package: TEMPLATE.into(),
        need: Need::Recommended,
    }];
    let templates = [TEMPLATE.to_owned()];
    let read = FlowTemplates::Read(&templates);
    let rebuild = || {
        store
            .with_conn(|c| reconcile(c, &agent, &list, true))
            .unwrap()
    };

    let first = claim(&store, &agent, &list).unwrap();
    store
        .settle_catalog_flow(&first, Answer::State(State::Ensured, None, Some(1)), 2)
        .unwrap();
    rebuild();
    let Claim::Send(replay) = claim_with(&store, &agent, &list, FlowTemplates::Unread) else {
        panic!("an accepted copy is replayed without reading the templates");
    };
    store
        .settle_catalog_flow(&replay, Answer::refused("catalog_copy_not_covered"), 3)
        .unwrap();

    // The refused row stays `on`, so dropping the flow still removes the copy
    // Basal accepted earlier.
    rebuild();
    assert_eq!(claim_with(&store, &agent, &list, read), Claim::Nothing);
    assert_eq!(row(&store, &agent, TEMPLATE), ("on".into(), 1, true));
    let statuses = store.catalog_flow_status(&agent).unwrap();
    assert_eq!(
        statuses.get(TEMPLATE).unwrap().error.as_deref(),
        Some("catalog_copy_not_covered")
    );
    let Claim::Send(remove) = claim_with(&store, &agent, &[], FlowTemplates::Unread) else {
        panic!("dropping the flow must remove its copy");
    };
    assert_eq!((remove.ensure, remove.generation), (false, 2));
    store
        .settle_catalog_flow(&remove, Answer::Removed(Some(2)), 4)
        .unwrap();

    // An `absent` row with a running copy is turned on again, not skipped.
    let again = claim(&store, &agent, &list).unwrap();
    store
        .settle_catalog_flow(&again, Answer::State(State::NotInstalled, None, None), 5)
        .unwrap();
    store
        .record_catalog_flow_copy(&CopyChanged {
            agent_id: agent.clone(),
            package: mapped_id(TEMPLATE).unwrap(),
            flow_id: "copy".into(),
            seq: 9,
            state: State::Ensured,
            card_id: None,
        })
        .unwrap();
    rebuild();
    let Claim::Send(send) = claim_with(&store, &agent, &list, read) else {
        panic!("a running copy must stay managed");
    };
    assert_eq!((send.ensure, send.generation), (true, 4));
}

/// Earlier versions counted a removal as done when Basal only said that it couldn't take it yet.
#[test]
fn a_removal_settled_by_a_passing_refusal_is_sent_again() {
    let scratch = crate::ScratchDir::new("catalog-flow-reopened-stop");
    let store = open(&scratch);
    apply_read(&store);
    let list = [ListedFlow {
        package: PACKAGE.into(),
        need: Need::Mandatory,
    }];
    for (project, code, reopened) in [
        ("warming", "module_warming", 1),
        ("refused", "package_owned_by_other_module", 0),
    ] {
        let agent = seed_in_project(&store, false, project);
        let on = claim(&store, &agent, &list).unwrap();
        assert!(store
            .settle_catalog_flow(&on, Answer::State(State::Ensured, None, None), 2)
            .unwrap());
        let off = claim(&store, &agent, &[]).unwrap();
        assert!(store
            .settle_catalog_flow(&off, Answer::refused(code), 3)
            .unwrap());
        assert!(claim(&store, &agent, &[]).is_none());

        assert_eq!(
            store.reopen_unconfirmed_catalog_flow_stops().unwrap(),
            reopened,
            "{code}"
        );
        let again = claim(&store, &agent, &[]);
        assert_eq!(again.is_some(), reopened == 1, "{code}");
        if let Some(again) = again {
            assert_eq!(again.generation, off.generation);
            assert!(!again.ensure);
            assert!(store
                .settle_catalog_flow(&again, Answer::Removed(None), 4)
                .unwrap());
        }
        assert_eq!(store.reopen_unconfirmed_catalog_flow_stops().unwrap(), 0);
    }
}
