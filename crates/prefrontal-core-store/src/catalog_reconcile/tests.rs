use super::*;

#[test]
fn restored_locked_default_keeps_its_persona_and_automation_until_material_arrives() {
    let scratch = crate::ScratchDir::new("restored-catalog");
    let store = persona_store(&scratch);
    let [agent, _] = seed_heads(&store);
    store.with_conn(|conn| {
        conn.execute("INSERT INTO module_config VALUES('restored','{}',1)", [])?;
        conn.execute("INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by,persona_incarnation)
                      VALUES(?1,?2,1,1,'system','A')", params![agent,SWE_HEAD_CATALOG_PERSONA])?;
        Ok(())
    }).unwrap();
    let flows = || {
        vec![crate::catalog_flow::ListedFlow {
            package: "@example/watch".into(),
            need: crate::catalog_flow::Need::Mandatory,
        }]
    };
    store
        .reconcile_served_catalog_flows([(SWE_HEAD_CATALOG_PERSONA, flows())], 2)
        .unwrap();
    let before = store.agent_configuration(&agent).unwrap().unwrap();
    let wanted = || {
        store.with_read(|conn| conn.query_row("SELECT desired FROM agent_catalog_flow_desired WHERE agent_id=?1 AND package='@example/watch'",
        [&agent], |row| row.get::<_, String>(0))).unwrap()
    };
    assert_eq!(wanted(), "on");
    store
        .reconcile_catalog_selections(
            Selections {
                locked: [
                    (SWE_HEAD_CATALOG_PERSONA.into(), "A".into()),
                    ("@example/watch".into(), "watch".into()),
                ]
                .into(),
                ..Selections::default()
            },
            3,
        )
        .unwrap();
    assert_eq!(store.agent_configuration(&agent).unwrap().unwrap(), before);
    assert_eq!(wanted(), "on");
    store
        .reconcile_served_catalog_flows([(SWE_HEAD_CATALOG_PERSONA, flows())], 4)
        .unwrap();
    assert_eq!(wanted(), "on");
}

/// The computer a Fonso lives on follows the catalog for it. A row changed or
/// added here would refuse the Fonso's move to this computer.
#[test]
fn passes_over_all_fonsos_leave_those_that_live_elsewhere_alone() {
    let scratch = crate::ScratchDir::new("catalog-pass-elsewhere");
    let store = persona_store(&scratch);
    let [here, elsewhere] = seed_heads(&store);
    store
        .with_conn(|c| {
            for agent in [&here, &elsewhere] {
                c.execute(
                    "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by,persona_incarnation)
                     VALUES(?1,'@example/persona',1,1,'system','A')",
                    [agent],
                )?;
            }
            c.execute(
                "INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms)
                 VALUES(?1,'held_elsewhere',1,1)",
                [&elsewhere],
            )
        })
        .unwrap();
    let before = store.agent_configuration(&elsewhere).unwrap().unwrap();
    let flows = |agent: &str| -> i64 {
        store
            .with_read(|c| {
                c.query_row(
                    "SELECT count(*) FROM agent_catalog_flow_desired WHERE agent_id=?1",
                    [agent],
                    |r| r.get(0),
                )
            })
            .unwrap()
    };
    let listed = vec![crate::catalog_flow::ListedFlow {
        package: "@example/watch".into(),
        need: crate::catalog_flow::Need::Mandatory,
    }];
    store
        .reconcile_served_catalog_flows([("@example/persona", listed)], 2)
        .unwrap();
    assert_eq!((flows(&here), flows(&elsewhere)), (1, 0));

    // The persona isn't installed any more: only the Fonso here gives its use back.
    store
        .reconcile_catalog_selections(Selections::default(), 3)
        .unwrap();
    let row = store.agent_configuration(&here).unwrap().unwrap();
    assert_eq!(
        (row.persona_id.as_str(), row.persona_incarnation),
        ("@example/persona", None)
    );

    assert_eq!(
        store.agent_configuration(&elsewhere).unwrap().unwrap(),
        before
    );
    assert_eq!(flows(&elsewhere), 0);
}

#[test]
fn catalog_hire_releases_at_top_level_generation_even_while_unready() {
    let scratch = crate::ScratchDir::new("catalog-hire-generation");
    let store = persona_store(&scratch);
    let [agent, _] = seed_heads(&store);
    seed_hire_fence(&store, &agent);
    let selected = |generation| Selections {
        generation,
        locked: [("@example/persona".into(), "A".into())].into(),
        // No selected pin and nothing staged yet, but the lock still contains A.
        ..Selections::default()
    };
    let due = store.catalog_hire_read_obligations().unwrap();
    store.reconcile_catalog_selections(selected(8), 20).unwrap();
    store.settle_catalog_hire_reads(&due).unwrap();
    assert!(store.agent_hire_in_progress(&agent).unwrap());
    assert_eq!(store.catalog_hire_read_obligations().unwrap(), ["request"]);
    store.reconcile_catalog_selections(selected(9), 21).unwrap();
    store.settle_catalog_hire_reads(&due).unwrap();
    assert!(!store.agent_hire_in_progress(&agent).unwrap());
    assert!(store.catalog_hire_read_obligations().unwrap().is_empty());
    let row = store.agent_configuration(&agent).unwrap().unwrap();
    assert_eq!(row.persona_id, "@example/persona");
    assert_eq!(row.persona_incarnation.as_deref(), Some("A"));
    store.reconcile_catalog_selections(selected(9), 22).unwrap();
    assert_eq!(store.agent_configuration(&agent).unwrap().unwrap(), row);
    assert!(!store.catalog_hire_selection_lost("request").unwrap());
}

#[test]
fn catalog_hire_detaches_removed_reinstalled_or_moved_persona_at_release_once() {
    for (incarnation, version) in [(None, None), (Some("B"), Some("1")), (Some("A"), Some("2"))] {
        let scratch = crate::ScratchDir::new("catalog-hire-detach");
        let store = persona_store(&scratch);
        let [agent, _] = seed_heads(&store);
        seed_hire_fence(&store, &agent);
        let selected = |generation| {
            let mut selected = Selections {
                generation,
                locked: incarnation
                    .into_iter()
                    .map(|inc| ("@example/persona".into(), inc.into()))
                    .collect(),
                persona_versions: version
                    .into_iter()
                    .map(|version| ("@example/persona".into(), version.into()))
                    .collect(),
                ..Selections::default()
            };
            if version == Some("2") || generation >= 11 {
                selected.locked.insert(
                    SWE_HEAD_CATALOG_PERSONA.into(),
                    "default-incarnation".into(),
                );
                selected
                    .persona_versions
                    .insert(SWE_HEAD_CATALOG_PERSONA.into(), "1.2.0".into());
            }
            selected
        };
        store.reconcile_catalog_selections(selected(8), 20).unwrap();
        assert_eq!(
            store.agent_configuration(&agent).unwrap().unwrap().revision,
            1
        );
        store.reconcile_catalog_selections(selected(9), 21).unwrap();
        let row = store.agent_configuration(&agent).unwrap().unwrap();
        assert_eq!(
            (row.persona_id.as_str(), row.revision),
            (SWE_HEAD_CATALOG_PERSONA, 2)
        );
        assert_eq!(
            row.persona_incarnation.as_deref(),
            (version == Some("2")).then_some("default-incarnation")
        );
        assert!(store.catalog_hire_selection_lost("request").unwrap());
        store
            .reconcile_catalog_selections(selected(10), 22)
            .unwrap();
        assert_eq!(store.agent_configuration(&agent).unwrap().unwrap(), row);
        assert_eq!(store.catalog_detach_clears().unwrap().len(), 1);
        store
            .reconcile_catalog_selections(selected(11), 23)
            .unwrap();
        let installed = store.agent_configuration(&agent).unwrap().unwrap();
        assert_eq!(
            installed.persona_incarnation.as_deref(),
            Some("default-incarnation")
        );
        assert_eq!(installed.revision, row.revision);
        store
            .reconcile_catalog_selections(selected(12), 24)
            .unwrap();
        assert_eq!(
            store.agent_configuration(&agent).unwrap().unwrap(),
            installed
        );
        assert_eq!(store.catalog_detach_clears().unwrap().len(), 1);
    }
}

fn seed_hire_fence(store: &AlfonsoCoreStore, agent: &str) {
    store.with_conn(|c| {
        c.execute("INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by,persona_incarnation) VALUES (?1,'@example/persona',1,1,'person','A')", [agent])?;
        c.execute("INSERT INTO agent_catalog_hire_fence VALUES (?1,'request','@example/persona','1',9)", [agent])?;
        c.execute("INSERT INTO catalog_hire_read_due VALUES ('request')", [])?;
        Ok(())
    }).unwrap();
}

fn persona_store(scratch: &crate::ScratchDir) -> AlfonsoCoreStore {
    crate::open_migrated_for_tests(&crate::dev_descriptor(
        "persona-switch",
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap()
}

fn seed_heads(store: &AlfonsoCoreStore) -> [String; 2] {
    use crate::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    let machine = store.ensure_local_machine_binding().unwrap();
    ["head-a", "head-b"].map(|name| {
        store
            .create_agent_row(&CreateAgentRow {
                name: name.into(),
                tag: "fixture".into(),
                role: AgentRole::Head,
                project_id: Some(name.into()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id.clone(),
                    harness: ResidenceHarness::OpenCode2,
                    address_json: serde_json::json!({"session":format!("ses_{name}")}).to_string(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id
    })
}

fn switch_to_builtin(
    store: &AlfonsoCoreStore,
    agent: &str,
    flows: &[(&str, &str)],
) -> Result<bool, crate::agent_configuration::AgentConfigurationError> {
    store.switch_agent_persona(SwitchAgentPersona {
        agent_id: agent,
        expected: &store.catalog_plan_inputs(agent).unwrap(),
        fallback_persona: "swe-head",
        persona: "swe-head",
        incarnation: None,
        local_digest: None,
        builtin_ref: Some("swe-head"),
        outgoing_flows: flows,
        incoming_flows: &[],
        projection_version: store.catalog_projection_version().1,
        now: 20,
    })
}

#[test]
fn legacy_swe_head_rollout_rows_do_not_authorize_retirement() {
    let c = crate::baseline::test_connection();
    c.execute_batch(
        "INSERT INTO swe_head_catalog_rollout (agent_id,at_ms,persona_version,reason)
         VALUES ('moved',20,'1.2.0',NULL),('reverted',21,NULL,'reverted');
         INSERT INTO agent_configuration (agent_id,persona_id,revision,updated_at_ms,updated_by)
         VALUES ('moved','@cortexkit/persona-swe-head',1,20,'person'),('reverted','swe-head',1,21,'person');",
    ).unwrap();
    // Seed legacy rows before applying the migration required by the current lookup.
    c.execute_batch(include_str!(
        "../../migrations/895_agent_autonomy_level.sql"
    ))
    .unwrap();
    let mut stmt = c.prepare("SELECT agent_id,at_ms,persona_version,reason,covered FROM swe_head_catalog_rollout ORDER BY agent_id").unwrap();
    let rows = stmt
        .query_map([], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, bool>(4)?,
            ))
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(
        rows,
        [
            ("moved".into(), 20, Some("1.2.0".into()), None, false),
            ("reverted".into(), 21, None, Some("reverted".into()), false),
        ]
    );
    assert!(!was_swe_head_rollout(&c, "moved").unwrap());
    assert_eq!(
        c.query_row(
            "SELECT count(*) FROM swe_head_catalog_rollout
             WHERE cleanup_state IS NULL AND flow_package IS NULL AND flow_error_code IS NULL",
            [],
            |r| r.get::<_, i64>(0),
        )
        .unwrap(),
        2,
    );
}

#[test]
fn swe_head_rollout_keeps_saved_options_and_items_and_preserves_the_applied_persona() {
    use crate::catalog_flow::{ListedFlow, Need};
    use SweHeadRolloutOutcome::*;

    let scratch = crate::ScratchDir::new("swe-head-rollout-options");
    let store = persona_store(&scratch);
    let [implicit, saved] = seed_heads(&store);
    store.with_conn(|c| {
        c.execute(
            "INSERT INTO entorhinal_residence (agent_id,status,epoch,observed_at_ms)
             VALUES (?1,'held_here',1,1),(?2,'held_here',1,1)",
            [&implicit, &saved],
        )?;
        c.execute(
            "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by,options_json)
             VALUES (?1,'@example/persona-notes',4,1,'person','{\"reply_style\":\"end_of_turn\"}')",
            [&saved],
        )?;
        c.execute(
            "INSERT INTO agent_configuration_item(agent_id,kind,item_id,checked,delivery,served_by)
             VALUES (?1,'capability','code.read/v1',0,'direct','aft'),
                    (?1,'skill','notes',1,'pinned',NULL)",
            [&saved],
        )?;
        let bundle = crate::local_persona::digest(b"{}");
        c.execute("INSERT OR IGNORE INTO persona_source_content VALUES (?1,'{}')", [&bundle])?;
        c.execute("INSERT INTO persona_source_revision VALUES ('builtin','role','{}',?1,1)", [&bundle])?;
        c.execute("INSERT INTO persona_activation_event VALUES ('first','operator','fixture','agent',1,'fixture')", [])?;
        c.execute("INSERT INTO persona_active_revision VALUES ('agent:'||?1,'role','builtin','first',1)", [&implicit])?;
        Ok(())
    }).unwrap();
    let before = store.agent_configuration_with_options(&saved).unwrap();
    assert_eq!(
        store.swe_head_rollout_candidates().unwrap(),
        vec![(implicit.clone(), None)]
    );
    let incoming = SWE_HEAD_CATALOG_REPLACEMENTS.map(|package| ListedFlow {
        package: package.into(),
        need: Need::Mandatory,
    });
    let change = |agent, expected| RolloutSweHead {
        agent_id: agent,
        expected,
        fallback_persona: "swe-head",
        incarnation: "served-pin",
        version: "1.2.1",
        incoming_flows: &incoming,
        template_flows: &[],
        item_renames: &[],
        projection_version: store.catalog_projection_version().1,
        now: 20,
    };
    let saved_inputs = store.catalog_plan_inputs(&saved).unwrap();
    assert_eq!(
        store
            .stage_swe_head_rollout(&change(&saved, &saved_inputs))
            .unwrap(),
        Skipped
    );
    assert_eq!(
        store.agent_configuration_with_options(&saved).unwrap(),
        before
    );

    let inputs = store.catalog_plan_inputs(&implicit).unwrap();
    let change = change(&implicit, &inputs);
    let Done(staged) = store.stage_swe_head_rollout(&change).unwrap() else {
        panic!("expected a stage")
    };
    assert!(store.agent_configuration(&implicit).unwrap().is_none());
    assert_eq!(
        store.rollout_swe_head_persona(&change, &[]).unwrap(),
        Refused("rollout_flows_changed")
    );
    let covered: Vec<_> = staged.into_iter().map(|flow| (flow, Some(1))).collect();
    assert_eq!(
        store.rollout_swe_head_persona(&change, &covered).unwrap(),
        Done(())
    );
    let row = store.agent_configuration(&implicit).unwrap().unwrap();
    assert_eq!(row.persona_id, SWE_HEAD_CATALOG_PERSONA);
    assert_eq!(row.persona_incarnation.as_deref(), Some("served-pin"));
    assert_eq!(row.revision, 1);
    assert!(row.items.is_empty());
    assert!(store.catalog_plan_is_pending(&implicit).unwrap());
    assert!(store.has_covered_swe_head_rollout(&implicit).unwrap());
    assert_eq!(
        store
            .catalog_plan_inputs(&implicit)
            .unwrap()
            .applied_revision
            .as_deref(),
        Some("builtin")
    );
    assert_eq!(
        store
            .with_read(|c| {
                c.query_row(
        "SELECT persona_version FROM swe_head_catalog_rollout WHERE agent_id=?1 AND reason IS NULL",
        [&implicit], |r| r.get::<_, String>(0),
    )
            })
            .unwrap(),
        "1.2.1"
    );
    assert!(store.swe_head_rollout_candidates().unwrap().is_empty());
}

#[test]
fn swe_head_rollout_records_a_stale_projection_and_retries_with_the_next_one() {
    use crate::catalog_flow::{ListedFlow, Need};
    use SweHeadRolloutOutcome::*;

    let scratch = crate::ScratchDir::new("swe-head-rollout-stale");
    let store = persona_store(&scratch);
    let [agent, _] = seed_heads(&store);
    store.with_conn(|c| c.execute(
        "INSERT INTO entorhinal_residence (agent_id,status,epoch,observed_at_ms) VALUES (?1,'held_here',1,1)",
        [&agent],
    )).unwrap();
    let inputs = store.catalog_plan_inputs(&agent).unwrap();
    let mut change = RolloutSweHead {
        agent_id: &agent,
        expected: &inputs,
        fallback_persona: "swe-head",
        incarnation: "served-pin",
        version: "1.2.1",
        incoming_flows: &[],
        template_flows: &[],
        item_renames: &[],
        projection_version: store.catalog_projection_version().1,
        now: 20,
    };
    store.publish_catalog_projection(|| {});
    assert_eq!(
        store.stage_swe_head_rollout(&change).unwrap(),
        Refused("projection_changed")
    );
    assert_eq!(
        store
            .with_read(|c| c.query_row(
                "SELECT reason FROM swe_head_catalog_rollout WHERE agent_id=?1",
                [&agent],
                |r| r.get::<_, String>(0),
            ))
            .unwrap(),
        "projection_changed"
    );
    change.projection_version = store.catalog_projection_version().1;
    assert_eq!(store.stage_swe_head_rollout(&change).unwrap(), Done(vec![]));
    store.publish_catalog_projection(|| {});
    assert_eq!(
        store.rollout_swe_head_persona(&change, &[]).unwrap(),
        Refused("projection_changed")
    );
    assert!(store.agent_configuration(&agent).unwrap().is_none());
    assert!(!store.catalog_plan_is_pending(&agent).unwrap());
    store.abort_swe_head_rollout(&agent, 21).unwrap();
    change.projection_version = store.catalog_projection_version().1;
    let incoming = SWE_HEAD_CATALOG_REPLACEMENTS.map(|package| ListedFlow {
        package: package.into(),
        need: Need::Mandatory,
    });
    change.incoming_flows = &incoming;
    let Done(staged) = store.stage_swe_head_rollout(&change).unwrap() else {
        panic!("expected a stage")
    };
    let covered: Vec<_> = staged.into_iter().map(|flow| (flow, Some(1))).collect();
    assert_eq!(
        store.rollout_swe_head_persona(&change, &covered).unwrap(),
        Done(())
    );
}

/// An automation that came with an ability neither keeps the Fonso on the
/// built-in persona nor loses its copy when a move is withdrawn.
#[test]
fn swe_head_rollout_leaves_a_settled_ability_flow_alone() {
    use crate::catalog_flow::{AbilityFlow, Answer, FlowSelection, ListedFlow, Need, State};
    use SweHeadRolloutOutcome::*;

    const PACKAGE: &str = "@example/flow-watch";
    let scratch = crate::ScratchDir::new("swe-head-rollout-ability");
    let store = persona_store(&scratch);
    let [agent, _] = seed_heads(&store);
    store.with_conn(|c| c.execute(
        "INSERT INTO entorhinal_residence (agent_id,status,epoch,observed_at_ms) VALUES (?1,'held_here',1,1)",
        [&agent],
    )).unwrap();
    store
        .reconcile_catalog_selections(Default::default(), 1)
        .unwrap();
    assert!(store
        .replace_ability_flows(&[AbilityFlow {
            agent_id: agent.clone(),
            ability: "@example/ability-watch".into(),
            package: PACKAGE.into(),
        }])
        .unwrap());
    let inputs = store.catalog_plan_inputs(&agent).unwrap();
    let claim = || {
        store
            .claim_catalog_flow(
                &FlowSelection {
                    agent: &agent,
                    inputs: &inputs,
                    projection: store.catalog_projection_version().1,
                    listed: Some(&[]),
                    fallback_persona: "swe-head",
                },
                &Default::default(),
            )
            .unwrap()
    };
    let send = claim().unwrap();
    let incoming = SWE_HEAD_CATALOG_REPLACEMENTS.map(|package| ListedFlow {
        package: package.into(),
        need: Need::Mandatory,
    });
    let change = RolloutSweHead {
        agent_id: &agent,
        expected: &inputs,
        fallback_persona: "swe-head",
        incarnation: "served-pin",
        version: "1.2.1",
        incoming_flows: &incoming,
        template_flows: &[],
        item_renames: &[],
        projection_version: store.catalog_projection_version().1,
        now: 20,
    };
    assert_eq!(
        store.stage_swe_head_rollout(&change).unwrap(),
        Skipped,
        "an ensure without an answer still waits"
    );
    assert!(store
        .settle_catalog_flow(&send, Answer::State(State::Ensured, None, None), 21)
        .unwrap());
    assert!(matches!(
        store.stage_swe_head_rollout(&change).unwrap(),
        Done(staged) if staged.len() == incoming.len()
    ));
    store.abort_swe_head_rollout(&agent, 22).unwrap();
    assert!(claim().is_none(), "the ability's copy is not removed");
}

#[test]
fn swe_head_rollout_does_not_overwrite_a_configuration_saved_while_staging() {
    use crate::catalog_flow::{FlowSelection, ListedFlow, Need};
    use SweHeadRolloutOutcome::*;

    let scratch = crate::ScratchDir::new("swe-head-rollout-concurrent-save");
    let store = persona_store(&scratch);
    let [agent, _] = seed_heads(&store);
    store.with_conn(|c| c.execute(
        "INSERT INTO entorhinal_residence (agent_id,status,epoch,observed_at_ms) VALUES (?1,'held_here',1,1)",
        [&agent],
    )).unwrap();
    store
        .reconcile_catalog_selections(Selections::default(), 19)
        .unwrap();
    let inputs = store.catalog_plan_inputs(&agent).unwrap();
    let incoming = [ListedFlow {
        package: "@example/flow-copy".into(),
        need: Need::Mandatory,
    }];
    let projection = store.catalog_projection_version().1;
    let change = RolloutSweHead {
        agent_id: &agent,
        expected: &inputs,
        fallback_persona: "swe-head",
        incarnation: "served-pin",
        version: "1.2.1",
        incoming_flows: &incoming,
        template_flows: &[],
        item_renames: &[],
        projection_version: projection,
        now: 20,
    };
    let Done(mut staged) = store.stage_swe_head_rollout(&change).unwrap() else {
        panic!("expected a stage")
    };
    let claim = |inputs| {
        store
            .claim_catalog_flow(
                &FlowSelection {
                    agent: &agent,
                    inputs,
                    projection,
                    listed: Some(&[]),
                    fallback_persona: "swe-head",
                },
                &Default::default(),
            )
            .unwrap()
    };
    assert!(
        claim(&inputs).is_none(),
        "the normal follower must not claim or withdraw a staged row"
    );
    assert!(store
        .mark_swe_head_rollout_ensure_sent(&agent, &staged[0])
        .unwrap());
    store.with_conn(|c| c.execute(
        "INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by,options_json)
         VALUES (?1,'swe-head',1,21,'person','{\"reply_style\":\"end_of_turn\"}')",
        [&agent],
    )).unwrap();
    let saved = store.agent_configuration_with_options(&agent).unwrap();
    assert_eq!(
        store
            .rollout_swe_head_persona(&change, &[(staged.pop().unwrap(), Some(1))])
            .unwrap(),
        Refused("configuration_changed")
    );
    store.abort_swe_head_rollout(&agent, 21).unwrap();
    assert_eq!(
        store.agent_configuration_with_options(&agent).unwrap(),
        saved
    );
    let remove = claim(&store.catalog_plan_inputs(&agent).unwrap()).unwrap();
    assert_eq!(
        (remove.package.as_str(), remove.generation, remove.ensure),
        ("@example/flow-copy", 2, false)
    );
}

#[test]
fn persona_switch_replaces_a_local_pin_atomically_with_or_without_a_configuration_row() {
    let scratch = crate::ScratchDir::new("persona-switch-local");
    let store = persona_store(&scratch);
    let [a, b] = seed_heads(&store);
    store.with_conn(|c| {
        c.execute("INSERT INTO private_persona_lineage VALUES ('notes','local:persona-notes',1)", [])?;
        c.execute("INSERT INTO private_persona VALUES ('digest','local:persona-notes','{}','notes',1,NULL,NULL,'{}',1,1,0)", [])?;
        c.execute("INSERT INTO private_persona_pin VALUES (?1,'digest'),(?2,'digest')", [&a, &b])?;
        c.execute("INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by,persona_incarnation) VALUES (?1,'local:persona-notes',2,1,'person',NULL)", [&a])?;
        c.execute("INSERT INTO agent_configuration_item (agent_id,kind,item_id,checked) VALUES
          (?1,'capability','code.read/v1',0),(?1,'skill','notes',1)", [&a])?;
        c.execute_batch("CREATE TRIGGER reject_plan_mark BEFORE INSERT ON catalog_plan_pending
           BEGIN SELECT RAISE(ABORT, 'fixture plan mark refused'); END;")
    }).unwrap();
    let before = store.agent_configuration(&a).unwrap();
    assert!(switch_to_builtin(&store, &a, &[]).is_err());
    assert_eq!(store.agent_configuration(&a).unwrap(), before);
    assert!(store.agent_has_local_persona(&a).unwrap());
    assert_eq!(store.catalog_plan_inputs(&a).unwrap().persona_ref, None);

    store
        .with_conn(|c| c.execute_batch("DROP TRIGGER reject_plan_mark"))
        .unwrap();
    for (agent, revision, items) in [(a.as_str(), 3, 1), (b.as_str(), 1, 0)] {
        assert!(switch_to_builtin(&store, agent, &[]).unwrap());
        assert!(!store.agent_has_local_persona(agent).unwrap());
        assert!(store.catalog_plan_is_pending(agent).unwrap());
        let row = store.agent_configuration(agent).unwrap().unwrap();
        assert_eq!(
            (row.persona_id.as_str(), row.revision, row.items.len()),
            ("swe-head", revision, items)
        );
        assert!(row.items.iter().all(|item| item.item_id == "notes"));
        assert!(!switch_to_builtin(&store, agent, &[]).unwrap());
        assert_eq!(store.agent_configuration(agent).unwrap().unwrap(), row);
    }
}

#[test]
fn private_persona_switch_rolls_back_both_selection_and_pin_on_failure() {
    let scratch = crate::ScratchDir::new("private-persona-switch");
    let store = persona_store(&scratch);
    let [agent, _] = seed_heads(&store);
    store
        .with_conn(|c| {
            c.execute_batch(
                "INSERT INTO private_persona_lineage VALUES ('notes','local:persona-notes',2);
         INSERT INTO private_persona VALUES
          ('first','local:persona-notes','{}','notes',1,NULL,NULL,'{}',1,1,0),
          ('second','local:persona-notes','{}','notes',2,NULL,NULL,'{}',1,1,0);",
            )
        })
        .unwrap();
    let switch = |digest: &str| {
        store.switch_agent_persona(SwitchAgentPersona {
            agent_id: &agent,
            expected: &store.catalog_plan_inputs(&agent).unwrap(),
            fallback_persona: "swe-head",
            persona: "local:persona-notes",
            incarnation: None,
            local_digest: Some(digest),
            builtin_ref: None,
            outgoing_flows: &[],
            incoming_flows: &[],
            projection_version: store.catalog_projection_version().1,
            now: 20,
        })
    };
    assert!(switch("first").unwrap());
    let before = store.catalog_plan_inputs(&agent).unwrap();
    assert_eq!(before.local_digest.as_deref(), Some("first"));
    assert!(!switch("first").unwrap());
    assert_eq!(
        switch("missing").unwrap_err().configuration_code(),
        "private_persona_missing"
    );
    store
        .with_conn(|c| {
            c.execute_batch(
                "CREATE TRIGGER reject_selection BEFORE UPDATE ON agent_configuration
         BEGIN SELECT RAISE(ABORT, 'fixture selection refused'); END;",
            )
        })
        .unwrap();
    assert!(switch("second").is_err());
    assert_eq!(store.catalog_plan_inputs(&agent).unwrap(), before);
    store
        .with_conn(|c| c.execute_batch("DROP TRIGGER reject_selection"))
        .unwrap();
    assert!(switch("second").unwrap());
    let after = store.catalog_plan_inputs(&agent).unwrap();
    assert_eq!(after.local_digest.as_deref(), Some("second"));
    assert_eq!(after.revision, before.revision.map(|revision| revision + 1));
}

#[test]
fn persona_switch_rewrites_outgoing_legacy_rows_once_and_keeps_canonical_choices() {
    let scratch = crate::ScratchDir::new("persona-switch-legacy-flows");
    let store = persona_store(&scratch);
    let [agent, _] = seed_heads(&store);
    store.with_conn(|c| {
        c.execute("INSERT INTO agent_configuration(agent_id,persona_id,revision,updated_at_ms,updated_by,persona_incarnation) VALUES (?1,'@example/persona',2,1,'person','inc')", [&agent])?;
        c.execute("INSERT INTO agent_configuration_item (agent_id,kind,item_id,checked) VALUES
           (?1,'flow','example--old',1),(?1,'flow','@example/old',0),
           (?1,'flow','example--watch',1),(?1,'flow','example--later',0),
           (?1,'flow','example--template',1)", [&agent])?;
        let bundle = crate::local_persona::digest(b"{}");
        c.execute("INSERT OR IGNORE INTO persona_source_content VALUES (?1,'{}')", [&bundle])?;
        c.execute("INSERT INTO persona_source_revision VALUES ('hash','role',
          '{\"catalog_pin\":{\"flows\":[{\"name\":\"@example/old\"},{\"name\":\"@example/watch\"},{\"name\":\"@example/later\"}]}}',?1,1)", [&bundle])?;
        Ok(())
    }).unwrap();
    assert!(store
        .switch_agent_persona(SwitchAgentPersona {
            agent_id: &agent,
            expected: &store.catalog_plan_inputs(&agent).unwrap(),
            fallback_persona: "swe-head",
            persona: "@example/persona-q",
            incarnation: Some("inc-q"),
            local_digest: None,
            builtin_ref: None,
            outgoing_flows: &[
                ("example--old", "@example/old"),
                ("example--watch", "@example/watch"),
                ("example--template", "@example/template"),
            ],
            incoming_flows: &[],
            projection_version: store.catalog_projection_version().1,
            now: 20,
        })
        .unwrap());
    let row = store.agent_configuration(&agent).unwrap().unwrap();
    assert_eq!(row.revision, 3);
    assert_eq!(
        row.items
            .iter()
            .map(|item| (item.item_id.as_str(), item.checked))
            .collect::<Vec<_>>(),
        [
            ("@example/old", false),
            ("@example/watch", true),
            ("example--later", false),
            ("example--template", true),
        ]
    );
    assert_eq!(
        store.hidden_legacy_flow_choices(&agent).unwrap(),
        ["example--later".to_owned()].into()
    );
    assert!(!store
        .catalog_flow_pairs(Some(&agent))
        .unwrap()
        .contains("example--template"));
    store
        .with_conn(|c| {
            c.execute(
                "DELETE FROM persona_source_revision WHERE source_revision_hash='hash'",
                [],
            )
        })
        .unwrap();
    drop(store);
    let store = persona_store(&scratch);
    store
        .reconcile_served_catalog_flows(
            [(
                "@example/persona-q",
                vec![crate::catalog_flow::ListedFlow {
                    package: "@example/later".into(),
                    need: crate::catalog_flow::Need::Optional,
                }],
            )],
            21,
        )
        .unwrap();
    assert_eq!(store.agent_configuration(&agent).unwrap().unwrap(), row);
    assert!(store
        .switch_agent_persona(SwitchAgentPersona {
            agent_id: &agent,
            expected: &store.catalog_plan_inputs(&agent).unwrap(),
            fallback_persona: "@example/persona-q",
            persona: "swe-head",
            incarnation: None,
            local_digest: None,
            builtin_ref: None,
            outgoing_flows: &[("example--later", "@example/later")],
            incoming_flows: &[],
            projection_version: store.catalog_projection_version().1,
            now: 22,
        })
        .unwrap());
    assert_eq!(
        store.agent_configuration(&agent).unwrap().unwrap().items,
        row.items
    );
    assert_eq!(
        store.hidden_legacy_flow_choices(&agent).unwrap(),
        ["example--later".to_owned()].into()
    );
}

#[test]
fn catalog_reconcile_skips_frozen_and_fenced_choices_then_gives_their_uses_back() {
    let scratch = crate::ScratchDir::new("catalog-reconcile-fences");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "catalog-reconcile",
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap();
    store.with_conn(|c| c.execute_batch(
        "INSERT INTO agent_configuration (agent_id,persona_id,revision,updated_at_ms,updated_by,persona_incarnation)
           VALUES ('frozen','swe-head',1,1,'person',NULL), ('fenced','@example/persona',1,1,'person','old');
         INSERT INTO agent_configuration_item (agent_id,kind,item_id,checked,incarnation)
           VALUES ('frozen','skill','@example/skill',0,'old');
         INSERT INTO agent_catalog_hire_fence VALUES ('fenced','hire','@example/persona','1.0.0',12);
         INSERT INTO agent_move_cut (cut_id,agent_id,refs_json,step,last_request_at_ms)
           VALUES ('cut','frozen','{}','none',1);
         INSERT INTO agent_move_freeze VALUES ('frozen','cut',0,1);"
    )).unwrap();
    store
        .reconcile_catalog_selections(Selections::default(), 2)
        .unwrap();
    assert_eq!(
        store
            .agent_configuration("frozen")
            .unwrap()
            .unwrap()
            .items
            .len(),
        1
    );
    assert_eq!(
        store
            .agent_configuration("fenced")
            .unwrap()
            .unwrap()
            .persona_id,
        "@example/persona"
    );
    assert!(store.catalog_detach_clears().unwrap().is_empty());

    store
        .with_conn(|c| {
            c.execute_batch("DELETE FROM agent_move_freeze; DELETE FROM agent_catalog_hire_fence;")
        })
        .unwrap();
    store
        .reconcile_catalog_selections(Selections::default(), 3)
        .unwrap();
    let frozen = store.agent_configuration("frozen").unwrap().unwrap();
    assert_eq!(frozen.items.len(), 1);
    assert_eq!(frozen.items[0].incarnation, None);
    let fenced = store.agent_configuration("fenced").unwrap().unwrap();
    assert_eq!(
        (fenced.persona_id.as_str(), fenced.persona_incarnation),
        ("@example/persona", None)
    );
    let clears = store.catalog_detach_clears().unwrap();
    assert_eq!(
        clears
            .iter()
            .map(|clear| (clear.package.as_str(), clear.incarnation.as_str()))
            .collect::<Vec<_>>(),
        [("@example/persona", "old"), ("@example/skill", "old")]
    );
}

#[test]
fn a_fonso_that_lives_on_another_computer_is_left_alone() {
    let scratch = crate::ScratchDir::new("catalog-reconcile-elsewhere");
    let store = persona_store(&scratch);
    let [here, elsewhere] = seed_heads(&store);
    store
        .with_conn(|c| {
            c.execute(
                "INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms)
                 VALUES(?1,'held_here',1,1),(?2,'held_elsewhere',1,1)",
                [&here, &elsewhere],
            )
        })
        .unwrap();
    let marked = || {
        store
            .with_read(|c| {
                c.prepare("SELECT agent_id FROM agent_legacy_flow_rewrite")?
                    .query_map([], |r| r.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };
    store
        .reconcile_catalog_selections(Selections::default(), 20)
        .unwrap();
    assert_eq!(marked(), [here.clone()]);

    store
        .with_conn(|c| c.execute("UPDATE entorhinal_residence SET status='held_here'", []))
        .unwrap();
    store
        .reconcile_catalog_selections(Selections::default(), 21)
        .unwrap();
    let mut both = vec![here, elsewhere];
    both.sort();
    let mut found = marked();
    found.sort();
    assert_eq!(found, both);
}

/// Joining another computer's hub replaces the install numbers of all packages, and a package
/// that those computers don't have is gone from the lock. The person's choices outlive both.
#[test]
fn a_fonso_keeps_its_persona_and_skills_when_its_computer_joins_others() {
    let scratch = crate::ScratchDir::new("catalog-join");
    let store = persona_store(&scratch);
    let [agent, _] = seed_heads(&store);
    store
        .with_conn(|c| {
            c.execute_batch(&format!(
                "INSERT INTO agent_configuration (agent_id,persona_id,revision,updated_at_ms,updated_by,persona_incarnation)
                   VALUES ('{agent}','@example/persona',1,1,'person','here')
                   ON CONFLICT(agent_id) DO UPDATE SET persona_id=excluded.persona_id,revision=1,
                     persona_incarnation='here',updated_by='person',autonomy_only=0;
                 INSERT INTO agent_configuration_item (agent_id,kind,item_id,checked,incarnation)
                   VALUES ('{agent}','skill','@example/skill',1,'here'),
                          ('{agent}','capability','example.shell',0,NULL);"
            ))
        })
        .unwrap();
    let notice = || {
        store
            .get_user_notice_by_key(
                "system",
                "system",
                &format!("fonso-persona-missing:{agent}"),
            )
            .unwrap()
    };
    let packages = [
        "@example/persona",
        "@example/skill",
        SWE_HEAD_CATALOG_PERSONA,
    ];
    let lock = |number: Option<&str>, generation| Selections {
        generation,
        locked: packages
            .into_iter()
            .filter(|package| number.is_some() || *package == SWE_HEAD_CATALOG_PERSONA)
            .map(|package| (package.into(), number.unwrap_or("default").into()))
            .collect(),
        persona_versions: [(SWE_HEAD_CATALOG_PERSONA.into(), "1.2.0".into())].into(),
        ..Selections::default()
    };
    let mut now = 10;
    // Joined: other numbers. Then others that don't have the packages, and back again.
    for number in [Some("joined"), None, None, Some("joined")] {
        now += 1;
        store
            .reconcile_catalog_selections(lock(number, now), now as i64)
            .unwrap();
        let row = store.agent_configuration(&agent).unwrap().unwrap();
        assert_eq!(row.persona_id, "@example/persona");
        assert_eq!(row.persona_incarnation.as_deref(), number);
        assert_eq!(row.items.len(), 2, "{number:?}");
        assert_eq!(
            notice().is_some_and(|notice| notice.resolved_at.is_none()),
            number.is_none()
        );
    }
    // Only the numbers that were left behind are given back.
    let clears = store.catalog_detach_clears().unwrap();
    assert_eq!(
        clears
            .iter()
            .map(|clear| (clear.package.as_str(), clear.incarnation.as_str()))
            .collect::<Vec<_>>(),
        [
            ("@example/persona", "here"),
            ("@example/skill", "here"),
            ("@example/persona", "joined"),
            ("@example/skill", "joined"),
        ]
    );
    // A blocked persona is another matter: its text may not be used any more.
    let mut blocked = lock(Some("joined"), 20);
    blocked.detach_personas.insert("@example/persona".into());
    store.reconcile_catalog_selections(blocked, 20).unwrap();
    assert_eq!(
        store
            .agent_configuration(&agent)
            .unwrap()
            .unwrap()
            .persona_id,
        SWE_HEAD_CATALOG_PERSONA
    );
}
