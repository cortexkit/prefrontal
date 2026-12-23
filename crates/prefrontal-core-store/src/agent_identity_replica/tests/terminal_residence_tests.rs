use super::*;
use crate::runner_session_release::reason;

fn runner_residence(
    harness: ResidenceHarness,
    session: &str,
    root: Option<&str>,
) -> AgentResidence {
    let mut result = residence(session);
    result.harness = harness;
    result.address_json = match root {
        Some(root) => json!({"session": session, "project_root": root}),
        None => json!({"session": session}),
    }
    .to_string();
    result
}

fn ended(store: &AlfonsoCoreStore, agent: &str) -> bool {
    store.with_read(|conn| conn.query_row(
        "SELECT residence_machine_id IS NULL AND residence_harness IS NULL
           AND residence_address_json IS NULL AND residence_epoch IS NULL AND residence_state IS NULL
         FROM agent_residence WHERE agent_id=?1",
        [agent],
        |row| row.get(0),
    )).unwrap()
}

#[test]
fn terminal_residence_page_ends_and_queues_in_one_commit() {
    let (_dir, store) = store();
    let mut retired = agent("agent_00000001", "Retired");
    let live = agent("agent_00000002", "Live");
    let epoch = activate(
        &store,
        &snapshot(vec![retired.clone(), live.clone()], vec![]),
    );
    for (id, session) in [
        (&retired.agent_id, "ses_retired"),
        (&live.agent_id, "ses_live"),
    ] {
        store
            .bind_agent_first_residence(
                id,
                &runner_residence(ResidenceHarness::OpenCode2, session, Some("/project")),
                None,
                40,
            )
            .unwrap();
    }
    retired.status = "retired".into();
    retired.terminal_at_ms = Some(80);
    let page = IdentityPage {
        incarnation: "0123456789abcdef".into(),
        generation: 61,
        cursor: 61,
        entries: vec![entry(61, "agent.dispose", retired.clone(), vec![])],
    };
    store.with_conn(|conn|conn.execute_batch("CREATE TRIGGER fail_release BEFORE INSERT ON runner_session_release BEGIN SELECT RAISE(ABORT,'test release fault'); END;")).unwrap();
    assert!(store.apply_agent_identity_page(&page, epoch, 81).is_err());
    assert!(!ended(&store, &retired.agent_id));
    assert!(store
        .agent_identity_terminal_receipt(&retired.agent_id)
        .unwrap()
        .is_none());
    store
        .with_conn(|conn| conn.execute_batch("DROP TRIGGER fail_release"))
        .unwrap();
    store.apply_agent_identity_page(&page, epoch, 82).unwrap();
    store.apply_agent_identity_page(&page, epoch, 83).unwrap();

    assert!(ended(&store, &retired.agent_id));
    assert!(!ended(&store, &live.agent_id));
    let releases = store.due_runner_session_releases(83, 10).unwrap();
    let [release] = releases.as_slice() else {
        panic!("expected one release, got {releases:?}")
    };
    assert_eq!(release.session_id, "ses_retired");
    assert_eq!(release.project_root, "/project");
    assert_eq!(release.placement.module, "thalamus-harness");
    assert_eq!(release.placement.harness, "opencode2");
    assert_eq!(release.reason, reason::AGENT_TERMINAL);
    assert_eq!(release.requested_at_ms, 82);
    assert!(store
        .with_read(|conn| conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM entorhinal_head_session_end WHERE agent_id=?1
           AND native_session='ses_retired' AND release_reason='deleted' AND release_only=1)",
            [&retired.agent_id],
            |row| row.get::<_, bool>(0),
        ))
        .unwrap());
}

#[test]
fn terminal_residence_removes_configuration_and_replay_rows() {
    let (_dir, store) = store();
    let mut retired = agent("agent_00000001", "Retired");
    let live = agent("agent_00000002", "Live");
    let epoch = activate(
        &store,
        &snapshot(vec![retired.clone(), live.clone()], vec![]),
    );
    for id in [&retired.agent_id, &live.agent_id] {
        store
            .defer_plugin_notice(id, "@example/plugin", "grant", Some("Plugin"), None)
            .unwrap();
        store.with_conn(|conn| {
             conn.execute("INSERT INTO agent_configuration (agent_id,persona_id,revision,updated_at_ms,updated_by,autonomy_level) VALUES (?1,'persona',1,40,'person',0)", [id])?;
            conn.execute("INSERT INTO agent_configuration_item (agent_id,kind,item_id,checked) VALUES (?1,'skill','notes',1)", [id])?;
             conn.execute("INSERT INTO agent_configuration_request VALUES (?1,'key','{\"revision\":1}',40)", [id])?;
             conn.execute("INSERT INTO agent_catalog_flow_desired (agent_id,package,desired,generation,answered) VALUES (?1,'@example/flow','on',1,0)", [id])?;
             conn.execute("INSERT INTO agent_ability_flow VALUES (?1,'@example/flow','@example/ability')", [id])?;
             conn.execute("INSERT INTO agent_catalog_flow_outcome VALUES (?1,'flow-key','{}')", [id])?;
             conn.execute("INSERT INTO agent_legacy_flow_rewrite VALUES (?1)", [id])?;
             conn.execute("INSERT INTO agent_catalog_hire_fence VALUES (?1,'hire-key','@example/persona','1.0.0',7)", [id])?;
            Ok(())
        }).unwrap();
    }
    retired.status = "retired".into();
    retired.terminal_at_ms = Some(80);
    let page = IdentityPage {
        incarnation: "0123456789abcdef".into(),
        generation: 61,
        cursor: 61,
        entries: vec![entry(61, "agent.dispose", retired.clone(), vec![])],
    };
    store.apply_agent_identity_page(&page, epoch, 81).unwrap();

    for table in [
        "agent_configuration",
        "agent_configuration_item",
        "agent_configuration_request",
        "agent_catalog_flow_desired",
        "agent_ability_flow",
        "plugin_access_notice",
        "agent_catalog_flow_outcome",
        "agent_legacy_flow_rewrite",
        "agent_catalog_hire_fence",
    ] {
        let remaining = store
            .with_read(|conn| {
                conn.query_row(&format!("SELECT agent_id FROM {table}"), [], |row| {
                    row.get::<_, String>(0)
                })
            })
            .unwrap();
        assert_eq!(remaining, live.agent_id, "{table}");
        let removed = store
            .with_read(|conn| {
                conn.query_row(
                    &format!("SELECT count(*) FROM {table} WHERE agent_id=?1"),
                    [&retired.agent_id],
                    |row| row.get::<_, i64>(0),
                )
            })
            .unwrap();
        assert_eq!(removed, 0, "{table}");
    }
    assert_eq!(store.agent_autonomy_level(&retired.agent_id).unwrap(), None);
    assert_eq!(
        store.agent_autonomy_level(&live.agent_id).unwrap(),
        Some(0.0)
    );
}

#[test]
fn terminal_residence_snapshot_does_not_release_the_survivors_session() {
    let (_dir, store) = store();
    let mut merged = agent("agent_00000001", "Merged");
    let survivor = agent("agent_00000002", "Survivor");
    let epoch = activate(
        &store,
        &snapshot(vec![merged.clone(), survivor.clone()], vec![]),
    );
    let shared = runner_residence(ResidenceHarness::Broca, "shared", Some("/project"));
    for id in [&merged.agent_id, &survivor.agent_id] {
        store
            .bind_agent_first_residence(id, &shared, None, 40)
            .unwrap();
    }
    merged.status = "merged".into();
    merged.merged_into = Some(survivor.agent_id.clone());
    merged.terminal_at_ms = Some(80);
    let mut changed = snapshot(vec![merged.clone(), survivor.clone()], vec![]);
    changed.generation = 61;
    store
        .replace_agent_identity_snapshot(&changed, epoch, 81)
        .unwrap();

    assert!(ended(&store, &merged.agent_id));
    assert!(!ended(&store, &survivor.agent_id));
    assert!(store
        .due_runner_session_releases(81, 10)
        .unwrap()
        .is_empty());
}

#[test]
fn fed_handoff_ignores_a_stale_claim_for_a_terminal_agent() {
    use crate::entorhinal_residence::EntorhinalResidence;
    use crate::fed_handoff::{Family, PortableItem, SendOutcome};
    use crate::inbox::{InboxContext, InboxTarget};
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};

    let (_dir, store) = store();
    let mut target = agent("agent_00000001", "Target");
    activate(&store, &snapshot(vec![target.clone()], vec![]));
    store
        .inbox_insert(
            &InboxContext::core("test", Attention::Wake),
            &InboxTarget::Head(target.agent_id.clone()),
            &Notice::new("message", Content::text("Hi"), Attention::Wake),
            &[],
            41,
        )
        .unwrap()
        .unwrap();
    store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: target.agent_id.clone(),
            status: "held_elsewhere".into(),
            holder: None,
            holder_name: None,
            holder_box: Some("a".repeat(32)),
            epoch: 1,
            observed_at_ms: 42,
        })
        .unwrap();
    let candidates = store.fed_candidates(0, 43).unwrap();
    let [cached] = candidates.as_slice() else {
        panic!("expected one hand-off candidate")
    };

    // Keep the pending item to exercise a stale claim independently of inbox retirement.
    target.status = "retired".into();
    target.terminal_at_ms = Some(80);
    store
        .with_board_write_for_test(|conn| EncodedAgent::new(&target).write(conn, &target, true))
        .unwrap();
    assert!(store.fed_candidates(0, 81).unwrap().is_empty());
    assert_eq!(
        store
            .fed_send(
                &format!("box_{}", "b".repeat(32)),
                cached,
                Family::Wake,
                None,
                PortableItem {
                    kind: "test".into(),
                    attention: Attention::Wake,
                    title: None,
                    text: "Hi".into(),
                    created_at_ms: 41
                },
                81,
            )
            .unwrap(),
        SendOutcome::Changed
    );
}
