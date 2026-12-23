use super::*;

fn generations(s: &AlfonsoCoreStore) -> BTreeMap<String, i64> {
    s.with_read(|c| {
        c.prepare("SELECT agent,generation FROM board_owner_generation")?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect()
    })
    .unwrap()
}

fn checkpoint_state(s: &AlfonsoCoreStore) -> (String, i64, i64, i64, i64) {
    s.with_read(|c| {
        c.query_row(
            "SELECT incarnation,applied_generation,observed_generation,last_success_ms,read_revision
             FROM agent_identity_replica_state",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
        )
    })
    .unwrap()
}

#[test]
fn identical_active_snapshot_writes_one_checkpoint_frame_and_leaves_boards_and_events_unchanged() {
    let (dir, s) = store();
    let agents: Vec<_> = (1..=24)
        .map(|i| {
            let mut a = agent(&format!("agent_{i:08}"), &format!("Owner {i}"));
            a.avatar.as_mut().unwrap().genome = "0".repeat(30_000);
            a
        })
        .collect();
    let claims = agents
        .iter()
        .enumerate()
        .map(|(i, a)| claim(i as i64 + 1, &a.agent_id, &a.name, None))
        .collect();
    let mut snap = snapshot(agents, claims);
    activate(&s, &snap);
    s.with_conn(|c| {
        let tx = crate::board_generations::transaction(c)?;
        tx.execute("INSERT INTO board(agent) SELECT agent_id FROM agent", [])?;
        tx.commit_at(40)
    })
    .unwrap();

    let before_agents = rows(&s, "agent_identity_replica_agent");
    let before_claims = rows(&s, "agent_identity_replica_claim");
    let before_boards = generations(&s);
    assert_eq!(before_boards.len(), snap.agents.len());
    let before_events = change_events(&s);
    let before_checkpoint = checkpoint_state(&s);
    let epoch = s.begin_agent_identity_sync("reconnect").unwrap();
    let page_size: u32 = s
        .with_conn(|c| {
            c.execute_batch("PRAGMA wal_autocheckpoint=0;")?;
            let busy: i64 = c.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
            assert_eq!(busy, 0, "the fixture must start with an empty WAL");
            c.query_row("PRAGMA page_size", [], |r| r.get(0))
        })
        .unwrap();
    let wal = dir.join("store.db-wal");
    assert_eq!(std::fs::metadata(&wal).unwrap().len(), 0);

    snap.generation += 1;
    s.replace_agent_identity_snapshot(&snap, epoch, 41).unwrap();

    assert_eq!(
        std::fs::metadata(wal).unwrap().len(),
        32 + 24 + u64::from(page_size),
        "24 unchanged agents and their claims and boards must add no WAL frames"
    );
    assert_eq!(rows(&s, "agent_identity_replica_agent"), before_agents);
    assert_eq!(rows(&s, "agent_identity_replica_claim"), before_claims);
    assert_eq!(generations(&s), before_boards);
    assert_eq!(change_events(&s), before_events);
    assert_eq!(
        checkpoint_state(&s),
        (
            snap.incarnation,
            snap.generation,
            snap.generation,
            41,
            before_checkpoint.4 + 1
        )
    );
}

#[test]
fn snapshot_rename_and_removal_invalidate_only_affected_boards_and_quarantine_missing_agent() {
    let (_dir, s) = store();
    let removed = agent("agent_00000001", "Missing");
    let mut changed = agent("agent_00000002", "Before");
    let unchanged = agent("agent_00000003", "Unchanged");
    let epoch = activate(
        &s,
        &snapshot(
            vec![removed.clone(), changed.clone(), unchanged.clone()],
            vec![claim(1, &removed.agent_id, &removed.name, None)],
        ),
    );
    lifecycle_fixture(&s);
    s.with_conn(|c| {
        let tx = crate::board_generations::transaction(c)?;
        tx.execute("INSERT INTO board(agent) SELECT agent_id FROM agent", [])?;
        tx.commit_at(41)
    })
    .unwrap();
    let before = generations(&s);
    let before_events = change_events(&s).len();
    assert_eq!(s.list_live_session_scopes().unwrap().len(), 1);

    changed.name = "After".into();
    let mut next = snapshot(vec![changed.clone(), unchanged.clone()], vec![]);
    next.generation += 1;
    s.replace_agent_identity_snapshot(&next, epoch, 42).unwrap();

    let model = s.read_agent_identity_model().unwrap();
    assert_eq!(
        model
            .agents
            .iter()
            .map(|a| a.name.as_str())
            .collect::<Vec<_>>(),
        ["After", "Unchanged"]
    );
    assert!(model.claims.is_empty());
    let after = generations(&s);
    assert!(after[&changed.agent_id] > before[&changed.agent_id]);
    assert!(after[&removed.agent_id] > before[&removed.agent_id]);
    assert_eq!(after[&unchanged.agent_id], before[&unchanged.agent_id]);
    assert_eq!(
        &change_events(&s)[before_events..],
        &[
            json!({"agent_id":removed.agent_id,"seq":after[&removed.agent_id]}),
            json!({"agent_id":changed.agent_id,"seq":after[&changed.agent_id]}),
            json!({"flow_id":"owned","seq":after[&removed.agent_id]}),
        ]
    );
    assert!(s.list_live_session_scopes().unwrap().is_empty());
    assert!(s
        .agent_identity_terminal_receipt(&removed.agent_id)
        .unwrap()
        .is_none());
    assert!(s
        .with_conn(|c| check_live(c, &removed.agent_id))
        .unwrap_err()
        .to_string()
        .contains("agent_quarantined"));
}

#[test]
fn snapshot_can_swap_head_projects_and_reassign_active_claims_but_not_duplicate_either_key() {
    let (_dir, s) = store();
    let mut first = agent("agent_00000001", "First");
    first.role = AgentRole::Head;
    first.project_id = Some("project-first".into());
    let mut second = agent("agent_00000002", "Second");
    second.role = AgentRole::Head;
    second.project_id = Some("project-second".into());
    let mut snap = snapshot(
        vec![first.clone(), second.clone()],
        vec![
            claim(1, &first.agent_id, &first.name, None),
            claim(2, &second.agent_id, &second.name, None),
        ],
    );
    let epoch = activate(&s, &snap);
    std::mem::swap(&mut first.project_id, &mut second.project_id);
    snap.agents = vec![first.clone(), second.clone()];
    snap.claims = vec![
        claim(1, &second.agent_id, &second.name, None),
        claim(2, &first.agent_id, &first.name, None),
    ];
    snap.generation += 1;
    s.replace_agent_identity_snapshot(&snap, epoch, 40).unwrap();
    let model = s.read_agent_identity_model().unwrap();
    assert_eq!(model.agents[0].project_id, first.project_id);
    assert_eq!(model.agents[1].project_id, second.project_id);
    assert_eq!(model.claims, snap.claims);

    let before_agents = rows(&s, "agent_identity_replica_agent");
    let before_claims = rows(&s, "agent_identity_replica_claim");
    let before_checkpoint = checkpoint_state(&s);
    for (owner, name) in [(&first.agent_id, "Third"), (&second.agent_id, "First")] {
        let mut bad = snap.clone();
        bad.agents[0].name = "Must roll back".into();
        bad.claims[0] = claim(1, owner, name, None);
        bad.generation += 1;
        let error = s
            .replace_agent_identity_snapshot(&bad, epoch, 41)
            .unwrap_err();
        assert!(
            error.to_string().contains("UNIQUE constraint failed"),
            "{error}"
        );
        assert_eq!(rows(&s, "agent_identity_replica_agent"), before_agents);
        assert_eq!(rows(&s, "agent_identity_replica_claim"), before_claims);
        assert_eq!(checkpoint_state(&s), before_checkpoint);
    }
}

#[test]
fn equal_image_new_incarnation_settles_pending_relay_only_for_current_epoch() {
    let (_dir, s) = store();
    let a = agent("agent_00000001", "Owner");
    let mut snap = snapshot(vec![a.clone()], vec![claim(1, &a.agent_id, &a.name, None)]);
    let old_epoch = activate(&s, &snap);
    let old_pair = s.agent_identity_applied_pair().unwrap().unwrap();
    let key = "snapshot-settlement";
    s.freeze_agent_identity_relay(
        &RelayIntent {
            request_key: key.into(),
            key_origin: "caller".into(),
            op: "agent.create".into(),
            body: json!({}),
            outcome_kind: None,
            outcome: None,
            pair: None,
            agent_id: None,
        },
        None,
        None,
        None,
        40,
    )
    .unwrap();
    let outcome = json!({"agent_id": a.agent_id});
    s.record_agent_identity_relay_outcome(
        key,
        "success",
        &outcome,
        Some(&old_pair),
        Some(&a.agent_id),
        41,
    )
    .unwrap();
    let saved_outcome = || {
        s.agent_identity_relay_intent(key)
            .unwrap()
            .unwrap()
            .outcome
            .unwrap()
    };
    let before = checkpoint_state(&s);
    let before_agents = rows(&s, "agent_identity_replica_agent");
    snap.incarnation = "fedcba9876543210".into();
    snap.generation = 2;
    let epoch = s.begin_agent_identity_sync("restore").unwrap();
    let error = s
        .replace_agent_identity_snapshot(&snap, old_epoch, 42)
        .unwrap_err();
    assert!(
        error.to_string().contains("stale identity sync epoch"),
        "{error}"
    );
    assert_eq!(checkpoint_state(&s), before);
    assert_eq!(saved_outcome(), outcome);

    s.replace_agent_identity_snapshot(&snap, epoch, 43).unwrap();
    assert_eq!(rows(&s, "agent_identity_replica_agent"), before_agents);
    assert_eq!(
        checkpoint_state(&s),
        (snap.incarnation.clone(), 2, 2, 43, before.4 + 1)
    );
    let settled = json!({
        "agent_id": a.agent_id,
        "_settlement": {"incarnation": snap.incarnation, "generation": 2, "row": a},
    });
    assert_eq!(saved_outcome(), settled);

    snap.agents[0].name = "Later".into();
    snap.generation = 3;
    s.replace_agent_identity_snapshot(&snap, epoch, 44).unwrap();
    assert_eq!(
        saved_outcome(),
        settled,
        "the first settling image is retained"
    );
}
