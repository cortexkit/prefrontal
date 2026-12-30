use super::tests::{fixture, post};
use crate::AlfonsoCoreStore;
use prefrontal_core::rooms::RoomIdentity;
use rusqlite::{params, OptionalExtension};

fn item(
    store: &AlfonsoCoreStore,
    agent: &str,
    id: &str,
    state: &str,
    retired_lane: bool,
    text: &str,
    follow_up: Option<&str>,
) {
    store
        .with_conn(|c| {
            let tx = crate::board_generations::transaction(c)?;
            let lane = format!("lane-{id}");
            tx.execute("INSERT OR IGNORE INTO board(agent) VALUES (?1)", [agent])?;
            tx.execute(
                "INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq,retired_at)
                 VALUES (?1,?2,?2,'',1,0,1,1,?3)",
                params![agent, lane, retired_lane.then_some(1)],
            )?;
            tx.execute(
                "INSERT INTO board_item(agent,id,lane_id,position,text,state,follow_up,changed_at)
                 VALUES (?1,?2,?3,0,?4,?5,?6,1)",
                params![agent, id, lane, text, state, follow_up],
            )?;
            tx.commit()
        })
        .unwrap();
}

fn notices(store: &AlfonsoCoreStore) -> Vec<(String, String, String)> {
    store
        .with_read(|c| {
            let mut query = c.prepare(
                "SELECT target_id,attention,notice_json FROM inbox_item
                 WHERE family='room_board_proposal' ORDER BY insert_seq",
            )?;
            let rows = query.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
            rows.collect()
        })
        .unwrap()
}

fn drain(store: &AlfonsoCoreStore, module_ids: &[&str]) {
    for pending in store.pending_room_board_posts(64).unwrap() {
        store
            .propose_room_board_updates(&pending, module_ids, 6_000)
            .unwrap();
    }
}

#[test]
fn room_board_proposals_coalesce_open_seated_items_with_prefixes_in_both_directions() {
    let (_dir, store, agent, author) = fixture();
    for (id, state, retired) in [
        ("short-hash-item", "active", false),
        ("done-item", "done", false),
        ("retired-lane-item", "pending", true),
    ] {
        item(
            &store,
            &agent,
            id,
            state,
            retired,
            "Routing build `a123456`",
            None,
        );
    }
    item(
        &store,
        &agent,
        "long-hash-item",
        "blocked",
        false,
        "Tracking a build",
        Some("Finish when Engram a444444444789012345678901234567890123456 lands"),
    );
    let other_room_seat = store
        .create_agent_row(&crate::agent_registry::CreateAgentRow {
            name: "Not in this room".into(),
            tag: "outsider".into(),
            role: crate::agent_registry::AgentRole::Head,
            project_id: Some("project-outsider".into()),
            workspace_id: None,
            persona_ref: None,
            residence: crate::agent_registry::AgentResidence {
                machine_id: store.ensure_local_machine_binding().unwrap().machine_id,
                harness: crate::agent_registry::ResidenceHarness::OpenCode,
                address_json: r#"{"server":"server","session":"outsider","version":1}"#.into(),
                epoch: 0,
                state: crate::agent_registry::ResidenceState::Live,
            },
            created_at_ms: 1,
        })
        .unwrap();
    item(
        &store,
        &other_room_seat.agent_id,
        "outsider-item",
        "pending",
        false,
        "Routing build a123456",
        None,
    );
    let input = post(
        5_000,
        "Landed striatum `A123456789012345678901234567890123456789` and engram `a444444444`",
    );
    let committed = store
        .post_with_events("rm_fanout", &author, &input)
        .unwrap();
    assert!(
        notices(&store).is_empty(),
        "publish must not run the matcher"
    );
    let recipients = store
        .with_read(|c| {
            c.query_row(
                "SELECT recipients FROM room_board_post_pending WHERE room_id='rm_fanout' AND post_seq=?1",
                [committed.snapshot.head_seq],
                |row| row.get::<_, String>(0),
            ).optional()
        })
        .unwrap();
    drain(&store, &[]);
    let received = notices(&store);
    let [(target, attention, body)] = received.as_slice() else {
        panic!("expected one aggregated proposal, got {received:?}");
    };
    assert_eq!(
        serde_json::from_str::<Vec<String>>(&recipients.unwrap()).unwrap(),
        vec![agent.clone()]
    );
    assert_eq!(target, &agent);
    assert_eq!(attention, "ride");
    assert!(body.contains("short-hash-item"));
    assert!(body.contains("long-hash-item"));
    assert!(!body.contains("done-item"));
    assert!(!body.contains("retired-lane-item"));
    assert!(!body.contains("outsider-item"));
    assert_rides(&store, &agent);
    store
        .post_with_events("rm_fanout", &author, &input)
        .unwrap();
    drain(&store, &[]);
    assert_eq!(notices(&store), received);

    // Even if replayed work outlives inbox retention, the board receipt stops it.
    store.with_conn(|c| {
        c.execute(
            "DELETE FROM inbox_receipt WHERE item_id IN (
                SELECT item_id FROM inbox_item WHERE family='room_board_proposal')",
            [],
        )?;
        c.execute("DELETE FROM inbox_item WHERE family='room_board_proposal'", [])?;
        c.execute(
            "INSERT INTO room_board_post_pending(room_id,post_seq,recipients) VALUES (?1,?2,?3)",
            params!["rm_fanout", committed.snapshot.head_seq, serde_json::json!([agent]).to_string()],
        )?;
        Ok(())
    }).unwrap();
    drain(&store, &[]);
    assert!(notices(&store).is_empty());
}

fn assert_rides(store: &AlfonsoCoreStore, agent: &str) {
    use crate::inbox::{
        insert_core_notice_conn, ActivityObservation, ClaimTrigger, CoreNotice, CoreNoticeOutcome,
        InboxClaim, InboxTarget,
    };
    use cortexkit_role_agent_inbox::post::Attention;
    let item_id = store
        .with_read(|c| {
            c.query_row(
                "SELECT item_id FROM inbox_item WHERE family='room_board_proposal'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    let mut claim = InboxClaim {
        target: InboxTarget::Head(agent.to_owned()),
        candidate_ids: vec![item_id],
        trigger: ClaimTrigger::Wake,
        expected_residence_epoch: 0,
        observation: ActivityObservation {
            boot_id: "board-test".into(),
            sequence: 1,
            idle: true,
            capabilities: serde_json::json!({}),
        },
        ride_only_ids: Vec::new(),
        now_ms: 6_000,
    };
    assert!(!store.inbox_claim_would_select(&claim).unwrap());
    let anchor = store
        .with_conn(|c| {
            insert_core_notice_conn(
                c,
                &claim.target,
                &CoreNotice {
                    family: "room_lifecycle",
                    idempotency_key: "unrelated-wake".into(),
                    text: "A meeting started".into(),
                    read_more: String::new(),
                    source: serde_json::json!({}),
                    template: None,
                    slots: Default::default(),
                    replace_key: None,
                    attention: Attention::Wake,
                },
                6_000,
            )
        })
        .unwrap();
    let CoreNoticeOutcome::Inserted { item_id, .. } = anchor else {
        panic!("the unrelated wake should be admitted");
    };
    claim.candidate_ids.push(item_id);
    let bundle = store
        .with_read(|c| crate::inbox::claim::preview_claim_conn(c, &claim, false))
        .unwrap();
    assert_eq!(bundle.len(), 2);
    assert_eq!(bundle[1].family, "room_board_proposal");
}

#[test]
fn room_board_proposals_keep_names_a_newer_build_of_the_same_module() {
    let (_dir, store, agent, author) = fixture();
    item(
        &store,
        &agent,
        "routing-item",
        "pending",
        false,
        "routing build a123456",
        None,
    );
    item(
        &store,
        &agent,
        "other-item",
        "active",
        false,
        "Other module build a123456",
        None,
    );
    store
        .post_with_events(
            "rm_fanout",
            &author,
            &post(5_000, "KEEP `striatum` build `b123456`"),
        )
        .unwrap();
    drain(&store, &["striatum"]);
    let received = notices(&store);
    let [(_, attention, body)] = received.as_slice() else {
        panic!("expected a build proposal, got {received:?}");
    };
    assert_eq!(attention, "ride");
    assert!(body.contains("routing-item"));
    assert!(body.contains("a123456"));
    assert!(body.contains("b123456"));
    assert!(!body.contains("other-item"));
}

#[test]
fn room_board_proposals_attribute_the_spending_tracker_card_only_to_astrocyte() {
    let (_dir, store, agent, author) = fixture();
    for (id, text) in [
        ("tracker-item", "Check Spending Tracker build `b8888888`"),
        ("vault-item", "Check Credential Vault `d1111111` labels"),
        ("backup-item", "Check Engram `d1111111` colors"),
    ] {
        item(&store, &agent, id, "active", false, text, None);
    }
    store
        .post_with_events(
            "rm_fanout",
            &author,
            &post(
                5_000,
                "KEEP Spending Tracker (astrocyte) `c9999999` placed on the garden page. \
                 The Engram and vault pages keep their old placement.",
            ),
        )
        .unwrap();
    drain(&store, &["astrocyte", "claustrum", "engram"]);
    let received = notices(&store);
    let [(_, _, body)] = received.as_slice() else {
        panic!("expected a Spending Tracker build proposal, got {received:?}");
    };
    assert!(body.contains("names a newer build `c9999999`"));
    assert!(body.contains("tracker-item"));
    assert!(!body.contains("vault-item"));
    assert!(!body.contains("backup-item"));
}

#[test]
fn room_board_proposals_do_not_match_bare_or_differently_attributed_preconditions() {
    let (_dir, store, agent, author) = fixture();
    for (id, text) in [
        (
            "bare-precondition",
            "Check the garden photo after `e2222222` lands",
        ),
        (
            "other-module",
            "Check the garden photo on prefrontal `e2222222`",
        ),
        ("unattributed-post-hash", "Check AFT `f333333333`"),
        ("same-build", "Check Magic Context `e2222222`"),
    ] {
        item(&store, &agent, id, "active", false, text, None);
    }
    store
        .post_with_events(
            "rm_fanout",
            &author,
            &post(
                5_000,
                "Placement: `ck-mc` `e2222222` is placed after the draft `f333333333`.",
            ),
        )
        .unwrap();
    drain(&store, &["magic-context", "aft"]);
    let received = notices(&store);
    let [(_, _, body)] = received.as_slice() else {
        panic!("expected one matched proposal, got {received:?}");
    };
    assert!(!body.contains("bare-precondition"), "{body}");
    assert!(!body.contains("other-module"), "{body}");
    assert!(!body.contains("unattributed-post-hash"), "{body}");
    assert!(body.contains("same-build"), "{body}");
}

#[test]
fn room_board_proposals_never_match_the_owners_own_post_by_hash() {
    let (_dir, store, agent, _) = fixture();
    item(
        &store,
        &agent,
        "check-routing",
        "active",
        false,
        "Check routing `a123456`",
        None,
    );
    let recipient = RoomIdentity::new("opencode", "recipient");
    crate::bus_outbox::set_test_thread_room_caller(&recipient);
    store
        .post_with_events(
            "rm_fanout",
            &recipient,
            &post(5_000, "Placement: striatum `A123456bcd` is placed."),
        )
        .unwrap();
    drain(&store, &["striatum"]);
    assert!(notices(&store).is_empty());
}
