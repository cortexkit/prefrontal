use super::*;
use crate::inbox::adopt_d;
use cortexkit_role_agent_inbox::post::Attention;

fn fixture() -> (crate::ScratchDir, AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new("room-fact-backfill");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "room-fact-backfill",
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    store
        .register_inbox_test_head("head", "opencode", "session-head")
        .unwrap();
    (dir, store)
}

fn room(store: &AlfonsoCoreStore, id: &str) {
    store.with_conn(|c| {
        c.execute("INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,state,
            min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
            max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at)
            VALUES(?1,'meeting',?1,'opencode','chair','active',1,0,0,0,0,7200000,'start_without',1,1,1)", [id])?;
        c.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,
            inbox_backfill_seq,inbox_backfill_through_seq,member_key)
            VALUES(?1,'opencode','session-head','head','member','accepted',1,1,0,600,'agent:4:head')", [id])?;
        c.execute("WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<600)
            INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at)
            SELECT ?1,x,'post','agent','{\"text\":\"ordinary history\"}',1 FROM n", [id])?;
        Ok(())
    }).unwrap();
}

fn cursor(store: &AlfonsoCoreStore, room: &str) -> i64 {
    store
        .with_read(|c| {
            c.query_row(
                "SELECT inbox_backfill_seq FROM room_members WHERE room_id=?1 AND agent_id='head'",
                [room],
                |row| row.get(0),
            )
        })
        .unwrap()
}

#[test]
fn membership_without_pending_fold_finishes_in_bounded_passes() {
    let (_dir, store) = fixture();
    room(&store, "idle-room");
    store.with_conn(|c| {
        for (seq, body) in [
            (2, serde_json::json!({"text":"@all historical meeting announcement"})),
            (3, serde_json::json!({"urgent":true,"text":"urgent history"})),
            (4, serde_json::json!({"mentions":[{"harness":"opencode","sessionId":"session-head"}]})),
            (513, serde_json::json!({"replyToSeq":1,"text":"reply to member"})),
        ] {
            c.execute("UPDATE room_events SET body_json=?1 WHERE room_id='idle-room' AND seq=?2",
                params![body.to_string(),seq])?;
        }
        c.execute("UPDATE room_events SET author_harness='opencode',author_session_id='session-head'
            WHERE room_id='idle-room' AND seq=1", [])?;
        Ok(())
    }).unwrap();
    let target = InboxTarget::Head("head".into());
    assert!(store.inbox_pending_items(&target).unwrap().is_empty());
    assert_eq!(store.inbox_backfill_room_facts(&target).unwrap(), 512);
    assert_eq!(cursor(&store, "idle-room"), 512);
    assert_eq!(store.inbox_backfill_room_facts(&target).unwrap(), 88);
    assert_eq!(cursor(&store, "idle-room"), 600);
    let mandatory = store
        .with_read(|c| {
            c.prepare("SELECT post_seq FROM inbox_room_mandatory_post WHERE room_id='idle-room' AND agent_id='head' ORDER BY post_seq")?
                .query_map([], |row| row.get::<_,i64>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(mandatory, vec![2, 3, 4, 513]);
    assert_eq!(store.inbox_backfill_room_facts(&target).unwrap(), 0);
}

#[test]
fn pending_fold_membership_is_picked_before_idle_membership() {
    let (_dir, store) = fixture();
    room(&store, "a-idle-room");
    room(&store, "z-pending-room");
    let id = store
        .with_conn(|c| {
            adopt_d::insert_room_fold_conn(
                c,
                "z-pending-room",
                "head",
                600,
                1,
                Attention::Wake,
                false,
                false,
            )
        })
        .unwrap();
    assert!(id.is_some());
    let target = InboxTarget::Head("head".into());
    assert_eq!(store.inbox_backfill_room_facts(&target).unwrap(), 512);
    assert_eq!(cursor(&store, "z-pending-room"), 512);
    assert_eq!(cursor(&store, "a-idle-room"), 0);
    assert_eq!(store.inbox_backfill_room_facts(&target).unwrap(), 88);
    assert_eq!(cursor(&store, "z-pending-room"), 600);
    assert_eq!(store.inbox_backfill_room_facts(&target).unwrap(), 512);
    assert_eq!(cursor(&store, "a-idle-room"), 512);
}

#[test]
fn finished_memberships_have_no_pick_and_use_partial_index() {
    let (_dir, store) = fixture();
    room(&store, "finished-room");
    store.with_conn(|c| {
        c.execute("UPDATE room_members SET inbox_backfill_seq=inbox_backfill_through_seq", [])?;
        c.execute("INSERT INTO room_members(room_id,harness,session_id,role,rsvp,created_at,updated_at,
            inbox_backfill_seq,inbox_backfill_through_seq,member_key)
            VALUES('finished-room','opencode','legacy-session','member','accepted',1,1,0,600,'session:8:opencode:14:legacy-session')", [])?;
        Ok(())
    }).unwrap();
    let (picked, plan) = store
        .with_read(|c| {
            let picked = c
                .query_row(PICK_ROOM, ["head"], |row| row.get::<_, String>(0))
                .optional()?;
            let plan = c
                .prepare(&format!("EXPLAIN QUERY PLAN {PICK_ROOM}"))?
                .query_map(["head"], |row| row.get::<_, String>(3))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((picked, plan))
        })
        .unwrap();
    assert_eq!(picked, None);
    assert!(
        plan.iter().any(|detail| detail
            .contains("SEARCH m USING INDEX room_members_inbox_backfill_idx (agent_id=?)")),
        "{plan:?}"
    );
    assert!(
        !plan.iter().any(|detail| detail.starts_with("SCAN m")),
        "{plan:?}"
    );
    assert_eq!(
        store
            .inbox_backfill_room_facts(&InboxTarget::Head("head".into()))
            .unwrap(),
        0
    );
}

#[test]
fn one_pass_drains_the_backfill_within_its_budget() {
    let (_dir, store) = fixture();
    room(&store, "long-room");
    let target = InboxTarget::Head("head".into());
    assert_eq!(
        store
            .inbox_backfill_room_facts_for_pass(&target, std::time::Duration::from_secs(60))
            .unwrap(),
        600
    );
    assert_eq!(cursor(&store, "long-room"), 600);
}
