use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use rusqlite::StatementStatus;

fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let dir = ScratchDir::new("hub-switch-selection");
    let store = open_migrated_for_tests(&dev_descriptor(
        "hub-switch-selection",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (dir, store)
}

fn seed_shared(store: &AlfonsoCoreStore, first: i64, last: i64) {
    store.with_conn(|c| {
        c.execute(
            "WITH RECURSIVE n(i) AS (VALUES(?1) UNION ALL SELECT i+1 FROM n WHERE i<?2)
             INSERT INTO rooms(room_id,title,created_by_harness,created_by_session_id,state,
                min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
                max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at,hub_mode)
             SELECT printf('rm_fixture_%05d',i),'fixture','broca','fixture','adjourned',
                1,100,100,100,100,100,'automatic',1,1,1,'hub' FROM n",
            params![first, last],
        )?;
        Ok(())
    }).unwrap();
}

#[test]
fn next_reseed_work_is_bounded_by_candidates_not_room_history() {
    let (_dir, store) = fixture();
    let empty_selection_steps = || {
        store
            .with_read(|c| {
                let mut query = c.prepare(&NEXT_RESEED_SQL)?;
                assert!(query.query_row([], progress).optional()?.is_none());
                Ok(query.get_status(StatementStatus::VmStep))
            })
            .unwrap()
    };
    seed_shared(&store, 1, 1_000);
    let before = empty_selection_steps();
    seed_shared(&store, 1_001, 5_000);
    let after = empty_selection_steps();
    assert!(
        after <= before + 64 && after < 256,
        "empty selection grew from {before} to {after} steps"
    );
    assert!(store.hub_room_next_reseed().unwrap().is_none());
}

#[test]
fn next_reseed_skips_local_rooms_and_rechecks_before_staging() {
    let (_dir, store) = fixture();
    seed_shared(&store, 1, 4);
    let box_id = "00000000000000000000000000000001";
    store.adopt_daemon_machine_id(box_id, 1).unwrap();
    assert_eq!(store.hub_room_box_id(1).unwrap().as_deref(), Some(box_id));
    store
        .with_conn(|c| {
            c.execute_batch(
                "UPDATE room_hub_store SET reseeding_hub_id='current';
         UPDATE rooms SET hub_mode='local' WHERE room_id IN ('rm_fixture_00001','rm_fixture_00002');
         INSERT INTO room_hub_switch(room_id,staged_n,published_n) VALUES
             ('rm_fixture_00002',0,0),('rm_fixture_00003',1,0);
         INSERT INTO room_hub_reseed(room_id,previous_hub_id,previous_through) VALUES
              ('rm_fixture_00001','prior',10),('rm_fixture_00003','prior',10),('rm_fixture_00004','prior',10);",
            )
        })
        .unwrap();

    let reseed = store.hub_room_next_reseed().unwrap().unwrap();
    assert_eq!(reseed.room_id, "rm_fixture_00004");
    assert!(reseed.is_new_reseed_claim());
    store
        .with_conn(|c| {
            c.execute(
                "UPDATE room_hub_reseed SET claim_refused=1 WHERE room_id=?1",
                [&reseed.room_id],
            )?;
            Ok(())
        })
        .unwrap();
    assert!(!store.hub_room_stage_reseed(&reseed, None, 2).unwrap());
    assert!(store.hub_room_outbox_head(2).unwrap().is_none());
    assert!(store.hub_room_next_reseed().unwrap().is_none());
}
