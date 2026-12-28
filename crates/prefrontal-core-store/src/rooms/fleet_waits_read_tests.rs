use super::*;
use crate::app_read_pages_tests::{cold_read, migrated_store, print_plan};

#[test]
fn remote_wait_warmup_shares_pages_and_the_next_batch_sees_a_new_wait() {
    let store = migrated_store();
    store.with_board_write_for_test(|conn| conn.execute_batch(
        "INSERT INTO entorhinal_residence (agent_id,status,epoch,observed_at_ms,holder_box)
              VALUES ('remote','held_elsewhere',1,1,'00000000000000000000000000000001');
         WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<41)
         INSERT INTO board(agent) SELECT printf('head-%02d',i) FROM n;
         INSERT INTO board_lane(agent,id,title,status,rev,position,updated_at,last_seq)
             SELECT agent,'lane','Work','active',1,0,1,1 FROM board;
         INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,wait_ref,wait_on,wait_since)
             SELECT agent,'waiting','lane',0,printf('%.*c',2400,'w'),'blocked',1,
                'item:remote/'||agent,'waiting',1 FROM board WHERE agent<>'head-41';"
    )).unwrap();
    let owners = (0..42).map(|i| format!("head-{i:02}")).collect::<Vec<_>>();
    let conn = store.open_scan_connection().unwrap().unwrap();
    let sql = format!("{REMOTE_REFS} AND (?1 IS NULL OR i.agent=?1)");
    print_plan(&conn, &sql, ["head-00"]);
    let mut baseline_pages = 0;
    let before = owners
        .iter()
        .map(|owner| {
            let (keys, pages) =
                cold_read(&conn, || remote_board_waits_in(&conn, Some(owner)).unwrap());
            baseline_pages += pages;
            keys
        })
        .collect::<Vec<_>>();
    let (after, pages) = cold_read(&conn, || {
        let snapshot = conn.unchecked_transaction().unwrap();
        remote_waits_for_owners_in(&snapshot, &owners, |_| {})
            .into_iter()
            .map(Result::unwrap)
            .collect::<Vec<_>>()
    });
    assert_eq!(before, after);
    assert_eq!(before.iter().map(Vec::len).sum::<usize>(), 41);
    assert!(
        pages * 3 < baseline_pages,
        "cold pages: {baseline_pages} -> {pages}"
    );
    eprintln!("42 cold per-owner snapshots -> one: {baseline_pages} -> {pages} pages");

    let count = store.connection_access_call_count();
    let original = store
        .remote_board_waits_for_owners(&owners)
        .unwrap()
        .into_iter()
        .map(Result::unwrap)
        .collect::<Vec<_>>();
    assert_eq!(store.connection_access_call_count() - count, 1);
    assert_eq!(original, before);

    let two = [owners[0].clone(), owners[41].clone()];
    let snapshot = conn.unchecked_transaction().unwrap();
    let during = remote_waits_for_owners_in(&snapshot, &two, |owner| {
        if owner == "head-00" {
            store.with_board_write_for_test(|writer| writer.execute(
                "INSERT INTO board_item(agent,id,lane_id,position,text,state,changed_at,wait_ref,wait_on,wait_since)
                 VALUES ('head-41','new','lane',0,'Just added','blocked',2,'item:remote/new','waiting',2)", [],
            )).unwrap();
        }
    });
    assert!(during[1].as_ref().unwrap().is_empty());
    drop(snapshot);
    let next = store.remote_board_waits_for_owners(&two).unwrap();
    assert_eq!(next[1].as_ref().unwrap()[0].item_id, "new");
}
