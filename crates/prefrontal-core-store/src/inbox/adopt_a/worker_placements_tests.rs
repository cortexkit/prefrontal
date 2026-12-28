use super::WORKER_PLACEMENTS_SQL;
use prefrontal_core::manager::substrate::WorkerPlacement;
use rusqlite::{Connection, OpenFlags};

const ORIGINAL: &str = "SELECT DISTINCT t.model_json,t.substrate
    FROM inbox_item i INDEXED BY inbox_item_undelivered_created_idx
    JOIN manager_task t ON t.background_task_id=i.target_id
    WHERE i.target_kind='worker' AND i.state IN ('pending','in_flight','unconfirmed')
      AND (i.state IN ('pending','in_flight') OR EXISTS(
          SELECT 1 FROM inbox_attempt a WHERE a.attempt_id=i.attempt_id
            AND a.adapter='broca' AND a.phase='settled'))
      AND coalesce(t.substrate,'broca') NOT IN ('opencode','pi')";

#[test]
fn worker_placements_skip_unrelated_head_items_and_keep_first_seen_order() {
    let scratch = crate::ScratchDir::new("worker-placement-pages");
    let path = scratch.join("store.db");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "worker-placement-pages",
        path.to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch);
    store.with_board_write_for_test(|c| {
        c.execute_batch(
            "WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<159)
               INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
                   idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms)
               SELECT 'head-item-'||i,'core','test','head','head-'||(i%42),'test','item-'||i,
                   json_object('pad',printf('%.*c',3500,'i')),'wake',i,'pending',i FROM n;
             INSERT INTO manager_task(background_task_id,status_snapshot,model_json,substrate,time_created,time_updated)
               VALUES ('w1','running','{\"runner\":{\"module\":\"r1\",\"harness\":\"pi\"}}','broca',1,1),
                      ('w2','running','{\"runner\":{\"module\":\"r2\",\"harness\":\"pi\"}}','broca',1,1),
                      ('w3','running','{\"runner\":{\"module\":\"r3\",\"harness\":\"pi\"}}','broca',1,1),
                      ('w4','running','{\"runner\":{\"module\":\"r4\",\"harness\":\"pi\"}}','opencode',1,1);
             INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
                 residence_epoch,delivery_mode,phase,created_at_ms,settled_at_ms)
               VALUES ('inbox-settled','send','worker','w2','wake','broca','{}',1,'plain','settled',1,2);
             INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
                  idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms,attempt_id)
               VALUES ('one','core','test','worker','w1','test','one','{}','wake',10,'in_flight',10,NULL),
                      ('two','core','test','worker','w2','test','two','{}','wake',10,'unconfirmed',10,'inbox-settled'),
                      ('three','core','test','worker','w3','test','three','{}','wake',1,'unconfirmed',1,NULL),
                      ('four','core','test','worker','w4','test','four','{}','wake',1,'pending',1,NULL),
                      ('later','core','test','worker','w1','test','later','{}','wake',12,'pending',12,NULL);",
        )
    }).unwrap();
    store.prepare_deferred_migration_indexes().unwrap();

    let cold = |sql: &str| {
        let c = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let mut stmt = c.prepare(sql).unwrap();
        crate::cold_read_test::count(&c, || {
            stmt.query_map([], |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<String>>(1)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
        })
    };
    let (before, old_pages) = cold(ORIGINAL);
    let (after, new_pages) = cold(WORKER_PLACEMENTS_SQL);
    assert_eq!(before, after);
    assert_eq!(
        store.inbox_worker_placements().unwrap(),
        [
            WorkerPlacement::new("r1", Some("pi")),
            WorkerPlacement::new("r2", Some("pi"))
        ]
    );
    eprintln!("worker placements: {old_pages} -> {new_pages} cold pages");
    assert!(new_pages * 2 < old_pages);
}
