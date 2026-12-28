use super::RUNNER_PAUSE_HOLDS_SQL;
use rusqlite::{types::Value, Connection, OpenFlags};

const ORIGINAL: &str =
    "SELECT b.agent_id,b.runner_module,b.harness,b.native_session,b.project_root,
        b.plan_identity,b.adopted_at_ms,
        json_extract(o.observation_json,'$.paused_run.run_id'),
        json_extract(o.observation_json,'$.paused_run.waiting_send'),
        json_extract(o.observation_json,'$.paused_run.since_ms'),
        (SELECT min(max(i.created_at_ms,coalesce(i.deliver_after_ms,i.created_at_ms)))
           FROM inbox_item i WHERE i.target_kind='head' AND i.target_id=b.agent_id
             AND i.state='pending' AND i.runner_next_step=0 AND i.attention='wake')
          AS first_waiting
  FROM runner_head_observation o JOIN agent a USING(agent_id)
  JOIN runner_head_binding b USING(agent_id)
  WHERE json_type(o.observation_json,'$.paused_run')='object'
    AND a.terminal_reason IS NULL AND a.residence_state='live'
    AND a.residence_harness=b.harness AND b.adopted_at_ms IS NOT NULL
    AND json_extract(a.residence_address_json,'$.session')=b.native_session
    AND first_waiting IS NOT NULL";

#[test]
fn pause_hold_clocks_do_not_read_the_inbox_of_unpaused_heads() {
    let scratch = crate::ScratchDir::new("head-pause-holds");
    let path = scratch.join("store.db");
    let store = crate::open_cut_migrated_for_tests(&crate::dev_descriptor(
        "head-pause-holds",
        path.to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch);
    store.with_board_write_for_test(|c| {
        c.execute_batch(
            "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
               VALUES('pause-hold-machine','local','local');
             WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<41)
               INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,
                   tag,role,project_id,labels_json,created_at_ms,updated_at_ms,generation,row_json)
               SELECT 'head-'||i,'head-'||i,1,1,'test','head','project-'||i,'[]',1,1,1,'{}' FROM n;
             WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<41)
               INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,
                   residence_address_json,residence_epoch,residence_state,updated_at_ms)
               SELECT 'head-'||i,(SELECT machine_id FROM machine_binding WHERE binding_kind='local' LIMIT 1),
                   'broca',json_object('session','native-'||i),1,'live',1 FROM n;
             WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<41)
               INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
                   model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
               SELECT 'head-'||i,'runner','broca','native-'||i,'/project','{}',
                   json_object('pad',printf('%.*c',76800,'p')),'plan-'||i,1,1,1 FROM n;
             WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<41)
               INSERT INTO runner_head_observation(agent_id,observation_json)
               SELECT 'head-'||i,
                   CASE WHEN i IN (0,20) THEN '{\"paused_run\":{\"run_id\":\"run\",\"since_ms\":3}}' ELSE '{}' END
               FROM n;
             WITH RECURSIVE n(i) AS (VALUES(0) UNION ALL SELECT i+1 FROM n WHERE i<199)
               INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
                   idempotency_key,notice_json,attention,deliver_after_ms,state,created_at_ms,runner_next_step)
               SELECT 'item-'||i,'core','test','head','head-'||(i%42),'test','item-'||i,
                   json_object('pad',printf('%.*c',3500,'i')),
                   CASE WHEN i=20 THEN 'ride' ELSE 'wake' END,i+1,'pending',i,i=0 FROM n;",
        )
    }).unwrap();

    let cold = |sql: &str| {
        let c = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
        let mut stmt = c.prepare(sql).unwrap();
        crate::cold_read_test::count(&c, || {
            stmt.query_map([], |row| {
                (0..11)
                    .map(|i| row.get::<_, Value>(i))
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
        })
    };
    // The two plans visit the heads in different orders, which nobody relies on.
    let (mut before, old_pages) = cold(ORIGINAL);
    let (mut after, new_pages) = cold(RUNNER_PAUSE_HOLDS_SQL);
    for rows in [&mut before, &mut after] {
        rows.sort_by_key(|row| format!("{row:?}"));
    }
    assert_eq!(before, after);
    let holds = store.inbox_runner_head_pause_holds().unwrap();
    assert_eq!(holds.len(), 2);
    let mut clocks: Vec<_> = holds
        .into_iter()
        .map(|(binding, _, _, _, waiting)| (binding.agent_id, waiting))
        .collect();
    clocks.sort_unstable();
    assert_eq!(clocks, [("head-0".into(), 43), ("head-20".into(), 63)]);
    eprintln!("pause holds: {old_pages} -> {new_pages} cold pages");
    assert!(new_pages * 2 < old_pages);
}
