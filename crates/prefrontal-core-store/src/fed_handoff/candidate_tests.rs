use std::ffi::c_void;

use super::*;

#[test]
fn candidate_page_reads_pending_targets_and_loads_itself_in_one_statement() {
    let scratch = crate::ScratchDir::new("fed-candidate-page");
    let descriptor = crate::dev_descriptor(
        "fed-candidate-page",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor)
        .unwrap()
        .with_test_scratch(scratch);
    let body = serde_json::to_string(&Notice::new(
        "fixture",
        Content::text("candidate body"),
        Attention::Wake,
    ))
    .unwrap();
    store
        .with_conn_mut(|conn| {
            let tx = conn.transaction()?;
            tx.execute_batch(
                "INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms,holder_box)
                 VALUES ('remote-a','held_elsewhere',3,1,'box-a'),
                        ('remote-b','held_elsewhere',4,1,'box-b'),
                        ('local','held_here',5,1,'box-local');",
            )?;
            tx.execute(
                "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1600)
                 INSERT INTO inbox_item(insert_seq,item_id, principal, delegated_source, target_kind,
                                        target_id, family, idempotency_key, notice_json, attention,
                                        deliver_after_ms, state, created_at_ms)
                 SELECT i,'item-'||i,'p','s','head',CASE WHEN i % 2=0 THEN 'remote-a' ELSE 'remote-b' END,
                        'peer_message','key-'||i,?1,'wake',1,CASE WHEN i % 20=0 OR i % 20=1 THEN 'pending' ELSE 'landed' END,1
                   FROM n",
                [&body],
            )?;
            tx.execute_batch(
                "UPDATE inbox_item SET family='room_post' WHERE insert_seq=20;
                 UPDATE inbox_item SET target_id='local' WHERE insert_seq=21;
                 UPDATE inbox_item SET deliver_after_ms=2 WHERE insert_seq=40;
                 INSERT INTO fed_handoff_held(item_id,reason,at_ms) VALUES('item-41','files',1);",
            )?;
            tx.commit()
        })
        .unwrap();
    store
        .with_read(|conn| {
            let oracle = (60..1600)
                .filter(|i| matches!(i % 20, 0 | 1))
                .take(64)
                .map(|i| {
                    let item = inbox::load_item(conn, &format!("item-{i}"))?.unwrap();
                    let (agent, dest, epoch) = if i % 2 == 0 {
                        ("remote-a", "box-a", 3)
                    } else {
                        ("remote-b", "box-b", 4)
                    };
                    Ok((item, agent, dest, epoch))
                })
                .collect::<rusqlite::Result<Vec<_>>>()?;

            unsafe extern "C" fn count_statement(
                _: u32,
                context: *mut c_void,
                _: *mut c_void,
                _: *mut c_void,
            ) -> i32 {
                // This counter belongs to the calling thread and lives until tracing stops.
                unsafe { *context.cast::<usize>() += 1 };
                0
            }
            conn.execute_batch("PRAGMA shrink_memory")?;
            let mut statements = 0_usize;
            unsafe {
                rusqlite::ffi::sqlite3_trace_v2(
                    conn.handle(),
                    rusqlite::ffi::SQLITE_TRACE_STMT,
                    Some(count_statement),
                    (&mut statements as *mut usize).cast(),
                );
            }
            let result = read_fed_candidates_in(conn, 1, 1);
            unsafe {
                rusqlite::ffi::sqlite3_trace_v2(conn.handle(), 0, None, std::ptr::null_mut());
            }
            let candidates = result?;
            assert_eq!(candidates.len(), oracle.len());
            for (candidate, (item, agent, dest, epoch)) in candidates.iter().zip(oracle) {
                assert_eq!(candidate.item, item);
                assert_eq!(candidate.agent_id, agent);
                assert_eq!(candidate.dest_box, dest);
                assert_eq!(candidate.gen, epoch);
            }
            assert_eq!(
                statements, 1,
                "read the page without point queries for its items"
            );
            Ok(())
        })
        .unwrap();
}
