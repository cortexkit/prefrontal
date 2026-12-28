use super::*;

#[test]
fn parent_notice_delivery_seeks_the_current_receipts() {
    let scratch = crate::ScratchDir::new("parent-notice-delivery-seek");
    let descriptor = crate::dev_descriptor(
        "parent-notice-delivery-seek",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor)
        .unwrap()
        .with_test_scratch(scratch);
    store.with_conn_mut(|conn| {
        let tx = conn.transaction()?;
        tx.execute_batch(
            "INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,parent_session_id,question,asked_at)
                 VALUES('ask','parent_session','worker','parent','Current question?',1);
             INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
                                       residence_epoch,delivery_mode,phase,created_at_ms,sending_at_ms)
                 VALUES('inbox-parent','send','head','head','wake','runner','{\"session\":\"parent\"}',1,'body','settled',1,2);
             WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1600)
             INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,idempotency_key,
                                    notice_json,attention,deliver_after_ms,state,created_at_ms)
               SELECT 'history-'||i,'p','s','head','head','peer_message','key-'||i,
                      json_object('body',printf('%01600d',0)),'wake',1,'landed',1 FROM n;
             WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<400)
             INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,payload_json,status,created_at,settled_at)
               SELECT 'effect-'||i,'reminder','other-'||i,'provider',1,
                      json_object('body',printf('%01600d',0)),'completed',1,2 FROM n;
             ANALYZE;",
        )?;
        let ask = crate::ask::ask_by_id_in(&tx, "ask")?.unwrap();
        let framing = crate::effects::ask_reminder_framing_key(&ask, 1);
        tx.execute(
            "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,idempotency_key,
                                    source_json,notice_json,attention,deliver_after_ms,state,landing_kind,attempt_id,
                                    created_at_ms,terminal_at_ms)
             VALUES ('wrong-framing','p','s','head','head','ask_wake','wrong',
                      json_object('key','ask','framing_key','old'),json_object('content',json_object('text',?1)),
                      'wake',1,'landed','body','inbox-parent',1,3),
                    ('right','p','s','head','head','ask_wake','right',
                      json_object('key','ask','framing_key',?2),json_object('content',json_object('text',?1)),
                      'wake',1,'landed','body','inbox-parent',1,9)",
            rusqlite::params![ask.question, framing],
        )?;
        tx.execute(
            "INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,payload_json,status,created_at,settled_at)
             VALUES ('legacy','reminder','parent','provider',1,
               json_object('ask_reminder',json_object('asks',json_array(json_object('ask_id','ask','framing_key',?1)))),
               'completed',1,7)",
            [&framing],
        )?;
        tx.commit()
    }).unwrap();
    store
        .with_read(|conn| {
            let ask = crate::ask::ask_by_id_in(conn, "ask")?.unwrap();
            let misses = || {
                let (mut current, mut high) = (0, 0);
                // The borrowed connection owns this SQLite handle throughout the call.
                let code = unsafe {
                    rusqlite::ffi::sqlite3_db_status(
                        conn.handle(),
                        rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
                        &mut current,
                        &mut high,
                        0,
                    )
                };
                assert_eq!(code, rusqlite::ffi::SQLITE_OK);
                current
            };
            conn.execute_batch("PRAGMA shrink_memory")?;
            let before = misses();
            let projection = ask_wire_projection_in(conn, &ask, false)?;
            let pages = misses() - before;
            assert_eq!(projection["noticeDeliveredAtMs"], 7);
            assert!(
                pages < 100,
                "one ask loaded {pages} pages of unrelated history"
            );
            Ok(())
        })
        .unwrap();
}
