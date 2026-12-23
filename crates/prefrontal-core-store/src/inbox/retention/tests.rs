use super::*;
use crate::relay_record::RELAY_RESULT_SWEEP_BATCH_SIZE;

fn fixture() -> (crate::ScratchDir, crate::AlfonsoCoreStore) {
    let dir = crate::ScratchDir::new("held-retention");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "held-retention",
        dir.join("store.sqlite").to_string_lossy(),
    ))
    .unwrap();
    (dir, store)
}

fn item(conn: &Connection, id: &str, state: &str, family: &str) {
    let source =
        json!({"kind":"result","result":{"text":"private screen"},"full_text":"private screen"});
    let notice = Notice::new(
        id,
        Content::text("private screen"),
        cortexkit_role_agent_inbox::post::Attention::Wake,
    );
    conn.execute("INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,family,
        idempotency_key,source_json,notice_json,attention,deliver_after_ms,state,created_at_ms,terminal_at_ms)
        VALUES(?1,'core',?4,'head','head',?4,?1,?2,?3,'wake',0,?5,1,100)",
        params![id,source.to_string(),serde_json::to_string(&notice).unwrap(),family,state]).unwrap();
    prepare_item(conn, id, family, &source, &notice).unwrap();
}

#[test]
fn held_copy_sweep_is_indexed_bounded_and_excludes_legacy_bodies() {
    let (_dir, store) = fixture();
    store.with_conn(|conn| {
        for index in 0..RELAY_RESULT_SWEEP_BATCH_SIZE + 2 {
            let id = format!("item-{index:03}");
            item(conn, &id, "landed", "external_event");
            conn.execute("INSERT INTO relay_late_intake(provider,custodian,call_key,event_id,entry_json,inbox_item_id,entry_stub_json)
                VALUES('screen','core',?1,?1,'private screen',?1,'{\"body_cleared\":true}')", [&id])?;
        }
        item(conn, "legacy", "landed", "external_event");
        conn.execute("UPDATE inbox_item SET result_source_stub_json=NULL,result_notice_stub_json=NULL WHERE item_id='legacy'", [])?;
        let plan = conn.prepare(&format!("EXPLAIN QUERY PLAN {ITEM_CANDIDATE}"))?
            .query_map([i64::MAX], |r| r.get::<_, String>(3))?.collect::<rusqlite::Result<Vec<_>>>()?.join("\n");
        assert!(plan.contains("inbox_held_result_retention_idx"), "{plan}");
        assert!(!plan.contains("SCAN inbox_item"), "{plan}");
        let plan = conn.prepare(&format!("EXPLAIN QUERY PLAN {ATTEMPT_CANDIDATE}"))?
            .query_map([i64::MAX], |r| r.get::<_, String>(3))?.collect::<rusqlite::Result<Vec<_>>>()?.join("\n");
        assert!(plan.contains("inbox_attempt_held_retention_idx"), "{plan}");
        Ok(())
    }).unwrap();
    assert_eq!(
        store.sweep_relay_results(i64::MAX).unwrap(),
        RELAY_RESULT_SWEEP_BATCH_SIZE
    );
    let cleared: usize = store
        .with_conn(|conn| {
            conn.query_row(
                "SELECT count(*) FROM relay_late_intake WHERE body_cleared=1",
                [],
                |r| crate::sql_int::get(r, 0),
            )
        })
        .unwrap();
    assert_eq!(cleared, RELAY_RESULT_SWEEP_BATCH_SIZE);
    assert_eq!(store.sweep_relay_results(i64::MAX).unwrap(), 2);
    assert!(!store.inbox_get("legacy").unwrap().unwrap().body_cleared);
}

#[test]
fn attempt_retention_requires_every_member_and_effect_to_be_terminal() {
    let (_dir, store) = fixture();
    for (index, (phase, member, other, effect, settled)) in [
        ("ready", "landed", "landed", "completed", Some(100)),
        ("sending", "in_flight", "landed", "completed", Some(100)),
        ("settled", "unconfirmed", "landed", "completed", Some(100)),
        ("abandoned", "pending", "landed", "completed", Some(100)),
        ("settled", "landed", "unconfirmed", "completed", Some(100)),
        ("settled", "landed", "landed", "outcome_unknown", None),
        ("settled", "landed", "landed", "sent_pending", None),
        ("settled", "landed", "landed", "not_sent", None),
    ]
    .into_iter()
    .enumerate()
    {
        let id = format!("inbox-held-{index}");
        let held = format!("held-{index}");
        let sibling = format!("sibling-{index}");
        store.with_conn(|conn| {
            conn.execute("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,
                residence_epoch,delivery_mode,phase,bytes,wire_request_json,created_at_ms,settled_at_ms,held_result,body_stub_json)
                VALUES(?1,?1,'head','head','wake','pi','{}',1,'idle',?2,X'73637265656e','{\"text\":\"screen\"}',1,100,1,'{\"body_cleared\":true}')", params![id,phase])?;
            item(conn, &held, member, "external_event");
            item(conn, &sibling, other, "review_round");
            for (ordinal, item_id) in [&held, &sibling].into_iter().enumerate() {
                conn.execute("INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal,kept,classification) VALUES(?1,?2,?3,1,'body')", params![id,item_id,crate::sql_int::bind(ordinal)?])?;
            }
            conn.execute("INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,payload_json,status,created_at,settled_at,body_stub_json,host_effect_params_json)
                VALUES(?1,'prompt_session','session','pi-plugin:fixture',0,'{\"text\":\"screen\"}',?2,1,?3,'{\"body_cleared\":true}','{\"text\":\"screen\"}')", params![id,effect,settled])?;
            Ok(())
        }).unwrap();
    }
    store.sweep_relay_results(i64::MAX).unwrap();
    for index in 0..8 {
        let id = format!("inbox-held-{index}");
        let attempt = store.inbox_attempt(&id).unwrap().unwrap();
        assert!(!attempt.body_cleared, "{id}");
        assert_eq!(attempt.bytes.as_deref(), Some(b"screen".as_slice()));
        assert_eq!(attempt.wire_request, Some(json!({"text":"screen"})));
        assert!(!store.effect_body_cleared(&id).unwrap());
    }
    // The last composition can close later; its ten-minute clock starts only
    // after the last uncertainty is resolved, not at its older phase timestamp.
    store.with_conn(|conn| {
        conn.execute("UPDATE effect_intent SET status='terminal',settled_at=1000 WHERE effect_id='inbox-held-7'", [])?;
        Ok(())
    }).unwrap();
    store
        .sweep_relay_results(1000 + crate::relay_record::RELAY_RESULT_REPLAY_WINDOW_MS - 1)
        .unwrap();
    assert!(
        !store
            .inbox_attempt("inbox-held-7")
            .unwrap()
            .unwrap()
            .body_cleared
    );
    store
        .sweep_relay_results(1000 + crate::relay_record::RELAY_RESULT_REPLAY_WINDOW_MS)
        .unwrap();
    assert!(
        store
            .inbox_attempt("inbox-held-7")
            .unwrap()
            .unwrap()
            .body_cleared
    );
    // A landed review's source remains unchanged; no new review snapshot is
    // created merely to retain a frozen composition after review deletion.
    assert!(!store.inbox_get("sibling-7").unwrap().unwrap().body_cleared);
}

#[test]
fn unfiled_intake_keeps_unknown_and_undelivered_bodies_but_releases_confirmed_terminal_copies() {
    use crate::relay_record::{LateApply, RelayContext};
    let (_dir, store) = fixture();
    let now = store
        .with_conn(|conn| {
            conn.query_row("SELECT started_at FROM relay_result_retention", [], |r| {
                r.get::<_, i64>(0)
            })
        })
        .unwrap();
    let context = RelayContext {
        session: "head".into(),
        harness: "pi".into(),
        project_root: "/project".into(),
        project_id: None,
        facts: Value::Null,
        scope: None,
        origin: None,
    };
    let mut keys = vec!["unknown-call".to_owned()];
    for disposition in ["undelivered", "delivered", "retired", "unconfirmed_cancel"] {
        let (record, _) = store
            .begin_relay("screen", "computer_use", &context, &json!({}), now)
            .unwrap();
        store
            .finish_relay(
                &record.id,
                "completed",
                &json!({"text":"private screen"}),
                disposition == "unconfirmed_cancel",
            )
            .unwrap();
        if disposition == "delivered" {
            store.mark_relay_delivered(&record.id).unwrap();
        } else if disposition == "retired" {
            store
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE relay_record SET result_retired_at=?2 WHERE id=?1",
                        params![record.id, now],
                    )
                })
                .unwrap();
        } else if disposition == "unconfirmed_cancel" {
            store.mark_relay_delivered(&record.id).unwrap();
            store
                .with_conn(|conn| {
                    conn.execute(
                        "UPDATE relay_record SET cancel_reason='stopped' WHERE id=?1",
                        [&record.id],
                    )
                })
                .unwrap();
        }
        keys.push(record.call_key());
    }
    let entries: Vec<_> = keys.iter().enumerate().map(|(index, key)| json!({
        "kind":"result","owner":prefrontal_core::module_name!("reserved:", ""),"ref":"head","scope_epoch":1,
        "custodian":prefrontal_core::module_name!("reserved:", ""),"call_key":key,"event_id":format!("event-{index}"),
        "settled_at":now,"reduced":false,"result":{"text":"private screen"}
    })).collect();
    let reply = serde_json::from_value(
        json!({"entries":entries,"cursor":{"provider_incarnation":"inc","seq":5},"more":false}),
    )
    .unwrap();
    let mut expected = (0..4).map(|_| LateApply::Unmatched).collect::<Vec<_>>();
    expected.push(LateApply::Cancelled);
    assert_eq!(
        store.apply_late_results("screen", &reply, now).unwrap(),
        expected
    );
    store.sweep_relay_results(i64::MAX).unwrap();
    store
        .with_conn(|conn| {
            for (index, key) in keys.iter().enumerate() {
                let (body, cleared): (String, bool) = conn.query_row(
                    "SELECT entry_json,body_cleared FROM relay_late_intake WHERE call_key=?1",
                    [key],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                assert_eq!(cleared, matches!(index, 2 | 3));
                assert_eq!(body.contains("private screen"), !matches!(index, 2 | 3));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store.apply_late_results("screen", &reply, now).unwrap(),
        (0..5).map(|_| LateApply::Duplicate).collect::<Vec<_>>()
    );
}
