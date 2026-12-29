use super::*;

fn input(sender: &str, key: Option<&str>, now: i64) -> NewUserNotice {
    NewUserNotice {
        words_json: None,
        sender_kind: "agent".into(),
        sender_id: sender.into(),
        subject_agent_id: Some(sender.into()),
        key: key.map(str::to_owned),
        requested_severity: "urgent".into(),
        delivered_severity: "attention".into(),
        rate_limit_mark: "urgent_hourly".into(),
        title: "stored title".into(),
        body: Some("stored body".into()),
        attachments: Some(r#"[{"type":"url","url":"https://example.com"}]"#.into()),
        now,
    }
}

fn schema() -> Connection {
    let conn = crate::baseline::test_connection();
    conn.pragma_update(None, "foreign_keys", true).unwrap();
    // The baseline is older than this column (migration 945).
    conn.execute_batch("ALTER TABLE user_notice ADD COLUMN words_json TEXT")
        .unwrap();
    conn.execute_batch(include_str!("../../migrations/951_user_notice_push.sql"))
        .unwrap();
    conn
}

fn index_columns(conn: &Connection, index: &str) -> Vec<String> {
    conn.prepare(&format!("PRAGMA index_info('{index}')"))
        .unwrap()
        .query_map([], |row| row.get(2))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
}

#[test]
fn user_notice_round_trip_and_sender_listing() {
    let scratch = crate::ScratchDir::new("user-notice-store");
    let descriptor = crate::dev_descriptor(
        "user-notice-store",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    let mut first = store
        .create_user_notice(&input("head-a", Some("release:1"), 100))
        .unwrap();
    assert!(first.id > 0);
    assert_eq!(
        serde_json::to_value(&first).unwrap()["id"],
        serde_json::json!(first.id)
    );
    assert_eq!(first.state, "unread");
    assert_eq!(first.update_count, 1);
    assert_eq!(first.created_at, 100);
    assert_eq!(first.updated_at, 100);
    assert_eq!(first.last_pushed_severity, None);
    assert_eq!(first.pushed_update_count, None);
    assert_eq!(first.read_at, None);
    assert_eq!(first.dismissed_at, None);
    assert_eq!(first.resolved_at, None);
    assert_eq!(first.expired_at, None);
    assert_eq!(first.pushed_at, None);
    assert_eq!(
        store.get_user_notice(first.id).unwrap(),
        Some(first.clone())
    );
    assert_eq!(
        store
            .get_user_notice_by_key("agent", "head-a", "release:1")
            .unwrap(),
        Some(first.clone())
    );
    assert_eq!(
        store
            .get_user_notice_by_key("agent", "head-b", "release:1")
            .unwrap(),
        None
    );
    assert_eq!(store.get_user_notice(i64::MAX).unwrap(), None);

    let second = store
        .create_user_notice(&input("head-a", None, 100))
        .unwrap();
    store
        .create_user_notice(&input("head-b", Some("release:1"), 200))
        .unwrap();
    assert_eq!(
        store
            .list_user_notices_for_sender("agent", "head-a", 100)
            .unwrap()
            .iter()
            .map(|n| n.id)
            .collect::<Vec<_>>(),
        vec![second.id, first.id]
    );
    assert_eq!(
        store
            .list_user_notices_for_sender("agent", "head-a", 0)
            .unwrap()
            .len(),
        1
    );

    first.subject_agent_id = None;
    first.requested_severity = "info".into();
    first.delivered_severity = "info".into();
    first.last_pushed_severity = Some("attention".into());
    first.pushed_update_count = Some(1);
    first.rate_limit_mark = "daily".into();
    first.update_count = 2;
    first.title = "replacement".into();
    first.body = None;
    first.attachments = None;
    first.resolution = Some("stored resolution".into());
    first.state = "dismissed".into();
    first.updated_at = 300;
    first.read_at = Some(210);
    first.dismissed_at = Some(220);
    first.resolved_at = Some(230);
    first.expired_at = Some(240);
    first.pushed_at = Some(150);
    assert!(store.save_user_notice(&first).unwrap());
    assert_eq!(
        store.get_user_notice(first.id).unwrap(),
        Some(first.clone())
    );
    assert_eq!(
        store
            .list_user_notices_for_sender("agent", "head-a", 100)
            .unwrap(),
        vec![second]
    );
    drop(store);
    let reopened = crate::AlfonsoCoreStore::open(&descriptor).unwrap();
    assert_eq!(
        reopened.get_user_notice(first.id).unwrap(),
        Some(first.clone())
    );
    first.sender_id = "head-b".into();
    assert!(!reopened.save_user_notice(&first).unwrap());
}

#[test]
fn user_notice_keys_stay_unique_across_lifecycle_states() {
    let conn = schema();
    let keyed = input("head", Some("one-key"), 1);
    let notice = insert_conn(&conn, &keyed).unwrap();
    for state in ["unread", "read", "resolved", "dismissed"] {
        conn.execute(
            "UPDATE user_notice SET state=?1,expired_at=5 WHERE id=?2",
            params![state, notice.id],
        )
        .unwrap();
        assert!(
            insert_conn(&conn, &keyed).is_err(),
            "duplicate key in {state}"
        );
    }
    insert_conn(&conn, &input("other-head", Some("one-key"), 1)).unwrap();
    insert_conn(&conn, &input("head", None, 1)).unwrap();
    insert_conn(&conn, &input("head", None, 1)).unwrap();
    let mut system = input("system", Some("one-key"), 1);
    system.sender_kind = "system".into();
    insert_conn(&conn, &system).unwrap();
    for (column, value) in [
        ("sender_kind", "worker"),
        ("requested_severity", "critical"),
        ("delivered_severity", "critical"),
        ("last_pushed_severity", "critical"),
        ("rate_limit_mark", "hourly"),
        ("state", "expired"),
    ] {
        assert!(conn
            .execute(
                &format!("UPDATE user_notice SET {column}=?1 WHERE id=?2"),
                params![value, notice.id]
            )
            .is_err());
    }
    assert_eq!(
        conn.query_row(
            "SELECT type FROM pragma_table_info('user_notice') WHERE name='id'",
            [],
            |row| row.get::<_, String>(0)
        )
        .unwrap(),
        "INTEGER"
    );
    assert_eq!(conn.query_row("SELECT [unique] FROM pragma_index_list('user_notice') WHERE name='user_notice_sender_key' AND partial=1", [], |row| row.get::<_, i64>(0)).unwrap(), 1);
}

#[test]
fn user_notice_mute_scope_distinguishes_empty_prefix_from_sender() {
    let conn = schema();
    conn.execute_batch(
        "INSERT INTO user_notice_mute(sender_kind,sender_id,scope,prefix,until) VALUES
        ('agent','head','sender',NULL,NULL),('agent','head','prefix','',100),
        ('system','system','prefix','host',NULL);",
    )
    .unwrap();
    assert_eq!(
        conn.query_row("SELECT count(*) FROM user_notice_mute", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        3
    );
    assert_eq!(
        conn.query_row(
            "SELECT typeof(id) FROM user_notice_mute LIMIT 1",
            [],
            |row| row.get::<_, String>(0)
        )
        .unwrap(),
        "integer"
    );
    for values in [
        "('agent','head','sender',NULL)",
        "('agent','head','prefix','')",
        "('agent','head','prefix',NULL)",
        "('agent','head','sender','')",
        "('agent','head','other','x')",
        "('system','system','sender',NULL)",
    ] {
        assert!(conn.execute(&format!("INSERT INTO user_notice_mute(sender_kind,sender_id,scope,prefix) VALUES {values}"), []).is_err());
    }
}

#[test]
fn user_notice_reply_summary_charge_and_attention_schema() {
    let conn = schema();
    let notice = insert_conn(&conn, &input("head", Some("key"), 10)).unwrap();
    assert_eq!(conn.query_row("SELECT last_attention_push_at,summary_pass_counter FROM user_notice_attention WHERE id=1", [], |row| Ok((row.get::<_, Option<i64>>(0)?, row.get::<_, i64>(1)?))).unwrap(), (None, 0));
    assert!(conn
        .execute("INSERT INTO user_notice_attention(id) VALUES (2)", [])
        .is_err());
    conn.execute(
        "INSERT INTO user_notice_client_reply VALUES ('agent','head','client',?1,'{\"id\":1}')",
        [notice.id],
    )
    .unwrap();
    assert!(conn
        .execute(
            "INSERT INTO user_notice_client_reply VALUES ('agent','head','client',?1,'{}')",
            [notice.id]
        )
        .is_err());
    conn.execute(
        "INSERT INTO user_notice_client_reply VALUES ('agent','other','client',?1,'{}')",
        [notice.id],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO user_notice_summary_push VALUES (1,?1,10)",
        [notice.id],
    )
    .unwrap();
    assert!(conn
        .execute(
            "INSERT INTO user_notice_summary_push VALUES (1,?1,10)",
            [notice.id]
        )
        .is_err());
    conn.execute(
        "INSERT INTO user_notice_send_charge VALUES ('agent','head','key',?1,'urgent',1,10)",
        [notice.id],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO user_notice_send_charge VALUES ('agent','head',NULL,?1,'daily',0,10)",
        [notice.id],
    )
    .unwrap();
    assert!(conn
        .execute(
            "INSERT INTO user_notice_send_charge VALUES ('agent','head',NULL,?1,'weekly',0,10)",
            [notice.id]
        )
        .is_err());
    assert!(conn
        .execute(
            "INSERT INTO user_notice_send_charge VALUES ('agent','head',NULL,?1,'daily',2,10)",
            [notice.id]
        )
        .is_err());
    assert!(conn
        .execute(
            "INSERT INTO user_notice_summary_push VALUES (2,9999,10)",
            []
        )
        .is_err());
    assert_eq!(
        index_columns(&conn, "user_notice_send_charge_window"),
        ["sender_kind", "sender_id", "window", "counted_at"]
    );
    assert_eq!(
        index_columns(&conn, "user_notice_send_charge_key"),
        ["sender_kind", "sender_id", "key", "window", "counted_at"]
    );
    conn.execute("INSERT INTO user_notice_mute(sender_kind,sender_id,scope) VALUES ('agent','head','sender')", []).unwrap();
    conn.execute("DELETE FROM user_notice WHERE id=?1", [notice.id])
        .unwrap();
    for table in [
        "user_notice_client_reply",
        "user_notice_summary_push",
        "user_notice_send_charge",
    ] {
        assert_eq!(
            conn.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| row
                .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
    assert_eq!(
        conn.query_row("SELECT count(*) FROM user_notice_mute", [], |row| row
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        conn.query_row("PRAGMA integrity_check", [], |row| row.get::<_, String>(0))
            .unwrap(),
        "ok"
    );
    assert!(conn
        .prepare("PRAGMA foreign_key_check")
        .unwrap()
        .query([])
        .unwrap()
        .next()
        .unwrap()
        .is_none());
}
