use super::*;

#[test]
fn recovery_attempt_sort_and_page_do_not_read_bodies() {
    let db = TestDb::new("recovery-key-sort");
    let store = db.open();
    create(&store, "ct-key-sort", 1);
    let mut expected = Vec::new();
    for (id, due) in [("z", 20), ("a", 10), ("b", 10)] {
        let mut input = attempt(id, "ct-key-sort", ConsultPhase::Classify, -1, id, 1, 0);
        input.send_payload_json = json!({"body":"x".repeat(600_000),"id":id}).to_string();
        input.payload_digest = payload_digest(&input.send_payload_json).unwrap();
        input.next_action_at = due;
        store.prepare_llm_attempt(&input, 2).unwrap();
        let mut row = store.get_llm_attempt(id).unwrap().unwrap();
        row.send_payload_json.clear();
        expected.push(row);
    }
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE llm_attempt SET phase_epoch=phase_epoch+1 WHERE attempt_id='z'",
                [],
            )
        })
        .unwrap();
    expected.retain(|row| row.attempt_id != "z");
    expected.sort_by_key(|row| (row.next_action_at, row.created_at, row.attempt_id.clone()));
    store
        .with_read(|conn| {
            let mut stmt = conn.prepare(RECOVERY_ATTEMPT_IDS_SQL)?;
            assert_eq!(
                stmt.column_count(),
                1,
                "the sorter must not carry the full frozen send body"
            );
            let ids = stmt
                .query_map(params!["[\"ct-key-sort\"]", 30], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert_eq!(ids, ["a", "b", "z"]);
            let mut explain = conn.prepare(&format!("EXPLAIN {RECOVERY_ATTEMPT_IDS_SQL}"))?;
            let columns = explain
                .query_map(params!["[\"ct-key-sort\"]", 30], |row| {
                    Ok((row.get::<_, String>(1)?, row.get::<_, i64>(3)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            assert!(
                columns
                    .iter()
                    .filter(|(op, _)| op == "MakeRecord")
                    .all(|(_, width)| *width <= 5),
                "only identity and ordering keys may enter a sorter record: {columns:?}"
            );
            Ok(())
        })
        .unwrap();
    let before = AlfonsoCoreStore::attempt_body_reads_for_test();
    let page = store
        .consult_recovery_page_for_ids(30, &["ct-key-sort".into()])
        .unwrap();
    assert_eq!(
        page.due_attempts, expected,
        "the page returns current attempts in order with metadata only"
    );
    assert_eq!(
        AlfonsoCoreStore::attempt_body_reads_for_test() - before,
        0,
        "even stale rows selected by the ID query must not load a frozen body"
    );
}
