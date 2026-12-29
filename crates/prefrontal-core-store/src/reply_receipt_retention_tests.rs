use super::*;

fn store(name: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
    let scratch = crate::ScratchDir::new(name);
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        name,
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (scratch, store)
}

fn count(store: &AlfonsoCoreStore, sql: &str) -> i64 {
    store
        .with_read(|conn| conn.query_row(sql, [], |row| row.get(0)))
        .unwrap()
}

fn insert_flow_receipts(store: &AlfonsoCoreStore, prefix: &str, created_at: Option<i64>, n: usize) {
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            for i in 0..n {
                tx.execute(
                    "INSERT INTO flow_sink_receipt(request_key,payload_digest,reply_json,created_at)
                     VALUES(?1,printf('%064d',0),'{}',?2)",
                    params![format!("{prefix}-{i}"), created_at],
                )?;
            }
            tx.commit()
        })
        .unwrap();
}

#[test]
fn reply_receipts_past_their_window_are_deleted_and_recent_ones_kept() {
    let (_scratch, store) = store("reply-receipt-window");
    let now = 100 * DAY_MS;
    store
        .save_say_tool_reply("say-recent", r#"{"ok":true}"#)
        .unwrap();
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM say_tool_reply WHERE call_id='say-recent' AND created_at IS NOT NULL"
        ),
        1,
        "a saved reply records when it was saved"
    );
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "UPDATE say_tool_reply SET created_at={recent} WHERE call_id='say-recent';
                 INSERT INTO say_tool_reply(call_id,reply_json,created_at) VALUES
                     ('say-old','{{}}',{old}),('say-boundary','{{}}',{boundary});",
                recent = now - DAY_MS,
                old = now - SAY_TOOL_REPLY_REPLAY_WINDOW_MS - 1,
                boundary = now - SAY_TOOL_REPLY_REPLAY_WINDOW_MS,
            ))
        })
        .unwrap();
    insert_flow_receipts(
        &store,
        "flow-old",
        Some(now - FLOW_SINK_RECEIPT_REPLAY_WINDOW_MS - 1),
        2,
    );
    insert_flow_receipts(&store, "flow-recent", Some(now - DAY_MS), 1);

    assert_eq!(store.prune_reply_receipts(now).unwrap(), 3);
    let say: Vec<String> = store
        .with_read(|conn| {
            conn.prepare("SELECT call_id FROM say_tool_reply ORDER BY call_id")?
                .query_map([], |row| row.get(0))?
                .collect()
        })
        .unwrap();
    assert_eq!(say, ["say-boundary", "say-recent"]);
    assert_eq!(count(&store, "SELECT count(*) FROM flow_sink_receipt"), 1);
    let writers = store.writer_access_call_count();
    assert_eq!(store.prune_reply_receipts(now).unwrap(), 0);
    assert_eq!(
        store.writer_access_call_count(),
        writers,
        "a pass with nothing due takes no writer"
    );
}

#[test]
fn receipts_saved_before_the_column_count_from_the_migration() {
    let (_scratch, store) = store("reply-receipt-epoch");
    insert_flow_receipts(&store, "legacy", None, 3);
    let migrated_at = count(&store, "SELECT migrated_at FROM flow_sink_receipt_epoch");
    // Inside the window after the migration, legacy rows stay.
    assert_eq!(
        store
            .prune_reply_receipts(migrated_at + FLOW_SINK_RECEIPT_REPLAY_WINDOW_MS - 1)
            .unwrap(),
        0
    );
    assert_eq!(count(&store, "SELECT count(*) FROM flow_sink_receipt"), 3);
    assert_eq!(
        store
            .prune_reply_receipts(migrated_at + FLOW_SINK_RECEIPT_REPLAY_WINDOW_MS + 1)
            .unwrap(),
        3
    );
    assert_eq!(count(&store, "SELECT count(*) FROM flow_sink_receipt"), 0);
}

#[test]
fn a_large_backlog_is_deleted_in_bounded_batches_over_passes() {
    let (_scratch, store) = store("reply-receipt-batches");
    let now = 100 * DAY_MS;
    let per_pass = BATCH * BATCHES_PER_PASS;
    insert_flow_receipts(&store, "old", Some(1), per_pass + 100);
    let ample_time = Duration::from_secs(60);
    assert_eq!(
        store
            .prune_reply_receipts_with_budget(now, ample_time)
            .unwrap(),
        per_pass
    );
    assert_eq!(count(&store, "SELECT count(*) FROM flow_sink_receipt"), 100);
    assert_eq!(
        store
            .prune_reply_receipts_with_budget(now, ample_time)
            .unwrap(),
        100
    );
    assert_eq!(count(&store, "SELECT count(*) FROM flow_sink_receipt"), 0);
}

#[test]
fn a_timed_out_reply_page_continues_to_the_cutoff() {
    let (_scratch, store) = store("reply-receipt-partial");
    let now = 100 * DAY_MS;
    let cutoff = now - FLOW_SINK_RECEIPT_REPLAY_WINDOW_MS;
    insert_flow_receipts(&store, "old", Some(cutoff - 1), BATCHES_PER_PASS + 1);
    insert_flow_receipts(&store, "boundary", Some(cutoff), 1);
    assert_eq!(
        store
            .prune_reply_receipts_with_budget(now, Duration::ZERO)
            .unwrap(),
        BATCHES_PER_PASS
    );
    assert_eq!(
        store
            .prune_reply_receipts_with_budget(now, Duration::ZERO)
            .unwrap(),
        1
    );
    let writers = store.writer_access_call_count();
    assert_eq!(
        store
            .prune_reply_receipts_with_budget(now, Duration::ZERO)
            .unwrap(),
        0
    );
    assert_eq!(store.writer_access_call_count(), writers);
    assert_eq!(
        count(
            &store,
            "SELECT count(*) FROM flow_sink_receipt WHERE request_key='boundary-0'"
        ),
        1
    );
}

#[test]
fn reply_receipt_retention_seeks_each_receipt_time_index() {
    let (_scratch, store) = store("reply-receipt-plan");
    for table in &TABLES {
        let plan: Vec<String> = store
            .with_read(|conn| {
                conn.prepare(&format!("EXPLAIN QUERY PLAN {}", table.candidates_sql()))?
                    .query_map(params![1, 1], |row| row.get::<_, String>(3))?
                    .collect()
            })
            .unwrap();
        let index = if table.table == "accepted_before" {
            "accepted_before_exchanged_at".to_owned()
        } else {
            format!("{}_created_at", table.table)
        };
        assert!(
            plan.iter().any(|detail| detail.contains(&index)),
            "{plan:?}"
        );
        assert!(
            !plan.iter().any(
                |detail| detail.starts_with(&format!("SCAN {} ", table.table))
                    || detail == &format!("SCAN {}", table.table)
            ),
            "{plan:?}"
        );
        let delete_plan: Vec<String> = store
            .with_read(|conn| {
                conn.prepare(&format!("EXPLAIN QUERY PLAN {}", table.delete_sql()))?
                    .query_map(params![1, 1], |row| row.get::<_, String>(3))?
                    .collect()
            })
            .unwrap();
        assert!(
            delete_plan
                .iter()
                .any(|detail| detail.contains("USING INTEGER PRIMARY KEY")),
            "{delete_plan:?}"
        );
    }
}
