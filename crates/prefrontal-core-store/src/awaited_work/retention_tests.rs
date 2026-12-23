use std::time::Instant;

use super::*;
use crate::{dev_descriptor, open_migrated_for_tests, ScratchDir};

const NOW: i64 = ITEM_RETENTION_MS + 2 * DELIVERED_RETENTION_MS;

fn fixture() -> (ScratchDir, AlfonsoCoreStore) {
    let scratch = ScratchDir::new("awaited-work-retention");
    let store = open_migrated_for_tests(&dev_descriptor(
        "awaited-work-retention",
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap();
    (scratch, store)
}

fn seed(store: &AlfonsoCoreStore, old: i64, landed: i64) {
    store
        .with_conn(|conn| {
            conn.execute(
                "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<?1+?2)
                 INSERT INTO awaited_work (module_id, work_key, owner_kind, owner_id, label, state,
                   instance, opened_at_ms, ended_at_ms, delivered_at_ms, summary)
                 SELECT 'test', printf('work-%05d', i), 'head', 'scope', 'work',
                    CASE WHEN i<=?1 THEN 'cancelled' ELSE 'done' END, 'test', 1,
                    CASE WHEN i<=?1 THEN 1 ELSE ?3 END,
                    CASE WHEN i>?1 THEN ?3 END, CASE WHEN i>?1 THEN hex(zeroblob(512)) END
                 FROM n",
                params![old, landed, NOW - 2 * DELIVERED_RETENTION_MS],
            )
        })
        .unwrap();
}

#[test]
fn prune_awaited_work_measures_one_chunk_on_25k_rows() {
    let (_scratch, store) = fixture();
    seed(&store, 12_500, 12_500);
    let start = Instant::now();
    let deleted = store
        .apply_awaited_work_retention(
            NOW,
            NOW - ITEM_RETENTION_MS,
            WRITE_BATCH,
            "awaited_work",
            PRUNABLE_ITEM,
            "DELETE FROM awaited_work",
        )
        .unwrap();
    let delete_elapsed = start.elapsed();
    let start = Instant::now();
    let cleared = store
        .apply_awaited_work_retention(
            NOW,
            NOW - DELIVERED_RETENTION_MS,
            WRITE_BATCH,
            CLEAR_SOURCE,
            CLEARABLE_PAYLOAD,
            CLEAR_PAYLOAD,
        )
        .unwrap();
    let clear_elapsed = start.elapsed();
    assert_eq!((deleted.len(), cleared.len()), (WRITE_BATCH, WRITE_BATCH));
    eprintln!(
        "awaited-work retention on a 25k-row fixture ({WRITE_BATCH} rows per transaction): \
         delete {delete_elapsed:?}; clear {clear_elapsed:?}; includes candidate discovery"
    );
}

#[test]
fn prune_awaited_work_commits_the_first_batch_before_a_later_failure() {
    let (_scratch, store) = fixture();
    seed(&store, 2 * WRITE_BATCH as i64, 0);
    store
        .with_conn(|conn| {
            conn.execute_batch(&format!(
                "CREATE TEMP TRIGGER stop_delete BEFORE DELETE ON awaited_work
                 WHEN OLD.work_key = 'work-{:05}'
                 BEGIN SELECT RAISE(ABORT, 'stop the second write batch'); END;",
                WRITE_BATCH + 1
            ))
        })
        .unwrap();

    assert!(store.prune_awaited_work(NOW, 2 * WRITE_BATCH).is_err());
    let remaining = store
        .with_read(|conn| {
            conn.query_row("SELECT count(*) FROM awaited_work", [], |row| {
                row.get::<_, i64>(0)
            })
        })
        .unwrap();
    assert_eq!(remaining, WRITE_BATCH as i64);
}

/// The clear step's candidate search as it ran before it was bounded at the
/// cutoff and pointed at the payload index: every ended row, in end order.
const UNBOUNDED_CLEAR_SEARCH: &str = "SELECT module_id, work_key FROM awaited_work NOT INDEXED
    WHERE ended_at_ms IS NOT NULL
    AND COALESCE(delivered_at_ms, CASE
        WHEN state IN ('cancelled', 'session_ended') OR result_dropped_at_ms IS NOT NULL
        THEN ended_at_ms END) <= ?1
    AND (summary IS NOT NULL OR more IS NOT NULL OR progress_text IS NOT NULL
      OR notice_record_writer IS NOT NULL OR notice_record_id IS NOT NULL
      OR progress_notice_record_writer IS NOT NULL OR progress_notice_record_id IS NOT NULL
      OR request_json IS NOT NULL OR caller_directory IS NOT NULL
      OR rest_not_kept <> 0 OR sidekick_show_more <> 0)
    ORDER BY ended_at_ms, rowid LIMIT ?2";

#[test]
fn clear_search_reads_only_rows_that_hold_payload_and_stops_at_the_cutoff() {
    let (_scratch, store) = fixture();
    let plan = store
        .with_read(|conn| {
            conn.prepare(&format!(
                "EXPLAIN QUERY PLAN {}",
                candidate_sql(CLEAR_SOURCE, CLEARABLE_PAYLOAD)
            ))?
            .query_map(params![NOW - DELIVERED_RETENTION_MS, 64], |row| {
                row.get::<_, String>(3)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap()
        .join("\n");
    assert_eq!(
        plan,
        "SEARCH awaited_work USING INDEX awaited_work_payload_ended (ended_at_ms<?)"
    );
}

/// Bounding the search at the cutoff and reading it from the payload index
/// clears the same rows, in the same order and batches, as the unbounded walk.
#[test]
fn clear_step_clears_what_the_unbounded_search_selected_in_the_same_order() {
    let (_scratch, store) = fixture();
    let cutoff = NOW - DELIVERED_RETENTION_MS;
    store
        .with_conn(|conn| {
            let mut insert = conn.prepare(
                "INSERT INTO awaited_work (module_id, work_key, owner_kind, owner_id, label, state,
                    instance, opened_at_ms, ended_at_ms, delivered_at_ms, result_dropped_at_ms,
                    summary, more, progress_text, notice_record_writer, notice_record_id,
                    progress_notice_record_writer, progress_notice_record_id, request_json,
                    caller_directory, rest_not_kept, sidekick_show_more)
                 VALUES ('test', ?1, 'head', 'scope', 'work', ?2, 'test', 1, ?3, ?4, ?5,
                    ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)",
            )?;
            let text = Some("payload");
            let none = None::<&str>;
            // (key, state, ended, delivered, dropped, which payload column is set)
            let rows: [(&str, &str, Option<i64>, Option<i64>, Option<i64>, usize); 18] = [
                ("open-with-request", "open", None, None, None, 7),
                (
                    "delivered-due",
                    "done",
                    Some(cutoff - 10),
                    Some(cutoff - 5),
                    None,
                    0,
                ),
                (
                    "delivered-at-cutoff",
                    "done",
                    Some(cutoff - 1),
                    Some(cutoff),
                    None,
                    1,
                ),
                (
                    "delivered-late",
                    "done",
                    Some(cutoff - 10),
                    Some(cutoff + 1),
                    None,
                    0,
                ),
                (
                    "undelivered-result",
                    "done",
                    Some(cutoff - 10),
                    None,
                    None,
                    0,
                ),
                (
                    "dropped-due",
                    "done",
                    Some(cutoff - 9),
                    None,
                    Some(cutoff - 8),
                    1,
                ),
                (
                    "dropped-late",
                    "failed",
                    Some(cutoff + 2),
                    None,
                    Some(cutoff + 3),
                    0,
                ),
                (
                    "cancelled-due",
                    "cancelled",
                    Some(cutoff - 10),
                    None,
                    None,
                    7,
                ),
                (
                    "cancelled-at-cutoff",
                    "cancelled",
                    Some(cutoff),
                    None,
                    None,
                    2,
                ),
                (
                    "cancelled-recent",
                    "cancelled",
                    Some(cutoff + 1),
                    None,
                    None,
                    2,
                ),
                (
                    "session-ended-due",
                    "session_ended",
                    Some(cutoff - 2),
                    None,
                    None,
                    8,
                ),
                (
                    "rest-not-kept-only",
                    "cancelled",
                    Some(cutoff - 3),
                    None,
                    None,
                    9,
                ),
                (
                    "show-more-only",
                    "done",
                    Some(cutoff - 3),
                    Some(cutoff - 2),
                    None,
                    10,
                ),
                (
                    "notice-record-only",
                    "done",
                    Some(cutoff - 4),
                    Some(cutoff - 2),
                    None,
                    3,
                ),
                (
                    "progress-notice-only",
                    "cancelled",
                    Some(cutoff - 4),
                    None,
                    None,
                    5,
                ),
                (
                    "already-cleared",
                    "done",
                    Some(cutoff - 10),
                    Some(cutoff - 5),
                    None,
                    99,
                ),
                (
                    "ended-recently-delivered",
                    "lost",
                    Some(cutoff + 5),
                    Some(cutoff + 6),
                    None,
                    0,
                ),
                ("oldest", "done", Some(1), Some(2), None, 0),
            ];
            for (key, state, ended, delivered, dropped, column) in rows {
                let set = |n: usize| if column == n { text } else { none };
                insert.execute(params![
                    key,
                    state,
                    ended,
                    delivered,
                    dropped,
                    set(0),
                    set(1),
                    set(2),
                    set(3),
                    set(3),
                    set(5),
                    set(5),
                    set(7),
                    set(8),
                    column == 9,
                    column == 10,
                ])?;
            }
            Ok(())
        })
        .unwrap();
    let unbounded = |cutoff: i64, limit: i64| -> Vec<(String, String)> {
        store
            .with_read(|conn| {
                conn.prepare(UNBOUNDED_CLEAR_SEARCH)?
                    .query_map(params![cutoff, limit], |row| Ok((row.get(0)?, row.get(1)?)))?
                    .collect()
            })
            .unwrap()
    };
    let mut cleared = Vec::new();
    // Later passes see a later cutoff: rows that were not due become due.
    for cutoff in [cutoff - 6, cutoff, cutoff + 4, cutoff + 10] {
        loop {
            let expected = unbounded(cutoff, 3);
            let actual = store
                .apply_awaited_work_retention(
                    cutoff + DELIVERED_RETENTION_MS,
                    cutoff,
                    3,
                    CLEAR_SOURCE,
                    CLEARABLE_PAYLOAD,
                    CLEAR_PAYLOAD,
                )
                .unwrap();
            assert_eq!(actual, expected, "cutoff {cutoff}");
            if actual.is_empty() {
                break;
            }
            cleared.extend(actual.into_iter().map(|(_, key)| key));
        }
    }
    assert_eq!(
        cleared,
        [
            "oldest",
            "cancelled-due",
            "dropped-due",
            "delivered-due",
            "notice-record-only",
            "progress-notice-only",
            "rest-not-kept-only",
            "show-more-only",
            "session-ended-due",
            "delivered-at-cutoff",
            "cancelled-at-cutoff",
            "delivered-late",
            "cancelled-recent",
            "dropped-late",
            "ended-recently-delivered",
        ]
    );
    let still_held: Vec<String> = store
        .with_read(|conn| {
            conn.prepare(
                "SELECT work_key FROM awaited_work
                 WHERE summary IS NOT NULL OR more IS NOT NULL OR progress_text IS NOT NULL
                   OR request_json IS NOT NULL OR caller_directory IS NOT NULL
                 ORDER BY work_key",
            )?
            .query_map([], |row| row.get(0))?
            .collect()
        })
        .unwrap();
    assert_eq!(still_held, ["open-with-request", "undelivered-result"]);
}
