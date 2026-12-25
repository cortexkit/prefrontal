use rusqlite::{params, Connection, Transaction};

use super::{attempt, load_item, InboxItem};
use crate::owned_execution_stall::{task_notice_facts, FAMILY};

fn source_task(item: &InboxItem) -> Option<&str> {
    if item.family != FAMILY || item.source["owned_execution"]["kind"] != "task" {
        return None;
    }
    item.source["owned_execution"]["execution_id"].as_str()
}

pub(super) fn current(c: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    let Some(task) = source_task(item) else {
        return Ok(true);
    };
    let Some((run, finished)) = task_notice_facts(c, task)? else {
        return Ok(false);
    };
    // Older notices have no run stamp. They cannot belong to a run that
    // started after they were queued.
    Ok(!finished
        && item.source.get("task_run").map_or_else(
            || item.created_at_ms >= run,
            |expected| expected.as_i64() == Some(run),
        ))
}

const PENDING_TASK_STALLS: &str = "SELECT item_id
    FROM inbox_item INDEXED BY inbox_item_sender
    WHERE principal='core' AND delegated_source='owned_execution_stall'
      AND target_kind='head' AND target_id=?1 AND state='pending' AND family='owned_execution_stall'
      AND json_extract(source_json,'$.owned_execution.kind')='task'
      AND json_extract(source_json,'$.owned_execution.execution_id')=?2";

/// Take back the stall notices of a worker that its head hasn't got yet, and say
/// how many there were.
pub(crate) fn retire_pending_task_stalls(
    tx: &Transaction<'_>,
    head: &str,
    task: &str,
    now: i64,
) -> rusqlite::Result<usize> {
    let ids = tx
        .prepare_cached(PENDING_TASK_STALLS)?
        .query_map(params![head, task], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in &ids {
        let item = load_item(tx, id)?.expect("selected pending stall exists");
        attempt::retire(tx, &item, "obsolete", now)?;
    }
    Ok(ids.len())
}

#[test]
fn owned_stall_delivery_lookups_use_pending_owner_and_attempt_indexes() {
    let dir = crate::ScratchDir::new("owned-stall-inbox-plan");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "owned-stall-plan",
        dir.join("db.sqlite").to_string_lossy(),
    ))
    .unwrap();
    store
        .with_read(|c| {
            let explain = |sql: &str, values: &[&str]| -> rusqlite::Result<Vec<String>> {
                c.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                    .query_map(rusqlite::params_from_iter(values), |r| r.get(3))?
                    .collect()
            };
            let pending = explain(PENDING_TASK_STALLS, &["head", "task"])?;
            let ready = explain(
                attempt::READY_NOTICE_MEMBERS,
                &["attempt", "worker_completion", FAMILY],
            )?;
            eprintln!("pending: {pending:?}; ready: {ready:?}");
            assert!(
                pending.iter().any(|row| row
                    .contains("SEARCH inbox_item USING INDEX inbox_item_sender")
                    && row.contains("target_id=? AND state=?")),
                "{pending:?}"
            );
            assert!(ready.iter().all(|row| row.contains("SEARCH")), "{ready:?}");
            assert!(
                ready.iter().any(|row| row.contains("attempt_id=?")),
                "{ready:?}"
            );
            Ok(())
        })
        .unwrap();
}
