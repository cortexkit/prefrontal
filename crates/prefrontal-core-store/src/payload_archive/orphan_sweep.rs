use super::open_archive;
use crate::{AlfonsoCoreStore, CoreStoreError};
use prefrontal_core::write_ledger::with_store_label;
use rusqlite::{params, Connection};
use std::time::{Duration, Instant};

mod doc_backfill;

/// Engram captures store.db before archive.db. Keep an unreferenced blob for
/// seven days so the later archive capture still has blobs named by the store capture.
const ORPHAN_GRACE_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const LAP_PAUSE_MS: i64 = 60 * 60 * 1000;
// Replaying a few pages after a restart is cheaper than writing a cursor for
// every read-only page. Orphan marks themselves are always durable.
const CURSOR_CHECKPOINT_KEYS: usize = 1024;
const PAGE_KEYS: usize = CURSOR_CHECKPOINT_KEYS;
// Mutation pages use one store writer transaction per tick. Cap orphan-table
// writes separately from the read-only key budget; a checkpoint may update one more row.
const PAGE_MUTATIONS: usize = 16;
const PAGE_DELETE_BYTES: usize = 1024 * 1024;
// Archive publication waits for the page's reference checks to finish.
const PAGE_READ_BUDGET: Duration = Duration::from_millis(25);

pub(super) const REFERENCE_INDEXES: [(&str, &str); 3] = [
    (
        "manager_task_archive_run_sha256",
        "CREATE INDEX IF NOT EXISTS manager_task_archive_run_sha256 ON manager_task(substrate_run_archive_sha256) WHERE substrate_run_archive_sha256 IS NOT NULL",
    ),
    (
        "manager_task_archive_routing_sha256",
        "CREATE INDEX IF NOT EXISTS manager_task_archive_routing_sha256 ON manager_task(routing_archive_sha256) WHERE routing_archive_sha256 IS NOT NULL",
    ),
    (
        "manager_task_archive_prompt_sha256",
        "CREATE INDEX IF NOT EXISTS manager_task_archive_prompt_sha256 ON manager_task(initial_prompt_archive_sha256) WHERE initial_prompt_archive_sha256 IS NOT NULL",
    ),
];

pub(super) const BLOB_PAGE_SQL: &str =
    "SELECT sha256 FROM blob WHERE sha256>?1 ORDER BY sha256 LIMIT ?2";
pub(super) const REFERENCES_SQL: &str = "SELECT
    (SELECT first_seen_ms FROM payload_archive_orphan WHERE sha256=?1),
    EXISTS(SELECT 1 FROM manager_task INDEXED BY manager_task_archive_run_sha256 WHERE substrate_run_archive_sha256=?1)
    OR EXISTS(SELECT 1 FROM manager_task INDEXED BY manager_task_archive_routing_sha256 WHERE routing_archive_sha256=?1)
    OR EXISTS(SELECT 1 FROM manager_task INDEXED BY manager_task_archive_prompt_sha256 WHERE initial_prompt_archive_sha256=?1)
    OR EXISTS(SELECT 1 FROM payload_archive_doc_ref r INDEXED BY payload_archive_doc_ref_by_sha256
        CROSS JOIN delivery_snapshot d ON d.work_item_id=r.work_item_id AND d.execution_generation=r.execution_generation
        WHERE r.sha256=?1 AND d.internal_docs_archive_json IS NOT NULL)";
pub(super) const DOC_BACKFILL_SQL: &str =
    "SELECT work_item_id,execution_generation,internal_docs_archive_json
    FROM delivery_snapshot INDEXED BY delivery_snapshot_archive_present
    WHERE internal_docs_archive_json IS NOT NULL AND (work_item_id,execution_generation)>(?1,?2)
    ORDER BY work_item_id,execution_generation LIMIT ?3";

pub(super) fn clear_mark(live: &Connection, hash: &str) -> rusqlite::Result<()> {
    live.prepare_cached("DELETE FROM payload_archive_orphan WHERE sha256=?1")?
        .execute([hash])?;
    Ok(())
}

pub(crate) fn clear_doc_refs(live: &Connection, id: &str, generation: i64) -> rusqlite::Result<()> {
    live.execute(
        "DELETE FROM payload_archive_doc_ref WHERE work_item_id=?1 AND execution_generation=?2",
        params![id, generation],
    )?;
    Ok(())
}

pub(super) fn record_doc_refs(
    live: &Connection,
    id: &str,
    generation: i64,
    hashes: &[String],
) -> rusqlite::Result<()> {
    clear_doc_refs(live, id, generation)?;
    let mut stmt = live.prepare_cached(
        "INSERT INTO payload_archive_doc_ref (work_item_id,execution_generation,sha256) VALUES (?1,?2,?3)
         ON CONFLICT DO NOTHING",
    )?;
    for hash in hashes {
        stmt.execute(params![id, generation, hash])?;
    }
    Ok(())
}

#[derive(Clone)]
struct Cursor {
    after: String,
    resume_at_ms: i64,
    since_checkpoint: usize,
}

#[derive(Default)]
pub(crate) struct Sweep {
    docs_ready: bool,
    cursor: Option<Cursor>,
}

enum Change {
    Mark(String),
    Clear(String),
    Delete(String),
}

impl Sweep {
    pub(super) fn step(
        &mut self,
        store: &AlfonsoCoreStore,
        now_ms: i64,
    ) -> Result<bool, CoreStoreError> {
        if !self.docs_ready {
            self.docs_ready = doc_backfill::step(store)?;
            return Ok(true);
        }
        if self
            .cursor
            .as_ref()
            .is_some_and(|c| now_ms < c.resume_at_ms)
        {
            return Ok(false);
        }
        let prepare = |live: &Connection| {
            let mut cursor = match &self.cursor {
                Some(cursor) => cursor.clone(),
                None => live.query_row(
                    "SELECT sweep_after_sha256,sweep_resume_at_ms FROM payload_archive_state WHERE singleton=1",
                    [],
                    |r| Ok(Cursor { after: r.get(0)?, resume_at_ms: r.get(1)?, since_checkpoint: 0 }),
                )?,
            };
            if now_ms < cursor.resume_at_ms {
                return Ok((None, Vec::new(), cursor, false));
            }
            let archive = open_archive(live, false)?;
            let deadline = Instant::now() + PAGE_READ_BUDGET;
            let (changes, finished) = scan_page(live, &archive, now_ms, &mut cursor, || {
                Instant::now() >= deadline
            })?;
            let checkpoint = finished || cursor.since_checkpoint >= CURSOR_CHECKPOINT_KEYS;
            if finished {
                cursor.after.clear();
                cursor.resume_at_ms = now_ms.saturating_add(LAP_PAUSE_MS);
            }
            if checkpoint {
                cursor.since_checkpoint = 0;
            }
            let writable = if changes
                .iter()
                .any(|change| matches!(change, Change::Delete(_)))
            {
                Some(open_archive(live, true)?)
            } else {
                None
            };
            Ok((writable, changes, cursor, checkpoint))
        };
        let (archive, changes, next, checkpoint) =
            with_store_label(concat!(module_path!(), "::Sweep::step:read"), || {
                store.with_read(prepare)
            })?;

        // Only archive publication can introduce a reference; the caller
        // serializes it with the sweep. The store writer need not cover any
        // archive I/O. If we crash between commits, a surviving blob gets a
        // fresh grace period rather than leaving a mark for a missing blob.
        let archive_tx = archive
            .as_ref()
            .map(Connection::unchecked_transaction)
            .transpose()
            .map_err(|e| CoreStoreError::new(e.to_string()))?;
        if let Some(tx) = &archive_tx {
            let mut delete = tx
                .prepare_cached("DELETE FROM blob WHERE sha256=?1")
                .map_err(|e| CoreStoreError::new(e.to_string()))?;
            for change in &changes {
                if let Change::Delete(hash) = change {
                    delete
                        .execute([hash])
                        .map_err(|e| CoreStoreError::new(e.to_string()))?;
                }
            }
        }
        if checkpoint || !changes.is_empty() {
            with_store_label(concat!(module_path!(), "::Sweep::step:write"), || {
                store.with_conn(|live| {
                    record_page(live, &changes, now_ms, checkpoint.then_some(&next))
                })
            })?;
        }
        if let Some(tx) = archive_tx {
            tx.commit()
                .map_err(|e| CoreStoreError::new(e.to_string()))?;
        }
        let pending = now_ms >= next.resume_at_ms;
        self.cursor = Some(next);
        Ok(pending)
    }
}

fn record_page(
    live: &Connection,
    changes: &[Change],
    now_ms: i64,
    checkpoint: Option<&Cursor>,
) -> rusqlite::Result<()> {
    let tx = live.unchecked_transaction()?;
    for change in changes {
        match change {
            Change::Mark(hash) => {
                tx.prepare_cached("INSERT INTO payload_archive_orphan (sha256,first_seen_ms) VALUES (?1,?2) ON CONFLICT DO NOTHING")?
                    .execute(params![hash, now_ms])?;
            }
            Change::Clear(hash) | Change::Delete(hash) => clear_mark(&tx, hash)?,
        }
    }
    if let Some(next) = checkpoint {
        tx.prepare_cached("UPDATE payload_archive_state SET sweep_after_sha256=?1,sweep_resume_at_ms=?2 WHERE singleton=1")?
            .execute(params![next.after, next.resume_at_ms])?;
    }
    tx.commit()
}

fn scan_page(
    live: &Connection,
    archive: &Connection,
    now_ms: i64,
    cursor: &mut Cursor,
    read_budget_spent: impl Fn() -> bool,
) -> rusqlite::Result<(Vec<Change>, bool)> {
    let mut keys = archive.prepare(BLOB_PAGE_SQL)?;
    let mut rows = keys.query(params![cursor.after, PAGE_KEYS as i64])?;
    let mut references = live.prepare_cached(REFERENCES_SQL)?;
    let mut lengths = archive.prepare("SELECT length(bytes) FROM blob WHERE sha256=?1")?;
    let mut changes = Vec::new();
    let mut bytes = 0;
    let mut count = 0;
    while changes.len() < PAGE_MUTATIONS && bytes < PAGE_DELETE_BYTES {
        if count != 0 && read_budget_spent() {
            break;
        }
        let Some(row) = rows.next()? else {
            return Ok((changes, count < PAGE_KEYS));
        };
        let hash: String = row.get(0)?;
        let (first_seen, referenced): (Option<i64>, bool) =
            references.query_row([&hash], |r| Ok((r.get(0)?, r.get(1)?)))?;
        cursor.after.clone_from(&hash);
        cursor.since_checkpoint += 1;
        count += 1;
        match (referenced, first_seen) {
            (true, Some(_)) => changes.push(Change::Clear(hash)),
            (false, None) => changes.push(Change::Mark(hash)),
            (false, Some(first)) if first < now_ms.saturating_sub(ORPHAN_GRACE_MS) => {
                bytes += lengths.query_row([&hash], |r| crate::sql_int::get::<usize>(r, 0))?;
                changes.push(Change::Delete(hash));
            }
            _ => {}
        }
    }
    Ok((changes, false))
}

#[cfg(test)]
#[path = "tests/sweep_pages.rs"]
mod tests;
