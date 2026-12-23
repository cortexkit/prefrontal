use super::{record_doc_refs, DOC_BACKFILL_SQL};
use crate::payload_archive::{failure, parse};
use crate::retention_writer_budget::{apply_prefix_until, WRITE_BUDGET};
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection};
use std::time::Instant;

const PAGE_ROWS: usize = 256;
const PAGE_BYTES: usize = 4 * 1024 * 1024;
// Random hash index updates often dirty a separate leaf page for each ref.
// This estimates write cost; SQLite can share pages or split them.
const REF_WRITE_BYTES: usize = 4096;

struct LegacyDocs {
    id: String,
    generation: i64,
    manifest: String,
    hashes: Vec<String>,
}

struct Page {
    docs: Vec<LegacyDocs>,
    exhausted: bool,
}

fn prepare(live: &Connection) -> rusqlite::Result<Option<Page>> {
    let (id, generation, ready): (String, i64, bool) = live.query_row(
        "SELECT doc_refs_after_item,doc_refs_after_generation,doc_refs_ready FROM payload_archive_state WHERE singleton=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    if ready {
        return Ok(None);
    }
    let mut stmt = live.prepare_cached(DOC_BACKFILL_SQL)?;
    let mut rows = stmt.query(params![id, generation, PAGE_ROWS as i64])?;
    let mut docs = Vec::new();
    let mut bytes = 0usize;
    while let Some(row) = rows.next()? {
        let manifest: String = row.get(2)?;
        let value = parse(&manifest)?;
        let mut hashes: Vec<String> = value
            .as_array()
            .ok_or_else(|| failure("archived delivery snapshot manifest is not an array"))?
            .iter()
            .filter_map(|entry| entry["archive_sha256"].as_str().map(str::to_owned))
            .collect();
        hashes.sort_unstable();
        hashes.dedup();
        bytes = bytes.saturating_add(
            manifest
                .len()
                .saturating_add(hashes.len() * REF_WRITE_BYTES),
        );
        // A manifest is atomic. Allow one oversized snapshot to make progress.
        if !docs.is_empty() && bytes > PAGE_BYTES {
            return Ok(Some(Page {
                docs,
                exhausted: false,
            }));
        }
        docs.push(LegacyDocs {
            id: row.get(0)?,
            generation: row.get(1)?,
            manifest,
            hashes,
        });
    }
    let exhausted = docs.len() < PAGE_ROWS;
    Ok(Some(Page { docs, exhausted }))
}

fn publish(live: &Connection, page: Page, expired: impl FnMut() -> bool) -> rusqlite::Result<bool> {
    let tx = live.unchecked_transaction()?;
    let (_, consumed) = apply_prefix_until(&page.docs, expired, |doc| {
        // A refresh can clear the manifest between selection and backfill.
        let unchanged = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM delivery_snapshot WHERE work_item_id=?1 AND execution_generation=?2 AND internal_docs_archive_json=?3)",
            params![doc.id, doc.generation, doc.manifest],
            |r| r.get::<_, bool>(0),
        )?;
        if unchanged {
            record_doc_refs(&tx, &doc.id, doc.generation, &doc.hashes)?;
        }
        Ok(0)
    })?;
    let done = page.exhausted && consumed == page.docs.len();
    // Only advance past snapshots covered by this transaction. A timeout or
    // rollback leaves the remaining snapshots visible to the next seek.
    if let Some(last) = page.docs[..consumed].last() {
        tx.execute("UPDATE payload_archive_state SET doc_refs_after_item=?1,doc_refs_after_generation=?2 WHERE singleton=1",
            params![last.id,last.generation])?;
    }
    if done {
        tx.execute("UPDATE payload_archive_state SET doc_refs_ready=1 WHERE singleton=1 AND doc_refs_ready=0", [])?;
    }
    tx.commit()?;
    Ok(done)
}

pub(super) fn step(store: &AlfonsoCoreStore) -> Result<bool, CoreStoreError> {
    let Some(page) = store.with_read(prepare)? else {
        return Ok(true);
    };
    store.with_conn(|live| {
        // Check the deadline between snapshots; a single large snapshot or
        // the final durable commit can take longer than the target.
        let deadline = Instant::now() + WRITE_BUDGET;
        publish(live, page, || Instant::now() >= deadline)
    })
}

#[cfg(test)]
#[path = "../tests/doc_backfill.rs"]
mod tests;
