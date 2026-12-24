use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use rusqlite::{params, Connection};

// Refresh even without inserts or deletions to bound staleness if a writer
// ever changes a user item's file parts in place. Garbage collection rechecks
// before unlinking.
const MAX_AGE: Duration = Duration::from_secs(60 * 60);
const USER_ITEMS: &str = "item.principal='user'
    AND item.delegated_source IN ('user_message','user_answer','user_clarification')";

/// A cached expansion of retained user inbox items, keyed by their sequence.
/// File-less items need not be checked for deletion because they hold no pins.
#[derive(Default)]
pub(crate) struct RetainedInboxAttachmentIds {
    last: Mutex<Option<Reading>>,
}

struct Reading {
    newest: i64,
    read_at: Instant,
    by_item: BTreeMap<i64, BTreeSet<String>>,
    ids: Arc<BTreeSet<String>>,
}
prefrontal_core::held_bytes!(entries(by_item) Reading { by_item, ids });

impl RetainedInboxAttachmentIds {
    pub(crate) fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("store.retained_attachment_ids", &self.last);
    }

    pub(super) fn current(
        &self,
        conn: &Connection,
        now: Instant,
    ) -> rusqlite::Result<Arc<BTreeSet<String>>> {
        let mut last = self.last.lock().unwrap_or_else(PoisonError::into_inner);
        let previous = last
            .as_ref()
            .filter(|reading| now.saturating_duration_since(reading.read_at) < MAX_AGE);
        let mut by_item = previous
            .map(|reading| reading.by_item.clone())
            .unwrap_or_default();
        let start = previous.map_or(0, |reading| reading.newest);
        let newest: i64 = conn.query_row(
            &format!("SELECT COALESCE(MAX(item.insert_seq),0) FROM inbox_item AS item WHERE {USER_ITEMS}"),
            [],
            |row| row.get(0),
        )?;

        if !by_item.is_empty() {
            let keys = serde_json::to_string(&by_item.keys().collect::<Vec<_>>())
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            let sql = format!(
                "SELECT item.insert_seq FROM inbox_item AS item
                WHERE item.insert_seq IN (SELECT value FROM json_each(?1)) AND {USER_ITEMS}"
            );
            let mut statement = conn.prepare_cached(&sql)?;
            let existing = statement
                .query_map([keys], |row| row.get::<_, i64>(0))?
                .collect::<rusqlite::Result<BTreeSet<_>>>()?;
            by_item.retain(|seq, _| existing.contains(seq));
        }

        // Sequence numbers are never reused. Bound the scan by the high-water
        // mark read above so that concurrent inserts are picked up next time.
        let sql = format!(
            "SELECT item.insert_seq, json_extract(part.value,'$.attachment_id')
            FROM inbox_item AS item, json_each(item.source_json,'$.file_parts') AS part
            WHERE {USER_ITEMS} AND item.insert_seq>?1 AND item.insert_seq<=?2"
        );
        let mut statement = conn.prepare_cached(&sql)?;
        let mut rows = statement.query(params![start, newest])?;
        while let Some(row) = rows.next()? {
            if let rusqlite::types::ValueRef::Text(id) = row.get_ref(1)? {
                by_item
                    .entry(row.get(0)?)
                    .or_default()
                    .insert(String::from_utf8_lossy(id).into_owned());
            }
        }
        let ids = match previous.filter(|reading| reading.by_item == by_item) {
            Some(reading) => Arc::clone(&reading.ids),
            None => Arc::new(by_item.values().flatten().cloned().collect()),
        };
        *last = Some(Reading {
            newest: start.max(newest),
            read_at: previous.map_or(now, |reading| reading.read_at),
            by_item,
            ids: Arc::clone(&ids),
        });
        Ok(ids)
    }
}
