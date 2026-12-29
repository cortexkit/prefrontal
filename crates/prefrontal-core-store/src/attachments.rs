use std::time::Instant;

use rusqlite::{params, Connection, OptionalExtension};

use crate::{mint_id, AlfonsoCoreStore, CoreStoreError};

mod retained_inbox;
pub(crate) use retained_inbox::RetainedInboxAttachmentIds;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttachmentUploadRecord {
    pub attachment_id: String,
    pub sha256: String,
    pub size: i64,
    pub mime: String,
    pub chunk_bytes: i64,
    pub landed_offsets: Vec<i64>,
    pub state: String,
    pub created_at: i64,
    pub expires_at: i64,
    pub committed_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateAttachmentUpload {
    pub sha256: String,
    pub size: i64,
    pub mime: String,
    pub chunk_bytes: i64,
    pub created_at: i64,
    pub expires_at: i64,
}

#[cfg(test)]
thread_local! {
    static LANDED_MAP_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn decode_landed_map(raw: String) -> rusqlite::Result<Vec<i64>> {
    let mut offsets: Vec<i64> = serde_json::from_str(&raw).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(
            raw.len(),
            rusqlite::types::Type::Text,
            Box::new(error),
        )
    })?;
    #[cfg(test)]
    LANDED_MAP_DECODES.with(|count| count.set(count.get() + offsets.len()));
    offsets.sort_unstable();
    offsets.dedup();
    Ok(offsets)
}

fn row_to_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<AttachmentUploadRecord> {
    Ok(AttachmentUploadRecord {
        attachment_id: row.get(0)?,
        sha256: row.get(1)?,
        size: row.get(2)?,
        mime: row.get(3)?,
        chunk_bytes: row.get(4)?,
        landed_offsets: decode_landed_map(row.get(5)?)?,
        state: row.get(6)?,
        created_at: row.get(7)?,
        expires_at: row.get(8)?,
        committed_at: row.get(9)?,
    })
}

pub(crate) fn attachment_upload_in_connection(
    conn: &rusqlite::Connection,
    attachment_id: &str,
) -> rusqlite::Result<Option<AttachmentUploadRecord>> {
    conn.query_row(
        "SELECT attachment_id,sha256,size,mime,chunk_bytes,landed_map,state,
                created_at,expires_at,committed_at
         FROM attachment_upload WHERE attachment_id=?1",
        params![attachment_id],
        row_to_record,
    )
    .optional()
}

impl AlfonsoCoreStore {
    /// Adopt a live staging row for this digest whose chunks fit the caller's
    /// limit (`input.chunk_bytes`), or mint one using that limit.
    ///
    /// The resume rule above is only expressible atomically. Looking up and
    /// creating as two calls released the connection between them, so two
    /// concurrent begins for the same bytes both read absence and both inserted;
    /// from then on the newest row won every lookup and the chunks landed under
    /// the older id were invisible to resume, which is exactly the re-send the
    /// rule exists to prevent. Returns the record and whether it was
    /// adopted rather than minted.
    pub fn begin_attachment_upload(
        &self,
        input: &CreateAttachmentUpload,
    ) -> Result<(AttachmentUploadRecord, bool), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let existing = tx
                .query_row(
                    "SELECT attachment_id,sha256,size,mime,chunk_bytes,landed_map,state,
                            created_at,expires_at,committed_at
                     FROM attachment_upload
                     WHERE sha256=?1 AND state='staging' AND expires_at>?2 AND chunk_bytes<=?3
                     ORDER BY created_at DESC LIMIT 1",
                    params![input.sha256, input.created_at, input.chunk_bytes],
                    row_to_record,
                )
                .optional()?;
            if let Some(record) = existing {
                tx.commit()?;
                return Ok((record, true));
            }
            let attachment_id = mint_id(&tx, "att")?;
            tx.execute(
                "INSERT INTO attachment_upload
                 (attachment_id,sha256,size,mime,chunk_bytes,landed_map,state,created_at,expires_at)
                 VALUES (?1,?2,?3,?4,?5,'[]','staging',?6,?7)",
                params![
                    attachment_id,
                    input.sha256,
                    input.size,
                    input.mime,
                    input.chunk_bytes,
                    input.created_at,
                    input.expires_at,
                ],
            )?;
            let record = tx.query_row(
                "SELECT attachment_id,sha256,size,mime,chunk_bytes,landed_map,state,
                        created_at,expires_at,committed_at
                 FROM attachment_upload WHERE attachment_id=?1",
                params![attachment_id],
                row_to_record,
            )?;
            tx.commit()?;
            Ok((record, false))
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn create_attachment_upload(
        &self,
        input: &CreateAttachmentUpload,
    ) -> Result<AttachmentUploadRecord, CoreStoreError> {
        self.with_conn(|conn| {
            let attachment_id = mint_id(conn, "att")?;
            conn.execute(
                "INSERT INTO attachment_upload
                 (attachment_id,sha256,size,mime,chunk_bytes,landed_map,state,created_at,expires_at)
                 VALUES (?1,?2,?3,?4,?5,'[]','staging',?6,?7)",
                params![
                    attachment_id,
                    input.sha256,
                    input.size,
                    input.mime,
                    input.chunk_bytes,
                    input.created_at,
                    input.expires_at,
                ],
            )?;
            conn.query_row(
                "SELECT attachment_id,sha256,size,mime,chunk_bytes,landed_map,state,
                        created_at,expires_at,committed_at
                 FROM attachment_upload WHERE attachment_id=?1",
                params![attachment_id],
                row_to_record,
            )
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn attachment_upload(
        &self,
        attachment_id: &str,
    ) -> Result<Option<AttachmentUploadRecord>, CoreStoreError> {
        self.with_read(|conn| attachment_upload_in_connection(conn, attachment_id))
            .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Merge one offset from the locked upload after flushing its spool write.
    /// Compare the ledger and state so a stale caller cannot replace newer offsets.
    pub fn record_attachment_offset(
        &self,
        upload: AttachmentUploadRecord,
        offset: i64,
    ) -> Result<Vec<i64>, CoreStoreError> {
        let mut offsets = upload.landed_offsets;
        let encode = |map: &[i64]| {
            serde_json::to_string(map).map_err(|error| CoreStoreError::new(error.to_string()))
        };
        let previous = encode(&offsets)?;
        if let Err(index) = offsets.binary_search(&offset) {
            offsets.insert(index, offset);
        }
        let encoded = encode(&offsets)?;
        self.with_conn(|conn| {
            if conn.execute(
                "UPDATE attachment_upload SET landed_map=?2
                 WHERE attachment_id=?1 AND state='staging' AND landed_map=?3",
                params![upload.attachment_id, encoded, previous],
            )? != 1
            {
                return Err(rusqlite::Error::InvalidQuery);
            }
            Ok(offsets)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Forget what has landed, so that every byte of the upload is sent again.
    pub fn forget_attachment_offsets(&self, attachment_id: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE attachment_upload SET landed_map='[]'
                 WHERE attachment_id=?1 AND state='staging'",
                params![attachment_id],
            )?;
            Ok(())
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn mark_attachment_committed(
        &self,
        attachment_id: &str,
        committed_at: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE attachment_upload
                 SET state='committed',committed_at=COALESCE(committed_at,?2)
                 WHERE attachment_id=?1 AND state='staging'",
                params![attachment_id, committed_at],
            )?;
            Ok(())
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn mark_attachment_expired(
        &self,
        attachment_id: &str,
        expired_at: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE attachment_upload
                 SET state='expired',landed_map='[]',expires_at=?2
                 WHERE attachment_id=?1 AND state!='expired'",
                params![attachment_id, expired_at],
            )?;
            Ok(())
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Return one page of uploads whose spool should be reaped, at most `limit`
    /// rows in `(created_at, attachment_id)` order. `after` is the key of the
    /// last row the caller has already seen; rows at or before it are skipped.
    /// Paging lets GC walk past rows that keep failing instead of reading every
    /// candidate up front or retrying the same oldest rows forever.
    ///
    /// A committed upload remains live while any durable effect intent
    /// references it, so an enqueue redrive never loses the bytes it was
    /// recorded to deliver.
    pub fn attachment_reap_candidates(
        &self,
        now: i64,
        committed_cutoff: i64,
        after: Option<(i64, &str)>,
        limit: usize,
    ) -> Result<Vec<AttachmentUploadRecord>, CoreStoreError> {
        let (after_created_at, after_id) = after.unzip();
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        self.with_read(|conn| {
            let mut statement = conn.prepare(
                "SELECT attachment_id,sha256,size,mime,chunk_bytes,landed_map,state,
                        created_at,expires_at,committed_at
                 FROM attachment_upload AS upload
                 WHERE ((state='staging' AND expires_at<=?1)
                    OR (state='committed' AND committed_at<=?2 AND NOT EXISTS (
                         SELECT 1 FROM effect_intent AS intent
                         WHERE instr(intent.payload_json, '\"attachment_id\":') > 0
                           AND instr(
                           intent.payload_json,
                           '\"attachment_id\":\"' || upload.attachment_id || '\"'
                         ) > 0
                       )))
                   AND (?3 IS NULL OR created_at>?3
                        OR (created_at=?3 AND attachment_id>?4))
                 ORDER BY created_at,attachment_id
                 LIMIT ?5",
            )?;
            let rows = statement
                .query_map(
                    params![now, committed_cutoff, after_created_at, after_id, limit],
                    row_to_record,
                )?
                .collect::<Result<Vec<_>, _>>()?;
            Ok(rows)
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Is THIS upload still reapable, right now? The same predicate as
    /// `attachment_reap_candidates`, scoped to one id.
    ///
    /// A candidate list is a reading, not a claim: GC selects before it takes an
    /// upload's lock, and a commit that wins that lock in between moves the row
    /// into committed retention. Acting on the stale selection deleted the bytes
    /// of an upload whose commit had already been acknowledged. The
    /// caller re-asks this while holding the lock and before touching the spool.
    pub fn attachment_is_reapable(
        &self,
        attachment_id: &str,
        now: i64,
        committed_cutoff: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(
                   SELECT 1 FROM attachment_upload AS upload
                   WHERE upload.attachment_id=?1
                     AND ((state='staging' AND expires_at<=?2)
                       OR (state='committed' AND committed_at<=?3 AND NOT EXISTS (
                            SELECT 1 FROM effect_intent AS intent
                            WHERE instr(intent.payload_json, '\"attachment_id\":') > 0
                              AND instr(
                              intent.payload_json,
                              '\"attachment_id\":\"' || upload.attachment_id || '\"'
                            ) > 0
                          )))
                 )",
                params![attachment_id, now, committed_cutoff],
                |row| row.get(0),
            )
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Which of these delivery pins may be unlinked now, in id order.
    ///
    /// A delivery pin is a hard link the enqueue path makes before it mints the
    /// effect or inbox item that reads it, so it must outlive both. A pin is released
    /// only when no retained effect or inbox item names it (settled intents can
    /// still be re-armed and retained inbox items remain readable) AND its upload row
    /// is gone or has been expired since `expired_cutoff` or earlier. That grace
    /// covers the window between pinning and minting: GC may expire the upload
    /// in that window, before any effect intent exists to protect the pin.
    ///
    /// The inbox side may come from an earlier sweep's reading (see
    /// `RetainedInboxAttachmentIds`). The answer is a candidate list: GC asks
    /// `attachment_pins_releasable_now`, which reads everything afresh, before it
    /// unlinks any pin.
    pub fn releasable_attachment_pins(
        &self,
        pin_ids: &[String],
        expired_cutoff: i64,
    ) -> Result<Vec<String>, CoreStoreError> {
        if pin_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.with_read(|conn| {
            releasable_pins(
                conn,
                &self.retained_inbox_attachment_ids,
                pin_ids,
                expired_cutoff,
                Instant::now(),
            )
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    /// Recheck a sweep's candidates in one snapshot under their upload locks.
    /// Unlike candidate selection, this reads the retained inbox afresh.
    pub fn attachment_pins_releasable_now(
        &self,
        pin_ids: &[String],
        expired_cutoff: i64,
    ) -> Result<Vec<String>, CoreStoreError> {
        if pin_ids.is_empty() {
            return Ok(Vec::new());
        }
        self.with_read(|conn| read_releasable_pins(conn, pin_ids, expired_cutoff, true))
    }

    #[cfg(test)]
    fn attachment_pin_is_releasable(
        &self,
        attachment_id: &str,
        expired_cutoff: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                &pin_is_releasable_sql(),
                params![attachment_id, expired_cutoff],
                |row| row.get(0),
            )
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }

    pub fn prune_expired_attachments(&self, cutoff: i64) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM attachment_upload WHERE state='expired' AND expires_at<=?1",
                params![cutoff],
            )
        })
        .map_err(|error| CoreStoreError::new(error.to_string()))
    }
}

const RETAINED_INBOX_ATTACHMENT_REFS_SQL: &str =
    "SELECT json_extract(part.value,'$.attachment_id') AS attachment_id
     FROM inbox_item AS item,json_each(item.source_json,'$.file_parts') AS part
     WHERE item.principal='user'
       AND item.delegated_source IN ('user_message','user_answer','user_clarification')";

const INDEXED_INBOX_ATTACHMENT_REFS_SQL: &str =
    "SELECT json_extract(part.value,'$.attachment_id') AS attachment_id
     FROM inbox_item AS item INDEXED BY inbox_item_files_idx,
          json_each(item.source_json,'$.file_parts') AS part
     WHERE json_type(item.source_json,'$.file_parts')='array'
       AND item.principal='user'
       AND item.delegated_source IN ('user_message','user_answer','user_clarification')";

/// The batch behind `releasable_attachment_pins`. Pins a retained user inbox
/// item names are dropped first, from `inbox_ids`; the rest are checked against
/// their upload rows and then the effect intents.
fn releasable_pins(
    conn: &Connection,
    inbox_ids: &RetainedInboxAttachmentIds,
    pin_ids: &[String],
    expired_cutoff: i64,
    now: Instant,
) -> rusqlite::Result<Vec<String>> {
    let named = inbox_ids.current(conn, now)?;
    let unnamed: Vec<&str> = pin_ids
        .iter()
        .map(String::as_str)
        .filter(|id| !named.contains(*id))
        .collect();
    if unnamed.is_empty() {
        return Ok(Vec::new());
    }
    read_releasable_pins(conn, &unnamed, expired_cutoff, false)
}

fn read_releasable_pins(
    conn: &Connection,
    pin_ids: &[impl serde::Serialize + AsRef<str>],
    expired_cutoff: i64,
    fresh_inbox: bool,
) -> rusqlite::Result<Vec<String>> {
    let ids = serde_json::to_string(pin_ids)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
    let mut statement = conn.prepare_cached(&batched_pin_sql(conn, fresh_inbox)?)?;
    let mut rows = statement.query(params![ids, expired_cutoff])?;
    let mut unheld = std::collections::BTreeSet::new();
    let mut unmatched: std::collections::BTreeSet<_> = pin_ids.iter().map(AsRef::as_ref).collect();
    while let Some(row) = rows.next()? {
        if row.get::<_, bool>(0)? {
            let payload: String = row.get(1)?;
            // The old predicate matched this exact literal even in a malformed
            // payload. Extract ids once per payload instead of searching it for
            // every eligible pin. Managed pin names never contain a quote.
            let key = "\"attachment_id\":\"";
            let mut remaining = payload.as_str();
            while let Some(at) = remaining.find(key) {
                let value = &remaining[at + key.len()..];
                if let Some((id, _)) = value.split_once('"') {
                    unmatched.remove(id);
                }
                // In malformed payloads the opening quote may begin another key.
                remaining = &remaining[at + key.len() - 1..];
            }
        } else {
            unheld.insert(row.get::<_, String>(1)?);
        }
    }
    Ok(unheld
        .into_iter()
        .filter(|id| unmatched.contains(id.as_str()))
        .collect())
}

fn batched_pin_sql(conn: &Connection, fresh_inbox: bool) -> rusqlite::Result<String> {
    let inbox_filter = if fresh_inbox {
        let inbox = if crate::startup_indexes::INBOX_FILES.present(conn)? {
            INDEXED_INBOX_ATTACHMENT_REFS_SQL
        } else {
            RETAINED_INBOX_ATTACHMENT_REFS_SQL
        };
        format!(
            "WHERE id NOT IN (SELECT attachment_id FROM ({inbox})
                              WHERE attachment_id IS NOT NULL)"
        )
    } else {
        String::new()
    };
    // CROSS JOIN keeps the eligibility gate outside the effect scan, so an
    // empty set of eligible pins never opens that scan.
    Ok(format!(
        "WITH eligible(id) AS MATERIALIZED (
           SELECT pin.value FROM json_each(?1) AS pin
           WHERE NOT EXISTS (
             SELECT 1 FROM attachment_upload AS upload
             WHERE upload.attachment_id=pin.value
               AND NOT (upload.state='expired' AND upload.expires_at<=?2)
           )
          ), unheld AS MATERIALIZED (
            SELECT id FROM eligible {inbox_filter}
          )
          SELECT 0, id FROM unheld
          UNION ALL
           SELECT 1, payload_json
           FROM (SELECT 1 WHERE EXISTS (SELECT 1 FROM unheld))
           CROSS JOIN effect_intent
           WHERE instr(payload_json, '\"attachment_id\":') > 0"
    ))
}

/// The statement behind `attachment_pin_is_releasable`: one row holding
/// whether the pin `?1` may be unlinked, with `?2` the expiry cutoff. A WHERE
/// clause with no table tests its terms in order and stops at the first false
/// one, so a pin its upload still holds never reaches the scans behind it.
#[cfg(test)]
fn pin_is_releasable_sql() -> String {
    format!(
        "SELECT EXISTS (SELECT 1 WHERE {})",
        pin_releasable_predicate("?1", "?2")
    )
}

/// SQL boolean for "the delivery pin named by `id` may be unlinked". `id` and
/// `expired_cutoff` are SQL expressions (a column or a bound parameter). The
/// retained inbox read, which parses every retained user item, comes last.
#[cfg(test)]
fn pin_releasable_predicate(id: &str, expired_cutoff: &str) -> String {
    format!(
        "({} AND NOT EXISTS (
            SELECT 1 FROM ({RETAINED_INBOX_ATTACHMENT_REFS_SQL}) WHERE attachment_id={id}
          ))",
        pin_unheld_by_upload_or_effect(id, expired_cutoff)
    )
}

/// SQL boolean for "neither an upload row nor an effect intent holds the pin
/// named by `id`". The upload check, one keyed row, comes first: SQLite tests
/// these terms in order, so a pin its upload still holds skips the effect
/// intent scan.
#[cfg(test)]
fn pin_unheld_by_upload_or_effect(id: &str, expired_cutoff: &str) -> String {
    format!(
        "(NOT EXISTS (
            SELECT 1 FROM attachment_upload AS upload
            WHERE upload.attachment_id={id}
              AND NOT (upload.state='expired' AND upload.expires_at<={expired_cutoff})
          )
          AND NOT EXISTS (
            SELECT 1 FROM effect_intent AS intent
            WHERE instr(intent.payload_json, '\"attachment_id\":') > 0
              AND instr(intent.payload_json, '\"attachment_id\":\"' || {id} || '\"') > 0
          ))"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dev_descriptor;

    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use std::sync::Arc;
    use std::time::Duration;

    /// In-memory stand-ins for the tables the pin checks read. Reading an inbox
    /// item's `source_json` or an effect intent's `payload_json` calls a
    /// function that counts the rows it reads.
    struct CountingPinTables {
        conn: Connection,
        sources_read: Arc<AtomicUsize>,
        payloads_read: Arc<AtomicUsize>,
    }

    fn counting_pin_tables() -> CountingPinTables {
        use rusqlite::functions::FunctionFlags;

        let conn = Connection::open_in_memory().unwrap();
        let sources_read = Arc::new(AtomicUsize::new(0));
        let payloads_read = Arc::new(AtomicUsize::new(0));
        for (name, counter) in [
            ("read_source", &sources_read),
            ("read_payload", &payloads_read),
        ] {
            let counter = Arc::clone(counter);
            conn.create_scalar_function(name, 1, FunctionFlags::SQLITE_UTF8, move |ctx| {
                counter.fetch_add(1, SeqCst);
                ctx.get::<String>(0)
            })
            .unwrap();
        }
        conn.execute_batch(
            "CREATE TABLE effect_rows(payload_json TEXT);
             CREATE VIEW effect_intent AS
               SELECT read_payload(payload_json) AS payload_json FROM effect_rows;
             CREATE TABLE attachment_upload(attachment_id TEXT, state TEXT, expires_at INTEGER);
             CREATE TABLE inbox_rows(insert_seq INTEGER PRIMARY KEY AUTOINCREMENT,
               principal TEXT, delegated_source TEXT, source_json TEXT);
             CREATE VIEW inbox_item AS
               SELECT insert_seq,principal,delegated_source,read_source(source_json) AS source_json
               FROM inbox_rows;",
        )
        .unwrap();
        CountingPinTables {
            conn,
            sources_read,
            payloads_read,
        }
    }

    /// Add a retained user inbox item whose file parts name `pins`, plus a part
    /// without an id. Returns its sequence number.
    fn user_item(conn: &Connection, delegated_source: &str, pins: &[&str]) -> i64 {
        let parts: Vec<serde_json::Value> = pins
            .iter()
            .map(|id| serde_json::json!({ "attachment_id": id }))
            .chain([serde_json::json!({})])
            .collect();
        conn.execute(
            "INSERT INTO inbox_rows(principal,delegated_source,source_json) VALUES('user',?1,?2)",
            params![
                delegated_source,
                serde_json::json!({ "file_parts": parts }).to_string()
            ],
        )
        .unwrap();
        conn.last_insert_rowid()
    }

    /// Only new user sources are parsed between hourly full refreshes; deleting
    /// a source is detected without parsing the remaining sources.
    #[test]
    fn a_pin_sweep_parses_the_retained_inbox_only_when_it_changed() {
        let tables = counting_pin_tables();
        let c = &tables.conn;
        for n in 0..20 {
            user_item(
                c,
                ["user_message", "user_answer", "user_clarification"][n % 3],
                &["pin_000", "pin_001"],
            );
        }
        let pins: Vec<String> = (0..64).map(|n| format!("pin_{n:03}")).collect();
        let inbox_ids = RetainedInboxAttachmentIds::default();
        let start = Instant::now();
        let sweep = |minutes: u64| {
            releasable_pins(
                c,
                &inbox_ids,
                &pins,
                200,
                start + Duration::from_secs(60 * minutes),
            )
            .unwrap()
        };
        let sources_read = || tables.sources_read.load(SeqCst);

        assert_eq!(sweep(0), pins[2..]);
        assert_eq!(sources_read(), 20, "each retained source once");

        assert_eq!(sweep(5), pins[2..]);
        assert_eq!(sources_read(), 20, "nothing changed, nothing parsed");

        c.execute(
            "INSERT INTO inbox_rows(principal,delegated_source,source_json)
             VALUES('core','worker_completion','{\"file_parts\":[{\"attachment_id\":\"pin_003\"}]}')",
            [],
        )
        .unwrap();
        assert_eq!(sweep(10), pins[2..], "only user items hold pins");
        assert_eq!(
            sources_read(),
            20,
            "another principal's item changes nothing"
        );

        let naming_pin_002 = user_item(c, "user_message", &["pin_002"]);
        assert_eq!(sweep(15), pins[3..]);
        assert_eq!(sources_read(), 21, "only the new user item is read");

        c.execute(
            "DELETE FROM inbox_rows WHERE insert_seq=?1",
            [naming_pin_002],
        )
        .unwrap();
        assert_eq!(sweep(20), pins[2..]);
        assert_eq!(sources_read(), 21, "deletion does not reparse sources");

        assert_eq!(sweep(20 + 60), pins[2..]);
        assert_eq!(sources_read(), 41, "an hour-old reading is read again");
    }

    #[test]
    fn pin_sweep_ignores_fileless_deletions_and_tracks_shared_references() {
        let tables = counting_pin_tables();
        let c = &tables.conn;
        let first = user_item(c, "user_message", &["shared", "first"]);
        let second = user_item(c, "user_answer", &["shared", "second"]);
        c.execute(
            "INSERT INTO inbox_rows(principal,delegated_source,source_json)
             VALUES('user','user_message','{\"text\":\"no files\"}')",
            [],
        )
        .unwrap();
        let plain = c.last_insert_rowid();
        let pins = ["first", "new", "second", "shared"].map(str::to_owned);
        let cache = RetainedInboxAttachmentIds::default();
        let start = Instant::now();
        let sweep = |minutes: u64| {
            releasable_pins(
                c,
                &cache,
                &pins,
                200,
                start + Duration::from_secs(60 * minutes),
            )
            .unwrap()
        };

        assert_eq!(sweep(0), ["new"]);
        assert_eq!(tables.sources_read.load(SeqCst), 3);
        c.execute("DELETE FROM inbox_rows WHERE insert_seq=?1", [plain])
            .unwrap();
        assert_eq!(sweep(5), ["new"]);
        assert_eq!(
            tables.sources_read.load(SeqCst),
            3,
            "fileless deletion must not re-expand"
        );
        c.execute("DELETE FROM inbox_rows WHERE insert_seq=?1", [first])
            .unwrap();
        assert_eq!(sweep(10), ["first", "new"]);
        assert_eq!(
            tables.sources_read.load(SeqCst),
            3,
            "named deletion must not re-expand"
        );
        user_item(c, "user_clarification", &["new"]);
        assert_eq!(sweep(15), ["first"]);
        assert_eq!(
            tables.sources_read.load(SeqCst),
            4,
            "only the new source is parsed"
        );
        c.execute("DELETE FROM inbox_rows WHERE insert_seq=?1", [second])
            .unwrap();
        assert_eq!(sweep(20), ["first", "second", "shared"]);
    }

    /// A pin its upload row still holds needs neither the effect intent scan nor
    /// the retained inbox read, in the recheck GC makes under the upload lock or
    /// in the batch.
    #[test]
    fn a_pin_its_upload_holds_skips_the_effect_scan() {
        let tables = counting_pin_tables();
        let c = &tables.conn;
        for n in 0..10 {
            c.execute(
                "INSERT INTO effect_rows VALUES(?1)",
                [
                    serde_json::json!({"parts": [{"attachment_id": format!("other_{n}")}]})
                        .to_string(),
                ],
            )
            .unwrap();
        }
        user_item(c, "user_message", &["pin_named"]);
        c.execute(
            "INSERT INTO attachment_upload VALUES('pin_held','committed',1000)",
            [],
        )
        .unwrap();
        let recheck = |id: &str| -> bool {
            c.query_row(&pin_is_releasable_sql(), params![id, 200], |row| row.get(0))
                .unwrap()
        };
        let payloads_read = || tables.payloads_read.load(SeqCst);
        let sources_read = || tables.sources_read.load(SeqCst);

        assert!(!recheck("pin_held"));
        assert!(read_releasable_pins(c, &["pin_held"], 200, true)
            .unwrap()
            .is_empty());
        assert_eq!(payloads_read(), 0, "the held pin's recheck scanned effects");
        assert_eq!(sources_read(), 0, "the held pin's recheck read the inbox");
        assert!(recheck("pin_free"));
        assert!(payloads_read() > 0 && sources_read() > 0);
        assert!(!recheck("pin_named"));

        let inbox_ids = RetainedInboxAttachmentIds::default();
        let batch = |id: &str| {
            releasable_pins(c, &inbox_ids, &[id.to_owned()], 200, Instant::now()).unwrap()
        };
        let scanned = payloads_read();
        assert!(batch("pin_held").is_empty());
        assert_eq!(
            payloads_read(),
            scanned,
            "the held pin's batch scanned effects"
        );
        assert_eq!(batch("pin_free"), ["pin_free"]);
        assert!(payloads_read() > scanned);
        assert!(batch("pin_named").is_empty());
    }

    #[test]
    fn batched_pin_recheck_matches_single_pin_decisions_and_scans_each_source_once() {
        let tables = counting_pin_tables();
        let c = &tables.conn;
        for n in 0..40 {
            user_item(c, "user_message", &[&format!("other_inbox_{n}")]);
        }
        user_item(c, "user_answer", &["inbox"]);
        user_item(c, "user_clarification", &["inbox"]);
        for _ in 0..50 {
            c.execute("INSERT INTO effect_rows VALUES('{}')", [])
                .unwrap();
        }
        for payload in [
            r#"{"attachment_id":"prefix-longer"}"#,
            r#"{"attachment_id": "spaced"}"#,
            r#"unparsed text with "attachment_id":"effect""#,
            r#"unparsed text with "attachment_id":"attachment_id":"overlap""#,
        ] {
            c.execute("INSERT INTO effect_rows VALUES(?1)", [payload])
                .unwrap();
        }
        c.execute_batch(
            "INSERT INTO attachment_upload VALUES
               ('recent','expired',201),('boundary','expired',200),('live','committed',100);",
        )
        .unwrap();
        let pins = [
            "recent", "live", "boundary", "prefix", "spaced", "effect", "inbox", "free", "overlap",
        ];
        let expected: Vec<_> = pins
            .iter()
            .copied()
            .filter(|pin| {
                c.query_row(&pin_is_releasable_sql(), params![pin, 200], |row| {
                    row.get::<_, bool>(0)
                })
                .unwrap()
            })
            .collect();
        let old_sources = tables.sources_read.swap(0, SeqCst);
        let old_payloads = tables.payloads_read.swap(0, SeqCst);
        assert_eq!(expected, ["boundary", "prefix", "spaced", "free"]);
        assert_eq!(
            read_releasable_pins(c, &pins, 200, true).unwrap(),
            ["boundary", "free", "prefix", "spaced"]
        );
        let sources = tables.sources_read.load(SeqCst);
        let payloads = tables.payloads_read.load(SeqCst);
        assert_eq!(sources, 42, "each retained source is expanded once");
        assert!(
            old_sources >= sources * 4,
            "each free pin used to expand every retained source"
        );
        assert_eq!(
            payloads, 58,
            "54 effect rows plus one result read for each payload with the marker"
        );
        assert!(
            old_payloads >= payloads * 4,
            "each free pin used to scan all effect rows"
        );
        println!("pin recheck: retained source reads {old_sources} -> {sources}; effect payload reads {old_payloads} -> {payloads}");
    }

    fn store(label: &str) -> AlfonsoCoreStore {
        let database_file = crate::scratch_root().join(format!(
            "prefrontal-attachment-store-{label}-{}-{}.sqlite",
            std::process::id(),
            crate::now_ms()
        ));
        crate::open_migrated_for_tests(&dev_descriptor(
            &format!("prefrontal-core-attachment-{label}"),
            database_file.to_string_lossy(),
        ))
        .unwrap()
    }

    fn create(
        store: &AlfonsoCoreStore,
        created_at: i64,
        expires_at: i64,
    ) -> AttachmentUploadRecord {
        store
            .create_attachment_upload(&CreateAttachmentUpload {
                sha256: "a".repeat(64),
                size: 100_000,
                mime: "application/pdf".into(),
                chunk_bytes: 47_613,
                created_at,
                expires_at,
            })
            .unwrap()
    }

    #[test]
    fn landed_offsets_merge_without_duplicates_and_stay_sorted() {
        let store = store("landed-map");
        let upload = create(&store, 10, 20);
        let current = || {
            store
                .attachment_upload(&upload.attachment_id)
                .unwrap()
                .unwrap()
        };
        LANDED_MAP_DECODES.with(|count| count.set(0));
        assert_eq!(
            store
                .record_attachment_offset(upload.clone(), 47_613)
                .unwrap(),
            vec![47_613]
        );
        assert!(store.record_attachment_offset(upload.clone(), 0).is_err());
        assert_eq!(
            store.record_attachment_offset(current(), 0).unwrap(),
            vec![0, 47_613]
        );
        assert_eq!(
            store.record_attachment_offset(current(), 47_613).unwrap(),
            vec![0, 47_613]
        );
        assert_eq!(LANDED_MAP_DECODES.with(std::cell::Cell::get), 3);
    }

    #[test]
    fn reap_selects_expired_staging_and_unreferenced_old_committed_uploads() {
        let store = store("reap");
        let staging = create(&store, 10, 20);
        let committed = create(&store, 10, 1000);
        store
            .mark_attachment_committed(&committed.attachment_id, 11)
            .unwrap();

        let ids: Vec<String> = store
            .attachment_reap_candidates(30, 15, None, 10)
            .unwrap()
            .into_iter()
            .map(|row| row.attachment_id)
            .collect();
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&committed.attachment_id));
        assert!(ids.contains(&staging.attachment_id));
    }

    /// The candidate query must stop at `limit` in SQL and resume strictly after
    /// the caller's cursor, so a GC pass never loads every candidate and can walk
    /// past rows it has already tried.
    #[test]
    fn reap_candidates_page_by_limit_and_resume_after_the_cursor() {
        let store = store("reap-page");
        let mut expected: Vec<(i64, String)> = (0..5)
            .map(|index| {
                let row = create(&store, 10 + index / 2, 20);
                (row.created_at, row.attachment_id)
            })
            .collect();
        expected.sort();

        let first = store.attachment_reap_candidates(30, 15, None, 2).unwrap();
        assert_eq!(
            first.len(),
            2,
            "the store must apply the limit, not the caller"
        );
        let mut seen: Vec<(i64, String)> = first
            .iter()
            .map(|row| (row.created_at, row.attachment_id.clone()))
            .collect();
        loop {
            let (created_at, id) = seen.last().cloned().unwrap();
            let page = store
                .attachment_reap_candidates(30, 15, Some((created_at, &id)), 2)
                .unwrap();
            if page.is_empty() {
                break;
            }
            seen.extend(
                page.iter()
                    .map(|row| (row.created_at, row.attachment_id.clone())),
            );
        }
        assert_eq!(seen, expected, "pages visit every row once, in key order");
    }

    fn reference_in_effect(store: &AlfonsoCoreStore, attachment_id: &str) {
        store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO effect_intent
                     (effect_id,effect_type,owner_provider,intent_epoch,payload_json,status,
                      created_at,settled_at)
                     VALUES (?1,'prompt','provider',1,?2,'completed',1,2)",
                    params![
                        format!("effect-{attachment_id}"),
                        format!("{{\"parts\":[{{\"attachment_id\":\"{attachment_id}\"}}]}}"),
                    ],
                )
            })
            .unwrap();
    }

    fn read_while_writer_is_held<T: Send>(
        store: AlfonsoCoreStore,
        read: impl FnOnce(&AlfonsoCoreStore) -> T + Send,
    ) -> T {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;

        let store = Arc::new(store);
        let held = store.hold_writer_for_test("attachment-reader-contract");
        std::thread::scope(|scope| {
            let (sent, received) = mpsc::channel();
            let store = Arc::clone(&store);
            scope.spawn(move || {
                let _ = sent.send(read(&store));
            });
            let result = received.recv_timeout(Duration::from_secs(2));
            // Release before asserting so a writer-routed regression cannot
            // leave the scoped reader thread waiting forever.
            drop(held);
            result.expect("attachment recovery read waited for the held writer")
        })
    }

    #[test]
    fn reap_candidates_do_not_wait_for_the_writer() {
        let store = store("reap-reader");
        let upload = create(&store, 10, 20);
        let rows = read_while_writer_is_held(store, |store| {
            store.attachment_reap_candidates(30, 15, None, 10).unwrap()
        });
        assert_eq!(rows, vec![upload]);
    }

    #[test]
    fn reap_recheck_does_not_wait_for_the_writer() {
        let store = store("reap-recheck-reader");
        let upload = create(&store, 10, 20);
        assert!(read_while_writer_is_held(store, |store| {
            store
                .attachment_is_reapable(&upload.attachment_id, 30, 15)
                .unwrap()
        }));
    }

    #[test]
    fn releasable_pins_do_not_wait_for_the_writer() {
        let store = store("pins-reader");
        let retained = "att_00000000000000fe".to_string();
        let releasable = "att_00000000000000ff".to_string();
        reference_in_effect(&store, &retained);
        let rows = read_while_writer_is_held(store, |store| {
            store
                .releasable_attachment_pins(&[retained, releasable.clone()], 200)
                .unwrap()
        });
        assert_eq!(rows, vec![releasable]);
    }

    #[test]
    fn pin_recheck_does_not_wait_for_the_writer() {
        let store = store("pin-recheck-reader");
        let pin = "att_00000000000000ff".to_owned();
        let ids = read_while_writer_is_held(store, |store| {
            store
                .attachment_pins_releasable_now(std::slice::from_ref(&pin), 200)
                .unwrap()
        });
        assert_eq!(ids, [pin]);
    }

    #[test]
    fn pin_reference_scan_uses_the_partial_attachment_index() {
        let store = store("pin-reference-index");
        reference_in_effect(&store, "att_00000000000000fe");
        store
            .with_conn(|conn| {
                conn.execute_batch(include_str!(
                    "startup_indexes/907_inbox_file_items_index.sql"
                ))
            })
            .unwrap();
        store
            .with_read(|conn| {
                let sql = format!("EXPLAIN QUERY PLAN {}", batched_pin_sql(conn, true)?);
                let details = conn
                    .prepare(&sql)?
                    .query_map(params![r#"["att_00000000000000ff"]"#, 200], |row| {
                        row.get::<_, String>(3)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                assert!(
                    details
                        .iter()
                        .filter(|plan| plan.as_str()
                            == "SCAN effect_intent USING INDEX effect_intent_attachment_refs_idx")
                        .count()
                        == 1,
                    "{details:?}"
                );
                assert!(
                    !details.iter().any(|plan| plan == "SCAN effect_intent"),
                    "{details:?}"
                );
                assert!(
                    details
                        .iter()
                        .any(|plan| plan.contains("USING INDEX inbox_item_files_idx")),
                    "{details:?}"
                );
                Ok(())
            })
            .unwrap();
    }

    #[test]
    fn settled_effect_still_protects_an_old_committed_upload() {
        let store = store("settled-reference");
        let upload = create(&store, 10, 20);
        store
            .mark_attachment_committed(&upload.attachment_id, 11)
            .unwrap();
        reference_in_effect(&store, &upload.attachment_id);
        assert!(store
            .attachment_reap_candidates(30, 15, None, 10)
            .unwrap()
            .is_empty());
        assert!(!store
            .attachment_is_reapable(&upload.attachment_id, 30, 15)
            .unwrap());

        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE effect_intent SET payload_json='{}' WHERE effect_id=?1",
                    [format!("effect-{}", upload.attachment_id)],
                )
            })
            .unwrap();
        let mut committed = upload.clone();
        committed.state = "committed".into();
        committed.committed_at = Some(11);
        assert_eq!(
            store.attachment_reap_candidates(30, 15, None, 10).unwrap(),
            vec![committed]
        );
        assert!(store
            .attachment_is_reapable(&upload.attachment_id, 30, 15)
            .unwrap());
    }

    #[test]
    fn delivery_pins_release_only_without_effects_and_after_the_expiry_grace() {
        let store = store("pins");
        let committed = create(&store, 10, 1000);
        store
            .mark_attachment_committed(&committed.attachment_id, 11)
            .unwrap();
        let recently_expired = create(&store, 10, 1000);
        store
            .mark_attachment_expired(&recently_expired.attachment_id, 500)
            .unwrap();
        let old_expired = create(&store, 10, 1000);
        store
            .mark_attachment_expired(&old_expired.attachment_id, 100)
            .unwrap();
        let referenced_old_expired = create(&store, 10, 1000);
        store
            .mark_attachment_expired(&referenced_old_expired.attachment_id, 100)
            .unwrap();
        reference_in_effect(&store, &referenced_old_expired.attachment_id);
        let pruned = "att_00000000000000ff".to_string();
        let referenced_pruned = "att_00000000000000fe".to_string();
        reference_in_effect(&store, &referenced_pruned);

        let pins = vec![
            committed.attachment_id.clone(),
            recently_expired.attachment_id.clone(),
            old_expired.attachment_id.clone(),
            referenced_old_expired.attachment_id.clone(),
            pruned.clone(),
            referenced_pruned.clone(),
        ];
        let mut expected = vec![old_expired.attachment_id.clone(), pruned.clone()];
        expected.sort();
        assert_eq!(
            store.releasable_attachment_pins(&pins, 200).unwrap(),
            expected
        );
        assert_eq!(
            store.attachment_pins_releasable_now(&pins, 200).unwrap(),
            expected
        );
        for id in &pins {
            assert_eq!(
                store.attachment_pin_is_releasable(id, 200).unwrap(),
                expected.contains(id),
                "single-id recheck must agree with the batch for {id}"
            );
        }
    }

    #[test]
    fn an_inbox_only_file_reference_keeps_its_delivery_pin_after_upload_expiry() {
        let store = store("inbox-pin");
        let upload = create(&store, 10, 1000);
        store
            .mark_attachment_committed(&upload.attachment_id, 11)
            .unwrap();
        store
            .register_inbox_test_head("head", "opencode", "head-session")
            .unwrap();
        let outcome=store.inbox_record_user_message("pin-message","head-session",&serde_json::json!({"parts":[
            {"type":"file","attachment_id":upload.attachment_id,"mime":upload.mime,"filename":"file.png"},
            {"type":"text","text":"Read the file"}]}).to_string(),12).unwrap();
        let crate::inbox::CoreNoticeOutcome::Inserted { item_id, .. } = outcome else {
            panic!("no inbox item");
        };
        store
            .mark_attachment_expired(&upload.attachment_id, 100)
            .unwrap();
        assert!(!store
            .attachment_pin_is_releasable(&upload.attachment_id, 200)
            .unwrap());
        assert!(store
            .releasable_attachment_pins(&[upload.attachment_id.clone()], 200)
            .unwrap()
            .is_empty());
        store
            .with_conn(|conn| {
                conn.execute("DELETE FROM inbox_receipt WHERE item_id=?1", [&item_id])?;
                conn.execute("DELETE FROM inbox_item WHERE item_id=?1", [&item_id])?;
                Ok(())
            })
            .unwrap();
        assert!(store
            .attachment_pin_is_releasable(&upload.attachment_id, 200)
            .unwrap());
        // The sweep that kept the pin read the inbox; the next one must see
        // that the item naming it is gone.
        assert_eq!(
            store
                .releasable_attachment_pins(&[upload.attachment_id.clone()], 200)
                .unwrap(),
            [upload.attachment_id.clone()]
        );
    }

    /// Pages one read takes from the file with an empty page cache, as every
    /// read after a commit does on the live store.
    fn cold_pages<T>(
        store: &AlfonsoCoreStore,
        read: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> (T, i64) {
        store
            .with_read(|conn| {
                // A statement first, so the connection holds the current schema.
                conn.query_row("SELECT COUNT(*) FROM attachment_upload", [], |row| {
                    row.get::<_, i64>(0)
                })?;
                conn.execute_batch("PRAGMA shrink_memory")?;
                let (mut misses, mut high) = (0, 0);
                let mut status = |reset| {
                    // The connection is borrowed for this closure; SQLite owns the live handle.
                    unsafe {
                        rusqlite::ffi::sqlite3_db_status(
                            conn.handle(),
                            rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
                            &mut misses,
                            &mut high,
                            reset,
                        )
                    }
                };
                assert_eq!(status(1), rusqlite::ffi::SQLITE_OK);
                let value = read(conn)?;
                assert_eq!(status(0), rusqlite::ffi::SQLITE_OK);
                Ok((value, i64::from(misses)))
            })
            .unwrap()
    }

    /// On a store where each retained user item fills a page, as the live
    /// store's do among its other inbox items, the first pin sweep reads every
    /// item's page and the next sweep checks only the rows that name pins.
    #[test]
    fn a_pin_sweep_over_an_unchanged_inbox_reads_fewer_pages() {
        const ITEMS: usize = 300;
        let store = store("pin-sweep-pages");
        let pins: Vec<String> = (0..100).map(|n| format!("att_{n:032x}")).collect();
        let text = "u".repeat(3_400);
        store
            .with_conn(|conn| {
                let mut insert = conn.prepare(
                    "INSERT INTO inbox_item(item_id,principal,delegated_source,target_kind,target_id,
                       family,source_json,idempotency_key,notice_json,attention,deliver_after_ms,
                       state,created_at_ms,terminal_at_ms)
                     VALUES(?1,'user',?2,'head','agent_pin_sweep','user_message',?3,?1,'{}','wake',0,
                       'landed',?4,?4)",
                )?;
                for n in 0..ITEMS {
                    // The first 90 items name one pin each; ten pins are unnamed.
                    let mut source = serde_json::json!({ "text": text });
                    if n < 90 {
                        source["file_parts"] = serde_json::json!([{ "attachment_id": pins[n] }]);
                    }
                    insert.execute(params![
                        format!("pin_sweep_item_{n:04}"),
                        ["user_message", "user_answer", "user_clarification"][n % 3],
                        source.to_string(),
                        1_000 + n as i64
                    ])?;
                }
                Ok(())
            })
            .unwrap();
        let start = Instant::now();
        let sweep = |minutes: u64| {
            cold_pages(&store, |conn| {
                releasable_pins(
                    conn,
                    &store.retained_inbox_attachment_ids,
                    &pins,
                    200,
                    start + Duration::from_secs(60 * minutes),
                )
            })
        };
        let (first, first_pages) = sweep(0);
        let (second, second_pages) = sweep(5);
        eprintln!("pin sweep over {ITEMS} retained user items: first {first_pages} pages, unchanged {second_pages} pages");
        assert_eq!(first, pins[90..]);
        assert_eq!(second, first);
        assert!(
            first_pages >= ITEMS as i64,
            "the fixture puts each item on its own page: {first_pages} pages"
        );
        assert!(
            second_pages < first_pages / 2,
            "a sweep over the unchanged inbox read {second_pages} of {first_pages} pages"
        );
    }
}
