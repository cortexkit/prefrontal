//! Bounded retention operations for finished records.

use prefrontal_core::consult::store::ConsultStoreError;
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

use crate::{consult_usage::summary_valid_tx, AlfonsoCoreStore, CoreStoreError};

#[cfg(test)]
mod consult_evidence_index_tests;
mod panel_records;
#[cfg(test)]
mod panel_records_tests;

// A pass keeps its caller's budget, but releases the writer between small commits.
const RETENTION_WRITE_BATCH: usize = 32;

/// Grace between a wake plan's expiry (or a reader lease's end) and its
/// deletion, so authors and operators can still inspect just-lapsed rows.
const WAKE_EXPIRED_PLAN_GRACE_MS: i64 = 7 * 24 * 60 * 60 * 1000;
const HEAD_READER_ENDED_LEASE_GRACE_MS: i64 = 7 * 24 * 60 * 60 * 1000;

// Merge the two ordered index ranges so both kinds of history share one limit.
pub(crate) const WAKE_HISTORY_CANDIDATES_SQL: &str =
    "SELECT fire_id, COALESCE(acked_at,delivered_at) AS retired_at
       FROM wake_fire INDEXED BY wake_fire_retention_idx
     WHERE delivered_at IS NOT NULL AND COALESCE(acked_at,delivered_at)<?1
     UNION ALL
     SELECT fire_id, superseded_at AS retired_at
       FROM wake_fire INDEXED BY wake_fire_superseded_retention_idx
     WHERE delivered_at IS NULL AND acked_at IS NULL AND superseded_at IS NOT NULL AND superseded_at<?1
     ORDER BY retired_at,fire_id LIMIT ?2";
const WAKE_HISTORY_TOMBSTONES_SQL: &str =
    "INSERT INTO wake_fire_tombstone(fire_id,reason,deleted_at)
       SELECT fire_id,'history_pruned',?3 FROM wake_fire
        WHERE fire_id=?2 AND (
            (delivered_at IS NOT NULL AND COALESCE(acked_at,delivered_at)<?1)
            OR (delivered_at IS NULL AND acked_at IS NULL AND superseded_at<?1)
        )";
const WAKE_HISTORY_DELETE_SQL: &str = "DELETE FROM wake_fire WHERE fire_id=?2 AND (
        (delivered_at IS NOT NULL AND COALESCE(acked_at,delivered_at)<?1)
        OR (delivered_at IS NULL AND acked_at IS NULL AND superseded_at<?1)
    )";

/// Keep the cutoff scan in index order over attempts not yet marked payload-free.
pub const TERMINAL_PAYLOAD_AGING_CANDIDATES_SQL: &str =
    "SELECT a.attempt_id FROM llm_attempt a INDEXED BY idx_llm_attempt_pending_payload_aging
     WHERE (EXISTS (SELECT 1 FROM llm_attempt_body b WHERE b.attempt_id=a.attempt_id)
             OR EXISTS (SELECT 1 FROM llm_attempt_send_journal j WHERE j.send_id=a.send_id))
       AND a.payload_aging_complete=0
       AND a.state IN ('replied','failed','canceled','dead','superseded')
       AND a.created_at<=?1
       AND NOT EXISTS (
         SELECT 1 FROM campaign successor
         WHERE successor.refired_from=a.consult_id
           AND (successor.phase NOT IN ('done','failed','superseded')
             OR a.settled_at IS NULL OR a.settled_at>=?4
             OR NOT EXISTS (
               SELECT 1 FROM consult source
               WHERE source.consult_id=a.consult_id
                 AND source.phase IN ('done','failed','superseded')
                 AND source.updated_at<?3
             ))
       )
     ORDER BY a.created_at,a.attempt_id LIMIT ?2";

fn unpin_payload_aging_index(sql: &str) -> String {
    sql.replace(" INDEXED BY idx_llm_attempt_pending_payload_aging", "")
}

// Match the partial index predicate exactly, including the finalized-at fallback.
const TERMINAL_TASK_BLOB_CANDIDATES_SQL: &str =
    "SELECT background_task_id FROM manager_task INDEXED BY manager_task_blob_aging_idx
       WHERE task_state IN ('completed','error','cancelled','interrupt')
         AND COALESCE(completed_at,finalized_at,time_updated)<=?1
         AND (prompt IS NOT NULL OR system_content IS NOT NULL
              OR parent_tools_json IS NOT NULL OR fallback_chain_json IS NOT NULL)
        ORDER BY COALESCE(completed_at,finalized_at,time_updated),background_task_id LIMIT ?2";

const RUN_SCOPE_CATALOG_CANDIDATES_SQL: &str =
    "SELECT rowid FROM codemode_run_scope INDEXED BY codemode_run_scope_catalog_retention_idx
      WHERE lifecycle='terminal' AND end_settled=1 AND catalog_json!='[]' AND expires_at_ms<?1
      ORDER BY expires_at_ms,rowid LIMIT ?2";

fn terminal_cutoff(now: i64, days: i64) -> i64 {
    now.saturating_sub(days.max(1).saturating_mul(24 * 60 * 60 * 1000))
}

struct AttemptPrunePlan {
    groups: Vec<(String, AttemptValidationInputs)>,
    /// Where the next pass starts: the last consult id this plan examined, or
    /// None when the page came back short and the next pass restarts from the
    /// beginning.
    next_cursor: Option<String>,
}

const RAW_ATTEMPT_DIAGNOSTICS_INTERVAL_MS: i64 = 60 * 60 * 1000;

// Test retention guards once per consult, and count only groups on the page.
const RAW_ATTEMPT_CANDIDATES_SQL: &str = include_str!("retention_prune/raw_attempt_candidates.sql");
const ATTEMPT_READ_AHEAD_SQL: &str = include_str!("retention_prune/attempt_read_ahead.sql");
/// The covering index repeats the attempts' long texts. It is built in the background
/// after a start, so this runs only once the index is there.
const SNAPSHOT_INDEX_READ_AHEAD_SQL: &str =
    "SELECT length(CAST(registry_context_json AS BLOB))+length(CAST(error_json AS BLOB))
     FROM llm_attempt INDEXED BY llm_attempt_snapshot_static_idx WHERE consult_id=?1";

// Classify distinct consults from the narrow covering index. The send probe
// runs only for terminal groups with a sufficiently old tombstone.
const RAW_ATTEMPT_DIAGNOSTICS_SQL: &str = "WITH diagnostics AS MATERIALIZED (
    SELECT x.consult_id, CASE
      WHEN c.consult_id IS NULL AND t.consult_id IS NULL THEN 'orphan'
      WHEN t.terminal_at<=?1
        AND (c.consult_id IS NULL OR c.phase IN ('done','failed','superseded'))
        AND NOT EXISTS (SELECT 1 FROM campaign WHERE refired_from=x.consult_id)
        AND EXISTS (
          SELECT 1 FROM llm_attempt a INDEXED BY llm_attempt_consult_session_idx
          JOIN campaign_fanout_send send ON send.attempt_id=a.attempt_id
          WHERE a.consult_id=x.consult_id
        ) THEN 'fanout'
    END AS kind
    FROM (SELECT DISTINCT consult_id FROM llm_attempt INDEXED BY idx_llm_attempt_consult_created) x
    LEFT JOIN consult c ON c.consult_id=x.consult_id
    LEFT JOIN consult_terminal_tombstone t ON t.consult_id=x.consult_id
  )
  SELECT * FROM (SELECT consult_id,kind FROM diagnostics WHERE kind='orphan' ORDER BY consult_id LIMIT ?2)
  UNION ALL
  SELECT * FROM (SELECT consult_id,kind FROM diagnostics WHERE kind='fanout' ORDER BY consult_id LIMIT ?2)";

/// Attempt and consult mutations change the per-consult revision in the same
/// transaction. Parentless legacy groups have no revision row, so compare their
/// exact usage inputs instead. Counts alone cannot detect corrected usage JSON.
#[derive(PartialEq)]
struct AttemptValidationInputs {
    revision: Option<Vec<u8>>,
    attempt_count: usize,
    parentless_attempts: Vec<(String, Option<String>, Option<String>, i64)>,
    tombstone: (String, String, i64),
    summary: Option<crate::consult_usage::ConsultUsageSummary>,
}

const ATTEMPT_VALIDATION_INPUTS_SQL: &str = "SELECT attempt_id,model_key,usage_json,created_at
     FROM llm_attempt INDEXED BY llm_attempt_consult_session_idx
     WHERE consult_id=?1 ORDER BY session_id,rowid";

fn read_attempts_ahead(
    conn: &Connection,
    consult_id: &str,
    snapshot_indexes: bool,
) -> rusqlite::Result<()> {
    let index = snapshot_indexes.then_some(SNAPSHOT_INDEX_READ_AHEAD_SQL);
    for sql in [ATTEMPT_READ_AHEAD_SQL].into_iter().chain(index) {
        let mut statement = conn.prepare(sql)?;
        let mut rows = statement.query([consult_id])?;
        while rows.next()?.is_some() {}
    }
    Ok(())
}

fn attempt_validation_inputs(
    conn: &Connection,
    consult_id: &str,
) -> rusqlite::Result<AttemptValidationInputs> {
    let revision = conn
        .query_row(
            "SELECT revision FROM consult_read_revision WHERE consult_id=?1",
            [consult_id],
            |row| row.get::<_, Vec<u8>>(0),
        )
        .optional()?;
    let parentless_attempts = if revision.is_none() {
        conn.prepare(ATTEMPT_VALIDATION_INPUTS_SQL)?
            .query_map([consult_id], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?
    } else {
        Vec::new()
    };
    let attempt_count = conn.query_row(
        "SELECT count(*) FROM llm_attempt INDEXED BY llm_attempt_consult_session_idx WHERE consult_id=?1",
        [consult_id], |row| crate::sql_int::get(row, 0),
    )?;
    let tombstone = conn.query_row(
        "SELECT terminal_phase,terminal_reason,terminal_at
         FROM consult_terminal_tombstone WHERE consult_id=?1",
        [consult_id],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    )?;
    Ok(AttemptValidationInputs {
        revision,
        attempt_count,
        parentless_attempts,
        tombstone,
        summary: crate::consult_usage::load_summary_tx(conn, consult_id)?,
    })
}

fn proof_join_with_hint(parent_column: &str, hint: &str) -> String {
    format!(
        "LEFT JOIN consult c{hint} ON c.consult_id=x.{parent_column}
         LEFT JOIN consult_terminal_tombstone t ON t.consult_id=x.{parent_column}"
    )
}

fn proof_join(parent_column: &str) -> String {
    proof_join_with_hint(parent_column, "")
}

/// A campaign that closed as partial can be re-armed and end again. The stored
/// proof keeps the first close, so the live row says when the latest one was.
fn proof_eligibility(parent_column: &str) -> String {
    format!(
        "(c.phase IN ('done','failed','superseded') OR c.consult_id IS NULL)
         AND (t.terminal_at IS NOT NULL OR c.consult_id IS NOT NULL)
         AND NOT EXISTS (SELECT 1 FROM campaign successor WHERE successor.refired_from=x.{parent_column})
         AND CASE WHEN t.terminal_reason='partial' THEN COALESCE(c.updated_at,t.terminal_at)
                  ELSE COALESCE(t.terminal_at,c.updated_at) END<=?1"
    )
}

pub(crate) fn consult_evidence_candidates_sql() -> String {
    let join = proof_join_with_hint("consult_id", " INDEXED BY consult_retention_proof_idx");
    let eligible = proof_eligibility("consult_id");
    // DISTINCT keeps SQLite from flattening the subquery and repeating the
    // terminal-proof checks for every evidence row of the same consult.
    format!(
        "SELECT x.consult_id FROM (SELECT DISTINCT consult_id FROM consult_evidence) x {join}
         WHERE {eligible} ORDER BY x.consult_id LIMIT ?2"
    )
}

fn emit_orphan_diagnostic(message: String) {
    eprintln!("{message}");
    #[cfg(test)]
    ORPHAN_DIAGNOSTICS.with(|messages| {
        if let Some(messages) = messages.borrow_mut().as_mut() {
            messages.push(message);
        }
    });
}

#[cfg(test)]
thread_local! {
    static ORPHAN_DIAGNOSTICS: std::cell::RefCell<Option<Vec<String>>> = const {
        std::cell::RefCell::new(None)
    };
}

fn retained_orphan_messages(
    tx: &Transaction<'_>,
    table: &str,
    limit: usize,
    scan: impl FnOnce() -> rusqlite::Result<Vec<String>>,
) -> rusqlite::Result<Vec<String>> {
    let mut messages = Vec::new();
    // TEMP state lasts only for this connection's lifetime and never participates
    // in deletion eligibility. Keep warnings once per observed identity, even if
    // unrelated writes make the bounded diagnostic sample need refreshing.
    tx.execute_batch(
        "CREATE TEMP TABLE IF NOT EXISTS retention_orphan_seen (
            table_name TEXT NOT NULL, identity TEXT NOT NULL,
            PRIMARY KEY (table_name,identity)
         ) WITHOUT ROWID;
         CREATE TEMP TABLE IF NOT EXISTS retention_orphan_scan (
            table_name TEXT PRIMARY KEY, data_version INTEGER NOT NULL,
            change_count INTEGER NOT NULL, sample_limit INTEGER NOT NULL,
            retained_count INTEGER NOT NULL, diagnostic_writes INTEGER NOT NULL
         ) WITHOUT ROWID;",
    )?;
    let data_version: i64 = tx.query_row("PRAGMA main.data_version", [], |row| row.get(0))?;
    // data_version detects other connections' commits; total_changes detects our
    // own writes. Subtract cache writes so refreshing one table does not force
    // every other table's diagnostic scan to run again on an unchanged store.
    let change_count: i64 = tx.query_row(
        "SELECT total_changes()-COALESCE(SUM(diagnostic_writes),0)
         FROM temp.retention_orphan_scan",
        [],
        |row| row.get(0),
    )?;
    let limit = crate::sql_int::bind(limit.max(1))?;
    let cached_count: Option<i64> = tx
        .query_row(
            "SELECT retained_count FROM temp.retention_orphan_scan
             WHERE table_name=?1 AND data_version=?2 AND change_count=?3 AND sample_limit=?4",
            params![table, data_version, change_count, limit],
            |row| row.get(0),
        )
        .optional()?;
    let cached = cached_count.is_some();
    let count = if let Some(count) = cached_count {
        count
    } else {
        let unproven = scan()?;
        let mut diagnostic_writes = 0;
        for identity in &unproven {
            let inserted = tx.execute(
                "INSERT OR IGNORE INTO temp.retention_orphan_seen(table_name,identity)
                 VALUES (?1,?2)",
                params![table, identity],
            )?;
            diagnostic_writes += inserted;
            if inserted > 0 {
                messages.push(format!(
                    "[alfonso-core] WARN: retention_prune_blocked table={table} {identity} reason=missing_terminal_proof"
                ));
            }
        }
        let count = crate::sql_int::bind(unproven.len())?;
        tx.execute(
            "INSERT INTO temp.retention_orphan_scan
             (table_name,data_version,change_count,sample_limit,retained_count,diagnostic_writes)
             VALUES (?1,?2,?3,?4,?5,?6)
             ON CONFLICT(table_name) DO UPDATE SET
               data_version=excluded.data_version, change_count=excluded.change_count,
               sample_limit=excluded.sample_limit, retained_count=excluded.retained_count,
               diagnostic_writes=diagnostic_writes+excluded.diagnostic_writes",
            params![
                table,
                data_version,
                change_count,
                limit,
                count,
                crate::sql_int::bind(diagnostic_writes + 1)?
            ],
        )?;
        count
    };
    // The existing LIMIT bounds diagnostics too: this is a sample count, not a
    // full-table count. An unchanged pass reports the same sample without a scan.
    messages.push(format!(
        "[alfonso-core] retention_prune_retained table={table} reason=missing_terminal_proof sampled_count={count} sample_limit={limit} cached={cached}"
    ));
    Ok(messages)
}

#[cfg(test)]
fn report_retained_orphans(
    tx: &Transaction<'_>,
    table: &str,
    limit: usize,
    scan: impl FnOnce() -> rusqlite::Result<Vec<String>>,
) -> rusqlite::Result<()> {
    for message in retained_orphan_messages(tx, table, limit, scan)? {
        emit_orphan_diagnostic(message);
    }
    Ok(())
}

pub(crate) fn child_retention_queries(
    table: &str,
    parent_column: &str,
    created_column: &str,
) -> (String, String) {
    let join = proof_join(parent_column);
    let eligible = proof_eligibility(parent_column);
    // Selection runs on a reader. The covering index avoids loading payloads
    // while checking parents, including when there are no eligible children.
    let warning_sql = format!(
        "SELECT x.rowid,x.{parent_column} FROM {table} x INDEXED BY idx_{table}_retention {join}
         WHERE c.consult_id IS NULL AND t.consult_id IS NULL
         ORDER BY x.rowid LIMIT ?1",
    );
    let sql = format!(
        "SELECT x.rowid FROM {table} x INDEXED BY idx_{table}_retention {join}
            WHERE {eligible}
              AND x.{created_column}<=?2
            ORDER BY x.{created_column},x.rowid LIMIT ?3"
    );
    (warning_sql, sql)
}

fn child_retention_delete(table: &str, parent_column: &str, created_column: &str) -> String {
    let join = proof_join(parent_column);
    let eligible = proof_eligibility(parent_column);
    format!(
        "DELETE FROM {table} WHERE rowid=?3 AND EXISTS (
           SELECT 1 FROM {table} x {join}
           WHERE x.rowid=?3 AND {eligible} AND x.{created_column}<=?2)"
    )
}

#[cfg(test)]
fn prune_child_table_tx(
    tx: &Transaction<'_>,
    table: &str,
    parent_column: &str,
    created_column: &str,
    now: i64,
    days: i64,
    limit: usize,
) -> rusqlite::Result<usize> {
    let cutoff = terminal_cutoff(now, days);
    let (warning_sql, sql) = child_retention_queries(table, parent_column, created_column);
    report_retained_orphans(tx, table, limit, || {
        let mut statement = tx.prepare(&warning_sql)?;
        let unproven = statement
            .query_map(params![limit.max(1) as i64], |row| {
                Ok(format!(
                    "rowid={} parent_id={}",
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(unproven)
    })?;
    tx.execute(
        &format!("DELETE FROM {table} WHERE rowid IN ({sql})"),
        params![cutoff, cutoff, limit.max(1) as i64],
    )
}

/// Days that a finished review keeps why each model that it didn't choose was left out.
/// These lists are the bulk of a round, and afterwards the counts per reason are enough.
const CANDIDATE_LIST_DAYS: i64 = 3;

impl AlfonsoCoreStore {
    pub(crate) fn write_retention_batches<T>(
        &self,
        candidates: &[T],
        mut apply: impl FnMut(&Transaction<'_>, &T) -> rusqlite::Result<usize>,
    ) -> Result<usize, CoreStoreError> {
        let mut deleted = 0;
        for batch in candidates.chunks(RETENTION_WRITE_BATCH) {
            deleted += self.with_conn(|conn| {
                let tx = crate::board_generations::transaction_with_behavior(
                    conn,
                    TransactionBehavior::Immediate,
                )?;
                let mut count = 0;
                for candidate in batch {
                    count += apply(&tx, candidate)?;
                }
                tx.commit_input()?;
                Ok(count)
            })?;
        }
        Ok(deleted)
    }

    /// Delete rows of `table` whose `stamp` is before `cutoff`. Each statement
    /// in `with_row` runs with the deleted row's key in the same transaction,
    /// for child rows that have no foreign key to cascade through.
    fn prune_keyed_history(
        &self,
        table: &str,
        key: &str,
        stamp: &str,
        cutoff: i64,
        limit: usize,
        with_row: &[&str],
    ) -> Result<usize, CoreStoreError> {
        let candidates = self.with_read(|conn| {
            conn.prepare(&format!(
                "SELECT {key} FROM {table} WHERE {stamp}<?1 ORDER BY {stamp},{key} LIMIT ?2"
            ))?
            .query_map(params![cutoff, limit.max(1) as i64], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let delete = format!("DELETE FROM {table} WHERE {key}=?1 AND {stamp}<?2");
        self.write_retention_batches(&candidates, |tx, key| {
            let deleted = tx.prepare_cached(&delete)?.execute(params![key, cutoff])?;
            if deleted > 0 {
                for sql in with_row {
                    tx.prepare_cached(sql)?.execute([key])?;
                }
            }
            Ok(deleted)
        })
    }

    /// Retain every open research call and thirty days of ended work for app reads.
    /// The request's relay reads go with it: only its tasks' citation checks
    /// read them, and they have no foreign key to the request.
    pub fn prune_agent_sidekick_work(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        self.prune_keyed_history(
            "agent_sidekick_work",
            "request_id",
            "ended_at_ms",
            terminal_cutoff(now, 30),
            limit,
            &["DELETE FROM sidekick_relay_read WHERE request_id=?1"],
        )
    }

    /// Registration receipts expire thirty days after the latest successful registration.
    pub fn prune_agent_work_sessions(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        self.prune_keyed_history(
            "agent_registered_work_session",
            "session",
            "registered_at_ms",
            terminal_cutoff(now, 30),
            limit,
            &[],
        )
    }

    /// Delete wake-author plans that expired more than a grace ago. Committed
    /// rows are idempotency receipts only while the plan can still commit; an
    /// expired plan can never commit again, so expiry (not commit state)
    /// decides. A plan that has not expired yet is never touched.
    pub fn prune_expired_wake_pending_plans(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        let cutoff = now.saturating_sub(WAKE_EXPIRED_PLAN_GRACE_MS);
        let candidates = self.with_read(|conn| {
            conn.prepare(
                "SELECT plan_id FROM wake_pending_plan WHERE expires_at<=?1 ORDER BY expires_at,plan_id LIMIT ?2",
            )?
            .query_map(params![cutoff, limit.max(1) as i64], |row| {
                row.get::<_, String>(0)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        self.write_retention_batches(&candidates, |tx, id| {
            tx.prepare_cached("DELETE FROM wake_pending_plan WHERE plan_id=?1 AND expires_at<=?2")?
                .execute(params![id, cutoff])
        })
    }

    /// Delete old ended reader leases that are no longer needed for runner cleanup.
    pub fn prune_ended_head_reader_leases(
        &self,
        now: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        let cutoff = now.saturating_sub(HEAD_READER_ENDED_LEASE_GRACE_MS);
        let candidates = self.with_read(|conn| {
            conn.prepare(
                "SELECT lease_id FROM head_reader_lease
                 WHERE ended_at IS NOT NULL AND ended_at<=?1 AND runner_cleanup_pending=0
                 ORDER BY ended_at,lease_id LIMIT ?2",
            )?
            .query_map(params![cutoff, limit.max(1) as i64], |row| {
                row.get::<_, i64>(0)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        self.write_retention_batches(&candidates, |tx, id| {
            tx.prepare_cached(
                "DELETE FROM head_reader_lease
                  WHERE lease_id=?1 AND ended_at IS NOT NULL AND ended_at<=?2 AND runner_cleanup_pending=0",
            )?
            .execute(params![id, cutoff])
        })
    }

    /// Keep terminal run IDs so a replayed open cannot authorize them again.
    pub fn age_terminal_run_scope_catalogs(
        &self,
        now: i64,
        retention_days: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        let cutoff = terminal_cutoff(now, retention_days);
        if !self.with_read(|conn| {
            let candidates = crate::startup_indexes::RUN_SCOPE_CATALOG
                .sql(conn, RUN_SCOPE_CATALOG_CANDIDATES_SQL)?;
            conn.prepare_cached(&candidates)?.exists(params![cutoff, 1])
        })? {
            return Ok(0);
        }
        // Select again under the write lock and make all revision increments
        // visible to the scope publisher at one commit boundary.
        self.with_conn(|conn| {
            let limit = crate::sql_int::bind(limit.max(1))?;
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let candidates = crate::startup_indexes::RUN_SCOPE_CATALOG
                .sql(&tx, RUN_SCOPE_CATALOG_CANDIDATES_SQL)?;
            let update = format!(
                "UPDATE codemode_run_scope SET catalog_json='[]',program_hooks_json=NULL
                  WHERE rowid IN ({candidates})"
            );
            let count = tx
                .prepare_cached(&update)?
                .execute(params![cutoff, limit])?;
            tx.commit()?;
            Ok(count)
        })
    }

    /// Plan on a reader, then delete whole consult groups in separate writer
    /// transactions. A summary mismatch blocks the entire group.
    pub fn prune_raw_consult_attempts(
        &self,
        now: i64,
        retention_days: i64,
        limit: usize,
    ) -> Result<usize, ConsultStoreError> {
        let cutoff = terminal_cutoff(now, retention_days);
        let plan = self
            .plan_raw_consult_attempt_prune(cutoff, limit)
            .map_err(|error| ConsultStoreError(error.to_string()))?;
        // Advance before applying: a group that fails to apply is revisited
        // when the cursor wraps, instead of pinning every later pass to it.
        *self
            .raw_attempt_prune_cursor
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = plan.next_cursor.clone();
        let result = self.apply_raw_consult_attempt_prune(plan, cutoff, limit);
        if let Err(error) = self.run_raw_attempt_diagnostics(now, cutoff, limit) {
            eprintln!("[alfonso-core] WARN: raw attempt retention diagnostics failed: {error}");
        }
        result.map_err(|error| ConsultStoreError(error.to_string()))
    }

    fn run_raw_attempt_diagnostics(
        &self,
        now: i64,
        cutoff: i64,
        limit: usize,
    ) -> Result<(), CoreStoreError> {
        let mut last = self
            .raw_attempt_diagnostics_at
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if last.is_some_and(|last| now.saturating_sub(last) < RAW_ATTEMPT_DIAGNOSTICS_INTERVAL_MS) {
            return Ok(());
        }
        let (orphans, blocked) = self.with_read(|conn| {
            let mut query = conn.prepare_cached(RAW_ATTEMPT_DIAGNOSTICS_SQL)?;
            let rows = query.query_map(params![cutoff, limit.max(1) as i64], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?;
            let mut orphans = Vec::new();
            let mut blocked = Vec::new();
            for row in rows {
                let (consult_id, kind) = row?;
                if kind == "orphan" {
                    orphans.push(format!("consult_id={consult_id}"));
                } else {
                    blocked.push(consult_id);
                }
            }
            Ok((orphans, blocked))
        })?;
        let messages = self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let messages = retained_orphan_messages(&tx, "llm_attempt", limit, || Ok(orphans))?;
            tx.commit()?;
            Ok(messages)
        })?;
        *last = Some(now);
        drop(last);
        for message in messages {
            emit_orphan_diagnostic(message);
        }
        for consult_id in blocked {
            emit_orphan_diagnostic(format!(
                "[alfonso-core] WARN: retention_prune_blocked table=llm_attempt consult_id={consult_id} reason=campaign_fanout_send_reference"
            ));
        }
        Ok(())
    }

    fn plan_raw_consult_attempt_prune(
        &self,
        cutoff: i64,
        limit: usize,
    ) -> Result<AttemptPrunePlan, CoreStoreError> {
        // Consult ids are never empty, so "" starts from the first group.
        let cursor = self
            .raw_attempt_prune_cursor
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .unwrap_or_default();
        self.with_read(|conn| {
            let mut statement = conn.prepare(RAW_ATTEMPT_CANDIDATES_SQL)?;
            let candidates = statement
                .query_map(params![cutoff, limit.max(1) as i64, cursor], |row| {
                    Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            drop(statement);
            // A full page may have more groups behind it: continue after the
            // last group examined. A short page reached the end: start over.
            let page_was_full = candidates.len() >= limit.max(1);
            let mut examined: Option<String> = None;
            let mut planned = 0usize;
            let mut groups = Vec::new();
            for (consult_id, group_size) in candidates {
                if group_size <= 0 {
                    examined = Some(consult_id);
                    continue;
                }
                // Groups are atomic, even when larger than the row budget.
                // Always take the first valid group whole so oversized groups
                // cannot starve themselves and every group behind them.
                if planned > 0 && group_size as usize > limit.saturating_sub(planned) {
                    break;
                }
                examined = Some(consult_id.clone());
                if !summary_valid_tx(conn, &consult_id)? {
                    eprintln!(
                        "[alfonso-core] WARN: retention_prune_blocked consult_id={consult_id} reason=usage_summary_invalid"
                    );
                    continue;
                }
                planned += group_size as usize;
                let inputs = attempt_validation_inputs(conn, &consult_id)?;
                groups.push((consult_id, inputs));
            }
            Ok(AttemptPrunePlan {
                groups,
                next_cursor: if page_was_full { examined } else { None },
            })
        })
    }

    fn apply_raw_consult_attempt_prune(
        &self,
        plan: AttemptPrunePlan,
        cutoff: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        let mut deleted = 0;
        let snapshot_indexes = self.consult_snapshot_indexes_ready()?;
        for (consult_id, inputs) in plan.groups {
            // These rows are weeks old, so their pages are rarely in memory. On a busy
            // disk, reading them under the write lock held up every other write for
            // seconds; read here first, they come from the system's file cache.
            self.with_read(|conn| read_attempts_ahead(conn, &consult_id, snapshot_indexes))?;
            let mut summary_changed = false;
            let result = self.with_conn(|conn| {
                let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                // Recheck only this consult's keys under the write lock. A
                // concurrent phase, successor, send reference or usage change
                // must not turn a previously valid plan into an unsafe delete.
                let eligible = tx.query_row(
                    "SELECT EXISTS (
                       SELECT 1 FROM consult_terminal_tombstone t
                       LEFT JOIN consult c ON c.consult_id=t.consult_id
                       WHERE t.consult_id=?1 AND t.terminal_at<=?2
                         AND (c.consult_id IS NULL OR c.phase IN ('done','failed','superseded'))
                         AND (t.terminal_reason!='partial' OR c.consult_id IS NULL OR c.updated_at<=?2)
                         AND NOT EXISTS (SELECT 1 FROM campaign WHERE refired_from=?1)
                         AND NOT EXISTS (
                           SELECT 1 FROM llm_attempt referenced INDEXED BY llm_attempt_consult_session_idx
                           JOIN campaign_fanout_send send ON send.attempt_id=referenced.attempt_id
                           WHERE referenced.consult_id=?1
                         )
                     )", params![consult_id,cutoff], |row| row.get::<_, bool>(0)
                )?;
                if !eligible {
                    return Ok(Some(0));
                }
                let current = attempt_validation_inputs(&tx, &consult_id)?;
                let count = current.attempt_count;
                if deleted > 0 && count > limit.saturating_sub(deleted) {
                    return Ok(None);
                }
                if current != inputs {
                    summary_changed = true;
                    return Ok(Some(0));
                }
                let count =
                    tx.execute("DELETE FROM llm_attempt WHERE consult_id=?1", [&consult_id])?;
                tx.commit()?;
                Ok(Some(count))
            })?;
            if summary_changed {
                eprintln!("[alfonso-core] WARN: retention_prune_blocked consult_id={consult_id} reason=usage_summary_invalid");
            }
            let Some(count) = result else {
                break;
            };
            deleted += count;
        }
        Ok(deleted)
    }

    pub fn prune_synthesis_results(
        &self,
        now: i64,
        retention_days: i64,
        limit: usize,
    ) -> Result<usize, ConsultStoreError> {
        self.prune_child_table(
            "synthesis_result",
            "consult_id",
            "created_at",
            now,
            retention_days,
            limit,
        )
    }

    pub fn prune_evidence_staging(
        &self,
        now: i64,
        retention_days: i64,
        limit: usize,
    ) -> Result<usize, ConsultStoreError> {
        self.prune_child_table(
            "evidence_staging",
            "consult_id",
            "created_at",
            now,
            retention_days,
            limit,
        )
    }

    pub fn prune_consult_evidence(
        &self,
        now: i64,
        retention_days: i64,
        limit: usize,
    ) -> Result<usize, ConsultStoreError> {
        // consult_evidence carries a SELF-referencing FK ((consult_id, superseded_by) ->
        // (consult_id, unit_id)), so the generic row-chunk pruner cannot be used: a
        // LIMIT-bounded chunk that splits a supersede pair deletes a referenced row while
        // its referrer survives, the transaction fails on the constraint, and the WHOLE
        // retention pass aborts on every run. Delete per-CONSULT instead: pick up to `limit` eligible
        // consult ids, remove every evidence row of those consults in one statement -
        // supersede chains never span consults, so the unit of deletion matches the unit
        // of referential integrity.
        let cutoff = terminal_cutoff(now, retention_days);
        let join = proof_join("consult_id");
        let eligible = proof_eligibility("consult_id");
        let candidates = self
            .with_read(|conn| {
                let indexed = consult_evidence_candidates_sql();
                let sql = crate::startup_indexes::CONSULT_RETENTION_PROOF.sql(conn, &indexed)?;
                conn.prepare(&sql)?
                    .query_map(params![cutoff, limit.max(1) as i64], |row| {
                        row.get::<_, String>(0)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .map_err(|error| ConsultStoreError(error.to_string()))?;
        let delete = format!(
            "DELETE FROM consult_evidence WHERE consult_id=?2 AND EXISTS (
               SELECT 1 FROM (SELECT ?2 AS consult_id) x {join} WHERE {eligible})"
        );
        let mut deleted = 0;
        for consult_id in candidates {
            // One consult per commit preserves supersede chains without holding
            // the writer for every consult in the caller's page.
            deleted += self
                .with_conn(|conn| {
                    let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
                    let count = tx.execute(&delete, params![cutoff, consult_id])?;
                    tx.commit()?;
                    Ok(count)
                })
                .map_err(|error| ConsultStoreError(error.to_string()))?;
        }
        Ok(deleted)
    }

    pub fn prune_member_verdicts(
        &self,
        now: i64,
        retention_days: i64,
        limit: usize,
    ) -> Result<usize, ConsultStoreError> {
        self.prune_child_table(
            "member_verdict",
            "consult_id",
            "created_at",
            now,
            retention_days,
            limit,
        )
    }

    pub fn prune_spec_rounds(
        &self,
        now: i64,
        retention_days: i64,
        limit: usize,
    ) -> Result<usize, ConsultStoreError> {
        let days = retention_days.min(CANDIDATE_LIST_DAYS);
        match self.compact_ended_panel_shortfalls(now, terminal_cutoff(now, days)) {
            Ok(report) if report.compacted != 0 || report.guarded != 0 => {
                eprintln!(
                    "[alfonso-core] INFO: shrinking ended panel rounds compacted={} guarded={} days={days}",
                    report.compacted, report.guarded
                );
            }
            Ok(_) => {}
            Err(error) => {
                eprintln!("[alfonso-core] WARN: shrinking ended panel rounds failed: {error}")
            }
        }
        self.prune_child_table(
            "spec_round",
            "campaign_id",
            "created_at",
            now,
            retention_days,
            limit,
        )
    }

    fn prune_child_table(
        &self,
        table: &str,
        parent_column: &str,
        created_column: &str,
        now: i64,
        retention_days: i64,
        limit: usize,
    ) -> Result<usize, ConsultStoreError> {
        let cutoff = terminal_cutoff(now, retention_days);
        let (warning, select) = child_retention_queries(table, parent_column, created_column);
        let (orphans, candidates) = self
            .with_read(|conn| {
                let orphans = conn
                    .prepare(&warning)?
                    .query_map([limit.max(1) as i64], |row| {
                        Ok(format!(
                            "rowid={} parent_id={}",
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let candidates = conn
                    .prepare(&select)?
                    .query_map(params![cutoff, cutoff, limit.max(1) as i64], |row| {
                        row.get::<_, i64>(0)
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                Ok((orphans, candidates))
            })
            .map_err(|error| ConsultStoreError(error.to_string()))?;
        let messages = self
            .with_conn(|conn| {
                let tx = conn.unchecked_transaction()?;
                let messages = retained_orphan_messages(&tx, table, limit, || Ok(orphans))?;
                tx.commit()?;
                Ok(messages)
            })
            .map_err(|error| ConsultStoreError(error.to_string()))?;
        for message in messages {
            emit_orphan_diagnostic(message);
        }
        let delete = child_retention_delete(table, parent_column, created_column);
        self.write_retention_batches(&candidates, |tx, rowid| {
            tx.prepare_cached(&delete)?
                .execute(params![cutoff, cutoff, rowid])
        })
        .map_err(|error| ConsultStoreError(error.to_string()))
    }

    /// Delete a bounded batch of wake fires aged from delivery/ack or supersession.
    /// Undelivered fires that are still source obligations are not eligible.
    pub fn prune_wake_fire_history(
        &self,
        now: i64,
        retention_days: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        let cutoff = terminal_cutoff(now, retention_days);
        // Keep deletion evidence for the same history policy, measured from
        // deletion, and at least as long as a bus message can be redelivered.
        let redelivery_cutoff = now.saturating_sub(crate::bus_outbox::WAKE_STREAM_MAX_AGE_MS);
        let tombstone_cutoff = cutoff.min(redelivery_cutoff);
        let (tombstones, candidates) = self.with_read(|conn| {
            let tombstones = conn.prepare(
                "SELECT fire_id FROM wake_fire_tombstone INDEXED BY wake_fire_tombstone_retention WHERE deleted_at<?1
                    AND NOT EXISTS (SELECT 1 FROM bus_outbox b WHERE b.family='wake'
                        AND b.object_key=wake_fire_tombstone.fire_id
                        AND (b.published_at IS NULL OR b.published_at>=?3))
                    ORDER BY deleted_at,fire_id LIMIT ?2"
            )?.query_map(params![tombstone_cutoff, limit.max(1) as i64, redelivery_cutoff], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let candidates = crate::startup_indexes::SUPERSEDED_WAKE.sql(conn, WAKE_HISTORY_CANDIDATES_SQL)?;
            let candidates = conn.prepare(&candidates)?
                .query_map(params![cutoff, limit.max(1) as i64], |row| row.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            Ok((tombstones, candidates))
        })?;
        self.write_retention_batches(&tombstones, |tx, id| {
            tx.prepare_cached(
                "DELETE FROM wake_fire_tombstone WHERE fire_id=?1 AND deleted_at<?2
                 AND NOT EXISTS (SELECT 1 FROM bus_outbox b WHERE b.family='wake'
                   AND b.object_key=?1 AND (b.published_at IS NULL OR b.published_at>=?3))",
            )?
            .execute(params![id, tombstone_cutoff, redelivery_cutoff])
        })?;
        self.write_retention_batches(&candidates, |tx, id| {
            // Tombstone and deletion of each fire commit together, including
            // when a later batch fails or the process stops between batches.
            tx.prepare_cached(WAKE_HISTORY_TOMBSTONES_SQL)?
                .execute(params![cutoff, id, now])?;
            tx.prepare_cached(WAKE_HISTORY_DELETE_SQL)?
                .execute(params![cutoff, id])
        })
    }

    /// Discard only frozen request bodies for terminal attempts. A refired source
    /// must be terminal with all direct successors terminal, and must outlive both
    /// late-verdict recovery and parent-terminal cancellation's payload-read windows.
    /// Consult rows, evidence, digests and usage metadata remain attributable.
    ///
    /// The candidate SELECT is a named constant so the query-plan regression test
    /// exercises the statement that ships, not a copy of it: a copy stays green
    /// when the production text loses its `INDEXED BY` (which is exactly what the
    /// first version of that test did).
    pub fn age_terminal_llm_attempt_payloads(
        &self,
        now: i64,
        retention_days: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        use crate::startup_indexes::PENDING_PAYLOAD_AGING;
        let cutoff = terminal_cutoff(now, retention_days);
        let late = now.saturating_sub(Self::LATE_VERDICT_RECOVERY_WINDOW_MS);
        let cancellation = now.saturating_sub(Self::PARENT_TERMINAL_RUN_CANCEL_WINDOW_MS);
        let candidates = self.with_read(|conn| {
            conn.prepare(&PENDING_PAYLOAD_AGING.sql(conn, TERMINAL_PAYLOAD_AGING_CANDIDATES_SQL)?)?
                .query_map(
                    params![cutoff, limit.max(1) as i64, late, cancellation,],
                    |row| row.get::<_, String>(0),
                )?
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        // Use the same eligibility predicate, but seek the chosen primary key
        // rather than scanning the aging index again for every writer recheck.
        let recheck = unpin_payload_aging_index(TERMINAL_PAYLOAD_AGING_CANDIDATES_SQL)
            .replace("WHERE (EXISTS", "WHERE a.attempt_id=?5 AND (EXISTS");
        let eligible = format!("SELECT EXISTS ({recheck})");
        self.write_retention_batches(&candidates, |tx, id| {
            if !tx.prepare_cached(&eligible)?.query_row(
                params![cutoff, 1, late, cancellation, id], |row| row.get::<_, bool>(0),
            )? {
                return Ok(0);
            }
            tx.execute("DELETE FROM llm_attempt_body WHERE attempt_id=?1", [id])?;
            tx.execute(
                "DELETE FROM llm_attempt_send_journal WHERE send_id=(SELECT send_id FROM llm_attempt WHERE attempt_id=?1)",
                [id],
            )?;
            tx.prepare_cached("UPDATE llm_attempt SET payload_aging_complete=1 WHERE attempt_id=?1")?
                .execute([id])?;
            Ok(1)
        })
    }

    /// Terminal task rows remain joinable for settlement and routing history, while
    /// launch-only prompt blobs can be removed once no retry can need their contents.
    pub fn age_terminal_manager_task_blobs(
        &self,
        now: i64,
        retention_days: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        let cutoff = terminal_cutoff(now, retention_days);
        let candidates = self.with_read(|conn| {
            conn.prepare(TERMINAL_TASK_BLOB_CANDIDATES_SQL)?
                .query_map(params![cutoff, limit.max(1) as i64], |row| {
                    row.get::<_, String>(0)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        })?;
        let recheck = TERMINAL_TASK_BLOB_CANDIDATES_SQL
            .replace(" INDEXED BY manager_task_blob_aging_idx", "")
            .replace(
                "WHERE task_state",
                "WHERE background_task_id=?3 AND task_state",
            );
        let update = format!(
            "UPDATE manager_task SET prompt=NULL, system_content=NULL,
             parent_tools_json=NULL, fallback_chain_json=NULL
             WHERE background_task_id=?3 AND EXISTS ({recheck})"
        );
        self.write_retention_batches(&candidates, |tx, id| {
            tx.prepare_cached(&update)?.execute(params![cutoff, 1, id])
        })
    }
}

#[cfg(test)]
mod payload_aging_tests;

#[cfg(test)]
mod attempt_prune_tests;

#[cfg(test)]
mod batch_tests;

#[cfg(test)]
mod run_scope_tests;

#[cfg(test)]
mod tests {
    use super::{prune_child_table_tx, report_retained_orphans, ORPHAN_DIAGNOSTICS};
    use rusqlite::Connection;

    use crate::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use crate::wake_delivery::CreateWakeFireInput;
    use crate::wake_policy::{UrgencyAction, WakeSourceKind};
    use crate::{dev_descriptor, open_migrated_for_tests};

    pub(super) fn capture_orphan_diagnostics(action: impl FnOnce()) -> Vec<String> {
        ORPHAN_DIAGNOSTICS.with(|messages| *messages.borrow_mut() = Some(Vec::new()));
        action();
        ORPHAN_DIAGNOSTICS.with(|messages| messages.borrow_mut().take().unwrap())
    }

    #[test]
    fn consult_evidence_candidate_proof_cost_scales_with_parents_not_children() {
        use super::{consult_evidence_candidates_sql, terminal_cutoff};
        use rusqlite::StatementStatus::VmStep;

        let scratch = crate::ScratchDir::new("consult-evidence-quiet");
        let store = open_migrated_for_tests(&dev_descriptor(
            "consult-evidence-quiet",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let now = 100 * 86_400_000;
        let steps = |start, end| {
            store.with_conn(|conn| {
            conn.execute(
                "WITH RECURSIVE n(i) AS (VALUES(?1) UNION ALL SELECT i+1 FROM n WHERE i<?2)
                 INSERT INTO consult_evidence (consult_id,unit_id,unit_seq,kind,unit_json,producer_key,source_fingerprint,created_at)
                 SELECT c.consult_id,'u'||n.i,n.i,'snippet','{}','p'||n.i,'f'||n.i,1 FROM consult c CROSS JOIN n",
                rusqlite::params![start, end],
            )?;
            let indexed = consult_evidence_candidates_sql();
            let sql = crate::startup_indexes::CONSULT_RETENTION_PROOF.sql(conn, &indexed)?;
            let mut query = conn.prepare(&sql)?;
            assert!(!query.exists(rusqlite::params![terminal_cutoff(now, 14), 128])?);
            Ok(query.get_status(VmStep))
        }).unwrap()
        };
        store.with_conn(|conn| conn.execute_batch(
            "INSERT INTO consult (consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
             VALUES ('live','verdict','test','/tmp','{}','{}','fanout',1,1,'/tmp','fixture-project',0),
                    ('recent','verdict','test','/tmp','{}','{}','done',1,8640000000,'/tmp','fixture-project',0);"
        )).unwrap();
        let small = steps(1, 2);
        let large = steps(3, 302);
        assert!(
            large - small < 600 * 8,
            "the 600 extra children should only cost a narrow index walk: {small} -> {large}"
        );
        assert_eq!(store.prune_consult_evidence(now, 14, 128).unwrap(), 0);
    }

    fn orphan_fixture() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE consult (consult_id TEXT PRIMARY KEY,phase TEXT,updated_at INTEGER);
             CREATE TABLE consult_terminal_tombstone (consult_id TEXT PRIMARY KEY,terminal_at INTEGER,terminal_reason TEXT);
             CREATE TABLE campaign (refired_from TEXT);
             CREATE TABLE synthesis_result (consult_id TEXT,created_at INTEGER);
             CREATE INDEX idx_synthesis_result_retention ON synthesis_result(created_at,consult_id);
             INSERT INTO synthesis_result VALUES ('orphan-a',1),('orphan-b',1);",
        )
        .unwrap();
        conn
    }

    fn prune_fixture(conn: &Connection, limit: usize) -> usize {
        let tx = conn.unchecked_transaction().unwrap();
        let deleted = prune_child_table_tx(
            &tx,
            "synthesis_result",
            "consult_id",
            "created_at",
            100 * 86_400_000,
            7,
            limit,
        )
        .unwrap();
        tx.commit().unwrap();
        deleted
    }

    #[test]
    fn retained_orphan_diagnostics_log_once_across_two_prune_passes() {
        let conn = orphan_fixture();
        let messages = capture_orphan_diagnostics(|| {
            assert_eq!(prune_fixture(&conn, 10), 0);
            assert_eq!(prune_fixture(&conn, 10), 0);
        });
        for identity in ["rowid=1 parent_id=orphan-a", "rowid=2 parent_id=orphan-b"] {
            assert_eq!(
                messages
                    .iter()
                    .filter(|message| message.contains("WARN:") && message.contains(identity))
                    .count(),
                1,
                "each retained orphan must be warned about only once: {messages:?}"
            );
        }
        let summaries: Vec<_> = messages
            .iter()
            .filter(|message| message.contains("retention_prune_retained"))
            .collect();
        assert_eq!(summaries.len(), 2);
        assert!(summaries[0].contains("sampled_count=2 sample_limit=10 cached=false"));
        assert!(summaries[1].contains("sampled_count=2 sample_limit=10 cached=true"));
        assert_eq!(
            conn.query_row("SELECT COUNT(*) FROM synthesis_result", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap(),
            2,
            "unproven rows must not be pruned"
        );
    }

    #[test]
    fn retained_orphan_diagnostics_skip_unchanged_scans_across_tables() {
        let conn = orphan_fixture();
        let scans = std::cell::Cell::new(0);
        let report = |table, limit| {
            let tx = conn.unchecked_transaction().unwrap();
            report_retained_orphans(&tx, table, limit, || {
                scans.set(scans.get() + 1);
                Ok(vec!["consult_id=orphan".to_owned()])
            })
            .unwrap();
            tx.commit().unwrap();
        };
        let messages = capture_orphan_diagnostics(|| {
            report("synthesis_result", 10);
            report("llm_attempt", 10);
            report("synthesis_result", 10);
            report("llm_attempt", 10);
            assert_eq!(
                scans.get(),
                2,
                "cache writes must not invalidate other tables"
            );
            report("synthesis_result", 20);
            assert_eq!(scans.get(), 3, "a larger sample must be rescanned");
            conn.execute("INSERT INTO synthesis_result VALUES ('orphan-c',1)", [])
                .unwrap();
            report("synthesis_result", 20);
            assert_eq!(
                scans.get(),
                4,
                "same-connection writes must invalidate the scan"
            );
        });
        assert_eq!(
            messages
                .iter()
                .filter(|message| message.contains("WARN:"))
                .count(),
            2,
            "refreshing samples must not repeat previously reported identities"
        );
    }

    #[test]
    fn retained_orphan_diagnostics_refresh_after_external_proof_and_new_orphan() {
        let root = crate::scratch_root().join(format!(
            "orphan-diagnostics-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let db = root.join("store.sqlite");
        let conn = orphan_fixture();
        conn.execute("VACUUM INTO ?1", [db.to_string_lossy().as_ref()])
            .unwrap();
        let conn = Connection::open(&db).unwrap();
        let writer = Connection::open(&db).unwrap();
        let messages = capture_orphan_diagnostics(|| {
            assert_eq!(prune_fixture(&conn, 10), 0);
            writer
                .execute_batch(
                    "INSERT INTO consult_terminal_tombstone VALUES ('orphan-a',1,'finished');
                     INSERT INTO synthesis_result VALUES ('orphan-c',1);",
                )
                .unwrap();
            assert_eq!(prune_fixture(&conn, 10), 1);
            assert_eq!(prune_fixture(&conn, 10), 0);
            assert_eq!(prune_fixture(&conn, 10), 0);
        });
        for identity in [
            "parent_id=orphan-a",
            "parent_id=orphan-b",
            "parent_id=orphan-c",
        ] {
            assert_eq!(
                messages
                    .iter()
                    .filter(|message| message.contains("WARN:") && message.contains(identity))
                    .count(),
                1
            );
        }
        assert_eq!(
            conn.query_row(
                "SELECT GROUP_CONCAT(consult_id,',') FROM synthesis_result ORDER BY rowid",
                [],
                |row| row.get::<_, String>(0)
            )
            .unwrap(),
            "orphan-b,orphan-c"
        );
        assert!(messages.last().unwrap().contains("cached=true"));
        drop(writer);
        drop(conn);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn retained_orphan_attempt_diagnostics_log_once_across_two_prune_passes() {
        let root = crate::scratch_root().join(format!(
            "orphan-attempt-diagnostics-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let db = root.join("store.sqlite");
        let store = open_migrated_for_tests(&dev_descriptor(
            "orphan-attempt-diagnostics",
            db.to_string_lossy(),
        ))
        .unwrap();
        // Create valid attempts first, then model a legacy writer removing their
        // parents without FK enforcement or terminal proof.
        let writer = Connection::open(&db).unwrap();
        writer.execute_batch("PRAGMA foreign_keys=OFF").unwrap();
        for consult in ["orphan-a", "orphan-b"] {
            writer.execute(
                "INSERT INTO consult
                 (consult_id,consult_kind,caller_kind,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional,caller_project_id_provisional_since)
                 VALUES (?1,'verdict','test','/tmp','{}','{}','failed',1,1,'/tmp','fixture-project',0,NULL)",
                [consult],
            ).unwrap();
        }
        for (attempt, consult) in [("a1", "orphan-a"), ("a2", "orphan-a"), ("b1", "orphan-b")] {
            writer.execute(
                "INSERT INTO llm_attempt (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at)
                 VALUES (?1,?2,'verdict','fanout',0,?1,1,0,'d',?1,?1,'replied',1,1)",
                rusqlite::params![attempt, consult],
            ).unwrap();
        }
        writer
            .execute_batch("DELETE FROM consult WHERE consult_id IN ('orphan-a','orphan-b')")
            .unwrap();
        let now = 100 * 86_400_000;
        let messages = capture_orphan_diagnostics(|| {
            assert_eq!(store.prune_raw_consult_attempts(now, 7, 10).unwrap(), 0);
            assert_eq!(store.prune_raw_consult_attempts(now + 1, 7, 10).unwrap(), 0);
        });
        for consult in ["orphan-a", "orphan-b"] {
            assert_eq!(
                messages
                    .iter()
                    .filter(|message| {
                        message.contains("WARN:")
                            && message.contains(&format!("consult_id={consult}"))
                    })
                    .count(),
                1,
                "each retained consult group must be warned about only once: {messages:?}"
            );
        }
        let summaries: Vec<_> = messages
            .iter()
            .filter(|message| message.contains("retention_prune_retained"))
            .collect();
        assert_eq!(
            summaries.len(),
            1,
            "raw-attempt diagnostics must be quiet inside the hourly interval: {messages:?}"
        );
        assert!(summaries[0].contains("sampled_count=2 sample_limit=10 cached=false"));
        assert_eq!(
            writer
                .query_row("SELECT COUNT(*) FROM llm_attempt", [], |row| row
                    .get::<_, i64>(0))
                .unwrap(),
            3
        );
        drop(writer);
        drop(store);
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn wake_history_prune_removes_old_deliveries_but_keeps_undelivered_and_young_fires() {
        const DAY_MS: i64 = 24 * 60 * 60 * 1_000;
        let root = crate::scratch_root().join(format!(
            "prefrontal-wake-retention-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let store = open_migrated_for_tests(&dev_descriptor(
            "wake-retention-test",
            root.join("core.sqlite").to_string_lossy(),
        ))
        .unwrap();
        let machine = store.ensure_local_machine_binding().unwrap();
        let agent_id = store
            .create_agent_row(&CreateAgentRow {
                name: "Retention Agent".to_owned(),
                tag: "retention-agent".to_owned(),
                role: AgentRole::Head,
                project_id: Some("retention-project".to_owned()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: r#"{"server":"server","session":"session","version":1}"#
                        .to_owned(),
                    epoch: 0,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
            .agent_id;
        let now = 100 * DAY_MS;
        let enqueue = |key: &str, created_at: i64| {
            store
                .seed_legacy_wake_for_test(&CreateWakeFireInput {
                    episode_key: None,
                    origin_flow_id: None,
                    origin_flow_version: None,
                    claimed_kind: None,
                    requested_action: None,
                    action_cap: None,
                    agent_id: agent_id.clone(),
                    source_kind: WakeSourceKind::ExternalEvent,
                    source_key: "retention-source".to_owned(),
                    input_key: key.to_owned(),
                    user_prose: "Retention event".to_owned(),
                    machine_value: serde_json::json!({"key": key}),
                    delivery_directory: Some("/tmp/project".to_owned()),
                    delivery_action: UrgencyAction::Piggyback,
                    due_at: created_at,
                    created_at,
                })
                .unwrap()
        };
        let old = enqueue("old-delivered", now - 31 * DAY_MS);
        let pending = enqueue("old-undelivered", now - 90 * DAY_MS);
        let young = enqueue("young-delivered", now - 29 * DAY_MS);
        store
            .stamp_legacy_wakes_for_test(
                std::slice::from_ref(&old.fire_id),
                "old-effect",
                &"a".repeat(64),
                now - 31 * DAY_MS,
            )
            .unwrap();
        store
            .stamp_legacy_wakes_for_test(
                std::slice::from_ref(&young.fire_id),
                "young-effect",
                &"b".repeat(64),
                now - 29 * DAY_MS,
            )
            .unwrap();

        assert_eq!(store.prune_wake_fire_history(now, 30, 20).unwrap(), 1);
        assert!(store
            .legacy_wake_by_input_for_test(
                &agent_id,
                WakeSourceKind::ExternalEvent,
                "old-delivered"
            )
            .unwrap()
            .is_none());
        assert_eq!(
            store
                .legacy_wake_by_input_for_test(
                    &agent_id,
                    WakeSourceKind::ExternalEvent,
                    "old-undelivered"
                )
                .unwrap()
                .unwrap()
                .fire_id,
            pending.fire_id,
            "undelivered obligations are never history"
        );
        assert!(store
            .legacy_wake_by_input_for_test(
                &agent_id,
                WakeSourceKind::ExternalEvent,
                "young-delivered"
            )
            .unwrap()
            .is_some());

        drop(store);
        let _ = std::fs::remove_dir_all(root);
    }

    /// A consult with more attempts than the row budget must still drain, and
    /// the groups behind oversized ones must still be reached. The skip that
    /// used to protect the budget left both stranded forever.
    #[test]
    fn oversized_attempt_groups_drain_and_do_not_starve_the_next_page() {
        use crate::{dev_descriptor, open_migrated_for_tests};
        use rusqlite::{params, Connection};
        let root = crate::scratch_root().join(format!(
            "r99-prune-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .subsec_nanos()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let db = root.join("store.sqlite");
        let store =
            open_migrated_for_tests(&dev_descriptor("r99-probe", db.to_string_lossy())).unwrap();
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch("BEGIN").unwrap();
        // Two oversized groups ahead of a one-row group in consult-id order.
        for (group, size) in [(0usize, 130usize), (1, 140), (2, 1)] {
            let id = format!("r99-{group:03}");
            conn.execute("INSERT INTO consult (consult_id, consult_kind, caller_kind, caller_directory, prompt_json, resolved_scope_json, phase, created_at, updated_at, caller_origin_dir, caller_project_id, caller_project_id_provisional, caller_project_id_provisional_since) VALUES (?1, 'verdict', 'test', '/tmp', '{}', '{}', 'done', 1, 1, '/tmp', 'fixture-project', 0, NULL)", params![id]).unwrap();
            for attempt in 0..size {
                let aid = format!("{id}-{attempt}");
                conn.execute("INSERT INTO llm_attempt (attempt_id,consult_id,consult_kind,phase,round,subject_key,attempt_n,phase_epoch,payload_digest,session_id,send_id,state,next_action_at,created_at) VALUES (?1,?2,'verdict','fanout',0,?1,1,0,'d',?1,?1,'replied',1,1)", params![aid,id]).unwrap();
            }
        }
        conn.execute_batch("COMMIT").unwrap();
        assert_eq!(store.backfill_terminal_consult_usage(3).unwrap(), 3);
        let now = 100 * 86_400_000i64;
        let remaining = |id: &str| -> i64 {
            conn.query_row(
                "SELECT count(*) FROM llm_attempt WHERE consult_id=?1",
                [id],
                |r| r.get(0),
            )
            .unwrap()
        };
        // Pass one takes the first oversized group whole and stops at the next.
        assert_eq!(store.prune_raw_consult_attempts(now, 7, 128).unwrap(), 130);
        assert_eq!(remaining("r99-000"), 0);
        assert_eq!(remaining("r99-001"), 140);
        // Pass two drains the second oversized group; pass three reaches the tail.
        assert_eq!(store.prune_raw_consult_attempts(now, 7, 128).unwrap(), 140);
        assert_eq!(store.prune_raw_consult_attempts(now, 7, 128).unwrap(), 1);
        assert_eq!(remaining("r99-002"), 0);
        assert_eq!(store.prune_raw_consult_attempts(now, 7, 128).unwrap(), 0);
        drop(conn);
        drop(store);
        let _ = std::fs::remove_dir_all(root);
    }
}

#[cfg(test)]
mod writer_scan_tests {
    use super::*;

    #[test]
    fn recovery_and_retention_queries_use_narrow_indexes_without_statistics() {
        let dir = crate::ScratchDir::new("writer-scan-plans");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "writer-scan-plans",
            dir.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .with_read(|conn| {
                let plan = |sql: &str| -> rusqlite::Result<Vec<String>> {
                    conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?
                        .query_map([], |row| row.get(3))?
                        .collect()
                };
                for (query, index) in [
                    (
                        crate::consult::unreported_route_outcomes_sql().as_str(),
                        "llm_attempt_route_outcome_idx",
                    ),
                    (
                        TERMINAL_TASK_BLOB_CANDIDATES_SQL,
                        "manager_task_blob_aging_idx",
                    ),
                ] {
                    let sql = query.replace("?1", "100").replace("?2", "128");
                    let details = plan(&sql)?;
                    assert!(details.iter().any(|d| d.contains(index)), "{details:?}");
                    assert!(
                        !details.iter().any(|d| d.contains("TEMP B-TREE")),
                        "{details:?}"
                    );
                    let unpinned = sql.replace(&format!(" INDEXED BY {index}"), "");
                    assert_ne!(unpinned, sql, "the production query must pin its index");
                }
                for (table, parent) in [
                    ("synthesis_result", "consult_id"),
                    ("evidence_staging", "consult_id"),
                    ("member_verdict", "consult_id"),
                    ("spec_round", "campaign_id"),
                ] {
                    let (warning, select) = child_retention_queries(table, parent, "created_at");
                    for query in [warning, select] {
                        let details = plan(
                            &query
                                .replace("?1", "100")
                                .replace("?2", "100")
                                .replace("?3", "128"),
                        )?;
                        assert!(
                            details
                                .iter()
                                .any(|d| d
                                    .contains(&format!("COVERING INDEX idx_{table}_retention"))),
                            "{table}: {details:?}"
                        );
                        eprintln!("retention reader plan table={table}: {details:?}");
                    }
                    let details = plan(
                        &child_retention_delete(table, parent, "created_at")
                            .replace("?1", "100")
                            .replace("?2", "100")
                            .replace("?3", "1"),
                    )?;
                    assert!(
                        details
                            .iter()
                            .any(|d| d.contains("SEARCH x USING INTEGER PRIMARY KEY (rowid=?)")),
                        "{table}: {details:?}"
                    );
                    assert!(
                        !details
                            .iter()
                            .any(|d| d.contains("SCAN x") || d.contains("TEMP B-TREE")),
                        "{table}: {details:?}"
                    );
                    eprintln!("retention writer plan table={table}: {details:?}");
                }
                Ok(())
            })
            .unwrap();
    }

    fn seed_wake_plan(conn: &rusqlite::Connection, id: &str, created_at: i64, committed: bool) {
        let expires_at = created_at + 86_400_000;
        if committed {
            conn.execute(
                "INSERT INTO wake_pending_plan(plan_id, plan_json, created_by, created_at, expires_at, committed_at, committed_policy_id) VALUES (?1, '{}', 'test', ?2, ?3, ?2, 'wp_policy')",
                rusqlite::params![id, created_at, expires_at],
            )
        } else {
            conn.execute(
                "INSERT INTO wake_pending_plan(plan_id, plan_json, created_by, created_at, expires_at) VALUES (?1, '{}', 'test', ?2, ?3)",
                rusqlite::params![id, created_at, expires_at],
            )
        }
        .unwrap();
    }

    fn seed_reader_lease(
        conn: &rusqlite::Connection,
        agent: &str,
        ended_at: Option<i64>,
        expires_at: i64,
        cleanup_pending: bool,
    ) -> i64 {
        conn.execute(
            "INSERT INTO head_reader_lease(agent_id, reader_module, app_route, granted_at, expires_at, ended_at, end_reason, runner_module, native_session, residence_epoch, runner_cleanup_pending) VALUES (?1, 'reader', 'phone', 100, ?2, ?3, CASE WHEN ?3 IS NULL THEN NULL ELSE 'ended' END, 'runner', 'session', 1, ?4)",
            rusqlite::params![agent, expires_at, ended_at, cleanup_pending],
        )
        .unwrap();
        conn.last_insert_rowid()
    }

    fn plan_ids(store: &AlfonsoCoreStore) -> Vec<String> {
        store
            .with_read(|conn| {
                conn.prepare("SELECT plan_id FROM wake_pending_plan ORDER BY plan_id")
                    .unwrap()
                    .query_map([], |row| row.get(0))
                    .unwrap()
                    .collect::<Result<Vec<String>, _>>()
            })
            .unwrap()
    }

    fn lease_ids(store: &AlfonsoCoreStore) -> Vec<i64> {
        store
            .with_read(|conn| {
                conn.prepare("SELECT lease_id FROM head_reader_lease ORDER BY lease_id")
                    .unwrap()
                    .query_map([], |row| row.get(0))
                    .unwrap()
                    .collect::<Result<Vec<i64>, _>>()
            })
            .unwrap()
    }

    #[test]
    fn expired_wake_plans_prune_after_grace_and_keep_due_rows() {
        let scratch = crate::ScratchDir::new("wake-plan-prune");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "wake-plan-prune",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let day_ms = 24 * 60 * 60 * 1_000;
        let now = 30 * day_ms;
        let old = now - 8 * day_ms - 86_400_000;
        store
            .with_conn(|conn| {
                // Expired beyond the grace: one never committed, one committed.
                // A committed receipt is only useful while the plan can still
                // commit, so expiry decides for both.
                seed_wake_plan(conn, "wp_0000000000000001", old, false);
                seed_wake_plan(conn, "wp_0000000000000002", old, true);
                // Expired within the grace and not yet expired: both stay.
                seed_wake_plan(
                    conn,
                    "wp_0000000000000003",
                    now - 86_400_000 - day_ms,
                    false,
                );
                seed_wake_plan(conn, "wp_0000000000000004", now, false);
                Ok(())
            })
            .unwrap();
        assert_eq!(store.prune_expired_wake_pending_plans(now, 128).unwrap(), 2);
        assert_eq!(
            plan_ids(&store),
            vec![
                "wp_0000000000000003".to_string(),
                "wp_0000000000000004".to_string()
            ]
        );
        // A second pass finds nothing to delete.
        assert_eq!(store.prune_expired_wake_pending_plans(now, 128).unwrap(), 0);
    }

    #[test]
    fn expired_wake_plan_prune_respects_its_limit() {
        let scratch = crate::ScratchDir::new("wake-plan-prune-limit");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "wake-plan-prune-limit",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let day_ms = 24 * 60 * 60 * 1_000;
        let now = 30 * day_ms;
        let old = now - 8 * day_ms - 86_400_000;
        store
            .with_conn(|conn| {
                for id in 1..=3 {
                    seed_wake_plan(conn, &format!("wp_{id:016x}"), old, false);
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(store.prune_expired_wake_pending_plans(now, 2).unwrap(), 2);
        assert_eq!(plan_ids(&store).len(), 1);
        assert_eq!(store.prune_expired_wake_pending_plans(now, 2).unwrap(), 1);
        assert!(plan_ids(&store).is_empty());
    }

    #[test]
    fn ended_reader_leases_prune_after_grace_and_keep_live_rows() {
        let scratch = crate::ScratchDir::new("reader-lease-prune");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "reader-lease-prune",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let day_ms = 24 * 60 * 60 * 1_000;
        let now = 30 * day_ms;
        let (unconfirmed, ended_recently, live, live_expired) = store
            .with_conn(|conn| {
                let unconfirmed =
                    seed_reader_lease(conn, "agent_unconfirmed", Some(now - 9 * day_ms), now, true);
                seed_reader_lease(conn, "agent_old", Some(now - 8 * day_ms), now, false);
                let ended_recently =
                    seed_reader_lease(conn, "agent_recent", Some(now - day_ms), now, false);
                let live = seed_reader_lease(conn, "agent_live", None, now + day_ms, false);
                // Past expiry but never closed: the grant path still owns it.
                let live_expired =
                    seed_reader_lease(conn, "agent_expired", None, now - day_ms, false);
                Ok((unconfirmed, ended_recently, live, live_expired))
            })
            .unwrap();
        assert_eq!(store.prune_ended_head_reader_leases(now, 1).unwrap(), 1);
        assert_eq!(
            lease_ids(&store),
            vec![unconfirmed, ended_recently, live, live_expired]
        );
        assert_eq!(store.prune_ended_head_reader_leases(now, 128).unwrap(), 0);
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE head_reader_lease SET runner_cleanup_pending=0 WHERE lease_id=?1",
                    [unconfirmed],
                )
            })
            .unwrap();
        assert_eq!(store.prune_ended_head_reader_leases(now, 128).unwrap(), 1);
        assert_eq!(lease_ids(&store), vec![ended_recently, live, live_expired]);
    }

    #[test]
    fn ended_reader_lease_prune_respects_its_limit() {
        let scratch = crate::ScratchDir::new("reader-lease-prune-limit");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "reader-lease-prune-limit",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        let day_ms = 24 * 60 * 60 * 1_000;
        let now = 30 * day_ms;
        store
            .with_conn(|conn| {
                for (n, agent) in ["agent_a", "agent_b", "agent_c"].iter().enumerate() {
                    seed_reader_lease(conn, agent, Some(now - 8 * day_ms - n as i64), now, false);
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(store.prune_ended_head_reader_leases(now, 2).unwrap(), 2);
        assert_eq!(lease_ids(&store).len(), 1);
        assert_eq!(store.prune_ended_head_reader_leases(now, 2).unwrap(), 1);
        assert!(lease_ids(&store).is_empty());
    }
}
