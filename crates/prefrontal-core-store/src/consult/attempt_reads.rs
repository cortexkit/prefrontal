use super::{
    err, row_to_attempt, row_to_attempt_lean, AlfonsoCoreStore, ConsultStoreResult,
    LlmAttemptRecord, SELECT_ATTEMPT, SELECT_ATTEMPT_LEAN,
};
use rusqlite::{Connection, OptionalExtension, Statement};

const BODY_SQL: &str = "(SELECT b.send_payload_json FROM llm_attempt_body b WHERE b.attempt_id=llm_attempt.attempt_id)";

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static ATTEMPT_BODY_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(super) fn prepare_full_attempt(
    conn: &Connection,
    sql: String,
) -> rusqlite::Result<Statement<'_>> {
    #[cfg(any(test, feature = "test-support"))]
    ATTEMPT_BODY_READS.with(|count| count.set(count.get() + 1));
    conn.prepare(&sql)
}

pub(crate) fn get_attempt_conn(
    conn: &Connection,
    attempt_id: &str,
) -> rusqlite::Result<Option<LlmAttemptRecord>> {
    prepare_full_attempt(conn, format!("{SELECT_ATTEMPT} WHERE attempt_id=?1"))?
        .query_row([attempt_id], row_to_attempt)
        .optional()
}

pub(super) fn lean(
    conn: &Connection,
    attempt_id: &str,
) -> rusqlite::Result<Option<LlmAttemptRecord>> {
    conn.prepare_cached(&format!("{SELECT_ATTEMPT_LEAN} WHERE attempt_id=?1"))?
        .query_row([attempt_id], row_to_attempt_lean)
        .optional()
}

impl AlfonsoCoreStore {
    #[cfg(any(test, feature = "test-support"))]
    pub fn attempt_body_reads_for_test() -> usize {
        ATTEMPT_BODY_READS.with(std::cell::Cell::get)
    }

    /// Read attempt state and attribution without visiting the frozen send body.
    pub fn get_llm_attempt_lean(
        &self,
        attempt_id: &str,
    ) -> ConsultStoreResult<Option<LlmAttemptRecord>> {
        self.with_read(|conn| lean(conn, attempt_id)).map_err(err)
    }
}

pub(super) fn payload(
    store: &AlfonsoCoreStore,
    attempt_id: &str,
) -> ConsultStoreResult<Option<String>> {
    store
        .with_read(|conn| {
            prepare_full_attempt(
                conn,
                format!("SELECT {BODY_SQL} FROM llm_attempt WHERE attempt_id=?1"),
            )?
            .query_row([attempt_id], |row| row.get(0))
            .optional()
            .map(Option::flatten)
        })
        .map_err(err)
}

pub(super) fn is_sent(store: &AlfonsoCoreStore, attempt_id: &str) -> ConsultStoreResult<bool> {
    store
        .with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM llm_attempt WHERE attempt_id=?1 AND state='sent')",
                [attempt_id],
                |row| row.get(0),
            )
        })
        .map_err(err)
}
