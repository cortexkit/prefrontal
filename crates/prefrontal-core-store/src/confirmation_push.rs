use rusqlite::{params, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

pub const CONFIRMATION_PUSH_LIFETIME_MS: i64 = 5 * 60_000;
const RETENTION_MS: i64 = 24 * 60 * 60_000;

pub struct ConfirmationPush {
    pub expires_at_ms: i64,
    pub waiting_json: Option<String>,
    pub waiting_outcome: String,
    pub next_attempt_ms: i64,
    pub ended_event_ms: Option<i64>,
    pub ended_outcome: Option<String>,
}

impl AlfonsoCoreStore {
    pub fn confirmation_push(
        &self,
        device: &str,
        request_ref: &str,
    ) -> Result<Option<ConfirmationPush>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT expires_at_ms, waiting_json, waiting_outcome, next_attempt_ms, ended_event_ms, ended_outcome
                 FROM confirmation_push WHERE device=?1 AND request_ref=?2",
                params![device, request_ref],
                |row| {
                    Ok(ConfirmationPush {
                        expires_at_ms: row.get(0)?,
                        waiting_json: row.get(1)?,
                        waiting_outcome: row.get(2)?,
                        next_attempt_ms: row.get(3)?,
                        ended_event_ms: row.get(4)?,
                        ended_outcome: row.get(5)?,
                    })
                },
            )
            .optional()
        })
    }

    pub fn queue_confirmation_push(
        &self,
        device: &str,
        request_ref: &str,
        expires_at_ms: i64,
        waiting_json: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "INSERT INTO confirmation_push
                    (device, request_ref, expires_at_ms, waiting_json, waiting_outcome, next_attempt_ms)
                 VALUES (?1, ?2, ?3, ?4, 'retry_scheduled', ?5)
                 ON CONFLICT(device, request_ref) DO NOTHING",
                params![device, request_ref, expires_at_ms, waiting_json, now],
            )? == 1)
        })
    }

    /// Record the end before waiting for a sealing or submit task to finish.
    /// If no alert was recorded, keep a tombstone through the latest possible expiry.
    pub fn end_confirmation_push(
        &self,
        device: &str,
        request_ref: &str,
        event_ms: i64,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "INSERT INTO confirmation_push
                    (device, request_ref, expires_at_ms, waiting_outcome, next_attempt_ms, ended_event_ms)
                 VALUES (?1, ?2, ?3, 'not_sent', ?4, ?5)
                 ON CONFLICT(device, request_ref) DO UPDATE SET ended_event_ms=excluded.ended_event_ms
                 WHERE ended_event_ms IS NULL",
                params![device, request_ref, now.saturating_add(CONFIRMATION_PUSH_LIFETIME_MS), now, event_ms],
            )? == 1)
        })
    }

    /// Reserve the submit durably. A restart cannot tell if an interrupted
    /// call reached the push service, so an unfinished reservation is not retried.
    pub fn claim_confirmation_submit(
        &self,
        device: &str,
        request_ref: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE confirmation_push SET waiting_outcome='submit_indeterminate'
                 WHERE device=?1 AND request_ref=?2 AND waiting_outcome='retry_scheduled'
                   AND ended_event_ms IS NULL AND expires_at_ms>?3",
                params![device, request_ref, now],
            )? == 1)
        })
    }

    pub fn finish_confirmation_attempt(
        &self,
        device: &str,
        request_ref: &str,
        outcome: &str,
        next_attempt_ms: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE confirmation_push SET waiting_outcome=?3, next_attempt_ms=?4
                 WHERE device=?1 AND request_ref=?2",
                params![device, request_ref, outcome, next_attempt_ms],
            )?;
            Ok(())
        })
    }

    pub fn set_confirmation_end_outcome(
        &self,
        device: &str,
        request_ref: &str,
        outcome: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE confirmation_push SET ended_outcome=?3
                 WHERE device=?1 AND request_ref=?2 AND ended_event_ms IS NOT NULL",
                params![device, request_ref, outcome],
            )?;
            Ok(())
        })
    }

    pub fn due_confirmation_pushes(
        &self,
        now: i64,
        limit: i64,
    ) -> Result<Vec<(String, String)>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(
                "SELECT device, request_ref FROM (
                   SELECT device, request_ref, next_attempt_ms FROM confirmation_push
                   WHERE waiting_outcome='retry_scheduled' AND ended_event_ms IS NULL
                     AND next_attempt_ms<=?1 AND expires_at_ms>?1
                   UNION ALL
                   SELECT device, request_ref, next_attempt_ms FROM confirmation_push
                   WHERE expires_at_ms>?1 AND ended_event_ms IS NOT NULL AND ended_outcome IS NULL
                     AND waiting_outcome IN ('sent','submit_indeterminate')
                 )
                 ORDER BY next_attempt_ms LIMIT ?2",
            )?
            .query_map(params![now, limit], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
    }

    pub fn prune_confirmation_pushes(&self, now: i64) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "DELETE FROM confirmation_push WHERE expires_at_ms<=?1",
                [now.saturating_sub(RETENTION_MS)],
            )?;
            Ok(())
        })
    }
}
