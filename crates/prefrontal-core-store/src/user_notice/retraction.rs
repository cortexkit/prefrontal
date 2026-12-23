use std::collections::BTreeSet;

use rusqlite::{params, Connection, Transaction, TransactionBehavior};

use super::{send, UserNoticeSender};
use crate::{AlfonsoCoreStore, CoreStoreError};

pub struct SayRetraction {
    pub agent_id: String,
    pub key: String,
    pub client_id: String,
    pub event_at_ms: i64,
    pub due_at_ms: i64,
    /// Receipt keys for the individual phone routes that explicitly failed.
    pub only_devices: Option<BTreeSet<String>>,
    /// How many times this retraction was rescheduled after a temporary
    /// failure; the next retry waits `push_retry_backoff_ms(attempts + 1)`.
    pub attempts: i64,
}

pub(super) fn supersede(conn: &Connection, agent_id: &str, key: &str) -> rusqlite::Result<()> {
    conn.execute(
        "DELETE FROM say_retraction WHERE agent_id=?1 AND condition_key=?2",
        params![agent_id, key],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    pub fn resolve_say_notice(
        &self,
        agent_id: &str,
        key: &str,
        client_id: &str,
        resolution: &str,
        now: i64,
        due_at_ms: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = Transaction::new_unchecked(conn, TransactionBehavior::Immediate)?;
            let sender = UserNoticeSender {
                kind: "agent",
                id: agent_id,
                subject_agent_id: Some(agent_id),
            };
            send::resolve_conn(&tx, &sender, Some(key), None, Some(resolution), || now)?;
            tx.execute(
                "INSERT INTO say_retraction(agent_id,condition_key,client_id,event_at_ms,due_at_ms)
                 VALUES (?1,?2,?3,?4,?5)
                 ON CONFLICT(agent_id,condition_key) DO UPDATE SET client_id=excluded.client_id,
                 event_at_ms=excluded.event_at_ms, due_at_ms=excluded.due_at_ms, only_devices_json=NULL,
                 attempts=0
                 WHERE say_retraction.client_id<>excluded.client_id",
                params![agent_id, key, client_id, now, due_at_ms],
            )?;
            tx.commit()
        })
    }

    pub fn due_say_retractions(
        &self,
        now: i64,
        limit: u32,
    ) -> Result<Vec<SayRetraction>, CoreStoreError> {
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT agent_id,condition_key,client_id,event_at_ms,due_at_ms,only_devices_json,attempts
                 FROM say_retraction WHERE due_at_ms<=?1 ORDER BY due_at_ms LIMIT +?2",
            )?;
            let rows = query.query_map(params![now, limit], |row| {
                let only_devices = row
                    .get::<_, Option<String>>(5)?
                    .map(|json| {
                        serde_json::from_str(&json).map_err(|error| {
                            rusqlite::Error::FromSqlConversionFailure(
                                5,
                                rusqlite::types::Type::Text,
                                Box::new(error),
                            )
                        })
                    })
                    .transpose()?;
                Ok(SayRetraction {
                    agent_id: row.get(0)?,
                    key: row.get(1)?,
                    client_id: row.get(2)?,
                    event_at_ms: row.get(3)?,
                    due_at_ms: row.get(4)?,
                    only_devices,
                    attempts: row.get(6)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn say_retraction_is_current(&self, job: &SayRetraction) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM say_retraction WHERE agent_id=?1 AND condition_key=?2 AND client_id=?3 AND due_at_ms=?4)",
            params![job.agent_id, job.key, job.client_id, job.due_at_ms],
            |row| row.get(0),
        ))
    }

    /// Delete the job if it is still the one stored. Whether it was.
    pub fn finish_say_retraction(&self, job: &SayRetraction) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "DELETE FROM say_retraction WHERE agent_id=?1 AND condition_key=?2 AND client_id=?3 AND due_at_ms=?4",
                params![job.agent_id, job.key, job.client_id, job.due_at_ms],
            )? > 0)
        })
    }

    /// Move the job to `due_at_ms` after a temporary failure, counting the
    /// attempt, if it is still the one stored.
    pub fn retry_say_retraction(
        &self,
        job: &SayRetraction,
        due_at_ms: i64,
        only_devices: Option<&BTreeSet<String>>,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let devices = only_devices
                .map(serde_json::to_string)
                .transpose()
                .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
            conn.execute(
                "UPDATE say_retraction SET due_at_ms=?5, only_devices_json=?6, attempts=attempts+1
                 WHERE agent_id=?1 AND condition_key=?2 AND client_id=?3 AND due_at_ms=?4",
                params![
                    job.agent_id,
                    job.key,
                    job.client_id,
                    job.due_at_ms,
                    due_at_ms,
                    devices
                ],
            )?;
            Ok(())
        })
    }
}
