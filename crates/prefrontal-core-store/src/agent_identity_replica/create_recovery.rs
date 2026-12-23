use super::invalid;
use crate::{AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, OptionalExtension};
use serde_json::Value;

pub struct DueIdentityCreate {
    pub request_key: String,
    pub agent_id: String,
    pub is_head: bool,
    pub live: bool,
}

impl AlfonsoCoreStore {
    /// Only committed, replica-ready creates can use a place in the recovery batch.
    pub fn due_agent_identity_creates(
        &self,
        now: i64,
        limit: u32,
    ) -> Result<Vec<DueIdentityCreate>, CoreStoreError> {
        self.with_read(|c| {
            let mut query = c.prepare_cached(
                "SELECT k.request_key,r.agent_id,
                   coalesce(json_extract(r.frozen_body_json,'$.role')='head',0),
                   EXISTS(SELECT 1 FROM agent_identity_replica_agent a
                     WHERE a.agent_id=r.agent_id AND a.terminal_reason IS NULL)
                 FROM agent_identity_create_continuation k
                 JOIN agent_identity_relay r USING(request_key)
                 JOIN agent_identity_replica_state s ON s.singleton=1
                 WHERE k.state='pending' AND k.recovery_at_ms<=?1
                   AND r.outcome_kind='success' AND r.agent_id IS NOT NULL
                   AND r.incarnation IS NOT NULL AND r.generation IS NOT NULL
                   AND s.incarnation IS NOT NULL
                   AND (r.incarnation<>s.incarnation OR r.generation<=s.applied_generation)
                 ORDER BY k.recovery_at_ms,k.request_key LIMIT ?2",
            )?;
            let rows = query.query_map(params![now, limit], |row| {
                Ok(DueIdentityCreate {
                    request_key: row.get(0)?,
                    agent_id: row.get(1)?,
                    is_head: row.get(2)?,
                    live: row.get(3)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn defer_agent_identity_create_recovery(
        &self,
        key: &str,
        now: i64,
        initial_delay_ms: i64,
        max_delay_ms: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "UPDATE agent_identity_create_continuation
                 SET recovery_delay_ms=max(?3,min(?4,recovery_delay_ms*2)),
                     recovery_at_ms=?2+max(?3,min(?4,recovery_delay_ms*2))
                 WHERE request_key=?1 AND state='pending'",
                params![key, now, initial_delay_ms, max_delay_ms],
            )?;
            Ok(())
        })
    }

    /// Close only the local continuation; the successful upstream receipt must
    /// stay intact so a retry cannot send another identity write.
    pub fn settle_agent_identity_create_refusal(
        &self,
        key: &str,
        bound_elsewhere: bool,
        refusal: &Value,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let state = if bound_elsewhere {
            "bound_elsewhere"
        } else {
            "closed"
        };
        self.with_conn(|c| {
            let tx = c.unchecked_transaction()?;
            let settled = tx.execute(
                "UPDATE agent_identity_create_continuation
                 SET state=?2,refusal_json=?3,completed_at_ms=?4
                 WHERE request_key=?1 AND state='pending'",
                params![key, state, refusal.to_string(), now],
            )?;
            if settled == 1 {
                tx.execute(
                    "UPDATE agent_identity_relay SET completed_at_ms=?2 WHERE request_key=?1",
                    params![key, now],
                )?;
            }
            tx.commit()
        })
    }

    pub fn agent_identity_create_refusal(
        &self,
        key: &str,
    ) -> Result<Option<Value>, CoreStoreError> {
        self.with_read(|c| {
            let receipt: Option<String> = c
                .query_row(
                    "SELECT refusal_json FROM agent_identity_create_continuation
                 WHERE request_key=?1 AND refusal_json IS NOT NULL",
                    [key],
                    |row| row.get(0),
                )
                .optional()?;
            receipt
                .map(|json| {
                    serde_json::from_str(&json).map_err(|_| invalid("invalid local create refusal"))
                })
                .transpose()
        })
    }
}

#[cfg(test)]
mod tests {}
