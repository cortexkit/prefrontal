//! AFT command stops reuse the effect log, including its durable due queue.
//! They have no give-up deadline: only AFT can confirm that commands stopped.

use crate::inbox::CoreNotice;
use crate::{effects::row_to_intent, AlfonsoCoreStore};
use prefrontal_core::effects::types::EffectIntent;
use rusqlite::{params, OptionalExtension};

impl AlfonsoCoreStore {
    pub fn scope_kill_failed(&self, task_id: &str) -> Result<bool, String> {
        self.scope_kill_failure_provider(task_id)
            .map(|provider| provider.is_some())
    }

    pub fn scope_kill_failure_provider(&self, task_id: &str) -> Result<Option<String>, String> {
        self.with_conn(|conn| conn.query_row(
            "SELECT json_extract(payload_json,'$.provider') FROM effect_intent WHERE task_id=?1 AND effect_type='kill_worker_scope' AND status='terminal' ORDER BY effect_id LIMIT 1",
            [task_id], |row| row.get(0),
        ).optional()).map_err(|e| e.to_string())
    }
    pub fn pending_scope_kills(&self, task_id: &str) -> Result<Vec<EffectIntent>, String> {
        self.with_conn(|conn| {
            let mut stmt = conn.prepare("SELECT * FROM effect_intent WHERE task_id=?1 AND effect_type='kill_worker_scope' AND status IN ('sent_pending','outcome_unknown') ORDER BY created_at")?;
            let rows = stmt.query_map([task_id], row_to_intent)?.collect();
            rows
        }).map_err(|e| e.to_string())
    }

    pub fn defer_scope_kill(
        &self,
        effect_id: &str,
        payload: &str,
        next_at: i64,
        error: &str,
        now: i64,
    ) -> Result<(), String> {
        self.with_conn(|conn| conn.execute(
            "UPDATE effect_intent SET payload_json=?2, next_reconcile_at=?3, reconcile_attempts=reconcile_attempts+1,
                error_code='scope_stop_pending', error_json=?4
             WHERE effect_id=?1 AND effect_type='kill_worker_scope' AND settled_at IS NULL",
            params![effect_id, payload, next_at.max(now), error],
        )).map(|_| ()).map_err(|e| e.to_string())
    }

    /// The warning and its marker commit together, so a restart cannot mint it twice.
    pub fn record_scope_kill_notice(
        &self,
        effect_id: &str,
        payload: &str,
        notice: Option<(&str, &CoreNotice)>,
        now: i64,
    ) -> Result<(), String> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let changed = tx.execute("UPDATE effect_intent SET payload_json=?2 WHERE effect_id=?1 AND effect_type='kill_worker_scope' AND settled_at IS NULL", params![effect_id, payload])?;
            if changed > 0 {
                if let Some((parent, notice)) = notice {
                    let task: Option<String> = tx.query_row("SELECT task_id FROM effect_intent WHERE effect_id=?1", [effect_id], |row| row.get(0))?;
                    crate::inbox::insert_for_session_tx(&tx, task.as_deref(), parent, notice, now)?;
                }
            }
            tx.commit()
        }).map_err(|e| e.to_string())
    }
}
