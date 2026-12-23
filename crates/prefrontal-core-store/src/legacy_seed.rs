//! Seed rows that earlier releases could write so tests can exercise their readers.

use crate::{session_scope::SessionScopeRow, AlfonsoCoreStore, CoreStoreError};
use rusqlite::params;

impl AlfonsoCoreStore {
    /// Stage the name written by the retired onboarding flow.
    pub fn seed_legacy_onboarding_name(&self, name: &str) -> Result<(), CoreStoreError> {
        let captured = serde_json::json!({"user_name": name}).to_string();
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO init_state
                    (profile_id, scope, project_key, state, captured_json, created_at, updated_at)
                 VALUES ('default', 'global', '', 'done', ?1, 1, 1)",
                [captured],
            )?;
            Ok(())
        })
    }

    /// Stage a historical pending registration, including its durable epoch floor.
    pub fn seed_legacy_head_scope_registration(
        &self,
        row: &SessionScopeRow,
        scope_epoch: u64,
        hash: Option<&str>,
        replace_live: bool,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let epoch = crate::sql_int::bind(scope_epoch)?;
            let staged = tx.execute(
                "INSERT OR IGNORE INTO head_scope_registration(scope_ref,previous_epoch,scope_epoch,bound_session,bind_proof_sha256,replace_live)
                 SELECT scope_ref,scope_epoch,?2,bound_session,?3,?6 FROM session_scope
                  WHERE scope_ref=?1 AND scope_epoch=?4 AND bound_session=?5 AND kind='head' AND removed_at IS NULL
                    AND ?2 > MAX(scope_epoch, epoch_floor)",
                params![row.scope_ref, epoch, hash, crate::sql_int::bind(row.scope_epoch)?, row.bound_session, replace_live],
            )? == 1;
            if staged {
                tx.execute(
                    "UPDATE session_scope SET epoch_floor=?2 WHERE scope_ref=?1",
                    params![row.scope_ref, epoch],
                )?;
            }
            tx.commit()?;
            Ok(staged)
        })
    }

    /// Earlier Pi delivery code stamped the generation on both retained payload copies.
    pub fn seed_legacy_pi_delivery_generation(
        &self,
        effect_id: &str,
        generation: u64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "UPDATE effect_intent
                    SET payload_json=json_set(payload_json,'$.plugin_delivery_generation',json(?2)),
                        body_stub_json=json_set(body_stub_json,'$.plugin_delivery_generation',json(?2))
                  WHERE effect_id=?1 RETURNING 1",
                params![effect_id, generation.to_string()],
                |_| Ok(()),
            )
        })
    }

    /// Earlier Pi delivery code left a terminal intent when the host refused a busy ask answer.
    pub fn seed_legacy_busy_ask_answer_intent(
        &self,
        effect_id: &str,
        session: &str,
        settled_at: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,
                   intent_epoch,transport,payload_json,status,error_code,error_json,created_at,settled_at)
                 VALUES(?1,'prompt_session',?2,'pi-plugin:' || ?2,0,'live_server','{}',
                   'terminal','refused_precondition','{\"reason\":\"not_idle\"}',?3,?3)",
                params![effect_id, session, settled_at],
            )?;
            Ok(())
        })
    }

    /// Earlier Pi delivery code stored its first refused attempt as pending an idle turn.
    #[cfg(test)]
    pub(crate) fn seed_legacy_pi_busy_retry(
        &self,
        effect_id: &str,
        retry_at: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "UPDATE effect_intent SET next_reconcile_at=?2,
                    error_code='refused_precondition', error_json='{\"reason\":\"not_idle\"}',
                    payload_json=json_set(payload_json, '$.plugin_delivery_attempt', 1,
                        '$.plugin_wait_for_idle', json('true'),
                        '$.plugin_reasonless_refusal_retried', json('false'))
                  WHERE effect_id=?1 RETURNING 1",
                params![effect_id, retry_at],
                |_| Ok(()),
            )
        })
    }

    /// Earlier Pi delivery code stamped the last time the host reported a queued intent.
    pub fn seed_legacy_host_queued_intent(
        &self,
        effect_id: &str,
        queued_at: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "UPDATE effect_intent SET host_queued_at=?2 WHERE effect_id=?1 RETURNING 1",
                params![effect_id, queued_at],
                |_| Ok(()),
            )
        })
    }

    /// Earlier host delivery code retained the original request for retries.
    #[cfg(test)]
    pub(crate) fn seed_legacy_host_request_snapshot(
        &self,
        effect_id: &str,
        request_json: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.query_row(
                "UPDATE effect_intent SET host_effect_params_json=?2 WHERE effect_id=?1 RETURNING 1",
                params![effect_id, request_json],
                |_| Ok(()),
            )
        })
    }
}
