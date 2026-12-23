use serde_json::Value;

use super::super::error;
use crate::{runner_head::RunnerHeadBinding, AlfonsoCoreStore, CoreStoreError};

impl AlfonsoCoreStore {
    /// Seed a binding as an older binary would have left it, before conversion.
    pub fn seed_runner_head_conversion_fixture(
        &self,
        binding: &RunnerHeadBinding,
        document: &Value,
        generation: i64,
    ) -> Result<(), CoreStoreError> {
        self.seed_raw_runner_head_conversion_fixture(binding, &document.to_string(), generation)
    }

    pub fn seed_raw_runner_head_conversion_fixture(
        &self,
        binding: &RunnerHeadBinding,
        document: &str,
        generation: i64,
    ) -> Result<(), CoreStoreError> {
        self.record_runner_head_plan_mode_inner(binding, false, 1, None, None)
            .map_err(error)?;
        if let Some(adopted) = binding.adopted_at_ms {
            self.mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, adopted)?;
        }
        self.with_conn(|conn| {
            conn.execute("UPDATE runner_head_binding SET refresh_generation=?2,refresh_json=?3 WHERE agent_id=?1",
                rusqlite::params![binding.agent_id, generation, document])?;
            Ok(())
        }).map_err(error)
    }

    pub fn runner_head_legacy_bytes(&self, agent_id: &str) -> Result<String, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT refresh_json FROM runner_head_binding WHERE agent_id=?1",
                [agent_id],
                |row| row.get(0),
            )
        })
    }
}

use super::super::error as store_error;
use rusqlite::params;
#[cfg(test)]
use rusqlite::OptionalExtension;

impl AlfonsoCoreStore {
    #[cfg(test)]
    pub(crate) fn set_legacy_fixture_bytes(&self, raw: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute("UPDATE runner_head_binding SET refresh_json=?1", [raw])
        })?;
        Ok(())
    }

    pub fn seed_legacy_fixture_history(&self, agent: &str) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "INSERT INTO runner_head_refresh_history(agent_id,generation,immediate) VALUES(?1,1,0)",
                [agent],
            )?;
            Ok(())
        })
    }

    pub fn legacy_fixture_history_rows(&self) -> Result<i64, CoreStoreError> {
        self.with_read(|conn| conn.query_row(
            "SELECT (SELECT COUNT(*) FROM runner_head_refresh_history)+(SELECT COUNT(*) FROM runner_head_refresh_text)",
            [], |r| r.get(0),
        ))
    }

    #[cfg(test)]
    pub(crate) fn runner_head_historical_text(
        &self,
        agent_id: &str,
        generation: u64,
    ) -> Result<Option<(u64, Value)>, CoreStoreError> {
        let row: Option<(u64, String)> = self.with_read(|conn| {
            conn.query_row(
                "SELECT h.generation,t.text_json FROM runner_head_refresh_history h
             JOIN runner_head_refresh_text t ON t.snapshot_id=h.snapshot_id
             WHERE h.agent_id=?1 AND h.generation<=?2 AND h.outcome IN ('accepted','unknown')
             ORDER BY h.generation DESC LIMIT 1",
                params![agent_id, crate::sql_int::bind(generation)?],
                |r| Ok((crate::sql_int::get(r, 0)?, r.get(1)?)),
            )
            .optional()
        })?;
        row.map(|(generation, text)| {
            serde_json::from_str(&text)
                .map(|value| (generation, value))
                .map_err(error)
        })
        .transpose()
    }

    pub fn runner_head_refresh_state(&self, agent_id: &str) -> Result<Value, CoreStoreError> {
        let text: String = self
            .with_read(|connection| {
                connection.query_row(
                    "SELECT refresh_json FROM runner_head_binding WHERE agent_id=?1
                       AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=?1 AND a.terminal_reason IS NOT NULL)",
                    [agent_id],
                    |row| row.get(0),
                )
            })
            .map_err(store_error)?;
        tracing::debug!(
            bytes = text.len(),
            source = "hot",
            "runner_head_refresh_json_parse"
        );
        serde_json::from_str(&text).map_err(store_error)
    }

    /// Reserve the generation and its exact request before any network call.
    /// After a prefrontal restart, the refresh path can reconcile or repeat that request
    /// without reusing a generation.
    pub fn reserve_runner_head_refresh(
        &self,
        agent_id: &str,
        state: &Value,
        now_ms: i64,
    ) -> Result<i64, CoreStoreError> {
        self.reserve_runner_head_refresh_with_history(agent_id, state, None, now_ms)
            .map(|(generation, _)| generation)
    }

    /// Reproduce legacy archival: a failed successor reservation leaves the
    /// current request unarchived so later recovery can still update it.
    pub fn reserve_runner_head_refresh_with_history(
        &self,
        agent_id: &str,
        state: &Value,
        superseded: Option<&Value>,
        now_ms: i64,
    ) -> Result<(i64, Value), CoreStoreError> {
        self.with_conn(|connection| {
            let tx = connection.unchecked_transaction()?;
            let previous: i64 = tx.query_row(
                "SELECT refresh_generation FROM runner_head_binding WHERE agent_id=?1
                   AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=?1 AND a.terminal_reason IS NOT NULL)", [agent_id],
                |row| row.get(0),
            )?;
            let observed = i64::try_from(state["observed_generation"].as_u64().unwrap_or(0))
                .map_err(|_| rusqlite::Error::InvalidQuery)?;
            let generation = previous.max(observed).checked_add(1).ok_or(rusqlite::Error::InvalidQuery)?;
            if let Some(superseded) = superseded {
                archive_refresh_conn(&tx, agent_id, superseded)?;
            }
            let mut state = state.clone();
            state["generation"] = generation.into();
            let applied = state["baseline"]["applied_generation"].as_u64()
                .or_else(|| state["applied_generation"].as_u64()).unwrap_or(0);
            state["history_pending"] = history_pending_conn(&tx, agent_id, applied)?;
            tx.execute("UPDATE runner_head_binding SET refresh_generation=?2,
                refresh_json=json_patch(?3,json_object('first_send',json_extract(refresh_json,'$.first_send'))), updated_at_ms=?4 WHERE agent_id=?1",
                params![agent_id, generation, state.to_string(), now_ms])?;
            tx.commit()?;
            Ok((generation, state["history_pending"].clone()))
        }).map_err(store_error)
    }

    pub fn record_runner_head_refresh(
        &self,
        agent_id: &str,
        generation: i64,
        state: &Value,
        accepted_plan: Option<(&Value, &str)>,
        now_ms: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|connection| {
            connection.execute("UPDATE runner_head_binding SET refresh_json=json_patch(?3,
                    json_object('first_send',json_extract(refresh_json,'$.first_send'))),
                plan_json=COALESCE(?4, plan_json), plan_identity=COALESCE(?5, plan_identity), updated_at_ms=?6
                WHERE agent_id=?1 AND refresh_generation=?2 AND (
                    (refresh_json IS NOT json_patch(?3,json_object('first_send',json_extract(refresh_json,'$.first_send')))
                     AND (EXISTS(SELECT fullkey,type,atom FROM json_tree(refresh_json) EXCEPT
                         SELECT fullkey,type,atom FROM json_tree(json_patch(?3,json_object('first_send',json_extract(refresh_json,'$.first_send')))))
                       OR EXISTS(SELECT fullkey,type,atom FROM json_tree(json_patch(?3,json_object('first_send',json_extract(refresh_json,'$.first_send')))) EXCEPT
                         SELECT fullkey,type,atom FROM json_tree(refresh_json))))
                    OR plan_json IS NOT COALESCE(?4,plan_json)
                    OR plan_identity IS NOT COALESCE(?5,plan_identity))",
                params![agent_id, generation, state.to_string(), accepted_plan.map(|(plan, _)| plan.to_string()), accepted_plan.map(|(_, identity)| identity), now_ms])?;
            Ok(())
        }).map_err(store_error)
    }
}

fn archive_refresh_conn(
    connection: &rusqlite::Connection,
    agent_id: &str,
    state: &Value,
) -> rusqlite::Result<()> {
    let Some(generation) = state["generation"].as_i64() else {
        return Ok(());
    };
    let exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_head_refresh_history WHERE agent_id=?1 AND generation=?2)",
        params![agent_id, generation], |row| row.get(0),
    )?;
    if exists {
        return Ok(());
    }
    let snapshot = if state["system_text"].is_array() {
        Some(state["system_text"].to_string())
    } else {
        (state["system_text_unavailable"] == true).then(|| "null".to_owned())
    };
    let snapshot_id: Option<i64> = if let Some(text) = snapshot {
        connection.execute(
            "INSERT OR IGNORE INTO runner_head_refresh_text(text_json) VALUES (?1)",
            [&text],
        )?;
        Some(connection.query_row(
            "SELECT snapshot_id FROM runner_head_refresh_text WHERE text_json=?1",
            [&text],
            |row| row.get(0),
        )?)
    } else {
        None
    };
    let immediate = state["outcome"] == "accepted"
        && [
            &state["policy"],
            &state["reply"]["pending"]["policy"],
            &state["policy_outcome"]["pending"]["policy"],
        ]
        .into_iter()
        .any(|policy| policy == "immediately");
    connection.execute("INSERT INTO runner_head_refresh_history
        (agent_id,generation,outcome,requested_at_ms,deferred_at_ms,policy,immediate,plan_identity,snapshot_id,original_send_policy)
        VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)", params![
        agent_id, generation, state["outcome"].as_str(), state["requested_at_ms"].as_i64(),
        state["deferred_at_ms"].as_i64(), state["policy"].as_str(), immediate,
        state["plan_identity"].as_str(), snapshot_id, state["original_send_policy"].as_str(),
    ])?;
    Ok(())
}

fn history_pending_conn(
    connection: &rusqlite::Connection,
    agent_id: &str,
    applied: u64,
) -> rusqlite::Result<Value> {
    let text: String = connection.query_row(
        "SELECT CASE WHEN COUNT(*)=0 THEN 'null' ELSE json_object(
            'generation',MAX(generation),'outcome','accepted','count',COUNT(*),
            'requested_at_ms',MIN(requested_at_ms),'deferred_at_ms',MIN(deferred_at_ms),
            'policy',CASE WHEN MAX(immediate)=1 THEN 'immediately' ELSE 'on_prefix_rebuild' END) END
         FROM runner_head_refresh_history WHERE agent_id=?1 AND generation>?2
            AND outcome IN ('accepted','unknown')",
        params![agent_id, crate::sql_int::bind(applied)?],
        |row| row.get(0),
    )?;
    serde_json::from_str(&text).map_err(|error| {
        rusqlite::Error::FromSqlConversionFailure(0, rusqlite::types::Type::Text, Box::new(error))
    })
}
