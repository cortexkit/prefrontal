use std::collections::BTreeMap;

use rusqlite::{params, OptionalExtension};
use serde_json::Value;

use crate::{AlfonsoCoreStore, CoreStoreError};

macro_rules! due_sql {
    ($agent:literal) => {
        concat!(
            "SELECT EXISTS (
                 SELECT 1 FROM persona_flow_binding b LEFT JOIN ", $agent, " USING (agent_id)
                  WHERE a.agent_id IS NULL OR a.terminal_reason IS NOT NULL OR a.project_id IS NOT b.project_id
                 UNION ALL
                 SELECT 1 FROM ", $agent, "
                   JOIN persona_active_revision active ON active.target='agent:' || a.agent_id
                   JOIN persona_source_revision revision USING (source_revision_hash)
                   JOIN json_each(revision.payload_json, '$.manifest.flows') f
                    LEFT JOIN builtin_flow_supersede moved
                       ON moved.package=f.value->>'package' AND f.value->>'winning_tier'='registry'
                    LEFT JOIN persona_flow_binding b ON b.agent_id=a.agent_id
                       AND b.package=COALESCE(moved.replacement, f.value->>'package')
                   LEFT JOIN flow_package p ON p.package=f.value->>'package' AND p.version=f.value->>'version'
                    LEFT JOIN persona_flow_binding_refusal refused
                       ON refused.agent_id=a.agent_id AND refused.package=COALESCE(moved.replacement, p.package)
                       AND refused.version=f.value->>'version'
                    LEFT JOIN persona_flow_version_refusal declined
                      ON declined.package=f.value->>'package' AND declined.version=f.value->>'version'
                   WHERE a.terminal_reason IS NULL AND a.role IN ('head','workspace_head') AND a.project_id IS NOT NULL
                      AND json_type(f.value, '$.instance')='object' AND refused.code IS NULL
                     AND (moved.package IS NOT NULL OR (declined.package IS NULL AND (p.package IS NULL OR p.approval_state='approved')))
                     AND (b.flow_id IS NULL OR (moved.package IS NULL AND b.version IS NOT p.version)
                          OR b.expires_at_ms<=?1 OR (moved.package IS NOT NULL AND EXISTS (
                              SELECT 1 FROM persona_flow_binding old
                               WHERE old.agent_id=a.agent_id AND old.package=moved.package
                          )))
             )"
        )
    };
}

const LEGACY_DUE_SQL: &str = due_sql!("agent a");
pub(crate) const COVERED_DUE_SQL: &str =
    due_sql!("agent_identity_replica_agent a INDEXED BY replica_agent_list_cover");

#[cfg(test)]
mod tests;

pub(crate) fn lose_ownership(conn: &rusqlite::Connection, flow_id: &str) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE persona_flow_binding SET owned=0, expires_at_ms=0
         WHERE flow_id=?1 AND (owned<>0 OR expires_at_ms<>0)",
        [flow_id],
    )?;
    Ok(())
}

#[derive(Debug)]
pub struct PersonaFlowBinding {
    pub package: String,
    pub version: i64,
    pub project_id: String,
    pub params: BTreeMap<String, Value>,
    pub flow_id: String,
    pub expires_at_ms: i64,
    // Only a `new: true` reply proves core created the instance. Keep that while
    // core renews the same live instance. Never claim one basal reports as
    // existing (`new: false`): a head may have created it, or reopened it after
    // it ended, or core's own creation reply may have been lost.
    pub owned: bool,
}

impl AlfonsoCoreStore {
    pub fn persona_flow_bindings(
        &self,
        agent: &str,
    ) -> Result<Vec<PersonaFlowBinding>, CoreStoreError> {
        self.with_read(|c| {
            let mut stmt = c.prepare_cached(
                "SELECT package, version, project_id, params_json, flow_id, expires_at_ms, owned
                 FROM persona_flow_binding WHERE agent_id=?1 ORDER BY package",
            )?;
            let rows = stmt
                .query_map([agent], |r| {
                    let params: String = r.get(3)?;
                    Ok(PersonaFlowBinding {
                        package: r.get(0)?,
                        version: r.get(1)?,
                        project_id: r.get(2)?,
                        params: serde_json::from_str(&params)
                            .map_err(|_| rusqlite::Error::InvalidQuery)?,
                        flow_id: r.get(4)?,
                        expires_at_ms: r.get(5)?,
                        owned: r.get(6)?,
                    })
                })?
                .collect();
            rows
        })
    }

    pub fn settle_persona_flow_binding(
        &self,
        agent: &str,
        row: &PersonaFlowBinding,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "INSERT INTO persona_flow_binding (agent_id, package, version, project_id, params_json, flow_id, expires_at_ms, owned)
                 VALUES (?1,?2,?3,?4,?5,?6,?7,?8)
                 ON CONFLICT (agent_id,package) DO UPDATE SET version=excluded.version, project_id=excluded.project_id,
                    params_json=excluded.params_json, flow_id=excluded.flow_id, expires_at_ms=excluded.expires_at_ms,
                    owned=excluded.owned OR (persona_flow_binding.owned AND persona_flow_binding.flow_id=excluded.flow_id AND persona_flow_binding.expires_at_ms>?9)",
                params![agent, row.package, row.version, row.project_id, serde_json::to_string(&row.params).expect("JSON params serialize"), row.flow_id, row.expires_at_ms, row.owned, now],
            )?;
            Ok(())
        })
    }

    pub fn update_persona_flow_binding_project(
        &self,
        agent: &str,
        package: &str,
        project: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "UPDATE persona_flow_binding SET project_id=?3 WHERE agent_id=?1 AND package=?2",
                params![agent, package, project],
            )?;
            Ok(())
        })
    }

    pub fn forget_persona_flow_binding(
        &self,
        agent: &str,
        package: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "DELETE FROM persona_flow_binding WHERE agent_id=?1 AND package=?2",
                params![agent, package],
            )?;
            Ok(())
        })
    }

    pub fn persona_flow_binding_agents(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            let mut stmt =
                c.prepare_cached("SELECT DISTINCT agent_id FROM persona_flow_binding")?;
            let agents = stmt.query_map([], |r| r.get(0))?.collect();
            agents
        })
    }

    pub fn persona_flow_binding_refusal(
        &self,
        agent: &str,
        package: &str,
        version: i64,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| c.query_row(
            "SELECT code FROM persona_flow_binding_refusal WHERE agent_id=?1 AND package=?2 AND version=?3",
            params![agent, package, version], |r| r.get(0),
        ).optional())
    }

    pub fn record_persona_flow_binding_refusal(
        &self,
        agent: &str,
        package: &str,
        version: i64,
        code: &str,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| Ok(c.execute(
            "INSERT OR IGNORE INTO persona_flow_binding_refusal (agent_id, package, version, code) VALUES (?1,?2,?3,?4)",
            params![agent, package, version, code],
        )? != 0))
    }

    pub fn persona_flow_version_refusal(
        &self,
        package: &str,
        version: i64,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT code FROM persona_flow_version_refusal WHERE package=?1 AND version=?2",
                params![package, version],
                |r| r.get(0),
            )
            .optional()
        })
    }

    pub fn record_persona_flow_version_refusal(
        &self,
        package: &str,
        version: i64,
        code: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            c.execute(
                "INSERT OR IGNORE INTO persona_flow_version_refusal (package, version, code) VALUES (?1,?2,?3)",
                params![package, version, code],
            )?;
            Ok(())
        })
    }

    /// Detect work that the recovery watermark misses: it tracks ledger revisions and agent counts, not renewal deadlines or project assignments.
    pub fn persona_flow_bindings_due(&self, renew_before: i64) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            let mut statement = if self.is_agent_identity_cut() {
                crate::agent_registry::prepare_identity_cover(c, COVERED_DUE_SQL, LEGACY_DUE_SQL)?
            } else {
                c.prepare_cached(LEGACY_DUE_SQL)?
            };
            statement.query_row([renew_before], |r| r.get(0))
        })
    }
}
