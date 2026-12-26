//! Persona revisions at the points where a runner's plan changes persona.

use rusqlite::{params, Connection, OptionalExtension};

use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Debug)]
pub struct PlanPersona {
    pub role: String,
    pub payload_json: String,
    pub private_digest: Option<String>,
    pub requested_at_ms: Option<i64>,
}

impl PlanPersona {
    fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            role: row.get(0)?,
            payload_json: row.get(1)?,
            private_digest: row.get(2)?,
            requested_at_ms: row.get(3)?,
        })
    }
}

#[derive(Debug)]
pub struct PlanPersonas {
    pub in_effect: Option<PlanPersona>,
    pub waiting: Option<PlanPersona>,
}

impl AlfonsoCoreStore {
    pub fn runner_head_plan_personas(&self, agent: &str) -> Result<PlanPersonas, CoreStoreError> {
        let read_only = self.is_read_only();
        self.with_read(|conn| {
            // Read-only startup skips migrations, so the table can be missing.
            if read_only && !crate::older_schema::schema_has(conn, "runner_head_plan_persona", None)? {
                return Ok(PlanPersonas {
                    in_effect: None,
                    waiting: None,
                });
            }
            // These columns mirror HeadState::observed_applied_generation.
            let applied = conn
                .prepare_cached(
                    "SELECT COALESCE(baseline_applied, applied_ref, 0)
                     FROM runner_head_state WHERE agent_id=?1",
                )?
                .query_row([agent], |row| row.get::<_, i64>(0))
                .optional()?
                .unwrap_or(0);
            let in_effect = conn
                .prepare_cached(
                    "SELECT r.role, r.payload_json, p.private_digest, NULL
                     FROM runner_head_plan_persona p JOIN persona_source_revision r USING(source_revision_hash)
                     WHERE p.agent_id=?1 AND p.generation<=?2 ORDER BY p.generation DESC LIMIT 1",
                )?
                .query_row(params![agent, applied], PlanPersona::read)
                .optional()?;
            let waiting = conn
                .prepare_cached(
                    "SELECT r.role, r.payload_json, p.private_digest, j.requested_at_ms
                     FROM runner_head_plan_persona p JOIN persona_source_revision r USING(source_revision_hash)
                     LEFT JOIN runner_head_journal j USING(agent_id,generation)
                     WHERE p.agent_id=?1 AND p.generation>?2 ORDER BY p.generation DESC LIMIT 1",
                )?
                .query_row(params![agent, applied], PlanPersona::read)
                .optional()?;
            Ok(PlanPersonas { in_effect, waiting })
        })
    }
}

pub(crate) fn record(
    conn: &Connection,
    agent: &str,
    generation: i64,
    applied: i64,
    inputs: &crate::catalog_plan::Inputs,
    source: &str,
    now: i64,
) -> rusqlite::Result<()> {
    let latest = conn
        .prepare_cached(
            "SELECT generation, source_revision_hash, private_digest FROM runner_head_plan_persona
             WHERE agent_id=?1 ORDER BY generation DESC LIMIT 1",
        )?
        .query_row([agent], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
            ))
        })
        .optional()?;
    let private = inputs.local_digest.as_deref();
    if latest.as_ref().is_some_and(|(previous, hash, digest)| {
        // Admitting the same session again doesn't replace generation zero once it has refreshed.
        *previous > generation || (hash == source && digest.as_deref() == private)
    }) {
        return Ok(());
    }
    if latest.is_none() && generation > 0 {
        if let Some(old) = &inputs.applied_revision {
            // The current private pin can already point at the replacement. It
            // identifies the old material only if the revision is unchanged.
            let known_private = private.filter(|_| old == source);
            let seeded = conn.execute(
                "INSERT INTO runner_head_plan_persona
                 SELECT ?1, 0, source_revision_hash, ?3, ?4 FROM persona_source_revision
                 WHERE source_revision_hash=?2
                   AND (?4 IS NOT NULL OR json_type(payload_json, '$.catalog_pin')='object')",
                params![agent, old, now, known_private],
            )? != 0;
            if seeded && old == source {
                return Ok(());
            }
        }
    }
    conn.execute(
        "INSERT INTO runner_head_plan_persona VALUES (?1,?2,?3,?4,?5)
         ON CONFLICT(agent_id,generation) DO UPDATE SET
         source_revision_hash=excluded.source_revision_hash, recorded_at_ms=excluded.recorded_at_ms,
         private_digest=excluded.private_digest",
        params![agent, generation, source, now, private],
    )?;
    conn.execute(
        "DELETE FROM runner_head_plan_persona WHERE agent_id=?1 AND generation<(
            SELECT generation FROM runner_head_plan_persona
            WHERE agent_id=?1 AND generation<=?2 ORDER BY generation DESC LIMIT 1)",
        params![agent, applied],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_store_from_before_the_plan_personas_names_none_while_it_is_read_only() {
        let scratch = crate::ScratchDir::new("plan-persona-older-store");
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            "plan-persona-older-store",
            scratch.join("store.db").to_string_lossy(),
        ))
        .unwrap();
        store
            .with_conn(|conn| conn.execute_batch("DROP TABLE runner_head_plan_persona"))
            .unwrap();
        assert!(store.runner_head_plan_personas("head").is_err());
        store.enter_read_only().unwrap();
        let personas = store.runner_head_plan_personas("head").unwrap();
        assert!(personas.in_effect.is_none() && personas.waiting.is_none());
    }
}
