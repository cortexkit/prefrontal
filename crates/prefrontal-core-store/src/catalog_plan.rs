//! Inputs that must still hold when a rebuilt head plan is recorded.

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Inputs {
    pub revision: Option<i64>,
    pub persona_ref: Option<String>,
    pub local_digest: Option<String>,
    pub applied_revision: Option<String>,
}

#[derive(PartialEq, Eq)]
pub struct ConfigurationWatchInputs {
    pub configuration: Inputs,
    pub holder: Option<(String, Option<String>, i64)>,
    pub runner_folder: Option<String>,
    pub applied_persona: Option<(String, Option<String>)>,
    pub applied_generation: Option<i64>,
}

#[derive(Clone, PartialEq, Eq)]
pub enum ConfigurationPlanRef {
    Journal(String),
    Binding(String),
}

const CONFIGURATION_WATCH_HEAD: &str = "SELECT c.status,c.holder,c.epoch,b.project_root,
    p.signature_json ->> '$.persona',p.signature_json ->> '$.material_key',
    CASE WHEN b.agent_id IS NOT NULL AND s.agent_id IS NOT NULL
         THEN COALESCE(s.baseline_applied,s.applied_ref,0) END,
    j.plan_key,b.plan_identity
    FROM (SELECT ?1 AS agent_id) target
    LEFT JOIN entorhinal_residence c ON c.agent_id=target.agent_id
    LEFT JOIN runner_head_binding b ON b.agent_id=target.agent_id
      AND NOT EXISTS(SELECT 1 FROM agent a WHERE a.agent_id=?1 AND a.terminal_reason IS NOT NULL)
    LEFT JOIN catalog_plan_applied p ON p.agent_id=target.agent_id
    LEFT JOIN runner_head_state s ON s.agent_id=b.agent_id
    LEFT JOIN runner_head_journal j ON j.agent_id=s.agent_id AND j.generation=s.applied_ref
      AND EXISTS(SELECT 1 FROM runner_head_plan WHERE content_key=j.plan_key)";

#[cfg(test)]
mod watch_tests {
    use super::*;

    #[test]
    fn configuration_watch_head_seeks_the_agent_and_applied_plan() {
        let scratch = crate::ScratchDir::new("configuration-watch-plan");
        let descriptor = crate::dev_descriptor(
            "configuration-watch-plan",
            scratch.path().join("core.sqlite").to_string_lossy(),
        );
        let store = crate::open_migrated_for_tests(&descriptor).unwrap();
        store
            .with_read(|conn| {
                let mut query =
                    conn.prepare(&format!("EXPLAIN QUERY PLAN {CONFIGURATION_WATCH_HEAD}"))?;
                let plan = query
                    .query_map(["agent-a"], |row| row.get::<_, String>(3))?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for (table, key) in [
                    ("b", "(agent_id=?)"),
                    ("s", "(agent_id=?)"),
                    ("j", "(agent_id=? AND generation=?)"),
                    ("runner_head_plan", "(content_key=?)"),
                ] {
                    assert!(
                        plan.iter()
                            .any(|line| line.starts_with(&format!("SEARCH {table} "))
                                && line.contains(key)),
                        "{plan:?}"
                    );
                }
                Ok(())
            })
            .unwrap();
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Guard {
    pub inputs: Inputs,
    pub projection: Option<(String, u64)>,
    pub persona: Option<crate::persona_ledger::PersonaRevisionWrite>,
    pub signature: Signature,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Signature {
    pub persona: String,
    pub material_key: Option<String>,
    pub pins: BTreeMap<String, String>,
    /// Plugin skills the prompt names. A guide's knowhow key (`tool-plugin-…`)
    /// maps to its title. Any other plugin skill's row ID (`skill/v1/…`) maps
    /// to the name of its package, which the ID itself doesn't reveal.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub plugin_pins: BTreeMap<String, String>,
}

pub struct ApplyingCatalogRead<'a>(&'a AlfonsoCoreStore);

impl Drop for ApplyingCatalogRead<'_> {
    fn drop(&mut self) {
        *self
            .0
            .catalog_projection
            .write()
            .expect("catalog projection lock") -= 1;
    }
}

fn is_pending(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_plan_pending WHERE agent_id=?1)",
        [agent],
        |r| r.get(0),
    )
}

impl AlfonsoCoreStore {
    /// Compare one agent's inputs without deserializing its unchanged applied plan.
    pub fn configuration_watch_inputs(
        &self,
        agent: &str,
        prior_plan: Option<&ConfigurationPlanRef>,
    ) -> Result<
        (
            ConfigurationWatchInputs,
            Option<ConfigurationPlanRef>,
            Option<serde_json::Value>,
        ),
        CoreStoreError,
    > {
        self.with_read(|conn| {
            let configuration = inputs(conn, agent)?;
            let (summary, plan_ref) =
                conn.prepare_cached(CONFIGURATION_WATCH_HEAD)?
                    .query_row([agent], |r| {
                        let holder = match r.get::<_, Option<String>>(0)? {
                            Some(status) => Some((status, r.get(1)?, r.get(2)?)),
                            None => None,
                        };
                        let applied_persona = match r.get::<_, Option<String>>(4)? {
                            Some(persona) => Some((persona, r.get(5)?)),
                            None => None,
                        };
                        let plan_ref = match r.get::<_, Option<String>>(7)? {
                            Some(key) => Some(ConfigurationPlanRef::Journal(key)),
                            None => r
                                .get::<_, Option<String>>(8)?
                                .map(ConfigurationPlanRef::Binding),
                        };
                        Ok((
                            ConfigurationWatchInputs {
                                configuration,
                                holder,
                                applied_persona,
                                runner_folder: r.get(3)?,
                                applied_generation: r.get(6)?,
                            },
                            plan_ref,
                        ))
                    })?;
            let plan = if plan_ref.as_ref() == prior_plan {
                None
            } else {
                match &plan_ref {
                    Some(ConfigurationPlanRef::Journal(key)) => {
                        crate::runner_head_typed::comparison_body_in(conn, key)?
                    }
                    Some(ConfigurationPlanRef::Binding(_)) => Some(conn.query_row(
                        "SELECT plan_json FROM runner_head_binding WHERE agent_id=?1",
                        [agent],
                        |r| {
                            let json: String = r.get(0)?;
                            serde_json::from_str(&json).map_err(|error| {
                                rusqlite::Error::FromSqlConversionFailure(
                                    0,
                                    rusqlite::types::Type::Text,
                                    Box::new(error),
                                )
                            })
                        },
                    )?),
                    None => None,
                }
            };
            Ok((summary, plan_ref, plan))
        })
    }

    pub fn catalog_plan_inputs(&self, agent: &str) -> Result<Inputs, CoreStoreError> {
        self.with_read(|c| inputs(c, agent))
    }

    pub fn catalog_projection_version(&self) -> (String, u64) {
        (
            self.change_feed.incarnation().to_owned(),
            *self.read_catalog_projection(),
        )
    }

    pub fn publish_catalog_projection(&self, publish: impl FnOnce()) {
        let mut version = self
            .catalog_projection
            .write()
            .expect("catalog projection lock");
        publish();
        *version += 2;
    }

    /// While an install read's restrictions are taking effect, the previous
    /// projection isn't a valid input for a new plan commit. The guard makes
    /// the version odd without advancing it; only publication advances it.
    pub fn applying_catalog_read(&self) -> ApplyingCatalogRead<'_> {
        let mut version = self
            .catalog_projection
            .write()
            .expect("catalog projection lock");
        debug_assert_eq!(*version & 1, 0);
        *version += 1;
        ApplyingCatalogRead(self)
    }

    pub(crate) fn read_catalog_projection(&self) -> std::sync::RwLockReadGuard<'_, u64> {
        self.catalog_projection
            .read()
            .expect("catalog projection lock")
    }

    pub fn applied_catalog_plan(&self, agent: &str) -> Result<Option<Signature>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT signature_json FROM catalog_plan_applied WHERE agent_id=?1",
                [agent],
                |r| {
                    let json: String = r.get(0)?;
                    serde_json::from_str(&json).map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            0,
                            rusqlite::types::Type::Text,
                            Box::new(error),
                        )
                    })
                },
            )
            .optional()
        })
    }

    /// The persona that a journaled plan change brings, while its answer is outstanding.
    pub fn reserved_plan_persona(
        &self,
        agent: &str,
        generation: i64,
    ) -> Result<Option<crate::persona_ledger::PersonaRevisionWrite>, CoreStoreError> {
        self.with_read(|c| Ok(reserved(c, agent, generation)?.and_then(|guard| guard.persona)))
    }

    /// Whether the mark stands now. An install read may have set it already.
    pub fn mark_catalog_plan_pending(
        &self,
        agent: &str,
        guard: &Guard,
        legacy: &Signature,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let projection = self.read_catalog_projection();
            if self.check_catalog_plan(c, agent, guard, *projection)?
                && !crate::agent_move::reserved(c, agent)?
            {
                let expected = signature_json(&guard.signature)?;
                let legacy = signature_json(legacy)?;
                c.execute(
                    "INSERT OR IGNORE INTO catalog_plan_pending SELECT ?1 WHERE COALESCE(
                    (SELECT signature_json FROM catalog_plan_applied WHERE agent_id=?1), ?2) <> ?3",
                    params![agent, legacy, expected],
                )?;
                c.execute(
                    "DELETE FROM catalog_plan_pending WHERE agent_id=?1 AND COALESCE(
                    (SELECT signature_json FROM catalog_plan_applied WHERE agent_id=?1), ?2) = ?3",
                    params![agent, legacy, expected],
                )?;
            }
            is_pending(c, agent)
        })
    }

    pub fn pending_catalog_plans(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            let mut query =
                c.prepare("SELECT agent_id FROM catalog_plan_pending ORDER BY agent_id")?;
            let rows = query.query_map([], |r| r.get(0))?;
            rows.collect()
        })
    }

    pub fn catalog_plan_is_pending(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| is_pending(c, agent))
    }

    pub(crate) fn check_catalog_plan(
        &self,
        c: &Connection,
        agent: &str,
        guard: &Guard,
        projection: u64,
    ) -> rusqlite::Result<bool> {
        Ok(guard
            .projection
            .as_ref()
            .is_none_or(|(incarnation, expected)| {
                projection & 1 == 0
                    && incarnation == self.change_feed.incarnation()
                    && *expected == projection
            })
            && crate::catalog_reconcile::hire_persona(c, agent)?.is_none()
            && !crate::agent_move::frozen(c, agent)?
            && inputs(c, agent)? == guard.inputs)
    }
}

pub(crate) fn inputs(c: &Connection, agent: &str) -> rusqlite::Result<Inputs> {
    c.prepare_cached(
        "SELECT (SELECT revision FROM agent_configuration WHERE agent_id=?1),
                (SELECT persona_ref FROM agent WHERE agent_id=?1),
                (SELECT digest FROM private_persona_pin WHERE agent_id=?1),
                (SELECT source_revision_hash FROM persona_active_revision WHERE target='agent:' || ?1)",
    )?
        .query_row([agent], |r| Ok(Inputs {
            revision: r.get(0)?,
            persona_ref: r.get(1)?,
            local_digest: r.get(2)?,
            applied_revision: r.get(3)?,
        }))
}

pub(crate) fn apply(
    c: &Transaction<'_>,
    agent: &str,
    generation: i64,
    applied: i64,
    guard: &Guard,
    now: i64,
) -> rusqlite::Result<()> {
    if let Some(revision) = &guard.persona {
        if guard.inputs.applied_revision.as_ref() != Some(&revision.source_revision_hash) {
            crate::persona_ledger::activate_plan_revision(c, agent, revision, now)?;
        }
        crate::runner_head_plan_persona::record(
            c,
            agent,
            generation,
            applied,
            &guard.inputs,
            &revision.source_revision_hash,
            now,
        )?;
    }
    if let Some(revision) = guard.persona.as_ref().filter(|_| {
        // A plan guard captured before the first applied read can be used for a
        // built-in plan; its flow sends still wait for apply and residence.
        guard.projection.is_some()
    }) {
        let flows = crate::catalog_flow::revision_flows(&revision.payload_json)?;
        crate::catalog_flow::reconcile(c, agent, &flows, true)?;
    }
    c.execute(
        "INSERT OR REPLACE INTO catalog_plan_applied VALUES (?1,?2)",
        params![agent, signature_json(&guard.signature)?],
    )?;
    c.execute(
        "DELETE FROM catalog_plan_pending WHERE agent_id=?1",
        [agent],
    )?;
    Ok(())
}

fn signature_json(signature: &Signature) -> rusqlite::Result<String> {
    serde_json::to_string(signature)
        .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))
}

pub(crate) fn reserve(
    c: &Connection,
    agent: &str,
    generation: i64,
    guard: Option<&Guard>,
) -> rusqlite::Result<()> {
    if let Some(guard) = guard {
        let json = serde_json::to_string(guard)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        c.execute(
            "INSERT OR REPLACE INTO catalog_plan_reservation VALUES (?1,?2,?3)",
            params![agent, generation, json],
        )?;
    } else {
        c.execute(
            "DELETE FROM catalog_plan_reservation WHERE agent_id=?1",
            [agent],
        )?;
    }
    Ok(())
}

pub(crate) fn reserved(
    c: &Connection,
    agent: &str,
    generation: i64,
) -> rusqlite::Result<Option<Guard>> {
    c.query_row(
        "SELECT guard_json FROM catalog_plan_reservation WHERE agent_id=?1 AND generation=?2",
        params![agent, generation],
        |r| {
            let json: String = r.get(0)?;
            serde_json::from_str(&json).map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    0,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })
        },
    )
    .optional()
}
