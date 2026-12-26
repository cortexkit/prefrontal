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

impl AlfonsoCoreStore {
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

    pub fn mark_catalog_plan_pending(
        &self,
        agent: &str,
        guard: &Guard,
        legacy: &Signature,
    ) -> Result<(), CoreStoreError> {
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
            Ok(())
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
        self.with_read(|c| {
            c.query_row(
                "SELECT EXISTS(SELECT 1 FROM catalog_plan_pending WHERE agent_id=?1)",
                [agent],
                |r| r.get(0),
            )
        })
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
