//! Durable effects of reconciling configured selections with a computer's lock.

use std::collections::{BTreeMap, BTreeSet};

use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

use crate::{agent_move, catalog_use, AlfonsoCoreStore, CoreStoreError};

#[cfg(test)]
mod tests;

mod persona_missing;
mod persona_selection;
mod swe_head_rollout;
use crate::catalog_flow::rewrite_legacy_flows;
use persona_selection::reset_persona_choices;
pub use persona_selection::SwitchAgentPersona;
pub(crate) use swe_head_rollout::{
    finish_swe_head_rollout_withdrawal, is_staged_swe_head_rollout,
    is_withdrawing_swe_head_rollout, was_swe_head_rollout,
};
pub use swe_head_rollout::{
    is_replaced_swe_head_builtin_flow, RolloutEnsureRefusal, RolloutFlow, RolloutSweHead,
    SweHeadRolloutOutcome, SWE_HEAD_CATALOG_PERSONA, SWE_HEAD_CATALOG_REPLACEMENTS,
    SWE_HEAD_ROLLOUT_TEMPLATE, SWE_HEAD_ROLLOUT_TEMPLATES_UNREAD,
};

#[derive(Debug, Default)]
pub struct Selections {
    pub generation: u64,
    pub locked: BTreeMap<String, String>,
    pub persona_versions: BTreeMap<String, String>,
    /// Personas that the catalog blocked, or that build on a blocked one. A Fonso may not go
    /// on with their text.
    pub detach_personas: BTreeSet<String>,
    /// Personas that are here only because another package needs them.
    pub dependency_personas: BTreeSet<String>,
}
prefrontal_core::held_bytes!(entries(locked, persona_versions, detach_personas, dependency_personas) Selections {
    locked,
    persona_versions,
    detach_personas,
    dependency_personas,
});

#[derive(Debug, PartialEq, Eq)]
pub struct DetachClear {
    pub sequence: i64,
    pub agent_id: String,
    pub package: String,
    pub incarnation: String,
}

impl AlfonsoCoreStore {
    pub fn reconcile_catalog_selections(
        &self,
        selections: Selections,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let agents = {
                let mut stmt = tx.prepare(
                    "SELECT agent_id FROM agent_configuration
                     UNION SELECT agent_id FROM agent WHERE terminal_reason IS NULL
                     AND role IN ('head','workspace_head','hiree')
                     AND agent_id NOT IN (SELECT agent_id FROM agent_legacy_flow_rewrite)
                     AND agent_id NOT IN (SELECT agent_id FROM entorhinal_residence
                                          WHERE status='held_elsewhere')",
                )?;
                let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
                rows.collect::<Result<Vec<_>, _>>()?
            };
            for agent in agents {
                if follows_catalog(&tx, &agent)?
                    && !release_hire_fence(&tx, &selections, &agent, now)?
                {
                    reconcile(&tx, &selections, &agent, now)?;
                }
            }
            tx.execute(
                "UPDATE catalog_use_state SET after_read=0 WHERE after_read",
                [],
            )?;
            tx.commit()?;
            // An import uses the same writer. It cannot observe the old lock after this commit.
            *self
                .catalog_selection
                .lock()
                .expect("catalog selection lock") = Some(selections);
            Ok(())
        })
    }

    pub(crate) fn reconcile_catalog_move(
        &self,
        tx: &Connection,
        agent: &str,
        now: i64,
    ) -> rusqlite::Result<()> {
        catalog_use::mark_move_sync(tx, agent)?;
        if let Some(selections) = self
            .catalog_selection
            .lock()
            .expect("catalog selection lock")
            .as_ref()
        {
            reconcile(tx, selections, agent, now)?;
        }
        Ok(())
    }

    pub fn catalog_detach_clears(&self) -> Result<Vec<DetachClear>, CoreStoreError> {
        self.with_read(|c| {
            let mut stmt = c.prepare(
                "SELECT sequence, agent_id, package, incarnation FROM catalog_detach_clear ORDER BY sequence",
            )?;
            let rows = stmt.query_map([], |row| {
                Ok(DetachClear {
                    sequence: row.get(0)?,
                    agent_id: row.get(1)?,
                    package: row.get(2)?,
                    incarnation: row.get(3)?,
                })
            })?;
            rows.collect()
        })
    }

    pub fn catalog_hire_persona(&self, agent: &str) -> Result<Option<String>, CoreStoreError> {
        self.with_read(|c| hire_persona(c, agent))
    }

    pub fn agent_hire_in_progress(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| hire_in_progress(c, agent))
    }

    pub fn catalog_has_applied_read(&self) -> bool {
        self.catalog_selection
            .lock()
            .expect("catalog selection lock")
            .is_some()
    }
}

/// The `phase<>'done'` term repeats the partial index's condition so SQLite can
/// seek `agent_move_one_incoming` by agent; without it the query scans the
/// whole table.
pub(crate) const INCOMING_INSTALLED_SQL: &str = "SELECT EXISTS(SELECT 1 FROM agent_move_incoming
     WHERE agent_id=?1 AND phase<>'done' AND phase='adopting')";

fn incoming_installed(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.query_row(INCOMING_INSTALLED_SQL, [agent], |r| r.get(0))
}

pub(crate) fn reconcile_here(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    Ok(!agent_move::frozen(c, agent)?
        && !catalog_use::freezing(c, agent)?
        && agent_move::destination(c, agent)?.is_none()
        && (!agent_move::reserved(c, agent)? || incoming_installed(c, agent)?))
}

/// Whether a pass over the catalog may change the agent's choices here. The
/// computer it lives on does that. An arriving agent counts once its rows are
/// installed, even while Entorhinal still names the computer it left.
fn follows_catalog(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    Ok(reconcile_here(c, agent)?
        && (agent_move::reserved(c, agent)?
            || !crate::entorhinal_residence::held_elsewhere(c, agent)?))
}

pub(crate) fn hire_persona(c: &Connection, agent: &str) -> rusqlite::Result<Option<String>> {
    c.query_row(
        "SELECT package FROM catalog_hire_unfinished WHERE agent_id=?1
         UNION ALL SELECT package FROM agent_catalog_hire_fence WHERE agent_id=?1
         LIMIT 1",
        [agent],
        |r| r.get(0),
    )
    .optional()
}

pub(crate) fn hire_in_progress(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_catalog_hire_fence WHERE agent_id=?1
         UNION ALL SELECT 1 FROM catalog_hire_unfinished WHERE agent_id=?1
         UNION ALL SELECT 1 FROM hire_requests WHERE agent_id=?1
         AND state IN ('pending','failed') AND last_completed_step IN ('a','b'))",
        [agent],
        |r| r.get(0),
    )
}

fn hire_waits_to_start(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM catalog_hire_deferred_start WHERE agent_id=?1 AND state='waiting')",
        [agent],
        |r| r.get(0),
    )
}

pub(crate) fn mark_sync_due(c: &Connection, agent: &str) -> rusqlite::Result<()> {
    c.execute(
        "INSERT OR IGNORE INTO catalog_use_sync_due VALUES (?1)",
        [agent],
    )?;
    Ok(())
}

fn clear(
    c: &Connection,
    agent: &str,
    package: &str,
    incarnation: Option<&str>,
) -> rusqlite::Result<()> {
    if let Some(incarnation) = incarnation {
        catalog_use::detach(c, agent, package, incarnation)
    } else {
        mark_sync_due(c, agent)
    }
}

fn catalog_name(id: &str) -> bool {
    id.starts_with('@') && id.contains('/')
}

fn stale(current: Option<&String>, recorded: Option<&str>) -> bool {
    current.is_none_or(|current| recorded.is_some_and(|recorded| recorded != current))
}

/// What a pass does with a Fonso's persona that the lock doesn't hold as recorded.
#[derive(Clone, Copy, PartialEq, Eq)]
enum LostPersona {
    /// The Fonso keeps it. Each install has a number of its own, and a computer that joins
    /// another one's hub takes over that one's numbers, or doesn't find the package there. So
    /// neither says that the person gave the persona up.
    Keep,
    /// A hire whose persona changed before its first message ends with a refusal.
    Detach,
    /// The same, although the lock still holds the persona as recorded: its version changed.
    DetachAlways,
}

pub(crate) fn reconcile(
    c: &Connection,
    selections: &Selections,
    agent: &str,
    now: i64,
) -> rusqlite::Result<()> {
    reconcile_persona_and_skills(c, selections, agent, now, LostPersona::Keep)
}

fn reconcile_persona_and_skills(
    c: &Connection,
    selections: &Selections,
    agent: &str,
    now: i64,
    lost: LostPersona,
) -> rusqlite::Result<()> {
    if hire_in_progress(c, agent)? {
        return Ok(());
    }
    let Some((persona, incarnation, local)) = c.query_row(
        "SELECT persona_id,persona_incarnation,EXISTS(SELECT 1 FROM private_persona_pin WHERE agent_id=?1)
          FROM agent_configuration WHERE agent_id=?1 AND autonomy_only=0",
        [agent],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?, r.get::<_, bool>(2)?)),
    ).optional()? else {
        rewrite_legacy_flows(c, agent, &[])?;
        return Ok(());
    };
    let mut detached = false;
    let mut replaced_persona = false;
    let mut plan_changed = false;
    if !local && catalog_name(&persona) {
        let default_incarnation = selections.locked.get(SWE_HEAD_CATALOG_PERSONA).filter(|_| {
            selections
                .persona_versions
                .contains_key(SWE_HEAD_CATALOG_PERSONA)
                && !selections
                    .detach_personas
                    .contains(SWE_HEAD_CATALOG_PERSONA)
                && !selections
                    .dependency_personas
                    .contains(SWE_HEAD_CATALOG_PERSONA)
        });
        let current = if persona == SWE_HEAD_CATALOG_PERSONA && lost != LostPersona::Keep {
            // A restore can receive the lock before the generation it names.
            // An unmaterialized default is not an uninstall of that persona.
            if !selections.detach_personas.contains(&persona) && crate::restored::has_marker(c)? {
                selections.locked.get(&persona)
            } else {
                default_incarnation
            }
        } else {
            selections
                .locked
                .get(&persona)
                .filter(|_| !selections.dependency_personas.contains(&persona))
        };
        let moved = stale(current, incarnation.as_deref());
        // A hired Fonso whose chat never began has no instructions to go on with.
        let waiting_hire_lost_it = current.is_none() && moved && hire_waits_to_start(c, agent)?;
        let detach = lost == LostPersona::DetachAlways
            || (lost == LostPersona::Detach && moved)
            || waiting_hire_lost_it
            || selections.detach_personas.contains(&persona);
        if detach
            && (persona != SWE_HEAD_CATALOG_PERSONA || incarnation.as_ref() != default_incarnation)
        {
            clear(c, agent, &persona, incarnation.as_deref())?;
            c.execute("UPDATE agent_configuration SET persona_id=?2,persona_incarnation=?3,tools_chosen=NULL WHERE agent_id=?1",
                params![agent, SWE_HEAD_CATALOG_PERSONA, default_incarnation])?;
            rewrite_legacy_flows(c, agent, &[])?;
            reset_persona_choices(c, agent, &|_| false)?;
            crate::catalog_flow::reconcile(c, agent, &[], false)?;
            detached = true;
            replaced_persona = true;
            plan_changed = true;
        } else if incarnation.as_ref() != current {
            if incarnation.is_some() {
                clear(c, agent, &persona, incarnation.as_deref())?;
                detached = true;
                plan_changed |= current.is_some();
            }
            c.execute(
                "UPDATE agent_configuration SET persona_incarnation=?2 WHERE agent_id=?1",
                params![agent, current],
            )?;
        }
        if detach || current.is_some() {
            persona_missing::close(c, agent, now)?;
        } else if incarnation.is_some() {
            persona_missing::tell(c, agent, now)?;
        }
    } else {
        rewrite_legacy_flows(c, agent, &[])?;
        persona_missing::close(c, agent, now)?;
    }
    let skills = {
        let mut stmt = c.prepare("SELECT item_id,incarnation FROM agent_configuration_item WHERE agent_id=?1 AND kind='skill' ORDER BY item_id")?;
        let rows = stmt.query_map([agent], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };
    for (skill, incarnation) in skills.into_iter().filter(|(id, _)| catalog_name(id)) {
        let current = selections.locked.get(&skill);
        if incarnation.is_some() && incarnation.as_ref() != current {
            // The saved choice stays, also while the skill isn't installed here.
            clear(c, agent, &skill, incarnation.as_deref())?;
            c.execute("UPDATE agent_configuration_item SET incarnation=?3 WHERE agent_id=?1 AND kind='skill' AND item_id=?2", params![agent, skill, current])?;
            detached = true;
            plan_changed |= c.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_head_binding b,
                   json_each(b.plan_json, '$.system_text_items') item,
                   json_each(item.value, '$.params.head_selection.pinned_skills') pin
                   WHERE b.agent_id=?1 AND pin.key=?2)",
                params![agent, skill],
                |r| r.get::<_, bool>(0),
            )?;
        } else if incarnation.is_none() && current.is_some() {
            c.execute("UPDATE agent_configuration_item SET incarnation=?3 WHERE agent_id=?1 AND kind='skill' AND item_id=?2", params![agent, skill, current])?;
        }
    }
    if detached {
        // Releasing an old installation number doesn't replace the person's choice.
        c.execute(
            "UPDATE agent_configuration SET revision=revision+1,updated_at_ms=?2,
                   updated_by=CASE WHEN ?3 THEN 'system' ELSE updated_by END WHERE agent_id=?1",
            params![agent, now, replaced_persona],
        )?;
    }
    if plan_changed {
        c.execute(
            "INSERT OR IGNORE INTO catalog_plan_pending VALUES (?1)",
            [agent],
        )?;
    }
    Ok(())
}

pub(crate) fn release_hire_fence(
    c: &Connection,
    selections: &Selections,
    agent: &str,
    now: i64,
) -> rusqlite::Result<bool> {
    let fence = c
        .query_row(
            "DELETE FROM agent_catalog_hire_fence WHERE agent_id=?1
         AND (required_generation IS NULL OR required_generation <= ?2)
         RETURNING request_key, package, version",
            params![
                agent,
                i64::try_from(selections.generation).unwrap_or(i64::MAX)
            ],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            },
        )
        .optional()?;
    let Some((key, package, version)) = fence else {
        return Ok(false);
    };
    let moved = selections
        .persona_versions
        .get(&package)
        .is_some_and(|pin| pin != &version);
    let lost = if moved {
        LostPersona::DetachAlways
    } else {
        LostPersona::Detach
    };
    reconcile_persona_and_skills(c, selections, agent, now, lost)?;
    let kept: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM agent_configuration WHERE agent_id=?1 AND persona_id=?2)",
        params![agent, package],
        |r| r.get(0),
    )?;
    if !kept
        || moved
        || selections.detach_personas.contains(&package)
        || !selections.locked.contains_key(&package)
    {
        c.execute(
            "INSERT OR IGNORE INTO catalog_hire_selection_lost VALUES (?1)",
            [&key],
        )?;
    }
    Ok(true)
}
