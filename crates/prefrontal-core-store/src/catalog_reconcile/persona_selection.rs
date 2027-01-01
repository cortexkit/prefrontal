use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

use super::{follows_catalog, hire_in_progress};
use crate::agent_configuration::{AgentConfigurationError, ConfigurationActor};
use crate::agent_registry::{load_agent, AgentRole};
use crate::catalog_flow::rewrite_legacy_flows;
use crate::{agent_move, catalog_plan, AlfonsoCoreStore, CoreStoreError};

pub struct SwitchAgentPersona<'a> {
    pub agent_id: &'a str,
    pub expected: &'a catalog_plan::Inputs,
    pub fallback_persona: &'a str,
    pub persona: &'a str,
    pub incarnation: Option<&'a str>,
    pub local_digest: Option<&'a str>,
    pub builtin_ref: Option<&'a str>,
    pub outgoing_flows: &'a [(&'a str, &'a str)],
    pub incoming_flows: &'a [crate::catalog_flow::ListedFlow],
    pub projection_version: u64,
    pub now: i64,
}

impl AlfonsoCoreStore {
    /// Commits the configured choice without moving the applied persona pointer.
    /// The caller resolves dependencies and flow names from the stated projection.
    pub fn switch_agent_persona(
        &self,
        change: SwitchAgentPersona<'_>,
    ) -> Result<bool, AgentConfigurationError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            // Held until the commit, so that no newer catalog read gets in between.
            let projection = self.read_catalog_projection();
            let switched = self.switch_agent_persona_in(&tx, &change, *projection, &|_| false)?;
            if switched.is_ok() {
                // Creating an agent_runtime row can queue a board generation bump.
                tx.commit_input()?;
            }
            Ok(switched)
        })
        .map_err(AgentConfigurationError::Store)?
    }

    /// The checks and writes of a change of persona, on the caller's transaction.
    /// Of the abilities that the Fonso chose itself, only those stay for which
    /// `keep_ability` returns true. Returns whether the persona changed.
    ///
    /// The caller commits only an `Ok(Ok(_))`, and holds the read lock on the
    /// catalog projection until then.
    pub(crate) fn switch_agent_persona_in(
        &self,
        tx: &Connection,
        change: &SwitchAgentPersona<'_>,
        projection: u64,
        keep_ability: &dyn Fn(&str) -> bool,
    ) -> rusqlite::Result<Result<bool, AgentConfigurationError>> {
        use AgentConfigurationError::Refused;
        let agent = change.agent_id;
        if !load_agent(tx, agent)?.is_some_and(|row| {
            row.terminal.is_none()
                && matches!(
                    row.role,
                    AgentRole::Head | AgentRole::WorkspaceHead | AgentRole::Hiree
                )
        }) {
            return Ok(Err(Refused("agent_not_head")));
        }
        if hire_in_progress(tx, agent)? {
            return Ok(Err(Refused("hire_in_progress")));
        }
        agent_move::agent_write(tx, agent)?;
        if (change.incarnation.is_some()
            || change.local_digest.is_some()
            || !change.outgoing_flows.is_empty())
            && (projection != change.projection_version || projection & 1 != 0)
        {
            let code = if change.incarnation.is_some() {
                "unknown_persona"
            } else {
                "configuration_changed"
            };
            return Ok(Err(Refused(code)));
        }
        let current = catalog_plan::inputs(tx, agent)?;
        if current != *change.expected {
            return Ok(Err(AgentConfigurationError::StaleRevision {
                current_revision: current.revision.unwrap_or(0),
            }));
        }
        if let Some(digest) = change.local_digest {
            let exists = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM private_persona WHERE digest=?1 AND name=?2 AND lineage IS NOT NULL)",
                params![digest, change.persona],
                |row| row.get::<_, bool>(0),
            )?;
            if !exists {
                return Ok(Err(Refused("private_persona_missing")));
            }
        }
        // A hire whose start waits for its persona starts with the one that the person
        // chooses now. This counts even if the catalog put that one in place before.
        tx.execute(
            "UPDATE catalog_hire_deferred_start SET package=?2
             WHERE agent_id=?1 AND package<>?2 AND state IN ('notifying','waiting')",
            params![agent, change.persona],
        )?;
        let selection = tx
            .query_row(
                "SELECT persona_id, persona_incarnation FROM agent_configuration WHERE agent_id=?1 AND autonomy_only=0",
                [agent],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?)),
            )
            .optional()?;
        let (persona, incarnation) = selection
            .as_ref()
            .map_or((change.fallback_persona, None), |(id, incarnation)| {
                (id.as_str(), incarnation.as_deref())
            });
        if current.local_digest.as_deref() == change.local_digest
            && persona == change.persona
            && incarnation == change.incarnation
        {
            return Ok(Ok(false));
        }
        rewrite_legacy_flows(tx, agent, change.outgoing_flows)?;
        if change.incarnation.is_none()
            && change.local_digest.is_none()
            && current.persona_ref.as_deref() != change.builtin_ref
        {
            self.write_agent_persona_ref(tx, agent, change.builtin_ref, change.now)?;
        }
        if let Some(digest) = change.local_digest {
            tx.execute(
                "INSERT INTO private_persona_pin (agent_id,digest) VALUES (?1,?2)
                 ON CONFLICT (agent_id) DO UPDATE SET digest=excluded.digest",
                params![agent, digest],
            )?;
        } else {
            tx.execute("DELETE FROM private_persona_pin WHERE agent_id=?1", [agent])?;
        }
        write_persona_choice(
            tx,
            agent,
            change.persona,
            change.incarnation,
            change.now,
            ConfigurationActor::Person,
        )?;
        reset_persona_choices(tx, agent, keep_ability)?;
        super::persona_missing::close(tx, agent, change.now)?;
        crate::catalog_flow::reconcile(tx, agent, change.incoming_flows, false)?;
        Ok(Ok(true))
    }

    /// Commits flow transitions and each eligible agent's one-time rewrite
    /// before the new flow list is served.
    pub fn reconcile_served_catalog_flows<'a>(
        &self,
        personas: impl IntoIterator<Item = (&'a str, Vec<crate::catalog_flow::ListedFlow>)>,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            for (persona, flows) in personas {
                let agents = {
                    let mut stmt = tx.prepare(
                        "SELECT agent_id FROM agent_configuration WHERE persona_id=?1 AND autonomy_only=0
                         AND agent_id NOT IN (SELECT agent_id FROM private_persona_pin)",
                    )?;
                    let rows = stmt.query_map([persona], |row| row.get::<_, String>(0))?;
                    rows.collect::<Result<Vec<_>, _>>()?
                };
                for agent in agents {
                    if follows_catalog(&tx, &agent)?
                        && !hire_in_progress(&tx, &agent)?
                    {
                        if crate::catalog_flow::rewrite_listed_flows(&tx, &agent, &flows)? {
                            tx.execute(
                                "UPDATE agent_configuration SET revision=revision+1,updated_at_ms=?2,
                                 updated_by='system' WHERE agent_id=?1",
                                params![agent, now],
                            )?;
                        }
                        crate::catalog_flow::reconcile(&tx, &agent, &flows, false)?;
                    }
                }
            }
            tx.commit()
        })
    }
}

pub(super) fn write_persona_choice(
    conn: &Connection,
    agent: &str,
    persona: &str,
    incarnation: Option<&str>,
    now: i64,
    actor: ConfigurationActor,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO agent_configuration
         (agent_id,persona_id,revision,updated_at_ms,updated_by,persona_incarnation,tools_chosen)
         VALUES (?1,?2,1,?3,?4,?5,?6)
         ON CONFLICT(agent_id) DO UPDATE SET persona_id=excluded.persona_id,
         persona_incarnation=excluded.persona_incarnation,revision=revision+1,
         updated_at_ms=excluded.updated_at_ms,updated_by=excluded.updated_by,autonomy_only=0,
         tools_chosen=excluded.tools_chosen",
        params![
            agent,
            persona,
            now,
            actor.as_str(),
            incarnation,
            (actor == ConfigurationActor::Person).then_some(true)
        ],
    )?;
    Ok(())
}

/// Drop the Fonso's own choices of abilities, except those that `keep` names.
pub(super) fn reset_persona_choices(
    conn: &Connection,
    agent: &str,
    keep: &dyn Fn(&str) -> bool,
) -> rusqlite::Result<()> {
    let abilities = conn
        .prepare_cached(
            "SELECT item_id FROM agent_configuration_item WHERE agent_id=?1 AND kind='capability'",
        )?
        .query_map([agent], |row| row.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for ability in abilities.iter().filter(|ability| !keep(ability)) {
        conn.execute(
            "DELETE FROM agent_configuration_item
             WHERE agent_id=?1 AND kind='capability' AND item_id=?2",
            [agent, ability],
        )?;
    }
    mark_plan_pending(conn, agent)
}

pub(super) fn mark_plan_pending(conn: &Connection, agent: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT OR IGNORE INTO catalog_plan_pending VALUES (?1)",
        [agent],
    )?;
    Ok(())
}
