use std::collections::BTreeSet;

use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};

use super::persona_selection::{mark_plan_pending, write_persona_choice};
use super::{hire_in_progress, reconcile_here};
use crate::agent_configuration::{ConfigurationActor, ConfigurationItemKind};
use crate::agent_registry::{load_agent, AgentRole};
use crate::catalog_flow::{self, ListedFlow, Need};
use crate::{catalog_plan, entorhinal_residence, AlfonsoCoreStore, CoreStoreError};

pub const SWE_HEAD_CATALOG_PERSONA: &str = "@cortexkit/persona-swe-head";
pub const SWE_HEAD_CATALOG_REPLACEMENTS: [&str; 2] = [
    "@cortexkit/flow-board-tidy",
    "@cortexkit/flow-docs-proposals",
];

/// Recorded as `last_error_code` on a listed flow that the automatic move, or
/// catalog flow reconciliation, skipped because Automations serves it as a
/// template: it has a setting with no default, so there is no per-Fonso copy
/// to ensure. A Fonso starts an instance of it
/// with `flow.instantiate` when it needs one, under the same catalog install
/// approval.
pub const SWE_HEAD_ROLLOUT_TEMPLATE: &str = "template";

/// Recorded as the move's reason when a pass could not read Automations'
/// `flow.templates`, so it could not tell which listed flows are templates and
/// moved nobody.
pub const SWE_HEAD_ROLLOUT_TEMPLATES_UNREAD: &str = "flow_templates";

pub fn is_replaced_swe_head_builtin_flow(package: &str) -> bool {
    matches!(package, "board-tidy" | "docs-proposals")
}

pub struct RolloutSweHead<'a> {
    pub agent_id: &'a str,
    pub expected: &'a catalog_plan::Inputs,
    pub fallback_persona: &'a str,
    pub incarnation: &'a str,
    pub version: &'a str,
    pub incoming_flows: &'a [ListedFlow],
    /// Listed flows that Automations' `flow.templates` shows taking a setting
    /// with no default. Staging records them as skipped templates and sends
    /// no ensure for them.
    pub template_flows: &'a [String],
    pub item_renames: &'a [(ConfigurationItemKind, &'a str, &'a str)],
    pub projection_version: u64,
    pub now: i64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum SweHeadRolloutOutcome<T = ()> {
    Done(T),
    Skipped,
    Refused(&'static str),
}

#[derive(Debug, PartialEq, Eq)]
pub struct RolloutFlow {
    pub package: String,
    pub generation: i64,
}

/// A refusal that guarantees Basal did not change this copy.
pub struct RolloutEnsureRefusal<'a> {
    pub flow: &'a RolloutFlow,
    pub code: &'a str,
    pub reason: Option<&'a str>,
    pub generation_floor: Option<i64>,
}

impl AlfonsoCoreStore {
    pub fn swe_head_rollout_candidates(
        &self,
    ) -> Result<Vec<(String, Option<i64>)>, CoreStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT a.agent_id, c.revision FROM agent a JOIN entorhinal_residence e USING (agent_id)
                 LEFT JOIN agent_configuration c USING (agent_id)
                 WHERE a.terminal_reason IS NULL AND a.role IN ('head','workspace_head','hiree')
                   AND e.status='held_here' AND coalesce(e.moving,0)=0
                    AND (c.persona_id IS NULL OR c.autonomy_only=1 OR c.persona_id='swe-head')
                   AND NOT EXISTS (SELECT 1 FROM private_persona_pin p WHERE p.agent_id=a.agent_id)
                 ORDER BY a.agent_id",
            )?;
            let agents = stmt.query_map([], |r| Ok((r.get::<_, String>(0)?, r.get(1)?)))?;
            let mut candidates = Vec::new();
            for candidate in agents {
                let (agent, revision) = candidate?;
                if reconcile_here(conn, &agent)? && !hire_in_progress(conn, &agent)? {
                    candidates.push((agent, revision));
                }
            }
            Ok(candidates)
        })
    }

    /// Reserve generations before calling Basal. Until the persona is saved,
    /// only the rollout can send these ensures; normal reconciliation still
    /// sees the built-in persona.
    pub fn stage_swe_head_rollout(
        &self,
        change: &RolloutSweHead<'_>,
    ) -> Result<SweHeadRolloutOutcome<Vec<RolloutFlow>>, CoreStoreError> {
        use SweHeadRolloutOutcome::*;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let agent = change.agent_id;
            let projection = self.read_catalog_projection();
            match check(&tx, change, *projection)? {
                Done(()) => {}
                Skipped => return Ok(Skipped),
                Refused(reason) => {
                    record(&tx, agent, change.now, None, Some(reason))?;
                    tx.commit_input()?;
                    return Ok(Refused(reason));
                }
            }
            if is_staged_swe_head_rollout(&tx, agent)?
                || is_withdrawing_swe_head_rollout(&tx, agent)?
                || has_conflicting_flow_intent(&tx, change)?
            {
                return Ok(Skipped);
            }
            let mut staged = Vec::new();
            for package in default_packages(change) {
                // Reserve above earlier ensures without require_covered, even if they never served.
                catalog_flow::transition(&tx, agent, package, "on")?;
                // A template has no per-Fonso copy to ensure, so record it
                // the way a template refusal is recorded, without asking
                // Automations. The built-in replacements are always ensured:
                // the move retires the built-in copies they replace.
                if change.template_flows.iter().any(|flow| flow == package)
                    && !SWE_HEAD_CATALOG_REPLACEMENTS.contains(&package)
                {
                    catalog_flow::record_skipped_template(&tx, agent, package)?;
                    continue;
                }
                let generation = tx.query_row(
                    "UPDATE agent_catalog_flow_desired SET attempt=0
                     WHERE agent_id=?1 AND package=?2 RETURNING generation",
                    params![agent, package],
                    |r| r.get(0),
                )?;
                staged.push(RolloutFlow {
                    package: package.to_owned(),
                    generation,
                });
            }
            record(&tx, agent, change.now, None, Some("staging"))?;
            tx.execute(
                "UPDATE swe_head_catalog_rollout SET cleanup_state='staging' WHERE agent_id=?1",
                [agent],
            )?;
            tx.commit_input()?;
            Ok(Done(staged))
        })
    }

    /// Record why a pass left this Fonso on the built-in persona before
    /// staging anything. A move still staged or being withdrawn keeps its own
    /// record.
    pub fn record_swe_head_rollout_wait(
        &self,
        agent: &str,
        now: i64,
        reason: &str,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            if !is_staged_swe_head_rollout(&tx, agent)?
                && !is_withdrawing_swe_head_rollout(&tx, agent)?
            {
                record(&tx, agent, now, None, Some(reason))?;
            }
            tx.commit_input()?;
            Ok(())
        })
    }

    /// Only copies that may have reached Basal need a withdrawal after a crash.
    pub fn mark_swe_head_rollout_ensure_sent(
        &self,
        agent: &str,
        flow: &RolloutFlow,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE agent_catalog_flow_desired SET attempt=1
                 WHERE agent_id=?1 AND package=?2 AND generation=?3 AND desired='on'
                   AND pending_request_key IS NULL AND attempt=0
                   AND EXISTS (SELECT 1 FROM swe_head_catalog_rollout
                               WHERE agent_id=?1 AND cleanup_state='staging')",
                params![agent, flow.package, flow.generation],
            )? == 1)
        })
    }

    /// Withdraw one staged copy that Automations refused as a template, and
    /// let the move go on without it. Basal kept no copy, so no removal is
    /// sent. The row is left `absent` rather than `off` so that catalog flow
    /// reconciliation after the move does not turn it back on and send
    /// another ensure that Automations would refuse the same way.
    pub fn skip_swe_head_rollout_template(
        &self,
        agent: &str,
        refusal: &RolloutEnsureRefusal<'_>,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            let floor = refusal.generation_floor.unwrap_or(0);
            Ok(conn.execute(
                "UPDATE agent_catalog_flow_desired SET desired='absent',answered=1,attempt=0,
                     generation=max(generation,?4),last_state=NULL,last_card_id=NULL,last_error_code=?5
                 WHERE agent_id=?1 AND package=?2 AND generation=?3 AND desired='on'
                   AND pending_request_key IS NULL
                   AND EXISTS (SELECT 1 FROM swe_head_catalog_rollout
                               WHERE agent_id=?1 AND cleanup_state='staging')",
                params![
                    agent,
                    refusal.flow.package,
                    refusal.flow.generation,
                    floor,
                    SWE_HEAD_ROLLOUT_TEMPLATE
                ],
            )? == 1)
        })
    }

    /// Commit the selection only after Basal has confirmed every staged copy
    /// under the catalog install approval, and none of the head inputs changed.
    /// A listed flow the move skipped as a template counts as handled, but
    /// both built-in replacements must have a confirmed copy.
    pub fn rollout_swe_head_persona(
        &self,
        change: &RolloutSweHead<'_>,
        covered: &[(RolloutFlow, Option<u64>)],
    ) -> Result<SweHeadRolloutOutcome, CoreStoreError> {
        use SweHeadRolloutOutcome::*;
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let agent = change.agent_id;
            let projection = self.read_catalog_projection();
            let check = check(&tx, change, *projection)?;
            if check != Done(()) {
                return Ok(check);
            }
            let defaults: BTreeSet<&str> = default_packages(change).collect();
            let skipped: Vec<String> = skipped_templates(&tx, agent)?
                .into_iter()
                .filter(|package| defaults.contains(package.as_str()))
                .collect();
            let handled: BTreeSet<&str> = covered
                .iter()
                .map(|(flow, _)| flow.package.as_str())
                .chain(skipped.iter().map(String::as_str))
                .collect();
            if !is_staged_swe_head_rollout(&tx, agent)?
                || handled != defaults
                || covered.len() + skipped.len() != defaults.len()
                || !SWE_HEAD_CATALOG_REPLACEMENTS
                    .iter()
                    .all(|package| covered.iter().any(|(flow, _)| flow.package == *package))
            {
                return Ok(Refused("rollout_flows_changed"));
            }
            for (flow, seq) in covered {
                if !catalog_flow::settle_staged_rollout_flow(&tx, agent, flow, *seq)? {
                    return Ok(Refused("rollout_flows_changed"));
                }
            }
            for &(kind, old, new) in change.item_renames {
                if tx.execute(
                    "UPDATE agent_configuration_item SET item_id=?4, legacy_catalog_flow=0
                     WHERE agent_id=?1 AND kind=?2 AND item_id=?3",
                    params![agent, kind.as_str(), old, new],
                )? != 1
                {
                    return Ok(Refused("configuration_changed"));
                }
            }
            write_persona_choice(
                &tx,
                agent,
                SWE_HEAD_CATALOG_PERSONA,
                Some(change.incarnation),
                change.now,
                ConfigurationActor::System,
            )?;
            mark_plan_pending(&tx, agent)?;
            // Catalog sweeps must not reinterpret old flow choices just
            // because the automatic move added a catalog persona selection.
            catalog_flow::mark_legacy_flow_rewrite_handled(&tx, agent)?;
            record(&tx, agent, change.now, Some(change.version), None)?;
            crate::flow_instance::sync_swe_head_builtin_declarations_in_connection(
                &tx, agent, change.now,
            )?;
            tx.commit_input()?;
            Ok(Done(()))
        })
    }

    pub fn staged_swe_head_rollouts(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT agent_id FROM swe_head_catalog_rollout
                 WHERE cleanup_state IS NOT NULL
                    OR (flow_error_code IS NULL AND reason IN ('staging','withdrawing'))
                 ORDER BY agent_id",
            )?;
            let rows = stmt.query_map([], |r| r.get(0))?;
            rows.collect()
        })
    }

    /// A saved catalog selection may retire the old copies before the runner
    /// applies its plan, but only if the rollout itself confirmed coverage.
    pub fn has_covered_swe_head_rollout(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| was_swe_head_rollout(conn, agent))
    }

    /// Only match the attested legacy board-tidy copy, not catalog copies or
    /// other flows that happen to read the same board.
    pub fn is_retired_swe_head_board_reader(
        &self,
        agent: &str,
        flow_id: &str,
    ) -> Result<bool, CoreStoreError> {
        if !flow_id.starts_with("board-tidy_")
            || flow_id != crate::flow_instance::instance_flow_id("board-tidy", agent)
        {
            return Ok(false);
        }
        self.has_covered_swe_head_rollout(agent)
    }

    pub fn swe_head_builtin_retirement_pending(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| {
            Ok(was_swe_head_rollout(conn, agent)? && builtin_retirement_pending(conn, agent)?)
        })
    }

    pub fn has_swe_head_builtin_copies(&self, agent: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|conn| builtin_retirement_pending(conn, agent))
    }

    /// A process that stopped just after saving the selection may not yet
    /// have reconciled the old copies. Resume those retirements on startup.
    pub fn pending_swe_head_builtin_retirements(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT r.agent_id FROM swe_head_catalog_rollout r
                 JOIN agent_configuration c USING (agent_id)
                 JOIN entorhinal_residence e USING (agent_id) JOIN agent a USING (agent_id)
                  WHERE r.covered=1 AND c.autonomy_only=0 AND c.persona_id=?1 AND e.status='held_here'
                   AND coalesce(e.moving,0)=0 AND a.terminal_reason IS NULL ORDER BY r.agent_id",
            )?;
            let agents = stmt.query_map([SWE_HEAD_CATALOG_PERSONA], |r| r.get::<_, String>(0))?;
            let mut pending = Vec::new();
            for agent in agents {
                let agent = agent?;
                if reconcile_here(conn, &agent)? && builtin_retirement_pending(conn, &agent)? {
                    pending.push(agent);
                }
            }
            Ok(pending)
        })
    }

    /// Recover a staged rollout whose outcome might have been lost.
    pub fn abort_swe_head_rollout(&self, agent: &str, now: i64) -> Result<(), CoreStoreError> {
        self.abort_swe_head_rollout_with_refusal(agent, now, None)
    }

    /// Preserve a definite refusal and withdraw only copies the rollout could
    /// have changed. Catalog flow reconciliation sends the removals to Basal.
    pub fn abort_swe_head_rollout_with_refusal(
        &self,
        agent: &str,
        now: i64,
        refusal: Option<RolloutEnsureRefusal<'_>>,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            if is_staged_swe_head_rollout(&tx, agent)? {
                let tracked = tx.query_row(
                    "SELECT cleanup_state IS 'staging' FROM swe_head_catalog_rollout WHERE agent_id=?1",
                    [agent], |row| row.get::<_, bool>(0),
                )?;
                catalog_flow::withdraw_staged_rollout_flows(&tx, agent, tracked, refusal.as_ref())?;
                let reason = refusal.as_ref().map_or("withdrawn", |r| r.reason.unwrap_or(r.code));
                record(&tx, agent, now, None, Some(reason))?;
                tx.execute(
                    "UPDATE swe_head_catalog_rollout
                     SET cleanup_state='withdrawing',flow_package=?2,flow_error_code=?3 WHERE agent_id=?1",
                    params![agent, refusal.as_ref().map(|r| r.flow.package.as_str()), refusal.as_ref().map(|r| r.code)],
                )?;
            }
            finish_swe_head_rollout_withdrawal(&tx, agent)?;
            tx.commit_input()?;
            Ok(())
        })
    }
}

pub(crate) fn is_withdrawing_swe_head_rollout(
    conn: &Connection,
    agent: &str,
) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM swe_head_catalog_rollout r JOIN agent_catalog_flow_desired d USING (agent_id)
         WHERE r.agent_id=?1 AND (r.cleanup_state='withdrawing' OR
              (r.cleanup_state IS NULL AND r.flow_error_code IS NULL AND r.reason='withdrawing'))
           AND d.desired='off' AND NOT d.answered)",
        [agent], |r| r.get(0),
    )
}

pub(crate) fn finish_swe_head_rollout_withdrawal(
    conn: &Connection,
    agent: &str,
) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE swe_head_catalog_rollout
         SET cleanup_state=NULL,reason=CASE WHEN cleanup_state IS NULL THEN 'withdrawn' ELSE reason END
         WHERE agent_id=?1 AND (cleanup_state='withdrawing' OR
              (cleanup_state IS NULL AND flow_error_code IS NULL AND reason='withdrawing'))
         AND NOT EXISTS (SELECT 1 FROM agent_catalog_flow_desired d
             WHERE d.agent_id=?1 AND d.desired='off' AND NOT d.answered)",
        [agent],
    )?;
    Ok(())
}

/// Staging turns every listed flow back on unless it marks the flow as a
/// template itself, so during a staged move a listed flow carries this mark
/// only if staging or [`AlfonsoCoreStore::skip_swe_head_rollout_template`]
/// set it. Marks left on flows the persona no longer lists are filtered out by
/// the caller.
fn skipped_templates(conn: &Connection, agent: &str) -> rusqlite::Result<Vec<String>> {
    let mut stmt = conn.prepare_cached(
        "SELECT package FROM agent_catalog_flow_desired
         WHERE agent_id=?1 AND desired='absent' AND last_error_code=?2",
    )?;
    let rows = stmt.query_map(params![agent, SWE_HEAD_ROLLOUT_TEMPLATE], |r| r.get(0))?;
    rows.collect()
}

fn default_packages<'a>(change: &RolloutSweHead<'a>) -> impl Iterator<Item = &'a str> {
    change
        .incoming_flows
        .iter()
        .filter(|flow| flow.need != Need::Optional)
        .map(|flow| flow.package.as_str())
}

fn has_conflicting_flow_intent(
    conn: &Connection,
    change: &RolloutSweHead<'_>,
) -> rusqlite::Result<bool> {
    // An abort leaves explicitly checked copies and those an ability brings
    // alone. Only those that have settled and won't be staged can already be on
    // when the rollout starts.
    let mut stmt = conn.prepare_cached(
        "SELECT d.package, d.pending_request_key IS NOT NULL,
                d.answered AND (EXISTS(SELECT 1 FROM agent_configuration_item i
                    WHERE i.agent_id=d.agent_id AND i.kind='flow' AND i.item_id=d.package AND i.checked=1)
                  OR EXISTS(SELECT 1 FROM agent_ability_flow f
                    WHERE f.agent_id=d.agent_id AND f.package=d.package))
         FROM agent_catalog_flow_desired d
         WHERE d.agent_id=?1 AND (d.desired='on' OR d.pending_request_key IS NOT NULL)",
    )?;
    let rows = stmt.query_map([change.agent_id], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, bool>(1)?,
            r.get::<_, bool>(2)?,
        ))
    })?;
    for row in rows {
        let (package, pending, settled_pick) = row?;
        if pending || !settled_pick || default_packages(change).any(|p| p == package) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn check(
    conn: &Connection,
    change: &RolloutSweHead<'_>,
    projection: u64,
) -> rusqlite::Result<SweHeadRolloutOutcome> {
    use SweHeadRolloutOutcome::*;
    let agent = change.agent_id;
    if !load_agent(conn, agent)?.is_some_and(|row| {
        row.terminal.is_none()
            && matches!(
                row.role,
                AgentRole::Head | AgentRole::WorkspaceHead | AgentRole::Hiree
            )
    }) || entorhinal_residence::not_held_here(conn, agent)?
        || hire_in_progress(conn, agent)?
    {
        return Ok(Skipped);
    }
    let Some(moving) = conn.query_row(
        "SELECT coalesce(moving,0) FROM entorhinal_residence WHERE agent_id=?1 AND status='held_here'",
        [agent], |r| r.get::<_, bool>(0),
    ).optional()? else {
        return Ok(Skipped);
    };
    let current = catalog_plan::inputs(conn, agent)?;
    let persona = conn
        .query_row(
            "SELECT persona_id FROM agent_configuration WHERE agent_id=?1 AND autonomy_only=0",
            [agent],
            |r| r.get::<_, String>(0),
        )
        .optional()?;
    Ok(
        if persona.as_deref().unwrap_or(change.fallback_persona) != "swe-head"
            || current.local_digest.is_some()
        {
            Skipped
        } else if projection != change.projection_version || projection & 1 != 0 {
            Refused("projection_changed")
        } else if current != *change.expected {
            Refused("configuration_changed")
        } else if moving || !reconcile_here(conn, agent)? {
            Refused("agent_moving")
        } else {
            Done(())
        },
    )
}

pub(crate) fn is_staged_swe_head_rollout(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM swe_head_catalog_rollout WHERE agent_id=?1
         AND (cleanup_state='staging' OR (cleanup_state IS NULL AND flow_error_code IS NULL AND reason='staging')))",
        [agent], |r| r.get(0),
    )
}

pub(crate) fn was_swe_head_rollout(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM swe_head_catalog_rollout r JOIN agent_configuration c USING (agent_id)
         WHERE r.agent_id=?1 AND r.covered=1 AND c.autonomy_only=0 AND c.persona_id=?2)",
        params![agent, SWE_HEAD_CATALOG_PERSONA], |r| r.get(0),
    )
}

fn builtin_retirement_pending(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM flow_instance WHERE agent_id=?1 AND package IN ('board-tidy','docs-proposals')
                  AND (declared_version IS NOT NULL OR confirmed_version IS NOT NULL OR marker_op IS NOT NULL)
             UNION ALL SELECT 1 FROM persona_flow_binding WHERE agent_id=?1
                  AND package IN ('board-tidy','docs-proposals','cortexkit--flow-docs-proposals'))",
        [agent], |r| r.get(0),
    )
}

fn record(
    conn: &Connection,
    agent: &str,
    now: i64,
    version: Option<&str>,
    reason: Option<&str>,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO swe_head_catalog_rollout(agent_id,at_ms,persona_version,reason,covered) VALUES (?1,?2,?3,?4,?5)
         ON CONFLICT(agent_id) DO UPDATE SET at_ms=excluded.at_ms,
         persona_version=excluded.persona_version,reason=excluded.reason,covered=excluded.covered,
         cleanup_state=NULL,flow_package=NULL,flow_error_code=NULL",
        params![agent, now, version, reason, version.is_some()],
    )?;
    Ok(())
}
