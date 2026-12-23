use super::DelegatedWorkKind;
use crate::ask::hire_decision::has_hire_retire_cleanup;
use crate::hire_request::has_retired_hire_request;
use crate::runner_head::switch_harness::app::has_retired_app_switch;
use crate::{AlfonsoCoreStore, CoreStoreError};
use cortexkit_role_agent_orchestrator::{params::CancelParams, replies::ItemState};
use rusqlite::{params, Connection, OptionalExtension};

#[cfg(test)]
mod tests;

const RETIRED_OPEN_WORK: &str = include_str!("retired_open_work.sql");
const USER_ASKS: &str = include_str!("retired_user_asks.sql");
const RETIREMENT_RECEIPT: &str = "SELECT recorded_at_ms FROM agent_identity_terminal_receipt
    WHERE agent_id=?1 AND terminal_reason IN ('retired','deleted')";
const UNRECORDED_COMPLETION: &str =
    "SELECT agent_id, recorded_at_ms FROM agent_identity_terminal_receipt
    WHERE agent_id=?1 AND recorded_at_ms=?2 AND terminal_reason IN ('retired','deleted')
    AND NOT EXISTS (SELECT 1 FROM retired_agent_cleanup_done
                    WHERE agent_id=?1 AND receipt_recorded_at_ms=?2)";

pub struct RetiredAgentCleanup {
    pub work: Vec<RetiredWork>,
    pub user_asks: Vec<(String, String)>,
    pub receipt_recorded_at_ms: Option<i64>,
}

fn has_rows(conn: &Connection, sql: &str, agent: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(&format!("SELECT EXISTS({sql})"))?
        .query_row([agent], |row| row.get(0))
}

pub struct RetiredWork {
    pub id: String,
    pub action: RetiredWorkAction,
}

pub enum RetiredWorkAction {
    CancelWorker,
    CloseWorkerQuestion { task_id: String },
    DiscardDelivery { task_id: String },
    CancelSidekick,
    StopEndedHeadSidekick,
    CancelConsult,
    CancelCampaign,
    CancelModuleWork { module_id: String, instance: String },
}

impl AlfonsoCoreStore {
    /// The receipt is written in the same transaction that applies Entorhinal's
    /// retirement of the agent and ends its residence. A former head can need cleanup even without a runner.
    pub fn retired_agents_for_cleanup(&self) -> Result<Vec<String>, CoreStoreError> {
        if !self.is_agent_identity_cut() {
            return Ok(Vec::new());
        }
        self.with_read(|conn| {
            let mut query = conn.prepare_cached(
                "SELECT r.agent_id, d.agent_id IS NOT NULL
                 FROM agent_identity_terminal_receipt AS r
                 LEFT JOIN retired_agent_cleanup_done AS d
                   ON d.agent_id=r.agent_id AND d.receipt_recorded_at_ms=r.recorded_at_ms
                 WHERE r.terminal_reason IN ('retired','deleted') ORDER BY r.agent_id",
            )?;
            let mut pending = Vec::new();
            for row in query.query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, bool>(1)?))
            })? {
                let (agent, completed) = row?;
                // A receipt match skips cleanup, but cannot rule out work that arrived later.
                // Probe the same actionable rows as cleanup, starting at this agent's keys.
                if !completed
                    || has_rows(conn, RETIRED_OPEN_WORK, &agent)?
                    || has_rows(conn, USER_ASKS, &agent)?
                    || has_retired_app_switch(conn, &agent)?
                    || has_retired_hire_request(conn, &agent)?
                    || has_hire_retire_cleanup(conn, &agent)?
                {
                    pending.push(agent);
                }
            }
            Ok(pending)
        })
    }

    pub fn record_retired_agent_cleanup(
        &self,
        agent: &str,
        receipt_recorded_at_ms: i64,
    ) -> Result<(), CoreStoreError> {
        let args = params![agent, receipt_recorded_at_ms];
        if !self.with_read(|conn| {
            conn.prepare_cached(&format!("SELECT EXISTS({UNRECORDED_COMPLETION})"))?
                .query_row(args, |row| row.get::<_, bool>(0))
        })? {
            return Ok(());
        }
        // The receipt can change while async cancellation is in flight. Mark only
        // the incarnation that was read before cleanup began.
        self.with_conn(|conn| {
            conn.prepare_cached(&format!(
                "INSERT INTO retired_agent_cleanup_done(agent_id, receipt_recorded_at_ms)
                 {UNRECORDED_COMPLETION}
                 ON CONFLICT(agent_id) DO UPDATE SET receipt_recorded_at_ms=excluded.receipt_recorded_at_ms"
            ))?
            .execute(args)?;
            Ok(())
        })
    }

    pub fn retired_agent_cleanup(
        &self,
        agent: &str,
    ) -> Result<RetiredAgentCleanup, CoreStoreError> {
        self.with_read(|conn| {
            let receipt_recorded_at_ms = if self.is_agent_identity_cut() {
                conn.prepare_cached(RETIREMENT_RECEIPT)?
                    .query_row([agent], |row| row.get(0))
                    .optional()?
            } else {
                None
            };
            let mut work: Vec<_> = conn
                .prepare_cached(RETIRED_OPEN_WORK)?
                .query_map([agent], |row| {
                    let action = match row.get::<_, DelegatedWorkKind>(0)? {
                        DelegatedWorkKind::Worker => RetiredWorkAction::CancelWorker,
                        DelegatedWorkKind::WorkerQuestion => {
                            RetiredWorkAction::CloseWorkerQuestion {
                                task_id: row.get(2)?,
                            }
                        }
                        DelegatedWorkKind::DeliveryReview => RetiredWorkAction::DiscardDelivery {
                            task_id: row.get(2)?,
                        },
                        DelegatedWorkKind::Sidekick => RetiredWorkAction::CancelSidekick,
                        DelegatedWorkKind::Consult => RetiredWorkAction::CancelConsult,
                        DelegatedWorkKind::Campaign => RetiredWorkAction::CancelCampaign,
                        DelegatedWorkKind::ModuleWork => RetiredWorkAction::CancelModuleWork {
                            module_id: row.get(3)?,
                            instance: row.get(4)?,
                        },
                    };
                    Ok(RetiredWork {
                        id: row.get(1)?,
                        action,
                    })
                })?
                .collect::<rusqlite::Result<_>>()?;
            // Removing a head scope ends its awaited rows in the identity
            // transaction, but any live sidekick handlers still need a stop.
            if let Some(recorded_at_ms) = receipt_recorded_at_ms {
                let mut ended_sidekicks = conn.prepare_cached(
                    "SELECT w.work_key FROM session_scope AS h INDEXED BY session_scope_agent_idx
                     CROSS JOIN awaited_work AS w INDEXED BY awaited_work_owner
                       ON w.owner_kind='head' AND w.owner_id=h.scope_ref
                     WHERE h.agent_id=?1 AND h.kind='head' AND h.removed_at=?2 AND w.module_id='prefrontal'
                       AND w.state='session_ended' AND w.ended_at_ms=h.removed_at",
                )?;
                for sidekick in ended_sidekicks.query_map(params![agent, recorded_at_ms], |row| row.get(0))? {
                    work.push(RetiredWork {
                        id: sidekick?,
                        action: RetiredWorkAction::StopEndedHeadSidekick,
                    });
                }
            }
            let user_asks = conn
                .prepare_cached(USER_ASKS)?
                .query_map([agent], |row| Ok((row.get(0)?, row.get(1)?)))?
                .collect::<rusqlite::Result<_>>()?;
            Ok(RetiredAgentCleanup { work, user_asks, receipt_recorded_at_ms })
        })
    }

    pub fn cancel_retired_module_work(
        &self,
        module_id: &str,
        instance: &str,
        key: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.cancel_awaited_work(module_id, &CancelParams::new(instance, key), now)?
            .map(|reply| reply.item.state == ItemState::Cancelled)
            .map_err(|refusal| CoreStoreError::new(format!("{refusal:?}")))
    }

    /// Worker or consult cancellation normally closes its questions. Close only
    /// a question that survived that transition, never one whose work is live.
    pub fn close_retired_worker_question(
        &self,
        id: &str,
        task_id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_board_input(|conn| {
            let pending: bool = conn.prepare_cached(
                "SELECT EXISTS(SELECT 1 FROM ask_requests
                 WHERE request_id=?1 AND task_id=?2 AND recipient_kind='parent_session'
                   AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL
                   AND consumed_at IS NULL
                   AND NOT EXISTS(SELECT 1 FROM manager_task WHERE background_task_id=?2
                       AND COALESCE(task_state,status_snapshot) NOT IN ('completed','error','cancelled','interrupt'))
                   AND NOT EXISTS(SELECT 1 FROM consult WHERE consult_id=?2
                       AND phase NOT IN ('done','failed','superseded')))",
            )?.query_row(params![id, task_id], |row| row.get(0))?;
            if pending {
                crate::ask::withdraw_asks_conn(conn, &[id.to_owned()], now)?;
            }
            Ok(pending)
        })
    }
}
