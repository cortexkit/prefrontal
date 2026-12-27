use rusqlite::{Connection, OptionalExtension, TransactionBehavior};

use super::{marker, notices, RestoreAbortAnswer, RestoreStep, RestoredSwitch};
use crate::runner_head::switch_harness::{self, HarnessSwitch, SwitchPhase};
use crate::{AlfonsoCoreStore, CoreStoreError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreChatRoute {
    pub harness: String,
    pub session: String,
    pub runner: Option<String>,
}

impl From<&crate::runner_head::RunnerHeadBinding> for RestoreChatRoute {
    fn from(binding: &crate::runner_head::RunnerHeadBinding) -> Self {
        Self {
            harness: binding.harness.clone(),
            session: binding.native_session.clone(),
            runner: Some(binding.runner_module.clone()),
        }
    }
}

#[derive(Debug)]
pub struct RestoreChatAgent {
    pub current: Option<RestoreChatRoute>,
    // Newest first: a later rollback can make an earlier destination current again.
    pub switches: Vec<HarnessSwitch>,
}

const LOCAL_FONSOS: &str = concat!(
    " FROM agent a LEFT JOIN entorhinal_residence e USING(agent_id)
      WHERE a.terminal_reason IS NULL AND a.role IN ",
    crate::agent_registry::fonso_roles_sql!(),
    " AND coalesce(e.status,'') NOT IN ('held_elsewhere','archived')
      AND NOT EXISTS(SELECT 1 FROM agent_move_tombstone t WHERE t.agent_id=a.agent_id)
      AND EXISTS(SELECT 1 FROM module_config c, json_each(c.value_json,'$.fonsos') f
                 WHERE c.key='restored' AND f.value=a.agent_id)
      AND (e.status='held_here' OR a.residence_machine_id=(
          SELECT machine_id FROM machine_binding WHERE binding_kind='local'))"
);

impl AlfonsoCoreStore {
    pub fn restored_chat_agents(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare_cached(&format!("SELECT a.agent_id {LOCAL_FONSOS}"))?
                .query_map([], |row| row.get(0))?
                .collect()
        })
    }

    pub fn restored_chat_agent(
        &self,
        agent: &str,
    ) -> Result<Option<RestoreChatAgent>, CoreStoreError> {
        self.with_read(|conn| {
            let Some(current) = current_chat(conn, agent)? else { return Ok(None) };
            let rows = conn.prepare_cached(
                "SELECT s.switch_id FROM runner_head_harness_switch s
                  WHERE s.agent_id=?1 AND (s.phase='committed' OR
                        (s.origin='app' AND s.phase='open' AND json_extract(s.abort_detail_json,'$.reason')='computer_replaced') OR
                        (s.phase='aborted' AND EXISTS (SELECT 1 FROM module_config c,
                            json_each(c.value_json,'$.chats.switches') p
                            WHERE c.key='restored' AND p.key=s.switch_id AND p.value='abort')))
                  ORDER BY s.rowid DESC",
            )?.query_map([agent], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()?;
            let switches = rows.iter().filter_map(|id| switch_harness::load(conn, id).transpose())
                .collect::<rusqlite::Result<_>>()?;
            Ok(Some(RestoreChatAgent { current, switches }))
        })
    }

    // All changes to the decision and the binding commit before its RPC. A restart
    // can never turn an ambiguous outcome of leave into an abort, or vice versa.
    pub fn record_restored_switch(
        &self,
        run: &str,
        id: &str,
        next: RestoredSwitch,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            use RestoredSwitch::*;
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let Some(mut restored) = pending_marker(&tx, run)? else {
                return Ok(false);
            };
            let prior = restored.chats.switches.get(id).copied();
            if !matches!(
                (prior, next),
                (None, Leave | Abort | Missing | Kept)
                    | (Some(Leave), Left)
                    | (Some(Abort), TakenBack | Missing)
            ) {
                return Ok(false);
            }
            let Some(row) = switch_harness::load(&tx, id)? else {
                return Ok(false);
            };
            let agent = &row.source.agent_id;
            let Some(current) = current_chat(&tx, agent)? else {
                return Ok(false);
            };
            if next == Abort {
                let Some(destination) = &row.destination else {
                    return Ok(false);
                };
                if row.phase != SwitchPhase::Committed
                    || current.as_ref() != Some(&destination.into())
                    || !self.take_back_restored_switch(&tx, &row, now)?
                {
                    return Ok(false);
                }
            }
            if next == Missing {
                notices::missing_chat(&tx, run, agent, now)?;
                restored
                    .chats
                    .agents
                    .insert(agent.clone(), RestoreAbortAnswer::SessionUnknown);
            } else if next == TakenBack {
                notices::chat(&tx, run, agent, now)?;
            }
            restored.chats.switches.insert(id.into(), next);
            marker::write(&tx, &restored, now)?;
            tx.commit_at(now)?;
            Ok(true)
        })
    }

    /// Record the attempt before calling the runner. After a lost reply, an
    /// empty runner response can mean the first call already lifted the hold.
    pub fn begin_restored_chat_abort(
        &self,
        run: &str,
        agent: &str,
        route: &RestoreChatRoute,
        now: i64,
    ) -> Result<Option<bool>, CoreStoreError> {
        self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let Some(mut restored) = pending_marker(&tx, run)? else {
                return Ok(None);
            };
            if restored.chats.agents.contains_key(agent)
                || current_chat(&tx, agent)?.flatten().as_ref() != Some(route)
            {
                return Ok(None);
            }
            let repeat = !restored.chats.abort_started.insert(agent.into());
            if !repeat {
                marker::write(&tx, &restored, now)?;
            }
            tx.commit()?;
            Ok(Some(repeat))
        })
    }

    pub fn record_restored_chat_answer(
        &self,
        run: &str,
        agent: &str,
        route: Option<&RestoreChatRoute>,
        answer: RestoreAbortAnswer,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        let recorded = self.with_conn_mut(|conn| {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let Some(mut restored) = pending_marker(&tx, run)? else {
                return Ok(false);
            };
            if restored.chats.agents.contains_key(agent)
                || !current_chat(&tx, agent)?.is_some_and(|current| current.as_ref() == route)
            {
                return Ok(false);
            }
            match answer {
                RestoreAbortAnswer::Frozen
                | RestoreAbortAnswer::Left
                | RestoreAbortAnswer::LiftedOnRetry => {
                    notices::chat(&tx, run, agent, now)?;
                }
                RestoreAbortAnswer::SessionUnknown => notices::missing_chat(&tx, run, agent, now)?,
                RestoreAbortAnswer::NothingHeld => (),
            }
            if answer != RestoreAbortAnswer::SessionUnknown {
                crate::inbox::supply_changed::restored_chat_ready(&tx, agent, now)?;
            }
            restored.chats.abort_started.remove(agent);
            restored.chats.agents.insert(agent.into(), answer);
            marker::write(&tx, &restored, now)?;
            tx.commit()?;
            Ok(true)
        })?;
        // Restore marker writes don't feed the inbox owner. The chat can open
        // without changing a notice, a binding, or any of the owner's tables.
        if recorded && answer != RestoreAbortAnswer::SessionUnknown {
            self.background_pass_changed(crate::background_pass::PassOwner::Inbox)?;
        }
        Ok(recorded)
    }
}

fn pending_marker(conn: &Connection, run: &str) -> rusqlite::Result<Option<marker::RestoreMarker>> {
    Ok(marker::read(conn)?.filter(|m| m.run == run && !m.is_done(RestoreStep::Chats)))
}

// The outer option is residency; the inner one is whether it names a session.
fn current_chat(
    conn: &Connection,
    agent: &str,
) -> rusqlite::Result<Option<Option<RestoreChatRoute>>> {
    let address: Option<(Option<String>, Option<String>, Option<String>)> = conn.prepare_cached(&format!(
        "SELECT a.residence_harness, json_extract(a.residence_address_json,'$.session'), (
           SELECT b.runner_module FROM runner_head_binding b WHERE b.agent_id=a.agent_id
            AND b.harness=a.residence_harness AND b.native_session=json_extract(a.residence_address_json,'$.session')
         ) {LOCAL_FONSOS} AND a.agent_id=?1"
    ))?.query_row([agent], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?))).optional()?;
    Ok(address.map(|(harness, session, runner)| {
        harness
            .zip(session)
            .map(|(harness, session)| RestoreChatRoute {
                harness,
                session,
                runner,
            })
    }))
}
