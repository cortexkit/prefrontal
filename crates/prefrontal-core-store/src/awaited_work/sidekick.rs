use cortexkit_role_agent_orchestrator::{
    errors::{Code, Refusal},
    params::OpenParams,
    replies::ItemReply,
};
pub use cortexkit_role_agent_orchestrator::{
    params::{FinishParams, Outcome},
    replies::ItemState,
};
use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};

use super::{open_for_owner, AwaitedWorkOwner, AwaitedWorkWrite};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// The module id of every sidekick request's `awaited_work` row.
pub const MODULE: &str = "prefrontal";

#[derive(Debug)]
pub struct SidekickRecovery {
    pub key: String,
    pub session: Option<String>,
    pub harness: Option<String>,
    pub request_json: Option<String>,
    pub caller_directory: Option<String>,
}

#[derive(Debug)]
pub struct SidekickItem {
    pub state: ItemState,
    pub summary: Option<String>,
    pub more: Option<String>,
    pub worker_owned: bool,
    pub context: SidekickRequestContext,
    pub opened_at_ms: i64,
    pub ended_at_ms: Option<i64>,
    pub delivered_at_ms: Option<i64>,
    pub inline: bool,
}

pub struct HeadSidekickListRow {
    pub request_id: String,
    pub title: String,
    pub status: String,
    pub started_at_ms: i64,
    pub can_wait: bool,
}

#[derive(Debug)]
pub struct SidekickRequestContext {
    pub asker: String,
    pub question: Option<String>,
}

impl SidekickRequestContext {
    fn new(kind: &str, owner: &str, request: Option<String>) -> Self {
        let question = task_questions(request.as_deref())
            .into_iter()
            .next()
            .flatten();
        Self {
            asker: if kind == "worker" { owner } else { "head" }.into(),
            question,
        }
    }
}

pub(crate) fn task_questions(request: Option<&str>) -> Vec<Option<String>> {
    let tasks = request.and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok());
    tasks
        .as_ref()
        .and_then(|tasks| tasks.get("tasks").unwrap_or(tasks).as_array())
        .into_iter()
        .flatten()
        .map(|task| {
            task[task_lane(task)?]
                .as_str()?
                .trim()
                .lines()
                .next()
                .map(str::to_owned)
        })
        .collect()
}

pub(crate) fn task_lane(task: &serde_json::Value) -> Option<&'static str> {
    ["explore", "map", "review"]
        .into_iter()
        .find(|key| task[*key].is_string())
}

pub(crate) fn sidekick_request_context(
    conn: &Connection,
    key: &str,
) -> rusqlite::Result<Option<SidekickRequestContext>> {
    let detached = conn.query_row(
        "SELECT owner_kind, owner_id, COALESCE(request_json,(SELECT request FROM agent_sidekick_work WHERE request_id=?1))
         FROM awaited_work WHERE module_id='prefrontal' AND work_key=?1",
        [key],
        |row| Ok(SidekickRequestContext::new(&row.get::<_, String>(0)?, &row.get::<_, String>(1)?, row.get(2)?)),
    ).optional()?;
    if detached.is_some() {
        return Ok(detached);
    }
    // A still-attached call has a recorded request but no awaited-work owner.
    // Its tool-call ledger can link it back to the worker that opened it.
    let worker = key.starts_with("sk_worker_");
    conn.query_row(
        "SELECT request, CASE WHEN ?2 THEN (
            SELECT COALESCE(t.background_task_id,s.task_id) FROM worker_tool_call l
            LEFT JOIN manager_task t ON t.session_id=l.session_id
            LEFT JOIN session_scope s ON s.bound_session=l.session_id AND s.removed_at IS NULL
            WHERE l.request_id=?1 AND COALESCE(t.background_task_id,s.task_id) IS NOT NULL LIMIT 1
         ) END FROM agent_sidekick_work WHERE request_id=?1",
        params![key, worker],
        |row| {
            Ok(SidekickRequestContext::new(
                if worker { "worker" } else { "head" },
                row.get::<_, Option<String>>(1)?
                    .as_deref()
                    .unwrap_or_default(),
                row.get(0)?,
            ))
        },
    )
    .optional()
}

pub enum SidekickRead {
    Missing,
    Forbidden,
    Owned(SidekickItem),
}

pub enum SidekickCallerState {
    Unbound,
    Live(String),
    Ended,
}

impl AlfonsoCoreStore {
    pub fn recent_head_sidekicks(
        &self,
        agent: &str,
        scope_ref: &str,
        since_ms: i64,
        limit: usize,
    ) -> Result<Vec<HeadSidekickListRow>, CoreStoreError> {
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        self.with_read(|conn| {
            // Worker requests inherit their head's agent for attribution, but
            // are issued as sk_worker_ IDs rather than head request IDs.
            let mut stmt = conn.prepare_cached(
                "SELECT s.request_id, s.title, COALESCE(w.state, s.status),
                        s.started_at_ms, w.work_key IS NOT NULL
                 FROM agent_sidekick_work s
                 LEFT JOIN awaited_work w ON w.module_id=?5 AND w.work_key=s.request_id
                     AND w.owner_kind='head' AND w.owner_id=?2
                 WHERE s.agent_id=?1 AND s.started_at_ms>=?3
                   AND length(s.request_id)=35 AND s.request_id GLOB 'sk_*'
                   AND substr(s.request_id,4) NOT GLOB '*[^0-9a-f]*'
                 ORDER BY s.started_at_ms DESC, s.request_id DESC LIMIT ?4",
            )?;
            let rows = stmt.query_map(params![agent, scope_ref, since_ms, limit, MODULE], |r| {
                Ok(HeadSidekickListRow {
                    request_id: r.get(0)?,
                    title: r.get(1)?,
                    status: r.get(2)?,
                    started_at_ms: r.get(3)?,
                    can_wait: r.get(4)?,
                })
            })?;
            rows.collect()
        })
    }

    /// The wake uses the request's own title or first question, not the
    /// awaited-work label (which names a Sidekick request by id).
    pub fn inbox_sidekick_subject(&self, key: &str) -> Result<Option<String>, CoreStoreError> {
        let (title, request): (Option<String>, Option<String>) = self.with_read(|conn| {
            conn.query_row(
                "SELECT s.caller_title, COALESCE(s.request, w.request_json)
                 FROM (SELECT ?1 AS request_id) k
                 LEFT JOIN agent_sidekick_work s USING (request_id)
                 LEFT JOIN awaited_work w ON w.work_key=k.request_id AND w.module_id=?2",
                params![key, MODULE],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
        })?;
        Ok(title
            .filter(|title| !title.trim().is_empty())
            .or_else(|| crate::sidekick_title::first_task_title_from_json(request.as_deref())))
    }

    /// Read the request and watch only its worker's scope (a worker with a task id) in one
    /// committed snapshot. Once bound, keep watching that exact scope. A head's
    /// inbox outlives any one scope, so replacing a head scope must not stop research.
    pub fn sidekick_caller_state(
        &self,
        key: &str,
        session: &str,
        live_ref: Option<String>,
    ) -> Result<SidekickCallerState, CoreStoreError> {
        self.with_read(|conn| {
            let ended: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM awaited_work
                  WHERE module_id='prefrontal' AND work_key=?1
                    AND owner_kind='worker' AND state='session_ended')",
                [key],
                |row| row.get(0),
            )?;
            if ended {
                return Ok(SidekickCallerState::Ended);
            }
            if let Some(scope_ref) = live_ref {
                let live: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM session_scope
                      WHERE scope_ref=?1 AND removed_at IS NULL)",
                    [&scope_ref],
                    |row| row.get(0),
                )?;
                return Ok(if live {
                    SidekickCallerState::Live(scope_ref)
                } else {
                    SidekickCallerState::Ended
                });
            }
            // An ambiguous worker session is not yet bound.
            let mut stmt = conn.prepare_cached(
                "SELECT scope_ref FROM session_scope WHERE removed_at IS NULL
                  AND kind='worker' AND task_id IS NOT NULL AND bound_session=?1 LIMIT 2",
            )?;
            let mut rows = stmt.query([session])?;
            let scope_ref = rows.next()?.map(|row| row.get(0)).transpose()?;
            Ok(match (scope_ref, rows.next()?) {
                (Some(scope_ref), None) => SidekickCallerState::Live(scope_ref),
                _ => SidekickCallerState::Unbound,
            })
        })
    }

    // CASE skips the session_owner lookup over task history when no move is in progress.
    pub(crate) const SIDEKICK_MOVE_FENCE_SQL: &str = "SELECT CASE
        WHEN EXISTS (SELECT 1 FROM agent_move_freeze)
        THEN EXISTS (SELECT 1 FROM session_owner s JOIN agent_move_freeze f USING(agent_id)
                     WHERE s.session=?1)
        ELSE 0 END";

    pub fn open_sidekick_item(
        &self,
        key: &str,
        session: &str,
        recovery: Option<(&str, &str)>,
        now: i64,
    ) -> AwaitedWorkWrite<ItemReply> {
        let request = OpenParams::new(MODULE, key, format!("sidekick research {key}"));
        if let Err(refusal) = request.validate() {
            return Ok(Err(refusal));
        }
        self.awaited_work_transaction(|tx| {
            if tx.query_row(Self::SIDEKICK_MOVE_FENCE_SQL,
                [session], |row| row.get::<_, bool>(0))? {
                return Err(crate::StoreRefusal::AgentMoveFrozen.error());
            }
            let Some((kind, id)) = owner(tx, session)? else {
                return Ok(Err(Refusal::new(
                    Code::NotOrchestratorSession,
                    "Background sidekick research needs a session prefrontal runs: an agent or one of its workers.",
                )));
            };
            let owner = if kind == "worker" {
                AwaitedWorkOwner::Worker(&id)
            } else {
                AwaitedWorkOwner::Head(&id)
            };
            let reply = open_for_owner(tx, MODULE, owner, &request, now)?;
            if reply.is_ok() {
                if let Some((json, directory)) = recovery {
                    tx.execute(
                        "UPDATE awaited_work SET request_json=?2, caller_directory=?3
                         WHERE module_id='prefrontal' AND work_key=?1 AND request_json IS NULL",
                        params![key, json, directory],
                    )?;
                }
            }
            Ok(reply)
        })
    }

    pub fn finish_sidekick_item(
        &self,
        request: &FinishParams,
        show_more: bool,
        rest_not_kept: bool,
        now: i64,
    ) -> AwaitedWorkWrite<bool> {
        if let Err(refusal) = request.validate() {
            return Ok(Err(refusal));
        }
        let state = match request.outcome {
            Outcome::Done => "done",
            Outcome::Failed => "failed",
        };
        self.with_board_input(|conn| {
            Ok(Ok(conn.execute(
                "UPDATE awaited_work SET state=?2, ended_at_ms=?3, summary=?4, more=?5,
                    sidekick_show_more=?6, rest_not_kept=?7, card_id=NULL
                 WHERE module_id='prefrontal' AND work_key=?1 AND state='open' AND boot_owned=0",
                params![
                    request.key,
                    state,
                    now,
                    request.summary,
                    request.more,
                    show_more,
                    rest_not_kept
                ],
            )? == 1))
        })
    }

    pub fn cancel_sidekick_item(&self, key: &str, now: i64) -> Result<bool, CoreStoreError> {
        self.with_board_input(|conn| cancel(conn, key, now, false))
    }

    /// Retirement can cancel a detached request even if it is waiting for boot
    /// recovery. Attached requests have only a display row until they detach.
    pub fn cancel_retired_sidekick_item(
        &self,
        key: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_board_input(|conn| {
            if cancel(conn, key, now, true)? {
                return Ok(true);
            }
            Ok(conn.execute(
                "UPDATE agent_sidekick_work SET status='cancelled', ended_at_ms=?2
                 WHERE request_id=?1 AND ended_at_ms IS NULL
                   AND status IN ('pending','running','interrupted')
                   AND NOT EXISTS(SELECT 1 FROM awaited_work WHERE module_id='prefrontal' AND work_key=?1)",
                params![key, now],
            )? == 1)
        })
    }

    pub fn cancel_owned_sidekick_item(
        &self,
        key: &str,
        session: &str,
        now: i64,
    ) -> Result<(SidekickRead, bool), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let item = read_for_caller(&tx, key, session, true)?;
            let changed = matches!(item, SidekickRead::Owned(_)) && cancel(&tx, key, now, false)?;
            tx.commit_input()?;
            Ok((item, changed))
        })
    }

    /// A stop follows the durable owner, including open items whose runner
    /// is not registered in this process.
    pub fn cancel_session_sidekick_items(
        &self,
        session: &str,
        now: i64,
    ) -> Result<Vec<String>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let Some((kind, owner_id)) = owner(&tx, session)? else {
                return Ok(Vec::new());
            };
            let cancelled = tx
                .prepare(
                    "UPDATE awaited_work SET state='cancelled', ended_at_ms=?3, card_id=NULL
                     WHERE module_id='prefrontal' AND owner_kind=?1 AND owner_id=?2
                       AND state='open' AND boot_owned=0 RETURNING work_key",
                )?
                .query_map(params![kind, owner_id, now], |r| r.get(0))?
                .collect::<rusqlite::Result<Vec<String>>>()?;
            tx.commit_input()?;
            Ok(cancelled)
        })
    }

    pub fn hand_sidekick_items_to_boot(&self) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            conn.execute(
                "UPDATE awaited_work SET boot_owned=1
                 WHERE module_id='prefrontal' AND state='open' AND boot_owned=0",
                [],
            )
        })
    }

    pub fn sidekick_items_to_recover(&self) -> Result<Vec<SidekickRecovery>, CoreStoreError> {
        self.with_read(|conn| {
            let mut stmt = conn.prepare_cached(
                "SELECT w.work_key, COALESCE(CASE WHEN instr(h.bound_session,h.harness||':')=1
                    THEN substr(h.bound_session,length(h.harness)+2) ELSE h.bound_session END, t.session_id),
                    w.request_json, w.caller_directory, COALESCE(h.harness, t.substrate)
                 FROM awaited_work w
                 LEFT JOIN session_scope h ON w.owner_kind='head' AND h.scope_ref=w.owner_id
                    AND h.kind='head' AND h.removed_at IS NULL
                 LEFT JOIN manager_task t ON w.owner_kind='worker' AND t.background_task_id=w.owner_id
                    AND t.finalized_at IS NULL AND COALESCE(t.task_state,t.status_snapshot)<>'cancelled'
                 WHERE w.module_id='prefrontal' AND w.state='open' ORDER BY w.work_key",
            )?;
            let rows = stmt.query_map([], |r| Ok(SidekickRecovery {
                key: r.get(0)?, session: r.get(1)?, request_json: r.get(2)?, caller_directory: r.get(3)?, harness: r.get(4)?,
            }))?;
            rows.collect()
        })
    }

    pub fn resume_sidekick_item(&self, key: &str) -> Result<bool, CoreStoreError> {
        self.with_conn(|conn| {
            Ok(conn.execute(
                "UPDATE awaited_work SET boot_owned=0
                 WHERE module_id='prefrontal' AND work_key=?1 AND state='open'",
                [key],
            )? == 1)
        })
    }

    pub fn lose_sidekick_item_on_boot(&self, key: &str, now: i64) -> Result<bool, CoreStoreError> {
        self.with_board_input(|conn| {
            Ok(conn.execute(
                 "UPDATE awaited_work SET state='lost', ended_at_ms=?2, boot_owned=0, card_id=NULL,
                    summary='Prefrontal restarted and could not resume this sidekick request. Ask again if you still need it.'
                 WHERE module_id='prefrontal' AND work_key=?1 AND state='open'",
                params![key, now],
            )? == 1)
        })
    }

    /// Only a wait takes delivery. The owner check and the race with inbox sending
    /// use the same writer transaction as the delivered stamp.
    pub fn read_sidekick_item(
        &self,
        key: &str,
        session: &str,
        wait_at_ms: Option<i64>,
    ) -> Result<(SidekickRead, bool), CoreStoreError> {
        let read = |conn: &Connection| read_for_caller(conn, key, session, false);
        let Some(now) = wait_at_ms else {
            return self.with_read(|conn| Ok((read(conn)?, false)));
        };
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction_with_behavior(
                conn,
                TransactionBehavior::Immediate,
            )?;
            let mut item = read(&tx)?;
            let SidekickRead::Owned(ref mut row) = item else {
                return Ok((item, false));
            };
            let changed = claim_inline(&tx, key, now)?;
            if changed {
                row.delivered_at_ms = Some(now);
                row.inline = true;
            }
            tx.commit_input()?;
            Ok((item, changed))
        })
    }

    pub fn show_sidekick_item(
        &self,
        key: &str,
        session: &str,
    ) -> Result<SidekickRead, CoreStoreError> {
        self.with_read(|conn| read_for_caller(conn, key, session, true))
    }
}

fn owner(conn: &Connection, session: &str) -> rusqlite::Result<Option<(String, String)>> {
    let mut stmt = conn.prepare_cached(
        "SELECT 'worker', background_task_id FROM manager_task WHERE session_id=?1
         UNION ALL SELECT 'head', scope_ref FROM session_scope
                 WHERE (bound_session=?1 OR bound_session=harness || ':' || ?1)
                 AND kind='head' AND removed_at IS NULL LIMIT 2",
    )?;
    let rows = stmt.query_map([session], |r| Ok((r.get(0)?, r.get(1)?)))?;
    let mut rows = rows.collect::<rusqlite::Result<Vec<_>>>()?;
    Ok((rows.len() == 1).then(|| rows.remove(0)))
}

fn cancel(
    conn: &Connection,
    key: &str,
    now: i64,
    include_boot_owned: bool,
) -> rusqlite::Result<bool> {
    Ok(conn.execute(
        "UPDATE awaited_work SET state='cancelled', ended_at_ms=?2, card_id=NULL
         WHERE module_id='prefrontal' AND work_key=?1 AND state='open' AND (boot_owned=0 OR ?3)",
        params![key, now, include_boot_owned],
    )? == 1)
}

fn read_for_caller(
    conn: &Connection,
    key: &str,
    session: &str,
    allow_owning_head: bool,
) -> rusqlite::Result<SidekickRead> {
    let item = conn.query_row(
        "SELECT owner_kind, owner_id, state, summary, opened_at_ms, ended_at_ms, delivered_at_ms, sidekick_inline, more,
             COALESCE(request_json,(SELECT request FROM agent_sidekick_work WHERE request_id=?1))
         FROM awaited_work WHERE module_id='prefrontal' AND work_key=?1",
        [key],
        |r| {
            let owner_kind: String = r.get(0)?;
            let owner_id: String = r.get(1)?;
            let item = SidekickItem {
                state: ItemState::from(r.get::<_, String>(2)?.as_str()), summary: r.get(3)?, opened_at_ms: r.get(4)?,
                ended_at_ms: r.get(5)?, delivered_at_ms: r.get(6)?, inline: r.get(7)?,
                more: r.get(8)?, worker_owned: owner_kind == "worker",
                context: SidekickRequestContext::new(&owner_kind, &owner_id, r.get(9)?),
            };
            Ok(((owner_kind, owner_id), item))
        },
    ).optional()?;
    let Some((item_owner, item)) = item else {
        return Ok(SidekickRead::Missing);
    };
    let caller = owner(conn, session)?;
    if caller.as_ref() == Some(&item_owner) {
        return Ok(SidekickRead::Owned(item));
    }
    let Some((caller_kind, scope_ref)) = caller else {
        return Ok(SidekickRead::Forbidden);
    };
    // Worker sessions also resolve to an agent for work attribution.
    // Only the agent's head scope can act on another session's research.
    if allow_owning_head
        && item.worker_owned
        && key.starts_with("sk_worker_")
        && caller_kind == "head"
    {
        let agent = conn.query_row(
            "SELECT agent_id FROM session_scope WHERE scope_ref=?1 AND kind='head' AND removed_at IS NULL",
            [scope_ref], |row| row.get::<_, Option<String>>(0),
        ).optional()?.flatten();
        if let Some(agent) = agent {
            if crate::ownership::owns_work(conn, &agent, "task", &item_owner.1)? {
                return Ok(SidekickRead::Owned(item));
            }
        }
    }
    Ok(SidekickRead::Forbidden)
}

fn claim_inline(tx: &Transaction<'_>, key: &str, now: i64) -> rusqlite::Result<bool> {
    let changed = tx.execute(
        "UPDATE awaited_work SET delivered_at_ms=?2, sidekick_inline=1
         WHERE module_id='prefrontal' AND work_key=?1 AND state IN ('done','failed','lost')
           AND delivered_at_ms IS NULL AND result_dropped_at_ms IS NULL AND NOT EXISTS (
               SELECT 1 FROM inbox_item i
               LEFT JOIN inbox_attempt a ON a.attempt_id=i.attempt_id
               LEFT JOIN inbox_attempt_member m ON m.attempt_id=a.attempt_id AND m.item_id=i.item_id
               WHERE i.item_id=awaited_work.notice_inbox_id
                 AND (i.state='unconfirmed' OR (a.phase='sending' AND m.kept=1)))",
        params![key, now],
    )? == 1;
    if changed {
        tx.execute(
            "UPDATE inbox_item SET state='retired', retired_reason='obsolete', terminal_at_ms=?2
             WHERE item_id=(SELECT notice_inbox_id FROM awaited_work WHERE module_id='prefrontal' AND work_key=?1)
               AND state IN ('pending','in_flight')",
            params![key, now],
        )?;
        tx.execute(
            "UPDATE awaited_work SET notice_inbox_id=NULL
             WHERE module_id='prefrontal' AND work_key=?1",
            [key],
        )?;
    }
    Ok(changed)
}
