use rusqlite::{params, Connection, OptionalExtension};
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default)]
pub(super) struct Clocks {
    pub whole_execution: Option<i64>,
    pub runner: Option<i64>,
    pub queued: Option<i64>,
    pub unstarted: Option<i64>,
}

impl Clocks {
    pub fn baseline(&self, reason: &str) -> Option<i64> {
        let seat = match reason {
            "queued_send_not_admitted" => self.queued,
            "runner_ended_without_new_run" | "idle_without_declaration" => self.runner,
            "no_movement" => self.unstarted,
            _ => None,
        };
        self.whole_execution.max(seat)
    }
}

pub(super) fn consult_retry(c: &Connection, id: &str) -> rusqlite::Result<(Option<i64>, bool)> {
    c.query_row(
        "SELECT routing_retry_at, CASE WHEN json_valid(routing_wait_json)
            THEN json_type(routing_wait_json,'$.routingWait.review_hold')='object' END IS TRUE
         FROM consult WHERE consult_id=?1 AND routing_wait_json IS NOT NULL",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
    .map(Option::unwrap_or_default)
}

pub(super) fn mason_retry(
    c: &Connection,
    id: &str,
    ended_at: Option<i64>,
    current_run: Option<&str>,
) -> rusqlite::Result<Option<i64>> {
    // A message that names no run goes out by itself when the account frees,
    // whatever run ended meanwhile. A continuation can be recorded before the
    // monitor observes its runner end, or after a different run has ended.
    // Compare known run IDs before falling back to the end-time check when
    // either side has no identity.
    c.query_row(
        "SELECT MIN(next_reconcile_at) FROM effect_intent
         WHERE task_id=?1 AND status IN ('sent_pending','outcome_unknown')
           AND CASE
             WHEN json_valid(error_json) IS NOT 1 THEN 0
             WHEN json_type(error_json,'$.routingWait.retry_at') IS NOT 'integer' THEN 0
             WHEN effect_type='prompt_session' AND json_valid(payload_json)
               AND json_type(payload_json,'$.broca_account_retry_run') IS NULL THEN 1
             ELSE COALESCE(
               CASE
                 WHEN ?3 IS NULL OR effect_type IS NOT 'prompt_session' THEN NULL
                 WHEN json_valid(payload_json) IS NOT 1 THEN NULL
                 WHEN json_type(payload_json,'$.broca_account_retry_run')='text'
                   THEN NULLIF(json_extract(payload_json,'$.broca_account_retry_run'),'')=?3
               END,
               ?2 IS NULL OR created_at>=?2)
             END",
        params![id, ended_at, current_run.filter(|run| !run.is_empty())],
        |r| r.get(0),
    )
}

pub(super) fn mason_launch_retry(c: &Connection, id: &str) -> rusqlite::Result<Option<i64>> {
    c.query_row(
        "SELECT CASE WHEN json_valid(progress_json) THEN
           CASE WHEN json_type(progress_json,'$.masonAccountLaunchWait.wait.retry_at')='integer'
             THEN json_extract(progress_json,'$.masonAccountLaunchWait.wait.retry_at') END END
         FROM manager_task WHERE background_task_id=?1 AND task_state='pending' AND session_id IS NULL",
        [id],
        |r| r.get(0),
    )
    .optional()
    .map(Option::flatten)
}

#[derive(Debug)]
pub(super) struct Session {
    pub id: String,
    pub retry_at: Option<i64>,
}

impl From<String> for Session {
    fn from(id: String) -> Self {
        Self { id, retry_at: None }
    }
}

pub(super) fn consult_sessions(
    c: &Connection,
    id: &str,
    clocks: &mut Clocks,
) -> rusqlite::Result<Vec<Session>> {
    // A replacement may restart the same numbered attempt in a new session.
    // Its retry clock applies to all sessions for that attempt in the same
    // phase, round, and subject, not to other attempts in the consult.
    let mut statement = c.prepare_cached(
        "WITH waiting AS MATERIALIZED (
           SELECT attempt_id,phase_epoch,phase,round,subject_key,attempt_n,next_action_at AS retry_at
           FROM llm_attempt WHERE consult_id=?1 AND state='prepared'
             AND phase_epoch=(SELECT phase_epoch FROM consult WHERE consult_id=?1)
             AND CASE WHEN json_valid(error_json) THEN
                 json_type(error_json,'$.routingWait.retry_at')='integer' END
         )
         SELECT a.session_id,MAX(w.retry_at),NOT EXISTS (
           SELECT 1 FROM llm_attempt live WHERE live.consult_id=?1
             AND live.phase_epoch=(SELECT phase_epoch FROM consult WHERE consult_id=?1)
             AND live.state IN ('prepared','sent','canceling')
             AND live.attempt_id NOT IN (SELECT attempt_id FROM waiting)
         )
         FROM waiting w JOIN llm_attempt a ON a.consult_id=?1 AND a.phase_epoch=w.phase_epoch
           AND w.phase=a.phase AND w.round=a.round AND w.subject_key=a.subject_key
           AND w.attempt_n=a.attempt_n
         GROUP BY a.session_id",
    )?;
    let mut rows = statement.query([id])?;
    let mut retries = BTreeMap::new();
    while let Some(row) = rows.next()? {
        let at: i64 = row.get(1)?;
        if row.get(2)? {
            clocks.unstarted = Some(clocks.unstarted.map_or(at, |old| old.min(at)));
        }
        retries.insert(row.get::<_, String>(0)?, at);
    }
    c.prepare_cached(super::CONSULT_SESSIONS)?
        .query_map([id], |row| {
            let id: String = row.get(0)?;
            let retry_at = retries.get(&id).copied();
            Ok(Session { id, retry_at })
        })?
        .collect()
}
