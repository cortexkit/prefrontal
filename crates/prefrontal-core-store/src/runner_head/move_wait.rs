use rusqlite::{params, Connection, OptionalExtension, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};

use super::RunnerHeadBinding;
use crate::{AlfonsoCoreStore, CoreStoreError};

/// A local cancellation record, separate from the stream's replaceable observation JSON.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct MoveWaitEnd {
    pub native_session: String,
    pub run_id: String,
    pub requested_at_ms: i64,
    pub switch_id: Option<String>,
    pub finished: Option<bool>,
    #[serde(default)]
    pub finished_at_ms: Option<i64>,
    #[serde(default)]
    pub dispatching: bool,
}

fn json_error(error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::ToSqlConversionFailure(Box::new(error))
}

fn load(c: &Connection, agent: &str) -> rusqlite::Result<Option<MoveWaitEnd>> {
    let text = c
        .query_row(
            "SELECT move_wait_end_json FROM runner_head_observation WHERE agent_id=?1",
            [agent],
            |r| r.get::<_, Option<String>>(0),
        )
        .optional()?
        .flatten();
    text.map(|text| serde_json::from_str(&text).map_err(json_error))
        .transpose()
}

fn save(c: &Connection, agent: &str, record: &MoveWaitEnd) -> rusqlite::Result<()> {
    c.execute(
        "UPDATE runner_head_observation SET move_wait_end_json=?2 WHERE agent_id=?1",
        params![agent, serde_json::to_string(record).map_err(json_error)?],
    )?;
    Ok(())
}

pub(crate) fn pending(c: &Connection, agent: &str) -> rusqlite::Result<bool> {
    Ok(load(c, agent)?.is_some_and(|record| record.finished.is_none()))
}

pub(crate) fn account_pause(
    c: &Connection,
    agent: &str,
) -> rusqlite::Result<Option<(String, Option<String>)>> {
    c.query_row(
        "SELECT b.native_session,
                CASE WHEN r.registered_at_ms IS NOT NULL THEN b.harness || '-session' END
         FROM runner_head_binding b JOIN runner_head_observation o USING(agent_id)
         JOIN agent a USING(agent_id)
         LEFT JOIN entorhinal_head_registration r ON r.agent_id=b.agent_id
            AND r.native_session=b.native_session AND r.harness=b.harness
            AND r.residence_epoch=a.residence_epoch
         WHERE b.agent_id=?1 AND a.terminal_reason IS NULL AND a.residence_state='live'
           AND a.residence_harness=b.harness
           AND json_extract(a.residence_address_json,'$.session')=b.native_session
           AND json_extract(o.observation_json,'$.paused_run.reason')='account_limit'
            AND json_extract(o.observation_json,'$.paused_run.waiting_send') IS NULL
           AND NOT coalesce(json_extract(o.move_wait_end_json,'$.native_session')=b.native_session
             AND json_extract(o.move_wait_end_json,'$.run_id')=
                 json_extract(o.observation_json,'$.paused_run.run_id')
             AND (json_extract(o.move_wait_end_json,'$.finished')=1 OR
                 json_extract(o.move_wait_end_json,'$.finished_at_ms') >=
                 json_extract(o.observation_json,'$.paused_run.since_ms')),0)",
        [agent],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .optional()
}

impl AlfonsoCoreStore {
    pub fn agent_move_account_pause(
        &self,
        agent: &str,
    ) -> Result<Option<(String, Option<String>)>, CoreStoreError> {
        self.with_read(|c| account_pause(c, agent))
    }

    pub fn runner_head_move_wait(
        &self,
        agent: &str,
    ) -> Result<Option<MoveWaitEnd>, CoreStoreError> {
        self.with_read(|c| load(c, agent))
    }

    pub fn pending_runner_head_move_waits(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            let mut query = c.prepare(
                "SELECT agent_id FROM runner_head_observation
                 WHERE move_wait_end_json IS NOT NULL
                   AND json_extract(move_wait_end_json, '$.finished') IS NULL",
            )?;
            let agents = query.query_map([], |r| r.get(0))?.collect();
            agents
        })
    }

    pub fn reserve_runner_head_move_wait(
        &self,
        binding: &RunnerHeadBinding,
        run: &str,
        switch_id: Option<&str>,
        now: i64,
    ) -> Result<Option<MoveWaitEnd>, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let agent = &binding.agent_id;
            let current: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM runner_head_binding b
                 JOIN runner_head_observation o USING(agent_id) JOIN agent a USING(agent_id)
                 WHERE b.agent_id=?1 AND b.runner_module=?2 AND b.harness=?3 AND b.native_session=?4
                 AND a.terminal_reason IS NULL AND a.residence_harness=b.harness
                 AND json_extract(a.residence_address_json,'$.session')=b.native_session
                 AND NOT EXISTS(SELECT 1 FROM agent_move_freeze WHERE agent_id=?1))",
                params![
                    agent,
                    binding.runner_module,
                    binding.harness,
                    binding.native_session
                ],
                |r| r.get(0),
            )?;
            if !current {
                return Ok(None);
            }
            if let Some(record) = load(&tx, agent)? {
                if record.native_session == binding.native_session
                    && record.run_id == run
                    && record.finished != Some(false)
                {
                    return Ok(Some(record));
                }
                if record.finished.is_none() {
                    return Ok(None);
                }
            }
            let record = MoveWaitEnd {
                native_session: binding.native_session.clone(),
                run_id: run.into(),
                requested_at_ms: now,
                switch_id: switch_id.map(str::to_owned),
                finished: None,
                finished_at_ms: None,
                dispatching: false,
            };
            save(&tx, agent, &record)?;
            tx.commit()?;
            Ok(Some(record))
        })
    }

    pub fn mark_runner_head_move_wait_dispatching(
        &self,
        agent: &str,
        record: &MoveWaitEnd,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(mut current) = load(&tx, agent)?.filter(|current| {
                current.finished.is_none()
                    && current.native_session == record.native_session
                    && current.run_id == record.run_id
                    && current.requested_at_ms == record.requested_at_ms
            }) else {
                return Ok(false);
            };
            if !current.dispatching {
                current.dispatching = true;
                save(&tx, agent, &current)?;
            }
            tx.commit()?;
            Ok(true)
        })
    }

    /// Keep notice insertion and the durable terminal decision in the same commit.
    pub fn finish_runner_head_move_wait(
        &self,
        agent: &str,
        record: &MoveWaitEnd,
        cancelled: bool,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let Some(mut current) = load(&tx, agent)?.filter(|current| {
                current.native_session == record.native_session
                    && current.run_id == record.run_id
                    && current.requested_at_ms == record.requested_at_ms
            }) else {
                return Ok(false);
            };
            if let Some(ended) = current.finished {
                return Ok(ended);
            }
            let cancelled = cancelled && current.dispatching;
            if cancelled {
                crate::inbox::move_wait::file(&tx, agent, &current, now)?;
            }
            current.finished = Some(cancelled);
            current.finished_at_ms = Some(now);
            save(&tx, agent, &current)?;
            tx.commit()?;
            Ok(cancelled)
        })
    }
}
