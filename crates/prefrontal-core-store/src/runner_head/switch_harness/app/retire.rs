use super::{
    read_switch, resume_stuck, retry_deadline, start_abort, HarnessSwitch, SwitchCall,
    SwitchHistory, SwitchPhase, SwitchState, SwitchStep, SwitchStepState, SwitchStopCode,
};
use crate::runner_head::RunnerHeadBinding;
use crate::{board_generations, AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection, TransactionBehavior};
use serde_json::Value;

pub enum RetiredSwitchCleanup {
    AbortSource {
        switch_id: String,
    },
    Release {
        switch_id: String,
        destination: Box<RunnerHeadBinding>,
    },
    StartAttempted {
        switch_id: String,
    },
}

pub(crate) const RETIRED_APP_SWITCHES: &str = "SELECT * FROM runner_head_harness_switch
    INDEXED BY runner_head_harness_switch_open
    WHERE agent_id=?1 AND origin='app' AND phase='open'
      AND (point_of_no_return_at_ms IS NULL OR state='stuck')
    UNION ALL
    SELECT * FROM runner_head_harness_switch INDEXED BY runner_head_harness_switch_retired_release_idx
    WHERE agent_id=?1 AND origin='app' AND phase='aborted'
      AND json_extract(progress_json,'$.retirement_release.status')='pending'";

pub(crate) fn has_retired_app_switch(conn: &Connection, agent: &str) -> rusqlite::Result<bool> {
    conn.prepare_cached(&format!("SELECT EXISTS({RETIRED_APP_SWITCHES})"))?
        .query_row([agent], |row| row.get(0))
}

fn retired_app_switches(conn: &Connection, agent: &str) -> rusqlite::Result<Vec<HarnessSwitch>> {
    conn.prepare_cached(RETIRED_APP_SWITCHES)?
        .query_map([agent], read_switch)?
        .collect()
}

fn pending_release(row: HarnessSwitch) -> rusqlite::Result<RetiredSwitchCleanup> {
    if row.app.is_none() {
        return Err(rusqlite::Error::InvalidQuery);
    }
    Ok(RetiredSwitchCleanup::Release {
        switch_id: row.id,
        destination: Box::new(row.destination.ok_or(rusqlite::Error::InvalidQuery)?),
    })
}

// Match the switch's agent on both sides of the identity cut. Older stores
// don't have the receipt table; newer stores can retain only the receipt.
pub(crate) const fn retired_switch_agent(identity_cut: bool) -> &'static str {
    if identity_cut {
        "EXISTS (SELECT 1 FROM agent WHERE agent_id=s.agent_id AND terminal_reason IN ('retired','deleted')
         UNION ALL SELECT 1 FROM agent_identity_terminal_receipt WHERE agent_id=s.agent_id
           AND terminal_reason IN ('retired','deleted'))"
    } else {
        "EXISTS (SELECT 1 FROM agent WHERE agent_id=s.agent_id AND terminal_reason IN ('retired','deleted'))"
    }
}

pub(super) fn agent_is_retired(
    c: &Connection,
    agent: &str,
    identity_cut: bool,
) -> rusqlite::Result<bool> {
    let sql = if identity_cut {
        "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IN ('retired','deleted')
          UNION ALL SELECT 1 FROM agent_identity_terminal_receipt WHERE agent_id=?1
            AND terminal_reason IN ('retired','deleted'))"
    } else {
        "SELECT EXISTS(SELECT 1 FROM agent WHERE agent_id=?1 AND terminal_reason IN ('retired','deleted'))"
    };
    c.query_row(sql, [agent], |r| r.get(0))
}

impl AlfonsoCoreStore {
    /// Undo reversible copies left by older versions and retry interrupted undo
    /// work. Both must thaw the old chat before its delivery hold can be lifted.
    pub fn prepare_app_switches_at_startup(
        &self,
        message: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        const REVERSIBLE: &str = "SELECT * FROM runner_head_harness_switch
             WHERE origin='app' AND phase='open' AND point_of_no_return_at_ms IS NULL
               AND ((state='stuck' AND abort_code IS NOT NULL)
                 OR (history='copy' AND abort_code IS NULL))";
        const EXPIRED_COPY: &str = "origin='app' AND phase='open' AND state='running'
             AND history='copy' AND point_of_no_return_at_ms IS NOT NULL AND retry_deadline_ms<=?1";
        let any = self.with_read(|conn| {
            conn.query_row(
                &format!(
                    "SELECT EXISTS({REVERSIBLE}) OR EXISTS(
                    SELECT 1 FROM runner_head_harness_switch WHERE {EXPIRED_COPY})"
                ),
                [now],
                |row| row.get::<_, bool>(0),
            )
        })?;
        if !any {
            return Ok(());
        }
        self.with_conn(|c| {
            let tx =
                board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let rows = tx
                .prepare(REVERSIBLE)?
                .query_map([], read_switch)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for row in &rows {
                if row.state == SwitchState::Stuck {
                    resume_stuck(&tx, row, now, self.is_agent_identity_cut())?;
                }
                let app = row.app.as_ref().ok_or(rusqlite::Error::InvalidQuery)?;
                if app.abort.is_none() {
                    start_abort(
                        &tx,
                        &row.id,
                        app.step,
                        SwitchStopCode::Cancelled,
                        message,
                        None,
                        now,
                    )?;
                }
            }
            // A running copy past cutover must finish. Give it time to reach
            // the owners if its deadline elapsed while Prefrontal was offline.
            tx.execute(
                &format!("UPDATE runner_head_harness_switch SET retry_deadline_ms=?2 WHERE {EXPIRED_COPY}"),
                params![now, retry_deadline(now)],
            )?;
            tx.commit_at(now)?;
            Ok(())
        })
    }

    /// Ask the normal driver to abort reversible switches. End stuck switches
    /// past the point of no return and return unused destinations to release.
    pub fn end_retired_app_switches(
        &self,
        agent: &str,
        now: i64,
    ) -> Result<Vec<RetiredSwitchCleanup>, CoreStoreError> {
        let releases = self.with_read(|conn| {
            if !agent_is_retired(conn, agent, self.is_agent_identity_cut())? {
                return Ok(Some(Vec::new()));
            }
            let switches = retired_app_switches(conn, agent)?;
            if switches.iter().any(|row| row.phase != SwitchPhase::Aborted) {
                return Ok(None);
            }
            switches
                .into_iter()
                .map(pending_release)
                .collect::<rusqlite::Result<_>>()
                .map(Some)
        })?;
        // A release retry does not change the switch until the destination replies.
        if let Some(releases) = releases {
            return Ok(releases);
        }
        self.with_conn(|c| {
            let tx = board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            if !agent_is_retired(&tx, agent, self.is_agent_identity_cut())? {
                return Ok(Vec::new());
            }
            let switches = retired_app_switches(&tx, agent)?;
            let mut work = Vec::new();
            let mut changed = false;
            for row in switches {
                if row.phase == SwitchPhase::Aborted {
                    work.push(pending_release(row)?);
                    continue;
                }
                let app = row.app.as_ref().ok_or(rusqlite::Error::InvalidQuery)?;
                if app.point_of_no_return_at_ms.is_none() {
                    // Confirm any unanswered freeze, translate or import call
                    // before thawing the source. Keep retrying a stuck abort.
                    if row.state == SwitchState::Stuck {
                        changed |= resume_stuck(&tx, &row, now, self.is_agent_identity_cut())?;
                    }
                    if app.abort.is_none() {
                        changed |= start_abort(
                            &tx,
                            &row.id,
                            app.step,
                            SwitchStopCode::Cancelled,
                            "The Fonso was retired during the move.",
                            None,
                            now,
                        )?;
                    }
                    work.push(RetiredSwitchCleanup::AbortSource { switch_id: row.id });
                    continue;
                }

                // A missing reply does not prove that the owner never started the destination.
                let started = app.steps.get(&SwitchStep::Start) == Some(&SwitchStepState::Done)
                    || app.attempted_calls.contains(&SwitchCall::FirstSend)
                    || app.attempted_calls.contains(&SwitchCall::CommitThalamus)
                    || app.first_send_reply.is_some()
                    || row.host_start_requested
                    || row.host_start_reply.is_some()
                    || row.destination.as_ref().is_some_and(|binding| {
                        binding.host_started_at_ms.is_some() || binding.adopted_at_ms.is_some()
                    });
                let created = row.destination.as_ref().is_some_and(|binding| {
                    if row.history == SwitchHistory::Sealed {
                        app.call_replies.get(&SwitchCall::Import).is_some_and(|reply| {
                            reply["session_id_new"].as_str() == Some(&binding.native_session)
                        })
                    } else if row.target_harness == "broca" {
                        app.call_replies.get(&SwitchCall::Import)
                            .is_some_and(|reply| reply.get("Accepted").is_some())
                    } else {
                        app.call_replies.get(&SwitchCall::Translate).is_some_and(|reply| {
                            reply["Accepted"]["Thalamus"]["session_id_new"].as_str()
                                == Some(&binding.native_session)
                        })
                    }
                });
                let status = match (started, created) {
                    (true, _) => "start_attempted",
                    (false, true) => "pending",
                    (false, false) => "not_created",
                };

                // Close before calling the owner so the switch cannot resume while release is pending.
                tx.execute(
                    "UPDATE runner_head_harness_switch SET phase='aborted',state='aborted',
                       scope_staged=0,ended_at_ms=?2,progress_json=json_set(coalesce(progress_json,'{}'),
                       '$.retirement_release',json_object('status',?3)) WHERE switch_id=?1",
                    params![row.id, now, status],
                )?;
                super::super::clear_hold(&tx, agent, now)?;
                super::super::resolve_stuck_notices(
                    &tx, &row.id, "The move ended because the Fonso was retired.", now,
                )?;
                changed = true;
                if started && row.history == SwitchHistory::Sealed {
                    // The runner keeps the chat's sealed parts while this
                    // session names them, so it can't be left behind.
                    if let Some(destination) = &row.destination {
                        crate::runner_history_release::record_started_destination(
                            &tx,
                            agent,
                            destination,
                            now,
                        )?;
                    }
                } else if started {
                    work.push(RetiredSwitchCleanup::StartAttempted { switch_id: row.id });
                } else if let Some(destination) = row.destination.filter(|_| created) {
                    work.push(RetiredSwitchCleanup::Release {
                        switch_id: row.id,
                        destination: Box::new(destination),
                    });
                }
            }
            if changed {
                tx.commit_at(now)?;
            }
            Ok(work)
        })
    }

    pub fn record_retired_switch_release(
        &self,
        switch_id: &str,
        outcome: &Value,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.write_app_switch(now, |tx| {
            Ok(tx.execute(
                "UPDATE runner_head_harness_switch SET progress_json=json_set(
               progress_json,'$.retirement_release',json(?2))
             WHERE switch_id=?1 AND origin='app' AND phase='aborted'
               AND json_extract(progress_json,'$.retirement_release.status')='pending'",
                params![switch_id, outcome.to_string()],
            )? == 1)
        })?;
        Ok(())
    }
}
