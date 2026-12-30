//! The note that lets a head go on after a provider's safety filter blocked its reply.
//!
//! It waits and ends like the prompt after a restart ([`super::restart_cut`]): a newer run ends
//! it, and an item that is about to start a turn, such as a person's message, holds it back.

use rusqlite::{params, Connection, OptionalExtension};

use super::{InboxItem, InboxTarget};
use crate::runner_head::RunnerHeadObservation;
use crate::{AlfonsoCoreStore, CoreStoreError};

pub const FAMILY: &str = "runner_head_safety_filter";

pub fn key(native_session: &str, run: &str) -> String {
    format!("safety-filter:{native_session}:{run}")
}

/// Whether the blocked turn is still the head's last one, in the session it still lives in.
pub(super) fn current(c: &Connection, item: &InboxItem) -> rusqlite::Result<bool> {
    let InboxTarget::Head(head) = &item.target else {
        return Ok(false);
    };
    let Some((session, observation)) = c
        .prepare_cached(
            "SELECT b.native_session,o.observation_json
             FROM runner_head_binding b JOIN agent a USING(agent_id)
             JOIN runner_head_observation o USING(agent_id)
             WHERE b.agent_id=?1 AND a.terminal_reason IS NULL AND b.harness=a.residence_harness
               AND json_extract(a.residence_address_json,'$.session')=b.native_session",
        )?
        .query_row(params![head], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
        })
        .optional()?
    else {
        return Ok(false);
    };
    let Ok(reading) = serde_json::from_str::<RunnerHeadObservation>(&observation) else {
        return Ok(false);
    };
    let run = item.source["run_id"].as_str();
    Ok(run.is_some()
        && item.source["native_session"].as_str() == Some(&session)
        && reading
            .latest_started_run
            .as_deref()
            .is_none_or(|started| Some(started) == run)
        && reading
            .safety_note
            .is_some_and(|note| Some(note.blocked_run.as_str()) == run))
}

impl AlfonsoCoreStore {
    /// Withdraw the note about `run` because the head started another turn. Returns whether the
    /// note never reached the head, so that something else started that turn.
    pub fn inbox_withdraw_safety_note(
        &self,
        agent: &str,
        native_session: &str,
        run: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.inbox_withdraw_turn_prompt(FAMILY, agent, &key(native_session, run), now)
    }
}
