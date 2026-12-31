//! The finished harness switches of a moving chat.
//!
//! A chat that switched harness left its older sessions behind, and possibly
//! sealed parts with its older messages. Only the rows of
//! `runner_head_harness_switch` say where they are. So these rows travel with the
//! Fonso: without them the other computer would copy the chat as if it were
//! complete, and nobody could delete the older messages later.
//!
//! Only what it takes to find the older sessions and parts travels. Plans, models,
//! folders, replies and progress describe how a switch ran on its own computer.

use std::collections::BTreeSet;

use rusqlite::{params, Connection, OptionalExtension, Transaction};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::{json_error, MoveHeader};
use crate::agent_registry::ResidenceHarness;
use crate::runner_head::switch_harness::app::{SealedHistory, SwitchHistory};
use crate::runner_head::RunnerHeadBinding;
use crate::runner_history_release::{self, HistoryPart, MovedAway};

#[cfg(test)]
pub(super) mod tests;

/// Names the switches in a collision, which has no carried table to name.
pub(super) const SUBJECT: &str = "harness_switch";

/// Why an export is refused. "No parts" instead would make the other computer
/// copy the chat without its older messages.
const UNREADABLE_PARTS: &str = "the record of where this Fonso's older messages are can't be read on this computer, so a move would lose them";

/// One committed switch, as the header of the package carries it.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ChatSwitch {
    pub switch_id: String,
    pub history: SwitchHistory,
    pub source_epoch: i64,
    /// When the Fonso started to live in the new chat. Some old rows don't say.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at_ms: Option<i64>,
    pub from: ChatName,
    pub to: ChatName,
    /// The stored text itself, so that members this version doesn't know stay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sealed_json: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ChatName {
    pub runner_module: String,
    pub harness: String,
    pub session: String,
}

impl ChatSwitch {
    /// The parts a sealed switch left, or `None` when its list can't be read. A
    /// copy left none.
    fn parts(&self) -> Option<Vec<HistoryPart>> {
        if self.history == SwitchHistory::LegacyCopy {
            return Some(Vec::new());
        }
        let sealed: SealedHistory = serde_json::from_str(self.sealed_json.as_deref()?).ok()?;
        Some(
            sealed
                .parts
                .into_iter()
                .map(|part| HistoryPart {
                    store: part.store,
                    locator: part.locator,
                    incarnation: part.incarnation,
                })
                .collect(),
        )
    }
}

/// The agent's committed switches, oldest first, or why they can't be carried.
/// `current` names the chat the Fonso has now.
pub(super) fn export(
    c: &Connection,
    agent: &str,
    current: ChatName,
) -> rusqlite::Result<Result<Vec<ChatSwitch>, &'static str>> {
    let mut rows = c.prepare_cached(
        "SELECT switch_id, history, source_epoch, sealed_json, target_harness,
            coalesce(destination_binding_json->>'$.adopted_at_ms', ended_at_ms) AS at_ms,
            source_binding_json->>'$.runner_module' AS from_runner,
            source_binding_json->>'$.harness' AS from_harness,
            source_binding_json->>'$.native_session' AS from_session,
            destination_binding_json->>'$.runner_module' AS to_runner,
            destination_binding_json->>'$.native_session' AS to_session
         FROM runner_head_harness_switch
         WHERE agent_id=?1 AND phase='committed' ORDER BY source_epoch DESC, rowid DESC",
    )?;
    let mut rows = rows.query([agent])?;
    let mut switches = Vec::new();
    // Newest first: a row that doesn't say where the chat went is answered by
    // where the next switch took it from.
    let mut next = current;
    while let Some(row) = rows.next()? {
        let history: SwitchHistory =
            serde_json::from_value(Value::String(row.get("history")?)).map_err(json_error)?;
        let from = ChatName {
            runner_module: row.get("from_runner")?,
            harness: row.get("from_harness")?,
            session: row.get("from_session")?,
        };
        let runner: Option<String> = row.get("to_runner")?;
        let session: Option<String> = row.get("to_session")?;
        let switch = ChatSwitch {
            switch_id: row.get("switch_id")?,
            history,
            source_epoch: row.get("source_epoch")?,
            at_ms: row.get("at_ms")?,
            to: ChatName {
                runner_module: runner.unwrap_or(next.runner_module),
                harness: row.get("target_harness")?,
                session: session.unwrap_or(next.session),
            },
            from: from.clone(),
            sealed_json: if history == SwitchHistory::Sealed {
                row.get("sealed_json")?
            } else {
                None
            },
        };
        if switch.parts().is_none() {
            return Ok(Err(UNREADABLE_PARTS));
        }
        next = from;
        switches.push(switch);
    }
    switches.reverse();
    Ok(Ok(switches))
}

/// Whether the switches of a received header can be stored. `Err` says what is
/// wrong with them.
pub(super) fn check(switches: &[ChatSwitch]) -> Result<(), String> {
    let mut ids = BTreeSet::new();
    for switch in switches {
        let id = &switch.switch_id;
        if !ids.insert(id) {
            return Err(format!("harness switch {id} is carried twice"));
        }
        if switch.parts().is_none() {
            return Err(format!(
                "harness switch {id} doesn't say where the older messages are"
            ));
        }
        let harness = &switch.to.harness;
        if ResidenceHarness::parse(harness).is_none()
            || (harness == "pi" && switch.history == SwitchHistory::LegacyCopy)
        {
            return Err(format!("harness switch {id} can't lead to {harness}"));
        }
    }
    Ok(())
}

/// The key of a carried switch whose id a switch of another agent has here.
pub(super) fn collision(
    c: &Connection,
    agent: &str,
    switches: &[ChatSwitch],
) -> rusqlite::Result<Option<String>> {
    let mut taken = c.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM runner_head_harness_switch WHERE switch_id=?1 AND agent_id<>?2)",
    )?;
    for switch in switches {
        if taken.query_row([switch.switch_id.as_str(), agent], |r| r.get(0))? {
            return Ok(Some(json!([switch.switch_id]).to_string()));
        }
    }
    Ok(None)
}

/// Write the carried switches as finished ones, and drop what this computer
/// still wanted to delete of the arriving chat. Both belong in the transaction
/// that writes the Fonso: a release that outlived it would delete what just
/// came home.
///
/// The rows are marked as an operator's, because every reader that drives a
/// switch or shows one to the person looks for the app's, and as arrived with a
/// move, so that the switch status can tell what came before them.
pub(super) fn arrive(
    tx: &Transaction<'_>,
    agent: &str,
    current: &ChatName,
    switches: &[ChatSwitch],
    project_root: &str,
) -> rusqlite::Result<()> {
    for switch in switches {
        // A chat that was here before ran in the folder its earlier row names,
        // and that is where its session can still be found.
        let known: Option<(Option<String>, Option<String>)> = tx
            .prepare_cached(
                "SELECT source_binding_json->>'$.project_root',
                    destination_binding_json->>'$.project_root'
                 FROM runner_head_harness_switch WHERE switch_id=?1 AND agent_id=?2",
            )?
            .query_row([switch.switch_id.as_str(), agent], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .optional()?;
        let (from_root, to_root) = known.unwrap_or_default();
        let binding = |chat: &ChatName, root: Option<String>, adopted_at_ms| {
            serde_json::to_string(&RunnerHeadBinding {
                agent_id: agent.into(),
                runner_module: chat.runner_module.clone(),
                harness: chat.harness.clone(),
                native_session: chat.session.clone(),
                project_root: root
                    .filter(|root| !root.is_empty())
                    .unwrap_or_else(|| project_root.into()),
                model: Value::Null,
                plan: Value::Null,
                plan_identity: String::new(),
                host_started_at_ms: None,
                adopted_at_ms,
            })
            .map_err(json_error)
        };
        tx.prepare_cached(
            "INSERT OR REPLACE INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,
                target_harness,target_model_json,destination_binding_json,phase,state,origin,history,
                sealed_json,ended_at_ms,done_notice_sent,progress_json)
             VALUES(?1,?2,?3,?4,?5,'{}',?6,'committed','done','operator',?7,?8,?9,1,
                '{\"arrived_with_move\":true}')",
        )?
        .execute(params![
            switch.switch_id,
            agent,
            binding(&switch.from, from_root, None)?,
            switch.source_epoch,
            switch.to.harness,
            binding(&switch.to, to_root, switch.at_ms)?,
            switch.history.as_str(),
            switch.sealed_json,
            switch.at_ms,
        ])?;
    }
    let sessions: Vec<_> = switches
        .iter()
        .flat_map(|switch| [&switch.from, &switch.to])
        .chain([current])
        .map(|chat| {
            (
                chat.runner_module.as_str(),
                chat.harness.as_str(),
                chat.session.as_str(),
            )
        })
        .collect();
    let parts: Vec<_> = switches
        .iter()
        .filter_map(ChatSwitch::parts)
        .flatten()
        .collect();
    runner_history_release::forget_arrived(tx, agent, &sessions, &parts)
}

/// Queue what the chat left behind on the computer it moved away from. Only what
/// the exported package named may go: anything else exists only here.
pub(super) fn release_left(
    tx: &Transaction<'_>,
    header: &MoveHeader,
    now: i64,
) -> rusqlite::Result<()> {
    let mut carried = MovedAway::default();
    for switch in &header.chat_switches {
        if let Some(parts) = switch.parts() {
            carried.switches.insert(switch.switch_id.clone());
            carried.parts.extend(parts);
        }
    }
    runner_history_release::record_moved_away(
        tx,
        &header.agent_id,
        (&header.harness, &header.native_session),
        &carried,
        now,
    )
}
