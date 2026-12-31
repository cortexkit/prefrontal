//! Switches that leave a chat's closed messages where they were written.
//!
//! The runner that wrote closed messages keeps them in sealed parts. A sealed
//! switch hands the next runner the list of those parts and moves only the
//! messages after the last one. The list of the newest committed sealed switch
//! is the only record of where a chat's older messages are. It is empty while
//! nothing of the chat is closed; the switch then moves every message.

use super::{
    app_switch_steps, initial_step_states, load_app, start_abort, write_call_reply, FreezeBlocker,
    FreezeReceipt, HarnessSwitch, SwitchCall, SwitchHistory, SwitchPhase, SwitchState, SwitchStep,
    SwitchStopCode, STALL_WINDOW_MS,
};
use crate::runner_head::RunnerHeadBinding;
use crate::{agent_move::json_error, board_generations, AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

/// The last message of a part: its number, its id, and the highest `§N§` number
/// the model had seen up to and including it.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PartEnd {
    pub ordinal: u64,
    pub mid: String,
    pub tag_checkpoint: u64,
}

/// Names one run of closed messages in the store of the runner that wrote them.
/// `locator`, `incarnation` and `position` mean something only to that store.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SealedPart {
    pub store: String,
    pub locator: String,
    pub incarnation: String,
    pub position: String,
    /// The number of the part's first message.
    pub first: u64,
    /// The highest `§N§` number before the part's first message.
    pub tag_before: u64,
    pub through: PartEnd,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NewestMessage {
    pub mid: String,
    pub source_entry: u64,
}

/// What a source answers once it froze a chat for a sealed switch.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SealedHistory {
    /// Empty when nothing of the chat is closed yet.
    pub parts: Vec<SealedPart>,
    /// Whether the messages in use fit the new model without another summary.
    pub fits: bool,
    /// Measured input tokens for the last request, when the source knows them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<u64>,
    pub through: NewestMessage,
}

pub enum SealedFreezeReply<'a> {
    /// `done` of `total` closed messages are sealed. The first freeze of a
    /// switch hasn't frozen the chat yet then.
    Sealing { done: u64, total: u64 },
    /// Frozen, but accepted input is still running.
    Busy(Option<&'a FreezeBlocker>),
    /// Frozen and idle. `None` when the source can't seal this chat.
    Frozen(Option<&'a SealedHistory>),
}

impl SealedFreezeReply<'_> {
    fn receipt(&self) -> FreezeReceipt {
        match self {
            Self::Sealing { .. } => FreezeReceipt::Sealing,
            Self::Busy(_) => FreezeReceipt::Busy,
            Self::Frozen(Some(_)) => FreezeReceipt::Frozen,
            Self::Frozen(None) => FreezeReceipt::Unsealed,
        }
    }
}

/// Until the chat is frozen and idle the reply stays null, so that the driver
/// and a cleanup ask the source once more. In a cleanup every answer counts.
fn saved_receipt(receipt: FreezeReceipt, aborting: bool) -> Value {
    if aborting || matches!(receipt, FreezeReceipt::Frozen | FreezeReceipt::Unsealed) {
        json!(receipt)
    } else {
        Value::Null
    }
}

const BEST_DONE: &str = "_seal_best_done";
const STALL_DEADLINE: &str = "_seal_stall_deadline_ms";

pub fn sealed_switch_steps() -> impl Iterator<Item = SwitchStep> {
    use SwitchStep::*;
    [
        Seal,
        Hold,
        WrapUp,
        Export,
        Import,
        Check,
        CodeHistory,
        MoveMemory,
        FirstView,
        Start,
        Leave,
    ]
    .into_iter()
}

/// The pairs a copy switch started from the app can move.
pub(in crate::runner_head::switch_harness) fn copy_can_move(
    source: &RunnerHeadBinding,
    target_harness: &str,
) -> bool {
    source.runner_module == "thalamus-harness"
        && matches!(source.harness.as_str(), "opencode2" | "claude-code")
        && source.harness != target_harness
}

/// Whether the chat's older messages exist only in sealed parts, so that a copy
/// of the chat would lose them: a sealed switch of this chat was committed with
/// at least one part, or its runner once refused to move it without its parts.
/// A committed sealed switch whose list is missing counts as one with parts.
pub(crate) fn chat_depends_on_parts(
    c: &Connection,
    agent: &str,
    harness: &str,
    session: &str,
) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM runner_head_harness_switch
          WHERE agent_id=?1 AND ((phase='committed' AND history='sealed'
              AND coalesce(json_array_length(sealed_json,'$.parts'),1)>0)
            OR (json_extract(abort_detail_json,'$.code')='sealed_history_required'
                AND json_extract(source_binding_json,'$.harness')=?2
                AND json_extract(source_binding_json,'$.native_session')=?3)))",
        params![agent, harness, session],
        |row| row.get(0),
    )
}

pub(in crate::runner_head::switch_harness) fn source_depends_on_parts(
    c: &Connection,
    source: &RunnerHeadBinding,
) -> rusqlite::Result<bool> {
    chat_depends_on_parts(c, &source.agent_id, &source.harness, &source.native_session)
}

impl HarnessSwitch {
    /// Whether the new session was imported without a move list. A runner names
    /// none exactly when the old session had no compaction provider, so there is
    /// no memory to move, and the new session must start without one too.
    pub fn imported_without_list(&self) -> bool {
        self.history == SwitchHistory::Sealed
            && self
                .app
                .as_ref()
                .and_then(|app| app.call_replies.get(&SwitchCall::Import))
                .is_some_and(|import| import.is_object() && import["list"].is_null())
    }
}

fn can_become_copy(c: &Connection, switch: &HarnessSwitch) -> rusqlite::Result<bool> {
    // No runner translates a whole chat into Pi.
    Ok(copy_can_move(&switch.source, &switch.target_harness)
        && switch.target_harness != "pi"
        && !source_depends_on_parts(c, &switch.source)?)
}

/// Keep the driver's own numbers out of the progress shown to the person.
pub(super) fn take_private_progress(progress: &mut Option<Value>) -> Option<i64> {
    let shown = progress.as_mut()?.as_object_mut()?;
    shown.remove(BEST_DONE);
    let deadline = shown.remove(STALL_DEADLINE)?;
    // Sealing that isn't shown leaves nothing else here.
    if shown.is_empty() {
        *progress = None;
    }
    deadline.as_i64()
}

fn record_sealing(
    c: &Connection,
    id: &str,
    step: SwitchStep,
    done: u64,
    total: u64,
    now: i64,
) -> rusqlite::Result<()> {
    let saved: Option<String> = c.query_row(
        "SELECT progress_json FROM runner_head_harness_switch WHERE switch_id=?1",
        [id],
        |row| row.get(0),
    )?;
    let mut progress: Value = saved
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(json_error)?
        .unwrap_or_else(|| json!({}));
    // Only a count above every earlier one is progress. A count that falls and
    // climbs back would otherwise keep a stuck switch open forever.
    let best = progress[BEST_DONE].as_u64();
    if best.is_none_or(|best| done > best) {
        progress[BEST_DONE] = json!(done);
        progress[STALL_DEADLINE] = json!(now.saturating_add(STALL_WINDOW_MS));
    }
    // Only the seal step shows the count to the person.
    if step == SwitchStep::Seal {
        progress["done"] = json!(done);
        progress["total"] = json!(total);
    }
    c.execute(
        "UPDATE runner_head_harness_switch SET progress_json=?2,
           step_states_json=CASE step WHEN 'seal' THEN json_set(step_states_json,'$.seal','running')
             ELSE step_states_json END
         WHERE switch_id=?1",
        params![id, progress.to_string()],
    )?;
    Ok(())
}

impl AlfonsoCoreStore {
    /// Save what the source answered to a freeze. The first answer that isn't
    /// `Sealing` means the source refuses sends from now on, so the same write
    /// moves the switch to `hold`. The inbox has held its messages since the start.
    ///
    /// Like every reply, it is saved even when a cancel won meanwhile, because
    /// the cleanup needs to know whether the chat was frozen. It then changes
    /// neither the step nor the hold.
    pub fn record_sealed_freeze_reply(
        &self,
        id: &str,
        reply: SealedFreezeReply<'_>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx = board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let Some(switch) = load_app(&tx, id)? else {
                return Ok(false);
            };
            let app = switch.app.as_ref().ok_or(rusqlite::Error::InvalidQuery)?;
            if switch.history != SwitchHistory::Sealed
                || switch.state != SwitchState::Running
                || app.point_of_no_return_at_ms.is_some()
                || !app.attempted_calls.contains(&SwitchCall::Freeze)
                || !matches!(app.step, SwitchStep::Seal | SwitchStep::Hold)
            {
                return Ok(false);
            }
            // Ending a paused turn can put a waiting summary into force, and then
            // there is more to seal. The person sees the count again.
            let seals_again = match &reply {
                SealedFreezeReply::Sealing { done, total } if app.step == SwitchStep::Hold => {
                    Some((*done, *total))
                }
                _ => None,
            };
            // The source may have frozen the chat before it found more to pack, so the
            // receipt still tells a cleanup to thaw it.
            let reply = match reply {
                SealedFreezeReply::Sealing { .. } if app.step == SwitchStep::Hold => {
                    SealedFreezeReply::Busy(None)
                }
                reply => reply,
            };
            let blocker = match &reply {
                SealedFreezeReply::Busy(blocker) => *blocker,
                _ => None,
            };
            let blocker = blocker
                .map(serde_json::to_string)
                .transpose()
                .map_err(json_error)?;
            if app.abort.is_none() {
                if let Some((done, total)) = seals_again {
                    tx.execute(
                        "UPDATE runner_head_harness_switch SET step='seal',
                           step_states_json=json_set(step_states_json,'$.seal','running','$.hold','pending')
                         WHERE switch_id=?1",
                        [id],
                    )?;
                    record_sealing(&tx, id, SwitchStep::Seal, done, total, now)?;
                }
                match &reply {
                    SealedFreezeReply::Sealing { done, total } => {
                        record_sealing(&tx, id, app.step, *done, *total, now)?;
                    }
                    _ if app.step == SwitchStep::Seal => {
                        tx.execute(
                            "UPDATE runner_head_harness_switch SET step='hold', until_ms=NULL,
                               step_states_json=json_set(step_states_json,'$.seal','done','$.hold','running'),
                               progress_json=nullif(json_remove(progress_json,'$.done','$.total',
                                 '$._seal_best_done','$._seal_stall_deadline_ms'),'{}')
                             WHERE switch_id=?1",
                            [id],
                        )?;
                        // Versions before 0.1.15 began the hold only here.
                        crate::inbox::establish_agent_move_hold(&tx, &switch.source.agent_id, now)?;
                    }
                    _ => {}
                }
                if let SealedFreezeReply::Frozen(sealed) = &reply {
                    tx.execute(
                        "UPDATE runner_head_harness_switch SET sealed_json=?2,
                           progress_json=nullif(json_remove(progress_json,'$._freeze_blocker'),'{}')
                         WHERE switch_id=?1",
                        params![
                            id,
                            sealed
                                .map(serde_json::to_string)
                                .transpose()
                                .map_err(json_error)?
                        ],
                    )?;
                }
            }
            let saved = saved_receipt(reply.receipt(), app.abort.is_some());
            write_call_reply(&tx, id, SwitchCall::Freeze, &saved, blocker)?;
            tx.commit_at(now)?;
            Ok(true)
        })
    }

    /// Save what the source answered when it was asked again after the summary.
    /// The later border and its longer list of parts replace the first ones in
    /// the same write as the receipt, and only before anything was exported: the
    /// exported package and the list sent with its import have to name the same
    /// border. Any other answer leaves the first border in place.
    pub fn record_sealed_freeze_again_reply(
        &self,
        id: &str,
        reply: SealedFreezeReply<'_>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            let Some(switch) = load_app(tx, id)? else {
                return Ok(false);
            };
            let app = switch.app.as_ref().ok_or(rusqlite::Error::InvalidQuery)?;
            let aborting = app.abort.is_some();
            if switch.history != SwitchHistory::Sealed
                || switch.state != SwitchState::Running
                || app.point_of_no_return_at_ms.is_some()
                || !app.attempted_calls.contains(&SwitchCall::FreezeAgain)
                || app.step != SwitchStep::Export
                || (!aborting && app.attempted_calls.contains(&SwitchCall::Export))
            {
                return Ok(false);
            }
            match &reply {
                _ if aborting => {}
                SealedFreezeReply::Sealing { done, total } => {
                    record_sealing(tx, id, app.step, *done, *total, now)?;
                }
                SealedFreezeReply::Frozen(Some(sealed)) => {
                    tx.execute(
                        "UPDATE runner_head_harness_switch SET sealed_json=?2 WHERE switch_id=?1",
                        params![id, serde_json::to_string(sealed).map_err(json_error)?],
                    )?;
                }
                SealedFreezeReply::Busy(_) | SealedFreezeReply::Frozen(None) => {}
            }
            let saved = saved_receipt(reply.receipt(), aborting);
            write_call_reply(tx, id, SwitchCall::FreezeAgain, &saved, None)?;
            Ok(true)
        })
    }

    /// Go from `hold` straight to `export` and let the destination check the
    /// first request. The summary step leaves the step list until needed.
    pub fn skip_sealed_switch_summary(&self, id: &str, now: i64) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            Ok(tx.execute(
                "UPDATE runner_head_harness_switch SET step='export', until_ms=NULL, retry_deadline_ms=NULL,
                   step_states_json=json_remove(
                     json_set(step_states_json,'$.hold','done','$.export','running'),'$.wrap_up'),
                   progress_json=nullif(json_remove(progress_json,'$.owner_transport'),'{}')
                 WHERE switch_id=?1 AND origin='app' AND history='sealed' AND phase='open'
                   AND state='running' AND step='hold' AND abort_code IS NULL
                    AND sealed_json IS NOT NULL",
                [id],
            )? == 1)
        })
    }

    /// Drop the first staging scope only after the runner confirmed its abort.
    /// The new name, summary reason, and empty receipts for the next preparation
    /// must become visible together so a restart never replays to the wrong chat.
    pub fn retry_sealed_switch_with_summary(
        &self,
        id: &str,
        destination_name: &str,
        memory_id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            let Some(switch) = load_app(tx, id)? else {
                return Ok(false);
            };
            let changed = tx.execute(
                "UPDATE runner_head_harness_switch SET step='wrap_up',
                    scope_staged=0, destination_binding_json=NULL, destination_name=?2,
                    until_ms=NULL, retry_deadline_ms=NULL, progress_json=NULL,
                    step_states_json=json_set(step_states_json,'$.wrap_up','running',
                        '$.export','pending','$.import','pending','$.check','pending'),
                    attempted_calls_json=(SELECT json_group_array(value) FROM json_each(attempted_calls_json)
                        WHERE value NOT IN ('export','import','check','abort_destination')),
                    call_replies_json=json_set(json_remove(call_replies_json,
                        '$.export','$.import','$.check','$.abort_destination'),
                        '$.summary_reason','first_request_too_large','$.retry_memory_id',?3)
                 WHERE switch_id=?1 AND origin='app' AND history='sealed' AND phase='open'
                    AND state='running' AND step='check' AND abort_code IS NULL
                    AND point_of_no_return_at_ms IS NULL AND scope_staged=1 AND destination_name<>?2
                    AND json_type(step_states_json,'$.wrap_up') IS NULL
                    AND json_extract(call_replies_json,'$.abort_destination')=1",
                params![id, destination_name, memory_id],
            )? == 1;
            if changed {
                crate::session_scope::refresh_agent_scope_tx(tx, &switch.source.agent_id, now)?;
            }
            Ok(changed)
        })
    }

    /// Turn a sealed switch into a copy switch after its source answered that it
    /// can't seal the chat. The source must have confirmed the thaw first. The
    /// row then looks like a copy switch that just started, except that its
    /// inbox hold goes on. This can happen only once, since the row is no longer
    /// a sealed switch, and never for a chat that depends on its parts. The name
    /// chosen for the new chat goes too, since some harnesses name a copy
    /// themselves.
    pub fn restart_sealed_switch_as_copy(
        &self,
        id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            let Some(switch) = load_app(tx, id)? else {
                return Ok(false);
            };
            if !can_become_copy(tx, &switch)? {
                return Ok(false);
            }
            let steps = initial_step_states(app_switch_steps(&switch.target_harness))?;
            Ok(tx.execute(
                "UPDATE runner_head_harness_switch SET history='copy', sealed_json=NULL, destination_name=NULL,
                   step='hold', step_states_json=?2, attempted_calls_json='[]',
                   call_replies_json='{}', progress_json=NULL, until_ms=NULL, retry_deadline_ms=NULL
                 WHERE switch_id=?1 AND origin='app' AND history='sealed' AND phase='open'
                   AND state='running' AND step='hold' AND abort_code IS NULL
                   AND json_extract(call_replies_json,'$.freeze')='Unsealed'
                   AND json_extract(call_replies_json,'$.abort_source')=1",
                params![id, steps],
            )? == 1)
        })
    }

    pub fn begin_sealed_switch_abort(
        &self,
        id: &str,
        step: SwitchStep,
        code: SwitchStopCode,
        message: &str,
        detail: &Value,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        use SwitchStopCode::{SealStalled, SealedHistoryMismatch, SealedHistoryUnavailable};
        if !matches!(
            code,
            SealStalled | SealedHistoryMismatch | SealedHistoryUnavailable
        ) {
            return Ok(false);
        }
        self.write_app_switch(now, |tx| {
            start_abort(tx, id, step, code, message, Some(detail), now)
        })
    }

    /// Whether a copy of this chat would lose its older messages.
    pub fn runner_head_chat_depends_on_parts(
        &self,
        source: &RunnerHeadBinding,
    ) -> Result<bool, CoreStoreError> {
        self.with_read(|c| source_depends_on_parts(c, source))
    }

    /// Whether a sealed switch that can't be sealed may continue as a copy.
    pub fn sealed_switch_can_become_copy(&self, id: &str) -> Result<bool, CoreStoreError> {
        self.with_read(|c| {
            let Some(switch) = load_app(c, id)? else {
                return Ok(false);
            };
            Ok(switch.phase == SwitchPhase::Open && can_become_copy(c, &switch)?)
        })
    }

    /// The sealed parts that hold the agent's older messages, oldest first. The
    /// list is empty when the last sealed switch found nothing closed, and
    /// `None` when no sealed switch of the agent was committed. A committed sealed
    /// switch without its list is an error, never "no parts": a caller that
    /// took it for none would copy the chat without its older messages.
    pub fn runner_head_sealed_parts(
        &self,
        agent: &str,
    ) -> Result<Option<Vec<SealedPart>>, CoreStoreError> {
        self.with_read(|c| {
            // Every committed switch raised the residence epoch by one.
            c.query_row(
                "SELECT sealed_json FROM runner_head_harness_switch
                 WHERE agent_id=?1 AND phase='committed' AND history='sealed'
                 ORDER BY source_epoch DESC, rowid DESC LIMIT 1",
                [agent],
                |row| row.get::<_, Option<String>>(0),
            )
            .optional()?
            .map(|sealed| {
                let sealed = sealed.ok_or(rusqlite::Error::InvalidQuery)?;
                let sealed: SealedHistory = serde_json::from_str(&sealed).map_err(json_error)?;
                Ok(sealed.parts)
            })
            .transpose()
        })
    }

    /// Every session the agent's chat ran in before its current one, oldest
    /// first, also those a copy switch left.
    pub fn runner_head_left_sessions(
        &self,
        agent: &str,
    ) -> Result<Vec<RunnerHeadBinding>, CoreStoreError> {
        self.with_read(|c| {
            c.prepare(
                "SELECT source_binding_json FROM runner_head_harness_switch
                 WHERE agent_id=?1 AND phase='committed' ORDER BY source_epoch, rowid",
            )?
            .query_map([agent], |row| {
                serde_json::from_str(&row.get::<_, String>(0)?).map_err(json_error)
            })?
            .collect()
        })
    }
}
