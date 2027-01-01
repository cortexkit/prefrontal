//! Durable state for app-owned switches. The store's app entry points (omitting
//! the store receiver and `Result` wrapper) are:
//!
//! ```text
//! start_sealed_runner_head_switch(id, agent, source, harness, model, now) -> StartSwitch
//! app_runner_head_switch(id) -> Option<HarnessSwitch>
//! latest_app_runner_head_switch(agent) -> Option<HarnessSwitch>
//! open_runner_head_switch_for_agent(agent) -> Option<HarnessSwitch>
//! app_runner_head_switches_needing_driver() -> Vec<String>
//! cancel_app_runner_head_switch(id, message, now) -> AppSwitchCancel
//! begin_app_runner_head_switch_abort(id, step, code, message, now) -> bool
//! enter_app_runner_head_switch_postpoint(id, now) -> AppSwitchPostpoint
//! set_app_runner_head_switch_step(id, expected, step, state, until_ms, now) -> bool
//! record_app_runner_head_switch_progress(id, progress, state, until_ms, now) -> bool
//! pin_app_runner_head_switch_destination_name(id, name, now) -> bool
//! mark_app_runner_head_switch_call_attempted(id, call, now) -> bool
//! record_app_runner_head_switch_call_reply(id, call, reply, now) -> bool
//! record_app_runner_head_switch_first_send(id, attempt, receipt, now) -> bool
//! set_app_runner_head_switch_recheck(id, recheck, now) -> bool
//! mark_app_runner_head_switch_stuck(id, code, message, now) -> bool
//! mark_app_runner_head_switch_done_notice_sent(id, now) -> bool
//! mark_app_runner_head_switch_stuck_notice_sent(id, episode, now) -> bool
//! send_app_runner_head_switch_waiting_notice(id, content, now)
//! ```
//!
//! `sealed` holds the entry points only a switch with sealed history uses.
//!
//! Cutover and hold release reuse `confirm_runner_head_switch_adopted`,
//! `finish_runner_head_switch`, and `abort_runner_head_switch`.

use super::{read_switch, source_epoch, HarnessSwitch, SwitchPhase};
use crate::user_notice::{send_system_notice_content_conn, UserNoticeContent};
use crate::{agent_move::json_error, board_generations, AlfonsoCoreStore, CoreStoreError};
use rusqlite::{params, Connection, OptionalExtension, Row, TransactionBehavior};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

mod legacy_copy;
mod retire;
mod sealed;
mod source_release;
pub(crate) use retire::has_retired_app_switch;
pub(crate) use retire::retired_switch_agent;
pub use retire::RetiredSwitchCleanup;
#[cfg(test)]
pub(crate) use retire::RETIRED_APP_SWITCHES;
pub(crate) use sealed::chat_depends_on_parts;
pub(super) use sealed::source_depends_on_parts;
pub use sealed::{
    sealed_switch_steps, NewestMessage, PartEnd, SealedFreezeReply, SealedHistory, SealedPart,
};

const STALL_WINDOW_MS: i64 = 60 * 60 * 1000;
/// How long a frozen chat's last turn may keep the switch and the inbox waiting.
const HOLD_LIMIT_MS: i64 = 15 * 60 * 1000;
const STALLED_STOP_SQL: &str = "(stopped_code IN ('wrap_up_stalled','seal_stalled') OR
    (stopped_code='check_failed' AND json_extract(abort_detail_json,'$.reason')='no_progress') OR
    (stopped_code='freeze_refused' AND json_extract(abort_detail_json,'$.reason') IN ('turn_paused','turn_too_long')))";
/// A switch that was given up for any other reason carries this mark from the
/// moment it ends. Versions that didn't tell anybody about such a switch left
/// rows with `done_notice_sent=0` too, and those must stay quiet after an update.
const GIVEN_UP_STOP_SQL: &str = "json_extract(progress_json,'$._given_up_notice') IS NOT NULL";

macro_rules! switch_enum {
    ($name:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
        pub enum $name {
            $(#[serde(rename = $text)] $variant),+
        }

        impl $name {
            pub fn as_str(self) -> &'static str {
                match self { $(Self::$variant => $text),+ }
            }
        }
    };
}

// Old copy rows remain readable. New switches leave finished messages in parts.
switch_enum!(SwitchHistory { LegacyCopy => "copy", Sealed => "sealed" });
switch_enum!(SwitchState {
    Running => "running", Done => "done", Aborted => "aborted", Stuck => "stuck",
});
switch_enum!(SwitchStep {
    Seal => "seal", Hold => "hold", WrapUp => "wrap_up", Translate => "translate",
    Export => "export", Import => "import",
    Check => "check", CodeHistory => "code_history", MoveMemory => "move_memory",
    FirstView => "first_view", Start => "start", Leave => "leave",
});
switch_enum!(SwitchStepState {
    Pending => "pending", Running => "running", Waiting => "waiting", Done => "done", Failed => "failed",
});
switch_enum!(SwitchStopCode {
    Cancelled => "cancelled", WrapUpFailed => "wrap_up_failed", FreezeRefused => "freeze_refused",
    MemoryNotReady => "memory_not_ready", WrapUpStalled => "wrap_up_stalled",
    TranslateRefused => "translate_refused", ImportRefused => "import_refused",
    CheckFailed => "check_failed", SourceReceived => "source_received", DestinationConflict => "destination_conflict",
    TimedOut => "timed_out", AbortUnconfirmed => "abort_unconfirmed", MoveFailed => "move_failed",
    SourceAdvanced => "source_advanced", ViewRejected => "view_rejected",
    OwnerRefused => "owner_refused", OwnerReplyUnreadable => "owner_reply_unreadable",
    OwnerUnreachable => "owner_unreachable",
    SealStalled => "seal_stalled", SealedHistoryMismatch => "sealed_history_mismatch",
    SealedHistoryUnavailable => "sealed_history_unavailable",
});
switch_enum!(AppSwitchStall {
    WrapUp => "wrap_up_stalled", Check => "check_stalled", Seal => "seal_stalled",
    TurnPaused => "turn_paused", TurnTooLong => "turn_too_long",
    // Any other reason, such as a module that refused a step or didn't answer.
    GivenUp => "given_up",
});
switch_enum!(SwitchCall {
    Freeze => "freeze", WrapUpStart => "wrap_up_start", SummarizerRead => "summarizer_read",
    SummarizerWatch => "summarizer_watch", Translate => "translate", Import => "import", Check => "check",
    MoveRun => "move_run", CopySession => "copy_session", InstallView => "install_view",
    Compose => "compose", FirstSend => "first_send",
    Register => "register", EndBinding => "end_binding", ReleaseSource => "release_source",
    ReleaseDestination => "release_destination", AbortSource => "abort_source",
    CommitThalamus => "commit_thalamus",
    InputLimit => "input_limit", Export => "export", AbortDestination => "abort_destination",
    Leave => "leave", SettleSends => "settle_sends", FreezeAgain => "freeze_again",
    PlanCompaction => "plan_compaction",
    // Not calls: durable inputs for the next step or preparation.
    SummaryReason => "summary_reason",
    RetryMemoryId => "retry_memory_id",
});

pub fn app_switch_steps(harness: &str) -> impl Iterator<Item = SwitchStep> + '_ {
    use SwitchStep::*;
    [
        Hold,
        WrapUp,
        Translate,
        Import,
        Check,
        CodeHistory,
        MoveMemory,
        FirstView,
        Start,
    ]
    .into_iter()
    .filter(move |step| *step != Import || harness == "broca")
}

#[derive(Debug)]
pub struct AppSwitchProgress {
    pub step: SwitchStep,
    pub steps: BTreeMap<SwitchStep, SwitchStepState>,
    pub destination_name: Option<String>,
    pub attempted_calls: BTreeSet<SwitchCall>,
    pub call_replies: BTreeMap<SwitchCall, Value>,
    pub freeze_blocker: Option<FreezeBlocker>,
    pub first_send_attempt: i64,
    pub first_send_reply: Option<Value>,
    pub until_ms: Option<i64>,
    pub progress: Option<Value>,
    pub retry_refusals: Vec<Value>,
    pub wrap_up_stall_deadline_ms: Option<i64>,
    pub seal_stall_deadline_ms: Option<i64>,
    pub cancellable: bool,
    pub point_of_no_return_at_ms: Option<i64>,
    pub retry_deadline_ms: Option<i64>,
    pub cancel_at_ms: Option<i64>,
    pub abort: Option<SwitchAbort>,
    pub recheck: bool,
    pub stopped: Option<SwitchStopped>,
    pub started_at_ms: i64,
    pub ended_at_ms: Option<i64>,
    pub done_notice_sent: bool,
    /// The switch ended for a reason that `SwitchStopped::stall` doesn't name,
    /// and the person and the Fonso have to be told about it.
    pub given_up_notice: bool,
    pub legacy_copy_finishing: bool,
    pub legacy_copy_incomplete: bool,
    pub stuck_episode: i64,
    pub stuck_notice_sent_through: i64,
}

#[derive(Debug, Eq, PartialEq)]
pub enum FirstSendReceipt {
    Pending,
    Landed(Value),
    NotDelivered(String),
}

pub fn first_send_is_pending(reply: &Value) -> bool {
    reply["state"] == "pending" || reply["delivered"]["as"] == "pending"
}

impl AppSwitchProgress {
    pub fn first_send_pending(&self) -> bool {
        self.first_send_reply
            .as_ref()
            .is_some_and(first_send_is_pending)
    }

    pub fn first_send_landed(&self) -> bool {
        self.first_send_reply.is_some() && !self.first_send_pending()
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct FreezeBlocker {
    pub code: String,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub call_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since_ms: Option<i64>,
}

#[derive(Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum FreezeReceipt {
    Busy,
    Frozen,
    /// The source is still sealing closed messages, so it isn't frozen yet.
    Sealing,
    /// The source froze the chat but can't leave its older messages in parts.
    Unsealed,
}

#[derive(Debug)]
pub struct SwitchAbort {
    pub step: SwitchStep,
    pub reason: SwitchStopped,
}

#[derive(Debug)]
pub struct SwitchStopped {
    pub code: SwitchStopCode,
    pub message: String,
    pub detail: Option<Value>,
}

impl SwitchStopped {
    /// The stops with a notice text of their own. The other ones share
    /// `AppSwitchStall::GivenUp`, which only an ended switch can say, see
    /// `AppSwitchProgress::given_up_notice`.
    pub fn stall(&self) -> Option<AppSwitchStall> {
        let reason = self
            .detail
            .as_ref()
            .and_then(|detail| detail["reason"].as_str());
        match (self.code, reason) {
            (SwitchStopCode::WrapUpStalled, _) => Some(AppSwitchStall::WrapUp),
            (SwitchStopCode::SealStalled, _) => Some(AppSwitchStall::Seal),
            (SwitchStopCode::CheckFailed, Some("no_progress")) => Some(AppSwitchStall::Check),
            (SwitchStopCode::FreezeRefused, Some("turn_paused")) => {
                Some(AppSwitchStall::TurnPaused)
            }
            (SwitchStopCode::FreezeRefused, Some("turn_too_long")) => {
                Some(AppSwitchStall::TurnTooLong)
            }
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AppSwitchCancel {
    Started,
    Unchanged,
    NotCancellable,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AppSwitchPostpoint {
    Entered,
    AlreadyEntered,
    Aborting,
    SourceReceived,
    NotRunning,
}

/// Whether the person and the Fonso still have to hear that this switch is given
/// up. The person knows about a cancel, and nobody reads for a retired Fonso.
pub(super) fn owes_given_up_notice(
    c: &Connection,
    switch: &HarnessSwitch,
    identity_cut: bool,
) -> rusqlite::Result<bool> {
    let stopped = switch.app.as_ref().and_then(|app| app.stopped.as_ref());
    if stopped.is_none_or(|stopped| {
        (stopped.code == SwitchStopCode::Cancelled
            && stopped
                .detail
                .as_ref()
                .and_then(|detail| detail["reason"].as_str())
                != Some("legacy_copy_retired"))
            || stopped.stall().is_some()
    }) {
        return Ok(false);
    }
    Ok(!retire::agent_is_retired(
        c,
        &switch.source.agent_id,
        identity_cut,
    )?)
}

pub(super) fn column_enum<T: serde::de::DeserializeOwned>(
    row: &Row<'_>,
    name: &str,
) -> rusqlite::Result<T> {
    let text: String = row.get(name)?;
    serde_json::from_value(Value::String(text)).map_err(json_error)
}

fn optional_json<T: serde::de::DeserializeOwned>(
    row: &Row<'_>,
    name: &str,
) -> rusqlite::Result<Option<T>> {
    row.get::<_, Option<String>>(name)?
        .map(|text| serde_json::from_str(&text).map_err(json_error))
        .transpose()
}

fn read_json<T: serde::de::DeserializeOwned>(row: &Row<'_>, name: &str) -> rusqlite::Result<T> {
    optional_json(row, name)?.ok_or(rusqlite::Error::InvalidQuery)
}

pub(super) fn load_progress(row: &Row<'_>) -> rusqlite::Result<AppSwitchProgress> {
    let detail: Option<Value> = optional_json(row, "abort_detail_json")?;
    let abort = if let Some(message) = row.get("abort_message")? {
        Some(SwitchAbort {
            step: column_enum(row, "abort_step")?,
            reason: SwitchStopped {
                code: column_enum(row, "abort_code")?,
                message,
                detail: detail.clone(),
            },
        })
    } else {
        None
    };
    let stopped = if let Some(message) = row.get("stopped_message")? {
        let code = column_enum(row, "stopped_code")?;
        let progress: Option<Value> = optional_json(row, "progress_json")?;
        Some(SwitchStopped {
            code,
            message,
            detail: progress
                .and_then(|mut value| value.get_mut("owner_stop").map(Value::take))
                .or_else(|| {
                    abort
                        .as_ref()
                        .is_none_or(|abort| abort.reason.code == code)
                        .then_some(detail)
                        .flatten()
                }),
        })
    } else {
        None
    };
    let mut progress: Option<Value> = optional_json(row, "progress_json")?;
    let freeze_blocker = progress
        .as_mut()
        .and_then(Value::as_object_mut)
        .and_then(|value| value.remove("_freeze_blocker"))
        .map(serde_json::from_value)
        .transpose()
        .map_err(json_error)?;
    // Retry refusals belong to the driver, not to the app's step progress.
    let retry_refusals = progress
        .as_mut()
        .and_then(Value::as_object_mut)
        .and_then(|value| value.remove("_retry_refusals"))
        .and_then(|value| match value {
            Value::Array(refusals) => Some(refusals),
            _ => None,
        })
        .unwrap_or_default();
    let given_up_notice = progress
        .as_mut()
        .and_then(Value::as_object_mut)
        .and_then(|value| value.remove("_given_up_notice"))
        .is_some();
    let hold_evidence = progress
        .as_mut()
        .and_then(Value::as_object_mut)
        .and_then(|value| value.remove("_session_hold"))
        .is_some();
    let legacy_copy = progress
        .as_mut()
        .and_then(Value::as_object_mut)
        .and_then(|value| value.remove("_legacy_copy_incomplete"))
        .and_then(|value| value.as_bool());
    if (freeze_blocker.is_some()
        || !retry_refusals.is_empty()
        || given_up_notice
        || hold_evidence
        || legacy_copy.is_some())
        && progress
            .as_ref()
            .and_then(Value::as_object)
            .is_some_and(serde_json::Map::is_empty)
    {
        progress = None;
    }
    // Keep the driver's deadline out of the owner's progress shown in the app.
    let wrap_up_stall_deadline_ms = progress
        .as_mut()
        .and_then(Value::as_object_mut)
        .and_then(|value| value.remove("_wrap_up_stall_deadline_ms"))
        .and_then(|deadline| deadline.as_i64());
    let seal_stall_deadline_ms = sealed::take_private_progress(&mut progress);
    Ok(AppSwitchProgress {
        step: column_enum(row, "step")?,
        steps: read_json(row, "step_states_json")?,
        destination_name: row.get("destination_name")?,
        attempted_calls: read_json(row, "attempted_calls_json")?,
        call_replies: read_json(row, "call_replies_json")?,
        freeze_blocker,
        first_send_attempt: row.get("first_send_attempt")?,
        first_send_reply: optional_json(row, "first_send_reply_json")?,
        until_ms: row.get("until_ms")?,
        progress,
        retry_refusals,
        wrap_up_stall_deadline_ms,
        seal_stall_deadline_ms,
        cancellable: row.get("cancellable")?,
        point_of_no_return_at_ms: row.get("point_of_no_return_at_ms")?,
        retry_deadline_ms: row.get("retry_deadline_ms")?,
        cancel_at_ms: row.get("cancel_at_ms")?,
        abort,
        recheck: row.get("recheck")?,
        stopped,
        started_at_ms: row.get("started_at_ms")?,
        ended_at_ms: row.get("ended_at_ms")?,
        // On an aborted switch this acknowledges both stop notices.
        done_notice_sent: row.get("done_notice_sent")?,
        given_up_notice,
        legacy_copy_finishing: legacy_copy.is_some(),
        legacy_copy_incomplete: legacy_copy.unwrap_or(false),
        stuck_episode: row.get("stuck_episode")?,
        stuck_notice_sent_through: row.get("stuck_notice_sent_through")?,
    })
}

fn retry_deadline(now: i64) -> i64 {
    now.saturating_add(60 * 60 * 1000)
}

fn step_key(step: SwitchStep) -> String {
    format!("$.{}", step.as_str())
}

pub(super) fn initial_step_states(
    steps: impl IntoIterator<Item = SwitchStep>,
) -> rusqlite::Result<String> {
    let steps: BTreeMap<_, _> = steps
        .into_iter()
        .map(|s| (s, SwitchStepState::Pending))
        .collect();
    serde_json::to_string(&steps).map_err(json_error)
}

pub(super) fn resume_stuck(
    c: &Connection,
    switch: &HarnessSwitch,
    now: i64,
    identity_cut: bool,
) -> rusqlite::Result<bool> {
    let Some(app) = &switch.app else {
        return Ok(false);
    };
    let Some(stopped) = &app.stopped else {
        return Ok(false);
    };
    if switch.state != SwitchState::Stuck
        || (switch.is_legacy_copy() && app.point_of_no_return_at_ms.is_some())
        || (app.point_of_no_return_at_ms.is_some()
            && retire::agent_is_retired(c, &switch.source.agent_id, identity_cut)?)
    {
        return Ok(false);
    }
    let (step, state) = match stopped.code {
        SwitchStopCode::AbortUnconfirmed => {
            let abort = app.abort.as_ref().ok_or(rusqlite::Error::InvalidQuery)?;
            (abort.step, SwitchStepState::Failed)
        }
        SwitchStopCode::OwnerRefused | SwitchStopCode::OwnerReplyUnreadable
            if app.abort.is_some() =>
        {
            (app.step, SwitchStepState::Failed)
        }
        SwitchStopCode::SourceAdvanced => (SwitchStep::Start, SwitchStepState::Running),
        _ => (app.step, SwitchStepState::Running),
    };
    let refresh_view = stopped.code == SwitchStopCode::ViewRejected;
    let resumed_stop = if refresh_view {
        Some(stopped)
    } else {
        app.abort.as_ref().map(|a| &a.reason)
    };
    // Discard the refused view so a restart before the refresh still has to
    // ask Magic Context, but keep the install refusal until FirstView is done.
    let changed = c.execute(
        "UPDATE runner_head_harness_switch SET state='running', step=?2,
         step_states_json=json_set(step_states_json,?3,?4), retry_deadline_ms=?5,
         recheck=?6, stopped_code=?7, stopped_message=?8, until_ms=NULL,
         abort_detail_json=CASE WHEN abort_code IS NOT NULL OR ?9 THEN abort_detail_json END,
         call_replies_json=CASE WHEN ?9 THEN json_remove(call_replies_json,'$.move_run') ELSE call_replies_json END,
         progress_json=json_remove(progress_json,'$.owner_stop')
         WHERE switch_id=?1 AND origin='app' AND phase='open' AND state='stuck'",
        params![
            switch.id,
            step.as_str(),
            step_key(step),
            state.as_str(),
            retry_deadline(now),
            app.recheck || stopped.code == SwitchStopCode::MoveFailed,
            resumed_stop.map(|s| s.code.as_str()),
            resumed_stop.map(|s| s.message.as_str()),
            refresh_view,
        ],
    )? == 1;
    if changed {
        super::resolve_stuck_notices(c, &switch.id, "The move is being tried again.", now)?;
    }
    Ok(changed)
}

fn load_app(c: &Connection, id: &str) -> rusqlite::Result<Option<HarnessSwitch>> {
    c.query_row(
        "SELECT * FROM runner_head_harness_switch WHERE switch_id=?1 AND origin='app'",
        [id],
        read_switch,
    )
    .optional()
}

fn start_abort(
    c: &Connection,
    id: &str,
    step: SwitchStep,
    code: SwitchStopCode,
    message: &str,
    detail: Option<&Value>,
    now: i64,
) -> rusqlite::Result<bool> {
    Ok(c.execute(
        "UPDATE runner_head_harness_switch SET cancellable=0,
          cancel_at_ms=?2, abort_code=?3, abort_message=?4, abort_step=?5, abort_detail_json=?8,
          stopped_code=?3, stopped_message=?4, step=?5, until_ms=NULL,
          progress_json=CASE WHEN json_type(progress_json,'$._freeze_blocker') IS NOT NULL
             THEN nullif(json_remove(progress_json,'$._freeze_blocker'),'{}') ELSE progress_json END,
          step_states_json=json_set(step_states_json,?6,'failed'), retry_deadline_ms=?7
         WHERE switch_id=?1 AND origin='app' AND phase='open' AND state='running'
           AND point_of_no_return_at_ms IS NULL AND abort_code IS NULL AND step=?5",
        params![
            id,
            (code == SwitchStopCode::Cancelled).then_some(now),
            code.as_str(),
            message,
            step.as_str(),
            step_key(step),
            retry_deadline(now),
            detail.map(Value::to_string)
        ],
    )? == 1)
}

fn write_call_reply(
    c: &Connection,
    id: &str,
    call: SwitchCall,
    reply: &Value,
    blocker: Option<String>,
) -> rusqlite::Result<bool> {
    // A null freeze reply means the source isn't frozen and idle yet. Keep
    // displaying the last confirmed blocker until it is or the hold is abandoned.
    Ok(c.execute(
        "UPDATE runner_head_harness_switch SET call_replies_json=json_set(call_replies_json,?2,json(?3)),
           progress_json=CASE WHEN ?4='freeze' AND step='hold' AND abort_code IS NULL
                AND (?5 IS NOT NULL OR ?3=json_quote('Frozen')) THEN
             CASE WHEN ?5 IS NULL THEN nullif(json_remove(progress_json,'$._freeze_blocker'),'{}')
             ELSE json_set(coalesce(progress_json,'{}'),'$._freeze_blocker',json(?5)) END
           ELSE progress_json END
         WHERE switch_id=?1 AND origin='app' AND state='running'
          AND EXISTS (SELECT 1 FROM json_each(attempted_calls_json) WHERE value=?4)
          AND ((call_replies_json -> ?2) IS NOT json(?3)
            OR (?4='freeze' AND step='hold' AND abort_code IS NULL
                AND (?5 IS NOT NULL OR ?3=json_quote('Frozen'))
                AND (progress_json -> '$._freeze_blocker') IS NOT json(?5)))",
        params![id, format!("$.{}", call.as_str()), reply.to_string(), call.as_str(), blocker],
    )? == 1)
}

impl AlfonsoCoreStore {
    pub fn app_runner_head_switch(
        &self,
        id: &str,
    ) -> Result<Option<HarnessSwitch>, CoreStoreError> {
        self.with_read(|c| load_app(c, id))
    }

    pub fn latest_app_runner_head_switch(
        &self,
        agent: &str,
    ) -> Result<Option<HarnessSwitch>, CoreStoreError> {
        self.with_read(|c| {
            // Switches that arrived with a move are newer than every one before
            // them here. What the app showed then says nothing about the chat now.
            c.query_row(
                "SELECT * FROM runner_head_harness_switch AS s WHERE agent_id=?1 AND origin='app'
               AND NOT EXISTS(SELECT 1 FROM runner_head_harness_switch AS later
                 WHERE later.agent_id=s.agent_id AND later.rowid>s.rowid AND later.origin='operator'
                   AND json_extract(later.progress_json,'$.arrived_with_move'))
             ORDER BY rowid DESC LIMIT 1",
                [agent],
                read_switch,
            )
            .optional()
        })
    }

    pub fn open_runner_head_switch_for_agent(
        &self,
        agent: &str,
    ) -> Result<Option<HarnessSwitch>, CoreStoreError> {
        self.with_read(|c| {
            c.query_row(
                "SELECT * FROM runner_head_harness_switch WHERE agent_id=?1 AND phase='open'",
                [agent],
                read_switch,
            )
            .optional()
        })
    }

    pub fn app_runner_head_switches_needing_driver(&self) -> Result<Vec<String>, CoreStoreError> {
        self.with_read(|c| {
            let mut statement = c.prepare(&format!(
                "SELECT switch_id FROM runner_head_harness_switch WHERE origin='app' AND
                 (phase='open' OR stuck_episode>stuck_notice_sent_through OR
                  (done_notice_sent=0 AND (state='done' OR
                    (state='aborted' AND ({STALLED_STOP_SQL} OR {GIVEN_UP_STOP_SQL})))))",
            ))?;
            let rows = statement.query_map([], |r| r.get(0))?;
            rows.collect()
        })
    }

    pub fn cancel_app_runner_head_switch(
        &self,
        id: &str,
        message: &str,
        now: i64,
    ) -> Result<AppSwitchCancel, CoreStoreError> {
        self.with_conn(|c| {
            let tx =
                board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let Some(switch) = load_app(&tx, id)? else {
                return Ok(AppSwitchCancel::Unknown);
            };
            let app = switch.app.ok_or(rusqlite::Error::InvalidQuery)?;
            if switch.phase != SwitchPhase::Open || app.abort.is_some() {
                return Ok(AppSwitchCancel::Unchanged);
            }
            if !app.cancellable || app.point_of_no_return_at_ms.is_some() {
                return Ok(AppSwitchCancel::NotCancellable);
            }
            if start_abort(
                &tx,
                id,
                app.step,
                SwitchStopCode::Cancelled,
                message,
                None,
                now,
            )? {
                super::resolve_stuck_notices(&tx, id, "The move was cancelled.", now)?;
                tx.commit_at(now)?;
                Ok(AppSwitchCancel::Started)
            } else {
                Ok(AppSwitchCancel::Unchanged)
            }
        })
    }

    /// Only the first abort reason wins. Cleanup uses that reason even if a
    /// failed cleanup attempt temporarily displays `abort_unconfirmed`.
    pub fn begin_app_runner_head_switch_abort(
        &self,
        id: &str,
        step: SwitchStep,
        code: SwitchStopCode,
        message: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        use SwitchStopCode::*;
        if !matches!(
            code,
            WrapUpFailed
                | FreezeRefused
                | TranslateRefused
                | ImportRefused
                | CheckFailed
                | SourceReceived
                | DestinationConflict
        ) {
            return Ok(false);
        }
        self.write_app_switch(now, |tx| {
            start_abort(tx, id, step, code, message, None, now)
        })
    }

    pub fn begin_app_runner_head_switch_wrap_up_abort(
        &self,
        id: &str,
        code: SwitchStopCode,
        message: &str,
        detail: &Value,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        if !matches!(
            code,
            SwitchStopCode::WrapUpFailed
                | SwitchStopCode::MemoryNotReady
                | SwitchStopCode::WrapUpStalled
        ) {
            return Ok(false);
        }
        self.write_app_switch(now, |tx| {
            start_abort(tx, id, SwitchStep::WrapUp, code, message, Some(detail), now)
        })
    }

    /// Give up a switch whose old chat doesn't become idle.
    pub fn begin_app_runner_head_switch_hold_abort(
        &self,
        id: &str,
        step: SwitchStep,
        message: &str,
        detail: &Value,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            start_abort(
                tx,
                id,
                step,
                SwitchStopCode::FreezeRefused,
                message,
                Some(detail),
                now,
            )
        })
    }

    pub fn begin_app_runner_head_switch_check_stalled(
        &self,
        id: &str,
        message: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.begin_app_runner_head_switch_check_abort(
            id,
            message,
            &serde_json::json!({"reason": "no_progress"}),
            now,
        )
    }

    pub fn begin_app_runner_head_switch_check_abort(
        &self,
        id: &str,
        message: &str,
        detail: &Value,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            start_abort(
                tx,
                id,
                SwitchStep::Check,
                SwitchStopCode::CheckFailed,
                message,
                Some(detail),
                now,
            )
        })
    }

    pub fn begin_app_runner_head_switch_owner_abort(
        &self,
        id: &str,
        step: SwitchStep,
        code: SwitchStopCode,
        message: &str,
        detail: &Value,
        settled: Option<SwitchCall>,
        not_dispatched: bool,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            let started = start_abort(tx, id, step, code, message, Some(detail), now)?;
            // Cancel may already have won. Its cleanup still needs to know
            // whether the last owner call answered or never left Prefrontal.
            let changed = if let Some(call) = settled {
                tx.execute(
                    "UPDATE runner_head_harness_switch SET
                        call_replies_json=json_set(call_replies_json,?2,json('false')),
                        attempted_calls_json=CASE WHEN ?4 THEN
                            (SELECT json_group_array(value) FROM json_each(attempted_calls_json) WHERE value<>?3)
                            ELSE attempted_calls_json END
                     WHERE switch_id=?1 AND origin='app' AND phase='open' AND state='running'
                       AND abort_code IS NOT NULL AND point_of_no_return_at_ms IS NULL",
                    params![id, format!("$.{}", call.as_str()), call.as_str(), not_dispatched],
                )? != 0
            } else {
                false
            };
            Ok(started || changed)
        })
    }

    /// Keep the first retry deadline even when the owner gives another temporary refusal.
    pub fn record_app_runner_head_switch_wrap_up_retry(
        &self,
        id: &str,
        reply: &Value,
        retry_at_ms: i64,
        deadline_ms: i64,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            Ok(tx.execute(
                "UPDATE runner_head_harness_switch SET
               retry_deadline_ms=coalesce(retry_deadline_ms,?4),
               until_ms=min(?3,coalesce(retry_deadline_ms,?4)),
               step_states_json=json_set(step_states_json,'$.wrap_up','waiting'),
               call_replies_json=json_set(call_replies_json,'$.wrap_up_start',json(?2))
             WHERE switch_id=?1 AND origin='app' AND phase='open' AND state='running'
               AND step='wrap_up' AND abort_code IS NULL AND point_of_no_return_at_ms IS NULL
               AND source_received=0",
                params![id, reply.to_string(), retry_at_ms, deadline_ms],
            )? == 1)
        })
    }

    /// Serialize the last delivery/epoch check with cancel and inbox receipts.
    /// Neither a replay nor a refusal changes the deadline.
    ///
    /// A chat that was imported without a move list has no memory to move, so
    /// the two steps for it leave the step list here, in the same write.
    pub fn enter_app_runner_head_switch_postpoint(
        &self,
        id: &str,
        now: i64,
    ) -> Result<AppSwitchPostpoint, CoreStoreError> {
        use AppSwitchPostpoint::*;
        self.with_conn(|c| {
            let tx = board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let Some(switch) = load_app(&tx, id)? else {return Ok(NotRunning)};
            let without_list = switch.imported_without_list();
            let app = switch.app.ok_or(rusqlite::Error::InvalidQuery)?;
            if switch.state != SwitchState::Running { return Ok(NotRunning); }
            if app.abort.is_some() { return Ok(Aborting); }
            if app.point_of_no_return_at_ms.is_some() { return Ok(AlreadyEntered); }
            if source_epoch(&tx, &switch.source)? != Some(switch.source_epoch) { return Ok(SourceReceived); }
            if tx.execute(
                "UPDATE runner_head_harness_switch SET point_of_no_return_at_ms=?2, retry_deadline_ms=?3,
                 cancellable=0, step='code_history', until_ms=NULL,
                 step_states_json=json_set(CASE WHEN ?4 THEN json_remove(step_states_json,'$.move_memory','$.first_view')
                   ELSE step_states_json END,'$.check','done','$.code_history','running')
                 WHERE switch_id=?1 AND origin='app' AND phase='open' AND state='running'
                  AND abort_code IS NULL AND point_of_no_return_at_ms IS NULL
                  AND held_at_ms IS NOT NULL AND source_received=0",
                params![id, now, retry_deadline(now), without_list],
            )? == 0 { return Ok(SourceReceived); }
            tx.commit_at(now)?;
            Ok(Entered)
        })
    }

    /// Change the current step, completing the previous step when advancing.
    /// The point-of-no-return write, not this method, advances to `code_history`.
    ///
    /// Moving the memory can take most of its hour. The steps after it get an hour
    /// of their own, saved in the write that completes the memory step.
    pub fn set_app_runner_head_switch_step(
        &self,
        id: &str,
        expected: SwitchStep,
        step: SwitchStep,
        state: SwitchStepState,
        until_ms: Option<i64>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        let next = match expected {
            // Entering `hold` and leaving it without a summary have their own
            // writes, because each one changes more than the step.
            SwitchStep::Hold => Some(SwitchStep::WrapUp),
            SwitchStep::WrapUp => Some(SwitchStep::Translate),
            SwitchStep::Translate | SwitchStep::Export => Some(SwitchStep::Import),
            SwitchStep::Import => Some(SwitchStep::Check),
            SwitchStep::CodeHistory => Some(SwitchStep::MoveMemory),
            SwitchStep::MoveMemory => Some(SwitchStep::FirstView),
            SwitchStep::FirstView => Some(SwitchStep::Start),
            SwitchStep::Start => Some(SwitchStep::Leave),
            _ => None,
        };
        // The write below also requires the step in the row's own step list, so
        // a copy switch can't enter `export` or `leave`, nor a sealed one `translate`.
        if step != expected
            && Some(step) != next
            && (expected, step) != (SwitchStep::Translate, SwitchStep::Check)
            && (expected, step) != (SwitchStep::WrapUp, SwitchStep::Export)
            && (expected, step) != (SwitchStep::CodeHistory, SwitchStep::Start)
        {
            return Ok(false);
        }
        if until_ms.is_some() && state != SwitchStepState::Waiting {
            return Ok(false);
        }
        let installed_view = (expected, step) == (SwitchStep::FirstView, SwitchStep::Start);
        self.write_app_switch(now, |tx| Ok(tx.execute(
             "UPDATE runner_head_harness_switch SET step=?3, until_ms=?7,
              progress_json=CASE WHEN step<>?3 THEN nullif(json_remove(progress_json,'$.owner_transport','$._wrap_up_stall_deadline_ms',
                  '$._seal_best_done','$._seal_stall_deadline_ms'),'{}') ELSE progress_json END,
              retry_deadline_ms=CASE WHEN step<>?3 AND ?3='check' THEN ?9
                  WHEN step<>?3 AND ?3='first_view' THEN ?10
                  WHEN step IN ('hold','wrap_up','export') AND step<>?3 THEN NULL ELSE retry_deadline_ms END,
              stopped_code=CASE WHEN ?8 AND stopped_code='view_rejected' THEN NULL ELSE stopped_code END,
              stopped_message=CASE WHEN ?8 AND stopped_code='view_rejected' THEN NULL ELSE stopped_message END,
              abort_detail_json=CASE WHEN ?8 AND stopped_code='view_rejected' THEN NULL ELSE abort_detail_json END,
              step_states_json=json_set(step_states_json,?4,'done',?5,?6)
             WHERE switch_id=?1 AND origin='app' AND state='running' AND abort_code IS NULL AND step=?2
               AND json_type(step_states_json,?5) IS NOT NULL
              AND NOT (target_harness='broca' AND step='translate' AND ?3='check')
              AND NOT (step='code_history' AND ?3='start' AND json_type(step_states_json,'$.move_memory') IS NOT NULL)
              AND (step<>?3 OR until_ms IS NOT ?7 OR json_extract(step_states_json,?5)<>?6)",
             params![id, expected.as_str(), step.as_str(), step_key(expected), step_key(step), state.as_str(), until_ms, installed_view, now.saturating_add(STALL_WINDOW_MS), retry_deadline(now)],
        )? == 1))
    }

    /// Give switches already at Check when upgraded a deadline on first recovery.
    pub fn ensure_app_runner_head_switch_check_deadline(
        &self,
        id: &str,
        now: i64,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.ensure_switch_deadline(
            id,
            SwitchStep::Check,
            now.saturating_add(STALL_WINDOW_MS),
            now,
        )
    }

    /// Start the time the old chat's last turn has to end. A restart of the
    /// driver doesn't start it again.
    pub fn ensure_app_runner_head_switch_hold_deadline(
        &self,
        id: &str,
        step: SwitchStep,
        now: i64,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.ensure_switch_deadline(id, step, now.saturating_add(HOLD_LIMIT_MS), now)
    }

    fn ensure_switch_deadline(
        &self,
        id: &str,
        step: SwitchStep,
        deadline: i64,
        now: i64,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_conn(|c| {
            let tx = board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let deadline = tx.query_row(
                "UPDATE runner_head_harness_switch SET retry_deadline_ms=coalesce(retry_deadline_ms,?2)
                 WHERE switch_id=?1 AND origin='app' AND phase='open' AND state='running'
                   AND step=?3 AND abort_code IS NULL AND point_of_no_return_at_ms IS NULL
                 RETURNING retry_deadline_ms",
                params![id, deadline, step.as_str()],
                |row| row.get(0),
            )
            .optional()?;
            if deadline.is_some() {
                tx.commit_at(now)?;
            }
            Ok(deadline)
        })
    }

    /// Renew the stall deadline only when the summarizer reports a change.
    pub fn record_app_runner_head_switch_progress(
        &self,
        id: &str,
        progress: &Value,
        state: SwitchStepState,
        until_ms: Option<i64>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        if !progress.is_object() || (until_ms.is_some() && state != SwitchStepState::Waiting) {
            return Ok(false);
        }
        let deadline = now
            .max(until_ms.unwrap_or(now))
            .saturating_add(STALL_WINDOW_MS);
        self.write_app_switch(now, |tx| Ok(tx.execute(
             "UPDATE runner_head_harness_switch SET progress_json=json_set(json_patch(?2,
                  json_object('owner_transport',json_extract(progress_json,'$.owner_transport'))),
                  '$._wrap_up_stall_deadline_ms',?5), until_ms=?4,
             step_states_json=json_set(step_states_json,'$.wrap_up',?3)
             WHERE switch_id=?1 AND origin='app' AND state='running' AND abort_code IS NULL AND step='wrap_up'
               AND (json_extract(progress_json,'$._wrap_up_stall_deadline_ms') IS NULL OR
                    json_remove(progress_json,'$.owner_transport','$._wrap_up_stall_deadline_ms') IS NOT ?2 OR
                    until_ms IS NOT ?4 OR json_extract(step_states_json,'$.wrap_up')<>?3)",
             params![id, progress.to_string(), state.as_str(), until_ms, deadline],
        )? == 1))
    }

    pub fn record_app_runner_head_switch_owner_transport(
        &self,
        id: &str,
        call: SwitchCall,
        detail: Option<&Value>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            Ok(tx.execute(
                "UPDATE runner_head_harness_switch SET progress_json=CASE WHEN ?2 IS NOT NULL THEN
                  json_set(coalesce(progress_json,'{}'),'$.owner_transport',json(?2))
                  ELSE nullif(json_remove(progress_json,'$.owner_transport'),'{}') END
             WHERE switch_id=?1 AND origin='app' AND state='running'
               AND ((?2 IS NOT NULL AND (progress_json -> '$.owner_transport') IS NOT json(?2))
                    OR (?2 IS NULL AND (progress_json ->> '$.owner_transport.call')=?3))",
                params![id, detail.map(Value::to_string), call.as_str()],
            )? == 1)
        })
    }

    /// Keep the first refusal for each call and code without settling the call.
    pub fn record_app_runner_head_switch_retry_refusal(
        &self,
        id: &str,
        call: SwitchCall,
        code: &str,
        detail: &Value,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            Ok(tx.execute(
                "UPDATE runner_head_harness_switch SET progress_json=json_insert(
                  json_insert(coalesce(progress_json,'{}'),'$._retry_refusals',json('[]')),
                  '$._retry_refusals[#]',json(?4))
                 WHERE switch_id=?1 AND origin='app' AND phase='open' AND state='running'
                   AND NOT EXISTS (SELECT 1 FROM json_each(progress_json,'$._retry_refusals')
                     WHERE value ->> '$.call'=?2 AND value ->> '$.code'=?3)",
                params![id, call.as_str(), code, detail.to_string()],
            )? == 1)
        })
    }

    pub fn pin_app_runner_head_switch_destination_name(
        &self,
        id: &str,
        name: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        if name.is_empty() {
            return Ok(false);
        }
        self.write_app_switch(now, |tx| {
            Ok(tx.execute(
                "UPDATE runner_head_harness_switch SET destination_name=?2
             WHERE switch_id=?1 AND origin='app' AND state='running' AND abort_code IS NULL
              AND destination_name IS NULL",
                params![id, name],
            )? == 1)
        })
    }

    /// Record the first attempt before calling the owner. An existing marker is
    /// also success so a driver can replay the request without rewriting it.
    pub fn mark_app_runner_head_switch_call_attempted(
        &self,
        id: &str,
        call: SwitchCall,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        // A repeated call is marked already. Don't take the writer for it.
        let marked = "SELECT EXISTS(SELECT 1 FROM runner_head_harness_switch, json_each(attempted_calls_json)
                      WHERE switch_id=?1 AND origin='app' AND state='running' AND value=?2)";
        if self.with_read(|c| c.query_row(marked, params![id, call.as_str()], |r| r.get(0)))? {
            return Ok(true);
        }
        self.with_conn(|c| {
            let tx = board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            if tx.execute(
                "UPDATE runner_head_harness_switch SET attempted_calls_json=json_insert(attempted_calls_json,'$[#]',?2)
                 WHERE switch_id=?1 AND origin='app' AND state='running'
                  AND NOT EXISTS (SELECT 1 FROM json_each(attempted_calls_json) WHERE value=?2)",
                params![id, call.as_str()],
            )? == 1 {
                tx.commit_at(now)?;
                return Ok(true);
            }
            tx.query_row(marked, params![id, call.as_str()], |r| r.get(0))
        })
    }

    /// Store the owner's reply even if cancel won while the call was in flight;
    /// the abort chain needs the reply to determine which effects to undo.
    pub fn record_app_runner_head_switch_call_reply(
        &self,
        id: &str,
        call: SwitchCall,
        reply: &Value,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.record_switch_call_reply(id, call, reply, None, now)
    }

    /// Save what the source answered to a freeze. While the chat isn't idle the
    /// reply stays null, as for a poll whose answer was lost: a cleanup then asks
    /// the source once more, and a poll that finds nothing new writes nothing.
    pub fn record_app_runner_head_switch_freeze_reply(
        &self,
        id: &str,
        receipt: FreezeReceipt,
        blocker: Option<&FreezeBlocker>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        let blocker = match receipt {
            FreezeReceipt::Busy => blocker
                .map(serde_json::to_string)
                .transpose()
                .map_err(|error| CoreStoreError::new(error.to_string()))?,
            FreezeReceipt::Frozen | FreezeReceipt::Sealing | FreezeReceipt::Unsealed => None,
        };
        let reply = if receipt == FreezeReceipt::Busy {
            Value::Null
        } else {
            serde_json::json!(receipt)
        };
        self.record_switch_call_reply(id, SwitchCall::Freeze, &reply, blocker, now)
    }

    fn record_switch_call_reply(
        &self,
        id: &str,
        call: SwitchCall,
        reply: &Value,
        blocker: Option<String>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        if call == SwitchCall::FirstSend {
            return Ok(false);
        }
        self.write_app_switch(now, |tx| write_call_reply(tx, id, call, reply, blocker))
    }

    /// Keep a queued send's identity across restarts. Only a terminal receipt
    /// proving non-delivery can clear that receipt and advance the send ID.
    pub fn record_app_runner_head_switch_first_send(
        &self,
        id: &str,
        attempt: i64,
        receipt: &FirstSendReceipt,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            let (reply, next_attempt) = match receipt {
                FirstSendReceipt::Pending => (Some(r#"{"state":"pending"}"#.to_owned()), attempt),
                FirstSendReceipt::Landed(reply)
                    if reply.is_object() && !first_send_is_pending(reply) =>
                {
                    (Some(reply.to_string()), attempt)
                }
                FirstSendReceipt::Landed(_) => return Ok(false),
                FirstSendReceipt::NotDelivered(_) => (
                    None,
                    attempt
                        .checked_add(1)
                        .ok_or(rusqlite::Error::InvalidQuery)?,
                ),
            };
            Ok(tx.execute(
            "UPDATE runner_head_harness_switch SET first_send_reply_json=?3, first_send_attempt=?4
             WHERE switch_id=?1 AND origin='app' AND target_harness='broca' AND state='running'
              AND point_of_no_return_at_ms IS NOT NULL AND scope_staged=1 AND first_send_attempt=?2
              AND (first_send_reply_json IS NULL OR first_send_reply_json->>'$.state'='pending'
                   OR first_send_reply_json->>'$.delivered.as'='pending')
              AND json_extract(destination_binding_json,'$.plan_identity')<>''
              AND EXISTS (SELECT 1 FROM json_each(attempted_calls_json) WHERE value='first_send')",
            params![id, attempt, reply, next_attempt],
        )? == 1)
        })
    }

    /// Set on `not_checked`, clear after `move.check` succeeds. Try again on
    /// `move_failed` sets the same marker in its atomic resume write.
    pub fn set_app_runner_head_switch_recheck(
        &self,
        id: &str,
        recheck: bool,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            Ok(tx.execute(
                "UPDATE runner_head_harness_switch SET recheck=?2
              WHERE switch_id=?1 AND origin='app' AND state='running' AND step IN ('move_memory','first_view')
              AND point_of_no_return_at_ms IS NOT NULL AND recheck<>?2",
                params![id, recheck],
            )? == 1)
        })
    }

    pub fn mark_app_runner_head_switch_stuck(
        &self,
        id: &str,
        code: SwitchStopCode,
        message: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.mark_app_runner_head_switch_stuck_with_detail(id, code, message, None, now)
    }

    pub fn mark_app_runner_head_switch_stuck_with_detail(
        &self,
        id: &str,
        code: SwitchStopCode,
        message: &str,
        detail: Option<&Value>,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        use SwitchStopCode::*;
        if !matches!(
            code,
            TimedOut
                | AbortUnconfirmed
                | MoveFailed
                | SourceAdvanced
                | ViewRejected
                | OwnerRefused
                | OwnerReplyUnreadable
        ) {
            return Ok(false);
        }
        self.write_app_switch(now, |tx| {
            let stopped = tx.execute(
             "UPDATE runner_head_harness_switch SET state='stuck', stopped_code=?2, stopped_message=?3,
               abort_detail_json=CASE WHEN abort_code IS NULL THEN ?4 ELSE abort_detail_json END,
               progress_json=CASE WHEN abort_code IS NOT NULL AND ?4 IS NOT NULL THEN
                   json_set(coalesce(progress_json,'{}'),'$.owner_stop',json(?4)) ELSE progress_json END,
              step_states_json=CASE WHEN ?2 IN ('source_advanced','view_rejected') THEN
                 json_set(step_states_json,'$.move_memory','done','$.first_view','failed')
                ELSE json_set(step_states_json,'$.' || step,'failed') END,
              step=CASE WHEN ?2 IN ('source_advanced','view_rejected') THEN 'first_view' ELSE step END,
              until_ms=NULL, stuck_episode=stuck_episode+1
             WHERE switch_id=?1 AND origin='app' AND state='running'
               AND ((?2 IN ('abort_unconfirmed','owner_refused','owner_reply_unreadable') AND abort_code IS NOT NULL)
                 OR (?2<>'abort_unconfirmed' AND point_of_no_return_at_ms IS NOT NULL))",
             params![id, code.as_str(), message, detail.map(Value::to_string)],
            )? == 1;
            if stopped {
                super::resolve_notices(tx, id, "waiting", "The move stopped.", now)?;
            }
            Ok(stopped)
        })
    }

    pub fn mark_app_runner_head_switch_done_notice_sent(
        &self,
        id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| {
            Ok(tx.execute(
                "UPDATE runner_head_harness_switch SET done_notice_sent=1
             WHERE switch_id=?1 AND origin='app' AND state='done' AND done_notice_sent=0",
                [id],
            )? == 1)
        })
    }

    pub fn mark_app_runner_head_switch_stalled_notices_sent(
        &self,
        id: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        // On an aborted switch, done_notice_sent acknowledges both stop notices.
        self.write_app_switch(now, |tx| {
            Ok(tx.execute(
                &format!(
                    "UPDATE runner_head_harness_switch SET done_notice_sent=1
             WHERE switch_id=?1 AND origin='app' AND state='aborted'
               AND ({STALLED_STOP_SQL} OR {GIVEN_UP_STOP_SQL}) AND done_notice_sent=0"
                ),
                [id],
            )? == 1)
        })
    }

    pub fn send_app_runner_head_switch_stalled_notice(
        &self,
        id: &str,
        stall: AppSwitchStall,
        content: UserNoticeContent,
        now: impl FnOnce() -> i64,
    ) -> Result<(), CoreStoreError> {
        let (stop_sql, code) = match stall {
            AppSwitchStall::WrapUp => (STALLED_STOP_SQL, Some(SwitchStopCode::WrapUpStalled)),
            AppSwitchStall::Seal => (STALLED_STOP_SQL, Some(SwitchStopCode::SealStalled)),
            AppSwitchStall::Check => (STALLED_STOP_SQL, Some(SwitchStopCode::CheckFailed)),
            AppSwitchStall::TurnPaused | AppSwitchStall::TurnTooLong => {
                (STALLED_STOP_SQL, Some(SwitchStopCode::FreezeRefused))
            }
            AppSwitchStall::GivenUp => (GIVEN_UP_STOP_SQL, None),
        };
        self.with_conn(|c| {
            let tx = rusqlite::Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let agent = tx
                .query_row(
                    &format!(
                        "SELECT agent_id FROM runner_head_harness_switch WHERE switch_id=?1
                 AND origin='app' AND state='aborted' AND {stop_sql} AND done_notice_sent=0
                 AND (?2 IS NULL OR stopped_code=?2)"
                    ),
                    params![id, code.map(SwitchStopCode::as_str)],
                    |row| row.get::<_, String>(0),
                )
                .optional()?;
            if let Some(agent) = agent {
                send_system_notice_content_conn(
                    &tx,
                    Some(&agent),
                    &format!("{id}:{}:person", stall.as_str()),
                    || content,
                    now,
                )?;
                tx.commit()?;
            }
            Ok(())
        })
    }

    pub fn send_app_runner_head_switch_stuck_notice(
        &self,
        id: &str,
        episode: i64,
        content: UserNoticeContent,
        now: impl FnOnce() -> i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = rusqlite::Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            // Resume, cancellation or a newer stop can win after the driver
            // reads the switch row. Serialize the check with the notice insert.
            let agent = tx
                .query_row(
                    "SELECT agent_id FROM runner_head_harness_switch WHERE switch_id=?1
                 AND origin='app' AND phase='open' AND state='stuck' AND stuck_episode=?2
                 AND stuck_notice_sent_through<?2",
                    params![id, episode],
                    |row| row.get::<_, String>(0),
                )
                .optional()?;
            if let Some(agent) = agent {
                send_system_notice_content_conn(
                    &tx,
                    Some(&agent),
                    &format!("{id}:stuck:{episode}"),
                    || content,
                    now,
                )?;
                tx.commit()?;
            }
            Ok(())
        })
    }

    /// Tell the person once between two stops of the switch that its last step
    /// waits. The notice closes when the switch ends, stops or is resumed.
    pub fn send_app_runner_head_switch_waiting_notice(
        &self,
        id: &str,
        content: UserNoticeContent,
        now: impl FnOnce() -> i64,
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|c| {
            let tx = rusqlite::Transaction::new_unchecked(c, TransactionBehavior::Immediate)?;
            let waiting = tx
                .query_row(
                    "SELECT agent_id,stuck_episode FROM runner_head_harness_switch
                     WHERE switch_id=?1 AND origin='app' AND state='running'
                       AND point_of_no_return_at_ms IS NOT NULL",
                    [id],
                    |row| Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?)),
                )
                .optional()?;
            if let Some((agent, episode)) = waiting {
                send_system_notice_content_conn(
                    &tx,
                    Some(&agent),
                    &format!("{id}:waiting:{episode}"),
                    || content,
                    now,
                )?;
                tx.commit()?;
            }
            Ok(())
        })
    }

    pub fn mark_app_runner_head_switch_stuck_notice_sent(
        &self,
        id: &str,
        episode: i64,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        self.write_app_switch(now, |tx| Ok(tx.execute(
            "UPDATE runner_head_harness_switch SET stuck_notice_sent_through=?2
             WHERE switch_id=?1 AND origin='app' AND stuck_notice_sent_through+1=?2 AND stuck_episode>=?2",
            params![id, episode],
        )? == 1))
    }

    fn write_app_switch(
        &self,
        now: i64,
        write: impl FnOnce(&Connection) -> rusqlite::Result<bool>,
    ) -> Result<bool, CoreStoreError> {
        self.with_conn(|c| {
            let tx =
                board_generations::transaction_with_behavior(c, TransactionBehavior::Immediate)?;
            let changed = write(&tx)?;
            if changed {
                tx.commit_at(now)?;
            }
            Ok(changed)
        })
    }
}
