use super::{wrap_up::SPEND_LIMIT, *};
use crate::harness_move::{ports::CallResult, start::harness_title};
use prefrontal_core::causes::{switch, Cause};
use prefrontal_core_store::user_notice::{own::*, UserNoticeContent};

mod reason;
use reason::given_up_reason;

macro_rules! done_text {
    () => {
        "The person moved you to another harness. Your conversation came with you, so carry on where you left off."
    };
}
const DONE_TEXT: &str = done_text!();
const DONE_WITHOUT_UNDO_TEXT: &str = concat!(
    done_text!(),
    " Your undo history didn't come along, so you can't undo file changes from before the move."
);
/// The one text for a copy that an older version began and left unfinished.
const DONE_WITHOUT_ALL_TEXT: &str = "The person moved you to another harness, and an update interrupted the move. Your conversation came with you, but your memory of its older part and your undo history may be missing. Check what you need before you carry on.";
const ALFONSO_WRAP_UP_STALLED_TEXT: &str = "The person's move of you to another harness stopped before anything moved, because summarizing your history stalled. You stay where you are, so carry on.";
const ALFONSO_CHECK_STALLED_TEXT: &str = "The person's move of you to another harness stopped before anything moved, because Magic Context's memory check didn't finish in an hour. You stay where you are, so carry on.";
const ALFONSO_SEAL_STALLED_TEXT: &str = "The person's move of you to another harness stopped before anything moved, because saving your older messages stalled. You stay where you are, so carry on.";

#[derive(Clone, Copy)]
pub(super) enum Notice {
    Stuck(i64),
    Done,
    LegacyCopyIncomplete,
    Stalled(AppSwitchStall),
}

pub(super) fn next_notice(row: &HarnessSwitch) -> Option<Notice> {
    if row.cancelled_by_restore() {
        return None;
    }
    let app = progress(row);
    if row.state == SwitchState::Done && app.legacy_copy_incomplete && !app.done_notice_sent {
        return Some(Notice::LegacyCopyIncomplete);
    }
    if app.stuck_notice_sent_through < app.stuck_episode {
        (!row.is_legacy_copy() || row.phase != SwitchPhase::Open)
            .then_some(Notice::Stuck(app.stuck_notice_sent_through + 1))
    } else if row.state == SwitchState::Done
        && row.target_harness != "broca"
        && !app.done_notice_sent
    {
        Some(Notice::Done)
    } else if row.state == SwitchState::Aborted && !app.done_notice_sent {
        app.stopped
            .as_ref()
            .and_then(SwitchStopped::stall)
            .or_else(|| app.given_up_notice.then_some(AppSwitchStall::GivenUp))
            .map(Notice::Stalled)
    } else {
        None
    }
}

/// Existing descriptions in switch status and the Fonso's inbox.
struct PauseTexts {
    /// What the turn does, for the person and for the Fonso itself.
    person: String,
    alfonso: String,
    /// What the person can do about it. A paused turn can always be stopped.
    action: &'static str,
}

fn pause_texts(code: &str) -> PauseTexts {
    use crate::llm_runner_consumer::SpendingWait;
    if let Some(wait) = SpendingWait::from_reason(code) {
        let text = match wait {
            SpendingWait::CheckUnavailable => {
                "waits because spending limits can't be checked right now"
            }
            SpendingWait::Unsettled => "waits because earlier spending is still being added up",
        };
        return PauseTexts {
            person: text.into(),
            alfonso: text.into(),
            action: "It goes on by itself. Switch again when it has ended.",
        };
    }
    let (person, alfonso, action) = match code {
        "account_limit" => (
            "waits until its model account has quota again",
            "waits until your model account has quota again",
            "Stop that turn, then switch again.",
        ),
        "spend_limit" => (
            "waits for your answer about a spend limit",
            "waits for the person's answer about a spend limit",
            "Answer it or stop the turn, then switch again.",
        ),
        "auth_required" | "account_changed" => (
            "waits until you sign in to its model account again",
            "waits until the person signs in to your model account again",
            "Sign in or stop the turn, then switch again.",
        ),
        _ => {
            let paused = format!("is paused ({})", code.replace('_', " "));
            return PauseTexts {
                person: paused.clone(),
                alfonso: paused,
                action: "Stop that turn, then switch again.",
            };
        }
    };
    PauseTexts {
        person: person.into(),
        alfonso: alfonso.into(),
        action,
    }
}

pub fn stopped_cause(stopped: &SwitchStopped) -> Cause {
    if let Some(detail) = stopped.detail.as_ref().filter(|detail| {
        stopped.code == SwitchStopCode::WrapUpFailed && detail["reason"] == SPEND_LIMIT
    }) {
        return switch::switch_summary_spend_limit(detail["resets_at_ms"].as_u64());
    }
    match stopped.stall() {
        Some(AppSwitchStall::WrapUp) => switch::switch_summary_stalled(),
        Some(AppSwitchStall::Seal) => switch::switch_saving_stalled(),
        Some(AppSwitchStall::Check) => switch::switch_check_stalled(),
        Some(AppSwitchStall::TurnTooLong) => switch::switch_turn_too_long(),
        Some(AppSwitchStall::TurnPaused) => match stopped
            .detail
            .as_ref()
            .and_then(|d| d["runner_reason"].as_str())
        {
            Some("account_limit") => switch::switch_turn_waits_for_limit(),
            Some("spend_limit") => switch::switch_turn_waits_for_spending(),
            Some("auth_required" | "account_changed") => switch::switch_turn_waits_for_sign_in(),
            _ => switch::switch_turn_paused(),
        },
        Some(AppSwitchStall::GivenUp) | None => super::owner::stop_cause(stopped),
    }
}

#[cfg(test)]
#[test]
fn causes_cover_switch_stops_and_require_an_owner_for_owner_failures() {
    use serde_json::json;
    use SwitchStopCode::*;

    let general = "switch_stopped";
    for (code, detail, expected) in [
        (Cancelled, None, general),
        (WrapUpFailed, None, general),
        (MemoryNotReady, None, general),
        (TranslateRefused, None, general),
        (ImportRefused, None, general),
        (CheckFailed, None, general),
        (SourceReceived, None, general),
        (DestinationConflict, None, general),
        (TimedOut, None, general),
        (AbortUnconfirmed, None, general),
        (MoveFailed, None, general),
        (SourceAdvanced, None, general),
        (ViewRejected, None, general),
        (FreezeRefused, None, general),
        (SealedHistoryMismatch, None, general),
        (SealedHistoryUnavailable, None, general),
        (WrapUpStalled, None, "switch_summary_stalled"),
        (SealStalled, None, "switch_saving_stalled"),
        (
            CheckFailed,
            Some(json!({"reason":"no_progress"})),
            "switch_check_stalled",
        ),
        (
            FreezeRefused,
            Some(json!({"reason":"turn_too_long"})),
            "switch_turn_too_long",
        ),
        (
            FreezeRefused,
            Some(json!({"reason":"turn_paused", "runner_reason":"future_reason"})),
            "switch_turn_paused",
        ),
        (
            FreezeRefused,
            Some(json!({"reason":"turn_paused", "runner_reason":"account_limit"})),
            "switch_turn_waits_for_limit",
        ),
        (
            FreezeRefused,
            Some(json!({"reason":"turn_paused", "runner_reason":"spend_limit"})),
            "switch_turn_waits_for_spending",
        ),
        (
            FreezeRefused,
            Some(json!({"reason":"turn_paused", "runner_reason":"auth_required"})),
            "switch_turn_waits_for_sign_in",
        ),
        (
            FreezeRefused,
            Some(json!({"reason":"turn_paused", "runner_reason":"account_changed"})),
            "switch_turn_waits_for_sign_in",
        ),
        (
            OwnerRefused,
            Some(json!({"module":"magic-context"})),
            "switch_part_refused",
        ),
        (
            MoveFailed,
            Some(json!({"module":"magic-context"})),
            "switch_part_refused",
        ),
        (
            ViewRejected,
            Some(json!({"module":"magic-context"})),
            "switch_part_refused",
        ),
        (
            OwnerUnreachable,
            Some(json!({"module":"magic-context"})),
            "switch_part_silent",
        ),
        (
            OwnerReplyUnreadable,
            Some(json!({"module":"magic-context"})),
            "switch_part_not_understood",
        ),
        (
            CheckFailed,
            Some(json!({"obstacles":[{"code":"history_changed","count":1}]})),
            "switch_part_refused",
        ),
        (OwnerRefused, None, general),
        (OwnerUnreachable, None, general),
        (OwnerReplyUnreadable, None, general),
    ] {
        let module = detail
            .as_ref()
            .and_then(|d| d["module"].as_str())
            .map(str::to_owned);
        let stop = SwitchStopped {
            code,
            detail,
            message: "No parsing of the sentence".into(),
        };
        let cause = stopped_cause(&stop);
        assert_eq!(cause.code, expected, "{stop:?}");
        if let Some(module) = module {
            assert_eq!(
                cause.to_json_value()["values"]["module"],
                json!({"id":module})
            );
            assert!(cause.module.is_none());
        }
    }
}

/// What the Fonso reads first in its new chat.
pub(super) fn done_text(row: &HarnessSwitch) -> &'static str {
    if progress(row).legacy_copy_incomplete {
        DONE_WITHOUT_ALL_TEXT
    } else if postpoint::undo_history_left_behind(row) {
        DONE_WITHOUT_UNDO_TEXT
    } else {
        DONE_TEXT
    }
}

impl Driver<'_> {
    pub(super) async fn deliver_notices(&self, saved: &Notify) {
        let mut wake = self.wake.clone();
        let mut backoff = Backoff::default();
        let mut retry_at = None;
        loop {
            match self.row() {
                Ok(row) => {
                    match row.and_then(|row| next_notice(&row).map(|notice| (row, notice))) {
                        Some((row, notice)) if retry_at.is_none_or(|at| Instant::now() >= at) => {
                            if let Err(error) = self.deliver_notice(&row, notice).await {
                                tracing::warn!(switch_id = self.id, %error, "harness switch notice failed");
                                retry_at = Some(Instant::now() + backoff.next());
                            } else {
                                saved.notify_one();
                                backoff = Backoff::default();
                                retry_at = None;
                                continue;
                            }
                        }
                        Some(_) => {}
                        None => {
                            backoff = Backoff::default();
                            retry_at = None;
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(switch_id = self.id, %error, "could not read harness switch notices");
                    if retry_at.is_none_or(|at| Instant::now() >= at) {
                        retry_at = Some(Instant::now() + backoff.next());
                    }
                }
            }
            tokio::select! {
                _ = sleep_optional(retry_at) => {},
                _ = self.notice_due.notified() => {},
                _ = wake.changed() => {},
            }
        }
    }

    async fn deliver_notice(
        &self,
        row: &HarnessSwitch,
        notice: Notice,
    ) -> Result<(), CoreStoreError> {
        let port = &self.shared.notices;
        let agent = &row.source.agent_id;
        match notice {
            Notice::Stuck(episode) => {
                // Retry a lost insert reply only while this episode still holds.
                if row.state == SwitchState::Stuck && progress(row).stuck_episode == episode {
                    let content = ChangeStuck {
                        fonso: self.fonso(row)?,
                        to: program(&row.target_harness),
                    }
                    .content();
                    self.await_notice(port.person_stuck(self.id, episode, content))
                        .await?;
                }
                self.store().mark_app_runner_head_switch_stuck_notice_sent(
                    self.id,
                    episode,
                    self.now(),
                )?;
            }
            Notice::Done => {
                let key = format!("{}:done", self.id);
                self.await_notice(port.alfonso_done(agent, &key, done_text(row)))
                    .await?;
                self.store()
                    .mark_app_runner_head_switch_done_notice_sent(self.id, self.now())?;
            }
            Notice::LegacyCopyIncomplete => {
                let name = self.fonso_name(row)?;
                let to = harness_title(&row.target_harness);
                self.store().send_legacy_copy_incomplete_notice(
                    self.id,
                    UserNoticeContent {
                        title: format!("{name} is in {to} now, perhaps without its older memory."),
                        body: Some(format!("An update interrupted this change of program, and it has been finished now. {name} can answer, but it may not remember the older part of its chat. The old chat is kept.")),
                        words_json: None,
                        severity: "attention".into(),
                        key: None,
                        attachments: None,
                    },
                    self.now(),
                )?;
            }
            Notice::Stalled(stall) => {
                let runner_reason = progress(row)
                    .stopped
                    .as_ref()
                    .and_then(|stopped| stopped.detail.as_ref()?["runner_reason"].as_str());
                let person = self.stalled_notice(row, stall, runner_reason)?;
                let alfonso = alfonso_stall_text(row, stall, runner_reason);
                self.await_notice(port.person_stalled(self.id, stall, person))
                    .await?;
                let key = format!("{}:{}:alfonso", self.id, stall.as_str());
                self.await_notice(port.alfonso_stalled(agent, stall, &key, &alfonso))
                    .await?;
                self.store()
                    .mark_app_runner_head_switch_stalled_notices_sent(self.id, self.now())?;
            }
        }
        Ok(())
    }

    /// The last step waits for the new harness and is tried again by itself.
    /// Repeating this between two stops of the switch adds no second notice.
    pub(super) async fn tell_person_it_waits(&self) -> Result<(), CoreStoreError> {
        let Some(row) = self.row()? else {
            return Ok(());
        };
        let content = ChangeWaits {
            fonso: self.fonso(&row)?,
            to: program(&row.target_harness),
        }
        .content();
        self.await_notice(self.shared.notices.person_waiting(self.id, content))
            .await
    }

    fn stalled_notice(
        &self,
        row: &HarnessSwitch,
        stall: AppSwitchStall,
        runner_reason: Option<&str>,
    ) -> Result<UserNoticeContent, CoreStoreError> {
        let reason = match stall {
            AppSwitchStall::WrapUp => ChangeStop::Stalled(ChangeStep::Summary),
            AppSwitchStall::Seal => ChangeStop::Stalled(ChangeStep::Saving),
            AppSwitchStall::Check => ChangeStop::Stalled(ChangeStep::Check),
            AppSwitchStall::TurnPaused => ChangeStop::TurnPaused(paused_why(runner_reason)),
            AppSwitchStall::TurnTooLong => ChangeStop::TurnTooLong,
            AppSwitchStall::GivenUp => {
                let stopped = progress(row)
                    .stopped
                    .as_ref()
                    .ok_or_else(|| inconsistent("stop reason"))?;
                given_up_reason(stopped)
            }
        };
        Ok(ChangeGivenUp {
            fonso: self.fonso(row)?,
            from: program(&row.source.harness),
            to: program(&row.target_harness),
            reason,
        }
        .content())
    }

    pub(super) fn hold_stop_message(
        &self,
        row: &HarnessSwitch,
        stall: AppSwitchStall,
        runner_reason: Option<&str>,
    ) -> Result<String, CoreStoreError> {
        let name = self.fonso_name(row)?;
        let old = harness_title(&row.source.harness);
        match stall {
            AppSwitchStall::TurnPaused => {
                let PauseTexts { person, action, .. } = pause_texts(runner_reason.unwrap_or_default());
                Ok(format!("{name} stays on {old}. Its turn {person}, and a switch can only start when that turn has ended. {action}"))
            }
            AppSwitchStall::TurnTooLong => Ok(format!("{name} stays on {old}. Its turn was still running after 15 minutes, so the switch was given up, and {name} works on as before. Switch again when the turn has ended.")),
            _ => Err(inconsistent("hold stop")),
        }
    }

    fn fonso(&self, row: &HarnessSwitch) -> Result<Thing, CoreStoreError> {
        Ok(Thing::new(&row.source.agent_id, &self.fonso_name(row)?))
    }

    fn fonso_name(&self, row: &HarnessSwitch) -> Result<String, CoreStoreError> {
        let agent = self
            .store()
            .get_agent_row(&row.source.agent_id)
            .map_err(|error| CoreStoreError::new(error.to_string()))?;
        Ok(agent.map_or_else(|| "This Fonso".into(), |agent| agent.name))
    }

    async fn await_notice(
        &self,
        rpc: impl Future<Output = CallResult<()>>,
    ) -> Result<(), CoreStoreError> {
        tokio::pin!(rpc);
        let mut wake = self.wake.clone();
        loop {
            tokio::select! {
                result = &mut rpc => return result.map_err(|_| CoreStoreError::new("notice not confirmed".into())),
                _ = wake.changed() => {
                    // A resume does not invalidate the key of a notice in flight.
                    self.row()?;
                }
            }
        }
    }
}

fn program(harness: &str) -> Thing {
    Thing::new(harness, harness_title(harness))
}

fn paused_why(runner_reason: Option<&str>) -> ChangePause {
    match runner_reason {
        Some("account_limit") => ChangePause::Limit,
        Some("spend_limit") => ChangePause::Spending,
        Some("auth_required" | "account_changed") => ChangePause::SignIn,
        _ => ChangePause::Other,
    }
}

fn alfonso_stall_text(
    row: &HarnessSwitch,
    stall: AppSwitchStall,
    runner_reason: Option<&str>,
) -> String {
    let old = harness_title(&row.source.harness);
    let new = harness_title(&row.target_harness);
    match stall {
        AppSwitchStall::WrapUp => ALFONSO_WRAP_UP_STALLED_TEXT.into(),
        AppSwitchStall::Seal => ALFONSO_SEAL_STALLED_TEXT.into(),
        AppSwitchStall::Check => ALFONSO_CHECK_STALLED_TEXT.into(),
        AppSwitchStall::TurnPaused => {
            let alfonso = pause_texts(runner_reason.unwrap_or_default()).alfonso;
            format!("The switch to {new} was given up, because your turn {alfonso}. You're still on {old}, and nothing else has changed.")
        }
        AppSwitchStall::TurnTooLong => format!("The switch to {new} was given up, because your turn was still running after 15 minutes. You're still on {old}, and nothing else has changed."),
        AppSwitchStall::GivenUp => format!("The person's switch of you to {new} was given up before anything moved. You're still on {old}, so carry on."),
    }
}
