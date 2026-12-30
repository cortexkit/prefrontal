use rand_core::{OsRng, RngCore};
use serde_json::json;

use super::{
    super::ports::{CallFailure, Freeze},
    *,
};
use crate::llm_runner_consumer::SpendingWait;

pub(super) const ACCOUNT_LIMIT: &str = "account_limit";

/// How often a frozen chat is asked whether its last turn ended.
pub(super) fn busy_pace() -> Backoff {
    Backoff::between(Duration::from_secs(2), Duration::from_secs(10))
}

pub(super) fn fresh_destination_name() -> String {
    format!("ses_{:016x}{:016x}", OsRng.next_u64(), OsRng.next_u64())
}

impl Driver<'_> {
    pub(super) async fn hold(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        // A sealed switch names the new chat for every harness. A copy names it
        // only where the destination takes a name: Claude Code through translate,
        // Model Runner through import. For other harnesses of a copy Thalamus
        // picks the id at translate.
        if (is_sealed(row) || matches!(row.target_harness.as_str(), "claude-code" | "broca"))
            && progress(row).destination_name.is_none()
        {
            let name = fresh_destination_name();
            self.store()
                .pin_app_runner_head_switch_destination_name(self.id, &name, self.now())?;
        }
        if progress(row).retry_deadline_ms.is_none() {
            self.store().ensure_app_runner_head_switch_hold_deadline(
                self.id,
                SwitchStep::Hold,
                self.now(),
            )?;
        }
        // Poll freeze first, but don't wait for its RPC or busy loop to finish
        // before draining deliveries. Both branches settle before abort runs.
        let (frozen, drained) = tokio::join!(biased; self.freeze_loop(row), self.drain_loop(row));
        let ready = frozen? && drained?;
        if !ready || !self.settle_sends(row).await? {
            return Ok(());
        }
        if is_sealed(row) {
            self.after_sealed_freeze().await
        } else {
            // A copy starts at the last summarized message, so it always needs one.
            self.start_summary("copy")
        }
    }

    /// Ask for a summary, and keep in the row why one was needed.
    pub(super) fn start_summary(&self, reason: &str) -> Result<(), CoreStoreError> {
        let entry = SwitchCall::SummaryReason;
        if !self.prepare(Path::Forward, entry)? {
            return Ok(());
        }
        self.save(entry, &reason)?;
        self.advance(SwitchStep::Hold, SwitchStep::WrapUp)
    }

    /// Settle what the inbox sent to the old session and has no receipt for. The
    /// new session knows none of these sends, so asking there would deliver a
    /// message again that the old one already received.
    async fn settle_sends(&self, row: &HarnessSwitch) -> Result<bool, CoreStoreError> {
        let call = SwitchCall::SettleSends;
        let (head, epoch) = (&row.source.agent_id, row.source_epoch);
        if self
            .store()
            .inbox_runner_head_open_sends(head, epoch)?
            .is_empty()
        {
            return self.active(Path::Forward);
        }
        let mut backoff = Backoff::default();
        while self.prepare(Path::Forward, call)? {
            let open = self
                .await_rpc(self.shared.sends.settle_open_sends(head, epoch, self.now()))
                .await?;
            let result = match open {
                None => Ok(()),
                Some(error) => Err(CallFailure::Transport {
                    code: "send_open",
                    owner_code: Some(error.code),
                    message: error.message,
                    before_dispatch: false,
                }),
            };
            match self.owner_answer(Path::Forward, call, result)? {
                Owner::Answer(()) => return self.active(Path::Forward),
                Owner::Retry => self.hold_waiting()?,
                Owner::Stop => break,
            }
            if !self.owner_pause(call, backoff.next()).await? {
                break;
            }
        }
        Ok(false)
    }

    async fn freeze_loop(&self, row: &HarnessSwitch) -> Result<bool, CoreStoreError> {
        if is_sealed(row) {
            return self.freeze_sealed(row).await;
        }
        if reply(row, SwitchCall::Freeze)? == Some(FreezeReceipt::Frozen) {
            return Ok(true);
        }
        let mut backoff = Backoff::default();
        let (mut pace, mut seen) = (busy_pace(), None);
        let mut wait_checked = false;
        let call = SwitchCall::Freeze;
        self.take_back_open_sends(row).await?;
        while self.prepare(Path::Forward, call)? {
            let result = self
                .await_rpc(self.shared.thalamus.freeze(self.id, &row.source))
                .await;
            let duration = match self.owner_answer(Path::Forward, call, result)? {
                Owner::Answer(answer) => {
                    if answer == Freeze::Frozen && self.move_wait_pending(row)? {
                        let Some(left) = self
                            .account_wait_hold(row, SwitchStep::Hold, &mut wait_checked)
                            .await?
                        else {
                            return Ok(false);
                        };
                        if !wait_checked {
                            if !self.owner_pause(call, pace.next().min(left)).await? {
                                break;
                            }
                            continue;
                        }
                    }
                    let blocker = match &answer {
                        Freeze::Busy(blocker) => blocker.as_ref(),
                        Freeze::Frozen => None,
                    };
                    if seen.as_ref() != Some(&answer) {
                        self.store().record_app_runner_head_switch_freeze_reply(
                            self.id,
                            answer.receipt(),
                            blocker,
                            self.now(),
                        )?;
                    }
                    if answer == Freeze::Frozen {
                        return Ok(true);
                    }
                    if seen.is_none() {
                        self.hold_waiting()?;
                    }
                    let reason = blocker.map(|blocker| blocker.code.as_str());
                    let left = if self.account_pause(row, reason)? {
                        self.account_wait_hold(row, SwitchStep::Hold, &mut wait_checked)
                            .await?
                    } else {
                        self.time_left_for_the_turn(reason)?
                    };
                    let Some(left) = left else {
                        return Ok(false);
                    };
                    self.take_back_open_sends(row).await?;
                    backoff = Backoff::default();
                    seen = Some(answer);
                    pace.next().min(left)
                }
                Owner::Retry => backoff.next(),
                Owner::Stop => break,
            };
            if !self.owner_pause(call, duration).await? {
                break;
            }
        }
        Ok(false)
    }

    pub(super) fn move_wait_pending(&self, row: &HarnessSwitch) -> Result<bool, CoreStoreError> {
        Ok(self
            .store()
            .runner_head_move_wait(&row.source.agent_id)?
            .is_some_and(|record| {
                record.finished.is_none() && record.native_session == row.source.native_session
            }))
    }

    pub(super) fn account_pause(
        &self,
        row: &HarnessSwitch,
        reason: Option<&str>,
    ) -> Result<bool, CoreStoreError> {
        if reason.and_then(SpendingWait::from_reason).is_some() {
            return Ok(false);
        }
        Ok(reason == Some(ACCOUNT_LIMIT)
            || self.move_wait_pending(row)?
            || self
                .store()
                .runner_head_observation(&row.source.agent_id)?
                .paused_run
                .is_some_and(|pause| pause.paused_run_id().is_some() && pause.is_account_limit()))
    }

    pub(super) async fn account_wait_hold(
        &self,
        row: &HarnessSwitch,
        step: SwitchStep,
        checked: &mut bool,
    ) -> Result<Option<Duration>, CoreStoreError> {
        self.store()
            .ensure_app_runner_head_switch_hold_deadline(self.id, step, self.now())?;
        let Some(left) = self.time_left_for_the_turn(Some(ACCOUNT_LIMIT))? else {
            return Ok(None);
        };
        if !*checked && self.active(Path::Forward)? {
            // Once the waiting turn has ended, the next turn would take the open sends.
            self.take_back_open_sends(row).await?;
            let result = self
                .await_rpc(tokio::time::timeout(
                    left.min(Duration::from_secs(20)),
                    self.source_runner(row)
                        .end_account_wait(self.id, &row.source),
                ))
                .await;
            *checked = matches!(result, Ok(Ok(_)));
        }
        Ok(Some(left))
    }

    /// Take back what waits in the old session, so that no turn starts for it there;
    /// the new session gets it. Some runners also count such a send as work, and
    /// would not turn idle before it expires. What stays open here is settled
    /// after the freeze, which also judges a runner that doesn't answer.
    pub(super) async fn take_back_open_sends(
        &self,
        row: &HarnessSwitch,
    ) -> Result<(), CoreStoreError> {
        let (head, epoch) = (&row.source.agent_id, row.source_epoch);
        self.await_rpc(self.shared.sends.settle_open_sends(head, epoch, self.now()))
            .await?;
        Ok(())
    }

    async fn drain_loop(&self, row: &HarnessSwitch) -> Result<bool, CoreStoreError> {
        if row.held_at_ms.is_some() {
            return Ok(true);
        }
        let mut waiting = false;
        while self.active(Path::Forward)? {
            if self
                .store()
                .mark_runner_head_switch_drained(self.id, self.now())?
            {
                return Ok(true);
            }
            if !waiting {
                self.hold_waiting()?;
                waiting = true;
            }
            if !self
                .pause(Path::Forward, Duration::from_millis(250))
                .await?
            {
                break;
            }
        }
        Ok(false)
    }

    /// How long the old chat's turn may still run, or `None` once the switch was
    /// given up for it. Judged only after an answer, so that a driver that comes
    /// back late can still find the chat idle.
    pub(super) fn time_left_for_the_turn(
        &self,
        runner_reason: Option<&str>,
    ) -> Result<Option<Duration>, CoreStoreError> {
        let Some(row) = self.row()? else {
            return Ok(None);
        };
        let left = progress(&row)
            .retry_deadline_ms
            .map(|deadline| remaining(deadline, self.now()))
            .ok_or_else(|| inconsistent("hold deadline"))?;
        if left.is_zero() {
            let runner_reason = match runner_reason {
                Some(reason) => Some(reason),
                None => self
                    .store()
                    .runner_head_observation(&row.source.agent_id)?
                    .paused_run
                    .filter(|pause| pause.paused_run_id().is_some())
                    .and_then(|pause| pause.spending_wait())
                    .map(SpendingWait::reason),
            };
            let stall = if runner_reason == Some(ACCOUNT_LIMIT)
                || runner_reason.and_then(SpendingWait::from_reason).is_some()
            {
                AppSwitchStall::TurnPaused
            } else {
                AppSwitchStall::TurnTooLong
            };
            self.give_up_hold(stall, runner_reason)?;
            return Ok(None);
        }
        Ok(Some(left))
    }

    /// Give up the switch, not the turn: once the cleanup thaws the old chat, the
    /// turn goes on there.
    pub(super) fn give_up_hold(
        &self,
        stall: AppSwitchStall,
        runner_reason: Option<&str>,
    ) -> Result<(), CoreStoreError> {
        let Some(row) = self.row()? else {
            return Ok(());
        };
        let mut detail = json!({"reason": stall.as_str()});
        if let Some(reason) = runner_reason {
            detail["runner_reason"] = json!(reason);
        }
        let person = self.hold_stop_message(&row, stall, runner_reason)?;
        self.store().begin_app_runner_head_switch_hold_abort(
            self.id,
            progress(&row).step,
            &person,
            &detail,
            self.now(),
        )?;
        Ok(())
    }

    pub(super) fn hold_waiting(&self) -> Result<(), CoreStoreError> {
        self.set_step(
            SwitchStep::Hold,
            SwitchStep::Hold,
            SwitchStepState::Waiting,
            None,
        )
    }
}
