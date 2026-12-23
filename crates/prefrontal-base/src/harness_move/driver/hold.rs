use rand_core::{OsRng, RngCore};

use super::{
    super::ports::{CallFailure, Freeze},
    *,
};

/// The blocker a runner names while only a waiting send keeps it busy.
const SEND_QUEUED: &str = "send_queued";

impl Driver<'_> {
    pub(super) async fn hold(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        // A sealed switch names the new chat for every harness. A copy names it
        // only where the destination takes a name: Claude Code through translate,
        // Model Runner through import. For other harnesses of a copy Thalamus
        // picks the id at translate.
        if (is_sealed(row) || matches!(row.target_harness.as_str(), "claude-code" | "broca"))
            && progress(row).destination_name.is_none()
        {
            let name = format!("ses_{:016x}{:016x}", OsRng.next_u64(), OsRng.next_u64());
            self.store()
                .pin_app_runner_head_switch_destination_name(self.id, &name, self.now())?;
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
            self.advance(SwitchStep::Hold, SwitchStep::WrapUp)
        }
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
        let call = SwitchCall::Freeze;
        while self.prepare(Path::Forward, call)? {
            let result = self
                .await_rpc(self.shared.thalamus.freeze(self.id, &row.source))
                .await;
            let duration = match self.owner_answer(Path::Forward, call, result)? {
                Owner::Answer(answer) => {
                    let blocker = match &answer {
                        Freeze::Busy(blocker) => blocker.as_ref(),
                        Freeze::Frozen => None,
                    };
                    self.store().record_app_runner_head_switch_freeze_reply(
                        self.id,
                        answer.receipt(),
                        blocker,
                        self.now(),
                    )?;
                    if answer == Freeze::Frozen {
                        return Ok(true);
                    }
                    self.hold_waiting()?;
                    if blocker.is_some_and(|blocker| blocker.code == SEND_QUEUED) {
                        self.take_back_blocking_sends(row).await?;
                    }
                    backoff = Backoff::default();
                    Duration::from_secs(2)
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

    /// Some runners count a send that waits in the frozen session as work, and
    /// would not turn idle before it expires. What stays open here is settled
    /// after the freeze, which also judges a runner that doesn't answer.
    async fn take_back_blocking_sends(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        let (head, epoch) = (&row.source.agent_id, row.source_epoch);
        self.await_rpc(self.shared.sends.settle_open_sends(head, epoch, self.now()))
            .await?;
        Ok(())
    }

    async fn drain_loop(&self, row: &HarnessSwitch) -> Result<bool, CoreStoreError> {
        if row.held_at_ms.is_some() {
            return Ok(true);
        }
        while self.active(Path::Forward)? {
            if self
                .store()
                .mark_runner_head_switch_drained(self.id, self.now())?
            {
                return Ok(true);
            }
            self.hold_waiting()?;
            if !self
                .pause(Path::Forward, Duration::from_millis(250))
                .await?
            {
                break;
            }
        }
        Ok(false)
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
