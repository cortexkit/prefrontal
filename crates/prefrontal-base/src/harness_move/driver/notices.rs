use super::*;
use crate::harness_move::ports::CallResult;

pub(super) const DONE_TEXT: &str = "The person moved you to another harness. Your conversation and memory came with you, so carry on where you left off.";
const STUCK_TEXT: &str = "Moving this Fonso to another harness stopped before it finished. Open its details page to see why and try again.";
const PERSON_WRAP_UP_STALLED_TEXT: &str = "Moving this Fonso to another harness stopped: Magic Context's summary of its history made no progress for an hour. Nothing moved, and the Fonso gets its messages again. Try the move again later.";
const ALFONSO_WRAP_UP_STALLED_TEXT: &str = "The person's move of you to another harness stopped before anything moved, because summarizing your history stalled. You stay where you are, so carry on.";
const PERSON_CHECK_STALLED_TEXT: &str = "Moving this Fonso to another harness stopped: Magic Context didn't finish checking the memory move within an hour. Nothing moved, and the Fonso gets its messages again. Try the move again later.";
const ALFONSO_CHECK_STALLED_TEXT: &str = "The person's move of you to another harness stopped before anything moved, because Magic Context's memory check didn't finish in an hour. You stay where you are, so carry on.";
const PERSON_SEAL_STALLED_TEXT: &str = "Moving this Fonso to another harness stopped: saving its older messages made no progress for an hour. Nothing moved, and the Fonso kept working where it is. Try the move again later.";
const ALFONSO_SEAL_STALLED_TEXT: &str = "The person's move of you to another harness stopped before anything moved, because saving your older messages stalled. You stay where you are, so carry on.";

#[derive(Clone, Copy)]
pub(super) enum Notice {
    Stuck(i64),
    Done,
    Stalled(AppSwitchStall),
}

pub(super) fn next_notice(row: &HarnessSwitch) -> Option<Notice> {
    let app = progress(row);
    if app.stuck_notice_sent_through < app.stuck_episode {
        Some(Notice::Stuck(app.stuck_notice_sent_through + 1))
    } else if row.state == SwitchState::Done
        && row.target_harness != "broca"
        && !app.done_notice_sent
    {
        Some(Notice::Done)
    } else if row.state == SwitchState::Aborted && !app.done_notice_sent {
        app.stopped
            .as_ref()
            .and_then(SwitchStopped::stall)
            .map(Notice::Stalled)
    } else {
        None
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
                    self.await_notice(port.person_stuck(self.id, episode, STUCK_TEXT))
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
                self.await_notice(port.alfonso_done(agent, &key, DONE_TEXT))
                    .await?;
                self.store()
                    .mark_app_runner_head_switch_done_notice_sent(self.id, self.now())?;
            }
            Notice::Stalled(stall) => {
                let (person, alfonso) = match stall {
                    AppSwitchStall::WrapUp => {
                        (PERSON_WRAP_UP_STALLED_TEXT, ALFONSO_WRAP_UP_STALLED_TEXT)
                    }
                    AppSwitchStall::Seal => (PERSON_SEAL_STALLED_TEXT, ALFONSO_SEAL_STALLED_TEXT),
                    AppSwitchStall::Check => {
                        (PERSON_CHECK_STALLED_TEXT, ALFONSO_CHECK_STALLED_TEXT)
                    }
                };
                self.await_notice(port.person_stalled(self.id, stall, person))
                    .await?;
                let key = format!("{}:{}:alfonso", self.id, stall.as_str());
                self.await_notice(port.alfonso_stalled(agent, stall, &key, alfonso))
                    .await?;
                self.store()
                    .mark_app_runner_head_switch_stalled_notices_sent(self.id, self.now())?;
            }
        }
        Ok(())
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
