use super::{
    forward::{destination_chat, move_request},
    *,
};
use crate::harness_move::ports::{
    Answer, CallFailure, CallResult, CodeHistoryCopy, CodeHistoryRequest, InstallViewRequest,
    MoveCheck, MoveRun, AFT_MODULE,
};
use serde_json::json;

mod start;

/// Three tries within ten seconds. The Fonso waits meanwhile, and a copy
/// normally takes a few hundredths of a second. AFT up to 0.77.3 answers `busy`
/// for good when the two chats happen to share one of its locks.
const UNDO_COPY_LIMIT: Duration = Duration::from_secs(10);
const UNDO_COPY_PAUSES: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(2)];
/// The refusals that would come again: the owner looked at the request and can't
/// serve it. Every other failure may pass.
const UNDO_COPY_FINAL: [&str; 4] = [
    "invalid_params",
    "not_allowed",
    "request_key_conflict",
    "target_not_empty",
];
/// The member of the saved reply that says why the copy was given up.
const UNDO_LEFT_BEHIND: &str = "left_behind";

pub(super) fn undo_history_left_behind(row: &HarnessSwitch) -> bool {
    progress(row)
        .call_replies
        .get(&SwitchCall::CopySession)
        .is_some_and(|reply| !reply[UNDO_LEFT_BEHIND].is_null())
}

impl Driver<'_> {
    pub(super) async fn after_point_of_no_return(
        &self,
        row: &HarnessSwitch,
    ) -> Result<(), CoreStoreError> {
        if self.post_deadline()?.is_none() {
            return Ok(());
        }
        match progress(row).step {
            SwitchStep::MoveMemory => self.move_memory(row).await,
            SwitchStep::CodeHistory => self.code_history(row).await,
            SwitchStep::FirstView => self.first_view(row).await,
            SwitchStep::Start => self.start_destination(row).await,
            // Older versions could advance to Leave when the runner queued the send,
            // without confirming delivery.
            SwitchStep::Leave
                if row.target_harness == "broca" && !progress(row).first_send_landed() =>
            {
                self.start_destination(row).await
            }
            SwitchStep::Leave => self.leave(row).await,
            _ => Err(inconsistent("post-point step")),
        }
    }

    async fn move_memory(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        if let Some(MoveRun::Done {
            source_advanced, ..
        }) = self.move_run(row).await?
        {
            if source_advanced {
                return self.mark_stuck(SwitchStopCode::SourceAdvanced);
            }
            return self.advance(SwitchStep::MoveMemory, SwitchStep::FirstView);
        }
        Ok(())
    }

    async fn move_run(&self, row: &HarnessSwitch) -> Result<Option<MoveRun>, CoreStoreError> {
        // FirstView usually has this reply already. Retrying a refused install
        // invalidates it so Magic Context can return a corrected view.
        if let Some(answer @ MoveRun::Done { .. }) = reply(row, SwitchCall::MoveRun)? {
            return Ok(Some(answer));
        }
        let app = progress(row);
        if app.step == SwitchStep::FirstView
            && !app.attempted_calls.contains(&SwitchCall::InstallView)
        {
            return Err(inconsistent("move.run result for first view"));
        }

        let request = move_request(row)?;
        let mut recheck = app.recheck;
        let mut checked_again = false;
        let mut backoff = Backoff::default();
        loop {
            let asked = Instant::now();
            let delay = if recheck {
                match self
                    .post_rpc(SwitchCall::Check, self.shared.mc.move_check(&request))
                    .await?
                {
                    Owner::Answer(MoveCheck::Ok | MoveCheck::OkWithPromptTokens { .. }) => {
                        self.store().set_app_runner_head_switch_recheck(
                            self.id,
                            false,
                            self.now(),
                        )?;
                        recheck = false;
                        checked_again = true;
                        continue;
                    }
                    Owner::Answer(MoveCheck::Running { retry_after_ms }) => {
                        backoff = Backoff::default();
                        running_delay(retry_after_ms, asked)
                    }
                    Owner::Answer(
                        MoveCheck::Busy | MoveCheck::Refused(_) | MoveCheck::LegacyRefused,
                    )
                    | Owner::Retry => backoff.next(),
                    Owner::Answer(MoveCheck::OwnerRefused(refusal)) => {
                        self.record_retry_refusal(row, SwitchCall::Check, &refusal)?;
                        backoff.next()
                    }
                    Owner::Stop => return Ok(None),
                }
            } else {
                let result = self
                    .post_rpc(SwitchCall::MoveRun, self.shared.mc.move_run(&request))
                    .await?;
                match result {
                    Owner::Retry => backoff.next(),
                    Owner::Stop => return Ok(None),
                    Owner::Answer(answer) => match answer {
                        MoveRun::Done { .. } => {
                            self.save(SwitchCall::MoveRun, &answer)?;
                            return Ok(Some(answer));
                        }
                        MoveRun::Running { retry_after_ms } => {
                            backoff = Backoff::default();
                            running_delay(retry_after_ms, asked)
                        }
                        MoveRun::Incomplete { .. } | MoveRun::Busy | MoveRun::ChatHeld => {
                            backoff.next()
                        }
                        MoveRun::NotChecked => {
                            self.store().set_app_runner_head_switch_recheck(
                                self.id,
                                true,
                                self.now(),
                            )?;
                            recheck = true;
                            if !checked_again {
                                continue;
                            }
                            backoff.next()
                        }
                        MoveRun::Refused(refusal) => {
                            self.stop_on_refusal(
                                row,
                                SwitchCall::MoveRun,
                                SwitchStopCode::MoveFailed,
                                &refusal,
                            )?;
                            return Ok(None);
                        }
                    },
                }
            };
            if !self.post_pause(delay).await? {
                return Ok(None);
            }
        }
    }

    /// Copy the old chat's undo history. It isn't worth a stopped switch: after
    /// a few tries, or at once after a final refusal, the switch goes on without
    /// it and tells the Fonso.
    async fn code_history(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        let call = SwitchCall::CopySession;
        if reply::<Value>(row, call)?.is_none() {
            let destination = row
                .destination
                .as_ref()
                .ok_or_else(|| inconsistent("destination binding for code history"))?;
            let request = CodeHistoryRequest {
                request_key: format!("{}:code_history", row.id),
                from: (&row.source).into(),
                to: destination.into(),
                folder: row.source.project_root.clone(),
            };
            let give_up_at = Instant::now() + UNDO_COPY_LIMIT;
            let mut pauses = UNDO_COPY_PAUSES.into_iter();
            loop {
                let copy =
                    tokio::time::timeout_at(give_up_at, self.shared.aft.copy_session(&request));
                let mut again = true;
                // Every failure is an answer here, so none of them stops the switch.
                let failure = match self.post_rpc(call, async { Ok(copy.await) }).await? {
                    Owner::Answer(Ok(Ok(answer @ CodeHistoryCopy::Done { .. }))) => {
                        self.save(call, &answer)?;
                        break;
                    }
                    Owner::Answer(Ok(Ok(CodeHistoryCopy::Busy))) => "busy".into(),
                    Owner::Answer(Ok(Err(failure))) => {
                        again = !matches!(&failure, CallFailure::OwnerRefused { code, .. }
                            if UNDO_COPY_FINAL.contains(&code.as_str()));
                        format!("{failure:?}")
                    }
                    Owner::Answer(Err(_)) => "no answer in time".into(),
                    Owner::Retry => continue,
                    Owner::Stop => return Ok(()),
                };
                let Some(pause) = pauses
                    .next()
                    .filter(|_| again && Instant::now() < give_up_at)
                else {
                    tracing::warn!(
                        switch_id = self.id,
                        agent_id = row.source.agent_id,
                        module = AFT_MODULE,
                        %failure,
                        "the undo history of the old chat stayed behind"
                    );
                    self.save(call, &json!({ UNDO_LEFT_BEHIND: failure }))?;
                    break;
                };
                if !self.post_pause(pause).await? {
                    return Ok(());
                }
            }
        }
        let next = if row.imported_without_list() {
            SwitchStep::Start
        } else {
            SwitchStep::MoveMemory
        };
        self.advance(SwitchStep::CodeHistory, next)
    }

    async fn first_view(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        if reply::<bool>(row, SwitchCall::InstallView)? == Some(true) {
            return self.advance(SwitchStep::FirstView, SwitchStep::Start);
        }
        let Some(MoveRun::Done {
            view,
            tag_checkpoint,
            source_advanced,
        }) = self.move_run(row).await?
        else {
            return Ok(());
        };
        if source_advanced {
            return self.mark_stuck(SwitchStopCode::SourceAdvanced);
        }
        let request = InstallViewRequest {
            view,
            tag_checkpoint,
        };
        let destination = destination_chat(row)?;
        let mut backoff = Backoff::default();
        loop {
            let rpc =
                self.destination_runner(row)
                    .install_sealed_view(self.id, &destination, &request);
            match self.post_rpc(SwitchCall::InstallView, rpc).await? {
                Owner::Answer(Answer::Accepted(())) => {
                    self.save(SwitchCall::InstallView, &true)?;
                    return self.advance(SwitchStep::FirstView, SwitchStep::Start);
                }
                Owner::Answer(Answer::Refused(refusal)) => {
                    return self.stop_on_refusal(
                        row,
                        SwitchCall::InstallView,
                        SwitchStopCode::ViewRejected,
                        &refusal,
                    );
                }
                Owner::Retry => {
                    if !self.post_pause(backoff.next()).await? {
                        return Ok(());
                    }
                }
                Owner::Stop => return Ok(()),
            }
        }
    }

    fn post_deadline(&self) -> Result<Option<Instant>, CoreStoreError> {
        let Some(row) = self.row()? else {
            return Ok(None);
        };
        if row.state != SwitchState::Running || progress(&row).point_of_no_return_at_ms.is_none() {
            return Ok(None);
        }
        if row.is_legacy_copy() {
            // The move has already committed to the destination. Keep retrying
            // adoption even if the old attempt used up its deadline.
            return Ok(Some(Instant::now() + Duration::from_secs(3600)));
        }
        let deadline = progress(&row)
            .retry_deadline_ms
            .ok_or_else(|| inconsistent("post-point deadline"))?;
        let remaining = deadline.saturating_sub(self.now());
        if remaining <= 0 {
            self.mark_stuck(SwitchStopCode::TimedOut)?;
            return Ok(None);
        }
        Ok(Some(
            Instant::now() + Duration::from_millis(remaining as u64),
        ))
    }

    pub(super) async fn post_pause(&self, delay: Duration) -> Result<bool, CoreStoreError> {
        let mut wake = self.wake.clone();
        let until = Instant::now() + delay;
        loop {
            let Some(deadline) = self.post_deadline()? else {
                return Ok(false);
            };
            tokio::select! {
                _ = tokio::time::sleep_until(until.min(deadline)) => return Ok(self.post_deadline()?.is_some()),
                _ = wake.changed() => {},
            }
        }
    }

    // Every post-point effect is repeat-safe. Once the deadline passes we can
    // stop waiting for the reply, without releasing either scope or session.
    pub(super) async fn post_rpc<T>(
        &self,
        call: SwitchCall,
        future: impl Future<Output = CallResult<T>>,
    ) -> Result<Owner<T>, CoreStoreError> {
        if self.post_deadline()?.is_none() || !self.prepare_owner(call)? {
            return Ok(Owner::Stop);
        }
        if self.row()?.is_some_and(|row| row.is_legacy_copy()) {
            return match tokio::time::timeout(Duration::from_secs(3600), future).await {
                Ok(answer) => self.owner_answer(Path::Postpoint, call, answer),
                Err(_) => Ok(Owner::Retry),
            };
        }
        let mut wake = self.wake.clone();
        tokio::pin!(future);
        loop {
            let Some(deadline) = self.post_deadline()? else {
                return Ok(Owner::Stop);
            };
            tokio::select! {
                biased;
                _ = tokio::time::sleep_until(deadline) => {},
                answer = &mut future => return self.owner_answer(Path::Postpoint, call, answer),
                _ = wake.changed() => {},
            }
        }
    }
}

/// How long to wait before asking again. Magic Context keeps a request open for some seconds
/// before it says that the work still runs, so that time counts as waited already.
pub(super) fn running_delay(retry_after_ms: u64, asked: Instant) -> Duration {
    // Large retry-after hints cannot delay beyond the deadline (one hour at most).
    Duration::from_millis(retry_after_ms.clamp(1, 3_600_000)).saturating_sub(asked.elapsed())
}

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn an_answer_that_waited_itself_is_asked_for_again_at_once() {
    let asked = Instant::now();
    assert_eq!(running_delay(2_000, asked), Duration::from_secs(2));
    tokio::time::advance(Duration::from_millis(500)).await;
    assert_eq!(running_delay(2_000, asked), Duration::from_millis(1_500));
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_eq!(running_delay(2_000, asked), Duration::ZERO);
}
