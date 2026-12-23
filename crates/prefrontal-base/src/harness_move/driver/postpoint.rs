use super::{
    forward::{destination_chat, move_request},
    *,
};
use crate::harness_move::ports::{
    Answer, CallResult, CodeHistoryCopy, CodeHistoryRequest, InstallViewRequest, MoveCheck,
    MoveRun, TranslateRefusal, Translation,
};

mod start;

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
            let delay = if recheck {
                match self
                    .post_rpc(SwitchCall::Check, self.shared.mc.move_check(&request))
                    .await?
                {
                    Owner::Answer(MoveCheck::Ok) => {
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
                        running_delay(retry_after_ms)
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
                            running_delay(retry_after_ms)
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

    async fn code_history(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        let call = SwitchCall::CopySession;
        if reply::<CodeHistoryCopy>(row, call)?.is_none() {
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
            let mut backoff = Backoff::default();
            loop {
                match self
                    .post_rpc(call, self.shared.aft.copy_session(&request))
                    .await?
                {
                    Owner::Answer(answer @ CodeHistoryCopy::Done { .. }) => {
                        self.save(call, &answer)?;
                        break;
                    }
                    Owner::Answer(CodeHistoryCopy::Busy) | Owner::Retry => {
                        if !self.post_pause(backoff.next()).await? {
                            return Ok(());
                        }
                    }
                    Owner::Stop => return Ok(()),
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
        let native_session = if is_sealed(row) || row.target_harness == "broca" {
            None
        } else {
            let Some(Answer::Accepted(Translation::Thalamus { session_id_new, .. })) =
                reply::<Answer<Translation, TranslateRefusal>>(row, SwitchCall::Translate)?
            else {
                return Err(inconsistent("translated native session for first view"));
            };
            Some(session_id_new)
        };
        let mut backoff = Backoff::default();
        loop {
            let rpc = if is_sealed(row) {
                self.destination_runner(row)
                    .install_sealed_view(self.id, &destination, &request)
            } else if let Some(session) = native_session.as_deref() {
                self.shared
                    .thalamus
                    .install_view(self.id, &row.source, session, &request)
            } else {
                self.shared
                    .broca
                    .install_view(self.id, &destination, &request)
            };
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

fn running_delay(retry_after_ms: u64) -> Duration {
    // Large retry-after hints cannot delay beyond the deadline (one hour at most).
    Duration::from_millis(retry_after_ms.clamp(1, 3_600_000))
}
