use super::{
    super::ports::{self, *},
    *,
};

const READ_FALLBACK: Duration = Backoff::MIN;
const START_RETRY_WINDOW_MS: i64 = 15 * 60 * 1000;

#[derive(serde::Deserialize, Serialize)]
pub(super) enum WrapUpEnd {
    Finished(String),
    Failed,
    SpendLimit { until_ms: Option<i64> },
}

enum NextRead {
    First,
    Watch,
    Retry(Duration),
}

impl Driver<'_> {
    pub(super) async fn wrap_up(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        let chat = Chat::from(&row.source);
        let Some(start) = self.start_wrap_up(row, &chat).await? else {
            return Ok(());
        };
        match start {
            Answer::Refused(refusal) => {
                let kind = refusal.kind();
                let runner_reason = match &refusal {
                    WrapUpRefusal::Owner {
                        detail: Some(detail),
                        ..
                    } if kind == WrapUpRefusalKind::SummarizerOff
                        && detail["cause"] == "runner_refused" =>
                    {
                        detail["reason"].as_str()
                    }
                    _ => None,
                };
                self.stop_wrap_up(SwitchStopCode::WrapUpFailed, kind.reason(), runner_reason)?;
            }
            Answer::Accepted(WrapUpStart::NothingToDo {
                through_message_id: Some(through_message_id),
            }) => {
                self.finish_wrapup(row, WrapUpEnd::Finished(through_message_id))?;
            }
            // Usual for a young chat: nothing is summarized, so nothing is closed
            // either. A sealed switch then moves every message.
            Answer::Accepted(WrapUpStart::NothingToDo {
                through_message_id: None,
            }) if is_sealed(row) => {
                self.advance(SwitchStep::WrapUp, SwitchStep::Export)?;
            }
            // A copy can't go on: the call that writes the chat in the new harness's
            // form has to name the last summarized message.
            Answer::Accepted(WrapUpStart::NothingToDo {
                through_message_id: None,
            }) => {
                self.stop_wrap_up(SwitchStopCode::WrapUpFailed, "nothing_to_do", None)?;
            }
            Answer::Accepted(WrapUpStart::Scheduled { .. }) => {
                if let Some(end) = reply(row, SwitchCall::SummarizerRead)? {
                    return self.finish_wrapup(row, end);
                }
                self.wait_for_wrap_up(row, &chat).await?;
            }
        }
        Ok(())
    }

    async fn wait_for_wrap_up(
        &self,
        row: &HarnessSwitch,
        chat: &Chat,
    ) -> Result<(), CoreStoreError> {
        let mut deadline = progress(row).wrap_up_stall_deadline_ms;
        let mut read_backoff = Backoff::default();
        let mut watch = None;
        let mut next = NextRead::First;
        // After downtime, let a fresh baseline reveal any progress we missed.
        let mut recheck_overdue = deadline.is_some_and(|deadline| deadline <= self.now());
        loop {
            let timeout = deadline
                .filter(|_| !recheck_overdue)
                .map(|deadline| Instant::now() + remaining(deadline, self.now()));
            let result = tokio::select! {
                biased;
                // Read and watch do not change the chat, so they need not hold up cleanup.
                _ = sleep_optional(timeout) => {
                    if self.active(Path::Forward)? {
                        self.stop_wrap_up(SwitchStopCode::WrapUpStalled, "no_progress", None)?;
                    }
                    return Ok(());
                }
                result = self.poll_wrap_up(chat, &mut watch, next) => result?,
            };
            recheck_overdue = false;
            next = match result {
                Owner::Answer(read) => {
                    read_backoff = Backoff::default();
                    if let Some(end) = self.record_read(read, deadline)? {
                        return self.finish_wrapup(row, end);
                    }
                    deadline = self
                        .row()?
                        .and_then(|row| progress(&row).wrap_up_stall_deadline_ms);
                    NextRead::Watch
                }
                Owner::Retry => NextRead::Retry(if watch.is_some() {
                    read_backoff.next()
                } else {
                    READ_FALLBACK
                }),
                Owner::Stop => return Ok(()),
            };
        }
    }

    async fn poll_wrap_up(
        &self,
        chat: &Chat,
        watch: &mut Option<Box<dyn ports::SummarizerWatch>>,
        next: NextRead,
    ) -> Result<Owner<ports::SummarizerRead>, CoreStoreError> {
        use SwitchCall::{SummarizerRead, SummarizerWatch};
        match next {
            NextRead::First => {}
            NextRead::Watch => {
                let mut hinted = false;
                if let Some(subscription) = watch.as_mut() {
                    match self.watch_hint(subscription.as_mut()).await? {
                        Some(true) => hinted = true,
                        Some(false) => *watch = None,
                        None => return Ok(Owner::Stop),
                    }
                }
                if !hinted && !self.owner_pause(SummarizerWatch, READ_FALLBACK).await? {
                    return Ok(Owner::Stop);
                }
            }
            NextRead::Retry(delay) => {
                if !self.owner_pause(SummarizerRead, delay).await? {
                    return Ok(Owner::Stop);
                }
            }
        }
        if watch.is_none() {
            if !self.prepare(Path::Forward, SummarizerWatch)? {
                return Ok(Owner::Stop);
            }
            let subscription = self
                .await_rpc(self.shared.mc.summarizer_watch(self.id, chat))
                .await;
            match self.owner_answer(Path::Forward, SummarizerWatch, subscription)? {
                Owner::Answer(subscription) => *watch = Some(subscription),
                Owner::Retry => {}
                Owner::Stop => return Ok(Owner::Stop),
            }
        }
        // Subscribe first so a completion between the read and the watch
        // cannot leave the driver waiting for a change that already passed.
        if !self.prepare(Path::Forward, SummarizerRead)? {
            return Ok(Owner::Stop);
        }
        let result = self
            .await_rpc(self.shared.mc.summarizer_read(self.id, chat))
            .await;
        self.owner_answer(Path::Forward, SummarizerRead, result)
    }

    async fn start_wrap_up(
        &self,
        row: &HarnessSwitch,
        chat: &Chat,
    ) -> Result<Option<Answer<WrapUpStart, WrapUpRefusal>>, CoreStoreError> {
        let call = SwitchCall::WrapUpStart;
        let mut retry = match reply::<Answer<WrapUpStart, WrapUpRefusal>>(row, call)? {
            Some(Answer::Refused(refusal)) if refusal.kind().retryable() => Some(refusal),
            answer @ Some(_) => return Ok(answer),
            None => None,
        };
        let mut backoff = Backoff::default();
        loop {
            let timeout = if let Some(refusal) = retry.take() {
                let (delay, reason) = (backoff.next(), refusal.kind().reason());
                let answer = Answer::<WrapUpStart, _>::Refused(&refusal);
                let now = self.now();
                if !self.store().record_app_runner_head_switch_wrap_up_retry(
                    self.id,
                    &serde_json::to_value(answer)
                        .map_err(|error| CoreStoreError::new(error.to_string()))?,
                    now.saturating_add(delay.as_millis() as i64),
                    now.saturating_add(START_RETRY_WINDOW_MS),
                    now,
                )? {
                    return Ok(None);
                }
                let Some(row) = self.row()? else {
                    return Ok(None);
                };
                let deadline = progress(&row)
                    .retry_deadline_ms
                    .ok_or_else(|| inconsistent("wrap-up retry deadline"))?;
                if !self
                    .owner_pause(call, delay.min(remaining(deadline, self.now())))
                    .await?
                {
                    return Ok(None);
                }
                let timeout = remaining(deadline, self.now());
                if timeout.is_zero() {
                    self.stop_wrap_up(SwitchStopCode::MemoryNotReady, reason, None)?;
                    return Ok(None);
                }
                self.set_step(
                    SwitchStep::WrapUp,
                    SwitchStep::WrapUp,
                    SwitchStepState::Running,
                    None,
                )?;
                retry = Some(refusal);
                Some(timeout)
            } else {
                None
            };
            if !self.prepare(Path::Forward, call)? {
                return Ok(None);
            }
            let request = self.shared.mc.wrapup_start(self.id, chat);
            let result = self
                .await_rpc(async {
                    match timeout {
                        Some(timeout) => tokio::time::timeout(timeout, request)
                            .await
                            .unwrap_or_else(|_| {
                                Err(CallFailure::transport(
                                    "timeout",
                                    "wrap-up start timed out",
                                    false,
                                ))
                            }),
                        None => request.await,
                    }
                })
                .await;
            match self.owner_answer(Path::Forward, call, result)? {
                Owner::Answer(answer) => {
                    if let Answer::Refused(WrapUpRefusal::Owner {
                        kind,
                        message,
                        detail,
                    }) = &answer
                    {
                        tracing::debug!(switch_id = self.id, reason = kind.reason(), owner_message = %message,
                            owner_detail = ?detail, "Magic Context refused harness switch wrap-up");
                    }
                    match answer {
                        Answer::Refused(refusal) if refusal.kind().retryable() => {
                            retry = Some(refusal)
                        }
                        answer => {
                            self.save(call, &answer)?;
                            return Ok(Some(answer));
                        }
                    }
                }
                Owner::Retry if retry.is_some() => continue,
                Owner::Retry => {
                    if !self.owner_pause(call, backoff.next()).await? {
                        return Ok(None);
                    }
                }
                Owner::Stop => return Ok(None),
            }
        }
    }

    fn stop_wrap_up(
        &self,
        code: SwitchStopCode,
        reason: &str,
        runner_reason: Option<&str>,
    ) -> Result<(), CoreStoreError> {
        let mut detail = serde_json::json!({"reason": reason});
        if let Some(runner_reason) = runner_reason {
            detail["runner_reason"] = runner_reason.into();
        }
        let message = stop_message(code, reason).to_owned();
        self.store().begin_app_runner_head_switch_wrap_up_abort(
            self.id,
            code,
            &message,
            &detail,
            self.now(),
        )?;
        Ok(())
    }

    fn record_read(
        &self,
        read: ports::SummarizerRead,
        stall_deadline: Option<i64>,
    ) -> Result<Option<WrapUpEnd>, CoreStoreError> {
        use SwitchStepState::*;
        let now = self.now();
        let (state, until_ms, end) = match read.status {
            WrapUpStatus::Running => (Running, None, None),
            WrapUpStatus::Waiting { until_ms } => (Waiting, until_ms, None),
            WrapUpStatus::SpendLimit { until_ms } => {
                let deadline =
                    stall_deadline.unwrap_or_else(|| now.saturating_add(STALL_WINDOW_MS));
                if let Some(reset) = until_ms.filter(|reset| *reset < deadline) {
                    self.store().record_app_runner_head_switch_spend_wait(
                        self.id,
                        &read.progress,
                        reset,
                        deadline,
                        now,
                    )?;
                    return Ok(None);
                }
                let end = WrapUpEnd::SpendLimit { until_ms };
                self.save(SwitchCall::SummarizerRead, &end)?;
                return Ok(Some(end));
            }
            WrapUpStatus::Finished {
                through_message_id: Some(id),
            } if !id.is_empty() => (Running, None, Some(WrapUpEnd::Finished(id))),
            WrapUpStatus::Finished { .. } | WrapUpStatus::Stopped => {
                (Running, None, Some(WrapUpEnd::Failed))
            }
        };
        self.store().record_app_runner_head_switch_progress(
            self.id,
            &read.progress,
            state,
            until_ms,
            now,
        )?;
        if let Some(end) = &end {
            self.save(SwitchCall::SummarizerRead, end)?;
        }
        Ok(end)
    }

    fn finish_wrapup(&self, row: &HarnessSwitch, end: WrapUpEnd) -> Result<(), CoreStoreError> {
        match end {
            WrapUpEnd::Finished(_) if is_sealed(row) => {
                self.advance(SwitchStep::WrapUp, SwitchStep::Export)
            }
            WrapUpEnd::Finished(_) => self.advance(SwitchStep::WrapUp, SwitchStep::Translate),
            WrapUpEnd::Failed => self.begin_abort(SwitchStep::WrapUp, SwitchStopCode::WrapUpFailed),
            WrapUpEnd::SpendLimit { until_ms } => {
                let mut detail = serde_json::json!({"reason": "spend_limit"});
                if let Some(reset) = until_ms {
                    detail["resets_at_ms"] = reset.into();
                }
                self.store().begin_app_runner_head_switch_wrap_up_abort(
                    self.id,
                    SwitchStopCode::SummarySpendLimit,
                    "TODO_HEAD_TEXT",
                    &detail,
                    self.now(),
                )?;
                Ok(())
            }
        }
    }

    async fn watch_hint(
        &self,
        subscription: &mut dyn ports::SummarizerWatch,
    ) -> Result<Option<bool>, CoreStoreError> {
        let mut wake = self.wake.clone();
        let next = subscription.next();
        tokio::pin!(next);
        while self.active(Path::Forward)? {
            tokio::select! {
                hint = &mut next => {
                    return Ok(match self.owner_answer(Path::Forward, SwitchCall::SummarizerWatch, hint)? {
                        Owner::Answer(hint) => Some(hint),
                        Owner::Retry => Some(false),
                        Owner::Stop => None,
                    });
                },
                _ = wake.changed() => {},
            }
        }
        Ok(None)
    }
}

/// What the person reads when the switch stops at wrap-up. Every stop here comes
/// before Magic Context moves anything, so each one says nothing moved.
fn stop_message(code: SwitchStopCode, reason: &str) -> &'static str {
    if code == SwitchStopCode::WrapUpStalled {
        return "Magic Context's summary of this chat's history made no progress for an hour. Nothing moved; try again later.";
    }
    if code == SwitchStopCode::MemoryNotReady {
        return "Magic Context wasn't ready to move this chat's memory within 15 minutes. Nothing moved; try again later.";
    }
    match reason {
        "session_unknown" => "Magic Context doesn't know this chat, so its memory can't move. Nothing moved.",
        "session_moving" => "This chat's memory is already being moved. Nothing changed.",
        "session_moved" => "This chat's memory was already moved elsewhere. Nothing changed.",
        "chat_held" => "This chat was busy with another job. Nothing moved; try again later.",
        "not_ready" => "Magic Context needs this chat to run once before its memory can move. Send it a message, then try again.",
        "transcript_behind" => "Magic Context hasn't caught up with the newest messages yet. Nothing moved; try again in a few minutes.",
        "summarizer_off" => "History summaries are off for this chat, so its memory can't be wrapped up for the move. Nothing moved.",
        "request_conflict" => "A different move of this chat is already open. Nothing moved.",
        "no_safe_boundary" => "There's no safe place to cut this chat's history right now. Nothing moved; try again after its current turn.",
        "nothing_to_do" => "This chat has no history to move yet. Nothing moved.",
        _ => "Magic Context couldn't wrap up this chat's memory for the move. Nothing moved.",
    }
}
