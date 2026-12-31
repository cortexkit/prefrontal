//! The steps only a switch with sealed history has. Everything else it shares
//! with a copy switch: draining the inbox, the summary, Magic Context's check
//! and run, and the start of the destination.

use cortexkit_role_llm_runner::sealed::{missing_format, MissingFormat};
use prefrontal_core_store::runner_head::switch_harness::SwitchHistory;
use serde_json::json;

use super::{
    super::{ports::*, sealed::check_list},
    forward::{destination_chat, destination_name},
    *,
};

const POLL: Duration = Duration::from_secs(2);
const FIRST_REQUEST_OVERHEAD: u64 = 30_000;
const SEAL_STALLED: &str = "The move stopped: saving the chat's older messages made no progress for an hour. Nothing moved, and the Fonso kept working where it is. Try the move again later.";
const MISMATCH: &str = "The move stopped: the list of this chat's saved older messages doesn't match the one from its last move. Nothing moved, so no message is lost, and the Fonso stays where it is. Another try won't help until the cause is fixed.";
const UNAVAILABLE: &str = "The move stopped: the harness this Fonso runs on can't save the chat's older messages for the new harness. Nothing moved, and the Fonso stays where it is.";
const FORMAT_UNREADABLE: &str = "The move stopped: the new harness can't read this chat's older messages yet. Nothing moved, and the Fonso stays where it is. Update CortexKit on this computer, then try the move again.";
const NO_LIST: &str = "The move stopped: the new harness didn't get this chat's memory along. Nothing moved, and the Fonso stays where it is. Try again; if it stops here again, the old harness needs an update.";
/// Past the point of no return: the old chat is frozen until the switch finishes.
const MEMORY_JOINED: &str = "The move isn't finished: Magic Context was turned on while this Fonso moved, and it doesn't know the chat. The Fonso gets no messages until the move is done. Turn Magic Context off and try again; you can turn it on afterwards.";

fn no_space(free: Option<u64>, needed: u64) -> String {
    let size = |bytes| prefrontal_ground::worktree::human_bytes(bytes);
    let free = free.map_or(String::new(), |free| {
        format!(" and has {} free", size(free))
    });
    format!(
        "The move stopped: this computer needs {} of free disk space for it{free}. Nothing moved, and the Fonso stays where it is. Free some space, then try the move again.",
        size(needed)
    )
}

/// The limit sent with every freeze of one switch. It is saved because a repeat
/// under the same request key must carry the same content, while the limit a
/// later read would find can differ.
#[derive(serde::Deserialize, Serialize)]
struct InputLimit {
    tokens: Option<u64>,
}

pub(super) fn is_sealed(row: &HarnessSwitch) -> bool {
    row.history == SwitchHistory::Sealed
}

fn sealed_history(row: &HarnessSwitch) -> Result<&SealedHistory, CoreStoreError> {
    row.sealed
        .as_ref()
        .ok_or_else(|| inconsistent("sealed history from the freeze"))
}

/// Turn a refusal into the failure that stops a forward step under its code.
fn accepted<T>(answer: CallResult<Answer<T, Refused>>) -> CallResult<T> {
    match answer? {
        Answer::Accepted(value) => Ok(value),
        Answer::Refused(Refused { code, message }) => {
            Err(CallFailure::OwnerRefused { code, message })
        }
    }
}

pub(super) fn sealed_import(row: &HarnessSwitch) -> Result<SealedImport, CoreStoreError> {
    reply(row, SwitchCall::Import)?.ok_or_else(|| inconsistent("sealed import"))
}

fn no_list_detail() -> Value {
    json!({"reason": "move_list_missing"})
}

fn format_unreadable_detail(missing: &MissingFormat) -> Value {
    let mut detail = json!({"reason": "format_unreadable"});
    if let MissingFormat::Name { store, name } = missing {
        detail["store"] = json!(store);
        detail["format"] = json!(name);
    }
    detail
}

impl Driver<'_> {
    fn request_key(&self, row: &HarnessSwitch, call: SwitchCall) -> String {
        let key = format!("{}:{}", self.id, call.as_str());
        if matches!(
            call,
            SwitchCall::Export
                | SwitchCall::Import
                | SwitchCall::AbortDestination
                | SwitchCall::AbortSource
        ) && progress(row)
            .call_replies
            .contains_key(&SwitchCall::RetryMemoryId)
        {
            format!("{key}:2")
        } else {
            key
        }
    }

    fn move_call(&self, row: &HarnessSwitch, call: SwitchCall) -> SealedMoveCall {
        SealedMoveCall {
            move_id: self.id.into(),
            request_key: self.request_key(row, call),
        }
    }

    pub(super) fn source_runner(&self, row: &HarnessSwitch) -> &dyn SealedRunner {
        self.shared.sealed_runner(&row.source.runner_module)
    }

    pub(super) fn destination_runner(&self, row: &HarnessSwitch) -> &dyn SealedRunner {
        self.shared
            .sealed_runner(runner_module(&row.target_harness))
    }

    fn target(row: &HarnessSwitch) -> SealedTarget {
        SealedTarget {
            harness: row.target_harness.clone(),
            model: row.target_model.clone(),
        }
    }

    fn stop_sealed(
        &self,
        step: SwitchStep,
        code: SwitchStopCode,
        message: &str,
        detail: Value,
    ) -> Result<(), CoreStoreError> {
        self.store().begin_sealed_switch_abort(
            self.id,
            step,
            code,
            message,
            &detail,
            self.now(),
        )?;
        Ok(())
    }

    fn mismatch(&self, step: SwitchStep, reason: &str) -> Result<(), CoreStoreError> {
        self.stop_sealed(
            step,
            SwitchStopCode::SealedHistoryMismatch,
            MISMATCH,
            json!({"reason": reason}),
        )
    }

    /// Poll the freeze while the source seals. The first answer that says the
    /// chat is frozen moves the row to `hold`, which goes on polling.
    pub(super) async fn seal(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        self.freeze_sealed(row).await.map(|_| ())
    }

    async fn freeze_request(
        &self,
        row: &HarnessSwitch,
    ) -> Result<Option<SealedFreezeRequest>, CoreStoreError> {
        let call = SwitchCall::InputLimit;
        let limit = match reply::<InputLimit>(row, call)? {
            Some(limit) => limit,
            None => {
                if !self.prepare(Path::Forward, call)? {
                    return Ok(None);
                }
                let limit = InputLimit {
                    tokens: self
                        .shared
                        .start
                        .input_limit(&row.target_harness, &row.target_model)
                        .await,
                };
                self.save(call, &limit)?;
                limit
            }
        };
        Ok(Some(self.freeze_request_with(
            row,
            SwitchCall::Freeze,
            limit,
        )))
    }

    fn freeze_request_with(
        &self,
        row: &HarnessSwitch,
        call: SwitchCall,
        limit: InputLimit,
    ) -> SealedFreezeRequest {
        SealedFreezeRequest {
            move_id: self.id.into(),
            request_key: self.request_key(row, call),
            to: Self::target(row),
            input_limit: limit.tokens,
        }
    }

    /// The request of a freeze that was sent before, or that follows the first.
    fn repeated_freeze_request(
        &self,
        row: &HarnessSwitch,
        call: SwitchCall,
    ) -> Result<SealedFreezeRequest, CoreStoreError> {
        let limit = reply(row, SwitchCall::InputLimit)?
            .ok_or_else(|| inconsistent("input limit of the freeze"))?;
        Ok(self.freeze_request_with(row, call, limit))
    }

    /// Whether the chat is frozen and idle now. `false` leaves the switch to the
    /// next look at its row.
    pub(super) async fn freeze_sealed(&self, row: &HarnessSwitch) -> Result<bool, CoreStoreError> {
        let call = SwitchCall::Freeze;
        if matches!(
            reply(row, call)?,
            Some(FreezeReceipt::Frozen | FreezeReceipt::Unsealed)
        ) {
            return Ok(true);
        }
        let Some(request) = self.freeze_request(row).await? else {
            return Ok(false);
        };
        let sealing = progress(row).step == SwitchStep::Seal;
        let mut backoff = Backoff::default();
        let (mut pace, mut seen) = (hold::busy_pace(), None);
        let mut wait_checked = false;
        self.take_back_open_sends(row).await?;
        while self.prepare(Path::Forward, call)? {
            let result = self
                .await_rpc(self.source_runner(row).freeze_sealed(&row.source, &request))
                .await;
            if let Ok(Answer::Refused(refusal)) = &result {
                if refusal.code == SEALED_HISTORY_UNAVAILABLE {
                    self.owner_recovered(call)?;
                    self.save(call, &false)?;
                    self.stop_sealed(
                        progress(row).step,
                        SwitchStopCode::SealedHistoryUnavailable,
                        UNAVAILABLE,
                        owner::refusal_detail(row, call, refusal),
                    )?;
                    return Ok(false);
                }
            }
            let delay = match self.owner_answer(Path::Forward, call, accepted(result))? {
                Owner::Answer(answer) => {
                    if matches!(answer, SealedFreeze::Frozen { .. })
                        && self.move_wait_pending(row)?
                    {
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
                    if seen.as_ref() != Some(&answer) {
                        self.record_freeze(call, &answer)?;
                    }
                    let delay = match &answer {
                        SealedFreeze::Frozen { .. } => {
                            return self.destination_reads(row, SwitchStep::Hold, &answer).await;
                        }
                        SealedFreeze::NoSpace {
                            free_bytes,
                            needed_bytes,
                        } => {
                            self.save(call, &false)?;
                            self.stop_sealed(
                                progress(row).step,
                                SwitchStopCode::SealedHistoryUnavailable,
                                &no_space(*free_bytes, *needed_bytes),
                                json!({
                                    "module": row.source.runner_module,
                                    "call": call,
                                    "code": SEALED_HISTORY_UNAVAILABLE,
                                    "reason": NOT_ENOUGH_SPACE,
                                    "free_bytes": free_bytes,
                                    "needed_bytes": needed_bytes,
                                }),
                            )?;
                            return Ok(false);
                        }
                        SealedFreeze::Paused(reason)
                            if crate::llm_runner_consumer::SpendingWait::from_reason(reason)
                                .is_some() =>
                        {
                            let Some(left) = self.time_left_for_the_turn(Some(reason))? else {
                                return Ok(false);
                            };
                            pace.next().min(left)
                        }
                        SealedFreeze::Paused(reason) if reason != hold::ACCOUNT_LIMIT => {
                            self.give_up_hold(AppSwitchStall::TurnPaused, Some(reason))?;
                            return Ok(false);
                        }
                        SealedFreeze::Paused(_) => {
                            let Some(left) = self
                                .account_wait_hold(row, SwitchStep::Hold, &mut wait_checked)
                                .await?
                            else {
                                return Ok(false);
                            };
                            pace.next().min(left)
                        }
                        SealedFreeze::Busy(_) if sealing => return Ok(false),
                        SealedFreeze::Busy(blocker) => {
                            if seen.is_none() {
                                self.hold_waiting()?;
                            }
                            self.take_back_open_sends(row).await?;
                            let reason = blocker.as_ref().map(|blocker| blocker.code.as_str());
                            let left = if self.account_pause(row, reason)? {
                                self.account_wait_hold(row, SwitchStep::Hold, &mut wait_checked)
                                    .await?
                            } else {
                                self.time_left_for_the_turn(reason)?
                            };
                            match left {
                                Some(left) => pace.next().min(left),
                                None => return Ok(false),
                            }
                        }
                        SealedFreeze::Sealing { .. } => {
                            if self.seal_stalled()? {
                                return Ok(false);
                            }
                            POLL
                        }
                    };
                    backoff = Backoff::default();
                    seen = Some(answer);
                    delay
                }
                Owner::Retry => backoff.next(),
                Owner::Stop => break,
            };
            if !self.owner_pause(call, delay).await? {
                break;
            }
        }
        Ok(false)
    }

    fn record_freeze(&self, call: SwitchCall, answer: &SealedFreeze) -> Result<(), CoreStoreError> {
        let reply = match answer {
            SealedFreeze::Sealing { done, total } => SealedFreezeReply::Sealing {
                done: *done,
                total: *total,
            },
            SealedFreeze::Busy(blocker) => SealedFreezeReply::Busy(blocker.as_ref()),
            SealedFreeze::Paused(_) => SealedFreezeReply::Busy(None),
            SealedFreeze::Frozen { history, .. } => SealedFreezeReply::Frozen(history.as_ref()),
            // Nothing to keep. Without an earlier freeze the caller stops the switch;
            // when only a second one is refused, it goes on with what the first one closed.
            SealedFreeze::NoSpace { .. } => return Ok(()),
        };
        let (store, now) = (self.store(), self.now());
        if call == SwitchCall::FreezeAgain {
            store.record_sealed_freeze_again_reply(self.id, reply, now)?;
        } else {
            store.record_sealed_freeze_reply(self.id, reply, now)?;
        }
        Ok(())
    }

    /// Whether the new harness can read the frozen chat's sealed parts. `false`
    /// when it can't, and the switch then stops at `step`. This comparison decides;
    /// the one at the start only spares the person the wait. The frozen chat can
    /// need more formats than its head named, because a run that was still going
    /// on wrote others or a runner was updated in between.
    ///
    /// The formats aren't stored. If this process ends after the frozen answer
    /// was recorded and before this comparison, the switch goes on without it,
    /// and a destination that can't read a part refuses at the import. The same
    /// goes for a destination that doesn't describe itself now: the chat is
    /// frozen already, and the import still checks.
    async fn destination_reads(
        &self,
        row: &HarnessSwitch,
        step: SwitchStep,
        answer: &SealedFreeze,
    ) -> Result<bool, CoreStoreError> {
        let SealedFreeze::Frozen {
            history: Some(history),
            formats,
        } = answer
        else {
            return Ok(true);
        };
        let module = runner_module(&row.target_harness);
        // One module is the same program on both sides: it reads what it wrote.
        if history.parts.is_empty()
            || row.source.runner_module == module
            || !self.active(Path::Forward)?
        {
            return Ok(true);
        }
        let described = self
            .await_rpc(
                self.destination_runner(row)
                    .sealed_stores(module, &row.target_harness),
            )
            .await;
        let stores = match described {
            Ok(stores) => stores,
            Err(failure) => {
                tracing::warn!(
                    switch_id = self.id,
                    module,
                    ?failure,
                    "the new runner didn't say which formats it reads; its import checks them"
                );
                return Ok(true);
            }
        };
        let readable = stores.as_ref().and_then(|stores| stores.formats.as_ref());
        let Err(missing) = missing_format(formats.as_ref(), readable) else {
            return Ok(true);
        };
        tracing::info!(
            switch_id = self.id,
            agent_id = row.source.agent_id,
            harness = row.target_harness,
            %missing,
            "the new harness can't be shown to read the frozen chat"
        );
        self.stop_sealed(
            step,
            SwitchStopCode::SealedHistoryUnavailable,
            FORMAT_UNREADABLE,
            format_unreadable_detail(&missing),
        )?;
        Ok(false)
    }

    /// Judged only after an answer, so that the first one after a restart can
    /// still show what the source sealed meanwhile.
    fn seal_stalled(&self) -> Result<bool, CoreStoreError> {
        let Some(row) = self.row()? else {
            return Ok(true);
        };
        if progress(&row)
            .seal_stall_deadline_ms
            .is_none_or(|deadline| deadline > self.now())
        {
            return Ok(false);
        }
        self.stop_sealed(
            progress(&row).step,
            SwitchStopCode::SealStalled,
            SEAL_STALLED,
            json!({"reason": "no_progress"}),
        )?;
        Ok(true)
    }

    /// The chat is frozen and the inbox is drained: check what the source
    /// answered before anything is written elsewhere.
    pub(super) async fn after_sealed_freeze(&self) -> Result<(), CoreStoreError> {
        // A cancel can win while the last freeze is under way. The row then has
        // the answer for its cleanup, but not the list of parts.
        if !self.active(Path::Forward)? {
            return Ok(());
        }
        let Some(row) = self.row()? else {
            return Ok(());
        };
        if reply(&row, SwitchCall::Freeze)? == Some(FreezeReceipt::Unsealed) {
            return self.stop_sealed(
                SwitchStep::Hold,
                SwitchStopCode::SealedHistoryUnavailable,
                UNAVAILABLE,
                json!({"reason": "source_cannot_seal"}),
            );
        }
        let sealed = sealed_history(&row)?;
        let saved = self
            .store()
            .runner_head_sealed_parts(&row.source.agent_id)?;
        if let Err(reason) = check_list(saved.as_deref(), &sealed.parts) {
            return self.mismatch(SwitchStep::Hold, reason);
        }
        let limit: Option<InputLimit> = reply(&row, SwitchCall::InputLimit)?;
        if !sealed.fits
            && sealed
                .size
                .zip(limit.and_then(|limit| limit.tokens))
                .is_some_and(|(size, limit)| size > limit)
        {
            return self.start_summary("measured_too_large");
        }
        self.store()
            .skip_sealed_switch_summary(self.id, self.now())?;
        Ok(())
    }

    /// The old fallback path is kept until support for settling copy rows is removed.
    #[allow(dead_code)]
    async fn continue_as_copy(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        if !self.store().sealed_switch_can_become_copy(self.id)? {
            return self.stop_sealed(
                SwitchStep::Hold,
                SwitchStopCode::SealedHistoryUnavailable,
                UNAVAILABLE,
                json!({"reason": "source_cannot_seal"}),
            );
        }
        let call = SwitchCall::AbortSource;
        if reply::<bool>(row, call)? != Some(true) {
            let (chat, request) = (Chat::from(&row.source), self.move_call(row, call));
            let mut backoff = Backoff::default();
            loop {
                if !self.prepare(Path::Forward, call)? {
                    return Ok(());
                }
                let result = self
                    .await_rpc(self.source_runner(row).abort_sealed(&chat, &request))
                    .await;
                match self.owner_answer(Path::Forward, call, accepted(result))? {
                    Owner::Answer(()) => {
                        self.save(call, &true)?;
                        break;
                    }
                    Owner::Retry => {
                        if !self.owner_pause(call, backoff.next()).await? {
                            return Ok(());
                        }
                    }
                    Owner::Stop => return Ok(()),
                }
            }
        }
        if self
            .store()
            .restart_sealed_switch_as_copy(self.id, self.now())?
        {
            // The copy freezes and may abort anew. What was learned about the
            // sealed calls of the same names says nothing about those.
            self.forget_owner_calls();
        }
        Ok(())
    }

    /// Whether the source has to be asked for the border once more. Only a
    /// summary moves it. After an export was sent, the answer would come too
    /// late: its package may already name the first border.
    fn border_may_move(row: &HarnessSwitch) -> bool {
        let app = progress(row);
        let call = SwitchCall::FreezeAgain;
        app.steps.contains_key(&SwitchStep::WrapUp)
            && !app.attempted_calls.contains(&SwitchCall::Export)
            && app.call_replies.get(&call).is_none_or(Value::is_null)
    }

    /// The summary closed more messages, but the source seals them only when it
    /// is asked again, and the first key would return the first answer. The chat
    /// stays frozen all the while. A source that doesn't move the border keeps
    /// the first one: the switch then only carries more open messages.
    async fn freeze_again(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        let call = SwitchCall::FreezeAgain;
        let request = self.repeated_freeze_request(row, call)?;
        let mut backoff = Backoff::default();
        let (mut pace, mut seen) = (hold::busy_pace(), None);
        let mut wait_checked = false;
        while self.prepare(Path::Forward, call)? {
            let result = self
                .await_rpc(self.source_runner(row).freeze_sealed(&row.source, &request))
                .await;
            let answer = match result {
                Ok(Answer::Accepted(answer)) => Ok(Some(answer)),
                Ok(Answer::Refused(Refused { code, message }))
                | Err(CallFailure::OwnerRefused { code, message }) => {
                    tracing::warn!(
                        switch_id = self.id,
                        module = row.source.runner_module,
                        refusal_code = code,
                        refusal_message = message,
                        "the old runner refused to seal up to the new summary; moving with the first border"
                    );
                    Ok(None)
                }
                Err(failure) => Err(failure),
            };
            let delay = match self.owner_answer(Path::Forward, call, answer)? {
                Owner::Answer(None) => return self.save(call, &false),
                Owner::Answer(Some(answer)) => {
                    if matches!(answer, SealedFreeze::Frozen { .. })
                        && self.move_wait_pending(row)?
                    {
                        let Some(left) = self
                            .account_wait_hold(row, SwitchStep::Export, &mut wait_checked)
                            .await?
                        else {
                            return Ok(());
                        };
                        if !wait_checked {
                            if !self.owner_pause(call, pace.next().min(left)).await? {
                                break;
                            }
                            continue;
                        }
                    }
                    if let SealedFreeze::Frozen {
                        history: Some(sealed),
                        ..
                    } = &answer
                    {
                        let saved = self
                            .store()
                            .runner_head_sealed_parts(&row.source.agent_id)?;
                        if let Err(reason) = check_list(saved.as_deref(), &sealed.parts) {
                            // Stop first: a switch that is being undone saves
                            // the receipt, but never the list.
                            self.mismatch(SwitchStep::Export, reason)?;
                        }
                    }
                    if seen.as_ref() != Some(&answer) {
                        self.record_freeze(call, &answer)?;
                    }
                    let delay = match &answer {
                        SealedFreeze::Frozen {
                            history: Some(_), ..
                        } => {
                            return self
                                .destination_reads(row, SwitchStep::Export, &answer)
                                .await
                                .map(drop);
                        }
                        SealedFreeze::Frozen { history: None, .. } => {
                            tracing::warn!(
                                switch_id = self.id,
                                module = row.source.runner_module,
                                "the old runner didn't seal up to the new summary; moving with the first border"
                            );
                            return Ok(());
                        }
                        SealedFreeze::NoSpace { .. } => {
                            tracing::warn!(
                                switch_id = self.id,
                                module = row.source.runner_module,
                                "no disk space to seal up to the new summary; moving with the first border"
                            );
                            return self.save(call, &false);
                        }
                        SealedFreeze::Paused(reason) if reason != hold::ACCOUNT_LIMIT => {
                            return self.give_up_hold(AppSwitchStall::TurnPaused, Some(reason));
                        }
                        SealedFreeze::Paused(_) => {
                            let Some(left) = self
                                .account_wait_hold(row, SwitchStep::Export, &mut wait_checked)
                                .await?
                            else {
                                return Ok(());
                            };
                            pace.next().min(left)
                        }
                        SealedFreeze::Busy(blocker) => {
                            self.store().ensure_app_runner_head_switch_hold_deadline(
                                self.id,
                                SwitchStep::Export,
                                self.now(),
                            )?;
                            let reason = blocker.as_ref().map(|blocker| blocker.code.as_str());
                            let left = if self.account_pause(row, reason)? {
                                self.account_wait_hold(row, SwitchStep::Export, &mut wait_checked)
                                    .await?
                            } else {
                                self.time_left_for_the_turn(reason)?
                            };
                            match left {
                                Some(left) => pace.next().min(left),
                                None => return Ok(()),
                            }
                        }
                        SealedFreeze::Sealing { .. } => {
                            if self.seal_stalled()? {
                                return Ok(());
                            }
                            POLL
                        }
                    };
                    backoff = Backoff::default();
                    seen = Some(answer);
                    delay
                }
                Owner::Retry => backoff.next(),
                Owner::Stop => return Ok(()),
            };
            if !self.owner_pause(call, delay).await? {
                return Ok(());
            }
        }
        Ok(())
    }

    pub(super) async fn export(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        if Self::border_may_move(row) {
            return self.freeze_again(row).await;
        }
        let call = SwitchCall::Export;
        if reply::<MovePackage>(row, call)?.is_none() {
            let request = self.export_request(row)?;
            let mut backoff = Backoff::default();
            loop {
                if !self.prepare(Path::Forward, call)? {
                    return Ok(());
                }
                let result = self
                    .await_rpc(self.source_runner(row).export_sealed(&row.source, &request))
                    .await;
                match self.owner_answer(Path::Forward, call, accepted(result))? {
                    Owner::Answer(package) => {
                        self.save(call, &package)?;
                        break;
                    }
                    Owner::Retry => {
                        if !self.owner_pause(call, backoff.next()).await? {
                            return Ok(());
                        }
                    }
                    Owner::Stop => return Ok(()),
                }
            }
        }
        self.advance(SwitchStep::Export, SwitchStep::Import)
    }

    fn export_request(&self, row: &HarnessSwitch) -> Result<SealedExportRequest, CoreStoreError> {
        Ok(SealedExportRequest {
            move_id: self.id.into(),
            request_key: self.request_key(row, SwitchCall::Export),
            through_mid: sealed_history(row)?.through.mid.clone(),
            reader: runner_module(&row.target_harness).into(),
        })
    }

    pub(super) async fn import_sealed(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        // The import runs on the new head's own route, which exists only once
        // the destination is staged.
        if !row.scope_staged && !self.stage_destination(row, SwitchStep::Import)? {
            return Ok(());
        }
        let call = SwitchCall::Import;
        if reply::<SealedImport>(row, call)?.is_none() {
            let request = self.import_request(row)?;
            let mut backoff = Backoff::default();
            loop {
                if !self.prepare(Path::Forward, call)? {
                    return Ok(());
                }
                let result = self
                    .await_rpc(self.destination_runner(row).import_sealed(&request))
                    .await;
                // Only a decoded refusal proves there is no chat to undo. Leave
                // unknown errors and malformed replies for replay during abort.
                let settled = matches!(result, Ok(Answer::Refused(_))).then_some(call);
                match self.owner_answer_with_settlement(
                    Path::Forward,
                    call,
                    accepted(result),
                    settled,
                )? {
                    Owner::Answer(import) => {
                        self.save(call, &import)?;
                        break;
                    }
                    Owner::Retry => {
                        if !self.owner_pause(call, backoff.next()).await? {
                            return Ok(());
                        }
                    }
                    Owner::Stop => return Ok(()),
                }
            }
        }
        self.advance(SwitchStep::Import, SwitchStep::Check)
    }

    fn import_request(&self, row: &HarnessSwitch) -> Result<SealedImportRequest, CoreStoreError> {
        let package =
            reply(row, SwitchCall::Export)?.ok_or_else(|| inconsistent("sealed export"))?;
        Ok(SealedImportRequest {
            move_id: self.id.into(),
            request_key: self.request_key(row, SwitchCall::Import),
            runner: runner_module(&row.target_harness).into(),
            to: Self::target(row),
            // Pinned before staging so a replay asks for the same session.
            session_name: destination_name(row)?.into(),
            package,
            parts: sealed_history(row)?.parts.clone(),
        })
    }

    pub(super) fn exceeds_first_request_limit(
        row: &HarnessSwitch,
        prompt_tokens: u64,
    ) -> Result<bool, CoreStoreError> {
        let limit: Option<InputLimit> = reply(row, SwitchCall::InputLimit)?;
        // The provider counts the carried prompt, but not the new runner's
        // system prompt and tools. Leave room for both in the same window.
        Ok(limit.and_then(|limit| limit.tokens).is_some_and(|limit| {
            u128::from(prompt_tokens) + u128::from(FIRST_REQUEST_OVERHEAD) > u128::from(limit)
        }))
    }

    pub(super) async fn retry_with_summary(
        &self,
        row: &HarnessSwitch,
    ) -> Result<(), CoreStoreError> {
        let call = SwitchCall::AbortDestination;
        if reply::<bool>(row, call)? != Some(true) {
            let (chat, request) = (destination_chat(row)?, self.move_call(row, call));
            let mut backoff = Backoff::default();
            loop {
                if !self.prepare(Path::Forward, call)? {
                    return Ok(());
                }
                let result = self
                    .await_rpc(self.destination_runner(row).abort_sealed(&chat, &request))
                    .await;
                match self.owner_answer(Path::Forward, call, accepted(result))? {
                    Owner::Answer(()) => {
                        self.save(call, &true)?;
                        break;
                    }
                    Owner::Retry => {
                        if !self.owner_pause(call, backoff.next()).await? {
                            return Ok(());
                        }
                    }
                    Owner::Stop => return Ok(()),
                }
            }
        }
        if self.store().retry_sealed_switch_with_summary(
            self.id,
            &hold::fresh_destination_name(),
            &crate::scenario::nonce().map_err(|error| CoreStoreError::new(format!("{error:?}")))?,
            self.now(),
        )? {
            self.forget_owner_calls();
        }
        Ok(())
    }

    /// The check of a chat that was imported without a move list. There is no
    /// memory to check then, unless the new session would have a compaction
    /// provider: it would start without anything it knew of this chat. `false`
    /// when the switch stopped or has to be looked at again.
    pub(super) async fn check_without_list(
        &self,
        row: &HarnessSwitch,
    ) -> Result<bool, CoreStoreError> {
        let staged = row
            .destination
            .as_ref()
            .ok_or_else(|| inconsistent("staged destination"))?;
        let call = SwitchCall::PlanCompaction;
        let mut backoff = Backoff::default();
        // The answer isn't saved. A driver that starts over asks again, because
        // the modules that decide it may have changed.
        while self.prepare(Path::Forward, call)? {
            let result = self
                .await_rpc(self.shared.start.plans_compaction(staged))
                .await;
            match self.owner_answer(Path::Forward, call, result)? {
                Owner::Answer(false) => return self.active(Path::Forward),
                Owner::Answer(true) => {
                    self.store().begin_app_runner_head_switch_check_abort(
                        self.id,
                        NO_LIST,
                        &no_list_detail(),
                        self.now(),
                    )?;
                    return Ok(false);
                }
                Owner::Retry => {
                    if !self.owner_pause(call, backoff.next()).await? {
                        break;
                    }
                }
                Owner::Stop => break,
            }
        }
        Ok(false)
    }

    /// The new session's plan names a compaction provider now, although it named
    /// none in the check. Nothing can be undone any more, so the switch waits
    /// for another try, which composes the plan anew.
    pub(super) fn stuck_without_list(&self) -> Result<(), CoreStoreError> {
        if self.store().mark_app_runner_head_switch_stuck_with_detail(
            self.id,
            SwitchStopCode::MoveFailed,
            MEMORY_JOINED,
            Some(&no_list_detail()),
            self.now(),
        )? {
            self.stopped_halfway();
        }
        Ok(())
    }

    /// Ask the source once to drop the package, so that it doesn't keep a second
    /// copy of the messages in use. The switch never depends on it: the source
    /// drops every package by itself after a day.
    async fn release_package(&self, row: &HarnessSwitch) {
        let Ok(Some(package)) = reply::<MovePackage>(row, SwitchCall::Export) else {
            return;
        };
        let released = self
            .source_runner(row)
            .release_package(&row.source, &package.package_id)
            .await;
        if released != Ok(Answer::Accepted(())) {
            tracing::warn!(
                switch_id = self.id,
                module = row.source.runner_module,
                package_id = package.package_id,
                ?released,
                "the old runner didn't drop the package of a finished move"
            );
        }
    }

    /// Close the old session, then finish. Until it is closed the inbox hold
    /// stays, as it does for the release of a copied chat's source.
    pub(super) async fn leave(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        let call = SwitchCall::Leave;
        let request = self.move_call(row, call);
        let mut left = reply::<bool>(row, call)? == Some(true);
        if !left {
            self.release_package(row).await;
        }
        let mut backoff = Backoff::default();
        loop {
            if left {
                if self
                    .store()
                    .finish_runner_head_switch(self.id, self.now())?
                {
                    crate::sealed_part_registration::changed();
                    return Ok(());
                }
            } else {
                match self
                    .post_rpc(call, self.source_runner(row).leave(&row.source, &request))
                    .await?
                {
                    Owner::Answer(Answer::Accepted(())) => {
                        self.save(call, &true)?;
                        left = true;
                        continue;
                    }
                    Owner::Answer(Answer::Refused(refusal)) => {
                        self.record_retry_refusal(row, call, &refusal)?;
                    }
                    Owner::Retry => {}
                    Owner::Stop => return Ok(()),
                }
            }
            if !self.post_pause(backoff.next()).await? {
                return Ok(());
            }
        }
    }

    pub(super) async fn abort_sealed(&self, row: &HarnessSwitch) -> Result<(), CoreStoreError> {
        // A lost reply can hide an applied call. Repeat each one until it is
        // answered, so that nothing is undone before it was done. After a
        // restore there is no such call in flight, and replay might create a
        // staged session the runner's backup never had.
        let restored = row.cancelled_by_restore();
        for call in [SwitchCall::Freeze, SwitchCall::FreezeAgain] {
            if restored || !unsettled(row, call) {
                continue;
            }
            let request = self.repeated_freeze_request(row, call)?;
            if !self
                .settle(
                    call,
                    || self.source_runner(row).freeze_sealed(&row.source, &request),
                    |answer| self.record_freeze(call, &answer),
                )
                .await?
            {
                return Ok(());
            }
        }
        if !restored && unsettled(row, SwitchCall::Export) {
            let request = self.export_request(row)?;
            let call = SwitchCall::Export;
            if !self
                .settle(
                    call,
                    || self.source_runner(row).export_sealed(&row.source, &request),
                    |package| self.save(call, &package),
                )
                .await?
            {
                return Ok(());
            }
        }
        if !restored && unsettled(row, SwitchCall::Import) {
            let request = self.import_request(row)?;
            let call = SwitchCall::Import;
            if !self
                .settle(
                    call,
                    || self.destination_runner(row).import_sealed(&request),
                    |import| self.save(call, &import),
                )
                .await?
            {
                return Ok(());
            }
        }

        let Some(row) = &self.row()? else {
            return Ok(());
        };
        let app = progress(row);
        // A refused import staged nothing, so there is nothing to undo. Don't ask:
        // a runner may refuse an abort for a session that it never had, and the
        // Fonso would stay paused although its old chat is untouched.
        let refused = app.call_replies.get(&SwitchCall::Import) == Some(&json!(false));
        if app.attempted_calls.contains(&SwitchCall::Import)
            && !refused
            && reply::<bool>(row, SwitchCall::AbortDestination)? != Some(true)
            && !app
                .call_replies
                .contains_key(&SwitchCall::ReleaseDestination)
        {
            let call = SwitchCall::AbortDestination;
            let request = self.move_call(row, call);
            let destination = destination_chat(row)?;
            let undone = if restored {
                self.undo(row, call, &destination, &request).await?
            } else {
                self.undo_destination(call, &destination, &request).await?
            };
            if !undone {
                return Ok(());
            }
        }
        // While the last answer was "still sealing" the chat was never frozen,
        // so there is nothing to thaw.
        if app.attempted_calls.contains(&SwitchCall::Freeze)
            && (restored
                || app.call_replies.get(&SwitchCall::Freeze)
                    != Some(&json!(FreezeReceipt::Sealing)))
            && reply::<bool>(row, SwitchCall::AbortSource)? != Some(true)
        {
            let call = SwitchCall::AbortSource;
            let request = self.move_call(row, call);
            if !self
                .undo(row, call, &Chat::from(&row.source), &request)
                .await?
            {
                return Ok(());
            }
        }
        if self.active(Path::Abort)? {
            self.store().abort_runner_head_switch(self.id, self.now())?;
        }
        Ok(())
    }

    /// Undo the import, once. The Fonso never lived in the new chat, so a runner
    /// that can't undo it must not keep the Fonso paused. The release of closed
    /// sessions then goes on trying in the background.
    async fn undo_destination(
        &self,
        call: SwitchCall,
        chat: &Chat,
        request: &SealedMoveCall,
    ) -> Result<bool, CoreStoreError> {
        if !self.prepare(Path::Abort, call)? {
            return Ok(false);
        }
        let answer = self
            .await_rpc(
                self.shared
                    .sealed_runner(&chat.runner)
                    .abort_sealed(chat, request),
            )
            .await;
        if let Ok(Answer::Accepted(())) = answer {
            self.save(call, &true)?;
        } else {
            self.leave_destination(chat, format!("{answer:?}"))?;
        }
        self.active(Path::Abort)
    }

    async fn undo(
        &self,
        row: &HarnessSwitch,
        call: SwitchCall,
        chat: &Chat,
        request: &SealedMoveCall,
    ) -> Result<bool, CoreStoreError> {
        self.confirm(row, call, || async {
            super::abort::cleaned_up(
                row,
                self.shared
                    .sealed_runner(&chat.runner)
                    .abort_sealed(chat, request)
                    .await,
            )
        })
        .await
    }

    /// Repeat a forward call during cleanup until it is answered. A refusal
    /// settles it too: a refused call changed nothing. An answer that this version
    /// doesn't understand leaves open what the call did, so the cleanup undoes it,
    /// but no such call is under way any more. The old chat must not stay frozen
    /// for it.
    async fn settle<T, F: Future<Output = CallResult<Answer<T, Refused>>>>(
        &self,
        call: SwitchCall,
        mut request: impl FnMut() -> F,
        save: impl Fn(T) -> Result<(), CoreStoreError>,
    ) -> Result<bool, CoreStoreError> {
        let mut backoff = Backoff::default();
        while self.prepare(Path::Abort, call)? {
            let result = self.await_rpc(request()).await;
            if let Err(
                failure @ (CallFailure::OwnerRefused { .. } | CallFailure::UnreadableReply),
            ) = &result
            {
                tracing::warn!(switch_id = self.id, call = call.as_str(), ?failure,
                    "a repeated call of a harness switch got an unknown answer; undoing the switch goes on");
                self.owner_recovered(call)?;
                return self.active(Path::Abort);
            }
            match self.owner_answer(Path::Abort, call, result)? {
                Owner::Answer(Answer::Accepted(answer)) => {
                    save(answer)?;
                    return self.active(Path::Abort);
                }
                Owner::Answer(Answer::Refused(_)) => {
                    self.save(call, &false)?;
                    return self.active(Path::Abort);
                }
                Owner::Retry => {}
                Owner::Stop => break,
            }
            if !self.pause(Path::Abort, backoff.next()).await? {
                break;
            }
        }
        Ok(false)
    }

    pub(super) fn sealed_move_request(row: &HarnessSwitch) -> Result<MoveRequest, CoreStoreError> {
        Ok(MoveRequest {
            switch_id: reply(row, SwitchCall::RetryMemoryId)?.unwrap_or_else(|| row.id.clone()),
            source: Chat::from(&row.source),
            destination: destination_chat(row)?,
            list: MoveListRef {
                served_by: ListOwner::Destination,
                list: sealed_import(row)?
                    .list
                    .ok_or_else(|| inconsistent("sealed move list"))?,
            },
        })
    }
}
