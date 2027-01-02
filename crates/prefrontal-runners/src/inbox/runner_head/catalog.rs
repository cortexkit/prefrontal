use super::*;
use crate::llm_runner_consumer::catalog_policy::{
    CatalogBlock, CatalogHint, CatalogHold, CatalogHoldKind, CatalogHoldState, CatalogSend,
    CatalogSurface,
};
use crate::llm_runner_consumer::LlmRunnerSendReply;
use prefrontal_core_store::inbox::head_catalog::{
    HeadCatalogChange, HeadCatalogDisposition, HeadCatalogHold, HeadCatalogKind,
    HeadCatalogPolicyRecord, HeadCatalogRefusal, HeadCatalogRefusalProof, HeadCatalogState,
    HeadRepeat, HEAD_CATALOG_SNAPSHOT_VERSION,
};
use prefrontal_core_store::inbox::{AttemptPhase, UNCONFIRMED_BOUND_MS};
use prefrontal_core_store::CoreStoreError;

const CODE: &str = "catalog_withdrawn";
/// How long a repeat that got no answer waits for the next one.
const LOST_REPEAT_RETRY_MS: i64 = 60_000;

enum RepeatTurn {
    Go,
    /// The last repeat was lost or refused for now, and it isn't time yet.
    Wait,
    /// The runner took the last repeat or refused it for good.
    Spent,
}

pub fn head_catalog_snapshot(row: &HeadCatalogHold) -> Option<CatalogHold> {
    if !row.snapshot_supported() {
        return None;
    }
    catalog_snapshot(&row.policy)
}

/// The policy state behind a stored hold of any surface.
pub fn catalog_snapshot(policy: &HeadCatalogPolicyRecord) -> Option<CatalogHold> {
    if !policy.supported() {
        return None;
    }
    serde_json::from_str(policy.snapshot.as_deref()?).ok()
}

pub fn head_catalog_record(hold: &CatalogHold) -> HeadCatalogPolicyRecord {
    HeadCatalogPolicyRecord {
        hold_id: hold.id.clone(),
        revision: i64::try_from(hold.revision()).unwrap_or(i64::MAX),
        state: match hold.state() {
            CatalogHoldState::Waiting => HeadCatalogState::Waiting,
            CatalogHoldState::Released => HeadCatalogState::Released,
            CatalogHoldState::Episode => HeadCatalogState::Episode,
        },
        blocked_send_id: Some(hold.block().send().send_id.clone()),
        blocked_run_id: hold.block().send().run_id.clone(),
        stopped_run_id: match hold.kind() {
            CatalogHoldKind::Input => None,
            CatalogHoldKind::Continuation { stopped_run_id } => Some(stopped_run_id.clone()),
        },
        snapshot_version: HEAD_CATALOG_SNAPSHOT_VERSION,
        snapshot: Some(serde_json::to_string(hold).expect("catalog hold is serializable")),
    }
}

impl RunnerHeadAdapter {
    pub fn with_head_catalog(mut self, policy: Option<Arc<CatalogPolicy>>) -> Self {
        self.catalog = policy;
        self
    }

    pub(super) fn receipt_now(&self) -> i64 {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(clock) = &self.receipt_clock {
            return clock.load(std::sync::atomic::Ordering::Relaxed);
        }
        crate::clock::now_ms()
    }

    /// Run one batch of due input checks. A successful commit, not the trust
    /// answer on its own, makes the released work visible to admission.
    pub async fn reconcile_catalog_input(
        &self,
        now: i64,
        hint: Option<CatalogHint>,
    ) -> Result<(Option<i64>, bool), CoreStoreError> {
        let Some(policy) = &self.catalog else {
            return Ok((None, false));
        };
        for row in self.store.inbox_head_catalog_holds()? {
            if row.kind != HeadCatalogKind::PendingInbox || !row.snapshot_supported() {
                continue;
            }
            if let Some(id) = row
                .claimed_attempt_id
                .as_ref()
                .or(row.triggering_attempt_id.as_ref())
            {
                if let Some(attempt) = self.store.inbox_attempt(id)? {
                    self.expire_catalog_request(&attempt, now)?;
                }
            }
        }
        let candidates = self
            .store
            .inbox_head_catalog_holds()?
            .into_iter()
            .filter_map(|row| {
                (row.kind == HeadCatalogKind::PendingInbox
                    && row.policy.state == HeadCatalogState::Waiting)
                    .then(|| head_catalog_snapshot(&row).map(|hold| (row, hold)))
                    .flatten()
            })
            .collect::<Vec<_>>();
        let holds = candidates.iter().map(|(_, hold)| hold).collect::<Vec<_>>();
        let mut released = false;
        if let Some(check) = policy.check_batch(&holds, hint).await {
            for (row, mut hold) in candidates {
                if policy.apply_check(&mut hold, &check, CatalogSurface::Head)
                    && self.store.inbox_head_catalog_apply_check(
                        &row,
                        &head_catalog_record(&hold),
                        None,
                        now,
                    )? == HeadCatalogChange::Applied
                    && hold.state() == CatalogHoldState::Released
                {
                    self.queue_state.mark_due(&row.scope.agent_id);
                    released = true;
                }
            }
        }
        let next = self
            .store
            .inbox_head_catalog_holds()?
            .iter()
            .filter(|row| row.kind == HeadCatalogKind::PendingInbox)
            .filter_map(head_catalog_snapshot)
            .filter_map(|hold| hold.next_check_at_ms())
            .filter(|due| *due > now)
            .min();
        Ok((next, released))
    }

    pub(super) fn expire_catalog_request(
        &self,
        attempt: &InboxAttempt,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        if self.catalog.is_none()
            || !attempt
                .wire_request
                .as_ref()
                .and_then(|value| value["expires_at_ms"].as_i64())
                .is_some_and(|expires| expires <= now)
        {
            return Ok(false);
        }
        self.store.inbox_head_catalog_expire_request(
            &attempt.attempt_id,
            &Self::queued_send_id(attempt),
            now,
        )
    }

    fn observed_send(&self, attempt: &InboxAttempt) -> Result<CatalogSend, CoreStoreError> {
        Ok(CatalogSend {
            session_id: attempt.address["session"]
                .as_str()
                .unwrap_or_default()
                .into(),
            send_id: Self::queued_send_id(attempt),
            submission_id: self
                .store
                .inbox_runner_head_submission(&attempt.attempt_id)?,
            run_id: attempt.runner_run_id.clone(),
        })
    }

    fn record_catalog_refusal(
        &self,
        attempt: &InboxAttempt,
        block: CatalogBlock,
        proof: HeadCatalogRefusalProof,
        repeat: bool,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let send = block.send().clone();
        let expected = self
            .store
            .inbox_head_catalog_bound_hold(&attempt.attempt_id, &send.send_id)?;
        let new_id = || format!("{}:catalog-input", attempt.attempt_id);
        let waiting = if let Some(row) = &expected {
            let Some(mut hold) = head_catalog_snapshot(row) else {
                return Ok(());
            };
            if row.policy.state == HeadCatalogState::Waiting
                && matches!(proof, HeadCatalogRefusalProof::Queued { .. })
            {
                // The original was spent while its repeat was held. Preserve
                // the scheduled trust check and backoff step.
                row.policy.clone()
            } else {
                if !hold.bind_release_send(send.clone()) || !hold.reblock(block, new_id(), now) {
                    return Ok(());
                }
                head_catalog_record(&hold)
            }
        } else {
            head_catalog_record(&CatalogHold::new(new_id(), block, now))
        };
        let result = self.store.inbox_head_catalog_refused(
            &attempt.attempt_id,
            &HeadCatalogRefusal {
                send_id: send.send_id,
                proof,
            },
            expected.as_ref(),
            &waiting,
            repeat,
            now,
        )?;
        if result == HeadCatalogChange::Applied {
            self.store.inbox_changed_for(&attempt.target);
        }
        Ok(())
    }

    pub(super) fn catalog_direct_error(
        &self,
        attempt: &InboxAttempt,
        error: &ErrorBody,
        actual_send_error: bool,
        repeat: bool,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        if final_unknown_send(error) {
            self.settle_final_unknown_send(attempt, &Self::queued_send_id(attempt), now)?;
            return Ok(true);
        }
        if matches!(
            error.code.as_str(),
            FOLDER_NOT_APPROVED | PROJECT_FOLDER_CHANGING
        ) {
            // No send ran. Leave the catalog continuation to the unsent receipt.
            return Ok(false);
        }
        let Some(policy) = &self.catalog else {
            return Ok(false);
        };
        if error.code != CODE || !actual_send_error || !policy.takes_holds() {
            if !repeat && !matches!(verdict(&Err(error.clone())), Verdict::Unknown(_)) {
                let Some(latest) = self.store.inbox_attempt(&attempt.attempt_id)? else {
                    return Ok(true);
                };
                let send = Self::queued_send_id(&latest);
                // This code here means that preparing the send failed, or that
                // no hold can be taken. Neither is a reason to end the turn.
                let for_now =
                    refused_for_now(error) || upgrade_transient(error) || error.code == CODE;
                if for_now && self.continues_stopped_turn(&latest.attempt_id, &send)? {
                    // The receipt of the ordinary refusal frees the hold again.
                    return Ok(false);
                }
                return self.catalog_terminal_refusal(&latest, &send, now);
            }
            return Ok(false);
        }
        let Some(latest) = self.store.inbox_attempt(&attempt.attempt_id)? else {
            return Ok(true);
        };
        let send = self.observed_send(&latest)?;
        if let Some(block) = policy.direct_session_send_error(&send, error) {
            self.record_catalog_refusal(&latest, block, HeadCatalogRefusalProof::Direct {
                error: json!({"code":error.code, "message":error.message, "detail":error.detail}),
            }, repeat, now)?;
        }
        Ok(true)
    }

    fn continues_stopped_turn(&self, id: &str, send: &str) -> Result<bool, CoreStoreError> {
        Ok(self
            .store
            .inbox_head_catalog_bound_hold(id, send)?
            .is_some_and(|hold| hold.kind == HeadCatalogKind::StoppedTurn))
    }

    pub(super) fn catalog_terminal_refusal(
        &self,
        attempt: &InboxAttempt,
        send: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        let Some(hold) = self
            .store
            .inbox_head_catalog_bound_hold(&attempt.attempt_id, send)?
        else {
            return Ok(false);
        };
        if hold.kind == HeadCatalogKind::StoppedTurn {
            self.store.inbox_head_catalog_dispose(
                &hold,
                send,
                &HeadCatalogDisposition::TerminalRefusal,
                now,
            )?;
            return Ok(true);
        }
        // For input, let the existing refusal path decide retirement, backoff
        // or notices after removing the resolved catalog gate.
        Ok(self.store.inbox_head_catalog_retire(&hold, now)? != HeadCatalogChange::Applied)
    }

    /// False leaves ordinary delivery handling alone. True means the catalog
    /// path took ownership or the reply could not be matched to the actual send.
    pub(super) fn catalog_reply(
        &self,
        attempt: &InboxAttempt,
        queried_send: &str,
        value: &Value,
        now: i64,
        final_probe: bool,
    ) -> Result<bool, CoreStoreError> {
        let id = &attempt.attempt_id;
        let expected = self.store.inbox_head_catalog_bound_hold(id, queried_send)?;
        let Some(policy) = &self.catalog else {
            return Ok(expected.is_some());
        };
        let Some(attempt) = self.store.inbox_attempt(id)? else {
            return Ok(true);
        };
        let unusable = || self.catalog_unusable_status(&attempt, queried_send, now, final_probe);
        let sent = self.observed_send(&attempt)?;
        let Ok(parsed) = serde_json::from_value::<LlmRunnerSendReply>(value.clone()) else {
            return unusable();
        };
        if sent.send_id != queried_send || !policy.status_matches(&sent, &sent, &parsed) {
            return unusable();
        }
        if value["state"] == "not_delivered" && value["reason"] == CODE {
            if !policy.takes_holds() {
                return match expected {
                    Some(row) if row.kind == HeadCatalogKind::PendingInbox => {
                        self.catalog_terminal_refusal(&attempt, queried_send, now)
                    }
                    // The receipt of the ordinary refusal frees a stopped turn's hold.
                    _ => Ok(false),
                };
            }
            if let Some(block) = policy.queued_refusal(&sent, &sent, &parsed) {
                self.record_catalog_refusal(
                    &attempt,
                    block,
                    HeadCatalogRefusalProof::Queued {
                        receipt: value.clone(),
                        submission_id: parsed.correlation.submission_id,
                        run_id: parsed.correlation.run_id,
                    },
                    false,
                    now,
                )?;
                return Ok(true);
            }
            return unusable();
        }
        let delivered = value["delivered"]["as"].as_str();
        let unknown = value["state"] == "unknown" || delivered == Some("unknown");
        if delivered == Some("turn")
            && parsed
                .correlation
                .delivered_ref
                .as_deref()
                .is_none_or(str::is_empty)
        {
            return unusable();
        }
        let accepted = matches!(delivered, Some("step" | "turn" | "pending"))
            || matches!(
                value["state"].as_str(),
                Some("active" | "paused" | "pending")
            );
        if accepted
            && !self.store.inbox_runner_head_record_admission(
                id,
                queried_send,
                parsed.correlation.submission_id.as_deref(),
                if delivered == Some("turn") {
                    parsed.correlation.delivered_ref.as_deref()
                } else {
                    parsed.correlation.run_id.as_deref()
                },
            )?
        {
            return unusable();
        }
        if let Some(row) = expected {
            if awaiting_delivery_receipt(value) {
                return Ok(true);
            }
            let Some(mut hold) = head_catalog_snapshot(&row) else {
                return unusable();
            };
            let disposition = match delivered {
                Some("turn") => {
                    let Some(run) = parsed.correlation.delivered_ref.clone() else {
                        return unusable();
                    };
                    let advanced = if hold.state() == CatalogHoldState::Waiting {
                        hold.record_delayed_original_turn(&sent, &parsed)
                    } else {
                        hold.bind_release_send(sent.clone())
                            && hold.record_delivered_turn(&sent, &parsed)
                    };
                    if !advanced {
                        return unusable();
                    }
                    // This attempt cannot have started before its dispatch.
                    // An episode already recorded then belongs to an older turn.
                    let superseded = if row.kind == HeadCatalogKind::PendingInbox {
                        self.store
                            .inbox_head_catalog_hold(&row.scope, HeadCatalogKind::StoppedTurn)?
                            .filter(|other| {
                                other.policy.state == HeadCatalogState::Episode
                                    && attempt
                                        .sending_at_ms
                                        .is_some_and(|at| other.updated_at_ms < at)
                            })
                            .map(Box::new)
                    } else {
                        None
                    };
                    HeadCatalogDisposition::DeliveredTurn {
                        run_id: run,
                        episode: head_catalog_record(&hold),
                        superseded,
                    }
                }
                Some("step") => HeadCatalogDisposition::DeliveredStep,
                _ if unknown => HeadCatalogDisposition::Unknown,
                _ if value["state"] == "not_delivered" => {
                    // Only the host refuses a message for good. After any other
                    // reason the stopped turn still needs its continuation.
                    if row.kind == HeadCatalogKind::StoppedTurn
                        && value["reason"] != cortexkit_role_llm_runner::send::REASON_HOST_REFUSED
                    {
                        return Ok(false);
                    }
                    return self.catalog_terminal_refusal(&attempt, queried_send, now);
                }
                _ => return unusable(),
            };
            if self
                .store
                .inbox_head_catalog_dispose(&row, queried_send, &disposition, now)?
                == HeadCatalogChange::Applied
            {
                self.store.inbox_changed_for(&attempt.target);
                if unknown && final_probe {
                    self.catalog_ambiguous(id, now, true)?;
                }
            } else if final_probe {
                return unusable();
            }
            return Ok(true);
        }
        if unknown {
            self.catalog_ambiguous(id, now, final_probe)?;
            return Ok(true);
        }
        if policy.observes_run_code(value["error"]["provider_code"].as_str())
            && !matches!(delivered, Some("step" | "turn"))
        {
            if final_probe {
                return unusable();
            }
            self.catalog_unreadable(&attempt, now)?;
            return Ok(true);
        }
        Ok(false)
    }

    /// An unusable status proves nothing. At the final check only, retire an
    /// ambiguous attempt and clear its released catalog hold without returning its items.
    pub(super) fn catalog_unusable_status(
        &self,
        attempt: &InboxAttempt,
        queried_send: &str,
        now: i64,
        final_probe: bool,
    ) -> Result<bool, CoreStoreError> {
        if !final_probe {
            return Ok(true);
        }
        let id = &attempt.attempt_id;
        let Some(latest) = self.store.inbox_attempt(id)? else {
            return Ok(true);
        };
        if Self::queued_send_id(&latest) != queried_send {
            return Ok(true);
        }
        if let Some(hold) = self.store.inbox_head_catalog_bound_hold(id, queried_send)? {
            if hold.policy.state != HeadCatalogState::Released {
                return Ok(true);
            }
            if self.store.inbox_head_catalog_dispose(
                &hold,
                queried_send,
                &HeadCatalogDisposition::Unknown,
                now,
            )? != HeadCatalogChange::Applied
            {
                return Ok(true);
            }
            self.store.inbox_changed_for(&attempt.target);
        }
        self.catalog_ambiguous(id, now, true)?;
        Ok(true)
    }

    pub(super) fn settle_final_unknown_send(
        &self,
        attempt: &InboxAttempt,
        send_id: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        let id = &attempt.attempt_id;
        if let Some(hold) = self.store.inbox_head_catalog_bound_hold(id, send_id)? {
            if self.store.inbox_head_catalog_dispose(
                &hold,
                send_id,
                &HeadCatalogDisposition::FinalUnknown,
                now,
            )? == HeadCatalogChange::Applied
            {
                return Ok(());
            }
        }
        self.store.inbox_final_unknown_send(id, now)
    }

    pub(super) fn catalog_unreadable(
        &self,
        attempt: &InboxAttempt,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        if attempt.phase == AttemptPhase::Sending
            && attempt
                .sending_at_ms
                .is_some_and(|at| now.saturating_sub(at) >= UNCONFIRMED_BOUND_MS)
            && self
                .store
                .inbox_head_catalog_bound_hold(&attempt.attempt_id, &Self::queued_send_id(attempt))?
                .is_none()
        {
            self.catalog_ambiguous(&attempt.attempt_id, now, false)?;
        }
        Ok(())
    }

    fn catalog_ambiguous(
        &self,
        id: &str,
        now: i64,
        final_probe: bool,
    ) -> Result<(), CoreStoreError> {
        if final_probe {
            self.store
                .inbox_apply_expired_runner_receipt(id, &ReceiptOutcome::Unknown, now)
        } else {
            self.store
                .inbox_returned_send_receipt(
                    id,
                    &ReceiptOutcome::Unknown,
                    now,
                    Some((
                        "queued_status_receipt",
                        "session.send_status:unrecognized_delivery",
                    )),
                )
                .map(|_| ())
        }
    }

    fn catalog_repeat_ambiguous(
        &self,
        hold: Option<&HeadCatalogHold>,
        id: &str,
        send: &str,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        if let Some(hold) = hold {
            self.store.inbox_head_catalog_dispose(
                hold,
                send,
                &HeadCatalogDisposition::Unknown,
                now,
            )?;
            Ok(())
        } else {
            self.catalog_ambiguous(id, now, false)
        }
    }

    pub(super) fn catalog_can_dispatch(
        &self,
        id: &str,
        send: &str,
        now: i64,
    ) -> Result<bool, CoreStoreError> {
        use prefrontal_core_store::inbox::head_catalog::HeadSendEligibility;
        let Some(policy) = &self.catalog else {
            return self.store.inbox_head_catalog_can_dispatch(id, false, now);
        };
        Ok(
            match self.store.inbox_head_send_eligibility(id, send, now)? {
                HeadSendEligibility::Blocked => false,
                HeadSendEligibility::Expired => {
                    self.store
                        .inbox_head_catalog_expire_request(id, send, now)?;
                    false
                }
                HeadSendEligibility::Ready(None) => true,
                HeadSendEligibility::Ready(Some(row)) => head_catalog_snapshot(&row)
                    .is_some_and(|hold| policy.can_dispatch(&hold, CatalogSurface::Head)),
            },
        )
    }

    /// Note the repeat that is about to go out, or say why it must not. Two
    /// tasks may check the same send at once, so the check and the note happen
    /// under one lock.
    fn begin_catalog_repeat(&self, id: &str, revision: Option<i64>, now: i64) -> RepeatTurn {
        let mut repeats = self.queue_state.catalog_repeats.lock().unwrap();
        if let Some(last) = repeats.get(id).filter(|last| last.revision == revision) {
            match last.retry_at_ms {
                None => return RepeatTurn::Spent,
                Some(at) if at > now => return RepeatTurn::Wait,
                Some(_) => {}
            }
        }
        repeats.insert(
            id.to_owned(),
            CatalogRepeat {
                revision,
                retry_at_ms: None,
            },
        );
        RepeatTurn::Go
    }

    fn retry_catalog_repeat(&self, id: &str, at_ms: i64) {
        let mut repeats = self.queue_state.catalog_repeats.lock().unwrap();
        if let Some(last) = repeats.get_mut(id) {
            last.retry_at_ms = Some(at_ms);
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn catalog_no_record_for_tests(
        &self,
        attempt: &InboxAttempt,
        now: i64,
    ) -> Result<(), CoreStoreError> {
        self.catalog_no_record(attempt, now, true).await
    }

    /// The runner has no record of this send. Repeat it once under the same send
    /// ID while that is safe, and again when the repeat was lost as well or the
    /// runner refuses it only for now. After an hour without a record, not counting holds, give it up.
    pub(super) async fn catalog_no_record(
        &self,
        attempt: &InboxAttempt,
        now: i64,
        may_repeat: bool,
    ) -> Result<(), CoreStoreError> {
        let id = &attempt.attempt_id;
        let Some(latest) = self.store.inbox_attempt(id)? else {
            return Ok(());
        };
        if let Some(head) = Self::head(&latest) {
            if self.store.fonso_wait(head)?.is_some() {
                return Ok(());
            }
        }
        let sent = self.observed_send(&latest)?;
        let expected = self
            .store
            .inbox_head_catalog_bound_hold(id, &sent.send_id)?;
        if self.catalog.is_none() || !may_repeat {
            return Ok(());
        }
        if expected
            .as_ref()
            .is_some_and(|row| row.policy.state != HeadCatalogState::Released)
        {
            return Ok(());
        }
        let age_ms = match self.store.inbox_head_catalog_repeat(id, now)? {
            None | Some(HeadRepeat::Asleep) => return Ok(()),
            Some(HeadRepeat::Held) => {
                self.store.inbox_report_progress(id, now)?;
                return Ok(());
            }
            // The session it was sent to answered that it never got the message.
            Some(HeadRepeat::SessionLeft) => {
                self.store.inbox_receipt(
                    id,
                    &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
                    now,
                )?;
                return Ok(());
            }
            Some(HeadRepeat::Free { age_ms }) => age_ms,
        };
        if expected.is_none() && age_ms >= UNCONFIRMED_BOUND_MS {
            self.catalog_ambiguous(id, now.saturating_sub(age_ms), false)?;
            return self.catalog_ambiguous(id, now, true);
        }
        if sent.run_id.is_some() || sent.submission_id.is_some() {
            return self.catalog_unreadable(&latest, now);
        }
        let Some(request) = recorded_wire(&latest) else {
            return self.catalog_repeat_ambiguous(expected.as_ref(), id, &sent.send_id, now);
        };
        let unexpired = request["expires_at_ms"]
            .as_i64()
            .is_none_or(|expires| expires > now);
        if !unexpired && self.expire_catalog_request(&latest, now)? {
            return Ok(());
        }
        if !unexpired
            || !self
                .store
                .inbox_runner_head_attempt_live(id, &sent.send_id, now)?
        {
            return self.catalog_repeat_ambiguous(expected.as_ref(), id, &sent.send_id, now);
        }
        if !self.catalog_can_dispatch(id, &sent.send_id, now)? {
            return Ok(());
        }
        let revision = expected.as_ref().map(|row| row.policy.revision);
        match self.begin_catalog_repeat(id, revision, now) {
            RepeatTurn::Go => {}
            RepeatTurn::Wait => return Ok(()),
            RepeatTurn::Spent => {
                return self.catalog_repeat_ambiguous(expected.as_ref(), id, &sent.send_id, now)
            }
        }
        let Some(head) = Self::head(&latest) else {
            return Ok(());
        };
        let mut catalog_send_error = false;
        let reply = self
            .sender
            .repeat_catalog_send(head, request, &mut catalog_send_error)
            .await;
        let now = self.receipt_now();
        match reply {
            Err(error) if error.code == prefrontal_core_store::fonso_admission::WAIT_CODE => {
                self.retry_catalog_repeat(id, now);
            }
            Err(error)
                if matches!(
                    error.code.as_str(),
                    FOLDER_NOT_APPROVED | PROJECT_FOLDER_CHANGING
                ) =>
            {
                self.record_unstarted_refusal(id, error, now)?;
            }
            Err(error) => {
                // Core can also decline the repeat itself, before it calls the runner.
                let declined = error.code == "runner_head_catalog_dispatch_deferred";
                if !self.catalog_direct_error(&latest, &error, catalog_send_error, true, now)?
                    && (declined || refused_for_now(&error) || error.code == CODE)
                {
                    // An account limit or a withdrawn catalog lasts longer than a
                    // restart. Don't count that wait as silence, and ask again when
                    // the account may be free, if the refusal says when.
                    let retry_at = if account_wait_code(&error.code) || error.code == CODE {
                        self.store.inbox_report_progress(id, now)?;
                        match refusal_error_return_cause(&error, now) {
                            ReturnCause::RetryAt { retry_at_ms } => retry_at_ms,
                            _ => now,
                        }
                    } else {
                        now
                    };
                    self.retry_catalog_repeat(id, retry_at);
                } else if matches!(verdict(&Err(error)), Verdict::Unknown(_)) {
                    self.retry_catalog_repeat(id, now.saturating_add(LOST_REPEAT_RETRY_MS));
                }
            }
            Ok(value) => {
                if !self.catalog_reply(&latest, &sent.send_id, &value, now, false)?
                    && matches!(delivery_receipt(&value), Some(ReceiptOutcome::Landed))
                {
                    self.store.inbox_returned_send_receipt(
                        id,
                        &ReceiptOutcome::Landed,
                        now,
                        None,
                    )?;
                }
            }
        }
        Ok(())
    }
}

fn recorded_wire(attempt: &InboxAttempt) -> Option<Value> {
    let mut request = attempt.wire_request.clone()?;
    if request["send_id"].as_str() != Some(attempt.send_id.as_str()) {
        return None;
    }
    if request["_core_media"].is_null() {
        return Some(request);
    }
    if let Some(reason) = request["_core_media"]["fallback_reason"].as_str() {
        let lines: Vec<String> =
            serde_json::from_value(request["_core_media"]["lines"].clone()).ok()?;
        request["prompt"] = json!(super::super::photos::without_photos(
            request["prompt"].as_str()?,
            &lines,
            reason
        ));
        request["send_id"] = json!(RunnerHeadAdapter::queued_send_id(attempt));
    } else {
        let count = request["_core_media"]["parts"].as_array()?.len();
        let parts = (0..count)
            .map(|i| {
                request["_core_media"]["uploads"][i.to_string()]
                    .as_str()
                    .map(ContentPart::upload)
            })
            .collect::<Option<Vec<_>>>()?;
        request["content"] = serde_json::to_value(parts).ok()?;
    }
    request.as_object_mut()?.remove("_core_media");
    Some(request)
}
