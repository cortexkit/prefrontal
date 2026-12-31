//! Consult drive.

use super::*;
use crate::campaign::default_branch::unnamed_integration_ref;
use prefrontal_core_store::MergeDriveWork;

#[path = "partial.rs"]
mod partial;
pub(super) use partial::partial_attempts;
#[path = "model_wait.rs"]
pub(super) mod model_wait;

const FRESH_SELECTION_WAIT: &str = "fresh_selection_wait";

pub(crate) fn fresh_selection_error(message: String) -> ManagerOpError {
    mark_fresh_selection_error(ManagerOpError::executor(message))
}

pub(crate) async fn first_phase_selection_error(
    ports: &dyn CampaignPorts,
    consult_id: &str,
    phase: ConsultPhase,
    message: String,
) -> ManagerOpError {
    let error = fresh_selection_error(message);
    // Classify and gather load only the current phase epoch, but an older
    // attempt still makes this a retry.
    if error.code == FRESH_SELECTION_WAIT {
        let store = Arc::clone(ports.store());
        let consult_id = consult_id.to_owned();
        let first = tokio::task::spawn_blocking(move || {
            store
                .consult_has_phase_attempt(&consult_id, phase.token())
                .is_ok_and(|attempted| !attempted)
        })
        .await
        .unwrap_or(false);
        if !first {
            return ManagerOpError::executor(error.message);
        }
    }
    error
}

pub(super) fn mark_fresh_selection_error(mut error: ManagerOpError) -> ManagerOpError {
    if prefrontal_base::routing_wait::timed_no_available_model(&error.message) {
        error.code = FRESH_SELECTION_WAIT;
    }
    error
}

fn drive_cap_cooldown_warning(consult_id: &str, consecutive_caps: u32) -> String {
    format!(
        "[{PREFRONTAL_MODULE_ID}] WARN: consult {consult_id} exceeded one drive pass iteration cap {consecutive_caps} consecutive times; cooling for {CONSULT_DRIVE_CAP_COOLDOWN_MS}ms"
    )
}

#[cfg(test)]
#[test]
fn drive_cap_warning_reports_the_applied_cooldown() {
    let consult = crate::consult::Consult::default();
    let now = 100;
    let mut count = 0;
    for _ in 0..CONSULT_DRIVE_CAP_COOLDOWN_AFTER_PASSES {
        count = consult.note_drive_cap("ct-1", now);
    }
    let warning = drive_cap_cooldown_warning("ct-1", count);
    let logged_ms: i64 = warning
        .split_once("; cooling for ")
        .unwrap()
        .1
        .strip_suffix("ms")
        .unwrap()
        .parse()
        .unwrap();
    assert!(consult.is_drive_cooled("ct-1", now + logged_ms - 1));
    assert!(!consult.is_drive_cooled("ct-1", now + logged_ms));
}

impl CampaignService {
    pub fn routing_preferences_changed(&self, ports: &dyn CampaignPorts, hint_at: i64) {
        match ports
            .store()
            .expedite_consult_selection_retries(hint_at, || ports.recovery_clock().now_ms())
        {
            Ok(0) => {}
            Ok(_) => ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait),
            Err(error) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: could not expedite consult selection retries: {error}"
            ),
        }
    }

    pub fn consult_is_drive_cooled(
        &self,
        ports: &dyn CampaignPorts,
        consult_id: &str,
        now: i64,
    ) -> bool {
        let retry_deferred = self.consult.has_drive_retry(consult_id) && {
            let phase_epoch = ports
                .store()
                .get_consult(consult_id)
                .ok()
                .flatten()
                .map(|consult| consult.phase_epoch);
            self.consult
                .drive_retry_deferred(consult_id, phase_epoch, now)
        };
        self.consult.is_drive_cooled(consult_id, now) || retry_deferred
    }

    pub fn clear_consult_drive_cap(&self, consult_id: &str) {
        self.consult.clear_drive_cap(consult_id);
    }

    pub fn note_consult_drive_cap(&self, consult_id: &str, now: i64) -> u32 {
        self.consult.note_drive_cap(consult_id, now)
    }

    /// Whether driving `before` left its durable row somewhere new, so the drive loop may
    /// look for work again. The loop re-picks the first due attempt of each pass; an attempt
    /// whose row is unchanged and still due would be picked again at once and driven the
    /// same way, up to the iteration cap. That is how a send whose acknowledgement could
    /// not be written was resent up to 32 times, and how a failed reschedule or cancel
    /// stamp re-probed or re-cancelled in a tight loop. A row that cannot be read is
    /// treated as unchanged: the next recovery pass drives it again on its own clock.
    pub fn consult_attempt_drive_moved(
        &self,
        ports: &dyn CampaignPorts,
        before: &LlmAttemptRecord,
    ) -> bool {
        match ports.store().get_llm_attempt_lean(&before.attempt_id) {
            Ok(Some(after)) if !attempt_drive_left_row_unchanged(before, &after) => true,
            Ok(None) => true,
            Ok(Some(_)) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: consult {} attempt {} is unchanged after its drive step; ending this drive pass instead of driving it again at once",
                    before.consult_id, before.attempt_id
                );
                false
            }
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: consult {} attempt {} could not be reread after its drive step ({error}); ending this drive pass",
                    before.consult_id, before.attempt_id
                );
                false
            }
        }
    }

    pub async fn consult_runtime_drive_consult(
        &self,
        ports: Arc<dyn CampaignPorts>,
        consult_id: &str,
    ) {
        #[cfg(any(test, feature = "test-support"))]
        if prefrontal_base::test_mode::active() {
            let stall = self
                .consult_drive_stall
                .lock()
                .expect("consult drive stall poisoned")
                .clone()
                .filter(|stall| stall.consult_id == consult_id);
            if let Some(stall) = stall {
                stall.entered.fetch_add(1, Ordering::SeqCst);
                stall.release.notified().await;
            }
        }
        let drive_started_at = ports.recovery_clock().now_ms();
        if self.consult_is_drive_cooled(ports.as_ref(), consult_id, drive_started_at) {
            return;
        }
        let capped = 'drive: {
            for _ in 0..CONSULT_DRIVE_ITERATION_CAP {
                let (consult, fire_ready, paused, routing_wait) =
                    match ports.store().consult_drive_preflight(consult_id) {
                        Ok(Some(inputs)) => inputs,
                        Ok(None) => break 'drive false,
                        Err(error) => {
                            report_unknown_consult_read("fire readiness", consult_id, &error);
                            break 'drive false;
                        }
                    };
                if !consult.phase.is_terminal()
                    && ManagerOpError::require_current_computer(ports.store()).is_err()
                {
                    break 'drive false;
                }
                // A committed admission may not have its frozen role/model choices
                // or draft yet.
                // Completion must precede any phase work, including after restart.
                if !fire_ready {
                    break 'drive false;
                }
                if consult.kind == ConsultKind::Spec {
                    if let Err(error) = ports
                        .store()
                        .withdraw_obsolete_spec_park_asks(consult_id, now_ms())
                    {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: spec park ask withdrawal failed for {consult_id}: {error}");
                        break 'drive false;
                    }
                }
                if consult.kind == ConsultKind::Spec && consult.phase == LifecyclePhase::Failed {
                    match ports.store().get_consult_snapshot(consult_id) {
                        Ok(Some(snapshot)) => {
                            let reason = snapshot
                                .consult
                                .terminal_reason
                                .as_deref()
                                .unwrap_or("spec terminal failure");
                            self.ensure_spec_failure_report(ports.as_ref(), &snapshot, reason)
                                .await;
                        }
                        Ok(None) => {}
                        Err(error) => eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: terminal spec snapshot failed for {consult_id}: {error}"
                        ),
                    }
                }
                if consult.phase.is_terminal() {
                    // A consult another path ended (a cancel, a supersession, a
                    // reaper) reaches no terminal write here, so evict its maps now.
                    self.consult.evict_terminal(consult_id);
                    if let Some(job) = self
                        .evidence_intake_jobs
                        .lock()
                        .expect("evidence jobs poisoned")
                        .remove(consult_id)
                    {
                        job.abort();
                    }
                    if consult.phase != LifecyclePhase::Superseded {
                        self.reclaim_consult_evidence_worktree(&consult).await;
                    }
                    break 'drive false;
                }
                if paused {
                    break 'drive false;
                }
                // Only a stored wait needs the durable clear after a pass that moves.
                // An unparseable value is cleared too, so a corrupt wait cannot
                // survive a successful pass. An unreadable preflight never drives.
                let routing_wait_stored = routing_wait.is_some();
                // A wait for an unreachable Routing whose time is up gets one more question, which
                // this pass asks. The time can run out while core is stopped.
                let mut outage_spent = false;
                if let Some(mut wait) = prefrontal_base::routing_wait::RoutingWait::from_error_json(
                    routing_wait.as_deref(),
                ) {
                    let now = ports.recovery_clock().now_ms();
                    let stored_wait = wait.clone();
                    self.persist_consult_routing_wait(
                        ports.as_ref(),
                        &consult,
                        Some(&stored_wait),
                        &mut wait,
                        now,
                        None,
                    );
                    let legacy_selection_due =
                        now >= wait.deadline && wait.is_legacy_review_selection();
                    let outage = wait.reason == prefrontal_base::routing_wait::ROUTING_OUTAGE;
                    outage_spent =
                        outage && self.work.awake.outage_clock(&wait, now) >= wait.deadline;
                    // Refire waits recheck promotion even at the deadline: the
                    // predecessor may have completed its answer since the last pass.
                    if now >= wait.deadline
                        && !legacy_selection_due
                        && !outage
                        && !wait
                            .reason
                            .starts_with("spec_refire_owner_answer_pending: ")
                    {
                        if let Ok(Some(snapshot)) = ports.store().get_consult_snapshot(consult_id) {
                            let reason = format!("{}: routing wait cap reached", wait.reason);
                            self.escalate_repeated_drive_failure(
                                ports.clone(),
                                consult_id,
                                &snapshot,
                                "routing_wait_exhausted",
                                &reason,
                            )
                            .await;
                        }
                        break 'drive false;
                    }
                    if now < wait.retry_at && !legacy_selection_due {
                        break 'drive false;
                    }
                }
                if consult.phase == LifecyclePhase::Classify {
                    match self.finish_pending_evidence(ports.clone(), &consult).await {
                        Ok(true) => continue,
                        Ok(false) => {}
                        Err(error) => {
                            let reason = format!(
                                "evidence_intake_refused: {}: {}",
                                error.code, error.message
                            );
                            if let Ok(Some(snapshot)) =
                                ports.store().get_consult_snapshot(consult_id)
                            {
                                self.escalate_repeated_drive_failure(
                                    ports.clone(),
                                    consult_id,
                                    &snapshot,
                                    "evidence_intake_refused",
                                    &reason,
                                )
                                .await;
                            }
                            break 'drive false;
                        }
                    }
                }
                if consult_has_legacy_empty_catalog_at_classify(&consult) {
                    match ports.store().get_consult_snapshot(consult_id) {
                        Ok(Some(snapshot)) => {
                            // Creation now rejects an empty catalog, so only a legacy row can
                            // reach CLASSIFY in this shape. Fail it before route.select can spend
                            // a transient-failure strike and burn the twenty-pass ladder.
                            self.escalate_repeated_drive_failure(
                                ports.clone(),
                                consult_id,
                                &snapshot,
                                "empty_available_models",
                                EMPTY_AVAILABLE_MODELS_REASON,
                            )
                            .await;
                        }
                        Ok(None) => {}
                        Err(error) => eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: empty-catalog terminal snapshot failed for {consult_id}: {error}"
                        ),
                    }
                    break 'drive false;
                }
                let snapshot_result = if matches!(
                    consult.phase,
                    // Fanout needs the previous round's deaths and consumed routes
                    // to replace members, not only this epoch's pending attempts.
                    LifecyclePhase::Fanout | LifecyclePhase::Merge | LifecyclePhase::Synthesize
                ) {
                    ports.store().get_consult_snapshot(consult_id)
                } else {
                    ports.store().get_consult_drive_snapshot(consult_id)
                };
                let snapshot = match snapshot_result {
                    Ok(Some(snapshot)) => snapshot,
                    Ok(None) => break 'drive false,
                    Err(error) => {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: consult snapshot failed for {consult_id}: {error}"
                        );
                        break 'drive false;
                    }
                };
                if let Err(error) =
                    self.backfill_legacy_spec_draft_snapshot(ports.as_ref(), &snapshot)
                {
                    let Some(expected_phase) = CampaignPhase::parse(snapshot.consult.phase.token())
                    else {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: legacy spec draft backfill failed for {consult_id}: {}",
                            error.message
                        );
                        break 'drive false;
                    };
                    let reason = format!("draft_drifted: {}", error.message);
                    match self
                        .fail_spec_consult(ports.as_ref(), &snapshot, expected_phase, &reason)
                        .await
                    {
                        Ok(_) => break 'drive true,
                        Err(cancel_error) => {
                            eprintln!(
                                "[{PREFRONTAL_MODULE_ID}] WARN: legacy spec draft terminalization failed for {consult_id}: {}",
                                cancel_error.message
                            );
                            break 'drive false;
                        }
                    }
                }
                // Cancellation is an independent arm for every live consult kind and phase.
                // Phase drivers may intentionally special-case prepared/sent attempts, but none
                // may hide a canceling row once its next action is due.
                if snapshot.consult.kind == ConsultKind::Spec
                    && self
                        .apply_spec_provider_wall_answers(ports.clone(), &snapshot, now_ms())
                        .await
                {
                    continue;
                }
                if let Some(canceling) = snapshot.attempts.iter().find(|attempt| {
                    LifecyclePhase::from(attempt.phase) == snapshot.consult.phase
                        && attempt.state == LlmAttemptState::Canceling
                        && attempt.next_action_at <= now_ms()
                }) {
                    self.drive_canceling_consult_attempt(ports.clone(), canceling, now_ms())
                        .await;
                    if !self.consult_attempt_drive_moved(ports.as_ref(), canceling) {
                        break 'drive false;
                    }
                    continue;
                }
                if !(matches!(snapshot.consult.kind, ConsultKind::Spec)
                    && matches!(
                        snapshot.consult.phase,
                        LifecyclePhase::Classify | LifecyclePhase::Clarify
                    ))
                {
                    if let Some(due) = snapshot.attempts.iter().find(|attempt| {
                        LifecyclePhase::from(attempt.phase) == snapshot.consult.phase
                            && matches!(
                                attempt.state,
                                LlmAttemptState::Prepared | LlmAttemptState::Sent
                            )
                            && attempt.next_action_at <= now_ms()
                    }) {
                        self.drive_due_consult_attempt(ports.clone(), due, now_ms())
                            .await;
                        if !self.consult_attempt_drive_moved(ports.as_ref(), due) {
                            break 'drive false;
                        }
                        continue;
                    }
                }
                // A fire replies before its pinned evidence checkout exists, because
                // `git worktree add` could hold the caller's reply past its deadline.
                // The checkout is created here, before the first classify attempt,
                // with the fire's frozen include bytes written into it. A checkout
                // that cannot be created ends the consult with a named reason, as the
                // fire itself refused when it still built the checkout.
                if snapshot.consult.phase == LifecyclePhase::Classify
                    && snapshot.attempts.is_empty()
                    && snapshot.consult.evidence_head_sha.is_some()
                {
                    // The fire stores the include evidence together with the row. Older
                    // versions stored it afterwards, and a stop in between left a
                    // consult whose bytes nobody will write any more, so end it here
                    // rather than review without the files its caller named.
                    let read =
                        match self.missing_include_evidence(ports.as_ref(), &snapshot.consult) {
                            Some(error) => Err(error),
                            None => self
                                .evidence_read_root(ports.as_ref(), &snapshot.consult)
                                .await
                                .map(|_| ()),
                        };
                    if let Err(error) = read {
                        let message = format!("{EVIDENCE_CHECKOUT_FAILED}: {}", error.message);
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: consult {consult_id} {message}");
                        self.escalate_repeated_drive_failure(
                            ports.clone(),
                            consult_id,
                            &snapshot,
                            EVIDENCE_CHECKOUT_FAILED,
                            &message,
                        )
                        .await;
                        break 'drive false;
                    }
                }
                let advanced = match (
                    snapshot.consult.kind,
                    snapshot.consult.role,
                    snapshot.consult.phase,
                ) {
                    (ConsultKind::Verdict, _, LifecyclePhase::Classify) => {
                        self.drive_consult_classify(ports.clone(), &snapshot).await
                    }
                    (ConsultKind::Verdict, ConsultRole::PartitionParent, LifecyclePhase::Plan) => {
                        self.drive_partition_parent_plan(ports.clone(), &snapshot)
                            .await
                    }
                    (
                        ConsultKind::Verdict,
                        ConsultRole::PartitionParent,
                        LifecyclePhase::AwaitChildren,
                    ) => {
                        self.drive_partition_parent_await_children(ports.clone(), &snapshot)
                            .await
                    }
                    (
                        ConsultKind::Verdict,
                        ConsultRole::PartitionParent,
                        LifecyclePhase::Synthesize,
                    ) => {
                        self.drive_partition_parent_synthesize(ports.clone(), &snapshot)
                            .await
                    }
                    (ConsultKind::Verdict, _, LifecyclePhase::Gather) => {
                        self.drive_consult_gather(ports.clone(), &snapshot).await
                    }
                    (ConsultKind::Verdict, _, LifecyclePhase::Fanout) => {
                        self.drive_consult_fanout(ports.clone(), &snapshot).await
                    }
                    (ConsultKind::Verdict, _, LifecyclePhase::Merge) => {
                        self.drive_consult_merge(ports.clone(), &snapshot).await
                    }
                    (ConsultKind::Verdict, _, LifecyclePhase::Synthesize) => {
                        self.drive_consult_synthesize(ports.clone(), &snapshot)
                            .await
                    }
                    (ConsultKind::Spec, _, LifecyclePhase::Classify) => {
                        self.drive_consult_classify(ports.clone(), &snapshot).await
                    }
                    (ConsultKind::Spec, _, LifecyclePhase::Gather) => {
                        self.drive_campaign_gather(ports.clone(), &snapshot).await
                    }
                    (
                        ConsultKind::Spec,
                        _,
                        LifecyclePhase::Clarify
                        | LifecyclePhase::SpecRoundsPending
                        | LifecyclePhase::Fanout
                        | LifecyclePhase::Merge
                        | LifecyclePhase::Synthesize
                        | LifecyclePhase::MintPending
                        | LifecyclePhase::Mint
                        | LifecyclePhase::Dispatch,
                    ) => {
                        self.spec
                            .drive(&OwnedCampaignCx::new(self, ports.clone()), &snapshot)
                            .await
                    }
                    (ConsultKind::Spec, _, LifecyclePhase::Close) => Ok(false),
                    (
                        _,
                        _,
                        LifecyclePhase::Done | LifecyclePhase::Failed | LifecyclePhase::Superseded,
                    ) => break 'drive false,
                    _ => Err(ManagerOpError::corrupt(format!(
                        "kind {:?} role {:?} cannot drive lifecycle phase {:?}",
                        snapshot.consult.kind, snapshot.consult.role, snapshot.consult.phase
                    ))),
                };
                match advanced {
                    Ok(true) => {
                        if routing_wait_stored {
                            let _ = ports.store().defer_consult_routing(consult_id, None, None);
                        }
                        self.consult.clear_drive_failure(consult_id);
                    }
                    Ok(false) => {
                        if routing_wait_stored {
                            let _ = ports.store().defer_consult_routing(consult_id, None, None);
                        }
                        self.consult.clear_drive_failure(consult_id);
                        break 'drive false;
                    }
                    Err(error) => {
                        if snapshot.consult.kind == ConsultKind::Spec
                            && error.code == seating::PINNED_SYNTHESIZER_REFUSED
                        {
                            if let Some(phase) =
                                CampaignPhase::parse(snapshot.consult.phase.token())
                            {
                                if let Err(error) = self
                                    .fail_spec_consult(
                                        ports.as_ref(),
                                        &snapshot,
                                        phase,
                                        &error.message,
                                    )
                                    .await
                                {
                                    eprintln!(
                                        "[{PREFRONTAL_MODULE_ID}] WARN: spec terminalization failed for {consult_id}: {}",
                                        error.message
                                    );
                                }
                            }
                            break 'drive false;
                        }
                        let now = ports.recovery_clock().now_ms();
                        if error.code
                            == prefrontal_base::catalog_consumer::CATALOG_ROLES_UNAVAILABLE
                        {
                            self.consult.defer_drive_retry(
                                consult_id,
                                snapshot.consult.phase_epoch,
                                now.saturating_add(5_000),
                            );
                            ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait);
                            break 'drive false;
                        }
                        // Mint has stored its wait for the registry or Git. The pass
                        // didn't fail, so it spends no strike.
                        if error.code == prefrontal_base::routing_wait::CITATIONS_UNCHECKED {
                            break 'drive false;
                        }
                        if error.code == chair_credit::CHAIR_REFUSAL_UNREPORTED {
                            // Routing answered the select, so an earlier wait for it is over.
                            if routing_wait_stored {
                                let _ = ports.store().defer_consult_routing(consult_id, None, None);
                            }
                            break 'drive false;
                        }
                        let error = match self
                            .defer_spec_refire_owner_answer(ports.clone(), &snapshot, &error, now)
                            .await
                        {
                            Ok(true) => break 'drive false,
                            Ok(false) => error,
                            Err(error) => error,
                        };
                        // A pinned account limit also waits when routing cannot
                        // name its reset; the pass is not a failed one.
                        // A pinned hold has no deadline, so a different wait that
                        // follows one starts its own budget, and a failure that
                        // follows one no longer reads as a hold.
                        let prior = ports
                            .store()
                            .consult_routing_wait(consult_id)
                            .ok()
                            .flatten()
                            .and_then(|raw| {
                                prefrontal_base::routing_wait::RoutingWait::from_error_json(Some(
                                    &raw,
                                ))
                            });
                        let prior = if prior.as_ref().is_some_and(|wait| {
                            wait.reason
                                .starts_with("spec_refire_owner_answer_pending: ")
                                || wait.reason == prefrontal_base::routing_wait::CITATIONS_UNCHECKED
                        }) {
                            let _ = ports.store().defer_consult_routing(consult_id, None, None);
                            None
                        } else {
                            prior
                        };
                        let probes = prior.as_ref().map_or(0, |wait| wait.refused_probes);
                        let mut pinned =
                            prefrontal_base::routing_wait::RoutingWait::pinned_route_after(
                                error.code,
                                &error.message,
                                now,
                                probes,
                            );
                        if let (Some(wait), Some(prior)) = (&mut pinned, &prior) {
                            if wait.is_pinned_account_wait() && prior.is_pinned_account_wait() {
                                if let (Some(hold), Some(previous)) =
                                    (&mut wait.pinned_route, &prior.pinned_route)
                                {
                                    if hold.route == previous.route {
                                        hold.started_at_ms = previous.started_at_ms;
                                        hold.owner_notified = previous.owner_notified;
                                    }
                                }
                            }
                        }
                        if pinned.is_none()
                            && prior
                                .as_ref()
                                .is_some_and(|wait| wait.pinned_route.is_some())
                        {
                            let _ = ports.store().defer_consult_routing(consult_id, None, None);
                        }
                        let prior = prior.filter(|wait| wait.pinned_route.is_none());
                        let outage =
                            prefrontal_base::routing_wait::is_routing_outage(&error.message);
                        let prior = prior.filter(|wait| {
                            if wait.review_hold.is_none()
                                && wait.reason == prefrontal_base::routing_wait::ROUTING_OUTAGE
                                && !outage
                            {
                                let _ = ports.store().defer_consult_routing(consult_id, None, None);
                                return false;
                            }
                            true
                        });
                        let clock = prefrontal_base::routing_wait::outage_since(&error.message)
                            .map_or(now, |since| self.work.awake.clock_since(since, now));
                        if let Some(mut wait) = pinned.or_else(|| {
                            if outage && outage_spent {
                                return None;
                            }
                            let mut wait =
                                prefrontal_base::routing_wait::RoutingWait::select_for_review(
                                    &error.message,
                                    clock,
                                    prior.as_ref(),
                                )?;
                            wait.retry_at += now - clock;
                            Some(wait)
                        }) {
                            if wait.pinned_route.is_some() {
                                eprintln!(
                                    "[{PREFRONTAL_MODULE_ID}] consult {consult_id} holds: {}",
                                    wait.message()
                                );
                            }
                            // Persist the first hold identity before enqueueing its notice.
                            // A crash between those writes must retry the same inbox key.
                            if wait.review_hold.is_some()
                                && prior.as_ref().is_none_or(|old| old.review_hold.is_none())
                                && self
                                    .write_consult_routing_wait(
                                        ports.as_ref(),
                                        &snapshot.consult,
                                        &wait,
                                        wait.retry_at,
                                        None,
                                        true,
                                    )
                                    .is_err()
                            {
                                ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait);
                                break 'drive false;
                            }
                            self.persist_consult_routing_wait_with_origin(
                                ports.as_ref(),
                                &snapshot.consult,
                                None,
                                &mut wait,
                                now,
                                outage.then_some(error.message.as_str()),
                                error.code == FRESH_SELECTION_WAIT && !outage,
                            );
                            ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait);
                            break 'drive false;
                        }
                        if prior
                            .as_ref()
                            .is_some_and(|wait| wait.review_hold.is_some())
                            && !outage
                        {
                            let _ = ports.store().defer_consult_routing(consult_id, None, None);
                        }
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: consult drive failed for {consult_id}: {}",
                            error.message
                        );
                        self.escalate_repeated_drive_failure(
                            ports.clone(),
                            consult_id,
                            &snapshot,
                            if outage {
                                "routing_wait_exhausted"
                            } else {
                                error.code
                            },
                            &error.message,
                        )
                        .await;
                        if !ports.store().get_consult(consult_id).is_ok_and(|consult| {
                            consult.is_none_or(|consult| consult.phase.is_terminal())
                        }) {
                            self.consult.defer_drive_retry(
                                consult_id,
                                snapshot.consult.phase_epoch,
                                ports.recovery_clock().now_ms().saturating_add(30_000),
                            );
                        }
                        break 'drive false;
                    }
                }
            }
            true
        };
        if !capped {
            self.clear_consult_drive_cap(consult_id);
            return;
        }
        let consecutive_caps =
            self.note_consult_drive_cap(consult_id, ports.recovery_clock().now_ms());
        if consecutive_caps >= CONSULT_DRIVE_CAP_COOLDOWN_AFTER_PASSES {
            eprintln!(
                "{}",
                drive_cap_cooldown_warning(consult_id, consecutive_caps)
            );
        } else {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: consult {consult_id} exceeded one drive pass iteration cap"
            );
        }
    }

    /// Notify through the same caller-session inbox family as a verdict's
    /// completion. The hold's start time keeps crash replays and rechecks on
    /// one durable key without silencing a later, separate hold.
    pub fn consult_pinned_account_wait_next_action(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        wait: &mut prefrontal_base::routing_wait::RoutingWait,
        now: i64,
    ) -> Result<i64, ManagerOpError> {
        use prefrontal_core_store::inbox::{
            CoreNoticeOutcome, CONSULT_COMPLETION, CONSULT_COMPLETION_TEMPLATE,
        };
        if !wait.is_pinned_account_wait() {
            return Ok(wait.retry_at);
        }
        let Some(hold) = &mut wait.pinned_route else {
            return Ok(wait.retry_at);
        };
        if hold.owner_notified {
            return Ok(wait.retry_at);
        }
        if hold.started_at_ms == 0 {
            hold.started_at_ms = now;
        }
        let notice_at = hold
            .started_at_ms
            .saturating_add(prefrontal_base::routing_wait::ACCOUNT_WAIT_RECHECK_MS);
        let far_reset = !wait.provider_gave_no_reset
            && hold.resets_at_ms.saturating_sub(now)
                >= prefrontal_base::routing_wait::ACCOUNT_WAIT_RECHECK_MS;
        if !far_reset && now < notice_at {
            return Ok(wait.retry_at.min(notice_at));
        }

        let id = &consult.consult_id;
        let effect_id = format!(
            "notify-consult-pinned-account-wait-{id}-{}",
            hold.started_at_ms
        );
        if !ports
            .store()
            .inbox_core_notice_recorded(CONSULT_COMPLETION, &effect_id)
            .map_err(ManagerOpError::store)?
        {
            let next = chrono::DateTime::from_timestamp_millis(wait.retry_at)
                .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
                .unwrap_or_else(|| wait.retry_at.to_string());
            let text = format!("Athena consult {id} is waiting for its pinned model {}: routing refused it ({}). Prefrontal asks routing again at {next} and every 15 minutes after that, and the consult continues by itself once the model is admitted. It never switches to another model, and the work done so far is kept. To stop waiting, cancel it with athena(action=\"cancel\", consult_id=\"{id}\").", hold.route, wait.reason);
            let payload = json!({
                "scope": ports.store().consult_notify_scope(id).map_err(ManagerOpError::store)?,
                "target_session_id": consult.caller_session,
                "consult_id": id,
                "reason": "waiting_for_account",
                "parts": [{"type": "text", "text": text}],
            });
            let notice = prefrontal_core_store::inbox::legacy_prompt_notice(
                CONSULT_COMPLETION, CONSULT_COMPLETION_TEMPLATE, effect_id.clone(),
                &payload.to_string(), format!("Athena consult {id} is waiting for its pinned model. Read athena(action=\"show\", consult_id=\"{id}\") for the details."),
                json!({"consult_id": id, "attempt": effect_id}),
            );
            match ports
                .store()
                .inbox_insert_consult_notice(
                    id,
                    consult.caller_session.as_deref().unwrap_or(""),
                    &notice,
                    now,
                )
                .map_err(ManagerOpError::store)?
            {
                CoreNoticeOutcome::Inserted { .. } => {}
                // The notice reached no head: none lives in the caller's session or
                // owns the consult, or the inbox refused the notice for its target.
                // A retry a minute later would meet the same answer, so try again
                // with the next admission check and leave the notice unacknowledged.
                CoreNoticeOutcome::Refused { code } => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: account wait notice for {id} was refused ({code}); trying again at the next admission check");
                    return Ok(wait.retry_at);
                }
                CoreNoticeOutcome::Unresolved { reason } => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: account wait notice for {id} has no head to reach ({reason}); trying again at the next admission check");
                    return Ok(wait.retry_at);
                }
            }
        }
        hold.owner_notified = true;
        Ok(wait.retry_at)
    }

    pub fn persist_consult_routing_wait(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        stored_wait: Option<&prefrontal_base::routing_wait::RoutingWait>,
        wait: &mut prefrontal_base::routing_wait::RoutingWait,
        now: i64,
        refusal: Option<&str>,
    ) {
        self.persist_consult_routing_wait_with_origin(
            ports,
            consult,
            stored_wait,
            wait,
            now,
            refusal,
            false,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn persist_consult_routing_wait_with_origin(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        stored_wait: Option<&prefrontal_base::routing_wait::RoutingWait>,
        wait: &mut prefrontal_base::routing_wait::RoutingWait,
        now: i64,
        refusal: Option<&str>,
        fresh_selection: bool,
    ) {
        wait.recheck_consult_account(now);
        let next_action = if wait.review_hold.is_some()
            && wait.reason != prefrontal_base::routing_wait::ROUTING_OUTAGE
        {
            self.review_model_wait_next_action(ports, consult, wait, now)
                .unwrap_or_else(|error| {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: account wait notice for {}: {}",
                        consult.consult_id, error.message
                    );
                    wait.retry_at.min(now.saturating_add(60_000))
                })
        } else if consult.kind == ConsultKind::Spec {
            match self.spec_pinned_account_wait_next_action(ports, consult, wait, now) {
                Ok(at) => at,
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: account wait notice for {}: {}",
                        consult.consult_id, error.message
                    );
                    // Retry notification delivery without retrying model admission.
                    wait.retry_at.min(now.saturating_add(60_000))
                }
            }
        } else {
            match self.consult_pinned_account_wait_next_action(ports, consult, wait, now) {
                Ok(at) => at,
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: account wait notice for {}: {}",
                        consult.consult_id, error.message
                    );
                    // A store failure: retry delivery without retrying model admission.
                    wait.retry_at.min(now.saturating_add(60_000))
                }
            }
        };
        // Polling a stored wait only writes when notice metadata changed,
        // such as initializing its start time or acknowledging the owner notice.
        // A due wait that advances is cleared by the drive loop instead.
        if stored_wait == Some(&*wait) && next_action == wait.retry_at {
            return;
        }
        let _ = self.write_consult_routing_wait(
            ports,
            consult,
            wait,
            next_action,
            refusal,
            fresh_selection,
        );
    }

    fn write_consult_routing_wait(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        wait: &prefrontal_base::routing_wait::RoutingWait,
        next_action: i64,
        refusal: Option<&str>,
        fresh_selection: bool,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        let mut evidence: Value =
            serde_json::from_str(&wait.error_json()).expect("routing wait is JSON");
        if let Some(refusal) = refusal {
            evidence["refusal"] = json!(refusal);
        }
        if let Some(hold) = &wait.pinned_route {
            let subject = if consult.kind == ConsultKind::Spec {
                "Spec campaign"
            } else {
                "Athena consult"
            };
            let next = chrono::DateTime::from_timestamp_millis(wait.retry_at)
                .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
                .unwrap_or_else(|| wait.retry_at.to_string());
            evidence["message"] = json!(format!("{subject} {} is waiting for its pinned model {} ({}). Prefrontal asks routing again at {next} and resumes by itself; it never switches to another model.", consult.consult_id, hold.route, wait.reason));
        } else if let Some(text) = model_wait::review_model_wait_text(consult, wait) {
            evidence["message"] = json!(text);
        }
        ports.store().defer_consult_routing_in_epoch(
            &consult.consult_id,
            consult.phase_epoch,
            Some(&evidence.to_string()),
            Some(next_action),
            || {
                ((fresh_selection
                    || (wait.review_hold.is_some()
                        && wait.reason != prefrontal_base::routing_wait::ROUTING_OUTAGE))
                    && wait.pinned_route.is_none())
                .then(|| ports.recovery_clock().now_ms())
            },
        )
    }

    /// Terminalize deterministic failures immediately, deterministic-shaped failures after
    /// two identical consecutive failures, and other failures at the consecutive-failure cap.
    pub async fn escalate_repeated_drive_failure(
        &self,
        ports: Arc<dyn CampaignPorts>,
        consult_id: &str,
        snapshot: &ConsultSnapshot,
        error_code: &str,
        error_message: &str,
    ) {
        const DRIVE_FAILURE_STRIKE_CAP: u32 = 20;
        // A stale concurrent successor write is bookkeeping, not a verdict failure. Once any
        // panel reply is durable, preserve it and let a later drive replay or repair the ladder.
        if snapshot.consult.phase == LifecyclePhase::Fanout
            && !snapshot.member_verdicts.is_empty()
            && error_message.contains("successor requires terminal predecessor")
        {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: consult {consult_id} parked with banked panel replies after successor refusal: {error_message}"
            );
            self.consult.clear_drive_failure(consult_id);
            return;
        }
        // An environment wait is not a verdict on the drive input: the module has no
        // live tool catalog yet (every core restart opens with none until the first
        // provider heartbeat), and the identical drive succeeds the moment it arrives.
        // Counting it would let the exact-repeat backstop terminalize every live
        // consult in the seconds after a deploy.
        if drive_failure_is_environment_wait(error_code, error_message) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: consult {consult_id} drive waits on the environment: {error_message}"
            );
            self.consult.clear_drive_failure(consult_id);
            return;
        }
        let failure_class =
            classify_drive_failure_for_kind(snapshot.consult.kind, error_code, error_message);
        let deterministic = failure_class == DriveFailureClass::Deterministic
            || error_code == "routing_wait_exhausted";
        let (strikes, repeated_identically) = if deterministic {
            (1, false)
        } else {
            self.consult.note_drive_failure(consult_id, error_message)
        };
        // Stable outage text is not evidence that the underlying failure is permanent.
        let repeated_identically =
            repeated_identically && failure_class == DriveFailureClass::DeterministicShape;
        if !deterministic && !repeated_identically && strikes < DRIVE_FAILURE_STRIKE_CAP {
            return;
        }
        let reason = if deterministic {
            error_message.to_owned()
        } else if repeated_identically {
            format!(
                "repeated_drive_failure after 2 consecutive identical failed drive passes: {error_message}"
            )
        } else {
            format!(
                "drive_failure_exhausted after {strikes} consecutive failed drive passes: {}",
                truncate_utf8_bytes(error_message, 500)
            )
        };
        // Spec consults live in campaign-vocabulary phases that terminalize_consult's
        // verdict-phase parse rejects ("verdict consult has campaign phase").
        // Route them through the spec cancel verb and wake the caller directly;
        // otherwise a wedged spec consult cannot even fail loudly.
        if snapshot.consult.kind == ConsultKind::Spec {
            let reason =
                prefrontal_base::routing_cooldown::terminal_select_request_refusal(&reason)
                    .map_or(reason, |refusal| refusal.message);
            let canceled = match CampaignPhase::parse(snapshot.consult.phase.token()) {
                Some(phase) => {
                    self.fail_spec_consult(ports.as_ref(), snapshot, phase, &reason)
                        .await
                }
                None => Err(ManagerOpError::corrupt("spec consult phase is unparseable")),
            };
            match canceled {
                Ok(MutationOutcome::Applied) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] spec consult {consult_id} terminalized: {reason}"
                    );
                }
                Ok(_) => {
                    // Lost CAS: the phase moved under us, which is progress; the strike
                    // count keeps accumulating if the loop resumes.
                }
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: spec drive-failure terminalization failed for {consult_id}: {}",
                        error.message
                    );
                }
            }
            return;
        }
        // terminalize_consult owes verdict callers a wake and writes the failure artifact; a
        // Lost CAS means the phase moved under us, which is progress, so the count restarts.
        match self
            .terminalize_consult(ports.clone(), snapshot, ConsultPhase::Failed, &reason, None)
            .await
        {
            Ok(_) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] consult {consult_id} terminalized: {reason}");
                self.consult.clear_drive_failure(consult_id);
            }
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: drive-failure terminalization failed for {consult_id}: {}",
                    error.message
                );
            }
        }
    }

    pub async fn consult_runtime_drive_consult_classify(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let attempts = phase_attempts(snapshot, ConsultPhase::Classify);
        let mechanical_spec = caller_requested_spec(&snapshot.consult) && attempts.is_empty();
        if mechanical_spec && snapshot.plan_view.is_none() {
            let plan = self.mechanical_spec_classification(ports.as_ref(), snapshot)?;
            let plan_json = serde_json::to_string(&plan)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
            let outcome = ports
                .store()
                .record_mechanical_classify_result(
                    &snapshot.consult.consult_id,
                    snapshot.consult.phase_epoch,
                    &plan_json,
                    now_ms(),
                )
                .map_err(ManagerOpError::store)?;
            return Ok(matches!(outcome, FenceOutcome::Applied(())));
        }
        let attempt = attempts.last().copied();
        if !mechanical_spec && attempt.is_none() {
            self.prepare_classify_attempt(ports.clone(), &snapshot.consult)
                .await?;
            return Ok(false);
        }
        let state = attempt
            .map(|attempt| attempt.state)
            .unwrap_or(LlmAttemptState::Replied);
        match state {
            LlmAttemptState::Replied => {
                let requested = requested_plan(snapshot)?;
                if requested.gather
                    || ConsultClass::parse_alias(&requested.class) == Some(ConsultClass::Audit)
                {
                    let included_paths = consult_dirty_check_covered_paths(&snapshot.consult)?;
                    match consult_uncovered_dirty_paths(
                        &snapshot.consult.repository_root(),
                        &included_paths,
                        snapshot.consult.evidence_ref.is_some(),
                    ) {
                        Ok(paths) if !paths.is_empty() => {
                            let reason = dirty_repository_refusal_reason(
                                &snapshot.consult.consult_id,
                                &snapshot.consult.caller_directory,
                                &paths,
                            );
                            self.terminalize_consult(
                                ports.clone(),
                                snapshot,
                                ConsultPhase::Failed,
                                &reason,
                                None,
                            )
                            .await?;
                            return Ok(true);
                        }
                        Ok(_) => {}
                        Err(error) => {
                            self.terminalize_consult(
                                ports.clone(),
                                snapshot,
                                ConsultPhase::Failed,
                                &format!("dirty_repository: {error}"),
                                None,
                            )
                            .await?;
                            return Ok(true);
                        }
                    }
                }
                self.pin_consult_evidence_head(ports.as_ref(), &snapshot.consult)?;
                if requested.route == ClassifiedRoute::Spec {
                    // draft_invalid terminals route through terminalize_consult so the
                    // caller receives the terminal wake: fail_consult alone terminalized
                    // silently, and a probe confirmed callers only discovered the death
                    // by polling.
                    let Some(spec) = requested.spec.as_ref() else {
                        self.terminalize_consult(
                            ports.clone(),
                            snapshot,
                            ConsultPhase::Failed,
                            "draft_invalid: classifier omitted the spec draft arm",
                            None,
                        )
                        .await?;
                        return Ok(true);
                    };
                    let Some(reference) =
                        draft_reference_from_prompt(&snapshot.consult.prompt_json)
                    else {
                        self.terminalize_consult(
                            ports.clone(),
                            snapshot,
                            ConsultPhase::Failed,
                            "draft_invalid: prompt is missing a draft: <path> reference",
                            None,
                        )
                        .await?;
                        return Ok(true);
                    };
                    let draft = match self.validated_spec_draft_snapshot(
                        ports.as_ref(),
                        &snapshot.consult.consult_id,
                        &snapshot.consult.caller_directory,
                        &reference,
                        None,
                        true,
                    ) {
                        Ok(draft) => draft,
                        Err(error) => {
                            self.terminalize_consult(
                                ports.clone(),
                                snapshot,
                                ConsultPhase::Failed,
                                &format!("draft_invalid: {}", error.message),
                                None,
                            )
                            .await?;
                            return Ok(true);
                        }
                    };
                    let (_, missing_recommended) =
                        missing_spec_draft_sections(draft.sections.keys());
                    let rigor_user_ceiling = snapshot
                        .consult
                        .effective_config_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<EffectiveAthenaConfig>(raw).ok())
                        .and_then(|config| config.rigor.map(|rigor| rigor.user_ceiling))
                        .unwrap_or_else(default_rigor_ceiling);
                    // Promotion receives the plan inside a classification result rather than in
                    // executable form. Qualify it, then add draft metadata to its executedPlan.
                    let qualified: Value =
                        serde_json::from_str(&qualify_executable_plan(snapshot)?)
                            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
                    let mut normalized =
                        qualified.get("executedPlan").cloned().ok_or_else(|| {
                            ManagerOpError::corrupt("qualified spec plan has no executedPlan")
                        })?;
                    normalized["spec"]["draft_path"] = json!(draft.path);
                    normalized["spec"]["draft_digest"] = json!(draft.digest);
                    normalized["spec"]["rigor_user_ceiling"] = json!(rigor_user_ceiling);
                    normalized["spec"]["validation_only"] = json!(draft.validation_only);
                    if !missing_recommended.is_empty() {
                        normalized["spec"]["recommended_sections_missing"] =
                            json!(missing_recommended);
                        normalized["spec"]["validation_notes"] =
                            json!([spec_recommended_sections_note(&missing_recommended)]);
                    }
                    // The draft can name no branch; the fire then recorded the default one.
                    let integration_ref = draft
                        .integration_ref
                        .clone()
                        .or_else(|| unnamed_integration_ref(&snapshot.consult.prompt_json));
                    if let Some(integration_ref) = &integration_ref {
                        normalized["spec"]["integration_ref"] = json!(integration_ref);
                    }
                    // Persist the author's deferral declaration on the plan so it
                    // can be correlated against outcomes later. Absent stays absent:
                    // "the author did not answer" and "the author answered no" are
                    // different facts, and collapsing them would poison exactly the
                    // correlation this field exists to measure.
                    if let Some(deferral) = &draft.deferral {
                        normalized["spec"]["deferral"] = json!(deferral);
                    }
                    let normalized_plan_json = normalized.to_string();
                    let spec_document_json =
                        serde_json::to_string(&spec_document_from_draft(&draft))
                            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
                    let refired_from = refired_from_from_prompt(&snapshot.consult.prompt_json);
                    let promotion_now = now_ms();
                    let supersession_correction = refired_from
                        .as_deref()
                        .map(|source_id| {
                            ports
                                .store()
                                .get_consult(source_id)
                                .map_err(ManagerOpError::store)?
                                .ok_or_else(|| {
                                    ManagerOpError::corrupt(format!(
                                        "spec refire source consult {source_id} disappeared"
                                    ))
                                })
                                .and_then(|source| {
                                    spec_supersession_correction_intent(
                                        ports.store(),
                                        &source,
                                        &snapshot.consult.consult_id,
                                        promotion_now,
                                    )
                                })
                        })
                        .transpose()?;
                    let outcome = ports.store().promote_classification_to_spec(
                        &PromoteSpecClassificationInput {
                            consult_id: snapshot.consult.consult_id.clone(),
                            expected_phase_epoch: snapshot.consult.phase_epoch,
                            route_reason: if mechanical_spec {
                                "mechanical_spec_intake".to_string()
                            } else {
                                "classifier_spec_draft".to_string()
                            },
                            draft_path: draft.path,
                            draft_digest: draft.digest,
                            spec_document_json,
                            complexity_estimate: spec.complexity_estimate.clone(),
                            rigor_assessed: spec.rigor_assessed.clone(),
                            rigor_user_ceiling,
                            normalized_plan_json,
                            integration_ref,
                            rounds_cap: draft.rounds_cap,
                            refired_from,
                            evidence_reused_from: evidence_reused_from_prompt(
                                &snapshot.consult.prompt_json,
                            ),
                            supersession_correction,
                            now: promotion_now,
                        },
                    )?;
                    if outcome == MutationOutcome::Applied {
                        self.adopt_refire_source_evidence(ports.as_ref(), &snapshot.consult)?;
                        self.record_promoted_spec_mint_only_fire(
                            ports.as_ref(),
                            &snapshot.consult,
                        )?;
                    }
                    return Ok(outcome == MutationOutcome::Applied);
                }
                let qualified = qualify_executable_plan(snapshot)?;
                let _ = ports
                    .store()
                    .record_executable_plan(
                        &snapshot.consult.consult_id,
                        snapshot.consult.phase_epoch,
                        &qualified,
                        now_ms(),
                    )
                    .map_err(|error| ManagerOpError::store(error))?;
                let qualified_snapshot = ports
                    .store()
                    .get_consult_snapshot(&snapshot.consult.consult_id)
                    .map_err(|error| ManagerOpError::store(error))?
                    .ok_or_else(|| ManagerOpError::corrupt("qualified consult disappeared"))?;
                if let Some(advanced) = self
                    .maybe_promote_partition_parent(ports.as_ref(), &qualified_snapshot)
                    .await?
                {
                    return Ok(advanced);
                }
                let executed = executed_plan(&qualified_snapshot)?;
                if !executed.gather {
                    return self
                        .select_and_enter_fanout(ports.clone(), &qualified_snapshot)
                        .await;
                }
                if let Some(advanced) = self
                    .preselect_panel_before_gather(ports.clone(), &qualified_snapshot)
                    .await?
                {
                    return Ok(advanced);
                }
                let result = ports
                    .store()
                    .transition_consult(
                        &qualified_snapshot.consult.consult_id,
                        ConsultPhase::Classify,
                        qualified_snapshot.consult.phase_epoch,
                        ConsultPhase::Gather,
                        -1,
                        now_ms(),
                    )
                    .map_err(|error| ManagerOpError::store(error))?;
                Ok(matches!(result, ConsultCasOutcome::Applied { .. }))
            }
            LlmAttemptState::Failed | LlmAttemptState::Dead => {
                let attempt = attempt.expect("failed classification has an LLM attempt");
                if attempt.attempt_n < 3
                    && self
                        .create_rerouted_sidekick_successor(ports.as_ref(), snapshot, attempt)
                        .await?
                        .is_some()
                {
                    return Ok(false);
                }
                if caller_requested_spec(&snapshot.consult) {
                    self.terminalize_consult(
                        ports.clone(),
                        snapshot,
                        ConsultPhase::Failed,
                        "spec_classify_unavailable",
                        None,
                    )
                    .await?;
                    return Ok(false);
                }
                let _ = ports
                    .store()
                    .apply_attempt_fallback(&attempt.attempt_id, now_ms())
                    .map_err(|error| ManagerOpError::store(error))?;
                let fallback_snapshot = ports
                    .store()
                    .get_consult_snapshot(&snapshot.consult.consult_id)
                    .map_err(|error| ManagerOpError::store(error))?
                    .ok_or_else(|| ManagerOpError::corrupt("fallback consult disappeared"))?;
                let qualified = qualify_executable_plan(&fallback_snapshot)?;
                let _ = ports
                    .store()
                    .record_executable_plan(
                        &fallback_snapshot.consult.consult_id,
                        fallback_snapshot.consult.phase_epoch,
                        &qualified,
                        now_ms(),
                    )
                    .map_err(|error| ManagerOpError::store(error))?;
                let qualified_snapshot = ports
                    .store()
                    .get_consult_snapshot(&snapshot.consult.consult_id)
                    .map_err(|error| ManagerOpError::store(error))?
                    .ok_or_else(|| ManagerOpError::corrupt("qualified fallback disappeared"))?;
                if let Some(advanced) = self
                    .maybe_promote_partition_parent(ports.as_ref(), &qualified_snapshot)
                    .await?
                {
                    return Ok(advanced);
                }
                let executed = executed_plan(&qualified_snapshot)?;
                if !executed.gather {
                    return self
                        .select_and_enter_fanout(ports.clone(), &qualified_snapshot)
                        .await;
                }
                if let Some(advanced) = self
                    .preselect_panel_before_gather(ports.clone(), &qualified_snapshot)
                    .await?
                {
                    return Ok(advanced);
                }
                let result = ports
                    .store()
                    .transition_consult(
                        &qualified_snapshot.consult.consult_id,
                        ConsultPhase::Classify,
                        qualified_snapshot.consult.phase_epoch,
                        ConsultPhase::Gather,
                        -1,
                        now_ms(),
                    )
                    .map_err(|error| ManagerOpError::store(error))?;
                Ok(matches!(result, ConsultCasOutcome::Applied { .. }))
            }
            _ => Ok(false),
        }
    }

    pub async fn consult_runtime_drive_consult_fanout(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let mut panel_rounds = ports
            .store()
            .list_panel_rounds(&snapshot.consult.consult_id)
            .map_err(ManagerOpError::store)?;
        let Some(seated_snapshot) = self
            .reconcile_member_seating(ports.as_ref(), snapshot, Some(&panel_rounds))
            .await?
        else {
            return Ok(false);
        };
        let seating_revised = seated_snapshot.panel_round != snapshot.panel_round;
        let snapshot = &seated_snapshot;
        let panel_round = snapshot
            .panel_round
            .as_ref()
            .ok_or_else(|| ManagerOpError::corrupt("fanout phase has no committed panel round"))?;
        // Seating may have revised the current round. Exclusions and seat
        // preparation must use the committed revision along with earlier rounds.
        if seating_revised {
            if let Some(row) = panel_rounds
                .iter_mut()
                .find(|row| row.round == panel_round.round)
            {
                row.clone_from(panel_round);
            }
        }
        let members: Vec<Option<PanelMember>> = serde_json::from_str(&panel_round.panel_json)
            .map_err(|error| ManagerOpError::corrupt(format!("panel row: {error}")))?;
        if members.iter().all(Option::is_none) {
            return Err(ManagerOpError::corrupt("panel row is empty"));
        }
        let attempts = phase_attempts(snapshot, ConsultPhase::Fanout)
            .into_iter()
            .filter(|attempt| attempt.round == snapshot.consult.round)
            .collect::<Vec<_>>();
        let executed = executed_plan(snapshot)?;
        let class = ConsultClass::parse_alias(&executed.class).unwrap_or(ConsultClass::Evaluate);
        let round_zero = panel_rounds.iter().find(|round| round.round == 0);
        let requested_panel_of_one = frozen_panel_of_one(snapshot, round_zero)?;
        let replacement_enabled =
            matches!(class, ConsultClass::Audit | ConsultClass::Diagnose) || requested_panel_of_one;
        let mut consumed_routes = consult_used_routes(snapshot, &panel_rounds);
        // Families of spares seated during this drive. Their attempts are not in
        // `attempts` yet, so the surviving-family scan below cannot see them.
        let mut replacement_families = BTreeSet::<String>::new();
        let mut canonical = Vec::<Option<&LlmAttemptRecord>>::with_capacity(members.len());
        let mut dropped = Vec::new();
        let mut replacement_waits = Vec::new();
        let mut waiting = false;

        let mut preparation = SeatPreparation::new(snapshot, &panel_rounds);
        let leaves = members
            .iter()
            .enumerate()
            .map(|(slot, member)| {
                member.as_ref()?;
                let attempts = attempts
                    .iter()
                    .copied()
                    .filter(|attempt| member_slot(&attempt.subject_key) == Some(slot))
                    .collect::<Vec<_>>();
                leaf_slot_attempt(&attempts)
            })
            .collect::<Vec<_>>();
        if self
            .recover_panel_spend(ports.clone(), &mut preparation, &members, &leaves)
            .await?
        {
            return Ok(false);
        }
        for (slot, member) in members.iter().enumerate() {
            let Some(member) = member.as_ref() else {
                canonical.push(None);
                continue;
            };
            let slot_attempts = attempts
                .iter()
                .copied()
                .filter(|attempt| member_slot(&attempt.subject_key) == Some(slot))
                .collect::<Vec<_>>();
            let Some(current) = leaf_slot_attempt(&slot_attempts) else {
                let submit_tool = self.panel_runner_supports_submit(member).await;
                self.prepare_member_attempt_in_visit(
                    ports.clone(),
                    &mut preparation,
                    slot,
                    member,
                    None,
                    1,
                    submit_tool,
                )
                .await?;
                waiting = true;
                canonical.push(None);
                continue;
            };
            match current.state {
                LlmAttemptState::Prepared | LlmAttemptState::Sent | LlmAttemptState::Canceling => {
                    waiting = true;
                    canonical.push(Some(current));
                }
                LlmAttemptState::Failed | LlmAttemptState::Dead | LlmAttemptState::Canceled => {
                    if super::spend_recovery::spending_declined(current) {
                        dropped.push((slot, current));
                        canonical.push(None);
                        continue;
                    }
                    if partial::owns_partial(current, &snapshot.member_verdicts) {
                        canonical.push(Some(current));
                        continue;
                    }
                    if crate::consult::query_items::attempt_error_code(current).as_deref() == Some(prefrontal_base::llm_runner_consumer::refusal_rule::SPENDING_PLACEMENT_CHANGED) {
                        dropped.push((slot, current));
                        canonical.push(None);
                        continue;
                    }
                    if let Some(refusal) = review_reseat::PreStartSeatRefusal::of(current) {
                        if self
                            .reseat_review_seat(
                                ports.clone(),
                                &mut preparation,
                                &members,
                                slot,
                                &slot_attempts,
                                current,
                                refusal,
                            )
                            .await?
                        {
                            return Ok(false);
                        }
                        dropped.push((slot, current));
                        canonical.push(None);
                        continue;
                    }
                    let leaf = current;
                    let mut recovered;
                    let current = if crate::consult::panel_seating::typed_output_ceiling(current) {
                        recovered = current.clone();
                        let mut error: Value =
                            serde_json::from_str(current.error_json.as_deref().unwrap_or("{}"))
                                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
                        if !error["recovery"].is_object() {
                            error["recovery"] = self
                                .output_exhaustion_recovery(ports.as_ref(), current)
                                .await;
                            recovered.error_json = Some(error.to_string());
                        }
                        &recovered
                    } else {
                        current
                    };
                    // Only an inserted successor is outstanding work. Account-limit
                    // refusals deliberately return no successor, so those seats must
                    // take the replacement-or-drop path instead of blocking the round.
                    let pause_exceeds_deadline = seating::account_seat_budget_spent(
                        current,
                        ports.recovery_clock().now_ms(),
                    );
                    if !pause_exceeds_deadline
                        && (current.state == LlmAttemptState::Failed
                            || (current.state == LlmAttemptState::Dead
                                && crate::consult::panel_seating::typed_output_ceiling(current)))
                        && (current.attempt_n < 2
                            || crate::consult::panel_seating::output_exhausted(current))
                        && output_exhaustion_allows_step_down(current)
                        && !crate::consult::panel_seating::permanent_member_failure(current)
                        && !prefrontal_base::worker_liveness::attempt_error_is_provider_refused(
                            current.error_json.as_deref(),
                        )
                    {
                        match self.create_consult_successor(
                            ports.as_ref(),
                            &snapshot.consult,
                            current,
                        ) {
                            Ok(Some(_)) => {
                                waiting = true;
                                canonical.push(None);
                                continue;
                            }
                            // An invalid carry block prevents this send, but the
                            // failed leaf's stored claims can still be recovered.
                            Err(error) if error.code == "seat_carry_block_mismatch" => {}
                            Ok(None) => {}
                            Err(error) => return Err(error),
                        }
                    }
                    let surviving_families = members
                        .iter()
                        .enumerate()
                        .filter(|(other_slot, member)| *other_slot != slot && member.is_some())
                        .filter_map(|(other_slot, member)| {
                            let other_attempts = attempts
                                .iter()
                                .copied()
                                .filter(|attempt| {
                                    member_slot(&attempt.subject_key) == Some(other_slot)
                                })
                                .collect::<Vec<_>>();
                            let leaf = leaf_slot_attempt(&other_attempts);
                            if leaf.is_some_and(|attempt| {
                                !partial::owns_partial(attempt, &snapshot.member_verdicts)
                                    && matches!(
                                        attempt.state,
                                        LlmAttemptState::Failed
                                            | LlmAttemptState::Dead
                                            | LlmAttemptState::Canceled
                                    )
                            }) {
                                return None;
                            }
                            leaf.and_then(|attempt| attempt.registry_context_json.as_deref())
                                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                                .and_then(|metadata| metadata.get("member").cloned())
                                .and_then(|value| serde_json::from_value::<PanelMember>(value).ok())
                                .and_then(|member| member.family)
                                .or_else(|| member.as_ref()?.family.clone())
                        })
                        .collect::<BTreeSet<_>>();
                    let seated_families = surviving_families
                        .union(&replacement_families)
                        .cloned()
                        .collect::<BTreeSet<_>>();
                    let replacement = if !consult_send_is_final_unknown(current)
                        && !crate::consult::panel_seating::host_refused(current)
                        && (replacement_enabled
                            || pause_exceeds_deadline
                            || seating::seat_needs_another_model(current))
                    {
                        self.replace_failed_seat(
                            snapshot,
                            slot,
                            current,
                            pause_exceeds_deadline,
                            preparation.panel_record_for_attempt(current, member, &members),
                            &consumed_routes,
                            &seated_families,
                        )
                        .await?
                    } else {
                        SeatReplacement::Drop
                    };
                    let spare = match replacement {
                        SeatReplacement::Replace(spare) => Some(*spare),
                        SeatReplacement::Wait(error) => {
                            replacement_waits.push(error);
                            None
                        }
                        SeatReplacement::Drop => None,
                    };
                    if let Some(mut spare) = spare {
                        consumed_routes.insert(spare.route_key.clone());
                        consumed_routes.extend(capacity_from_route_key(&spare.route_key));
                        replacement_families.extend(spare.family.clone());
                        spare.temperature = member.temperature;
                        let submit_tool = self.panel_runner_supports_submit(&spare).await;
                        self.prepare_member_attempt_in_visit(
                            ports.clone(),
                            &mut preparation,
                            slot,
                            &spare,
                            Some(&current.subject_key),
                            1,
                            submit_tool,
                        )
                        .await?;
                        waiting = true;
                        canonical.push(None);
                        continue;
                    }
                    dropped.push((slot, leaf));
                    canonical.push(None);
                }
                LlmAttemptState::Replied => canonical.push(Some(current)),
                LlmAttemptState::Superseded
                    if crate::consult::panel_seating::panelist_recomposition_failure(current)
                        .is_some() =>
                {
                    dropped.push((slot, current));
                    canonical.push(None);
                }
                LlmAttemptState::Superseded => {
                    waiting = true;
                    canonical.push(None);
                }
            }
        }
        if waiting {
            return Ok(false);
        }
        if !partial::record_dropped_partials(ports.as_ref(), panel_round, dropped, &mut canonical)?
        {
            return Ok(false);
        }

        let survivors = canonical.iter().flatten().copied().collect::<Vec<_>>();
        if survivors.is_empty() {
            seating::finish_reseat(Ok(None), replacement_waits)
                .map_err(ManagerOpError::executor)?;
            self.terminalize_consult(
                ports.clone(),
                snapshot,
                ConsultPhase::Failed,
                if requested_panel_of_one {
                    "member_died"
                } else {
                    "panel_exhausted"
                },
                None,
            )
            .await?;
            return Ok(false);
        }
        let verdict_records = ports
            .store()
            .list_verdicts_by_round_grouped_by_slot(
                &snapshot.consult.consult_id,
                snapshot.consult.round,
            )
            .map_err(|error| ManagerOpError::store(error))?
            .into_iter()
            .flat_map(|slot| slot.verdicts)
            .collect::<Vec<_>>();
        let survivor_subjects = survivors
            .iter()
            .map(|attempt| attempt.subject_key.as_str())
            .collect::<BTreeSet<_>>();
        let canonical_verdicts = verdict_records
            .iter()
            .filter(|verdict| survivor_subjects.contains(verdict.member_key.as_str()))
            .collect::<Vec<_>>();
        let statuses = canonical_verdicts
            .iter()
            .filter_map(|record| serde_json::from_str::<MemberVerdict>(&record.verdict_json).ok())
            .map(|verdict| verdict.verdict_status)
            .collect::<Vec<_>>();
        let decision = decide_round(class, snapshot.consult.round as u32, &statuses);
        match decision {
            RoundDecision::Synthesize | RoundDecision::RefuseFurtherMerge => {
                let result = ports
                    .store()
                    .transition_consult(
                        &snapshot.consult.consult_id,
                        ConsultPhase::Fanout,
                        snapshot.consult.phase_epoch,
                        ConsultPhase::Synthesize,
                        -1,
                        now_ms(),
                    )
                    .map_err(|error| ManagerOpError::store(error))?;
                Ok(matches!(result, ConsultCasOutcome::Applied { .. }))
            }
            RoundDecision::EnterMerge | RoundDecision::UnionRegatherThenForcedFinal => {
                let (lower_inputs, schema_rejections) =
                    validated_member_request_inputs(&canonical_verdicts);
                let scope: Value = serde_json::from_str(&snapshot.consult.resolved_scope_json)
                    .map_err(|error| ManagerOpError::corrupt(format!("resolved scope: {error}")))?;
                let mut lowering = lower_requests(
                    &lower_inputs,
                    &LoweringContext {
                        repository_root: snapshot.consult.repository_root(),
                        resolved_scope: scope
                            .get("root")
                            .and_then(Value::as_str)
                            .unwrap_or(&snapshot.consult.caller_directory)
                            .to_string(),
                    },
                );
                let carries = if snapshot.consult.round > 0 {
                    ports
                        .store()
                        .get_merge_round(&snapshot.consult.consult_id, snapshot.consult.round - 1)
                        .map_err(|error| ManagerOpError::store(error))?
                        .and_then(|round| serde_json::from_str::<Value>(&round.budget_json).ok())
                        .and_then(|budget| {
                            serde_json::from_value::<prefrontal_core::consult::ArbitrationResult>(
                                budget
                                    .get("arbitration")
                                    .cloned()
                                    .unwrap_or_else(|| budget.clone()),
                            )
                            .ok()
                        })
                        .map(|prior| prior.carries)
                        .unwrap_or_default()
                } else {
                    Vec::new()
                };
                let budget = if decision == RoundDecision::UnionRegatherThenForcedFinal {
                    16
                } else {
                    12
                };
                let prior_outcomes = self.follow_up_outcomes(ports.as_ref(), snapshot)?;
                let closed = if snapshot.consult.evidence_ref.is_some() {
                    crate::consult::follow_up_progress::close_repeated(
                        &mut lowering.requests,
                        &prior_outcomes,
                        snapshot.consult.round,
                    )
                } else {
                    Vec::new()
                };
                let arbitration = prefrontal_core::consult::requests::arbitrate_requests_at(
                    &lowering.requests,
                    &carries,
                    budget,
                    snapshot.consult.evidence_ref.is_some(),
                );
                if arbitration.granted.is_empty() && closed.is_empty() {
                    let result = ports
                        .store()
                        .transition_consult(
                            &snapshot.consult.consult_id,
                            ConsultPhase::Fanout,
                            snapshot.consult.phase_epoch,
                            ConsultPhase::Synthesize,
                            -1,
                            now_ms(),
                        )
                        .map_err(|error| ManagerOpError::store(error))?;
                    return Ok(matches!(result, ConsultCasOutcome::Applied { .. }));
                }
                let input = MergeRoundInput {
                    consult_id: snapshot.consult.consult_id.clone(),
                    round: snapshot.consult.round,
                    resolved_requests_json: serde_json::to_string(&arbitration.granted)
                        .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
                    budget_json: json!({
                        "arbitration": arbitration.clone(),
                        "rejections": lowering.rejections,
                        "schema_rejections": schema_rejections,
                        "closed_outcomes": closed,
                        "evidence_supply_exhausted": arbitration.granted.is_empty(),
                        "forced_final_next": decision == RoundDecision::UnionRegatherThenForcedFinal,
                    })
                    .to_string(),
                    requests: arbitration
                        .granted
                        .iter()
                        .map(|request| RequestExecutionInput {
                            request_key: request.key.clone(),
                            kind: if request.kind.is_interpretive_at(snapshot.consult.evidence_ref.is_some()) {
                                RequestKind::Interpretive
                            } else {
                                RequestKind::Deterministic
                            },
                        })
                        .collect(),
                };
                let entered = ports
                    .store()
                    .enter_merge(
                        ConsultPhase::Fanout,
                        snapshot.consult.phase_epoch,
                        &input,
                        now_ms(),
                    )
                    .map_err(|error| ManagerOpError::store(error))?;
                Ok(matches!(entered, ConsultCasOutcome::Applied { .. }))
            }
        }
    }

    pub async fn drive_consult_merge(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let merge_round = ports
            .store()
            .read_merge_drive(&snapshot.consult.consult_id, snapshot.consult.round)
            .map_err(|error| ManagerOpError::store(error))?
            .ok_or_else(|| ManagerOpError::corrupt("merge phase has no committed plan"))?;
        let resolved: Vec<ResolvedRequest> =
            serde_json::from_str(&merge_round.resolved_requests_json)
                .map_err(|error| ManagerOpError::corrupt(format!("merge requests: {error}")))?;
        // Each pass settles at most one pending request and returns; the next
        // drive pass picks up the next one.
        let budget_json = match merge_round.work {
            MergeDriveWork::Drained { budget_json } => budget_json,
            MergeDriveWork::Pending { key, kind } => {
                let request = resolved
                    .iter()
                    .find(|request| request.key == key)
                    .ok_or_else(|| {
                        ManagerOpError::corrupt("request execution has no resolved request")
                    })?;
                // Ref-bound search is a core git read, not an interpretive provider
                // request: a provider's index may belong to a different checkout.
                let execution_kind = if snapshot.consult.evidence_ref.is_some() {
                    RequestKind::Deterministic
                } else {
                    kind
                };
                match execution_kind {
                    RequestKind::Deterministic => {
                        let root = self
                            .evidence_read_root(ports.as_ref(), &snapshot.consult)
                            .await?;
                        let result = ports
                            .execute_deterministic_request(snapshot, request, &root)
                            .await;
                        match result {
                            Ok(drafts) => {
                                ports
                                    .store()
                                    .settle_deterministic_request(
                                        &snapshot.consult.consult_id,
                                        snapshot.consult.round,
                                        &request.key,
                                        &drafts,
                                        now_ms(),
                                    )
                                    .map_err(|error| ManagerOpError::store(error))?;
                            }
                            Err(error) => {
                                let code = if matches!(error, AftDirectError::Unavailable(_)) {
                                    "deterministic_execution_unavailable"
                                } else {
                                    "deterministic_execution_invalid_reply"
                                };
                                ports.store()
                                .fail_request_execution(
                                    &snapshot.consult.consult_id,
                                    snapshot.consult.round,
                                    &request.key,
                                    &json!({ "code": code, "outcome":crate::consult::follow_up_progress::refusal_detail(&request.kind,&error.to_string()), "detail": error.to_string() })
                                        .to_string(),
                                    now_ms(),
                                )
                                .map_err(|error| ManagerOpError::store(error))?;
                            }
                        }
                        return Ok(true);
                    }
                    RequestKind::Interpretive => {
                        // The round filter is load-bearing: a panel may re-request the same
                        // subject in a later merge round, and without it the current round's
                        // pending execution matches the PRIOR round's already-consumed replied
                        // attempt. That arm returns "advanced" while changing nothing, and the
                        // prepare arm that would mint this round's attempt becomes unreachable:
                        // each drive pass would spin to its iteration cap.
                        let existing = phase_attempts(snapshot, ConsultPhase::Merge)
                            .into_iter()
                            .filter(|attempt| {
                                attempt.subject_key == request.key
                                    && attempt.round == snapshot.consult.round
                            })
                            .last();
                        match existing.map(|attempt| attempt.state) {
                            None => {
                                self.prepare_merge_gather_attempt(ports.clone(), snapshot, request)
                                    .await?;
                                return Ok(false);
                            }
                            Some(LlmAttemptState::Failed | LlmAttemptState::Dead) => {
                                let attempt = existing.expect("matched terminal attempt");
                                if self
                                    .recover_single_consult_spend(
                                        ports.as_ref(),
                                        &snapshot.consult,
                                        attempt,
                                        || {
                                            crate::gather_evidence::runtime::gather_route_input(
                                                &snapshot.consult,
                                                None,
                                            )
                                        },
                                    )
                                    .await?
                                {
                                    return Ok(false);
                                }
                                if attempt.attempt_n < 3
                                    && self
                                        .create_rerouted_sidekick_successor(
                                            ports.as_ref(),
                                            snapshot,
                                            attempt,
                                        )
                                        .await?
                                        .is_some()
                                {
                                    return Ok(false);
                                }
                                ports
                                    .store()
                                    .fail_request_execution(
                                        &snapshot.consult.consult_id,
                                        snapshot.consult.round,
                                        &request.key,
                                        &json!({ "code": "interpretive_execution_failed" })
                                            .to_string(),
                                        now_ms(),
                                    )
                                    .map_err(|error| ManagerOpError::store(error))?;
                                return Ok(true);
                            }
                            Some(LlmAttemptState::Replied) => return Ok(true),
                            Some(_) => return Ok(false),
                        }
                    }
                }
            }
        };
        let budget: Value = serde_json::from_str(&budget_json).unwrap_or(Value::Null);
        if resolved.is_empty()
            && budget
                .get("evidence_supply_exhausted")
                .and_then(Value::as_bool)
                == Some(true)
        {
            let result = ports
                .store()
                .transition_consult(
                    &snapshot.consult.consult_id,
                    ConsultPhase::Merge,
                    snapshot.consult.phase_epoch,
                    ConsultPhase::Synthesize,
                    -1,
                    now_ms(),
                )
                .map_err(ManagerOpError::store)?;
            return Ok(matches!(result, ConsultCasOutcome::Applied { .. }));
        }
        self.enter_next_fanout(ports.as_ref(), snapshot)
    }

    pub fn enter_next_fanout(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        let rounds = ports
            .store()
            .list_panel_rounds(&snapshot.consult.consult_id)
            .map_err(|error| ManagerOpError::store(error))?;
        let frozen = rounds
            .first()
            .ok_or_else(|| ManagerOpError::corrupt("consult has no frozen panel decision"))?;
        let current = rounds
            .iter()
            .find(|round| round.round == snapshot.consult.round)
            .unwrap_or(frozen);
        let current_members: Vec<Option<PanelMember>> =
            serde_json::from_str(&current.panel_json)
                .map_err(|error| ManagerOpError::corrupt(format!("panel row: {error}")))?;
        let current_attempts = phase_attempts(snapshot, ConsultPhase::Fanout)
            .into_iter()
            .filter(|attempt| attempt.round == snapshot.consult.round)
            .collect::<Vec<_>>();
        let mut next_slots = Vec::with_capacity(current_members.len());
        for (slot, current_member) in current_members.iter().enumerate() {
            if current_member.is_none() {
                next_slots.push(None);
                continue;
            }
            let slot_attempts = current_attempts
                .iter()
                .copied()
                .filter(|attempt| member_slot(&attempt.subject_key) == Some(slot))
                .collect::<Vec<_>>();
            let member = leaf_slot_attempt(&slot_attempts)
                .filter(|attempt| attempt.state == LlmAttemptState::Replied)
                .and_then(|attempt| attempt.registry_context_json.as_deref())
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                .and_then(|metadata| metadata.get("member").cloned())
                .and_then(|member| serde_json::from_value::<PanelMember>(member).ok())
                .or_else(|| {
                    leaf_slot_attempt(&slot_attempts)
                        .filter(|attempt| {
                            crate::consult::panel_seating::permanent_member_failure(attempt)
                        })
                        .and(current_member.clone())
                });
            next_slots.push(member);
        }
        if next_slots.iter().all(Option::is_none) {
            return Err(ManagerOpError::corrupt(
                "merge has no surviving panel members",
            ));
        }
        let mut panel = PanelRoundInput {
            consult_id: snapshot.consult.consult_id.clone(),
            round: snapshot.consult.round + 1,
            panel_json: serde_json::to_string(&next_slots)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
            runner_up_json: frozen.runner_up_json.clone(),
            admission_snapshot_ref: frozen.admission_snapshot_ref.clone(),
            shortfall_json: current.shortfall_json.clone(),
            selection_meta_json: current.selection_meta_json.clone(),
        };
        crate::consult::panel_record::keep_in_round(&mut panel, &snapshot.attempts)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let entered = ports
            .store()
            .enter_fanout(
                ConsultPhase::Merge,
                snapshot.consult.phase_epoch,
                &panel,
                now_ms(),
            )
            .map_err(|error| ManagerOpError::store(error))?;
        Ok(matches!(entered, ConsultCasOutcome::Applied { .. }))
    }

    pub async fn consult_runtime_drive_consult_synthesize(
        &self,
        ports: Arc<dyn CampaignPorts>,
        snapshot: &ConsultSnapshot,
    ) -> Result<bool, ManagerOpError> {
        if snapshot.synthesis_result.is_some() {
            self.terminalize_consult(
                ports.clone(),
                snapshot,
                ConsultPhase::Done,
                "completed",
                None,
            )
            .await?;
            return Ok(false);
        }
        let synthesis_attempts = phase_attempts(snapshot, ConsultPhase::Synthesize);
        let latest_chair = synthesis_attempts.last().copied();
        // Preparing this epoch's aggregator attempt already validated the frozen panel and
        // recorded member decode failures. Fanout replies cannot change in Synthesize.
        if latest_chair.is_some_and(|attempt| {
            attempt.phase_epoch == snapshot.consult.phase_epoch
                && attempt.subject_key == "aggregator"
                && matches!(
                    attempt.state,
                    LlmAttemptState::Prepared | LlmAttemptState::Sent | LlmAttemptState::Canceling
                )
        }) {
            return Ok(false);
        }
        let panel_rounds = ports
            .store()
            .list_panel_rounds(&snapshot.consult.consult_id)
            .map_err(|error| ManagerOpError::store(error))?;
        let latest_panel = panel_rounds
            .last()
            .ok_or_else(|| ManagerOpError::corrupt("synthesis has no panel"))?;
        let round_zero = panel_rounds
            .iter()
            .find(|round| round.round == 0)
            .ok_or_else(|| ManagerOpError::corrupt("synthesis has no round-0 panel metadata"))?;
        let latest_slots: Vec<Option<PanelMember>> = serde_json::from_str(&latest_panel.panel_json)
            .map_err(|error| ManagerOpError::corrupt(format!("panel row: {error}")))?;
        let canonical_attempts =
            canonical_panel_attempts(&panel_rounds, &snapshot.attempts, &snapshot.member_verdicts)?;
        let canonical_attempt_ids = canonical_attempts
            .iter()
            .map(|(_, _, attempt)| attempt.attempt_id.as_str())
            .collect::<BTreeSet<_>>();
        let (verdict_records, verdicts, member_failures) = decoded_member_verdicts(
            snapshot
                .member_verdicts
                .iter()
                .filter(|record| canonical_attempt_ids.contains(record.attempt_id.as_str())),
        );
        self.record_member_decode_failures(ports.as_ref(), &member_failures)?;
        if verdicts.is_empty() {
            self.terminalize_consult(
                ports.clone(),
                snapshot,
                ConsultPhase::Failed,
                "member_died",
                None,
            )
            .await?;
            return Ok(false);
        }
        let latest_canonical_attempts = canonical_attempts
            .iter()
            .filter(|(round, _, attempt)| {
                *round == latest_panel.round
                    && verdict_records
                        .iter()
                        .any(|record| record.attempt_id == attempt.attempt_id)
            })
            .collect::<Vec<_>>();
        let records = ports
            .store()
            .list_consult_evidence(&snapshot.consult.consult_id, None)
            .map_err(|error| ManagerOpError::store(error))?;
        let evidence_status = evidence_statuses(&records);
        let processed = process_verdicts(&verdicts, &evidence_status);
        let rounds = panel_rounds
            .iter()
            .map(|panel| panel.round)
            .collect::<BTreeSet<_>>();
        let mut budget_rounds = Vec::new();
        let mut request_errors = Vec::new();
        let mut request_rejections = Vec::new();
        let mut follow_up_outcomes = Vec::new();
        let mut blind_seat_rounds = Vec::new();
        let follow_up_rounds = 0..=latest_panel.round.max(snapshot.consult.round);
        for round in rounds
            .iter()
            .copied()
            .chain(follow_up_rounds.clone())
            .collect::<BTreeSet<_>>()
        {
            let has_panel = rounds.contains(&round);
            let merge = ports
                .store()
                .get_merge_round(&snapshot.consult.consult_id, round)
                .map_err(ManagerOpError::store)?;
            let executions = if has_panel || merge.is_some() {
                ports
                    .store()
                    .list_request_executions(&snapshot.consult.consult_id, round)
                    .map_err(ManagerOpError::store)?
            } else {
                continue;
            };
            if has_panel {
                request_errors.extend(executions.iter().filter_map(|execution| {
                    let error = execution.error_json.as_ref()?;
                    Some(json!({
                        "round": round,
                        "requestKey": execution.request_key,
                        "error": serde_json::from_str::<Value>(error)
                            .unwrap_or_else(|_| Value::String(error.clone())),
                    }))
                }));
            }
            let Some(merge) = merge else { continue };
            let budget: Value = serde_json::from_str(&merge.budget_json).unwrap_or(Value::Null);
            if has_panel {
                if let Ok(arbitration) =
                    serde_json::from_value::<prefrontal_core::consult::ArbitrationResult>(
                        budget.get("arbitration").unwrap_or(&budget).clone(),
                    )
                {
                    budget_rounds.push(json!({ "round": round, "members": arbitration.members }));
                }
                request_rejections.push(json!({"round":round,"address":budget.get("rejections"),"schema":budget.get("schema_rejections")}));
            }
            let requests: Vec<ResolvedRequest> = if follow_up_rounds.contains(&round) {
                let requests =
                    serde_json::from_str::<Vec<ResolvedRequest>>(&merge.resolved_requests_json)
                        .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
                super::evidence::extend_round_follow_up_outcomes(
                    &mut follow_up_outcomes,
                    round,
                    &requests,
                    &executions,
                    &budget,
                    &records,
                )?;
                requests
            } else {
                serde_json::from_str(&merge.resolved_requests_json).unwrap_or_default()
            };
            if has_panel {
                blind_seat_rounds.push((round, requests, executions));
            }
        }
        crate::consult::follow_up_progress::reconcile_body_continuations(
            &mut follow_up_outcomes,
            &records,
        );
        let mut latest_outcomes = BTreeMap::new();
        for outcome in &follow_up_outcomes {
            latest_outcomes.insert(outcome.request.key.as_str(), outcome);
        }
        let residual_gaps: Vec<_> = latest_outcomes
            .into_values()
            .filter(|outcome| outcome.is_residual_gap())
            .collect();
        let blind_seats = blind_seats_from(&blind_seat_rounds, &verdict_records);
        let blind_members = blind_seats
            .iter()
            .map(|seat| seat.member.as_str())
            .collect::<BTreeSet<_>>();
        // Seats with no evidence cannot contribute agreement or breadth. A partial
        // refusal remains a request error, not a reason to discard a review.
        let sighted = sighted_verdicts(&processed, &blind_seats);
        let surviving_members = delivering_members(&verdict_records);
        let sighted_members = verdict_records
            .iter()
            .map(|record| record.member_key.as_str())
            .filter(|member| !blind_members.contains(member))
            .collect::<BTreeSet<_>>()
            .len();
        let panel_of_one = frozen_panel_of_one(snapshot, Some(round_zero))?;
        let executed = executed_plan(snapshot)?;
        let class = ConsultClass::parse_alias(&executed.class).unwrap_or(ConsultClass::Evaluate);
        let assessment = assess_synthesis(
            class,
            &sighted,
            snapshot.consult.gatherer_failed,
            sighted_members,
            panel_of_one,
        );
        let attempts = phase_attempts(snapshot, ConsultPhase::Fanout);
        let replacements = attempts
            .iter()
            .filter_map(|attempt| {
                let metadata = attempt
                    .registry_context_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())?;
                let replaced = metadata.get("replaces_subject")?.as_str()?;
                Some(json!({
                    "slot": metadata.get("slot").cloned().unwrap_or(Value::Null),
                    "from": replaced,
                    "to": attempt.subject_key,
                }))
            })
            .collect::<Vec<_>>();
        let output_ceiling_recovery = output_ceiling_execution_events(&snapshot.attempts);
        // A model that was only asked again after a short gap didn't die then.
        let asked_again = |attempt: &LlmAttemptRecord| {
            super::spend_recovery::was_refused(attempt)
                || review_reseat::ask_again_at(snapshot.attempts.iter(), attempt).is_some()
        };
        let mut deaths = attempts
            .iter()
            .filter(|attempt| !asked_again(attempt))
            .filter(|attempt| {
                matches!(attempt.state, LlmAttemptState::Failed | LlmAttemptState::Dead)
                    && !partial::owns_partial(attempt, &snapshot.member_verdicts)
                    && !attempts.iter().any(|successor| {
                        successor.round == attempt.round
                            && ((successor.subject_key == attempt.subject_key
                                && successor.attempt_n > attempt.attempt_n)
                                || (crate::consult::panel_seating::typed_output_ceiling(attempt)
                                    && successor.registry_context_json.as_deref()
                                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                                    .is_some_and(|meta| meta["replaces_subject"] == attempt.subject_key)))
                    })
            })
            .map(|attempt| {
                json!({ "slot": member_slot(&attempt.subject_key), "subject": attempt.subject_key })
            })
            .collect::<Vec<_>>();
        deaths.extend(member_failures.iter().map(|failure| {
            json!({
                "slot": failure["slot"], "subject": failure["subject"],
            })
        }));
        let mut execution_outcomes = attempts
            .iter()
            .filter(|attempt| !asked_again(attempt))
            .filter(|attempt| {
                matches!(
                    attempt.state,
                    LlmAttemptState::Failed | LlmAttemptState::Dead
                ) && !attempts.iter().any(|successor| {
                    successor.round == attempt.round
                        && successor.subject_key == attempt.subject_key
                        && successor.attempt_n > attempt.attempt_n
                })
            })
            .map(|attempt| {
                let error = attempt
                    .error_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .unwrap_or(Value::Null);
                let outer = error["code"].as_str();
                let detail = error["provider"]["provider_code"]
                    .as_str()
                    .or_else(|| error["provider_code"].as_str())
                    .or(outer)
                    .unwrap_or(attempt.state.token());
                let reason = if partial::owns_partial(attempt, &snapshot.member_verdicts) {
                    "partial"
                } else if detail == "provider_refused" {
                    "provider_refused"
                } else {
                    "member_died"
                };
                json!({"slot": member_slot(&attempt.subject_key), "subject": attempt.subject_key,
                "attemptId": attempt.attempt_id, "round": attempt.round,
                "reason": reason,
                "detail": detail, "outerCode": outer, "error": error})
            })
            .collect::<Vec<_>>();
        execution_outcomes.extend(member_failures);
        let verdict_refs = verdict_records
            .iter()
            .map(|record| record.attempt_id.clone())
            .collect::<Vec<_>>();
        let shortfall = round_zero
            .shortfall_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        let selection_meta = round_zero
            .selection_meta_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        let requested = requested_plan(snapshot)?;
        let panel_seating = panel_seating_from_snapshot_round(
            snapshot,
            Some(round_zero),
            Some(snapshot.member_verdicts.as_slice()),
        );
        let mut candidate_funnel = selection_meta
            .as_ref()
            .and_then(|meta| meta.get("funnel"))
            .or_else(|| shortfall.as_ref().and_then(|value| value.get("funnel")))
            .cloned();
        if let Some(funnel) = candidate_funnel.as_mut().and_then(Value::as_object_mut) {
            funnel.insert("surviving".into(), json!(surviving_members));
            funnel.insert(
                "replaced".into(),
                json!(replacements
                    .iter()
                    .filter_map(|replacement| replacement["slot"].as_u64())
                    .collect::<BTreeSet<_>>()
                    .len()),
            );
        }
        let plan_clamps = snapshot
            .plan_view
            .as_ref()
            .map(|view| json!(view.clamps()))
            .unwrap_or_else(|| json!([]));
        let evidence_label = if !executed.gather {
            "skipped-by-plan"
        } else if snapshot.consult.gatherer_failed {
            "degraded(gatherer_failed)"
        } else {
            "performed"
        };
        let header = json!({
            "rounds_executed": rounds,
            "per_member_budget": budget_rounds,
            "forced_final": verdicts.iter().any(|verdict| verdict.verdict_status == VerdictStatus::ForcedFinal),
            "sentinels": assessment.sentinels,
            "deaths": deaths,
            "executionOutcomes": execution_outcomes,
            "replacements": replacements,
            "outputCeilingRecovery": output_ceiling_recovery,
            "requestErrors": request_errors,
            "requestRejections": request_rejections,
            "followUpOutcomes": follow_up_outcomes,
            "evidenceSupplyGaps": residual_gaps,
            "requestSchemaRejections": validated_member_request_inputs(&snapshot.member_verdicts.iter().collect::<Vec<_>>()).1,
            "expansion": "not_implemented",
            "based_on_tokens": verdicts.iter().map(|verdict| verdict.based_on).collect::<Vec<BasedOnToken>>(),
            "panel_of_1": panel_of_one,
            "surviving_members": surviving_members,
            "initially_admitted": panel_seating.as_ref().and_then(|seating| seating.initially_admitted),
            "candidateFunnel": candidate_funnel,
            "requestedPlan": requested,
            "executedPlan": executed,
            "clamps": plan_clamps,
            "classifier_default_applied": snapshot
                .plan_view
                .as_ref()
                .is_some_and(|view| view.classifier_default_applied()),
            "evidence": evidence_label,
            "shortfall": shortfall,
            "panelSeating": panel_seating,
            "selectionMeta": selection_meta,
            "blindSeats": blind_seats,
        });
        let mechanical = json!({
            "header": header,
            "matrix": assessment.matrix,
            "sentinels": assessment.sentinels,
            "disagreement_ratio": assessment.disagreement_ratio,
            "verdict_refs": verdict_refs,
            "verdicts": verdicts,
        });
        if panel_of_one {
            let decision = panel_of_one_decision(
                processed.last(),
                true,
                attempts.iter().any(|attempt| {
                    attempt
                        .registry_context_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                        .and_then(|value| value.get("replaces_subject").cloned())
                        .is_some()
                }),
                snapshot.consult.gatherer_failed,
            );
            if let PanelOfOneDecision::Failed { .. } = decision {
                self.terminalize_consult(
                    ports.clone(),
                    snapshot,
                    ConsultPhase::Failed,
                    "member_died",
                    None,
                )
                .await?;
                return Ok(false);
            }
            let member_attempt_id = latest_canonical_attempts
                .first()
                .map(|(_, _, attempt)| attempt.attempt_id.as_str())
                .ok_or_else(|| ManagerOpError::corrupt("panel-of-1 has no live slot"))?;
            let member = verdict_records
                .iter()
                .find(|record| record.attempt_id == member_attempt_id)
                .copied()
                .ok_or_else(|| ManagerOpError::corrupt("panel-of-1 has no verdict row"))?;
            let mut result = mechanical;
            result["label"] = json!("panel_of_1");
            result["narrative"] = json!(processed
                .last()
                .map(|verdict| verdict.narrative.clone())
                .unwrap_or_default());
            ports
                .store()
                .record_passthrough_synthesis(
                    &snapshot.consult.consult_id,
                    snapshot.consult.phase_epoch,
                    &member.attempt_id,
                    &result.to_string(),
                    now_ms(),
                )
                .map_err(|error| ManagerOpError::store(error))?;
            return Ok(true);
        }

        // A chair refused for the account it ran on (no credit, say) reruns once
        // on the same model through another account routing picks. Any other
        // failure keeps the panel's mechanical verdict.
        let (attempt_n, reselected) = match latest_chair {
            None => (1, None),
            Some(attempt) => match attempt.state {
                LlmAttemptState::Failed | LlmAttemptState::Dead => {
                    if self
                        .recover_single_consult_spend(
                            ports.as_ref(),
                            &snapshot.consult,
                            attempt,
                            || {
                                super::chair_credit::synthesizer_route_input(
                                    &snapshot.consult,
                                    CompletionKind::FinalText,
                                    None,
                                    &[],
                                )
                            },
                        )
                        .await?
                    {
                        return Ok(false);
                    }
                    match self
                        .reselect_chair_after_account_refusal(
                            ports.as_ref(),
                            &snapshot.consult,
                            Some(round_zero),
                            &synthesis_attempts,
                            attempt,
                        )
                        .await?
                    {
                        Some(chair) => (attempt.attempt_n + 1, Some(chair)),
                        None => {
                            ports
                                .store()
                                .apply_attempt_fallback(&attempt.attempt_id, now_ms())
                                .map_err(|error| ManagerOpError::store(error))?;
                            return Ok(true);
                        }
                    }
                }
                LlmAttemptState::Replied => return Ok(true),
                _ => return Ok(false),
            },
        };
        let aggregator = latest_canonical_attempts
            .first()
            .and_then(|(_, slot, _)| latest_slots[*slot].as_ref())
            .ok_or_else(|| ManagerOpError::corrupt("synthesis panel has no live member"))?;
        let units = records
            .iter()
            .map(evidence_record_to_unit)
            .collect::<Result<Vec<_>, _>>()
            .map_err(ManagerOpError::corrupt)?;
        let prompt = synthesizer_consult_prompt(
            &snapshot.consult,
            &synthesis_package_header(
                &snapshot.consult,
                &units,
                Path::new(&snapshot.consult.repository_root()),
            ),
            &mechanical,
        );
        let prompt = match partition_review_paragraph(ports.store().as_ref(), &snapshot.consult)? {
            Some(part) => format!("{part}\n\n{prompt}"),
            None => prompt,
        };
        // A model the person pinned for the aggregator wins over the model it
        // would otherwise inherit from the first panel member, because the
        // aggregator writes the caller's verdict. When routing refuses the pin
        // permanently (unknown model, excluded, account without entitlement or
        // credit), keep the panel's mechanical verdict rather than
        // substituting another aggregator. A refusal that ends on its own,
        // such as a quota reset, waits for the same model instead. A chair
        // re-selected after its account was refused is already admitted.
        let admitted = match reselected {
            Some(chair) => Some(chair),
            None => match self
                .admit_synthesizer_pin(
                    &snapshot.consult,
                    Some(round_zero),
                    recovered_chair_pin(snapshot),
                )
                .await
            {
                Ok(admitted) => admitted,
                Err(error) if error.code == seating::PINNED_SYNTHESIZER_REFUSED => {
                    let mut result = mechanical;
                    result["mechanical"] = json!(true);
                    result["degraded"] = json!(true);
                    result["narrative"] = json!(error.message);
                    return ports
                        .store()
                        .bank_pin_refused_synthesis(
                            &snapshot.consult.consult_id,
                            snapshot.consult.phase_epoch,
                            &result.to_string(),
                            now_ms(),
                        )
                        .map(|outcome| matches!(outcome, FenceOutcome::Applied(())))
                        .map_err(ManagerOpError::store);
                }
                Err(error) => return Err(error),
            },
        };
        let pinned = admitted.as_ref();
        let (route_key, mut prompt_params) =
            synthesizer_pinned_route(pinned, &aggregator.route_key, &aggregator.prompt_params);
        if super::spend_recovery::cost(&snapshot.consult, ports.recovery_clock().now_ms()).is_none()
            && self
                .consult_spend_option(
                    seating::synthesizer_pinned_by_person(&snapshot.consult, Some(round_zero)),
                    &prompt_params,
                )
                .await
                .is_some()
        {
            prompt_params[super::spend_recovery::REFUSE_SPEND] = json!(true);
        }
        // An admitted pin is a routing decision of its own; the attempt
        // carries it so the attempt's outcome is reported against it.
        let registry_context = match admitted.as_ref() {
            Some(admitted) => {
                let mut context = mechanical;
                admitted.record_chair_reselection(&mut context);
                route_metadata_json(
                    Some(context.to_string()),
                    &route_key,
                    Some(admitted.capacity_key.as_str()),
                    Some(admitted.decision_id.as_str()),
                    admitted.decision_surface,
                    admitted.prompt_params["project_id"].as_str(),
                )
            }
            None => Some(mechanical.to_string()),
        };
        let (provider, model_id) = split_route_key(&route_key)?;
        let material = ports.resolve_role_material_for_dispatch(
            "athena.synthesizer",
            "athena",
            &provider,
            &model_id,
            prompt_params.get("variant").and_then(Value::as_str),
            &[],
            Path::new(&snapshot.consult.caller_directory),
            &format!("campaign:{}", snapshot.consult.consult_id),
            100,
            90,
        )?;
        self.prepare_consult_role_attempt(
            ports.clone(),
            &snapshot.consult,
            ConsultPhase::Synthesize,
            -1,
            "aggregator",
            attempt_n,
            &route_key,
            prompt_params,
            prompt,
            material,
            Value::Array(Vec::new()),
            aggregator.temperature,
            registry_context,
        )?;
        Ok(false)
    }

    pub fn record_member_decode_failures(
        &self,
        ports: &dyn CampaignPorts,
        failures: &[Value],
    ) -> Result<(), ManagerOpError> {
        for failure in failures {
            ports
                .store()
                .record_attempt_error(
                    failure["attemptId"]
                        .as_str()
                        .expect("member failure has an attempt"),
                    &failure["error"].to_string(),
                    now_ms(),
                )
                .map_err(ManagerOpError::store)?;
        }
        Ok(())
    }

    pub fn park_spec_decode_refusal(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) -> Result<bool, ManagerOpError> {
        let ask_id = format!("owner-loop-wall-{}-decode", attempt.attempt_id);
        if let Some(ask) = AskStore::get(ports.store().as_ref(), &ask_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        {
            let waits_for_decoder = crate::spec::runtime::spec_recovery_recorded_option(&ask)
                == Some("wait for a compatible reply decoder");
            let still_incompatible = || {
                let is_reasoning = attempt
                    .error_json
                    .as_deref()
                    .and_then(|error| serde_json::from_str::<Value>(error).ok())
                    .is_some_and(|error| {
                        error[crate::consult::harvest::REJECTED_TEXT_KIND_KEY] == "reasoning"
                    });
                attempt.rejected_text.as_deref().is_none_or(|text| {
                    self.consult_reply_content_refusal(
                        ports,
                        attempt,
                        ConsultKind::Spec,
                        text,
                        is_reasoning,
                    )
                    .is_some()
                })
            };
            return Ok((ask.answer.is_none() && ask.auto_proceeded_at.is_none())
                || (waits_for_decoder && still_incompatible()));
        }
        let error = attempt
            .error_json
            .as_deref()
            .unwrap_or("decode error unavailable");
        let question = format!(
            "SPEC! {} reply_decode_refusal\nCampaign {} is parked because seat {} refused every reply. Evidence: decode error {error}; rejected text retained on attempt {}. Options: refire with roster X; continue with the seats available; wait for a compatible reply decoder.",
            short_consult_id(&snapshot.consult.consult_id),
            snapshot.consult.consult_id,
            attempt.subject_key,
            attempt.attempt_id,
        );
        AskStore::record(
            ports.store().as_ref(),
            &RecordAskInput {
                request_id: Some(ask_id),
                recipient_kind: AskRecipientKind::ParentSession,
                asker_session_id: snapshot.consult.consult_id.clone(),
                task_id: Some(snapshot.consult.consult_id.clone()),
                parent_session_id: snapshot.consult.caller_session.clone(),
                owner_instance_id: Some("broca".to_string()),
                question,
                context: Some(
                    "A repeatedly invalid member reply removed a seated reviewer from the fold."
                        .to_string(),
                ),
                why_it_matters: Some(
                    "The owner must see the decoder evidence before choosing a smaller panel."
                        .to_string(),
                ),
                reversibility: Some(0.9),
                scope: Some("spec member reply decode wall".to_string()),
                material_damage: Some(false),
                refs: Some(vec![format!("campaign:{}", snapshot.consult.consult_id)]),
                default_decision: Some("wait for a compatible reply decoder".to_string()),
                silence_policy: Some(AskSilencePolicy {
                    mode: SilencePolicyMode::Block,
                    wait_until: None,
                    effective_autonomy: 0.0,
                }),
                options: Some(vec![
                    AskOption {
                        label: "refire with roster X".to_string(),
                        description: None,
                        tradeoff: None,
                        recommended: None,
                    },
                    AskOption {
                        label: "continue with the seats available".to_string(),
                        description: None,
                        tradeoff: None,
                        recommended: None,
                    },
                    AskOption {
                        label: "wait for a compatible reply decoder".to_string(),
                        description: None,
                        tradeoff: None,
                        recommended: Some(true),
                    },
                ]),
                answer_kind: Some(AskAnswerKind::Single),
                urgency: Some(AskUrgency::High),
                blocking: Some(true),
                asked_at: Some(now),
            },
        )
        .map_err(|error| ManagerOpError::store(error.to_string()))?;
        Ok(true)
    }

    pub fn park_spec_seating_shortfall(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        requested: usize,
        seated: usize,
        shortfall: Option<&Value>,
        now: i64,
    ) -> Result<bool, ManagerOpError> {
        if snapshot.consult.kind != ConsultKind::Spec || seated >= 2 || seated >= requested {
            return Ok(false);
        }
        let ask_id = prefrontal_core::campaign::SpecRefireParkAsk::SeatingShortfall
            .request_id(&snapshot.consult.consult_id);
        if let Some(ask) = AskStore::get(ports.store().as_ref(), &ask_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        {
            // Only an explicit "continue" runs round 0 on the seats already
            // selected. Any other answer (hold, wait, refire with another roster)
            // keeps the campaign parked: this drive cannot re-seat a parked
            // selection, so such an answer is acted on by a refire, and the
            // seating ask keeps the campaign refire-eligible meanwhile.
            return Ok(!crate::spec::panel_carry::answer_continues_without_seat(
                &ask,
            ));
        }
        let evidence = shortfall
            .and_then(|shortfall| panel_shortfall_text(Some(requested), Some(seated), shortfall))
            .unwrap_or_else(|| "no selector detail".to_string());
        let question = format!(
            "SPEC! {} seating_shortfall\nCampaign {} is parked because only {seated} of {requested} roster seats are live. Evidence: {evidence}. Options: continue with the seats available (round 0 runs on the {seated} seated); keep parked (any other answer, including hold or wait, leaves the campaign parked and does not retry seating). To seat a different roster or retry once the provider wall lifts, refire it: work(action=\"spec\", id=\"{}\").",
            short_consult_id(&snapshot.consult.consult_id),
            snapshot.consult.consult_id,
            snapshot.consult.consult_id,
        );
        AskStore::record(
            ports.store().as_ref(),
            &RecordAskInput {
                request_id: Some(ask_id),
                recipient_kind: AskRecipientKind::ParentSession,
                asker_session_id: snapshot.consult.consult_id.clone(),
                task_id: Some(snapshot.consult.consult_id.clone()),
                parent_session_id: snapshot.consult.caller_session.clone(),
                owner_instance_id: Some("broca".to_string()),
                question,
                context: Some("The selected panel is below the minimum live-seat floor.".to_string()),
                why_it_matters: Some("Continuing with one seat removes independent review and requires an explicit owner choice.".to_string()),
                reversibility: Some(0.9),
                scope: Some("spec panel seating wall".to_string()),
                material_damage: Some(false),
                refs: Some(vec![format!("campaign:{}", snapshot.consult.consult_id)]),
                default_decision: Some("keep parked".to_string()),
                silence_policy: Some(AskSilencePolicy {
                    mode: SilencePolicyMode::Block,
                    wait_until: None,
                    effective_autonomy: 0.0,
                }),
                options: Some(vec![
                    AskOption {
                        label: "continue with the seats available".to_string(),
                        description: Some(format!("Run round 0 on the {seated} seated member(s).")),
                        tradeoff: Some("Fewer independent reviewers than the roster asked for.".to_string()),
                        recommended: None,
                    },
                    AskOption {
                        label: "keep parked".to_string(),
                        description: Some("Leave the campaign parked; refire it to seat a new panel.".to_string()),
                        tradeoff: Some("Nothing runs until the owner refires the campaign.".to_string()),
                        recommended: Some(true),
                    },
                ]),
                answer_kind: Some(AskAnswerKind::Single),
                urgency: Some(AskUrgency::High),
                blocking: Some(true),
                asked_at: Some(now),
            },
        )
        .map_err(|error| ManagerOpError::store(error.to_string()))?;
        Ok(true)
    }

    pub async fn park_spec_provider_retry_after(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        provider_error: Option<&Value>,
        now: i64,
    ) -> bool {
        const MAX_PROVIDER_RETRY_AFTER_MS: i64 = 6 * 60 * 60 * 1_000;
        let retry_after_secs = provider_error.and_then(|error| {
            ["retry_after_secs", "retryAfterSecs", "retry_after"]
                .iter()
                .find_map(|key| error.get(key).and_then(Value::as_f64))
        });
        let Some(retry_after_secs) =
            retry_after_secs.filter(|value| value.is_finite() && *value > 0.0)
        else {
            return false;
        };
        let retry_after_ms = (retry_after_secs * 1_000.0) as i64;
        if retry_after_ms > MAX_PROVIDER_RETRY_AFTER_MS {
            return false;
        }
        let Ok(Some(consult)) = ports.store().get_consult(&attempt.consult_id) else {
            return false;
        };
        if consult.kind != ConsultKind::Spec {
            return false;
        }
        // The ruling application's own driver parks failures with the affected
        // rulings. The roster-seat provider-wall ask would mislabel this pass.
        if attempt.subject_key == SPEC_RULING_APPLICATION_SUBJECT {
            return false;
        }
        // The targeted gather between rounds is optional in the same way: a failure
        // carries its questions unanswered and the round proceeds.
        if attempt.subject_key == crate::spec::SPEC_EVIDENCE_REGATHER_SUBJECT {
            return false;
        }
        // A permanent refusal that still carries a date (a weekly cap, an ended
        // plan) means the route is dead until then, not that waiting will work:
        // a roster seat should fall to the ordinary ladder and be replaced. The
        // pinned synthesizer has no replacement, so it parks either way.
        let permanent = provider_error
            .and_then(|error| error.get("class"))
            .and_then(Value::as_str)
            .is_some_and(|class| class == "permanent");
        if permanent && attempt.phase != ConsultPhase::Merge {
            return false;
        }
        let ask_id = format!("owner-loop-wall-{}", attempt.attempt_id);
        if let Ok(Some(existing)) = AskStore::get(ports.store().as_ref(), &ask_id) {
            return self
                .drive_spec_provider_wall(ports, &consult, attempt, &existing, now)
                .await;
        }
        let Some((route_key, capacity_key)) = consult_route_identity(attempt) else {
            return false;
        };
        let until = now.saturating_add(retry_after_ms);
        let until_text = Utc
            .timestamp_millis_opt(until)
            .single()
            .map(|value| value.to_rfc3339())
            .unwrap_or_else(|| until.to_string());
        let (cause, action) = if attempt.phase == ConsultPhase::Merge {
            (
                "synthesizer provider_retry_after",
                provider_wall::SWITCH_PIN,
            )
        } else {
            (
                "roster seat provider_retry_after",
                provider_wall::CONTINUE_WITHOUT_SEAT,
            )
        };
        let provider_message = provider_error
            .and_then(
                prefrontal_base::llm_runner_consumer::provider_message::provider_message_from_error,
            )
            .unwrap_or_else(|| "unavailable".to_string());
        // Each leg offers only the choice that applies to it: a synthesizer can switch its pin,
        // a roster seat can be released for this round.
        let question = format!(
            "SPEC! {} provider_retry_after\nCampaign {} is parked for {cause}. Evidence: route {route_key}; account or capacity key {capacity_key}; wall until {until_text}; provider message: {provider_message}. Options: {action}; wait until {until_text}; refire with roster X.",
            short_consult_id(&attempt.consult_id),
            attempt.consult_id,
        );
        let recorded = AskStore::record(
            ports.store().as_ref(),
            &RecordAskInput {
                request_id: Some(ask_id),
                recipient_kind: AskRecipientKind::ParentSession,
                asker_session_id: attempt.consult_id.clone(),
                task_id: Some(attempt.consult_id.clone()),
                parent_session_id: consult.caller_session.clone(),
                owner_instance_id: Some("broca".to_string()),
                question,
                context: Some("A provider-dated environmental wall pauses this exact attempt without consuming a ladder strike.".to_string()),
                why_it_matters: Some("Waiting or changing routing is an owner decision; retrying before the dated wall would waste attempts.".to_string()),
                reversibility: Some(0.9),
                scope: Some(provider_wall::SCOPE.to_string()),
                material_damage: Some(false),
                refs: Some(vec![format!("campaign:{}", attempt.consult_id)]),
                default_decision: Some(format!("wait until {until_text}")),
                silence_policy: Some(AskSilencePolicy {
                    mode: SilencePolicyMode::VetoWindow,
                    wait_until: Some(until),
                    effective_autonomy: 0.0,
                }),
                options: Some(vec![
                    AskOption { label: action.to_string(), description: None, tradeoff: None, recommended: None },
                    AskOption { label: format!("wait until {until_text}"), description: None, tradeoff: None, recommended: Some(true) },
                    AskOption { label: "refire with roster X".to_string(), description: None, tradeoff: None, recommended: None },
                ]),
                answer_kind: Some(AskAnswerKind::Single),
                urgency: Some(AskUrgency::High),
                blocking: Some(true),
                asked_at: Some(now),
            },
        );
        if recorded.is_err() {
            return false;
        }
        // The wall delays the next send, not settlement of the run that already failed.
        // Keeping the retry prepared also gives recovery a durable wake-up at the wall's end.
        if attempt.state == LlmAttemptState::Failed {
            let result = self.create_same_strike_replacement(
                ports.as_ref(),
                &consult,
                attempt,
                "{}",
                now,
                Some(until),
            );
            if !result.is_ok_and(|replacement| replacement.is_some()) {
                return false;
            }
        } else {
            attempt_write_applied(
                &attempt.attempt_id,
                "refresh_llm_attempt",
                ports
                    .store()
                    .refresh_llm_attempt(&attempt.attempt_id, until, now),
            );
        }
        self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
        true
    }
}

/// The prose the caller actually wrote. Consult prompts store the full request
/// envelope (`{"campaignDeclared":..,"panelSpecOverride":..,"prompt":".."}`), but
/// the envelope fields are module-internal: declared campaigns skip LLM classify,
/// and a panel-spec override is applied module-side regardless of what the model
/// returns. Sending the raw envelope to models buries the request in JSON escaping
/// and internal field noise, which measurably hurts the small models the sidekick
/// seats run on. Falls back to the raw string for non-envelope prompts.
pub fn consult_request_prose(prompt_json: &str) -> String {
    serde_json::from_str::<Value>(prompt_json)
        .ok()
        .and_then(|envelope| {
            envelope
                .get("prompt")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .unwrap_or_else(|| prompt_json.to_string())
}

/// Caller context is request material, not a round instruction or repository
/// evidence. Keep it ahead of the question so later rounds can reuse the prefix.
pub fn caller_context_prompt(panel_context: Option<&str>, prompt: String) -> String {
    match panel_context.filter(|context| !context.trim().is_empty()) {
        Some(context) => format!(
            "Caller-supplied context\n{context}\n\nLabels and terms defined in this context are defined for the request even when they do not occur in repository files. Check claims about repository behavior against the evidence.\n\n{prompt}"
        ),
        None => prompt,
    }
}

pub fn synthesizer_consult_prompt(
    consult: &ConsultRecord,
    package_header: &str,
    mechanical: &Value,
) -> String {
    let assessment = format!(
        "EVIDENCE PACKAGE HEADER\n{package_header}\n\nMECHANICAL ASSESSMENT\n{}",
        render_mechanical_assessment(mechanical)
    );
    // Without caller context, send only the existing evidence header and assessment.
    // With context, include the question so its labels can be interpreted.
    if consult
        .panel_context
        .as_deref()
        .is_some_and(|context| !context.trim().is_empty())
    {
        caller_context_prompt(
            consult.panel_context.as_deref(),
            format!(
                "REQUEST\n{}\n\n{assessment}",
                consult_request_prose(&consult.prompt_json)
            ),
        )
    } else {
        assessment
    }
}

pub fn classify_consult_prompt(prompt_json: &str) -> String {
    format!(
        "Classify the request below per your instructions.\nRequest: {}",
        consult_request_prose(prompt_json)
    )
}

/// A request the member wrote outside the typed schema. It is recorded as a
/// rejection (surfaced in the next round's correction digest) rather than an
/// error: one improvised request must not wedge the whole consult in fanout,
/// which is exactly what a hard parse failure here did on the first live
/// need_more_context round.
pub fn member_request_inputs(
    verdicts: &[&prefrontal_core::consult::MemberVerdictRecord],
) -> (Vec<LowerRequestInput>, Vec<Value>) {
    let mut inputs = Vec::new();
    let mut rejections = Vec::new();
    for verdict in verdicts {
        let Ok(value) = serde_json::from_str::<Value>(&verdict.verdict_json) else {
            continue;
        };
        let Some(requests) = value.get("requests").and_then(Value::as_array) else {
            continue;
        };
        for (ordinal, raw) in requests.iter().enumerate() {
            match serde_json::from_value::<EvidenceRequest>(raw.clone()) {
                Ok(request) => inputs.push(LowerRequestInput {
                    member_id: verdict.member_key.clone(),
                    ordinal: ordinal as u32,
                    resolution: request_resolution(&request),
                    request,
                }),
                Err(error) => rejections.push(json!({
                    "member": verdict.member_key,
                    "ordinal": ordinal,
                    "reason": format!("request does not match the typed schema: {error}"),
                    "request": raw,
                })),
            }
        }
    }
    (inputs, rejections)
}

pub fn validated_member_request_inputs(
    verdicts: &[&prefrontal_core::consult::MemberVerdictRecord],
) -> (Vec<LowerRequestInput>, Vec<Value>) {
    let (inputs, mut rejections) = member_request_inputs(verdicts);
    let mut valid_inputs = Vec::new();
    for mut input in inputs {
        match strict_request_resolution(&input.request) {
            Ok(resolution) => {
                input.resolution = resolution;
                valid_inputs.push(input);
            }
            Err(reason) => rejections.push(json!({
                "member": input.member_id,
                "ordinal": input.ordinal,
                "reason": reason,
                "request": input.request,
            })),
        }
    }
    for verdict in verdicts {
        let Ok(value) = serde_json::from_str::<Value>(&verdict.verdict_json) else {
            continue;
        };
        if value.get("verdict_status").and_then(Value::as_str) != Some("need_more_context") {
            continue;
        }
        let container_valid = value
            .get("requests")
            .and_then(Value::as_array)
            .is_some_and(|requests| !requests.is_empty());
        if !container_valid {
            rejections.push(json!({
                "member": verdict.member_key,
                "reason": "need_more_context requires a non-empty requests array",
                "requests": value.get("requests").cloned().unwrap_or(Value::Null),
            }));
        } else if !valid_inputs
            .iter()
            .any(|input| input.member_id == verdict.member_key)
        {
            rejections.push(json!({
                "member": verdict.member_key,
                "reason": "need_more_context requires at least one valid request",
            }));
        }
    }
    (valid_inputs, rejections)
}

pub fn canonical_panel_attempts<'a>(
    panel_rounds: &[PanelRoundRecord],
    attempts: &'a [LlmAttemptRecord],
    verdicts: &[prefrontal_core::consult::MemberVerdictRecord],
) -> Result<Vec<(i64, usize, &'a LlmAttemptRecord)>, ManagerOpError> {
    let mut canonical = Vec::new();
    for panel in panel_rounds {
        let slots: Vec<Option<Value>> = serde_json::from_str(&panel.panel_json)
            .map_err(|error| ManagerOpError::corrupt(format!("panel row: {error}")))?;
        let round_attempts = attempts
            .iter()
            .filter(|attempt| attempt.phase == ConsultPhase::Fanout && attempt.round == panel.round)
            .collect::<Vec<_>>();
        for slot in (0..slots.len()).filter(|slot| slots[*slot].is_some()) {
            let slot_attempts = round_attempts
                .iter()
                .copied()
                .filter(|attempt| member_slot(&attempt.subject_key) == Some(slot))
                .collect::<Vec<_>>();
            if let Some(attempt) = leaf_slot_attempt(&slot_attempts).filter(|attempt| {
                attempt.state == LlmAttemptState::Replied
                    || partial::owns_partial(attempt, verdicts)
            }) {
                canonical.push((panel.round, slot, attempt));
            }
        }
    }
    Ok(canonical)
}

pub fn parse_stored_member_verdict(
    record: &prefrontal_core::consult::MemberVerdictRecord,
) -> Result<MemberVerdict, String> {
    let mut verdict: Value = serde_json::from_str(&record.verdict_json)
        .map_err(|error| format!("stored member verdict JSON: {error}"))?;
    if verdict.get("based_on").is_some_and(Value::is_array) {
        verdict["based_on"] = Value::String(format!("P{}", record.round));
    }
    serde_json::from_value(verdict)
        .map_err(|error| format!("stored member verdict schema: {error}"))
}

pub fn decoded_member_verdicts<'a>(
    records: impl IntoIterator<Item = &'a prefrontal_core::consult::MemberVerdictRecord>,
) -> (
    Vec<&'a prefrontal_core::consult::MemberVerdictRecord>,
    Vec<MemberVerdict>,
    Vec<Value>,
) {
    let mut rows = Vec::new();
    let mut verdicts = Vec::new();
    let mut failures = Vec::new();
    for record in records {
        // A member that died without a review is stored as {"dead_member":true}.
        // Its death is already recorded on its attempt, so it is no review and
        // no decode failure either.
        if serde_json::from_str::<Value>(&record.verdict_json)
            .is_ok_and(|value| value.get("dead_member") == Some(&Value::Bool(true)))
        {
            continue;
        }
        match parse_stored_member_verdict(record).and_then(|verdict| {
            if i64::from(verdict.round) != record.round {
                return Err("the stored review names a different round than its row".to_string());
            }
            Ok(verdict)
        }) {
            Ok(verdict) => {
                rows.push(record);
                verdicts.push(verdict);
            }
            Err(error) => failures.push(json!({
                "slot": member_slot(&record.member_key),
                "subject": record.member_key,
                "attemptId": record.attempt_id,
                "round": record.round,
                "reason": "member_died",
                "detail": "member_verdict_decode_failed",
                "error": {"code": "member_verdict_decode_failed", "message": format!("This member's stored review could not be read: {error}")},
            })),
        }
    }
    (rows, verdicts, failures)
}

pub fn normalize_member_verdict(
    mut verdict: Value,
    attempt: &LlmAttemptRecord,
    basis_watermark: i64,
    evidence: &[EvidenceStatus],
    forced_final: bool,
) -> Result<(Value, String), String> {
    let object = verdict
        .as_object_mut()
        .ok_or_else(|| "member verdict is not an object".to_string())?;
    object.insert(
        "member_id".into(),
        Value::String(attempt.subject_key.clone()),
    );
    object.insert("round".into(), json!(attempt.round));
    object.insert(
        "based_on".into(),
        Value::String(format!("P{}", attempt.round)),
    );
    object.insert("basis_watermark".into(), json!(basis_watermark));
    if forced_final {
        object.insert(
            "verdict_status".into(),
            Value::String("forced_final".to_string()),
        );
    }
    let parsed: MemberVerdict = serde_json::from_value(verdict.clone())
        .map_err(|error| format!("member verdict schema: {error}"))?;
    let processed = process_verdicts(&[parsed], evidence);
    let flags = processed
        .first()
        .map(|item| item.ingest_flags.clone())
        .unwrap_or_default();
    let flags_json = serde_json::to_string(&flags).map_err(|error| error.to_string())?;
    Ok((verdict, flags_json))
}

pub fn consult_has_legacy_empty_catalog_at_classify(consult: &ConsultRecord) -> bool {
    // The catalog is a creation/classification input, not a lifetime prerequisite. Durable
    // campaign phases such as TEARDOWN and REPORT must keep recovering after their selected
    // model work is over, including old campaigns whose creation row predates catalog validation.
    consult.phase == LifecyclePhase::Classify
        && serde_json::from_str::<Vec<String>>(&consult.available_models_json)
            .is_ok_and(|models| models.is_empty())
}

/// Drive errors that describe the module's own environment rather than the consult:
/// they clear on their own and must never count as a strike or an identical repeat.
pub fn drive_failure_is_environment_wait(code: &str, message: &str) -> bool {
    // A held campaign lease is the other arm: after a restart the dead process's
    // lease lives on until its TTL, and with the consult owner waking at every
    // live attempt's next_action_at the drive can retry throughout that lease.
    // Those retries must not become strikes: the lease frees on its own, so this
    // is a wait.
    code == prefrontal_base::persona::wire::codes::TOOL_CATALOG_UNAVAILABLE
        || message.contains(crate::campaign::CAMPAIGN_LEASE_HELD_MESSAGE)
}

/// Drive-failure code and terminal-reason prefix for a consult whose pinned
/// evidence checkout could not be created in its first phase.
pub const EVIDENCE_CHECKOUT_FAILED: &str = "evidence_checkout_failed";

pub fn classify_drive_failure_for_kind(
    kind: ConsultKind,
    code: &str,
    message: &str,
) -> DriveFailureClass {
    if prefrontal_base::routing_cooldown::terminal_select_request_refusal(message).is_some() {
        return DriveFailureClass::Deterministic;
    }
    // A raw SQLite refusal does not establish that the next write will fail.
    // For example, an open ask can be answered or withdrawn between passes.
    // Retry once before treating the same constraint refusal as permanent.
    if kind == ConsultKind::Spec
        && code == "store_error"
        && (message.contains("CHECK constraint failed")
            || message.contains("UNIQUE constraint failed"))
    {
        return DriveFailureClass::DeterministicShape;
    }
    classify_drive_failure(code, message)
}

pub fn classify_drive_failure(code: &str, message: &str) -> DriveFailureClass {
    // Draft drift: once the draft bytes change after classification the frozen digest can
    // never re-match, so every retry of the identical input fails identically.
    if message.contains("draft bytes changed since classification")
        || message.contains("draft_drifted")
    {
        return DriveFailureClass::Deterministic;
    }
    match code {
        // A CHECK-constraint / schema violation: the write shape is illegal, not a busy or
        // locked store, so the identical write fails forever.
        "store_invariant"
        | "empty_available_models"
        | "draft_invalid"
        | "brief_references_missing" => DriveFailureClass::Deterministic,
        // The consult's pinned evidence checkout could not be created. The
        // athena.consult call refused on this failure while it still built the
        // checkout itself, so the consult now ends on it just as promptly.
        // Unresolved citations in reviewed prose cannot change by retrying.
        EVIDENCE_CHECKOUT_FAILED
        | "evidence_intake_refused"
        | "evidence_include_exceeds_budget"
        | "spec_evidence_unresolved" => DriveFailureClass::Deterministic,
        // A reply cut off at the unchanged output ceiling remains cut off on a
        // generic retry; a reply-schema error repeats for the same prompt and reply
        // shape after its one continuation retry has already been spent.
        "aggregator_reply_truncated"
        | "aggregator_continuation_cap_exhausted"
        | "aggregator_reply_schema"
        | "aggregator_cancelled_mid_generation"
        | "integration_ref_not_found"
        | "slice_plan_absent"
        | "spec_refire_live_successor_exists" => DriveFailureClass::Deterministic,
        // A corrupt or unparseable persisted plan/draft value cannot decode on retry either,
        // EXCEPT the two stuck conditions the consult-recovery pass actively repairs: a merge
        // panel with no surviving members (recovery forces a final synthesis) and a settled
        // classification missing its executable plan (recovery drives the committed merge
        // work). Those clear once recovery lands, so they stay transient and ride the strike
        // cap rather than terminalizing out from under the repair.
        "corrupt_data" => {
            if message.contains("merge has no surviving panel members")
                || message.contains("settled consult classification has no executable plan")
            {
                DriveFailureClass::Transient
            } else {
                DriveFailureClass::Deterministic
            }
        }
        "invalid_request" if message.contains("aggregator reply schema:") => {
            DriveFailureClass::DeterministicShape
        }
        _ => DriveFailureClass::Transient,
    }
}
