//! Consult recovery.

use super::*;
use crate::consult::harvest::TerminalConsultHarvest;
use prefrontal_base::structured_output::{ContractReply, RunReport};
use prefrontal_core_store::background_pass::PassOwner;

#[derive(Default)]
struct LateVerdictPage {
    recovered: usize,
    authoritatively_empty: bool,
}

impl CampaignService {
    /// During cancellation-grace recovery, resolve cancellations whose grace
    /// period has expired. Rows with no send timestamp keep the five-minute orphan window;
    /// sent requests get one final late-result check before replacement at the same retry level.
    pub async fn run_cancel_grace_sweep(&self, ports: Arc<dyn CampaignPorts>, now: i64) -> usize {
        let orphan_cutoff = now.saturating_sub(CANCELING_ORPHAN_GRACE_MS);
        let attempts = match ports
            .store()
            .list_overdue_canceling_attempts(now, orphan_cutoff)
        {
            Ok(attempts) => attempts,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: cancel-grace sweep failed: {error}");
                return 0;
            }
        };
        let mut swept = 0;
        for attempt in attempts {
            if attempt.sent_at.is_none() {
                let cancel_requested_at = attempt.cancel_requested_at.unwrap_or(attempt.created_at);
                if now.saturating_sub(cancel_requested_at) < CANCELING_ORPHAN_GRACE_MS {
                    continue;
                }
                match self
                    .canceling_orphan_has_live_run(ports.as_ref(), &attempt, now)
                    .await
                {
                    Ok((true, next)) => {
                        if let Some(at) = next {
                            self.consult
                                .defer_recovery(format!("orphan:{}", attempt.attempt_id), at);
                        }
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] cancel-grace sweep preserved indexed live run attempt_id={}",
                            attempt.attempt_id
                        );
                        continue;
                    }
                    Ok((false, _)) => {}
                    Err(error) => {
                        self.consult.defer_recovery(
                            format!("orphan:{}", attempt.attempt_id),
                            now.saturating_add(30_000),
                        );
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] cancel-grace live-run read failed for {}: {error}; deferring recovery",
                            attempt.attempt_id
                        );
                        continue;
                    }
                }
                let age_ms = now.saturating_sub(cancel_requested_at).max(0);
                let age_seconds = age_ms / 1_000;
                let error_json = json!({
                    "code": "canceling_orphan_reaped",
                    "message": format!(
                        "canceling attempt superseded after {age_seconds}s; no send stamp recorded"
                    ),
                })
                .to_string();
                let Some(consult) = ports
                    .store()
                    .get_consult(&attempt.consult_id)
                    .ok()
                    .flatten()
                else {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: canceling-orphan consult disappeared for {}",
                        attempt.attempt_id
                    );
                    continue;
                };
                match self.resolve_canceling_after_grace(ports.as_ref(), &consult, &attempt, &error_json, now) {
                    Ok(Some(_)) => {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] cancel-grace sweep resolved unstamped orphan attempt_id={} age={}ms",
                            attempt.attempt_id, age_ms
                        );
                        swept += 1;
                        if cancel_grace_resolution(attempt.phase)
                            == Some(CancelGraceResolution::ReenterPhaseLadder)
                        {
                            self.drive_consult(ports.clone(), &attempt.consult_id).await;
                        } else {
                            self.kick_consult(ports.as_ref(), attempt.consult_id);
                        }
                    }
                    Ok(None) => {}
                    Err(error) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: canceling-orphan resolution failed for {}: {}",
                        attempt.attempt_id, error.message
                    ),
                }
                continue;
            }
            if self
                .drive_canceling_consult_attempt(ports.clone(), &attempt, now)
                .await
            {
                swept += 1;
                if cancel_grace_resolution(attempt.phase)
                    == Some(CancelGraceResolution::ReenterPhaseLadder)
                {
                    self.drive_consult(ports.clone(), &attempt.consult_id).await;
                }
            }
        }
        swept
    }

    pub fn spawn_consult_owner(
        &self,
        ports: Arc<dyn CampaignPorts>,
    ) -> tokio::task::JoinHandle<()> {
        let rt = Arc::new(self.clone());
        let store = Arc::clone(ports.store());
        let weak = Arc::downgrade(&store);
        self.consult.set_recovery_waker(Arc::new(move || {
            if let Some(store) = weak.upgrade() {
                let _ = store.background_pass_changed(PassOwner::Consult);
            }
        }));
        let clock = Arc::clone(ports.recovery_clock());
        tokio::spawn(prefrontal_base::background_owner::serve_with_clock(
            store,
            PassOwner::Consult,
            move || {
                let rt = Arc::clone(&rt);
                let ports = ports.clone();
                async move {
                    ports.run_cadence_pass("consult_recovery", Box::pin(rt.run_consult_owner_pass(ports.clone()))).await
                    .ok_or_else(|| "the consult recovery pass panicked; the next change or deadline runs it again".to_owned())?
                }
            },
            move || clock.now_ms(),
        ))
    }

    pub async fn run_consult_owner_pass(
        &self,
        ports: Arc<dyn CampaignPorts>,
    ) -> Result<Option<i64>, String> {
        let now = ports.recovery_clock().now_ms();
        self.consult.consume_recovery_deadlines(now);
        let budget = schedule_driver_contract::RecoveryBudget::new(
            std::num::NonZeroUsize::new(8).expect("consult recovery page width is non-zero"),
        );
        let revision = || {
            ports
                .store()
                .background_pass_checkpoint(PassOwner::Consult)
                .ok()
                .map(|checkpoint| checkpoint.revision)
        };
        let before = revision();
        let (_, empty) = self
            .run_consult_recovery_rows_at(ports.clone(), budget, now)
            .await;
        // Consult and attempt commits both change the owner's revision. Only a
        // successful empty page for the same clock and unchanged inputs can be reused.
        let recheck = !empty || before.is_none() || before != revision();
        // A late-verdict probe whose external read failed stays overdue. Retry it,
        // not the entire population on a timer. Route outcome reports that routing
        // failed to take wake the owner through their own backoff instead
        // (`Consult::defer_route_report`), so a stuck report can't hold it at 30 s.
        if recheck
            && !ports
                .store()
                .list_late_verdict_recovery_candidates(now, 1)
                .map_err(|e| e.to_string())?
                .is_empty()
        {
            self.consult
                .defer_recovery("pending-recovery".into(), now.saturating_add(30_000));
        }
        self.consult_owner_next_action_after(ports.as_ref(), now)
    }

    pub fn consult_owner_next_action_at(
        &self,
        ports: &dyn CampaignPorts,
    ) -> Result<Option<i64>, String> {
        self.consult_owner_next_action_after(ports, ports.recovery_clock().now_ms())
    }

    pub fn consult_owner_next_action_after(
        &self,
        ports: &dyn CampaignPorts,
        now: i64,
    ) -> Result<Option<i64>, String> {
        let attempts = ports
            .store()
            .consult_next_action_at(now)
            .map_err(|e| e.to_string())?;
        let phases = ports
            .store()
            .consult_phase_next_action_at(now, CANCELING_ORPHAN_GRACE_MS)
            .map_err(|e| e.to_string())?;
        Ok(attempts
            .into_iter()
            .chain(phases)
            .chain(self.consult.recovery_deadline(now))
            .min())
    }

    /// Run a finite consult recovery cycle and report its work and next wake.
    /// The budget limits page width; one invocation finishes its captured ID list.
    pub async fn run_consult_recovery(
        &self,
        ports: Arc<dyn CampaignPorts>,
    ) -> (schedule_driver_contract::RecoveryPassResult, usize) {
        use schedule_driver_contract::DomainDriver;

        let budget = schedule_driver_contract::RecoveryBudget::new(
            std::num::NonZeroUsize::new(8).expect("consult recovery budget is non-zero"),
        );
        let mut driver = self
            .consult
            .recovery_driver(Arc::new(OwnedCampaignCx::new(self, ports)));
        let result = driver.run_recovery_pass(budget).await;
        (result, driver.take_processed())
    }

    /// How long a recovery pass waits for one consult's drive before continuing it off
    /// the pass. Tests that stall a drive shorten it so they do not wait the full window.
    pub fn consult_recovery_inline_drive_wait(&self) -> Duration {
        #[cfg(any(test, feature = "test-support"))]
        if prefrontal_base::test_mode::active() {
            if let Some(stall) = self
                .consult_drive_stall
                .lock()
                .expect("consult drive stall poisoned")
                .as_ref()
            {
                return stall.inline_wait;
            }
        }
        crate::consult::RECOVERY_INLINE_DRIVE_WAIT
    }

    /// Process due consult attempts and the cancellation grace sweep for terminal consult rows.
    pub async fn consult_runtime_run_consult_recovery_rows(
        &self,
        ports: Arc<dyn CampaignPorts>,
        budget: schedule_driver_contract::RecoveryBudget,
    ) -> usize {
        let now = ports.recovery_clock().now_ms();
        self.run_consult_recovery_rows_at(ports, budget, now)
            .await
            .0
    }

    async fn run_consult_recovery_rows_at(
        &self,
        ports: Arc<dyn CampaignPorts>,
        budget: schedule_driver_contract::RecoveryBudget,
        now: i64,
    ) -> (usize, bool) {
        use futures_util::StreamExt as _;
        let consult_budget = budget.work_item_limit().get().min(8);
        let attempt_budget = budget.work_item_limit().get().min(8);
        match ports.store().recover_terminal_consult_follow_up_scopes(now) {
            Ok(0) => {}
            Ok(_) => prefrontal_base::scope_owner::scope_set_changed(),
            Err(error) => {
                tracing::warn!(%error, "ending the scopes of finished consults' evidence reads failed; the next recovery pass retries")
            }
        }
        self.run_consult_pause_recovery(ports.clone()).await;
        let cancel_grace_swept = self.run_cancel_grace_sweep(ports.clone(), now).await;
        // Zombie reap: a canceling attempt whose consult is ALREADY terminal probes forever
        // (the grace lane has nothing to prove once the parent is done/failed). The
        // terminalization fence keeps new rows out; this sweep settles the rows that predate
        // it. Runs every pass; idempotent (a settled row is no longer canceling).
        let mut driven = cancel_grace_swept
            + match ports
                .store()
                .settle_canceling_attempts_on_terminal_consults(now)
            {
                Ok(settled) => {
                    for (attempt_id, consult_id) in &settled {
                        eprintln!(
                        "[alfonso-core] reap: canceling attempt {attempt_id} settled -> canceled (parent_terminal; consult {consult_id} already terminal)"
                    );
                    }
                    settled.len()
                }
                Err(error) => {
                    eprintln!("[alfonso-core] WARN: canceling-on-terminal reap failed: {error}");
                    0
                }
            };
        // Not counted as recovery progress: each attempt is marked once its cancel is
        // sent, so later passes skip it and the sweep never keeps recovery busy.
        self.cancel_parent_terminal_runs(ports.as_ref(), now).await;
        let late_verdicts = self.recover_late_verdict_page(ports.as_ref(), now).await;
        // Settled attempts owe routing the outcome of the route it chose for them.
        // Counting only reported-AND-marked rows keeps this honest as a progress
        // signal: a report routing refused leaves the row listed and counts nothing,
        // so a routing outage cannot keep the cadence awake on retries.
        driven += self
            .report_consult_route_outcomes(ports.as_ref(), now)
            .await;
        // Not counted as progress: it changes no stored row.
        self.evict_ended_consult_drive_state(ports.as_ref());
        self.evict_ended_consult_gathers(ports.as_ref());
        // Freeze membership so insertions, regardless of their ID ordering,
        // cannot extend a cycle. Later commits schedule another finite cycle.
        let ids = match ports.store().consult_recovery_cycle_ids() {
            Ok(ids) => ids,
            Err(_) => {
                return (
                    driven + late_verdicts.recovered,
                    late_verdicts.authoritatively_empty,
                )
            }
        };
        for page_ids in ids.chunks(consult_budget) {
            let (page, fire_ready_ids) = match ports
                .store()
                .consult_recovery_page_inputs_for_ids(now, page_ids)
            {
                Ok(page) => page,
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: consult recovery page failed: {error}"
                    );
                    return (driven, late_verdicts.authoritatively_empty);
                }
            };
            // Drive all due attempts on each captured page before its phase drivers.
            let fire_ready_ids = &fire_ready_ids;
            // A full cycle reaches every page, including the tail behind unchanged
            // overdue attempts. Lost claims register a wake on their release.
            //
            // One drive can wait up to ten seconds on a Broca probe and again on its
            // send, so the lane drives several consults at once (at most
            // DUE_ATTEMPT_RECOVERY_CONCURRENCY) instead of letting a page of slow
            // attempts hold the pass for minutes. Attempts of the same consult stay in
            // one sequence, in listed order, because each one claims the consult's
            // drive: run side by side, the second would lose the claim and be skipped.
            let mut consult_lanes: Vec<Vec<LlmAttemptRecord>> = Vec::new();
            let due_consults: HashSet<String> = page
                .due_attempts
                .iter()
                .map(|attempt| attempt.consult_id.clone())
                .collect();
            for attempt in page.due_attempts {
                match consult_lanes
                    .iter_mut()
                    .find(|lane| lane[0].consult_id == attempt.consult_id)
                {
                    Some(lane) => lane.push(attempt),
                    None => consult_lanes.push(vec![attempt]),
                }
            }
            driven += futures_util::stream::iter(consult_lanes)
                .map(|lane| {
                    let ports = &ports;
                    async move {
                        let mut lane_driven = 0;
                        for attempt in lane {
                            // Creation must complete before any due-attempt lane can send work.
                            match self
                                .recover_spec_fire_creation(ports.as_ref(), &attempt.consult_id)
                            {
                                Ok(true) => {}
                                Ok(false) => continue,
                                Err(error) => {
                                    report_unknown_consult_read(
                                        "fire creation",
                                        &attempt.consult_id,
                                        &error.message,
                                    );
                                    continue;
                                }
                            }
                            if self.consult_is_drive_cooled(
                                ports.as_ref(),
                                &attempt.consult_id,
                                now,
                            ) {
                                continue;
                            }
                            let Some(_guard) =
                                self.consult.claim_recovery_drive(&attempt.consult_id)
                            else {
                                continue;
                            };
                            self.drive_due_consult_attempt(ports.clone(), &attempt, now)
                                .await;
                            let changed = ports
                                .store()
                                .get_llm_attempt_lean(&attempt.attempt_id)
                                .is_ok_and(|after| {
                                    after.is_none_or(|after| {
                                        !attempt_drive_left_row_unchanged(&attempt, &after)
                                    })
                                });
                            lane_driven += usize::from(changed);
                            if !changed {
                                self.consult.defer_recovery(
                                    format!("attempt-retry:{}", attempt.attempt_id),
                                    now.saturating_add(30_000),
                                );
                            }
                        }
                        lane_driven
                    }
                })
                .buffer_unordered(DUE_ATTEMPT_RECOVERY_CONCURRENCY)
                .fold(0, |total, lane_driven| async move { total + lane_driven })
                .await;
            for consult in page.consults {
                // Fire-creation recovery can mark a legacy consult unready when its
                // frozen role/model choices are incomplete. Re-read readiness after the lane;
                // consults untouched by a due lane keep the page's admission read.
                let fire_ready = if due_consults.contains(&consult.consult_id) {
                    match ports.store().consult_fire_ready(&consult.consult_id) {
                        Ok(ready) => ready,
                        Err(error) => {
                            report_unknown_consult_read(
                                "fire readiness",
                                &consult.consult_id,
                                &error,
                            );
                            continue;
                        }
                    }
                } else {
                    fire_ready_ids.contains(&consult.consult_id)
                };
                if !fire_ready {
                    match self.recover_spec_fire_creation(ports.as_ref(), &consult.consult_id) {
                        Ok(_) => {
                            driven += usize::from(
                                ports
                                    .store()
                                    .consult_fire_ready(&consult.consult_id)
                                    .unwrap_or(false),
                            )
                        }
                        Err(error) => eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: fire recovery failed for {}: {}",
                            consult.consult_id, error.message
                        ),
                    }
                    // Count completion or compensation, never the ordinary readiness no-op.
                    continue;
                }
                // A due-attempt lane already handled this consult's snapshot. Its
                // writes or retry deadline schedule the next phase step. Do not
                // re-read and harvest a just-sent attempt in the same scan.
                if due_consults.contains(&consult.consult_id) {
                    continue;
                }
                if self.consult_is_drive_cooled(ports.as_ref(), &consult.consult_id, now) {
                    continue;
                }
                let Some(guard) = self.consult.claim_recovery_drive(&consult.consult_id) else {
                    continue;
                };
                // Orphaned partition children (parent already terminal) are cancelled so they
                // cannot keep substrate work alive after the parent report is final.
                if consult.role == ConsultRole::PartitionChild {
                    if let Some(parent_id) = consult.parent_consult_id.as_deref() {
                        if let Ok(Some(parent)) = ports.store().get_consult(parent_id) {
                            if parent.phase.is_terminal() && !consult.phase.is_terminal() {
                                if let Ok(Some(snapshot)) =
                                    ports.store().get_consult_snapshot(&consult.consult_id)
                                {
                                    let result = self
                                        .terminalize_consult(
                                            ports.clone(),
                                            &snapshot,
                                            ConsultPhase::Failed,
                                            "canceled",
                                            None,
                                        )
                                        .await;
                                    driven += usize::from(
                                        result.is_ok()
                                            && ports
                                                .store()
                                                .get_consult(&consult.consult_id)
                                                .is_ok_and(|after| {
                                                    after.is_none_or(|after| {
                                                        after.phase != consult.phase
                                                    })
                                                }),
                                    );
                                    continue;
                                }
                            }
                        }
                    }
                }
                if consult.kind == ConsultKind::Verdict && consult.phase == LifecyclePhase::Merge {
                    let snapshot = match ports.store().get_consult_snapshot(&consult.consult_id) {
                        Ok(Some(snapshot)) => snapshot,
                        _ => continue,
                    };
                    // Only a plan that is really absent proves the merge state was lost; a
                    // failed read must not terminalize a live consult as phase_state_lost.
                    let has_merge_plan = match ports
                        .store()
                        .has_merge_plan(&consult.consult_id, consult.round)
                    {
                        Ok(plan) => plan,
                        Err(error) => {
                            report_unknown_consult_read("merge plan", &consult.consult_id, &error);
                            continue;
                        }
                    };
                    if !has_merge_plan {
                        if let Err(error) = self
                            .terminalize_consult(
                                ports.clone(),
                                &snapshot,
                                ConsultPhase::Failed,
                                "phase_state_lost",
                                None,
                            )
                            .await
                        {
                            eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: wedge terminalization failed for {}: {}",
                            consult.consult_id, error.message
                        );
                        } else {
                            driven += usize::from(
                                ports
                                    .store()
                                    .get_consult(&consult.consult_id)
                                    .is_ok_and(|after| {
                                        after.is_none_or(|after| after.phase != consult.phase)
                                    }),
                            );
                        }
                        continue;
                    }
                }
                let attempts = match ports.store().list_due_attempts(
                    &consult.consult_id,
                    now,
                    attempt_budget,
                ) {
                    Ok(attempts) => attempts,
                    Err(error) => {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: consult attempt page failed for {}: {error}",
                            consult.consult_id
                        );
                        continue;
                    }
                };
                let had_due_attempts = !attempts.is_empty();
                for attempt in attempts {
                    self.drive_due_consult_attempt(ports.clone(), &attempt, now)
                        .await;
                    let changed = ports
                        .store()
                        .get_llm_attempt_lean(&attempt.attempt_id)
                        .is_ok_and(|after| {
                            after.is_none_or(|after| {
                                !attempt_drive_left_row_unchanged(&attempt, &after)
                            })
                        });
                    driven += usize::from(changed);
                    if !changed {
                        self.consult.defer_recovery(
                            format!("attempt-retry:{}", attempt.attempt_id),
                            now.saturating_add(30_000),
                        );
                    }
                }
                if had_due_attempts {
                    continue;
                }
                // The drive owns the claim from here. A drive that outlasts the inline
                // window keeps running on its own task; this pass goes on to the other
                // consults, and the next pass probes their sent attempts on time.
                let finished_inline = self
                    .consult
                    .drive_claimed_for_recovery(
                        Arc::new(OwnedCampaignCx::new(self, ports.clone())),
                        consult.consult_id.clone(),
                        guard,
                        self.consult_recovery_inline_drive_wait(),
                    )
                    .await;
                driven += usize::from(ports.store().get_consult(&consult.consult_id).is_ok_and(
                    |after| {
                        after.is_none_or(|after| {
                            after.phase != consult.phase
                                || after.phase_epoch != consult.phase_epoch
                                || after.round != consult.round
                        })
                    },
                ));
                if !finished_inline {
                    continue;
                }
                // The finished drive released its claim; the no-survivor check below
                // may drive again, so it holds the claim like the drive did.
                let Some(_guard) = self.consult.claim_recovery_drive(&consult.consult_id) else {
                    continue;
                };

                if consult.kind == ConsultKind::Verdict && consult.phase == LifecyclePhase::Merge {
                    let Some(snapshot) = ports
                        .store()
                        .get_consult_snapshot(&consult.consult_id)
                        .ok()
                        .flatten()
                        .filter(|snapshot| snapshot.consult.phase == LifecyclePhase::Merge)
                    else {
                        continue;
                    };
                    // Pending request work may be in flight if the existence read failed.
                    let has_pending_request = match ports
                        .store()
                        .has_pending_merge_request(&consult.consult_id, snapshot.consult.round)
                    {
                        Ok(pending) => pending,
                        Err(error) => {
                            report_unknown_consult_read(
                                "request executions",
                                &consult.consult_id,
                                &error,
                            );
                            continue;
                        }
                    };
                    let merge_work_live = has_pending_request
                        || snapshot.attempts.iter().any(|attempt| {
                            attempt.phase == ConsultPhase::Merge
                                && attempt.round == snapshot.consult.round
                                && matches!(
                                    attempt.state,
                                    LlmAttemptState::Prepared
                                        | LlmAttemptState::Sent
                                        | LlmAttemptState::Canceling
                                )
                        });
                    let panel_survives = snapshot
                        .panel_round
                        .as_ref()
                        .and_then(|round| {
                            serde_json::from_str::<Vec<Option<PanelMember>>>(&round.panel_json).ok()
                        })
                        .is_some_and(|members| {
                            members.iter().enumerate().any(|(slot, member)| {
                                member.is_some()
                                    && leaf_slot_attempt(
                                        &snapshot
                                            .attempts
                                            .iter()
                                            .filter(|attempt| {
                                                attempt.phase == ConsultPhase::Fanout
                                                    && attempt.round == snapshot.consult.round
                                                    && member_slot(&attempt.subject_key)
                                                        == Some(slot)
                                            })
                                            .collect::<Vec<_>>(),
                                    )
                                    .is_some_and(|attempt| {
                                        attempt.state == LlmAttemptState::Replied
                                    })
                            })
                        });
                    if merge_work_live || panel_survives {
                        continue;
                    }
                    match ports.store().force_final_synthesis(
                    &consult.consult_id,
                    VerdictFence {
                        phase: ConsultPhase::Merge,
                        round: snapshot.consult.round,
                        phase_epoch: snapshot.consult.phase_epoch,
                    },
                    now_ms(),
                ) {
                    Ok(ConsultCasOutcome::Applied { .. }) => {
                        self.drive_consult(ports.clone(), &consult.consult_id).await;
                    }
                    Ok(ConsultCasOutcome::Lost) => {}
                    Err(error) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: no-survivor recovery failed for {}: {error}",
                        consult.consult_id
                    ),
                }
                }
            }
            for attempt in page.canceling_attempts {
                let Some(_guard) = self.consult.claim_recovery_drive(&attempt.consult_id) else {
                    // The global grace sweep above is already claimless and covers
                    // every expired grace row. Rows whose grace period has not
                    // expired wait for claim release.
                    continue;
                };
                // The consult drive may have settled or rescheduled this row since the page
                // was read. Check the attempt rather than skipping the whole consult: its
                // drive does not reach canceling attempts from earlier phases.
                let attempt = match ports.store().get_llm_attempt(&attempt.attempt_id) {
                    Ok(Some(current)) => current,
                    Ok(None) => continue,
                    Err(error) => {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: recovery could not reread canceling attempt {}: {error}",
                            attempt.attempt_id
                        );
                        continue;
                    }
                };
                if attempt.state != LlmAttemptState::Canceling || attempt.next_action_at > now {
                    continue;
                }
                driven += usize::from(
                    self.drive_canceling_consult_attempt(ports.clone(), &attempt, now)
                        .await,
                );
            }
        }
        (
            driven + late_verdicts.recovered,
            late_verdicts.authoritatively_empty,
        )
    }

    fn evict_ended_consult_gathers(&self, ports: &dyn CampaignPorts) {
        let bindings = self
            .consult_gathers
            .lock()
            .expect("consult gather map poisoned")
            .clone();
        for (session, attempt_id) in bindings {
            // Canceling attempts can still finish during grace. Keep bindings on read errors
            // as well, and let the next pass retry the check.
            let ended = ports
                .store()
                .get_llm_attempt_lean(&attempt_id)
                .is_ok_and(|attempt| {
                    attempt.is_none_or(|attempt| {
                        attempt.state.is_terminal() || attempt.state == LlmAttemptState::Failed
                    })
                });
            if ended {
                let mut gathers = self
                    .consult_gathers
                    .lock()
                    .expect("consult gather map poisoned");
                // A concurrent replacement can already own this session.
                if gathers.get(&session) == Some(&attempt_id) {
                    gathers.remove(&session);
                }
            }
        }
    }

    /// Tell routing how each settled consult attempt's route performed, then record
    /// that the report was made.
    ///
    /// Routing chose the route for every consult leg (Athena and spec gathers, panel
    /// seats, merge and synthesize legs) and recorded that choice as a decision it
    /// expects to hear back about. Nothing reported those outcomes, so consult-plane
    /// decisions kept a NULL outcome and a model that refused every seat or burned
    /// its whole window without answering kept its full standing and kept being
    /// selected. Worker tasks have always reported this; this is the same report for
    /// model attempts.
    ///
    /// Report first, mark second, always: routing's own write is idempotent per
    /// decision, so a duplicate report after a lost acknowledgement is harmless,
    /// while a mark written before the report would lose the outcome for good.
    ///
    /// Failures are budgeted rather than fatal, because the ways this can fail need
    /// different handling. A report routing refuses for good (a body it can't accept,
    /// a decision it doesn't know) is dropped with one warning line: sending it again
    /// can't succeed. Any other failed report skips to the next row and is tried again
    /// on its own backoff (30 s doubling to 15 minutes). A routing module that is down
    /// fails EVERY row at the call timeout, which would hold the recovery pass for
    /// minutes, so a run of failures ends the pass and the remaining rows wait for the
    /// next one.
    pub async fn report_consult_route_outcomes(
        &self,
        ports: &dyn CampaignPorts,
        now: i64,
    ) -> usize {
        const MAX_REPORT_FAILURES_PER_PASS: usize = 8;
        let rows = match ports.store().list_unreported_route_outcomes() {
            Ok(rows) => rows,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: unreported consult route outcome page failed: {error}"
                );
                return 0;
            }
        };
        self.consult.retain_route_reports(
            &rows
                .iter()
                .map(|row| row.attempt_id.as_str())
                .collect::<HashSet<_>>(),
        );
        let mut reported = 0;
        let mut failures = 0;
        for row in rows {
            if !self.consult.route_report_due(&row.attempt_id, now) {
                continue;
            }
            let attempt = match ports.store().get_llm_attempt_lean(&row.attempt_id) {
                Ok(Some(attempt)) => attempt,
                Ok(None) => continue,
                Err(error) => {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not restore routing context for {}: {error}", row.attempt_id);
                    self.consult.defer_route_report(&row.attempt_id, now);
                    failures += 1;
                    if failures >= MAX_REPORT_FAILURES_PER_PASS {
                        break;
                    }
                    continue;
                }
            };
            let parsed_context = prefrontal_base::routing_cooldown::decode_routing_context(
                attempt.registry_context_json.as_deref(),
            );
            let recorder = prefrontal_base::routing_cooldown::context_recorder_for_value(
                &self.ctx.route_cooldown_recorder,
                &parsed_context,
            );
            let continuation = active_turn_in_context(&attempt.attempt_id, &parsed_context);
            let (send_id, turn, observed) = match continuation {
                Some((_, turn)) => (turn["sendId"].as_str(), turn, &turn["routingObservedRun"]),
                None => (
                    Some(attempt.send_id.as_str()),
                    &parsed_context["brocaSend"],
                    &parsed_context["routingObservedRun"],
                ),
            };
            let observed_run = observed["runId"]
                .as_str()
                .filter(|_| send_id.is_some() && observed["sendId"].as_str() == send_id);
            // The observed run is authoritative. If harvest never saw this turn,
            // only its own receipt can identify it, not an earlier turn's receipt.
            let named_run = observed_run.or_else(|| turn["receipt"]["run_id"].as_str());
            let mut error = row
                .error_json
                .as_deref()
                .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
            if let Some(error) = error.as_mut().and_then(Value::as_object_mut).filter(|_| {
                observed_run.is_some() || (continuation.is_some() && named_run.is_some())
            }) {
                // The attempt can retain a previous turn's error. Use provider
                // evidence only when the end's own run supplied it.
                if error.remove("provider").is_some()
                    && observed_run.is_some()
                    && !observed["provider"].is_null()
                {
                    error.insert("provider".into(), observed["provider"].clone());
                }
            }
            let classified_error = error.as_ref().map(Value::to_string);
            let Some((outcome, last_error)) =
                consult_route_outcome_for_terminal(row.state, classified_error.as_deref(), now)
            else {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: consult attempt {} listed for route reporting in non-terminal state {}",
                    row.attempt_id,
                    row.state.token()
                );
                continue;
            };
            let evidence = error.as_ref().and_then(rate_limit_evidence);
            // A permanent refusal of the seat's credential (an empty balance Broca
            // names, or an entitlement refusal) fences that credential for the
            // provider the seat ran on; any other wall reports its account reset.
            let seat_provider = row
                .route_key
                .as_deref()
                .and_then(|route| route.split('/').next())
                .unwrap_or_default();
            let provider = evidence.and_then(|p| {
                prefrontal_base::llm_runner_consumer::credential_refusal::credential_refusal_outcome(
                    p,
                    None,
                    seat_provider,
                )
                .or_else(|| {
                    prefrontal_base::llm_runner_consumer::broca_quota_exhaustion(p, now)
                        .and_then(|quota| quota.provider_outcome())
                })
                .or_else(|| prefrontal_base::routing_cooldown::provider_error_outcome(p))
            });
            let runner_reports = self.consult_reports_admissions_with_context(
                ports,
                &attempt,
                Some(&parsed_context),
            ) && !evidence
                .and_then(|error| {
                    prefrontal_base::llm_runner_consumer::broca_quota_exhaustion(error, now)
                })
                .is_some_and(|quota| quota.is_provider_billing_wall());
            let open_refusal = error
                .as_ref()
                .and_then(|error| error["permanent_open_refusal"].as_str().map(str::to_owned))
                .filter(|_| named_run.is_none());
            let (outcome, provider) = if let Some(code) = open_refusal {
                (
                    RouteOutcome::LaunchFailed,
                    Some(prefrontal_base::routing_wire::ProviderOutcome {
                        provider_code: Some(code),
                        ..Default::default()
                    }),
                )
            } else {
                (outcome, provider)
            };
            let (outcome, provider) =
                prefrontal_base::routing_report::caller_outcome(runner_reports, outcome, provider);
            // Harvest banks counters per run. Attempt totals can include several
            // turns; only legacy records for an original send can use that fallback.
            let usage = if named_run.is_some() && observed_run.is_none() && continuation.is_none() {
                attempt
                    .usage_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .and_then(|usage| {
                        prefrontal_base::llm_runner_consumer::broca_usage_from_value(Some(&usage))
                    })
            } else {
                None
            };
            let local_run = named_run
                .map(str::to_owned)
                .unwrap_or_else(|| format!("unstarted:{}", row.attempt_id));
            let modern = match prefrontal_base::routing_report::enqueue_outcome(
                ports.store(),
                &row.decision_id,
                &local_run,
                &row.attempt_id,
                outcome,
                provider.as_ref(),
                usage.as_ref(),
                now,
                named_run.is_some(),
            ) {
                Ok(modern) => modern,
                Err(error) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: could not persist consult report: {error}"
                    );
                    self.consult.defer_route_report(&row.attempt_id, now);
                    continue;
                }
            };
            let report = if modern
                && !prefrontal_base::routing_report::legacy_evidence_required(
                    outcome,
                    provider.as_ref(),
                ) {
                Ok(())
            } else if let Some(provider) = provider {
                // A panel seat shares its panel's decision with every other seat,
                // and that decision names no route, so the report names the route
                // this attempt ran on for routing to fence the right model.
                match row.route_key.clone() {
                    Some(route_key) => {
                        let seat = prefrontal_base::routing_cooldown::SeatRoute {
                            route_key,
                            variant: row.seat_variant.clone(),
                        };
                        recorder
                            .set_seat_decision_outcome_with_provider(
                                &row.decision_id,
                                outcome,
                                last_error,
                                provider,
                                seat,
                            )
                            .await
                    }
                    None => {
                        recorder
                            .set_decision_outcome_with_provider(
                                &row.decision_id,
                                outcome,
                                last_error,
                                provider,
                            )
                            .await
                    }
                }
            } else {
                recorder
                    .set_decision_outcome(&row.decision_id, outcome, last_error)
                    .await
            };
            if let Err(error) = report {
                if let Some(code) = prefrontal_base::routing_report::terminal_report_refusal(&error)
                {
                    // Routing answered, so this is no outage: drop the report and go on.
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: dropped the route outcome report of consult attempt {} (decision {}): routing refused it as {code}, which a retry can't change",
                        row.attempt_id, row.decision_id
                    );
                    self.consult.clear_route_report(&row.attempt_id);
                    if let Err(error) = ports
                        .store()
                        .mark_route_outcome_reported(&row.attempt_id, now)
                    {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: could not mark consult route outcome reported for {}: {error}",
                            row.attempt_id
                        );
                    }
                    continue;
                }
                // Soft state: the row stays unmarked and is tried again after its backoff.
                let next_at = self.consult.defer_route_report(&row.attempt_id, now);
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: consult route outcome report failed for attempt {} decision {}: {error}; next try in {} s",
                    row.attempt_id,
                    row.decision_id,
                    next_at.saturating_sub(now) / 1_000
                );
                failures += 1;
                if failures >= MAX_REPORT_FAILURES_PER_PASS {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: consult route outcome reporting stopped after {failures} failed reports; the rest waits for the next pass"
                    );
                    break;
                }
                continue;
            }
            self.consult.clear_route_report(&row.attempt_id);
            match ports.store().mark_route_outcome_reported(&row.attempt_id, now) {
                Ok(true) => {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] INFO: consult route outcome reported attempt_id={} decision_id={} outcome={}",
                        row.attempt_id,
                        row.decision_id,
                        outcome.as_str()
                    );
                    reported += 1;
                }
                // Another pass claimed the same row; routing kept the first outcome.
                Ok(false) => {}
                Err(error) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: could not mark consult route outcome reported for {}: {error}",
                    row.attempt_id
                ),
            }
        }
        reported
    }

    /// Probe a small, durable set of member attempts that outlived cancellation and were hidden
    /// by consult terminalization. This pass deliberately writes only the artifact and attempt
    /// marker; reopening the consult phase would let a late member race the already-published
    /// synthesis and change its lifecycle semantics.
    pub async fn recover_late_verdicts(&self, ports: &dyn CampaignPorts, now: i64) -> usize {
        self.recover_late_verdict_page(ports, now).await.recovered
    }

    async fn recover_late_verdict_page(
        &self,
        ports: &dyn CampaignPorts,
        now: i64,
    ) -> LateVerdictPage {
        use futures_util::StreamExt as _;
        const LATE_VERDICT_PROBE_BUDGET: usize = 4;
        let candidates = match ports
            .store()
            .list_late_verdict_recovery_candidates(now, LATE_VERDICT_PROBE_BUDGET)
        {
            Ok(candidates) => candidates,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: late verdict candidate page failed: {error}"
                );
                return LateVerdictPage::default();
            }
        };
        if candidates.is_empty() {
            return LateVerdictPage {
                authoritatively_empty: true,
                recovered: 0,
            };
        }
        let recovered = futures_util::stream::iter(candidates)
            .map(|attempt| async move {
                let placement = Self::consult_worker_placement(&attempt);
                let Ok(consumer) = self
                    .work
                    .llm_runner_consumer_for_placement(&placement)
                    .await
                else {
                    self.retry_unplaceable_late_verdict(ports, &attempt, now);
                    return false;
                };
                self.recover_late_verdict(ports, &consumer, &attempt, now)
                    .await
            })
            .buffer_unordered(DUE_ATTEMPT_RECOVERY_CONCURRENCY)
            .fold(0, |progressed, recovered| async move {
                progressed + usize::from(recovered)
            })
            .await;
        LateVerdictPage {
            recovered,
            authoritatively_empty: false,
        }
    }

    /// A runner that cannot be placed is as unknown as a result that cannot be
    /// read. Claim the candidate and release it as a retry, so it reaches
    /// `LATE_VERDICT_RETRY_CAP` instead of holding the head of the small candidate
    /// page, unclaimed, for the whole recovery window.
    fn retry_unplaceable_late_verdict(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) {
        let claim_now = now.max(ports.recovery_clock().now_ms());
        if let Ok(true) = ports
            .store()
            .claim_late_verdict_recovery(&attempt.attempt_id, claim_now)
        {
            self.retry_late_verdict(ports, attempt, "verdict_unreadable", now);
        }
    }

    /// Probe one late-verdict candidate. Returns true when its verdict was recovered.
    ///
    /// Only observed facts finish the probe. A consult row that could not be read leaves
    /// the candidate unclaimed. A Broca result that could not be read, a run Broca still
    /// reports as running, and an artifact path that could not be read release the claim
    /// so a later pass probes again; after `LATE_VERDICT_RETRY_CAP` releases the probe
    /// finishes with an outcome naming what never became known. A result read Broca
    /// refuses as permanently failing finishes at once as `verdict_unreadable_permanent`.
    pub async fn recover_late_verdict(
        &self,
        ports: &dyn CampaignPorts,
        consumer: &LlmRunnerConsumer,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) -> bool {
        // Read the consult before claiming so a read error neither delays the
        // next probe nor finishes it as if the consult were gone.
        let consult = match ports.store().get_consult(&attempt.consult_id) {
            Ok(consult) => consult,
            Err(error) => {
                report_unknown_consult_read("consult row", &attempt.consult_id, &error);
                return false;
            }
        };
        // Start the lease at the claim, not at the start of the pass: other
        // recovery work and runner selection may already have taken time.
        let claim_now = now.max(ports.recovery_clock().now_ms());
        let Ok(true) = ports
            .store()
            .claim_late_verdict_recovery(&attempt.attempt_id, claim_now)
        else {
            return false;
        };
        let Some(consult) = consult else {
            let _ = ports.store().finish_late_verdict_recovery(
                &attempt.attempt_id,
                "consult_missing",
                now,
            );
            return false;
        };
        let root = consult_attempt_session_bind(attempt, &consult.caller_directory);
        // A panel seat round may share its session with the seat's other rounds, so
        // its late answer is read from its own run, never from the session's newest page.
        let read = if crate::consult::seat_prompt::is_panel_seat_attempt(
            attempt.registry_context_json.as_deref(),
        ) {
            match tokio::time::timeout(Duration::from_secs(10), async {
                let response = self
                    .follow_consult_attempt(ports, &root, consumer, attempt)
                    .await?;
                let run = response.run_id().ok_or_else(|| {
                    LlmRunnerConsumerError::Message("send has no delivered run".into())
                })?;
                let scope =
                    repository_session::stored_selector(ports.store(), &attempt.session_id)?;
                consumer
                    .run_result_in(&root, &attempt.session_id, run, scope.as_ref())
                    .await
            })
            .await
            {
                Ok(Ok(result)) if result.state == LlmRunnerLineageRunState::Completed => {
                    // A submit_result call is the seat's answer, even when Broca rejects it.
                    // Only read the closing text if there was no submission.
                    let report = RunReport::from_status_member(result.structured_output.as_ref());
                    match ContractReply::from_report(
                        report.as_ref(),
                        crate::consult::reply_contracts::ATHENA_PANEL_MEMBER_CONTRACT.mode(),
                    ) {
                        ContractReply::Submitted(text) => LateVerdictRead::Completed(Some(text)),
                        ContractReply::Invalid(_) => LateVerdictRead::EndedWithoutVerdict,
                        ContractReply::Absent | ContractReply::Text => LateVerdictRead::Completed(
                            result.final_message.map(|message| message.text),
                        ),
                    }
                }
                Ok(Ok(result)) => late_verdict_read_from_state(Some(result.state)),
                Ok(Err(error)) => late_verdict_read_from_error(error),
                Err(_) => LateVerdictRead::Unreadable("run result timed out".to_owned()),
            }
        } else {
            match tokio::time::timeout(Duration::from_secs(10), async {
                let scope =
                    repository_session::stored_selector(ports.store(), &attempt.session_id)?;
                prefrontal_base::bus::broca_run_events::read_as(
                    "consult_late_verdict",
                    consumer.read_snapshot_in(&root, &attempt.session_id, scope.as_ref()),
                )
                .await
            })
            .await
            {
                Ok(Ok(snapshot))
                    if snapshot.lineage_state.state
                        == Some(LlmRunnerLineageRunState::Completed) =>
                {
                    LateVerdictRead::Completed(latest_assistant_text(&snapshot.messages))
                }
                Ok(Ok(snapshot)) => late_verdict_read_from_state(snapshot.lineage_state.state),
                Ok(Err(error)) => late_verdict_read_from_error(error),
                Err(_) => LateVerdictRead::Unreadable("session read timed out".to_owned()),
            }
        };
        self.settle_late_verdict(ports, attempt, &root, read, now)
    }

    /// Act on what a claimed late-verdict probe learned: write a recovered verdict,
    /// finish the probe with an observed outcome, or release it for a later pass.
    /// Returns true when the verdict was recovered.
    pub fn settle_late_verdict(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        root: &Path,
        read: LateVerdictRead,
        now: i64,
    ) -> bool {
        let status = match read {
            LateVerdictRead::Completed(text) => {
                let verdict = text
                    .and_then(|text| parse_consult_json(&text))
                    .filter(|verdict| validate_member_verdict(verdict));
                match verdict {
                    Some(verdict) => {
                        // No recorded path means the consult published to the default
                        // location; a failed read of the record says nothing about where
                        // the artifact is, so the verdict waits for a later pass.
                        let output_path = match self.consult_output_path(ports, &attempt.consult_id)
                        {
                            Ok(Some(path)) => PathBuf::from(path),
                            Ok(None) => root
                                .join(".cortexkit/prefrontal/task-outputs")
                                .join(format!("consult-{}.md", attempt.consult_id)),
                            Err(error) => {
                                report_unknown_consult_read(
                                    "artifact path",
                                    &attempt.consult_id,
                                    &error.message,
                                );
                                self.retry_late_verdict(ports, attempt, "write_failed", now);
                                return false;
                            }
                        };
                        match append_late_verdict(&output_path, attempt, &verdict) {
                            Ok(()) => "recovered",
                            Err(error) => {
                                eprintln!(
                                    "[{PREFRONTAL_MODULE_ID}] WARN: late verdict artifact append failed for {}: {error}",
                                    attempt.attempt_id
                                );
                                self.retry_late_verdict(ports, attempt, "write_failed", now);
                                return false;
                            }
                        }
                    }
                    None => "no_verdict",
                }
            }
            LateVerdictRead::EndedWithoutVerdict => "no_verdict",
            LateVerdictRead::StillRunning => {
                self.retry_late_verdict(ports, attempt, "verdict_never_finished", now);
                return false;
            }
            LateVerdictRead::Unreadable(reason) => {
                report_unknown_consult_read("late verdict result", &attempt.consult_id, &reason);
                self.retry_late_verdict(ports, attempt, "verdict_unreadable", now);
                return false;
            }
            // The runner (Broca) refused the read as failing the same way every time, so
            // retrying cannot help: finish now as `verdict_unreadable_permanent`, which
            // unlike `no_verdict` does not claim the member gave no answer.
            LateVerdictRead::PermanentlyUnreadable(reason) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: late verdict result for {} is permanently unreadable: {reason}",
                    attempt.attempt_id
                );
                "verdict_unreadable_permanent"
            }
        };
        ports
            .store()
            .finish_late_verdict_recovery(&attempt.attempt_id, status, now)
            .is_ok_and(|finished| finished && status == "recovered")
    }

    /// Release a claimed late-verdict probe for a later pass, or finish it with
    /// `exhausted_status` once it has been retried `LATE_VERDICT_RETRY_CAP` times.
    pub fn retry_late_verdict(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        exhausted_status: &str,
        now: i64,
    ) {
        match ports.store().release_late_verdict_probe(
            &attempt.attempt_id,
            LATE_VERDICT_RETRY_CAP,
            exhausted_status,
            LATE_VERDICT_RETRY_STEP_MS,
            now,
        ) {
            Ok(Some(retries)) if retries >= LATE_VERDICT_RETRY_CAP => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: late verdict probe for {} finished as {exhausted_status} after {retries} retries",
                attempt.attempt_id
            ),
            Ok(_) => {}
            Err(error) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: late verdict probe release failed for {}: {error}",
                attempt.attempt_id
            ),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn record_consult_cooldown(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        error: &Value,
        now: i64,
    ) -> bool {
        self.capture_consult_cooldown_sources(ports, attempt, Some(error), now)
            .await
            .is_some()
    }

    /// Capture only provider errors; assistant output is never evidence of a quota wall.
    pub async fn capture_consult_cooldown_sources(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        structured_error: Option<&Value>,
        now: i64,
    ) -> Option<RateLimitKind> {
        // An exhausted account walls that account, not the route: record nothing, so the
        // attempt takes its normal retry path instead of a rate-limit settle or a park until
        // the account refills. A billing wall that names its credential (one account out of
        // credit) is the same case. The retry may reach the same account while a per-provider
        // account pin holds it there; this line says why the route stayed open.
        if let Some(limit) = account_scoped_limit_in(structured_error) {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] INFO: consult attempt {} hit an exhausted provider account ({}, resets_at_ms {}); no route wall recorded, account retry policy owns the wait",
                attempt.attempt_id,
                limit.describe(),
                limit.resets_at_ms.map_or_else(|| "unknown".to_string(), |ms| ms.to_string()),
            );
            return None;
        }
        let (signal_input, diagnostic) = structured_rate_limit_signal(structured_error);
        let signal = capture_rate_limit_signal(&signal_input, now)?;
        let kind = signal.kind;
        if signal.quota_wall_class != Some(ProviderWallClass::Billing)
            && self.consult_reports_admissions(ports, attempt)
        {
            return None;
        }
        self.record_consult_cooldown_signal(attempt, signal, diagnostic)
            .await;
        Some(kind)
    }

    pub async fn record_consult_cooldown_signal(
        &self,
        attempt: &LlmAttemptRecord,
        signal: CapturedRateLimitSignal,
        message: String,
    ) {
        let Some((route_key, capacity_key)) = consult_route_identity(attempt) else {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: rate-limit signal for consult attempt {} had no route metadata",
                attempt.attempt_id
            );
            return;
        };
        let update = RouteCooldownUpdate {
            route_key,
            capacity_key,
            credential_id: prefrontal_core::manager::rate_limit::credential_in_error(&message),
            cooldown_until: Some(signal.cooldown_until as f64),
            quota_exhausted_until: signal.quota_exhausted_until.map(|value| value as f64),
            wall_class: signal.quota_wall_class,
            // An attempt does not establish exhaustion of every subscription account.
            // Limit a quota wall to its selected capacity; broader walls require quota
            // inventory showing that all eligible accounts are exhausted. A billing wall
            // that reaches here names no credential (a named one returned above), so the
            // provider's account is out of credit, which no other model on that provider
            // can get past: it walls the provider.
            provider_wide: signal.quota_wall_class == Some(ProviderWallClass::Billing),
            increment_quota_error: signal.kind == RateLimitKind::QuotaExhausted,
            increment_failure: true,
            last_error: Some(message),
        };
        let recorder = prefrontal_base::routing_cooldown::context_recorder(
            &self.ctx.route_cooldown_recorder,
            attempt.registry_context_json.as_deref(),
        );
        if let Err(error) = recorder.record_cooldown(update).await {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: dropped consult route cooldown write: {error}"
            );
        }
    }

    /// Cancel the Broca runs of attempts that a terminalizing or parked consult
    /// settled straight to `canceled`, or a phase advance retired as `superseded`.
    /// Phase retirement also retains ambiguous prepared sends. These transactions skip the canceling
    /// driver, the only path that sends `run.cancel`, so without this sweep such a run
    /// keeps generating for a consult that can never use it (21 minutes in the OpenCode
    /// V2 campaign). This cleanup only revisits recently retired attempts.
    pub async fn cancel_parent_terminal_runs(&self, ports: &dyn CampaignPorts, now: i64) -> usize {
        const PARENT_TERMINAL_RUN_CANCEL_WINDOW_MS: i64 =
            prefrontal_core_store::AlfonsoCoreStore::PARENT_TERMINAL_RUN_CANCEL_WINDOW_MS;
        let attempts = match ports.store().list_parent_terminal_runs_to_cancel(
            now.saturating_sub(PARENT_TERMINAL_RUN_CANCEL_WINDOW_MS),
            16,
        ) {
            Ok(attempts) if !attempts.is_empty() => attempts,
            Ok(_) => return 0,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: parent-terminal run cancel sweep failed: {error}");
                return 0;
            }
        };
        // Tests drive consult attempts through a probe script with no Broca; the stamp
        // still records that the sweep reached each attempt.
        let scripted = self
            .consult_probe_script
            .lock()
            .expect("consult probe script poisoned")
            .is_some();
        let mut cancelled = 0;
        for attempt in attempts {
            let Some(_guard) = self.consult.claim_drive(&attempt.consult_id) else {
                continue;
            };
            let consumer = if scripted {
                None
            } else {
                let Ok(consumer) = self
                    .work
                    .llm_runner_consumer_for_placement(&Self::consult_worker_placement(&attempt))
                    .await
                else {
                    continue;
                };
                Some(consumer)
            };
            let root = consult_attempt_session_bind(
                &attempt,
                &ports
                    .store()
                    .get_consult(&attempt.consult_id)
                    .ok()
                    .flatten()
                    .map(|consult| consult.caller_directory)
                    .unwrap_or_else(|| self.ctx.project_root.to_string_lossy().into_owned()),
            );
            if let Some(consumer) = consumer.as_ref() {
                if cancel_consult_attempt_run(consumer, ports.store().as_ref(), &root, &attempt)
                    .await
                    .is_err()
                {
                    continue;
                }
            }
            if matches!(
                ports
                    .store()
                    .mark_parent_terminal_run_cancel_sent(&attempt.attempt_id, now),
                Ok(true)
            ) {
                eprintln!(
                "[{PREFRONTAL_MODULE_ID}] cancelled the run of parent-terminal attempt {} (consult {})",
                attempt.attempt_id, attempt.consult_id
            );
                cancelled += 1;
            }
        }
        cancelled
    }

    pub async fn consult_runtime_drive_canceling_consult_attempt(
        &self,
        ports: Arc<dyn CampaignPorts>,
        attempt: &LlmAttemptRecord,
        now: i64,
    ) -> bool {
        if self.consult_is_paused(ports.as_ref(), &attempt.consult_id) {
            return false;
        }
        let root = consult_attempt_session_bind(
            attempt,
            &ports
                .store()
                .get_consult(&attempt.consult_id)
                .ok()
                .flatten()
                .map(|consult| consult.caller_directory)
                .unwrap_or_else(|| self.ctx.project_root.to_string_lossy().into_owned()),
        );
        let script = self
            .consult_probe_script
            .lock()
            .expect("consult probe script poisoned")
            .clone();
        let consumer = if script.is_some() {
            None
        } else {
            self.work
                .llm_runner_consumer_for_placement(&Self::consult_worker_placement(attempt))
                .await
                .ok()
        };
        use crate::consult::send_stop::{turn_identity, unresolved, ConsultSendStop};
        use prefrontal_base::llm_runner_consumer::SendStopTarget;
        let observation = if let Some(consumer) = consumer.as_deref() {
            ConsultSendStop {
                consumer,
                store: ports.store().as_ref(),
                root: &root,
                attempt,
                read_as: "send_abort",
            }
            .observe(false)
            .await
        } else {
            Err(unresolved())
        };
        let stop_confirmed = matches!(observation, Ok(SendStopTarget::Settled));
        let (status, observation_error, observed_send_run) = if script.is_some() {
            (
                self.consult_send_status(ports.as_ref(), &root, None, script.as_ref(), attempt)
                    .await,
                None,
                None,
            )
        } else {
            match observation {
                Ok(SendStopTarget::Started(run) | SendStopTarget::Finished(run)) => (
                    self.consult_attempt_run_status(
                        ports.as_ref(),
                        &root,
                        consumer.as_deref(),
                        None,
                        &attempt.session_id,
                        Some(&run),
                    )
                    .await,
                    None,
                    Some(run),
                ),
                Ok(
                    SendStopTarget::Pending(_)
                    | SendStopTarget::DeliveredWithoutRun
                    | SendStopTarget::Settled,
                ) => (Ok(LlmRunnerStatusSnapshot::default()), None, None),
                Err(error) => (Err(unresolved()), Some(error), None),
            }
        };
        let spec_gather = attempt.phase == ConsultPhase::Gather
            && ports
                .store()
                .get_consult(&attempt.consult_id)
                .ok()
                .flatten()
                .is_some_and(|consult| consult.kind == ConsultKind::Spec);
        let pending_grace = attempt.cancel_grace_at.filter(|at| now < *at);
        if let Some(grace_at) = pending_grace.filter(|_| {
            spec_gather
                && observation_error
                    .as_ref()
                    .or(status.as_ref().err())
                    .is_some_and(spec_gather_retryable_runner_error)
        }) {
            let delay = 1_000_i64 << attempt.probe_attempts.min(6);
            attempt_write_applied(
                &attempt.attempt_id,
                "gather cancel status retry",
                ports.store().reschedule_llm_attempt(
                    &attempt.attempt_id,
                    now.saturating_add(delay).min(grace_at),
                    now,
                ),
            );
            return false;
        }
        // A runner-reported hold is evidence of a live turn, not a missing stop reply.
        if status
            .as_ref()
            .is_ok_and(|status| status.runner_wait_at(now))
        {
            attempt_write_applied(
                &attempt.attempt_id,
                "reschedule runner wait",
                ports.store().reschedule_llm_attempt(
                    &attempt.attempt_id,
                    now.saturating_add(1_000)
                        .min(pending_grace.unwrap_or(i64::MAX)),
                    now,
                ),
            );
            return false;
        }
        // An interrupted run whose interruption the terminal harvest already
        // recorded has nothing new to read while its cancel grace runs: Broca
        // writes no reply after interrupting a run. Re-harvesting it on every
        // pass read its whole transcript about once a second for the full
        // grace. Wait for the grace instead; the harvest below runs once more
        // when it expires.
        let already_harvested_interrupt = attempt.cancel_grace_at.is_some_and(|grace| now < grace)
            && status.as_ref().is_ok_and(|status| {
                status.state == Some(LlmRunnerLineageRunState::Interrupted)
                    && (script.is_some()
                        || observed_send_run
                            .as_deref()
                            .is_some_and(|run| status.run_id.as_deref() == Some(run)))
            })
            && attempt_error_code(attempt).is_some_and(|code| {
                prefrontal_base::worker_liveness::is_interrupted_run_code(&code)
            });
        // Harvest a completed answer or typed exhaustion before sending cancellation.
        let harvest = if !already_harvested_interrupt
            && status.as_ref().is_ok_and(|status| {
                status
                    .state
                    .is_some_and(|state| state != LlmRunnerLineageRunState::Active)
            }) {
            self.harvest_terminal_consult_attempt_with_stop_observation(
                ports.clone(),
                attempt,
                &root,
                consumer.as_deref(),
                status.as_ref().ok().cloned(),
                observed_send_run.as_deref(),
                now,
            )
            .await
        } else {
            TerminalConsultHarvest::Inconclusive
        };
        if harvest == TerminalConsultHarvest::Handled {
            self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
            return true;
        }
        if attempt.cancel_grace_at.is_none() {
            let cancel = match (observation_error, consumer.as_ref()) {
                (Some(error), _) => Err(error),
                (None, Some(consumer)) => {
                    cancel_consult_attempt_run(consumer, ports.store().as_ref(), &root, attempt)
                        .await
                }
                (None, None) => Ok(()),
            };
            if let Err(error) = &cancel {
                if prefrontal_base::llm_runner_consumer::is_scope_owner_mismatch_error(error) {
                    // The caller identity contradicts Broca's recorded owner. Fail this
                    // attempt permanently with the typed defect instead of entering cancel
                    // grace and replaying it as a transient run failure.
                    let refusal = json!({
                        "code": "scope_owner_mismatch",
                        "class": "permanent",
                        "message": error.to_string(),
                    })
                    .to_string();
                    match ports.store().reject_llm_attempt_reply(
                        &attempt.attempt_id,
                        &refusal,
                        None,
                        now,
                    ) {
                        Ok(FenceOutcome::Applied(_)) => {
                            self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                            return true;
                        }
                        Ok(FenceOutcome::Lost) => return false,
                        Err(settle_error) => {
                            eprintln!(
                                    "[{PREFRONTAL_MODULE_ID}] WARN: could not settle consult attempt {} after scope_owner_mismatch: {settle_error}",
                                    attempt.attempt_id
                                );
                            return false;
                        }
                    }
                }
            }
            // A missing stop reply must not keep the attempt canceling forever.
            let grace_at = now.saturating_add(CONSULT_CANCEL_GRACE_MS);
            attempt_write_applied(
                &attempt.attempt_id,
                "mark_cancel_attempted",
                ports.store().mark_cancel_attempted(
                    &attempt.attempt_id,
                    grace_at,
                    if stop_confirmed
                        || (cancel.is_ok() && harvest == TerminalConsultHarvest::RefusedFinal)
                    {
                        grace_at
                    } else {
                        now.saturating_add(1_000)
                    },
                    now,
                ),
            );
            return false;
        }
        let disposition = if stop_confirmed {
            ProbeDisposition::NoMatchingRun
        } else {
            cancel_grace_probe_disposition(&status, now)
        };
        // The harvest above may have just recorded the provider's own error on the
        // row (a permanent entitlement refusal, say). Resolving from the record this
        // driver was handed would read the pre-harvest row, replay the frozen
        // payload at the same strike, and overwrite the actionable cause with the
        // generic grace label. Resolve from the row as it is now; an
        // unreadable row waits for the next pass.
        let current = match ports.store().get_llm_attempt_lean(&attempt.attempt_id) {
            Ok(Some(current)) => current,
            Ok(None) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: cancel-grace attempt disappeared for {}",
                    attempt.attempt_id
                );
                return false;
            }
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: cancel-grace attempt reread failed for {}: {error}",
                    attempt.attempt_id
                );
                return false;
            }
        };
        let defer_until_grace = (stop_confirmed
            || already_harvested_interrupt
            || matches!(
                harvest,
                TerminalConsultHarvest::FinalWithoutReply | TerminalConsultHarvest::RefusedFinal
            ))
            && current.state == attempt.state
            && current.session_id == attempt.session_id
            && turn_identity(&current) == turn_identity(attempt);
        let attempt = &current;
        let grace_at = attempt.cancel_grace_at.unwrap_or(now);
        if now < grace_at {
            let rescheduled = if defer_until_grace {
                // Check runner status at expiry even if the reply is already settled.
                // A concurrent continuation must keep its own, earlier probe.
                if attempt.next_action_at == grace_at {
                    return false;
                }
                ports.store().defer_cancel_grace_probe(attempt, grace_at)
            } else {
                ports.store().reschedule_llm_attempt(
                    &attempt.attempt_id,
                    now.saturating_add(1_000).min(grace_at),
                    now,
                )
            };
            attempt_write_applied(&attempt.attempt_id, "reschedule_llm_attempt", rescheduled);
            return false;
        }

        // A terminal interruption has its own replay allowance. Use the current
        // run status, since the recorded error may belong to a prior run in the session.
        let interrupted = status
            .as_ref()
            .is_ok_and(|status| status.state == Some(LlmRunnerLineageRunState::Interrupted));
        let (code, message) = match disposition {
            ProbeDisposition::ConfirmedTerminal if interrupted => (
                prefrontal_base::worker_liveness::INTERRUPTED_RUN_GRACE_CODE,
                "cancel grace expired after the runner interrupted the run before it produced a usable result",
            ),
            ProbeDisposition::ConfirmedTerminal => (
                "cancel_grace_terminal_without_result_superseded",
                "cancel grace expired after a terminal substrate run produced no usable result",
            ),
            ProbeDisposition::NoMatchingRun => (
                "cancel_grace_missing_run_superseded",
                "cancel grace expired after the substrate reported no matching run",
            ),
            ProbeDisposition::Active => (
                "cancel_grace_active_run_superseded",
                "cancel grace expired while the substrate run still reported active",
            ),
            ProbeDisposition::Unknown => (
                "cancel_grace_unqueryable_run_superseded",
                "cancel grace expired while the substrate run was unqueryable",
            ),
        };
        let mut error_value = json!({
            "code": code,
            "message": message,
            "probe_disposition": format!("{disposition:?}"),
            "attempt_id": attempt.attempt_id,
            "run_id": status.as_ref().ok().and_then(|status| status.run_id.as_deref()),
        });
        if spec_gather {
            if let Err(error) = &status {
                error_value["provider"] = spec_gather_runner_error(error);
            }
        }
        // Every terminal outcome carries the tokens the run spent beside its cause.
        if let Some(usage) = stored_attempt_usage(attempt) {
            error_value["input_tokens"] = json!(usage.input_tokens);
            error_value["output_tokens"] = json!(usage.output_tokens);
            error_value["reasoning_tokens"] = json!(usage.reasoning_tokens);
        }
        let error_json = error_value.to_string();
        let Some(consult) = ports
            .store()
            .get_consult(&attempt.consult_id)
            .ok()
            .flatten()
        else {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: cancel-grace consult disappeared for {}",
                attempt.attempt_id
            );
            return false;
        };
        match self.resolve_canceling_after_grace(
            ports.as_ref(),
            &consult,
            attempt,
            &error_json,
            now,
        ) {
            Ok(Some(_)) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] cancel-grace sweep resolved attempt_id={} disposition={disposition:?}",
                    attempt.attempt_id
                );
                self.kick_consult(ports.as_ref(), attempt.consult_id.clone());
                true
            }
            Ok(None) => false,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: cancel-grace replacement failed for {}: {}",
                    attempt.attempt_id, error.message
                );
                false
            }
        }
    }
}

/// The provider's own evidence inside a recorded attempt error, for the rate-limit
/// classifier only.
///
/// Consult harvests nest the provider's structured error under `provider`; every
/// other field is this module's own narrative. That narrative must not reach the
/// classifier: the `member_no_output` detail names a rate limit as one POSSIBLE
/// cause of an empty reply, and reading our own prose back as provider evidence
/// would install a quota wall on a route that merely returned nothing.
/// Legacy quota-refusal rows based on assistant text are not provider evidence.
pub fn rate_limit_evidence(error: &Value) -> Option<&Value> {
    error.get("provider").filter(|value| {
        value.is_object()
            && !prefrontal_base::llm_runner_consumer::provider_message::is_runner_resume_refusal(
                error,
            )
    })
}

/// The `code` an attempt error carries, or a truncated message when it has none.
/// This is what routing stores as the decision's `outcome_error` and scans for its
/// own local-network and content-policy signatures, so it must stay short and
/// stable rather than carry a whole provider body.
pub fn attempt_error_label(error: Option<&Value>) -> Option<String> {
    const MAX_LABEL_CHARS: usize = 200;
    let error = error?;
    if let Some(provider) =
        rate_limit_evidence(error).filter(|provider| provider["provider_code"] == "request_invalid")
    {
        return prefrontal_base::llm_runner_consumer::describe_broca_run_error(provider)
            .map(|label| label.chars().take(MAX_LABEL_CHARS).collect());
    }
    error
        .get("code")
        .and_then(Value::as_str)
        .or_else(|| error.get("message").and_then(Value::as_str))
        .or_else(|| error.get("detail").and_then(Value::as_str))
        .map(|label| label.chars().take(MAX_LABEL_CHARS).collect::<String>())
        .filter(|label| !label.trim().is_empty())
}

/// Translate a settled consult attempt into the outcome routing records against the
/// decision that chose its route.
///
/// A decoder refusal of the model's reply is a `ContractError`: recorded for output
/// quality, not route availability. A provider quota or rate-limit signal carries a horizon worth
/// installing; a terminal run that produced nothing inside its window is an `Error`
/// because the model did not finish; a cancelled consult is `Cancelled` because the
/// route was never given its chance. Anything else terminal is reported as a
/// `SessionError`: the run ended without usable output and the surviving evidence is
/// substrate-shaped (transport loss, provider outage, an unreadable run).
pub fn consult_route_outcome_for_terminal(
    state: LlmAttemptState,
    error_json: Option<&str>,
    now: i64,
) -> Option<(RouteOutcome, Option<String>)> {
    if state == LlmAttemptState::Replied {
        return Some((RouteOutcome::Completed, None));
    }
    if !matches!(
        state,
        LlmAttemptState::Failed | LlmAttemptState::Dead | LlmAttemptState::Canceled
    ) {
        return None;
    }
    let error = error_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok());
    let label = attempt_error_label(error.as_ref());
    let code = error
        .as_ref()
        .and_then(|error| error.get("code"))
        .and_then(Value::as_str);
    if error.as_ref().is_some_and(
        prefrontal_base::llm_runner_consumer::provider_message::is_runner_resume_refusal,
    ) || code.is_some_and(prefrontal_base::routing_wait::account_refusal_code)
        || code == Some("request_invalid")
        || error
            .as_ref()
            .and_then(rate_limit_evidence)
            .is_some_and(|provider| provider["provider_code"] == "request_invalid")
    {
        return Some((RouteOutcome::Interrupted, label));
    }
    if code.is_some_and(|code| MODEL_OUTPUT_REFUSAL_CODES.contains(&code))
        || prefrontal_base::structured_output::recorded_invalid_submission(error_json).is_some()
    {
        return Some((RouteOutcome::ContractError, label));
    }
    if provider_error_is_permanent(error_json) {
        return Some((RouteOutcome::Error, label));
    }
    // An exhausted provider account says nothing about the model route: other accounts
    // on it may still have room. `interrupted` is ignored by the model-health
    // streak; report_consult_route_outcomes sends any account reset separately.
    if account_scoped_limit_in(error.as_ref().and_then(rate_limit_evidence)).is_some()
        || rate_limit_error_sources(error.as_ref().and_then(rate_limit_evidence))
            .iter()
            .any(|value| prefrontal_base::routing_wait::terminal_account_limit(value))
    {
        return Some((RouteOutcome::Interrupted, label));
    }
    let (signal_input, _diagnostic) =
        structured_rate_limit_signal(error.as_ref().and_then(rate_limit_evidence));
    if let Some(signal) = capture_rate_limit_signal(&signal_input, now) {
        return match signal.kind {
            // An overload is the provider being busy, not this account being out of
            // budget: it belongs with the other substrate-shaped terminals below.
            RateLimitKind::Overloaded => Some((RouteOutcome::SessionError, label)),
            // Routing accepts `quota_exhausted` only with a positive retry, so a
            // horizon under a second (a provider's `retry_after_ms: 800`) rounds up
            // to one second instead of down to a zero routing refuses.
            RateLimitKind::QuotaExhausted | RateLimitKind::RateLimited => Some((
                RouteOutcome::QuotaExhausted {
                    retry_after_secs: (signal.cooldown_until.saturating_sub(now).max(0) as u64)
                        .div_ceil(1_000)
                        .max(1),
                },
                label,
            )),
        };
    }
    if code == Some(GRACE_DEADLINE_EXHAUSTED_CODE) {
        return Some((RouteOutcome::Error, label));
    }
    if state == LlmAttemptState::Canceled {
        return Some((RouteOutcome::Cancelled, label));
    }
    Some((RouteOutcome::SessionError, label))
}

/// True when a recorded attempt error carries a verdict of class `permanent`,
/// either from the provider (`provider.class`: the request shape itself was
/// refused) or from this module (top-level `class`: the reply parsed but the
/// decoder refused it). In both cases the same frozen bytes can never succeed
/// on replay, so the cancel-grace resolver must not replay them.
pub fn provider_error_is_permanent(error_json: Option<&str>) -> bool {
    error_json
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .filter(|error| {
            !prefrontal_base::llm_runner_consumer::provider_message::is_runner_resume_refusal(error)
        })
        .and_then(|value| {
            value
                .get("provider")
                .and_then(|provider| provider.get("class"))
                .or_else(|| value.get("class"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .is_some_and(|class| class == "permanent")
}

pub fn cancel_grace_resolution(phase: ConsultPhase) -> Option<CancelGraceResolution> {
    use ConsultPhase as Phase;

    match phase {
        Phase::Classify
        | Phase::Gather
        | Phase::Plan
        | Phase::Merge
        | Phase::Synthesize
        | Phase::Discuss => Some(CancelGraceResolution::ReplaceAtSameStrike),
        // Fanout owns slots rather than a single linear successor. Its driver must
        // see a failed leaf to re-arm the affected slot with its normal ladder.
        Phase::Fanout => Some(CancelGraceResolution::ReenterPhaseLadder),
        Phase::Clarify
        | Phase::AwaitChildren
        | Phase::Approval
        | Phase::Acquire
        | Phase::MintPending
        | Phase::Mint
        | Phase::Dispatch
        | Phase::Close
        | Phase::Done
        | Phase::Failed
        | Phase::Superseded => None,
    }
}

#[cfg(any(test, feature = "test-support"))]
pub const LADDER_ATTEMPT_KINDS: [ConsultPhase; 7] = [
    ConsultPhase::Classify,
    ConsultPhase::Gather,
    ConsultPhase::Plan,
    ConsultPhase::Fanout,
    ConsultPhase::Discuss,
    ConsultPhase::Merge,
    ConsultPhase::Synthesize,
];

/// How many due consult attempts (or late-verdict probes) one recovery pass works on
/// at once. Each can wait up to ten seconds on a Broca probe and again on a send;
/// worked one after another, a page of slow attempts held the pass for minutes.
/// Working several at once shortens the pass, and a small fixed limit keeps that
/// from becoming a burst of Broca calls. In the due lane the limit counts consults,
/// not attempts: due attempts of one consult still run one after another.
pub const DUE_ATTEMPT_RECOVERY_CONCURRENCY: usize = 4;

/// How many times late-verdict recovery releases one probe for a later pass before it
/// finishes the probe with an outcome naming what never became known.
pub const LATE_VERDICT_RETRY_CAP: i64 = 10;

/// The n-th release of a late-verdict probe waits n times this long before the next
/// probe, so the release that finishes the probe comes about 45 minutes after the
/// first probe: well past a Broca restart (about 40 seconds) and long enough for a
/// slow member run to finish.
pub const LATE_VERDICT_RETRY_STEP_MS: i64 = 60_000;

/// What one late-verdict probe learned from the LLM runner (Broca) about a member's run.
///
/// A read that failed or timed out learned nothing, and a run that is still going has
/// not answered yet; both are kept apart from a run that ended without completing,
/// which is an observed outcome. A read Broca refuses as permanently failing will not
/// succeed on retry, but it still observed nothing about the answer.
#[derive(Debug, PartialEq)]
pub enum LateVerdictRead {
    Completed(Option<String>),
    StillRunning,
    EndedWithoutVerdict,
    Unreadable(String),
    PermanentlyUnreadable(String),
}

/// Broca's refusal of a session read whose history it can no longer reach: the
/// session's transcript is gone, so the member's answer can never be read.
pub const BROCA_HISTORY_UNREACHABLE: &str = "history_unreachable";
/// Broca's refusal when it cannot open a session's history; `detail.class` says
/// whether trying again can help.
pub const BROCA_OPEN_FAILED: &str = "open_failed";
/// The `detail.class` Broca gives a refusal that will fail the same way every time.
pub const BROCA_PERMANENT_CLASS: &str = "permanent";

/// Classify a run state Broca reported for a run that is not `completed`. An active or
/// paused run may still answer. A future state or missing observation does not prove an end.
pub fn late_verdict_read_from_state(state: Option<LlmRunnerLineageRunState>) -> LateVerdictRead {
    match state {
        Some(
            LlmRunnerLineageRunState::Active
            | LlmRunnerLineageRunState::Paused
            | LlmRunnerLineageRunState::Unrecognized,
        )
        | None => LateVerdictRead::StillRunning,
        _ => LateVerdictRead::EndedWithoutVerdict,
    }
}

/// Classify a failed Broca read of a member's result, by the refusal's typed code and
/// detail only; message text is never parsed.
///
/// - `history_unreachable`: the session's history is gone, an observed absence.
/// - `open_failed` with `detail.class` `permanent`: retrying cannot help, but nothing
///   was observed, so it is a permanent read failure rather than an absence.
/// - anything else, including every other refusal code, a transport error or an
///   undecodable reply: an unreadable read that a later pass retries.
pub fn late_verdict_read_from_error(error: LlmRunnerConsumerError) -> LateVerdictRead {
    if let LlmRunnerConsumerError::Module { code, detail, .. } = &error {
        if code == BROCA_HISTORY_UNREACHABLE {
            return LateVerdictRead::EndedWithoutVerdict;
        }
        let class = detail
            .as_ref()
            .and_then(|detail| detail.get("class"))
            .and_then(Value::as_str);
        if code == BROCA_OPEN_FAILED && class == Some(BROCA_PERMANENT_CLASS) {
            return LateVerdictRead::PermanentlyUnreadable(error.to_string());
        }
    }
    LateVerdictRead::Unreadable(error.to_string())
}

/// Report a consult read that failed where the caller would otherwise skip or decide.
///
/// A failed store read says nothing about the row: it is not "absent", "empty" or
/// "not ready". Callers report it here and leave the consult for a later pass, so a
/// transient store error can neither terminalize a live consult nor hide silently.
pub fn report_unknown_consult_read(read: &str, consult_id: &str, error: &dyn std::fmt::Display) {
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] WARN: consult {read} read failed for {consult_id}; leaving it for a later pass: {error}"
    );
    #[cfg(any(test, feature = "test-support"))]
    if prefrontal_base::test_mode::active() {
        UNKNOWN_CONSULT_READS.with(|reads| {
            reads
                .borrow_mut()
                .push((read.to_owned(), consult_id.to_owned()))
        });
    }
}

/// Drain the `(read, consult_id)` pairs `report_unknown_consult_read` saw on this thread.
#[cfg(any(test, feature = "test-support"))]
pub fn take_unknown_consult_reads_for_test() -> Vec<(String, String)> {
    UNKNOWN_CONSULT_READS.with(|reads| std::mem::take(&mut *reads.borrow_mut()))
}
