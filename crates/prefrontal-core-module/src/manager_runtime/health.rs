use std::borrow::Borrow;

use super::*;

#[cfg(test)]
mod tests;

/// The delivery-backlog verdict's count: unsettled critical intents older than
/// the age floor (young rows are routine transit), leaving out deliveries the
/// Pi harness just reported as queued behind a running turn within the wait ceiling
/// (they land when the turn reaches them, and their report lapses if that stops
/// being true).
/// A re-probe released from a quota wait starts its backlog age at dispatch,
/// not when the wait was created. It is stuck if that age exceeds the floor.
fn critical_unsettled_past_floor(
    rows: &[prefrontal_core::effects::store::UnsettledCriticalIntentRow],
    host_queued: &HashSet<&str>,
    now: i64,
) -> usize {
    rows.iter()
        .filter(|row| now.saturating_sub(row.backlog_since) > CRITICAL_UNSETTLED_AGE_FLOOR_MS)
        .filter(|row| !host_queued.contains(row.effect_id.as_str()))
        .count()
}

impl ManagerRuntime {
    /// Refresh the store-derived health counters (recovery cadence). Failures are captured INTO
    /// the snapshot (surfacing as Degraded on the next probe) instead of failing the pass.
    #[cfg(any(test, feature = "test-support"))]
    pub fn refresh_health_store_snapshot(&self, now: i64) {
        let tasks = self.store.list_non_terminal_tasks().ok();
        self.refresh_health_store_snapshot_from(now, tasks.as_deref());
    }

    pub(super) fn refresh_health_store_snapshot_from(
        &self,
        now: i64,
        tasks: Option<&[impl Borrow<ManagerTaskRecord>]>,
    ) {
        let divergence = self.work.working_set.divergence_snapshot();
        let mut snap = HealthStoreSnapshot {
            writes_top: self.store.writes_top_snapshot(),
            computed_at: now,
            memory_store_divergence_total: divergence.total,
            memory_store_divergence_active: divergence.active,
            memory_store_divergence_latest: divergence.latest,
            memory_store_divergence_persistent: divergence.persistent,
            ..Default::default()
        };
        match self.store.count_unsettled_intents() {
            Ok(u) => {
                snap.sent_pending = u.sent_pending;
                snap.outcome_unknown = u.outcome_unknown;
                snap.sent_pending_critical = u.sent_pending_critical;
                snap.outcome_unknown_critical = u.outcome_unknown_critical;
                snap.waiting_on_run = u.waiting_on_run;
                snap.sent_pending_cosmetic = u.sent_pending_cosmetic;
                snap.outcome_unknown_cosmetic = u.outcome_unknown_cosmetic;
            }
            Err(e) => snap.store_error = Some(e.to_string()),
        }
        if snap.store_error.is_none() {
            match self.store.list_unsettled_critical_intents() {
                Ok(rows) => snap.critical_unsettled = rows,
                Err(e) => snap.store_error = Some(e.to_string()),
            }
        }
        if snap.store_error.is_none() {
            match self.store.list_owner_held_intents() {
                Ok(rows) => snap.owner_held = rows,
                Err(e) => snap.store_error = Some(e.to_string()),
            }
        }
        if snap.store_error.is_none() {
            match self.store.list_host_queued_intents() {
                Ok(rows) => snap.host_queued = rows,
                Err(e) => snap.store_error = Some(e.to_string()),
            }
        }
        if snap.store_error.is_none() {
            // Settled-throughput sibling: intents settled in the last 10 minutes. Settled rows
            // prune after SETTLED_INTENT_RETENTION_MS, which comfortably exceeds this window.
            match self
                .store
                .count_recently_settled_intents(now - HEALTH_SETTLED_WINDOW_MS)
            {
                Ok(count) => snap.settled_recent = count,
                Err(e) => snap.store_error = Some(e.to_string()),
            }
        }
        if snap.store_error.is_none() {
            match tasks {
                Some(tasks) => {
                    snap.completing = tasks
                        .iter()
                        .map(Borrow::borrow)
                        .filter(|t: &&ManagerTaskRecord| {
                            t.task_state.as_deref() == Some("completing")
                        })
                        .count();
                }
                None => snap.store_error = Some("non-terminal task snapshot unavailable".into()),
            }
        }
        if snap.store_error.is_none() {
            match self.store.room_health_counts(now) {
                Ok(counts) => {
                    snap.active_rooms = counts.active_rooms;
                    snap.quarantined_rooms_24h = counts.quarantined_rooms_24h;
                }
                Err(e) => snap.store_error = Some(e.to_string()),
            }
        }
        if snap.store_error.is_none() {
            match self.store.list_worktree_pool_slots(None) {
                Ok(slots) => {
                    snap.quarantined_pool_slots = slots
                        .iter()
                        .filter(|slot| slot.state == WorktreePoolState::Quarantined)
                        .count();
                    snap.quarantined_pending_guard_pool_slots = slots
                        .iter()
                        .filter(|slot| slot.state == WorktreePoolState::QuarantinedPendingGuard)
                        .count();
                }
                Err(e) => snap.store_error = Some(e.to_string()),
            }
        }
        if snap.store_error.is_none() {
            match self.store.active_computer_replacement() {
                Ok(replacement) => snap.replaced = replacement.map(|row| row.health_detail()),
                Err(e) => snap.store_error = Some(e.to_string()),
            }
        }
        let mut current = self
            .checkouts
            .health()
            .lock()
            .expect("health snapshot poisoned");
        snap.worktree_preservation_failures = current.worktree_preservation_failures.clone();
        snap.worktree_retention_notices = std::mem::take(&mut current.worktree_retention_notices);
        snap.worktree_skipped_untracked_notices =
            std::mem::take(&mut current.worktree_skipped_untracked_notices);
        snap.worktree_exhausted_notices = std::mem::take(&mut current.worktree_exhausted_notices);
        *current = snap;
    }

    /// Domain health for the daemon prober: ok unless a gauge crosses a stuck threshold.
    /// Distills the `status()` surface: a reply through the real dispatch path already
    /// proves liveness, so this only has to flag the WEDGED-BUT-ANSWERING states the
    /// prober cannot see from a round-trip: a handler stuck on one request, a completing
    /// backlog the recovery pass is not draining, or a deep unsettled-intent queue.
    /// Store read errors report degraded (a health probe must not mask a dying store).
    pub fn domain_health(&self) -> subc_client_rs::HealthReport {
        self.domain_health_assessment().report
    }

    pub fn domain_health_assessment(&self) -> crate::health_report::HealthAssessment {
        let mut assessment = self.domain_health_assessment_at(now_ms());
        if let Some(cause) = self.cadence_panics.augment_health(&mut assessment.report) {
            assessment.causes.push(cause);
        }
        if let Some(cause) = crate::lock_recovery::process().augment_health(&mut assessment.report)
        {
            assessment.causes.prioritize(cause);
        }
        assessment
    }

    /// `domain_health` against an explicit clock. The probe path uses the wall clock; tests
    /// inject one so snapshot-age and per-intent-age rendering are falsifiable without sleep.
    pub fn domain_health_at(&self, now: i64) -> subc_client_rs::HealthReport {
        self.domain_health_assessment_at(now).report
    }

    pub(super) fn domain_health_assessment_at(
        &self,
        now: i64,
    ) -> crate::health_report::HealthAssessment {
        use prefrontal_base::cause_answer::HealthCauses;
        use prefrontal_core::causes::{health, phrases::Names};
        use subc_client_rs::{HealthReport, HealthStatus};
        const COMPLETING_BACKLOG: usize = 5;

        let requests = self.request_liveness.snapshot();
        // Overdue is per method, not a flat age: an op that dispatches a model turn
        // inside the request is bounded by that turn's deadline, so a 65 s comment
        // review is work rather than a wedge. The snapshot still reports the oldest
        // in-flight request for observability; only the health verdict uses this.
        let overdue = self.request_liveness.oldest_overdue();

        // NEVER read the store here: the supervisor kills the module when health.check misses its
        // 5s deadline, and a health probe queued behind the busy single-writer store is exactly how
        // a CPU-loaded machine turned into supervisor kill + reconnect storm. The recovery cadence
        // precomputes these counters; a probe reads memory only.
        let snap = self
            .checkouts
            .health()
            .lock()
            .expect("health snapshot poisoned")
            .clone();

        let parked_flows = self
            .flows
            .flow_reconciler()
            .map(|r| r.health_snapshot())
            .unwrap_or_default();

        // Report the snapshot's own age, never a timestamp: readers don't do the
        // subtraction, so a 38-minute-old snapshot once went unnoticed.
        // `computed_at == 0` is boot (no pass yet): age is undefined.
        let snapshot_age_ms = if snap.computed_at == 0 {
            0
        } else {
            now.saturating_sub(snap.computed_at)
        };
        let snapshot_age_label = if snap.computed_at == 0 {
            None
        } else {
            Some(human_duration(snapshot_age_ms))
        };

        // Per-intent identity + age for every unsettled critical intent. Age is computed
        // against the intent's own created_at (NEVER against the snapshot time), so one
        // sample answers "has anything been here long" even though the rows settle-and-prune
        // in seconds.
        let host_queued = host_queued_waiting(&snap.host_queued, now, |session| {
            self.session_activity_reading(session)
                .map(|(state, _)| state == "idle")
        });
        let host_queued_info: Vec<String> = snap
            .host_queued
            .iter()
            .filter(|row| host_queued.contains(row.effect_id.as_str()))
            .map(|row| {
                format!(
                    "{} queued behind a running turn ({}s; {}s ceiling)",
                    row.effect_id,
                    now.saturating_sub(row.created_at) / 1_000,
                    HOST_QUEUED_MAX_WAIT_MS / 1_000,
                )
            })
            .collect();
        let critical_rows: Vec<Value> = snap
            .critical_unsettled
            .iter()
            .map(|row| {
                let mut value = json!({
                    "effectId": row.effect_id,
                    "status": row.status.as_str(),
                    "ageSeconds": now.saturating_sub(row.created_at) / 1_000,
                    "backlogAgeSeconds": now.saturating_sub(row.backlog_since).max(0) / 1_000,
                    "backlogSince": row.backlog_since,
                });
                if host_queued.contains(row.effect_id.as_str()) {
                    value["queuedBehindRunningTurn"] = json!(true);
                }
                if let Some(dispatched_at) = row.reprobe_dispatched_at {
                    value["reprobeDispatchedAt"] = json!(dispatched_at);
                } else if row.backlog_since > row.created_at {
                    value["routingRetryAt"] = json!(row.backlog_since);
                }
                value
            })
            .collect();
        let critical_past_floor =
            critical_unsettled_past_floor(&snap.critical_unsettled, &host_queued, now);
        // A wake held for a host is named with its directory and hold age (an INFO line each).
        // It turns health degraded only once it has outlived its bound, which the next
        // reconcile pass settles undelivered.
        let owner_held_lines: Vec<String> = snap
            .owner_held
            .iter()
            .map(|row| {
                format!(
                    "held {} ({}) for no host in {} for {}s",
                    row.effect_id,
                    row.effect_type,
                    row.directory,
                    now.saturating_sub(row.held_since) / 1_000
                )
            })
            .collect();
        let owner_held_past_bound: Vec<&prefrontal_core_store::OwnerHeldIntent> = snap
            .owner_held
            .iter()
            .filter(|row| {
                now.saturating_sub(row.held_since)
                    >= owner_hold_bound_for(&row.effect_type, row.task_id.as_deref())
            })
            .collect();
        let worktree_preservation_failures = snap
            .worktree_preservation_failures
            .iter()
            .filter(|row| row.affects_core_health())
            .map(|row| {
                json!({
                    "taskId": row.task_id,
                    "path": row.path,
                    "retryCount": row.retry_count,
                    "lastError": render_failure_detail(&row.last_error),
                })
            })
            .collect::<Vec<_>>();
        // Terminal rows are the visible record of preservations core gave up on:
        // never retried, never health-degrading, but still naming the task, the
        // checkout, and the exact remaining paths.
        let worktree_preservation_exhausted = snap
            .worktree_preservation_failures
            .iter()
            .filter(|row| row.terminal)
            .map(|row| {
                json!({
                    "taskId": row.task_id,
                    "path": row.path,
                    "retryCount": row.retry_count,
                    "terminalAt": row.terminal_at,
                    "lastError": render_failure_detail(&row.last_error),
                })
            })
            .collect::<Vec<_>>();
        let worktree_preservation_failure_detail = snap
            .worktree_preservation_failures
            .iter()
            .find(|row| row.affects_core_health())
            .map(|row| {
                format!(
                    "worktree preservation failed {} consecutive times for {}: {}",
                    row.retry_count,
                    row.task_id,
                    render_failure_detail(&row.last_error)
                )
            });

        // Memory only, like everything else here: the wake planner keeps these
        // entries and removes one as soon as that agent's probe answers again.
        let wake_probe_failures = self.wake_probe_failures_past_threshold(now);
        let wake_probe_failure_rows = wake_probe_failures
            .iter()
            .map(|(agent_id, failure)| {
                json!({
                    "agentId": agent_id,
                    "sessionId": failure.session_id,
                    "failingForSeconds": now.saturating_sub(failure.since_ms) / 1_000,
                    "oldestFireAgeSeconds": now.saturating_sub(failure.oldest_fire_created_at).max(0) / 1_000,
                    "cause": failure.cause,
                })
            })
            .collect::<Vec<_>>();

        let mut metrics = json!({
            "wakeStatusProbeFailures": wake_probe_failure_rows,
            "writesTopDomains": snap.writes_top,
            "parkedFlowInstances": parked_flows,
            "sentPendingIntents": snap.sent_pending,
            "waitingOnRunIntents": snap.waiting_on_run,
            "outcomeUnknownIntents": snap.outcome_unknown,
            "sentPendingCritical": snap.sent_pending_critical,
            "outcomeUnknownCritical": snap.outcome_unknown_critical,
            "sentPendingCosmetic": snap.sent_pending_cosmetic,
            "outcomeUnknownCosmetic": snap.outcome_unknown_cosmetic,
            "criticalUnsettledIntents": critical_rows,
            "criticalUnsettledPastFloor": critical_past_floor,
            "hostQueuedDeliveries": host_queued.len(),
            "hostQueuedDeliveryInfo": host_queued_info,
            "heldForNoHost": owner_held_lines,
            "heldForNoHostPastBound": owner_held_past_bound.len(),
            "settledIntentsLast10m": snap.settled_recent,
            "completingAwaitingRecovery": snap.completing,
            "trackedSessions": crate::session_lock!(self.work.candidacy, Candidacy).len(),
            "sessionLivenessTrackedSessions": self.session_liveness_emitter().tracked_session_count(),
            "activeSubstrateSubscriptions": self.core_ctx.subscription_hub.active_subscriptions(),
            "substrateSubscriptionResubscribes": self.core_ctx.subscription_hub.resubscribe_count(),
            "activeRooms": snap.active_rooms,
            "quarantinedRooms24h": snap.quarantined_rooms_24h,
            "quarantinedPoolSlots": snap.quarantined_pool_slots,
            "quarantinedPendingGuardPoolSlots": snap.quarantined_pending_guard_pool_slots,
            "memoryStoreDivergenceTotal": snap.memory_store_divergence_total,
            "memoryStoreDivergenceActive": snap.memory_store_divergence_active,
            "memoryStoreDivergenceLatest": snap.memory_store_divergence_latest,
            "worktreePreservationFailures": worktree_preservation_failures,
            "worktreeCacheDisposal": crate::worktree_runtime::cache_diagnostics::snapshot(),
            "outstandingRoomHints": self.rooms.outstanding_room_hint_count(),
            // The projects consumer can serve without the registry. Distinguish an
            // idle connection from one that has never been established, using only
            // the consumer's in-memory connection flag.
            "projectsRegistry": if self.projects_consumer().is_connected() { "reached" } else { "never-reached" },
            "storeCountersAgeMs": if snap.computed_at == 0 { json!(null) } else { json!(snapshot_age_ms) },
            "storeCountersAge": match snapshot_age_label.as_deref() {
                Some(label) => json!(label),
                None => json!(null),
            },
            "requests": requests,
        });
        // Assigned outside the literal above: the metrics object already sits near
        // the json! macro recursion limit, and one more nested entry tips it over.
        metrics["worktreePreservationExhausted"] = json!(worktree_preservation_exhausted);
        metrics["push_seals"] = self.push_auth.push_seals();

        // Keep all the findings in the same priority order as the summary,
        // even though the operator detail names only the highest one.
        let findings = [
            snap.store_error
                .is_some()
                .then(health::own_store_unreadable),
            overdue.is_some().then(health::request_slow),
            worktree_preservation_failure_detail
                .is_some()
                .then(health::task_folder_unsaved),
            (!parked_flows.is_empty()).then(|| {
                let names: std::collections::BTreeSet<_> =
                    parked_flows.iter().map(|flow| &flow.name).collect();
                let total = names.len();
                health::automation_conflict(Some(&Names::new(names, total)))
            }),
            (!wake_probe_failures.is_empty()).then(health::chat_state_unreadable),
            (snap.computed_at != 0 && !owner_held_past_bound.is_empty())
                .then(health::no_program_for_messages),
            (snap.computed_at != 0 && critical_past_floor > 0).then(health::messages_waiting),
            (snap.computed_at != 0 && snap.memory_store_divergence_active > 0)
                .then(health::work_records_differ),
            (snap.computed_at != 0 && snap.completing > COMPLETING_BACKLOG)
                .then(health::finished_work_waiting),
        ];
        let mut causes = HealthCauses::default();
        for cause in findings.into_iter().flatten() {
            causes.push(cause);
        }

        // Use the same priority order for the operator detail and the plain summary.
        let mut summary = crate::health_report::HEALTHY_SUMMARY;
        let detail = if let Some(err) = snap.store_error {
            // Say that the module could not check its saved state.
            summary = "Couldn't read its own store to check its health.";
            Some(format!("store read failed on last health pass: {err}"))
        } else if let Some((method, age_ms)) = overdue.as_ref() {
            // Say that a request has stopped responding.
            summary = "A request is taking much longer than expected.";
            Some(format!("request '{method}' unreplied for {age_ms}ms"))
        } else if let Some(detail) = worktree_preservation_failure_detail {
            // Say that the module is having trouble preserving an agent's work.
            summary = "Couldn't save a finished worker's checkout.";
            Some(detail)
        } else if let Some(instance) = parked_flows.first() {
            // Say that an automation is paused because its state conflicts.
            summary = "An automation is paused after a version conflict.";
            Some(format!(
                "generation_conflict: flow {} for {} parked at generation {}",
                instance.flow_id, instance.agent_id, instance.generation
            ))
        } else if let Some((agent_id, failure)) = wake_probe_failures.first() {
            // Say that some agents cannot be woken because their sessions are not answering.
            summary = "Agent wake-ups are held because a chat's status can't be read.";
            // Held wakes are tracked in memory by the planner, not by the store
            // snapshot, so they are reported even before the first snapshot pass.
            Some(format!(
                "wake delivery held for {} agent(s) by failing session status probes: {agent_id} ({}) failing for {}s, oldest held fire {}s old: {}",
                wake_probe_failures.len(),
                failure.session_id,
                now.saturating_sub(failure.since_ms) / 1_000,
                now.saturating_sub(failure.oldest_fire_created_at).max(0) / 1_000,
                failure.cause,
            ))
        } else if snap.computed_at == 0 {
            // Boot: no pass has run yet. Ok (boot recovery is async by design), noted in metrics.
            None
        } else if let Some(row) = owner_held_past_bound.first() {
            // Say that some wake notifications timed out while waiting for a host.
            summary = "Agent wake-ups timed out because no chat host was available.";
            Some(format!(
                "{} wake(s) held for no host past their bound (settling undelivered): oldest {} in {} held {}s",
                owner_held_past_bound.len(),
                row.effect_id,
                row.directory,
                now.saturating_sub(row.held_since) / 1_000
            ))
        } else if critical_past_floor > 0 {
            // Say that important deliveries have waited too long or are unconfirmed.
            summary = "Important messages to agents are queued up.";
            // The verdict flips only for intents past the age floor, but the detail still
            // renders EVERY unsettled critical intent (sub-floor rows included): the floor
            // decides the verdict, not what the reader gets to see. The two backlog addends render
            // separately, never as a bare sum: sent_pending and outcome_unknown have
            // different semantics, and a sum of different-semantics counters cannot be
            // thresholded (7 sent-but-pending plus 4 unknown would read as 11 of one kind).
            let backlog_rows = snap
                .critical_unsettled
                .iter()
                .filter(|row| {
                    now.saturating_sub(row.backlog_since) > CRITICAL_UNSETTLED_AGE_FLOOR_MS
                        && !host_queued.contains(row.effect_id.as_str())
                })
                .collect::<Vec<_>>();
            let sent_pending_backlog = backlog_rows
                .iter()
                .filter(|row| row.status == EffectStatus::SentPending)
                .count();
            let outcome_unknown_backlog = backlog_rows
                .iter()
                .filter(|row| row.status == EffectStatus::OutcomeUnknown)
                .count();
            let per_intent = snap
                .critical_unsettled
                .iter()
                .map(|row| {
                    format!(
                        "[{} {} {}s{}{}]",
                        row.effect_id,
                        row.status.as_str(),
                        now.saturating_sub(row.created_at) / 1_000,
                        if host_queued.contains(row.effect_id.as_str()) {
                            " queued behind a running turn"
                        } else {
                            ""
                        },
                        if let Some(dispatched_at) = row.reprobe_dispatched_at {
                            format!(
                                " re-probe dispatched at {} (backlog age {}s)",
                                dispatched_at,
                                now.saturating_sub(row.backlog_since).max(0) / 1_000
                            )
                        } else if row.backlog_since > row.created_at {
                            format!(
                                " routing retry at {} (backlog age {}s)",
                                row.backlog_since,
                                now.saturating_sub(row.backlog_since).max(0) / 1_000
                            )
                        } else {
                            String::new()
                        }
                    )
                })
                .collect::<Vec<_>>()
                .join(" ");
            Some(format!(
                "{} critical unsettled intents past the {}s floor (delivery backlog): {} sent_pending + {} outcome_unknown {per_intent}",
                critical_past_floor,
                CRITICAL_UNSETTLED_AGE_FLOOR_MS / 1_000,
                sent_pending_backlog,
                outcome_unknown_backlog,
            ))
        } else if snap.memory_store_divergence_active > 0 {
            // Say that the module's current task state does not match saved state.
            summary = "Its record of running work doesn't match what's saved.";
            // Health keys on the ACTIVE window (tasks still diverged after the
            // previous pass repaired them), not the boot-cumulative total and
            // not a single pass: a launch, revival, or finalize legitimately
            // leaves the store ahead of memory for one pass, so a single mismatch
            // would create a false alarm. The detail names the persisting task,
            // not the newest transient.
            Some(format!(
                "memory/store divergence active {} (boot total {}, latest: {})",
                snap.memory_store_divergence_active,
                snap.memory_store_divergence_total,
                snap.memory_store_divergence_persistent
                    .as_deref()
                    .or(snap.memory_store_divergence_latest.as_deref())
                    .unwrap_or("unknown entity")
            ))
        } else if snap.completing > COMPLETING_BACKLOG {
            // Say that some finished tasks are waiting too long to be finalized.
            summary = "Finished work is waiting to be recorded.";
            Some(format!(
                "{} tasks stuck completing (recovery not draining)",
                snap.completing
            ))
        } else {
            None
        };

        // Past the stale threshold the snapshot itself is the finding: the recovery cadence
        // refreshes it every tick, so this age means the counters are no longer trustworthy.
        // Prefix the WHOLE detail with a loud marker (a timestamp would require arithmetic;
        // the marker does the arithmetic for the reader).
        let detail = if snap.computed_at != 0 && snapshot_age_ms > HEALTH_SNAPSHOT_STALE_MS {
            // Say that the saved-state health information is no longer current.
            summary = "Its saved health snapshot is out of date.";
            causes.prioritize(health::health_outdated());
            let marker = format!("STALE-SNAPSHOT({}):", human_duration(snapshot_age_ms));
            Some(match detail {
                Some(inner) => format!("{marker} {inner}"),
                None => format!(
                    "{marker} store counters computed {} ago are no longer refreshing",
                    human_duration(snapshot_age_ms)
                ),
            })
        } else {
            detail
        };

        // Nothing is wrong on a replaced computer, so its status stays ok. A fault keeps its own words.
        let replaced = snap.replaced.filter(|_| detail.is_none());
        let report = HealthReport {
            status: if detail.is_some() {
                HealthStatus::Degraded
            } else {
                HealthStatus::Ok
            },
            detail: detail.or_else(|| replaced.clone()),
            metrics: Some(metrics),
            summary: None,
        }
        .with_summary(Some(replaced.unwrap_or_else(|| summary.into())));
        crate::health_report::HealthAssessment { report, causes }
    }
}
