//! Runtime drivers that coordinate passes across features.

use super::{
    ask_claim_release_after_dispatch, build_proceed_snapshot_text, is_veto_window_elapsed,
    ManagerRuntime, ASK_DELIVERY_PASS_LIMIT, ASK_OWNER_REVIVAL_GRACE_MS, PREFRONTAL_MODULE_ID,
};
use crate::clock::now_ms;
use crate::op_error::ManagerOpError;
use crate::task_lifecycle::work_settlement_items::{
    settlement_claim_owner_is_live, settlement_effect_evidence,
};
use crate::worker_liveness::worker_liveness_service_watch::quiet_hours_contains_now;
use prefrontal_core::ask::{
    store::AskStore,
    types::{AskRecipientKind, AskRequest},
};
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;

impl ManagerRuntime {
    /// Let an end-to-end test run one status sweep and the recovery drains without
    /// waiting for their timers. Production runs these on independent cadences.
    pub(super) async fn run_sweep_op(self: &Arc<Self>) -> Result<Value, ManagerOpError> {
        self.run_status_sweep().await?;
        let now = now_ms();
        self.checkouts
            .recover_worktree_pool_rows(self.as_ref(), now)
            .await;
        self.checkouts
            .maintain_worktree_pool(self.clone(), now)
            .await;
        self.run_rooms_deadline_sweep(now).await;
        // The drains retain large liveness futures. Keep them out of the
        // management request's nested poll frames, which share a worker stack.
        Box::pin(self.run_drain_steps(true)).await;
        // One settled-create recovery pass too, as the 30 s recovery loop runs: it
        // alone re-drives a starting task's first send after a runner that stays
        // listed refused its plan, so a forced sweep reaches that retry as well.
        Box::pin(self.run_settled_create_recovery()).await;
        Ok(json!({ "ok": true }))
    }

    /// Act on Broca run events for worker sessions as they arrive instead of at the
    /// next status sweep: read the status of each session an event asked about, and
    /// record progress as the run's latest sign of life.
    ///
    /// Each batch of wakes runs as the `broca_run_event_wakes` cadence pass: a panic
    /// while handling one batch is logged and counted, and the loop goes back to
    /// waiting for the next wake instead of ending (which would silently stop all
    /// run-event wakes until restart). The next clean batch ends the panic streak.
    pub async fn serve_broca_run_event_wakes(self: &Arc<Self>) {
        loop {
            self.core_ctx.broca_run_events.workers_woken().await;
            let batch = async {
                #[cfg(any(test, feature = "test-support"))]
                if self.take_injected_run_event_batch_panic() {
                    panic!("injected run-event wake batch panic");
                }
                let (polls, progress) = self.core_ctx.broca_run_events.take_worker_wakes();
                for (session_id, run_id) in progress {
                    self.work
                        .note_broca_run_progress(&session_id, &run_id)
                        .await;
                }
                for (session_id, provider_id) in polls {
                    let rt = Arc::clone(self);
                    let global = Arc::clone(&self.work.status_poll_semaphore);
                    let per_runner = self.work.runner_poll_sem(&session_id, &provider_id);
                    tokio::spawn(prefrontal_core::write_ledger::store_labelled(
                        "manager.broca_run_event",
                        async move {
                            let _runner = per_runner.acquire_owned().await;
                            let _permit = global.acquire_owned().await;
                            crate::bus::broca_run_events::read_as(
                                "worker_event",
                                rt.work.poll_one_session(
                                    rt.owned_work_ports(),
                                    &session_id,
                                    &provider_id,
                                ),
                            )
                            .await;
                        },
                    ));
                }
            };
            self.run_cadence_pass("broca_run_event_wakes", batch).await;
        }
    }

    pub(super) async fn run_ask_silence_pass(self: &Arc<Self>, now: i64) {
        if let Err(error) = self.store.enqueue_stale_user_ask_nudges(now) {
            tracing::warn!(%error, "stale user ask nudge enqueue failed");
        }
        if !self.silence_loops_enabled() {
            // No plugin runs these loops anymore: with the gate still off (e.g. an old plugin
            // build that never turns it on) there is NO delivery path at all.
            // Surface that loudly (hourly) when there is real work waiting, instead of silence.
            use std::sync::atomic::Ordering;
            let last = self.last_gate_off_warn_at.load(Ordering::Relaxed);
            if now.saturating_sub(last) >= 60 * 60_000 {
                if let Ok(asks) = AskStore::list_answered_unconsumed(self.store.as_ref(), None) {
                    let waiting = asks
                        .iter()
                        .filter(|a| {
                            a.recipient_kind == AskRecipientKind::User
                                || (a.recipient_kind == AskRecipientKind::ParentSession
                                    && a.blocking
                                    && a.task_id.is_some())
                        })
                        .count();
                    if waiting > 0 {
                        self.last_gate_off_warn_at.store(now, Ordering::Relaxed);
                        eprintln!(
                            "[ask] WARN: ask delivery loops are disabled in the store (manager_cadence_config silence_loops = 0), so {waiting} answered ask(s) are not being delivered; boot normally sets it to 1"
                        );
                    }
                }
            }
            return;
        }
        self.work.deliver_answered_user_asks(now).await;
        self.work.deliver_provider_consent_notices(now).await;
        self.deliver_tool_permission_notices().await;
        self.prune_sidekick_artifacts();
        self.work
            .revive_dead_owner_parent_answers(self.owned_work_ports(), now)
            .await;
        if let Err(error) = AskStore::prune_expired_owner_leases(
            self.store.as_ref(),
            now.saturating_sub(ASK_OWNER_REVIVAL_GRACE_MS),
        ) {
            eprintln!("[ask] prune expired owner leases failed: {error}");
        }
    }

    /// Rehydrate in-flight tasks from the durable store on MODULE boot: the durable
    /// store survived but the in-memory candidacy + slot counts are gone. This reseeds them
    /// so the cadence loops drive every task forward. Returns (reattached, requeued).
    ///
    /// Disposition by persisted state:
    ///   - running/detached_running WITH a session → REATTACH: force-acquire its slot (it
    ///     is in-flight regardless of the current limit), seed candidacy as Active; the
    ///     slow sweep then polls the real host status (idle→gate→complete, absent→crash).
    ///   - pending/queued WITHOUT a session → REQUEUE: the promote pass starts it FIFO.
    ///   - starting / completing (mid-flight at crash) → REQUEUE/REATTACH by best signal;
    ///     the reconcile + gate loops re-drive them (create-reconcile by title resolves a
    ///     lost-ack create; a re-run completion is idempotent via effect dedup).
    pub fn task_lifecycle_rehydrate_on_boot(&self) -> Result<(usize, usize), ManagerOpError> {
        for (token, raw) in self
            .store
            .pending_work_settlements()
            .map_err(ManagerOpError::store)?
        {
            let recovery: Value = serde_json::from_str(&raw).map_err(ManagerOpError::store)?;
            if !settlement_claim_owner_is_live(&self.store, &recovery) {
                let evidence = settlement_effect_evidence(
                    &recovery,
                    "settlement owner exited; recovered on core boot without recording success",
                );
                if self
                    .store
                    .fail_work_settlement(&token, &evidence.to_string())
                    .map_err(ManagerOpError::store)?
                {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] settlement_partial_git_effect: released interrupted claim {token}; retained refs rechecked: {evidence}");
                }
            }
        }
        // A list error must FAIL boot (not return (0,0), which would strand every previously-
        // running task + leak its slot). rehydrate is idempotent, so the daemon restart re-runs it.
        let now = now_ms();
        let _ = self
            .campaign
            .reseed_spec_dispatch_reprobes(self.campaign_ports(), now)?;
        let tasks = self
            .store
            .list_non_terminal_tasks()
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        self.rehydrate_boot_tasks(tasks, now)
    }

    pub async fn proceed_elapsed_user_asks(&self, now: i64) {
        if !self.take_sleeps_off_user_countdowns(now).await {
            return;
        }
        let candidates = match self
            .store
            .due_user_veto_request_ids(now, ASK_DELIVERY_PASS_LIMIT)
        {
            Ok(ids) => ids,
            Err(e) => {
                eprintln!("[ask] due_user_veto_request_ids failed: {e}");
                return;
            }
        };

        let mut by_directory: HashMap<String, Vec<(AskRequest, Option<i64>)>> = HashMap::new();
        for id in candidates {
            let Ok(Some(ask)) = AskStore::get(self.store.as_ref(), &id) else {
                continue;
            };
            let Ok(Some((ask, form))) = self.ask_delivery_snapshot(&ask) else {
                continue;
            };
            if !is_veto_window_elapsed(&ask, now)
                || ask.answered_at.is_some()
                || ask.auto_proceeded_at.is_some()
                || ask.canceled_at.is_some()
            {
                continue;
            }
            let Some(directory) = self.work.ask_head_project_root(&ask) else {
                continue;
            };
            by_directory
                .entry(directory)
                .or_default()
                .push((ask, form.as_ref().map(|form| form.revision)));
        }
        if by_directory.is_empty() {
            return;
        }

        let mut ready = Vec::new();
        let mut registered = Default::default();
        for (directory, asks) in by_directory {
            let Some(view) = self
                .core_ctx
                .core_config
                .delivered_or_persons(std::path::Path::new(&directory), &mut registered)
                .await
            else {
                tracing::warn!("No project settings for ask cadence");
                continue;
            };
            match crate::worker_liveness::worker_liveness_service_watch::quiet_hours_in(&view)
                .and_then(|q| quiet_hours_contains_now(now, q.as_ref()))
            {
                Ok(true) => {
                    for (ask, _) in &asks {
                        crate::log_throttle::throttled!(info, "ask.default_waits.quiet_hours", ask.request_id; ask = %ask.request_id, "A question's time is over; its default waits for the end of the quiet hours");
                    }
                }
                Ok(false) => ready.extend(asks),
                Err(e) => {
                    eprintln!("[ask] quiet-hours config read failed for {directory}: {e}");
                    continue;
                }
            }
        }
        if ready.is_empty() {
            return;
        }
        if let Some(hold_ms) = self.elapsed_ask_hold_ms(now).await {
            ready.retain(|(ask, _)| {
                let goes_ahead = is_veto_window_elapsed(ask, now.saturating_sub(hold_ms));
                if !goes_ahead {
                    let at_most_minutes = (hold_ms != i64::MAX).then_some(hold_ms / 60_000);
                    crate::log_throttle::throttled!(info, "ask.default_waits.person_there", ask.request_id; ask = %ask.request_id, ?at_most_minutes, "A question's time is over; its default waits because somebody may be at the computer to answer it");
                }
                goes_ahead
            });
        }

        for (ask, revision) in ready {
            let mut has_visible_banner = false;
            let mut banner_read_failed = false;
            for kind in [
                crate::push_sender::PushKind::Delivery,
                crate::push_sender::PushKind::ThreadUpdate,
            ] {
                match self
                    .store
                    .ask_has_accepted_push(&ask.request_id, kind.as_str())
                {
                    Ok(accepted) => has_visible_banner |= accepted,
                    Err(error) => {
                        eprintln!(
                            "[ask] accepted push read failed for {}: {error}; deferring auto-proceed",
                            ask.request_id
                        );
                        banner_read_failed = true;
                        break;
                    }
                }
            }
            if banner_read_failed {
                continue;
            }
            let claimed = match self
                .store
                .proceed_elapsed_veto(&ask.request_id, now, revision)
            {
                Ok(v) => v,
                Err(e) => {
                    eprintln!(
                        "[ask] proceed_elapsed_veto failed for {}: {e}",
                        ask.request_id
                    );
                    continue;
                }
            };
            let Some(snapshot) = claimed else {
                continue;
            };
            if has_visible_banner {
                self.push_ask(&ask, crate::push_sender::PushKind::AskResolved, now, now)
                    .await;
            }
            let outcome = self
                .work
                .dispatch_ask_wake(&ask, build_proceed_snapshot_text(&ask, &snapshot))
                .await;
            if ask_claim_release_after_dispatch(&outcome) {
                if let Err(e) = self.store.clear_auto_proceeded_at_revision(
                    &ask.request_id,
                    snapshot.round.map(|_| snapshot.revision),
                ) {
                    eprintln!(
                        "[ask] clear_auto_proceeded failed for {}: {e}",
                        ask.request_id
                    );
                }
            }
        }
    }
}
