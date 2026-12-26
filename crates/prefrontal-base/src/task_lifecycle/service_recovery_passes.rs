use crate::clock::now_ms;
use crate::heap_future::heap_future;
use crate::op_error::ManagerOpError;
use crate::task_lifecycle::work_delivery_items::BindOutcome;
use crate::task_lifecycle::work_delivery_items::InFlightGuard;
use crate::task_lifecycle::work_delivery_items::QueuedTask;
use crate::task_lifecycle::work_launch_items::initial_prompt_give_up;
use crate::task_lifecycle::work_launch_items::undeliverable_prompt_detail;
use crate::task_lifecycle::work_launch_items::InitialPromptGiveUp;
use crate::task_lifecycle::work_launch_items::COMPLETING_RECOVERY_DEADLINE_MS;
use crate::task_lifecycle::work_launch_items::COMPLETING_RECOVERY_GRACE_MS;
use crate::task_lifecycle::work_launch_items::WORKTREE_PREPARATION_LIMIT_MS;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::panic_cutpoint;
use crate::task_lifecycle::work_prompt_items::report_status_poll_join_failure;
use crate::task_lifecycle::work_prompt_items::task_session_directory;
use crate::task_lifecycle::work_prompt_items::SessionGoneConfirm;
use crate::task_lifecycle::work_prompt_items::TransitionResult;
use crate::task_lifecycle::work_service::WorkService;
use crate::work_run_state::runs_on_llm_runner;
use crate::worker_run_limits::WORKTREE_PREPARATION_STUCK;
use futures_util::StreamExt;
use prefrontal_core::manager::candidacy::is_completion_candidate;
use prefrontal_core::manager::candidacy::CandidateReason;
use prefrontal_core::manager::candidacy::HeldGate;
use prefrontal_core::manager::candidacy::SessionCandidacy;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::AlfonsoCoreStore;
use std::borrow::Borrow;
use std::sync::Arc;

/// Starts that one lap of the recovery takes further at the same time.
const STARTS_RECOVERED_AT_ONCE: usize = 8;

impl WorkService {
    /// Re-drive any `completing` row whose finalizer never reached terminal (a crash between
    /// the running→completing CAS and the terminal CAS, or a snapshot-write failure that left
    /// the row completing). Idempotent + race-free by construction (NOT by a timing threshold):
    /// the snapshot is write-once, the terminal CAS has exactly one winner, and the intent
    /// inserts re-arm a retired row but never duplicate (ON CONFLICT DO UPDATE), so even if the
    /// original (slow-but-alive) finalizer and this recovery both run, the result is written once
    /// and the intents inserted once. NOTE on result-text recency: unlike run_completion_path
    /// (which prefers the gate transcript over a lagging fresh read), recovery writes whatever its
    /// own fresh read returns: bounded by COMPLETING_RECOVERY_GRACE_MS (60s), within which a
    /// slow-but-alive finalizer is expected to win the snapshot first (result-text quality only;
    /// lifecycle is unaffected). Runs on boot + the slow cadence. Returns the number recovered.
    pub async fn task_lifecycle_run_completing_recovery(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
    ) -> usize {
        self.run_completing_recovery_inner(ports.clone(), false, None)
            .await
    }

    /// Boot variant: no live finalizer exists, so skip the cadence grace window and recover
    /// stranded `completing` rows immediately.
    pub async fn task_lifecycle_run_completing_recovery_on_boot(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
    ) -> usize {
        let Ok(tasks) = self
            .recovery_task_read(
                "task_lifecycle.completing_recovery",
                AlfonsoCoreStore::boot_completing_tasks,
            )
            .await
        else {
            return 0;
        };
        let tasks: Vec<_> = tasks.into_iter().map(Arc::new).collect();
        self.run_completing_recovery_inner(ports, true, Some(&tasks))
            .await
    }

    /// BOOT redrive of the session.deleted cascade outbox: re-run handle_session_deleted for every
    /// tombstone that outlived the last run (a crash between recording the tombstone and the
    /// cascade finishing). handle_session_deleted is idempotent (every child terminalize is a
    /// CAS), so re-running a partially-applied cascade is safe; clear the tombstone after. This is
    /// the durability backstop that keeps a `detached` child of a deleted parent from stranding.
    pub async fn task_lifecycle_drain_session_deleted_tombstones(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
    ) -> usize {
        let pending = match self.ctx.store.list_session_deleted_tombstones() {
            Ok(v) => v,
            Err(_) => return 0, // transient store error → the NEXT recovery-cadence tick (~30s) or boot retries (tombstones persist).
        };
        let mut drained = 0;
        for session_id in pending {
            // Clear ONLY on a durable-success cascade: a still-partial one (transient store error)
            // keeps the tombstone so the NEXT boot redrives it again. Idempotent either way.
            if self
                .handle_session_deleted(ports.as_ref(), &session_id)
                .await
            {
                let _ = self.ctx.store.clear_session_deleted_tombstone(&session_id);
                drained += 1;
            }
        }
        drained
    }

    pub async fn run_completing_recovery_inner(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        on_boot: bool,
        shared_tasks: Option<&[Arc<ManagerTaskRecord>]>,
    ) -> usize {
        let owned_tasks;
        let tasks = match shared_tasks {
            Some(tasks) => tasks,
            None => {
                owned_tasks = match Box::pin(
                    self.non_terminal_tasks_off_runtime("task_lifecycle.completing_recovery"),
                )
                .await
                {
                    Ok(tasks) => tasks,
                    Err(_) => return 0,
                };
                &owned_tasks
            }
        };
        let mut recovered = 0;
        for task in tasks {
            if task.task_state.as_deref() != Some("completing") {
                continue;
            }
            let task_id = task.background_task_id.clone();
            // Efficiency guard: skip if another recovery pass is already driving this row. Build the
            // RAII removal guard INSIDE the lock block: atomically with the insert, so no window
            // (not even a panic in the gap) leaves the id inserted but unguarded, which would strand
            // it forever (drains are fenced from completing, so no other owner would recover it).
            let _guard = {
                let mut set = self
                    .completing_recovery_in_flight
                    .lock()
                    .expect("recovery set poisoned");
                if !set.insert(task_id.clone()) {
                    continue;
                }
                InFlightGuard {
                    set: Arc::clone(&self.completing_recovery_in_flight),
                    id: task_id.clone(),
                }
            };
            let result = self
                .recover_one_completing(ports.as_ref(), task, on_boot)
                .await;
            drop(_guard);
            if result {
                recovered += 1;
            }
        }
        recovered
    }

    /// Recover ONE `completing` row to terminal. The row already holds the completion claim
    /// (it is `completing`), so this does NOT re-read the ask (the claim was the point of no
    /// return). It reuses the current snapshot or harvests a fresh transcript, then commits
    /// the result through the same terminal path. If neither a stored result nor a fresh
    /// transcript is available, it leaves the row `completing` for the next pass (so the result
    /// is written exactly once, by whoever reads a transcript first); never inventing an empty
    /// result. Returns whether it reached terminal this pass.
    pub async fn recover_one_completing(
        &self,
        ports: &dyn WorkPorts,
        listed: &ManagerTaskRecord,
        on_boot: bool,
    ) -> bool {
        // RE-READ the task FRESH (the listed snapshot is taken in run_completing_recovery, then
        // this runs after the grace + other tasks: the live finalizer may have terminalized it
        // since): compute the deadline from the CURRENT row, not a stale snapshot whose
        // time_updated fallback could be inflated. If it is no longer `completing`, the live
        // finalizer (or another recovery pass) already resolved it → skip. (Re-reading the TASK
        // ROW for completed_at is NOT the forbidden ask re-read; the claim is the point of no
        // return for the ASK only.)
        let task = match self.ctx.store.get_task(&listed.background_task_id) {
            Ok(Some(t)) if t.task_state.as_deref() == Some("completing") => t,
            Ok(Some(_)) | Ok(None) => return false, // already terminal / gone → nothing to recover
            Err(_) => return false,                 // transient read error → retry next pass
        };
        let task = &task;
        let provider_id = task.owner_provider_id.clone().unwrap_or_default();
        // BOUNDED exit: a completing row whose claim is older than the recovery deadline AND
        // that still cannot be snapshotted (no session, no stored result, no readable
        // transcript) must not loop forever: drains are fenced from `completing`, so no other
        // owner can resolve it. After the deadline, terminalize SnapshotFailed via the shared
        // terminal core, which wakes the parent as FAILED. The deadline measures against the
        // DURABLE claim timestamp (completed_at, stamped at the running→completing CAS), NOT
        // time_updated: any later write to the row would reset time_updated and defer the
        // deadline forever. Fall back to time_updated for rows claimed before this stamp existed.
        let claim_at = task.completed_at.unwrap_or(task.time_updated);
        let stuck_ms =
            now_ms() - claim_at - crate::task_lifecycle::runner_wait::completion_paused_ms(task);
        let past_deadline = stuck_ms >= COMPLETING_RECOVERY_DEADLINE_MS;

        let Some(session_id) = task.session_id.clone().filter(|s| !s.is_empty()) else {
            // `completing` + NO session is an INVARIANT VIOLATION (a claim only happens on a
            // running row that has a session): it is PROVABLY unrecoverable (no session to read a
            // result from), so do NOT hold its slot for the full deadline. Terminalize SnapshotFailed
            // IMMEDIATELY when the claim timestamp is durable (completed_at stamped at the
            // running→completing CAS); only fall back to the deadline for a legacy row whose claim
            // predates that stamp (completed_at is None → claim_at == time_updated, so wait out the
            // bound rather than terminalize on an unstamped row that might be mid-write).
            if task.completed_at.is_some() || past_deadline {
                return self
                    .finalize_terminal(
                        ports,
                        task,
                        TaskTransitionEvent::SnapshotFailed,
                        "snapshot_failed",
                        Some(
                            "completing task has no session (invariant violation, unrecoverable)"
                                .to_string(),
                        ),
                        false,
                    )
                    .await
                    .unwrap_or(false);
            }
            return false;
        };
        // Prefer an already-written result (write-once): if present, finalize will see it and
        // skip the snapshot clobber → terminalize with the stored text. (Always immediate: a
        // stored result means a finalizer already won the snapshot; we just drive it to terminal.)
        // A stored result with USABLE text → drive it to terminal. A stored row with
        // result_text = None is NOT usable (finalize_completed_task's NULL guard would return
        // Ok(false), leaving the row completing to loop to the deadline → snapshot_failed, LOSING
        // the result). snapshot_result rejects None at the write boundary, so this is defense-in-
        // depth (a future path / schema-NULL / manual edit): treat None as "no stored result" and
        // FALL THROUGH to the fresh-read path below rather than no-opping to the deadline.
        // The stored result must belong to THIS run: claim_follow_up keeps the prior run's
        // declaration for review and resets started_at, so a declaration snapshotted before
        // this run began is the old run's and would be promoted as the follow-up's answer.
        let run_started_at = task.started_at.unwrap_or(task.time_created);
        if let Some(existing) = self
            .ctx
            .store
            .get_result(&task.background_task_id)
            .ok()
            .flatten()
        {
            if existing.snapshotted_at >= run_started_at
                && existing
                    .result_text
                    .as_deref()
                    .is_some_and(|t| !t.is_empty())
            {
                return self
                    .commit_completed_task_result(ports, task, &session_id, existing.result_text)
                    .await
                    .unwrap_or(false);
            }
        }
        // Completing workers have left the status sweep, so recovery owns their runner
        // probe and outage notice as well as the final transcript snapshot.
        if runs_on_llm_runner(task) {
            let _ = Box::pin(self.llm_runner_status_snapshot_for_task_as(
                ports,
                task,
                &session_id,
                "completing_recovery",
            ))
            .await;
            let fresh = self
                .ctx
                .store
                .get_task(&task.background_task_id)
                .ok()
                .flatten()
                .unwrap_or_else(|| task.clone());
            if let Some(done) = self.drain_one_runner_outage(ports, &fresh, now_ms()).await {
                return done;
            }
        }
        let fresh_task = self
            .ctx
            .store
            .get_task(&task.background_task_id)
            .ok()
            .flatten()
            .unwrap_or_else(|| task.clone());
        let stuck_ms = now_ms()
            - claim_at
            - crate::task_lifecycle::runner_wait::completion_paused_ms(&fresh_task);
        let past_deadline = stuck_ms >= COMPLETING_RECOVERY_DEADLINE_MS;
        // GRACE (cadence only): no stored result yet → a LIVE finalizer may be mid-flight (it
        // claimed completing then is reading its fresh snapshot). Wait COMPLETING_RECOVERY_GRACE_MS
        // since the durable claim before reading our OWN fresh transcript + winning the write-once
        // snapshot, so a lagging recovery read cannot beat the live finalizer's gate-validated
        // result. On BOOT there is no live finalizer → skip the grace (recover immediately).
        if !on_boot && stuck_ms < COMPLETING_RECOVERY_GRACE_MS {
            return false; // give the live finalizer its window; retry next pass
        }
        // No stored result → read a fresh transcript and build the text. Track whether the READ
        // ITSELF failed (channel-acquire or transcript error) vs succeeded-but-no-usable-text: the
        // two have different liveness. A read that returns NO USABLE text (empty / lagged /
        // tool-only-without-summary → build_result_text == None) is NOT snapshot-ready and a None
        // snapshot would be WRITE-ONCE NULL, blocking a later live finalizer; retry to the deadline.
        // Transcript `since` floor: fall back to the row's CREATION time (NOT 0) when started_at was
        // never stamped: matching the live path (run_completion_path). With `since = 0` the host
        // returns the FULL transcript and compute_signals' post-start scope (>= started_at - grace =
        // >= -grace) would admit pre-start CARRIED-OVER messages → a false-complete / pre-start stop
        // counted as saw_turn_end. A `completing` row should always have started_at, but this closes
        // the legacy/crashed-before-stamp footgun.
        let snapshot_since = task.started_at.unwrap_or(task.time_created);
        let (fresh, read_failed) = if runs_on_llm_runner(task) {
            match heap_future(|| {
                Box::pin(self.llm_runner_transcript_for_task(
                    task,
                    &session_id,
                    "completing_recovery",
                ))
            })
            .await
            {
                Ok(messages) => (Some(messages), false),
                Err(_) => (None, true),
            }
        } else {
            (None, true)
        };
        if self.runner_outage_for_task(task) {
            let fresh = self
                .ctx
                .store
                .get_task(&task.background_task_id)
                .ok()
                .flatten()
                .unwrap_or_else(|| task.clone());
            return self
                .drain_one_runner_outage(ports, &fresh, now_ms())
                .await
                .unwrap_or(false);
        }
        // RESULT-TEXT RECENCY (vs run_completion_path's prefer_fresh): recovery has NO gate
        // transcript to compare against: it only reaches here AFTER COMPLETING_RECOVERY_GRACE_MS,
        // i.e. once the live finalizer (which held the gate-validated `messages`) FAILED to win the
        // write-once snapshot (crashed / never snapshotted). So recovery's own fresh read IS the
        // authoritative source at this point; there is no staler-than-gate hazard to guard (the
        // holder of the gate transcript is gone). The grace is the recency guard. (If the host
        // returns a partial read here, the post-start scope above still bounds it to this task's
        // own messages; a persisted decision-watermark would be a schema column for no real gain.)
        let result_text = fresh
            .as_deref()
            .and_then(|m| self.task_completion_result_text(&task, m, snapshot_since));
        if result_text.is_none() {
            // DEAD-PROVIDER SHORT-CIRCUIT: when the READ ITSELF failed (not just empty text), do not
            // hold the slot to the full ~15-min deadline: at claim the session left candidacy, so
            // the status sweep no longer polls it and the `completing` fence rejects every drain, so
            // recovery is its ONLY owner. Probe session existence: if the session is provably GONE,
            // terminalize NOW (release the slot) instead of starving capacity for 15 min. An
            // unconfirmed/still-exists probe falls through to the normal deadline retry (a transient
            // blip must not terminalize a live completing task).
            if read_failed && !past_deadline {
                if let SessionGoneConfirm::Gone = self
                    .confirm_session_gone(ports, &session_id, &provider_id)
                    .await
                {
                    return self
                        .finalize_terminal(
                            ports,
                            task,
                            TaskTransitionEvent::SnapshotFailed,
                            "snapshot_failed",
                            Some(
                                "completing session is gone and its result was never snapshotted"
                                    .to_string(),
                            ),
                            false,
                        )
                        .await
                        .unwrap_or(false);
                }
            }
            if past_deadline {
                return self
                    .finalize_terminal(
                        ports,
                        task,
                        TaskTransitionEvent::SnapshotFailed,
                        "snapshot_failed",
                        Some(
                            "completing task could not be recovered (no readable result)"
                                .to_string(),
                        ),
                        false,
                    )
                    .await
                    .unwrap_or(false);
            }
            return false; // not snapshot-ready yet → retry next pass
        }
        // A notify_parent toward a DELETED parent is settled at the executor: the host wake route
        // does requireSession() first, so a gone target returns 404, which the host-effect executor
        // classifies TERMINAL (target_session_missing): the finalization reconciler then settles
        // the intent instead of redriving it forever. That is provider-correct (the dispatch
        // provider is authoritative about its own sessions) and covers ALL paths, so no recovery-
        // path cross-provider existence probe / supersede is needed here.
        // TASK-OUTPUT FILE on the recovery path too (shared helper, same best-effort contract,
        // same blocking-pool placement): a council member recovered to terminal must still land
        // its file for the finalizer.
        if task.write_output_to_file {
            if let Some(transcript) = fresh.clone() {
                let t = task.clone();
                let _ = tokio::task::spawn_blocking(move || {
                    if let Err(e) = crate::task_output::write_task_output(&t, &transcript, now_ms()) {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: task-output write failed for {} (recovery; store snapshot remains authoritative): {e}", t.background_task_id);
                    }
                })
                .await;
            }
        }
        self.finalize_completed_task(ports, task, &session_id, &provider_id, result_text)
            .await
            .unwrap_or(false)
    }

    /// Boot sweep for `starting` tasks whose create intent can already have settled.
    /// The periodic sweep instead filters the task snapshot it already holds.
    pub async fn task_lifecycle_run_settled_create_recovery(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
    ) -> usize {
        let Ok(tasks) = self
            .recovery_task_read(
                "task_lifecycle.settled_create_recovery",
                AlfonsoCoreStore::settled_create_recovery_tasks,
            )
            .await
        else {
            return 0;
        };
        self.run_settled_create_recovery_from(ports, &tasks).await
    }

    pub async fn run_settled_create_recovery_from(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        tasks: &[impl Borrow<ManagerTaskRecord>],
    ) -> usize {
        // Each task waits on its own runner. One after the other, a slow runner would keep
        // every launch behind it waiting for minutes.
        // Collected before they run: rustc can't prove a stream of borrowing closures `Send`.
        let starts: Vec<_> = tasks
            .iter()
            .map(Borrow::borrow)
            .filter(|task| task.task_state.as_deref() == Some("starting"))
            .map(|task| heap_future(|| self.recover_settled_create(ports.as_ref(), task)))
            .collect();
        futures_util::stream::iter(starts)
            .buffer_unordered(STARTS_RECOVERED_AT_ONCE)
            .fold(
                0,
                |recovered, one| async move { recovered + usize::from(one) },
            )
            .await
    }

    async fn recover_settled_create(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
    ) -> bool {
        // SKIP a task whose start is CURRENTLY in-flight: the live starter is between the
        // pending→starting CAS and the create-intent record, so the row LOOKS like a stuck
        // no-session/no-intent `starting`, but rolling it back here would release the slot
        // mid-dispatch and double-spawn. The RAII StartGuard clears membership on completion,
        // so a genuinely-stuck task (starter already returned) is NOT skipped.
        if self
            .starts_in_flight
            .lock()
            .expect("starts_in_flight poisoned")
            .contains(&task.background_task_id)
        {
            return false;
        }
        let bound = task.session_id.as_deref().is_some_and(|s| !s.is_empty());
        // A no-session `starting` row with a still-UNSETTLED create intent is owned by the
        // reconcile loop (it will bind the landed session): skip it. A BOUND `starting` row
        // (a bind committed but Starting->Running failed) or a no-session row whose create already SETTLED is ours to recover.
        // FAIL CLOSED on a read error (Err): skip (treat as reconcile-owned); do NOT fall
        // through to recover_one_settled_create, whose CreateNotSentRollback would roll back a
        // LIVE starting task + double-spawn the create the reconcile loop still owns.
        if !bound {
            match self.has_unsettled_create_intent(&task.background_task_id) {
                Ok(true) | Err(_) => return false,
                Ok(false) => {}
            }
        }
        self.recover_one_settled_create(ports, task).await
    }

    /// Recover ONE `starting`/no-session task whose `create_session` intent already SETTLED (so
    /// the reconcile loop will not re-drive it: a crash/store-error between the create settle
    /// and the bind would otherwise strand it). If the intent settled COMPLETED WITH a sessionId,
    /// the host session is LIVE: adopt it (force slot, bind, force running, seed candidacy). If
    /// it settled terminal / completed-without-session, the create FAILED: terminalize-unbound
    /// (wakes the parent) + release. Returns whether it recovered the task this call. Idempotent:
    /// a row that already has a session / is no longer `starting` is skipped. Used by boot
    /// rehydrate AND the slow cadence (the live-path bind-strand backstop).
    pub async fn recover_one_settled_create(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
    ) -> bool {
        let task_id = task.background_task_id.clone();
        let provider = task.owner_provider_id.clone().unwrap_or_default();
        // Re-read to avoid racing a concurrent bind/transition.
        let Ok(Some(cur)) = self.ctx.store.get_task(&task_id) else {
            return false;
        };
        if cur.task_state.as_deref() != Some("starting") {
            return false; // not stuck in starting (already running / terminal / etc.)
        }
        let bound = cur.session_id.clone().filter(|s| !s.is_empty());
        // ALREADY-BOUND but stuck `starting` (the bind committed but Starting→Running then
        // failed): drive Starting→Running via the STATE MACHINE (NOT force_task_state). The
        // state-machine CAS rejects a terminal→running edge as Illegal, so a concurrent
        // terminalize between our read and this write can never RESURRECT the row; an Illegal/Lost
        // means another path owns the outcome, so we release any slot we just acquired + do not
        // seed candidacy.
        if let Some(session_id) = bound {
            let acquired = self.acquire_slot_for_recovery(&task_id);
            let started = task.started_at.unwrap_or(task.time_created);
            // DURABLE INITIAL PROMPT before Running (idempotent via the deterministic effect_id):
            // a task whose create+bind committed but crashed before the launch-path prompt landed is
            // recovered here. KEEP the slot on a non-durable outcome: the session is BOUND + live, so
            // it consumes a slot until running/terminal (matching rehydrate's bound-`starting`
            // preserve contract: releasing here would leave a live session with no slot → undercount
            // + divergence). TerminalFailure already released the slot via finalize_terminal (task-id
            // keyed); RetryLater keeps it for the next recovery pass (acquire_slot_for_recovery is
            // idempotent, so no double-acquire). Either way, do NOT release here.
            let _ = acquired;
            if !self
                .apply_initial_prompt(ports, &cur, &session_id, &provider)
                .await
            {
                // BOUNDED give-up: apply_initial_prompt returned non-durable. A TerminalFailure
                // already terminalized the task (it is no longer `starting`); a RetryLater keeps it
                // `starting`. A RetryLater is driven by a `prompt_session` NotSent / dispatch error,
                // and dispatch_one retires a NotSent intent as `superseded` (NOT redrivable), so the
                // initial-prompt reconcile DEADLINE never matures and this recovery would re-arm +
                // retry FOREVER, holding the slot with no candidacy / stall ladder. Bound it: if the
                // task is STILL `starting` past the initial-prompt deadline (measured from its start),
                // terminalize through finalize_terminal (wakes the parent, aborts the bound session,
                // releases the slot): the same escape a running task gets via zombie-start.
                // ...but a deferral is not always a failure to deliver. Preparing a
                // fresh worktree holds the task's worktree-op slot while the
                // copy-on-write seed runs, and the prompt path defers on every pass.
                // The deadline is for a prompt that cannot land, so it only fires when no
                // worktree op for this task is in flight, and it is measured from when
                // the worktree became ready rather than from the task start. Otherwise a
                // preparation longer than the deadline would fail a healthy launch at
                // its first transient retry. A preparation that never finishes cannot
                // hold the task forever either: past its own limit it fails the task
                // by naming the preparation (see `initial_prompt_give_up`).
                let preparation = ports.worktree_preparation(&task_id);
                // Account admission owns a separate durable, bounded wait. A
                // generic undeliverable-prompt timeout must not cut it short.
                if self.routing_wait_for_task(&task_id).is_some()
                    || self.launch_waits_for_catalog(&task_id)
                {
                    return false;
                }
                let paused = self.ctx.store.get_task(&task_id).ok().flatten();
                let now = now_ms();
                let preparing = ports.worktree_op_in_flight(&task_id);
                if !preparing
                    && paused
                        .as_ref()
                        .and_then(crate::task_lifecycle::runner_wait::for_task)
                        .is_some_and(|wait| {
                            wait.daemon_refusal && self.runner_outage_for(&wait.runner).is_some()
                        })
                {
                    return false;
                }
                let pause_ms = paused
                    .as_ref()
                    .map_or(0, crate::task_lifecycle::runner_wait::plan_paused_ms);
                let decision = initial_prompt_give_up(
                    // The time a launch was held back by our own pace isn't the runner's.
                    self.launches_held_back
                        .last(&task_id)
                        .map_or(started, |held_at| held_at.max(started)),
                    preparation,
                    preparing,
                    if preparing {
                        now
                    } else {
                        now.saturating_sub(pause_ms)
                    },
                );
                let (reason, detail) = match decision {
                    InitialPromptGiveUp::Wait => return false,
                    InitialPromptGiveUp::Undeliverable => (
                        "initial_prompt_undeliverable",
                        Some(undeliverable_prompt_detail(paused.as_ref())),
                    ),
                    InitialPromptGiveUp::PreparationStuck { preparing_for_ms } => (
                        WORKTREE_PREPARATION_STUCK,
                        Some(format!(
                            "worktree preparation (directory re-creation and cache hydration) for this task has run for {}s without finishing, past the {}s limit; the worker was never prompted",
                            preparing_for_ms / 1000,
                            WORKTREE_PREPARATION_LIMIT_MS / 1000,
                        )),
                    ),
                };
                if let Ok(Some(t)) = self.ctx.store.get_task(&task_id) {
                    if t.task_state.as_deref() == Some("starting") {
                        let _ = self
                            .finalize_terminal(
                                ports,
                                &t,
                                TaskTransitionEvent::SessionError,
                                reason,
                                detail,
                                false,
                            )
                            .await;
                        ports.forget_worktree_preparation(&task_id);
                        self.launches_held_back.forget(&task_id);
                    }
                }
                return false;
            }
            match self
                .transition_task(
                    ports,
                    &task_id,
                    TaskTransitionEvent::SessionCreatedAndPrompted,
                    move |u| {
                        u.started_at = Some(started);
                    },
                )
                .await
            {
                Ok(TransitionResult::Applied) => {
                    self.insert_candidacy(
                        ports,
                        session_id.clone(),
                        SessionCandidacy::new(started, provider, task_session_directory(&cur)),
                    );
                    self.drain_startup_steers(ports, &task_id).await;
                    return true;
                }
                // LOST: a concurrent path won Starting→Running and is RUNNING, holding the SINGLE
                // slot guard for this task_id (even if WE acquired it: the winner had
                // acquired_here=false precisely because our guard was present). Releasing here
                // would free the WINNER's guard → concurrency-limit violation. Release NOTHING.
                Ok(TransitionResult::Lost) => return false,
                // ILLEGAL (terminal) / Err: not running under us → release ONLY a guard WE added.
                _ => {
                    if acquired {
                        self.release_slot(&task_id);
                    }
                    return false;
                }
            }
        }
        let landed_session = match self.completed_create_session_id(&task_id) {
            Ok(v) => v,
            // PERMANENTLY corrupt result_json on a Completed create intent (the dispatch path
            // normally makes it well-formed): the reconcile loop never re-drives a settled intent +
            // create_intent_settled_failed only treats Ok(None) as failed, so without this the task
            // strands `starting` forever holding its slot. fail_unbound_task → finalize_terminal
            // PROCEEDS on corrupt_data and there EMITS a durable title-token discover_orphan (the
            // json_extract reaper is blind to corrupt JSON) before committing the unbound terminal,
            // so a landed session is still found + aborted. RETURN ITS RESULT, not an unconditional
            // true: if the CAS does NOT apply (lost / a session bound after all), report false so
            // recovery does not lie about success.
            Err(e) if e.code == "corrupt_data" => {
                return self
                    .fail_unbound_task(
                        ports,
                        &task_id,
                        "create_failed",
                        "create settled with a malformed result (recovered)",
                    )
                    .await;
            }
            // TRANSIENT intent READ failure → defer (the next pass retries once the store is healthy).
            Err(_) => return false,
        };
        if let Some(landed) = landed_session {
            // BIND via the 3-case helper (NOT a raw set_task_session): on a lost CAS / UNIQUE
            // conflict (a concurrent path bound a different session, or the row went terminal),
            // the helper ABORTS the landed orphan session instead of leaking a live host runner.
            // Returns false when a concurrent path owns the task (already handled the session) →
            // nothing more to do here.
            if !matches!(
                self.bind_created_session_or_abort_orphan(&task_id, &landed, &provider)
                    .await,
                BindOutcome::BoundHere
            ) {
                // Owned by a concurrent path, or deferred (still starting): either way this pass
                // does not proceed to Running; a later tick handles it. BUT if the concurrent path
                // TERMINALIZED the task, release the rehydrate-acquired slot NOW rather than waiting
                // for the slow reconcile_terminal_slots backstop (else this model's concurrency is
                // artificially constrained for up to a full slow tick). Only release on a CONFIRMED
                // terminal read (a still-starting/deferred row keeps its slot for the next pass).
                if matches!(self.ctx.store.get_task(&task_id), Ok(Some(t)) if t.recovery_state == "terminal")
                {
                    self.release_slot(&task_id);
                }
                return false;
            }
            let acquired = self.acquire_slot_for_recovery(&task_id);
            let started = task.started_at.unwrap_or(task.time_created);
            // DURABLE INITIAL PROMPT before Running (idempotent): this landed session (adopted from a
            // settled create the launch path never bound) has never been prompted → this is its work.
            // KEEP the slot on a non-durable outcome (the adopted session is BOUND + live → consumes a
            // slot until running/terminal; releasing would undercount). TerminalFailure already
            // released via finalize_terminal; RetryLater keeps it for the next pass. Do NOT release.
            let _ = acquired;
            if !self
                .apply_initial_prompt(ports, task, &landed, &provider)
                .await
            {
                return false;
            }
            // Starting→Running via the state machine (resurrection-safe, as above).
            match self
                .transition_task(
                    ports,
                    &task_id,
                    TaskTransitionEvent::SessionCreatedAndPrompted,
                    move |u| {
                        u.started_at = Some(started);
                    },
                )
                .await
            {
                Ok(TransitionResult::Applied) => {
                    self.insert_candidacy(
                        ports,
                        landed.clone(),
                        SessionCandidacy::new(started, provider, task_session_directory(task)),
                    );
                    self.drain_startup_steers(ports, &task_id).await;
                    return true;
                }
                // LOST: the winner holds the single guard (see the bound branch above) → release
                // NOTHING. ILLEGAL/Err: not running under us → release ONLY a guard WE added.
                Ok(TransitionResult::Lost) => return false,
                _ => {
                    if acquired {
                        self.release_slot(&task_id);
                    }
                    return false;
                }
            }
        }
        // The create intent settled WITHOUT a usable session (terminal, or completed-no-session):
        // a real failure → terminalize-unbound + release the slot.
        if self.create_intent_settled_failed(&task_id) {
            // fail_unbound_task → finalize_terminal owns the slot release (no re-release).
            let _ = self
                .fail_unbound_task(
                    ports,
                    &task_id,
                    "create_failed",
                    "create settled without a session (recovered)",
                )
                .await;
            return true;
        }
        // NORMAL-OP STUCK `starting`: a no-session row that is NOT owned by the reconcile
        // loop (run_settled_create_recovery already skipped rows with an UNSETTLED create intent),
        // has no landed session, and did not settle-failed: i.e. a `NotSent` create whose
        // Starting→Pending rollback transition FAILED (a transient store error left it stuck), or
        // a never-dispatched row. Boot rehydrate would fix it, but during normal operation no
        // other path does → it strands `starting` holding its slot until a restart. Roll it back
        // to pending + requeue via the STATE MACHINE (CreateNotSentRollback is the legal
        // Starting→Pending edge; resurrection-safe: a concurrent terminalize makes it Lost/
        // Illegal). The promote pass then re-dispatches the SAME deterministic create id.
        match self
            .transition_task(
                ports,
                &task_id,
                TaskTransitionEvent::CreateNotSentRollback,
                |_u| {},
            )
            .await
        {
            Ok(TransitionResult::Applied) => {
                self.release_slot(&task_id);
                self.queued
                    .lock()
                    .expect("queued poisoned")
                    .insert(task_id.clone(), QueuedTask::from_record(&task, i64::MAX));
                true
            }
            // Lost/Illegal/Err: another path moved it, or the store is unhappy → leave it for the
            // next cadence tick (no slot change: the owner of the move owns the release).
            _ => false,
        }
    }

    /// The FAST candidacy tick: scan the candidacy map for completion candidates
    /// and spawn a gate eval for each (under the semaphore). Independent of events: a
    /// poll-observed OR event-observed idle is sufficient (an independent driver). The
    /// `Arc<Self>` lets each spawned eval outlive the tick. Returns the number spawned.
    pub async fn task_lifecycle_run_candidacy_tick(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
    ) -> usize {
        let now = now_ms();
        // Collect candidates under the lock (short), then spawn outside it.
        let held: Vec<(String, String, Option<HeldGate>)> = {
            let map = crate::session_lock!(self.candidacy, Candidacy);
            map.iter()
                .filter(|(_, c)| is_completion_candidate(c, now))
                .map(|(sid, c)| {
                    (
                        sid.clone(),
                        c.owner_provider_id.clone(),
                        c.held_gate.clone(),
                    )
                })
                .collect()
        };
        // A held session can be re-gated when a stored input changes its token or when
        // its retry is due. Completion-affecting events also clear the held gate.
        let mut candidates: Vec<(String, String)> = held
            .into_iter()
            .filter(|(session_id, _, held)| {
                held.as_ref().is_none_or(|held| {
                    let token = self
                        .ctx
                        .store
                        .task_gate_hold_token(session_id)
                        .ok()
                        .flatten();
                    held.may_have_changed(token, now)
                })
            })
            .map(|(session_id, provider_id, _)| (session_id, provider_id))
            .collect();
        // FAIR rotation: std HashMap iteration order is FIXED per instance (random seed at
        // construction, not re-randomized per tick), so without rotation the same prefix always
        // wins the scarce gate permits and the tail STARVES while saturated. Rotate the candidate
        // list by a monotonic per-tick cursor so every candidate periodically reaches the front and
        // gets a permit within ceil(N / permits) ticks. (Sort first for a stable rotation basis,
        // since the HashMap order, while fixed, is arbitrary.)
        candidates.sort_by(|a, b| a.0.cmp(&b.0));
        let n = candidates.len();
        if n > 0 {
            let cursor =
                self.candidacy_tick_cursor
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed) as usize;
            candidates.rotate_left(cursor % n);
        }
        let mut spawned = 0;
        for (session_id, provider_id) in candidates {
            // Acquire a permit; if the pool is saturated, skip the REST this tick (the next tick
            // re-scans from a rotated start; never block the tick on a permit).
            let Ok(permit) = Arc::clone(&self.gate_semaphore).try_acquire_owned() else {
                break;
            };
            let rt = Arc::clone(self);
            let rt_ports = ports.clone();
            let in_flight = self.gate_eval_in_flight();
            tokio::spawn(async move {
                let _permit = permit; // held for the eval's lifetime
                let _in_flight = in_flight;
                let _ = rt
                    .run_gate_eval(
                        rt_ports.as_ref(),
                        &session_id,
                        &provider_id,
                        CandidateReason::Idle,
                    )
                    .await;
            });
            spawned += 1;
        }
        spawned
    }

    /// The slow status sweep polls each running task's host status and updates candidacy:
    /// last status, consecutive missed polls, and the activity clock when the session is busy.
    /// After `ABSENT_SWEEPS_BEFORE_CHECK` misses for an absent session, it checks afresh for valid
    /// output before failing the task as crashed. The sweep stamps `last_poll_at`.
    pub async fn task_lifecycle_run_status_sweep(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
    ) -> Result<(), ManagerOpError> {
        let targets = self.working_set.status_targets();
        // The direct drains handle new steers. The sweep only needs to retry
        // durable queues left behind by a crash or a failed delivery.
        let queued = self
            .ctx
            .store
            .tasks_with_queued_startup_steers(targets.iter().map(|target| target.task_id.as_str()));
        // poll sessions CONCURRENTLY with a bounded budget, so a slow/unreachable
        // provider only stalls its own poll (≤ CALL_TIMEOUT) rather than serializing the
        // whole sweep. ACQUIRE THE PERMIT INSIDE each spawned task (not in this dispatch loop): if
        // we awaited acquire_owned() HERE with M sessions ≫ N permits, the DISPATCH LOOP itself
        // would block (M/N) × poll_time before it could even spawn the rest. Spawning first +
        // acquiring inside lets every poll be in-flight immediately, so the sweep's total wall-clock
        // is ~ceil(M / N_permits) × CALL_TIMEOUT (the permit-bounded batches), NOT M × CALL_TIMEOUT
        // (serial) and NOT a single CALL_TIMEOUT. This sweep no longer gates recovery either: the
        // recovery passes AND the drains run on their OWN independent cadences, so even a
        // fully-parked sweep cannot starve them (it only delays status freshness for its own batch).
        let mut handles = Vec::with_capacity(targets.len());
        for target in targets {
            let Some(session_id) = target.session_id.clone() else {
                continue;
            };
            let Some(provider_id) = target.owner_provider_id.clone() else {
                continue;
            };
            // If the batched read fails, keep retrying each queue as before.
            let drain_steers = queued
                .as_ref()
                .map_or(true, |ids| ids.contains(&target.task_id));
            let rt = Arc::clone(self);
            let rt_ports = ports.clone();
            let global = Arc::clone(&self.status_poll_semaphore);
            let per_provider = self.per_provider_poll_sem(&provider_id);
            let poll_ids = (target.task_id.clone(), session_id.clone());
            handles.push((
                poll_ids,
                tokio::spawn(prefrontal_core::write_ledger::store_labelled(
                    "manager.status_sweep",
                    async move {
                        panic_cutpoint("status_poll", &session_id);
                        // A process may have restarted after the first prompt and the running-state CAS
                        // but before it drained startup steers. The durable queue is retried here.
                        if drain_steers && rt.working_set.contains_current(&target) {
                            rt.drain_startup_steers(rt_ports.as_ref(), &target.task_id)
                                .await;
                        }
                        // Acquire the PER-PROVIDER permit FIRST, then the global one: a down provider can
                        // hold at most MAX_POLLS_PER_PROVIDER global permits, so it cannot starve healthy
                        // providers' status updates (head-of-line blocking). Both held for the poll lifetime.
                        let _pp = per_provider.acquire_owned().await;
                        let _permit = global.acquire_owned().await;
                        if rt.working_set.contains_current(&target) {
                            crate::bus::broca_run_events::read_as(
                                "worker_sweep",
                                rt.poll_one_session(rt_ports.clone(), &session_id, &provider_id),
                            )
                            .await;
                        }
                    },
                )),
            ));
        }
        for ((task_id, session_id), handle) in handles {
            if let Err(error) = handle.await {
                report_status_poll_join_failure(&task_id, &session_id, &error);
            }
        }
        let now = now_ms();
        self.ctx
            .observable
            .lock()
            .expect("observable poisoned")
            .last_poll_at = Some(now);
        Ok(())
    }
}
