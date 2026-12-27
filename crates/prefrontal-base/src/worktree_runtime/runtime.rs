//! Runtime declarations physically owned by the WORKTREE behavior family.
//!
//! The method macro expands in the runtime and calls the checkout functions in
//! `crate::checkouts`.

#[path = "reclaim_pass.rs"]
mod reclaim_pass;
#[cfg(any(test, feature = "test-support"))]
pub use crate::worktree::release_signal::{
    notify_worktree_op_release_for_test, worktree_op_release_signal_for_test,
};

#[macro_export]
macro_rules! worktree_runtime_methods {
    () => {
/// Apply the resolved `worktrees` config block.
    /// Applied once at boot, then read (cloned) by each mason launch.
    fn worktree_runtime_set_worktrees_config_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        let cfg = self.admit_worktrees_config(&params)?;
        *self.core_ctx.worktrees.lock().expect("worktrees poisoned") = cfg;
        // Persist the raw params: a module restart rehydrates this instead of reverting
        // to defaults until a plugin instance happens to re-push.
        if let Err(e) = self
            .store
            .save_module_config("worktrees", &params.to_string(), now_ms())
        {
            eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: worktrees config persist failed: {e}");
        }
        Ok(json!({ "ok": true }))
    }

/// The one admission for a worktrees config row, shared by the wire op and the
    /// boot rehydrate so a stored row is never applied under a rule the op would
    /// refuse today. The pool block admits exactly the snake_case keys the schema
    /// names; `WorktreesConfig::from_json` also reads camelCase aliases, and a
    /// stored `slotMaxAgeMs` replayed past this check set the pool TTL to a
    /// value the op had never admitted.
    pub fn admit_worktrees_config(
        &self,
        params: &Value,
    ) -> Result<crate::worktree::WorktreesConfig, ManagerOpError> {
        let config = params.get("worktrees").unwrap_or(params);
        if let Some(pool) = config.get("pool") {
            let Some(pool) = pool.as_object() else {
                return Err(ManagerOpError::invalid(
                    "worktrees.pool must be an object when provided",
                ));
            };
            for key in pool.keys() {
                if !matches!(
                    key.as_str(),
                    "enabled" | "size" | "slot_max_age_ms" | "load_threshold_1m"
                ) {
                    return Err(ManagerOpError::invalid(format!(
                        "unknown worktrees.pool key: {key}"
                    )));
                }
            }
        }
        let mut cfg = crate::worktree::WorktreesConfig::from_json(Some(config));
        cfg.absolutize_root(&self.core_ctx.project_root).map_err(|error| ManagerOpError { code: error.code, message: error.message })?;
        Ok(cfg)
    }

fn cancel_abort_intent_ids(
        &self,
        task: &ManagerTaskRecord,
    ) -> Result<Vec<String>, ManagerOpError> {
        if task
            .session_id
            .as_deref()
            .is_some_and(|session| !session.is_empty())
        {
            return Ok(vec![run_scoped_finalization_ids(task).0]);
        }
        Ok(self
            .work.completed_create_session_id(&task.background_task_id)?
            .map(|session_id| {
                vec![format!(
                    "abort-orphan-{}-{session_id}",
                    task.background_task_id
                )]
            })
            .unwrap_or_default())
    }

fn cancel_abort_intents_allow_cleanup(&self, intent_ids: &[String]) -> bool {
        intent_ids.iter().all(|intent_id| {
            self.store
                .get_intent(intent_id)
                .ok()
                .flatten()
                .as_ref()
                .is_some_and(abort_intent_allows_cancel_cleanup)
        })
    }

/// Tell the parent head, once per task, that a terminal task's worktree was kept because it
    /// holds uncommitted changes its outcome does not release. The wake names the path and the dirty
    /// files; for an unsettled task it names the head action that releases the worktree, and for a
    /// settled one it says how to keep the files instead (never discard). The deterministic effect
    /// id is the "once": an existing intent under it means the wake was already sent or is in flight.
    async fn notify_parent_of_kept_worktree(
        &self,
        task_id: &str,
        wt: &crate::worktree::TaskWorktree,
        kept: KeptLeftovers,
    ) {
        use $crate::checkouts::preserve::{listed_leftover_paths, settled_leftover_instructions};
        let files = listed_leftover_paths(&kept.paths);
        let text = if kept.settled {
            // A settled delivery already has its recorded settlement and quality score; a
            // discard would replace both, so this wake only explains how to keep the files.
            system_reminder(&format!(
                "Background task {task_id} is settled (task outcome: {}), but its worktree at {} still holds uncommitted output that core did not hydrate there, so it was kept rather than deleted{}. Files: {files}. {}",
                kept.decision,
                wt.path,
                if kept.beyond_patch { ": it has changes that a patch can't carry" } else { "" },
                settled_leftover_instructions(&wt.branch)
            ))
        } else {
            system_reminder(&format!(
                "Background task {task_id} is finished (outcome: {}), but its worktree at {} still holds uncommitted changes, so it was kept rather than deleted. Dirty files: {files}. If nothing there is wanted, release it with work(action=\"discard\", id=\"{task_id}\"); that saves the changes as a patch under the task output directory and removes the worktree.",
                kept.decision, wt.path
            ))
        };
        self.notify_parent_of_worktree_retention(task_id, format!("worktree-kept-{task_id}"), text)
            .await;
    }

    /// A changed HEAD belongs to the task's head, not to core's service health. Use the same
    /// parent routing and deterministic intent identity as the kept-output notification.
    async fn notify_parent_of_worktree_head_mismatch(
        &self,
        task_id: &str,
        wt: &crate::worktree::TaskWorktree,
        error: &str,
    ) {
        let text = system_reminder(&format!(
            "Background task {task_id} is finished, but its worktree at {} is no longer on its recorded task branch {}. Prefrontal kept the worktree rather than saving its output on the wrong branch. {error} To release it, switch the worktree back to its task branch, or move its uncommitted files elsewhere. Prefrontal then removes it on its next cleanup pass.",
            wt.path, wt.branch
        ));
        self.notify_parent_of_worktree_retention(task_id, format!("worktree-head-mismatch-{task_id}"), text)
            .await;
    }

    /// A cancel, discard, or release kept the checkout because its uncommitted work could not
    /// be preserved first. `error` names the files; the effect id makes this one notice.
    async fn notify_parent_of_cancel_preservation_refusal(
        &self,
        task_id: &str,
        wt: &crate::worktree::TaskWorktree,
        error: &str,
    ) {
        let text = system_reminder(&format!(
            "Background task {task_id} was cancelled, discarded, or released, but core could not preserve the uncommitted files in its worktree at {} before removing it, so the worktree and its task branch {} were kept rather than deleted. {error} Once the files can be preserved (or are moved out), the next reclaim pass saves them under {} and removes the worktree.",
            wt.path,
            wt.branch,
            crate::worktree::reclaimed_delivery_ref(task_id)
        ));
        self.notify_parent_of_worktree_retention(
            task_id,
            format!("worktree-cancel-preservation-{task_id}"),
            text,
        )
        .await;
    }

    /// Stable source keys deduplicate retention notices across reclaim passes and restarts.
    async fn notify_parent_of_worktree_retention(&self, task_id: &str, effect_id: String, text: String) {
        let Ok(Some(task)) = self.store.get_task(task_id) else {
            return;
        };
        let Some(parent_session_id) = task
            .parent_session_id
            .as_deref()
            .filter(|session| !session.is_empty())
        else {
            return;
        };
        let Some(_) = parent_wake_provider_for_task(&task) else {
            return;
        };
        let (target_is_subagent, transport) =
            match self.classify_prompt_target(parent_session_id, Some(&task)) {
                Ok(target) => target,
                Err(error) => {
                    self.log_prompt_target_classification_skip(
                        "worktree preservation wake",
                        parent_session_id,
                        &error,
                    );
                    return;
                }
            };
        let mut payload = json!({
            "target_session_id": parent_session_id,
            "no_reply": false,
            "source_task_id": task_id,
            "worker_run": task.started_at.unwrap_or(task.time_created),
            "transport": transport,
            "target_is_subagent": target_is_subagent,
            "resolve_prompt_context": true,
            "parts": [{ "type": "text", "text": text }],
        });
        if let Some(agent) = task.parent_agent.as_deref() {
            payload["agent"] = json!(agent);
        }
        crate::inbox::family_f::post(self.store.as_ref(), "worktree_retention_notice", &effect_id,
            Some(task_id), parent_session_id, &payload, now_ms());
    }

    /// Health refreshes retain preservation rows, so reconcile them even when the disk walk
    /// no longer admits the directory (for example, after removal or fresh checkout activity).
    async fn worktree_runtime_reconcile_preservation_failures(&self) {
        use $crate::checkouts::preserve::clear_worktree_preservation_failure;
        let failures = self.checkouts.health()
            .lock()
            .expect("health snapshot poisoned")
            .worktree_preservation_failures.clone();
        for failure in failures {
            let folder = $crate::worktree_runtime::janitor::project_io::enter(&failure.path);
            if let Some(witness) = &failure.owner_wait_witness {
                // The owner wait watches one leftover file. Once it is gone, the full
                // preservation check runs again: it reclaims the checkout, or picks
                // another leftover that still blocks reclaim to watch.
                if matches!(Path::new(&failure.path).join(witness).symlink_metadata(), Err(error) if matches!(error.kind(), std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory))
                    || work_item_releases_untracked(self.store.as_ref(), &failure.task_id)
                {
                    clear_worktree_preservation_failure(self.checkouts.health(), &failure.task_id);
                }
                continue;
            }
            if matches!(Path::new(&failure.path).try_exists(), Ok(false)) {
                clear_worktree_preservation_failure(self.checkouts.health(), &failure.task_id);
                continue;
            }
            if failure.error_code != Some("worktree_head_mismatch") {
                continue;
            }
            let Ok(Some(task)) = self.store.get_task(&failure.task_id) else {
                continue;
            };
            let Some(wt) = parse_worktree(&task) else {
                continue;
            };
            if !prefrontal_process::paths_equal(Path::new(&wt.path), Path::new(&failure.path)) {
                clear_worktree_preservation_failure(self.checkouts.health(), &failure.task_id);
                continue;
            }
            drop(folder);
            let _folder = $crate::worktree_runtime::janitor::project_io::enter(&wt.repo_root);
            let Some(guard) = self
                .checkouts.slots()
                .claim(&failure.task_id, "preservation revalidation")
            else {
                continue;
            };
            let snapshot = Arc::clone(self.checkouts.health());
            let task_id = failure.task_id.clone();
            let worktree = wt.clone();
            let checked = tokio::task::spawn_blocking(move || {
                let _guard = guard;
                let result = crate::worktree::require_worktree_branch_ready(
                    &worktree, "preserve and reclaim the inactive worktree",
                );
                if result.is_ok() {
                    clear_worktree_preservation_failure(&snapshot, &task_id);
                }
                result
            }).await;
            if let Ok(Err(error)) = checked {
                if error.code == "worktree_head_mismatch" {
                    self.notify_parent_of_worktree_head_mismatch(
                        &failure.task_id, &wt, &error.to_string(),
                    ).await;
                }
            }
        }
    }

/// Schedule destructive cancel cleanup only after every runner abort is known settled. An empty
    /// intent list means the task never started and therefore has no worker that can race teardown.
    fn worktree_runtime_schedule_finalized_cancel_worktree_cleanup(
        &self,
        task_id: &str,
        known_abort_intent_ids: Option<&[String]>,
    ) -> bool {
        let Ok(Some(task)) = self.store.get_task(task_id) else {
            return false;
        };
        if task.finalized_at.is_none() || task.terminal_reason.as_deref() != Some("cancelled") {
            return false;
        }
        if worktree_cleanup_started(&task) {
            return true;
        }
        let Some(worktree) = parse_worktree(&task) else {
            return false;
        };
        let abort_intent_ids = match known_abort_intent_ids {
            Some(ids) => ids.to_vec(),
            None => match self.cancel_abort_intent_ids(&task) {
                Ok(ids) => ids,
                Err(_) => return false,
            },
        };
        if !abort_intent_ids.is_empty()
            && !self.cancel_abort_intents_allow_cleanup(&abort_intent_ids)
        {
            return false;
        }
        self.schedule_worktree_removal(task_id, worktree, task.worktree_version, true, "discarded");
        true
    }

fn worktree_runtime_continue_cancel_worktree_cleanup_after_abort(&self, intent: &EffectIntent) {
        if intent.effect_type != "abort_session" {
            return;
        }
        let Ok(Some(settled)) = self.store.get_intent(&intent.effect_id) else {
            return;
        };
        if !abort_intent_allows_cancel_cleanup(&settled) {
            return;
        }
        let Some(task_id) = settled.task_id.as_deref() else {
            return;
        };
        self.schedule_finalized_cancel_worktree_cleanup(
            task_id,
            Some(std::slice::from_ref(&settled.effect_id)),
        );
    }

/// Remove a finalized/discarded worktree off the async worker pool. The intent and result are
    /// stored in `worktree_json`, allowing the reclaim cadence to retry crashes and partial cleanup.
    fn worktree_runtime_schedule_worktree_removal(
        &self,
        task_id: &str,
        wt: crate::worktree::TaskWorktree,
        expected_worktree_version: i64,
        delete_branch: bool,
        reason: &'static str,
    ) {
        #[cfg(any(test, feature = "test-support"))]
        crate::task_lifecycle::closeout_ordering::scheduled(task_id);
        self.worktree_runtime_schedule_worktree_removal_at(task_id, wt, expected_worktree_version, delete_branch, reason, now_ms(), false);
    }

    fn worktree_runtime_schedule_worktree_removal_at(
        &self, task_id: &str, wt: crate::worktree::TaskWorktree,
        expected_worktree_version: i64, delete_branch: bool, reason: &'static str, now: i64,
        resume_branch_cleanup: bool,
    ) {
        use $crate::checkouts::log::{
            log_changeable_worktree_reclaim_refusal, log_row_driven_reclaim_admission,
        };
        use $crate::checkouts::pool::reclaim_pool_owner_records;
        use $crate::checkouts::reclaim::{settled_merged_ref_for_task, worktree_retained_for_task};
        use $crate::checkouts::remove::persist_worktree_cleanup_intent;
        let task = self.store.get_task(task_id).ok().flatten();
        if task.as_ref().is_some_and(|task| worktree_retained_for_task(self.store.as_ref(), task, now)) {
            return;
        }
        let review_grace_ms = self.core_ctx.worktrees.lock().expect("worktrees poisoned").review_grace_ms;
        let pool_owners = reclaim_pool_owner_records(self.store.as_ref(), task_id, Path::new(&wt.path), now, review_grace_ms);
        let retry_attempt = if reason.ends_with("-retry") {
            let settled_ref = settled_merged_ref_for_task(self.store.as_ref(), task_id);
            let Some(attempt) = crate::worktree_runtime::reclaim_retry::Attempt::begin(
                Path::new(&wt.path), Some(&wt), task_id,
                crate::worktree_runtime::reclaim_retry::task_state(task.as_ref(), settled_ref.as_deref()),
                settled_ref, now, crate::worktree_runtime::reclaim_retry::Leg::Finalized,
            ) else { return; };
            if let Err(refusal) = pool_owners {
                *attempt.refusal_handle().lock().unwrap_or_else(|e| e.into_inner()) = "pool_owner_check_failed".into();
                log_changeable_worktree_reclaim_refusal(Path::new(&wt.path), Some(task_id), &refusal);
                return;
            }
            if let Some(task) = task.as_ref() {
                log_row_driven_reclaim_admission(task, &wt, now);
            }
            Some(attempt)
        } else {
            if pool_owners.is_err() { return; }
            None
        };
        let store = &self.store;
        let task_id = task_id.to_string();
        let validate_integration = reason.starts_with("finalized");
        // Persist the version fence before either cache disposal or removal is scheduled.
        let Some(intent_version) = persist_worktree_cleanup_intent(
            store.as_ref(),
            &task_id,
            &wt,
            expected_worktree_version,
            validate_integration,
            now_ms(),
        ) else {
            return;
        };
        let Some(cleanup_run) = store.get_task(&task_id).ok().flatten() else { return; };
        self.checkouts.schedule_terminal_worktree_cache_purge(&task_id);
        self.worktree_runtime_spawn_worktree_removal(
            ScheduledWorktreeRemoval {
                task_id, wt, intent_version, cleanup_run, delete_branch, validate_integration, reason, resume_branch_cleanup,
            },
            retry_attempt,
            now,
        );
    }

    fn worktree_runtime_spawn_worktree_removal(
        &self, run: ScheduledWorktreeRemoval,
        retry_attempt: Option<crate::worktree_runtime::reclaim_retry::Attempt>,
        now: i64,
    ) {
        use $crate::checkouts::log::note_scheduled_cleanup_deferral;
        use $crate::checkouts::reclaim::persist_identity_reclaim_refusal;
        #[cfg(any(test, feature = "test-support"))]
        use $crate::checkouts::remove::record_scheduled_worktree_removal;
        use $crate::checkouts::remove::{
            persist_worktree_cleanup_result, run_bounded_worktree_removal, worktree_removal_permits,
            WORKTREE_BUSY_RETRY_WINDOW_MS,
        };
        // The blocking cleanup worker cannot send the parent wake for a kept worktree through
        // the runtime's dispatch path, so it records the kept-worktree details in `kept_slot`
        // and this async task sends the wake after the worker returns.
        let ScheduledWorktreeRemoval {
            task_id, wt, intent_version, cleanup_run, delete_branch, validate_integration, reason, resume_branch_cleanup,
        } = run;
        let ops = self.checkouts.slots().clone();
        let store = Arc::clone(&self.store);
        let runtime = self.clone();
        #[cfg(any(test, feature = "test-support"))]
        let watched_task_id = task_id.clone();
        let removal = tokio::spawn(async move {
            let retry_refusal = Some(retry_attempt.as_ref().map(|attempt| attempt.refusal_handle())
                .unwrap_or_else(|| Arc::new(Mutex::new(String::new()))));
            let removal_failed = retry_attempt.as_ref().map(|attempt| attempt.removal_failed_handle());
            let _retry_attempt = retry_attempt;
                if resume_branch_cleanup || !git_free_reclaim_candidate(Path::new(&wt.path), Some(&wt)) {
                    use crate::execution_binding::RemovalKind;
                    let config = runtime.core_ctx.worktrees.lock().expect("worktrees poisoned").clone();
                    let kind = if crate::worktree_reclaim::git_link_is_broken(Path::new(&wt.path)) {
                        if let Err(refusal) = crate::worktree_reclaim::admit_broken_checkout(&config, &task_id, &wt, Path::new(&wt.path)) {
                            persist_identity_reclaim_refusal(store.as_ref(), &task_id, &wt, intent_version, &refusal, now_ms());
                            return;
                        }
                        RemovalKind::MissingRegistration
                    } else if resume_branch_cleanup { RemovalKind::RemainingBranch } else { RemovalKind::Checkout };
                    if let Err(refusal) = crate::execution_binding::verify_removal(runtime.projects_consumer(), Arc::clone(&store), &config, &task_id, &wt, kind).await {
                        note_scheduled_cleanup_deferral(&wt.path, retry_refusal.as_deref(), refusal.code);
                        persist_identity_reclaim_refusal(store.as_ref(), &task_id, &wt, intent_version, &refusal, now_ms());
                        return;
                    }
                }
            let deadline = Instant::now() + Duration::from_millis(WORKTREE_BUSY_RETRY_WINDOW_MS as u64);
            loop {
                let wt_try = wt.clone();
                let retry_refusal_try = retry_refusal.clone();
                // Set only where the removal itself failed; every other early return is a
                // deferral that the next reclaim pass retries without a backoff.
                let removal_failed_try = removal_failed.clone();
                let store_try = Arc::clone(&store);
                let task_id_try = task_id.clone();
                let kept_slot: Arc<Mutex<Option<KeptLeftovers>>> = Arc::new(Mutex::new(None));
                let kept_try = Arc::clone(&kept_slot);
                // Like `kept_slot`: the owner notice for a checkout kept because its cancel
                // preservation failed is sent after the blocking worker returns.
                let refused_slot: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
                let refused_try = Arc::clone(&refused_slot);
                let identity_consumer = runtime.projects_consumer();
                let config = runtime.core_ctx.worktrees.lock().expect("worktrees poisoned").clone();
                let cleanup_run = cleanup_run.clone();
                // Wait for a removal slot before claiming the task's op slot, so a removal
                // queued behind others never holds its task busy while it waits.
                let attempt = run_bounded_worktree_removal(
                    worktree_removal_permits(),
                    || ops.claim(&task_id, "worktree removal"),
                    move |guard| {
                        let _guard = guard;
                        Self::worktree_runtime_remove_worktree_held(
                            &store_try,
                            ScheduledWorktreeRemoval {
                                task_id: task_id_try, wt: wt_try, intent_version, cleanup_run,
                                delete_branch, validate_integration, reason, resume_branch_cleanup,
                            },
                            retry_refusal_try, removal_failed_try, kept_try, refused_try,
                            identity_consumer, config,
                        )
                    },
                )
                .await;
                if let Some(acted) = attempt {
                    let _acted = acted.unwrap_or_else(|join| {
                        if let Some(flag) = &removal_failed {
                            flag.store(true, std::sync::atomic::Ordering::SeqCst);
                        }
                        let error = format!("cleanup worker join failed: {join}");
                        persist_worktree_cleanup_result(
                            store.as_ref(),
                            &task_id,
                            &wt,
                            intent_version,
                            Some(&error),
                            None,
                            validate_integration,
                            now_ms(),
                        );
                        true
                    });
                    let kept = kept_slot.lock().expect("kept worktree slot poisoned").take();
                    if let Some(kept) = kept {
                        runtime
                            .notify_parent_of_kept_worktree(&task_id, &wt, kept)
                            .await;
                    }
                    let refused = refused_slot.lock().expect("refused worktree slot poisoned").take();
                    if let Some(error) = refused.filter(|error| !error.starts_with("worktree_head_mismatch:")) {
                        runtime
                            .notify_parent_of_cancel_preservation_refusal(&task_id, &wt, &error)
                            .await;
                    }
                    if let Some(error) = store.get_task(&task_id).ok().flatten()
                        .and_then(|task| worktree_cleanup_value(&task, "cleanupError"))
                        .and_then(|value| value.as_str().map(str::to_string))
                    {
                        if error.starts_with("worktree_head_mismatch:") {
                            runtime.notify_parent_of_worktree_head_mismatch(&task_id, &wt, &error).await;
                        } else if error.starts_with("worktree_operation_in_progress:") {
                            runtime.notify_parent_of_worktree_retention(&task_id, format!("worktree-git-operation-{task_id}"),
                                format!("Background task {task_id} is finished, but its worktree at {} is in the middle of a Git operation, so prefrontal kept it. Finish or abort that operation (for example `git cherry-pick --abort`), and prefrontal removes the worktree on its next cleanup pass. {error}", wt.path)).await;
                        }
                    }
                    if retry_refusal.as_ref().is_some_and(|value| value.lock().unwrap().starts_with("live process")) {
                        if let Some((key, text)) = crate::worktree_runtime::activity::live_holder_notice(store.as_ref(), &task_id, &wt.path, now).await {
                            runtime.notify_parent_of_worktree_retention(&task_id, key, text).await;
                        }
                    }
                    return;
                }
                // Wait only for another core operation to release its slot. No
                // identity or git probes repeat while that operation is active.
                // An actual bridge/validation refusal above ends this attempt.
                if Instant::now() >= deadline {
                    note_scheduled_cleanup_deferral(&wt.path, retry_refusal.as_deref(), "worktree operation slot is busy");
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        });
        #[cfg(any(test, feature = "test-support"))]
        record_scheduled_worktree_removal(&watched_task_id, removal);
        #[cfg(not(any(test, feature = "test-support")))]
        drop(removal);
    }

    // The caller retains the task operation guard until this synchronous worker returns.
    // The blocking worker can keep running after the async task awaiting it is cancelled.
    // Passing only required dependencies avoids retaining unrelated runtime connections and subscriptions.
    fn worktree_runtime_remove_worktree_held(
        store_try: &Arc<AlfonsoCoreStore>, run: ScheduledWorktreeRemoval,
        retry_refusal: Option<Arc<Mutex<String>>>,
        removal_failed: Option<Arc<std::sync::atomic::AtomicBool>>,
        kept_try: Arc<Mutex<Option<KeptLeftovers>>>,
        refused_try: Arc<Mutex<Option<String>>>,
        identity_consumer: Arc<dyn ProjectsConsumer>,
        config: crate::worktree::WorktreesConfig,
    ) -> bool {
        use $crate::checkouts::log::{
            log_reclaim_stop, log_removed_checkout_files, note_scheduled_cleanup_deferral,
        };
        use $crate::checkouts::pool::reclaim_pool_owner_records;
        use $crate::checkouts::preserve::{
            preserve_declared_artifacts_before_reclaim, preserve_scheduled_worktree_removal,
        };
        use $crate::checkouts::reclaim::persist_identity_reclaim_refusal;
        use $crate::checkouts::remove::{
            keep_finalized_mismatched_checkout, persist_scheduled_worktree_removal_result,
            persist_worktree_cleanup_result, read_scheduled_worktree_removal,
            reclaim_husk_after_git_failure,
        };
        let review_grace_ms = config.review_grace_ms;
        let ScheduledWorktreeRemoval {
            task_id: task_id_try, wt: wt_try, cleanup_run, delete_branch,
            validate_integration, reason, resume_branch_cleanup, ..
        } = run;
        let mark_removal_failed = || {
            if let Some(flag) = &removal_failed {
                flag.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        };
        let Some((fresh, current_worktree)) = read_scheduled_worktree_removal(
            store_try.as_ref(), &task_id_try, &wt_try, &cleanup_run,
        ) else {
            note_scheduled_cleanup_deferral(&wt_try.path, retry_refusal.as_deref(), "task or checkout no longer meets cleanup preconditions");
            return true;
        };
        let intent_version = fresh.worktree_version;
        let wt_try = current_worktree;
        if resume_branch_cleanup && !matches!(Path::new(&wt_try.path).try_exists(), Ok(false)) {
            return false;
        }
        if keep_finalized_mismatched_checkout(store_try.as_ref(), &fresh, &wt_try, intent_version, &Default::default()).is_some() { return true; }
        if reclaim_pool_owner_records(store_try.as_ref(), &task_id_try, Path::new(&wt_try.path),
            now_ms(), review_grace_ms).is_err() {
            note_scheduled_cleanup_deferral(&wt_try.path, retry_refusal.as_deref(), "worktree ownership check failed");
            return true;
        }
        let broken = if crate::worktree_reclaim::git_link_is_broken(Path::new(&wt_try.path)) {
            match crate::worktree_reclaim::admit_broken_checkout(&config, &task_id_try, &wt_try, Path::new(&wt_try.path)) {
                Ok(candidate) => Some(candidate),
                Err(refusal) => {
                    persist_identity_reclaim_refusal(store_try.as_ref(), &task_id_try, &wt_try, intent_version, &refusal, now_ms());
                    return true;
                }
            }
        } else { None };
        let filesystem_only = !resume_branch_cleanup && (broken.is_some() || git_free_reclaim_candidate(Path::new(&wt_try.path), Some(&wt_try)));
        if !filesystem_only || broken.is_some() {
            use crate::execution_binding::RemovalKind;
            let kind = if broken.is_some() { RemovalKind::MissingRegistration } else if resume_branch_cleanup { RemovalKind::RemainingBranch } else { RemovalKind::Checkout };
            if let Err(refusal) = crate::execution_binding::verify_removal_sync(identity_consumer, Arc::clone(store_try), &config, &task_id_try, &wt_try, kind) {
                persist_identity_reclaim_refusal(store_try.as_ref(), &task_id_try, &wt_try, intent_version, &refusal, now_ms());
                return true;
            }
        }
        // A verification build has no task/bridge lease. Leave the cleanup
        // intent pending for the janitor rather than waiting here for the build.
        if crate::worktree_runtime::activity::skip_removal_if_in_use(Path::new(&wt_try.path), now_ms(), retry_refusal.as_deref()) {
            return true;
        }
        let teardown_guard =
            match crate::worktree::begin_worktree_teardown(&wt_try.path) {
                Ok(guard) => {
                    crate::worktree::teardown_refusal_log_throttle()
                        .lock()
                        .expect("teardown refusal log poisoned")
                        .clear(&wt_try.path);
                    guard
                }
                Err(e) => {
                    if let Some(refusal) = &retry_refusal { *refusal.lock().unwrap() = e.clone(); }
                    // Reclaim can reschedule a retained checkout, so an unchanged
                    // teardown refusal is logged once and
                    // then at most hourly with a count of the repeats in between.
                    let decision = crate::worktree::teardown_refusal_log_throttle()
                        .lock()
                        .expect("teardown refusal log poisoned")
                        .record(&wt_try.path, &e, now_ms());
                    if let Some(suppressed) = decision {
                        let repeats = if suppressed > 0 {
                            format!(
                                " ({suppressed} identical refusals since the last report were not logged)"
                            )
                        } else {
                            String::new()
                        };
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: worktree removal ({reason}) could not claim teardown for {}: {e}{repeats}",
                            wt_try.path
                        );
                    }
                    return false;
                }
            };
        if teardown_guard.is_some()
            && crate::worktree::is_worktree_bridge_alive(&wt_try.path)
        {
            if let Some(refusal) = &retry_refusal { *refusal.lock().unwrap() = "bridge_live".into(); }
            log_reclaim_stop(
                &wt_try.path,
                "bridge_live",
                &format!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: worktree removal ({reason}) deferred for {}: task bridge still has live handles",
                    wt_try.path
                ),
            );
            return false;
        }
        if filesystem_only && broken.is_none() && !git_free_reclaim_candidate(Path::new(&wt_try.path), Some(&wt_try)) {
            return false;
        }
        let run = ScheduledWorktreeRemoval {
            task_id: task_id_try.clone(), wt: wt_try.clone(), intent_version,
            cleanup_run: fresh, delete_branch, validate_integration, reason, resume_branch_cleanup,
        };
        let kept = (!filesystem_only).then(|| crate::worktree::KeptCheckout::observe(&wt_try));
        let clean_mismatch = !filesystem_only && !resume_branch_cleanup && run.cleanup_run.finalized_at.is_some()
            && crate::worktree::clean_mismatched_worktree(&wt_try);
        let Some((mut cleanup_version, kept_tip)) = preserve_scheduled_worktree_removal(
            store_try.as_ref(), &run, filesystem_only, clean_mismatch, &retry_refusal,
            &mark_removal_failed, &kept_try, &refused_try,
        ) else { return true; };
        if let Some(candidate) = broken.as_ref() {
            let record: Value = serde_json::from_str(run.cleanup_run.worktree_json.as_deref().unwrap_or("null")).unwrap_or(Value::Null);
            let action = if !validate_integration || work_item_releases_untracked(store_try.as_ref(), &task_id_try) {
                crate::worktree::UnregisteredCheckoutAction::Discard
            } else { crate::worktree::UnregisteredCheckoutAction::Preserve };
            match crate::worktree::unregistered_checkout_files(candidate, &wt_try, record["tipSha"].as_str(), &leftovers_output_dir(Some(&run.cleanup_run), &wt_try), action) {
                Ok(paths) => log_removed_checkout_files(&task_id_try, &paths),
                Err(error) => {
                    mark_removal_failed();
                    persist_worktree_cleanup_result(store_try.as_ref(), &task_id_try, &wt_try, cleanup_version, Some(&error), Some(&error), validate_integration, now_ms());
                    return true;
                }
            }
        }
        if reclaim_pool_owner_records(store_try.as_ref(), &task_id_try, Path::new(&wt_try.path),
            now_ms(), review_grace_ms).is_err() { return false; }
        if resume_branch_cleanup && !matches!(Path::new(&wt_try.path).try_exists(), Ok(false)) {
            return false;
        }
        #[cfg(any(test, feature = "test-support"))]
        crate::task_lifecycle::closeout_ordering::before_removal(&task_id_try, &wt_try);
        let res = if let Some(candidate) = broken.as_ref() {
            if crate::worktree_reclaim::admit_broken_checkout(&config, &task_id_try, &wt_try, Path::new(&wt_try.path)).is_err() { return false; }
            crate::worktree::remove_unregistered_task_directory_after_teardown(candidate, Some(&wt_try.branch))
        } else if filesystem_only {
            if !git_free_reclaim_candidate(Path::new(&wt_try.path), Some(&wt_try)) { return false; }
            crate::worktree::remove_directory_after_teardown(&wt_try.path, None, None)
        } else {
            let Some(kept) = kept.map(|kept| kept.with_branch_tip(kept_tip)) else { return false; };
            if let Err(refusal) = crate::execution_binding::recheck_local(&wt_try) {
                persist_identity_reclaim_refusal(store_try.as_ref(), &task_id_try, &wt_try, cleanup_version, &refusal, now_ms());
                return true;
            }
            if !resume_branch_cleanup {
                preserve_declared_artifacts_before_reclaim(store_try.as_ref(), &task_id_try, &wt_try);
            }
            if clean_mismatch {
                if keep_finalized_mismatched_checkout(store_try.as_ref(), &run.cleanup_run, &wt_try, cleanup_version, &Default::default()).is_some() { return true; }
                crate::worktree::remove_clean_mismatched_worktree_after_teardown(&kept, &task_id_try, delete_branch)
            } else {
                crate::worktree::remove_kept_worktree_after_teardown(&kept, delete_branch)
            }
        };
        if !res.removed && !filesystem_only {
            if let Some(husk) = reclaim_husk_after_git_failure(
                store_try.as_ref(),
                &task_id_try,
                &wt_try,
                delete_branch,
                &mut cleanup_version,
                "worktree_cleanup",
                res.error.as_deref().unwrap_or_default(),
            ) {
                if husk.removed {
                    if let Some(husk_error) = husk.error.as_deref() {
                        eprintln!(
                            "[{PREFRONTAL_MODULE_ID}] WARN: husk cleanup for {} removed the directory but reported: {}",
                            wt_try.path, husk_error
                        );
                    }
                    persist_worktree_cleanup_result(
                        store_try.as_ref(),
                        &task_id_try,
                        &wt_try,
                        cleanup_version,
                        None,
                        None,
                        validate_integration,
                        now_ms(),
                    );
                    return true;
                }
            }
        }
        persist_scheduled_worktree_removal_result(
            store_try.as_ref(), &run, filesystem_only, cleanup_version,
            res, &mark_removal_failed,
        )
    }

pub async fn worktree_runtime_sweep_evidence_candidates(
        &self,
        candidates: Vec<crate::disk_truth::EvidenceWorktreeCandidate>,
        now: i64,
    ) -> usize {
        use $crate::checkouts::reclaim::evidence_consult_lookup;
        use $crate::checkouts::remove::{
            cleanup_slot_busy, run_bounded_worktree_removal, worktree_removal_permits,
        };
        let _step = worktree_timing::Step::enter("worktree_evidence_removal");
        let mut reclaimed = 0_usize;
        // The reclaim pass must not wait behind a removal holding the one cleanup slot:
        // a large checkout can take minutes to delete. Skip while it's busy; the next
        // pass sweeps again.
        if cleanup_slot_busy() {
            return reclaimed;
        }
        for candidate in candidates {
            let _folder = $crate::worktree_runtime::janitor::project_io::enter(&candidate.path);
            let lookup = evidence_consult_lookup(self.store.as_ref(), &candidate);
            if crate::worktree_reclaim::admit_evidence_candidate(
                candidate.clone(),
                lookup,
                now,
            )
            .is_err()
            {
                continue;
            }
            let store = Arc::clone(&self.store);
            let consult_id = candidate.consult_id.clone();
            let removed = run_bounded_worktree_removal(
                worktree_removal_permits(),
                || self.checkouts.slots().claim(&consult_id, "evidence reclaim"),
                move |guard| {
                let _guard = guard;
                let candidate = crate::disk_truth::revalidate_evidence_candidate(&candidate).ok()?;
                crate::worktree_reclaim::admit_evidence_candidate(
                    candidate.clone(),
                    evidence_consult_lookup(store.as_ref(), &candidate),
                    now,
                )
                .ok()?;
                match crate::worktree::probe_worktree_bridge_alive(
                    &candidate.path.to_string_lossy(),
                ) {
                    Ok(false) => {}
                    Ok(true) | Err(_) => return None,
                }
                let teardown_guard = match crate::worktree::begin_worktree_teardown(
                    &candidate.path.to_string_lossy(),
                ) {
                    Ok(Some(guard)) => guard,
                    Ok(None) | Err(_) => return None,
                };
                let candidate = match crate::disk_truth::revalidate_evidence_candidate(&candidate) {
                    Ok(candidate) => candidate,
                    Err(_) => return None,
                };
                if crate::worktree_reclaim::admit_evidence_candidate(
                    candidate.clone(),
                    evidence_consult_lookup(store.as_ref(), &candidate),
                    now,
                )
                .is_err()
                {
                    return None;
                }
                match crate::worktree::probe_worktree_bridge_alive(
                    &candidate.path.to_string_lossy(),
                ) {
                    Ok(false) => {}
                    Ok(true) | Err(_) => return None,
                }
                if crate::worktree_runtime::activity::skip_if_in_use(&candidate.path, now) {
                    return None;
                }
                let result = crate::worktree::remove_evidence_worktree_after_teardown(
                    &candidate.path,
                );
                drop(teardown_guard);
                result.removed.then_some(())
            })
            .await
            .and_then(Result::ok)
            .flatten()
            .is_some();
            reclaimed += usize::from(removed);
        }
        reclaimed
    }

    $crate::worktree_reclaim_pass_methods!();


    async fn worktree_runtime_send_reclaim_notices(&self) {
        use $crate::checkouts::preserve::PRESERVATION_FAILURE_TERMINAL_RETRIES;
        // Blocking reclaim workers cannot dispatch owner wakes. Drain their notices before
        // the sweep cadence gate, so a refusal is routed on the next maintenance tick.
        let notices = std::mem::take(&mut self.checkouts.health().lock().expect("health snapshot poisoned").worktree_retention_notices);
        for (task_id, error) in notices {
            self.notify_parent_of_worktree_retention(&task_id, format!("worktree-untracked-retained-{task_id}"), system_reminder(&format!("Background task {task_id}: reclaim kept its worktree rather than hashing or deleting untracked scratch. {error}"))).await;
        }
        let skipped = std::mem::take(&mut self.checkouts.health().lock().expect("health snapshot poisoned").worktree_skipped_untracked_notices);
        for (task_id, text) in skipped {
            self.notify_parent_of_worktree_retention(&task_id, format!("worktree-skipped-untracked-retained-{task_id}"), system_reminder(&text)).await;
        }
        // Terminal preservation failures notify the owner once (the effect id
        // deduplicates across passes): the checkout is kept, retries stop, and
        // the exact remaining paths stay on the task's work show record.
        let exhausted = std::mem::take(&mut self.checkouts.health().lock().expect("health snapshot poisoned").worktree_exhausted_notices);
        for (task_id, error) in exhausted {
            let path = self.checkouts.health().lock().expect("health snapshot poisoned")
                .worktree_preservation_failures.iter()
                .find(|row| row.task_id == task_id)
                .map(|row| row.path.clone())
                .unwrap_or_else(|| "its recorded path".to_string());
            self.notify_parent_of_worktree_retention(&task_id, format!("worktree-preservation-exhausted-{task_id}"), system_reminder(&format!("Background task {task_id}: worktree preservation failed {PRESERVATION_FAILURE_TERMINAL_RETRIES} consecutive times, so core recorded preservation as exhausted and will not retry it. The worktree is kept at {path}; the exact remaining paths are in the task's work show cleanup record. Discard the task to remove the worktree. Last error: {error}"))).await;
        }
    }

    async fn worktree_runtime_retry_finalized_worktree_removals(
        &self, now: i64, timeout: i64, review_grace_ms: i64,
        registrations: Arc<Mutex<crate::worktree_reclaim::RegistrationListings>>,
    ) {
        use $crate::checkouts::log::log_changeable_worktree_reclaim_refusal;
        use $crate::checkouts::preserve::worktree_preservation_waits_for_owner;
        use $crate::checkouts::reclaim::{
            persist_identity_reclaim_refusal, settle_stable_worktree_reclaim_refusal,
            worktree_reclaim_due, worktree_retained_for_task,
        };
        use $crate::checkouts::remove::keep_finalized_mismatched_checkout;
        let _step = worktree_timing::Step::enter("worktree_finalized_retries");
        let config = self.core_ctx.worktrees.lock().expect("worktrees poisoned").clone();
        match worktree_timing::measure("worktree_reclaim_rows", || self.store.list_worktree_reclaim_candidates()) {
            Ok(candidates) => {
                let task_owners = Arc::new($crate::worktree_runtime::checkout_owners::CheckoutTaskOwners::default());
                for task in candidates.into_iter().map(WorktreeReclaimCandidate::into_task_record) {
                    if worktree_preservation_waits_for_owner(self.checkouts.health(), &task.background_task_id) { continue; }
                    if self.work.worker_is_paused(&task.background_task_id) { continue; }
                    if worktree_retained_for_task(self.store.as_ref(), &task, now) {
                        crate::worktree_runtime::janitor::post_closed_overflow_notice(self.store.as_ref(), &task, now);
                        continue;
                    }
                    if worktree_cleanup_completed(&task) {
                        continue;
                    }
                    let closed_older = self.store.is_closed_older_execution(&task.background_task_id).unwrap_or(false);
                    if closed_older && self.store.closed_execution_stop_confirmed(&task.background_task_id) != Ok(true) { continue; }
                    if !closed_older && task.terminal_reason.as_deref() == Some("cancelled")
                        && !worktree_cleanup_started(&task)
                    {
                        let aborts_settled =
                            self.cancel_abort_intent_ids(&task).ok().is_some_and(|ids| {
                                ids.is_empty() || self.cancel_abort_intents_allow_cleanup(&ids)
                            });
                        // A hung or unprovable abort defers destructive cleanup, but not forever:
                        // the configured inactivity window remains the outer bound for retry.
                        if !aborts_settled
                            && !worktree_reclaim_due(self.store.as_ref(), &task, now, timeout, review_grace_ms)
                        {
                            continue;
                        }
                    }
                    let Some(wt) = parse_worktree(&task) else {
                        continue;
                    };
                    let _folder = $crate::worktree_runtime::janitor::project_io::enter(&wt.repo_root);
                    // A previous attempt can remove the directory and fail to delete its branch.
                    // Resume Git cleanup in that case, not the filesystem-only cleanup path.
                    let Some(checkout_absent) = $crate::worktree_runtime::recreated_checkout::is_gone(&wt.path).await else { continue; };
                    // The tip is recorded before every required branch deletion. Without this
                    // record, keep the old absent-path behavior, including during a repo outage.
                    let attempted_branch_cleanup = worktree_cleanup_value(&task, "tipRecordedAt")
                        .and_then(|value| value.as_i64()).is_some();
                    let resume_branch_cleanup = if checkout_absent && attempted_branch_cleanup {
                        let worktree = wt.clone();
                        match tokio::task::spawn_blocking(move || crate::worktree::task_branch_tip_for_cleanup(&worktree)).await {
                            Ok(Ok(tip)) => tip.is_some(),
                            // An unreadable repository does not prove the attempted deletion succeeded.
                            Ok(Err(_)) => true,
                            Err(_) => continue,
                        }
                    } else { false };
                    if checkout_absent && !resume_branch_cleanup {
                        settle_stable_worktree_reclaim_refusal(self.store.as_ref(), &task, &wt, "path_absent", now);
                        continue;
                    }
                    if crate::worktree_runtime::reclaim_retry::cooling_down(Path::new(&wt.path), crate::worktree_runtime::reclaim_retry::Leg::Finalized, now) {
                        continue;
                    }
                    let owner_store = Arc::clone(&self.store);
                    let owner_task = task.clone();
                    let owner_worktree = wt.clone();
                    let task_owners = Arc::clone(&task_owners);
                    match tokio::task::spawn_blocking(move || {
                        keep_finalized_mismatched_checkout(owner_store.as_ref(), &owner_task, &owner_worktree, owner_task.worktree_version, &task_owners)
                    }).await {
                        Ok(Some(error)) => {
                            self.notify_parent_of_worktree_head_mismatch(&task.background_task_id, &wt, &error).await;
                            continue;
                        }
                        Ok(None) => {}
                        Err(_) => continue,
                    }
                    if !resume_branch_cleanup && !git_free_reclaim_candidate(Path::new(&wt.path), Some(&wt)) {
                        if let Err(refusal) = crate::execution_binding::verify_removal(self.projects_consumer(), Arc::clone(&self.store), &config, &task.background_task_id, &wt, crate::execution_binding::RemovalKind::Checkout).await {
                            persist_identity_reclaim_refusal(self.store.as_ref(), &task.background_task_id, &wt, task.worktree_version, &refusal, now);
                            drop(crate::worktree_runtime::reclaim_retry::Attempt::begin(
                                Path::new(&wt.path), Some(&wt), &task.background_task_id,
                                crate::worktree_runtime::reclaim_retry::task_state(Some(&task), None), None, now, crate::worktree_runtime::reclaim_retry::Leg::Finalized,
                            ));
                            continue;
                        }
                        let verdict_worktree = wt.clone();
                        let verdict_registrations = Arc::clone(&registrations);
                        // The verdict lists the repository's registrations with `git worktree
                        // list` and inspects the checkout on disk, so it runs on the blocking pool.
                        let verdict = tokio::task::spawn_blocking(move || {
                            let mut listings = verdict_registrations.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                            crate::worktree_reclaim::finalized_reclaim_path_verdict_in(&verdict_worktree, &mut listings)
                        })
                        .await
                        .unwrap_or_else(|error| crate::worktree_reclaim::FinalizedReclaimPathVerdict::Retry {
                            reason: format!("registration check worker failed: {error}"),
                        });
                        match verdict {
                            crate::worktree_reclaim::FinalizedReclaimPathVerdict::Admit => {}
                            // The path vanished after the first check. The next pass must
                            // check the branch before settling an absent checkout.
                            crate::worktree_reclaim::FinalizedReclaimPathVerdict::Settle { reason: "path_absent" } => continue,
                            crate::worktree_reclaim::FinalizedReclaimPathVerdict::Settle { reason } => {
                                // An unregistered checkout will not be repaired by the next
                                // identical sweep, so stamp it before an admission is logged.
                                // Busy bridges, leases, teardown claims, and lookup failures are
                                // changeable and deliberately continue through the retry path instead.
                                settle_stable_worktree_reclaim_refusal(
                                    self.store.as_ref(),
                                    &task,
                                    &wt,
                                    reason,
                                    now,
                                );
                                continue;
                            }
                            crate::worktree_reclaim::FinalizedReclaimPathVerdict::Retry { reason } => {
                                drop(crate::worktree_runtime::reclaim_retry::Attempt::begin(
                                    Path::new(&wt.path), Some(&wt), &task.background_task_id,
                                    crate::worktree_runtime::reclaim_retry::task_state(Some(&task), None), None, now, crate::worktree_runtime::reclaim_retry::Leg::Finalized,
                                ));
                                log_changeable_worktree_reclaim_refusal(
                                    Path::new(&wt.path),
                                    Some(&task.background_task_id),
                                    &reason,
                                );
                                continue;
                            }
                        }
                    }
                    let reason = if closed_older {
                        "discarded-retry"
                    } else if worktree_cleanup_requires_validation(&task) {
                        "finalized-retry"
                    } else {
                        "discarded-retry"
                    };
                    self.worktree_runtime_schedule_worktree_removal_at(
                        &task.background_task_id,
                        wt,
                        task.worktree_version,
                        true,
                        reason,
                        now,
                        resume_branch_cleanup,
                    );
                }
            }
            Err(error) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: finalized worktree cleanup retry list failed: {error}"
            ),
        }
    }

    async fn worktree_runtime_schedule_disk_worktree_removal(
        &self, prepared: DiskReclaimPrepared, queued: QueuedDiskRemoval,
        window: WorktreeReclaimWindow,
    ) {
        use $crate::checkouts::log::log_disk_truth_refusal;
        use $crate::checkouts::reclaim::persist_identity_reclaim_refusal;
        #[cfg(any(test, feature = "test-support"))]
        use $crate::checkouts::remove::record_scheduled_worktree_removal;
        use $crate::checkouts::remove::{run_bounded_worktree_removal, worktree_removal_permits};
        let WorktreeReclaimWindow { now, .. } = window;
        let config = self.core_ctx.worktrees.lock().expect("worktrees poisoned").clone();
        let DiskReclaimPrepared {
            candidate,
            identity_version,
            bound,
            admission,
            admit,
            missing_registration, finalized_husk,
            filesystem_only,
            retry_attempt,
        } = prepared;
        if !filesystem_only {
            let Some(worktree) = bound.as_ref() else {
                log_disk_truth_refusal(&candidate, Some(&candidate.task_id), "execution_binding_missing", "Git candidate has no recorded repository provenance", now);
                return;
            };
            let _folder = $crate::worktree_runtime::janitor::project_io::enter(&worktree.repo_root);
            if let Err(refusal) = crate::execution_binding::verify_removal(self.projects_consumer(), Arc::clone(&self.store), &config, &candidate.task_id, worktree, crate::execution_binding::RemovalKind::Checkout).await {
                persist_identity_reclaim_refusal(self.store.as_ref(), &candidate.task_id, worktree, identity_version, &refusal, now);
                return;
            }
        }
        let ops = self.checkouts.slots().clone();
        let task_id = candidate.task_id.clone();
        let store = Arc::clone(&self.store);
        let health_store_snapshot = Arc::clone(self.checkouts.health());
        let identity_consumer = self.projects_consumer();
        let runtime = self.clone();
        let mismatch_slot = Arc::new(Mutex::new(None));
        let mismatch_try = Arc::clone(&mismatch_slot);
        let notify_task_id = candidate.task_id.clone();
        // Queued behind the process-wide removal bound; the task's op slot is claimed
        // only once a removal slot is free, and a busy slot skips to the next pass. The
        // retry record travels with the claim so that a skip records no backoff: the
        // removal never ran, and a backoff would make the next passes skip it too.
        #[cfg(any(test, feature = "test-support"))]
        let watched_task_id = candidate.task_id.clone();
        let removal = tokio::spawn(async move {
            let stopped = if admission.special == Some(crate::worktree_reclaim::SpecialReclaim::Detached) {
                let proof = async {
                    let task = store.get_task(&task_id).ok()??;
                    if task.session_id.as_deref().is_none_or(str::is_empty) { return None; }
                    let status = tokio::time::timeout(Duration::from_secs(3), runtime.work.prompt_session_status(runtime.work_context().ports, &task)).await.ok()?;
                    crate::worktree_runtime::reclaim_proof::StoppedDetached::observe(&task, status)
                }.await;
                if proof.is_none() { retry_attempt.abandon(); return; }
                proof
            } else { None };
            let _ = run_bounded_worktree_removal(
                worktree_removal_permits(),
                // The queue place travels with the claim and is released before the task's
                // operation slot, so the first pass that can claim that slot again may also
                // queue the checkout again. A busy slot releases it at once.
                move || match ops.claim(&task_id, "worktree removal") {
                    Some(guard) => Some((guard, queued, retry_attempt)),
                    None => {
                        retry_attempt.abandon();
                        None
                    }
                },
                move |(guard, queued, retry_attempt)| {
                    let _guard = guard;
                    let _queued = queued;
                    Self::worktree_runtime_reclaim_disk_worktree_held(
                        &store, &health_store_snapshot,
                        DiskReclaimPrepared {
                            candidate, identity_version, bound, admission, admit,
                             missing_registration, finalized_husk, filesystem_only, retry_attempt,
                        },
                         window, identity_consumer, config, mismatch_try, stopped,
                    );
                },
            ).await;
            let mismatch = mismatch_slot.lock().expect("head mismatch slot poisoned").take();
            if let Some((wt, error)) = mismatch {
                runtime.notify_parent_of_worktree_head_mismatch(&notify_task_id, &wt, &error)
                    .await;
            }
        });
        #[cfg(any(test, feature = "test-support"))]
        record_scheduled_worktree_removal(&watched_task_id, removal);
        #[cfg(not(any(test, feature = "test-support")))]
        drop(removal);
    }

    // Operation and queue guards remain with the caller while this worker owns the retry record.
    fn worktree_runtime_reclaim_disk_worktree_held(
        store: &Arc<AlfonsoCoreStore>, health_store_snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
        prepared: DiskReclaimPrepared, window: WorktreeReclaimWindow,
        identity_consumer: Arc<dyn ProjectsConsumer>, config: crate::worktree::WorktreesConfig,
        mismatch_try: Arc<Mutex<Option<(crate::worktree::TaskWorktree, String)>>>,
        stopped: Option<crate::worktree_runtime::reclaim_proof::StoppedDetached>,
    ) {
        use $crate::checkouts::log::log_disk_truth_refusal;
        use $crate::checkouts::pool::{disk_truth_pool_lookup, reclaim_pool_path_owners};
        use $crate::checkouts::reclaim::{
            disk_truth_task_lookup, persist_identity_reclaim_refusal, task_annotation_for_reclaim,
            task_is_terminal_for_worktree_reclaim, worktree_resume_retention_active,
        };
        use $crate::checkouts::remove::maybe_interfere_worktree_cas;
        let DiskReclaimPrepared {
            identity_version, bound, admission, admit, missing_registration, finalized_husk, filesystem_only,
            mut retry_attempt, ..
        } = prepared;
        let WorktreeReclaimWindow { now, timeout, review_grace_ms } = window;
        if !filesystem_only || missing_registration {
            let Some(worktree) = bound.as_ref() else {
                log_disk_truth_refusal(&admission.candidate, Some(&admission.candidate.task_id), "preservation", "missing registration has no recorded repository or branch; directory retained", now);
                return;
            };
            use crate::execution_binding::RemovalKind;
            let kind = if missing_registration { RemovalKind::MissingRegistration } else { RemovalKind::Checkout };
            if let Err(refusal) = crate::execution_binding::verify_removal_sync(identity_consumer, Arc::clone(store), &config, &admission.candidate.task_id, worktree, kind) {
                persist_identity_reclaim_refusal(store.as_ref(), &admission.candidate.task_id, worktree, identity_version, &refusal, now);
                return;
            }
        }
        let original = admission.candidate.clone();
        let mut candidate = match crate::disk_truth::revalidate_candidate(&original) {
            Ok(candidate) => candidate,
            Err(error) => {
                log_disk_truth_refusal(
                    &original,
                    Some(&original.task_id),
                    "final_revalidation",
                    &error,
                    now,
                );
                return;
            }
        };
        let task_lookup = disk_truth_task_lookup(store.as_ref(), &candidate, now, review_grace_ms);
        if let crate::worktree_reclaim::TaskLookup::LookupFailed(error) = &task_lookup {
            log_disk_truth_refusal(
                &candidate,
                Some(&candidate.task_id),
                "task_lookup",
                error,
                now,
            );
            return;
        }
        let pool_lookup = disk_truth_pool_lookup(store.as_ref(), &candidate);
        let admission = match admit(
            candidate.clone(),
            task_lookup,
            pool_lookup,
            now,
            timeout,
            review_grace_ms,
        ) {
            Ok(admission) => admission,
            Err(refusal) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "final_admission",
                    &format!("candidate changed before reclaim: {refusal:?}"),
                    now,
                );
                return;
            }
        };
        candidate = admission.candidate;
        if crate::worktree_runtime::activity::skip_if_in_use(&candidate.path, now) {
            return;
        }
        match crate::worktree::probe_worktree_bridge_alive(
            &candidate.path.to_string_lossy(),
        ) {
            Ok(false) => {}
            Ok(true) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "live_handle",
                    "task bridge still has live handles",
                    now,
                );
                return;
            }
            Err(error) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "live_handle",
                    &error,
                    now,
                );
                return;
            }
        }
        let teardown_guard = match crate::worktree::begin_worktree_teardown(
            &candidate.path.to_string_lossy(),
        ) {
            Ok(Some(guard)) => guard,
            Ok(None) => return,
            Err(error) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "teardown_claim",
                    &error,
                    now,
                );
                return;
            }
        };
        // The teardown marker fences new bridge attaches. Repeat containment, identity,
        // age, task, pool, and liveness checks while the marker is held.
        candidate = match crate::disk_truth::revalidate_candidate(&candidate) {
            Ok(candidate) => candidate,
            Err(error) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "final_revalidation",
                    &error,
                    now,
                );
                drop(teardown_guard);
                return;
            }
        };
        let task_lookup = disk_truth_task_lookup(store.as_ref(), &candidate, now, review_grace_ms);
        let pool_lookup = disk_truth_pool_lookup(store.as_ref(), &candidate);
        let admission = match admit(
            candidate,
            task_lookup,
            pool_lookup,
            now,
            timeout,
            review_grace_ms,
        ) {
            Ok(admission) => admission,
            Err(refusal) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: disk-truth final admission refused: {refusal:?}");
                drop(teardown_guard);
                return;
            }
        };
        let admission_message =
            crate::worktree_reclaim::disk_truth_admission_text(&admission);
        let candidate = admission.candidate.clone();
        match crate::worktree::probe_worktree_bridge_alive(
            &candidate.path.to_string_lossy(),
        ) {
            Ok(false) => {}
            Ok(true) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "live_handle",
                    "task bridge became live during reclaim race",
                    now,
                );
                drop(teardown_guard);
                return;
            }
            Err(error) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "live_handle",
                    &error,
                    now,
                );
                drop(teardown_guard);
                return;
            }
        }

        if filesystem_only && !(if missing_registration { crate::worktree_reclaim::has_missing_worktree_registration(&candidate) } else { git_free_reclaim_candidate(&candidate.path, admission.task.as_ref().filter(|_| !finalized_husk).and_then(|task| task.worktree.as_ref())) }) {
            log_disk_truth_refusal(&candidate, Some(&candidate.task_id), "identity_changed", "filesystem-only candidate gained Git metadata or an execution binding", now);
            drop(teardown_guard);
            return;
        }
        let overflow = admission.special == Some(crate::worktree_reclaim::SpecialReclaim::CleanOverflow);
        let task_for_cleanup = if admission.task.is_some() {
            match store.get_task(&candidate.task_id) {
                Ok(Some(task))
                    if (task_is_terminal_for_worktree_reclaim(&task) || stopped.is_some_and(|proof| proof.still_current(&task)))
                        && (if finalized_husk { finalized_cleanup_complete(store, &task) } else { missing_registration || task.finalized_at.is_none() || overflow })
                        && (if overflow { crate::worktree_runtime::reclaim_proof::overflow_retained(&task) } else { !worktree_manual_recovery_required(&task) })
                        && !(uncarried_files_retain_checkout(store.as_ref(), &task) || unsettled_delivery_retains_checkout(store.as_ref(), &task))
                        && !worktree_resume_retention_active(store.as_ref(), &task, now, review_grace_ms) =>
                {
                    let mut annotation = task_annotation_for_reclaim(&task);
                    let Ok(recycled_pool_pointer) = crate::worktree_reclaim::validate_disk_reclaim_pointer(
                        &candidate, annotation.worktree.as_ref(), || finalized_husk,
                    ) else { return; };
                    if recycled_pool_pointer { annotation.worktree = None; }
                    // The row is stamped reclaimed only after the directory is gone.
                    // Every check between here and the removal can still keep the
                    // directory, and a row stamped reclaimed while its directory exists
                    // drops out of the unfinalized-task and known-path listings.
                    let overflow_row = overflow.then_some(task.row_version);
                    if overflow_row.is_some() && filesystem_only { return; }
                    Some((annotation, task.worktree_version, overflow_row, recycled_pool_pointer))
                }
                Ok(Some(_)) | Ok(None) | Err(_) => {
                    drop(teardown_guard);
                    return;
                }
            }
        } else {
            None
        };
        let (task_for_cleanup, claimed_version, overflow_row, recycled_pool_pointer) = match task_for_cleanup {
            Some((annotation, version, overflow_row, recycled)) => (Some(annotation), Some(version), overflow_row, recycled),
            None => (None, None, None, false),
        };
        // Confirm the checkout version and delivery hold again just before deletion.
        let pool_owners = Mutex::new(Vec::new());
        let row_unchanged = || -> bool {
            let Some(expected_version) = claimed_version else { return true; };
            match reclaim_pool_path_owners(store.as_ref(), &candidate, now, review_grace_ms) {
                Ok(Some(owners)) => *pool_owners.lock().unwrap() = owners,
                Ok(None) => {
                    if !matches!(store.worktree_path_has_other_owner(
                        &candidate.task_id, &candidate.path.to_string_lossy(),
                    ), Ok(false)) { return false; }
                }
                Err(_) => return false,
            }
            maybe_interfere_worktree_cas(store.as_ref(), &candidate.task_id);
            let detail = match store.get_task(&candidate.task_id) {
                Ok(Some(current)) if current.worktree_version == expected_version
                    && (!finalized_husk || finalized_git_free_husk(store, &current, &candidate.path))
                    && (!recycled_pool_pointer || crate::worktree_reclaim::points_to_recycled_pool_slot(&candidate, parse_worktree(&current).as_ref()))
                    && stopped.is_none_or(|proof| proof.still_current(&current))
                    && overflow_row.is_none_or(|version| version == current.row_version)
                    && !unsettled_delivery_retains_checkout(store.as_ref(), &current) => return true,
                Ok(Some(current)) => format!("task row changed before reclaim (version {})", current.worktree_version),
                Ok(None) => "task row disappeared before reclaim".to_string(),
                Err(error) => error.to_string(),
            };
            log_disk_truth_refusal(&candidate, Some(&candidate.task_id), "task_cas", &detail, now);
            false
        };
        if !matches!(
            disk_truth_pool_lookup(store.as_ref(), &candidate),
            crate::worktree_reclaim::PoolLookup::NotPool
        ) {
            log_disk_truth_refusal(
                &candidate,
                Some(&candidate.task_id),
                "pool_lookup",
                "pool ownership changed before cleanup",
                now,
            );
            drop(teardown_guard);
            return;
        }
        match crate::worktree::probe_worktree_bridge_alive(
            &candidate.path.to_string_lossy(),
        ) {
            Ok(false) => {}
            Ok(true) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "live_handle",
                    "task bridge became live before cleanup",
                    now,
                );
                drop(teardown_guard);
                return;
            }
            Err(error) => {
                log_disk_truth_refusal(
                    &candidate,
                    Some(&candidate.task_id),
                    "live_handle",
                    &error,
                    now,
                );
                drop(teardown_guard);
                return;
            }
        }
        if let Err(error) = crate::disk_truth::revalidate_candidate(&candidate) {
            log_disk_truth_refusal(
                &candidate,
                Some(&candidate.task_id),
                "pre_cleanup_revalidation",
                &error,
                now,
            );
            drop(teardown_guard);
            return;
        }
        Self::worktree_runtime_apply_disk_worktree_reclaim(
            store, health_store_snapshot,
            DiskReclaimCleanup {
                candidate: &candidate, task_for_cleanup: &task_for_cleanup,
                // Removing the planned directory does not reclaim the slot named in the row.
                claimed_version: claimed_version.filter(|_| !recycled_pool_pointer),
                bound: &bound, filesystem_only, missing_registration, finalized_husk, window,
                pool_owners: &pool_owners, overflow_clean_only: overflow_row.is_some(),
            },
            teardown_guard, &mut retry_attempt, row_unchanged, admission_message, mismatch_try,
        );
    }

    // All final read/admission fences passed. Keep the marker through preservation and row writes.
    fn worktree_runtime_apply_disk_worktree_reclaim(
        store: &Arc<AlfonsoCoreStore>, health_store_snapshot: &Arc<Mutex<HealthStoreSnapshot>>,
        cleanup: DiskReclaimCleanup<'_>,
        teardown_guard: crate::worktree::WorktreeTeardownGuard,
        retry_attempt: &mut crate::worktree_runtime::reclaim_retry::Attempt,
        row_unchanged: impl Fn() -> bool, admission_message: String,
        mismatch_try: Arc<Mutex<Option<(crate::worktree::TaskWorktree, String)>>>,
    ) {
        use $crate::checkouts::log::{
            log_disk_truth_refusal, log_kept_worktree_head_mismatch, log_removed_checkout_files,
            log_worktree_reclaim_admission, reclaim_stop_log_throttle,
        };
        use $crate::checkouts::preserve::{
            clear_worktree_preservation_failure, commit_reclaim_worktree_changes,
            ensure_terminal_preservation_row, note_worktree_preservation_failure,
            note_worktree_preservation_owner_wait, preservation_exhausted_marker,
            preserve_declared_artifacts_before_reclaim, record_preservation_exhausted,
            terminal_preservation_row, PRESERVATION_FAILURE_TERMINAL_RETRIES,
        };
        #[cfg(any(test, feature = "test-support"))]
        use $crate::checkouts::ready::{
            RECLAIM_BRANCH_READY_ERROR_IDENTITY_BREAK, RECLAIM_BRANCH_READY_IDENTITY_REFUSALS,
        };
        use $crate::checkouts::reclaim::worktree_for_disk_candidate;
        let DiskReclaimCleanup {
            candidate, task_for_cleanup, bound, claimed_version, filesystem_only,
            missing_registration, finalized_husk, window, pool_owners, overflow_clean_only,
        } = cleanup;
        let now = window.now;
        log_worktree_reclaim_admission(admission_message);
        if retry_attempt.defer_if_git_unavailable(filesystem_only) { return; }
        // Either the durable exhaustion marker or the terminal row stops preservation retries.
        // An explicit discard can still remove the checkout and clear the marker.
        let exhausted_marker = store
            .get_task(&candidate.task_id)
            .ok()
            .flatten()
            .and_then(|task| preservation_exhausted_marker(&task));
        let exhausted_row =
            terminal_preservation_row(&health_store_snapshot, &candidate.task_id);
        if exhausted_marker.is_some() || exhausted_row.is_some() {
            if exhausted_marker.is_none() {
                if let Some(row) = exhausted_row.as_ref() {
                    record_preservation_exhausted(
                        store.as_ref(),
                        &candidate.task_id,
                        &row.last_error,
                        now,
                    );
                }
            }
            if exhausted_row.is_none() {
                if let Some(marker) = exhausted_marker.as_ref() {
                    ensure_terminal_preservation_row(
                        &health_store_snapshot,
                        &candidate,
                        marker,
                        now,
                    );
                }
            }
            log_disk_truth_refusal(
                &candidate,
                Some(&candidate.task_id),
                "preservation",
                &format!(
                    "preservation recorded exhausted after {} consecutive failures; worktree retained without retry; discard the task to remove it",
                    PRESERVATION_FAILURE_TERMINAL_RETRIES
                ),
                now,
            );
            drop(teardown_guard);
            return;
        }
        let (worktree, attempted_branch, repo_root) = if filesystem_only {
            // Do not run Git to rediscover that a plain directory is not a checkout,
            // and never search its parent directory for a repository to borrow.
            if !(if missing_registration { crate::worktree_reclaim::has_missing_worktree_registration(&candidate) } else { git_free_reclaim_candidate(&candidate.path, task_for_cleanup.as_ref().filter(|_| !finalized_husk).and_then(|task| task.worktree.as_ref())) }) {
                drop(teardown_guard);
                return;
            }
            let branch = task_for_cleanup.as_ref().and_then(|task| task.worktree.as_ref()).map(|worktree| worktree.branch.clone()).filter(|branch| !branch.is_empty());
            (None, branch, None)
        } else {
            worktree_for_disk_candidate(&candidate, task_for_cleanup.as_ref())
        };
        let mut preservation_failure = None;
        if let Some(worktree) = worktree.as_ref() {
            preserve_declared_artifacts_before_reclaim(store.as_ref(), &candidate.task_id, worktree);
        }
        let result = if overflow_clean_only {
            let Some(worktree) = worktree else { return; };
            crate::worktree::clean_reclaim::remove_after_teardown(&worktree, row_unchanged)
        } else if let Some(worktree) = worktree {
            let kept = crate::worktree::KeptCheckout::observe(&worktree);
            let git = crate::worktree::task_git_scope(&worktree, &candidate.task_id);
            match git.as_ref().map_err(|message| crate::worktree::WorktreeStateRefusal {
                code: "worktree_uninspectable", message: message.clone(),
            }).and_then(|_| crate::worktree::require_worktree_branch_ready(
                &worktree,
                "preserve and reclaim the inactive worktree",
            )) {
                Ok(()) => match if work_item_releases_untracked(store.as_ref(), &candidate.task_id) {
                    let paths = crate::worktree::authored_reclaim_leftovers(&worktree.path, &worktree.repo_root)
                        .map(|entries| entries.into_iter().map(|entry| entry.path).collect::<Vec<_>>()).unwrap_or_default();
                    log_removed_checkout_files(&candidate.task_id, &paths);
                    crate::worktree::commit_released_worktree_changes(&worktree.path, &candidate.task_id, &worktree.base_sha)
                } else { commit_reclaim_worktree_changes(&worktree.path, &candidate.task_id, &worktree.base_sha) } {
                    crate::worktree::WipCommitOutcome::Clean => {
                        if !row_unchanged() {
                            drop(teardown_guard);
                            return;
                        }
                        crate::worktree::remove_kept_worktree_after_teardown(&kept, false)
                    }
                    crate::worktree::WipCommitOutcome::Committed(_) => {
                        if let Err(error) =
                            crate::disk_truth::revalidate_candidate_identity(&candidate)
                        {
                            log_disk_truth_refusal(
                                &candidate,
                                Some(&candidate.task_id),
                                "pre_cleanup_identity",
                                &error,
                                now,
                            );
                            drop(teardown_guard);
                            return;
                        }
                        if !row_unchanged() {
                            drop(teardown_guard);
                            return;
                        }
                        crate::worktree::remove_kept_worktree_after_teardown(&kept, false)
                    }
                    crate::worktree::WipCommitOutcome::SkippedUntracked(paths) => {
                        if let Err(error) = crate::disk_truth::revalidate_candidate_identity(candidate) {
                            log_disk_truth_refusal(candidate, Some(&candidate.task_id), "pre_cleanup_identity", &error, now);
                            drop(teardown_guard);
                            return;
                        }
                        let detail = note_worktree_preservation_owner_wait(&health_store_snapshot, candidate, paths);
                        retry_attempt.defer_to_preservation_retry();
                        log_disk_truth_refusal(candidate, Some(&candidate.task_id), "preservation", &detail, now);
                        drop(teardown_guard);
                        return;
                    }
                    crate::worktree::WipCommitOutcome::Failed(error) => {
                        let preservation_error =
                            format!("WIP preservation failed: {error}");
                        if let Err(identity_error) =
                            crate::disk_truth::revalidate_candidate_identity(&candidate)
                        {
                            log_disk_truth_refusal(
                                &candidate,
                                Some(&candidate.task_id),
                                "pre_cleanup_identity",
                                &identity_error,
                                now,
                            );
                            drop(teardown_guard);
                            return;
                        }
                        if crate::worktree::is_untracked_preservation_refusal(&error) {
                            // This is expected retention of owner-controlled scratch, not
                            // a broken core service. Do not add it to degraded-health rows.
                            clear_worktree_preservation_failure(&health_store_snapshot, &candidate.task_id);
                            health_store_snapshot.lock().expect("health snapshot poisoned").worktree_retention_notices.insert(candidate.task_id.clone(), error.clone());
                        } else {
                            let newly_terminal = note_worktree_preservation_failure(
                                &health_store_snapshot,
                                &candidate,
                                preservation_error.clone(),
                                None,
                                now,
                            );
                            if newly_terminal {
                                record_preservation_exhausted(
                                    store.as_ref(),
                                    &candidate.task_id,
                                    &preservation_error,
                                    now,
                                );
                                health_store_snapshot.lock().expect("health snapshot poisoned").worktree_exhausted_notices.insert(candidate.task_id.clone(), preservation_error.clone());
                            }
                            retry_attempt.defer_to_preservation_retry();
                        }
                        log_disk_truth_refusal(
                            &candidate,
                            Some(&candidate.task_id),
                            "preservation",
                            &format!(
                                "reclaim refused after preservation failure; attempted branch={} error={preservation_error}",
                                attempted_branch.as_deref().unwrap_or("<absent>")
                            ),
                            now,
                        );
                        drop(teardown_guard);
                        return;
                    }
                },
                Err(error) => {
                    #[cfg(any(test, feature = "test-support"))]
                    {
                        let break_identity = {
                            let mut target = RECLAIM_BRANCH_READY_ERROR_IDENTITY_BREAK
                                .lock()
                                .expect("branch-ready identity hook poisoned");
                            if target.as_deref() == Some(candidate.task_id.as_str()) {
                                target.take();
                                true
                            } else {
                                false
                            }
                        };
                        if break_identity {
                            let moved = candidate.path.with_extension("identity-break");
                            std::fs::rename(&candidate.path, &moved)
                                .expect("move candidate before identity revalidation");
                            std::fs::create_dir(&candidate.path)
                                .expect("replace candidate before identity revalidation");
                        }
                    }
                    if let Err(identity_error) =
                        crate::disk_truth::revalidate_candidate_identity(&candidate)
                    {
                        #[cfg(any(test, feature = "test-support"))]
                        RECLAIM_BRANCH_READY_IDENTITY_REFUSALS
                            .lock()
                            .expect("branch-ready identity refusals poisoned")
                            .push(candidate.task_id.clone());
                        log_disk_truth_refusal(
                            &candidate,
                            Some(&candidate.task_id),
                            "pre_cleanup_identity",
                            &identity_error,
                            now,
                        );
                        drop(teardown_guard);
                        return;
                    }
                    let preservation_error = error.to_string();
                    let newly_terminal = note_worktree_preservation_failure(
                        &health_store_snapshot,
                        &candidate,
                        preservation_error.clone(),
                        Some(error.code),
                        now,
                    );
                    if newly_terminal {
                        record_preservation_exhausted(
                            store.as_ref(),
                            &candidate.task_id,
                            &preservation_error,
                            now,
                        );
                        health_store_snapshot.lock().expect("health snapshot poisoned").worktree_exhausted_notices.insert(candidate.task_id.clone(), preservation_error.clone());
                    }
                    retry_attempt.defer_to_preservation_retry();
                    if error.code == "worktree_head_mismatch" {
                        *mismatch_try.lock().expect("head mismatch slot poisoned") =
                            Some((worktree.clone(), preservation_error.clone()));
                    }
                    if error.code == "worktree_head_mismatch"
                        && store.get_task(&candidate.task_id).ok().flatten().is_some_and(|task| task.finalized_at.is_some())
                    {
                        log_kept_worktree_head_mismatch(&worktree.path, &preservation_error);
                    } else {
                        log_disk_truth_refusal(
                            &candidate,
                            Some(&candidate.task_id),
                            "preservation",
                            &format!(
                                "reclaim refused after preservation failure; attempted branch={} error={preservation_error}",
                                attempted_branch.as_deref().unwrap_or("<absent>")
                            ),
                            now,
                        );
                    }
                    drop(teardown_guard);
                    return;
                }
            }
        } else {
            if missing_registration {
                let preservation = (|| {
                    let worktree = bound.as_ref().ok_or("missing recorded worktree")?;
                    let task = store.get_task(&candidate.task_id).map_err(|error| error.to_string())?
                        .ok_or("missing task row for preservation")?;
                    let value: Value = serde_json::from_str(task.worktree_json.as_deref().unwrap_or("null"))
                        .map_err(|error| error.to_string())?;
                    if work_item_releases_untracked(store.as_ref(), &candidate.task_id) {
                        crate::worktree::unregistered_checkout_files(
                            &candidate, worktree, value["tipSha"].as_str(), &leftovers_output_dir(Some(&task), worktree),
                            crate::worktree::UnregisteredCheckoutAction::Discard,
                        ).map(|paths| log_removed_checkout_files(&candidate.task_id, &paths))
                    } else { crate::worktree::preserve_unregistered_checkout(
                        &candidate, worktree, value["tipSha"].as_str(),
                        &leftovers_output_dir(Some(&task), worktree),
                    ) }
                })();
                if let Err(error) = preservation {
                    log_disk_truth_refusal(&candidate, Some(&candidate.task_id), "preservation", &format!("unregistered checkout retained: {error}"), now);
                    health_store_snapshot.lock().expect("health snapshot poisoned").worktree_retention_notices.insert(candidate.task_id.clone(), error);
                    drop(teardown_guard);
                    return;
                }
            } else if !finalized_husk {
                preservation_failure = Some(
                    "branch or repository identity was unavailable; no branch was guessed".to_string(),
                );
            }
            if !row_unchanged() {
                drop(teardown_guard);
                return;
            }
            if missing_registration {
                crate::worktree::remove_unregistered_task_directory_after_teardown(
                    &candidate,
                    attempted_branch.as_deref(),
                )
            } else {
                crate::worktree::remove_directory_after_teardown(
                    &candidate.path.to_string_lossy(),
                    repo_root.as_deref(),
                    attempted_branch.as_deref(),
                )
            }
        };
        if let Some(error) = preservation_failure.as_deref() {
            log_disk_truth_refusal(
                &candidate,
                Some(&candidate.task_id),
                "preservation",
                &format!(
                    "reclaim proceeded after preservation failure; attempted branch={} error={error}",
                    attempted_branch.as_deref().unwrap_or("<absent>")
                ),
                now,
            );
        }
        if preservation_failure.is_none() || result.removed {
            clear_worktree_preservation_failure(&health_store_snapshot, &candidate.task_id);
        }
        if result.removed {
            // The directory is gone, so the row may now say so. A row written during
            // the removal keeps its newer state unstamped; readiness checks the path
            // itself and re-creates a missing checkout from its branch on revival.
            if let Some(expected_version) = claimed_version {
                let owners = pool_owners.lock().unwrap();
                let stamped = if owners.is_empty() {
                    store.mark_worktree_reclaimed(&candidate.task_id, expected_version, now)
                } else {
                    store.mark_worktree_owners_reclaimed(&owners, now)
                };
                match stamped {
                    Ok(WorktreeCasOutcome::Applied { .. }) => {}
                    Ok(WorktreeCasOutcome::Lost { current }) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: reclaimed worktree {} but task {} changed during removal (version {current}); not stamped reclaimed",
                        candidate.path.display(), candidate.task_id
                    ),
                    Err(error) => eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] WARN: reclaimed worktree {} but could not stamp task {} reclaimed: {error}",
                        candidate.path.display(), candidate.task_id
                    ),
                }
            }
            let mut throttle = reclaim_stop_log_throttle().lock().expect("reclaim stop log poisoned");
            throttle.clear(&candidate.path.to_string_lossy());
            if let Some(worktree) = bound.as_ref() { throttle.clear(&worktree.path); }
        }
        if !result.removed {
            let error = result.error.as_deref().unwrap_or("directory cleanup failed");
            if !crate::worktree::is_operator_lock_refusal(error) {
                log_disk_truth_refusal(&candidate, Some(&candidate.task_id), "cleanup", error, now);
            }
        }
        drop(teardown_guard);
    }

    };
}
pub use crate::worktree_runtime_methods;
