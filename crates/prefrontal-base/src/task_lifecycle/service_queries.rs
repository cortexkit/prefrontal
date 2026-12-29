use crate::clock::now_ms;
use crate::op_error::ManagerOpError;
use crate::task_lifecycle::broca_provider_retry::broca_provider_retry_wait;
use crate::task_lifecycle::work_delivery_items::build_completion_result_text;
use crate::task_lifecycle::work_delivery_items::build_result_text;
use crate::task_lifecycle::work_delivery_items::HostStatusProbe;
use crate::task_lifecycle::work_launch_items::COMPLETED_DELIVERY_BACKFILL_LIMIT;
use crate::task_lifecycle::work_params::opt_str;
use crate::task_lifecycle::work_params::req_str;
use crate::task_lifecycle::work_ports::OwnedWorkCx;
use crate::task_lifecycle::work_ports::WorkCx;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::is_terminal_state_token;
use crate::task_lifecycle::work_prompt_items::CompletionFreshness;
use crate::task_lifecycle::work_service::WorkService;
use crate::task_lifecycle::DeliveryBackfillScope;
use crate::worker_liveness::service_items::synthesized_commit_evidence_delivery;
use crate::worker_liveness::service_items::CommittedDeliveryEvidence;
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::failure_detail::render_failure_fields as render_failure_value;
use prefrontal_core::manager::store::CompletedDeliveryBackfillDisposition;
use prefrontal_core::manager::store::ManagerTaskListOrder;
use prefrontal_core::manager::store::ManagerTaskListStatus;
use prefrontal_core::manager::store::ManagerTaskPageQuery;
use prefrontal_core::manager::store::TaskCasOutcome;
use prefrontal_core::manager::store::TaskStateUpdate;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_record::SUPERSEDED_BY_RETRY;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::WORK_EXECUTION_RECONCILE_LIMIT;
use serde_json::json;
use serde_json::Value;
use std::path::Path;
use std::sync::Arc;

impl WorkService {
    pub fn task_lifecycle_force_state_op(&self, params: Value) -> Result<Value, ManagerOpError> {
        let task_id = req_str(&params, "backgroundTaskId")?;
        let task_state = req_str(&params, "taskState")?;
        // REFUSE to plant a TERMINAL token directly: that would bypass terminalize_with_intents
        // (no abort intent, no parent notify, no slot release, no queue/candidacy cleanup, and
        // recovery_state left `live`). This diagnostic op is for planting MID-FLIGHT recovery
        // tokens only; terminalization must always go through the shared terminal core.
        if is_terminal_state_token(&task_state) {
            return Err(ManagerOpError::invalid(format!(
                "force_state refuses terminal token '{task_state}' (terminalize must go through finalize_terminal)"
            )));
        }
        if prefrontal_core::manager::task_state::parse_state_token(&task_state).is_none() {
            return Err(ManagerOpError::invalid(
                "force_state needs a known taskState that is not terminal",
            ));
        }
        let status = opt_str(&params, "statusSnapshot").unwrap_or_else(|| task_state.clone());
        // Diagnostics bypass legal state transitions, but still validate the token
        // and require the task's row version to match during the store update.
        let cur = self
            .ctx
            .store
            .get_task(&task_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError {
                code: "not_found",
                message: "force_state found no task with this backgroundTaskId".into(),
            })?;
        let upd = TaskStateUpdate {
            task_state: Some(task_state),
            status_snapshot: Some(status),
            ..Default::default()
        };
        match self.ctx.store.update_task_state(&task_id, &upd, cur.row_version, now_ms())
            .map_err(ManagerOpError::store)? {
            TaskCasOutcome::Applied { .. } => Ok(json!({ "ok": true })),
            TaskCasOutcome::Lost => Err(ManagerOpError {
                code: "conflict",
                message: "The task changed while force_state was writing. Read it again before you retry.".into(),
            }),
        }
    }

    /// Read one full task record (the plugin tool surface's `get_task`). Returns the whole
    /// `ManagerTaskRecord` (camelCase serde) so the consumer needs no second read, or
    /// `{ "found": false }` for an unknown id.
    pub fn task_lifecycle_get_task_op(
        &self,
        ports: &dyn WorkPorts,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let task_id = req_str(&params, "backgroundTaskId")?;
        let task = self
            .ctx
            .store
            .get_task(&task_id)
            .map_err(|e| ManagerOpError::store(e.to_string()))?;
        match task {
            Some(t) => Ok(self.task_with_awaiting(&t)),
            None => Ok(ports
                .pending_consult_clarification_task_view(&task_id)?
                .unwrap_or_else(|| json!({ "found": false }))),
        }
    }

    /// Serialize a task record + decorate it with `awaitingParent` (the durable blocking ask, if any)
    /// so the plugin tool adapter is a PURE record→BackgroundTask mapper with NO extra wire call per
    /// task. The ask read is co-located in the same store (one connection), so this is one local SQL.
    /// A read error degrades to no `awaitingParent` (the tool then treats the task as not-blocked,
    /// matching the plugin's prior decorateAwaitingParent which also swallowed read errors).
    pub fn task_with_awaiting(&self, task: &ManagerTaskRecord) -> Value {
        let mut v = render_failure_value(&serde_json::to_value(task).unwrap_or_else(|_| json!({})));
        if let Ok(Some(ask)) =
            AskStore::get_active_for_task(self.ctx.store.as_ref(), &task.background_task_id)
        {
            if self.parent_ask_blocks_display(task, &ask, None) {
                v["awaitingParent"] = json!({ "requestID": ask.request_id, "question": ask.question, "askedAt": ask.asked_at });
            }
        }
        if let Some(wait) = self.project_cap_wait(task) {
            v["projectCapWait"] = json!(wait);
        }
        if let Some(queue) = self.queued_launch_status(task) {
            v["queue"] = queue;
        }
        if let Some(wait) = broca_provider_retry_wait(task) {
            v["providerRetry"] = json!(wait);
        }
        if let Some(pause) = crate::task_lifecycle::runner_wait::spend_limit_for_task(task) {
            v["pausedStatus"] = json!(crate::llm_runner_consumer::SPEND_LIMIT_PAUSE_LABEL);
            if let Some(detail) = pause.detail {
                v["spendLimit"] = json!(detail);
            }
        } else if let Some(label) = crate::task_lifecycle::runner_wait::account_limit_for_task(task)
        {
            v["pausedStatus"] = json!(label);
        }
        if let Some(status) = self.worker_pause_annotation(&task.background_task_id) {
            v["pausedStatus"] = json!(status);
            v["pause"] = json!(self
                .ctx
                .store
                .get_task_pause(&task.background_task_id)
                .ok()
                .flatten());
        }
        if let Ok(events) = self.ctx.store.task_pause_events(&task.background_task_id) {
            if !events.is_empty() {
                v["pauseEvents"] = json!(events);
            }
        }
        v
    }

    /// List tasks parented under `parentSessionId`. A paramless request preserves the original
    /// bare-array wire reply for old plugins. Supplying any list option selects the bounded envelope
    /// protocol; filtering and paging happen in SQLite before ask decoration and serialization.
    pub fn task_lifecycle_list_tasks_for_parent_op(
        &self,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.list_tasks_for_parent_op_with_decorator(params, |task| self.task_with_awaiting(task))
    }

    pub fn list_tasks_for_parent_op_with_decorator<F>(
        &self,
        params: Value,
        mut decorate: F,
    ) -> Result<Value, ManagerOpError>
    where
        F: FnMut(&ManagerTaskRecord) -> Value,
    {
        let parent = req_str(&params, "parentSessionId")?;
        let has_list_options = ["status", "order", "limit", "offset"]
            .iter()
            .any(|field| params.get(field).is_some());
        if !has_list_options {
            let mut tasks = self
                .ctx
                .store
                .list_tasks_by_parent(&parent)
                .map_err(|e| ManagerOpError::store(e.to_string()))?;
            tasks.sort_by(|a, b| b.time_created.cmp(&a.time_created));
            return Ok(Value::Array(tasks.iter().map(&mut decorate).collect()));
        }

        let status = match params.get("status") {
            None | Some(Value::Null) => ManagerTaskListStatus::All,
            Some(Value::String(value)) => match value.as_str() {
                "all" => ManagerTaskListStatus::All,
                "active" => ManagerTaskListStatus::Active,
                "terminal" => ManagerTaskListStatus::Terminal,
                "needs_resume" => ManagerTaskListStatus::NeedsResume,
                _ => {
                    return Err(ManagerOpError::invalid(
                        "status must be active, terminal, needs_resume, or all",
                    ))
                }
            },
            Some(_) => {
                return Err(ManagerOpError::invalid(
                    "status must be active, terminal, needs_resume, or all",
                ))
            }
        };
        let order = match params.get("order") {
            None | Some(Value::Null) => ManagerTaskListOrder::Newest,
            Some(Value::String(value)) => match value.as_str() {
                "newest" => ManagerTaskListOrder::Newest,
                "oldest" => ManagerTaskListOrder::Oldest,
                _ => return Err(ManagerOpError::invalid("order must be newest or oldest")),
            },
            Some(_) => return Err(ManagerOpError::invalid("order must be newest or oldest")),
        };
        let limit = match params.get("limit") {
            None | Some(Value::Null) => 50,
            Some(Value::Number(value)) => value
                .as_u64()
                .filter(|limit| *limit > 0)
                .map(|limit| limit.min(100) as usize)
                .ok_or_else(|| ManagerOpError::invalid("limit must be a positive integer"))?,
            _ => return Err(ManagerOpError::invalid("limit must be a positive integer")),
        };
        let offset = match params.get("offset") {
            None | Some(Value::Null) => 0,
            Some(Value::Number(value)) => value
                .as_u64()
                .and_then(|offset| usize::try_from(offset).ok())
                .ok_or_else(|| ManagerOpError::invalid("offset must be a non-negative integer"))?,
            _ => {
                return Err(ManagerOpError::invalid(
                    "offset must be a non-negative integer",
                ))
            }
        };
        let page = self
            .ctx
            .store
            .list_tasks_by_parent_page(
                &parent,
                ManagerTaskPageQuery {
                    status,
                    order,
                    limit,
                    offset,
                },
            )
            .map_err(|error| ManagerOpError::store(error))?;
        let tasks = page.tasks.iter().map(&mut decorate).collect::<Vec<_>>();
        let has_more = page.offset.saturating_add(tasks.len()) < page.total_count;
        Ok(json!({
            "tasks": tasks,
            "totalCount": page.total_count,
            "limit": page.limit,
            "offset": page.offset,
            "hasMore": has_more,
        }))
    }

    /// Stop earlier executions that a newer execution of the same standalone item
    /// replaced while they were still non-terminal, for example a worker parked after
    /// a host crash and then retried with `work run`. The store marks each one
    /// superseded by its replacement; this then ends its manager task as cancelled the
    /// way `work cancel` stops a worker: its Broca session is aborted and its scope
    /// commands are killed. Unlike a cancel, the task is not finalized and its checkout
    /// is not discarded, so its branch and preserved refs stay available to
    /// `continue_from`. The item and the replacing execution are left alone, and the
    /// owner gets no notice: the retry reply already named the new execution.
    ///
    /// Runs right after a retry records its execution (with that item's id), and at
    /// boot and on the recovery cadence (with `None`) for executions already left in
    /// this state. Returns how many executions this call stopped.
    pub async fn run_replaced_execution_retirement(
        self: &Arc<Self>,
        cx: OwnedWorkCx,
        work_item_id: Option<&str>,
    ) -> usize {
        let ports = cx.ports;
        let replaced = match self
            .ctx
            .store
            .retire_replaced_executions(work_item_id, now_ms())
        {
            Ok(replaced) => replaced,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: replaced-execution retirement failed: {error}"
                );
                return 0;
            }
        };
        let mut stopped = 0;
        for execution in replaced {
            let task_id = execution.background_task_id.as_str();
            let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
                continue;
            };
            let state = task
                .task_state
                .clone()
                .unwrap_or_else(|| task.status_snapshot.clone());
            if is_terminal_state_token(&state) || task.finalized_at.is_some() {
                continue;
            }
            // A queued execution must not be started by the promote pass after this.
            self.queued.lock().expect("queued poisoned").remove(task_id);
            // Detached states accept only SessionDeleted -> Cancelled, as in cancel.
            let event = if state.starts_with("detached") {
                TaskTransitionEvent::SessionDeleted
            } else {
                TaskTransitionEvent::CancelTask
            };
            // Stop reason shown on the replaced execution in work show and logs.
            let reason = format!(
                "{SUPERSEDED_BY_RETRY}: stopped because {} is a newer run of {}; its saved work can still be continued from",
                execution.replaced_by, execution.work_item_id
            );
            match self
                .finalize_terminal_durable_at_row_version(ports.as_ref(), &task, event, "cancelled", Some(reason), false, true, false, None, true)
                .await
            {
                Ok(Some(tail)) => {
                    stopped += 1;
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] retired execution {task_id} of {} ({state}): replaced by {}",
                        execution.work_item_id, execution.replaced_by
                    );
                    // The terminal state and its abort intents are durable now; the
                    // reconciler redrives them if this eager dispatch is lost.
                    let rt = Arc::clone(self); let rt_ports = ports.clone();
                    tokio::spawn(async move {
                        rt.run_terminal_tail(rt_ports.as_ref(), tail).await;
                    });
                }
                Ok(None) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: replaced execution {task_id} of {} was not stopped this pass",
                    execution.work_item_id
                ),
                Err(error) => eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: replaced execution {task_id} of {} could not be stopped: {}",
                    execution.work_item_id, error.message
                ),
            }
        }
        stopped
    }

    /// Repair a bounded batch of captured deliveries missing their manager terminal
    /// transition or a finalized run's completion notice. The store's stale-generation
    /// fence keeps current workers out of this recovery path.
    pub async fn run_stranded_work_execution_reconciliation(&self, cx: &WorkCx<'_>) -> usize {
        let ports = cx.ports;
        use prefrontal_core_store::FINALIZED_NOTICE_REPAIR_WINDOW_MS;
        let candidates = match self
            .ctx
            .store
            .reconcile_stranded_work_executions(WORK_EXECUTION_RECONCILE_LIMIT)
        {
            Ok(candidates) => candidates,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: stranded work-execution reconciliation failed: {error}");
                return 0;
            }
        };
        let selected = candidates.len();
        let mut repaired = 0;
        for (id, version, has_delivery) in candidates {
            let Ok(Some(mut task)) = self.ctx.store.get_task(&id) else {
                continue;
            };
            if task.row_version != version {
                continue;
            }
            if !has_delivery {
                match self.ctx.store.get_result(&id) {
                    Err(_) => {
                        self.defer_stranded_repair(&task, "delivery_read_unavailable");
                        continue;
                    }
                    Ok(Some(result))
                        if !crate::delivery::current_run_delivery(
                            &result,
                            task.started_at.unwrap_or(task.time_created),
                        ) =>
                    {
                        self.defer_stranded_repair(&task, "current_run_delivery_missing");
                        continue;
                    }
                    _ => {}
                }
            }
            if has_delivery && matches!(task.task_state.as_deref(), Some("running" | "starting")) {
                let watermark = self
                    .ctx
                    .store
                    .list_task_result_declarations(&id)
                    .ok()
                    .and_then(|results| {
                        results
                            .into_iter()
                            .filter(|result| {
                                result.snapshotted_at
                                    >= task.started_at.unwrap_or(task.time_created)
                                    && crate::delivery::work_surface_delivery_value(
                                        result.result_text.as_deref(),
                                    )["status"]
                                        == "completed"
                            })
                            .map(|result| result.snapshotted_at)
                            .max()
                    });
                // A snapshot alone is review evidence, not a transcript watermark. Let the
                // ordinary completion path probe the host before claiming that worker.
                let Some(watermark) = watermark else {
                    self.defer_stranded_repair(&task, "current_run_watermark_unavailable");
                    continue;
                };
                if let Some(session) = task.session_id.as_deref().filter(|s| !s.is_empty()) {
                    let Some(provider) = task.owner_provider_id.as_deref() else {
                        self.defer_stranded_repair(&task, "owner_provider_missing");
                        continue;
                    };
                    let directory = parse_worktree(&task).map(|w| w.path);
                    match self
                        .session_status_for_provider(ports, session, provider, directory.as_deref())
                        .await
                    {
                        HostStatusProbe::Unconfirmed => {
                            self.defer_stranded_repair(&task, "host_status_unconfirmed");
                            continue;
                        }
                        HostStatusProbe::Active => {
                            continue;
                        }
                        HostStatusProbe::Idle | HostStatusProbe::Gone => {}
                    }
                }
                // The same claim every completion path takes, so a held ask, an undelivered
                // background sidekick answer, a pause, or a row changed since selection all keep
                // this worker running here exactly as they would on the live completion path.
                let Some(claimed_version) = self
                    .claim_completion_row_version(
                        ports,
                        &task,
                        watermark,
                        CompletionFreshness::AtRowVersion {
                            row_version: version,
                        },
                    )
                    .await
                else {
                    continue;
                };
                let Ok(Some(claimed)) = self.ctx.store.get_task(&id) else {
                    continue;
                };
                if claimed.row_version != claimed_version {
                    continue;
                }
                task = claimed;
            }
            let (event, reason) = if has_delivery {
                (
                    TaskTransitionEvent::SnapshotCommitted,
                    "work_execution_reconciled_completed_with_delivery",
                )
            } else {
                (
                    TaskTransitionEvent::SnapshotFailed,
                    "work_execution_reconciled_error_without_delivery",
                )
            };
            if task.finalized_at.is_some()
                && task.task_state.as_deref() == Some("completed")
                && task.status_snapshot == "completed"
            {
                // Only recent finalizations are repaired. Tasks finalized before the
                // current notice ids existed have no intent under today's id even when
                // their owner was told, so repairing them re-sent month-old completions
                // to every head; bounding the repair prevents that fan-out.
                if task.finalized_at.is_some_and(|at| {
                    now_ms().saturating_sub(at) > FINALIZED_NOTICE_REPAIR_WINDOW_MS
                }) {
                    continue;
                }
                // A frozen delivery snapshot can qualify a reconciliation candidate
                // without proving that this run completed. A completion notification
                // still requires this run's latest declaration to report completed.
                let current_declaration = self
                    .ctx
                    .store
                    .get_result(&id)
                    .ok()
                    .flatten()
                    .filter(|result| {
                        crate::delivery::current_run_delivery(
                            result,
                            task.started_at.unwrap_or(task.time_created),
                        )
                    })
                    .is_some_and(|result| {
                        crate::delivery::work_surface_delivery_value(result.result_text.as_deref())
                            ["status"]
                            == "completed"
                    });
                if !current_declaration {
                    continue;
                }
            }
            if let Ok(Some(tail)) = self
                .finalize_terminal_durable_at_row_version(
                    ports,
                    &task,
                    event,
                    reason,
                    None,
                    has_delivery,
                    false,
                    false,
                    Some(task.row_version),
                    false,
                )
                .await
            {
                repaired += 1;
                self.run_terminal_tail(ports, tail).await;
            }
        }
        if selected > 0 {
            eprintln!("[{PREFRONTAL_MODULE_ID}] stranded reconciliation: selected={selected} repaired={repaired}");
        }
        repaired
    }

    pub async fn task_lifecycle_run_completed_delivery_backfill(&self) -> usize {
        self.task_lifecycle_run_completed_delivery_backfill_for(DeliveryBackfillScope::Window)
            .await
    }

    /// Repair the completed tasks in `scope` that lack a tagged delivery.
    pub async fn task_lifecycle_run_completed_delivery_backfill_for(
        &self,
        scope: DeliveryBackfillScope,
    ) -> usize {
        match self
            .ctx
            .store
            .pending_delivery_captures(COMPLETED_DELIVERY_BACKFILL_LIMIT as u32)
        {
            Ok(tasks) => {
                for task in tasks {
                    self.capture_delivery_snapshot_best_effort(&task).await;
                }
            }
            Err(error) => eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN pending delivery snapshot query failed: {error}"
            ),
        }
        #[cfg(any(test, feature = "test-support"))]
        self.delivery_backfill_list_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let tasks = match &scope {
            DeliveryBackfillScope::Window => self
                .ctx
                .store
                .list_completed_work_missing_delivery(COMPLETED_DELIVERY_BACKFILL_LIMIT),
            DeliveryBackfillScope::Tasks(task_ids) => {
                self.ctx.store.list_completed_work_missing_delivery_among(
                    task_ids,
                    COMPLETED_DELIVERY_BACKFILL_LIMIT,
                )
            }
        };
        let tasks = match tasks {
            Ok(tasks) => tasks,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: completed-delivery backfill query failed: {error}"
                );
                return 0;
            }
        };
        let mut repaired = 0;
        for task in tasks {
            let worktree_exists =
                parse_worktree(&task).is_some_and(|worktree| Path::new(&worktree.path).is_dir());
            if !worktree_exists {
                let disposition = if task
                    .owner_provider_id
                    .as_deref()
                    .is_some_and(|owner| !owner.is_empty())
                {
                    CompletedDeliveryBackfillDisposition::OwnerPrunedIrreparable
                } else {
                    CompletedDeliveryBackfillDisposition::Irreparable
                };
                if let Err(error) = self
                    .ctx
                    .store
                    .record_completed_delivery_backfill_disposition(
                        &task.background_task_id,
                        disposition,
                        now_ms(),
                    )
                {
                    eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: completed-delivery backfill could not persist irreparable disposition for {}: {error}", task.background_task_id);
                }
                continue;
            }
            if self.backfill_completed_delivery_from_messages(&task, None) {
                self.capture_delivery_snapshot_best_effort(&task.background_task_id)
                    .await;
                repaired += 1;
            }
        }
        if repaired > 0 {
            eprintln!(
                "[alfonso-core] recovery: re-harvested {repaired} completed work delivery record(s) (limit={COMPLETED_DELIVERY_BACKFILL_LIMIT})"
            );
        }
        repaired
    }

    pub fn task_completion_result_text(
        &self,
        task: &ManagerTaskRecord,
        messages: &[prefrontal_core::manager::canonical::CanonicalMessage],
        since: i64,
    ) -> Option<String> {
        let fresh = self
            .ctx
            .store
            .get_task(&task.background_task_id)
            .ok()
            .flatten();
        let prior = task;
        let task = fresh.as_ref().unwrap_or(prior);
        if crate::finalization_contract::contract_agent(task.agent.as_deref())
            != Some(crate::finalization_contract::ContractAgent::Mason)
        {
            return build_completion_result_text(messages, since);
        }
        // Check the declaration against the fresh task's start time. A new task row
        // need not have a new run document or service-tier metadata.
        let state = self.worker_reads.run_state(
            if task.substrate_run_json == prior.substrate_run_json
                && task.routing_json == prior.routing_json
                && task.model_json == prior.model_json
            {
                prior
            } else {
                task
            },
        );
        let delivery = crate::finalization_contract::mason_delivery_for_task_since_with_state(
            task,
            &state,
            messages,
            i64::MIN,
        );
        if crate::finalization_contract::mason_submission_report_with_state(task, &state)
            .is_some_and(|report| report.submitted_reply().is_some() || report.validation_failed())
        {
            return delivery;
        }
        match (build_result_text(messages, since), delivery) {
            (Some(summary), Some(delivery)) => Some(
                crate::finalization_contract::splice_result_block(&summary, &delivery),
            ),
            (None, delivery) => delivery,
            (summary, None) => summary,
        }
    }

    pub fn backfill_completed_delivery_from_messages(
        &self,
        task: &ManagerTaskRecord,
        messages: Option<&[prefrontal_core::manager::canonical::CanonicalMessage]>,
    ) -> bool {
        let since = task.started_at.unwrap_or(task.time_created);
        let harvested = messages
            .and_then(|messages| self.task_completion_result_text(task, messages, since))
            .filter(|text| crate::delivery::work_surface_delivery_value(Some(text)).is_object());
        let (result_text, source_session_id) = if let Some(harvested) = harvested {
            (
                harvested,
                task.session_id
                    .as_deref()
                    .filter(|session_id| !session_id.is_empty())
                    .unwrap_or("delivery-backfill-transcript")
                    .to_string(),
            )
        } else if let Some((worktree, evidence)) =
            self.completed_delivery_backfill_evidence(task, now_ms())
        {
            (
                synthesized_commit_evidence_delivery(&worktree, &evidence),
                "system_synthesized_from_commit_evidence".to_string(),
            )
        } else {
            return false;
        };
        self.ctx
            .store
            .record_backfilled_delivery(
                &task.background_task_id,
                &result_text,
                &source_session_id,
                now_ms(),
            )
            .unwrap_or(false)
    }

    /// Delay another probe when Git is unreadable or has no usable commit evidence.
    /// Persist the delay so a checkout waiting to retry cannot fill a later batch.
    pub fn completed_delivery_backfill_evidence(
        &self,
        task: &ManagerTaskRecord,
        now: i64,
    ) -> Option<(crate::worktree::TaskWorktree, CommittedDeliveryEvidence)> {
        let run = task.started_at.unwrap_or(task.time_created);
        let id = &task.background_task_id;
        let store = &self.ctx.store;
        let failures = match store.completed_delivery_probe_admission(id, run, now) {
            Ok(Some(failures)) => failures,
            Ok(None) => return None,
            Err(error) => {
                eprintln!("[{PREFRONTAL_MODULE_ID}] WARN: could not read delivery retry for {id}: {error}");
                return None;
            }
        };
        if let Ok(Some(evidence)) = self.completed_undeclared_evidence_or_unreadable(task) {
            return Some(evidence);
        }
        let retry_after =
            now.saturating_add(crate::worktree_runtime::reclaim_retry::pass_backoff_ms(
                DELIVERY_BACKFILL_BACKSTOP_MS,
                failures + 1,
            ));
        if let Err(error) =
            store.defer_completed_delivery_probe(id, run, failures, now, retry_after)
        {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: could not record delivery retry for {id}: {error}"
            );
        }
        None
    }
}

/// After a complete() delivery-backfill pass, skip relaunch until a result write re-arms
/// the due flag or this interval elapses. The backstop exists because a result written by
/// a crashed pass before the flag was set would otherwise wait forever.
pub const DELIVERY_BACKFILL_BACKSTOP_MS: i64 = 10 * 60_000;
