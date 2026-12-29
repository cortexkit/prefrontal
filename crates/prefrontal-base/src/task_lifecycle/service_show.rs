use crate::clock::now_ms;
use crate::delivery::path_history::DeliveryPathHistory;
use crate::delivery_review::{FullReviewPlan, MutationEvidenceSummary, TOOL_REVIEW_FALLBACK_FIELD};
use crate::llm_runner_consumer::{spending_wait_pause_label, SpendingWait};
use crate::op_error::ManagerOpError;
use crate::project_root_guard::root_paths_equal;
use crate::task_lifecycle::broca_provider_retry::broca_provider_retry_wait;
use crate::task_lifecycle::work_delivery_items::first_unsatisfied_blocker;
use crate::task_lifecycle::work_delivery_items::format_notice_time;
use crate::task_lifecycle::work_delivery_items::startup_steers_for_show_from;
use crate::task_lifecycle::work_delivery_items::work_show_pending_ask;
use crate::task_lifecycle::work_launch_items::prompt_account_wait_text;
use crate::task_lifecycle::work_launch_items::RunPromptLanding;
use crate::task_lifecycle::work_params::opt_str;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::execution_never_started;
use crate::task_lifecycle::work_prompt_items::is_terminal_state_token;
use crate::task_lifecycle::work_prompt_items::task_project_root;
use crate::task_lifecycle::work_recovery_items::broca_quota_record_from;
use crate::task_lifecycle::work_service::WorkService;
use crate::task_lifecycle::work_session_items::broca_recovery_history_from;
use crate::work_run_state::broca_context_overflow_stop_from;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::runs_on_llm_runner;
use crate::work_view_render;
use crate::worktree::{task_checkout::parse_worktree, TaskWorktree};
use crate::worktree_runtime::service_items::uncarried_files_reclaim_hold;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::ask::types::AskPurpose;
use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::manager::store::TaskCasOutcome;
use prefrontal_core::manager::store::TaskStateUpdate;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::work_graph::types::WorkItemDepType;
use prefrontal_core::work_graph::types::WorkItemStatus;
use prefrontal_core::work_graph::WorkGraphStore;
use serde_json::json;
use serde_json::Value;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;

struct RenderedDelivery {
    review: String,
    fallback: Option<String>,
    evidence_summary: Option<MutationEvidenceSummary>,
    full_review: Option<FullReviewPlan>,
    next_offset: Option<usize>,
}

fn task_checkout_matches_path(task: &ManagerTaskRecord, path: &str) -> bool {
    parse_worktree(task).is_some_and(|worktree| root_paths_equal(&worktree.path, path))
}

fn delivery_checkout_owner<'a>(
    tasks: &'a [ManagerTaskRecord],
    checkout: &TaskWorktree,
) -> Option<&'a str> {
    let mut owners = tasks.iter().filter(|task| {
        parse_worktree(task).is_some_and(|worktree| {
            root_paths_equal(&worktree.repo_root, &checkout.repo_root)
                && root_paths_equal(&worktree.path, &checkout.path)
                && worktree.branch == checkout.branch
        })
    });
    let owner = owners.next()?;
    owners
        .next()
        .is_none()
        .then_some(owner.background_task_id.as_str())
}

fn repository_identity(checkout: &TaskWorktree) -> TaskWorktree {
    let mut repository = checkout.clone();
    repository.path = repository.repo_root.clone();
    repository
}

fn delivery_checkout_unverifiable() -> ManagerOpError {
    ManagerOpError {
        code: "root_identity_unverifiable",
        message: "root_identity_unverifiable".into(),
    }
}

impl WorkService {
    pub fn decorate_project_cap_waits(&self, ports: &dyn WorkPorts, value: &mut Value) {
        match value {
            Value::Object(object) => {
                if let Some(task_id) = object
                    .get("backgroundTaskId")
                    .or_else(|| {
                        object
                            .get("id")
                            .filter(|value| value.as_str().is_some_and(|id| id.starts_with("bg_")))
                    })
                    .and_then(Value::as_str)
                {
                    let task_id = task_id.to_string();
                    if let Some(status) = self.worker_pause_annotation(&task_id) {
                        object.insert("pausedStatus".into(), json!(status));
                        if let Ok(Some(pause)) = self.ctx.store.get_task_pause(&task_id) {
                            object.insert("pause".into(), json!(pause));
                        }
                    }
                    if let Ok(events) = self.ctx.store.task_pause_events(&task_id) {
                        if !events.is_empty() {
                            object.insert("pauseEvents".into(), json!(events));
                        }
                    }
                    if let Ok(Some(task)) = self.ctx.store.get_task(&task_id) {
                        if let Some(pause) =
                            crate::task_lifecycle::runner_wait::spend_limit_for_task(&task)
                        {
                            let label = crate::llm_runner_consumer::SPEND_LIMIT_PAUSE_LABEL;
                            if object.get("runnerWait").and_then(Value::as_str) != Some(label) {
                                object.entry("pausedStatus").or_insert_with(|| json!(label));
                            }
                            object.remove("idleStatus");
                            object.remove("stallWatch");
                            if let Some(detail) = pause.detail {
                                object.insert("spendLimit".into(), json!(detail));
                            }
                        } else if let Some(label) =
                            crate::task_lifecycle::runner_wait::account_limit_for_task(&task)
                        {
                            object.entry("pausedStatus").or_insert_with(|| json!(label));
                        }
                        if let Some(queue) = self.queued_launch_status(&task) {
                            object.insert("queue".into(), queue);
                        }
                        if let Some(wait) = self.project_cap_wait(&task) {
                            object.insert("projectCapWait".into(), json!(wait));
                        }
                    }
                }
                for (key, value) in object.iter_mut() {
                    if !matches!(key.as_str(), "pause" | "pauseEvents") {
                        self.decorate_project_cap_waits(ports, value);
                    }
                }
            }
            Value::Array(values) => {
                for value in values {
                    self.decorate_project_cap_waits(ports, value);
                }
            }
            _ => {}
        }
    }

    pub async fn task_lifecycle_work_show_broca_status_snapshot(
        &self,
        task: &ManagerTaskRecord,
        session_id: &str,
        run_id: &str,
    ) -> Result<crate::llm_runner_consumer::LlmRunnerStatusSnapshot, String> {
        #[cfg(any(test, feature = "test-support"))]
        {
            self.llm_runner_work_show_status_reads
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let delay_ms = self
                .llm_runner_work_show_status_delay_ms
                .load(std::sync::atomic::Ordering::SeqCst);
            if delay_ms > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
            }
            if let Some(snapshot) = self
                .llm_runner_status_override
                .lock()
                .expect("llm runner status override poisoned")
                .clone()
            {
                return Ok(snapshot);
            }
        }
        let consumer = Box::pin(self.llm_runner_consumer_for_session(session_id))
            .await
            .map_err(|error| error.message)?;
        crate::bus::broca_run_events::read_as(
            "work_show",
            consumer.status_snapshot(
                &task_project_root(&self.ctx.project_root, task),
                session_id,
                Some(run_id),
            ),
        )
        .await
        .map_err(|error| error.to_string())
    }

    pub async fn task_lifecycle_refresh_work_show_broca_step(
        &self,
        ports: &dyn WorkPorts,
        shown: &mut Value,
        plan: &crate::task_lifecycle::show_read::ReadPlan,
    ) {
        let Some(newest_id) = shown
            .get("newestExecutionId")
            .and_then(Value::as_str)
            .map(str::to_string)
        else {
            return;
        };
        let Some(task) = plan
            .tasks
            .iter()
            .find(|task| task.background_task_id == newest_id)
            .cloned()
        else {
            return;
        };
        if task.task_state.as_deref().unwrap_or(&task.status_snapshot) != "running"
            || task.finalized_at.is_some()
            || !runs_on_llm_runner(&task)
        {
            return;
        }
        let Some(session_id) = task.session_id.as_deref().filter(|id| !id.is_empty()) else {
            return;
        };
        let Some(run_id) = parse_llm_runner_run_state(&task)
            .status_run_id()
            .filter(|id| !id.is_empty())
            .map(str::to_string)
        else {
            return;
        };
        if !shown
            .get("executions")
            .and_then(Value::as_array)
            .is_some_and(|executions| {
                executions.iter().any(|execution| {
                    execution.get("backgroundTaskId").and_then(Value::as_str)
                        == Some(newest_id.as_str())
                })
            })
        {
            return;
        }

        let status = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            self.task_lifecycle_work_show_broca_status_snapshot(&task, session_id, &run_id),
        )
        .await;
        match status {
            Ok(Ok(snapshot))
                if snapshot
                    .run_id
                    .as_deref()
                    .is_none_or(|reported_run| reported_run == run_id) =>
            {
                let active = snapshot.state
                    == Some(crate::llm_runner_consumer::LlmRunnerLineageRunState::Active);
                // A live run may keep working after access_pending. Update the
                // displayed question and waiting-on-you action from its fresh
                // status, not merely from the presence of a permission card.
                if let Ok(Some(ask)) =
                    AskStore::get_active_for_task(self.ctx.store.as_ref(), &newest_id)
                {
                    if ask.purpose == AskPurpose::ToolPermission {
                        let waiting = self.parent_ask_blocks_display(
                            &task,
                            &ask,
                            Some(crate::llm_runner_consumer::map_status_snapshot(
                                &snapshot, false,
                            )),
                        );
                        if let Some(execution) =
                            shown["executions"].as_array_mut().and_then(|executions| {
                                executions
                                    .iter_mut()
                                    .find(|execution| execution["backgroundTaskId"] == newest_id)
                            })
                        {
                            if waiting {
                                execution["pendingAsk"] = work_show_pending_ask(&ask);
                            } else if let Some(execution) = execution.as_object_mut() {
                                execution.remove("pendingAsk");
                            }
                        }
                        if !matches!(shown["item"]["status"].as_str(), Some("done" | "cancelled")) {
                            if waiting {
                                shown["waiting_on_you"] = json!({"action":"answer_ask","blockingRow":ask.request_id,"predicate":"worker is idle with an unanswered permission ask","nextInvocation":format!("work({{action: \"prompt\", id: {:?}, prompt: \"<answer>\"}})", ask.request_id)});
                            } else if shown["waiting_on_you"]["blockingRow"] == ask.request_id {
                                shown["waiting_on_you"] = json!({"action":"nothing","predicate":"permission card is open but worker is not parked"});
                            }
                        }
                    }
                }
                ports.remember_broca_step(
                    &task.background_task_id,
                    Some(&run_id),
                    snapshot.state,
                    snapshot.step.clone(),
                );
                let step = ports.broca_step_for_task(&task.background_task_id, Some(&run_id));
                if let Some(execution) = shown
                    .get_mut("executions")
                    .and_then(Value::as_array_mut)
                    .and_then(|executions| {
                        executions.iter_mut().find(|execution| {
                            execution.get("backgroundTaskId").and_then(Value::as_str)
                                == Some(newest_id.as_str())
                        })
                    })
                    .and_then(Value::as_object_mut)
                {
                    execution.remove("modelStep");
                    execution.remove("brocaRunActive");
                    execution.remove("brocaRunEnded");
                    let account_limit_was_shown =
                        execution.remove("accountLimitPauseUntilMs").is_some()
                            || crate::task_lifecycle::runner_wait::account_limit_for_task(&task)
                                .is_some();
                    let spend_limit_was_shown = execution.remove("spendLimit").is_some()
                        || crate::task_lifecycle::runner_wait::spend_limit_for_task(&task)
                            .is_some();
                    if let Some(wait) = snapshot.spending_wait_pause() {
                        execution
                            .insert("runnerWait".into(), json!(spending_wait_pause_label(wait)));
                        execution.remove("idleStatus");
                        execution.remove("ownedStall");
                        execution.remove("stallWatch");
                    } else if let Some(label) = snapshot.limit_pause_label() {
                        execution.insert("runnerWait".into(), json!(label));
                        if snapshot.is_spend_limit_pause() {
                            if let Some(detail) = snapshot.spend_limit.as_ref() {
                                execution.insert("spendLimit".into(), json!(detail));
                            }
                            execution.remove("idleStatus");
                            execution.remove("ownedStall");
                            execution.remove("stallWatch");
                        } else {
                            execution.insert(
                                "accountLimitPauseUntilMs".into(),
                                json!(snapshot.resume_not_before_ms),
                            );
                        }
                    } else if account_limit_was_shown
                        || spend_limit_was_shown
                        || execution
                            .get("runnerWait")
                            .and_then(Value::as_str)
                            .is_some_and(|label| {
                                SpendingWait::all()
                                    .any(|wait| spending_wait_pause_label(wait) == label)
                            })
                    {
                        execution.remove("runnerWait");
                        if execution.get("pausedStatus").and_then(Value::as_str)
                            == Some(crate::llm_runner_consumer::SPEND_LIMIT_PAUSE_LABEL)
                        {
                            execution.remove("pausedStatus");
                        }
                    }
                    let mut observed = parse_llm_runner_run_state(&task);
                    observed.observe_ended_run(&snapshot, now_ms());
                    if crate::llm_runner_consumer::run_state_has_ended(snapshot.state) {
                        let held = observed.holds_ended_run();
                        if let Some(mut ended) = observed.ended_run {
                            if held {
                                ended.hold_reason = Some("pending delivery".into());
                            }
                            execution.insert("brocaRunEnded".into(), json!(ended));
                        }
                    }
                    if let Some(step) = step {
                        execution.insert("modelStep".into(), json!(step));
                    }
                    if active {
                        execution.insert("brocaRunActive".into(), json!(true));
                    }
                }
            }
            Ok(Ok(_)) => {
                ports.remember_broca_step(&task.background_task_id, Some(&run_id), None, None);
                self.log_work_show_broca_status_failure_once(
                    &task.background_task_id,
                    "run.status returned a different run id",
                );
                WorkService::clear_work_show_broca_step(shown, &newest_id);
            }
            Ok(Err(error)) => {
                ports.remember_broca_step(&task.background_task_id, Some(&run_id), None, None);
                self.log_work_show_broca_status_failure_once(&task.background_task_id, &error);
                WorkService::clear_work_show_broca_step(shown, &newest_id);
            }
            Err(_) => {
                ports.remember_broca_step(&task.background_task_id, Some(&run_id), None, None);
                self.log_work_show_broca_status_failure_once(
                    &task.background_task_id,
                    "run.status exceeded its 1s budget",
                );
                WorkService::clear_work_show_broca_step(shown, &newest_id);
            }
        }
    }

    pub fn task_lifecycle_broken_checkout_inventory(
        &self,
        ports: &dyn WorkPorts,
        read: &crate::task_lifecycle::show_read::DeliveryRead,
    ) -> String {
        let Some(wt) = read.worktree.as_ref() else {
            return "execution has no recorded worktree".into();
        };
        let inventory = self
            .ctx
            .store
            .get_task(&read.background_task_id)
            .map_err(|error| error.to_string())
            .and_then(|task| task.ok_or_else(|| "recorded execution is unavailable".to_string()))
            .and_then(|task| {
                self.broken_checkout_release_files(ports, &task, wt)
                    .map_err(|error| error.message)
            })
            .and_then(|files| {
                files.ok_or_else(|| "git link changed while reading inventory".into())
            });
        let rows = match inventory {
            Ok(files) => format!(
                "UNCOMMITTED FILE INVENTORY (surviving refs; no checkout git facts):\n{}",
                files
                    .iter()
                    .map(|path| format!("  {}", path.escape_debug()))
                    .collect::<Vec<_>>()
                    .join("\n")
            ),
            Err(reason) => format!("show partial: file inventory unavailable: {reason}"),
        };
        format!(
            "{}\n\ngit link is broken; checkout git facts are unavailable\n\n{rows}",
            crate::delivery_review::files_inventory::location(wt, None)
        )
    }

    fn task_lifecycle_read_delivery(
        &self,
        ports: &dyn WorkPorts,
        read: crate::task_lifecycle::show_read::DeliveryRead,
        defer_full_review: bool,
        repository_range: Option<&Result<crate::delivery_review::ReviewRange, String>>,
    ) -> Result<RenderedDelivery, ManagerOpError> {
        if let Some(worktree) = read.worktree.as_ref() {
            let repository;
            let worktree = if repository_range.is_some() {
                repository = repository_identity(worktree);
                &repository
            } else {
                worktree
            };
            crate::execution_binding::verify_sync(
                ports.projects_consumer(),
                Arc::clone(&self.ctx.store),
                worktree,
                true,
            )?;
        }
        use crate::delivery_review::report_only;
        if let Some(page) = report_only::read_page(
            &read.internal_docs_json,
            &read.params,
            &read.background_task_id,
        ) {
            return Ok(RenderedDelivery {
                fallback: (read.params[TOOL_REVIEW_FALLBACK_FIELD] == true)
                    .then(|| page.text.clone()),
                review: page.text,
                evidence_summary: None,
                full_review: None,
                next_offset: page.next_offset,
            });
        }
        let fallback = std::cell::OnceCell::new();
        let evidence_summary = std::cell::OnceCell::new();
        let next_offset = std::cell::Cell::new(None);
        let full_review = std::cell::RefCell::new(None);
        let review =
            crate::delivery_review::render_selected_review_package_with_checkout_and_internal_docs(
                &read.item_id,
                read.result_text.as_deref(),
                read.worktree.as_ref(),
                &read.params,
                &read.background_task_id,
                read.worktree_reclaimed_at_ms,
                read.settled,
                &read.internal_docs_json,
                Some(&read.path_history),
                (read.params[TOOL_REVIEW_FALLBACK_FIELD] == true).then_some(&fallback),
                Some(&evidence_summary),
                Some(&full_review),
                Some(&next_offset),
                repository_range,
            );
        if crate::delivery_review::is_claims_page_request(&read.params, "files") {
            return Ok(RenderedDelivery {
                review,
                fallback: None,
                evidence_summary: None,
                full_review: None,
                next_offset: next_offset.get(),
            });
        }
        let mut full_review = full_review.into_inner();
        let mut inventory_params;
        let doc_params = if let Some(plan) = full_review.as_mut().filter(|plan| plan.has_no_diff())
        {
            (plan.report_navigation, plan.report_bodies) = report_only::sections(
                &read.internal_docs_json,
                &read.params,
                &read.background_task_id,
            );
            inventory_params = read.params.clone();
            inventory_params["delivery"] = json!("files");
            &inventory_params
        } else {
            &read.params
        };
        let append_docs = |review: String, params: &Value| {
            crate::delivery_review::append_lost_uncaptured_internal_docs(
                crate::delivery_review::append_internal_docs(
                    review,
                    &read.internal_docs_json,
                    params,
                    read.settlement_notes.as_deref(),
                ),
                &read.internal_docs_json,
                read.settled,
                repository_range.is_some() || read.checkout_gone(),
            )
        };
        if let Some(plan) = full_review.as_mut().filter(|plan| !plan.has_no_diff()) {
            let mut list_only = read.params.clone();
            list_only["delivery"] = json!("files");
            let mut short = append_docs(review.clone(), &list_only);
            short.push_str(
                &report_only::sections(
                    &read.internal_docs_json,
                    &read.params,
                    &read.background_task_id,
                )
                .0,
            );
            plan.after_without_reports = Some(short);
        }
        let review = append_docs(review, doc_params);
        let review = if let Some(plan) = full_review.as_mut() {
            if let Some(header) = read.header {
                plan.before.insert_str(0, &format!("{header}\n\n"));
            }
            plan.after = review;
            if defer_full_review {
                // Reserve the review's place in rendered text without admitting any files yet.
                " ".to_owned()
            } else {
                plan.render(
                    usize::MAX,
                    crate::tool_result_pages::MAX_MODEL_VISIBLE_LINES - 1,
                )
                .unwrap_or_else(|| plan.fallback())
            }
        } else {
            match read.header {
                Some(header) => format!("{header}\n\n{review}"),
                None => review,
            }
        };
        Ok(RenderedDelivery {
            review,
            fallback: fallback.into_inner(),
            evidence_summary: evidence_summary.into_inner(),
            full_review: full_review.filter(|_| defer_full_review),
            next_offset: next_offset.get(),
        })
    }

    pub fn task_lifecycle_prepare_render_show(
        &self,
        ports: &dyn WorkPorts,
        mut params: Value,
    ) -> Result<Value, ManagerOpError> {
        if let Some(task_id) = params.get("backgroundTaskId").and_then(Value::as_str) {
            let task = self
                .ctx
                .store
                .get_task(task_id)
                .map_err(ManagerOpError::store)?;
            params["value"] = json!({"executions": task.map(|task| json!({
                "backgroundTaskId": task.background_task_id,
                "sessionId": task.session_id,
                "state": task.public_state_token(),
            })).into_iter().collect::<Vec<_>>()});
            params["transcriptOnly"] = json!(true);
        }
        if let Some(executions) = params
            .pointer_mut("/value/executions")
            .and_then(Value::as_array_mut)
        {
            for execution in executions {
                if let Some(id) = execution.get("backgroundTaskId").and_then(Value::as_str) {
                    let task = self.ctx.store.get_task(id).ok().flatten();
                    let prompt_wait = task
                        .as_ref()
                        .filter(|task| task.task_state.as_deref() == Some("running"))
                        .map(|task| self.run_prompt_receipt(task));
                    if let Some(RunPromptLanding::WaitingForAccount { next_check_at }) = prompt_wait
                    {
                        execution["routingWait"] = json!(prompt_account_wait_text(next_check_at));
                    } else if let Some(wait) = self.routing_wait_for_task(id) {
                        execution["routingWait"] = json!(wait.message());
                    } else if let Some((task, wait)) = task
                        .as_ref()
                        .and_then(|task| broca_provider_retry_wait(task).map(|wait| (task, wait)))
                    {
                        execution["routingWait"] = json!(format!(
                            "waiting on provider retry until {}: {}",
                            format_notice_time(wait.retry_at),
                            wait.error.message(task, &wait.run_id)
                        ));
                    }
                }
            }
        }
        self.decorate_project_cap_waits(ports, &mut params);
        Ok(params)
    }

    /// Run [`Self::campaign_integration_conflict_paths`] on Tokio's blocking pool. Its Git can take
    /// as long as a merge of the two trees, and settlement awaits it from an async worker thread
    /// that other tasks share.
    pub async fn campaign_integration_conflict_paths_off_runtime(
        repo_path: String,
        integration_head: String,
        delivery_ref: String,
    ) -> Result<Vec<String>, String> {
        crate::call_keepalive::blocking::run_until_cancel(
            crate::call_keepalive::work_sender(),
            move || {
                Self::campaign_integration_conflict_paths(
                    &repo_path,
                    &integration_head,
                    &delivery_ref,
                )
            },
        )
        .await
        .unwrap_or_else(|error| {
            Err(format!(
                "could not inspect campaign integration merge: {error}"
            ))
        })
    }

    /// The paths a merge of `delivery_ref` into `integration_head` would conflict on; empty when the
    /// delivery is already contained or merges cleanly. Each Git command runs under core's standard
    /// deadline and output cap, so a stuck repository becomes an error instead of an endless wait.
    pub fn campaign_integration_conflict_paths(
        repo_path: &str,
        integration_head: &str,
        delivery_ref: &str,
    ) -> Result<Vec<String>, String> {
        let git = |args: &[&str]| {
            let mut command = crate::worktree::core_git_command(repo_path);
            command.args(args);
            crate::worktree::run_core_git_command(command)
        };
        let ancestor = git(&[
            "merge-base",
            "--is-ancestor",
            delivery_ref,
            integration_head,
        ])
        .map_err(|error| format!("could not inspect delivery ancestry: {error}"))?;
        match ancestor.status.code() {
            Some(0) => return Ok(Vec::new()),
            Some(1) => {}
            _ => {
                return Err(format!(
                    "could not inspect delivery ancestry: {}",
                    String::from_utf8_lossy(&ancestor.stderr).trim()
                ))
            }
        }

        let merge =
            crate::worktree::core_git_probe_merge(repo_path, integration_head, delivery_ref)
                .map_err(|error| {
                    format!("could not inspect campaign integration merge: {error}")
                })?;
        if merge.clean {
            return Ok(Vec::new());
        }
        let paths = merge.conflicts.unwrap_or_default();
        if paths.is_empty() {
            return Err("campaign integration merge conflicted without naming a path".into());
        }
        Ok(paths.into_keys().collect())
    }

    pub fn capture_cancelled_delivery_branch_tip(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        worktree: &crate::worktree::TaskWorktree,
    ) -> Result<(), ManagerOpError> {
        // A task that never started has no worker delivery on its branch to observe.
        if task.started_at.is_none() {
            return Ok(());
        }
        // Terminalization advances the row version; refresh it without crossing a follow-up run.
        let current = self
            .ctx
            .store
            .get_task(&task.background_task_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .filter(|current| {
                current.started_at.unwrap_or(current.time_created)
                    == task.started_at.unwrap_or(task.time_created)
                    && is_terminal_state_token(
                        current
                            .task_state
                            .as_deref()
                            .unwrap_or(&current.status_snapshot),
                    )
            })
            .ok_or_else(|| {
                ManagerOpError::invalid("cancellation observation requires the same terminal run")
            })?;
        let task = &current;
        // An owner pause blocks every non-cancel write to the task row, including the
        // observation below. The terminal cancel commit ends the pause itself, but a row
        // cancelled by an older build can still carry an open pause. A cancelled task can
        // never resume, so close that hold here. Ending a pause leaves the row version alone, so the
        // run/row-version fence below still catches a concurrent writer.
        if task.task_state.as_deref() == Some("cancelled") {
            self.ctx
                .store
                .end_task_pause(&task.background_task_id, "cancelled", now_ms())
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
        }
        crate::execution_binding::verify_sync(
            ports.projects_consumer(),
            Arc::clone(&self.ctx.store),
            worktree,
            true,
        )?;
        // Observe repository facts before cleanup without minting a worker declaration.
        let branch_tip = crate::worktree::resolve_worktree_head_sha(worktree).ok_or_else(|| {
            ManagerOpError::invalid(format!(
                "could not capture branch tip before cancelling {}; branch cleanup was not scheduled",
                task.background_task_id
            ))
        })?;
        let dirty_paths = crate::worktree::observed_dirty_paths(worktree);
        let mut progress = task
            .progress_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .filter(Value::is_object)
            .unwrap_or_else(|| json!({}));
        progress["cancellationObservation"] = json!({
            "status": "cancelled",
            "delivery_source": "system_cancellation",
            "runStartedAt": task.started_at.unwrap_or(task.time_created),
            "snapshotted_at": now_ms(),
            "commit_sha": branch_tip,
            "dirty_paths": dirty_paths,
            "delivery_observed": branch_tip != worktree.base_sha,
            "artifacts": {
                "repo_path": worktree.repo_root,
                "worktree_path": worktree.path,
                "branch": worktree.branch,
                "base_sha": worktree.base_sha,
                "executionBinding": worktree.execution_binding,
            },
        });
        #[cfg(any(test, feature = "test-support"))]
        ports.run_cancellation_observation_before_cas_hook(&task.background_task_id);
        match self
            .ctx
            .store
            .update_task_state(
                &task.background_task_id,
                &TaskStateUpdate {
                    progress_json: Some(progress.to_string()),
                    ..Default::default()
                },
                task.row_version,
                now_ms(),
            )
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        {
            TaskCasOutcome::Applied { .. } => Ok(()),
            _ => Err(ManagerOpError::invalid(
                "cancellation observation lost its run/row-version fence; retry before cleanup",
            )),
        }
    }

    /// The stored id for a `wi:` or `wi_` spelling. An id that exists is returned
    /// unchanged. A `wi_` spelling with no row of its own may be a campaign slice id
    /// with its `:` separators written as `_`: settlement notes printed that form in
    /// their `work show id=...` drill-in hint, so every work action accepts it when
    /// exactly one stored id matches. Anything else is returned unchanged, and the
    /// visibility check reports it as not found.
    pub fn canonical_work_item_id(&self, id: String) -> Result<String, ManagerOpError> {
        if !id.starts_with("wi_")
            || self
                .ctx
                .store
                .get_item(&id)
                .map_err(ManagerOpError::store)?
                .is_some()
        {
            return Ok(id);
        }
        let mut matches = self
            .ctx
            .store
            .work_item_ids_with_colons_underscored(&id)
            .map_err(ManagerOpError::store)?;
        Ok(match (matches.pop(), matches.is_empty()) {
            (Some(stored), true) => stored,
            _ => id,
        })
    }

    pub fn require_work_item_visibility(
        &self,
        item_id: &str,
        directory: &str,
    ) -> Result<(), ManagerOpError> {
        if self
            .ctx
            .store
            .work_item_belongs_to_directory(item_id, directory)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
        {
            return Ok(());
        }
        if self
            .ctx
            .store
            .get_item(item_id)
            .map_err(ManagerOpError::store)?
            .is_none()
        {
            return Err(ManagerOpError {
                code: "not_found",
                message: format!("work item {item_id} was not found"),
            });
        }
        Err(ManagerOpError {
        code: "work_item_not_visible",
        message: format!("work item {item_id} is not visible in this project: neither campaign parent scope nor execution origin matches the caller directory"),
    })
    }

    pub fn task_lifecycle_work_surface_op(
        &self,
        ports: &dyn WorkPorts,
        method: &str,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        let caller =
            opt_str(&params, "callerSessionID").or_else(|| opt_str(&params, "callerSession"));
        let (mut shown, plan) = self.task_lifecycle_work_surface_snapshot(ports, method, params)?;
        self.record_work_surface_ask_reads(&shown, caller.as_deref())?;
        crate::task_lifecycle::show_read::merge_git_facts(
            &mut shown,
            crate::task_lifecycle::show_read::git_facts(
                plan.tasks,
                self.no_edits_since_launch_after_ms.load(Ordering::Relaxed),
                |worktree| {
                    crate::execution_binding::verify_sync(
                        ports.projects_consumer(),
                        Arc::clone(&self.ctx.store),
                        worktree,
                        true,
                    )
                },
            ),
        );
        if let Some(item_id) = plan.failure_review {
            shown["deliveryReview"] = json!(crate::delivery_review::render_execution_failure(
                &item_id,
                &shown["delivery"]
            ));
        }
        if let Some(read) = plan.delivery {
            let RenderedDelivery {
                review, fallback, ..
            } = self.task_lifecycle_read_delivery(ports, read, false, None)?;
            shown["deliveryReview"] = json!(review);
            if let Some(fallback) = fallback {
                shown[crate::delivery_review::TOOL_REVIEW_FALLBACK_FIELD] = json!(fallback);
            }
        }
        Ok(shown)
    }

    // The show snapshot uses a read-only store. Record explicit question reads on
    // the owning runtime's writer after the authorized snapshot is complete.
    pub fn record_work_surface_ask_reads(
        &self,
        value: &Value,
        caller: Option<&str>,
    ) -> Result<(), ManagerOpError> {
        if let Some(caller) = caller {
            let asks = value["executions"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|execution| execution["pendingAsk"]["id"].as_str())
                .chain(
                    value["entries"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter(|entry| entry["status"] == "answer_ask")
                        .filter_map(|entry| entry["requestId"].as_str()),
                );
            for ask in asks {
                self.ctx
                    .store
                    .record_ask_owner_seen(ask, &caller, now_ms())
                    .map_err(ManagerOpError::store)?;
            }
        }
        Ok(())
    }

    pub fn task_lifecycle_work_surface_snapshot(
        &self,
        ports: &dyn WorkPorts,
        method: &str,
        params: Value,
    ) -> Result<(Value, crate::task_lifecycle::show_read::ReadPlan), ManagerOpError> {
        let (mut value, plan) =
            self.task_lifecycle_work_surface_snapshot_raw(ports, method, params)?;
        self.decorate_project_cap_waits(ports, &mut value);
        Ok((value, plan))
    }

    pub fn task_lifecycle_work_surface_snapshot_raw(
        &self,
        ports: &dyn WorkPorts,
        method: &str,
        params: Value,
    ) -> Result<(Value, crate::task_lifecycle::show_read::ReadPlan), ManagerOpError> {
        use crate::task_lifecycle::show_read::{DeliveryRead, ReadPlan};
        let mut plan = ReadPlan::default();
        let campaign_id = ["campaignID", "campaignId", "campaign_id"]
            .iter()
            .find_map(|key| opt_str(&params, key));
        let caller_session_id =
            opt_str(&params, "callerSessionID").or_else(|| opt_str(&params, "callerSession"));
        // Deployed-fleet grace arm (same class as the list_consults grace): the loaded
        // plugin bundle sends callerSessionID but not callerDirectory, and a module
        // deploy activates before any host restart reloads that bundle. When the
        // directory param is absent, resolve it from the session identity we already
        // hold (candidacy for workers, peer scope rows for primaries) - never from the
        // daemon root, which was the July leak. Unresolvable stays a typed refusal.
        let directory = opt_str(&params, "callerDirectory")
            .filter(|value| !value.trim().is_empty())
            .or_else(|| {
                caller_session_id.as_deref().and_then(|session| {
                    self.session_directory_for_session(session).or_else(|| {
                        self.ctx
                            .store
                            .peer_directory_for_session(session)
                            .ok()
                            .flatten()
                    })
                })
            })
            .ok_or_else(|| ManagerOpError {
                code: "caller_scope_required",
                message: format!(
                    "{method} requires callerDirectory (or a resolvable callerSessionID)"
                ),
            })?;
        if method == "work.resolve_alias" {
            let alias = opt_str(&params, "alias").or_else(|| opt_str(&params, "id"));
            let Some(alias) = alias else {
                return Ok((json!({"workItemId": Value::Null, "candidates": []}), plan));
            };
            // Tool calls use this scoped resolver, not the store dispatcher's alias
            // path. A bg_ ID names an execution, not a campaign role: its durable
            // work-item link survives queueing and settlement. The canonical-item
            // branch below still enforces project visibility.
            let alias = if alias.starts_with("bg_") {
                self.ctx
                    .store
                    .work_item_for_execution(&alias)
                    .map_err(ManagerOpError::store)?
                    .ok_or_else(|| ManagerOpError {
                        code: "not_found",
                        message: format!("unknown id {alias}: no work item owns this execution"),
                    })?
            } else {
                alias
            };
            if crate::work_run_state::is_work_item_id(&alias) {
                let alias = self.canonical_work_item_id(alias)?;
                self.require_work_item_visibility(&alias, &directory)?;
                return Ok((
                    json!({"workItemId": alias, "campaignLabel": Value::Null}),
                    plan,
                ));
            }
            let (label, role) = alias
                .split_once(':')
                .map_or((None, alias.as_str()), |(label, role)| {
                    (Some(label.to_ascii_lowercase()), role)
                });
            let candidates = self
                .ctx
                .store
                .resolve_work_alias(role, campaign_id.as_deref(), Some(&directory))
                .map_err(|error| ManagerOpError::store(error))?;
            let mut matches = candidates
                .into_iter()
                .filter(|candidate| {
                    label.as_deref().is_none_or(|wanted| {
                        wanted == Self::work_surface_label(&candidate.epic_title)
                    })
                })
                .collect::<Vec<_>>();
            matches.sort_by(|a, b| {
                a.campaign_id
                    .cmp(&b.campaign_id)
                    .then_with(|| b.campaign_revision.cmp(&a.campaign_revision))
            });
            matches.dedup_by(|a, b| a.campaign_id == b.campaign_id);
            if matches.len() != 1 {
                let listed = matches
                    .iter()
                    .map(|candidate| {
                        format!(
                            "{}:{}",
                            Self::work_surface_label(&candidate.epic_title),
                            role
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(ManagerOpError {
                    code: if matches.is_empty() {
                        "not_found"
                    } else {
                        "ambiguous_alias"
                    },
                    message: if matches.is_empty() {
                        format!("No work item, execution or research id matches {alias:?}.")
                    } else {
                        format!("alias {alias:?} is unresolved; candidates: {listed}")
                    },
                });
            }
            let candidate = &matches[0];
            return Ok((
                json!({"workItemId": candidate.work_item_id, "alias": format!("{}:{}", Self::work_surface_label(&candidate.epic_title), role), "campaignID": candidate.campaign_id, "campaignLabel": Self::work_surface_label(&candidate.epic_title)}),
                plan,
            ));
        }
        if method == "work.list_scoped" {
            if campaign_id.as_ref().is_some_and(|id| id.len() > 128) {
                return Err(ManagerOpError::invalid("work list: that campaign id is longer than any real campaign id; pass a ct_ id from work show."));
            }
            for field in ["waiting", "all", "blocked"] {
                if params.get(field).is_some_and(|value| !value.is_boolean()) {
                    return Err(ManagerOpError::invalid(format!(
                        "work list: {field} takes true or false."
                    )));
                }
            }
            if params.get("after").is_some_and(|value| !value.is_string()) {
                return Err(ManagerOpError::invalid("work list: after takes the continuation text from the previous page's last line."));
            }
            let mut page = self
                .ctx
                .store
                .work_list_page(
                    prefrontal_core_store::work_list::Query {
                        directory: &directory,
                        session: caller_session_id.as_deref(),
                        campaign: campaign_id.as_deref(),
                        waiting: params["waiting"] == true,
                        blocked: params.get("blocked").and_then(Value::as_bool),
                        updated_since: (params["all"] == true)
                            .then(|| now_ms().saturating_sub(86_400_000)),
                    },
                    params.get("after").and_then(Value::as_str),
                )
                .map_err(ManagerOpError::invalid)?;
            crate::task_lifecycle::work_list::populate_page_delivery_facts(&mut page);
            let mut value = serde_json::to_value(page).map_err(ManagerOpError::store)?;
            let execution_ids: Vec<String> = value["entries"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|entry| entry["executionId"].as_str().map(str::to_owned))
                .collect();
            let pauses = self
                .ctx
                .store
                .active_task_pauses_for_ids(&execution_ids)
                .map_err(ManagerOpError::store)?;
            if let Some(entries) = value["entries"].as_array_mut() {
                for entry in entries {
                    if let Some((id, at)) = entry["executionId"]
                        .as_str()
                        .and_then(|id| pauses.get_key_value(id))
                    {
                        entry["pause"] = json!({"backgroundTaskId":id,"pausedAt":at});
                    }
                }
            }
            let owned_ids = crate::task_lifecycle::worker_visibility::owned_execution_ids(&value);
            let owned_stalls = self
                .ctx
                .store
                .owned_execution_stalls_for_ids(&owned_ids)
                .map_err(ManagerOpError::store)?;
            crate::task_lifecycle::worker_visibility::annotate_owned_stalls(
                &mut value,
                &owned_stalls,
            );
            if let Some(entries) = value["entries"].as_array_mut() {
                for entry in entries
                    .iter_mut()
                    .filter(|entry| entry["status"] == "running")
                {
                    let Some(id) = entry["executionId"].as_str() else {
                        continue;
                    };
                    let Some(task) = self
                        .ctx
                        .store
                        .task_progress(id)
                        .map_err(ManagerOpError::store)?
                    else {
                        continue;
                    };
                    let progress = task
                        .progress_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str(raw).ok());
                    if let Some(pause) = super::runner_wait::spend_limit_from_progress(
                        task.task_state.as_deref(),
                        task.session_id.as_deref(),
                        progress.as_ref(),
                    ) {
                        entry["pausedStatus"] =
                            json!(crate::llm_runner_consumer::SPEND_LIMIT_PAUSE_LABEL);
                        if let Some(detail) = pause.detail {
                            entry["spendLimit"] = json!(detail);
                        }
                        entry.as_object_mut().unwrap().remove("ownedStall");
                    }
                }
            }
            value["schema_version"] = json!(2);
            // Echo every filter that shapes the page so the renderer's next-page
            // call repeats it; the continuation is bound to the same filter set
            // and is refused under any other.
            value["filters"] = json!({"waiting":params.get("waiting"),"all":params.get("all"),"blocked":params.get("blocked"),"id":campaign_id});
            return Ok((value, plan));
        }
        let requested_id = opt_str(&params, "id")
            .or_else(|| opt_str(&params, "workID"))
            .or_else(|| opt_str(&params, "alias"))
            .ok_or_else(|| ManagerOpError::invalid("id is required"))?;
        let requested_execution_id = requested_id
            .starts_with("bg_")
            .then(|| requested_id.clone());
        let item_id = if crate::work_run_state::is_work_item_id(&requested_id) {
            self.canonical_work_item_id(requested_id)?
        } else if requested_id.starts_with("bg_") {
            // Resolve ownership for the header and history, while retaining the
            // requested execution id as the delivery selector below.
            self.ctx
                .store
                .work_item_for_execution(&requested_id)
                .map_err(ManagerOpError::store)?
                .ok_or_else(|| ManagerOpError {
                    code: "not_found",
                    message: format!("no work item owns execution {requested_id}"),
                })?
        } else {
            ports.work_surface_op(
                "work.resolve_alias",
                json!({"alias": requested_id, "campaignID": campaign_id, "callerDirectory": &directory}),
            )?
            .get("workItemId")
            .and_then(Value::as_str)
            .map(str::to_string)
            .ok_or_else(|| ManagerOpError {
                code: "not_found",
                message: format!("work alias {requested_id} was not found"),
            })?
        };
        self.require_work_item_visibility(&item_id, &directory)?;
        let item = self
            .ctx
            .store
            .get_item(&item_id)
            .map_err(|error| ManagerOpError::store(error))?
            .ok_or_else(|| ManagerOpError {
                code: "not_found",
                message: format!("work item {item_id} was not found"),
            })?;
        // Blockers are reported as the item's declared blocking EDGES, but
        // waiting_on_you must only name blockers that are actually UNSATISFIED:
        // reporting a settled blocker parks a leaf forever in every list view
        // (it names a row the reader cannot act on, and no action can clear it).
        // Resolve each edge's current status here so the projection answers from
        // live rows rather than from the edge's existence alone.
        let blocker_deps = self
            .ctx
            .store
            .deps(&item_id)
            .map_err(|error| ManagerOpError::store(error))?
            .into_iter()
            .filter(|dep| dep.dep_type == WorkItemDepType::Blocks)
            .collect::<Vec<_>>();
        let mut blockers = Vec::new();
        let mut blocker_states = Vec::new();
        for dep in blocker_deps {
            let status = self
                .ctx
                .store
                .get_item(&dep.from_id)
                .map_err(|error| ManagerOpError::store(error))?
                .map_or(WorkItemStatus::Open, |blocker| blocker.status);
            blockers.push(json!({"id":dep.from_id,"predicate":"status == 'done'"}));
            blocker_states.push((dep.from_id, status));
        }
        let unsatisfied_blocker = first_unsatisfied_blocker(&blocker_states);
        let execution_ids = self
            .ctx
            .store
            .executions(&item_id)
            .map_err(|error| ManagerOpError::store(error))?;
        let selection = self
            .ctx
            .store
            .work_delivery_selection(&item_id)
            .map_err(ManagerOpError::store)?;
        let requested_execution = requested_execution_id
            .as_ref()
            .filter(|id| execution_ids.contains(id));
        // An explicit history read keeps its execution. An empty failed latest
        // attempt, like an item read, exposes competing deliveries without picking one.
        let (delivery_execution_id, delivery_candidates) = match selection {
            prefrontal_core_store::WorkDeliverySelection::Execution(selected) => {
                (requested_execution.cloned().or(selected), Vec::new())
            }
            prefrontal_core_store::WorkDeliverySelection::Ambiguous {
                latest_execution_id,
                delivering_execution_ids,
            } => {
                if let Some(id) =
                    requested_execution.filter(|id| id.as_str() != latest_execution_id.as_str())
                {
                    (Some(id.clone()), Vec::new())
                } else {
                    (None, delivering_execution_ids)
                }
            }
        };
        let selected_delivery_execution_id = delivery_execution_id.as_deref();
        // A settled item leads its show reply with the settlement, even when the settled
        // execution's latest run failed afterwards; see `settled_delivery_view`.
        let mut settlement = self
            .ctx
            .store
            .latest_settlement(&item_id)
            .map_err(ManagerOpError::store)?;
        let stamp_corrections = self
            .ctx
            .store
            .list_work_stamp_corrections(&item_id)
            .map_err(ManagerOpError::store)?;
        // The settlement receipt keeps its original commit for replay. Both views of
        // the delivery must show the landing from the last correction instead.
        if let (Some(receipt), Some(landing)) = (
            settlement.as_mut(),
            stamp_corrections
                .last()
                .and_then(|stamp| stamp.new_ref.as_ref()),
        ) {
            receipt.resolved_merged_ref.clone_from(landing);
        }
        let closed = matches!(
            item.status,
            WorkItemStatus::Done | WorkItemStatus::Cancelled
        );
        let mut newest_delivered = false;
        let mut settled_failure: Option<(Value, bool)> = None;
        let mut executions = Vec::new();
        let mut delivery = Value::Null;
        let mut delivery_review = None;
        let mut delivery_holds = Vec::new();
        let diff_delivery_requested = matches!(
            params.get("delivery").and_then(Value::as_str),
            Some("full" | "files" | "range")
        );
        // The newest execution's pending ask is the one `work(prompt)` on the item answers,
        // and the one the waiting predicate reports. An ask pending on an older execution
        // is reported only on that execution's entry.
        let mut newest_pending_ask = None;
        let mut newest_task = None;
        let mut newest_progress = None;
        let mut newest_worktree = None;
        // Campaign launches assign an attempt number in the dispatch intent.
        // For plain runs, use the position in execution history only for display:
        // prompting a completed worker runs that same task again without adding
        // a history entry, so this number cannot detect a superseded delivery.
        let mut generations = Vec::with_capacity(execution_ids.len());
        let mut role = None;
        for (index, id) in execution_ids.iter().enumerate() {
            let generation = self
                .ctx
                .store
                .execution_generation(&item_id, id)
                .map_err(ManagerOpError::store)?
                .unwrap_or(index as i64 + 1);
            generations.push(generation);
        }
        for (index, id) in execution_ids.iter().enumerate() {
            let generation = generations[index];
            let task = self
                .ctx
                .store
                .get_task(id)
                .map_err(|error| ManagerOpError::store(error))?;
            let crate::task_lifecycle::work_show_columns::ExecutionColumns {
                routing,
                progress,
                worktree,
            } = crate::task_lifecycle::work_show_columns::ExecutionColumns::read(task.as_ref());
            let worktree_available = std::cell::OnceCell::new();
            if requested_execution_id
                .as_deref()
                .or_else(|| execution_ids.last().map(String::as_str))
                == Some(id.as_str())
            {
                role = task.as_ref().and_then(|task| task.worker_role.clone());
            }
            let state = task
                .as_ref()
                .map(|task| {
                    task.task_state
                        .as_deref()
                        .unwrap_or(&task.status_snapshot)
                        .to_string()
                })
                .unwrap_or_else(|| "unbound".to_string());
            let pending_ask = AskStore::get_active_for_task(self.ctx.store.as_ref(), id)
                .map_err(|error| ManagerOpError::store(error))?
                .filter(|ask| {
                    task.as_ref()
                        .is_some_and(|task| self.parent_ask_blocks_display(task, ask, None))
                });
            let selected = selected_delivery_execution_id == Some(id.as_str());
            // The item header follows the newest execution even when the caller
            // chooses an older execution to inspect its delivery.
            let newest_can_deliver = !closed
                && settlement.is_none()
                && execution_ids.last() == Some(id)
                && crate::state_token::stored_state(&state)
                    == Some(prefrontal_core::manager::task_state::CanonicalTaskState::Completed);
            let results = if selected || newest_can_deliver {
                self.ctx
                    .store
                    .list_task_result_declarations(id)
                    .map_err(ManagerOpError::store)?
            } else {
                Vec::new()
            };
            let result_text = results
                .last()
                .filter(|result| {
                    task.as_ref().is_some_and(|task| {
                        crate::delivery::current_run_delivery(
                            result,
                            task.started_at.unwrap_or(task.time_created),
                        )
                    })
                })
                .and_then(|result| result.result_text.as_deref());
            newest_delivered |= newest_can_deliver && result_text.is_some();
            if selected {
                use prefrontal_core_store::delivery_snapshot::CaptureStatus;
                let capture_warning = match self
                    .ctx
                    .store
                    .delivery_capture_status(id)
                    .map_err(ManagerOpError::store)?
                {
                    Some(CaptureStatus::Pending) => {
                        return Err(super::capture_wait::pending());
                    }
                    Some(CaptureStatus::Failed { reason }) => {
                        Some(format!("This worker's report files couldn't be saved ({reason}). They are only in its checkout, which is kept, and this review doesn't list them."))
                    }
                    _ => None,
                };
                let internal_docs_json = self
                    .ctx
                    .store
                    .delivery_snapshot_key_for_execution(id)
                    .map_err(ManagerOpError::store)?
                    .map(|(item, generation)| {
                        self.ctx.store.get_delivery_snapshot(&item, generation)
                    })
                    .transpose()
                    .map_err(ManagerOpError::store)?
                    .flatten()
                    .map(|row| row.internal_docs_json)
                    .unwrap_or_else(|| "[]".into());
                let terminal = task
                    .as_ref()
                    .is_some_and(|task| task.finalized_at.is_some())
                    || is_terminal_state_token(&state);
                if terminal {
                    delivery = task.as_ref().map_or_else(
                        || json!({"currentRunDelivery":"unknown", "historicalDelivery": crate::delivery::work_surface_delivery_projection(&results)}),
                        |task| WorkService::work_surface_terminal_delivery(&results, task.started_at.unwrap_or(task.time_created)),
                    );
                    if delivery.is_null() || results.is_empty() {
                        if let Some(recovered) = Self::recovered_host_session_text(result_text) {
                            delivery = json!({
                                "schema_version": 1,
                                "deliverySource": "recovered_host_session",
                                "recoveredHeader": Self::RECOVERED_HOST_SESSION_HEADER,
                                "text": recovered,
                                "currentRunDelivery": "missing",
                                "revisionStatus": "declared: none; current run: missing",
                            });
                        }
                    }
                    let failure = task.as_ref().and_then(|task| {
                        use crate::routing_cooldown::{
                            stored_routing_refusal_summary, ROUTING_LAUNCH_REFUSED,
                        };
                        let mut failure = crate::delivery_review::execution_failure_facts(task)?;
                        if task.terminal_reason.as_deref() == Some(ROUTING_LAUNCH_REFUSED) {
                            if let Some(evidence) = &task.last_error {
                                failure["error"] = json!(stored_routing_refusal_summary(evidence));
                            }
                        }
                        Some(failure)
                    });
                    if let Some(failure) = failure.as_ref() {
                        crate::delivery_review::apply_execution_failure(&mut delivery, failure);
                    }
                    if let Some(failure) = failure.as_ref().filter(|_| settlement.is_some()) {
                        // Rendered below the settlement after this loop, as history. No
                        // current-run declaration while older declarations exist means the
                        // failed run was a revision started after the settled delivery.
                        settled_failure = Some((
                            failure.clone(),
                            result_text.is_none() && !results.is_empty(),
                        ));
                    }
                    if let Some(failure) = failure.filter(|_| {
                        settlement.is_none()
                            && diff_delivery_requested
                            && params.get("delivery").and_then(Value::as_str) != Some("files")
                    }) {
                        delivery_review = Some(crate::delivery_review::append_internal_docs(
                            crate::delivery_review::render_execution_failure(&item_id, &failure),
                            &internal_docs_json,
                            &params,
                            settlement.as_ref().and_then(|row| row.notes.as_deref()),
                        ));
                        plan.failure_review = Some(item_id.clone());
                    } else if diff_delivery_requested {
                        let recorded_worktree = || {
                            self.ctx
                                .store
                                .settlement_context(&item_id)
                                .ok()
                                .and_then(|context| context.execution_worktree_json)
                                .and_then(|raw| serde_json::from_str(&raw).ok())
                        };
                        let worktree = if settlement.is_some() {
                            recorded_worktree().or_else(|| worktree.clone())
                        } else {
                            worktree.clone().or_else(recorded_worktree)
                        };
                        // The task branch is disposable after settlement. Default review reads
                        // the preserved delivery commit against its captured dispatch base, even
                        // if a live worktree still exists or its branch has since been deleted.
                        let mut review_params = params.clone();
                        if params.get("range").and_then(Value::as_str).is_none() {
                            if let (Some(settlement), Some(worktree)) =
                                (settlement.as_ref(), worktree.as_ref())
                            {
                                review_params["range"] = json!(format!(
                                    "{}..{}",
                                    worktree.base_sha, settlement.provenance_ref
                                ));
                            }
                        }
                        let worktree_reclaimed_at_ms = self
                            .ctx
                            .store
                            .worktree_reclaimed_at(id)
                            .map_err(|error| ManagerOpError::store(error.to_string()))?;
                        let path_history = match task.as_ref() {
                            Some(task) => DeliveryPathHistory::read(
                                &self.ctx.store,
                                &results,
                                &execution_ids[..index],
                                task.started_at.unwrap_or(task.time_created),
                            )
                            .map_err(ManagerOpError::store)?,
                            None => DeliveryPathHistory::default(),
                        };
                        plan.delivery = Some(DeliveryRead {
                            item_id: item_id.clone(),
                            background_task_id: id.clone(),
                            result_text: result_text.map(str::to_string),
                            path_history,
                            worktree,
                            worktree_reclaimed_at_ms,
                            params: review_params,
                            internal_docs_json,
                            settlement_notes: settlement.as_ref().and_then(|row| row.notes.clone()),
                            settled: settlement.is_some(),
                            terminal,
                            header: capture_warning.clone(),
                        });
                    } else {
                        let inventory = crate::delivery_review::append_internal_docs(
                            String::new(),
                            &internal_docs_json,
                            &params,
                            settlement.as_ref().and_then(|row| row.notes.as_deref()),
                        );
                        if !inventory.is_empty() {
                            delivery_review = Some(inventory);
                        }
                    }
                    if let Some(warning) = capture_warning.filter(|_| plan.delivery.is_none()) {
                        delivery_review = Some(match delivery_review {
                            Some(review) => format!("{warning}\n\n{review}"),
                            None => warning,
                        });
                    }
                } else if state == "running"
                    && task
                        .as_ref()
                        .and_then(|task| task.started_at)
                        .is_some_and(|requested_at| {
                            results
                                .last()
                                .is_some_and(|result| result.snapshotted_at < requested_at)
                        })
                {
                    delivery = WorkService::work_surface_pending_revision(
                        &results,
                        task.as_ref()
                            .and_then(|task| task.started_at)
                            .expect("checked above"),
                    );
                }
                if task.as_ref().is_some_and(|task| {
                    !terminal
                        && crate::finalization_contract::mason_submission_report(task)
                            .is_some_and(|report| report.submitted_reply().is_some())
                }) {
                    delivery_holds = self
                        .ctx
                        .store
                        .worker_completion_waits(id)
                        .map_err(ManagerOpError::store)?;
                    if !delivery_holds.is_empty()
                        && settlement.is_none()
                        && matches!(
                            params.get("delivery").and_then(Value::as_str),
                            Some("files" | "full")
                        )
                    {
                        if let Some(worktree) = worktree.clone() {
                            // Preview the checkout without projecting the submission as a delivery.
                            plan.delivery = Some(DeliveryRead {
                                item_id: item_id.clone(),
                                background_task_id: id.clone(),
                                result_text: None,
                                path_history: DeliveryPathHistory::default(),
                                worktree: Some(worktree),
                                worktree_reclaimed_at_ms: self
                                    .ctx
                                    .store
                                    .worktree_reclaimed_at(id)
                                    .map_err(ManagerOpError::store)?,
                                params: params.clone(),
                                internal_docs_json: "[]".into(),
                                settlement_notes: None,
                                settled: false,
                                terminal,
                                header: None,
                            });
                        }
                    }
                }
            }
            let mut execution = json!({
                "backgroundTaskId": id,
                "execution_generation": generation,
                "cursor": format!("{}:g{}", item_id, generation),
                "state_version": item.updated_at,
                "state": state,
                "sessionId": task.as_ref().and_then(|task| task.session_id.clone()),
            });
            if let Some(error) = task.as_ref().and_then(Self::execution_failure_detail) {
                execution["failureDetail"] = json!(error);
            }
            if let Some(reason) = progress
                .as_ref()
                .and_then(|root| root.pointer("/follow_up_failure/reason"))
                .and_then(Value::as_str)
                .filter(|reason| !reason.is_empty())
            {
                execution["followUpFailure"] = json!(reason);
            }
            if let Some(removal) = worktree
                .as_ref()
                .and_then(|worktree| worktree.build_output_removed.as_ref())
            {
                execution["buildOutputRemoved"] = json!(removal);
            }
            if let Some(worktree) = worktree.as_ref() {
                if !worktree.launch_hydration_omissions.is_empty() {
                    execution["launchHydrationOmissions"] =
                        json!(worktree.launch_hydration_omissions);
                }
                let notices = worktree.build_seed_notices();
                if !notices.is_empty() {
                    execution["buildOutputSeed"] = json!(notices);
                }
                if let Some(record) = worktree.prepare_build_failure() {
                    execution["prepareBuildFailure"] = json!(record);
                }
            }
            if let Some(switches) = routing
                .as_ref()
                .and_then(|root| root.get("routeSwitches"))
                .and_then(Value::as_array)
                .cloned()
                .filter(|switches| !switches.is_empty())
            {
                execution["routeSwitches"] = Value::Array(switches);
            }
            if let Some(notice) = progress
                .as_ref()
                .and_then(|progress| progress.get("spendMoveNotice"))
            {
                execution["spendMoveNotice"] = notice["text"].clone();
            }
            if let Some(task) = task.as_ref() {
                if crate::llm_runner_consumer::first_send_probe::first_send_unconfirmed(task) {
                    execution["firstSendPending"] = json!(true);
                    if let Some((at, code)) =
                        crate::llm_runner_consumer::refused_send::first_send_outage_retry(task)
                    {
                        let at = crate::clock::iso(at);
                        execution["firstSendNotice"] = json!(match SpendingWait::from_code(&code) {
                            Some(SpendingWait::CheckUnavailable) => format!("spending limits can't be checked right now, so the worker hasn't started yet; Prefrontal sends the brief again at {at}"),
                            Some(SpendingWait::Unsettled) => format!("earlier spending is still being added up, so the worker hasn't started yet; Prefrontal sends the brief again at {at}"),
                            None => format!("the Credential Vault didn't answer in time, so the worker hasn't started yet; Prefrontal sends the brief again at {at}"),
                        });
                    } else if let Some(wait) = parse_llm_runner_run_state(task)
                        .first_send_runner_wait()
                        .and_then(|state| state.wait.as_ref())
                        .filter(|wait| !wait.is_sleep())
                    {
                        execution["firstSendNotice"] = json!(if wait.is_spending_wait()
                            || now_ms() < wait.expires_at_ms()
                        {
                            wait.progress()
                        } else {
                            wait.not_started()
                        });
                    }
                }
                let open_items =
                    crate::awaited_work::visibility::show_worker_items(&self.ctx.store, id)
                        .map_err(ManagerOpError::store)?;
                if !open_items.is_empty() {
                    execution["openAwaitedWork"] = json!(open_items);
                }
                // An empty list would say that the worker was allowed no extra paths.
                if task.initial_prompt_deleted_at.is_none() {
                    execution["allow_paths"] =
                        crate::work_allow_paths::recorded_list(task).unwrap_or_else(|| json!([]));
                }
                if let Some(deleted) = super::deleted_texts::for_show(task) {
                    execution["deletedTexts"] = deleted;
                }
                if let Some(status) = crate::worker_liveness::idle_wait::display(task, now_ms()) {
                    execution["idleStatus"] = json!(status);
                }
                if let Some(label) = crate::llm_runner_consumer::service_tier::label(
                    &parse_llm_runner_run_state(&task),
                ) {
                    execution["serviceTier"] = json!(label);
                }
                if let Some(pin) = routing
                    .as_ref()
                    .and_then(|routing| routing.get("modelPin").cloned())
                {
                    execution["modelPin"] = pin;
                }
                if state == "running" && task.finalized_at.is_none() && runs_on_llm_runner(task) {
                    let run_state = parse_llm_runner_run_state(task);
                    if let Some(ended) = run_state.current_ended_run() {
                        execution["brocaRunEnded"] = json!(ended);
                    }
                    if let Some(step) = ports.broca_step_for_task(&id, run_state.status_run_id()) {
                        execution["modelStep"] = json!(step);
                    }
                }
                execution["brocaRecoveryHistory"] = broca_recovery_history_from(progress.as_ref());
                if let Some(retry) = routing
                    .as_ref()
                    .and_then(|routing| routing.get("providerPolicyRetry").cloned())
                {
                    execution["providerPolicyRetry"] = retry;
                }
                // Productivity probes run git even for terminal executions. Keep
                // those out of the snapshot and defer them to verified git enrichment.
                let mut activity_task = task.clone();
                activity_task.worktree_json = None;
                crate::task_lifecycle::worker_visibility::merge_liveness(
                    &mut execution,
                    &self.worker_liveness_for_task_from(
                        &activity_task,
                        now_ms(),
                        progress.as_ref(),
                    ),
                );
                // Liveness can use queued time as an activity anchor, but work show
                // distinguishes waiting for a launch from time since a launch.
                execution["launchedAtMs"] = json!(task.started_at);
                plan.tasks.push(task.clone());
                execution["substrate"] = json!(task.substrate.as_deref().unwrap_or("opencode"));
                if let Some(placement) =
                    prefrontal_core::manager::substrate::WorkerPlacement::stored_for_task(
                        task.model_json.as_deref(),
                        task.substrate.as_deref(),
                    )
                {
                    execution["runner"] = json!(placement.module);
                    execution["harness"] = json!(placement.harness);
                }
                crate::task_lifecycle::execution_facts::add_routing_facts_from(
                    &mut execution,
                    task,
                    routing.as_ref(),
                );
                if let Some(project) = routing.as_ref().and_then(|r| r["project_id"].as_str()) {
                    plan.routing_projects.insert(id.clone(), project.to_owned());
                }
                if let Some(worktree) = worktree.as_ref() {
                    execution["branch"] = json!(worktree.branch);
                }
            }
            if let Some(ask) = pending_ask.as_ref() {
                execution["pendingAsk"] = work_show_pending_ask(ask);
            }
            if execution_ids.last() == Some(id) {
                newest_pending_ask = pending_ask;
                newest_task = task.clone();
                newest_progress = progress.clone();
                newest_worktree = worktree.clone();
            }
            if let Some(task) = task.as_ref() {
                if let Some(mut steers) = startup_steers_for_show_from(task, progress.as_ref()) {
                    for steer in steers.as_array_mut().into_iter().flatten() {
                        if steer["state"] != "accepted_into_run" {
                            continue;
                        }
                        let calls = steer["runId"]
                            .as_str()
                            .and_then(|run| self.held_calls_of_run(ports, id, run, now_ms()));
                        if let Some(calls) = calls {
                            steer["note"] =
                                json!(crate::work_output_render::waiting_message_note(id, &calls));
                            steer["heldCalls"] = calls;
                        }
                    }
                    execution["startupSteers"] = steers;
                }
                for key in [
                    "deliveryDisposition",
                    "deliveryDispositionHistory",
                    "cancellationObservation",
                    "deferredDeliveryRepair",
                ] {
                    if let Some(observation) = progress.as_ref().and_then(|value| value.get(key)) {
                        let available = *worktree_available.get_or_init(|| {
                            worktree
                                .as_ref()
                                .map(|worktree| std::path::Path::new(&worktree.path).is_dir())
                        });
                        let current = observation["runStartedAt"].as_i64()
                            == Some(task.started_at.unwrap_or(task.time_created))
                            && observation
                                .get("snapshotted_at")
                                .or_else(|| observation.get("observedAt"))
                                .and_then(Value::as_i64)
                                .is_some_and(|at| {
                                    at >= task.started_at.unwrap_or(task.time_created)
                                });
                        let projection = json!({
                            "observation": observation,
                            "availability": "observed",
                            "currentRun": current,
                            "worktreeAvailable": available,
                            "reclaimState": if available == Some(true) { "retained" } else { "unavailable_or_reclaimed" },
                        });
                        execution[key] = projection.clone();
                        if selected_delivery_execution_id == Some(id.as_str()) {
                            if !delivery.is_object() {
                                delivery = json!({});
                            }
                            delivery[key] = projection;
                        }
                    }
                }
            }
            executions.push(execution);
        }
        if closed && delivery.is_object() {
            delivery
                .as_object_mut()
                .unwrap()
                .remove("awaitingFollowUpDelivery");
        }
        // A failed launch can be retried without a session. A started execution with a
        // retained session but no current declaration can be resumed instead of settled.
        let resume = newest_task.as_ref().and_then(|task| {
            use prefrontal_core::manager::task_state::CanonicalTaskState;
            if delivery["currentRunDelivery"] != "missing" || task.finalized_at.is_some() {
                return None;
            }
            let never_started = execution_never_started(task);
            if !never_started
                && !(matches!(
                    crate::task_lifecycle::state_token::stored_state(task.public_state_token()),
                    Some(CanonicalTaskState::Error | CanonicalTaskState::Interrupt)
                ) && task.session_id.as_deref().is_some_and(|session| !session.is_empty()))
            {
                return None;
            }
            let action = if !never_started && task.can_follow_up() { "prompt" } else { "run" };
            let mut readiness = json!({
                "action": "resume",
                "resumeAction": action,
                "blockingRow": task.background_task_id,
                "predicate": if never_started { "this run ended before its first message was accepted, so there is no session to steer" } else { "current run failed without a delivery; its session is retained" },
                "nextInvocation": format!("work({{action: {action:?}, id: {item_id:?}}})"),
                "failureDetail": Self::execution_failure_detail(task),
            });
            if never_started {
                readiness["neverStarted"] = json!(true);
            }
            if let Some(reset) = broca_quota_record_from(task, newest_progress.as_ref()).and_then(|record| record.get("resetsAt").cloned()) {
                readiness["resetsAt"] = reset;
            }
            // The retained session overflowed its context: a prompt cannot go to it, and
            // `work prompt` opens a fresh session instead. Say so rather than "resume".
            if action == "prompt" {
                if let Some(stop) = broca_context_overflow_stop_from(task, newest_progress.as_ref()) {
                    if stop.unpreserved_worktree {
                        readiness["unpreservedWorktree"] = json!({
                            "reason": "context_overflow_preservation_failed",
                            "path": stop.worktree_path.clone()
                                .or_else(|| newest_worktree.as_ref().map(|worktree| worktree.path.clone())),
                        });
                        readiness["predicate"] = json!("core stopped the worker because its session overflowed the model context and could not save its changes; a prompt opens a fresh session once the kept worktree is clean");
                    } else {
                        readiness["freshSession"] = json!({
                            "reason": "context_overflow",
                            "cause": stop.cause,
                            "overflowedSession": task.session_id,
                            "overflowedRun": stop.run_id,
                        });
                        readiness["predicate"] = json!("core stopped the worker because its session overflowed the model context; a prompt opens a fresh session with the saved handoff");
                    }
                }
            }
            Some(readiness)
        });
        let waiting = if closed {
            json!({"action":"nothing","predicate":"work item is closed"})
        } else if !delivery_candidates.is_empty() {
            json!({"action":"choose_delivery","predicate":"several executions delivered; name one with work(show, id=<execution id>) to review its delivery, then settle that execution"})
        } else if let Some(ask) = newest_pending_ask {
            json!({"action":"answer_ask","blockingRow":ask.request_id,"predicate":"answered_at IS NULL AND canceled_at IS NULL","nextInvocation":format!("work({{action: \"prompt\", id: {:?}, prompt: \"<answer>\"}})", item_id)})
        } else if let Some(reason) = newest_progress
            .as_ref()
            .and_then(|progress| progress.pointer("/follow_up_failure/reason"))
            .and_then(Value::as_str)
            .filter(|reason| !reason.is_empty())
        {
            let retry = newest_progress.as_ref().and_then(|progress| {
                progress
                    .pointer("/follow_up_failure/retry_call")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            });
            json!({"action":"follow_up_not_delivered","predicate":reason,"nextInvocation":retry})
        } else if let Some(resume) = resume {
            resume
        } else if delivery
            .get("awaitingFollowUpDelivery")
            .and_then(Value::as_bool)
            == Some(true)
        {
            json!({"action":"await_follow_up_delivery","predicate":"revision requested; newest declaration has not landed","nextInvocation":"work(action=\"show\", id=...)"})
        } else if delivery
            .pointer("/deliveryDisposition/currentRun")
            .and_then(Value::as_bool)
            == Some(true)
            && delivery
                .pointer("/deliveryDisposition/observation/disposition")
                .and_then(Value::as_str)
                == Some("died_with_uncommitted_work")
        {
            json!({"action":"recover_uncommitted_work","predicate":"run ended with observed uncommitted work; inspect retained or reclaimed artifacts before disposition","nextInvocation":"work(action=\"show\", id=..., delivery=\"full\")"})
        } else if delivery["currentRunDelivery"] == "missing" {
            json!({"action":"no_delivery","predicate":"current run has no delivery to settle"})
        } else if let Some(execution) = self
            .ctx
            .store
            .unsettled_work_execution_for_item(&item_id, &directory, selected_delivery_execution_id)
            .map_err(|error| ManagerOpError::store(error))?
        {
            // The public tool names the item; core derives its current dispatch
            // generation. That internal fence is not an agent-facing parameter.
            json!({"action":"review_and_settle","blockingRow":execution.background_task_id,"predicate":"finalized_at IS NULL","nextInvocation":format!("work({{action: \"settle\", id: {:?}, score: <0-100>, merged_ref: \"<integrated ref>\"}})", requested_execution_id.as_deref().unwrap_or(&item_id))})
        } else if let Some(blocker_id) = unsatisfied_blocker {
            json!({"action":"blocked_by","blockingRow":blocker_id,"predicate":"blocker.status != 'done'","nextInvocation":"work(action=\"show\", id=...)"})
        } else if delivery.is_object()
            && !matches!(
                item.status,
                prefrontal_core::work_graph::types::WorkItemStatus::Done
                    | prefrontal_core::work_graph::types::WorkItemStatus::Cancelled
            )
        {
            // A delivery on an already-done item is history, not a pending review:
            // without the status gate this branch re-offered review_and_settle on
            // every settled row forever (the unsettled-executions branch above
            // correctly stops matching once settlement lands, and this fallback
            // then re-created the claim from the delivery's mere existence). The
            // waiting signal must derive from the same fact settle consumes.
            json!({"action":"review_and_settle","blockingRow":selected_delivery_execution_id,"predicate":"finalized_at IS NULL","nextInvocation":format!("work({{action: \"settle\", id: {:?}, score: <0-100>, merged_ref: \"<integrated ref>\"}})", requested_execution_id.as_deref().unwrap_or(&item_id))})
        } else {
            json!({"action":"nothing","predicate":"no unsatisfied work predicate"})
        };
        let campaign = self
            .ctx
            .store
            .work_item_campaign(&item_id)
            .map_err(|error| ManagerOpError::store(error))?;
        let mut fence_waits = Vec::new();
        let mut new_project_wait = None;
        if let Some((campaign_id, _, Some(slice))) = campaign.as_ref() {
            if item.status == WorkItemStatus::Open && !slice.ends_with('v') {
                new_project_wait = crate::worktree::new_project::first_slice_wait(campaign_id)
                    .filter(|first| first != slice);
            }
            for wait in self
                .ctx
                .store
                .live_fence_waits_for_campaign(campaign_id)
                .map_err(ManagerOpError::store)?
            {
                if wait.to_id != item_id {
                    continue;
                }
                if let Some((_, _, Some(waits_for))) = self
                    .ctx
                    .store
                    .work_item_campaign(&wait.from_id)
                    .map_err(ManagerOpError::store)?
                {
                    fence_waits.push(json!({
                        "slice": slice,
                        "waitsFor": waits_for,
                        "sharedPaths": wait.shared_paths,
                    }));
                }
            }
            fence_waits.sort_by_key(|wait| {
                wait["waitsFor"]
                    .as_str()
                    .and_then(|label| label.strip_prefix('s')?.parse::<usize>().ok())
            });
        }
        let rounds = if let Some((campaign_id, _, _)) = campaign {
            let record = self
                .ctx
                .store
                .work_show_campaign(&campaign_id)
                .map_err(ManagerOpError::store)?;
            let spend_switches = self
                .ctx
                .store
                .consult_spend_switches(&campaign_id)
                .map_err(ManagerOpError::store)?;
            record.map(|record| {
                let seating = record.round_zero.map(|round| {
                    let routing_policy = round.selection_meta_json.as_deref().filter(|raw| {
                        serde_json::from_str::<Value>(raw).ok().as_ref()
                            .and_then(prefrontal_core::consult::plan_view::class_policy_panel_size).is_some()
                    });
                    prefrontal_core::consult::panel_seating(&round.panel_json, round.classified_plan_json.as_deref(), routing_policy.unwrap_or(&record.panel_policy_json))
                }).unwrap_or_else(|| json!({"requested":null,"seated":null}));
                let campaign_label = Self::work_surface_label(record.epic_title.as_deref().unwrap_or(&item.title));
                let mut rounds = json!({"campaignID":campaign_id,"campaignLabel":campaign_label,"phase":record.phase,"roundsUsed":record.rounds_used,"roundsCap":record.rounds_cap,"seating":seating});
                if !spend_switches.is_empty() {
                    rounds["spendSwitches"] = json!(spend_switches);
                }
                rounds
            }).unwrap_or(Value::Null)
        } else if let Some(consult_id) = self
            .ctx
            .store
            .consult_for_controller(&item_id)
            .map_err(|error| ManagerOpError::store(error))?
        {
            let spend_switches = self
                .ctx
                .store
                .consult_spend_switches(&consult_id)
                .map_err(ManagerOpError::store)?;
            ConsultStore::get_consult(self.ctx.store.as_ref(), &consult_id).map_err(|error| ManagerOpError::store(error))?.map(|consult| {
                let mut rounds = json!({"consultID":consult_id,"phase":consult.phase.token(),"round":consult.round,"failureReport":consult.terminal_reason});
                if !spend_switches.is_empty() {
                    rounds["spendSwitches"] = json!(spend_switches);
                }
                rounds
            }).unwrap_or(Value::Null)
        } else {
            Value::Null
        };
        let settled_view = settlement.as_ref().map(|settlement| {
            let work_quality = selected_delivery_execution_id
                .and_then(|id| self.ctx.store.get_evaluation(id).ok().flatten())
                .and_then(|evaluation| evaluation.work_quality);
            crate::delivery_review::settled_delivery_view(
                settlement,
                item.completed_at,
                work_quality,
                settled_failure.as_ref().map(|(failure, _)| failure),
                settled_failure.as_ref().is_some_and(|(_, later)| *later),
            )
        });
        if diff_delivery_requested {
            if let Some(view) = settled_view.as_ref() {
                let header = crate::delivery_review::render_settled_delivery(&item_id, view);
                if let Some(read) = plan.delivery.as_mut() {
                    read.header = Some(match read.header.take() {
                        Some(warning) => format!("{warning}\n\n{header}"),
                        None => header,
                    });
                } else {
                    delivery_review = Some(match delivery_review {
                        Some(review) => format!("{header}\n\n{review}"),
                        None => header,
                    });
                }
            }
        }
        let newest_execution_id = execution_ids.last().cloned();
        let delivery_execution_id = selected_delivery_execution_id.map(str::to_string);
        let mut response = json!({"schema_version":1,"item":item,"state_version":item.updated_at,"blockers":blockers,"blocks":[],"rounds":rounds,"executions":executions,"delivery":delivery,"waiting_on_you":waiting,"deliveryExecutionId":delivery_execution_id,"newestExecutionId":newest_execution_id});
        response["status"] = json!(
            if item.status == WorkItemStatus::Done && settlement.is_some() {
                "settled"
            } else if newest_delivered {
                "delivered"
            } else {
                item.status.as_str()
            }
        );
        if newest_delivered
            && delivery_execution_id == newest_execution_id
            && plan.delivery.is_none()
        {
            plan.delivery_location = newest_worktree;
        }
        response["role"] = json!(role);
        if !delivery_holds.is_empty() {
            response["deliveryHolds"] = json!(delivery_holds);
        }
        if !delivery_candidates.is_empty() {
            response["deliveryCandidates"] = json!(delivery_candidates);
        }
        let score_corrections = self
            .ctx
            .store
            .list_work_score_corrections(&item_id)
            .map_err(ManagerOpError::store)?;
        if !score_corrections.is_empty() {
            response["scoreCorrections"] = json!(score_corrections);
        }
        if !stamp_corrections.is_empty() {
            response["stampCorrections"] = json!(stamp_corrections);
        }
        let owner_addenda = self
            .ctx
            .store
            .slice_owner_addenda(&item_id)
            .map_err(ManagerOpError::store)?;
        if !owner_addenda.is_empty() {
            response["ownerAddenda"] = json!(owner_addenda);
        }
        let continuation_drop_reasons = self
            .ctx
            .store
            .rearm_continuation_drop_reasons(&item_id)
            .map_err(ManagerOpError::store)?;
        if !continuation_drop_reasons.is_empty() {
            response["continuationDropReasons"] = json!(continuation_drop_reasons);
        }
        if let Some(demand) = self
            .ctx
            .store
            .slice_owner_demand(&item_id)
            .map_err(ManagerOpError::store)?
        {
            response["ownerDemand"] = json!(demand);
        }
        if let Some(id) = requested_execution_id {
            response["requestedExecutionId"] = json!(id);
        }
        if let Some(hold) = selected_delivery_execution_id
            .and_then(|id| self.ctx.store.get_task(id).ok().flatten())
            .and_then(|task| uncarried_files_reclaim_hold(self.ctx.store.as_ref(), &task))
        {
            response["worktreeReclaim"] = hold;
        }
        let refusals = self
            .ctx
            .store
            .work_policy_refusals(&item_id)
            .map_err(ManagerOpError::store)?;
        response["excludedRouteKeys"] = json!(refusals
            .iter()
            .map(|refusal| &refusal.provider)
            .collect::<Vec<_>>());
        response["routingExclusions"] = json!(refusals);
        response["blockedOn"] = json!(blocker_states
            .iter()
            .filter(|(_, status)| *status != WorkItemStatus::Done)
            .map(|(id, _)| id)
            .collect::<Vec<_>>());
        if !fence_waits.is_empty() {
            response["fenceWaits"] = json!(fence_waits);
        }
        if let Some(first) = new_project_wait.filter(|_| newest_execution_id.is_none()) {
            response["newProjectWait"] = json!(first);
        }
        let children = self
            .ctx
            .store
            .children(&item_id)
            .map_err(ManagerOpError::store)?;
        if !children.is_empty() {
            let done = children
                .iter()
                .filter(|child| child.status == WorkItemStatus::Done)
                .count();
            response["children"] = json!({"done": done, "total": children.len()});
        }
        if item.status == WorkItemStatus::Done && settlement.is_none() {
            // Stamp metadata belongs to the item regardless of which delivery
            // is reviewed. An explicit latest selector avoids ambiguity here.
            let stamp_selector = if delivery_candidates.is_empty() {
                &item_id
            } else {
                newest_execution_id.as_deref().unwrap_or(&item_id)
            };
            if let Some(reference) = self
                .ctx
                .store
                .settlement_context(stamp_selector)
                .map_err(ManagerOpError::store)?
                .existing_merged_ref
            {
                response["stampedRef"] = json!(reference);
            }
        }
        if let Some(check) = prefrontal_core_store::spec_dispatch_check_view(&item) {
            response["dispatchCheck"] = check;
        }
        if let Some(view) = settled_view {
            response["settledDelivery"] = view;
        }
        if item.status == WorkItemStatus::Done {
            if let Some(view) = settlement
                .as_ref()
                .and_then(crate::delivery_review::unintegrated_settlement_view)
            {
                response["settlement"] = view;
            }
        }
        // The degraded-role notice travels as its own field, never inside the review package
        // text, so a reader renders it once, first.
        let degraded_notice = crate::persona::role::good::take_degraded_notice()
            .map(|degraded| degraded.one_line_header());
        if let Some(review) = delivery_review {
            response["deliveryReview"] = json!(review);
            response["degradedNotice"] = json!(degraded_notice);
        } else if plan.delivery.is_some() {
            response["degradedNotice"] = json!(degraded_notice);
        } else if let Some(notice) = degraded_notice {
            response["degradedNotice"] = json!(notice);
        }
        Ok((response, plan))
    }

    /// Snapshot durable facts first, then enrich independently. Even if git or a
    /// host never replies, the operator can still see the item and its pending ask.
    pub async fn task_lifecycle_show_composite(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.show_composite_with_evidence(ports, params, false)
            .await
            .map(|(shown, _, _, _)| shown)
    }

    async fn show_composite_with_evidence(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        params: Value,
        defer_full_review: bool,
    ) -> Result<
        (
            Value,
            Option<MutationEvidenceSummary>,
            Option<FullReviewPlan>,
            Option<usize>,
        ),
        ManagerOpError,
    > {
        use crate::task_lifecycle::show_read::{self, Phase};
        let subject = opt_str(&params, "id")
            .or_else(|| opt_str(&params, "alias"))
            .unwrap_or_default();
        let wants_tail = ["tail", "transcript"].iter().any(|key| {
            matches!(params.get(*key), Some(Value::Bool(true)))
                || params.get(*key).and_then(Value::as_str) == Some("true")
        });
        let caller =
            opt_str(&params, "callerSessionID").or_else(|| opt_str(&params, "callerSession"));
        let fallback_subject = subject.clone();
        let captured_by = tokio::time::Instant::now() + super::capture_wait::LIMIT;
        let read = loop {
            let runtime = ports.clone();
            let params = params.clone();
            let read = self
                .show_reads
                .run(Phase::Store, subject.clone(), move || {
                    let (reader, reader_ports) = runtime.work_show_reader()?;
                    reader.task_lifecycle_work_surface_snapshot(
                        reader_ports.as_ref(),
                        "work.show_composite",
                        params,
                    )
                })
                .await;
            // Only the read knows which delivery it shows, so it runs again
            // until that one's files are saved.
            if !matches!(&read, Ok(Err(error)) if error.code == super::capture_wait::CODE)
                || tokio::time::Instant::now() >= captured_by
            {
                break read;
            }
            tokio::time::sleep(super::capture_wait::REREAD).await;
        };
        let (mut shown, mut plan) = match read {
            Ok(snapshot) => snapshot?,
            Err(reason) => {
                // No authorization or item snapshot completed. Do not fabricate
                // item facts, visibility, or a settlement action on this fallback.
                return Ok((
                    json!({"schema_version": 1, "requestedId": fallback_subject, "omitted": [reason]}),
                    None,
                    None,
                    None,
                ));
            }
        };
        self.record_work_surface_ask_reads(&shown, caller.as_deref())?;
        self.task_lifecycle_refresh_work_show_broca_step(ports.as_ref(), &mut shown, &plan)
            .await;
        self.refresh_work_show_prompt_status(ports.as_ref(), &mut shown)
            .await;
        self.attach_routing_decisions(&mut shown, &plan).await;
        let owned_ids = crate::task_lifecycle::worker_visibility::owned_execution_ids(&shown);
        let owned_stalls = self
            .ctx
            .store
            .owned_execution_stalls_for_ids(&owned_ids)
            .map_err(ManagerOpError::store)?;
        crate::task_lifecycle::worker_visibility::annotate_owned_stalls(&mut shown, &owned_stalls);
        // The recovery inventory has separate admission and budgets. Collect it
        // before optional history/activity or patch work, and retain it if either
        // enrichment times out. Files mode never asks for the patch package.
        let read = plan.delivery.as_ref();
        // Git removes the linked checkout's metadata before it removes the directory.
        // Keep reclaim out of the selected terminal delivery's checkout reads, even
        // when a blocking reader outlives the show phase that started it.
        let (worktree_op, repository_only) = if let Some(worktree) = read
            .filter(|read| read.terminal)
            .and_then(|read| read.worktree.as_ref())
        {
            if let Some(owner) = delivery_checkout_owner(&plan.tasks, worktree) {
                let deadline = std::time::Instant::now() + Phase::InventoryRange.budget();
                let guard = ports
                    .wait_for_delivery_read(owner, deadline)
                    .await
                    .map_err(|message| ManagerOpError {
                        code: crate::continue_from::WORKTREE_BUSY,
                        message,
                    })?;
                (Some(Arc::new(guard)), false)
            } else if crate::worktree_reclaim::path_entry_is_absent(Path::new(&worktree.path)) {
                (None, true)
            } else {
                return Err(delivery_checkout_unverifiable());
            }
        } else {
            (None, false)
        };
        let mut repository_range = None;
        // A page of the claims needs the delivered commit and no list of files.
        let claims_page = read.is_some_and(|read| {
            crate::delivery_review::is_claims_page_request(&read.params, "files")
        });
        let worktree = read
            .and_then(|read| read.worktree.as_ref())
            .or(plan.delivery_location.as_ref());
        if let Some(read) = read.filter(|_| {
            !repository_only
                && worktree.is_some_and(|wt| {
                    crate::worktree_reclaim::git_link_is_broken(Path::new(&wt.path))
                })
        }) {
            let runtime = ports.clone();
            let work = Arc::clone(self);
            let read = read.clone();
            let read_op = worktree_op.clone();
            let inventory = self
                .show_reads
                .run(Phase::InventoryUncommitted, subject.clone(), move || {
                    let _worktree_op = read_op;
                    work.task_lifecycle_broken_checkout_inventory(runtime.as_ref(), &read)
                })
                .await;
            shown["deliveryInventory"] = json!(inventory.unwrap_or_else(|reason| format!(
                "git link is broken; file inventory unavailable: {reason}"
            )));
        } else if read.is_some() || worktree.is_some() {
            let runtime = ports.clone();
            let store = Arc::clone(&self.ctx.store);
            let recorded_worktree = worktree.cloned();
            let range_op = worktree_op.clone();
            let range = read
                .and_then(|read| read.params.get("range"))
                .and_then(Value::as_str)
                .map(str::to_string);
            let resolved = self
                .show_reads
                .run(Phase::InventoryRange, subject.clone(), move || {
                    let _worktree_op = range_op;
                    if let Some(worktree) = recorded_worktree.as_ref() {
                        let repository;
                        let identity = if repository_only {
                            repository = repository_identity(worktree);
                            &repository
                        } else {
                            worktree
                        };
                        crate::execution_binding::verify_sync(
                            runtime.projects_consumer(),
                            Arc::clone(&store),
                            identity,
                            true,
                        )?;
                    }
                    Ok::<_, ManagerOpError>(crate::delivery_review::resolve_review_target(
                        recorded_worktree.as_ref(),
                        range.as_deref(),
                        repository_only,
                    ))
                })
                .await;
            let resolved = match resolved {
                Ok(result) => result,
                // Ref and recovery-hint reads also need the repository proof.
                Err(_) if repository_only => return Err(delivery_checkout_unverifiable()),
                Err(reason) => Ok(Err(reason)),
            };
            match resolved {
                Ok(range) => {
                    if repository_only || claims_page {
                        repository_range = Some(range.clone());
                    }
                    if let Some(worktree) = worktree {
                        shown["deliveryLocation"] = json!(
                            crate::delivery_review::files_inventory::location_for_target(
                                worktree,
                                range.as_ref().ok(),
                                repository_only,
                            )
                        );
                    }
                    if let Some(read) = read.filter(|_| !claims_page) {
                        shown["deliveryInventory"] = json!(
                            self.show_reads
                                .inventory(read, range, worktree_op.as_ref(), repository_only)
                                .await
                        );
                    }
                }
                // A plain show is still useful when checkout identity can't be verified.
                Err(error) if read.is_none() => show_read::omitted(&mut shown, error.message),
                Err(error) => return Err(error),
            }
        }
        if repository_only {
            if let Some(worktree) = worktree {
                plan.tasks
                    .retain(|task| !task_checkout_matches_path(task, &worktree.path));
            }
        }
        if !plan.tasks.is_empty() {
            let runtime = ports.clone();
            let work = Arc::clone(self);
            let git_op = worktree_op.clone();
            match self
                .show_reads
                .run(Phase::Git, subject.clone(), move || {
                    let _worktree_op = git_op;
                    show_read::git_facts(
                        plan.tasks,
                        work.no_edits_since_launch_after_ms.load(Ordering::Relaxed),
                        |worktree| {
                            crate::execution_binding::verify_sync(
                                runtime.projects_consumer(),
                                Arc::clone(&work.ctx.store),
                                worktree,
                                true,
                            )
                        },
                    )
                })
                .await
            {
                Ok(facts) => show_read::merge_git_facts(&mut shown, facts),
                Err(reason) => show_read::omitted(&mut shown, reason),
            }
        }
        if let Some(item_id) = plan.failure_review {
            shown["deliveryReview"] = json!(crate::delivery_review::render_execution_failure(
                &item_id,
                &shown["delivery"]
            ));
        }
        let mut delivery_fallback = None;
        let mut evidence_summary = None;
        let mut full_review = None;
        let mut next_offset = None;
        if let Some(read) = plan.delivery {
            if read.params.get("delivery").and_then(Value::as_str) == Some("files")
                || !repository_only
                    && read.worktree.as_ref().is_some_and(|wt| {
                        crate::worktree_reclaim::git_link_is_broken(Path::new(&wt.path))
                    })
            {
                shown["deliveryReview"] = shown["deliveryInventory"].take();
            } else {
                let runtime = ports.clone();
                let work = Arc::clone(self);
                let delivery_op = worktree_op.clone();
                match self
                    .show_reads
                    .run(Phase::Delivery, subject.clone(), move || {
                        let _worktree_op = delivery_op;
                        work.task_lifecycle_read_delivery(
                            runtime.as_ref(),
                            read,
                            defer_full_review,
                            repository_range.as_ref(),
                        )
                    })
                    .await
                {
                    Ok(review) => {
                        let RenderedDelivery {
                            review,
                            fallback,
                            evidence_summary: summary,
                            full_review: plan,
                            next_offset: offset,
                        } = review?;
                        shown["deliveryReview"] = json!(review);
                        delivery_fallback = fallback;
                        evidence_summary = summary;
                        full_review = plan;
                        next_offset = offset;
                    }
                    Err(reason) => show_read::omitted(&mut shown, reason),
                }
            }
        }
        drop(worktree_op);
        if wants_tail {
            let work = self.clone();
            let mut with_tails = shown.clone();
            let handle = tokio::runtime::Handle::current();
            match self
                .show_reads
                .run(Phase::Transcript, subject, move || {
                    handle.block_on(async move {
                        tokio::time::timeout(
                            Phase::Transcript.budget(),
                            Box::pin(work.attach_in_flight_tails(&mut with_tails)),
                        )
                        .await
                        .map_err(|_| "host transcript read exceeded 2s".to_string())?;
                        Ok::<_, String>(with_tails)
                    })
                })
                .await
                .and_then(|result| result)
            {
                Ok(with_tails) => shown = with_tails,
                Err(reason) => {
                    show_read::omitted(&mut shown, format!("transcript unavailable: {reason}"))
                }
            }
        }
        let mut shown = crate::delivery_review::cap_tool_reply(shown);
        if let Some(fallback) = delivery_fallback {
            shown[crate::delivery_review::TOOL_REVIEW_FALLBACK_FIELD] = json!(fallback);
        }
        Ok((shown, evidence_summary, full_review, next_offset))
    }

    /// Keep the review verdict alongside the tool's render input, not inside the structured reply.
    pub async fn task_lifecycle_tool_show(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        show_params: Value,
        mut render_params: Value,
    ) -> Result<(Value, Value, Option<Value>), ManagerOpError> {
        let defer_full_review = show_params[TOOL_REVIEW_FALLBACK_FIELD] == true;
        let (mut value, summary, full_review, mut next_offset) = self
            .show_composite_with_evidence(ports.clone(), show_params, defer_full_review)
            .await?;
        crate::forwarding_provider::tool_display::note_work(&value);
        let mut fallback = value
            .as_object_mut()
            .and_then(|object| object.remove(TOOL_REVIEW_FALLBACK_FIELD));
        render_params["value"] = value.clone();
        if full_review.is_some() {
            work_view_render::omit_targeted_work_show_brief(&mut value, &render_params);
        }
        let review_start = std::sync::OnceLock::new();
        let structured_review = render_params["structured_delivery_review"] == true;
        let track_review = structured_review || full_review.is_some();
        let mut rendered = self
            .render_show_with_evidence(
                ports,
                render_params,
                summary,
                track_review.then_some(&review_start),
            )
            .await?;
        if let Some(plan) = full_review {
            fallback = finish_tool_full_review(
                &mut value,
                &mut rendered,
                &plan,
                review_start.get().copied(),
                structured_review,
                &mut next_offset,
            );
        }
        if structured_review {
            if let Some(start) = review_start.get() {
                rendered["delivery_review_start"] = json!(start);
            }
            if let Some(offset) = next_offset {
                rendered["delivery_review_next_offset"] = json!(offset);
            }
        }
        Ok((value, rendered, fallback))
    }

    /// Research handles have already passed the harness visibility check. Resolve their
    /// durable session here; ordinary composites select their newest execution in the renderer.
    pub async fn task_lifecycle_work_render_show(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        self.render_show_with_evidence(ports, params, None, None)
            .await
    }

    async fn render_show_with_evidence(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        params: Value,
        evidence_summary: Option<MutationEvidenceSummary>,
        review_start: Option<&std::sync::OnceLock<usize>>,
    ) -> Result<Value, ManagerOpError> {
        use crate::task_lifecycle::show_read::Phase;
        let runtime = ports.clone();
        let fallback = params.clone();
        let params = match self
            .show_reads
            .run(Phase::Store, "work.render_show".into(), move || {
                let (reader, reader_ports) = runtime.work_show_reader()?;
                reader.task_lifecycle_prepare_render_show(reader_ports.as_ref(), params)
            })
            .await
        {
            Ok(params) => params?,
            Err(reason) => {
                let mut rendered = work_view_render::render_show_with_review_start(
                    &fallback,
                    evidence_summary,
                    review_start,
                )
                .map_err(|error| ManagerOpError {
                    code: error.code,
                    message: error.message,
                })?;
                rendered["rendered_text"] =
                    json!(crate::delivery_review::cap_tool_reply_text(format!(
                        "{}\ntranscript unavailable: {reason}",
                        rendered["rendered_text"].as_str().unwrap_or_default()
                    )));
                return Ok(rendered);
            }
        };
        let ports = &ports;
        work_view_render::render_show_with_transcript_and_evidence(
            &params,
            evidence_summary,
            review_start,
            |request| async move {
                let runtime = ports.clone();
                let handle = tokio::runtime::Handle::current();
                self.show_reads
                    .run(
                        Phase::Transcript,
                        request["session"].as_str().unwrap_or_default().to_string(),
                        move || {
                            handle.block_on(async move {
                                tokio::time::timeout(
                                    Phase::Transcript.budget(),
                                    runtime.read_work_transcript(request),
                                )
                                .await
                                .map_err(|_| "host transcript read exceeded 2s".to_string())?
                                .map_err(|error| error.message)
                            })
                        },
                    )
                    .await
                    .and_then(|result| result)
            },
        )
        .await
        .map_err(|error| ManagerOpError {
            code: error.code,
            message: error.message,
        })
    }
}

fn finish_tool_full_review(
    value: &mut Value,
    rendered: &mut Value,
    plan: &FullReviewPlan,
    review_start: Option<usize>,
    structured_review: bool,
    next_offset: &mut Option<usize>,
) -> Option<Value> {
    use crate::delivery_review::{omit_redundant_delivery_claims, serialized_reply_bytes};
    use crate::tool_result_pages::{result, MAX_MODEL_VISIBLE_LINES, PAGE_BYTES};

    omit_redundant_delivery_claims(value);
    let text = rendered["rendered_text"].as_str().unwrap_or_default();
    let Some(start) = review_start.filter(|&start| text.as_bytes().get(start) == Some(&b' '))
    else {
        return Some(json!(plan.fallback()));
    };
    let mut fixed = value.clone();
    // The final tool envelope includes these transcript fields in structuredContent.
    for field in ["transcript", "transcript_omitted", "transcript_message"] {
        if let Some(section) = rendered.get(field) {
            fixed[field] = section.clone();
        }
    }
    let mut fixed_text = text.to_owned();
    if structured_review {
        fixed_text.remove(start);
        fixed["deliveryReview"] = json!(" ");
        fixed["next_offset"] = json!(usize::MAX);
    }
    let envelope = result(fixed_text, None, Some(fixed));
    let fixed_bytes = serialized_reply_bytes(&envelope).unwrap_or(usize::MAX) - 1;
    let budget = PAGE_BYTES.saturating_sub(fixed_bytes);
    // The package replaces one placeholder character. Every newline it adds
    // counts against the same line limit as the surrounding work-show text.
    let outer_lines = 1 + text.bytes().filter(|&b| b == b'\n').count();
    let package = plan.render_page(budget, MAX_MODEL_VISIBLE_LINES.saturating_sub(outer_lines));
    let mut text = text.to_owned();
    if let Some(package) = package {
        text.replace_range(start..start + 1, &package.text);
        if structured_review {
            value["deliveryReview"] = json!(package.text);
            *next_offset = package.next_offset;
        }
        rendered["rendered_text"] = json!(text);
        return None;
    }
    let fallback = plan.fallback();
    text.replace_range(start..start + 1, &fallback);
    if structured_review {
        value["deliveryReview"] = json!(fallback);
    }
    let lines_over = crate::tool_result_pages::text_lines(&text) > MAX_MODEL_VISIBLE_LINES;
    rendered["rendered_text"] = json!(text);
    (lines_over
        || serialized_reply_bytes(&json!(fallback))
            .unwrap_or(usize::MAX)
            .saturating_sub(2)
            > budget)
        .then(|| json!(fallback))
}
