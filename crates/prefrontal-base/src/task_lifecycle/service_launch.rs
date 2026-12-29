use crate::clock::now_ms;
use crate::heap_future::heap_future;
use crate::llm_runner_consumer::service_items::routing_select_input;
use crate::llm_runner_consumer::service_items::selected_model_json;
use crate::llm_runner_consumer::BROCA_MASON_WORKLOAD;
use crate::op_error::ManagerOpError;
use crate::policy::spawn_depth_refusal;
use crate::policy::SpawnDepthRefusal;
use crate::routing_cooldown::CompletionKind;
use crate::system_reminder::system_reminder;
use crate::task_lifecycle::coding_worker_admission::require_coding_worker_admission;
use crate::task_lifecycle::work_delivery_items::remaining_reply_budget;
use crate::task_lifecycle::work_delivery_items::reply_deadline;
use crate::task_lifecycle::work_delivery_items::QueuedTask;
use crate::task_lifecycle::work_launch_items::parent_terminal_launch_reply;
use crate::task_lifecycle::work_params::opt_str;
use crate::task_lifecycle::work_params::req_str;
use crate::task_lifecycle::work_ports::OwnedWorkCx;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::adopted_launch_reply;
use crate::task_lifecycle::work_prompt_items::attach_hydration_notice;
use crate::task_lifecycle::work_prompt_items::attach_retry_decision;
use crate::task_lifecycle::work_prompt_items::attach_uncommitted_parent_notice;
use crate::task_lifecycle::work_prompt_items::child_launch_directory;
use crate::task_lifecycle::work_prompt_items::deterministic_work_execution_task_id;
use crate::task_lifecycle::work_prompt_items::is_terminal_state_token;
use crate::task_lifecycle::work_prompt_items::model_key_from_json;
use crate::task_lifecycle::work_prompt_items::resolve_model_key;
use crate::task_lifecycle::work_prompt_items::retry_launch_failure_reason;
use crate::task_lifecycle::work_prompt_items::superseded_pending_report;
use crate::task_lifecycle::work_prompt_items::StandaloneRetryBase;
use crate::task_lifecycle::work_prompt_items::StandaloneRetryPolicy;
use crate::task_lifecycle::work_prompt_items::CANCEL_REPLY_BUDGET_MS;
use crate::task_lifecycle::work_prompt_items::LAUNCH_SCOPE_SYNC_PENDING;
use crate::task_lifecycle::work_service::WorkService;
use crate::task_lifecycle::work_session_items::policy_refusal_no_route_error;
use crate::task_lifecycle::work_session_items::selection_found_no_route;
use crate::task_lifecycle::worker_plan_admission::MasonPlanUnavailable;
use crate::work_run_state::parse_llm_runner_run_state;
use crate::work_run_state::runs_on_llm_runner;
use crate::work_run_state::task_workload;
use crate::work_run_state::worker_substrate;
use crate::worktree::is_mason_worktree_eligible;
use crate::worktree::task_checkout::parse_worktree;
use crate::worktree_runtime::service_items::plan_task_worktree_on_blocking_pool;
use prefrontal_core::manager::is_substrate_owner;
use prefrontal_core::manager::store::TaskCasOutcome;
use prefrontal_core::manager::store::TaskStateUpdate;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core::manager::task_record::SUPERSEDED_BY_RETRY;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::manager::WorkerSubstrate;
use prefrontal_core::work_graph::WorkGraphStore;
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde_json::json;
use serde_json::Value;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Copy)]
pub enum TierRefresh {
    FollowUp(tokio::time::Instant),
    Revival(i64),
}

const SERVICE_TIER_WAIT_KEY: &str = "masonServiceTierRoutingWait";
const TRANSIENT_LAUNCH_WAIT: Duration = Duration::from_secs(20);
// Placeholder wording for the queued worker's owner notice.
const QUEUED_OWNER_NOTICE: &str = "Waiting to start:";

pub(super) fn launch_readiness_note(reason: &str) -> Option<&'static str> {
    match reason {
        crate::routing_wait::CATALOG_WITHDRAWN => Some("The model list isn't trusted right now, so no model can be chosen. The work is held and starts on its own when a trusted list is there (retryAt is the next check); you don't need to launch it again."),
        crate::routing_wait::PAID_CHOICE => Some("A pay-per-use key could do this job, but the person hasn't decided about it yet. They can allow it in the AI Model Routing settings. The work is held and starts on its own once they do; you don't need to launch it again."),
        crate::routing_wait::ROUTING_NOT_READY => Some("Routing is just starting. The work is held and starts on its own in a moment; you don't need to launch it again."),
        crate::routing_wait::PROJECT_SETTINGS => Some("The project's settings can't be read right now, so no model can be chosen. The work is held and starts on its own when they can be read again; you don't need to launch it again."),
        _ => None,
    }
}

pub(super) fn worker_spend_fallback_wait(
    params: &Value,
    now: i64,
    failures: i64,
) -> Option<crate::routing_wait::RoutingWait> {
    if params["routing"]["spendWaitingLaunch"] != true {
        return None;
    }
    crate::routing_wait::mason_account_wait("account_pool_exhausted", None, now, failures)
}

impl WorkService {
    #[cfg(feature = "test-support")]
    pub async fn promote_prompt_slots_for_test(self: &Arc<Self>, cx: OwnedWorkCx) {
        let ports = cx.ports;
        self.promote_queued(ports.clone()).await;
    }

    pub async fn sweep_queued_launches(self: &Arc<Self>, ports: Arc<dyn WorkPorts>) -> usize {
        let promoted = self.promote_queued_now(ports.clone()).await;
        self.notify_queued_launch_owners(now_ms());
        promoted
    }

    pub fn notify_queued_launch_owners(&self, now: i64) {
        let ids: Vec<String> = self
            .queued
            .lock()
            .expect("queued poisoned")
            .iter()
            .filter(|(_, queued)| {
                !queued.prompt
                    && !queued.auth_resend
                    && now.saturating_sub(queued.queued_at) >= 600_000
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            let Ok(Some(task)) = self.ctx.store.get_task(&id) else {
                continue;
            };
            let Some(queue) = self.queued_launch_status(&task) else {
                continue;
            };
            let item = self
                .ctx
                .store
                .work_item_for_execution(&id)
                .ok()
                .flatten()
                .unwrap_or_else(|| id.clone());
            let minutes = now.saturating_sub(task.queued_at.unwrap_or(now)) / 60_000;
            let position = &queue["position"];
            let mut text = format!(
                "{QUEUED_OWNER_NOTICE} {item} ({id}) has waited {minutes} minutes and is number {position} in this project's queue."
            );
            if let Some(reason) = self.project_cap_wait(&task) {
                text.push_str(&format!(" {reason}."));
            }
            if let Err(error) = self.ctx.store.record_queued_launch_notice(&id, &text, now) {
                eprintln!("[{PREFRONTAL_MODULE_ID}] queued launch notice {id}: {error}");
            }
        }
    }

    pub async fn retry_queued_launch(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        ManagerOpError::require_current_computer(&self.ctx.store)?;
        let parent_session_id = req_str(&params, "parentSessionId")?;
        let item = req_str(&params, "workItemId")?;
        self.require_work_item_visibility(&item, &req_str(&params, "callerDirectory")?)?;
        let executions = self
            .ctx
            .store
            .executions(&item)
            .map_err(ManagerOpError::store)?;
        let task = match executions.last() {
            Some(id) => self.ctx.store.get_task(id).map_err(ManagerOpError::store)?,
            None => None,
        };
        let Some(task) = task.filter(|task| {
            task.task_state.as_deref() == Some("pending")
                && task.started_at.is_none()
                && task.session_id.is_none()
        }) else {
            return Ok(json!({"ok":true,"retried":false}));
        };
        if task.parent_session_id.as_deref() != Some(parent_session_id.as_str()) {
            return Err(ManagerOpError::invalid(RETRY_NOT_OWNER));
        }
        if task
            .agent
            .as_deref()
            .is_some_and(is_mason_worktree_eligible)
            || task_workload(&task).as_deref() == Some(BROCA_MASON_WORKLOAD)
        {
            require_coding_worker_admission(&self.ctx.store, &parent_session_id)?;
        }
        self.require_task_launch_approval(&task, None).await?;
        self.revalidate_task_root(&task).await?;
        // Visit older arrivals too, so an explicit retry cannot jump the queue.
        self.promote_queued_for(ports.clone(), Some(&task.background_task_id))
            .await;
        let task = self
            .ctx
            .store
            .get_task(&task.background_task_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| ManagerOpError::invalid("queued execution disappeared"))?;
        let mut reply = adopted_launch_reply(&task, &resolve_model_key(&task), Some(&item));
        reply["retried"] = json!(true);
        if let Some(queue) = self.queued_launch_status(&task) {
            reply["state"] = json!("queued");
            reply["queue"] = queue.clone();
            reply["message"] = json!(format!(
                "still queued on {}, position {}",
                queue["model"].as_str().unwrap_or_default(),
                queue["position"]
            ));
        } else {
            reply["message"] =
                json!("Queued execution admitted to start; no replacement execution was created.");
        }
        Ok(reply)
    }

    /// Record and dispatch a task, or atomically adopt an execution that won a
    /// concurrent launch using the same caller-scoped key.
    pub async fn task_lifecycle_launch(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        params: Value,
    ) -> Result<Value, ManagerOpError> {
        heap_future(|| self.task_lifecycle_launch_inner(ports, params, false)).await
    }

    pub async fn task_lifecycle_launch_inner(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        params: Value,
        preserving_retry: bool,
    ) -> Result<Value, ManagerOpError> {
        self.launch_with_mason_admission(ports, params, preserving_retry, None)
            .await
    }

    async fn launch_with_mason_admission(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        mut params: Value,
        preserving_retry: bool,
        mason_role: Option<super::mason_role::MasonRoleAdmission>,
    ) -> Result<Value, ManagerOpError> {
        ManagerOpError::require_current_computer(&self.ctx.store)?;
        let sender = crate::call_keepalive::work_sender();
        let mut pulse = crate::call_keepalive::Checkpoints::new(sender.as_deref());
        let cancelled = |_| {
            ManagerOpError {
            code: "turn_stopped",
            message: "The launch was cancelled. Anything already recorded stays; check `work list` before launching again."
                .into(),
        }
        };
        if let Some(since) = ports.launch_hold_since() {
            return Err(ManagerOpError {
                code: LAUNCHES_HELD,
                message: format!(
                    "{LAUNCHES_HELD}: new worker launches are on hold for a maintenance window (since {since}), so nothing was launched. Running workers continue. Launch again once the window ends."
                ),
            });
        }
        if let Some(paths) = params
            .get("allowPaths")
            .or_else(|| params.get("allow_paths"))
        {
            params["allowPaths"] =
                crate::work_allow_paths::normalize(Some(paths)).map_err(|message| {
                    ManagerOpError {
                        code: "invalid_allow_paths",
                        message,
                    }
                })?;
        }
        let requested_task_id = req_str(&params, "backgroundTaskId")?;
        // The task id flows into FILENAMES (task_output_path), git BRANCH names (worktree), and
        // SQL LIKE patterns (the run-scoped intent retire): validate the caller-supplied wire
        // value once here so every downstream consumer can trust the shape. Our launchers mint
        // bg_{hex}; the pattern admits that plus benign variation, and excludes separators,
        // dots, and LIKE metacharacters.
        if !requested_task_id.starts_with("bg_")
            || requested_task_id.len() > 64
            || !requested_task_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        {
            return Err(ManagerOpError::invalid(format!(
                "backgroundTaskId must match ^bg_[A-Za-z0-9_-]+$ (max 64 chars), got: {requested_task_id:?}"
            )));
        }
        let work_item_id = opt_str(&params, "workItemId")
            .or_else(|| opt_str(&params, "workItemID"))
            .or_else(|| opt_str(&params, "work_item_id"));
        let work_item_create = params.get("workItemCreate");
        let continue_from = params
            .get("continueFrom")
            .map(|value| {
                crate::continue_from::validate(
                    self.ctx.store.as_ref(),
                    work_item_id.as_deref(),
                    value,
                    params.get("base").is_some(),
                    work_item_create.is_some(),
                )
            })
            .transpose()?;
        let mut new_work_item: Option<prefrontal_core::work_graph::types::CreateWorkItemInput> =
            work_item_create
                .map(|value| {
                    serde_json::from_value(value.clone())
                        .map_err(|e| ManagerOpError::invalid(format!("workItemCreate: {e}")))
                })
                .transpose()?;
        // A standalone run's fence travels beside the brief so the launch can be
        // fenced before any worker exists. The mint stores it in the item's fence
        // column; a retry that names a new fence replaces the stored one, while an
        // id-only retry reuses whatever the item already records.
        let launch_fence: Option<Vec<String>> = match params.get("fileFence") {
            None | Some(Value::Null) => None,
            Some(Value::Array(list)) => Some(
                list.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect(),
            ),
            Some(_) => return Err(ManagerOpError::invalid("fileFence must be a list of paths")),
        };
        if let (Some(item), Some(fence)) = (new_work_item.as_mut(), launch_fence.clone()) {
            if item.file_fence.is_none() {
                item.file_fence = Some(fence);
            }
        }
        if let Some(item) = &new_work_item {
            if item.id.as_deref() != work_item_id.as_deref()
                || item.id.is_none()
                || params["workItemCreate"]["type"] != "task"
                || item.parent_id.is_some()
                || opt_str(&params, "launchIdempotencyKey").is_none()
            {
                return Err(ManagerOpError::invalid("workItemCreate requires a matching workItemId, a leaf task and launchIdempotencyKey"));
            }
        }
        if continue_from.is_some()
            && self
                .ctx
                .store
                .work_item_campaign(work_item_id.as_deref().unwrap())
                .map_err(ManagerOpError::store)?
                .is_some()
        {
            return Err(ManagerOpError::invalid(
                "continueFrom requires a standalone work item",
            ));
        }
        let work_execution_generation_param = params
            .get("workExecutionGeneration")
            .or_else(|| params.get("work_execution_generation"))
            .and_then(Value::as_i64);
        let work_execution_generation = work_execution_generation_param.unwrap_or(1);
        if work_execution_generation < 1 {
            return Err(ManagerOpError::invalid(
                "workExecutionGeneration must be a positive integer",
            ));
        }
        // Work-plane executions use an item-and-attempt-derived task ID. The caller's
        // random ID is only a transport proposal. A derived ID that already names a
        // task row belongs to an earlier execution of the item (a retry of a lost reply
        // is adopted through the caller-scoped launch idempotency key instead), so the
        // generation steps forward until the derived ID is unused: every launch that
        // reaches here gets a fresh execution.
        let task_id = match (work_item_id.as_deref(), work_execution_generation_param) {
            (Some(item_id), Some(generation)) => {
                let mut generation = generation;
                loop {
                    let candidate = deterministic_work_execution_task_id(item_id, generation);
                    if self
                        .ctx
                        .store
                        .get_task(&candidate)
                        .map_err(|e| ManagerOpError::store(e.to_string()))?
                        .is_none()
                    {
                        break candidate;
                    }
                    generation += 1;
                }
            }
            _ => requested_task_id,
        };
        let provider_id = req_str(&params, "providerId")?;
        let parent_session_id = req_str(&params, "parentSessionId")?;
        let agent = req_str(&params, "agent")?;
        let workload = opt_str(&params, "workload").unwrap_or_else(|| agent.clone());
        if is_mason_worktree_eligible(&agent) || workload == BROCA_MASON_WORKLOAD {
            require_coding_worker_admission(&self.ctx.store, &parent_session_id)?;
        }
        let launch_idempotency_key = opt_str(&params, "launchIdempotencyKey")
            .or_else(|| opt_str(&params, "launch_idempotency_key"));
        if launch_idempotency_key
            .as_deref()
            .is_some_and(|key| key.is_empty() || key.len() > 256)
        {
            return Err(ManagerOpError::invalid(
                "launchIdempotencyKey must be non-empty and at most 256 bytes",
            ));
        }
        if let Ok(caller) = crate::head_directory::HeadDirectory::resolve_head(
            self.ctx.store.as_ref(),
            &parent_session_id,
        ) {
            let head = self
                .ctx
                .store
                .session_scope_for_agent(&caller.agent_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
            let bound_session = format!("{}:{parent_session_id}", caller.harness);
            let owner = crate::scope_owner::current_scope_owner();
            let syncing = match head {
                Some(head)
                    if head.removed_at.is_none()
                        && head.bound_session.as_deref() == Some(bound_session.as_str()) =>
                {
                    let pending = self
                        .ctx
                        .store
                        .pending_head_scope_registration(&head.scope_ref)
                        .map_err(|error| ManagerOpError::store(error.to_string()))?
                        .is_some();
                    pending
                        || owner.as_ref().is_some_and(|owner| {
                            owner.synced_view().borrow().scopes.get(&head.scope_ref)
                                != Some(&head.scope_epoch)
                        })
                }
                // Legacy connections without a scope owner have no publication
                // to await. Scoped connections must accept the new binding first.
                _ => owner.is_some(),
            };
            if syncing {
                crate::scope_owner::scope_set_changed();
                return Ok(
                    json!({"ok": false, "code": LAUNCH_SCOPE_SYNC_PENDING, "retryable": true,
                    "error": "the head scope is still syncing to the daemon; retry the launch after scope sync completes"}),
                );
            }
        }
        let directory = req_str(&params, "directory")?;
        if params.get("substrate").and_then(Value::as_str) == Some("pi") {
            return Err(ManagerOpError {
                code: "substrate_unsupported",
                message: "Pi worker hosts are retired; routing picks each worker's runner.".into(),
            });
        }
        if params.get("substrate").is_some() {
            return Err(ManagerOpError::invalid(
                "substrate is module-owned; launchers must pass a workload class",
            ));
        }
        let substrate = WorkerSubstrate::Broca;
        let requested_owner = substrate.owner_provider_id();
        let substrate_token = Some(substrate.as_db_str().to_string());
        let session_permission = params.get("sessionPermission").cloned();
        // Store model_json as PROPER JSON (v.to_string(), matching parent_model_json): NOT the
        // bare inner string (v.as_str()). The bare form (a) failed send_stall_nudge's
        // from_str::<Value> parse (a bare unquoted string is invalid JSON → the nudge dropped the
        // model), and (b) silently DROPPED an object-valued model ({providerID,modelID}) since
        // as_str() returns None for an object.
        if workload == BROCA_MASON_WORKLOAD {
            // Build admission futures off the launch frame. Otherwise their
            // stack slots are retained while the store and Git steps run.
            let prepare = heap_future(|| {
                self.prepare_mason_service_tier(
                    ports.as_ref(),
                    &mut params,
                    work_item_id.as_deref(),
                    &directory,
                )
            });
            pulse.supervise(prepare).await.map_err(cancelled)??;
        }
        if substrate == WorkerSubstrate::Broca {
            // The head's model list describes the head's providers. Every later
            // selection for a Broca worker (the queued re-route, a route switch
            // after a failed attempt) is judged on Broca's served routes and
            // ignores it, so it is not recorded.
            if let Some(routing) = params.get_mut("routing").and_then(Value::as_object_mut) {
                routing.remove("availableModels");
            }
        }
        let mut model_json = params
            .get("model")
            .filter(|v| !v.is_null())
            .map(|v| v.to_string());
        // The concurrency slot key: derive it from model_json via the SHARED resolver so it
        // is IDENTICAL to what every recovery path computes (opt_str("model") would yield "" for
        // an object-valued model → a cross-restart slot miscount). Absent → empty key (the builtin
        // default limit still applies).
        let mut model = model_key_from_json(model_json.as_deref());
        // Resolve the parent task from the durable ledger. A primary host session has no
        // manager row and therefore starts the child lineage at depth one; a managed parent
        // carries the depth and root that the module assigned when it was launched. Keeping
        // this read in the module prevents a caller from choosing a depth that bypasses policy.
        let parent_task = self
            .ctx
            .store
            .get_task_by_session(&parent_session_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?;
        // A worker inside a managed worktree spawns its children INTO that worktree.
        // The plugin's caller-directory hint is unreliable here: OpenCode's tool
        // registration is last-wins across instances, so the instance serving the
        // worker's tool call may be the project root's, and its directory-scoped
        // session lookup 404s on the worker's session and falls back to the project
        // root. A comment-review sidekick must likewise inherit the task's actual
        // worktree, never the parent repository's root.
        // diff instead of the mason's worktree. The task ledger knows the
        // worker's worktree; it wins whenever it is still on disk.
        let directory = {
            let parent_worktree = parent_task
                .as_ref()
                .and_then(|task| parse_worktree(task))
                .map(|worktree| worktree.path);
            let pinned = child_launch_directory(&directory, parent_worktree.as_deref(), |path| {
                std::path::Path::new(path).is_dir()
            });
            if pinned != directory {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] child launch directory pinned to the parent worktree: parent={parent_session_id} requested={directory} worktree={pinned}"
                );
            }
            pinned
        };
        let child_depth = parent_task
            .as_ref()
            .and_then(|task| task.spawn_depth)
            .unwrap_or(0)
            .saturating_add(1);
        let root_session_id = parent_task
            .as_ref()
            .and_then(|task| task.root_session_id.clone())
            .or_else(|| Some(parent_session_id.clone()));
        // Parent context for the completion/failure WAKE: the parent's agent + model +
        // tools, so notify_parent restores the parent turn's identity. Must be recorded at
        // launch (the wake reads them off the task row): without this a Failed/Completed wake
        // carries no agent and the notify_parent payload parser rejects it.
        let parent_agent = opt_str(&params, "parentAgent");
        // A mason inside a managed worktree launches with that instance's host id, but worktree
        // plugin instances do not register as providers. Route the child's create_session to a
        // live executor on the parent project (the launching session's root provider) so the
        // effect is not minted onto an owner that can never serve it.
        let owner_provider_id = self.resolve_launch_owner_provider(
            &requested_owner,
            &directory,
            parent_task.as_ref(),
            now_ms(),
        )?;
        // The PARENT session's provider, for wake routing when several hosts serve sessions.
        // Every effect that targets the parent (completion notify, ask wake, renudge,
        // undelivered-wake notice) is owned by this id, so it must name the host serving the
        // parent session, never the child's own substrate. Prefer the caller's value, then the
        // parent task's recorded parent host, then the parent task's own owner, then the
        // launching caller's host resolved exactly as an OpenCode child's owner is (never an
        // unregistered worktree instance id).
        if provider_id.starts_with("pi-plugin:") {
            return Err(ManagerOpError::invalid(
                "parent_owner_not_admissible: pi_plugin registration is not a live head",
            ));
        }
        let parent_provider_id = opt_str(&params, "parentProviderId")
            .or_else(|| {
                // A substrate id here names the host of the parent task's OWN parent, not a
                // host that can reach the parent task's session; skip it and fall through to
                // the parent task's owner, which does serve that session.
                parent_task
                    .as_ref()
                    .and_then(|task| task.parent_provider_id.clone())
                    .filter(|id| !id.is_empty() && is_substrate_owner(id).is_none())
            })
            .or_else(|| {
                parent_task
                    .as_ref()
                    .and_then(|task| task.owner_provider_id.clone())
                    .filter(|id| !id.is_empty())
            });
        // With no managed parent task the parent is a session served by the caller. The child's
        // owner is its synthetic substrate id, which no host claims, so resolve the caller's host.
        let parent_provider_id = match parent_provider_id {
            Some(parent) => Some(parent),
            None => Some(self.resolve_launch_owner_provider(
                &provider_id,
                &directory,
                parent_task.as_ref(),
                now_ms(),
            )?),
        };
        let parent_model_json = params
            .get("parentModel")
            .filter(|v| !v.is_null())
            .map(|v| v.to_string());
        let parent_tools_json = params
            .get("parentTools")
            .filter(|v| !v.is_null())
            .map(|v| v.to_string());
        let parent_message_id = opt_str(&params, "parentMessageId");
        let parent_tool_call_id = opt_str(&params, "parentToolCallID");
        // The OPAQUE initial-prompt body the plugin assembled (agent/model/variant/system/tools/
        // parts incl. worktree prefix). The module adds the workload marker used by substrate
        // recovery, then replays the body as the durable initial_prompt effect once the session binds.
        // Optional:
        // a launch with no prompt (a pure resume) carries none and the prompt step is a no-op.
        let mut initial_prompt_json =
            params
                .get("initialPrompt")
                .filter(|v| !v.is_null())
                .map(|value| {
                    let mut value = value.clone();
                    if let Some(object) = value.as_object_mut() {
                        object.insert("workload".to_string(), json!(workload));
                    }
                    value.to_string()
                });
        // The tool-facing display/metadata fields the record→BackgroundTask mapper renders
        // (background_list / background_output). Columns already exist on manager_task; persist them
        // so a post-cutover read shows the same description/prompt/output target the in-process
        // manager did. fallback_chain + routing feed router-reselect on a provider error.
        let description = opt_str(&params, "description");
        let mut prompt = opt_str(&params, "prompt");
        let mut brief_warnings = Vec::new();
        let fallback_chain_json = params
            .get("fallbackChain")
            .filter(|v| !v.is_null())
            .map(|v| v.to_string());
        let mut routing_json = params
            .get("routing")
            .filter(|v| !v.is_null())
            .map(|v| v.to_string());
        let system_content = opt_str(&params, "systemContent");
        let write_output_to_file = params
            .get("writeOutputToFile")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let output_file_path = opt_str(&params, "outputFilePath");

        let parent_worktree = parent_task.as_ref().and_then(parse_worktree);
        let target_root = match opt_str(&params, "targetRoot") {
            Some(root) => Some(root),
            // Nested launches must inherit their parent's binding; presenting an
            // inferred repository as an explicit target would violate that boundary.
            None if parent_worktree.is_some() => None,
            None => self.standalone_retry_root(work_item_id.as_deref())?,
        };
        if crate::worktree::is_mason_worktree_eligible(&agent)
            && parent_worktree
                .as_ref()
                .is_some_and(|w| !std::path::Path::new(&w.path).is_dir())
        {
            return Err(crate::task_lifecycle::launch_admission::manager_error(
                crate::task_lifecycle::launch_admission::refusal(
                    "root_identity_unverifiable",
                    &parent_worktree.as_ref().unwrap().path,
                    "parent worktree absent",
                    "unknown",
                ),
            ));
        }
        let admit = heap_future(|| {
            self.admit_launch_root(
                &directory,
                target_root.as_deref(),
                crate::worktree::is_mason_worktree_eligible(&agent),
                parent_worktree.as_ref(),
            )
        });
        let admission = pulse.supervise(admit).await.map_err(cancelled)??;

        let previous = match work_item_id.as_deref() {
            Some(item_id) => self
                .ctx
                .store
                .executions(item_id)
                .map_err(ManagerOpError::store)?
                .last()
                .map(|id| self.ctx.store.get_task(id).map_err(ManagerOpError::store))
                .transpose()?
                .flatten(),
            None => None,
        };
        super::deleted_texts::refuse_retry(previous.as_ref(), &params)?;
        let inherited_allow_paths = previous
            .as_ref()
            .filter(|_| params.get("allowPaths").is_none())
            .and_then(crate::work_allow_paths::recorded_list);
        let allow_paths_input = params.get("allowPaths").or(inherited_allow_paths.as_ref());
        let allow_paths =
            crate::work_allow_paths::normalize(allow_paths_input).map_err(|message| {
                ManagerOpError {
                    code: "invalid_allow_paths",
                    message,
                }
            })?;
        params["allowPaths"] = allow_paths.clone();
        let sibling_entries = crate::work_allow_paths::sibling_entries(&allow_paths);
        let grant_paths = crate::work_allow_paths::grant_list(&allow_paths);
        crate::work_allow_paths::validate_sibling_grants(&sibling_entries, &grant_paths).map_err(
            |message| ManagerOpError {
                code: "invalid_allow_paths",
                message,
            },
        )?;
        if !sibling_entries.is_empty() {
            let own_worktree = admission
                .as_ref()
                .map(|admission| std::path::PathBuf::from(&admission.source))
                .unwrap_or_else(|| {
                    std::path::PathBuf::from(
                        crate::worktree::repository_root(&directory)
                            .unwrap_or_else(|_| directory.clone()),
                    )
                });
            let validation_entries = sibling_entries.clone();
            crate::call_keepalive::blocking::run_until_cancel(sender.clone(), move || {
                crate::work_allow_paths::validate_sibling_checkouts(
                    &validation_entries,
                    &own_worktree,
                )
            })
            .await
            .map_err(|error| ManagerOpError {
                code: "invalid_allow_paths",
                message: error.to_string(),
            })?
            .map_err(|message| ManagerOpError {
                code: "invalid_allow_paths",
                message,
            })?;
        }
        if let Some(approvals) = allow_paths.as_array().filter(|paths| !paths.is_empty()) {
            // Sibling entries reach this check only after validation proves they name
            // separate repositories; entries without `sibling: true` must resolve outside
            // the bound repository.
            let source = admission
                .as_ref()
                .map(|admission| admission.source.clone())
                .unwrap_or_else(|| directory.clone());
            let approvals = Value::Array(approvals.clone());
            let refusal =
                crate::call_keepalive::blocking::run_until_cancel(sender.clone(), move || {
                    let repository_root = crate::work_allow_paths::bound_repository_root(
                        std::path::Path::new(&source),
                    )?;
                    crate::work_allow_paths::inside_bound_repository(&approvals, &repository_root)
                })
                .await
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
            if let Some(refusal) = refusal {
                return Err(ManagerOpError {
                    code: "allow_paths_inside_bound_repository",
                    message: format!(
                        "allow_paths[{}] path {} resolves inside the bound repository {}. Use attach for git-ignored files there, or the worktree's own copy for tracked files. A retry keeps the refused list unless it sends another one: send allow_paths without this path, or [] when nothing is left.",
                        refusal.index, refusal.path, refusal.repository_root.display(),
                    ),
                });
            }
        }
        if initial_prompt_json.is_some() || !allow_paths.as_array().unwrap().is_empty() {
            let mut body: Value = initial_prompt_json
                .as_deref()
                .map(serde_json::from_str)
                .transpose()
                .map_err(ManagerOpError::store)?
                .unwrap_or_else(|| json!({"parts":[]}));
            if body.is_object() {
                body["allowPaths"] = allow_paths.clone();
                initial_prompt_json = Some(body.to_string());
            } else if !allow_paths.as_array().unwrap().is_empty() {
                return Err(ManagerOpError::invalid(
                    "allow_paths requires an object initialPrompt",
                ));
            }
        }
        // The work-run addenda this execution's brief carries, recorded on the stored body
        // so a later retry that replaces this execution before it starts can carry them
        // forward and report which were kept. The initial-prompt payload strips the field.
        let retry_addenda: Vec<String> = params
            .get("retryAddenda")
            .and_then(Value::as_array)
            .map(|list| {
                list.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        if !retry_addenda.is_empty() {
            if let Some(raw) = initial_prompt_json.as_mut() {
                let mut body: Value = serde_json::from_str(raw).map_err(ManagerOpError::store)?;
                if body.is_object() {
                    body["retryAddenda"] = json!(retry_addenda);
                    *raw = body.to_string();
                }
            }
        }

        let attach = if let Some(list) = params.get("attach") {
            Some(list.clone())
        } else if let Some(item_id) = work_item_id.as_deref() {
            self.ctx
                .store
                .executions(item_id)
                .map_err(ManagerOpError::store)?
                .last()
                .map(|id| self.ctx.store.get_task(id).map_err(ManagerOpError::store))
                .transpose()?
                .flatten()
                .as_ref()
                .and_then(crate::task_lifecycle::work_attachments::recorded_list)
        } else {
            None
        };
        if let Some(list) = &attach {
            if !crate::worktree::is_mason_worktree_eligible(&agent) {
                return Err(ManagerOpError::invalid(
                    "attach requires an isolated mason worktree",
                ));
            }
            // Keep the list when a retry is deferred while saving the previous checkout.
            params["attach"] = list.clone();
        }

        // Resolve a previously recorded caller-scoped intent before doing more filesystem
        // work. Only a live task or a terminal task with a recorded delivery is adoptable:
        // an undelivered terminal attempt cannot advance the work and must launch fresh.
        let prior_terminal_attempt = if let Some(key) = launch_idempotency_key.as_deref() {
            if let Some(existing) = self
                .ctx
                .store
                .adopt_operator_launch(&parent_session_id, key)
                .map_err(ManagerOpError::from_launch_store)?
            {
                self.revalidate_adopted_launch(
                    &existing,
                    admission.as_ref(),
                    target_root.as_deref(),
                )
                .await?;
                let original_work_item_id = self
                    .ctx
                    .store
                    .work_item_for_execution(&existing.background_task_id)
                    .map_err(|error| ManagerOpError::store(error.to_string()))?;
                self.working_set.remember(&existing);
                return Ok(self.launch_reply_with_routing_wait(
                    adopted_launch_reply(&existing, &model, original_work_item_id.as_deref()),
                    &existing.background_task_id,
                ));
            }
            self.ctx
                .store
                .dead_operator_launch(&parent_session_id, key)
                .map_err(|error| ManagerOpError::store(error.to_string()))?
        } else {
            None
        };

        if !preserving_retry && is_mason_worktree_eligible(&agent) {
            if let Some(item) = work_item_id.as_deref().filter(|_| new_work_item.is_none()) {
                pulse
                    .supervise(self.wait_for_retry_checkout(
                        ports.as_ref(),
                        item,
                        continue_from.as_deref(),
                        opt_str(&params, "base").is_none(),
                    ))
                    .await
                    .map_err(cancelled)??;
            }
        }

        // One item runs at most one worker at a time. A retry while an execution of the
        // item is live (or its launch is being claimed) refuses by name; a never-started
        // execution waiting in the launch queue is taken out of the queue here and is
        // cancelled just before this retry records its own execution.
        let mut supersede_claim = match work_item_id.as_deref().filter(|_| new_work_item.is_none())
        {
            Some(item_id) => match self.claim_retry_supersede(item_id, &task_id)? {
                Ok(claim) => Some(claim),
                Err(refusal) => return Ok(refusal),
            },
            None => None,
        };
        let retry_queued_since = match work_item_id.as_deref().filter(|_| new_work_item.is_none()) {
            Some(item) => self
                .ctx
                .store
                .executions(item)
                .map_err(ManagerOpError::store)?
                .last()
                .map(|id| self.ctx.store.get_task(id))
                .transpose()
                .map_err(ManagerOpError::store)?
                .flatten()
                .filter(|task| task.started_at.is_none() && task.session_id.is_none())
                .and_then(|task| task.queued_at),
            None => None,
        };

        // Spawn-depth gate: refuse before any worktree, record, or host effect. The
        // structured result lets the delegate tool render the module's reason without guessing
        // whether a generic launch error was a policy refusal.
        {
            let max_depth = self.max_depth.load(std::sync::atomic::Ordering::Relaxed);
            if let Some(refusal) = spawn_depth_refusal(child_depth, max_depth) {
                return Ok(json!({
                    "ok": false,
                    "code": SpawnDepthRefusal::CODE,
                    "error": refusal.message(),
                    "childDepth": refusal.child_depth,
                    "maxDepth": refusal.max_depth,
                }));
            }
        }

        if !allow_paths.as_array().unwrap().is_empty()
            && (!substrate.is_llm_runner() || workload != BROCA_MASON_WORKLOAD)
        {
            return Ok(
                json!({"ok":false, "code":"allow_paths_plan_required", "error":"allow_paths requires a mason plan; no worker was dispatched"}),
            );
        }

        let mason_role = if mason_role.is_some() {
            mason_role
        } else if is_mason_worktree_eligible(&agent) || workload == BROCA_MASON_WORKLOAD {
            let admission = self.admit_mason_role(
                &parent_session_id,
                work_item_id.as_deref(),
                continue_from.as_deref(),
            );
            match pulse.supervise(admission).await.map_err(cancelled)?? {
                Ok(admission) => Some(admission),
                Err(error) => return Ok(super::mason_role::role_refusal(error)),
            }
        } else {
            None
        };

        if !allow_paths.as_array().is_none_or(Vec::is_empty) {
            let preflight = heap_future(|| {
                self.preflight_launch_allow_paths(
                    std::path::Path::new(&directory),
                    &parent_session_id,
                    &allow_paths,
                )
            });
            match pulse.supervise(preflight).await.map_err(cancelled)? {
                Ok(()) => {}
                Err(MasonPlanUnavailable::ParamRefused { message, detail }) => {
                    return Ok(
                        json!({"ok":false, "code":"plan_param_refused", "error":format!("plan_param_refused: {message}: {detail}"), "detail":detail}),
                    )
                }
                Err(MasonPlanUnavailable::HeadScopeUnavailable { cause }) => {
                    return Ok(
                        json!({"ok":false, "code":"allow_paths_requires_head_scope", "error":cause}),
                    )
                }
                Err(MasonPlanUnavailable::CatalogRole(error)) => {
                    return Ok(super::mason_role::role_refusal(error))
                }
                Err(MasonPlanUnavailable::CapabilityUnserved(unserved)) => {
                    return Ok(super::mason_role::role_refusal(unserved.wire_error()))
                }
                Err(
                    MasonPlanUnavailable::Transient { cause }
                    | MasonPlanUnavailable::Failed { cause }
                    | MasonPlanUnavailable::RunnerUnavailable { cause }
                    | MasonPlanUnavailable::ScopeSyncPending { cause },
                ) => return Ok(json!({"ok":false, "code":"plan_unavailable", "error":cause})),
            }
        }

        let mut launch_deadline = reply_deadline(ports.launch_reply_budget_ms());

        // For a mason-eligible task, synchronously decide only the uncommitted-entry listing and
        // deterministic worktree path/branch/base. The git/status calls are blocking, so they run on
        // Tokio's blocking pool, and the launch reply budget starts before this point: slow git can
        // reduce (or exhaust) the start window, but it no longer burns the caller's 10s deadline
        // invisibly on an async worker thread.
        let mut worktree_json: Option<String> = None;
        let mut retry_continuity_notice: Option<String> = None;
        let mut retry_decision: Option<Value> = None;
        let mut execution_directory = directory.clone();
        let mut uncommitted_parent_entries: Vec<String> = Vec::new();
        let mut upstream_base_notice: Option<String> = None;
        let mut hydration_notice: Option<String> = None;
        let mut retry_internal_doc_notice = None;
        let mut include_selection_notice = None;
        if crate::worktree::is_mason_worktree_eligible(&agent) {
            let cfg = self
                .ctx
                .worktrees
                .lock()
                .expect("worktrees poisoned")
                .clone();
            let desc = opt_str(&params, "description").unwrap_or_else(|| "task".to_string());
            let container = if let Some(a) = admission.as_ref().filter(|a| a.gated) {
                let binding = a.binding.as_ref().expect("gated admission has binding");
                let container = crate::task_lifecycle::launch_admission::prepare_binding_container(
                    &cfg, binding,
                )
                .map_err(crate::task_lifecycle::launch_admission::manager_error)?;
                let consumer = self.ctx.projects_consumer.load();
                tokio::time::timeout(
                    Duration::from_secs(3),
                    consumer.attach_derived_parent(binding, &container.to_string_lossy()),
                )
                .await
                .map_err(|_| {
                    crate::task_lifecycle::launch_admission::manager_error(
                        crate::task_lifecycle::launch_admission::refusal(
                            "project_identity_unavailable",
                            &binding.root,
                            "attachment unavailable",
                            "approved",
                        ),
                    )
                })?
                .map_err(|e| {
                    crate::task_lifecycle::launch_admission::manager_error(
                        crate::task_lifecycle::launch_admission::refusal(
                            e.code(),
                            &binding.root,
                            &format!("attachment refused: {e:?}"),
                            "approved",
                        ),
                    )
                })?;
                let source = a.source.clone();
                let binding = binding.clone();
                crate::call_keepalive::blocking::run_until_cancel(sender.clone(), move || {
                    crate::task_lifecycle::launch_admission::verify_git_identity(&source, &binding)
                })
                .await
                .map_err(|e| ManagerOpError::store(e.to_string()))?
                .map_err(crate::task_lifecycle::launch_admission::manager_error)?;
                Some(container)
            } else {
                None
            };
            let source = admission
                .as_ref()
                .map(|a| a.source.clone())
                .unwrap_or_else(|| directory.clone());
            if !preserving_retry {
                if let Some(previous) = self.standalone_retry_previous_for(
                    ports.as_ref(),
                    work_item_id.as_deref(),
                    continue_from.as_deref(),
                    opt_str(&params, "base").is_none(),
                )? {
                    // Refuse an explicit base the continuation would ignore before queueing,
                    // so the caller sees the refusal and nothing is preserved or launched.
                    if let (Some(base), Some(item)) =
                        (opt_str(&params, "base"), work_item_id.as_deref())
                    {
                        if let Some(task) = self
                            .ctx
                            .store
                            .get_task(&previous)
                            .map_err(ManagerOpError::store)?
                        {
                            if self.standalone_retry_policy(item, &task, false)?.carry {
                                self.refuse_base_over_delivery_commits(&task, &base).await?;
                            }
                        }
                    }
                    params["backgroundTaskId"] = json!(task_id);
                    params["parentProviderId"] = json!(parent_provider_id);
                    return self
                        .queue_standalone_retry_with_role(
                            ports.clone(),
                            params,
                            previous,
                            remaining_reply_budget(launch_deadline),
                            mason_role,
                        )
                        .await;
                }
            }
            // After the caller's reply expires, this detached continuation
            // still snapshots the previous attempt's edits. Its Git commands
            // remain bounded by RetryPreservationControl's independent deadline.
            if preserving_retry {
                if let Some(expected) = opt_str(&params, "retryPreviousAttempt") {
                    let latest = self
                        .ctx
                        .store
                        .executions(work_item_id.as_deref().unwrap_or_default())
                        .map_err(ManagerOpError::store)?
                        .last()
                        .cloned();
                    if latest.as_deref() != Some(&expected) {
                        return Err(ManagerOpError::invalid(format!("retry_previous_attempt_changed: expected {expected}, latest {latest:?}; no retry was launched")));
                    }
                }
            }
            let mut retry = self
                .standalone_retry_base_for(
                    ports.as_ref(),
                    work_item_id.as_deref(),
                    &source,
                    continue_from.as_deref(),
                    opt_str(&params, "base").is_none(),
                )
                .await?;
            if preserving_retry && retry.as_ref().is_none_or(|retry| !retry.policy.preserve) {
                return Err(ManagerOpError::invalid("retry_preservation_failed: previous attempt is no longer continuable; no retry was launched"));
            }
            // An explicit base on a retry that would continue the previous attempt: with no
            // commits of its own past its dispatch base there is no delivery to continue, so
            // the retry starts fresh from the requested base; with commits it refuses.
            if let (Some(base), Some(retry)) = (
                opt_str(&params, "base"),
                retry.as_mut().filter(|retry| retry.carried_tip().is_some()),
            ) {
                let previous = self
                    .ctx
                    .store
                    .get_task(&retry.policy.previous)
                    .map_err(ManagerOpError::store)?
                    .ok_or_else(|| {
                        ManagerOpError::store(format!(
                            "previous execution {} is missing",
                            retry.policy.previous
                        ))
                    })?;
                self.refuse_base_over_delivery_commits(&previous, &base)
                    .await?;
                retry.start_fresh_from_requested_base();
            }
            // Without a named execution or base: a preserved tip whose commits change no files
            // since the previous attempt's starting commit has nothing to continue. Continuing
            // it would only stack the next attempt's work on empty commits (for example an
            // empty preservation commit an older core made when only cache directories were
            // dirty), so start fresh from the previous attempt's starting commit.
            if let Some(retry) = retry.as_mut().filter(|retry| {
                continue_from.is_none()
                    && retry.tip_changes_no_files
                    && retry.carried_tip().is_some()
            }) {
                retry.start_fresh_from_dispatch_base();
            }
            if preserving_retry {
                // A preserving retry runs as a detached continuation of the retry queue, and
                // preservation above can legitimately take longer than the whole launch reply
                // budget (it is bounded only by RetryPreservationControl's own deadline). A
                // deadline taken before preservation would leave planning and start with no
                // time at all, so every such retry would fail with worktree_plan_timeout however
                // fast Git is. Give the replacement launch a full launch budget of its own,
                // measured from now. A fresh launch keeps the single deadline taken above.
                launch_deadline = reply_deadline(ports.launch_reply_budget_ms());
            }
            let base_ref = retry
                .as_ref()
                .and_then(|retry| retry.carried_tip().cloned())
                .or_else(|| opt_str(&params, "base"))
                .or_else(|| retry.as_ref().and_then(|retry| retry.fresh_base.clone()));
            let plan = plan_task_worktree_on_blocking_pool(
                cfg,
                task_id.clone(),
                desc,
                source,
                base_ref,
                // Older plugin bundles still send `worktreeContextTemplate`; core builds the
                // worktree context itself and ignores that parameter.
            );
            #[cfg(any(test, feature = "test-support"))]
            let plan = {
                let delay = Duration::from_millis(
                    self.worktree_plan_delay_ms
                        .load(std::sync::atomic::Ordering::Relaxed),
                );
                async move {
                    if crate::test_mode::active() {
                        tokio::time::sleep(delay).await;
                    }
                    plan.await
                }
            };
            match tokio::time::timeout(remaining_reply_budget(launch_deadline), plan).await {
                Ok(Ok((mut wt, base_notice))) => {
                    upstream_base_notice = base_notice;
                    retry_continuity_notice = retry
                        .as_ref()
                        .filter(|retry| retry.policy.preserve)
                        .map(|retry| retry.notice(&wt.base_sha))
                        .or_else(|| opt_str(&params, "retryContinuityNotice"));
                    if let Some(retry) =
                        retry.as_ref().filter(|retry| retry.carried_tip().is_some())
                    {
                        wt.checkout_sha = Some(wt.base_sha.clone());
                        wt.base_sha = retry
                            .dispatch_base
                            .clone()
                            .expect("a carried tip has a recorded dispatch base");
                    }
                    // Campaign retries can use the preserved tip as their review anchor too.
                    // Older launch payloads only recorded a continuity notice; do not trust
                    // their checkout unless the payload explicitly says it starts fresh.
                    if params["retryPreservedCheckout"]
                        .as_bool()
                        .unwrap_or_else(|| opt_str(&params, "retryContinuityNotice").is_some())
                    {
                        wt.checkout_sha = Some(wt.checkout_sha().to_string());
                    }
                    if let Some(base) = opt_str(&params, "retryDispatchBase") {
                        let repo = wt.repo_root.clone();
                        let tip = wt.checkout_sha().to_string();
                        let recorded = base.clone();
                        let valid = crate::call_keepalive::blocking::run_until_cancel(
                            sender.clone(),
                            move || crate::worktree::is_ancestor(&repo, &recorded, &tip),
                        )
                        .await
                        .map_err(|error| ManagerOpError::store(error.to_string()))?
                        .map_err(|error| ManagerOpError::invalid(error.message))?;
                        if !valid {
                            return Err(ManagerOpError::invalid(
                                "retry dispatch base is not an ancestor of the carried tip",
                            ));
                        }
                        wt.checkout_sha = Some(wt.checkout_sha().to_string());
                        wt.base_sha = base;
                    }
                    retry_decision = retry.as_ref().map(|retry| retry.decision(&wt.base_sha));
                    if let Some(decision) = &retry_decision {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] standalone retry launch {task_id}: {decision}");
                    }
                    if let Some(container) = &container {
                        wt.path = container.join(&task_id).to_string_lossy().into_owned();
                    }
                    let root = std::path::PathBuf::from(&wt.repo_root);
                    let base = wt.base_sha.clone();
                    let mut brief = prompt.clone().unwrap_or_default();
                    if let Some(body) = initial_prompt_json
                        .as_deref()
                        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    {
                        if let Some(parts) = body.get("parts").and_then(Value::as_array) {
                            for part in parts {
                                if let Some(text) = part.get("text").and_then(Value::as_str) {
                                    brief.push('\n');
                                    brief.push_str(text);
                                }
                            }
                        }
                    }
                    let validation_root = root.clone();
                    let validation = crate::call_keepalive::blocking::run_until_cancel(
                        sender.clone(),
                        move || {
                            crate::task_lifecycle::brief_validation::validate(
                                &validation_root,
                                &base,
                                &brief,
                            )
                        },
                    )
                    .await
                    .map_err(|e| ManagerOpError::store(e.to_string()))?;
                    // The launch reply counts the attached files and the files the brief names
                    // (not the standing project configuration and rules every checkout gets),
                    // each once, and names the brief's inputs that will not reach the worker:
                    // files inside a named directory left out by the internal-document size
                    // launch caps or because they are links, nested
                    // repositories or build output. Capture the brief before warnings and the
                    // attached-files line are appended. The count describes accepted inputs;
                    // checkout creation and copying happen in the start path.
                    let (notice_prompt, notice_body) =
                        (prompt.clone(), initial_prompt_json.clone());
                    let mut attached_files: Vec<(String, u64)> = Vec::new();
                    let mut attachment_skips = Vec::new();
                    let missing = match validation {
                        Ok(paths) => paths,
                        Err(refusal) => return Ok(refusal.value()),
                    };
                    let warning = crate::task_lifecycle::brief_validation::warning(&missing);
                    brief_warnings = missing;
                    if !warning.is_empty() {
                        prompt.get_or_insert_with(String::new).push_str(&warning);
                        if let Some(raw) = initial_prompt_json.as_mut() {
                            let mut body: Value = serde_json::from_str(raw)
                                .map_err(|e| ManagerOpError::invalid(e.to_string()))?;
                            if let Some(parts) = body.get_mut("parts").and_then(Value::as_array_mut)
                            {
                                parts.push(json!({"type": "text", "text": warning}));
                            }
                            *raw = body.to_string();
                        }
                    }
                    execution_directory = wt.path.clone();
                    uncommitted_parent_entries = wt.uncommitted_parent_entries.clone();
                    if let Some(admitted) = &admission {
                        if std::fs::canonicalize(&wt.repo_root).ok()
                            != std::fs::canonicalize(&admitted.source).ok()
                        {
                            return Err(crate::task_lifecycle::launch_admission::manager_error(
                                crate::task_lifecycle::launch_admission::refusal(
                                    "root_replaced",
                                    &admitted.source,
                                    "Git top-level differs",
                                    "unknown",
                                ),
                            ));
                        }
                        wt.project_id_hint = Some(admitted.project_id.clone());
                        wt.execution_binding = admitted.binding.clone();
                        if let Some(binding) = &admitted.binding {
                            // The new worktree starts at the parent's commit. The parent directory
                            // may be removed first, so record the registered repository for later Git operations.
                            wt.repo_root = binding.root.clone();
                        }
                    }
                    let notice_root = wt.repo_root.clone();
                    let notice_commit = wt.checkout_sha.as_ref().unwrap_or(&wt.base_sha).clone();
                    let continued_docs = if let (Some(execution), Some(item_id)) = (
                        continue_from
                            .as_deref()
                            .filter(|_| initial_prompt_json.is_some() || attach.is_some()),
                        work_item_id.as_deref(),
                    ) {
                        let store = Arc::clone(&self.ctx.store);
                        let previous = store.get_task(execution).map_err(ManagerOpError::store)?;
                        let item_id = item_id.to_owned();
                        crate::call_keepalive::blocking::run_until_cancel(
                            sender.clone(),
                            move || {
                                let Some((previous, checkout)) = previous.and_then(|previous| {
                                    let checkout = parse_worktree(&previous)
                                        .filter(|wt| !wt.pending_create)?;
                                    Some((previous, checkout))
                                }) else {
                                    return Ok(Default::default());
                                };
                                crate::worktree_runtime::service_items::load_retry_internal_docs(
                                    &store,
                                    &item_id,
                                    &previous,
                                    &checkout,
                                    now_ms(),
                                )?
                                .as_deref()
                                .map(crate::internal_docs::launch_doc_fingerprints)
                                .transpose()
                                .map(Option::unwrap_or_default)
                            },
                        )
                        .await
                        .map_err(ManagerOpError::store)?
                        .map_err(ManagerOpError::store)?
                    } else {
                        Default::default()
                    };
                    let continued_docs = Arc::new(continued_docs);
                    if let Some(list) = attach.as_ref() {
                        use crate::task_lifecycle::work_attachments;
                        // Read from the bound repository and check the destination's Git rules before recording a launch.
                        let mut publication_deadline = None;
                        let (attachments, skipped) = loop {
                            let (list, planned) = (list.clone(), wt.clone());
                            let (brief_prompt, brief_body) =
                                (notice_prompt.clone(), notice_body.clone());
                            let carried = Arc::clone(&continued_docs);
                            let (result, waiting) =
                                crate::call_keepalive::blocking::run_until_cancel(
                                    sender.clone(),
                                    move || {
                                        let mut waiting = None;
                                        let result = work_attachments::preflight(
                                            &planned,
                                            &list,
                                            brief_body.as_deref(),
                                            brief_prompt.as_deref(),
                                            &carried,
                                            &mut waiting,
                                        );
                                        (result, waiting)
                                    },
                                )
                                .await
                                .map_err(ManagerOpError::store)?;
                            let (error, mut waiting) = match (result, waiting) {
                                (Ok(files), _) => break files,
                                (Err(error), None) => return Err(error),
                                (Err(error), Some(waiting)) => (error, waiting),
                            };
                            let started = tokio::time::Instant::now();
                            let deadline = *publication_deadline
                                .get_or_insert(started + TRANSIENT_LAUNCH_WAIT);
                            if pulse
                                .supervise(tokio::time::timeout_at(deadline, waiting.changed()))
                                .await
                                .map_err(cancelled)?
                                .is_err()
                            {
                                return Err(error);
                            }
                            launch_deadline += started.elapsed();
                        };
                        attached_files = work_attachments::accepted_files(&attachments);
                        attachment_skips = skipped;
                        let line = work_attachments::brief_line(&attachments);
                        let mut body: Value =
                            serde_json::from_str(&crate::worktree::record_hydration_inputs(
                                &wt.repo_root,
                                initial_prompt_json.as_deref().unwrap_or(r#"{"parts":[]}"#),
                                notice_prompt.as_deref(),
                            ))
                            .map_err(ManagerOpError::store)?;
                        body["workAttachments"] = work_attachments::paths(&attachments);
                        body[crate::worktree::HYDRATION_ATTACHED_INPUTS] = json!(attached_files
                            .iter()
                            .map(|(path, _)| path)
                            .collect::<Vec<_>>());
                        body[crate::worktree::HYDRATION_ATTACHED_BYTES] =
                            json!(attached_files.iter().map(|(_, size)| size).sum::<u64>());
                        if !line.is_empty() {
                            prompt.get_or_insert_with(String::new).push_str(&line);
                            if let Some(parts) = body.get_mut("parts").and_then(Value::as_array_mut)
                            {
                                parts.push(json!({"type":"text", "text":line}));
                            }
                        }
                        initial_prompt_json = Some(body.to_string());
                    }
                    (
                        hydration_notice,
                        include_selection_notice,
                        retry_internal_doc_notice,
                    ) = crate::call_keepalive::blocking::run_until_cancel(
                        sender.clone(),
                        move || {
                            (
                                crate::worktree::launch_hydration_notice_with_skips(
                                    &notice_root,
                                    &notice_commit,
                                    notice_body.as_deref(),
                                    notice_prompt.as_deref(),
                                    &attached_files,
                                    attachment_skips,
                                    &continued_docs,
                                    &allow_paths,
                                ),
                                crate::worktree::worktree_include::selection_notice(&notice_root),
                                crate::worktree::continued_doc_notice(
                                    &notice_root,
                                    notice_body.as_deref(),
                                    notice_prompt.as_deref(),
                                    &continued_docs,
                                ),
                            )
                        },
                    )
                    .await
                    .map_err(|e| ManagerOpError::store(e.to_string()))?;
                    let mut record = serde_json::to_value(&wt)
                        .map_err(|e| ManagerOpError::store(e.to_string()))?;
                    if let Some(admitted) = &admission {
                        record["projectId"] = json!(admitted.project_id);
                        record["projectIdProvisional"] = json!(false);
                        record["projectIdProvisionalSince"] = Value::Null;
                    }
                    worktree_json = Some(record.to_string());
                }
                Ok(Err(e)) => return Err(ManagerOpError::invalid(format!("worktree plan: {e}"))),
                Err(_) => {
                    return Ok(json!({
                        "ok": false,
                        "code": "worktree_plan_timeout",
                        "error": "Could not plan the mason worktree before the launch reply budget expired; retry after git status is responsive.",
                    }));
                }
            }
        }

        // Replace the never-started executions claimed above: cancel each one now, after
        // every launch check passed and before this execution is recorded. A cancel that
        // does not land refuses the retry; the claim then returns every execution it did
        // not cancel to the queue, so the item never ends up with two executions that can
        // both start and never gets an already-cancelled execution requeued.
        if let Some(claim) = supersede_claim
            .as_mut()
            .filter(|claim| !claim.claimed.is_empty())
        {
            let mut superseded = Vec::new();
            for (id, _, previous) in &claim.claimed {
                let reply = self.cancel_op_with_reply_budget(ports.clone(), json!({
                    "backgroundTaskId": id,
                    "reason": format!("{SUPERSEDED_BY_RETRY}: replaced before it started by {task_id}, a work run retry of {}", work_item_id.as_deref().unwrap_or_default()),
                }), CANCEL_REPLY_BUDGET_MS).await?;
                if reply["ok"] != true || reply["transition"] != "cancelled" {
                    let earlier = if claim.cancelled.is_empty() {
                        String::new()
                    } else {
                        let mut ids: Vec<&str> =
                            claim.cancelled.iter().map(String::as_str).collect();
                        ids.sort_unstable();
                        format!(
                            "; already cancelled before this failure: {}",
                            ids.join(", ")
                        )
                    };
                    return Ok(json!({"ok": false, "code": "retry_supersede_failed",
                        "error": format!("retry_supersede_failed: the never-started execution {id} could not be cancelled ({reply}); it stays queued and no new execution was launched{earlier}")}));
                }
                claim.cancelled.insert(id.clone());
                superseded.push(superseded_pending_report(previous, &retry_addenda));
            }
            retry_decision.get_or_insert_with(|| json!({}))["supersededPending"] =
                json!(superseded);
        }

        // 1. Record the task as Pending (idempotent guard: a duplicate launch of an
        //    existing task is rejected by the store's PK, surfaced as invalid_request).
        let now = now_ms();
        // Prefer the parent task's project directory so later rehoming can find a live
        // provider. A worktree-bound mason otherwise records the worktree path, which has
        // no registered provider after managed-worktree instances skip registration.
        let recorded_parent_directory = parent_task
            .as_ref()
            .and_then(|task| task.parent_directory.clone())
            .filter(|directory| !directory.is_empty())
            .unwrap_or_else(|| directory.clone());
        if let Some(worktree) = worktree_json.as_deref() {
            if let Ok(worktree) = serde_json::from_str::<crate::worktree::TaskWorktree>(worktree) {
                if let Some(body) = initial_prompt_json.as_deref() {
                    let recorded = crate::worktree::record_hydration_inputs(
                        &worktree.repo_root,
                        body,
                        prompt.as_deref(),
                    );
                    initial_prompt_json = Some(
                        if let Ok(mut value) = serde_json::from_str::<Value>(&recorded) {
                            if let Some(body) = value.as_object_mut() {
                                use crate::worktree_runtime::service_items::CONTINUED_DOC_SOURCE;
                                body.remove(crate::worktree::HYDRATION_CARRIED_INPUTS);
                                if let Some(execution) = &continue_from {
                                    body.insert(CONTINUED_DOC_SOURCE.into(), json!(execution));
                                } else {
                                    body.remove(CONTINUED_DOC_SOURCE);
                                }
                            }
                            value.to_string()
                        } else {
                            recorded
                        },
                    );
                }
            }
        }
        let record = RecordTaskInput {
            background_task_id: task_id.clone(),
            scope_workdir: Some(
                worktree_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .and_then(|meta| meta["path"].as_str().map(str::to_owned))
                    .unwrap_or_else(|| directory.clone()),
            ),
            parent_session_id: Some(parent_session_id.clone()),
            parent_directory: Some(recorded_parent_directory),
            agent: Some(agent.clone()),
            description: description.clone(),
            prompt: prompt.clone(),
            status_snapshot: "pending".to_string(),
            task_state: Some("pending".to_string()),
            owner_provider_id: Some(owner_provider_id.clone()),
            parent_provider_id,
            substrate: substrate_token,
            root_session_id: root_session_id.clone(),
            model_json: model_json.clone(),
            fallback_chain_json: fallback_chain_json.clone(),
            system_content: system_content.clone(),
            routing_json: routing_json.clone(),
            write_output_to_file,
            output_file_path: output_file_path.clone(),
            spawn_depth: Some(child_depth),
            session_permission_json: session_permission.as_ref().map(|v| v.to_string()),
            worktree_json: worktree_json.clone(),
            // Persist project identity on the launch row so it survives a restart
            // or the launching host unregistering while the mason is queued.
            concurrency_group: crate::worktree::is_mason_worktree_eligible(&agent).then(|| {
                admission
                    .as_ref()
                    .map(|admitted| admitted.project_id.clone())
                    .unwrap_or_else(|| directory.clone())
            }),
            // A never-started retry keeps its place even if the previous execution failed.
            // Fresh arrivals still get a strict order when they share a millisecond.
            queued_at: Some(retry_queued_since.unwrap_or_else(|| self.next_queue_arrival(now))),
            parent_agent: parent_agent.clone(),
            parent_model_json: parent_model_json.clone(),
            parent_tools_json: parent_tools_json.clone(),
            parent_message_id: parent_message_id.clone(),
            parent_tool_call_id: parent_tool_call_id.clone(),
            initial_prompt_json: initial_prompt_json.clone(),
            worker_role: mason_role.as_ref().map(|role| role.choice.clone()),
            ..Default::default()
        };
        let record_error =
            |operation, error: prefrontal_core::manager::store::ManagerStoreError| {
                if let Some(refusal) = ManagerOpError::accepted_before_exchange(&error) {
                    refusal
                } else if prefrontal_core_store::CoreStoreError::is_move_frozen_message(&error.0) {
                    ManagerOpError::delegated_launch_frozen()
                } else {
                    ManagerOpError::invalid(format!("{operation}: {error}"))
                }
            };
        let (mut created, adopted) = if let Some(key) = launch_idempotency_key.as_deref() {
            match self.ctx.store.record_task_with_operator_launch_item(
                &record,
                work_item_id.as_deref(),
                new_work_item.as_ref(),
                key,
                now,
            ) {
                Ok(pair) => pair,
                Err(error) if error.is_parent_terminal() => {
                    return Ok(parent_terminal_launch_reply(&parent_session_id));
                }
                Err(e) => return Err(record_error("record operator launch", e)),
            }
        } else if let Some(item_id) = work_item_id.as_deref() {
            match self
                .ctx
                .store
                .record_task_with_work_item_execution(&record, item_id, now)
            {
                Ok(pair) => pair,
                Err(error) if error.is_parent_terminal() => {
                    return Ok(parent_terminal_launch_reply(&parent_session_id));
                }
                Err(e) if e.to_string().contains("adoption_root_mismatch") => {
                    return Err(crate::task_lifecycle::launch_admission::manager_error(
                        crate::task_lifecycle::launch_admission::refusal(
                            "adoption_root_mismatch",
                            admission
                                .as_ref()
                                .map(|a| a.source.as_str())
                                .unwrap_or(&directory),
                            "concurrent execution has a different binding",
                            "unknown",
                        ),
                    ));
                }
                Err(e) => return Err(record_error("record task and execution", e)),
            }
        } else {
            match self.ctx.store.record_task(&record, now) {
                Ok(created) => (created, false),
                Err(error) if error.is_parent_terminal() => {
                    return Ok(parent_terminal_launch_reply(&parent_session_id));
                }
                Err(e) => return Err(record_error("record task", e)),
            }
        };
        self.working_set.remember(&created);
        // The task row and its worker scope were written together; sync it now.
        crate::scope_owner::scope_set_changed();
        // Recording this execution retired any earlier execution of the item that was
        // parked rather than ended; stop those workers now.
        if !adopted && new_work_item.is_none() {
            if let Some(item_id) = work_item_id.as_deref() {
                self.run_replaced_execution_retirement(
                    OwnedWorkCx {
                        ports: ports.clone(),
                    },
                    Some(item_id),
                )
                .await;
            }
        }
        // A retry that names a new fence replaces the stored one so the next
        // id-only retry inherits it; an id-only retry resends the stored fence
        // unchanged. Campaign slices keep their minted fence (their dispatch
        // owns it), so only standalone leaves are re-fenced here.
        if new_work_item.is_none() {
            if let (Some(item_id), Some(fence)) = (work_item_id.as_deref(), launch_fence.as_ref()) {
                if self
                    .ctx
                    .store
                    .work_item_campaign(item_id)
                    .map_err(ManagerOpError::store)?
                    .is_none()
                {
                    self.ctx
                        .store
                        .set_standalone_file_fence(item_id, fence)
                        .map_err(ManagerOpError::store)?;
                }
            }
        }
        if adopted {
            self.revalidate_adopted_launch(&created, admission.as_ref(), target_root.as_deref())
                .await?;
            let original_work_item_id = self
                .ctx
                .store
                .work_item_for_execution(&created.background_task_id)
                .map_err(|error| ManagerOpError::store(error.to_string()))?;
            return Ok(self.launch_reply_with_routing_wait(
                adopted_launch_reply(
                    &created,
                    &model_key_from_json(created.model_json.as_deref()),
                    original_work_item_id.as_deref(),
                ),
                &created.background_task_id,
            ));
        }

        // Selection spends this worker's identity, not the launching head's.
        // Its durable row/scope must exist before the first routing request.
        let select_route = heap_future(|| async {
            if self.ctx.route_cooldown_recorder.requires_scope() {
                crate::scope_owner::synced_task_scope(&self.ctx.store, &task_id).await
                    .map_err(|error| ManagerOpError {
                        code: LAUNCH_SCOPE_SYNC_PENDING,
                        message: format!("Core couldn't register or sync this worker's scope before choosing its model ({error}). Nothing was launched, and the launch can be retried."),
                    })?;
            }
            let policy_refusals = self
                .apply_policy_refusal_retry_routing(
                    &mut params,
                    work_item_id.as_deref(),
                    &task_id,
                    &workload,
                    substrate,
                )
                .await?;
            self.exclude_model_refusal_route_on_retry(
                &mut params,
                work_item_id.as_deref(),
                &task_id,
            )?;
            self.inherit_worker_spend_restriction(&mut params, work_item_id.as_deref(), &task_id);
            self.complete_mason_launch_pin(
                &mut params,
                &workload,
                substrate,
                &task_id,
                work_item_id.as_deref(),
                &parent_session_id,
            )
            .await?;
            self.route_unpinned_broca_mason(
                ports.as_ref(),
                &mut params,
                &workload,
                substrate,
                &task_id,
                work_item_id.as_deref(),
                &parent_session_id,
                &policy_refusals,
            )
            .await?;
            self.complete_frozen_launch_decision(
                &mut params,
                &workload,
                substrate,
                &task_id,
                work_item_id.as_deref(),
                &parent_session_id,
            )
            .await?;
            Ok::<(), ManagerOpError>(())
        });
        let selected = pulse.supervise(select_route).await.map_err(cancelled)?;
        if let Err(error) = selected {
            let evidence = params
                .get("_routing_launch_error")
                .and_then(Value::as_str)
                .unwrap_or(&error.message);
            let is_runner_mason = workload == BROCA_MASON_WORKLOAD && substrate.is_llm_runner();
            let probe_at = now_ms();
            if let Some(wait) = worker_spend_fallback_wait(&params, probe_at, 0)
                .or_else(|| {
                    crate::routing_wait::RoutingWait::routing_outage(
                        evidence,
                        probe_at,
                        i64::MAX,
                        0,
                    )
                })
                .or_else(|| {
                    crate::routing_wait::mason_selection_wait(evidence, probe_at, 0).filter(
                        |wait| {
                            is_runner_mason || wait.reason == crate::routing_wait::CONCURRENCY_FULL
                        },
                    )
                })
                .or_else(|| {
                    if !is_runner_mason {
                        return None;
                    }
                    params["_quotaMoveRetryAt"].as_i64().and_then(|retry| {
                        crate::routing_wait::mason_account_wait(
                            "account_pool_exhausted",
                            Some(&json!({"reset_at_ms":retry})),
                            now_ms(),
                            0,
                        )
                    })
                })
            {
                let wait = wait.retry_at_next_recheck(now_ms());
                // Answer `waiting` only once the hold is stored: queue recovery
                // reads it back after a restart and re-selects at its retry time.
                // A hold that cannot be stored fails the launch as before.
                if self.persist_launch_hold(
                    &task_id,
                    Some(json!({"wait":wait,"params":params,"since":now,"failures":0})),
                    now_ms(),
                ) {
                    self.ctx
                        .store
                        .retain_operator_launch_model_pin(&task_id)
                        .map_err(ManagerOpError::store)?;
                    let task = self
                        .ctx
                        .store
                        .get_task(&task_id)
                        .map_err(ManagerOpError::store)?
                        .unwrap_or(created);
                    self.queued
                        .lock()
                        .expect("queued poisoned")
                        .insert(task_id.clone(), QueuedTask::from_record(&task, now));
                    let note = launch_readiness_note(&wait.reason).unwrap_or_else(|| match wait.reason.as_str() {
                        crate::routing_wait::ROUTING_OUTAGE => "Routing is unreachable, probably restarting. The work is held and starts on its own when routing answers (retryAt); you don't need to launch it again. If routing stays unreachable for 15 minutes, the launch fails.",
                        crate::routing_wait::CONCURRENCY_FULL => "Every account that could run this worker is already running as many workers as its limit allows. The work is held and starts on its own when routing frees a slot (retryAt); you don't need to launch it again.",
                        _ => "No account can take this worker yet. It waits and starts on its own when one is free; you don't need to launch it again.",
                    });
                    let mut reply = json!({"ok":true,"backgroundTaskId":task_id,"state":"waiting","reason":wait.reason,"retryAt":wait.retry_at,"note":note});
                    if let Some(notice) = &retry_internal_doc_notice {
                        reply["retryInternalDocNotice"] = json!(notice);
                    }
                    if mason_role.as_ref().is_some_and(|role| role.reselected) {
                        super::mason_role::attach_reselection_notice(&mut reply);
                    }
                    return Ok(reply);
                }
            }
            self.fail_unbound_task(ports.as_ref(), &task_id, "routing_launch_refused", evidence)
                .await;
            self.ctx
                .store
                .finalize_unlaunched(&task_id, "routing_launch_refused", now_ms())
                .map_err(ManagerOpError::store)?;
            crate::scope_owner::scope_set_changed();
            return Err(error);
        }
        self.ctx
            .store
            .retain_operator_launch_model_pin(&task_id)
            .map_err(ManagerOpError::store)?;
        model_json = params
            .get("model")
            .filter(|model| !model.is_null())
            .map(Value::to_string);
        routing_json = params
            .get("routing")
            .filter(|routing| !routing.is_null())
            .map(Value::to_string);
        if crate::routing_cooldown::DecisionSurface::of_record(&params["routing"])
            == crate::routing_cooldown::DecisionSurface::V1
        {
            if let Some(decision) = params["routing"]["decisionID"]
                .as_str()
                .or_else(|| params["routing"]["decisionId"].as_str())
            {
                self.ctx
                    .store
                    .routing_report_register_decision(
                        decision,
                        params["routing"]["project_id"].as_str(),
                        now_ms(),
                    )
                    .map_err(ManagerOpError::store)?;
            }
        }
        model = model_key_from_json(model_json.as_deref());
        if created.model_json != model_json || created.routing_json != routing_json {
            if let (Some(model), Some(routing)) = (&model_json, &routing_json) {
                let mut retries = 0;
                loop {
                    match self
                        .ctx
                        .store
                        .rebind_queued_task(&task_id, model, routing, created.row_version, now_ms())
                        .map_err(ManagerOpError::store)?
                    {
                        TaskCasOutcome::Applied { .. } => {
                            created = self.ctx.store.get_task(&task_id).map_err(ManagerOpError::store)?
                                .ok_or_else(|| ManagerOpError::executor("The launch record vanished while routing chose its model, so core stopped the launch. Launch it again."))?;
                            break;
                        }
                        TaskCasOutcome::Lost => {
                            let current = self
                                .ctx
                                .store
                                .get_task(&task_id)
                                .map_err(ManagerOpError::store)?;
                            if let Some(current) = current.filter(|current| {
                                retries < 3
                                    && current.task_state.as_deref() == Some("pending")
                                    && current.session_id.is_none()
                                    && current.started_at.is_none()
                                    && current.model_json == created.model_json
                                    && current.routing_json == created.routing_json
                                    && current.worktree_json == created.worktree_json
                            }) {
                                created = current;
                                retries += 1;
                                continue;
                            }
                            if let Some(decision) = params["routing"]["decisionID"].as_str() {
                                let recorder = &self.ctx.route_cooldown_recorder;
                                let bound = params["routing"]["project_id"]
                                    .as_str()
                                    .and_then(|project| recorder.for_project(project));
                                let _ = bound
                                    .as_ref()
                                    .unwrap_or(recorder)
                                    .cancel_route_decision(decision)
                                    .await;
                            }
                            let message = "The launch changed while routing chose its model, so core cancelled that choice and stopped the launch. Launch it again.";
                            self.fail_unbound_task(
                                ports.as_ref(),
                                &task_id,
                                "routing_launch_changed",
                                message,
                            )
                            .await;
                            self.ctx
                                .store
                                .mark_finalized_if_terminal(
                                    &task_id,
                                    prefrontal_core::manager::store::FinalizeDisposition::Reject {
                                        notes: message.into(),
                                        demand: None,
                                    },
                                    now_ms(),
                                )
                                .map_err(ManagerOpError::store)?;
                            crate::scope_owner::scope_set_changed();
                            return Err(ManagerOpError::executor(message));
                        }
                    }
                }
                self.working_set.remember(&created);
                crate::scope_owner::scope_set_changed();
            }
        }

        let tier_state = parse_llm_runner_run_state(&created);
        if tier_state.service_tier_chosen.is_some() {
            self.ctx
                .store
                .set_task_substrate_run_json(
                    &created.background_task_id,
                    Some(&serde_json::to_string(&tier_state).map_err(ManagerOpError::store)?),
                    now,
                )
                .map_err(ManagerOpError::store)?;
        }
        // Capacity and reply-budget exits describe the same admitted launch, so keep
        // their continuity and routing metadata identical to the completed start reply.
        let decorate_reply = |mut reply: Value, include_notice: Option<&str>| {
            if reply["ok"] != false && mason_role.as_ref().is_some_and(|role| role.reselected) {
                super::mason_role::attach_reselection_notice(&mut reply);
            }
            if let Some(prior) = prior_terminal_attempt.as_ref() {
                reply["priorAttemptDied"] = json!({
                    "backgroundTaskId": prior.background_task_id,
                    "terminalReason": prior.terminal_reason,
                });
            }
            if !brief_warnings.is_empty() {
                reply["warnings"] = json!(brief_warnings);
            }
            attach_uncommitted_parent_notice(&mut reply, &uncommitted_parent_entries);
            if let Some(notice) = &upstream_base_notice {
                reply["upstreamBaseNotice"] = json!(notice);
            }
            let notice = [hydration_notice.as_deref(), include_notice]
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
                .join("\n\n");
            attach_hydration_notice(&mut reply, (!notice.is_empty()).then_some(&notice));
            if let Some(notice) = &retry_continuity_notice {
                reply["retryContinuityNotice"] = json!(notice);
            }
            if let Some(notice) = &retry_internal_doc_notice {
                reply["retryInternalDocNotice"] = json!(notice);
            }
            attach_retry_decision(&mut reply, &retry_decision);
            self.launch_reply_with_routing_wait(reply, &task_id)
        };

        // Reserve the project running budget before creating a session.
        let queued_task = QueuedTask::from_record(&created, now);
        let slot = self
            .ensure_queued_project_settings(&queued_task)
            .await
            .ok()
            .and_then(|()| self.try_task_slot(&task_id, &queued_task).ok());
        let Some(slot) = slot else {
            self.queued
                .lock()
                .expect("queued poisoned")
                .insert(task_id.clone(), queued_task);
            let mut reply = json!({
                "ok": true, "backgroundTaskId": task_id, "state": "queued", "model": model
            });
            if let Some(wait) = self.project_cap_wait(&created) {
                reply["projectCapWait"] = json!(wait);
            }
            return Ok(decorate_reply(reply, include_selection_notice.as_deref()));
        };

        // Start in a spawned task so a slow runner cannot exhaust the launch reply budget.
        // If the budget expires, the durable row and start guards already exist and the
        // caller gets `starting`; the runner start continues in the background.
        let mut launch_start_guard = self.claim_start_protections(&task_id, slot);
        let model_key = queued_task.model_key.clone();
        launch_start_guard.queued = Some(queued_task);
        let (include_sender, include_receiver) = tokio::sync::oneshot::channel();
        launch_start_guard.worktree_include_reply = Some(include_sender);
        let rt = Arc::clone(self);
        let rt_ports = ports.clone();
        let tid = task_id.clone();
        let pid = owner_provider_id.clone();
        let mut handle = tokio::spawn(async move {
            rt.start_task(
                rt_ports.clone(),
                &tid,
                &pid,
                &execution_directory,
                model_key,
                now,
                launch_start_guard,
            )
            .await
        });
        let start_result =
            tokio::time::timeout(remaining_reply_budget(launch_deadline), &mut handle).await;
        let include_notice = self.worktree_include_reply_notice(
            ports,
            &task_id,
            include_receiver,
            include_selection_notice,
        );
        match start_result {
            Ok(joined) => joined,
            Err(_elapsed) => {
                // Detach: the spawned start keeps running (polling a JoinHandle does not cancel
                // it). Observe its eventual outcome for the log so failures are not silent.
                let watch_task = task_id.clone();
                tokio::spawn(async move {
                    match handle.await {
                        Ok(Ok(_)) => {}
                        Ok(Err(e)) => eprintln!("[{PREFRONTAL_MODULE_ID}] detached launch start for {watch_task} failed: {}", e.message),
                        Err(join) => eprintln!("[{PREFRONTAL_MODULE_ID}] detached launch start for {watch_task} panicked: {join}"),
                    }
                });
                let reply = json!({
                    "ok": true, "backgroundTaskId": task_id, "state": "starting", "model": model,
                    "note": "start continuing in background (reply budget reached)"
                });
                return Ok(decorate_reply(reply, include_notice.as_deref()));
            }
        }.unwrap_or_else(|join_err| Err(ManagerOpError::invalid(format!("launch start panicked: {join_err}"))))
        .map(Ok)
        .unwrap_or_else(|e| {
            // start_task rolls a transient dispatch error back to `pending` + requeues it, so the
            // task WILL run via the promote pass: report `queued` (not an error) so the caller
            // does not believe the launch failed for a task that is actually pending.
            if matches!(self.ctx.store.get_task(&task_id), Ok(Some(t)) if t.task_state.as_deref() == Some("pending")) {
                Ok(json!({ "ok": true, "backgroundTaskId": task_id, "state": "queued", "model": model, "requeuedAfterError": true }))
            } else {
                Err(e)
            }
        })
        .map(|reply| decorate_reply(reply, include_notice.as_deref()))
    }

    pub async fn prepare_mason_service_tier(
        &self,
        ports: &dyn WorkPorts,
        params: &mut Value,
        item: Option<&str>,
        directory: &str,
    ) -> Result<(), ManagerOpError> {
        use cortexkit_role_routing::service_tier::ServiceTier;
        let previous = self.standalone_retry_previous_for(
            ports,
            item,
            params.get("continueFrom").and_then(Value::as_str),
            opt_str(params, "base").is_none(),
        )?;
        let previous_task = previous
            .as_deref()
            .map(|id| self.ctx.store.get_task(id))
            .transpose()
            .map_err(ManagerOpError::store)?
            .flatten();
        let retained_item = item
            .map(|id| self.ctx.store.get_item(id))
            .transpose()
            .map_err(ManagerOpError::store)?
            .flatten();
        let inherited = previous_task
            .and_then(|task| task.routing_json)
            .and_then(|raw| serde_json::from_str::<Value>(&raw).ok())
            .and_then(|routing| routing.get("service_tier_override").cloned())
            .or_else(|| {
                retained_item
                    .and_then(|item| item.run_defaults)
                    .and_then(|defaults| defaults.get("service_tier").cloned())
            });
        let explicit = params.get("service_tier").cloned().or(inherited);
        let override_tier = explicit
            .as_ref()
            .map(|value| {
                value
                    .as_str()
                    .and_then(ServiceTier::parse)
                    .ok_or_else(|| ManagerOpError::invalid("service_tier"))
            })
            .transpose()?;
        let retry_root = self.standalone_retry_root(item)?;
        let root = params
            .get("targetRoot")
            .and_then(Value::as_str)
            .or(retry_root.as_deref())
            .unwrap_or(directory)
            .to_owned();
        self.ctx
            .core_config
            .ensure_root(Path::new(&root))
            .await
            .map_err(|refusal| ManagerOpError::invalid(refusal.message()))?;
        ports.apply_project_core_config(Path::new(&root));
        let requested = override_tier;
        if params.get("routing").is_some_and(Value::is_object) {
            params["routing"]["project_root"] = json!(root);
            if let Some(tier) = override_tier {
                params["routing"]["service_tier_override"] = json!(tier.as_str());
            }
            if let Some(requested) = requested {
                params["routing"]["service_tier"] = json!(requested.as_str());
            } else if let Some(routing) = params.get_mut("routing").and_then(Value::as_object_mut) {
                routing.remove("service_tier");
            }
        }
        Ok(())
    }

    pub async fn refresh_mason_service_tier(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
        mode: TierRefresh,
    ) -> Result<Option<ManagerTaskRecord>, ManagerOpError> {
        if task_workload(task).as_deref() != Some(BROCA_MASON_WORKLOAD) {
            return Ok(Some(task.clone()));
        }
        let Some(mut routing) = task
            .routing_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        else {
            return Ok(Some(task.clone()));
        };
        let root = parse_worktree(task)
            .map(|worktree| PathBuf::from(worktree.repo_root))
            .or_else(|| task.parent_directory.as_ref().map(PathBuf::from))
            .unwrap_or_else(|| self.ctx.project_root.clone());
        let requested = routing
            .get("service_tier_override")
            .and_then(Value::as_str)
            .and_then(cortexkit_role_routing::service_tier::ServiceTier::parse);
        self.ctx
            .core_config
            .ensure_root(&root)
            .await
            .map_err(|refusal| ManagerOpError::invalid(refusal.message()))?;
        ports.apply_project_core_config(&root);
        let previous = routing
            .get("service_tier")
            .and_then(Value::as_str)
            .and_then(cortexkit_role_routing::service_tier::ServiceTier::parse);
        if requested == previous {
            return Ok(Some(task.clone()));
        }
        if let Some(requested) = requested {
            routing["service_tier"] = json!(requested.as_str());
        } else {
            routing.as_object_mut().unwrap().remove("service_tier");
        }
        let item = self
            .ctx
            .store
            .work_item_for_execution(&task.background_task_id)
            .map_err(ManagerOpError::store)?;
        let Some(mut input) = routing_select_input(
            &routing,
            Some(task.background_task_id.clone()),
            item,
            task.parent_session_id.clone(),
            Some(CompletionKind::SubmitTool),
        ) else {
            return Ok(Some(task.clone()));
        };
        input.project_root = Some(root.to_string_lossy().into_owned());
        if let Some(substrate) = worker_substrate(task) {
            input.run_on(substrate);
        }
        let pin = routing
            .get("modelPin")
            .and_then(Value::as_str)
            .or_else(|| routing.get("routeKey").and_then(Value::as_str))
            .unwrap_or_default();
        if routing.get("modelPin").and_then(Value::as_str).is_some() {
            input.pin_origin = Some(cortexkit_role_routing::select::PinOrigin::User);
        }
        let progress: Value =
            serde_json::from_str(task.progress_json.as_deref().unwrap_or("{}")).unwrap_or_default();
        let saved = &progress[SERVICE_TIER_WAIT_KEY];
        let session = task.session_id.as_deref();
        let decision = routing["decisionID"].as_str();
        let prior = (saved["session"].as_str() == session
            && saved["decision"].as_str() == decision)
            .then(|| {
                serde_json::from_value::<crate::routing_wait::RoutingWait>(saved["wait"].clone())
                    .ok()
            })
            .flatten();
        let select = || {
            let input = input.clone();
            async move {
                self.ctx
                    .route_cooldown_recorder
                    .select_pinned_route(input, pin)
                    .await
                    .map_err(crate::routing_cooldown::PoolCallError::selection_evidence)
            }
        };
        let selected = match mode {
            TierRefresh::FollowUp(deadline) => {
                crate::routing_wait::retry_read(deadline, select).await
            }
            TierRefresh::Revival(now) => {
                if prior.as_ref().is_some_and(|wait| now < wait.retry_at) {
                    return Ok(None);
                }
                match select().await {
                    Err(evidence) => {
                        let probes = prior.as_ref().map_or(0, |wait| wait.refused_probes);
                        if let Some(wait) = crate::routing_wait::RoutingWait::select_after(
                            &evidence,
                            now,
                            i64::MAX,
                            probes,
                        )
                        .filter(|wait| wait.reason == crate::routing_wait::CONCURRENCY_FULL)
                        {
                            self.persist_progress_key(
                                &task.background_task_id,
                                SERVICE_TIER_WAIT_KEY,
                                Some(json!({"session":session,"decision":decision,"wait":wait})),
                                now,
                            );
                            return Ok(None);
                        }
                        Err(evidence)
                    }
                    result => result,
                }
            }
        }
        .map_err(ManagerOpError::executor)?;
        crate::routing_cooldown::persist_selection_project(&mut routing, &selected);
        if selected.decision_surface == crate::routing_cooldown::DecisionSurface::V1 {
            self.ctx
                .store
                .routing_report_register_decision(
                    &selected.decision_id,
                    routing["project_id"].as_str(),
                    now_ms(),
                )
                .map_err(ManagerOpError::store)?;
        }
        routing["decisionID"] = json!(selected.decision_id);
        routing["decisionSurface"] = json!(selected.decision_surface);
        routing["routeKey"] = json!(selected.selected.route_key);
        let update = if matches!(task.task_state.as_deref(), Some("starting" | "running")) {
            self.ctx.store.set_live_task_model_and_routing(
                &task.background_task_id,
                &selected_model_json(&selected.selected),
                &routing.to_string(),
                task.row_version,
                now_ms(),
            )
        } else {
            self.ctx.store.set_task_model_and_routing(
                &task.background_task_id,
                &selected_model_json(&selected.selected),
                &routing.to_string(),
                task.row_version,
                now_ms(),
            )
        }
        .map_err(ManagerOpError::store)?;
        if !matches!(update, TaskCasOutcome::Applied { .. }) {
            return Err(ManagerOpError {
                code: "conflict",
                message: "The task changed concurrently (finalized or already revived); retry"
                    .into(),
            });
        }
        if prior.is_some() {
            self.persist_progress_key(
                &task.background_task_id,
                SERVICE_TIER_WAIT_KEY,
                None,
                now_ms(),
            );
        }
        self.ctx
            .store
            .get_task(&task.background_task_id)
            .map_err(ManagerOpError::store)?
            .map(Some)
            .ok_or_else(|| ManagerOpError::invalid("task not found"))
    }

    /// Select an unpinned Broca mason over the routes Broca serves now (see
    /// `RouteSelectInput::run_on`), with the launch's requirements and exclusions
    /// under core's Mason consumer, and run routing's answer: its provider id,
    /// native model and any credential pin, which every worker send repeats.
    ///
    /// Hosts can forward demand without selecting first. If a host supplies a
    /// route and decision, they are replaced by core's; the recorded model,
    /// the record's route key and decision, and the model sent to Broca are one.
    /// The head's model list is dropped from the record by the caller, because
    /// every later selection for a Broca worker reads Broca's routes instead.
    ///
    /// A launch whose model already carries a runner (one core routed for its
    /// substrate already), a pinned launch, and a launch with no routing record
    /// (an explicit model from the caller) are left as they are.
    ///
    /// `policy_refusals` are the providers that refused this work item's brief.
    /// They are already in the routing record's exclusions, so this selection
    /// leaves them out like any other excluded route. When nothing adequate is
    /// left without them, the launch is refused with a reply that names them
    /// and how to proceed, rather than routing's bare "no route" answer.
    pub async fn route_unpinned_broca_mason(
        &self,
        _ports: &dyn WorkPorts,
        params: &mut Value,
        workload: &str,
        substrate: WorkerSubstrate,
        task_id: &str,
        work_item_id: Option<&str>,
        parent_session_id: &str,
        policy_refusals: &[prefrontal_core::manager::provider_policy::ProviderPolicyRefusal],
    ) -> Result<(), ManagerOpError> {
        if workload != BROCA_MASON_WORKLOAD || !substrate.is_llm_runner() {
            return Ok(());
        }
        if params["routing"]["spendWaitingLaunch"] == true {
            return Ok(());
        }
        if params
            .pointer("/routing/modelPin")
            .and_then(Value::as_str)
            .is_some()
        {
            return Ok(());
        }
        if params.pointer("/model/runner").is_some()
            && params.pointer("/routing/service_tier").is_none()
        {
            return Ok(());
        }
        let Some(mut input) = params
            .get("routing")
            .filter(|routing| routing.is_object())
            .and_then(|routing| {
                routing_select_input(
                    routing,
                    Some(task_id.into()),
                    work_item_id.map(str::to_owned),
                    Some(parent_session_id.into()),
                    Some(CompletionKind::SubmitTool),
                )
            })
        else {
            return Ok(());
        };
        input.target_agent = "mason".into();
        input.consumer = Some(prefrontal_core::module_name!(".mason").into());
        input.run_on(substrate);
        let spend_move = params["routing"]["spendMoveFrom"].is_string();
        if spend_move {
            input.cost = Some(cortexkit_role_routing::cost::Cost::NothingExtra);
        }
        // The winner launches through slot admission, like the host's selection.
        let requirements = input.requirements.clone();
        let selected = self.ctx.route_cooldown_recorder.select_route(input).await;
        if selected.is_err() && spend_move && params["routing"]["spendFallbackModel"].is_object() {
            // Routing may lose the restricted option between the preflight and this scope's
            // own selection. Wait on the original model, not on a different paid route.
            params["model"] = params["routing"]["spendFallbackModel"].clone();
            params["routing"]["routeKey"] = params["routing"]["spendFallbackRoute"].clone();
            params["routing"]["spendWaitingLaunch"] = json!(true);
            return Ok(());
        }
        let selected = selected.map_err(|error| {
            // Preserve routing's typed refusal in the failed worker row;
            // the human launch reply may summarize its blocking causes.
            params["_routing_launch_error"] = json!(&error);
            if !policy_refusals.is_empty() && selection_found_no_route(&error) {
                policy_refusal_no_route_error(policy_refusals, &requirements, &error)
            } else {
                ManagerOpError {
                    code: "broca_route_unavailable",
                    message: crate::routing_cooldown::broca_route_unavailable(&error),
                }
            }
        })?;
        selected
            .selected
            .broca_runner()
            .map_err(ManagerOpError::executor)?;
        let model: Value = serde_json::from_str(&selected_model_json(&selected.selected))
            .map_err(|error| ManagerOpError::executor(error.to_string()))?;
        if let Some(provider) = model
            .get("providerID")
            .and_then(Value::as_str)
            .filter(|provider| {
                policy_refusals
                    .iter()
                    .any(|refusal| refusal.provider == *provider)
            })
        {
            return Err(ManagerOpError::invalid(format!(
                "provider_policy_refusal: routing selected {provider}, which this item excludes after its refusal; no retry was launched"
            )));
        }
        params["model"] = model.clone();
        if params.get("initialPrompt").is_some_and(Value::is_object) {
            params["initialPrompt"]["model"] = model;
        }
        // Core's selection is the one that chose the model, so its decision is
        // the one `work show` explains.
        params["routing"]["routeKey"] = json!(selected.selected.route_key);
        params["routing"]["consumer"] = json!(prefrontal_core::module_name!(".mason"));
        crate::routing_cooldown::persist_selection_project(&mut params["routing"], &selected);
        params["routing"]["decisionID"] = json!(selected.decision_id);
        params["routing"]["decisionSurface"] = json!(selected.decision_surface);
        params["routing"]["selectionDecisionID"] = json!(selected.decision_id);
        params["routing"]["selectionDecisionSurface"] = json!(selected.decision_surface);
        if spend_move {
            let limit = params["routing"]["spendRestriction"]["limit_id"].clone();
            // Name the limit and the model continuing at no extra cost.
            params["routing"]["spendMoveNotice"] = json!(format!(
                "TODO_HEAD_TEXT: {limit}, {}",
                selected.selected.route_key
            ));
            params["routing"]
                .as_object_mut()
                .unwrap()
                .remove("spendMoveFrom");
        }
        Ok(())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn standalone_retry_previous(
        &self,
        ports: &dyn WorkPorts,
        item_id: Option<&str>,
    ) -> Result<Option<String>, ManagerOpError> {
        self.standalone_retry_previous_for(ports, item_id, None, true)
    }

    pub fn standalone_retry_previous_for(
        &self,
        ports: &dyn WorkPorts,
        item_id: Option<&str>,
        continue_from: Option<&str>,
        look_back: bool,
    ) -> Result<Option<String>, ManagerOpError> {
        let Some(item) = item_id else {
            return Ok(None);
        };
        {
            let mut queue = self.retry_launches.lock().expect("retry launches poisoned");
            self.load_retry_launches(&mut queue)?;
            if let Some(intent) = queue
                .intents
                .values()
                .find(|intent| opt_str(&intent.params, "workItemId").as_deref() == Some(item))
            {
                if opt_str(&intent.params, "continueFrom").as_deref() != continue_from {
                    return Err(ManagerOpError::invalid(
                        ports.worktree_op_busy_reason(&intent.previous),
                    ));
                }
                return Ok(Some(intent.previous.clone()));
            }
        }
        if self
            .ctx
            .store
            .work_item_campaign(item)
            .map_err(ManagerOpError::store)?
            .is_some()
        {
            return Ok(None);
        }
        let previous = match continue_from {
            Some(previous) => previous.to_owned(),
            None => {
                let Some(previous) = self
                    .ctx
                    .store
                    .executions(item)
                    .map_err(ManagerOpError::store)?
                    .last()
                    .cloned()
                else {
                    return Ok(None);
                };
                previous
            }
        };
        let task = self
            .ctx
            .store
            .get_task(&previous)
            .map_err(ManagerOpError::store)?;
        let Some(task) = task else {
            return Ok(None);
        };
        let policy =
            self.standalone_retry_policy(item, &task, look_back && continue_from.is_none())?;
        let policy = if continue_from.is_some() {
            policy.continued_by_owner()
        } else {
            policy
        };
        Ok(policy.preserve.then_some(previous))
    }

    async fn wait_for_retry_checkout(
        &self,
        ports: &dyn WorkPorts,
        item: &str,
        continue_from: Option<&str>,
        look_back: bool,
    ) -> Result<(), ManagerOpError> {
        {
            let mut queue = self.retry_launches.lock().expect("retry launches poisoned");
            self.load_retry_launches(&mut queue)?;
            // The queue already knows how to join an admitted retry or refuse a distinct one.
            if queue
                .intents
                .values()
                .any(|intent| opt_str(&intent.params, "workItemId").as_deref() == Some(item))
            {
                return Ok(());
            }
        }
        let Some((_, previous, policy)) = self.retry_source(item, continue_from, look_back)? else {
            return Ok(());
        };
        if !is_terminal_state_token(previous.public_state_token()) {
            return Ok(());
        }
        let wait = TRANSIENT_LAUNCH_WAIT;
        #[cfg(any(test, feature = "test-support"))]
        let wait = wait.min(Duration::from_millis(
            self.retry_checkout_wait_ms
                .load(std::sync::atomic::Ordering::Relaxed),
        ));
        let deadline = tokio::time::Instant::now() + wait;
        #[cfg(any(test, feature = "test-support"))]
        if ports.worktree_op_in_flight(&policy.previous) {
            self.retry_checkout_waiting.notify_one();
        }
        // Do not reserve the replacement execution or keep the checkout slot while Git is busy.
        drop(
            ports
                .wait_for_named_worktree_op(
                    &policy.previous,
                    deadline.into_std(),
                    "preserve standalone retry",
                )
                .await
                .map_err(ManagerOpError::invalid)?,
        );
        if !policy.preserve {
            return Ok(());
        }
        let previous = self
            .ctx
            .store
            .get_task(&policy.previous)
            .map_err(ManagerOpError::store)?;
        let Some(worktree) = previous.as_ref().and_then(parse_worktree) else {
            return Ok(());
        };
        let task = policy.previous;
        let probe = tokio::task::spawn_blocking(move || worktree.recorded_index_lock(&task));
        if let Ok(Ok(Some(lock))) = tokio::time::timeout_at(deadline, probe).await {
            while tokio::time::Instant::now() < deadline {
                let path = lock.clone();
                let present =
                    tokio::task::spawn_blocking(move || std::fs::symlink_metadata(path).is_ok());
                if !matches!(
                    tokio::time::timeout_at(deadline, present).await,
                    Ok(Ok(true))
                ) {
                    break;
                }
                #[cfg(any(test, feature = "test-support"))]
                self.retry_checkout_waiting.notify_one();
                tokio::time::sleep_until(
                    deadline.min(tokio::time::Instant::now() + Duration::from_millis(25)),
                )
                .await;
            }
        }
        // The actual preservation still owns the atomic Git lock acquisition, stale-lock
        // recovery and the refusal text. A new lock can appear after the preflight.
        Ok(())
    }

    pub async fn queue_standalone_retry(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        params: Value,
        previous: String,
        budget: Duration,
    ) -> Result<Value, ManagerOpError> {
        self.queue_standalone_retry_with_role(ports, params, previous, budget, None)
            .await
    }

    async fn queue_standalone_retry_with_role(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        mut params: Value,
        previous: String,
        budget: Duration,
        mason_role: Option<super::mason_role::MasonRoleAdmission>,
    ) -> Result<Value, ManagerOpError> {
        use crate::task_lifecycle::retry_queue::Intent;
        let retry_item = opt_str(&params, "workItemId");
        let requested_base = opt_str(&params, "base");
        let (started_at, joined, task_id, continue_from, mut receiver) = {
            let mut queue = self.retry_launches.lock().expect("retry launches poisoned");
            self.load_retry_launches(&mut queue)?;
            if let Some(intent) = queue
                .intents
                .values()
                .find(|intent| opt_str(&intent.params, "workItemId") == retry_item)
            {
                if intent.params.get("continueFrom") != params.get("continueFrom") {
                    return Err(ManagerOpError::invalid(
                        ports.worktree_op_busy_reason(&intent.previous),
                    ));
                }
            }
            let (started_at, joined) = if let Some(intent) = queue.intents.get_mut(&previous) {
                intent.reviewed_at = Some(now_ms());
                (intent.started_at, true)
            } else {
                // If core crashes after recording the task but before retiring
                // this intent, the stable key adopts that task instead of
                // recording and launching another execution.
                if params.get("launchIdempotencyKey").is_none() {
                    let key = format!("preserved-retry-{previous}");
                    params["launchIdempotencyKey"] =
                        json!(match opt_str(&params, "continueFrom") {
                            Some(execution) => format!("{key}-continueFrom-{execution}"),
                            None => key,
                        });
                }
                params["retryPreviousAttempt"] = if params.get("continueFrom").is_some() {
                    json!(self
                        .ctx
                        .store
                        .executions(retry_item.as_deref().unwrap_or_default())
                        .map_err(ManagerOpError::store)?
                        .last())
                } else {
                    json!(previous)
                };
                let started_at = now_ms();
                queue.intents.insert(
                    previous.clone(),
                    Intent {
                        previous: previous.clone(),
                        started_at,
                        params,
                        reviewed_at: None,
                        host_crash_at: None,
                    },
                );
                if let Err(error) = self.save_retry_launches(&queue) {
                    queue.intents.remove(&previous);
                    return Err(error);
                }
                (started_at, false)
            };
            let task_id = opt_str(&queue.intents[&previous].params, "backgroundTaskId");
            let continue_from = opt_str(&queue.intents[&previous].params, "continueFrom");
            self.save_retry_launches(&queue)?;
            let admitted = (!joined)
                .then_some(mason_role.clone())
                .flatten()
                .map(|role| (previous.as_str(), role));
            self.resume_retry_launches_with_role(ports.clone(), &mut queue, admitted)?;
            let receiver = queue.active.get(&previous).cloned();
            (started_at, joined, task_id, continue_from, receiver)
        };
        if !joined {
            if let Some(receiver) = receiver.as_mut() {
                if let Ok(result) = tokio::time::timeout(budget, async {
                    loop {
                        if let Some(reply) = receiver.borrow().clone() {
                            break reply;
                        }
                        if receiver.changed().await.is_err() {
                            break Err(ManagerOpError::invalid(
                                "retry continuation stopped without a result",
                            ));
                        }
                    }
                })
                .await
                {
                    return result;
                }
            }
        }

        let mut reply = json!({"ok": true, "backgroundTaskId": task_id, "state": "queued", "reason": "retry_preserving", "note": "retry queued: preserving the previous attempt", "previousAttempt": previous, "ageMs": now_ms().saturating_sub(started_at), "joined": joined, "detail": ports.worktree_op_busy_reason(&previous)});
        if !joined && mason_role.as_ref().is_some_and(|role| role.reselected) {
            super::mason_role::attach_reselection_notice(&mut reply);
        }
        if let (Some(item), Some(task)) = (
            retry_item,
            self.ctx
                .store
                .get_task(&previous)
                .map_err(ManagerOpError::store)?,
        ) {
            let policy = self.standalone_retry_policy(
                &item,
                &task,
                continue_from.is_none() && requested_base.is_none(),
            )?;
            let policy = if continue_from.is_some() {
                policy.continued_by_owner()
            } else {
                policy
            };
            // When the request names a base, the launch path already refused it if the previous
            // attempt had commits of its own, so a queued retry with a base starts fresh from it.
            let carry = policy.carry && requested_base.is_none();
            let worktree = self
                .ctx
                .store
                .get_task(&policy.previous)
                .map_err(ManagerOpError::store)?
                .as_ref()
                .and_then(parse_worktree);
            let mut decision = policy.decision(
                carry,
                None,
                if carry {
                    worktree
                        .as_ref()
                        .map(|wt| wt.base_sha.as_str())
                        .unwrap_or("pending")
                } else {
                    "pending"
                },
                None,
            );
            decision["preservationPending"] = json!(true);
            decision["preservationError"] = Value::Null;
            eprintln!("[{PREFRONTAL_MODULE_ID}] standalone retry queued: {decision}");
            attach_retry_decision(&mut reply, &Some(decision));
        }
        Ok(reply)
    }

    pub fn resume_retry_launches(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
    ) -> Result<(), ManagerOpError> {
        let mut queue = self.retry_launches.lock().expect("retry launches poisoned");
        self.load_retry_launches(&mut queue)?;
        self.resume_retry_launches_locked(ports.clone(), &mut queue)
    }

    pub fn resume_retry_launches_locked(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        queue: &mut crate::task_lifecycle::retry_queue::Queue,
    ) -> Result<(), ManagerOpError> {
        self.resume_retry_launches_with_role(ports, queue, None)
    }

    fn resume_retry_launches_with_role(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        queue: &mut crate::task_lifecycle::retry_queue::Queue,
        admitted: Option<(&str, super::mason_role::MasonRoleAdmission)>,
    ) -> Result<(), ManagerOpError> {
        let finished: Vec<_> = queue
            .active
            .iter()
            .filter(|(_, receiver)| receiver.borrow().is_some())
            .map(|(id, _)| id.clone())
            .collect();
        for id in finished {
            let intent = queue.intents.remove(&id);
            if let Err(error) = self.save_retry_launches(queue) {
                if let Some(intent) = intent {
                    queue.intents.insert(id, intent);
                }
                return Err(error);
            }
            queue.active.remove(&id);
        }
        let pending: Vec<_> = queue
            .intents
            .values()
            .filter(|intent| !queue.active.contains_key(&intent.previous))
            .cloned()
            .collect();
        for intent in pending {
            let now = now_ms();
            let crash_at = intent.host_crash_at.or_else(|| {
                self.host_crash_since(intent.started_at, now)
                    .map(|(at, _)| at)
            });
            if let Some(at) =
                crash_at.filter(|at| intent.reviewed_at.is_none_or(|reviewed| reviewed < *at))
            {
                let newly_held = intent.host_crash_at.is_none();
                if newly_held {
                    queue
                        .intents
                        .get_mut(&intent.previous)
                        .expect("pending retry exists")
                        .host_crash_at = Some(at);
                    self.save_retry_launches(queue)?;
                }
                if let Ok(Some(previous)) = self.ctx.store.get_task(&intent.previous) {
                    let message = crate::worker_liveness::host_crash::notice(at);
                    if previous.last_error.as_deref() == Some(message.as_str()) {
                        if !newly_held {
                            continue;
                        }
                    } else if !matches!(
                        self.ctx.store.update_task_state(
                            &intent.previous,
                            &TaskStateUpdate {
                                last_error: Some(message.clone()),
                                ..Default::default()
                            },
                            previous.row_version,
                            now,
                        ),
                        Ok(TaskCasOutcome::Applied { .. })
                    ) {
                        // A concurrent task update can win the CAS; reread on the next resume.
                        continue;
                    }
                    let runtime = Arc::clone(self);
                    let runtime_ports = ports.clone();
                    tokio::spawn(async move {
                        runtime
                            .notify_retry_launch_failure(runtime_ports.as_ref(), &intent, &message)
                            .await;
                    });
                }
                continue;
            }
            let (sender, receiver) = tokio::sync::watch::channel(None);
            queue.active.insert(intent.previous.clone(), receiver);
            let runtime = Arc::clone(self);
            let runtime_ports = ports.clone();
            let mason_role = admitted
                .as_ref()
                .filter(|(id, _)| *id == intent.previous.as_str())
                .map(|(_, role)| role.clone());
            tokio::spawn(async move {
                let result = Box::pin(runtime.launch_with_mason_admission(
                    runtime_ports.clone(),
                    intent.params.clone(),
                    true,
                    mason_role,
                ))
                .await;
                let failure = match &result {
                    Err(error) => Some(error.message.clone()),
                    Ok(reply) if reply.get("ok").and_then(Value::as_bool) == Some(false) => {
                        Some(reply.to_string())
                    }
                    _ => None,
                };
                if let Some(error) = failure {
                    runtime
                        .notify_retry_launch_failure(runtime_ports.as_ref(), &intent, &error)
                        .await;
                }
                let _ = sender.send(Some(result));
                let mut queue = runtime
                    .retry_launches
                    .lock()
                    .expect("retry launches poisoned");
                queue.intents.remove(&intent.previous);
                if let Err(error) = runtime.save_retry_launches(&queue) {
                    queue.intents.insert(intent.previous.clone(), intent);
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] retry journal completion: {}",
                        error.message
                    );
                } else {
                    queue.active.remove(&intent.previous);
                }
            });
        }
        Ok(())
    }

    pub async fn notify_retry_launch_failure(
        &self,
        ports: &dyn WorkPorts,
        intent: &crate::task_lifecycle::retry_queue::Intent,
        error: &str,
    ) {
        let Some(parent) = opt_str(&intent.params, "parentSessionId") else {
            return;
        };
        let Some(_) = opt_str(&intent.params, "parentProviderId")
            .or_else(|| opt_str(&intent.params, "providerId"))
        else {
            return;
        };
        let previous = self.ctx.store.get_task(&intent.previous).ok().flatten();
        let (target_is_subagent, transport) =
            match ports.classify_prompt_target(&parent, previous.as_ref()) {
                Ok(target) => target,
                Err(error) => {
                    ports.log_prompt_target_classification_skip(
                        "retry preservation failure",
                        &parent,
                        &error,
                    );
                    return;
                }
            };
        let item = opt_str(&intent.params, "workItemId").or_else(|| {
            self.ctx
                .store
                .work_item_for_execution(&intent.previous)
                .ok()
                .flatten()
        });
        let reason = retry_launch_failure_reason(error);
        let timed_out = reason
            .strip_prefix("retry_preservation_failed: ")
            .unwrap_or(&reason)
            .starts_with("retry preservation timed out")
            || serde_json::from_str::<Value>(error)
                .ok()
                .is_some_and(|value| value["code"] == "worktree_plan_timeout");
        let retry_when = if timed_out {
            "once the machine is responsive"
        } else {
            "after resolving the preservation failure above"
        };
        let recovery = match item {
            Some(item) => format!("Inspect work(action=\"show\", id=\"{item}\") and the retained attempt. Launch again only {retry_when}."),
            None => format!("Retry the work item {retry_when}; its work item id could not be resolved."),
        };
        // Keep recovery locations intact even when the diagnostic reason is shortened.
        let retained = previous
            .as_ref()
            .and_then(parse_worktree)
            .map(|worktree| {
                format!(
                    "\nPrevious attempt retained: worktree {}; branch {}; recovery ref {} in {}.",
                    worktree.path,
                    worktree.branch,
                    crate::worktree::confirmed_reclaimed_delivery_ref(&worktree, &intent.previous)
                        .unwrap_or_else(|| "none".into()),
                    worktree.repo_root,
                )
            })
            .unwrap_or_default();
        let text = system_reminder(&format!(
            "Background task {}: its retry did not start ({}). Nothing ran. {recovery}{retained}",
            intent.previous, reason,
        ));
        let mut payload = json!({
            "target_session_id": parent, "no_reply": false, "source_task_id": intent.previous,
            "transport": transport, "target_is_subagent": target_is_subagent, "resolve_prompt_context": true,
            "parts": [{"type": "text", "text": text}],
        });
        if let Some(agent) = opt_str(&intent.params, "parentAgent") {
            payload["agent"] = json!(agent);
        }
        crate::inbox::family_f::post(
            self.ctx.store.as_ref(),
            "launch_refusal_notice",
            &format!(
                "retry-preservation-failed-{}-{}",
                intent.previous, intent.started_at
            ),
            Some(&intent.previous),
            &parent,
            &payload,
            now_ms(),
        );
    }

    /// Work run supplies the existing item id but no previous-attempt base. Resolve that
    /// state from the ledger, not the launching head's checkout or its original base hint.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn standalone_retry_base(
        &self,
        ports: &dyn WorkPorts,
        item_id: Option<&str>,
        directory: &str,
    ) -> Result<Option<StandaloneRetryBase>, ManagerOpError> {
        self.standalone_retry_base_for(ports, item_id, directory, None, true)
            .await
    }

    pub async fn standalone_retry_base_for(
        &self,
        ports: &dyn WorkPorts,
        item_id: Option<&str>,
        directory: &str,
        continue_from: Option<&str>,
        look_back: bool,
    ) -> Result<Option<StandaloneRetryBase>, ManagerOpError> {
        let control = crate::worktree::RetryPreservationControl::new();
        #[cfg(any(test, feature = "test-support"))]
        let control = self
            .retry_preservation_control
            .lock()
            .unwrap()
            .clone()
            .unwrap_or(control);
        self.standalone_retry_base_with_control_for(
            ports,
            item_id,
            directory,
            control,
            continue_from,
            look_back,
        )
        .await
    }

    #[cfg(any(test, feature = "test-support"))]
    pub async fn standalone_retry_base_with_control(
        &self,
        ports: &dyn WorkPorts,
        item_id: Option<&str>,
        directory: &str,
        control: Arc<crate::worktree::RetryPreservationControl>,
    ) -> Result<Option<StandaloneRetryBase>, ManagerOpError> {
        self.standalone_retry_base_with_control_for(ports, item_id, directory, control, None, true)
            .await
    }

    fn retry_source(
        &self,
        item_id: &str,
        continue_from: Option<&str>,
        look_back: bool,
    ) -> Result<Option<(Vec<String>, ManagerTaskRecord, StandaloneRetryPolicy)>, ManagerOpError>
    {
        if self
            .ctx
            .store
            .work_item_campaign(item_id)
            .map_err(ManagerOpError::store)?
            .is_some()
        {
            return Ok(None);
        }
        let executions = self
            .ctx
            .store
            .executions(item_id)
            .map_err(ManagerOpError::store)?;
        let Some(task_id) = continue_from.or_else(|| executions.last().map(String::as_str)) else {
            return Ok(None);
        };
        let previous = self
            .ctx
            .store
            .get_task(task_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| {
                ManagerOpError::store(format!("previous execution {task_id} is missing"))
            })?;
        let policy =
            self.standalone_retry_policy(item_id, &previous, look_back && continue_from.is_none())?;
        let policy = if continue_from.is_some() {
            policy.continued_by_owner()
        } else {
            policy
        };
        Ok(Some((executions, previous, policy)))
    }

    pub async fn standalone_retry_base_with_control_for(
        &self,
        ports: &dyn WorkPorts,
        item_id: Option<&str>,
        directory: &str,
        control: Arc<crate::worktree::RetryPreservationControl>,
        continue_from: Option<&str>,
        look_back: bool,
    ) -> Result<Option<StandaloneRetryBase>, ManagerOpError> {
        let Some(item_id) = item_id else {
            return Ok(None);
        };
        let Some((executions, _, policy)) = self.retry_source(item_id, continue_from, look_back)?
        else {
            return Ok(None);
        };
        let task_id = policy.previous.as_str();
        let Some(guard) = ports.claim_named_worktree_op_slot(task_id, "preserve standalone retry")
        else {
            return Err(ManagerOpError::invalid(
                ports.worktree_op_busy_reason(task_id),
            ));
        };
        guard.set_retry_preservation(Arc::clone(&control));
        let previous = self
            .ctx
            .store
            .get_task(task_id)
            .map_err(|error| ManagerOpError::store(error.to_string()))?
            .ok_or_else(|| {
                ManagerOpError::store(format!("previous execution {task_id} is missing"))
            })?;
        let first_execution = if executions.first().is_some_and(|first| first == task_id) {
            Some(previous.clone())
        } else {
            executions
                .first()
                .map(|first| {
                    self.ctx
                        .store
                        .get_task(first)
                        .map_err(ManagerOpError::store)
                })
                .transpose()?
                .flatten()
        };
        // The work item retains a named base for retries that have no dispatch record
        // (for example, a launch refused before its first worktree was planned).
        let item_base = self
            .ctx
            .store
            .get_item(item_id)
            .map_err(ManagerOpError::store)?
            .and_then(|item| item.run_defaults)
            .and_then(|defaults| {
                defaults
                    .get("base")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|base| !base.is_empty())
                    .map(str::to_owned)
            });
        // A fresh retry only pins its base when the item was minted with one. Use
        // the first execution's resolved commit when available; otherwise keep the
        // original ref so Git can resolve it or refuse by name.
        let first_dispatch_base = first_execution
            .as_ref()
            .and_then(parse_worktree)
            .map(|worktree| worktree.base_sha)
            .filter(|base| !base.trim().is_empty());
        let fresh_base = item_base.map(|minted_ref| first_dispatch_base.unwrap_or(minted_ref));
        let task_id = task_id.to_owned();
        let reference = parse_worktree(&previous)
            .and_then(|worktree| {
                crate::worktree::confirmed_reclaimed_delivery_ref(&worktree, &task_id)
            })
            .unwrap_or_else(|| "none".into());
        if !policy.preserve {
            return Ok(Some(StandaloneRetryBase {
                recovery: reference,
                tip: Err(policy.reason.into()),
                dispatch_base: None,
                fresh_base,
                policy,
                requested_base_fresh: false,
                tip_changes_no_files: false,
                dispatch_base_fresh: false,
            }));
        }
        let Some(worktree) = parse_worktree(&previous) else {
            if continue_from.is_some() {
                return Err(crate::continue_from::missing_saved_work(&task_id));
            }
            if policy.blocked_commitless {
                return Err(ManagerOpError::invalid(format!("retry_preservation_failed: previous execution {task_id} has no recorded worktree; previous attempt retained. Recovery: {reference}")));
            }
            return Ok(Some(StandaloneRetryBase {
                recovery: format!("{reference} (attempt {task_id}; worktree metadata unavailable)"),
                tip: Err("previous attempt has no recorded worktree".into()),
                dispatch_base: None,
                fresh_base,
                policy,
                requested_base_fresh: false,
                tip_changes_no_files: false,
                dispatch_base_fresh: false,
            }));
        };
        let recovery_location = format!(
            "in {}; task branch {}; worktree {}",
            worktree.repo_root, worktree.branch, worktree.path
        );
        let dispatch_base = Some(worktree.base_sha.clone());
        let had_checkout = std::path::Path::new(&worktree.path).exists();
        let directory = directory.to_string();
        let recorded_root = worktree.repo_root.clone();
        let store = Arc::clone(&self.ctx.store);
        let reviewed_attempt = previous.clone();
        let (tip, tip_changes_no_files) = tokio::task::spawn_blocking(move || {
            // Keep reclaim and revival out until the snapshot and its retention ref are durable.
            let _guard = guard;
            let result = loop {
                let result =
                    crate::worktree::preserve_retry_tip(&worktree, &task_id, &directory, &control);
                if result
                    .as_ref()
                    .err()
                    .is_some_and(|error| error.starts_with("hydration comparison deferred:"))
                {
                    // Save size/mtime after bytes match the hydration digest,
                    // so later passes skip rehashing verified copies. Yield
                    // CPU between the bounded passes before snapshotting again.
                    std::thread::sleep(Duration::from_millis(100));
                    continue;
                }
                break result;
            };
            if let Ok(preserved) = &result {
                crate::worktree_runtime::record_interrupted_retry_preservation(
                    store.as_ref(),
                    &reviewed_attempt,
                    &preserved.tip,
                    now_ms(),
                );
            }
            // An unreadable tree keeps the previous behaviour: the preserved tip is continued.
            let unchanged = result.as_ref().ok().is_some_and(|preserved| {
                crate::worktree::tip_changes_no_files(
                    &worktree.repo_root,
                    &worktree.base_sha,
                    &preserved.tip,
                )
                .unwrap_or(false)
            });
            (result, unchanged)
        })
        .await
        .map_err(|error| ManagerOpError::store(error.to_string()))?;
        let reference = parse_worktree(&previous)
            .and_then(|worktree| {
                crate::worktree::confirmed_reclaimed_delivery_ref(
                    &worktree,
                    &previous.background_task_id,
                )
            })
            .unwrap_or_else(|| "none".into());
        let recovery = format!("{reference} {recovery_location}");
        // A deadline failure must not silently launch a fresh retry that loses continuity.
        if let Err(error) = &tip {
            if continue_from.is_some()
                && error.starts_with("previous attempt does not resolve to a commit:")
            {
                return Err(crate::continue_from::missing_saved_work(&policy.previous));
            }
            if continue_from.is_some()
                || policy.blocked_commitless
                || had_checkout
                || error.starts_with("retry preservation timed out")
            {
                let remedy = if error == "previous attempt belongs to a different Git repository" {
                    format!("To carry the retained attempt, confirm its repository owns this leaf, then use work(action=\"run\", id=\"{item_id}\", root={})", json!(recorded_root))
                } else {
                    format!("Inspect work(action=\"show\", id=\"{item_id}\") and resolve the reported preservation failure before retrying")
                };
                return Err(ManagerOpError::invalid(format!("retry_preservation_failed: {error}; previous attempt retained. Recovery: {recovery}. {remedy}")));
            }
        }
        Ok(Some(StandaloneRetryBase {
            recovery,
            tip,
            dispatch_base,
            fresh_base,
            policy,
            requested_base_fresh: false,
            tip_changes_no_files,
            dispatch_base_fresh: false,
        }))
    }

    pub fn worker_liveness_for_task(
        &self,
        task: &ManagerTaskRecord,
        now: i64,
    ) -> crate::task_lifecycle::worker_visibility::WorkerLiveness {
        let progress = task
            .progress_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok());
        self.worker_liveness_for_task_from(task, now, progress.as_ref())
    }

    pub(crate) fn worker_liveness_for_task_from(
        &self,
        task: &ManagerTaskRecord,
        now: i64,
        progress: Option<&Value>,
    ) -> crate::task_lifecycle::worker_visibility::WorkerLiveness {
        let candidacy = task.session_id.as_deref().and_then(|session_id| {
            crate::session_lock!(self.candidacy, Candidacy)
                .get(session_id)
                .cloned()
        });
        // Snapshot liveness reads no host transcript: activity comes from the live
        // candidacy, else the task's progress record.
        let mut liveness =
            crate::task_lifecycle::worker_visibility::liveness_from_parts_with_progress(
                task,
                candidacy.as_ref(),
                now,
                self.no_edits_since_launch_after_ms
                    .load(std::sync::atomic::Ordering::Relaxed),
                progress,
            );
        // A held ask survives core restarts, unlike the in-memory stream-event snapshot.
        if liveness.running_tool.is_none() {
            if let Ok(Some(started)) = self
                .ctx
                .store
                .held_worker_ask_started_at(&task.background_task_id)
            {
                liveness.running_tool = Some(("ask".into(), started));
            }
        }
        if runs_on_llm_runner(task) {
            let state = parse_llm_runner_run_state(task);
            let activity = self.runner_control_at(task, &state).unwrap_or(0).max(
                self.ctx
                    .store
                    .task_run_heartbeat(&task.background_task_id)
                    .ok()
                    .flatten()
                    .and_then(|beat| beat.last_active_status_at)
                    .unwrap_or(0),
            );
            if activity > liveness.last_activity_ms {
                liveness.last_activity_ms = activity;
                liveness.source = "broca";
            }
        }
        // Terminal candidacy is intentionally evicted. A later declaration is the
        // durable watermark that another transcript generation completed, so its
        // eviction must not move the public activity clock back to the first run.
        if let Ok(Some(result)) = self.ctx.store.get_result(&task.background_task_id) {
            if result.snapshotted_at > liveness.last_activity_ms {
                liveness.last_activity_ms = result.snapshotted_at;
                liveness.source = "transcript";
            }
        }
        liveness
    }

    /// Terminalize an unserved launch whose create never bound a session within the timeout.
    /// A task that already has a session is served (even if slow) and is left alone.
    pub async fn run_unbound_launch_timeout_from(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        tasks: &[impl std::borrow::Borrow<ManagerTaskRecord>],
        now: i64,
    ) -> usize {
        let timeout_ms = ports
            .unbound_launch_timeout_ms()
            .load(std::sync::atomic::Ordering::Relaxed);
        let mut timed_out = 0;
        for task in tasks.iter().map(std::borrow::Borrow::borrow) {
            if task.session_id.as_deref().is_some_and(|id| !id.is_empty()) {
                continue;
            }
            if task
                .task_state
                .as_deref()
                .is_some_and(is_terminal_state_token)
            {
                continue;
            }
            if self
                .starts_in_flight
                .lock()
                .expect("starts_in_flight poisoned")
                .contains(&task.background_task_id)
            {
                continue;
            }
            // A task still in the slot queue has not been offered to any executor: it is
            // waiting for a concurrency slot on its model, which is a named, self-clearing
            // wait (the promote pass starts it when a sibling frees the slot). Counting
            // that wait as "no executor served the launch" would fail a task that is only
            // queued behind its siblings and tell its owner that no executor runs. The timeout clocks from the moment the task leaves
            // the queue with a slot.
            if self
                .queued
                .lock()
                .expect("queued poisoned")
                .contains_key(&task.background_task_id)
            {
                continue;
            }
            let age_anchor = self
                .launch_started_at
                .lock()
                .expect("launch_started_at poisoned")
                .get(&task.background_task_id)
                .copied()
                .unwrap_or_else(|| task.queued_at.unwrap_or(task.time_created));
            if now.saturating_sub(age_anchor) < timeout_ms {
                continue;
            }
            if self
                .fail_unbound_task(
                    ports.as_ref(),
                    &task.background_task_id,
                    "launch_unbound_timeout",
                    &crate::task_lifecycle::worker_visibility::unbound_launch_wake_detail(
                        timeout_ms,
                    ),
                )
                .await
            {
                timed_out += 1;
            }
        }
        timed_out
    }
}

/// The refusal code of a launch made while the launch hold is in place.
pub const LAUNCHES_HELD: &str = "launches_held";
/// The refusal of a retry from a Fonso that doesn't own the work item.
pub const RETRY_NOT_OWNER: &str = r#"Another Fonso started this work, so only that Fonso can retry it. To do the work yourself, start it as new work with work(action="run") and a prompt, without this id."#;
