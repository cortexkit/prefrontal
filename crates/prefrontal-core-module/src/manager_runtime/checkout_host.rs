use super::{ManagerRuntime, WorktreeMaterialization, WorktreeMaterializeError, WorktreeOpGuard};
use crate::clock::now_ms;
use crate::op_error::ManagerOpError;
use crate::task_lifecycle::work_delivery_items::{
    parent_wake_provider_for_task, PromptSessionStatus, QueuedTask,
};
use crate::task_lifecycle::work_prompt_items::TransitionResult;
use crate::worktree::{LaunchMemo, TaskWorktree, WorktreesConfig};
use crate::worktree_runtime::WorktreeReadinessMode;
use prefrontal_base::checkouts::host::CheckoutHost;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
use serde_json::{json, Value};
use std::path::Path;

#[async_trait::async_trait]
impl CheckoutHost for ManagerRuntime {
    fn host_load_1m(&self) -> f64 {
        ManagerRuntime::host_load_1m(self)
    }

    async fn serve_pool_project_config(&self, root: &Path, project_id: &str) -> bool {
        self.serve_core_config_project(Some(root), Some(project_id))
            .await
            .is_ok()
    }

    async fn requeue_pool_task(&self, task_id: &str) {
        if matches!(
            self.work
                .transition_task(
                    self.work_context().ports,
                    task_id,
                    TaskTransitionEvent::CreateNotSentRollback,
                    |_u| {}
                )
                .await,
            Ok(TransitionResult::Applied)
        ) {
            if let Ok(Some(task)) = self.store.get_task(task_id) {
                self.work.queued.lock().expect("queued poisoned").insert(
                    task_id.to_string(),
                    QueuedTask::from_record(&task, now_ms()),
                );
            }
        }
    }

    async fn revalidate_task_root(
        &self,
        task: &ManagerTaskRecord,
        mode: WorktreeReadinessMode,
    ) -> Result<(), ManagerOpError> {
        self.work
            .revalidate_task_root_for_readiness(task, mode)
            .await
    }

    async fn preparation_project_settings(&self, root: &Path) -> Option<Value> {
        self.core_ctx
            .core_config
            .delivered_or_standalone(root, &mut Default::default())
            .await
    }

    fn completed_create_session_id(&self, task_id: &str) -> Result<Option<String>, ManagerOpError> {
        self.work.completed_create_session_id(task_id)
    }

    fn worker_is_paused(&self, task_id: &str) -> bool {
        self.work.worker_is_paused(task_id)
    }

    async fn prompt_session_status(&self, task: &ManagerTaskRecord) -> PromptSessionStatus {
        self.work
            .prompt_session_status(self.work_context().ports, task)
            .await
    }

    /// Stable source keys deduplicate retention notices across reclaim passes and restarts.
    async fn post_worktree_retention_notice(&self, task_id: &str, effect_id: String, text: String) {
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
        crate::inbox::family_f::post(
            self.store.as_ref(),
            "worktree_retention_notice",
            &effect_id,
            Some(task_id),
            parent_session_id,
            &payload,
            now_ms(),
        );
    }
}

impl ManagerRuntime {
    pub async fn materialize_pending_worktree(
        &self,
        task_id: &str,
    ) -> Result<WorktreeMaterialization, WorktreeMaterializeError> {
        self.checkouts
            .materialize_pending_worktree(self, task_id)
            .await
    }

    pub async fn acquire_pool_worktree(
        &self,
        task: &ManagerTaskRecord,
        planned: &TaskWorktree,
        cfg: &WorktreesConfig,
        task_guard: WorktreeOpGuard,
        launch: &LaunchMemo,
    ) -> Result<(Option<TaskWorktree>, Option<WorktreeOpGuard>), WorktreeMaterializeError> {
        self.checkouts
            .acquire_pool_worktree(task, planned, cfg, task_guard, launch)
            .await
    }

    pub async fn worktree_runtime_materialize_pending_worktree(
        &self,
        task_id: &str,
    ) -> Result<WorktreeMaterialization, WorktreeMaterializeError> {
        self.materialize_pending_worktree(task_id).await
    }

    pub fn claim_hydration_refusal_log(&self, task_id: &str) -> bool {
        self.checkouts.claim_hydration_refusal_log(task_id)
    }
}
