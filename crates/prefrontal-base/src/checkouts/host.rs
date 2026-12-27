use crate::op_error::ManagerOpError;
use crate::task_lifecycle::work_delivery_items::PromptSessionStatus;
use crate::worktree_runtime::WorktreeReadinessMode;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde_json::Value;
use std::path::Path;

#[async_trait::async_trait]
pub trait CheckoutHost: Send + Sync {
    /// Return the one-minute load so upkeep can defer audits and refills on a busy host.
    fn host_load_1m(&self) -> f64;

    /// Apply a project's settings before reserving a slot for its checkout.
    async fn serve_pool_project_config(&self, root: &Path, project_id: &str) -> bool;

    /// Return a task whose pool acquisition was interrupted before launch to the work queue.
    async fn requeue_pool_task(&self, task_id: &str);

    /// Check the task's recorded root against current project policy before making or repairing its checkout.
    async fn revalidate_task_root(
        &self,
        task: &ManagerTaskRecord,
        mode: WorktreeReadinessMode,
    ) -> Result<(), ManagerOpError>;

    /// Read the delivered or standalone project settings for hydration and preparation.
    async fn preparation_project_settings(&self, root: &Path) -> Option<Value>;

    /// Read the session id from a completed create intent, including before the task is bound.
    fn completed_create_session_id(&self, task_id: &str) -> Result<Option<String>, ManagerOpError>;

    /// Read the worker's owner-pause state before attempting finalized cleanup.
    fn worker_is_paused(&self, task_id: &str) -> bool;

    /// Ask the recorded session's owner for its current status before reclaiming a detached checkout.
    async fn prompt_session_status(&self, task: &ManagerTaskRecord) -> PromptSessionStatus;

    /// Route a checkout retention notice to the task's parent using its stable source key.
    async fn post_worktree_retention_notice(&self, task_id: &str, effect_id: String, text: String);
}
