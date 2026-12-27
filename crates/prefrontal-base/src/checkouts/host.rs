use std::path::Path;

#[async_trait::async_trait]
pub trait CheckoutHost: Send + Sync {
    /// Return the one-minute load so upkeep can defer audits and refills on a busy host.
    fn host_load_1m(&self) -> f64;

    /// Apply a project's settings before reserving a slot for its checkout.
    async fn serve_pool_project_config(&self, root: &Path, project_id: &str) -> bool;

    /// Return a task whose pool acquisition was interrupted before launch to the work queue.
    async fn requeue_pool_task(&self, task_id: &str);
}
