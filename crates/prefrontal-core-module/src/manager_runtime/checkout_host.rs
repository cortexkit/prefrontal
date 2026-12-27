use super::ManagerRuntime;
use crate::clock::now_ms;
use crate::task_lifecycle::work_delivery_items::QueuedTask;
use crate::task_lifecycle::work_prompt_items::TransitionResult;
use prefrontal_base::checkouts::host::CheckoutHost;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_state::TaskTransitionEvent;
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
}
