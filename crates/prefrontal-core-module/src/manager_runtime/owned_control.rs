use super::{heap_future, ManagerOpError, ManagerRuntime};
use crate::worktree::{task_checkout_is_missing, TaskWorktree};
use crate::worktree_runtime::{worktree_readiness_error, WorktreeReadinessMode};
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::Value;
use std::{sync::Arc, time::Instant};

impl ManagerRuntime {
    /// The work tool has checked the caller's live authority. Re-read the task
    /// under the operation guard before restoring a missing checkout for input copy.
    pub async fn prepare_missing_prompt_checkout_admitted(
        &self,
        task_id: &str,
        parent_session: &str,
        deadline: Instant,
    ) -> Result<String, ManagerOpError> {
        let guard = self
            .wait_for_worktree_op(task_id, deadline)
            .await
            .map_err(worktree_readiness_error)?;
        let read_task = || {
            self.store
                .get_task(task_id)
                .map_err(ManagerOpError::store)?
                .filter(|task| task.parent_session_id.as_deref() == Some(parent_session))
                .ok_or_else(|| {
                    worktree_readiness_error("the task is no longer visible to this session".into())
                })
        };
        let task = read_task()?;
        if task.finalized_at.is_some()
            || !self
                .store
                .execution_has_open_work_item(task_id)
                .map_err(ManagerOpError::store)?
        {
            return Err(worktree_readiness_error(
                "the worker is no longer attached to an open item".into(),
            ));
        }
        let raw = task.worktree_json.as_deref().ok_or_else(|| {
            worktree_readiness_error("the task no longer has a checkout record".into())
        })?;
        let worktree: TaskWorktree = serde_json::from_str(raw).map_err(ManagerOpError::store)?;
        if worktree.pending_create || !task_checkout_is_missing(&worktree.path) {
            return Ok(raw.to_owned());
        }
        if let Some(reason) = heap_future(|| {
            self.ensure_worktree_ready_detail_held(
                &task,
                &guard,
                WorktreeReadinessMode::ExistingWorker,
            )
        })
        .await
        {
            return Err(worktree_readiness_error(reason));
        }
        read_task()?.worktree_json.ok_or_else(|| {
            worktree_readiness_error("the task no longer has a checkout record".into())
        })
    }

    /// The caller has already checked the live route and the worker's owner.
    pub async fn dispatch_admitted_worker_control(
        self: &Arc<Self>,
        method: &str,
        mut params: Value,
    ) -> Result<Value, ManagerOpError> {
        match method {
            "manager.pause" => {
                heap_future(|| self.work.pause_worker_admitted(self.work_context(), params)).await
            }
            "manager.resume" => {
                heap_future(|| {
                    self.work
                        .resume_worker_admitted(self.owned_work_context(), params)
                })
                .await
            }
            "manager.prompt" => {
                if let Some(object) = params.as_object_mut() {
                    object.remove("permissionNotice");
                }
                heap_future(|| {
                    self.work
                        .task_lifecycle_prompt_admitted(self.owned_work_ports(), params)
                })
                .await
            }
            _ => unreachable!("only pause, resume and prompt use the admitted worker control path"),
        }
    }
}
