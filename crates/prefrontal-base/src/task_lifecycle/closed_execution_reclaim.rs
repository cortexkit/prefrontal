use crate::clock::now_ms;
use crate::op_error::ManagerOpError;
use crate::task_lifecycle::work_ports::WorkPorts;
use crate::task_lifecycle::work_prompt_items::{is_terminal_state_token, CANCEL_REPLY_BUDGET_MS};
use crate::task_lifecycle::work_service::WorkService;
use crate::worktree::task_checkout::parse_worktree;
use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::MODULE_ID;
use serde_json::{json, Value};
use std::path::Path;
use std::sync::Arc;

impl WorkService {
    pub(super) async fn close_older_executions(&self, ports: &dyn WorkPorts, closing: &str) {
        let executions = match self.ctx.store.older_executions_of_closed_item(closing) {
            Ok(executions) => executions,
            Err(error) => {
                eprintln!("[{MODULE_ID}] older execution lookup for {closing}: {error}");
                return;
            }
        };
        let service = Arc::new(self.clone());
        for task_id in executions {
            if let Err(error) = service
                .cancel_op_with_reply_budget(
                    ports.clone_work_ports(),
                    json!({"backgroundTaskId": task_id}),
                    CANCEL_REPLY_BUDGET_MS,
                )
                .await
            {
                eprintln!(
                    "[{MODULE_ID}] older execution close-out for {task_id}: {}",
                    error.message
                );
            }
        }
    }

    pub(super) async fn reclaim_named_closed_execution(
        &self,
        ports: Arc<dyn WorkPorts>,
        task: &ManagerTaskRecord,
        reply_budget_ms: u64,
    ) -> Result<Value, ManagerOpError> {
        let task_id = &task.background_task_id;
        if !ports
            .clone()
            .stop_cancelled_scope(task_id, reply_budget_ms)
            .await?
            || !self
                .ctx
                .store
                .closed_execution_stop_confirmed(task_id)
                .map_err(ManagerOpError::store)?
        {
            return Ok(crate::task_lifecycle::work_service_cancel::pending_reply(
                task_id,
            ));
        }
        let scheduled = self.schedule_closed_execution_reclaim(ports.as_ref(), task)?;
        Ok(
            json!({"ok": true, "backgroundTaskId": task_id, "worktreeRemovalScheduled": scheduled,
            "transition": if scheduled { "reclaim_scheduled" } else { "noop_already_terminal" },
            "state": task.task_state.as_ref().unwrap_or(&task.status_snapshot)}),
        )
    }

    pub fn schedule_closed_execution_reclaim(
        &self,
        ports: &dyn WorkPorts,
        task: &ManagerTaskRecord,
    ) -> Result<bool, ManagerOpError> {
        let store = &self.ctx.store;
        let task_id = &task.background_task_id;
        let Some(worktree) = parse_worktree(task) else {
            return Ok(false);
        };
        let _folder = crate::worktree_runtime::janitor::project_io::enter(&worktree.path);
        if !is_terminal_state_token(task.task_state.as_deref().unwrap_or(&task.status_snapshot))
            || !store
                .closed_execution_stop_confirmed(task_id)
                .map_err(ManagerOpError::store)?
            || self.worker_is_paused(task_id)
            || crate::worktree_runtime::service_items::worktree_recovery_blocks_removal(
                store,
                task,
                now_ms(),
            )
            || crate::worktree_runtime::service_items::uncarried_files_retain_checkout(store, task)
            || !Path::new(&worktree.path)
                .try_exists()
                .map_err(ManagerOpError::store)?
        {
            return Ok(false);
        }
        if task.finalized_at.is_none() {
            if !store
                .latch_closed_older_execution(task_id, task.row_version, now_ms())
                .map_err(ManagerOpError::store)?
            {
                return Ok(false);
            }
            if let Some(session) = task.session_id.as_deref() {
                crate::persona::role::pin::store::release_spawn_session(session);
            }
            crate::scope_owner::scope_set_changed();
            let _ = prefrontal_core::ask::store::AskStore::mark_canceled_for_task(
                store.as_ref(),
                task_id,
                now_ms(),
            );
        }
        ports.schedule_worktree_removal(
            task_id,
            worktree,
            task.worktree_version,
            true,
            "discarded-older-execution",
        );
        Ok(true)
    }
}
