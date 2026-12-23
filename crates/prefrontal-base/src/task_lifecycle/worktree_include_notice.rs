use super::{
    work_delivery_items::parent_wake_provider_for_task, work_ports::WorkPorts,
    work_service::WorkService,
};
use crate::worktree::worktree_include::Hydration;
use prefrontal_core::manager::ManagerTaskStore;
use serde_json::json;
use std::sync::Arc;
use tokio::sync::oneshot::{self, error::TryRecvError};

pub type ReplySender = oneshot::Sender<Option<Hydration>>;

impl WorkService {
    pub(super) fn worktree_include_reply_notice(
        self: &Arc<Self>,
        ports: Arc<dyn WorkPorts>,
        task_id: &str,
        mut receiver: oneshot::Receiver<Option<Hydration>>,
        selection_notice: Option<String>,
    ) -> Option<String> {
        match receiver.try_recv() {
            Ok(report) => return report.map(|report| report.notice().to_owned()),
            Err(TryRecvError::Closed) => return selection_notice,
            Err(TryRecvError::Empty) => {}
        }
        // The launch reply cannot outwait preparation. If it returns before the
        // copy finishes, forward actual copy problems to the parent session's inbox.
        let service = Arc::clone(self);
        let task_id = task_id.to_owned();
        tokio::spawn(async move {
            if let Ok(Some(report)) = receiver.await {
                service.post_worktree_include_copy_notice(ports.as_ref(), &task_id, &report);
            }
        });
        selection_notice
    }

    pub(super) fn post_worktree_include_copy_notice(
        &self,
        ports: &dyn WorkPorts,
        task_id: &str,
        report: &Hydration,
    ) {
        let Some(detail) = report.copy_failure_notice() else {
            return;
        };
        let Ok(Some(task)) = self.ctx.store.get_task(task_id) else {
            return;
        };
        let Some(parent) = task
            .parent_session_id
            .as_deref()
            .filter(|id| !id.is_empty())
        else {
            return;
        };
        if parent_wake_provider_for_task(&task).is_none() {
            return;
        }
        let (target_is_subagent, transport) =
            match ports.classify_prompt_target(parent, Some(&task)) {
                Ok(route) => route,
                Err(error) => {
                    ports.log_prompt_target_classification_skip(
                        "worktree include copy notice",
                        parent,
                        &error,
                    );
                    return;
                }
            };
        let text = format!(
            "Worker {task_id} started, but some files listed in .worktreeinclude weren't copied into its checkout:\n\n{detail}"
        );
        let payload = json!({
            "target_session_id": parent,
            "no_reply": true,
            "source_task_id": task_id,
            "transport": transport,
            "target_is_subagent": target_is_subagent,
            "resolve_prompt_context": true,
            "agent": task.parent_agent,
            "parts": [{"type": "text", "text": text}],
        });
        // This reports one launch, not an individual run of its worker session.
        crate::inbox::family_f::post(
            self.ctx.store.as_ref(),
            "worktree_include_copy_notice",
            task_id,
            None,
            parent,
            &payload,
            crate::clock::now_ms(),
        );
    }
}
