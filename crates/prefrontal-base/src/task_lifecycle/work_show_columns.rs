use prefrontal_core::manager::task_record::ManagerTaskRecord;
use serde::de::DeserializeOwned;
use serde_json::Value;

pub(super) struct ExecutionColumns {
    pub routing: Option<Value>,
    pub progress: Option<Value>,
    pub worktree: Option<crate::worktree::TaskWorktree>,
}

#[cfg(test)]
thread_local! {
    static DECODES: std::cell::Cell<[usize; 3]> = const { std::cell::Cell::new([0; 3]) };
}

fn decode<T: DeserializeOwned>(raw: Option<&str>, _column: usize) -> Option<T> {
    let raw = raw?;
    #[cfg(test)]
    DECODES.with(|counts| {
        let mut current = counts.get();
        current[_column] += 1;
        counts.set(current);
    });
    serde_json::from_str(raw).ok()
}

impl ExecutionColumns {
    pub fn read(task: Option<&ManagerTaskRecord>) -> Self {
        Self {
            routing: decode(task.and_then(|task| task.routing_json.as_deref()), 0),
            progress: decode(task.and_then(|task| task.progress_json.as_deref()), 1),
            worktree: decode(task.and_then(|task| task.worktree_json.as_deref()), 2),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn execution_columns_decode_once_and_preserve_field_projections() {
        let task = ManagerTaskRecord {
            routing_json: Some(json!({"routeSwitches":[{"id":"prior"}],"modelPin":{"variant":"small"},"providerPolicyRetry":{"count":1},"requirements":["text"]}).to_string()),
            progress_json: Some(json!({"startupSteers":[{"effectId":"e"}],"follow_up_failure":{"reason":"stopped"},"deliveryDisposition":{"observedAt":1},"brocaInterruptResume":{"count":u64::MAX},"brocaDigest":{"pending":[{"key":"k","line":"hiccup","at":1}]}}).to_string()),
            worktree_json: Some(json!({"path":"/", "repoRoot":"/", "branch":"branch", "baseSha":"abc"}).to_string()),
            ..Default::default()
        };
        DECODES.with(|counts| counts.set([0; 3]));
        let columns = ExecutionColumns::read(Some(&task));
        assert_eq!(
            columns.routing.as_ref().unwrap()["modelPin"]["variant"],
            "small"
        );
        assert_eq!(
            columns.progress.as_ref().unwrap()["follow_up_failure"]["reason"],
            "stopped"
        );
        assert_eq!(columns.worktree.as_ref().unwrap().branch, "branch");
        assert_eq!(
            crate::task_lifecycle::broca_resume::broca_interrupt_resume_state_from(
                columns.progress.as_ref()
            )
            .count,
            u32::MAX
        );
        let mut projected = json!({});
        crate::task_lifecycle::execution_facts::add_routing_facts_from(
            &mut projected,
            &task,
            columns.routing.as_ref(),
        );
        let mut original = json!({});
        crate::task_lifecycle::execution_facts::add_routing_facts(&mut original, &task);
        assert_eq!(projected, original);
        assert_eq!(
            crate::task_lifecycle::work_session_items::broca_recovery_history_from(
                columns.progress.as_ref()
            ),
            crate::task_lifecycle::work_session_items::broca_recovery_history(
                task.progress_json.as_deref()
            )
        );
        assert_eq!(
            crate::task_lifecycle::work_delivery_items::startup_steers_for_show_from(
                &task,
                columns.progress.as_ref()
            ),
            crate::task_lifecycle::work_delivery_items::startup_steers_for_show(&task)
        );
        DECODES.with(|counts| assert_eq!(counts.get(), [1, 1, 1]));

        let malformed = ManagerTaskRecord {
            routing_json: Some("{".into()),
            progress_json: Some("{".into()),
            worktree_json: Some("{".into()),
            ..Default::default()
        };
        DECODES.with(|counts| counts.set([0; 3]));
        let columns = ExecutionColumns::read(Some(&malformed));
        assert!(
            columns.routing.is_none() && columns.progress.is_none() && columns.worktree.is_none()
        );
        DECODES.with(|counts| assert_eq!(counts.get(), [1, 1, 1]));
    }
}
