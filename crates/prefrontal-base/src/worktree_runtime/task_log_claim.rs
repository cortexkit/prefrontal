//! Once-per-task warning claims, kept in the task's progress record. Expanded
//! inside `worktree_runtime_methods!`.

#[macro_export]
macro_rules! worktree_task_log_claim_methods {
    () => {
        /// Persist the log claim so repeated readiness checks and process restarts
        /// cannot print the same task's refused input list again.
        pub fn claim_hydration_refusal_log(&self, task_id: &str) -> bool {
            self.claim_worktree_warning_log(task_id, "internalDocInputRefusalLogged")
        }

        fn claim_worktree_warning_log(&self, task_id: &str, key: &str) -> bool {
            for _ in 0..3 {
                let Ok(Some(task)) = self.store.get_task(task_id) else {
                    return false;
                };
                let mut progress = task
                    .progress_json
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
                    .filter(Value::is_object)
                    .unwrap_or_else(|| json!({}));
                if progress[key] == true {
                    return false;
                }
                progress[key] = json!(true);
                match self.store.update_task_state(
                    task_id,
                    &TaskStateUpdate {
                        progress_json: Some(progress.to_string()),
                        ..Default::default()
                    },
                    task.row_version,
                    now_ms(),
                ) {
                    Ok(TaskCasOutcome::Applied { .. }) => return true,
                    Ok(TaskCasOutcome::Lost) => continue,
                    Err(_) => return false,
                }
            }
            false
        }
    };
}
