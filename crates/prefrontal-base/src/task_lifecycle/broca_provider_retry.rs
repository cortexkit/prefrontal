use super::work_recovery_items::ProgressEdit;
use super::work_service::WorkService;
use super::work_session_items::write_progress_key;
pub use crate::broca_provider_retry::*;
use crate::work_run_state::parse_llm_runner_run_state;
use prefrontal_core::manager::task_record::ManagerTaskRecord;

impl WorkService {
    pub(crate) fn reset_broca_provider_retry_after_completion(
        &self,
        task: &ManagerTaskRecord,
        run: &str,
        now: i64,
    ) {
        if !broca_provider_retry(task).reset_after_progress(run) {
            return;
        }
        self.update_progress_with_retry(&task.background_task_id, now, |fresh| {
            if fresh.task_state.as_deref() != Some("running")
                || fresh.session_id != task.session_id
                || parse_llm_runner_run_state(fresh).status_run_id() != Some(run)
            {
                return ProgressEdit::Done(());
            }
            let mut retry = broca_provider_retry(fresh);
            if !retry.reset_after_progress(run) {
                return ProgressEdit::Done(());
            }
            let progress = write_progress_key(
                fresh.progress_json.as_deref(),
                BROCA_PROVIDER_RETRY_KEY,
                Some(serde_json::json!(retry)),
            );
            ProgressEdit::progress(progress, ())
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn provider_error_detail_keeps_only_safe_code_tokens() {
        let longest_token = "X".repeat(64);
        let too_long = "X".repeat(65);
        for (code, expected) in [
            ("ModelDeprecated", "ModelDeprecated"),
            ("Provider._-123", "Provider._-123"),
            (longest_token.as_str(), longest_token.as_str()),
            ("vendor text", "unknown"),
            ("vendor<text", "unknown"),
            ("ModelDeprecated ", "unknown"),
            ("déprécié", "unknown"),
            (too_long.as_str(), "unknown"),
        ] {
            let error = BrocaProviderError::from_wire(&serde_json::json!({"provider_code":code}));
            assert_eq!(
                error.detail(),
                format!("provider code {expected}"),
                "{code:?}"
            );
        }
    }
}
