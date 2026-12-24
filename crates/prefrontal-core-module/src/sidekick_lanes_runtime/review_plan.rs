use super::{lane_plan, BrocaLanesBackend};
use crate::fetch_plan::plan::RunnerCapabilities;
use crate::llm_runner_consumer::{LlmRunnerConsumer, LlmRunnerConsumerError};
use cortexkit_role_llm_runner::{errors, ops};

impl BrocaLanesBackend {
    pub(super) async fn review_reader_plan(
        &self,
        consumer: &LlmRunnerConsumer,
        session: &str,
    ) -> Option<lane_plan::ComposedLane> {
        if !consumer.app_readers_advertised().await {
            return None;
        }
        let runner = RunnerCapabilities {
            declares_app_readers: true,
            ..Default::default()
        };
        match self
            .lane_modules()
            .await
            .map_err(|error| error.message)
            .and_then(|modules| {
                lane_plan::compose_review(&modules, runner, false)
                    .map(lane_plan::LaneDraft::build)
                    .transpose()
                    .map_err(|error| error.to_string())
            }) {
            Ok(plan) => plan,
            Err(error) => {
                tracing::warn!(session, %error, "could not compose the sidekick review's read grant; sending without a plan");
                None
            }
        }
    }
}

/// Only retry with different bytes when the runner refused plan admission
/// before writing anything. A transport failure may hide an accepted send.
pub(super) fn refused(error: &LlmRunnerConsumerError) -> Option<&str> {
    let LlmRunnerConsumerError::Module {
        method,
        code,
        detail,
        ..
    } = error
    else {
        return None;
    };
    let plan_field = detail.as_ref().and_then(|detail| detail["field"].as_str());
    let no_write = match code.as_str() {
        errors::FETCH_UNAVAILABLE
        | errors::SYSTEM_TEXT_PRESET_REQUIRED
        | errors::PLAN_STALE
        | errors::TOOL_NAME_COLLISION => true,
        errors::INVALID_PARAMS => {
            plan_field.is_some_and(|field| field == "plan" || field.starts_with("plan."))
        }
        _ => false,
    };
    (method == ops::SESSION_SEND && no_write).then_some(code.as_str())
}
