use super::*;
use prefrontal_base::llm_runner_consumer::PlansAdmissionError;
use std::collections::HashSet;
use std::sync::{Mutex, OnceLock};

pub(super) enum Decision {
    Keep,
    Refresh(Option<subc_client_rs::ScopeSelector>),
    Retry,
}

impl CampaignService {
    pub(super) async fn prepare_first_send_scope(
        &self,
        ports: &dyn CampaignPorts,
        root: &Path,
        consumer: &LlmRunnerConsumer,
        attempt: &mut LlmAttemptRecord,
    ) -> Result<Decision, LlmRunnerConsumerError> {
        let context = repository_session::context(attempt);
        if context.get(repository_session::SESSION_SCOPE).is_some()
            || attempt.sent_at.is_some()
            || !context["brocaSend"]["sendId"].is_null()
            || context["pictureDelivery"]["abandoned"] == true
        {
            return Ok(Decision::Keep);
        }
        let frozen: Value = serde_json::from_str(&attempt.send_payload_json)
            .map_err(LlmRunnerConsumerError::Json)?;
        // A later turn of a session opened without a scope keeps its unscoped route.
        if crate::consult::seat_prompt::continued_attempt_id(&frozen).is_some()
            || !ports
                .store()
                .attempt_has_scope_owner(&attempt.attempt_id)
                .map_err(store_error)?
        {
            return Ok(Decision::Keep);
        }
        let picture_seat =
            context[repository_session::KEY][repository_session::PICTURE_SEAT] == true;
        if repository_session::required(attempt) && !picture_seat {
            return Ok(Decision::Keep);
        }
        let inline_tools = frozen["tools"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        let frozen_tools = !inline_tools.is_empty() && !repository_session::required(attempt);
        if frozen_tools {
            // An inline tool outside the Catalog role path has no saved provider grant.
            let grants = &context[repository_session::CATALOG_PANELIST_GRANTS];
            if inline_tools.iter().any(|tool| {
                !tool["module"]
                    .as_str()
                    .is_some_and(prefrontal_core::is_self)
                    && tool["name"]
                        .as_str()
                        .is_none_or(|name| grants.get(name).is_none())
            }) {
                log_legacy_route(consumer, "inline tools are not Core tools");
                return Ok(Decision::Keep);
            }
            match consumer.require_plans_admission_for_worker().await {
                Ok(()) => {}
                Err(PlansAdmissionError::NotAdvertised) => {
                    log_legacy_route(consumer, "fetch plans are not advertised");
                    return Ok(Decision::Keep);
                }
                Err(error) => return Err(LlmRunnerConsumerError::Message(format!("{error:?}"))),
            }
        }
        let Some(context) = ports
            .store()
            .mark_attempt_for_session_scope(&attempt.attempt_id, frozen_tools)
            .map_err(store_error)?
        else {
            return Ok(Decision::Retry);
        };
        attempt.registry_context_json = Some(context);
        self.consult_attempt_scope_ready(ports, root, attempt)
            .await
            .map(Decision::Refresh)
    }
}

fn store_error(error: impl std::fmt::Display) -> LlmRunnerConsumerError {
    LlmRunnerConsumerError::Message(error.to_string())
}

fn log_legacy_route(consumer: &LlmRunnerConsumer, reason: &str) {
    static LOGGED: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    let runner = consumer.runner_name();
    if LOGGED
        .get_or_init(Default::default)
        .lock()
        .expect("runner log set")
        .insert(runner.clone())
    {
        tracing::warn!(%runner, %reason, "consult seats that need inline tools will use the legacy unscoped route");
    }
}
