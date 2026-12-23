use prefrontal_core::consult::types::{ConsultKind, ConsultPhase, LlmAttemptRecord};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};

use prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError;
use prefrontal_base::op_error::ManagerOpError;

use super::runtime::consult_attempt_is_gather_like;

pub const KEY: &str = "repositorySession";
pub const PICTURE_SEAT: &str = "pictureSeat";
pub const PICTURE_SEAT_ORIGIN: &str = "pictureSeatOrigin";

pub const READS: &[&str] = &[
    "read",
    "glob",
    "grep",
    "search",
    "outline",
    "zoom",
    "callgraph",
    "inspect",
];

pub fn required(attempt: &LlmAttemptRecord) -> bool {
    let context = context(attempt);
    context.get(KEY).is_some()
        && !(context[KEY][PICTURE_SEAT] == true
            && context["pictureDelivery"]["abandoned"] == true
            && context["pictureDelivery"]["opened"] == false)
}

pub fn setup_pending(attempt: &LlmAttemptRecord) -> bool {
    required(attempt) && !context(attempt)[KEY]["plan"].is_object()
}

pub fn context(attempt: &LlmAttemptRecord) -> Value {
    attempt
        .registry_context_json
        .as_deref()
        .and_then(|raw| serde_json::from_str(raw).ok())
        .unwrap_or_else(|| json!({}))
}

pub fn stored_selector(
    store: &AlfonsoCoreStore,
    session: &str,
) -> Result<Option<subc_client_rs::ScopeSelector>, LlmRunnerConsumerError> {
    let row = store
        .session_scope_for_attempt_session(session)
        .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?;
    row.map(|row| {
        prefrontal_base::outbound_scope::core_scope_selector(
            &row.scope_ref,
            row.scope_epoch,
            &prefrontal_base::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID)
                .attributes,
            prefrontal_base::llm_runner_consumer::MODULE_ID,
        )
        .map_err(|error| LlmRunnerConsumerError::Message(error.message()))
    })
    .transpose()
}

pub fn mark_new(
    kind: ConsultKind,
    phase: ConsultPhase,
    subject: &str,
    payload: &Value,
    raw: Option<String>,
) -> Result<Option<String>, ManagerOpError> {
    let eligible =
        consult_attempt_is_gather_like(kind, phase, subject) || phase == ConsultPhase::Merge;
    let repository = payload["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .any(|tool| {
            tool["name"]
                .as_str()
                .is_some_and(|name| READS.contains(&name))
                && tool["module"]
                    .as_str()
                    .is_some_and(|module| !prefrontal_core::is_self(&module))
        });
    if !eligible || !repository {
        return Ok(raw);
    }
    let mut ctx: Value = raw
        .as_deref()
        .map(serde_json::from_str)
        .transpose()
        .map_err(|error| ManagerOpError::corrupt(error.to_string()))?
        .unwrap_or_else(|| json!({}));
    ctx[KEY] = json!({"version":1});
    let versions: serde_json::Map<String, Value> = payload["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tool| {
            let module = tool["module"].as_str()?;
            if !prefrontal_core::is_self(module)
                && Some(module) != std::env::var("SUBC_MODULE_ID").ok().as_deref()
            {
                return None;
            }
            let version = prefrontal_base::forwarding_provider::shipped_version(tool)?;
            Some((tool["name"].as_str()?.to_owned(), json!(version)))
        })
        .collect();
    if !versions.is_empty() {
        ctx[KEY]["coreToolVersions"] = Value::Object(versions);
    }
    Ok(Some(ctx.to_string()))
}
