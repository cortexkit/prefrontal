use prefrontal_core::consult::types::{ConsultKind, ConsultPhase, LlmAttemptRecord};
use prefrontal_core::consult::ConsultStore;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};

use prefrontal_base::llm_runner_consumer::LlmRunnerConsumerError;
use prefrontal_base::op_error::ManagerOpError;

use super::runtime::consult_attempt_is_gather_like;

pub const KEY: &str = "repositorySession";
pub const PICTURE_SEAT: &str = "pictureSeat";
pub const PICTURE_SEAT_ORIGIN: &str = "pictureSeatOrigin";
/// The attempt has a plan, and goes nowhere without it, because the service
/// listed a module that the person allowed in their chats when it was first sent.
pub const MODULE_HOOKS: &str = "moduleHooks";
const CORE_TOOLS: &str = "coreTools";
const FROZEN_TOOLS: &str = "frozenTools";
pub const CATALOG_PANELIST_GRANTS: &str = "catalogPanelistGrants";
pub const SESSION_SCOPE: &str = "sessionScope";
const PLAN_ORIGIN: &str = "planOrigin";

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
        && (context[KEY][MODULE_HOOKS] == true
            || scope_marked(&context)
            || !(context[KEY][PICTURE_SEAT] == true
                && context["pictureDelivery"]["abandoned"] == true
                && context["pictureDelivery"]["opened"] == false))
}

pub fn scope_marked(context: &Value) -> bool {
    context[SESSION_SCOPE] == true || context[SESSION_SCOPE] == "continued"
}

pub fn needs_scope(attempt: &LlmAttemptRecord) -> bool {
    scope_marked(&context(attempt)) || required(attempt)
}

pub fn plan_origin(context: &Value) -> Option<&str> {
    context[KEY][PLAN_ORIGIN]
        .as_str()
        .or_else(|| context[KEY][PICTURE_SEAT_ORIGIN].as_str())
}

/// A continued turn must use the route and tool surface of its open session.
pub fn inherit_session(context: &mut Value, prior: &LlmAttemptRecord) {
    let previous = self::context(prior);
    if !needs_scope(prior) {
        context[SESSION_SCOPE] = json!(false);
        return;
    }
    context[SESSION_SCOPE] = json!("continued");
    if required(prior) {
        context[KEY] = previous[KEY].clone();
        let origin = plan_origin(&previous).unwrap_or(&prior.attempt_id);
        context[KEY][PLAN_ORIGIN] = json!(origin);
        if previous[KEY][PICTURE_SEAT] == true {
            context[KEY][PICTURE_SEAT_ORIGIN] = json!(origin);
        }
    }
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
    let attempt = store
        .get_llm_attempt_by_session(session)
        .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?;
    let Some(attempt) = attempt.filter(needs_scope) else {
        return Ok(None);
    };
    // A settled attempt's scope has ended, and the service opens no route under it. The
    // owner still reads such a chat without one, for example for an answer that came late.
    let row = store
        .session_scope_for_attempt_session(session)
        .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?
        .filter(|row| row.removed_at.is_none());
    row.map(|row| {
        prefrontal_base::outbound_scope::core_scope_selector(
            &row.scope_ref,
            row.scope_epoch,
            &prefrontal_base::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID)
                .attributes,
            &crate::campaign::CampaignService::consult_worker_placement(&attempt).module,
        )
        .map_err(|error| LlmRunnerConsumerError::Message(error.message()))
    })
    .transpose()
}

/// A seat uses its frozen declarations and grants, not the repository reader preset.
pub fn uses_frozen_tools(context: &Value) -> bool {
    context[KEY][PICTURE_SEAT] == true
        || context[KEY][MODULE_HOOKS] == true
        || frozen_tools_marked(context)
}

fn frozen_tools_marked(context: &Value) -> bool {
    context[KEY][CORE_TOOLS] == true || context[KEY][FROZEN_TOOLS] == true
}

/// Let an attempt that opens a session of its own, or moves to another runner,
/// decide about allowed modules again.
pub fn forget_module_hooks(context: &mut Value) {
    if context[KEY][MODULE_HOOKS] != true {
        return;
    }
    if context[KEY][PICTURE_SEAT] == true {
        context[KEY] = json!({"version":1, (PICTURE_SEAT):true});
    } else if let Some(context) = context.as_object_mut() {
        context.remove(KEY);
    }
}

pub fn forget_session_scope(context: &mut Value) {
    let frozen_tools = frozen_tools_marked(context);
    if let Some(context) = context.as_object_mut() {
        context.remove(SESSION_SCOPE);
        if frozen_tools {
            context.remove(KEY);
        } else if let Some(repository) = context.get_mut(KEY).and_then(Value::as_object_mut) {
            repository.remove(PLAN_ORIGIN);
        }
    }
}

/// Let an attempt that opens a session of its own stage its pictures there. The plan
/// and the uploads of the attempt it repeats belong to that one's session.
fn forget_pictures(context: &mut Value) -> bool {
    let picture_seat = context[KEY][PICTURE_SEAT] == true;
    if picture_seat {
        context[KEY] = json!({"version":1, (PICTURE_SEAT):true});
    }
    let staged = context
        .as_object_mut()
        .and_then(|context| context.remove("pictureDelivery"));
    picture_seat || staged.is_some()
}

/// A new attempt starts from a copy of the failed attempt's context. Drop the record
/// of what the failed one sent in its own session: with that record the new attempt
/// counts as sent, goes out without a session scope, and its cost names no Fonso and
/// no project.
fn forget_sends(context: &mut Value) -> bool {
    let Some(context) = context.as_object_mut() else {
        return false;
    };
    ["brocaSend", "replyRepair", "routingObservedRun"]
        .map(|member| context.remove(member).is_some())
        .contains(&true)
}

pub fn mark_new(
    kind: ConsultKind,
    phase: ConsultPhase,
    subject: &str,
    payload: &Value,
    raw: Option<String>,
) -> Result<Option<String>, ManagerOpError> {
    let raw = raw.map(|raw| match serde_json::from_str::<Value>(&raw) {
        Ok(mut context) => {
            let session_route = context.get(SESSION_SCOPE).is_some();
            let hooks = context[KEY][MODULE_HOOKS] == true;
            forget_module_hooks(&mut context);
            forget_session_scope(&mut context);
            let sends = forget_sends(&mut context);
            if forget_pictures(&mut context) || sends || hooks || session_route {
                context.to_string()
            } else {
                raw
            }
        }
        Err(_) => raw,
    });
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
