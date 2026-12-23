use crate::manager_runtime::ManagerRuntime;
use prefrontal_base::sidekick::inflight::module_requests::StopError;
use serde_json::{json, Value};
use subc_protocol::{
    manifest::{ManagementOperation, ManagementOperationKind},
    scope::ScopeKind,
    ErrorBody, Principal,
};

const LIST: &str = "sidekick.module_requests";
const STOP: &str = "sidekick.module_stop";
const OPERATIONS: [(&str, ManagementOperationKind); 2] = [
    (LIST, ManagementOperationKind::Query),
    (STOP, ManagementOperationKind::Mutate),
];

pub(crate) const STOPPED_SECTION: &str = "This task was stopped before it finished, so it has no answer. Don't start it again unless you're asked to.";
pub(crate) const STOPPED_ERROR: &str = "sidekick_stopped: The module that started this session stopped every unfinished task, and none had an answer. Don't start them again unless you're asked to.";

pub fn handles(method: &str) -> bool {
    OPERATIONS.iter().any(|(name, _)| *name == method)
}

pub fn operations() -> impl Iterator<Item = ManagementOperation> {
    OPERATIONS
        .into_iter()
        .map(|(name, kind)| ManagementOperation {
            name: name.into(),
            kind,
            description: None,
        })
}

pub struct ManagementCarrier<'a> {
    pub principal: Option<&'a Principal>,
    pub scope: Option<&'a ScopeKind>,
}

pub fn dispatch(
    manager: &ManagerRuntime,
    carrier: Option<ManagementCarrier<'_>>,
    method: &str,
    params: Value,
) -> Result<Value, ErrorBody> {
    let Some(ManagementCarrier {
        principal: Some(Principal::Reserved { module_id }),
        scope: None,
    }) = carrier
    else {
        return Err(refusal("not_permitted"));
    };
    // Callosum relays other callers and can appear unscoped even for a paired device.
    if prefrontal_core::is_self(module_id) || module_id == "callosum" {
        return Err(refusal("not_permitted"));
    }
    let requests = &manager.sidekick_inflight.module_requests;
    match method {
        LIST => {
            let session = match params.get("caller_session") {
                Some(Value::String(session)) => Some(session.as_str()),
                None if params.is_object() || params.is_null() => None,
                _ => return Err(refusal("invalid_request")),
            };
            Ok(json!({"requests": requests.list(module_id, session)}))
        }
        STOP => {
            let request_id = params["request_id"]
                .as_str()
                .ok_or_else(|| refusal("invalid_request"))?;
            // Validate task numbers only after establishing request ownership.
            let tasks = params.get("tasks").map(|tasks| {
                tasks
                    .as_array()
                    .map(|array| {
                        array
                            .iter()
                            .map(|n| {
                                n.as_u64()
                                    .and_then(|n| usize::try_from(n).ok())
                                    .unwrap_or(0)
                            })
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default()
            });
            match requests.stop(module_id, request_id, tasks.as_deref()) {
                Ok(snapshot) => Ok(json!(snapshot)),
                Err(StopError::NotFound) => Err(refusal("not_found")),
                Err(StopError::InvalidRequest) => Err(refusal("invalid_request")),
            }
        }
        _ => Err(refusal("invalid_request")),
    }
}

fn refusal(code: &str) -> ErrorBody {
    let message = match code {
        "not_permitted" => "Only the module that started a Sidekick request can list or stop it.",
        "not_found" => "This module has no such Sidekick request, or it ended more than 10 minutes ago.",
        "invalid_request" => "The request doesn't fit this operation. Task numbers must exist in the Sidekick request, and each may appear only once.",
        _ => unreachable!("unknown Sidekick management refusal"),
    };
    ErrorBody::new(code, message)
}
