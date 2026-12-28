//! The moment at which a person's model choice counts, for headed and quick sessions.

use super::{ModelRef, RunnerHeadPort};
use cortexkit_role_llm_runner::{capabilities, ops};
use prefrontal_core_store::runner_head_typed::RefreshRequest;
use serde_json::{json, Value};

pub const GROUP: &str = capabilities::MID_RUN_MODEL;
pub const COSTS: &str = ops::SESSION_MODEL_CHANGE_COSTS;
pub const BASELINE: &str = ops::SESSION_BASELINE;
const FROM: &str = "model_from";
const BASIS: &str = "model_basis";
const NEXT_STEP: &str = "next_step";
const NEXT_RUN: &str = "next_run";

pub struct ModelMoment {
    pub(crate) from: String,
    pub(crate) basis: Option<String>,
}

impl ModelMoment {
    /// Take the extensions out before validating the existing request shape.
    pub fn take(params: &mut Value) -> Result<Option<Self>, InvalidMoment> {
        let Some(params) = params.as_object_mut() else {
            return Ok(None);
        };
        let basis = params.remove(BASIS);
        let Some(from) = params.remove(FROM) else {
            return if basis.is_none() {
                Ok(None)
            } else {
                Err(InvalidMoment)
            };
        };
        let Some(from @ (NEXT_STEP | NEXT_RUN)) = from.as_str() else {
            return Err(InvalidMoment);
        };
        let basis = match basis {
            None => None,
            Some(Value::String(basis)) if from == NEXT_STEP && !basis.is_empty() => Some(basis),
            _ => return Err(InvalidMoment),
        };
        Ok(Some(Self {
            from: from.to_owned(),
            basis,
        }))
    }

    pub fn write(&self, params: &mut Value) {
        write_params(params, Some(&self.from), self.basis.as_deref());
    }

    pub(crate) fn saved(request: &RefreshRequest) -> Option<Self> {
        Some(Self {
            from: request.model_from.clone()?,
            basis: request.model_basis.clone(),
        })
    }
}

pub struct InvalidMoment;

pub(crate) fn write_params(params: &mut Value, from: Option<&str>, basis: Option<&str>) {
    if let Some(from) = from {
        params[FROM] = json!(from);
    }
    if let Some(basis) = basis {
        params[BASIS] = json!(basis);
    }
}

pub(crate) fn port_declares(port: &dyn RunnerHeadPort) -> bool {
    port.declared_capabilities()
        .is_some_and(|groups| groups.iter().any(|group| group == GROUP))
}

pub fn session_supports(baseline: &Value) -> bool {
    baseline["state"] == "ready"
        && baseline["baseline"]["session_capabilities"][GROUP].as_bool() == Some(true)
}

pub fn actual(reply: &Value) -> Option<&str> {
    reply[FROM].as_str()
}

pub fn write_reply(reply: &mut Value, actual: Option<&str>) {
    reply[FROM] = json!(actual.unwrap_or(NEXT_RUN));
}

/// The answer for a chat that can't change its model inside a turn, in the runner's own form.
pub fn unsupported_costs(current: &ModelRef, model: &ModelRef) -> Value {
    json!({"current": current.selection(), "model": model.selection(), "ask": false,
        "next_step": [], "next_run": []})
}
