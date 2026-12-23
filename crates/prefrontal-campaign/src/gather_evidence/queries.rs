//! Gather/evidence query and diagnostic entry points.

use serde_json::{json, Value};

use prefrontal_base::op_error::ManagerOpError;

use super::GatherEvidence;

impl GatherEvidence {
    pub fn units(
        &self,
        session_id: &str,
    ) -> Option<Vec<prefrontal_core::evidence::types::EvidenceUnit>> {
        self.active_gather_units(session_id)
    }

    pub fn gather_id(&self, session_id: &str) -> Option<String> {
        self.active_gather_id(session_id)
    }

    pub fn canary_rejections(&self, session_id: &str) -> Option<u32> {
        self.active_gather_canary_rejections(session_id)
    }

    pub fn debug_open(&self, params: Value) -> Result<Value, ManagerOpError> {
        let session_id = debug_session_id(&params)?;
        let gather_id = params
            .get("gatherId")
            .or_else(|| params.get("gatherID"))
            .or_else(|| params.get("gather_id"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string)
            .unwrap_or_else(|| format!("gather-{session_id}"));
        let git_head = params
            .get("gitHead")
            .or_else(|| params.get("git_head"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let allowed_source_tools = match params
            .get("allowedSourceTools")
            .or_else(|| params.get("allowed_source_tools"))
        {
            None | Some(Value::Null) => None,
            Some(Value::Array(values)) => Some(
                values
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                    .map(str::to_string)
                    .collect(),
            ),
            Some(_) => {
                return Err(ManagerOpError::invalid(
                    "allowedSourceTools must be an array of tool names",
                ));
            }
        };
        self.open_for_session(
            session_id.clone(),
            gather_id.clone(),
            git_head,
            allowed_source_tools,
            None,
        )
        .map_err(|error| ManagerOpError::invalid(error.to_string()))?;
        Ok(json!({ "ok": true, "sessionId": session_id, "gatherId": gather_id }))
    }

    pub fn debug_close(&self, params: Value) -> Result<Value, ManagerOpError> {
        let session_id = debug_session_id(&params)?;
        let closed = self.close_for_session(&session_id).ok_or_else(|| {
            ManagerOpError::invalid(format!("no active gather for session {session_id}"))
        })?;
        Ok(json!({
            "ok": true,
            "sessionId": session_id,
            "units": closed.units,
            "canaryRejections": closed.canary_rejections,
        }))
    }

    pub fn debug_get(&self, params: Value) -> Result<Value, ManagerOpError> {
        let session_id = debug_session_id(&params)?;
        let gather_id = self.gather_id(&session_id).ok_or_else(|| {
            ManagerOpError::invalid(format!("no active gather for session {session_id}"))
        })?;
        Ok(json!({
            "sessionId": session_id,
            "gatherId": gather_id,
            "units": self.units(&session_id).unwrap_or_default(),
            "canaryRejections": self.canary_rejections(&session_id).unwrap_or_default(),
        }))
    }
}

fn debug_session_id(params: &Value) -> Result<String, ManagerOpError> {
    ["sessionId", "sessionID", "session_id"]
        .iter()
        .find_map(|key| params.get(*key).and_then(Value::as_str))
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
        .ok_or_else(|| ManagerOpError::invalid("sessionId is required"))
}
