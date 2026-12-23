use super::*;

pub(super) fn apply_non_person_plan(
    params: &mut Value,
    description: Option<&Value>,
    opens_session: bool,
) {
    if !opens_session || !description.is_some_and(crate::user_commands::advertised) {
        return;
    }
    // Keep inline tools/system-text sends planless: a runner may interpret the
    // presence of any plan as selecting fetch-plan mode.
    if let Some(plan) = params.get_mut("plan").and_then(Value::as_object_mut) {
        plan.insert("interactive".into(), json!(false));
    }
}

impl LlmRunnerConsumer {
    pub async fn user_command_relay(
        &self,
        session: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        if !self
            .mode3_feature_advertised(cortexkit_role_llm_runner::capabilities::USER_COMMANDS)
            .await
        {
            return Err(crate::user_commands::unsupported("runner_group_missing"));
        }
        // A head's native identity is not a core worker's `alfonso:` namespace.
        let identity = BindIdentity::new("broca", session);
        let body = session_call_body(method, params).map_err(relay_error)?;

        let options = CallOptions {
            timeout: CALL_TIMEOUT,
            ..Default::default()
        };
        let bytes = self
            .managed_call(self.target.clone(), identity, body, options)
            .await
            .map_err(relay_error)?;
        let envelope: Value = serde_json::from_slice(&bytes).map_err(|error| {
            subc_protocol::ErrorBody::new("invalid_response", error.to_string())
        })?;
        if let Some(error) = envelope.get("error") {
            return Err(serde_json::from_value(error.clone()).map_err(|error| {
                subc_protocol::ErrorBody::new("invalid_response", error.to_string())
            })?);
        }
        envelope.get("result").cloned().ok_or_else(|| {
            subc_protocol::ErrorBody::new("invalid_response", "runner reply has no result")
        })
    }
}

fn relay_error(error: CallError) -> subc_protocol::ErrorBody {
    match error {
        CallError::Module(body) => body,
        other => subc_protocol::ErrorBody::new("runner_unavailable", other.to_string()),
    }
}
