//! Typed adapter from catalog role material to the live provider payload path.

use serde_json::{json, Value};

use crate::llm_runner_consumer::{build_send_payload, LlmRunnerConsumerError};
use crate::persona::role::RoleMaterial;

/// Per-round or per-retry text assembled by a producer module.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DynamicMessage(String);

impl DynamicMessage {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn into_string(self) -> String {
        self.0
    }
}

/// Provider controls that do not contain either prompt text or a fixed prefix.
#[derive(Debug, Clone, PartialEq)]
pub struct RoleSendParameters {
    provider: String,
    model: String,
    variant: Option<String>,
    runner: Option<Value>,
    generation: Option<Value>,
    cache: Option<Value>,
    tool_choice: Option<Value>,
    one_shot: Option<bool>,
    tool_declarations: Value,
}

impl RoleSendParameters {
    pub fn new(provider: impl Into<String>, model: impl Into<String>) -> Self {
        Self {
            provider: provider.into(),
            model: model.into(),
            variant: None,
            runner: None,
            generation: None,
            cache: None,
            tool_choice: None,
            one_shot: None,
            tool_declarations: Value::Array(Vec::new()),
        }
    }

    pub fn with_variant(mut self, variant: impl Into<String>) -> Self {
        self.variant = Some(variant.into());
        self
    }

    pub fn with_runner(mut self, runner: Value) -> Self {
        self.runner = Some(runner);
        self
    }

    pub fn with_generation(mut self, generation: Value) -> Self {
        self.generation = Some(generation);
        self
    }

    pub fn with_cache(mut self, cache: Value) -> Self {
        self.cache = Some(cache);
        self
    }

    pub fn with_one_shot(mut self, one_shot: bool) -> Self {
        self.one_shot = Some(one_shot);
        self
    }

    pub fn with_tool_declarations(mut self, tool_declarations: Value) -> Self {
        self.tool_declarations = tool_declarations;
        self
    }

    fn into_payload(
        self,
        material: &RoleMaterial,
        dynamic_message: DynamicMessage,
    ) -> (Value, Value) {
        let mut model = json!({
            "providerID": self.provider,
            "modelID": self.model,
        });
        if let Some(variant) = self.variant {
            model["variant"] = json!(variant);
        }
        if let Some(runner) = self.runner {
            model["runner"] = runner;
        }

        let mut payload = json!({
            "prompt": dynamic_message.into_string(),
            "system": material.fixed_prefix(),
            "model": model,
        });
        for (key, value) in [
            ("generation", self.generation),
            ("cache", self.cache),
            ("tool_choice", self.tool_choice),
        ] {
            if let Some(value) = value {
                payload[key] = value;
            }
        }
        if let Some(one_shot) = self.one_shot {
            payload["one_shot"] = json!(one_shot);
        }
        (payload, self.tool_declarations)
    }
}

/// Assemble a one-shot provider prompt while preserving the typed boundary
/// between cached role material and per-leg text.
pub fn assemble_role_prompt(
    fixed_prefix: &RoleMaterial,
    dynamic_message: DynamicMessage,
) -> String {
    if dynamic_message.as_str().is_empty() {
        return fixed_prefix.fixed_prefix().to_string();
    }
    format!(
        "{}\n\n{}",
        fixed_prefix.fixed_prefix(),
        dynamic_message.as_str()
    )
}

/// Build a role send through the same serializer used by shipped producers.
///
/// The fixed-prefix slot accepts only `RoleMaterial`; callers may build the
/// separately typed dynamic message in their own module for each leg.
pub fn build_role_send_payload(
    session: &str,
    send_id: &str,
    fixed_prefix: &RoleMaterial,
    dynamic_message: DynamicMessage,
    parameters: RoleSendParameters,
) -> Result<String, LlmRunnerConsumerError> {
    let (payload, tool_declarations) = parameters.into_payload(fixed_prefix, dynamic_message);
    build_send_payload(session, send_id, payload, tool_declarations)
}
