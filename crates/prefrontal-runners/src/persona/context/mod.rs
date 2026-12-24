//! Published `persona-context/v1` validation and canonicalization.
//!
//! Templates receive only this closed object. Keeping the projection here
//! prevents harness-specific config fields or process state from changing the
//! catalog bytes seen by another harness.

use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::{Map, Value};

pub const PERSONA_CONTEXT_V1: &str = "persona-context/v1";
pub const PERSONA_CONTEXT_V1_SCHEMA: &str = include_str!(
    "../../../../prefrontal-core-module/src/persona/context/persona-context-v1.schema.json"
);

pub mod dispatch;
pub mod v2;

pub use dispatch::{dispatch_context, DispatchContextInputs};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContextTargetKind {
    Agent,
    UnregisteredAgent,
    Role,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContextFailure {
    pub code: &'static str,
    pub message: String,
}

impl ContextFailure {
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_request",
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AgentContext {
    pub name: Option<String>,
    pub agent_id: Option<String>,
    pub project: Option<String>,
    pub workspace: Option<String>,
    pub role: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reports: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reports_to: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub purpose: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supervisor_name: Option<String>,
}

/// Registered identity facts supplied by core, never by a persona request.
pub struct HeadPersonaAgent {
    pub role: prefrontal_core_store::agent_registry::AgentRole,
    pub workspace_name: Option<String>,
    pub purpose: Option<String>,
    pub supervisor_name: Option<String>,
}

impl HeadPersonaAgent {
    pub(crate) fn apply(self, agent: &mut AgentContext) {
        use prefrontal_core_store::agent_registry::AgentRole;
        agent.role = match self.role {
            AgentRole::Head => "head",
            AgentRole::Hiree => "hiree",
            AgentRole::WorkspaceHead => "workspace_head",
            AgentRole::Assistant => "assistant",
        }
        .into();
        agent.workspace_name = self.workspace_name;
        if self.role == AgentRole::WorkspaceHead {
            agent.reports = Some(Vec::new());
            agent.reports_to = Some(Vec::new());
        }
        agent.purpose = self.purpose;
        agent.supervisor_name = self.supervisor_name;
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ModelContext {
    pub provider: String,
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub family: Option<String>,
    pub variant: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HarnessContext {
    pub id: String,
    pub capabilities: BTreeMap<String, bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DemandContext {
    pub iq: u8,
    pub eq: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ToolModeConfig {
    pub mode: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EnabledConfig {
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StatusLineConfig {
    pub gh: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SubstratesConfig {
    pub default: String,
    pub workloads: BTreeMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PersonaConfig {
    pub tools: ToolModeConfig,
    pub board: EnabledConfig,
    pub athena: EnabledConfig,
    pub status_line: StatusLineConfig,
    pub substrates: SubstratesConfig,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EnvironmentContext {
    pub os: String,
    pub timezone: String,
    pub locale: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ProjectContext {
    pub root: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PersonaContext {
    pub agent: AgentContext,
    /// Core-owned head project folder; inbound contexts cannot supply it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project: Option<ProjectContext>,
    /// Core reads `runner_head_binding.threads` only for scenario probe agents;
    /// inbound contexts cannot set this field. Omitting false preserves the
    /// canonical hashes of previously rendered contexts.
    #[serde(skip_serializing_if = "is_false")]
    pub threads: bool,
    /// Effective persona option values supplied by core, never by an inbound request.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub options: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user: Option<Value>,
    pub model: ModelContext,
    pub harness: HarnessContext,
    pub tools: BTreeMap<String, bool>,
    pub mcp: BTreeMap<String, bool>,
    pub modules: BTreeMap<String, bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<BTreeMap<String, Value>>,
    pub demand: DemandContext,
    pub config: PersonaConfig,
    pub env: EnvironmentContext,
}
prefrontal_core::held_bytes!(serialized: PersonaContext);

impl PersonaContext {
    pub fn parse(value: &Value, target: ContextTargetKind) -> Result<Self, ContextFailure> {
        let root = object(value, "context")?;
        if root.contains_key("contract") {
            return Err(ContextFailure::invalid(
                "inbound context supplying its own `contract` key is rejected",
            ));
        }
        if root
            .get("modules")
            .is_some_and(|modules| modules.as_object().is_none_or(|map| !map.is_empty()))
        {
            return Err(ContextFailure::invalid(
                "inbound context may not claim registered modules",
            ));
        }
        closed(
            root,
            &[
                "agent", "user", "model", "harness", "tools", "mcp", "modules", "demand", "config",
                "env",
            ],
            "context",
        )?;

        let agent = object(required(root, "agent", "context")?, "agent")?;
        closed(
            agent,
            &["name", "agent_id", "project", "workspace", "role"],
            "agent",
        )?;
        let name = nullable_name(required(agent, "name", "agent")?, "agent.name")?;
        let agent_id =
            nullable_identifier(required(agent, "agent_id", "agent")?, "agent.agent_id")?;
        let project = nullable_identifier(required(agent, "project", "agent")?, "agent.project")?;
        let workspace =
            nullable_identifier(required(agent, "workspace", "agent")?, "agent.workspace")?;
        let role = identifier(required(agent, "role", "agent")?, "agent.role")?;
        match target {
            ContextTargetKind::Agent if name.is_none() || agent_id.is_none() => {
                return Err(ContextFailure::invalid(
                    "registered agent targets require non-null agent.name and agent.agent_id",
                ));
            }
            ContextTargetKind::UnregisteredAgent | ContextTargetKind::Role
                if name.is_some() || agent_id.is_some() =>
            {
                return Err(ContextFailure::invalid(
                    "unregistered agent and role targets require null agent.name and agent.agent_id",
                ));
            }
            _ => {}
        }

        let model = object(required(root, "model", "context")?, "model")?;
        closed(model, &["provider", "id", "family", "variant"], "model")?;
        let family = model
            .get("family")
            .filter(|v| !v.is_null())
            .map(|v| identifier(v, "model.family"))
            .transpose()?;
        let model = ModelContext {
            provider: identifier(required(model, "provider", "model")?, "model.provider")?,
            id: provider_token(required(model, "id", "model")?, "model.id")?,
            family,
            variant: identifier(required(model, "variant", "model")?, "model.variant")?,
        };

        let harness = object(required(root, "harness", "context")?, "harness")?;
        closed(harness, &["id", "capabilities"], "harness")?;
        let capabilities = bool_map(
            required(harness, "capabilities", "harness")?,
            "harness.capabilities",
        )?;
        for required_capability in ["steer_native", "enqueue_native"] {
            if !capabilities.contains_key(required_capability) {
                return Err(ContextFailure::invalid(format!(
                    "harness.capabilities is missing `{required_capability}`"
                )));
            }
        }
        let harness = HarnessContext {
            id: identifier(required(harness, "id", "harness")?, "harness.id")?,
            capabilities,
        };

        let demand = object(required(root, "demand", "context")?, "demand")?;
        closed(demand, &["iq", "eq"], "demand")?;
        let demand = DemandContext {
            iq: demand_score(required(demand, "iq", "demand")?, "demand.iq")?,
            eq: demand_score(required(demand, "eq", "demand")?, "demand.eq")?,
        };

        let config = object(required(root, "config", "context")?, "config")?;
        closed(
            config,
            &["tools", "board", "athena", "status_line", "substrates"],
            "config",
        )?;
        let tools_config = object(required(config, "tools", "config")?, "config.tools")?;
        closed(tools_config, &["mode"], "config.tools")?;
        let mode = string(
            required(tools_config, "mode", "config.tools")?,
            "config.tools.mode",
        )?;
        if !matches!(mode.as_str(), "work" | "play" | "unknown") {
            return Err(ContextFailure::invalid(format!(
                "config.tools.mode has unknown value `{mode}`"
            )));
        }
        let board = enabled_config(config, "board")?;
        let athena = enabled_config(config, "athena")?;
        let status_line = object(
            required(config, "status_line", "config")?,
            "config.status_line",
        )?;
        closed(status_line, &["gh"], "config.status_line")?;
        let substrates = object(
            required(config, "substrates", "config")?,
            "config.substrates",
        )?;
        closed(substrates, &["default", "workloads"], "config.substrates")?;
        let config = PersonaConfig {
            tools: ToolModeConfig { mode },
            board,
            athena,
            status_line: StatusLineConfig {
                gh: boolean(
                    required(status_line, "gh", "config.status_line")?,
                    "config.status_line.gh",
                )?,
            },
            substrates: SubstratesConfig {
                default: identifier(
                    required(substrates, "default", "config.substrates")?,
                    "config.substrates.default",
                )?,
                workloads: identifier_map(
                    required(substrates, "workloads", "config.substrates")?,
                    "config.substrates.workloads",
                )?,
            },
        };

        let env = object(required(root, "env", "context")?, "env")?;
        closed(env, &["os", "timezone", "locale"], "env")?;
        let os = string(required(env, "os", "env")?, "env.os")?;
        if !matches!(os.as_str(), "darwin" | "linux" | "windows" | "unknown") {
            return Err(ContextFailure::invalid(format!(
                "env.os has unknown value `{os}`"
            )));
        }
        let timezone = string(required(env, "timezone", "env")?, "env.timezone")?;
        if timezone.parse::<chrono_tz::Tz>().is_err() {
            return Err(ContextFailure::invalid(format!(
                "env.timezone `{timezone}` is not an IANA zone id"
            )));
        }
        let locale = string(required(env, "locale", "env")?, "env.locale")?;
        if !is_bcp47(&locale) {
            return Err(ContextFailure::invalid(format!(
                "env.locale `{locale}` is not a BCP 47 tag"
            )));
        }

        Ok(Self {
            user: root
                .get("user")
                .map(|value| {
                    let fields = object(value, "user")?;
                    closed(
                        fields,
                        &[
                            "name",
                            "address_as",
                            "pronouns",
                            "computer_savviness",
                            "verbosity",
                            "time_zone",
                            "effective_expertise",
                        ],
                        "user",
                    )?;
                    if fields.values().any(Value::is_null) {
                        return Err(ContextFailure::invalid(
                            "absent user fields must be omitted, not null",
                        ));
                    }
                    let user: crate::user_profile::User = serde_json::from_value(value.clone())
                        .map_err(|error| ContextFailure::invalid(error.to_string()))?;
                    if user
                        .computer_savviness
                        .is_some_and(|n| !(1..=3).contains(&n))
                    {
                        return Err(ContextFailure::invalid(
                            "user.computer_savviness must be 1, 2 or 3",
                        ));
                    }
                    if let Some(expertise) = fields.get("effective_expertise") {
                        serde_json::from_value::<crate::user_profile::EffectiveExpertise>(
                            expertise.clone(),
                        )
                        .map_err(|error| ContextFailure::invalid(error.to_string()))?;
                    }
                    Ok::<_, ContextFailure>(value.clone())
                })
                .transpose()?,
            agent: AgentContext {
                name,
                agent_id,
                project,
                workspace,
                role,
                workspace_name: None,
                reports: None,
                reports_to: None,
                purpose: None,
                supervisor_name: None,
            },
            project: None,
            threads: false,
            options: BTreeMap::new(),
            model,
            harness,
            tools: bool_map(required(root, "tools", "context")?, "tools")?,
            mcp: bool_map(required(root, "mcp", "context")?, "mcp")?,
            modules: BTreeMap::new(),
            capabilities: None,
            demand,
            config,
            env: EnvironmentContext {
                os,
                timezone,
                locale,
            },
        })
    }

    pub fn canonical_value(&self) -> Value {
        serde_json::to_value(self).expect("persona context serialization is infallible")
    }

    pub fn canonical_json(&self) -> String {
        prefrontal_core::rfc8785::canonical_json(&self.canonical_value())
            .expect("persona context contains only canonical JSON values")
    }

    pub fn context_hash(&self) -> String {
        prefrontal_core::rfc8785::sha256_hex_utf8(&self.canonical_json())
    }
}

fn is_false(value: &bool) -> bool {
    !value
}

fn required<'a>(
    object: &'a Map<String, Value>,
    key: &str,
    context: &str,
) -> Result<&'a Value, ContextFailure> {
    object
        .get(key)
        .ok_or_else(|| ContextFailure::invalid(format!("{context} is missing `{key}`")))
}

fn object<'a>(value: &'a Value, field: &str) -> Result<&'a Map<String, Value>, ContextFailure> {
    value
        .as_object()
        .ok_or_else(|| ContextFailure::invalid(format!("`{field}` must be an object")))
}

fn closed(
    object: &Map<String, Value>,
    allowed: &[&str],
    field: &str,
) -> Result<(), ContextFailure> {
    if let Some(key) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(ContextFailure::invalid(format!(
            "unknown `{field}` leaf `{key}`"
        )));
    }
    Ok(())
}

fn string(value: &Value, field: &str) -> Result<String, ContextFailure> {
    value
        .as_str()
        .map(str::to_string)
        .ok_or_else(|| ContextFailure::invalid(format!("`{field}` must be a string")))
}

fn identifier(value: &Value, field: &str) -> Result<String, ContextFailure> {
    let value = string(value, field)?;
    if !super::manifest::is_valid_persona_id(&value) {
        return Err(ContextFailure::invalid(format!(
            "`{field}` must be a lowercase identifier"
        )));
    }
    Ok(value)
}

/// A provider-issued model id is not a persona id: providers use colons, uppercase, and
/// tag suffixes (`qwen3.5:397b`, `MiniMax-M2.5`). Only whitespace and control characters
/// are refused, so a template still sees exactly the id the router selected.
fn provider_token(value: &Value, field: &str) -> Result<String, ContextFailure> {
    let value = string(value, field)?;
    let well_formed = !value.is_empty()
        && value.len() <= 256
        && value
            .chars()
            .all(|ch| !ch.is_whitespace() && !ch.is_control());
    if !well_formed {
        return Err(ContextFailure::invalid(format!(
            "`{field}` must be a non-empty single-line identifier without whitespace"
        )));
    }
    Ok(value)
}

fn nullable_identifier(value: &Value, field: &str) -> Result<Option<String>, ContextFailure> {
    if value.is_null() {
        Ok(None)
    } else {
        identifier(value, field).map(Some)
    }
}

fn nullable_name(value: &Value, field: &str) -> Result<Option<String>, ContextFailure> {
    if value.is_null() {
        return Ok(None);
    }
    let value = string(value, field)?;
    if value.is_empty() || value.len() > 128 {
        return Err(ContextFailure::invalid(format!(
            "`{field}` must be non-empty and at most 128 UTF-8 bytes"
        )));
    }
    Ok(Some(value))
}

fn boolean(value: &Value, field: &str) -> Result<bool, ContextFailure> {
    value
        .as_bool()
        .ok_or_else(|| ContextFailure::invalid(format!("`{field}` must be a boolean")))
}

fn bool_map(value: &Value, field: &str) -> Result<BTreeMap<String, bool>, ContextFailure> {
    let object = object(value, field)?;
    let mut output = BTreeMap::new();
    for (key, value) in object {
        if !super::manifest::is_valid_persona_id(key) {
            return Err(ContextFailure::invalid(format!(
                "`{field}` key `{key}` must be a lowercase identifier"
            )));
        }
        output.insert(key.clone(), boolean(value, &format!("{field}.{key}"))?);
    }
    Ok(output)
}

fn identifier_map(value: &Value, field: &str) -> Result<BTreeMap<String, String>, ContextFailure> {
    let object = object(value, field)?;
    let mut output = BTreeMap::new();
    for (key, value) in object {
        if !super::manifest::is_valid_persona_id(key) {
            return Err(ContextFailure::invalid(format!(
                "`{field}` key `{key}` must be a lowercase identifier"
            )));
        }
        output.insert(key.clone(), identifier(value, &format!("{field}.{key}"))?);
    }
    Ok(output)
}

fn demand_score(value: &Value, field: &str) -> Result<u8, ContextFailure> {
    let score = value
        .as_u64()
        .filter(|score| *score <= 100)
        .ok_or_else(|| {
            ContextFailure::invalid(format!("`{field}` must be an integer in 0..=100"))
        })?;
    Ok(score as u8)
}

fn enabled_config(config: &Map<String, Value>, key: &str) -> Result<EnabledConfig, ContextFailure> {
    let path = format!("config.{key}");
    let object = object(required(config, key, "config")?, &path)?;
    closed(object, &["enabled"], &path)?;
    Ok(EnabledConfig {
        enabled: boolean(
            required(object, "enabled", &path)?,
            &format!("{path}.enabled"),
        )?,
    })
}

fn is_bcp47(value: &str) -> bool {
    let mut parts = value.split('-');
    let Some(language) = parts.next() else {
        return false;
    };
    (2..=8).contains(&language.len())
        && language.bytes().all(|byte| byte.is_ascii_alphabetic())
        && parts.all(|part| {
            (1..=8).contains(&part.len()) && part.bytes().all(|byte| byte.is_ascii_alphanumeric())
        })
}

#[cfg(test)]
mod option_tests {
    use super::*;
    use serde_json::json;

    fn inbound_context() -> Value {
        json!({
            "agent": {"name": null, "agent_id": null, "project": null, "workspace": null, "role": "example"},
            "model": {"provider": "openai", "id": "gpt-5", "variant": "default"},
            "harness": {"id": "opencode", "capabilities": {"steer_native": false, "enqueue_native": false}},
            "tools": {}, "mcp": {}, "modules": {}, "demand": {"iq": 70, "eq": 60},
            "config": {"tools": {"mode": "work"}, "board": {"enabled": false}, "athena": {"enabled": false},
                "status_line": {"gh": false}, "substrates": {"default": "opencode", "workloads": {}}},
            "env": {"os": "linux", "timezone": "UTC", "locale": "en"},
        })
    }

    #[test]
    fn empty_options_preserve_the_old_context_hash_and_values_change_it() {
        let legacy = inbound_context();
        let legacy_hash = prefrontal_core::rfc8785::sha256_hex_utf8(
            &prefrontal_core::rfc8785::canonical_json(&legacy).unwrap(),
        );
        let mut context = PersonaContext::parse(&legacy, ContextTargetKind::Role).unwrap();
        assert_eq!(context.canonical_value(), legacy);
        assert_eq!(context.context_hash(), legacy_hash);

        context
            .options
            .insert("reply_style".into(), "while_working".into());
        assert_eq!(
            context.canonical_value()["options"],
            json!({"reply_style": "while_working"})
        );
        let while_working = context.context_hash();
        assert_ne!(while_working, legacy_hash);
        context
            .options
            .insert("reply_style".into(), "end_of_turn".into());
        assert_ne!(context.context_hash(), while_working);
    }

    #[test]
    fn inbound_context_cannot_claim_options() {
        let mut inbound = inbound_context();
        for options in [json!({}), json!({"reply_style": "end_of_turn"})] {
            inbound["options"] = options;
            let error = PersonaContext::parse(&inbound, ContextTargetKind::Role).unwrap_err();
            assert_eq!(error.code, "invalid_request");
            assert!(error.message.contains("unknown `context` leaf `options`"));
        }
    }
}
