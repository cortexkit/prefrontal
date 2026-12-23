//! The schema and pure checks shared by managed settings review and the CLI.

use std::sync::OnceLock;

use serde_json::Value;
use subc_config::{Layer, LayerValue, RefusalCode, ReviewedTuple, Schema, ValidationContext};

use super::{guard, ConfigIssue};

pub const CORE_CONFIG_SCHEMA_JSON: &str =
    include_str!("../../../prefrontal-core-module/schema/prefrontal.schema.json");
const KNOWHOW_API_KEY_PATH: &str = "/knowhow/api_key";
pub(super) const REMOTE_TOOLS_ENABLED_PATH: &str = "/remote_tools/enabled";

pub(crate) fn knowhow_api_key_record_id(value: &Value) -> Option<&str> {
    if !subc_config::is_vault_reference(value) {
        return None;
    }
    let id = value.get("vault_ref")?.as_str()?;
    id.strip_prefix("apikey:")
        .filter(|name| !name.is_empty())
        .map(|_| id)
}

fn invalid_knowhow_api_key() -> ConfigIssue {
    issue(
        KNOWHOW_API_KEY_PATH,
        r#"knowhow.api_key must be a vault reference shaped {"vault_ref": "apikey:<name>"}. Store the key with `ck auth put` and reference it here; the key itself never goes in settings."#,
    )
}

pub fn core_config_schema() -> &'static Value {
    static SCHEMA: OnceLock<Value> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        serde_json::from_str(CORE_CONFIG_SCHEMA_JSON).expect("settings schema is JSON")
    })
}

pub fn managed_schema() -> &'static Schema {
    static SCHEMA: OnceLock<Schema> = OnceLock::new();
    SCHEMA.get_or_init(|| {
        Schema::new(core_config_schema().clone()).expect("managed settings schema is valid")
    })
}

pub fn parse_config_text(text: &str) -> Result<Value, Vec<ConfigIssue>> {
    let value = crate::jsonc::parse_jsonc_value(text)
        .map_err(|error| vec![ConfigIssue::invalid(&[], format!("invalid JSONC: {error}"))])?;
    parse_config_value(&value)
}

/// Check the user document locally using the same layer and effective rules as review.
pub fn parse_config_value(value: &Value) -> Result<Value, Vec<ConfigIssue>> {
    let mut issues = guard::guard_issues(value);
    if value
        .get("tools")
        .is_some_and(|tools| tools.get("mode").is_some())
    {
        issues.push(ConfigIssue::invalid(
            &["tools".into(), "mode".into()],
            "tools.mode was removed; the work tool surface is always enabled. Remove tools.mode from this config.",
        ));
    }
    if !issues.is_empty() {
        return Err(issues);
    }
    review_layers(&[LayerValue::new(Layer::User, value.clone())], None)
        .map(|tuple| tuple.effective)
        .map_err(|issue| vec![issue])
}

pub fn review_layers(
    layers: &[LayerValue],
    project: Option<&str>,
) -> Result<ReviewedTuple, ConfigIssue> {
    if layers.iter().any(|layer| {
        layer.layer == Layer::Project
            && layer.value.pointer(REMOTE_TOOLS_ENABLED_PATH) == Some(&Value::Bool(true))
    }) {
        return Err(issue(
            REMOTE_TOOLS_ENABLED_PATH,
            "Only user settings can enable remote tools. Remove this project setting or set it to false.",
        ));
    }
    let tuple = managed_schema()
        .review_tuple(
            layers,
            &ValidationContext::new(prefrontal_core::MODULE_ID, project.map(str::to_owned)),
        )
        .map_err(|error| {
            if error.path == KNOWHOW_API_KEY_PATH && error.code == RefusalCode::ValueInvalid {
                return invalid_knowhow_api_key();
            }
            if error.code == RefusalCode::ValueInvalid {
                if let Some(issue) = invalid_session_retention(&error.path) {
                    return issue;
                }
            }
            ConfigIssue {
                token: super::CONFIG_INVALID,
                path: error.path,
                message: format!(
                    "These settings don't match prefrontal's settings schema ({:?}).",
                    error.code
                ),
            }
        })?;
    validate_effective(&tuple.effective)?;
    Ok(tuple)
}

pub fn validate_effective(value: &Value) -> Result<(), ConfigIssue> {
    if let Some(key) = value.pointer(KNOWHOW_API_KEY_PATH) {
        if knowhow_api_key_record_id(key).is_none() {
            return Err(invalid_knowhow_api_key());
        }
    }
    static VALIDATOR: OnceLock<jsonschema::Validator> = OnceLock::new();
    let validator = VALIDATOR.get_or_init(|| {
        jsonschema::draft202012::new(core_config_schema()).expect("settings schema compiles")
    });
    if let Err(error) = validator.validate(value) {
        let path = error.instance_path().to_string();
        if let Some(issue) = invalid_session_retention(&path) {
            return Err(issue);
        }
        return Err(ConfigIssue {
            token: super::CONFIG_INVALID,
            path,
            message: "This value doesn't match prefrontal's settings schema.".into(),
        });
    }
    if let Some(knowhow) = value.get("knowhow") {
        if knowhow.get("provider").and_then(Value::as_str) == Some("openai-compatible") {
            // The managed schema enforces field types and layers but does not
            // support conditional requirements between sibling fields.
            let missing: Vec<_> = ["endpoint", "model", "api_key", "max_input_tokens"]
                .into_iter()
                .filter(|field| knowhow.get(field).is_none())
                .collect();
            if !missing.is_empty() {
                return Err(issue(
                    "/knowhow",
                    &format!(
                        "knowhow.provider is \"openai-compatible\", but these settings are missing: {}. Set them in your user settings.",
                        missing.join(", ")
                    ),
                ));
            }
        }
    }
    if let Some(cache) = value.get("cache") {
        crate::cache_policy::config_block(cache).map_err(|_| {
            issue(
                "/cache",
                "The cache policy is invalid: check its hours window and time zone.",
            )
        })?;
    }
    if let Some(quiet) =
        value.pointer(crate::worker_liveness::worker_liveness_service_watch::QUIET_HOURS_PATH)
    {
        for name in ["start", "end"] {
            if quiet
                .get(name)
                .and_then(Value::as_str)
                .and_then(crate::worker_liveness::worker_liveness_service_watch::parse_hhmm)
                .is_none()
            {
                return Err(issue(
                    crate::worker_liveness::worker_liveness_service_watch::QUIET_HOURS_PATH,
                    "Quiet hours need `start` and `end` as HH:MM on a 24-hour clock.",
                ));
            }
        }
    }
    if value
        .pointer("/remote_exec/default_demand")
        .and_then(Value::as_str)
        .is_some_and(|demand| demand.trim().is_empty())
    {
        return Err(issue(
            "/remote_exec/default_demand",
            "remote_exec.default_demand is blank: name a runner demand, such as \"linux\", or remove the key.",
        ));
    }
    Ok(())
}

fn invalid_session_retention(path: &str) -> Option<ConfigIssue> {
    match path.strip_prefix("/session_retention/")? {
        name @ ("masons" | "athena" | "sidekicks") => Some(issue(
            path,
            &format!("session_retention.{name} must be a whole number of days from 0 to 3650."),
        )),
        _ => None,
    }
}

fn issue(path: &str, reason: &str) -> ConfigIssue {
    ConfigIssue {
        token: super::CONFIG_INVALID,
        path: path.to_owned(),
        message: reason.to_owned(),
    }
}
