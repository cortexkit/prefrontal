//! Runtime settings forwarded by host plugins and read from config files.

use serde::{Deserialize, Serialize};
use serde_json::Value;

// The transport adds these fields when a host pushes its configuration.
pub const SUBSTRATE_SCOPE_PROJECT_PARAM: &str = "substrateScopeProjectId";
pub const SUBSTRATE_SCOPE_ORIGIN_PARAM: &str = "substrateScopeOrigin";
/// How long a parked recovery owner or scheduled wake waits before it is
/// retried. This used to be the `recovery.parked_owner_backstop_ms` setting.
pub const PARKED_OWNER_BACKSTOP_MS: i64 = 5 * 60_000;

/// Module settings for runtime behavior.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Default)]
pub struct ModuleConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_exec: Option<crate::remote_exec_policy::RemoteExecPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workers: Option<WorkersConfig>,
}

/// Older host bundles and stored settings can contain retired keys. Ignore
/// them while rejecting every other unknown module setting.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModuleConfigWire {
    #[serde(rename = "entorhinal_session_registration")]
    _retired_entorhinal_session_registration: Option<serde::de::IgnoredAny>,
    #[serde(rename = "flows")]
    _retired_flows: Option<serde::de::IgnoredAny>,
    #[serde(rename = "harness")]
    _retired_harness: Option<serde::de::IgnoredAny>,
    // Removed settings that rows stored by older versions still carry.
    #[serde(rename = "session_addressing_retired")]
    _retired_session_addressing: Option<serde::de::IgnoredAny>,
    #[serde(rename = "recovery")]
    _retired_recovery: Option<serde::de::IgnoredAny>,
    #[serde(default)]
    remote_exec: Option<crate::remote_exec_policy::RemoteExecPolicy>,
    #[serde(default)]
    workers: Option<WorkersConfig>,
}

impl<'de> Deserialize<'de> for ModuleConfig {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let wire = ModuleConfigWire::deserialize(deserializer)?;
        Ok(Self {
            remote_exec: wire.remote_exec,
            workers: wire.workers,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct WorkersConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_running: Option<std::num::NonZeroU32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<bool>,
}

impl ModuleConfig {
    pub fn from_value(value: Option<&Value>) -> Result<Self, String> {
        Ok(Self::from_value_with_supplied(value)?.0)
    }

    /// Parse like [`ModuleConfig::from_value`], and also return the unwrapped
    /// object the caller actually supplied (`{}` when nothing was supplied).
    ///
    /// The supplied object is what gets persisted. Persisting the parsed
    /// config instead would write every serde default of the build doing the
    /// write, freezing them: a later change to a default would never reach an
    /// operator who never set that field. The supplied object is always
    /// unwrapped (never a request envelope) and has already parsed and
    /// validated, so rehydration reads back exactly the operator's fields and
    /// resolves the rest from the defaults of the build that reads it.
    pub fn from_value_with_supplied(value: Option<&Value>) -> Result<(Self, Value), String> {
        let Some(value) = value else {
            return Ok((Self::default(), Value::Object(Default::default())));
        };
        let value = value.get("module_config").unwrap_or(value);
        let config: Self = serde_json::from_value(value.clone())
            .map_err(|error| format!("module config: {error}"))?;
        if let Some(policy) = &config.remote_exec {
            policy.validate()?;
        }
        // The wire decoder accepts retired keys, but they must not be stored again.
        let mut supplied = value.clone();
        if let Some(object) = supplied.as_object_mut() {
            object.remove("entorhinal_session_registration");
            object.remove("flows");
            object.remove("harness");
            object.remove("session_addressing_retired");
            object.remove("recovery");
        }
        Ok((config, supplied))
    }

    pub fn from_json(raw: &str) -> Result<Self, String> {
        let value: Value = serde_json::from_str(raw)
            .map_err(|error| format!("stored module config is not JSON: {error}"))?;
        Self::from_value(Some(&value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn retired_settings_do_not_hide_other_stored_settings() {
        let stored = json!({
            "harness": {"attach": {"attach_all": true}},
            "session_addressing_retired": true,
            "recovery": {"parked_owner_backstop_ms": 60000},
            "remote_exec": {"enabled": true, "default_demand": "linux"}
        });
        let (config, supplied) = ModuleConfig::from_value_with_supplied(Some(&stored)).unwrap();
        assert!(config.remote_exec.is_some());
        assert_eq!(
            supplied,
            json!({"remote_exec": {"enabled": true, "default_demand": "linux"}})
        );
        assert!(serde_json::to_value(config)
            .unwrap()
            .get("harness")
            .is_none());
    }
}
