//! Remote execution authorization and the default demand for explicit runon calls.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Default)]
pub struct RemoteExecPolicy {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_demand: Option<String>,
}

impl<'de> Deserialize<'de> for RemoteExecPolicy {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            #[serde(default, deserialize_with = "present_bool")]
            enabled: Option<bool>,
            #[serde(default, deserialize_with = "present_demand")]
            default_demand: Option<String>,
        }
        let mut value = serde_json::Value::deserialize(deserializer)?;
        // Hosts and core restart independently. Old stored rows and running
        // bundles may still supply command matching; ignore it without emitting it.
        if let Some(object) = value.as_object_mut() {
            object.remove("commands");
        }
        let wire: Wire = serde_json::from_value(value).map_err(serde::de::Error::custom)?;
        Ok(Self {
            enabled: wire.enabled,
            default_demand: wire.default_demand,
        })
    }
}

fn present_bool<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<bool>, D::Error> {
    bool::deserialize(deserializer).map(Some)
}

fn present_demand<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

impl RemoteExecPolicy {
    pub fn validate(&self) -> Result<(), String> {
        if self.default_demand.as_ref().is_some_and(String::is_empty) {
            return Err("remote_exec.default_demand must not be empty".into());
        }
        Ok(())
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled == Some(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::store::ManagerTaskStore;
    use serde_json::json;

    #[test]
    fn config_preserves_absence_and_the_explicit_runon_demand() {
        let absent: RemoteExecPolicy = serde_json::from_value(json!({})).unwrap();
        assert_eq!(absent, RemoteExecPolicy::default());
        assert!(!absent.is_enabled());
        assert_eq!(serde_json::to_value(&absent).unwrap(), json!({}));
        let policy: RemoteExecPolicy = serde_json::from_value(json!({
            "enabled": true, "default_demand": "linux",
        }))
        .unwrap();
        policy.validate().unwrap();
        assert!(policy.is_enabled());
        assert_eq!(
            serde_json::to_value(policy).unwrap(),
            json!({
                "enabled": true, "default_demand": "linux",
            })
        );
    }

    #[test]
    fn legacy_commands_are_ignored_in_stored_and_forwarded_policies() {
        for commands in [json!(["cargo test"]), json!(null), json!({"old":true})] {
            let value = json!({"enabled":true,"default_demand":"linux","commands":commands});
            let policy: RemoteExecPolicy = serde_json::from_value(value.clone()).unwrap();
            let config =
                crate::module_config::ModuleConfig::from_value(Some(&json!({"remote_exec":value})))
                    .unwrap();
            assert_eq!(config.remote_exec, Some(policy.clone()));
            assert_eq!(
                serde_json::to_value(&policy).unwrap(),
                json!({"enabled":true,"default_demand":"linux"})
            );
            let scratch = prefrontal_test_support::ScratchDir::new("legacy-remote-policy");
            let store = prefrontal_core_store::open_migrated_for_tests(
                &prefrontal_core_store::dev_descriptor(
                    "legacy-remote-policy",
                    scratch.path().join("store.db").to_string_lossy(),
                ),
            )
            .unwrap();
            store
                .save_module_config(
                    &crate::remote_workspaces::config_key("/legacy"),
                    &value.to_string(),
                    1,
                )
                .unwrap();
            assert_eq!(
                crate::remote_workspaces::policy_for_repository(&store, "/legacy"),
                Some(policy)
            );
        }
    }

    #[test]
    fn config_refuses_unknown_keys_and_wrong_types() {
        for value in [
            json!({"enabled":"true"}),
            json!({"enabled":null}),
            json!({"command":[]}),
            json!({"default_demand":4}),
            json!({"default_demand":null}),
            json!(null),
        ] {
            assert!(
                serde_json::from_value::<RemoteExecPolicy>(value.clone()).is_err(),
                "{value}"
            );
        }
        let empty: RemoteExecPolicy = serde_json::from_value(json!({"default_demand":""})).unwrap();
        assert!(empty.validate().is_err());
    }
}
