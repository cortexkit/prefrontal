//! CLI diagnostics for retired keys and settings owned by another file.
//!
//! `--check-config` runs these before schema validation so it can name the
//! replacement setting. The daemon refuses unknown keys without calling review.

use std::path::PathBuf;

use serde_json::Value;

use super::{ConfigIssue, CONFIG_INVALID, CONFIG_KEY_REMOVED};

fn routing_config_file() -> PathBuf {
    let path = PathBuf::from(cortexkit_store_types::resolve_config_home())
        .join("cortexkit")
        .join("striatum.jsonc");
    std::path::absolute(&path).unwrap_or(path)
}

/// A removed config key, named by its full dotted path. A key with `moved_to`
/// has a replacement in the routing file; every other key is simply deleted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemovedConfigKey {
    pub path: &'static [&'static str],
    pub moved_to: Option<&'static str>,
}

const fn deleted(path: &'static [&'static str]) -> RemovedConfigKey {
    RemovedConfigKey {
        path,
        moved_to: None,
    }
}

const fn moved(path: &'static [&'static str], to: &'static str) -> RemovedConfigKey {
    RemovedConfigKey {
        path,
        moved_to: Some(to),
    }
}

/// Retired settings refused by name before checking the declared schema.
pub const REMOVED_CONFIG_KEYS: &[RemovedConfigKey] = &[
    moved(
        &["workers", "service_tier"],
        "consumers[\"prefrontal.mason\"].service_tier",
    ),
    deleted(&["background_task", "taskTtlMs"]),
    deleted(&["background_task", "maxToolCalls"]),
    deleted(&["background_task", "circuitBreaker"]),
    deleted(&["background_task", "detachedStaleTimeoutMs"]),
    deleted(&["work_graph", "enabled"]),
    deleted(&["enqueue_user_message", "allow"]),
    deleted(&["gather_context", "max_package_tokens"]),
    deleted(&["waker", "route_overrides"]),
    deleted(&["waker", "events_poll_minutes"]),
    deleted(&["waker", "reaction_connections"]),
    deleted(&["tools", "compat", "entorhinal_session_registration"]),
    deleted(&["athena", "max_panel_size"]),
    deleted(&["athena", "iq_floor"]),
    deleted(&["athena", "spec"]),
    moved(&["athena", "members"], "panels"),
    moved(&["athena", "synthesizer"], "consumers.synthesizer.pin"),
    deleted(&["athena", "campaign"]),
    moved(&["athena", "campaign", "members"], "panels.lab"),
    moved(
        &["athena", "campaign", "planner_model"],
        "consumers.lab_planner.pin",
    ),
    moved(
        &["athena", "campaign", "plannerModel"],
        "consumers.lab_planner.pin",
    ),
    deleted(&["push"]),
    deleted(&["agent_name"]),
    deleted(&["phone_push", "sender_keys"]),
];

/// The refusal text for a removed key: the token, the dotted path, then the
/// action to take.
pub fn removed_config_key_message(key: &RemovedConfigKey) -> String {
    let dotted = key.path.join(".");
    if dotted == "workers.service_tier" {
        return "config_key_removed: workers.service_tier; service tiers are routing settings now, so delete this key and set consumers[\"prefrontal.mason\"].service_tier in this project's .cortexkit/striatum.jsonc".into();
    }
    match key.moved_to {
        None => format!("{CONFIG_KEY_REMOVED}: {dotted}; delete this key"),
        Some(to) => {
            let path = routing_config_file();
            format!(
                "{CONFIG_KEY_REMOVED}: {dotted}; move it to {to} in {}",
                path.display()
            )
        }
    }
}

/// True when the object reached by every segment but the last carries the
/// last segment as its own key.
fn has_nested_key(value: &Value, path: &[&str]) -> bool {
    let Some((last, parents)) = path.split_last() else {
        return false;
    };
    let mut current = value;
    for segment in parents {
        match current.as_object().and_then(|object| object.get(*segment)) {
            Some(next) => current = next,
            None => return false,
        }
    }
    current
        .as_object()
        .is_some_and(|object| object.contains_key(*last))
}

fn root_issue(key: &str, message: String) -> ConfigIssue {
    ConfigIssue {
        token: CONFIG_INVALID,
        path: key.to_string(),
        message,
    }
}

/// Every issue the root guard reports for `value`, in the guard's order. An
/// empty result means the object stage runs.
pub fn guard_issues(value: &Value) -> Vec<ConfigIssue> {
    let Some(object) = value.as_object() else {
        return Vec::new();
    };
    let mut issues = Vec::new();
    let model_routing = ["model", "routing"].join("_");
    if object.contains_key(&model_routing) {
        issues.push(root_issue(
            &model_routing,
            format!("model_routing does not belong in this file; configure routing in {} instead (consumers, models, providers, runners, accounts)", routing_config_file().display()),
        ));
    }
    if object.contains_key("model_families") {
        issues.push(root_issue(
            "model_families",
            "model_families has been removed; the striatum module takes model families from the live Fusiform catalog, so delete this block".to_string(),
        ));
    }
    if object.contains_key("model_capabilities") {
        issues.push(root_issue(
            "model_capabilities",
            "model_capabilities has been removed; the striatum module owns the live Fusiform catalog".to_string(),
        ));
    }
    for key in REMOVED_CONFIG_KEYS {
        if has_nested_key(value, key.path) {
            issues.push(ConfigIssue {
                token: CONFIG_KEY_REMOVED,
                path: key.path.join("."),
                message: removed_config_key_message(key),
            });
        }
    }
    issues
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn routing_remedies_name_the_resolved_config_file() {
        use prefrontal_test_support::{
            current_test_exe, fenced_command, fenced_subc_env_dir, ScratchDir,
        };

        const CHILD: &str = "PREFRONTAL_ROUTING_CONFIG_TEST";
        if let Some(case) = std::env::var_os(CHILD) {
            let root =
                PathBuf::from(std::env::var_os("PREFRONTAL_ROUTING_CONFIG_TEST_ROOT").unwrap());
            let config = match case.to_str().unwrap() {
                "xdg" => fenced_subc_env_dir(&root, "XDG_CONFIG_HOME"),
                #[cfg(windows)]
                "appdata" => fenced_subc_env_dir(&root, "APPDATA"),
                #[cfg(windows)]
                "userprofile" => fenced_subc_env_dir(&root, "USERPROFILE")
                    .join("AppData")
                    .join("Roaming"),
                "home" => fenced_subc_env_dir(&root, "HOME").join(".config"),
                _ => unreachable!(),
            };
            let file = config.join("cortexkit").join("striatum.jsonc");
            let issues = guard_issues(&serde_json::json!({
                "model_routing": {},
                "athena": { "members": [] },
            }));
            assert_eq!(issues.len(), 2);
            for issue in issues {
                assert!(
                    issue.message.contains(&file.display().to_string()),
                    "{}",
                    issue.message
                );
            }
            return;
        }

        let scratch = ScratchDir::new("routing-config-home");
        let cases: &[&str] = if cfg!(windows) {
            &["xdg", "appdata", "userprofile", "home"]
        } else {
            &["xdg", "home"]
        };
        for &case in cases {
            let mut child = fenced_command(current_test_exe().unwrap(), scratch.path());
            child
                .args([
                    "--exact",
                    "core_config::guard::tests::routing_remedies_name_the_resolved_config_file",
                ])
                .env("PREFRONTAL_ROUTING_CONFIG_TEST_ROOT", scratch.path())
                .env(CHILD, case);
            if case != "xdg" {
                child.env_remove("XDG_CONFIG_HOME");
            }
            if matches!(case, "userprofile" | "home") {
                child.env_remove("APPDATA");
            }
            if case == "home" {
                child.env_remove("USERPROFILE");
            }
            if case == "appdata" {
                child.env_remove("HOME");
            }
            let output = child.output().unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.contains("1 passed"),
                "{case}: {stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
    }
}
