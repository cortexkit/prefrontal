//! The declared Prefrontal settings schema, startup conversion, and applied views.

pub mod applied;
pub mod cache;
pub mod convert;
pub mod guard;
pub mod paths;
pub mod quiet_hours;
pub mod review;
pub mod schema;

#[cfg(test)]
mod tests;

pub use applied::AppliedSettings;
pub use guard::{removed_config_key_message, RemovedConfigKey, REMOVED_CONFIG_KEYS};
pub use paths::{global_config_path, project_config_path, CONFIG_BASENAME};
pub use schema::{parse_config_text, parse_config_value};

pub const CONFIG_KEY_REMOVED: &str = "config_key_removed";
pub const CONFIG_INVALID: &str = "config_invalid";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigIssue {
    pub token: &'static str,
    pub path: String,
    pub message: String,
}

impl ConfigIssue {
    pub fn invalid(path: &[String], message: impl Into<String>) -> Self {
        Self {
            token: CONFIG_INVALID,
            path: path.join("."),
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigRefusal {
    pub file: std::path::PathBuf,
    pub issues: Vec<ConfigIssue>,
}

impl ConfigRefusal {
    pub fn token(&self) -> &'static str {
        if self
            .issues
            .iter()
            .any(|issue| issue.token == CONFIG_KEY_REMOVED)
        {
            CONFIG_KEY_REMOVED
        } else {
            CONFIG_INVALID
        }
    }

    pub fn message(&self) -> String {
        let detail = self
            .issues
            .iter()
            .map(|issue| {
                if issue.message.starts_with(issue.token) {
                    issue.message.clone()
                } else if issue.path.is_empty() {
                    format!("{}: {}", issue.token, issue.message)
                } else {
                    format!("{}: {}: {}", issue.token, issue.path, issue.message)
                }
            })
            .collect::<Vec<_>>()
            .join("; ");
        format!("{} in {}", detail, self.file.display())
    }
}
