//! Shared card bodies and validation for core-owned consent/v1 flow and package requests.
use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

mod structure;
pub use structure::{Capabilities, Comparison, ComparisonRow};

pub const RETENTION_MS: i64 = 24 * 60 * 60 * 1000;
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ConsentOption {
    pub id: String,
    pub label: String,
    pub effect: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_step: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub kind: String,
    pub label: String,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Fact {
    pub label: String,
    pub value: String,
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Preview {
    pub label: String,
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct PackageCard {
    pub package: String,
    pub version: i64,
    pub code_hash: String,
    pub script: String,
    pub manifest_json: String,
}

impl PackageCard {
    pub fn dedup_key(&self) -> String {
        format!(
            "package:{}:{}:{}",
            self.package, self.version, self.code_hash
        )
    }

    fn install_card(&self) -> crate::flow_install::FlowInstallCard {
        crate::flow_install::FlowInstallCard {
            flow_id: self.package.clone(),
            version: self.version,
            code_hash: self.code_hash.clone(),
            install_id: None,
            script: self.script.clone(),
            manifest_json: self.manifest_json.clone(),
            author: json!({"operator": true}),
            placement: None,
            warnings: Value::Null,
            dry_run_summary: Value::Null,
            token_usage: Value::Null,
            dry_run_text: None,
            flow_identity: None,
            secrets: None,
        }
    }

    fn grants(&self) -> Result<Vec<crate::flow_install::FlowInstallGrant>, Refusal> {
        crate::flow_package::validate_package_id(&self.package)
            .map_err(|_| Refusal::new("package_id_invalid", "invalid package id"))?;
        let card = self.install_card();
        let manifest = card.manifest()?;
        let grants = card.grants(&manifest)?;
        if grants.iter().any(|grant| grant.agent_id != "$self") {
            return Err(Refusal::new(
                "package_names_agent",
                "package grants must name $self",
            ));
        }
        Ok(grants)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ConsentRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub package: Option<PackageCard>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flow_install: Option<crate::flow_install::FlowInstallCard>,
    pub kind: String,
    pub title: String,
    pub prompt: String,
    pub options: Vec<ConsentOption>,
    pub default: String,
    pub urgency: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup_key: Option<String>,
    pub on_expiry: String,
    pub material_damage: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration: Option<Value>,
    /// The requester must explicitly identify an approval that cannot be reused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub single_use: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub args_digest: Option<String>,
    pub late_execution: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_ref: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session_ref: Option<String>,
    pub target: Target,
    #[serde(default)]
    pub facts: Vec<Fact>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview: Option<Preview>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub explanation: Option<Preview>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub changes: Option<Preview>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "structure::present"
    )]
    pub warnings: Option<Vec<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "structure::present"
    )]
    pub comparison: Option<Comparison>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "structure::present"
    )]
    pub capabilities: Option<Capabilities>,
    pub expires_in_ms: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Refusal {
    pub code: &'static str,
    pub message: String,
}
impl Refusal {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}
impl ConsentRequest {
    pub fn decode(body: Value) -> Result<Self, Refusal> {
        let request: Self = serde_json::from_value(body)
            .map_err(|e| Refusal::new("elicitation_invalid_request", e.to_string()))?;
        request.validate()?;
        Ok(request)
    }
    pub fn validate(&self) -> Result<(), Refusal> {
        structure::validate(self)?;
        let invalid = |message| Refusal::new("elicitation_invalid_request", message);
        if self.kind != "package" && self.package.is_some() {
            return Err(invalid("package body requires package kind"));
        }
        if self.kind == "package" {
            if self.flow_install.is_some()
                || self.session_ref.is_some()
                || self.parent_session_ref.is_some()
            {
                return Err(invalid(
                    "package cannot carry other cards or session references",
                ));
            }
            let card = self
                .package
                .as_ref()
                .ok_or_else(|| invalid("missing package"))?;
            card.grants()?;
            if self.args_digest.as_deref() != Some(&card.code_hash)
                || self.dedup_key.as_deref() != Some(&card.dedup_key())
            {
                return Err(invalid(
                    "package args_digest and dedup_key must match its identity",
                ));
            }
            if self.options.len() != 2
                || self.options.iter().filter(|o| o.effect == "grant").count() != 1
                || self
                    .options
                    .iter()
                    .filter(|o| o.effect == "decline")
                    .count()
                    != 1
            {
                return Err(invalid("package needs exactly grant and decline"));
            }
        }
        if self.kind == "flow_install" {
            let card = self
                .flow_install
                .as_ref()
                .ok_or_else(|| invalid("missing flow_install"))?;
            card.validate_install_id()?;
            card.manifest()?;
            if self.args_digest.as_deref() != Some(&card.code_hash) {
                return Err(Refusal::new(
                    "flow_install_hash_mismatch",
                    "args_digest differs",
                ));
            }
            if self.options.len() != 2
                || self.options.iter().filter(|o| o.effect == "grant").count() != 1
                || self
                    .options
                    .iter()
                    .filter(|o| o.effect == "decline")
                    .count()
                    != 1
            {
                return Err(invalid("flow install needs exactly grant and decline"));
            }
        }
        if !matches!(self.kind.as_str(), "flow_install" | "package") {
            return Err(Refusal::new(
                "elicitation_unknown_kind",
                "only flow_install and package are supported",
            ));
        }
        if self.title.trim().is_empty() || self.prompt.trim().is_empty() || self.options.is_empty()
        {
            return Err(invalid("title, prompt and nonempty options are required"));
        }
        let mut ids = HashSet::new();
        for option in &self.options {
            if option.id.trim().is_empty()
                || option.label.trim().is_empty()
                || !ids.insert(&option.id)
            {
                return Err(invalid(
                    "option ids must be unique and nonempty; labels must be nonempty",
                ));
            }
            if option
                .next_step
                .as_ref()
                .is_some_and(|step| step.chars().count() > 200)
            {
                return Err(invalid("option next_step must be at most 200 characters"));
            }
        }
        let default = self
            .options
            .iter()
            .find(|o| o.id == self.default)
            .ok_or_else(|| invalid("default must name an option"))?;
        if default.effect != "decline" || self.on_expiry != "deny" {
            return Err(Refusal::new(
                "elicitation_fail_closed_required",
                "consent requires a decline default and on_expiry deny",
            ));
        }
        if !matches!(self.urgency.as_str(), "low" | "normal" | "high")
            || !matches!(self.late_execution.as_str(), "execute" | "notify_only")
        {
            return Err(invalid("invalid urgency or late_execution"));
        }
        if self.expires_in_ms <= 0 || self.expires_in_ms > RETENTION_MS {
            return Err(invalid(
                "expires_in_ms must be positive and at most 24 hours",
            ));
        }
        if self
            .args_digest
            .as_ref()
            .is_none_or(|s| s.trim().is_empty())
            && self.scope.is_none()
        {
            return Err(invalid("provide args_digest or scope"));
        }
        if self.target.kind.trim().is_empty() || self.target.label.trim().is_empty() {
            return Err(invalid("target kind and label must be nonempty"));
        }
        Ok(())
    }
}
