//! Worker-substrate identity helpers.
//!
//! A task records the runner that owns its session. Tasks that ended before runners
//! existed ran on the old OpenCode plugin and record none; they are only read.

use serde::{Deserialize, Serialize};

/// The runner and harness that own a worker session.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct WorkerPlacement {
    pub module: String,
    pub harness: String,
}

impl<'de> Deserialize<'de> for WorkerPlacement {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct StoredPlacement {
            module: String,
            harness: String,
        }

        let StoredPlacement { module, harness } = StoredPlacement::deserialize(deserializer)?;
        Ok(Self::new(&module, Some(&harness)))
    }
}

impl Default for WorkerPlacement {
    fn default() -> Self {
        Self::new("broca", None)
    }
}

impl WorkerPlacement {
    pub fn new(module: &str, harness: Option<&str>) -> Self {
        // Routing can split Broca model choices across harness labels, but
        // those labels do not identify different Prefrontal worker sessions.
        let harness = match module {
            "broca" => module,
            _ => harness.unwrap_or(module),
        };
        Self {
            module: module.to_owned(),
            harness: harness.to_owned(),
        }
    }

    /// Read a historical substrate when a session predates explicit placement.
    pub fn from_substrate(substrate: Option<&str>) -> Self {
        match substrate {
            Some("thalamus-opencode") => Self::new("thalamus-harness", Some("opencode")),
            _ => Self::default(),
        }
    }

    /// Read the selected runner from the model's `runner` field.
    pub fn from_model(model: &serde_json::Value) -> Option<Self> {
        let runner = model.get("runner")?;
        let module = runner
            .get("module")?
            .as_str()
            .filter(|name| !name.is_empty())?;
        Some(Self::new(
            module,
            runner.get("harness").and_then(serde_json::Value::as_str),
        ))
    }

    pub fn for_task(model_json: Option<&str>, substrate: Option<&str>) -> Self {
        Self::stored_for_task(model_json, substrate).unwrap_or_default()
    }

    pub fn stored_for_task(model_json: Option<&str>, substrate: Option<&str>) -> Option<Self> {
        model_json
            .and_then(|raw| serde_json::from_str(raw).ok())
            .as_ref()
            .and_then(Self::from_model)
            .or_else(|| {
                WorkerSubstrate::parse(substrate)
                    .filter(|substrate| substrate.is_llm_runner())
                    .map(|substrate| Self::from_substrate(Some(substrate.as_db_str())))
            })
    }
}

/// Stable owner-provider id used for tasks executed by the Broca substrate.
pub const BROCA_SUBSTRATE_OWNER: &str = "substrate:broca";
/// Historical Pi owner id, retained to identify persisted task records.
pub const PI_SUBSTRATE_OWNER: &str = "substrate:pi";

/// The worker harness that owns a background task's child session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkerSubstrate {
    #[serde(rename = "broca")]
    Broca,
    #[serde(rename = "pi")]
    Pi,
    #[serde(rename = "thalamus-opencode")]
    ThalamusOpencode,
}

/// Name used by owner-routing helpers for substrate owners.
pub type SubstrateKind = WorkerSubstrate;

impl WorkerSubstrate {
    /// Parse a stored token. A missing one, or the `opencode` a few early rows carry, is a
    /// worker that ended before runners existed.
    pub fn parse(token: Option<&str>) -> Option<Self> {
        match token.map(str::trim).filter(|s| !s.is_empty()) {
            Some("broca") => Some(Self::Broca),
            Some("pi") => Some(Self::Pi),
            Some("thalamus-opencode") => Some(Self::ThalamusOpencode),
            _ => None,
        }
    }

    /// The persisted token.
    pub fn as_db_str(self) -> &'static str {
        match self {
            Self::Broca => "broca",
            Self::Pi => "pi",
            Self::ThalamusOpencode => "thalamus-opencode",
        }
    }

    /// Whether the worker uses the shared llm-runner lifecycle rather than host RPCs.
    pub fn is_llm_runner(self) -> bool {
        matches!(self, Self::Broca | Self::ThalamusOpencode)
    }

    /// The stable owner-provider id for a task on this substrate.
    pub fn owner_provider_id(self) -> String {
        match self {
            Self::Broca => BROCA_SUBSTRATE_OWNER.to_string(),
            // Thalamus uses the Broca owner id to enter the shared llm-runner
            // lifecycle; the task's stored substrate selects the carrier module.
            Self::ThalamusOpencode => BROCA_SUBSTRATE_OWNER.to_string(),
            Self::Pi => PI_SUBSTRATE_OWNER.to_string(),
        }
    }
}

/// Return the substrate represented by a synthetic owner id, if any.
pub fn is_substrate_owner(provider_id: &str) -> Option<SubstrateKind> {
    match provider_id {
        BROCA_SUBSTRATE_OWNER => Some(WorkerSubstrate::Broca),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broca_placement_normalizes_selected_and_stored_harnesses() {
        let runner = serde_json::json!({"module":"broca","harness":"broca-uncapped"});
        let model = serde_json::json!({"runner":runner});
        assert_eq!(
            WorkerPlacement::from_model(&model),
            Some(WorkerPlacement::default())
        );
        assert_eq!(
            WorkerPlacement::stored_for_task(Some(&model.to_string()), None),
            Some(WorkerPlacement::default())
        );
        assert_eq!(
            serde_json::from_value::<WorkerPlacement>(runner).unwrap(),
            WorkerPlacement::default()
        );
    }

    #[test]
    fn stored_placement_distinguishes_historical_host_rows_from_placed_workers() {
        assert_eq!(WorkerPlacement::stored_for_task(None, None), None);
        assert_eq!(
            WorkerPlacement::stored_for_task(None, Some("opencode")),
            None
        );
        assert_eq!(WorkerPlacement::stored_for_task(None, Some("pi")), None);
        assert_eq!(
            WorkerPlacement::stored_for_task(None, Some("broca")),
            Some(WorkerPlacement::default())
        );
        assert_eq!(
            WorkerPlacement::stored_for_task(
                Some(r#"{"runner":{"module":"thalamus-harness","harness":"claude-code"}}"#),
                None
            ),
            Some(WorkerPlacement::new(
                "thalamus-harness",
                Some("claude-code")
            )),
        );
    }

    #[test]
    fn parses_only_canonical_substrate_names() {
        assert_eq!(
            WorkerSubstrate::parse(Some("thalamus-opencode")),
            Some(WorkerSubstrate::ThalamusOpencode)
        );
        assert_eq!(
            serde_json::to_string(&WorkerSubstrate::ThalamusOpencode).unwrap(),
            "\"thalamus-opencode\""
        );
        assert!(WorkerSubstrate::ThalamusOpencode.is_llm_runner());
        for ended_before_runners in [None, Some(""), Some("opencode")] {
            assert_eq!(WorkerSubstrate::parse(ended_before_runners), None);
        }
        assert_eq!(
            WorkerSubstrate::parse(Some("broca")),
            Some(WorkerSubstrate::Broca)
        );
        assert_eq!(
            WorkerSubstrate::parse(Some("pi")),
            Some(WorkerSubstrate::Pi)
        );
        assert_eq!(WorkerSubstrate::Pi.as_db_str(), "pi");
        assert_eq!(
            serde_json::to_string(&WorkerSubstrate::Pi).unwrap(),
            "\"pi\""
        );
        assert_eq!(
            serde_json::from_str::<WorkerSubstrate>("\"pi\"").unwrap(),
            WorkerSubstrate::Pi
        );
        for legacy in ["open_code", "llm_runner", "llm-runner", "runner"] {
            assert_eq!(WorkerSubstrate::parse(Some(legacy)), None);
        }
        assert_eq!(WorkerSubstrate::parse(Some("bogus")), None);
    }

    #[test]
    fn substrate_owner_helper_identifies_canonical_substrates() {
        assert_eq!(
            is_substrate_owner(BROCA_SUBSTRATE_OWNER),
            Some(WorkerSubstrate::Broca)
        );
        assert_eq!(is_substrate_owner(PI_SUBSTRATE_OWNER), None);
        assert_eq!(WorkerSubstrate::Pi.owner_provider_id(), PI_SUBSTRATE_OWNER);
        assert_eq!(is_substrate_owner("prefrontal-host:abc"), None);
    }
}
