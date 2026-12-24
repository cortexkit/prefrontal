use super::run_catalog::{CatalogReads, ProviderAnswer, RunCatalog};
use super::HeadTools;
use crate::codemode_scope::CatalogTool;
use crate::flow_relay::HeadScope;
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use subc_protocol::ErrorBody;

/// Discovery results and admission evidence for one program list.
pub struct ObservedRunCatalog {
    pub(crate) modules: Vec<Value>,
    pub(crate) live_plugin_tools: BTreeSet<String>,
    /// Each admitted provider's own answer, by module id.
    answers: BTreeMap<String, ProviderAnswer>,
    observations: RunCatalogObservations,
    head_tools: Option<Arc<HeadTools>>,
}

impl From<Vec<Value>> for ObservedRunCatalog {
    fn from(modules: Vec<Value>) -> Self {
        Self {
            modules,
            live_plugin_tools: BTreeSet::new(),
            answers: BTreeMap::new(),
            observations: RunCatalogObservations::default(),
            head_tools: None,
        }
    }
}

#[derive(Default)]
pub(super) struct RunCatalogObservations {
    pub(super) providers: Vec<RunProviderObservation>,
    pub(super) failures: Vec<RunProviderFailure>,
    pub(super) reads: CatalogReads,
}

#[derive(Serialize)]
pub(crate) struct RunProviderFailure {
    pub(crate) module: String,
    pub(crate) code: String,
    pub(crate) message: String,
}

impl RunProviderFailure {
    pub(super) fn new(module: &str, error: &ErrorBody) -> Self {
        Self {
            module: module.to_owned(),
            code: error.code.clone(),
            message: error.message.clone(),
        }
    }

    pub(crate) fn is_transient(&self) -> bool {
        // A program catalog read is read-only, so transport loss and provider
        // availability can leave the provider out without hiding executed work.
        // Authority refusals, malformed replies, encoding failures, and unknown
        // codes stay fatal: none of them establishes that the provider is down.
        matches!(
            self.code.as_str(),
            "preflight_admission_retry_exhausted"
                | "preflight_not_sent"
                | "preflight_unavailable"
                | "preflight_unreachable"
                | "preflight_retry_exhausted"
                | "preflight_queue_timeout"
                | "preflight_transport"
                | "preflight_timeout"
                | "preflight_scope_unavailable"
                | "module_warming"
                | "module_reloading"
                | "module_restarting"
                | "target_unavailable"
        )
    }
}

pub(super) struct RunProviderObservation {
    pub(super) provider: String,
    pub(super) preset: Option<String>,
    pub(super) reply_tool_count: Option<usize>,
    pub(super) refusal_code: Option<String>,
    pub(super) cause: &'static str,
}

impl RunProviderObservation {
    pub(super) fn new(
        provider: &str,
        preset: Option<&str>,
        reply_tool_count: Option<usize>,
        refusal_code: Option<String>,
        cause: &'static str,
    ) -> Self {
        Self {
            provider: provider.to_owned(),
            preset: preset.map(str::to_owned),
            reply_tool_count,
            refusal_code,
            cause,
        }
    }
}

pub(super) fn reply_admission_cause(count: Option<usize>) -> &'static str {
    if count == Some(0) {
        "empty_reply"
    } else {
        "no_admitted_program_tools"
    }
}

impl ObservedRunCatalog {
    pub(super) fn with_observations(
        catalog: RunCatalog,
        observations: RunCatalogObservations,
        head_tools: Arc<HeadTools>,
    ) -> Self {
        Self {
            modules: catalog.modules,
            live_plugin_tools: catalog.live_plugin_tools,
            answers: catalog.answers,
            observations,
            head_tools: Some(head_tools),
        }
    }

    pub(crate) fn take_failures(&mut self) -> Vec<RunProviderFailure> {
        std::mem::take(&mut self.observations.failures)
    }

    pub(crate) fn take_answers(&mut self) -> BTreeMap<String, ProviderAnswer> {
        std::mem::take(&mut self.answers)
    }

    pub(crate) fn reads(&self) -> CatalogReads {
        self.observations.reads
    }

    pub(crate) fn warn_empty(
        self,
        scope: &HeadScope,
        before_config: &BTreeSet<String>,
        tools: &[CatalogTool],
    ) {
        let Some(head_tools) = self.head_tools else {
            return;
        };
        for mut observation in self.observations.providers {
            if tools.iter().any(|tool| tool.module == observation.provider) {
                continue;
            }
            // These modules offer programs nothing by design.
            if matches!(
                observation.cause,
                "no_tool_provider_claim" | "no_run_capability"
            ) {
                continue;
            }
            if before_config.contains(&observation.provider) {
                observation.cause = "filtered_by_live_config";
            }
            head_tools.warn_empty_run_catalog(scope, &observation);
        }
    }
}

impl HeadTools {
    pub(super) fn warn_empty_run_catalog(
        &self,
        scope: &HeadScope,
        observation: &RunProviderObservation,
    ) {
        let first = self
            .catalogs
            .lock()
            .unwrap()
            .empty_run_catalog_logged
            .insert((
                scope.scope_ref.clone(),
                scope.scope_epoch,
                observation.provider.clone(),
                observation.cause,
            ));
        if first {
            tracing::warn!(
                scope_ref = %scope.scope_ref,
                scope_epoch = scope.scope_epoch,
                harness = %scope.harness,
                provider = %observation.provider,
                cause = observation.cause,
                preset = ?observation.preset,
                reply_tool_count = ?observation.reply_tool_count,
                refusal_code = ?observation.refusal_code,
                "codemode_head_catalog_no_routes"
            );
        }
    }
}

#[cfg(test)]
#[test]
fn run_provider_failure_classification_covers_every_preflight_code() {
    for (code, transient) in [
        ("preflight_admission_retry_exhausted", true),
        ("preflight_not_sent", true),
        ("preflight_unavailable", true),
        ("preflight_unreachable", true),
        ("preflight_retry_exhausted", true),
        ("preflight_queue_timeout", true),
        ("preflight_transport", true),
        ("preflight_timeout", true),
        ("preflight_scope_unavailable", true),
        ("module_warming", true),
        ("module_reloading", true),
        ("module_restarting", true),
        ("target_unavailable", true),
        ("preflight_scope_refused", false),
        ("preflight_encode", false),
        ("preflight_malformed", false),
        // Deferred host validation is a diagnostic, not a provider failure.
        ("preflight_deferred", false),
        ("plan_param_refused", false),
        ("confine_requires_scoped_worker", false),
        ("config_divergence", false),
        ("scope_owner_mismatch", false),
        ("catalog_fetch_failed", false),
        ("preflight_future_refusal", false),
    ] {
        let failure = RunProviderFailure::new("provider", &ErrorBody::new(code, "failure"));
        assert_eq!(failure.is_transient(), transient, "{code}");
    }
}

#[cfg(test)]
#[test]
fn head_program_catalog_remembers_only_empty_provider_warnings() {
    let head_tools = Arc::new(HeadTools::new(
        crate::relay_custody::test_store(),
        Default::default(),
    ));
    let scope = HeadScope {
        agent_id: "agent".into(),
        session_id: "session".into(),
        harness: "opencode2".into(),
        scope_ref: "head-scope".into(),
        scope_epoch: 3,
        attributes: Default::default(),
    };
    let observe =
        |provider, cause| RunProviderObservation::new(provider, None, Some(0), None, cause);
    for _ in 0..2 {
        ObservedRunCatalog::with_observations(
            RunCatalog {
                modules: Vec::new(),
                live_plugin_tools: BTreeSet::new(),
                answers: BTreeMap::new(),
            },
            RunCatalogObservations {
                providers: vec![
                    observe("omitted", "empty_reply"),
                    observe("kept", "empty_reply"),
                    observe("omitted", "catalog_refused"),
                    observe("no-tools", "no_tool_provider_claim"),
                    observe("not-for-programs", "no_run_capability"),
                ],
                ..Default::default()
            },
            Arc::clone(&head_tools),
        )
        .warn_empty(
            &scope,
            &BTreeSet::new(),
            &[CatalogTool {
                module: "kept".into(),
                tool: "do_work".into(),
                op: "do_work".into(),
                capabilities: Vec::new(),
            }],
        );
    }
    assert_eq!(
        head_tools.catalogs.lock().unwrap().empty_run_catalog_logged,
        BTreeSet::from([
            ("head-scope".into(), 3, "omitted".into(), "catalog_refused"),
            ("head-scope".into(), 3, "omitted".into(), "empty_reply"),
        ])
    );
    head_tools.retain_live_discovery(&Default::default());
    assert!(head_tools
        .catalogs
        .lock()
        .unwrap()
        .empty_run_catalog_logged
        .is_empty());
}
