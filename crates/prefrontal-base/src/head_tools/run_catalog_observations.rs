pub use crate::run_catalog::ObservedRunCatalog;
pub(crate) use crate::run_catalog::RunProviderFailure;
pub(super) use crate::run_catalog::{
    reply_admission_cause, RunCatalogObservations, RunProviderObservation,
};

use super::HeadTools;
use crate::flow_relay::HeadScope;
#[cfg(test)]
use {
    super::run_catalog::RunCatalog, crate::codemode_scope::CatalogTool, std::collections::BTreeMap,
    std::collections::BTreeSet, std::sync::Arc, subc_protocol::ErrorBody,
};

impl HeadTools {
    pub(super) fn warn_empty_run_catalog(
        &self,
        scope: &HeadScope,
        observation: &RunProviderObservation,
    ) {
        self.empty_run_catalog_logged.warn(scope, observation);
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
            Arc::clone(&head_tools.empty_run_catalog_logged),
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
        *head_tools.empty_run_catalog_logged.0.lock().unwrap(),
        BTreeSet::from([
            ("head-scope".into(), 3, "omitted".into(), "catalog_refused"),
            ("head-scope".into(), 3, "omitted".into(), "empty_reply"),
        ])
    );
    head_tools.retain_live_discovery(&Default::default());
    assert!(head_tools
        .empty_run_catalog_logged
        .0
        .lock()
        .unwrap()
        .is_empty());
}
