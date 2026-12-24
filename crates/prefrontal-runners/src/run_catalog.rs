//! The tools and provider answers of a program's run, as scopes and the runner client name them.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use prefrontal_core_store::relay_record::RelayContext;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::flow_relay::HeadScope;
use crate::sidekick::lanes::READ_TOOLS;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogTool {
    pub tool: String,
    pub module: String,
    pub op: String,
    /// The tool's capability tags as its provider's catalog states them. They
    /// are kept in the stored run catalog so the run's scope can list the
    /// rich-UI carrier for tools with an interface view, and are never sent
    /// to Basal (the reply to an opened run scope leaves them out).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
}

pub const RELAY_PREFIX: &str = "sidekick.reader.";

/// Keeps the ordinary run-catalog entry flat so existing scope consumers can
/// read it without needing to know about the sidekick relay.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FrozenTool {
    #[serde(flatten)]
    pub entry: CatalogTool,
    pub provider: String,
    pub definition: Value,
}

impl FrozenTool {
    pub fn new(name: &str, provider: &str, mut definition: Value) -> Self {
        let op = if READ_TOOLS.contains(&name) {
            format!("{RELAY_PREFIX}{name}")
        } else {
            name.to_owned()
        };
        let entry = CatalogTool {
            tool: name.into(),
            module: prefrontal_core::MODULE_ID.into(),
            op,
            capabilities: Vec::new(),
        };
        definition["name"] = json!(entry.op);
        definition["modes"] = json!(["codemode"]);
        Self {
            entry,
            provider: provider.into(),
            definition,
        }
    }
}

/// The head routes one codemode run depends on.
pub struct RunParentRoutes {
    pub run_id: String,
    /// The head's relay context at the run's parent scope ref and epoch, never
    /// a newer epoch: a provider refuses a parent route whose stamp differs
    /// from the run's parent pointer.
    pub context: RelayContext,
    /// Providers whose tools the run's catalog lists.
    pub providers: Vec<String>,
    /// Time left until the run scope expires.
    pub expires_in: Duration,
}

impl RunParentRoutes {
    pub fn parent(&self) -> Option<(&str, u64)> {
        let scope = self.context.scope.as_ref()?;
        Some((scope["ref"].as_str()?, scope["scope_epoch"].as_u64()?))
    }
}

/// A provider's own `tool.catalog` answer, as the program's list was made from
/// it, fit to stand in for the read the program's executor would make itself.
pub struct ProviderAnswer {
    /// The preset the read named, and which the provider served.
    pub preset: Option<String>,
    pub answer: Arc<CatalogAnswer>,
}

pub struct RunCatalog {
    pub modules: Vec<Value>,
    pub live_plugin_tools: BTreeSet<String>,
    pub answers: BTreeMap<String, ProviderAnswer>,
}

/// How many catalog answers a program's list needed, and how many of them were
/// kept from an earlier program.
#[derive(Clone, Copy, Default)]
pub struct CatalogReads {
    pub total: usize,
    pub cached: usize,
}

/// A `tool.catalog` answer as the provider sent it, shared by every program
/// that uses it.
pub struct CatalogAnswer {
    pub value: Value,
    /// Bytes of the JSON encoding, so a reply that carries answers can be
    /// sized without encoding them once more.
    pub encoded_len: usize,
}
prefrontal_core::held_bytes!(CatalogAnswer { value });

impl From<Value> for CatalogAnswer {
    fn from(value: Value) -> Self {
        let encoded_len = value.to_string().len();
        Self { value, encoded_len }
    }
}

impl std::ops::Deref for CatalogAnswer {
    type Target = Value;
    fn deref(&self) -> &Value {
        &self.value
    }
}

/// Discovery results and admission evidence for one program list.
pub struct ObservedRunCatalog {
    pub modules: Vec<Value>,
    pub live_plugin_tools: BTreeSet<String>,
    /// Each admitted provider's own answer, by module id.
    answers: BTreeMap<String, ProviderAnswer>,
    observations: RunCatalogObservations,
    logged: Option<Arc<EmptyRunCatalogWarnings>>,
}

impl From<Vec<Value>> for ObservedRunCatalog {
    fn from(modules: Vec<Value>) -> Self {
        Self {
            modules,
            live_plugin_tools: BTreeSet::new(),
            answers: BTreeMap::new(),
            observations: RunCatalogObservations::default(),
            logged: None,
        }
    }
}

#[derive(Default)]
pub struct RunCatalogObservations {
    pub providers: Vec<RunProviderObservation>,
    pub failures: Vec<RunProviderFailure>,
    pub reads: CatalogReads,
}

#[derive(Serialize)]
pub struct RunProviderFailure {
    pub module: String,
    pub code: String,
    pub message: String,
}

impl RunProviderFailure {
    pub fn new(module: &str, error: &ErrorBody) -> Self {
        Self {
            module: module.to_owned(),
            code: error.code.clone(),
            message: error.message.clone(),
        }
    }

    pub fn is_transient(&self) -> bool {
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

pub struct RunProviderObservation {
    pub provider: String,
    pub preset: Option<String>,
    pub reply_tool_count: Option<usize>,
    pub refusal_code: Option<String>,
    pub cause: &'static str,
}

impl RunProviderObservation {
    pub fn new(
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

pub fn reply_admission_cause(count: Option<usize>) -> &'static str {
    if count == Some(0) {
        "empty_reply"
    } else {
        "no_admitted_program_tools"
    }
}

impl ObservedRunCatalog {
    pub fn with_observations(
        catalog: RunCatalog,
        observations: RunCatalogObservations,
        logged: Arc<EmptyRunCatalogWarnings>,
    ) -> Self {
        Self {
            modules: catalog.modules,
            live_plugin_tools: catalog.live_plugin_tools,
            answers: catalog.answers,
            observations,
            logged: Some(logged),
        }
    }

    pub fn take_failures(&mut self) -> Vec<RunProviderFailure> {
        std::mem::take(&mut self.observations.failures)
    }

    pub fn take_answers(&mut self) -> BTreeMap<String, ProviderAnswer> {
        std::mem::take(&mut self.answers)
    }

    pub fn reads(&self) -> CatalogReads {
        self.observations.reads
    }

    pub fn warn_empty(
        self,
        scope: &HeadScope,
        before_config: &BTreeSet<String>,
        tools: &[CatalogTool],
    ) {
        let Some(logged) = self.logged else {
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
            logged.warn(scope, &observation);
        }
    }
}

/// The warnings about program catalogs without a provider's tools that were
/// already logged, so each is logged once per scope, provider and cause.
#[derive(Default)]
pub struct EmptyRunCatalogWarnings(pub Mutex<BTreeSet<(String, u64, String, &'static str)>>);

impl EmptyRunCatalogWarnings {
    pub fn warn(&self, scope: &HeadScope, observation: &RunProviderObservation) {
        let first = self.0.lock().unwrap().insert((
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

    /// Forget the warnings of scopes no longer live. `live` maps each live
    /// session scope's ref to its epoch, and the previous epoch is kept too.
    pub fn retain_live(&self, live: &HashMap<&str, u64>) {
        self.0.lock().unwrap().retain(|(scope_ref, epoch, _, _)| {
            live.get(scope_ref.as_str())
                .is_some_and(|live| epoch.saturating_add(1) >= *live)
        });
    }
}
