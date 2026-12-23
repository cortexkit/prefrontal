//! Soft outbound writer for Tier B router cooldown telemetry.
//!
//! The manager must never depend on Striatum being up: a cooldown write is
//! soft state that improves the next route selection, not part of task lifecycle
//! correctness. This consumer lazily opens the routing management surface, retries on
//! the next signal after a failure, and lets callers log-and-drop errors.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use crate::catalog_follower::CatalogConsumer;
use crate::peer_presence::{BoxFuture, ClientLease, LazyClient};
use crate::routing_wire::{ConcurrencySlotState, NativeUsageFacts, RouteOutcome};
use cortexkit_role_routing::capabilities::SELECT_HARNESS_CAPABILITIES;
use cortexkit_role_routing::describe::{check_describe, RoleDescribe};
use cortexkit_role_routing::errors::{NoRouteDetail, NoRouteReason, Refusal, RefusalCode};
use cortexkit_role_routing::placement::HarnessCapability;
use cortexkit_role_routing::select::{
    check_answer, is_provider_id, is_route_key, ConcurrencySlot, Modality, Requirements,
    SelectAnswer, SelectRequest, SelectSettings,
};
use prefrontal_core::manager::rate_limit::ProviderWallClass;
use prefrontal_core::manager::substrate::WorkerSubstrate;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::{CallError, CallOptions, ConsumerOptions};
use subc_protocol::{BindIdentity, RouteTarget};

const ROUTE_RECORD_COOLDOWN_OP: &str = "route.record_cooldown";
const ROUTE_SET_DECISION_OUTCOME_OP: &str = "route.set_decision_outcome";
const ROUTE_RECORD_USAGE_OP: &str = "route.record_usage";
const ROUTE_SELECT_OP: &str = "route.select";
const ROUTE_SELECT_PANEL_OP: &str = "route.select_panel";
#[path = "consumer_models.rs"]
mod consumer_models;
mod readable_cause;
pub use readable_cause::readable_select_error;
mod context;
#[path = "fusiform_catalog.rs"]
mod fusiform_catalog;
#[path = "routing_outage.rs"]
mod routing_outage;
#[path = "routing_panels.rs"]
mod routing_panels;
pub use context::decode_routing_context;
#[cfg(any(test, feature = "test-support"))]
pub use context::routing_context_decodes_for_test;
pub(crate) use routing_outage::since as routing_outage_since;
pub use routing_panels::terminal_select_request_refusal;

#[cfg(any(test, feature = "test-support"))]
pub fn retained_panel_selection(member: &PanelMember) -> Option<Result<RouteSelectResult, String>> {
    routing_panels::retained_selection(member)
}
#[cfg(any(test, feature = "test-support"))]
#[path = "routing_concurrency_full_tests.rs"]
pub mod concurrency_full_tests;
#[cfg(any(test, feature = "test-support"))]
#[path = "routing_consumer_pin_tests.rs"]
pub mod consumer_pin_tests;
#[cfg(any(test, feature = "test-support"))]
#[path = "routing_declared_select_tests.rs"]
pub mod declared_select_tests;
#[cfg(any(test, feature = "test-support"))]
#[path = "routing_panels_tests.rs"]
pub mod s09_tests;
#[cfg(any(test, feature = "test-support"))]
#[path = "routing_serves_reply_tests.rs"]
pub mod serves_reply_tests;
const ROUTE_EXPLAIN_OP: &str = "route.explain";
const CALL_TIMEOUT: Duration = Duration::from_secs(3);
// Panel estimates reserve no routing capacity, so waiting longer is safe under load.
const ESTIMATE_CALL_TIMEOUT: Duration = Duration::from_secs(20);
/// The runner module a Broca selection sends to: core's LLM runner.
const BROCA_RUNNER_MODULE: &str = crate::llm_runner_consumer::MODULE_ID;

/// The rooted consumer tree core declares in its manifest's `routing/v1` slot.
/// Fresh selections use these names; retries preserve their stored consumer,
/// including legacy names. Codemode and flow consumers belong to Basal, not core.
pub const CORE_ROUTING_CONSUMERS: &[&str] = &[
    prefrontal_core::module_name!(".athena"),
    prefrontal_core::module_name!(".athena.classifier"),
    prefrontal_core::module_name!(".athena.gather"),
    prefrontal_core::module_name!(".athena.synthesizer"),
    prefrontal_core::module_name!(".lab"),
    prefrontal_core::module_name!(".mason"),
    prefrontal_core::module_name!(".scenario"),
    prefrontal_core::module_name!(".sidekick"),
    prefrontal_core::module_name!(".sidekick.explore"),
    prefrontal_core::module_name!(".sidekick.map"),
    prefrontal_core::module_name!(".sidekick.review"),
    prefrontal_core::module_name!(".wake"),
];

/// Which routing surface made a decision. A decision's outcome belongs to the
/// surface that made it: routing/v1 `route.report` answers `unknown_decision`
/// for a decision the older `route.select` made. Records store it as
/// `decisionSurface` beside the decision id; a record without the field was
/// written before core sent any v1 selection, so it is [`Self::Legacy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DecisionSurface {
    /// The older `route.select`, whose body names `targetAgent`.
    #[default]
    Legacy,
    /// routing/v1 `route.select`.
    V1,
}

impl DecisionSurface {
    /// The record key the surface is stored under, beside the decision id.
    pub const RECORD_KEY: &'static str = "decisionSurface";

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Legacy => "legacy",
            Self::V1 => "v1",
        }
    }

    /// The surface a stored JSON record names under [`Self::RECORD_KEY`];
    /// legacy when the record does not name one.
    pub fn of_record(record: &Value) -> Self {
        match record.get(Self::RECORD_KEY).and_then(Value::as_str) {
            Some("v1") => Self::V1,
            _ => Self::Legacy,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RouteCooldownUpdate {
    pub route_key: String,
    pub capacity_key: String,
    pub credential_id: Option<String>,
    pub cooldown_until: Option<f64>,
    pub quota_exhausted_until: Option<f64>,
    pub wall_class: Option<ProviderWallClass>,
    pub provider_wide: bool,
    pub increment_quota_error: bool,
    pub increment_failure: bool,
    pub last_error: Option<String>,
}

/// Preserve the provider's structured error fields separately from its message.
pub fn provider_error_outcome(error: &Value) -> Option<crate::routing_wire::ProviderOutcome> {
    let class = error.get("class")?.as_str()?.to_owned();
    let credential = error
        .get("credential_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    Some(crate::routing_wire::ProviderOutcome {
        account_ref: error
            .get("account_ref")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| credential.clone())
            .unwrap_or_default(),
        credential_id: credential,
        error_class: Some(class),
        provider_code: error
            .get("provider_code")
            .and_then(Value::as_str)
            .map(str::to_owned),
        ..Default::default()
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompletionKind {
    SubmitTool,
    FinalText,
}

impl CompletionKind {
    fn harness_capabilities(self) -> Vec<HarnessCapability> {
        vec![
            match self {
                Self::SubmitTool => HarnessCapability::SubmitTool,
                Self::FinalText => HarnessCapability::FinalText,
            },
            HarnessCapability::Plans,
        ]
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RouteSelectInput {
    pub tier_consumer: Option<String>,
    pub project_root: Option<String>,
    pub service_tier: Option<cortexkit_role_routing::service_tier::ServiceTier>,
    pub target_agent: String,
    /// The role whose operator exclusion group applies. Absent on legacy records
    /// whose worker identity does not identify a routing consumer.
    pub consumer: Option<String>,
    /// Fixed runner for calls made by core itself, rather than launched workers.
    pub executor: Option<WorkerSubstrate>,
    /// The workload the runner executes, independent of the routing consumer.
    pub workload: Option<String>,
    /// How the selected run ends. Probes and unknown workloads add no harness capabilities.
    pub completion: Option<CompletionKind>,
    pub pin: Option<Value>,
    /// Routing keeps part of each Claude subscription's quota free (its
    /// keep-free margin) for long-lived agent sessions. A model the caller
    /// named (`PinOrigin::User`) may spend into that margin; a route routing
    /// chose earlier and is now re-admitting may not, so leave this unset then.
    pub pin_origin: Option<cortexkit_role_routing::select::PinOrigin>,
    pub pin_fallback: Option<String>,
    pub requirements: Value,
    pub available_models: Vec<String>,
    /// The substrate that will send to the selected route, when the caller
    /// knows it. `Some(Broca)` makes routing judge the selection against what
    /// Broca can reach now; `available_models`, which describes a host's
    /// providers, then only narrows a host-run selection (no executor or
    /// workload) to the head's own candidates, so a re-selection of a launch
    /// the head routed never leaves the list it was routed on. `None` keeps
    /// `available_models` as the list.
    pub substrate: Option<WorkerSubstrate>,
    pub exclude_route_keys: Vec<String>,
    pub required_capabilities: Option<Value>,
    pub subscription_keys: Vec<String>,
    pub prefer_prompt_cache: bool,
    pub task_id: Option<String>,
    /// Stable workload task identity, sent only to routing/v1 providers that
    /// declare support. This may outlive the legacy execution-level `task_id`.
    pub task_ref: Option<String>,
    pub parent_session_id: Option<String>,
    /// Present only when the caller has already minted the outbound send id.
    pub send_id: Option<String>,
    /// The manager's live concurrency slot counts, for a selection whose winner
    /// launches through `manager.launch` slot admission. Routing passes over a
    /// candidate whose slot is full for this one decision. `None` for selections
    /// whose model call those slots do not limit (consult and gather attempts,
    /// oneshots), which must not be redirected by counts that never queue them.
    pub concurrency_slots: Option<Vec<ConcurrencySlotState>>,
}

impl RouteSelectInput {
    /// Set the selection's substrate to the one that sends the worker's model
    /// calls. On Broca, routing judges the selection against the routes Broca
    /// serves now (routing's `served_routes`), and a non-empty
    /// `available_models` would only narrow that set to a list the launching
    /// head reported from its own providers. That list describes the head's
    /// host, not Broca: it can omit models the operator has enabled for Broca,
    /// or name Broca's models under other provider ids, so it is dropped and
    /// routing reads Broca's served routes instead. Any other substrate keeps
    /// the list, because the host that reported it is the one that runs the
    /// worker.
    pub fn run_on(&mut self, substrate: WorkerSubstrate) {
        self.substrate = Some(substrate);
        if substrate == WorkerSubstrate::Broca {
            self.available_models.clear();
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RouteSelectResult {
    pub selected: SelectedRoute,
    pub decision_id: String,
    /// The surface that made `decision_id`; callers store it beside the id.
    pub decision_surface: DecisionSurface,
}

/// Keep the selected connection's identity beside the durable decision. A
/// missing identity deliberately means the default connection, not a root
/// looked up later when a report happens to be sent.
pub fn persist_selection_project(record: &mut Value, selection: &RouteSelectResult) {
    if let Some(project) = selection.selected.prompt_params.get("project_id") {
        record["project_id"] = project.clone();
    } else if let Some(record) = record.as_object_mut() {
        record.remove("project_id");
    }
    if let Some(scope) = selection.selected.prompt_params.get("routing_scope") {
        record["routing_scope"] = scope.clone();
    } else if let Some(record) = record.as_object_mut() {
        record.remove("routing_scope");
    }
}

pub fn restore_task_project(
    recorder: &dyn RouteCooldownRecorder,
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) {
    let Some(record) = task
        .routing_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
    else {
        return;
    };
    restore_decision_projects(
        recorder,
        record["project_id"].as_str(),
        [
            record["decisionID"].as_str(),
            record["selectionDecisionID"].as_str(),
            Some(task.background_task_id.as_str()),
        ],
    );
}

fn restore_decision_projects(
    recorder: &dyn RouteCooldownRecorder,
    project: Option<&str>,
    decisions: [Option<&str>; 3],
) {
    for decision in decisions.into_iter().flatten() {
        recorder.restore_decision_project(decision, project);
    }
}

pub fn task_recorder(
    recorder: &Arc<dyn RouteCooldownRecorder>,
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
) -> Arc<dyn RouteCooldownRecorder> {
    restore_task_project(recorder.as_ref(), task);
    let project = task
        .routing_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|record| record["project_id"].as_str().map(str::to_owned));
    let recorder = project
        .as_deref()
        .and_then(|project| recorder.for_project(project))
        .unwrap_or_else(|| recorder.clone());
    let context = task
        .routing_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or(Value::Null);
    recorded_scope_recorder(recorder, &context)
}

/// Follow-ups use the connection identity recorded with a decision. The
/// caller's current folder is intentionally not consulted during recovery.
pub fn context_recorder(
    recorder: &Arc<dyn RouteCooldownRecorder>,
    context: Option<&str>,
) -> Arc<dyn RouteCooldownRecorder> {
    context_recorder_for_value(recorder, &decode_routing_context(context))
}

pub fn context_recorder_for_value(
    recorder: &Arc<dyn RouteCooldownRecorder>,
    metadata: &Value,
) -> Arc<dyn RouteCooldownRecorder> {
    let project = metadata["project_id"].as_str();
    for key in ["decisionID", "decisionId", "routing_decision"] {
        if let Some(decision) = metadata[key].as_str() {
            recorder.restore_decision_project(decision, project);
        }
    }
    let recorder = project
        .and_then(|project| recorder.for_project(project))
        .unwrap_or_else(|| recorder.clone());
    recorded_scope_recorder(recorder, metadata)
}

fn recorded_scope_recorder(
    recorder: Arc<dyn RouteCooldownRecorder>,
    record: &Value,
) -> Arc<dyn RouteCooldownRecorder> {
    let reference = record["routing_scope"]["scope_ref"].as_str();
    let epoch = record["routing_scope"]["scope_epoch"].as_u64();
    if let (Some(reference), Some(epoch), Some(owner)) =
        (reference, epoch, crate::scope_owner::current_scope_owner())
    {
        if owner.synced_view().borrow().scopes.get(reference) == Some(&epoch) {
            if let Ok(selector) = crate::outbound_scope::core_scope_selector(
                reference,
                epoch,
                &Default::default(),
                crate::routing_target::ROUTING_MODULE_ID,
            ) {
                if let Some(scoped) = recorder.for_scope(selector) {
                    return scoped;
                }
            }
        }
    }
    recorder
}

impl<'de> Deserialize<'de> for RouteSelectResult {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct WireResult {
            selected: SelectedRoute,
            #[serde(rename = "decisionID")]
            decision_id: String,
            #[serde(default)]
            runner: Option<Value>,
            #[serde(default)]
            policy: Option<Value>,
        }
        let mut wire = WireResult::deserialize(deserializer)?;
        // Routing answers a host-run selection (no executor, workload or Broca
        // substrate) with a routing/v1 runner reference, whose `model` is an
        // object rather than a Broca launch target. Core launches those on the
        // host and never reads that runner, so it is dropped here instead of
        // failing the whole selection. A Broca selection whose runner is missing
        // or unreadable still refuses at `broca_runner`, before any send.
        let runner = wire.runner.take().and_then(|runner| {
            serde_json::from_value::<crate::routing_wire::RunnerModel>(runner).ok()
        });
        if let Some(runner) = runner {
            // Prompt parameters travel with selections into durable worker payloads.
            // Keep native identity there without changing the audit route key.
            if !wire.selected.prompt_params.is_object() {
                wire.selected.prompt_params = json!({});
            }
            wire.selected.prompt_params["runner"] = json!(runner);
        }
        if let Some(variant) = wire
            .policy
            .as_ref()
            .and_then(|policy| policy.get("reasoningVariant"))
            .and_then(Value::as_str)
        {
            // Older select replies may report effort only in policy. Keep it
            // beside the model so every consumer sends the selected effort.
            if !wire.selected.prompt_params.is_object() {
                wire.selected.prompt_params = json!({});
            }
            wire.selected.prompt_params["variant"] = json!(variant);
            if wire.selected.prompt_params["runner"].is_object() {
                wire.selected.prompt_params["runner"]["variant"] = json!(variant);
            }
        }
        Ok(Self {
            selected: wire.selected,
            decision_id: wire.decision_id,
            // Only the older op answers in this shape.
            decision_surface: DecisionSurface::Legacy,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SelectedRoute {
    #[serde(default)]
    pub model: Value,
    pub route_key: String,
    #[serde(default)]
    pub capacity_key: String,
    #[serde(default)]
    pub prompt_params: Value,
}

impl SelectedRoute {
    /// A live Broca selection must include routing's launch target. Reconstructing
    /// it from the audit route would lose credential mappings and key-pool leases.
    pub fn broca_runner(&self) -> Result<crate::routing_wire::RunnerModel, String> {
        let runner = self.prompt_params.get("runner").ok_or_else(|| {
            format!(
                "routing selected {} without a Broca runner; refusing an unpinned send",
                self.route_key
            )
        })?;
        serde_json::from_value(runner.clone()).map_err(|error| {
            format!(
                "routing selected {} with an invalid Broca runner: {error}",
                self.route_key
            )
        })
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct RouteSelectPanelInput {
    pub consumer: String,
    pub project_root: Option<String>,
    pub package_tokens: Option<usize>,
    pub task_id: String,
    pub seed: Option<String>,
    pub panel_spec: Value,
    /// Panel model calls run on Broca, core's LLM runner. A model can join a
    /// panel only if Broca serves its route, regardless of the caller's host.
    pub substrate: WorkerSubstrate,
    pub exclude_route_keys: Vec<String>,
    pub required_capabilities: Option<Value>,
    pub available_models: Vec<String>,
    pub subscription_keys: Vec<String>,
    /// Panels can carry the same optional join key as a single-route selection.
    pub send_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PanelMember {
    pub route_key: String,
    #[serde(default)]
    pub prompt_params: Value,
    #[serde(default)]
    pub family: Option<String>,
    #[serde(default)]
    pub temperature: Option<f64>,
    /// The catalog output fact reserved when prefrontal sizes this seat's evidence
    /// package. It is never copied into the seat's runner send.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    /// The seat's context window from routing's catalog fact; `None` when the
    /// catalog does not carry it. The consult's evidence package ceiling is
    /// derived from the smallest window among the seated members.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    /// The reasoning variant this seat runs at and the rule that chose it, set
    /// by core when the seat is taken from a routing reply. Stored with the
    /// member in the consult's panel record so a run shows each seat's effort.
    /// `None` on members core built itself (pins, rosters) and on panel rows
    /// stored before this was recorded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seat_variant: Option<SeatVariant>,
}

/// Where a seat's reasoning variant came from when routing's per-seat
/// `seatedVariants[].reasoningVariant` is absent: the variant in the member's
/// own `promptParams`. A routing module that predates per-seat variants sends
/// only that.
pub const SEAT_VARIANT_FROM_PROMPT_PARAMS: &str = "prompt_params";

/// The reasoning variant a seat runs at and the rule that chose it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct SeatVariant {
    /// `None` when the seat runs at the route's default effort.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
    /// Routing's `reasoningVariantSource` (`pin`, `consumer`, `all` or
    /// `curated`), or [`SEAT_VARIANT_FROM_PROMPT_PARAMS`].
    pub source: String,
}

impl PanelMember {
    /// Run this seat at `variant`, the variant routing chose for it.
    fn run_at_routed_variant(&mut self, variant: &str, source: &str) {
        if self.prompt_params.get("variant").and_then(Value::as_str) != Some(variant) {
            if !self.prompt_params.is_object() {
                self.prompt_params = json!({});
            }
            self.prompt_params["variant"] = json!(variant);
            // A default effort left beside the chosen variant could contradict
            // it at the host boundary, so it goes, as routing drops it too.
            if let Some(params) = self.prompt_params.as_object_mut() {
                params.remove("reasoningEffort");
            }
        }
        self.seat_variant = Some(SeatVariant {
            variant: Some(variant.to_string()),
            source: source.to_string(),
        });
    }

    /// Record the variant in the member's `promptParams` as the seat's variant.
    fn record_prompt_params_variant(&mut self) {
        self.seat_variant = Some(SeatVariant {
            variant: self
                .prompt_params
                .get("variant")
                .and_then(Value::as_str)
                .map(str::to_string),
            source: SEAT_VARIANT_FROM_PROMPT_PARAMS.to_string(),
        });
    }
}

/// One unseated candidate routing returned with a panel, kept so core can fill a
/// vacated seat later without asking routing again. `phase` says which part of
/// the class policy the spare belongs to: a `topK` spare may only fill a seat
/// that routing filled in its topK phase, an `extra` spare only an extra seat.
/// Entries stored before routing recorded a phase decode as `topK` spares.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
pub struct PanelSpare {
    #[serde(flatten)]
    pub member: PanelMember,
    #[serde(default)]
    pub phase: crate::routing_wire::PanelPhase,
}

/// Routing's answer to a pinned select with no fallback member: either the
/// pin passed admission, or its refusal selected nothing.
#[derive(Debug, Clone, PartialEq)]
pub enum PinOnlySelection {
    Admitted(RouteSelectResult),
    Rejected(PinRejection),
}

/// Why routing refused a pin that may not fall back. `until_ms` is the time
/// routing says the pin can be admitted again (`pin_rejected_until_ms`), set
/// only for a timed wall such as `cooldown_active`; a refusal with no such time
/// (an exclusion, an unknown model, a refused credential) leaves it empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PinRejection {
    pub cause: String,
    pub until_ms: Option<i64>,
}

impl PinRejection {
    pub fn capacity_selection_evidence(&self) -> Option<String> {
        if self.cause != crate::routing_wait::CONCURRENCY_FULL {
            return None;
        }
        Some(v1_select_refusal_error(&Refusal::with(
            RefusalCode::NoRoute,
            &self.cause,
            &json!({"reason": self.cause, "reset_at_ms": self.until_ms?}),
        )))
    }
}

impl std::fmt::Display for PinRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.cause)
    }
}

impl From<String> for PinRejection {
    fn from(cause: String) -> Self {
        Self {
            cause,
            until_ms: None,
        }
    }
}

impl From<&str> for PinRejection {
    fn from(cause: &str) -> Self {
        cause.to_string().into()
    }
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteModuleCatalog {
    pub generation: u64,
    pub module_ids: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteModelFact {
    pub known: bool,
    pub supports_vision: Option<bool>,
    #[serde(default)]
    pub family: Option<String>,
    #[serde(default)]
    pub family_source: Option<String>,
    /// The provider's output ceiling for this route; `None` when the routing
    /// module predates the field or the catalog does not carry it.
    #[serde(default)]
    pub max_output_tokens: Option<u64>,
    /// The route's context window; `None` when unknown to the catalog or when
    /// the routing module predates the field.
    #[serde(default)]
    pub context_window: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RouteSelectPanelResult {
    #[serde(default)]
    pub members: Vec<PanelMember>,
    #[serde(default)]
    pub runner_up: Vec<PanelSpare>,
    #[serde(default)]
    pub shortfall: Option<Value>,
    #[serde(default)]
    pub policy: Option<Value>,
    #[serde(rename = "decisionID")]
    pub decision_id: String,
}

impl RouteSelectPanelResult {
    /// Make every seat in this reply run the reasoning variant routing chose
    /// for it, and record that variant and its rule on the member.
    ///
    /// Routing reports each seated member's variant in
    /// `policy.seatedVariants[]` (`slot`, `routeKey`, `reasoningVariant`,
    /// `reasoningVariantSource`). That entry wins over the member's
    /// `promptParams.variant`. A member with no entry, or an entry without
    /// `reasoningVariant` (a routing module that predates per-seat variants),
    /// keeps the `promptParams` variant. Runner-ups have no seated entry, so
    /// they keep their `promptParams` variant; routing applies the same
    /// overrides there before replying.
    pub fn adopt_routed_seat_variants(&mut self) {
        let seated = self
            .policy
            .as_ref()
            .and_then(|policy| policy.get("seatedVariants"))
            .and_then(Value::as_array);
        for (slot, member) in self.members.iter_mut().enumerate() {
            let entry = seated.and_then(|entries| {
                entries.iter().find(|entry| {
                    entry.get("slot").and_then(Value::as_u64) == Some(slot as u64)
                        && entry
                            .get("routeKey")
                            .and_then(Value::as_str)
                            .is_none_or(|route_key| route_key == member.route_key)
                })
            });
            match entry.and_then(|entry| entry.get("reasoningVariant").and_then(Value::as_str)) {
                Some(variant) => {
                    let source = entry
                        .and_then(|entry| entry.get("reasoningVariantSource"))
                        .and_then(Value::as_str)
                        .unwrap_or("routing");
                    member.run_at_routed_variant(variant, source);
                }
                None => member.record_prompt_params_variant(),
            }
        }
        for runner_up in &mut self.runner_up {
            runner_up.member.record_prompt_params_variant();
        }
    }
}

#[derive(Debug, Deserialize)]
#[cfg(test)]
struct RouteSelectEnvelope {
    result: RouteSelectResult,
}

#[derive(Debug, Deserialize)]
struct RouteSelectPanelEnvelope {
    result: RouteSelectPanelResult,
}

fn add_tier_context(params: &mut Value, directory: Option<&str>, consumer: Option<&str>) {
    if let Some(directory) = directory {
        let (project, workspace) = crate::persona::workspace_prompt::routing_roots(directory);
        params["project_root"] = json!(project);
        if let Some(workspace) = workspace {
            params["workspace_root"] = json!(workspace);
        } else if let Some(object) = params.as_object_mut() {
            object.remove("workspace_root");
        }
    }
    if let Some(consumer) = consumer {
        params["tier_consumer"] = json!(consumer);
    }
}

fn route_select_panel_params(input: RouteSelectPanelInput) -> Value {
    let mut params = json!({
        "taskId": input.task_id,
        "packageTokens": input.package_tokens,
        "panelSpec": input.panel_spec,
        "substrate": input.substrate.routing_substrate().as_db_str(),
        "excludeRouteKeys": input.exclude_route_keys,
        "requiredCapabilities": input.required_capabilities,
        "availableModels": input.available_models,
        "subscriptionKeys": input.subscription_keys,
        "sendID": input.send_id,
    });
    add_tier_context(&mut params, input.project_root.as_deref(), None);
    if let Some(seed) = input.seed {
        params["seed"] = json!(seed);
    }
    params
}

/// A demand stated as a number, rounded half up and clamped to routing/v1's
/// 0..=100. `None` when absent or not a finite number.
fn v1_demand(value: Option<&Value>) -> Option<u8> {
    let value = value?.as_f64().filter(|value| value.is_finite())?;
    Some((value.clamp(0.0, 100.0) + 0.5).floor().min(100.0) as u8)
}

/// The routing/v1 `requirements` for `input`: `iq`/`eq` from its demand and
/// the vision and context floors from `requiredCapabilities` or the stored
/// `caps` form. Errs where the older op refuses: a mason with no demand.
fn v1_requirements(input: &RouteSelectInput) -> Result<Requirements, String> {
    let demand = &input.requirements;
    let iq = v1_demand(demand.get("iq"));
    let eq = v1_demand(demand.get("eq"));
    let is_mason = input.consumer.as_deref().is_some_and(|consumer| {
        consumer == "mason"
            || (prefrontal_core::identity::is_self_consumer(consumer)
                && consumer.ends_with(".mason"))
    });
    if is_mason && iq.unwrap_or(0) == 0 && eq.unwrap_or(0) == 0 {
        // Routing's older op refuses this request for a mason; routing/v1 would
        // accept a zero demand, so core keeps the refusal itself.
        return Err("route.select refused locally: mason requires explicit model_requirements (iq/eq, 0-100)".into());
    }
    let mut requirements = Requirements::iq(iq.unwrap_or(0));
    // `eq: 0` and an absent `eq` mean the same to routing/v1.
    requirements.eq = eq.filter(|eq| *eq > 0);
    let capabilities = [input.required_capabilities.as_ref(), demand.get("caps")];
    if capabilities
        .iter()
        .flatten()
        .any(|caps| caps.get("vision").and_then(Value::as_bool) == Some(true))
    {
        requirements.modalities = Some(vec![Modality::Image]);
    }
    requirements.context_window = capabilities
        .iter()
        .flatten()
        .filter_map(|caps| caps.get("minContext").and_then(Value::as_f64))
        .filter(|tokens| tokens.is_finite() && *tokens > 0.0)
        .map(|tokens| tokens.floor() as u64)
        .max();
    requirements.harness_capabilities = input.completion.map(CompletionKind::harness_capabilities);
    Ok(requirements)
}

/// The routing/v1 `exclude` list for core's excluded route keys. routing/v1
/// excludes by `provider/model` and reads a third segment as part of the model
/// id, so an older key that names a fact variant (`provider/model/variant`)
/// would exclude nothing. Each key is sent as it is, and a key with a third
/// segment is also sent without its last one, so the older form excludes its
/// model. Sending the key unchanged as well keeps a model id that itself
/// contains `/` excluded.
fn v1_exclude(keys: &[String]) -> Vec<String> {
    let mut exclude: Vec<String> = Vec::new();
    for key in keys {
        let key = key.trim();
        if !is_route_key(key) {
            continue;
        }
        let mut forms = vec![key.to_string()];
        if key.matches('/').count() >= 2 {
            if let Some((model, _variant)) = key.rsplit_once('/') {
                forms.push(model.to_string());
            }
        }
        for form in forms {
            if !exclude.contains(&form) {
                exclude.push(form);
            }
        }
    }
    exclude
}

/// The routing/v1 `exclude_providers` list for core's excluded route keys:
/// each entry that is a provider id rather than a route key. Core records a
/// provider a work item's brief was refused by as its bare id, which excludes
/// every route of that provider; routing/v1's `exclude` names only
/// `provider/model` keys, so such an entry travels here instead.
fn v1_exclude_providers(keys: &[String]) -> Vec<String> {
    let mut providers: Vec<String> = Vec::new();
    for key in keys {
        let key = key.trim();
        if is_provider_id(key) && !providers.iter().any(|known| known == key) {
            providers.push(key.to_string());
        }
    }
    providers
}

/// Build the public selection body. Host-provider lists and workload labels
/// are not routing authority; the consumer and the launching runner are.
pub fn v1_select_request(
    input: &RouteSelectInput,
    _supports_task_ref: bool,
) -> Result<SelectRequest, String> {
    let consumer = input.consumer.clone().ok_or_else(|| {
        v1_select_refusal_error(&Refusal::with(
            RefusalCode::UnknownConsumer,
            format!(
                "Routing can't choose a model again for worker {:?}: its stored launch names no routing consumer. Launch it fresh instead of resuming.",
                input.target_agent
            ),
            &json!({"consumer": input.target_agent}),
        ))
    })?;
    let mut request = SelectRequest::new(consumer, v1_requirements(input)?);
    let slot = input
        .pin
        .as_ref()
        .and_then(|pin| pin.get("slot"))
        .and_then(Value::as_str);
    if input.pin.as_ref().and_then(|pin| pin.get("slot")).is_some() && slot.is_none() {
        return Err(v1_select_refusal_error(&Refusal::invalid_request(
            "pin_slot",
            "The routing pin's slot must be a string.",
        )));
    }
    if let Some(slot) = slot {
        if !(1..=64).contains(&slot.len())
            || !slot.as_bytes()[0].is_ascii_lowercase()
            || !slot.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || b"._-".contains(&byte)
            })
        {
            return Err(v1_select_refusal_error(&Refusal::invalid_request(
                "pin_slot",
                "The routing pin's slot must be 1 to 64 characters: a lowercase letter first, then lowercase letters, digits, '.', '_' or '-'.",
            )));
        }
    }
    let mut settings = SelectSettings::new();
    if let Some(consumer) = input.tier_consumer.as_deref().or(slot) {
        settings = settings.with_tier_consumer(consumer);
    }
    request = request.with_settings(settings);
    if let Some(tier) = input.service_tier {
        request = request.with_service_tier(tier);
    }
    if let Some(slot) = slot {
        request = request.with_pin_slot(slot);
    } else if let Some(pin) = &input.pin {
        let model = pin
            .as_str()
            .or_else(|| pin.get("model").and_then(Value::as_str));
        if let Some(model) = model {
            let variant = pin.get("variant").and_then(Value::as_str);
            request = request.with_pin(match variant {
                Some(variant) => format!("{model}:{variant}"),
                None => model.to_owned(),
            });
        }
    }
    if input.pin_fallback.as_deref() == Some("route") && input.pin.is_some() {
        request = request.with_pin_fallback(cortexkit_role_routing::select::PinFallback::Route);
    }
    if request.pin.is_some() {
        request.pin_origin = input.pin_origin;
    }
    if input.prefer_prompt_cache {
        request = request.with_prefer_prompt_cache(true);
    }
    if let Some(task_ref) = input.task_ref.as_ref() {
        // task_ref only attributes usage to a task; it never changes the route.
        // A malformed one is dropped so a bad key costs attribution, not the
        // selection itself.
        if (1..=128).contains(&task_ref.len())
            && task_ref.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
        {
            request = request.with_task_ref(task_ref.clone());
        } else {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] routing/v1 select sent without task_ref: it must be 1-128 bytes of printable ASCII (0x21-0x7E), got {} bytes",
                task_ref.len()
            );
        }
    }
    let exclude = v1_exclude(&input.exclude_route_keys);
    if !exclude.is_empty() {
        request = request.with_exclude(exclude);
    }
    // Only a router declaring `select_exclude_providers` reads this member;
    // `select_route` sends a request carrying it to no other router.
    let exclude_providers = v1_exclude_providers(&input.exclude_route_keys);
    if !exclude_providers.is_empty() {
        request = request.with_exclude_providers(exclude_providers);
    }
    if let Some(correlation) = input.send_id.as_ref().or(input.task_id.as_ref()) {
        let correlation: String = correlation
            .chars()
            .take(cortexkit_role_routing::select::CORRELATION_ID_MAX_CHARS)
            .collect();
        if !correlation.is_empty() {
            request = request.with_correlation_id(correlation);
        }
    }
    if let Some(slots) = &input.concurrency_slots {
        request = request.with_concurrency_slots(
            slots
                .iter()
                .map(|slot| ConcurrencySlot {
                    key: slot.key.clone(),
                    running: u64::from(slot.running),
                    limit: u64::from(slot.limit),
                    queued: Some(u64::from(slot.queued)),
                })
                .collect(),
        );
    }
    Ok(request)
}

/// The selection core works with, built from a routing/v1 answer to
/// `request`. The route key is `provider/model` (routing/v1 keeps the variant
/// apart), and the prompt parameters carry the Broca launch target, built from
/// the runner's own model name and, for a key-pool route, the credential and
/// pool routing named. An answer that breaks a rule core can check alone (a
/// runner core did not ask for, an excluded route) is refused.
fn route_select_from_v1(
    request: &SelectRequest,
    answer: SelectAnswer,
) -> Result<RouteSelectResult, String> {
    check_answer(request, &answer)
        .map_err(|problem| format!("Core refused routing's selection answer because it doesn't match the request ({problem}). This is a routing defect; report it to routing's owner."))?;
    let runner_model = &answer.runner.model;
    let credential = answer
        .runner
        .auth
        .as_ref()
        .and_then(|auth| auth.credential_id.as_deref());
    let mut runner = match credential {
        Some(credential) => crate::routing_wire::RunnerModel::pinned(
            credential,
            &runner_model.model,
            runner_model.variant.as_deref(),
        )
        .ok_or_else(|| {
            format!("Core refused routing's selection answer: {credential:?} isn't a valid vault credential id.")
        })?,
        None => crate::routing_wire::RunnerModel::broca(
            &runner_model.provider,
            &runner_model.model,
            runner_model.variant.as_deref(),
        ),
    };
    runner.module = Some(answer.runner.module.clone());
    runner.harness = answer.runner.harness.clone();
    runner.pool = answer
        .runner
        .auth
        .as_ref()
        .and_then(|auth| auth.pool.clone());
    if runner.auth.is_none() && runner.pool.is_some() {
        // A pool-only hint delegates the API-key lease to the runner. It names
        // a method, not the caller's default key or a retained account.
        runner.auth = Some(crate::routing_wire::RunnerAuthPin {
            method: "apikey".into(),
            account: None,
        });
    }
    let route = &answer.route;
    let route_key = route.route_key();
    let mut model = json!({"providerID": route.provider, "modelID": route.model});
    let mut prompt_params = model.clone();
    if let Some(variant) = &route.variant {
        model["variant"] = json!(variant);
        prompt_params["variant"] = json!(variant);
    }
    prompt_params["runner"] = json!(runner);
    prompt_params["runner_model"] = json!(answer.runner.model);
    prompt_params["expires_at_ms"] = json!(answer.expires_at_ms);
    if let Some(tier) = answer.service_tier_chosen.as_ref() {
        prompt_params["service_tier_chosen"] = json!(tier);
    }
    if let Some(settings) = &request.settings {
        if let Some(project_id) = &settings.project_id {
            prompt_params["project_id"] = json!(project_id);
        }
    }
    if let Some(outcome) = &answer.pin_outcome {
        prompt_params["pin_outcome"] = json!(outcome);
    }
    if let Some(reason) = answer
        .detail
        .as_ref()
        .and_then(|detail| detail.get("pin_reason"))
    {
        prompt_params["pin_reason"] = reason.clone();
    }
    Ok(RouteSelectResult {
        selected: SelectedRoute {
            model,
            route_key: route_key.clone(),
            capacity_key: route_key,
            prompt_params,
        },
        decision_id: answer.decision_id,
        decision_surface: DecisionSurface::V1,
    })
}

/// Marks the refusal body inside a routing/v1 selection error.
const V1_REFUSAL_MARKER: &str = "routing_v1_refusal=";

#[path = "routing_refusal_summary.rs"]
mod refusal_summary;
pub(crate) use refusal_summary::policy_routing_refusal_summary;
pub use refusal_summary::{
    routing_refusal_summary, stored_routing_refusal_summary, PROVIDER_POLICY_REFUSAL_NO_ROUTE,
    ROUTING_LAUNCH_REFUSED, ROUTING_REFUSAL_STORAGE_NOTICE,
};

/// Assert that prompt-cache affinity survives the public selection boundary.
#[cfg(any(test, feature = "test-support"))]
pub fn assert_routes_with_prompt_cache(input: &RouteSelectInput) {
    assert!(input.prefer_prompt_cache, "{input:?}");
    let body = serde_json::to_value(v1_select_request(input, true).unwrap()).unwrap();
    assert_eq!(body["prefer_prompt_cache"], true);
    assert!(body.get("targetAgent").is_none());
}

/// Assert the public body for a launching consumer, including its runner.
#[cfg(any(test, feature = "test-support"))]
pub fn assert_goes_out_as_v1(input: &RouteSelectInput, consumer: &str) {
    let body =
        serde_json::to_value(v1_select_request(input, true).expect("a public request")).unwrap();
    assert!(body.get("targetAgent").is_none(), "{body}");
    assert_eq!(body["consumer"], consumer);
    assert!(body.get("runners").is_none());
    cortexkit_role_routing::select::parse_select_request_serving(
        &body,
        cortexkit_role_routing::capabilities::KNOWN,
    )
    .unwrap_or_else(|refusal| panic!("routing refuses {body}: {refusal}"));
}

#[cfg(any(test, feature = "test-support"))]
pub fn public_select_body(input: RouteSelectInput) -> Value {
    serde_json::to_value(v1_select_request(&input, true).expect("public selection input")).unwrap()
}

/// The error a routing/v1 selection refusal reaches callers as. Callers carry
/// selection errors as strings, through stored error records too, so the
/// typed refusal rides at the end of the text as its own JSON body: readers
/// get it back whole with [`v1_select_refusal`] instead of reading the
/// human-readable message, which routing may word differently.
pub fn v1_select_refusal_error(refusal: &Refusal) -> String {
    let body = serde_json::to_string(refusal).unwrap_or_else(|_| "{}".into());
    format!(
        "route.select handler error {}: {} {V1_REFUSAL_MARKER}{body}",
        refusal.code, refusal.message
    )
}

/// The routing/v1 refusal carried in a selection error made by
/// [`v1_select_refusal_error`]; `None` for any other error, such as the older
/// op's refusals or a transport failure.
pub fn v1_select_refusal(error: &str) -> Option<Refusal> {
    error.match_indices(V1_REFUSAL_MARKER).find_map(|(at, _)| {
        let body = &error[at + V1_REFUSAL_MARKER.len()..];
        serde_json::Deserializer::from_str(body)
            .into_iter::<Refusal>()
            .next()?
            .ok()
    })
}

fn selection_pool_error(error: String) -> PoolCallError {
    match v1_select_refusal(&error) {
        Some(refusal) => PoolCallError::Refused {
            code: refusal.code.as_str().to_owned(),
            message: refusal.message,
            detail: Some(Value::Object(refusal.detail)),
        },
        None => PoolCallError::Unavailable(error),
    }
}

/// Keep the launch refusal readable without changing the typed selection error
/// used by retry readers or the full decision retained by routing.
pub fn broca_route_unavailable(error: &str) -> String {
    format!(
        "broca_route_unavailable: {}",
        routing_refusal_summary(error)
    )
}

/// What `role.describe` said on one routing connection.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ConnectionSurface {
    /// The connection it was read on ([`ClientLease::generation`]).
    generation: u64,
    /// `None` when routing on this connection does not serve routing/v1, or
    /// stopped admitting core's v1 selections; selections then use the older op.
    v1: Option<V1Provider>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct V1Provider {
    description: RoleDescribe,
}

#[cfg(any(test, feature = "test-support"))]
#[path = "../../prefrontal-core-module/tests/support/routing_fixture_contracts.rs"]
pub mod routing_fixture_contracts;

#[cfg(test)]
mod spending_scope_tests;

#[cfg(test)]
mod selection_wire_tests {
    use super::*;

    #[test]
    fn e2e_planner_routing_fixture_supplies_a_broca_runner() {
        for variant in [None, Some("deliberate")] {
            let reply = routing_fixture_contracts::route_select_reply(variant);
            let selection: RouteSelectEnvelope = serde_json::from_value(reply).unwrap();
            let runner = selection.result.selected.broca_runner().unwrap();
            assert_eq!(selection.result.decision_id, "classifier-decision");
            assert_eq!(selection.result.selected.route_key, "mock/classifier");
            assert_eq!(runner.provider, "mock");
            assert_eq!(runner.model, "classifier");
            assert_eq!(runner.variant.as_deref(), variant);
            assert_eq!(runner.auth, None);
        }
    }

    #[test]
    fn e2e_planner_routing_fixture_without_runner_refuses_an_unpinned_send() {
        let mut reply = routing_fixture_contracts::route_select_reply(None);
        reply["result"].as_object_mut().unwrap().remove("runner");
        let selection: RouteSelectEnvelope = serde_json::from_value(reply).unwrap();
        assert_eq!(
            selection.result.selected.broca_runner().unwrap_err(),
            "routing selected mock/classifier without a Broca runner; refusing an unpinned send"
        );
    }

    #[test]
    fn host_run_selection_with_a_routing_v1_runner_reference_still_decodes() {
        // Routing answers a host-run legacy selection with a routing/v1 runner
        // reference (`model` is an object). The selection must still decode, but
        // must not be treated as having a Broca runner.
        let mut reply = routing_fixture_contracts::route_select_reply(None);
        reply["result"]["runner"] = json!({
            "module": "host",
            "model": {"provider": "mock", "model": "classifier"}
        });
        let selection: RouteSelectEnvelope = serde_json::from_value(reply).unwrap();
        assert_eq!(selection.result.decision_id, "classifier-decision");
        assert_eq!(selection.result.selected.route_key, "mock/classifier");
        assert!(selection
            .result
            .selected
            .prompt_params
            .get("runner")
            .is_none());
        assert_eq!(
            selection.result.selected.broca_runner().unwrap_err(),
            "routing selected mock/classifier without a Broca runner; refusing an unpinned send"
        );
    }

    #[test]
    fn route_selection_forwards_consumer_and_both_pin_forms() {
        let mut input = super::v1_select_wire_tests::broca_input();
        input.target_agent = "oracle".into();
        input.consumer = Some(prefrontal_core::module_name!(".lab").into());
        for (pin, expected) in [
            (
                json!({"slot":"lab_planner"}),
                json!({"pin_slot":"lab_planner"}),
            ),
            (
                json!({"model":"test/model","variant":"high"}),
                json!({"pin":"test/model:high"}),
            ),
        ] {
            input.pin = Some(pin);
            let body = serde_json::to_value(v1_select_request(&input, true).unwrap()).unwrap();
            assert_eq!(body["consumer"], prefrontal_core::module_name!(".lab"));
            for (key, value) in expected.as_object().unwrap() {
                assert_eq!(&body[key], value);
            }
            assert!(body.get("targetAgent").is_none());
            assert!(body.get("available_routes").is_none());
        }
    }

    #[test]
    fn panel_selection_forwards_optional_seed_without_roster_or_selection() {
        let mut input = RouteSelectPanelInput {
            consumer: prefrontal_core::module_name!(".athena").to_string(),
            project_root: None,
            package_tokens: Some(100),
            task_id: "consult".into(),
            seed: Some("consult#2".into()),
            panel_spec: json!({"class": "lab"}),
            substrate: WorkerSubstrate::Broca,
            exclude_route_keys: Vec::new(),
            required_capabilities: None,
            available_models: Vec::new(),
            subscription_keys: Vec::new(),
            send_id: None,
        };
        let params = route_select_panel_params(input.clone());
        assert_eq!(params["seed"], "consult#2");
        assert_eq!(params["taskId"], "consult");
        assert_eq!(params["substrate"], "broca");
        for field in ["roster", "selection", "consumer", "executor", "workload"] {
            assert!(params.get(field).is_none(), "unexpected {field}: {params}");
        }
        input.seed = None;
        let params = route_select_panel_params(input);
        assert!(params.get("seed").is_none());
    }

    #[test]
    fn stored_spares_keep_their_phase_and_pre_cut_entries_are_top_k() {
        let spares: Vec<PanelSpare> = serde_json::from_value(json!([
            {"routeKey": "p/a", "promptParams": {}, "family": "fa", "phase": "extra"},
            {"routeKey": "p/b", "promptParams": {}, "family": "fb"},
        ]))
        .unwrap();
        assert_eq!(spares[0].phase, crate::routing_wire::PanelPhase::Extra);
        assert_eq!(spares[0].member.route_key, "p/a");
        assert_eq!(spares[1].phase, crate::routing_wire::PanelPhase::TopK);
        let stored = serde_json::to_value(&spares).unwrap();
        assert_eq!(stored[0]["phase"], "extra");
        assert_eq!(stored[1]["phase"], "topK");
        assert_eq!(stored[1]["routeKey"], "p/b");
    }
}

/// One key leased from an explicit-only provider's pool (`route.pool_acquire`).
#[derive(Debug, Clone, PartialEq)]
pub struct PoolKeyGrant {
    pub lease_id: String,
    /// The full vault credential id the run is pinned to.
    pub credential_id: String,
    pub workspace: String,
    /// Routing's launch target: the served provider and model plus the typed pin.
    pub runner: Value,
}

/// Why routing did not lease a key.
#[derive(Debug, Clone, PartialEq)]
pub enum PoolCallError {
    /// A typed refusal, such as `explicit_provider_pool_exhausted` with every
    /// key's reason in `detail`.
    Refused {
        code: String,
        message: String,
        detail: Option<Value>,
    },
    /// Routing could not be asked; nothing was decided.
    Unavailable(String),
}

impl PoolCallError {
    /// Preserve routing's error code and details so callers retrying a model pin can honor its reset.
    pub fn selection_evidence(self) -> String {
        match self {
            Self::Refused {
                code,
                message,
                detail,
            } => {
                let Ok(code) = serde_json::from_value::<RefusalCode>(json!(code)) else {
                    return format!("{code}: {message}");
                };
                v1_select_refusal_error(&Refusal {
                    code,
                    message,
                    detail: detail
                        .and_then(|detail| detail.as_object().cloned())
                        .unwrap_or_default(),
                })
            }
            Self::Unavailable(message) => message,
        }
    }
}

/// Routing itself may be healthy here: the worker's spending scope needs its
/// project, so name the project registry when that lookup is what failed.
fn spending_scope_refusal(message: &str) -> String {
    let (text, reason) = if message.contains("project identity") {
        (
            format!("Core couldn't reach the project registry, so it can't open a routing call under this worker's scope ({message}). Routing itself isn't at fault. Retry shortly."),
            "project_identity_unavailable",
        )
    } else {
        (
            format!("Core can't open a routing call under this worker's scope ({message}). Retry shortly."),
            "spending_scope_unavailable",
        )
    };
    v1_select_refusal_error(&Refusal::with(
        RefusalCode::RoutingUnavailable,
        text,
        &json!({"reason": reason}),
    ))
}

impl std::fmt::Display for PoolCallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused { code, message, .. } => write!(f, "{code}: {message}"),
            Self::Unavailable(message) => write!(f, "routing unavailable: {message}"),
        }
    }
}

/// The route one consult attempt ran on, named with its outcome report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeatRoute {
    /// The route key routing returned when it chose the route.
    pub route_key: String,
    /// The reasoning variant the attempt ran at, when it ran at one.
    pub variant: Option<String>,
}

pub trait RouteCooldownRecorder: Send + Sync {
    fn refresh_catalog_event(&self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async { Err("this recorder doesn't follow catalog changes".into()) })
    }
    fn set_report_store(&self, _store: Arc<prefrontal_core_store::AlfonsoCoreStore>) {}
    /// Deliver an already persisted report without changing its body on retry.
    fn report<'a>(&'a self, _body: &'a Value) -> BoxFuture<'a, Result<(), ReportDeliveryError>> {
        Box::pin(async {
            Err(ReportDeliveryError::Retryable(
                "route.report unavailable".into(),
            ))
        })
    }
    fn requires_scope(&self) -> bool {
        false
    }
    fn for_scope(
        &self,
        _scope: subc_client_rs::ScopeSelector,
    ) -> Option<Arc<dyn RouteCooldownRecorder>> {
        None
    }
    fn set_projects_consumer(&self, _projects: crate::projects_consumer::SharedProjectsConsumer) {}
    fn for_project(&self, _project_id: &str) -> Option<Arc<dyn RouteCooldownRecorder>> {
        None
    }
    /// Restore the connection identity persisted with a decision before any
    /// follow-up request, including after a core restart.
    fn restore_decision_project(&self, _decision: &str, _project_id: Option<&str>) {}
    /// Lease a key of `provider`'s pool for the next run of `session`.
    fn pool_acquire<'a>(
        &'a self,
        _provider: &'a str,
        _model: &'a str,
        _variant: Option<&'a str>,
        _session: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<PoolKeyGrant, PoolCallError>> + Send + 'a>> {
        Box::pin(async {
            Err(PoolCallError::Unavailable(
                "route.pool_acquire is unavailable".into(),
            ))
        })
    }

    /// Keep a live run's lease counting; false when routing released it.
    fn pool_renew<'a>(
        &'a self,
        _provider: &'a str,
        _session: &'a str,
        _lease_id: &'a str,
        _credential_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>> {
        Box::pin(async { Err("route.pool_renew is unavailable".to_string()) })
    }

    /// Release a session's leases; `end_session` also ends its workspace affinity.
    fn pool_release<'a>(
        &'a self,
        _provider: &'a str,
        _session: &'a str,
        _end_session: bool,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async { Err("route.pool_release is unavailable".to_string()) })
    }

    /// Wall one pool key: `billing_exhausted` or `rate_limited`, until `until_ms`.
    fn pool_wall<'a>(
        &'a self,
        _provider: &'a str,
        _credential_id: &'a str,
        _kind: &'a str,
        _until_ms: i64,
        _reason: String,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async { Err("route.pool_wall is unavailable".to_string()) })
    }

    fn record_cooldown<'a>(
        &'a self,
        update: RouteCooldownUpdate,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>>;

    fn set_decision_outcome<'a>(
        &'a self,
        _decision_id: &'a str,
        _outcome: RouteOutcome,
        _last_error: Option<String>,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }

    /// Settle a discarded public selection without a run or usage.
    fn cancel_route_decision<'a>(&'a self, decision: &'a str) -> BoxFuture<'a, Result<(), String>> {
        self.set_decision_outcome(decision, RouteOutcome::Cancelled, None)
    }

    /// Report provider reset or recovery evidence without charging model health.
    fn set_decision_outcome_with_provider<'a>(
        &'a self,
        decision_id: &'a str,
        outcome: RouteOutcome,
        last_error: Option<String>,
        _provider: crate::routing_wire::ProviderOutcome,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        self.set_decision_outcome(decision_id, outcome, last_error)
    }

    /// Report provider evidence for an attempt that names the route it ran on.
    ///
    /// A panel decision covers every seat and names no route, so routing can only
    /// fence the seat's own model when the report names it. For a decision that
    /// names its own route, routing ignores `seat` and this is the same report as
    /// [`Self::set_decision_outcome_with_provider`].
    fn set_seat_decision_outcome_with_provider<'a>(
        &'a self,
        decision_id: &'a str,
        outcome: RouteOutcome,
        last_error: Option<String>,
        provider: crate::routing_wire::ProviderOutcome,
        _seat: SeatRoute,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        self.set_decision_outcome_with_provider(decision_id, outcome, last_error, provider)
    }

    /// Sends one usage delivery to routing's `route.record_usage`, the same operation and
    /// params shape the OpenCode plugin uses for its assistant messages. Routing keys the
    /// row by `facts.message_id` and turns a repeated delivery of the same id into a no-op,
    /// so a caller that resends after a lost reply cannot count the usage twice.
    fn record_usage<'a>(
        &'a self,
        _facts: NativeUsageFacts,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async { Ok(()) })
    }

    fn route_is_cooled<'a>(
        &'a self,
        _route_key: &'a str,
        _capacity_key: &'a str,
        _now: i64,
    ) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>> {
        Box::pin(async { Ok(false) })
    }

    fn select_route<'a>(
        &'a self,
        input: RouteSelectInput,
    ) -> Pin<Box<dyn Future<Output = Result<RouteSelectResult, String>> + Send + 'a>>;

    /// Prefer a yielded model slot only within the ordinary adequate shortlist.
    /// Unlike a pin, this cannot bypass quality, availability or exclusion gates.
    fn select_route_preferred<'a>(
        &'a self,
        input: RouteSelectInput,
        _capacity_key: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<RouteSelectResult, String>> + Send + 'a>> {
        self.select_route(input)
    }

    /// Check account-level limits for a caller-owned credential before a fresh
    /// run. Runner-owned methods never reach this path. No select is repeated.
    fn revalidate_worker_account<'a>(
        &'a self,
        _input: RouteSelectInput,
        _model_pin: &'a str,
        _credential: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<RouteSelectResult>, PoolCallError>> + Send + 'a>>
    {
        Box::pin(async { Ok(None) })
    }

    /// Reapply an explicit model pin using the substrate chosen by core. Unlike
    /// automatic selection, this must never fall back to another route.
    fn select_pinned_route<'a>(
        &'a self,
        _input: RouteSelectInput,
        _model_pin: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<RouteSelectResult, PoolCallError>> + Send + 'a>> {
        Box::pin(async {
            Err(PoolCallError::Unavailable(
                "pinned route.select is unavailable".into(),
            ))
        })
    }

    /// Ask routing to admit `input.pin` with no fallback member. A rejected pin
    /// is an answer, not an error; only
    /// routing being unreachable or replying in an unknown shape is an error.
    fn select_route_pin_only<'a>(
        &'a self,
        _input: RouteSelectInput,
    ) -> Pin<Box<dyn Future<Output = Result<PinOnlySelection, String>> + Send + 'a>> {
        Box::pin(async { Err("pin-only route.select is unavailable".to_string()) })
    }

    /// A `route.select` whose request may carry a pin with
    /// `pin_fallback: "route"`: the selection, plus the cause routing named in
    /// `pin_rejected` when it did not admit the pin and selected normally
    /// instead. The default asks [`Self::select_route`] and reports no rejection,
    /// which is what an implementation without the wire field can say.
    fn select_route_reporting_pin<'a>(
        &'a self,
        input: RouteSelectInput,
    ) -> Pin<
        Box<dyn Future<Output = Result<(RouteSelectResult, Option<String>), String>> + Send + 'a>,
    > {
        Box::pin(async move {
            self.select_route(input)
                .await
                .map(|selection| (selection, None))
        })
    }

    /// Only call-owned reads use this helper. Durable consults and launches
    /// must use their persisted schedule rather than keeping a future asleep.
    fn select_route_waiting<'a>(
        &'a self,
        input: RouteSelectInput,
        deadline: tokio::time::Instant,
    ) -> Pin<Box<dyn Future<Output = Result<RouteSelectResult, String>> + Send + 'a>> {
        Box::pin(async move {
            crate::routing_wait::retry_read(deadline, || self.select_route(input.clone())).await
        })
    }

    fn select_panel<'a>(
        &'a self,
        _input: RouteSelectPanelInput,
    ) -> Pin<Box<dyn Future<Output = Result<RouteSelectPanelResult, String>> + Send + 'a>> {
        Box::pin(async { Err("route.select_panel is unavailable".to_string()) })
    }

    /// Read panel capacity without retaining seats. Modern routers admit nothing;
    /// older routers require temporary selections that are cancelled immediately.
    fn estimate_panel<'a>(
        &'a self,
        _input: RouteSelectPanelInput,
    ) -> BoxFuture<'a, Result<RouteSelectPanelResult, String>> {
        Box::pin(async { Err("route.select_panel estimate is unavailable".to_string()) })
    }

    fn select_legacy_panel<'a>(
        &'a self,
        input: RouteSelectPanelInput,
    ) -> BoxFuture<'a, Result<RouteSelectPanelResult, String>> {
        self.select_panel(input)
    }

    fn replace_panel<'a>(
        &'a self,
        _record: Value,
        _slot: u64,
        _exclude: Vec<String>,
    ) -> BoxFuture<'a, Result<(Option<PanelMember>, Value), String>> {
        Box::pin(async { Err("route.select_panel replacement unavailable".into()) })
    }

    fn cached_budget_fact(&self, _route: &str) -> Option<RouteModelFact> {
        None
    }

    fn model_fact<'a>(
        &'a self,
        _provider_id: &'a str,
        _model_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<RouteModelFact, String>> + Send + 'a>> {
        Box::pin(async { Err("route.model_fact is unavailable".to_string()) })
    }

    /// Read the persisted decision; never run selection to reconstruct its facts.
    fn explain_decision<'a>(
        &'a self,
        _decision_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async { Err("route.explain is unavailable".to_string()) })
    }

    /// Observational list pricing. Missing rates or an unavailable decision are
    /// not admission failures and must never stop a model call.
    fn call_price<'a>(
        &'a self,
        _route: &'a str,
        _variant: Option<&'a str>,
        _decision: &'a str,
    ) -> Pin<
        Box<dyn Future<Output = Option<prefrontal_core::campaign::spend::CallPrice>> + Send + 'a>,
    > {
        Box::pin(async { None })
    }

    /// Offered, non-excluded variants of one model from routing's live catalog.
    fn model_reasoning_variants<'a>(
        &'a self,
        _provider_id: &'a str,
        _model_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<String>, String>> + Send + 'a>> {
        Box::pin(async { Err("route.model_facts is unavailable".to_string()) })
    }

    fn account_reset<'a>(
        &'a self,
        _provider: &'a str,
        _account: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<i64>, String>> + Send + 'a>> {
        Box::pin(async { Ok(None) })
    }

    fn module_catalog<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<RouteModuleCatalog, String>> + Send + 'a>> {
        Box::pin(async { Err("subc catalog.list is unavailable".to_string()) })
    }

    /// Every model routing's live catalog knows, as sorted, distinct
    /// `provider/model` keys, from `route.model_facts`. A head hosted on a
    /// runner has no host model discovery, so this is the model list core
    /// gives its tools instead. It names known models, not models the head's
    /// host can reach.
    fn catalog_model_keys<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<String>, String>> + Send + 'a>> {
        Box::pin(async { Err("route.model_facts is unavailable".to_string()) })
    }

    /// Routing's `routing.available_models_text` rendering of `params`.
    fn available_models_text<'a>(
        &'a self,
        _params: Value,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
        Box::pin(async { Err("routing.available_models_text is unavailable".to_string()) })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReportDeliveryError {
    Retryable(String),
    Terminal(String),
}

/// The failure of a routing request, reduced to the two shapes that decide
/// whether the connection is kept.
#[derive(Debug, Clone, PartialEq)]
pub enum RoutingCallError {
    /// Routing answered with an error frame: a refusal over a working
    /// connection.
    Module {
        code: String,
        message: String,
        detail: Option<Value>,
    },
    /// No answer came back: the route could not be opened, the connection
    /// dropped, or the outcome is unknown. Carries the subc client's message.
    Transport(String),
    /// An unanswered selection or role-description call with the daemon's shared outage start.
    Outage(String),
}

impl RoutingCallError {
    fn from_call(error: CallError) -> Self {
        if let Some(body) = crate::route_open::refusal_body(&error) {
            if !subc_protocol::error_codes::is_retryable_route_open_refusal(body) {
                return Self::Module {
                    code: body.code.clone(),
                    message: body.message.clone(),
                    detail: body.detail.clone(),
                };
            }
            return Self::Transport(error.to_string());
        }
        match error {
            CallError::Module(body) => Self::Module {
                code: body.code,
                message: body.message,
                detail: body.detail,
            },
            other => Self::Transport(other.to_string()),
        }
    }
}

/// Renders exactly as the subc client's own error does, so the messages built
/// from it read the same as when they were built from that error.
impl std::fmt::Display for RoutingCallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Module { code, message, .. } => write!(f, "module error {code}: {message}"),
            Self::Transport(message) | Self::Outage(message) => f.write_str(message),
        }
    }
}

/// One live connection to the daemon carrying requests to routing. The
/// recorder owns every decision about requests and connections; an
/// implementation only carries requests and returns routing's replies and the
/// daemon catalog, so tests can drive the real recorder with scripted answers.
pub trait RoutingLink: Send + Sync {
    fn fusiform_call(&self, _body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        Box::pin(async { Err(RoutingCallError::Transport("Fusiform unavailable".into())) })
    }
    /// Send one request body to routing's management surface.
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>>;
    fn call_with_timeout(
        &self,
        body: Vec<u8>,
        _timeout: Duration,
    ) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        self.call(body)
    }
    fn call_scoped(
        &self,
        body: Vec<u8>,
        _scope: subc_client_rs::ScopeSelector,
    ) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        self.call(body)
    }
    fn call_scoped_with_timeout(
        &self,
        body: Vec<u8>,
        scope: subc_client_rs::ScopeSelector,
        _timeout: Duration,
    ) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        self.call_scoped(body, scope)
    }
    /// Read the daemon's module catalog.
    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>>;
}

/// Opens a [`RoutingLink`].
pub trait RoutingDialer: Send + Sync {
    fn requires_scope(&self) -> bool {
        false
    }
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>>;
    fn dial_project(&self, _root: PathBuf) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
        self.dial()
    }
}

struct RoutingConnection {
    client: LazyClient<dyn RoutingLink>,
    surface: std::sync::Mutex<Option<ConnectionSurface>>,
    discovery: tokio::sync::Mutex<()>,
    root: Option<PathBuf>,
}

impl RoutingConnection {
    fn new(root: Option<PathBuf>) -> Self {
        Self {
            client: LazyClient::new(),
            surface: std::sync::Mutex::new(None),
            discovery: tokio::sync::Mutex::new(()),
            root,
        }
    }
}

struct RoutingLease {
    client: ClientLease<dyn RoutingLink>,
    connection: Arc<RoutingConnection>,
}

impl std::ops::Deref for RoutingLease {
    type Target = ClientLease<dyn RoutingLink>;
    fn deref(&self) -> &Self::Target {
        &self.client
    }
}

#[derive(Clone)]
pub struct LazyRoutingCooldownRecorder {
    outage: Arc<crate::task_lifecycle::runner_wait::OutageTracker>,
    facts: Arc<fusiform_catalog::CatalogCache>,
    report_store: Arc<std::sync::Mutex<Option<Arc<prefrontal_core_store::AlfonsoCoreStore>>>>,
    projects: Arc<std::sync::Mutex<Option<crate::projects_consumer::SharedProjectsConsumer>>>,
    project_root: Option<PathBuf>,
    dialer: Arc<dyn RoutingDialer>,
    connection: Arc<RoutingConnection>,
    project_connections:
        Arc<std::sync::Mutex<std::collections::HashMap<String, Arc<RoutingConnection>>>>,
    decision_projects: Arc<std::sync::Mutex<std::collections::HashMap<String, String>>>,
    bound_project: Option<String>,
    bound_scope: Option<subc_client_rs::ScopeSelector>,
    spending_project: Option<Option<String>>,
}

impl LazyRoutingCooldownRecorder {
    /// `data_dir` is CortexKit's data directory, where Fusiform says whether its
    /// catalog may still be used. Without one, only its replies say so.
    pub fn new(connection_file: PathBuf, project_root: PathBuf, data_dir: Option<&Path>) -> Self {
        let outage =
            crate::task_lifecycle::runner_wait::OutageTracker::for_connection(&connection_file);
        let mut recorder = Self::with_dialer(Arc::new(SubcRoutingDialer { connection_file }));
        recorder.outage = Arc::new(outage);
        recorder.project_root = Some(project_root);
        if let Some(data_dir) = data_dir {
            recorder.facts = Arc::new(fusiform_catalog::CatalogCache::trusting(data_dir));
        }
        recorder
    }

    /// Build the recorder over any transport. Production uses
    /// [`LazyRoutingCooldownRecorder::new`]; tests script routing here.
    pub fn with_dialer(dialer: Arc<dyn RoutingDialer>) -> Self {
        Self {
            outage: Arc::default(),
            facts: Arc::new(fusiform_catalog::CatalogCache::default()),
            report_store: Arc::new(std::sync::Mutex::new(None)),
            projects: Arc::new(std::sync::Mutex::new(None)),
            project_root: None,
            dialer,
            connection: Arc::new(RoutingConnection::new(None)),
            project_connections: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            decision_projects: Arc::new(std::sync::Mutex::new(std::collections::HashMap::new())),
            bound_project: None,
            bound_scope: None,
            spending_project: None,
        }
    }

    /// The shared routing connection, dialed if there is none.
    async fn lease(&self) -> Result<RoutingLease, String> {
        self.lease_project(None).await
    }

    async fn lease_project(&self, project: Option<&str>) -> Result<RoutingLease, String> {
        let project = project.or(self.bound_project.as_deref());
        let connection = match project {
            None => self.connection.clone(),
            Some(project) => {
                let projects = self
                    .projects
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .clone();
                if let Some(projects) = projects {
                    crate::persona::workspace_prompt::refresh_index_until(&projects, || {
                        crate::persona::workspace_prompt::routing_project_root(project).is_some()
                    })
                    .await;
                }
                let root = crate::persona::workspace_prompt::routing_project_root(project)
                    .ok_or_else(|| {
                        v1_select_refusal_error(&Refusal::with(
                            RefusalCode::RoutingUnavailable,
                            "Routing can't run this selection: core knows no registered folder for the project to open the routing call from. Check the project's roots in Entorhinal.",
                            &json!({"project_id":project}),
                        ))
                    })?;
                let mut connections = self
                    .project_connections
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                let connection = connections
                    .entry(project.to_owned())
                    .or_insert_with(|| Arc::new(RoutingConnection::new(Some(root.clone()))));
                if connection.root.as_ref() != Some(&root) {
                    *connection = Arc::new(RoutingConnection::new(Some(root)));
                }
                connection.clone()
            }
        };
        let client = connection
            .client
            .get(|| match &connection.root {
                Some(root) => self.dialer.dial_project(root.clone()),
                None => self.dialer.dial(),
            })
            .await
            .map_err(|cause| self.outage_error("routing.connect", &cause))?;
        Ok(RoutingLease { client, connection })
    }

    fn decision_project(&self, decision: &str) -> Option<String> {
        self.decision_projects
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(decision)
            .cloned()
    }

    fn report_decision_project(&self, decision: &str) -> Option<String> {
        self.decision_project(decision).or_else(|| {
            let store = self.report_store.lock().unwrap().clone()?;
            // A decision-only follow-up after restart can use its durable
            // registration without loading routing records for unrelated tasks.
            store
                .routing_report_decision_project(decision)
                .unwrap_or_else(|error| {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] could not read routing decision project: {error}"
                    );
                    None
                })
        })
    }

    async fn lease_params(&self, params: &Value) -> Result<RoutingLease, String> {
        let project = params
            .get("settings")
            .and_then(|v| v.get("project_id"))
            .and_then(Value::as_str)
            .map(str::to_owned)
            .or_else(|| self.bound_project.clone())
            .or_else(|| {
                if let Some(decision) = params
                    .get("decision_id")
                    .or_else(|| params.get("decisionID"))
                {
                    decision
                        .as_str()
                        .and_then(|id| self.report_decision_project(id))
                } else {
                    params["session"]
                        .as_str()
                        .and_then(|id| self.decision_project(id))
                }
            });
        self.lease_project(project.as_deref()).await
    }

    /// Send one request on `lease`. A transport failure drops that connection
    /// if it is still the cached one, so the next request dials again unless
    /// another caller already has; an error frame is routing's answer over a
    /// working connection, which is kept.
    async fn send(
        &self,
        lease: &RoutingLease,
        method: &str,
        params: Value,
    ) -> Result<Vec<u8>, RoutingCallError> {
        self.send_with_timeout(lease, method, params, CALL_TIMEOUT)
            .await
    }

    async fn send_with_timeout(
        &self,
        lease: &RoutingLease,
        method: &str,
        mut params: Value,
        timeout: Duration,
    ) -> Result<Vec<u8>, RoutingCallError> {
        if matches!(method, ROUTE_SELECT_OP | "route.select_panel") {
            let projects = self.projects.lock().unwrap().clone();
            if let Some(projects) = projects {
                crate::persona::workspace_prompt::refresh_index(&projects).await;
            }
            if let Some(root) = params
                .get("project_root")
                .and_then(Value::as_str)
                .map(str::to_owned)
            {
                add_tier_context(&mut params, Some(&root), None);
            }
        }
        if method == "route.select_panel"
            && params.get("settings").is_none()
            && params.get("replace").is_none()
            && params.get("project_root").is_none()
        {
            let root = self
                .bound_project
                .as_deref()
                .and_then(crate::persona::workspace_prompt::routing_project_root)
                .or_else(|| self.project_root.clone());
            add_tier_context(&mut params, root.as_deref().and_then(Path::to_str), None);
        }
        let body = json!({"method": method, "params": params})
            .to_string()
            .into_bytes();
        let mut operation = None;
        let selector = match self.bound_scope.clone() {
            Some(scope) => Some(scope),
            None if self.dialer.requires_scope() => {
                let root = self
                    .project_root
                    .as_deref()
                    .or(lease.connection.root.as_deref())
                    .ok_or_else(|| {
                        RoutingCallError::Transport(
                            "Core can't open a routing call: no project folder is known for this operation.".into(),
                        )
                    })?;
                let scope = crate::routing_operation_scope::OperationScope::begin(root)
                    .await
                    .map_err(|error| {
                        RoutingCallError::Transport(format!(
                            "Core can't open a routing call: registering its one-call scope failed ({error}). Retry shortly."
                        ))
                    })?;
                let selector = scope.selector.clone();
                operation = Some(scope);
                Some(selector)
            }
            None => None,
        };
        let answer = match selector {
            Some(scope) => lease.call_scoped_with_timeout(body, scope, timeout).await,
            None => lease.call_with_timeout(body, timeout).await,
        };
        if let Some(operation) = &mut operation {
            operation.finish().await;
        }
        self.observe_selection_call(lease, method, answer)
    }

    /// Send one request and return its reply body, naming an error frame as
    /// `{method} handler error {code}: {message}` and a transport failure as
    /// `{method}: {error}`. A failed dial is returned as the dialer reported it.
    async fn request(&self, method: &str, params: Value) -> Result<Vec<u8>, String> {
        let lease = self.lease_params(&params).await?;
        self.send(&lease, method, params)
            .await
            .map_err(|error| match error {
                RoutingCallError::Module { code, message, .. } => {
                    format!("{method} handler error {code}: {message}")
                }
                RoutingCallError::Transport(error) => format!("{method}: {error}"),
                RoutingCallError::Outage(error) => error,
            })
    }

    /// Call one key-pool operation: its `result`, or the typed refusal.
    async fn pool_call(
        &self,
        lease: &RoutingLease,
        method: &str,
        params: Value,
    ) -> Result<Value, PoolCallError> {
        let started = std::time::Instant::now();
        let result = self.send(lease, method, params).await;
        let error = result.as_ref().err().map(ToString::to_string);
        crate::runtime_lag::report_outbound_call(
            "route.select",
            started.elapsed(),
            None,
            error.as_deref(),
        );
        match result {
            Ok(bytes) => {
                let reply: Value = serde_json::from_slice(&bytes)
                    .map_err(|e| PoolCallError::Unavailable(e.to_string()))?;
                Ok(reply["result"].clone())
            }
            Err(RoutingCallError::Module {
                code,
                message,
                detail,
            }) => Err(PoolCallError::Refused {
                code,
                message,
                detail,
            }),
            Err(error) => Err(PoolCallError::Unavailable(format!("{method}: {error}"))),
        }
    }

    async fn send_cooldown(&self, update: RouteCooldownUpdate) -> Result<(), String> {
        self.request(
            ROUTE_RECORD_COOLDOWN_OP,
            json!({
                "routeKey": update.route_key,
                "capacityKey": update.capacity_key,
                "credentialId": update.credential_id,
                "cooldownUntil": update.cooldown_until,
                "quotaExhaustedUntil": update.quota_exhausted_until,
                "wallClass": update.wall_class.map(ProviderWallClass::as_str),
                "providerWide": update.provider_wide,
                "incrementQuotaError": update.increment_quota_error,
                "incrementFailure": update.increment_failure,
                "lastError": update.last_error,
            }),
        )
        .await
        .map(|_| ())
    }

    async fn send_decision_outcome(
        &self,
        decision_id: &str,
        outcome: RouteOutcome,
        last_error: Option<String>,
        provider: Option<crate::routing_wire::ProviderOutcome>,
        seat: Option<SeatRoute>,
    ) -> Result<(), String> {
        let mut params = json!({
            "decisionID": decision_id,
            "outcome": outcome.as_str(),
            "retryAfterSecs": outcome.retry_after_secs(),
            "lastError": last_error,
            "providerOutcome": provider,
        });
        if let Some(seat) = seat {
            params["seatRoute"] = json!({"routeKey": seat.route_key, "variant": seat.variant});
        }
        self.request(ROUTE_SET_DECISION_OUTCOME_OP, params)
            .await
            .map(|_| ())
    }

    /// Send one request and return its reply body, naming any failure on the
    /// request, error frames included, as `{method}: {error}`. A failed dial
    /// is returned as the dialer reported it.
    async fn read(&self, method: &str, params: Value) -> Result<Vec<u8>, String> {
        let lease = self.lease_params(&params).await?;
        self.send(&lease, method, params)
            .await
            .map_err(|error| format!("{method}: {error}"))
    }

    /// Negotiate the public surface on this connection. Failures are retryable
    /// and never select the work through a second protocol.
    async fn v1_provider(&self, lease: &RoutingLease) -> Result<V1Provider, String> {
        let _discovery = lease.connection.discovery.lock().await;
        let generation = lease.generation();
        if let Some(surface) = lease
            .connection
            .surface
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .filter(|surface| surface.generation == generation)
        {
            if let Some(provider) = &surface.v1 {
                self.observe_route_fact_capability(&provider.description);
                return Ok(provider.clone());
            }
        }
        let method = cortexkit_role_routing::ops::ROLE_DESCRIBE;
        let unavailable = |message: String| {
            v1_select_refusal_error(&Refusal::with(
                RefusalCode::RoutingUnavailable,
                message,
                &json!({"operation": method}),
            ))
        };
        let bytes = self.send(lease, method, json!({})).await.map_err(|error| {
            if let RoutingCallError::Outage(_) = &error {
                error.to_string()
            } else {
                unavailable(format!("Prefrontal couldn't ask routing what it serves ({error}). Retry shortly; routing may be restarting."))
            }
        })?;
        let description = cortexkit_role_routing::wire::read_reply::<RoleDescribe>(&bytes)
            .map_err(|error| {
                unavailable(format!(
                    "Routing's description of what it serves didn't decode ({error}). Core and routing likely run different contract versions."
                ))
            })?;
        check_describe(&description).map_err(|error| {
            unavailable(format!(
                "Routing's description of what it serves breaks the routing contract ({error})."
            ))
        })?;
        self.observe_route_fact_capability(&description);
        let provider = V1Provider { description };
        *lease
            .connection
            .surface
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(ConnectionSurface {
            generation,
            v1: Some(provider.clone()),
        });
        Ok(provider)
    }

    fn observe_route_fact_capability(&self, description: &RoleDescribe) {
        if let Some(store) = self.report_store.lock().unwrap().as_ref() {
            store
                .set_routing_reads_route_facts_from_stream(description.serves("route_fact_stream"));
        }
    }

    /// Forget discovery after a missing capability so a later request can
    /// observe a provider upgraded without a transport reconnect.
    fn forget_discovery(&self, lease: &RoutingLease) {
        *lease
            .connection
            .surface
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = None;
    }

    /// Send a complete public request only after all its capability groups
    /// have been checked. Routers that don't declare pin provenance get the
    /// request without `pin_origin`, so the pinned model stays selectable;
    /// such a router just won't let it spend into the Claude keep-free margin.
    async fn select_v1(
        &self,
        lease: &RoutingLease,
        mut request: SelectRequest,
        provider: &V1Provider,
    ) -> Result<RouteSelectResult, String> {
        if !provider.description.serves_select_pin_origin() {
            request.pin_origin = None;
        }
        if !provider.description.serves(SELECT_HARNESS_CAPABILITIES) {
            request.requirements.harness_capabilities = None;
        }
        let params = serde_json::to_value(&request).map_err(|error| error.to_string())?;
        if let Err(refusal) = cortexkit_role_routing::select::parse_select_request_serving(
            &params,
            &provider.description.capabilities,
        ) {
            self.forget_discovery(lease);
            return Err(v1_select_refusal_error(&refusal));
        }
        match self.send(lease, ROUTE_SELECT_OP, params).await {
            Ok(bytes) => {
                let answer = cortexkit_role_routing::wire::read_reply::<SelectAnswer>(&bytes)
                    .map_err(|error| format!("route.select response decode: {error}"))?;
                route_select_from_v1(&request, answer)
            }
            Err(RoutingCallError::Module {
                code,
                message,
                detail,
            }) => Err(v1_select_refusal_error(&Refusal {
                code: RefusalCode::parse(&code),
                message,
                detail: detail
                    .and_then(|v| v.as_object().cloned())
                    .unwrap_or_default(),
            })),
            Err(RoutingCallError::Transport(error)) => Err(format!("route.select: {error}")),
            Err(RoutingCallError::Outage(error)) => Err(error),
        }
    }

    async fn select_request(&self, request: SelectRequest) -> Result<RouteSelectResult, String> {
        let project = request
            .settings
            .as_ref()
            .and_then(|settings| settings.project_id.clone())
            .or_else(|| self.bound_project.clone());
        let lease = self.lease_project(project.as_deref()).await?;
        let provider = self.v1_provider(&lease).await?;
        let mut selected = self.select_v1(&lease, request, &provider).await?;
        if let Some(project) = &project {
            selected.selected.prompt_params["project_id"] = json!(project);
        }
        if let Some(scope) = &self.bound_scope {
            selected.selected.prompt_params["routing_scope"] =
                json!(crate::llm_runner_consumer::RecordedScope::capture(scope));
        }
        self.restore_decision_project(&selected.decision_id, project.as_deref());
        let report_store = self.report_store.lock().unwrap().clone();
        if let Some(store) = report_store {
            store
                .routing_report_register_decision(
                    &selected.decision_id,
                    project.as_deref(),
                    crate::clock::now_ms(),
                )
                .map_err(|error| {
                    format!("could not persist selected routing report identity: {error}")
                })?;
        }
        Ok(selected)
    }

    async fn selection_request(&self, input: &RouteSelectInput) -> Result<SelectRequest, String> {
        let mut request = v1_select_request(input, true)?;
        let projects = self
            .projects
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let directory = input
            .project_root
            .as_deref()
            .map(Path::new)
            .or(self.project_root.as_deref());
        if let Some(projects) = projects {
            crate::persona::workspace_prompt::refresh_index_until(&projects, || {
                directory.is_none_or(|directory| {
                    crate::persona::workspace_prompt::routing_project(directory).is_some()
                })
            })
            .await;
        }
        if let Some((id, _)) = directory.and_then(crate::persona::workspace_prompt::routing_project)
        {
            request
                .settings
                .as_mut()
                .expect("settings is always present")
                .project_id = Some(id);
        }
        if let Some(project) = &self.spending_project {
            request
                .settings
                .as_mut()
                .expect("settings is always present")
                .project_id = project.clone();
        }
        Ok(request)
    }

    async fn cancel_selection(&self, decision_id: &str) -> Result<(), String> {
        let store = self.report_store.lock().unwrap().clone();
        if let Some(store) = store {
            let project = self
                .bound_project
                .clone()
                .or_else(|| self.report_decision_project(decision_id));
            let now = crate::clock::now_ms();
            store
                .routing_report_register_decision(decision_id, project.as_deref(), now)
                .map_err(|error| error.to_string())?;
            let body = serde_json::to_string(&crate::routing_report::end_report(
                decision_id,
                RouteOutcome::Cancelled,
                None,
            ))
            .map_err(|error| error.to_string())?;
            store
                .routing_report_end(
                    decision_id,
                    &format!("selection:{decision_id}"),
                    decision_id,
                    &body,
                    now,
                    0,
                    false,
                )
                .map_err(|error| error.to_string())?;
            let recorder: Arc<dyn RouteCooldownRecorder> = Arc::new(self.clone());
            return crate::routing_report::sweep(&store, &recorder, now).await;
        }
        let body = serde_json::to_value(cortexkit_role_routing::report::ReportRequest::new(
            decision_id,
            cortexkit_role_routing::report::Outcome::Cancelled,
        ))
        .map_err(|error| error.to_string())?;
        self.report(&body).await.map_err(|error| match error {
            ReportDeliveryError::Retryable(message) | ReportDeliveryError::Terminal(message) => {
                message
            }
        })
    }

    async fn spending_recorder(&self, input: &RouteSelectInput) -> Result<Self, String> {
        let mut recorder = self.clone();
        if let Some(root) = &input.project_root {
            recorder.project_root = Some(root.into());
        }
        if recorder.bound_scope.is_none() && recorder.dialer.requires_scope() {
            let owner =
                crate::scope_owner::current_scope_owner().ok_or("routing has no scope owner")?;
            if let Some(task) = &input.task_id {
                recorder.bound_scope = owner.routing_task_scope(task).await?;
                if let Some((workdir, project)) = owner.routing_task_location(task).await? {
                    recorder.project_root = Some(workdir);
                    recorder.spending_project = Some(project);
                }
            }
            if recorder.spending_project.is_none() {
                let directory = recorder
                    .project_root
                    .as_deref()
                    .ok_or("routing selection has no target folder")?;
                let (directory, project) = owner.routing_folder_project(directory).await?;
                recorder.project_root = Some(directory);
                recorder.spending_project = Some(project);
            }
        }
        Ok(recorder)
    }
}

impl RouteCooldownRecorder for LazyRoutingCooldownRecorder {
    fn refresh_catalog_event(&self) -> BoxFuture<'_, Result<(), String>> {
        Box::pin(async move {
            self.schedule_catalog_refresh();
            // The cache is in memory: after restart it is read fresh, and its periodic
            // refresh also backstops an event acknowledged before a deferred read.
            Ok(())
        })
    }
    fn set_report_store(&self, store: Arc<prefrontal_core_store::AlfonsoCoreStore>) {
        *self.report_store.lock().unwrap() = Some(store);
    }
    fn report<'a>(&'a self, body: &'a Value) -> BoxFuture<'a, Result<(), ReportDeliveryError>> {
        Box::pin(async move {
            use cortexkit_role_routing::{capabilities, report, wire};
            let decision = body
                .get("decision_id")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let project = self
                .bound_project
                .clone()
                .or_else(|| self.decision_project(decision));
            let lease = self
                .lease_project(project.as_deref())
                .await
                .map_err(ReportDeliveryError::Retryable)?;
            let provider = self
                .v1_provider(&lease)
                .await
                .map_err(ReportDeliveryError::Retryable)?;
            for group in [
                capabilities::REPORT_OUTCOMES,
                capabilities::REPORT_USAGE_RUN_ID,
                capabilities::OBSERVE_BACKOFF,
            ] {
                if !provider.description.serves(group) {
                    self.forget_discovery(&lease);
                    return Err(ReportDeliveryError::Retryable(v1_select_refusal_error(&Refusal::with(
                        RefusalCode::RoutingUnavailable,
                        "The routing module that answered doesn't declare the report group named in detail, so core keeps this report stored and delivers it once routing does.",
                        &json!({"group": group}),
                    ))));
                }
            }
            report::parse_report_request_serving(body, &provider.description.capabilities)
                .map_err(|error| ReportDeliveryError::Retryable(v1_select_refusal_error(&error)))?;
            let bytes = self
                .send(
                    &lease,
                    cortexkit_role_routing::ops::ROUTE_REPORT,
                    body.clone(),
                )
                .await
                .map_err(|error| match error {
                    RoutingCallError::Module { code, .. }
                        if crate::routing_report::terminal_report_code(&code) =>
                    {
                        ReportDeliveryError::Terminal(code)
                    }
                    other => ReportDeliveryError::Retryable(other.to_string()),
                })?;
            let answer = wire::read_reply::<report::ReportAnswer>(&bytes)
                .map_err(|error| ReportDeliveryError::Retryable(error.to_string()))?;
            if answer.decision_id != decision
                || answer.outcome.to_string() != body["outcome"].as_str().unwrap_or_default()
            {
                return Err(ReportDeliveryError::Retryable(
                    "routing's report acknowledgement names a different decision or outcome".into(),
                ));
            }
            Ok(())
        })
    }
    fn requires_scope(&self) -> bool {
        self.dialer.requires_scope()
    }
    fn for_scope(
        &self,
        scope: subc_client_rs::ScopeSelector,
    ) -> Option<Arc<dyn RouteCooldownRecorder>> {
        Some(Arc::new(Self {
            bound_scope: Some(scope),
            ..self.clone()
        }))
    }
    fn for_project(&self, project_id: &str) -> Option<Arc<dyn RouteCooldownRecorder>> {
        Some(Arc::new(Self {
            bound_project: Some(project_id.to_owned()),
            project_root: crate::persona::workspace_prompt::routing_project_root(project_id),
            ..self.clone()
        }))
    }
    fn restore_decision_project(&self, decision: &str, project_id: Option<&str>) {
        let mut projects = self
            .decision_projects
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        match project_id {
            Some(project) => {
                projects.insert(decision.to_owned(), project.to_owned());
            }
            None => {
                projects.remove(decision);
            }
        }
    }
    fn cancel_route_decision<'a>(&'a self, decision: &'a str) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move { self.cancel_selection(decision).await })
    }
    fn set_projects_consumer(&self, projects: crate::projects_consumer::SharedProjectsConsumer) {
        *self.projects.lock().unwrap() = Some(projects);
    }
    fn pool_acquire<'a>(
        &'a self,
        provider: &'a str,
        model: &'a str,
        variant: Option<&'a str>,
        session: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<PoolKeyGrant, PoolCallError>> + Send + 'a>> {
        Box::pin(async move {
            let lease = self.lease().await.map_err(PoolCallError::Unavailable)?;
            let result = self
                .pool_call(
                    &lease,
                    "route.pool_acquire",
                    json!({"provider": provider, "model": model, "variant": variant, "session": session}),
                )
                .await?;
            let text = |key: &str| result.get(key).and_then(Value::as_str).map(str::to_string);
            match (text("leaseId"), text("credentialId"), result.get("runner")) {
                (Some(lease_id), Some(credential_id), Some(runner)) => Ok(PoolKeyGrant {
                    lease_id,
                    credential_id,
                    workspace: text("workspace").unwrap_or_default(),
                    runner: runner.clone(),
                }),
                _ => Err(PoolCallError::Unavailable(format!(
                    "route.pool_acquire reply has no lease: {result}"
                ))),
            }
        })
    }

    fn pool_renew<'a>(
        &'a self,
        provider: &'a str,
        session: &'a str,
        lease_id: &'a str,
        credential_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>> {
        Box::pin(async move {
            let lease = self.lease().await?;
            let result = self
                .pool_call(
                    &lease,
                    "route.pool_renew",
                    json!({"provider": provider, "session": session, "leaseId": lease_id, "credentialId": credential_id}),
                )
                .await
                .map_err(|error| error.to_string())?;
            Ok(result["live"] == true)
        })
    }

    fn pool_release<'a>(
        &'a self,
        provider: &'a str,
        session: &'a str,
        end_session: bool,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            let lease = self.lease().await?;
            self.pool_call(
                &lease,
                "route.pool_release",
                json!({"provider": provider, "session": session, "endSession": end_session}),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
        })
    }

    fn pool_wall<'a>(
        &'a self,
        provider: &'a str,
        credential_id: &'a str,
        kind: &'a str,
        until_ms: i64,
        reason: String,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            let lease = self.lease().await?;
            self.pool_call(
                &lease,
                "route.pool_wall",
                json!({"provider": provider, "credentialId": credential_id, "kind": kind,
                       "untilMs": until_ms, "reason": reason}),
            )
            .await
            .map(|_| ())
            .map_err(|error| error.to_string())
        })
    }

    fn account_reset<'a>(
        &'a self,
        provider: &'a str,
        account: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<i64>, String>> + Send + 'a>> {
        Box::pin(async move {
            use cortexkit_role_routing::account_status::{
                check_account_status, AccountStatusAnswer, AccountStatusRequest,
            };
            let lease = self.lease().await?;
            let description = self.v1_provider(&lease).await?;
            if !description
                .description
                .serves(cortexkit_role_routing::capabilities::ACCOUNT_STATUS)
            {
                self.forget_discovery(&lease);
                return Err(v1_select_refusal_error(&Refusal::with(
                    RefusalCode::RoutingUnavailable,
                    "The running routing build doesn't serve account status checks (account_status), which core needs to recheck a held account. Deploy a routing build that serves them.",
                    &json!({"group":"account_status"}),
                )));
            }
            let request = AccountStatusRequest::new(provider, account);
            let bytes = self
                .send(&lease, "route.account_status", json!(request))
                .await
                .map_err(|error| error.to_string())?;
            let answer = cortexkit_role_routing::wire::read_reply::<AccountStatusAnswer>(&bytes)
                .map_err(|error| error.to_string())?;
            check_account_status(&request, &answer).map_err(|error| error.to_string())?;
            Ok(answer.reset_at_ms.and_then(|at| i64::try_from(at).ok()))
        })
    }

    fn record_cooldown<'a>(
        &'a self,
        update: RouteCooldownUpdate,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(self.send_cooldown(update))
    }

    fn set_decision_outcome<'a>(
        &'a self,
        decision_id: &'a str,
        outcome: RouteOutcome,
        last_error: Option<String>,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(self.send_decision_outcome(decision_id, outcome, last_error, None, None))
    }

    fn set_decision_outcome_with_provider<'a>(
        &'a self,
        decision_id: &'a str,
        outcome: RouteOutcome,
        last_error: Option<String>,
        provider: crate::routing_wire::ProviderOutcome,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(self.send_decision_outcome(decision_id, outcome, last_error, Some(provider), None))
    }

    fn set_seat_decision_outcome_with_provider<'a>(
        &'a self,
        decision_id: &'a str,
        outcome: RouteOutcome,
        last_error: Option<String>,
        provider: crate::routing_wire::ProviderOutcome,
        seat: SeatRoute,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(self.send_decision_outcome(
            decision_id,
            outcome,
            last_error,
            Some(provider),
            Some(seat),
        ))
    }

    fn record_usage<'a>(
        &'a self,
        facts: NativeUsageFacts,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'a>> {
        Box::pin(async move {
            let params = serde_json::to_value(&facts).map_err(|error| error.to_string())?;
            self.request(ROUTE_RECORD_USAGE_OP, params)
                .await
                .map(|_| ())
        })
    }

    fn route_is_cooled<'a>(
        &'a self,
        route_key: &'a str,
        _capacity_key: &'a str,
        _now: i64,
    ) -> Pin<Box<dyn Future<Output = Result<bool, String>> + Send + 'a>> {
        Box::pin(async move {
            let lease = self.lease().await?;
            let provider = self.v1_provider(&lease).await?;
            if !provider
                .description
                .serves(cortexkit_role_routing::capabilities::REPORT_OUTCOMES)
            {
                self.forget_discovery(&lease);
                return Err(v1_select_refusal_error(&Refusal::with(
                    RefusalCode::RoutingUnavailable,
                    "The running routing build doesn't serve outcome reports (report_outcomes), which core needs before it spends a decision. Deploy a routing build that serves them.",
                    &json!({"group":"report_outcomes"}),
                )));
            }
            let request = SelectRequest::new("core", Requirements::iq(0))
                .with_runners(vec![BROCA_RUNNER_MODULE.to_owned()])
                .with_settings(SelectSettings::new())
                .with_pin(route_key)
                .with_hold_ok(false)
                .with_hold_wait_max_s(0);
            match self.select_request(request).await {
                Ok(selection) => {
                    self.cancel_selection(&selection.decision_id).await?;
                    Ok(false)
                }
                Err(error) => match v1_select_refusal(&error) {
                    Some(refusal)
                        if matches!(
                            refusal.code,
                            RefusalCode::PinUnavailable | RefusalCode::NoRoute
                        ) && refusal.wait_until_ms().is_some() =>
                    {
                        Ok(true)
                    }
                    _ => Err(error),
                },
            }
        })
    }

    fn select_route<'a>(
        &'a self,
        input: RouteSelectInput,
    ) -> Pin<Box<dyn Future<Output = Result<RouteSelectResult, String>> + Send + 'a>> {
        Box::pin(async move {
            v1_select_request(&input, true)?;
            let recorder = self
                .spending_recorder(&input)
                .await
                .map_err(|message| spending_scope_refusal(&message))?;
            let request = recorder.selection_request(&input).await?;
            recorder.select_request(request).await
        })
    }

    fn select_route_preferred<'a>(
        &'a self,
        input: RouteSelectInput,
        capacity_key: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<RouteSelectResult, String>> + Send + 'a>> {
        Box::pin(async move {
            v1_select_request(&input, true)?;
            let recorder = self
                .spending_recorder(&input)
                .await
                .map_err(|message| spending_scope_refusal(&message))?;
            let request = recorder
                .selection_request(&input)
                .await?
                .with_prefer(vec![capacity_key.to_owned()]);
            recorder.select_request(request).await
        })
    }

    fn select_pinned_route<'a>(
        &'a self,
        mut input: RouteSelectInput,
        model_pin: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<RouteSelectResult, PoolCallError>> + Send + 'a>> {
        Box::pin(async move {
            if input.tier_consumer.is_none() {
                input.tier_consumer = input
                    .pin
                    .as_ref()
                    .and_then(|pin| pin.get("slot"))
                    .and_then(Value::as_str)
                    .map(str::to_owned);
            }
            input.pin = Some(json!(model_pin));
            input.pin_fallback = None;
            self.select_route(input).await.map_err(selection_pool_error)
        })
    }

    fn revalidate_worker_account<'a>(
        &'a self,
        input: RouteSelectInput,
        model_pin: &'a str,
        credential: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<RouteSelectResult>, PoolCallError>> + Send + 'a>>
    {
        Box::pin(async move {
            use cortexkit_role_routing::account_status::{
                check_account_status, AccountStatusAnswer, AccountStatusRequest, LimitState,
            };
            let provider = model_pin.split('/').next().unwrap_or_default();
            let account = credential.splitn(3, ':').nth(2).unwrap_or(credential);
            let request = AccountStatusRequest::new(provider, account);
            let project = self.bound_project.clone().or_else(|| {
                input
                    .task_id
                    .as_deref()
                    .and_then(|task| self.decision_project(task))
            });
            let lease = self
                .lease_project(project.as_deref())
                .await
                .map_err(PoolCallError::Unavailable)?;
            let provider = self
                .v1_provider(&lease)
                .await
                .map_err(PoolCallError::Unavailable)?;
            if !provider
                .description
                .serves(cortexkit_role_routing::capabilities::ACCOUNT_STATUS)
            {
                self.forget_discovery(&lease);
                return Err(PoolCallError::Unavailable(v1_select_refusal_error(
                    &Refusal::with(
                        RefusalCode::RoutingUnavailable,
                        "The running routing build doesn't serve account status checks (account_status), which core needs to recheck a held account. Deploy a routing build that serves them.",
                        &json!({"group":"account_status"}),
                    ),
                )));
            }
            let bytes = self
                .send(
                    &lease,
                    cortexkit_role_routing::ops::ROUTE_ACCOUNT_STATUS,
                    json!(request),
                )
                .await
                .map_err(|error| PoolCallError::Unavailable(error.to_string()))?;
            let answer = cortexkit_role_routing::wire::read_reply::<AccountStatusAnswer>(&bytes)
                .map_err(|error| PoolCallError::Unavailable(error.to_string()))?;
            check_account_status(&request, &answer)
                .map_err(|error| PoolCallError::Unavailable(error.to_string()))?;
            if answer.limit_state == LimitState::Limited {
                return Err(PoolCallError::Refused {
                    code: "account_pool_exhausted".into(),
                    message: "The account this worker is held to has reached its limit. The worker can resume on it after the reset.".into(),
                    detail: Some(json!({"reset_at_ms": answer.reset_at_ms})),
                });
            }
            // Unknown quota is not evidence that a previously admitted account
            // became ineligible. Leave the original method and account intact.
            Ok(None)
        })
    }

    fn select_route_pin_only<'a>(
        &'a self,
        mut input: RouteSelectInput,
    ) -> Pin<Box<dyn Future<Output = Result<PinOnlySelection, String>> + Send + 'a>> {
        Box::pin(async move {
            input.pin_fallback = None;
            match self.select_route(input).await {
                Ok(selection) => Ok(PinOnlySelection::Admitted(selection)),
                Err(error) => match v1_select_refusal(&error) {
                    Some(refusal)
                        if matches!(
                            refusal.code,
                            RefusalCode::PinUnavailable | RefusalCode::NoRoute
                        ) =>
                    {
                        Ok(PinOnlySelection::Rejected(PinRejection {
                            until_ms: refusal
                                .wait_until_ms()
                                .and_then(|at| i64::try_from(at).ok()),
                            cause: refusal
                                .detail
                                .get("reason")
                                .and_then(Value::as_str)
                                .unwrap_or(refusal.code.as_str())
                                .to_owned(),
                        }))
                    }
                    _ => Err(error),
                },
            }
        })
    }

    fn select_route_reporting_pin<'a>(
        &'a self,
        input: RouteSelectInput,
    ) -> Pin<
        Box<dyn Future<Output = Result<(RouteSelectResult, Option<String>), String>> + Send + 'a>,
    > {
        Box::pin(async move {
            let selection = self.select_route(input).await?;
            let reason = selection
                .selected
                .prompt_params
                .get("pin_reason")
                .and_then(Value::as_str)
                .filter(|reason| *reason != "unknown_slot")
                .map(str::to_owned);
            Ok((selection, reason))
        })
    }

    fn select_panel<'a>(
        &'a self,
        input: RouteSelectPanelInput,
    ) -> Pin<Box<dyn Future<Output = Result<RouteSelectPanelResult, String>> + Send + 'a>> {
        Box::pin(async move { self.public_panel(input, false).await })
    }

    fn estimate_panel<'a>(
        &'a self,
        input: RouteSelectPanelInput,
    ) -> BoxFuture<'a, Result<RouteSelectPanelResult, String>> {
        Box::pin(async move { self.public_panel(input, true).await })
    }

    fn select_legacy_panel<'a>(
        &'a self,
        input: RouteSelectPanelInput,
    ) -> BoxFuture<'a, Result<RouteSelectPanelResult, String>> {
        Box::pin(async move {
            let mut input = input;
            if let Some(project) = &self.bound_project {
                input.project_root =
                    crate::persona::workspace_prompt::routing_project_root(project)
                        .map(|root| root.to_string_lossy().into_owned());
            }
            let params = route_select_panel_params(input);
            let lease = self.lease_params(&params).await?;
            let bytes = self
                .send(&lease, ROUTE_SELECT_PANEL_OP, params)
                .await
                .map_err(routing_panels::call_error)?;
            let mut result = serde_json::from_slice::<RouteSelectPanelEnvelope>(&bytes)
                .map_err(|e| e.to_string())?
                .result;
            if result.members.is_empty() && result.runner_up.is_empty() {
                return Ok(result);
            }
            // One copy for every seat: waiting between seats could leave some
            // sized from a catalog that was withdrawn before the last one.
            let snapshot = self.catalog_snapshot().await;
            for member in result
                .members
                .iter_mut()
                .chain(result.runner_up.iter_mut().map(|spare| &mut spare.member))
            {
                member.context_window = snapshot
                    .as_ref()
                    .and_then(|catalog| catalog.fact(&member.route_key).context_window);
                member.max_output_tokens = snapshot
                    .as_ref()
                    .and_then(|catalog| catalog.raw_output(&member.route_key));
            }
            Ok(result)
        })
    }

    fn replace_panel<'a>(
        &'a self,
        record: Value,
        slot: u64,
        exclude: Vec<String>,
    ) -> BoxFuture<'a, Result<(Option<PanelMember>, Value), String>> {
        Box::pin(async move { self.public_replacement(record, slot, exclude).await })
    }

    fn cached_budget_fact(&self, route: &str) -> Option<RouteModelFact> {
        Some(
            self.cached_catalog_snapshot()
                .map(|snapshot| {
                    let mut fact = snapshot.fact(route);
                    fact.max_output_tokens = snapshot.raw_output(route);
                    fact
                })
                .unwrap_or(RouteModelFact {
                    known: false,
                    supports_vision: None,
                    family: None,
                    family_source: None,
                    max_output_tokens: None,
                    context_window: None,
                }),
        )
    }

    fn model_fact<'a>(
        &'a self,
        provider_id: &'a str,
        model_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<RouteModelFact, String>> + Send + 'a>> {
        Box::pin(async move {
            let key = format!("{provider_id}/{model_id}");
            Ok(self
                .catalog_snapshot()
                .await
                .map(|snapshot| snapshot.fact(&key))
                .unwrap_or(RouteModelFact {
                    known: false,
                    supports_vision: None,
                    family: None,
                    family_source: None,
                    max_output_tokens: None,
                    context_window: None,
                }))
        })
    }

    fn explain_decision<'a>(
        &'a self,
        decision_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Value, String>> + Send + 'a>> {
        Box::pin(async move {
            let bytes = self
                .read(ROUTE_EXPLAIN_OP, json!({"decisionID": decision_id}))
                .await?;
            let response: Value = serde_json::from_slice(&bytes)
                .map_err(|error| format!("route.explain response decode: {error}"))?;
            response
                .get("result")
                .cloned()
                .ok_or_else(|| "route.explain result missing".into())
        })
    }

    fn model_reasoning_variants<'a>(
        &'a self,
        provider_id: &'a str,
        model_id: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<String>, String>> + Send + 'a>> {
        Box::pin(async move {
            let models = self
                .consumer_models(prefrontal_core::module_name!(".athena"))
                .await?;
            let key = format!("{provider_id}/{model_id}");
            if !models
                .models
                .iter()
                .any(|row| row.provider == provider_id && row.model == model_id && !row.excluded)
            {
                return Ok(Vec::new());
            }
            Ok(self
                .catalog_snapshot()
                .await
                .map(|snapshot| snapshot.variants(&key))
                .unwrap_or_default())
        })
    }

    fn call_price<'a>(
        &'a self,
        route: &'a str,
        variant: Option<&'a str>,
        decision: &'a str,
    ) -> Pin<
        Box<dyn Future<Output = Option<prefrontal_core::campaign::spend::CallPrice>> + Send + 'a>,
    > {
        Box::pin(async move {
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                let snapshot = self.catalog_snapshot().await?;
                let key = route.split('/').take(2).collect::<Vec<_>>().join("/");
                snapshot.entry(&key)?;
                let explanation = self.explain_decision(decision).await.ok();
                let _ = variant;
                // The catalog may have been withdrawn while routing answered.
                if !self.catalog_still_trusted(&snapshot).await {
                    return None;
                }
                // Admission time picks between a row's plain rates and the
                // rates of a time window (such as a provider's peak hours).
                let at_ms = crate::clock::now_ms();
                let rate = |role| snapshot.rate_at(&key, role, at_ms);
                Some(prefrontal_core::campaign::spend::CallPrice {
                    input: rate("input"),
                    cache_read: rate("cache_read"),
                    cache_write: rate("cache_write"),
                    output: rate("output"),
                    reasoning: rate("reasoning"),
                    quota_multiplier: explanation
                        .as_ref()
                        .and_then(|value| candidate_multiplier(value, route)),
                })
            })
            .await
            .ok()
            .flatten()
        })
    }

    fn module_catalog<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<RouteModuleCatalog, String>> + Send + 'a>> {
        Box::pin(async move {
            let lease = self.lease().await?;
            let catalog = lease.catalog_list().await;
            if matches!(catalog, Err(RoutingCallError::Transport(_))) {
                lease.connection.client.discard(&lease.client);
            }
            catalog.map_err(|error| format!("catalog.list: {error}"))
        })
    }

    fn catalog_model_keys<'a>(
        &'a self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<String>, String>> + Send + 'a>> {
        Box::pin(async move {
            // Catalog visibility used the legacy core consumer, whose rules are
            // the wake author's; the rooted wake name keeps that policy.
            Ok(self
                .consumer_models(prefrontal_core::module_name!(".wake"))
                .await?
                .models
                .into_iter()
                .map(|row| format!("{}/{}", row.provider, row.model))
                .collect())
        })
    }

    fn available_models_text<'a>(
        &'a self,
        params: Value,
    ) -> Pin<Box<dyn Future<Output = Result<String, String>> + Send + 'a>> {
        Box::pin(async move {
            // The legacy core catalog consumer has the wake author's rules.
            let models = self
                .consumer_models(prefrontal_core::module_name!(".wake"))
                .await?;
            let snapshot = self.catalog_snapshot().await;
            consumer_models::render(&params, &models, snapshot.as_deref())
        })
    }
}

/// The sorted, distinct `provider/model` keys of a `route.model_facts` reply.

/// Dials routing over a subc daemon connection file.
struct SubcRoutingDialer {
    connection_file: PathBuf,
}

impl RoutingDialer for SubcRoutingDialer {
    fn requires_scope(&self) -> bool {
        true
    }
    fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
        Box::pin(async move {
            let link = SubcRoutingLink::connect(&self.connection_file).await?;
            Ok(Arc::new(link) as Arc<dyn RoutingLink>)
        })
    }
}

struct SubcRoutingLink {
    consumer: CatalogConsumer,
    identity: BindIdentity,
}

impl SubcRoutingLink {
    async fn connect(connection_file: &Path) -> Result<Self, String> {
        let consumer = CatalogConsumer::connect(connection_file, ConsumerOptions::default())
            .await
            .map_err(|e| format!("connect routing consumer: {e}"))?;
        Ok(Self {
            consumer,
            identity: BindIdentity::new(
                prefrontal_core::MODULE_ID.to_string(),
                "routing-cooldown-consumer".to_string(),
            ),
        })
    }
}

impl RoutingLink for SubcRoutingLink {
    fn fusiform_call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        Box::pin(async move {
            crate::route_open::call(
                &self.consumer,
                RouteTarget::ToolProvider {
                    module_id: "fusiform".into(),
                },
                self.identity.clone(),
                body,
                CallOptions {
                    timeout: CALL_TIMEOUT,
                    ..CallOptions::default()
                },
            )
            .await
            .map_err(RoutingCallError::from_call)
        })
    }
    fn call_scoped(
        &self,
        body: Vec<u8>,
        scope: subc_client_rs::ScopeSelector,
    ) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        self.call_scoped_with_timeout(body, scope, CALL_TIMEOUT)
    }
    fn call_scoped_with_timeout(
        &self,
        body: Vec<u8>,
        scope: subc_client_rs::ScopeSelector,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        Box::pin(async move {
            let options = CallOptions {
                timeout,
                ..CallOptions::default()
            };
            crate::routing_target::call(
                &self.consumer,
                self.identity.clone(),
                Some(scope),
                body,
                options,
            )
            .await
            .map_err(RoutingCallError::from_call)
        })
    }
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        self.call_with_timeout(body, CALL_TIMEOUT)
    }
    fn call_with_timeout(
        &self,
        body: Vec<u8>,
        timeout: Duration,
    ) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        Box::pin(async move {
            let options = CallOptions {
                timeout,
                ..CallOptions::default()
            };
            crate::routing_target::call(&self.consumer, self.identity.clone(), None, body, options)
                .await
                .map_err(RoutingCallError::from_call)
        })
    }

    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
        Box::pin(async move {
            self.consumer
                .catalog_list()
                .await
                .map(|catalog| RouteModuleCatalog {
                    generation: catalog.generation,
                    module_ids: catalog
                        .modules
                        .into_iter()
                        .map(|module| module.module_id)
                        .collect(),
                })
                .map_err(RoutingCallError::from_call)
        })
    }
}

#[cfg(test)]
#[cfg(test)]
mod panel_reset_wire_tests {
    use super::*;

    #[test]
    fn panel_reply_decoder_preserves_additive_reset_fields_and_accepts_legacy_causes() {
        let reply = json!({"result": {"decisionID": "recorded-panel", "members": [], "shortfall": {
            "code": "size_reduced", "causes": [{"model": "xai/grok-4.7", "reason": "quota_exhausted",
                "detail": "quota exhausted until next window", "reset_at_ms": 1700350000000i64,
                "future_optional_field": true}]
        }}});
        let envelope: RouteSelectPanelEnvelope =
            serde_json::from_slice(&serde_json::to_vec(&reply).unwrap()).unwrap();
        let cause = &envelope.result.shortfall.as_ref().unwrap()["causes"][0];
        assert_eq!(cause["reset_at_ms"], 1700350000000i64);
        assert_eq!(cause["future_optional_field"], true);
        let mut legacy = reply;
        legacy["result"]["shortfall"]["causes"][0]
            .as_object_mut()
            .unwrap()
            .remove("reset_at_ms");
        let envelope: RouteSelectPanelEnvelope =
            serde_json::from_slice(&serde_json::to_vec(&legacy).unwrap()).unwrap();
        assert!(envelope.result.shortfall.unwrap()["causes"][0]
            .get("reset_at_ms")
            .is_none());
    }

    /// Routing replies now carry `variantSelection` on `route.select` and the
    /// per-seat `reasoningVariant*` fields on `route.select_panel`. Every core
    /// decoder of those replies (both route.select paths, the panel envelope,
    /// and the stored-policy width reader) must keep accepting them.
    #[test]
    fn route_replies_with_variant_selection_fields_still_decode() {
        let selected = json!({"selected": {"routeKey": "anthropic/claude-opus-5-5", "capacityKey": "anthropic",
                "model": {}, "promptParams": {"variant": "xhigh"}},
            "decisionID": "d1", "resolvedInput": {},
            "variantSelection": {"variant": "xhigh", "source": "consumer",
                "fallbacks": ["model_routing.variants.athena.x = max skipped"]}});
        let envelope: RouteSelectEnvelope =
            serde_json::from_value(json!({"result": selected.clone()})).unwrap();
        assert_eq!(envelope.result.selected.prompt_params["variant"], "xhigh");
        // The pinned path decodes the bare result object.
        let pinned: RouteSelectResult = serde_json::from_value(selected).unwrap();
        assert_eq!(pinned.decision_id, "d1");
        let policy = json!({"selection": "class_policy", "width": 1, "seatedVariants": [{
            "slot": 0, "routeKey": "anthropic/claude-opus-5-5", "variant": "base",
            "reasoningVariant": "xhigh", "reasoningVariantSource": "consumer",
            "reasoningVariantFallbacks": ["skipped"]}]});
        let panel: RouteSelectPanelEnvelope = serde_json::from_value(json!({"result": {
            "members": [{"routeKey": "anthropic/claude-opus-5-5", "promptParams": {"variant": "xhigh"}}],
            "runnerUp": [], "decisionID": "p1", "policy": policy.clone(),
        }}))
        .unwrap();
        assert_eq!(panel.result.members.len(), 1);
        assert_eq!(
            prefrontal_core::consult::plan_view::seated_policy_width(&policy),
            Ok(Some(1))
        );
    }

    fn member(route_key: &str, prompt_params: Value) -> PanelMember {
        PanelMember {
            route_key: route_key.into(),
            prompt_params,
            family: None,
            temperature: None,
            max_output_tokens: None,
            context_window: None,
            seat_variant: None,
        }
    }

    fn recorded(member: &PanelMember) -> (Option<&str>, &str) {
        let seat = member.seat_variant.as_ref().expect("seat variant recorded");
        (seat.variant.as_deref(), seat.source.as_str())
    }

    #[test]
    fn seats_take_routings_per_seat_variant_and_fall_back_to_prompt_params() {
        let mut reply = RouteSelectPanelResult {
            members: vec![
                member("a/one", json!({"variant": "max", "reasoningEffort": "max"})),
                member("b/two", json!({"variant": "high"})),
                member("c/three", json!({"variant": "low"})),
                member("d/four", json!({})),
            ],
            runner_up: vec![PanelSpare {
                member: member("e/spare", json!({"variant": "medium"})),
                phase: Default::default(),
            }],
            shortfall: None,
            policy: Some(json!({"seatedVariants": [
                {"slot": 0, "routeKey": "a/one", "reasoningVariant": "xhigh", "reasoningVariantSource": "consumer"},
                // No reasoningVariant: a routing module that predates per-seat variants.
                {"slot": 1, "routeKey": "b/two", "variant": "base"},
                // An entry whose route is not the member in that slot is ignored.
                {"slot": 2, "routeKey": "x/other", "reasoningVariant": "max", "reasoningVariantSource": "all"},
                {"slot": 3, "routeKey": "d/four", "reasoningVariant": "high"},
            ]})),
            decision_id: "panel".into(),
        };
        reply.adopt_routed_seat_variants();
        let variants = reply
            .members
            .iter()
            .map(|member| member.prompt_params.get("variant").and_then(Value::as_str))
            .collect::<Vec<_>>();
        assert_eq!(
            variants,
            [Some("xhigh"), Some("high"), Some("low"), Some("high")]
        );
        assert!(reply.members[0]
            .prompt_params
            .get("reasoningEffort")
            .is_none());
        assert_eq!(
            reply.members.iter().map(recorded).collect::<Vec<_>>(),
            [
                (Some("xhigh"), "consumer"),
                (Some("high"), SEAT_VARIANT_FROM_PROMPT_PARAMS),
                (Some("low"), SEAT_VARIANT_FROM_PROMPT_PARAMS),
                (Some("high"), "routing"),
            ]
        );
        assert_eq!(
            recorded(&reply.runner_up[0].member),
            (Some("medium"), SEAT_VARIANT_FROM_PROMPT_PARAMS)
        );
        // A reply with no policy at all keeps every promptParams variant.
        let mut legacy = RouteSelectPanelResult {
            members: vec![member("a/one", json!({"variant": "max"}))],
            runner_up: Vec::new(),
            shortfall: None,
            policy: None,
            decision_id: "legacy".into(),
        };
        legacy.adopt_routed_seat_variants();
        assert_eq!(
            recorded(&legacy.members[0]),
            (Some("max"), SEAT_VARIANT_FROM_PROMPT_PARAMS)
        );
    }
}

#[cfg(test)]
mod connection_lifecycle_tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Mutex;

    /// A routing connection whose every answer comes from the test.
    struct ScriptedRouting {
        reply: Mutex<Result<Vec<u8>, RoutingCallError>>,
        dials: AtomicU64,
    }

    impl RoutingLink for ScriptedRouting {
        fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
            let mut reply = self.reply.lock().unwrap().clone();
            let body: Value = serde_json::from_slice(&body).unwrap();
            if body["method"] == "role.describe"
                && !matches!(reply, Err(RoutingCallError::Transport(_)))
            {
                reply = Ok(super::v1_select_wire_tests::describe_reply());
            }
            Box::pin(async move { reply })
        }

        fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
            let reply = self.reply.lock().unwrap().clone();
            Box::pin(async move {
                reply.map(|_| RouteModuleCatalog {
                    generation: 1,
                    module_ids: Vec::new(),
                })
            })
        }
    }

    struct ScriptedDialer(Arc<ScriptedRouting>);

    impl RoutingDialer for ScriptedDialer {
        fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
            self.0.dials.fetch_add(1, Ordering::Relaxed);
            let link = Arc::clone(&self.0) as Arc<dyn RoutingLink>;
            Box::pin(async move { Ok(link) })
        }
    }

    fn scripted(
        reply: Result<Vec<u8>, RoutingCallError>,
    ) -> (LazyRoutingCooldownRecorder, Arc<ScriptedRouting>) {
        let routing = Arc::new(ScriptedRouting {
            reply: Mutex::new(reply),
            dials: AtomicU64::new(0),
        });
        let recorder = LazyRoutingCooldownRecorder::with_dialer(Arc::new(ScriptedDialer(
            Arc::clone(&routing),
        )));
        (recorder, routing)
    }

    fn refusal() -> RoutingCallError {
        RoutingCallError::Module {
            code: "quota_or_cooldown_exhausted".into(),
            message: "every route is walled".into(),
            detail: None,
        }
    }

    fn update() -> RouteCooldownUpdate {
        RouteCooldownUpdate {
            route_key: "lab/route".into(),
            capacity_key: "lab/route".into(),
            credential_id: None,
            cooldown_until: Some(1.0),
            quota_exhausted_until: None,
            wall_class: None,
            provider_wide: false,
            increment_quota_error: false,
            increment_failure: true,
            last_error: None,
        }
    }

    fn select_input() -> RouteSelectInput {
        super::v1_select_wire_tests::broca_input()
    }

    #[tokio::test]
    async fn pinned_refusals_preserve_contract_reset_details() {
        for reset in [None, Some(1_800_000_000_000_i64)] {
            let mut detail = json!({"pin":"lab/model","reason":"quota_exhausted"});
            if let Some(reset) = reset {
                detail["reset_at_ms"] = json!(reset);
            }
            let (recorder, _) = scripted(Err(RoutingCallError::Module {
                code: "pin_unavailable".into(),
                message: "pin unavailable".into(),
                detail: Some(detail),
            }));
            let mut input = select_input();
            input.pin = Some(json!("lab/model"));
            assert_eq!(
                recorder.select_route_pin_only(input).await,
                Ok(PinOnlySelection::Rejected(PinRejection {
                    cause: "quota_exhausted".into(),
                    until_ms: reset
                }))
            );
        }
    }

    #[tokio::test]
    async fn routing_refusals_keep_the_connection() {
        let (recorder, routing) = scripted(Err(refusal()));
        assert!(recorder.record_cooldown(update()).await.is_err());
        assert!(recorder
            .set_decision_outcome("decision", RouteOutcome::Error, None)
            .await
            .is_err());
        let error = recorder.select_route(select_input()).await.unwrap_err();
        assert_eq!(
            v1_select_refusal(&error).unwrap().code.as_str(),
            "quota_or_cooldown_exhausted"
        );
        assert!(matches!(
            recorder
                .select_pinned_route(select_input(), "lab/model")
                .await,
            Err(PoolCallError::Refused { .. })
        ));
        assert!(recorder
            .route_is_cooled("lab/model", "lab/model", 0)
            .await
            .is_err());
        assert!(recorder.account_reset("kimi", "acct-k").await.is_err());
        assert!(recorder.module_catalog().await.is_err());
        assert_eq!(routing.dials.load(Ordering::Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn public_timed_refusals_reach_the_wait_readers() {
        use crate::routing_wait::RoutingWait;
        let (recorder, _) = scripted(Err(RoutingCallError::Module {
            code: "no_route".into(),
            message: "all routes unavailable".into(),
            detail: Some(json!({"reason":"quota_or_cooldown","reset_at_ms":4_000_000_000_000_i64})),
        }));
        for error in [
            recorder.select_route(select_input()).await.unwrap_err(),
            recorder
                .select_route_preferred(select_input(), "lab/model")
                .await
                .unwrap_err(),
            recorder
                .select_route_reporting_pin(select_input())
                .await
                .unwrap_err(),
        ] {
            assert!(
                RoutingWait::select(&error, 1000, i64::MAX).is_some(),
                "{error}"
            );
        }
    }

    /// A transport failure drops the connection it happened on for every
    /// operation, account readings included, so each next request dials again.
    #[tokio::test]
    async fn a_transport_failure_drops_the_connection_for_every_operation() {
        let (recorder, routing) = scripted(Err(RoutingCallError::Transport(
            "outcome unknown: connection reset".into(),
        )));
        let error = recorder.account_reset("kimi", "acct-k").await.unwrap_err();
        assert_eq!(
            v1_select_refusal(&error).unwrap().code,
            RefusalCode::RoutingUnavailable
        );
        assert!(error.contains("outcome unknown: connection reset"));
        assert_eq!(
            recorder.record_cooldown(update()).await,
            Err("route.record_cooldown: outcome unknown: connection reset".into())
        );
        assert!(recorder.select_route(select_input()).await.is_err());
        assert!(recorder
            .pool_renew("kimi", "session", "lease", "credential")
            .await
            .is_err());
        assert!(recorder
            .model_reasoning_variants("kimi", "k2")
            .await
            .is_err());
        assert!(recorder.module_catalog().await.is_err());
        assert_eq!(routing.dials.load(Ordering::Relaxed), 6);

        *routing.reply.lock().unwrap() = Err(RoutingCallError::Module {
            code: "pin_unavailable".into(),
            message: "cooling down".into(),
            detail: Some(
                json!({"pin":"lab/route","reason":"cooldown","reset_at_ms":4_000_000_000_000_u64}),
            ),
        });
        assert_eq!(
            recorder.route_is_cooled("lab/route", "lab/route", 0).await,
            Ok(true)
        );
        assert_eq!(
            recorder.route_is_cooled("lab/route", "lab/route", 0).await,
            Ok(true)
        );
        assert_eq!(routing.dials.load(Ordering::Relaxed), 7);
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod v1_select_wire_tests {
    use super::*;
    include!("routing_replay_core_tests.rs");
    #[cfg(test)]
    use cortexkit_role_routing::capabilities::{
        SELECT_EXCLUDE_PROVIDERS, SELECT_HARNESS, SELECT_HOLD_CONTROL, SELECT_TASK_REF,
    };
    use cortexkit_role_routing::describe::ConsumerEntry;
    #[cfg(test)]
    use cortexkit_role_routing::errors::NoRouteReason;
    use cortexkit_role_routing::select::{parse_select_request_serving, RouteRef, RunnerRef};
    use std::sync::Mutex;

    /// Routing on one scripted connection: answers by method and records every
    /// request body it was sent.
    struct V1Routing {
        describe: Result<Vec<u8>, RoutingCallError>,
        select: Mutex<Vec<Result<Vec<u8>, RoutingCallError>>>,
        bodies: Mutex<Vec<Value>>,
    }

    impl RoutingLink for V1Routing {
        fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
            let body: Value = serde_json::from_slice(&body).unwrap();
            let reply = match body["method"].as_str().unwrap() {
                "role.describe" => self.describe.clone(),
                "route.select" | "route.account_status" => {
                    if body["method"] == "route.select" {
                        parse_select_request_serving(
                            &body["params"],
                            cortexkit_role_routing::capabilities::KNOWN,
                        )
                        .unwrap();
                        assert!(body["params"].get("targetAgent").is_none());
                        assert!(body["params"].get("project_root").is_none());
                    }
                    let mut select = self.select.lock().unwrap();
                    if select.len() > 1 {
                        select.remove(0)
                    } else {
                        select[0].clone()
                    }
                }
                "route.report" => {
                    cortexkit_role_routing::report::parse_report_request_serving(
                        &body["params"],
                        cortexkit_role_routing::capabilities::KNOWN,
                    )
                    .unwrap();
                    Ok(serde_json::to_vec(&json!({"result":{
                        "decision_id":body["params"]["decision_id"], "report_id":"cancelled", "outcome":body["params"]["outcome"]
                    }})).unwrap())
                }
                "route.model_fact" => Ok(serde_json::to_vec(&json!({"result":{
                    "known":true,"supportsVision":false,"contextWindow":128_000
                }}))
                .unwrap()),
                "route.select_panel" => Ok(serde_json::to_vec(&json!({"result":{
                    "decisionID":"replacement-panel","members":[],"runnerUp":[]
                }}))
                .unwrap()),
                ROUTE_SET_DECISION_OUTCOME_OP | ROUTE_RECORD_COOLDOWN_OP => {
                    Ok(serde_json::to_vec(&json!({"result": {"ok": true}})).unwrap())
                }
                other => panic!("unexpected routing method {other}"),
            };
            self.bodies.lock().unwrap().push(body);
            Box::pin(async move { reply })
        }

        fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
            Box::pin(async { Err(RoutingCallError::Transport("no catalog".into())) })
        }
    }

    struct V1Dialer(Arc<V1Routing>);

    impl RoutingDialer for V1Dialer {
        fn dial(&self) -> BoxFuture<'_, Result<Arc<dyn RoutingLink>, String>> {
            let link = Arc::clone(&self.0) as Arc<dyn RoutingLink>;
            Box::pin(async move { Ok(link) })
        }
    }

    pub(super) fn describe_reply() -> Vec<u8> {
        let mut description = RoleDescribe::new(vec![ConsumerEntry::new("athena", false)], true);
        for group in cortexkit_role_routing::capabilities::KNOWN {
            description = description.with_capability(*group);
        }
        description.ops.extend(
            cortexkit_role_routing::capabilities::OP_GROUPS
                .iter()
                .map(|(op, _)| (*op).to_owned()),
        );
        cortexkit_role_routing::wire::reply_body(&description).unwrap()
    }

    fn answer(provider: &str, model: &str, variant: Option<&str>) -> SelectAnswer {
        let mut route = RouteRef::new(provider, model);
        route.variant = variant.map(str::to_string);
        SelectAnswer::new(
            "dec_v1",
            route.clone(),
            RunnerRef::new("broca", route),
            200_000,
            32_000,
            1,
            "chosen",
        )
    }

    fn answer_reply(answer: &SelectAnswer) -> Vec<u8> {
        cortexkit_role_routing::wire::reply_body(answer).unwrap()
    }

    fn routing(
        describe: Result<Vec<u8>, RoutingCallError>,
        select: Vec<Result<Vec<u8>, RoutingCallError>>,
    ) -> (LazyRoutingCooldownRecorder, Arc<V1Routing>) {
        let routing = Arc::new(V1Routing {
            describe,
            select: Mutex::new(select),
            bodies: Mutex::new(Vec::new()),
        });
        let recorder =
            LazyRoutingCooldownRecorder::with_dialer(Arc::new(V1Dialer(Arc::clone(&routing))));
        (recorder, routing)
    }

    fn bodies(routing: &V1Routing, method: &str) -> Vec<Value> {
        routing
            .bodies
            .lock()
            .unwrap()
            .iter()
            .filter(|body| body["method"] == method)
            .cloned()
            .collect()
    }

    #[test]
    fn submit_tool_completion_needs_submit_tool_and_plans() {
        assert_eq!(
            CompletionKind::SubmitTool.harness_capabilities(),
            vec![HarnessCapability::SubmitTool, HarnessCapability::Plans],
        );
    }

    #[test]
    fn final_text_completion_needs_final_text_and_plans() {
        assert_eq!(
            CompletionKind::FinalText.harness_capabilities(),
            vec![HarnessCapability::FinalText, HarnessCapability::Plans],
        );
    }

    #[tokio::test]
    async fn harness_needs_are_sent_only_to_routing_that_advertises_them() {
        let mut input = broca_input();
        input.completion = Some(CompletionKind::SubmitTool);
        for supports_harness in [false, true] {
            let mut description: RoleDescribe =
                cortexkit_role_routing::wire::read_reply(&describe_reply()).unwrap();
            if !supports_harness {
                description
                    .capabilities
                    .retain(|group| group != SELECT_HARNESS_CAPABILITIES);
            }
            let (recorder, link) = routing(
                Ok(cortexkit_role_routing::wire::reply_body(&description).unwrap()),
                vec![Ok(answer_reply(&answer("openai", "test", None)))],
            );
            recorder.select_route(input.clone()).await.unwrap();
            let params = &bodies(&link, ROUTE_SELECT_OP)[0]["params"];
            let expected = supports_harness.then(|| json!(["submit_tool", "plans"]));
            assert_eq!(
                params["requirements"].get("harness_capabilities"),
                expected.as_ref()
            );
        }
    }

    #[test]
    fn harness_unavailable_is_an_untimed_no_route_refusal() {
        let vector: Value = serde_json::from_str(
            cortexkit_role_routing::vectors::ROUTE_SELECT_HARNESS_CAPABILITIES_JSON,
        )
        .unwrap();
        let body = &vector["refusals"]
            .as_array()
            .unwrap()
            .iter()
            .find(|case| case["name"] == "no_eligible_pair")
            .unwrap()["body"];
        let refusal: Refusal = serde_json::from_value(body.clone()).unwrap();
        let error = v1_select_refusal_error(&refusal);
        assert_eq!(
            v1_select_refusal(&error).unwrap().detail["missing"],
            body["detail"]["missing"]
        );
        assert!(broca_route_unavailable(&error)
            .contains("No runner and harness can host this kind of work"));
        assert!(readable_select_error(&error)
            .contains("No runner and harness can host this kind of work"));
        assert!(crate::routing_wait::RoutingWait::select(&error, 0, 60_000).is_none());
        assert!(crate::routing_wait::mason_selection_wait(&error, 0, 0).is_none());
    }

    pub fn pin_origin_recorder(
        supports_origin: bool,
        provider: &str,
        model: &str,
        tier: Option<cortexkit_role_routing::service_tier::ServiceTier>,
    ) -> (Arc<LazyRoutingCooldownRecorder>, impl Fn() -> Vec<Value>) {
        let mut description =
            cortexkit_role_routing::wire::read_reply::<RoleDescribe>(&describe_reply()).unwrap();
        if !supports_origin {
            description
                .capabilities
                .retain(|group| group != cortexkit_role_routing::capabilities::SELECT_PIN_ORIGIN);
        }
        let mut pinned = answer(provider, model, None)
            .with_pin_outcome(cortexkit_role_routing::select::PinOutcome::Pinned);
        if let Some(tier) = tier {
            pinned = pinned.with_service_tier_chosen(tier);
        }
        let (recorder, routing) = routing(
            Ok(cortexkit_role_routing::wire::reply_body(&description).unwrap()),
            vec![Ok(answer_reply(&pinned))],
        );
        (Arc::new(recorder), move || {
            bodies(&routing, ROUTE_SELECT_OP)
        })
    }

    #[tokio::test]
    async fn route_fact_stream_capability_tracks_valid_describe_and_cached_surface() {
        use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
        let scratch = ScratchDir::new("route-fact-describe");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "route-fact-describe",
                scratch.path().join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        assert!(!store.routing_reads_route_facts_from_stream());
        for enabled in [true, false] {
            let mut description =
                cortexkit_role_routing::wire::read_reply::<RoleDescribe>(&describe_reply())
                    .unwrap();
            description
                .capabilities
                .retain(|group| group != "route_fact_stream");
            if enabled {
                description.capabilities.push("route_fact_stream".into());
            }
            let (recorder, link) = routing(
                Ok(cortexkit_role_routing::wire::reply_body(&description).unwrap()),
                Vec::new(),
            );
            recorder.set_report_store(store.clone());
            let body = json!({"decision_id":"D","outcome":"completed"});
            recorder.report(&body).await.unwrap();
            assert_eq!(store.routing_reads_route_facts_from_stream(), enabled);
            store.set_routing_reads_route_facts_from_stream(!enabled);
            recorder.report(&body).await.unwrap();
            assert_eq!(store.routing_reads_route_facts_from_stream(), enabled);
            assert_eq!(bodies(&link, "role.describe").len(), 1);
        }
    }

    #[tokio::test]
    async fn report_requires_all_three_capabilities_and_describe_failures_remain_retryable() {
        for missing in ["report_usage_run_id", "report_outcomes", "observe_backoff"] {
            let mut description =
                cortexkit_role_routing::wire::read_reply::<RoleDescribe>(&describe_reply())
                    .unwrap();
            description.capabilities.retain(|group| group != missing);
            let (recorder, link) = routing(
                Ok(cortexkit_role_routing::wire::reply_body(&description).unwrap()),
                Vec::new(),
            );
            let body = json!({"decision_id":"D","outcome":"completed","usage":{"run_id":"R"}});
            for _ in 0..2 {
                let error = recorder.report(&body).await.unwrap_err();
                assert!(
                    matches!(error,ReportDeliveryError::Retryable(ref cause) if cause.contains("routing_unavailable")),
                    "{error:?}"
                );
            }
            assert!(
                bodies(&link, "route.report").is_empty(),
                "missing {missing}"
            );
            assert_eq!(bodies(&link, "role.describe").len(), 2);
        }
        let (recorder, link) = routing(
            Err(RoutingCallError::Transport("describe lost".into())),
            Vec::new(),
        );
        let error = recorder
            .report(&json!({"decision_id":"D","outcome":"completed"}))
            .await
            .unwrap_err();
        assert!(
            matches!(error,ReportDeliveryError::Retryable(ref cause) if cause.contains("routing_unavailable"))
        );
        assert!(bodies(&link, "route.report").is_empty());
    }

    #[tokio::test]
    async fn report_wire_uses_the_serving_parser_and_preserves_the_frozen_body() {
        let (recorder, link) = routing(Ok(describe_reply()), Vec::new());
        let body = json!({"decision_id":"D","outcome":"failed","runner_code":"provider_busy","usage":{"run_id":"R","input_tokens":3,"output_tokens":8,"reasoning_tokens":4}});
        recorder.report(&body).await.unwrap();
        recorder.report(&body).await.unwrap();
        assert_eq!(
            bodies(&link, "route.report"),
            vec![json!({"method":"route.report","params":body}); 2]
        );
        assert!(bodies(&link, ROUTE_SET_DECISION_OUTCOME_OP).is_empty());
        assert!(bodies(&link, ROUTE_RECORD_USAGE_OP).is_empty());
    }

    #[tokio::test]
    async fn cooldown_wire_preserves_each_core_wall_class_spelling() {
        use prefrontal_core::manager::rate_limit::{
            capture_rate_limit_signal, RateLimitSignalInput,
        };

        let (recorder, routing) = routing(Ok(describe_reply()), Vec::new());
        for (message, expected) in [
            ("quota exhausted", "quota"),
            ("insufficient credits", "billing"),
            ("too many requests", "transient"),
        ] {
            let signal = capture_rate_limit_signal(
                &RateLimitSignalInput {
                    body: Some(message.into()),
                    ..Default::default()
                },
                1_000,
            )
            .unwrap();
            recorder
                .record_cooldown(RouteCooldownUpdate {
                    route_key: "lab/route".into(),
                    capacity_key: "lab/route".into(),
                    credential_id: Some("opaque-account".into()),
                    cooldown_until: Some(signal.cooldown_until as f64),
                    quota_exhausted_until: signal.quota_exhausted_until.map(|until| until as f64),
                    wall_class: signal.quota_wall_class,
                    provider_wide: false,
                    increment_quota_error: false,
                    increment_failure: true,
                    last_error: Some(message.into()),
                })
                .await
                .unwrap();
            let sent = bodies(&routing, ROUTE_RECORD_COOLDOWN_OP);
            assert_eq!(sent.last().unwrap()["params"]["wallClass"], json!(expected));
        }
        assert_eq!(bodies(&routing, ROUTE_RECORD_COOLDOWN_OP).len(), 3);
    }

    /// A consult classify attempt's input: Broca, unpinned, athena.
    #[test]
    fn service_tier_v1_select_preserves_standard_pin_and_routing_fallback() {
        use cortexkit_role_routing::service_tier::ServiceTier;
        let mut input = broca_input();
        let baseline = serde_json::to_string(&v1_select_request(&input, true).unwrap()).unwrap();
        input.service_tier = Some(ServiceTier::Standard);
        assert!(serde_json::from_str::<Value>(&baseline)
            .unwrap()
            .get("service_tier")
            .is_none());
        assert_eq!(
            serde_json::to_value(&v1_select_request(&input, true).unwrap()).unwrap()
                ["service_tier"],
            "standard"
        );
        input.service_tier = Some(ServiceTier::Ultrafast);
        let request = v1_select_request(&input, true).unwrap();
        assert_eq!(
            serde_json::to_value(&request).unwrap()["service_tier"],
            "ultrafast"
        );
        let answer = answer("openai", "test", None).with_service_tier_chosen(ServiceTier::Fast);
        let selected = route_select_from_v1(&request, answer).unwrap();
        assert_eq!(
            selected.selected.prompt_params["service_tier_chosen"],
            "fast"
        );
    }

    pub(super) fn broca_input() -> RouteSelectInput {
        let mut input = RouteSelectInput {
            project_root: None,
            tier_consumer: None,
            service_tier: None,
            target_agent: "athena".into(),
            consumer: Some(prefrontal_core::module_name!(".athena").into()),
            executor: None,
            workload: Some("athena".into()),
            completion: None,
            pin: None,
            pin_origin: None,
            pin_fallback: None,
            requirements: json!({"iq": 69.5, "eq": 0}),
            available_models: vec!["host/model".into()],
            substrate: None,
            exclude_route_keys: vec!["failed/route".into(), "old/model/high".into()],
            required_capabilities: Some(json!({"vision": true, "minContext": 16_384.7})),
            subscription_keys: vec!["sub".into()],
            prefer_prompt_cache: false,
            task_id: Some("consult-1".into()),
            task_ref: Some("consult-1".into()),
            parent_session_id: Some("ses_parent".into()),
            send_id: Some("send-1".into()),
            concurrency_slots: Some(vec![ConcurrencySlotState {
                key: "p/m".into(),
                running: 1,
                limit: 2,
                queued: 0,
            }]),
        };
        input.run_on(WorkerSubstrate::Broca);
        input
    }

    #[test]
    fn every_broca_selection_uses_the_contract() {
        for pin in [
            None,
            Some(json!({"model":"p/m"})),
            Some(json!({"slot":"synthesizer"})),
        ] {
            let mut input = broca_input();
            input.pin = pin;
            input.pin_origin = Some(cortexkit_role_routing::select::PinOrigin::User);
            input.prefer_prompt_cache = true;
            let body = serde_json::to_value(v1_select_request(&input, true).unwrap()).unwrap();
            assert!(body.get("targetAgent").is_none());
            assert_eq!(body["prefer_prompt_cache"], true);
            assert!(body["settings"].is_object());
            assert_eq!(body.get("pin_origin").is_some(), body.get("pin").is_some());
        }
        let mut input = broca_input();
        input.substrate = Some(WorkerSubstrate::Opencode);
        let body = serde_json::to_value(v1_select_request(&input, true).unwrap()).unwrap();
        assert!(body.get("runners").is_none());
        for agent in ["oracle", "athena", "unknown", "none"] {
            input.consumer = None;
            input.target_agent = agent.into();
            assert_eq!(
                v1_select_refusal(&v1_select_request(&input, true).unwrap_err())
                    .unwrap()
                    .detail["consumer"],
                agent
            );
        }
    }

    #[tokio::test]
    async fn settings_use_only_the_public_nested_members() {
        let (recorder, routing) = routing(
            Ok(describe_reply()),
            vec![Ok(answer_reply(&answer("openai", "test", None)))],
        );
        let mut input = broca_input();
        input.project_root = Some("/unmapped".into());
        input.tier_consumer = Some("custom_tier".into());
        recorder.select_route(input).await.unwrap();
        let body = &bodies(&routing, ROUTE_SELECT_OP)[0]["params"];
        assert_eq!(body["settings"], json!({"tier_consumer":"custom_tier"}));
        for key in ["project_root", "workspace_root", "tier_consumer"] {
            assert!(body.get(key).is_none());
        }
    }

    /// The v1 body names only routing/v1 members: no `targetAgent`, and none
    /// of the older members (host model list, workload, task link,
    /// subscription keys, prompt-cache preference). Routing's own validator
    /// accepts it.
    #[tokio::test]
    async fn a_v1_selection_sends_no_target_agent_or_older_member() {
        let (recorder, routing) = routing(
            Ok(describe_reply()),
            vec![Ok(answer_reply(&answer("prov", "model-a", Some("high"))))],
        );
        let selection = recorder.select_route(broca_input()).await.unwrap();
        let selects = bodies(&routing, "route.select");
        assert_eq!(selects.len(), 1);
        let params = &selects[0]["params"];
        assert_eq!(
            params,
            &json!({
                "consumer": prefrontal_core::module_name!(".athena"),
                "requirements": {
                    "iq": 70,
                    "context_window": 16_384,
                    "modalities": ["image"],
                },
                "exclude": ["failed/route", "old/model/high", "old/model"],
                "settings": {},
                "task_ref": "consult-1",
                "correlation_id": "send-1",
                "concurrency_slots": [{"key": "p/m", "running": 1, "limit": 2, "queued": 0}],
            })
        );
        parse_select_request_serving(params, cortexkit_role_routing::capabilities::KNOWN)
            .expect("routing/v1 accepts the body");
        assert_eq!(selection.decision_surface, DecisionSurface::V1);
        assert_eq!(selection.decision_id, "dec_v1");
        assert_eq!(selection.selected.route_key, "prov/model-a");
        assert_eq!(selection.selected.capacity_key, "prov/model-a");
        assert_eq!(
            selection.selected.prompt_params,
            json!({"providerID": "prov", "modelID": "model-a", "variant": "high",
                   "runner_model": {"provider": "prov", "model": "model-a", "variant": "high"},
                   "expires_at_ms": 1,
                   "runner": {"module": "broca", "provider": "prov", "model": "model-a", "variant": "high"}})
        );
        let runner = selection.selected.broca_runner().unwrap();
        assert_eq!(runner.variant.as_deref(), Some("high"));
    }

    #[tokio::test]
    async fn gather_consumer_reaches_routing_without_changing_other_selection_fields() {
        let (recorder, routing) = routing(
            Ok(describe_reply()),
            vec![Ok(answer_reply(&answer("prov", "model-a", Some("high"))))],
        );
        let mut input = broca_input();
        let mut expected = public_select_body(input.clone());
        input.consumer = Some(prefrontal_core::module_name!(".athena.gather").into());
        expected["consumer"] = json!(prefrontal_core::module_name!(".athena.gather"));
        recorder.select_route(input).await.unwrap();
        let selects = bodies(&routing, "route.select");
        assert_eq!(selects.len(), 1);
        assert_eq!(selects[0]["params"], expected);
        parse_select_request_serving(
            &selects[0]["params"],
            cortexkit_role_routing::capabilities::KNOWN,
        )
        .expect("routing/v1 accepts the gather consumer");
    }

    #[tokio::test]
    async fn missing_task_ref_group_does_not_drop_task_identity_or_select() {
        let mut description: Value = serde_json::from_slice(&describe_reply()).unwrap();
        description["result"]["capabilities"]
            .as_array_mut()
            .unwrap()
            .retain(|g| g != SELECT_TASK_REF);
        let (recorder, routing) =
            routing(Ok(serde_json::to_vec(&description).unwrap()), Vec::new());
        assert!(
            v1_select_refusal(&recorder.select_route(broca_input()).await.unwrap_err()).is_some()
        );
        assert!(bodies(&routing, ROUTE_SELECT_OP).is_empty());
    }

    #[tokio::test]
    async fn a_router_declaring_select_task_ref_receives_the_task_across_sends() {
        let describe: RoleDescribe =
            cortexkit_role_routing::wire::read_reply(&describe_reply()).unwrap();
        let describe = describe.with_capability(SELECT_TASK_REF);
        let (recorder, routing) = routing(
            Ok(cortexkit_role_routing::wire::reply_body(&describe).unwrap()),
            vec![Ok(answer_reply(&answer("prov", "model-a", None)))],
        );
        let mut input = broca_input();
        recorder.select_route(input.clone()).await.unwrap();
        input.send_id = Some("send-2".into());
        recorder.select_route(input.clone()).await.unwrap();
        input.task_ref = None;
        recorder.select_route(input).await.unwrap();
        let selects = bodies(&routing, "route.select");
        assert_eq!(selects.len(), 3);
        for (select, send_id) in selects[..2].iter().zip(["send-1", "send-2"]) {
            let params = &select["params"];
            assert_eq!(params["task_ref"], "consult-1");
            assert_eq!(params["correlation_id"], send_id);
            parse_select_request_serving(params, cortexkit_role_routing::capabilities::KNOWN)
                .unwrap();
        }
        assert!(selects[2]["params"].get("task_ref").is_none());
        assert_eq!(bodies(&routing, "role.describe").len(), 1);
    }

    #[test]
    fn task_refs_require_one_to_128_printable_ascii_bytes_without_truncation() {
        let mut input = broca_input();
        let printable: String = (0x21u8..=0x7e).map(char::from).collect();
        for task_ref in ["!".into(), "~".repeat(128), printable] {
            input.task_ref = Some(task_ref.clone());
            let body = serde_json::to_value(v1_select_request(&input, true).unwrap()).unwrap();
            assert_eq!(body["task_ref"], task_ref);
            parse_select_request_serving(&body, cortexkit_role_routing::capabilities::KNOWN)
                .unwrap();
        }
        for invalid in [
            "".into(),
            "x".repeat(129),
            "a b".into(),
            "\n".into(),
            "\u{7f}".into(),
            "é".into(),
        ] {
            input.task_ref = Some(invalid);
            for supports_task_ref in [true, false] {
                let body =
                    serde_json::to_value(v1_select_request(&input, supports_task_ref).unwrap())
                        .unwrap();
                assert!(body.get("task_ref").is_none(), "{body}");
            }
        }
    }

    #[tokio::test]
    async fn typed_provider_error_survives_episode_outcome_wire() {
        let (recorder, routing) = routing(Ok(describe_reply()), vec![]);
        let provider = provider_error_outcome(&json!({
            "class":"transient", "provider_code":"server_is_overloaded",
            "credential_id":"chatgpt:openai:gmail",
        }))
        .unwrap();
        recorder
            .set_decision_outcome_with_provider(
                "transient-decision",
                RouteOutcome::SessionError,
                Some("opaque diagnostic without classification fields".into()),
                provider,
            )
            .await
            .unwrap();
        let reports = bodies(&routing, ROUTE_SET_DECISION_OUTCOME_OP);
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0]["params"]["outcome"], "session_error");
        assert_eq!(
            reports[0]["params"]["providerOutcome"]["errorClass"],
            "transient"
        );
        assert_eq!(
            reports[0]["params"]["providerOutcome"]["providerCode"],
            "server_is_overloaded"
        );
        assert_eq!(
            reports[0]["params"]["lastError"],
            "opaque diagnostic without classification fields"
        );
    }

    #[tokio::test]
    async fn a_v1_workers_account_limit_reports_structured_reset_on_the_episode_outcome_wire() {
        let (recorder, routing) = routing(
            Ok(describe_reply()),
            vec![Ok(answer_reply(&answer(
                "opencode-go",
                "deepseek-v4.1-flash",
                None,
            )))],
        );
        let mut input = broca_input();
        input.consumer = Some(prefrontal_core::module_name!(".mason").into());
        let selection = recorder.select_route(input).await.unwrap();
        assert_eq!(selection.decision_surface, DecisionSurface::V1);
        let now = 1_793_149_650_000;
        let reset: i64 = 1_793_577_600_829;
        let quota = crate::llm_runner_consumer::broca_quota_exhaustion(
            &json!({
                "class": "transient", "provider_code": "account_limit_exhausted",
                "status": 429, "account_ref": "apikey:opencode-go",
                "credential_id": "apikey:opencode-go", "resets_at_ms": reset,
                "message": "Go usage limit exceeded",
            }),
            now,
        )
        .unwrap();
        recorder
            .set_decision_outcome_with_provider(
                &selection.decision_id,
                RouteOutcome::Interrupted,
                Some(quota.describe()),
                quota.provider_outcome().unwrap(),
            )
            .await
            .unwrap();
        let reports = bodies(&routing, ROUTE_SET_DECISION_OUTCOME_OP);
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0]["params"]["decisionID"], selection.decision_id);
        assert_eq!(reports[0]["params"]["outcome"], "interrupted");
        assert_eq!(
            reports[0]["params"]["providerOutcome"],
            json!({"accountRef": "apikey:opencode-go", "credentialId": "apikey:opencode-go",
                "resetsAtMs": reset})
        );
        assert!(bodies(&routing, "route.report").is_empty());
        assert!(bodies(&routing, ROUTE_RECORD_COOLDOWN_OP).is_empty());
    }

    /// `role.describe` is read once per connection, never per selection, and
    /// again on the connection that replaces one a transport failure dropped.
    #[tokio::test]
    async fn role_describe_is_read_once_per_connection() {
        let (recorder, routing) = routing(
            Ok(describe_reply()),
            vec![
                Ok(answer_reply(&answer("prov", "m", None))),
                Ok(answer_reply(&answer("prov", "m", None))),
                Err(RoutingCallError::Transport("connection reset".into())),
                Ok(answer_reply(&answer("prov", "m", None))),
            ],
        );
        recorder.select_route(broca_input()).await.unwrap();
        recorder.select_route(broca_input()).await.unwrap();
        assert_eq!(bodies(&routing, "role.describe").len(), 1);
        assert!(recorder.select_route(broca_input()).await.is_err());
        recorder.select_route(broca_input()).await.unwrap();
        assert_eq!(bodies(&routing, "role.describe").len(), 2);
        assert_eq!(bodies(&routing, "route.select").len(), 4);
        let surface = recorder.connection.surface.lock().unwrap().clone().unwrap();
        assert!(
            surface.v1.unwrap().description.serves(SELECT_HOLD_CONTROL),
            "the declaration is recorded"
        );
    }

    #[tokio::test]
    async fn pins_cache_and_capacity_preference_use_public_members() {
        use cortexkit_role_routing::select::PinOutcome;
        let pinned = answer("openai", "test", Some("high")).with_pin_outcome(PinOutcome::Pinned);
        let (recorder, routing) = routing(Ok(describe_reply()), vec![Ok(answer_reply(&pinned))]);
        let mut input = broca_input();
        input.pin = Some(json!({"model":"openai/test","variant":"high"}));
        input.pin_fallback = Some("none".into());
        input.prefer_prompt_cache = true;
        let selected = recorder
            .select_route_preferred(input, "openai/test")
            .await
            .unwrap();
        assert_eq!(selected.selected.model["variant"], "high");
        let body = &bodies(&routing, ROUTE_SELECT_OP)[0]["params"];
        assert_eq!(body["pin"], "openai/test:high");
        assert!(body.get("pin_fallback").is_none());
        assert_eq!(body["prefer"], json!(["openai/test"]));
        assert_eq!(body["prefer_prompt_cache"], true);
        assert_eq!(bodies(&routing, ROUTE_SELECT_OP).len(), 1);
    }

    #[tokio::test]
    async fn invalid_discovery_never_falls_back_to_the_older_select() {
        for describe in [
            Ok(b"{}".to_vec()),
            Ok(serde_json::to_vec(&json!({"result":{}})).unwrap()),
            Err(RoutingCallError::Transport("lost".into())),
            Err(RoutingCallError::Module {
                code: "unknown_method".into(),
                message: "role.describe".into(),
                detail: None,
            }),
        ] {
            let (recorder, routing) = routing(describe, Vec::new());
            let error = recorder.select_route(broca_input()).await.unwrap_err();
            assert_eq!(
                v1_select_refusal(&error).unwrap().code,
                RefusalCode::RoutingUnavailable
            );
            assert!(bodies(&routing, ROUTE_SELECT_OP).is_empty());
        }
    }

    /// A v1 refusal reaches the caller with its typed detail, so the time
    /// routing named survives, and is never retried on the older op.
    #[tokio::test]
    async fn a_v1_refusal_keeps_its_typed_detail_and_is_the_answer() {
        let (recorder, routing) = routing(
            Ok(describe_reply()),
            vec![Err(RoutingCallError::Module {
                code: "no_route".into(),
                message: "no route meets the request: quota_or_cooldown".into(),
                detail: Some(
                    json!({"reason": "quota_or_cooldown", "reset_at_ms": 1_800_000_000_000_u64}),
                ),
            })],
        );
        let error = recorder.select_route(broca_input()).await.unwrap_err();
        assert!(
            error.starts_with("route.select handler error no_route: no route meets the request"),
            "{error}"
        );
        let refusal = v1_select_refusal(&error).unwrap();
        assert_eq!(
            refusal,
            Refusal::no_route(NoRouteReason::QuotaOrCooldown, Some(1_800_000_000_000))
        );
        assert_eq!(refusal.wait_until_ms(), Some(1_800_000_000_000));
        assert_eq!(
            bodies(&routing, "route.select").len(),
            1,
            "no second selection"
        );
        assert!(v1_select_refusal(
            "route.select handler error quota_or_cooldown_exhausted: walled"
        )
        .is_none());
    }

    #[tokio::test]
    async fn large_no_route_launch_refusal_names_deciding_walls_under_one_kib() {
        let mut rejected = Vec::new();
        for (reason, count) in [
            ("unscored_awaiting_placement", 554),
            ("excluded_by_operator", 156),
            ("deprecated_upstream", 105),
            ("no_eligible_account", 10),
        ] {
            for i in 0..count {
                rejected.push(json!({
                    "routeKey": format!("catalog/{reason}-model-{i}"),
                    "reason": reason,
                    "detail": "catalog admission fence; retained in the recorded routing decision"
                }));
            }
        }
        let deciding = [
            (
                "openai/gpt-6.1-sol",
                "quota_exhausted",
                Some(1_793_774_100_000_u64),
            ),
            (
                "anthropic/claude-opus",
                "cooldown_active",
                Some(1_793_774_160_000),
            ),
            (
                "google/gemini-pro",
                "backoff_active",
                Some(1_793_774_220_125),
            ),
            ("xai/grok-4.7", "excluded_by_operator", None),
            ("openai/gpt-6.1", "credential_unentitled", None),
        ];
        for (key, reason, _) in deciding {
            rejected.push(
                json!({"routeKey": key, "reason": reason, "detail": "full diagnostic detail"}),
            );
        }
        let mut grouped = std::collections::BTreeMap::<&str, Vec<&Value>>::new();
        for route in &rejected {
            grouped
                .entry(route["reason"].as_str().unwrap())
                .or_default()
                .push(route);
        }
        let groups = grouped.into_iter().map(|(reason, routes)| {
            let adequate = deciding.iter().filter(|(_, cause, _)| *cause == reason)
                .map(|(key, _, reset)| json!({"routeKey": key, "resetAtMs": reset})).collect::<Vec<_>>();
            json!({"reason": reason, "count": routes.len(), "routes": routes, "adequateRoutes": adequate})
        }).collect::<Vec<_>>();
        let detail = json!({"reason": "quota_or_cooldown", "reset_at_ms": 1_793_774_100_000_u64,
            "rejected": rejected, "blockingCauses": groups});
        let (recorder, _) = routing(Ok(describe_reply()), vec![Err(RoutingCallError::Module {
            code: "no_route".into(),
            message: "no route meets the request: quota_or_cooldown: no admissible model route for requirements".into(),
            detail: Some(detail.clone()),
        })]);
        let error = recorder.select_route(broca_input()).await.unwrap_err();
        let refusal = broca_route_unavailable(&error);
        assert!(
            refusal.len() < 1024,
            "launch refusal is {} bytes",
            refusal.len()
        );
        assert_eq!(
            refusal.lines().next(),
            Some("broca_route_unavailable: no_route: Every model that meets the request is out of quota or cooling down.")
        );
        // Four models fit. The one that is switched off is left out first.
        for expected in [
            "Out of quota: gpt-6.1-sol.",
            "Cooling down after errors: claude-opus.",
            "Waiting before another attempt: gemini-pro.",
            "No sign-in with access: gpt-6.1.",
            "Launch it again after 2026-11-04T06:35:00Z, or lower iq now.",
        ] {
            assert!(refusal.contains(expected), "missing {expected}: {refusal}");
        }
        assert!(!refusal.contains("catalog/"));
        assert!(!refusal.contains("full diagnostic detail"));
        assert!(!refusal.contains("others"));
        // A sidekick answer still carries per-route timing on one line.
        let readable = readable_select_error(&error);
        assert!(
            readable.len() < 1024,
            "sidekick cause is {} bytes",
            readable.len()
        );
        assert!(
            readable.starts_with("no model route was available ("),
            "{readable}"
        );
        for expected in [
            "openai/gpt-6.1-sol: quota wall, next check 2026-11-04T06:35:00Z",
            "xai/grok-4.7: used only when named (routing settings); ",
            "825 others: 554 unscored",
        ] {
            assert!(
                readable.contains(expected),
                "missing {expected}: {readable}"
            );
        }
        assert!(
            !readable.contains('\n') && !readable.contains("routing_v1_refusal"),
            "{readable}"
        );
        assert_eq!(
            json!(v1_select_refusal(&error).unwrap().detail),
            detail,
            "internal typed refusal keeps every detail"
        );
        assert_eq!(detail["rejected"].as_array().unwrap().len(), 830);
    }

    #[test]
    fn sidekick_cause_names_few_adequate_routes_and_counts_the_rest() {
        // Routing settings switching off 140 models that would meet the demand
        // must not bury the one route whose reset says when a retry can work.
        let excluded = (0..140)
            .map(|n| json!({"routeKey": format!("p/excluded-{n:03}")}))
            .collect::<Vec<_>>();
        let mut refusal = Refusal::no_route(NoRouteReason::QuotaOrCooldown, None);
        refusal.detail.insert(
            "blockingCauses".into(),
            json!([
                {"reason": "excluded_by_operator", "count": 140, "adequateRoutes": excluded},
                {"reason": "quota_wall", "count": 3, "adequateRoutes": [
                    {"routeKey": "openai/gpt-6-luna", "resetAtMs": 1_797_961_137_000_u64}
                ]}
            ]),
        );
        let readable = readable_select_error(&v1_select_refusal_error(&refusal));
        assert!(readable.len() < 600, "{} bytes: {readable}", readable.len());
        assert!(
            readable.starts_with(
                "no model route was available (openai/gpt-6-luna: quota wall, next check 2026-12-22T"
            ),
            "{readable}"
        );
        assert!(
            readable.contains("p/excluded-003: used only when named (routing settings); "),
            "{readable}"
        );
        assert!(!readable.contains("p/excluded-004"), "{readable}");
        assert!(
            readable.contains("; 136 more that meet the request: 136 used only when named (routing settings); 2 others: 2 quota wall)"),
            "{readable}"
        );
    }

    #[test]
    fn launch_refusal_omits_older_rejections_without_guessing_adequacy() {
        let mut refusal = Refusal::no_route(NoRouteReason::AllInadequate, None);
        refusal.detail.insert(
            "rejected".into(),
            json!([
                {"routeKey": "p/weak", "reason": "excluded_by_operator", "detail": "do not inline"},
                {"routeKey": "p/unscored", "reason": "unscored_awaiting_placement"}
            ]),
        );
        assert_eq!(
            broca_route_unavailable(&v1_select_refusal_error(&refusal)),
            "broca_route_unavailable: no_route: No model meets the requested iq and eq."
        );
        assert_eq!(
            broca_route_unavailable("route.select: disconnected"),
            "broca_route_unavailable: route.select: disconnected"
        );
        assert_eq!(
            readable_select_error("route.select: disconnected"),
            "route.select: disconnected"
        );
    }

    #[tokio::test]
    async fn consumer_not_owned_never_changes_the_selection_protocol() {
        let refusal = RoutingCallError::Module {
            code: "consumer_not_owned".into(),
            message: "not owned".into(),
            detail: None,
        };
        let (recorder, routing) = routing(Ok(describe_reply()), vec![Err(refusal)]);
        for _ in 0..2 {
            assert!(recorder.select_route(broca_input()).await.is_err());
        }
        let sent = bodies(&routing, ROUTE_SELECT_OP);
        assert_eq!(sent.len(), 2);
        assert!(sent
            .iter()
            .all(|body| body["params"].get("targetAgent").is_none()));
    }

    #[test]
    fn a_key_pool_answer_carries_its_credential_and_pool_to_broca() {
        let request = v1_select_request(&broca_input(), false).unwrap();
        let mut pooled = answer("anthropic-platform", "claude", None);
        pooled.runner.model = RouteRef::new("anthropic", "claude");
        pooled.runner.auth = Some(cortexkit_role_routing::select::RunnerAuth {
            pool: Some("anthropic-platform".into()),
            credential_id: Some("apikey:anthropic:work".into()),
        });
        let selection = route_select_from_v1(&request, pooled).unwrap();
        let runner = selection.selected.broca_runner().unwrap();
        assert_eq!(runner.provider, "anthropic");
        assert_eq!(runner.pool.as_deref(), Some("anthropic-platform"));
        assert_eq!(
            runner.pinned_credential_id().as_deref(),
            Some("apikey:anthropic:work")
        );
        assert_eq!(selection.selected.route_key, "anthropic-platform/claude");
    }

    #[test]
    fn an_answer_core_did_not_ask_for_is_refused() {
        let request = v1_select_request(&broca_input(), false).unwrap();
        let mut elsewhere = answer("prov", "m", None);
        elsewhere.runner.module = "other-runner".into();
        elsewhere.runner.harness = Some("other-harness".into());
        assert!(route_select_from_v1(
            &request
                .clone()
                .with_runners(vec![BROCA_RUNNER_MODULE.into()]),
            elsewhere.clone(),
        )
        .unwrap_err()
        .contains("not one of the request's runners"));
        let selected = route_select_from_v1(&request, elsewhere).unwrap();
        let placement = selected.selected.broca_runner().unwrap().placement();
        assert_eq!(placement.module, "other-runner");
        assert_eq!(placement.harness, "other-harness");
        let excluded = answer("failed", "route", None);
        assert!(route_select_from_v1(&request, excluded)
            .unwrap_err()
            .contains("exclude"));
    }

    #[test]
    fn a_tier_from_routing_settings_is_accepted_but_a_requested_cap_holds() {
        use cortexkit_role_routing::service_tier::ServiceTier;
        let request = v1_select_request(&broca_input(), false).unwrap();
        assert!(request.service_tier.is_none());
        // No tier asked: routing chose fast from its own settings.
        let fast = answer("prov", "m", None).with_service_tier_chosen(ServiceTier::Fast);
        let selection = route_select_from_v1(&request, fast).unwrap();
        assert_eq!(selection.selected.route_key, "prov/m");
        // An unrecognised tier is still refused.
        let mut unknown = answer("prov", "m", None);
        unknown.service_tier_chosen = Some("warp".into());
        assert!(route_select_from_v1(&request, unknown)
            .unwrap_err()
            .contains("service_tier_chosen"));
        // A tier the caller asked for still caps the answer.
        let capped = request.clone().with_service_tier(ServiceTier::Fast);
        let upgraded = answer("prov", "m", None).with_service_tier_chosen(ServiceTier::Ultrafast);
        assert!(route_select_from_v1(&capped, upgraded)
            .unwrap_err()
            .contains("service_tier_chosen"));
    }

    #[cfg(test)]
    fn describe_reply_excluding_providers() -> Vec<u8> {
        describe_reply()
    }

    /// A provider core excludes as a whole (a work item's policy refusal
    /// records its bare id) goes to a router declaring
    /// `select_exclude_providers` as `exclude_providers`, beside the
    /// route-key `exclude`, in the one selection routing answers.
    #[tokio::test]
    async fn a_provider_exclusion_goes_out_as_exclude_providers_in_one_selection() {
        let (recorder, routing) = routing(
            Ok(describe_reply_excluding_providers()),
            vec![Ok(answer_reply(&answer("openai", "gpt-6.1-sol", None)))],
        );
        let mut input = broca_input();
        input.exclude_route_keys = vec!["anthropic".into(), "failed/route".into()];
        let selection = recorder.select_route(input).await.unwrap();
        assert_eq!(selection.decision_surface, DecisionSurface::V1);
        assert_eq!(selection.selected.route_key, "openai/gpt-6.1-sol");
        let selects = bodies(&routing, "route.select");
        assert_eq!(selects.len(), 1, "{selects:?}");
        let params = &selects[0]["params"];
        assert_eq!(params["exclude"], json!(["failed/route"]), "{params}");
        assert_eq!(
            params["exclude_providers"],
            json!(["anthropic"]),
            "{params}"
        );
        parse_select_request_serving(params, cortexkit_role_routing::capabilities::KNOWN)
            .expect("routing/v1 accepts the body");
    }

    #[tokio::test]
    async fn missing_provider_exclusion_group_sends_no_selection() {
        let mut description: Value = serde_json::from_slice(&describe_reply()).unwrap();
        description["result"]["capabilities"]
            .as_array_mut()
            .unwrap()
            .retain(|g| g != SELECT_EXCLUDE_PROVIDERS);
        let (recorder, routing) =
            routing(Ok(serde_json::to_vec(&description).unwrap()), Vec::new());
        let mut input = broca_input();
        input.exclude_route_keys.push("anthropic".into());
        assert!(recorder.select_route(input).await.is_err());
        assert!(bodies(&routing, ROUTE_SELECT_OP).is_empty());
    }

    /// Where the older op refuses a mason with no demand, core refuses
    /// before sending: routing/v1 would accept a zero demand.
    #[tokio::test]
    async fn a_mason_without_demand_is_refused_before_any_send() {
        let (recorder, routing) = routing(Ok(describe_reply()), vec![]);
        for consumer in [prefrontal_core::module_name!(".mason"), "mason"] {
            let mut input = broca_input();
            input.consumer = Some(consumer.into());
            input.target_agent = "mason".into();
            input.requirements = json!({"iq": 0, "eq": 0});
            let error = recorder.select_route(input).await.unwrap_err();
            assert!(
                error.contains("mason requires explicit model_requirements"),
                "{consumer}: {error}"
            );
        }
        assert!(bodies(&routing, "route.select").is_empty());
    }

    #[test]
    fn stored_records_without_a_surface_are_legacy() {
        assert_eq!(
            DecisionSurface::of_record(&json!({"decisionID": "d"})),
            DecisionSurface::Legacy
        );
        assert_eq!(
            DecisionSurface::of_record(&json!({"decisionID": "d", "decisionSurface": "v1"})),
            DecisionSurface::V1
        );
        assert_eq!(
            serde_json::to_value(DecisionSurface::V1).unwrap(),
            json!("v1")
        );
        assert_eq!(
            serde_json::to_value(DecisionSurface::Legacy).unwrap(),
            json!("legacy")
        );
    }

    /// The e2e rig's routing stand-in answers core's v1 body in the v1 shape
    /// core decodes, answers the older op as before, and refuses a v1 body
    /// that still names `targetAgent`.
    #[tokio::test]
    async fn the_rig_stand_in_answers_v1_and_refuses_a_v1_body_naming_target_agent() {
        let request = v1_select_request(&broca_input(), false).unwrap();
        let params = serde_json::to_value(&request).unwrap();
        let reply = routing_fixture_contracts::route_select_answer(&params, Some("high")).unwrap();
        let (recorder, _routing) = routing(
            Ok(serde_json::to_vec(&routing_fixture_contracts::role_describe_reply()).unwrap()),
            vec![Ok(serde_json::to_vec(&reply).unwrap())],
        );
        let selection = recorder.select_route(broca_input()).await.unwrap();
        assert_eq!(selection.selected.route_key, "mock/classifier");
        assert_eq!(selection.decision_surface, DecisionSurface::V1);
        let mut half = params.clone();
        half["targetAgent"] = json!("athena");
        let refusal = routing_fixture_contracts::route_select_answer(&half, None).unwrap_err();
        assert_eq!(refusal.code, RefusalCode::InvalidRequest);
        assert_eq!(refusal.detail["field"], "targetAgent");
        let legacy = json!({"targetAgent":"athena"});
        assert_eq!(
            routing_fixture_contracts::route_select_answer(&legacy, None).unwrap(),
            routing_fixture_contracts::route_select_reply(None)
        );
    }
}

fn candidate_multiplier(value: &Value, route: &str) -> Option<f64> {
    match value {
        Value::Object(map) => {
            if map
                .get("routeKey")
                .or_else(|| map.get("route_key"))
                .and_then(Value::as_str)
                == Some(route)
            {
                if let Some(m) = value
                    .pointer("/objective/taskPricing/valueMultiplier")
                    .and_then(Value::as_f64)
                {
                    return Some(m);
                }
            }
            map.values().find_map(|v| candidate_multiplier(v, route))
        }
        Value::Array(values) => values.iter().find_map(|v| candidate_multiplier(v, route)),
        _ => None,
    }
}
