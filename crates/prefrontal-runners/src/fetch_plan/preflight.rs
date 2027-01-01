//! The preflight caller and the manifest cache.
//!
//! A tool provider's preflight is its `tool.catalog` answered with no
//! composition: the tool names and capability tags it would serve for a
//! preset and params, without seeing its peers. Core composes the session
//! from these manifests before any worktree exists or any model call is
//! spent.
//!
//! - **Bounded.** Each preflight has a short deadline ([`PREFLIGHT_DEADLINE`]).
//!   On a timeout core keeps the last manifest it had for the key and
//!   retries on the next use, so a slow provider never holds up a launch that
//!   already has a manifest.
//! - **The cache key** is the module, `cwd`, preset and params, the machine
//!   id from `HelloAck` and the consumer profile. Trust never enters it, nor
//!   a self-declared module version.
//! - **Invalidation.** Every new spawn of a module, learnt from
//!   `supervisor.spawn_subscribe`, marks that module's manifests stale: the
//!   next use preflights again. A gap in the spawn cursor (another daemon
//!   incarnation, a skipped sequence number, or a stream that ended) marks
//!   every manifest stale. A stale manifest is never served as current; it is
//!   kept only as the "last manifest" a timeout falls back to.
//! - **Routes.** Preflight binds the same project root as the plan fetch, so
//!   project-local tool policy applies to both. The CK data home is storage,
//!   not a project root, and must never be opened as a project by a provider.

use prefrontal_core::held_memory::HeldBytes;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

pub const CONFINE_PARAM: &str = "confine";
pub const CONFINE_REQUIRES_SCOPED_WORKER: &str = "confine_requires_scoped_worker";
pub const CONFINE_REQUIRES_SCOPED_WORKER_MESSAGE: &str =
    "params.confine requires a scoped worker with an authenticated principal";
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cortexkit_role_tool_provider::catalog::{CapabilityGuide, SystemTextAnswer};
use cortexkit_role_tool_provider::describe::RoleDescribe;
use cortexkit_role_tool_provider::{CATALOG_MODEL, CATALOG_TOOLS, CATALOG_TOOLS_OMIT};
use serde_json::{json, Map, Value};

use super::plan::ComposedTool;
use super::provider::ProviderObservation;

/// Wire timeout for one preflight request. A provider can spend up to five
/// seconds waiting for project settings before it answers `tool.catalog`.
pub const PREFLIGHT_DEADLINE: Duration = Duration::from_secs(6);

/// The consumer profile core preflights as: the manifest a provider returns
/// may differ per consumer, never within one.
pub const CONSUMER_PROFILE: &str = prefrontal_core::module_name!("/broca");

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CacheKey {
    pub module: String,
    /// The bound project root; project-local disabled-tools policy changes the catalog.
    pub cwd: PathBuf,
    pub preset: String,
    /// The params' RFC 8785 bytes, so equal params in any key order share an
    /// entry.
    pub params: String,
    pub machine_id: String,
    pub consumer_profile: String,
    /// Text fetches and tool fetches resolve different catalog requests.
    pub system_text: bool,
    /// Template-bearing catalogs must not share approvals with legacy requests.
    pub notice_templates: bool,
    inventory_guides: bool,
}
prefrontal_core::held_bytes!(CacheKey {
    module,
    cwd,
    preset,
    params,
    machine_id,
    consumer_profile
});

/// One provider's preflight answer, as core uses it.
#[derive(Debug, Clone, PartialEq)]
pub struct Manifest {
    /// The tools in the provider's catalog order.
    pub tools: Vec<ComposedTool>,
    /// The served definitions, retained for inline tools whose execution is relayed.
    pub catalog_tools: Vec<Value>,
    /// The answer's `catalog_digest`, when it gave one.
    pub catalog_digest: Option<String>,
    pub generation: Option<Value>,
    /// Presets declared by the provider's default catalog.
    pub presets: Vec<String>,
    pub system_text: Option<SystemTextAnswer>,
    pub notice_templates: Vec<cortexkit_role_llm_runner::delivery_order::Template>,
    pub capability_guides: BTreeMap<String, CapabilityGuide>,
    /// Names from the request's `params.tools` that the provider left out
    /// because it no longer serves them, in request order. Only a request that
    /// sent `params.tools_missing: "omit"` can get a non-empty list.
    pub omitted: Vec<String>,
}

impl prefrontal_core::held_memory::HeldBytes for Manifest {
    fn held_bytes(&self, meter: &mut prefrontal_core::held_memory::Meter) -> usize {
        // The guides are a few names per capability, so they are left out.
        let templates: usize = self
            .notice_templates
            .iter()
            .map(prefrontal_core::held_memory::serialized_bytes)
            .sum();
        self.tools.held_bytes(meter)
            + self.catalog_tools.held_bytes(meter)
            + self.catalog_digest.held_bytes(meter)
            + self.generation.held_bytes(meter)
            + self.presets.held_bytes(meter)
            + self
                .system_text
                .as_ref()
                .map_or(0, prefrontal_core::held_memory::serialized_bytes)
            + templates
    }
}

/// The `tool.catalog` param that tells a provider what to do with a name in
/// `params.tools` it does not serve.
pub const TOOLS_MISSING_PARAM: &str = "tools_missing";
/// The only `tools_missing` value: leave unserved names out of the reply and
/// list them in its `omitted` member instead of refusing the whole request.
pub const TOOLS_MISSING_OMIT: &str = "omit";

/// Ask the provider to leave out names in `params.tools` that it no longer
/// serves, when `omit` says it accepts that (its `role.describe` advertises
/// `tool-catalog-tools-omit/v1`). A renamed or removed tool in a saved plan
/// then costs only that tool rather than the provider's whole catalog.
/// Params without `tools`, and providers that don't accept the key, are left
/// exactly as they were: such a provider would refuse the unknown key.
pub fn omit_unserved_tools(params: &mut Map<String, Value>, omit: bool) {
    if omit && params.contains_key("tools") {
        params.insert(TOOLS_MISSING_PARAM.into(), json!(TOOLS_MISSING_OMIT));
    }
}

/// Drop a request's tool selection: `tools` together with the
/// `tools_missing` key that is only valid beside it.
pub fn remove_tools_param(params: &mut Map<String, Value>) -> Option<Value> {
    params.remove(TOOLS_MISSING_PARAM);
    params.remove("tools")
}

/// The names a `tool.catalog` reply lists in `omitted`. Anything that is not
/// a string is ignored, so a malformed member never hides the served tools.
pub fn omitted_tool_names(answer: &Value) -> Vec<String> {
    answer
        .get("omitted")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

/// How many distinct omitted-tool warnings to remember before starting over.
/// The set only grows when a provider omits a new combination of names, so
/// the limit just keeps memory bounded on a long-running daemon.
const OMITTED_TOOL_WARNINGS_REMEMBERED: usize = 1024;
/// How many omitted names one warning spells out; the rest are counted.
const OMITTED_TOOL_NAMES_LOGGED: usize = 20;

/// Remembers which omitted-tool lists were already logged, so a plan refresh
/// that gets the same `omitted` list from the same provider stays quiet.
#[derive(Debug, Default)]
pub struct OmittedToolWarnings(Mutex<HashSet<(String, String, Vec<String>)>>);

impl OmittedToolWarnings {
    /// Log one warning naming the tools `provider` left out of a catalog read
    /// for `agent` (empty when the read is not on an agent's behalf). Returns
    /// whether it logged: an identical earlier list for the same agent and
    /// provider, or an empty list, logs nothing.
    pub fn warn(&self, agent: &str, provider: &str, omitted: &[String]) -> bool {
        self.warn_with(agent, provider, omitted, |message| {
            tracing::warn!("{message}");
        })
    }

    pub fn warn_with(
        &self,
        agent: &str,
        provider: &str,
        omitted: &[String],
        log: impl FnOnce(&str),
    ) -> bool {
        if omitted.is_empty() {
            return false;
        }
        {
            let mut seen = self.0.lock().unwrap_or_else(|poison| poison.into_inner());
            let key = (agent.to_owned(), provider.to_owned(), omitted.to_vec());
            if seen.contains(&key) {
                return false;
            }
            if seen.len() >= OMITTED_TOOL_WARNINGS_REMEMBERED {
                seen.clear();
            }
            seen.insert(key);
        }
        let mut names = omitted
            .iter()
            .take(OMITTED_TOOL_NAMES_LOGGED)
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(",");
        let more = omitted.len().saturating_sub(OMITTED_TOOL_NAMES_LOGGED);
        if more > 0 {
            names.push_str(&format!(" (+{more} more)"));
        }
        let agent = if agent.is_empty() { "-" } else { agent };
        log(&format!(
            "catalog_tools_omitted agent={agent} provider={provider} omitted={}: the plan names tools this provider no longer serves; the rest of its tools are still used",
            bounded_diagnostic(&names)
        ));
        true
    }
}

/// The capability tag a provider puts on its shell tools.
pub const SHELL_EXEC_CAPABILITY: &str = "shell.exec/v1";

impl Manifest {
    pub fn fingerprint(&self) -> Option<super::provider::CatalogFingerprint> {
        Some(super::provider::CatalogFingerprint {
            catalog_digest: self.catalog_digest.clone()?,
            generation: self.generation.clone(),
        })
    }
    pub fn for_classic(mut self, modules: &[Value], module: &str) -> Self {
        let Some(provider) = modules.iter().find(|entry| entry["module_id"] == module) else {
            return self;
        };
        self.catalog_tools
            .retain(|tool| catalog_tool_serves_classic(provider, tool));
        self.tools.retain(|tool| {
            self.catalog_tools
                .iter()
                .any(|entry| entry["name"] == tool.name)
        });
        self
    }

    pub(super) fn retain_capabilities(&mut self, wanted: &[&str]) {
        self.tools.retain(|tool| {
            tool.capabilities
                .iter()
                .any(|tag| wanted.contains(&tag.as_str()))
        });
        self.catalog_tools
            .retain(|tool| catalog_tool_matches_capabilities(tool, wanted));
    }

    /// Whether one of the catalog's shell tools declares a `runon` property in its
    /// input schema, that is, the session can send commands to a remote build server.
    /// Only the served schema counts: whether core's own remote-execution setting is
    /// on says nothing about what the provider actually exposes.
    pub fn shell_takes_runon(&self) -> bool {
        // Classic filtering and composition can change tool order or omit entries.
        // Capabilities and schemas must still refer to the same named tool.
        self.tools
            .iter()
            .filter(|tool| {
                tool.capabilities
                    .iter()
                    .any(|tag| tag == SHELL_EXEC_CAPABILITY)
            })
            .any(|tool| {
                self.catalog_tools.iter().any(|served| {
                    served.get("name").and_then(Value::as_str) == Some(tool.name.as_str())
                        && served
                            .get("input_schema")
                            .or_else(|| served.get("schema"))
                            .and_then(|schema| schema.get("properties"))
                            .and_then(|properties| properties.get("runon"))
                            .is_some()
                })
            })
    }
}

pub fn catalog_tool_matches_capabilities(tool: &Value, wanted: &[&str]) -> bool {
    tool["capabilities"].as_array().is_some_and(|tags| {
        tags.iter()
            .filter_map(Value::as_str)
            .any(|tag| wanted.contains(&tag))
    })
}

/// Only call-modes providers opt in to mode-based direct-tool selection.
/// Omitted modes keep the classic default; unknown modes do not grant it.
pub fn catalog_tool_serves_classic(provider: &Value, tool: &Value) -> bool {
    let call_modes = provider["capabilities"]["provides"]
        .as_array()
        .is_some_and(|caps| caps.iter().any(|cap| cap == "call-modes/v1"));
    !call_modes
        || tool["modes"]
            .as_array()
            .is_none_or(|modes| modes.iter().any(|mode| mode == "classic"))
}

#[derive(Debug, Clone)]
struct Entry {
    /// Shared with every key for which the provider answered the same.
    manifest: Arc<Manifest>,
    fresh: bool,
    /// The cache's clock when a launch last stored or read this entry.
    used: u64,
}

/// How many manifests the cache keeps, least recently used out first. A
/// manifest holds a provider's whole decoded catalog, and a project root or a
/// worker's own params make a new key, so without a limit every launch adds
/// to a long-running process. A manifest that was dropped is fetched again.
const MANIFESTS_KEPT: usize = 256;

/// A position in the daemon's spawn stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpawnPosition {
    pub daemon_incarnation: String,
    pub seq: u64,
}

#[derive(Debug, Default)]
struct CacheState {
    entries: HashMap<CacheKey, Entry>,
    clock: u64,
    inventory_guides: BTreeMap<String, BTreeMap<String, CapabilityGuide>>,
    refresh_describes: HashMap<String, (Value, Value)>,
    describe_invalidation: u64,
    /// Modules whose `role.describe` confirmed `tool-provider/v1` since their
    /// last spawn.
    verified: HashMap<String, RoleDescribe>,
    role_presets: HashMap<String, Vec<String>>,
    /// The reminder sender each verified provider's `role.describe` advertised
    /// (its `reminder_templates` extension), with only templates whose digest
    /// checked. Kept with `verified` and dropped with it on a respawn.
    reminder_senders: HashMap<String, cortexkit_role_llm_runner::delivery_order::PlanSender>,
    cursor: Option<SpawnPosition>,
    unlisted_presets: std::collections::HashSet<(String, String)>,
    rich_ui_sources_refused: HashSet<String>,
    context_provider_conflicts: HashSet<CacheKey>,
    system_text_default_skips: HashSet<(String, String)>,
    provider_skips: HashSet<(String, &'static str)>,
}

impl CacheState {
    fn tick(&mut self) -> u64 {
        self.clock += 1;
        self.clock
    }

    fn read(&mut self, key: &CacheKey) -> Option<&Entry> {
        let used = self.tick();
        let entry = self.entries.get_mut(key)?;
        entry.used = used;
        Some(entry)
    }

    fn stale_all(&mut self) {
        self.refresh_describes.clear();
        self.describe_invalidation = self.describe_invalidation.wrapping_add(1);
        for entry in self.entries.values_mut() {
            entry.fresh = false;
        }
        self.verified.clear();
        self.role_presets.clear();
        self.reminder_senders.clear();
        self.provider_skips.clear();
    }

    fn stale_module(&mut self, module: &str) {
        self.refresh_describes.remove(module);
        self.describe_invalidation = self.describe_invalidation.wrapping_add(1);
        for (key, entry) in self.entries.iter_mut() {
            if key.module == module {
                entry.fresh = false;
            }
        }
        self.verified.remove(module);
        self.role_presets.remove(module);
        self.reminder_senders.remove(module);
        self.provider_skips
            .retain(|(provider, _)| provider != module);
    }
}

/// Core's manifest cache, shared by every launch.
#[derive(Debug, Default)]
pub struct ManifestCache {
    state: Mutex<CacheState>,
    /// Kept apart from `state`: a respawn clears per-incarnation state, but a
    /// provider that comes back omitting the same names needn't warn again.
    omitted_tool_warnings: OmittedToolWarnings,
}

impl prefrontal_core::held_memory::HoldsMemory for ManifestCache {
    fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("plan.manifests", &self.state, |state, meter| {
            let manifests: usize = state
                .entries
                .iter()
                .map(|(key, entry)| {
                    std::mem::size_of::<(CacheKey, Entry)>()
                        + key.held_bytes(meter)
                        + entry.manifest.held_bytes(meter)
                })
                .sum();
            (state.entries.len(), manifests)
        });
        report.measured("plan.provider_describes", &self.state, |state, meter| {
            let verified: usize = state
                .verified
                .values()
                .map(prefrontal_core::held_memory::serialized_bytes)
                .sum();
            let refreshes = state.refresh_describes.held_bytes(meter);
            (
                state.verified.len() + state.refresh_describes.len(),
                verified + refreshes + state.role_presets.held_bytes(meter),
            )
        });
        report.collection("plan.omitted_tool_log", &self.omitted_tool_warnings.0);
    }
}

impl ManifestCache {
    /// Keep a refresh description only while the daemon identifies the same
    /// module incarnation. Never cache misses or refusals.
    async fn refresh_describe<P: PreflightPort>(
        &self,
        port: &P,
        module: &str,
        cwd: &Path,
        entry: &Value,
    ) -> Result<Value, PreflightError> {
        let version = {
            let state = self.state();
            if let Some((saved, description)) = state.refresh_describes.get(module) {
                if saved == entry {
                    return Ok(description.clone());
                }
            }
            state.describe_invalidation
        };
        let reply = port.describe(module, cwd).await?;
        if serde_json::from_value::<RoleDescribe>(reply.clone()).is_ok() {
            let mut state = self.state();
            // Don't restore a reply that was in flight at invalidation time.
            if state.describe_invalidation == version {
                state
                    .refresh_describes
                    .insert(module.to_owned(), (entry.clone(), reply.clone()));
            }
        }
        Ok(reply)
    }

    pub(super) fn mark_context_provider_conflict(&self, key: CacheKey) -> bool {
        self.state().context_provider_conflicts.insert(key)
    }

    fn note_unlisted_preset(&self, module: &str, preset: &str) -> bool {
        self.state()
            .unlisted_presets
            .insert((module.to_owned(), preset.to_owned()))
    }
    pub fn new() -> Self {
        Self::default()
    }

    fn mark_rich_ui_source_refused(&self, module: &str) -> bool {
        self.state()
            .rich_ui_sources_refused
            .insert(module.to_owned())
    }

    fn mark_provider_skipped(&self, module: &str, stage: &'static str) -> bool {
        self.state()
            .provider_skips
            .insert((module.to_owned(), stage))
    }

    fn state(&self) -> std::sync::MutexGuard<'_, CacheState> {
        self.state
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
    }

    /// The current manifest for `key`, if one is cached and not stale.
    pub fn fresh(&self, key: &CacheKey) -> Option<Manifest> {
        self.state()
            .read(key)
            .filter(|entry| entry.fresh)
            .map(|entry| Manifest::clone(&entry.manifest))
    }

    /// The last manifest seen for `key`, stale or not.
    pub fn last(&self, key: &CacheKey) -> Option<Manifest> {
        self.state()
            .read(key)
            .map(|entry| Manifest::clone(&entry.manifest))
    }

    /// Keep `catalog_tools` as the answer `module` gave for the project `cwd`.
    #[cfg(any(test, feature = "test-support"))]
    pub fn store_for_test(&self, module: &str, cwd: &str, catalog_tools: Vec<Value>) {
        let key = CacheKey {
            module: module.to_owned(),
            cwd: cwd.into(),
            preset: "default".into(),
            params: "{}".into(),
            machine_id: "machine".into(),
            consumer_profile: CONSUMER_PROFILE.to_owned(),
            system_text: false,
            notice_templates: false,
            inventory_guides: false,
        };
        let manifest = Manifest {
            tools: Vec::new(),
            catalog_tools,
            catalog_digest: None,
            generation: None,
            presets: Vec::new(),
            system_text: None,
            notice_templates: Vec::new(),
            capability_guides: BTreeMap::new(),
            omitted: Vec::new(),
        };
        self.store(key, manifest);
    }

    pub fn store(&self, key: CacheKey, manifest: Manifest) {
        let mut state = self.state();
        let used = state.tick();
        let held = state
            .entries
            .iter()
            .find(|(other, entry)| other.module == key.module && *entry.manifest == manifest)
            .map(|(_, entry)| Arc::clone(&entry.manifest));
        state.entries.insert(
            key,
            Entry {
                manifest: held.unwrap_or_else(|| Arc::new(manifest)),
                fresh: true,
                used,
            },
        );
        if state.entries.len() > MANIFESTS_KEPT {
            let oldest = state
                .entries
                .iter()
                .min_by_key(|(_, entry)| entry.used)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                state.entries.remove(&oldest);
            }
        }
    }

    /// Last display metadata seen for the provider, even if its tools cannot
    /// be read in the current folder or the provider is offline.
    pub fn inventory_guides(&self) -> BTreeMap<String, BTreeMap<String, CapabilityGuide>> {
        self.state().inventory_guides.clone()
    }

    pub fn remember_inventory_guides(&self, module: &str, manifest: &Manifest) {
        let guides = manifest
            .capability_guides
            .iter()
            .filter_map(|(tag, guide)| {
                (guide.title.is_some() || guide.summary.is_some()).then(|| {
                    let mut display = guide.clone();
                    display.guide.clear();
                    display.sections.clear();
                    (tag.clone(), display)
                })
            });
        self.state()
            .inventory_guides
            .entry(module.into())
            .or_default()
            .extend(guides);
    }

    /// Mark every manifest of `module` stale.
    pub fn invalidate_module(&self, module: &str) {
        self.state().stale_module(module);
    }

    /// Mark every manifest stale.
    pub fn invalidate_all(&self) {
        self.state().stale_all();
    }

    /// Whether `module`'s `role.describe` was verified since its last spawn.
    pub fn is_verified(&self, module: &str) -> bool {
        self.state().verified.contains_key(module)
    }

    pub fn mark_verified(&self, module: &str, description: RoleDescribe) {
        self.state().verified.insert(module.to_owned(), description);
    }

    /// Role capabilities belong to the confirmed provider incarnation, not to
    /// the daemon's protocol claims or a session-specific tool catalog.
    pub fn role_supports(&self, module: &str, capability: &str) -> bool {
        self.state()
            .verified
            .get(module)
            .is_some_and(|description| {
                description
                    .capabilities
                    .iter()
                    .any(|advertised| advertised == capability)
            })
    }

    /// The typed role description confirmed for this provider incarnation.
    pub fn role_description(&self, module: &str) -> Option<RoleDescribe> {
        self.state().verified.get(module).cloned()
    }

    /// Whether `module`'s confirmed `role.describe` accepts
    /// `params.tools_missing: "omit"`.
    pub fn omits_unserved_tools(&self, module: &str) -> bool {
        self.role_supports(module, CATALOG_TOOLS_OMIT)
    }

    /// [`omit_unserved_tools`] for `module`'s confirmed role description.
    pub fn omit_unserved_tools(&self, module: &str, params: &mut Map<String, Value>) {
        omit_unserved_tools(params, self.omits_unserved_tools(module));
    }

    /// The reminder sender this provider incarnation advertised, if any. A
    /// plan carries it so the runner can render the provider's template sends.
    pub fn reminder_sender(
        &self,
        module: &str,
    ) -> Option<cortexkit_role_llm_runner::delivery_order::PlanSender> {
        self.state().reminder_senders.get(module).cloned()
    }

    fn mark_reminder_sender(
        &self,
        module: &str,
        sender: cortexkit_role_llm_runner::delivery_order::PlanSender,
    ) {
        self.state()
            .reminder_senders
            .insert(module.to_owned(), sender);
    }

    /// Record one spawn-stream event. A spawn of a module marks its manifests
    /// stale. An event that does not follow the last one seen (another daemon
    /// incarnation, or a skipped sequence number) means spawns may have been
    /// missed, so every manifest goes stale.
    pub fn observe_spawn_event(&self, position: SpawnPosition, module: &str, spawned: bool) {
        let mut state = self.state();
        let follows = state.cursor.as_ref().is_some_and(|last| {
            last.daemon_incarnation == position.daemon_incarnation
                && position.seq == last.seq.saturating_add(1)
        });
        if !follows {
            state.stale_all();
        }
        if spawned {
            state.stale_module(module);
        }
        state.cursor = Some(position);
        if spawned || !follows {
            crate::runner_head_refresh::provider_spawned();
        }
    }

    /// Start following from `position` (a snapshot's cursor). Everything
    /// before it is unknown, so every manifest goes stale.
    pub fn resume_from(&self, position: Option<SpawnPosition>) {
        let mut state = self.state();
        state.stale_all();
        state.cursor = position;
    }

    /// The spawn stream ended: until it is followed again, spawns may be
    /// missed, so every manifest goes stale.
    pub fn stream_lost(&self) {
        self.resume_from(None);
    }

    pub fn cursor(&self) -> Option<SpawnPosition> {
        self.state().cursor.clone()
    }
}

/// Whether a refusal's `detail` calls the refusal temporary, or `None` when it
/// says nothing about trying again. Modules state it in one of two members:
/// `class` (`transient` or `permanent`) or `retryable` (a boolean). A refusal
/// that contradicts itself counts as saying nothing.
pub fn refusal_retry_class(detail: Option<&Value>) -> Option<bool> {
    let detail = detail?;
    let class = match detail["class"].as_str() {
        Some("transient") => Some(true),
        Some("permanent") => Some(false),
        _ => None,
    };
    match (class, detail["retryable"].as_bool()) {
        (Some(class), Some(retryable)) if class != retryable => None,
        (class, retryable) => class.or(retryable),
    }
}

/// Why a preflight produced no manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreflightError {
    /// Core's operation watchdog elapsed without an earlier cached answer.
    Timeout {
        module: String,
        stage: &'static str,
        elapsed_ms: u128,
    },
    /// The provider returned a refusal.
    Refused {
        module: String,
        code: String,
        message: String,
        /// What the refusal itself says about trying again; see
        /// [`refusal_retry_class`].
        temporary: Option<bool>,
    },
    PlanParamRefused {
        module: String,
        message: String,
        detail: Value,
    },
    /// Core or the transport failed; no provider refusal was received.
    Transport {
        module: String,
        stage: &'static str,
        code: String,
        message: String,
    },
    /// The answer was not a catalog.
    Malformed { module: String, message: String },
    /// Read-only preflights stayed unavailable for the whole launch budget.
    RetryExhausted {
        attempts: usize,
        elapsed_ms: u128,
        last_cause: Box<PreflightError>,
    },
}

impl PreflightError {
    pub fn code(&self) -> &str {
        match self {
            Self::Timeout { .. } => "preflight_timeout",
            Self::Refused { code, .. } | Self::Transport { code, .. } => code,
            Self::PlanParamRefused { .. } => "plan_param_refused",
            Self::Malformed { .. } => "preflight_malformed",
            Self::RetryExhausted { .. } => "preflight_retry_exhausted",
        }
    }

    /// Repeating a read-only fetch is safe when no definite answer arrived.
    /// Scope, policy, encoding and provider refusals are not availability errors.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::Timeout { .. } => true,
            Self::Transport { code, .. } => matches!(
                code.as_str(),
                "preflight_unavailable"
                    | "preflight_not_sent"
                    | "preflight_unreachable"
                    | "preflight_queue_timeout"
                    | "preflight_admission_retry_exhausted"
            ),
            _ => false,
        }
    }

    /// Whether the provider refused only for now, for example while it starts.
    pub fn is_temporary_refusal(&self) -> bool {
        match self {
            Self::PlanParamRefused { detail, .. } => {
                refusal_retry_class(Some(detail)) == Some(true)
            }
            // Modules call this refusal permanent, because repeating the request doesn't help.
            // But a module with a damaged database still has its tools, and serves them again
            // after a repair.
            Self::Refused { code, .. } if code == "store_damaged" => true,
            // What the refusal says about itself decides. The code list only
            // judges refusals that don't say whether they are temporary.
            Self::Refused {
                temporary: Some(temporary),
                ..
            } => *temporary,
            Self::Refused { code, .. } => matches!(
                code.as_str(),
                "module_warming"
                    | "module_not_ready"
                    | "module_starting"
                    | "module_restarting"
                    | "provider_unavailable"
                    | "fetch_unavailable"
                    | "not_ready"
                    | "unavailable"
            ),
            _ => false,
        }
    }
}

pub(super) const REFUSED_PREFLIGHT: &str = "refused its preflight";

impl std::fmt::Display for PreflightError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Timeout { module, stage, elapsed_ms } => write!(
                f,
                "{module} preflight {stage}: core's wait deadline elapsed after {elapsed_ms} ms (send status unknown) and no earlier answer is cached"
            ),
            Self::Refused {
                module,
                code,
                message,
                ..
            } => write!(f, "{module} {REFUSED_PREFLIGHT}: {code}: {message}"),
            Self::PlanParamRefused { module, message, detail } => {
                write!(f, "{module} {REFUSED_PREFLIGHT}: plan_param_refused: {message}: {detail}")?;
                if detail.get("reason").and_then(Value::as_str) == Some("head_not_held") {
                    if let Some(path) = detail.get("path").and_then(Value::as_str) {
                        write!(f, "\nRefused path: {path}.")?;
                    }
                    write!(f, "\nA head can pre-approve only paths it holds standing access to: its project roots or stored grants. Reading a file in this session does not grant it. For files from another repository, copy them into this repository's ignored .cortexkit/ folder and pass them with attach.")?;
                }
                Ok(())
            }
            Self::Transport { module, stage, code, message } => write!(
                f, "{module} preflight failed at {stage}: {code}: {message}"
            ),
            Self::Malformed { module, message } => {
                write!(f, "{module}'s preflight answer is not a catalog: {message}")
            }
            Self::RetryExhausted { attempts, elapsed_ms, last_cause } => write!(
                f,
                "preflight_retry_exhausted: launch preflight retry budget exhausted after {attempts} attempts ({elapsed_ms} ms); last cause: {last_cause}"
            ),
        }
    }
}

/// What a step-transform provider answered for one preset.
#[derive(Debug, Clone, PartialEq)]
pub struct StepDeclaration {
    /// Its `transform.declare` answer.
    pub declaration: Value,
    /// The capability groups it needs from the runner, from its
    /// `role.describe`.
    pub runner_groups: Vec<String>,
}

/// A declaration of a module that needs nothing special from the runner.
impl From<Value> for StepDeclaration {
    fn from(declaration: Value) -> Self {
        Self {
            declaration,
            runner_groups: Vec::new(),
        }
    }
}

/// Where a preflight goes: a `tool.catalog` call on the provider's tool
/// route in production, a table in tests. `request` is the `tool.catalog`
/// arguments; the answer is the provider's catalog answer.
pub trait PreflightPort: Send + Sync {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        request: Value,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>>;

    /// The module's `role.describe` answer.
    fn describe<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>>;

    /// Describe a provider under the session that will consume its catalog.
    /// Ports without scoped transport must refuse rather than probe anonymously.
    fn scoped_describe<'a>(
        &'a self,
        module: &'a str,
        _cwd: &'a Path,
        _scope: &'a crate::flow_relay::HeadScope,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            Err(PreflightError::Transport {
                module: module.into(),
                stage: "role.describe scope admission",
                code: "preflight_scope_unavailable".into(),
                message: "this preflight port cannot describe a provider under a session scope"
                    .into(),
            })
        })
    }

    /// The module's `transform.declare` answer for `preset`
    /// (step-transform-provider/v2): the hook subscriptions a plan item at
    /// that preset may carry. A port that cannot call step-transform
    /// providers reports them unavailable, so composition adds no item.
    fn transform_declare<'a>(
        &'a self,
        module: &'a str,
        _cwd: &'a Path,
        _preset: &'a str,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            Err(PreflightError::Transport {
                module: module.into(),
                stage: "transform.declare",
                code: "preflight_unavailable".into(),
                message: "this preflight port does not call step-transform providers".into(),
            })
        })
    }

    /// The module's declaration for `preset`, with what it needs from the
    /// runner. Composition asks only this. A port that reads the module's
    /// `role.describe` implements it in place of [`Self::transform_declare`].
    fn step_declaration<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        preset: &'a str,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<StepDeclaration, PreflightError>> + Send + 'a>>
    {
        let declaration = self.transform_declare(module, cwd, preset);
        Box::pin(async move { declaration.await.map(StepDeclaration::from) })
    }

    /// The module's `tool.catalog` answer on a route bound to `scope`: the
    /// route identity names the scope's harness and session, and the route is
    /// opened under the scope as its owner. A confined catalog needs this,
    /// because AFT admits `confine` only on a route stamped with the session's
    /// scope. A port that cannot bind a scope refuses with AFT's own refusal
    /// of an unscoped confined request, so nothing goes out unscoped.
    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        _cwd: &'a Path,
        _request: Value,
        _scope: &'a crate::flow_relay::HeadScope,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        Box::pin(async move {
            Err(PreflightError::Transport {
                module: module.into(),
                stage: "scope admission",
                code: crate::fetch_plan::preflight::CONFINE_REQUIRES_SCOPED_WORKER.into(),
                message: crate::fetch_plan::preflight::CONFINE_REQUIRES_SCOPED_WORKER_MESSAGE
                    .into(),
            })
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
impl<T: PreflightPort + ?Sized> PreflightPort for Arc<T> {
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        request: Value,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        self.as_ref().catalog(module, cwd, request)
    }
    fn describe<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        self.as_ref().describe(module, cwd)
    }
    fn scoped_describe<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        self.as_ref().scoped_describe(module, cwd, scope)
    }
    fn transform_declare<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        preset: &'a str,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        self.as_ref().transform_declare(module, cwd, preset)
    }
    fn step_declaration<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        preset: &'a str,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<StepDeclaration, PreflightError>> + Send + 'a>>
    {
        self.as_ref().step_declaration(module, cwd, preset)
    }
    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        cwd: &'a Path,
        request: Value,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Value, PreflightError>> + Send + 'a>> {
        self.as_ref().scoped_catalog(module, cwd, request, scope)
    }
}

/// Whether a `role.describe` answer confirms `tool-provider/v1` with
/// `tool.catalog` among its ops.
pub fn describe_confirms_tool_provider(description: &RoleDescribe) -> bool {
    description.majors.iter().any(|major| {
        major.version == cortexkit_role_tool_provider::PROVIDES
            && major
                .ops
                .iter()
                .any(|op| op == cortexkit_role_tool_provider::ops::TOOL_CATALOG)
    })
}

/// Whether the daemon catalog lists `module` claiming `tool-provider/v1` in
/// its `capabilities.provides`.
pub fn catalog_claims_tool_provider(modules: &[Value], module: &str) -> bool {
    modules.iter().any(|entry| {
        entry.get("module_id").and_then(Value::as_str) == Some(module)
            && entry
                .pointer("/capabilities/provides")
                .and_then(Value::as_array)
                .is_some_and(|provides| {
                    provides
                        .iter()
                        .any(|role| role.as_str() == Some(cortexkit_role_tool_provider::PROVIDES))
                })
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissingToolProviderClaim {
    Absent,
    Unready,
    Withdrawn,
}

pub(super) const TOOL_PROVIDER_CLAIM_REQUIRED: &str = "rule=daemon_tool_provider_claim_required";

impl MissingToolProviderClaim {
    pub(crate) fn observation(self) -> ProviderObservation {
        let stage = "discovery";
        let error = || TOOL_PROVIDER_CLAIM_REQUIRED.into();
        match self {
            Self::Absent => ProviderObservation::Absent,
            Self::Unready => ProviderObservation::Unavailable {
                stage,
                error: error(),
            },
            Self::Withdrawn => ProviderObservation::Refused {
                stage,
                error: error(),
            },
        }
    }
}

/// Classify a missing claim using the daemon catalog alone, without contacting the provider.
pub fn missing_tool_provider_claim(
    modules: &[Value],
    module: &str,
) -> Option<MissingToolProviderClaim> {
    if catalog_claims_tool_provider(modules, module) {
        return None;
    }
    // The daemon lists registered manifests and reports effective readiness.
    // A ready manifest can omit capabilities entirely; that still withdraws the claim.
    Some(
        match modules.iter().find(|entry| entry["module_id"] == module) {
            None => MissingToolProviderClaim::Absent,
            Some(entry) if entry["ready"] == Value::Bool(true) => {
                MissingToolProviderClaim::Withdrawn
            }
            Some(_) => MissingToolProviderClaim::Unready,
        },
    )
}

/// Read the tools out of a `tool.catalog` answer.
pub fn manifest_from_answer(module: &str, answer: &Value) -> Result<Manifest, PreflightError> {
    manifest_from_answer_for_preset(module, answer, None)
}

pub fn presets_from_answer(
    module: &str,
    answer: &Value,
    request_preset: Option<&str>,
) -> Result<Vec<String>, PreflightError> {
    let malformed = |message: String| PreflightError::Malformed {
        module: module.into(),
        message,
    };
    // Validate the additive metadata without imposing a new schema on tools
    // that core has historically accepted from older providers.
    let mut catalog = cortexkit_role_tool_provider::catalog::CatalogAnswer::default();
    if let Some(presets) = answer.get("presets") {
        catalog.presets = serde_json::from_value(presets.clone())
            .map_err(|error| malformed(format!("invalid presets: {error}")))?;
    }
    cortexkit_role_tool_provider::catalog::check_presets(&catalog, request_preset)
        .map_err(|error| malformed(format!("invalid presets: {}", error.message)))?;
    Ok(catalog.presets)
}

pub fn is_digest_only_answer(answer: &Value) -> bool {
    answer.as_object().is_some_and(|fields| {
        // Full catalogs carry tools (even if empty); refusals carry a code.
        !fields.contains_key("tools")
            && !fields.contains_key("code")
            && fields.contains_key("generation")
            && fields.get("catalog_digest").is_some_and(Value::is_string)
    })
}

pub fn manifest_from_answer_for_preset(
    module: &str,
    answer: &Value,
    request_preset: Option<&str>,
) -> Result<Manifest, PreflightError> {
    manifest_from_answer_with_notice_templates(module, answer, request_preset, false)
}

pub fn manifest_from_answer_with_notice_templates(
    module: &str,
    answer: &Value,
    request_preset: Option<&str>,
    notice_templates: bool,
) -> Result<Manifest, PreflightError> {
    if answer["code"] == "plan_param_refused" {
        return Err(PreflightError::PlanParamRefused {
            module: module.into(),
            message: answer["message"]
                .as_str()
                .unwrap_or("plan parameter refused")
                .into(),
            detail: answer["detail"].clone(),
        });
    }
    let malformed = |message: &str| PreflightError::Malformed {
        module: module.to_owned(),
        message: message.to_owned(),
    };
    let presets = presets_from_answer(module, answer, request_preset)?;
    let tools = answer
        .get("tools")
        .and_then(Value::as_array)
        .ok_or_else(|| malformed("no tools array"))?;
    let tools = tools
        .iter()
        .map(|tool| {
            let name = tool
                .get("name")
                .and_then(Value::as_str)
                .filter(|name| !name.is_empty())
                .ok_or_else(|| malformed("a tool has no name"))?;
            let capabilities = tool
                .get("capabilities")
                .and_then(Value::as_array)
                .map(|tags| {
                    tags.iter()
                        .filter_map(Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default();
            Ok(ComposedTool {
                name: name.to_owned(),
                capabilities,
            })
        })
        .collect::<Result<Vec<_>, PreflightError>>()?;
    Ok(Manifest {
        generation: answer.get("generation").cloned(),
        tools,
        catalog_tools: answer["tools"]
            .as_array()
            .expect("checked tools array")
            .clone(),
        catalog_digest: answer
            .get("catalog_digest")
            .and_then(Value::as_str)
            .map(str::to_owned),
        presets,
        system_text: answer
            .get("system_text")
            .filter(|text| text.is_object())
            .map(|text| {
                serde_json::from_value(text.clone())
                    .map_err(|error| malformed(&format!("system_text: {error}")))
            })
            .transpose()?,
        notice_templates: if notice_templates {
            answer
                .get("notice_templates")
                .map(|templates| serde_json::from_value(templates.clone()))
                .transpose()
                .map_err(|error| malformed(&format!("notice_templates: {error}")))?
                .unwrap_or_default()
        } else {
            Vec::new()
        },
        capability_guides: answer
            .get("capability_guides")
            .map(|guides| serde_json::from_value(guides.clone()))
            .transpose()
            .map_err(|error| malformed(&format!("capability_guides: {error}")))?
            .unwrap_or_default(),
        omitted: omitted_tool_names(answer),
    })
}

/// Distinguish daemon absence from a provider's definite role withdrawal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Discovery {
    Confirmed,
    MissingClaim(MissingToolProviderClaim),
    Unconfirmed,
}

#[derive(Default)]
struct RequiredFetchState {
    /// The fetches without an answer. The first one names the refusal.
    unavailable: Vec<(String, &'static str)>,
    pending: BTreeSet<(String, &'static str)>,
}

#[derive(Default)]
pub struct RequiredFetches(Mutex<RequiredFetchState>);

impl RequiredFetches {
    pub fn reset(&self) {
        *self.0.lock().unwrap() = RequiredFetchState::default();
    }

    pub fn begin(&self, provider: &str, stage: &'static str) {
        self.0
            .lock()
            .unwrap()
            .pending
            .insert((provider.into(), stage));
    }

    pub fn finish(&self, provider: &str, stage: &'static str, unavailable: bool) {
        let mut state = self.0.lock().unwrap();
        state.pending.remove(&(provider.into(), stage));
        if unavailable {
            state.unavailable.push((provider.into(), stage));
        }
    }

    /// Order the entries of `unavailable` from `noted` on by their provider's
    /// place in `providers`. Those were asked at the same time, and the order in
    /// which they failed says nothing.
    fn sort_from(&self, noted: usize, providers: &[&str]) {
        let mut state = self.0.lock().unwrap();
        if let Some(entries) = state.unavailable.get_mut(noted..) {
            entries.sort_by_key(|(provider, _)| {
                providers.iter().position(|listed| listed == provider)
            });
        }
    }

    pub fn unavailable_provider(&self) -> Option<(String, &'static str)> {
        let state = self.0.lock().unwrap();
        // An overall deadline can cancel a request before its own watchdog
        // reports an error. Keep that in-flight provider named in the refusal.
        state
            .unavailable
            .first()
            .or_else(|| state.pending.first())
            .cloned()
    }

    pub fn error(&self) -> Option<PreflightError> {
        self.unavailable_provider()
            .map(|(module, stage)| PreflightError::Transport {
                module,
                stage,
                code: "preflight_unavailable".into(),
                message: "provider fetch has no complete answer".into(),
            })
    }
}

/// Runs preflights through a port, with the cache in front.
pub struct Preflighter<P> {
    pub cache: Arc<ManifestCache>,
    diagnostics: Arc<ManifestCache>,
    port: P,
    deadline: Duration,
    machine_id: String,
    consumer_profile: String,
    gate: Arc<super::transport::PreflightGate>,
    pub app_server_state: super::app_server::State,
    pub app_server_session: String,
    /// The accepted plan of the head being refreshed. Only a refresh may keep
    /// the tools of a provider that can't answer.
    pub accepted_head: Option<crate::runner_head_refresh::AcceptedHead>,
    catalog_model: Option<super::plan::PlanModel>,
    pub(super) persona_capabilities: Option<crate::persona::revision::CatalogRevisionCapabilities>,
    pub read_only_repository: bool,
    pub require_complete_fetches: bool,
    pub(super) system_text_preset_required: Option<String>,
    pub(super) required_capabilities: super::required::RequiredCapabilities,
    /// Whose hooks may be in the plan. Without an answer of the person that is
    /// CortexKit's own modules alone.
    pub(super) hook_policy: Arc<super::module_hooks::HookPolicy>,
    /// The module id of the session's runner.
    pub(super) runner: String,
    /// The capability groups that the session's runner declares. `None` while
    /// they aren't known; then no module is checked against them.
    pub(super) runner_groups: Option<Vec<String>>,
    required_fetches: RequiredFetches,
    /// The modules that a new session's plan is composed without.
    pub(super) left_out: super::new_session::LeftOut,
}

impl<P: PreflightPort> Preflighter<P> {
    pub fn listed_preset<'a>(
        &self,
        module: &str,
        default: &Manifest,
        preset: &'a str,
    ) -> Option<&'a str> {
        if default.presets.iter().any(|listed| listed == preset) {
            Some(preset)
        } else {
            if !default.presets.is_empty() && self.cache.note_unlisted_preset(module, preset) {
                eprintln!("[preflight] provider_preset_not_listed provider={module:?} preset={preset:?}; using default catalog");
            }
            None
        }
    }
    pub fn new(cache: Arc<ManifestCache>, port: P, machine_id: impl Into<String>) -> Self {
        Self {
            diagnostics: Arc::clone(&cache),
            cache,
            port,
            deadline: PREFLIGHT_DEADLINE,
            machine_id: machine_id.into(),
            consumer_profile: CONSUMER_PROFILE.to_owned(),
            gate: super::transport::shared_gate(),
            app_server_state: Default::default(),
            app_server_session: String::new(),
            accepted_head: None,
            catalog_model: None,
            persona_capabilities: None,
            read_only_repository: false,
            require_complete_fetches: false,
            system_text_preset_required: None,
            required_capabilities: Default::default(),
            hook_policy: Default::default(),
            runner: String::new(),
            runner_groups: None,
            required_fetches: RequiredFetches::default(),
            left_out: Default::default(),
        }
    }

    pub fn with_app_server_state(mut self, state: super::app_server::State) -> Self {
        self.app_server_state = state;
        self
    }

    pub fn with_accepted_head(
        mut self,
        accepted: Option<crate::runner_head_refresh::AcceptedHead>,
    ) -> Self {
        self.accepted_head = accepted;
        self
    }

    pub fn with_catalog_model(mut self, model: super::plan::PlanModel) -> Self {
        if model.provider.is_empty() || model.id.is_empty() {
            tracing::warn!(
                provider = %model.provider,
                model = %model.id,
                "tool_catalog_model_omitted reason=empty_model_reference"
            );
            self.catalog_model = None;
        } else {
            self.catalog_model = Some(model);
        }
        self
    }

    pub fn with_read_only_repository(mut self, enabled: bool) -> Self {
        self.read_only_repository = enabled;
        self
    }

    /// Require complete provider answers for a new head session. Unavailable
    /// fetches are retried within composition's budget; cached answers remain usable.
    pub fn with_required_fetches(mut self, enabled: bool) -> Self {
        self.require_complete_fetches = enabled;
        self
    }

    /// The mandatory capabilities of the session's persona, or those a worker
    /// inherits.
    pub fn with_required_capabilities(
        mut self,
        required: super::required::RequiredCapabilities,
    ) -> Self {
        self.required_capabilities = required;
        self
    }

    pub fn with_hook_policy(mut self, policy: Arc<super::module_hooks::HookPolicy>) -> Self {
        self.hook_policy = policy;
        self
    }

    /// The runner that the plan is for: its module id, and its groups from
    /// [`declared_groups`](crate::runner_head::declared_groups).
    pub fn with_runner(mut self, runner: &str, groups: Option<Vec<String>>) -> Self {
        self.runner = runner.to_owned();
        self.runner_groups = groups;
        self
    }

    pub fn with_system_text_preset_required(mut self, provider: Option<String>) -> Self {
        self.system_text_preset_required = provider;
        self
    }

    pub(super) fn requires_system_text_preset(&self, provider: &str) -> bool {
        self.system_text_preset_required.as_deref() == Some(provider)
    }

    pub fn unavailable_provider(&self) -> Option<(String, &'static str)> {
        self.required_fetches.unavailable_provider()
    }

    /// How many required fetches have ended without an answer.
    pub(super) fn unavailable_fetches(&self) -> usize {
        self.required_fetches.0.lock().unwrap().unavailable.len()
    }

    pub(super) fn sort_unavailable_fetches(&self, noted: usize, providers: &[&str]) {
        self.required_fetches.sort_from(noted, providers);
    }

    pub fn reset_required_fetches(&self) {
        self.required_fetches.reset();
    }

    pub fn required_fetch_error(&self) -> Option<PreflightError> {
        self.required_fetches.error()
    }

    fn begin_required_fetch(&self, module: &str, stage: &'static str) {
        if self.require_complete_fetches && !self.left_out.contains(module) {
            self.begin_fetch(module, stage);
        }
    }

    /// Note a fetch that this composition can't do without, in any mode.
    pub(super) fn begin_fetch(&self, module: &str, stage: &'static str) {
        self.required_fetches.begin(module, stage);
    }

    pub(super) fn finish_fetch(&self, module: &str, stage: &'static str, unavailable: bool) {
        self.required_fetches.finish(module, stage, unavailable);
    }

    fn record_unavailable<T>(
        &self,
        module: &str,
        stage: &'static str,
        result: &Result<T, PreflightError>,
    ) {
        if self.require_complete_fetches && !self.left_out.contains(module) {
            self.required_fetches.finish(
                module,
                stage,
                result
                    .as_ref()
                    .err()
                    .is_some_and(PreflightError::is_retryable),
            );
        }
    }

    /// Only a confirmed, opted-in provider may receive a known session model.
    fn catalog_model_for(&self, module: &str) -> Option<&super::plan::PlanModel> {
        if !self.cache.role_supports(module, CATALOG_MODEL) {
            return None;
        }
        self.catalog_model.as_ref()
    }

    pub fn catalog_params(&self, module: &str, params: &Map<String, Value>) -> Map<String, Value> {
        let mut params = params.clone();
        if let Some(model) = self.catalog_model_for(module) {
            // The catalog wire accepts only the routing ids, not reasoning effort.
            params.insert(
                "model".into(),
                json!({"provider": model.provider, "model": model.id}),
            );
        }
        params
    }

    /// Share warning deduplication without reusing another head's approval catalogs.
    pub fn with_diagnostics(mut self, cache: Arc<ManifestCache>) -> Self {
        self.diagnostics = cache;
        self
    }

    pub fn mark_rich_ui_source_refused(&self, module: &str) -> bool {
        self.diagnostics.mark_rich_ui_source_refused(module)
    }

    /// Omit only preset-less external text that the runner cannot admit. Core's
    /// required text and all named presets still go through normal admission.
    pub fn omit_unsupported_system_text_with_log(
        &self,
        spec: &mut super::plan::PlanSpec,
        modules: &[Value],
        runner: &str,
        mut log: impl FnMut(&str),
    ) {
        spec.system_text_items.retain(|item| {
            if item.preset.as_deref().is_some_and(|preset| !preset.is_empty())
                || prefrontal_core::is_self(&item.provider)
                || (spec.runner_capabilities.declares_system_text_default
                    && !self.requires_system_text_preset(&item.provider)
                    && super::plan::provides_system_text_default(modules, &item.provider))
            {
                return true;
            }
            // Diagnostic state survives catalog invalidation and is shared by
            // scoped head preflighters, so refreshes warn only once per boot.
            let first_skip = self.diagnostics.state().system_text_default_skips.insert((
                runner.to_owned(),
                item.provider.clone(),
            ));
            if first_skip {
                log(&format!(
                    "plan_system_text_skipped runner={runner} provider={} reason=system_text_preset_required: the runner and a ready provider must both support preset-less system text, or the provider must serve a named preset",
                    item.provider
                ));
            }
            false
        });
    }

    pub fn log_provider_skip(&self, module: &str, stage: &'static str, preset: &str, error: &str) {
        self.log_provider_skip_with(module, stage, preset, error, |message| {
            tracing::warn!("{message}");
        });
    }

    pub(super) fn log_provider_skip_with(
        &self,
        module: &str,
        stage: &'static str,
        preset: &str,
        error: &str,
        log: impl FnOnce(&str),
    ) {
        // The session's start logs these modules itself.
        if self.left_out.contains(module) {
            return;
        }
        // Scoped head preflighters have private approval caches, but share
        // warning-deduplication state across periodic refreshes and provider spawns.
        if self.diagnostics.mark_provider_skipped(module, stage) {
            log(&format!(
                "plan_tool_provider_skipped module={module} stage={stage} preset={preset:?} error={}",
                bounded_diagnostic(error)
            ));
        }
    }

    pub fn with_deadline(mut self, deadline: Duration) -> Self {
        self.deadline = deadline;
        self
    }

    pub fn key(
        &self,
        module: &str,
        cwd: &Path,
        preset: &str,
        params: &Map<String, Value>,
    ) -> CacheKey {
        CacheKey {
            module: module.to_owned(),
            cwd: cwd.to_path_buf(),
            preset: preset.to_owned(),
            params: prefrontal_core::rfc8785::canonical_json(&Value::Object(params.clone()))
                .unwrap_or_else(|_| Value::Object(params.clone()).to_string()),
            machine_id: self.machine_id.clone(),
            consumer_profile: self.consumer_profile.clone(),
            system_text: false,
            notice_templates: false,
            inventory_guides: false,
        }
    }

    /// Discovery: `module` claims
    /// `tool-provider/v1` in the catalog, and its `role.describe` confirms it.
    /// The confirmation is kept until the module's next spawn. Failed confirmations
    /// are logged; call errors stay distinct from absent providers so launches can
    /// retry timeouts and explain provider refusals.
    pub async fn discover(
        &self,
        modules: &[Value],
        module: &str,
        cwd: &Path,
    ) -> Result<bool, PreflightError> {
        self.discovery(modules, module, cwd)
            .await
            .map(|outcome| outcome == Discovery::Confirmed)
    }

    pub async fn discovery(
        &self,
        modules: &[Value],
        module: &str,
        cwd: &Path,
    ) -> Result<Discovery, PreflightError> {
        self.left_out.check(module, "role.describe")?;
        self.begin_required_fetch(module, "role.describe");
        let result = self.discover_provider(modules, module, cwd).await;
        self.record_unavailable(module, "role.describe", &result);
        if let Err(error) = &result {
            self.log_provider_skip(module, "role.describe", "", &error.to_string());
        }
        result
    }

    pub(super) async fn discover_provider(
        &self,
        modules: &[Value],
        module: &str,
        cwd: &Path,
    ) -> Result<Discovery, PreflightError> {
        if let Some(missing) = missing_tool_provider_claim(modules, module) {
            self.log_provider_skip(
                module,
                "discovery",
                "",
                "rule=daemon_tool_provider_claim_required missing=tool-provider/v1",
            );
            return Ok(Discovery::MissingClaim(missing));
        }
        if self.cache.is_verified(module) {
            return Ok(Discovery::Confirmed);
        }
        let _slot = self
            .gate
            .acquire()
            .await
            .map_err(|message| PreflightError::Transport {
                module: module.to_owned(),
                stage: "role.describe queue",
                code: "preflight_queue_timeout".into(),
                message,
            })?;
        if self.cache.is_verified(module) {
            return Ok(Discovery::Confirmed);
        }
        let started = tokio::time::Instant::now();
        let describe = async {
            if super::production::head_refresh_routes_active() {
                if let Some(entry) = modules.iter().find(|entry| {
                    entry["module_id"] == module
                        && entry["spawn"].is_u64()
                        && entry["incarnation"].is_string()
                }) {
                    return self
                        .diagnostics
                        .refresh_describe(&self.port, module, cwd, entry)
                        .await;
                }
            }
            self.port.describe(module, cwd).await
        };
        match tokio::time::timeout(self.deadline, describe).await {
            Ok(Ok(reply)) => match serde_json::from_value::<RoleDescribe>(reply.clone()) {
                Ok(description) if describe_confirms_tool_provider(&description) => {
                    // The context provider's describe also carries the reminder
                    // templates its sends name. The typed description drops
                    // that extension, so read it from the raw reply here.
                    if modules.iter().any(|entry| {
                        entry["module_id"] == module && super::context_provider::claims(entry)
                    }) {
                        match super::reminders::discovered_sender(module, &reply) {
                            Some(sender) => self.cache.mark_reminder_sender(module, sender),
                            None if reply.get("reminder_templates").is_some() => eprintln!(
                                "[preflight] {module} advertised reminder templates core could not verify; its plan sender carries none"
                            ),
                            None => {}
                        }
                    }
                    let presets = presets_from_answer(module, &reply, None).unwrap_or_default();
                    let mut cache = self.cache.state();
                    if !presets.is_empty() {
                        cache.role_presets.insert(module.to_owned(), presets);
                    }
                    cache.verified.insert(module.to_owned(), description);
                    Ok(Discovery::Confirmed)
                }
                Ok(_) => {
                    self.log_provider_skip(
                        module,
                        "role.describe",
                        "",
                        "rule=tool_provider_confirmation_required missing=tool-provider/v1/tool.catalog",
                    );
                    Ok(Discovery::Unconfirmed)
                }
                Err(error) => {
                    self.log_provider_skip(
                        module,
                        "role.describe",
                        "",
                        &format!("decode failed: {error}"),
                    );
                    Err(PreflightError::Malformed {
                        module: module.to_owned(),
                        message: format!("role.describe decode failed: {error}"),
                    })
                }
            },
            Ok(Err(error)) => Err(error),
            Err(_) => Err(PreflightError::Timeout {
                module: module.to_owned(),
                stage: "role.describe",
                elapsed_ms: started.elapsed().as_millis(),
            }),
        }
    }

    /// The manifest for `module` at `preset` and `params`: the cached one when
    /// it is current, otherwise a fresh preflight. `refresh` skips the cache,
    /// as after a runner reported the plan stale.
    pub async fn manifest(
        &self,
        module: &str,
        cwd: &Path,
        preset: &str,
        params: &Map<String, Value>,
        refresh: bool,
    ) -> Result<Manifest, PreflightError> {
        self.manifest_with_notice_templates(module, cwd, preset, params, refresh, false)
            .await
    }

    pub async fn manifest_with_notice_templates(
        &self,
        module: &str,
        cwd: &Path,
        preset: &str,
        params: &Map<String, Value>,
        refresh: bool,
        notice_templates: bool,
    ) -> Result<Manifest, PreflightError> {
        let params = self.catalog_params(module, params);
        self.tool_manifest(module, cwd, preset, &params, refresh, notice_templates)
            .await
    }

    /// Ask for display guides for every tool in the inventory's chosen preset.
    /// Keep the catalog used by composition separate, even when its params
    /// happen to match, and never replace the inventory's tools or modes.
    pub async fn attach_inventory_guides(
        &self,
        module: &str,
        cwd: &Path,
        preset: &str,
        params: &Map<String, Value>,
        manifest: &mut Manifest,
    ) {
        if manifest.tools.is_empty() || !self.cache.role_supports(module, CATALOG_TOOLS) {
            return;
        }
        let tools: BTreeSet<_> = manifest.tools.iter().map(|tool| &tool.name).collect();
        let mut params = self.catalog_params(module, params);
        params.insert("tools".into(), json!(tools));
        self.cache.omit_unserved_tools(module, &mut params);
        let mut key = self.key(module, cwd, preset, &params);
        key.inventory_guides = true;
        if let Ok(selected) = self.manifest_request_for_key(key, &params, false).await {
            manifest
                .capability_guides
                .extend(selected.capability_guides);
        }
    }

    pub(crate) async fn persona_tool_manifest(
        &self,
        module: &str,
        cwd: &Path,
        preset: &str,
        params: &Map<String, Value>,
        refresh: bool,
    ) -> Result<Manifest, PreflightError> {
        // A failed narrowing request makes the added tools unserved, not the
        // provider's already composed base tools unavailable.
        self.manifest_request(module, cwd, preset, params, refresh, false, false)
            .await
    }

    /// Relays can select from the full catalog themselves. Plexus only
    /// serves tools through named catalogs, so use its listed search preset.
    pub(super) async fn relay_catalog(
        &self,
        module: &str,
        cwd: &Path,
        preset: &str,
        refresh: bool,
    ) -> Result<(Manifest, Option<String>), PreflightError> {
        let params = Map::new();
        let default = self
            .tool_manifest(module, cwd, "", &params, refresh, false)
            .await?;
        if !self.relay_uses_named_catalog(module, &default, preset) {
            return Ok((default, None));
        }
        self.tool_manifest(module, cwd, preset, &params, refresh, false)
            .await
            .map(|manifest| (manifest, Some(preset.to_owned())))
    }

    fn relay_uses_named_catalog(&self, module: &str, default: &Manifest, preset: &str) -> bool {
        module == crate::web_search_relay::PLEXUS_MODULE_ID
            && default.tools.is_empty()
            && (default.presets.iter().any(|listed| listed == preset)
                || self
                    .cache
                    .state()
                    .role_presets
                    .get(module)
                    .is_some_and(|presets| presets.iter().any(|listed| listed == preset)))
    }

    /// The capability tags in the module's own description, as last discovered.
    pub fn role_capabilities(&self, module: &str) -> Vec<String> {
        self.cache
            .role_description(module)
            .map(|role| role.tool_capabilities)
            .unwrap_or_default()
    }

    pub async fn relay_guide_manifest(&self, module: &str, cwd: &Path) -> Option<Manifest> {
        let params = Map::new();
        let default = self
            .guide_manifest_request(module, cwd, "", &params)
            .await?;
        let preset = super::plan::SessionKind::Head.role_preset();
        if self.relay_uses_named_catalog(module, &default, preset) {
            self.guide_manifest_request(module, cwd, preset, &params)
                .await
        } else {
            Some(default)
        }
    }

    pub async fn guide_manifest(
        &self,
        module: &str,
        cwd: &Path,
        preset: &str,
        params: &Map<String, Value>,
    ) -> Option<Manifest> {
        let params = self.catalog_params(module, params);
        self.guide_manifest_request(module, cwd, preset, &params)
            .await
    }

    /// Take the names out of a guide request's `tools` that the provider doesn't
    /// serve here. A provider refuses the whole request for one such name, and
    /// this read isn't bound to the agent's project, so it can serve fewer tools
    /// than the agent has. Without an answer the names stay as they are.
    pub async fn name_only_served_tools(
        &self,
        module: &str,
        cwd: &Path,
        preset: &str,
        params: &mut Map<String, Value>,
    ) {
        if !params.contains_key("tools") {
            return;
        }
        let mut unnamed = params.clone();
        remove_tools_param(&mut unnamed);
        let Some(served) = self.guide_manifest(module, cwd, preset, &unnamed).await else {
            return;
        };
        let mut none_left = false;
        if let Some(names) = params.get_mut("tools").and_then(Value::as_array_mut) {
            names.retain(|name| served.tools.iter().any(|tool| name == tool.name.as_str()));
            none_left = names.is_empty();
        }
        if none_left {
            remove_tools_param(params);
        }
    }

    async fn guide_manifest_request(
        &self,
        module: &str,
        cwd: &Path,
        preset: &str,
        params: &Map<String, Value>,
    ) -> Option<Manifest> {
        // A missing guide must not make an otherwise usable head plan unavailable.
        self.manifest_request(module, cwd, preset, params, false, false, false)
            .await
            .ok()
            .or_else(|| self.cache.last(&self.key(module, cwd, preset, params)))
    }

    /// Preflight the exact catalog a runner will fetch, with no provider params.
    pub(crate) async fn direct_catalog(
        &self,
        module: &str,
        cwd: &Path,
        preset: &str,
        refresh: bool,
    ) -> Result<Option<(Manifest, Option<String>)>, PreflightError> {
        let described = self
            .cache
            .state()
            .role_presets
            .get(module)
            .cloned()
            .unwrap_or_default();
        let params = Map::new();
        let listed = if described.is_empty() {
            let default = self
                .tool_manifest(module, cwd, "", &params, refresh, false)
                .await?;
            if default.presets.is_empty() {
                return Ok(Some((default, None)));
            }
            default.presets
        } else {
            described
        };
        if !listed.iter().any(|listed| listed == preset) {
            self.log_provider_skip(
                module,
                "direct_catalog_preset",
                preset,
                "the provider lists presets but not the one this session needs; prefrontal leaves it out of the plan",
            );
            return Ok(None);
        }
        self.tool_manifest(module, cwd, preset, &params, refresh, false)
            .await
            .map(|manifest| Some((manifest, Some(preset.to_owned()))))
    }

    async fn tool_manifest(
        &self,
        module: &str,
        cwd: &Path,
        preset: &str,
        params: &Map<String, Value>,
        refresh: bool,
        notice_templates: bool,
    ) -> Result<Manifest, PreflightError> {
        self.begin_required_fetch(module, "tool.catalog");
        let result = self
            .manifest_request(
                module,
                cwd,
                preset,
                params,
                refresh,
                false,
                notice_templates,
            )
            .await;
        self.record_unavailable(module, "tool.catalog", &result);
        if let Err(error) = &result {
            self.log_provider_skip(module, "tool.catalog", preset, &error.to_string());
        }
        result
    }

    pub fn catalog_fingerprints(
        &self,
        spec: &super::plan::PlanSpec,
        cwd: &Path,
        aft_notice_templates: bool,
    ) -> super::provider::CatalogFingerprints {
        spec.tool_items
            .iter()
            .filter_map(|tool| {
                let item = &tool.item;
                let mut key = self.key(
                    &item.provider,
                    cwd,
                    item.preset.as_deref().unwrap_or(""),
                    &item.params,
                );
                key.notice_templates =
                    item.provider == super::plan::AFT_PROVIDER && aft_notice_templates;
                let fingerprint = self.cache.fresh(&key)?.fingerprint()?;
                Some((item.provider.clone(), fingerprint))
            })
            .collect()
    }

    pub(crate) fn cached_tool_definitions(
        &self,
        item: &super::plan::PlanItem,
        cwd: &Path,
    ) -> Vec<Value> {
        let key = self.key(
            &item.provider,
            cwd,
            item.preset.as_deref().unwrap_or(""),
            &item.params,
        );
        self.cache
            .fresh(&key)
            .map(|manifest| manifest.catalog_tools)
            .unwrap_or_default()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn port_for_tests(&self) -> &P {
        &self.port
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn port_mut_for_tests(&mut self) -> &mut P {
        &mut self.port
    }

    /// A step-transform provider's declaration for `preset`, under the same
    /// deadline as a catalog preflight, or under `limit` when that is shorter.
    pub async fn step_declaration(
        &self,
        module: &str,
        cwd: &Path,
        preset: &str,
        limit: Option<Duration>,
    ) -> Result<StepDeclaration, PreflightError> {
        let started = tokio::time::Instant::now();
        let deadline = limit.map_or(self.deadline, |limit| limit.min(self.deadline));
        tokio::time::timeout(deadline, self.port.step_declaration(module, cwd, preset))
            .await
            .unwrap_or_else(|_| {
                Err(PreflightError::Timeout {
                    module: module.to_owned(),
                    stage: "transform.declare",
                    elapsed_ms: started.elapsed().as_millis(),
                })
            })
    }

    /// Preflight the same text-only request a runner will fetch for a text item.
    pub async fn text_manifest(
        &self,
        module: &str,
        cwd: &Path,
        preset: &str,
        refresh: bool,
    ) -> Result<Manifest, PreflightError> {
        self.begin_required_fetch(module, "system_text");
        let result = self
            .manifest_request(module, cwd, preset, &Map::new(), refresh, true, false)
            .await;
        self.record_unavailable(module, "system_text", &result);
        result
    }

    async fn manifest_request(
        &self,
        module: &str,
        cwd: &Path,
        preset: &str,
        params: &Map<String, Value>,
        refresh: bool,
        system_text: bool,
        notice_templates: bool,
    ) -> Result<Manifest, PreflightError> {
        self.left_out.check(module, "tool.catalog")?;
        let mut key = self.key(module, cwd, preset, params);
        key.system_text = system_text;
        key.notice_templates = notice_templates;
        self.manifest_request_for_key(key, params, refresh).await
    }

    pub(super) async fn manifest_request_for_key(
        &self,
        key: CacheKey,
        params: &Map<String, Value>,
        refresh: bool,
    ) -> Result<Manifest, PreflightError> {
        let module = key.module.as_str();
        let cwd = key.cwd.as_path();
        let preset = key.preset.as_str();
        let system_text = key.system_text;
        let notice_templates = key.notice_templates;
        if !refresh {
            if let Some(manifest) = self.cache.fresh(&key) {
                return Ok(manifest);
            }
        }
        let _slot = self
            .gate
            .acquire()
            .await
            .map_err(|message| PreflightError::Transport {
                module: module.to_owned(),
                stage: "tool.catalog queue",
                code: "preflight_queue_timeout".into(),
                message,
            })?;
        // A launch ahead of us may have filled this key while we queued.
        if !refresh {
            if let Some(manifest) = self.cache.fresh(&key) {
                return Ok(manifest);
            }
        }
        // No composition: a preflight never sees the provider's peers.
        let mut request = json!({"params": Value::Object(params.clone())});
        if system_text {
            request = if preset.is_empty() {
                json!({"system_text": {}})
            } else {
                json!({"params": {}, "system_text": {"preset": preset, "params": params}})
            };
        } else if !preset.is_empty() {
            request["preset"] = json!(preset);
        }
        if notice_templates {
            request["notice_templates"] = json!(true);
        }
        let started = tokio::time::Instant::now();
        let fetch = async {
            let answer = self.port.catalog(module, cwd, request.clone()).await?;
            if is_digest_only_answer(&answer) {
                // A digest probe omits metadata, not just tools. Ask for the
                // full answer before deciding which presets the provider serves.
                self.port.catalog(module, cwd, request).await
            } else {
                Ok(answer)
            }
        };
        match tokio::time::timeout(self.deadline, fetch).await {
            Ok(Ok(answer)) => {
                let manifest = manifest_from_answer_with_notice_templates(
                    module,
                    &answer,
                    (!system_text && !preset.is_empty()).then_some(preset),
                    notice_templates,
                )?;
                // Core's preflight route is shared by every agent, so these
                // warnings name the provider only.
                self.diagnostics
                    .omitted_tool_warnings
                    .warn("", module, &manifest.omitted);
                self.cache.store(key, manifest.clone());
                Ok(manifest)
            }
            Ok(Err(error)) if self.require_complete_fetches && error.is_retryable() => {
                self.cache.last(&key).ok_or(error)
            }
            Ok(Err(error)) => Err(error),
            Err(_) => self.cache.last(&key).ok_or(PreflightError::Timeout {
                module: module.to_owned(),
                stage: "tool.catalog",
                elapsed_ms: started.elapsed().as_millis(),
            }),
        }
    }
}

/// Keep provider replies readable and bounded, including multibyte error messages.
pub fn bounded_diagnostic(message: &str) -> String {
    let mut chars = message.chars();
    let mut bounded: String = chars.by_ref().take(400).collect();
    if chars.next().is_some() {
        bounded.push('…');
    }
    bounded
}

#[cfg(test)]
#[path = "preflight_tests.rs"]
mod tests;
