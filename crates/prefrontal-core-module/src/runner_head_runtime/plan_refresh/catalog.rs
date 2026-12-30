//! Select automatic head refreshes from the module entries that actually changed.

use super::{
    plans::{Head, PlanUse},
    Arc, CatalogList, Duration, ManagerRuntime,
};
use crate::fetch_plan::{
    active_persona_tool_tags,
    capability::{CHAT_GATEWAY_CAPABILITY, REPOSITORY_READ},
    preflight::{describe_confirms_tool_provider, PreflightPort, PREFLIGHT_DEADLINE},
};
use crate::persona::tool_gate::CODEMODE_CAPABILITY;
use cortexkit_role_tool_provider::describe::RoleDescribe;
use prefrontal_base::{flow_approvals, runner_head_refresh::started_without_providers};
use prefrontal_core_store::AlfonsoCoreStore;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};
use subc_control::CatalogEntry;
use tokio::sync::watch;

const CONTEXT_PROVIDER: &str = cortexkit_role_compaction::COMPACTION_PROVIDES;
const APP_SERVER: &str = "app-server/v1";

pub(super) struct Snapshot {
    pub(super) sequence: u64,
    pub(super) list: Arc<CatalogList>,
}

impl Snapshot {
    pub(super) fn model_runner(&self) -> Option<&CatalogEntry> {
        self.list
            .modules
            .iter()
            .find(|entry| entry.module_id == crate::session_ref::BROCA_RUNNER)
    }
}

pub(super) fn publish(
    snapshots: &watch::Sender<Option<Arc<Snapshot>>>,
    list: impl Into<Arc<CatalogList>>,
) {
    let list = list.into();
    snapshots.send_if_modified(|previous| {
        if previous
            .as_ref()
            .is_some_and(|snapshot| snapshot.list == list)
        {
            return false;
        }
        // The daemon's generation can restart when the daemon reconnects.
        let sequence = previous
            .as_ref()
            .map_or(1, |snapshot| snapshot.sequence + 1);
        *previous = Some(Arc::new(Snapshot { sequence, list }));
        true
    });
}

pub(super) async fn follow(
    manager: &ManagerRuntime,
    snapshots: watch::Sender<Option<Arc<Snapshot>>>,
) {
    let slot = manager.catalog_consumer();
    loop {
        if let Ok(consumer) = crate::catalog_follower::shared_daemon_catalog_consumer(
            manager.connection_file(),
            &slot,
        )
        .await
        {
            // Subscribe before reading the baseline, so a change during the read
            // cannot be missed. The shared follower reopens on daemon reconnect.
            let mut changes = consumer.catalog_changes();
            if let Ok(Ok(baseline)) =
                tokio::time::timeout(Duration::from_secs(3), consumer.catalog_list()).await
            {
                publish(&snapshots, baseline);
                while changes.changed().await.is_ok() {
                    // A disconnect is not a report that every provider was removed.
                    if let Some(current) = consumer.watched_catalog() {
                        if let Some(previous) = snapshots.borrow().as_ref() {
                            invalidate_changed_describes(&previous.list, &current);
                        }
                        publish(&snapshots, current);
                    } else {
                        crate::fetch_plan::production::shared_cache().invalidate_all();
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}

fn invalidate_changed_describes(previous: &CatalogList, current: &CatalogList) {
    let cache = crate::fetch_plan::production::shared_cache();
    for old in &previous.modules {
        if !current.modules.iter().any(|entry| entry == old) {
            cache.invalidate_module(&old.module_id);
        }
    }
}

#[derive(Default)]
pub(super) struct Changes {
    pub(super) sequence: u64,
    modules: BTreeSet<String>,
    ready_modules: BTreeSet<String>,
    prefrontal_ready: bool,
    ready_tools: BTreeSet<String>,
    tool_tags: BTreeSet<String>,
    context_providers: BTreeSet<String>,
    app_servers: BTreeSet<String>,
    new_context: bool,
    new_app_server: bool,
    basal_registered: bool,
    new_basal: bool,
    /// Heads whose plan came without one of the modules that are ready now:
    /// after a move, or because their session was started without it.
    waiting_heads: BTreeSet<String>,
}

fn provides(entry: &CatalogEntry) -> impl Iterator<Item = &str> {
    entry
        .capabilities
        .iter()
        .flat_map(|caps| caps.provides.iter().map(String::as_str))
}

impl Changes {
    pub(super) fn merge(&mut self, newer: Self) {
        self.sequence = self.sequence.max(newer.sequence);
        if newer.modules.contains(prefrontal_core::MODULE_ID) {
            self.prefrontal_ready = newer.prefrontal_ready;
        }
        self.ready_modules.retain(|id| !newer.modules.contains(id));
        self.ready_modules.extend(newer.ready_modules);
        self.modules.extend(newer.modules);
        self.ready_tools.extend(newer.ready_tools);
        self.tool_tags.extend(newer.tool_tags);
        self.context_providers.extend(newer.context_providers);
        self.app_servers.extend(newer.app_servers);
        self.new_context |= newer.new_context;
        self.new_app_server |= newer.new_app_server;
        self.new_basal |= newer.new_basal;
        self.basal_registered = newer.basal_registered;
    }

    pub(super) fn initial(current: &Snapshot) -> Option<Self> {
        // The first catalog is a baseline for other providers. A refresh refused
        // during prefrontal's restart may already be waiting for this ready entry.
        current
            .list
            .modules
            .iter()
            .any(|entry| entry.module_id == prefrontal_core::MODULE_ID && entry.ready)
            .then(|| Self {
                sequence: current.sequence,
                prefrontal_ready: true,
                ..Self::default()
            })
    }

    pub(super) fn between(previous: &Snapshot, current: &Snapshot) -> Option<Self> {
        Self::from_entries(
            &previous.list.modules,
            &current.list.modules,
            current.sequence,
        )
    }

    fn from_entries(
        previous: &[CatalogEntry],
        current: &[CatalogEntry],
        sequence: u64,
    ) -> Option<Self> {
        let before: BTreeMap<_, _> = previous
            .iter()
            .map(|entry| (&entry.module_id, entry))
            .collect();
        let after: BTreeMap<_, _> = current
            .iter()
            .map(|entry| (&entry.module_id, entry))
            .collect();
        // Entries carry readiness and spawn identity as well as declarations.
        // A restart is visible even if the watch coalesces its down and up edges.
        let modules: BTreeSet<_> = before
            .keys()
            .chain(after.keys())
            .filter(|id| before.get(*id) != after.get(*id))
            .map(|id| (*id).to_string())
            .collect();
        if modules.is_empty() {
            return None;
        }
        let claimants = |tag| {
            previous
                .iter()
                .chain(current)
                .filter(|entry| provides(entry).any(|cap| cap == tag))
                .map(|entry| entry.module_id.clone())
                .collect()
        };
        let ready_changed = || {
            current
                .iter()
                .filter(|entry| entry.ready && modules.contains(&entry.module_id))
        };
        let new_context =
            ready_changed().any(|entry| provides(entry).any(|cap| cap == CONTEXT_PROVIDER));
        let new_app_server =
            ready_changed().any(|entry| provides(entry).any(|cap| cap == APP_SERVER));
        let new_basal = ready_changed().any(|entry| {
            entry.module_id == "basal"
                && provides(entry).any(|cap| cap == flow_approvals::CAPABILITY)
        });
        let basal_registered = current.iter().any(|entry| entry.module_id == "basal");
        let mut ready_tools = BTreeSet::new();
        let mut tool_tags = BTreeSet::new();
        for entry in
            ready_changed().filter(|entry| provides(entry).any(|cap| cap == "tool-provider/v1"))
        {
            ready_tools.insert(entry.module_id.clone());
            tool_tags.extend(provides(entry).map(str::to_owned));
        }
        let ready_modules: BTreeSet<_> = ready_changed()
            .map(|entry| entry.module_id.clone())
            .collect();
        let prefrontal_ready = ready_modules.contains(prefrontal_core::MODULE_ID);
        Some(Self {
            sequence,
            modules,
            ready_modules,
            prefrontal_ready,
            ready_tools,
            tool_tags,
            context_providers: claimants(CONTEXT_PROVIDER),
            app_servers: claimants(APP_SERVER),
            new_context,
            new_app_server,
            new_basal,
            basal_registered,
            waiting_heads: BTreeSet::new(),
        })
    }

    pub(super) fn find_waiting_heads(&mut self, store: &AlfonsoCoreStore) {
        let mut ready_tools = self
            .ready_tools
            .intersection(&self.ready_modules)
            .peekable();
        if ready_tools.peek().is_none() {
            return;
        }
        let mut left_out = started_without_providers(store);
        let started_without: Vec<_> = ready_tools
            .clone()
            .filter_map(|module| left_out.remove(module))
            .flatten()
            .collect();
        match store.heads_waiting_for_move_tools(ready_tools.map(String::as_str)) {
            Ok(heads) => self.waiting_heads = heads,
            Err(error) => {
                tracing::warn!(%error, "could not read the missing tool providers recorded for moved Fonsos")
            }
        }
        self.waiting_heads.extend(started_without);
    }

    pub(super) async fn describe_new_candidates(
        &mut self,
        port: &dyn PreflightPort,
        heads: &[Arc<Head>],
    ) {
        for module in &self.ready_tools {
            if prefrontal_core::is_self(module) {
                continue;
            }
            let Some(head) = heads.iter().find(|head| !head.plan.uses_module(module)) else {
                continue;
            };
            // Tool-level claims live in role.describe. This probe only selects
            // heads to wake; their real preflight still uses each head's scope.
            let Ok(Ok(reply)) = tokio::time::timeout(
                PREFLIGHT_DEADLINE,
                port.describe(module, Path::new(&head.summary.project_root)),
            )
            .await
            else {
                continue;
            };
            let Ok(role) = serde_json::from_value::<RoleDescribe>(reply) else {
                continue;
            };
            if describe_confirms_tool_provider(&role) {
                self.tool_tags.extend(role.tool_capabilities);
            }
        }
    }

    /// Whether this change concerns the head `agent`, whose accepted plan uses `plan`.
    pub(super) fn affects(&self, agent: &str, plan: &PlanUse, store: &AlfonsoCoreStore) -> bool {
        if self.waiting_heads.contains(agent) || self.modules.iter().any(|id| plan.uses_module(id))
        {
            return true;
        }
        if !self.modules.is_empty()
            && store
                .mail_tool_modules(agent)
                .is_ok_and(|providers| !providers.is_disjoint(&self.modules))
        {
            return true;
        }
        if self.prefrontal_ready
            && store
                .typed_runner_head_has_refused_fetch(
                    agent,
                    prefrontal_core::MODULE_ID,
                    "module_warming",
                )
                .unwrap_or(false)
        {
            return true;
        }
        // A refused plan never replaces the accepted binding. Its provider can
        // be missing from the plan normally used to select affected heads.
        if !self.ready_modules.is_empty()
            && [
                cortexkit_role_llm_runner::errors::SYSTEM_TEXT_PRESET_REQUIRED,
                "module_warming",
            ]
            .into_iter()
            .any(|code| {
                store
                    .typed_runner_head_refused_provider(agent, code)
                    .is_ok_and(|provider| {
                        provider.is_some_and(|id| self.ready_modules.contains(&id))
                    })
            })
        {
            return true;
        }
        // Check for an unserved request, not simply a tool-provider claim.
        // Runner and routing availability alone do not supply a missing item.
        if self.new_context && !self.context_providers.iter().any(|id| plan.uses_module(id))
            || self.new_app_server && !self.app_servers.iter().any(|id| plan.uses_module(id))
            || self.new_basal
        {
            return true;
        }
        if self.tool_tags.is_empty() {
            return false;
        }
        let missing = |tag: &str| self.tool_tags.contains(tag) && !plan.served.contains(tag);
        [REPOSITORY_READ, CHAT_GATEWAY_CAPABILITY]
            .into_iter()
            .any(missing)
            || !self.basal_registered && missing(CODEMODE_CAPABILITY)
            || active_persona_tool_tags(store, agent)
                .is_ok_and(|tags| tags.iter().any(|tag| missing(tag)))
    }

    pub(super) fn wakes_waiting_head(&self, agent: &str) -> bool {
        self.waiting_heads.contains(agent)
    }
}

/// The heads whose session was started without a tool provider that answers
/// again. A provider that was only stuck comes back without a change in the
/// module list, so the watcher asks it. Only `role.describe` is read here, once
/// per provider; the refresh reads the rest under each head's own scope.
pub(super) async fn heads_with_returned_providers(
    store: &AlfonsoCoreStore,
    port: &dyn PreflightPort,
    heads: &[Arc<Head>],
) -> BTreeSet<String> {
    let left_out = started_without_providers(store).into_iter();
    let asked = left_out.map(|(module, agents)| async move {
        let live: Vec<_> = heads
            .iter()
            .filter(|head| agents.contains(&head.summary.agent_id))
            .collect();
        let root = Path::new(&live.first()?.summary.project_root);
        let reply = tokio::time::timeout(PREFLIGHT_DEADLINE, port.describe(&module, root))
            .await
            .ok()?
            .ok()?;
        let role = serde_json::from_value::<RoleDescribe>(reply).ok()?;
        describe_confirms_tool_provider(&role).then(|| {
            live.iter()
                .map(|head| head.summary.agent_id.clone())
                .collect::<Vec<_>>()
        })
    });
    futures_util::future::join_all(asked)
        .await
        .into_iter()
        .flatten()
        .flatten()
        .collect()
}

#[cfg(test)]
#[path = "catalog_tests.rs"]
mod tests;
