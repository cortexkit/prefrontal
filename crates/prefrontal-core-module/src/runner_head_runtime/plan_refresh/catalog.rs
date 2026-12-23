//! Select automatic head refreshes from the module entries that actually changed.

use super::{Arc, CatalogList, Duration, ManagerRuntime, RunnerHeadBinding, Value};
use crate::fetch_plan::{
    active_persona_tool_tags,
    capability::{CHAT_GATEWAY_CAPABILITY, REPOSITORY_READ},
    preflight::{describe_confirms_tool_provider, PreflightPort, PREFLIGHT_DEADLINE},
};
use crate::persona::tool_gate::CODEMODE_CAPABILITY;
use cortexkit_role_tool_provider::describe::RoleDescribe;
use prefrontal_base::flow_approvals;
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
    list: CatalogList,
}

pub(super) fn publish(snapshots: &watch::Sender<Option<Arc<Snapshot>>>, list: CatalogList) {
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
    waiting_move_heads: BTreeSet<String>,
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
            waiting_move_heads: BTreeSet::new(),
        })
    }

    pub(super) fn find_waiting_move_heads(&mut self, store: &AlfonsoCoreStore) {
        let mut ready_tools = self
            .ready_tools
            .intersection(&self.ready_modules)
            .peekable();
        if ready_tools.peek().is_none() {
            return;
        }
        match store.heads_waiting_for_move_tools(ready_tools.map(String::as_str)) {
            Ok(heads) => self.waiting_move_heads = heads,
            Err(error) => {
                tracing::warn!(%error, "could not read the missing tool providers recorded for moved Fonsos")
            }
        }
    }

    pub(super) async fn describe_new_candidates(
        &mut self,
        port: &dyn PreflightPort,
        bindings: &[Arc<RunnerHeadBinding>],
    ) {
        for module in &self.ready_tools {
            if prefrontal_core::is_self(module) {
                continue;
            }
            let Some(binding) = bindings
                .iter()
                .find(|binding| !uses_module(&binding.plan, module))
            else {
                continue;
            };
            // Tool-level claims live in role.describe. This probe only selects
            // heads to wake; their real preflight still uses each head's scope.
            let Ok(Ok(reply)) = tokio::time::timeout(
                PREFLIGHT_DEADLINE,
                port.describe(module, Path::new(&binding.project_root)),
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

    pub(super) fn affects(&self, binding: &RunnerHeadBinding, store: &AlfonsoCoreStore) -> bool {
        let plan = &binding.plan;
        if self.waiting_move_heads.contains(&binding.agent_id)
            || self.modules.iter().any(|id| uses_module(plan, id))
        {
            return true;
        }
        if self.prefrontal_ready
            && store
                .typed_runner_head_has_refused_fetch(
                    &binding.agent_id,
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
                    .typed_runner_head_refused_provider(&binding.agent_id, code)
                    .is_ok_and(|provider| {
                        provider.is_some_and(|id| self.ready_modules.contains(&id))
                    })
            })
        {
            return true;
        }
        // Check for an unserved request, not simply a tool-provider claim.
        // Runner and routing availability alone do not supply a missing item.
        if self.new_context
            && !self
                .context_providers
                .iter()
                .any(|id| uses_module(plan, id))
            || self.new_app_server && !self.app_servers.iter().any(|id| uses_module(plan, id))
            || self.new_basal
        {
            return true;
        }
        if self.tool_tags.is_empty() {
            return false;
        }
        let served: BTreeSet<_> = entries(&plan["composition"]["providers"])
            .flat_map(|item| entries(&item["tools"]))
            .flat_map(|tool| entries(&tool["capabilities"]))
            .filter_map(Value::as_str)
            .collect();
        let missing = |tag: &str| self.tool_tags.contains(tag) && !served.contains(tag);
        [REPOSITORY_READ, CHAT_GATEWAY_CAPABILITY]
            .into_iter()
            .any(missing)
            || !self.basal_registered && missing(CODEMODE_CAPABILITY)
            || active_persona_tool_tags(store, &binding.agent_id)
                .is_ok_and(|tags| tags.iter().any(|tag| missing(tag)))
    }

    pub(super) fn wakes_waiting_move(&self, agent: &str) -> bool {
        self.waiting_move_heads.contains(agent)
    }
}

fn entries(list: &Value) -> impl Iterator<Item = &Value> {
    list.as_array().into_iter().flatten()
}

fn uses_module(plan: &Value, module: &str) -> bool {
    ["tool_items", "system_text_items", "step_transform_items"]
        .into_iter()
        .flat_map(|list| entries(&plan[list]))
        .any(|item| item["provider"] == module)
        || plan["compaction_item"]["provider"] == module
        || entries(&plan["senders"]).any(|sender| sender["module"] == module)
        || entries(&plan["readers"]).any(|reader| reader == module)
}

#[cfg(test)]
#[path = "catalog_tests.rs"]
mod tests;
