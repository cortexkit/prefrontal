//! What the watcher keeps of each live head's plan between passes.

use super::{Arc, BTreeSet, Value};
use prefrontal_core_store::runner_head::RunnerHeadBindingSummary;
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use std::collections::BTreeMap;

/// The parts of a plan that decide whether a catalog change concerns its head.
/// A decoded plan takes megabytes, most of it tool schemas and instruction
/// text, and every head has one.
#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct PlanUse {
    modules: BTreeSet<String>,
    /// The capability tags of the tools the plan serves.
    pub(super) served: BTreeSet<String>,
    pub(super) remote_routes: bool,
}

impl PlanUse {
    pub(super) fn of(plan: &Value) -> Self {
        let items = ["tool_items", "system_text_items", "step_transform_items"]
            .into_iter()
            .flat_map(|list| entries(&plan[list]))
            .map(|item| &item["provider"]);
        let modules = items
            .chain([&plan["compaction_item"]["provider"]])
            .chain(entries(&plan["senders"]).map(|sender| &sender["module"]))
            .chain(entries(&plan["readers"]));
        Self {
            modules: strings(modules),
            served: strings(
                entries(&plan["composition"]["providers"])
                    .flat_map(|item| entries(&item["tools"]))
                    .flat_map(|tool| entries(&tool["capabilities"])),
            ),
            remote_routes: entries(&plan["tool_items"]).any(|item| item.get("routes").is_some()),
        }
    }

    pub(super) fn uses_module(&self, module: &str) -> bool {
        self.modules.contains(module)
    }
}

fn entries(list: &Value) -> impl Iterator<Item = &Value> {
    list.as_array().into_iter().flatten()
}

fn strings<'a>(values: impl Iterator<Item = &'a Value>) -> BTreeSet<String> {
    values
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

#[derive(Debug)]
pub(super) struct Head {
    pub(super) summary: RunnerHeadBindingSummary,
    pub(super) plan: PlanUse,
}

/// The live heads of the last pass. Which heads are live always comes from a
/// new store read; a plan is read again only once its identity has changed.
#[derive(Default)]
pub(super) struct HeadPlans(BTreeMap<String, Arc<Head>>);

impl HeadPlans {
    /// The live heads, in agent order. Changed plans are decoded one at a time.
    pub(super) fn live(
        &mut self,
        store: &AlfonsoCoreStore,
    ) -> Result<Vec<Arc<Head>>, CoreStoreError> {
        let mut live = BTreeMap::new();
        for summary in store.live_runner_head_binding_summaries()? {
            let agent = summary.agent_id.clone();
            let kept = self.0.get(&agent).filter(|head| head.summary == summary);
            let head = if let Some(head) = kept {
                Arc::clone(head)
            } else {
                let Some(binding) = store.runner_head_binding(&agent)? else {
                    continue;
                };
                Arc::new(Head {
                    plan: PlanUse::of(&binding.plan),
                    // A plan accepted since the summaries were read is in use
                    // from now on. The next pass must still find the summary
                    // changed, so keep the one that was read.
                    summary,
                })
            };
            live.insert(agent, head);
        }
        self.0 = live;
        Ok(self.0.values().cloned().collect())
    }
}
