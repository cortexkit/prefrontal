use super::{catalog::Snapshot, Arc, RunnerHeadBinding};
use std::collections::{BTreeMap, BTreeSet};
use tokio::sync::watch;

pub(in crate::runner_head_runtime) struct Compositions {
    updates: watch::Receiver<Option<Arc<Snapshot>>>,
    observed: BTreeMap<String, Observation>,
}

struct Observation {
    sequence: u64,
    runner_module: String,
    harness: String,
    native_session: String,
    adopted_at_ms: Option<i64>,
}

impl Observation {
    fn matches(&self, binding: &RunnerHeadBinding) -> bool {
        self.runner_module == binding.runner_module
            && self.harness == binding.harness
            && self.native_session == binding.native_session
            && self.adopted_at_ms == binding.adopted_at_ms
    }
}

impl Compositions {
    pub(super) fn new(updates: watch::Receiver<Option<Arc<Snapshot>>>) -> Self {
        Self {
            updates,
            observed: BTreeMap::new(),
        }
    }

    pub(in crate::runner_head_runtime) fn current_sequence(&self) -> Option<u64> {
        self.updates
            .borrow()
            .as_ref()
            .map(|snapshot| snapshot.sequence)
    }

    pub(in crate::runner_head_runtime) fn record(
        &mut self,
        binding: &RunnerHeadBinding,
        sequence: u64,
    ) {
        self.observed.insert(
            binding.agent_id.clone(),
            Observation {
                sequence,
                runner_module: binding.runner_module.clone(),
                harness: binding.harness.clone(),
                native_session: binding.native_session.clone(),
                adopted_at_ms: binding.adopted_at_ms,
            },
        );
    }

    pub(super) fn covers(&self, binding: &RunnerHeadBinding, sequence: u64) -> bool {
        self.observed
            .get(&binding.agent_id)
            .is_some_and(|observation| {
                observation.sequence >= sequence && observation.matches(binding)
            })
    }

    pub(super) fn retain_live(&mut self, bindings: &[Arc<RunnerHeadBinding>]) {
        let live: BTreeSet<_> = bindings
            .iter()
            .map(|binding| binding.agent_id.as_str())
            .collect();
        self.observed
            .retain(|agent, _| live.contains(agent.as_str()));
    }
}
