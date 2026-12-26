use super::{catalog::Snapshot, plans::Head, Arc, RunnerHeadBinding};
use std::collections::{BTreeMap, BTreeSet};
use tokio::sync::watch;

pub(in crate::runner_head_runtime) struct Compositions {
    updates: watch::Receiver<Option<Arc<Snapshot>>>,
    observed: BTreeMap<String, Observation>,
}

/// The newest catalog that a head's composition has seen, and the session it was
/// composed for.
pub(in crate::runner_head_runtime) struct Observation {
    sequence: u64,
    runner_module: String,
    harness: String,
    native_session: String,
    adopted_at_ms: Option<i64>,
}

impl Observation {
    pub(in crate::runner_head_runtime) fn of(binding: &RunnerHeadBinding, sequence: u64) -> Self {
        Self {
            sequence,
            runner_module: binding.runner_module.clone(),
            harness: binding.harness.clone(),
            native_session: binding.native_session.clone(),
            adopted_at_ms: binding.adopted_at_ms,
        }
    }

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

    pub(super) fn record(&mut self, agent_id: String, observation: Observation) {
        self.observed.insert(agent_id, observation);
    }

    pub(super) fn covers(&self, binding: &RunnerHeadBinding, sequence: u64) -> bool {
        self.observed
            .get(&binding.agent_id)
            .is_some_and(|observation| {
                observation.sequence >= sequence && observation.matches(binding)
            })
    }

    pub(super) fn retain_live(&mut self, heads: &[Arc<Head>]) {
        let live: BTreeSet<_> = heads
            .iter()
            .map(|head| head.summary.agent_id.as_str())
            .collect();
        self.observed
            .retain(|agent, _| live.contains(agent.as_str()));
    }
}
