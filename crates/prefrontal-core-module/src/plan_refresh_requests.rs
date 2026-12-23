use std::{collections::BTreeSet, sync::Mutex};

use tokio::sync::Notify;

/// Coalesces hints by agent until the plan watcher can recompose their plans.
#[derive(Default)]
pub(crate) struct Requests {
    heads: Mutex<BTreeSet<String>>,
    pub(crate) ready: Notify,
    /// A Fonso's ability was turned on, off or changed, or the module that holds
    /// the abilities is back.
    pub(crate) ability_access: Notify,
}

pub(crate) static REQUESTS: Requests = Requests {
    heads: Mutex::new(BTreeSet::new()),
    ready: Notify::const_new(),
    ability_access: Notify::const_new(),
};

impl Requests {
    pub(crate) fn enqueue(&self, agent: &str) {
        self.heads.lock().unwrap().insert(agent.to_owned());
        self.ready.notify_one();
    }

    pub(crate) fn take(&self) -> BTreeSet<String> {
        std::mem::take(&mut *self.heads.lock().unwrap())
    }
}
