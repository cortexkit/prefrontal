use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use tokio::{
    runtime::Handle,
    sync::{watch, Notify},
};

use super::{driver::Driver, ports::*};
use crate::inbox::runner_head::RunnerHeadAdapter;

/// Own one task and one wake channel per switch id in the process.
#[derive(Clone)]
pub struct DriverRegistry {
    shared: Arc<Shared>,
    runtime: Handle,
}

pub(super) struct Shared {
    pub store: Arc<AlfonsoCoreStore>,
    pub thalamus: Arc<dyn Thalamus>,
    pub mc: Arc<dyn MagicContext>,
    pub broca: Arc<dyn ModelRunner>,
    pub aft: Arc<dyn Aft>,
    pub start: Arc<dyn Start>,
    pub notices: Arc<dyn Notices>,
    pub sends: Arc<RunnerHeadAdapter>,
    tasks: Mutex<HashMap<String, watch::Sender<()>>>,
    pub switch_stopped: Notify,
    #[cfg(test)]
    clock: (i64, tokio::time::Instant),
}

impl DriverRegistry {
    /// Create the registry on the runtime that will drive moves. Signals can
    /// then arrive from any thread, including callers outside that runtime.
    /// `sends` must share its queue state with the adapters that follow inbox
    /// sends, or a move and a follower could work on the same send.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        store: Arc<AlfonsoCoreStore>,
        thalamus: Arc<dyn Thalamus>,
        mc: Arc<dyn MagicContext>,
        broca: Arc<dyn ModelRunner>,
        aft: Arc<dyn Aft>,
        start: Arc<dyn Start>,
        notices: Arc<dyn Notices>,
        sends: Arc<RunnerHeadAdapter>,
    ) -> Self {
        Self {
            shared: Arc::new(Shared {
                store,
                thalamus,
                mc,
                broca,
                aft,
                start,
                notices,
                sends,
                tasks: Mutex::new(HashMap::new()),
                switch_stopped: Notify::new(),
                #[cfg(test)]
                clock: (crate::clock::now_ms(), tokio::time::Instant::now()),
            }),
            runtime: Handle::current(),
        }
    }

    /// Recover app-started moves at startup. The operator's manual prepare,
    /// commit and abort operations still own their own rows.
    pub fn start_existing(&self) -> Result<(), CoreStoreError> {
        // An update may know an answer at which the last version stopped.
        self.shared
            .store
            .resume_stuck_app_switch_aborts(self.shared.now())?;
        for id in self
            .shared
            .store
            .app_runner_head_switches_needing_driver()?
        {
            self.signal(&id);
        }
        Ok(())
    }

    /// Signal a running driver, or schedule a task to read the row. This does
    /// not touch the store or wait for the task.
    pub fn signal(&self, switch_id: &str) {
        self.spawn_or_signal(switch_id);
    }

    /// Wait until a switch that can't be undone any more stops halfway. The clean-up
    /// of retired Fonsos leaves such a switch alone while it runs, and nothing else
    /// tells it that it has to come back.
    pub async fn switch_stopped(&self) {
        self.shared.switch_stopped.notified().await;
    }

    pub(super) fn shared(&self) -> &Shared {
        &self.shared
    }

    #[cfg(test)]
    pub(super) fn now(&self) -> i64 {
        self.shared.now()
    }

    pub(super) fn spawn_or_signal(&self, switch_id: &str) -> Option<tokio::task::JoinHandle<()>> {
        let mut tasks = self.shared.tasks.lock().unwrap();
        if let Some(wake) = tasks.get(switch_id) {
            wake.send_replace(());
            return None;
        }
        let (sender, wake) = watch::channel(());
        tasks.insert(switch_id.to_owned(), sender.clone());
        let lease = Lease {
            id: switch_id.to_owned(),
            shared: self.shared.clone(),
            sender,
        };
        drop(tasks);
        Some(self.runtime.spawn(async move {
            let mut driver = Driver::new(&lease.shared, &lease.id, wake);
            loop {
                driver.drive().await;
                if lease.retire(&driver.wake) {
                    break;
                }
            }
        }))
    }
}

impl Shared {
    /// The client that reaches the runner module `module`.
    pub fn sealed_runner(&self, module: &str) -> &dyn SealedRunner {
        if module == "broca" {
            &*self.broca
        } else {
            &*self.thalamus
        }
    }

    pub fn now(&self) -> i64 {
        #[cfg(not(test))]
        {
            crate::clock::now_ms()
        }
        #[cfg(test)]
        {
            self.clock.0 + self.clock.1.elapsed().as_millis() as i64
        }
    }
}

struct Lease {
    id: String,
    shared: Arc<Shared>,
    sender: watch::Sender<()>,
}

impl Lease {
    fn retire(&self, wake: &watch::Receiver<()>) -> bool {
        let mut tasks = self.shared.tasks.lock().unwrap();
        // Check for a raced signal under the same lock used to send it. A
        // newer store write must get either this task or its replacement.
        if wake.has_changed().unwrap_or(false) {
            return false;
        }
        tasks.remove(&self.id);
        true
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut tasks = self.shared.tasks.lock().unwrap();
        if tasks
            .get(&self.id)
            .is_some_and(|sender| sender.same_channel(&self.sender))
        {
            tasks.remove(&self.id);
        }
    }
}
