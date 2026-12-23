use std::time::Duration;

use prefrontal_core_module::manager_runtime::ManagerRuntime;
use tokio::{sync::mpsc, task::JoinHandle};

use crate::SharedStore;

/// A pending signal means "reload the running import", not "run this old ID".
/// One pending signal is enough even if start and retry race the driver.
pub(crate) struct Wake(mpsc::Sender<()>);

impl Wake {
    pub(crate) fn start(manager: &ManagerRuntime, store: SharedStore) -> (Self, JoinHandle<()>) {
        let (sender, mut receiver) = mpsc::channel(1);
        let wake = Self(sender);
        let driver = manager.import_run_driver();
        let worker = tokio::spawn(async move {
            repair_imported_residences(&store);
            while receiver.recv().await.is_some() {
                let mut delay = Duration::from_secs(1);
                loop {
                    let result = match store.running_import_id() {
                        Ok(Some(id)) => driver.run(&id).await,
                        Ok(None) => Ok(()),
                        Err(error) => Err(error),
                    };
                    let Err(error) = result else { break };
                    tracing::warn!(%error, "could not drive import; reloading its checkpoint");
                    // If the store can't persist a stop, the checkpoint still
                    // needs a driver as soon as the store is writable again.
                    if receiver.is_closed() {
                        return;
                    }
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(30));
                }
            }
        });
        wake.signal();
        (wake, worker)
    }

    pub(crate) fn signal(&self) {
        let _ = self.0.try_send(());
    }
}

/// Once per start, name the imported session in the residence of heads whose
/// import finished before the record step wrote it; see
/// `repair_imported_head_residences` in the store.
fn repair_imported_residences(store: &SharedStore) {
    match store.repair_imported_head_residences(prefrontal_base::clock::now_ms()) {
        Ok(repair) => {
            for agent_id in &repair.repaired {
                tracing::info!(%agent_id, "imported head's residence now names its runner session");
            }
            for (agent_id, reason) in &repair.left_alone {
                tracing::warn!(%agent_id, %reason, "left an imported head's residence as it was");
            }
        }
        Err(error) => {
            tracing::warn!(%error, "could not repair imported heads' residences");
        }
    }
}
