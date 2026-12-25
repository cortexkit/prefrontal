use std::borrow::Borrow;
use std::sync::Arc;

use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::write_ledger::store_labelled;

use super::{now_ms, ManagerRuntime};

impl ManagerRuntime {
    pub fn launch_completion_recovery(
        self: &Arc<Self>,
        tasks: Option<&[impl Borrow<ManagerTaskRecord>]>,
    ) {
        if let Some(tasks) = tasks {
            self.work.seed_completion_retries(tasks);
        }
        // A slow status or transcript read must not block local slot/create recovery.
        if let Some(guard) = self.work.claim_completion_retry_pass() {
            let rt = Arc::clone(self);
            tokio::spawn(store_labelled(
                "worker_liveness.completion_retry",
                async move {
                    let _guard = guard;
                    rt.work
                        .run_completion_retries(rt.work_context().ports)
                        .await;
                },
            ));
        }
        let now = now_ms();
        // The unconditional floor keeps its own slower cadence and durable candidate selection.
        if let Some(guard) = self.work.claim_unconditional_completion_sweep_due(now) {
            let rt = Arc::clone(self);
            tokio::spawn(store_labelled(
                "worker_liveness.completion_sweep",
                async move {
                    let _guard = guard;
                    let _ = rt.run_unconditional_completion_sweep(now).await;
                },
            ));
        }
    }
}
