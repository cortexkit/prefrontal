use super::ManagerRuntime;
use crate::worker_liveness::idle_wait;
use prefrontal_core::manager::ManagerTaskRecord;
use std::borrow::Borrow;
use std::sync::Arc;

impl ManagerRuntime {
    pub async fn recover_idle_masons(
        self: &Arc<Self>,
        now: i64,
        census: Option<&[Arc<ManagerTaskRecord>]>,
    ) {
        idle_wait::recover_idle_masons(&self.store, &self.work_context(), now, census).await;
    }

    pub async fn recover_idle_masons_from(
        self: &Arc<Self>,
        now: i64,
        tasks: &[impl Borrow<ManagerTaskRecord>],
    ) {
        idle_wait::recover_idle_masons_from(&self.store, &self.work_context(), now, tasks).await;
    }
}
