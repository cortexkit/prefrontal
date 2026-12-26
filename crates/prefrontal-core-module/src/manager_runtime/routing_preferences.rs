use std::sync::Arc;

use super::ManagerRuntime;

impl ManagerRuntime {
    pub fn routing_preferences_changed(self: &Arc<Self>) {
        self.routing_preferences_changed_at(self.shared_ctx.clock.now_ms());
    }

    /// `hint_at` is when the hint arrived, even when delivery to the schedulers was coalesced.
    pub fn routing_preferences_changed_at(self: &Arc<Self>, hint_at: i64) {
        // The log keeps `tracing` events only from WARN up, and this one is no warning.
        eprintln!(
            "[{}] routing's preferences changed; launches and reviews that wait for a model ask it again",
            prefrontal_core::MODULE_ID
        );
        self.work.routing_preferences_changed(hint_at);
        let runtime = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            if let Err(error) = runtime.store.inbox_supply_changed(hint_at) {
                tracing::warn!(%error, "waiting chats could not be checked again after routing's notice");
            }
            runtime
                .campaign
                .routing_preferences_changed(runtime.campaign_ports(), hint_at);
        });
        let runtime = Arc::clone(self);
        tokio::spawn(async move {
            let work = Arc::clone(&runtime.work);
            let due = tokio::task::spawn_blocking(move || work.recheck_held_launches()).await;
            if due.is_ok_and(|due| due) {
                let ports = runtime.owned_work_ports();
                runtime.work.promote_queued(ports).await;
            }
        });
    }
}
