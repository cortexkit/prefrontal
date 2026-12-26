//! Timers for work that must not wait for a worker's or a runner's answer.

use super::*;

impl ManagerRuntime {
    /// Start queued workers whose place is free, once a second and never two passes at once.
    /// The queue heals itself: a place freed without a promotion, or a task queued by a restart,
    /// is found on the next tick.
    pub(super) async fn serve_queued_launches(self: Arc<Self>) {
        let mut tick = tokio::time::interval(Duration::from_millis(FAST_TICK_MS));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            self.run_cadence_pass(
                "promote_queued",
                self.work.promote_queued_now(self.owned_work_ports()),
            )
            .await;
        }
    }

    /// End waits for a person whose time is up. The drains can spend minutes on slow runners,
    /// so these deadlines have a timer and a clock of their own.
    pub(super) async fn serve_user_deadlines(self: Arc<Self>) {
        let mut tick = tokio::time::interval(Duration::from_millis(SLOW_SWEEP_MS));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            // This timer waits for no runner and no person's answer, so a long gap between its
            // passes means that the computer slept.
            self.work.awake.note_pass(&self.store, now_ms());
            // Expiry is local even while basal or the event bus is down;
            // piggyback notices must not depend on receiving its event.
            let expire = async { self.store.flow_template_expire(now_ms()) };
            if let Some(Err(error)) = self.run_cadence_pass("flow_template_expiry", expire).await {
                crate::log_throttle::throttled!(warn, "flow_template.expiry", error.to_string(); %error, "flow.template.expiry_retry");
            }
            self.run_cadence_pass("user_veto", self.run_user_veto_pass())
                .await;
        }
    }

    /// Let work go on with its stated default once a person's time to object is over.
    pub(super) async fn run_user_veto_pass(&self) {
        if self.silence_loops_enabled() {
            self.proceed_elapsed_user_asks(now_ms()).await;
        }
    }

    pub(super) fn silence_loops_enabled(&self) -> bool {
        match self.store.cadence_silence_loops_enabled() {
            Ok(enabled) => enabled,
            Err(e) => {
                eprintln!("[manager] cadence config read failed: {e}");
                false
            }
        }
    }
}
