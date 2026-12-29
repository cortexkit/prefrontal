//! Timers for work that must not wait for a worker's or a runner's answer.

mod slept_countdowns;

use super::*;
use crate::bus::event_readers::{bounded, ReadFailure};

/// What a hint's read counts as when it panicked: it is tried again.
fn panicked() -> Result<(), ReadFailure> {
    Err(ReadFailure::Retry("the read panicked".into()))
}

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

    /// Start the timers that run beside the drains. They stop with `children`.
    pub(super) fn start_beside_drains(self: &Arc<Self>, children: &mut tokio::task::JoinSet<()>) {
        children.spawn(prefrontal_base::bus::room_hub::run_fanout(Arc::clone(
            &self.store,
        )));
        children.spawn(Arc::clone(self).serve_drain_owner_safety());
        children.spawn(Arc::clone(self).serve_user_deadlines());
        children.spawn(Arc::clone(self).serve_awake_clock(now_ms));
        children.spawn(Arc::clone(self).serve_late_results());
        children.spawn(Arc::clone(self).serve_settled_cards());
    }

    /// Pull late results every 5 seconds, and at once from a provider that says it has some.
    pub(super) async fn serve_late_results(self: Arc<Self>) {
        let cadence = &self.event_cadence;
        let mut tick = tokio::time::interval(Duration::from_secs(5));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let hint = tokio::select! {
                _ = tick.tick() => None,
                hint = cadence.late_results.next() => Some(hint),
            };
            let Some(hint) = hint else {
                let head_tools = &self.core_ctx.head_tools;
                let poll = head_tools.poll_late_results_with_cadence(Some(cadence));
                let polled = self
                    .cadence_panics
                    .run_pass("late_result_poll", poll, now_ms);
                if let Some(Err(error)) = polled.await {
                    eprintln!("[head-tools] late-result poll: {error}");
                }
                continue;
            };
            let drain = bounded(async {
                match self
                    .core_ctx
                    .head_tools
                    .drain_late_results(&hint.source)
                    .await
                {
                    Ok(None) => Ok(()),
                    Ok(Some(reason)) => Err(ReadFailure::Skipped(reason)),
                    Err(reason) => Err(ReadFailure::Retry(reason)),
                }
            });
            let drained = self
                .cadence_panics
                .run_pass("late_result_hint", drain, now_ms);
            let result = drained.await.unwrap_or_else(panicked);
            cadence.settle(&cadence.late_results, hint, result);
        }
    }

    /// Read the settled consent cards as soon as one is announced. The recovery timer also reads
    /// them from time to time. A lock around the read keeps the two from reading at once.
    pub(crate) async fn serve_settled_cards(self: Arc<Self>) {
        let cadence = &self.event_cadence;
        loop {
            let hint = cadence.settled_cards.next().await;
            let read = bounded(async {
                self.read_consent_event(now_ms())
                    .await
                    .map_err(|error| ReadFailure::Retry(error.message))
            });
            let read = self
                .cadence_panics
                .run_pass("settled_card_read", read, now_ms);
            let result = read.await.unwrap_or_else(panicked);
            cadence.settle(&cadence.settled_cards, hint, result);
        }
    }

    /// Note every 30 seconds that the computer is awake. A long gap between two passes counts as
    /// its sleep, so this timer does nothing else: any other work in it could wait for a runner or
    /// a phone, and that wait would look like sleep.
    pub(crate) async fn serve_awake_clock(self: Arc<Self>, clock: impl Fn() -> i64) {
        let mut tick = tokio::time::interval(Duration::from_secs(30));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            let note = async { self.work.awake.note_pass(&self.store, clock()) };
            self.run_cadence_pass("awake_clock", note).await;
        }
    }

    /// End waits for a person whose time is up. The drains can spend minutes on slow runners,
    /// so these deadlines have a timer and a clock of their own. A pass can still wait for the
    /// alerts that take an elapsed question off the phones.
    pub(super) async fn serve_user_deadlines(self: Arc<Self>) {
        let mut tick = tokio::time::interval(Duration::from_millis(SLOW_SWEEP_MS));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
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
    pub(crate) async fn run_user_veto_pass(&self) {
        if self.store.automatic_work_wait_until(now_ms()).is_none() && self.silence_loops_enabled()
        {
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
