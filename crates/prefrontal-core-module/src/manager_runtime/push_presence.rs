//! Whether an item is announced on the computer or on the phones.

use super::ManagerRuntime;
use crate::callosum_consumer::RingingPhones;

impl ManagerRuntime {
    /// Whether no phone can get an alert, by Connected Devices' answer now or,
    /// when it gives none, by its last one.
    pub(crate) async fn no_phone_rings(&self, now: i64) -> bool {
        let answer = self.push_sender.targets_lookup().ringing_phones().await;
        match answer {
            Some(RingingPhones::Some) => self.store.note_phone_rings(true),
            Some(RingingPhones::None) => self.store.note_phone_rings(false),
            Some(RingingPhones::NoneListed) | None => {}
        }
        self.status_line_holder()
            .presence
            .no_phone_rings(answer, now)
    }

    /// Keep what is known about the phones fresh. The apps announce a question
    /// by the place that it is stored with, and nothing can be asked while it is
    /// being stored.
    pub(crate) async fn refresh_whether_a_phone_rings(&self, now: i64) {
        if self.status_line_holder().presence.phones_recheck_due(now) {
            self.no_phone_rings(now).await;
        }
    }

    /// Where an item is announced, and whether it is pushed to the phones.
    pub(crate) async fn presence_push_decision(
        &self,
        item: &str,
        kind: &str,
        agent: &str,
        now: i64,
        ask_target: Option<&prefrontal_core_store::presence_delivery::AskPresenceTarget>,
    ) -> (cortexkit_presence::Deliver, bool) {
        let decision = self.read_push_presence(item, kind, agent, now).await;
        if let Err(error) = self.store.record_presence_delivery(
            kind,
            item,
            agent,
            crate::presence::delivery_name(decision.0),
            now,
            ask_target,
        ) {
            tracing::warn!(%error, item, kind, "Cannot record presence push decision");
        }
        decision
    }

    /// Read presence without changing a row whose pending event may have changed
    /// while the device lookup was in flight.
    pub(super) async fn read_push_presence(
        &self,
        item: &str,
        kind: &str,
        agent: &str,
        now: i64,
    ) -> (cortexkit_presence::Deliver, bool) {
        let holder = self.status_line_holder();
        let mut decision = holder.presence.push_decision(item, kind, agent, now).await;
        if decision.0 == cortexkit_presence::Deliver::Phone && self.no_phone_rings(now).await {
            // The computer's notification waits there for a person who is away.
            // The push still runs and finds a phone that takes alerts by then.
            decision.0 = cortexkit_presence::Deliver::Desktop;
        }
        holder.presence_changed();
        decision
    }
}
