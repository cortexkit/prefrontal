//! What one runner's client keeps between calls.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::Value;

use prefrontal_core::held_bytes;
use prefrontal_core::held_memory::{HeldBytes, HeldReport, Meter};

use super::{
    CachedBrocaProjectId, LlmRunnerConsumer, LlmRunnerRunState, LlmRunnerStatusSnapshot,
    LlmRunnerStepStatus, QueuedSendPoll, RawSendRequest, RecordedSend,
};

held_bytes!(none: QueuedSendPoll);
held_bytes!(serialized: LlmRunnerStatusSnapshot, LlmRunnerStepStatus);
held_bytes!(RawSendRequest { input, wire });

impl HeldBytes for CachedBrocaProjectId {
    fn held_bytes(&self, meter: &mut Meter) -> usize {
        match self {
            Self::Registered(id) => id.held_bytes(meter),
            Self::Unregistered(_) => 0,
        }
    }
}

impl LlmRunnerConsumer {
    pub fn held_memory(&self, report: &mut HeldReport) {
        report.measured(
            "runner.unresolved_sends",
            &self.raw_send_requests,
            |requests, meter| {
                let sends = requests.values().map(|sends| sends.len()).sum();
                (sends, requests.held_bytes(meter))
            },
        );
        report.collection("runner.send_evidence", &self.send_evidence);
        report.collection("runner.queued_send_polls", &self.queued_send_polls);
        report.collection("runner.inbox_receipts", &self.inbox_step_receipts);
        report.collection("runner.send_policy_log", &self.send_policy_logged);
        report.measured(
            "runner.opened_sessions",
            &self.opened_sessions,
            |opened, meter| {
                let by_session = opened.sessions.held_bytes(meter);
                (
                    opened.sessions.len(),
                    by_session + opened.recency.held_bytes(meter),
                )
            },
        );
        if let Some(projects) = &self.project_ids {
            report.collection("runner.project_ids", &projects.cache);
        }
        self.session_registrations.held_memory(report);
    }
}

impl LlmRunnerRunState {
    /// Every request the state records, including the ones it holds several times.
    pub fn recorded_sends(&self) -> impl Iterator<Item = &RecordedSend> {
        self.send_requests
            .values()
            .chain(self.run_sends.values())
            .chain(&self.last_send)
            .chain(self.auth_pause_recoveries.values())
            .chain(self.inbox_queued_sends.values())
    }

    /// Keep a request once that the state records several times, as when the latest
    /// send also admitted the run. The stored document spells each of them out, so
    /// decoding it makes a copy of every tool schema for each record.
    pub fn share_repeated_requests(&mut self) {
        let mut known: BTreeMap<String, Arc<Value>> = BTreeMap::new();
        let sends = self
            .send_requests
            .values_mut()
            .chain(self.run_sends.values_mut())
            .chain(&mut self.last_send)
            .chain(self.auth_pause_recoveries.values_mut())
            .chain(self.inbox_queued_sends.values_mut());
        for send in sends {
            match known.get(&send.send_id) {
                Some(request) if *request == send.request => send.request = Arc::clone(request),
                Some(_) => {}
                None => {
                    known.insert(send.send_id.clone(), Arc::clone(&send.request));
                }
            }
        }
    }
}
