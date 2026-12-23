//! Cancellation belongs to an invocation, not to a cached route: concurrent
//! provider calls on that route each have their own correlation id.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use prefrontal_core_store::relay_record::RelayRecord;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::json;
use subc_protocol::ErrorBody;
use tokio::sync::Notify;

#[derive(Default)]
pub(super) struct InFlight {
    calls: HashMap<String, Arc<RelayCallControl>>,
    stop_generations: HashMap<String, u64>,
}

#[derive(Default)]
struct CallState {
    stopped: bool,
    finished: bool,
    background: bool,
    caller_waiting: bool,
}

pub struct RelayCallControl {
    session: String,
    record_id: String,
    store: Arc<AlfonsoCoreStore>,
    state: Mutex<CallState>,
    stopped: Notify,
    registry: std::sync::Weak<Mutex<InFlight>>,
}

impl RelayCallControl {
    pub fn record_cancel(&self, outcome: subc_client_rs::CancelOutcome) {
        if !matches!(
            outcome,
            subc_client_rs::CancelOutcome::Sent | subc_client_rs::CancelOutcome::AlreadyCancelled
        ) {
            eprintln!("[head-tools] cancel {}: {outcome:?}", self.record_id);
            return;
        }
        if let Err(error) = self
            .store
            .mark_relay_cancel_sent(&self.record_id, crate::relay_custody::now_ms())
        {
            eprintln!(
                "[head-tools] record cancel sent {}: {error}",
                self.record_id
            );
        }
    }

    pub(crate) fn stop(&self) {
        let mut state = self.state.lock().expect("relay call state poisoned");
        if state.finished || state.stopped {
            return;
        }
        state.stopped = true;
        // Close durable intake before waking the request task. Neither an
        // initial held reply nor a later settlement may reopen this invocation.
        if let Err(error) = self.store.stop_relay_for_turn(&self.record_id) {
            eprintln!("[head-tools] record turn stop {}: {error}", self.record_id);
        }
        self.stopped.notify_waiters();
    }

    pub fn is_stopped(&self) -> bool {
        self.state
            .lock()
            .expect("relay call state poisoned")
            .stopped
    }

    pub async fn cancelled(&self) {
        let notified = self.stopped.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !self.is_stopped() {
            notified.await;
        }
    }

    pub fn record_result(&self, result: &Result<Vec<u8>, RouteCallFailure>) {
        let mut state = self.state.lock().expect("relay call state poisoned");
        state.finished = !matches!(result, Err(RouteCallFailure::NotSent(_)));
        if !state.stopped {
            return;
        }
        let result = match result {
            Ok(body) => json!({"outcome":"reply", "replyJson":String::from_utf8_lossy(body)}),
            Err(RouteCallFailure::Provider(error)) => {
                json!({"outcome":"provider_error", "error":error})
            }
            Err(RouteCallFailure::NotSent(detail)) => {
                json!({"outcome":"transport_error","detail":format!("NotSent({detail:?})")})
            }
            Err(RouteCallFailure::OutcomeUnknown(detail)) => {
                json!({"outcome":"transport_error","detail":format!("OutcomeUnknown({detail:?})")})
            }
        };
        if let Err(error) = self
            .store
            .record_cancelled_relay_result(&self.record_id, &result)
        {
            eprintln!(
                "[head-tools] record stopped result {}: {error}",
                self.record_id
            );
        }
    }

    fn finish(&self) {
        self.state
            .lock()
            .expect("relay call state poisoned")
            .finished = true;
        if let Some(registry) = self.registry.upgrade() {
            registry
                .lock()
                .expect("relay in-flight calls poisoned")
                .calls
                .remove(&self.record_id);
        }
    }

    pub fn background(self: &Arc<Self>) -> BackgroundCall {
        self.state
            .lock()
            .expect("relay call state poisoned")
            .background = true;
        BackgroundCall(Arc::clone(self))
    }
}

pub struct BackgroundCall(Arc<RelayCallControl>);
impl Drop for BackgroundCall {
    fn drop(&mut self) {
        let mut state = self.0.state.lock().expect("relay call state poisoned");
        state.background = false;
        let caller_waiting = state.caller_waiting;
        drop(state);
        if !caller_waiting {
            self.0.finish();
        }
    }
}

pub struct TrackedCall {
    pub control: Arc<RelayCallControl>,
}

impl Drop for TrackedCall {
    fn drop(&mut self) {
        let mut state = self
            .control
            .state
            .lock()
            .expect("relay call state poisoned");
        state.caller_waiting = false;
        let background = state.background;
        drop(state);
        if !background {
            self.control.finish();
        }
    }
}

#[derive(Debug)]
pub enum RouteCallFailure {
    Provider(ErrorBody),
    NotSent(String),
    OutcomeUnknown(String),
}

impl super::HeadTools {
    /// The stop path writes local custody and wakes the transport task. It never
    /// waits for writer capacity or a provider response.
    pub fn turn_stopped(&self, session_id: &str) {
        let calls: Vec<_> = {
            let mut registry = self
                .in_flight
                .lock()
                .expect("relay in-flight calls poisoned");
            *registry
                .stop_generations
                .entry(session_id.to_owned())
                .or_default() += 1;
            registry
                .calls
                .values()
                .filter(|call| call.session == session_id)
                .cloned()
                .collect()
        };
        for call in calls {
            call.stop();
        }
    }

    pub fn turn_generation(&self, session: &str) -> u64 {
        self.in_flight
            .lock()
            .expect("relay in-flight calls poisoned")
            .stop_generations
            .get(session)
            .copied()
            .unwrap_or_default()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn track_call(&self, record: &RelayRecord) -> TrackedCall {
        self.track_call_since(record, self.turn_generation(&record.context.session))
    }

    pub fn track_call_since(&self, record: &RelayRecord, generation: u64) -> TrackedCall {
        let control = Arc::new(RelayCallControl {
            session: record.context.session.clone(),
            record_id: record.id.clone(),
            store: Arc::clone(&self.store),
            state: Mutex::new(CallState {
                caller_waiting: true,
                ..CallState::default()
            }),
            stopped: Notify::new(),
            registry: Arc::downgrade(&self.in_flight),
        });
        let stopped_before_registration = {
            let mut registry = self
                .in_flight
                .lock()
                .expect("relay in-flight calls poisoned");
            let stopped = registry
                .stop_generations
                .get(&record.context.session)
                .copied()
                .unwrap_or_default()
                != generation;
            registry
                .calls
                .insert(record.id.clone(), Arc::clone(&control));
            stopped
        };
        // A stop can arrive while admission or durable intent creation is in
        // progress. Calls from that generation must not dispatch afterward.
        if stopped_before_registration {
            control.stop();
        }
        TrackedCall { control }
    }
}
