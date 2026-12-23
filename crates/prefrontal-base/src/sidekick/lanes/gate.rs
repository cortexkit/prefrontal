//! How many of one sidekick request's sends may wait at the runner or run there
//! at once.
//!
//! Routing names no figure for how many runs it admits at a time. Its only
//! signal is the refusal itself: an admission refusal whose reason is
//! `concurrency_full`. So the gate starts at [`MAX_TASKS`], the most sessions
//! one request can run in parallel, and when routing refuses one of the
//! request's sends for a full concurrency cap it shrinks to the request's other
//! sends still in flight (at least one): routing has just said it admits no
//! more than those. Each answered send lets one more through again, up to
//! [`MAX_TASKS`]. Sends wait at the gate in arrival order, so queued work runs
//! as slots free up and none is dropped.
//!
//! [`MAX_TASKS`]: super::MAX_TASKS

use std::future::Future;
use std::sync::{Arc, Mutex};

use tokio::sync::Semaphore;

tokio::task_local! {
    static GATE: Arc<SendGate>;
}

/// Run `work` with `gate` as the gate for every send it makes.
pub(super) async fn scoped<F: Future>(gate: Arc<SendGate>, work: F) -> F::Output {
    GATE.scope(gate, work).await
}

/// The gate of the request this task runs in. `None` outside a request, for
/// example when a test runs one task alone.
pub(super) fn current() -> Option<Arc<SendGate>> {
    GATE.try_with(Arc::clone).ok()
}

pub(super) struct SendGate {
    /// Free places. tokio's semaphore serves waiters in arrival order.
    permits: Semaphore,
    state: Mutex<State>,
    max: usize,
}

struct State {
    /// How many sends may be in flight at once now.
    limit: usize,
    /// Sends in flight: each holds a [`Pass`].
    held: usize,
    /// Places the last shrink could not take back at once, because sends
    /// already in flight held them; each returns to nobody when it ends.
    debt: usize,
}

impl SendGate {
    pub(super) fn new(max: usize) -> Self {
        let max = max.max(1);
        Self {
            permits: Semaphore::new(max),
            state: Mutex::new(State {
                limit: max,
                held: 0,
                debt: 0,
            }),
            max,
        }
    }

    /// Wait for a place, in arrival order.
    pub(super) async fn admit(self: &Arc<Self>) -> Pass {
        self.permits
            .acquire()
            .await
            .expect("the send gate's semaphore is never closed")
            .forget();
        self.lock().held += 1;
        Pass {
            gate: Arc::clone(self),
        }
    }

    /// How many sends may be in flight at once now.
    #[cfg(test)]
    pub(super) fn limit(&self) -> usize {
        self.lock().limit
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// One send's place at the gate; dropping it gives the place back.
pub(super) struct Pass {
    gate: Arc<SendGate>,
}

impl Pass {
    /// Routing refused this send because its concurrency cap is full: the
    /// request may keep in flight only the sends it has besides this one.
    pub(super) fn refused_for_capacity(self) {
        let gate = &self.gate;
        let mut state = gate.lock();
        let limit = state.held.saturating_sub(1).max(1);
        if limit < state.limit {
            let shrink = state.limit - limit;
            state.limit = limit;
            let taken = gate.permits.forget_permits(shrink);
            state.debt += shrink - taken;
        }
    }

    /// The send was answered: let one more send through, up to the maximum.
    pub(super) fn answered(self) {
        let gate = &self.gate;
        let mut state = gate.lock();
        if state.limit < gate.max {
            state.limit += 1;
            if state.debt > 0 {
                state.debt -= 1;
            } else {
                gate.permits.add_permits(1);
            }
        }
    }
}

impl Drop for Pass {
    fn drop(&mut self) {
        let gate = &self.gate;
        let mut state = gate.lock();
        state.held -= 1;
        if state.debt > 0 {
            state.debt -= 1;
        } else {
            gate.permits.add_permits(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_capacity_refusal_shrinks_to_the_other_sends_in_flight_and_answers_grow_it_back() {
        let gate = Arc::new(SendGate::new(6));
        let mut passes = Vec::new();
        for _ in 0..4 {
            passes.push(gate.admit().await);
        }
        // Routing refuses the fourth send: three others are in flight.
        passes.pop().unwrap().refused_for_capacity();
        assert_eq!(gate.limit(), 3);
        assert_eq!(gate.permits.available_permits(), 0);
        // A refused send that comes back waits until one of the three ends.
        let waiting = tokio::time::timeout(std::time::Duration::from_millis(10), gate.admit());
        assert!(waiting.await.is_err());
        passes.pop().unwrap().answered();
        assert_eq!(gate.limit(), 4);
        assert_eq!(gate.permits.available_permits(), 2);
        drop(passes);
        assert_eq!(gate.permits.available_permits(), 4);
    }

    #[tokio::test]
    async fn a_shrink_below_the_sends_in_flight_takes_their_places_back_as_they_end() {
        let gate = Arc::new(SendGate::new(6));
        let mut passes = Vec::new();
        for _ in 0..6 {
            passes.push(gate.admit().await);
        }
        let refused = passes.pop().unwrap();
        // Two more end before the refusal arrives, so four are in flight.
        drop(passes.pop());
        drop(passes.pop());
        refused.refused_for_capacity();
        assert_eq!(gate.limit(), 3);
        assert_eq!(gate.permits.available_permits(), 0);
        // The refused send's own place went to the shrink, so the three others
        // fill the limit; the first of them to end frees one place.
        drop(passes.pop());
        assert_eq!(gate.permits.available_permits(), 1);
    }
}
