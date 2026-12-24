//! In-memory live session projections and their harness stream encoding.

use prefrontal_core::held_memory::{Collection, HeldBytes};
use std::collections::VecDeque;
use std::sync::Mutex;

use prefrontal_core::harness::{
    HarnessRunObservation, ProjectionFold, ProjectionObservation, PublicEvent,
};
use serde::{Deserialize, Serialize};
use tokio::sync::{watch, Notify};

use crate::harness_display::{
    DisplayChunk, DisplayReadReply, DisplayRing, DisplayStreamFrame, HarnessV1StreamEvent,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LlmRunnerLineageRunState {
    Idle,
    #[serde(alias = "running")]
    Active,
    Paused,
    Interrupted,
    Completed,
    MaxSteps,
    BudgetExhausted,
    ContextCeiling,
    Cancelled,
    Error,
    TransformUnavailable,
    /// Broca's per-run `unknown`: it holds no record of the run.
    Unknown,
    /// A future state is not proof that the run ended. Keep waiting for a known state.
    #[serde(other)]
    Unrecognized,
}

/// The census boundary between Broca's module-owned lineage state and the core vocabulary.
/// Deliberately omit a wildcard: adding a Broca state must fail compilation until mapped here.
pub const fn map_llm_runner_lineage(state: LlmRunnerLineageRunState) -> HarnessRunObservation {
    match state {
        LlmRunnerLineageRunState::Idle => HarnessRunObservation::Idle,
        LlmRunnerLineageRunState::Active => HarnessRunObservation::Active,
        LlmRunnerLineageRunState::Paused | LlmRunnerLineageRunState::Unrecognized => {
            HarnessRunObservation::Paused
        }
        LlmRunnerLineageRunState::Interrupted
        | LlmRunnerLineageRunState::BudgetExhausted
        | LlmRunnerLineageRunState::ContextCeiling => HarnessRunObservation::Interrupted,
        LlmRunnerLineageRunState::Completed => HarnessRunObservation::Completed,
        LlmRunnerLineageRunState::MaxSteps => HarnessRunObservation::MaxSteps,
        LlmRunnerLineageRunState::Cancelled => HarnessRunObservation::Cancelled,
        LlmRunnerLineageRunState::Error => HarnessRunObservation::Error,
        LlmRunnerLineageRunState::TransformUnavailable => {
            HarnessRunObservation::TransformUnavailable
        }
        LlmRunnerLineageRunState::Unknown => HarnessRunObservation::Unknown,
    }
}

struct SessionProjectionState {
    fold: ProjectionFold,
    events: VecDeque<HarnessV1StreamEvent>,
    display_ring: DisplayRing,
    display_turn_open: bool,
    display_end_emitted: bool,
}

/// The finalized per-session view together with a bounded ring of live events.
pub struct SessionProjection {
    ring_entries: usize,
    state: Mutex<SessionProjectionState>,
    /// Wakes the single session stream consumer in `next_event`, which pops frames off the
    /// event queue. It is a `notify_one`, so only one task may wait on it.
    changed: Notify,
    /// Wakes every display reader (for example a display watch) whenever the display ring
    /// gains a frame. The value is a generation that increases on each change; it carries no
    /// frame data, and readers fetch frames through `display_read`. Unlike `changed`, any
    /// number of receivers can wait at once, and a change that lands between a receiver's
    /// last look and its next wait is not lost.
    display_changed: watch::Sender<u64>,
}

impl SessionProjection {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured("harness.projections", &self.state, |state, meter| {
            (
                state.events.len() + state.display_ring.entries(),
                state.events.held_bytes(meter) + state.display_ring.held_bytes(meter),
            )
        });
    }
}

impl SessionProjection {
    pub fn new(ring_entries: usize) -> Result<Self, String> {
        if ring_entries == 0 {
            return Err(
                "a session projection needs room for at least one entry; ring_entries was 0"
                    .to_string(),
            );
        }
        Ok(Self {
            ring_entries,
            state: Mutex::new(SessionProjectionState {
                fold: ProjectionFold::new(),
                events: VecDeque::with_capacity(ring_entries),
                display_ring: DisplayRing::new(ring_entries),
                display_turn_open: false,
                display_end_emitted: false,
            }),
            changed: Notify::new(),
            display_changed: watch::channel(0).0,
        })
    }

    /// Subscribe to display ring changes. The receiver wakes on every display frame pushed
    /// after this call: chunks, gaps, display ends and reattach gaps. It never consumes frames
    /// from the session stream queue, so subscribers do not compete with `next_event`.
    pub fn subscribe_display(&self) -> watch::Receiver<u64> {
        self.display_changed.subscribe()
    }

    /// Bump the display generation and wake every display subscriber. `send_modify` updates
    /// the value even when no receiver exists, so a later subscriber still sees the latest
    /// generation. Called after the state lock is released.
    fn signal_display_changed(&self) {
        self.display_changed
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    pub fn observe(&self, observation: ProjectionObservation) {
        let mut state = self.state.lock().expect("harness projection poisoned");
        let projected = state.fold.observe(observation);
        let mut changed = !projected.is_empty();
        let mut display_changed = false;
        let terminal = projected.iter().any(|event| {
            matches!(
                event,
                PublicEvent::TurnEnded { .. } | PublicEvent::SessionEnded { .. }
            )
        });
        for event in projected {
            if matches!(event, PublicEvent::TurnStarted) {
                state.display_turn_open = true;
                state.display_end_emitted = false;
            }
            Self::push_bounded(
                &mut state.events,
                self.ring_entries,
                HarnessV1StreamEvent::Projection(event),
            );
        }
        if terminal && state.display_turn_open && !state.display_end_emitted {
            state.display_end_emitted = true;
            state.display_turn_open = false;
            Self::push_display_frame(
                &mut state,
                self.ring_entries,
                DisplayStreamFrame::DisplayEnd,
            );
            changed = true;
            display_changed = true;
        }
        drop(state);
        if changed {
            self.changed.notify_one();
        }
        if display_changed {
            self.signal_display_changed();
        }
    }

    pub fn observe_public_event(&self, event: PublicEvent) {
        let mut state = self.state.lock().expect("harness projection poisoned");
        Self::push_bounded(
            &mut state.events,
            self.ring_entries,
            HarnessV1StreamEvent::Projection(event),
        );
        drop(state);
        self.changed.notify_one();
    }

    pub fn observe_display(&self, chunk: DisplayChunk) {
        let mut state = self.state.lock().expect("harness projection poisoned");
        if state.display_end_emitted {
            return;
        }
        state.display_turn_open = true;
        Self::push_display_frame(&mut state, self.ring_entries, chunk.into());
        drop(state);
        self.changed.notify_one();
        self.signal_display_changed();
    }

    pub fn observe_display_gap(&self) {
        let mut state = self.state.lock().expect("harness projection poisoned");
        if state.display_end_emitted {
            return;
        }
        state.display_turn_open = true;
        Self::push_display_frame(
            &mut state,
            self.ring_entries,
            DisplayStreamFrame::DisplayGap,
        );
        drop(state);
        self.changed.notify_one();
        self.signal_display_changed();
    }

    pub fn end_display(&self) {
        let mut state = self.state.lock().expect("harness projection poisoned");
        if !state.display_turn_open || state.display_end_emitted {
            return;
        }
        state.display_turn_open = false;
        state.display_end_emitted = true;
        Self::push_display_frame(
            &mut state,
            self.ring_entries,
            DisplayStreamFrame::DisplayEnd,
        );
        drop(state);
        self.changed.notify_one();
        self.signal_display_changed();
    }

    pub fn reattach_display(&self) {
        let mut state = self.state.lock().expect("harness projection poisoned");
        state
            .events
            .retain(|event| matches!(event, HarnessV1StreamEvent::Projection(_)));
        state.display_turn_open = true;
        state.display_end_emitted = false;
        Self::push_display_frame(
            &mut state,
            self.ring_entries,
            DisplayStreamFrame::DisplayGap,
        );
        drop(state);
        self.changed.notify_one();
        self.signal_display_changed();
    }

    pub async fn next_event(&self) -> HarnessV1StreamEvent {
        loop {
            if let Some(event) = self
                .state
                .lock()
                .expect("harness projection poisoned")
                .events
                .pop_front()
            {
                return event;
            }
            let changed = self.changed.notified();
            if let Some(event) = self
                .state
                .lock()
                .expect("harness projection poisoned")
                .events
                .pop_front()
            {
                return event;
            }
            changed.await;
        }
    }

    /// Read display frames without consuming the stream queue or advancing a server cursor.
    pub fn display_read(&self, since_seq: Option<u64>) -> DisplayReadReply {
        self.state
            .lock()
            .expect("harness projection poisoned")
            .display_ring
            .read(since_seq)
    }

    pub fn retained_stream_events(&self) -> Vec<HarnessV1StreamEvent> {
        self.state
            .lock()
            .expect("harness projection poisoned")
            .events
            .iter()
            .cloned()
            .collect()
    }

    fn push_display_frame(
        state: &mut SessionProjectionState,
        capacity: usize,
        frame: DisplayStreamFrame,
    ) {
        state.display_ring.push(frame.clone());
        Self::push_bounded(
            &mut state.events,
            capacity,
            HarnessV1StreamEvent::Display(frame),
        );
    }

    fn push_bounded(
        events: &mut VecDeque<HarnessV1StreamEvent>,
        capacity: usize,
        event: HarnessV1StreamEvent,
    ) {
        if events.len() < capacity {
            events.push_back(event);
            return;
        }

        events.pop_front();
        let gap = HarnessV1StreamEvent::Display(DisplayStreamFrame::DisplayGap);
        if capacity == 1 {
            events.clear();
            events.push_back(gap);
            return;
        }
        while events.len() > capacity.saturating_sub(2) {
            events.pop_front();
        }
        if !events.iter().any(|retained| retained == &gap) {
            events.push_back(gap);
        }
        if events.len() == capacity {
            events.pop_front();
        }
        events.push_back(event);
    }
}

#[derive(Serialize)]
struct HarnessV1Frame<'a, T: Serialize + ?Sized> {
    op: &'static str,
    body: &'a T,
}

/// Encode one stream event in the nested `{ op, body }` envelope expected by harness clients.
pub fn harness_v1_event_body<T: Serialize + ?Sized>(
    event: &T,
) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec(&HarnessV1Frame {
        op: "harness_v1",
        body: event,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::harness_display::DisplayPartType;
    use prefrontal_core::manager::CanonicalStatus;
    use std::{sync::Arc, time::Duration};

    fn chunk(text: &str) -> DisplayChunk {
        DisplayChunk {
            session_id: "ses_1".into(),
            message_id: "msg_1".into(),
            chunk: text.into(),
            part_type: DisplayPartType::Text,
        }
    }

    fn display_frame(text: &str) -> HarnessV1StreamEvent {
        HarnessV1StreamEvent::Display(chunk(text).into())
    }

    #[tokio::test]
    async fn two_display_waiters_both_wake_on_one_observe_display() {
        let projection = SessionProjection::new(16).unwrap();
        let waiters: Vec<_> = (0..2)
            .map(|_| {
                let mut receiver = projection.subscribe_display();
                tokio::spawn(async move {
                    receiver.changed().await.expect("display sender alive");
                    *receiver.borrow_and_update()
                })
            })
            .collect();

        // Let both tasks run until they park on `changed()`, and confirm neither has woken
        // before any display frame exists.
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert!(waiters.iter().all(|waiter| !waiter.is_finished()));

        projection.observe_display(chunk("hello"));

        for waiter in waiters {
            let generation = tokio::time::timeout(Duration::from_secs(5), waiter)
                .await
                .expect("display waiter woke")
                .expect("display waiter task");
            assert_eq!(generation, 1);
        }
    }

    fn assert_signalled(receiver: &mut watch::Receiver<u64>, what: &str) {
        assert!(
            receiver.has_changed().unwrap(),
            "{what} did not signal display subscribers"
        );
        receiver.borrow_and_update();
    }

    #[test]
    fn every_display_ring_change_advances_the_display_signal() {
        let projection = SessionProjection::new(16).unwrap();
        let mut receiver = projection.subscribe_display();

        projection.observe_display(chunk("a"));
        assert_signalled(&mut receiver, "observe_display");
        projection.observe_display_gap();
        assert_signalled(&mut receiver, "observe_display_gap");
        projection.end_display();
        assert_signalled(&mut receiver, "end_display");
        projection.reattach_display();
        assert_signalled(&mut receiver, "reattach_display");

        // A terminal status closes the open display turn inline, pushing DisplayEnd to the
        // ring without going through end_display; display readers must see that frame too.
        projection.observe(ProjectionObservation::Status(CanonicalStatus::Active));
        receiver.borrow_and_update();
        projection.observe(ProjectionObservation::Status(CanonicalStatus::Idle));
        assert_signalled(&mut receiver, "terminal status closing the display turn");
    }

    #[test]
    fn display_calls_that_push_no_frame_do_not_signal() {
        let projection = SessionProjection::new(16).unwrap();
        let receiver = projection.subscribe_display();

        // No display turn is open, so end_display pushes nothing.
        projection.end_display();
        assert!(!receiver.has_changed().unwrap());

        projection.observe_display(chunk("a"));
        projection.end_display();
        let mut receiver = projection.subscribe_display();
        // After DisplayEnd, chunks and gaps are dropped until the next turn or reattach.
        projection.observe_display(chunk("late"));
        projection.observe_display_gap();
        projection.end_display();
        assert!(!receiver.has_changed().unwrap());
        assert_eq!(*receiver.borrow_and_update(), 2);
    }

    #[tokio::test]
    async fn stream_consumer_still_receives_every_frame_with_display_subscribers() {
        let projection = SessionProjection::new(16).unwrap();
        let _first = projection.subscribe_display();
        let _second = projection.subscribe_display();

        projection.observe_display(chunk("a"));
        projection.observe_display_gap();
        projection.observe_display(chunk("b"));
        projection.end_display();

        let expected = [
            display_frame("a"),
            HarnessV1StreamEvent::Display(DisplayStreamFrame::DisplayGap),
            display_frame("b"),
            HarnessV1StreamEvent::Display(DisplayStreamFrame::DisplayEnd),
        ];
        for frame in expected {
            let received = tokio::time::timeout(Duration::from_secs(5), projection.next_event())
                .await
                .expect("stream consumer received the frame");
            assert_eq!(received, frame);
        }
    }

    #[tokio::test]
    async fn parked_stream_consumer_still_wakes_on_observe_display() {
        let projection = Arc::new(SessionProjection::new(16).unwrap());
        let _display = projection.subscribe_display();
        let consumer = {
            let projection = Arc::clone(&projection);
            tokio::spawn(async move { projection.next_event().await })
        };
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert!(!consumer.is_finished());

        projection.observe_display(chunk("hello"));

        let received = tokio::time::timeout(Duration::from_secs(5), consumer)
            .await
            .expect("stream consumer woke")
            .expect("stream consumer task");
        assert_eq!(received, display_frame("hello"));
    }
}
