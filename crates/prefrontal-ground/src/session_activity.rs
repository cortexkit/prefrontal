//! Busy or idle state of each harness session, as core last saw it in the
//! session's own lifecycle events or an authoritative host status read.
//!
//! The fleet view uses this to tell whether a head is working right now. The
//! state lives in memory: after a restart, sessions read as unknown until a
//! lifecycle event, a host status read, or a persisted busy/idle reading from
//! a runner-hosted head supplies their activity and observation time.

use prefrontal_core::held_memory::HeldBytes;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::watch;

use prefrontal_core::manager::canonical::CanonicalEvent;
use prefrontal_core::manager::{CanonicalStatus, TerminalKind};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionActivity {
    Busy,
    Idle,
}

impl SessionActivity {
    pub fn wire(self) -> &'static str {
        match self {
            Self::Busy => "busy",
            Self::Idle => "idle",
        }
    }
}

/// What one canonical event says about whether its session is working.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Change {
    To(SessionActivity),
    /// Core can no longer say: the session ended, crashed, or is parked
    /// waiting on something outside the run.
    Unknown,
}

fn change(event: &CanonicalEvent) -> Option<Change> {
    use SessionActivity::{Busy, Idle};
    match event {
        // Pi reports a turn start, streaming and tool results as
        // `session_activity`; OpenCode reports message and part updates the
        // same way. Tool calls and compaction are work too.
        CanonicalEvent::SessionActivity { .. }
        | CanonicalEvent::ToolCall { .. }
        | CanonicalEvent::SessionCompacted { .. } => Some(Change::To(Busy)),
        // Pi's explicit `turn_end` (any stop reason, including an abort).
        CanonicalEvent::TurnEnded { .. } => Some(Change::To(Idle)),
        // OpenCode reports a stopped turn as this error rather than a turn end.
        CanonicalEvent::SessionError { name, .. } if name == "MessageAbortedError" => {
            Some(Change::To(Idle))
        }
        CanonicalEvent::SessionStatus { status, .. } => match status {
            CanonicalStatus::Active => Some(Change::To(Busy)),
            CanonicalStatus::Idle => Some(Change::To(Idle)),
            CanonicalStatus::Terminal {
                kind: TerminalKind::Interrupted,
            } => Some(Change::To(Idle)),
            CanonicalStatus::Waiting { .. }
            | CanonicalStatus::Terminal {
                kind: TerminalKind::Deleted | TerminalKind::Crashed,
            } => Some(Change::Unknown),
        },
        CanonicalEvent::SessionDeleted { .. } => Some(Change::Unknown),
        // Other errors may be retried inside the same turn, and a todo update
        // says nothing about whether a turn is running.
        CanonicalEvent::SessionError { .. } | CanonicalEvent::TodoUpdated { .. } => None,
    }
}

/// Per-session activity and the time of its last busy/idle transition.
#[derive(Debug)]
pub struct SessionActivityTracker {
    sessions: Mutex<HashMap<String, SessionObservation>>,
    /// Bumped whenever any session's activity changes, so a watch that serves
    /// it (the phone's fleet watch) wakes instead of re-reading on a timer.
    changed: watch::Sender<u64>,
}

impl SessionActivityTracker {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("session.activity", &self.sessions);
    }
}

#[derive(Debug, Default)]
struct SessionObservation {
    activity: Option<(SessionActivity, i64)>,
    observed_at_ms: Option<i64>,
    probe: Option<Arc<()>>,
}
prefrontal_core::held_bytes!(none: SessionObservation);

impl Default for SessionActivityTracker {
    fn default() -> Self {
        Self {
            sessions: Mutex::default(),
            changed: watch::channel(0).0,
        }
    }
}

impl SessionActivityTracker {
    /// Fold one canonical event observed at `now_ms`. A repeated event of the
    /// current state keeps the original transition time.
    pub fn observe(&self, event: &CanonicalEvent, now_ms: i64) {
        let Some(change) = change(event) else {
            return;
        };
        let session_id = event.session_id();
        let Change::To(activity) = change else {
            self.forget(session_id);
            return;
        };
        let mut sessions = self.sessions.lock().expect("session activity poisoned");
        let observation = sessions.entry(session_id.to_owned()).or_default();
        observation.probe = None;
        observation.observed_at_ms = Some(now_ms);
        let changed = observation
            .activity
            .is_none_or(|(current, _)| current != activity);
        if changed {
            observation.activity = Some((activity, now_ms));
        }
        drop(sessions);
        if changed {
            self.signal_changed();
        }
    }

    /// Drop what is known about a session, for example when core loses the
    /// event stream that would report its next transition.
    pub fn forget(&self, session_id: &str) {
        let removed = self
            .sessions
            .lock()
            .expect("session activity poisoned")
            .remove(session_id);
        if removed.is_some_and(|observation| observation.activity.is_some()) {
            self.signal_changed();
        }
    }

    /// Fence an asynchronous status read even when the session is currently
    /// unknown. Only a live probe needs an entry for an unknown session.
    pub fn begin_probe<'a>(&'a self, session_id: &'a str) -> ActivityProbe<'a> {
        let mut sessions = self.sessions.lock().expect("session activity poisoned");
        let observation = sessions.entry(session_id.to_owned()).or_default();
        ActivityProbe {
            tracker: self,
            session_id,
            token: Some(
                observation
                    .probe
                    .get_or_insert_with(|| Arc::new(()))
                    .clone(),
            ),
        }
    }

    /// A receiver that wakes after any session's activity changes. The value is
    /// a change count with no meaning beyond "something changed".
    pub fn subscribe_changes(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    fn signal_changed(&self) {
        // send_modify updates the value even with no receiver, so a later
        // subscriber starts from the current count.
        self.changed
            .send_modify(|count| *count = count.wrapping_add(1));
    }

    /// The session's activity and the time it last changed, or `None` when
    /// core has neither seen a lifecycle event nor read its current host status.
    pub fn get(&self, session_id: &str) -> Option<(SessionActivity, i64)> {
        self.sessions
            .lock()
            .expect("session activity poisoned")
            .get(session_id)
            .and_then(|observation| observation.activity)
    }

    /// The latest lifecycle event or authoritative host reading, not the start
    /// of the current turn. Repeated busy observations advance this clock only.
    /// The time [`Self::get`] returns moves only when the session changes between
    /// busy and idle: the scheduler measures how long a session has been busy or
    /// idle from it, and low-urgency peer messages wait for that idle time.
    pub fn latest_reading(&self, session_id: &str) -> Option<(SessionActivity, i64)> {
        self.sessions
            .lock()
            .expect("session activity poisoned")
            .get(session_id)
            .and_then(|observation| Some((observation.activity?.0, observation.observed_at_ms?)))
    }
}

pub struct ActivityProbe<'a> {
    tracker: &'a SessionActivityTracker,
    session_id: &'a str,
    token: Option<Arc<()>>,
}

impl ActivityProbe<'_> {
    pub fn restore_if_unknown(&self, activity: SessionActivity, now_ms: i64) {
        self.finish(Some(activity), now_ms, true);
    }

    /// Apply an authoritative status result only if no newer observation won.
    pub fn refresh(&self, activity: Option<SessionActivity>, now_ms: i64) {
        self.finish(activity, now_ms, false);
    }

    fn matches(&self, observation: &SessionObservation) -> bool {
        observation
            .probe
            .as_ref()
            .zip(self.token.as_ref())
            .is_some_and(|(probe, token)| Arc::ptr_eq(probe, token))
    }

    fn finish(&self, activity: Option<SessionActivity>, now_ms: i64, only_unknown: bool) {
        let mut sessions = self
            .tracker
            .sessions
            .lock()
            .expect("session activity poisoned");
        let Some(observation) = sessions.get_mut(self.session_id) else {
            return;
        };
        if !self.matches(observation) || (only_unknown && observation.activity.is_some()) {
            return;
        }
        let changed = observation.activity.map(|(value, _)| value) != activity;
        if let Some(activity) = activity {
            if changed {
                observation.activity = Some((activity, now_ms));
            }
            observation.observed_at_ms = Some(now_ms);
            observation.probe = None;
        } else {
            sessions.remove(self.session_id);
        }
        drop(sessions);
        if changed {
            self.tracker.signal_changed();
        }
    }
}

impl Drop for ActivityProbe<'_> {
    fn drop(&mut self) {
        let mut sessions = self
            .tracker
            .sessions
            .lock()
            .expect("session activity poisoned");
        let token = self.token.take().expect("live probe has a token");
        if let Some(observation) = sessions.get_mut(self.session_id) {
            if observation
                .probe
                .as_ref()
                .is_some_and(|probe| Arc::ptr_eq(probe, &token))
                && Arc::strong_count(&token) == 2
            {
                if observation.activity.is_none() {
                    sessions.remove(self.session_id);
                } else {
                    observation.probe = None;
                }
            }
        }
        // Release the probe reference before unlocking so simultaneous drops
        // cannot both mistake the other probe for a remaining owner.
        drop(token);
    }
}

/// Per-session change signals for watches that wait on events instead of
/// polling. A watch subscribes under a session id; the code that observes an
/// event for that session calls [`SessionSignals::notify`]. Only sessions some
/// receiver is subscribed to keep an entry, so notifying an unwatched session
/// costs one map lookup.
#[derive(Debug, Default)]
pub struct SessionSignals {
    senders: Mutex<HashMap<String, watch::Sender<u64>>>,
}

impl SessionSignals {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.measured(
            "session.display_signals",
            &self.senders,
            |senders, meter| {
                let names: usize = senders.keys().map(|name| name.held_bytes(meter)).sum();
                // Each sender owns a small allocation of its own.
                (senders.len(), names + senders.len() * 512)
            },
        );
    }
}

impl SessionSignals {
    /// A receiver that wakes after the next `notify` for `session_id`.
    pub fn subscribe(&self, session_id: &str) -> watch::Receiver<u64> {
        let mut senders = self.senders.lock().expect("session signals poisoned");
        senders.retain(|_, sender| sender.receiver_count() > 0);
        senders
            .entry(session_id.to_owned())
            .or_insert_with(|| watch::channel(0).0)
            .subscribe()
    }

    /// Wake every receiver subscribed under `session_id`. Never blocks.
    pub fn notify(&self, session_id: &str) {
        let mut senders = self.senders.lock().expect("session signals poisoned");
        let Some(sender) = senders.get(session_id) else {
            return;
        };
        if sender.receiver_count() == 0 {
            senders.remove(session_id);
            return;
        }
        sender.send_modify(|count| *count = count.wrapping_add(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn event(value: serde_json::Value) -> CanonicalEvent {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn a_status_read_cannot_restore_idle_after_the_event_stream_was_lost() {
        let tracker = SessionActivityTracker::default();
        let probe = tracker.begin_probe("s");
        tracker.forget("s");
        probe.restore_if_unknown(SessionActivity::Idle, 10);
        assert_eq!(tracker.get("s"), None);
        assert_eq!(tracker.latest_reading("s"), None);
        tracker
            .begin_probe("s")
            .restore_if_unknown(SessionActivity::Idle, 20);
        assert_eq!(tracker.get("s"), Some((SessionActivity::Idle, 20)));
        assert_eq!(
            tracker.latest_reading("s"),
            Some((SessionActivity::Idle, 20))
        );
    }

    #[test]
    fn retired_sessions_and_canceled_probes_leave_no_activity_entries() {
        let tracker = SessionActivityTracker::default();
        tracker.observe(
            &event(json!({"type":"session_activity","sessionID":"live"})),
            1,
        );
        let baseline = tracker.sessions.lock().unwrap().len();
        for generation in 0..64 {
            let session_id = format!("session-{generation}");
            let first = tracker.begin_probe(&session_id);
            let second = tracker.begin_probe(&session_id);
            drop(first);
            assert_eq!(tracker.sessions.lock().unwrap().len(), baseline + 1);
            drop(second);
            assert_eq!(tracker.sessions.lock().unwrap().len(), baseline);

            let stale = tracker.begin_probe(&session_id);
            tracker.observe(
                &event(json!({"type":"session_activity","sessionID":session_id})),
                2,
            );
            tracker.observe(
                &event(json!({"type":"session_deleted","sessionID":session_id})),
                3,
            );
            let fresh = tracker.begin_probe(&session_id);
            stale.refresh(Some(SessionActivity::Idle), 4);
            assert_eq!(
                tracker.get(&session_id),
                None,
                "a late probe cannot revive a deleted session"
            );
            drop(fresh);
            assert_eq!(tracker.sessions.lock().unwrap().len(), baseline);
        }
    }

    #[test]
    fn a_turn_start_marks_busy_and_its_end_marks_idle_at_the_transition_times() {
        let tracker = SessionActivityTracker::default();
        assert_eq!(tracker.get("s"), None);
        tracker.observe(
            &event(json!({"type":"session_activity","sessionID":"s"})),
            100,
        );
        tracker.observe(
            &event(json!({"type":"session_activity","sessionID":"s"})),
            150,
        );
        tracker.observe(
            &event(json!({"type":"tool_call","sessionID":"s","name":"read","input":{}})),
            160,
        );
        assert_eq!(tracker.get("s"), Some((SessionActivity::Busy, 100)));
        assert_eq!(
            tracker.latest_reading("s"),
            Some((SessionActivity::Busy, 160))
        );
        tracker.observe(
            &event(json!({"type":"turn_ended","sessionID":"s","stop_reason":"stop"})),
            200,
        );
        tracker.observe(
            &event(json!({"type":"session_status","sessionID":"s","status":{"state":"idle"}})),
            210,
        );
        assert_eq!(tracker.get("s"), Some((SessionActivity::Idle, 200)));
        assert_eq!(
            tracker.latest_reading("s"),
            Some((SessionActivity::Idle, 210))
        );
    }

    #[test]
    fn opencode_abort_ends_the_turn_and_other_errors_do_not() {
        let tracker = SessionActivityTracker::default();
        tracker.observe(
            &event(json!({"type":"session_status","sessionID":"s","status":{"state":"active"}})),
            10,
        );
        tracker.observe(
            &event(json!({"type":"session_error","sessionID":"s","name":"APIError","message":"retrying"})),
            20,
        );
        assert_eq!(tracker.get("s"), Some((SessionActivity::Busy, 10)));
        tracker.observe(
            &event(json!({"type":"session_error","sessionID":"s","name":"MessageAbortedError","message":"aborted"})),
            30,
        );
        assert_eq!(tracker.get("s"), Some((SessionActivity::Idle, 30)));
    }

    #[test]
    fn ended_parked_or_forgotten_sessions_read_as_unknown() {
        let tracker = SessionActivityTracker::default();
        for ending in [
            json!({"type":"session_deleted","sessionID":"s"}),
            json!({"type":"session_status","sessionID":"s","status":{"state":"terminal","kind":"crashed"}}),
            json!({"type":"session_status","sessionID":"s","status":{"state":"waiting","on":"auth_required"}}),
        ] {
            tracker.observe(
                &event(json!({"type":"session_activity","sessionID":"s"})),
                1,
            );
            tracker.observe(&event(ending), 2);
            assert_eq!(tracker.get("s"), None);
            assert_eq!(tracker.latest_reading("s"), None);
        }
        tracker.observe(
            &event(json!({"type":"session_activity","sessionID":"s"})),
            3,
        );
        tracker.forget("s");
        assert_eq!(tracker.get("s"), None);
        assert_eq!(tracker.latest_reading("s"), None);
    }

    #[test]
    fn an_authoritative_read_refreshes_observation_but_never_overwrites_a_newer_event() {
        let tracker = SessionActivityTracker::default();
        tracker
            .begin_probe("s")
            .refresh(Some(SessionActivity::Busy), 100);
        let probe = tracker.begin_probe("s");
        tracker.observe(
            &event(json!({"type":"session_activity","sessionID":"s"})),
            150,
        );
        probe.refresh(Some(SessionActivity::Idle), 160);
        assert_eq!(
            tracker.latest_reading("s"),
            Some((SessionActivity::Busy, 150))
        );
        tracker
            .begin_probe("s")
            .refresh(Some(SessionActivity::Busy), 200);
        assert_eq!(tracker.get("s"), Some((SessionActivity::Busy, 100)));
        assert_eq!(
            tracker.latest_reading("s"),
            Some((SessionActivity::Busy, 200))
        );
        tracker.begin_probe("s").refresh(None, 210);
        assert_eq!(tracker.latest_reading("s"), None);
    }

    #[test]
    fn an_activity_change_signals_and_a_repeat_does_not() {
        let tracker = SessionActivityTracker::default();
        let mut changes = tracker.subscribe_changes();
        tracker.observe(
            &event(json!({"type":"session_activity","sessionID":"s"})),
            1,
        );
        assert!(changes.has_changed().unwrap());
        changes.borrow_and_update();
        tracker.observe(
            &event(json!({"type":"session_activity","sessionID":"s"})),
            2,
        );
        assert!(!changes.has_changed().unwrap(), "busy again is no change");
        tracker.forget("s");
        assert!(changes.has_changed().unwrap());
    }

    #[test]
    fn session_signals_wake_only_their_own_session_and_drop_unwatched_ones() {
        let signals = SessionSignals::default();
        let a = signals.subscribe("a");
        let mut b = signals.subscribe("b");
        signals.notify("a");
        assert!(a.has_changed().unwrap());
        assert!(!b.has_changed().unwrap());
        b.borrow_and_update();
        drop(a);
        signals.notify("a");
        assert!(!signals.senders.lock().unwrap().contains_key("a"));
        signals.notify("unwatched");
        assert!(!signals.senders.lock().unwrap().contains_key("unwatched"));
    }
}
