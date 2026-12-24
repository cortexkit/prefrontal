use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
};

use tokio::sync::watch;

use super::{CatalogHold, CatalogHoldState};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogTrust {
    Verified {
        id: String,
    },
    Withdrawn {
        id: String,
    },
    FirstReleasePending,
    /// There is no trust file, so nothing will say when the catalog is trusted
    /// again. A hold ends on this answer.
    Absent,
    /// The trust record is there but could not be read or understood.
    Unavailable,
}

/// A read of the separately owned trust record. Implementations must not
/// perform blocking I/O on the runtime thread or return a cached answer.
pub trait CatalogTrustReader: Send + Sync + 'static {
    fn read(&self) -> Pin<Box<dyn Future<Output = CatalogTrust> + Send + '_>>;

    /// Whether there is no trust record at all. Asked once for each refusal, on
    /// the runtime thread, so it may look a file up but must not read it.
    fn is_missing(&self) -> bool {
        false
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CatalogHint {
    sequence: u64,
    at_ms: i64,
}

#[derive(Debug, Clone)]
pub struct CatalogTrustCheck {
    pub(super) started_at_ms: i64,
    pub(super) finished_at_ms: i64,
    pub(super) answer: CatalogTrust,
    sequence: u64,
    hint: Option<CatalogHint>,
}

impl CatalogTrustCheck {
    pub fn answer(&self) -> &CatalogTrust {
        &self.answer
    }

    pub(super) fn covers(&self, hold: &CatalogHold) -> bool {
        self.started_at_ms >= hold.waiting_since_ms
            && (hold
                .next_check_at_ms
                .is_some_and(|due| self.started_at_ms >= due)
                || self.hint.is_some_and(|hint| {
                    hint.at_ms > hold.waiting_since_ms
                        && self.sequence > hint.sequence
                        && self.started_at_ms >= hint.at_ms
                }))
    }
}

type SharedRead = watch::Sender<Option<CatalogTrustCheck>>;

#[derive(Default)]
struct State {
    sequence: u64,
    running: Option<InFlight>,
    pending: Option<SharedRead>,
    last: Option<CatalogTrustCheck>,
}

struct InFlight {
    started: Option<(i64, u64)>,
    result: SharedRead,
}

pub(super) struct Coordinator {
    reader: Arc<dyn CatalogTrustReader>,
    clock_ms: Box<dyn Fn() -> i64 + Send + Sync>,
    state: Mutex<State>,
    hints: watch::Sender<Option<CatalogHint>>,
}

impl Coordinator {
    pub(super) fn new(
        reader: Arc<dyn CatalogTrustReader>,
        clock_ms: impl Fn() -> i64 + Send + Sync + 'static,
    ) -> Self {
        Self {
            reader,
            clock_ms: Box::new(clock_ms),
            state: Mutex::default(),
            hints: watch::channel(None).0,
        }
    }

    pub(super) fn record_is_missing(&self) -> bool {
        self.reader.is_missing()
    }

    pub(super) fn now_ms(&self) -> i64 {
        (self.clock_ms)()
    }

    pub(super) fn hint_changed(&self) {
        let hint = {
            let mut state = self.state.lock().unwrap();
            state.sequence += 1;
            CatalogHint {
                sequence: state.sequence,
                at_ms: (self.clock_ms)(),
            }
        };
        self.hints.send_if_modified(|latest| {
            if latest.is_some_and(|latest| latest.sequence >= hint.sequence) {
                return false;
            }
            *latest = Some(hint);
            true
        });
    }

    pub(super) fn subscribe_hints(&self) -> watch::Receiver<Option<CatalogHint>> {
        self.hints.subscribe()
    }

    pub(super) async fn check_batch(
        self: &Arc<Self>,
        holds: &[&CatalogHold],
        hint: Option<CatalogHint>,
    ) -> Option<CatalogTrustCheck> {
        let now = (self.clock_ms)();
        let mut floor = None;
        let mut uses_hint = false;
        let mut due_after_hint = false;
        for hold in holds
            .iter()
            .filter(|hold| hold.state == CatalogHoldState::Waiting)
        {
            let Some(due) = hold.next_check_at_ms else {
                continue;
            };
            // A hint in the same clock tick as a reblock may belong to the
            // old release. Use the timer rather than recycling that hint.
            let fresh_hint =
                hint.filter(|hint| hint.at_ms > hold.waiting_since_ms && hint.at_ms <= now);
            uses_hint |= fresh_hint.is_some();
            let minimum = match (now >= due, fresh_hint) {
                (true, Some(hint)) => {
                    due_after_hint |= due > hint.at_ms;
                    due.max(hint.at_ms)
                }
                (true, None) => {
                    due_after_hint = true;
                    due
                }
                (false, Some(hint)) => hint.at_ms,
                (false, None) => continue,
            };
            floor = Some(floor.map_or(minimum, |old: i64| old.max(minimum)));
        }
        let floor = floor?;
        let min_sequence = if uses_hint { hint?.sequence } else { 0 };
        let qualifies = |started: i64, sequence: u64| started >= floor && sequence > min_sequence;
        let mut receiver = {
            let mut state = self.state.lock().unwrap();
            // A second driver can process the same hint just after the first
            // read finishes. Cache only that hint's read, not scheduled polls.
            if uses_hint && !due_after_hint {
                if let Some(last) = state
                    .last
                    .as_ref()
                    .filter(|last| qualifies(last.started_at_ms, last.sequence))
                {
                    return Some(CatalogTrustCheck {
                        hint,
                        ..last.clone()
                    });
                }
            }
            if let Some(running) = state.running.as_ref().filter(|read| {
                read.started
                    .is_none_or(|(at_ms, sequence)| qualifies(at_ms, sequence))
            }) {
                running.result.subscribe()
            } else {
                let result = state.pending.get_or_insert_with(|| watch::channel(None).0);
                let receiver = result.subscribe();
                if state.running.is_none() {
                    self.start_pending(&mut state);
                }
                receiver
            }
        };
        let read = receiver.wait_for(Option::is_some).await.ok()?.clone()?;
        qualifies(read.started_at_ms, read.sequence).then_some(CatalogTrustCheck { hint, ..read })
    }

    fn start_pending(self: &Arc<Self>, state: &mut State) {
        let Some(result) = state.pending.take() else {
            return;
        };
        if result.receiver_count() == 0 {
            return;
        }
        state.running = Some(InFlight {
            started: None,
            result: result.clone(),
        });
        let coordinator = Arc::clone(self);
        tokio::spawn(async move {
            use futures_util::FutureExt;
            let (started_at_ms, sequence) = {
                let mut state = coordinator.state.lock().unwrap();
                state.sequence += 1;
                let stamp = ((coordinator.clock_ms)(), state.sequence);
                state.running.as_mut().expect("read owns the slot").started = Some(stamp);
                stamp
            };
            // The read outlives any one caller. A port panic must not strand
            // the next scheduled check or leave the read slot occupied.
            let answer = std::panic::AssertUnwindSafe(async { coordinator.reader.read().await })
                .catch_unwind()
                .await
                .unwrap_or(CatalogTrust::Unavailable);
            coordinator.finish(
                result,
                CatalogTrustCheck {
                    started_at_ms,
                    finished_at_ms: (coordinator.clock_ms)(),
                    answer,
                    sequence,
                    hint: None,
                },
            );
        });
    }

    fn finish(self: &Arc<Self>, result: SharedRead, read: CatalogTrustCheck) {
        let mut state = self.state.lock().unwrap();
        state.last = Some(read.clone());
        result.send_replace(Some(read));
        state.running = None;
        self.start_pending(&mut state);
    }
}
