//! Sources that said they have something new, until the loop that reads them
//! has looked.
//!
//! Such an event carries nothing but "look again", and reading the source can
//! take seconds. Runs of every session share the event's cursor, which gives out
//! one event at a time, so the event is confirmed once the source is noted here.
//! The list lives in memory: after a restart the loop's regular pass reads each
//! source anyway.

use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Mutex, MutexGuard},
};
use tokio::{sync::Notify, time::Instant};

use super::{EventCadence, ReadFailure, MAX_ATTEMPTS, READ_BOUND, RETRY_DELAY};

/// The sources that one loop has to look at again. Several hints for the same
/// source are one.
#[derive(Default)]
pub struct Hints {
    waiting: Mutex<BTreeMap<String, Waiting>>,
    noted: Notify,
}

#[derive(Clone, Copy)]
struct Waiting {
    attempt: u64,
    due: Instant,
}

/// A source whose turn it is.
#[derive(Debug)]
pub struct Hint {
    pub source: String,
    attempt: u64,
}

impl Hints {
    fn waiting(&self) -> MutexGuard<'_, BTreeMap<String, Waiting>> {
        self.waiting.lock().unwrap()
    }

    /// Ask the loop to read `source` now, also when a failed read is waiting for
    /// its next attempt.
    pub fn note(&self, source: &str) {
        let hint = Waiting {
            attempt: 1,
            due: Instant::now(),
        };
        self.waiting().insert(source.to_owned(), hint);
        self.noted.notify_one();
    }

    /// Wait for the next source to read. A hint that comes in while it is being
    /// read counts as a new one, because that read may have missed its news.
    /// Dropping the future loses nothing.
    pub async fn next(&self) -> Hint {
        loop {
            let first = {
                let mut waiting = self.waiting();
                let first = waiting
                    .iter()
                    .min_by_key(|(_, hint)| hint.due)
                    .map(|(source, hint)| (source.clone(), *hint));
                match first {
                    Some((source, hint)) if hint.due <= Instant::now() => {
                        waiting.remove(&source);
                        return Hint {
                            source,
                            attempt: hint.attempt,
                        };
                    }
                    first => first.map(|(_, hint)| hint.due),
                }
            };
            match first {
                Some(due) => tokio::select! {
                    () = self.noted.notified() => {}
                    () = tokio::time::sleep_until(due) => {}
                },
                None => self.noted.notified().await,
            }
        }
    }
}

impl EventCadence {
    /// Take the result of reading a hint's source. Only a read that worked
    /// puts the loop's regular pass off. A failed one is repeated later, unless
    /// a newer hint is waiting already.
    pub fn settle(&self, hints: &Hints, hint: Hint, result: Result<(), ReadFailure>) {
        let Hint { source, attempt } = hint;
        let (action, reason) = match result {
            Ok(()) => return self.handled(&source),
            Err(ReadFailure::Skipped(reason)) => ("skipped", reason.to_owned()),
            Err(ReadFailure::Permanent) => ("terminated", "the reader refused it".to_owned()),
            Err(ReadFailure::Retry(reason)) if attempt >= MAX_ATTEMPTS => ("terminated", reason),
            Err(ReadFailure::Retry(reason)) => {
                let again = Waiting {
                    attempt: attempt + 1,
                    due: Instant::now() + RETRY_DELAY,
                };
                hints.waiting().entry(source.clone()).or_insert(again);
                ("nak", reason)
            }
        };
        self.failures.record(&source, action, &source, &reason);
    }
}

/// Run one read for an event, for at most [`READ_BOUND`].
pub async fn bounded(
    read: impl Future<Output = Result<(), ReadFailure>>,
) -> Result<(), ReadFailure> {
    tokio::time::timeout(READ_BOUND, read)
        .await
        .unwrap_or_else(|_| Err(ReadFailure::Retry("event reader timed out".into())))
}
