//! Opt-in, thread-local accounting for synchronous scheduler passes.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use super::{target_parts, InboxTarget};

#[derive(Clone, Debug, Default)]
pub struct InboxReadMetric {
    pub calls: usize,
    pub elapsed: Duration,
}

pub type InboxReadMetrics = BTreeMap<(String, &'static str), InboxReadMetric>;

thread_local! {
    static METRICS: RefCell<Option<InboxReadMetrics>> = const { RefCell::new(None) };
}

/// Count reads on this thread without logging target identities or store data.
/// The scope must stay on one thread; async probes need a current-thread runtime.
pub fn measure_inbox_reads<T>(f: impl FnOnce() -> T) -> (T, InboxReadMetrics) {
    struct Restore(Option<InboxReadMetrics>);
    impl Drop for Restore {
        fn drop(&mut self) {
            METRICS.with(|metrics| *metrics.borrow_mut() = self.0.take());
        }
    }
    let previous = METRICS.with(|metrics| metrics.replace(Some(BTreeMap::new())));
    let _restore = Restore(previous);
    let result = f();
    let metrics = METRICS.with(|metrics| metrics.take().unwrap_or_default());
    (result, metrics)
}

pub(crate) struct ReadTimer(Option<(String, &'static str, Instant)>);

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn record_row(operation: &'static str) {
    METRICS.with(|metrics| {
        if let Some(metrics) = metrics.borrow_mut().as_mut() {
            metrics
                .entry(("inbox".into(), operation))
                .or_default()
                .calls += 1;
        }
    });
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static BODY_BYTES: RefCell<Option<BTreeMap<String, usize>>> = const { RefCell::new(None) };
}

/// Count full body bytes returned when loading item and attempt records, grouped by ID.
#[cfg(any(test, feature = "test-support"))]
pub fn measure_inbox_body_reads<T>(f: impl FnOnce() -> T) -> (T, BTreeMap<String, usize>) {
    struct Restore(Option<BTreeMap<String, usize>>);
    impl Drop for Restore {
        fn drop(&mut self) {
            BODY_BYTES.with(|metrics| *metrics.borrow_mut() = self.0.take());
        }
    }
    let _restore = Restore(BODY_BYTES.with(|metrics| metrics.replace(Some(BTreeMap::new()))));
    let result = f();
    let bytes = BODY_BYTES.with(|metrics| metrics.take().unwrap_or_default());
    (result, bytes)
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn record_body_columns(row: &rusqlite::Row<'_>, id: &str, columns: &[&str]) {
    BODY_BYTES.with(|metrics| {
        if let Some(metrics) = metrics.borrow_mut().as_mut() {
            let Ok(id) = row.get::<_, String>(id) else {
                return;
            };
            let bytes: usize = columns
                .iter()
                .map(|column| match row.get_ref(*column) {
                    Ok(
                        rusqlite::types::ValueRef::Text(bytes)
                        | rusqlite::types::ValueRef::Blob(bytes),
                    ) => bytes.len(),
                    _ => 0,
                })
                .sum();
            *metrics.entry(id).or_default() += bytes;
        }
    });
}

impl ReadTimer {
    pub(crate) fn new(target: &InboxTarget, operation: &'static str) -> Self {
        Self(METRICS.with(|metrics| {
            metrics.borrow().as_ref().map(|_| {
                let (kind, id) = target_parts(target);
                (format!("{kind}:{id}"), operation, Instant::now())
            })
        }))
    }
}

impl Drop for ReadTimer {
    fn drop(&mut self) {
        if let Some((target, operation, start)) = self.0.take() {
            METRICS.with(|metrics| {
                if let Some(metrics) = metrics.borrow_mut().as_mut() {
                    let metric = metrics.entry((target, operation)).or_default();
                    metric.calls += 1;
                    metric.elapsed += start.elapsed();
                }
            });
        }
    }
}
