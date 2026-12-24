//! Accepted-but-unreplied request liveness.
//!
//! Clients can time out while the module looks healthy: SOME data requests
//! (store reads) answer instantly while other operations are accepted and never
//! replied. The daemon keeps no per-request relay accounting and demotes its
//! dropped-frame log to DEBUG, so method-level attribution must come from the
//! module side.
//!
//! This registry closes that gap from the module side, answering BOTH halves:
//! - per-method RECEIVED counters: a method whose received count stops advancing while
//!   clients time out means the request never reached us (daemon-side drop / relay issue);
//! - in-flight entries with ages: a request received >5s ago and still unreplied names a
//!   module-side wedge by METHOD (the ticker WARNs repeatedly WHILE it is in flight: a
//!   permanently wedged handler never completes, so completion-time logging would be blind).
//!
//! Zero-contention by design: one short std mutex hold per request begin/end; the ticker
//! scans under the same lock. No awaits under the lock.
//!
//! Ages are measured on the monotonic clock. A wall-clock step (an NTP correction, a
//! suspended laptop's clock catching up) must not age every in-flight request at once,
//! or the gauge would report the module wedged for a clock change.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

/// Each latency class keeps at most this many tool/action labels, plus `other`.
/// Label bytes are capped too, since tool names and actions are caller supplied.
pub const MAX_TOOL_LATENCY_LABELS: usize = 32;
const MAX_TOOL_LATENCY_LABEL_BYTES: usize = 64;
const OTHER_TOOL_LATENCY_LABEL: &str = "other";
const LATENCY_BUCKETS: usize = 66;

struct DurationHistogram {
    // Bucket zero holds zero microseconds; bucket n holds (2^(n-2), 2^(n-1)]
    // microseconds for n > 1. Bucket one holds one microsecond.
    buckets: [u64; LATENCY_BUCKETS],
    count: u64,
    max_us: u64,
}

impl Default for DurationHistogram {
    fn default() -> Self {
        Self {
            buckets: [0; LATENCY_BUCKETS],
            count: 0,
            max_us: 0,
        }
    }
}

impl DurationHistogram {
    fn record(&mut self, elapsed_us: u64) {
        let bucket = if elapsed_us == 0 {
            0
        } else {
            (u64::BITS - (elapsed_us - 1).leading_zeros()) as usize + 1
        };
        self.buckets[bucket.min(LATENCY_BUCKETS - 1)] += 1;
        self.count += 1;
        self.max_us = self.max_us.max(elapsed_us);
    }

    fn percentile_us(&self, percentile: u64) -> u64 {
        let rank = (u128::from(self.count) * u128::from(percentile)).div_ceil(100);
        let mut seen = 0_u128;
        for (bucket, count) in self.buckets.iter().enumerate() {
            seen += u128::from(*count);
            if seen >= rank {
                let upper = match bucket {
                    0 => 0,
                    65 => u64::MAX,
                    _ => 1_u64 << (bucket - 1),
                };
                return upper.min(self.max_us);
            }
        }
        self.max_us
    }

    fn summary(&self) -> serde_json::Value {
        serde_json::json!({
            "count": self.count,
            "p50_ms": self.percentile_us(50) as f64 / 1000.0,
            "p95_ms": self.percentile_us(95) as f64 / 1000.0,
            "p99_ms": self.percentile_us(99) as f64 / 1000.0,
            "max_ms": self.max_us as f64 / 1000.0,
        })
    }
}

#[derive(Default)]
struct ToolLatencyHistograms {
    active: HashMap<String, DurationHistogram>,
    declared_wait: HashMap<String, DurationHistogram>,
}

impl ToolLatencyHistograms {
    fn record(&mut self, label: String, declared_wait: bool, elapsed_us: u64) {
        let histograms = if declared_wait {
            &mut self.declared_wait
        } else {
            &mut self.active
        };
        let own_label = label.len() <= MAX_TOOL_LATENCY_LABEL_BYTES
            && (histograms.contains_key(&label)
                || histograms.len()
                    - usize::from(histograms.contains_key(OTHER_TOOL_LATENCY_LABEL))
                    < MAX_TOOL_LATENCY_LABELS);
        let key = if own_label {
            label
        } else {
            OTHER_TOOL_LATENCY_LABEL.to_owned()
        };
        histograms.entry(key).or_default().record(elapsed_us);
    }

    fn snapshot(&self) -> serde_json::Value {
        let summaries = |histograms: &HashMap<String, DurationHistogram>| {
            histograms
                .iter()
                .map(|(label, histogram)| (label.clone(), histogram.summary()))
                .collect::<serde_json::Map<_, _>>()
        };
        serde_json::json!({
            "scope": "since_boot",
            "bucket_scheme": "log2_microseconds_upper_bound",
            "label_cap_per_class": MAX_TOOL_LATENCY_LABELS,
            "active": summaries(&self.active),
            "declared_wait": summaries(&self.declared_wait),
        })
    }
}

struct ToolCallTiming {
    started: Instant,
    label: String,
    declared_wait: bool,
}

impl ToolCallTiming {
    fn new(name: &str, action: Option<&str>, declared_wait: bool) -> Self {
        let len = name
            .len()
            .saturating_add(action.map_or(0, |action| action.len().saturating_add(1)));
        let label = if len > MAX_TOOL_LATENCY_LABEL_BYTES {
            OTHER_TOOL_LATENCY_LABEL.to_owned()
        } else if let Some(action) = action {
            format!("{name}:{action}")
        } else {
            name.to_owned()
        };
        Self {
            started: Instant::now(),
            label,
            declared_wait,
        }
    }
}

/// Most distinct method names that get their own received counter. The method string
/// arrives from the client before any dispatch validates it, so without a cap a caller
/// sending ever-new method names would grow the counter map without limit. The real op
/// surface is a few hundred names; this leaves room for all of them.
pub const MAX_COUNTED_METHODS: usize = 1024;

/// Longest method name that gets its own received counter. Real op names are a few dozen
/// bytes; anything longer is not one, and keeping it would let a single request pin an
/// arbitrarily large key.
pub const MAX_COUNTED_METHOD_BYTES: usize = 128;

/// The received counter shared by methods that do not get their own: names past
/// [`MAX_COUNTED_METHOD_BYTES`], and new names once [`MAX_COUNTED_METHODS`] are counted.
pub const OTHER_METHODS_KEY: &str = "<other>";

#[derive(Debug, Clone)]
struct InFlight {
    method: String,
    channel: u16,
    corr: u64,
    /// Milliseconds since the registry's monotonic `epoch`, not since the Unix epoch.
    started_ms: i64,
}
prefrontal_core::held_bytes!(InFlight { method });

pub struct RequestLiveness {
    /// The monotonic origin every in-flight age is measured from.
    epoch: Instant,
    in_flight: Mutex<HashMap<u64, InFlight>>,
    next_id: AtomicU64,
    received_total: AtomicU64,
    replied_total: AtomicU64,
    /// Per-method received counters, bounded by [`MAX_COUNTED_METHODS`] keys plus the
    /// shared [`OTHER_METHODS_KEY`] bucket.
    received_by_method: Mutex<HashMap<String, u64>>,
    tool_latency: Mutex<ToolLatencyHistograms>,
}

impl RequestLiveness {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("requests.in_flight", &self.in_flight);
        report.collection("requests.by_method", &self.received_by_method);
    }
}

impl Default for RequestLiveness {
    fn default() -> Self {
        Self {
            epoch: Instant::now(),
            in_flight: Mutex::default(),
            next_id: AtomicU64::default(),
            received_total: AtomicU64::default(),
            replied_total: AtomicU64::default(),
            received_by_method: Mutex::default(),
            tool_latency: Mutex::default(),
        }
    }
}

/// RAII guard for request liveness or tool duration. Every handler exit path,
/// including an error or panic unwind, completes the accounting it owns.
pub struct InFlightRequest {
    registry: Arc<RequestLiveness>,
    id: Option<u64>,
    tool_timing: Option<ToolCallTiming>,
}

impl Drop for InFlightRequest {
    fn drop(&mut self) {
        if let Some(id) = self.id {
            self.registry.replied_total.fetch_add(1, Ordering::Relaxed);
            self.registry
                .in_flight
                .lock()
                .expect("request liveness poisoned")
                .remove(&id);
        }
        if let Some(timing) = self.tool_timing.take() {
            let elapsed_us =
                u64::try_from(timing.started.elapsed().as_micros()).unwrap_or(u64::MAX);
            self.registry
                .tool_latency
                .lock()
                .expect("request liveness poisoned")
                .record(timing.label, timing.declared_wait, elapsed_us);
        }
    }
}

/// Flat allowance for an ordinary store-backed op.
pub const DEFAULT_STUCK_ALLOWANCE_MS: i64 = 30_000;

/// How the tool route names a tool call when it registers it here:
/// `tool_call.<tool name>`.
pub const TOOL_CALL_PREFIX: &str = "tool_call.";

pub fn tool_call_label(name: &str, arguments: &serde_json::Value) -> String {
    if name == "work" {
        if let Some(action) = arguments.get("action").and_then(serde_json::Value::as_str) {
            return format!("{TOOL_CALL_PREFIX}{name}:{action}");
        }
    }
    format!("{TOOL_CALL_PREFIX}{name}")
}

/// Time a held op gets past its own bound for the dispatch and reply legs
/// before it counts as overdue.
pub const REPLY_MARGIN_MS: i64 = 60_000;

/// Requests that can hold a handler slot get a pool separate from short reads
/// and writes. Their health allowances and dispatch classification share this table.
struct LongHeldOp {
    method: &'static str,
    bound_ms: fn() -> i64,
}

const LONG_HELD_OPS: &[LongHeldOp] = &[
    LongHeldOp {
        method: "wake.author",
        bound_ms: || i64::MAX,
    },
    LongHeldOp {
        method: "tool_call.ask",
        bound_ms: || duration_ms(crate::broca_ask::TOOL_WAIT_LIMIT),
    },
    LongHeldOp {
        method: "tool_call.sidekick",
        bound_ms: || duration_ms(crate::sidekick::FOREGROUND_WAIT),
    },
    LongHeldOp {
        method: "tool_call.sidekick:module",
        bound_ms: || i64::MAX,
    },
    LongHeldOp {
        method: "tool_call.web_search",
        bound_ms: web_search_bound_ms,
    },
    LongHeldOp {
        method: "tool_call.bash",
        bound_ms: || crate::module_bash::MAX_TIMEOUT_MS as i64,
    },
    // A runner head's waiting calls hold their request for up to one wait
    // window. The pool sees only the tool name, so every `work` call takes a
    // long-held slot; the liveness label names the action, so only `wait`
    // gets the long allowance and other work actions keep the 30 s one.
    LongHeldOp {
        method: "tool_call.work",
        bound_ms: || crate::runner_head_tools::WORK_WAIT_MAX_MS as i64,
    },
    LongHeldOp {
        method: "tool_call.work:wait",
        bound_ms: || crate::runner_head_tools::WORK_WAIT_MAX_MS as i64,
    },
    LongHeldOp {
        method: "tool_call.room_wait",
        bound_ms: || crate::runner_head_tools::ROOM_WAIT_MAX_MS as i64,
    },
    LongHeldOp {
        method: "tool_call.meeting_wait",
        bound_ms: || crate::runner_head_tools::ROOM_WAIT_MAX_MS as i64,
    },
    // These subscriptions hold their request until an event or cancellation,
    // without a fixed lifetime. A refresh interval is not a handler deadline.
    LongHeldOp {
        method: "ask.watch_pending_for_user",
        bound_ms: open_ended_bound_ms,
    },
    LongHeldOp {
        method: "fleet.status_watch",
        bound_ms: open_ended_bound_ms,
    },
    LongHeldOp {
        method: crate::awaited_work::approvals::WATCH,
        bound_ms: open_ended_bound_ms,
    },
    LongHeldOp {
        method: "board.versions_watch",
        bound_ms: open_ended_bound_ms,
    },
    LongHeldOp {
        method: "work.graph_watch",
        bound_ms: open_ended_bound_ms,
    },
    LongHeldOp {
        method: "artifact.list_for_user_watch",
        bound_ms: open_ended_bound_ms,
    },
    LongHeldOp {
        method: "review.list_for_user_watch",
        bound_ms: open_ended_bound_ms,
    },
    LongHeldOp {
        method: "persona.list_watch",
        bound_ms: open_ended_bound_ms,
    },
    LongHeldOp {
        method: "rooms.watch_for_user",
        bound_ms: open_ended_bound_ms,
    },
    LongHeldOp {
        method: "rooms.posts_watch",
        bound_ms: open_ended_bound_ms,
    },
    // llm.oneshot and knowhow.search take early dispatcher paths before generic
    // request-liveness registration and have no declared end-to-end health bound.
    // Search also accepts an uncapped caller wait.
    LongHeldOp {
        method: "llm.oneshot",
        bound_ms: open_ended_bound_ms,
    },
    LongHeldOp {
        method: "knowhow.search",
        bound_ms: open_ended_bound_ms,
    },
    // Resolving a plain ask's head agent follows linked parent scopes, issuing
    // one bounded remote read at a time.
    LongHeldOp {
        method: "ask.record",
        bound_ms: || {
            crate::ask_head::PARENT_LOOKUP_LIMIT as i64
                * duration_ms(crate::ask_head::PARENT_LOOKUP_TIMEOUT)
        },
    },
    // manager.prompt can wait for a slot under a caller-selected reply budget.
    LongHeldOp {
        method: "manager.prompt",
        bound_ms: open_ended_bound_ms,
    },
    // Before registering a head scope, initial sync flushes pending run-scope
    // endings one at a time. Each ending has its own timeout, so total wait grows
    // with the number of pending rows.
    LongHeldOp {
        method: crate::scope_bind_proof::OP,
        bound_ms: open_ended_bound_ms,
    },
    // Package checks and prefetches await each package in a caller-sized batch,
    // with per-read timeouts but no fixed end-to-end deadline.
    LongHeldOp {
        method: crate::catalog_consumer::CHECK_OP,
        bound_ms: open_ended_bound_ms,
    },
    LongHeldOp {
        method: crate::catalog_consumer::PREFETCH_OP,
        bound_ms: open_ended_bound_ms,
    },
];

fn open_ended_bound_ms() -> i64 {
    // There is no fixed lifetime to exceed. Saturating addition of the reply
    // margin preserves that instead of inventing a deadline for these handlers.
    i64::MAX
}

fn duration_ms(duration: std::time::Duration) -> i64 {
    duration.as_millis() as i64
}

fn web_search_bound_ms() -> i64 {
    duration_ms(crate::web_search_relay::WEB_SEARCH_DEADLINE)
}

pub const LONG_HELD_REQUEST_LIMIT: usize = 192;
pub const MAX_CONTROL_REQUEST_BYTES: usize = 1024 * 1024;

/// Inspect only envelope labels; serde skips arguments and params without
/// constructing their JSON trees. Labels returned to the SDK come from the table,
/// never from untrusted request text.
pub fn classify_request(body: &[u8]) -> subc_client_rs::RequestClass {
    classify_control_request(body, classify_envelope)
}

fn classify_control_request(
    body: &[u8],
    classify: impl FnOnce(&[u8]) -> subc_client_rs::RequestClass,
) -> subc_client_rs::RequestClass {
    if body.len() > MAX_CONTROL_REQUEST_BYTES {
        return subc_client_rs::RequestClass::default_pool();
    }
    classify(body)
}

fn classify_envelope(body: &[u8]) -> subc_client_rs::RequestClass {
    #[derive(serde::Deserialize)]
    struct Envelope<'a> {
        #[serde(default, borrow)]
        method: Option<&'a serde_json::value::RawValue>,
        #[serde(default, borrow)]
        name: Option<&'a serde_json::value::RawValue>,
    }
    let Ok(envelope) = serde_json::from_slice::<Envelope<'_>>(body) else {
        return subc_client_rs::RequestClass::default_pool();
    };
    let label = |raw: &serde_json::value::RawValue| serde_json::from_str::<String>(raw.get()).ok();
    let method = envelope.method.and_then(label);
    let name = envelope.name.and_then(label);
    // Either envelope can arrive on this connection. If both labels are present,
    // reserve a long-held slot when either could dispatch to a held handler.
    LONG_HELD_OPS
        .iter()
        .find(|op| {
            method.as_deref() == Some(op.method)
                || op
                    .method
                    .strip_prefix(TOOL_CALL_PREFIX)
                    .is_some_and(|tool| name.as_deref() == Some(tool))
        })
        .map_or_else(subc_client_rs::RequestClass::default_pool, |op| {
            subc_client_rs::RequestClass::long_held().with_op(op.method)
        })
}

#[test]
fn oversize_control_request_does_not_reach_classifier_decode() {
    let calls = std::cell::Cell::new(0);
    let classify = |_: &[u8]| {
        calls.set(calls.get() + 1);
        subc_client_rs::RequestClass::long_held()
    };
    let body = vec![0; MAX_CONTROL_REQUEST_BYTES + 1];
    assert_eq!(
        classify_control_request(&body, classify),
        subc_client_rs::RequestClass::default_pool()
    );
    assert_eq!(calls.get(), 0);
    classify_control_request(&body[..MAX_CONTROL_REQUEST_BYTES], classify);
    assert_eq!(calls.get(), 1);
}

impl RequestLiveness {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Milliseconds since this registry was created, on the monotonic clock.
    fn now_ms(&self) -> i64 {
        i64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(i64::MAX)
    }

    /// Register a just-accepted data request; hold the returned guard for the handler's
    /// lifetime.
    pub fn begin(self: &Arc<Self>, method: &str, channel: u16, corr: u64) -> InFlightRequest {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.received_total.fetch_add(1, Ordering::Relaxed);
        {
            let mut by_method = self
                .received_by_method
                .lock()
                .expect("request liveness poisoned");
            let own_counter = method.len() <= MAX_COUNTED_METHOD_BYTES
                && (by_method.contains_key(method) || by_method.len() < MAX_COUNTED_METHODS);
            let key = if own_counter {
                method
            } else {
                OTHER_METHODS_KEY
            };
            match by_method.get_mut(key) {
                Some(count) => *count += 1,
                None => {
                    by_method.insert(key.to_string(), 1);
                }
            }
        }
        let started_ms = self.now_ms();
        self.in_flight
            .lock()
            .expect("request liveness poisoned")
            .insert(
                id,
                InFlight {
                    method: method.to_string(),
                    channel,
                    corr,
                    started_ms,
                },
            );
        InFlightRequest {
            registry: Arc::clone(self),
            id: Some(id),
            tool_timing: None,
        }
    }

    /// Time all tool dispatch paths without changing health registration. Some
    /// tools return before the ordinary accepted-request liveness guard.
    pub fn time_tool_call(
        self: &Arc<Self>,
        name: &str,
        arguments: &serde_json::Value,
    ) -> InFlightRequest {
        let action = match name {
            "board" => arguments.get("verb"),
            "room_wait" | "meeting_wait" | "sidekick" => None,
            _ => arguments.get("action"),
        }
        .and_then(serde_json::Value::as_str);
        // Match the parked-call classification in session_tool_control::Controls.
        // An ask without an action also holds its reply for an answer; ask calls
        // with an action create or manage asks without waiting for the answer.
        let declared_wait = matches!(name, "room_wait" | "meeting_wait")
            || (name == "work" && action == Some("wait"))
            || (name == "sidekick"
                && arguments
                    .get("background")
                    .and_then(serde_json::Value::as_bool)
                    != Some(true))
            || (name == "ask" && action.is_none());
        InFlightRequest {
            registry: Arc::clone(self),
            id: None,
            tool_timing: Some(ToolCallTiming::new(name, action, declared_wait)),
        }
    }

    /// Completed elapsed tool times since boot, not restricted by a diagnostics
    /// query window. Quantiles are bucket upper bounds clamped to the exact max.
    pub fn tool_latency_snapshot(&self) -> serde_json::Value {
        self.tool_latency
            .lock()
            .expect("request liveness poisoned")
            .snapshot()
    }

    /// Health allowance for a held request: its handler's bound plus time for
    /// dispatch and reply. The same table selects the long-held request pool.
    pub fn declared_duration_ms(method: &str) -> Option<i64> {
        LONG_HELD_OPS
            .iter()
            .find(|op| op.method == method)
            .map(|op| (op.bound_ms)().saturating_add(REPLY_MARGIN_MS))
    }

    /// How long a method may legitimately stay in flight before it is evidence of a
    /// wedge rather than of work: its declared duration, or 30 s for an ordinary op.
    pub fn stuck_allowance_ms(method: &str) -> i64 {
        Self::declared_duration_ms(method).unwrap_or(DEFAULT_STUCK_ALLOWANCE_MS)
    }

    /// The oldest in-flight request past its OWN allowance, as (method, age). `None`
    /// means nothing is overdue, however long a legitimately slow op has been running.
    pub fn oldest_overdue(&self) -> Option<(String, i64)> {
        let now = self.now_ms();
        let map = self.in_flight.lock().expect("request liveness poisoned");
        map.values()
            .filter(|r| now - r.started_ms > Self::stuck_allowance_ms(&r.method))
            .max_by_key(|r| now - r.started_ms)
            .map(|r| (r.method.clone(), now - r.started_ms))
    }

    /// One ticker pass: WARN (stderr → daemon log) for every in-flight request older than
    /// `warn_after_ms`, or, for an op that declares a longer duration, older than that
    /// duration: a model-backed op inside its declared time is working, and a WARN that
    /// it is "unreplied" reads as a wedge to whoever watches the log. Deliberately
    /// re-warns on every pass while the request stays wedged. Returns the number of
    /// over-age requests (for tests).
    pub fn warn_overdue(&self, warn_after_ms: i64) -> usize {
        let now = self.now_ms();
        let overdue: Vec<InFlight> = {
            let map = self.in_flight.lock().expect("request liveness poisoned");
            map.values()
                .filter(|r| {
                    let threshold = Self::declared_duration_ms(&r.method).unwrap_or(warn_after_ms);
                    now - r.started_ms > threshold
                })
                .cloned()
                .collect()
        };
        for r in &overdue {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] WARN: request accepted but unreplied for {}ms: method={} channel={} corr={}",
                now - r.started_ms,
                r.method,
                r.channel,
                r.corr
            );
        }
        overdue.len()
    }

    /// Observable snapshot for `manager.status`: in-flight count, the oldest in-flight age
    /// (ms) with its method, lifetime received/replied totals, and per-method received counts.
    pub fn snapshot(&self) -> serde_json::Value {
        let now = self.now_ms();
        let (count, oldest) = {
            let map = self.in_flight.lock().expect("request liveness poisoned");
            let oldest = map
                .values()
                .max_by_key(|r| now - r.started_ms)
                .map(|r| (r.method.clone(), now - r.started_ms));
            (map.len(), oldest)
        };
        let by_method = self
            .received_by_method
            .lock()
            .expect("request liveness poisoned")
            .clone();
        serde_json::json!({
            "inFlight": count,
            // The allowance beside the age, so a reader of the gauge can tell a long
            // model-backed op inside its declared duration from a stuck one.
            "oldestInFlight": oldest.map(|(method, age_ms)| {
                let allowance_ms = Self::stuck_allowance_ms(&method);
                serde_json::json!({ "method": method, "ageMs": age_ms, "allowanceMs": allowance_ms })
            }),
            "oldestOverdue": self.oldest_overdue().map(|(method, age_ms)| serde_json::json!({ "method": method, "ageMs": age_ms })),
            "receivedTotal": self.received_total.load(Ordering::Relaxed),
            "repliedTotal": self.replied_total.load(Ordering::Relaxed),
            "receivedByMethod": by_method,
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
impl RequestLiveness {
    /// Move every in-flight request's start `ms` into the past, so tests can age a
    /// request without sleeping.
    pub fn backdate_all_for_test(&self, ms: i64) {
        for r in self
            .in_flight
            .lock()
            .expect("request liveness poisoned")
            .values_mut()
        {
            r.started_ms -= ms;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completed_tool_calls_count_once_on_drop() {
        let reg = RequestLiveness::new();
        let arguments = serde_json::json!({"action": "show"});
        let live = reg.begin("tool_call.work:show", 1, 1);
        let mut call = reg.time_tool_call("work", &arguments);
        assert!(reg.tool_latency_snapshot()["active"]["work:show"].is_null());
        call.tool_timing.as_mut().unwrap().started -= std::time::Duration::from_millis(10);
        drop(call);
        drop(live);
        for _ in 1..100 {
            drop(reg.time_tool_call("work", &arguments));
        }
        let summary = reg.tool_latency_snapshot();
        let observed = summary["active"]["work:show"]["count"]
            .as_u64()
            .unwrap_or(0);
        eprintln!("completed-duration observations: {observed}/100 calls");
        assert_eq!(observed, 100);
        assert!(summary["active"]["work:show"]["max_ms"].as_f64().unwrap() >= 10.0);
        assert_eq!(
            reg.snapshot()["repliedTotal"],
            1,
            "timers do not double-count health replies"
        );
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _call = reg.time_tool_call("work", &arguments);
            panic!("handler panicked");
        }));
        assert_eq!(
            reg.tool_latency_snapshot()["active"]["work:show"]["count"],
            101
        );
    }

    #[test]
    fn latency_quantiles_use_fixed_log_buckets_and_exact_max() {
        let mut histogram = DurationHistogram::default();
        for ms in 1..=100 {
            histogram.record(ms * 1000);
        }
        let summary = histogram.summary();
        assert_eq!(summary["count"], 100);
        assert_eq!(summary["p50_ms"], 65.536);
        assert_eq!(summary["p95_ms"], 100.0);
        assert_eq!(summary["p99_ms"], 100.0);
        assert_eq!(summary["max_ms"], 100.0);
        assert_eq!(histogram.buckets.len(), 66);
        assert_eq!(histogram.buckets.iter().sum::<u64>(), 100);
        for us in [0, 1, 2, 3, 1_u64 << 63, u64::MAX] {
            let mut one = DurationHistogram::default();
            one.record(us);
            assert_eq!(one.percentile_us(50), us);
        }
    }

    #[test]
    fn latency_labels_are_bounded_and_declared_waits_stay_separate() {
        let reg = RequestLiveness::new();
        for i in 0..MAX_TOOL_LATENCY_LABELS + 500 {
            drop(reg.time_tool_call("work", &serde_json::json!({"action": format!("action{i}")})));
        }
        drop(reg.time_tool_call("work", &serde_json::json!({"action": "action0"})));
        drop(reg.time_tool_call(&"x".repeat(10_000), &serde_json::json!({})));
        for (name, args, label) in [
            ("work", serde_json::json!({"action": "wait"}), "work:wait"),
            ("room_wait", serde_json::json!({}), "room_wait"),
            ("meeting_wait", serde_json::json!({}), "meeting_wait"),
            ("sidekick", serde_json::json!({}), "sidekick"),
            ("ask", serde_json::json!({}), "ask"),
        ] {
            drop(reg.time_tool_call(name, &args));
            let snap = reg.tool_latency_snapshot();
            assert_eq!(snap["declared_wait"][label]["count"], 1);
            assert!(snap["active"][label].is_null());
        }
        let snap = reg.tool_latency_snapshot();
        let active = snap["active"].as_object().unwrap();
        assert_eq!(active.len(), MAX_TOOL_LATENCY_LABELS + 1);
        assert_eq!(active["other"]["count"], 501);
        assert_eq!(active["work:action0"]["count"], 2);
        let histograms = reg.tool_latency.lock().unwrap();
        assert!(histograms
            .active
            .keys()
            .all(|key| key.len() <= MAX_TOOL_LATENCY_LABEL_BYTES));
        assert!(histograms
            .active
            .values()
            .all(|histogram| histogram.buckets.len() == LATENCY_BUCKETS));
        eprintln!(
            "latency storage: {} active labels, {} wait labels, {} fixed buckets per label",
            active.len(),
            snap["declared_wait"].as_object().unwrap().len(),
            LATENCY_BUCKETS
        );
    }

    #[test]
    fn tool_actions_and_wait_modes_have_distinct_histograms() {
        let reg = RequestLiveness::new();
        for (name, args, label) in [
            ("ask", serde_json::json!({"action": "create"}), "ask:create"),
            ("board", serde_json::json!({"verb": "show"}), "board:show"),
            (
                "board",
                serde_json::json!({"verb": "update"}),
                "board:update",
            ),
            ("inbox", serde_json::json!({"action": "read"}), "inbox:read"),
            (
                "sidekick",
                serde_json::json!({"background": true}),
                "sidekick",
            ),
        ] {
            drop(reg.time_tool_call(name, &args));
            assert_eq!(reg.tool_latency_snapshot()["active"][label]["count"], 1);
        }
        drop(reg.time_tool_call("sidekick", &serde_json::json!({"background": false})));
        assert_eq!(
            reg.tool_latency_snapshot()["declared_wait"]["sidekick"]["count"],
            1
        );
        assert_eq!(
            reg.snapshot()["receivedTotal"],
            0,
            "timing never changes health registration"
        );
    }

    #[test]
    fn work_tool_labels_name_the_action_without_changing_other_tools() {
        for action in ["run", "prompt", "settle", "discard", "reject", "cancel"] {
            assert_eq!(
                tool_call_label("work", &serde_json::json!({"action": action})),
                format!("tool_call.work:{action}")
            );
        }
        assert_eq!(
            tool_call_label("ask", &serde_json::json!({"action": "prompt"})),
            "tool_call.ask"
        );
        assert_eq!(
            tool_call_label("work", &serde_json::json!({})),
            "tool_call.work"
        );
    }

    #[test]
    fn classifier_routes_every_declared_hold_and_keeps_short_requests_default() {
        use subc_client_rs::{RequestClass, RequestPool};
        let mut methods = std::collections::HashSet::new();
        for op in LONG_HELD_OPS {
            assert!(methods.insert(op.method), "duplicate {}", op.method);
            let body = if let Some(tool) = op.method.strip_prefix(TOOL_CALL_PREFIX) {
                serde_json::json!({"name": tool, "arguments": {"method": "work.show"}})
            } else {
                serde_json::json!({"method": op.method, "params": {"name": "unknown"}})
            };
            let class = classify_request(&serde_json::to_vec(&body).unwrap());
            assert_eq!(class.pool, RequestPool::LongHeld, "{}", op.method);
            assert_eq!(class.op, Some(op.method));
            assert_eq!(
                RequestLiveness::declared_duration_ms(op.method),
                Some((op.bound_ms)().saturating_add(REPLY_MARGIN_MS))
            );
        }
        for body in [
            br#"{"method":"role.lookup"}"#.as_slice(),
            br#"{"method":"work.show","params":{"name":"research"}}"#,
            br#"{"name":"record_learning","arguments":{"method":"wake.author"}}"#,
            br#"{"name":"research"}"#,
            br#"{"name":"resea\u0072ch"}"#,
            br#"{"name":"unknown"}"#,
            br#"{"method":"unknown"}"#,
            br#"{}"#,
            b"invalid JSON",
        ] {
            assert_eq!(classify_request(body), RequestClass::default_pool());
        }
        assert_eq!(
            classify_request(br#"{"name":"sideki\u0063k"}"#).pool,
            RequestPool::LongHeld
        );
        assert_eq!(
            classify_request(br#"{"method":"work.show","name":"sidekick"}"#).pool,
            RequestPool::LongHeld
        );
        assert_eq!(
            classify_request(br#"{"method":7,"name":"sidekick"}"#).pool,
            RequestPool::LongHeld
        );
        assert_eq!(
            classify_request(br#"{"method":"wake.author","name":7}"#).pool,
            RequestPool::LongHeld
        );
    }

    #[test]
    fn guard_clears_entry_and_counts_reply() {
        let reg = RequestLiveness::new();
        {
            let _g = reg.begin("session.model_changed", 3, 42);
            let snap = reg.snapshot();
            assert_eq!(snap["inFlight"], 1);
            assert_eq!(snap["receivedTotal"], 1);
            assert_eq!(snap["repliedTotal"], 0);
            assert_eq!(snap["oldestInFlight"]["method"], "session.model_changed");
        }
        let snap = reg.snapshot();
        assert_eq!(snap["inFlight"], 0);
        assert_eq!(snap["repliedTotal"], 1);
        assert_eq!(snap["receivedByMethod"]["session.model_changed"], 1);
    }

    #[test]
    fn overdue_warn_names_the_wedged_method_and_repeats() {
        let reg = RequestLiveness::new();
        let _g = reg.begin("peer.claim", 5, 7);
        // Fresh request: not overdue.
        assert_eq!(reg.warn_overdue(1000), 0);
        // Age it artificially by rewriting started_ms.
        {
            let mut map = reg.in_flight.lock().unwrap();
            for r in map.values_mut() {
                r.started_ms -= 10_000;
            }
        }
        // Re-warns on every pass while still in flight.
        assert_eq!(reg.warn_overdue(5_000), 1);
        assert_eq!(reg.warn_overdue(5_000), 1);
    }

    #[test]
    fn a_model_turn_op_is_not_overdue_by_age() {
        assert_eq!(
            RequestLiveness::stuck_allowance_ms("manager.status"),
            DEFAULT_STUCK_ALLOWANCE_MS
        );
        // A Broca worker's held ask waits up to the 110 s hold limit for the person;
        // its allowance must exceed that hold instead of reporting core degraded.
        assert_eq!(
            RequestLiveness::stuck_allowance_ms("tool_call.ask"),
            170_000
        );
        assert_eq!(
            RequestLiveness::stuck_allowance_ms("tool_call.knowhow"),
            DEFAULT_STUCK_ALLOWANCE_MS
        );

        let reg = RequestLiveness::new();
        let review = reg.begin("wake.author", 1, 1);
        let status = reg.begin("manager.status", 1, 2);
        let age = |reg: &Arc<RequestLiveness>, ms: i64| {
            let mut map = reg.in_flight.lock().unwrap();
            for r in map.values_mut() {
                r.started_ms -= ms;
            }
        };
        age(&reg, 60 * 60_000);

        let (method, overdue_ms) = reg.oldest_overdue().expect("the store read is overdue");
        assert_eq!(method, "manager.status");
        assert!(overdue_ms >= 60 * 60_000, "{overdue_ms}");
        drop(status);
        assert!(
            reg.oldest_overdue().is_none(),
            "elapsed time alone does not establish that the model is stuck"
        );
        drop(review);
    }

    /// If the unreplied WARN fired from 5 s for every op, a model-backed op working
    /// through its model turns would log "accepted but unreplied" and read as a wedge
    /// to whoever watches the log. An op that declares its duration is warned
    /// about only past it; an ordinary op still is at 5 s.
    #[test]
    fn a_declared_long_op_is_not_warned_about_until_past_its_duration() {
        let reg = RequestLiveness::new();
        let method = "tool_call.bash";
        let allowance = RequestLiveness::stuck_allowance_ms(method);
        let review = reg.begin(method, 1, 1);
        reg.backdate_all_for_test(80_000);
        assert_eq!(
            reg.warn_overdue(5_000),
            0,
            "an 80 s shell call is within its duration"
        );
        let snapshot = reg.snapshot();
        assert_eq!(snapshot["oldestInFlight"]["allowanceMs"], allowance);
        assert!(snapshot["oldestOverdue"].is_null());

        let store_op = reg.begin("work.settle", 1, 2);
        reg.backdate_all_for_test(6_000);
        assert_eq!(reg.warn_overdue(5_000), 1, "an ordinary op is named at 5 s");
        drop(store_op);

        // Past its declared duration the op is warned about and overdue.
        reg.backdate_all_for_test(allowance);
        assert_eq!(reg.warn_overdue(5_000), 1);
        assert_eq!(reg.snapshot()["oldestOverdue"]["method"], method);
        drop(review);
    }

    #[test]
    fn drop_on_panic_unwind_clears_entry() {
        let reg = RequestLiveness::new();
        let reg2 = Arc::clone(&reg);
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _g = reg2.begin("manager.launch", 1, 1);
            panic!("handler panicked");
        }));
        assert!(result.is_err());
        assert_eq!(reg.snapshot()["inFlight"], 0, "unwind cleared the entry");
    }

    /// Ages were wall-clock differences, so an NTP step forward aged every in-flight
    /// request at once and the gauge reported the module wedged for a clock change. A
    /// start recorded on the registry's own monotonic timeline cannot be moved by the
    /// wall clock.
    #[test]
    fn request_ages_are_measured_on_the_monotonic_clock() {
        let reg = RequestLiveness::new();
        let _g = reg.begin("work.settle", 1, 1);
        let started_ms = reg
            .in_flight
            .lock()
            .unwrap()
            .values()
            .next()
            .expect("the request is in flight")
            .started_ms;
        let since_registry_ms = reg.epoch.elapsed().as_millis() as i64;
        assert!(
            (0..=since_registry_ms).contains(&started_ms),
            "start {started_ms} ms is not on the registry's monotonic timeline (0..={since_registry_ms})"
        );
        assert!(reg.oldest_overdue().is_none());
    }

    /// Every tool that holds its reply open declares its handler's own bound, so
    /// health tolerates the hold and still names a call stuck past it. The tool
    /// route registers calls as `tool_call.<name>`, which the table reads.
    #[test]
    fn held_ops_declare_their_own_liveness_bounds() {
        assert_eq!(
            RequestLiveness::stuck_allowance_ms("persona.list_watch"),
            open_ended_bound_ms()
        );
        let ms = |duration: std::time::Duration| duration.as_millis() as i64;
        let tool = |name: &str| RequestLiveness::stuck_allowance_ms(&format!("tool_call.{name}"));
        assert_eq!(
            tool("sidekick"),
            ms(crate::sidekick::FOREGROUND_WAIT) + REPLY_MARGIN_MS
        );
        assert_eq!(
            tool(crate::web_search_relay::WEB_SEARCH_TOOL_NAME),
            ms(crate::web_search_relay::WEB_SEARCH_DEADLINE) + REPLY_MARGIN_MS
        );
        assert_eq!(
            tool("bash"),
            crate::module_bash::MAX_TIMEOUT_MS as i64 + REPLY_MARGIN_MS
        );
        // A runner head's `work wait`, `room_wait` and `meeting_wait` hold for one
        // wait window; other work actions keep the flat threshold.
        let work_wait = crate::runner_head_tools::WORK_WAIT_MAX_MS as i64 + REPLY_MARGIN_MS;
        assert_eq!(
            RequestLiveness::stuck_allowance_ms(&tool_call_label(
                "work",
                &serde_json::json!({"action": "wait"})
            )),
            work_wait
        );
        assert_eq!(
            RequestLiveness::stuck_allowance_ms(&tool_call_label(
                "work",
                &serde_json::json!({"action": "settle"})
            )),
            DEFAULT_STUCK_ALLOWANCE_MS
        );
        let room_wait = crate::runner_head_tools::ROOM_WAIT_MAX_MS as i64 + REPLY_MARGIN_MS;
        assert_eq!(tool("room_wait"), room_wait);
        assert_eq!(tool("meeting_wait"), room_wait);
        // A tool name is only read after the prefix: a management op spelled like a
        // tool keeps the flat threshold.
        assert_eq!(
            RequestLiveness::stuck_allowance_ms("sidekick"),
            DEFAULT_STUCK_ALLOWANCE_MS
        );
    }

    /// The method string comes from the client before dispatch validates it, so a
    /// caller sending ever-new names grew the per-method counters without limit.
    #[test]
    fn received_counters_stay_bounded_under_unvalidated_method_names() {
        let reg = RequestLiveness::new();
        let overflow = 500;
        for i in 0..MAX_COUNTED_METHODS + overflow {
            drop(reg.begin(&format!("junk.{i}"), 1, 1));
        }
        drop(reg.begin(&"x".repeat(MAX_COUNTED_METHOD_BYTES + 1), 1, 1));
        // A method already counted keeps its own counter once the cap is reached.
        drop(reg.begin("junk.0", 1, 1));

        let snapshot = reg.snapshot();
        let by_method = snapshot["receivedByMethod"]
            .as_object()
            .expect("per-method counters");
        assert_eq!(by_method.len(), MAX_COUNTED_METHODS + 1);
        assert_eq!(by_method[OTHER_METHODS_KEY], overflow as u64 + 1);
        assert_eq!(by_method["junk.0"], 2);
        assert_eq!(
            snapshot["receivedTotal"],
            (MAX_COUNTED_METHODS + overflow + 2) as u64
        );
    }
}
