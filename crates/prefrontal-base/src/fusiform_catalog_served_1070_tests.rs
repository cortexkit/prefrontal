//! Fusiform commit `62368b98` (protocol 0.107.0) serves peak-hour prices
//! (`test-vectors/fusiform-served-1070-v1/cases.json`). A row whose provider
//! bills some hours at another rate carries `rate.<role>.window.peak` beside
//! each plain `rate.<role>`, and `catalog.get` and `catalog.history` replies
//! carry a top-level `time_windows` list saying when each window is in force.
//! The plain rate is the rate outside the window.
//!
//! The decoders stay lenient: every case decodes to the same rows as the same
//! reply without `time_windows`. Campaign spend prices calls from these rows,
//! so a call admitted inside a window must use the window's rate, never the
//! plain one.

use super::*;
use sha2::{Digest, Sha256};
use std::sync::Mutex;

const FIXTURE: &str = include_str!("../../../test-vectors/fusiform-served-1070-v1/cases.json");
const SUMS: &str = include_str!("../../../test-vectors/fusiform-served-1070-v1/SHA256SUMS");
const README: &str = include_str!("../../../test-vectors/fusiform-served-1070-v1/README.md");
/// SHA-256 of Fusiform's full served golden at `62368b98`; the vendored cases
/// are byte-for-byte slices of it.
const GOLDEN_SHA256: &str = "ec73d1e922520f4570c2495880a30218aff108b43b209df4b0adbf806c4bfcbc";

const BEFORE_SCHEDULE: &str = "catalog.get — time windows: DeepSeek before its first schedule";
const EVERY_DAY: &str =
    "catalog.get — time windows: DeepSeek on Saturday 2026-09-05 02:00Z, every-day schedule";
const WEEKDAYS: &str =
    "catalog.get — time windows: DeepSeek on Saturday 2026-09-12 02:00Z, weekday schedule";
const BOTH_SCHEDULES: &str = "catalog.get — time windows: DeepSeek peak rates and both schedules";
const OLLAMA: &str = "catalog.get — time windows: Ollama Cloud scoped to its DeepSeek rows";
const HISTORY: &str =
    "catalog.history — time windows: DeepSeek peak input rate from its first schedule";
const STATUS: &str = "catalog.status";

const DEEPSEEK: &str = "deepseek/deepseek-flash";
const ROLES: [&str; 5] = ["input", "cache_read", "cache_write", "output", "reasoning"];

struct Pages(Mutex<Vec<Vec<u8>>>);

impl Pages {
    fn one(response: &Value) -> Self {
        Self(Mutex::new(vec![wire(response)]))
    }
}

impl RoutingLink for Pages {
    fn fusiform_call(&self, _body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        let reply = self.0.lock().unwrap().remove(0);
        Box::pin(async move { Ok(reply) })
    }

    fn call(&self, _body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, RoutingCallError>> {
        Box::pin(async {
            Err(RoutingCallError::Transport(
                "compat test serves no routing calls".into(),
            ))
        })
    }

    fn catalog_list(&self) -> BoxFuture<'_, Result<RouteModuleCatalog, RoutingCallError>> {
        Box::pin(async {
            Err(RoutingCallError::Transport(
                "compat test serves no module catalog".into(),
            ))
        })
    }
}

fn wire(response: &Value) -> Vec<u8> {
    serde_json::to_vec(&json!({ "result": response })).unwrap()
}

fn cases() -> Value {
    serde_json::from_str(FIXTURE).unwrap()
}

async fn decode(name: &str, response: &Value) -> Snapshot {
    get(&Pages::one(response))
        .await
        .unwrap_or_else(|error| panic!("{name} rejected: {error:?}"))
}

/// The case decoded for pricing. The golden reads only `rate.` facts, so its
/// rows lack the `existence` fact that prefrontal's own unfiltered read
/// carries and that [`Snapshot::entry`] requires; it is added as `present`.
async fn served(name: &str) -> (Snapshot, Value) {
    let mut response = cases()[name]["response"].clone();
    assert!(response.is_object(), "{name} has no response");
    for row in response["models"].as_object_mut().unwrap().values_mut() {
        assert!(row.get("existence").is_none(), "{name}");
        row["existence"] = json!("present");
    }
    (decode(name, &response).await, response)
}

/// The rate the row serves under the fact key `fact`, ignoring time windows.
fn served_rate(snapshot: &Snapshot, key: &str, fact: &str) -> Option<f64> {
    rate(&snapshot.entry(key).unwrap(), fact)
}

#[test]
fn served_1070_vectors_are_pinned() {
    let digest = Sha256::digest(FIXTURE.as_bytes());
    let hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    assert!(
        SUMS.lines()
            .any(|line| line == format!("{hex}  cases.json")),
        "cases.json hashes to {hex}, which SHA256SUMS does not list"
    );
    assert!(
        README.contains(GOLDEN_SHA256),
        "README must name the golden"
    );
    let cases = cases();
    let names: Vec<&String> = cases.as_object().unwrap().keys().collect();
    assert_eq!(
        names,
        [
            BEFORE_SCHEDULE,
            EVERY_DAY,
            WEEKDAYS,
            BOTH_SCHEDULES,
            OLLAMA,
            HISTORY,
            STATUS
        ]
    );
}

/// Every `catalog.get` case decodes through [`get`]: rows unchanged, the
/// window list kept beside them, and every older read the same as for the
/// reply without `time_windows`.
#[tokio::test]
async fn served_1070_catalog_get_pages_decode_with_time_windows() {
    let cases = cases();
    let mut checked = 0;
    for (name, case) in cases.as_object().unwrap() {
        if !name.starts_with("catalog.get") {
            continue;
        }
        let response = &case["response"];
        let snapshot = decode(name, response).await;
        let mut plain_response = response.clone();
        plain_response
            .as_object_mut()
            .unwrap()
            .remove("time_windows");
        let plain = decode(name, &plain_response).await;
        assert_eq!(
            snapshot.catalog_version,
            response["catalog_version"].as_i64().unwrap(),
            "{name}"
        );
        assert_eq!(
            snapshot.resolved_at_ms,
            response["resolved_at_ms"].as_i64().unwrap(),
            "{name}"
        );
        let golden_rows: BTreeMap<String, Row> =
            serde_json::from_value(response["models"].clone()).unwrap();
        assert_eq!(snapshot.models, golden_rows, "{name}");
        assert_eq!(snapshot.models, plain.models, "{name}");
        let golden_windows = response
            .get("time_windows")
            .map(|windows| windows.as_array().unwrap().clone())
            .unwrap_or_default();
        assert_eq!(snapshot.time_windows, golden_windows, "{name}");
        assert!(plain.time_windows.is_empty(), "{name}");
        for key in golden_rows.keys() {
            assert_eq!(snapshot.fact(key), plain.fact(key), "{name} {key}");
            assert_eq!(
                vision(&snapshot.models[key].read()),
                vision(&plain.models[key].read()),
                "{name} {key}"
            );
            assert_eq!(snapshot.variants(key), plain.variants(key), "{name} {key}");
        }
        checked += 1;
    }
    assert_eq!(checked, 5);
}

/// The rates spend uses at the instant each DeepSeek case was read at. Before
/// this reader consulted `time_windows`, spend priced every role with the plain
/// `rate.<role>`, so the every-day case would read 0.15, not 0.30, for input.
#[tokio::test]
async fn served_1070_deepseek_cases_price_at_their_own_instant() {
    let (before, response) = served(BEFORE_SCHEDULE).await;
    let at = response["resolved_at_ms"].as_i64().unwrap();
    assert!(before.time_windows.is_empty());
    assert_eq!(before.rate_window(DEEPSEEK, at), RateWindow::Base);
    assert_eq!(before.rate_at(DEEPSEEK, "input", at), Some(0.15));

    // Saturday 02:00Z under the every-day schedule is a peak hour.
    let (every_day, response) = served(EVERY_DAY).await;
    let at = response["resolved_at_ms"].as_i64().unwrap();
    assert_eq!(
        every_day.rate_window(DEEPSEEK, at),
        RateWindow::Named("peak".into())
    );
    assert_eq!(every_day.rate_at(DEEPSEEK, "input", at), Some(0.3));
    for role in ROLES {
        assert_eq!(
            every_day.rate_at(DEEPSEEK, role, at),
            served_rate(&every_day, DEEPSEEK, &format!("rate.{role}.window.peak")),
            "{role}"
        );
    }
    assert_ne!(
        every_day.rate_at(DEEPSEEK, "input", at),
        served_rate(&every_day, DEEPSEEK, "rate.input")
    );
    // No cache-write rate is served for DeepSeek at all, in or out of the window.
    assert_eq!(every_day.rate_at(DEEPSEEK, "cache_write", at), None);

    // Saturday 02:00Z under the Monday-to-Friday schedule is off-peak.
    let (weekdays, response) = served(WEEKDAYS).await;
    let at = response["resolved_at_ms"].as_i64().unwrap();
    assert_eq!(weekdays.rate_window(DEEPSEEK, at), RateWindow::Base);
    for role in ROLES {
        assert_eq!(
            weekdays.rate_at(DEEPSEEK, role, at),
            served_rate(&weekdays, DEEPSEEK, &format!("rate.{role}")),
            "{role}"
        );
    }
}

/// Both served DeepSeek schedules, read at instants around their spans, their
/// hand-over, and a holiday exception.
#[tokio::test]
async fn served_1070_deepseek_schedules_switch_at_their_bounds() {
    let (snapshot, _) = served(BOTH_SCHEDULES).await;
    assert_eq!(snapshot.time_windows.len(), 2);
    let peak = RateWindow::Named("peak".into());
    for (label, at_ms, expected) in [
        (
            "first schedule, Saturday 2026-09-05 02:00Z",
            1_788_573_600_000,
            &peak,
        ),
        (
            "first schedule, Thursday 2026-09-10 03:59Z",
            1_789_012_740_000,
            &peak,
        ),
        // 04:00Z ends both the first schedule and the morning span.
        (
            "hand-over, Thursday 2026-09-10 04:00Z",
            1_789_012_800_000,
            &RateWindow::Base,
        ),
        (
            "second schedule, Friday 2026-09-11 02:00Z",
            1_789_092_000_000,
            &peak,
        ),
        (
            "between spans, Friday 2026-09-11 05:00Z",
            1_789_102_800_000,
            &RateWindow::Base,
        ),
        (
            "second schedule, Saturday 2026-09-12 02:00Z",
            1_789_178_400_000,
            &RateWindow::Base,
        ),
        (
            "Mid-Autumn holiday, Friday 2026-09-25 02:00Z",
            1_790_301_600_000,
            &RateWindow::Base,
        ),
        (
            "after the holiday, Monday 2026-09-28 02:00Z",
            1_790_560_800_000,
            &peak,
        ),
    ] {
        assert_eq!(&snapshot.rate_window(DEEPSEEK, at_ms), expected, "{label}");
    }
}

/// Ollama Cloud's window names its DeepSeek models; its other rows keep the
/// plain rates even inside the window's hours.
#[tokio::test]
async fn served_1070_ollama_window_covers_only_its_named_models() {
    let (snapshot, _) = served(OLLAMA).await;
    let flash = "ollama-cloud/deepseek-v4.1-flash";
    let kimi = "ollama-cloud/kimi-k3";
    let monday_noon = 1_790_596_800_000;
    assert_eq!(
        snapshot.rate_window(flash, monday_noon),
        RateWindow::Named("peak".into())
    );
    assert_eq!(
        snapshot.rate_at(flash, "input", monday_noon),
        served_rate(&snapshot, flash, "rate.input.window.peak")
    );
    assert_eq!(snapshot.rate_window(kimi, monday_noon), RateWindow::Base);
    assert_eq!(
        snapshot.rate_at(kimi, "input", monday_noon),
        served_rate(&snapshot, kimi, "rate.input")
    );
    // The window ends at 18:00Z and skips weekends.
    assert_eq!(
        snapshot.rate_window(flash, 1_790_618_400_000),
        RateWindow::Base
    );
    assert_eq!(
        snapshot.rate_window(flash, 1_790_424_000_000),
        RateWindow::Base
    );
}

/// Prefrontal has no `catalog.history` reader. The reply, with its new
/// `time_window` source and `time_windows` list, still passes the shared
/// envelope check that every Fusiform reply goes through.
#[test]
fn served_1070_catalog_history_passes_the_envelope_check() {
    let cases = cases();
    let response = &cases[HISTORY]["response"];
    let decoded =
        payload(&wire(response)).unwrap_or_else(|error| panic!("{HISTORY} rejected: {error:?}"));
    assert_eq!(&decoded, response);
    assert!(decoded["time_windows"].is_array());
    assert!(decoded["served"]
        .as_array()
        .unwrap()
        .iter()
        .any(|era| era["source"] == "time_window"));
}

/// `catalog.status` lists the new fact family; its readers apply only the
/// envelope check and the `catalog_version` read.
#[test]
fn served_1070_catalog_status_still_reads_its_version() {
    let cases = cases();
    let response = &cases[STATUS]["response"];
    let status =
        payload(&wire(response)).unwrap_or_else(|error| panic!("{STATUS} rejected: {error:?}"));
    assert_eq!(status["catalog_version"].as_i64(), Some(0));
    assert!(status["served_facts"]
        .as_array()
        .unwrap()
        .iter()
        .any(|fact| fact == "rate.<role>.window.<name>"));
}

/// Pages repeat the window list; the snapshot keeps one copy of each window.
#[tokio::test]
async fn served_1070_time_windows_repeated_on_every_page_are_kept_once() {
    let response = cases()[OLLAMA]["response"].clone();
    let mut first = response.clone();
    let mut second = response.clone();
    let rows = response["models"].as_object().unwrap();
    let (one, two) = (
        rows.keys().next().unwrap().clone(),
        rows.keys().nth(1).unwrap().clone(),
    );
    // Each page serves one of the two rows and the same window list.
    first["models"].as_object_mut().unwrap().remove(&two);
    first["next_page_token"] = json!("next");
    second["models"].as_object_mut().unwrap().remove(&one);
    let link = Pages(Mutex::new(vec![wire(&first), wire(&second)]));
    let snapshot = get(&link).await.unwrap();
    assert_eq!(snapshot.models.len(), 2);
    assert_eq!(
        snapshot.time_windows,
        response["time_windows"].as_array().unwrap().clone()
    );
}

fn synthetic(windows: Value, row: Value) -> Snapshot {
    serde_json::from_value(json!({
        "catalog_version": 1,
        "resolved_at_ms": 0,
        "models": { "p/m": row, "p/other": row },
        "time_windows": windows,
    }))
    .unwrap()
}

fn priced(units: i64) -> Value {
    json!({"currency": "USD", "exponent": 6, "state": "priced", "units": units})
}

fn peak_row() -> Value {
    json!({
        "existence": "present",
        "rate.input": priced(1_000_000),
        "rate.input.window.peak": priced(2_000_000),
        "rate.output": priced(4_000_000),
    })
}

/// A Monday-to-Friday 01:00-04:00 UTC window from 2026-09-07 00:00Z (a
/// Monday) until 2026-09-21 00:00Z, closed on Monday 2026-09-14.
fn weekday_window() -> Value {
    json!({
        "provider": "p",
        "window": "peak",
        "multiplier": {"numerator": 2, "denominator": 1},
        "timezone": "UTC",
        "spans": [{"weekdays": [1, 2, 3, 4, 5], "start_minute": 60, "end_minute": 240}],
        "exceptions": [{"from_ms": 1_789_344_000_000_i64, "until_ms": 1_789_430_400_000_i64, "note": "closed"}],
        "established_at_ms": 1_788_739_200_000_i64,
        "until_ms": 1_789_948_800_000_i64,
        "review_by_ms": 1_800_000_000_000_i64,
        "source_ref": "test",
        "quote": "test",
    })
}

const HOUR_MS: i64 = 3_600_000;
/// Monday 2026-09-07 00:00Z, the synthetic window's first instant.
const MONDAY: i64 = 1_788_739_200_000;

#[test]
fn time_windows_follow_spans_exceptions_and_lifetime() {
    let snapshot = synthetic(json!([weekday_window()]), peak_row());
    let peak = RateWindow::Named("peak".into());
    for (label, at_ms, expected) in [
        (
            "before established_at_ms, in span hours",
            MONDAY - 7 * 24 * HOUR_MS + 2 * HOUR_MS,
            &RateWindow::Base,
        ),
        ("span start is inside", MONDAY + HOUR_MS, &peak),
        (
            "span end is outside",
            MONDAY + 4 * HOUR_MS,
            &RateWindow::Base,
        ),
        ("Tuesday inside the span", MONDAY + 26 * HOUR_MS, &peak),
        (
            "Saturday is not a listed weekday",
            MONDAY + (5 * 24 + 2) * HOUR_MS,
            &RateWindow::Base,
        ),
        (
            "exception day",
            MONDAY + (7 * 24 + 2) * HOUR_MS,
            &RateWindow::Base,
        ),
        (
            "day after the exception",
            MONDAY + (8 * 24 + 2) * HOUR_MS,
            &peak,
        ),
        (
            "until_ms is outside",
            MONDAY + (14 * 24 + 2) * HOUR_MS,
            &RateWindow::Base,
        ),
    ] {
        assert_eq!(&snapshot.rate_window("p/m", at_ms), expected, "{label}");
    }
    let inside = MONDAY + 2 * HOUR_MS;
    assert_eq!(snapshot.rate_at("p/m", "input", inside), Some(2.0));
    // The row serves no peak output rate, so output inside the window has no
    // known price rather than the plain 4.0.
    assert_eq!(snapshot.rate_at("p/m", "output", inside), None);
    let outside = MONDAY + 5 * HOUR_MS;
    assert_eq!(snapshot.rate_at("p/m", "input", outside), Some(1.0));
    assert_eq!(snapshot.rate_at("p/m", "output", outside), Some(4.0));
    // Another provider's row is outside the window.
    let mut other = weekday_window();
    other["provider"] = json!("q");
    let snapshot = synthetic(json!([other]), peak_row());
    assert_eq!(snapshot.rate_window("p/m", inside), RateWindow::Base);
}

#[test]
fn time_windows_scoped_to_models_skip_other_rows() {
    let mut window = weekday_window();
    window["models"] = json!(["m"]);
    let snapshot = synthetic(json!([window]), peak_row());
    let inside = MONDAY + 2 * HOUR_MS;
    assert_eq!(
        snapshot.rate_window("p/m", inside),
        RateWindow::Named("peak".into())
    );
    assert_eq!(snapshot.rate_window("p/other", inside), RateWindow::Base);
    assert_eq!(snapshot.rate_at("p/other", "input", inside), Some(1.0));
}

/// A window this reader cannot interpret, or two differently named windows at
/// once, leave the covered rows without a price instead of the plain rate.
#[test]
fn unreadable_or_overlapping_time_windows_leave_rates_unknown() {
    let inside = MONDAY + 2 * HOUR_MS;
    let mut local_time = weekday_window();
    local_time["timezone"] = json!("Asia/Shanghai");
    let mut wraps_midnight = weekday_window();
    wraps_midnight["spans"] = json!([{"weekdays": [1], "start_minute": 1380, "end_minute": 60}]);
    let mut no_spans = weekday_window();
    no_spans.as_object_mut().unwrap().remove("spans");
    let mut other_name = weekday_window();
    other_name["window"] = json!("night");
    for (label, windows) in [
        ("non-UTC timezone", json!([local_time])),
        ("span past midnight", json!([wraps_midnight])),
        ("missing spans", json!([no_spans])),
        ("not a window", json!(["peak"])),
        ("two names at once", json!([weekday_window(), other_name])),
    ] {
        let snapshot = synthetic(windows, peak_row());
        assert_eq!(
            snapshot.rate_window("p/m", inside),
            RateWindow::Unknown,
            "{label}"
        );
        assert_eq!(snapshot.rate_at("p/m", "input", inside), None, "{label}");
    }
    // An unreadable window of another provider does not touch this row.
    let mut foreign = weekday_window();
    foreign["provider"] = json!("q");
    foreign["timezone"] = json!("Asia/Shanghai");
    let snapshot = synthetic(json!([foreign]), peak_row());
    assert_eq!(snapshot.rate_at("p/m", "input", inside), Some(1.0));
}
