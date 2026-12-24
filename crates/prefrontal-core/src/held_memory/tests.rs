use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::{json, Value};

use super::*;

fn bytes(value: &impl HeldBytes) -> usize {
    value.held_bytes(&mut Meter::default())
}

fn row(rows: &[HeldRow], name: &str) -> HeldRow {
    rows.iter()
        .find(|row| row.name == name)
        .unwrap_or_else(|| panic!("no row {name} in {rows:?}"))
        .clone()
}

#[test]
fn a_filled_map_reports_its_entries_and_at_least_its_text() {
    let map: Mutex<HashMap<String, Value>> = Mutex::default();
    for index in 0..100 {
        map.lock().unwrap().insert(
            format!("session-{index}"),
            json!({"text": "x".repeat(1000)}),
        );
    }
    let mut report = HeldReport::default();
    report.collection("test.map", &map);
    let row = row(&report.into_rows(), "test.map");
    assert_eq!(row.entries, 100);
    // The text, one tree node per object and the table, but no more than that.
    assert!((160_000..250_000).contains(&row.bytes), "{row:?}");
    assert!(!row.busy);
}

#[test]
fn a_lock_that_stays_taken_is_a_busy_row_after_a_bounded_wait() {
    let taken = Mutex::new(vec![1_u8]);
    let _guard = taken.lock().unwrap();
    let asynchronous = tokio::sync::Mutex::new(vec![1_u8]);
    let _held = asynchronous.try_lock().unwrap();
    let mut report = HeldReport::default();
    let started = Instant::now();
    report.collection("test.taken", &taken);
    report.collection("test.asynchronous", &asynchronous);
    assert!(started.elapsed() >= 2 * LOCK_WAIT);
    assert!(started.elapsed() < Duration::from_secs(5));
    let rows = report.into_rows();
    for name in ["test.taken", "test.asynchronous"] {
        let row = row(&rows, name);
        assert!(row.busy, "{row:?}");
        assert_eq!((row.entries, row.bytes), (0, 0));
    }
}

#[test]
fn a_poisoned_lock_is_still_readable() {
    let lock = Arc::new(Mutex::new(vec![1_u64, 2]));
    let poisoner = Arc::clone(&lock);
    let _ = std::thread::spawn(move || {
        let _guard = poisoner.lock().unwrap();
        panic!("poison the lock");
    })
    .join();
    let mut report = HeldReport::default();
    report.collection("test.poisoned", &lock);
    let row = row(&report.into_rows(), "test.poisoned");
    assert_eq!((row.entries, row.busy), (2, false));
}

#[test]
fn a_shared_value_is_charged_to_its_first_owner_only() {
    let plan = Arc::new("p".repeat(10_000));
    let mut report = HeldReport::default();
    report.plain("test.first", &vec![Arc::clone(&plan)]);
    report.plain("test.second", &vec![Arc::clone(&plan), plan]);
    let rows = report.into_rows();
    assert!(row(&rows, "test.first").bytes > 10_000);
    let second = row(&rows, "test.second");
    assert_eq!(second.entries, 2);
    assert!(second.bytes < 100, "{second:?}");
}

#[test]
fn a_shared_list_is_charged_once_with_its_items() {
    let list: Arc<[String]> = vec!["p".repeat(5_000), "q".repeat(5_000)].into();
    let mut report = HeldReport::default();
    report.plain("test.lists", &vec![Arc::clone(&list), list]);
    let bytes = row(&report.into_rows(), "test.lists").bytes;
    assert!((10_000..12_000).contains(&bytes), "{bytes}");
}

#[test]
fn rows_are_largest_first_and_the_same_name_is_one_row() {
    let mut report = HeldReport::default();
    report.push("test.small", Some((1, 10)));
    report.push("test.queue", Some((2, 100)));
    report.push("test.queue", Some((3, 200)));
    report.push("test.queue", None);
    let rows = report.into_rows();
    assert_eq!(
        rows.iter().map(|row| row.name).collect::<Vec<_>>(),
        ["test.queue", "test.small"]
    );
    assert_eq!(
        (rows[0].entries, rows[0].bytes, rows[0].busy),
        (5, 300, true)
    );
}

#[test]
fn a_static_appears_once_it_was_used() {
    static ONCE: OnceLock<Mutex<Vec<String>>> = OnceLock::new();
    static LAZY: LazyLock<Mutex<Vec<String>>> = LazyLock::new(|| lazy("test.lazy_static", &LAZY));
    let before = HeldReport::of_process().into_rows();
    assert!(before
        .iter()
        .all(|row| !["test.once_static", "test.lazy_static"].contains(&row.name)));

    once("test.once_static", &ONCE)
        .lock()
        .unwrap()
        .push("a".repeat(500));
    once("test.once_static", &ONCE)
        .lock()
        .unwrap()
        .push("b".repeat(500));
    LAZY.lock().unwrap().push("c".repeat(500));

    let rows = HeldReport::of_process().into_rows();
    let once_row = row(&rows, "test.once_static");
    assert_eq!(once_row.entries, 2);
    assert!(once_row.bytes >= 1000);
    let lazy_row = row(&rows, "test.lazy_static");
    assert_eq!(lazy_row.entries, 1);
    assert!(lazy_row.bytes >= 500);
}

#[test]
fn nested_locks_are_read_after_the_outer_one_is_free() {
    type Inner = Arc<Mutex<Vec<u8>>>;
    let outer: Mutex<HashMap<u8, Inner>> = Mutex::default();
    outer
        .lock()
        .unwrap()
        .insert(1, Arc::new(Mutex::new(vec![0; 4096])));
    let mut report = HeldReport::default();
    report.nested(
        "test.nested",
        &outer,
        |map, _| (0, map.values().cloned().collect::<Vec<Inner>>()),
        |inner, meter| {
            assert!(outer.try_lock().is_ok(), "the outer lock is still held");
            inner
                .try_hold(LOCK_WAIT, |bytes| bytes.held_bytes(meter))
                .unwrap_or(0)
        },
    );
    let row = row(&report.into_rows(), "test.nested");
    assert_eq!(row.entries, 1);
    assert!(row.bytes >= 4096);
}

/// The serialized estimate stands in for field-by-field counting, so both have
/// to land near each other for the same content.
#[test]
fn the_serialized_estimate_is_close_to_the_counted_one() {
    #[derive(Serialize)]
    struct Reply {
        id: String,
        parts: Vec<Part>,
        body: Value,
    }
    #[derive(Serialize)]
    struct Part {
        text: String,
        at: i64,
    }
    crate::held_bytes!(Reply { id, parts, body });
    crate::held_bytes!(Part { text });

    let reply = Reply {
        id: "reply".into(),
        parts: (0..50)
            .map(|index| Part {
                text: "t".repeat(100 + index),
                at: index as i64,
            })
            .collect(),
        body: json!({"tools": (0..40).map(|index| json!({
            "name": format!("tool-{index}"),
            "schema": {"type": "object", "properties": {"path": {"type": "string"}}},
        })).collect::<Vec<_>>()}),
    };
    let counted = bytes(&reply);
    let serialized = serialized_bytes(&reply);
    let ratio = serialized as f64 / counted as f64;
    assert!((0.8..1.2).contains(&ratio), "{serialized} of {counted}");
}

#[test]
fn a_tracked_object_is_listed_for_as_long_as_it_lives() {
    struct Connection(Mutex<Vec<String>>);
    impl HoldsMemory for Connection {
        fn held_memory(&self, report: &mut HeldReport) {
            report.collection("test.connections", &self.0);
        }
    }
    let connections: Vec<_> = (0..2)
        .map(|_| Arc::new(Connection(Mutex::new(vec!["x".repeat(100)]))))
        .collect();
    connections.iter().for_each(track);
    let rows = HeldReport::of_process().into_rows();
    assert_eq!(row(&rows, "test.connections").entries, 2);
    drop(connections);
    let rows = HeldReport::of_process().into_rows();
    assert!(rows.iter().all(|row| row.name != "test.connections"));
}
