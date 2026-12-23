//! Attribution recorded by runner-head observation saves.

use super::*;
use crate::{dev_descriptor, open_migrated_for_tests};
use serde_json::json;
use std::os::raw::{c_int, c_uint, c_void};
use std::sync::atomic::{AtomicU64, Ordering};

fn fresh_store() -> AlfonsoCoreStore {
    let scratch = crate::ScratchDir::new("runner-head-observation-attribution");
    open_migrated_for_tests(&dev_descriptor(
        "runner-head-observation-attribution",
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch)
}

/// An adopted binding on the Thalamus runner, or on Broca, which is the
/// runner whose head runs are attributed.
fn adopted(store: &AlfonsoCoreStore, broca: bool, plan_identity: &str) -> RunnerHeadBinding {
    let mut binding = RunnerHeadBinding {
        agent_id: "agent_head".into(),
        runner_module: "thalamus-harness".into(),
        harness: "opencode".into(),
        native_session: "ses_native".into(),
        project_root: "/work/project".into(),
        model: json!({"provider": "anthropic", "model": "claude"}),
        plan: json!({"identity": plan_identity}),
        plan_identity: plan_identity.into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    if broca {
        binding.runner_module = "broca".into();
        binding.harness = "broca".into();
        binding.native_session = "alfonso:head:agent_head".into();
    }
    if store
        .runner_head_binding(&binding.agent_id)
        .unwrap()
        .is_none()
    {
        store
            .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
            .unwrap();
    }
    store.record_runner_head_plan(&binding, 1).unwrap();
    assert!(store
        .mark_runner_head_host_started(&binding.agent_id, plan_identity, 2)
        .unwrap());
    assert!(store
        .mark_runner_head_adopted(&binding.agent_id, plan_identity, 3)
        .unwrap());
    store
        .runner_head_binding(&binding.agent_id)
        .unwrap()
        .unwrap()
}

/// A long-lived head mid-turn: its current run, latest start, last finish and
/// the eight earlier finishes it keeps.
fn eleven_runs() -> RunnerHeadObservation {
    RunnerHeadObservation {
        cursor: Some(json!({"offset": 0})),
        busy: Some(true),
        current_run: Some("run-11".into()),
        latest_started_run: Some("run-11".into()),
        last_finished_run: Some("run-10".into()),
        recent_finished_runs: (2..10).map(|run| format!("run-{run}")).collect(),
        observed_at_ms: Some(10),
        primary_registered: true,
        ..Default::default()
    }
}

fn facts(store: &AlfonsoCoreStore) -> i64 {
    store
        .with_read(|c| c.query_row("SELECT count(*) FROM attribution_fact", [], |r| r.get(0)))
        .unwrap()
}

unsafe extern "C" fn count_statement(
    _event: c_uint,
    context: *mut c_void,
    _statement: *mut c_void,
    _sql: *mut c_void,
) -> c_int {
    unsafe { &*context.cast::<AtomicU64>() }.fetch_add(1, Ordering::Relaxed);
    0
}

/// Statements the writer connection runs during `work`. Installing this trace
/// replaces the store's own writer trace, which only counts written pages for
/// diagnostics, so later writes in the same test go uncounted there.
fn writer_statements(store: &AlfonsoCoreStore, work: impl FnOnce()) -> u64 {
    let counter = AtomicU64::new(0);
    let trace = |callback: Option<
        unsafe extern "C" fn(c_uint, *mut c_void, *mut c_void, *mut c_void) -> c_int,
    >| {
        store
            .with_conn(|conn| {
                let rc = unsafe {
                    rusqlite::ffi::sqlite3_trace_v2(
                        conn.handle(),
                        if callback.is_some() {
                            rusqlite::ffi::SQLITE_TRACE_STMT as c_uint
                        } else {
                            0
                        },
                        callback,
                        (&counter as *const AtomicU64).cast_mut().cast(),
                    )
                };
                assert_eq!(rc, rusqlite::ffi::SQLITE_OK);
                Ok(())
            })
            .unwrap();
    };
    trace(Some(count_statement));
    counter.store(0, Ordering::Relaxed);
    work();
    let statements = counter.load(Ordering::Relaxed);
    trace(None);
    statements
}

/// 1,000 saves that only move the cursor, as a streaming head makes.
fn cursor_only_saves(store: &AlfonsoCoreStore, binding: &RunnerHeadBinding) -> u64 {
    let mut reading = eleven_runs();
    assert!(store
        .record_runner_head_observation(binding, &reading)
        .unwrap());
    writer_statements(store, || {
        for offset in 1..=1_000 {
            reading.cursor = Some(json!({"offset": offset}));
            assert!(store
                .record_runner_head_observation(binding, &reading)
                .unwrap());
        }
    })
}

#[test]
fn cursor_only_saves_of_a_broca_head_record_no_attribution_again() {
    let thalamus = fresh_store();
    let thalamus_binding = adopted(&thalamus, false, "plan");
    let thalamus_statements = cursor_only_saves(&thalamus, &thalamus_binding);

    let broca = fresh_store();
    let broca_binding = adopted(&broca, true, "plan");
    let before = facts(&broca);
    assert!(broca
        .record_runner_head_observation(&broca_binding, &eleven_runs())
        .unwrap());
    let attributed = facts(&broca);
    assert_eq!(
        attributed - before,
        10,
        "the first save attributes each named run"
    );
    let broca_statements = writer_statements(&broca, || {
        let mut reading = eleven_runs();
        for offset in 1..=1_000 {
            reading.cursor = Some(json!({"offset": offset}));
            assert!(broca
                .record_runner_head_observation(&broca_binding, &reading)
                .unwrap());
        }
    });
    assert_eq!(
        broca_statements, thalamus_statements,
        "a cursor-only save of an attributed head runs no attribution statement"
    );
    assert_eq!(facts(&broca), attributed, "cursor-only saves add no fact");

    // A run boundary still attributes the new run in the same save.
    let mut reading = eleven_runs();
    reading.current_run = Some("run-12".into());
    reading.latest_started_run = Some("run-12".into());
    assert!(broca
        .record_runner_head_observation(&broca_binding, &reading)
        .unwrap());
    assert_eq!(facts(&broca), attributed + 1);
}

#[test]
fn a_new_binding_offers_every_named_run_once() {
    let store = fresh_store();
    let first = adopted(&store, true, "plan-a");
    let mut reading = eleven_runs();
    assert!(store
        .record_runner_head_observation(&first, &reading)
        .unwrap());
    let attributed = facts(&store);

    // A run the observation carried over from an earlier runner, never attributed.
    let mut carried = reading.clone();
    carried.recent_finished_runs.push("run-carried".into());
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE runner_head_observation SET observation_json=?2 WHERE agent_id=?1",
                params![first.agent_id, serde_json::to_string(&carried).unwrap()],
            )
        })
        .unwrap();
    reading = carried;

    // Under the same binding, the stored observation counts as attributed.
    reading.cursor = Some(json!({"offset": 1}));
    assert!(store
        .record_runner_head_observation(&first, &reading)
        .unwrap());
    assert_eq!(facts(&store), attributed);

    // A new plan is a new binding: its first save offers every run it names.
    let second = adopted(&store, true, "plan-b");
    reading.cursor = Some(json!({"offset": 2}));
    assert!(store
        .record_runner_head_observation(&second, &reading)
        .unwrap());
    assert_eq!(
        facts(&store),
        attributed + 1,
        "the carried-over run is attributed"
    );
    reading.cursor = Some(json!({"offset": 3}));
    assert!(store
        .record_runner_head_observation(&second, &reading)
        .unwrap());
    assert_eq!(facts(&store), attributed + 1);
}

#[test]
fn same_apart_from_cursor_ignores_only_the_cursor() {
    let reading = eleven_runs();
    let mut moved = reading.clone();
    moved.cursor = Some(json!({"offset": 9}));
    assert!(moved.same_apart_from_cursor(&reading));
    moved.observed_at_ms = Some(11);
    assert!(!moved.same_apart_from_cursor(&reading));
}
