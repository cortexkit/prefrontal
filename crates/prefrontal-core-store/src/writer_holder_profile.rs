//! Opt-in measurement of the real store methods on an explicitly disposable copy.

use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::rooms::{RoomIdentity, RoomPostInput};

struct ProfileOutput {
    file: std::fs::File,
    started: std::time::Instant,
    scan_status: bool,
}

unsafe extern "C" fn profile_statement(
    event: std::os::raw::c_uint,
    output: *mut std::ffi::c_void,
    statement: *mut std::ffi::c_void,
    elapsed: *mut std::ffi::c_void,
) -> std::os::raw::c_int {
    use std::io::Write;
    if event != rusqlite::ffi::SQLITE_TRACE_PROFILE as u32 {
        return 0;
    }
    let sql = rusqlite::ffi::sqlite3_expanded_sql(statement.cast());
    if !sql.is_null() {
        let text = std::ffi::CStr::from_ptr(sql).to_string_lossy();
        let stmt = statement.cast();
        let db = rusqlite::ffi::sqlite3_db_handle(stmt);
        let status = |kind| {
            let (mut current, mut high) = (0, 0);
            rusqlite::ffi::sqlite3_db_status(db, kind, &mut current, &mut high, 0);
            current
        };
        let output = &mut *output.cast::<ProfileOutput>();
        let record = serde_json::json!({
            "sql":text,
            "ns":*elapsed.cast::<u64>(),
            "at_us":output.started.elapsed().as_micros(),
            "fullscan_steps":rusqlite::ffi::sqlite3_stmt_status(stmt, rusqlite::ffi::SQLITE_STMTSTATUS_FULLSCAN_STEP, 1),
            "vm_steps":rusqlite::ffi::sqlite3_stmt_status(stmt, rusqlite::ffi::SQLITE_STMTSTATUS_VM_STEP, 1),
            "rows_visited":output.scan_status.then(|| statement_rows_visited(stmt)).flatten(),
            "cache_misses":status(rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS),
            "cache_writes":status(rusqlite::ffi::SQLITE_DBSTATUS_CACHE_WRITE),
            "connection":db as usize,
        });
        let _ = writeln!(output.file, "{record}");
        rusqlite::ffi::sqlite3_free(sql.cast());
    }
    0
}

// SQLite exposes per-loop visit counts only when built with
// LIBSQLITE3_FLAGS=-DSQLITE_ENABLE_STMT_SCANSTATUS. Resolve the optional API at
// runtime so normal test builds do not need that instrumentation.
#[cfg(unix)]
unsafe fn statement_rows_visited(stmt: *mut rusqlite::ffi::sqlite3_stmt) -> Option<i64> {
    unsafe extern "C" {
        fn dlsym(
            handle: *mut std::ffi::c_void,
            name: *const std::ffi::c_char,
        ) -> *mut std::ffi::c_void;
    }
    #[cfg(target_os = "macos")]
    let handle = -2_isize as *mut std::ffi::c_void;
    #[cfg(not(target_os = "macos"))]
    let handle = std::ptr::null_mut();
    let symbol = dlsym(handle, c"sqlite3_stmt_scanstatus".as_ptr());
    if symbol.is_null() {
        return None;
    }
    let scan: unsafe extern "C" fn(*mut rusqlite::ffi::sqlite3_stmt, i32, i32, *mut i64) -> i32 =
        std::mem::transmute(symbol);
    let mut total = 0;
    for index in 0.. {
        let mut visits = 0;
        // SQLITE_SCANSTAT_NVISIT = 1. Sum visits across every query-plan loop.
        if scan(stmt, index, 1, &mut visits) != 0 {
            let reset = dlsym(handle, c"sqlite3_stmt_scanstatus_reset".as_ptr());
            if !reset.is_null() {
                let reset: unsafe extern "C" fn(*mut rusqlite::ffi::sqlite3_stmt) =
                    std::mem::transmute(reset);
                reset(stmt);
            }
            return Some(total);
        }
        total += visits;
    }
    unreachable!()
}

#[cfg(not(unix))]
unsafe fn statement_rows_visited(_: *mut rusqlite::ffi::sqlite3_stmt) -> Option<i64> {
    None
}

#[test]
#[ignore = "requires WRITER_HOLDER_COPY pointing to a disposable store copy"]
fn writer_holder_copy_pass() {
    let path = std::path::PathBuf::from(std::env::var("WRITER_HOLDER_COPY").unwrap())
        .canonicalize()
        .unwrap();
    assert!(path
        .components()
        .any(|part| part.as_os_str().to_string_lossy().contains("scratch")));
    let mut trace = std::env::var("WRITER_HOLDER_TRACE").ok().map(|path| {
        Box::new(ProfileOutput {
            file: std::fs::File::create(path).unwrap(),
            started: std::time::Instant::now(),
            // A system SQLite scanstatus symbol cannot inspect a bundled SQLite statement.
            scan_status: std::env::var("WRITER_HOLDER_MODE").unwrap() != "raw-consult-attempts",
        })
    });
    let now: i64 = std::env::var("WRITER_HOLDER_NOW").unwrap().parse().unwrap();
    let _clock = crate::InjectedClock::set(now);
    let store = crate::open_production_copy(
        path.to_string_lossy(),
        crate::AlfonsoCoreStore::open_store_copy_unmigrated_for_timing,
    )
    .unwrap();
    let raw_prune = std::env::var("WRITER_HOLDER_MODE").unwrap() == "raw-consult-attempts";
    let _checkpointer = raw_prune.then(|| {
        store
            .with_conn(|conn| {
                crate::write_ledger::install(
                    conn,
                    prefrontal_core::write_ledger::registry()
                        .register_store(Some("retention-profile")),
                )
            })
            .unwrap()
    });
    store.set_store_timing_enabled_for_test(true);
    store
        .with_conn(|conn| {
            let counter = std::sync::atomic::AtomicU64::new(0);
            // Identical clocks and generated IDs make full-table checksums comparable
            // between copies without normalizing away any persisted field.
            conn.create_scalar_function(
                "randomblob",
                1,
                rusqlite::functions::FunctionFlags::SQLITE_UTF8,
                move |context| {
                    let n = usize::try_from(context.get::<i64>(0)?)
                        .map_err(|error| rusqlite::Error::UserFunctionError(Box::new(error)))?;
                    let seed = counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let hash = blake3::hash(format!("writer-holder-copy-{seed}").as_bytes());
                    Ok(hash
                        .as_bytes()
                        .iter()
                        .copied()
                        .cycle()
                        .take(n)
                        .collect::<Vec<_>>())
                },
            )?;
            Ok(())
        })
        .unwrap();
    if let Some(output) = trace.as_mut() {
        let output = (&mut **output as *mut ProfileOutput) as usize;
        let install = |conn: &rusqlite::Connection| {
            // Single-threaded profiling reuses one pooled read connection. The
            // file outlives the store and both connection callbacks.
            let rc = unsafe {
                rusqlite::ffi::sqlite3_trace_v2(
                    conn.handle(),
                    rusqlite::ffi::SQLITE_TRACE_PROFILE as u32,
                    Some(profile_statement),
                    output as *mut std::ffi::c_void,
                )
            };
            assert_eq!(rc, rusqlite::ffi::SQLITE_OK);
            Ok(())
        };
        store.with_conn(install).unwrap();
        store.with_read(install).unwrap();
    }
    let started = std::time::Instant::now();
    match std::env::var("WRITER_HOLDER_MODE").unwrap().as_str() {
        "raw-consult-attempts" => {
            let days = store
                .load_module_config("llm_attempt_retention_days")
                .unwrap()
                .map(|raw| serde_json::from_str::<i64>(&raw).unwrap())
                .unwrap_or(7);
            let started = std::time::Instant::now();
            let count = store.prune_raw_consult_attempts(now, days, 128).unwrap();
            eprintln!("raw-consult-attempts retention_days={days} limit=128 deleted={count} elapsed_ms={:.3}", started.elapsed().as_secs_f64()*1000.0);
            for (label, count, total, max) in store.access_timing.totals_for_probe() {
                if label.contains("retention_prune") {
                    eprintln!(
                        "access label={} count={} total_ms={:.3} max_ms={:.3}",
                        label,
                        count,
                        total.as_secs_f64() * 1000.0,
                        max.as_secs_f64() * 1000.0
                    );
                }
            }
        }
        "hydration" => {
            let pruned = store.prune_delivery_snapshot_hydration(now, 128).unwrap();
            eprintln!("hydration rows pruned={pruned:?}");
        }
        "scope" => {
            for pass in 0..6 {
                let started = std::time::Instant::now();
                let count = store
                    .reconcile_session_scopes(now, 12 * 60 * 60_000)
                    .unwrap();
                eprintln!(
                    "scope pass={pass} examined={count} elapsed={:?}",
                    started.elapsed()
                );
            }
        }
        "consult" => {
            let cutoff = std::env::var("WRITER_HOLDER_CUTOFF")
                .map(|value| value.parse::<i64>().unwrap())
                .unwrap_or(now - 30 * 24 * 60 * 60_000);
            // Roll back warmups so every pass deletes the same real graphs. The
            // final pass uses the method's normal autocommit transaction.
            for pass in 0..6 {
                if pass < 5 {
                    store
                        .with_conn(|conn| conn.execute_batch("BEGIN IMMEDIATE"))
                        .unwrap();
                }
                let started = std::time::Instant::now();
                let count = store.prune_terminal_consults(cutoff, 128).unwrap();
                eprintln!(
                    "consult pass={pass} deleted={count} elapsed={:?}",
                    started.elapsed()
                );
                if pass < 5 {
                    store
                        .with_conn(|conn| conn.execute_batch("ROLLBACK"))
                        .unwrap();
                }
            }
        }
        "post" => {
            let room = std::env::var("WRITER_HOLDER_ROOM").unwrap();
            let caller = RoomIdentity::new(
                std::env::var("WRITER_HOLDER_HARNESS").unwrap(),
                std::env::var("WRITER_HOLDER_SESSION").unwrap(),
            );
            crate::bus_outbox::set_test_thread_room_caller(&caller);
            let input = RoomPostInput {
                text: "writer profile equivalence post".into(),
                reply_to_seq: None,
                lease_generation: None,
                send_id: Some("writer-profile-equivalence".into()),
                now: Some(now),
            };
            let post = store.post_with_events(&room, &caller, &input).unwrap();
            eprintln!("post events={}", post.events.len());
            assert_eq!(post.events.len(), 1);
            eprintln!("first post elapsed={:?}", started.elapsed());
            assert!(store
                .post_with_events(&room, &caller, &input)
                .unwrap()
                .events
                .is_empty());
        }
        "work-review" => {
            use prefrontal_core::work_graph::store::WorkGraphStore;

            let rows = store.with_read(|conn| {
                conn.prepare(
                    "SELECT e.work_item_id,r.background_task_id,MAX(length(r.result_text)) AS bytes
                     FROM manager_task_result r JOIN work_item_executions e
                       ON e.background_task_id=r.background_task_id
                     WHERE e.adoption_state IS NULL
                     GROUP BY r.background_task_id ORDER BY bytes DESC LIMIT 16",
                )?.query_map([], |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, i64>(2)?)))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            }).unwrap();
            assert!(!rows.is_empty());
            let legacy = std::env::var_os("WRITER_HOLDER_LEGACY_READS").is_some();
            store
                .legacy_reads_for_measurement
                .store(legacy, std::sync::atomic::Ordering::Relaxed);
            for (item, execution, bytes) in rows {
                let generation = store.execution_generation(&item, &execution).unwrap();
                macro_rules! measure {
                    ($name:literal, $read:expr) => {{
                        let started = std::time::Instant::now();
                        let result = $read;
                        let elapsed = started.elapsed();
                        let digest = blake3::hash(format!("{result:?}").as_bytes());
                        eprintln!("work-review legacy={legacy} method={} item={item} execution={execution} largest_result_bytes={bytes} elapsed_us={} digest={digest}", $name, elapsed.as_micros());
                        assert!(result.is_ok(), "{}: {result:?}", $name);
                    }};
                }
                measure!("review_execution", store.review_execution(&item, None));
                measure!("settlement_context", store.settlement_context(&item));
                measure!(
                    "completed_settlement",
                    store.completed_settlement(&item, generation)
                );
                measure!("latest_settlement", store.latest_settlement(&item));
            }
        }
        mode => panic!("unknown holder {mode}"),
    }
    eprintln!("holder pass elapsed={:?}", started.elapsed());
}
