//! Rehearse core store migrations and the store side of boot recovery on a
//! copy of the live store.
//!
//! Usage: migration_rehearsal <COPY_DB>
//!
//! Make the copy with `sqlite3 -readonly <live store.db> "VACUUM INTO '<COPY_DB>'"`
//! and never point this at the live store: opening runs every pending
//! migration, and the boot passes below write adoption results. Cargo
//! examples are built with the test-only fault seams, whose default open uses
//! the historical pre-cut chain, so this calls the production cut-only open
//! explicitly.
//!
//! After the open, the example runs the store passes core runs at boot before
//! it can answer requests (inbox legacy adoption and attempt recovery), in
//! boot order, prints each pass's time, and fails when any pass takes longer
//! than [`PASS_BUDGET`]. A boot pass that slow keeps core from answering
//! route binds and health checks until the supervisor kills it.
use prefrontal_core_store::{open_production_copy, AlfonsoCoreStore, CoreStoreError};
use std::time::{Duration, Instant};

#[path = "support/live_stores.rs"]
mod live_stores;

/// The longest one boot pass may take on the live copy. Core answers no
/// route bind until boot recovery returns, and the daemon gives up on a bind
/// after 12 s, so a pass must stay well inside that.
const PASS_BUDGET: Duration = Duration::from_secs(5);

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args()
        .nth(1)
        .ok_or("usage: migration_rehearsal <COPY_DB>")?;
    let path = std::path::Path::new(&path).canonicalize()?;
    if live_stores::paths().any(|live| live == path) {
        return Err("refusing the live store; rehearse on a VACUUM INTO copy".into());
    }
    let start = Instant::now();
    let store = open_production_copy(path.to_string_lossy(), AlfonsoCoreStore::open_cut_release)?;
    let open_elapsed = start.elapsed();
    println!(
        "production cut open and migrations: passed; identity_cut={}; elapsed_ms={}",
        store.is_agent_identity_cut(),
        open_elapsed.as_millis()
    );
    let pre_start = store.pre_start_foreign_key_report();
    println!(
        "pre-start foreign key check: tables={:?}; checks={}; elapsed_ms={}; open_without_check_ms={}",
        pre_start.tables,
        pre_start.checks,
        pre_start.elapsed.as_millis(),
        open_elapsed.saturating_sub(pre_start.elapsed).as_millis(),
    );
    let full_started = Instant::now();
    let full_result = store.check_foreign_keys();
    println!(
        "full foreign key check after open: result={}; elapsed_ms={}",
        full_result
            .as_ref()
            .map(|_| "clean".to_owned())
            .unwrap_or_else(|error| error.to_string()),
        full_started.elapsed().as_millis(),
    );
    full_result?;
    let (backfilled, elapsed) = store
        .task_run_heartbeat_boot_report()
        .ok_or("production open did not report its heartbeat backfill")?;
    println!(
        "boot pass task_run_heartbeats: backfilled={backfilled}; elapsed_ms={}",
        elapsed.as_millis()
    );
    if elapsed > PASS_BUDGET {
        return Err(format!(
            "boot pass task_run_heartbeats exceeded 5 s: {} ms",
            elapsed.as_millis()
        )
        .into());
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as i64;
    let passes: [(&str, BootPass); 8] = [
        ("task_run_heartbeats_recheck", |store, _now| {
            Ok(format!(
                "backfilled={}",
                store.backfill_task_run_heartbeats()?
            ))
        }),
        ("inbox_adopt_group_a", |store, now| {
            let report = store.inbox_adopt_group_a(now)?;
            Ok(format!(
                "adopted={} unresolved={}",
                report.adopted, report.unresolved
            ))
        }),
        ("inbox_adopt_group_b", |store, now| {
            let report = store.inbox_adopt_group_b(now)?;
            Ok(format!(
                "adopted={} unresolved={}",
                report.adopted, report.unresolved
            ))
        }),
        ("inbox_adopt_group_c", |store, now| {
            let report = store.inbox_adopt_group_c(now)?;
            Ok(format!(
                "adopted={} unresolved={}",
                report.adopted, report.unresolved
            ))
        }),
        ("inbox_adopt_group_d", |store, now| {
            let report = store.inbox_adopt_group_d(now)?;
            Ok(format!(
                "adopted={} unresolved={}",
                report.adopted, report.unresolved
            ))
        }),
        ("inbox_adopt_group_e", |store, now| {
            let report = store.inbox_adopt_group_e(now)?;
            Ok(format!(
                "adopted={} unresolved={} retired={}",
                report.adopted, report.unresolved, report.retired
            ))
        }),
        ("inbox_adopt_group_f", |store, now| {
            let report = store.inbox_adopt_group_f(now)?;
            Ok(format!(
                "adopted={} unresolved={} retired={}",
                report.adopted, report.unresolved, report.retired
            ))
        }),
        ("inbox_recover_attempts", |store, now| {
            Ok(format!(
                "sending={}",
                store.inbox_recover_attempts(now)?.len()
            ))
        }),
    ];
    let mut slow = Vec::new();
    // Stored ownership is backfilled inside open's migration transaction, not
    // by a later recovery pass. Budget the entire open so that cost is covered.
    if open_elapsed > PASS_BUDGET {
        slow.push(format!(
            "production cut open and migrations took {} ms",
            open_elapsed.as_millis()
        ));
    }
    for (name, pass) in passes {
        let start = Instant::now();
        let outcome = pass(&store, now);
        let elapsed = start.elapsed();
        let outcome = outcome.map_err(|error| format!("boot pass {name} failed: {error}"))?;
        println!(
            "boot pass {name}: {outcome}; elapsed_ms={}",
            elapsed.as_millis()
        );
        if elapsed > PASS_BUDGET {
            slow.push(format!("{name} took {} ms", elapsed.as_millis()));
        }
    }
    if !slow.is_empty() {
        return Err(format!(
            "boot passes exceeded the {} s budget: {}",
            PASS_BUDGET.as_secs(),
            slow.join(", ")
        )
        .into());
    }
    println!(
        "boot passes: passed; each within {} s",
        PASS_BUDGET.as_secs()
    );
    Ok(())
}

/// One store-side boot pass, returning a one-line summary of what it did.
type BootPass = fn(&AlfonsoCoreStore, i64) -> Result<String, CoreStoreError>;
