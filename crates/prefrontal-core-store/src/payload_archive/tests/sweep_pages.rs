use super::*;
use crate::payload_archive::{tests::store, PayloadArchiveMover};
use crate::ScratchDir;
use std::sync::Arc;

fn seed(store: &AlfonsoCoreStore, count: usize, recent: Option<i64>) {
    store
        .with_conn(|live| {
            let archive = open_archive(live, true)?;
            let archive_tx = archive.unchecked_transaction()?;
            let live_tx = live.unchecked_transaction()?;
            for n in 0..count {
                let key = format!("{n:064x}");
                archive_tx.execute("INSERT INTO blob VALUES(?1, X'01')", [&key])?;
                if let Some(mark) = recent {
                    live_tx.execute(
                        "INSERT INTO payload_archive_orphan VALUES(?1,?2)",
                        params![key, mark],
                    )?;
                }
            }
            archive_tx.commit()?;
            live_tx.commit()
        })
        .unwrap();
}

#[test]
fn sweep_lap_pages_through_8192_recent_keys_in_a_few_ticks() {
    let scratch = ScratchDir::new("archive-sweep-pages");
    let db = Arc::new(store(&scratch));
    db.prepare_archive_payload_indexes().unwrap();
    seed(&db, 8192, Some(crate::now_ms()));
    let mover = PayloadArchiveMover::new(Arc::clone(&db));
    // Let run trim and doc-ref initialization finish before counting sweep ticks.
    assert!(mover.run().unwrap().maintenance_pending);
    assert!(mover.run_scheduled(false).unwrap().maintenance_pending);
    let mut passes = 1;
    while mover.run_scheduled(false).unwrap().maintenance_pending {
        passes += 1;
        assert!(passes <= 10, "expected about eight 1,024-key pages");
    }
    assert!(passes >= 8, "the lap must visit all eight pages");
    db.with_read(|live| {
        let (after, resume): (String, i64) = live.query_row(
            "SELECT sweep_after_sha256,sweep_resume_at_ms FROM payload_archive_state WHERE singleton=1",
            [], |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        assert!(after.is_empty() && resume > crate::now_ms(), "a finished lap pauses durably");
        Ok(())
    }).unwrap();
    #[cfg(feature = "test-support")]
    {
        let writes = db.writer_access_call_count();
        assert!(!mover.run_scheduled(false).unwrap().maintenance_pending);
        assert_eq!(
            db.writer_access_call_count(),
            writes,
            "a paused lap needs no writer"
        );
    }
}

#[test]
fn sweep_step_bounds_writer_rows_when_many_orphans_expire() {
    let scratch = ScratchDir::new("archive-sweep-writer-rows");
    let db = store(&scratch);
    db.prepare_archive_payload_indexes().unwrap();
    const ORPHANS: usize = 272;
    seed(&db, ORPHANS, Some(1));
    let now = ORPHAN_GRACE_MS + 2;
    let mut sweep = Sweep::default();
    assert!(sweep.step(&db, now).unwrap()); // Finish empty legacy doc backfill.

    let writer_rows = || db.with_conn(|live| Ok(live.total_changes())).unwrap();
    let mut before = writer_rows();
    // Each pending step must move at least one key; allow even a one-key page.
    for _ in 0..=ORPHANS {
        let pending = sweep.step(&db, now).unwrap();
        let after = writer_rows();
        let touched = after - before;
        assert!(
            touched <= 17,
            "one sweep writer hold changed {touched} rows; expected at most 16 marks and one cursor"
        );
        before = after;
        if !pending {
            db.with_read(|live| {
                let marks: i64 =
                    live.query_row("SELECT count(*) FROM payload_archive_orphan", [], |r| {
                        r.get(0)
                    })?;
                let blobs: i64 =
                    open_archive(live, false)?
                        .query_row("SELECT count(*) FROM blob", [], |r| r.get(0))?;
                assert_eq!((marks, blobs), (0, 0), "the lap must reclaim every orphan");
                Ok(())
            })
            .unwrap();
            return;
        }
    }
    panic!("archive sweep did not finish its lap");
}

#[test]
fn sweep_limits_mutations_without_skipping_unprocessed_keys() {
    let scratch = ScratchDir::new("archive-sweep-mutations");
    let db = store(&scratch);
    db.prepare_archive_payload_indexes().unwrap();
    seed(&db, 48, None);
    let mut cursor = Cursor {
        after: String::new(),
        resume_at_ms: 0,
        since_checkpoint: 0,
    };
    let now = crate::now_ms();
    // Let the first page hit the read deadline, then isolate the mutation cap.
    for (budget_spent, expected, exhausted) in [
        (true, 1, false),
        (false, 16, false),
        (false, 16, false),
        (false, 15, true),
    ] {
        let (changes, done) = db
            .with_read(|live| {
                let archive = open_archive(live, false)?;
                scan_page(live, &archive, now, &mut cursor, || budget_spent)
            })
            .unwrap();
        assert_eq!((changes.len(), done), (expected, exhausted));
        let hold = db
            .with_conn(|live| {
                let started = Instant::now();
                record_page(live, &changes, now, None)?;
                Ok(started.elapsed())
            })
            .unwrap();
        println!(
            "archive sweep: mutations={expected} writer_hold_ms={:.3}",
            hold.as_secs_f64() * 1_000.0
        );
    }
    db.with_read(|live| {
        let marked: i64 =
            live.query_row("SELECT count(*) FROM payload_archive_orphan", [], |r| {
                r.get(0)
            })?;
        assert_eq!(marked, 48);
        Ok(())
    })
    .unwrap();
}
