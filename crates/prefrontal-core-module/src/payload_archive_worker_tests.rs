use std::{
    cell::{Cell, RefCell},
    future::ready,
    pin::pin,
};

use futures_util::poll;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

use super::*;

fn store() -> (ScratchDir, SharedStore) {
    let scratch = ScratchDir::new("archive-mover-wake");
    let store = open_migrated_for_tests(&dev_descriptor(
        "archive-mover-wake",
        scratch.join("store.db").to_string_lossy(),
    ))
    .unwrap();
    (scratch, Arc::new(store))
}

#[tokio::test(start_paused = true)]
async fn empty_archive_pass_waits_for_the_safety_timer() {
    let (_scratch, store) = store();
    let passes = Cell::new(0);
    let commits = store.change_feed().subscribe(Some(CANDIDATE_INPUTS));
    let mut worker = pin!(run(commits, |read_candidates| {
        assert!(read_candidates);
        passes.set(passes.get() + 1);
        ready(Some(BatchReport::default()))
    }));
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(passes.get(), 1);
    time::advance(SAFETY_PERIOD - WORK_PERIOD).await;
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(passes.get(), 1, "idle passes must not poll each second");
    time::advance(WORK_PERIOD).await;
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(passes.get(), 2, "the safety timer must run a pass");
}

#[tokio::test(start_paused = true)]
async fn a_commit_wakes_the_idle_archive_and_closed_docs_move() {
    let (_scratch, store) = store();
    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "INSERT INTO work_items(id,type,title,status,created_at,updated_at)
                 VALUES('work','task','archive','open',1,1);
                 INSERT INTO delivery_snapshot(work_item_id,execution_generation,base_sha,head_sha,
                   changed_paths_json,gate_entries_json,skip_reasons_json,file_fence_json,
                   acceptance_criteria_text,policy_digest,built_at_ms,internal_docs_json)
                 VALUES('work',1,'base','head','[]','[]','[]','[]','','digest',1,
                   '[{\"path\":\"a.md\",\"size\":1,\"content_base64\":\"YQ==\"}]');",
            )
        })
        .unwrap();
    let commits = store.change_feed().subscribe(Some(CANDIDATE_INPUTS));
    let mover = PayloadArchiveMover::new(Arc::clone(&store));
    store.prepare_archive_payload_indexes().unwrap();
    assert!(
        mover.run().unwrap().maintenance_pending,
        "archive maintenance keeps the work cadence"
    );
    while mover.run().unwrap().maintenance_pending {}
    let passes = Cell::new(0);
    let moved = Cell::new(0);
    let mut worker = pin!(run(commits, |read_candidates| {
        let report = mover.run_scheduled(read_candidates).unwrap();
        passes.set(passes.get() + 1);
        moved.set(moved.get() + report.moved);
        ready(Some(report))
    }));
    assert!(poll!(&mut worker).is_pending());
    time::advance(Duration::from_secs(60)).await;
    assert!(poll!(&mut worker).is_pending());
    assert_eq!((passes.get(), moved.get()), (1, 0));

    // A snapshot edit can wake the worker even if its parent is still open.
    store
        .with_board_write_for_test(|c| {
            c.execute_batch("UPDATE delivery_snapshot SET built_at_ms=2")
        })
        .unwrap();
    assert!(poll!(&mut worker).is_pending());
    assert_eq!((passes.get(), moved.get()), (2, 0));
    time::advance(WORK_PERIOD).await;
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(passes.get(), 2, "one commit must wake an empty pass once");

    store
        .with_board_write_for_test(|c| {
            c.execute_batch("UPDATE work_items SET status='done' WHERE id='work'")
        })
        .unwrap();
    assert!(poll!(&mut worker).is_pending());
    assert_eq!((passes.get(), moved.get()), (3, 1));
    time::advance(WORK_PERIOD).await;
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(
        passes.get(),
        4,
        "after moving rows the next pass is in one second"
    );
    time::advance(WORK_PERIOD).await;
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(
        passes.get(),
        4,
        "the mover's own commit must not wake it again"
    );
}

#[tokio::test(start_paused = true)]
async fn maintenance_ticks_only_read_candidates_on_inputs_or_safety_timer() {
    let (_scratch, store) = store();
    store.prepare_archive_payload_indexes().unwrap();
    let mover = PayloadArchiveMover::new(Arc::clone(&store));
    let commits = store.change_feed().subscribe(Some(CANDIDATE_INPUTS));
    let reads = || store.connection_access_call_count() - store.writer_access_call_count();
    let passes = RefCell::new(Vec::new());
    let mut worker = pin!(run(commits, |read_candidates| {
        let before = reads();
        let mut report = mover.run_scheduled(read_candidates).unwrap();
        passes
            .borrow_mut()
            .push((read_candidates, reads() - before));
        // Keep ticking after the real maintenance pages finish on the empty store.
        report.maintenance_pending = true;
        ready(Some(report))
    }));
    assert!(poll!(&mut worker).is_pending());
    time::advance(WORK_PERIOD).await;
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(
        passes.borrow()[1],
        (false, 1),
        "only the doc-ref page uses a reader"
    );
    time::advance(WORK_PERIOD).await;
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(
        passes.borrow()[2],
        (false, 1),
        "only the sweep uses a reader"
    );

    store
        .with_board_write_for_test(|c| {
            c.execute_batch(
                "INSERT INTO work_items(id,type,title,status,created_at,updated_at)
         VALUES('new','task','archive','open',1,1)",
            )
        })
        .unwrap();
    time::advance(WORK_PERIOD).await;
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(passes.borrow()[3], (true, 1));
    time::advance(SAFETY_PERIOD - WORK_PERIOD).await;
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(passes.borrow()[4], (false, 0));
    time::advance(WORK_PERIOD).await;
    assert!(poll!(&mut worker).is_pending());
    assert_eq!(passes.borrow()[5], (true, 1));
}
