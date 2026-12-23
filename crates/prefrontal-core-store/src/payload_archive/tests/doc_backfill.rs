use super::*;
use crate::payload_archive::{digest, tests::store};
use crate::ScratchDir;
use serde_json::{json, Value};

fn seed(store: &AlfonsoCoreStore, snapshots: usize, hashes: usize) {
    store.with_conn(|live| {
        let tx = live.unchecked_transaction()?;
        for i in 0..snapshots {
            let id = format!("item-{i:04}");
            let manifest = Value::Array((0..hashes).map(|j| {
                json!({"path":format!("doc-{j}.md"), "archive_sha256":digest(format!("{i}-{j}").as_bytes())})
            }).collect()).to_string();
            tx.execute("INSERT INTO work_items(id,type,title,status,created_at,updated_at) VALUES(?1,'task','archive','done',1,1)", [&id])?;
            tx.execute("INSERT INTO delivery_snapshot(work_item_id,execution_generation,base_sha,head_sha,changed_paths_json,gate_entries_json,skip_reasons_json,file_fence_json,acceptance_criteria_text,policy_digest,built_at_ms,internal_docs_json,internal_docs_archive_json) VALUES(?1,1,'base','head','[]','[]','[]','[]','','digest',1,'[]',?2)", params![id,manifest])?;
        }
        tx.commit()
    }).unwrap();
}

fn progress(store: &AlfonsoCoreStore) -> (String, bool, usize) {
    store.with_read(|live| live.query_row(
        "SELECT doc_refs_after_item,doc_refs_ready,(SELECT count(*) FROM payload_archive_doc_ref) FROM payload_archive_state WHERE singleton=1",
        [], |r| Ok((r.get(0)?, r.get(1)?, crate::sql_int::get(r, 2)?)),
    )).unwrap()
}

#[test]
fn backfill_pages_are_sized_by_estimated_ref_writes_and_writer_budget() {
    let scratch = ScratchDir::new("archive-doc-backfill-pages");
    let db = store(&scratch);
    // At twelve refs/snapshot, the write estimate matters before the row cap.
    seed(&db, 300, 12);
    let first = db.with_read(prepare).unwrap().unwrap();
    assert!(
        (64..86).contains(&first.docs.len()),
        "expected a page of ~80 snapshots, got {}",
        first.docs.len()
    );

    let mut commits = 0;
    while let Some(page) = db.with_read(prepare).unwrap() {
        let snapshots = page.docs.len();
        let (done, hold) = db
            .with_conn(|live| {
                let started = Instant::now();
                let done = publish(live, page, || started.elapsed() >= WRITE_BUDGET)?;
                Ok((done, started.elapsed()))
            })
            .unwrap();
        println!("archive doc-ref backfill: planned_snapshots={snapshots} done={done} writer_hold_ms={:.3}", hold.as_secs_f64() * 1_000.0);
        commits += 1;
        assert!(
            commits <= 6,
            "backfill should finish without one commit per few snapshots"
        );
    }
    assert_eq!(progress(&db), ("item-0299".into(), true, 3600));

    let scratch = ScratchDir::new("archive-doc-backfill-row-cap");
    let db = store(&scratch);
    seed(&db, 270, 1);
    let sparse = db.with_read(prepare).unwrap().unwrap();
    assert_eq!(sparse.docs.len(), 256);
    assert!(!sparse.exhausted);
}

#[test]
fn backfill_resumes_after_partial_commit_and_mid_page_rollback() {
    let scratch = ScratchDir::new("archive-doc-backfill-resume");
    let db = store(&scratch);
    seed(&db, 8, 3);

    let page = db.with_read(prepare).unwrap().unwrap();
    assert!(page.exhausted);
    // Expiring between snapshots still commits the first snapshot, but must
    // not mark the backfill complete or advance to the end of the planned page.
    assert!(!db.with_conn(|live| publish(live, page, || true)).unwrap());
    assert_eq!(progress(&db), ("item-0000".into(), false, 3));

    db.with_conn(|live| {
        live.execute_batch(
            "CREATE TEMP TRIGGER fail_backfill BEFORE INSERT ON payload_archive_doc_ref
         WHEN NEW.work_item_id='item-0004' BEGIN SELECT RAISE(ABORT,'interrupted backfill'); END;",
        )
    })
    .unwrap();
    let page = db.with_read(prepare).unwrap().unwrap();
    let err = db
        .with_conn(|live| publish(live, page, || false))
        .unwrap_err();
    assert!(err.to_string().contains("interrupted backfill"));
    // Closing the handle also drops the connection-local failure trigger.
    drop(db);

    let db = store(&scratch);
    assert_eq!(progress(&db), ("item-0000".into(), false, 3));
    let resumed = db.with_read(prepare).unwrap().unwrap();
    assert_eq!(resumed.docs[0].id, "item-0001");
    assert!(db
        .with_conn(|live| publish(live, resumed, || false))
        .unwrap());
    assert_eq!(progress(&db), ("item-0007".into(), true, 24));
    assert!(db.with_read(prepare).unwrap().is_none());
}
