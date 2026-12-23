use super::*;

const START: i64 = 20 * 60 * 1000;
const SEVEN_DAYS: i64 = 7 * 24 * 60 * 60 * 1000;

fn move_at(store: &AlfonsoCoreStore, now: i64) -> BatchReport {
    store.archive_payload_batch_prepared(now).unwrap()
}

fn sweep_lap(store: &AlfonsoCoreStore, sweep: &mut orphan_sweep::Sweep, now: i64) {
    for _ in 0..16 {
        if !sweep.step(store, now).unwrap() {
            return;
        }
    }
    panic!("archive sweep did not finish its small fixture");
}

fn run_hash(store: &AlfonsoCoreStore) -> String {
    store.with_read(|live| live.query_row(
        "SELECT substrate_run_archive_sha256,substrate_run_json FROM manager_task WHERE background_task_id='closed'",
        [],
        |r| {
            let hash: Option<String> = r.get(0)?;
            match hash {
                Some(hash) => Ok(hash),
                None => Ok(digest(r.get::<_, String>(1)?.as_bytes())),
            }
        },
    )).unwrap()
}

fn has_blob(store: &AlfonsoCoreStore, hash: &str) -> bool {
    store
        .with_read(|live| {
            open_archive(live, false)?.query_row(
                "SELECT EXISTS(SELECT 1 FROM blob WHERE sha256=?1)",
                [hash],
                |r| r.get(0),
            )
        })
        .unwrap()
}

fn mark(store: &AlfonsoCoreStore, hash: &str) -> Option<i64> {
    store
        .with_read(|live| {
            live.query_row(
                "SELECT first_seen_ms FROM payload_archive_orphan WHERE sha256=?1",
                [hash],
                |r| r.get(0),
            )
            .optional()
        })
        .unwrap()
}

fn rewrite(store: &AlfonsoCoreStore, raw: &str, now: i64) {
    store
        .set_task_substrate_run_json("closed", Some(raw), now)
        .unwrap();
}

#[test]
fn rewritten_archived_run_releases_its_old_blob_after_grace() {
    let scratch = ScratchDir::new("archive-rewrite-orphan");
    let store = store(&scratch);
    store.prepare_archive_payload_indexes().unwrap();
    seed(&store, "closed", true);
    assert_eq!(move_at(&store, START).moved, 1);
    let old = run_hash(&store);
    rewrite(&store, r#"{"report":{"body":"new body"}}"#, START + 1);
    let rearchive = START + 11 * 60 * 1000;
    assert_eq!(move_at(&store, rearchive).moved, 1);
    let current = run_hash(&store);
    assert_ne!(old, current);

    let mut sweep = orphan_sweep::Sweep::default();
    sweep_lap(&store, &mut sweep, rearchive);
    assert_eq!(mark(&store, &old), Some(rearchive));
    // Even a full second lap does not remove a blob before its grace expires.
    sweep_lap(&store, &mut sweep, rearchive + SEVEN_DAYS - 1);
    assert!(has_blob(&store, &old));
    assert_eq!(mark(&store, &old), Some(rearchive));
    sweep_lap(&store, &mut sweep, rearchive + SEVEN_DAYS + 60 * 60 * 1000);
    assert!(!has_blob(&store, &old), "the superseded run is unreachable");
    assert_eq!(mark(&store, &old), None);
    assert!(has_blob(&store, &current));
    let task = store.get_task("closed").unwrap().unwrap();
    assert_eq!(
        parse(&task.substrate_run_json.unwrap()).unwrap()["report"]["body"],
        "new body"
    );
}

#[test]
fn unpublished_batch_releases_its_blob_after_grace() {
    let scratch = ScratchDir::new("archive-unpublished-orphan");
    let store = store(&scratch);
    store.prepare_archive_payload_indexes().unwrap();
    seed(&store, "closed", true);
    let old = run_hash(&store);
    let batch = store
        .with_read(|c| prepare_batch_at(c, 4, BATCH_BYTES, START))
        .unwrap();
    assert_eq!(batch.report.selected, 1);
    rewrite(
        &store,
        r#"{"report":{"body":"newer than prepare"}}"#,
        START + 1,
    );
    assert_eq!(
        store.with_conn(|c| publish_batch(c, batch)).unwrap().moved,
        0
    );
    let next = START + 11 * 60 * 1000;
    assert_eq!(move_at(&store, next).moved, 1);
    assert!(has_blob(&store, &old));

    let mut sweep = orphan_sweep::Sweep::default();
    sweep_lap(&store, &mut sweep, next);
    assert_eq!(mark(&store, &old), Some(next));
    sweep_lap(&store, &mut sweep, next + SEVEN_DAYS + 1);
    assert!(
        !has_blob(&store, &old),
        "the orphan from prepare must be reclaimed"
    );
    assert!(has_blob(&store, &run_hash(&store)));
}

#[test]
fn publishing_a_marked_blob_cancels_its_grace_clock() {
    let scratch = ScratchDir::new("archive-rereferenced-orphan");
    let store = store(&scratch);
    store.prepare_archive_payload_indexes().unwrap();
    seed(&store, "closed", true);
    let original = r#"{"report":{"body":"original body"}}"#;
    rewrite(&store, original, 2);
    let hash = run_hash(&store);
    assert_eq!(move_at(&store, START).moved, 1);
    rewrite(&store, r#"{"report":{"body":"release"}}"#, START + 1);
    let mut sweep = orphan_sweep::Sweep::default();
    sweep_lap(&store, &mut sweep, START + 2);
    assert_eq!(mark(&store, &hash), Some(START + 2));

    let rereference = START + SEVEN_DAYS + 1;
    rewrite(&store, original, rereference);
    assert_eq!(move_at(&store, rereference + QUIET_WINDOW_MS).moved, 1);
    assert_eq!(
        mark(&store, &hash),
        None,
        "publication must clear the old mark"
    );
    sweep_lap(&store, &mut sweep, rereference + QUIET_WINDOW_MS);
    assert!(has_blob(&store, &hash));

    // A release between scans must not inherit the previous grace clock.
    let released_again = rereference + QUIET_WINDOW_MS + 60 * 60 * 1000;
    rewrite(
        &store,
        r#"{"report":{"body":"release again"}}"#,
        released_again,
    );
    sweep_lap(&store, &mut sweep, released_again);
    assert_eq!(mark(&store, &hash), Some(released_again));
    assert!(has_blob(&store, &hash));
}

#[test]
fn repeated_rewrites_wait_for_a_full_quiet_window_before_rearchive() {
    let scratch = ScratchDir::new("archive-quiet-window");
    let store = store(&scratch);
    seed(&store, "closed", true);
    assert_eq!(
        move_at(&store, 10 * 60 * 1000).selected,
        0,
        "first archive also waits"
    );
    assert_eq!(move_at(&store, START).moved, 1);
    rewrite(&store, r#"{"report":{"body":"intermediate"}}"#, START + 1);
    let intermediate = run_hash(&store);
    assert_eq!(move_at(&store, START + 2).selected, 0);
    let second = START + 60 * 1000;
    rewrite(&store, r#"{"report":{"body":"last"}}"#, second);
    assert_eq!(move_at(&store, second + 10 * 60 * 1000 - 1).selected, 0);
    assert_eq!(move_at(&store, second + 10 * 60 * 1000).moved, 1);
    assert!(!has_blob(&store, &intermediate));
    assert!(has_blob(&store, &run_hash(&store)));
    assert_eq!(move_at(&store, second + 10 * 60 * 1000).selected, 0);
}

#[test]
fn shared_legacy_doc_blob_is_kept_until_both_snapshots_release_it() {
    let scratch = ScratchDir::new("archive-shared-doc");
    let store = store(&scratch);
    store.prepare_archive_payload_indexes().unwrap();
    seed_docs(&store, "first", "done");
    let second_docs = seed_docs(&store, "second", "done");
    assert_eq!(move_at(&store, START).moved, 2);
    let hash = digest(&[0, 255, 13, 10]);
    // Both manifests predate the side table. An old mark must not be trusted
    // until the backfill has reached both snapshots.
    let now = START + SEVEN_DAYS + 1;
    store
        .with_conn(|c| {
            c.execute("DELETE FROM payload_archive_doc_ref", [])?;
            c.execute(
                "INSERT INTO payload_archive_orphan VALUES (?1,?2)",
                params![hash, START],
            )?;
            Ok(())
        })
        .unwrap();
    let mut sweep = orphan_sweep::Sweep::default();
    sweep_lap(&store, &mut sweep, now);
    assert!(has_blob(&store, &hash));
    assert_eq!(mark(&store, &hash), None);

    let old = store.get_delivery_snapshot("first", 1).unwrap().unwrap();
    store
        .refresh_delivery_snapshot(&crate::delivery_snapshot::NewDeliverySnapshot {
            work_item_id: old.work_item_id,
            execution_generation: old.execution_generation,
            base_sha: old.base_sha,
            head_sha: old.head_sha,
            changed_paths_json: old.changed_paths_json,
            gate_entries_json: old.gate_entries_json,
            skip_reasons_json: old.skip_reasons_json,
            hydration_manifest_json: old.hydration_manifest_json,
            internal_docs_json: "[]".into(),
            file_fence_json: old.file_fence_json,
            acceptance_criteria_text: old.acceptance_criteria_text,
            symbol_outline_json: old.symbol_outline_json,
            policy_digest: old.policy_digest,
            built_at_ms: old.built_at_ms + 1,
        })
        .unwrap();
    // Reopen the cursor from disk and scan a new lap.
    let mut sweep = orphan_sweep::Sweep::default();
    let next_lap = now + 60 * 60 * 1000;
    sweep_lap(&store, &mut sweep, next_lap);
    assert_eq!(
        mark(&store, &hash),
        None,
        "the second snapshot still names the hash"
    );
    assert_eq!(
        store
            .get_delivery_snapshot("second", 1)
            .unwrap()
            .unwrap()
            .internal_docs_json,
        second_docs
    );
    store
        .with_conn(|c| c.execute_batch("DELETE FROM delivery_snapshot WHERE work_item_id='second'"))
        .unwrap();
    let released = next_lap + 60 * 60 * 1000;
    sweep_lap(&store, &mut sweep, released);
    assert_eq!(mark(&store, &hash), Some(released));
    sweep_lap(&store, &mut sweep, released + SEVEN_DAYS + 1);
    assert!(!has_blob(&store, &hash));
}

#[test]
fn archive_sweep_and_quiet_selection_seek_their_indexes() {
    let scratch = ScratchDir::new("archive-sweep-plans");
    let store = store(&scratch);
    store.prepare_archive_payload_indexes().unwrap();
    fn plan<P: rusqlite::Params>(
        conn: &Connection,
        sql: &str,
        params: P,
    ) -> rusqlite::Result<Vec<String>> {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let rows = stmt.query_map(params, |r| r.get(3))?;
        rows.collect()
    }
    fn assert_search(plan: &[String], target: &str) {
        assert!(
            plan.iter()
                .any(|step| step.starts_with("SEARCH ") && step.contains(target)),
            "{target} not searched: {plan:?}"
        );
    }
    store
        .with_read(|live| {
            let refs = plan(live, orphan_sweep::REFERENCES_SQL, ["hash"])?;
            for index in [
                "manager_task_archive_run_sha256",
                "manager_task_archive_routing_sha256",
                "manager_task_archive_prompt_sha256",
                "payload_archive_doc_ref_by_sha256",
            ] {
                assert_search(&refs, index);
            }
            assert_search(&refs, "payload_archive_orphan USING PRIMARY KEY");
            assert_search(
                &plan(live, orphan_sweep::DOC_BACKFILL_SQL, params!["item", 1, 4])?,
                "delivery_snapshot_archive_present",
            );
            assert_search(
                &plan(live, TASK_CANDIDATES_SQL, params![START, 4])?,
                "manager_task_archive_quiet_pending",
            );
            let archive = open_archive(live, false)?;
            assert_search(
                &plan(&archive, orphan_sweep::BLOB_PAGE_SQL, params!["hash", 4])?,
                "blob USING PRIMARY KEY",
            );
            Ok(())
        })
        .unwrap();
}
