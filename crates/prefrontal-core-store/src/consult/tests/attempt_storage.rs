use super::*;

const NOW: i64 = 1_800_000_000_000;

fn prepare(store: &AlfonsoCoreStore, id: &str, body: &str) -> PrepareLlmAttemptInput {
    create(store, id, 1);
    let mut input = attempt(id, id, ConsultPhase::Classify, -1, "", 1, 0);
    input.next_action_at = NOW;
    input.send_payload_json = body.to_owned();
    input.payload_digest = payload_digest(body).unwrap();
    store.prepare_llm_attempt(&input, NOW).unwrap();
    input
}

#[test]
fn route_admission_skips_only_byte_identical_prepared_bodies() {
    let db = TestDb::new("route-admission-body-equality");
    let store = db.open();
    let body = r#"{"prompt":"unchanged"}"#;
    let same = prepare(&store, "same-body", body);
    let changed = prepare(&store, "changed-body", body);
    let missing = prepare(&store, "missing-body", body);
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "DELETE FROM llm_attempt_body WHERE attempt_id='missing-body';
         CREATE TABLE body_updates (attempt_id TEXT NOT NULL);
         CREATE TRIGGER count_body_update AFTER UPDATE ON llm_attempt_body
         BEGIN INSERT INTO body_updates VALUES (NEW.attempt_id); END;",
            )
        })
        .unwrap();

    let admit = |attempt: &PrepareLlmAttemptInput, payload| {
        store.set_prepared_attempt_route_admission(
            &attempt.attempt_id,
            "decision",
            "route",
            None,
            Some(payload),
        )
    };
    let writes = || {
        store
            .with_read(|conn| {
                conn.prepare("SELECT attempt_id FROM body_updates ORDER BY rowid")?
                    .query_map([], |row| row.get::<_, String>(0))?
                    .collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap()
    };
    assert!(admit(&same, body).unwrap());
    assert!(
        writes().is_empty(),
        "identical payload rewrote the body row"
    );
    assert!(
        !admit(&same, body).unwrap(),
        "route decision was still recorded"
    );

    let revised = r#"{ "prompt": "unchanged" }"#;
    assert!(admit(&changed, revised).unwrap());
    assert_eq!(writes(), [changed.attempt_id.clone()]);
    assert_eq!(
        store
            .get_llm_attempt_payload(&changed.attempt_id)
            .unwrap()
            .as_deref(),
        Some(revised)
    );

    assert!(admit(&missing, body)
        .unwrap_err()
        .to_string()
        .contains("missing its frozen body"));
    assert_eq!(writes(), [changed.attempt_id]);
}

fn cache_misses(conn: &Connection) -> i32 {
    let (mut current, mut high) = (0, 0);
    let rc = unsafe {
        rusqlite::ffi::sqlite3_db_status(
            conn.handle(),
            rusqlite::ffi::SQLITE_DBSTATUS_CACHE_MISS,
            &mut current,
            &mut high,
            0,
        )
    };
    assert_eq!(rc, rusqlite::ffi::SQLITE_OK);
    current
}

#[test]
fn lifecycle_writes_and_lean_reads_do_not_walk_frozen_body_pages() {
    let db = TestDb::new("attempt-narrow-lifecycle");
    let store = db.open();
    let body = json!({"prompt":"p".repeat(256_000)}).to_string();
    let input = prepare(&store, "narrow", &body);
    let request =
        json!({"send_id":input.send_id,"request":{"prompt":"p".repeat(256_000)}}).to_string();
    let frames = |op: &dyn Fn()| {
        let before = store.writer_wal_frames_for_test();
        op();
        store.writer_wal_frames_for_test() - before
    };
    let request_frames = |page_size: u32| (request.len() as u64).div_ceil(u64::from(page_size));
    // The journal must write the wire request once, but not also rewrite the frozen body.
    let journal_frames = frames(&|| {
        assert!(store
            .record_attempt_pending_broca_request(&input.session_id, &input.send_id, &request)
            .unwrap());
    });
    let page_size: u32 = store
        .with_read(|conn| conn.pragma_query_value(None, "page_size", |row| row.get(0)))
        .unwrap();
    assert!(
        journal_frames < request_frames(page_size) + 20,
        "journal wrote {journal_frames} frames"
    );
    // Recording attribution in the same transaction can write four extra
    // frames: the activity and parent rows plus their index pages. Even with
    // those frames, the ceiling is well below a rewrite of the frozen body.
    const ATTRIBUTION_FRAMES: u64 = 4;
    let cheap = |name, expected_frames, op: &dyn Fn()| {
        let added = frames(op);
        assert!(added < 20 + expected_frames, "{name} wrote {added} frames");
    };
    // The receipt drops the wire request, and what is deleted is overwritten with zeros once.
    let receipt_frames = request_frames(page_size) + ATTRIBUTION_FRAMES;
    cheap("receipt", receipt_frames, &|| {
        assert!(store
            .record_attempt_broca_receipt(
                &input.attempt_id,
                &input.send_id,
                r#"{"state":"running","run_id":"run-narrow"}"#,
                None
            )
            .unwrap());
    });
    cheap("sent", ATTRIBUTION_FRAMES, &|| {
        send(&store, &input.attempt_id, NOW + 1)
    });
    cheap("probe 0 to 1", 0, &|| {
        store
            .reschedule_llm_attempt(&input.attempt_id, NOW + 1000, NOW + 2)
            .unwrap();
    });
    cheap("probe 1 to 2", 0, &|| {
        store
            .reschedule_llm_attempt(&input.attempt_id, NOW + 2000, NOW + 3)
            .unwrap();
    });
    cheap("refresh", 0, &|| {
        assert!(store
            .refresh_llm_attempt(&input.attempt_id, NOW + 3000, NOW + 4)
            .unwrap());
    });
    cheap("usage", 0, &|| {
        assert!(store
            .record_attempt_usage(&input.attempt_id, Some(r#"{"input_tokens":10}"#), NOW + 5)
            .unwrap());
    });
    cheap("settle", ATTRIBUTION_FRAMES, &|| {
        assert!(matches!(
            store
                .reject_llm_attempt_reply(
                    &input.attempt_id,
                    r#"{"code":"output_exhausted_without_answer"}"#,
                    None,
                    NOW + 6
                )
                .unwrap(),
            FenceOutcome::Applied(_)
        ));
    });
    store
        .with_conn(|conn| {
            conn.execute_batch("PRAGMA shrink_memory")?;
            let before = cache_misses(conn);
            let lean = attempt_reads::lean(conn, &input.attempt_id)?.unwrap();
            let misses = cache_misses(conn) - before;
            assert!(misses < 10, "lean read missed {misses} pages");
            assert!(lean.send_payload_json.is_empty());
            assert_eq!(lean.payload_digest, input.payload_digest);
            conn.execute_batch("PRAGMA shrink_memory")?;
            let before = cache_misses(conn);
            let by_session = get_attempt_by_session_conn(conn, &input.session_id)?.unwrap();
            let misses = cache_misses(conn) - before;
            assert!(misses < 10, "session lookup missed {misses} pages");
            assert!(by_session.send_payload_json.is_empty());
            assert_eq!(by_session.attempt_id, input.attempt_id);
            Ok(())
        })
        .unwrap();
    assert_eq!(
        store
            .get_llm_attempt_payload(&input.attempt_id)
            .unwrap()
            .as_deref(),
        Some(body.as_str())
    );
}

#[test]
fn pending_journal_bytes_survive_a_store_reopen_until_resolved_receipt() {
    let db = TestDb::new("attempt-wire-journal-reopen");
    let store = db.open();
    let input = prepare(&store, "wire-reopen", r#"{"prompt":"prepared"}"#);
    let request = r#"{ "request": { "dedupe_key": "wire-key", "prompt": "prepared" } }"#;
    assert!(store
        .record_attempt_pending_broca_request(&input.session_id, &input.send_id, request)
        .unwrap());
    assert!(!store
        .record_attempt_pending_broca_request(&input.session_id, &input.send_id, "{}")
        .unwrap());
    drop(store);

    let store = db.open();
    assert_eq!(
        store
            .pending_attempt_broca_request(&input.session_id, &input.send_id)
            .unwrap()
            .as_deref(),
        Some(request)
    );
    let pending = r#"{"state":"pending","submission_id":"broker"}"#;
    assert!(store
        .record_attempt_broca_receipt(&input.attempt_id, &input.send_id, pending, Some(request))
        .unwrap());
    assert_eq!(
        store
            .pending_attempt_broca_request(&input.session_id, &input.send_id)
            .unwrap()
            .as_deref(),
        Some(request)
    );
    let settled = r#"{"state":"active","run_id":"run-wire-reopen"}"#;
    assert!(store
        .record_attempt_broca_receipt(&input.attempt_id, &input.send_id, settled, None)
        .unwrap());
    assert_eq!(
        store
            .pending_attempt_broca_request(&input.session_id, &input.send_id)
            .unwrap(),
        None
    );
}
