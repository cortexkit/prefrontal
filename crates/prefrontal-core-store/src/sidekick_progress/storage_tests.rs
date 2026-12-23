use super::{tests::*, *};

fn truncate_wal(store: &AlfonsoCoreStore) {
    store
        .with_conn(|conn| {
            conn.execute_batch("PRAGMA wal_autocheckpoint=0")?;
            conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                assert_eq!(row.get::<_, i64>(0)?, 0, "checkpoint must not be busy");
                Ok(())
            })
        })
        .unwrap();
}

fn wal_frames(store: &AlfonsoCoreStore) -> i64 {
    store
        .with_conn(|conn| conn.query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| row.get(1)))
        .unwrap()
}

#[test]
fn changed_sidekick_checkpoint_writes_one_wal_frame_at_every_journal_size() {
    for size in [0, 16 * 1024, 64 * 1024] {
        let store = fixture();
        let journal = json!({
            "turns": [{"send_id":"send","run_id":"run","admission":{"text":"x".repeat(size)},"reply":null}],
            "submitted":{"answer":"tool submission"},"submit_count":1
        })
        .to_string();
        let answer = r#"{"answered":true,"text":"retained answer"}"#;
        store
            .record_sidekick_lane_answer("request", 1, answer)
            .unwrap();
        store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE agent_sidekick_task_session SET resume_json=?1, journal_retention=1",
                    [&journal],
                )
            })
            .unwrap();

        let mut progress = SidekickSessionProgress {
            steps_finished: Some(1),
            silent_since_ms: Some(1_000),
            ..Default::default()
        };
        let start = Instant::now();
        let record = |progress: &SidekickSessionProgress, elapsed| {
            store
                .save_sidekick_session_progress_at(
                    "request",
                    "session",
                    progress,
                    Some(active_attempt()),
                    start + elapsed,
                )
                .unwrap();
        };
        record(&progress, Duration::ZERO);
        truncate_wal(&store);
        progress.silent_since_ms = Some(6_000);
        record(&progress, Duration::from_secs(5));
        assert_eq!(wal_frames(&store), 1, "journal padding: {size} bytes");
        assert_eq!(
            store.sidekick_lane_journals("request").unwrap(),
            [("session".into(), journal)]
        );
        let count = store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM agent_sidekick_session_progress",
                    [],
                    |row| row.get::<_, i64>(0),
                )
            })
            .unwrap();
        assert_eq!(count, 1);
        let session = store
            .sidekick_progress_sessions("request")
            .unwrap()
            .1
            .pop()
            .unwrap();
        assert_eq!(session.progress.as_ref(), Some(&progress));
        assert_eq!(session.answered, Some(true));
        assert_eq!(
            store.sidekick_lane_answer("request", 1).unwrap().as_deref(),
            Some(answer)
        );

        truncate_wal(&store);
        record(&progress, Duration::from_secs(10));
        assert_eq!(
            wal_frames(&store),
            0,
            "an identical checkpoint writes no pages"
        );
    }
}

#[test]
fn clearing_legacy_sidekick_progress_shadows_it_without_touching_the_journal() {
    let store = fixture();
    let read = || {
        store
            .sidekick_progress_sessions("request")
            .unwrap()
            .1
            .pop()
            .unwrap()
            .progress
    };
    assert_eq!(read(), None);
    store
        .clear_sidekick_session_step("request", "session")
        .unwrap();
    assert_eq!(
        read(),
        None,
        "clearing a lane with no progress must not invent progress"
    );

    let mut progress = SidekickSessionProgress {
        steps_finished: Some(2),
        last_tool: Some("read".into()),
        silent_since_ms: Some(1_000),
        pause: Some(SidekickPause {
            reason: "waiting".into(),
            awaits: Some(json!([1])),
        }),
        ..Default::default()
    };
    let legacy = serde_json::to_string(&progress).unwrap();
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE agent_sidekick_task_session SET progress_json=?1",
                [&legacy],
            )
        })
        .unwrap();
    assert_eq!(read().as_ref(), Some(&progress));
    assert_eq!(
        store.sidekick_pauses("request").unwrap()[0]["reason"],
        "waiting"
    );
    let start = Instant::now();
    let record = |progress: &SidekickSessionProgress, elapsed| {
        store
            .save_sidekick_session_progress_at(
                "request",
                "session",
                progress,
                Some(active_attempt()),
                start + elapsed,
            )
            .unwrap();
    };
    record(&progress, Duration::ZERO);
    progress.silent_since_ms = Some(1_100);
    record(&progress, Duration::from_millis(100));
    assert_eq!(read().as_ref(), Some(&progress));

    store
        .clear_sidekick_session_step("request", "session")
        .unwrap();
    store
        .flush_sidekick_session_progress("request", "session")
        .unwrap();
    progress.silent_since_ms = None;
    progress.pause = None;
    assert_eq!(read(), Some(progress));
    assert!(store.sidekick_pauses("request").unwrap().is_empty());
    let untouched = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT progress_json FROM agent_sidekick_task_session",
                [],
                |row| row.get::<_, String>(0),
            )
        })
        .unwrap();
    assert_eq!(untouched, legacy);

    store
        .with_conn(|conn| {
            conn.execute(
                "DELETE FROM agent_sidekick_work WHERE request_id='request'",
                [],
            )
        })
        .unwrap();
    let count = store
        .with_read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM agent_sidekick_session_progress",
                [],
                |row| row.get::<_, i64>(0),
            )
        })
        .unwrap();
    assert_eq!(
        count, 0,
        "deleting the request cascades through the lane to progress"
    );
}
