use super::*;

const SINCE: i64 = crate::attribution::BACKFILL_SINCE;
const ROOT: &str = "/sidekick-project";
const ROUTE: &str = r#"{"runner":{"module":"thalamus-harness","harness":"pi"},"model":{"provider":"example","model":"research"},"decision_id":"route-decision"}"#;
const PROGRESS: &str = r#"{"steps_finished":7,"last_tool":"read","last_tool_at_ms":1790812800100,"silent_since_ms":1790812800100,"pause":{"reason":"waiting","awaits":[1,2,3]}}"#;
const DISPLAY: &str = r#"{"steps_finished":7,"last_tool":"read","last_tool_at_ms":1790812800100}"#;
const ANSWER: &str = r#"{"answered":true,"text":"retained answer"}"#;
const MODEL: &str = r#"{"routeKey":"kept model"}"#;

fn resume_stub() -> String {
    format!(r#"{{"root":"{ROOT}","route":{ROUTE}}}"#)
}

fn fixture() -> AlfonsoCoreStore {
    let dir = crate::ScratchDir::new("sidekick-journal-retention");
    let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
        "sidekick-journal-retention",
        dir.join("store.db").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(dir);
    store.prepare_sidekick_journal_retention_indexes().unwrap();
    store
}

fn journal(padding: usize) -> String {
    format!(
        r#"{{"slot":"reader","attempt":1,"root":"{ROOT}","route":{ROUTE},"turns":[{{"run_id":"old-run","reply":"{}"}}],"submitted":null,"submit_count":1}}"#,
        "x".repeat(padding)
    )
}

fn seed(conn: &Connection, id: &str, ended: bool, resume: &str) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO agent_sidekick_work(request_id,agent_id,title,status,started_at_ms,ended_at_ms,request)
         VALUES (?1,'agent','research',?2,?3,?4,'[{}]')",
        params![id, if ended { "answered" } else { "running" }, SINCE, ended.then_some(SINCE + 10)],
    )?;
    conn.execute(
        "INSERT INTO agent_sidekick_task_session(request_id,session_id,task_position,
           model_json,resume_json,answer_json,progress_json,session_order)
         VALUES (?1,?1,1,?2,?3,?4,?5,1)",
        params![id, MODEL, resume, ANSWER, PROGRESS],
    )?;
    conn.execute(
        "INSERT INTO agent_sidekick_session_outcome(request_id, session_id, answered) VALUES (?1,?1,1)",
        [id],
    )?;
    Ok(())
}

fn receipt(
    conn: &Connection,
    id: &str,
    root: &str,
    run: &str,
    outcome: Option<&str>,
) -> rusqlite::Result<()> {
    conn.execute(
        "INSERT INTO runner_session_release(project_root,session_id,run_id,reason,
           requested_at_ms,next_attempt_at_ms,finished_at_ms,outcome)
         VALUES (?1,?2,?3,'request_finished',?4,?4,?5,?6)",
        params![
            root,
            id,
            run,
            SINCE + 1,
            outcome.map(|_| SINCE + 11),
            outcome
        ],
    )?;
    Ok(())
}

fn attribution_done(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute("UPDATE attribution_backfill SET completed=1", [])?;
    Ok(())
}

#[test]
fn sidekick_journal_queue_skips_finished_lanes_after_restart_and_retries_pins() {
    let dir = crate::ScratchDir::new("sidekick-journal-restart");
    let descriptor = crate::dev_descriptor(
        "sidekick-journal-restart",
        dir.join("store.db").to_string_lossy(),
    );
    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    let index_count = store.with_read(|conn| conn.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE name IN ('sidekick_journal_pending', 'sidekick_journal_releases')",
        [], |row| row.get::<_, i64>(0),
    )).unwrap();
    assert_eq!(
        index_count, 0,
        "opening the store must not build the indexes"
    );
    let raw = journal(12_500);
    let stub = resume_stub();
    store.with_conn(|conn| {
        let tx = conn.unchecked_transaction()?;
        attribution_done(&tx)?;
        for i in 0..PAGE_SIZE {
            let id = format!("lane-{i:03}");
            if i % 4 == 0 || i == 1 {
                seed(&tx, &id, true, &raw)?;
            } else {
                seed(&tx, &id, true, &stub)?;
                tx.execute("UPDATE agent_sidekick_task_session SET progress_json=?2 WHERE request_id=?1", params![id, DISPLAY])?;
            }
            if i % 4 != 0 {
                receipt(&tx, &id, ROOT, "", Some("deleted"))?;
            }
        }
        receipt(&tx, "lane-000", ROOT, "", None)?;
        tx.execute_batch(
            "INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms)
             VALUES ('prefrontal','lane-001','head','owner','research','open','boot',1);",
        )?;
        tx.commit()
    }).unwrap();
    assert_eq!(store.compact_released_sidekick_journals().unwrap(), 0);
    store.prepare_sidekick_journal_retention_indexes().unwrap();

    let count_finished = |store: &AlfonsoCoreStore| {
        store
            .with_read(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM agent_sidekick_task_session WHERE journal_retention=2",
                    [],
                    |row| row.get::<_, i64>(0),
                )
            })
            .unwrap()
    };
    for _ in 0..PAGE_SIZE {
        assert_eq!(store.compact_released_sidekick_journals().unwrap(), 0);
        if store.sidekick_journal_backfill_done.load(Ordering::Acquire)
            && count_finished(&store) == (PAGE_SIZE * 3 / 4 - 1) as i64
        {
            break;
        }
    }
    assert_eq!(count_finished(&store), (PAGE_SIZE * 3 / 4 - 1) as i64);
    drop(store);

    let store = crate::open_migrated_for_tests(&descriptor).unwrap();
    store.prepare_sidekick_journal_retention_indexes().unwrap();
    // Measure both restart reads even if the test thread is descheduled after the checkpoint read.
    for expected_reads in [2, 1] {
        let before = store.connection_access_call_count();
        let writers = store.writer_access_call_count();
        assert_eq!(
            store
                .compact_released_sidekick_journals_with_budget(Duration::MAX)
                .unwrap(),
            0
        );
        assert_eq!(
            store.connection_access_call_count() - before,
            expected_reads
        );
        assert_eq!(store.writer_access_call_count() - writers, 0);
    }
    let pending = store.with_read(|conn| candidate_chunk(conn, None)).unwrap();
    assert_eq!(
        pending.len(),
        1,
        "finished and unreleased lanes are not visited"
    );
    assert_eq!(pending[0].0.session, "lane-001");
    assert!(!pending[0].1);

    assert!(store
        .finish_runner_session_release(ROOT, "lane-000", "deleted", SINCE + 20)
        .unwrap());
    compact_one(&store, "lane-000");
    assert_eq!(
        payloads(&store, "lane-000"),
        (Some(stub.clone()), Some(DISPLAY.into()))
    );
    assert_eq!(
        payloads(&store, "lane-001").0.as_deref(),
        Some(raw.as_str())
    );
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE awaited_work SET state='cancelled', ended_at_ms=?1 WHERE work_key='lane-001'",
                [SINCE + 20],
            )?;
            Ok(())
        })
        .unwrap();
    compact_one(&store, "lane-001");
    assert_eq!(
        payloads(&store, "lane-001"),
        (Some(stub), Some(DISPLAY.into()))
    );
    assert!(store
        .with_read(|conn| candidate_chunk(conn, None))
        .unwrap()
        .is_empty());
}

fn payloads(store: &AlfonsoCoreStore, id: &str) -> (Option<String>, Option<String>) {
    store.with_read(|conn| conn.query_row(
        "SELECT s.resume_json, CASE WHEN p.request_id IS NULL THEN s.progress_json ELSE p.progress_json END
         FROM agent_sidekick_task_session s LEFT JOIN agent_sidekick_session_progress p USING (request_id, session_id)
         WHERE s.request_id=?1 AND s.session_id=?1",
        [id], |r| Ok((r.get(0)?, r.get(1)?)),
    )).unwrap()
}

fn compact_one(store: &AlfonsoCoreStore, id: &str) {
    // The soft deadline can interrupt a page, including before a previously
    // pinned key is reached again. Let the cursor wrap and resume.
    for _ in 0..4 {
        match store.compact_released_sidekick_journals().unwrap() {
            0 => continue,
            count => {
                assert_eq!(count, 1);
                return;
            }
        }
    }
    panic!("eligible session {id} did not compact across four passes");
}

#[test]
fn sidekick_queue_keeps_lanes_not_reached_in_a_bounded_pass() {
    let store = fixture();
    let raw = journal(128);
    let due = PAGE_SIZE + 1;
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            attribution_done(&tx)?;
            for i in 0..due {
                let id = format!("lane-{i:03}");
                seed(&tx, &id, true, &raw)?;
                receipt(&tx, &id, ROOT, "", Some("absent"))?;
            }
            tx.commit()
        })
        .unwrap();
    let first = (0..due)
        .map(|_| store.compact_released_sidekick_journals().unwrap())
        .find(|count| *count > 0)
        .expect("an eligible lane is compacted");
    assert!(first < due);
    assert_eq!(
        payloads(&store, &format!("lane-{first:03}")).0.as_deref(),
        Some(raw.as_str())
    );
    let mut compacted = first;
    for _ in 0..due {
        if compacted == due {
            break;
        }
        compacted += store.compact_released_sidekick_journals().unwrap();
    }
    assert_eq!(compacted, due);
    assert_eq!(
        payloads(&store, &format!("lane-{:03}", due - 1))
            .0
            .as_deref(),
        Some(resume_stub().as_str())
    );
}

#[test]
fn completed_released_journals_keep_readback_and_route() {
    let store = fixture();
    store
        .with_conn(|conn| {
            attribution_done(conn)?;
            seed(conn, "ended", true, &journal(4096))?;
            receipt(conn, "ended", ROOT, "", Some("deleted"))
        })
        .unwrap();
    let placement = store.transient_worker_placement("ended").unwrap().unwrap();
    let route_before = store.with_read(|conn| conn.query_row(
        "SELECT json_extract(resume_json,'$.route') FROM agent_sidekick_task_session WHERE session_id='ended'",
        [], |r| r.get::<_, String>(0),
    )).unwrap();
    compact_one(&store, "ended");
    let (resume, progress) = payloads(&store, "ended");
    assert_eq!(resume.as_deref(), Some(resume_stub().as_str()));
    assert_eq!(progress.as_deref(), Some(DISPLAY));
    assert_eq!(
        store.transient_worker_placement("ended").unwrap(),
        Some(placement)
    );
    assert_eq!(store.with_read(|conn| conn.query_row(
        "SELECT json_extract(resume_json,'$.route') FROM agent_sidekick_task_session WHERE session_id='ended'",
        [], |r| r.get::<_, String>(0),
    )).unwrap(), route_before);
    assert_eq!(
        store.sidekick_lane_answer("ended", 1).unwrap().as_deref(),
        Some(ANSWER)
    );
    assert_eq!(
        store.agent_sidekick_sessions("ended").unwrap()[0]
            .model_json
            .as_deref(),
        Some(MODEL)
    );
    let sessions = store.sidekick_progress_sessions("ended").unwrap().1;
    let progress = sessions[0].progress.as_ref().unwrap();
    assert_eq!(progress.steps_finished, Some(7));
    assert_eq!(progress.last_tool.as_deref(), Some("read"));
    assert_eq!(progress.last_tool_at_ms, Some(SINCE + 100));
    assert_eq!(progress.silent_since_ms, None);
    assert_eq!(progress.pause, None);
    let before = store.writer_access_call_count();
    assert_eq!(store.compact_released_sidekick_journals().unwrap(), 0);
    assert_eq!(store.writer_access_call_count(), before);
}

#[test]
fn released_sidekick_lane_compacts_narrow_progress_without_flushing_stale_checkpoint() {
    use crate::sidekick_progress::SidekickProgressAttempt;

    let store = fixture();
    store
        .with_conn(|conn| {
            attribution_done(conn)?;
            seed(conn, "ended", true, &journal(4096))?;
            receipt(conn, "ended", ROOT, "", Some("deleted"))
        })
        .unwrap();

    let attempt = SidekickProgressAttempt {
        run_id: Some("run".into()),
        step_id: 1,
        attempt: 1,
        started_at_ms: 1_000,
    };
    let mut progress = SidekickSessionProgress {
        silent_since_ms: Some(1_000),
        ..Default::default()
    };
    let record = |progress: &SidekickSessionProgress| {
        store
            .save_sidekick_session_progress("ended", "ended", progress, Some(attempt.clone()))
            .unwrap();
    };
    let read = || {
        store
            .sidekick_progress_sessions("ended")
            .unwrap()
            .1
            .pop()
            .unwrap()
            .progress
    };
    record(&progress);
    progress.silent_since_ms = Some(1_100);
    record(&progress);
    assert_eq!(read().as_ref(), Some(&progress));

    compact_one(&store, "ended");
    assert_eq!(
        read(),
        None,
        "compaction must not pick up legacy steps or pending silence"
    );
    assert_eq!(payloads(&store, "ended"), (Some(resume_stub()), None));
    store
        .flush_sidekick_session_progress("ended", "ended")
        .unwrap();
    assert_eq!(
        read(),
        None,
        "flushing an old checkpoint must not revive silence"
    );
    assert_eq!(store.compact_released_sidekick_journals().unwrap(), 0);

    // A changed observation arriving after compaction queues one more pass.
    progress.steps_finished = Some(2);
    store
        .save_sidekick_session_progress("ended", "ended", &progress, None)
        .unwrap();
    compact_one(&store, "ended");
    progress.silent_since_ms = None;
    assert_eq!(read(), Some(progress));
}

#[test]
fn unreleased_resumable_and_attribution_journals_stay_intact() {
    let store = fixture();
    let raw = journal(200);
    let pinned = [
        "active",
        "no-release",
        "queued",
        "pending",
        "expired",
        "refused",
        "run-only",
        "wrong-root",
        "owned",
        "resume",
    ];
    store.with_conn(|conn| {
        for id in pinned.into_iter().chain(["backfill"]) {
            seed(conn, id, id != "active", &raw)?;
        }
        for id in ["active", "owned", "resume", "backfill"] {
            receipt(conn, id, ROOT, "", Some("absent"))?;
        }
        receipt(conn, "queued", ROOT, "", None)?;
        receipt(conn, "pending", ROOT, "", Some("pending"))?;
        receipt(conn, "expired", ROOT, "", Some("expired"))?;
        receipt(conn, "refused", ROOT, "", Some("scope_owner_mismatch"))?;
        receipt(conn, "run-only", ROOT, "run", Some("deleted"))?;
        receipt(conn, "wrong-root", "/different-project", "", Some("deleted"))?;
        conn.execute_batch(
            "INSERT INTO owned_execution_runner(session_id,run_id,state,moved_at_ms,movement)
             VALUES ('owned','run','active',1,'run_seen');
             UPDATE agent_sidekick_work SET status='lost' WHERE request_id='resume';
             INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms)
             VALUES ('prefrontal','resume','head','owner','research','open','boot',1);
             UPDATE attribution_backfill SET completed=1 WHERE phase='sessions';",
        )
    }).unwrap();
    assert_eq!(store.compact_released_sidekick_journals().unwrap(), 0);
    assert_eq!(
        payloads(&store, "backfill").0.as_deref(),
        Some(raw.as_str())
    );
    store.with_conn(attribution_done).unwrap();
    compact_one(&store, "backfill");
    assert_ne!(
        payloads(&store, "backfill").0.as_deref(),
        Some(raw.as_str())
    );
    for id in pinned {
        assert_eq!(
            payloads(&store, id),
            (Some(raw.clone()), Some(PROGRESS.into())),
            "{id}"
        );
    }
}

#[test]
fn writer_rechecks_recovery_pin_after_reader_selection() {
    let store = fixture();
    let raw = journal(200);
    let key = SessionKey {
        session: "ended".into(),
        request: "ended".into(),
    };
    store
        .with_conn(|conn| {
            attribution_done(conn)?;
            seed(conn, "ended", true, &raw)?;
            receipt(conn, "ended", ROOT, "", Some("deleted"))?;
            queue_released_journals(conn, ROOT, "ended")
        })
        .unwrap();
    assert!(store
        .with_read(|conn| project(conn, &key))
        .unwrap()
        .is_some());
    store.with_conn(|conn| conn.execute_batch(
        "INSERT INTO awaited_work(module_id,work_key,owner_kind,owner_id,label,state,instance,opened_at_ms)
         VALUES ('prefrontal','ended','head','owner','research','open','boot',1);"
    )).unwrap();
    assert_eq!(
        store
            .compact_sidekick_journal_chunk(&[(key, true)], Instant::now(), PASS_BUDGET)
            .unwrap(),
        (1, 0)
    );
    assert_eq!(payloads(&store, "ended").0.as_deref(), Some(raw.as_str()));
}

#[test]
fn module_journals_wait_for_the_project_repair_window() {
    let store = fixture();
    let raw = journal(200);
    store.with_conn(|conn| {
        for id in ["within", "outside"] {
            seed(conn, id, true, &raw)?;
            receipt(conn, id, ROOT, "", Some("absent"))?;
        }
        conn.execute_batch("UPDATE agent_sidekick_work
             SET agent_id=NULL,module_id='example',caller_session='caller';
             UPDATE agent_sidekick_work SET started_at_ms=started_at_ms-1 WHERE request_id='outside';")
    }).unwrap();
    assert_eq!(store.compact_released_sidekick_journals().unwrap(), 0);
    store.with_conn(|conn| conn.execute(
        "INSERT INTO attribution_project_repair(id,since_ms,through_seq,completed) VALUES (1,?1,0,1)",
        [SINCE],
    )).unwrap();
    compact_one(&store, "outside");
    assert_eq!(payloads(&store, "within").0.as_deref(), Some(raw.as_str()));
    assert_eq!(
        payloads(&store, "outside").0.as_deref(),
        Some(resume_stub().as_str())
    );
    store
        .with_conn(|conn| {
            conn.execute(
                "UPDATE attribution_project_repair SET sidekick_completed=1",
                [],
            )
        })
        .unwrap();
    compact_one(&store, "within");
    assert_eq!(
        payloads(&store, "within").0.as_deref(),
        Some(resume_stub().as_str())
    );
}

#[test]
fn synthetic_sidekick_backlog_drains_across_bounded_passes() {
    const LANES: usize = 20_000;
    const PINNED: usize = PAGE_SIZE + 1;
    let store = fixture();
    let raw = journal(14_400);
    store
        .with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            attribution_done(&tx)?;
            for i in 0..PINNED {
                seed(&tx, &format!("a-pinned-{i:05}"), true, &raw)?;
            }
            for i in 0..LANES {
                let id = format!("b-lane-{i:05}");
                seed(&tx, &id, true, &raw)?;
                receipt(&tx, &id, ROOT, "", Some("absent"))?;
            }
            tx.commit()
        })
        .unwrap();
    let plan = store
        .with_read(|conn| {
            conn.prepare(&format!("EXPLAIN QUERY PLAN {PAGE_SQL}"))?
                .query_map(params!["a", "a", PAGE_SIZE as i64], |r| {
                    r.get::<_, String>(3)
                })?
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    assert_eq!(plan.len(), 1, "{plan:?}");
    assert!(
        plan[0].contains("SEARCH") && plan[0].contains("INDEX sidekick_journal_pending"),
        "{plan:?}"
    );

    let writer_totals = || {
        store
            .access_timing
            .totals_for_probe()
            .into_iter()
            .filter(|(label, _, _, _)| {
                label.ends_with("::compact_sidekick_journal_chunk")
                    || label.ends_with("::backfill_sidekick_journal_queue")
            })
            .fold((0, Duration::ZERO), |(n, time), (_, count, total, _)| {
                (n + count, time + total)
            })
    };
    store.take_max_writer_hold_for_rehearsal();
    let start = Instant::now();
    let mut drained = 0;
    let mut passes = 0;
    let mut slowest_pass_hold = Duration::ZERO;
    let mut previous_hold = Duration::ZERO;
    let mut total_writer_entries = 0;
    while drained < LANES {
        let writers_before = store.writer_access_call_count();
        // Passes are bounded by page size here; a loaded test machine must not
        // turn the 40 ms production time limit into extra passes.
        let removed = store
            .compact_released_sidekick_journals_with_budget(Duration::from_secs(30))
            .unwrap();
        let writer_entries = store.writer_access_call_count() - writers_before;
        total_writer_entries += writer_entries;
        assert!(removed <= PAGE_SIZE && writer_entries <= 2 * PAGE_SIZE / CHUNK_SIZE + 1);
        let (samples, hold) = writer_totals();
        assert_eq!(samples, total_writer_entries as u64);
        slowest_pass_hold = slowest_pass_hold.max(hold - previous_hold);
        previous_hold = hold;
        drained += removed;
        passes += 1;
        assert!(
            passes <= LANES.div_ceil(PAGE_SIZE) * 6,
            "drained {drained}/{LANES} rows"
        );
    }
    assert_eq!(drained, LANES);
    let checkout = store.take_max_writer_hold_for_rehearsal();
    let (remaining, stub_bytes): (i64, i64) = store.with_read(|conn| conn.query_row(
        "SELECT sum(json_type(s.resume_json,'$.turns') IS NOT NULL),
                sum(CASE WHEN s.session_id LIKE 'b-lane-%' THEN length(s.resume_json)+length(p.progress_json) ELSE 0 END)
         FROM agent_sidekick_task_session s LEFT JOIN agent_sidekick_session_progress p USING (request_id, session_id)", [], |r| Ok((r.get(0)?, r.get(1)?)),
    )).unwrap();
    assert_eq!(remaining, PINNED as i64);
    let stub_bytes = usize::try_from(stub_bytes).unwrap();
    assert_eq!(stub_bytes / LANES, resume_stub().len() + DISPLAY.len());
    assert!(!previous_hold.is_zero());
    println!("sessions={} pinned={PINNED} old_bytes_per_session={} stub_bytes_per_session={} passes={passes} elapsed_ms={} average_writer_hold_per_pass_us={} max_writer_hold_per_pass_us={} max_single_checkout_us={}",
        LANES + PINNED, raw.len() + PROGRESS.len(), stub_bytes / LANES, start.elapsed().as_millis(),
        previous_hold.as_micros() / passes as u128, slowest_pass_hold.as_micros(), checkout.as_micros());
}
