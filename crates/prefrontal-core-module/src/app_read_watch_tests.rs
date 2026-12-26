use prefrontal_core_store::{
    content_watch_fixtures as content_fx, work_graph_fixtures as graph_fx,
};

const APP_READ_WATCHES: [WatchOp; 3] = [
    WatchOp::WorkGraph,
    WatchOp::ArtifactList,
    WatchOp::ReviewList,
];

include!("released_here_vectors_tests.rs");
include!("agent_probe_vectors_tests.rs");
include!("persona_list_watch_tests.rs");

fn app_watch_params(op: WatchOp) -> Value {
    match op {
        WatchOp::WorkGraph => json!({"id":"ct_watch"}),
        WatchOp::PersonaList => json!({}),
        _ => {
            json!({"workspaceId":"watch-workspace", "projectId":"watch-project", "agentId":content_fx::AGENT})
        }
    }
}

fn seed_app_reads(state: &CoreState) {
    state
        .manager
        .set_work_view_clock_for_tests(graph_fx::T + 1000);
    graph_fx::seed_wide_consult(&state.store, "ct_watch", 1).unwrap();
    content_fx::seed(&state.store).unwrap();
    content_fx::insert(&state.store, 1, content_fx::AGENT, "First document").unwrap();
}

fn change_app_read(state: &CoreState, op: WatchOp, step: i64) {
    if op == WatchOp::WorkGraph {
        let graph = state
            .manager
            .work_graph_op(app_watch_params(op), None)
            .unwrap();
        let attempt = graph["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find_map(|n| n["id"].as_str().unwrap().strip_prefix("attempt:"))
            .unwrap();
        graph_fx::settle_attempt(&state.store, attempt, graph_fx::T + step).unwrap();
    } else {
        content_fx::rename(&state.store, 1, &format!("Document revision {step}")).unwrap();
    }
}

fn assert_snapshot(frame: &Value, read: &Value) {
    use sha2::{Digest, Sha256};
    assert!(
        read.get("frame").is_none(),
        "the read has no frame discriminator"
    );
    assert_eq!(frame["frame"], "snapshot");
    assert_eq!(encode(&frame["body"]), encode(read));
    assert_eq!(
        frame["digest"],
        format!("{:x}", Sha256::digest(encode(read)))
    );
    assert_eq!(frame.as_object().unwrap().len(), 3);
}

fn encoded_snapshot(read: &Value) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let digest = format!("{:x}", Sha256::digest(encode(read)));
    encode(&json!({"frame": "snapshot", "digest": digest, "body": read}))
}

fn app_vector(op: WatchOp, case: &str, sample: Value) {
    let root =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/app-read-watch-v1");
    let path = root.join(format!("{}-{case}.json", op.method()));
    if std::env::var_os("UPDATE_APP_READ_WATCH_VECTORS").is_some() {
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(
            &path,
            format!("{}\n", serde_json::to_string_pretty(&sample).unwrap()),
        )
        .unwrap();
    } else {
        let pinned: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(
            sample,
            pinned,
            "{} drifted from the real handler",
            path.display()
        );
    }
}

#[tokio::test]
async fn app_read_watches_snapshot_then_changed_read_and_unrelated_rows_are_quiet() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    seed_app_reads(&state);
    let phone = rig.phone(180).await;
    for (index, op) in APP_READ_WATCHES.into_iter().enumerate() {
        let params = app_watch_params(op);
        let read = rig
            .read(phone, op.read_method(), params.clone())
            .await
            .unwrap();
        let corr = rig.send(phone, op.method(), params.clone()).await;
        let Reply::Notice(initial, bytes) = rig.next(phone, corr).await else {
            panic!("expected initial snapshot");
        };
        assert_eq!(bytes, encoded_snapshot(&read));
        assert_snapshot(&initial, &read);
        // The same watched tables change, but only another subject's rows do.
        if op == WatchOp::WorkGraph {
            graph_fx::seed_wide_consult(&state.store, "ct_unrelated", 1).unwrap();
        } else {
            content_fx::insert(
                &state.store,
                index + 2,
                content_fx::OTHER_AGENT,
                "Other document",
            )
            .unwrap();
        }
        rig.quiet(phone, corr, Duration::from_millis(1150)).await;
        change_app_read(&state, op, index as i64 + 20);
        let changed = rig.next(phone, corr).await.notice();
        let fresh = rig
            .read(phone, op.read_method(), params.clone())
            .await
            .unwrap();
        assert_snapshot(&changed, &fresh);
        assert_ne!(initial["digest"], changed["digest"]);
        app_vector(
            op,
            "snapshot",
            json!({
                "request":{"method":op.method(),"params":params},
                "read":read,"snapshot":initial,"changedRead":fresh,"changed":changed,
            }),
        );
        rig.cancel(phone, corr).await;
        assert!(matches!(rig.next(phone, corr).await, Reply::End));
    }
    assert_eq!(rig.handler.inner.phone_watches.open_count(), 0);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn app_read_watches_coalesce_commits_and_never_emit_twice_per_second() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    seed_app_reads(&state);
    let phone = rig.phone(181).await;
    for op in APP_READ_WATCHES {
        let params = app_watch_params(op);
        let corr = rig.send(phone, op.method(), params.clone()).await;
        rig.next(phone, corr).await.notice();
        let mut last = Instant::now();
        for burst in 0..2 {
            for step in 0..20 {
                change_app_read(&state, op, 100 + burst * 20 + step);
            }
            let changed = rig.next(phone, corr).await.notice();
            let floor = if op == WatchOp::WorkGraph {
                Duration::from_millis(2950)
            } else {
                Duration::from_millis(950)
            };
            assert!(last.elapsed() >= floor, "{op:?} emitted too fast");
            last = Instant::now();
            let fresh = rig
                .read(phone, op.read_method(), params.clone())
                .await
                .unwrap();
            assert_snapshot(&changed, &fresh);
        }
        rig.quiet(phone, corr, Duration::from_millis(1150)).await;
        rig.cancel(phone, corr).await;
        assert!(matches!(rig.next(phone, corr).await, Reply::End));
    }
    rig.module.shutdown().await;
}

/// Commits to shared tables (task progress, heartbeats, intents) land several
/// times a second across the fleet. For a commit that touches none of the
/// watched graph's rows, the work graph watch reads its input token and skips
/// the rebuild, which would re-read every node. When the graph did change, the
/// rebuild starts from the rows that came with the token.
#[tokio::test]
async fn work_graph_watch_does_not_rebuild_for_commits_outside_its_graph() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    state
        .manager
        .set_work_view_clock_for_tests(graph_fx::T + 100_000);
    graph_fx::seed_campaign(&state.store).unwrap();
    state
        .store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO manager_task (background_task_id,parent_session_id,parent_directory,task_state,
                    status_snapshot,time_created,time_updated,session_id,substrate)
                 VALUES ('bg_elsewhere','ses-elsewhere','/w','running','running',1,1,'ses-elsewhere-worker','broca')",
                [],
            )
        })
        .unwrap();
    let label = WatchOp::WorkGraph.method();
    let reads = || state.store.store_timing_call_count_for_test(label);
    let phone = rig.phone(193).await;
    let before = reads();
    let corr = rig
        .send(phone, label, json!({"id": graph_fx::CAMPAIGN}))
        .await;
    rig.next(phone, corr).await.notice();
    let one_build = reads() - before;
    // Let the first evaluation's pacing window pass before counting.
    tokio::time::sleep(Duration::from_millis(3100)).await;
    let before = reads();
    for tick in 0..10 {
        state
            .store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE manager_task SET progress_json=json_object('tick',?1),time_updated=?1
                     WHERE background_task_id='bg_elsewhere'",
                    [tick],
                )
            })
            .unwrap();
        tokio::time::sleep(Duration::from_millis(700)).await;
    }
    rig.quiet(phone, corr, Duration::from_millis(3200)).await;
    let rebuild_reads = reads() - before;
    assert!(
        rebuild_reads < one_build,
        "10 commits to a task outside the graph cost {rebuild_reads} graph reads; one full build is {one_build}"
    );

    let before = reads();
    state
        .store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE manager_task SET task_state='completed',status_snapshot='completed'
                 WHERE background_task_id='bg_wg_s2b'",
                [],
            )
        })
        .unwrap();
    let changed = rig
        .next_within(phone, corr, Duration::from_secs(9))
        .await
        .expect("a change to the graph's own task rebuilds it")
        .notice();
    let watch_reads = reads() - before;
    let probe = "one_shot_graph";
    let fresh = prefrontal_core::write_ledger::with_store_label(probe.to_owned(), || {
        state
            .manager
            .work_graph_op(json!({"id": graph_fx::CAMPAIGN}), None)
    })
    .unwrap();
    assert_snapshot(&changed, &fresh);
    assert_eq!(
        watch_reads,
        state.store.store_timing_call_count_for_test(probe),
        "the watch read the graph's rows once, with the token"
    );
    rig.cancel(phone, corr).await;
    assert!(matches!(rig.next(phone, corr).await, Reply::End));
    rig.module.shutdown().await;
}

#[tokio::test]
async fn work_graph_watch_retries_after_an_unrelated_task_wake() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    graph_fx::seed_campaign(&state.store).unwrap();
    state.manager.set_work_view_clock_for_tests(graph_fx::T + 100_000);
    state.store.with_board_write_for_test(|conn| conn.execute(
        "INSERT INTO manager_task (background_task_id,parent_session_id,parent_directory,task_state,
           status_snapshot,time_created,time_updated,session_id,substrate)
         VALUES ('bg_elsewhere','ses-elsewhere','/w','running','running',1,1,'ses-elsewhere-worker','broca')",
        [],
    )).unwrap();
    let phone = rig.phone(194).await;
    let method = WatchOp::WorkGraph.method();
    let params = json!({"id": graph_fx::CAMPAIGN});
    let corr = rig.send(phone, method, params.clone()).await;
    let initial = rig.next(phone, corr).await.notice();
    let token = state.store.work_graph_input(graph_fx::CAMPAIGN).unwrap().token.unwrap();
    let reads = || state.store.store_timing_call_count_for_test(method);
    let before = reads();

    // SQLite's numeric bounds admit a REAL, but the demand reader requires an INTEGER.
    // The owner-amendment transaction also bumps the work item, which wakes the watch.
    state.store.with_board_write_for_test(|conn| conn.execute_batch(
        "INSERT INTO work_slice_owner_demand(item_id,iq,owner_session,updated_at,revision)
           VALUES('wi:ct_wg_campaign:0:s1',1.5,'head-wg',1,1);
         UPDATE work_items SET state_version=state_version+1,updated_at=updated_at+1
           WHERE id='wi:ct_wg_campaign:0:s1';",
    )).unwrap();
    let probe = "r11_graph_failing_read";
    let failed = prefrontal_core::write_ledger::with_store_label(probe.to_owned(), || {
        state.manager.work_graph_op(params.clone(), None)
    }).unwrap_err();
    assert_eq!(failed.code, "store_error", "{failed:?}");
    let failing_reads = state.store.store_timing_call_count_for_test(probe);
    assert!(failing_reads > 0);
    tokio::time::timeout(Duration::from_secs(8), async {
        // Wait for the watch to finish its failed build, whose first read, the
        // graph's rows, comes with the input token.
        while reads() < before + failing_reads {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("the watch should attempt to rebuild from the demand change");

    // Repair the stored demand without notifying the watch, as if the storage failure cleared on its own.
    raw_sql(&rig, "UPDATE work_slice_owner_demand SET iq=52 WHERE item_id='wi:ct_wg_campaign:0:s1';");
    state.store.with_board_write_for_test(|conn| conn.execute(
        "UPDATE manager_task SET time_updated=2 WHERE background_task_id='bg_elsewhere'", [],
    )).unwrap();
    assert_eq!(state.store.work_graph_input(graph_fx::CAMPAIGN).unwrap().token, Some(token));
    let fresh = state.manager.work_graph_op(params, None).unwrap();
    assert_ne!(initial["body"]["version"], fresh["version"]);
    let updated = rig.next_within(phone, corr, Duration::from_secs(9)).await
        .expect("an unrelated task wake must not cancel the retry of the changed graph").notice();
    assert_snapshot(&updated, &fresh);
    rig.module.shutdown().await;
}

fn assert_hint(bytes: &[u8], read: &Value) {
    use sha2::{Digest, Sha256};
    assert!(encode(read).len() > NOTICE_BOUND);
    assert!(read.get("frame").is_none());
    let digest = format!("{:x}", Sha256::digest(encode(read)));
    let expected = encode(&json!({"frame":"hint", "digest":digest}));
    assert_eq!(bytes, expected);
    assert!(bytes.len() <= NOTICE_BOUND);
    let unexpected_wrap = |_, _: &str| panic!("must not build an oversized snapshot");
    assert_eq!(
        graph_gate::snapshot_frame_with(read, None, unexpected_wrap),
        Some((digest.clone(), expected)),
    );
    assert!(graph_gate::snapshot_frame_with(read, Some(&digest), unexpected_wrap).is_none());
}

#[tokio::test]
async fn app_read_watches_oversize_initial_and_changed_answers_use_digest_hints() {
    for op in APP_READ_WATCHES {
        let mut rig = Rig::new().await;
        let state = rig.state();
        state
            .manager
            .set_work_view_clock_for_tests(graph_fx::T + 1000);
        if op == WatchOp::WorkGraph {
            graph_fx::seed_wide_consult(&state.store, "ct_watch", 1000).unwrap();
        } else {
            content_fx::seed(&state.store).unwrap();
            content_fx::insert(
                &state.store,
                1,
                content_fx::AGENT,
                &"x".repeat(NOTICE_BOUND + 1),
            )
            .unwrap();
        }
        let phone = rig.phone(182).await;
        let params = app_watch_params(op);
        let read = rig
            .read(phone, op.read_method(), params.clone())
            .await
            .unwrap();
        let corr = rig.send(phone, op.method(), params.clone()).await;
        let Reply::Notice(initial, bytes) = rig.next(phone, corr).await else {
            panic!("expected initial hint");
        };
        assert_hint(&bytes, &read);
        if op == WatchOp::WorkGraph {
            change_app_read(&state, op, 5000);
        } else {
            content_fx::rename(&state.store, 1, &"y".repeat(NOTICE_BOUND + 1)).unwrap();
        }
        let Reply::Notice(changed, bytes) = rig.next(phone, corr).await else {
            panic!("expected changed hint");
        };
        let fresh = rig
            .read(phone, op.read_method(), params.clone())
            .await
            .unwrap();
        assert_hint(&bytes, &fresh);
        assert_ne!(initial["digest"], changed["digest"]);
        // Touch the same row without changing its bytes; a hint is not a poll.
        if op == WatchOp::WorkGraph {
            change_app_read(&state, op, 5000);
        } else {
            content_fx::rename(&state.store, 1, &"y".repeat(NOTICE_BOUND + 1)).unwrap();
        }
        rig.quiet(phone, corr, Duration::from_millis(1150)).await;
        app_vector(
            op,
            "hint",
            json!({
                "request":{"method":op.method(),"params":params},
                "readBytes":encode(&read).len(),"hint":initial,
                "changedReadBytes":encode(&fresh).len(),"changedHint":changed,
            }),
        );
        if op != WatchOp::WorkGraph {
            content_fx::rename(&state.store, 1, "Small again").unwrap();
            let recovered = rig.next(phone, corr).await.notice();
            let fresh = rig.read(phone, op.read_method(), params).await.unwrap();
            assert_snapshot(&recovered, &fresh);
        }
        rig.cancel(phone, corr).await;
        assert!(matches!(rig.next(phone, corr).await, Reply::End));
        rig.module.shutdown().await;
    }
}

#[tokio::test]
async fn app_read_watches_admit_exactly_the_reads_callers_and_keep_list_cursors() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut rig = Rig::start(handler, head.route_origin_path.clone()).await;
    seed_app_reads(&rig.state());
    let phone = rig.phone(183).await;
    let desktop = rig
        .desktop(184)
        .await;
    let spoofed = rig.spoofed_phone(185).await;
    let agent = rig
        .bind(186, "opencode", "watch-agent", Principal::Direct, None)
        .await;
    let head_route = rig
        .bind(
            187,
            "opencode",
            "ses_caller",
            Principal::Direct,
            head.scope.clone(),
        )
        .await;
    let module = rig
        .bind(
            188,
            "ck-desktop",
            "module",
            Principal::Reserved {
                module_id: "basal".into(),
            },
            None,
        )
        .await;
    let unverified = rig.unauthenticated(189).await;
    for route in [
        phone, desktop, spoofed, agent, head_route, module, unverified,
    ] {
        for op in APP_READ_WATCHES.into_iter().chain([WatchOp::PersonaList]) {
            let params = app_watch_params(op);
            let read = read_outcome(&mut rig, route, op.read_method(), params.clone()).await;
            let watch = watch_outcome(&mut rig, route, op.method(), params).await;
            assert_eq!(watch, read, "{route:?} {op:?}");
            if route == spoofed || route == head_route || route == module || route == unverified {
                assert_ne!(watch, "admitted", "{op:?} admitted a refused caller");
            }
        }
    }
    content_fx::insert(&rig.state().store, 2, content_fx::AGENT, "Second document").unwrap();
    for op in [WatchOp::ArtifactList, WatchOp::ReviewList] {
        let mut params = app_watch_params(op);
        params["limit"] = json!(1);
        let first = rig
            .read(phone, op.read_method(), params.clone())
            .await
            .unwrap();
        assert!(first["nextCursor"].is_string());
        params["cursor"] = first["nextCursor"].clone();
        let page = rig
            .read(phone, op.read_method(), params.clone())
            .await
            .unwrap();
        assert_ne!(first, page);
        let corr = rig.send(phone, op.method(), params.clone()).await;
        assert_snapshot(&rig.next(phone, corr).await.notice(), &page);
        rig.cancel(phone, corr).await;
        assert!(matches!(rig.next(phone, corr).await, Reply::End));
        params["callerOperatorAuthenticated"] = json!(true);
        assert_eq!(
            watch_outcome(&mut rig, spoofed, op.method(), params.clone()).await,
            read_outcome(&mut rig, spoofed, op.read_method(), params).await
        );
    }
    rig.module.shutdown().await;
}

#[tokio::test]
async fn app_read_watches_end_on_subject_refusal_and_core_shutdown() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    seed_app_reads(&state);
    graph_fx::seed_wide_consult(&state.store, "ct_disappears", 0).unwrap();
    let phone = rig.phone(190).await;
    let params = json!({"id":"ct_disappears"});
    let graph = rig
        .send(phone, WatchOp::WorkGraph.method(), params.clone())
        .await;
    rig.next(phone, graph).await.notice();
    graph_fx::remove_empty_consult(&state.store, "ct_disappears").unwrap();
    let expected = rig
        .read(phone, WatchOp::WorkGraph.read_method(), params)
        .await
        .unwrap_err();
    assert_eq!(rig.next(phone, graph).await.error(), expected);
    let review = rig
        .send(
            phone,
            WatchOp::ReviewList.method(),
            app_watch_params(WatchOp::ReviewList),
        )
        .await;
    rig.next(phone, review).await.notice();
    content_fx::remove_artifact(&state.store, 1).unwrap();
    assert_eq!(rig.next(phone, review).await.error(), "invalid_subject");
    let mut requests = Vec::new();
    for op in APP_READ_WATCHES {
        let mut params = app_watch_params(op);
        if op == WatchOp::ReviewList {
            params["agentId"] = json!(content_fx::OTHER_AGENT);
        }
        let corr = rig.send(phone, op.method(), params).await;
        rig.next(phone, corr).await.notice();
        requests.push(corr);
    }
    rig.handler.inner.phone_watches.end_all();
    for corr in requests {
        assert!(matches!(rig.next(phone, corr).await, Reply::End));
    }
    assert_eq!(rig.handler.inner.phone_watches.open_count(), 0);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn app_read_watch_inputs_cover_consult_campaign_and_content_reads() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    seed_app_reads(&state);
    graph_fx::seed_campaign(&state.store).unwrap();
    let phone = rig.phone(191).await;
    for (op, params) in [
        (WatchOp::WorkGraph, app_watch_params(WatchOp::WorkGraph)),
        (WatchOp::WorkGraph, json!({"id":graph_fx::CAMPAIGN})),
        (
            WatchOp::ArtifactList,
            app_watch_params(WatchOp::ArtifactList),
        ),
        (WatchOp::ReviewList, app_watch_params(WatchOp::ReviewList)),
    ] {
        let allowed = op
            .input_tables()
            .unwrap()
            .into_iter()
            .map(str::to_string)
            .collect();
        let outside = reads_outside(
            &mut rig,
            phone,
            op.read_method(),
            &params,
            &allowed,
            &|_| {},
        )
        .await;
        assert!(outside.is_empty(), "{op:?} {params}: {outside:?}");
    }
    rig.module.shutdown().await;
}

#[test]
fn app_read_watch_vectors_have_exact_coverage_and_checksums() {
    use sha2::{Digest, Sha256};
    let root =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/app-read-watch-v1");
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    let mut listed = BTreeSet::new();
    for line in sums.lines() {
        let (digest, path) = line.split_once("  ").unwrap();
        assert!(listed.insert(path.to_string()), "duplicate checksum");
        let body = std::fs::read(root.join(path)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(body)), digest, "{path}");
    }
    let expected: BTreeSet<String> = APP_READ_WATCHES
        .into_iter()
        .chain([WatchOp::PersonaList])
        .flat_map(|op| ["snapshot", "hint"].map(move |case| format!("{}-{case}.json", op.method())))
        .chain([format!("{}-refused.json", WatchOp::PersonaList.method())])
        .collect();
    assert_eq!(listed, expected);
}

fn presence_watch_vectors(files: BTreeMap<&str, Value>) {
    use sha2::{Digest, Sha256};
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/bus-rows-v1/presence.delivery_watch");
    let update = std::env::var_os("UPDATE_PRESENCE_DELIVERY_WATCH_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, sample) in files {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap()).into_bytes();
        if update {
            std::fs::write(root.join(name), &bytes).unwrap();
        }
        assert_eq!(std::fs::read(root.join(name)).unwrap(), bytes, "{name}");
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}

#[tokio::test]
async fn presence_delivery_watch_vectors_follow_current_read_and_coalesce_at_window_close() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let op = WatchOp::PresenceDelivery;
    let desktop = rig
        .desktop(190)
        .await;
    let record = |kind, id: &str, deliver, at| {
        state
            .store
            .record_presence_delivery(kind, id, "agent-head", deliver, at, None)
            .unwrap();
    };
    record("card", "card-one", "desktop", 1000);
    record("card", "card-two", "phone", 2000);
    let params = json!({"kind":"card", "ids":["card-one","missing","card-two","card-one"]});
    let read = rig
        .read(desktop, op.read_method(), params.clone())
        .await
        .unwrap();
    assert_eq!(
        read,
        json!({"deliveries":[
            {"id":"card-one","deliver":"desktop","decided_at_ms":1000},
            {"id":"card-two","deliver":"phone","decided_at_ms":2000},
        ]})
    );
    // Every read of the watch comes after this moment, and each one at least a
    // second after the one before. Frames may arrive late on a busy computer, so
    // only this start, never the time between two frames, tells the window.
    let started = Instant::now();
    let corr = rig.send(desktop, op.method(), params.clone()).await;
    let initial = rig.next(desktop, corr).await.notice();
    assert_snapshot(&initial, &read);
    let mut latest = None;
    for (windows, at) in [(1, 3000), (2, 4000)] {
        record("card", "card-one", "phone", at - 1);
        record("card", "card-one", "none", at);
        // One notice for both, with the last state, and without a further commit.
        let changed = rig.next(desktop, corr).await.notice();
        assert!(started.elapsed() >= Duration::from_secs(windows));
        let fresh = rig
            .read(desktop, op.read_method(), params.clone())
            .await
            .unwrap();
        assert_eq!(fresh["deliveries"][0]["decided_at_ms"], at);
        assert_eq!(fresh["deliveries"][0]["deliver"], "none");
        assert_snapshot(&changed, &fresh);
        latest = Some((fresh, changed));
    }
    let (fresh, changed) = latest.unwrap();
    let mut files = BTreeMap::new();
    files.insert(
        "snapshot.json",
        json!({
            "request":{"method":op.method(),"params":params},
            "read":read,"snapshot":initial,"changedRead":fresh,"changed":changed,
        }),
    );
    record("card", "unrelated", "phone", 5000);
    record("ask", "card-one", "phone", 5000);
    record("card", "card-one", "none", 4000);
    rig.quiet(desktop, corr, Duration::from_millis(1150)).await;
    rig.cancel(desktop, corr).await;
    assert!(matches!(rig.next(desktop, corr).await, Reply::End));

    let id = "x".repeat(NOTICE_BOUND + 1);
    record("notice", &id, "desktop", 1000);
    let params = json!({"kind":"notice", "ids":[id]});
    let read = rig
        .read(desktop, op.read_method(), params.clone())
        .await
        .unwrap();
    let corr = rig.send(desktop, op.method(), params.clone()).await;
    let Reply::Notice(initial, bytes) = rig.next(desktop, corr).await else {
        panic!("expected initial hint");
    };
    assert_hint(&bytes, &read);
    record("notice", &id, "phone", 2000);
    let Reply::Notice(changed, bytes) = rig.next(desktop, corr).await else {
        panic!("expected changed hint");
    };
    let fresh = rig
        .read(desktop, op.read_method(), params.clone())
        .await
        .unwrap();
    assert_hint(&bytes, &fresh);
    assert_ne!(initial["digest"], changed["digest"]);
    files.insert(
        "hint.json",
        json!({
            "fixture":{"kind":"notice","id":{"repeat":"x","count":NOTICE_BOUND + 1}},
            "readBytes":encode(&read).len(),"hint":initial,
            "changedReadBytes":encode(&fresh).len(),"changedHint":changed,
        }),
    );
    record("notice", &id, "phone", 2000);
    rig.quiet(desktop, corr, Duration::from_millis(1150)).await;
    rig.cancel(desktop, corr).await;
    assert!(matches!(rig.next(desktop, corr).await, Reply::End));
    presence_watch_vectors(files);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn presence_delivery_watch_admits_only_read_callers_and_validates_before_first_frame() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut rig = Rig::start(handler, head.route_origin_path.clone()).await;
    let op = WatchOp::PresenceDelivery;
    let desktop = rig
        .desktop(191)
        .await;
    let phone = rig.phone(192).await;
    let module = rig
        .bind(
            193,
            "ck-desktop",
            "ckdesk-install",
            Principal::Reserved {
                module_id: "basal".into(),
            },
            None,
        )
        .await;
    let scoped = rig
        .bind(
            194,
            "opencode",
            "ses_caller",
            Principal::Direct,
            head.scope.clone(),
        )
        .await;
    let spoofed = rig.spoofed_phone(195).await;
    let unauthenticated = rig.unauthenticated(196).await;
    let valid = json!({"kind":"card","ids":[]});
    for (route, admitted) in [
        (desktop, true),
        (phone, true),
        (module, false),
        (scoped, false),
        (spoofed, false),
        (unauthenticated, false),
    ] {
        let expected = read_outcome(&mut rig, route, op.read_method(), valid.clone()).await;
        assert_eq!(expected == "admitted", admitted);
        if route == module {
            assert_eq!(expected, "operator_route_required");
        }
        assert_eq!(
            watch_outcome(&mut rig, route, op.method(), valid.clone()).await,
            expected
        );
    }
    for kind in ["card", "ask", "mention", "notice", "notice_summary"] {
        let params = json!({"kind":kind,"ids":vec!["missing"; 100]});
        let corr = rig.send(desktop, op.method(), params).await;
        assert_snapshot(
            &rig.next(desktop, corr).await.notice(),
            &json!({"deliveries":[]}),
        );
        rig.cancel(desktop, corr).await;
        assert!(matches!(rig.next(desktop, corr).await, Reply::End));
    }
    for params in [
        json!({}),
        json!(null),
        json!({"kind":"other","ids":[]}),
        json!({"kind":"card","ids":[1]}),
        json!({"kind":"card","ids":vec!["id";101]}),
        json!({"kind":"card","ids":[],"cursor":"unexpected"}),
    ] {
        let expected = read_outcome(&mut rig, desktop, op.read_method(), params.clone()).await;
        assert_eq!(expected, "invalid_request");
        let corr = rig.send(desktop, op.method(), params).await;
        assert_eq!(rig.next(desktop, corr).await.error(), expected);
        assert_eq!(rig.handler.inner.phone_watches.open_count(), 0);
    }
    rig.module.shutdown().await;
}

#[test]
fn presence_delivery_watch_frame_limit_includes_the_snapshot_wrapper() {
    let answer = |id: String| {
        json!({"deliveries":[{
            "id":id,"deliver":"desktop","decided_at_ms":1000,"escaped":"雪\n\"\\",
        }]})
    };
    let overhead = encoded_snapshot(&answer(String::new())).len();
    let fits = answer("x".repeat(NOTICE_BOUND - overhead));
    let (digest, exact) = snapshot_frame(fits.clone(), None).unwrap();
    assert_eq!(exact.len(), 196_608);
    assert_eq!(exact, encoded_snapshot(&fits));
    let unexpected_wrap = |_, _: &str| panic!("must not build an unchanged or oversized snapshot");
    assert!(graph_gate::snapshot_frame_with(&fits, Some(&digest), unexpected_wrap).is_none());
    let oversized = answer("x".repeat(NOTICE_BOUND - overhead + 1));
    assert!(encode(&oversized).len() < NOTICE_BOUND);
    let (_, hint) = graph_gate::snapshot_frame_with(&oversized, Some(&digest), unexpected_wrap)
        .unwrap();
    use sha2::{Digest, Sha256};
    assert_eq!(
        hint,
        encode(&json!({"frame":"hint","digest":format!("{:x}", Sha256::digest(encode(&oversized)))}))
    );
}

/// The stamped desktop can open the phone's pending-asks and room-list watches.
#[tokio::test]
async fn stamped_desktop_opens_the_phone_watches_and_unstamped_routes_do_not() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let desktop = rig.desktop(81).await;
    let unstamped = rig
        .bind(83, "ck-desktop", "ckdesk-install", Principal::Direct, None)
        .await;
    let corr = rig
        .send(desktop, "ask.watch_pending_for_user", json!({}))
        .await;
    let resync = rig.next(desktop, corr).await.notice();
    assert_eq!(resync["kind"], "resync", "{resync}");
    record_user_ask(&state, "ask-desk-watch", "ses_a");
    let changes = rig.next(desktop, corr).await.notice();
    assert_eq!(changes["kind"], "changes", "{changes}");
    assert_eq!(changes["ids"], json!(["ask-desk-watch"]), "{changes}");
    rig.cancel(desktop, corr).await;
    let module = crate::desktop_operator_vectors::bind(
        &mut rig.module,
        82,
        Principal::Reserved { module_id: "basal".into() },
    ).await;
    for watch in ["ask.watch_pending_for_user", "rooms.watch_for_user"] {
        for route in [module, unstamped] {
            let outcome = watch_outcome(&mut rig, route, watch, json!({})).await;
            assert_ne!(outcome, "admitted", "{watch}");
        }
        assert_eq!(
            watch_outcome(&mut rig, desktop, watch, json!({})).await,
            "admitted",
            "{watch}"
        );
    }
    rig.module.shutdown().await;
}
