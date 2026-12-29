fn notice_fixture(state: &CoreState, sender: &str, severity: &str) -> i64 {
    state
        .store
        .create_user_notice(&prefrontal_core_store::user_notice::NewUserNotice {
            words_json: None,
            sender_kind: "agent".into(),
            sender_id: sender.into(),
            subject_agent_id: Some(sender.into()),
            key: None,
            requested_severity: severity.into(),
            delivered_severity: severity.into(),
            rate_limit_mark: "none".into(),
            title: "fixture".into(),
            body: None,
            attachments: None,
            now: now_ms(),
        })
        .unwrap()
        .id
}

#[tokio::test]
async fn say_notice_app_real_handler_samples() {
    use prefrontal_core_store::user_notice::{
        SayNotice, SayNoticeDelivery as Delivery, UserNoticeContent, UserNoticeSender,
    };

    let mut rig = Rig::new().await;
    let state = rig.state();
    let route = rig.phone(183).await;
    let corr = rig.send(route, "notice.watch", json!({})).await;
    let initial = rig.next(route, corr).await.notice();
    assert_eq!(initial["kind"], "resync");
    let sender = UserNoticeSender {
        kind: "agent",
        id: "release-head",
        subject_agent_id: Some("release-head"),
    };
    let now = now_ms();
    let key = Some("release:review");
    let plain = prefrontal_ground::display_tags::plain;
    let content = |text: &str, level: &str, key: Option<&str>| UserNoticeContent {
        words_json: None,
        title: plain(text),
        body: Some(text.to_owned()),
        severity: level.to_owned(),
        key: key.map(str::to_owned),
        attachments: None,
    };
    let tagged = "Report is saved: <LinkCard href=\"https://example.test/reports/7\" title=\"Read the report\" />";
    let mut changes = Vec::new();
    let mut keyed_id = None;
    for (index, (call_key, text, level, deliver, row_key)) in [
        ("say-desktop", "Review is ready", "attention", Delivery::Desktop, key),
        ("say-phone", "Build needs input", "attention", Delivery::Phone, None),
        ("say-info", tagged, "info", Delivery::None, None),
        ("say-update", "Review is ready again", "attention", Delivery::None, key),
    ]
    .into_iter()
    .enumerate()
    {
        let receipt = state
            .store
            .send_say_notice(
                &sender,
                call_key,
                content(text, level, row_key),
                &SayNotice {
                    runner: "runner-example".into(),
                    harness: "harness-example".into(),
                    session_id: "session-example".into(),
                    call_key: call_key.into(),
                    collapse_id: row_key.unwrap_or(call_key).into(),
                    excerpt: plain(text),
                    deliver,
                },
                now + index as i64,
            )
            .unwrap()
            .unwrap();
        if row_key.is_some() {
            assert_eq!(*keyed_id.get_or_insert(receipt.id), receipt.id);
        }
        let change = rig.next(route, corr).await.notice();
        assert_eq!(change["kind"], "changes");
        let row = &change["changed"][0]["row"]["notices"][0];
        assert_eq!(row["id"], receipt.id);
        assert_eq!(row["requestedSeverity"], level);
        assert_eq!(row["body"], plain(text));
        assert_eq!(
            row.get("taggedBody"),
            (text == tagged)
                .then(|| json!({"text": tagged, "dialect": "rich-ui/1"}))
                .as_ref()
        );
        assert_eq!(
            row["message"],
            json!({"runner":"runner-example","harness":"harness-example",
                "sessionId":"session-example","callKey":call_key,"deliver":deliver.as_str()})
        );
        changes.push(change);
    }

    let resolved_text = "Review is complete";
    state
        .store
        .resolve_user_notice(&sender, key, None, Some(resolved_text), || now + 4)
        .unwrap()
        .unwrap();
    let done = rig.next(route, corr).await.notice();
    let page = &done["changed"][0]["row"];
    let resolved = &page["notices"][0];
    assert_eq!(resolved["id"], keyed_id.unwrap());
    assert_eq!(resolved["state"], "resolved");
    assert_eq!(resolved["resolution"], resolved_text);
    assert_eq!(resolved["message"]["callKey"], "say-update");
    let list = rig.read(route, "notice.list", json!({})).await.unwrap();
    assert_eq!(&list, page);
    changes.push(done);

    // A regular notice can reuse the key, but not the preceding say's locator.
    let updated = state
        .store
        .send_user_notice(
            &sender,
            None,
            || Ok(content("Ordinary update", "info", key)),
            || now + 5,
        )
        .unwrap()
        .unwrap();
    assert_eq!(updated.id, keyed_id.unwrap());
    let ordinary = rig.next(route, corr).await.notice();
    let row = &ordinary["changed"][0]["row"]["notices"][0];
    assert_eq!(row["id"], updated.id);
    assert!(row.get("message").is_none());
    let ordinary_list = rig.read(route, "notice.list", json!({})).await.unwrap();
    assert_eq!(&ordinary_list["notices"][0], row);
    rig.cancel(route, corr).await;

    let mut sample = json!({
        "list":{"request":{"method":"notice.list","params":{}},"reply":list},
        "watch":{"request":{"method":"notice.watch","params":{}},"reply":initial,"changes":changes}
    });
    placeholders(&mut sample);
    counters_neutral(&mut sample);
    let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/say-notice-app-v1/say-notice-app.json");
    if std::env::var_os("RECORD_SAY_NOTICE_APP_SAMPLES").is_some() {
        std::fs::write(path, bytes).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(path).unwrap(), bytes);
    }
}

#[tokio::test]
async fn notice_watch_sends_mutes_lapse_and_replays_cursor() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    // Pace the independent journal so it cannot happen to sample the transient
    // mute. The live watch must still replay the later deletion correctly.
    state
        .store
        .set_journal_config(prefrontal_core_store::change_journal::JournalConfig {
            min_interval: Duration::from_secs(3600),
            retry_after: Duration::from_secs(3600),
            ..Default::default()
        });
    let route = rig.phone(170).await;
    let corr = rig.send(route, "notice.watch", json!({})).await;
    let initial = rig.next(route, corr).await.notice();
    assert_eq!(initial["kind"], "resync");
    let id = notice_fixture(&state, "head", "urgent");
    let sent = rig.next(route, corr).await.notice();
    assert_eq!(sent["changed"][0]["row"]["notices"][0]["id"], id);
    let journal = state.store.watch_journal(JournalOp::Notices);
    journal.evaluate_now(|_| ()).unwrap();
    let mute = rig
        .read(
            route,
            "notice.mute",
            json!({"noticeId":id,"scope":"sender","duration":"1d"}),
        )
        .await
        .unwrap();
    let muted = rig.next(route, corr).await.notice();
    assert_eq!(
        muted["changed"][0]["row"]["mutes"][0]["muteId"],
        mute["muteId"]
    );
    assert_eq!(muted["changed"][0]["row"]["notices"][0]["muted"], true);
    let cursor = muted["cursor"].clone();
    rig.cancel(route, corr).await;
    state
        .store
        .delete_expired_user_notices(now_ms() + 2 * 86_400_000)
        .unwrap();
    let resumed = rig
        .send(route, "notice.watch", json!({"cursor":cursor}))
        .await;
    let replayed = rig.next(route, resumed).await.notice();
    assert_eq!(replayed["kind"], "changes");
    assert_eq!(replayed["changed"][0]["row"]["mutes"], json!([]));
    assert_eq!(replayed["changed"][0]["row"]["notices"][0]["muted"], false);
    rig.cancel(route, resumed).await;
}

#[tokio::test]
async fn notice_watch_resume_delivers_wall_clock_mute_expiry() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let route = rig.phone(170).await;
    let id = notice_fixture(&state, "head", "info");
    let expires_at = now_ms() + 5_000;
    state
        .store
        .mute_user_notice(id, "sender", "1d", expires_at - 86_400_000)
        .unwrap();
    let journal = state.store.watch_journal(JournalOp::Notices);
    journal.evaluate_now(|_| ()).unwrap();
    // The first journal sample only sets a replay floor. Advance past it
    // without changing the notice page so the watch issues a replayable cursor.
    seed_room(&state, "rm_r13_notice_cursor");
    let corr = rig.send(route, "notice.watch", json!({})).await;
    let initial = rig.next(route, corr).await.notice();
    assert!(matches!(
        journal
            .evaluate_now(|evaluation| evaluation.replay_for_caller(cursor_seq(&initial), true))
            .unwrap(),
        prefrontal_core_store::change_journal::JournalReplay::Changes(changes) if changes.is_empty()
    ));
    let before = rig.read(route, "notice.list", json!({})).await.unwrap();
    assert_eq!(before["notices"][0]["muted"], true);
    assert_eq!(before["mutes"].as_array().unwrap().len(), 1);
    rig.cancel(route, corr).await;

    // Let the read clock pass the deadline without deleting the mute row.
    while now_ms() <= expires_at {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let after = rig.read(route, "notice.list", json!({})).await.unwrap();
    assert_eq!(after["notices"][0]["muted"], false);
    assert_eq!(after["mutes"], json!([]));
    let resumed = rig
        .send(route, "notice.watch", json!({"cursor": initial["cursor"]}))
        .await;
    let reply = rig.next(route, resumed).await.notice();
    assert!(
        reply["kind"] == "resync" || reply["changed"][0]["row"] == after,
        "resume must either replace the expired mute or ask for a fresh read: {reply}"
    );
    rig.cancel(route, resumed).await;
}

#[tokio::test]
async fn notice_watch_records_keyed_content_prefix_mute_and_dismissal() {
    use prefrontal_core_store::user_notice::own::{OwnNotice, Thing, WorkKind, WorkStuck};
    use prefrontal_core_store::user_notice::{UserNoticeContent, UserNoticeSender};
    let mut rig = Rig::new().await;
    let state = rig.state();
    let route = rig.phone(173).await;
    let corr = rig.send(route, "notice.watch", json!({})).await;
    let initial = rig.next(route, corr).await.notice();
    assert_eq!(initial["kind"], "resync");
    let id = state
        .store
        .send_user_notice(
            &UserNoticeSender {
                kind: "agent",
                id: "head",
                subject_agent_id: Some("head"),
            },
            None,
            || {
                Ok(UserNoticeContent {
                    words_json: None,
                    key: Some("release:sample".into()),
                    title: "fixture".into(),
                    body: Some("fixture body".into()),
                    severity: "attention".into(),
                    attachments: Some(json!([{"url":"https://example.com/notice"}]).to_string()),
                })
            },
            now_ms,
        )
        .unwrap()
        .unwrap()
        .id;
    let sent = rig.next(route, corr).await.notice();
    assert_eq!(sent["kind"], "changes");
    let notice = &sent["changed"][0]["row"]["notices"][0];
    assert_eq!(notice["key"], "release:sample");
    assert!(notice.get("prefixLabel").is_none());
    assert!(notice.get("words").is_none());
    assert_eq!(notice["body"], "fixture body");
    assert_eq!(
        notice["attachments"],
        json!([{"url":"https://example.com/notice"}])
    );
    rig.read(
        route,
        "notice.mute",
        json!({"noticeId":id,"scope":"prefix","duration":"1d"}),
    )
    .await
    .unwrap();
    let muted = rig.next(route, corr).await.notice();
    assert_eq!(muted["kind"], "changes");
    assert_eq!(muted["changed"][0]["row"]["notices"][0]["muted"], true);
    assert_eq!(muted["changed"][0]["row"]["mutes"][0]["prefix"], "release");
    assert!(muted["changed"][0]["row"]["mutes"][0]
        .get("prefixLabel")
        .is_none());
    rig.read(route, "notice.dismiss", json!({"noticeId":id}))
        .await
        .unwrap();
    let dismissed = rig.next(route, corr).await.notice();
    assert_eq!(dismissed["kind"], "changes");
    assert_eq!(dismissed["changed"][0]["row"]["notices"], json!([]));
    assert_eq!(
        dismissed["changed"][0]["row"]["mutes"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let stuck = WorkStuck { fonso: Thing::new("head", "Head"), kind: WorkKind::Worker, stuck: 60_000 }.content();
    let system_notice = state
        .store
        .create_user_notice(&prefrontal_core_store::user_notice::NewUserNotice {
            words_json: stuck.words_json,
            sender_kind: "system".into(),
            sender_id: "system".into(),
            subject_agent_id: None,
            key: Some("exec:task:fixture".into()),
            requested_severity: "attention".into(),
            delivered_severity: "attention".into(),
            rate_limit_mark: "none".into(),
            title: stuck.title,
            body: stuck.body,
            attachments: None,
            now: now_ms(),
        })
        .unwrap();
    let system = rig.next(route, corr).await.notice();
    assert_eq!(system["kind"], "changes");
    assert_eq!(system["changed"][0]["row"]["notices"][0]["words"]["title"]["code"], "work_stuck");
    assert_eq!(
        system["changed"][0]["row"]["notices"][0]["prefixLabel"],
        "stuck work"
    );
    rig.read(
        route,
        "notice.mute",
        json!({"noticeId":system_notice.id,"scope":"prefix","duration":"1d"}),
    )
    .await
    .unwrap();
    let system_muted = rig.next(route, corr).await.notice();
    assert_eq!(system_muted["kind"], "changes");
    let mutes = system_muted["changed"][0]["row"]["mutes"]
        .as_array()
        .unwrap();
    assert_eq!(mutes.len(), 2);
    for mute in mutes {
        match mute["senderKind"].as_str().unwrap() {
            "system" => assert_eq!(mute["prefixLabel"], "stuck work"),
            "agent" => assert!(mute.get("prefixLabel").is_none()),
            kind => panic!("unexpected sender kind: {kind}"),
        }
    }
    rig.read(
        route,
        "notice.dismiss",
        json!({"noticeId":system_notice.id}),
    )
    .await
    .unwrap();
    let system_dismissed = rig.next(route, corr).await.notice();
    assert_eq!(system_dismissed["kind"], "changes");
    assert_eq!(system_dismissed["changed"][0]["row"]["notices"], json!([]));
    assert_eq!(system_dismissed["changed"][0]["row"]["mutes"], json!(mutes));
    let removed_mute = mutes[0]["muteId"].clone();
    let mut sample = json!({"consumers":["desktop","phone"],"request":{"method":"notice.watch","params":{}},"reply":initial,"changes":[sent,muted,dismissed,system,system_muted,system_dismissed]});
    placeholders(&mut sample);
    counters_neutral(&mut sample);
    for reply in sample["changes"].as_array_mut().unwrap() {
        for changed in reply["changed"].as_array_mut().unwrap() {
            for mute in changed["row"]["mutes"].as_array_mut().unwrap() {
                mute["until"] = json!(PLACEHOLDER_TIME + 86_400_000);
            }
        }
    }
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/notice-app-v1/notice-watch.json");
    if std::env::var_os("RECORD_NOTICE_APP_SAMPLES").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            path,
            format!("{}\n", serde_json::to_string_pretty(&sample).unwrap()),
        )
        .unwrap();
    } else {
        let expected: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(sample, expected);
    }
    rig.cancel(route, corr).await;
    let unmuted = rig.read(route, "notice.unmute", json!({"muteId":removed_mute})).await.unwrap();
    assert_eq!(unmuted["muteId"], removed_mute);
    let list = rig.read(route, "notice.list", json!({})).await.unwrap();
    let remaining = list["mutes"].as_array().unwrap();
    assert_eq!(remaining.len(), 1);
    assert_ne!(remaining[0]["muteId"], removed_mute);
}

#[tokio::test]
async fn notice_app_admits_only_operator_routes() {
    let mut rig = Rig::new().await;
    let route = rig.other_module(171).await;
    for method in [
        "notice.list",
        "notice.read",
        "notice.dismiss",
        "notice.mute",
        "notice.unmute",
        "notice.watch",
    ] {
        let corr = rig
            .send(
                route,
                method,
                json!({"noticeId":1,"muteId":1,"scope":"sender","duration":"1d"}),
            )
            .await;
        assert_eq!(
            rig.next(route, corr).await.error(),
            "operator_route_required",
            "{method}"
        );
    }
}

#[tokio::test]
async fn notice_fleet_watch_counts_follow_delivered_unread_predicate() {
    use prefrontal_core_store::user_notice::{UserNoticeContent, UserNoticeSender};
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut rig = Rig::start(handler, head.route_origin_path.clone()).await;
    let state = rig.state();
    let fixture: Value = serde_json::from_str(include_str!(
        "../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    state
        .store
        .replace_agent_placement(&serde_json::from_value(fixture["placement"].clone()).unwrap())
        .unwrap();
    let agent = board_agent(&state);
    let route = rig.phone(172).await;
    let corr = rig.send(route, "fleet.status_watch", json!({})).await;
    let initial = rig.next(route, corr).await.notice();
    assert_eq!(initial["unreadNoticeCount"], 0);
    assert_eq!(initial["agents"][0]["unreadNoticeCount"], 0);
    let send = |key: &str, severity: &str| {
        state
            .store
            .send_user_notice(
                &UserNoticeSender {
                    kind: "agent",
                    id: &agent,
                    subject_agent_id: Some(&agent),
                },
                None,
                || {
                    Ok(UserNoticeContent {
                        words_json: None,
                        title: "fixture".into(),
                        body: None,
                        attachments: None,
                        severity: severity.into(),
                        key: Some(key.into()),
                    })
                },
                now_ms,
            )
            .unwrap()
            .unwrap()
    };
    send("urgent", "urgent");
    let plus = rig.next(route, corr).await.notice();
    assert_eq!(plus["unreadNoticeCount"], 1);
    assert_eq!(plus["agents"][0]["unreadNoticeCount"], 1);
    send("info", "info");
    let daily = notice_fixture(&state, &agent, "info");
    let mut daily_row = state.store.get_user_notice(daily).unwrap().unwrap();
    daily_row.requested_severity = "urgent".into();
    daily_row.rate_limit_mark = "daily".into();
    state.store.save_user_notice(&daily_row).unwrap();
    rig.quiet(route, corr, Duration::from_millis(700)).await;
    send("urgent", "info");
    let minus = rig.next(route, corr).await.notice();
    assert_eq!(minus["unreadNoticeCount"], 0);
    assert_eq!(minus["agents"][0]["unreadNoticeCount"], 0);
    let raised = send("info", "urgent");
    assert_eq!(rig.next(route, corr).await.notice()["unreadNoticeCount"], 1);
    send("info", "urgent");
    state
        .store
        .mute_user_notice(raised.id, "sender", "forever", now_ms())
        .unwrap();
    rig.quiet(route, corr, Duration::from_millis(700)).await;
    rig.read(route, "notice.read", json!({"noticeId":raised.id}))
        .await
        .unwrap();
    assert_eq!(rig.next(route, corr).await.notice()["unreadNoticeCount"], 0);
    state
        .store
        .resolve_user_notice(
            &UserNoticeSender {
                kind: "agent",
                id: &agent,
                subject_agent_id: Some(&agent),
            },
            None,
            Some(raised.id),
            None,
            now_ms,
        )
        .unwrap();
    rig.read(route, "notice.read", json!({"noticeId":raised.id}))
        .await
        .unwrap();
    rig.quiet(route, corr, Duration::from_millis(700)).await;
    state
        .store
        .create_user_notice(&prefrontal_core_store::user_notice::NewUserNotice {
            words_json: None,
            sender_kind: "system".into(),
            sender_id: "system".into(),
            subject_agent_id: None,
            key: Some("host:outage".into()),
            requested_severity: "urgent".into(),
            delivered_severity: "urgent".into(),
            rate_limit_mark: "none".into(),
            title: "fixture".into(),
            body: None,
            attachments: None,
            now: now_ms(),
        })
        .unwrap();
    let system = rig.next(route, corr).await.notice();
    assert_eq!(system["unreadNoticeCount"], 1);
    assert_eq!(system["agents"], json!([]));
    let mut sample = json!({"consumers":["desktop","phone"],"request":{"method":"fleet.status_watch","params":{}},"replies":[initial,plus,minus,system]});
    placeholders(&mut sample);
    counters_neutral(&mut sample);
    let sample_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/notice-app-v1/notice-fleet-watch.json");
    if std::env::var_os("RECORD_NOTICE_APP_SAMPLES").is_some() {
        std::fs::create_dir_all(sample_path.parent().unwrap()).unwrap();
        std::fs::write(
            sample_path,
            format!("{}\n", serde_json::to_string_pretty(&sample).unwrap()),
        )
        .unwrap();
    } else {
        let expected: Value = serde_json::from_slice(&std::fs::read(sample_path).unwrap()).unwrap();
        assert_eq!(sample, expected);
    }
    rig.cancel(route, corr).await;
}

#[tokio::test]
async fn flow_notice_watch_real_handler_sample() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let conn = rusqlite::Connection::open(rig.root.join("store.sqlite")).unwrap();
    let route = rig.phone(178).await;
    let corr = rig.send(route, "notice.watch", json!({})).await;
    let initial = rig.next(route, corr).await.notice();
    assert_eq!(initial["kind"], "resync");
    conn.execute_batch("INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('flow_notice_local','local','local'); INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('ag_flow_author','TEST','test','assistant',1,1);").unwrap();
    let manifest = json!({"id":"flow-watch","version":1,"title":"Nightly build check","audience":{"kind":"agent","id":"ag_flow_author"},"sinks":[{"kind":"notice","severity_max":"attention"}]}).to_string();
    let hash = prefrontal_core_store::flow_install::code_hash("return 1;", &manifest);
    conn.execute("INSERT INTO flow_package(package,version,code_hash,manifest_json,registered_at_ms) VALUES('nightly-watch',1,?1,?2,1)", rusqlite::params![hash,manifest]).unwrap();
    conn.execute_batch("INSERT INTO flow_template_instance(flow_id,template,version,agent_id,expires_at,seq,state) VALUES('flow-watch','nightly-watch',1,'ag_flow_author',9999999999999,1,'live')").unwrap();
    let sent = prefrontal_core_module::flow_sinks::dispatch_test_as(&state.store, &Default::default(), Some("reserved:basal"), prefrontal_core_module::flow_notice::SEND,
        json!({"stamp":{"flow_id":"flow-watch","flow_version":1,"code_hash":hash},"title":"Nightly build failed on main","body":"The release build stopped at the link step.","severity":"attention","key":"watch:key","clientId":"watch:send:1"}), now_ms() as u64, Some("ag_flow_author")).unwrap();
    let changed = rig.next(route, corr).await.notice();
    let row = &changed["changed"][0]["row"]["notices"][0];
    assert_eq!(row["id"], sent["id"]);
    assert_eq!(row["senderKind"], "flow");
    assert_eq!(row["senderId"], "flow-watch");
    assert_eq!(row["subjectAgentId"], "ag_flow_author");
    let mut sample = json!({"consumers":["desktop","phone"],"request":{"method":"notice.watch","params":{}},"reply":initial,"changes":[changed]});
    placeholders(&mut sample);
    counters_neutral(&mut sample);
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/flow-notice-v1/notice-watch.json");
    if std::env::var_os("RECORD_FLOW_NOTICE_SAMPLES").is_some() {
        std::fs::write(&path, format!("{}\n",serde_json::to_string_pretty(&sample).unwrap())).unwrap();
    } else {
        let expected: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(sample, expected);
    }
    rig.cancel(route,corr).await;
}

#[tokio::test]
async fn module_notice_management_admission_and_watch_sample() {
    use prefrontal_core_module::module_notice::{POST, RESOLVE};
    let mut rig = Rig::new().await;
    let state = rig.state();
    let params = json!({"title":"Test iPhone registered a new approval key","severity":"attention","key":"consent-key:phone","client_id":"registration-1"});
    let other = rig.bind(180, "module", "other", Principal::Reserved { module_id:"basal".into() }, None).await;
    let unverified = rig.unauthenticated(181).await;
    let direct = rig.spoofed_phone(182).await;
    for route in [other, unverified, direct] {
        let mut spoof = params.clone(); spoof["principal"] = json!("reserved:callosum");
        for method in [POST, RESOLVE] {
            assert_eq!(rig.read(route, method, spoof.clone()).await.unwrap_err(), "notice.module_principal_refused");
        }
    }
    assert!(state.store.list_user_notices_for_sender("module", "reserved:callosum", 100).unwrap().is_empty());
    let route = rig.phone(179).await;
    let corr = rig.send(route, "notice.watch", json!({})).await;
    let initial = rig.next(route, corr).await.notice();
    assert_eq!(initial["kind"], "resync");
    let sent = rig.read(route, POST, params).await.unwrap();
    let changed = rig.next(route, corr).await.notice();
    let row = &changed["changed"][0]["row"]["notices"][0];
    assert_eq!(row["id"], sent["id"]);
    assert_eq!(row["senderKind"], "module");
    assert_eq!(row["senderId"], "reserved:callosum");
    assert_eq!(row["senderName"], "Connected Devices");
    rig.read(route, "notice.mute", json!({"noticeId":sent["id"],"scope":"sender","duration":"forever"})).await.unwrap();
    let muted = rig.next(route, corr).await.notice();
    assert_eq!(muted["changed"][0]["row"]["mutes"][0]["senderKind"], "module");
    rig.read(route, RESOLVE, json!({"key":"consent-key:phone"})).await.unwrap();
    let resolved = rig.next(route, corr).await.notice();
    assert_eq!(resolved["changed"][0]["row"]["notices"][0]["state"], "resolved");
    let mut sample = json!({"request":{"method":"notice.watch","params":{}},"reply":initial,"changes":[changed,muted,resolved]});
    placeholders(&mut sample);
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/module-notice-v1/notice-watch.json");
    if std::env::var_os("RECORD_MODULE_NOTICE_SAMPLES").is_some() {
        std::fs::write(&path, format!("{}\n",serde_json::to_string_pretty(&sample).unwrap())).unwrap();
    } else {
        let expected: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(sample, expected);
    }
    rig.cancel(route,corr).await;
}
