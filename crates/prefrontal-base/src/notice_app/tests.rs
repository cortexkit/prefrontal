use super::*;
use prefrontal_core_store::user_notice::NewUserNotice;

fn store() -> (prefrontal_test_support::ScratchDir, AlfonsoCoreStore) {
    let scratch = prefrontal_test_support::ScratchDir::new("notice-app");
    let descriptor = prefrontal_core_store::dev_descriptor(
        "notice-app",
        scratch.join("store.db").to_string_lossy(),
    );
    let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    (scratch, store)
}

#[test]
fn app_notice_words_follow_notice_state_without_changing_old_rows() {
    use prefrontal_core_store::user_notice::{own::samples, UserNoticeSender};
    let (scratch, store) = store();
    let db = rusqlite::Connection::open(scratch.join("store.db")).unwrap();
    let now = samples::NOW;
    let sender = UserNoticeSender {
        kind: "system",
        id: "system",
        subject_agent_id: None,
    };
    let mut keys = std::collections::BTreeMap::new();
    for (index, (case, mut content)) in samples::notice_cases().into_iter().enumerate() {
        let key = format!("fixture:{case}");
        content.key = Some(key.clone());
        let at = now + index as i64;
        let row = store
            .send_user_notice(&sender, Some(&key), || Ok(content), || at)
            .unwrap()
            .unwrap();
        keys.insert(row.id, case);
    }
    db.execute(
        "INSERT INTO user_notice(sender_kind,sender_id,key,title,body,requested_severity,delivered_severity,created_at,updated_at)
         VALUES('system','system','fixture:old','An older notice','Existing English','attention','attention',?1,?1)", [now - 1],
    ).unwrap();
    let old_id = store
        .get_user_notice_by_key("system", "system", "fixture:old")
        .unwrap()
        .unwrap()
        .id;
    keys.insert(old_id, "old-row");
    let list = || super::list(&store, &json!({"limit":200}), now + 60).unwrap();
    let before = list();
    let rows = before["notices"].as_array().unwrap();
    assert_eq!(rows.len(), keys.len());
    let stored_words = |row: &Value| {
        let id = row["id"].as_i64().unwrap();
        let stored = store.get_user_notice(id).unwrap().unwrap();
        assert_eq!(row["title"], stored.title);
        assert_eq!(row.get("words").cloned(), stored.person_words());
        assert_eq!(row.get("words").is_some(), id != old_id);
    };
    for row in rows {
        stored_words(row);
    }
    let samples = rows
        .iter()
        .rev()
        .map(|row| json!({"case":keys[&row["id"].as_i64().unwrap()], "row":row}))
        .collect::<Vec<_>>();
    let dismissed = rows[0]["id"].as_i64().unwrap();
    let resolved = rows[1]["id"].as_i64().unwrap();
    dismiss(&store, &json!({"noticeId":dismissed}), now + 61).unwrap();
    db.execute(
        "UPDATE user_notice SET state='resolved',resolved_at=?1,resolution='It ended.' WHERE id=?2",
        (now + 62, resolved),
    )
    .unwrap();
    let after = list();
    let rows = after["notices"].as_array().unwrap();
    let row = |id| rows.iter().find(|row| row["id"] == id).unwrap();
    assert!(!rows.iter().any(|row| row["id"] == dismissed));
    let dismissed_row = store.get_user_notice(dismissed).unwrap().unwrap();
    assert_eq!(dismissed_row.state, "dismissed");
    assert_eq!(
        dismissed_row.person_words().unwrap(),
        before["notices"][0]["words"]
    );
    assert_eq!(row(resolved)["state"], "resolved");
    assert_eq!(row(resolved)["resolution"], "It ended.");
    stored_words(row(resolved));
    assert_eq!(row(old_id)["body"], "Existing English");
    stored_words(row(old_id));

    if let Some(output) = std::env::var_os("PREFRONTAL_NOTICE_APP_SAMPLE") {
        std::fs::write(
            output,
            format!("{}\n", serde_json::to_string_pretty(&samples).unwrap()),
        )
        .unwrap();
    }
    // The English bodies name times in the zone of the computer that runs this.
    let without_bodies = |samples: Vec<Value>| {
        samples
            .into_iter()
            .map(|mut sample| {
                sample["row"].as_object_mut().unwrap().remove("body");
                sample
            })
            .collect::<Vec<_>>()
    };
    let recorded = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/notice-words-v1/app.json");
    let recorded = serde_json::from_slice(&std::fs::read(recorded).unwrap()).unwrap();
    assert_eq!(without_bodies(samples), without_bodies(recorded));
}

/// One press reads everything that the person could have seen, and nothing newer.
#[test]
fn one_read_covers_every_notice_up_to_the_newest_one_seen() {
    let (_scratch, store) = store();
    let notice = |key: &str, severity: &str, now: i64| {
        store
            .create_user_notice(&NewUserNotice {
                words_json: None,
                sender_kind: "agent".into(),
                sender_id: "head".into(),
                subject_agent_id: Some("head".into()),
                key: Some(key.into()),
                requested_severity: severity.into(),
                delivered_severity: severity.into(),
                rate_limit_mark: "none".into(),
                title: "fixture".into(),
                body: None,
                attachments: None,
                now,
            })
            .unwrap()
            .id
    };
    let old = notice("a:1", "attention", 10);
    let muted = notice("b:1", "info", 20);
    let gone = notice("c:1", "urgent", 20);
    let newer = notice("d:1", "urgent", 21);
    store
        .mute_user_notice(muted, "prefix", "forever", 22)
        .unwrap();
    dismiss(&store, &json!({"noticeId":gone}), 22).unwrap();
    let through = json!({"throughMs":20});
    assert_eq!(
        read(&store, &through, 30).unwrap(),
        json!({"throughMs":20,"readCount":2})
    );
    assert_eq!(read(&store, &through, 31).unwrap()["readCount"], 0);
    let state = |id| store.get_user_notice(id).unwrap().unwrap().state;
    assert_eq!(
        [old, muted, gone, newer].map(state),
        ["read", "read", "dismissed", "unread"]
    );
    for wrong in [
        json!({"throughMs":"20"}),
        json!({"throughMs":20,"noticeId":newer}),
    ] {
        assert_eq!(read(&store, &wrong, 32).unwrap_err().code, "invalid_params");
    }
    assert_eq!(state(newer), "unread");
}

#[test]
fn app_operations_capture_real_handler_samples() {
    let (_scratch, store) = store();
    let row = store
        .create_user_notice(&NewUserNotice {
            words_json: None,
            sender_kind: "agent".into(),
            sender_id: "head".into(),
            subject_agent_id: Some("head".into()),
            key: Some("host:x".into()),
            requested_severity: "attention".into(),
            delivered_severity: "attention".into(),
            rate_limit_mark: "none".into(),
            title: "fixture".into(),
            body: None,
            attachments: None,
            now: 10,
        })
        .unwrap();
    let mut samples = Vec::new();
    for (method, params) in [
        ("notice.list", json!({"limit":0})),
        ("notice.read", json!({"noticeId":row.id})),
        ("notice.read", json!({"noticeId":row.id})),
        (
            "notice.mute",
            json!({"noticeId":row.id,"scope":"prefix","duration":"1d"}),
        ),
        (
            "notice.mute",
            json!({"noticeId":row.id,"scope":"prefix","duration":"1d"}),
        ),
        ("notice.list", json!({"limit":500})),
        ("notice.unmute", json!({"muteId":1})),
        ("notice.unmute", json!({"muteId":1})),
        ("notice.dismiss", json!({"noticeId":row.id})),
        ("notice.dismiss", json!({"noticeId":row.id})),
        ("notice.read", json!({"noticeId":999})),
        (
            "notice.mute",
            json!({"noticeId":row.id,"scope":"unknown","duration":"1d"}),
        ),
        ("notice.list", json!({"cursor":"not-a-cursor"})),
        ("notice.read", json!({"throughMs":10})),
        ("notice.read", json!({"throughMs":"10"})),
    ] {
        let response = match method {
            "notice.list" => list(&store, &params, 20),
            "notice.read" => read(&store, &params, 20),
            "notice.dismiss" => dismiss(&store, &params, 20),
            "notice.mute" => mute(&store, &params, 20),
            "notice.unmute" => unmute(&store, &params),
            _ => panic!("unknown notice sample method {method}"),
        };
        let reply = match response {
            Ok(reply) => json!({"result":reply}),
            Err(error) => json!({"error":{"code":error.code,"message":error.message}}),
        };
        samples.push(json!({"request":{"method":method,"params":params},"reply":reply}));
    }
    assert_eq!(samples[1]["reply"], samples[2]["reply"]);
    assert_eq!(samples[3]["reply"], samples[4]["reply"]);
    assert_eq!(samples[6]["reply"], samples[7]["reply"]);
    assert_eq!(samples[8]["reply"], samples[9]["reply"]);
    assert_eq!(samples[10]["reply"]["error"]["code"], "notice.not_found");
    assert!(samples[0]["reply"]["result"]["notices"][0]
        .get("prefixLabel")
        .is_none());
    assert!(samples[3]["reply"]["result"].get("prefixLabel").is_none());
    assert!(samples[5]["reply"]["result"]["mutes"][0]
        .get("prefixLabel")
        .is_none());
    assert_eq!(samples[11]["reply"]["error"]["code"], "notice.mute_invalid");
    assert_eq!(
        samples[12]["reply"]["error"]["code"],
        "notice.cursor_invalid"
    );
    use prefrontal_core_store::user_notice::{UserNoticeContent, UserNoticeSender};
    let sender = UserNoticeSender {
        kind: "agent",
        id: "head",
        subject_agent_id: Some("head"),
    };
    let send = |key: &str, at: i64| {
        store
            .send_user_notice(
                &sender,
                None,
                || {
                    Ok(UserNoticeContent {
                        words_json: None,
                        title: "fixture".into(),
                        body: None,
                        attachments: None,
                        severity: "attention".into(),
                        key: Some(key.into()),
                    })
                },
                || at,
            )
            .unwrap()
            .unwrap()
    };
    let resolved = send("resolved", 30);
    store
        .resolve_user_notice(
            &sender,
            None,
            Some(resolved.id),
            Some("fixture resolution"),
            || 40,
        )
        .unwrap();
    let params = json!({});
    let resolved_list = list(&store, &params, 40).unwrap();
    assert_eq!(resolved_list["notices"][0]["state"], "resolved");
    assert_eq!(
        resolved_list["notices"][0]["resolution"],
        "fixture resolution"
    );
    samples.push(json!({"request":{"method":"notice.list","params":params},"reply":{"result":resolved_list}}));
    for n in 0..20 {
        send(&format!("daily:{n}"), 100 + n);
    }
    let params = json!({"limit":1});
    let daily_list = list(&store, &params, 120).unwrap();
    assert_eq!(daily_list["notices"][0]["rateLimited"], "daily");
    samples.push(
        json!({"request":{"method":"notice.list","params":params},"reply":{"result":daily_list}}),
    );
    let system = store
        .create_user_notice(&NewUserNotice {
            words_json: None,
            sender_kind: "system".into(),
            sender_id: "system".into(),
            subject_agent_id: None,
            key: Some("exec:task:fixture".into()),
            requested_severity: "attention".into(),
            delivered_severity: "attention".into(),
            rate_limit_mark: "none".into(),
            title: "fixture".into(),
            body: None,
            attachments: None,
            now: 130,
        })
        .unwrap();
    let params = json!({"limit":1});
    let system_list = list(&store, &params, 140).unwrap();
    assert_eq!(system_list["notices"][0]["prefixLabel"], "stuck work");
    samples.push(
        json!({"request":{"method":"notice.list","params":params},"reply":{"result":system_list}}),
    );
    let params = json!({"noticeId":system.id});
    let read = read(&store, &params, 150).unwrap();
    assert_eq!(read, json!({"id":system.id,"state":"read"}));
    samples
        .push(json!({"request":{"method":"notice.read","params":params},"reply":{"result":read}}));
    let params = json!({"noticeId":system.id,"scope":"prefix","duration":"forever"});
    let mute = mute(&store, &params, 160).unwrap();
    assert_eq!(mute["prefixLabel"], "stuck work");
    samples
        .push(json!({"request":{"method":"notice.mute","params":params},"reply":{"result":mute}}));
    let params = json!({"limit":1});
    let muted_list = list(&store, &params, 170).unwrap();
    assert_eq!(muted_list["mutes"][0]["prefixLabel"], "stuck work");
    samples.push(
        json!({"request":{"method":"notice.list","params":params},"reply":{"result":muted_list}}),
    );
    let samples = json!({"consumers":["desktop","phone"],"samples":samples});
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/notice-app-v1/notice-app.json");
    if std::env::var_os("RECORD_NOTICE_APP_SAMPLES").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(
            path,
            format!("{}\n", serde_json::to_string_pretty(&samples).unwrap()),
        )
        .unwrap();
    } else {
        let expected: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(samples, expected);
    }
}

#[test]
fn app_prefix_labels_are_only_for_known_system_prefixes() {
    let (_scratch, store) = store();
    for (kind, key, expected) in [
        ("system", Some("exec:task:1"), Some("stuck work")),
        (
            "system",
            Some("runner:thalamus"),
            Some("messages not reaching a runner"),
        ),
        (
            "system",
            Some("host:provider"),
            Some("messages not reaching an agent's host"),
        ),
        (
            "system",
            Some("host:pi-plugin:session"),
            Some("messages not reaching an agent's host"),
        ),
        (
            "system",
            Some("decision_wait:ask_1"),
            Some("agents waiting for your answer"),
        ),
        ("agent", Some("exec:task:1"), None),
        ("agent", Some("host:provider"), None),
        ("system", Some("unknown:key"), None),
        ("system", None, None),
    ] {
        let notice = store
            .create_user_notice(&NewUserNotice {
                words_json: None,
                sender_kind: kind.into(),
                sender_id: if kind == "system" { "system" } else { "head" }.into(),
                subject_agent_id: None,
                key: key.map(str::to_owned),
                requested_severity: "attention".into(),
                delivered_severity: "attention".into(),
                rate_limit_mark: "none".into(),
                title: "fixture".into(),
                body: None,
                attachments: None,
                now: 10,
            })
            .unwrap();
        let page = list(&store, &json!({}), 20).unwrap();
        let row = page["notices"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == notice.id)
            .unwrap();
        match expected {
            Some(label) => assert_eq!(row["prefixLabel"], label, "{kind} {key:?}"),
            None => assert!(row.get("prefixLabel").is_none(), "{kind} {key:?}"),
        }
    }
}

#[test]
fn app_mute_prefix_labels_are_only_for_known_system_prefixes() {
    for (kind, key, scope, expected) in [
        ("system", Some("exec:task:1"), "prefix", Some("stuck work")),
        (
            "system",
            Some("runner:thalamus"),
            "prefix",
            Some("messages not reaching a runner"),
        ),
        (
            "system",
            Some("host:provider"),
            "prefix",
            Some("messages not reaching an agent's host"),
        ),
        (
            "system",
            Some("decision_wait:ask_1"),
            "prefix",
            Some("agents waiting for your answer"),
        ),
        ("agent", Some("exec:task:1"), "prefix", None),
        ("agent", Some("host:provider"), "prefix", None),
        ("system", Some("unknown:key"), "prefix", None),
        ("agent", None, "sender", None),
    ] {
        let (_scratch, store) = store();
        let notice = store
            .create_user_notice(&NewUserNotice {
                words_json: None,
                sender_kind: kind.into(),
                sender_id: if kind == "system" { "system" } else { "head" }.into(),
                subject_agent_id: None,
                key: key.map(str::to_owned),
                requested_severity: "attention".into(),
                delivered_severity: "attention".into(),
                rate_limit_mark: "none".into(),
                title: "fixture".into(),
                body: None,
                attachments: None,
                now: 10,
            })
            .unwrap();
        let mute = mute(
            &store,
            &json!({"noticeId":notice.id,"scope":scope,"duration":"forever"}),
            20,
        )
        .unwrap();
        dismiss(&store, &json!({"noticeId":notice.id}), 30).unwrap();
        let page = list(&store, &json!({}), 40).unwrap();
        assert_eq!(page["notices"], json!([]));
        assert_eq!(page["mutes"], json!([mute.clone()]));
        for row in [&mute, &page["mutes"][0]] {
            match expected {
                Some(label) => assert_eq!(row["prefixLabel"], label, "{kind} {key:?}"),
                None => assert!(row.get("prefixLabel").is_none(), "{kind} {key:?}"),
            }
        }
        let unmuted = unmute(&store, &json!({"muteId":mute["muteId"]})).unwrap();
        assert_eq!(unmuted, json!({"muteId":mute["muteId"]}));
        let page = list(&store, &json!({}), 60).unwrap();
        assert_eq!(page["mutes"], json!([]));
    }
}

#[test]
fn app_cursor_pages_tied_timestamps_and_rejects_malformed_values() {
    let (_scratch, store) = store();
    for sender in ["head-a", "head-b"] {
        store
            .create_user_notice(&NewUserNotice {
                words_json: None,
                sender_kind: "agent".into(),
                sender_id: sender.into(),
                subject_agent_id: Some(sender.into()),
                key: None,
                requested_severity: "info".into(),
                delivered_severity: "info".into(),
                rate_limit_mark: "none".into(),
                title: "fixture".into(),
                body: None,
                attachments: None,
                now: 10,
            })
            .unwrap();
    }
    let first = list(&store, &json!({"limit":1}), 20).unwrap();
    assert_eq!(first["notices"][0]["senderId"], "head-b");
    let next = list(&store, &json!({"cursor":first["nextCursor"]}), 20).unwrap();
    assert_eq!(next["notices"][0]["senderId"], "head-a");
    assert_eq!(next["nextCursor"], Value::Null);
    for bad in [
        json!(4),
        json!(""),
        json!("e30"),
        json!(URL_SAFE_NO_PAD.encode(b"[\"notice-v1\",1,0]")),
    ] {
        assert_eq!(
            list(&store, &json!({"cursor":bad}), 20).unwrap_err().code,
            "notice.cursor_invalid"
        );
    }
}

/// `notify` accepts bare strings, but app readers expect attachment objects.
/// Every stored form must reach the apps as an object with exactly one locator.
#[test]
fn app_list_serves_every_stored_attachment_form_as_one_locator_object() {
    let (_scratch, store) = store();
    let stored = json!([
        "https://example.com/ci-fixture/actions/runs/1",
        "art_0000006789abcdef",
        "/Users/example/Work/report.md",
        {"url": "https://example.com/page", "title": "Page", "mime": "text/html"},
        {"path": "/Users/example/Work/notes.md", "title": "Notes"},
        {"artifact_id": "art_0000009876543210"},
        {"title": "no locator"},
        "",
        7
    ]);
    store
        .create_user_notice(&NewUserNotice {
            words_json: None,
            sender_kind: "agent".into(),
            sender_id: "head".into(),
            subject_agent_id: Some("head".into()),
            key: Some("fixture:attachments".into()),
            requested_severity: "attention".into(),
            delivered_severity: "attention".into(),
            rate_limit_mark: "none".into(),
            title: "fixture".into(),
            body: None,
            attachments: Some(stored.to_string()),
            now: 10,
        })
        .unwrap();
    let params = json!({});
    let page = list(&store, &params, 20).unwrap();
    assert_eq!(
        page["notices"][0]["attachments"],
        json!([
            {"url": "https://example.com/ci-fixture/actions/runs/1"},
            {"artifact_id": "art_0000006789abcdef"},
            {"path": "/Users/example/Work/report.md"},
            {"url": "https://example.com/page", "title": "Page", "mime": "text/html"},
            {"path": "/Users/example/Work/notes.md", "title": "Notes"},
            {"artifact_id": "art_0000009876543210"}
        ])
    );
    let sample = json!({
        "consumers": ["desktop", "phone"],
        "stored_attachments": stored,
        "request": {"method": "notice.list", "params": params},
        "reply": {"result": page}
    });
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/notice-app-v1/notice-attachments.json");
    if std::env::var_os("RECORD_NOTICE_APP_SAMPLES").is_some() {
        std::fs::write(
            &path,
            format!("{}\n", serde_json::to_string_pretty(&sample).unwrap()),
        )
        .unwrap();
    } else {
        let expected: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(sample, expected);
    }
}
