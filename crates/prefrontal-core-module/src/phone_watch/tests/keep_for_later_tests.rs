use super::*;

#[tokio::test]
async fn fleet_status_watch_updates_on_keep_for_later_clear_and_answer() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut rig = Rig::start(handler, head.route_origin_path.clone()).await;
    let state = rig.state();
    let placement: Value = serde_json::from_str(include_str!(
        "../../../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    state
        .store
        .replace_agent_placement(&serde_json::from_value(placement["placement"].clone()).unwrap())
        .unwrap();
    const ASK_ID: &str = "ask-fleet-keep-watch";
    record_user_ask(&state, ASK_ID, "ses_caller");
    let result = state
        .store
        .board_owner_update(
            &RoomIdentity::new("opencode", "ses_caller"),
            &serde_json::from_value(json!({
                "ops":[{"op":"lane","lane":{"title":"Fleet watch","status":"Working","items":[
                    {"text":"Ship","state":"blocked","wait":{"ref":format!("ask:{ASK_ID}")}}
                ]}}],"now":2000
            }))
            .unwrap(),
        )
        .unwrap();
    assert_eq!(result.refused_count, 0, "{result:?}");

    let phone = rig.phone(182).await;
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let assert_lane = |notice: Value, kind, on_user| {
        assert_eq!(notice["kind"], kind);
        let lane = notice["agents"]
            .as_array()
            .unwrap()
            .iter()
            .map(|agent| &agent["board"]["lanes"][0])
            .find(|lane| lane["title"] == "Fleet watch")
            .unwrap_or_else(|| panic!("missing lane: {notice}"));
        assert_eq!(lane["blocked"], 1);
        assert_eq!(lane["onUser"], on_user);
    };
    assert_lane(rig.next(phone, corr).await.notice(), "resync", 1);

    for (note, count) in [(json!("Later"), 0), (Value::Null, 1), (json!("Later"), 0)] {
        let operation = rig
            .send(
                phone,
                "ask.keep_for_later",
                json!({"id":ASK_ID,"note":note}),
            )
            .await;
        assert!(matches!(
            rig.next(phone, operation).await,
            Reply::Response(_)
        ));
        assert_lane(rig.next(phone, corr).await.notice(), "changes", count);
    }

    // Answering clears the keep mark, but the item still has its blocked wait.
    state
        .store
        .persist_answer_by(ASK_ID, "Yes", 5000, None)
        .unwrap();
    assert_lane(rig.next(phone, corr).await.notice(), "changes", 1);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn pending_ask_watch_emits_keep_for_later_and_clear() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    record_user_ask(&state, "ask-keep-watch", "ses_a");
    let phone = rig.phone(182).await;
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");

    let keep = rig
        .send(
            phone,
            "ask.keep_for_later",
            json!({"id":"ask-keep-watch","note":"Waits on the pricing decision."}),
        )
        .await;
    let Reply::Response(keep) = rig.next(phone, keep).await else {
        panic!("keep was refused")
    };
    let kept = rig.next(phone, corr).await.notice();
    assert_eq!(changed_ids(&kept), vec!["ask-keep-watch"]);
    assert_eq!(
        kept["changed"][0]["row"]["kept_for_later"],
        keep["kept_for_later"]
    );
    assert_eq!(
        kept["changed"][0]["row"]["kept_for_later"]["note"],
        "Waits on the pricing decision."
    );

    let clear = rig
        .send(
            phone,
            "ask.keep_for_later",
            json!({"id":"ask-keep-watch","note":null}),
        )
        .await;
    assert!(matches!(rig.next(phone, clear).await, Reply::Response(_)));
    let cleared = rig.next(phone, corr).await.notice();
    assert_eq!(changed_ids(&cleared), vec!["ask-keep-watch"]);
    assert!(cleared["changed"][0]["row"]
        .as_object()
        .unwrap()
        .get("kept_for_later")
        .is_none());
    rig.module.shutdown().await;
}

#[tokio::test]
async fn pending_ask_watch_emits_the_terminal_and_reopened_row() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    state
        .store
        .register_inbox_test_head("head-open-watch", "opencode", "ses_a")
        .unwrap();
    let id = "ask-open-watch";
    record_user_ask(&state, id, "ses_a");
    let phone = rig.phone(182).await;
    let watch = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(phone, watch).await.notice()["kind"], "resync");

    state
        .store
        .persist_answer_by(id, "Earlier answer", 5000, None)
        .unwrap();
    let closed = rig.next(phone, watch).await.notice();
    assert_eq!(changed_ids(&closed), vec![id]);
    assert_eq!(closed["changed"][0]["row"]["reopenable"], true);
    assert_eq!(closed["changed"][0]["row"]["revision"], 1);
    let reopen = rig
        .send(phone, "ask.reopen", json!({"id":id,"revision":1}))
        .await;
    let Reply::Response(opened) = rig.next(phone, reopen).await else {
        panic!("the paired phone could not reopen the ask")
    };
    assert_eq!(opened["revision"], 2);
    let opened_update = rig.next(phone, watch).await.notice();
    assert_eq!(changed_ids(&opened_update), vec![id]);
    let row = &opened_update["changed"][0]["row"];
    assert_eq!(row["revision"], 2);
    assert_eq!(row["previous"], opened["previous"]);
    assert_eq!(row["previous"]["answer"], "Earlier answer");
    rig.module.shutdown().await;
}

#[tokio::test]
async fn pending_ask_watch_replays_clear_of_a_keep_the_journal_never_read() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    // Let the live stream see the mark without letting the journal sample it.
    state
        .store
        .set_journal_config(prefrontal_core_store::change_journal::JournalConfig {
            min_interval: Duration::from_secs(3600),
            retry_after: Duration::from_secs(3600),
            ..Default::default()
        });
    let id = "ask-transient-keep";
    record_user_ask(&state, id, "ses_a");
    let phone = rig.phone(182).await;
    let stream = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(phone, stream).await.notice()["kind"], "resync");
    let journal = state.store.watch_journal(JournalOp::PendingAsks);
    journal.evaluate_now(|_| ()).unwrap();

    let change = |change, at| {
        state
            .store
            .set_ask_keep_for_later_at(
                id,
                change,
                at,
                &prefrontal_core_store::CountdownClock::PLAIN,
            )
            .unwrap()
    };
    use prefrontal_core_store::KeepForLaterChange::{Clear, Keep};
    change(Keep(None), 2_000);
    let kept = rig.next(phone, stream).await.notice();
    assert_eq!(kept["changed"][0]["row"]["kept_for_later"]["at_ms"], 2_000);
    rig.cancel(phone, stream).await;
    change(Clear, 3_000);

    let resumed = rig
        .send(
            phone,
            "ask.watch_pending_for_user",
            json!({"cursor":kept["cursor"]}),
        )
        .await;
    let replayed = rig.next(phone, resumed).await.notice();
    assert_eq!(replayed["kind"], "changes", "{replayed}");
    let row = &replayed["changed"][0]["row"];
    assert_eq!(row["requestID"], id, "{replayed}");
    assert!(row.get("kept_for_later").is_none(), "{replayed}");
    rig.cancel(phone, resumed).await;
}

/// The deadline is on this computer's clock, and a phone's own clock can be minutes off.
#[tokio::test]
async fn a_question_with_a_deadline_says_when_its_record_was_made() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let started = crate::now_ms() as i64;
    for (id, policy) in [
        (
            "ask-deadline",
            json!({"mode": "veto_window", "waitUntil": started + 3_600_000, "effectiveAutonomy": 0.5}),
        ),
        (
            "ask-waits",
            json!({"mode": "block", "effectiveAutonomy": 0.5}),
        ),
    ] {
        let input = serde_json::from_value(json!({
            "requestID": id, "recipientKind": "user", "askerSessionID": "ses_a",
            "question": "Proceed?", "askedAt": started, "silencePolicy": policy,
        }))
        .unwrap();
        AskStore::record(state.store.as_ref(), &input).unwrap();
    }
    let made_now = |row: &Value| {
        let made = row["now_ms"].as_i64().unwrap_or_else(|| panic!("{row}"));
        assert!((started..=crate::now_ms() as i64).contains(&made), "{row}");
    };
    let phone = rig.phone(187).await;
    let read = rig
        .read(phone, "ask.list_pending_for_user", json!({}))
        .await
        .unwrap();
    made_now(&read[0]);
    assert!(read[1].get("now_ms").is_none(), "{read}");
    let ask = rig
        .read(phone, "ask.get", json!({"requestID": "ask-deadline"}))
        .await
        .unwrap();
    made_now(&ask);

    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    rig.next(phone, corr).await.notice();
    state
        .store
        .append_ask_context_with_artifacts("ask-deadline", "More context.", &[], &[], 0, started)
        .unwrap();
    let changed = rig.next(phone, corr).await.notice();
    assert_eq!(changed_ids(&changed), ["ask-deadline"]);
    made_now(&changed["changed"][0]["row"]);
    // The clock alone is no change of the question.
    state.store.clear_auto_proceeded("ask-deadline").unwrap();
    rig.quiet(phone, corr, Duration::from_millis(2200)).await;

    state
        .store
        .persist_answer("ask-deadline", "yes", started + 1)
        .unwrap();
    let closed = rig.next(phone, corr).await.notice();
    let closed = &closed["changed"][0]["row"];
    assert!(closed.get("now_ms").is_none(), "{closed}");
    rig.module.shutdown().await;
}
