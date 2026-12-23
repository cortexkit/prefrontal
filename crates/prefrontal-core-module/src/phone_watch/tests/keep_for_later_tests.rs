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
