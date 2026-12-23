use super::*;

#[tokio::test]
async fn board_versions_watch_only_reads_for_board_inputs_and_coalesces_bursts() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut rig = Rig::start(handler, head.route_origin_path).await;
    let state = rig.state();
    let store = &state.store;
    let agent = board_agent(&state);
    let other = RoomIdentity::new("opencode", "ses_unwatched");
    store
        .seed_board_agent_for_tests(
            "ag_unwatched",
            &other,
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    let phone = rig.phone(50).await;
    store.set_store_timing_enabled_for_test(true);
    let calls = || store.store_timing_call_count_for_test("board.versions_watch");
    let corr = rig
        .send(phone, "board.versions_watch", json!({"agentIds": [agent]}))
        .await;
    let full = rig.next(phone, corr).await.notice();
    let initial = calls();
    assert!(initial > 0, "the counter must see the initial watch read");

    rig.quiet(phone, corr, Duration::from_millis(2200)).await;
    let quiet = calls() - initial;

    // Spread the unrelated commits over 2.4 seconds. They're for a session
    // without a board, so none of them needs a board read.
    for index in 0..6 {
        record_user_ask(&state, &format!("ask-other-{index}"), "ses_other");
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    rig.quiet(phone, corr, Duration::from_millis(1200)).await;
    let unrelated = calls() - initial - quiet;

    let checked = calls();
    store.board_owner_post(&other, &serde_json::from_value(json!({"lane":"status","kind":"status","blockId":"status.main","props":{"text":"Unwatched"},"sendId":"unwatched"})).unwrap()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while calls() == checked {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the unwatched generation wakes the probe");
    rig.quiet(phone, corr, Duration::from_millis(100)).await;
    // Another agent's board change costs one generation lookup, not a board evaluation.
    assert_eq!(calls() - checked, 1);

    let before_burst = calls();
    let post = |index| {
        store
            .board_owner_post(
                &RoomIdentity::new("opencode", "ses_caller"),
                &serde_json::from_value(json!({
                    "lane": "status", "kind":"status", "blockId":"status.main",
                    "props":{"text":format!("Status {index}")},
                    "sendId": format!("watch-burst-{index}")
                }))
                .unwrap(),
            )
            .unwrap();
    };
    for index in 0..4 {
        post(index);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let hint = rig.next(phone, corr).await.notice();
    let extra_hint = rig
        .next_within(phone, corr, Duration::from_millis(2200))
        .await;
    let relevant = calls() - before_burst;
    assert_eq!(
        (quiet, unrelated, relevant),
        // The burst uses one generation probe and two native board reads.
        (0, 0, 3),
        "store calls while quiet, after unrelated commits, and for one changed-board evaluation"
    );
    assert!(
        extra_hint.is_none(),
        "one hint for the burst, got {extra_hint:?}"
    );
    let read = rig
        .read(phone, "board.versions", json!({"agentIds": [agent]}))
        .await
        .unwrap();
    assert_ne!(hint["boards"][0]["version"], full["boards"][0]["version"]);
    assert_eq!(hint["boards"][0]["version"], read["boards"][0]["version"]);
    rig.module.shutdown().await;
}
