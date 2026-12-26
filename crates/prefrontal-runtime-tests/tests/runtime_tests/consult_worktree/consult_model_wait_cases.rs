use crate::routing_cooldown::SelectedRoute;
use crate::runtime_tests::consult_worktree::consult::{pause_consult_routing_clock, test_pin_runner};

#[tokio::test(start_paused = true)]
async fn review_model_wait_reselects_the_whole_partial_panel_for_temporary_causes() {
    use crate::routing_wait::RoutingWait;
    for (timed, reserve) in [(true, false), (false, true), (false, false)] {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let mut rt = runtime_with_cooldown_recorder(recorder.clone());
        rt.campaign.consult.use_manual_drives_for_test();
        let (now, clock) = pause_consult_routing_clock(&mut rt);
        let id = "ct-partial-model-wait";
        seed_panel_snapshot(&rt, id, "AUDIT", 3);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET fire_state='ready' WHERE consult_id=?1", [id]).unwrap();
        let reset = now + if reserve { crate::routing_wait::ACCOUNT_WAIT_RECHECK_MS } else { 90_000 };
        let quota = if reserve { "subscription_reserve" } else if timed { "quota_exhausted" } else { "context_too_small" };
        let cooldown = if timed { "cooldown" } else { "missing_capability" };
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(1, Some(json!({
            "code":"size_reduced", "causes":[
                {"model":"mock/quota","reason":quota,"reset_at_ms":timed.then_some(reset + 60_000)},
                {"model":"mock/cooldown","reason":cooldown,"reset_at_ms":timed.then_some(reset)},
            ],
        })))));
        rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
        if !timed && !reserve {
            assert_eq!(rt.store.get_consult(id).unwrap().unwrap().phase, LifecyclePhase::Failed);
            assert!(rt.store.consult_routing_wait(id).unwrap().is_none());
            continue;
        }
        let wait = RoutingWait::from_error_json(rt.store.consult_routing_wait(id).unwrap().as_deref()).unwrap();
        assert_eq!(wait.retry_at, reset);
        assert!(!wait.review_hold.unwrap().owner_notified);
        assert!(rt.store.list_panel_rounds(id).unwrap().is_empty());
        assert!(rt.store.get_consult_snapshot(id).unwrap().unwrap().attempts.is_empty());
        assert!(recorder.chair_select_calls.lock().unwrap().is_empty());
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(selected_panel(3, None)));
        clock.store(reset, Ordering::SeqCst);
        rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
        assert_eq!(policy_width_seats(&rt, id).len(), 3);
        assert!(rt.store.consult_routing_wait(id).unwrap().is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn review_model_wait_rechecks_the_old_budget_instead_of_failing_an_upgraded_review() {
    use crate::routing_wait::RoutingWait;
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let mut rt = runtime_with_cooldown_recorder(recorder.clone());
    rt.campaign.consult.use_manual_drives_for_test();
    let (now, _) = pause_consult_routing_clock(&mut rt);
    let id = "ct-review-wait-upgrade";
    create_runtime_consult(&rt, id, &[]);
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute("UPDATE consult SET fire_state='ready' WHERE consult_id=?1",[id]).unwrap();
    let refusal = crate::routing_cooldown::concurrency_full_tests::selection_error_resetting_at(now + 60_000);
    let legacy = RoutingWait::select(&refusal, now - 1_800_000, now).unwrap();
    assert!(legacy.review_hold.is_none());
    rt.store.defer_consult_routing(id, Some(&legacy.error_json()), Some(legacy.retry_at)).unwrap();
    *recorder.select_result.lock().unwrap() = Some(Err(refusal));
    rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
    assert_eq!(recorder.select_calls.lock().unwrap().len(), 1);
    let hold = RoutingWait::from_error_json(rt.store.consult_routing_wait(id).unwrap().as_deref()).unwrap();
    assert_eq!(hold.deadline, i64::MAX);
    assert_eq!(hold.review_hold.unwrap().started_at_ms, now);
}

#[tokio::test(start_paused = true)]
async fn review_model_wait_rechecks_undated_reserve_only_with_adequate_routes() {
    use cortexkit_role_routing::errors::{Refusal, RefusalCode};
    use crate::routing_wait::{RoutingWait, ACCOUNT_WAIT_RECHECK_MS};
    for adequate in [true, false] {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let mut rt = runtime_with_cooldown_recorder(recorder.clone());
        rt.campaign.consult.use_manual_drives_for_test();
        let (now, clock) = pause_consult_routing_clock(&mut rt);
        let id = "ct-review-wait-reserve";
        create_runtime_consult(&rt, id, &[]);
        rt.store.register_inbox_test_heads_for_parents().unwrap();
        rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute("UPDATE consult SET fire_state='ready' WHERE consult_id=?1",[id]).unwrap();
        let routes = if adequate { json!([{"routeKey":"mock/reserved"}]) } else { json!([]) };
        let refusal = Refusal::with(RefusalCode::NoRoute, "No route meets the request.", &json!({
            "reason":"all_inadequate", "blockingCauses":[{"reason":"subscription_reserve","adequateRoutes":routes}],
        }));
        *recorder.select_result.lock().unwrap() = Some(Err(crate::routing_cooldown::v1_select_refusal_error(&refusal)));
        rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
        let wait = || RoutingWait::from_error_json(rt.store.consult_routing_wait(id).unwrap().as_deref());
        if !adequate {
            assert!(wait().is_none());
            let consult = rt.store.get_consult(id).unwrap().unwrap();
            assert_eq!(consult.phase, LifecyclePhase::Failed);
            assert_eq!(consult.terminal_reason.as_deref(), Some("No route meets the request."));
            continue;
        }
        assert_eq!(wait().unwrap().retry_at, now + ACCOUNT_WAIT_RECHECK_MS);
        assert!(!wait().unwrap().review_hold.unwrap().owner_notified);
        clock.store(now + ACCOUNT_WAIT_RECHECK_MS - 1, Ordering::SeqCst);
        rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
        assert_eq!(recorder.select_calls.lock().unwrap().len(), 1);
        clock.store(now + ACCOUNT_WAIT_RECHECK_MS, Ordering::SeqCst);
        rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
        let second = wait().unwrap();
        assert_eq!(second.retry_at, now + 2 * ACCOUNT_WAIT_RECHECK_MS);
        assert!(second.review_hold.unwrap().owner_notified);
        assert_eq!(recorder.select_calls.lock().unwrap().len(), 2);
        let detail = rt.campaign.consult_runtime_consult_get_query_seam(rt.campaign_ports(), json!({"consultId":id})).unwrap();
        assert!(!detail["routingWaitMessage"].as_str().unwrap().contains("Routing expects the first one"));
    }
}

#[tokio::test(start_paused = true)]
async fn review_model_wait_retries_a_later_chair_when_preferences_change() {
    use cortexkit_role_routing::errors::{NoRouteReason, Refusal};
    let id = "ct-pin-held";
    let old = "anthropic-platform/claude-opus-5-5";
    let new = "mock/second-chair";
    let (mut rt, recorder) = pinned_consult_at_synthesis_with_drive_mode(id, old, true).await;
    let (now, clock) = pause_consult_routing_clock(&mut rt);
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute("UPDATE consult SET fire_state='ready' WHERE consult_id=?1", [id]).unwrap();
    let before = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    let reset = now + 86_400_000;
    recorder.timed_pin_rejections.lock().unwrap().insert(old.into(), ("quota_exhausted".into(), reset));
    *recorder.chair_select_result.lock().unwrap() = Some(Err(crate::routing_cooldown::v1_select_refusal_error(
        &Refusal::no_route(NoRouteReason::QuotaOrCooldown, Some(reset as u64)),
    )));
    rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
    assert!(synthesis_attempts(&rt, id).is_empty());
    assert!(rt.store.consult_routing_wait(id).unwrap().is_some());
    let calls = recorder.chair_select_calls.lock().unwrap().len();
    let pause = "pause-review-chair";
    assert!(rt.store.record_consult_pause(id, pause, "parent", "owner paused the review", now).unwrap());
    clock.store(now + 1_000, Ordering::SeqCst);
    rt.campaign.routing_preferences_changed(rt.campaign_ports(), now + 1_000);
    rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
    assert_eq!(recorder.chair_select_calls.lock().unwrap().len(), calls, "preferences cannot release a pause");
    assert!(rt.store.complete_consult_resume(pause, &[], now + 1_000).unwrap());
    *recorder.chair_select_result.lock().unwrap() = Some(Ok(crate::routing_cooldown::RouteSelectResult {
        selected: SelectedRoute { model: json!(new), route_key: new.into(), capacity_key: new.into(), prompt_params: json!({"runner":test_pin_runner(new)}) },
        decision_id: "replacement-chair".into(), decision_surface: crate::routing_cooldown::DecisionSurface::V1,
    }));
    rt.campaign.routing_preferences_changed(rt.campaign_ports(), now + 1_000);
    rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
    assert_eq!(recorder.chair_select_calls.lock().unwrap().len(), calls + 1);
    assert!(recorder.chair_select_calls.lock().unwrap().last().unwrap().pin.is_none());
    let after = rt.store.get_consult_snapshot(id).unwrap().unwrap();
    assert_eq!(after.member_verdicts, before.member_verdicts);
    let attempts = synthesis_attempts(&rt, id);
    assert_eq!(attempts.len(), 1);
    assert_eq!(frozen_attempt_route_key(&attempts[0]).as_deref(), Some(new));
    assert_eq!(policy_width_meta(&rt, id)["pins"]["synthesizer"]["model"], new);
    assert!(rt.store.consult_routing_wait(id).unwrap().is_none());
}

#[tokio::test(start_paused = true)]
async fn review_model_wait_stops_on_cancel() {
    use cortexkit_role_routing::errors::{NoRouteReason, Refusal};
    let recorder = Arc::new(FakeRouteCooldownRecorder::default());
    let mut rt = runtime_with_cooldown_recorder(recorder.clone());
    rt.campaign.consult.use_manual_drives_for_test();
    let (now, clock) = pause_consult_routing_clock(&mut rt);
    let id = "ct-cancel-model-wait";
    create_runtime_consult(&rt, id, &[]);
    rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap().execute("UPDATE consult SET fire_state='ready' WHERE consult_id=?1",[id]).unwrap();
    let refusal = Refusal::no_route(NoRouteReason::QuotaOrCooldown, Some((now + 90_000) as u64));
    *recorder.select_result.lock().unwrap() = Some(Err(crate::routing_cooldown::v1_select_refusal_error(&refusal)));
    rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
    assert!(rt.store.consult_routing_wait(id).unwrap().is_some());
    let canceled = rt.campaign.athena_cancel_op(rt.owned_campaign_ports(), json!({"consultId":id})).await.unwrap();
    assert_eq!(canceled["state"], "canceled");
    clock.store(now + 86_400_000, Ordering::SeqCst);
    rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
    assert_eq!(recorder.select_calls.lock().unwrap().len(), 1);
    assert_eq!(rt.store.get_consult(id).unwrap().unwrap().terminal_reason.as_deref(), Some("canceled"));
}

#[tokio::test]
async fn review_model_wait_partition_children_share_one_notice_to_the_parent() {
    use cortexkit_role_routing::errors::{Refusal, RefusalCode};
    let id = "ct-partition-review-model-wait";
    let mut rt = seed_partition_parent_awaiting_children(id, 0, partition_refusal_specimen(), &[1, 2]);
    rt.campaign.consult.use_manual_drives_for_test();
    let (now, _) = pause_consult_routing_clock(&mut rt);
    rt.store.register_inbox_test_heads_for_parents().unwrap();
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    let refusal = Refusal::with(RefusalCode::NoRoute, "", &json!({
        "reason":"all_inadequate",
        "blockingCauses":[{"reason":"subscription_reserve","adequateRoutes":[{"routeKey":"mock/reserve","resetAtMs":now + 86_400_000}]}],
    }));
    let error = crate::routing_cooldown::v1_select_refusal_error(&refusal);
    for (number, started) in [(1, now - 60), (2, now)] {
        let child = format!("{id}-p{number}-g0");
        conn.execute("UPDATE consult SET fire_state='ready' WHERE consult_id=?1", [&child]).unwrap();
        let wait = crate::routing_wait::RoutingWait::select_for_review(&error, started, None).unwrap();
        rt.store.defer_consult_routing(&child, Some(&wait.error_json()), Some(wait.retry_at)).unwrap();
        rt.campaign.drive_consult(rt.owned_campaign_ports(), &child).await;
        let stored = rt.store.consult_routing_wait(&child).unwrap().unwrap();
        assert!(crate::routing_wait::RoutingWait::from_error_json(Some(&stored)).unwrap().review_hold.unwrap().owner_notified);
    }
    let parents = conn.query_row("SELECT COUNT(*) FROM inbox_item WHERE family='consult_completion' AND json_extract(source_json,'$.consult_id')=?1", [id], |r| r.get::<_, i64>(0)).unwrap();
    let children = conn.query_row("SELECT COUNT(*) FROM inbox_item WHERE family='consult_completion' AND json_extract(source_json,'$.consult_id') LIKE ?1", [format!("{id}-p%")], |r| r.get::<_, i64>(0)).unwrap();
    assert_eq!((parents, children), (1, 0));
}

/// A seat whose model can't finish, and whose replacement has to wait for a reset, is left
/// out of a round that has an answer without it. Whether its account is limited, its
/// provider refused the prompt or its output limit is used up makes no difference.
#[tokio::test(start_paused = true)]
async fn review_model_wait_fills_a_lost_seat_only_if_the_round_needs_it() {
    let causes = [
        json!({"code":"account_pause_exceeds_deadline"}),
        json!({"code":"provider_refused"}),
        json!({"code":"output_exhausted_without_answer", "recovery":{"action":"reseat"}}),
    ];
    for (cause, enough) in causes.iter().flat_map(|cause| [(cause, false), (cause, true)]) {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        let mut rt = runtime_with_cooldown_recorder(recorder.clone());
        rt.campaign.consult.use_manual_drives_for_test();
        let (now, clock) = pause_consult_routing_clock(&mut rt);
        let id = "ct-mid-round-model-wait";
        let width = if enough { 3 } else { 1 };
        let snapshot = seed_panel_snapshot(&rt, id, "AUDIT", width);
        let mut panel = selected_panel(width, None);
        for member in &mut panel.members {
            member.prompt_params["panel_record"] = json!({"history":[]});
        }
        *recorder.panel_select_result.lock().unwrap() = Some(Ok(panel));
        assert!(rt.campaign.select_and_enter_fanout(rt.owned_campaign_ports(), &snapshot).await.unwrap());
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        rt.campaign.drive_consult_fanout(rt.owned_campaign_ports(), &snapshot).await.unwrap();
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        for seat in policy_width_live_fanout(&snapshot) {
            if member_slot(&seat.subject_key) != Some(2) {
                conn.execute("UPDATE llm_attempt SET state='failed',error_json=?2 WHERE attempt_id=?1",
                    rusqlite::params![seat.attempt_id, cause.to_string()]).unwrap();
            } else {
                reply_policy_width_seat(&rt, &seat);
            }
        }
        conn.execute("UPDATE consult SET fire_state='ready' WHERE consult_id=?1", [id]).unwrap();
        let reset = now + 120_000;
        *recorder.panel_replace_result.lock().unwrap() = Some(Ok((None, json!({"history":[{
            "cause":"no_candidate",
            "detail":{"code":"size_reduced", "causes":[{"model":"mock/new-seat","reason":"quota_exhausted","reset_at_ms":reset}]},
        }]}))));
        rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
        if enough {
            assert_eq!(*recorder.panel_replace_calls.lock().unwrap(), [0, 1], "{cause}: a waiting seat doesn't keep the next one from asking");
            assert_ne!(rt.store.get_consult(id).unwrap().unwrap().phase, LifecyclePhase::Fanout, "{cause}");
            assert!(rt.store.consult_routing_wait(id).unwrap().is_none(), "{cause}");
            continue;
        }
        let raw = rt.store.consult_routing_wait(id).unwrap().unwrap();
        let wait = crate::routing_wait::RoutingWait::from_error_json(Some(&raw)).unwrap();
        assert_eq!(wait.retry_at, reset);
        assert_eq!(rt.store.get_consult(id).unwrap().unwrap().phase, LifecyclePhase::Fanout);
        let mut next = selected_panel(1, None).members.remove(0);
        next.route_key = "mock/new-seat".into();
        *recorder.panel_replace_result.lock().unwrap() = Some(Ok((Some(next), json!({}))));
        clock.store(reset, Ordering::SeqCst);
        rt.campaign.drive_consult(rt.owned_campaign_ports(), id).await;
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        assert!(snapshot.attempts.iter().any(|attempt| attempt.subject_key == "slot0:mock/new-seat"));
        assert!(rt.store.consult_routing_wait(id).unwrap().is_none());
    }
}
