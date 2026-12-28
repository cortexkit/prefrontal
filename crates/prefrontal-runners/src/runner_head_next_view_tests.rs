use super::*;

const START: i64 = 2;

fn waiting_baseline(generation: u64, declares: bool) -> Value {
    let mut baseline = pending(generation).unwrap();
    baseline["baseline"]["pending"]["policy"] = json!("notes_until_rebuild");
    if declares {
        for surface in ["tools", "system_text"] {
            baseline["baseline"]["rungs"][surface]
                .as_array_mut()
                .unwrap()
                .push(json!(cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW));
        }
    }
    baseline
}

fn policy_reply(generation: u64, policy: Policy) -> Result<Value, ErrorBody> {
    Ok(json!({"pending":{"generation":generation,"policy":policy}}))
}

async fn assert_expiry(declares: bool, policy: Policy, mode: &str) {
    let (store, binding) = setup();
    let mut baseline = waiting_baseline(1, declares);
    // Removing a tool keeps the captured system text. Only the tool surface
    // needs to list the next-view policy for this change.
    baseline["baseline"]["rungs"]["system_text"] = json!(["immediately"]);
    let runner = notes_runner(vec![
        accepted(1, Policy::NotesUntilRebuild),
        Ok(baseline.clone()),
        Ok(baseline),
        policy_reply(1, policy),
    ]);
    bootstrap_notes(&store, &binding, &runner).await;
    refresh(
        &store,
        &binding,
        &runner,
        &plan("old", &["a"]),
        None,
        false,
        START,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let wait = PlanWait::from_settings(&json!({}));
    let deadline = START + SIX_HOURS_MS;
    reconcile_pending_plans(&store, &binding, &runner, deadline - 1, wait)
        .await
        .unwrap();
    let view = pending_changes_with_wait(&store, &binding, wait)
        .await
        .unwrap();
    assert_eq!(view["apply_mode"], "free_points");
    assert_eq!(view["next_view_supported"], declares);
    assert_eq!(view["next_view_at_ms"], deadline);
    reconcile_pending_plans(&store, &binding, &runner, deadline, wait)
        .await
        .unwrap();
    // The model was told about this plan before its wait ended, so programs
    // must not fall back to the applied plan's tools now.
    assert_eq!(store.head_program_plan(&binding).unwrap().generation, 1);
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 4);
    assert_eq!(calls[0].1["policy"], "notes_until_rebuild");
    assert_eq!(calls[3].0, "session.refresh_policy");
    assert_eq!(calls[3].1["generation"], 1);
    assert_eq!(calls[3].1["policy"], policy.as_str());
    let view = pending_changes_with_wait(&store, &binding, wait)
        .await
        .unwrap();
    assert_eq!(view["apply_mode"], mode);
    assert_eq!(view["next_view_at_ms"], deadline);
}

#[tokio::test]
async fn expired_wait_uses_next_view_on_declaring_runner() {
    assert_expiry(true, Policy::OnNextView, "next_view").await;
}

#[tokio::test]
async fn expired_wait_uses_next_run_on_older_runner() {
    assert_expiry(false, Policy::Immediately, "next_run").await;
}

#[tokio::test]
async fn zero_wait_selects_the_rung_on_the_first_send() {
    for (declares, expected) in [(true, Policy::OnNextView), (false, Policy::Immediately)] {
        let (store, binding) = setup();
        let mut baseline = waiting_baseline(0, declares);
        baseline["baseline"]["pending"] = Value::Null;
        let runner = notes_runner(vec![Ok(baseline), accepted(1, expected)]);
        bootstrap_notes(&store, &binding, &runner).await;
        refresh_inner(
            &store,
            &binding,
            &runner,
            Some(&plan("old", &["a"])),
            None,
            None,
            false,
            START,
            false,
            false,
            false,
            None,
            None,
            false,
            PlanWait::from_settings(&json!({"plans":{"apply_at_next_view_after_hours":0}})),
            ReplyMode::None,
            None,
        )
        .await
        .unwrap();
        let calls = runner.runner.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, "session.baseline");
        assert_eq!(calls[1].0, "session.refresh");
        assert_eq!(calls[1].1["policy"], expected.as_str());
    }
}

#[tokio::test]
async fn both_touched_surfaces_must_declare_next_view() {
    let (store, binding) = setup();
    let mut baseline = waiting_baseline(1, true);
    baseline["baseline"]["rungs"]["system_text"] = json!(["immediately"]);
    let runner = notes_runner(vec![
        accepted(1, Policy::NotesUntilRebuild),
        Ok(baseline),
        policy_reply(1, Policy::Immediately),
    ]);
    bootstrap_notes(&store, &binding, &runner).await;
    *runner.text.lock().unwrap() = "New instructions.".into();
    refresh(
        &store,
        &binding,
        &runner,
        &plan("old", &["a"]),
        None,
        false,
        START,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    reconcile_pending_plans(
        &store,
        &binding,
        &runner,
        START + SIX_HOURS_MS,
        PlanWait::from_settings(&json!({})),
    )
    .await
    .unwrap();
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[2].0, "session.refresh_policy");
    assert_eq!(calls[2].1["policy"], "immediately");
    let view = pending_changes(&store, &binding).await.unwrap();
    assert_eq!(view["next_view_supported"], false);
}

fn rung_refused() -> Result<Value, ErrorBody> {
    Err(ErrorBody::new(
        "rung_unsupported",
        "runner changed its supported rungs",
    ))
}

#[tokio::test]
async fn expired_wait_falls_back_once_when_the_declared_rung_is_refused() {
    let (store, binding) = setup();
    let baseline = waiting_baseline(1, true);
    let runner = notes_runner(vec![
        accepted(1, Policy::NotesUntilRebuild),
        Ok(baseline.clone()),
        rung_refused(),
        policy_reply(1, Policy::Immediately),
        Ok(baseline),
    ]);
    bootstrap_notes(&store, &binding, &runner).await;
    refresh(
        &store,
        &binding,
        &runner,
        &plan("old", &["a"]),
        None,
        false,
        START,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let wait = PlanWait::from_settings(&json!({}));
    let deadline = START + SIX_HOURS_MS;
    reconcile_pending_plans(&store, &binding, &runner, deadline, wait)
        .await
        .unwrap();
    reconcile_pending_plans(&store, &binding, &runner, deadline + 1, wait)
        .await
        .unwrap();
    let view = pending_changes_with_wait(&store, &binding, wait)
        .await
        .unwrap();
    assert_eq!(view["apply_mode"], "next_run");
    let calls = runner.runner.calls.lock().unwrap();
    let attempts: Vec<_> = calls
        .iter()
        .filter(|(method, _)| method == "session.refresh_policy")
        .map(|(_, params)| params)
        .collect();
    assert_eq!(attempts.len(), 2);
    assert_eq!(
        attempts[0]["policy"],
        cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW
    );
    assert_eq!(attempts[1]["policy"], "immediately");
    assert_eq!(attempts[0]["generation"], attempts[1]["generation"]);
    assert_ne!(attempts[0]["send_id"], attempts[1]["send_id"]);
}

#[tokio::test]
async fn zero_wait_retries_the_refused_rung_on_the_same_generation() {
    let (store, binding) = setup();
    let mut baseline = waiting_baseline(0, true);
    baseline["baseline"]["pending"] = Value::Null;
    let runner = notes_runner(vec![
        Ok(baseline),
        rung_refused(),
        accepted(1, Policy::Immediately),
    ]);
    bootstrap_notes(&store, &binding, &runner).await;
    let wait = PlanWait::AfterMs(0);
    refresh_inner(
        &store,
        &binding,
        &runner,
        Some(&plan("old", &["a"])),
        None,
        None,
        false,
        START,
        false,
        false,
        false,
        None,
        None,
        false,
        wait,
        ReplyMode::None,
        None,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let view = pending_changes_with_wait(&store, &binding, wait)
        .await
        .unwrap();
    assert_eq!(view["apply_mode"], "next_run");
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 3);
    assert_eq!(calls[1].0, "session.refresh");
    assert_eq!(
        calls[1].1["policy"],
        cortexkit_role_llm_runner::rungs::ON_NEXT_VIEW
    );
    assert_eq!(calls[2].0, "session.refresh");
    assert_eq!(calls[2].1["policy"], "immediately");
    assert_eq!(calls[1].1["generation"], calls[2].1["generation"]);
}

#[tokio::test]
async fn disabled_wait_never_promotes_a_waiting_plan() {
    let (store, binding) = setup();
    let runner = notes_runner(vec![
        accepted(1, Policy::NotesUntilRebuild),
        Ok(waiting_baseline(1, true)),
    ]);
    bootstrap_notes(&store, &binding, &runner).await;
    refresh(
        &store,
        &binding,
        &runner,
        &plan("old", &["a"]),
        None,
        false,
        START,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let wait = PlanWait::from_settings(
        &json!({"plans":{"apply_at_next_view":false,"apply_at_next_view_after_hours":0}}),
    );
    reconcile_pending_plans(&store, &binding, &runner, i64::MAX, wait)
        .await
        .unwrap();
    let view = pending_changes_with_wait(&store, &binding, wait)
        .await
        .unwrap();
    assert_eq!(view["apply_mode"], "free_points");
    assert!(view.get("next_view_at_ms").is_none());
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].0, "session.baseline");
}

#[tokio::test]
async fn restart_catches_up_a_superseding_generation_without_sending_twice() {
    let scratch = prefrontal_core_store::ScratchDir::new("head-next-view-restart");
    let descriptor = prefrontal_core_store::dev_descriptor(
        "head-refresh",
        scratch.path().join("core.sqlite").to_string_lossy(),
    );
    let reopen = || prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    let store = reopen();
    let binding = seed_refresh_head(&store);
    let runner = notes_runner(vec![
        accepted(1, Policy::NotesUntilRebuild),
        Ok(waiting_baseline(1, true)),
        accepted(2, Policy::NotesUntilRebuild),
    ]);
    bootstrap_notes(&store, &binding, &runner).await;
    refresh(
        &store,
        &binding,
        &runner,
        &plan("old", &["a"]),
        None,
        false,
        START,
    )
    .await
    .unwrap();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    refresh(
        &store,
        &binding,
        &runner,
        &plan("old", &["a", "c"]),
        None,
        false,
        START + SIX_HOURS_MS - 1,
    )
    .await
    .unwrap();
    drop(store);

    let store = reopen();
    let wait = PlanWait::from_settings(&json!({}));
    let now = START + SIX_HOURS_MS + 1;
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let baseline = waiting_baseline(2, true);
    let runner = notes_runner(vec![
        Ok(baseline.clone()),
        policy_reply(2, Policy::OnNextView),
    ]);
    reconcile_pending_plans(&store, &binding, &runner, now, wait)
        .await
        .unwrap();
    assert_eq!(runner.runner.calls.lock().unwrap()[1].1["generation"], 2);
    drop(store);

    let store = reopen();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let runner = notes_runner(vec![Ok(baseline)]);
    reconcile_pending_plans(&store, &binding, &runner, now + 1, wait)
        .await
        .unwrap();
    let view = pending_changes_with_wait(&store, &binding, wait)
        .await
        .unwrap();
    assert_eq!(view["next_view_at_ms"], START + SIX_HOURS_MS);
    assert_eq!(view["apply_mode"], "next_view");
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].0, "session.baseline");
}

#[tokio::test]
async fn a_session_without_a_later_point_takes_the_change_at_once() {
    let (store, binding) = setup();
    let mut baseline = pending(0).unwrap();
    baseline["baseline"]["pending"] = Value::Null;
    for surface in ["tools", "system_text"] {
        baseline["baseline"]["rungs"][surface] = json!(["immediately"]);
    }
    // The first change goes out before the session's allowed policies have been read.
    let runner = runner(vec![
        rung_refused(),
        Ok(baseline),
        accepted(2, Policy::Immediately),
    ]);
    refresh(&store, &binding, &runner, &binding.plan, None, false, 1)
        .await
        .unwrap();
    let change = plan("old", &["a"]);
    refresh(&store, &binding, &runner, &change, None, false, START)
        .await
        .unwrap_err();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let sent = refresh(&store, &binding, &runner, &change, None, false, START + 1)
        .await
        .unwrap();
    assert_eq!(sent.action, RefreshAction::Sent);

    let calls = runner.calls.lock().unwrap();
    let policies: Vec<_> = calls
        .iter()
        .filter(|(method, _)| method == "session.refresh")
        .map(|(_, params)| params["policy"].clone())
        .collect();
    assert_eq!(policies, [json!("on_prefix_rebuild"), json!("immediately")]);
}
