use super::*;

fn reserve_plan(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    id: &str,
    plan: &Value,
    policy: Policy,
    now: i64,
) -> (PreparedPlan, i64) {
    let plan = PreparedPlan::new(id, plan).unwrap();
    let generation = reserve_test(
        store,
        binding,
        &plan,
        JournalEntry {
            request: Some(SavedRequest {
                flush: Some(false),
                ..SavedRequest::default()
            }),
            policy: Some(policy),
            original_send_policy: Some(policy),
            requested_at_ms: Some(now),
            ..JournalEntry::default()
        },
        None,
        None,
        now,
    );
    (plan, generation)
}

fn ack(
    store: &AlfonsoCoreStore,
    binding: &RunnerHeadBinding,
    generation: i64,
    outcome: Outcome,
    plan: Option<&PreparedPlan>,
    now: i64,
) -> bool {
    store
        .acknowledge_typed_runner_head_refresh(
            binding,
            generation,
            Acknowledgement {
                outcome,
                reply: None,
                refused_runner_capabilities: None,
                accepted_plan: plan,
                head_change: None,
            },
            now,
        )
        .unwrap()
}

#[tokio::test]
async fn status_golden_mixed_conversion_pending_and_in_flight() {
    let scratch = prefrontal_core_store::ScratchDir::new("head-status-cutover");
    let path = scratch.path().join("core.sqlite");
    let (store, binding) = setup_with_conversion(scratch, false);
    for (agent, conversion) in [("blocked", "blocked"), ("working", "in_progress")] {
        store
            .register_inbox_test_head(agent, "opencode", agent)
            .unwrap();
        store
            .record_runner_head_plan(
                &RunnerHeadBinding {
                    agent_id: agent.into(),
                    native_session: agent.into(),
                    ..binding.clone()
                },
                1,
            )
            .unwrap();
        rusqlite::Connection::open(&path).unwrap().execute("INSERT INTO runner_head_conversion_state (agent_id,state,runner_module,harness,native_session) VALUES (?1,?2,'runner','opencode',?1)", [agent, conversion]).unwrap();
    }
    let (_, one) = reserve_plan(
        &store,
        &binding,
        "p1",
        &plan("old", &["other"]),
        Policy::OnPrefixRebuild,
        11,
    );
    assert!(ack(&store, &binding, one, Outcome::Refused, None, 11));
    let (p2, two) = reserve_plan(
        &store,
        &binding,
        "p2",
        &plan("old", &["a", "c"]),
        Policy::OnPrefixRebuild,
        12,
    );
    assert!(ack(&store, &binding, two, Outcome::Accepted, Some(&p2), 12));
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let mut newest = plan("old", &["a", "d"]);
    newest["system_text_items"] = json!([{"provider":"new-text"}]);
    reserve_plan(&store, &binding, "p3", &newest, Policy::Immediately, 13);
    let blank = |agent, conversion| {
        json!({"agent_id":agent,"conversion":conversion,"applied_generation":null,
        "accepted_generation":null,"pending_generation":null,"in_flight_generation":null,"pending_policy":null,
        "wait_age_ms":null,"wait_cause":null,"failure":null,"applied_plan_unknown":false})
    };
    let head = json!({"agent_id":"head","conversion":"converted","applied_generation":0,
        "accepted_generation":2,"pending_generation":2,"in_flight_generation":3,"pending_policy":"on_prefix_rebuild",
        "wait_age_ms":null,"wait_cause":null,"failure":null,"applied_plan_unknown":false});
    assert_eq!(
        status(&store, json!({}), 20).unwrap(),
        json!({"agents":[blank("blocked", "blocked"), head, blank("working", "in_progress")]})
    );
    let detail = status(&store, json!({"agent_id":"head","history_limit":1}), 20).unwrap();
    assert_eq!(
        detail,
        json!({"agent":head,"tool_diff":{"added":["d"],"removed":["b"]},
        "text_diff":{"added":["new-text"],"removed":["provider"]},"provider_issues":[],"provider_removals":[],
        "history":[{"generation":2,"outcome":"accepted","policy":"on_prefix_rebuild","requested_at_ms":12,
            "deferred_at_ms":null,"plan_identity":"p2","body_pruned":false}], "next_before":2})
    );
    let last = status(
        &store,
        json!({"agent_id":"head","history_before":2,"history_limit":1}),
        20,
    )
    .unwrap();
    assert_eq!(
        last["history"],
        json!([{"generation":1,"outcome":"refused","policy":"on_prefix_rebuild","requested_at_ms":11,
        "deferred_at_ms":null,"plan_identity":"p1","body_pruned":true}])
    );
    assert!(last["next_before"].is_null());
    for (agent, code, message) in [
        (
            "blocked",
            "runner_head_conversion_blocked",
            crate::runner_head_refresh::pass::CONVERSION_BLOCKED,
        ),
        (
            "working",
            "runner_head_conversion_in_progress",
            crate::runner_head_refresh::pass::CONVERSION_IN_PROGRESS,
        ),
        (
            "missing",
            "runner_head_not_adopted",
            crate::runner_head_refresh::typed_status::NOT_ADOPTED,
        ),
    ] {
        let refusal = status(&store, json!({"agent_id":agent}), 20).unwrap_err();
        assert_eq!(
            (refusal.code.as_str(), refusal.message.as_str()),
            (code, message)
        );
    }
    assert!(
        scope_parking::run_automatic::<()>(&store, "blocked", async {
            panic!("blocked head must not refresh")
        })
        .await
        .unwrap()
        .is_none()
    );
    let findings = diagnostics(&std::sync::Arc::new(store), 20);
    let blocked = findings["findings"]
        .as_array()
        .unwrap()
        .iter()
        .find(|f| f["check"] == "runner_head_conversion_blocked")
        .unwrap();
    assert_eq!(blocked["samples"], json!([{"agent_id":"blocked"}]));
}

#[tokio::test]
async fn higher_baseline_supersedes_unknown_and_late_ack_cannot_publish() {
    let (store, binding) = setup();
    let next = plan("old", &["a", "c"]);
    let (prepared, generation) = reserve_plan(
        &store,
        &binding,
        "reserved",
        &next,
        Policy::OnPrefixRebuild,
        2,
    );
    assert!(ack(
        &store,
        &binding,
        generation,
        Outcome::Superseded,
        None,
        2
    ));
    // A late reply for a superseded request cannot change the binding or the outcome.
    assert!(!ack(
        &store,
        &binding,
        generation,
        Outcome::Accepted,
        Some(&prepared),
        3
    ));
    let (_, unknown) = reserve_plan(
        &store,
        &binding,
        "reserved",
        &next,
        Policy::OnPrefixRebuild,
        4,
    );
    let port = runner(vec![baseline_reply(11, 9, Some(11))]);
    reconcile(&store, &binding, &port, 5).await.unwrap_err();
    assert_eq!(
        store
            .typed_runner_head_journal("head", unknown)
            .unwrap()
            .unwrap()
            .outcome,
        Some(Outcome::Superseded)
    );
    assert!(!ack(
        &store,
        &binding,
        unknown,
        Outcome::Accepted,
        Some(&prepared),
        6
    ));
    assert_eq!(
        store.runner_head_binding("head").unwrap().unwrap().plan,
        binding.plan
    );
    assert_eq!(stored_plan(&store, "head", unknown), None);
    assert_eq!(port.calls.lock().unwrap().len(), 1);
    let port = runner(vec![
        baseline_reply(11, 9, Some(11)),
        accepted(12, Policy::OnPrefixRebuild),
    ]);
    refresh(&store, &binding, &port, &next, None, false, 7)
        .await
        .unwrap();
    assert_eq!(port.calls.lock().unwrap()[1].1["generation"], 12);
}

#[tokio::test]
async fn changed_incarnation_before_dispatch_refuses_and_late_ack_writes_nothing() {
    let (store, binding) = setup();
    let (plan, generation) = reserve_plan(
        &store,
        &binding,
        "old-reservation",
        &plan("new", &["a"]),
        Policy::OnPrefixRebuild,
        2,
    );
    let pass = Pass::load(&store, &binding).unwrap();
    let replacement = RunnerHeadBinding {
        native_session: "replacement".into(),
        ..binding.clone()
    };
    store
        .record_typed_runner_head_plan_mode(&replacement, false, 3)
        .unwrap();
    let port = runner(vec![]);
    send_refresh(
        pass,
        &port,
        generation,
        4,
        RefreshAttempt::Fresh,
        ReplyMode::Full,
    )
    .await
    .unwrap_err();
    assert!(port.calls.lock().unwrap().is_empty());
    assert!(!ack(
        &store,
        &binding,
        generation,
        Outcome::Accepted,
        Some(&plan),
        4
    ));
    assert!(store
        .typed_runner_head_journal("head", generation)
        .unwrap()
        .is_none());
    assert_eq!(
        store
            .runner_head_binding("head")
            .unwrap()
            .unwrap()
            .native_session,
        "replacement"
    );
}

#[tokio::test]
async fn restart_after_acceptance_resumes_only_the_flush() {
    let (store, binding) = setup();
    let next = plan("old", &["a"]);
    let port = runner(vec![
        accepted(1, Policy::OnPrefixRebuild),
        Err(ErrorBody::new("lost", "flush reply lost")),
    ]);
    refresh(&store, &binding, &port, &next, None, true, 2)
        .await
        .unwrap_err();
    assert_eq!(
        store.runner_head_binding("head").unwrap().unwrap().plan,
        next
    );
    let row = store.typed_runner_head_journal("head", 1).unwrap().unwrap();
    assert_eq!(
        (row.outcome, row.effects.flush_complete),
        (Some(Outcome::Accepted), Some(false))
    );
    let retry = runner(vec![
        pending(1),
        Ok(session_change_samples::result(
            session_change_samples::FLUSH_PREFIX,
        )),
    ]);
    reconcile(&store, &binding, &retry, 3).await.unwrap();
    let row = store.typed_runner_head_journal("head", 1).unwrap().unwrap();
    assert_eq!(row.effects.flush_complete, Some(true));
    assert!(store
        .typed_runner_head_journal("head", 2)
        .unwrap()
        .is_none());
    assert_eq!(
        retry
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|c| c.0.as_str())
            .collect::<Vec<_>>(),
        ["session.baseline", "session.flush_prefix"]
    );
}

#[tokio::test]
async fn status_only_reconcile_replays_and_advances_baseline_without_reply_reads() {
    let scratch = prefrontal_core_store::ScratchDir::new("head-reconcile-status-only");
    let path = scratch.path().join("core.sqlite");
    let (store, binding) = setup_with_scratch(scratch);
    let (_, refused) = reserve_plan(
        &store,
        &binding,
        "refused",
        &plan("old", &["a"]),
        Policy::OnPrefixRebuild,
        2,
    );
    assert!(ack(&store, &binding, refused, Outcome::Refused, None, 2));
    let applied = plan("old", &["b"]);
    let (body, generation) = reserve_plan(
        &store,
        &binding,
        "applied",
        &applied,
        Policy::OnPrefixRebuild,
        3,
    );
    assert!(ack(
        &store,
        &binding,
        generation,
        Outcome::Accepted,
        Some(&body),
        3
    ));
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let next = plan("old", &["c"]);
    let lost = runner(vec![
        baseline_reply(2, 0, Some(2)),
        Err(ErrorBody::new("runner_head_outcome_unknown", "lost")),
    ]);
    assert_eq!(
        refresh(&store, &binding, &lost, &next, None, false, 4)
            .await
            .unwrap_err()
            .code,
        "runner_head_outcome_unknown"
    );

    // Break the detail reads individually without changing any decision inputs.
    let conn = rusqlite::Connection::open(path).unwrap();
    assert_eq!(conn.execute("UPDATE runner_head_journal SET archived_plan_identity=X'00' WHERE agent_id='head' AND generation=?1 AND archived=1", [refused]).unwrap(), 1);
    let bytes: Vec<u8> = conn
        .query_row(
            "SELECT body FROM runner_head_plan WHERE content_key=?1",
            [body.key()],
            |row| row.get(0),
        )
        .unwrap();
    conn.execute(
        "UPDATE runner_head_plan SET body=X'00' WHERE content_key=?1",
        [body.key()],
    )
    .unwrap();
    assert!(store.typed_runner_head_history("head", None, 32).is_err());
    assert!(store.runner_head_plan_comparison_body(body.key()).is_err());

    let replay = runner(vec![
        baseline_reply(2, 2, None),
        accepted(3, Policy::OnPrefixRebuild),
    ]);
    reconcile_status_only(&store, &binding, &replay, 5)
        .await
        .unwrap();
    assert_eq!(
        replay.calls.lock().unwrap()[1],
        lost.calls.lock().unwrap()[1]
    );
    let head = store.typed_runner_head("head").unwrap().unwrap();
    assert_eq!(head.state.applied_ref, Some(2));
    assert_eq!(head.state.reservation.unwrap().outcome, Outcome::Accepted);
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    assert_eq!(binding.plan, next);

    let observe = runner(vec![baseline_reply(3, 3, None)]);
    reconcile_status_only(&store, &binding, &observe, 6)
        .await
        .unwrap();
    assert_eq!(observe.calls.lock().unwrap().len(), 1);
    assert_eq!(
        store
            .typed_runner_head("head")
            .unwrap()
            .unwrap()
            .state
            .applied_ref,
        Some(3)
    );

    conn.execute(
        "UPDATE runner_head_plan SET body=?1 WHERE content_key=?2",
        rusqlite::params![bytes, body.key()],
    )
    .unwrap();
    conn.execute("UPDATE runner_head_journal SET archived_plan_identity='refused' WHERE agent_id='head' AND generation=?1", [refused]).unwrap();
    let explicit = runner(vec![baseline_reply(3, 3, None)]);
    let reply = refresh(&store, &binding, &explicit, &next, None, false, 7)
        .await
        .unwrap();
    assert_eq!(reply.status["history"][0]["plan_identity"], "refused");
    assert_eq!(reply.status["applied_generation"], 3);
    assert_eq!(
        reply.status["applied_plan"],
        PreparedPlan::comparison_body(&next).unwrap()
    );
    let pass = Pass::load(&store, &binding).unwrap();
    assert_eq!(
        watcher_result_line("head", Ok((RefreshAction::Sent, &pass.sent_log_fields()))),
        watcher_result_line("head", Ok((RefreshAction::Sent, &reply.status)))
    );
}

#[tokio::test]
async fn failed_baseline_leaves_reservation_and_changed_composition_replays_saved_request() {
    let (store, binding) = setup();
    let saved_plan = plan("reserved", &["a", "b"]);
    let first = runner(vec![Err(ErrorBody::new(
        "runner_head_outcome_unknown",
        "lost",
    ))]);
    refresh(&store, &binding, &first, &saved_plan, None, false, 2)
        .await
        .unwrap_err();
    let original = store.typed_runner_head_journal("head", 1).unwrap().unwrap();
    let broken = runner(vec![Err(ErrorBody::new("disconnected", "baseline lost"))]);
    assert_eq!(
        reconcile(&store, &binding, &broken, 3)
            .await
            .unwrap_err()
            .code,
        "disconnected"
    );
    assert_eq!(
        store.typed_runner_head_journal("head", 1).unwrap(),
        Some(original)
    );
    assert_eq!(broken.calls.lock().unwrap().len(), 1);
    let next = plan("different-at-restart", &["d"]);
    let retry = runner(vec![
        baseline_reply(0, 0, None),
        accepted(1, Policy::OnPrefixRebuild),
    ]);
    refresh(&store, &binding, &retry, &next, None, true, 4)
        .await
        .unwrap();
    assert_eq!(
        retry.calls.lock().unwrap()[1],
        first.calls.lock().unwrap()[0]
    );
    assert_eq!(
        store.runner_head_binding("head").unwrap().unwrap().plan,
        saved_plan
    );
    assert!(store
        .typed_runner_head_journal("head", 2)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn saved_note_is_reused_after_restart_without_allocating_a_generation() {
    let (store, binding) = setup();
    let next = plan("new", &["a", "b"]);
    let (_, generation) = reserve_plan(
        &store,
        &binding,
        "noted",
        &next,
        Policy::NotesUntilRebuild,
        2,
    );
    // Crash before saving the note leaves the original note-less request.
    let row = store
        .typed_runner_head_journal("head", generation)
        .unwrap()
        .unwrap();
    assert_eq!(row.request.as_ref().unwrap().system_note, None);
    let refusal = ErrorBody::new("invalid_params", "missing note")
        .with_detail(json!({"field":"system_note"}));
    let first = notes_runner(vec![
        baseline_reply(0, 0, None),
        Err(refusal),
        Err(ErrorBody::new(
            "runner_head_outcome_unknown",
            "crash before resend reply",
        )),
    ]);
    reconcile(&store, &binding, &first, 3).await.unwrap_err();
    let saved = store
        .typed_runner_head_journal("head", generation)
        .unwrap()
        .unwrap();
    assert_eq!(
        saved.request.unwrap().system_note.as_deref(),
        Some(plan_notes::UNSEEN_CHANGE_NOTE)
    );
    let second = notes_runner(vec![
        baseline_reply(0, 0, None),
        accepted(1, Policy::NotesUntilRebuild),
    ]);
    reconcile(&store, &binding, &second, 4).await.unwrap();
    assert_eq!(
        second.runner.calls.lock().unwrap()[1],
        first.runner.calls.lock().unwrap()[2]
    );
    assert!(store
        .typed_runner_head_journal("head", generation + 1)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn stale_refusal_releases_body_before_no_plan_recomposition_and_stays_refused() {
    use crate::fetch_plan::plan::FetchPlan;
    struct NoPlan<'a> {
        store: &'a AlfonsoCoreStore,
        writes_during_recompose: Mutex<Option<usize>>,
        expected: Value,
    }
    #[async_trait]
    impl RunnerHeadPort for NoPlan<'_> {
        async fn call(&self, method: &str, _: Value) -> Result<Value, ErrorBody> {
            match method {
                "session.baseline" => baseline_reply(0, 0, None),
                "session.refresh" => Err(ErrorBody::new("plan_stale", "changed")),
                _ => panic!("unexpected call: {method}"),
            }
        }
        async fn recompose_plan(
            &self,
            binding: &RunnerHeadBinding,
            refused: &Value,
            _: bool,
        ) -> Result<Option<FetchPlan>, ErrorBody> {
            let row = self
                .store
                .typed_runner_head_journal(&binding.agent_id, 1)
                .unwrap()
                .unwrap();
            assert_eq!(row.outcome, Some(Outcome::Refused));
            assert_eq!(stored_plan(self.store, &binding.agent_id, 1), None);
            assert_eq!(*refused, self.expected);
            *self.writes_during_recompose.lock().unwrap() =
                Some(self.store.writer_access_call_count());
            Ok(None)
        }
    }
    let (store, binding) = setup();
    let refused = plan("new", &["b", "d"]);
    reserve_plan(
        &store,
        &binding,
        "refused",
        &refused,
        Policy::OnPrefixRebuild,
        2,
    );
    let port = NoPlan {
        store: &store,
        writes_during_recompose: Mutex::new(None),
        expected: refused,
    };
    assert_eq!(
        reconcile(&store, &binding, &port, 3)
            .await
            .unwrap_err()
            .code,
        "plan_stale"
    );
    assert_eq!(
        *port.writes_during_recompose.lock().unwrap(),
        Some(store.writer_access_call_count())
    );
    assert!(store
        .typed_runner_head_app_server::<Value>(&binding)
        .unwrap()
        .is_none());
    let retry = runner(vec![baseline_reply(0, 0, None)]);
    reconcile(&store, &binding, &retry, 4).await.unwrap();
    assert_eq!(retry.calls.lock().unwrap().len(), 1);
    assert_eq!(
        store
            .typed_runner_head_journal("head", 1)
            .unwrap()
            .unwrap()
            .outcome,
        Some(Outcome::Refused)
    );
    assert!(store
        .typed_runner_head_journal("head", 2)
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn converted_assumed_plan_keeps_generation_and_clears_only_on_recorded_body() {
    let scratch = prefrontal_core_store::ScratchDir::new("head-converted-assumed");
    let (store, original) = setup_with_conversion(scratch, false);
    let applied = plan("seven", &["a", "b", "c"]);
    let binding = RunnerHeadBinding {
        agent_id: "assumed".into(),
        native_session: "assumed".into(),
        plan_identity: "p7".into(),
        plan: applied.clone(),
        ..original
    };
    store
        .register_inbox_test_head(&binding.agent_id, &binding.harness, &binding.native_session)
        .unwrap();
    store.seed_runner_head_conversion_fixture(&binding, &json!({
        "generation":7,"outcome":"accepted","policy":"on_prefix_rebuild", "plan":applied,"plan_identity":"p7",
        "applied_generation":0,"applied_plan_assumed":true,"applied_plan":applied,"accepted_plans":{"7":applied},
    }), 7).unwrap();
    assert!(
        store
            .runner_head_converter()
            .run_pending()
            .unwrap()
            .unwrap()
            .finalized
    );
    let port = runner(vec![
        baseline_reply(7, 0, Some(7)),
        baseline_reply(7, 7, None),
    ]);
    let unknown = refresh(&store, &binding, &port, &applied, None, false, 10)
        .await
        .unwrap();
    assert_eq!(unknown.action, RefreshAction::Unchanged);
    let state = store.typed_runner_head(&binding.agent_id).unwrap().unwrap();
    assert_eq!(state.generation, 7);
    assert_eq!(state.state.applied_ref, None);
    assert!(state.state.details.applied_plan_unknown);
    assert_eq!(stored_plan(&store, &binding.agent_id, 0), None);
    let detail = status(&store, json!({"agent_id":"assumed"}), 10).unwrap();
    assert_eq!(detail["agent"]["applied_generation"], 0);
    assert_eq!(detail["agent"]["accepted_generation"], 7);
    assert_eq!(detail["agent"]["applied_plan_unknown"], true);
    assert!(detail["tool_diff"].is_null());
    assert!(detail["text_diff"].is_null());
    reconcile(&store, &binding, &port, 11).await.unwrap();
    let state = store.typed_runner_head(&binding.agent_id).unwrap().unwrap();
    assert_eq!(state.generation, 7);
    assert_eq!(state.state.applied_ref, Some(7));
    assert!(!state.state.details.applied_plan_unknown);
    assert_eq!(
        port.calls
            .lock()
            .unwrap()
            .iter()
            .map(|call| call.0.as_str())
            .collect::<Vec<_>>(),
        ["session.baseline", "session.baseline"]
    );
}

#[tokio::test]
async fn failed_reservation_transaction_cannot_leave_a_plan_or_generation() {
    let (store, binding) = setup();
    let next = plan("new", &["a", "b"]);
    let prepared = PreparedPlan::new("new", &next).unwrap();
    let head = head_for(&store, &binding).unwrap();
    assert!(store
        .reserve_typed_runner_head_refresh(
            &binding,
            &head,
            &head.state,
            &prepared,
            JournalEntry {
                request: Some(SavedRequest::default()),
                policy: Some(Policy::OnPrefixRebuild),
                snapshot: TextSnapshot::Item("missing-content".to_owned()),
                ..JournalEntry::default()
            },
            None,
            2
        )
        .is_err());
    assert_eq!(head_for(&store, &binding).unwrap(), head);
    assert!(store
        .typed_runner_head_journal("head", 1)
        .unwrap()
        .is_none());
    assert!(store
        .expand_runner_head_plan(prepared.key())
        .unwrap()
        .is_none());
    let port = runner(vec![accepted(1, Policy::OnPrefixRebuild)]);
    refresh(&store, &binding, &port, &next, None, false, 3)
        .await
        .unwrap();
    assert_eq!(port.calls.lock().unwrap()[0].1["generation"], 1);
}

#[tokio::test]
async fn stale_replacement_keeps_saved_deferred_policy_unless_recovery_is_forced() {
    use crate::fetch_plan::plan::FetchPlan;
    struct Recompose {
        requests: Mutex<Vec<Value>>,
        plan: FetchPlan,
    }
    #[async_trait]
    impl RunnerHeadPort for Recompose {
        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            if method == "session.baseline" {
                return baseline_reply(0, 0, None);
            }
            assert_eq!(method, "session.refresh");
            self.requests.lock().unwrap().push(params.clone());
            let generation = params["generation"].as_u64().unwrap();
            if generation == 1 {
                return Err(ErrorBody::new("plan_stale", "changed"));
            }
            accepted(
                generation,
                serde_json::from_value(params["policy"].clone()).unwrap(),
            )
        }
        async fn recompose_plan(
            &self,
            _: &RunnerHeadBinding,
            _: &Value,
            _: bool,
        ) -> Result<Option<FetchPlan>, ErrorBody> {
            Ok(Some(self.plan.clone()))
        }
    }
    for force in [false, true] {
        let (store, binding) = setup();
        reserve_plan(
            &store,
            &binding,
            "old-request",
            &plan("stale", &["a", "b"]),
            Policy::OnPrefixRebuild,
            2,
        );
        let fresh = composed_with_catalog(&plan("fresh", &["a", "c"]), "new");
        let port = Recompose {
            requests: Mutex::new(Vec::new()),
            plan: fresh,
        };
        let outcome = if force {
            flush_current(&store, &binding, &port, 3).await
        } else {
            reconcile(&store, &binding, &port, 3).await
        }
        .unwrap();
        assert_eq!(outcome.status["generation"], 2);
        let requests = port.requests.lock().unwrap();
        assert_eq!(requests[0]["policy"], "on_prefix_rebuild");
        assert_eq!(
            requests[1]["policy"],
            if force {
                "immediately"
            } else {
                "on_prefix_rebuild"
            }
        );
    }
}
