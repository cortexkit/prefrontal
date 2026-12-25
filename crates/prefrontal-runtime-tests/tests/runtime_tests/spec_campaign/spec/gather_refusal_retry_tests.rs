#[tokio::test]
async fn spec_gather_retries_of_one_refusal_are_bounded() {
    let runtime = runtime();
    runtime
        .store
        .register_inbox_test_heads_for_parents()
        .unwrap();
    let id = "ct-spec-gather-refusal-limit";
    let snapshot = seed_spec_panel_snapshot(&runtime, id, "SPEC", 2);
    let conn = rusqlite::Connection::open(&runtime.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "UPDATE consult SET resolved_scope_json=?2 WHERE consult_id=?1",
        rusqlite::params![id, json!({"paths":["src/lib.rs"]}).to_string()],
    )
    .unwrap();
    drop(conn);
    let context = consult_gather_context_json(
        &ConsultGatherRegistryContext {
            excluded_prefixes: Vec::new(),
            frozen_excerpts: Vec::new(),
            git_head: Some("fixture".into()),
            gather_root: Some(runtime.core_ctx.project_root.clone()),
            allowed_source_tools: None,
            max_package_tokens: None,
        },
        None,
    )
    .unwrap();
    let mut attempt = runtime
        .campaign
        .prepare_consult_attempt(
            runtime.owned_campaign_ports(),
            &snapshot.consult,
            ConsultPhase::Gather,
            -1,
            "",
            1,
            "mock/gather",
            json!({}),
            "Gather".into(),
            None,
            json!([]),
            None,
            Some(context),
        )
        .unwrap();

    let mut now = now_ms();
    for (pass, delay) in [
        1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 64_000, 64_000, 0,
    ]
    .into_iter()
    .enumerate()
    {
        let sent = acknowledge_send(&runtime, &attempt, now);
        let status = LlmRunnerStatusSnapshot {
            state: Some(LlmRunnerLineageRunState::Error),
            run_id: Some(format!("gather-run-{pass}")),
            error: Some(json!({
                "method": "route.open",
                "code": "module_unavailable",
                "detail": {"class": "transient", "message": format!("runner probe {pass}")},
            })),
            ..Default::default()
        };
        *runtime.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: status.clone(),
            read: crate::llm_runner_consumer::LlmRunnerReadSnapshot {
                messages: vec![],
                lineage_state: Default::default(),
            },
        });
        assert!(
            runtime
                .campaign
                .harvest_terminal_consult_attempt_with_status(
                    runtime.owned_campaign_ports(),
                    &sent,
                    &runtime.core_ctx.project_root,
                    None,
                    Some(status),
                    now,
                )
                .await
        );
        let failed = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let advanced = runtime
            .campaign
            .drive_campaign_gather(runtime.owned_campaign_ports(), &failed)
            .await
            .unwrap();
        let after = runtime.store.get_consult_snapshot(id).unwrap().unwrap();
        let attempts = phase_attempts(&after, ConsultPhase::Gather);
        if delay == 0 {
            assert_eq!(
                attempts.len(),
                9,
                "no ninth replacement after eight retries"
            );
            assert!(advanced);
            assert!(after.consult.gatherer_failed);
            assert!(runtime
                .campaign
                .drive_campaign_gather(runtime.owned_campaign_ports(), &after)
                .await
                .unwrap());
        } else {
            assert!(!advanced);
            assert_eq!(attempts.len(), pass + 2);
            let retry = attempts[pass + 1];
            assert_eq!(retry.state, LlmAttemptState::Prepared);
            assert_eq!(retry.attempt_n, 1);
            assert_eq!(retry.next_action_at, now + delay);
            attempt = retry.clone();
            now = retry.next_action_at;
        }
    }

    let consult = runtime.store.get_consult(id).unwrap().unwrap();
    assert_eq!(
        consult.terminal_reason.as_deref(),
        Some("spec_gather_failed")
    );
    assert!(crate::inbox::family_a::notice_lookup_for_tests(
        runtime.store.as_ref(),
        &format!("notify-consult-{id}"),
    )
    .unwrap()
    .is_some());
}
