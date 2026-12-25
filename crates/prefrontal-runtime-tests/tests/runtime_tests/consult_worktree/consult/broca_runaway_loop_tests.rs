use crate::consult::runtime::{consult_route_outcome_for_terminal, provider_error_is_permanent};

#[tokio::test]
async fn runaway_loop_athena_harvest_follows_permanent_and_completed_paths() {
    for sample in crate::broca_runaway_loop_samples::status_samples() {
        let rt = runtime();
        let now = now_ms();
        seed_canceling_fanout_attempt_for_sweep(
            &rt,
            "ct-runaway-loop-athena",
            "runaway-loop-athena-seat",
            now - 1_000,
            now - 1,
            now,
        );
        let mut status = sample.status();
        if sample.is_run_result {
            let result = prefrontal_base::thalamus_output_limit_samples::run_result(sample.bytes).await;
            rt.campaign.consult_run_results_script.lock().unwrap().insert(sample.run_id.into(), result);
            // The seat must retain the error even when only run.result reports it.
            status.error = None;
        }
        let read = if sample.case == crate::broca_runaway_loop_samples::Case::RecoveredCut {
            crate::llm_runner_consumer::read_snapshot_from_wire_value(json!({
                "history_version":1,
                "incarnation":"runaway-loop-athena",
                "messages":[{"ordinal":1,"mid":"answer","message":{
                    "role":"assistant",
                    "content":[{"type":"text","text":valid_fanout_verdict_reply()}]
                }}],
                "lineage_state":{"state":"completed","last_run_id":sample.run_id}
            }))
            .unwrap()
        } else {
            LlmRunnerReadSnapshot {
                messages: Vec::new(),
                lineage_state: LlmRunnerLineageState {
                    last_run_id: Some(sample.run_id.into()),
                    state: Some(LlmRunnerLineageRunState::Error),
                    ..Default::default()
                },
            }
        };
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status: status.clone(),
            read,
        });
        let input = rt
            .store
            .get_llm_attempt("runaway-loop-athena-seat")
            .unwrap()
            .unwrap();
        rt.campaign
            .harvest_terminal_consult_attempt_with_status(
                rt.owned_campaign_ports(),
                &input,
                &rt.core_ctx.project_root,
                None,
                Some(status),
                now,
            )
            .await;
        let settled = rt
            .store
            .get_llm_attempt(&input.attempt_id)
            .unwrap()
            .unwrap();
        match sample.case {
            crate::broca_runaway_loop_samples::Case::OutputLimit
            | crate::broca_runaway_loop_samples::Case::ToolLoop => {
                let stored: Value =
                    serde_json::from_str(settled.error_json.as_deref().unwrap()).unwrap();
                assert_eq!(
                    stored["provider"],
                    sample.error().unwrap(),
                    "{}",
                    sample.name
                );
                assert!(
                    crate::consult::panel_seating::permanent_member_failure(&settled),
                    "{}",
                    sample.name
                );
                assert!(
                    !crate::consult::panel_seating::output_exhausted(&settled),
                    "{}",
                    sample.name
                );
                assert!(
                    provider_error_is_permanent(settled.error_json.as_deref()),
                    "{}",
                    sample.name
                );
                rt.campaign
                    .drive_canceling_consult_attempt(rt.owned_campaign_ports(), &settled, now)
                    .await;
                let snapshot = rt
                    .store
                    .get_consult_snapshot(&input.consult_id)
                    .unwrap()
                    .unwrap();
                assert_eq!(
                    snapshot.attempts.len(),
                    1,
                    "{}: no same-session replay",
                    sample.name
                );
                assert_eq!(
                    snapshot.attempts[0].state,
                    LlmAttemptState::Failed,
                    "{}",
                    sample.name
                );
                assert_eq!(
                    consult_route_outcome_for_terminal(
                        snapshot.attempts[0].state,
                        snapshot.attempts[0].error_json.as_deref(),
                        now,
                    )
                    .unwrap()
                    .0,
                    RouteOutcome::Error,
                    "{}",
                    sample.name
                );
            }
            crate::broca_runaway_loop_samples::Case::RecoveredCut => {
                assert_eq!(settled.state, LlmAttemptState::Replied, "{settled:?}");
                assert_eq!(settled.error_json, None, "{settled:?}");
                let snapshot = rt
                    .store
                    .get_consult_snapshot(&input.consult_id)
                    .unwrap()
                    .unwrap();
                assert_eq!(snapshot.member_verdicts.len(), 1, "{}", sample.name);
                assert_eq!(
                    consult_route_outcome_for_terminal(settled.state, None, now)
                        .unwrap()
                        .0,
                    RouteOutcome::Completed
                );
            }
        }
    }
}
