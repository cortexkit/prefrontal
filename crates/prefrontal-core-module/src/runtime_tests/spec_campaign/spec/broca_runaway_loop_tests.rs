
#[tokio::test]
async fn runaway_loop_spec_seat_harvest_never_replays_permanent_errors() {
    for sample in crate::broca_runaway_loop_samples::status_samples() {
        let rt = runtime();
        let now = now_ms();
        let attempt_id = seed_two_seat_fanout_round(
            &rt,
            "ct_spec_runaway_loop",
            now,
            "sent",
            None,
            now + 600_000,
            None,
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
                "incarnation":"runaway-loop-spec",
                "messages":[{"ordinal":1,"mid":"answer","message":{
                    "role":"assistant",
                    "content":[{"type":"text","text":json!({"schema":"spec-member-reply-v1","findings":[],"proposed_sections":[],"summary":"recovered cut answer"}).to_string()}]
                }}],
                "lineage_state":{"state":"completed","last_run_id":sample.run_id}
            }))
            .unwrap()
        } else {
            empty_aggregator_read_snapshot(LlmRunnerLineageRunState::Error)
        };
        *rt.campaign.consult_probe_script.lock().unwrap() = Some(ConsultProbeScript {
            send_acknowledged: true,
            status,
            read,
        });
        let attempt = rt.store.get_llm_attempt(&attempt_id).unwrap().unwrap();
        rt.store.begin_canceling(&attempt, now).unwrap();
        assert!(rt.store.mark_cancel_attempted(&attempt_id, now - 1, now - 1, now).unwrap());
        let canceling = rt.store.get_llm_attempt(&attempt_id).unwrap().unwrap();
        rt.campaign
            .drive_canceling_consult_attempt(rt.owned_campaign_ports(), &canceling, now + 1)
            .await;
        let settled = rt.store.get_llm_attempt(&attempt_id).unwrap().unwrap();
        match sample.case {
            crate::broca_runaway_loop_samples::Case::OutputLimit
            | crate::broca_runaway_loop_samples::Case::ToolLoop => {
                assert_eq!(
                    settled.state,
                    LlmAttemptState::Failed,
                    "{}: {settled:?}",
                    sample.name
                );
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
                    !spec_member_failure_is_retryable(settled.error_json.as_deref()),
                    "{}",
                    sample.name
                );
                assert_eq!(
                    consult_route_outcome_for_terminal(
                        settled.state,
                        settled.error_json.as_deref(),
                        now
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
            }
        }
    }
}
