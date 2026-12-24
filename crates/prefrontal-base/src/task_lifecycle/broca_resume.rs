pub use crate::broca_resume::*;

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::canonical::{CanonicalMessage, CanonicalPart};
    use serde_json::{json, Value};

    #[test]
    fn supervisor_exit_inference_requires_recent_active_same_run() {
        let progress = json!({BROCA_ACTIVE_RUN_KEY: {"runId": "run-a", "at": 10_000}}).to_string();
        let health = [json!({"module_id": "broca", "state": "running", "last_exit_ms": 11_000})];
        let classify = |health: Option<&[Value]>| {
            broca_supervisor_restart_cause(Some(&progress), "run-a", None, health, 12_000)
        };
        assert!(classify(Some(&health)).is_some());
        assert!(classify(Some(&[])).is_none());
        assert!(classify(None).is_none());
        assert!(broca_supervisor_restart_cause(
            Some(&progress),
            "run-b",
            None,
            Some(&health),
            12_000
        )
        .is_none());
        assert!(broca_supervisor_restart_cause(
            Some(&progress),
            "run-a",
            Some("ambiguous_tool_dispatch"),
            Some(&health),
            12_000
        )
        .is_some());
        assert!(
            broca_supervisor_restart_cause(None, "run-a", None, Some(&health), 12_000).is_none()
        );
        assert!(broca_supervisor_restart_cause(
            Some(&progress),
            "run-a",
            None,
            Some(&health),
            400_000
        )
        .is_none());
        for exit in [0, 9_000, 13_000] {
            let health = [json!({"module_id": "broca", "state": "running", "last_exit_ms": exit})];
            assert!(broca_supervisor_restart_cause(
                Some(&progress),
                "run-a",
                None,
                Some(&health),
                12_000
            )
            .is_none());
        }
        for state in ["draining", "restarting"] {
            let health = [json!({"module_id": "broca", "state": state})];
            assert!(broca_supervisor_restart_cause(
                Some(&progress),
                "run-a",
                None,
                Some(&health),
                12_000
            )
            .is_some());
        }
    }

    #[test]
    fn runner_interruption_reasons_require_the_advertised_group() {
        for (reason, expected_kind) in [
            ("runner_shutdown", "supervisor_restart"),
            ("runner_crash", "supervisor_restart"),
            ("host_exited", "harness_host_exited"),
            ("host_interrupted", "harness_host_exited"),
        ] {
            let cause = broca_runner_interruption_cause(Some(reason), &[json!("interrupt_reason")])
                .expect("advertised infrastructure interruption");
            assert_eq!(cause.kind, expected_kind);
            assert!(!cause.counted());
            assert_eq!(cause.interruption_reason.as_deref(), Some(reason));
            assert!(broca_runner_interruption_cause(Some(reason), &[]).is_none());
            assert!(
                broca_runner_interruption_cause(Some(reason), &[json!("run_tool_calls")]).is_none()
            );
        }
        for reason in [
            None,
            Some("interrupted"),
            Some("future_reason"),
            Some("RUNNER_SHUTDOWN"),
        ] {
            assert!(
                broca_runner_interruption_cause(reason, &[json!("interrupt_reason")]).is_none()
            );
        }
    }

    #[test]
    fn captured_extended_tool_outage_error_is_still_a_free_tool_plane_outage() {
        use crate::broca_tool_outage_samples::{read_answer, RESULT_ORDINAL};
        let snapshot = crate::llm_runner_consumer::snapshot_from_inline_fixture(read_answer())
            .expect("the extended tool error leaves the read decodable");
        // The capture's rows carry `written_at`, which the read decoder does not take as
        // a timestamp, so they get the read time; judge them just after that.
        let now = snapshot.messages[RESULT_ORDINAL as usize].created_at + 1;
        let aft_health = json!({"module_id": "aft", "state": "restarting"});
        let classify = |provider: Option<&str>| {
            broca_resume_cause(
                Some("ambiguous_tool_dispatch"),
                None,
                &snapshot.messages,
                provider.map(str::to_string),
                Some(std::slice::from_ref(&aft_health)),
                0,
                None,
                now,
            )
        };
        let cause = classify(Some("aft"));
        assert_eq!(cause.kind, "tool_plane_unavailable");
        assert!(
            !cause.counted(),
            "a provider outage spends no worker budget"
        );
        assert_eq!(cause.provider.as_deref(), Some("aft"));
        assert_eq!(cause.evidence, "tool plane unavailable");
        assert_eq!(cause.provider_health.as_ref(), Some(&aft_health));

        // The classifier names a provider only from `module_id`. The new `module`
        // sibling is not read, so without a provider from the run's tool list the
        // outage is still recognised but left unattributed.
        let unnamed = classify(None);
        assert_eq!(unnamed.kind, "tool_plane_unavailable");
        assert!(!unnamed.counted());
        assert_eq!(unnamed.provider, None);
        assert_eq!(unnamed.provider_health, None);
    }

    fn result(at: i64, content: Value, is_error: bool) -> CanonicalMessage {
        CanonicalMessage {
            notice: false,
            message_id: None,
            role: "tool".into(),
            created_at: at,
            completed_at: Some(at),
            seq: None,
            is_compaction: false,
            error: None,
            parts: vec![CanonicalPart::ToolResult {
                content,
                is_error,
                call_id: None,
            }],
        }
    }

    #[test]
    fn resume_result_mid_survives_ordinal_shift() {
        let mut message = result(1_000, json!({"message":"tool plane unavailable"}), true);
        message.message_id = Some("stable-result".into());
        message.seq = Some(prefrontal_core::manager::canonical::MessageOrder::Ordinal(
            0,
        ));
        let checkpoint = broca_latest_tool_result_seq(&[message.clone()]).unwrap();
        assert_eq!(checkpoint, "stable-result");
        message.seq = Some(prefrontal_core::manager::canonical::MessageOrder::Ordinal(
            1,
        ));
        assert!(broca_resume_cause(
            None,
            None,
            &[message.clone()],
            None,
            None,
            0,
            Some(&checkpoint),
            2_000
        )
        .counted());
        assert!(
            message.matches_checkpoint("1"),
            "legacy sequence checkpoints remain readable"
        );
        assert_eq!(broca_latest_tool_result_seq(&[message]), Some(checkpoint));
    }

    #[test]
    fn provider_fallback_resume_classification() {
        use crate::broca_provider_fallback_samples::{self as samples, as_read_answer, captures};
        for (_, answer) in captures() {
            let snapshot = crate::llm_runner_consumer::snapshot_from_inline_fixture(
                as_read_answer(answer.clone()),
            )
            .unwrap();
            samples::assert_messages(&snapshot.messages, &answer);
            let now = snapshot.messages[2].created_at + 1;
            let cause = broca_resume_cause(
                Some("ambiguous_tool_dispatch"),
                None,
                &snapshot.messages,
                None,
                None,
                0,
                None,
                now,
            );
            assert_eq!(cause.kind, "worker_or_unknown");
            assert!(cause.counted());
            assert_eq!(cause.evidence, "ambiguous_tool_dispatch");
        }
    }

    #[test]
    fn broca_media_resume_classification() {
        for (_, answer) in crate::broca_media_samples::read_answers() {
            let snapshot = crate::llm_runner_consumer::snapshot_from_inline_fixture(
                crate::broca_provider_fallback_samples::as_read_answer(answer),
            )
            .unwrap();
            let cause = broca_resume_cause(
                Some("ambiguous_tool_dispatch"),
                None,
                &snapshot.messages,
                None,
                None,
                0,
                None,
                snapshot.messages[4].created_at + 1,
            );
            assert_eq!(cause.kind, "worker_or_unknown");
            assert!(cause.counted());
            assert_eq!(cause.evidence, "ambiguous_tool_dispatch");
        }
    }

    #[test]
    fn rich_ui_stamp_resume_classification() {
        for (_, answer) in crate::broca_rich_ui_stamp_samples::read_answers() {
            let snapshot =
                crate::llm_runner_consumer::snapshot_from_inline_fixture(answer).unwrap();
            let cause = broca_resume_cause(
                Some("ambiguous_tool_dispatch"),
                None,
                &snapshot.messages,
                None,
                None,
                0,
                None,
                snapshot.messages[1].created_at + 1,
            );
            assert_eq!(cause.kind, "worker_or_unknown");
            assert!(cause.counted());
        }
    }

    #[test]
    fn route_bind_needs_current_health_of_the_named_provider() {
        let now = 10_000_000;
        let detail = json!({"message": "module_id 'aft' did not answer route.bind: timeout"});
        let health = json!({"module_id": "aft", "health": "degraded", "state": "running", "last_probe_ms": now - 1});
        let classify = |rows: Option<&[Value]>| {
            broca_resume_cause(
                None,
                Some(&detail),
                &[],
                Some("other".into()),
                rows,
                0,
                None,
                now,
            )
        };
        assert!(!classify(Some(std::slice::from_ref(&health))).counted());
        assert!(classify(Some(&[])).counted());
        assert!(classify(None).counted());
        assert!(classify(Some(&[
            json!({"module_id": "other", "health": "degraded", "last_probe_ms": now})
        ]))
        .counted());
        let mut stale = health.clone();
        stale["last_probe_ms"] = json!(now - BROCA_PROGRESS_GAP_MS - 1);
        assert!(classify(Some(&[stale])).counted());
        let mut exited = health.clone();
        exited["last_exit_ms"] = json!(now);
        assert!(classify(Some(&[exited])).counted());
        let mut healthy = health;
        healthy["health"] = json!("ok");
        assert!(classify(Some(&[healthy])).counted());
        assert!(!classify(Some(&[json!({"module_id": "aft", "state": "restarting"})])).counted());
    }

    #[test]
    fn old_outages_and_successful_output_cannot_exempt_an_interruption() {
        let now = 10_000_000;
        let classify = |messages: &[CanonicalMessage], since| {
            broca_resume_cause(
                Some("ambiguous_tool_dispatch"),
                None,
                messages,
                Some("aft".into()),
                None,
                since,
                None,
                now,
            )
        };
        let outage = result(now - 2, json!({"message": "tool plane unavailable"}), true);
        assert!(!classify(&[outage.clone()], 0).counted());
        assert!(classify(&[outage.clone()], now - 2).counted());
        assert!(classify(
            &[result(
                now - BROCA_PROGRESS_GAP_MS - 1,
                json!("tool plane unavailable"),
                true
            )],
            0
        )
        .counted());
        assert!(classify(
            &[result(now - 1, json!("tool plane unavailable"), false)],
            0
        )
        .counted());
        assert!(classify(&[outage, result(now - 1, json!("done"), false)], 0).counted());
        assert!(classify(&[], 0).counted());
        let mut timestamp_less =
            result(now + 1, json!({"message": "tool plane unavailable"}), true);
        timestamp_less.seq = Some(prefrontal_core::manager::canonical::MessageOrder::Ordinal(
            9,
        ));
        assert!(
            !classify(&[timestamp_less.clone()], 0).counted(),
            "the decoder's fallback read time can follow the poll time"
        );
        assert!(
            broca_resume_cause(
                None,
                None,
                &[timestamp_less],
                Some("aft".into()),
                None,
                0,
                Some("9"),
                now
            )
            .counted(),
            "rereading a consumed ordinal is not a fresh outage"
        );
    }

    #[test]
    fn long_idle_or_failed_results_do_not_forgive_counted_interruptions() {
        let base = 10_000_000;
        let seed = BrocaInterruptResume {
            count: 2,
            last_resume_at: Some(base),
            ..Default::default()
        };
        let progress: Vec<_> = (1..=32)
            .map(|i| result(base + i * 60_000, json!("done"), false))
            .collect();
        let mut state = seed.clone();
        state.observe_progress(&progress[..30], base + 30 * 60_000);
        assert_eq!(
            state.count, 2,
            "29 minutes between results is short of the reset"
        );
        state.observe_progress(&progress, base + 32 * 60_000);
        assert_eq!(state.count, 0);
        state = seed.clone();
        state.observe_progress(
            &[progress[0].clone(), progress[31].clone()],
            base + 32 * 60_000,
        );
        assert_eq!(
            state.count, 2,
            "two results separated by idle time are not sustained progress"
        );
        let mut failed = progress.clone();
        failed[20] = result(base + 21 * 60_000, json!("failed"), true);
        state.observe_progress(&failed, base + 32 * 60_000);
        assert_eq!(state.count, 2);
        state = seed;
        state.observe_progress(&progress, base + 40 * 60_000);
        assert_eq!(
            state.count, 2,
            "stale progress cannot forgive a later interruption"
        );
    }

    #[test]
    fn legacy_count_and_resume_identity_survive_new_state_roundtrips() {
        let old = json!({BROCA_INTERRUPT_RESUME_KEY: {"count": 2, "resumedRunIds": ["old"], "lastResumeAt": 7}}).to_string();
        let mut state = broca_interrupt_resume_state(Some(&old));
        assert_eq!(state.count, 2);
        assert_eq!(state.resumed_run_ids, ["old"]);
        let cause = broca_resume_cause(Some("restart_pause"), None, &[], None, None, 0, None, 8);
        state.record_resume("new".into(), cause, 8);
        let encoded = json!({BROCA_INTERRUPT_RESUME_KEY: state.to_value()}).to_string();
        assert_eq!(broca_interrupt_resume_state(Some(&encoded)), state);
        assert_eq!(state.count, 2);
        let oversized = json!({BROCA_INTERRUPT_RESUME_KEY: {"count": u64::MAX}}).to_string();
        assert_eq!(
            broca_interrupt_resume_state(Some(&oversized)).count,
            u32::MAX
        );
    }
}
