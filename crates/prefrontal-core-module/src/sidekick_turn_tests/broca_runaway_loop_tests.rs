use super::*;

#[tokio::test(start_paused = true)]
async fn broca_runaway_loop_sidekick_turns_settle_without_transient_retry() {
    for sample in crate::broca_runaway_loop_samples::SAMPLES {
        let mut probe = probe(Replies {
            follow: serde_json::from_slice::<Value>(sample.send_status).unwrap()["result"].clone(),
            run_status: sample.status_answer(),
            ..Replies::default()
        })
        .await;
        let result = probe.session.send("review".into()).await;
        match sample.case {
            crate::broca_runaway_loop_samples::Case::OutputLimit
            | crate::broca_runaway_loop_samples::Case::ToolLoop => {
                let error = result.unwrap_err();
                assert_eq!(
                    error.code,
                    sample.provider_code().unwrap(),
                    "{}",
                    sample.name
                );
                assert!(error.transient.is_none(), "{}: {error:?}", sample.name);
                assert!(
                    error
                        .message
                        .contains(sample.error().unwrap()["message"].as_str().unwrap()),
                    "{}: {error:?}",
                    sample.name
                );
            }
            crate::broca_runaway_loop_samples::Case::RecoveredCut => {
                assert_eq!(result.unwrap(), "the final answer", "{}", sample.name);
            }
        }
        let frames = probe.frames.lock().unwrap();
        assert_eq!(
            frames
                .iter()
                .filter(|frame| frame["method"] == "session.send")
                .count(),
            1,
            "{}",
            sample.name
        );
        assert!(
            !frames.iter().any(|frame| frame["method"] == "run.cancel"),
            "{}",
            sample.name
        );
    }
}

#[tokio::test(start_paused = true)]
async fn thalamus_tool_loop_reroutes_sidekick_but_output_limit_does_not() {
    use prefrontal_base::thalamus_output_limit_samples::{answer, RUN_ID, RUN_RESULTS};

    for (code, bytes) in RUN_RESULTS {
        let probe = probe(Replies {
            follow: json!({"state":"finished", "run_id":RUN_ID, "reason":"error"}),
            run_status: answer(bytes),
            ..Replies::default()
        })
        .await;
        if code == "tool_loop" {
            let (backend, report) = run_turn_through_route_plan(probe).await;
            assert_eq!(report.sessions_opened, 2);
            assert_eq!(report.failures.len(), 1);
            assert!(report.failures[0].cause.starts_with("tool_loop: "));
            assert_eq!(
                *backend.selections.lock().unwrap(),
                [vec![], vec!["openai/gpt-6-luna".to_owned()]]
            );
            continue;
        }
        let backend = TurnRetryBackend::new(probe.session);
        let context = TaskContext {
            position: 1,
            task: crate::sidekick::lanes::Task::Review {
                review: "staged".into(),
                root: None,
                files: None,
            },
            binding: probe.shared.manager.core_ctx.project_root.clone(),
            limits: LEAD_LIMITS,
        };
        let mut report = crate::sidekick::lanes::TaskReport::default();
        let result = crate::sidekick::lanes::run_session(
            &backend,
            &context,
            Some(1),
            "Review".into(),
            &mut report,
        )
        .await;
        let error = match result {
            Err(error) => error,
            Ok(reply) => panic!(
                "{code}: fallback replied {reply}; failed attempts: {:?}",
                report
                    .failures
                    .iter()
                    .map(|failed| &failed.cause)
                    .collect::<Vec<_>>()
            ),
        };
        assert_eq!(error.code, code);
        assert!(error.transient.is_none());
        assert_eq!(report.sessions_opened, 1);
        assert_eq!(backend.selections.lock().unwrap().len(), 1);
        assert_eq!(
            probe
                .frames
                .lock()
                .unwrap()
                .iter()
                .filter(|frame| frame["method"] == "session.send")
                .count(),
            1
        );
    }
}
