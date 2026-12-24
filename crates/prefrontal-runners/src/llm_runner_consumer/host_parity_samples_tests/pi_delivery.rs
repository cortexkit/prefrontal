use super::*;
use crate::fetch_plan::admission::{baseline_from_baseline_reply, BaselineAnswer};
use prefrontal_core::manager::WorkerSubstrate;

fn assert_pending(op: &str, body: &Value, id: &str) {
    let reply = send_reply(op, body);
    assert_eq!(reply.delivered, None);
    assert_eq!(
        reply.response,
        LlmRunnerSendResponse::Pending {
            submission_id: Some(id.into()),
            send_awaits: None,
        }
    );
}

#[tokio::test]
async fn pi_retract_uses_submission_ids_and_does_not_undo_an_interrupt_in_progress() {
    let retract = sample(PI_DELIVERY, "retract");
    let interrupt = sample(PI_DELIVERY, "interrupt");
    let withdraw = r#"["prefrontal-core","withdraw"]"#;
    let stop = r#"["stopper","interrupt"]"#;
    assert_pending("session.send", &retract["pending_send"], withdraw);
    assert_pending(
        "session.send_status",
        &interrupt["pending_send_status"],
        stop,
    );
    for (body, submission_id, send_id, expected) in [
        (
            &retract["retracted"],
            withdraw,
            "withdraw",
            LlmRunnerRetractOutcome::Retracted,
        ),
        (
            &retract["not_pending"],
            withdraw,
            "withdraw",
            LlmRunnerRetractOutcome::NotPending,
        ),
        (
            &retract["already_started"],
            withdraw,
            "withdraw",
            LlmRunnerRetractOutcome::AlreadyStarted,
        ),
        (
            &interrupt["retract_while_waiting"],
            stop,
            "interrupt",
            LlmRunnerRetractOutcome::AlreadyStarted,
        ),
    ] {
        let runner = runner(PI_DELIVERY, &[("session.retract", Ok(body.clone()))]);
        let result = runner
            .consumer()
            .retract(root(), SESSION, submission_id, Some(send_id))
            .await
            .unwrap();
        assert_eq!(result, expected);
        let calls = runner.calls.lock().unwrap();
        let (_, _, call) = calls.last().unwrap();
        assert_eq!(call["params"], json!({"submission_id":submission_id}));
    }
    let error = module_error("session.send", &retract["send_retracted"]);
    assert!(
        matches!(error, LlmRunnerConsumerError::Module { code, .. } if code == "send_retracted")
    );
    let kept = &retract["kept_send_status"];
    assert!(kept.get("submission_id").is_none());
    assert_eq!(
        send_reply("session.send_status", kept).delivered,
        Some(LlmRunnerDeliveredAs::Turn)
    );
}

#[tokio::test]
async fn pi_interrupt_cancel_and_successor_are_separate_runs() {
    let interrupt = sample(PI_DELIVERY, "interrupt");
    let head = super::pi_shared::head(PI_DELIVERY, interrupt["sender_head"].clone()).await;
    assert_eq!(head["sender"]["interrupt"], true);
    assert!(!head["sender"]["modes"]
        .as_array()
        .unwrap()
        .contains(&json!("idle_start")));
    let mut send = json!({"delivery":"interrupt", "dedupe_key":"unused", "expires_at_ms":1500});
    LlmRunnerConsumer::project_send_capabilities(
        SESSION,
        &mut send,
        Some(sample(PI_DELIVERY, "role-describe")),
        false,
    )
    .unwrap();
    assert_eq!(send, json!({"delivery":"interrupt"}));

    let stopped = &interrupt["stopped_run_result"];
    let stopped_run = stopped["run_id"].as_str().unwrap();
    let old = runner(
        PI_DELIVERY,
        &[
            ("run.result", Ok(stopped.clone())),
            ("run.status", Ok(interrupt["stopped_run_status"].clone())),
        ],
    )
    .consumer();
    assert_eq!(
        old.run_result(root(), SESSION, stopped_run)
            .await
            .unwrap()
            .state,
        LlmRunnerLineageRunState::Cancelled
    );
    let stopped_status = old
        .status_snapshot(root(), SESSION, Some(stopped_run))
        .await
        .unwrap();
    assert_eq!(
        stopped_status.final_step_finish_reason.as_deref(),
        Some("aborted")
    );
    assert_eq!(
        map_status_snapshot(&stopped_status, false),
        CanonicalStatus::Terminal {
            kind: TerminalKind::Interrupted
        }
    );

    let receipt = send_reply("session.send_status", &interrupt["successor_send_status"]);
    assert_eq!(receipt.delivered, Some(LlmRunnerDeliveredAs::Turn));
    let run = receipt.response.run_id().unwrap();
    assert_ne!(run, stopped_run);
    assert_eq!(
        send_reply("session.send", &interrupt["send_reply"])
            .response
            .run_id(),
        Some(run)
    );
    let next = runner(
        PI_DELIVERY,
        &[("run.status", Ok(interrupt["successor_run_status"].clone()))],
    )
    .consumer();
    let status = next
        .status_snapshot(root(), SESSION, Some(run))
        .await
        .unwrap();
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Completed));
}

#[tokio::test]
async fn pi_turn_and_opencode_step_steers_both_settle_without_resend() {
    let body = sample(PI_DELIVERY, "interrupt-with-steer");
    let pi = &body["steer_send_status"];
    let steer_run = pi["run_id"].as_str().unwrap();
    let interrupt = send_reply("session.send_status", &body["interrupt_send_status"]);
    assert_eq!(interrupt.delivered, Some(LlmRunnerDeliveredAs::Turn));
    assert_pending(
        "session.send",
        &body["send_reply"],
        r#"["prefrontal-core","interrupt"]"#,
    );
    assert_ne!(interrupt.response.run_id(), Some(steer_run));
    let old_run = "cancelled-run";
    // The Pi capture's README records OpenCode's two different wire fields.
    // This control is derived from that description, not a second host capture.
    let mut opencode_status = body["stopped_run_status"].clone();
    opencode_status["final_step_finish_reason"] = json!("error");
    let opencode = json!({"state":"finished", "run_id":old_run, "delivered":{"as":"step", "ref":"old-run-step"}});
    for (receipt, status, as_, run, finish) in [
        (
            pi,
            &body["stopped_run_status"],
            LlmRunnerDeliveredAs::Turn,
            steer_run,
            "aborted",
        ),
        (
            &opencode,
            &opencode_status,
            LlmRunnerDeliveredAs::Step,
            old_run,
            "error",
        ),
    ] {
        let decoded = send_reply("session.send_status", receipt);
        assert_eq!(decoded.delivered, Some(as_));
        assert_eq!(decoded.response.run_id(), Some(run));

        let wire = runner(
            PI_DELIVERY,
            &[
                ("session.send_status", Ok(receipt.clone())),
                ("run.status", Ok(status.clone())),
            ],
        );
        let scratch = prefrontal_core_store::ScratchDir::new("pi-steer-receipt");
        let store = crate::test_support::runner::store_with_broca_task(&scratch, SESSION);
        let consumer = wire.consumer_with_store(store.clone());
        let status = consumer
            .status_snapshot(root(), SESSION, Some(old_run))
            .await
            .unwrap();
        assert_eq!(status.state, Some(LlmRunnerLineageRunState::Cancelled));
        assert_eq!(status.final_step_finish_reason.as_deref(), Some(finish));
        assert!(!status.provider_refused());
        assert_eq!(
            map_status_snapshot(&status, false),
            CanonicalStatus::Terminal {
                kind: TerminalKind::Interrupted
            }
        );
        let pending = PendingSteer {
            request: json!({"send_id":"steer", "prompt":"instruction"}),
            run_id: Some(old_run.into()),
            ..Default::default()
        };
        assert!(
            confirm_terminal_steer_delivery(&status, "steer", &pending, None, |_| async {
                panic!("the explicit undelivered list must settle delivery without reading history")
            })
            .await
            .unwrap()
        );
        let state = LlmRunnerRunState {
            queued_send_ids: vec!["steer".into()],
            pending_steers: [("steer".into(), pending)].into(),
            ..Default::default()
        };
        let task = "bg_scope_refusal";
        store
            .set_task_substrate_run_json(
                task,
                Some(&serde_json::to_string(&state).unwrap()),
                now_ms(),
            )
            .unwrap();
        let executor = LlmRunnerEffectExecutor::new(
            consumer,
            store.clone(),
            scratch.path().to_owned(),
            Default::default(),
        );
        assert_eq!(
            executor
                .follow_noncompleted_run_steers(SESSION)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            executor
                .follow_noncompleted_run_steers(SESSION)
                .await
                .unwrap(),
            0
        );
        let state = parse_run_state(&store.get_task(task).unwrap().unwrap());
        assert_eq!(state.completed_steers, ["steer"]);
        assert!(state.pending_steers.is_empty());
        assert!(state.queued_send_ids.is_empty());
        assert!(state.undelivered_owner_steers.is_empty());
        let calls = wire.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|(_, _, call)| call["method"] == "session.send_status")
                .count(),
            1
        );
        assert!(calls
            .iter()
            .all(|(_, _, call)| call["method"] != "session.send"));
    }
}

#[tokio::test]
async fn pi_private_user_command_and_status_are_relayed() {
    let sample = sample(PI_DELIVERY, "user-commands");
    let BaselineAnswer::Ready(baseline) =
        baseline_from_baseline_reply(&sample["baseline"]).unwrap()
    else {
        panic!("commands were not admitted")
    };
    assert_eq!(baseline["user_commands"][0]["name"], "probe-status");
    assert_eq!(baseline["user_commands"][0]["provider"], "aft");
    let wire = runner(
        PI_DELIVERY,
        &[
            (
                crate::user_commands::INVOKE,
                Ok(sample["invocation_reply"].clone()),
            ),
            (crate::user_commands::STATUS, Ok(sample["status"].clone())),
        ],
    );
    let consumer = wire.consumer();
    let invoked = consumer
        .user_command_relay(
            SESSION,
            crate::user_commands::INVOKE,
            json!({"name":"probe-status", "input":"words", "invocation_id":"sample"}),
        )
        .await
        .unwrap();
    assert_eq!(invoked["reply"]["state"], "done");
    assert_eq!(invoked["reply"]["text"], "PI_PRIVATE_COMMAND_REPLY");
    assert!(invoked["call_key"].as_str().unwrap().starts_with("uc_"));
    let status = consumer
        .user_command_relay(
            SESSION,
            crate::user_commands::STATUS,
            json!({"call_key":invoked["call_key"]}),
        )
        .await
        .unwrap();
    assert_eq!(
        status,
        json!({"state":"done", "progress":[], "text":"PI_PRIVATE_COMMAND_REPLY"})
    );
    let calls = wire.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|(_, _, body)| body["method"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "role.describe",
            "session.user_command",
            "session.user_command_status"
        ]
    );
}

#[test]
fn pi_legacy_retention_limits_single_use_sends_and_expiry_is_a_refusal() {
    let describe = sample(PI_DELIVERY, "role-describe");
    let mut request = json!({"prompt":"work"});
    LlmRunnerConsumer::project_send_capabilities(
        "oneshot-sample",
        &mut request,
        Some(describe),
        true,
    )
    .unwrap();
    assert_eq!(request["retention"], 604800);
    assert!(request.get("retention_policy").is_none());
    let sample = sample(PI_DELIVERY, "retention");
    let refusal = module_error("session.send", &sample["head_retention_refusal"]);
    assert!(
        matches!(refusal, LlmRunnerConsumerError::Module { code, detail: Some(detail), .. }
        if code == "invalid_params" && detail["field"] == "retention")
    );
    assert_pending(
        "session.send",
        &sample["worker_send_reply"],
        r#"["prefrontal-core","short-retention"]"#,
    );
    let expiry = sample["expired"]["session.head"]["detail"]["expired_at_ms"]
        .as_u64()
        .unwrap();
    for op in [
        "session.head",
        "session.read",
        "run.status",
        "run.result",
        "session.retract",
    ] {
        let error = module_error(op, &sample["expired"][op]);
        assert!(
            matches!(&error, LlmRunnerConsumerError::Module { code, detail: Some(detail), .. }
            if code == "expired" && detail["expired_at_ms"] == expiry),
            "{op}"
        );
        if op == "session.read" {
            assert!(
                session_read_gone(&error),
                "an expired session cannot be read again"
            );
        }
    }
}

#[tokio::test]
async fn pi_omits_prefrontal_limits_and_handles_runner_limit_results() {
    let description = sample(PI_LIMITS, "role-describe");
    let mut send = json!({"send_id":"s", "prompt":"work", "stop_when":{"max_steps":1}, "generation":{"max_output_tokens":19}});
    send_policy::apply_substrate_send_policy(
        &mut send,
        WorkerSubstrate::ThalamusOpencode,
        Some(&description),
        true,
    )
    .unwrap();
    assert!(send.get("stop_when").is_none());
    assert!(send.get("generation").is_none());
    let surface = sample(PI_LIMITS, "pi-surface");
    let step = sample(PI_LIMITS, "pi-step");
    assert_eq!(surface["run_start"]["asks"], "limit");
    assert_eq!(step["asks"]["every_step"], true);
    // The captured replies show a 19-token cap on Pi's own surface, not on a
    // prefrontal send.
    for capture in [surface, step] {
        assert_eq!(capture["limits"]["max_output_tokens"], 19);
    }

    let capture = sample(PI_LIMITS, "run-result-max-steps");
    let run = capture["run_id"].as_str().unwrap();
    let result = runner(PI_LIMITS, &[("run.result", Ok(capture.clone()))])
        .consumer()
        .run_result(root(), SESSION, run)
        .await
        .unwrap();
    assert_eq!(result.state, LlmRunnerLineageRunState::MaxSteps);
    assert_eq!(result.finish_member, Some(json!("tool_calls")));
    assert!(result.final_message.is_none());
    assert!(result.error.is_none());
    assert_eq!(result.usage.unwrap()["steps"], 1);
}
