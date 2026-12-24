use super::*;
use crate::fetch_plan::admission;
use cortexkit_role_llm_runner::read::HeadMeta;
use prefrontal_core::manager::WorkerSubstrate;

pub(super) async fn head(set: &str, body: Value) -> Value {
    runner(set, &[("session.head", Ok(body))])
        .consumer()
        .session_head(root(), SESSION)
        .await
        .unwrap()
}

#[tokio::test]
async fn pi_head_keeps_the_callers_sender_grant() {
    for (caller, owner, interrupt, idle_start) in [
        ("prefrontal-core", true, true, true),
        ("stopper", false, true, false),
        ("notifier", false, false, true),
    ] {
        let body = head(
            PI_SHARED,
            sample(PI_SHARED, &format!("head-sender-{caller}")),
        )
        .await;
        let parsed: HeadMeta = serde_json::from_value(body).unwrap();
        let sender = parsed.sender.unwrap();
        assert_eq!(
            (sender.owner, sender.interrupt),
            (owner, interrupt),
            "{caller}"
        );
        let mut modes = vec!["tool_result", "turn_system_cleared", "steer"];
        if idle_start {
            modes.push("idle_start");
        }
        assert_eq!(
            serde_json::to_value(sender).unwrap()["modes"],
            json!(modes),
            "{caller}"
        );
    }
    let body = head(PI_SHARED, sample(PI_SHARED, "head-sender-occipital")).await;
    assert!(body.get("sender").is_none());
    assert!(serde_json::from_value::<HeadMeta>(body)
        .unwrap()
        .sender
        .is_none());
}

#[tokio::test]
async fn pi_wake_directives_are_admitted_without_changing_terminal_or_answer_text() {
    let description = sample(PI_SHARED, "role-describe");
    let mut send = json!({"send_id":"s", "prompt":"work", "directives":["wake"]});
    send_policy::apply_substrate_send_policy(
        &mut send,
        WorkerSubstrate::ThalamusOpencode,
        Some(&description),
        true,
    )
    .unwrap();
    assert_eq!(send["directives"], json!(["wake"]));
    let refusal = module_error("session.send", &sample(PI_SHARED, "directives-refusal"));
    assert!(
        matches!(refusal, LlmRunnerConsumerError::Module { code, detail: Some(detail), .. }
        if code == "invalid_params" && detail["field"] == "directives")
    );

    let result = sample(PI_SHARED, "directives-run-result");
    let status = sample(PI_SHARED, "directives-run-status");
    let consumer = runner(
        PI_SHARED,
        &[
            ("run.result", Ok(result.clone())),
            ("run.status", Ok(status.clone())),
        ],
    )
    .consumer();
    let run = result["run_id"].as_str().unwrap();
    let decoded = consumer.run_result(root(), SESSION, run).await.unwrap();
    assert_eq!(decoded.state, LlmRunnerLineageRunState::Completed);
    assert_eq!(
        decoded.final_message.unwrap().text,
        "Check again.\n<wake in=\"90s\">check progress</wake>"
    );
    let decoded = consumer
        .status_snapshot(root(), SESSION, Some(run))
        .await
        .unwrap();
    assert_eq!(map_status_snapshot(&decoded, false), CanonicalStatus::Idle);
    for (op, capture) in [("run.result", &result), ("run.status", &status)] {
        let body: Value = consumer
            .call_typed(root(), SESSION, op, json!({"run_id":run}))
            .await
            .unwrap();
        assert_eq!(&body, capture);
        assert_eq!(
            body["directives"],
            json!([{"name":"wake", "in_ms":90000, "note":"check progress"}])
        );
    }
}

#[tokio::test]
async fn pi_system_text_default_admission_uses_a_plan_and_preserves_the_refusal() {
    let send = sample(PI_SHARED, "system-text-default-send");
    let status = sample(PI_SHARED, "system-text-default-run-status");
    let consumer = runner(PI_SHARED, &[("run.status", Ok(status))]).consumer();
    assert!(consumer.system_text_default_advertised().await);
    let refused = module_error(
        "session.send",
        &sample(PI_SHARED, "system-text-default-refusal"),
    );
    assert!(
        matches!(refused, LlmRunnerConsumerError::Module { code, detail: Some(detail), .. }
        if code == "system_text_preset_required" && admission::is_plan_fetch_refusal(&code)
            && detail["provider"] == "prefrontal-core")
    );

    let run = send["run_id"].as_str().unwrap();
    let reply = send_reply("session.send", &send);
    assert_eq!(reply.delivered, Some(LlmRunnerDeliveredAs::Turn));
    assert_eq!(reply.response.run_id(), Some(run));
    let baseline = admission::baseline_from_send_reply(&send).unwrap();
    assert_eq!(baseline["applied_generation"], 0);
    assert!(baseline["items"]
        .as_array()
        .unwrap()
        .iter()
        .any(|item| { item["provider"] == "prefrontal-core" && item["item"] == "system_text" }));
    let status = consumer
        .status_snapshot(root(), SESSION, Some(run))
        .await
        .unwrap();
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Completed));

    let catalog = sample(PI_SHARED, "system-text-default-provider-request");
    assert_eq!(catalog["name"], "tool.catalog");
    assert_eq!(catalog["arguments"]["preset"], "worker");
    assert!(catalog["arguments"]["system_text"]["params"]["role"].is_string());
    assert!(catalog["arguments"]["system_text"].get("preset").is_none());
}

#[tokio::test]
async fn pi_run_usage_is_measured_and_head_usage_survives_undo() {
    let result = sample(PI_SHARED, "usage-run-result");
    let run = result["run_id"].as_str().unwrap();
    let consumer = runner(
        PI_SHARED,
        &[
            ("run.result", Ok(result.clone())),
            ("run.status", Ok(sample(PI_SHARED, "usage-run-status"))),
        ],
    )
    .consumer();
    let result = consumer.run_result(root(), SESSION, run).await.unwrap();
    let status = consumer
        .status_snapshot(root(), SESSION, Some(run))
        .await
        .unwrap();
    assert_eq!(result.usage, status.usage);
    let usage = result.usage.as_ref().unwrap();
    let counts = broca_usage_from_value(Some(usage)).unwrap();
    assert_eq!(
        (
            counts.input_tokens,
            counts.output_tokens,
            counts.reasoning_tokens
        ),
        (22, 4, Some(0))
    );
    assert_eq!(usage["steps"], 2);
    assert_eq!(usage["by_model"][0]["model"], "probe");
    assert_eq!(usage["by_model"][0]["input_tokens"], 22);

    let before = head(
        PI_SHARED,
        sample(PI_SHARED, "session-usage-head-before-undo"),
    )
    .await;
    let after = head(
        PI_SHARED,
        sample(PI_SHARED, "session-usage-head-after-undo"),
    )
    .await;
    assert_eq!(before["history_version"], 0);
    assert_eq!(after["history_version"], 1);
    assert_eq!(before["last_ordinal"], 8);
    assert_eq!(after["last_ordinal"], 6);
    assert_eq!(before["usage"], after["usage"]);
    assert!(after["usage"]["since"]
        .as_str()
        .unwrap()
        .starts_with("run_"));
    assert_eq!(broca_usage_from_value(after.get("usage")), Some(counts));
}
