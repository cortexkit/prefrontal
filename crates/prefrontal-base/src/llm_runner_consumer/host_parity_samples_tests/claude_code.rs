use super::*;
use crate::fetch_plan::admission::{baseline_from_baseline_reply, BaselineAnswer};
use crate::runner_head_refresh::{refresh_request, validate_refresh_reply};

fn text_has(message: &LlmRunnerReadPageMessage, expected: &str) -> bool {
    message.parts.iter().any(|part| match part {
        LlmRunnerReadPagePart::Canonical(CanonicalPart::Text { text })
        | LlmRunnerReadPagePart::Injected { text } => text.contains(expected),
        _ => false,
    })
}

#[tokio::test]
async fn claude_pre_user_reads_show_each_transformed_prompt_once() {
    let capture = sample(CLAUDE, "pre-user-read");
    let consumer = runner(CLAUDE, &[("session.read", Ok(capture))]).consumer();
    assert!(consumer.step_hooks_advertised().await.pre_user);
    let page = consumer
        .read_page(root(), SESSION, None, 100)
        .await
        .unwrap();
    let users: Vec<_> = page.messages.iter().filter(|m| m.role == "user").collect();
    assert_eq!(users.len(), 2);
    for (user, ordinal, text) in [
        (users[0], 1, "HOOKED: first prompt"),
        (users[1], 4, "HOOKED: later prompt"),
    ] {
        assert_eq!(user.ordinal, ordinal);
        assert_eq!(
            user.parts,
            [CanonicalPart::Text { text: text.into() }.into()]
        );
    }
}

#[tokio::test]
async fn claude_read_and_raw_history_keep_duplicate_send_ids_scoped_to_the_sender() {
    let wire = runner(
        CLAUDE,
        &[
            ("session.read", Ok(sample(CLAUDE, "send-ids-read"))),
            (
                "session.history",
                Ok(sample(CLAUDE, "send-ids-raw-history")),
            ),
        ],
    );
    let consumer = wire.consumer();
    let mut user_ids = Vec::new();
    for (op, params) in [
        ("session.read", json!({"include_send_ids":true})),
        (
            "session.history",
            json!({"form":"raw", "include_send_ids":true}),
        ),
    ] {
        let value: Value = consumer
            .call_typed(root(), SESSION, op, params)
            .await
            .unwrap();
        let rows = value["messages"].as_array().unwrap();
        let users: Vec<_> = rows.iter().filter(|m| m["role"] == "user").collect();
        assert_eq!(users.len(), 2);
        assert_eq!(
            (&users[0]["sender"], &users[1]["sender"]),
            (&json!("prefrontal-core"), &json!("aft"))
        );
        assert!(users.iter().all(|m| m["send_id"] == "shared-key"));
        assert!(rows
            .iter()
            .filter(|m| m["role"] == "assistant")
            .all(|m| m.get("send_id").is_none()));
        user_ids.push(
            users
                .iter()
                .map(|user| user["mid"].clone())
                .collect::<Vec<_>>(),
        );
    }
    assert_eq!(user_ids[0], user_ids[1]);
    assert_ne!(user_ids[0][0], user_ids[0][1]);

    let page = consumer
        .read_page(root(), SESSION, None, 100)
        .await
        .unwrap();
    let users: Vec<_> = page.messages.iter().filter(|m| m.role == "user").collect();
    assert_eq!(users.len(), 2);
    assert_eq!((users[0].ordinal, users[1].ordinal), (1, 4));
    let canonical = serde_json::to_value(page).unwrap();
    assert!(canonical["messages"]
        .as_array()
        .unwrap()
        .iter()
        .all(|m| m.get("send_id").is_none()));
}

#[tokio::test]
async fn claude_call_and_notice_yield_leave_a_step_receipt_and_one_later_notice() {
    for (group, sender, reason, trigger_text) in [
        (
            "call_yield",
            "app",
            "person_message",
            "PERSON: use the new checkpoint",
        ),
        (
            "notice_yield",
            "prefrontal-core",
            "urgent_notice",
            "URGENT: use the new checkpoint",
        ),
    ] {
        let load = |name| sample(CLAUDE, &format!("cc-{}-{name}", group.replace('_', "-")));
        let sent = send_reply("session.send", &load("send"));
        assert_eq!(
            sent.response,
            LlmRunnerSendResponse::Pending {
                submission_id: Some(format!(r#"["{sender}","steer"]"#)),
                send_awaits: None,
            }
        );
        assert_eq!(sent.delivered, None);
        let steer = load("send-status");
        let late = load("late-send-status");
        let read = load("late-read");
        let wire = runner(
            CLAUDE,
            &[
                ("run.status", Ok(load("run-status"))),
                ("session.read", Ok(read.clone())),
            ],
        );
        let consumer = wire.consumer();
        assert!(consumer.mode3_feature_advertised(group).await);
        let steer = send_reply("session.send_status", &steer);
        let late = send_reply("session.send_status", &late);
        assert_eq!(steer.delivered, Some(LlmRunnerDeliveredAs::Step));
        assert_eq!(late.delivered, Some(LlmRunnerDeliveredAs::Turn));
        assert!(matches!(
            steer.response,
            LlmRunnerSendResponse::Finished { .. }
        ));
        assert!(matches!(
            late.response,
            LlmRunnerSendResponse::Finished { .. }
        ));
        let run = steer.response.run_id().unwrap();
        assert_ne!(Some(run), late.response.run_id());
        let status = consumer
            .status_snapshot(root(), SESSION, Some(run))
            .await
            .unwrap();
        assert_eq!(status.state, Some(LlmRunnerLineageRunState::Completed));
        assert_eq!(status.final_step_finish_reason.as_deref(), Some("end_turn"));
        assert_eq!(status.undelivered_steers, Some(vec![]));

        let page = consumer
            .read_page(root(), SESSION, None, 100)
            .await
            .unwrap();
        let tool_id = "toolu_standin_0001_0";
        let issued = &page.messages[2];
        let interim = &page.messages[3];
        assert!(matches!(
            &issued.parts[1],
            LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolCall { name, call_id, .. })
                if name == "bash" && call_id.as_deref() == Some(tool_id)
        ));
        assert!(matches!(
            &interim.parts[0],
            LlmRunnerReadPagePart::Canonical(CanonicalPart::ToolResult { call_id, content, is_error: false })
                if call_id.as_deref() == Some(tool_id) && content[0]["text"] == "HANDED_BACK_INTERIM"
        ));
        assert_eq!(
            issued.tool_call_ids.get(&1).map(String::as_str),
            Some(tool_id)
        );
        assert_eq!(
            interim.tool_call_ids.get(&0).map(String::as_str),
            Some(tool_id)
        );
        let late_rows: Vec<_> = page
            .messages
            .iter()
            .filter(|m| text_has(m, "LATE_WORK_DONE"))
            .collect();
        assert_eq!(late_rows.len(), 1);
        assert_eq!(late_rows[0].ordinal, 7);
        assert!(late_rows[0].notice);
        assert!(text_has(&page.messages[4], trigger_text));
        assert_eq!(page.messages[4].notice, group == "notice_yield");
        let row = &read["messages"][6];
        assert_eq!(row["sender"], "aft");
        assert_eq!(row["run"]["run_id"].as_str(), late.response.run_id());
        let call = "msg_standin_0001/toolu_standin_0001_0";
        assert!(text_has(late_rows[0], call));
        assert_eq!(row["send_id"], format!("call_yield:{call}"));
        let request = load("tool-yield-request");
        assert_eq!(request["name"], "tool.yield");
        assert_eq!(
            request["arguments"],
            json!({"call_key":call, "reason":reason})
        );
        let finished = load("tool-finished");
        assert!(cortexkit_role_llm_runner::live::LiveEvent::decode_strict(&finished).is_ok());
        assert_eq!(finished["call_key"], call);
        assert_eq!(finished["outcome"], "ok");
    }
}

#[tokio::test]
async fn claude_relaunch_replies_preserve_history_and_report_pending_failure() {
    let request = refresh_request(Default::default(), "immediately", 1);
    let reply = validate_refresh_reply(&request, Ok(sample(CLAUDE, "refresh-reply"))).unwrap();
    assert_eq!(reply["applies_from_next_run"], true);
    assert_eq!(reply["run_in_progress"], false);
    let baseline = |name| {
        let reply = sample(CLAUDE, name);
        match baseline_from_baseline_reply(&reply).unwrap() {
            BaselineAnswer::Ready(value) => value,
            BaselineAnswer::NotYet => panic!("relaunch baseline is not ready"),
        }
    };
    let applied = baseline("refresh-baseline-applied");
    let failed = baseline("refresh-baseline-failed");
    assert_eq!(applied["accepted_generation"], 1);
    assert_eq!(applied["applied_generation"], 1);
    assert_eq!(applied["tool_names"], json!(["echo", "shout"]));
    assert_eq!(failed["accepted_generation"], 1);
    assert_eq!(failed["applied_generation"], 0);
    assert_eq!(failed["pending"]["generation"], 1);
    assert_eq!(failed["pending_failure"]["attempts"], 1);

    let before = sample(CLAUDE, "refresh-history-before");
    let after = sample(CLAUDE, "refresh-history-after");
    assert_eq!(before["history_version"], after["history_version"]);
    assert_eq!(before["incarnation"], after["incarnation"]);
    let before = before["messages"].as_array().unwrap();
    let after = after["messages"].as_array().unwrap();
    assert_eq!(before.len(), 3);
    assert!(after.len() > before.len());
    assert_eq!(before, &after[..before.len()]);

    let failure = sample(CLAUDE, "session-refresh-failed");
    let frame = serde_json::to_vec(&json!({"kind":"control", "event":failure})).unwrap();
    let event = parse_subscription_event("cc-tool-relaunch-fails", &frame, false)
        .unwrap()
        .session_refresh_failed
        .unwrap();
    assert_eq!(event.session, "cc-tool-relaunch-fails");
    assert_eq!(event.generation, 1);
    assert_eq!(failed["pending_failure"]["reason"], event.reason);
    let consumer = runner(
        CLAUDE,
        &[("run.status", Ok(sample(CLAUDE, "refresh-run-error")))],
    )
    .consumer();
    let status = consumer
        .status_snapshot(root(), SESSION, Some("failed-run"))
        .await
        .unwrap();
    assert_eq!(status.state, Some(LlmRunnerLineageRunState::Error));
    assert_eq!(
        map_status_snapshot(&status, false),
        CanonicalStatus::Terminal {
            kind: TerminalKind::Crashed
        }
    );
    assert_eq!(
        status.error.as_ref().unwrap()["class"],
        "host_relaunch_failed"
    );
    assert_eq!(status.error.as_ref().unwrap()["message"], event.reason);
    assert_eq!(status.usage.as_ref().unwrap()["steps"], 0);
}
