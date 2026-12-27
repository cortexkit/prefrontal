use super::*;

mod upstream;

#[test]
fn head_spend_limit_capture_round_trips_the_limit_and_card() {
    let reply: Value = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/thalamus-spend-pause-readers-v1/session-head.json"
    ))
    .unwrap();
    let expected = reply.get("last_run_spend_limit").unwrap().clone();
    let head: cortexkit_role_llm_runner::read::HeadMeta =
        serde_json::from_value(decode_head_reply(reply).unwrap()).unwrap();

    assert_eq!(json!(head)["last_run_spend_limit"], expected);
}

#[test]
fn head_spend_limit_is_optional_on_older_replies() {
    let reply: Value = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/thalamus-limit-window-v2/session-head.json"
    ))
    .unwrap();
    let head: cortexkit_role_llm_runner::read::HeadMeta =
        serde_json::from_value(decode_head_reply(reply).unwrap()).unwrap();

    assert_eq!(head.last_run_state.as_ref().unwrap().state, "error");
    assert!(json!(head).get("last_run_spend_limit").is_none());
}

#[test]
fn spend_limit_samples_keep_the_runner_paused_with_or_without_a_card() {
    let published: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("spend-limit-pause.json").unwrap(),
    )
    .unwrap();
    let mut without_card = published.clone();
    for member in ["status", "result", "event"] {
        without_card[member]["spend_limit"]
            .as_object_mut()
            .unwrap()
            .remove("card_id");
    }
    for sample in [published, without_card] {
        let detail = &sample["status"]["spend_limit"];
        let status = decode_run_status_reply_for_test(sample["status"].clone());
        assert!(status.is_spend_limit_pause());
        assert_eq!(json!(status.spend_limit), *detail);
        assert!(status.runner_wait_at(1_900_000_900_001));
        assert_eq!(
            map_status_snapshot(&status, false),
            CanonicalStatus::Waiting {
                on: WaitingOn::Paused
            }
        );

        let result: LlmRunnerRunResult = serde_json::from_value(sample["result"].clone()).unwrap();
        assert_eq!(result.state, LlmRunnerLineageRunState::Paused);
        assert_eq!(result.reason.as_deref(), Some("spend_limit"));
        assert_eq!(json!(result.spend_limit), *detail);
        assert!(result.final_message.is_none());

        for field in ["event", "unit"] {
            let mut frame = json!({"kind":"control"});
            frame[field] = sample["event"].clone();
            if field == "unit" {
                frame[field]["type"] = json!("paused");
            }
            let event =
                parse_subscription_event("broca:sample", frame.to_string().as_bytes(), false)
                    .unwrap();
            assert!(event.status_changed, "{field}");
            assert_eq!(event.run_id.as_deref(), Some("example-run"), "{field}");
            assert_eq!(
                event.run_observation,
                Some(HarnessRunObservation::Paused),
                "{field}"
            );
            let outcome = event.run_outcome.unwrap();
            assert_eq!(outcome.pause_reason, Some(LlmRunnerPauseReason::SpendLimit));
            assert_eq!(json!(outcome.spend_limit), *detail);
            assert!(run_outcome_report(&outcome).is_none());
        }
    }
}

/// The Spending Tracker may say more about a limit than we know, and the runners pass that on.
#[test]
fn unknown_members_of_a_spending_pause_or_of_an_error_change_nothing() {
    let more = |value: &mut Value| {
        value["causes"] = json!([{"code": "example_cause", "group": "limit"}]);
        value["not_known_yet"] = json!({"nested": [1, null]});
    };
    let published: Value = serde_json::from_str(
        cortexkit_role_llm_runner::vectors::file("spend-limit-pause.json").unwrap(),
    )
    .unwrap();
    let mut longer = published.clone();
    for member in ["status", "result", "event"] {
        more(&mut longer[member]["spend_limit"]);
        more(&mut longer[member]["spend_limit"]["limit"]);
    }
    let read = |sample: &Value| {
        let status = decode_run_status_reply_for_test(sample["status"].clone());
        assert!(status.is_spend_limit_pause());
        let result: LlmRunnerRunResult = serde_json::from_value(sample["result"].clone()).unwrap();
        let frame = json!({"kind": "control", "event": sample["event"]});
        let event =
            parse_subscription_event("broca:sample", frame.to_string().as_bytes(), false).unwrap();
        json!([
            status.spend_limit,
            result.spend_limit,
            event.run_outcome.unwrap().spend_limit
        ])
    };
    assert_eq!(read(&longer), read(&published));

    let head: Value = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/thalamus-spend-pause-readers-v1/session-head.json"
    ))
    .unwrap();
    let mut longer = head.clone();
    more(&mut longer["last_run_spend_limit"]);
    more(&mut longer["last_run_spend_limit"]["limit"]);
    let read = |head: Value| {
        let head: cortexkit_role_llm_runner::read::HeadMeta =
            serde_json::from_value(decode_head_reply(head).unwrap()).unwrap();
        json!(head)["last_run_state"].clone()
    };
    assert_eq!(read(longer), read(head));

    let ended = |error: Value| {
        let status = decode_run_status_reply_for_test(json!({"state": "error", "error": error}));
        let result: LlmRunnerRunResult = serde_json::from_value(
            json!({"run_id": "example-run", "state": "error", "error": error}),
        )
        .unwrap();
        (
            map_status_snapshot(&status, false),
            result.state,
            result.final_message,
        )
    };
    let error = json!({"class": "permanent", "provider_code": "account_selection_final",
        "cause": "spending_placement_changed", "message": "example"});
    let mut longer = error.clone();
    more(&mut longer);
    longer["detail"] = json!({"causes": [{"code": "example_cause", "group": "limit"}]});
    assert_eq!(ended(longer), ended(error));
}
