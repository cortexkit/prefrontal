use super::*;
use prefrontal_base::routing_cooldown::DecisionSurface;
use prefrontal_base::structured_output::SEND_FIELD;
use prefrontal_campaign::consult::runtime::SelectedSuccessorRoute;
use prefrontal_campaign::consult::seat_prompt::PreviousSeatPrompt;
use prefrontal_core::consult::{FenceOutcome, LlmAttemptRecord};
use sha2::{Digest, Sha256};

const TOOLS: [SeatRecordTool; 2] = [SeatRecordTool::Claim, SeatRecordTool::Finding];
const MARKER: &str = "\n\nSEAT CARRIED ITEMS\n";
const BASE: &str = "Base prompt: preserve the user’s literal marker.\n\nSEAT CARRIED ITEMS\nUser material follows.\n";

fn context(attempt: &LlmAttemptRecord) -> Value {
    serde_json::from_str(attempt.registry_context_json.as_deref().unwrap()).unwrap()
}

fn session_error() -> Value {
    json!({"code": "session_error"})
}

fn output_cutoff() -> Value {
    json!({
        "code": "confirmed_terminal_no_output",
        "provider": {"class": "permanent", "provider_code": "output_ceiling"},
        "recovery": {"action": "reasoning_step_down", "from_variant": "high", "to_variant": "low"},
    })
}

fn refused_reply() -> Value {
    json!({
        "code": "member_reply_schema",
        "detail": "fixture: missing reply members",
        "structured_output": {"validation": "failed"},
    })
}

fn fail(seats: &Seats, attempt: &LlmAttemptRecord, error: Value) -> LlmAttemptRecord {
    assert!(matches!(
        seats
            .state
            .store
            .reject_llm_attempt_reply(&attempt.attempt_id, &error.to_string(), None, now(),)
            .unwrap(),
        FenceOutcome::Applied(_)
    ));
    seats.reload(attempt)
}

async fn record(module: &mut ModuleHarness, route: RouteHandle, tool: SeatRecordTool, id: &str) {
    let detail = format!("Full evidence assessment for {id}: café 🐝");
    let mut args = match tool {
        SeatRecordTool::Claim => {
            let mut args = claim();
            args["statement"] = json!(detail);
            args
        }
        SeatRecordTool::Finding => finding(&detail),
    };
    args["id"] = json!(id);
    let response = call(module, route, tool.tool_name(), args).await;
    assert_eq!(response["isError"], false, "{response}");
    assert_eq!(response["structuredContent"]["item_id"], id);
}

fn assert_listing(seats: &Seats, attempt: &LlmAttemptRecord, ids: &[&str]) -> String {
    let payload = seats.payload(attempt);
    let prompt = payload["prompt"].as_str().unwrap();
    let (base, listing) = prompt.rsplit_once(MARKER).expect("carry block is present");
    let suffix = &prompt[base.len()..];
    let json_start = listing.find('[').expect("listing contains a JSON array");
    let listed: Vec<Value> = serde_json::from_str(&listing[json_start..]).unwrap();
    assert_eq!(
        listed
            .iter()
            .map(|item| item["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ids
    );
    let rows = seats.rows(attempt);
    assert_eq!(
        rows.iter()
            .map(|row| row.item_id.as_str())
            .collect::<Vec<_>>(),
        ids
    );
    for (item, row) in listed.iter().zip(rows) {
        assert!(!row.withdrawn);
        assert_eq!(
            *item,
            serde_json::from_str::<Value>(&row.body_json).unwrap()
        );
        assert!(
            listing.contains(&row.body_json),
            "use the stored serialization in the listing"
        );
    }
    assert_eq!(
        context(attempt)["seat_carry_block"],
        json!({
            "bytes": suffix.as_bytes().len(),
            "sha256": format!("{:x}", Sha256::digest(suffix.as_bytes())),
        })
    );
    base.to_owned()
}

async fn submit_empty(seats: &Seats, prepared: &LlmAttemptRecord, tool: SeatRecordTool) -> Value {
    let sent = seats.sent(prepared);
    let manager = &seats.state.manager;
    match tool {
        SeatRecordTool::Claim => {
            seats.completed_submit_result(&sent);
            manager
                .campaign()
                .drive_due_consult_attempt(manager.owned_campaign_ports(), &sent, now())
                .await;
        }
        SeatRecordTool::Finding => {
            let reply = json!({"schema":"spec-member-reply-v1", "findings":[], "proposed_sections":[], "summary":"No inline findings"});
            assert!(manager.campaign().harvest_spec_member(
                manager.campaign_ports(),
                &sent,
                Some(&reply.to_string()),
                false,
                now()
            ));
        }
    }
    assert_eq!(seats.reload(&sent).state, LlmAttemptState::Replied);
    let verdicts = seats
        .state
        .store
        .list_verdicts_by_round(&sent.consult_id, sent.round)
        .unwrap();
    assert_eq!(verdicts.len(), 1);
    assert_eq!(verdicts[0].attempt_id, sent.attempt_id);
    let verdict: Value = serde_json::from_str(&verdicts[0].verdict_json).unwrap();
    verdict[match tool {
        SeatRecordTool::Claim => "claims",
        SeatRecordTool::Finding => "findings",
    }]
    .clone()
}

#[tokio::test]
async fn cutoff_session_error_and_repair_retry_harvest_carried_items_for_both_seats() {
    for tool in TOOLS {
        for error in [output_cutoff(), session_error(), refused_reply()] {
            let seats = Seats::new(tool);
            let first = seats.sent(&seats.prepare(0, true));
            let manager = &seats.state.manager;
            let consult = seats
                .state
                .store
                .get_consult(&first.consult_id)
                .unwrap()
                .unwrap();
            let mut module = seats.start().await;
            let route = bind(&mut module, 94, &first.session_id).await;
            for id in ["z", "m", "a"] {
                record(&mut module, route, tool, id).await;
            }
            let failed = fail(&seats, &first, error.clone());
            let retry = manager
                .campaign()
                .create_consult_successor(manager.campaign_ports(), &consult, &failed)
                .unwrap()
                .unwrap();
            let base = assert_listing(&seats, &retry, &["z", "m", "a"]);
            if error == output_cutoff() {
                assert_eq!(seats.payload(&retry)["model"]["variant"], "low");
            }
            if error == refused_reply() {
                assert!(base.contains("STRUCTURED OUTPUT REJECTED\n"));
                assert!(base.contains("fixture: missing reply members"));
            } else {
                assert_eq!(base, seats.payload(&first)["prompt"]);
            }
            let expected = seats
                .rows(&first)
                .iter()
                .map(|row| serde_json::from_str::<Value>(&row.body_json).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(submit_empty(&seats, &retry, tool).await, json!(expected));
            module.shutdown().await;
        }
    }
}

/// A seat whose run ends on an account limit (or a dated provider wall) is retried
/// as a same-strike replacement (`create_same_strike_replacement` with a retry
/// time, the path `schedule_account_limited_consult_episode` takes, as does the
/// provider-wall park for spec campaign seats in `consult/runtime/drive.rs`). The
/// replacement keeps the stopped run's whole record, withdrawals included, lists
/// its live items in the prompt, and those items reach the replacement's verdict.
#[tokio::test]
async fn same_strike_replacement_after_an_account_limit_keeps_recorded_items() {
    for tool in TOOLS {
        let seats = Seats::new(tool);
        let first = seats.sent(&seats.prepare(0, true));
        let manager = &seats.state.manager;
        let consult = seats
            .state
            .store
            .get_consult(&first.consult_id)
            .unwrap()
            .unwrap();
        let mut module = seats.start().await;
        let route = bind(&mut module, 94, &first.session_id).await;
        for id in ["z", "m", "a", "w"] {
            record(&mut module, route, tool, id).await;
        }
        let withdrawn = call(
            &mut module,
            route,
            tool.tool_name(),
            json!({"id": "w", "withdrawn": true, "reason": "the evidence changed"}),
        )
        .await;
        assert_eq!(withdrawn["isError"], false, "{withdrawn}");
        let failed = fail(
            &seats,
            &first,
            json!({"code": "account_limit_exhausted", "provider": {"class": "transient"}}),
        );
        let expected = seats
            .rows(&first)
            .iter()
            .filter(|row| !row.withdrawn)
            .map(|row| serde_json::from_str::<Value>(&row.body_json).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(expected.len(), 3);
        let replacement = manager
            .campaign()
            .create_same_strike_replacement(
                manager.campaign_ports(),
                &consult,
                &failed,
                "{}",
                now(),
                Some(now()),
            )
            .unwrap()
            .expect("a failed seat accepts a same-strike replacement");
        assert_eq!(replacement.attempt_n, first.attempt_n);
        assert_eq!(seats.reload(&first).state, LlmAttemptState::Failed);
        let rows = seats.rows(&replacement);
        assert_eq!(
            rows.iter()
                .map(|row| (row.item_id.as_str(), row.withdrawn))
                .collect::<Vec<_>>(),
            [("z", false), ("m", false), ("a", false), ("w", true)],
            "{tool:?}: the replacement must carry the whole record"
        );
        assert_eq!(rows[3].reason.as_deref(), Some("the evidence changed"));
        let payload = seats.payload(&replacement);
        let prompt = payload["prompt"].as_str().unwrap();
        let (_, listing) = prompt
            .rsplit_once(MARKER)
            .unwrap_or_else(|| panic!("{tool:?}: the replacement lists the recorded items"));
        let listed: Vec<Value> =
            serde_json::from_str(&listing[listing.find('[').unwrap()..]).unwrap();
        assert_eq!(listed, expected, "{tool:?}: only live items are listed");
        assert!(context(&replacement)["seat_carry_block"].is_object());
        assert_eq!(
            submit_empty(&seats, &replacement, tool).await,
            json!(expected),
            "{tool:?}: recorded items must reach the verdict"
        );
        module.shutdown().await;
    }
}

fn retry_with_literal_marker(seats: &Seats, failed: &LlmAttemptRecord) -> LlmAttemptRecord {
    let consult = seats
        .state
        .store
        .get_consult(&failed.consult_id)
        .unwrap()
        .unwrap();
    let mut frozen = seats.payload(failed);
    frozen["prompt"] = json!(BASE);
    frozen["model"]["variant"] = json!("high");
    let manager = &seats.state.manager;
    manager
        .campaign()
        .create_consult_successor_with_payload(
            manager.campaign_ports(),
            &consult,
            failed,
            &frozen.to_string(),
            None,
        )
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn replay_keeps_withdrawals_and_step_down_replaces_only_the_module_block() {
    for tool in TOOLS {
        let seats = Seats::new(tool);
        let first = seats.sent(&seats.prepare(0, true));
        let mut module = seats.start().await;
        let route = bind(&mut module, 94, &first.session_id).await;
        record(&mut module, route, tool, "x").await;
        record(&mut module, route, tool, "keep").await;
        let failed = fail(&seats, &first, session_error());
        let retry = seats.sent(&retry_with_literal_marker(&seats, &failed));
        assert_eq!(assert_listing(&seats, &retry, &["x", "keep"]), BASE);

        let retry_route = bind(&mut module, 95, &retry.session_id).await;
        let response = call(
            &mut module,
            retry_route,
            tool.tool_name(),
            json!({
                "id": "x", "withdrawn": true, "reason": "the evidence changed",
            }),
        )
        .await;
        assert_eq!(response["isError"], false, "{response}");
        assert_eq!(response["structuredContent"]["live_count"], 1);
        let withdrawn = seats.rows(&retry);
        assert!(withdrawn[0].withdrawn);

        let original_payload = seats.payload_bytes(&retry);
        let replay = retry_with_literal_marker(&seats, &seats.reload(&failed));
        assert_eq!(replay.attempt_id, retry.attempt_id);
        assert_eq!(seats.payload_bytes(&replay), original_payload);
        assert_eq!(seats.rows(&retry), withdrawn);

        let failed_again = fail(&seats, &retry, output_cutoff());
        let consult = seats
            .state
            .store
            .get_consult(&first.consult_id)
            .unwrap()
            .unwrap();
        let manager = &seats.state.manager;
        let step_down = manager
            .campaign()
            .create_consult_successor(manager.campaign_ports(), &consult, &failed_again)
            .unwrap()
            .unwrap();
        assert_eq!(assert_listing(&seats, &step_down, &["keep"]), BASE);
        assert_eq!(
            submit_empty(&seats, &step_down, tool).await[0]["id"],
            "keep"
        );

        // Supply the next round's view to the same reader that builds a new
        // attempt's prompt. It also supplies the base when another member takes the slot.
        let mut next = seats
            .state
            .store
            .get_consult_snapshot(&first.consult_id)
            .unwrap()
            .unwrap();
        next.consult.round += 1;
        for subject in [&step_down.subject_key[..], "slot0:other/model"] {
            let (prompt, _) = manager
                .campaign()
                .previous_round_seat(manager.campaign_ports(), &next, 0, subject, None)
                .unwrap();
            assert_eq!(prompt, PreviousSeatPrompt::Found(BASE.into()));
        }
        module.shutdown().await;
    }
}

fn selected(params: &Value) -> SelectedSuccessorRoute<'_> {
    SelectedSuccessorRoute {
        route_key: "selected/model",
        capacity_key: None,
        decision_id: "carry-selected",
        decision_surface: DecisionSurface::V1,
        prompt_params: params,
    }
}

#[tokio::test]
async fn selected_route_strips_carry_but_keeps_the_frozen_tool_offer() {
    for tool in TOOLS {
        let seats = Seats::new(tool);
        let first = seats.sent(&seats.prepare(0, true));
        let mut module = seats.start().await;
        let route = bind(&mut module, 94, &first.session_id).await;
        record(&mut module, route, tool, "a").await;
        let retry = retry_with_literal_marker(&seats, &fail(&seats, &first, session_error()));
        assert_eq!(assert_listing(&seats, &retry, &["a"]), BASE);
        let manager = &seats.state.manager;
        let consult = seats
            .state
            .store
            .get_consult(&first.consult_id)
            .unwrap()
            .unwrap();
        let failed = fail(&seats, &seats.sent(&retry), session_error());
        let moved = manager
            .campaign()
            .create_consult_successor_on_route(
                manager.campaign_ports(),
                &consult,
                &failed,
                Some(selected(&json!({}))),
            )
            .unwrap()
            .unwrap();
        assert!(seats.rows(&moved).is_empty());
        assert!(context(&moved).get("seat_carry_block").is_none());
        let moved_payload = seats.payload(&moved);
        let retry_payload = seats.payload(&retry);
        assert_eq!(moved_payload["prompt"], BASE);
        assert_eq!(context(&moved)["seat_recording"], tool.tool_name());
        for key in ["tools", SEND_FIELD] {
            assert_eq!(moved_payload[key], retry_payload[key]);
        }

        if tool == SeatRecordTool::Claim {
            let text = seats.sent(&seats.prepare(1, false));
            let text = fail(&seats, &text, session_error());
            let moved_text = manager
                .campaign()
                .create_consult_successor_on_route(
                    manager.campaign_ports(),
                    &consult,
                    &text,
                    Some(selected(&json!({}))),
                )
                .unwrap()
                .unwrap();
            seats.assert_offer(&moved_text, None);
            assert!(context(&moved_text).get("seat_carry_block").is_none());
            assert!(seats.rows(&moved_text).is_empty());
            assert_eq!(
                seats.payload(&moved_text)["prompt"],
                seats.payload(&text)["prompt"]
            );
        }
        module.shutdown().await;
    }
}

#[tokio::test]
async fn mismatched_carry_metadata_refuses_both_successor_routes_before_preparing() {
    let tool = SeatRecordTool::Claim;
    let seats = Seats::new(tool);
    let first = seats.sent(&seats.prepare(0, true));
    let mut module = seats.start().await;
    let route = bind(&mut module, 94, &first.session_id).await;
    record(&mut module, route, tool, "a").await;
    let retry = retry_with_literal_marker(&seats, &fail(&seats, &first, session_error()));
    let failed = fail(&seats, &seats.sent(&retry), session_error());
    let manager = &seats.state.manager;
    let store = &seats.state.store;
    let consult = store.get_consult(&first.consult_id).unwrap().unwrap();
    let attempts_before = store
        .get_consult_snapshot(&first.consult_id)
        .unwrap()
        .unwrap()
        .attempts
        .len();

    let mut wrong_prompt = seats.payload(&failed);
    let prompt = wrong_prompt["prompt"].as_str().unwrap();
    let prompt_bytes = prompt.len();
    // Same byte length, different digest.
    wrong_prompt["prompt"] = json!(format!("{}!", prompt.strip_suffix('\n').unwrap()));
    let mut wrong_length = failed.clone();
    let mut stamp = context(&failed);
    stamp["seat_carry_block"]["bytes"] = json!(prompt_bytes + 1);
    wrong_length.registry_context_json = Some(stamp.to_string());
    let params = json!({});
    for route in [None, Some(selected(&params))] {
        for (row, frozen) in [
            (&failed, wrong_prompt.to_string()),
            (&wrong_length, seats.payload_bytes(&failed)),
        ] {
            let error = manager
                .campaign()
                .create_consult_successor_with_payload(
                    manager.campaign_ports(),
                    &consult,
                    row,
                    &frozen,
                    route,
                )
                .unwrap_err();
            assert_eq!(error.code, "seat_carry_block_mismatch");
        }
    }
    assert_eq!(
        store
            .get_consult_snapshot(&first.consult_id)
            .unwrap()
            .unwrap()
            .attempts
            .len(),
        attempts_before
    );
    assert_eq!(seats.reload(&failed).state, LlmAttemptState::Failed);
    module.shutdown().await;
}

/// A ladder successor of a seat whose every recorded item was withdrawn sends no
/// listing. A same-strike replacement continues the same strike, so it keeps the
/// stopped attempt's record and lists its live items again.
#[tokio::test]
async fn withdrawn_record_sends_no_listing_and_same_strike_replacement_keeps_it() {
    for (tool, same_strike) in [
        (SeatRecordTool::Claim, false),
        (SeatRecordTool::Finding, true),
    ] {
        let seats = Seats::new(tool);
        let first = seats.sent(&seats.prepare(0, true));
        let mut module = seats.start().await;
        let route = bind(&mut module, 94, &first.session_id).await;
        record(&mut module, route, tool, "x").await;
        let first_failed = fail(&seats, &first, session_error());
        let retry = seats.sent(&retry_with_literal_marker(&seats, &first_failed));
        assert_eq!(assert_listing(&seats, &retry, &["x"]), BASE);
        let store = &seats.state.store;
        let consult = store.get_consult(&first.consult_id).unwrap().unwrap();
        let manager = &seats.state.manager;
        if same_strike {
            let tick = now();
            store
                .transition_llm_attempt(&retry.attempt_id, AttemptTrigger::BeginCancellation, tick)
                .unwrap();
            let canceling = seats.reload(&retry);
            assert_eq!(canceling.state, LlmAttemptState::Canceling);
            let replacement = manager
                .campaign()
                .create_same_strike_replacement(
                    manager.campaign_ports(),
                    &consult,
                    &canceling,
                    r#"{"code":"cancel_grace_expired"}"#,
                    tick,
                    None,
                )
                .unwrap()
                .unwrap();
            assert_eq!(replacement.attempt_n, retry.attempt_n);
            // The old listing is replaced by one built from the stopped attempt's
            // record, not appended to it.
            assert_eq!(assert_listing(&seats, &replacement, &["x"]), BASE);
        } else {
            let route = bind(&mut module, 95, &retry.session_id).await;
            let response = call(
                &mut module,
                route,
                tool.tool_name(),
                json!({
                    "id": "x", "withdrawn": true, "reason": "the evidence changed",
                }),
            )
            .await;
            assert_eq!(response["isError"], false, "{response}");
            let failed = fail(&seats, &retry, output_cutoff());
            let next = manager
                .campaign()
                .create_consult_successor(manager.campaign_ports(), &consult, &failed)
                .unwrap()
                .unwrap();
            assert!(seats.rows(&next).is_empty());
            assert!(context(&next).get("seat_carry_block").is_none());
            assert_eq!(seats.payload(&next)["prompt"], BASE);
        }
        module.shutdown().await;
    }
}
