use prefrontal_base::llm_runner_consumer::service_items::runner_wire_session;
use prefrontal_campaign::seat_record::SeatRecordTool;
use prefrontal_core::consult::{AttemptTrigger, ConsultStore, LlmAttemptState};
use serde_json::{json, Value};
use subc_client_rs::test_support::{FrameType, ModuleHarness};

use crate::bind_identity_tests::no_project_broca_bind;
use crate::RouteHandle;

mod carry;
mod fixture;
use fixture::{now, Seats};

async fn bind(module: &mut ModuleHarness, channel: u16, session: &str) -> RouteHandle {
    module
        .bind_route(no_project_broca_bind(
            channel,
            &runner_wire_session(session),
        ))
        .await
}

async fn call(
    module: &mut ModuleHarness,
    route: RouteHandle,
    name: &str,
    arguments: Value,
) -> Value {
    let corr = module
        .send_request(
            route,
            json!({"name": name, "arguments": arguments})
                .to_string()
                .into_bytes(),
        )
        .await;
    let reply = module.read_reply(route, corr).await;
    assert_eq!(
        reply.header.ty,
        FrameType::Response,
        "{name}: {:?}",
        reply.body
    );
    serde_json::from_slice(&reply.body).unwrap()
}

fn assert_refusal(response: Value, code: &str) {
    assert_eq!(response["isError"], true, "{response}");
    assert_eq!(response["errorCode"], code, "{response}");
}

fn assert_recorded(response: &Value, id: &str) {
    assert_eq!(response["isError"], false, "{response}");
    assert_eq!(
        response["structuredContent"],
        json!({"item_id": id, "live_count": 1})
    );
}

fn claim() -> Value {
    json!({
        "id": "only", "statement": "Recorded before submission", "stance": "support",
        "confidence": 0.8, "evidence_refs": [], "contra_evidence_refs": [],
        "target_claim_id": null, "withdrawn": null, "reason": null,
    })
}

fn finding(detail: &str) -> Value {
    json!({
        "id": "only", "category": "coherence", "section": "design", "blocking": true,
        "detail": detail, "question": null, "where": null, "withdrawn": null, "reason": null,
    })
}

#[tokio::test]
async fn unscoped_seat_records_and_dispatch_refuses_unoffered_wrong_tool_and_unknown_caller() {
    let seats = Seats::new(SeatRecordTool::Claim);
    let submit = seats.prepare(0, true);
    let text = seats.prepare(1, false);
    seats.assert_offer(&submit, Some("record_claim"));
    seats.assert_offer(&text, None);
    let submit = seats.sent(&submit);
    let text = seats.sent(&text);
    let mut module = seats.start().await;
    let submit_route = bind(&mut module, 94, &submit.session_id).await;
    let text_route = bind(&mut module, 95, &text.session_id).await;
    let missing_route = bind(&mut module, 96, "no-seat-attempt").await;

    assert_refusal(
        call(
            &mut module,
            submit_route,
            "record_finding",
            finding("wrong seat"),
        )
        .await,
        "wrong_tool_for_seat",
    );
    assert_refusal(
        call(&mut module, text_route, "record_claim", claim()).await,
        "recording_not_offered",
    );
    for payload in [claim(), json!(false)] {
        assert_refusal(
            call(&mut module, missing_route, "record_claim", payload).await,
            "not_caller_attempt",
        );
    }
    assert!(seats.rows(&submit).is_empty());
    assert!(seats.rows(&text).is_empty());
    assert_recorded(
        &call(&mut module, submit_route, "record_claim", claim()).await,
        "only",
    );
    assert_eq!(seats.rows(&submit)[0].item_id, "only");
    assert_eq!(seats.reload(&submit).state, LlmAttemptState::Sent);
    assert_eq!(seats.reload(&text).state, LlmAttemptState::Sent);
    module.shutdown().await;
}

#[tokio::test]
async fn spec_reviewers_have_independent_records_and_a_predecessor_cannot_write_to_its_successor() {
    let seats = Seats::new(SeatRecordTool::Finding);
    let one = seats.sent(&seats.prepare(0, true));
    let two = seats.sent(&seats.prepare(1, true));
    for seat in [&one, &two] {
        seats.assert_offer(seat, Some("record_finding"));
    }
    let mut module = seats.start().await;
    let one_route = bind(&mut module, 94, &one.session_id).await;
    let two_route = bind(&mut module, 95, &two.session_id).await;
    for (seat, route, detail) in [
        (&one, one_route, "first reviewer"),
        (&two, two_route, "second reviewer"),
    ] {
        assert_recorded(
            &call(&mut module, route, "record_finding", finding(detail)).await,
            "only",
        );
        assert_eq!(seats.rows(seat).len(), 1);
        assert_eq!(
            serde_json::from_str::<Value>(&seats.rows(seat)[0].body_json).unwrap()["detail"],
            detail
        );
    }
    let frozen = seats.rows(&one);
    let successor = seats.sent(&seats.successor(&one));
    assert_ne!(one.session_id, successor.session_id);
    let successor_before_delay = seats.rows(&successor);
    assert_refusal(
        call(
            &mut module,
            one_route,
            "record_finding",
            finding("late predecessor"),
        )
        .await,
        "attempt_settled",
    );
    assert_eq!(seats.rows(&one), frozen);
    assert_eq!(seats.rows(&successor), successor_before_delay);
    let successor_route = bind(&mut module, 96, &successor.session_id).await;
    assert_recorded(
        &call(
            &mut module,
            successor_route,
            "record_finding",
            finding("active successor"),
        )
        .await,
        "only",
    );
    assert_eq!(
        serde_json::from_str::<Value>(&seats.rows(&successor)[0].body_json).unwrap()["detail"],
        "active successor"
    );
    module.shutdown().await;
}

#[tokio::test]
async fn canceling_seat_records_and_its_grace_window_harvest_includes_the_item() {
    let seats = Seats::new(SeatRecordTool::Claim);
    let seat = seats.sent(&seats.prepare(0, true));
    let store = &seats.state.store;
    let tick = now();
    store
        .transition_llm_attempt(&seat.attempt_id, AttemptTrigger::BeginCancellation, tick)
        .unwrap();
    assert!(store
        .mark_cancel_attempted(&seat.attempt_id, tick + 10_000, tick, tick)
        .unwrap());
    let canceling = seats.reload(&seat);
    assert_eq!(canceling.state, LlmAttemptState::Canceling);
    assert!(tick < canceling.cancel_grace_at.unwrap());

    let mut module = seats.start().await;
    let route = bind(&mut module, 94, &seat.session_id).await;
    assert_recorded(
        &call(&mut module, route, "record_claim", claim()).await,
        "only",
    );
    seats.completed_submit_result(&canceling);
    let manager = &seats.state.manager;
    assert!(
        manager
            .campaign()
            .drive_canceling_consult_attempt(manager.owned_campaign_ports(), &canceling, tick)
            .await
    );
    assert_eq!(seats.reload(&seat).state, LlmAttemptState::Replied);
    let claims = seats.verdict_claims(&seat);
    assert_eq!(claims[0]["id"], "only");
    assert_eq!(claims[0]["statement"], claim()["statement"]);
    module.shutdown().await;
}

#[tokio::test]
async fn record_claim_beside_submit_result_is_merged_or_refused_in_close_order() {
    // A provider response can contain both calls. Model the two commit orders
    // by controlling when the completed submit_result becomes visible to harvest.
    for record_first in [true, false] {
        let seats = Seats::new(SeatRecordTool::Claim);
        let seat = seats.sent(&seats.prepare(0, true));
        let manager = &seats.state.manager;
        let mut module = seats.start().await;
        let route = bind(&mut module, 94, &seat.session_id).await;
        if record_first {
            assert_recorded(
                &call(&mut module, route, "record_claim", claim()).await,
                "only",
            );
        }
        seats.completed_submit_result(&seat);
        manager
            .campaign()
            .drive_due_consult_attempt(manager.owned_campaign_ports(), &seat, now())
            .await;
        assert_eq!(seats.reload(&seat).state, LlmAttemptState::Replied);
        if !record_first {
            assert_refusal(
                call(&mut module, route, "record_claim", claim()).await,
                "attempt_settled",
            );
        }
        let claims = seats.verdict_claims(&seat);
        assert_eq!(seats.rows(&seat).len(), usize::from(record_first));
        assert_eq!(claims.as_array().unwrap().len(), usize::from(record_first));
        if record_first {
            assert_eq!(claims[0]["id"], "only");
        }
        module.shutdown().await;
    }
}

/// A seat round that continues its answered session (`SeatSessionPlan::Continue`)
/// is a new attempt on the same session id. Its record_claim calls must record
/// on that live attempt; the answered round must not answer for it.
#[tokio::test]
async fn continued_seat_round_records_on_its_own_attempt() {
    let seats = Seats::new(SeatRecordTool::Claim);
    let first = seats.sent(&seats.prepare(0, true));
    let manager = &seats.state.manager;
    seats.completed_submit_result(&first);
    manager
        .campaign()
        .drive_due_consult_attempt(manager.owned_campaign_ports(), &first, now())
        .await;
    assert_eq!(seats.reload(&first).state, LlmAttemptState::Replied);

    let next = seats.continue_after(&first, 1);
    let context: Value =
        serde_json::from_str(next.registry_context_json.as_deref().unwrap()).unwrap();
    assert_eq!(
        context["prompt_layout"]["session"]["mode"], "continue",
        "{context}"
    );
    assert_eq!(context["seat_recording"], "record_claim", "{context}");
    assert_eq!(next.session_id, first.session_id);
    let next = seats.sent(&next);
    assert_eq!(next.state, LlmAttemptState::Sent);

    let mut module = seats.start().await;
    let route = bind(&mut module, 94, &next.session_id).await;
    let response = call(&mut module, route, "record_claim", claim()).await;
    assert_recorded(&response, "only");
    assert_eq!(seats.rows(&next).len(), 1);
    assert!(seats.rows(&first).is_empty());
    module.shutdown().await;
}

#[tokio::test]
async fn consult_scope_record_tools_dispatch_for_the_planned_seat() {
    for (tool, arguments) in [
        (SeatRecordTool::Claim, claim()),
        (SeatRecordTool::Finding, finding("scoped reviewer")),
    ] {
        let seats = Seats::new(tool);
        let attempt = seats.prepare(0, true);
        let stamp = seats.plan_scope(&attempt).await;
        let sent = seats.sent(&attempt);
        let mut module = seats.start().await;
        let route = module
            .bind_route(
                no_project_broca_bind(94, &runner_wire_session(&sent.session_id)).with_scope(stamp),
            )
            .await;
        assert_recorded(
            &call(&mut module, route, tool.tool_name(), arguments.clone()).await,
            "only",
        );
        let rows = seats.rows(&sent);
        assert_eq!(rows.len(), 1);
        seats
            .state
            .store
            .transition_llm_attempt(&sent.attempt_id, AttemptTrigger::ReplyRejected, now())
            .unwrap();
        assert_refusal(
            call(&mut module, route, tool.tool_name(), arguments).await,
            "attempt_settled",
        );
        assert_eq!(seats.rows(&sent), rows);
        module.shutdown().await;
    }
}
