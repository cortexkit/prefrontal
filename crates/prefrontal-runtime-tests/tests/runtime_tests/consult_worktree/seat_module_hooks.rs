//! The hooks of allowed modules in the seats of Athena consults and spec
//! campaigns, most of which send without a plan otherwise.

use super::consult::{repository_scope_broca, repository_scope_fixture};
use crate::manager_runtime::ManagerRuntime;
use crate::module_hook_fixture::{
    allow, assert_guarded, list, runs_hooks, GUARD, NEEDED_GROUP, NEEDY, SILENT,
};
use prefrontal_core::consult::{
    ConsultKind, ConsultPhase, ConsultStore, LlmAttemptRecord, LlmAttemptState,
};
use serde_json::{json, Value};
use std::sync::Arc;

pub(super) type Broca =
    Arc<crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::ScriptedBroca>;

const SYSTEM: &str = "The seat's role text\nwith unchanged bytes";

/// One prepared attempt of a seat whose only tools are core's.
pub(super) fn seat(
    kind: ConsultKind,
    phase: ConsultPhase,
    subject: &str,
) -> (Arc<ManagerRuntime>, LlmAttemptRecord, Broca) {
    let (rt, reader, _) = repository_scope_fixture(kind, ConsultPhase::Gather, "");
    let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
    conn.execute(
        "DELETE FROM llm_attempt WHERE attempt_id=?1",
        [&reader.attempt_id],
    )
    .unwrap();
    let round = if phase == ConsultPhase::Fanout { 0 } else { -1 };
    conn.execute(
        "UPDATE consult SET phase=?1,round=?2 WHERE consult_id=?3",
        rusqlite::params![phase.token(), round, reader.consult_id],
    )
    .unwrap();
    let consult = rt.store.get_consult(&reader.consult_id).unwrap().unwrap();
    let tools = match phase {
        ConsultPhase::Fanout => json!([
            prefrontal_campaign::seat_record::seat_record_tool_declaration(
                prefrontal_campaign::seat_record::SeatRecordTool::Finding
            )
        ]),
        _ => json!([]),
    };
    let input = rt
        .campaign
        .consult_attempt_input(
            rt.campaign_ports(),
            &consult,
            phase,
            round,
            subject,
            1,
            "mock/model",
            &json!({}),
            "Judge this.".into(),
            Some(SYSTEM.into()),
            None,
            tools,
            None,
            None,
        )
        .unwrap();
    rt.store
        .prepare_llm_attempt(&input, input.next_action_at)
        .unwrap();
    let broca = repository_scope_broca(false);
    {
        let mut description = broca.description.lock().unwrap();
        runs_hooks(&mut description);
        // A panel seat reports with `submit_result`, which needs this group.
        description["capabilities"]
            .as_array_mut()
            .unwrap()
            .push(json!("structured_output"));
    }
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
    let attempt = reread(&rt, &input.attempt_id);
    (rt, attempt, broca)
}

pub(super) fn reread(rt: &ManagerRuntime, attempt: &str) -> LlmAttemptRecord {
    rt.store.get_llm_attempt(attempt).unwrap().unwrap()
}

pub(super) async fn drive(
    rt: &Arc<ManagerRuntime>,
    attempt: &LlmAttemptRecord,
) -> LlmAttemptRecord {
    rt.campaign
        .drive_due_consult_attempt(rt.owned_campaign_ports(), attempt, attempt.next_action_at)
        .await;
    reread(rt, &attempt.attempt_id)
}

pub(super) fn sends(broca: &Broca) -> Vec<Value> {
    broca
        .calls
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, _, request)| request["method"] == "session.send")
        .map(|(_, _, request)| request["params"].clone())
        .collect()
}

fn seats() -> [(ConsultKind, ConsultPhase, &'static str); 3] {
    [
        (ConsultKind::Verdict, ConsultPhase::Classify, ""),
        (ConsultKind::Verdict, ConsultPhase::Synthesize, ""),
        (ConsultKind::Spec, ConsultPhase::Fanout, "slot0:mock/model"),
    ]
}

#[tokio::test]
async fn a_seat_that_sends_inline_gets_a_plan_with_the_hooks_of_an_allowed_module() {
    for (kind, phase, subject) in seats() {
        let (rt, attempt, broca) = seat(kind, phase, subject);
        allow(&rt, GUARD);
        list(&rt, &[(GUARD, "running")], &[]);
        let sent = drive(&rt, &attempt).await;
        assert_eq!(
            sent.state,
            LlmAttemptState::Sent,
            "{phase:?}: {:?}",
            sent.error_json
        );
        let sends = sends(&broca);
        let [send] = sends.as_slice() else {
            panic!("{phase:?}: one send, not {sends:?}");
        };
        assert!(
            send.get("system").is_none() && send.get("tools").is_none(),
            "{send}"
        );
        assert_eq!(send["prompt"], "Judge this.");
        assert_guarded(&send["plan"]);

        // Core serves the seat its own text and tools under the seat's scope.
        let row = rt
            .store
            .session_scope_for_attempt_session(&attempt.session_id)
            .unwrap()
            .unwrap();
        let mut stamp = crate::outbound_scope::test_stamp(None);
        stamp.scope_ref = row.scope_ref.clone();
        stamp.scope_epoch = row.scope_epoch;
        let text = rt
            .repository_session_catalog(
                &attempt.session_id,
                Some(&stamp),
                &json!({"params":{},"composition":send["plan"]["composition"],
                    "system_text":{"preset":"reader","params":{"role":attempt.session_id}}}),
            )
            .unwrap()
            .unwrap();
        assert_eq!(text["system_text"]["text"], SYSTEM);
    }
}

#[tokio::test]
async fn a_repository_seat_has_the_hooks_for_every_tool_it_reads_with() {
    let (rt, attempt, _) = repository_scope_fixture(ConsultKind::Verdict, ConsultPhase::Gather, "");
    allow(&rt, GUARD);
    list(&rt, &[(GUARD, "running")], &[]);
    let broca = repository_scope_broca(false);
    runs_hooks(&mut broca.description.lock().unwrap());
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
    let sent = drive(&rt, &attempt).await;
    assert_eq!(sent.state, LlmAttemptState::Sent, "{:?}", sent.error_json);
    let plan = sends(&broca)[0]["plan"].clone();
    assert_guarded(&plan);
    let tools = plan["user_grants"][1]["tools"].as_array().unwrap();
    assert!(tools.contains(&json!("read")), "{tools:?}");
}

#[tokio::test]
async fn without_a_yes_a_seat_sends_the_same_bytes_as_without_the_module() {
    for (kind, phase, subject) in seats() {
        let mut bytes = Vec::new();
        for listed in [false, true] {
            // Nothing is listed for the first one, so asking the service fails it.
            let (rt, attempt, broca) = seat(kind, phase, subject);
            if listed {
                list(&rt, &[(GUARD, "running")], &[]);
            }
            let sent = drive(&rt, &attempt).await;
            assert_eq!(sent.state, LlmAttemptState::Sent, "{:?}", sent.error_json);
            assert!(broca.scoped_calls.lock().unwrap().is_empty());
            let send = sends(&broca).remove(0);
            assert!(send.get("plan").is_none(), "{send}");
            bytes.push(send.to_string());
        }
        assert_eq!(bytes[0], bytes[1], "{phase:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_seat_waits_for_an_allowed_module_and_never_sends_without_it() {
    let (rt, attempt, broca) = seat(ConsultKind::Verdict, ConsultPhase::Synthesize, "");
    allow(&rt, SILENT);
    list(&rt, &[(SILENT, "running")], &[]);
    let mut waiting = attempt.clone();
    for count in 1..=2 {
        waiting = drive(&rt, &waiting).await;
        assert_eq!(waiting.state, LlmAttemptState::Prepared);
        let context: Value =
            serde_json::from_str(waiting.registry_context_json.as_deref().unwrap()).unwrap();
        let block = &context["preparedSendBlock"];
        assert_eq!(block["count"], count, "{block}");
        assert_eq!(block["cause"]["code"], "module_not_ready");
        let detail = block["cause"]["detail"].as_str().unwrap();
        assert!(detail.contains(SILENT), "{detail}");
    }
    assert!(sends(&broca).is_empty());

    // The person stops it. The seat keeps the kind it was given.
    list(&rt, &[(SILENT, "disabled")], &[]);
    let sent = drive(&rt, &waiting).await;
    assert_eq!(sent.state, LlmAttemptState::Sent, "{:?}", sent.error_json);
    let send = sends(&broca).remove(0);
    assert_eq!(send["plan"]["step_transform_items"], json!([]));
    assert!(send["plan"].get("user_grants").is_none());
}

#[tokio::test]
async fn a_runner_that_cannot_run_an_allowed_modules_hooks_gets_no_seat() {
    let (rt, attempt, broca) = seat(ConsultKind::Verdict, ConsultPhase::Classify, "");
    broca.description.lock().unwrap()["step_hooks"] = json!([]);
    allow(&rt, GUARD);
    list(&rt, &[(GUARD, "running")], &[]);
    let failed = drive(&rt, &attempt).await;
    assert_eq!(failed.state, LlmAttemptState::Failed);
    assert!(failed.error_json.unwrap().contains(GUARD));
    assert!(sends(&broca).is_empty());
}

#[tokio::test]
async fn a_seat_needs_a_runner_with_the_groups_that_an_allowed_module_needs() {
    for declared in [false, true] {
        let (rt, attempt, broca) = seat(ConsultKind::Verdict, ConsultPhase::Classify, "");
        if declared {
            broca.description.lock().unwrap()["capabilities"]
                .as_array_mut()
                .unwrap()
                .push(json!(NEEDED_GROUP));
        }
        allow(&rt, NEEDY);
        list(&rt, &[(NEEDY, "running")], &[]);
        let driven = drive(&rt, &attempt).await;
        if declared {
            assert_eq!(driven.state, LlmAttemptState::Sent);
            let plan = sends(&broca)[0]["plan"].clone();
            assert_eq!(plan["step_transform_items"][0]["provider"], NEEDY);
        } else {
            assert_eq!(driven.state, LlmAttemptState::Failed);
            assert!(driven.error_json.unwrap().contains(NEEDY));
            assert!(sends(&broca).is_empty());
        }
    }
}

#[tokio::test]
async fn a_seat_does_not_continue_a_session_that_opened_without_the_hooks() {
    let (rt, attempt, broca) = seat(ConsultKind::Spec, ConsultPhase::Fanout, "slot0:mock/model");
    let mut payload: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
    payload[prefrontal_campaign::consult::seat_prompt::SEAT_FRESH_SESSION_KEY] =
        json!({"continues_attempt_id":"the-round-before"});
    assert!(rt
        .store
        .set_prepared_attempt_route_admission(
            &attempt.attempt_id,
            "decision",
            "v1",
            None,
            Some(&payload.to_string()),
        )
        .unwrap());
    allow(&rt, GUARD);
    list(&rt, &[(GUARD, "running")], &[]);
    let failed = drive(&rt, &reread(&rt, &attempt.attempt_id)).await;
    assert_eq!(failed.state, LlmAttemptState::Failed);
    let error: Value = serde_json::from_str(failed.error_json.as_deref().unwrap()).unwrap();
    assert_eq!(error["code"], "seat_session_without_module_hooks");
    assert!(sends(&broca).is_empty());
}
