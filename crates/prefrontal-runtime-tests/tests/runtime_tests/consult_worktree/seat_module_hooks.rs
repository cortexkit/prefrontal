//! The hooks of allowed modules in the seats of Athena consults and spec
//! campaigns, most of which send without a plan otherwise.

use super::consult::{repository_scope_broca, repository_scope_fixture};
use crate::manager_runtime::ManagerRuntime;
use crate::module_hook_fixture::{
    allow, assert_guarded, list, runs_hooks, GUARD, NEEDED_GROUP, NEEDY, SILENT,
};
use prefrontal_core::consult::{
    AttemptTrigger, ConsultKind, ConsultPhase, ConsultStore, LlmAttemptRecord, LlmAttemptState,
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
    let round = if matches!(phase, ConsultPhase::Fanout | ConsultPhase::Merge) {
        0
    } else {
        -1
    };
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
        ConsultPhase::Merge => json!([prefrontal_campaign::spec::emit_section_tool_declaration()]),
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
            assert!(broca
                .scoped_calls
                .lock()
                .unwrap()
                .iter()
                .any(|(_, request, _)| request["method"] == "session.send"));
            let send = sends(&broca).remove(0);
            if phase == ConsultPhase::Fanout {
                assert_eq!(send["plan"]["step_transform_items"], json!([]));
                assert!(send["plan"].get("user_grants").is_none(), "{send}");
            } else {
                assert!(send.get("plan").is_none(), "{send}");
            }
            bytes.push(send.to_string());
        }
        assert_eq!(bytes[0], bytes[1], "{phase:?}");
    }
}

#[tokio::test]
async fn consult_scope_uses_the_frozen_inline_surface_for_core_tools() {
    for (phase, subject) in [
        (ConsultPhase::Fanout, "slot0:mock/model"),
        (ConsultPhase::Merge, "aggregator"),
        (
            ConsultPhase::Merge,
            prefrontal_core_store::SPEC_RULING_APPLICATION_SUBJECT,
        ),
    ] {
        let (rt, attempt, broca) = seat(ConsultKind::Spec, phase, subject);
        let inline: Value = serde_json::from_str(&attempt.send_payload_json).unwrap();
        let sent = drive(&rt, &attempt).await;
        assert_eq!(
            sent.state,
            LlmAttemptState::Sent,
            "{subject}: {:?}",
            sent.error_json
        );
        let calls = broca.scoped_calls.lock().unwrap();
        let (_, request, selector) = calls
            .iter()
            .find(|(_, request, _)| request["method"] == "session.send")
            .unwrap();
        let row = rt
            .store
            .session_scope_for_ref(&selector.scope_ref)
            .unwrap()
            .unwrap();
        let parent = rt
            .store
            .session_scope_for_ref(&row.parent.unwrap().scope_ref)
            .unwrap()
            .unwrap();
        assert_eq!(parent.agent_id.as_deref(), Some("repository-owner"));
        let planned = &request["params"];
        assert!(planned.get("tools").is_none() && planned.get("system").is_none());
        let plan = &planned["plan"];
        let mut stamp = crate::outbound_scope::test_stamp(None);
        stamp.scope_ref = selector.scope_ref.clone();
        stamp.scope_epoch = selector.scope_epoch;
        let catalog = rt
            .repository_session_catalog(
                &attempt.session_id,
                Some(&stamp),
                &json!({
                    "preset":"reader", "params": plan["tool_items"][0]["params"],
                    "composition": plan["composition"],
                    "system_text": {"preset":"reader", "params":{"role":attempt.session_id}}
                }),
            )
            .unwrap()
            .unwrap();
        assert_eq!(catalog["system_text"]["text"], inline["system"]);
        let surface = |tools: &Value| {
            tools
                .as_array()
                .unwrap()
                .iter()
                .map(|tool| json!([tool["name"], tool["description"], tool["input_schema"]]))
                .collect::<Vec<_>>()
        };
        assert_eq!(surface(&catalog["tools"]), surface(&inline["tools"]));
        drop(calls);
        rt.store
            .transition_llm_attempt(
                &attempt.attempt_id,
                AttemptTrigger::ReplyRejected,
                sent.next_action_at,
            )
            .unwrap();
        assert!(rt
            .store
            .session_scope_for_attempt_session(&attempt.session_id)
            .unwrap()
            .unwrap()
            .removed_at
            .is_some());
        assert!(rt
            .repository_session_catalog(
                &attempt.session_id,
                Some(&stamp),
                &json!({"preset":"reader","params":{}})
            )
            .unwrap()
            .is_err());
    }
}

/// The scope of a round ends with its attempt. The next round of the same session registers
/// the same scope again with the next epoch number, which is how the service tells a new
/// life of a scope from the ended one, and keeps the plan that the session has.
#[tokio::test]
async fn a_later_round_of_a_scoped_seat_reopens_its_scope() {
    let (rt, first, broca) = seat(ConsultKind::Spec, ConsultPhase::Fanout, "slot0:mock/model");
    let sent = drive(&rt, &first).await;
    assert_eq!(sent.state, LlmAttemptState::Sent, "{:?}", sent.error_json);
    rt.store
        .transition_llm_attempt(
            &first.attempt_id,
            AttemptTrigger::ReplyRejected,
            sent.next_action_at,
        )
        .unwrap();
    let ended = rt
        .store
        .session_scope_for_attempt_session(&first.session_id)
        .unwrap()
        .unwrap();
    assert!(ended.removed_at.is_some());
    // A late answer of this round is read without the ended scope.
    assert!(
        prefrontal_campaign::consult::repository_session::stored_selector(
            &rt.store,
            &first.session_id
        )
        .unwrap()
        .is_none()
    );

    let consult = rt.store.get_consult(&first.consult_id).unwrap().unwrap();
    let mut input = rt
        .campaign
        .consult_attempt_input(
            rt.campaign_ports(),
            &consult,
            ConsultPhase::Fanout,
            0,
            "slot0:mock/model",
            2,
            "mock/model",
            &json!({}),
            "Look again.".into(),
            None,
            None,
            json!([]),
            None,
            None,
        )
        .unwrap();
    input.session_id = first.session_id.clone();
    // The session holds its role text and tools; a later round sends its message alone.
    let mut payload: Value = serde_json::from_str(&input.send_payload_json).unwrap();
    payload.as_object_mut().unwrap().remove("tools");
    input.send_payload_json = payload.to_string();
    input.payload_digest =
        prefrontal_core::consult::evidence::payload_digest(&input.send_payload_json).unwrap();
    let mut context: Value =
        serde_json::from_str(input.registry_context_json.as_deref().unwrap_or("{}")).unwrap();
    prefrontal_campaign::consult::repository_session::inherit_session(
        &mut context,
        &reread(&rt, &first.attempt_id),
    );
    input.registry_context_json = Some(context.to_string());
    rt.store
        .prepare_llm_attempt(&input, input.next_action_at)
        .unwrap();

    let again = drive(&rt, &reread(&rt, &input.attempt_id)).await;
    assert_eq!(again.state, LlmAttemptState::Sent, "{:?}", again.error_json);
    let live = rt
        .store
        .session_scope_for_attempt_session(&first.session_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        (live.scope_ref.as_str(), live.scope_epoch, live.removed_at),
        (ended.scope_ref.as_str(), ended.scope_epoch + 1, None)
    );
    let calls = broca.scoped_calls.lock().unwrap();
    let (_, request, selector) = calls
        .iter()
        .filter(|(_, request, _)| request["method"] == "session.send")
        .last()
        .unwrap();
    assert_eq!(selector.scope_epoch, live.scope_epoch);
    let send = &request["params"];
    assert_eq!(send["prompt"], "Look again.");
    assert!(send.get("tools").is_none(), "{send}");
}

#[tokio::test]
async fn consult_scope_does_not_change_the_route_of_an_already_sent_attempt() {
    use prefrontal_base::test_support::runner::ScriptedBroca;
    let (rt, attempt, _) = seat(ConsultKind::Verdict, ConsultPhase::Classify, "");
    rt.store
        .transition_llm_attempt(
            &attempt.attempt_id,
            AttemptTrigger::SendAcknowledged,
            attempt.next_action_at,
        )
        .unwrap();
    let broca = ScriptedBroca::new(Arc::new(|_, request| {
        Box::pin(async move {
            match request["method"].as_str().unwrap() {
                "run.status" => Err(serde_json::from_value(
                    json!({"code":"expired", "message":"session expired"}),
                )
                .unwrap()),
                method => panic!("the previous send must only be read, not sent again: {method}"),
            }
        })
    }));
    rt.work
        .set_llm_runner_consumer_for_test(broca.consumer_with_store(rt.store.clone()));
    let sent = reread(&rt, &attempt.attempt_id);
    // Install the receipt for a request that was already sent without a scope.
    let consumer = broca.consumer_with_store(rt.store.clone());
    rt.campaign
        .record_consult_send_receipt(
            rt.campaign_ports(),
            &rt.core_ctx.project_root,
            &consumer,
            &sent,
            &serde_json::from_value(json!({"state":"active", "run_id":"old-run"})).unwrap(),
        )
        .await
        .unwrap();
    let settled = drive(&rt, &reread(&rt, &attempt.attempt_id)).await;
    assert_eq!(settled.state, LlmAttemptState::Failed);
    assert!(broca.scoped_calls.lock().unwrap().is_empty());
    assert!(broca
        .calls
        .lock()
        .unwrap()
        .iter()
        .any(|(_, _, request)| request["method"] == "run.status"));
    assert!(rt
        .store
        .session_scope_for_attempt_session(&attempt.session_id)
        .unwrap()
        .is_none());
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
