use super::*;
use prefrontal_core_store::DECLINE_REPLY_REFUSAL;

pub(super) fn require_answer_authority(
    params: &Value,
    store: &SharedStore,
    route: Option<&ArtifactRoute<'_>>,
    request_id: &str,
) -> Result<(), OpError> {
    let caller_session = opt_string(params, "callerSession").or_else(|| {
        route
            .and_then(|route| route.principal)
            .filter(|session| !prefrontal_core::is_self(session))
            .map(str::to_string)
    });
    let operator_authenticated = params
        .get("callerOperatorAuthenticated")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let verdict = store
        .ask_answer_authority(
            request_id,
            caller_session.as_deref(),
            operator_authenticated,
        )
        .map_err(|error| store_err(error.to_string()))?;
    // The refusal text does not show whether core received a caller identity.
    // Log the resolved identity and authority so the two failures can be diagnosed.
    eprintln!(
        "ask_answer_authority request={request_id} caller={} operator_auth={operator_authenticated} verdict={verdict:?}",
        caller_session.as_deref().unwrap_or("<missing>"),
    );
    match verdict {
        AskAnswerAuthority::Authorized | AskAnswerAuthority::NotFound => Ok(()),
        AskAnswerAuthority::SupervisorOnly => Err(OpError { detail: None, code: "ask_not_supervisor",
        message: "This ask waits for the Fonso it was routed to. Only that Fonso can answer it, unless it passes the ask on to the user.".into(),
        retry_after_ms: None, }),
        AskAnswerAuthority::Denied { .. } => Err(OpError { detail: None, code: "ask_answer_authority_required",
        message: "only the ask's addressee can answer it: the person, from an Alfonso app, for a question to the user; the head the worker reports to, for a worker's question".into(),
        retry_after_ms: None, }),
        // An identity gap and an audience refusal need OPPOSITE responses
        // (retry vs stop), so they must not share a sentence: 'terminally
        // refused' wording on a transport gap manufactures its own
        // permanence - the caller who believes it never retries.
        AskAnswerAuthority::IdentityMissing { required_authority } => Err(OpError { detail: None, code: "ask_answer_identity_missing",
        message: format!(
            "no caller identity reached the answer authority check (the transport dropped the caller session, this is NOT an audience refusal - the audience is {required_authority}); retry may work, and script/probe-clarify-answer.ts answers any ask over the wire directly"
        ),
        retry_after_ms: None, }),
    }
}

pub(super) fn supervisor_action(
    op: &str,
    params: &Value,
    store: &SharedStore,
) -> Result<Value, OpError> {
    let id = string_param(params, "requestID")?;
    let actor = params["__ask_supervisor_actor"].as_str();
    let at = now_ms();
    let result = if op == "supervisor_answer" {
        store.answer_supervisor_ask(
            &id,
            actor,
            params["answer"].as_str(),
            params.get("answers"),
            at,
        )
    } else {
        store.escalate_supervisor_ask(&id, actor, params["note"].as_str().unwrap_or(""), at)
    };
    match result {
        Ok(request) if op == "supervisor_escalate" => {
            Ok(json!({"ok":true,"request":request,"escalatedAtMs":at}))
        }
        Ok(request) => Ok(json!({"ok":true,"request":request})),
        Err(error) => Err(ask_write_err(error)),
    }
}

/// An answer that carries install choices or a decline reply is written by its
/// own path; `None` means the answer is an ordinary one.
pub(super) fn persist_selections_or_reply(
    params: &Value,
    store: &SharedStore,
    id: &str,
) -> Option<Result<Value, OpError>> {
    if let Some(selections) = params.get("selections") {
        return Some(persist_catalog_selections(params, store, id, selections));
    }
    sent_param(params, "reply").map(|reply| persist_decline_reply(params, store, id, reply))
}

fn persist_catalog_selections(
    params: &Value,
    store: &SharedStore,
    id: &str,
    selections: &Value,
) -> Result<Value, OpError> {
    if params.get("reviewRound").is_some()
        || sent_param(params, "answers").is_some()
        || sent_param(params, "reply").is_some()
        || sent_param(params, "attachments").is_some_and(|photos| photos != &json!([]))
    {
        return Err(invalid("Install choices go only with Approve on a catalog persona hire. Send them without a reply, form answers, a review round or attachments."));
    }
    let answer = string_param(params, "answer")?;
    let ask_before =
        AskStore::get(store.as_ref(), id).map_err(|error| store_err(error.to_string()))?;
    let result = store
        .persist_answer_at_revision_with_selections(
            id,
            &answer,
            timestamp_param(params, "answeredAt"),
            opt_string(params, "answeredBy").as_deref(),
            expected_revision_param(params)?,
            params
                .get("_coreAnswerChannel")
                .and_then(|value| serde_json::from_value(value.clone()).ok()),
            selections,
        )
        .map_err(ask_write_err)?;
    let option = ask_before
        .as_ref()
        .and_then(|ask| answer_option_label(ask, &answer));
    record_answer_activity_after_commit(store, ask_before.as_ref(), &result, option.as_deref());
    persist_result_to_json(store, result)
}

fn persist_decline_reply(
    params: &Value,
    store: &SharedStore,
    id: &str,
    reply: &Value,
) -> Result<Value, OpError> {
    let reply = reply
        .as_str()
        .ok_or_else(|| invalid(DECLINE_REPLY_REFUSAL))?;
    // Alternate answer shapes have their own transactions and do not write a decline reply.
    if params.get("reviewRound").is_some()
        || sent_param(params, "answers").is_some()
        || sent_param(params, "attachments").is_some_and(|photos| photos != &json!([]))
    {
        return Err(invalid(DECLINE_REPLY_REFUSAL));
    }
    let answer = params["answer"]
        .as_str()
        .ok_or_else(|| invalid(DECLINE_REPLY_REFUSAL))?;
    let ask_before =
        AskStore::get(store.as_ref(), id).map_err(|error| store_err(error.to_string()))?;
    let result = store
        .persist_answer_at_revision_with_reply(
            id,
            answer,
            timestamp_param(params, "answeredAt"),
            opt_string(params, "answeredBy").as_deref(),
            expected_revision_param(params)?,
            params
                .get("_coreAnswerChannel")
                .and_then(|value| serde_json::from_value(value.clone()).ok()),
            Some(reply),
        )
        .map_err(|error| match error {
            prefrontal_core_store::AskWriteError::Refused(refusal)
                if refusal.code == "invalid_params" =>
            {
                invalid(refusal.message)
            }
            error => ask_write_err(error),
        })?;
    let option = ask_before
        .as_ref()
        .and_then(|ask| answer_option_label(ask, answer));
    record_answer_activity_after_commit(store, ask_before.as_ref(), &result, option.as_deref());
    persist_result_to_json(store, result)
}

pub(super) fn record_answer_activity_after_commit(
    store: &SharedStore,
    ask: Option<&AskRequest>,
    result: &PersistAnswerResult,
    option: Option<&str>,
) {
    if let (
        Some(ask),
        PersistAnswerResult::Ok {
            already_answered: false,
            ..
        },
    ) = (ask, result)
    {
        record_head_user_ask_answered(store, ask, option);
    }
}

/// A campaign prompt only selects open asks. A closed owner veto window still
/// needs an explanation when the owner sends a prompt to answer it.
pub(super) fn proceeded_owner_loop_prompt_notice(
    store: &SharedStore,
    campaign_id: &str,
    caller: &str,
) -> Result<Option<String>, OpError> {
    if !store
        .get_campaign(campaign_id)
        .map_err(|error| store_err(error.to_string()))?
        .is_some_and(|campaign| campaign.is_escalation_parked())
    {
        return Ok(None);
    }
    let Some(snapshot) = store
        .get_consult_snapshot(campaign_id)
        .map_err(|error| store_err(error.to_string()))?
    else {
        return Ok(None);
    };
    let round = snapshot.consult.round.saturating_sub(1).max(0);
    let id = prefrontal_campaign::spec::runtime::spec_owner_loop_ask_id(&snapshot, round);
    let ask = AskStore::get(store.as_ref(), &id).map_err(|error| store_err(error.to_string()))?;
    Ok(ask
        .as_ref()
        .filter(|ask| ask.parent_session_id.as_deref() == Some(caller))
        .and_then(|ask| owner_loop_veto_notice(ask, None)))
}

pub(super) fn persist_result_to_json(
    store: &SharedStore,
    result: PersistAnswerResult,
) -> Result<Value, OpError> {
    Ok(match result {
        PersistAnswerResult::Ok {
            request,
            already_answered: _,
        } if request.answered_at.is_none() => {
            json!({ "ok": false, "code": "answer_not_persisted", "request": ask_wire_value(store, &request)? })
        }
        PersistAnswerResult::Ok {
            request,
            already_answered,
        } => {
            let mut reply = json!({ "ok": true, "alreadyAnswered": already_answered, "request": ask_wire_value(store, &request)? });
            if let Some(notice) = owner_loop_veto_notice(&request, request.answered_at) {
                reply["ownerLoopOutcome"] = json!(notice);
            }
            reply
        }
        PersistAnswerResult::NotFound => json!({ "ok": false, "code": "not_found" }),
        PersistAnswerResult::Canceled(r) => {
            if store
                .is_held_worker_ask(&r.request_id)
                .map_err(|e| store_err(e.to_string()))?
            {
                return Ok(
                    json!({"ok":false,"code":"held_call_ended","error":"Not delivered: the call that asked this has ended, so the worker can't receive this answer. If it still needs it, include the answer when you steer or retry the worker."}),
                );
            }
            json!({ "ok": false, "code": "canceled", "request": ask_wire_value(store, &r)? })
        }
        PersistAnswerResult::Conflict(r)
            if r.answered_at.is_none() && r.auto_proceeded_at.is_none() =>
        {
            return ask_revised_reply(
                store,
                &r,
                format!("Ask {} changed while you were answering; inspect the current question and choose again.", r.request_id),
            );
        }
        PersistAnswerResult::Conflict(r) => {
            let receipt = work_output_render::answer_receipt(store.as_ref(), &r)
                .map_err(|error| store_err(error.message))?;
            let error = owner_loop_veto_notice(&r, None).unwrap_or_else(|| {
                format!(
                    "Ask {} already has the earlier answer {:?}; refusing to replace it. {}",
                    r.request_id,
                    r.answer.as_deref().unwrap_or(""),
                    work_output_render::answer_receipt_text(&receipt)
                )
            });
            json!({ "ok": false, "code": "conflict", "request": ask_wire_value(store, &r)?,
                "delivery": receipt, "error": error })
        }
        PersistAnswerResult::OptionRemoved { request, option } => json!({
            "ok": false,
            "code": "option_removed",
            "option": option,
            "error": format!(
                "option '{option}' was removed when {} was updated; the ask is still open, answer with one of its current options",
                request.request_id
            ),
            "request": ask_wire_value(store, &request)?
        }),
    })
}
