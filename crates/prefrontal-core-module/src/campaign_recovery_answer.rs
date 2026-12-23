use prefrontal_campaign::spec::runtime::{spec_recovery_answer, SpecRecoveryAnswer};
use prefrontal_core::{ask::AskRequest, campaign::store::CampaignStore};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};

/// A direct answer can record a choice, but only the campaign prompt can launch a refire.
pub(super) fn persist_refusal(
    store: &AlfonsoCoreStore,
    ask: &AskRequest,
    answer: &str,
) -> Option<Value> {
    let (code, error) = match spec_recovery_answer(ask, answer)? {
        SpecRecoveryAnswer::Record => return None,
        SpecRecoveryAnswer::Reask(message) => ("spec_recovery_answer_invalid", message),
        SpecRecoveryAnswer::Refire { .. } => match store.live_spec_refire_successor(&ask.asker_session_id).ok().flatten() {
            Some(successor) => (
                "spec_refire_live_successor_exists",
                format!("This campaign already has a live successor, {successor}, so the answer wasn't accepted. Send your rulings to {successor} instead."),
            ),
            None => (
                "spec_refire_answer_required",
                "Submit the recovery answer through work(action=\"prompt\", id=<campaign>, prompt=<answer>); prefrontal refires the campaign from that answer. The ask stays open until then.".to_string(),
            ),
        },
    };
    Some(json!({ "ok": false, "code": code, "error": error }))
}

/// A campaign owner must have seen a question before a prompt answers it. The one exception
/// is a slice's dispatch-drift question, which can reach its owner before the send receipt
/// settles: an exact option is accepted only while that initial notice is in flight.
pub(crate) fn unseen_refusal(
    store: &AlfonsoCoreStore,
    ask: &AskRequest,
    wire: &Value,
    target: &str,
    text: &str,
    received_at: i64,
) -> Result<Option<String>, String> {
    let Some(notice) =
        prefrontal_core_module::parked_ask_prompt::unobserved_campaign_question_notice(
            wire,
            target,
            received_at,
        )
    else {
        return Ok(None);
    };
    let dispatch_drift_option = ask.request_id.starts_with("spec-dispatch-check-")
        && ask
            .task_id
            .as_deref()
            .is_some_and(prefrontal_core_module::work_run_state::is_work_item_id)
        && ask
            .options
            .iter()
            .flatten()
            .any(|option| text.eq_ignore_ascii_case(option.label.trim()));
    let revision = wire["revision"].as_i64().unwrap_or(1);
    if dispatch_drift_option
        && store
            .initial_ask_notice_was_in_flight(ask, revision, received_at)
            .map_err(|error| error.to_string())?
    {
        return Ok(None);
    }
    Ok(Some(notice))
}

/// A campaign prompt that re-asks or launches a refire is answered here; a plain recorded
/// choice falls through to the shared answer path.
pub(super) fn prompt_reply(
    ask: &AskRequest,
    raw_text: &str,
    caller: &str,
    revision: i64,
) -> Option<Value> {
    match spec_recovery_answer(ask, raw_text)? {
        SpecRecoveryAnswer::Reask(message) => {
            Some(json!({"handled": true, "rendered_text": message}))
        }
        SpecRecoveryAnswer::Refire { .. } => Some(json!({"handled": true, "specRefire": {
            "askId": ask.request_id, "answer": raw_text, "callerSession": caller,
            "revision": revision,
        }})),
        SpecRecoveryAnswer::Record => None,
    }
}
