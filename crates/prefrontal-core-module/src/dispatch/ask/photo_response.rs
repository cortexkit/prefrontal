//! Ask answers and clarifications sent with photos: the uploads are adopted and
//! linked in the same store transaction as the answer (and, for a review
//! verdict, its round of notes), with an immutable reply kept for retries.

use super::*;

pub(super) fn photo_response(
    params: &Value,
    store: &SharedStore,
    id: &str,
    kind: &str,
    owner_note: Option<&str>,
) -> Result<Value, OpError> {
    use prefrontal_core_module::{artifacts_v2, enqueue_gate};
    if params["callerOperatorAuthenticated"] != true {
        return Err(OpError {
            detail: None,
            code: "ask_answer_authority_required".into(),
            message: "Photos can only be attached from your own signed-in device.".into(),
            retry_after_ms: None,
        });
    }
    let mut review_notes = None;
    if kind == "answer" {
        if !store
            .ask_supports_answer_photos(id)
            .map_err(ask_write_err)?
        {
            return Err(OpError {
                detail: None,
                code: "attachments_not_supported_for_ask".into(),
                message: "Permission answers can't carry photos.".into(),
                retry_after_ms: None,
            });
        }
        // The round is checked before any upload is adopted, so an over-cap
        // field is refused with nothing written.
        if params.get("reviewRound").is_some() {
            review_notes = Some(
                prefrontal_core_module::reviews::answer_round_notes(store.as_ref(), params)
                    .map_err(|error| OpError {
                        detail: None,
                        code: error.code,
                        message: error.message,
                        retry_after_ms: None,
                    })?,
            );
        }
        // A review verdict is answer text, never a form answer.
        let is_form = review_notes.is_none()
            && store
                .get_ask_form(id)
                .map_err(|error| store_err(error.to_string()))?
                .is_some();
        if is_form {
            if sent_param(params, "answer").is_some() || !params["answers"].is_object() {
                return Ok(ask_refusal_reply(
                    "wrong_answer_shape",
                    "A form answer needs an answers object and no answer field.",
                ));
            }
            if expected_revision_param(params)?.is_none() {
                return Ok(ask_refusal_reply(
                    "revision_required",
                    "A form answer needs expectedRevision.",
                ));
            }
        } else {
            if sent_param(params, "answers").is_some() {
                return Ok(ask_refusal_reply(
                    "wrong_answer_shape",
                    "This question needs answer text.",
                ));
            }
            string_param(params, "answer")?;
        }
    }
    let ids = params["attachments"].as_array().map(|parts| {
        parts
            .iter()
            .map(|part| part["attachment_id"].clone())
            .collect::<Vec<_>>()
    });
    let mut call = json!({"text": if kind == "clarification" { &params["requestText"] } else { &params["answer"] },
        "answers":params.get("answers"), "attachments":ids});
    // A verdict's notes belong to the retried request; other answers keep
    // the key they had, so their stored receipts still match.
    if review_notes.is_some() {
        call["reviewRound"] = params["reviewRound"].clone();
    }
    let call = call.to_string();
    if let Some(reply) = store
        .ask_photo_response_receipt(id, kind, &call)
        .map_err(|error| store_err(error.to_string()))?
    {
        return Ok(reply);
    }
    let operation = (|| -> Result<Value, OpError> {
        let parts = enqueue_gate::validate_ask_attachments(params.get("attachments"), |id| {
            store
                .attachment_upload(id)
                .map_err(|error| error.to_string())
        })
        .map_err(|error| OpError {
            detail: None,
            code: error.code,
            message: error.message,
            retry_after_ms: None,
        })?;
        let ask = AskStore::get(store.as_ref(), id)
            .map_err(|error| store_err(error.to_string()))?
            .ok_or_else(|| invalid("No question with that id exists."))?;
        let attribution = store
            .ask_wire_projection(&ask)
            .map_err(|error| store_err(error.to_string()))?;
        let owner = if let Some(agent) = attribution["askerAgentID"].as_str() {
            let agent = store
                .get_agent_row(agent)
                .map_err(|error| store_err(error.to_string()))?
                .ok_or_else(|| invalid("The agent that asked this question no longer exists."))?;
            artifacts_v2::ArtifactCaller {
                agent_id: agent.agent_id,
                project_id: agent.project_id,
            }
        } else {
            artifacts_v2::owner_from_session(store, Some(&ask.asker_session_id)).map_err(
                |error| OpError {
                    detail: None,
                    code: error.code,
                    message: error.message,
                    retry_after_ms: None,
                },
            )?
        };
        let staged = parts
            .iter()
            .map(|part| artifacts_v2::StagedAdoption {
                attachment_id: part["attachment_id"].as_str().unwrap().into(),
                title: part["filename"].as_str().unwrap().into(),
                mime: part["mime"].as_str().unwrap().into(),
            })
            .collect::<Vec<_>>();
        let at = timestamp_param(
            params,
            if kind == "clarification" {
                "atMs"
            } else {
                "answeredAt"
            },
        );
        let veto_note = (kind == "answer")
            .then(|| owner_loop_veto_notice(&ask, Some(at)))
            .flatten();
        let answered_by = opt_string(params, "answeredBy");
        let revision = expected_revision_param(params)?;
        let (reply, reused) = artifacts_v2::with_pinned_committed_attachment_adoptions(
            store,
            &owner,
            &staged,
            |associations| {
                store
                    .write_ask_photo_response(
                        id,
                        kind,
                        &call,
                        params,
                        &associations,
                        at,
                        answered_by.as_deref(),
                        revision,
                        veto_note.as_deref().or(owner_note),
                        review_notes.as_deref(),
                    )
                    .map_err(ask_write_err)
            },
        )
        .map_err(|error| OpError {
            detail: None,
            code: error.code,
            message: error.message,
            retry_after_ms: None,
        })??;
        if !reused && kind == "answer" && reply["ok"] == true {
            if let Some(request) =
                AskStore::get(store.as_ref(), id).map_err(|error| store_err(error.to_string()))?
            {
                let option = params["answer"]
                    .as_str()
                    .and_then(|answer| answer_option_label(&ask, answer));
                record_answer_activity_after_commit(
                    store,
                    Some(&ask),
                    &PersistAnswerResult::Ok {
                        request,
                        already_answered: false,
                    },
                    option.as_deref(),
                );
            }
        }
        Ok(reply)
    })();
    match operation {
        Ok(reply) => Ok(reply),
        Err(error) => match store
            .ask_photo_response_receipt(id, kind, &call)
            .map_err(|error| store_err(error.to_string()))?
        {
            Some(reply) => Ok(reply),
            None if kind == "answer" && error.code == "conflict" => {
                let ask = AskStore::get(store.as_ref(), id)
                    .map_err(|error| store_err(error.to_string()))?;
                match ask
                    .as_ref()
                    .and_then(|ask| owner_loop_veto_notice(ask, None))
                {
                    Some(message) => Ok(ask_refusal_reply("conflict", message)),
                    None => Err(error),
                }
            }
            None => Err(error),
        },
    }
}
