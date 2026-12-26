use super::*;
use serde_json::{json, Value};

/// Share the answer-photo rule between read projections and answer validation.
/// Only parked permission asks refuse answer photos; a review verdict carries
/// them like any other answer.
/// `ask_id` is a SQL expression supplied by the caller, never user input.
pub(super) fn supports_answer_photos_sql(ask_id: &str) -> String {
    format!("NOT EXISTS(SELECT 1 FROM policy_parked_ask WHERE ask_id={ask_id})")
}

pub(crate) fn answer_photo_capabilities_in(
    conn: &Connection,
    ids: &[String],
) -> rusqlite::Result<std::collections::HashMap<String, bool>> {
    if ids.is_empty() {
        return Ok(std::collections::HashMap::new());
    }
    let mut statement = conn.prepare(&format!(
        "SELECT requested.value, {} FROM json_each(?1) requested",
        supports_answer_photos_sql("requested.value")
    ))?;
    let rows = statement.query_map([serde_json::to_string(ids).map_err(json_err)?], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })?;
    rows.collect()
}

pub(crate) fn answer_artifact_ids_conn(
    conn: &Connection,
    id: &str,
) -> rusqlite::Result<Vec<String>> {
    let value: Option<String> = conn
        .prepare_cached("SELECT answer_artifact_ids_json FROM ask_requests WHERE request_id=?1")?
        .query_row([id], |row| row.get(0))?;
    value
        .map(|value| serde_json::from_str(&value).map_err(json_err))
        .transpose()
        .map(Option::unwrap_or_default)
}

pub(super) fn photo_pointers_conn(conn: &Connection, ids: &[String]) -> rusqlite::Result<Value> {
    ids.iter()
        .map(|id| {
            let record = crate::artifact::artifact_in_connection(conn, id)?
                .ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            serde_json::to_value(AskArtifactPointer::from(&record)).map_err(json_err)
        })
        .collect::<rusqlite::Result<Vec<_>>>()
        .map(Value::Array)
}

fn receipt_conn(
    conn: &Connection,
    id: &str,
    kind: &str,
    call: &str,
) -> rusqlite::Result<Option<Value>> {
    let value: Option<String> = conn.query_row(
        "SELECT result_json FROM ask_photo_response WHERE request_id=?1 AND kind=?2 AND call_json=?3",
        params![id,kind,call], |row| row.get(0),
    ).optional()?;
    value
        .map(|value| serde_json::from_str(&value).map_err(json_err))
        .transpose()
}

fn link_photos(conn: &Connection, request: &str, ids: &[String]) -> rusqlite::Result<()> {
    for id in ids {
        let linked: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM ask_artifact WHERE request_id=?1 AND artifact_id=?2 AND is_current=1)",
            params![request, id],
            |row| row.get(0),
        )?;
        if !linked {
            insert_ask_artifacts_conn(conn, request, std::slice::from_ref(id))?;
        }
    }
    Ok(())
}

impl AlfonsoCoreStore {
    /// Permission decisions have no photo answer channel.
    pub fn ask_supports_answer_photos(&self, id: &str) -> Result<bool, AskWriteError> {
        self.with_read(|conn| {
            conn.query_row(
                &format!("SELECT {}", supports_answer_photos_sql("?1")),
                [id],
                |row| row.get(0),
            )
        })
        .map_err(|error| AskWriteError::Store(err(error)))
    }

    /// Look up the immutable reply before validation, because adoption releases uploads.
    pub fn ask_photo_response_receipt(
        &self,
        id: &str,
        kind: &str,
        call: &str,
    ) -> Result<Option<Value>, AskStoreError> {
        self.with_read(|conn| receipt_conn(conn, id, kind, call))
            .map_err(err)
    }

    /// Adoption, response links, the notice and the retry receipt have one commit boundary.
    /// `review_notes` is the round sent with a review verdict: when present, the
    /// round is written in the same transaction, and an ask that was not filed
    /// with a review writes nothing.
    pub fn write_ask_photo_response(
        &self,
        id: &str,
        kind: &str,
        call: &str,
        params: &Value,
        associations: &[crate::ArtifactAssociation],
        at_ms: i64,
        answered_by: Option<&str>,
        expected_revision: Option<i64>,
        owner_note: Option<&str>,
        review_notes: Option<&[crate::reviews::NoteInput]>,
    ) -> Result<(Value, bool), AskWriteError> {
        crate::artifact::validate_artifact_associations(associations)
            .map_err(|error| AskWriteError::Store(AskStoreError(error.to_string())))?;
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if let Some(reply) = receipt_conn(&tx, id, kind, call)? { return Ok((reply, true)); }
            let request = get_ask_conn(&tx, id)?.ok_or_else(|| refuse(AskRefusal::not_found(id)))?;
            if let Some(state) = ask_closed_state_conn(&tx, &request)? {
                return Err(refuse(AskRefusal::not_open(id, state)));
            }
            let mut adopted = std::collections::HashMap::<String,String>::new();
            let mut ids = Vec::with_capacity(associations.len());
            for association in associations {
                let key = match association {
                    crate::ArtifactAssociation::Existing(id) => format!("artifact:{id}"),
                    crate::ArtifactAssociation::AdoptCommitted(upload) => upload.attachment_id.clone(),
                };
                let id = match adopted.get(&key) {
                    Some(id) => id.clone(),
                    None => {
                        let id = crate::artifact::resolve_artifact_associations_in_transaction(&tx, std::slice::from_ref(association))?.remove(0);
                        adopted.insert(key, id.clone());
                        id
                    }
                };
                ids.push(id);
            }
            let mut reply = if kind == "clarification" {
                if request.recipient_kind != AskRecipientKind::User {
                    return Err(refuse(AskRefusal::new(ASK_NOT_USER_ASK, "Only questions to the user take photos with a clarification.")));
                }
                let text = params["requestText"].as_str().ok_or(rusqlite::Error::InvalidQuery)?;
                let mut extras = ask_extras_for_mutation_conn(&tx, id)?.unwrap_or_default();
                extras.thread.push(AskThreadEntry { who: "user".into(), text: text.into(), at_ms,
                    deliver: None, delivered_ms: None,
                    attachment_indexes: None, artifact_ids: Some(ids.clone()) });
                tx.execute("UPDATE ask_requests SET thread_json=?1 WHERE request_id=?2",
                    params![serde_json::to_string(&extras.thread).map_err(json_err)?, id])?;
                link_photos(&tx, id, &ids)?;
                crate::inbox::record_clarification_conn(&tx, &request, extras.thread.len()-1, text, at_ms)?;
                let projection = ask_wire_projection_in(&tx, &request, false)?;
                json!({"requestID":id,"thread":projection["thread"]})
            } else {
                tx.execute("UPDATE ask_requests SET answer_artifact_ids_json=?1 WHERE request_id=?2",
                    params![serde_json::to_string(&ids).map_err(json_err)?, id])?;
                link_photos(&tx, id, &ids)?;
                let answers = params.get("answers").filter(|value| !value.is_null() && review_notes.is_none());
                let result = if let Some(answers) = answers {
                    forms::persist_form_answers_conn(&tx, id, answers, at_ms, answered_by, expected_revision)?
                } else {
                    let answer = params["answer"].as_str().ok_or(rusqlite::Error::InvalidQuery)?;
                    if answer_revision_conflict_conn(&tx, id, answer, expected_revision)?.is_some() {
                        return Err(refuse(AskRefusal::new("conflict", "The question changed while you answered it. Reload it and answer again.")));
                    }
                    persist_answer_by_conn(&tx, id, answer, at_ms, answered_by)?
                };
                super::record_answer_channel_conn(&tx, &result, params.get("_coreAnswerChannel").and_then(|value| serde_json::from_value(value.clone()).ok()))?;
                match result {
                    PersistAnswerResult::Ok { request, already_answered: false } => {
                        let round = match review_notes {
                            Some(notes) => match crate::reviews::answer_round_tx(&tx, id, notes, at_ms)? {
                                Ok(write) => Some(write),
                                // Returning drops the transaction, so the answer and adoption roll back.
                                Err(_) => return Err(refuse(AskRefusal::new("review_not_found",
                                    format!("Ask {id} was not filed with a review, so nothing was saved.")))),
                            },
                            None => None,
                        };
                        let mut reply = json!({"ok":true,"alreadyAnswered":false,"request":ask_wire_projection_in(&tx, &request, false)?});
                        // The same review fields a verdict without photos replies with.
                        if let Some(write) = round {
                            let client_ids = write.notes.iter()
                                .filter_map(|(client, note)| client.as_ref().map(|client| (client.clone(), json!(note))))
                                .collect::<serde_json::Map<_, _>>();
                            reply["review"] = json!(write.review_id);
                            reply["reviewRound"] = json!(write.round);
                            reply["clientNoteIds"] = Value::Object(client_ids);
                        }
                        reply
                    }
                    _ => return Err(refuse(AskRefusal::new("conflict", "The question no longer takes this answer. Reload it."))),
                }
            };
            if reply["ok"] == true {
                if let Some(note) = owner_note { reply["ownerLoopOutcome"] = json!(note); }
            }
            tx.execute("INSERT INTO ask_photo_response(request_id,kind,call_json,result_json) VALUES (?1,?2,?3,?4)",
                params![id,kind,call,serde_json::to_string(&reply).map_err(json_err)?])?;
            tx.commit()?;
            Ok((reply, false))
        })
    }
}
