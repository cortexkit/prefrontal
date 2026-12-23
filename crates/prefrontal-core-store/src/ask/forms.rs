//! Transactional form storage. Legacy records use no form columns and keep the
//! original AskStore API; forms use the revision-aware methods on the store.

use super::*;
use prefrontal_core::ask::form::{
    effective_answers, render_answer_block, validate_questions, FormRound,
};
use prefrontal_core::attestation::{VerifiedFormAnswer, VerifiedFormOption};
use serde_json::{json, Value};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AskProceedSnapshot {
    pub revision: i64,
    /// None for a legacy ask; form deliveries use this round in their effect ids.
    pub round: Option<i64>,
    pub answer: Option<String>,
}

pub(super) struct FormUpdate<'a> {
    pub title: Option<&'a Value>,
    pub questions: Option<&'a Value>,
    pub expected_revision: Option<i64>,
}

fn invalid_form(errors: Vec<FormError>) -> rusqlite::Error {
    let mut refusal = AskRefusal::new("invalid_form", "The form contains invalid fields.");
    refusal.form_errors = errors;
    refuse(refusal)
}

pub(crate) fn get_form_conn(conn: &Connection, id: &str) -> rusqlite::Result<Option<AskForm>> {
    conn.prepare_cached(
        "SELECT form_title, form_round, form_rounds_json, revision FROM ask_requests WHERE request_id=?1 AND form_title IS NOT NULL",
    )?.query_row(
        [id],
        |row| {
            let encoded: String = row.get(2)?;
            Ok(AskForm { title: row.get(0)?, round: row.get(1)?,
                rounds: serde_json::from_str(&encoded).map_err(json_err)?, revision: row.get(3)? })
        },
    ).optional()
}

pub(super) fn verified_form_answers_conn(
    conn: &Connection,
    id: &str,
) -> rusqlite::Result<Option<Vec<VerifiedFormAnswer>>> {
    let Some(mut form) = get_form_conn(conn, id)? else {
        return Ok(None);
    };
    let extras = ask_extras_conn(conn, id)?.unwrap_or_default();
    if let Some(answered_revision) = extras
        .answered_revision
        .filter(|revision| *revision != form.revision)
    {
        let Some(questions) = extras
            .revisions
            .iter()
            .find(|revision| revision.revision == answered_revision)
            .and_then(|revision| revision.questions.clone())
        else {
            // Without the answered definition, current text is not evidence of
            // what the person saw. Keep the legacy answer but omit new metadata.
            return Ok(None);
        };
        let Some(round) = form.rounds.last_mut() else {
            return Ok(None);
        };
        round.questions = questions;
    }

    let mut verified = Vec::new();
    for round in &form.rounds {
        for question in &round.questions {
            let Some(answer) = round
                .answers
                .as_ref()
                .and_then(|answers| answers.get(question.id()))
            else {
                continue;
            };
            let definition = &question.0;
            let selected: Vec<&Value> = match question.kind() {
                "single" => vec![&answer.value],
                "multi" => answer
                    .value
                    .as_array()
                    .map(|values| values.iter().collect())
                    .unwrap_or_default(),
                _ => Vec::new(),
            };
            let options = definition["options"].as_array();
            let selected_options = selected
                .into_iter()
                .filter_map(|value| {
                    let id = value.as_str()?;
                    options.as_ref()?.iter().find(|option| option["id"] == id)
                })
                .map(|option| VerifiedFormOption {
                    label: option["label"].as_str().unwrap_or_default().into(),
                    detail: option["detail"].as_str().map(str::to_owned),
                })
                .collect();
            verified.push(VerifiedFormAnswer {
                question_id: question.id().into(),
                title: definition["title"].as_str().unwrap_or_default().into(),
                subtitle: definition["subtitle"].as_str().map(str::to_owned),
                selected_options,
            });
        }
    }
    Ok(Some(verified))
}

pub(super) fn write_form_conn(conn: &Connection, id: &str, form: &AskForm) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE ask_requests SET form_title=?2, form_round=?3, form_rounds_json=?4 WHERE request_id=?1",
        params![id, form.title, form.round, serde_json::to_string(&form.rounds).map_err(json_err)?],
    )?;
    Ok(())
}

pub(super) fn add_form_projection_conn(
    conn: &Connection,
    id: &str,
    projection: &mut Value,
) -> rusqlite::Result<()> {
    if let Some(form) = get_form_conn(conn, id)? {
        let object = projection
            .as_object_mut()
            .ok_or_else(|| json_err("ask projection is not an object"))?;
        object.insert("answerKind".into(), json!("form"));
        object.insert("question".into(), json!(form.title));
        object.insert("title".into(), json!(form.title));
        object.insert("revision".into(), json!(form.revision));
        object.insert("round".into(), json!(form.round));
        object.insert("rounds".into(), json!(form.rounds));
        object.remove("options");
        object.remove("defaultDecision");
    }
    Ok(())
}

/// Must be called inside the same transaction as the write guarded by this
/// check. For forms, a missing revision is an input error.
pub(super) fn revision_matches_conn(
    conn: &Connection,
    id: &str,
    expected: Option<i64>,
) -> rusqlite::Result<bool> {
    let row = conn
        .query_row(
            "SELECT revision, form_title IS NOT NULL FROM ask_requests WHERE request_id=?1",
            [id],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, bool>(1)?)),
        )
        .optional()?;
    let Some((revision, is_form)) = row else {
        return Ok(false);
    };
    if is_form && expected.is_none() {
        return Err(refuse(AskRefusal::new(
            "revision_required",
            "A form write requires expectedRevision.",
        )));
    }
    Ok(expected.is_none_or(|expected| expected == revision))
}

pub(super) fn replacement_round(
    form: &AskForm,
    patch: &FormUpdate<'_>,
) -> rusqlite::Result<(String, Vec<FormQuestion>)> {
    let title = patch.title.cloned().unwrap_or_else(|| json!(form.title));
    let current = form
        .rounds
        .last()
        .ok_or_else(|| json_err("form has no rounds"))?;
    let questions = patch
        .questions
        .cloned()
        .unwrap_or_else(|| json!(current.questions));
    let earlier = form
        .rounds
        .iter()
        .filter(|r| r.round != form.round)
        .flat_map(|r| r.questions.clone())
        .collect::<Vec<_>>();
    let questions = validate_questions(
        &title,
        &questions,
        &earlier,
        &current.questions,
        if form.round == 1 { 6 } else { 3 },
    )
    .map_err(invalid_form)?;
    Ok((title.as_str().unwrap_or_default().into(), questions))
}

pub(super) fn resolve_recommended_conn(
    conn: &Connection,
    id: &str,
    form: &mut AskForm,
) -> rusqlite::Result<String> {
    form.rounds = effective_answers(form, &serde_json::Map::new())
        .map_err(|_| json_err("invalid stored form recommendations"))?;
    let block = render_answer_block(&form.rounds);
    write_form_conn(conn, id, form)?;
    conn.execute(
        "UPDATE ask_requests SET answer=?2 WHERE request_id=?1",
        params![id, block],
    )?;
    tool_completion::note_form_close(conn, id, "default", form);
    Ok(block)
}

impl AlfonsoCoreStore {
    pub fn get_ask_form(&self, id: &str) -> Result<Option<AskForm>, AskStoreError> {
        self.with_read(|conn| get_form_conn(conn, id)).map_err(err)
    }

    /// Read the ask and its form from the same snapshot. An older inbox item
    /// must not pick up the answer to a later revision or follow-up round.
    pub fn inbox_ask_answer_at_revision(
        &self,
        id: &str,
        revision: i64,
        round: Option<i64>,
    ) -> Result<Option<(AskRequest, Option<AskForm>)>, AskStoreError> {
        self.with_read(|conn| {
            let matches: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM ask_requests WHERE request_id=?1 AND revision=?2
                    AND COALESCE(form_round,1)=COALESCE(?3,1))",
                params![id, revision, round],
                |row| row.get(0),
            )?;
            if !matches {
                return Ok(None);
            }
            let Some(ask) = get_ask_conn(conn, id)? else {
                return Ok(None);
            };
            Ok(Some((ask, get_form_conn(conn, id)?)))
        })
        .map_err(err)
    }

    /// Insert forward-compatible definitions for producer tests without making
    /// the production validator accept kinds it cannot validate yet.
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_ask_form_for_tests(&self, id: &str, form: &AskForm) -> Result<(), AskStoreError> {
        self.with_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            tx.execute("UPDATE ask_requests SET question=?2, options_json=NULL, default_decision=NULL WHERE request_id=?1", params![id, form.title])?;
            write_form_conn(&tx, id, form)?;
            tx.commit()?;
            Ok(())
        }).map_err(err)
    }

    /// Record a form without changing the legacy RecordAskInput contract. The
    /// projected record supplies answerKind=form; its legacy view is free_form.
    pub fn record_form_with_attachments_and_artifacts(
        &self,
        input: &RecordAskInput,
        title: &Value,
        questions: &Value,
        attachments: &[AskAttachment],
        artifact_ids: &[String],
        max_total_bytes: i64,
    ) -> Result<AskRequest, AskWriteError> {
        self.record_form_with_tool_completion(
            input,
            title,
            questions,
            attachments,
            artifact_ids,
            max_total_bytes,
            None,
        )
    }

    pub fn record_form_with_tool_completion(
        &self,
        input: &RecordAskInput,
        title: &Value,
        questions: &Value,
        attachments: &[AskAttachment],
        artifact_ids: &[String],
        max_total_bytes: i64,
        completion: Option<&AskCompletionCall>,
    ) -> Result<AskRequest, AskWriteError> {
        self.record_form_with_head_routing(
            input,
            title,
            questions,
            attachments,
            artifact_ids,
            max_total_bytes,
            completion,
            None,
            &super::FilingHead::Inherited,
        )
    }

    pub fn record_form_with_head_routing(
        &self,
        input: &RecordAskInput,
        title: &Value,
        questions: &Value,
        attachments: &[AskAttachment],
        artifact_ids: &[String],
        max_total_bytes: i64,
        completion: Option<&AskCompletionCall>,
        head: Option<&str>,
        filing_head: &super::FilingHead,
    ) -> Result<AskRequest, AskWriteError> {
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let routing =
                super::supervisor::routed_input(&tx, input, head, self.send_supervisor_v2())?;
            let updated = record_form_conn(
                &tx,
                routing.as_ref().map_or(input, |(_, routed)| routed),
                title,
                questions,
                attachments,
                artifact_ids,
                max_total_bytes,
            )?;
            super::record_filing_head(&tx, &updated.request_id, filing_head)?;
            if let Some((recipient, _)) = routing {
                super::supervisor::finish_filing(
                    &tx,
                    &updated,
                    head.unwrap(),
                    &recipient,
                    input.silence_policy,
                )?;
            }
            if let Some(origin) = completion {
                tool_completion::arm(&tx, &updated, origin, true)?;
            }
            tx.commit()?;
            Ok(updated)
        })
    }
}

/// Record a form inside the caller's transaction.
pub(crate) fn record_form_conn(
    tx: &Connection,
    input: &RecordAskInput,
    title: &Value,
    questions: &Value,
    attachments: &[AskAttachment],
    artifact_ids: &[String],
    max_total_bytes: i64,
) -> rusqlite::Result<AskRequest> {
    let mut mixed = Vec::new();
    for (field, present) in [
        ("options", input.options.is_some()),
        ("defaultDecision", input.default_decision.is_some()),
    ] {
        if present {
            mixed.push(FormError {
                question_id: None,
                option_id: None,
                field: field.into(),
                reason: "mixed_input".into(),
            });
        }
    }
    if !mixed.is_empty() {
        return Err(invalid_form(mixed));
    }
    let questions = validate_questions(title, questions, &[], &[], 6).map_err(invalid_form)?;
    if attachments.iter().map(|a| a.byte_count).sum::<i64>() > max_total_bytes {
        return Err(refuse(AskRefusal::new(
            ASK_ATTACHMENT_TOO_LARGE,
            "Ask attachments exceed the total limit.",
        )));
    }
    let mut input = input.clone();
    input.question = title.as_str().unwrap_or_default().into();
    input.answer_kind = None;
    if input.recipient_kind == AskRecipientKind::ParentSession {
        input.silence_policy = None;
        input.blocking = Some(true);
    }
    let policy = input.silence_policy.take();
    let request = record_ask_conn_with_purpose_and_attachments(
        &tx,
        AskPurpose::General,
        &input,
        attachments,
    )?;
    let auto_proceeded_at = policy
        .as_ref()
        .filter(|p| p.mode == SilencePolicyMode::Fyi)
        .map(|_| request.asked_at);
    // Form titles are literal, unlike legacy prose's escaped-newline repair.
    tx.execute("UPDATE ask_requests SET question=?2, silence_policy_json=?3, auto_proceeded_at=?4, resolution_at=?4 WHERE request_id=?1",
                params![request.request_id, input.question, to_json(&policy)?, auto_proceeded_at])?;
    insert_ask_artifacts_conn(&tx, &request.request_id, artifact_ids)?;
    let mut form = AskForm {
        title: input.question,
        revision: 1,
        round: 1,
        rounds: vec![FormRound {
            round: 1,
            questions,
            answers: None,
        }],
    };
    write_form_conn(&tx, &request.request_id, &form)?;
    if auto_proceeded_at.is_some() {
        resolve_recommended_conn(tx, &request.request_id, &mut form)?;
    }
    get_ask_conn(tx, &request.request_id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)
}

impl AlfonsoCoreStore {
    /// Patch only the open round; all non-form fields in input are already merged
    /// by the caller, just as they are for update_user_ask.
    pub fn update_user_ask_form(
        &self,
        input: &UpdateUserAskInput,
        title: Option<&Value>,
        questions: Option<&Value>,
        expected_revision: Option<i64>,
        max_total_bytes: i64,
    ) -> Result<UpdateUserAskResult, AskWriteError> {
        if input.options.is_some() || input.default_decision.is_some() {
            return Err(AskWriteError::Refused(AskRefusal::new(
                "answer_kind_change",
                "A form cannot become a single-question ask.",
            )));
        }
        self.update_user_ask_inner(
            input,
            max_total_bytes,
            Some(FormUpdate {
                title,
                questions,
                expected_revision,
            }),
        )
    }

    /// Revision check, validation, recommendation filling and the answer write
    /// share one transaction. Even retries validate before comparing sources.
    pub fn persist_form_answers_by_at_revision(
        &self,
        id: &str,
        answers: &Value,
        answered_at: i64,
        answered_by: Option<&str>,
        expected_revision: Option<i64>,
    ) -> Result<PersistAnswerResult, AskWriteError> {
        self.persist_form_answers_by_at_revision_with_channel(
            id,
            answers,
            answered_at,
            answered_by,
            expected_revision,
            None,
        )
    }

    pub fn persist_form_answers_by_at_revision_with_channel(
        &self,
        id: &str,
        answers: &Value,
        answered_at: i64,
        answered_by: Option<&str>,
        expected_revision: Option<i64>,
        channel: Option<prefrontal_core::attestation::AnswerChannel>,
    ) -> Result<PersistAnswerResult, AskWriteError> {
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let result = persist_form_answers_conn(
                &tx,
                id,
                answers,
                answered_at,
                answered_by,
                expected_revision,
            )?;
            super::record_answer_channel_conn(&tx, &result, channel)?;
            tx.commit()?;
            Ok(result)
        })
    }
}

pub(super) fn persist_form_answers_conn(
    tx: &Connection,
    id: &str,
    answers: &Value,
    answered_at: i64,
    answered_by: Option<&str>,
    expected_revision: Option<i64>,
) -> rusqlite::Result<PersistAnswerResult> {
    let Some(existing) = get_ask_conn(tx, id)? else {
        return Ok(PersistAnswerResult::NotFound);
    };
    if existing.canceled_at.is_some() {
        return Ok(PersistAnswerResult::Canceled(existing));
    }
    let form = get_form_conn(&tx, id)?;
    let (Some(mut form), Some(sent)) = (form, answers.as_object()) else {
        return Err(refuse(AskRefusal::new(
            "wrong_answer_shape",
            "Use an answers object for a form and answer for a single-question ask.",
        )));
    };
    if !revision_matches_conn(&tx, id, expected_revision)? || existing.auto_proceeded_at.is_some() {
        return Ok(PersistAnswerResult::Conflict(existing));
    }
    let rounds = effective_answers(&form, sent).map_err(|errors| {
        let mut refusal = AskRefusal::new("invalid_answers", "The form contains invalid answers.");
        refusal.answer_errors = errors;
        refuse(refusal)
    })?;
    if existing.answered_at.is_some() {
        return Ok(if rounds == form.rounds {
            PersistAnswerResult::Ok {
                request: existing,
                already_answered: true,
            }
        } else {
            PersistAnswerResult::Conflict(existing)
        });
    }
    ensure_no_spec_refire_for_ask_conn(&tx, &existing)?;
    form.rounds = rounds;
    let block = render_answer_block(&form.rounds);
    let changes = tx.execute(
                "UPDATE ask_requests SET answer=?2, answered_at=?3, answered_by=?4, answered_revision=revision
                 WHERE request_id=?1 AND revision=?5 AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL",
                params![id, block, answered_at, answered_by, form.revision],
            )?;
    if changes == 0 {
        return Ok(PersistAnswerResult::Conflict(existing));
    }
    retention::resolve_late_answer(&tx, id)?;
    write_form_conn(&tx, id, &form)?;
    tool_completion::note_form_close(tx, id, "answered", &form);
    if let Err(error) =
        crate::effects::retire_ask_reminders_for_resolved_ask_conn(&tx, id, answered_at)
    {
        eprintln!("[ask] reminders for answered form {id} were not retired: {error}");
    }
    let request = get_ask_conn(&tx, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
    crate::inbox::record_ask_answer_conn(&tx, &request, answered_at)?;
    super::supervisor::notify_escalated_answer(tx, &request, answered_at)?;
    Ok(PersistAnswerResult::Ok {
        request,
        already_answered: false,
    })
}

impl AlfonsoCoreStore {
    /// Add a round without rewriting earlier definitions or answers. The caller
    /// computes the new silence policy from the kept framing and follow-up time.
    pub fn follow_up_user_ask_form(
        &self,
        id: &str,
        asker_session_id: &str,
        questions: &Value,
        expected_revision: Option<i64>,
        silence_policy: Option<AskSilencePolicy>,
        at: i64,
    ) -> Result<UpdateUserAskResult, AskWriteError> {
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            let Some(existing) = get_ask_conn(&tx, id)? else { return Ok(UpdateUserAskResult::NotFound); };
            if existing.recipient_kind != AskRecipientKind::User || existing.purpose != AskPurpose::General || existing.asker_session_id != asker_session_id {
                return Ok(UpdateUserAskResult::NotAsker);
            }
            let Some(mut form) = get_form_conn(&tx, id)? else {
                return Err(refuse(AskRefusal::new("follow_up_not_allowed", "Only a resolved form can have a follow-up.")));
            };
            if !revision_matches_conn(&tx, id, expected_revision)? {
                return Err(refuse(AskRefusal::new("conflict", "The form revision changed.")));
            }
            let extras = ask_extras_conn(&tx, id)?.unwrap_or_default();
            if existing.canceled_at.is_some() || extras.resolution.as_deref() == Some("dismissed")
                || (existing.answered_at.is_none() && existing.auto_proceeded_at.is_none()) {
                return Err(refuse(AskRefusal::new("follow_up_not_allowed", "Only an answered or silence-resolved form can have a follow-up.")));
            }
            let earlier = form.rounds.iter().flat_map(|r| r.questions.clone()).collect::<Vec<_>>();
            let questions = validate_questions(&json!(form.title), questions, &earlier, &[], 3).map_err(invalid_form)?;
            let mut revisions = extras.revisions;
            revisions.push(AskRevision { revision: form.revision, question: form.title.clone(), options: None, default_decision: None,
                superseded_at_ms: at, title: Some(form.title.clone()), questions: form.rounds.last().map(|r| r.questions.clone()) });
            let policy = silence_policy.or_else(|| existing.silence_policy.map(|mut policy| {
                if let Some(deadline) = policy.wait_until {
                    policy.wait_until = Some(at.saturating_add(deadline.saturating_sub(extras.updated_at.unwrap_or(existing.asked_at))));
                }
                policy
            }));
            let auto_proceeded_at = policy.as_ref().filter(|p| p.mode == SilencePolicyMode::Fyi).map(|_| at);
            let changed = tx.execute(
                "UPDATE ask_requests SET revision=revision+1, updated_at=?3, revisions_json=?4,
                   answer=NULL, answer_artifact_ids_json=NULL, answered_at=NULL, answered_by=NULL, answered_revision=NULL, answer_channel=NULL,
                   consumed_at=NULL, consumed_by=NULL, claimed_at=NULL, claimed_by=NULL, delivered_at=NULL,
                   auto_proceeded_at=?5, resolution_at=?5, resolution=NULL,
                   reminder_count=0, last_reminded_at=NULL, renudge_attempts=0, last_renudged_at=NULL,
                   silence_policy_json=?6
                 WHERE request_id=?1 AND revision=?2 AND canceled_at IS NULL
                   AND (answered_at IS NOT NULL OR auto_proceeded_at IS NOT NULL)",
                params![id, form.revision, at, serde_json::to_string(&revisions).map_err(json_err)?, auto_proceeded_at, to_json(&policy)?],
            )?;
            if changed == 0 { return Err(refuse(AskRefusal::new("conflict", "The form changed before the follow-up."))); }
            form.round += 1;
            form.revision += 1;
            form.rounds.push(FormRound { round: form.round, questions, answers: None });
            write_form_conn(&tx, id, &form)?;
            if auto_proceeded_at.is_some() { resolve_recommended_conn(&tx, id, &mut form)?; }
            let updated = get_ask_conn(&tx, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?;
            tx.commit()?;
            Ok(UpdateUserAskResult::Updated(updated))
        })
    }
}

impl AlfonsoCoreStore {
    fn guarded_ask_write(
        &self,
        id: &str,
        expected_revision: Option<i64>,
        write: impl FnOnce(&Connection, Option<AskForm>) -> rusqlite::Result<bool>,
    ) -> Result<bool, AskStoreError> {
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if !revision_matches_conn(&tx, id, expected_revision)? {
                return Ok(false);
            }
            let form = get_form_conn(&tx, id)?;
            let changed = write(&tx, form)?;
            tx.commit()?;
            Ok(changed)
        })
        .map_err(AskStoreError::from)
    }

    pub fn clear_answer_at_revision(
        &self,
        id: &str,
        expected_revision: Option<i64>,
    ) -> Result<bool, AskStoreError> {
        self.guarded_ask_write(id, expected_revision, |conn, form| {
            refuse_campaign_mutation(conn, id, "campaign approval answers cannot be cleared outside the approval transaction")?;
            let changed = conn.execute(
                 "UPDATE ask_requests SET answer=NULL, answer_artifact_ids_json=NULL, answered_at=NULL, answered_revision=NULL, answer_channel=NULL, resolution_at=NULL, resolution=NULL,
                   answered_by=CASE WHEN form_title IS NOT NULL THEN NULL ELSE answered_by END
                 WHERE request_id=?1 AND consumed_at IS NULL AND canceled_at IS NULL", [id],
            )? > 0;
            if changed { clear_open_answers_conn(conn, id, form)?; }
            Ok(changed)
        })
    }

    pub fn mark_auto_proceeded_at_revision(
        &self,
        id: &str,
        at: i64,
        expected_revision: Option<i64>,
    ) -> Result<Option<AskProceedSnapshot>, AskStoreError> {
        self.with_ask_conn(|conn| {
            let tx = crate::board_generations::transaction(conn)?;
            if !revision_matches_conn(&tx, id, expected_revision)? { return Ok(None); }
            // A clarification can arrive after candidate selection. Recheck it
            // under the write lock rather than proceeding past the person's reply.
            if ask_extras_conn(&tx, id)?.and_then(|extras| extras.thread.last().map(|e| e.who == "user")).unwrap_or(false) { return Ok(None); }
            let changed = tx.execute(
                "UPDATE ask_requests SET auto_proceeded_at=?2, resolution_at=?2
                 WHERE request_id=?1 AND recipient_kind<>'supervisor' AND answered_at IS NULL AND canceled_at IS NULL AND auto_proceeded_at IS NULL", params![id, at],
            )?;
            if changed == 0 { return Ok(None); }
            let form = get_form_conn(&tx, id)?;
             let snapshot = if let Some(mut form) = form {
                 let answer = resolve_recommended_conn(&tx, id, &mut form)?;
                AskProceedSnapshot { revision: form.revision, round: Some(form.round), answer: Some(answer) }
            } else {
                let revision = ask_reminder_state_conn(&tx, id)?.ok_or(rusqlite::Error::QueryReturnedNoRows)?.revision;
                AskProceedSnapshot { revision, round: None, answer: None }
            };
            if let Some(ask)=get_ask_conn(&tx,id)? {
                crate::inbox::record_ask_resolution_conn(&tx,&ask,"proceed",snapshot.answer.as_deref(),at)?;
            }
            tx.commit()?;
            Ok(Some(snapshot))
        }).map_err(AskStoreError::from)
    }

    pub fn clear_auto_proceeded_at_revision(
        &self,
        id: &str,
        expected_revision: Option<i64>,
    ) -> Result<bool, AskStoreError> {
        self.guarded_ask_write(id, expected_revision, |conn, form| {
            let changed = conn.execute(
                "UPDATE ask_requests SET auto_proceeded_at=NULL, resolution_at=NULL,
                   answer=CASE WHEN form_title IS NOT NULL THEN NULL ELSE answer END
                 WHERE request_id=?1 AND (form_title IS NULL OR (auto_proceeded_at IS NOT NULL AND answered_at IS NULL))", [id],
            )? > 0;
            if changed { clear_open_answers_conn(conn, id, form)?; }
            Ok(changed)
        })
    }

    pub fn mark_answer_delivered_at_revision(
        &self,
        id: &str,
        at: i64,
        expected_revision: Option<i64>,
    ) -> Result<bool, AskStoreError> {
        self.guarded_ask_write(id, expected_revision, |conn, _| Ok(conn.execute(
            "UPDATE ask_requests SET delivered_at=?2, resolution_at=?2, resolution='answered_delivered'
             WHERE request_id=?1 AND answered_at IS NOT NULL AND resolution IS NULL AND (purpose IS NULL OR purpose <> 'campaign_approval')", params![id, at],
        )? > 0))
    }

    pub fn mark_operator_dismissal_delivered_at_revision(
        &self,
        id: &str,
        at: i64,
        expected_revision: Option<i64>,
    ) -> Result<bool, AskStoreError> {
        self.guarded_ask_write(id, expected_revision, |conn, _| {
            Ok(conn.execute(
                "UPDATE ask_requests SET delivered_at=COALESCE(delivered_at, ?2),
                consumed_at=COALESCE(consumed_at, ?2), claimed_at=NULL, claimed_by=NULL
             WHERE request_id=?1 AND operator_dismissed=1 AND canceled_at IS NOT NULL
               AND resolution='dismissed' AND delivered_at IS NULL",
                params![id, at],
            )? > 0)
        })
    }

    pub fn mark_answer_delivered_by_at_revision(
        &self,
        id: &str,
        at: i64,
        claimant: &str,
        expected_revision: Option<i64>,
    ) -> Result<bool, AskStoreError> {
        self.guarded_ask_write(id, expected_revision, |conn, _| Ok(conn.execute(
            "UPDATE ask_requests SET delivered_at=COALESCE(delivered_at, ?2), resolution_at=COALESCE(resolution_at, ?2), resolution='answered_delivered'
             WHERE request_id=?1 AND claimed_by=?3 AND answered_at IS NOT NULL AND canceled_at IS NULL AND (purpose IS NULL OR purpose <> 'campaign_approval')", params![id, at, claimant],
        )? > 0))
    }

    pub fn mark_consumed_at_revision(
        &self,
        id: &str,
        at: i64,
        expected_revision: Option<i64>,
    ) -> Result<bool, AskStoreError> {
        self.mark_consumed_by_at_revision(id, at, None, expected_revision)
    }

    pub fn mark_consumed_by_at_revision(
        &self,
        id: &str,
        at: i64,
        claimant: Option<&str>,
        expected_revision: Option<i64>,
    ) -> Result<bool, AskStoreError> {
        let claimant = claimant.filter(|c| !c.is_empty());
        self.guarded_ask_write(id, expected_revision, |conn, _| {
            refuse_campaign_mutation(conn, id, "campaign approval asks are consumed only by the approval transaction")?;
            Ok(conn.execute(
                "UPDATE ask_requests SET consumed_at=COALESCE(consumed_at, ?2), consumed_by=?3, claimed_at=?2, claimed_by=?3
                 WHERE request_id=?1 AND (
                    ((answered_at IS NOT NULL OR auto_proceeded_at IS NOT NULL) AND canceled_at IS NULL)
                    OR (operator_dismissed=1 AND canceled_at IS NOT NULL AND resolution='dismissed')
                 )
                   AND (delivered_at IS NULL OR (?3 IS NOT NULL AND claimed_by=?3))
                   AND (claimed_at IS NULL OR claimed_at < ?2-120000 OR (?3 IS NOT NULL AND claimed_by=?3))", params![id, at, claimant],
            )? > 0)
        })
    }

    pub fn clear_consumed_by_at_revision(
        &self,
        id: &str,
        claimant: &str,
        expected_revision: Option<i64>,
    ) -> Result<bool, AskStoreError> {
        self.guarded_ask_write(id, expected_revision, |conn, _| Ok(conn.execute(
            "UPDATE ask_requests SET consumed_at=NULL, consumed_by=NULL, claimed_at=NULL, claimed_by=NULL
             WHERE request_id=?1 AND claimed_by=?2 AND delivered_at IS NULL", params![id, claimant],
        )? > 0))
    }

    pub fn release_claim_at_revision(
        &self,
        id: &str,
        claimant: &str,
        expected_revision: Option<i64>,
    ) -> Result<bool, AskStoreError> {
        self.clear_consumed_by_at_revision(id, claimant, expected_revision)
    }

    pub fn clear_consumed_at_revision(
        &self,
        id: &str,
        expected_revision: Option<i64>,
    ) -> Result<bool, AskStoreError> {
        self.guarded_ask_write(id, expected_revision, |conn, _| {
            refuse_campaign_mutation(conn, id, "campaign approval consumption is immutable")?;
            Ok(conn.execute(
                "UPDATE ask_requests SET consumed_at=NULL, consumed_by=NULL, claimed_at=NULL, claimed_by=NULL
                 WHERE request_id=?1 AND delivered_at IS NULL", [id],
            )? > 0)
        })
    }
}

fn clear_open_answers_conn(
    conn: &Connection,
    id: &str,
    form: Option<AskForm>,
) -> rusqlite::Result<()> {
    if let Some(mut form) = form {
        if let Some(round) = form.rounds.last_mut() {
            round.answers = None;
        }
        write_form_conn(conn, id, &form)?;
    }
    Ok(())
}

fn refuse_campaign_mutation(conn: &Connection, id: &str, message: &str) -> rusqlite::Result<()> {
    if get_ask_conn(conn, id)?.is_some_and(|ask| ask.purpose == AskPurpose::CampaignApproval) {
        return Err(refuse(AskRefusal::new(
            ASK_CAMPAIGN_APPROVAL_IMMUTABLE,
            message,
        )));
    }
    Ok(())
}
