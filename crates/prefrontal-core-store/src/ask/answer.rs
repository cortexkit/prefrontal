use super::*;

pub(crate) fn answer_revision_conflict_conn(
    connection: &Connection,
    id: &str,
    expected_revision: Option<i64>,
) -> rusqlite::Result<Option<PersistAnswerResult>> {
    if ask_revision_mismatch_conn(connection, id, expected_revision)? {
        return Ok(get_ask_conn(connection, id)?.map(PersistAnswerResult::Conflict));
    }
    Ok(None)
}

pub(crate) fn persist_answer_by_conn(
    connection: &Connection,
    id: &str,
    answer: &str,
    answered_at: i64,
    answered_by: Option<&str>,
) -> rusqlite::Result<PersistAnswerResult> {
    persist_answer_conn(connection, id, answer, answered_at, answered_by, None, None)
}

pub(super) fn persist_answer_conn(
    connection: &Connection,
    id: &str,
    answer: &str,
    answered_at: i64,
    answered_by: Option<&str>,
    edited_request_key: Option<&str>,
    reply: Option<&str>,
) -> rusqlite::Result<PersistAnswerResult> {
    persist_answer_with_selections_conn(
        connection,
        id,
        answer,
        answered_at,
        answered_by,
        edited_request_key,
        reply,
        None,
    )
}

fn persist_answer_with_selections_conn(
    connection: &Connection,
    id: &str,
    answer: &str,
    answered_at: i64,
    answered_by: Option<&str>,
    edited_request_key: Option<&str>,
    reply: Option<&str>,
    selections: Option<&serde_json::Value>,
) -> rusqlite::Result<PersistAnswerResult> {
    // Settle an ended held call before accepting an answer, so its old run cannot be revived.
    crate::held_worker_ask::settle_conn(connection, id, answered_at)?;
    let existing = get_ask_conn(connection, id)?;
    let Some(existing) = existing else {
        return Ok(PersistAnswerResult::NotFound);
    };
    // Cingulate is the service that confirms permission decisions. A prose answer must never release
    // the parked worker before Cingulate confirms the outcome.
    if existing.purpose == AskPurpose::ToolPermission {
        return Err(refuse(AskRefusal::new(
            ASK_TOOL_PERMISSION_ANSWER,
            "tool_permission answers require work(prompt) with the acc_ id",
        )));
    }
    if existing.canceled_at.is_some() {
        return Ok(PersistAnswerResult::Canceled(existing));
    }
    if forms::get_form_conn(connection, id)?.is_some() {
        return Err(refuse(AskRefusal::new(
            "wrong_answer_shape",
            "Use answers to answer a form.",
        )));
    }
    if existing.purpose == AskPurpose::CampaignApproval {
        parse_campaign_approval_answer(answer).map_err(|error| {
            refuse(AskRefusal::new(
                ASK_INVALID_CAMPAIGN_APPROVAL_ANSWER,
                error.0,
            ))
        })?;
    }
    if existing.purpose == AskPurpose::HireDecision {
        hire_decision::validate_answer(answer, edited_request_key)?;
    }
    let catalog_answer =
        hire_decision::catalog_answer_conn(connection, &existing, answer, selections)?;
    if existing.answered_at.is_some() {
        if same_answer(connection, &existing, answer, reply)?
            && hire_decision::catalog_answer_matches(catalog_answer.as_ref())
        {
            return Ok(PersistAnswerResult::Ok {
                request: existing,
                already_answered: true,
            });
        }
        return Ok(PersistAnswerResult::Conflict(existing));
    }
    if existing.auto_proceeded_at.is_some() {
        return Ok(PersistAnswerResult::Conflict(existing));
    }
    if answer.trim().is_empty() {
        return Err(refuse(AskRefusal::new(
            "invalid_answer",
            "The answer is blank. Send the answer text, or one of the ask's options.",
        )));
    }
    ensure_no_spec_refire_for_ask_conn(connection, &existing)?;
    // An answer given against an earlier revision of an ask that was updated in
    // place is still the answer to the same decision, unless the option it names
    // was removed by the update: then the choice no longer exists and is refused
    // by name. Only labels a superseded revision offered can match here, so asks
    // that were never updated are unaffected.
    if let Some(extras) = ask_extras_conn(connection, id)? {
        let chosen = answer.trim();
        if let Some(option) = extras
            .removed_option_labels(existing.options.as_deref())
            .into_iter()
            .find(|label| label == chosen)
        {
            return Ok(PersistAnswerResult::OptionRemoved {
                request: existing,
                option,
            });
        }
    }
    // The conditional update also guards auto_proceeded_at: a veto window that already
    // elapsed and proceeded must not then accept a late answer.
    let changes = connection.execute(
        "UPDATE ask_requests SET answer = ?1, answered_at = ?2, answered_by = ?3,
                 answered_revision = revision,
                 resolution_at = CASE WHEN purpose='campaign_approval' THEN ?2 ELSE resolution_at END
         WHERE request_id = ?4 AND answered_at IS NULL
           AND canceled_at IS NULL AND auto_proceeded_at IS NULL",
        params![answer, answered_at, answered_by, id],
    )?;
    if changes != 0 {
        retention::resolve_late_answer(connection, id)?;
    }
    let updated = get_ask_conn(connection, id)?;
    let Some(updated) = updated else {
        return Ok(PersistAnswerResult::NotFound);
    };
    // Another writer may have won: re-apply the same idempotent/conflict decision
    // against the now-durable row, so we never report a different answer
    // than what is actually stored.
    if changes == 0 {
        if updated.canceled_at.is_some() {
            return Ok(PersistAnswerResult::Canceled(updated));
        }
        if updated.answered_at.is_some() {
            let latest =
                hire_decision::catalog_answer_conn(connection, &updated, answer, selections)?;
            if same_answer(connection, &updated, answer, reply)?
                && hire_decision::catalog_answer_matches(latest.as_ref())
            {
                return Ok(PersistAnswerResult::Ok {
                    request: updated,
                    already_answered: true,
                });
            }
            return Ok(PersistAnswerResult::Conflict(updated));
        }
        return Ok(PersistAnswerResult::Conflict(updated));
    }
    if updated.answered_at != Some(answered_at)
        || updated.answer.as_deref() != Some(answer)
        || updated.answered_by.as_deref() != answered_by
    {
        return Ok(PersistAnswerResult::Conflict(updated));
    }
    // A reminder about this ask that is still waiting in core (held for a busy session, or
    // not yet handed to its host) would otherwise reach the parent after its answer. Retire
    // it with the answer. A failure here must not lose the answer: SQLite rolls back only
    // the failed statement, and the reminder's hand-off re-check still drops it.
    if let Err(error) =
        crate::effects::retire_ask_reminders_for_resolved_ask_conn(connection, id, answered_at)
    {
        eprintln!("[ask] reminders for answered ask {id} were not retired: {error}");
    }
    if updated.purpose == AskPurpose::HireDecision {
        if let Some(catalog_answer) = catalog_answer {
            catalog_answer.write(connection, id)?;
        }
        hire_decision::record_answer_conn(
            connection,
            id,
            answer,
            answered_at,
            edited_request_key,
            reply,
        )?;
    }
    crate::inbox::record_ask_answer_conn(connection, &updated, answered_at)?;
    super::supervisor::notify_escalated_answer(connection, &updated, answered_at)?;
    Ok(PersistAnswerResult::Ok {
        request: updated,
        already_answered: false,
    })
}

fn same_answer(
    conn: &Connection,
    ask: &AskRequest,
    answer: &str,
    reply: Option<&str>,
) -> rusqlite::Result<bool> {
    Ok(ask.answer.as_deref().unwrap_or("") == answer
        && (ask.purpose != AskPurpose::HireDecision
            || answer != "Decline"
            || hire_decision::reply_conn(conn, &ask.request_id)?.as_deref() == reply))
}

impl AlfonsoCoreStore {
    pub fn persist_answer_at_revision_with_reply(
        &self,
        id: &str,
        answer: &str,
        answered_at: i64,
        answered_by: Option<&str>,
        expected_revision: Option<i64>,
        channel: Option<prefrontal_core::attestation::AnswerChannel>,
        reply: Option<&str>,
    ) -> Result<PersistAnswerResult, AskWriteError> {
        self.persist_answer_at_revision_inner(
            id,
            answer,
            answered_at,
            answered_by,
            expected_revision,
            channel,
            reply,
            None,
        )
    }

    pub fn persist_answer_at_revision_with_selections(
        &self,
        id: &str,
        answer: &str,
        answered_at: i64,
        answered_by: Option<&str>,
        expected_revision: Option<i64>,
        channel: Option<prefrontal_core::attestation::AnswerChannel>,
        selections: &serde_json::Value,
    ) -> Result<PersistAnswerResult, AskWriteError> {
        self.persist_answer_at_revision_inner(
            id,
            answer,
            answered_at,
            answered_by,
            expected_revision,
            channel,
            None,
            Some(selections),
        )
    }

    fn persist_answer_at_revision_inner(
        &self,
        id: &str,
        answer: &str,
        answered_at: i64,
        answered_by: Option<&str>,
        expected_revision: Option<i64>,
        channel: Option<prefrontal_core::attestation::AnswerChannel>,
        reply: Option<&str>,
        selections: Option<&serde_json::Value>,
    ) -> Result<PersistAnswerResult, AskWriteError> {
        self.with_ask_conn(|connection| {
            let transaction = crate::board_generations::transaction(connection)?;
            let reply = if let Some(reply) = reply {
                hire_decision::validate_reply(&transaction, id, answer, reply)?
            } else {
                None
            };
            if forms::get_form_conn(&transaction, id)?.is_some()
                && get_ask_conn(&transaction, id)?.is_some_and(|ask| ask.canceled_at.is_none())
            {
                return Err(refuse(AskRefusal::new(
                    "wrong_answer_shape",
                    "Use answers to answer a form.",
                )));
            }
            if let Some(conflict) =
                answer_revision_conflict_conn(&transaction, id, expected_revision)?
            {
                return Ok(conflict);
            }
            let result = persist_answer_with_selections_conn(
                &transaction,
                id,
                answer,
                answered_at,
                answered_by,
                None,
                reply,
                selections,
            )?;
            record_answer_channel_conn(&transaction, &result, channel)?;
            transaction.commit()?;
            Ok(result)
        })
    }
}

pub(crate) fn record_answer_channel_conn(
    connection: &Connection,
    result: &PersistAnswerResult,
    channel: Option<prefrontal_core::attestation::AnswerChannel>,
) -> rusqlite::Result<()> {
    if let PersistAnswerResult::Ok {
        request,
        already_answered: false,
    } = result
    {
        connection.execute(
            "UPDATE ask_requests SET answer_channel=?2 WHERE request_id=?1",
            params![request.request_id, channel.map(|channel| channel.as_str())],
        )?;
    }
    Ok(())
}
