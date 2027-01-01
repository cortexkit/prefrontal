use super::*;

/// The refusal of an answer that was given to other words than the question has now. An answer
/// that names no revision can come from an old view or an old notification, so it's refused
/// once the question or its options were worded in another way.
pub(crate) fn answer_revision_conflict_conn(
    connection: &Connection,
    id: &str,
    answer: &str,
    expected_revision: Option<i64>,
) -> rusqlite::Result<Option<PersistAnswerResult>> {
    let outdated = match expected_revision {
        Some(_) => ask_revision_mismatch_conn(connection, id, expected_revision)?,
        None => words_changed_conn(connection, id, answer)?,
    };
    if outdated {
        return Ok(get_ask_conn(connection, id)?.map(PersistAnswerResult::Conflict));
    }
    Ok(None)
}

/// Whether the open question once had other words. The answer's own check refuses an option
/// that an update removed, and names it, so such an answer isn't counted here.
fn words_changed_conn(connection: &Connection, id: &str, answer: &str) -> rusqlite::Result<bool> {
    let Some(ask) = get_ask_conn(connection, id)?.filter(|ask| {
        ask.answered_at.is_none() && ask.canceled_at.is_none() && ask.auto_proceeded_at.is_none()
    }) else {
        return Ok(false);
    };
    let extras = ask_extras_conn(connection, id)?.unwrap_or_default();
    Ok(extras
        .revisions
        .iter()
        .any(|earlier| earlier.question != ask.question || earlier.options != ask.options)
        && !extras
            .removed_option_labels(ask.options.as_deref())
            .iter()
            .any(|label| label == answer.trim()))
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
    let reopen_park =
        existing.auto_proceeded_at.is_some() && owner_loop_still_parked(connection, &existing)?;
    if existing.auto_proceeded_at.is_some() && !reopen_park {
        return Ok(PersistAnswerResult::Conflict(existing));
    }
    if answer.trim().is_empty() {
        return Err(refuse(AskRefusal::new(
            "invalid_answer",
            "The answer is blank. Send the answer text, or one of the ask's options.",
        )));
    }
    ensure_no_spec_refire_for_ask_conn(connection, &existing)?;
    // The callers refuse an answer that was given to an earlier wording. One that
    // names an option which an update removed gets here: the choice no longer
    // exists and is refused by name. Only labels a superseded revision offered can match here, so asks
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
    // Other defaults remain final. An owner-loop park didn't start a new round
    // or create work items, so the real answer can take its place on the parked campaign.
    let changes = connection.execute(
        "UPDATE ask_requests SET answer = ?1, answered_at = ?2, answered_by = ?3,
                 answered_revision = revision, auto_proceeded_at = NULL,
                 resolution_at = CASE WHEN purpose='campaign_approval' THEN ?2 ELSE resolution_at END
         WHERE request_id = ?4 AND answered_at IS NULL
            AND canceled_at IS NULL AND (auto_proceeded_at IS NULL OR ?5)",
        params![answer, answered_at, answered_by, id, reopen_park],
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
    crate::runner_head::follow_newest::apply_follow_newest_answer(
        connection,
        id,
        Some(answer),
        answered_at,
    )?;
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

fn owner_loop_still_parked(connection: &Connection, ask: &AskRequest) -> rusqlite::Result<bool> {
    let campaign = &ask.asker_session_id;
    if ask.recipient_kind != AskRecipientKind::ParentSession
        || ask.consumed_at.is_some()
        || !ask.request_id.starts_with("owner-loop-")
    {
        return Ok(false);
    }
    if !parked_owner_ask_ids(connection, campaign)?.is_some_and(|ids| ids.contains(&ask.request_id))
    {
        return Ok(false);
    }
    connection.query_row(
        "SELECT NOT (EXISTS(SELECT 1 FROM campaign f JOIN consult c ON c.consult_id=f.campaign_id
            WHERE f.refired_from=?1 AND c.created_at>=?2)
          OR EXISTS(SELECT 1 FROM (
              SELECT consult_id AS id FROM consult INDEXED BY board_version_consult_owner_idx
              WHERE phase!='done' EXCEPT SELECT campaign_id FROM campaign) alone
            CROSS JOIN consult c ON c.consult_id=alone.id WHERE c.created_at>=?2
            AND json_extract(CASE WHEN json_valid(c.prompt_json) THEN c.prompt_json ELSE '{}' END,'$.refiredFrom')=?1))",
        params![campaign, ask.asked_at], |row| row.get(0),
    )
}

fn parked_owner_ask_ids(
    connection: &Connection,
    campaign: &str,
) -> rusqlite::Result<Option<[String; 2]>> {
    connection
        .query_row(
            "SELECT max(c.round-1,0) FROM campaign f JOIN consult c ON c.consult_id=f.campaign_id
         WHERE f.campaign_id=?1 AND f.holding_reason='escalation_parked'
           AND c.phase='fanout' AND f.archived_at IS NULL",
            [campaign],
            |row| {
                let round: i64 = row.get(0)?;
                Ok([
                    format!("owner-loop-{campaign}-r{round}"),
                    format!("owner-loop-{campaign}-mint-r{round}"),
                ])
            },
        )
        .optional()
}

impl AlfonsoCoreStore {
    /// An owner can explicitly answer a defaulted park without making it an open reminder again.
    pub fn defaulted_owner_asks_for_prompt(
        &self,
        campaign: &str,
    ) -> Result<Vec<AskRequest>, AskStoreError> {
        self.with_read(|conn| {
            let mut asks = Vec::new();
            for id in parked_owner_ask_ids(conn, campaign)?.into_iter().flatten() {
                if let Some(ask) = get_ask_conn(conn, &id)? {
                    if ask.auto_proceeded_at.is_some()
                        && ask.answered_at.is_none()
                        && ask.canceled_at.is_none()
                        && owner_loop_still_parked(conn, &ask)?
                    {
                        asks.push(ask);
                    }
                }
            }
            Ok(asks)
        })
        .map_err(err)
    }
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
                answer_revision_conflict_conn(&transaction, id, answer, expected_revision)?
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
