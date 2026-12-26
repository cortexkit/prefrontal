//! Agent context appends to an ask's thread.

use super::*;

/// How long an identical agent append counts as a repeat of the earlier one.
/// A runner that lost a call's result repeats the call within moments; ten
/// minutes matches the window peer_send uses for an identical resend.
pub const ASK_APPEND_REPEAT_WINDOW_MS: i64 = 10 * 60 * 1000;

/// The thread after an agent's context append, and whether the append was
/// answered by an entry the thread already held.
#[derive(Debug, Clone, PartialEq)]
pub struct AskContextAppend {
    pub thread: Vec<AskThreadEntry>,
    /// True when the newest agent entry already carried this exact text and was
    /// written inside `ASK_APPEND_REPEAT_WINDOW_MS`, so nothing was written.
    pub duplicate_of_recent: bool,
}

impl AlfonsoCoreStore {
    /// Append agent context like `append_ask_context_with_artifacts`, unless
    /// the call repeats one that already landed. When the append carries no
    /// attachments and the newest agent entry has the same text, no
    /// attachments, and a time at or after `at_ms` minus
    /// `ASK_APPEND_REPEAT_WINDOW_MS`, nothing is written and the reply names
    /// that entry as already there. This is how a caller that lost the first
    /// reply can safely repeat the call without the user seeing the entry
    /// twice. The check and the write share one writer transaction, so two
    /// concurrent identical appends store one entry.
    ///
    /// An append that replies to the person lets the countdown of the default
    /// go on by `clock`, with time for the person to read the reply.
    pub fn append_ask_context_unless_repeated(
        &self,
        request_id: &str,
        text: &str,
        artifact_ids: &[String],
        max_total_bytes: i64,
        at_ms: i64,
        clock: &CountdownClock<'_>,
    ) -> Result<AskContextAppend, AskWriteError> {
        let associations = existing_associations(artifact_ids);
        self.append_ask_context_inner(
            request_id,
            text,
            &[],
            &associations,
            max_total_bytes,
            at_ms,
            true,
            clock,
        )
        .map(|(thread, _, duplicate_of_recent)| AskContextAppend {
            thread,
            duplicate_of_recent,
        })
    }

    /// Append context, inline compatibility bytes, and artifact associations in one transaction.
    pub fn append_ask_context_with_artifacts(
        &self,
        request_id: &str,
        text: &str,
        attachments: &[AskAttachment],
        artifact_ids: &[String],
        max_total_bytes: i64,
        at_ms: i64,
    ) -> Result<Vec<AskThreadEntry>, AskWriteError> {
        let associations = existing_associations(artifact_ids);
        self.append_ask_context_with_associations(
            request_id,
            text,
            attachments,
            &associations,
            max_total_bytes,
            at_ms,
            &CountdownClock::PLAIN,
        )
        .map(|(thread, _)| thread)
    }

    /// Append context like `append_ask_context_with_artifacts`, minting any
    /// committed uploads in the same transaction as the append. A refusal (the
    /// ask closed, attachments over the limit) or a failed association leaves
    /// no new artifact and every upload still committed for a retry. Returns
    /// the thread and the associated artifact ids in association order.
    #[allow(clippy::too_many_arguments)]
    pub fn append_ask_context_with_associations(
        &self,
        request_id: &str,
        text: &str,
        attachments: &[AskAttachment],
        associations: &[crate::ArtifactAssociation],
        max_total_bytes: i64,
        at_ms: i64,
        clock: &CountdownClock<'_>,
    ) -> Result<(Vec<AskThreadEntry>, Vec<String>), AskWriteError> {
        self.append_ask_context_inner(
            request_id,
            text,
            attachments,
            associations,
            max_total_bytes,
            at_ms,
            false,
            clock,
        )
        .map(|(thread, artifact_ids, _)| (thread, artifact_ids))
    }

    /// The shared append. With `skip_repeat`, a call that repeats the newest
    /// agent entry (see `append_ask_context_unless_repeated`) writes nothing
    /// and returns true as its third value.
    #[allow(clippy::too_many_arguments)]
    fn append_ask_context_inner(
        &self,
        request_id: &str,
        text: &str,
        attachments: &[AskAttachment],
        associations: &[crate::ArtifactAssociation],
        max_total_bytes: i64,
        at_ms: i64,
        skip_repeat: bool,
        clock: &CountdownClock<'_>,
    ) -> Result<(Vec<AskThreadEntry>, Vec<String>, bool), AskWriteError> {
        crate::artifact::validate_artifact_associations(associations)
            .map_err(|error| AskWriteError::Store(AskStoreError(error.to_string())))?;
        self.with_ask_conn(|conn| {
            let transaction = crate::board_generations::transaction(conn)?;
            let request = get_ask_conn(&transaction, request_id)?
                .ok_or_else(|| refuse(AskRefusal::not_found(request_id)))?;
            if request.recipient_kind == AskRecipientKind::Supervisor {
                return Err(refuse(AskRefusal::new(ASK_NOT_USER_ASK, "This ask waits for a Fonso, not the user, so the user's ask actions don't apply to it.")));
            }
            let mut extras =
                ask_extras_for_mutation_conn(&transaction, request_id)?.unwrap_or_default();
            // A repeat is answered before the open-ask check: the first call
            // may have been the one reply an answered ask still takes, and its
            // repeat must still report success rather than a closed ask.
            if skip_repeat
                && attachments.is_empty()
                && associations.is_empty()
                && repeats_newest_agent_entry(&extras.thread, text, at_ms)
            {
                // Nothing was written; dropping the transaction rolls back the reads.
                return Ok((extras.thread, Vec::new(), true));
            }
            // An answered ask still takes one reply to the user's newest clarification:
            // the user can write one and then answer before the agent replies.
            let replies_to_user = extras
                .thread
                .last()
                .is_some_and(|entry| entry.who == "user");
            if let Some(state) = ask_closed_state_conn(&transaction, &request)?.filter(|state| {
                !(replies_to_user && matches!(state, AskClosedState::Answered { .. }))
            }) {
                return Err(refuse(AskRefusal::not_open(request_id, state)));
            }
            let existing_total: i64 = extras
                .attachments
                .iter()
                .map(|attachment| attachment.byte_count)
                .sum();
            let added_total: i64 = attachments
                .iter()
                .map(|attachment| attachment.byte_count)
                .sum();
            if existing_total.saturating_add(added_total) > max_total_bytes {
                return Err(refuse(AskRefusal::new(
                    ASK_ATTACHMENT_TOO_LARGE,
                    format!("ask attachments exceed the total limit of {max_total_bytes} bytes"),
                )));
            }
            if request.answered_at.is_none() {
                veto_timer::resume_after_reply(&transaction, request_id, at_ms, clock)?;
            }
            let first_index = extras.attachments.len();
            let artifact_ids = crate::artifact::resolve_artifact_associations_in_transaction(
                &transaction,
                associations,
            )?;
            extras.attachments.extend_from_slice(attachments);
            extras.thread.push(AskThreadEntry {
                who: "agent".to_string(),
                text: text.to_string(),
                at_ms,
                deliver: None,
                delivered_ms: None,
                attachment_indexes: (!attachments.is_empty())
                    .then(|| (first_index..first_index + attachments.len()).collect()),
                artifact_ids: (!artifact_ids.is_empty()).then(|| artifact_ids.to_vec()),
            });
            transaction.execute(
                "UPDATE ask_requests SET attachments_json=?1, thread_json=?2 WHERE request_id=?3",
                params![
                    (!extras.attachments.is_empty())
                        .then(|| serde_json::to_string(&extras.attachments))
                        .transpose()
                        .map_err(json_err)?,
                    serde_json::to_string(&extras.thread).map_err(json_err)?,
                    request_id,
                ],
            )?;
            insert_ask_artifacts_conn(&transaction, request_id, &artifact_ids)?;
            crate::inbox::record_ask_wake_conn(&transaction, &request, at_ms, false)?;
            transaction.commit()?;
            Ok((extras.thread, artifact_ids, false))
        })
    }
}

/// Whether an attachment-free append of `text` at `at_ms` repeats the newest
/// agent entry: same text, no attachments of its own, and written within
/// `ASK_APPEND_REPEAT_WINDOW_MS` before `at_ms`. Only the newest agent entry
/// counts, so text the agent wrote earlier and then moved past can be said again.
fn repeats_newest_agent_entry(thread: &[AskThreadEntry], text: &str, at_ms: i64) -> bool {
    thread
        .iter()
        .rev()
        .find(|entry| entry.who == "agent")
        .is_some_and(|entry| {
            entry.text == text
                && entry.attachment_indexes.is_none()
                && entry.artifact_ids.is_none()
                && entry.at_ms >= at_ms.saturating_sub(ASK_APPEND_REPEAT_WINDOW_MS)
        })
}

#[cfg(test)]
#[path = "context_append_tests.rs"]
mod tests;
