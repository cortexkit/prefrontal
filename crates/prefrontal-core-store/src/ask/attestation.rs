//! The verified user words an agent can attach for an ask it owns.

use super::*;

impl AlfonsoCoreStore {
    /// Resolve the recorded user answer and any explicitly selected user clarifications.
    /// Missing answer provenance is not evidence that the person, rather than a head, answered.
    pub fn resolve_ask_attestation(
        &self,
        id: &str,
        entries: &[usize],
        sender_session: &str,
        sender_agent: Option<&str>,
    ) -> Result<
        Result<Vec<prefrontal_core::attestation::VerifiedWords>, &'static str>,
        crate::CoreStoreError,
    > {
        use prefrontal_core::attestation::{AnswerChannel, VerifiedWords};
        self.with_read(|conn| {
            let Some(ask) = get_ask_conn(conn, id)? else { return Ok(Err("attest_ask_not_found")); };
            let (head, asker, channel): (Option<String>, Option<String>, Option<String>) = conn.query_row("SELECT head_agent_id, asker_agent_id, answer_channel FROM ask_requests WHERE request_id=?1", [id], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?;
            if head.as_ref().zip(asker.as_ref()).is_some_and(|(head, asker)| head != asker) {
                return Ok(Err("attest_ask_forbidden"));
            }
            let attributed = head.as_deref().or(asker.as_deref());
            let owns = match attributed {
                Some(agent) => sender_agent == Some(agent),
                None => ask.asker_session_id == sender_session && ask.purpose != AskPurpose::CampaignApproval,
            };
            if !owns { return Ok(Err("attest_ask_forbidden")); }
            let thread = ask_extras_conn(conn, id)?.unwrap_or_default().thread;
            let clarification_count = thread.iter().filter(|entry| entry.who == "user").count();
            // Ask read numbers entries in stored order, including agent entries.
            let mut clarifications = Vec::new();
            for number in entries.iter().copied().collect::<std::collections::BTreeSet<_>>() {
                let Some(entry) = number.checked_sub(1).and_then(|index| thread.get(index)).filter(|entry| entry.who == "user") else {
                    return Ok(Err("attest_ask_invalid_entry"));
                };
                clarifications.push(VerifiedWords::AskClarification {
                    ask_id: id.into(),
                    entry_number: Some(number),
                    question: ask.question.clone(),
                    text: entry.text.clone(),
                    clarified_at: entry.at_ms,
                    // Thread entries do not record their source channel.
                    channel: None,
                });
            }
            let Some(answered_at) = ask.answered_at else {
                return Ok(if clarifications.is_empty() { Err("attest_ask_unanswered") } else { Ok(clarifications) });
            };
            if ask.recipient_kind != AskRecipientKind::User || channel.is_none() {
                return Ok(Err("attest_ask_not_user_answered"));
            }
            let channel = match channel.as_deref() {
                Some("phone") => AnswerChannel::Phone,
                Some("desktop_app") => AnswerChannel::DesktopApp,
                Some("apps") => AnswerChannel::Apps,
                _ => return Ok(Err("attest_ask_not_user_answered")),
            };
            let Some(answer) = ask.answer else { return Ok(Err("attest_ask_unanswered")); };
            let words = [VerifiedWords::Ask { ask_id: id.into(), question: ask.question, options: ask.options.unwrap_or_default(), form_answers: forms::verified_form_answers_conn(conn, id)?, clarification_count: Some(clarification_count), answer, answered_at, channel: Some(channel) }];
            Ok(Ok(words.into_iter().chain(clarifications).collect()))
        })
    }
}
