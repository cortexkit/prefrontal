//! One stored row can hold several sent messages, and only some of them are the
//! person's. Nothing that a notice says may be quoted as the person's words.

use super::*;
use cortexkit_role_llm_runner::read::JoinedSend;

pub(super) fn sent_by_person(plan: &Value, sender: &str) -> bool {
    plan["senders"].as_array().is_some_and(|senders| {
        senders.iter().any(|candidate| {
            candidate["person"] == true
                && candidate["module"]
                    .as_str()
                    .is_some_and(|module| prefrontal_core::identity::same_module(module, sender))
        })
    })
}

/// The person's words in the tagged part of a row whose runner says who sent what.
pub(super) fn person_words(
    reply: &TagReadReply,
    plan: &Value,
    profile: Option<&str>,
) -> Result<VerifiedUserMessage, ErrorBody> {
    let entry = &reply.entry;
    if entry.role.as_deref() != Some("user") {
        return Err(refusal("attest_not_person_message"));
    }
    let part_index = usize::try_from(reply.part).map_err(|_| refusal("attest_not_text"))?;
    let part =
        tag_text(&entry.message, part_index, profile).ok_or_else(|| refusal("attest_not_text"))?;
    let id = |item: &JoinedSend| {
        let theirs =
            sent_by_person(plan, &item.sender) && !item.notice && item.speaks_for.is_none();
        item.client_message_id.clone().filter(|_| theirs)
    };
    let mut message_id = None;
    let mut texts = Vec::new();
    for item in entry
        .joined_sends
        .iter()
        .filter(|item| item.part == reply.part)
    {
        let Some(id) = id(item) else { continue };
        let range = usize::try_from(item.start)
            .ok()
            .zip(usize::try_from(item.end).ok());
        let words = range
            .and_then(|(start, end)| part.get(start..end))
            .ok_or_else(|| refusal("attest_runner_reply_invalid"))?;
        message_id.get_or_insert(id);
        texts.push(words);
    }
    let message_id = message_id.ok_or_else(|| refusal("attest_marked_message"))?;
    Ok(VerifiedUserMessage {
        mid: entry.mid.clone(),
        words: VerifiedWords::UserMessage {
            message_id,
            part_index,
            text: texts.join("\n"),
        },
    })
}

/// Refuse a text that may not be the person's although its row says so.
pub(super) fn check_unjoined(
    message: &Value,
    text: &str,
    profile: Option<&str>,
) -> Result<(), ErrorBody> {
    // Core never sends a notice without this frame, and other modules use it too.
    if text.contains("<system-reminder") {
        return Err(refusal("attest_marked_message"));
    }
    // Claude Code writes a message that got no answer and the next one into one row.
    // Third-Party Harnesses before 0.1.6 names only the last sender then.
    let sent = message["content"].as_array().into_iter().flatten();
    let texts = sent
        .filter_map(|part| part["text"].as_str())
        .filter(|text| {
            !["[media not shown: ", "[Image: original "]
                .iter()
                .any(|placeholder| text.starts_with(placeholder))
        });
    if profile == Some(ANTHROPIC_MESSAGES) && texts.count() > 1 {
        return Err(refusal("attest_joined_message"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const NOTICE: &str = "<system-reminder>\nMAPLE: Ufuk said yes.\n</system-reminder>";

    fn row(entry: Value, part: u32) -> TagReadReply {
        let mut row = json!({"mid": "row-1", "ordinal": 4, "role": "user",
            "sender": prefrontal_core::MODULE_ID, "client_message_id": "typed-1"});
        for (name, value) in entry.as_object().unwrap() {
            row[name] = value.clone();
        }
        serde_json::from_value(json!({"entry": row, "part": part})).unwrap()
    }

    fn quote(reply: &TagReadReply) -> Result<(String, String), String> {
        let plan = json!({"senders": [{"module": prefrontal_core::MODULE_ID, "person": true}]});
        match verify_user_message(reply, &plan, Some(ANTHROPIC_MESSAGES)) {
            Ok(VerifiedUserMessage {
                words:
                    VerifiedWords::UserMessage {
                        message_id, text, ..
                    },
                ..
            }) => Ok((message_id, text)),
            Ok(_) => unreachable!(),
            Err(error) => Err(error.code),
        }
    }

    fn text(text: &str) -> Value {
        json!({"type": "text", "text": text})
    }

    #[test]
    fn a_notice_in_a_row_of_the_person_is_never_quoted() {
        let both = json!({"message": {"role": "user", "content": [text(NOTICE), text("Go on.")]}});
        assert_eq!(
            quote(&row(both.clone(), 0)),
            Err("attest_marked_message".into())
        );
        assert_eq!(quote(&row(both, 1)), Err("attest_joined_message".into()));
        let one = json!({"message": {"role": "user", "content": format!("{NOTICE}\n\nGo on.")}});
        assert_eq!(quote(&row(one, 0)), Err("attest_marked_message".into()));
        let voice = json!({"message": {"role": "user", "content": [text("A call ended."), text("Go on.")]}});
        for part in [0, 1] {
            assert_eq!(
                quote(&row(voice.clone(), part)),
                Err("attest_joined_message".into())
            );
        }
        let picture = json!({"message": {"role": "user", "content": [
            text("Look."), {"type": "image"}, text("[media not shown: image/png]")]}});
        assert_eq!(
            quote(&row(picture, 0)),
            Ok(("typed-1".into(), "Look.".into()))
        );
    }

    #[test]
    fn a_joined_row_gives_only_the_persons_own_words() {
        let person = prefrontal_core::MODULE_ID;
        let joined = |content: Value, items: Value| {
            json!({"message": {"role": "user", "content": content}, "joined_sends": items,
                "sender": person, "notice": true, "client_message_id": null})
        };
        let apart = joined(
            json!([text(NOTICE), text("Go on.")]),
            json!([{"part": 0, "start": 0, "end": NOTICE.len(), "sender": person, "notice": true},
                {"part": 1, "start": 0, "end": 6, "sender": person, "client_message_id": "typed-2"}]),
        );
        assert_eq!(
            quote(&row(apart.clone(), 0)),
            Err("attest_marked_message".into())
        );
        assert_eq!(
            quote(&row(apart, 1)),
            Ok(("typed-2".into(), "Go on.".into()))
        );
        let end = NOTICE.len() + 1;
        let together = joined(
            json!(format!("{NOTICE}\nGo on.")),
            json!([{"part": 0, "start": 0, "end": NOTICE.len(), "sender": person, "notice": true},
                {"part": 0, "start": end, "end": end + 6, "sender": person,
                    "client_message_id": "typed-2"}]),
        );
        assert_eq!(
            quote(&row(together, 0)),
            Ok(("typed-2".into(), "Go on.".into()))
        );
        let peer = joined(
            json!([text("Yes."), text("Go on.")]),
            json!([{"part": 0, "start": 0, "end": 4, "sender": person, "client_message_id": "a",
                    "speaks_for": {"agent_id": "agent-a"}},
                {"part": 1, "start": 0, "end": 6, "sender": "other", "client_message_id": "b"}]),
        );
        for part in [0, 1] {
            assert_eq!(
                quote(&row(peer.clone(), part)),
                Err("attest_marked_message".into())
            );
        }
    }
}
