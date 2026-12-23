use prefrontal_core_store::reviews::{RoundReplyInput, RoundStateInput};

use super::*;

pub(super) fn part_error(part: &str, index: usize, mut error: ReviewError) -> ReviewError {
    error.message = format!("{part}[{index}]: {}", error.message);
    let detail = error.detail.get_or_insert_with(|| json!({}));
    detail["part"] = json!(part);
    detail["index"] = json!(index);
    error
}

/// Add `part` and `index` to `detail` without `part_error`'s message prefix, so
/// a note's `too_large` keeps its exact message.
pub(super) fn part_detail(part: &str, index: usize, mut error: ReviewError) -> ReviewError {
    let detail = error.detail.get_or_insert_with(|| json!({}));
    detail["part"] = json!(part);
    detail["index"] = json!(index);
    error
}

fn parse_part<T>(
    params: &Value,
    part: &str,
    parse: impl Fn(&Value) -> Result<T, ReviewError>,
) -> Result<Vec<T>, ReviewError> {
    match &params[part] {
        Value::Null => Ok(Vec::new()),
        Value::Array(items) => items
            .iter()
            .enumerate()
            .map(|(index, item)| parse(item).map_err(|error| part_error(part, index, error)))
            .collect(),
        _ => Err(ReviewError::invalid(format!("{part} must be an array"))),
    }
}

pub(super) fn parse_replies(params: &Value) -> Result<Vec<RoundReplyInput>, ReviewError> {
    parse_part(params, "replies", |item| {
        let note = string(item, "note")?;
        let text = string(item, "text")?;
        cap("text", text, caps::REPLY)?;
        Ok(RoundReplyInput {
            note: note.into(),
            text: text.into(),
        })
    })
}

pub(super) fn parse_states(params: &Value) -> Result<Vec<RoundStateInput>, ReviewError> {
    parse_part(params, "states", |item| {
        let note = string(item, "note")?;
        let state = string(item, "state")?;
        let reason = optional_string(item, "reason")?;
        check_state(state, reason)?;
        Ok(RoundStateInput {
            note: note.into(),
            state: state.into(),
            reason: reason.map(str::to_owned),
        })
    })
}

pub(super) fn write(
    params: &Value,
    store: &AlfonsoCoreStore,
    review: &ReviewRecord,
    send: SendKey,
    replies: &[RoundReplyInput],
    states: &[RoundStateInput],
    now: i64,
) -> Result<Value, ReviewError> {
    let notes = parse_round_notes(&review.subject_kind, &params["notes"], true)?;
    let (version, subject, snapshot) = if notes.is_empty() {
        // A thread-only send doesn't read or advance the subject version.
        (String::new(), review.subject.clone(), None)
    } else {
        let version = string(params, "version")?;
        cap("version", version, 256)?;
        (
            version.to_owned(),
            subject_at(review, version),
            new_version(store, review, version)?,
        )
    };
    let write = store
        .review_round_send(
            &RoundInput {
                review_id: review.review_id.clone(),
                version,
                sender: ReviewParty::user(),
                subject,
                snapshot,
                notes,
                send: Some(send),
                notify_agent: true,
                now,
            },
            replies,
            states,
        )
        .map_err(ReviewError::write_store)?
        .map_err(|refusal| store_refusal(refusal, &review.review_id, None))?;
    round_reply(store, &write)
}

pub(super) fn reply_message(review: &ReviewRecord, note: &str, reply_id: &str) -> Option<String> {
    let reply = review
        .notes
        .iter()
        .find(|n| n.note_id == note)?
        .replies
        .iter()
        .find(|r| r.reply_id == reply_id)?;
    Some(text::user_replied(
        note,
        &review.review_id,
        &subject_name(review),
        &reply.text,
    ))
}

pub(super) fn state_message(
    review_id: &str,
    note: &str,
    state: &str,
    reason: Option<&str>,
) -> String {
    match state {
        "done" => text::user_marked_done(note, review_id),
        "open" => text::user_reopened(note, review_id),
        _ => text::user_marked_wont_fix(note, review_id, reason.unwrap_or_default()),
    }
}

pub(super) fn send_message(
    store: &AlfonsoCoreStore,
    review: &ReviewRecord,
    send_id: &str,
) -> Option<String> {
    let write = store
        .review_round_send_receipt(&review.review_id, send_id)
        .ok()??;
    let mut parts = vec![text::user_sent_together(
        &review.review_id,
        &subject_name(review),
    )];
    if let Some(round) = write.round {
        parts.push(round_message(store, review, round)?);
    }
    for reply in &write.replies {
        parts.push(reply_message(review, &reply.note, &reply.reply)?);
    }
    parts.extend(write.states.iter().map(|state| {
        state_message(
            &review.review_id,
            &state.note,
            &state.state,
            state.reason.as_deref(),
        )
    }));
    Some(parts.join("\n\n"))
}
