use super::*;

/// A send that adds replies or state changes, with or without a round of notes.
pub const REVIEW_SEND_TEMPLATE: &str = "review.send.v1";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoundReplyInput {
    pub note: String,
    pub text: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RoundStateInput {
    pub note: String,
    pub state: String,
    pub reason: Option<String>,
}

impl AlfonsoCoreStore {
    /// Apply a person's replies and state changes together with any new notes.
    pub fn review_round_send(
        &self,
        input: &RoundInput,
        replies: &[RoundReplyInput],
        states: &[RoundStateInput],
    ) -> Result<Result<ReviewWrite, ReviewRefusal>, CoreStoreError> {
        let outcome = self.review_write(|tx| round_send_tx(tx, input, replies, states));
        if matches!(input.subject["kind"].as_str(), Some("file" | "diff")) {
            self.release_unused_review_snapshot(input.snapshot.as_ref())?;
        }
        outcome
    }

    /// Look up the actions for an agent notification without storing their text in the inbox.
    pub fn review_round_send_receipt(
        &self,
        review_id: &str,
        send_id: &str,
    ) -> Result<Option<ReviewWrite>, CoreStoreError> {
        self.with_read(|db| {
            db.query_row(
                "SELECT result_json FROM review_send
                 WHERE sender='user' AND send_id=?1 AND review_id=?2 AND operation='review.round'",
                params![send_id, review_id],
                |row| {
                    let result: String = row.get(0)?;
                    Ok(recorded_write(&parse_json(&result)))
                },
            )
            .optional()
        })
    }
}

fn round_send_tx(
    tx: &Transaction<'_>,
    input: &RoundInput,
    replies: &[RoundReplyInput],
    states: &[RoundStateInput],
) -> rusqlite::Result<Result<ReviewWrite, ReviewRefusal>> {
    let send = input.send.as_ref().ok_or(rusqlite::Error::InvalidQuery)?;
    if replies.is_empty() && states.is_empty() {
        return Err(rusqlite::Error::InvalidQuery);
    }
    if let Some(replay) = send_replay(tx, send)? {
        return Ok(replay);
    }
    let Some((agent_id, ask)) = review_owner(tx, &input.review_id)? else {
        return Ok(Err(ReviewRefusal::ReviewNotFound));
    };
    crate::agent_move::review_write(tx, &agent_id, ask.as_deref())?;

    // Targets must already be in this review, not IDs allocated by this send.
    let targets = replies
        .iter()
        .enumerate()
        .map(|(index, reply)| ("replies", index, &reply.note))
        .chain(
            states
                .iter()
                .enumerate()
                .map(|(index, state)| ("states", index, &state.note)),
        );
    for (part, index, note) in targets {
        if !note_exists(tx, &input.review_id, note)? {
            return Ok(Err(ReviewRefusal::RoundNoteNotFound {
                part,
                index,
                note: note.clone(),
            }));
        }
    }

    let mut write = if input.notes.is_empty() {
        ReviewWrite {
            review_id: input.review_id.clone(),
            round: None,
            notes: Vec::new(),
            note: None,
            reply: None,
            replies: Vec::new(),
            states: Vec::new(),
            replayed: false,
            legacy_reply_push: false,
        }
    } else {
        append_round_tx(tx, input)?
    };
    for reply in replies {
        let (reply_id, _) = append_reply_tx(
            tx,
            &RespondInput {
                review_id: input.review_id.clone(),
                note_id: reply.note.clone(),
                author: input.sender.clone(),
                text: reply.text.clone(),
                send: input.send.clone(),
                notify_agent: false,
                now: input.now,
            },
        )?;
        write.replies.push(RoundReplyReceipt {
            note: reply.note.clone(),
            reply: reply_id,
        });
    }
    let mut state_event = None;
    for state in states {
        let (event, reason) = apply_state_tx(
            tx,
            &SetStateInput {
                review_id: input.review_id.clone(),
                note_id: state.note.clone(),
                by: input.sender.clone(),
                state: state.state.clone(),
                reason: state.reason.clone(),
                send: None,
                notify_agent: false,
                now: input.now,
            },
        )?;
        state_event = Some(event);
        write.states.push(RoundStateReceipt {
            note: state.note.clone(),
            state: state.state.clone(),
            reason,
        });
    }

    record_send(tx, send, &write, input.now)?;
    if !input.notify_agent {
        return Ok(Ok(write));
    }
    // Keep the existing round key so review.get can still show its delivery
    // status. Without a round, a generated ID gives the notification its own key.
    let key = if let Some(round) = write.round {
        round_notice_key(&input.review_id, round)
    } else if let Some(reply) = write.replies.first() {
        format!(
            "{REVIEW_FAMILY}:{}:send:reply:{}",
            input.review_id, reply.reply
        )
    } else if let Some(event) = state_event {
        format!("{REVIEW_FAMILY}:{}:send:state:{event}", input.review_id)
    } else {
        return Err(rusqlite::Error::InvalidQuery);
    };
    notify_agent_tx(
        tx,
        &agent_id,
        REVIEW_SEND_TEMPLATE,
        key,
        slots(&[
            ("review", json!(input.review_id)),
            ("sendId", json!(send.send_id)),
        ]),
        input.now,
    )?;
    Ok(Ok(write))
}
