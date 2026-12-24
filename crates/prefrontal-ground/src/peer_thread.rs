//! The operator apps' bidirectional read of retained, identified peer messages.

use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use prefrontal_core_store::{
    peer_thread::{PeerThreadAround, PeerThreadMessage},
    AlfonsoCoreStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::op_error::ManagerOpError;

pub const OP: &str = "peer.thread";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    agent_a: String,
    agent_b: String,
    before: Option<String>,
    after: Option<String>,
    around: Option<String>,
    limit: Option<usize>,
}

#[derive(Serialize, Deserialize)]
struct Cursor(u8, String, String, i64, String, #[serde(default)] Direction);

// Tokens issued before the direction field was added could only page backward.
#[derive(Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Direction {
    #[default]
    Before,
    After,
}

pub fn build(store: &AlfonsoCoreStore, params: Value) -> Result<Value, ManagerOpError> {
    let request: Request = serde_json::from_value(params).map_err(|_| {
        ManagerOpError::invalid(
            "peer.thread takes agent_a and agent_b (agent ids), optionally one of around (a peer message id), before (the next token) or after (the newer token), and optionally limit (1 to 200, default 50); no other fields",
        )
    })?;
    if request.agent_a.trim().is_empty() || request.agent_b.trim().is_empty() {
        return Err(ManagerOpError::invalid(
            "peer.thread needs both agent_a and agent_b as agent ids; one of them is empty",
        ));
    }
    let limit = request.limit.unwrap_or(50);
    if !(1..=200).contains(&limit) {
        return Err(ManagerOpError::invalid(
            "peer.thread limit must be between 1 and 200; leave it out for 50",
        ));
    }
    if [
        request.around.as_ref(),
        request.before.as_ref(),
        request.after.as_ref(),
    ]
    .into_iter()
    .flatten()
    .count()
        > 1
    {
        return Err(ManagerOpError::invalid(
            "peer.thread takes at most one of around (a message id, to open at that message), before (a next token, to page older) or after (a newer token, to page newer)",
        ));
    }
    let (a, b) = if request.agent_a <= request.agent_b {
        (&request.agent_a, &request.agent_b)
    } else {
        (&request.agent_b, &request.agent_a)
    };
    let (messages, has_older, has_newer) = if let Some(id) = request.around.as_deref() {
        match store
            .peer_thread_around(a, b, id, limit)
            .map_err(ManagerOpError::store)?
        {
            PeerThreadAround::Messages {
                at_and_older,
                newer,
            } => center_page(at_and_older, newer, limit),
            PeerThreadAround::NotFound => {
                return Err(ManagerOpError {
                    code: "not_found",
                    message: "peer.thread around names no message in this thread; leave around out to open at the newest message".into(),
                });
            }
            PeerThreadAround::OutsidePair => {
                return Err(ManagerOpError::invalid(
                    "peer.thread around must name a message between agent_a and agent_b",
                ));
            }
        }
    } else if let Some(token) = request.after.as_deref() {
        let cursor = decode_cursor(token, a, b, Direction::After)?;
        let mut messages = store
            .peer_thread_after(a, b, (cursor.3, &cursor.4), limit + 1)
            .map_err(ManagerOpError::store)?;
        let has_newer = messages.len() > limit;
        messages.truncate(limit);
        messages.reverse();
        (messages, false, has_newer)
    } else {
        let cursor = request
            .before
            .as_deref()
            .map(|token| decode_cursor(token, a, b, Direction::Before))
            .transpose()?;
        let mut messages = store
            .peer_thread(
                a,
                b,
                cursor.as_ref().map(|c| (c.3, c.4.as_str())),
                limit + 1,
            )
            .map_err(ManagerOpError::store)?;
        let has_older = messages.len() > limit;
        messages.truncate(limit);
        (messages, has_older, false)
    };
    let mut reply = json!({"messages": messages});
    if has_older {
        reply["next"] = json!(encode_cursor(
            a,
            b,
            messages.last().unwrap(),
            Direction::Before
        ));
    }
    if has_newer {
        reply["newer"] = json!(encode_cursor(
            a,
            b,
            messages.first().unwrap(),
            Direction::After
        ));
    }
    Ok(reply)
}

fn center_page(
    at_and_older: Vec<PeerThreadMessage>,
    mut newer: Vec<PeerThreadMessage>,
    limit: usize,
) -> (Vec<PeerThreadMessage>, bool, bool) {
    let older_available = at_and_older.len() - 1;
    // Reserve one slot for the anchor. Give any odd slot to the older side,
    // then let either side use slots the other side could not fill.
    let older_count = (limit / 2).min(older_available);
    let newer_count = (limit - 1 - older_count).min(newer.len());
    let older_count = (limit - 1 - newer_count).min(older_available);
    let has_older = older_available > older_count;
    let has_newer = newer.len() > newer_count;
    newer.truncate(newer_count);
    newer.reverse();
    newer.extend(at_and_older.into_iter().take(older_count + 1));
    (newer, has_older, has_newer)
}

fn decode_cursor(
    token: &str,
    a: &str,
    b: &str,
    direction: Direction,
) -> Result<Cursor, ManagerOpError> {
    let cursor: Cursor = (token.len() <= 4096)
        .then(|| URL_SAFE_NO_PAD.decode(token).ok())
        .flatten()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .ok_or_else(|| ManagerOpError::invalid(match direction {
            Direction::Before => "peer.thread before is not a token this read issued; pass the next value from the previous page unchanged, or leave before out to start from the newest message",
            Direction::After => "peer.thread after is not a token this read issued; pass the newer value from a previous page unchanged",
        }))?;
    if cursor.0 != 1 || cursor.1 != a || cursor.2 != b {
        return Err(ManagerOpError::invalid(match direction {
            Direction::Before => "peer.thread before belongs to a different pair of agents; continue a thread only with the same two agent ids (in either order), or leave before out",
            Direction::After => "peer.thread after belongs to a different pair of agents; continue a thread only with the same two agent ids (in either order)",
        }));
    }
    if cursor.5 != direction {
        return Err(ManagerOpError::invalid(
            "peer.thread tokens keep their direction: pass next as before and newer as after, never the other way round",
        ));
    }
    Ok(cursor)
}

fn encode_cursor(a: &str, b: &str, message: &PeerThreadMessage, direction: Direction) -> String {
    URL_SAFE_NO_PAD.encode(
        serde_json::to_vec(&Cursor(
            1,
            a.to_owned(),
            b.to_owned(),
            message.sent_at,
            message.id.clone(),
            direction,
        ))
        .unwrap(),
    )
}
