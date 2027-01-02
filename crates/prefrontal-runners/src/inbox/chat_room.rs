//! `chat.deliver` with external room refs: a mention in a channel wakes the
//! head in that external room; a direct message becomes a peer message from
//! an external sender. Requests without the refs keep the original
//! `chat_message` path in `chat.rs`.

use super::chat::invalid;
use crate::external_rooms::{self, text};
use prefrontal_core_store::inbox::{
    chat::{RoomRef, Source},
    chat_direct::DirectMessage,
};
use serde_json::{Map, Value};
use subc_protocol::ErrorBody;

/// The optional `room: {ref, kind}` and `message` members. They come
/// together or not at all; both refs are Chat Bots' `ext:` refs, and a
/// message ref starts with its room ref.
pub(super) fn refs(
    root: &Map<String, Value>,
) -> Result<(Option<RoomRef>, Option<String>), ErrorBody> {
    let present = |key: &str| root.get(key).filter(|value| !value.is_null());
    let (room, message) = match (present("room"), present("message")) {
        (None, None) => return Ok((None, None)),
        (Some(room), Some(message)) => (room, message),
        (None, Some(_)) => return Err(invalid("room")),
        (Some(_), None) => return Err(invalid("message")),
    };
    let fields = room.as_object().ok_or_else(|| invalid("room"))?;
    if let Some(key) = fields
        .keys()
        .find(|key| !matches!(key.as_str(), "ref" | "kind"))
    {
        return Err(invalid(&format!("room.{key}")));
    }
    let reference = room["ref"]
        .as_str()
        .filter(|reference| external_rooms::is_ref(reference))
        .ok_or_else(|| invalid("room.ref"))?;
    let kind = room["kind"]
        .as_str()
        .filter(|kind| matches!(*kind, "channel" | "direct"))
        .ok_or_else(|| invalid("room.kind"))?;
    let message = message
        .as_str()
        .filter(|message| external_rooms::is_message_in(message, reference))
        .ok_or_else(|| invalid("message"))?;
    Ok((
        Some(RoomRef {
            reference: reference.to_owned(),
            kind: kind.to_owned(),
        }),
        Some(message.to_owned()),
    ))
}

fn room(source: &Source) -> (&str, &str) {
    let room = source
        .room
        .as_ref()
        .expect("an external delivery has a room");
    let message = source
        .message
        .as_deref()
        .expect("an external delivery has a message");
    (room.reference.as_str(), message)
}

/// How the sender is named to the head: the name or handle Chat Bots gave,
/// otherwise the linked account.
fn sender(source: &Source) -> String {
    source
        .sender
        .name
        .as_deref()
        .or(source.sender.handle.as_deref())
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(external_rooms::sanitize_line)
        .unwrap_or_else(|| {
            text::linked_account(&external_rooms::sanitize_line(&source.sender.account_id))
        })
}

/// A passage that the sender quoted or forwarded, by whom if Chat Bots knows it.
pub(super) struct Quoted {
    pub text: String,
    pub from: Option<String>,
}

/// The sender's own words, and what they quoted beside them.
pub(super) struct Body<'a> {
    pub text: &'a str,
    pub quoted: Vec<Quoted>,
}

impl Body<'_> {
    /// Every quoted passage, each marked as somebody else's.
    fn quoted(&self) -> String {
        self.quoted
            .iter()
            .map(|quoted| {
                text::quoted(
                    quoted
                        .from
                        .as_deref()
                        .map(external_rooms::sanitize_line)
                        .filter(|from| !from.is_empty())
                        .as_deref(),
                    &external_rooms::sanitize_text(&quoted.text),
                )
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// `text` with the quoted passages after it.
    fn after(&self, text: String) -> String {
        if self.quoted.is_empty() {
            return text;
        }
        format!("{text} {}", self.quoted()).trim_start().to_owned()
    }
}

/// The peer message row for a direct message.
pub(super) fn direct_message<'a>(source: &'a Source, body: &Body<'_>) -> DirectMessage<'a> {
    let (room_ref, message_ref) = room(source);
    let named = if source.from_owner() {
        text::owner_sender
    } else {
        text::external_sender
    };
    DirectMessage {
        room_ref,
        message_ref,
        author: named(&sender(source), &source.platform),
        body: body.after(external_rooms::sanitize_text(body.text.trim())),
    }
}

pub(super) fn render_channel(source: &Source, body: &Body<'_>) -> String {
    let (room_ref, message_ref) = room(source);
    let (who, words) = (
        sender(source),
        external_rooms::sanitize_text(body.text.trim()),
    );
    super::render::neutralize(&if source.from_owner() {
        text::owner_channel_wake(
            &who,
            &source.platform,
            room_ref,
            message_ref,
            &words,
            &body.quoted(),
        )
    } else {
        body.after(text::channel_wake(
            &who,
            &source.platform,
            room_ref,
            message_ref,
            &words,
        ))
    })
}

pub(super) fn render_direct(source: &Source, body: &Body<'_>, pmid: &str) -> String {
    let (room_ref, message_ref) = room(source);
    let (who, words) = (
        sender(source),
        external_rooms::sanitize_text(body.text.trim()),
    );
    super::render::neutralize(&if source.from_owner() {
        text::owner_direct_wake(&who, &source.platform, pmid, &words, &body.quoted())
    } else {
        body.after(text::direct_wake(
            &who,
            &source.platform,
            room_ref,
            message_ref,
            pmid,
            &words,
        ))
    })
}
