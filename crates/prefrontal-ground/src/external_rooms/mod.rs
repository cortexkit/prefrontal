//! External rooms: a head's Slack, Discord and Teams channels on the room
//! tools, and its external direct messages on the peer tools.
//!
//! Chat Bots (module `wernicke`) owns everything about the platforms. Core
//! keeps no copy of external history: every list, read and post is a live
//! `chat.*` management call, and Chat Bots checks that the room's bot belongs
//! to the calling agent, named by `agent_id` in every request.

pub mod render;
pub mod text;

use crate::peer_presence::BoxFuture;
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use subc_client_rs::{CallError, CallOptions, RetryBackoff, SubcConsumer};
use subc_protocol::{BindIdentity, RouteTarget};

/// Chat Bots' module id.
pub const MODULE_ID: &str = "wernicke";
/// The prefix every external room and message ref starts with.
pub const REF_PREFIX: &str = "ext:";
/// How many messages one read asks for.
pub const READ_LIMIT: u64 = 20;
const CALL_TIMEOUT: Duration = Duration::from_secs(20);

/// Whether `value` is an external room or message ref: Chat Bots' `ext:`
/// prefix and an opaque, printable ASCII token.
pub fn is_ref(value: &str) -> bool {
    value.len() > REF_PREFIX.len()
        && value.len() <= 512
        && value.starts_with(REF_PREFIX)
        && value.bytes().all(|byte| (0x21..=0x7e).contains(&byte))
}

/// Whether `message` is a message ref in `room`: refs are
/// `<room ref>.<platform message id>`.
pub fn is_message_in(message: &str, room: &str) -> bool {
    is_ref(message)
        && message
            .strip_prefix(room)
            .and_then(|rest| rest.strip_prefix('.'))
            .is_some_and(|id| !id.is_empty())
}

/// One line of text from outside the fleet, made safe to quote inside a
/// rendered value the way wake digests quote user and vendor text: `<` is
/// replaced, quotes become apostrophes, newlines become spaces, and the
/// closing quote mark can't end the quotation early.
pub fn sanitize_line(text: &str) -> String {
    prefrontal_core::wakes::render::sanitize_wake_value(text).replace('»', "›")
}

/// Multi-line text from outside the fleet: each line sanitized, later lines
/// indented so none can pose as a line of the surrounding text.
pub fn sanitize_text(text: &str) -> String {
    text.replace("\r\n", "\n")
        .replace('\r', "\n")
        .split('\n')
        .map(sanitize_line)
        .collect::<Vec<_>>()
        .join("\n  ")
}

/// Rendered text that quotes outside data: inbox envelope tags and
/// verification frames inside it can't pose as real ones.
pub fn neutralize(text: &str) -> String {
    prefrontal_core::attestation::neutralize_verification_tags(
        &cortexkit_role_agent_inbox::neutralize(text),
    )
}

/// Why a `chat.*` call produced no reply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CallFailure {
    /// Chat Bots refused the operation with this code and message.
    Refused { code: String, message: String },
    /// Chat Bots couldn't be reached, or answered unreadably. A post may
    /// have gone out.
    Unreachable(String),
}

/// The `chat.*` management calls core makes to Chat Bots. Production uses
/// [`SubcChatRooms`]; tests replay recorded replies.
pub trait ChatRooms: Send + Sync {
    /// Send one flat request (`kind` plus its members) and return the reply.
    fn call(&self, request: Value) -> BoxFuture<'_, Result<Value, CallFailure>>;
}

pub fn rooms_request(agent_id: &str) -> Value {
    json!({"kind": "chat.rooms", "agent_id": agent_id})
}

pub fn read_request(agent_id: &str, room: &str, before: Option<&str>) -> Value {
    let mut request =
        json!({"kind": "chat.room.read", "agent_id": agent_id, "room": room, "limit": READ_LIMIT});
    if let Some(before) = before {
        request["before"] = json!(before);
    }
    request
}

pub fn post_request(
    agent_id: &str,
    room: &str,
    text: &str,
    reply_to: Option<&str>,
    call_key: &str,
) -> Value {
    let mut request = json!({
        "kind": "chat.room.post", "agent_id": agent_id, "room": room,
        "text": text, "call_key": call_key,
    });
    if let Some(reply_to) = reply_to {
        request["reply_to"] = json!(reply_to);
    }
    request
}

/// Chat Bots' management surface, reached on prefrontal's own unscoped
/// route: Chat Bots admits `chat.*` only from the daemon-verified
/// `reserved:prefrontal` principal.
pub struct SubcChatRooms {
    connection_file: PathBuf,
}

impl SubcChatRooms {
    pub fn new(connection_file: &Path) -> Self {
        Self {
            connection_file: connection_file.to_path_buf(),
        }
    }

    async fn send(&self, request: Value) -> Result<Value, CallFailure> {
        let unreachable =
            |error: &dyn std::fmt::Display| CallFailure::Unreachable(error.to_string());
        let refusal = |error: CallError| match error {
            CallError::Module(body) => CallFailure::Refused {
                code: body.code,
                message: body.message,
            },
            other => unreachable(&other),
        };
        let consumer = SubcConsumer::connect(&self.connection_file, Default::default())
            .await
            .map_err(|error| unreachable(&error))?;
        let options = CallOptions {
            timeout: CALL_TIMEOUT,
            route_retry: RetryBackoff {
                max_attempts: 1,
                ..Default::default()
            },
            ..Default::default()
        };
        let route = crate::route_open::open_route(
            &consumer,
            RouteTarget::ManagementSurface {
                module_id: MODULE_ID.into(),
            },
            BindIdentity::new(prefrontal_core::MODULE_ID, "external-rooms"),
            options.clone(),
        )
        .await
        .map_err(refusal)?;
        let body = serde_json::to_vec(&request).expect("a JSON request serializes");
        let reply = consumer
            .request(&route, body, options)
            .await
            .map_err(refusal)?;
        decode_reply(&request, &reply)
    }
}

/// Chat Bots returns the operation body directly. A post needs a receipt for
/// this room before it can be recorded as a successful outgoing message.
pub fn decode_reply(request: &Value, bytes: &[u8]) -> Result<Value, CallFailure> {
    let reply: Value = serde_json::from_slice(bytes)
        .map_err(|error| CallFailure::Unreachable(error.to_string()))?;
    match reply.get("error") {
        Some(error) => Err(CallFailure::Refused {
            code: error["code"].as_str().unwrap_or("refused").to_owned(),
            message: error["message"].as_str().unwrap_or_default().to_owned(),
        }),
        None if request["kind"] == "chat.room.post" && reply["retry_at_ms"].is_i64() => {
            // The platform's limit was reached before anything was posted.
            Err(CallFailure::Refused {
                code: "rate_limited".into(),
                message: text::post_retry_at(&render::iso(
                    reply["retry_at_ms"].as_i64().unwrap_or_default(),
                )),
            })
        }
        None => {
            let valid = match request["kind"].as_str() {
                Some("chat.room.post") => request["room"]
                    .as_str()
                    .zip(reply["message"].as_str())
                    .is_some_and(|(room, message)| is_message_in(message, room)),
                Some("chat.rooms") => {
                    reply["rooms"].is_array()
                        || reply["incomplete"].is_array()
                        || reply["retry_at_ms"].is_i64()
                }
                Some("chat.room.read") => render::read(&reply).is_some(),
                Some("chat.room.members") => reply["members"].is_array(),
                _ => false,
            };
            if valid {
                Ok(reply)
            } else {
                Err(CallFailure::Unreachable(
                    "Chat Bots returned an unexpected reply".into(),
                ))
            }
        }
    }
}

#[cfg(test)]
mod reply_tests {
    use super::*;

    #[test]
    fn chat_bots_direct_replies_match_the_recorded_operations() {
        let recorded: Value = serde_json::from_slice(include_bytes!(
            "../../../../test-vectors/wernicke-external-rooms-v1/operations.json"
        ))
        .unwrap();
        let mut posts = 0;
        let mut refusals = 0;
        for sample in recorded["samples"].as_array().unwrap() {
            let response = &sample["reply"];
            let decoded = decode_reply(&sample["request"], &serde_json::to_vec(response).unwrap());
            if let Some(error) = response.get("error") {
                assert_eq!(
                    decoded,
                    Err(CallFailure::Refused {
                        code: error["code"].as_str().unwrap().into(),
                        message: error["message"].as_str().unwrap().into(),
                    })
                );
                refusals += 1;
            } else {
                assert_eq!(decoded.as_ref(), Ok(response), "{}", sample["name"]);
                if sample["request"]["kind"] == "chat.room.post" {
                    posts += 1;
                }
            }
        }
        assert_eq!((posts, refusals), (4, 2));
    }

    /// Chat Bots without accounts names every author and member, and nothing else about them.
    #[test]
    fn replies_without_accounts_name_their_people() {
        let recorded: Value = serde_json::from_slice(include_bytes!(
            "../../../../test-vectors/wernicke-chat-sender-role-v1/operations.json"
        ))
        .unwrap();
        let mut authors = 0;
        for sample in recorded["samples"].as_array().unwrap() {
            let response = &sample["reply"];
            let decoded = decode_reply(&sample["request"], &serde_json::to_vec(response).unwrap());
            if response.get("error").is_some() {
                assert!(matches!(decoded, Err(CallFailure::Refused { .. })));
                continue;
            }
            assert_eq!(decoded.as_ref(), Ok(response), "{}", sample["name"]);
            let Some(messages) = response["messages"].as_array() else {
                continue;
            };
            let shown = render::room_read("ext:wernicke:one", &decoded);
            for message in messages {
                let author = &message["author"];
                assert!(author.get("account").is_none() && author.get("ref").is_none());
                if let Some(name) = author["name"].as_str() {
                    assert!(shown.contains(name), "{shown}");
                    authors += 1;
                }
            }
        }
        assert!(authors > 0);
    }

    #[test]
    fn a_post_that_must_wait_says_when_and_that_nothing_went_out() {
        let request = post_request("agent", "ext:wernicke:one", "test", None, "call-1");
        let failure =
            decode_reply(&request, br#"{"retry_at_ms":1797000030000}"#).expect_err("not posted");
        assert_eq!(
            render::failure(&failure),
            format!(
                "The platform is rate limiting posts, so nothing was posted. Post again after {}.",
                render::iso(1_797_000_030_000)
            )
        );
    }

    #[test]
    fn no_post_success_without_a_receipt_in_the_requested_room() {
        let request = post_request("agent", "ext:wernicke:one", "test", None, "call-1");
        for bytes in [
            b"{".as_slice(),
            b"{}",
            br#"{"result":{"message":"ext:wernicke:one.14"}}"#,
            br#"{"message":"ext:wernicke:other.14"}"#,
            br#"{"message":"ext:wernicke:one."}"#,
        ] {
            assert!(matches!(
                decode_reply(&request, bytes),
                Err(CallFailure::Unreachable(_))
            ));
        }
    }
}

impl ChatRooms for SubcChatRooms {
    fn call(&self, request: Value) -> BoxFuture<'_, Result<Value, CallFailure>> {
        Box::pin(self.send(request))
    }
}

type Overrides = Mutex<Vec<(PathBuf, Arc<dyn ChatRooms>)>>;

fn overrides() -> &'static Overrides {
    static OVERRIDES: OnceLock<Overrides> = OnceLock::new();
    OVERRIDES.get_or_init(Default::default)
}

/// The Chat Bots client for the core whose daemon connection file is
/// `connection_file`.
pub fn client(connection_file: &Path) -> Arc<dyn ChatRooms> {
    let overrides = overrides().lock().expect("chat rooms overrides poisoned");
    match overrides.iter().find(|(path, _)| path == connection_file) {
        Some((_, client)) => Arc::clone(client),
        None => Arc::new(SubcChatRooms::new(connection_file)),
    }
}

/// Composition seam for tests: calls from the core on `connection_file` go
/// to `client` instead of the daemon.
#[doc(hidden)]
pub fn use_client_for_tests(connection_file: &Path, client: Arc<dyn ChatRooms>) {
    let mut overrides = overrides().lock().expect("chat rooms overrides poisoned");
    overrides.retain(|(path, _)| path != connection_file);
    overrides.push((connection_file.to_path_buf(), client));
}
