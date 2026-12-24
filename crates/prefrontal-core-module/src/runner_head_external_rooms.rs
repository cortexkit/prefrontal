//! External rooms on the head tools: `room list`, `room post` and
//! `room_wait` on an `ext:` room, and replies to and conversation reads of
//! external direct messages through `peer_send` and `peer_inbox`.
//!
//! Every call goes live to Chat Bots (see `prefrontal_base::external_rooms`)
//! as the calling head's agent; Chat Bots checks the room's bot is that
//! agent's. Core keeps only the direct messages it was handed and the head's
//! replies to them, for platforms without a history API.

use super::*;
use crate::codemode_head_runtime::ProgramReply;
use prefrontal_base::external_rooms::{self as external, render, text, CallFailure};
use sha2::{Digest, Sha256};
use subc_protocol::ErrorBody;

fn caller_agent(route: &RouteContext) -> Option<&str> {
    route
        .scope
        .as_ref()
        .and_then(|scope| scope.attributes.agent_id.as_deref())
        .filter(|agent| !agent.is_empty())
}

fn require_agent(route: &RouteContext) -> Result<&str, ErrorBody> {
    caller_agent(route).ok_or_else(|| ErrorBody::new("agent_required", text::agent_required()))
}

fn invalid(message: String) -> ErrorBody {
    ErrorBody::new("invalid_arguments", message)
}

fn refusal(failure: &CallFailure) -> ErrorBody {
    let code = match failure {
        CallFailure::Refused { code, .. } => code.clone(),
        CallFailure::Unreachable(_) => "chat_bots_unreachable".into(),
    };
    ErrorBody::new(code, render::failure(failure))
}

/// The idempotency key Chat Bots dedupes a post on: derived from the host's
/// call key, which is the same on every retry of one tool call, and hashed so
/// its length is bounded.
fn call_key(key: &str) -> String {
    format!("call:{:x}", Sha256::digest(key.as_bytes()))
}

async fn call(state: &CoreState, request: Value) -> Result<Value, CallFailure> {
    external::client(state.manager.connection_file())
        .call(request)
        .await
}

fn nonblank<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
}

/// The external room a room call names, if it names one.
pub(crate) fn external_room(args: &Value) -> Option<&str> {
    nonblank(args, "room_id").filter(|room| room.starts_with(external::REF_PREFIX))
}

/// Whether Chat Bots can be installed: `false` only when the daemon's catalog
/// was read and holds no Chat Bots module. An unreadable catalog can't rule
/// it out.
async fn chat_bots_may_be_installed(state: &CoreState) -> bool {
    state
        .manager
        .daemon_catalog_modules()
        .await
        .map_or(true, |entries| {
            entries
                .iter()
                .any(|entry| entry["module_id"] == external::MODULE_ID)
        })
}

type ListedKey = (std::path::PathBuf, String);

/// The agents (per core, by connection file) whose last `chat.rooms` answer
/// in this process listed rooms or a bot whose rooms couldn't be read. Only
/// such an agent is known to have a bot, so only its failed list is worth a
/// line in `room list`.
fn listed_agents() -> &'static std::sync::Mutex<std::collections::HashSet<ListedKey>> {
    static LISTED: std::sync::OnceLock<std::sync::Mutex<std::collections::HashSet<ListedKey>>> =
        std::sync::OnceLock::new();
    prefrontal_core::held_memory::once("external_rooms.listed_agents", &LISTED)
}

/// `Some(true)` when the answer lists rooms or an unlistable bot,
/// `Some(false)` when it lists nothing (no bot, or a bot in no rooms), and
/// `None` when it is a rate limit or unreadable.
fn lists_a_bot(reply: &Value) -> Option<bool> {
    let nonempty = |key: &str| reply[key].as_array().is_some_and(|items| !items.is_empty());
    if nonempty("rooms") || nonempty("incomplete") {
        Some(true)
    } else if reply["rooms"].is_array() {
        Some(false)
    } else {
        None
    }
}

/// `room list`: the fleet rooms as rendered, then the caller's external
/// rooms from Chat Bots. A failed external read doesn't hide fleet rooms,
/// and it adds a line only for an agent whose last answer listed a bot: a
/// fleet without Chat Bots, or an agent with no bot, sees no external
/// section at all.
pub(crate) async fn with_external_rooms(
    state: &CoreState,
    route: &RouteContext,
    fleet: ProgramReply,
) -> ProgramReply {
    let Some(agent) = caller_agent(route) else {
        return fleet;
    };
    if !chat_bots_may_be_installed(state).await {
        return fleet;
    }
    let reply = call(state, external::rooms_request(agent)).await;
    let key = (
        state.manager.connection_file().to_path_buf(),
        agent.to_owned(),
    );
    let listed = reply.as_ref().ok().and_then(lists_a_bot);
    let had_bot = {
        let mut agents = listed_agents().lock().expect("listed agents poisoned");
        match listed {
            Some(true) => {
                agents.insert(key.clone());
            }
            Some(false) => {
                agents.remove(&key);
            }
            None => {}
        }
        agents.contains(&key)
    };
    let rate_limited = reply
        .as_ref()
        .is_ok_and(|reply| reply.get("retry_at_ms").is_some());
    if listed.is_none() && !rate_limited && !had_bot {
        return fleet;
    }
    match render::rooms_section(&reply) {
        Some(section) => ProgramReply::text(format!("{}\n\n{section}", fleet.text)),
        None => fleet,
    }
}

/// `room <action>` on an external room: only `post` applies.
pub(crate) async fn room_action(
    state: &CoreState,
    route: &RouteContext,
    room: &str,
    args: &Value,
    key: &str,
) -> Result<ProgramReply, ErrorBody> {
    let action = args["action"].as_str().unwrap_or_default();
    if action != "post" {
        return Err(invalid(text::action_refused(&external::sanitize_line(
            action,
        ))));
    }
    let agent = require_agent(route)?;
    if let Some(parameter) = args.as_object().and_then(|fields| {
        fields
            .keys()
            .find(|key| !matches!(key.as_str(), "action" | "room_id" | "text" | "reply_to"))
    }) {
        return Err(invalid(text::parameter_refused(parameter)));
    }
    let Some(body) = args["text"].as_str().filter(|body| !body.trim().is_empty()) else {
        return Err(invalid(text::text_required()));
    };
    let reply_to = nonblank(args, "reply_to");
    if reply_to.is_some_and(|reply_to| !external::is_message_in(reply_to, room)) {
        return Err(invalid(text::not_a_message_ref(
            "reply_to",
            &external::sanitize_line(room),
        )));
    }
    let request = external::post_request(agent, room, body, reply_to, &call_key(key));
    match call(state, request).await {
        Ok(reply) => Ok(ProgramReply::text(render::post(room, &Ok(reply)))),
        Err(failure) => Err(refusal(&failure)),
    }
}

/// `room_wait` with a `before` cursor or on an external room. An external
/// room is read at once and never parks; `None` leaves a fleet wait alone.
pub(crate) async fn room_wait(
    state: &CoreState,
    route: &RouteContext,
    args: &Value,
    tool: &str,
) -> Option<Result<ProgramReply, ErrorBody>> {
    let room = external_room(args).filter(|_| tool == "room");
    let before = nonblank(args, "before");
    let Some(room) = room else {
        return before.map(|_| Err(invalid(text::before_needs_external_room())));
    };
    Some(read(state, route, room, before, args).await)
}

async fn read(
    state: &CoreState,
    route: &RouteContext,
    room: &str,
    before: Option<&str>,
    args: &Value,
) -> Result<ProgramReply, ErrorBody> {
    let agent = require_agent(route)?;
    if let Some(parameter) = ["since_seq", "offset", "ack_through"]
        .into_iter()
        .find(|key| args.get(*key).is_some())
    {
        return Err(invalid(text::parameter_refused(parameter)));
    }
    if before.is_some_and(|before| !external::is_message_in(before, room)) {
        return Err(invalid(text::not_a_message_ref(
            "before",
            &external::sanitize_line(room),
        )));
    }
    match call(state, external::read_request(agent, room, before)).await {
        Ok(reply) => Ok(ProgramReply::text(render::room_read(room, &Ok(reply)))),
        Err(failure) => Err(refusal(&failure)),
    }
}

/// `peer_send(reply_to_pmid=…)` naming an external direct message: post the
/// reply in that conversation through Chat Bots, threaded on the message,
/// and record it so a conversation read can show it. `None` leaves every
/// other pmid to the peer path.
pub(crate) async fn dm_reply(
    state: &CoreState,
    route: &RouteContext,
    args: &Value,
    key: &str,
    now: i64,
) -> Option<Result<ProgramReply, ErrorBody>> {
    let pmid = nonblank(args, "reply_to_pmid")?;
    let incoming = match state.store.external_direct_message(pmid) {
        Ok(incoming) => incoming?,
        Err(error) => return Some(Err(ErrorBody::new("store_error", error.to_string()))),
    };
    Some(dm_reply_to(state, route, args, key, now, &incoming).await)
}

async fn dm_reply_to(
    state: &CoreState,
    route: &RouteContext,
    args: &Value,
    key: &str,
    now: i64,
    incoming: &prefrontal_core_store::inbox::chat_direct::ExternalChatEntry,
) -> Result<ProgramReply, ErrorBody> {
    let agent = require_agent(route)?;
    if incoming.agent_id != agent {
        return Err(ErrorBody::new(
            "inbox_missing",
            text::dm_not_yours(&incoming.entry_id),
        ));
    }
    if let Some(field) = ["agent", "agent_id", "session_id", "external", "attest"]
        .into_iter()
        .find(|field| args.get(*field).is_some_and(|value| !value.is_null()))
    {
        return Err(invalid(text::dm_reply_address_refused(field)));
    }
    let body = args["message"].as_str().unwrap_or_default();
    let call_key = call_key(key);
    let request = external::post_request(
        agent,
        &incoming.room_ref,
        body,
        incoming.message_ref.as_deref(),
        &call_key,
    );
    let reply = call(state, request)
        .await
        .map_err(|failure| refusal(&failure))?;
    let message = reply["message"].as_str();
    state
        .store
        .record_external_reply(incoming, &call_key, message, body, now)
        .map_err(|error| ErrorBody::new("store_error", error.to_string()))?;
    Ok(ProgramReply::text(external::neutralize(&text::dm_replied(
        &incoming.entry_id,
        &external::sanitize_line(&incoming.room_ref),
        &external::sanitize_line(message.unwrap_or_default()),
    ))))
}

fn page(args: &Value) -> (i64, i64) {
    let limit = args["limit"]
        .as_f64()
        .unwrap_or(20.0)
        .floor()
        .clamp(1.0, 100.0) as i64;
    let offset = args["offset"].as_f64().unwrap_or(0.0).floor().max(0.0) as i64;
    (limit, offset)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConversationMode {
    Direct,
    Program,
}

fn conversation_reply(text: String, next: Option<Value>, page: Option<Value>) -> ProgramReply {
    let mut structured = page;
    if let Some(next) = next {
        structured.get_or_insert_with(|| json!({}))["next"] = next;
    }
    match structured {
        Some(page) => ProgramReply::structured(text, page),
        None => ProgramReply::text(text),
    }
}

fn conversation_fits(mode: ConversationMode, reply: &ProgramReply) -> bool {
    use prefrontal_base::tool_result_pages as pages;
    let result = pages::result(reply.text.clone(), None, reply.structured.clone());
    pages::fits_result(&result, pages::MAX_MODEL_VISIBLE_BYTES)
        // A program also receives the structured rows. Bound the encoded
        // reply, not just the text that the result renderer counts.
        && (mode == ConversationMode::Direct
            || serde_json::to_vec(&result)
                .is_ok_and(|bytes| bytes.len() <= pages::MAX_MODEL_VISIBLE_BYTES))
}

fn bounded_conversation(
    mode: ConversationMode,
    count: usize,
    render: impl Fn(usize, Option<&str>) -> ProgramReply,
    body: impl Fn() -> String,
) -> Result<ProgramReply, ErrorBody> {
    let fits = |reply: &ProgramReply| conversation_fits(mode, reply);
    let full = render(count, None);
    if fits(&full) {
        return Ok(full);
    }
    let mut low = 0;
    let mut high = count;
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if fits(&render(mid, None)) {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    if low > 0 {
        return Ok(render(low, None));
    }
    if count > 0 {
        // A single message can exceed either the byte or line budget. Keep
        // its envelope and cut only its body at a UTF-8 boundary.
        let body = body();
        let boundaries: Vec<_> = body
            .char_indices()
            .map(|(i, _)| i)
            .chain([body.len()])
            .collect();
        let mut low = 0;
        let mut high = boundaries.len() - 1;
        while low < high {
            let mid = low + (high - low).div_ceil(2);
            let cut = format!("{}… [cut]", &body[..boundaries[mid]]);
            if fits(&render(1, Some(&cut))) {
                low = mid;
            } else {
                high = mid - 1;
            }
        }
        let cut = format!("{}… [cut]", &body[..boundaries[low]]);
        let reply = render(1, Some(&cut));
        if fits(&reply) {
            return Ok(reply);
        }
    }
    Err(ErrorBody::new(
        "result_too_large",
        "The result is too large to return, and this call can't be paged. Narrow the request.",
    ))
}

fn held_conversation(
    mode: ConversationMode,
    heading: String,
    lines: &[render::HeldLine<'_>],
    offset: i64,
    total: i64,
    args: &Value,
    next_target: &str,
) -> Result<ProgramReply, ErrorBody> {
    bounded_conversation(
        mode,
        lines.len(),
        |count, cut| {
            let shown = offset + count as i64;
            // The store returns each page oldest first, but offsets count
            // backward from the newest message. Retain the newest suffix.
            let mut selected: Vec<_> = lines[lines.len() - count..]
                .iter()
                .map(|line| render::HeldLine {
                    id: line.id,
                    sent_at_ms: line.sent_at_ms,
                    from: line.from,
                    text: line.text,
                })
                .collect();
            if let Some(cut) = cut {
                selected[0].text = cut;
            }
            let next_call = (shown < total).then(|| {
                format!("peer_inbox(action=\"conversation\", {next_target}, offset={shown})")
            });
            let next = next_call.as_ref().map(|_| {
                let mut next = args.clone();
                next["offset"] = json!(shown);
                next
            });
            conversation_reply(
                render::conversation_held(heading.clone(), &selected, offset, total, next_call),
                next,
                (mode == ConversationMode::Program).then(|| {
                    json!({
                        "messages": render::conversation_held_rows(&selected),
                        "offset": offset,
                        "total": total,
                    })
                }),
            )
        },
        || {
            lines
                .last()
                .map_or_else(String::new, |line| line.text.to_owned())
        },
    )
}

/// `peer_inbox(action="conversation")`: both sides of one conversation, in
/// order. `pmid` names any message in it, or `agent` / `agent_id` names the
/// other agent. An external direct message conversation is read live from
/// Chat Bots; when the platform has no history, it shows what core holds.
pub(crate) async fn conversation(
    state: &CoreState,
    route: &RouteContext,
    args: &Value,
    mode: ConversationMode,
) -> Result<ProgramReply, ErrorBody> {
    let me = require_agent(route)?;
    let store_error =
        |error: &dyn std::fmt::Display| ErrorBody::new("store_error", error.to_string());
    let unknown = |target: &str| {
        ErrorBody::new(
            "conversation_unknown",
            text::conversation_unknown(&external::sanitize_line(target)),
        )
    };
    let (other, label, next_target) = if let Some(pmid) = nonblank(args, "pmid") {
        if let Some(incoming) = state
            .store
            .external_direct_message(pmid)
            .map_err(|error| store_error(&error))?
            .filter(|incoming| incoming.agent_id == me)
        {
            return external_conversation(state, me, &incoming, args, mode).await;
        }
        let (sender, recipient) = state
            .store
            .peer_message_agents(pmid)
            .map_err(|error| store_error(&error))?
            .ok_or_else(|| unknown(pmid))?;
        let other = if sender == me {
            recipient
        } else if recipient == me {
            sender
        } else {
            return Err(unknown(pmid));
        };
        let label = state
            .store
            .get_agent_row(&other)
            .ok()
            .flatten()
            .map_or_else(|| other.clone(), |row| row.name);
        (other, label, format!("pmid=\"{pmid}\""))
    } else {
        let resolved = match (nonblank(args, "agent_id"), nonblank(args, "agent")) {
            (Some(id), _) => {
                prefrontal_base::agent_registry_ops::resolve_agent_target_id(&state.store, id)
                    .map_err(|_| unknown(id))?
            }
            (None, Some(name)) => prefrontal_base::agent_registry_ops::resolve_agent_target_name(
                &state.store,
                name.to_owned(),
                None,
            )
            .map_err(|_| unknown(name))?,
            (None, None) => {
                return Err(invalid(text::conversation_target_required()));
            }
        };
        let target = format!("agent_id=\"{}\"", resolved.agent_id);
        (resolved.agent_id, resolved.name, target)
    };
    let (limit, offset) = page(args);
    let (messages, total) = state
        .store
        .peer_conversation(me, &other, limit, offset)
        .map_err(|error| store_error(&error))?;
    let lines = messages
        .iter()
        .map(|message| render::HeldLine {
            id: &message.pmid,
            sent_at_ms: message.created_at,
            from: (message.sender_agent_id.as_deref() != Some(me))
                .then_some(message.from_name.as_str()),
            text: &message.body,
        })
        .collect::<Vec<_>>();
    let mut next_args = args.clone();
    if nonblank(args, "pmid").is_none() {
        next_args["agent_id"] = json!(other);
        if let Some(fields) = next_args.as_object_mut() {
            fields.remove("agent");
        }
    }
    held_conversation(
        mode,
        text::conversation_heading_agent(&external::sanitize_line(&label), total),
        &lines,
        offset,
        total,
        &next_args,
        &next_target,
    )
}

async fn external_conversation(
    state: &CoreState,
    me: &str,
    incoming: &prefrontal_core_store::inbox::chat_direct::ExternalChatEntry,
    args: &Value,
    mode: ConversationMode,
) -> Result<ProgramReply, ErrorBody> {
    let room = incoming.room_ref.as_str();
    let pmid = incoming.entry_id.as_str();
    let before = nonblank(args, "before");
    if before.is_some_and(|before| !external::is_message_in(before, room)) {
        return Err(invalid(text::not_a_message_ref(
            "before",
            &external::sanitize_line(room),
        )));
    }
    let reply = call(state, external::read_request(me, room, before))
        .await
        .map_err(|failure| refusal(&failure))?;
    match render::read(&reply) {
        Some(render::Read::Page {
            messages,
            next_before,
        }) => {
            let result = bounded_conversation(
                mode,
                messages.len(),
                |count, cut| {
                    let mut selected = messages[..count].to_vec();
                    if let Some(cut) = cut {
                        selected[0]["text"] = json!(cut);
                    }
                    let cursor = if count < messages.len() && count > 0 {
                        // Chat Bots returns newest first; before is exclusive.
                        messages[count - 1]["message"].as_str()
                    } else {
                        next_before
                    };
                    if count > 0
                        && count < messages.len()
                        && !cursor.is_some_and(|cursor| external::is_message_in(cursor, room))
                    {
                        return ProgramReply::text(" ".repeat(
                            prefrontal_base::tool_result_pages::MAX_MODEL_VISIBLE_BYTES + 1,
                        ));
                    }
                    let next = cursor.map(|cursor| {
                        let mut next = args.clone();
                        next["before"] = json!(cursor);
                        next
                    });
                    conversation_reply(
                        render::conversation_live(room, &selected, cursor, |cursor| {
                            format!("peer_inbox(action=\"conversation\", pmid=\"{pmid}\", before=\"{cursor}\")")
                        }),
                        next,
                        (mode == ConversationMode::Program).then(
                            || json!({"messages": render::conversation_live_rows(&selected)}),
                        ),
                    )
                },
                || {
                    messages
                        .first()
                        .and_then(|message| message["text"].as_str())
                        .unwrap_or_default()
                        .to_owned()
                },
            )?;
            Ok(result)
        }
        Some(render::Read::HistoryUnavailable) => {
            let (limit, offset) = page(args);
            let (entries, total) = state
                .store
                .external_conversation(me, room, limit, offset)
                .map_err(|error| ErrorBody::new("store_error", error.to_string()))?;
            let lines = entries
                .iter()
                .map(|entry| render::HeldLine {
                    id: entry
                        .message_ref
                        .as_deref()
                        .unwrap_or(entry.entry_id.as_str()),
                    sent_at_ms: entry.sent_at_ms,
                    from: entry.incoming.then_some(entry.author.as_str()),
                    text: &entry.body,
                })
                .collect::<Vec<_>>();
            held_conversation(
                mode,
                text::conversation_heading_fallback(&external::sanitize_line(room), total),
                &lines,
                offset,
                total,
                args,
                &format!("pmid=\"{pmid}\""),
            )
        }
        // A rate limit or a missing permission reads the same as in room_wait.
        _ => Ok(ProgramReply::text(render::room_read(room, &Ok(reply)))),
    }
}

#[cfg(test)]
mod conversation_page_tests {
    use super::*;

    #[test]
    fn conversation_page_keeps_fitting_text_unchanged() {
        let lines = [render::HeldLine {
            id: "pmid",
            sent_at_ms: 0,
            from: Some("Other"),
            text: "hello",
        }];
        let target = "agent_id=\"other\"";
        let next = format!("peer_inbox(action=\"conversation\", {target}, offset=1)");
        let expected = render::conversation_held("heading".into(), &lines, 0, 2, Some(next));
        let reply = held_conversation(
            ConversationMode::Direct,
            "heading".into(),
            &lines,
            0,
            2,
            &json!({"action":"conversation", "agent_id":"other"}),
            target,
        )
        .unwrap();
        assert_eq!(reply.text.as_bytes(), expected.as_bytes());
        assert_eq!(reply.structured.unwrap()["next"]["offset"], 1);
    }
}
