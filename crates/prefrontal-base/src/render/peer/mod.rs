//! Peer tool rendering and retry-key assignment owned by the peer dispatcher.

use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

pub const OP_RENDER: &str = "peer.render";

const INBOX_AUTHORITY_TRAILER: &str = "Authoritative for peer messages accepted after 2026-08-28; system notices, room invites, and wake digests are not listed here.";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderError {
    pub code: &'static str,
    pub message: String,
}

impl RenderError {
    fn invalid(message: impl Into<String>) -> Self {
        Self {
            code: "invalid_request",
            message: message.into(),
        }
    }
}

pub fn render(input: &Value) -> Result<Value, RenderError> {
    let operation = string_field(input, &["operation"])
        .ok_or_else(|| RenderError::invalid("peer.render requires string operation"))?;
    let mut reply = Map::new();
    let rendered_text = match operation {
        "peer_list" => render_peer_list(input),
        "peer_send" => {
            let args = required_field(input, &["args"], operation)?;
            if explicit_send_id(args).is_none() {
                let send_id = stable_peer_send_id(input, args)?;
                reply.insert("state_after".to_string(), json!({ "send_id": send_id }));
            }
            if let Some(sender_name) = sender_name(input) {
                reply.insert("sender_name".to_string(), Value::String(sender_name));
            }
            if let Some(error) = string_field(input, &["transport_error", "transportError"]) {
                render_transport_error(input, args, error)?
            } else {
                field(input, &["outcome"])
                    .map(render_outcome)
                    .unwrap_or_default()
            }
        }
        "inbox_list" => render_inbox_list(input)?,
        "inbox_read" => render_inbox_read(input)?,
        "inbox_discard" => render_inbox_discard(input)?,
        "tool_error" => render_tool_error(input)?,
        other => {
            return Err(RenderError::invalid(format!(
                "peer.render operation '{other}' is unknown"
            )))
        }
    };
    reply.insert("rendered_text".to_string(), Value::String(rendered_text));
    Ok(Value::Object(reply))
}

fn required_field<'a>(
    value: &'a Value,
    names: &[&str],
    operation: &str,
) -> Result<&'a Value, RenderError> {
    field(value, names).ok_or_else(|| {
        RenderError::invalid(format!(
            "peer.render operation '{operation}' requires {}",
            names[0]
        ))
    })
}

fn field<'a>(value: &'a Value, names: &[&str]) -> Option<&'a Value> {
    names.iter().find_map(|name| value.get(*name))
}

fn string_field<'a>(value: &'a Value, names: &[&str]) -> Option<&'a str> {
    field(value, names).and_then(Value::as_str)
}

fn nonempty_string_field<'a>(value: &'a Value, names: &[&str]) -> Option<&'a str> {
    string_field(value, names).filter(|value| !value.trim().is_empty())
}

fn integer_field(value: &Value, names: &[&str]) -> Option<i64> {
    field(value, names).and_then(Value::as_i64)
}

fn render_outcome(outcome: &Value) -> String {
    let rendered = if string_field(outcome, &["outcome"]) == Some("refused") {
        let refusal = field(outcome, &["refusal"]).unwrap_or(&Value::Null);
        let code = string_field(refusal, &["code"]).unwrap_or("delivery_error");
        if code == "delivery_error" {
            let delivery_code =
                string_field(refusal, &["deliveryCode", "delivery_code"]).unwrap_or("unknown");
            format!("refused(delivery_error({delivery_code}))")
        } else if let Some(message) = nonempty_string_field(refusal, &["message"]) {
            format!("refused({code}: {message})")
        } else {
            format!("refused({code})")
        }
    } else {
        let state = string_field(outcome, &["outcome"]).unwrap_or("refused");
        let sent = match nonempty_string_field(outcome, &["pmid"]) {
            Some(pmid) => format!("{state} pmid={pmid}"),
            None => state.to_string(),
        };
        // A resend of a message that went out minutes ago answers with the
        // original pmid; say so, so the sender doesn't send it a third time.
        if field(outcome, &["duplicate_of_recent"]).and_then(Value::as_bool) == Some(true) {
            let minutes = integer_field(outcome, &["sent_minutes_ago"]).unwrap_or(0);
            let ago = match minutes {
                0 => "less than a minute ago".to_string(),
                1 => "1 minute ago".to_string(),
                n => format!("{n} minutes ago"),
            };
            format!(
                "{sent}\nThis exact message already went to them {ago}, so nothing new was sent."
            )
        } else {
            sent
        }
    };
    let rendered = crate::entorhinal_residence_delivery::render(rendered, outcome);
    match nonempty_string_field(outcome, &["deprecation"]) {
        Some(deprecation) => format!("{rendered}\n{deprecation}"),
        None => rendered,
    }
}

fn render_peer_list(input: &Value) -> String {
    let peers = field(input, &["peers"])
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let caller_line = field(input, &["caller"])
        .and_then(|caller| {
            let name = nonempty_string_field(caller, &["name"])?;
            let agent_id = nonempty_string_field(caller, &["agentID", "agent_id"])?;
            Some(format!("you: {name} ({agent_id})"))
        })
        .or_else(|| {
            nonempty_string_field(input, &["callerUnavailable", "caller_unavailable"])
                .map(|reason| format!("you: unknown ({reason})"))
        });
    let scope = nonempty_string_field(input, &["scope"]).map(str::trim);
    let query = nonempty_string_field(input, &["query"]).map(str::trim);
    let mut lines = if peers.is_empty() && scope.is_none() && query.is_none() {
        // The default listing keeps its established empty line.
        vec!["No peers registered.".to_string()]
    } else if peers.is_empty() {
        let place = match scope {
            Some("outside") => "outside your workspace",
            Some("all") => "in the registry",
            _ => "in your workspace",
        };
        let matching = query
            .map(|query| format!(" matching '{query}'"))
            .unwrap_or_default();
        let mut line = format!("No registry agents {place}{matching}.");
        if scope != Some("all") {
            line.push_str(" Widen the search with peer_list(scope: \"all\").");
        }
        vec![line]
    } else {
        peers.iter().map(render_peer_line).collect()
    };
    if let Some(caller_line) = caller_line {
        lines.insert(0, caller_line);
    }
    if let Some(unavailable) =
        nonempty_string_field(input, &["rosterUnavailable", "roster_unavailable"])
    {
        lines.push(format!("workspace roster unavailable: {unavailable}"));
    }
    if let (Some(count), Some(query)) = (
        field(input, &["outsideMatchCount"])
            .and_then(Value::as_u64)
            .filter(|count| *count > 0),
        query,
    ) {
        let query = serde_json::to_string(query).unwrap_or_default();
        let (agents, verb, them) = if count == 1 {
            ("agent", "matches", "it")
        } else {
            ("agents", "match", "them")
        };
        lines.push(format!("{count} {agents} outside your workspace {verb}: peer_list(scope: \"outside\", query: {query}) lists {them}."));
    }
    lines.join("\n")
}

fn render_peer_line(peer: &Value) -> String {
    let name = string_field(peer, &["name"]).unwrap_or_default();
    if let Some(agent_id) = nonempty_string_field(peer, &["agentID", "agentId", "agent_id"]) {
        let mut columns = vec![format!("{name} ({agent_id})")];
        if let Some(tag) = nonempty_string_field(peer, &["tag"]) {
            columns.push(tag.to_string());
        }
        if let Some(workspace) = nonempty_string_field(peer, &["workspace"]) {
            columns.push(format!("workspace {workspace}"));
        }
        if let Some(harness) =
            nonempty_string_field(peer, &["residenceHarness", "residence_harness"])
        {
            columns.push(format!("runs in {harness}"));
        }
        if let Some(state) = nonempty_string_field(peer, &["residenceState", "residence_state"]) {
            columns.push(format!("residence {state}"));
        }
        let line = columns.join(" · ");
        match render_peer_now(peer) {
            Some(now) => format!("{line}\n  {now}"),
            None => line,
        }
    } else {
        let session_id =
            string_field(peer, &["sessionID", "sessionId", "session_id"]).unwrap_or_default();
        format!("name={name}\tsession_id={session_id}\texternal")
    }
}

/// A status older than this says nothing about now, so the row only tells when the agent was
/// last active.
const STATUS_SHOWN_MS: i64 = 3 * 24 * 60 * 60 * 1_000;

/// Longest status text shown per peer, in characters; the rest is cut with an
/// ellipsis so one verbose post cannot crowd out the list.
const PEER_STATUS_TEXT_LIMIT: usize = 160;

/// The second line of a peer row: what the agent is doing now. Each part comes
/// from a field core read from its own state, and a part is left out when the
/// field is absent, so an agent core knows nothing about gets no second line.
fn render_peer_now(peer: &Value) -> Option<String> {
    let mut parts = Vec::new();
    if let Some(status) = field(peer, &["status"]).filter(|value| value.is_object()) {
        let stale =
            integer_field(status, &["ageMs", "age_ms"]).is_some_and(|age| age > STATUS_SHOWN_MS);
        if let Some(text) = nonempty_string_field(status, &["text"]).filter(|_| !stale) {
            let mut details = Vec::new();
            if let Some(state) = nonempty_string_field(status, &["state"]).and_then(status_word) {
                details.push(state.to_string());
            }
            if let Some(age) = integer_field(status, &["ageMs", "age_ms"]) {
                details.push(format!("{} ago", format_peer_message_age(0, age)));
            }
            let label = if field(status, &["old"]).and_then(Value::as_bool) == Some(true) {
                "old status"
            } else {
                "status"
            };
            let quoted = quote_untrusted(text, PEER_STATUS_TEXT_LIMIT);
            parts.push(if details.is_empty() {
                format!("{label}: {quoted}")
            } else {
                format!("{label}: {quoted} ({})", details.join(", "))
            });
        }
    }
    if let Some(pause) = field(peer, &["turn_paused"]).filter(|value| value.is_object()) {
        let age = integer_field(pause, &["age_ms"]).unwrap_or_default();
        let why = match string_field(pause, &["reason"]) {
            Some("account_limit") => ": its account's quota is used up",
            Some("spend_limit") => ": at a spending limit",
            Some("auth_required") => ": its account needs a sign-in",
            _ => "",
        };
        parts.push(format!(
            "stopped for {}{why}",
            format_peer_message_age(0, age)
        ));
    } else if let Some(activity) = field(peer, &["activity"]).filter(|value| value.is_object()) {
        let age = integer_field(activity, &["ageMs", "age_ms"])
            .map(|age| format_peer_message_age(0, age));
        match (string_field(activity, &["state"]), age) {
            (Some("busy"), Some(_)) => parts.push("busy".into()),
            // The time of the last reading, not how long the agent has been idle.
            (Some("idle"), Some(age)) => parts.push(format!("idle, seen {age} ago")),
            _ => {}
        }
    }
    (!parts.is_empty()).then(|| parts.join(" | "))
}

/// A board state word (working, blocked, ...) shown bare only when it is one
/// plain word; the agent wrote it, so anything else is left out.
fn status_word(state: &str) -> Option<&str> {
    let state = state.trim();
    (state.len() <= 24
        && !state.is_empty()
        && state
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '-'))
    .then_some(state)
}

/// Quote text another agent wrote so it reads as data inside a tool result:
/// line breaks, tabs and other control characters become visible escapes,
/// quotes and backslashes are escaped so the quoted span has one end, and angle
/// brackets are escaped so the text cannot open or close a tag. Text longer
/// than `limit` characters is cut with an ellipsis.
fn quote_untrusted(text: &str, limit: usize) -> String {
    let mut quoted = String::from("\"");
    for (index, ch) in text.chars().enumerate() {
        if index == limit {
            quoted.push('…');
            break;
        }
        match ch {
            '\\' => quoted.push_str("\\\\"),
            '"' => quoted.push_str("\\\""),
            '\n' => quoted.push_str("\\n"),
            '\r' => quoted.push_str("\\r"),
            '\t' => quoted.push_str("\\t"),
            '<' => quoted.push_str("\\u003c"),
            '>' => quoted.push_str("\\u003e"),
            // Unicode line separators and bidirectional overrides can break or
            // reorder the line as displayed, so they are escaped like controls.
            ch if ch.is_control()
                || matches!(ch, '\u{2028}' | '\u{2029}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}' | '\u{feff}') =>
            {
                quoted.push_str(&format!("\\u{:04x}", ch as u32))
            }
            ch => quoted.push(ch),
        }
    }
    quoted.push('"');
    quoted
}

fn explicit_send_id(args: &Value) -> Option<&str> {
    nonempty_string_field(args, &["send_id", "sendID", "sendId"]).map(str::trim)
}

fn stable_peer_send_id(input: &Value, args: &Value) -> Result<String, RenderError> {
    let sender = nonempty_string_field(input, &["sender_session_id", "senderSessionID"])
        .ok_or_else(|| RenderError::invalid("peer.render peer_send requires sender_session_id"))?;
    let created_at = integer_field(input, &["created_at_ms", "createdAtMs"]).ok_or_else(|| {
        RenderError::invalid("peer.render peer_send requires integer created_at_ms")
    })?;
    let message = string_field(args, &["message"]).unwrap_or_default().trim();
    let urgency = string_field(args, &["urgency"]).unwrap_or("medium").trim();
    let target = send_target(args);
    let digest_input = json!([
        sender,
        target,
        message,
        urgency,
        created_at.div_euclid(60_000)
    ]);
    let bytes = serde_json::to_vec(&digest_input)
        .map_err(|error| RenderError::invalid(format!("peer send id encoding failed: {error}")))?;
    let digest = Sha256::digest(bytes);
    Ok(format!("pm_{:x}", digest)[..35].to_string())
}

fn send_target(args: &Value) -> Value {
    for (field_name, kind) in [
        ("agent", "agent"),
        ("agent_id", "agent_id"),
        ("reply_to_pmid", "reply_to_pmid"),
        ("session_id", "session_id"),
    ] {
        let aliases = match field_name {
            "agent_id" => &["agent_id", "agentID", "agentId"][..],
            "reply_to_pmid" => &["reply_to_pmid", "replyToPMID", "replyToPmid"][..],
            "session_id" => &["session_id", "sessionID", "sessionId"][..],
            _ => &["agent"][..],
        };
        if let Some(value) = nonempty_string_field(args, aliases) {
            return json!([kind, value.trim()]);
        }
    }
    let external = field(args, &["external"]).unwrap_or(&Value::Null);
    let harness = nonempty_string_field(external, &["harness"])
        .map(str::trim)
        .unwrap_or("opencode");
    let session = string_field(external, &["session_id", "sessionID", "sessionId"])
        .unwrap_or_default()
        .trim();
    json!(["external", harness, session])
}

/// `configured_sender_name` is sent only by bundles built before the config
/// `agent_name` key was removed; it stays honoured so those hosts keep sending
/// while core is deployed ahead of them, and the enqueue path restamps a
/// registered sender with its registry name regardless. It can go once every
/// host runs a bundle built from that change.
fn sender_name(input: &Value) -> Option<String> {
    if string_field(input, &["configured_sender_name", "configuredSenderName"]).is_none()
        && string_field(input, &["directory"]).is_none()
    {
        return None;
    }
    if let Some(configured) =
        nonempty_string_field(input, &["configured_sender_name", "configuredSenderName"])
    {
        return Some(configured.trim().to_string());
    }
    let directory = string_field(input, &["directory"]).unwrap_or_default();
    let project = directory
        .trim_end_matches(['/', '\\'])
        .rsplit(['/', '\\'])
        .next()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| {
            if directory.is_empty() {
                "unknown project"
            } else {
                directory
            }
        });
    Some(format!("Fonso @ {project}"))
}

fn render_transport_error(input: &Value, args: &Value, error: &str) -> Result<String, RenderError> {
    let send_id = match explicit_send_id(args) {
        Some(send_id) => send_id.to_string(),
        None => stable_peer_send_id(input, args)?,
    };
    Ok(format!(
        "Error: delivery may have succeeded before the transport response was lost. Retry peer_send with send_id=\"{send_id}\"; this safe retry will not duplicate the message. Transport error: {error}"
    ))
}

fn render_inbox_list(input: &Value) -> Result<String, RenderError> {
    let messages = field(input, &["messages"])
        .and_then(Value::as_array)
        .ok_or_else(|| RenderError::invalid("peer.render inbox_list requires messages array"))?;
    let total = integer_field(input, &["total"])
        .ok_or_else(|| RenderError::invalid("peer.render inbox_list requires integer total"))?;
    let offset = integer_field(input, &["offset"]).unwrap_or(0).max(0);
    let now = integer_field(input, &["now_ms", "nowMs"])
        .ok_or_else(|| RenderError::invalid("peer.render inbox_list requires integer now_ms"))?;
    let other_scope = render_inbox_scopes(input);
    let omitted = integer_field(input, &["omittedReadCount", "omitted_read_count"]).unwrap_or(0);
    let header = field(input, &["state"]).and_then(Value::as_str).map(|state| {
        if state == "unread" { format!("Inbox unread · {omitted} read messages omitted · include: peer_inbox(action=\"list\", state=\"all\")") }
        else { format!("Inbox {state}") }
    });
    if total == 0 {
        let mut lines = header.into_iter().collect::<Vec<_>>();
        lines.push("Inbox empty.".to_string());
        if let Some(line) = other_scope {
            lines.push(line);
        }
        lines.push(INBOX_AUTHORITY_TRAILER.to_string());
        return Ok(lines.join("\n"));
    }

    let mut lines = header.into_iter().collect::<Vec<_>>();
    let state_arg = string_field(input, &["state"])
        .map(|state| format!(", state=\"{state}\""))
        .unwrap_or_default();
    if messages.is_empty() {
        // The list shrank under the caller's offset (messages were read or
        // discarded since the previous page), so there is no range to show.
        lines.push(format!(
            "No messages at offset {offset}: this list now has {total}. First page: peer_inbox(action=\"list\"{state_arg})"
        ));
        if let Some(line) = other_scope {
            lines.push(line);
        }
        lines.push(INBOX_AUTHORITY_TRAILER.to_string());
        return Ok(lines.join("\n"));
    }
    lines.push("PMID\tFROM\tURGENCY\tAGE\tSTATE\tMSG".to_string());
    lines.extend(
        messages
            .iter()
            .map(|message| render_inbox_row(message, now)),
    );
    let shown_lower = offset + 1;
    let shown_upper = offset + messages.len() as i64;
    if shown_upper < total {
        lines.push(format!(
            "showing {shown_lower}-{shown_upper} of {total} · next: peer_inbox(action=\"list\", offset={shown_upper}{state_arg})"
        ));
    } else {
        lines.push(format!("showing {shown_lower}-{shown_upper} of {total}"));
    }
    if let Some(line) = other_scope {
        lines.push(line);
    }
    lines.push(INBOX_AUTHORITY_TRAILER.to_string());
    Ok(lines.join("\n"))
}

fn render_inbox_sender(message: &Value) -> String {
    let name = string_field(message, &["fromName", "from_name"]).unwrap_or_default();
    match nonempty_string_field(
        message,
        &[
            "fromAgentID",
            "fromAgentId",
            "from_agent_id",
            "senderAgentID",
            "senderAgentId",
            "sender_agent_id",
        ],
    ) {
        Some(agent_id) => format!("{name} · agent_id={agent_id}"),
        None => {
            // A direct message from an external chat has neither an agent nor
            // a session; its stored name already says where it came from.
            let Some(session) = nonempty_string_field(
                message,
                &["fromSessionID", "fromSessionId", "from_session_id"],
            ) else {
                return name.to_string();
            };
            format!("{name} · external session_id={session}")
        }
    }
}

const INBOX_BODY_PREVIEW_LIMIT: usize = 50;

fn render_inbox_row(message: &Value, now: i64) -> String {
    let id = string_field(message, &["id"]).unwrap_or_default();
    let urgency = string_field(message, &["urgency"]).unwrap_or_default();
    let created = integer_field(message, &["createdAt", "created_at"]).unwrap_or(0);
    let state = if field(message, &["readAt", "read_at"]).is_some_and(|value| !value.is_null()) {
        "read"
    } else {
        "unread"
    };
    let attested = if message["attested"].as_bool() == Some(true) {
        " · carries the user's verified words; read it to see them"
    } else {
        ""
    };
    let body = string_field(message, &["body"]).unwrap_or_default();
    let columns = vec![
        id.to_string(),
        nonempty_string_field(message, &["fromRegistryName", "from_registry_name"])
            .map(str::to_string)
            .unwrap_or_else(|| render_inbox_sender(message)),
        urgency.to_string(),
        format!("{} ago", format_peer_message_age(created, now)),
        format!("{state}{attested}"),
        prefrontal_core::attestation::neutralize_verification_tags(&truncate_inbox_body(
            body,
            INBOX_BODY_PREVIEW_LIMIT,
        )),
    ];
    columns.join("\t")
}

fn render_inbox_scopes(input: &Value) -> Option<String> {
    let count = integer_field(input, &["otherScopeCount", "other_scope_count"]).unwrap_or(0);
    if count <= 0 {
        return None;
    }
    let scopes = field(input, &["otherScopes", "other_scopes"])
        .and_then(Value::as_array)
        .filter(|scopes| !scopes.is_empty())
        .map(|scopes| {
            scopes
                .iter()
                .map(|scope| {
                    let project =
                        nonempty_string_field(scope, &["projectID", "projectId", "project_id"])
                            .unwrap_or("<unstamped>");
                    let directory = string_field(scope, &["directory"]).unwrap_or("<unknown>");
                    let scope_count = integer_field(scope, &["count"]).unwrap_or(0);
                    format!("project_id={project} directory={directory} count={scope_count}")
                })
                .collect::<Vec<_>>()
                .join("; ")
        })
        .unwrap_or_else(|| "scope=<not reported by backend>".to_string());
    Some(format!("{count} messages under another scope: {scopes}."))
}

fn render_inbox_read(input: &Value) -> Result<String, RenderError> {
    let message = required_field(input, &["message"], "inbox_read")?;
    let now = integer_field(input, &["now_ms", "nowMs"])
        .ok_or_else(|| RenderError::invalid("peer.render inbox_read requires integer now_ms"))?;
    let id = string_field(message, &["id"]).unwrap_or_default();
    let urgency = string_field(message, &["urgency"]).unwrap_or_default();
    let created = integer_field(message, &["createdAt", "created_at"]).unwrap_or(0);
    let state =
        if field(input, &["marked_read", "markedRead"]).and_then(Value::as_bool) == Some(true) {
            "read"
        } else {
            "already-read"
        };
    let body = prefrontal_core::attestation::neutralize_verification_tags(
        string_field(message, &["body"]).unwrap_or_default(),
    );
    let reply_line =
        if field(message, &["oneWay", "one_way"]).and_then(Value::as_bool) == Some(true) {
            "One-way notice: replies aren't possible.".to_string()
        } else {
            format!("Reply with peer_send(reply_to_pmid=\"{id}\", message=\"…\").")
        };
    Ok(format!(
        "pmid={id} from={} urgency={urgency} sent={} ago state={state}\n\n{body}\n\n{}",
        render_inbox_sender(message),
        format_peer_message_age(created, now),
        reply_line,
    ))
}

fn render_inbox_discard(input: &Value) -> Result<String, RenderError> {
    let pmid = string_field(input, &["pmid"])
        .ok_or_else(|| RenderError::invalid("peer.render inbox_discard requires pmid"))?;
    if field(input, &["discarded"]).and_then(Value::as_bool) == Some(true) {
        Ok(format!("discarded {pmid}"))
    } else {
        Ok(format!("Error: message {pmid} is not in your inbox."))
    }
}

fn render_tool_error(input: &Value) -> Result<String, RenderError> {
    let kind = string_field(input, &["kind"])
        .ok_or_else(|| RenderError::invalid("peer.render tool_error requires kind"))?;
    match kind {
        "message_required" => Ok("Error: message is required.".to_string()),
        "identity_conflict" => Ok("refused(identity_conflict)".to_string()),
        "no_recipient" => Ok("Error: no recipient. Address with agent (registry name), agent_id, external: {session_id, harness?}, or reply_to_pmid for replies. Older forms like peer_name are retired.".to_string()),
        "invalid_urgency" => Ok(format!(
            "Error: invalid urgency '{}'. Use high, medium, or low.",
            string_field(input, &["value"]).unwrap_or("undefined")
        )),
        "pmid_required" => Ok(format!(
            "Error: pmid is required for action={}.",
            string_field(input, &["action"]).unwrap_or_default()
        )),
        "inbox_missing" => Ok(format!(
            "Error: message {} is not in your inbox.",
            string_field(input, &["pmid"]).unwrap_or_default()
        )),
        other => Err(RenderError::invalid(format!(
            "peer.render tool_error kind '{other}' is unknown"
        ))),
    }
}

pub fn truncate_inbox_body(body: &str, limit: usize) -> String {
    let collapsed = collapse_inbox_body(body);
    if collapsed.encode_utf16().count() <= limit {
        return collapsed;
    }
    let prefix = crate::work_view_render::utf16_prefix_at_scalar_boundary(&collapsed, limit);
    format!("{}…", prefix.trim_end_matches(char::is_whitespace))
}

pub fn inbox_list_shows_full_body(body: &str) -> bool {
    collapse_inbox_body(body).encode_utf16().count() <= INBOX_BODY_PREVIEW_LIMIT
}

fn collapse_inbox_body(body: &str) -> String {
    let mut collapsed = String::new();
    let mut pending_space = false;
    for ch in body.chars() {
        if ch.is_whitespace() || ch == '\u{feff}' {
            pending_space = !collapsed.is_empty();
        } else {
            if pending_space {
                collapsed.push(' ');
                pending_space = false;
            }
            collapsed.push(ch);
        }
    }
    collapsed
}

fn format_peer_message_age(from_ms: i64, to_ms: i64) -> String {
    let seconds = to_ms.saturating_sub(from_ms).max(0) / 1_000;
    if seconds < 60 {
        return format!("{seconds}s");
    }
    let minutes = seconds / 60;
    if minutes < 60 {
        return format!("{minutes}m");
    }
    let hours = minutes / 60;
    if hours < 24 {
        let remaining = minutes % 60;
        return if remaining > 0 {
            format!("{hours}h {remaining}m")
        } else {
            format!("{hours}h")
        };
    }
    let days = hours / 24;
    let remaining = hours % 24;
    if remaining > 0 {
        format!("{days}d {remaining}h")
    } else {
        format!("{days}d")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render(input: Value) -> String {
        super::render(&input).unwrap()["rendered_text"]
            .as_str()
            .unwrap()
            .to_string()
    }

    #[test]
    fn peer_send_resend_names_the_original_and_says_nothing_new_was_sent() {
        let args = json!({"agent": "Peer", "message": "hello", "send_id": "s"});
        let resend = render(json!({
            "operation": "peer_send",
            "args": args,
            "outcome": {"outcome": "queued", "pmid": "pm_1", "duplicate_of_recent": true, "sent_minutes_ago": 3},
        }));
        assert_eq!(
            resend,
            "queued pmid=pm_1\nThis exact message already went to them 3 minutes ago, so nothing new was sent."
        );
        let fresh = render(json!({
            "operation": "peer_send",
            "args": args,
            "outcome": {"outcome": "queued", "pmid": "pm_1"},
        }));
        assert_eq!(fresh, "queued pmid=pm_1");
    }

    #[test]
    fn peer_list_shows_the_workspace_of_agents_outside_the_callers() {
        let text = render(json!({
            "operation": "peer_list",
            "scope": "all",
            "peers": [
                { "name": "Peer", "agentID": "agent_peer", "tag": "local" },
                { "name": "CEDAR", "agentID": "agent_ios", "tag": "iOS", "workspace": "ws-mobile" },
            ],
        }));
        assert_eq!(
            text,
            "Peer (agent_peer) · local\nCEDAR (agent_ios) · iOS · workspace ws-mobile"
        );
    }

    #[test]
    fn inbox_list_past_the_end_names_the_current_total_and_first_page() {
        let text = render(json!({
            "operation": "inbox_list",
            "state": "unread",
            "now_ms": 1_000,
            "total": 2,
            "offset": 3,
            "messages": [],
        }));
        assert!(
            text.contains("No messages at offset 3: this list now has 2. First page: peer_inbox(action=\"list\", state=\"unread\")"),
            "{text}"
        );
        assert!(!text.contains("showing"), "{text}");
        assert!(!text.contains("PMID\tFROM"), "{text}");
    }

    #[test]
    fn peer_list_shows_the_caller_separately_from_messageable_peers() {
        assert_eq!(
            render(json!({
                "operation": "peer_list",
                "caller": { "name": "LAKE", "agent_id": "agent_lake" },
                "peers": [{ "name": "Peer", "agent_id": "agent_peer" }],
            })),
            "you: LAKE (agent_lake)\nPeer (agent_peer)"
        );
    }

    #[test]
    fn peer_list_says_when_the_caller_cannot_be_resolved() {
        assert_eq!(
            render(json!({
                "operation": "peer_list",
                "callerUnavailable": "no live registry agent matches the caller session and harness",
                "peers": [],
            })),
            "you: unknown (no live registry agent matches the caller session and harness)\nNo peers registered."
        );
    }

    #[test]
    fn empty_scoped_peer_list_names_the_scope_query_and_how_to_widen_it() {
        assert_eq!(
            render(json!({ "operation": "peer_list", "query": "ios", "peers": [] })),
            "No registry agents in your workspace matching 'ios'. Widen the search with peer_list(scope: \"all\")."
        );
        assert_eq!(
            render(
                json!({ "operation": "peer_list", "scope": "all", "query": "ios", "peers": [] })
            ),
            "No registry agents in the registry matching 'ios'."
        );
        assert_eq!(
            render(json!({ "operation": "peer_list", "peers": [] })),
            "No peers registered."
        );
    }

    #[test]
    fn peer_list_joins_every_current_state_part_on_the_rows_second_line() {
        let text = render(json!({
            "operation": "peer_list",
            "peers": [{
                "name": "Peer",
                "agentID": "agent_peer",
                "status": { "text": "Merging", "state": "blocked on CI", "ageMs": 240_000, "old": false },
                "activity": { "state": "idle", "ageMs": 30_000 },
                "snoozeRemainingMs": 3_600_000,
            }],
        }));
        // A state that is not one plain word is agent prose, so it is left out.
        assert_eq!(
            text,
            "Peer (agent_peer)\n  status: \"Merging\" (4m ago) | idle, seen 30s ago"
        );
    }

    #[test]
    fn peer_list_status_text_is_cut_at_the_limit() {
        let long = "x".repeat(PEER_STATUS_TEXT_LIMIT + 10);
        let text = render(json!({
            "operation": "peer_list",
            "peers": [{ "name": "Peer", "agentID": "agent_peer", "status": { "text": long } }],
        }));
        let expected = format!(
            "Peer (agent_peer)\n  status: \"{}…\"",
            "x".repeat(PEER_STATUS_TEXT_LIMIT)
        );
        assert_eq!(text, expected);
    }

    #[test]
    fn address_conflict_tool_error_renders_the_identity_conflict_refusal() {
        assert_eq!(
            render(json!({ "operation": "tool_error", "kind": "identity_conflict" })),
            "refused(identity_conflict)"
        );
    }
}

#[cfg(test)]
mod one_way_tests {
    use super::*;

    #[test]
    fn peer_inbox_one_way_read_replaces_reply_footer() {
        for spelling in ["oneWay", "one_way"] {
            for one_way in [false, true] {
                let mut message = json!({"id": "pm_notice", "fromName": "SENTINEL", "body": "warning", "urgency": "high"});
                message[spelling] = json!(one_way);
                let rendered =
                    render_inbox_read(&json!({"message": message, "now_ms": 1000})).unwrap();
                assert_eq!(
                    rendered.contains("Reply with peer_send(reply_to_pmid="),
                    !one_way
                );
                assert_eq!(
                    rendered.contains("One-way notice: replies aren't possible."),
                    one_way
                );
            }
        }
    }
}
