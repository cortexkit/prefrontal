//! Head-only user notices. The sender is the live, attested head scope, never an argument.

use prefrontal_core_store::{
    session_scope::SessionScopeKind,
    user_notice::{UserNoticeContent, UserNoticeSender},
    AlfonsoCoreStore,
};
use serde_json::{json, Value};
use subc_protocol::{
    scope::{ScopeKind, ScopeStamp},
    ErrorBody,
};

#[cfg(any(test, feature = "test-support"))]
#[cfg_attr(not(test), allow(dead_code, unused_imports))]
pub mod file_attachment_tests;
mod file_attachments;

pub const CAPABILITY: &str = prefrontal_core::module_name!(":notify/v1");

pub fn worker_definition() -> Value {
    json!({
        "name": "notify",
        "description": "Tell your head something it should know but doesn't need to answer, such as a commit hash or a measurement, and keep working. Your head gets it as a notice; you never wait for a reply. Use ask instead when you need an answer before you can go on: ask stops you until your head answers.\n\nseverity decides when your head sees it: info arrives with your head's next delivery; attention reaches your head while it works, and starts a turn if it is idle; urgent reaches your head at its next step, even in the middle of a turn. Use urgent only when your head must act at once, for example when you find that something running will break.\n\nGive a notice a key when it reports a state that changes, such as test progress: sending the same key again replaces your earlier notice if your head hasn't seen it yet. resolve with the key withdraws a notice your head hasn't seen.\n\nPast 3 urgent notices in an hour, more urgent ones arrive as attention; past 20 notices in a day, more arrive as info. The reply says when that happened.\n\nActions: send (title; optional severity, info when left out, body, key), resolve (key).",
        "inputSchema": {
            "type": "object", "additionalProperties": false, "required": ["action"],
            "properties": {
                "action": {"type": "string", "enum": ["send", "resolve"], "description": "send a notice, or resolve (withdraw) one your head hasn't seen."},
                "title": {"type": "string", "description": "send: the headline your head sees. Required for send."},
                "body": {"type": "string", "description": "send: optional detail under the title."},
                "severity": {"type": "string", "enum": ["info", "attention", "urgent"], "description": "send: when your head sees it; info when left out."},
                "key": {"type": "string", "description": "send: a later send with the same key replaces this notice if your head hasn't seen it. resolve: the notice to withdraw."}
            }
        }
    })
}

/// The arguments of an agent's `notify` call, with the call's own key as the
/// send's retry id. An agent has no stable id of its own to offer, but a runner
/// repeats a tool call under the same call key, so a repeated send finds the
/// notice the first one created. Any `clientId` the agent wrote is dropped.
pub fn with_call_key(args: &Value, call_key: Option<&str>) -> Value {
    use sha2::{Digest, Sha256};
    let mut args = args.clone();
    if let Some(fields) = args.as_object_mut() {
        fields.remove("clientId");
        if let Some(key) = call_key.filter(|key| !key.is_empty()) {
            // Call keys can exceed clientId's 128-character limit; a digest fits.
            let digest = Sha256::digest(key.as_bytes());
            fields.insert("clientId".into(), json!(format!("call:{digest:x}")));
        }
    }
    args
}

pub fn definition() -> Value {
    let mut definition = json!({
        "name": "notify",
        "description": "Tell the user something they should know but don't need to answer. Use ask instead when the user must decide something or do something only they can do.\n\nA notice shows in the user's notice list, and its severity decides whether it also reaches their devices: info only lists it; attention pushes the first one at once and gathers later ones into at most one summary an hour; urgent pushes at once. Use urgent only when the user must act soon.\n\nGive a notice a key when it describes a condition, such as a failing release or a stuck service. Sending the same key again updates that notice instead of adding one, and resolve with the key when the condition clears.\n\nPast 3 urgent notices in an hour, more urgent ones arrive as attention; past 20 notices in a day, more arrive as info. The reply says when that happened.\n\nActions: send (title; optional severity, info when left out, body, key, attachments), resolve (id or key; optional resolution), list (your notices, newest first).",
        "inputSchema": {
            "type": "object", "additionalProperties": false,
            "required": ["action"],
            "properties": {
                "action": {"type":"string", "enum":["send","resolve","list"], "description": "send a notice, resolve one whose condition cleared, or list your notices."},
                "title": {"type":"string", "description": "send: the headline the user sees. Required for send."},
                "body": {"type":"string", "description": "send: optional detail under the title."},
                "severity": {"type":"string", "enum":["info","attention","urgent"], "description": "send: whether the notice also reaches the user's devices; info when left out."},
                "key": {"type":"string", "description": "send: names the condition, so a later send with the same key updates this notice. resolve: the notice to resolve."},
                "attachments": {"type":"array"},
                "id": {"type":"integer", "description": "resolve: the notice id from the send reply or list."},
                "resolution": {"type":"string", "description": "resolve: a short line saying how the condition cleared."}
            }
        }
    });
    // Share ask's attachment grammar without its action-specific validation;
    // only the description speaks of notices instead of asks.
    let contracts: Vec<Value> = serde_json::from_str(include_str!(
        "../../prefrontal-core-module/generated/head-tool-contracts.json"
    ))
    .expect("head tool contracts decode");
    let mut attachments = contracts
        .iter()
        .find(|tool| tool["name"] == "ask")
        .expect("ask contract")["wireSchema"]["properties"]["attachments"]
        .clone();
    attachments["description"] = json!("send: what the user would open to follow the notice: file paths, URLs or artifact ids as strings, or objects ({path} or {url}, optionally with title and mime, or {artifact_id}). Links in the text are added automatically; files must be attached. An attached file is a copy of its contents at send time.");
    definition["inputSchema"]["properties"]["attachments"] = attachments;
    definition
}

pub fn catalog_tools() -> Vec<cortexkit_role_tool_provider::catalog::CatalogTool> {
    use cortexkit_role_tool_provider::{
        catalog::{schema_digest, CatalogTool},
        result::ResultFormat,
    };
    let definition = definition();
    let schema = definition["inputSchema"].clone();
    vec![CatalogTool::new(
        "notify",
        schema_digest(&schema).unwrap(),
        crate::forwarding_provider::TOOL_SEMANTICS,
        schema,
    )
    .with_version(crate::forwarding_provider::owned_version("notify"))
    .with_capabilities(vec![CAPABILITY.into()])
    .with_description(definition["description"].as_str().unwrap())
    .with_result_format(ResultFormat::ToolResultV1)]
}

fn refusal(code: &str) -> ErrorBody {
    ErrorBody::new(code, refusal_message(code))
}

/// Field rules shared with the flow notice sinks, which validate the same
/// title, body, severity, key, clientId and resolution fields.
pub fn refusal_message(code: &str) -> &'static str {
    match code {
        "notice.not_a_head" => "Only a head can send notices to the user. A worker reports to its head, and the head decides whether to tell the user.",
        "notice.title_invalid" => "title must be one line of 1 to 120 characters.",
        "notice.body_too_long" => "body must be text of at most 2,000 characters.",
        "notice.severity_invalid" => "severity must be info, attention or urgent.",
        "notice.key_invalid" => "key must be 1 to 128 characters of letters, digits, '.', '_', ':' and '-'.",
        "notice.attachment_invalid" => "attachments must be a list. Each entry is a file path, a URL or an artifact id: either as a string, or as an object with exactly one of path, url or artifact_id. A path or url object may add title and mime.",
        "notice.attachment_unreadable" => "An attached path can't be read: it doesn't exist, isn't a regular file, or can't be opened. Check the path, or attach a URL or an artifact id instead. Nothing was sent or changed.",
        "notice.attachment_project_required" => "A relative attachment path needs your project folder, and core can't find one for this session. Give an absolute path or a ~/ path. Nothing was sent or changed.",
        "notice.attachment_identity_required" => "Core can't find the agent or session that owns this notice, so it can't keep the attached file. Nothing was sent or changed. Try again; if it keeps failing, report it to ALF.",
        "notice.attachment_too_large" => "An attached file is larger than the artifact size limit (artifacts.max_mb). Attach a smaller file or a URL. Nothing was sent or changed.",
        "notice.attachment_seal_failed" => "Core read the attached file but couldn't store it as an artifact. Nothing was sent or changed. Try again; if it keeps failing, report it to ALF.",
        "notice.client_id_invalid" => "clientId must be 1 to 128 printable ASCII characters.",
        "notice.resolution_invalid" => "resolution must be one line of at most 120 characters.",
        "notice.not_found" => "None of your notices has that id or key, or it has expired. notify(action=\"list\") shows your notices.",
        "notice.target_missing" => "resolve needs the notice's id or its key.",
        _ => "The notice was refused.",
    }
}

fn storage(error: impl std::fmt::Display) -> ErrorBody {
    ErrorBody::new("store_error", error.to_string())
}

/// Match the stored live head and epoch, as runner head admission does. A worker's
/// parent is deliberately not followed: its parent's identity grants no authority.
pub fn head_agent(
    store: &AlfonsoCoreStore,
    scope: Option<&ScopeStamp>,
) -> Result<String, ErrorBody> {
    let stamp = scope
        .filter(|stamp| {
            stamp.kind == ScopeKind::Head
                && stamp.owner
                    == (subc_protocol::Principal::Reserved {
                        module_id: prefrontal_core::MODULE_ID.into(),
                    })
        })
        .ok_or_else(|| refusal("notice.not_a_head"))?;
    let agent = stamp
        .attributes
        .agent_id
        .as_deref()
        .filter(|id| !id.is_empty())
        .ok_or_else(|| refusal("notice.not_a_head"))?;
    store
        .session_scope_for_ref(&stamp.scope_ref)
        .map_err(storage)?
        .filter(|row| {
            row.kind == SessionScopeKind::Head
                && row.removed_at.is_none()
                && row.scope_epoch == stamp.scope_epoch
                && row.agent_id.as_deref() == Some(agent)
                && row.bound_session.is_some()
        })
        .ok_or_else(|| refusal("notice.not_a_head"))?;
    Ok(agent.into())
}

fn optional_string<'a>(
    args: &'a Value,
    field: &str,
    code: &'static str,
) -> Result<Option<&'a str>, &'static str> {
    match args.get(field) {
        None => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        _ => Err(code),
    }
}

pub fn one_line(value: &str, max: usize, allow_empty: bool) -> bool {
    (allow_empty || !value.is_empty())
        && value.chars().count() <= max
        && !value
            .chars()
            .any(|c| matches!(c, '\n' | '\r' | '\u{85}' | '\u{2028}' | '\u{2029}'))
}

pub fn valid_key(key: &str) -> bool {
    (1..=128).contains(&key.len())
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
}

// The ask head tool accepts a selector string or a selector object with optional
// title and MIME. Validate every shape before reading files or creating artifacts.
fn attachments(value: Option<&Value>) -> Result<Option<String>, &'static str> {
    let Some(value) = value else { return Ok(None) };
    let valid_selector = |text: &str| {
        !text.trim().is_empty()
            && (!text.starts_with("art_") || prefrontal_core_store::valid_artifact_id(text))
    };
    let items = value.as_array().ok_or("notice.attachment_invalid")?;
    for item in items {
        let valid = match item {
            Value::String(text) => valid_selector(text),
            Value::Object(object) => {
                let selectors: Vec<_> = ["artifact_id", "url", "path"]
                    .into_iter()
                    .filter(|field| object.contains_key(*field))
                    .collect();
                selectors.len() == 1
                    && object.values().all(Value::is_string)
                    && object.keys().all(|field| {
                        selectors.contains(&field.as_str())
                            || (selectors[0] != "artifact_id"
                                && matches!(field.as_str(), "title" | "mime"))
                    })
                    && valid_selector(object[selectors[0]].as_str().unwrap())
            }
            _ => false,
        };
        if !valid {
            return Err("notice.attachment_invalid");
        }
    }
    Ok(Some(
        serde_json::to_string(items).expect("JSON attachments serialize"),
    ))
}

pub fn content(args: &Value) -> Result<UserNoticeContent, &'static str> {
    let title = args["title"]
        .as_str()
        .filter(|title| one_line(title, 120, false))
        .ok_or("notice.title_invalid")?;
    let body = optional_string(args, "body", "notice.body_too_long")?;
    if body.is_some_and(|body| body.chars().count() > 2_000) {
        return Err("notice.body_too_long");
    }
    // The schema can't require severity for send alone, so a send without one
    // gets the quietest choice: listed, never pushed. A value that is present
    // but unknown is still refused, because the sender meant something by it.
    let severity = match args.get("severity") {
        None | Some(Value::Null) => "info",
        Some(value) => value
            .as_str()
            .filter(|value| matches!(*value, "info" | "attention" | "urgent"))
            .ok_or("notice.severity_invalid")?,
    };
    let key = optional_string(args, "key", "notice.key_invalid")?;
    if key.is_some_and(|key| !valid_key(key)) {
        return Err("notice.key_invalid");
    }
    let attachments = attachments(args.get("attachments"))?;
    Ok(UserNoticeContent {
        words_json: None,
        title: title.into(),
        body: body.map(str::to_owned),
        severity: severity.into(),
        key: key.map(str::to_owned),
        attachments,
    })
}

pub fn client_id(args: &Value) -> Result<Option<&str>, ErrorBody> {
    let id = optional_string(args, "clientId", "notice.client_id_invalid").map_err(refusal)?;
    if id.is_some_and(|id| {
        !(1..=128).contains(&id.len()) || !id.bytes().all(|byte| (0x20..=0x7e).contains(&byte))
    }) {
        return Err(refusal("notice.client_id_invalid"));
    }
    Ok(id)
}

pub fn resolve_arguments(
    args: &Value,
) -> Result<(Option<&str>, Option<i64>, Option<&str>), ErrorBody> {
    let resolution =
        optional_string(args, "resolution", "notice.resolution_invalid").map_err(refusal)?;
    if resolution.is_some_and(|value| !one_line(value, 120, true)) {
        return Err(refusal("notice.resolution_invalid"));
    }
    let key = optional_string(args, "key", "notice.key_invalid").map_err(refusal)?;
    if key.is_some_and(|key| !valid_key(key)) {
        return Err(refusal("notice.key_invalid"));
    }
    let id = match args.get("id") {
        None => None,
        Some(value) => Some(value.as_i64().ok_or_else(|| refusal("notice.not_found"))?),
    };
    if id.is_none() && key.is_none() {
        return Err(refusal("notice.target_missing"));
    }
    Ok((key, id, resolution))
}

pub fn validate_probe(args: &Value) -> Result<(), ErrorBody> {
    match args["action"].as_str() {
        Some("send") => {
            client_id(args)?;
            content(args).map_err(refusal)?;
        }
        Some("resolve") => {
            resolve_arguments(args)?;
        }
        Some("list") => {}
        _ => {
            return Err(ErrorBody::new(
                "invalid_request",
                "notify action must be send, resolve or list.",
            ))
        }
    }
    Ok(())
}

fn worker_target(
    store: &AlfonsoCoreStore,
    scope: &ScopeStamp,
) -> Result<(String, String), ErrorBody> {
    let refused = || refusal("notice.not_a_head");
    if scope.owner
        != (subc_protocol::Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        })
    {
        return Err(refused());
    }
    let row = store
        .session_scope_for_ref(&scope.scope_ref)
        .map_err(storage)?
        .filter(|row| {
            row.kind == SessionScopeKind::Worker
                && row.removed_at.is_none()
                && row.scope_epoch == scope.scope_epoch
                && row.bound_session.is_some()
        })
        .ok_or_else(refused)?;
    let task = row.task_id.ok_or_else(refused)?;
    let parent = row.parent.ok_or_else(refused)?;
    let head = store
        .session_scope_for_ref(&parent.scope_ref)
        .map_err(storage)?
        .filter(|row| {
            row.kind == SessionScopeKind::Head
                && row.removed_at.is_none()
                && row.scope_epoch == parent.scope_epoch
                && row.bound_session.is_some()
        })
        .and_then(|row| row.agent_id)
        .ok_or_else(refused)?;
    Ok((task, head))
}

pub fn admit(store: &AlfonsoCoreStore, scope: Option<&ScopeStamp>) -> Result<(), ErrorBody> {
    match scope.filter(|scope| scope.kind == ScopeKind::Worker) {
        Some(scope) => worker_target(store, scope).map(|_| ()),
        None => head_agent(store, scope).map(|_| ()),
    }
}

fn worker_call(
    store: &AlfonsoCoreStore,
    scope: &ScopeStamp,
    args: &Value,
    clock: impl FnOnce() -> i64,
) -> Result<Value, ErrorBody> {
    use cortexkit_role_agent_inbox::{
        post::{Attention, Content, Notice},
        withdraw::WithdrawRequest,
    };
    use prefrontal_core::work_graph::WorkGraphStore;
    use prefrontal_core_store::inbox::{worker_notice_context, InboxTarget};
    let (task, head) = worker_target(store, scope)?;
    match args["action"].as_str() {
        Some("send") => {
            let client_id = client_id(args)?;
            let item = store
                .work_item_for_execution(&task)
                .map_err(storage)?
                .map(|id| store.get_item(&id))
                .transpose()
                .map_err(storage)?
                .flatten();
            let (work_title, item_id) = match item {
                Some(item) => (item.title, item.id),
                None => {
                    use prefrontal_core::manager::store::ManagerTaskStore;
                    let task_row = store
                        .get_task(&task)
                        .map_err(|error| ErrorBody::new("store_error", error.to_string()))?;
                    (
                        task_row.and_then(|row| row.description).unwrap_or_default(),
                        task.clone(),
                    )
                }
            };
            store
                .inbox_send_worker_notice(
                    &task,
                    &head,
                    client_id,
                    || {
                        let content = content(args)?;
                        if args.get("attachments").is_some() {
                            return Err("notice.attachment_invalid");
                        }
                        Ok(content.severity)
                    },
                    |severity| {
                        let content = content(args).expect("validated before rendering");
                        let text = render_worker_notice(
                            &work_title,
                            &item_id,
                            severity,
                            &content.title,
                            content.body.as_deref(),
                        );
                        let mut notice =
                            Notice::new("pending", Content::text(text), Attention::Wake);
                        notice.replace_key =
                            content.key.map(|key| format!("worker_notice:{task}:{key}"));
                        (notice, content.title)
                    },
                    clock,
                )
                .map_err(storage)?
                .map_err(|code| refusal(&code))
        }
        Some("resolve") => {
            let key = optional_string(args, "key", "notice.key_invalid")
                .map_err(refusal)?
                .ok_or_else(|| refusal("notice.target_missing"))?;
            if !valid_key(key) {
                return Err(refusal("notice.key_invalid"));
            }
            let request: WithdrawRequest = serde_json::from_value(
                json!({"replace_key":format!("worker_notice:{task}:{key}")}),
            )
            .expect("worker withdrawal shape");
            let reply = store
                .inbox_withdraw(
                    &worker_notice_context(&task),
                    &InboxTarget::Head(head),
                    &request,
                    clock(),
                )
                .map_err(storage)?;
            let mut reply = serde_json::to_value(reply).unwrap();
            reply["workerNotice"] = json!(true);
            Ok(reply)
        }
        _ => Err(ErrorBody::new(
            "invalid_request",
            "notify takes action send or resolve.",
        )),
    }
}

fn render_worker_notice(
    work_title: &str,
    item_id: &str,
    severity: &str,
    title: &str,
    body: Option<&str>,
) -> String {
    use prefrontal_core::wakes::render::sanitize_wake_value as sanitize;
    let mut text = format!(
        "Your worker on \"{}\" ({}) sent a {severity} notice. It needs no reply.\n{}",
        sanitize(work_title),
        sanitize(item_id),
        sanitize(title)
    );
    if let Some(body) = body {
        text.push('\n');
        text.push_str(&sanitize(body));
    }
    text
}

/// All three actions share admission. Send validation intentionally happens after
/// the client-id replay lookup, not in schema validation before this handler.
pub fn call(
    store: &AlfonsoCoreStore,
    scope: Option<&ScopeStamp>,
    args: &Value,
    clock: impl FnOnce() -> i64,
) -> Result<Value, ErrorBody> {
    if let Some(scope) = scope.filter(|scope| scope.kind == ScopeKind::Worker) {
        return worker_call(store, scope, args, clock);
    }
    let agent = head_agent(store, scope)?;
    let sender = UserNoticeSender {
        kind: "agent",
        id: &agent,
        subject_agent_id: Some(&agent),
    };
    match args["action"].as_str() {
        Some("send") => {
            let client_id = client_id(args)?;
            if let Some(reply) = store
                .replay_user_notice(&sender, client_id)
                .map_err(storage)?
            {
                return Ok(serde_json::to_value(reply).unwrap());
            }
            let mut content = content(args).map_err(refusal)?;
            // Artifact creation uses the store too, so it must finish before the
            // notice writer is acquired. The writer rechecks client-id replay.
            let scope = scope.ok_or_else(|| refusal("notice.attachment_identity_required"))?;
            file_attachments::seal(store, scope, &agent, &mut content)?;
            let reply = store
                .send_user_notice(&sender, client_id, || Ok(content), clock)
                .map_err(storage)?
                .map_err(refusal)?;
            Ok(serde_json::to_value(reply).unwrap())
        }
        Some("resolve") => {
            let (key, id, resolution) = resolve_arguments(args)?;
            let reply = store
                .resolve_user_notice(&sender, key, id, resolution, clock)
                .map_err(storage)?
                .ok_or_else(|| refusal("notice.not_found"))?;
            Ok(serde_json::to_value(reply).unwrap())
        }
        Some("list") => {
            let notices = store
                .list_user_notices_for_sender("agent", &agent, 100)
                .map_err(storage)?;
            Ok(json!({"notices":notices.into_iter().map(|row| json!({
                "id":row.id, "key":row.key, "title":row.title, "severity":row.delivered_severity,
                "state":row.state, "updatedAt":row.updated_at,
            })).collect::<Vec<_>>()}))
        }
        _ => Err(ErrorBody::new(
            "invalid_request",
            "action must be send, resolve or list.",
        )),
    }
}

/// The model reads a sentence; the fields stay in structuredContent for programs.
/// The reply's own shape names the action: send replies carry `outcome`, resolve
/// replies `state`, and list replies `notices`.
fn reply_text(value: &Value) -> String {
    if value["workerNotice"] == true {
        if let Some(severity) = value["deliveredSeverity"].as_str() {
            let mut text = format!("Sent to your head as {severity}.");
            match value["rateLimited"].as_str() {
                Some("daily") => text.push_str(" You sent more than 20 notices today, so this one was lowered to info."),
                Some("urgent_hourly") => text.push_str(" You sent more than 3 urgent notices this hour, so this one was lowered to attention."),
                _ => {}
            }
            return text;
        }
        return match value["state"].as_str() {
            Some("withdrawn") => "Withdrawn before your head saw it.",
            Some("already_delivered") => "Not withdrawn: your head has already received it.",
            _ => "Not withdrawn: there's no such notice, or it's being delivered now.",
        }
        .into();
    }
    let text = |field: &str| value[field].as_str().unwrap_or_default().to_owned();
    if let Some(notices) = value["notices"].as_array() {
        if notices.is_empty() {
            return "You have no notices.".into();
        }
        let mut lines = vec![format!("Your notices, newest first ({}):", notices.len())];
        for notice in notices {
            let key = notice["key"]
                .as_str()
                .map(|key| format!(", key {key}"))
                .unwrap_or_default();
            lines.push(format!(
                "- {} [{}, {}{}] {}",
                notice["id"],
                notice["severity"].as_str().unwrap_or_default(),
                notice["state"].as_str().unwrap_or_default(),
                key,
                notice["title"].as_str().unwrap_or_default(),
            ));
        }
        return lines.join("\n");
    }
    if value.get("outcome").is_some() {
        let verb = match text("outcome").as_str() {
            "updated" => "updated",
            "reopened" => "reopened",
            _ => "sent",
        };
        let mut line = format!(
            "Notice {} {verb} as {}.",
            value["id"],
            text("deliveredSeverity")
        );
        match text("rateLimited").as_str() {
            "daily" => line.push_str(
                " You have sent 20 notices today, so this one only shows in the user's list.",
            ),
            "urgent_hourly" => line.push_str(
                " You have sent 3 urgent notices this hour, so this one went out as attention.",
            ),
            _ => {}
        }
        return line;
    }
    if text("state") == "dismissed" {
        return format!(
            "Notice {} is resolved. The user had already dismissed it.",
            value["id"]
        );
    }
    format!("Notice {} is resolved.", value["id"])
}

pub fn tool_result(result: Result<Value, ErrorBody>) -> Value {
    let (value, text, code) = match result {
        Ok(value) => {
            let text = reply_text(&value);
            (value, text, None)
        }
        Err(error) => (
            json!({"code":error.code, "message":error.message}),
            error.message,
            Some(error.code),
        ),
    };
    crate::tool_result_pages::result(text, code.as_deref(), Some(value))
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod worker_tests;
