//! Display-only attribution for core's sends, never part of a model's prompt.

use cortexkit_role_llm_runner::{message_marks::SpeaksFor, send::SendRequest};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

pub const AUTHOR: &str = "core_message_author";
pub const USER_TURN: &str = "core_user_turn";
pub const OWNER_WORDS: &str = "core_owner_words";
pub const ALTERNATE: &str = "core_message_marks_alternate";

/// Serialize a runner request without fields that belong only in core's records.
pub fn wire_body(method: &str, mut request: Value) -> serde_json::Result<Vec<u8>> {
    if let Some(object) = request.as_object_mut() {
        object.remove(ALTERNATE);
        if method == crate::llm_runner_consumer::OP_SESSION_SEND {
            if let Some(model) = object.get_mut("model").and_then(Value::as_object_mut) {
                crate::llm_runner_consumer::send_policy::project_send_model(model);
            }
        }
    }
    serde_json::to_vec(&json!({"method": method, "params": request}))
}

pub fn worker_words(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    task: &prefrontal_core::manager::task_record::ManagerTaskRecord,
    payload: &mut Value,
) {
    use prefrontal_core::consult::store::ConsultStore;
    use prefrontal_core::work_graph::store::WorkGraphStore;
    use prefrontal_core_store::agent_registry::ResolveSessionAgent;
    if payload.get(AUTHOR).is_some() {
        return;
    }
    let carries_owner = payload[crate::llm_runner_consumer::SESSION_SEND_FRAME_KEY] == true
        || payload
            .get(crate::llm_runner_consumer::SEND_INPUT_REQUEST_KEY)
            .is_some()
        || payload[OWNER_WORDS] == true;
    if !carries_owner {
        return;
    }
    // A worker launched by a spec campaign has the campaign's own driver
    // session as its parent. Its brief and steers are the words of the agent
    // that started the campaign, so attribute them to the campaign's caller.
    let campaign = store
        .work_item_for_execution(&task.background_task_id)
        .ok()
        .flatten()
        .and_then(|item| store.work_item_campaign(&item).ok().flatten())
        .and_then(|(campaign, _, _)| store.get_consult(&campaign).ok().flatten());
    let session = campaign
        .as_ref()
        .and_then(|campaign| campaign.caller_session.as_deref())
        .or(task.parent_session_id.as_deref());
    if let Some(session) = session {
        if let Ok(ResolveSessionAgent::Live(agent)) =
            store.resolve_live_agent_id_by_session_id(session)
        {
            agent_words(payload, &agent);
        }
    }
}

/// Preserve the author through payload builders and durable send journals. Only
/// trusted core call sites supply this field; it is removed before transmission.
pub fn agent_words(request: &mut Value, agent_id: &str) {
    request[AUTHOR] = json!(SpeaksFor::new(agent_id));
}

/// Relayed user turns stay unmarked. User-answer notices, on the other hand,
/// are core's rendered messages. Everything else not explicitly carrying one
/// agent's words is a notice, including multi-item inbox deliveries.
pub fn project(request: &mut Value, description: Option<&Value>) {
    let author = request
        .as_object_mut()
        .and_then(|object| object.remove(AUTHOR));
    let user_turn = request
        .as_object_mut()
        .and_then(|object| object.remove(USER_TURN))
        == Some(Value::Bool(true));
    let inherited = request.get("speaks_for").cloned();
    let previous = request
        .as_object_mut()
        .and_then(|object| object.remove(ALTERNATE));
    let notice = request["notice"] == true;
    let explicit_mark = author.is_some() || inherited.is_some() || notice;
    strip(request);
    // Use the role's builders so the wire shape follows the pinned contract.
    let marks = SendRequest::new("marks", "marks");
    let marks = if let Some(author) = author.or(inherited) {
        marks.with_speaks_for(SpeaksFor::new(
            author["agent_id"].as_str().unwrap_or_default(),
        ))
    } else {
        marks.with_notice(true)
    };
    let marks = serde_json::to_value(marks).expect("message marks serialize");
    let marks = if user_turn {
        json!({})
    } else if !explicit_mark {
        previous.unwrap_or_else(|| json!({"notice":true}))
    } else {
        let mut projected = json!({});
        for field in ["speaks_for", "notice"] {
            if let Some(value) = marks.get(field) {
                projected[field] = value.clone();
            }
        }
        projected
    };
    // Keep the declaration-independent projection until the actual send. A retry
    // may need it if the runner admitted this id before its declaration changed.
    request[ALTERNATE] = marks.clone();
    if !description
        .is_some_and(|description| crate::runner_head::declares_group(description, "message_marks"))
    {
        return;
    }
    for field in ["speaks_for", "notice"] {
        if let Some(value) = marks.get(field) {
            request[field] = value.clone();
        }
    }
}

pub fn strip(request: &mut Value) {
    if let Some(object) = request.as_object_mut() {
        object.remove("speaks_for");
        object.remove("notice");
    }
}

/// A notice can address an existing session, but it cannot open one.
pub fn strip_creating_send(request: &mut Value) {
    strip_creating_marks(request);
    normalize_send(request);
}

pub(crate) fn strip_creating_marks(request: &mut Value) {
    if let Some(object) = request.as_object_mut() {
        for field in ["notice", "keep", "speaks_for", ALTERNATE, AUTHOR, USER_TURN] {
            object.remove(field);
        }
    }
}

pub fn refused_field(error: &ErrorBody) -> Option<&str> {
    if error.code != "invalid_params" && error.code != "send_id_reuse" {
        return None;
    }
    let field = error.detail.as_ref()?["field"].as_str()?;
    if error.code == "send_id_reuse" {
        return matches!(field, "notice" | "speaks_for").then_some(field);
    }
    matches!(field, "notice" | "speaks_for" | "speaks_for.agent_id").then_some(field)
}

pub fn both_refused(first: ErrorBody, retry: ErrorBody) -> ErrorBody {
    ErrorBody::new(
        "invalid_params",
        "the runner refused this send both with its message mark and without it, so it wasn't delivered; both refusals are in detail",
    )
    .with_detail(json!({"first_refusal": first, "retry_refusal": retry}))
}

fn normalize_send(request: &mut Value) {
    // Broca checks whether keep, yield, and sender yields are present, even
    // when false. False has no effect, so omit it at the shared serializer.
    for field in ["keep", "yield"] {
        if request[field] == false {
            request.as_object_mut().expect("send params").remove(field);
        }
    }
    if let Some(senders) = request
        .get_mut("plan")
        .and_then(|plan| plan.get_mut("senders"))
        .and_then(Value::as_array_mut)
    {
        for sender in senders {
            if sender["yields"] == false {
                sender
                    .as_object_mut()
                    .expect("plan sender")
                    .remove("yields");
            }
        }
    }
}

/// A mark refusal writes nothing, including the send id. Try once with the mark
/// flipped between present and absent: this may match an already-admitted send after
/// reconnecting to a runner whose declaration changed. Never flip twice.
pub async fn send_with_fallback<T, E, F, Fut>(
    path: &str,
    mut request: Value,
    field: impl Fn(&E) -> Option<&str>,
    both_refused: impl FnOnce(E, E) -> E,
    mut send: F,
) -> Result<T, E>
where
    F: FnMut(Value) -> Fut,
    Fut: std::future::Future<Output = Result<T, E>>,
{
    normalize_send(&mut request);
    let marked = request
        .as_object_mut()
        .and_then(|object| object.remove(ALTERNATE));
    let has_marks = request.get("speaks_for").is_some() || request.get("notice").is_some();
    let alternate = if has_marks {
        Some(json!({}))
    } else {
        marked.filter(|marks| marks != &json!({}))
    };
    let result = send(request.clone()).await;
    let (first, alternate) = match (result, alternate) {
        (Err(first), Some(alternate)) => (first, alternate),
        (result, _) => return result,
    };
    if let Some(refused_field) = field(&first) {
        tracing::error!(
            field = refused_field,
            send_path = path,
            send_id = request["send_id"].as_str().unwrap_or_default(),
            "core sent a refused message mark; trying the other declaration projection once"
        );
        strip(&mut request);
        request
            .as_object_mut()
            .expect("send params")
            .extend(alternate.as_object().expect("mark projection").clone());
        return match send(request).await {
            Err(retry) => Err(both_refused(first, retry)),
            other => other,
        };
    }
    Err(first)
}
