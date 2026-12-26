//! The `review` agent tool, served by core as a tool provider and granted to
//! heads by [`super::REVIEW_CAPABILITY`]. The caller is always the live head
//! behind the attested route, never an argument; a head acts only on reviews
//! it is party to. Workers get no review tool.
//!
//! `request` is prepared here and filed by the module's tool handler, which
//! records the ask through the same `ask.record` path the `ask` tool uses.

use std::path::Path;

use base64::Engine;
use prefrontal_core_store::agent_registry::ResolveSessionAgent;
use prefrontal_core_store::reviews::{
    CreateReviewInput, RespondInput, ReviewListFilter, ReviewParty, ReviewRecord, ReviewSnapshot,
    ReviewWrite, RoundInput, SendKey, SetStateInput,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use super::{cap, caps, check_diff_files, check_state, text, ReviewError};
use crate::inbox::tools::text as inbox_text;

pub const TOOL_NAME: &str = "review";

const ACTIONS: [&str; 4] = ["read", "reply", "round", "request"];

pub fn input_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["action"],
        "properties": {
            "action": {"type": "string", "enum": ACTIONS, "description": text::ARG_ACTION},
            "review": {"type": "string", "description": text::ARG_REVIEW},
            "offset": crate::tool_result_pages::offset_schema(),
            "note": {"type": "string", "description": text::ARG_NOTE},
            "text": {"type": "string", "description": text::ARG_TEXT},
            "state": {"type": "string", "description": text::ARG_STATE},
            "reason": {"type": "string", "description": text::ARG_REASON},
            "version": {"type": "string", "description": text::ARG_VERSION},
            "subject": {"type": "object", "description": text::ARG_SUBJECT},
            "options": {"type": "array", "items": {"type": "string"}, "description": text::ARG_OPTIONS},
            "default_decision": {"type": "string", "description": text::ARG_DEFAULT_DECISION},
        }
    })
}

/// The attested route a call arrived on, filled by the dispatcher from the
/// daemon-bound route context, never from the call's arguments.
#[derive(Clone, Copy, Debug)]
pub struct ReviewToolRoute<'a> {
    pub session: &'a str,
    /// The route's directory: a diff request's repository is found from it.
    pub directory: &'a str,
    pub project_id: Option<&'a str>,
    /// A tool route Broca opened for a worker it runs.
    pub worker_route: bool,
    /// The runner's key for this call. A runner that lost the reply sends the
    /// call again under the same key.
    pub call_key: Option<&'a str>,
}

/// A review request ready to file: the review to write and the `ask.record`
/// params of the ask that carries it.
#[derive(Clone, Debug, PartialEq)]
pub struct PreparedRequest {
    pub review: CreateReviewInput,
    pub ask_params: Value,
}

#[derive(Clone, Debug, PartialEq)]
pub enum ToolOutcome {
    /// The call's result. `push_review` names a review whose agent replied,
    /// so the user's apps get a push for it.
    Done {
        value: Value,
        push_review: Option<String>,
    },
    Request(Box<PreparedRequest>),
}

fn invalid_arguments(detail: Value) -> ReviewError {
    ReviewError {
        code: "invalid_arguments",
        message: inbox_text::INVALID_ARGUMENTS.to_string(),
        detail: Some(detail),
    }
}

/// The route must not be a worker route, and its session must resolve to
/// exactly one live head.
pub fn caller(
    store: &AlfonsoCoreStore,
    route: &ReviewToolRoute<'_>,
) -> Result<String, ReviewError> {
    if route.worker_route {
        return Err(ReviewError::new("worker_route", text::WORKER_ROUTE));
    }
    let agent = match store
        .resolve_live_agent_id_by_session_id(route.session)
        .map_err(|e| ReviewError::new("store_error", e.to_string()))?
    {
        ResolveSessionAgent::Live(agent) => agent,
        ResolveSessionAgent::NotFound => {
            return Err(ReviewError::new(
                "caller_not_found",
                inbox_text::CALLER_NOT_FOUND,
            ))
        }
        ResolveSessionAgent::Ambiguous => {
            return Err(ReviewError::new(
                "caller_ambiguous",
                inbox_text::CALLER_AMBIGUOUS,
            ))
        }
    };
    if store
        .inbox_is_live_head(&agent)
        .map_err(|e| ReviewError::new("store_error", e.to_string()))?
    {
        Ok(agent)
    } else {
        Err(ReviewError::new(
            "caller_not_head",
            inbox_text::CALLER_NOT_HEAD,
        ))
    }
}

fn arg<'a>(arguments: &'a Map<String, Value>, key: &str) -> Result<Option<&'a str>, ReviewError> {
    match arguments.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(invalid_arguments(json!({"argument": key}))),
    }
}

fn required<'a>(arguments: &'a Map<String, Value>, key: &str) -> Result<&'a str, ReviewError> {
    arg(arguments, key)?
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid_arguments(json!({"argument": key})))
}

/// The review, if it exists and the caller is party to it.
fn party_review(
    store: &AlfonsoCoreStore,
    caller: &str,
    review_id: &str,
) -> Result<ReviewRecord, ReviewError> {
    let review = store
        .review_get(review_id)
        .map_err(|e| ReviewError::new("store_error", e.to_string()))?
        .ok_or_else(|| ReviewError::new("review_not_found", text::review_not_found(review_id)))?;
    if review.agent_id != caller {
        return Err(ReviewError::new("not_party", text::not_party(review_id)));
    }
    Ok(review)
}

/// Serve one call. `review_id` mints the id of a requested review.
pub fn call(
    store: &AlfonsoCoreStore,
    route: &ReviewToolRoute<'_>,
    arguments: &Value,
    now: i64,
    review_id: impl FnOnce() -> String,
) -> Result<ToolOutcome, ReviewError> {
    let caller = caller(store, route)?;
    let mut arguments = match arguments {
        Value::Object(map) => map.clone(),
        Value::Null => Map::new(),
        _ => return Err(invalid_arguments(json!({}))),
    };
    // A requested review's ask is `ask_<review id>`, and that ask id is the one an
    // agent sees in its asks and in the apps, so accept it for the review too.
    if let Some(Value::String(id)) = arguments.get_mut("review") {
        if let Some(review_id) = id
            .strip_prefix("ask_")
            .filter(|rest| rest.starts_with("rv_"))
        {
            *id = review_id.to_string();
        }
    }
    let allowed = input_schema()["properties"]
        .as_object()
        .map(|properties| properties.keys().cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    if let Some(unknown) = arguments.keys().find(|key| !allowed.contains(key)) {
        return Err(invalid_arguments(json!({"argument": unknown})));
    }
    let action = required(&arguments, "action")?;
    let receipt = call_receipt(route, action, &arguments);
    // Look for an earlier run of this call first: the file or the range it read
    // may have changed since, and its note may have been reopened.
    if let Some(receipt) = &receipt {
        if let Some(write) = super::replay_only(store, receipt)? {
            return repeated(store, &caller, route, &arguments, receipt, &write, now);
        }
    }
    let outcome = match action {
        "read" => read(store, &caller, &arguments),
        "reply" => reply(store, &caller, route, &arguments, receipt.as_ref(), now),
        "round" => round(store, &caller, route, &arguments, receipt, now),
        "request" => request(store, &caller, route, &arguments, receipt, review_id(), now),
        _ => Err(invalid_arguments(json!({"argument": "action"}))),
    };
    if action == "round" {
        super::collect_snapshot_garbage(store);
    }
    outcome
}

/// The one receipt a writing call leaves for everything it writes. A call
/// without a key can't be recognized when it comes again, so it leaves none.
fn call_receipt(
    route: &ReviewToolRoute<'_>,
    action: &str,
    arguments: &Map<String, Value>,
) -> Option<SendKey> {
    let operation = match action {
        "reply" => "review.reply",
        "round" => super::OP_ROUND,
        "request" => "review.request",
        _ => return None,
    };
    let call_key = route.call_key.filter(|key| !key.is_empty())?;
    Some(SendKey {
        // Call keys are unique only within the session that makes the calls.
        sender: format!("session:{}", route.session),
        send_id: call_key.to_string(),
        operation,
        fingerprint: super::fingerprint(&Value::Object(arguments.clone())),
    })
}

/// Answer a call that already wrote. Nothing is written or pushed again, but
/// a review whose ask was never filed still gets its ask.
fn repeated(
    store: &AlfonsoCoreStore,
    caller: &str,
    route: &ReviewToolRoute<'_>,
    arguments: &Map<String, Value>,
    receipt: &SendKey,
    write: &ReviewWrite,
    now: i64,
) -> Result<ToolOutcome, ReviewError> {
    if let Some(note) = &write.note {
        let review = party_review(store, caller, &write.review_id)?;
        return Ok(done(reply_value(&review, note)?));
    }
    if receipt.operation == super::OP_ROUND {
        return Ok(done(
            json!({"review": write.review_id, "round": write.round}),
        ));
    }
    let review = party_review(store, caller, &write.review_id)?;
    let ask_id = format!("ask_{}", review.review_id);
    use prefrontal_core::ask::store::AskStore;
    if store.get(&ask_id).map_err(ReviewError::store)?.is_some() {
        return Ok(done(json!({"review": review.review_id, "ask": ask_id})));
    }
    // The first call ended between writing the review and filing its ask. The
    // ask gets the copy stored with the review, not the file as it is now.
    let snapshot = review
        .rounds
        .first()
        .and_then(|round| round.snapshot.clone());
    let attachment = stored_attachment(store, &review, snapshot.as_ref())?;
    let ask_params = request_ask_params(
        route,
        caller,
        &ask_id,
        &request_arguments(arguments)?,
        attachment,
    );
    Ok(ToolOutcome::Request(Box::new(PreparedRequest {
        // Carries the receipt, so writing it finds the stored review instead
        // of creating a second one.
        review: CreateReviewInput {
            attachment_source: None,
            file_computer: review.subject["computer"].as_str().map(str::to_string),
            file_path: review.subject["path"].as_str().map(str::to_string),
            version: review
                .rounds
                .first()
                .map(|round| round.version.clone())
                .unwrap_or_default(),
            review_id: Some(review.review_id),
            agent_id: review.agent_id,
            opened_by: review.opened_by,
            subject_kind: review.subject_kind,
            subject: review.subject,
            snapshot,
            notes: Vec::new(),
            send: Some(receipt.clone()),
            ask_request_id: Some(ask_id),
            notify_agent: false,
            now,
        },
        ask_params,
    })))
}

/// The result of a `reply` call: the note with its thread.
fn reply_value(review: &ReviewRecord, note: &str) -> Result<Value, ReviewError> {
    let record = review
        .notes
        .iter()
        .find(|record| record.note_id == note)
        .ok_or_else(|| {
            ReviewError::new(
                "note_not_found",
                text::note_not_found(&review.review_id, note),
            )
        })?;
    Ok(json!({"review": review.review_id, "note": super::note_view(record)}))
}

fn done(value: Value) -> ToolOutcome {
    ToolOutcome::Done {
        value,
        push_review: None,
    }
}

fn read(
    store: &AlfonsoCoreStore,
    caller: &str,
    arguments: &Map<String, Value>,
) -> Result<ToolOutcome, ReviewError> {
    match arg(arguments, "review")? {
        Some(review_id) => {
            let review = party_review(store, caller, review_id)?;
            Ok(done(super::review_view(store, &review, true)))
        }
        None => {
            let reviews = store
                .review_list(
                    &ReviewListFilter {
                        agent_id: Some(caller.to_string()),
                        open: Some(true),
                        ..ReviewListFilter::default()
                    },
                    200,
                )
                .map_err(|e| ReviewError::new("store_error", e.to_string()))?;
            Ok(done(json!({
                "reviews": reviews.iter().map(|review| json!({
                    "id": review.review_id,
                    "subject": review.subject,
                    "openNotes": review.open_notes,
                    "notes": review.notes,
                    "rounds": review.rounds,
                    "updatedAtMs": review.updated_at_ms,
                })).collect::<Vec<_>>(),
            })))
        }
    }
}

fn reply(
    store: &AlfonsoCoreStore,
    caller: &str,
    route: &ReviewToolRoute<'_>,
    arguments: &Map<String, Value>,
    receipt: Option<&SendKey>,
    now: i64,
) -> Result<ToolOutcome, ReviewError> {
    let review_id = required(arguments, "review")?;
    let note = required(arguments, "note")?;
    let answer = arg(arguments, "text")?.filter(|text| !text.trim().is_empty());
    let state = arg(arguments, "state")?;
    let reason = arg(arguments, "reason")?;
    if answer.is_none() && state.is_none() {
        return Err(invalid_arguments(json!({"argument": "text"})));
    }
    party_review(store, caller, review_id)?;
    if let Some(state) = state {
        check_state(state, reason)?;
    }
    if let Some(answer) = answer {
        cap("text", answer, caps::REPLY)?;
    }
    let agent = ReviewParty::agent(caller);
    let reply_input = answer.map(|answer| RespondInput {
        review_id: review_id.to_string(),
        note_id: note.to_string(),
        author: agent.clone(),
        text: answer.to_string(),
        send: None,
        notify_agent: false,
        now,
    });
    let state_input = state.map(|state| SetStateInput {
        review_id: review_id.to_string(),
        note_id: note.to_string(),
        by: agent.clone(),
        state: state.to_string(),
        reason: reason.map(str::to_string),
        send: None,
        notify_agent: false,
        now,
    });
    let write = store
        .review_agent_reply(reply_input.as_ref(), state_input.as_ref(), receipt)
        .map_err(ReviewError::write_store)?
        .map_err(|refusal| super::store_refusal(refusal, review_id, Some(note)))?;
    let review = party_review(store, caller, review_id)?;
    let mut value = reply_value(&review, note)?;
    if write.replayed {
        return Ok(done(value));
    }
    if let Some(ask_id) = review.attachment_ask_id() {
        use prefrontal_core::ask::store::AskStore;
        if let Ok(Some(ask)) = store.get(ask_id) {
            let authority = crate::artifacts_v2::caller_from_route(
                store,
                Some(route.session),
                route.project_id,
            );
            let refresh = crate::ask_attachment_refresh::refresh(
                store,
                ask_id,
                &ask.asker_session_id,
                authority,
                &[],
                now,
            );
            crate::ask_attachment_refresh::add_to_reply(&mut value, refresh);
        }
    }
    Ok(ToolOutcome::Done {
        value,
        push_review: answer.map(|_| review_id.to_string()),
    })
}

#[cfg(test)]
thread_local! {
    pub(crate) static BEFORE_ROUND_WRITE: std::cell::RefCell<Option<Box<dyn FnOnce()>>> = Default::default();
}

fn round(
    store: &AlfonsoCoreStore,
    caller: &str,
    route: &ReviewToolRoute<'_>,
    arguments: &Map<String, Value>,
    receipt: Option<SendKey>,
    now: i64,
) -> Result<ToolOutcome, ReviewError> {
    let review_id = required(arguments, "review")?;
    let version = required(arguments, "version")?;
    let review = party_review(store, caller, review_id)?;
    cap("version", version, 256)?;
    let authority = if review.attachment_ask_id().is_some() {
        crate::artifacts_v2::caller_from_route(store, Some(route.session), route.project_id)
            .map_err(|error| ReviewError::new(error.code, error.message))?
    } else {
        crate::artifacts_v2::ArtifactCaller {
            agent_id: caller.to_string(),
            project_id: route.project_id.map(str::to_string),
        }
    };
    let (prepared, refresh) = if review.subject_kind == "artifact" {
        crate::ask_attachment_refresh::prepare_review_attachment(
            store, &review, version, &authority,
        )
    } else {
        (None, Vec::new())
    };
    let write = (|| {
        let (mut input, attachment) = prepare_round_at(
            store,
            &review,
            version,
            now,
            None,
            &authority,
            prepared.as_ref().map(|copy| copy.artifact.as_str()),
        )?;
        input.send = receipt;
        #[cfg(test)]
        BEFORE_ROUND_WRITE.with(|hook| {
            if let Some(hook) = hook.borrow_mut().take() {
                hook();
            }
        });
        match (review.attachment_ask_id(), prepared.as_ref()) {
            (Some(ask), Some(copy)) => {
                store.review_round_with_refreshed_ask_artifact(&input, ask, &copy.previous)
            }
            (Some(ask), None) => {
                let artifact = attachment.as_deref().unwrap();
                let outcome = store.review_round_with_ask_artifact(&input, ask, artifact);
                // File and diff rounds create this artifact; artifact rounds reuse it.
                if review.subject_kind != "artifact"
                    && !matches!(&outcome, Ok(Ok(write)) if !write.replayed)
                {
                    let _ = store.release_unattached_artifact(artifact);
                    super::collect_snapshot_garbage(store);
                }
                outcome
            }
            (None, _) => store.review_round(&input),
        }
        .map_err(ReviewError::write_store)?
        .map_err(|refusal| super::store_refusal(refusal, review_id, None))
    })();
    if let Some(copy) = prepared {
        if write.as_ref().map_or(true, |write| write.replayed) {
            copy.release(store);
        }
        super::collect_snapshot_garbage(store);
    }
    let write = write?;
    let mut value = json!({"review": review_id, "round": write.round});
    crate::ask_attachment_refresh::add_to_reply(&mut value, refresh);
    Ok(done(value))
}

pub fn prepare_round(
    store: &AlfonsoCoreStore,
    review: &ReviewRecord,
    version: &str,
    now: i64,
    bytes: Option<&[u8]>,
    caller: &crate::artifacts_v2::ArtifactCaller,
) -> Result<(RoundInput, Option<String>), ReviewError> {
    prepare_round_at(store, review, version, now, bytes, caller, None)
}

fn prepare_round_at(
    store: &AlfonsoCoreStore,
    review: &ReviewRecord,
    version: &str,
    now: i64,
    bytes: Option<&[u8]>,
    caller: &crate::artifacts_v2::ArtifactCaller,
    replacement: Option<&str>,
) -> Result<(RoundInput, Option<String>), ReviewError> {
    let mut round_review = review.clone();
    let current_attachment = if review.subject_kind == "artifact" {
        if let Some(ask) = review.attachment_ask_id() {
            let artifact = match replacement {
                Some(artifact) => artifact.to_string(),
                None => store
                    .review_current_ask_artifact(review)
                    .map_err(ReviewError::store)?
                    .ok_or_else(super::attachment_digest_mismatch)?,
            };
            round_review.subject["artifact"] = json!(artifact);
            if replacement.is_none() {
                let revision = store
                    .ask_artifact_source_revision(ask, &artifact)
                    .map_err(ReviewError::store)?
                    .and_then(|(revision, _)| revision);
                round_review.subject["askRevision"] = json!(revision);
            }
            Some(artifact)
        } else {
            None
        }
    } else {
        None
    };
    let snapshot = super::new_version_with_file_bytes(store, &round_review, version, bytes)
        .map_err(|error| {
            if error.code == "invalid_version" {
                invalid_arguments(json!({"argument": "version"}))
            } else {
                error
            }
        })?;
    let input = RoundInput {
        review_id: review.review_id.clone(),
        version: version.to_string(),
        sender: ReviewParty::agent(&review.agent_id),
        subject: super::subject_at(&round_review, version),
        snapshot,
        notes: Vec::new(),
        send: None,
        notify_agent: false,
        now,
    };
    let attachment = match review.attachment_ask_id() {
        Some(_) if current_attachment.is_some() => current_attachment,
        Some(ask) => {
            crate::artifacts_v2::cache_ask_attachment_sha256(store, ask)
                .map_err(|error| ReviewError::new(error.code, error.message))?;
            let attachment = round_attachment(store, &review, input.snapshot.as_ref(), caller)?;
            Some(attachment)
        }
        None => None,
    };
    Ok((input, attachment))
}

/// An ask attachment made from a review's stored copy of its subject.
fn stored_attachment(
    store: &AlfonsoCoreStore,
    review: &ReviewRecord,
    snapshot: Option<&ReviewSnapshot>,
) -> Result<Value, ReviewError> {
    let missing = || {
        ReviewError::new(
            "review_subject_unavailable",
            "Core has no stored copy of this review's subject, so it can't attach the new round. Nothing was changed. Check that the reviewed file or diff still exists, then send the round again.",
        )
    };
    let Some(ReviewSnapshot::Stored { artifact_id, .. }) = snapshot else {
        return Err(missing());
    };
    let bytes = crate::artifacts_v2::read_core_file(store, artifact_id).map_err(|_| missing())?;
    match review.subject_kind.as_str() {
        "file" => Ok(file_attachment(
            review.subject["path"].as_str().unwrap_or_default(),
            &bytes,
        )),
        "diff" => {
            let snapshot = super::DiffSnapshot {
                value: serde_json::from_slice(&bytes).map_err(|_| missing())?,
            };
            let files = review.subject["files"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            Ok(diff_attachment(&snapshot, &files))
        }
        _ => Err(missing()),
    }
}

fn round_attachment(
    store: &AlfonsoCoreStore,
    review: &ReviewRecord,
    snapshot: Option<&ReviewSnapshot>,
    caller: &crate::artifacts_v2::ArtifactCaller,
) -> Result<String, ReviewError> {
    let attachment = stored_attachment(store, review, snapshot)?;
    let content_b64 = attachment["contentB64"].as_str().unwrap().to_string();
    let byte_count = base64::engine::general_purpose::STANDARD
        .decode(&content_b64)
        .expect("review attachments encode captured bytes")
        .len() as i64;
    if byte_count > prefrontal_core_store::ASK_ATTACHMENTS_MAX_BYTES {
        return Err(ReviewError::new(
            "attachment_too_large",
            "The reviewed file or diff is larger than the 256 KiB an ask can attach, so this round wasn't recorded. Nothing was changed. Review a smaller file or a narrower diff.",
        ));
    }
    let title = review
        .attachment_ask_id()
        .map(|ask| store.ask_artifact_pointers(ask))
        .transpose()
        .map_err(|error| ReviewError::new("store_error", error.to_string()))?
        .and_then(|pointers| pointers.into_iter().next())
        .map(|pointer| pointer.title)
        .unwrap_or_else(|| attachment["title"].as_str().unwrap_or_default().to_string());
    let params = json!({"kind": "file", "title": title, "mime": attachment["mime"],
        "size": byte_count, "bytes_b64": content_b64});
    let artifact = if review.subject_kind == "file" {
        crate::artifacts_v2::create_from_read_path(
            params,
            store,
            caller,
            Path::new(review.subject["path"].as_str().unwrap_or_default()),
        )
    } else {
        crate::artifacts_v2::dispatch(crate::artifacts_v2::OP_CREATE, params, store, caller)
    }
    .map_err(|error| ReviewError::new(error.code, error.message))?;
    Ok(artifact["artifact_id"].as_str().unwrap().to_string())
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn inline_attachment(title: &str, mime: &str, bytes: &[u8]) -> Value {
    json!({
        "title": title,
        "mime": mime,
        "contentB64": base64::engine::general_purpose::STANDARD.encode(bytes),
    })
}

fn file_attachment(path: &str, bytes: &[u8]) -> Value {
    let path = Path::new(path);
    let title = path.file_name().unwrap_or_default().to_string_lossy();
    let mime = if path
        .extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| extension.eq_ignore_ascii_case("md"))
    {
        "text/markdown"
    } else {
        crate::artifacts_v2::text_mime_for_path(path).unwrap_or_else(|| {
            if !bytes.contains(&0) && std::str::from_utf8(bytes).is_ok() {
                "text/plain"
            } else {
                "application/octet-stream"
            }
        })
    };
    inline_attachment(&title, mime, bytes)
}

fn diff_attachment(snapshot: &super::DiffSnapshot, files: &[Value]) -> Value {
    let repository = snapshot.value["repository"].as_str().unwrap_or_default();
    let mut diff = String::new();
    for file in snapshot.value["files"].as_array().into_iter().flatten() {
        let path = file["path"].as_str().unwrap_or_default();
        if !files.is_empty()
            && !files.iter().any(|entry| {
                entry["path"].as_str().is_some_and(|listed| {
                    listed == path || Path::new(listed) == Path::new(repository).join(path)
                })
            })
        {
            continue;
        }
        let old_path = file["oldPath"].as_str().unwrap_or(path);
        let before = if file["status"] == "added" {
            "/dev/null".to_string()
        } else {
            format!("a/{old_path}")
        };
        let after = if file["status"] == "deleted" {
            "/dev/null".to_string()
        } else {
            format!("b/{path}")
        };
        // The stored snapshot owns the reviewed hunks; never read git again
        // when making the ask's copy of the diff.
        diff.push_str(&format!(
            "diff --git a/{old_path} b/{path}\n--- {before}\n+++ {after}\n{}",
            file["hunks"].as_str().unwrap_or_default()
        ));
        if !diff.ends_with('\n') {
            diff.push('\n');
        }
    }
    let title = format!(
        "{}..{}.diff",
        snapshot.value["base"].as_str().unwrap_or_default(),
        snapshot.value["head"].as_str().unwrap_or_default()
    );
    inline_attachment(&title, "text/x-diff", diff.as_bytes())
}

/// A request's question, subject, options and default decision.
type RequestArguments<'a> = (&'a str, &'a Value, Vec<String>, String);

fn request_arguments(arguments: &Map<String, Value>) -> Result<RequestArguments<'_>, ReviewError> {
    let question = required(arguments, "text")?;
    let subject = arguments
        .get("subject")
        .filter(|subject| subject.is_object())
        .ok_or_else(|| ReviewError::new("invalid_subject", text::INVALID_SUBJECT))?;
    let options: Vec<String> = match arguments.get("options") {
        None | Some(Value::Null) => text::DEFAULT_OPTIONS
            .iter()
            .map(|o| o.to_string())
            .collect(),
        Some(Value::Array(options)) if !options.is_empty() => options
            .iter()
            .map(|option| {
                option
                    .as_str()
                    .filter(|option| !option.trim().is_empty())
                    .map(str::to_string)
                    .ok_or_else(|| invalid_arguments(json!({"argument": "options"})))
            })
            .collect::<Result<_, _>>()?,
        Some(_) => return Err(invalid_arguments(json!({"argument": "options"}))),
    };
    let default_decision = match arg(arguments, "default_decision")? {
        Some(choice) if options.iter().any(|option| option == choice) => choice.to_string(),
        Some(_) => return Err(ReviewError::new("invalid_default", text::INVALID_DEFAULT)),
        None => options.last().cloned().expect("options are never empty"),
    };
    cap("text", question, caps::NOTE_TEXT)?;
    Ok((question, subject, options, default_decision))
}

pub fn validate_probe(arguments: &Value) -> Result<(), ReviewError> {
    let arguments = arguments
        .as_object()
        .ok_or_else(|| invalid_arguments(json!({})))?;
    match required(arguments, "action")? {
        "request" => {
            let (_, subject, _, _) = request_arguments(arguments)?;
            let bad = || ReviewError::new("invalid_subject", text::INVALID_SUBJECT);
            match subject["kind"].as_str() {
                Some("file") => {
                    let path = subject["path"]
                        .as_str()
                        .filter(|path| Path::new(path).is_absolute())
                        .ok_or_else(bad)?;
                    cap("path", path, caps::PATH)?;
                }
                Some("diff") => {
                    for field in ["base", "head"] {
                        subject[field]
                            .as_str()
                            .filter(|value| !value.is_empty())
                            .ok_or_else(bad)?;
                    }
                    check_diff_files(&subject["files"])?;
                }
                _ => return Err(bad()),
            }
        }
        "reply" | "round" => {
            required(arguments, "review")?;
        }
        "read" => {}
        _ => return Err(invalid_arguments(json!({"argument":"action"}))),
    }
    Ok(())
}

/// Read the file a request names. Its ask carries the whole file, so one that
/// is over an ask's limit is refused here, before anything is hashed, stored
/// or encoded; a log of several gigabytes would otherwise fill the memory first.
fn read_attachable_file(path: &str) -> Result<Vec<u8>, ReviewError> {
    use std::io::Read;
    let unreadable = || ReviewError::new("file_unreadable", text::file_unreadable(path));
    let limit = prefrontal_core_store::ASK_ATTACHMENTS_MAX_BYTES as u64;
    let file = crate::ask_attachment_refresh::open_source(path).map_err(|_| unreadable())?;
    let length = file.metadata().map_err(|_| unreadable())?.len();
    if length <= limit {
        // The file can grow after its length was read; one byte more than the
        // limit is enough to notice.
        let mut bytes = Vec::with_capacity(length as usize);
        file.take(limit + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| unreadable())?;
        if bytes.len() as u64 <= limit {
            return Ok(bytes);
        }
    }
    // The words `ask.record` refuses the same file with.
    Err(ReviewError::new(
        "attachment_too_large",
        format!("ask attachments exceed the total limit of {limit} raw bytes"),
    ))
}

/// The `ask.record` params of the ask that carries a requested review.
fn request_ask_params(
    route: &ReviewToolRoute<'_>,
    caller: &str,
    ask_id: &str,
    (question, _, options, default_decision): &RequestArguments<'_>,
    attachment: Value,
) -> Value {
    json!({
        "requestID": ask_id,
        "recipientKind": "user",
        "askerSessionID": route.session,
        "callerDirectory": route.directory,
        "question": question,
        "options": options.iter().map(|label| json!({"label": label})).collect::<Vec<_>>(),
        "defaultDecision": default_decision,
        "__ask_head_agent_id": caller,
        "attachments": [attachment],
    })
}

fn request(
    store: &AlfonsoCoreStore,
    caller: &str,
    route: &ReviewToolRoute<'_>,
    arguments: &Map<String, Value>,
    receipt: Option<SendKey>,
    review_id: String,
    now: i64,
) -> Result<ToolOutcome, ReviewError> {
    let requested = request_arguments(arguments)?;
    let subject = requested.1;
    let bad_subject = || ReviewError::new("invalid_subject", text::INVALID_SUBJECT);
    let (kind, stored_subject, version, file, snapshot, attachment) = match subject["kind"].as_str()
    {
        Some("file") => {
            let path = subject["path"].as_str().ok_or_else(bad_subject)?;
            if !Path::new(path).is_absolute() {
                return Err(bad_subject());
            }
            cap("path", path, caps::PATH)?;
            let bytes = read_attachable_file(path)?;
            let sha = sha256_hex(&bytes);
            #[cfg(test)]
            super::snapshots::after_file_hash(path);
            let computer = super::local_computer(store)?;
            let project_root =
                crate::delivery_review::range_snapshot::repository_root(Path::new(route.directory))
                    .unwrap_or_else(|| route.directory.to_string());
            (
                "file",
                json!({"kind": "file", "computer": computer, "projectRoot": project_root,
                    "path": path, "sha256": sha}),
                sha.clone(),
                Some((computer, path.to_string())),
                Some(super::snapshots::file_bytes(store, caller, &bytes, &sha)?),
                file_attachment(path, &bytes),
            )
        }
        Some("diff") => {
            let base = subject["base"]
                .as_str()
                .filter(|b| !b.is_empty())
                .ok_or_else(bad_subject)?;
            let head = subject["head"]
                .as_str()
                .filter(|h| !h.is_empty())
                .ok_or_else(bad_subject)?;
            let files = check_diff_files(&subject["files"]).map_err(|error| {
                if error.code == "too_large" {
                    error
                } else {
                    bad_subject()
                }
            })?;
            let repository =
                crate::delivery_review::range_snapshot::repository_root(Path::new(route.directory))
                    .ok_or_else(|| {
                        ReviewError::new("diff_range_unknown", text::diff_range_unknown(base, head))
                    })?;
            let snapshot = super::read_diff_snapshot(&repository, base, head, &files)?;
            (
                "diff",
                json!({"kind": "diff", "repository": repository, "base": base, "head": head,
                    "files": files}),
                head.to_string(),
                None,
                Some(super::store_snapshot(store, caller, &snapshot)?),
                diff_attachment(&snapshot, &files),
            )
        }
        _ => return Err(bad_subject()),
    };
    let ask_id = format!("ask_{review_id}");
    let review = CreateReviewInput {
        attachment_source: None,
        review_id: Some(review_id),
        agent_id: caller.to_string(),
        opened_by: ReviewParty::agent(caller),
        subject_kind: kind.to_string(),
        subject: stored_subject,
        file_computer: file.as_ref().map(|(computer, _)| computer.clone()),
        file_path: file.map(|(_, path)| path),
        version,
        snapshot,
        notes: Vec::new(),
        send: receipt,
        ask_request_id: Some(ask_id.clone()),
        notify_agent: false,
        now,
    };
    let ask_params = request_ask_params(route, caller, &ask_id, &requested, attachment);
    Ok(ToolOutcome::Request(Box::new(PreparedRequest {
        review,
        ask_params,
    })))
}
