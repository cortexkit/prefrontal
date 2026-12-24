use super::*;
use prefrontal_core::ask::form::{sort_form_errors, validate_form, AskForm, FormError};
use prefrontal_core_module::ask_attachment_refresh::{refresh_with_failure_notes, FailureNotes};
use prefrontal_core_module::head_directory::HeadDirectory;
mod answer;
use answer::require_answer_authority;
mod operations;
mod photo_response;
mod record_purpose;
use answer::{persist_result_to_json, record_answer_activity_after_commit};
pub use operations::operations;
use photo_response::photo_response;
use prefrontal_campaign::spec::runtime::owner_loop_veto_notice;

/// Shared by the missing and not-yours cases, so a reply never shows which.
pub(crate) const ASK_NOT_VISIBLE: &str =
    "No ask with this id is yours to read. A Fonso reads only the asks it filed or that were routed to it; if another Fonso filed this one, ask that Fonso to send you the answer with `attest`. Asks to the person are kept; your other answered asks are deleted 30 days after they close.";

fn insert_image_dimensions(
    response: &mut Value,
    dimensions: Option<prefrontal_core_store::ImageDimensions>,
) {
    if let Some(size) = dimensions {
        response["width"] = json!(size.width);
        response["height"] = json!(size.height);
    }
}

/// Optional string param (absent/empty -> None), for the nullable owner/parent
/// scoping args whose TS signature is `(x?: string)`.
fn opt_string(params: &Value, key: &str) -> Option<String> {
    params
        .get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

/// The bounded list view for a verified head's ask tool. Phone snapshots and
/// internal consumers keep the full, oldest-first management read.
pub fn list_head_asks(
    store: &SharedStore,
    scope: prefrontal_core_store::AskListScope<'_>,
    state: &str,
    after: Option<&prefrontal_core_store::AskListKey>,
) -> Result<prefrontal_core_store::AskListPage, OpError> {
    if !matches!(state, "open" | "answered" | "all") {
        return Err(invalid("state must be open, answered, or all"));
    }
    store
        .list_ask_summary_page(scope, state, after)
        .map_err(|e| store_err(e.to_string()))
}

const USER_ASK_QUESTION_MAX_SCALARS: usize = 240;

fn validate_user_ask_question(question: &str) -> Result<(), OpError> {
    let length = question.chars().count();
    if length > USER_ASK_QUESTION_MAX_SCALARS {
        return Err(OpError { detail: None, code: "question_too_long".into(),
        message: format!(
            "question is {length} Unicode scalar values; limit is {USER_ASK_QUESTION_MAX_SCALARS}. Keep the question to one sentence, and move drafts, quotes and evidence into an attachment (preferred) or context."
        ),
        retry_after_ms: None, });
    }
    Ok(())
}

const ASK_ATTACHMENTS_MAX_BYTES: i64 = prefrontal_core_store::ASK_ATTACHMENTS_MAX_BYTES;

/// An attachment that names an upload already committed through the
/// `attachment.*` operations; it becomes an artifact when the ask is written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StagedAskAttachment {
    pub(crate) attachment_id: String,
    pub(crate) title: String,
    pub(crate) mime: String,
}

/// The `attachments` field of an ask request, split by how each entry
/// supplies its bytes. Inline entries keep the caller's base64 string as is.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct ParsedAskAttachments {
    pub(crate) inline: Vec<AskAttachment>,
    pub(crate) staged: Vec<StagedAskAttachment>,
}

/// The ways the two ask entry points (the `ask.*` management operations and
/// the ask ToolProvider tool) have always differed when reading the same
/// `attachments` field. Everything else about an entry is read identically.
#[derive(Debug, Clone, Copy)]
pub(crate) struct AskAttachmentRules {
    /// Read `"attachments": null` as if the field were absent.
    pub(crate) null_is_absent: bool,
    /// Refuse a second entry that names the same staged upload, since one
    /// upload becomes one artifact and cannot be associated twice.
    pub(crate) refuse_duplicate_staged: bool,
    /// Refuse as soon as the inline raw bytes read so far exceed this total.
    /// Without it the caller checks the total after parsing.
    pub(crate) inline_total_cap: Option<i64>,
}

/// The rules the `ask.*` management operations read attachments with.
const MANAGEMENT_ATTACHMENT_RULES: AskAttachmentRules = AskAttachmentRules {
    null_is_absent: true,
    refuse_duplicate_staged: false,
    inline_total_cap: None,
};

/// Why an ask request's `attachments` or `artifact_ids` field was refused.
/// `Display` gives the sentence the caller sees.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AskAttachmentError {
    NotArray,
    NotObject,
    MissingTitle,
    MissingMime,
    AttachmentIdNotString { title: String },
    BothSources { title: String },
    DuplicateStaged { attachment_id: String },
    MissingContent { title: String },
    InvalidBase64 { title: String },
    TooLarge { title: String },
    TotalExceeded { limit: i64 },
    ArtifactIdsNotArray,
    ArtifactIdNotString,
    ArtifactIdGrammar { artifact_id: String },
    DuplicateArtifact { artifact_id: String },
}

impl std::fmt::Display for AskAttachmentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotArray => f.write_str("attachments must be an array"),
            Self::NotObject => f.write_str("each attachment must be an object"),
            Self::MissingTitle => f.write_str("attachment title must not be empty"),
            Self::MissingMime => f.write_str("attachment mime must not be empty"),
            Self::AttachmentIdNotString { title } => {
                write!(f, "attachment '{title}' attachment_id must be a string")
            }
            Self::BothSources { title } => write!(
                f,
                "attachment '{title}' must provide exactly one of attachment_id or contentB64"
            ),
            Self::DuplicateStaged { attachment_id } => write!(
                f,
                "attachment {attachment_id} failed the duplicate-association check"
            ),
            Self::MissingContent { title } => {
                write!(f, "attachment '{title}' requires contentB64")
            }
            Self::InvalidBase64 { title } => {
                write!(f, "attachment '{title}' contentB64 is invalid base64")
            }
            Self::TooLarge { title } => write!(f, "attachment '{title}' is too large"),
            Self::TotalExceeded { limit } => write!(
                f,
                "ask attachments exceed the total limit of {limit} raw bytes"
            ),
            Self::ArtifactIdsNotArray => f.write_str("artifact_ids must be an array"),
            Self::ArtifactIdNotString => f.write_str("artifact_ids entries must be strings"),
            Self::ArtifactIdGrammar { artifact_id } => write!(
                f,
                "artifact {artifact_id:?} failed the artifact-id grammar check"
            ),
            Self::DuplicateArtifact { artifact_id } => write!(
                f,
                "artifact {artifact_id} failed the duplicate-association check"
            ),
        }
    }
}

/// The management operations' error code for a refused attachment field.
fn attachment_parse_err(error: AskAttachmentError) -> OpError {
    match error {
        AskAttachmentError::TooLarge { .. } | AskAttachmentError::TotalExceeded { .. } => {
            attachment_limit_error(error.to_string())
        }
        AskAttachmentError::ArtifactIdGrammar { .. } => OpError {
            detail: None,
            code: "artifact_id_invalid",
            message: error.to_string(),
            retry_after_ms: None,
        },
        _ => invalid(error.to_string()),
    }
}

/// Input length of one validation chunk: a multiple of four, so every chunk
/// but the last is a run of whole base64 groups that decodes on its own.
const BASE64_VALIDATE_CHUNK: usize = 4096;

/// The decoded length of `content_b64` if the standard base64 engine accepts
/// it, or `None` if it refuses it. The text is decoded a chunk at a time into
/// one small reused buffer, so validating an inline attachment never holds a
/// second full-size copy of its bytes.
pub(crate) fn standard_base64_decoded_len(content_b64: &str) -> Option<usize> {
    let engine = &base64::engine::general_purpose::STANDARD;
    let mut scratch = [0_u8; BASE64_VALIDATE_CHUNK / 4 * 3];
    let mut chunks = content_b64
        .as_bytes()
        .chunks(BASE64_VALIDATE_CHUNK)
        .peekable();
    let mut total = 0_usize;
    while let Some(chunk) = chunks.next() {
        // A whole-string decode accepts `=` only at the very end. A chunk
        // that ends in padding would decode on its own, so padding in any
        // chunk but the last is refused here.
        if chunks.peek().is_some() && chunk.contains(&b'=') {
            return None;
        }
        total += engine.decode_slice(chunk, &mut scratch).ok()?;
    }
    Some(total)
}

/// Read an ask request's `attachments` field. Both ask entry points call
/// this; `rules` holds the few ways they differ.
///
/// An inline entry's `contentB64` is validated as standard padded base64 and
/// retained in the parsed value exactly as sent, before artifact creation.
/// The standard engine accepts only the canonical encoding of a byte string,
/// so decoding and re-encoding preserves the string.
pub(crate) fn parse_ask_attachments(
    value: Option<&Value>,
    rules: AskAttachmentRules,
) -> Result<ParsedAskAttachments, AskAttachmentError> {
    let mut parsed = ParsedAskAttachments::default();
    let Some(value) = value else {
        return Ok(parsed);
    };
    if value.is_null() && rules.null_is_absent {
        return Ok(parsed);
    }
    let inputs = value.as_array().ok_or(AskAttachmentError::NotArray)?;
    let mut inline_total = 0_i64;
    let mut staged_ids = std::collections::HashSet::new();
    for input in inputs {
        let object = input.as_object().ok_or(AskAttachmentError::NotObject)?;
        let title = object
            .get("title")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or(AskAttachmentError::MissingTitle)?;
        let mime = object
            .get("mime")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .ok_or(AskAttachmentError::MissingMime)?;
        if let Some(attachment_id) = object.get("attachment_id") {
            let attachment_id = attachment_id.as_str().ok_or_else(|| {
                AskAttachmentError::AttachmentIdNotString {
                    title: title.to_string(),
                }
            })?;
            if object.contains_key("contentB64") || object.contains_key("content_b64") {
                return Err(AskAttachmentError::BothSources {
                    title: title.to_string(),
                });
            }
            if rules.refuse_duplicate_staged && !staged_ids.insert(attachment_id.to_string()) {
                return Err(AskAttachmentError::DuplicateStaged {
                    attachment_id: attachment_id.to_string(),
                });
            }
            parsed.staged.push(StagedAskAttachment {
                attachment_id: attachment_id.to_string(),
                title: title.to_string(),
                mime: mime.to_string(),
            });
            continue;
        }
        let content_b64 = object
            .get("contentB64")
            .or_else(|| object.get("content_b64"))
            .and_then(Value::as_str)
            .ok_or_else(|| AskAttachmentError::MissingContent {
                title: title.to_string(),
            })?;
        let decoded_len = standard_base64_decoded_len(content_b64).ok_or_else(|| {
            AskAttachmentError::InvalidBase64 {
                title: title.to_string(),
            }
        })?;
        let byte_count = i64::try_from(decoded_len).map_err(|_| AskAttachmentError::TooLarge {
            title: title.to_string(),
        })?;
        if let Some(limit) = rules.inline_total_cap {
            inline_total = inline_total.saturating_add(byte_count);
            if inline_total > limit {
                return Err(AskAttachmentError::TotalExceeded { limit });
            }
        }
        parsed.inline.push(AskAttachment {
            title: title.to_string(),
            mime: mime.to_string(),
            content_b64: content_b64.to_string(),
            byte_count,
        });
    }
    Ok(parsed)
}

/// Read an ask request's `artifact_ids` field: an array of distinct,
/// well-formed artifact ids. Both ask entry points read it the same way.
pub(crate) fn parse_ask_artifact_ids(
    value: Option<&Value>,
) -> Result<Vec<String>, AskAttachmentError> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let values = value
        .as_array()
        .ok_or(AskAttachmentError::ArtifactIdsNotArray)?;
    let mut seen = std::collections::HashSet::new();
    let mut ids = Vec::with_capacity(values.len());
    for value in values {
        let artifact_id = value
            .as_str()
            .ok_or(AskAttachmentError::ArtifactIdNotString)?;
        if !prefrontal_core_store::valid_artifact_id(artifact_id) {
            return Err(AskAttachmentError::ArtifactIdGrammar {
                artifact_id: artifact_id.to_string(),
            });
        }
        if !seen.insert(artifact_id.to_string()) {
            return Err(AskAttachmentError::DuplicateArtifact {
                artifact_id: artifact_id.to_string(),
            });
        }
        ids.push(artifact_id.to_string());
    }
    Ok(ids)
}

pub(super) struct ArtifactRoute<'a> {
    /// Only core's review request supplies a path for its captured subject bytes.
    pub(super) source_path: Option<&'a Path>,
    pub(super) principal: Option<&'a str>,
    pub(super) project_id: Option<&'a str>,
}

#[derive(Default)]
pub(crate) struct AskDispatchContext<'a> {
    pub(crate) observed: Option<&'a crate::work_tool_runtime::ask_wake::ObservedAskWake>,
    pub(crate) caller_head_agent: Option<&'a str>,
    pub(crate) filing_head: Option<&'a prefrontal_core_store::FilingHead>,
}

fn attachment_limit_error(message: impl Into<String>) -> OpError {
    OpError {
        detail: None,
        code: "attachment_too_large",
        message: message.into(),
        retry_after_ms: None,
    }
}

/// A store refusal keeps its own code and plain sentence on the wire; only a
/// real storage failure is reported as `store_error`.
fn ask_write_err(error: prefrontal_core_store::AskWriteError) -> OpError {
    match error {
        prefrontal_core_store::AskWriteError::Refused(refusal) => OpError {
            detail: None,
            code: refusal.code,
            message: refusal.to_string(),
            retry_after_ms: None,
        },
        prefrontal_core_store::AskWriteError::Store(error) => store_err(error.to_string()),
    }
}

/// Top-level keys of a one-question ask, in core op spelling. A call that
/// also carries a form key (`title` or `questions`) sends both shapes.
const SINGLE_SHAPE_KEYS: [&str; 4] = ["question", "options", "recommended", "defaultDecision"];

/// A param counts as sent only when it is present and not null, matching
/// how the update merge treats null as absent.
fn sent_param<'a>(params: &'a Value, key: &str) -> Option<&'a Value> {
    params.get(key).filter(|value| !value.is_null())
}

fn sends_form_shape(params: &Value) -> bool {
    sent_param(params, "title").is_some() || sent_param(params, "questions").is_some()
}

fn sends_single_shape(params: &Value) -> bool {
    SINGLE_SHAPE_KEYS
        .iter()
        .any(|key| sent_param(params, key).is_some())
}

fn mixed_input_errors(params: &Value) -> Vec<FormError> {
    SINGLE_SHAPE_KEYS
        .iter()
        .filter(|key| sent_param(params, key).is_some())
        .map(|key| FormError {
            question_id: None,
            option_id: None,
            field: (*key).to_string(),
            reason: "mixed_input".to_string(),
        })
        .collect()
}

/// Validate a form patch on the caller's raw params against the stored form,
/// as the store will: earlier rounds are fixed, the open round may be
/// replaced, and an absent title or questions keeps the stored value.
fn form_patch_errors(stored: Option<&AskForm>, params: &Value) -> Vec<FormError> {
    let sent_title = sent_param(params, "title").cloned();
    let sent_questions = sent_param(params, "questions").cloned();
    let result = match stored {
        Some(form) => {
            let current = form
                .rounds
                .iter()
                .find(|round| round.round == form.round)
                .map(|round| round.questions.clone())
                .unwrap_or_default();
            let earlier = form
                .rounds
                .iter()
                .filter(|round| round.round != form.round)
                .flat_map(|round| round.questions.clone())
                .collect::<Vec<_>>();
            let title = sent_title.unwrap_or_else(|| json!(form.title));
            let questions = sent_questions.unwrap_or_else(|| json!(current));
            let limit = if form.round == 1 { 6 } else { 3 };
            validate_form(Some(&title), &questions, &earlier, &current, limit)
        }
        None => match sent_questions {
            Some(questions) => validate_form(sent_title.as_ref(), &questions, &[], &[], 6),
            None => Ok(Vec::new()),
        },
    };
    result.err().unwrap_or_default()
}

fn invalid_form_reply(mut errors: Vec<FormError>) -> Value {
    sort_form_errors(&mut errors);
    json!({ "ok": false, "code": "invalid_form", "errors": errors })
}

fn ask_refusal_reply(code: &str, error: impl Into<String>) -> Value {
    json!({ "ok": false, "code": code, "error": error.into() })
}

/// Form refusals reach the caller as a reply that carries the code and
/// every listed error, so the model can correct the call. Any other refusal
/// keeps the error frame one-question asks get today.
fn form_write_reply(error: prefrontal_core_store::AskWriteError) -> Result<Value, OpError> {
    if let prefrontal_core_store::AskWriteError::Refused(refusal) = &error {
        match refusal.code {
            "invalid_form" => return Ok(invalid_form_reply(refusal.form_errors.clone())),
            "invalid_answers" => {
                return Ok(json!({
                    "ok": false,
                    "code": "invalid_answers",
                    "errors": refusal.answer_errors,
                }));
            }
            "answer_kind_change"
            | "follow_up_not_allowed"
            | "wrong_answer_shape"
            | "revision_required"
            | "conflict" => {
                return Ok(ask_refusal_reply(refusal.code, refusal.message.clone()));
            }
            _ => {}
        }
    }
    Err(ask_write_err(error))
}

fn expected_revision_param(params: &Value) -> Result<Option<i64>, OpError> {
    params
        .get("expectedRevision")
        .map(|value| {
            value
                .as_i64()
                .filter(|revision| *revision > 0)
                .ok_or_else(|| invalid("expectedRevision must be a positive integer"))
        })
        .transpose()
}

/// A lifecycle write acts on an ask the caller read earlier. On a form, a
/// follow-up round can reopen the ask in between, so the caller must name
/// the revision it read; one-question asks keep today's unguarded writes.
fn lifecycle_revision(
    params: &Value,
    store: &SharedStore,
    request_id: &str,
) -> Result<Option<i64>, OpError> {
    let expected = expected_revision_param(params)?;
    if expected.is_none()
        && store
            .get_ask_form(request_id)
            .map_err(|error| store_err(error.to_string()))?
            .is_some()
    {
        return Err(invalid(format!(
            "expectedRevision is required to change form ask {request_id}"
        )));
    }
    Ok(expected)
}

fn head_user_ask_for_activity(store: &SharedStore, request_id: &str) -> bool {
    match store.is_head_user_ask(request_id) {
        Ok(is_head_user_ask) => is_head_user_ask,
        Err(error) => {
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] ask activity lookup failed for {request_id}: {error}"
            );
            false
        }
    }
}

fn record_head_user_ask_filed(store: &SharedStore, ask: &AskRequest) {
    if ask.recipient_kind == AskRecipientKind::User
        && head_user_ask_for_activity(store, &ask.request_id)
    {
        store.record_head_user_ask_filed(&ask.request_id, &ask.question);
    }
}

fn record_head_user_ask_answered(store: &SharedStore, ask: &AskRequest, option: Option<&str>) {
    if ask.recipient_kind == AskRecipientKind::User
        && head_user_ask_for_activity(store, &ask.request_id)
    {
        store.record_head_user_ask_answered(&ask.request_id, &ask.question, option);
    }
}

fn answer_option_label(ask: &AskRequest, answer: &str) -> Option<String> {
    (ask.answer_kind == AskAnswerKind::Single)
        .then(|| {
            ask.options
                .as_ref()?
                .iter()
                .find(|option| option.label == answer)
                .map(|option| option.label.clone())
        })
        .flatten()
}

/// Answer a form, or refuse an `answers` object sent to a one-question ask.
/// The checks run in the documented order and the first failure refuses:
/// not found or canceled, answer shape, missing revision, then the store's
/// transaction (stale revision or silence, invalid answers, retry).
fn persist_form_answer(
    params: &Value,
    store: &SharedStore,
    request_id: &str,
    is_form: bool,
) -> Result<Value, OpError> {
    let Some(existing) = store
        .get(request_id)
        .map_err(|error| store_err(error.to_string()))?
    else {
        return persist_result_to_json(store, PersistAnswerResult::NotFound);
    };
    if existing.canceled_at.is_some() {
        return persist_result_to_json(store, PersistAnswerResult::Canceled(existing));
    }
    if !is_form {
        return Ok(ask_refusal_reply(
            "wrong_answer_shape",
            format!("Ask {request_id} has one question. Send the answer as text in answer."),
        ));
    }
    let answers = sent_param(params, "answers");
    if sent_param(params, "answer").is_some() || !answers.is_some_and(Value::is_object) {
        return Ok(ask_refusal_reply(
                "wrong_answer_shape",
                format!(
                    "Ask {request_id} is a form. Send answers as an object keyed by question id, without answer."
                ),
            ));
    }
    let Some(expected_revision) = expected_revision_param(params)? else {
        return Ok(ask_refusal_reply(
            "revision_required",
            format!("Answering form ask {request_id} requires expectedRevision."),
        ));
    };
    let at = timestamp_param(params, "answeredAt");
    let answered_by = opt_string(params, "answeredBy");
    match store.persist_form_answers_by_at_revision_with_channel(
        request_id,
        answers.expect("the shape check requires answers"),
        at,
        answered_by.as_deref(),
        Some(expected_revision),
        params
            .get("_coreAnswerChannel")
            .and_then(|value| serde_json::from_value(value.clone()).ok()),
    ) {
        Ok(result) => {
            record_answer_activity_after_commit(store, Some(&existing), &result, None);
            persist_result_to_json(store, result)
        }
        Err(error) => form_write_reply(error),
    }
}

fn parse_attachments(params: &Value) -> Result<ParsedAskAttachments, OpError> {
    parse_ask_attachments(params.get("attachments"), MANAGEMENT_ATTACHMENT_RULES)
        .map_err(attachment_parse_err)
}

fn parse_artifact_ids(params: &Value) -> Result<Vec<String>, OpError> {
    parse_ask_artifact_ids(params.get("artifact_ids")).map_err(attachment_parse_err)
}

pub(super) fn artifact_caller(
    route: Option<&ArtifactRoute<'_>>,
    store: &SharedStore,
) -> Result<prefrontal_core_module::artifacts_v2::ArtifactCaller, OpError> {
    let route = route.ok_or_else(|| OpError {
        detail: None,
        code: "artifact_identity_required",
        message: "ask artifact references require an authenticated route".to_string(),
        retry_after_ms: None,
    })?;
    prefrontal_core_module::artifacts_v2::caller_from_route(
        store.as_ref(),
        route.principal,
        route.project_id,
    )
    .map_err(|error| OpError {
        detail: None,
        code: error.code,
        message: error.message,
        retry_after_ms: None,
    })
}

pub(super) fn attachment_artifact_id(
    id: &str,
    explicit_artifact_id: Option<&str>,
    index: Option<usize>,
    store: &SharedStore,
) -> Result<String, OpError> {
    if let Some(artifact_id) = explicit_artifact_id {
        return Ok(artifact_id.to_string());
    }
    let index = index.ok_or_else(|| invalid("index must be a non-negative integer"))?;
    let inline_count = store
        .ask_attachment_count(id)
        .map_err(|error| store_err(error.to_string()))?;
    let pointers = store
        .ask_artifact_pointers(id)
        .map_err(|error| store_err(error.to_string()))?;
    pointers
        .get(index.saturating_sub(inline_count))
        .map(|pointer| pointer.artifact_id.clone())
        .ok_or_else(|| invalid("attachment not found"))
}

pub(super) fn ask_to_operator(
    id: &str,
    operator_authenticated: bool,
    store: &SharedStore,
) -> Result<bool, OpError> {
    Ok(operator_authenticated
        && store
            .get(id)
            .map_err(|error| store_err(error.to_string()))?
            .is_some_and(|request| request.recipient_kind == AskRecipientKind::User))
}

/// Inline attachments follow artifact ownership, not ask-party membership:
/// the operator may read user asks; agents share their project's files, and
/// only the owner may read a null-project file. Resolve its owner and project
/// from the live agent associated with the asker's session; refuse if that
/// session cannot be resolved.
pub(super) fn authorize_inline_attachment(
    id: &str,
    operator_authenticated: bool,
    route: Option<&ArtifactRoute<'_>>,
    store: &SharedStore,
) -> Result<(), OpError> {
    use prefrontal_core_module::artifacts_v2;
    if ask_to_operator(id, operator_authenticated, store)? {
        return Ok(());
    }
    let caller = artifact_caller(route, store)?;
    let request = store
        .get(id)
        .map_err(|error| store_err(error.to_string()))?
        .ok_or_else(|| invalid("attachment not found"))?;
    let owner = artifacts_v2::owner_from_session(store, Some(&request.asker_session_id)).map_err(
        |error| OpError {
            detail: None,
            code: error.code,
            message: error.message,
            retry_after_ms: None,
        },
    )?;
    artifacts_v2::authorize_artifact_owner(
        id,
        &owner.agent_id,
        owner.project_id.as_deref(),
        &caller,
    )
    .map_err(|error| OpError {
        detail: None,
        code: error.code,
        message: error.message,
        retry_after_ms: None,
    })
}

/// An authenticated operator may read an associated file only when the ask is
/// addressed to the user. Agents still pass the artifact caller and ownership gates.
pub(super) fn authorized_attachment_artifact(
    id: &str,
    artifact_id: &str,
    operator_authenticated: bool,
    route: Option<&ArtifactRoute<'_>>,
    store: &SharedStore,
) -> Result<
    (
        prefrontal_core_store::ArtifactRecord,
        prefrontal_core_module::artifacts_v2::ArtifactCaller,
    ),
    OpError,
> {
    use prefrontal_core_module::artifacts_v2;
    if !store
        .ask_has_artifact(id, artifact_id)
        .map_err(|error| store_err(error.to_string()))?
    {
        return Err(invalid(format!(
            "artifact {artifact_id} failed the ask-association check for {id}"
        )));
    }
    let caller = if ask_to_operator(id, operator_authenticated, store)? {
        // The association grants read authority only; it never permits writes.
        let owner = store
            .artifact(artifact_id)
            .map_err(|error| store_err(error.to_string()))?
            .ok_or_else(|| invalid(format!("artifact {artifact_id} failed the existence check")))?;
        artifacts_v2::ArtifactCaller {
            agent_id: owner.owner_agent_id,
            project_id: owner.project_id,
        }
    } else {
        artifact_caller(route, store)?
    };
    let record = artifacts_v2::authorized_artifact(store.as_ref(), artifact_id, &caller).map_err(
        |error| OpError {
            detail: None,
            code: error.code,
            message: error.message,
            retry_after_ms: None,
        },
    )?;
    Ok((record, caller))
}

fn resolve_artifact_ids(
    store: &SharedStore,
    caller: &prefrontal_core_module::artifacts_v2::ArtifactCaller,
    requested_ids: Vec<String>,
    staged: Vec<StagedAskAttachment>,
) -> Result<(Vec<String>, Vec<String>), OpError> {
    for artifact_id in &requested_ids {
        prefrontal_core_module::artifacts_v2::authorized_artifact(
            store.as_ref(),
            artifact_id,
            caller,
        )
        .map_err(|error| OpError {
            detail: None,
            code: error.code,
            message: error.message,
            retry_after_ms: None,
        })?;
    }
    let mut all_ids = requested_ids;
    let mut minted_ids = Vec::with_capacity(staged.len());
    for staged in staged {
        let record = prefrontal_core_module::artifacts_v2::adopt_committed_attachment(
            store.as_ref(),
            caller,
            &staged.attachment_id,
            &staged.title,
            &staged.mime,
        )
        .map_err(|error| OpError {
            detail: None,
            code: error.code,
            message: error.message,
            retry_after_ms: None,
        })?;
        minted_ids.push(record.artifact_id.clone());
        all_ids.push(record.artifact_id);
    }
    Ok((all_ids, minted_ids))
}

fn resolve_attachment_artifacts(
    store: &SharedStore,
    route: Option<&ArtifactRoute<'_>>,
    requested_ids: Vec<String>,
    attachments: ParsedAskAttachments,
) -> Result<(Vec<String>, Vec<String>), OpError> {
    if requested_ids.is_empty() && attachments.staged.is_empty() && attachments.inline.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let caller = artifact_caller(route, store)?;
    let (mut ids, mut minted_ids) =
        resolve_artifact_ids(store, &caller, requested_ids, attachments.staged)?;
    for attachment in attachments.inline {
        // Use the file-artifact creation path used for paths attached through the ask tool.
        let params = json!({"kind": "file", "title": attachment.title, "mime": attachment.mime,
                "size": attachment.byte_count, "bytes_b64": attachment.content_b64});
        let artifact = if let Some(path) = route.and_then(|route| route.source_path) {
            prefrontal_core_module::artifacts_v2::create_from_read_path(
                params, store, &caller, path,
            )
        } else {
            prefrontal_core_module::artifacts_v2::dispatch(
                prefrontal_core_module::artifacts_v2::OP_CREATE,
                params,
                store,
                &caller,
            )
        }
        .map_err(|error| OpError {
            detail: None,
            code: error.code,
            message: error.message,
            retry_after_ms: None,
        })?;
        let id = artifact["artifact_id"].as_str().unwrap().to_string();
        if !ids.contains(&id) {
            ids.push(id.clone());
            minted_ids.push(id);
        }
    }
    Ok((ids, minted_ids))
}

fn auto_attach_links(
    fields: &Value,
    artifact_ids: &mut Vec<String>,
    minted_ids: &mut Vec<String>,
    caller: &prefrontal_core_module::artifacts_v2::ArtifactCaller,
    store: &SharedStore,
) -> Result<(), OpError> {
    let mut seen = std::collections::HashSet::new();
    for id in artifact_ids.iter() {
        let artifact =
            prefrontal_core_module::artifacts_v2::authorized_artifact(store.as_ref(), id, caller)
                .map_err(|error| OpError {
                detail: None,
                code: error.code,
                message: error.message,
                retry_after_ms: None,
            })?;
        if let Some(url) = artifact
            .url
            .as_deref()
            .and_then(ask_evidence::normalized_url)
        {
            seen.insert(url);
        }
    }
    let mut added_ids = Vec::new();
    let links = ask_evidence::discover(fields);
    for link in links {
        if !seen.insert(link.url.clone()) {
            continue;
        }
        let record = prefrontal_core_module::artifacts_v2::dispatch(
            prefrontal_core_module::artifacts_v2::OP_CREATE,
            json!({"kind": "link", "url": link.url, "title": link.title, "mime": "text/uri-list"}),
            store.as_ref(),
            caller,
        )
        .map_err(|error| OpError {
            detail: None,
            code: error.code,
            message: error.message,
            retry_after_ms: None,
        })?;
        let id = record["artifact_id"]
            .as_str()
            .expect("created link artifact id")
            .to_string();
        added_ids.push(id);
        if added_ids.len() == 8 {
            break;
        }
    }
    artifact_ids.extend(added_ids.iter().cloned());
    minted_ids.extend(added_ids);
    Ok(())
}

fn maybe_auto_attach_links(
    fields: &Value,
    asker_session: &str,
    artifact_ids: &mut Vec<String>,
    minted_ids: &mut Vec<String>,
    store: &SharedStore,
    route: Option<&ArtifactRoute<'_>>,
) {
    // Internal asks without a registered agent remain valid; link artifacts
    // need a durable owner just like attachments supplied by a caller.
    let Ok(mut caller) = prefrontal_core_module::artifacts_v2::owner_from_session(
        store.as_ref(),
        Some(asker_session),
    ) else {
        return;
    };
    if route.is_some() {
        match artifact_caller(route, store) {
            Ok(scoped) => caller = scoped,
            Err(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] ask auto-links skipped for {asker_session}: {}",
                    error.message
                );
                return;
            }
        }
    }
    if let Err(error) = auto_attach_links(fields, artifact_ids, minted_ids, &caller, store) {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] ask auto-links skipped for {asker_session}: {}",
            error.message
        );
    }
}

fn validate_attachment_total(
    attachments: &[AskAttachment],
    existing_bytes: i64,
) -> Result<(), OpError> {
    let added_bytes: i64 = attachments
        .iter()
        .map(|attachment| attachment.byte_count)
        .sum();
    if existing_bytes.saturating_add(added_bytes) > ASK_ATTACHMENTS_MAX_BYTES {
        return Err(attachment_limit_error(format!(
            "ask attachments exceed the total limit of {ASK_ATTACHMENTS_MAX_BYTES} raw bytes"
        )));
    }
    Ok(())
}

fn ask_wire_value(store: &SharedStore, request: &AskRequest) -> Result<Value, OpError> {
    ask_wire_value_with_hire_titles(store, request, false)
}

fn ask_wire_value_with_hire_titles(
    store: &SharedStore,
    request: &AskRequest,
    include_hire_change_titles: bool,
) -> Result<Value, OpError> {
    store
        .ask_wire_projection_with_hire_titles(request, include_hire_change_titles)
        .map_err(|error| store_err(error.to_string()))
}

fn ask_wire_values(store: &SharedStore, requests: Vec<AskRequest>) -> Result<Value, OpError> {
    ask_wire_values_with_hire_titles(store, requests, false)
}

fn ask_wire_values_with_hire_titles(
    store: &SharedStore,
    requests: Vec<AskRequest>,
    include_hire_change_titles: bool,
) -> Result<Value, OpError> {
    store
        .ask_wire_projections_with_hire_titles(&requests, include_hire_change_titles)
        .map_err(|error| store_err(error.to_string()))
        .map(Value::Array)
}

pub(crate) const HIRE_CHANGE_TITLES_FEATURE: &str = "hire-change-titles";

/// Apps that render change titles name them in `clientFeatures`; older iPhones
/// reject extra members on a change and must get the original bytes.
pub(crate) fn hire_change_titles_requested(params: &Value) -> bool {
    params
        .get("clientFeatures")
        .and_then(Value::as_array)
        .is_some_and(|features| {
            features
                .iter()
                .any(|feature| feature.as_str() == Some(HIRE_CHANGE_TITLES_FEATURE))
        })
}

pub(crate) fn app_ask_scope(
    params: &Value,
) -> Result<prefrontal_core_store::AppAskScope<'_>, OpError> {
    use prefrontal_core_store::AppAskScope;
    let optional = |key| {
        params
            .get(key)
            .and_then(Value::as_str)
            .filter(|text| !text.is_empty())
    };
    let state = optional("state").unwrap_or("open");
    if !matches!(state, "open" | "answered" | "all") {
        return Err(invalid("state must be open, answered, or all"));
    }
    Ok(match optional("callerSession") {
        Some(session) => AppAskScope::Caller {
            session,
            is_head: params.get("callerIsHead").and_then(Value::as_bool) == Some(true),
            state,
        },
        None => AppAskScope::PendingUser {
            asker_session: optional("askerSessionID"),
        },
    })
}

fn maybe_ask_wire_value(
    store: &SharedStore,
    request: Option<AskRequest>,
) -> Result<Value, OpError> {
    match request {
        Some(request) => ask_wire_value(store, &request),
        None => Ok(Value::Null),
    }
}

/// Dismiss an ask for `ask.resolve_user_ask` and its checked variant. With
/// `expected_revision`, the store refuses the dismissal inside its write
/// transaction when the question changed since the app showed it.
fn resolve_user_ask(
    params: &Value,
    store: &SharedStore,
    caller_head_agent: Option<&str>,
    expected_revision: Option<i64>,
) -> Result<Value, OpError> {
    let id = string_param(params, "requestID")?;
    let operator_authenticated = params
        .get("callerOperatorAuthenticated")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let asker_session_id = if operator_authenticated {
        opt_string(params, "askerSessionID").unwrap_or_default()
    } else {
        string_param(params, "askerSessionID")?
    };
    let resolution = opt_string(params, "resolution");
    let at = timestamp_param(params, "at");
    let result = store
        .resolve_user_ask_as(
            &id,
            &asker_session_id,
            caller_head_agent,
            operator_authenticated,
            resolution.as_deref(),
            at,
            expected_revision,
        )
        .map_err(|e| store_err(e.to_string()))?;
    if let ResolveUserAskResult::Ok(ask) = &result {
        record_head_user_ask_answered(store, ask, Some("dismissed"));
    }
    resolve_result_to_json(store, result)
}

/// `ask.resolve_user_ask_checked` requires the revision; a missing or `null`
/// value is refused like a malformed one.
fn required_expected_revision(params: &Value) -> Result<i64, OpError> {
    params
        .get("expectedRevision")
        .and_then(Value::as_i64)
        .filter(|revision| *revision > 0)
        .ok_or_else(|| {
            invalid("expectedRevision is required: send the revision of the question you showed, a positive whole number (1 when the question has no revision). Nothing was dismissed.")
        })
}

fn resolve_result_to_json(
    store: &SharedStore,
    result: ResolveUserAskResult,
) -> Result<Value, OpError> {
    Ok(match result {
        ResolveUserAskResult::Ok(r) => {
            json!({ "ok": true, "request": ask_wire_value(store, &r)? })
        }
        ResolveUserAskResult::NotFound => json!({ "ok": false, "code": "not_found" }),
        ResolveUserAskResult::NotUserAsk(_) => json!({ "ok": false, "code": "not_user_ask" }),
        ResolveUserAskResult::RevisionConflict(r) => {
            return ask_revised_reply(
                store,
                &r,
                format!("Ask {} changed while you were dismissing it. Show the current question, and dismiss it again if it still applies. Nothing was dismissed.", r.request_id),
            );
        }
        ResolveUserAskResult::AlreadyAnswered(r) => {
            json!({ "ok": false, "code": "already_answered", "request": ask_wire_value(store, &r)? })
        }
        ResolveUserAskResult::AlreadyResolved => {
            json!({ "ok": false, "code": "already_resolved" })
        }
    })
}

fn ask_revised_reply(
    store: &SharedStore,
    ask: &AskRequest,
    error: String,
) -> Result<Value, OpError> {
    Ok(
        json!({ "ok": false, "code": "ask_revised", "request": ask_wire_value(store, ask)?, "error": error }),
    )
}

fn to_ask_silence_policy(
    policy: prefrontal_core::ask::SilencePolicy,
    asked_at: i64,
) -> AskSilencePolicy {
    AskSilencePolicy {
        mode: match policy.mode {
            SilenceMode::Fyi => SilencePolicyMode::Fyi,
            SilenceMode::VetoWindow => SilencePolicyMode::VetoWindow,
            SilenceMode::Block => SilencePolicyMode::Block,
        },
        wait_until: match policy.mode {
            SilenceMode::VetoWindow => policy.wait_ms.map(|ms| asked_at + ms as i64),
            _ => None,
        },
        effective_autonomy: policy.effective_autonomy,
    }
}

pub(super) struct PreparedRecordInput {
    pub(super) input: RecordAskInput,
    pub(super) warning: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RecordAskWireInput {
    #[serde(default)]
    purpose: AskPurpose,
    #[serde(default)]
    recommended: Option<String>,
    #[serde(flatten)]
    input: RecordAskInput,
}

fn apply_recommended_option(
    options: &mut Option<Vec<AskOption>>,
    recommended: Option<&str>,
) -> Result<(), OpError> {
    let labels = options
        .as_ref()
        .into_iter()
        .flatten()
        .map(|option| option.label.as_str())
        .collect::<Vec<_>>();
    if let Some(recommended) = recommended {
        let matching = labels.iter().filter(|label| **label == recommended).count();
        if matching != 1 {
            return Err(invalid(format!(
                    "ask_recommended_option_invalid: recommended must match exactly one option label; available options: {labels:?}"
                )));
        }
    }
    if let Some(options) = options.as_mut() {
        for option in options {
            option.recommended = (recommended == Some(option.label.as_str())).then_some(true);
        }
    }
    Ok(())
}

fn recommended_option_param(params: &Value) -> Result<Option<String>, OpError> {
    match params.get("recommended") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(invalid("recommended must be an option label string")),
    }
}

pub(super) fn prepare_record_policy(
    mut input: RecordAskInput,
    now: i64,
    source: Result<(AutonomyConfig, SilenceConstants), String>,
) -> PreparedRecordInput {
    // Blocking and silence policy are module-owned. Old clients may still send either during a
    // rolling deploy; ignore them rather than trusting plugin-side policy copies.
    input.blocking = Some(input.recipient_kind == AskRecipientKind::ParentSession);
    input.silence_policy = None;
    // Rolling plugin dists may still send the removed field. Keep decoding tolerant,
    // but never carry a stale reference into a newly written ask row.
    input.refs = None;
    let mut warning = None;
    if input.recipient_kind == AskRecipientKind::User {
        let asked_at = input.asked_at.unwrap_or(now);
        input.asked_at = Some(asked_at);
        match source {
            Ok((autonomy, constants)) => {
                let policy = compute_silence_policy(&SilencePolicyInput {
                    autonomy,
                    reversibility: input.reversibility.unwrap_or(0.0),
                    material_damage: input.material_damage.unwrap_or(false),
                    constants: Some(constants),
                });
                input.silence_policy = Some(to_ask_silence_policy(policy, asked_at));
            }
            Err(e) => {
                input.silence_policy = Some(AskSilencePolicy {
                    mode: SilencePolicyMode::Block,
                    wait_until: None,
                    effective_autonomy: 0.0,
                });
                // This fallback is silent by construction: its value
                // (block) equals the parsed default, so no behaviour anywhere
                // can tell a broken operator config from a healthy one. The
                // WARN with file:line:col below IS the detection mechanism,
                // not a courtesy; the clause on the caller's reply reaches one
                // seat, the log line reaches whoever is looking.
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] WARN: {e}; ask from {} recorded with block policy",
                    input.asker_session_id
                );
                warning = Some(format!(
                    "autonomy config unreadable: ask recorded with block policy: {e}"
                ));
            }
        }
    }
    PreparedRecordInput { input, warning }
}

/// A parent-session ask is admitted only with the lineage its recipient is
/// resolved from: a manager task whose session is the asker (a worker asking
/// its parent) or a consult whose id is the asker (a spec clarify ask), with
/// the supplied parent matching that record. Without it the row landed in the
/// same pending state as a recoverable absent-parent ask and sat there with
/// zero attempts until the six-hour expiry. Every real parent ask
/// of the last fourteen days carried one of these two shapes.
fn require_parent_ask_lineage(input: &RecordAskInput, store: &SharedStore) -> Result<(), OpError> {
    if input.recipient_kind != AskRecipientKind::ParentSession {
        return Ok(());
    }
    let refuse = |detail: String| {
        invalid(format!(
                "ask_lineage_missing: a parent-session ask needs a task or consult lineage for its recipient ({detail})"
            ))
    };
    let Some(task_id) = input.task_id.as_deref().filter(|id| !id.trim().is_empty()) else {
        return Err(refuse("task_id is absent".to_string()));
    };
    let recorded_parent = if let Some(task) = store
        .get_task(task_id)
        .map_err(|e| store_err(format!("get_task({task_id}): {e}")))?
    {
        if task.session_id.as_deref() != Some(input.asker_session_id.as_str()) {
            return Err(refuse(format!(
                "task {task_id} is not the asker session {}",
                input.asker_session_id
            )));
        }
        task.parent_session_id
    } else if let Some(consult) = store
        .get_consult(task_id)
        .map_err(|e| store_err(format!("get_consult({task_id}): {e}")))?
    {
        if input.asker_session_id != task_id {
            return Err(refuse(format!(
                "consult {task_id} is not the asker session {}",
                input.asker_session_id
            )));
        }
        consult.caller_session
    } else {
        return Err(refuse(format!("{task_id} names no task and no consult")));
    };
    match (
        recorded_parent.as_deref(),
        input.parent_session_id.as_deref(),
    ) {
        (Some(recorded), Some(supplied)) if recorded != supplied => Err(refuse(format!(
            "parent {supplied} is not the recorded parent {recorded} of {task_id}"
        ))),
        (None, _) => Err(refuse(format!("{task_id} has no recorded parent session"))),
        _ => Ok(()),
    }
}

fn prepare_record_input(
    input: RecordAskInput,
    now: i64,
    source: impl FnOnce() -> Result<(AutonomyConfig, SilenceConstants), String>,
) -> Result<PreparedRecordInput, OpError> {
    reject_collapsed_tool_call(&input)?;
    let source = if input.recipient_kind == AskRecipientKind::User {
        source()
    } else {
        Ok((NO_AUTONOMY, DEFAULT_SILENCE_CONSTANTS))
    };
    Ok(prepare_record_policy(input, now, source))
}

fn filing_autonomy(
    store: &SharedStore,
    filing_head: &prefrontal_core_store::FilingHead,
    project_root: Option<&Path>,
) -> Result<(AutonomyConfig, SilenceConstants), String> {
    use prefrontal_core_store::FilingHead;
    let level = match filing_head {
        FilingHead::Inherited => Ok(None),
        FilingHead::Unavailable => Err("filing_head_unavailable".into()),
        FilingHead::Trusted(head) => {
            prefrontal_core_module::agent_configuration::target(store, head)
                .map_err(|error| error.code)
                .and_then(|agent| {
                    if agent.terminal.is_some() {
                        return Err("filing_head_unavailable".into());
                    }
                    store
                        .agent_autonomy_level(head)
                        .map_err(|error| error.to_string())
                })
        }
    };
    super::autonomy_source::resolve_filing_autonomy(level, || {
        super::autonomy_source::resolve_autonomy_source(project_root)
    })
}

fn edited_ask_autonomy(
    store: &SharedStore,
    ask_id: &str,
    project_root: Option<&Path>,
) -> Result<(AutonomyConfig, SilenceConstants), String> {
    let head = store
        .ask_filing_head(ask_id)
        .map_err(|error| error.to_string())?;
    filing_autonomy(store, &head, project_root)
}

thread_local! {
    /// Set while core files an ask it built itself: today only the ask
    /// behind a review request. Its default verdict comes from the review
    /// tool's own options, and the user decides from the review screen
    /// (subject, version, notes), not from the ask card. So the rule below
    /// that a default needs `why_it_matters` and `scope`,
    /// which is for asks an agent writes, doesn't apply. A thread-local
    /// rather than a parameter keeps it out of every wire request.
    static CORE_FRAMED_ASK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Files an ask that core built itself (a review request's ask) through
/// the `record` handler, skipping the decision-field rule for agent asks.
pub(super) fn record_core_framed(
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
    source_path: Option<&Path>,
) -> Result<Value, OpError> {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            CORE_FRAMED_ASK.with(|flag| flag.set(false));
        }
    }
    CORE_FRAMED_ASK.with(|flag| flag.set(true));
    let _reset = Reset;
    let attachments = parse_attachments(&params)?;
    validate_attachment_total(&attachments.inline, 0)?;
    if attachments.inline.is_empty() {
        return dispatch_with_artifact_route("record", params, store, route_project_root, None);
    }
    let session = string_param(&params, "askerSessionID")?;
    let agent_id = string_param(&params, "__ask_head_agent_id")?;
    let agent = store
        .get_agent_row(&agent_id)
        .map_err(|error| store_err(error.to_string()))?
        .ok_or_else(|| invalid("the review's head is no longer live"))?;
    let route = ArtifactRoute {
        source_path,
        principal: Some(&session),
        project_id: agent.project_id.as_deref(),
    };
    // The record handler commits the ask and its ordered artifact links together.
    dispatch_with_artifact_route("record", params, store, route_project_root, Some(route))
}

fn prepare_single_record_input(
    mut input: RecordAskInput,
    now: i64,
    source: impl FnOnce() -> Result<(AutonomyConfig, SilenceConstants), String>,
) -> Result<PreparedRecordInput, OpError> {
    if CORE_FRAMED_ASK.with(std::cell::Cell::get) {
        return prepare_record_input(input, now, source);
    }
    let default = input
        .default_decision
        .as_deref()
        .filter(|v| !v.trim().is_empty());
    let material_damage = input.material_damage == Some(true);
    let mut decision = default.is_some() || material_damage;
    let mut default_notice = None;
    if input.recipient_kind == AskRecipientKind::User && decision {
        let missing: Vec<_> = [
            ("why_it_matters", input.why_it_matters.as_deref()),
            ("scope", input.scope.as_deref()),
        ]
        .into_iter()
        .filter_map(|(name, value)| value.is_none_or(|v| v.trim().is_empty()).then_some(name))
        .collect();
        if !missing.is_empty() {
            return Err(OpError {
                detail: None,
                code: "decision_fields_required".into(),
                message: format!("This decision is missing {}. Add that, or leave out default_decision and material_damage to ask a plain question that waits for the answer.", missing.join(" and ")),
                retry_after_ms: None,
            });
        }
        if let Some(default) = default {
            if !input
                .options
                .iter()
                .flatten()
                .any(|option| option.label == default)
            {
                return Err(invalid("default_decision must be one of the options"));
            }
        }
        if input.reversibility.is_none() {
            if material_damage {
                input.reversibility = Some(0.0);
            } else if let Some(default) = input.default_decision.take() {
                let recommended = input
                    .options
                    .iter()
                    .flatten()
                    .find(|option| option.recommended == Some(true));
                default_notice = Some(match recommended {
                    Some(option) if option.label != default => "This ask has no reversibility, so it waits for the person and nothing happens on silence. It shows your recommended option, not the default.",
                    _ => "This ask has no reversibility, so it waits for the person and nothing happens on silence. It shows your default as the recommended option.",
                });
                if recommended.is_none() {
                    apply_recommended_option(&mut input.options, Some(&default))?;
                }
                decision = false;
            }
        }
    }
    let mut prepared = prepare_record_input(input, now, source)?;
    // A plain question has no action to take on silence, regardless of autonomy.
    if prepared.input.recipient_kind == AskRecipientKind::User && !decision {
        prepared.input.silence_policy = Some(AskSilencePolicy {
            mode: SilencePolicyMode::Block,
            wait_until: None,
            effective_autonomy: 0.0,
        });
    }
    if let Some(notice) = default_notice {
        prepared.warning = Some(match prepared.warning {
            Some(warning) => format!("{notice} {warning}"),
            None => notice.to_owned(),
        });
    }
    Ok(prepared)
}

/// Refuse an ask whose text fields swallowed the REST OF THE TOOL CALL. A model
/// can fall back mid-call to XML parameter syntax inside a JSON string, leaving
/// every following parameter inside that string while its own column is NULL.
/// An ask whose options disappeared this way reaches a recipient unanswerable
/// and can auto-proceed on a default the person never saw as a choice.
///
/// The host tool repairs this shape before the call reaches here by parsing
/// the swallowed tail back into its fields, so this refusal is the backstop
/// for a tail the repair could not decode. Its text says what happened and
/// what to do about it. Naming parameter fields cannot fix a caller that
/// already used separate fields; the caller must repair the tool-call
/// structure instead of bisecting its prose. The check keys on tool-call
/// structure appearing inside a field (another parameter's opening tag in
/// either harness syntax, a field's own closing tag, or the invocation
/// terminator), never on prose that merely mentions angle brackets.
pub(super) fn reject_collapsed_tool_call(input: &RecordAskInput) -> Result<(), OpError> {
    const SWALLOWED_MARKERS: [&str; 9] = [
        "</invoke>",
        "<options>",
        "<default_decision>",
        "<why_it_matters>",
        "<reversibility>",
        "<material_damage>",
        // Harness parameter syntax uses `<parameter name="options">...`, which
        // the bare legacy markers above never match.
        "<parameter name=",
        // A field value containing its OWN closing tag is malformed by
        // construction: no honest context ever closes itself.
        "</context>",
        "</question>",
    ];
    for (field, value) in [
        ("question", Some(input.question.as_str())),
        ("context", input.context.as_deref()),
    ] {
        let Some(value) = value else { continue };
        if let Some(marker) = SWALLOWED_MARKERS
            .iter()
            .find(|marker| value.contains(**marker))
        {
            return Err(invalid(format!(
                    "ask_malformed_tool_call: the '{field}' field ends in raw tool-call markup ({marker}) \
                     at offset {offset}: the model switched from JSON to XML parameter syntax mid-call, \
                     so the parameters after that point were carried inside the text and could not \
                     be recovered. This is not caused by the wording. Re-send once with a shorter \
                     '{field}' (under about 250 characters) and put the detail in an attachment; \
                     do not bisect the prose.",
                    offset = value.find(marker).unwrap_or(0),
                )));
        }
    }
    Ok(())
}

fn record_mode(request: &AskRequest) -> Result<&'static str, OpError> {
    match (request.recipient_kind, request.silence_policy.as_ref()) {
        (AskRecipientKind::ParentSession, None) => Ok("block"),
        (AskRecipientKind::User, Some(_)) => Ok("park"),
        (AskRecipientKind::Supervisor, _) => Ok("park"),
        (AskRecipientKind::ParentSession, Some(_)) => Err(store_err(
            "parent ask unexpectedly retained a silence policy",
        )),
        (AskRecipientKind::User, None) => Err(store_err(
            "user ask is missing its module-computed silence policy",
        )),
    }
}

pub fn dispatch(
    op: &str,
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
) -> Result<Value, OpError> {
    dispatch_with_artifact_route(op, params, store, route_project_root, None)
}

/// Answer a review-request ask together with the round of notes the
/// user sent with the verdict, in the answer's own transaction. Only the
/// user's own device may send a round; the route decided that before
/// this runs (`callerOperatorAuthenticated` is stamped from it).
fn persist_review_answer(params: &Value, store: &SharedStore, id: &str) -> Result<Value, OpError> {
    let review_error = |error: prefrontal_core_module::reviews::ReviewError| OpError {
        detail: None,
        code: error.code,
        message: error.message,
        retry_after_ms: None,
    };
    let notes = prefrontal_core_module::reviews::answer_round_notes(store.as_ref(), params)
        .map_err(review_error)?;
    let answer = string_param(params, "answer")?;
    let at = timestamp_param(params, "answeredAt");
    let expected_revision = expected_revision_param(params)?;
    let answered_by = opt_string(params, "answeredBy");
    let ask_before =
        AskStore::get(store.as_ref(), id).map_err(|error| store_err(error.to_string()))?;
    let (result, round) = store
        .persist_answer_with_review_round_at_revision_with_channel(
            id,
            &answer,
            at,
            answered_by.as_deref(),
            expected_revision,
            &notes,
            params
                .get("_coreAnswerChannel")
                .and_then(|value| serde_json::from_value(value.clone()).ok()),
        )
        .map_err(ask_write_err)?;
    if let Some(Err(_)) = round {
        return Err(OpError {
            detail: None,
            code: "review_not_found",
            message: format!("Ask {id} was not filed with a review, so nothing was saved."),
            retry_after_ms: None,
        });
    }
    let option = ask_before
        .as_ref()
        .and_then(|ask| answer_option_label(ask, &answer));
    record_answer_activity_after_commit(store, ask_before.as_ref(), &result, option.as_deref());
    let mut value = persist_result_to_json(store, result)?;
    // Map each draft to the note it became, also on a repeat of an answer
    // already stored (which writes no second round).
    if let Some(review) = store
        .review_for_ask(id)
        .map_err(|error| store_err(error.to_string()))?
    {
        let round = review.answer_round;
        let mapping: serde_json::Map<String, Value> = review
            .notes
            .iter()
            .filter(|note| Some(note.round) == round)
            .filter_map(|note| {
                note.client_note_id
                    .as_ref()
                    .map(|client| (client.clone(), json!(note.note_id)))
            })
            .collect();
        value["review"] = json!(review.review_id);
        value["reviewRound"] = json!(round);
        value["clientNoteIds"] = Value::Object(mapping);
    }
    Ok(value)
}

pub(super) fn dispatch_with_artifact_route(
    op: &str,
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
    artifact_route: Option<ArtifactRoute<'_>>,
) -> Result<Value, OpError> {
    dispatch_with_evidence_root(op, params, store, route_project_root, artifact_route, None)
}

// The route project root names the caller directory and, when the route
// binding has no origin, the project whose settings decide what happens if
// the person stays silent. Link cards come only from explicit URLs and
// repository references in the ask text, not from this checkout.
pub(super) fn dispatch_with_evidence_root(
    op: &str,
    params: Value,
    store: &SharedStore,
    route_project_root: Option<&Path>,
    artifact_route: Option<ArtifactRoute<'_>>,
    context: Option<AskDispatchContext<'_>>,
) -> Result<Value, OpError> {
    let AskDispatchContext {
        observed,
        caller_head_agent,
        filing_head,
    } = context.unwrap_or_default();
    match op {
        "prompt_campaign" => {
            let target = string_param(&params, "taskID")?;
            if let Some(successor) = store
                .live_spec_refire_successor(&target)
                .map_err(|error| store_err(error.to_string()))?
            {
                return Ok(json!({"handled": true, "rendered_text": format!(
                        "Error: campaign {target} already has live successor {successor}; answer was not accepted.") }));
            }
            let caller = opt_string(&params, "callerSession").unwrap_or_default();
            let prompt = opt_string(&params, "prompt").unwrap_or_default();
            let demand_sent = ["iq", "eq", "model"]
                .iter()
                .any(|key| sent_param(&params, key).is_some());
            let Some(state) = (if demand_sent {
                if sent_param(&params, "answers").is_some() {
                    return Err(invalid(
                        "Demand overrides cannot be combined with ask answers.",
                    ));
                }
                let demand = |key: &str| -> Result<Option<i64>, OpError> {
                    sent_param(&params, key)
                        .map(|value| {
                            value
                                .as_i64()
                                .filter(|n| (0..=100).contains(n))
                                .ok_or_else(|| {
                                    invalid(format!("{key} must be an integer from 0 to 100"))
                                })
                        })
                        .transpose()
                };
                let model = sent_param(&params, "model")
                    .map(|value| {
                        value
                            .as_str()
                            .filter(|model| !model.trim().is_empty())
                            .ok_or_else(|| invalid("model must be a nonblank routing pin"))
                    })
                    .transpose()?;
                if model.is_some_and(|model| {
                    model.chars().any(char::is_whitespace)
                        || !model.split_once('/').is_some_and(|(provider, name)| {
                            !provider.is_empty() && !provider.contains(':') && !name.is_empty()
                        })
                }) {
                    return Err(OpError { detail: None, code: "invalid_model_pin", message: "model must be provider/model or provider/model:variant (reasoning tier).".into(), retry_after_ms: None });
                }
                Some(
                        prefrontal_core_module::manager_runtime::work_delivery_items::campaign_prompt_with_demand(
                            store,
                            &target,
                            &caller,
                            &prompt,
                            demand("iq")?,
                            demand("eq")?,
                            model,
                        )
                        .map_err(|error| OpError { detail: None, code: error.code,
                        message: error.message,
                        retry_after_ms: None, })?,
                    )
            } else {
                prefrontal_core_module::manager_runtime::work_delivery_items::campaign_prompt_with_addendum(
                        store,
                        &target,
                        &caller,
                        if sent_param(&params, "answers").is_some() {
                            ""
                        } else {
                            &prompt
                        },
                    )
                    .map_err(|error| OpError { detail: None, code: error.code,
                    message: error.message,
                    retry_after_ms: None, })?
            }) else {
                return Ok(json!({"handled": false}));
            };
            let rendered = |text: String| Ok(json!({"handled": true, "rendered_text": text}));
            if state["action"] == "addendum_stored" {
                return rendered(state["message"].as_str().unwrap_or_default().to_string());
            }
            if state["code"] != "awaiting_campaign_answer" {
                if state["code"] == "campaign_prompt_not_accepted" && !prompt.trim().is_empty() {
                    if let Some(notice) =
                        answer::proceeded_owner_loop_prompt_notice(store, &target, &caller)?
                    {
                        return rendered(format!("Error: [campaign_prompt_not_accepted] {notice}"));
                    }
                }
                return rendered(format!(
                    "Error: [{}] {}",
                    state["code"]
                        .as_str()
                        .unwrap_or("campaign_prompt_not_accepted"),
                    state["error"]
                        .as_str()
                        .unwrap_or("Campaign answer was refused.")
                ));
            }
            let id = state["ask_id"]
                .as_str()
                .ok_or_else(|| invalid("campaign prompt target omitted ask_id"))?;
            let Some(ask) = store
                .get(id)
                .map_err(|error| store_err(error.to_string()))?
            else {
                return rendered(format!("Error: [campaign_ask_resolved] Campaign {target}'s pending ask was resolved before this prompt."));
            };
            let recipient = ask.parent_session_id.as_deref().unwrap_or("unknown");
            if recipient != caller {
                return rendered(format!("Error: ask {id} is addressed to session {recipient}, not caller session {caller}."));
            }
            if sent_param(&params, "answers").is_some() {
                return rendered("Error: answers only applies to a worker form, not a permission ask or campaign.".into());
            }
            let raw_text = opt_string(&params, "prompt").unwrap_or_default();
            let text = raw_text.trim().to_string();
            let wire = store
                .ask_wire_projection(&ask)
                .map_err(|error| store_err(error.to_string()))?;
            let received_at = params
                .get("promptReceivedAtMs")
                .and_then(Value::as_i64)
                .unwrap_or_else(now_ms);
            use prefrontal_core_module::parked_ask_prompt::question_preview as preview;
            let revision = wire["revision"].as_i64().unwrap_or(1);
            if !observed.is_some_and(|proof| proof.matches(id, revision)) {
                if let Some(notice) = campaign_recovery_answer::unseen_refusal(
                    store.as_ref(),
                    &ask,
                    &wire,
                    &target,
                    &text,
                    received_at,
                )
                .map_err(|error| store_err(error.to_string()))?
                {
                    tracing::info!(
                        agent_id = ?store.resolve_head(&caller).ok().map(|head| head.agent_id),
                        request_id = id,
                        revision,
                        received_at_ms = received_at,
                        notice_delivered_at_ms = ?wire["noticeDeliveredAtMs"].as_i64(),
                        owner_seen_at_ms = ?wire["ownerSeenAtMs"].as_i64(),
                        runner_proof_present = observed.is_some(),
                        reason = "no_observation_before_ingress_for_current_revision",
                        "campaign prompt refused before recording an answer"
                    );
                    return rendered(notice);
                }
            }
            if text.is_empty() {
                return rendered(format!(
                    "Error: work prompt requires prompt to answer ask {id}: {}.",
                    json!(ask.question)
                ));
            }
            if owner_loop_veto_notice(&ask, Some(now_ms())).is_none()
                && owner_loop_veto_notice(&ask, None).is_none()
            {
                if let Some(reply) =
                    campaign_recovery_answer::prompt_reply(&ask, &raw_text, &caller, revision)
                {
                    return Ok(reply);
                }
            }
            // Reuse the audience-checked, revision-guarded answer path. The selected
            // request ID stays fixed even if another slice raises a campaign ask
            // before this answer is written.
            let persisted = dispatch_with_artifact_route(
                "persist_answer",
                json!({
                    "requestID": id, "answer": text, "callerSession": caller, "answeredBy": caller,
                    "expectedRevision": revision,
                }),
                store,
                route_project_root,
                artifact_route,
            )?;
            if persisted["ok"] != true {
                return rendered(format!(
                    "Error: could not answer parked ask {id}: {}.",
                    persisted["error"]
                        .as_str()
                        .or_else(|| persisted["code"].as_str())
                        .unwrap_or("answer_refused")
                ));
            }
            let note = persisted["ownerLoopOutcome"]
                .as_str()
                .map(|note| format!(" {note}"))
                .unwrap_or_default();
            rendered(format!(
                "Answered parked ask {id}: {}.{note}",
                preview(&ask.question)
            ))
        }
        "record" => {
            use prefrontal_core_store::FilingHead;
            let mut params = params;
            let routing_head = params
                .as_object_mut()
                .and_then(|object| object.remove("__ask_routing_head_id"))
                .and_then(|value| value.as_str().map(str::to_owned));
            let head_agent_id = params
                .as_object_mut()
                .and_then(|object| object.remove("__ask_head_agent_id"))
                .and_then(|value| value.as_str().map(str::to_owned));
            let core_filing_head = CORE_FRAMED_ASK.with(std::cell::Cell::get).then(|| {
                head_agent_id
                    .clone()
                    .map_or(FilingHead::Unavailable, FilingHead::Trusted)
            });
            // A `questions` array makes a form, even with one entry. The shape
            // decision and validation run on the caller's raw params, before
            // any evidence is minted, so a refused form leaves nothing behind.
            let form_input = match sent_param(&params, "questions").cloned() {
                Some(questions) => {
                    let title = sent_param(&params, "title").cloned();
                    let mut errors = mixed_input_errors(&params);
                    if let Err(found) = validate_form(title.as_ref(), &questions, &[], &[], 6) {
                        errors.extend(found);
                    }
                    if !errors.is_empty() {
                        return Ok(invalid_form_reply(errors));
                    }
                    let title = title.expect("validation requires a title");
                    if let Some(object) = params.as_object_mut() {
                        // The record input requires `question`; a form stores its
                        // title there.
                        object.insert("question".to_string(), title.clone());
                        object.remove("answerKind");
                    }
                    Some((title, questions))
                }
                None => None,
            };
            let is_general_user_ask = params.get("recipientKind").and_then(Value::as_str)
                == Some("user")
                && params
                    .get("purpose")
                    .and_then(Value::as_str)
                    .is_none_or(|purpose| purpose == "general");
            if is_general_user_ask {
                if let Some(question) = sent_param(&params, "question").and_then(Value::as_str) {
                    validate_user_ask_question(question)?;
                }
            }
            ask_render::normalize_options_in_params(&mut params);
            let caller_directory = resolve_caller_directory(&params, route_project_root, store);
            let attachments = parse_attachments(&params)?;
            validate_attachment_total(&attachments.inline, 0)?;
            let requested_artifact_ids = parse_artifact_ids(&params)?;
            let (mut artifact_ids, mut minted_ids) = resolve_attachment_artifacts(
                store,
                artifact_route.as_ref(),
                requested_artifact_ids,
                attachments,
            )?;
            let link_fields = params.clone();
            let mut wire: RecordAskWireInput = decode(params, "ask.record")?;
            if wire.input.recipient_kind == AskRecipientKind::Supervisor {
                return Err(invalid("ask.record can't file a supervisor ask: a hired Fonso's asks are routed to its supervisor when it files them with the ask tool."));
            }
            apply_recommended_option(&mut wire.input.options, wire.recommended.as_deref())?;
            record_purpose::require_record_purpose(&wire, store)?;
            require_parent_ask_lineage(&wire.input, store)?;
            let purpose = wire.purpose;
            if form_input.is_some() && purpose != AskPurpose::General {
                return Err(invalid("a form ask must use the general purpose"));
            }
            let prepare = if form_input.is_some() || purpose != AskPurpose::General {
                prepare_record_input
            } else {
                prepare_single_record_input
            };
            let creator = if wire.input.recipient_kind == AskRecipientKind::User {
                core_filing_head
                    .as_ref()
                    .or(filing_head)
                    .unwrap_or(&FilingHead::Inherited)
            } else {
                &FilingHead::Inherited
            };
            let prepared = prepare(wire.input, now_ms(), || {
                filing_autonomy(store, creator, caller_directory.as_deref().map(Path::new))
            })?;
            maybe_auto_attach_links(
                &link_fields,
                &prepared.input.asker_session_id,
                &mut artifact_ids,
                &mut minted_ids,
                store,
                artifact_route.as_ref(),
            );
            let completion = (purpose == AskPurpose::General
                && prepared.input.recipient_kind == AskRecipientKind::User)
                .then(
                    prefrontal_core_module::forwarding_provider::tool_display::ask_completion_call,
                )
                .flatten();
            let request = match &form_input {
                Some((title, questions)) => match store.record_form_with_head_routing(
                    &prepared.input,
                    title,
                    questions,
                    &[],
                    &artifact_ids,
                    ASK_ATTACHMENTS_MAX_BYTES,
                    completion.as_ref(),
                    routing_head.as_deref(),
                    creator,
                ) {
                    Ok(request) => request,
                    Err(error) => return form_write_reply(error),
                },
                None => store
                    .record_with_head_routing(
                        purpose,
                        &prepared.input,
                        &[],
                        &artifact_ids,
                        ASK_ATTACHMENTS_MAX_BYTES,
                        completion.as_ref(),
                        routing_head.as_deref(),
                        creator,
                    )
                    .map_err(|e| store_err(e.to_string()))?,
            };
            if let Some(head) = &head_agent_id {
                let newly_bound = store
                    .bind_ask_head_agent(&request.request_id, head)
                    .map_err(|e| store_err(e.to_string()))?;
                if newly_bound && request.recipient_kind == AskRecipientKind::User {
                    record_head_user_ask_filed(store, &request);
                }
            }
            // The candidate row is also the asker's project scope for
            // answer authority, so it must land post-cutover: go through
            // the identity resolver, never the plain upsert.
            if let Some(directory) = caller_directory.as_deref() {
                if let Err(error) =
                    prefrontal_core_module::primary_session_evidence::upsert_with_resolved_identity(
                        store.as_ref(),
                        &prepared.input.asker_session_id,
                        directory,
                        request.asked_at,
                    )
                {
                    eprintln!(
                        "[nodark] candidate upsert after ask {} failed: {error}",
                        request.request_id
                    );
                }
            }
            let mode = record_mode(&request)?;
            let mut result = json!({
                "request": ask_wire_value(store, &request)?,
                "mode": mode,
                "warning": prepared.warning,
            });
            if !minted_ids.is_empty() {
                result["artifact_ids"] = json!(minted_ids);
                if minted_ids.len() == 1 {
                    result["artifact_id"] = json!(minted_ids[0]);
                }
            }
            Ok(result)
        }
        "get" => {
            let id = string_param(&params, "requestID")?;
            let request = store.get(&id).map_err(|e| store_err(e.to_string()))?;
            if params["callerOperatorAuthenticated"] == true
                && request
                    .as_ref()
                    .is_some_and(|ask| ask.recipient_kind == AskRecipientKind::Supervisor)
            {
                return Ok(Value::Null);
            }
            if let Some(session) = opt_string(&params, "callerSession") {
                let is_head = params.get("callerIsHead").and_then(Value::as_bool) == Some(true);
                let Some(ask) = request.as_ref() else {
                    return Ok(json!({"ok": false, "code": "not_found", "error": ASK_NOT_VISIBLE}));
                };
                let seen_as = if ask.asker_session_id == session
                    || (is_head
                        && ask.recipient_kind == AskRecipientKind::ParentSession
                        && ask.parent_session_id.as_deref() == Some(session.as_str()))
                {
                    session.as_str()
                } else if store
                    .head_owns_user_ask(&id, caller_head_agent)
                    .map_err(|error| store_err(error.to_string()))?
                {
                    &ask.asker_session_id
                } else {
                    return Ok(json!({"ok": false, "code": "not_found", "error": ASK_NOT_VISIBLE}));
                };
                store
                    .record_ask_owner_seen(&id, seen_as, now_ms())
                    .map_err(|error| store_err(error.to_string()))?;
            }
            match request {
                Some(request) => ask_wire_value_with_hire_titles(
                    store,
                    &request,
                    hire_change_titles_requested(&params),
                ),
                None => Ok(Value::Null),
            }
        }
        "supervisor_answer" | "supervisor_escalate" => {
            answer::supervisor_action(op, &params, store)
        }
        "attachment_content" => {
            let id = string_param(&params, "requestID")?;
            // Stamped by the transport from the daemon-attested fed-operator
            // principal; a caller-supplied value never survives to here.
            let operator_authenticated = params
                .get("callerOperatorAuthenticated")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            if operator_authenticated
                && store
                    .get(&id)
                    .map_err(|e| store_err(e.to_string()))?
                    .is_some_and(|ask| ask.recipient_kind == AskRecipientKind::Supervisor)
            {
                return Err(OpError {
                    detail: None,
                    code: "ask_not_found".into(),
                    message: "No ask with that id is waiting for the user.".into(),
                    retry_after_ms: None,
                });
            }
            let requested_index = params
                .get("index")
                .and_then(Value::as_u64)
                .and_then(|value| usize::try_from(value).ok());
            let explicit_artifact_id = params
                .get("artifactID")
                .or_else(|| params.get("artifact_id"))
                .and_then(Value::as_str);
            if explicit_artifact_id.is_none() {
                let index = requested_index
                    .ok_or_else(|| invalid("index must be a non-negative integer"))?;
                if let Some(attachment) = store
                    .ask_attachment_content(&id, index)
                    .map_err(|error| store_err(error.to_string()))?
                {
                    authorize_inline_attachment(
                        &id,
                        operator_authenticated,
                        artifact_route.as_ref(),
                        store,
                    )?;
                    return Ok(json!({
                        "requestID": id,
                        "index": index,
                        "title": attachment.title,
                        "mime": attachment.mime,
                        "byteCount": attachment.byte_count,
                        "contentB64": attachment.content_b64,
                    }));
                }
            }
            let artifact_id =
                attachment_artifact_id(&id, explicit_artifact_id, requested_index, store)?;
            let (record, caller) = authorized_attachment_artifact(
                &id,
                &artifact_id,
                operator_authenticated,
                artifact_route.as_ref(),
                store,
            )?;
            let read = prefrontal_core_module::artifacts_v2::dispatch(
                prefrontal_core_module::artifacts_v2::OP_READ,
                json!({
                    "artifact_id": artifact_id,
                    "offset": params.get("offset").and_then(Value::as_i64).unwrap_or(0),
                    "max_bytes": params
                        .get("maxBytes")
                        .or_else(|| params.get("max_bytes"))
                        .and_then(Value::as_i64),
                }),
                store.as_ref(),
                &caller,
            )
            .map_err(|error| OpError {
                detail: None,
                code: error.code,
                message: error.message,
                retry_after_ms: None,
            })?;
            let mut response = json!({
                "requestID": id,
                "artifactId": record.artifact_id,
                "title": record.title,
                "mime": record.mime,
                "byteCount": read["byte_count"],
                "sealed": read["sealed"],
                "offset": read["offset"],
                "nextOffset": read["next_offset"],
                "contentB64": read["content_b64"],
            });
            if let Some(digest) = read.get("digest") {
                response["digest"] = digest.clone();
            }
            insert_image_dimensions(&mut response, record.image_dimensions);
            Ok(response)
        }
        "request_clarification" => {
            let id = string_param(&params, "requestID")?;
            let text = string_param(&params, "requestText")?;
            // Clarification is a user action: only the daemon-attested operator
            // may file it, and only on asks addressed to the user. Any other
            // caller — including the ask's own head or worker session and any
            // unscoped direct caller that reaches here — is refused with the
            // same typed refusal the answer authority check uses, so a forged
            // "user asks for clarification" is never delivered to the agent
            // as if the user had asked. Missing and parent-session asks keep
            // the store's typed audience refusals below.
            let operator_authenticated = params
                .get("callerOperatorAuthenticated")
                .and_then(Value::as_bool)
                .unwrap_or(false);
            let is_user_ask = store
                .get(&id)
                .map_err(|error| store_err(error.to_string()))?
                .is_some_and(|request| request.recipient_kind == AskRecipientKind::User);
            if is_user_ask && !operator_authenticated {
                return Err(OpError { detail: None, code: "ask_answer_authority_required".into(),
                message: format!(
                    "ask.request_clarification {id} requires the operator's authenticated device; caller was outside that audience"
                ),
                retry_after_ms: None, });
            }
            if params
                .get("attachments")
                .is_some_and(|value| !value.is_null() && value != &json!([]))
            {
                return photo_response(&params, store, &id, "clarification", None);
            }
            let thread = store
                .request_ask_clarification_wire(&id, &text, timestamp_param(&params, "atMs"))
                .map_err(ask_write_err)?;
            Ok(json!({ "requestID": id, "thread": thread }))
        }
        "append_context" => {
            let id = string_param(&params, "requestID")?;
            let text = string_param(&params, "text")?;
            let attachments = parse_attachments(&params)?;
            // Same-session append works for workers and heads. Only a head's
            // own user ask can also be edited by a new session. Refuse missing
            // and foreign ids alike so a caller cannot discover another ask.
            let caller = opt_string(&params, "callerSession").unwrap_or_default();
            let owned = AskStore::get(store.as_ref(), &id)
                .map_err(|error| store_err(error.to_string()))?
                .is_some_and(|ask| {
                    prefrontal_core_module::broca_ask::session_is_asker(&ask, &caller)
                });
            if !owned
                && !store
                    .head_owns_user_ask(&id, caller_head_agent)
                    .map_err(|error| store_err(error.to_string()))?
            {
                return Err(OpError {
                    detail: None,
                    code: prefrontal_core_module::broca_ask::ASK_NOT_OWNER,
                    message: if caller_head_agent.is_some() {
                        "ask_not_owner: only the Fonso that filed this ask can add to it"
                            .to_string()
                    } else {
                        "ask_not_owner: only the ask's creator session may append clarification context".to_string()
                    },
                    retry_after_ms: None,
                });
            }
            let existing_bytes = store
                .ask_attachment_total_bytes(&id)
                .map_err(|error| store_err(error.to_string()))?
                .ok_or_else(|| invalid("ask not found"))?;
            validate_attachment_total(&attachments.inline, existing_bytes)?;
            let requested_artifact_ids = parse_artifact_ids(&params)?;
            let (artifact_ids, minted_ids) = resolve_attachment_artifacts(
                store,
                artifact_route.as_ref(),
                requested_artifact_ids,
                attachments,
            )?;
            for artifact_id in &artifact_ids {
                if store
                    .ask_has_artifact(&id, artifact_id)
                    .map_err(|error| store_err(error.to_string()))?
                {
                    return Err(invalid(format!(
                            "artifact {artifact_id} failed the duplicate-association check for ask {id}"
                        )));
                }
            }
            // A runner that lost the reply repeats the call; an identical
            // append right after the first answers with the entry already there.
            let appended = store
                .append_ask_context_unless_repeated(
                    &id,
                    &text,
                    &artifact_ids,
                    ASK_ATTACHMENTS_MAX_BYTES,
                    timestamp_param(&params, "atMs"),
                )
                .map_err(ask_write_err)?;
            let thread = appended.thread;
            let refresh = prefrontal_core_module::ask_attachment_refresh::refresh(
                store,
                &id,
                &caller,
                prefrontal_core_module::artifacts_v2::caller_from_route(
                    store,
                    artifact_route.as_ref().and_then(|route| route.principal),
                    artifact_route.as_ref().and_then(|route| route.project_id),
                ),
                &artifact_ids,
                timestamp_param(&params, "atMs"),
            );
            let mut result = json!({
                "requestID": id,
                "thread": thread,
                "attachments": store
                    .ask_artifact_pointers(&id)
                    .map_err(|error| store_err(error.to_string()))?,
            });
            prefrontal_core_module::ask_attachment_refresh::add_to_reply(&mut result, refresh);
            if appended.duplicate_of_recent {
                result["duplicate_of_recent"] = json!(true);
            }
            if !minted_ids.is_empty() {
                result["artifact_ids"] = json!(minted_ids);
                if minted_ids.len() == 1 {
                    result["artifact_id"] = json!(minted_ids[0]);
                }
            }
            Ok(result)
        }
        "get_active_for_task" => {
            let task_id = string_param(&params, "taskID")?;
            maybe_ask_wire_value(
                store,
                store
                    .get_active_for_task(&task_id)
                    .map_err(|e| store_err(e.to_string()))?,
            )
        }
        "list_pending_for_user" => {
            let scope = app_ask_scope(&params)?;
            let include_hire_change_titles = hire_change_titles_requested(&params);
            let Some(wire_cursor) = params.get("cursor") else {
                let asks = store
                    .list_app_asks_latest(scope)
                    .map_err(|error| store_err(error.to_string()))?;
                return ask_wire_values_with_hire_titles(store, asks, include_hire_change_titles);
            };
            let cursor = match wire_cursor {
                    Value::Null => None,
                    Value::String(text) if text.is_empty() => None,
                    Value::Object(fields) if fields.is_empty() => None,
                    value => Some(
                        serde_json::from_value::<prefrontal_core_store::AppAskCursor>(
                            value.clone(),
                        )
                        .map_err(|_| invalid("cursor must be the `more` object from the previous page, or null for the first page"))?,
                    ),
                };
            let (asks, more) = store
                .list_app_asks_page(scope, cursor.as_ref())
                .map_err(|error| store_err(error.to_string()))?;
            let mut page = json!({"asks": ask_wire_values_with_hire_titles(store, asks, include_hire_change_titles)?});
            if let Some(more) = more {
                page["more"] = to_value(more)?;
            }
            Ok(page)
        }
        "persist_answer" => {
            let id = string_param(&params, "requestID")?;
            require_answer_authority(&params, store, artifact_route.as_ref(), &id)?;
            let _move_answer = store
                .begin_move_sensitive_answer(&id)
                .map_err(|error| store_err(error.to_string()))?;
            if let Some(done) = answer::persist_selections_or_reply(&params, store, &id) {
                return done;
            }
            let has_photos = params
                .get("attachments")
                .is_some_and(|value| !value.is_null() && value != &json!([]));
            let is_form = store
                .get_ask_form(&id)
                .map_err(|error| store_err(error.to_string()))?
                .is_some();
            if has_photos
                && (params.get("reviewRound").is_some()
                    || is_form
                    || sent_param(&params, "answers").is_some()
                    || !store
                        .ask_supports_answer_photos(&id)
                        .map_err(ask_write_err)?)
            {
                return photo_response(&params, store, &id, "answer", None);
            }
            if params.get("reviewRound").is_some() {
                return persist_review_answer(&params, store, &id);
            }
            if is_form || sent_param(&params, "answers").is_some() {
                return persist_form_answer(&params, store, &id, is_form);
            }
            let answer = string_param(&params, "answer")?;
            let at = timestamp_param(&params, "answeredAt");
            let expected_revision = expected_revision_param(&params)?;
            // The answering surface may stamp its own session (the work(prompt)
            // answer leg does; the phone does not). The stamp lets the release
            // drive skip an answered-elsewhere notice the answerer would receive
            // about its own answer.
            let answered_by = opt_string(&params, "answeredBy");
            // A round-end spec owner-loop answer's reply says what happens to
            // the text beyond the chosen option, so no text is accepted silently.
            // The note is worked out before the answer is stored because the
            // campaign consumes the answer later, on its own drive.
            let ask_before =
                AskStore::get(store.as_ref(), &id).map_err(|error| store_err(error.to_string()))?;
            if let Some(refusal) = ask_before.as_ref().and_then(|ask| {
                if owner_loop_veto_notice(ask, Some(at)).is_some()
                    || owner_loop_veto_notice(ask, None).is_some()
                {
                    return None;
                }
                campaign_recovery_answer::persist_refusal(store.as_ref(), ask, &answer)
            }) {
                return Ok(refusal);
            }
            let owner_loop_note = if ask_before.as_ref().is_some_and(|ask| ask.answer.is_none()) {
                prefrontal_campaign::spec::runtime::owner_loop_answer_outcome(
                    store.as_ref(),
                    &id,
                    &answer,
                )
            } else {
                None
            };
            let with_owner_loop_note = |mut value: Value| {
                if let Some(note) = owner_loop_note.as_ref() {
                    if value["ok"] == json!(true) && value.get("ownerLoopOutcome").is_none() {
                        value["ownerLoopOutcome"] = json!(note);
                    }
                }
                value
            };
            if has_photos {
                return photo_response(&params, store, &id, "answer", owner_loop_note.as_deref());
            }
            match store
                .answer_parked_policy_ask_at_revision_with_channel(
                    &id,
                    &answer,
                    at,
                    answered_by.as_deref(),
                    expected_revision,
                    params
                        .get("_coreAnswerChannel")
                        .and_then(|value| serde_json::from_value(value.clone()).ok()),
                )
                .map_err(|error| store_err(error.to_string()))?
            {
                Some(PolicyParkAnswerResult::Authored {
                    request,
                    rule,
                    already_answered,
                }) => {
                    if !already_answered {
                        if let Some(ask) = ask_before.as_ref() {
                            let option = answer_option_label(ask, &answer);
                            record_head_user_ask_answered(store, ask, option.as_deref());
                        }
                    }
                    Ok(json!({
                        "ok": true,
                        "alreadyAnswered": already_answered,
                        "request": ask_wire_value(store, &request)?,
                        "policyRevision": rule.revision_at_write,
                    }))
                }
                Some(PolicyParkAnswerResult::Renudged(request)) => Ok(json!({
                    "ok": false,
                    "code": "unparseable_policy_verdict",
                    "renudged": true,
                    "request": ask_wire_value(store, &request)?,
                })),
                Some(PolicyParkAnswerResult::Other(result)) => {
                    let option = ask_before
                        .as_ref()
                        .and_then(|ask| answer_option_label(ask, &answer));
                    record_answer_activity_after_commit(
                        store,
                        ask_before.as_ref(),
                        &result,
                        option.as_deref(),
                    );
                    persist_result_to_json(store, result).map(with_owner_loop_note)
                }
                None => {
                    let result = store
                        .persist_answer_by_at_revision_with_channel(
                            &id,
                            &answer,
                            at,
                            answered_by.as_deref(),
                            expected_revision,
                            params
                                .get("_coreAnswerChannel")
                                .and_then(|value| serde_json::from_value(value.clone()).ok()),
                        )
                        .map_err(ask_write_err)?;
                    let option = ask_before
                        .as_ref()
                        .and_then(|ask| answer_option_label(ask, &answer));
                    record_answer_activity_after_commit(
                        store,
                        ask_before.as_ref(),
                        &result,
                        option.as_deref(),
                    );
                    persist_result_to_json(store, result).map(with_owner_loop_note)
                }
            }
        }
        "clear_answer" => {
            let id = string_param(&params, "requestID")?;
            let expected_revision = lifecycle_revision(&params, store, &id)?;
            store
                .clear_answer_at_revision(&id, expected_revision)
                .map_err(|e| store_err(e.to_string()))?;
            Ok(json!({ "ok": true }))
        }
        "mark_consumed" => {
            let id = string_param(&params, "requestID")?;
            let at = timestamp_param(&params, "consumedAt");
            let expected_revision = lifecycle_revision(&params, store, &id)?;
            // Without a revision (one-question asks) these lifecycle ops use the
            // unguarded store calls; a form write passes the revision the caller read.
            let consumed = if expected_revision.is_none() {
                store.mark_consumed_by(&id, at, params.get("claimID").and_then(Value::as_str))
            } else {
                store.mark_consumed_by_at_revision(
                    &id,
                    at,
                    params.get("claimID").and_then(Value::as_str),
                    expected_revision,
                )
            };
            Ok(Value::Bool(consumed.map_err(|e| store_err(e.to_string()))?))
        }
        "mark_answer_delivered" => {
            let id = string_param(&params, "requestID")?;
            let at = timestamp_param(&params, "atMs");
            let expected_revision = lifecycle_revision(&params, store, &id)?;
            let result = match (
                params.get("claimID").and_then(Value::as_str),
                expected_revision,
            ) {
                (Some(claimant), None) => store.mark_answer_delivered_by(&id, at, claimant),
                (Some(claimant), Some(_)) => {
                    store.mark_answer_delivered_by_at_revision(&id, at, claimant, expected_revision)
                }
                (None, _) => store.mark_answer_delivered_at_revision(&id, at, expected_revision),
            };
            Ok(Value::Bool(
                result.map_err(|error| store_err(error.to_string()))?,
            ))
        }
        "release_claim" => {
            let id = string_param(&params, "requestID")?;
            let claimant = string_param(&params, "claimID")?;
            if claimant.is_empty() {
                return Err(invalid("claimID must not be empty"));
            }
            let expected_revision = lifecycle_revision(&params, store, &id)?;
            match expected_revision {
                None => store.release_claim(&id, &claimant),
                Some(_) => store
                    .release_claim_at_revision(&id, &claimant, expected_revision)
                    .map(|_| ()),
            }
            .map_err(|e| store_err(e.to_string()))?;
            Ok(json!({ "ok": true }))
        }
        "clear_consumed" => {
            let id = string_param(&params, "requestID")?;
            let expected_revision = lifecycle_revision(&params, store, &id)?;
            store
                .clear_consumed_at_revision(&id, expected_revision)
                .map_err(|e| store_err(e.to_string()))?;
            Ok(json!({ "ok": true }))
        }
        "mark_auto_proceeded" => {
            let id = string_param(&params, "requestID")?;
            let at = timestamp_param(&params, "at");
            let expected_revision = lifecycle_revision(&params, store, &id)?;
            Ok(Value::Bool(
                store
                    .mark_auto_proceeded_at_revision(&id, at, expected_revision)
                    .map_err(|e| store_err(e.to_string()))?
                    .is_some(),
            ))
        }
        "clear_auto_proceeded" => {
            let id = string_param(&params, "requestID")?;
            let expected_revision = lifecycle_revision(&params, store, &id)?;
            store
                .clear_auto_proceeded_at_revision(&id, expected_revision)
                .map_err(|e| store_err(e.to_string()))?;
            Ok(json!({ "ok": true }))
        }
        "reassign_owner" => {
            let id = string_param(&params, "requestID")?;
            let owner = string_param(&params, "newOwner")?;
            store
                .reassign_owner(&id, &owner)
                .map_err(|e| store_err(e.to_string()))?;
            Ok(json!({ "ok": true }))
        }
        "resolve_user_ask" => resolve_user_ask(&params, store, caller_head_agent, None),
        "resolve_user_ask_checked" => {
            // The app names the revision it showed. It is required, and checked
            // before the ask is read, so a malformed request changes nothing.
            let expected_revision = required_expected_revision(&params)?;
            resolve_user_ask(&params, store, caller_head_agent, Some(expected_revision))
        }
        "update_user_ask" => {
            // Revise an open user ask in place. The id never changes: heads wire
            // board waits and messages to it, and a successor id broke every one
            // of those references. Omitted fields keep their stored values, so
            // an update is a patch to the decision, not a fresh decision.
            let request_id = string_param(&params, "requestID")?;
            let asker_session_id = string_param(&params, "askerSessionID")?;
            let at = timestamp_param(&params, "at");
            let Some(existing) = store
                .get(&request_id)
                .map_err(|error| store_err(error.to_string()))?
            else {
                return Ok(json!({ "status": "not_found", "request": null }));
            };
            if !existing.recipient_kind.is_head_ask() {
                return Err(invalid("only the asker may update a user ask"));
            }
            if existing.asker_session_id != asker_session_id
                && !store
                    .head_owns_user_ask(&request_id, caller_head_agent)
                    .map_err(|error| store_err(error.to_string()))?
            {
                if caller_head_agent.is_some() && existing.recipient_kind == AskRecipientKind::User
                {
                    return Ok(json!({ "status": "not_found", "request": null }));
                }
                return Err(invalid("only the asker may update a user ask"));
            }
            if existing.purpose == AskPurpose::General {
                if let Some(question) = ["question", "title"]
                    .into_iter()
                    .find_map(|key| params.get(key).and_then(Value::as_str))
                {
                    validate_user_ask_question(question)?;
                }
            }
            // The shape decision runs on the raw params, before the merge below
            // fills absent keys from the stored record.
            let stored_form = store
                .get_ask_form(&request_id)
                .map_err(|error| store_err(error.to_string()))?;
            let follow_up = params
                .get("followUp")
                .or_else(|| params.get("follow_up"))
                .and_then(Value::as_bool)
                == Some(true);
            if follow_up {
                let errors = [
                    "title",
                    "whyItMatters",
                    "scope",
                    "context",
                    "attachments",
                    "artifact_ids",
                    "reversibility",
                    "materialDamage",
                    "urgency",
                    "question",
                    "options",
                    "recommended",
                    "defaultDecision",
                    "answerKind",
                ]
                .into_iter()
                .filter(|key| params.get(*key).is_some())
                .map(|key| FormError {
                    question_id: None,
                    option_id: None,
                    field: key.into(),
                    reason: "field_not_allowed".into(),
                })
                .collect::<Vec<_>>();
                if !errors.is_empty() {
                    return Ok(invalid_form_reply(errors));
                }
                let Some(form) = stored_form.as_ref() else {
                    return Ok(ask_refusal_reply(
                        "follow_up_not_allowed",
                        "Only an answered or silence-resolved form can have a follow-up.",
                    ));
                };
                let earlier = form
                    .rounds
                    .iter()
                    .flat_map(|round| round.questions.clone())
                    .collect::<Vec<_>>();
                let questions = params.get("questions").cloned().unwrap_or(Value::Null);
                if let Err(errors) =
                    validate_form(Some(&json!(form.title)), &questions, &earlier, &[], 3)
                {
                    return Ok(invalid_form_reply(errors));
                }
                // Recompute from stored framing, anchored at the new round rather than creation.
                let Some(kept) = store
                    .get(&request_id)
                    .map_err(|error| store_err(error.to_string()))?
                else {
                    return Ok(json!({"status":"not_found", "request":null}));
                };
                if store
                    .get_ask_form(&request_id)
                    .map_err(|error| store_err(error.to_string()))?
                    .is_none_or(|current| current.revision != form.revision)
                {
                    return Ok(ask_refusal_reply("conflict", "The form revision changed."));
                }
                let input: RecordAskInput = decode(
                    serde_json::to_value(&kept).map_err(|e| invalid(e.to_string()))?,
                    "ask.update_user_ask",
                )?;
                let mut input = input;
                input.asked_at = Some(at);
                let caller_directory = resolve_caller_directory(&params, route_project_root, store);
                let prepared = prepare_record_input(input, at, || {
                    edited_ask_autonomy(
                        store,
                        &request_id,
                        caller_directory.as_deref().map(Path::new),
                    )
                })?;
                let result = store.follow_up_user_ask_form(
                    &request_id,
                    &existing.asker_session_id,
                    &questions,
                    Some(expected_revision_param(&params)?.unwrap_or(form.revision)),
                    prepared.input.silence_policy,
                    at,
                );
                return match result {
                    Ok(UpdateUserAskResult::Updated(request)) => {
                        let refresh = refresh_with_failure_notes(
                            store,
                            &request_id,
                            &asker_session_id,
                            prefrontal_core_module::artifacts_v2::caller_from_route(
                                store,
                                artifact_route.as_ref().and_then(|route| route.principal),
                                artifact_route.as_ref().and_then(|route| route.project_id),
                            ),
                            &[],
                            at,
                            FailureNotes::ChangedSourcesOnly,
                        );
                        let request = store
                            .get(&request_id)
                            .map_err(|error| store_err(error.to_string()))?
                            .unwrap_or(request);
                        let mut reply = json!({
                            "status": "updated", "followUp": true, "mode": record_mode(&request)?,
                            "request": ask_wire_value(store, &request)?, "warning": prepared.warning,
                        });
                        prefrontal_core_module::ask_attachment_refresh::add_to_reply(
                            &mut reply, refresh,
                        );
                        Ok(reply)
                    }
                    Ok(UpdateUserAskResult::NotAsker) => {
                        Err(invalid("only the asker may update a general user ask"))
                    }
                    Ok(_) => Ok(json!({"status":"not_found", "request":null})),
                    Err(error) => form_write_reply(error),
                };
            }
            let sends_form = sends_form_shape(&params);
            let sends_single = sends_single_shape(&params);
            if sends_form && sends_single {
                let mut errors = mixed_input_errors(&params);
                errors.extend(form_patch_errors(stored_form.as_ref(), &params));
                return Ok(invalid_form_reply(errors));
            }
            if stored_form.is_some() && sends_single {
                return Ok(ask_refusal_reply(
                    "answer_kind_change",
                    format!("Ask {request_id} is a form. Update it with title and questions."),
                ));
            }
            if stored_form.is_none() && sends_form {
                return Ok(ask_refusal_reply(
                    "answer_kind_change",
                    format!("Ask {request_id} has one question. It cannot become a form."),
                ));
            }
            let form_expected_revision = match stored_form.as_ref() {
                // An update is a patch, so a caller may leave the revision out;
                // the store's write is still guarded by the revision read here.
                Some(form) => Some(expected_revision_param(&params)?.unwrap_or(form.revision)),
                None => None,
            };
            let recommended = recommended_option_param(&params)?;
            let caller_directory = resolve_caller_directory(&params, route_project_root, store);
            let mut merged = params.clone();
            let stored = serde_json::to_value(&existing).map_err(|e| invalid(e.to_string()))?;
            let merged_object = merged
                .as_object_mut()
                .ok_or_else(|| invalid("ask.update_user_ask params must be an object"))?;
            // New options without an explicit answer kind re-derive the kind from
            // the options, so clearing the options does not leave a stale pick.
            let options_supplied = merged_object.contains_key("options");
            // A form keeps its question set in `title` and `questions`: the merge
            // must not fill single-question keys from the stored record, and
            // `question` carries the title the store will write.
            const FORM_UNMERGED: [&str; 4] =
                ["question", "options", "defaultDecision", "answerKind"];
            for field in [
                "question",
                "context",
                "whyItMatters",
                "reversibility",
                "scope",
                "materialDamage",
                "defaultDecision",
                "options",
                "answerKind",
                "urgency",
            ] {
                if field == "answerKind" && options_supplied {
                    continue;
                }
                if stored_form.is_some() && FORM_UNMERGED.contains(&field) {
                    merged_object.remove(field);
                    continue;
                }
                let absent = merged_object.get(field).is_none_or(Value::is_null);
                if absent {
                    match stored.get(field) {
                        Some(value) => {
                            merged_object.insert(field.to_string(), value.clone());
                        }
                        None => {
                            merged_object.remove(field);
                        }
                    }
                }
            }
            for field in ["requestID", "askedAt", "blocking", "silencePolicy", "refs"] {
                merged_object.remove(field);
            }
            merged_object.insert("recipientKind".to_string(), json!("user"));
            if let Some(form) = stored_form.as_ref() {
                let errors = form_patch_errors(Some(form), &params);
                if !errors.is_empty() {
                    return Ok(invalid_form_reply(errors));
                }
                let title = sent_param(&params, "title")
                    .and_then(Value::as_str)
                    .unwrap_or(&form.title);
                merged_object.insert("question".to_string(), json!(title));
            }
            ask_render::normalize_options_in_params(&mut merged);
            let mut link_fields = merged.clone();
            if let Some(form) = stored_form.as_ref() {
                if sent_param(&link_fields, "questions").is_none() {
                    link_fields["questions"] = json!(form
                        .rounds
                        .iter()
                        .flat_map(|round| round.questions.iter())
                        .collect::<Vec<_>>());
                }
            }
            let mut desired: RecordAskInput = decode(merged, "ask.update_user_ask")?;
            // An omitted recommendation is a patch field like the rest: the
            // stored one carries over. It is checked against the merged options,
            // so new options that drop it are refused by the same exact-match
            // check a sent recommendation gets.
            let recommended = match recommended {
                Some(sent) => Some(sent),
                None if stored_form.is_none() => existing
                    .options
                    .iter()
                    .flatten()
                    .find(|option| option.recommended == Some(true))
                    .map(|option| option.label.clone()),
                None => None,
            };
            apply_recommended_option(&mut desired.options, recommended.as_deref())?;
            if stored_form.is_none() && desired.question.trim().is_empty() {
                return Err(invalid("an updated ask still needs a question"));
            }
            let is_review = store
                .review_for_ask(&request_id)
                .map_err(|error| store_err(error.to_string()))?
                .is_some();
            let prepare =
                if stored_form.is_some() || existing.purpose != AskPurpose::General || is_review {
                    prepare_record_input
                } else {
                    prepare_single_record_input
                };
            let prepared = prepare(desired, at, || {
                edited_ask_autonomy(
                    store,
                    &request_id,
                    caller_directory.as_deref().map(Path::new),
                )
            })?;

            // Either attachment representation supplied replaces the whole evidence
            // set; supplying neither keeps it, before text-discovered links are added.
            let evidence_supplied = params.as_object().is_some_and(|object| {
                object.contains_key("attachments") || object.contains_key("artifact_ids")
            });
            let (attachments, mut artifact_ids, mut minted_ids) = if evidence_supplied {
                let parsed = parse_attachments(&params)?;
                validate_attachment_total(&parsed.inline, 0)?;
                let requested_artifact_ids = parse_artifact_ids(&params)?;
                let (artifact_ids, minted_ids) = resolve_attachment_artifacts(
                    store,
                    artifact_route.as_ref(),
                    requested_artifact_ids,
                    parsed,
                )?;
                (Some(Vec::new()), Some(artifact_ids), minted_ids)
            } else {
                (None, None, Vec::new())
            };
            if is_review
                && evidence_supplied
                && attachments.as_ref().is_none_or(Vec::is_empty)
                && artifact_ids.as_ref().is_none_or(Vec::is_empty)
            {
                return Err(OpError { detail: None, code: "review_subject_required".into(),
                message: "A review's question must keep the file or diff it's about, so this update can't remove its attachment. Nothing was changed. To show a new version, call review with action round."
                    .into(),
                retry_after_ms: None, });
            }
            let link_artifact_ids = match &artifact_ids {
                Some(ids) => Some(ids.clone()),
                None => match store.ask_artifact_pointers(&request_id) {
                    Ok(pointers) => Some(
                        pointers
                            .into_iter()
                            .map(|pointer| pointer.artifact_id)
                            .collect(),
                    ),
                    Err(error) => {
                        eprintln!("[{PREFRONTAL_MODULE_ID}] ask auto-links skipped for {asker_session_id}: {error}");
                        None
                    }
                },
            };
            if let Some(mut link_artifact_ids) = link_artifact_ids {
                let before = link_artifact_ids.len();
                maybe_auto_attach_links(
                    &link_fields,
                    &asker_session_id,
                    &mut link_artifact_ids,
                    &mut minted_ids,
                    store,
                    artifact_route.as_ref(),
                );
                if link_artifact_ids.len() != before {
                    artifact_ids = Some(link_artifact_ids);
                }
            }

            let input = prepared.input;
            if artifact_ids.is_some() {
                prefrontal_core_module::artifacts_v2::cache_ask_attachment_sha256(
                    store,
                    &request_id,
                )
                .map_err(|error| OpError {
                    detail: None,
                    code: error.code.into(),
                    message: error.message,
                    retry_after_ms: None,
                })?;
            }
            let update = UpdateUserAskInput {
                request_id: request_id.clone(),
                asker_session_id: existing.asker_session_id,
                question: input.question,
                context: input.context,
                why_it_matters: input.why_it_matters,
                reversibility: input.reversibility,
                scope: input.scope,
                material_damage: input.material_damage,
                default_decision: input.default_decision,
                options: input.options,
                answer_kind: input.answer_kind,
                urgency: input.urgency,
                silence_policy: input.silence_policy,
                attachments,
                artifact_ids,
                at,
            };
            let explicit_artifacts = if evidence_supplied {
                update.artifact_ids.clone().unwrap_or_default()
            } else {
                Vec::new()
            };
            let result = if stored_form.is_some() {
                match store.update_user_ask_form(
                    &update,
                    sent_param(&params, "title"),
                    sent_param(&params, "questions"),
                    form_expected_revision,
                    ASK_ATTACHMENTS_MAX_BYTES,
                ) {
                    Ok(result) => result,
                    Err(error) => return form_write_reply(error),
                }
            } else {
                store
                    .update_user_ask(&update, ASK_ATTACHMENTS_MAX_BYTES)
                    .map_err(ask_write_err)?
            };
            let (mut status, request) = match result {
                UpdateUserAskResult::Updated(request) => ("updated", Some(request)),
                UpdateUserAskResult::Unchanged(request) => ("unchanged", Some(request)),
                UpdateUserAskResult::AlreadyAnswered(request) => {
                    ("already_answered", Some(request))
                }
                UpdateUserAskResult::AlreadyResolved(request) => {
                    ("already_resolved", Some(request))
                }
                UpdateUserAskResult::NotFound => ("not_found", None),
                UpdateUserAskResult::NotAsker => {
                    return Err(invalid("only the asker may update a user ask"));
                }
            };
            let refresh = if status == "updated" || status == "unchanged" {
                refresh_with_failure_notes(
                    store,
                    &request_id,
                    &asker_session_id,
                    prefrontal_core_module::artifacts_v2::caller_from_route(
                        store,
                        artifact_route.as_ref().and_then(|route| route.principal),
                        artifact_route.as_ref().and_then(|route| route.project_id),
                    ),
                    &explicit_artifacts,
                    at,
                    if evidence_supplied {
                        FailureNotes::All
                    } else {
                        FailureNotes::ChangedSourcesOnly
                    },
                )
            } else {
                Vec::new()
            };
            let request = if refresh.iter().any(|report| report["refreshed"] == true) {
                status = "updated";
                store
                    .get(&request_id)
                    .map_err(|error| store_err(error.to_string()))?
            } else {
                request
            };
            let mut reply = json!({
                "status": status,
                "request": maybe_ask_wire_value(store, request.clone())?,
                "warning": if status == "updated" { prepared.warning } else { None },
            });
            prefrontal_core_module::ask_attachment_refresh::add_to_reply(&mut reply, refresh);
            if let Some(request) = request
                .as_ref()
                .filter(|_| status == "updated" || status == "unchanged")
            {
                reply["mode"] = json!(record_mode(request)?);
            }
            if !minted_ids.is_empty() {
                reply["artifact_ids"] = json!(minted_ids);
                if minted_ids.len() == 1 {
                    reply["artifact_id"] = json!(minted_ids[0]);
                }
            }
            Ok(reply)
        }
        "mark_canceled_for_task" => {
            let task_id = string_param(&params, "taskID")?;
            let at = timestamp_param(&params, "canceledAt");
            ask_wire_values(
                store,
                store
                    .mark_canceled_for_task(&task_id, at)
                    .map_err(|e| store_err(e.to_string()))?,
            )
        }
        "mark_canceled_by_request_id" => {
            let id = string_param(&params, "requestID")?;
            let at = timestamp_param(&params, "canceledAt");
            store
                .mark_canceled_by_request_id(&id, at)
                .map_err(|e| store_err(e.to_string()))?;
            Ok(json!({ "ok": true }))
        }
        "mark_renudged" => {
            let ids = params
                .get("ids")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v.as_str().map(str::to_string))
                        .collect::<Vec<_>>()
                })
                .ok_or_else(|| invalid("missing array param 'ids'"))?;
            let at = timestamp_param(&params, "nudgedAt");
            // `delivered` defaults true (the wire caller already attempted delivery); a caller
            // that only wants to advance the debounce anchor passes delivered=false.
            let delivered = params
                .get("delivered")
                .and_then(Value::as_bool)
                .unwrap_or(true);
            store
                .mark_renudged(&ids, at, delivered)
                .map_err(|e| store_err(e.to_string()))?;
            Ok(json!({ "ok": true }))
        }
        other => Err(OpError {
            detail: None,
            code: "unknown_method",
            message: format!("unknown method 'ask.{other}'"),
            retry_after_ms: None,
        }),
    }
}

#[cfg(test)]
mod tests;
