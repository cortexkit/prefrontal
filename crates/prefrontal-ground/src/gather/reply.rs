//! Strict model-facing decoder for gather final replies.

use std::collections::HashSet;
use std::fmt;

use prefrontal_core::evidence::types::{OmissionWhy, OMISSION_WHY_VARIANTS};
use serde::{de, Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

/// Why a gatherer left a question unanswered.
const UNANSWERED_REASONS: &[&str] = &[
    "external_source_not_permitted",
    "root_unavailable",
    "budget_exhausted",
    "source_unavailable",
    "ask_expired",
    "evidence_insufficient",
];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GatherReplyDraft {
    pub interpretation: String,
    pub snippets: Vec<GatherReplySnippet>,
    // A reply that omitted nothing has nothing to list; requiring the empty
    // array would refuse whole gathers from models that leave it out.
    #[serde(default)]
    pub omissions: Vec<GatherReplyOmission>,
    #[serde(default)]
    pub answers: Vec<GatherReplyAnswer>,
    #[serde(default)]
    pub unanswered: Vec<GatherReplyUnanswered>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GatherReplySnippet {
    pub id: String,
    pub path: String,
    pub start_line: u32,
    pub end_line: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub complete: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GatherReplyOmission {
    pub id: String,
    pub what: String,
    pub why: OmissionWhy,
    pub detail: String,
}

/// The members an omission is decoded from; every other member is dropped
/// before decoding (see [`drop_unknown_omission_members`]). Keep in step with
/// [`GatherReplyOmission`].
const OMISSION_MEMBERS: &[&str] = &["id", "what", "why", "detail"];

/// One change the decoder made instead of refusing the reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GatherReplyRepair {
    DroppedOmissionField { omission_id: String, field: String },
    DroppedAnsweredUnanswered { question_id: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GatherReplyAnswer {
    pub question_id: String,
    pub statement: String,
    pub citations: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GatherReplyUnanswered {
    pub question_id: String,
    pub reason: GatherReplyUnansweredReason,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GatherReplyUnansweredReason(&'static str);

impl GatherReplyUnansweredReason {
    pub const fn as_str(self) -> &'static str {
        self.0
    }
}

impl Serialize for GatherReplyUnansweredReason {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for GatherReplyUnansweredReason {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let wire = String::deserialize(deserializer)?;
        UNANSWERED_REASONS
            .iter()
            .find(|reason| **reason == wire)
            .map(|reason| Self(reason))
            .ok_or_else(|| de::Error::custom(format!("unknown unanswered reason `{wire}`")))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatherReplyRefusalCode {
    MissingJson,
    InvalidJson,
    DecodeRefused,
}

impl GatherReplyRefusalCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::MissingJson => "missing_json",
            Self::InvalidJson => "invalid_json",
            Self::DecodeRefused => "decode_refused",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatherReplyRefusal {
    pub code: GatherReplyRefusalCode,
    pub message: String,
}

impl GatherReplyRefusal {
    fn new(code: GatherReplyRefusalCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

impl fmt::Display for GatherReplyRefusal {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for GatherReplyRefusal {}

/// Decode one final reply, accepting either a JSON fence or a bare JSON object.
pub fn decode_gather_reply(text: &str) -> Result<GatherReplyDraft, GatherReplyRefusal> {
    decode_gather_reply_with_repairs(text).map(|(draft, _)| draft)
}

/// Decode one final reply and report repairs that preserve its evidence.
///
/// An omission is a note about evidence the model did not read; an extra member
/// on one (a live opus gather added `"path_note": ""`) says nothing about the
/// snippets, yet refusing it threw away a 35-snippet gather. Unknown omission
/// members are dropped and returned so the caller can log and record them. The
/// top level, snippets, answers and unanswered items stay strict: an unknown
/// member there may change what the evidence means. When a question appears in
/// both lists, the answer wins; repeated or empty ids within either list are
/// still refused before any entries are dropped.
pub fn decode_gather_reply_with_repairs(
    text: &str,
) -> Result<(GatherReplyDraft, Vec<GatherReplyRepair>), GatherReplyRefusal> {
    let mut refusal = None;
    for candidate in reply_json_candidates(text).rev().map(str::trim) {
        let parsed = serde_json::from_str::<Value>(candidate);
        // On refusal, use the same largest parsed object as consult extraction.
        // If no object parses or sizes tie, keep the newer candidate's error.
        let object_len = parsed
            .as_ref()
            .is_ok_and(Value::is_object)
            .then_some(candidate.len());
        let decoded = parsed
            .or_else(|_| parse_json_with_trailing_commas(candidate))
            .and_then(decode_gather_candidate);
        match decoded {
            Ok(reply) => return Ok(reply),
            Err(error) => {
                if refusal.as_ref().is_none_or(|(len, _)| object_len > *len) {
                    refusal = Some((object_len, error));
                }
            }
        }
    }
    Err(refusal.map(|(_, error)| error).unwrap_or_else(|| {
        GatherReplyRefusal::new(
            GatherReplyRefusalCode::MissingJson,
            "final assistant message did not contain a fenced JSON block or balanced JSON object",
        )
    }))
}

fn decode_gather_candidate(
    mut value: Value,
) -> Result<(GatherReplyDraft, Vec<GatherReplyRepair>), GatherReplyRefusal> {
    let mut repairs = drop_unknown_omission_members(&mut value);
    let mut draft: GatherReplyDraft = serde_json::from_value(value).map_err(|error| {
        GatherReplyRefusal::new(GatherReplyRefusalCode::DecodeRefused, error.to_string())
    })?;
    validate_gather_reply(&draft).map_err(|message| {
        GatherReplyRefusal::new(GatherReplyRefusalCode::DecodeRefused, message)
    })?;
    let answered: HashSet<_> = draft
        .answers
        .iter()
        .map(|a| a.question_id.as_str())
        .collect();
    draft.unanswered.retain(|entry| {
        if answered.contains(entry.question_id.as_str()) {
            repairs.push(GatherReplyRepair::DroppedAnsweredUnanswered {
                question_id: entry.question_id.clone(),
            });
            false
        } else {
            true
        }
    });
    Ok((draft, repairs))
}

/// The repair note on a successful harvest's attempt row. It carries no
/// `class`, so nothing reads it as a failure of the attempt.
pub fn gather_reply_repair_note(repairs: &[GatherReplyRepair]) -> Value {
    let mut fields = Vec::new();
    let mut unanswered = Vec::new();
    for repair in repairs {
        match repair {
            GatherReplyRepair::DroppedOmissionField { omission_id, field } => {
                fields.push(serde_json::json!({"omission": omission_id, "field": field}));
            }
            GatherReplyRepair::DroppedAnsweredUnanswered { question_id } => {
                unanswered.push(question_id);
            }
        }
    }
    let mut note = serde_json::json!({
        "code": GATHER_REPLY_REPAIRED_CODE,
        "dropped_omission_fields": fields.len(),
        "fields": fields,
    });
    if !unanswered.is_empty() {
        note["dropped_unanswered_question_ids"] = serde_json::json!(unanswered);
    }
    note
}

/// The attempt note code for a gather reply the decoder repaired.
pub const GATHER_REPLY_REPAIRED_CODE: &str = "gather_reply_repaired";

/// Remove every member of every omission object that the omission contract does
/// not name, returning what was removed in reply order. Anything that is not an
/// array of objects is left for the strict decode to judge.
fn drop_unknown_omission_members(value: &mut Value) -> Vec<GatherReplyRepair> {
    let mut dropped = Vec::new();
    let Some(omissions) = value.get_mut("omissions").and_then(Value::as_array_mut) else {
        return dropped;
    };
    for omission in omissions.iter_mut() {
        let Some(members) = omission.as_object_mut() else {
            continue;
        };
        let omission_id = members
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string();
        let unknown = members
            .keys()
            .filter(|name| !OMISSION_MEMBERS.contains(&name.as_str()))
            .cloned()
            .collect::<Vec<_>>();
        for field in unknown {
            members.remove(&field);
            dropped.push(GatherReplyRepair::DroppedOmissionField {
                omission_id: omission_id.clone(),
                field,
            });
        }
    }
    dropped
}

fn validate_gather_reply(draft: &GatherReplyDraft) -> Result<(), String> {
    if draft.interpretation.trim().is_empty() {
        return Err("interpretation must not be empty".to_string());
    }

    // Empty or repeated ids, and citations of ids no snippet has, are label
    // defects the fold repairs and reports in its fold notes; refusing here
    // would discard every snippet the reply resolved.
    for snippet in &draft.snippets {
        validate_reply_id(&snippet.id)?;
        if snippet.path.trim().is_empty()
            || snippet.start_line == 0
            || snippet.end_line < snippet.start_line
        {
            return Err(format!(
                "snippet `{}` has an invalid path or line range",
                snippet.id
            ));
        }
    }
    for omission in &draft.omissions {
        validate_reply_id(&omission.id)?;
    }

    let mut question_ids = HashSet::new();
    for answer in &draft.answers {
        if answer.question_id.trim().is_empty() || !question_ids.insert(answer.question_id.as_str())
        {
            return Err(format!(
                "answer question id `{}` is empty or duplicated",
                answer.question_id
            ));
        }
    }
    question_ids.clear();
    for unanswered in &draft.unanswered {
        if unanswered.question_id.trim().is_empty()
            || !question_ids.insert(unanswered.question_id.as_str())
        {
            return Err(format!(
                "unanswered question id `{}` is empty or duplicated",
                unanswered.question_id
            ));
        }
    }
    Ok(())
}

fn validate_reply_id(id: &str) -> Result<(), String> {
    if id.starts_with("module:") {
        return Err(format!(
            "reply unit id `{id}` uses the reserved `module:` prefix"
        ));
    }
    Ok(())
}

/// A typed example serialized by the same serde implementation as live replies.
pub fn gather_reply_example_json() -> String {
    serde_json::to_string_pretty(&gather_reply_example())
        .expect("the gather reply contract example serializes")
}

/// Render the model contract from the reply decoder and its closed vocabularies.
pub fn derive_gather_reply_contract(title: &str) -> String {
    let why_variants = OMISSION_WHY_VARIANTS
        .iter()
        .map(|why| why.as_str())
        .collect::<Vec<_>>()
        .join(" | ");
    let reason_variants = UNANSWERED_REASONS.join(" | ");
    let example = gather_reply_example_json();

    format!(
        r#"OUTPUT CONTRACT ({title})
Reply with exactly one JSON code block and nothing else. The object, each snippet, each answer, and each unanswered item reject unknown fields. An omission's unknown fields are dropped and recorded as a repair, so put nothing an omission needs outside `id`, `what`, `why`, and `detail`. Field names use the camelCase spelling shown here.

```json
{example}
```

Rules:
- `interpretation` and `snippets` are required. `omissions` may be omitted when nothing was omitted; `answers` and `unanswered` may be omitted when there are no questions.
- Each snippet is a repository-root-relative pointer. `id`, `path`, `startLine`, and `endLine` are required. `language` and `complete` are optional. Do not include source text, a root, a citation, or repository provenance; the module reads and roots the bytes.
- Snippet and omission ids are non-empty, unique across both arrays, and must not start with `module:`.
- Each omission requires `id`, `what`, `why`, and `detail`. `why` is exactly one of: {why_variants}.
- Each answer requires `questionId`, `statement`, and `citations`. Citations contain snippet ids from this reply.
- Each unanswered item requires `questionId` and `reason`. `reason` is exactly one of: {reason_variants}.
- Use each question's exact `questionId` from the request in both `answers` and `unanswered`; do not renumber questions that already have ids. Only when the request supplies no question ids, use `q1`, `q2`, and so on in the order the questions were asked. Emit at most one answer or unanswered item for each question.
- Do not add `roots`, `units`, `kind`, or `type` discriminators."#
    )
}

fn gather_reply_example() -> GatherReplyDraft {
    GatherReplyDraft {
        interpretation: "Inspect the request against repository evidence.".to_string(),
        snippets: vec![GatherReplySnippet {
            id: "snippet-1".to_string(),
            path: "src/example.rs".to_string(),
            start_line: 10,
            end_line: 24,
            language: Some("rust".to_string()),
            complete: Some(false),
        }],
        omissions: vec![GatherReplyOmission {
            id: "omission-1".to_string(),
            what: "A relevant lead not inspected".to_string(),
            why: OmissionWhy::Budget,
            detail: "The exploration budget ended before this lead was read.".to_string(),
        }],
        answers: vec![GatherReplyAnswer {
            question_id: "q1".to_string(),
            statement: "The example definition handles the requested behavior.".to_string(),
            citations: vec!["snippet-1".to_string()],
        }],
        unanswered: vec![GatherReplyUnanswered {
            question_id: "q2".to_string(),
            reason: GatherReplyUnansweredReason("evidence_insufficient"),
        }],
    }
}

fn parse_json_with_trailing_commas(json_text: &str) -> Result<Value, GatherReplyRefusal> {
    serde_json::from_str(&strip_trailing_json_commas(json_text)).map_err(|error| {
        GatherReplyRefusal::new(
            GatherReplyRefusalCode::InvalidJson,
            format!("could not parse final JSON: {error}"),
        )
    })
}

/// Candidate JSON fence bodies and raw objects, in the order they appear.
/// An object inside a valid JSON object or a fence is not a separate reply.
pub fn reply_json_candidates(mut text: &str) -> impl DoubleEndedIterator<Item = &str> {
    let mut candidates = Vec::new();
    while let Some(start) = text.find(['{', '`']) {
        text = &text[start..];
        if let Some(rest) = text.strip_prefix("```") {
            if let Some((language, body)) = rest.split_once('\n') {
                let language = language.trim();
                let json = language.is_empty() || language.eq_ignore_ascii_case("json");
                let close = if json {
                    first_fence_outside_json_string(body).or_else(|| body.find("```"))
                } else {
                    body.find("```")
                };
                if let Some(close) = close {
                    if json {
                        candidates.push(&body[..close]);
                    }
                    text = &body[close + 3..];
                    continue;
                }
            }
            text = rest;
            continue;
        }
        if text.starts_with('{') {
            let mut stream = serde_json::Deserializer::from_str(text).into_iter::<Value>();
            if matches!(stream.next(), Some(Ok(_))) {
                let end = stream.byte_offset();
                candidates.push(&text[..end]);
                text = &text[end..];
                continue;
            }
            if let Some(end) = balanced_object_end(text) {
                let object = &text[..end];
                candidates.push(object);
                // A repaired object still owns its nested objects and strings.
                if serde_json::from_str::<Value>(&strip_trailing_json_commas(object)).is_ok() {
                    text = &text[end..];
                    continue;
                }
            }
        }
        // A brace in prose cannot prevent a later object from being tried.
        text = &text[1..];
    }
    candidates.into_iter()
}

/// Byte offset of the first run of three backticks in `body` that is not
/// inside a JSON string literal. Backticks inside a string are content (a
/// quoted code block), not a Markdown fence.
pub fn first_fence_outside_json_string(body: &str) -> Option<usize> {
    let mut in_string = false;
    let mut escaped = false;
    for (index, ch) in body.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
            continue;
        }
        if ch == '"' {
            in_string = true;
        } else if body[index..].starts_with("```") {
            return Some(index);
        }
    }
    None
}

fn balanced_object_end(text: &str) -> Option<usize> {
    let mut in_string = false;
    let mut escaped = false;
    let mut depth = 0usize;
    for (index, ch) in text.char_indices() {
        if in_string {
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
            continue;
        }

        match ch {
            '"' => in_string = true,
            '{' => depth += 1,
            '}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(index + 1);
                }
            }
            _ => {}
        }
    }

    None
}

fn strip_trailing_json_commas(input: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut iter = input.char_indices().peekable();
    let mut in_string = false;
    let mut escaped = false;

    while let Some((_, ch)) = iter.next() {
        if in_string {
            output.push(ch);
            if escaped {
                escaped = false;
            } else if ch == '\\' {
                escaped = true;
            } else if ch == '"' {
                in_string = false;
            }
            continue;
        }

        if ch == '"' {
            in_string = true;
            output.push(ch);
            continue;
        }

        if ch == ',' {
            let mut lookahead = iter.clone();
            let mut next_non_ws = None;
            for (_, next) in lookahead.by_ref() {
                if !next.is_whitespace() {
                    next_non_ws = Some(next);
                    break;
                }
            }
            if matches!(next_non_ws, Some('}' | ']')) {
                continue;
            }
        }
        output.push(ch);
    }

    output
}

#[cfg(test)]
mod tests {
    use super::*;

    fn draft(snippet_ids: &[&str], omission_ids: &[&str], citations: &[&str]) -> String {
        let snippets = snippet_ids
            .iter()
            .map(|id| format!(r#"{{"id":"{id}","path":"src/lib.rs","startLine":1,"endLine":2}}"#))
            .collect::<Vec<_>>()
            .join(",");
        let omissions = omission_ids
            .iter()
            .map(|id| format!(r#"{{"id":"{id}","what":"w","why":"budget","detail":"d"}}"#))
            .collect::<Vec<_>>()
            .join(",");
        let citations = citations
            .iter()
            .map(|id| format!(r#""{id}""#))
            .collect::<Vec<_>>()
            .join(",");
        format!(
            r#"{{"interpretation":"i","snippets":[{snippets}],"omissions":[{omissions}],"answers":[{{"questionId":"q1","statement":"s","citations":[{citations}]}}]}}"#
        )
    }

    /// A reply with nothing omitted may leave `omissions` out; the decoder reads
    /// it as empty rather than refusing the whole gather.
    #[test]
    fn decoder_admits_a_reply_without_an_omissions_key() {
        let text = r#"{"interpretation":"i","snippets":[{"id":"s1","path":"src/a.rs","startLine":1,"endLine":2}]}"#;
        let draft = decode_gather_reply(text).expect("absent omissions decodes as empty");
        assert!(draft.omissions.is_empty());
        assert_eq!(draft.snippets.len(), 1);
    }

    /// The shape a live opus gather returned: every snippet valid, one omission
    /// with an extra empty `path_note`. The strict decoder refused the whole
    /// reply over it; the omission member is now dropped and reported.
    #[test]
    fn decoder_drops_unknown_omission_members_and_reports_each() {
        let text = "```json\n{\"interpretation\":\"i\",\"snippets\":[{\"id\":\"s1\",\"path\":\"src/a.rs\",\"startLine\":1,\"endLine\":2}],\"omissions\":[{\"id\":\"om-a\",\"what\":\"w\",\"why\":\"budget\",\"detail\":\"d\"},{\"id\":\"om-b\",\"path_note\":\"\",\"what\":\"w\",\"why\":\"budget\",\"detail\":\"d\"}]}\n```";
        let (draft, dropped) =
            decode_gather_reply_with_repairs(text).expect("an extra omission member is dropped");
        assert_eq!(draft.snippets.len(), 1);
        assert_eq!(draft.omissions.len(), 2);
        assert_eq!(
            dropped,
            vec![GatherReplyRepair::DroppedOmissionField {
                omission_id: "om-b".to_string(),
                field: "path_note".to_string(),
            }]
        );
        let (_, clean) = decode_gather_reply_with_repairs(&draft_text_without_extras())
            .expect("a contract reply decodes");
        assert!(clean.is_empty(), "{clean:?}");
    }

    fn draft_text_without_extras() -> String {
        draft(&["one"], &["gap"], &["one"])
    }

    #[test]
    fn decoder_keeps_the_answer_and_records_the_overlapping_unanswered_item() {
        let clean = gather_reply_example();
        let mut overlap = serde_json::to_value(&clean).unwrap();
        overlap["unanswered"].as_array_mut().unwrap().insert(
            0,
            serde_json::json!({"questionId":"q1","reason":"evidence_insufficient"}),
        );

        let (draft, repairs) = decode_gather_reply_with_repairs(&overlap.to_string()).unwrap();
        assert_eq!(draft, clean);
        assert_eq!(
            repairs,
            [GatherReplyRepair::DroppedAnsweredUnanswered {
                question_id: "q1".into()
            }]
        );
        assert_eq!(
            gather_reply_repair_note(&repairs)["dropped_unanswered_question_ids"],
            serde_json::json!(["q1"])
        );

        let (draft, repairs) =
            decode_gather_reply_with_repairs(&gather_reply_example_json()).unwrap();
        assert_eq!(draft, clean);
        assert!(repairs.is_empty());
    }

    #[test]
    fn decoder_refuses_empty_ids_and_repeats_within_either_question_list() {
        for list in ["answers", "unanswered"] {
            let mut reply = serde_json::to_value(gather_reply_example()).unwrap();
            reply[list][0]["questionId"] = serde_json::json!("  ");
            let error = decode_gather_reply(&reply.to_string()).unwrap_err();
            assert_eq!(error.code, GatherReplyRefusalCode::DecodeRefused);

            // Both duplicates also overlap the other list; removing overlaps
            // before validation would silently remove duplicate unanswered ids.
            reply[list][0]["questionId"] =
                serde_json::json!(if list == "answers" { "q2" } else { "q1" });
            let repeated = reply[list][0].clone();
            reply[list].as_array_mut().unwrap().push(repeated);
            let error = decode_gather_reply(&reply.to_string()).unwrap_err();
            assert_eq!(error.code, GatherReplyRefusalCode::DecodeRefused);
        }
    }

    /// Only omissions are tolerant. An unknown member on a snippet or at the top
    /// level can change what the evidence means, so it still refuses the reply.
    #[test]
    fn decoder_still_refuses_unknown_members_outside_omissions() {
        let snippet = r#"{"interpretation":"i","snippets":[{"id":"s1","path":"src/a.rs","startLine":1,"endLine":2,"text":"x"}]}"#;
        let refused = decode_gather_reply(snippet).expect_err("snippet stays strict");
        assert_eq!(refused.code, GatherReplyRefusalCode::DecodeRefused);
        assert!(
            refused.message.contains("unknown field `text`"),
            "{refused}"
        );

        let top = r#"{"interpretation":"i","snippets":[],"roots":[]}"#;
        let refused = decode_gather_reply(top).expect_err("top level stays strict");
        assert!(
            refused.message.contains("unknown field `roots`"),
            "{refused}"
        );
    }

    /// The tolerant pass keeps exactly the omission struct's members; a member
    /// added to the struct but not to the list would be silently dropped.
    #[test]
    fn omission_member_list_matches_the_omission_struct() {
        let example = serde_json::to_value(&gather_reply_example().omissions[0]).unwrap();
        let mut serialized = example
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        serialized.sort();
        let mut listed = OMISSION_MEMBERS
            .iter()
            .map(|name| name.to_string())
            .collect::<Vec<_>>();
        listed.sort();
        assert_eq!(serialized, listed);
    }

    /// The `module:` prefix is reserved for ids the module mints, so a reply
    /// using it is refused. Repeated, empty, and dangling ids are different:
    /// they are label defects the fold repairs with a note, so they decode.
    #[test]
    fn decoder_refuses_reserved_ids_and_leaves_label_defects_to_the_fold() {
        let reserved = decode_gather_reply(&draft(&["module:one"], &[], &["module:one"]))
            .expect_err("module: prefix is reserved");
        assert_eq!(reserved.code, GatherReplyRefusalCode::DecodeRefused);
        assert!(reserved.message.contains("reserved"), "{reserved}");

        let duplicated = decode_gather_reply(&draft(&["one"], &["one"], &["one"]))
            .expect("a repeated id is repaired by the fold, not refused");
        assert_eq!(duplicated.snippets[0].id, duplicated.omissions[0].id);

        let empty = decode_gather_reply(&draft(&[""], &[], &[""]))
            .expect("an empty id is repaired by the fold, not refused");
        assert_eq!(empty.snippets[0].id, "");

        let dangling = decode_gather_reply(&draft(&["one"], &[], &["s-trigger-head"]))
            .expect("an invented citation is dropped by the fold, not refused");
        assert_eq!(
            dangling.answers[0].citations,
            vec!["s-trigger-head".to_string()]
        );

        let accepted = decode_gather_reply(&draft(&["one"], &["gap"], &["one"]))
            .expect("distinct unreserved ids decode");
        assert_eq!(accepted.answers[0].citations, vec!["one".to_string()]);
    }

    /// Backticks inside a JSON string are content, so the fence closes at the
    /// first backtick run outside every string.
    #[test]
    fn json_fence_closes_outside_strings_only() {
        let body = "{\n  \"s\": \"see:\\n```ts\\nlet a = \\\"```\\\";\\n```\"\n}";
        let fenced = format!("Reply:\n```json\n{body}\n```\nDone.");
        assert_eq!(
            reply_json_candidates(&fenced).next_back(),
            Some(format!("{body}\n").as_str())
        );

        // A close on the last JSON line still ends the block.
        assert_eq!(
            reply_json_candidates("```json\n{\"a\": 1}```\ntrailing ```").next_back(),
            Some("{\"a\": 1}")
        );
        // A body that leaves a string open falls back to the first run.
        assert_eq!(
            reply_json_candidates("```json\n{\"a\": \"open\n```").next_back(),
            Some("{\"a\": \"open\n")
        );
    }
}

#[cfg(test)]
mod r66_tests {
    use super::*;

    const REPLY: &str = r#"{"interpretation":"i","snippets":[{"id":"s1","path":"src/lib.rs","startLine":1,"endLine":2}],"omissions":[],"answers":[{"questionId":"q1","statement":"s","citations":["s1"]}]}"#;

    /// A complete unfenced reply followed by a note that mentions a brace pair.
    #[test]
    fn gather_reply_followed_by_a_brace_note_still_decodes() {
        let text = format!("{REPLY}\n\nSnippet ids follow the form {{s<n>}}.");
        assert!(
            decode_gather_reply(&text).is_ok(),
            "{:?}",
            decode_gather_reply(&text).err()
        );
    }

    /// A complete unfenced reply after prose that quotes an unclosed code fragment.
    #[test]
    fn gather_reply_after_an_unclosed_brace_in_prose_still_decodes() {
        let text = format!("The guard is `if ready {{` and never closes.\n\n{REPLY}");
        assert!(
            decode_gather_reply(&text).is_ok(),
            "{:?}",
            decode_gather_reply(&text).err()
        );
    }

    #[test]
    fn gather_uses_the_last_decodable_reply_not_just_the_last_object() {
        let later_reply = REPLY.replace("\"i\"", "\"later\"");
        let text = format!("```json\n{REPLY}\n```\n{later_reply}\n```json\n{{\"port\":8080}}\n```");
        let draft = decode_gather_reply(&text).unwrap();
        assert_eq!(draft.interpretation, "later");
    }

    #[test]
    fn gather_preserves_trailing_comma_repair_in_an_unfenced_reply() {
        let text = format!("Reply:\n{},}}\nDone.", REPLY.strip_suffix('}').unwrap());
        let draft = decode_gather_reply(&text).unwrap();
        assert_eq!(draft.interpretation, "i");
    }
}

#[cfg(test)]
mod r69_tests {
    use super::*;

    #[test]
    fn refusal_describes_the_reply_not_a_trailing_example() {
        let text =
            "```json\n{\"interpretation\":\"i\"}\n```\nAn omission looks like {\"id\":\"om-1\"}.";
        let error = decode_gather_reply_with_repairs(text).unwrap_err();
        assert!(
            error.message.contains("missing field `snippets`"),
            "{}",
            error.message
        );
    }

    #[test]
    fn refusal_ignores_longer_candidates_that_do_not_parse_as_objects() {
        let text = "{\"interpretation\":\"i\"}\n```json\n[\"This array is longer than the reply.\"]\n```\n```json\n{ This block is longer, but not JSON. }\n```";
        let error = decode_gather_reply_with_repairs(text).unwrap_err();
        assert!(
            error.message.contains("missing field `snippets`"),
            "{}",
            error.message
        );
    }
}
