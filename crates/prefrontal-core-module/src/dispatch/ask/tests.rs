use super::*;
use prefrontal_core::ask::{AutonomyGuarantee, AutonomyPreset, SilencePolicyMode};
use prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign as _;

include!("../../campaign_owner_prompt_tests.rs");
include!("../../ask_form_dispatch_tests.rs");
include!("../../ask_evidence_dispatch_tests.rs");
include!("../../ask_route_project_tests.rs");
include!("../../work_prompt_copy_profile_tests.rs");

/// The parse the ask paths ran before inline attachments stopped being
/// decoded in full: the decoded length when the standard engine accepts
/// the text, and the re-encoded string that was stored.
fn full_decode_reference(content_b64: &str) -> Option<(usize, String)> {
    base64::engine::general_purpose::STANDARD
        .decode(content_b64)
        .ok()
        .map(|bytes| {
            (
                bytes.len(),
                base64::engine::general_purpose::STANDARD.encode(bytes),
            )
        })
}

fn inline_request(content_b64: &str) -> Value {
    json!({"attachments": [{"title": "body", "mime": "text/plain", "contentB64": content_b64}]})
}

#[test]
fn inline_attachments_keep_the_callers_string_and_the_full_decode_verdict() {
    let encode = |bytes: &[u8]| base64::engine::general_purpose::STANDARD.encode(bytes);
    // 3070 bytes encode to exactly one 4096-character validation chunk
    // that ends in padding; anything after it puts padding mid-string.
    let one_padded_chunk = encode(&[7_u8; 3070]);
    assert_eq!(one_padded_chunk.len(), 4096);
    assert!(one_padded_chunk.ends_with("=="));
    let long_valid = encode(&(0..9_000_u32).map(|n| n as u8).collect::<Vec<_>>());
    let mut long_bad_tail = long_valid.clone();
    long_bad_tail.replace_range(long_bad_tail.len() - 6..long_bad_tail.len() - 5, "*");
    let cases: Vec<(&str, String, Option<usize>)> = vec![
        ("plain", "aGVsbG8gd29ybGQh".into(), Some(12)),
        ("one pad", "aGVsbG8=".into(), Some(5)),
        ("two pads", "QQ==".into(), Some(1)),
        ("empty", String::new(), Some(0)),
        ("multi-chunk", long_valid.clone(), Some(9_000)),
        (
            "exact chunk ending in padding",
            one_padded_chunk.clone(),
            Some(3070),
        ),
        ("missing padding", "b2s".into(), None),
        ("nonzero trailing bits", "b2t=".into(), None),
        ("too much padding", "QQ===".into(), None),
        ("padding mid-string", "QQ==QQ==".into(), None),
        (
            "padding at a chunk boundary",
            format!("{one_padded_chunk}QQ=="),
            None,
        ),
        ("bad byte in a later chunk", long_bad_tail, None),
        ("whitespace", "aGVs bG8=".into(), None),
        ("url-safe alphabet", "-_-_".into(), None),
    ];
    for (label, content_b64, expected_len) in cases {
        let reference = full_decode_reference(&content_b64);
        assert_eq!(
            reference.as_ref().map(|(len, _)| *len),
            expected_len,
            "{label}: the table disagrees with a full decode"
        );
        let request = inline_request(&content_b64);
        let management = parse_attachments(&request);
        let tool = crate::parse_tool_attachments(request.as_object().unwrap());
        match reference {
            Some((len, reencoded)) => {
                assert_eq!(
                    reencoded, content_b64,
                    "{label}: accepted text is canonical"
                );
                let management = management.unwrap_or_else(|e| panic!("{label}: {e:?}"));
                let tool = tool.unwrap_or_else(|e| panic!("{label}: {e}"));
                for inline in [&management.inline, &tool.inline] {
                    assert_eq!(inline.len(), 1, "{label}");
                    assert_eq!(inline[0].byte_count, len as i64, "{label}");
                    assert_eq!(inline[0].content_b64, content_b64, "{label}");
                }
            }
            None => {
                let expected = "attachment 'body' contentB64 is invalid base64";
                let error = management.expect_err(label);
                assert_eq!(error.message, expected, "{label}");
                assert_eq!(tool.expect_err(label), expected, "{label}");
            }
        }
    }
}

#[test]
fn inline_attachment_total_cap_matches_on_both_entry_points() {
    let encode = |len: usize| base64::engine::general_purpose::STANDARD.encode(vec![1_u8; len]);
    let at_cap = inline_request(&encode(ASK_ATTACHMENTS_MAX_BYTES as usize));
    let parsed = parse_attachments(&at_cap).unwrap();
    validate_attachment_total(&parsed.inline, 0).unwrap();
    assert!(crate::parse_tool_attachments(at_cap.as_object().unwrap()).is_ok());

    let over_cap = inline_request(&encode(ASK_ATTACHMENTS_MAX_BYTES as usize + 1));
    let message = "ask attachments exceed the total limit of 262144 raw bytes";
    // The management operations parse, then check the total.
    let parsed = parse_attachments(&over_cap).unwrap();
    let error = validate_attachment_total(&parsed.inline, 0).unwrap_err();
    assert_eq!(error.code, "attachment_too_large");
    assert_eq!(error.message, message);
    // The tool refuses while parsing, with the same sentence.
    assert_eq!(
        crate::parse_tool_attachments(over_cap.as_object().unwrap()).unwrap_err(),
        message
    );
}

#[test]
fn one_ask_request_parses_identically_through_both_entry_points() {
    let request = json!({
        "artifact_ids": ["art_0123456789abcdef", "art_fedcba9876543210"],
        "attachments": [
            {"title": " notes ", "mime": " text/markdown ", "contentB64": "IyBub3Rlcw=="},
            {"title": "upload", "mime": "image/png", "attachment_id": "att_1"},
            {"title": "snake", "mime": "text/plain", "content_b64": "b2s="},
        ],
    });
    let management = parse_attachments(&request).unwrap();
    let artifact_ids = parse_artifact_ids(&request).unwrap();
    let tool = crate::parse_tool_attachments(request.as_object().unwrap()).unwrap();
    assert_eq!(tool.inline, management.inline);
    assert_eq!(tool.staged, management.staged);
    assert_eq!(tool.artifact_ids, artifact_ids);
    assert_eq!(
        management.inline,
        vec![
            AskAttachment {
                title: "notes".into(),
                mime: "text/markdown".into(),
                content_b64: "IyBub3Rlcw==".into(),
                byte_count: 7,
            },
            AskAttachment {
                title: "snake".into(),
                mime: "text/plain".into(),
                content_b64: "b2s=".into(),
                byte_count: 2,
            },
        ]
    );
    assert_eq!(
        management.staged,
        vec![StagedAskAttachment {
            attachment_id: "att_1".into(),
            title: "upload".into(),
            mime: "image/png".into(),
        }]
    );

    // Refusals both entry points share, with the same sentence.
    let shared_refusals = [
        (json!({"attachments": {}}), "attachments must be an array"),
        (
            json!({"attachments": [1]}),
            "each attachment must be an object",
        ),
        (
            json!({"attachments": [{"title": "a", "mime": "m", "attachment_id": 3}]}),
            "attachment 'a' attachment_id must be a string",
        ),
        (
            json!({"attachments": [{"title": "a", "mime": "m", "attachment_id": "x", "contentB64": ""}]}),
            "attachment 'a' must provide exactly one of attachment_id or contentB64",
        ),
        (
            json!({"attachments": [{"title": "a", "mime": "m"}]}),
            "attachment 'a' requires contentB64",
        ),
        (
            json!({"artifact_ids": null}),
            "artifact_ids must be an array",
        ),
        (
            json!({"artifact_ids": [1]}),
            "artifact_ids entries must be strings",
        ),
        (
            json!({"artifact_ids": ["art_x"]}),
            "artifact \"art_x\" failed the artifact-id grammar check",
        ),
        (
            json!({"artifact_ids": ["art_0123456789abcdef", "art_0123456789abcdef"]}),
            "artifact art_0123456789abcdef failed the duplicate-association check",
        ),
    ];
    for (request, message) in shared_refusals {
        let management = parse_artifact_ids(&request)
            .and_then(|_| parse_attachments(&request))
            .unwrap_err();
        assert_eq!(management.message, message, "{request}");
        assert_eq!(
            crate::parse_tool_attachments(request.as_object().unwrap()).unwrap_err(),
            message,
            "{request}"
        );
    }
    assert_eq!(
        parse_artifact_ids(&json!({"artifact_ids": ["art_x"]}))
            .unwrap_err()
            .code,
        "artifact_id_invalid"
    );

    // The differences the two entry points have always had.
    let null = json!({"attachments": null});
    assert_eq!(
        parse_attachments(&null).unwrap(),
        ParsedAskAttachments::default()
    );
    assert_eq!(
        crate::parse_tool_attachments(null.as_object().unwrap()).unwrap_err(),
        "attachments must be an array"
    );
    let twice = json!({"attachments": [
        {"title": "a", "mime": "m", "attachment_id": "att_1"},
        {"title": "b", "mime": "m", "attachment_id": "att_1"},
    ]});
    assert_eq!(parse_attachments(&twice).unwrap().staged.len(), 2);
    assert_eq!(
        crate::parse_tool_attachments(twice.as_object().unwrap()).unwrap_err(),
        "attachment att_1 failed the duplicate-association check"
    );
    let untitled = json!({"attachments": [{"title": " ", "mime": "m"}]});
    assert_eq!(
        parse_attachments(&untitled).unwrap_err().message,
        "attachment title must not be empty"
    );
    assert_eq!(
        crate::parse_tool_attachments(untitled.as_object().unwrap()).unwrap_err(),
        "each attachment requires a non-empty title"
    );
    let no_mime = json!({"attachments": [{"title": "a"}]});
    assert_eq!(
        parse_attachments(&no_mime).unwrap_err().message,
        "attachment mime must not be empty"
    );
    assert_eq!(
        crate::parse_tool_attachments(no_mime.as_object().unwrap()).unwrap_err(),
        "each attachment requires a non-empty mime"
    );
}

#[test]
fn recorded_inline_attachment_preserves_bytes_in_a_file_artifact() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("ask-inline-original.db");
    evidence_asker(&store);
    let bytes = (0..5_000_u32).map(|n| (n % 251) as u8).collect::<Vec<_>>();
    let body = base64::engine::general_purpose::STANDARD.encode(&bytes);
    evidence_dispatch(
        "record",
        &store,
        None,
        json!({
            "requestID": "ask_inline", "recipientKind": "user",
            "question": "Ship?",
            "attachments": [{"title": "evidence", "mime": "application/octet-stream", "contentB64": body}],
        }),
    );
    assert_eq!(store.ask_attachment_count("ask_inline").unwrap(), 0);
    let pointers = store.ask_artifact_pointers("ask_inline").unwrap();
    assert_eq!(pointers.len(), 1);
    assert_eq!(pointers[0].byte_count, Some(5_000));
    assert_eq!(
        prefrontal_core_module::artifacts_v2::read_core_file(&store, &pointers[0].artifact_id)
            .unwrap(),
        bytes
    );
}

fn user_input() -> RecordAskInput {
    RecordAskInput {
        request_id: None,
        recipient_kind: AskRecipientKind::User,
        asker_session_id: "ses_user".into(),
        task_id: None,
        parent_session_id: None,
        owner_instance_id: None,
        question: "Choose?".into(),
        context: None,
        why_it_matters: None,
        reversibility: Some(1.0),
        scope: None,
        material_damage: None,
        refs: None,
        default_decision: None,
        silence_policy: Some(AskSilencePolicy {
            mode: SilencePolicyMode::Fyi,
            wait_until: Some(1),
            effective_autonomy: 1.0,
        }),
        options: None,
        answer_kind: None,
        urgency: None,
        blocking: Some(false),
        asked_at: None,
    }
}

#[test]
fn question_and_decision_creation_have_distinct_required_fields() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("ask-question-decision.db");
    let question = json!({
        "recipientKind":"user", "askerSessionID":"ses_head", "question":"Which layout?"
    });
    let plain = dispatch("record", question.clone(), &store, None).unwrap();
    assert_eq!(plain["mode"], "park");
    assert_eq!(plain["request"]["silencePolicy"]["mode"], "block");
    let mut choice = question.clone();
    choice["options"] = json!(["Compact", "Wide"]);
    choice["recommended"] = json!("Compact");
    let accepted = dispatch("record", choice.clone(), &store, None).unwrap();
    assert_eq!(accepted["mode"], "park");
    assert_eq!(accepted["request"]["options"][0]["recommended"], true);
    for trigger in [
        json!({"defaultDecision":"Compact"}),
        json!({"materialDamage":true}),
    ] {
        let mut decision = choice.clone();
        decision
            .as_object_mut()
            .unwrap()
            .extend(trigger.as_object().unwrap().clone());
        for (missing, field, present) in [
            ("whyItMatters", "why_it_matters", "scope"),
            ("scope", "scope", "why_it_matters"),
        ] {
            let mut incomplete = decision.clone();
            incomplete["whyItMatters"] = json!("The layout affects readability");
            incomplete["scope"] = json!("The settings screen");
            incomplete["reversibility"] = json!(0.5);
            incomplete.as_object_mut().unwrap().remove(missing);
            let error = dispatch("record", incomplete, &store, None).unwrap_err();
            assert_eq!(error.code, "decision_fields_required");
            assert!(error.message.contains(field));
            assert!(!error.message.contains(present));
            assert!(!error.message.contains("reversibility"));
        }
        decision["whyItMatters"] = json!("The layout affects readability");
        decision["scope"] = json!("The settings screen");
        decision["reversibility"] = json!(0.5);
        dispatch("record", decision.clone(), &store, None).unwrap();
        decision["defaultDecision"] = json!("Not an option");
        assert!(dispatch("record", decision, &store, None).is_err());
    }
    let mut reversible_question = question;
    reversible_question["reversibility"] = json!(1.0);
    assert_eq!(
        dispatch("record", reversible_question, &store, None).unwrap()["request"]["silencePolicy"]
            ["mode"],
        "block"
    );
}

#[test]
fn missing_reversibility_turns_a_safe_default_into_a_recommendation() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("ask-recommendation-fallback.db");
    let mut params = json!({
        "recipientKind": "user", "askerSessionID": "ses_head", "question": "Which label?",
        "options": ["Short", "Long"], "defaultDecision": "Short",
        "whyItMatters": "The label must fit", "scope": "The header",
    });
    let result = dispatch("record", params.clone(), &store, None).unwrap();
    assert_eq!(result["mode"], "park");
    assert_eq!(result["request"]["silencePolicy"]["mode"], "block");
    assert!(result["request"]["defaultDecision"].is_null());
    assert_eq!(result["request"]["options"][0]["recommended"], true);
    assert_eq!(result["request"]["whyItMatters"], "The label must fit");
    assert_eq!(result["request"]["scope"], "The header");
    assert!(result["warning"]
        .as_str()
        .unwrap()
        .contains("default as the recommended option"));

    params["recommended"] = json!("Long");
    let result = dispatch("record", params.clone(), &store, None).unwrap();
    assert!(result["request"]["options"][0]["recommended"].is_null());
    assert_eq!(result["request"]["options"][1]["recommended"], true);
    params["defaultDecision"] = json!("Unknown");
    assert!(dispatch("record", params, &store, None).is_err());
}

#[test]
fn missing_reversibility_on_material_damage_still_blocks_even_hands_off() {
    let mut input = user_input();
    input.reversibility = None;
    input.material_damage = Some(true);
    input.scope = Some("The settings screen".into());
    input.why_it_matters = Some("This can remove saved settings".into());
    let prepared = prepare_single_record_input(input, 10_000, || {
        Ok((
            prefrontal_core::ask::resolve_autonomy(Some(AutonomyPreset::HandsOff)),
            DEFAULT_SILENCE_CONSTANTS,
        ))
    })
    .unwrap_or_else(|error| panic!("{}", error.message));
    assert_eq!(prepared.input.reversibility, Some(0.0));
    let policy = prepared.input.silence_policy.unwrap();
    assert_eq!(policy.mode, SilencePolicyMode::Block);
    assert_eq!(policy.wait_until, None);
}

struct ScratchPath {
    scratch: prefrontal_test_support::ScratchDir,
    path: PathBuf,
}

impl std::ops::Deref for ScratchPath {
    type Target = PathBuf;

    fn deref(&self) -> &PathBuf {
        &self.path
    }
}

impl AsRef<Path> for ScratchPath {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

fn temp_path(name: &str) -> ScratchPath {
    let scratch = prefrontal_test_support::ScratchDir::new("alfonso-dispatch-test");
    let path = scratch.path().join(name);
    ScratchPath { scratch, path }
}

#[test]
fn autonomy_source_defaults_when_no_config_exists() {
    let global = temp_path("missing-global.jsonc");
    let (autonomy, constants) = resolve_autonomy_source_from_paths(&global, None).unwrap();
    assert_eq!(autonomy.guarantee, AutonomyGuarantee::AlwaysBlock);
    assert_eq!(constants, DEFAULT_SILENCE_CONSTANTS);
}

#[test]
fn project_autonomy_level_overrides_global_and_constants_stay_fixed() {
    let dir = temp_path("project");
    std::fs::create_dir_all(dir.join(".cortexkit")).unwrap();
    let global = temp_path("global.jsonc");
    // The silence constants were settings once; a value left in a file no
    // longer changes them.
    std::fs::write(
        &global,
        r#"{ "autonomy": { "level": 0, "wait_max_ms": 60000 } }"#,
    )
    .unwrap();
    let project = dir.join(".cortexkit/prefrontal.jsonc");
    std::fs::write(&project, r#"{ "autonomy": { "level": 0.372, "k": 2 } }"#).unwrap();

    let (autonomy, constants) =
        resolve_autonomy_source_from_paths(&global, Some(&project)).unwrap();
    assert_eq!(autonomy.guarantee, AutonomyGuarantee::Graded);
    assert_eq!(autonomy.a, 0.372);
    assert_eq!(constants, DEFAULT_SILENCE_CONSTANTS);
}

#[test]
fn collapsed_tool_call_asks_are_refused_at_creation() {
    // A model can close `context` with `</context>`; the parser then swallows every
    // later parameter into the field, all structured columns land NULL, and the phone
    // renders raw markup with an empty options list. The gate refuses at creation so the
    // agent retries while it still has the content.
    let mut swallowed = user_input();
    swallowed.context = Some(
                "...unaffected.</context>\n<options>[\"Water the beds now\",\"Leave them dry\"]</options>\n<reversibility>0.5</reversibility>\n</invoke>"
                    .to_string(),
            );
    let error = prepare_record_input(swallowed, 10_000, || resolve_autonomy_source(None))
        .err()
        .expect("a context carrying swallowed tool-call markup must refuse");
    assert!(error.message.contains("ask_malformed_tool_call"));
    assert!(error.message.contains("context"));
    // The remedy names the mechanism and the one action that helps. Naming
    // parameter fields cannot fix a caller that already put each parameter in
    // its own field; the caller must repair the tool-call structure instead of
    // bisecting its prose.
    assert!(error
        .message
        .contains("switched from JSON to XML parameter syntax"));
    assert!(error.message.contains("do not bisect the prose"));
    assert!(
        !error.message.contains("each parameter in its own field"),
        "the remedy must not describe the caller's current state as the fix"
    );

    // Harness parameter syntax inside context is tool-call structure that the
    // bare legacy markers never matched. Refuse it before the options reach a
    // recipient as unusable prose. Dropping the "<parameter name=" marker
    // exercises this arm by name.
    let mut parameter_syntax = user_input();
    parameter_syntax.context = Some(
                "...until this is settled.</context>\n<parameter name=\"options\">[\"Alpha runtime\",\"Beta runtime\"]"
                    .to_string(),
            );
    let error = prepare_record_input(parameter_syntax, 10_000, || resolve_autonomy_source(None))
        .err()
        .expect("harness parameter syntax swallowed into context must refuse");
    assert!(error.message.contains("ask_malformed_tool_call"));

    let mut in_question = user_input();
    in_question.question = "Choose?</question><options>[\"a\"]</options></invoke>".into();
    assert!(
        prepare_record_input(in_question, 10_000, || resolve_autonomy_source(None)).is_err(),
        "markup swallowed into the question field must refuse too"
    );

    // Prose that merely mentions angle brackets or XML stays recordable:
    // the gate keys on ask-parameter tags and the invocation terminator,
    // never on markup-shaped prose.
    let mut benign = user_input();
    benign.context = Some("The parser emits <channel-notice> tags; see docs/wire.md.".to_string());
    assert!(
        prepare_record_input(benign, 10_000, || resolve_autonomy_source(None)).is_ok(),
        "prose mentioning unrelated tags must not refuse"
    );
}

#[test]
fn user_record_computes_policy_and_ignores_supplied_policy() {
    let mut input = user_input();
    input.blocking = Some(true);
    input.refs = Some(vec!["stale-dist-ref".to_string()]);
    let prepared = prepare_record_policy(
        input,
        10_000,
        Ok((
            prefrontal_core::ask::resolve_autonomy(Some(AutonomyPreset::HandsOff)),
            DEFAULT_SILENCE_CONSTANTS,
        )),
    );
    let policy = prepared.input.silence_policy.unwrap();
    assert_eq!(policy.mode, SilencePolicyMode::Fyi);
    assert_eq!(policy.wait_until, None);
    assert_eq!(prepared.input.asked_at, Some(10_000));
    assert_eq!(prepared.input.blocking, Some(false));
    assert!(prepared.input.refs.is_none());
    assert!(prepared.warning.is_none());
}

#[test]
fn unreadable_autonomy_config_records_block_policy_with_warning() {
    let prepared = prepare_record_policy(user_input(), 10_000, Err("bad json".into()));
    let policy = prepared.input.silence_policy.unwrap();
    assert_eq!(policy.mode, SilencePolicyMode::Block);
    assert_eq!(policy.wait_until, None);
    assert!(prepared
        .warning
        .unwrap()
        .contains("autonomy config unreadable"));
}

#[test]
fn parent_record_has_no_silence_policy_even_if_client_sends_one() {
    let mut input = user_input();
    input.recipient_kind = AskRecipientKind::ParentSession;
    input.blocking = Some(false);
    let prepared = prepare_record_input(input, 10_000, || panic!("parent ask read autonomy"))
        .unwrap_or_else(|e| panic!("{}", e.message));
    assert!(prepared.input.silence_policy.is_none());
    assert_eq!(prepared.input.blocking, Some(true));
    assert!(prepared.warning.is_none());
}

use prefrontal_core_store::dev_descriptor;
use std::ffi::OsString;
use std::sync::{Arc, Mutex};

static AUTONOMY_ENV_LOCK: Mutex<()> = Mutex::new(());

struct ScopedEnvVar {
    key: &'static str,
    previous: Option<OsString>,
}

impl ScopedEnvVar {
    fn set(key: &'static str, value: &Path) -> Self {
        let previous = std::env::var_os(key);
        std::env::set_var(key, value);
        Self { key, previous }
    }
}

impl Drop for ScopedEnvVar {
    fn drop(&mut self) {
        match &self.previous {
            Some(value) => std::env::set_var(self.key, value),
            None => std::env::remove_var(self.key),
        }
    }
}

fn fresh_store(name: &str) -> SharedStore {
    let ScratchPath { scratch, path } = temp_path(name);
    let module_id = format!("alfonso-ask-dispatch-test-{}-{name}", std::process::id());
    Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            module_id.as_str(),
            path.to_string_lossy().to_string(),
        ))
        .unwrap()
        .with_test_scratch(scratch),
    )
}

#[test]
fn explicit_answer_dispatch_answers_the_question_left_open_by_chat_and_stays_final() {
    let store = fresh_store("chat-answer-override.db");
    store
        .register_inbox_test_head("head", "opencode", "ses_head")
        .unwrap();
    store
        .record(
            &serde_json::from_value(json!({
                "requestID":"chat-override", "recipientKind":"user",
                "askerSessionID":"ses_head", "question":"Which layout?", "askedAt":1_000,
            }))
            .unwrap(),
        )
        .unwrap();
    store
        .inbox_record_user_message(
            "chat-key",
            "ses_head",
            &json!({"_inbox_user_text":"Use Wide"}).to_string(),
            2_000,
        )
        .unwrap();
    assert!(store
        .get("chat-override")
        .unwrap()
        .unwrap()
        .answered_at
        .is_none());
    let answer = |text: &str| {
        dispatch(
            "persist_answer",
            json!({
                "requestID":"chat-override", "answer":text, "answeredAt":3_000,
                "expectedRevision":1, "callerOperatorAuthenticated":true,
            }),
            &store,
            None,
        )
        .unwrap()
    };

    let accepted = answer("Compact");
    assert_eq!(accepted["ok"], true, "{accepted}");
    assert_eq!(accepted["alreadyAnswered"], false);
    assert_eq!(accepted["request"]["answer"], "Compact");
    assert!(accepted["request"].get("answerSource").is_none());
    let notice = store
        .inbox_core_item_by_source("user_answer", "key", "chat-override")
        .unwrap()
        .expect("explicit answer must queue its normal notice");
    let refused = answer("Wide");
    assert_eq!(refused["ok"], false);
    assert_eq!(refused["code"], "conflict");
    let retry = answer("Compact");
    assert_eq!(retry["ok"], true);
    assert_eq!(retry["alreadyAnswered"], true);
    assert_eq!(
        store
            .inbox_core_item_by_source("user_answer", "key", "chat-override")
            .unwrap()
            .unwrap()
            .item_id,
        notice.item_id
    );
}

#[derive(Clone, Default)]
struct AskActivityCapture(Arc<std::sync::Mutex<Vec<Vec<u8>>>>);

impl AskActivityCapture {
    async fn wait_for(&self, count: usize) {
        for _ in 0..100 {
            if self.0.lock().unwrap().len() >= count {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("activity sender did not receive {count} requests");
    }
}

#[async_trait::async_trait]
impl prefrontal_core_module::activity_ledger::ActivitySender for AskActivityCapture {
    async fn send(
        &self,
        request: subc_client_rs::ActivityRecordRequest,
    ) -> Result<(), prefrontal_core_module::activity_ledger::ActivityError> {
        self.0
            .lock()
            .unwrap()
            .push(serde_json::to_vec(&request).unwrap());
        Ok(())
    }
}

fn observe_ask_activity(
    store: &SharedStore,
) -> (
    prefrontal_core_module::activity_ledger::ActivityLedger,
    std::sync::Arc<AskActivityCapture>,
) {
    let ledger = prefrontal_core_module::activity_ledger::ActivityLedger::default();
    let sender = std::sync::Arc::new(AskActivityCapture::default());
    ledger.start(
        &[prefrontal_core_module::activity_ledger::CAPABILITY.into()],
        sender.clone(),
    );
    ledger.observe_store(store);
    (ledger, sender)
}

/// A worker task whose session is `asker` and whose parent is `parent`:
/// the lineage a parent-session ask is admitted against.
fn seed_worker_task(store: &SharedStore, task_id: &str, asker: &str, parent: &str) {
    use prefrontal_core::manager::store::ManagerTaskStore;
    use prefrontal_core::manager::task_record::RecordTaskInput;
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: task_id.into(),
                parent_session_id: Some(parent.into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    store.set_task_session(task_id, asker, 1, now_ms()).unwrap();
}

#[test]
fn parent_ask_admission_requires_task_or_consult_lineage() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("parent-lineage.db");
    let parent_ask = |task: &str, asker: &str, parent: Option<&str>| {
        let mut params = json!({
            "requestID": format!("pq_{task}_{asker}"),
            "recipientKind": "parent_session",
            "askerSessionID": asker,
            "taskID": task,
            "question": "May I proceed?",
        });
        if let Some(parent) = parent {
            params["parentSessionID"] = json!(parent);
        }
        dispatch("record", params, &store, None)
    };

    // No task and no consult: nobody could ever answer such an ask.
    let refused = parent_ask("bg_never", "ses_child", Some("ses_never_registered"))
        .expect_err("a parent ask with no lineage is refused");
    assert!(
        refused.message.contains("ask_lineage_missing"),
        "{}",
        refused.message
    );
    assert!(refused.message.contains("bg_never"), "{}", refused.message);

    // One open ask per task: refusals are checked first so the admitted
    // row lands last.
    seed_worker_task(&store, "bg_real", "ses_child", "ses_parent");
    let mismatch = parent_ask("bg_real", "ses_child", Some("ses_other"))
        .expect_err("a parent that is not the task's recorded parent is refused");
    assert!(
        mismatch.message.contains("ses_other"),
        "{}",
        mismatch.message
    );
    let stranger = parent_ask("bg_real", "ses_stranger", Some("ses_parent"))
        .expect_err("an asker that is not the task's session is refused");
    assert!(
        stranger.message.contains("ses_stranger"),
        "{}",
        stranger.message
    );
    parent_ask("bg_real", "ses_child", Some("ses_parent")).expect("real lineage admits");
    seed_worker_task(&store, "bg_real2", "ses_child2", "ses_parent");
    parent_ask("bg_real2", "ses_child2", None).expect("the parent may be left to the record");
}

#[test]
fn ask_question_at_240_unicode_scalar_values_is_accepted() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("ask-question-240.db");
    let question = "🧭".repeat(240);
    let result = dispatch(
        "record",
        json!({
            "requestID": "ask_question_240", "recipientKind": "user",
            "askerSessionID": "ses_head", "question": question,
        }),
        &store,
        None,
    )
    .expect("240 Unicode scalar values are within the limit");
    assert_eq!(
        result["request"]["question"]
            .as_str()
            .unwrap()
            .chars()
            .count(),
        240
    );
}

#[test]
fn ask_question_at_241_unicode_scalar_values_is_refused_with_remedy() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("ask-question-241.db");
    let question = "🧭".repeat(241);
    let error = dispatch(
        "record",
        json!({
            "requestID": "ask_question_241", "recipientKind": "user",
            "askerSessionID": "ses_head", "question": question,
        }),
        &store,
        None,
    )
    .expect_err("241 Unicode scalar values exceed the limit");
    assert_eq!(error.code, "question_too_long");
    assert!(error.message.contains("241 Unicode scalar values"));
    assert!(error.message.contains("limit is 240"));
    assert!(error.message.contains("Keep the question to one sentence"));
    assert!(error.message.contains("attachment (preferred) or context"));
    assert!(store.get("ask_question_241").unwrap().is_none());
}

#[test]
fn ask_update_refuses_question_over_240_unicode_scalar_values() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("ask-update-question-241.db");
    dispatch(
        "record",
        json!({
            "requestID": "ask_update_question_241", "recipientKind": "user",
            "askerSessionID": "ses_head", "question": "Choose?",
        }),
        &store,
        None,
    )
    .unwrap();

    let question = "🧭".repeat(241);
    let error = dispatch(
        "update_user_ask",
        json!({
            "requestID": "ask_update_question_241", "askerSessionID": "ses_head",
            "question": question,
        }),
        &store,
        None,
    )
    .expect_err("updates cannot exceed the user-question limit");
    assert_eq!(error.code, "question_too_long");
    assert!(error.message.contains("241 Unicode scalar values"));
    assert!(error.message.contains("limit is 240"));
    assert!(error.message.contains("Keep the question to one sentence"));
    assert_eq!(
        store
            .get("ask_update_question_241")
            .unwrap()
            .unwrap()
            .question,
        "Choose?"
    );
}

#[test]
fn worker_parent_asks_are_not_subject_to_user_question_limit() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("worker-ask-question-241.db");
    seed_worker_task(&store, "bg_question_limit", "ses_worker", "ses_parent");
    let question = "🧭".repeat(241);
    let result = dispatch(
        "record",
        json!({
            "requestID": "ask_worker_question_241", "recipientKind": "parent_session",
            "askerSessionID": "ses_worker", "taskID": "bg_question_limit",
            "parentSessionID": "ses_parent", "question": question,
        }),
        &store,
        None,
    )
    .expect("worker-to-head asks are outside the user ask limit");
    assert_eq!(
        result["request"]["question"]
            .as_str()
            .unwrap()
            .chars()
            .count(),
        241
    );
}

#[test]
fn provider_consent_records_are_not_subject_to_general_question_limit() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("consent-ask-question-241.db");
    let question = "🧭".repeat(241);
    let result = dispatch(
        "record",
        json!({
            "requestID": "ask_consent_question_241", "purpose": "provider_consent",
            "recipientKind": "user", "askerSessionID": "ses_head", "question": question,
        }),
        &store,
        None,
    )
    .expect("provider consent asks are outside the general user ask limit");
    assert_eq!(
        result["request"]["question"]
            .as_str()
            .unwrap()
            .chars()
            .count(),
        241
    );
}

#[test]
fn ask_recommended_option_rejects_a_nonmatching_label() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("ask-recommended-invalid");
    let error = dispatch(
        "record",
        json!({
            "requestID": "ask_bad_recommendation", "recipientKind": "user",
            "askerSessionID": "ses_head", "question": "Deploy?",
            "options": ["Deploy now", "Hold"], "recommended": "deploy now",
        }),
        &store,
        None,
    )
    .expect_err("a non-matching label must be refused");
    assert_eq!(error.code, "invalid_request");
    assert!(error.message.contains("ask_recommended_option_invalid"));
    assert!(error.message.contains("Deploy now"));
    assert!(error.message.contains("Hold"));
    assert!(store.get("ask_bad_recommendation").unwrap().is_none());
}

/// An update is a patch: an omitted recommendation carries over like any
/// other omitted field, a sent one replaces it, and new options that no
/// longer contain the stored recommendation are refused by the same
/// exact-match check a sent recommendation gets.
#[test]
fn ask_update_keeps_an_omitted_recommendation_replaces_a_sent_one_and_refuses_options_that_drop_it()
{
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("ask-recommended-patch");
    let created = dispatch(
        "record",
        json!({
            "requestID": "ask_recommended", "recipientKind": "user",
            "askerSessionID": "ses_head", "question": "Deploy?",
            "options": ["Deploy now", "Hold"], "defaultDecision": "Hold",
            "recommended": "Deploy now",
            "whyItMatters": "Availability", "scope": "production", "reversibility": 0.5,
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(
        created["request"]["options"],
        json!([
            {"label": "Deploy now", "recommended": true}, {"label": "Hold"}
        ])
    );
    assert_eq!(created["request"]["defaultDecision"], "Hold");

    // Only the question: options, default and recommendation are kept.
    let updated = dispatch(
        "update_user_ask",
        json!({
            "requestID": "ask_recommended", "askerSessionID": "ses_head",
            "question": "Deploy after review?",
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(updated["status"], "updated", "{updated}");
    assert_eq!(updated["request"]["question"], "Deploy after review?");
    assert_eq!(updated["request"]["revision"], 2);
    assert_eq!(
        updated["request"]["options"],
        json!([
            {"label": "Deploy now", "recommended": true}, {"label": "Hold"}
        ])
    );
    assert_eq!(updated["request"]["defaultDecision"], "Hold");

    // A sent recommendation replaces the stored one.
    let moved = dispatch(
        "update_user_ask",
        json!({
            "requestID": "ask_recommended", "askerSessionID": "ses_head",
            "recommended": "Hold",
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(moved["status"], "updated", "{moved}");
    assert_eq!(moved["request"]["revision"], 3);
    assert_eq!(
        moved["request"]["options"],
        json!([
            {"label": "Deploy now"}, {"label": "Hold", "recommended": true}
        ])
    );
    assert_eq!(
        moved["request"]["revisions"][1]["options"],
        json!([
            {"label": "Deploy now", "recommended": true}, {"label": "Hold"}
        ]),
        "the superseded revision keeps the recommendation it carried"
    );

    // New options that drop the stored recommendation are refused, and the
    // ask is left as it was.
    let before = store.get("ask_recommended").unwrap().unwrap();
    let error = dispatch(
        "update_user_ask",
        json!({
            "requestID": "ask_recommended", "askerSessionID": "ses_head",
            "options": ["Restart", "Cancel"],
        }),
        &store,
        None,
    )
    .expect_err("options without the stored recommendation must be refused");
    assert_eq!(error.code, "invalid_request");
    assert!(
        error.message.contains("ask_recommended_option_invalid"),
        "{}",
        error.message
    );
    assert!(error.message.contains("Restart"), "{}", error.message);
    assert!(error.message.contains("Cancel"), "{}", error.message);
    assert_eq!(store.get("ask_recommended").unwrap().unwrap(), before);

    // New options that still contain it keep it.
    let kept = dispatch(
        "update_user_ask",
        json!({
            "requestID": "ask_recommended", "askerSessionID": "ses_head",
            "options": ["Restart", "Hold"],
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(
        kept["request"]["options"],
        json!([
            {"label": "Restart"}, {"label": "Hold", "recommended": true}
        ])
    );

    // An update naming nothing but the ask changes nothing and bumps no
    // revision: the kept recommendation matches the stored one.
    let noop = dispatch(
        "update_user_ask",
        json!({ "requestID": "ask_recommended", "askerSessionID": "ses_head" }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(noop["status"], "unchanged", "{noop}");
    assert_eq!(noop["request"]["revision"], 4);
}

/// Changing only the recommendation leaves the user-facing framing as it
/// was, and lands exactly where restating every field would: same stored
/// ask, one revision bump, and a replay that writes nothing.
#[test]
fn ask_update_with_only_recommended_matches_restating_every_field() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("ask-recommended-only");
    let framing = json!({
        "recipientKind": "user", "askerSessionID": "ses_head",
        "question": "Grant the refund?", "context": "Order 41 arrived damaged",
        "options": ["Grant it", "Refuse and give the reason"],
        "defaultDecision": "Grant it", "recommended": "Grant it",
        "whyItMatters": "Customer trust", "scope": "billing",
        "reversibility": 0.4, "materialDamage": false, "urgency": "high",
    });
    for id in ["ask_patch", "ask_full"] {
        let mut record = framing.clone();
        record["requestID"] = json!(id);
        dispatch("record", record, &store, None).unwrap();
    }
    let patch = json!({
        "requestID": "ask_patch", "askerSessionID": "ses_head",
        "recommended": "Refuse and give the reason", "at": 5_000,
    });
    let patched = dispatch("update_user_ask", patch.clone(), &store, None).unwrap();
    let mut full = framing.clone();
    full["requestID"] = json!("ask_full");
    full["recommended"] = json!("Refuse and give the reason");
    // Both updates land at the same instant so the recomputed silence
    // policies are comparable.
    full["at"] = json!(5_000);
    let restated = dispatch("update_user_ask", full, &store, None).unwrap();

    assert_eq!(patched["status"], "updated", "{patched}");
    assert_eq!(restated["status"], "updated", "{restated}");
    let patched = &patched["request"];
    assert_eq!(patched["question"], "Grant the refund?");
    assert_eq!(patched["context"], "Order 41 arrived damaged");
    assert_eq!(patched["defaultDecision"], "Grant it");
    assert_eq!(
        patched["options"],
        json!([
            {"label": "Grant it"},
            {"label": "Refuse and give the reason", "recommended": true}
        ])
    );
    assert_eq!(patched["revision"], 2);
    for key in [
        "question",
        "context",
        "options",
        "answerKind",
        "defaultDecision",
        "whyItMatters",
        "scope",
        "reversibility",
        "materialDamage",
        "urgency",
        "revision",
        "silencePolicy",
    ] {
        assert_eq!(
            patched.get(key),
            restated["request"].get(key),
            "{key} differs between a patch and a full restatement"
        );
    }
    let replay = dispatch("update_user_ask", patch, &store, None).unwrap();
    assert_eq!(replay["status"], "unchanged", "{replay}");
    assert_eq!(replay["request"]["revision"], 2);
}

#[test]
fn ask_update_inherits_omitted_decision_fields_and_phone_options() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("ask-update.db");
    evidence_asker(&store);
    evidence_dispatch(
        "record",
        &store,
        None,
        json!({
            "requestID": "ask_old", "recipientKind": "user",
            "question": "Deploy?", "context": "Before",
            "options": ["Deploy now", "Hold"], "defaultDecision": "Hold",
            "reversibility": 0.8, "materialDamage": true, "urgency": "high",
            "scope": "production", "whyItMatters": "Availability",
            "attachments": [{"title": "evidence", "mime": "text/plain", "contentB64": "b2s="}],
        }),
    );
    let patch = json!({
        "requestID": "ask_old", "askerSessionID": FORM_ASKER,
        "question": "Deploy after the restart?", "context": "After",
    });
    let result = dispatch("update_user_ask", patch.clone(), &store, None).unwrap();
    assert_eq!(result["status"], "updated");
    assert_eq!(result["mode"], "park");
    let updated = &result["request"];
    assert_eq!(
        updated["requestID"], "ask_old",
        "an update keeps the ask id"
    );
    assert_eq!(updated["revision"], 2);
    assert_eq!(
        updated["options"],
        json!([{"label": "Deploy now"}, {"label": "Hold"}])
    );
    assert_eq!(updated["answerKind"], "single");
    assert_eq!(updated["defaultDecision"], "Hold");
    assert_eq!(updated["reversibility"], 0.8);
    assert_eq!(updated["materialDamage"], true);
    assert_eq!(updated["urgency"], "high");
    assert_eq!(updated["scope"], "production");
    assert_eq!(updated["whyItMatters"], "Availability");
    assert_eq!(updated["context"], "After");
    assert_eq!(updated["question"], "Deploy after the restart?");
    let pointers = store.ask_artifact_pointers("ask_old").unwrap();
    assert_eq!(pointers.len(), 1);
    assert_eq!(store.ask_attachment_count("ask_old").unwrap(), 0);
    assert_eq!(
        prefrontal_core_module::artifacts_v2::read_core_file(&store, &pointers[0].artifact_id)
            .unwrap(),
        b"ok"
    );
    let pending = dispatch(
        "list_pending_for_user",
        json!({"askerSessionID": FORM_ASKER}),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(pending.as_array().unwrap().len(), 1);
    assert_eq!(pending[0]["requestID"], "ask_old");
    assert_eq!(pending[0]["options"], updated["options"]);
    assert_eq!(pending[0]["answerKind"], "single");
    // A replayed update (a retried call) is recognised and writes nothing.
    let replay = dispatch("update_user_ask", patch, &store, None).unwrap();
    assert_eq!(replay["status"], "unchanged");
    assert_eq!(replay["request"]["requestID"], "ask_old");
    assert_eq!(replay["request"]["revision"], 2);
    // Only the asker may update.
    let stranger = dispatch(
        "update_user_ask",
        json!({
            "requestID": "ask_old", "askerSessionID": "ses_other", "question": "Mine?",
        }),
        &store,
        None,
    )
    .expect_err("another session cannot update the ask");
    assert!(
        stranger.message.contains("only the asker"),
        "{}",
        stranger.message
    );
}

#[test]
fn ask_update_replaces_explicit_options_and_clears_empty_values() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("ask-update-options.db");
    evidence_asker(&store);
    evidence_dispatch(
        "record",
        &store,
        None,
        json!({
            "requestID": "ask_old", "recipientKind": "user",
            "question": "Deploy?", "options": ["Deploy", "Hold"], "defaultDecision": "Hold",
            "whyItMatters": "Availability", "scope": "production", "reversibility": 0.5,
            "attachments": [{"title": "evidence", "mime": "text/plain", "contentB64": "b2s="}],
        }),
    );
    let updated = dispatch(
        "update_user_ask",
        json!({
            "requestID": "ask_old", "askerSessionID": FORM_ASKER,
            "question": "Which?", "options": ["Restart", "Cancel"],
            "defaultDecision": "Cancel",
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(
        updated["request"]["options"],
        json!([{"label": "Restart"}, {"label": "Cancel"}])
    );
    let cleared = dispatch(
        "update_user_ask",
        json!({
            "requestID": "ask_old", "askerSessionID": FORM_ASKER,
            "question": "Explain?", "options": [],
            "defaultDecision": "", "artifact_ids": [],
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(cleared["request"]["requestID"], "ask_old");
    assert_eq!(cleared["request"]["revision"], 3);
    assert!(cleared["request"]["options"].is_null());
    // Clearing the options re-derives the answer kind instead of keeping a pick.
    assert_eq!(cleared["request"]["answerKind"], "free_form");
    assert_eq!(cleared["request"]["defaultDecision"], "");
    assert_eq!(store.ask_attachment_count("ask_old").unwrap(), 0);
    assert!(store.ask_artifact_pointers("ask_old").unwrap().is_empty());
    assert_eq!(
        cleared["request"]["revisions"][1]["options"],
        json!([{"label": "Restart"}, {"label": "Cancel"}]),
        "each superseded revision keeps what it offered"
    );
}

#[test]
fn work_answer_revision_rejects_a_changed_question_without_claiming_an_earlier_answer() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("ask-work-revision.db");
    dispatch(
        "record",
        json!({
            "requestID": "ask_version", "recipientKind": "user", "askerSessionID": "ses_head",
            "question": "Deploy?", "options": ["Deploy", "Hold"],
        }),
        &store,
        None,
    )
    .unwrap();
    dispatch(
        "update_user_ask",
        json!({
            "requestID": "ask_version", "askerSessionID": "ses_head",
            "question": "Deploy despite the new risk?", "options": ["Deploy", "Hold"],
        }),
        &store,
        None,
    )
    .unwrap();
    let stale = dispatch(
        "persist_answer",
        json!({
            "requestID": "ask_version", "answer": "Deploy", "expectedRevision": 1,
            "callerOperatorAuthenticated": true,
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(stale["ok"], false, "{stale}");
    assert_eq!(stale["code"], "ask_revised");
    assert_eq!(stale["error"], "Ask ask_version changed while you were answering; inspect the current question and choose again.");
    assert_eq!(stale["request"]["revision"], 2);
    assert_eq!(stale["request"]["question"], "Deploy despite the new risk?");
    assert!(stale["request"]["answeredAt"].is_null());
    assert!(stale.get("delivery").is_none());
    assert!(store.get("ask_version").unwrap().unwrap().answer.is_none());
    let current = dispatch(
        "persist_answer",
        json!({
            "requestID": "ask_version", "answer": "Deploy", "expectedRevision": 2,
            "callerOperatorAuthenticated": true,
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(current["ok"], true, "{current}");
    assert_eq!(current["request"]["answeredRevision"], 2);
}

#[test]
fn ask_revision_checked_dismiss_refuses_stale_and_accepts_current() {
    let store = fresh_store("ask-dismiss-revision.db");
    dispatch(
        "record",
        json!({
            "requestID": "ask_dismiss_revision", "recipientKind": "user",
            "askerSessionID": "ses_head", "question": "Deploy?", "askedAt": 10,
        }),
        &store,
        None,
    )
    .unwrap();
    let updated = dispatch(
        "update_user_ask",
        json!({
            "requestID": "ask_dismiss_revision", "askerSessionID": "ses_head",
            "question": "Deploy despite the new risk?", "at": 20,
        }),
        &store,
        None,
    )
    .unwrap();
    let dismiss = |revision| {
        dispatch(
            "resolve_user_ask_checked",
            json!({
                "requestID": "ask_dismiss_revision", "expectedRevision": revision,
                "callerOperatorAuthenticated": true, "resolution": "Handled elsewhere", "at": 30,
            }),
            &store,
            None,
        )
        .unwrap()
    };
    let stale = dismiss(1);
    assert_eq!(stale["code"], "ask_revised", "{stale}");
    assert_eq!(stale["ok"], false);
    assert_eq!(stale["request"], updated["request"]);
    assert!(stale["error"].is_string());
    assert_eq!(stale.as_object().unwrap().len(), 4);
    let pending = dispatch(
        "list_pending_for_user",
        json!({"askerSessionID": "ses_head"}),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(pending, json!([updated["request"]]));
    assert_eq!(pending[0]["revision"], 2);
    assert_eq!(pending[0]["question"], "Deploy despite the new risk?");
    assert!(pending[0]["answer"].is_null());
    assert!(pending[0]["answeredAt"].is_null());
    let current = dismiss(2);
    assert_eq!(current["ok"], true, "{current}");
    assert_eq!(current["request"]["revision"], 2);
    assert_eq!(current["request"]["canceledAt"], 30);
}

/// The checked Dismiss requires a positive integer revision and refuses any
/// other value, missing included, before touching the ask. The unchecked
/// Dismiss keeps ignoring the field.
#[test]
fn ask_revision_checked_dismiss_requires_a_positive_integer() {
    let store = fresh_store("ask-dismiss-invalid-revision.db");
    dispatch(
        "record",
        json!({
            "requestID": "ask_dismiss_revision", "recipientKind": "user",
            "askerSessionID": "ses_head", "question": "Deploy?", "askedAt": 10,
        }),
        &store,
        None,
    )
    .unwrap();
    let base = json!({"requestID": "ask_dismiss_revision", "callerOperatorAuthenticated": true});
    let mut cases = vec![base.clone()];
    for revision in [Value::Null, json!(0), json!(-1), json!(1.5), json!("1")] {
        let mut params = base.clone();
        params["expectedRevision"] = revision;
        cases.push(params);
    }
    for params in cases {
        let err = dispatch("resolve_user_ask_checked", params.clone(), &store, None)
            .expect_err("a missing or malformed expectedRevision must be refused");
        assert_eq!(err.code, "invalid_request", "{params}");
        assert!(err.message.contains("expectedRevision"), "{params}");
    }
    let ask = store.get("ask_dismiss_revision").unwrap().unwrap();
    assert!(ask.canceled_at.is_none() && ask.answer.is_none());

    let unchecked = dispatch(
        "resolve_user_ask",
        json!({"requestID": "ask_dismiss_revision", "callerOperatorAuthenticated": true,
            "expectedRevision": 0}),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(unchecked["ok"], true, "{unchecked}");
}

/// The phone answers by option label and may still show the revision before
/// an update. A label the update kept is the same decision and is accepted; a
/// label the update removed is refused by name, and nothing is recorded.
#[test]
fn answer_after_update_accepts_kept_options_and_refuses_removed_ones_by_name() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let store = fresh_store("ask-update-answer.db");
    for id in ["ask_kept", "ask_gone"] {
        dispatch(
            "record",
            json!({
                "requestID": id, "recipientKind": "user", "askerSessionID": "ses_head",
                "question": "Deploy?", "options": ["Deploy", "Hold"],
            }),
            &store,
            None,
        )
        .unwrap();
        dispatch(
            "update_user_ask",
            json!({
                "requestID": id, "askerSessionID": "ses_head",
                "question": "Deploy after the restart?", "options": ["Deploy", "Wait a day"],
            }),
            &store,
            None,
        )
        .unwrap();
    }
    let kept = dispatch(
        "persist_answer",
        json!({
            "requestID": "ask_kept", "answer": "Deploy", "callerOperatorAuthenticated": true,
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(kept["ok"], true, "{kept}");
    assert_eq!(kept["request"]["answeredRevision"], 2);

    let gone = dispatch(
        "persist_answer",
        json!({
            "requestID": "ask_gone", "answer": "Hold", "callerOperatorAuthenticated": true,
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(gone["ok"], false, "{gone}");
    assert_eq!(gone["code"], "option_removed");
    assert_eq!(gone["option"], "Hold");
    assert!(
        gone["error"].as_str().unwrap().contains("'Hold'"),
        "the refusal names the option: {gone}"
    );
    assert!(store
        .get("ask_gone")
        .unwrap()
        .unwrap()
        .answered_at
        .is_none());
}

#[test]
fn record_reply_carries_module_owned_block_or_park_mode() {
    let _guard = AUTONOMY_ENV_LOCK.lock().unwrap();
    let config_home = temp_path("record-mode-config");
    std::fs::create_dir_all(config_home.join("cortexkit")).unwrap();
    let _xdg = ScopedEnvVar::set("XDG_CONFIG_HOME", &config_home);
    let store = fresh_store("record-mode.db");
    seed_worker_task(&store, "bg_mode", "ses_child", "ses_parent");

    let parent = dispatch(
        "record",
        json!({
            "requestID": "pq_mode",
            "recipientKind": "parent_session",
            "askerSessionID": "ses_child",
            "taskID": "bg_mode",
            "question": "Need input?",
            "blocking": false,
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(parent["mode"], "block");
    assert_eq!(parent["request"]["blocking"], true);

    let user = dispatch(
        "record",
        json!({
            "requestID": "ask_mode",
            "recipientKind": "user",
            "askerSessionID": "ses_head",
            "question": "Approve?",
            "blocking": true,
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(user["mode"], "park");
    assert_eq!(user["request"]["blocking"], false);
    assert_eq!(user["request"]["silencePolicy"]["mode"], "block");
}

fn answer_ask(
    store: &SharedStore,
    project: &Path,
    request_id: &str,
    caller_session: &str,
    operator_authenticated: bool,
) -> Result<Value, OpError> {
    dispatch_with_artifact_route(
        "persist_answer",
        json!({
            "requestID": request_id,
            "answer": "approved",
            "callerHarness": "opencode",
            "callerSession": caller_session,
            "callerOperatorAuthenticated": operator_authenticated,
            "answeredBy": caller_session,
        }),
        store,
        Some(project),
        Some(ArtifactRoute {
            source_path: None,
            principal: Some(caller_session),
            project_id: None,
        }),
    )
}

#[test]
fn get_enforces_session_read_authority_without_leaking_existence() {
    let store = fresh_store("ask-read-authority.db");
    let project = temp_path("ask-read-authority-project");
    std::fs::create_dir_all(&project).unwrap();
    record_answer_fixture(&store, &project, "ask-private", "user", "ses-asker", None);
    let read = |id: &str, session: &str, is_head: bool| {
        dispatch(
            "get",
            json!({"requestID":id,"callerSession":session,"callerIsHead":is_head}),
            &store,
            Some(&project),
        )
        .unwrap()
    };
    let refused = read("ask-private", "ses-stranger", true);
    assert_eq!(
        refused,
        json!({"ok":false,"code":"not_found","error":crate::dispatch::ask::ASK_NOT_VISIBLE})
    );
    assert_eq!(refused, read("ask-missing", "ses-stranger", true));
    assert_eq!(
        read("ask-private", "ses-asker", false)["question"],
        "Approve?"
    );
    record_answer_fixture(
        &store,
        &project,
        "ask-parent-read",
        "parent_session",
        "ses-child",
        Some("ses-parent"),
    );
    assert_eq!(read("ask-parent-read", "ses-parent", false), refused);
    assert_eq!(
        read("ask-parent-read", "ses-parent", true)["requestID"],
        "ask-parent-read"
    );
    assert_eq!(
        read("ask-parent-read", "ses-child", false)["requestID"],
        "ask-parent-read"
    );
    let unrelated_head = read("ask-parent-read", "ses-unrelated-head", true);
    assert_eq!(unrelated_head, refused);
    assert_eq!(
        unrelated_head,
        read("ask-missing", "ses-unrelated-head", true)
    );
}

#[test]
fn head_list_is_bounded_but_shared_dispatch_and_single_reads_stay_full() {
    let store = fresh_store("ask-list-bounds.db");
    let project = temp_path("ask-list-bounds-project");
    std::fs::create_dir_all(&project).unwrap();
    let long = "🦀".repeat(10_000);
    for i in 0..30 {
        let id = format!("ask-{i:03}");
        dispatch(
            "record",
            json!({
                "requestID": id,
                "recipientKind": "user",
                "askerSessionID": "ses-asker",
                "question": "Approve?",
                "context": long,
                "askedAt": i,
                "callerDirectory": project.to_string_lossy(),
            }),
            &store,
            Some(&project),
        )
        .unwrap();
    }
    let list = |state: &str, scope| {
        list_head_asks(&store, scope, state, None)
            .unwrap()
            .into_summaries()
    };
    for answered in [false, true] {
        if answered {
            for i in 0..30 {
                store
                    .persist_answer_by(&format!("ask-{i:03}"), &long, 1000, None)
                    .unwrap();
            }
        }
        for scope in [
            prefrontal_core_store::AskListScope::Session {
                session: "ses-asker",
                is_head: true,
            },
            prefrontal_core_store::AskListScope::User {
                session: "ses-asker",
            },
        ] {
            for state in [if answered { "answered" } else { "open" }, "all"] {
                let asks = list(state, scope);
                assert_eq!(asks.len(), 25);
                assert_eq!(asks[0]["requestID"], "ask-029");
                assert_eq!(asks[24]["requestID"], "ask-005");
                for ask in asks {
                    assert_eq!(ask["question"], "Approve?");
                    assert_eq!(ask["context"], "🦀".repeat(256));
                    if answered {
                        assert_eq!(ask["answer"], "🦀".repeat(256));
                    }
                    assert!(ask.get("total").is_none());
                    assert!(ask.get("more").is_none());
                }
            }
            assert!(list(if answered { "open" } else { "answered" }, scope).is_empty());
        }
        let shared = dispatch(
            "list_pending_for_user",
            json!({"callerSession":"ses-asker", "callerIsHead":true, "state":"all"}),
            &store,
            None,
        )
        .unwrap();
        let shared = shared.as_array().unwrap();
        assert_eq!(shared.len(), 30);
        assert_eq!(shared[0]["requestID"], "ask-000");
        assert_eq!(shared[29]["requestID"], "ask-029");
        assert_eq!(shared[0]["context"], long);
        if answered {
            assert_eq!(shared[0]["answer"], long);
        }
        let operator = dispatch("list_pending_for_user", json!({}), &store, None).unwrap();
        if answered {
            assert!(operator.as_array().unwrap().is_empty());
        } else {
            assert_eq!(operator.as_array().unwrap().len(), 30);
            assert_eq!(operator[0]["requestID"], "ask-000");
            assert_eq!(operator[0]["context"], long);
        }
    }
    let full = dispatch(
        "get",
        json!({"requestID":"ask-029", "callerSession":"ses-asker"}),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(full["question"], "Approve?");
    assert_eq!(full["context"], long);
    assert_eq!(full["answer"], long);
}

#[test]
fn app_pending_ask_page_uses_stable_cursor_and_preserves_scope() {
    let store = fresh_store("app-pending-ask-page.db");
    let project = temp_path("app-pending-ask-page-project");
    std::fs::create_dir_all(&project).unwrap();
    for i in (0..=201).rev() {
        dispatch(
            "record",
            json!({
                "requestID": format!("ask-{i:03}"), "recipientKind": "user",
                "askerSessionID": if i == 201 { "ses-other" } else { "ses-page" },
                "question": "Approve?", "askedAt": 1000_i64,
                "callerDirectory": project.to_string_lossy(),
            }),
            &store,
            Some(&project),
        )
        .unwrap();
    }
    let read = |params| dispatch("list_pending_for_user", params, &store, None).unwrap();
    for scope in [
        json!({}),
        json!({"askerSessionID":"ses-page"}),
        json!({"callerSession":"ses-page", "callerIsHead":true}),
    ] {
        let legacy = read(scope.clone());
        assert_eq!(legacy.as_array().unwrap().len(), 200);
        let offset = if scope == json!({}) { 2 } else { 1 };
        for (index, ask) in legacy.as_array().unwrap().iter().enumerate() {
            assert_eq!(ask["requestID"], format!("ask-{:03}", index + offset));
        }
        let mut request = scope.clone();
        request["cursor"] = Value::Null;
        let first = read(request.clone());
        let first_rows = first["asks"].as_array().unwrap();
        assert_eq!(first_rows.len(), 200);
        for (index, ask) in first_rows.iter().enumerate() {
            assert_eq!(ask["requestID"], format!("ask-{index:03}"));
        }
        assert_eq!(
            &first_rows[offset..],
            &legacy.as_array().unwrap()[..200 - offset]
        );
        assert_eq!(first["more"], json!({"askedAt":1000,"requestID":"ask-199"}));
        request["cursor"] = first["more"].clone();
        let last = read(request);
        let ids: Vec<_> = last["asks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|ask| ask["requestID"].as_str().unwrap())
            .collect();
        assert_eq!(
            ids,
            if scope == json!({}) {
                vec!["ask-200", "ask-201"]
            } else {
                vec!["ask-200"]
            }
        );
        assert!(last.get("more").is_none());
    }
}

#[test]
fn answered_state_lists_session_asks_after_answer_delivery() {
    let store = fresh_store("ask-list-answered.db");
    let project = temp_path("ask-list-answered-project");
    std::fs::create_dir_all(&project).unwrap();
    record_answer_fixture(&store, &project, "ask-answered", "user", "ses-asker", None);
    record_answer_fixture(&store, &project, "ask-open", "user", "ses-asker", None);
    record_answer_fixture(&store, &project, "ask-foreign", "user", "ses-other", None);
    answer_ask(&store, &project, "ask-answered", "ses-asker", true).unwrap();
    store.mark_consumed("ask-answered", 20_000).unwrap();
    let list = |state: Option<&str>| {
        let mut params = json!({"callerSession":"ses-asker"});
        if let Some(state) = state {
            params["state"] = json!(state);
        }
        dispatch("list_pending_for_user", params, &store, None).unwrap()
    };
    assert_eq!(list(None).as_array().unwrap().len(), 1);
    assert_eq!(list(Some("answered"))[0]["requestID"], "ask-answered");
    assert_eq!(list(Some("answered")).as_array().unwrap().len(), 1);
    assert_eq!(list(Some("all")).as_array().unwrap().len(), 2);
}

#[test]
fn read_returns_answer_and_parent_provenance() {
    let store = fresh_store("ask-read-answer.db");
    let project = temp_path("ask-read-answer-project");
    std::fs::create_dir_all(&project).unwrap();
    record_answer_fixture(
        &store,
        &project,
        "ask-recover",
        "parent_session",
        "ses-child",
        Some("ses-parent"),
    );
    answer_ask(&store, &project, "ask-recover", "ses-parent", false).unwrap();
    let request = dispatch(
        "get",
        json!({"requestID":"ask-recover","callerSession":"ses-child"}),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(request["answer"], "approved");
    assert_eq!(request["answeredBy"], "ses-parent");
    assert!(request["answeredAtMs"].is_i64());
    let reply = ask_render::dispatch(
        "ask.render",
        &json!({"operation":"read","now_ms":20_000,"request":request}),
    )
    .unwrap();
    let text = reply["rendered_text"].as_str().unwrap();
    assert!(text.contains("Question: Approve?"), "{text}");
    assert!(text.contains("Answer: approved"), "{text}");
    assert!(text.contains("Answered by: parent"), "{text}");
    assert!(text.contains("Answered at:"), "{text}");
    assert!(!text.contains("ses-parent"), "{text}");
}

fn record_answer_fixture(
    store: &SharedStore,
    project: &Path,
    request_id: &str,
    recipient_kind: &str,
    asker_session: &str,
    parent_session: Option<&str>,
) {
    let mut params = json!({
        "requestID": request_id,
        "recipientKind": recipient_kind,
        "askerSessionID": asker_session,
        "question": "Approve?",
        "callerDirectory": project.to_string_lossy(),
    });
    if let Some(parent_session) = parent_session {
        let task_id = format!("bg-{request_id}");
        seed_worker_task(store, &task_id, asker_session, parent_session);
        params["parentSessionID"] = json!(parent_session);
        params["taskID"] = json!(task_id);
    }
    dispatch("record", params, store, Some(project)).unwrap();
}

fn answer_owner_loop_ask(
    store: &SharedStore,
    project: &Path,
    request_id: &str,
    answer: &str,
) -> Value {
    record_answer_fixture(store, project, request_id, "user", "ses-owner", None);
    dispatch_with_artifact_route(
        "persist_answer",
        json!({
            "requestID": request_id,
            "answer": answer,
            "callerOperatorAuthenticated": true,
        }),
        store,
        Some(project),
        Some(ArtifactRoute {
            source_path: None,
            principal: Some("ses-owner"),
            project_id: None,
        }),
    )
    .unwrap()
}

#[tokio::test]
async fn head_user_ask_activity_follows_commits_and_never_records_answer_text() {
    let store = fresh_store("ask-activity-commits.db");
    let project = temp_path("ask-activity-commits-project");
    std::fs::create_dir_all(&project).unwrap();
    let (ledger, sender) = observe_ask_activity(&store);

    let file_ask = |id: &str, question: &str, extra: Value| {
        let mut params = json!({
            "requestID": id,
            "recipientKind": "user",
            "askerSessionID": "ses_head",
            "question": question,
            "reversibility": 1.0,
            "__ask_head_agent_id": "ag_head",
        });
        for (key, value) in extra.as_object().unwrap() {
            params[key] = value.clone();
        }
        dispatch("record", params, &store, Some(&project)).unwrap()
    };

    let choice_id = "ask_ledger_choice";
    let recorded = file_ask(
        choice_id,
        "Approve the update?",
        json!({"options":["approved","decline"],"answerKind":"single"}),
    );
    assert_eq!(recorded["request"]["requestID"], choice_id);
    assert!(AskStore::get(store.as_ref(), choice_id).unwrap().is_some());
    sender.wait_for(1).await;

    let answer = dispatch_with_artifact_route(
        "persist_answer",
        json!({
            "requestID": choice_id,
            "answer": "approved",
            "callerHarness": "opencode",
            "callerOperatorAuthenticated": true,
            "answeredBy": "ses_head",
        }),
        &store,
        Some(&project),
        Some(ArtifactRoute {
            source_path: None,
            principal: Some("ses_head"),
            project_id: None,
        }),
    )
    .unwrap();
    assert_eq!(answer["ok"], true, "{answer}");
    assert!(AskStore::get(store.as_ref(), choice_id)
        .unwrap()
        .unwrap()
        .answered_at
        .is_some());
    sender.wait_for(2).await;

    let secret = "private free-text answer must stay out of activity";
    let free_id = "ask_ledger_free";
    file_ask(
        free_id,
        "What should the note say?",
        json!({"answerKind":"free_form"}),
    );
    sender.wait_for(3).await;
    let free_answer = dispatch_with_artifact_route(
        "persist_answer",
        json!({
            "requestID": free_id,
            "answer": secret,
            "callerHarness": "opencode",
            "callerOperatorAuthenticated": true,
            "answeredBy": "ses_head",
        }),
        &store,
        Some(&project),
        Some(ArtifactRoute {
            source_path: None,
            principal: Some("ses_head"),
            project_id: None,
        }),
    )
    .unwrap();
    assert_eq!(free_answer["ok"], true, "{free_answer}");
    assert!(AskStore::get(store.as_ref(), free_id)
        .unwrap()
        .unwrap()
        .answered_at
        .is_some());
    sender.wait_for(4).await;

    let dismiss_id = "ask_ledger_dismiss";
    file_ask(dismiss_id, "Continue without this decision?", json!({}));
    sender.wait_for(5).await;
    let resolution = "free text dismissal reason must stay private";
    let dismissed = dispatch(
        "resolve_user_ask",
        json!({
            "requestID": dismiss_id,
            "askerSessionID": "ses_head",
            "resolution": resolution,
        }),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(dismissed["ok"], true, "{dismissed}");
    assert!(AskStore::get(store.as_ref(), dismiss_id)
        .unwrap()
        .unwrap()
        .canceled_at
        .is_some());
    sender.wait_for(6).await;

    let calls = sender.0.lock().unwrap();
    let events = calls
        .iter()
        .map(|bytes| serde_json::from_slice::<Value>(bytes).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 6);
    assert_eq!(
        events[0]["kind"],
        prefrontal_core::module_name!(".ask_filed")
    );
    assert_eq!(events[0]["summary"], "Ask filed: Approve the update?");
    assert_eq!(events[0]["subject"], json!({"type":"ask","id":choice_id}));
    assert_eq!(
        events[1]["kind"],
        prefrontal_core::module_name!(".ask_answered")
    );
    assert_eq!(events[1]["details"], json!({"option":"approved"}));
    assert_eq!(
        events[3]["kind"],
        prefrontal_core::module_name!(".ask_answered")
    );
    assert_eq!(events[3]["details"], json!({}));
    assert_eq!(
        events[5]["kind"],
        prefrontal_core::module_name!(".ask_answered")
    );
    assert_eq!(events[5]["details"], json!({"option":"dismissed"}));
    let serialized = calls.iter().flatten().copied().collect::<Vec<_>>();
    let serialized = String::from_utf8_lossy(&serialized);
    assert!(!serialized.contains(secret));
    assert!(!serialized.contains(resolution));
    drop(calls);
    ledger.stop();
}

#[tokio::test]
async fn ask_activity_lookup_failure_never_changes_committed_replies() {
    let store = fresh_store("ask-activity-lookup-failure.db");
    let project = temp_path("ask-activity-lookup-failure-project");
    std::fs::create_dir_all(&project).unwrap();
    let (ledger, sender) = observe_ask_activity(&store);
    let ask_id = "ask_lookup_failure";
    store.fail_next_head_user_ask_activity_lookup();

    let recorded = dispatch(
        "record",
        json!({
            "requestID": ask_id,
            "recipientKind": "user",
            "askerSessionID": "ses_head",
            "question": "Approve this committed operation?",
            "options": ["approved", "decline"],
            "answerKind": "single",
            "reversibility": 1.0,
            "__ask_head_agent_id": "ag_head",
        }),
        &store,
        Some(&project),
    )
    .unwrap();
    assert_eq!(recorded["request"]["requestID"], ask_id);
    assert!(AskStore::get(store.as_ref(), ask_id).unwrap().is_some());

    store.fail_next_head_user_ask_activity_lookup();
    let answered = dispatch_with_artifact_route(
        "persist_answer",
        json!({
            "requestID": ask_id,
            "answer": "approved",
            "callerHarness": "opencode",
            "callerOperatorAuthenticated": true,
            "answeredBy": "ses_head",
        }),
        &store,
        Some(&project),
        Some(ArtifactRoute {
            source_path: None,
            principal: Some("ses_head"),
            project_id: None,
        }),
    )
    .unwrap();
    assert_eq!(answered["ok"], true, "{answered}");
    assert!(AskStore::get(store.as_ref(), ask_id)
        .unwrap()
        .unwrap()
        .answered_at
        .is_some());
    tokio::task::yield_now().await;
    assert!(sender.0.lock().unwrap().is_empty());
    ledger.stop();
}

/// The reply to an owner-loop answer names what happens to the text after
/// the chosen option. A mint answer with text is accepted and stored, and
/// its reply says plainly that the text does not bind.
#[test]
fn owner_loop_answer_reply_names_what_happens_to_its_text() {
    let store = fresh_store("owner-loop-answer-outcome.db");
    let project = temp_path("owner-loop-answer-outcome-project");
    std::fs::create_dir_all(&project).unwrap();

    let guided = answer_owner_loop_ask(
        &store,
        &project,
        "owner-loop-ct_guided-r5",
        "continue 1 more rounds. Add a double-booking guard.",
    );
    assert_eq!(guided["ok"], true, "{guided}");
    let note = guided["ownerLoopOutcome"].as_str().unwrap_or_default();
    assert!(
        note.contains("recorded as an owner ruling for round 6"),
        "{guided}"
    );

    let bare = answer_owner_loop_ask(
        &store,
        &project,
        "owner-loop-ct_bare-r5",
        "continue 1 more rounds",
    );
    assert_eq!(bare["ok"], true, "{bare}");
    assert!(
        bare["ownerLoopOutcome"]
            .as_str()
            .unwrap_or_default()
            .contains("no owner ruling is recorded"),
        "{bare}"
    );

    let minted = answer_owner_loop_ask(
        &store,
        &project,
        "owner-loop-ct_minted-r5",
        "fold and mint as-is. Add a double-booking guard.",
    );
    assert_eq!(minted["ok"], true, "{minted}");
    assert!(
                minted["ownerLoopOutcome"]
                    .as_str()
                    .unwrap_or_default()
                    .contains("The answer is recorded; its text is not applied, because minting runs no further merge. To make it bind, park the campaign and refire with it as a ruling"),
                "{minted}"
            );
    let stored = AskStore::get(store.as_ref(), "owner-loop-ct_minted-r5")
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.answer.as_deref(),
        Some("fold and mint as-is. Add a double-booking guard."),
        "a mint answer with text is stored whole"
    );

    let parked = answer_owner_loop_ask(
                &store,
                &project,
                "owner-loop-ct_parked-r5",
                "park for chair rulings\n\nChair rulings (binding):\n\nR1. Parity.\n\nR2. Fingerprints.\n\nR3. Release gating.\n\nR4. Exclude Intel.",
            );
    assert_eq!(parked["ok"], true, "{parked}");
    let note = parked["ownerLoopOutcome"].as_str().unwrap();
    assert!(
        note.contains("Chair rulings recorded from this answer: 4."),
        "{parked}"
    );
    assert!(note.contains("Resumption is owner-fired"), "{parked}");

    let plain = answer_owner_loop_ask(&store, &project, "ask-plain", "yes, and more words");
    assert_eq!(plain["ok"], true, "{plain}");
    assert!(
        plain.get("ownerLoopOutcome").is_none(),
        "only owner-loop asks carry an outcome: {plain}"
    );
}

#[test]
fn persist_answer_enforces_audience_and_keeps_authorized_replays_idempotent() {
    let store = fresh_store("ask-answer-audience.db");
    let project_a = temp_path("ask-answer-project-a");
    let project_b = temp_path("ask-answer-project-b");
    std::fs::create_dir_all(&project_a).unwrap();
    std::fs::create_dir_all(&project_b).unwrap();

    record_answer_fixture(&store, &project_a, "ask-fed", "user", "ses-agent", None);
    assert_eq!(
        answer_ask(&store, &project_a, "ask-fed", "phone-session", true).unwrap()["ok"],
        true
    );
    assert_eq!(
        answer_ask(&store, &project_a, "ask-fed", "phone-session", true).unwrap()
            ["alreadyAnswered"],
        true,
        "an operator replay remains idempotent",
    );

    record_answer_fixture(
        &store,
        &project_a,
        "ask-parent",
        "parent_session",
        "ses-child",
        Some("ses-parent"),
    );
    assert_eq!(
        answer_ask(&store, &project_a, "ask-parent", "ses-parent", false,).unwrap()["ok"],
        true
    );

    store
        .seed_board_boot_agent_for_tests(
            "test-primary",
            "ses-primary",
            prefrontal_core_store::agent_registry::AgentRole::Head,
        )
        .unwrap();
    record_answer_fixture(
        &store,
        &project_a,
        "ask-primary",
        "user",
        "ses-other-agent",
        None,
    );
    assert_eq!(
        answer_ask(&store, &project_a, "ask-primary", "ses-primary", false)
            .unwrap_err()
            .code,
        "ask_answer_authority_required"
    );

    record_answer_fixture(
        &store,
        &project_a,
        "ask-foreign",
        "user",
        "ses-project-a-agent",
        None,
    );
    // The operator's authenticated device answers user asks GLOBALLY:
    // the per-project fence on that surface blocked every phone answer
    // filed from a different project than the route.
    assert_eq!(
        answer_ask(
            &store,
            &project_b,
            "ask-foreign",
            "ses-operator-device",
            true,
        )
        .unwrap()["ok"],
        true
    );

    record_answer_fixture(
        &store,
        &project_a,
        "ask-foreign-agent",
        "user",
        "ses-project-a-agent",
        None,
    );
    let denied = answer_ask(
        &store,
        &project_b,
        "ask-foreign-agent",
        "ses-project-b-agent",
        false,
    )
    .unwrap_err();
    assert_eq!(denied.code, "ask_answer_authority_required");
    assert!(AskStore::get(store.as_ref(), "ask-foreign-agent")
        .unwrap()
        .unwrap()
        .answer
        .is_none());
}

#[test]
fn persist_result_refuses_an_unstamped_ok_and_names_the_ask() {
    let store = fresh_store("ask-answer-readback-guard.db");
    let request = AskStore::record(store.as_ref(), &user_input()).unwrap();
    let request_id = request.request_id.clone();

    let result = persist_result_to_json(
        &store,
        PersistAnswerResult::Ok {
            request,
            already_answered: false,
        },
    )
    .unwrap();

    assert_eq!(result["ok"], false);
    assert_eq!(result["code"], "answer_not_persisted");
    assert_eq!(result["request"]["requestID"], request_id);
}

#[test]
fn ask_pointer_refuses_foreign_project_by_id_and_failing_check() {
    let store = fresh_store("foreign-artifact-pointer.db");
    let artifact = store
        .create_artifact(&prefrontal_core_store::CreateArtifact {
            owner_agent_id: "agent-a".to_string(),
            project_id: Some("project-a".to_string()),
            title: "foreign.txt".to_string(),
            mime: "text/plain".to_string(),
            kind: prefrontal_core_store::ArtifactKind::File,
            sealed: true,
            digest: Some("c".repeat(64)),
            byte_count: Some(7),
            url: None,
            staged_from: None,
            source_path: None,
            declared_size: None,
            created_at: 1_000,
            sealed_at: Some(1_000),
        })
        .unwrap();
    let caller = prefrontal_core_module::artifacts_v2::ArtifactCaller {
        agent_id: "agent-b".to_string(),
        project_id: Some("project-b".to_string()),
    };
    let error = resolve_artifact_ids(
        &store,
        &caller,
        vec![artifact.artifact_id.clone()],
        Vec::new(),
    )
    .unwrap_err();
    assert_eq!(error.code, "artifact_foreign_project");
    assert!(error.message.contains(&artifact.artifact_id));
    assert!(error.message.contains("project check"));
    assert!(error.message.contains("project-a"));
    assert!(error.message.contains("project-b"));
}

#[test]
fn parent_delivery_wire_preserves_decisions_and_claim_identity() {
    let store = fresh_store("parent-delivery-wire.db");
    seed_worker_task(&store, "bg_wire", "ses_child", "ses_parent");
    dispatch(
        "record",
        json!({
            "requestID": "ask_wire", "recipientKind": "parent_session",
            "askerSessionID": "ses_child", "taskID": "bg_wire", "question": "Which?",
            "context": "Preserve work", "whyItMatters": "Avoid loss", "defaultDecision": "B",
            "options": [{ "label": "B" }]
        }),
        &store,
        None,
    )
    .unwrap();
    store.persist_answer("ask_wire", "B", 100).unwrap();
    let ask = dispatch("get", json!({"requestID":"ask_wire"}), &store, None).unwrap();
    assert_eq!(ask["context"], "Preserve work");
    assert_eq!(ask["whyItMatters"], "Avoid loss");
    assert_eq!(ask["defaultDecision"], "B");
    assert_eq!(ask["options"], json!([{ "label": "B" }]));
    for (claim, expected) in [("local", true), ("local", true), ("revival", false)] {
        assert_eq!(
            dispatch(
                "mark_consumed",
                json!({"requestID": "ask_wire", "claimID": claim}),
                &store,
                None
            )
            .unwrap(),
            json!(expected)
        );
    }
}

#[test]
fn conflicting_answer_names_the_earlier_answer_and_delivery_state() {
    let store = fresh_store("answer-conflict-receipt.db");
    seed_worker_task(&store, "bg_conflict", "ses_child", "ses_parent");
    dispatch("record", json!({"requestID":"ask_conflict", "recipientKind":"parent_session", "askerSessionID":"ses_child", "taskID":"bg_conflict", "question":"Which?"}), &store, None).unwrap();
    store
        .persist_answer("ask_conflict", "Preserve the stack", 100)
        .unwrap();
    let request = store.get("ask_conflict").unwrap().unwrap();
    let result = persist_result_to_json(&store, PersistAnswerResult::Conflict(request)).unwrap();
    assert_eq!(result["code"], "conflict");
    let text = result["error"].as_str().unwrap();
    assert!(
        text.contains("ask_conflict")
            && text.contains("Preserve the stack")
            && text.contains("delivery pending"),
        "{text}"
    );
    store.mark_answer_delivered("ask_conflict", 101).unwrap();
    let request = store.get("ask_conflict").unwrap().unwrap();
    let result = persist_result_to_json(&store, PersistAnswerResult::Conflict(request)).unwrap();
    assert!(
        result["error"].as_str().unwrap().contains("; delivered"),
        "{result}"
    );
}

#[test]
fn delivery_wire_releases_only_the_claimant_and_hides_delivered_rows() {
    let store = fresh_store("claim-release.db");
    seed_worker_task(&store, "task", "child", "parent");
    dispatch("record", json!({"requestID":"ask_release", "recipientKind":"parent_session", "askerSessionID":"child", "taskID":"task", "question":"Proceed?"}), &store, None).unwrap();
    store.persist_answer("ask_release", "yes", 1).unwrap();
    assert_eq!(
        dispatch(
            "mark_consumed",
            json!({"requestID":"ask_release", "claimID":"local"}),
            &store,
            None
        )
        .unwrap(),
        json!(true)
    );
    dispatch(
        "release_claim",
        json!({"requestID":"ask_release", "claimID":"peer"}),
        &store,
        None,
    )
    .unwrap();
    assert!(store
        .get("ask_release")
        .unwrap()
        .unwrap()
        .consumed_at
        .is_some());
    dispatch(
        "release_claim",
        json!({"requestID":"ask_release", "claimID":"local"}),
        &store,
        None,
    )
    .unwrap();
    assert!(store
        .get("ask_release")
        .unwrap()
        .unwrap()
        .consumed_at
        .is_none());
    dispatch(
        "mark_consumed",
        json!({"requestID":"ask_release", "claimID":"next"}),
        &store,
        None,
    )
    .unwrap();
    assert_eq!(
        dispatch(
            "mark_answer_delivered",
            json!({"requestID":"ask_release", "claimID":"local"}),
            &store,
            None
        )
        .unwrap(),
        json!(false)
    );
    assert_eq!(
        dispatch(
            "mark_answer_delivered",
            json!({"requestID":"ask_release", "claimID":"next"}),
            &store,
            None
        )
        .unwrap(),
        json!(true)
    );
}

#[test]
fn claimed_provider_consent_delivery_is_single_winner_and_suppresses_head_redelivery() {
    let store = fresh_store("claimed-provider-consent-delivery.db");
    let home = temp_path("claimed-provider-consent-home");
    std::fs::create_dir_all(&home).unwrap();
    let _home = ScopedEnvVar::set("HOME", &home);
    dispatch(
        "record",
        json!({
            "requestID": "ask-provider-consent-claim",
            "purpose": "provider_consent",
            "recipientKind": "user",
            "askerSessionID": "ses_provider_consent",
            "ownerInstanceID": "plugin-instance",
            "question": "Allow desktop control?",
            "materialDamage": true,
            "defaultDecision": "deny",
            "options": ["allow", "deny"],
        }),
        &store,
        None,
    )
    .unwrap();
    let request = AskStore::get(store.as_ref(), "ask-provider-consent-claim")
        .unwrap()
        .unwrap();
    assert_eq!(request.purpose, AskPurpose::ProviderConsent);
    store
        .persist_answer(&request.request_id, "allow", 300)
        .unwrap();

    let stored = AskStore::get(store.as_ref(), &request.request_id)
        .unwrap()
        .unwrap();
    assert_eq!(stored.recipient_kind, AskRecipientKind::User);
    assert_eq!(stored.answer.as_deref(), Some("allow"));
    assert!(stored.answered_at.is_some());
    assert_eq!(
        dispatch(
            "mark_consumed",
            json!({"requestID": request.request_id.clone(), "claimID": "carrier-a", "at": 400}),
            &store,
            None,
        )
        .unwrap(),
        json!(true)
    );
    assert_eq!(
        dispatch(
            "mark_consumed",
            json!({"requestID": request.request_id.clone(), "claimID": "carrier-b", "at": 400}),
            &store,
            None,
        )
        .unwrap(),
        json!(false)
    );
    assert!(AskStore::list_answered_unconsumed(store.as_ref(), None)
        .unwrap()
        .is_empty());
    assert_eq!(
        dispatch(
            "mark_answer_delivered",
            json!({"requestID": request.request_id.clone(), "claimID": "carrier-a", "at": 500}),
            &store,
            None,
        )
        .unwrap(),
        json!(true)
    );
    assert!(AskStore::list_answered_unconsumed(store.as_ref(), None)
        .unwrap()
        .is_empty());
}

#[test]
fn frozen_provider_consent_record_refuses_without_a_row_and_general_record_succeeds() {
    let store = fresh_store("frozen-provider-consent-record.db");
    store
        .save_module_config("elicitation.frozen", "true", 100)
        .unwrap();
    let mut params = json!({"requestID":"refused","purpose":"provider_consent","recipientKind":"user","askerSessionID":"ses_provider","question":"Allow?","options":["allow","deny"],"defaultDecision":"deny","materialDamage":true});
    assert_eq!(
        dispatch("record", params.clone(), &store, None)
            .unwrap_err()
            .code,
        "elicitation_frozen"
    );
    assert!(AskStore::get(store.as_ref(), "refused").unwrap().is_none());
    params["purpose"] = json!("general");
    params["requestID"] = json!("ordinary");
    params["whyItMatters"] = json!("Account access");
    params["scope"] = json!("This account");
    params["reversibility"] = json!(0.5);
    dispatch("record", params, &store, None).unwrap();
    assert!(AskStore::get(store.as_ref(), "ordinary").unwrap().is_some());
}

fn apply_project_autonomy(dir: &Path, level: f64) {
    prefrontal_core_module::core_config::applied::fixtures::publish_process_project(
        dir,
        json!({"autonomy": {"level": level}}),
    );
}

fn record_user_ask(
    store: &SharedStore,
    route_project_root: &Path,
    caller_directory: Option<&Path>,
) -> Value {
    let mut params = json!({
        "recipientKind": "user",
        "askerSessionID": "ses_user",
        "question": "Choose?",
        "reversibility": 1.0,
        "options": ["Proceed", "Hold"], "defaultDecision": "Proceed",
        "whyItMatters": "Availability", "scope": "production",
    });
    if let Some(dir) = caller_directory {
        params["callerDirectory"] = Value::String(dir.to_string_lossy().to_string());
    }
    dispatch("record", params, store, Some(route_project_root)).unwrap()
}

#[test]
fn unregistered_caller_directory_falls_back_to_route_project_root_for_ask_record() {
    let store = fresh_store("ask-caller-override.db");
    let scratch = prefrontal_test_support::ScratchDir::new("ask-caller-override");
    let route_root = scratch.path().join("route");
    let caller_root = scratch.path().join("caller");
    std::fs::create_dir(&route_root).unwrap();
    std::fs::create_dir(&caller_root).unwrap();
    apply_project_autonomy(&route_root, 0.0);
    apply_project_autonomy(&caller_root, 0.9);

    let recorded = record_user_ask(&store, route_root.as_path(), Some(caller_root.as_path()));

    assert_eq!(
        recorded["request"]["silencePolicy"]["mode"].as_str(),
        Some("block")
    );
}

#[test]
fn missing_caller_directory_param_falls_back_to_route_project_root_for_ask_record() {
    let store = fresh_store("ask-route-fallback.db");
    let scratch = prefrontal_test_support::ScratchDir::new("ask-route-fallback");
    apply_project_autonomy(scratch.path(), 0.9);

    let recorded = record_user_ask(&store, scratch.path(), None);

    assert_eq!(
        recorded["request"]["silencePolicy"]["mode"].as_str(),
        Some("fyi")
    );
}

/// The artifact root is a process-global environment variable; tests
/// that scope it run one at a time.
static ARTIFACT_ROOT_ENV: Mutex<()> = Mutex::new(());

/// Reads on this arm are authorized from the ask. The operator's device is never an agent,
/// so the artifact caller gate would refuse the one reader an operator-addressed ask exists
/// for.
#[test]
fn operator_device_reads_the_evidence_of_an_ask_addressed_to_the_operator() {
    let _serialized = ARTIFACT_ROOT_ENV
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let store = fresh_store("operator-evidence.db");
    let artifact_root = temp_path("operator-evidence-artifacts");
    let _root = ScopedEnvVar::set("PREFRONTAL_ARTIFACT_STORE_DIR", &artifact_root);
    let owner = prefrontal_core_module::artifacts_v2::ArtifactCaller {
        agent_id: "ag_asker".to_string(),
        project_id: None,
    };
    let created = prefrontal_core_module::artifacts_v2::dispatch(
        prefrontal_core_module::artifacts_v2::OP_CREATE,
        json!({
            "kind": "file",
            "title": "audit-0.8.0.md",
            "mime": "text/markdown",
            "bytes_b64": base64::engine::general_purpose::STANDARD.encode(b"# audit"),
        }),
        store.as_ref(),
        &owner,
    )
    .unwrap();
    let artifact_id = created["artifact_id"].as_str().unwrap().to_string();
    let mut input = user_input();
    input.asker_session_id = "ses_asker".into();
    let request = store
        .record_with_attachments_and_artifacts(
            &input,
            &[],
            &[artifact_id.clone()],
            ASK_ATTACHMENTS_MAX_BYTES,
        )
        .unwrap();
    let read = |operator: bool| {
        dispatch_with_artifact_route(
            "attachment_content",
            json!({
                "requestID": request.request_id,
                "artifactID": artifact_id,
                "callerOperatorAuthenticated": operator,
            }),
            &store,
            None,
            Some(ArtifactRoute {
                source_path: None,
                principal: Some("ckios-device"),
                project_id: None,
            }),
        )
    };
    // The attested operator principal reads the ask's evidence.
    let content = read(true).unwrap();
    assert_eq!(content["title"], json!("audit-0.8.0.md"));
    assert_eq!(content["artifactId"], json!(artifact_id));
    // Without the attestation the artifact caller gate stands: the
    // device session resolves to no live agent.
    let refused = read(false).unwrap_err();
    assert_eq!(refused.code, "artifact_identity_required");
}

/// The operator attestation opens only asks addressed to the operator;
/// a worker's ask to its parent keeps the artifact caller gate.
#[test]
fn operator_attestation_does_not_open_a_parent_session_ask() {
    let _serialized = ARTIFACT_ROOT_ENV
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let store = fresh_store("operator-parent-ask.db");
    let artifact_root = temp_path("operator-parent-ask-artifacts");
    let _root = ScopedEnvVar::set("PREFRONTAL_ARTIFACT_STORE_DIR", &artifact_root);
    let owner = prefrontal_core_module::artifacts_v2::ArtifactCaller {
        agent_id: "ag_worker".to_string(),
        project_id: None,
    };
    let created = prefrontal_core_module::artifacts_v2::dispatch(
        prefrontal_core_module::artifacts_v2::OP_CREATE,
        json!({
            "kind": "file",
            "title": "notes.md",
            "mime": "text/markdown",
            "bytes_b64": base64::engine::general_purpose::STANDARD.encode(b"notes"),
        }),
        store.as_ref(),
        &owner,
    )
    .unwrap();
    let artifact_id = created["artifact_id"].as_str().unwrap().to_string();
    let mut input = user_input();
    input.recipient_kind = AskRecipientKind::ParentSession;
    input.asker_session_id = "ses_worker".into();
    input.parent_session_id = Some("ses_parent".into());
    let request = store
        .record_with_attachments_and_artifacts(
            &input,
            &[],
            &[artifact_id.clone()],
            ASK_ATTACHMENTS_MAX_BYTES,
        )
        .unwrap();
    let refused = dispatch_with_artifact_route(
        "attachment_content",
        json!({
            "requestID": request.request_id,
            "artifactID": artifact_id,
            "callerOperatorAuthenticated": true,
        }),
        &store,
        None,
        Some(ArtifactRoute {
            source_path: None,
            principal: Some("ckios-device"),
            project_id: None,
        }),
    )
    .unwrap_err();
    assert_eq!(refused.code, "artifact_identity_required");
}
