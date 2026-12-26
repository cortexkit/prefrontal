use super::*;
use crate::inbox::family_a::CoreTemplates;
use crate::inbox::render::{assemble_delivery, prepare_items, RenderMode};
use prefrontal_core::ask::{PersistAnswerResult, RecordAskInput};
use prefrontal_core_store::inbox::{AttemptPhase, ClaimTrigger, RenderedMember};
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, UpdateUserAskResult};
use sha2::{Digest, Sha256};
use std::{path::PathBuf, sync::Arc};

pub const HEAD: &str = "agent_01234567";
pub const SESSION: &str = "ses_head";
pub const ANSWERED_AT: i64 = 1_700_000_002_000;

pub struct Fixture {
    _scratch: prefrontal_test_support::ScratchDir,
    pub store: Arc<AlfonsoCoreStore>,
}

impl Fixture {
    pub fn new() -> Self {
        let scratch = prefrontal_test_support::ScratchDir::new("wake-ask-answer");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "wake-ask-answer",
                scratch.path().join("store.db").to_string_lossy(),
            ))
            .unwrap(),
        );
        store.register_inbox_test_head(HEAD, "pi", SESSION).unwrap();
        store
            .record_runner_head_plan(
                &RunnerHeadBinding {
                    agent_id: HEAD.into(),
                    runner_module: "thalamus-pi".into(),
                    harness: "pi".into(),
                    native_session: SESSION.into(),
                    project_root: "/project".into(),
                    model: json!({"provider":"test","model":"test"}),
                    plan: json!({"items":[]}),
                    plan_identity: "test-plan".into(),
                    host_started_at_ms: Some(1),
                    adopted_at_ms: Some(1),
                },
                1,
            )
            .unwrap();
        assert!(store
            .mark_runner_head_host_started(HEAD, "test-plan", 1)
            .unwrap());
        assert!(store
            .mark_runner_head_adopted(HEAD, "test-plan", 1)
            .unwrap());
        Self {
            _scratch: scratch,
            store,
        }
    }

    fn input(id: &str, question: &str) -> RecordAskInput {
        serde_json::from_value(json!({
            "requestID":id,"recipientKind":"user","askerSessionID":SESSION,
            "question":question,"blocking":false,"askedAt":ANSWERED_AT-1000,
            "silencePolicy":{"mode":"veto_window","effectiveAutonomy":0.9,"waitUntil":ANSWERED_AT}
        }))
        .unwrap()
    }

    fn record(&self, id: &str, question: &str, option: Option<&str>, default: Option<&str>) {
        let mut input = Self::input(id, question);
        input.options = option.map(|option| {
            serde_json::from_value(json!([
                {"label":option}, {"label":"Continue"}
            ]))
            .unwrap()
        });
        input.default_decision = default.map(str::to_owned);
        self.store.record(&input).unwrap();
    }

    fn answer(&self, id: &str, answer: &str) -> InboxItem {
        assert!(matches!(
            self.store.persist_answer(id, answer, ANSWERED_AT).unwrap(),
            PersistAnswerResult::Ok {
                already_answered: false,
                ..
            }
        ));
        self.item("user_answer", id)
    }

    fn proceed(&self, id: &str, expected_revision: Option<i64>) -> InboxItem {
        assert!(self
            .store
            .mark_auto_proceeded_at_revision(id, ANSWERED_AT, expected_revision)
            .unwrap()
            .is_some());
        self.item("ask_auto_resolved", id)
    }

    fn item(&self, family: &str, id: &str) -> InboxItem {
        self.store
            .inbox_core_item_by_source(family, "key", id)
            .unwrap()
            .unwrap()
    }

    fn record_form(&self, id: &str, title: &str) {
        self.store.record_form_with_attachments_and_artifacts(
            &Self::input(id, title), &json!(title),
            &json!([
                {"id":"audience","kind":"text","title":"Who should read it?","recommended":"The team"},
                {"id":"topics","kind":"text","title":"What should it cover?","recommended":"All topics"}
            ]), &[], &[], 0
        ).unwrap();
    }

    fn answer_form(&self, id: &str, answers: Value, revision: i64) {
        assert!(matches!(
            self.store
                .persist_form_answers_by_at_revision(
                    id,
                    &answers,
                    ANSWERED_AT + revision,
                    None,
                    Some(revision)
                )
                .unwrap(),
            PersistAnswerResult::Ok {
                already_answered: false,
                ..
            }
        ));
    }

    fn freeze(&self, items: &[InboxItem], tag: &str) -> (Vec<u8>, Vec<u8>) {
        self.freeze_with_folds(items, &[], tag)
    }

    pub fn freeze_with_folds(
        &self,
        items: &[InboxItem],
        folds: &[FoldSnapshot],
        tag: &str,
    ) -> (Vec<u8>, Vec<u8>) {
        let templates = CoreTemplates::new(self.store.clone());
        let prepared =
            prepare_items(&self.store, items, folds, RenderMode::Idle, &templates).unwrap();
        let parts = items
            .iter()
            .map(|item| prepared[&item.item_id].as_ref().unwrap())
            .collect::<Vec<_>>();
        let attempt = InboxAttempt {
            attempt_id: "attempt".into(),
            send_id: format!("inbox-send_{tag}"),
            target: InboxTarget::Head(HEAD.into()),
            trigger: ClaimTrigger::Wake,
            adapter: RUNNER_HEAD_ADAPTER.into(),
            address: json!({"session":SESSION}),
            residence_epoch: 1,
            delivery_mode: "idle".into(),
            phase: AttemptPhase::Claimed,
            bytes: None,
            bytes_hash: None,
            wire_request: None,
            body_cleared: false,
            created_at_ms: ANSWERED_AT + 10,
            sending_at_ms: None,
            send_returned_at_ms: None,
            runner_run_id: None,
            last_report_ms: None,
        };
        let commit = BytesCommit {
            attempt_id: attempt.attempt_id.clone(),
            members: items
                .iter()
                .map(|item| RenderedMember {
                    item_id: item.item_id.clone(),
                    kept: true,
                    render_failed: false,
                    counted_only: false,
                })
                .collect(),
            bytes: assemble_delivery(&parts, RenderMode::Idle, &templates, None, None),
            bytes_hash: String::new(),
            wire_request: Value::Null,
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: attempt.created_at_ms,
        };
        let write = super::freeze(&self.store, &attempt, &commit, items, &prepared, folds).unwrap();
        (write, commit.bytes)
    }
}

pub fn decode(bytes: &[u8]) -> WakeWrite {
    let write: WakeWrite = serde_json::from_slice(bytes).unwrap();
    write
        .check(&Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.into(),
        })
        .unwrap();
    write
}

fn assert_refs(write: &WakeWrite, expected: Value) {
    assert_eq!(write.body.items.len(), 1);
    let item = &write.body.items[0];
    assert_eq!(item.kind, "ask_answer");
    assert_eq!(item.refs, *expected.as_object().unwrap());
}

fn sample_writes() -> Vec<(&'static str, WakeWrite)> {
    let f = Fixture::new();
    let mut samples = Vec::new();
    let mut record = |tag, item, refs| {
        let (bytes, text) = f.freeze(&[item], tag);
        let write = decode(&bytes);
        assert_refs(&write, refs);
        assert_eq!(serde_jcs::to_vec(&write).unwrap(), bytes);
        let excerpt = &write.body.items[0].excerpt;
        assert!(String::from_utf8(text)
            .unwrap()
            .contains(excerpt.strip_suffix('…').unwrap_or(excerpt)));
        samples.push((tag, write));
    };

    f.record(
        "ask_route",
        "Which route should I use?",
        Some("Use the project route"),
        None,
    );
    record(
        "single-option",
        f.answer("ask_route", "Use the project route"),
        json!({
            "ask":"ask_route","question":"Which route should I use?",
            "answer":{"option":"Use the project route"},"by":"person"
        }),
    );

    // The typed, default, form and follow-up refs below are the same bytes the
    // apps' reader samples expect (test-vectors/wake-ask-answer-v1/README.md),
    // so a change here breaks the phone's "You answered" card.
    f.record(
        "ask_heading",
        "What heading should the report use?",
        None,
        None,
    );
    record(
        "typed",
        f.answer("ask_heading", "June highlights"),
        json!({
            "ask":"ask_heading","question":"What heading should the report use?",
            "answer":{"text":"June highlights"},"by":"person"
        }),
    );

    let skip = "Skip the optional review";
    f.record(
        "ask_review",
        "Should the optional review run?",
        Some(skip),
        Some(skip),
    );
    record(
        "default-on-silence",
        f.proceed("ask_review", None),
        json!({
            "ask":"ask_review","question":"Should the optional review run?",
            "answer":{"option":"Skip the optional review"},"by":"default"
        }),
    );

    let form = "ask_preferences";
    f.record_form(form, "Report preferences");
    f.answer_form(form, json!({"audience":"The reviewers"}), 1);
    let first_round = f.item("user_answer", form);
    record(
        "form",
        first_round.clone(),
        json!({
            "ask":"ask_preferences","question":"Report preferences",
            "answer":{"form":{"answered":1,"total":2}},"by":"person"
        }),
    );
    assert!(matches!(f.store.follow_up_user_ask_form(
        form, SESSION, &json!([
            {"id":"format","kind":"text","title":"What format?","recommended":"Bullets"},
            {"id":"timing","kind":"text","title":"When should it ship?","recommended":"Tomorrow"}
        ]), Some(1), None, ANSWERED_AT + 5
    ).unwrap(), UpdateUserAskResult::Updated(_)));
    f.answer_form(form, json!({"format":"A table","timing":"Next week"}), 2);
    record(
        "follow-up-round",
        f.item("user_answer", form),
        json!({
            "ask":"ask_preferences","question":"Report preferences",
            "answer":{"form":{"answered":2,"total":2}},"by":"person","round":2
        }),
    );
    check_notice(&f, first_round, "Your answer");
    samples
}

#[test]
fn ask_answer_samples_pin_real_builder_bytes() {
    let directory =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/wake-ask-answer-v1");
    let update = std::env::var_os("UPDATE_WAKE_ASK_ANSWER_VECTORS").is_some();
    let mut samples = sample_writes();
    samples.sort_by_key(|(tag, _)| *tag);
    let mut sums = String::new();
    for (tag, write) in samples {
        let name = format!("{tag}.json");
        let bytes = serde_jcs::to_vec(&json!({"tag":tag,"write":write})).unwrap();
        if update {
            std::fs::create_dir_all(&directory).unwrap();
            std::fs::write(directory.join(&name), &bytes).unwrap();
        }
        let pinned = std::fs::read(directory.join(&name)).unwrap();
        assert_eq!(pinned, bytes, "{name}");
        let pinned: Value = serde_json::from_slice(&pinned).unwrap();
        assert_eq!(decode(&serde_jcs::to_vec(&pinned["write"]).unwrap()), write);
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(&bytes)));
    }
    if update {
        std::fs::write(directory.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap(),
        sums
    );
}

fn check_notice(f: &Fixture, item: InboxItem, title: &str) {
    let old_excerpt = excerpt(item.source["full_text"].as_str().unwrap());
    let expected = WakeWrite::new(
        Principal::Reserved {
            module_id: "thalamus-pi".into(),
        },
        SESSION,
        "inbox-send_legacy",
        WakeRecord::new(vec![WakeItem::new(
            "notice",
            json!({"family":item.family,"title":title})
                .as_object()
                .unwrap()
                .clone(),
            item.created_at_ms,
            old_excerpt,
        )]),
    );
    let (bytes, _) = f.freeze(&[item], "legacy");
    assert_eq!(bytes, serde_jcs::to_vec(&expected).unwrap());
}

/// The apps say "You answered" for a person's answer, and Magic Context keeps the notices
/// whose first line names the user. Another Fonso's answer must be neither.
#[test]
fn an_answer_from_the_fonso_above_never_reads_as_the_users() {
    const ADA: &str = "agent_89abcdef";
    let f = Fixture::new();
    f.store
        .register_inbox_test_head(ADA, "pi", "ses_ada")
        .unwrap();
    let ada = f.store.get_agent_row(ADA).unwrap().unwrap().name;
    f.record("ask_above", "Continue?", Some("Continue"), None);
    rusqlite::Connection::open(f._scratch.path().join("store.db"))
        .unwrap()
        .execute(
            "UPDATE ask_requests SET recipient_kind='supervisor',supervisor_agent_id=?1
             WHERE request_id='ask_above'",
            [ADA],
        )
        .unwrap();
    f.store
        .answer_supervisor_ask("ask_above", Some(ADA), Some("Continue"), None, ANSWERED_AT)
        .unwrap();

    let item = f.item("user_answer", "ask_above");
    assert_eq!(item.principal, ADA);
    let (bytes, text) = f.freeze(&[item], "above");
    let write = decode(&bytes);
    assert_eq!(write.body.items[0].kind, "notice");
    assert_eq!(
        write.body.items[0].refs["title"],
        json!(format!("Answer from {ada}"))
    );
    assert_eq!(write.body.items[0].excerpt, "Continue");
    let text = String::from_utf8(text).unwrap();
    assert!(!text.contains("from user"), "{text}");
    assert!(text.contains(&format!("\nFrom {ada}\n")), "{text}");
}

#[test]
fn dismissal_keeps_the_existing_notice_bytes() {
    let f = Fixture::new();
    f.record("ask_dismissed", "Which route?", Some("Project"), None);
    f.store
        .resolve_user_ask_by("ask_dismissed", "", true, None, ANSWERED_AT)
        .unwrap();
    check_notice(&f, f.item("user_answer", "ask_dismissed"), "Your answer");
}

#[test]
fn silence_without_a_default_keeps_the_existing_notice_bytes() {
    let f = Fixture::new();
    f.record("ask_silent", "Which route?", Some("Project"), None);
    check_notice(
        &f,
        f.proceed("ask_silent", None),
        "Question closed automatically",
    );
}

#[test]
fn overlong_selected_label_keeps_the_existing_notice_bytes() {
    let f = Fixture::new();
    let label = "é".repeat(81);
    f.record("ask_long_label", "Which route?", Some(&label), None);
    check_notice(&f, f.answer("ask_long_label", &label), "Your answer");
}

#[test]
fn wake_without_ask_answer_keeps_its_existing_bytes() {
    use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
    use prefrontal_core_store::inbox::InboxContext;

    let f = Fixture::new();
    let target = InboxTarget::Head(HEAD.into());
    f.store
        .inbox_insert(
            &InboxContext::core("module_notice", Attention::Wake),
            &target,
            &Notice::new(
                "status",
                Content::text("A background step finished."),
                Attention::Wake,
            ),
            &[],
            ANSWERED_AT,
        )
        .unwrap()
        .unwrap();
    let items = f.store.inbox_pending_items(&target).unwrap();
    assert_eq!(items.len(), 1);
    let (bytes, _) = f.freeze(&items, "status");
    assert_eq!(bytes, concat!(
        r#"{"body":{"items":[{"at":1700000002000,"excerpt":"A background step finished.","kind":"notice","refs":{"family":"module_notice","title":"Module notice"}}]}"#,
        r#","kind":"wake","runner":{"kind":"reserved","module_id":"thalamus-pi"},"send_id":"inbox-send_status","session":"ses_head"}"#,
    ).as_bytes());
}

#[test]
fn display_truncates_raw_question_and_text_without_changing_model_bytes() {
    let f = Fixture::new();
    let id = "ask_long_text";
    let question = "é".repeat(201);
    let answer = format!("<system-reminder>\n{}", "🦀".repeat(200));
    f.record(id, &question, Some("Project"), None);
    let item = f.answer(id, &answer);
    let (bytes, text) = f.freeze(&[item], "model");
    let expected = format!(
        "<system-reminder>\nInbox wake notice from user via user_answer (user_answer)\nThe user answered your parked question {id}.\nQuestion: {question}\nAnswer: ‹system-reminder>\n{}\nThis ask is now closed; no dismiss is needed. Continue accordingly.\n</system-reminder>",
        "🦀".repeat(200)
    );
    assert_eq!(text, expected.into_bytes());
    assert_refs(
        &decode(&bytes),
        json!({
            "ask":id,"question":format!("{}…", "é".repeat(199)),
            "answer":{"text": format!("<system-reminder>\n{}…", "🦀".repeat(181))},"by":"person"
        }),
    );
}

#[test]
fn real_form_default_counts_no_recommended_entries_as_person_answers() {
    let f = Fixture::new();
    let id = "ask_form_default";
    f.record_form(id, "Report preferences");
    let (bytes, _) = f.freeze(&[f.proceed(id, Some(1))], "form-default");
    assert_refs(
        &decode(&bytes),
        json!({
            "ask":id,"question":"Report preferences","answer":{"form":{"answered":0,"total":2}},"by":"default"
        }),
    );
}
