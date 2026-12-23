use prefrontal_core::ask::form::{AnswerSource, AskForm, FormQuestion, FormRound};
use prefrontal_core::ask::{
    AskRecipientKind, AskSilencePolicy, AskStore, PersistAnswerResult, RecordAskInput,
    SilencePolicyMode,
};
use prefrontal_core_store::{
    dev_descriptor, AlfonsoCoreStore, AskWriteError, ScratchDir, UpdateUserAskInput,
    UpdateUserAskResult,
};
use rusqlite::{types::Value as SqlValue, Connection};
use serde_json::{json, Value};

fn fresh() -> (ScratchDir, AlfonsoCoreStore) {
    let scratch = ScratchDir::new("ask-forms");
    let descriptor = dev_descriptor(
        "ask-form-test",
        scratch.join("ask.db").to_string_lossy().to_string(),
    );
    let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    (scratch, store)
}

fn input() -> RecordAskInput {
    RecordAskInput {
        request_id: Some("ask_form".into()),
        recipient_kind: AskRecipientKind::User,
        asker_session_id: "head".into(),
        task_id: None,
        parent_session_id: None,
        owner_instance_id: Some("owner".into()),
        question: "Plan".into(),
        context: Some("Keep context".into()),
        why_it_matters: None,
        reversibility: Some(0.2),
        scope: None,
        material_damage: Some(true),
        refs: None,
        default_decision: None,
        silence_policy: Some(policy(SilencePolicyMode::VetoWindow, Some(2000))),
        options: None,
        answer_kind: None,
        urgency: None,
        blocking: Some(false),
        asked_at: Some(1000),
    }
}

fn policy(mode: SilencePolicyMode, wait_until: Option<i64>) -> AskSilencePolicy {
    AskSilencePolicy {
        mode,
        wait_until,
        effective_autonomy: 0.8,
    }
}

fn text(id: &str) -> Value {
    json!({"id":id,"kind":"text","title":id,"recommended":"default"})
}

fn questions() -> Value {
    json!([
        {"id":"choices","kind":"multi","title":"Pick","options":[{"id":"first","label":"Use first"},{"id":"second","label":"Use second"}],"recommended":["second","first"]},
        {"id":"minutes","kind":"number","title":"Retry","min":0,"max":60,"step":5,"unit":"minutes","recommended":15},
        text("notes")
    ])
}

fn record(store: &AlfonsoCoreStore, questions: &Value) {
    store
        .record_form_with_attachments_and_artifacts(
            &input(),
            &json!("Plan"),
            questions,
            &[],
            &[],
            4096,
        )
        .unwrap();
}

fn form(store: &AlfonsoCoreStore) -> AskForm {
    store.get_ask_form("ask_form").unwrap().unwrap()
}

fn update_input() -> UpdateUserAskInput {
    let original = input();
    UpdateUserAskInput {
        request_id: "ask_form".into(),
        asker_session_id: "head".into(),
        question: "Plan".into(),
        context: original.context,
        why_it_matters: None,
        reversibility: original.reversibility,
        scope: None,
        material_damage: Some(true),
        default_decision: None,
        options: None,
        answer_kind: None,
        urgency: None,
        silence_policy: original.silence_policy,
        attachments: None,
        artifact_ids: None,
        at: 1500,
    }
}

fn answer(store: &AlfonsoCoreStore, answers: Value, revision: i64) -> PersistAnswerResult {
    store
        .persist_form_answers_by_at_revision(
            "ask_form",
            &answers,
            2100,
            Some("person"),
            Some(revision),
        )
        .unwrap()
}

fn follow(store: &AlfonsoCoreStore, question: &str, revision: i64, fyi: bool) {
    assert!(matches!(
        store
            .follow_up_user_ask_form(
                "ask_form",
                "head",
                &json!([text(question)]),
                Some(revision),
                fyi.then(|| policy(SilencePolicyMode::Fyi, None)),
                3000
            )
            .unwrap(),
        UpdateUserAskResult::Updated(_)
    ));
}

fn row(scratch: &ScratchDir) -> Vec<SqlValue> {
    let conn = Connection::open(scratch.join("ask.db")).unwrap();
    let mut statement = conn
        .prepare("SELECT * FROM ask_requests WHERE request_id='ask_form'")
        .unwrap();
    let count = statement.column_count();
    statement
        .query_row([], |row| (0..count).map(|i| row.get(i)).collect())
        .unwrap()
}

fn refusal(error: AskWriteError, code: &str) -> prefrontal_core_store::AskRefusal {
    let refusal = error.refusal().unwrap();
    assert_eq!(refusal.code, code);
    refusal.clone()
}

#[test]
fn form_storage_is_additive_and_projection_has_round_one_revision() {
    let (scratch, store) = fresh();
    record(&store, &json!([text("one")]));
    let ask = store.get("ask_form").unwrap().unwrap();
    let wire = store.ask_wire_projection(&ask).unwrap();
    assert_eq!(wire["answerKind"], "form");
    assert_eq!(wire["title"], "Plan");
    assert_eq!(wire["question"], "Plan");
    assert_eq!(wire["round"], 1);
    assert_eq!(wire["revision"], 1);
    assert_eq!(wire["rounds"][0]["questions"], json!([text("one")]));
    assert!(wire["rounds"][0].get("answers").is_none());
    assert!(wire.get("options").is_none());
    assert!(wire.get("defaultDecision").is_none());
    let mut legacy = input();
    legacy.request_id = Some("ask_single".into());
    let single = store.record(&legacy).unwrap();
    assert!(store.get_ask_form("ask_single").unwrap().is_none());
    assert!(store
        .ask_wire_projection(&single)
        .unwrap()
        .get("rounds")
        .is_none());
    let conn = Connection::open(scratch.join("ask.db")).unwrap();
    let null_columns: bool = conn.query_row("SELECT form_title IS NULL AND form_round IS NULL AND form_rounds_json IS NULL FROM ask_requests WHERE request_id='ask_single'", [], |r| r.get(0)).unwrap();
    assert!(null_columns);
}

#[test]
fn form_update_compares_title_and_questions_and_preserves_noop_revision() {
    let (_scratch, store) = fresh();
    record(&store, &questions());
    let update = update_input();
    assert!(matches!(
        store
            .update_user_ask_form(&update, None, None, Some(1), 4096)
            .unwrap(),
        UpdateUserAskResult::Unchanged(_)
    ));
    assert_eq!(form(&store).revision, 1);
    assert!(matches!(
        store
            .update_user_ask_form(&update, Some(&json!("New plan")), None, Some(1), 4096)
            .unwrap(),
        UpdateUserAskResult::Updated(_)
    ));
    assert_eq!(store.get("ask_form").unwrap().unwrap().question, "New plan");
    let mut replacement = questions();
    replacement[0]["subtitle"] = json!("A new detail");
    store
        .update_user_ask_form(&update, None, Some(&replacement), Some(2), 4096)
        .unwrap();
    assert_eq!(form(&store).revision, 3);
    let wire = store
        .ask_wire_projection(&store.get("ask_form").unwrap().unwrap())
        .unwrap();
    assert_eq!(wire["revisions"][0]["title"], "Plan");
    assert_eq!(wire["revisions"][1]["questions"], questions());
    assert_eq!(wire["title"], "New plan");
    assert_eq!(
        form(&store).rounds[0].questions[0].0["subtitle"],
        "A new detail"
    );
}

#[test]
fn form_invalid_update_and_kind_conversion_change_nothing() {
    let (scratch, store) = fresh();
    record(&store, &questions());
    let before = row(&scratch);
    let mut changed_kind = questions();
    changed_kind[2]["kind"] = json!("long_text");
    let error = store
        .update_user_ask_form(&update_input(), None, Some(&changed_kind), Some(1), 4096)
        .unwrap_err();
    assert!(refusal(error, "invalid_form")
        .form_errors
        .iter()
        .any(|e| e.question_id.as_deref() == Some("notes") && e.reason == "kind_changed"));
    refusal(
        store.update_user_ask(&update_input(), 4096).unwrap_err(),
        "answer_kind_change",
    );
    assert_eq!(row(&scratch), before);
}

#[test]
fn form_answers_canonicalize_values_and_sources_and_validate_retries() {
    let (scratch, store) = fresh();
    record(&store, &questions());
    assert!(matches!(
        answer(
            &store,
            json!({"choices":["second","first"],"minutes":15}),
            1
        ),
        PersistAnswerResult::Ok {
            already_answered: false,
            ..
        }
    ));
    let stored = form(&store);
    let answers = stored.rounds[0].answers.as_ref().unwrap();
    assert_eq!(answers["choices"].value, json!(["first", "second"]));
    assert_eq!(answers["choices"].source, AnswerSource::Person);
    assert_eq!(answers["notes"].source, AnswerSource::Recommended);
    let before = row(&scratch);
    assert!(matches!(
        answer(
            &store,
            json!({"minutes":15.0,"choices":["first","second"]}),
            1
        ),
        PersistAnswerResult::Ok {
            already_answered: true,
            ..
        }
    ));
    assert!(matches!(
        answer(
            &store,
            json!({"minutes":15,"choices":["first","second"],"notes":"default"}),
            1
        ),
        PersistAnswerResult::Conflict(_)
    ));
    let error = store
        .persist_form_answers_by_at_revision(
            "ask_form",
            &json!({"minutes":17}),
            2200,
            None,
            Some(1),
        )
        .unwrap_err();
    let errors = refusal(error, "invalid_answers").answer_errors;
    assert_eq!(errors[0].question_id, "minutes");
    assert_eq!(errors[0].reason, "off_step");
    assert_eq!(row(&scratch), before);
}

#[test]
fn form_own_answers_round_trip_retry_and_prevent_silence_defaults() {
    let (scratch, store) = fresh();
    record(
        &store,
        &json!([
            {"id":"pick","kind":"single","title":"Pick","options":[{"id":"a","label":"A"},{"id":"b","label":"B"}],"recommended":"a"},
            {"id":"tags","kind":"multi","title":"Tags","options":[{"id":"a","label":"A"},{"id":"b","label":"B"}],"recommended":[]}
        ]),
    );
    assert!(matches!(
        answer(
            &store,
            json!({
                "pick":{"own":" custom single "},
                "tags":["b", {"own":" custom multi "}, "a"]
            }),
            1
        ),
        PersistAnswerResult::Ok {
            already_answered: false,
            ..
        }
    ));
    let stored = form(&store);
    let answers = stored.rounds[0].answers.as_ref().unwrap();
    assert_eq!(answers["pick"].value, json!({"own":"custom single"}));
    assert_eq!(
        answers["tags"].value,
        json!(["a", "b", {"own":"custom multi"}])
    );
    assert!(answers.values().all(|a| a.source == AnswerSource::Person));
    let ask = store.get("ask_form").unwrap().unwrap();
    assert_eq!(ask.answered_by.as_deref(), Some("person"));
    let wire = store.ask_wire_projection(&ask).unwrap();
    assert_eq!(wire["rounds"], json!(stored.rounds));
    assert_eq!(wire["answer"], "- Pick [pick]: own answer: \"custom single\" (answered)\n- Tags [tags]: A, B, own answer: \"custom multi\" (answered)");
    assert!(matches!(
        answer(
            &store,
            json!({
                "pick":{"own":"custom single"},
                "tags":[{"own":"custom multi"}, "a", "b"]
            }),
            1
        ),
        PersistAnswerResult::Ok {
            already_answered: true,
            ..
        }
    ));
    let before = row(&scratch);
    assert!(store
        .mark_auto_proceeded_at_revision("ask_form", 4_000, Some(1))
        .unwrap()
        .is_none());
    assert_eq!(row(&scratch), before);
    assert_eq!(form(&store), stored);
    follow(&store, "next", 1, false);
    answer(&store, json!({"next":"done"}), 2);
    assert_eq!(form(&store).rounds[0], stored.rounds[0]);
}

#[test]
fn form_answer_validation_and_failed_storage_are_atomic() {
    let (scratch, store) = fresh();
    record(&store, &questions());
    let before = row(&scratch);
    let error = store
        .persist_form_answers_by_at_revision(
            "ask_form",
            &json!({"notes":"valid","minutes":65,"zzz":true}),
            2000,
            None,
            Some(1),
        )
        .unwrap_err();
    let errors = refusal(error, "invalid_answers").answer_errors;
    assert_eq!(
        errors
            .iter()
            .map(|e| (e.question_id.as_str(), e.reason.as_str()))
            .collect::<Vec<_>>(),
        vec![("minutes", "out_of_range"), ("zzz", "unknown_question")]
    );
    assert_eq!(row(&scratch), before);
    let conn = Connection::open(scratch.join("ask.db")).unwrap();
    conn.execute_batch("CREATE TRIGGER fail_form_answers BEFORE UPDATE OF form_rounds_json ON ask_requests BEGIN SELECT RAISE(ABORT, 'form storage unavailable'); END;").unwrap();
    assert!(store
        .persist_form_answers_by_at_revision("ask_form", &json!({}), 2000, None, Some(1))
        .is_err());
    assert_eq!(row(&scratch), before);
}

#[test]
fn form_answer_shape_revision_and_silence_checks_precede_validation() {
    let (scratch, store) = fresh();
    record(&store, &questions());
    let before = row(&scratch);
    refusal(
        store
            .persist_answer_by_at_revision("ask_form", "text", 2000, None, Some(0))
            .unwrap_err(),
        "wrong_answer_shape",
    );
    refusal(
        store
            .persist_form_answers_by_at_revision("ask_form", &json!([]), 2000, None, None)
            .unwrap_err(),
        "wrong_answer_shape",
    );
    refusal(
        store
            .persist_form_answers_by_at_revision("ask_form", &json!({}), 2000, None, None)
            .unwrap_err(),
        "revision_required",
    );
    assert!(matches!(
        store
            .persist_form_answers_by_at_revision(
                "ask_form",
                &json!({"minutes":false}),
                2000,
                None,
                Some(0)
            )
            .unwrap(),
        PersistAnswerResult::Conflict(_)
    ));
    assert_eq!(row(&scratch), before);
    store
        .mark_auto_proceeded_at_revision("ask_form", 2000, Some(1))
        .unwrap()
        .unwrap();
    let before = row(&scratch);
    assert!(matches!(
        answer(&store, json!({"minutes":false}), 1),
        PersistAnswerResult::Conflict(_)
    ));
    assert_eq!(row(&scratch), before);
}

#[test]
fn form_silence_snapshot_and_rollback_keep_earlier_round_answers() {
    let (_scratch, store) = fresh();
    record(&store, &json!([text("one")]));
    answer(&store, json!({"one":"first round"}), 1);
    follow(&store, "two", 1, false);
    let first_answers = form(&store).rounds[0].answers.clone();
    let snapshot = store
        .mark_auto_proceeded_at_revision("ask_form", 4000, Some(2))
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.revision, 2);
    assert_eq!(snapshot.round, Some(2));
    assert_eq!(
        snapshot.answer.as_deref(),
        Some("- one [one]: first round (answered)\n- two [two]: default (recommended default)")
    );
    assert_eq!(
        store.get("ask_form").unwrap().unwrap().answer,
        snapshot.answer
    );
    assert_eq!(
        form(&store).rounds[1].answers.as_ref().unwrap()["two"].source,
        AnswerSource::Recommended
    );
    assert!(store
        .clear_auto_proceeded_at_revision("ask_form", Some(2))
        .unwrap());
    assert!(form(&store).rounds[1].answers.is_none());
    assert_eq!(form(&store).rounds[0].answers, first_answers);
    assert!(store.get("ask_form").unwrap().unwrap().answer.is_none());
    assert!(matches!(
        answer(&store, json!({"two":"person value"}), 2),
        PersistAnswerResult::Ok {
            already_answered: false,
            ..
        }
    ));
    let before = form(&store);
    let ask = store.get("ask_form").unwrap().unwrap();
    assert!(!store
        .clear_auto_proceeded_at_revision("ask_form", Some(2))
        .unwrap());
    assert_eq!(form(&store), before);
    assert_eq!(store.get("ask_form").unwrap().unwrap(), ask);
}

#[test]
fn form_clear_answer_only_removes_open_round_when_guard_matches() {
    let (scratch, store) = fresh();
    record(&store, &json!([text("one")]));
    answer(&store, json!({"one":"first"}), 1);
    follow(&store, "two", 1, false);
    answer(&store, json!({"two":"second"}), 2);
    let first_answers = form(&store).rounds[0].answers.clone();
    store
        .mark_consumed_by_at_revision("ask_form", 4000, Some("claim"), Some(2))
        .unwrap();
    let before = row(&scratch);
    assert!(!store.clear_answer_at_revision("ask_form", Some(2)).unwrap());
    assert_eq!(row(&scratch), before);
    store
        .release_claim_at_revision("ask_form", "claim", Some(2))
        .unwrap();
    assert!(store.clear_answer_at_revision("ask_form", Some(2)).unwrap());
    assert_eq!(form(&store).rounds[0].answers, first_answers);
    assert!(form(&store).rounds[1].answers.is_none());
    assert_eq!(
        form(&store).rounds[1].questions,
        vec![FormQuestion(text("two"))]
    );
    let ask = store.get("ask_form").unwrap().unwrap();
    assert!(ask.answer.is_none());
    assert!(ask.answered_at.is_none());
    assert!(ask.answered_by.is_none());
}

#[test]
fn form_follow_up_reopens_answered_consumed_and_silence_resolved_states() {
    for state in ["answered", "consumed", "silence"] {
        let (scratch, store) = fresh();
        record(&store, &json!([text("one")]));
        if state == "silence" {
            store
                .mark_auto_proceeded_at_revision("ask_form", 2500, Some(1))
                .unwrap()
                .unwrap();
        } else {
            answer(&store, json!({"one":"prior"}), 1);
        }
        let first = form(&store).rounds[0].clone();
        if state == "consumed" {
            store
                .mark_consumed_by_at_revision("ask_form", 2600, Some("claim"), Some(1))
                .unwrap();
            store
                .mark_answer_delivered_by_at_revision("ask_form", 2700, "claim", Some(1))
                .unwrap();
        }
        let conn = Connection::open(scratch.join("ask.db")).unwrap();
        conn.execute(
            "UPDATE ask_requests SET reminder_count=2, last_reminded_at=2800,
               renudge_attempts=3, last_renudged_at=2900 WHERE request_id='ask_form'",
            [],
        )
        .unwrap();
        follow(&store, "two", 1, false);
        let form = form(&store);
        assert_eq!(form.revision, 2);
        assert_eq!(form.round, 2);
        assert_eq!(form.rounds[0], first);
        let ask = store.get("ask_form").unwrap().unwrap();
        assert_eq!(ask.context, Some("Keep context".into()));
        assert_eq!(ask.material_damage, Some(true));
        assert_eq!(ask.question, "Plan");
        assert!(ask.answer.is_none());
        assert!(ask.answered_at.is_none());
        assert!(ask.auto_proceeded_at.is_none());
        assert!(ask.consumed_at.is_none());
        assert!(ask.answered_by.is_none());
        assert_eq!(ask.silence_policy.unwrap().wait_until, Some(4000));
        let cleared: bool = conn.query_row("SELECT answered_revision IS NULL AND consumed_by IS NULL AND claimed_at IS NULL AND claimed_by IS NULL AND delivered_at IS NULL AND resolution_at IS NULL AND resolution IS NULL AND reminder_count=0 AND last_reminded_at IS NULL AND renudge_attempts=0 AND last_renudged_at IS NULL AND updated_at=3000 FROM ask_requests WHERE request_id='ask_form'", [], |r| r.get(0)).unwrap();
        assert!(cleared, "{state}");
    }
}

#[test]
fn form_lifecycle_transactions_roll_back_when_round_storage_fails() {
    for operation in [
        "clear_answer",
        "clear_auto_proceeded",
        "mark_auto_proceeded",
        "follow_up",
    ] {
        let (scratch, store) = fresh();
        record(&store, &json!([text("one")]));
        match operation {
            "clear_answer" | "follow_up" => {
                answer(&store, json!({}), 1);
            }
            "clear_auto_proceeded" => {
                store
                    .mark_auto_proceeded_at_revision("ask_form", 2000, Some(1))
                    .unwrap()
                    .unwrap();
            }
            _ => {}
        }
        let conn = Connection::open(scratch.join("ask.db")).unwrap();
        conn.execute_batch("CREATE TRIGGER reject_round_write BEFORE UPDATE OF form_rounds_json ON ask_requests BEGIN SELECT RAISE(ABORT, 'round write rejected'); END;").unwrap();
        let before = row(&scratch);
        let error = match operation {
            "clear_answer" => store
                .clear_answer_at_revision("ask_form", Some(1))
                .unwrap_err()
                .to_string(),
            "clear_auto_proceeded" => store
                .clear_auto_proceeded_at_revision("ask_form", Some(1))
                .unwrap_err()
                .to_string(),
            "mark_auto_proceeded" => store
                .mark_auto_proceeded_at_revision("ask_form", 3000, Some(1))
                .unwrap_err()
                .to_string(),
            "follow_up" => store
                .follow_up_user_ask_form(
                    "ask_form",
                    "head",
                    &json!([text("two")]),
                    Some(1),
                    None,
                    3000,
                )
                .unwrap_err()
                .to_string(),
            _ => unreachable!(),
        };
        assert!(
            error.contains("round write rejected"),
            "{operation}: {error}"
        );
        assert_eq!(row(&scratch), before, "{operation}");
    }
}

#[test]
fn form_fyi_create_update_and_follow_up_store_recommended_blocks() {
    let (_scratch, store) = fresh();
    let mut fyi = input();
    fyi.silence_policy = Some(policy(SilencePolicyMode::Fyi, None));
    let ask = store
        .record_form_with_attachments_and_artifacts(
            &fyi,
            &json!("Plan"),
            &json!([text("one")]),
            &[],
            &[],
            4096,
        )
        .unwrap();
    assert_eq!(
        ask.answer.as_deref(),
        Some("- one [one]: default (recommended default)")
    );
    assert!(ask.answered_at.is_none());
    follow(&store, "two", 1, true);
    let answer = store.get("ask_form").unwrap().unwrap().answer.unwrap();
    assert_eq!(
        answer,
        "- one [one]: default (recommended default)\n- two [two]: default (recommended default)"
    );
    let (_scratch, store) = fresh();
    record(&store, &json!([text("one")]));
    let mut update = update_input();
    update.silence_policy = Some(policy(SilencePolicyMode::Fyi, None));
    store
        .update_user_ask_form(&update, Some(&json!("Updated")), None, Some(1), 4096)
        .unwrap();
    let ask = store.get("ask_form").unwrap().unwrap();
    assert_eq!(ask.auto_proceeded_at, Some(1500));
    assert_eq!(
        ask.answer.as_deref(),
        Some("- one [one]: default (recommended default)")
    );
}

#[test]
fn form_parent_has_no_silence_policy_and_unknown_kinds_remain_read_only() {
    let (_scratch, store) = fresh();
    let mut parent = input();
    parent.recipient_kind = AskRecipientKind::ParentSession;
    parent.silence_policy = Some(policy(SilencePolicyMode::Fyi, None));
    let ask = store
        .record_form_with_attachments_and_artifacts(
            &parent,
            &json!("Plan"),
            &json!([text("one")]),
            &[],
            &[],
            4096,
        )
        .unwrap();
    assert!(ask.blocking);
    assert!(ask.silence_policy.is_none());
    assert!(ask.auto_proceeded_at.is_none());
    store.set_ask_form_for_tests("ask_form", &AskForm { title: "Future form".into(), revision: 1, round: 1,
        rounds: vec![FormRound { round:1, questions:vec![FormQuestion(json!({"id":"future","title":"Future","kind":"future_kind","recommended":{"a":1}}))], answers:None }] }).unwrap();
    let error = store
        .persist_form_answers_by_at_revision("ask_form", &json!({"future":5}), 2000, None, Some(1))
        .unwrap_err();
    assert_eq!(
        refusal(error, "invalid_answers").answer_errors[0].reason,
        "wrong_type"
    );
    let result = answer(&store, json!({}), 1);
    let PersistAnswerResult::Ok { request, .. } = result else {
        panic!("expected answer");
    };
    assert_eq!(
        request.answer.as_deref(),
        Some("- Future [future]: {\"a\":1} (recommended default)")
    );
}

#[test]
fn form_follow_up_and_open_update_preserve_earlier_definitions_and_answers() {
    let (scratch, store) = fresh();
    record(&store, &json!([text("one"), text("two"), text("three")]));
    answer(&store, json!({"one":"person"}), 1);
    store
        .follow_up_user_ask_form(
            "ask_form",
            "head",
            &json!([text("four"), text("five"), text("six")]),
            Some(1),
            None,
            3000,
        )
        .unwrap();
    let first = form(&store).rounds[0].clone();
    let before = row(&scratch);
    let error = store
        .update_user_ask_form(
            &update_input(),
            None,
            Some(&json!([text("one")])),
            Some(2),
            4096,
        )
        .unwrap_err();
    assert!(refusal(error, "invalid_form")
        .form_errors
        .iter()
        .any(|e| e.reason == "duplicate_id"));
    let error = store
        .update_user_ask_form(
            &update_input(),
            None,
            Some(&json!([
                text("four"),
                text("five"),
                text("six"),
                text("seven")
            ])),
            Some(2),
            4096,
        )
        .unwrap_err();
    assert!(refusal(error, "invalid_form")
        .form_errors
        .iter()
        .any(|e| e.reason == "too_many_questions"));
    assert_eq!(row(&scratch), before);
    store
        .update_user_ask_form(
            &update_input(),
            None,
            Some(&json!([text("four")])),
            Some(2),
            4096,
        )
        .unwrap();
    assert_eq!(form(&store).rounds[0], first);
    answer(&store, json!({"four":"new","one":"revised"}), 3);
    let stored = form(&store);
    let earlier = stored.rounds[0].answers.as_ref().unwrap();
    assert_eq!(earlier["one"].value, "revised");
    assert_eq!(earlier["one"].source, AnswerSource::Person);
    assert_eq!(earlier["two"].source, AnswerSource::Recommended);
    assert!(matches!(
        answer(&store, json!({"four":"new"}), 3),
        PersistAnswerResult::Ok {
            already_answered: true,
            ..
        }
    ));
}

#[test]
fn form_stale_lifecycle_writes_never_touch_reopened_rounds() {
    for state in ["open", "fyi", "answered", "claimed"] {
        let (scratch, store) = fresh();
        record(&store, &json!([text("one")]));
        answer(&store, json!({}), 1);
        store
            .mark_consumed_by_at_revision("ask_form", 2200, Some("old_claim"), Some(1))
            .unwrap();
        follow(&store, "two", 1, state == "fyi");
        if ["answered", "claimed"].contains(&state) {
            answer(&store, json!({"two":"person"}), 2);
        }
        if state == "claimed" {
            store
                .mark_consumed_by_at_revision("ask_form", 3500, Some("old_claim"), Some(2))
                .unwrap();
        }
        let before = row(&scratch);
        assert!(store
            .mark_auto_proceeded_at_revision("ask_form", 4000, Some(1))
            .unwrap()
            .is_none());
        assert!(!store
            .clear_auto_proceeded_at_revision("ask_form", Some(1))
            .unwrap());
        assert!(!store.clear_answer_at_revision("ask_form", Some(1)).unwrap());
        assert!(!store
            .mark_answer_delivered_at_revision("ask_form", 4000, Some(1))
            .unwrap());
        assert!(!store
            .mark_answer_delivered_by_at_revision("ask_form", 4000, "old_claim", Some(1))
            .unwrap());
        assert!(!store
            .mark_consumed_at_revision("ask_form", 4000, Some(1))
            .unwrap());
        assert!(!store
            .mark_consumed_by_at_revision("ask_form", 4000, Some("old_claim"), Some(1))
            .unwrap());
        assert!(!store
            .clear_consumed_at_revision("ask_form", Some(1))
            .unwrap());
        assert!(!store
            .clear_consumed_by_at_revision("ask_form", "old_claim", Some(1))
            .unwrap());
        assert!(!store
            .release_claim_at_revision("ask_form", "old_claim", Some(1))
            .unwrap());
        assert_eq!(row(&scratch), before, "{state}");
    }
}

#[test]
fn form_lifecycle_requires_revision_even_through_legacy_methods() {
    let (scratch, store) = fresh();
    record(&store, &json!([text("one")]));
    let before = row(&scratch);
    let errors = [
        store.clear_answer("ask_form").unwrap_err(),
        store.mark_auto_proceeded("ask_form", 2000).unwrap_err(),
        store.clear_auto_proceeded("ask_form").unwrap_err(),
        store.mark_answer_delivered("ask_form", 2000).unwrap_err(),
        store
            .mark_answer_delivered_by("ask_form", 2000, "claim")
            .unwrap_err(),
        store.mark_consumed("ask_form", 2000).unwrap_err(),
        store
            .mark_consumed_by("ask_form", 2000, Some("claim"))
            .unwrap_err(),
        store.clear_consumed("ask_form").unwrap_err(),
        store.clear_consumed_by("ask_form", "claim").unwrap_err(),
        store.release_claim("ask_form", "claim").unwrap_err(),
    ];
    for error in errors {
        assert!(error.0.contains("revision_required"), "{error}");
    }
    assert_eq!(row(&scratch), before);
}

#[test]
fn form_follow_up_refusals_and_limits_write_nothing() {
    let (scratch, store) = fresh();
    record(&store, &questions());
    let before = row(&scratch);
    refusal(
        store
            .follow_up_user_ask_form(
                "ask_form",
                "head",
                &json!([text("four")]),
                Some(1),
                None,
                3000,
            )
            .unwrap_err(),
        "follow_up_not_allowed",
    );
    assert_eq!(row(&scratch), before);
    answer(&store, json!({}), 1);
    let before = row(&scratch);
    for questions in [
        json!([text("notes")]),
        json!([text("four"), text("five"), text("six"), text("seven")]),
    ] {
        refusal(
            store
                .follow_up_user_ask_form("ask_form", "head", &questions, Some(1), None, 3000)
                .unwrap_err(),
            "invalid_form",
        );
        assert_eq!(row(&scratch), before);
    }
    assert!(matches!(
        store
            .follow_up_user_ask_form(
                "ask_form",
                "other",
                &json!([text("four")]),
                Some(1),
                None,
                3000
            )
            .unwrap(),
        UpdateUserAskResult::NotAsker
    ));
    assert_eq!(row(&scratch), before);
}

#[test]
fn form_proceed_snapshot_survives_a_follow_up_and_old_rollback() {
    let (scratch, store) = fresh();
    record(&store, &json!([text("one")]));
    let snapshot = store
        .mark_auto_proceeded_at_revision("ask_form", 2000, Some(1))
        .unwrap()
        .unwrap();
    follow(&store, "two", 1, true);
    let before = row(&scratch);
    assert_eq!(snapshot.round, Some(1));
    assert_eq!(
        snapshot.answer.as_deref(),
        Some("- one [one]: default (recommended default)")
    );
    assert!(store
        .get("ask_form")
        .unwrap()
        .unwrap()
        .answer
        .unwrap()
        .contains("- two [two]"));
    assert!(!store
        .clear_auto_proceeded_at_revision("ask_form", Some(snapshot.revision))
        .unwrap());
    assert_eq!(row(&scratch), before);
}

#[test]
fn form_stale_update_and_follow_up_and_single_conversion_write_nothing() {
    let (scratch, store) = fresh();
    record(&store, &json!([text("one")]));
    let before = row(&scratch);
    refusal(
        store
            .update_user_ask_form(
                &update_input(),
                Some(&json!("Stale title")),
                None,
                Some(0),
                4096,
            )
            .unwrap_err(),
        "conflict",
    );
    assert_eq!(row(&scratch), before);
    answer(&store, json!({}), 1);
    let before = row(&scratch);
    refusal(
        store
            .follow_up_user_ask_form(
                "ask_form",
                "head",
                &json!([text("two")]),
                Some(0),
                None,
                3000,
            )
            .unwrap_err(),
        "conflict",
    );
    assert_eq!(row(&scratch), before);
    let (_scratch, store) = fresh();
    store.record(&input()).unwrap();
    refusal(
        store
            .update_user_ask_form(
                &update_input(),
                Some(&json!("Form")),
                Some(&json!([text("one")])),
                Some(1),
                4096,
            )
            .unwrap_err(),
        "answer_kind_change",
    );
    refusal(
        store
            .follow_up_user_ask_form(
                "ask_form",
                "head",
                &json!([text("one")]),
                Some(1),
                None,
                3000,
            )
            .unwrap_err(),
        "follow_up_not_allowed",
    );
}
