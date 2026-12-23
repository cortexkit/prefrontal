// Form asks through the ask dispatch: validation on raw params, the update
// patch, the wire projection, answering and the revision-guarded lifecycle ops.
// Included into the ask dispatch test module, so it shares its store and
// autonomy-environment helpers.

/// Holds the autonomy lock and an empty global config for the test's lifetime,
/// so every user ask records the default block policy regardless of the
/// machine's own prefrontal.jsonc.
struct FormEnv {
    store: SharedStore,
    _xdg: ScopedEnvVar,
    _config_home: ScratchPath,
    _guard: std::sync::MutexGuard<'static, ()>,
}

fn form_env(name: &str) -> FormEnv {
    let guard = AUTONOMY_ENV_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    let config_home = temp_path(&format!("{name}-config"));
    std::fs::create_dir_all(config_home.join("cortexkit")).unwrap();
    let xdg = ScopedEnvVar::set("XDG_CONFIG_HOME", &config_home);
    FormEnv {
        store: fresh_store(&format!("{name}.db")),
        _xdg: xdg,
        _config_home: config_home,
        _guard: guard,
    }
}

const FORM_ASKER: &str = "ses_form_asker";

fn form_questions() -> Value {
    json!([
        {"id":"window","kind":"number","title":"Retry window","min":5,"max":60,"step":5,"integer":true,"unit":"minutes","recommended":15},
        {"id":"route","kind":"single","title":"Route","subtitle":"Who owns the endpoint","options":[{"id":"admin","label":"Use the admin route"},{"id":"project","label":"Use the project route","detail":"Keeps the scope narrow"}],"recommended":"project"},
        {"id":"targets","kind":"multi","title":"Targets","options":[{"id":"ios","label":"iOS"},{"id":"mac","label":"Mac"},{"id":"web","label":"Web"}],"recommended":["ios"]},
        {"id":"note","kind":"text","title":"Note","recommended":""}
    ])
}

fn record_form(store: &SharedStore, id: &str, questions: Value) -> Value {
    let reply = dispatch(
        "record",
        json!({
            "requestID": id,
            "recipientKind": "user",
            "askerSessionID": FORM_ASKER,
            "title": "Release plan",
            "questions": questions,
            "reversibility": 0.5,
        }),
        store,
        None,
    )
    .unwrap();
    assert_eq!(reply["request"]["answerKind"], "form", "{reply}");
    reply
}

fn record_single(store: &SharedStore, id: &str) -> Value {
    dispatch(
        "record",
        json!({
            "requestID": id,
            "recipientKind": "user",
            "askerSessionID": FORM_ASKER,
            "question": "Which route should I use?",
            "options": ["Use the admin route", "Use the project route"],
            "recommended": "Use the project route",
            "reversibility": 0.5,
        }),
        store,
        None,
    )
    .unwrap()
}

fn get_ask(store: &SharedStore, id: &str) -> Value {
    dispatch("get", json!({ "requestID": id }), store, None).unwrap()
}

fn answer_form(store: &SharedStore, id: &str, extra: Value) -> Value {
    let mut params = json!({
        "requestID": id,
        "callerOperatorAuthenticated": true,
        "answeredAt": 5_000,
    });
    for (key, value) in extra.as_object().unwrap() {
        params[key] = value.clone();
    }
    dispatch("persist_answer", params, store, None).unwrap()
}

fn update_form(store: &SharedStore, id: &str, extra: Value) -> Value {
    let mut params = json!({
        "requestID": id,
        "askerSessionID": FORM_ASKER,
        "at": 3_000,
    });
    for (key, value) in extra.as_object().unwrap() {
        params[key] = value.clone();
    }
    dispatch("update_user_ask", params, store, None).unwrap()
}

fn pending_for_asker(store: &SharedStore) -> Value {
    dispatch(
        "list_pending_for_user",
        json!({ "askerSessionID": FORM_ASKER }),
        store,
        None,
    )
    .unwrap()
}

fn refused_record(store: &SharedStore, extra: Value) -> Value {
    let mut params = json!({
        "recipientKind": "user",
        "askerSessionID": FORM_ASKER,
        "reversibility": 0.5,
    });
    for (key, value) in extra.as_object().unwrap() {
        params[key] = value.clone();
    }
    let reply = dispatch("record", params, store, None).unwrap();
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["code"], "invalid_form", "{reply}");
    assert_eq!(
        pending_for_asker(store),
        json!([]),
        "a refused form must record nothing"
    );
    reply
}

#[test]
fn form_record_refuses_mixed_shapes_with_one_error_per_single_key() {
    let env = form_env("form-record-mixed");
    let reply = refused_record(
        &env.store,
        json!({
            "title": "Release plan",
            "questions": form_questions(),
            "question": "Which route?",
            "options": ["Use the admin route", "Use the project route"],
            "recommended": "Use the project route",
            "defaultDecision": "Use the project route",
        }),
    );
    assert_eq!(
        reply["errors"],
        json!([
            {"question_id": null, "field": "defaultDecision", "reason": "mixed_input"},
            {"question_id": null, "field": "options", "reason": "mixed_input"},
            {"question_id": null, "field": "question", "reason": "mixed_input"},
            {"question_id": null, "field": "recommended", "reason": "mixed_input"},
        ])
    );

    // A direct caller sending only questions plus defaultDecision is refused
    // the same way: validation lives in core, not in the agent tool.
    let reply = refused_record(
        &env.store,
        json!({
            "title": "Release plan",
            "questions": form_questions(),
            "defaultDecision": "Use the project route",
        }),
    );
    assert_eq!(
        reply["errors"],
        json!([{"question_id": null, "field": "defaultDecision", "reason": "mixed_input"}])
    );
}

#[test]
fn form_record_refuses_form_level_shape_errors() {
    let env = form_env("form-record-form-level");
    let reply = refused_record(&env.store, json!({ "questions": [] }));
    assert_eq!(
        reply["errors"],
        json!([
            {"question_id": null, "field": "questions", "reason": "too_few_questions"},
            {"question_id": null, "field": "title", "reason": "missing_field"},
        ])
    );

    let reply = refused_record(&env.store, json!({ "title": 5, "questions": "route" }));
    assert_eq!(
        reply["errors"],
        json!([
            {"question_id": null, "field": "questions", "reason": "wrong_type"},
            {"question_id": null, "field": "title", "reason": "wrong_type"},
        ])
    );

    let seven = (0..7)
        .map(|n| json!({"id": format!("q{n}"), "kind": "text", "title": "Q", "recommended": ""}))
        .collect::<Vec<_>>();
    let reply = refused_record(&env.store, json!({ "title": "Plan", "questions": seven }));
    assert_eq!(
        reply["errors"],
        json!([{"question_id": null, "field": "questions", "reason": "too_many_questions"}])
    );

    // Lengths count Unicode scalar values: 200 four-byte scalars fit, 201 do not.
    let clef = '\u{1D11E}';
    let reply = refused_record(
        &env.store,
        json!({ "title": clef.to_string().repeat(201), "questions": form_questions() }),
    );
    assert_eq!(
        reply["errors"],
        json!([{"question_id": null, "field": "title", "reason": "too_long"}])
    );
    let accepted = dispatch(
        "record",
        json!({
            "requestID": "ask_form_long_title",
            "recipientKind": "user",
            "askerSessionID": FORM_ASKER,
            "title": clef.to_string().repeat(200),
            "questions": form_questions(),
        }),
        &env.store,
        None,
    )
    .unwrap();
    assert_eq!(accepted["request"]["answerKind"], "form", "{accepted}");
}

#[test]
fn form_record_collects_question_errors_in_index_then_field_order() {
    let env = form_env("form-record-question-errors");
    let reply = refused_record(
        &env.store,
        json!({
            "title": "Release plan",
            "questions": [
                {"kind": "text", "title": "No id", "recommended": ""},
                {"id": "Bad", "kind": "single", "title": "", "options": [{"id": "a", "label": "A"}], "recommended": "z", "colour": "red"},
                {"id": "count", "kind": "number", "title": "Count", "min": "1", "max": 10, "recommended": 3},
                {"id": "count", "kind": "colour", "title": "Dup", "recommended": "x"},
                {"id": "pick", "kind": "multi", "title": "Pick", "options": [{"label": "A"}, {"id": "b", "label": "B", "extra": 1}], "recommended": ["b", "b"]}
            ],
        }),
    );
    assert_eq!(
        reply["errors"],
        json!([
            {"question_id": null, "field": "questions[0].id", "reason": "missing_id"},
            {"question_id": "Bad", "field": "questions[1].colour", "reason": "field_not_allowed"},
            {"question_id": "Bad", "field": "questions[1].id", "reason": "bad_id"},
            {"question_id": "Bad", "field": "questions[1].options", "reason": "option_count"},
            {"question_id": "Bad", "field": "questions[1].recommended", "reason": "not_an_option"},
            {"question_id": "Bad", "field": "questions[1].title", "reason": "empty"},
            {"question_id": "count", "field": "questions[2].min", "reason": "wrong_type"},
            {"question_id": "count", "field": "questions[2].recommended", "reason": "wrong_type"},
            {"question_id": "count", "field": "questions[3].id", "reason": "duplicate_id"},
            {"question_id": "count", "field": "questions[3].kind", "reason": "unknown_kind"},
            {"question_id": "count", "field": "questions[3].recommended", "reason": "wrong_type"},
            {"question_id": "pick", "field": "questions[4].options[0].id", "reason": "missing_id"},
            {"question_id": "pick", "option_id": "b", "field": "questions[4].options[1].extra", "reason": "field_not_allowed"},
            {"question_id": "pick", "field": "questions[4].recommended", "reason": "duplicate_option"},
        ])
    );
}

#[test]
fn form_record_projects_form_fields_on_every_read() {
    let env = form_env("form-record-projection");
    let reply = record_form(&env.store, "ask_form_wire", form_questions());
    let request = &reply["request"];
    assert_eq!(request["question"], "Release plan");
    assert_eq!(request["title"], "Release plan");
    assert_eq!(request["revision"], 1);
    assert_eq!(request["round"], 1);
    // Optional fields stay exactly as sent: `integer` is present only where it
    // was sent, and an unanswered round carries no `answers` key.
    assert_eq!(
        request["rounds"],
        json!([{ "round": 1, "questions": form_questions() }])
    );
    for absent in ["options", "defaultDecision"] {
        assert!(request.get(absent).is_none(), "{absent} in {request}");
    }
    assert_eq!(reply["mode"], "park");
    assert_eq!(get_ask(&env.store, "ask_form_wire"), *request);
    assert_eq!(pending_for_asker(&env.store), json!([request.clone()]));

    // One entry still makes a form, never a one-question record.
    let one = record_form(
        &env.store,
        "ask_form_one",
        json!([{"id": "note", "kind": "text", "title": "Note", "recommended": ""}]),
    );
    assert_eq!(one["request"]["rounds"][0]["questions"][0]["id"], "note");
}

#[test]
fn form_update_is_a_patch_that_never_merges_single_question_keys() {
    let env = form_env("form-update-patch");
    let store = &env.store;
    let questions = json!([form_questions()[0].clone(), form_questions()[1].clone()]);
    record_form(store, "ask_form_update", questions.clone());

    // A context-only update keeps the title and questions: it is neither a
    // mixed shape nor a conversion.
    let reply = update_form(
        store,
        "ask_form_update",
        json!({ "context": "New context" }),
    );
    assert_eq!(reply["status"], "updated", "{reply}");
    let request = &reply["request"];
    assert_eq!(request["revision"], 2);
    assert_eq!(request["title"], "Release plan");
    assert_eq!(request["question"], "Release plan");
    assert_eq!(request["context"], "New context");
    assert_eq!(request["rounds"][0]["questions"], questions);
    for absent in ["options", "defaultDecision"] {
        assert!(request.get(absent).is_none(), "{absent} in {request}");
    }

    let reply = update_form(store, "ask_form_update", json!({ "title": "Renamed plan" }));
    assert_eq!(reply["status"], "updated", "{reply}");
    assert_eq!(reply["request"]["question"], "Renamed plan");
    assert_eq!(reply["request"]["title"], "Renamed plan");
    assert_eq!(reply["request"]["rounds"][0]["questions"], questions);
    assert_eq!(reply["request"]["revision"], 3);

    let route_only = json!([form_questions()[1].clone()]);
    let reply = update_form(store, "ask_form_update", json!({ "questions": route_only }));
    assert_eq!(reply["status"], "updated", "{reply}");
    assert_eq!(reply["request"]["title"], "Renamed plan");
    assert_eq!(reply["request"]["rounds"][0]["questions"], route_only);
    assert_eq!(reply["request"]["revision"], 4);

    let reply = update_form(store, "ask_form_update", json!({ "questions": route_only }));
    assert_eq!(reply["status"], "unchanged", "{reply}");
    assert_eq!(reply["request"]["revision"], 4);

    let before = get_ask(store, "ask_form_update");
    let mut changed_kind = form_questions()[1].clone();
    changed_kind["kind"] = json!("multi");
    changed_kind["recommended"] = json!(["project"]);
    let reply = update_form(
        store,
        "ask_form_update",
        json!({ "questions": [changed_kind] }),
    );
    assert_eq!(
        reply,
        json!({"ok": false, "code": "invalid_form", "errors": [
            {"question_id": "route", "field": "questions[0].kind", "reason": "kind_changed"}
        ]})
    );

    for single in [
        json!({ "options": ["Use the admin route", "Use the project route"] }),
        json!({ "question": "Which route?" }),
        json!({ "defaultDecision": "Use the project route" }),
    ] {
        let reply = update_form(store, "ask_form_update", single.clone());
        assert_eq!(reply["ok"], false, "{single}: {reply}");
        assert_eq!(reply["code"], "answer_kind_change", "{single}: {reply}");
        assert!(reply["error"].as_str().is_some_and(|e| !e.is_empty()));
    }
    let reply = update_form(
        store,
        "ask_form_update",
        json!({ "title": "Other", "question": "Which route?" }),
    );
    assert_eq!(
        reply,
        json!({"ok": false, "code": "invalid_form", "errors": [
            {"question_id": null, "field": "question", "reason": "mixed_input"}
        ]})
    );
    let reply = update_form(
        store,
        "ask_form_update",
        json!({ "title": "Other", "expectedRevision": 2 }),
    );
    assert_eq!(reply["code"], "conflict", "{reply}");
    assert_eq!(
        get_ask(store, "ask_form_update"),
        before,
        "refused updates change nothing"
    );
}

#[test]
fn single_ask_update_refuses_a_form_shape_and_keeps_todays_patch() {
    let env = form_env("form-update-single");
    let store = &env.store;
    record_single(store, "ask_single_update");
    let before = get_ask(store, "ask_single_update");
    for form_shape in [
        json!({ "questions": form_questions() }),
        json!({ "title": "Release plan" }),
    ] {
        let reply = update_form(store, "ask_single_update", form_shape.clone());
        assert_eq!(reply["code"], "answer_kind_change", "{form_shape}: {reply}");
    }
    assert_eq!(get_ask(store, "ask_single_update"), before);

    let reply = update_form(store, "ask_single_update", json!({ "context": "More" }));
    assert_eq!(reply["status"], "updated", "{reply}");
    assert_eq!(reply["request"]["answerKind"], "single");
    assert!(reply["request"].get("rounds").is_none());
}

#[test]
fn form_persist_answer_refuses_shape_and_revision_before_the_store() {
    let env = form_env("form-persist-shape");
    let store = &env.store;
    record_form(store, "ask_form_shape", form_questions());
    record_single(store, "ask_single_shape");

    let missing = answer_form(store, "ask_form_missing", json!({ "answers": {} }));
    assert_eq!(missing, json!({ "ok": false, "code": "not_found" }));

    let single = answer_form(store, "ask_single_shape", json!({ "answers": {} }));
    assert_eq!(single["code"], "wrong_answer_shape", "{single}");
    assert!(single["error"].as_str().unwrap().contains("answer"));

    for shape in [
        json!({ "answer": "Use the admin route", "expectedRevision": 1 }),
        json!({ "answer": "x", "answers": {}, "expectedRevision": 1 }),
        json!({ "answers": [], "expectedRevision": 1 }),
        json!({ "expectedRevision": 1 }),
    ] {
        let reply = answer_form(store, "ask_form_shape", shape.clone());
        assert_eq!(reply["code"], "wrong_answer_shape", "{shape}: {reply}");
        assert!(reply["error"].as_str().unwrap().contains("answers"));
    }
    let reply = answer_form(store, "ask_form_shape", json!({ "answers": {} }));
    assert_eq!(reply["code"], "revision_required", "{reply}");
    let reply = answer_form(
        store,
        "ask_form_shape",
        json!({ "answers": {}, "expectedRevision": 7 }),
    );
    assert_eq!(reply["code"], "ask_revised", "{reply}");
    assert!(reply["request"]["answeredAt"].is_null(), "{reply}");
    assert_eq!(reply["request"]["revision"], 1);
    assert!(reply.get("delivery").is_none());
    let ask = get_ask(store, "ask_form_shape");
    assert!(ask["answer"].is_null());
    assert!(ask["rounds"][0].get("answers").is_none());

    dispatch(
        "mark_canceled_by_request_id",
        json!({ "requestID": "ask_form_shape", "canceledAt": 4_000 }),
        store,
        None,
    )
    .unwrap();
    let canceled = answer_form(store, "ask_form_shape", json!({ "answer": "x" }));
    assert_eq!(canceled["code"], "canceled", "{canceled}");
}

#[test]
fn form_persist_answer_validates_fills_recommended_and_detects_retries() {
    let env = form_env("form-persist-answers");
    let store = &env.store;
    record_form(store, "ask_form_answers", form_questions());

    let invalid = answer_form(
        store,
        "ask_form_answers",
        json!({
            "answers": {"zeta": 1, "window": 17, "route": "project", "alpha": true},
            "expectedRevision": 1,
        }),
    );
    assert_eq!(
        invalid,
        json!({"ok": false, "code": "invalid_answers", "errors": [
            {"question_id": "window", "reason": "off_step"},
            {"question_id": "alpha", "reason": "unknown_question"},
            {"question_id": "zeta", "reason": "unknown_question"},
        ]})
    );
    let ask = get_ask(store, "ask_form_answers");
    assert!(
        ask["answer"].is_null(),
        "a valid entry beside an invalid one writes nothing"
    );
    assert!(ask["rounds"][0].get("answers").is_none());

    let sent = json!({"route": "admin", "targets": ["web", "ios"], "note": "line one\n- forged"});
    let reply = answer_form(
        store,
        "ask_form_answers",
        json!({ "answers": sent, "expectedRevision": 1 }),
    );
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["alreadyAnswered"], false);
    let answers = &reply["request"]["rounds"][0]["answers"];
    assert_eq!(answers["window"]["source"], "recommended");
    assert_eq!(answers["window"]["value"].as_f64(), Some(15.0));
    assert_eq!(
        answers["route"],
        json!({"value": "admin", "source": "person"})
    );
    assert_eq!(
        answers["targets"],
        json!({"value": ["ios", "web"], "source": "person"})
    );
    let block = "- Retry window [window]: 15 minutes (recommended default)\n\
                 - Route [route]: Use the admin route (answered)\n\
                 - Targets [targets]: iOS, Web (answered)\n\
                 - Note [note]: line one\n    - forged (answered)";
    assert_eq!(reply["request"]["answer"], block);

    let retry = answer_form(
        store,
        "ask_form_answers",
        json!({ "answers": sent, "expectedRevision": 1 }),
    );
    assert_eq!(retry["ok"], true, "{retry}");
    assert_eq!(retry["alreadyAnswered"], true);
    let reordered =
        json!({"note": "line one\n- forged", "targets": ["ios", "web"], "route": "admin"});
    let retry = answer_form(
        store,
        "ask_form_answers",
        json!({ "answers": reordered, "expectedRevision": 1 }),
    );
    assert_eq!(retry["alreadyAnswered"], true, "{retry}");

    let different = answer_form(
        store,
        "ask_form_answers",
        json!({ "answers": {"route": "project"}, "expectedRevision": 1 }),
    );
    assert_eq!(different["code"], "conflict", "{different}");
    let invalid_retry = answer_form(
        store,
        "ask_form_answers",
        json!({ "answers": {"window": 17}, "expectedRevision": 1 }),
    );
    assert_eq!(invalid_retry["code"], "invalid_answers", "{invalid_retry}");
    let ask = get_ask(store, "ask_form_answers");
    assert_eq!(ask["answer"], block);
    assert_eq!(ask["rounds"][0]["answers"], *answers);
}

#[test]
fn form_persist_answer_treats_defaults_and_explicit_values_as_different_submits() {
    let env = form_env("form-persist-defaults");
    let store = &env.store;
    record_form(store, "ask_form_defaults", form_questions());
    let reply = answer_form(
        store,
        "ask_form_defaults",
        json!({ "answers": {}, "expectedRevision": 1 }),
    );
    assert_eq!(reply["ok"], true, "{reply}");
    let stored = reply["request"]["rounds"][0]["answers"].clone();
    for id in ["window", "route", "targets", "note"] {
        assert_eq!(stored[id]["source"], "recommended", "{id}: {stored}");
    }
    let explicit = answer_form(
        store,
        "ask_form_defaults",
        json!({
            "answers": {"window": 15, "route": "project", "targets": ["ios"], "note": ""},
            "expectedRevision": 1,
        }),
    );
    assert_eq!(explicit["code"], "conflict", "{explicit}");
    assert_eq!(
        get_ask(store, "ask_form_defaults")["rounds"][0]["answers"],
        stored
    );
}

#[test]
fn form_persist_answer_conflicts_after_silence_resolution() {
    let env = form_env("form-persist-silence");
    let store = &env.store;
    record_form(store, "ask_form_silence", form_questions());
    let marked = dispatch(
        "mark_auto_proceeded",
        json!({ "requestID": "ask_form_silence", "at": 4_000, "expectedRevision": 1 }),
        store,
        None,
    )
    .unwrap();
    assert_eq!(marked, json!(true));
    let ask = get_ask(store, "ask_form_silence");
    assert_eq!(
        ask["answer"],
        "- Retry window [window]: 15 minutes (recommended default)\n\
         - Route [route]: Use the project route (recommended default)\n\
         - Targets [targets]: iOS (recommended default)\n\
         - Note [note]: (empty) (recommended default)"
    );
    let reply = answer_form(
        store,
        "ask_form_silence",
        json!({ "answers": {}, "expectedRevision": 1 }),
    );
    assert_eq!(reply["code"], "conflict", "{reply}");
    assert_eq!(get_ask(store, "ask_form_silence"), ask);
}

#[test]
fn form_answer_block_renders_unknown_kinds_as_compact_json() {
    use prefrontal_core::ask::form::{FormQuestion, FormRound};
    let env = form_env("form-unknown-kind");
    let store = &env.store;
    record_form(store, "ask_form_unknown", form_questions());
    // A newer client's kind cannot pass today's validator, so the row is
    // written through the store's test helper.
    store
        .set_ask_form_for_tests(
            "ask_form_unknown",
            &AskForm {
                title: "Release plan".into(),
                revision: 1,
                round: 1,
                rounds: vec![FormRound {
                    round: 1,
                    answers: None,
                    questions: vec![
                        FormQuestion(json!({"id": "shade", "kind": "color", "title": "Shade", "recommended": {"hex": "#ffffff"}})),
                        FormQuestion(json!({"id": "note", "kind": "text", "title": "Note", "recommended": ""})),
                    ],
                }],
            },
        )
        .unwrap();
    let ask = get_ask(store, "ask_form_unknown");
    assert_eq!(ask["rounds"][0]["questions"][0]["kind"], "color");
    assert_eq!(
        ask["rounds"][0]["questions"][0]["recommended"],
        json!({"hex": "#ffffff"})
    );

    let sent_unknown = answer_form(
        store,
        "ask_form_unknown",
        json!({ "answers": {"shade": "#000000"}, "expectedRevision": 1 }),
    );
    assert_eq!(
        sent_unknown["errors"],
        json!([{"question_id": "shade", "reason": "wrong_type"}])
    );
    let reply = answer_form(
        store,
        "ask_form_unknown",
        json!({ "answers": {"note": "first\r\nsecond\rthird"}, "expectedRevision": 1 }),
    );
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(
        reply["request"]["answer"],
        "- Shade [shade]: {\"hex\":\"#ffffff\"} (recommended default)\n\
         - Note [note]: first\n    second\n    third (answered)"
    );
}

#[tokio::test]
async fn head_form_ask_activity_records_after_commit_without_form_values() {
    let env = form_env("form-activity");
    let id = "ask_form_activity";
    let secret = "private form text must stay out of activity";
    let (ledger, sender) = observe_ask_activity(&env.store);
    let recorded = dispatch(
        "record",
        json!({
            "requestID": id,
            "recipientKind": "user",
            "askerSessionID": FORM_ASKER,
            "title": "Release plan",
            "questions": form_questions(),
            "reversibility": 0.5,
            "__ask_head_agent_id": "ag_head",
        }),
        &env.store,
        None,
    )
    .unwrap();
    assert_eq!(recorded["request"]["requestID"], id);
    assert!(env.store.get(id).unwrap().unwrap().answered_at.is_none());
    sender.wait_for(1).await;

    let answer = answer_form(
        &env.store,
        id,
        json!({
            "answers": {
                "window": 25,
                "route": "project",
                "targets": ["ios"],
                "note": secret,
            },
            "expectedRevision": 1,
        }),
    );
    assert_eq!(answer["ok"], true, "{answer}");
    assert!(env.store.get(id).unwrap().unwrap().answered_at.is_some());
    sender.wait_for(2).await;

    let calls = sender.0.lock().unwrap();
    let events = calls
        .iter()
        .map(|bytes| serde_json::from_slice::<Value>(bytes).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(events[0]["kind"], prefrontal_core::module_name!(".ask_filed"));
    assert_eq!(events[1]["kind"], prefrontal_core::module_name!(".ask_answered"));
    assert_eq!(events[1]["details"], json!({}));
    let bytes = calls.iter().flatten().copied().collect::<Vec<_>>();
    let payload = String::from_utf8_lossy(&bytes);
    assert!(!payload.contains(secret));
    drop(calls);
    ledger.stop();
}

#[test]
fn form_lifecycle_ops_require_and_honour_expected_revision() {
    let env = form_env("form-lifecycle");
    let store = &env.store;
    let id = "ask_form_life";
    record_form(store, id, form_questions());
    let ops = [
        ("clear_answer", json!({ "requestID": id })),
        (
            "mark_consumed",
            json!({ "requestID": id, "consumedAt": 4_000 }),
        ),
        (
            "mark_answer_delivered",
            json!({ "requestID": id, "atMs": 4_000 }),
        ),
        (
            "release_claim",
            json!({ "requestID": id, "claimID": "claim-1" }),
        ),
        ("clear_consumed", json!({ "requestID": id })),
        (
            "mark_auto_proceeded",
            json!({ "requestID": id, "at": 4_000 }),
        ),
        ("clear_auto_proceeded", json!({ "requestID": id })),
    ];
    for (op, params) in &ops {
        let error = dispatch(op, params.clone(), store, None).unwrap_err();
        assert_eq!(error.code, "invalid_request", "{op}");
        assert!(
            error.message.contains("expectedRevision"),
            "{op}: {}",
            error.message
        );
    }
    let untouched = get_ask(store, id);

    let stale = |op: &str, mut params: Value| {
        params["expectedRevision"] = json!(9);
        dispatch(op, params, store, None).unwrap()
    };
    assert_eq!(stale("mark_auto_proceeded", ops[5].1.clone()), json!(false));
    assert_eq!(
        get_ask(store, id),
        untouched,
        "a stale mark changes nothing"
    );

    let current = |op: &str, mut params: Value| {
        params["expectedRevision"] = json!(1);
        dispatch(op, params, store, None).unwrap()
    };
    assert_eq!(
        current("mark_auto_proceeded", ops[5].1.clone()),
        json!(true)
    );
    let proceeded = get_ask(store, id);
    assert!(proceeded["answer"].as_str().is_some());
    assert!(proceeded["rounds"][0]["answers"].is_object());

    assert_eq!(
        stale("clear_auto_proceeded", ops[6].1.clone()),
        json!({ "ok": true })
    );
    assert_eq!(
        get_ask(store, id),
        proceeded,
        "a stale rollback changes nothing"
    );
    assert_eq!(
        current("clear_auto_proceeded", ops[6].1.clone()),
        json!({ "ok": true })
    );
    let reopened = get_ask(store, id);
    assert!(reopened["answer"].is_null(), "{reopened}");
    assert!(reopened["rounds"][0].get("answers").is_none(), "{reopened}");
    assert!(store.get(id).unwrap().unwrap().auto_proceeded_at.is_none());

    let reply = answer_form(store, id, json!({ "answers": {}, "expectedRevision": 1 }));
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(
        stale("clear_answer", ops[0].1.clone()),
        json!({ "ok": true })
    );
    assert!(get_ask(store, id)["answer"].is_string());
    assert_eq!(
        current("clear_answer", ops[0].1.clone()),
        json!({ "ok": true })
    );
    let cleared = get_ask(store, id);
    assert!(cleared["answer"].is_null(), "{cleared}");
    assert!(cleared["rounds"][0].get("answers").is_none(), "{cleared}");

    answer_form(store, id, json!({ "answers": {}, "expectedRevision": 1 }));
    assert_eq!(stale("mark_consumed", ops[1].1.clone()), json!(false));
    assert_eq!(current("mark_consumed", ops[1].1.clone()), json!(true));
    assert_eq!(
        stale("mark_answer_delivered", ops[2].1.clone()),
        json!(false)
    );
}

#[test]
fn single_ask_lifecycle_ops_need_no_revision() {
    let env = form_env("form-lifecycle-single");
    let store = &env.store;
    record_single(store, "ask_single_life");
    let marked = dispatch(
        "mark_auto_proceeded",
        json!({ "requestID": "ask_single_life", "at": 4_000 }),
        store,
        None,
    )
    .unwrap();
    assert_eq!(marked, json!(true));
    let cleared = dispatch(
        "clear_auto_proceeded",
        json!({ "requestID": "ask_single_life" }),
        store,
        None,
    )
    .unwrap();
    assert_eq!(cleared, json!({ "ok": true }));
    assert!(store
        .get("ask_single_life")
        .unwrap()
        .unwrap()
        .auto_proceeded_at
        .is_none());
}

#[test]
fn form_follow_up_keeps_framing_reopens_consumed_and_enforces_limits() {
    let env = form_env("form-follow-up");
    let store = &env.store;
    let questions = json!([{ "id":"first", "kind":"text", "title":"First", "recommended":"keep" }]);
    record_form(store, "rounds", questions);
    update_form(store, "rounds", json!({"title":"Kept title", "context":"Kept context", "materialDamage":true}));
    assert_eq!(answer_form(store, "rounds", json!({"expectedRevision":2,"answers":{}}))["ok"], true);
    store.mark_consumed_at_revision("rounds", 6_000, Some(2)).unwrap();
    let before = get_ask(store, "rounds");
    for field in ["title", "whyItMatters", "scope", "context", "attachments", "artifact_ids", "reversibility", "materialDamage", "urgency"] {
        let mut patch = json!({"followUp":true,"questions":[{"id":"next","kind":"text","title":"Next","recommended":"new"}]});
        patch[field] = Value::Null;
        let refused = update_form(store, "rounds", patch);
        assert_eq!(refused["errors"], json!([{"question_id":null,"field":field,"reason":"field_not_allowed"}]), "{refused}");
        assert_eq!(get_ask(store, "rounds"), before);
    }
    for questions in [json!([]), json!([{"id":"first","kind":"text","title":"Duplicate","recommended":""}]), json!((0..4).map(|i| json!({"id":format!("new_{i}"),"kind":"text","title":"New","recommended":""})).collect::<Vec<_>>())] {
        assert_eq!(update_form(store, "rounds", json!({"follow_up":true,"questions":questions}))["code"], "invalid_form");
        assert_eq!(get_ask(store, "rounds"), before);
    }
    let reply = update_form(store, "rounds", json!({"followUp":true,"at":9_000,"questions":[{"id":"next","kind":"text","title":"Next","recommended":"new"}]}));
    assert_eq!(reply["followUp"], true, "{reply}");
    let ask = &reply["request"];
    assert_eq!(ask["round"], 2);
    assert_eq!(ask["revision"], 3);
    assert_eq!(ask["question"], "Kept title");
    assert_eq!(ask["title"], "Kept title");
    assert_eq!(ask["context"], "Kept context");
    assert_eq!(ask["materialDamage"], true);
    assert_eq!(ask["silencePolicy"]["mode"], "block");
    assert_eq!(ask["rounds"][0], before["rounds"][0]);
    for field in ["answer", "answeredAt", "consumedAt", "autoProceededAt", "deliveredAt"] { assert!(ask[field].is_null(), "{field}: {ask}"); }
    assert!(ask["rounds"][1]["answers"].is_null());
    assert_eq!(update_form(store, "rounds", json!({"followUp":true,"questions":[{"id":"third","kind":"text","title":"Third","recommended":""}]}))["code"], "follow_up_not_allowed");
}

#[test]
fn form_follow_up_reanchors_veto_window_and_fyi_resolves_immediately() {
    let env = form_env("form-follow-up-policy");
    let checkpoint = prefrontal_core_module::core_config::applied::fixtures::scoped_user(json!({"autonomy":{"level":0.4}}));
    let questions = json!([{"id":"first","kind":"text","title":"First","recommended":"keep"}]);
    let create = dispatch("record", json!({"requestID":"window","recipientKind":"user","askerSessionID":FORM_ASKER,"title":"Plan","questions":questions,"askedAt":1_000,"reversibility":1.0}), &env.store, None).unwrap();
    assert_eq!(create["request"]["silencePolicy"]["mode"], "veto_window", "{create}");
    let wait = create["request"]["silencePolicy"]["waitUntil"].as_i64().unwrap() - 1_000;
    assert!(wait > 0);
    assert_eq!(answer_form(&env.store, "window", json!({"expectedRevision":1,"answers":{}}))["ok"], true);
    let reopened = update_form(&env.store, "window", json!({"followUp":true,"at":100_000,"questions":[{"id":"second","kind":"text","title":"Second","recommended":"new"}]}));
    assert_eq!(reopened["request"]["silencePolicy"]["waitUntil"], 100_000 + wait, "{reopened}");
    assert!(reopened["request"]["autoProceededAt"].is_null());
    assert_eq!(answer_form(&env.store, "window", json!({"expectedRevision":2,"answers":{}}))["ok"], true);
    drop(checkpoint);
    let _settings = prefrontal_core_module::core_config::applied::fixtures::scoped_user(json!({"autonomy":{"level":0.9}}));
    let fyi = update_form(&env.store, "window", json!({"followUp":true,"at":200_000,"questions":[{"id":"third","kind":"text","title":"Third","recommended":"done"}]}));
    assert_eq!(fyi["request"]["autoProceededAt"], 200_000, "{fyi}");
    assert_eq!(fyi["request"]["rounds"][2]["answers"]["third"], json!({"value":"done","source":"recommended"}));
    assert!(fyi["request"]["answer"].as_str().unwrap().contains("- Third [third]: done (recommended default)"));
}
