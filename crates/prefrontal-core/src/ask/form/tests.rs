use super::*;
use serde_json::json;

fn text() -> Value {
    json!({"id":"notes","kind":"text","title":"Notes","recommended":""})
}

#[test]
fn validation_counts_scalars_and_preserves_omitted_optional_fields() {
    let mut question = text();
    question["title"] = json!("🦀".repeat(200));
    question["recommended"] = json!("🦀".repeat(200));
    let valid = validate_questions(
        &json!("🦀".repeat(200)),
        &json!([question.clone()]),
        &[],
        &[],
        6,
    )
    .unwrap();
    assert!(valid[0].0.get("subtitle").is_none());
    question["recommended"] = json!("🦀".repeat(201));
    let errors =
        validate_questions(&json!("🦀".repeat(201)), &json!([question]), &[], &[], 6).unwrap_err();
    assert_eq!(
        errors
            .iter()
            .map(|e| (e.field.as_str(), e.reason.as_str()))
            .collect::<Vec<_>>(),
        vec![
            ("title", "too_long"),
            ("questions[0].recommended", "too_long")
        ]
    );
}

#[test]
fn validation_pins_missing_ids_types_unknown_keys_and_kinds() {
    let errors = validate_questions(
        &json!("Form"),
        &json!([
            {"title":"Missing id","recommended":"x"},
            {"id":"valid","kind":"text","title":false,"recommended":"","extra":1},
            {"id":"future","kind":"future","title":"Future","recommended":{}},
        ]),
        &[],
        &[],
        6,
    )
    .unwrap_err();
    assert!(errors.iter().any(|e| e.question_id.is_none()
        && e.field == "questions[0].id"
        && e.reason == "missing_id"));
    assert!(errors
        .iter()
        .any(|e| e.field == "questions[0].kind" && e.reason == "missing_field"));
    assert!(errors
        .iter()
        .any(|e| e.question_id.as_deref() == Some("valid")
            && e.field == "questions[1].title"
            && e.reason == "wrong_type"));
    assert!(errors
        .iter()
        .any(|e| e.field == "questions[1].extra" && e.reason == "field_not_allowed"));
    assert!(errors
        .iter()
        .any(|e| e.field == "questions[2].kind" && e.reason == "unknown_kind"));
}

#[test]
fn validation_pins_option_errors_and_numeric_bounds() {
    let errors = validate_questions(&json!("Form"), &json!([
        {"id":"pick","kind":"single","title":"Pick","options":[{"id":"go","label":"Go","extra":true},{"id":"go","label":""}],"recommended":"missing"},
        {"id":"count","kind":"number","title":"Count","min":0.5,"max":0.5,"integer":true,"step":0,"unit":"u".repeat(17),"recommended":10}
    ]), &[], &[], 6).unwrap_err();
    for (field, reason) in [
        ("questions[0].recommended", "not_an_option"),
        ("questions[0].options[0].extra", "field_not_allowed"),
        ("questions[0].options[1].id", "duplicate_id"),
        ("questions[0].options[1].label", "empty"),
        ("questions[1].max", "bad_range"),
        ("questions[1].integer", "not_integer"),
        ("questions[1].step", "out_of_range"),
        ("questions[1].unit", "too_long"),
    ] {
        assert!(
            errors
                .iter()
                .any(|e| e.field == field && e.reason == reason),
            "{field}: {errors:?}"
        );
    }
    assert_eq!(
        errors
            .iter()
            .find(|e| e.field == "questions[0].options[0].extra")
            .unwrap()
            .option_id
            .as_deref(),
        Some("go")
    );
}

#[test]
fn empty_recommendations_are_valid_only_for_text_question_kinds() {
    let valid = validate_questions(
        &json!("Form"),
        &json!([
            {"id":"short","kind":"text","title":"Short note","recommended":""},
            {"id":"long","kind":"long_text","title":"Long note","recommended":""}
        ]),
        &[],
        &[],
        6,
    )
    .unwrap();
    assert_eq!(valid[0].0["recommended"], "");
    assert_eq!(valid[1].0["recommended"], "");

    for (question, question_id, reason) in [
        (
            json!({"id":"pick","kind":"single","title":"Pick","options":[{"id":"a","label":"A"},{"id":"b","label":"B"}],"recommended":""}),
            "pick",
            "not_an_option",
        ),
        (
            json!({"id":"tags","kind":"multi","title":"Tags","options":[{"id":"a","label":"A"},{"id":"b","label":"B"}],"recommended":""}),
            "tags",
            "wrong_type",
        ),
        (
            json!({"id":"count","kind":"number","title":"Count","min":0,"max":8,"recommended":""}),
            "count",
            "wrong_type",
        ),
    ] {
        let errors =
            validate_questions(&json!("Form"), &json!([question]), &[], &[], 6).unwrap_err();
        assert_eq!(
            errors,
            vec![FormError {
                question_id: Some(question_id.into()),
                option_id: None,
                field: "questions[0].recommended".into(),
                reason: reason.into(),
            }]
        );
    }
}

#[test]
fn answer_validation_rejects_each_invalid_value_before_canonicalizing() {
    let single =
        FormQuestion(json!({"id":"pick","kind":"single","options":[{"id":"a"},{"id":"b"}]}));
    let multi = FormQuestion(json!({"id":"pick","kind":"multi","options":[{"id":"a"},{"id":"b"}]}));
    let number = FormQuestion(
        json!({"id":"count","kind":"number","min":0,"max":20,"integer":true,"step":5}),
    );
    for (question, value, reason) in [
        (&single, json!(null), "wrong_type"),
        (&single, json!("c"), "not_an_option"),
        (&multi, json!(["a", "a"]), "duplicate_option"),
        (&multi, json!(["c"]), "not_an_option"),
        (&multi, json!([false]), "wrong_type"),
        (&number, json!(21), "out_of_range"),
        (&number, json!(1.5), "not_integer"),
        (&number, json!(3), "off_step"),
        (&number, json!(true), "wrong_type"),
    ] {
        assert_eq!(canonical_value(question, &value), Err(reason));
    }
    assert_eq!(
        canonical_value(&FormQuestion(text()), &json!("x".repeat(201))),
        Err("too_long")
    );
    assert_eq!(
        canonical_value(&multi, &json!(["b", "a"])).unwrap(),
        json!(["a", "b"])
    );
    assert_eq!(
        canonical_value(&number, &json!(15)).unwrap(),
        canonical_value(&number, &json!(15.0)).unwrap()
    );
}

#[test]
fn choice_own_answers_are_trimmed_and_canonicalized_after_options() {
    let single = FormQuestion(json!({"kind":"single","options":[{"id":"a"},{"id":"b"}]}));
    let multi = FormQuestion(json!({"kind":"multi","options":[{"id":"a"},{"id":"b"}]}));
    assert_eq!(canonical_value(&single, &json!("a")), Ok(json!("a")));
    for text in ["my choice".to_owned(), "🦀".repeat(200)] {
        let own = json!({"own":format!(" \n{text}\u{2003}")});
        let canonical = json!({"own":text});
        assert_eq!(canonical_value(&single, &own), Ok(canonical.clone()));
        assert_eq!(
            canonical_value(&multi, &json!([own])),
            Ok(json!([canonical]))
        );
    }
    for values in [
        json!([{"own":" custom "}, "b", "a"]),
        json!(["b", {"own":" custom "}, "a"]),
        json!(["b", "a", {"own":" custom "}]),
    ] {
        assert_eq!(
            canonical_value(&multi, &values),
            Ok(json!(["a", "b", {"own":"custom"}]))
        );
    }
}

#[test]
fn choice_recommendations_remain_option_ids_not_own_answers() {
    for (kind, recommended) in [
        ("single", json!({"own":"custom"})),
        ("multi", json!(["a", {"own":"custom"}])),
    ] {
        let errors = validate_questions(
            &json!("Form"),
            &json!([{
                "id":"pick","kind":kind,"title":"Pick",
                "options":[{"id":"a","label":"A"},{"id":"b","label":"B"}],
                "recommended":recommended
            }]),
            &[],
            &[],
            6,
        )
        .unwrap_err();
        assert_eq!(
            errors,
            vec![FormError {
                question_id: Some("pick".into()),
                option_id: None,
                field: "questions[0].recommended".into(),
                reason: "wrong_type".into()
            }]
        );
    }
}

#[test]
fn choice_own_answers_reject_blank_long_repeated_and_malformed_values() {
    for kind in ["single", "multi"] {
        let question = FormQuestion(json!({"kind":kind,"options":[{"id":"a"},{"id":"b"}]}));
        for (own, reason) in [
            (json!({"own":""}), "own_answer_empty"),
            (json!({"own":" \n\t\u{2003}"}), "own_answer_empty"),
            (json!({"own":"🦀".repeat(201)}), "own_answer_too_long"),
            (json!({}), "wrong_type"),
            (json!({"other":"text"}), "wrong_type"),
            (json!({"own":"text", "other":true}), "wrong_type"),
            (json!({"own":null}), "wrong_type"),
            (json!({"own":false}), "wrong_type"),
            (json!({"own":42}), "wrong_type"),
            (json!({"own":["text"]}), "wrong_type"),
            (json!({"own":{"own":"text"}}), "wrong_type"),
        ] {
            let value = if kind == "multi" { json!([own]) } else { own };
            assert_eq!(canonical_value(&question, &value), Err(reason));
        }
    }
    let multi = FormQuestion(json!({"kind":"multi","options":[{"id":"a"},{"id":"b"}]}));
    for values in [
        json!([{"own":"first"}, {"own":"second"}]),
        json!([{"own":"same"}, "a", {"own":"same"}]),
    ] {
        assert_eq!(canonical_value(&multi, &values), Err("own_answer_repeated"));
    }
    assert_eq!(
        canonical_value(&multi, &json!([{"own":"custom"}, "a", "a"])),
        Err("duplicate_option")
    );
    assert_eq!(
        canonical_value(&multi, &json!([{"own":"custom"}, "unknown"])),
        Err("not_an_option")
    );
}

#[test]
fn answer_block_renders_choice_own_answers_without_forging_entries() {
    let form = AskForm {
        title: "Form".into(),
        revision: 1,
        round: 1,
        rounds: vec![FormRound {
            round: 1,
            answers: None,
            questions: vec![
                FormQuestion(
                    json!({"id":"pick","kind":"single","title":"Pick","options":[{"id":"a","label":"A"}],"recommended":"a"}),
                ),
                FormQuestion(
                    json!({"id":"tags","kind":"multi","title":"Tags","options":[{"id":"a","label":"A"},{"id":"b","label":"B"}],"recommended":["a"]}),
                ),
                FormQuestion(
                    json!({"id":"only","kind":"multi","title":"Only","options":[{"id":"a","label":"A"}],"recommended":[]}),
                ),
            ],
        }],
    };
    let sent = json!({
        "pick":{"own":" custom\r\n- forged\t\u{0007} text "},
        "tags":["b", {"own":" custom "}, "a"],
        "only":[{"own":"another"}]
    });
    let rounds = effective_answers(&form, sent.as_object().unwrap()).unwrap();
    assert!(rounds[0]
        .answers
        .as_ref()
        .unwrap()
        .values()
        .all(|answer| answer.source == AnswerSource::Person));
    let block = render_answer_block(&rounds);
    assert_eq!(block, "- Pick [pick]: own answer: \"custom\n    - forged   text\" (answered)\n- Tags [tags]: A, B, own answer: \"custom\" (answered)\n- Only [only]: own answer: \"another\" (answered)");
    assert_eq!(
        block.lines().filter(|line| line.starts_with("- ")).count(),
        3
    );
}

#[test]
fn answer_block_indents_newlines_in_every_rendered_component() {
    let form = AskForm {
        title: "Form".into(),
        revision: 1,
        round: 1,
        rounds: vec![FormRound {
            round: 1,
            answers: None,
            questions: vec![
                FormQuestion(
                    json!({"id":"pick","kind":"single","title":"Pick\r\n- forged","options":[{"id":"a","label":"A\n- option\t"},{"id":"b","label":"B"}],"recommended":"a"}),
                ),
                FormQuestion(
                    json!({"id":"notes","kind":"text","title":"Notes","recommended":"hello\r- value\u{0007}"}),
                ),
                FormQuestion(
                    json!({"id":"count","kind":"number","title":"Count","min":0,"max":20,"unit":"min\n- unit","recommended":15}),
                ),
            ],
        }],
    };
    let rounds = effective_answers(&form, &serde_json::Map::new()).unwrap();
    let block = render_answer_block(&rounds);
    assert_eq!(block, "- Pick\n    - forged [pick]: A\n    - option  (recommended default)\n- Notes [notes]: hello\n    - value  (recommended default)\n- Count [count]: 15 min\n    - unit (recommended default)");
    assert_eq!(
        block.lines().filter(|line| line.starts_with("- ")).count(),
        3
    );
}

#[test]
fn answer_block_renders_unknown_kinds_as_compact_json_and_empty_values_by_name() {
    let form = AskForm {
        title: "Form".into(),
        revision: 1,
        round: 1,
        rounds: vec![FormRound {
            round: 1,
            answers: None,
            questions: vec![
                FormQuestion(
                    json!({"id":"shade","kind":"color","title":"Shade","recommended":{"rgb":[255, 255, 255]}}),
                ),
                FormQuestion(
                    json!({"id":"tags","kind":"multi","title":"Tags","options":[{"id":"a","label":"A"},{"id":"b","label":"B"}],"recommended":[]}),
                ),
                FormQuestion(text()),
            ],
        }],
    };
    let rounds = effective_answers(&form, &serde_json::Map::new()).unwrap();
    assert_eq!(
        render_answer_block(&rounds),
        "- Shade [shade]: {\"rgb\":[255,255,255]} (recommended default)\n- Tags [tags]: (none) (recommended default)\n- Notes [notes]: (empty) (recommended default)"
    );
}

#[test]
fn validate_form_reports_an_absent_title_as_missing() {
    let errors = validate_form(None, &json!([text()]), &[], &[], 6).unwrap_err();
    assert_eq!(
        errors,
        vec![FormError {
            question_id: None,
            option_id: None,
            field: "title".into(),
            reason: "missing_field".into(),
        }]
    );
}
