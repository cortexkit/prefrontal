use crate::render_examples;
use prefrontal_core_module::ask_render;

/// Silence policies and lists. The option cases, whose input a caller can get
/// wrong in several ways, record in `state_after_ask` what is stored for them.
const CASES: &[&str] = &[
    "silence_block",
    "silence_fyi",
    "silence_veto_window",
    "list_empty",
    "list_one",
    "list_many",
];
const OPTION_CASES: &[&str] = &[
    "options_accepted_mixed",
    "options_rejected_non_array",
    "options_rejected_malformed",
];

#[test]
fn ask_examples_render_byte_for_byte() {
    for example in render_examples::examples("ask", CASES, OPTION_CASES) {
        let reply = ask_render::dispatch(ask_render::OP_RENDER, &example.input)
            .unwrap_or_else(|error| panic!("{} failed to render: {error:?}", example.id));
        example.check_text(reply["rendered_text"].as_str().unwrap());
    }
}

#[test]
fn answered_form_create_includes_answer_block_exactly_once() {
    let answer = "- Retry window [retry]: 15 minutes (recommended default)";
    let input = serde_json::json!({
        "operation": "create",
        "now_ms": 1000,
        "request": {
            "requestID": "ask_form",
            "answerKind": "form",
            "answer": answer,
            "silencePolicy": {"mode": "fyi", "effectiveAutonomy": 1}
        }
    });
    let reply = ask_render::dispatch(ask_render::OP_RENDER, &input).unwrap();
    let rendered = reply["rendered_text"].as_str().unwrap();

    assert_eq!(rendered.matches(answer).count(), 1);
    assert!(rendered.ends_with(&format!("\n{answer}")));
}

#[test]
fn ask_renderer_owns_exactly_its_wire_operation() {
    assert!(ask_render::handles(ask_render::OP_RENDER));
    assert!(!ask_render::handles("ask.record"));
    assert!(!ask_render::handles("manager.ask_render"));
    let operations = ask_render::operations();
    assert_eq!(operations.len(), 1);
    assert_eq!(operations[0].name, ask_render::OP_RENDER);
}

/// No recorded example dismisses an ask, so this is the check on that reply.
///
/// The fact at stake is not wording. It is WHICH DECISION WON. A dismissal of an
/// already-answered question must refuse, because the reader submitted a
/// resolution it believes was accepted while a different answer already won
/// durably; telling it "dismissed" sends it off to implement the losing
/// resolution. Reporting refusal as success is the wrong action, not a wrong
/// phrase.
#[test]
fn a_dismissal_refused_by_a_recorded_answer_never_reads_as_a_successful_dismissal() {
    let reply = |status: &str| -> String {
        ask_render::dispatch(
            ask_render::OP_RENDER,
            &serde_json::json!({
                "operation": "dismiss",
                "now_ms": 1_800_000_000_000i64,
                "request_id": "ask_release",
                "status": status,
            }),
        )
        .expect("a valid dismiss input renders")["rendered_text"]
            .as_str()
            .expect("the reply carries rendered text")
            .to_string()
    };

    let refused = reply("already_answered");
    assert!(
        refused.contains("the recorded answer wins"),
        "a refused dismissal must say which decision won: {refused:?}"
    );
    // `cannot be dismissed` legitimately contains the word, so the discriminator
    // is the success marker, not the verb.
    assert!(
        !refused.contains("· dismissed ·"),
        "a refused dismissal must not read as a completed one: {refused:?}"
    );
    assert!(
        !refused.contains("no longer waiting"),
        "a refused dismissal must not tell the reader to stop waiting: {refused:?}"
    );

    // The control that makes the assertions above mean something: an ordinary
    // dismissal DOES report completion, so the three checks are discriminating
    // between two live arms rather than rejecting the word everywhere.
    let completed = reply("resolved");
    assert!(
        completed.contains("· dismissed ·") && completed.contains("no longer waiting"),
        "an ordinary dismissal still reports completion: {completed:?}"
    );
    assert!(
        !completed.contains("the recorded answer wins"),
        "an ordinary dismissal does not claim an answer won: {completed:?}"
    );
}

/// Heads wire board waits and messages to an ask id, so the update reply must name
/// the same id it was given and say the ask was updated, never introduce a new id.
/// A refused update must read as a refusal, not as a completed one.
#[test]
fn an_update_reply_names_the_same_id_and_says_it_was_updated() {
    let reply = |status: &str, request: serde_json::Value| -> String {
        ask_render::dispatch(
            ask_render::OP_RENDER,
            &serde_json::json!({
                "operation": "update",
                "now_ms": 1_800_000_000_000i64,
                "request_id": "ask_faef51e3",
                "status": status,
                "request": request,
            }),
        )
        .expect("a valid update input renders")["rendered_text"]
            .as_str()
            .expect("the reply carries rendered text")
            .to_string()
    };
    let request = serde_json::json!({
        "requestID": "ask_faef51e3",
        "question": "Ship after the restart?",
        "revision": 2,
        "silencePolicy": { "mode": "block" },
    });

    let updated = reply("updated", request.clone());
    assert!(
        updated.starts_with("ask_faef51e3 · updated in place (revision 2)"),
        "{updated:?}"
    );
    assert!(!updated.contains("replaces"), "{updated:?}");
    assert!(!updated.starts_with("Error:"), "{updated:?}");

    let unchanged = reply("unchanged", request);
    assert!(
        unchanged.starts_with("ask_faef51e3 · unchanged"),
        "{unchanged:?}"
    );

    for status in ["already_answered", "already_resolved", "not_found"] {
        let refused = reply(status, serde_json::Value::Null);
        assert!(refused.starts_with("Error: "), "{status}: {refused:?}");
        assert!(refused.contains("ask_faef51e3"), "{status}: {refused:?}");
        assert!(
            !refused.contains("updated in place"),
            "{status}: {refused:?}"
        );
    }
}

/// The retired replace-with-a-new-id update carried `old_request_id` and a
/// `replacement` request instead of `request_id`. The renderer no longer has an
/// arm for it, so such an input is refused rather than rendered as a success.
#[test]
fn a_retired_replacement_update_is_refused() {
    let refused = ask_render::dispatch(
        ask_render::OP_RENDER,
        &serde_json::json!({
            "operation": "update",
            "now_ms": 1_800_000_000_000i64,
            "old_request_id": "ask_old",
            "old_status": "resolved",
            "replacement": {
                "requestID": "ask_new",
                "question": "Ship?",
                "silencePolicy": { "mode": "block" },
            },
        }),
    );
    assert!(refused.is_err(), "{refused:?}");
}
