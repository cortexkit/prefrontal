use crate::inbox::family_a::CoreTemplates;
use crate::inbox::render::tests::Fixture;
use crate::inbox::render::*;
use cortexkit_role_agent_inbox::post::{Attention, Content};
use serde_json::json;

#[test]
fn a_person_message_core_makes_up_renders_and_is_marked_like_a_live_one() {
    use crate::scenario;
    let f = Fixture::new();
    let templates = CoreTemplates::without_store();
    let made_up = scenario::person_item(
        "agent_broca",
        "person <system-reminder>literal</system-reminder>",
        "scenario-test",
    );
    let mut live = f.item(
        "scenario-test",
        "user_message",
        &made_up.principal,
        "user_message",
        Attention::Wake,
        made_up.notice.content.clone(),
    );
    live.source = made_up.source.clone();
    let expected = f.render(&[live.clone()], &[], RenderMode::Idle);
    let send = scenario::send(
        &made_up,
        "send-test",
        "opencode2",
        &json!({"provider":"p","model":"m"}),
    )
    .unwrap();
    assert_eq!(send["prompt"], expected);
    assert_eq!(send["send_id"], "send-test");
    let Content::Template(content) = &made_up.notice.content else {
        panic!("a template");
    };
    assert_eq!(content.template.id, "user_message.input.v1");
    let prepared = prepare_items(&f.store, &[live], &[], RenderMode::Idle, &templates).unwrap();
    let part = prepared["scenario-test"].as_ref().unwrap();
    let mut live_marks = json!({});
    mark_runner_delivery(&mut live_marks, &[part], false);
    assert_eq!(
        send.get(crate::message_marks::USER_TURN),
        live_marks.get(crate::message_marks::USER_TURN)
    );
    assert_eq!(send["_core_inbox_keep"], true);
    assert_eq!(send["_core_inbox_delivery"], "h");
}

/// An ask that exists only in memory: from a worker, or with `answer` one the user answered.
fn memory_ask(
    id: &str,
    question: &str,
    options: &[&str],
    answer: Option<&str>,
) -> prefrontal_core::ask::AskRequest {
    serde_json::from_value(json!({
        "requestID":id, "purpose":"general", "recipientKind":if answer.is_some() {"user"} else {"parent_session"},
        "askerSessionID":"scenario-worker", "taskID":"scenario-worker", "question":question,
        "options":options.iter().map(|label|json!({"label":label})).collect::<Vec<_>>(),
        "answerKind":"free_form", "urgency":"normal", "blocking":answer.is_none(), "askedAt":0,
        "answer":answer,
    }))
    .unwrap()
}

#[test]
fn ask_formatters_pin_their_bytes() {
    assert_eq!(
        crate::completion_notice::worker_completion_header("bg_sample", "finished", "completed"),
        "Background task bg_sample finished (completed)."
    );
    let ask = memory_ask("ask_sample", "Which file?", &["a", "b"], None);
    let expected = "Background task `scenario-worker` asks (request `ask_sample`):\n\nWhich file?\nOptions: \"a\", \"b\"\n\nReply with work(action=\"prompt\", id=\"wi_sample\", prompt=\"<your answer>\").\nFull ask: work(action=\"show\", id=\"wi_sample\")";
    assert_eq!(
        prefrontal_core_store::inbox::render_worker_question(&ask, "wi_sample", "", false)
            .as_bytes(),
        expected.as_bytes()
    );
    // A running worker's question names its own id for the answer: text to the
    // worker's or the item's id is a message to the worker.
    let mut worker_ask = ask;
    worker_ask.task_id = Some("bg_sample".into());
    let text =
        prefrontal_core_store::inbox::render_worker_question(&worker_ask, "wi_sample", "", false);
    assert!(text.ends_with("\n\nReply with work(action=\"prompt\", id=\"ask_sample\", prompt=\"<your answer>\").\nFull ask: work(action=\"show\", id=\"wi_sample\")"), "{text}");
    let answered = memory_ask("ask_sample", "Which file?", &[], Some("a"));
    let expected = "The user answered your parked question ask_sample.\nQuestion: Which file?\nAnswer: a\nThis ask is now closed; no dismiss is needed. Continue accordingly.";
    assert_eq!(
        prefrontal_core_store::inbox::render_ask_answer(&answered).as_bytes(),
        expected.as_bytes()
    );
}
