use crate::inbox::family_a::CoreTemplates;
use crate::inbox::render::tests::Fixture;
use crate::inbox::render::*;
use cortexkit_role_agent_inbox::post::{Attention, Content};
use serde_json::json;

#[test]
fn scenario_probe_synthetic_sends_use_live_rendering_and_delivery_marks() {
    use crate::scenario::{self, Deliver};
    let f = Fixture::new();
    let templates = CoreTemplates::without_store();
    for (kind, fields, family, template, delivery) in [
        (
            "person",
            json!({"text":"person <system-reminder>literal</system-reminder>"}),
            "user_message",
            "user_message.input.v1",
            "h",
        ),
        (
            "worker_result",
            json!({"title":"Check files","outcome":"completed","summary":"All checked."}),
            "worker_completion",
            prefrontal_core_store::inbox::WORKER_COMPLETION_TEMPLATE,
            "r",
        ),
        (
            "worker_question",
            json!({"title":"Check files","question":"Which file?","options":["a","b"]}),
            "ask_wake",
            "ask_wake.question.v1",
            "h",
        ),
        (
            "reminder",
            json!({"text":"Remember the check."}),
            "parent_question_reminder",
            "parent_question_reminder.reminder.v1",
            "h",
        ),
        (
            "ask_answer",
            json!({"question":"Which file?","answer":"a"}),
            "user_answer",
            "user_answer.answer.v1",
            "h",
        ),
    ] {
        let request =
            Deliver::decode(json!({"agent_id":"agent_broca","kind":kind,"fields":fields})).unwrap();
        let scenario_item = scenario::item(&request, "scenario-test").unwrap();
        assert_eq!(scenario_item.family, family);
        let mut live = f.item(
            "scenario-test",
            family,
            &scenario_item.principal,
            family,
            Attention::Wake,
            scenario_item.notice.content.clone(),
        );
        live.source = scenario_item.source.clone();
        let expected = f.render(&[live.clone()], &[], RenderMode::Idle);
        let send = scenario::send(
            &request,
            &scenario_item,
            "send-test",
            "opencode2",
            &json!({"provider":"p","model":"m"}),
        )
        .unwrap();
        assert_eq!(send["prompt"], expected, "{kind}");
        assert_eq!(send["send_id"], "send-test");
        let Content::Template(content) = &scenario_item.notice.content else {
            panic!("{kind}");
        };
        assert_eq!(content.template.id, template);
        let prepared = prepare_items(&f.store, &[live], &[], RenderMode::Idle, &templates).unwrap();
        let part = prepared["scenario-test"].as_ref().unwrap();
        let mut live_marks = json!({});
        mark_runner_delivery(&mut live_marks, &[part], false);
        assert_eq!(
            send.get(crate::message_marks::USER_TURN),
            live_marks.get(crate::message_marks::USER_TURN),
            "{kind}"
        );
        assert_eq!(
            send["_core_inbox_keep"] == true,
            matches!(kind, "person" | "ask_answer")
        );
        assert_eq!(send["_core_inbox_delivery"], delivery, "{kind}");
    }
}

#[test]
fn scenario_probe_shared_ask_formatters_pin_pre_refactor_live_bytes() {
    assert_eq!(
        crate::completion_notice::worker_completion_header("bg_sample", "finished", "completed"),
        "Background task bg_sample finished (completed)."
    );
    let ask =
        crate::scenario::memory_ask("ask_sample", "Which file?", &["a".into(), "b".into()], None);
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
    let answered = crate::scenario::memory_ask("ask_sample", "Which file?", &[], Some("a"));
    let expected = "The user answered your parked question ask_sample.\nQuestion: Which file?\nAnswer: a\nThis ask is now closed; no dismiss is needed. Continue accordingly.";
    assert_eq!(
        prefrontal_core_store::inbox::render_ask_answer(&answered).as_bytes(),
        expected.as_bytes()
    );
}
