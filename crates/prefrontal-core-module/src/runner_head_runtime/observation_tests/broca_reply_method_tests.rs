use super::*;
use crate::llm_runner_consumer::{parse_envelope, parse_subscription_event};
use crate::subscription_hub::{HeadSubscriptionStream, SubscriptionConsumer};
use cortexkit_role_llm_runner::{capabilities, reply_method::ReplyMethod};

macro_rules! vector {
    ($name:literal) => {
        include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../test-vectors/broca-reader-checks/reply-method-v1/",
            $name
        ))
    };
}

const RUN: &str = "run-sid-wuYtfOwI5Zqv19sQg1vdH6";

#[test]
fn closing_word_depends_on_the_tool_and_its_own_capability() {
    use crate::fetch_plan::plan::{
        build_plan, say_turn_end_word, ComposedTool, PlanItem, PlanSpec, ToolItem, CORE_PROVIDER,
    };

    let describe = check_runner_head_describe(
        "broca",
        Ok(parse_envelope("role.describe", vector!("role.describe.reply.json")).unwrap()),
    )
    .unwrap();
    let plan = |describe: &Value, offers_say: bool| {
        let mut spec = PlanSpec {
            runner_capabilities: runner_capabilities(describe),
            ..PlanSpec::default()
        };
        if offers_say {
            spec.tool_items.push(ToolItem {
                item: PlanItem::new(CORE_PROVIDER, "head", json!({})),
                tools: vec![ComposedTool::new("say", &[])],
            });
        }
        spec.system_text_items
            .push(PlanItem::new(CORE_PROVIDER, "head", json!({})));
        spec.turn_end_word = say_turn_end_word(&spec);
        build_plan(&spec).unwrap().value
    };

    let with_say = plan(&describe, true);
    assert_eq!(with_say["turn_end_word"], "sent");
    assert!(with_say.get("reply_method").is_none());
    assert!(plan(&describe, false).get("turn_end_word").is_none());

    let without_group = |group: &str| {
        let mut raw = describe.clone();
        raw["capabilities"]
            .as_array_mut()
            .unwrap()
            .retain(|value| value != group);
        raw
    };
    assert_eq!(
        plan(&without_group(capabilities::REPLY_METHOD), true),
        with_say
    );
    assert!(plan(&without_group(capabilities::TURN_END_WORD), true)
        .get("turn_end_word")
        .is_none());
}

#[tokio::test]
async fn head_reconciliation_uses_run_state_not_reply_method() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store, scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    for (bytes, method, busy) in [
        (
            &vector!("session.head.say.reply.json")[..],
            Some(ReplyMethod::Say),
            true,
        ),
        (
            &vector!("session.head.text.reply.json")[..],
            Some(ReplyMethod::Text),
            true,
        ),
        (&vector!("session.head.cleared.reply.json")[..], None, false),
    ] {
        let raw: Value = parse_envelope("session.head", bytes).unwrap();
        let head = observation_port::HeadReading::decode(raw.clone()).unwrap();
        assert_eq!(head.meta.last_run_reply_method, method);
        assert!(head.position.is_some());
        *port.head_response.lock().unwrap() = Ok(raw);
        let activity = subscription.reconcile_activity().await.unwrap();
        assert_eq!(activity.busy, Some(busy));
        assert_eq!(activity.current_run.as_deref(), busy.then_some(RUN));
    }
}

#[tokio::test]
async fn head_live_controls_advance_the_cursor_without_changing_activity() {
    let (scratch, store, binding) = fixture();
    let rt = runtime(store, scratch.path());
    let (port, _) = port();
    let subscription = chat_subscription(&rt, &binding, &port);
    let frames = std::str::from_utf8(vector!("session.subscribe.live.frames.jsonl")).unwrap();
    let mut changes = 0;
    for bytes in frames.lines() {
        let frame: cortexkit_role_llm_runner::subscribe::SubscribeEvent =
            serde_json::from_str(bytes).unwrap();
        let seq = frame.body["seq"].as_u64().unwrap();
        let cursor = frame.cursor.clone().map(Value::Object);
        let change = frame
            .body
            .get("event")
            .is_some_and(|event| event["type"] == "reply_method_changed");
        let before = subscription.observation.lock().unwrap().latest.clone();
        subscription
            .ingest(frame)
            .await
            .unwrap_or_else(|error| panic!("#{seq}: {error}"));
        let after = subscription.observation.lock().unwrap().latest.clone();
        if cursor.is_some() {
            assert_eq!(after.cursor, cursor, "#{seq}");
        }
        if change {
            changes += 1;
            assert_eq!(before.busy, Some(true), "#{seq}");
            assert_eq!(before.current_run.as_deref(), Some(RUN), "#{seq}");
            assert_eq!(
                after,
                prefrontal_core_store::runner_head::RunnerHeadObservation { cursor, ..before },
                "#{seq}"
            );
        }
    }
    let observation = subscription.observation.lock().unwrap();
    assert_eq!(changes, 2);
    assert_eq!(observation.latest.last_finished_run.as_deref(), Some(RUN));
    assert_eq!(observation.latest.busy, Some(false));
    assert!(subscription
        .unknown_control_kinds
        .lock()
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn worker_liveness_keeps_the_same_run_across_apply_and_clear() {
    use prefrontal_base::work_run_state::parse_llm_runner_run_state;

    const SESSION: &str = "broca-reply-method-worker";
    const TASK: &str = "bg_scope_refusal";
    let scratch = prefrontal_core_store::ScratchDir::new("broca-reply-method-worker");
    let store = crate::test_support::runner::store_with_broca_task(&scratch, SESSION);
    let rt = runtime(store.clone(), scratch.path());
    let frames = std::str::from_utf8(vector!("session.subscribe.live.frames.jsonl")).unwrap();
    for (line, bytes) in frames.lines().enumerate() {
        let seq = line + 2;
        let event = parse_subscription_event(SESSION, bytes.as_bytes(), false).unwrap();
        // The worker hub routes display frames separately from durable controls.
        if event.cursor.is_none() {
            if let Some(display) = event.display {
                rt.consume_display(SESSION, display);
            }
            continue;
        }
        rt.reconcile_run(SESSION, &event).await;
        if matches!(seq, 2 | 16 | 27 | 32) {
            let task = store.get_task(TASK).unwrap().unwrap();
            let state = parse_llm_runner_run_state(&task);
            assert_eq!(state.latest_run_id.as_deref(), Some(RUN), "#{seq}");
            assert_eq!(
                state.active_run_id.as_deref(),
                (seq != 32).then_some(RUN),
                "#{seq}"
            );
            assert_eq!(
                state.control_terminal_run_id.as_deref(),
                (seq == 32).then_some(RUN),
                "#{seq}"
            );
        }
    }
}
