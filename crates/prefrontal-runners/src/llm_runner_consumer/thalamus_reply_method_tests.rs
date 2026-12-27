use super::{
    contract_read_reply, decode_head_reply, first_skipped_display_event,
    mode3_capability_advertised, parse_envelope, parse_subscription_event, LlmRunnerDisplayEvent,
    LlmRunnerSubscriptionEvent,
};
use cortexkit_role_llm_runner::{
    capabilities::REPLY_METHOD,
    describe::{check_describe, RoleDescribe},
    display::DisplayPage,
    live::LiveEvent,
    plan_view::PlanView,
    read::{HeadMeta, ReadPage},
    reply_method::ReplyMethod::{self, Say, Text},
    subscribe::SubscribeEvent,
};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};
use std::path::Path;

const ROOT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/thalamus-reader-checks/reply-method-v1"
);
const HOSTS: [&str; 3] = ["claude-code", "opencode2", "pi"];

fn capture(name: &str) -> Value {
    let bytes =
        std::fs::read(Path::new(ROOT).join(name)).unwrap_or_else(|error| panic!("{name}: {error}"));
    serde_json::from_slice(&bytes).unwrap_or_else(|error| panic!("{name}: {error}"))
}

// Thalamus captured the answer rather than its RPC wrapper. Restore only the
// wrapper, not any members within the answer.
fn reply<T: DeserializeOwned>(method: &str, name: &str, answer: &Value) -> T {
    parse_envelope(
        method,
        &serde_json::to_vec(&json!({"result": answer})).unwrap(),
    )
    .unwrap_or_else(|error| panic!("{name}: {error}"))
}

#[test]
fn describe_only_adds_the_reply_method_group() {
    for host in HOSTS {
        let [legacy, mut enabled] = ["-legacy", ""].map(|suffix| {
            let name = format!("{host}-role-describe{suffix}.json");
            let raw = capture(&name);
            let typed: RoleDescribe = reply("role.describe", &name, &raw);
            let value: Value = reply("role.describe", &name, &raw);
            let checked =
                check_describe(&value).unwrap_or_else(|error| panic!("{name}: {error:?}"));
            let declares = suffix.is_empty();
            assert_eq!(typed.declares(REPLY_METHOD), declares, "{name}");
            assert_eq!(checked.declares(REPLY_METHOD), declares, "{name}");
            assert_eq!(
                crate::runner_head::declares_group(&value, REPLY_METHOD),
                declares,
                "{name}"
            );
            assert_eq!(
                mode3_capability_advertised(&value, REPLY_METHOD),
                declares,
                "{name}"
            );
            value
        });
        let groups = enabled["capabilities"].as_array_mut().unwrap();
        assert_eq!(
            groups.iter().filter(|group| *group == REPLY_METHOD).count(),
            1,
            "{host}"
        );
        groups.retain(|group| group != REPLY_METHOD);
        assert_eq!(enabled, legacy, "{host}: other declarations changed");
    }
}

#[test]
fn plan_views_keep_the_applied_method_when_a_plan_is_pending() {
    for host in HOSTS {
        let [legacy, enabled] = ["-legacy", ""].map(|suffix| {
            let name = format!("{host}-plan-view-applied{suffix}.json");
            let view: PlanView = reply("session.plan_view", &name, &capture(&name));
            assert_eq!(
                view.reply_method,
                suffix.is_empty().then_some(Say),
                "{name}"
            );
            assert!(view.pending.is_none(), "{name}");
            serde_json::to_value(view).unwrap()
        });
        let mut enabled = enabled.as_object().unwrap().clone();
        enabled.remove("reply_method");
        assert_eq!(Value::Object(enabled), legacy, "{host}");
    }

    for name in [
        "claude-code-plan-view-pending.json",
        "opencode2-plan-view-pending.json",
        "opencode2-mid-run-plan-pending.json",
        "pi-plan-view-pending.json",
    ] {
        let view: PlanView = reply("session.plan_view", name, &capture(name));
        assert_eq!(view.reply_method, Some(Say), "{name}");
        assert_eq!(view.generation, 0, "{name}");
        assert_eq!(view.pending.unwrap().generation, 1, "{name}");
    }
}

fn head(name: &str, raw: &Value, method: Option<ReplyMethod>, state: &str) -> Value {
    let decoded = decode_head_reply(reply("session.head", name, raw))
        .unwrap_or_else(|error| panic!("{name}: {error}"));
    assert_eq!(&decoded, raw, "{name}: raw head lost members");
    let typed: HeadMeta = reply("session.head", name, raw);
    assert_eq!(typed.last_run_reply_method, method, "{name}");
    assert_eq!(decoded["last_run_state"]["state"], state, "{name}");
    decoded
}

#[test]
fn heads_keep_the_method_at_the_head_cursor() {
    for host in HOSTS {
        for (phase, state) in [("", "active"), ("-ended", "completed")] {
            let [legacy, enabled] = ["-legacy", ""].map(|suffix| {
                let name = format!("{host}-head{phase}{suffix}.json");
                let mut value = head(
                    &name,
                    &capture(&name),
                    suffix.is_empty().then_some(Text),
                    state,
                );
                let fields = value.as_object_mut().unwrap();
                fields.remove("incarnation");
                fields.remove("last_run_reply_method");
                value
            });
            assert_eq!(enabled, legacy, "{host}-head{phase}");
        }
    }
    for (name, method, state) in [
        ("opencode2-head-gap-after-apply.json", Some(Text), "active"),
        (
            "opencode2-head-gap-after-restart-clear.json",
            None,
            "active",
        ),
        ("opencode2-mid-run-head-ended.json", None, "completed"),
    ] {
        head(name, &capture(name), method, state);
    }
}

fn read(name: &str, expected: &[(usize, ReplyMethod)]) -> Value {
    let raw = capture(name);
    let value = reply("session.read", name, &raw);
    let page = contract_read_reply(value).unwrap_or_else(|error| panic!("{name}: {error}"));
    let typed: ReadPage = reply("session.read", name, &raw);
    let stamps: Vec<_> = typed
        .messages
        .iter()
        .enumerate()
        .filter_map(|(i, row)| row.reply_method.map(|method| (i, method)))
        .collect();
    assert_eq!(stamps, expected, "{name}");
    assert_eq!(page.messages.len(), typed.messages.len(), "{name}");
    for (row, entry) in page.messages.iter().zip(&typed.messages) {
        assert_eq!(row.mid.as_deref(), Some(entry.mid.as_str()), "{name}");
        assert_eq!(row.ordinal, entry.ordinal, "{name}");
    }
    if !expected.is_empty() {
        // The ordinary transcript projection does not use this display metadata.
        let mut plain = raw.clone();
        for message in plain["messages"].as_array_mut().unwrap() {
            message.as_object_mut().unwrap().remove("reply_method");
        }
        assert_eq!(page, contract_read_reply(plain).unwrap(), "{name}");
    }
    raw
}

#[test]
fn plain_and_opt_in_read_pages_decode() {
    for host in HOSTS {
        let [legacy, enabled] = ["-legacy", ""].map(|suffix| {
            let mut value = read(&format!("{host}-read-plain{suffix}.json"), &[]);
            value.as_object_mut().unwrap().remove("incarnation");
            value
        });
        assert_eq!(enabled, legacy, "{host}");
        read(&format!("{host}-read-opt-in.json"), &[(1, Say), (4, Text)]);
    }
    read("opencode2-mid-run-read-plain.json", &[]);
    read("opencode2-mid-run-read-opt-in.json", &[(1, Say), (2, Text)]);
    read(
        "claude-code-mid-run-read-opt-in.json",
        &[(1, Say), (4, Text), (6, Say)],
    );
}

#[test]
fn native_read_replays_keep_user_and_assistant_prose() {
    fn assert_prose(name: &str, expected: &[(&str, &str)]) {
        let page = contract_read_reply(capture(name)).unwrap();
        let snapshot = super::read_snapshot_from_page(page);
        let prose: Vec<_> = snapshot
            .messages
            .iter()
            .flat_map(|row| {
                row.parts.iter().filter_map(move |part| match part {
                    super::CanonicalPart::Text { text } => Some((row.role.as_str(), text.as_str())),
                    _ => None,
                })
            })
            .collect();
        assert_eq!(prose, expected, "{name}");
    }

    let pi = [
        ("user", "Please summarize this."),
        ("assistant", "I am checking the report."),
        ("user", "Focus on the results."),
        ("assistant", "The results are ready."),
        ("assistant", "An earlier unstamped answer."),
    ];
    let mut opencode2 = pi.to_vec();
    opencode2.push(("user", "first prompt"));
    for (host, expected) in [("pi", pi.as_slice()), ("opencode2", opencode2.as_slice())] {
        for variant in ["plain-legacy", "plain", "opt-in"] {
            assert_prose(&format!("{host}-read-{variant}.json"), expected);
        }
    }
    for variant in ["plain", "opt-in"] {
        assert_prose(
            &format!("opencode2-mid-run-read-{variant}.json"),
            &[
                ("user", "first prompt"),
                ("assistant", "second-model-reply"),
                ("assistant", "third-model-reply"),
                ("assistant", "final words after clear"),
            ],
        );
    }
}

fn display(name: &str, expected: &[(usize, ReplyMethod)]) -> Value {
    let raw = capture(name);
    let value: Value = reply("session.history", name, &raw);
    let page: DisplayPage = reply("session.history", name, &value);
    let stamps: Vec<_> = page
        .messages
        .iter()
        .enumerate()
        .filter_map(|(i, entry)| entry.row.reply_method.map(|method| (i, method)))
        .collect();
    assert_eq!(stamps, expected, "{name}");
    value
}

#[test]
fn history_display_keeps_the_stamp_on_each_message() {
    for host in HOSTS {
        let mut legacy = display(&format!("{host}-display-legacy.json"), &[]);
        let mut enabled = display(&format!("{host}-display.json"), &[(1, Say), (4, Text)]);
        for page in [&mut legacy, &mut enabled] {
            page.as_object_mut().unwrap().remove("incarnation");
            for entry in page["messages"].as_array_mut().unwrap() {
                entry["row"].as_object_mut().unwrap().remove("reply_method");
            }
        }
        assert_eq!(enabled, legacy, "{host}");
    }
    display(
        "opencode2-mid-run-history-display.json",
        &[(1, Say), (2, Text)],
    );
}

fn stream(
    name: &str,
    frames: &Value,
    starts: &[Option<ReplyMethod>],
    changes: &[(u64, Option<ReplyMethod>)],
) -> Vec<LlmRunnerSubscriptionEvent> {
    let mut actual_starts = Vec::new();
    let mut actual_changes = Vec::new();
    let mut decoded = Vec::new();
    for frame in frames.as_array().unwrap() {
        let seq = frame["seq"].as_u64().unwrap();
        let bytes = serde_json::to_vec(frame).unwrap();
        let wire: SubscribeEvent =
            serde_json::from_slice(&bytes).unwrap_or_else(|error| panic!("{name} #{seq}: {error}"));
        let mut event = parse_subscription_event("synthetic-session", &bytes, false)
            .unwrap_or_else(|error| panic!("{name} #{seq}: {error}"));
        if wire.kind == "control" {
            let cursor = event
                .cursor
                .as_ref()
                .unwrap_or_else(|| panic!("{name} #{seq}: lost cursor"));
            assert_eq!(
                Some(cursor.wal_seq),
                frame["cursor"]["wal_seq"].as_u64(),
                "{name} #{seq}"
            );
            assert_eq!(
                Some(u64::from(cursor.sub_index)),
                frame["cursor"]["sub_index"].as_u64(),
                "{name} #{seq}"
            );
        }
        if let Some(raw) = wire.body.get("event") {
            let live = LiveEvent::decode_strict(raw)
                .unwrap_or_else(|error| panic!("{name} #{seq}: {error:?}"));
            match live {
                LiveEvent::RunStarted(started) => {
                    // The worker parser carries the typed run start; normalize
                    // only its display stamp before comparing worker behavior.
                    let worker = event.run_started.as_mut().unwrap();
                    assert_eq!(*worker, started, "{name} #{seq}");
                    actual_starts.push(worker.reply_method.take());
                }
                LiveEvent::ReplyMethodChanged(change) => {
                    assert!(raw.get("reply_method").is_some(), "{name} #{seq}");
                    actual_changes.push((seq, change.reply_method));
                }
                LiveEvent::TextDelta(delta) => {
                    assert!(
                        matches!(&event.display,
                        Some(LlmRunnerDisplayEvent::Delta { message_id, delta_text, .. })
                        if delta_text == &delta.delta
                            && Some(message_id.as_str()) == delta.mid.as_deref()),
                        "{name} #{seq}"
                    );
                }
                _ => {}
            }
        }
        decoded.push(event);
    }
    assert_eq!(actual_starts, starts, "{name}");
    assert_eq!(actual_changes, changes, "{name}");
    decoded
}

#[test]
fn subscribe_replays_run_starts_apply_clear_and_attach() {
    for host in HOSTS {
        let legacy = format!("{host}-live-start-legacy.json");
        let enabled = format!("{host}-live-start.json");
        assert_eq!(
            stream(&legacy, &capture(&legacy), &[None, None, None], &[]),
            stream(
                &enabled,
                &capture(&enabled),
                &[None, Some(Say), Some(Text)],
                &[]
            ),
            "{host}"
        );
    }
    for (name, starts, changes) in [
        (
            "claude-code-mid-run-live.json",
            &[None, Some(Say), Some(Text)][..],
            &[(8, Some(Say)), (12, None)][..],
        ),
        (
            "opencode2-mid-run-live-apply.json",
            &[Some(Say)],
            &[(12, Some(Text))],
        ),
        (
            "opencode2-mid-run-replay-after-clear.json",
            &[Some(Say)],
            &[(12, Some(Text)), (19, None)],
        ),
    ] {
        stream(name, &capture(name), starts, changes);
    }
    for (name, method) in [
        ("claude-code-mid-run-attach-1.json", Some(Say)),
        ("claude-code-mid-run-attach-2.json", None),
        ("opencode2-attach-in-gap.json", Some(Text)),
    ] {
        let attach = capture(name);
        head(name, &attach["head"], method, "active");
        stream(name, &attach["frames"], &[], &[]);
    }
}

#[test]
fn method_changes_are_not_warned_as_unknown_display_events() {
    const SESSION: &str = "thalamus-known-reply-method-control";
    let replay = capture("opencode2-mid-run-replay-after-clear.json");
    let changes: Vec<_> = replay
        .as_array()
        .unwrap()
        .iter()
        .filter(|frame| frame["event"]["type"] == "reply_method_changed")
        .collect();
    assert_eq!(changes.len(), 2);
    for frame in changes {
        let event =
            parse_subscription_event(SESSION, &serde_json::to_vec(frame).unwrap(), false).unwrap();
        assert!(event.cursor.is_some());
        assert!(event.display.is_none());
    }
    // The warning deduplicator must not have seen either frame.
    assert!(first_skipped_display_event(SESSION, "reply_method_changed"));
}

/// Prefrontal doesn't use the closing word that Thalamus puts on each reply, so the
/// stamp must change nothing here: a reply reads alike with, without and after a change.
#[test]
fn a_reply_with_its_closing_word_reads_like_one_without() {
    const SESSION: &str = "thalamus-turn-end-stamp";
    let sample = |name: &str| -> Value {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors/thalamus-turn-end-stamp-v1")
            .join(name);
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap()
    };
    let read = |name: &str, body: &Value| {
        let page = contract_read_reply(reply("session.read", name, body)).unwrap();
        page.messages.len()
    };
    for name in ["word.json", "null.json", "absent.json"] {
        let bodies = sample(name);
        assert_eq!(read(name, &bodies["read"]["answer"]), 2, "{name}");
        assert_eq!(read(name, &bodies["read_without_opt_in"]), 2, "{name}");
        decode_head_reply(reply("session.head", name, &bodies["head"])).unwrap();
        let started = json!({"kind": "control", "event": bodies["run_started"]});
        let started =
            parse_subscription_event(SESSION, &serde_json::to_vec(&started).unwrap(), false)
                .unwrap();
        assert!(started.display.is_none(), "{name}");
    }
    let changed = sample("mid-run.json");
    assert_eq!(read("mid-run.json", &changed["read"]), 4);
    for head in ["head_before", "head_after"] {
        decode_head_reply(reply("session.head", head, &changed[head])).unwrap();
    }
    let frame = json!({"kind": "control", "event": changed["word_changed"]});
    let event =
        parse_subscription_event(SESSION, &serde_json::to_vec(&frame).unwrap(), false).unwrap();
    assert!(event.display.is_none());
    assert!(first_skipped_display_event(
        SESSION,
        "turn_end_word_changed"
    ));
}

#[test]
fn move_artifacts_only_stamp_the_source_assistant() {
    // These are artifact bodies and an internal store inspection, not RPC
    // replies. Prefrontal passes artifact references to the respective readers.
    let [legacy, mut enabled] = ["-legacy", ""]
        .map(|suffix| capture(&format!("claude-to-model-runner-source-map{suffix}.json")));
    let assistant_id = enabled["rows"][1]["id"].clone();
    assert_eq!(enabled["rows"][1]["reply_method"], "say");
    assert!(enabled["rows"][2]["id"].is_null());
    assert_eq!(enabled["rows"][2]["merged_into"], assistant_id);
    enabled["rows"][1]
        .as_object_mut()
        .unwrap()
        .remove("reply_method");
    assert_eq!(enabled, legacy);

    let [legacy, enabled] = ["-legacy", ""].map(|suffix| {
        capture(&format!(
            "claude-to-opencode2-imported-display{suffix}.json"
        ))
    });
    assert_eq!(legacy["facts"], json!([]));
    assert_eq!(
        enabled["facts"],
        json!([{ "mid": assistant_id, "reply_method": "say" }])
    );

    let [legacy, enabled] = ["-legacy", ""].map(|suffix| {
        let mut export = capture(&format!(
            "claude-to-model-runner-native-export{suffix}.json"
        ));
        assert_eq!(
            export["info"]["location"]["directory"],
            "/synthetic/thalamus-reply-method-v1"
        );
        let id = export["info"]
            .as_object_mut()
            .unwrap()
            .remove("id")
            .unwrap();
        for message in export["messages"].as_array_mut().unwrap() {
            assert_eq!(
                message.as_object_mut().unwrap().remove("sessionID"),
                Some(id.clone())
            );
        }
        export
    });
    assert_eq!(enabled, legacy);

    let [legacy, enabled] = ["-legacy", ""].map(|suffix| {
        let mut list = capture(&format!("claude-to-opencode2-move-list{suffix}.json"));
        list.as_object_mut().unwrap().remove("now");
        list["session"].as_object_mut().unwrap().remove("session");
        list
    });
    assert_eq!(enabled, legacy);
}
