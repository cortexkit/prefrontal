use super::{reconcile, refresh_composed, runner, ErrorBody, RefreshAction, Runner};
use crate::fetch_plan::plan::{build_plan, ComposedTool, FetchPlan, PlanItem, PlanSpec, ToolItem};
use crate::fetch_plan::provider::ProviderObservation;
use crate::llm_runner_consumer::{contract_read_reply, parse_envelope, read_complete_transcript};
use crate::persona::revision::sha256_hex_bytes;
use crate::runner_head::RunnerHeadPort;
use cortexkit_role_llm_runner::{capabilities, plan_notes::PlanNotesRefreshRequest};
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, runner_head::RunnerHeadBinding, ScratchDir,
};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};

const DISPLAY_TAGS: &str = "Display tags when you mention a project.";
const TOOL_NAMES: [&str; 8] = [
    "bash",
    "edit",
    "read",
    "ask",
    "browser_use",
    "computer_use",
    "knowhow",
    "sidekick",
];

macro_rules! vector {
    ($name:literal) => {
        include_bytes!(concat!(
            "../../../test-vectors/thalamus-plan-note-undo-v2/",
            $name
        ))
    };
}

const PLAIN_PARAMS: &[u8] = vector!("plain.refresh.params.json");
const PLAIN_REPLY: &[u8] = vector!("plain.refresh.reply.json");
const PLAIN_STEP: &[u8] = vector!("plain.step.reply.json");
const RESTORED_PARAMS: &[u8] = vector!("superseded.refresh.params.json");
const RESTORED_REPLY: &[u8] = vector!("superseded.refresh.reply.json");
const RESTORED_STEP: &[u8] = vector!("superseded.step.reply.json");
const SUPERSEDED_BASELINE: &[u8] = vector!("superseded.baseline.reply.json");
const RECONCILED_BASELINE: &[u8] = vector!("reconciled.baseline.reply.json");
const SUPERSEDED_BASELINE_PARAMS: &[u8] = vector!("superseded.baseline.params.json");
const RECONCILED_BASELINE_PARAMS: &[u8] = vector!("reconciled.baseline.params.json");
const READ_PARAMS: &[u8] = vector!("superseded.read.params.json");
const READ_REPLY: &[u8] = vector!("superseded.read.reply.json");

fn value(bytes: &[u8]) -> Value {
    serde_json::from_slice(bytes).unwrap()
}

fn recorded_reply(method: &str, bytes: &[u8]) -> Value {
    parse_envelope(method, bytes).unwrap()
}

#[test]
fn thalamus_plan_note_undo_pinned_checksums() {
    let entries = [
        ("README.md", vector!("README.md").as_slice()),
        ("plain.refresh.params.json", PLAIN_PARAMS),
        ("plain.refresh.reply.json", PLAIN_REPLY),
        ("plain.step.reply.json", PLAIN_STEP),
        (
            "reconciled.baseline.params.json",
            RECONCILED_BASELINE_PARAMS,
        ),
        ("reconciled.baseline.reply.json", RECONCILED_BASELINE),
        (
            "superseded.baseline.params.json",
            SUPERSEDED_BASELINE_PARAMS,
        ),
        ("superseded.baseline.reply.json", SUPERSEDED_BASELINE),
        ("superseded.read.params.json", READ_PARAMS),
        ("superseded.read.reply.json", READ_REPLY),
        ("superseded.refresh.params.json", RESTORED_PARAMS),
        ("superseded.refresh.reply.json", RESTORED_REPLY),
        ("superseded.step.reply.json", RESTORED_STEP),
    ];
    let manifest: String = entries
        .into_iter()
        .map(|(name, bytes)| format!("{}  {name}\n", sha256_hex_bytes(bytes)))
        .collect();
    assert_eq!(manifest.as_bytes(), vector!("SHA256SUMS"));
    assert_eq!(
        sha256_hex_bytes(vector!("SHA256SUMS")),
        "3fdcba52358be968e3401c3de70cbeb3925aa497f8c66e0bab66e17430b07f47"
    );
}

fn composed_plan(include_bash: bool) -> FetchPlan {
    let tool = ComposedTool::new;
    let mut aft_tools = vec![
        tool("edit", &["code.edit/v1"]),
        tool("read", &["code.read/v1"]),
    ];
    if include_bash {
        aft_tools.push(tool("bash", &["shell.exec/v1"]));
    }
    build_plan(&PlanSpec {
        system_text_items: vec![
            PlanItem::new("prefrontal-core", "worker", json!({"role":"mason"})),
            PlanItem::new("aft", "worker", json!({})),
        ],
        tool_items: vec![
            ToolItem {
                item: PlanItem::new("aft", "worker", json!({
                    "behavior":"autonomous", "host":"broca", "scope":"readwrite",
                    "remote_exec":{"default_demand":"linux", "enabled":true},
                    "siblings":["/Users/example/projects/commons", "/Users/example/projects/claustrum"],
                    "tool_descs":"concise",
                })),
                tools: aft_tools,
            },
            ToolItem {
                item: PlanItem::new("prefrontal-core", "worker", json!({"exclude":["web_search"]})),
                tools: vec![
                    tool("ask", &["prefrontal-core:parent.ask/v1"]),
                    tool("browser_use", &["browser.use/v1", "cerebellum:browser.use/v1"]),
                    tool("computer_use", &["cerebellum:computer.use/v1", "computer.use/v1"]),
                    tool("knowhow", &["prefrontal-core:knowhow.read/v1"]),
                    tool("sidekick", &["prefrontal-core:sidekick.research/v1"]),
                ],
            },
        ],
        provider_observations: ["aft", "prefrontal-core"]
            .map(|provider| (provider.to_owned(), ProviderObservation::Available))
            .into(),
        ..Default::default()
    })
    .unwrap()
}

struct UndoRunner {
    rpc: Runner,
    display_tags: AtomicBool,
}

#[async_trait::async_trait]
impl RunnerHeadPort for UndoRunner {
    fn declares_plan_notes(&self) -> bool {
        true
    }

    fn plan_accepted(&self) {
        self.rpc.plan_accepted();
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.rpc.call(method, params).await
    }

    async fn fetch_system_text(
        &self,
        item: &Value,
        _: &Value,
        digest_only: bool,
    ) -> Result<Value, ErrorBody> {
        let text = match item["provider"].as_str() {
            Some("prefrontal-core") if self.display_tags.load(Ordering::Relaxed) => DISPLAY_TAGS,
            Some("prefrontal-core" | "aft") => "",
            other => panic!("unexpected system-text provider: {other:?}"),
        };
        let mut reply = json!({"catalog_digest":sha256_hex_bytes(text.as_bytes())});
        if !digest_only {
            reply["system_text"] = json!({"text":text});
        }
        Ok(reply)
    }
}

fn check_params(method: &str, actual: &Value, sample: &[u8], direction: &str, name: &str) {
    assert_eq!(method, "session.refresh");
    let mut expected = value(sample);
    let mut actual =
        value(&crate::message_marks::wire_body(method, actual.clone()).unwrap())["params"].clone();
    for (source, params) in [("composed", &actual), ("recorded", &expected)] {
        let request: PlanNotesRefreshRequest = serde_json::from_value(params.clone()).unwrap();
        request
            .check(
                &[capabilities::SESSION_CHANGE, capabilities::PLAN_NOTES],
                true,
            )
            .unwrap_or_else(|field| panic!("{name}: {source} request rejected at {field}"));
    }
    // The recording supplies fixture prose, while prefrontal describes the
    // removed or restored paragraph. No other wire member may differ.
    let note = actual
        .as_object_mut()
        .unwrap()
        .remove("system_note")
        .unwrap();
    assert!(
        note.as_str()
            .unwrap()
            .contains(&format!("{direction}:\n\n{DISPLAY_TAGS}")),
        "{name}: {note}"
    );
    expected
        .as_object_mut()
        .unwrap()
        .remove("system_note")
        .unwrap();
    assert_eq!(actual, expected, "{name}: refresh parameters");
}

#[tokio::test]
async fn thalamus_plan_note_undo_refresh_writer_and_acceptance() {
    let original = composed_plan(true);
    let reduced = composed_plan(false);
    let scratch = ScratchDir::new("thalamus-plan-note-undo");
    let store_path = scratch.path().join("core.sqlite");
    let store = open_migrated_for_tests(&dev_descriptor(
        "thalamus-plan-note-undo",
        store_path.to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch);
    store
        .register_inbox_test_head("head", "opencode", "session")
        .unwrap();
    let binding = RunnerHeadBinding {
        agent_id: "head".into(),
        runner_module: "thalamus-harness".into(),
        harness: "opencode".into(),
        native_session: "session".into(),
        project_root: "/sample".into(),
        model: json!({}),
        plan: original.value.clone(),
        plan_identity: original.identity.clone(),
        host_started_at_ms: Some(1),
        adopted_at_ms: Some(1),
    };
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    store
        .mark_runner_head_adopted("head", &binding.plan_identity, 1)
        .unwrap();

    let runner = UndoRunner {
        // The recorded requests omit `required`, so this port does not declare
        // the refresh_relaunch capability that would add it.
        rpc: runner(vec![
            Ok(recorded_reply("session.refresh", PLAIN_REPLY)),
            // Sending 311 first checks whether 310 applied. The recording's
            // first baseline is later, after 311 has already been accepted.
            Ok(json!({"state":"ready","baseline":{
                "accepted_generation":310,"applied_generation":0,
                "pending":{"generation":310,"policy":"notes_until_rebuild"},
            }})),
            Ok(recorded_reply("session.refresh", RESTORED_REPLY)),
            Ok(recorded_reply("session.baseline", SUPERSEDED_BASELINE)),
            Ok(recorded_reply("session.baseline", RECONCILED_BASELINE)),
        ]),
        display_tags: AtomicBool::new(true),
    };

    let initial = refresh_composed(&store, &binding, &runner, &original, None, false, 1)
        .await
        .unwrap();
    assert_eq!(initial.action, RefreshAction::Unchanged);
    assert!(runner.rpc.calls.lock().unwrap().is_empty());

    // The first recorded baseline is at 311. Advance only the local counter so
    // the first request is 310. Setting the runner's accepted generation here
    // would make the composer look up a text snapshot that was never saved.
    assert_eq!(
        rusqlite::Connection::open(&store_path)
            .unwrap()
            .execute(
                "UPDATE runner_head_binding SET refresh_generation = 309 WHERE agent_id = ?1",
                [&binding.agent_id],
            )
            .unwrap(),
        1
    );

    for (next, show_tags, generation, now, file) in [
        (&reduced, false, 310, 2, "plain.refresh.reply.json"),
        (&original, true, 311, 3, "superseded.refresh.reply.json"),
    ] {
        runner.display_tags.store(show_tags, Ordering::Relaxed);
        let binding = store.runner_head_binding("head").unwrap().unwrap();
        let outcome = refresh_composed(&store, &binding, &runner, next, None, false, now)
            .await
            .unwrap();
        assert_eq!(outcome.action, RefreshAction::Sent, "{file}");
        assert_eq!(outcome.status["outcome"], "accepted", "{file}");
        assert_eq!(outcome.status["generation"], generation, "{file}");
        assert_eq!(
            outcome.status["reply"]["applies_from_next_run"], false,
            "{file}"
        );
        assert_eq!(outcome.status["applied_generation"], 0, "{file}");
        assert_eq!(outcome.status["applied_plan"], original.value, "{file}");
        assert_eq!(
            outcome.status["applied_system_text"][0]["text"], DISPLAY_TAGS,
            "{file}"
        );
    }

    let binding = store.runner_head_binding("head").unwrap().unwrap();
    let before = reconcile(&store, &binding, &runner, 4).await.unwrap();
    let file = "superseded.baseline.reply.json";
    assert_eq!(
        before.status["baseline"]["accepted_generation"], 311,
        "{file}"
    );
    assert_eq!(
        before.status["baseline"]["pending"]["generation"], 311,
        "{file}"
    );
    assert_eq!(before.status["baseline"]["applied_generation"], 0, "{file}");
    assert_eq!(before.status["applied_generation"], 0, "{file}");
    let after = reconcile(&store, &binding, &runner, 5).await.unwrap();
    let file = "reconciled.baseline.reply.json";
    assert_eq!(
        after.status["baseline"]["accepted_generation"], 311,
        "{file}"
    );
    assert!(after.status["baseline"]["pending"].is_null(), "{file}");
    assert_eq!(
        after.status["baseline"]["applied_generation"], 311,
        "{file}"
    );
    assert_eq!(after.status["applied_generation"], 311, "{file}");

    let calls = runner.rpc.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        [
            "session.refresh",
            "session.baseline",
            "session.refresh",
            "session.baseline",
            "session.baseline",
        ]
    );
    assert_eq!(
        calls[3].1,
        value(SUPERSEDED_BASELINE_PARAMS),
        "superseded.baseline.params.json"
    );
    assert_eq!(
        calls[4].1,
        value(RECONCILED_BASELINE_PARAMS),
        "reconciled.baseline.params.json"
    );
    assert_eq!(*runner.rpc.accepted_plans.lock().unwrap(), 2);
    check_params(
        &calls[0].0,
        &calls[0].1,
        PLAIN_PARAMS,
        "This part no longer applies",
        "plain.refresh.params.json",
    );
    check_params(
        &calls[2].0,
        &calls[2].1,
        RESTORED_PARAMS,
        "The changed part now reads",
        "superseded.refresh.params.json",
    );
}

#[test]
fn thalamus_plan_note_undo_step_surfaces_keep_the_applied_prefix() {
    let plain = value(PLAIN_STEP);
    let restored = value(RESTORED_STEP);
    for (step, name) in [
        (&plain, "plain.step.reply.json"),
        (&restored, "superseded.step.reply.json"),
    ] {
        assert_eq!(step["generation"], 0, "{name}: applied, not accepted");
        assert_eq!(step["system_text"], DISPLAY_TAGS, "{name}");
        assert_eq!(
            step["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|tool| tool["name"].as_str().unwrap())
                .collect::<Vec<_>>(),
            TOOL_NAMES,
            "{name}"
        );
    }
    assert_eq!(
        restored["tools"], plain["tools"],
        "full applied tool descriptors"
    );

    let [first] = plain["plan_notes"].as_array().unwrap().as_slice() else {
        panic!("plain.step.reply.json must have one note group");
    };
    let [retained, correction] = restored["plan_notes"].as_array().unwrap().as_slice() else {
        panic!("superseded.step.reply.json must have two note groups");
    };
    assert_eq!(retained, first, "310's text and anchor must be unchanged");
    let plain_anchor = first["after"].as_str().unwrap();
    let restored_anchor = correction["after"].as_str().unwrap();
    assert!(!plain_anchor.is_empty() && !restored_anchor.is_empty());
    assert_ne!(plain_anchor, restored_anchor);
    assert_eq!(
        first["texts"],
        json!([
            value(PLAIN_PARAMS)["system_note"],
            "Tool \"bash\" is no longer available. Do not call it.",
        ])
    );
    assert_eq!(
        correction["texts"],
        json!([
            value(RESTORED_PARAMS)["system_note"],
            "Tool \"bash\" is now available.",
        ])
    );
}

fn contains_text(value: &Value, needle: &str) -> bool {
    match value {
        Value::String(text) => text.contains(needle),
        Value::Array(values) => values.iter().any(|value| contains_text(value, needle)),
        Value::Object(values) => values.values().any(|value| contains_text(value, needle)),
        _ => false,
    }
}

#[tokio::test]
async fn thalamus_plan_note_undo_transcript_keeps_anchors_not_notes() {
    let reply = recorded_reply("session.read", READ_REPLY);
    let transcript = read_complete_transcript(|from_ordinal| {
        assert_eq!(
            json!({"from_ordinal":from_ordinal}),
            value(READ_PARAMS),
            "superseded.read.params.json"
        );
        std::future::ready(contract_read_reply(reply.clone()))
    })
    .await
    .expect("superseded.read.reply.json must decode as a complete transcript");
    let decoded = serde_json::to_value(&transcript).unwrap();

    let step = value(RESTORED_STEP);
    let [retained, correction] = step["plan_notes"].as_array().unwrap().as_slice() else {
        panic!("superseded.step.reply.json must have two note groups");
    };
    for note in [retained, correction] {
        let anchor = note["after"].as_str().unwrap();
        let message = transcript
            .iter()
            .find(|message| message.message_id.as_deref() == Some(anchor))
            .unwrap_or_else(|| panic!("superseded.read.reply.json: missing anchor {anchor}"));
        assert_eq!(message.role, "user", "superseded.read.reply.json: {anchor}");

        // The decoder can keep a native OpenCode message ID without its text.
        // Check the captured bodies too, so dropping text cannot hide a leak.
        for text in note["texts"].as_array().unwrap() {
            let note_text = text.as_str().unwrap();
            for (source, body) in [("recorded", &reply["messages"]), ("decoded", &decoded)] {
                assert!(
                    !contains_text(body, note_text),
                    "superseded.read.reply.json: note after {anchor} leaked into the {source} transcript: {note_text}"
                );
            }
        }
    }
}
