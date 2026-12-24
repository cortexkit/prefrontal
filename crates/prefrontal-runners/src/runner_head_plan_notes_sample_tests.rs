use super::{accepted, json, refresh, ErrorBody, Policy, RefreshAction, RunnerHeadBinding};
use crate::fetch_plan::plan::{build_plan, ComposedTool, FetchPlan, PlanItem, PlanSpec, ToolItem};
use crate::runner_head::RunnerHeadPort;
use cortexkit_role_llm_runner::plan_notes::{PlanNotesRefreshRequest, SYSTEM_NOTE_MAX};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

const VECTOR_DIR: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../test-vectors/plan-notes-refresh-v1"
);
const GROUPS: [&str; 2] = ["session_change", "plan_notes"];
const CASES: [(&str, Case); 5] = [
    ("paragraph-change.json", Case::Paragraph),
    ("tools-only.json", Case::Tools),
    ("short-note.json", Case::ShortNote),
    ("stamp-only.json", Case::Stamp),
    ("same-joined-text.json", Case::Repartitioned),
];

#[derive(Clone, Copy)]
enum Case {
    Paragraph,
    Tools,
    ShortNote,
    Stamp,
    Repartitioned,
}

fn plan(second_text_item: bool, another_tool: bool) -> FetchPlan {
    let mut system_text_items = vec![PlanItem::new("prefrontal", "head", json!({}))];
    if second_text_item {
        system_text_items.push(PlanItem::new("sample-context", "head", json!({})));
    }
    let mut tools = vec![ComposedTool::new("read", &[])];
    if another_tool {
        tools.push(ComposedTool::new("list", &[]));
    }
    build_plan(&PlanSpec {
        system_text_items,
        tool_items: vec![ToolItem {
            item: PlanItem::new("sample-tools", "head", json!({})),
            tools,
        }],
        ..Default::default()
    })
    .unwrap()
}

struct RecordingRunner {
    harness: &'static str,
    groups: Vec<String>,
    policy: Policy,
    texts: [String; 2],
    stamp: &'static str,
    bodies: Mutex<Vec<Vec<u8>>>,
}

#[async_trait::async_trait]
impl RunnerHeadPort for RecordingRunner {
    fn declares_plan_notes(&self) -> bool {
        self.groups.iter().any(|group| group == "plan_notes")
    }

    fn declares_refresh_relaunch(&self) -> bool {
        self.groups.iter().any(|group| group == "refresh_relaunch")
    }

    fn declared_capabilities(&self) -> Option<Vec<String>> {
        Some(self.groups.clone())
    }

    fn session_identity(&self) -> Option<(&str, &str)> {
        Some((self.harness, "alfonso:head:agent_0123456789abcdef"))
    }

    async fn fetch_system_text(
        &self,
        item: &Value,
        _: &Value,
        digest_only: bool,
    ) -> Result<Value, ErrorBody> {
        let text = match item["provider"].as_str().unwrap() {
            "prefrontal" | "prefrontal-core" => &self.texts[0],
            "sample-context" | "aft" => &self.texts[1],
            provider => panic!("unexpected provider: {provider}"),
        };
        let digest = crate::persona::revision::sha256_hex_bytes(
            &serde_json::to_vec(&json!([text, self.stamp])).unwrap(),
        );
        let mut reply = json!({"catalog_digest":digest});
        if !digest_only {
            reply["system_text"] = json!({"text":text,"rich_ui":{
                "dialect":"1.0","catalog_digest":self.stamp,
            }});
        }
        Ok(reply)
    }

    async fn call(&self, method: &str, request: Value) -> Result<Value, ErrorBody> {
        assert_eq!(method, "session.refresh");
        assert_eq!(request["policy"], self.policy.as_str());
        assert_eq!(request["generation"], 1);
        let body = crate::message_marks::wire_body(method, request).unwrap();
        self.bodies.lock().unwrap().push(body);
        accepted(1, self.policy)
    }
}

async fn record_refresh(
    runner: RecordingRunner,
    module: &str,
    update: impl FnOnce(&mut RecordingRunner) -> FetchPlan,
) -> Vec<u8> {
    record_refresh_from(runner, module, plan(false, false), update).await
}

async fn record_refresh_from(
    mut runner: RecordingRunner,
    module: &str,
    current: FetchPlan,
    update: impl FnOnce(&mut RecordingRunner) -> FetchPlan,
) -> Vec<u8> {
    let scratch = ScratchDir::new("plan-notes-refresh-sample");
    let store = open_migrated_for_tests(&dev_descriptor(
        "plan-notes-refresh-sample",
        scratch.path().join("core.sqlite").to_string_lossy(),
    ))
    .unwrap()
    .with_test_scratch(scratch);
    let (harness, session) = runner.session_identity().unwrap();
    let binding = RunnerHeadBinding {
        agent_id: "agent_0123456789abcdef".into(),
        runner_module: module.into(),
        harness: harness.into(),
        native_session: session.into(),
        project_root: "/sample".into(),
        model: json!({}),
        plan: current.value,
        plan_identity: current.identity,
        host_started_at_ms: Some(1),
        adopted_at_ms: Some(1),
    };
    store
        .register_inbox_test_head(&binding.agent_id, harness, session)
        .unwrap();
    store
        .record_typed_runner_head_plan_mode(&binding, false, 1)
        .unwrap();
    store
        .mark_runner_head_adopted(&binding.agent_id, &binding.plan_identity, 1)
        .unwrap();
    let initial = refresh(&store, &binding, &runner, &binding.plan, None, false, 1)
        .await
        .unwrap();
    assert_eq!(initial.action, RefreshAction::Unchanged);
    assert!(runner.bodies.lock().unwrap().is_empty());

    let next = update(&mut runner);
    let outcome = refresh(&store, &binding, &runner, &next.value, None, false, 2)
        .await
        .unwrap();
    assert_eq!(outcome.action, RefreshAction::Sent);
    let [body]: [Vec<u8>; 1] = runner.bodies.into_inner().unwrap().try_into().unwrap();
    body
}

fn check_note_request(body: &[u8], groups: &[&str], text_changed: bool) -> Option<String> {
    let frame: Value = serde_json::from_slice(body).unwrap();
    let params = &frame["params"];
    assert_eq!(params.get("system_note").is_some(), text_changed);
    let request: PlanNotesRefreshRequest = serde_json::from_value(params.clone()).unwrap();
    request
        .check(groups, text_changed)
        .expect("runner plan_notes contract");
    if let Some(note) = &request.system_note {
        assert!(!note.is_empty());
        assert!(note.len() <= SYSTEM_NOTE_MAX);
    }
    request.system_note
}

async fn record(case: Case) -> Vec<u8> {
    const BEFORE: &str = "Keep responses concise.\n\nPost status after each check.";
    const AFTER: &str = "Keep responses concise.\n\nPost status when all checks finish.\n\nName any checks you skipped.";
    let runner = RecordingRunner {
        harness: "broca",
        groups: GROUPS.map(str::to_owned).to_vec(),
        policy: Policy::NotesUntilRebuild,
        texts: [BEFORE.into(), String::new()],
        stamp: "63915a87",
        bodies: Mutex::default(),
    };
    let body = record_refresh(runner, "broca", |runner| {
        let mut next = plan(false, false);
        match case {
            Case::Paragraph => runner.texts[0] = AFTER.into(),
            Case::Tools => next = plan(false, true),
            Case::ShortNote => runner.texts[0] = "é".repeat(4_096),
            Case::Stamp => runner.stamp = "03acb2d4",
            Case::Repartitioned => {
                runner.texts = [
                    "Keep responses concise.".into(),
                    "Post status after each check.".into(),
                ];
                next = plan(true, false);
            }
        }
        next
    })
    .await;
    let text_changed = matches!(case, Case::Paragraph | Case::ShortNote);
    let note = check_note_request(&body, &GROUPS, text_changed);
    if matches!(case, Case::ShortNote) {
        assert_eq!(note.as_deref(), Some(super::plan_notes::SHORT_NOTE));
    }
    body
}

#[tokio::test]
async fn plan_notes_repartitioned_surface_has_no_note() {
    record(Case::Repartitioned).await;
}

#[tokio::test]
async fn pi_plan_notes_head_refresh_follows_joined_text() {
    // Pi's handle.plan_notes() reply supplies the sample text. The recording
    // runner supplies the separate session.refresh reply.
    let [sample]: [Value; 1] = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/pi-plan-notes-v1/plan-notes.json"
    ))
    .expect("plan-notes.json is a one-entry handle reply");
    assert!(sample["after_user_timestamp"].is_u64(), "plan-notes.json");
    let texts: [String; 2] = serde_json::from_value(sample["texts"].clone())
        .expect("plan-notes.json has two ordered texts");
    assert!(texts.iter().all(|text| !text.is_empty()), "plan-notes.json");

    let describe: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/pi-plan-notes-v1/pi-describe.reply.json"
    ))
    .unwrap();
    let groups: Vec<String> = serde_json::from_value(describe["capabilities"].clone()).unwrap();
    let group_refs: Vec<&str> = groups.iter().map(String::as_str).collect();
    let runner = |initial: String| RecordingRunner {
        harness: "pi",
        groups: groups.clone(),
        policy: Policy::NotesUntilRebuild,
        texts: [initial, String::new()],
        stamp: "63915a87",
        bodies: Mutex::default(),
    };

    let changed = record_refresh(
        runner("Answer as an implementer.".into()),
        "thalamus-harness",
        |runner| {
            runner.texts = texts.clone();
            plan(true, false)
        },
    )
    .await;
    let note = check_note_request(&changed, &group_refs, true).unwrap();
    assert!(
        note.contains(&texts.join("\n\n")),
        "plan-notes.json: note text and order"
    );
    assert!(note.len() <= 8_192);

    let repartitioned = record_refresh(runner(texts.join("\n\n")), "thalamus-harness", |runner| {
        runner.texts = texts.clone();
        plan(true, false)
    })
    .await;
    assert_eq!(check_note_request(&repartitioned, &group_refs, false), None);

    let large = record_refresh(runner(texts.join("\n\n")), "thalamus-harness", |runner| {
        runner.texts[0].push_str(&"é".repeat(4_096));
        plan(false, false)
    })
    .await;
    let note = check_note_request(&large, &group_refs, true).unwrap();
    assert_eq!(note, super::plan_notes::SHORT_NOTE);
    assert!(note.len() <= 8_192);

    let mut without_notes = runner(texts.join("\n\n"));
    without_notes.groups.retain(|group| group != "plan_notes");
    without_notes.policy = Policy::OnPrefixRebuild;
    let legacy = record_refresh(without_notes, "thalamus-harness", |_| plan(false, true)).await;
    let frame: Value = serde_json::from_slice(&legacy).unwrap();
    assert!(frame["params"].get("system_note").is_none());
}

#[tokio::test]
async fn pi_plan_notes_recorded_refresh_wire() {
    let expected: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/pi-plan-notes-v1/refresh-notes-until-rebuild.request.json"
    ))
    .unwrap();
    let reply: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/pi-plan-notes-v1/refresh-notes-until-rebuild.reply.json"
    ))
    .unwrap();
    let describe: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/pi-plan-notes-v1/pi-describe.reply.json"
    ))
    .unwrap();
    let groups: Vec<String> = serde_json::from_value(describe["capabilities"].clone()).unwrap();
    let group_refs: Vec<&str> = groups.iter().map(String::as_str).collect();
    assert!(groups.iter().any(|group| group == "refresh_relaunch"));
    let runner = RecordingRunner {
        harness: "pi",
        groups: groups.clone(),
        policy: Policy::NotesUntilRebuild,
        texts: ["you implement code.".into(), String::new()],
        stamp: "63915a87",
        bodies: Mutex::default(),
    };
    let mut current = plan(false, false);
    current.value = expected["plan"].clone();
    current.identity = crate::fetch_plan::plan::plan_identity(&current.value).unwrap();
    let next = current.clone();
    let body = record_refresh_from(runner, "thalamus-harness", current.clone(), |runner| {
        runner.texts[0] = "you now review code.".into();
        next
    })
    .await;
    let note = check_note_request(&body, &group_refs, true).unwrap();
    assert!(!note.is_empty() && note.len() <= 8_192);
    let frame: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(frame["method"], "session.refresh");
    let mut actual = frame["params"].clone();
    let mut expected = expected;
    // The two callers supply their own prose; the note's shape is checked above.
    actual.as_object_mut().unwrap().remove("system_note");
    let recorded_note = expected
        .as_object_mut()
        .unwrap()
        .remove("system_note")
        .unwrap();
    let recorded_note = recorded_note.as_str().unwrap();
    assert!(!recorded_note.is_empty() && recorded_note.len() <= 8_192);
    // Pi advertises relaunch, so prefrontal emits this marker; the recording omits it.
    assert_eq!(
        actual.as_object_mut().unwrap().remove("required"),
        Some(json!(false))
    );
    assert!(expected.get("required").is_none());
    assert_eq!(
        actual, expected,
        "remaining recorded refresh request members"
    );

    let without_relaunch = RecordingRunner {
        harness: "pi",
        groups: groups
            .iter()
            .filter(|group| *group != "refresh_relaunch")
            .cloned()
            .collect(),
        policy: Policy::NotesUntilRebuild,
        texts: ["you implement code.".into(), String::new()],
        stamp: "63915a87",
        bodies: Mutex::default(),
    };
    let next = current.clone();
    let body = record_refresh_from(without_relaunch, "thalamus-harness", current, |runner| {
        runner.texts[0] = "you now review code.".into();
        next
    })
    .await;
    let frame: Value = serde_json::from_slice(&body).unwrap();
    assert!(frame["params"].get("required").is_none());
    check_note_request(&body, &group_refs, true);

    let request = super::super::refresh_request(
        expected["plan"].as_object().unwrap().clone(),
        "notes_until_rebuild",
        1,
    );
    let decoded = super::super::validate_refresh_reply(&request, Ok(reply.clone())).unwrap();
    assert_eq!(decoded, reply);
    assert_eq!(decoded["applies_from_next_run"], false);
    assert_eq!(decoded["run_in_progress"], true);
}

#[tokio::test]
async fn pi_plan_notes_recorded_missing_note_refusal() {
    let missing: Value = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/pi-plan-notes-v1/refresh-missing-note.request.json"
    ))
    .unwrap();
    assert_eq!(missing["policy"], "notes_until_rebuild");
    assert!(missing.get("system_note").is_none());
    let refusal: ErrorBody = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/pi-plan-notes-v1/refresh-missing-note.refusal.json"
    ))
    .unwrap();
    assert_eq!(refusal.code, "invalid_params");
    assert_eq!(refusal.detail.as_ref().unwrap()["field"], "system_note");

    let (store, binding) = super::setup();
    let baseline =
        super::session_change_samples::result(super::session_change_samples::BASELINES[1].1);
    let runner = super::notes_runner(vec![Err(refusal), Ok(baseline.clone()), Ok(baseline)]);
    super::bootstrap_notes(&store, &binding, &runner).await;
    *runner.text.lock().unwrap() = "you now review code.".into();
    let error = refresh(&store, &binding, &runner, &binding.plan, None, false, 2)
        .await
        .unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(error.detail.unwrap()["field"], "system_note");
    for now in [3, 4] {
        let outcome = refresh(&store, &binding, &runner, &binding.plan, None, false, now)
            .await
            .unwrap();
        assert_eq!(outcome.action, RefreshAction::Unchanged);
        assert_eq!(outcome.status["applied_plan"], binding.plan);
        assert_eq!(outcome.status["outcome"], "refused");
        assert_eq!(super::typed_state(&store, "head")["generation"], 1);
    }
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(
        calls
            .iter()
            .map(|(method, _)| method.as_str())
            .collect::<Vec<_>>(),
        ["session.refresh", "session.baseline", "session.baseline"]
    );
    let request = &calls[0].1;
    assert_eq!(request["policy"], "notes_until_rebuild");
    let note = request["system_note"].as_str().unwrap();
    assert!(!note.is_empty() && note.len() <= 8_192);
    assert_eq!(*runner.runner.accepted_plans.lock().unwrap(), 0);
}

#[tokio::test]
async fn pi_plan_notes_recorded_refusal_retries_unknown_change_once() {
    let refusal: ErrorBody = serde_json::from_slice(include_bytes!(
        "../../../test-vectors/pi-plan-notes-v1/refresh-missing-note.refusal.json"
    ))
    .unwrap();
    let (store, binding) = super::setup();
    let runner = super::notes_runner(vec![Err(refusal), accepted(1, Policy::NotesUntilRebuild)]);
    super::bootstrap_notes(&store, &binding, &runner).await;
    let outcome = refresh(
        &store,
        &binding,
        &runner,
        &super::plan("old", &["a"]),
        None,
        false,
        2,
    )
    .await
    .unwrap();
    assert_eq!(outcome.action, RefreshAction::Sent);
    let calls = runner.runner.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(calls[0].1.get("system_note").is_none());
    assert_eq!(calls[1].1["generation"], calls[0].1["generation"]);
    assert_eq!(
        calls[1].1["system_note"],
        super::super::plan_notes::UNSEEN_CHANGE_NOTE
    );
    assert_eq!(outcome.status["applied_plan"], binding.plan);
}

async fn samples() -> Vec<(&'static str, Vec<u8>)> {
    let mut samples = Vec::new();
    for (name, case) in CASES {
        samples.push((name, record(case).await));
    }
    samples
}

fn checksums(samples: &[(&str, Vec<u8>)]) -> String {
    samples
        .iter()
        .map(|(name, body)| {
            format!(
                "{}  {name}\n",
                crate::persona::revision::sha256_hex_bytes(body)
            )
        })
        .collect()
}

#[tokio::test]
async fn plan_notes_refresh_samples_match_pinned_bytes() {
    let dir = Path::new(VECTOR_DIR);
    let samples = samples().await;
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap(),
        checksums(&samples)
    );
    for (name, body) in samples {
        assert_eq!(std::fs::read(dir.join(name)).unwrap(), body, "{name}");
    }
}

#[tokio::test]
#[ignore = "writes Broca refresh samples; run explicitly with CORE_BROCA_PLAN_NOTES_SAMPLE_DIR"]
async fn write_broca_plan_notes_refresh_sample() {
    let dir = PathBuf::from(std::env::var_os("CORE_BROCA_PLAN_NOTES_SAMPLE_DIR").unwrap());
    assert!(dir.is_absolute());
    std::fs::create_dir_all(&dir).unwrap();
    let samples = samples().await;
    let readme = Path::new(VECTOR_DIR).join("README.md");
    let destination = dir.join("README.md");
    if readme.canonicalize().unwrap() != destination.canonicalize().unwrap_or_default() {
        std::fs::copy(readme, destination).unwrap();
    }
    std::fs::write(dir.join("SHA256SUMS"), checksums(&samples)).unwrap();
    for (name, body) in samples {
        std::fs::write(dir.join(name), body).unwrap();
    }
}
