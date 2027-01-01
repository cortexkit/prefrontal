use super::*;
use crate::fetch_plan::{plan::FetchPlan, provider::ProviderObservation};
use cortexkit_role_llm_runner::live::{LiveEvent, ToolChanged};
use cortexkit_role_tool_provider::{
    call::{SchemaPin, ToolMajorPin, VersionedSchemaPin},
    catalog::schema_digest,
};
use prefrontal_core_store::runner_head_typed::ToolDefinitions;

fn fixture(
    provider: &str,
    offered: &str,
    definitions: Option<&ToolDefinitions>,
) -> (AlfonsoCoreStore, RunnerHeadBinding) {
    let scratch = prefrontal_core_store::ScratchDir::new("direct-schema-refresh");
    let store =
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "direct-schema-refresh",
            scratch.path().join("core.sqlite").to_string_lossy(),
        ))
        .unwrap()
        .with_test_scratch(scratch);
    let mut plan = plan("old", &[offered]);
    plan["tool_items"][0]["provider"] = json!(provider);
    plan["system_text_items"][0]["provider"] = json!(provider);
    plan["composition"]["providers"][0]["provider"] = json!(provider);
    let binding = seed_refresh_head_with_plan(&store, plan, definitions);
    (store, binding)
}

fn definition(provider: &str, tool: &str, argument: &str, major: u64) -> ToolDefinitions {
    BTreeMap::from([(
        tool.into(),
        json!({
            "module": provider,
            "name": tool,
            "input_schema": { "type": "object", "properties": { (argument): {"type": "string"} } },
            "version": format!("{major}.0.0"),
        }),
    )])
}

fn notice(provider: &str, tool: &str, expected: &str, current: &str) -> ToolChanged {
    let LiveEvent::ToolChanged(change) = LiveEvent::decode_strict(&json!({
        "type": "tool_changed", "provider": provider, "tool": tool,
        "expected": expected, "current": current,
    }))
    .unwrap() else {
        unreachable!()
    };
    change
}

#[tokio::test]
async fn unusable_schema_preflight_does_not_spend_a_send_attempt_on_disk() {
    let _lock = head_lock("head").await;
    let (provider, tool) = ("provider", "read");
    let old = definition(provider, tool, "path", 1);
    let new = definition(provider, tool, "file", 1);
    let change = notice(
        provider,
        tool,
        &schema_digest(&old[tool]["input_schema"]).unwrap(),
        &schema_digest(&new[tool]["input_schema"]).unwrap(),
    );
    let scratch = prefrontal_core_store::ScratchDir::new("schema-preflight-restart");
    let db = scratch.path().join("core.sqlite");
    let open = || {
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "schema-preflight-restart",
            db.to_string_lossy(),
        ))
        .unwrap()
    };
    let mut stale = composed_with_catalog(&plan("old", &[tool]), "old-catalog");
    stale.tool_definitions = old;
    let store = open();
    let binding =
        seed_refresh_head_with_plan(&store, stale.value.clone(), Some(&stale.tool_definitions));
    let schema_change::Prepared::Compose(marked) =
        schema_change::prepare_at(&store, &binding, &change, 100).unwrap()
    else {
        panic!("the first notice must prepare a refresh");
    };
    let runner = runner(vec![]);
    *runner.capabilities.lock().unwrap() = Some(vec![
        cortexkit_role_llm_runner::capabilities::TOOL_VERSIONS.into(),
    ]);
    assert!(
        !schema_change::apply_composed(&store, &marked, &change, &runner, &stale)
            .await
            .unwrap()
    );
    assert!(runner.calls.lock().unwrap().is_empty());
    schema_change::delay_failed_preflight(&store, &marked, 250).unwrap();
    drop(store);

    let reopened = open();
    assert!(head_for(&reopened, &binding)
        .unwrap()
        .state
        .details
        .schema_change_attempts
        .is_none());
    let prepare_at = |now| schema_change::prepare_at(&reopened, &binding, &change, now).unwrap();
    assert_eq!(prepared_name(prepare_at(5_249)), "Skip");
    assert_eq!(prepared_name(prepare_at(5_250)), "Compose");
    // A restart while this retry is in flight must not reset its longer delay.
    drop(reopened);
    let reopened = open();
    let prepare_at = |now| schema_change::prepare_at(&reopened, &binding, &change, now).unwrap();
    assert_eq!(prepared_name(prepare_at(15_249)), "Skip");
    let schema_change::Prepared::Compose(marked) = prepare_at(15_250) else {
        panic!("the next notice must retry after the longer delay");
    };
    let mut current = stale;
    current.tool_definitions = new;
    runner
        .replies
        .lock()
        .unwrap()
        .push_back(accepted(1, Policy::Immediately));
    assert!(
        schema_change::apply_composed(&reopened, &marked, &change, &runner, &current)
            .await
            .unwrap()
    );
    let details = reopened
        .typed_runner_head("head")
        .unwrap()
        .unwrap()
        .state
        .details;
    assert!(details.schema_preflight_retries.is_none());
    assert!(details.schema_change_attempts.is_some());
}

#[tokio::test]
async fn watcher_refetches_definition_only_change_after_restart_once_while_pending() {
    let _lock = head_lock("head").await;
    let tool = "read";
    let old = definition("provider", tool, "path", 1);
    let new = definition("provider", tool, "file", 1);
    let scratch = prefrontal_core_store::ScratchDir::new("watch-schema-restart");
    let db = scratch.path().join("core.sqlite");
    let open = || {
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "watch-schema-restart",
            db.to_string_lossy(),
        ))
        .unwrap()
    };
    let candidate = {
        let store = open();
        let mut candidate = composed_with_catalog(&plan("old", &[tool]), "new-catalog");
        seed_refresh_head_with_plan(&store, candidate.value.clone(), Some(&old));
        candidate.tool_definitions = new;
        candidate
    };
    let store = open();
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    assert_eq!(binding.plan, candidate.value);
    let runner = runner(vec![
        accepted(1, Policy::OnPrefixRebuild),
        baseline_reply(1, 0, Some(1)),
    ]);
    *runner.capabilities.lock().unwrap() = Some(vec![
        cortexkit_role_llm_runner::capabilities::TOOL_VERSIONS.into(),
    ]);
    let first = refresh_composed(&store, &binding, &runner, &candidate, None, false, 2)
        .await
        .unwrap();
    assert_eq!(first.action, RefreshAction::Sent);
    let binding = store.runner_head_binding("head").unwrap().unwrap();
    refresh_composed(&store, &binding, &runner, &candidate, None, false, 3)
        .await
        .unwrap();
    let calls = runner.calls.lock().unwrap();
    let refreshes: Vec<_> = calls
        .iter()
        .filter(|(method, _)| method == "session.refresh")
        .collect();
    assert_eq!(refreshes.len(), 1);
    assert_eq!(refreshes[0].1["refetch"], json!(["provider"]));
    assert_eq!(refreshes[0].1["policy"], "on_prefix_rebuild");
}

async fn assert_one_schema_refresh(
    change: &ToolChanged,
    old: ToolDefinitions,
    new: ToolDefinitions,
    change_plan_bytes: bool,
) {
    let _lock = head_lock("head").await;
    let (store, binding) = fixture(&change.provider, &change.tool, Some(&old));
    let mut value = binding.plan.clone();
    if change_plan_bytes {
        value["tool_items"][0]["params"]["edition"] = json!(2);
    }
    let plan = FetchPlan {
        catalog_guard: None,
        module_hooks: Default::default(),
        composition_digest: value["composition_digest"].as_str().unwrap().into(),
        identity: crate::fetch_plan::plan::plan_identity(&value).unwrap(),
        value,
        tool_names: vec![change.tool.clone()],
        provider_observations: BTreeMap::from([(
            change.provider.clone(),
            ProviderObservation::Available,
        )]),
        left_out_providers: None,
        retained_providers: Default::default(),
        unavailable_system_text: Default::default(),
        system_text_preset_required: None,
        provider_fingerprints: Default::default(),
        tool_definitions: new,
        app_server_state: Default::default(),
        tool_routes: Default::default(),
        head_route_projection: None,
    };
    let runner = runner(vec![accepted(1, Policy::Immediately)]);
    *runner.capabilities.lock().unwrap() = Some(vec![
        cortexkit_role_llm_runner::capabilities::TOOL_VERSIONS.into(),
    ]);
    let schema_change::Prepared::Compose(marked) =
        schema_change::prepare(&store, &binding, change).unwrap()
    else {
        panic!("the first notice must prepare a refresh");
    };
    assert!(matches!(
        schema_change::prepare(&store, &binding, change).unwrap(),
        schema_change::Prepared::Skip
    ));
    assert!(
        schema_change::apply_composed(&store, &marked, change, &runner, &plan)
            .await
            .unwrap()
    );
    assert!(matches!(
        schema_change::prepare(&store, &binding, change).unwrap(),
        schema_change::Prepared::Skip
    ));
    assert_eq!(
        *runner.calls.lock().unwrap(),
        vec![(
            "session.refresh".to_owned(),
            json!({
                "generation": 1, "plan": plan.value, "policy": "immediately", "refetch": [change.provider],
            })
        )]
    );
}

/// A tool goes from A to B, back to A and to B again. Each of the three changes
/// needs its own refresh, and a repeated notice needs none, whether the runner
/// already applied the plan or not.
#[tokio::test]
async fn each_real_tool_change_refreshes_once_after_another_plan_was_applied() {
    let _lock = head_lock("head").await;
    let (provider, tool) = ("provider", "browser_use");
    let a = definition(provider, tool, "url", 1);
    let b = definition(provider, tool, "target", 1);
    let (store, binding) = fixture(provider, tool, Some(&a));
    let runner = runner(vec![
        accepted(1, Policy::Immediately),
        baseline_reply(1, 1, None),
        baseline_reply(1, 1, None),
        accepted(2, Policy::Immediately),
        baseline_reply(2, 2, None),
        baseline_reply(2, 2, None),
        accepted(3, Policy::Immediately),
        baseline_reply(3, 3, None),
    ]);
    *runner.capabilities.lock().unwrap() = Some(vec![
        cortexkit_role_llm_runner::capabilities::TOOL_VERSIONS.into(),
    ]);
    for (round, definitions) in [&b, &a, &b].into_iter().enumerate() {
        let current = schema_digest(&definitions[tool]["input_schema"]).unwrap();
        let change = notice(provider, tool, "old", &current);
        let mut plan = composed_with_catalog(&binding.plan, &current);
        plan.tool_definitions = definitions.clone();
        let schema_change::Prepared::Compose(marked) =
            schema_change::prepare(&store, &binding, &change).unwrap()
        else {
            panic!("change {round} must prepare a refresh");
        };
        assert!(
            schema_change::apply_composed(&store, &marked, &change, &runner, &plan)
                .await
                .unwrap()
        );
        let repeated = || prepared_name(schema_change::prepare(&store, &binding, &change).unwrap());
        assert_eq!(repeated(), "Skip", "change {round}, not applied yet");
        reconcile(&store, &binding, &runner, 2).await.unwrap();
        assert_eq!(repeated(), "Skip", "change {round}, applied");
    }
    let calls = runner.calls.lock().unwrap();
    let sent = calls
        .iter()
        .filter(|(method, _)| method == "session.refresh")
        .count();
    assert_eq!(sent, 3);
}

/// The refresh for a tool change can find out that the runner applied an earlier
/// plan. That is no second tool change.
#[tokio::test]
async fn a_repeated_notice_sends_nothing_when_an_earlier_plan_was_applied_unseen() {
    let _lock = head_lock("head").await;
    let (provider, tool) = ("provider", "browser_use");
    let a = definition(provider, tool, "url", 1);
    let b = definition(provider, tool, "target", 1);
    let (store, binding) = fixture(provider, tool, Some(&a));
    let runner = runner(vec![
        accepted(1, Policy::OnPrefixRebuild),
        baseline_reply(1, 1, None),
        accepted(2, Policy::Immediately),
    ]);
    *runner.capabilities.lock().unwrap() = Some(vec![
        cortexkit_role_llm_runner::capabilities::TOOL_VERSIONS.into(),
    ]);
    let mut earlier = composed_with_catalog(&binding.plan, "a");
    earlier.tool_definitions = a;
    refresh_composed(&store, &binding, &runner, &earlier, None, false, 2)
        .await
        .unwrap();

    let current = schema_digest(&b[tool]["input_schema"]).unwrap();
    let change = notice(provider, tool, "old", &current);
    let mut plan = composed_with_catalog(&binding.plan, "b");
    plan.tool_definitions = b;
    let schema_change::Prepared::Compose(marked) =
        schema_change::prepare(&store, &binding, &change).unwrap()
    else {
        panic!("the first notice must prepare a refresh");
    };
    assert!(
        schema_change::apply_composed(&store, &marked, &change, &runner, &plan)
            .await
            .unwrap()
    );
    let state = store.typed_runner_head("head").unwrap().unwrap().state;
    assert_eq!(state.observed_applied_generation(), 1);
    assert_eq!(
        prepared_name(schema_change::prepare(&store, &binding, &change).unwrap()),
        "Skip"
    );
}

#[tokio::test]
async fn browser_use_schema_refresh_refetches_the_direct_provider_once() {
    let provider = "cerebellum";
    let tool = "browser_use";
    let old = definition(provider, tool, "url", 1);
    let new = definition(provider, tool, "target", 1);
    let expected = schema_digest(&old[tool]["input_schema"]).unwrap();
    let current = schema_digest(&new[tool]["input_schema"]).unwrap();
    assert_one_schema_refresh(&notice(provider, tool, &expected, &current), old, new, true).await;
}

#[tokio::test]
async fn bash_major_schema_refresh_refetches_the_direct_provider_once() {
    let provider = "aft";
    let tool = "bash";
    let old = definition(provider, tool, "command", 2);
    let new = definition(provider, tool, "command", 3);
    let digest = schema_digest(&new[tool]["input_schema"]).unwrap();
    let expected = ToolMajorPin::new(tool, &digest, 2).encode().unwrap();
    let current = ToolMajorPin::new(tool, &digest, 3).encode().unwrap();
    assert_one_schema_refresh(
        &notice(provider, tool, &expected, &current),
        old,
        new,
        false,
    )
    .await;
}

#[test]
fn schema_refresh_skips_an_absent_tool_wrong_provider_or_matching_definition() {
    let current = definition("cerebellum", "browser_use", "target", 1);
    let (store, binding) = fixture("cerebellum", "browser_use", Some(&current));
    let digest = schema_digest(&current["browser_use"]["input_schema"]).unwrap();
    for (provider, tool) in [
        ("cerebellum", "computer_use"),
        ("aft", "browser_use"),
        ("cerebellum", "browser_use"),
    ] {
        let change = notice(provider, tool, "old", &digest);
        assert!(matches!(
            schema_change::prepare(&store, &binding, &change).unwrap(),
            schema_change::Prepared::Skip
        ));
    }
    assert!(head_for(&store, &binding)
        .unwrap()
        .state
        .details
        .schema_change_attempts
        .is_none());
}

const SAMPLE_DIGEST_A: &str = "a2c799262a3ce3c19ef5cdd983bf3d12b43ab3c426227091b909dcb7054738c0";
const SAMPLE_DIGEST_B: &str = "53582d9d7229826e75097ac478787ca403c94ce74e4611571be1b03c706952cc";

/// The BROCA sample folders, the file prefix each uses, and the pin scheme and
/// trailing number of its full-pin frames.
const SAMPLE_FOLDERS: [(&str, &str, &str, u64); 2] = [
    ("schema-tool-changed-v1", "schema-change", "tp1", 1),
    ("schema-tool-changed-tp2-v1", "schema-change-tp2", "tp2", 2),
];

fn sample_root() -> std::path::PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/broca-reader-checks")
}

/// The head's applied `read` definition. Its input schema digests to
/// `SAMPLE_DIGEST_A`, the schema the samples' refused calls were pinned to.
fn sample_definitions() -> ToolDefinitions {
    let definitions = BTreeMap::from([(
        "read".into(),
        json!({"module":"sample-reader", "name":"read", "version":"1.0.0",
               "input_schema":{"type":"object"}}),
    )]);
    assert_eq!(
        schema_digest(&definitions["read"]["input_schema"]).unwrap(),
        SAMPLE_DIGEST_A
    );
    definitions
}

/// Decode one raw BROCA frame through the live subscription decoder.
fn sample_event(
    session: &str,
    file: &str,
) -> crate::llm_runner_consumer::LlmRunnerSubscriptionEvent {
    let bytes = std::fs::read(sample_root().join(file)).unwrap();
    crate::llm_runner_consumer::parse_subscription_event(session, &bytes, true)
        .unwrap_or_else(|e| panic!("{file}: {e}"))
}

fn prepared_name(prepared: schema_change::Prepared) -> &'static str {
    match prepared {
        schema_change::Prepared::Compose(_) => "Compose",
        schema_change::Prepared::Skip => "Skip",
        schema_change::Prepared::SettleFirst(_) => "SettleFirst",
    }
}

/// Every BROCA `tool_changed` sample decodes, and the head handles the frames
/// in WAL order (live, then replay): the first change and the first full pin
/// compose a refresh in either pin scheme, while repeats and a pin naming the
/// applied schema are skipped.
#[tokio::test]
async fn broca_reader_check_tool_frames() {
    let _lock = head_lock("head").await;
    let old = sample_definitions();
    for (folder, prefix, scheme, suffix) in SAMPLE_FOLDERS {
        let (store, binding) = fixture("sample-reader", "read", Some(&old));
        let mut live_cursors = Vec::new();
        for phase in ["live", "replay"] {
            for (index, case) in ["digest-a", "digest-b", "full-pin", "equal-digests"]
                .into_iter()
                .enumerate()
            {
                let file = format!("{folder}/{prefix}.{phase}.schema-{case}.frame.json");
                let event = sample_event(&binding.native_session, &file);
                assert!(!event.display_flush, "{file}");
                let cursor = event.cursor.expect("cursor missing");
                if phase == "live" {
                    assert!(!live_cursors.contains(&cursor), "{file}: reused cursor");
                    live_cursors.push(cursor);
                } else {
                    assert_eq!(cursor, live_cursors[index], "{file}");
                }
                let change = event.tool_changed.expect("tool_changed missing");
                assert_eq!(change.provider, "sample-reader", "{file}");
                assert_eq!(change.tool, "read", "{file}");
                let (expected, current) = match case {
                    "full-pin" => (
                        format!("{scheme}:read:{SAMPLE_DIGEST_A}:{suffix}"),
                        format!("{scheme}:read:{SAMPLE_DIGEST_B}:{suffix}"),
                    ),
                    "equal-digests" => (SAMPLE_DIGEST_A.to_owned(), SAMPLE_DIGEST_A.to_owned()),
                    _ => (SAMPLE_DIGEST_A.to_owned(), SAMPLE_DIGEST_B.to_owned()),
                };
                assert_eq!(change.expected, expected, "{file}");
                assert_eq!(change.current, current, "{file}");
                let outcome = prepared_name(
                    schema_change::prepare(&store, &binding, &change)
                        .unwrap_or_else(|e| panic!("{file}: {e:?}")),
                );
                println!("{file}: decoded OK; head prepare={outcome}");
                assert_eq!(
                    outcome,
                    match (phase, case) {
                        ("live", "digest-a" | "full-pin") => "Compose",
                        _ => "Skip",
                    },
                    "{file}"
                );
            }
        }
    }
}

/// A full schema pin prepares a refresh in either recorded wire format.
#[tokio::test]
async fn broca_reader_check_full_pin_frames_each_prepare_a_refresh() {
    let _lock = head_lock("head").await;
    let old = sample_definitions();
    for (folder, prefix, scheme, _) in SAMPLE_FOLDERS {
        for phase in ["live", "replay"] {
            let (store, binding) = fixture("sample-reader", "read", Some(&old));
            let file = format!("{folder}/{prefix}.{phase}.schema-full-pin.frame.json");
            let change = sample_event(&binding.native_session, &file)
                .tool_changed
                .expect("tool_changed missing");
            let pin = VersionedSchemaPin::parse(&change.current).unwrap();
            assert_eq!(
                matches!(pin, VersionedSchemaPin::Tp1(_)),
                scheme == "tp1",
                "{file}"
            );
            let outcome = prepared_name(
                schema_change::prepare(&store, &binding, &change)
                    .unwrap_or_else(|e| panic!("{file}: {e:?}")),
            );
            println!("{file}: fresh head prepare={outcome}");
            assert_eq!(outcome, "Compose", "{file}");
        }
    }
}

/// Prepare a refresh for `change` on a fresh head, then publish a composed
/// plan whose `read` definition has `schema` at `major`. Returns whether the
/// head sent the immediate refetch, and the runner calls it made.
async fn apply_sample_composition(
    change: &ToolChanged,
    schema: Value,
    major: u64,
) -> (bool, Vec<(String, Value)>) {
    let (store, binding) = fixture("sample-reader", "read", Some(&sample_definitions()));
    let mut value = binding.plan.clone();
    value["tool_items"][0]["params"]["edition"] = json!(2);
    let plan = FetchPlan {
        catalog_guard: None,
        module_hooks: Default::default(),
        composition_digest: value["composition_digest"].as_str().unwrap().into(),
        identity: crate::fetch_plan::plan::plan_identity(&value).unwrap(),
        value,
        tool_names: vec!["read".into()],
        provider_observations: BTreeMap::from([(
            "sample-reader".into(),
            ProviderObservation::Available,
        )]),
        left_out_providers: None,
        retained_providers: Default::default(),
        unavailable_system_text: Default::default(),
        system_text_preset_required: None,
        provider_fingerprints: Default::default(),
        tool_definitions: BTreeMap::from([(
            "read".into(),
            json!({"module":"sample-reader", "name":"read",
                   "version": format!("{major}.0.0"), "input_schema": schema}),
        )]),
        app_server_state: Default::default(),
        tool_routes: Default::default(),
        head_route_projection: None,
    };
    let runner = runner(vec![accepted(1, Policy::Immediately)]);
    *runner.capabilities.lock().unwrap() = Some(vec![
        cortexkit_role_llm_runner::capabilities::TOOL_VERSIONS.into(),
    ]);
    let schema_change::Prepared::Compose(marked) =
        schema_change::prepare(&store, &binding, change).unwrap()
    else {
        panic!("a fresh head must prepare a refresh");
    };
    let applied = schema_change::apply_composed(&store, &marked, change, &runner, &plan)
        .await
        .unwrap();
    let calls = runner.calls.lock().unwrap().clone();
    (applied, calls)
}

/// The head sends the refetch only when the freshly composed `read` definition
/// has the schema digest that the frame's `current` pin
/// (`<scheme>:read:<digest>:<number>`) carries. This holds for the legacy
/// `tp1` pin scheme exactly as for the versioned `tp2` scheme: a composition
/// that still carries the old schema sends nothing.
#[tokio::test]
async fn broca_reader_check_full_pin_refetch_requires_the_named_schema() {
    let _lock = head_lock("head").await;
    // Digests to SAMPLE_DIGEST_B, the digest inside every full-pin frame's
    // `current` pin.
    let named = json!({"type":"object", "properties":{"path":{"type":"string"}}});
    assert_eq!(schema_digest(&named).unwrap(), SAMPLE_DIGEST_B);
    let stale = sample_definitions()["read"]["input_schema"].clone();
    for (folder, prefix, _, suffix) in SAMPLE_FOLDERS {
        let file = format!("{folder}/{prefix}.live.schema-full-pin.frame.json");
        let change = sample_event("sample-session", &file)
            .tool_changed
            .expect("tool_changed missing");

        let (applied, calls) = apply_sample_composition(&change, named.clone(), suffix).await;
        println!("{file}: composed named schema -> refetch sent={applied}");
        assert!(applied, "{file}");
        assert_eq!(calls.len(), 1, "{file}: {calls:?}");
        assert_eq!(calls[0].0, "session.refresh", "{file}");
        assert_eq!(calls[0].1["refetch"], json!(["sample-reader"]), "{file}");

        let (applied, calls) = apply_sample_composition(&change, stale.clone(), suffix).await;
        println!("{file}: composed stale schema -> refetch sent={applied}");
        assert!(!applied, "{file}");
        assert!(calls.is_empty(), "{file}: {calls:?}");
    }
}

/// A legacy `tp1` current pin goes through the whole head refresh: it is
/// admitted, and the composed definition is recognised as the one it names.
#[tokio::test]
async fn legacy_tp1_schema_refresh_refetches_the_direct_provider_once() {
    let provider = "cerebellum";
    let tool = "browser_use";
    let old = definition(provider, tool, "url", 1);
    let new = definition(provider, tool, "target", 1);
    let expected = SchemaPin::new(tool, schema_digest(&old[tool]["input_schema"]).unwrap(), 1)
        .encode()
        .unwrap();
    let current = SchemaPin::new(tool, schema_digest(&new[tool]["input_schema"]).unwrap(), 1)
        .encode()
        .unwrap();
    assert_one_schema_refresh(&notice(provider, tool, &expected, &current), old, new, true).await;
}

/// A `tp1` pin that names the head's applied schema needs no refresh.
#[test]
fn legacy_tp1_pin_naming_the_applied_schema_is_skipped() {
    let current = definition("cerebellum", "browser_use", "target", 1);
    let (store, binding) = fixture("cerebellum", "browser_use", Some(&current));
    let digest = schema_digest(&current["browser_use"]["input_schema"]).unwrap();
    let pin = SchemaPin::new("browser_use", digest, 1).encode().unwrap();
    let change = notice("cerebellum", "browser_use", "old", &pin);
    assert!(matches!(
        schema_change::prepare(&store, &binding, &change).unwrap(),
        schema_change::Prepared::Skip
    ));
    assert!(head_for(&store, &binding)
        .unwrap()
        .state
        .details
        .schema_change_attempts
        .is_none());
}
