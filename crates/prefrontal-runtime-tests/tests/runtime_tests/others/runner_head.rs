use std::sync::Mutex;

use async_trait::async_trait;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::fetch_plan::plan;
use crate::runner_head::changed_plan_items;
use crate::runner_head::declares_group;
use crate::runner_head::decode_attach_request;
use crate::runner_head::decode_prepare_request;
use crate::runner_head::decode_request;
use crate::runner_head::host_start_request;
use crate::runner_head::lift_notice_hold;
use crate::runner_head::load_prepared_plan;
use crate::runner_head::place_notice_hold;
use crate::runner_head::prepared_plan_path;
use crate::runner_head::resolve_prepare_request;
use crate::runner_head::select_prepared_plan;
use crate::runner_head::start_and_adopt;
use crate::runner_head::write_prepared_plan;
use crate::runner_head::ModelRef;
use crate::runner_head::NoticeHold;
use crate::runner_head::PreparedRunnerHeadPlan;
use crate::runner_head::RunnerHeadPort;
use crate::runner_head::ADOPT_GROUP;
use crate::runner_head::MAX_HOLD_MINUTES;
use crate::runner_head::OP_HOST_START;
use crate::runner_head::OP_SESSION_ADOPT;

#[test]
fn broca_send_ids_runner_head_reply_and_describe_decoders() {
    use crate::broca_send_ids_samples as samples;
    for name in samples::READS {
        let mut decoded = Vec::new();
        for version in ["before", "after"] {
            // SubcRunnerHeadPort::call_classified uses this exact wire decoder.
            let reply: Value =
                cortexkit_role_llm_runner::wire::read_reply(&samples::reply(version, name))
                    .unwrap();
            assert_eq!(reply, samples::body(version, name));
            assert!(reply["messages"][13].get("send_id").is_none());
            decoded.push(samples::stable_identity(
                name,
                samples::without_send_ids(reply),
            ));
        }
        assert_eq!(decoded[0], decoded[1], "{name}");
    }
    for version in ["before", "after"] {
        let reply: Value = cortexkit_role_llm_runner::wire::read_reply(&samples::reply(
            version,
            "role.describe.json",
        ))
        .unwrap();
        let checked =
            crate::runner_head_runtime::check_runner_head_describe("broca", Ok(reply.clone()))
                .unwrap();
        assert_eq!(checked, reply);
        assert_eq!(declares_group(&checked, "send_ids"), version == "after");
    }
}

/// A runner that records every call and answers from a script.
struct FakeRunner {
    accepted_plans: Mutex<usize>,
    calls: Mutex<Vec<(String, Value)>>,
    applied: &'static str,
}

#[async_trait]
impl RunnerHeadPort for FakeRunner {
    fn plan_accepted(&self) {
        *self.accepted_plans.lock().unwrap() += 1;
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        self.calls.lock().unwrap().push((method.to_owned(), params));
        match method {
            OP_HOST_START => Ok(json!(
                cortexkit_role_llm_runner::host_start::HostStartReply::new(self.applied)
            )),
            OP_SESSION_ADOPT => {
                Ok(json!({"owner_bound": true, "applied_plan_digest": self.applied}))
            }
            other => Err(ErrorBody::new("unknown_op", other.to_owned())),
        }
    }
}

fn runner(applied: &'static str) -> FakeRunner {
    FakeRunner {
        accepted_plans: Mutex::new(0),
        calls: Mutex::new(Vec::new()),
        applied,
    }
}

fn model() -> ModelRef {
    ModelRef {
        provider: "anthropic".into(),
        model: "claude-opus-5-5".into(),
        variant: Some("high".into()),
        service_tier: None,
    }
}

fn describe(groups: &[&str]) -> Value {
    use cortexkit_role_llm_runner::describe::{Major, RoleDescribe};
    let mut ops = cortexkit_role_llm_runner::REQUIRED_OPS
        .iter()
        .map(|op| op.to_string())
        .collect::<Vec<_>>();
    for (group, group_ops) in cortexkit_role_llm_runner::capabilities::GROUPS {
        if groups.contains(group) {
            ops.extend(group_ops.iter().map(|op| op.to_string()));
        }
    }
    json!(RoleDescribe::new(
        vec![Major::new(
            cortexkit_role_llm_runner::PROVIDES,
            ops,
            "stable"
        )],
        "test"
    )
    .with_capabilities(groups.iter().map(|group| group.to_string()).collect())
    .with_extensions(vec![OP_HOST_START.into(), "example.future_op".into()]))
}

#[test]
fn host_start_model_uses_only_the_fields_the_runner_accepts() {
    let mut selected = model();
    selected.service_tier = Some(cortexkit_role_llm_runner::service_tier::ServiceTier::Fast);
    let request = host_start_request(&json!({}), "plan-1", &selected);
    let decoded: cortexkit_role_llm_runner::host_start::HostStartRequest =
        serde_json::from_value(request).unwrap();
    assert_eq!(decoded.model.provider, selected.provider);
    assert_eq!(decoded.model.model, selected.model);
    assert_eq!(decoded.model.variant, selected.variant);
}

#[tokio::test]
async fn host_start_then_adopt_carry_the_same_plan_bytes_and_plan_named_send_ids() {
    let plan =
        json!({"tool_items": [], "system_text_items": [{"provider": prefrontal_core::MODULE_ID}]});
    let fake = runner("plan-1");
    let outcome = start_and_adopt(
        &fake,
        &describe(&["plans", "adopt"]),
        &plan,
        "plan-1",
        &model(),
    )
    .await
    .unwrap();
    assert!(outcome.adopt.is_some());
    assert_eq!(*fake.accepted_plans.lock().unwrap(), 1);
    let calls = fake.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    let (start_op, start) = &calls[0];
    let (adopt_op, adopt) = &calls[1];
    assert_eq!(start_op, OP_HOST_START);
    assert_eq!(adopt_op, OP_SESSION_ADOPT);
    // Byte-identical plans: the runner refuses an adopt whose plan differs
    // from the one its host started with.
    assert_eq!(start["plan"], plan);
    assert_eq!(adopt["plan"], plan);
    assert_eq!(start["send_id"], "host-start:plan-1");
    assert_eq!(adopt["send_id"], "adopt:plan-1");
    assert_eq!(
        start["model"],
        json!({"provider": "anthropic", "model": "claude-opus-5-5", "variant": "high"})
    );
    let mut keys: Vec<&String> = start.as_object().unwrap().keys().collect();
    keys.sort();
    assert_eq!(
        keys,
        ["model", "plan", "send_id"],
        "the runner refuses any other top-level field"
    );
}

#[tokio::test]
async fn broca_turn_system_runner_head_adopt_gate_keeps_host_start_unchanged() {
    use crate::broca_turn_system_samples as samples;
    for revision in samples::REVISIONS {
        let fake = runner("plan-1");
        let describe = samples::reply(revision, "role-describe");
        let outcome = start_and_adopt(&fake, &describe, &json!({}), "plan-1", &model())
            .await
            .unwrap();
        assert!(outcome.adopt.is_none());
        assert!(!declares_group(&describe, ADOPT_GROUP));
        assert_eq!(
            *fake.calls.lock().unwrap(),
            vec![(
                OP_HOST_START.into(),
                json!({
                    "send_id":"host-start:plan-1", "plan":{},
                    "model":{"provider":"anthropic", "model":"claude-opus-5-5", "variant":"high"}
                })
            )]
        );
    }
}

#[tokio::test]
async fn broca_contract_0748_runner_head_adoption() {
    use crate::broca_contract_0748_fixtures as samples;
    for &(_, bytes) in samples::DESCRIBES {
        let fake = runner("plan-1");
        let describe = samples::result(bytes);
        let outcome = start_and_adopt(&fake, &describe, &json!({}), "plan-1", &model())
            .await
            .unwrap();
        assert!(outcome.adopt.is_none());
        assert!(!declares_group(&describe, ADOPT_GROUP));
        assert_eq!(fake.calls.lock().unwrap().len(), 1);
        assert_eq!(fake.calls.lock().unwrap()[0].0, OP_HOST_START);
    }
}

#[tokio::test]
async fn a_runner_without_adopt_gets_the_host_start_only() {
    let fake = runner("plan-1");
    let outcome = start_and_adopt(&fake, &describe(&["plans"]), &json!({}), "plan-1", &model())
        .await
        .unwrap();
    assert!(outcome.adopt.is_none());
    assert_eq!(*fake.accepted_plans.lock().unwrap(), 0);
    let calls = fake.calls.lock().unwrap();
    assert_eq!(
        calls.len(),
        1,
        "no session.adopt may be sent before the runner declares adopt"
    );
    assert_eq!(calls[0].0, OP_HOST_START);
}

#[tokio::test]
async fn a_host_start_that_applied_another_plan_is_refused_and_nothing_is_adopted() {
    let fake = runner("someone-elses-plan");
    let error = start_and_adopt(
        &fake,
        &describe(&["plans", "adopt"]),
        &json!({}),
        "plan-1",
        &model(),
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "runner_head_plan_mismatch");
    assert_eq!(*fake.accepted_plans.lock().unwrap(), 0);
    let calls = fake.calls.lock().unwrap();
    assert_eq!(
        calls.len(),
        1,
        "the adopt must not follow a host start that applied another plan"
    );
}

#[test]
fn the_request_needs_an_absolute_existing_root_and_no_extra_fields() {
    let dir = prefrontal_test_support::scratch_root();
    let good = json!({
        "agent_id": "agent_head",
        "runner_module": "thalamus-harness",
        "project_root": dir,
        "model": {"provider": "anthropic", "model": "claude-opus-5-5"},
    });
    assert!(decode_request(good.clone()).is_ok());

    let mut relative = good.clone();
    relative["project_root"] = json!("relative/path");
    assert_eq!(decode_request(relative).unwrap_err().code, "invalid_params");

    let mut extra = good;
    extra["owner"] = json!("someone");
    assert_eq!(decode_request(extra).unwrap_err().code, "invalid_params");
}

fn scratch_root_string() -> String {
    prefrontal_test_support::scratch_root()
        .to_string_lossy()
        .into_owned()
}

fn prepared_binding() -> prefrontal_core_store::runner_head::RunnerHeadBinding {
    prefrontal_core_store::runner_head::RunnerHeadBinding {
        agent_id: "agent_head".into(),
        runner_module: "thalamus-harness".into(),
        harness: "opencode".into(),
        native_session: "ses_native".into(),
        project_root: scratch_root_string(),
        model: json!({"provider": "anthropic", "model": "claude-opus-5-5"}),
        plan: json!({}),
        plan_identity: "plan-1".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    }
}

fn prepare_params() -> Value {
    json!({
        "agent_id": "agent_head",
        "runner_module": "thalamus-harness",
        "project_root": scratch_root_string(),
        "model": {"provider": "anthropic", "model": "claude-opus-5-5"},
    })
}

#[test]
fn prepare_reads_the_same_move_as_adopt() {
    let request = decode_prepare_request(prepare_params()).unwrap();
    let resolved = resolve_prepare_request(&request, None).unwrap();
    assert_eq!(resolved.agent_id, "agent_head");
    assert_eq!(resolved.runner_module, "thalamus-harness");
    assert_eq!(
        resolved.model,
        ModelRef {
            provider: "anthropic".into(),
            model: "claude-opus-5-5".into(),
            variant: None,
            service_tier: None,
        }
    );

    let mut extra = prepare_params();
    extra["owner"] = json!("someone");
    assert_eq!(
        decode_prepare_request(extra).unwrap_err().code,
        "invalid_params"
    );
}

#[test]
fn prepare_fills_omitted_fields_from_the_recorded_binding() {
    let binding = prepared_binding();
    let request = decode_prepare_request(json!({"agent_id": "agent_head"})).unwrap();
    let resolved = resolve_prepare_request(&request, Some(&binding)).unwrap();
    assert_eq!(resolved.runner_module, binding.runner_module);
    assert_eq!(resolved.project_root, binding.project_root);
    assert_eq!(
        serde_json::to_value(&resolved.model).unwrap(),
        binding.model
    );

    // Without a binding, an omitted field names itself.
    let error = resolve_prepare_request(&request, None).unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert!(error.message.contains("runner_module"), "{}", error.message);

    // A resolved move is checked the way an adopt is.
    let mut bad = request.clone();
    bad.project_root = Some("relative/path".into());
    let error = resolve_prepare_request(&bad, Some(&binding)).unwrap_err();
    assert_eq!(error.code, "invalid_params");
}

#[test]
fn the_prepared_plan_file_stays_inside_the_agent_directory() {
    let dir = std::path::Path::new("/data");
    assert_eq!(
        prepared_plan_path(dir, "agent_head").unwrap(),
        dir.join("runner-heads")
            .join("agent_head")
            .join("prepared.json")
    );
    for agent_id in ["", ".", "..", "a/b", "a\\b"] {
        assert_eq!(
            prepared_plan_path(dir, agent_id).unwrap_err().code,
            "invalid_params",
            "{agent_id:?}"
        );
    }
}

/// A compacting head plan as the adopt path composes it.
fn compacting_head_plan() -> Value {
    let mc_compacting =
        json!({"provider": "magic-context", "preset": "head", "params": {"compacting": true}});
    json!({
        "tool_items": [
            {"provider": "aft", "preset": "head", "params": {"behavior": "interactive"}},
            mc_compacting,
            {"provider": prefrontal_core::MODULE_ID, "preset": "runner_head", "params": {"exclude": ["web_search"]}},
        ],
        "system_text_items": [
            {"provider": prefrontal_core::MODULE_ID, "preset": "head", "params": {"model": {"provider": "anthropic", "id": "claude"}}},
            {"provider": "aft", "preset": "head", "params": {}},
            mc_compacting,
        ],
        "compaction_item": {"provider": "magic-context", "preset": "head", "params": {}},
        "step_transform_items": [],
        "composition": {
            "providers": [
                {"provider": "aft", "tools": [{"name": "read", "capabilities": []}]},
                {"provider": "magic-context", "tools": [{"name": "ctx_search", "capabilities": []}]},
                {"provider": prefrontal_core::MODULE_ID, "tools": []},
            ],
            "step_transform_items": [],
            "compaction": {"provider": "magic-context"},
        },
        "composition_digest": "digest-1",
    })
}

fn prepared(plan: &Value) -> PreparedRunnerHeadPlan {
    PreparedRunnerHeadPlan {
        agent_id: "agent_head".into(),
        runner_module: "thalamus-harness".into(),
        project_root: scratch_root_string(),
        model: ModelRef {
            provider: "anthropic".into(),
            model: "claude".into(),
            variant: None,
            service_tier: None,
        },
        plan: plan.clone(),
        plan_identity: plan::plan_identity(plan).unwrap(),
        composition_digest: "digest-1".into(),
        prepared_at_ms: 7,
        notice_hold: None,
    }
}

fn write_prepared(dir: &std::path::Path, prepared: &PreparedRunnerHeadPlan) {
    write_prepared_plan(
        &prepared_plan_path(dir, &prepared.agent_id).unwrap(),
        prepared,
    )
    .unwrap();
}

#[test]
fn prepare_then_adopt_sends_the_recorded_bytes() {
    let scratch = prefrontal_test_support::ScratchDir::new("runner-head-prepared");
    let dir = scratch.path().to_path_buf();
    let plan = compacting_head_plan();
    // No prepared plan yet: adopt would behave as before.
    assert!(load_prepared_plan(&dir, "agent_head").unwrap().is_none());
    write_prepared(&dir, &prepared(&plan));
    let loaded = load_prepared_plan(&dir, "agent_head").unwrap().unwrap();
    assert_eq!(loaded.plan, plan);
    // The fresh composition matches: adopt sends the recorded bytes.
    let sent = select_prepared_plan(&loaded, &plan, "agent_head").unwrap();
    assert_eq!(sent, plan);
}

#[test]
fn a_tampered_prepared_plan_is_refused_never_sent() {
    let scratch = prefrontal_test_support::ScratchDir::new("runner-head-tampered");
    let dir = scratch.path().to_path_buf();
    let path = prepared_plan_path(&dir, "agent_head").unwrap();
    let plan = compacting_head_plan();
    write_prepared(&dir, &prepared(&plan));
    // A hand-edited file disagrees with the identity it claims.
    let mut tampered: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    tampered["plan"]["composition_digest"] = json!("someone-elses-digest");
    std::fs::write(&path, serde_json::to_vec_pretty(&tampered).unwrap()).unwrap();
    assert_eq!(
        load_prepared_plan(&dir, "agent_head").unwrap_err().code,
        "runner_head_prepared_invalid"
    );
    // A file for another agent is not this agent's prepared plan.
    let foreign_scratch = prefrontal_test_support::ScratchDir::new("runner-head-foreign");
    let foreign_dir = foreign_scratch.path().to_path_buf();
    let mut foreign = prepared(&plan);
    foreign.agent_id = "someone_else".into();
    write_prepared_plan(
        &prepared_plan_path(&foreign_dir, "someone_else").unwrap(),
        &foreign,
    )
    .unwrap();
    assert_eq!(
        load_prepared_plan(&foreign_dir, "agent_head").unwrap(),
        None,
        "another agent's file is not this agent's prepared plan"
    );
}

#[test]
fn a_changed_provider_digest_refuses_plan_changed_naming_the_items() {
    let plan = compacting_head_plan();
    let loaded = prepared(&plan);
    assert!(changed_plan_items(&plan, &plan).is_empty());

    // Magic Context serves another tool: the export's replay would differ.
    let mut catalog_changed = plan.clone();
    catalog_changed["composition"]["providers"][1]["tools"] = json!([{"name": "ctx_search", "capabilities": []}, {"name": "ctx_new", "capabilities": []}]);
    assert_eq!(
        changed_plan_items(&plan, &catalog_changed),
        vec!["composition:magic-context"]
    );
    let error = select_prepared_plan(&loaded, &catalog_changed, "agent_head").unwrap_err();
    assert_eq!(error.code, "plan_changed");
    assert!(
        error.message.contains("composition:magic-context"),
        "{}",
        error.message
    );
    assert!(error.message.contains("prepare again"), "{}", error.message);

    // The compacting params are gone: adopt would send a plain head plan.
    let mut decompacted = plan.clone();
    for list in ["tool_items", "system_text_items"] {
        for item in decompacted[list].as_array_mut().unwrap() {
            if item["provider"] == "magic-context" {
                item["params"] = json!({});
            }
        }
    }
    decompacted
        .as_object_mut()
        .unwrap()
        .remove("compaction_item");
    decompacted["composition"]
        .as_object_mut()
        .unwrap()
        .remove("compaction");
    let changed = changed_plan_items(&plan, &decompacted);
    assert!(
        changed.contains(&"tool_items:magic-context".to_owned()),
        "{changed:?}"
    );
    assert!(
        changed.contains(&"system_text_items:magic-context".to_owned()),
        "{changed:?}"
    );
    assert!(
        changed.contains(&"compaction_item".to_owned()),
        "{changed:?}"
    );
    let error = select_prepared_plan(&loaded, &decompacted, "agent_head").unwrap_err();
    assert_eq!(error.code, "plan_changed");
    assert!(error.message.contains("agent_head"), "{}", error.message);
    assert!(
        error.message.contains("redo the export"),
        "{}",
        error.message
    );

    // A model change moves the head persona item.
    let mut remodeled = plan.clone();
    remodeled["system_text_items"][0]["params"]["model"]["id"] = json!("opus-6");
    assert_eq!(
        changed_plan_items(&plan, &remodeled),
        vec![prefrontal_core::module_name!("system_text_items:", "")]
    );
}

/// A store with one live head, `head-a`, for the notice-hold tests.
fn hold_store() -> (
    prefrontal_core_store::AlfonsoCoreStore,
    prefrontal_test_support::ScratchDir,
) {
    let dir = prefrontal_test_support::ScratchDir::new("runner-head-hold");
    let path = dir.path().join("store.sqlite");
    let store = prefrontal_core_store::open_migrated_for_tests(
        &prefrontal_core_store::dev_descriptor("runner-head-hold", path.to_string_lossy()),
    )
    .unwrap();
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('test-machine','local','local')", []).unwrap();
    conn.execute(
        "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
         VALUES('head-a','Head','fixture','head','project-fixture','test-machine','pi','{\"session\":\"session-a\"}',1,'live',1,1)",
        [],
    )
    .unwrap();
    (store, dir)
}

fn user_layer(store: &prefrontal_core_store::AlfonsoCoreStore) -> Option<i64> {
    let key = prefrontal_core_store::inbox::DndLayerKey::UserAgent("head-a".into());
    store
        .inbox_dnd_layers_for("head-a")
        .unwrap()
        .into_iter()
        .find(|layer| layer.key == key)
        .and_then(|layer| layer.until_ms)
}

#[test]
fn a_move_hold_holds_the_heads_notices_and_lifting_it_clears_the_layer() {
    let (store, _dir) = hold_store();
    let now = 1_000_000;
    let hold = place_notice_hold(&store, "head-a", 30, now)
        .unwrap()
        .unwrap();
    assert_eq!(
        hold,
        NoticeHold {
            until_ms: now + 30 * 60_000,
            previous_until_ms: None
        }
    );
    assert_eq!(user_layer(&store), Some(hold.until_ms));
    assert_eq!(
        lift_notice_hold(&store, "head-a", hold, now + 1).unwrap(),
        "lifted"
    );
    // A cleared layer stays stored until its expiry write, ended at the clear.
    assert!(user_layer(&store).is_none_or(|until| until <= now + 1));
}

#[test]
fn a_move_hold_respects_the_users_own_do_not_disturb() {
    let (store, _dir) = hold_store();
    let now = 1_000_000;
    let key = prefrontal_core_store::inbox::DndLayerKey::UserAgent("head-a".into());
    // The user's layer already covers the window: nothing to hold or lift.
    store
        .inbox_dnd_set(&key, now + 120 * 60_000, now)
        .unwrap()
        .unwrap();
    assert_eq!(place_notice_hold(&store, "head-a", 30, now).unwrap(), None);
    assert_eq!(user_layer(&store), Some(now + 120 * 60_000));

    // A shorter user layer is extended for the move, then given back.
    store
        .inbox_dnd_set(&key, now + 10 * 60_000, now)
        .unwrap()
        .unwrap();
    let hold = place_notice_hold(&store, "head-a", 30, now)
        .unwrap()
        .unwrap();
    assert_eq!(hold.previous_until_ms, Some(now + 10 * 60_000));
    assert_eq!(
        lift_notice_hold(&store, "head-a", hold, now + 1).unwrap(),
        "restored"
    );
    assert_eq!(user_layer(&store), Some(now + 10 * 60_000));

    // A layer the user changed during the move is left as they set it.
    let hold = place_notice_hold(&store, "head-a", 30, now + 2)
        .unwrap()
        .unwrap();
    store
        .inbox_dnd_set(&key, now + 300 * 60_000, now + 3)
        .unwrap()
        .unwrap();
    assert_eq!(
        lift_notice_hold(&store, "head-a", hold, now + 4).unwrap(),
        "changed_since"
    );
    assert_eq!(user_layer(&store), Some(now + 300 * 60_000));
}

#[test]
fn temporary_notice_hold_does_not_replace_indefinite_user_dnd() {
    use prefrontal_core_store::inbox::{DndLayerKey, MoveHoldOwner};

    let (store, _dir) = hold_store();
    let now = 1_000_000;
    let key = DndLayerKey::UserAgent("head-a".into());
    store
        .inbox_dnd_set_for(&key, None, now, MoveHoldOwner::Person)
        .unwrap()
        .unwrap();
    let before = store.inbox_dnd_layers_for("head-a").unwrap();
    assert_eq!(place_notice_hold(&store, "head-a", 30, now).unwrap(), None);
    assert_eq!(store.inbox_dnd_layers_for("head-a").unwrap(), before);
}

#[test]
fn lifting_a_move_hold_preserves_dnd_changed_while_the_writer_waits() {
    use prefrontal_core_store::inbox::DndLayerKey;
    use std::{
        thread,
        time::{Duration, Instant},
    };

    for previous in [None, Some(10_000)] {
        let (store, dir) = hold_store();
        let key = DndLayerKey::UserAgent("head-a".into());
        if let Some(previous) = previous {
            store.inbox_dnd_set(&key, previous, 1_000).unwrap().unwrap();
        }
        let hold = place_notice_hold(&store, "head-a", 30, 2_000)
            .unwrap()
            .unwrap();
        let mut conn = rusqlite::Connection::open(dir.path().join("store.sqlite")).unwrap();
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        tx.execute(
            "UPDATE inbox_dnd_layer SET until_ms=9999999, updated_at_ms=3000
             WHERE layer='user_agent' AND agent_id='head-a'",
            [],
        )
        .unwrap();

        thread::scope(|scope| {
            let writes = store.writer_access_call_count();
            let lift = scope.spawn(|| lift_notice_hold(&store, "head-a", hold, 4_000));
            // SQLite readers still see the old deadline until the user's write
            // commits. Wait for the lift to enter the store's write path first.
            let start = Instant::now();
            while store.writer_access_call_count() == writes
                && !lift.is_finished()
                && start.elapsed() < Duration::from_secs(2)
            {
                thread::yield_now();
            }
            let waiting = store.writer_access_call_count() > writes;
            tx.commit().unwrap();
            assert!(waiting);
            assert_eq!(lift.join().unwrap().unwrap(), "changed_since");
        });
        assert_eq!(user_layer(&store), Some(9_999_999));
    }
}

#[test]
fn a_move_hold_is_bounded() {
    let (store, _dir) = hold_store();
    for minutes in [0, MAX_HOLD_MINUTES + 1] {
        assert_eq!(
            place_notice_hold(&store, "head-a", minutes, 1)
                .unwrap_err()
                .code,
            "invalid_params"
        );
    }
}

#[test]
fn an_attach_names_the_harness_its_runner_hosts() {
    let root = scratch_root_string();
    let request = |harness: &str| {
        json!({
            "harness": harness,
            "session": "fa4e0000-0000-7000-8000-000000000016",
            "project_root": root,
            "model": {"provider": "anthropic", "model": "claude-opus-5-5", "variant": "high"},
        })
    };
    let attach = decode_attach_request("thalamus-harness", request("pi")).unwrap();
    assert_eq!(attach.session, "fa4e0000-0000-7000-8000-000000000016");
    assert_eq!(attach.model.variant.as_deref(), Some("high"));
    // A runner attaches only the harness it hosts, and only listed runners attach.
    for (runner, harness) in [
        ("thalamus-pi", "pi"),
        ("thalamus-pi", "opencode"),
        ("thalamus-harness", "opencode"),
        ("broca", "pi"),
    ] {
        assert_eq!(
            decode_attach_request(runner, request(harness))
                .unwrap_err()
                .code,
            "runner_head_unsupported_harness",
            "{runner} {harness}"
        );
    }
    let mut relative = request("pi");
    relative["project_root"] = json!("relative/root");
    assert_eq!(
        decode_attach_request("thalamus-harness", relative)
            .unwrap_err()
            .code,
        "invalid_params"
    );
    let mut unknown = request("pi");
    unknown["agent_id"] = json!("agent_x");
    assert_eq!(
        decode_attach_request("thalamus-harness", unknown)
            .unwrap_err()
            .code,
        "invalid_params"
    );
}

mod fresh_start {
    use crate::flow_relay::FlowScopeDirectory;
    mod hire_start_roles {
        include!("runner_head/hire_start_roles.rs");
    }
    mod probe {
        use crate::runner_head::core_send_request;
        use crate::runner_head::AdoptRequest;
        use crate::runner_head::RunnerHeadPort;
        use crate::runner_head::OP_HOST_START;
        use crate::runner_head::OP_SESSION_ADOPT;
        use crate::runner_head::OP_SESSION_SEND;
        use crate::runner_head_runtime::RunnerHeadPlanTarget;
        use crate::runner_head_runtime::RunnerHeadStartBackend;
        use crate::runtime_tests::others::runner_head::describe;
        use crate::runtime_tests::others::runner_head::fresh_start::fixture;
        use crate::runtime_tests::others::runner_head::fresh_start::Backend;
        use crate::runtime_tests::others::runner_head::model;
        use async_trait::async_trait;
        use prefrontal_core_store::agent_registry::AgentResidence;
        use prefrontal_core_store::agent_registry::AgentRole;
        use prefrontal_core_store::agent_registry::CreateAgentRow;
        use prefrontal_core_store::agent_registry::ResidenceHarness;
        use prefrontal_core_store::agent_registry::ResidenceState;
        use serde_json::json;
        use serde_json::Value;
        use std::sync::Arc;
        use subc_protocol::ErrorBody;

        use crate::runner_head::select_plan_model;
        include!("runner_head/runner_head_probe_tests.rs");
    }
    use crate::runner_head::AdoptRequest;
    use crate::runner_head::RunnerHeadPort;
    use crate::runner_head::StartFailure;
    use crate::runner_head::OP_HOST_START;
    use crate::runner_head::OP_LOCATE;
    use crate::runner_head::OP_SESSION_ADOPT;
    use crate::runner_head::OP_SESSION_SEND;
    use crate::runtime_tests::others::runner_head::describe;
    use crate::runtime_tests::others::runner_head::model;
    use async_trait::async_trait;
    use serde_json::json;
    use serde_json::Value;
    use std::sync::Mutex;
    use subc_protocol::ErrorBody;

    use crate::runtime_tests::others::runner_head::prepared_binding;

    use crate::runner_head::select_plan_model;
    mod selection {
        use crate::runner_head::AdoptRequest;
        use std::sync::Arc;

        use crate::runner_head::ModelRef;
        use crate::runtime_tests::others::runner_head::fresh_start::Backend;
        use std::sync::Mutex;
        use subc_protocol::ErrorBody;

        use crate::fetch_plan::plan;
        use crate::runner_head::binding_model;
        use crate::runner_head::core_send_request;
        use crate::runner_head::PrepareRequest;
        use crate::runner_head::RunnerHeadPort;
        use crate::runner_head::OP_SET_MODEL;
        use crate::runner_head_runtime::RunnerHeadPlanTarget;
        use crate::runner_head_runtime::RunnerHeadStartBackend;
        use crate::runtime_tests::others::runner_head::describe;
        use crate::runtime_tests::others::runner_head::fresh_start::fixture;
        use crate::runtime_tests::others::runner_head::model;
        use async_trait::async_trait;
        use prefrontal_core_store::agent_registry::ResidenceHarness;
        use serde_json::json;
        use serde_json::Value;
        use std::sync::atomic::Ordering;

        use crate::runner_head::resolve_prepare_request;
        use crate::runner_head::select_plan_model;
        include!("runner_head/runner_head_selection_tests.rs");
    }
    mod broca {
        use crate::flow_relay::FlowScopeDirectory;
        use crate::runner_head::binding_model;
        use crate::runner_head::AdoptRequest;
        use crate::runner_head::RunnerHeadPort;
        use crate::runner_head::OP_SESSION_SEND;
        use crate::runner_head_runtime::RunnerHeadPlanTarget;
        use crate::runtime_tests::others::runner_head::fresh_start::Backend;
        use crate::runtime_tests::others::runner_head::fresh_start::StandInRunner;
        use async_trait::async_trait;
        use prefrontal_core_store::agent_registry::AgentResidence;
        use prefrontal_core_store::agent_registry::AgentRole;
        use prefrontal_core_store::agent_registry::CreateAgentRow;
        use prefrontal_core_store::agent_registry::ResidenceHarness;
        use prefrontal_core_store::agent_registry::ResidenceState;
        use serde_json::Value;
        use std::sync::atomic::AtomicBool;
        use std::sync::atomic::AtomicUsize;
        use std::sync::atomic::Ordering;
        use std::sync::Arc;
        use std::sync::Mutex;
        use subc_protocol::ErrorBody;

        use crate::runtime_tests::others::runner_head::fresh_start::fixture;
        use crate::runtime_tests::others::runner_head::model;
        use serde_json::json;

        use crate::runner_head::select_plan_model;
        include!("runner_head/runner_head_broca_tests.rs");
    }
    use crate::runner_head_runtime::{RunnerHeadPlanTarget, RunnerHeadStartBackend};
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use std::sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    };

    struct StandInRunner {
        store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
        agent_id: String,
        calls: Arc<Mutex<Vec<(String, Value)>>>,
        fail_adopt_once: Arc<AtomicBool>,
        refusal_once: Arc<Mutex<Option<(&'static str, subc_client_rs::CallError)>>>,
    }

    #[async_trait]
    impl RunnerHeadPort for StandInRunner {
        async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
            self.call_classified(method, params)
                .await
                .map_err(|failure| failure.error)
        }

        async fn host_start(&self, params: Value) -> Result<Value, StartFailure> {
            self.call_classified(OP_HOST_START, params).await
        }
    }

    impl StandInRunner {
        async fn call_classified(
            &self,
            method: &str,
            params: Value,
        ) -> Result<Value, StartFailure> {
            let binding = self
                .store
                .runner_head_binding(&self.agent_id)
                .unwrap()
                .unwrap();
            let residence = self
                .store
                .get_agent_row(&self.agent_id)
                .unwrap()
                .unwrap()
                .residence
                .unwrap();
            assert!(matches!(
                residence.harness,
                ResidenceHarness::OpenCode2
                    | ResidenceHarness::ClaudeCode
                    | ResidenceHarness::Broca
            ));
            assert_eq!(
                serde_json::from_str::<Value>(&residence.address_json).unwrap()["session"],
                binding.native_session
            );
            if !params["plan"].is_null() {
                assert_eq!(binding.plan, params["plan"]);
            } else {
                assert!(binding.adopted_at_ms.is_some());
            }
            self.calls.lock().unwrap().push((method.into(), params));
            let mut refusal = self.refusal_once.lock().unwrap();
            if refusal.as_ref().is_some_and(|(op, _)| *op == method) {
                return Err(crate::runner_head_runtime::classify_start_call_error(
                    method,
                    refusal.take().unwrap().1,
                ));
            }
            drop(refusal);
            if matches!(method, OP_SESSION_ADOPT | OP_SESSION_SEND)
                && self.fail_adopt_once.swap(false, Ordering::SeqCst)
            {
                return Err(ErrorBody::new(
                    "runner_head_outcome_unknown",
                    "stand-in transport failure",
                )
                .into());
            }
            Ok(if method == OP_SESSION_SEND {
                json!({"state": "active", "run_id": "run-first"})
            } else if method == OP_HOST_START {
                json!(cortexkit_role_llm_runner::host_start::HostStartReply::new(
                    binding.plan_identity
                ))
            } else {
                json!(cortexkit_role_llm_runner::adopt::AdoptReply::new(
                    binding.plan_identity
                ))
            })
        }
    }

    struct Backend {
        store: Arc<prefrontal_core_store::AlfonsoCoreStore>,
        calls: Arc<Mutex<Vec<(String, Value)>>>,
        fail_adopt_once: Arc<AtomicBool>,
        refusal_once: Arc<Mutex<Option<(&'static str, subc_client_rs::CallError)>>>,
        plan_revision: AtomicUsize,
        compositions: AtomicUsize,
        syncs: AtomicUsize,
        broca_describe: Option<Value>,
        changing_transform:
            Option<Arc<crate::fetch_plan::step_transform::tests::ChangingDeclaration>>,
        aft_calls: Option<Arc<Mutex<Vec<(subc_protocol::BindIdentity, String)>>>>,
        context_catalog_late: Option<(usize, bool)>,
        fail_sync_once: AtomicBool,
        /// Sessions registered with Entorhinal, in order.
        registered: Mutex<Vec<String>>,
    }

    fn stamp_current_plan(
        plan: &mut crate::fetch_plan::plan::FetchPlan,
        model: &crate::runner_head::ModelRef,
    ) {
        // A step-transform-only fixture plan has no core item of its own.
        if plan.value["system_text_items"]
            .as_array()
            .is_none_or(Vec::is_empty)
        {
            plan.value["system_text_items"] = json!([{
                "provider":prefrontal_core::MODULE_ID,
                "preset":"head",
                "params":{"model":model.plan_model().to_value()}
            }]);
        }
        let items = plan.value["system_text_items"].as_array_mut().unwrap();
        let core = items
            .iter_mut()
            .find(|item| {
                item["provider"]
                    .as_str()
                    .is_some_and(prefrontal_core::is_self)
            })
            .expect("a current head plan has a core system-text item");
        core["params"][crate::forwarding_provider::system_text::OPTIONS_PARAM] = json!({});
        plan.identity = crate::fetch_plan::plan::plan_identity(&plan.value).unwrap();
    }

    #[async_trait]
    impl RunnerHeadStartBackend for Backend {
        async fn compose_probe(
            &self,
            request: &AdoptRequest,
            target: &RunnerHeadPlanTarget,
            compaction: bool,
        ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
            let mut plan = self.compose(request, target, compaction).await?;
            plan.value["tool_items"] = json!([{ "provider":"aft","preset":"reader","params":{"scope":"read"}},
                {"provider":prefrontal_core::MODULE_ID,"preset":"runner_head","params":{}}]);
            plan.identity = crate::fetch_plan::plan::plan_identity(&plan.value).unwrap();
            Ok(plan)
        }
        async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
            assert!(matches!(
                request.runner_module.as_str(),
                "thalamus-harness" | "broca"
            ));
            let residence = self
                .store
                .get_agent_row(&request.agent_id)
                .unwrap()
                .unwrap()
                .residence
                .unwrap();
            let (harness, session) =
                crate::runner_head_runtime::movable_session(&request.agent_id, &residence)?;
            self.store.reconcile_session_scopes(2, 60_000).unwrap();
            let scope = self.store.resolve_head_scope(&session).unwrap();
            assert_eq!(scope.harness, harness);
            assert_eq!(scope.agent_id, request.agent_id);
            Ok(RunnerHeadPlanTarget {
                harness,
                native_session: session,
                root: request.project_root.clone().into(),
                port: Box::new(StandInRunner {
                    store: self.store.clone(),
                    agent_id: request.agent_id.clone(),
                    calls: self.calls.clone(),
                    fail_adopt_once: self.fail_adopt_once.clone(),
                    refusal_once: self.refusal_once.clone(),
                }),
                head_scope: scope,
                describe: self
                    .broca_describe
                    .clone()
                    .unwrap_or_else(|| describe(&["plans", "adopt"])),
                runner_capabilities: Default::default(),
            })
        }
        async fn compose(
            &self,
            request: &AdoptRequest,
            target: &RunnerHeadPlanTarget,
            compaction: bool,
        ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
            self.compositions.fetch_add(1, Ordering::SeqCst);
            if let Some((timeouts, cached)) = self.context_catalog_late {
                return crate::runtime_tests::others::fetch_plan_compaction::runner_head_plan_with_late_catalog(
                    &request.model,
                    timeouts,
                    true,
                    cached,
                )
                .await;
            }
            if let Some(calls) = &self.aft_calls {
                return broca::preflighted_broca_plan(request, target, calls.clone()).await;
            }
            if target.harness == "claude-code" {
                assert!(
                    compaction,
                    "the production benchmark gate decides compaction"
                );
                let mut plan =
                    crate::runtime_tests::others::fetch_plan_compaction::claude_code_head_plan(
                        &request.model.plan_model(),
                    )
                    .await;
                stamp_current_plan(&mut plan, &request.model);
                return Ok(plan);
            }
            if let Some(describe) = &self.broca_describe {
                let mut plan = if let Some(provider) = &self.changing_transform {
                    provider.compose().await
                } else {
                    crate::runtime_tests::others::fetch_plan_compaction::broca_head_plan(describe)
                        .await
                };
                stamp_current_plan(&mut plan, &request.model);
                select_plan_model(&mut plan, describe, &request.model)?;
                return Ok(plan);
            }
            let sender = cortexkit_role_llm_runner::delivery_order::PlanSender::new("occipital");
            let mut value = json!({"tool_items": [], "system_text_items": [
                {"provider":prefrontal_core::MODULE_ID, "params":{"options":{}}}
            ],
                "readers": ["thalamus-harness", "occipital"], "senders": [sender]});
            value["senders"][0]["succeeds"] = json!("thalamus-harness");
            if compaction && self.broca_describe.is_none() {
                value["compaction_item"] = json!({"provider": "magic-context"});
            }
            let revision = self.plan_revision.load(Ordering::SeqCst);
            let identity = if revision == 0 {
                "start-plan".into()
            } else {
                value["revision"] = json!(revision);
                format!("start-plan-{revision}")
            };
            Ok(crate::fetch_plan::plan::FetchPlan {
                catalog_guard: None,
                module_hooks: Default::default(),
                head_route_projection: None,
                app_server_state: crate::fetch_plan::app_server::State::from_plan(&value),
                tool_routes: Default::default(),
                value,
                identity,
                composition_digest: "composition".into(),
                tool_names: vec![],
                provider_observations: Default::default(),
                left_out_providers: None,
                retained_providers: Default::default(),
                unavailable_system_text: Default::default(),
                system_text_preset_required: None,
                provider_fingerprints: Default::default(),
                tool_definitions: Default::default(),
            })
        }
        async fn sync_binding(&self) -> Result<(), ErrorBody> {
            self.syncs.fetch_add(1, Ordering::SeqCst);
            if self.fail_sync_once.swap(false, Ordering::SeqCst) {
                return Err(ErrorBody::new(
                    "runner_head_not_sent",
                    "stand-in binding sync failure",
                ));
            }
            Ok(())
        }
        async fn register(&self, binding: &prefrontal_core_store::runner_head::RunnerHeadBinding) {
            self.registered
                .lock()
                .unwrap()
                .push(binding.native_session.clone());
        }
    }

    fn fixture(
        harness: ResidenceHarness,
    ) -> (
        crate::manager_runtime::ManagerRuntime,
        Backend,
        Value,
        prefrontal_test_support::ScratchDir,
    ) {
        let dir = prefrontal_test_support::ScratchDir::new("runner-head-start");
        let path = dir.path().join("store.sqlite");
        let store = Arc::new(
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "runner-head-start",
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        let machine = store.ensure_local_machine_binding().unwrap();
        let address_json = if prefrontal_core_store::agent_registry::is_thalamus_runner_head_harness(
            harness.as_str(),
        ) {
            r#"{"session":"ses_operator_chosen"}"#.to_owned()
        } else {
            r#"{"server":"local","session":"ses_old","version":1}"#.to_owned()
        };
        let agent = store
            .create_agent_row(&CreateAgentRow {
                name: "Start Head".into(),
                tag: "start-head".into(),
                role: AgentRole::Head,
                project_id: Some("project-start".into()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness,
                    address_json,
                    epoch: 3,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
        let params =
            json!({"agent_id": agent.agent_id, "model": model(), "project_root": dir.path()});
        let runtime = crate::manager_runtime::ManagerRuntime::new_for_tests(
            store.clone(),
            dir.path().join("subc.json"),
            path,
            dir.path().to_owned(),
        );
        runtime.shared_projects_consumer().store(Arc::new(
            crate::task_lifecycle::launch_admission::tests::FixtureRootAuthority(
                "project-start".into(),
                Some(true),
            ),
        ));
        let backend = Backend {
            store,
            calls: Default::default(),
            fail_adopt_once: Default::default(),
            refusal_once: Default::default(),
            plan_revision: AtomicUsize::new(0),
            compositions: AtomicUsize::new(0),
            syncs: AtomicUsize::new(0),
            broca_describe: None,
            changing_transform: None,
            aft_calls: None,
            context_catalog_late: None,
            fail_sync_once: AtomicBool::new(false),
            registered: Default::default(),
        };
        (runtime, backend, params, dir)
    }

    #[tokio::test]
    async fn start_refuses_an_unapproved_head_folder_before_runner_calls() {
        use crate::task_lifecycle::launch_admission::tests::FixtureRootAuthority;
        let (runtime, backend, params, _dir) = fixture(ResidenceHarness::OpenCode2);
        runtime
            .shared_projects_consumer()
            .store(Arc::new(FixtureRootAuthority(
                "project-start".into(),
                Some(false),
            )));
        let error = runtime
            .runner_head_start_using(params, &backend)
            .await
            .unwrap_err();
        assert_eq!(error.code, "root_not_approved", "{error:?}");
        assert!(backend.calls.lock().unwrap().is_empty());
    }

    /// Composes every start without the module `silent`, and nothing else.
    struct StartsWithout<'a>(&'a Backend);

    #[async_trait]
    impl RunnerHeadStartBackend for StartsWithout<'_> {
        async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
            self.0.target(request).await
        }
        async fn compose(
            &self,
            request: &AdoptRequest,
            target: &RunnerHeadPlanTarget,
            compaction: bool,
        ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
            self.0.compose(request, target, compaction).await
        }
        async fn compose_start(
            &self,
            request: &AdoptRequest,
            target: &RunnerHeadPlanTarget,
            compaction: bool,
        ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
            use prefrontal_core_store::runner_head_typed::ProviderAbsence;
            let row = ProviderAbsence::left_out(5, "role.describe", "no answer");
            let mut plan = self.compose(request, target, compaction).await?;
            plan.left_out_providers = Some([("silent".to_owned(), row)].into());
            Ok(plan)
        }
        async fn sync_binding(&self) -> Result<(), ErrorBody> {
            self.0.sync_binding().await
        }
        async fn register(&self, binding: &prefrontal_core_store::runner_head::RunnerHeadBinding) {
            self.0.register(binding).await;
        }
    }

    #[tokio::test]
    async fn a_start_records_the_modules_its_plan_goes_without_and_an_adoption_doesnt() {
        for started in [true, false] {
            let (runtime, backend, mut params, _dir) = fixture(ResidenceHarness::OpenCode2);
            let agent = params["agent_id"].as_str().unwrap().to_owned();
            let backend = StartsWithout(&backend);
            if started {
                runtime
                    .runner_head_start_using(params, &backend)
                    .await
                    .unwrap();
            } else {
                params["runner_module"] = json!("thalamus-harness");
                runtime
                    .runner_head_adopt_using(params, &backend)
                    .await
                    .unwrap();
            }
            let store = &backend.0.store;
            let rows = store.typed_runner_head_provider_absence(&agent).unwrap();
            assert_eq!(rows.contains_key("silent"), started);
            assert!(rows
                .values()
                .all(|row| row.is_left_out() && row.absent_since_ms == Some(5)));
            let heads = store.runner_heads_started_without_providers().unwrap();
            assert_eq!(
                heads.get("silent"),
                started.then(|| [agent].into()).as_ref()
            );
        }
    }

    /// The configuration changes while each of the first `changes` plans is
    /// composed: every other plan was read before the change and can't be
    /// recorded, and the rest are refused by their own composition.
    struct ChangesMeanwhile<'a> {
        inner: &'a Backend,
        changes: usize,
        composed: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl RunnerHeadStartBackend for ChangesMeanwhile<'_> {
        async fn target(&self, request: &AdoptRequest) -> Result<RunnerHeadPlanTarget, ErrorBody> {
            self.inner.target(request).await
        }
        async fn compose(
            &self,
            request: &AdoptRequest,
            target: &RunnerHeadPlanTarget,
            compaction: bool,
        ) -> Result<crate::fetch_plan::plan::FetchPlan, ErrorBody> {
            use prefrontal_core_store::catalog_plan::{Guard, Inputs};
            let before = self.composed.fetch_add(1, Ordering::SeqCst);
            let mut plan = self.inner.compose(request, target, compaction).await?;
            if before >= self.changes {
                return Ok(plan);
            }
            if before % 2 == 1 {
                return Err(ErrorBody::new(
                    "configuration_changed",
                    "a plugin's skills changed",
                ));
            }
            plan.catalog_guard = Some(Guard {
                inputs: Inputs {
                    revision: Some(-1),
                    persona_ref: None,
                    local_digest: None,
                    applied_revision: None,
                },
                projection: None,
                persona: None,
                signature: Default::default(),
            });
            Ok(plan)
        }
        async fn sync_binding(&self) -> Result<(), ErrorBody> {
            self.inner.sync_binding().await
        }
        async fn register(&self, binding: &prefrontal_core_store::runner_head::RunnerHeadBinding) {
            self.inner.register(binding).await;
        }
    }

    #[tokio::test]
    async fn a_start_whose_plan_went_out_of_date_composes_a_new_one_up_to_three_times() {
        for (changes, composed, starts) in [(0, 1, true), (1, 2, true), (2, 3, true), (9, 3, false)]
        {
            let (runtime, backend, params, _dir) = fixture(ResidenceHarness::OpenCode2);
            let agent = params["agent_id"].as_str().unwrap().to_owned();
            let backend = ChangesMeanwhile {
                inner: &backend,
                changes,
                composed: Default::default(),
            };
            let result = runtime.runner_head_start_using(params, &backend).await;
            assert_eq!(
                backend.composed.load(Ordering::SeqCst),
                composed,
                "{changes}"
            );
            let binding = backend.inner.store.runner_head_binding(&agent).unwrap();
            if starts {
                result.unwrap();
                assert!(!binding.unwrap().plan_identity.is_empty(), "{changes}");
            } else {
                assert_eq!(result.unwrap_err().code, "configuration_changed");
                assert!(binding.is_none(), "nothing half made stays behind");
            }
        }
    }

    #[tokio::test]
    async fn attach_refuses_an_unapproved_head_folder_before_claiming() {
        use crate::task_lifecycle::launch_admission::tests::FixtureRootAuthority;
        use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};
        let (runtime, backend, params, dir) = fixture(ResidenceHarness::OpenCode2);
        runtime
            .shared_projects_consumer()
            .store(Arc::new(FixtureRootAuthority(
                "project-start".into(),
                Some(false),
            )));
        backend
            .store
            .replace_agent_placement(&PlacementSnapshot {
                watermark: "1".into(),
                last_success_ms: 1,
                lag_ms: 0,
                projects: vec![Placement {
                    rootless: false,
                    project_id: "project-start".into(),
                    workspace_id: None,
                    roots: vec![dir.path().to_string_lossy().into_owned()],
                }],
            })
            .unwrap();
        let runtime = Arc::new(runtime);
        let error = runtime
            .runner_head_attach(
                "thalamus-harness",
                json!({
                    "harness":"pi", "session":"fa4e0000-0000-7000-8000-000000000016",
                    "project_root":dir.path(), "model":model(),
                }),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "root_not_approved", "{error:?}");
        let agent_id = params["agent_id"].as_str().unwrap();
        assert!(backend
            .store
            .runner_head_binding(agent_id)
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn adopt_requires_approval_only_when_changing_the_heads_folder() {
        use crate::task_lifecycle::launch_admission::tests::FixtureRootAuthority;
        let (runtime, backend, mut params, dir) = fixture(ResidenceHarness::OpenCode2);
        runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap();
        runtime
            .shared_projects_consumer()
            .store(Arc::new(FixtureRootAuthority(
                "project-start".into(),
                Some(false),
            )));
        params["runner_module"] = json!("thalamus-harness");
        let other = dir.path().join("other");
        std::fs::create_dir(&other).unwrap();
        let mut moved = params.clone();
        moved["project_root"] = json!(other);
        let error = runtime
            .runner_head_adopt_using(moved, &backend)
            .await
            .unwrap_err();
        assert_eq!(error.code, "root_not_approved", "{error:?}");
        runtime
            .runner_head_adopt_using(params, &backend)
            .await
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn agent_set_persona_records_the_choice_without_advancing_the_applied_revision() {
        use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};
        let (runtime, backend, params, dir) = fixture(ResidenceHarness::OpenCode2);
        let agent = params["agent_id"].as_str().unwrap();
        let target = format!("agent:{agent}");
        backend
            .store
            .replace_agent_placement(&PlacementSnapshot {
                watermark: "1".into(),
                last_success_ms: 1,
                lag_ms: 0,
                projects: vec![Placement {
                    rootless: false,
                    project_id: "project-start".into(),
                    workspace_id: None,
                    roots: vec![dir.path().to_string_lossy().into_owned()],
                }],
            })
            .unwrap();
        let active_hash = || {
            backend
                .store
                .active_persona_revision(&target)
                .unwrap()
                .unwrap()
        };
        runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap();
        probe::seed_probe_persona(&backend.store, agent, dir.path());
        let default = active_hash();
        assert_eq!(
            runtime.head_message_tool(agent, true).unwrap().as_deref(),
            Some("say")
        );

        crate::persona_selection_test_support::publish_picker_catalog(&runtime, dir.path()).await;
        let set = json!({"agent_id":agent,"persona":"@example/persona"});
        let reply = runtime
            .agent_set_persona(set.clone(), Some("operator:test"))
            .await
            .unwrap();
        assert_eq!(reply["plan_sent"], false);
        let configuration = || backend.store.agent_configuration(agent).unwrap().unwrap();
        assert_eq!(configuration().persona_id, "@example/persona");
        assert_eq!(configuration().revision, 1);
        assert!(backend.store.catalog_plan_is_pending(agent).unwrap());
        assert_eq!(active_hash(), default);
        runtime
            .agent_set_persona(set, Some("operator:test"))
            .await
            .unwrap();
        assert_eq!(configuration().revision, 1);

        runtime
            .agent_set_persona(
                json!({"agent_id":agent,"persona":null}),
                Some("operator:test"),
            )
            .await
            .unwrap();
        assert_eq!(active_hash(), default);
        assert_eq!(
            configuration().persona_id,
            prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA
        );
        assert_eq!(configuration().revision, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn agent_set_persona_refuses_a_fonso_that_lives_on_another_computer() {
        let (runtime, backend, params, dir) = fixture(ResidenceHarness::OpenCode2);
        let agent = params["agent_id"].as_str().unwrap();
        crate::persona_selection_test_support::publish_picker_catalog(&runtime, dir.path()).await;
        let mut residence = prefrontal_core_store::entorhinal_residence::EntorhinalResidence {
            agent_id: agent.into(),
            status: "held_elsewhere".into(),
            holder: Some("other-computer".into()),
            holder_box: None,
            holder_name: None,
            epoch: 4,
            observed_at_ms: 1,
        };
        let set = json!({"agent_id":agent,"persona":"@example/persona"});
        let configuration = || backend.store.agent_configuration(agent).unwrap();
        backend
            .store
            .record_entorhinal_residence(&residence)
            .unwrap();
        let refused = runtime
            .agent_set_persona(set.clone(), Some("operator:test"))
            .await
            .unwrap_err();
        assert_eq!(refused.code, "agent_held_elsewhere");
        assert_eq!(
            refused.detail,
            Some(json!({"epoch":4,"holder":"other-computer"}))
        );
        assert!(configuration().is_none());

        residence.status = "held_here".into();
        residence.epoch = 5;
        backend
            .store
            .record_entorhinal_residence(&residence)
            .unwrap();
        runtime
            .agent_set_persona(set, Some("operator:test"))
            .await
            .unwrap();
        assert_eq!(configuration().unwrap().persona_id, "@example/persona");
    }

    #[tokio::test(start_paused = true)]
    async fn agent_set_persona_defaults_to_next_refresh_and_explicit_now_flushes() {
        use crate::runner_head_refresh::{Policy, RefreshAction, RefreshOutcome};
        let (runtime, backend, params, dir) = fixture(ResidenceHarness::OpenCode2);
        let agent = params["agent_id"].as_str().unwrap();
        runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap();
        assert!(backend
            .store
            .runner_head_binding(agent)
            .unwrap()
            .unwrap()
            .adopted_at_ms
            .is_some());

        crate::persona_selection_test_support::publish_picker_catalog(&runtime, dir.path()).await;
        for apply in [None, Some("next_refresh"), Some("now")] {
            let mut request = json!({"agent_id":agent,"persona":"@example/persona"});
            if let Some(apply) = apply {
                request["apply"] = json!(apply);
            }
            let result = runtime
                .agent_set_persona_using(request, Some("operator:test"), |id, policy| async move {
                    assert_eq!(id, agent);
                    assert_eq!(apply, Some("now"));
                    assert_eq!(policy, Some(Policy::Immediately));
                    Ok(RefreshOutcome {
                        status: Value::Null,
                        owner_notice: None,
                        action: RefreshAction::Sent,
                    })
                })
                .await
                .unwrap();
            assert_eq!(result["plan_sent"], apply == Some("now"));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn runner_head_start_refuses_a_late_context_provider_and_retries_a_complete_plan() {
        let (runtime, mut backend, params, _dir) = fixture(ResidenceHarness::OpenCode2);
        backend.context_catalog_late = Some((usize::MAX, false));
        let started = tokio::time::Instant::now();
        let error = runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap_err();
        assert_eq!(error.code, "runner_head_provider_late");
        assert_eq!(started.elapsed(), std::time::Duration::from_secs(75));
        assert_eq!(error.message, "The magic-context module didn't answer its tool.catalog request in time, so the session wasn't started with an incomplete plan. Nothing was sent to the runner. Try again in a minute.");
        assert_eq!(
            error.detail.unwrap(),
            json!({"provider":"magic-context","stage":"tool.catalog","retryable":true})
        );
        assert!(backend.calls.lock().unwrap().is_empty());
        assert!(backend
            .store
            .runner_head_binding(params["agent_id"].as_str().unwrap())
            .unwrap()
            .is_none());

        backend.context_catalog_late = Some((0, false));
        runtime
            .runner_head_start_using(params, &backend)
            .await
            .unwrap();
        let calls = backend.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, OP_HOST_START);
        assert_eq!(calls[1].0, OP_SESSION_ADOPT);
        assert_complete_context_plan(&calls[0].1["plan"]);
    }

    fn assert_complete_context_plan(plan: &Value) {
        assert_eq!(plan["compaction_item"]["provider"], "magic-context");
        assert_eq!(plan["step_transform_items"][0]["provider"], "magic-context");
        let mut providers = std::collections::BTreeSet::new();
        for list in ["tool_items", "system_text_items", "step_transform_items"] {
            for item in plan[list].as_array().unwrap() {
                providers.insert(item["provider"].as_str().unwrap());
            }
        }
        providers.insert(plan["compaction_item"]["provider"].as_str().unwrap());
        let composition_providers: std::collections::BTreeSet<_> = plan["composition"]["providers"]
            .as_array()
            .unwrap()
            .iter()
            .map(|item| item["provider"].as_str().unwrap())
            .collect();
        assert_eq!(composition_providers, providers);
        let fetched: std::collections::BTreeSet<_> = ["tool_items", "system_text_items"]
            .into_iter()
            .flat_map(|list| plan[list].as_array().unwrap())
            .map(|item| item["provider"].as_str().unwrap())
            .collect();
        assert_eq!(composition_providers, fetched);
    }

    #[tokio::test(start_paused = true)]
    async fn runner_head_start_accepts_a_provider_retry_or_its_last_complete_catalog() {
        for (timeouts, cached) in [(1, false), (usize::MAX, true)] {
            let (runtime, mut backend, params, _dir) = fixture(ResidenceHarness::OpenCode2);
            backend.context_catalog_late = Some((timeouts, cached));
            let started = tokio::time::Instant::now();
            runtime
                .runner_head_start_using(params, &backend)
                .await
                .unwrap();
            assert!(started.elapsed() < std::time::Duration::from_secs(75));
            if !cached {
                assert!(started.elapsed() >= std::time::Duration::from_secs(1));
            }
            let calls = backend.calls.lock().unwrap();
            assert_eq!(calls.len(), 2);
            assert_complete_context_plan(&calls[0].1["plan"]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn runner_head_adopt_refuses_a_late_context_provider_before_sending() {
        let (runtime, mut backend, params, _dir) = fixture(ResidenceHarness::OpenCode2);
        backend.context_catalog_late = Some((usize::MAX, false));
        let mut params = params;
        params["runner_module"] = json!("thalamus-harness");
        let error = runtime
            .runner_head_adopt_using(params, &backend)
            .await
            .unwrap_err();
        assert_eq!(error.code, "runner_head_provider_late");
        assert_eq!(error.detail.unwrap()["provider"], "magic-context");
        assert!(backend.calls.lock().unwrap().is_empty());
    }

    #[test]
    fn opencode2_residence_round_trips_through_agent_create_wire_and_store_reopen() {
        assert_runner_residence_round_trip(ResidenceHarness::OpenCode2);
    }

    #[test]
    fn claude_code_residence_round_trips_through_agent_create_wire_and_store_reopen() {
        assert_runner_residence_round_trip(ResidenceHarness::ClaudeCode);
    }

    #[test]
    fn broca_residence_round_trips_and_passes_a_flips_destination_checks() {
        assert_runner_residence_round_trip(ResidenceHarness::Broca);
    }

    fn assert_runner_residence_round_trip(harness: ResidenceHarness) {
        let (runtime, backend, _params, dir) = fixture(ResidenceHarness::OpenCode);
        let machine_id = backend
            .store
            .ensure_local_machine_binding()
            .unwrap()
            .machine_id;
        let params = json!({"role": "assistant", "name": "Runner Resident", "tag": "runner-resident",
            "residence": {"machine_id": machine_id, "harness": harness.as_str(), "address_json": {"session": "ses_chosen_on_create"}}});
        let (_, local) = crate::agent_registry_ops::prepare_identity_relay(
            crate::agent_registry_ops::OP_CREATE,
            params.clone(),
        )
        .unwrap();
        assert_eq!(local.unwrap()["residence"]["harness"], harness.as_str());
        let reply = crate::agent_registry_ops::dispatch(
            crate::agent_registry_ops::OP_CREATE,
            params,
            &backend.store,
        )
        .unwrap();
        assert_eq!(reply["agent"]["residence"]["harness"], harness.as_str());
        let id = reply["agent"]["agent_id"].as_str().unwrap();
        drop(backend);
        drop(runtime);
        let reopened =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "runner-head-start",
                dir.path().join("store.sqlite").to_string_lossy(),
            ))
            .unwrap();
        let residence = reopened
            .get_agent_row(id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        assert_eq!(residence.harness, harness);
        assert_eq!(
            residence.address_json,
            r#"{"session":"ses_chosen_on_create"}"#
        );
        reopened.reconcile_session_scopes(2, 60_000).unwrap();
        let scope = reopened.resolve_head_scope("ses_chosen_on_create").unwrap();
        assert_eq!(scope.harness, harness.as_str());
        use crate::residence::ResidenceDriverRegistry;
        let drivers = crate::residence::StaticResidenceDrivers::new();
        // A residence naming a runner session passes a flip's destination
        // checks, so a forced flip can move a head onto an imported session;
        // one naming no session can't.
        let driver = drivers.driver(harness);
        driver.health(&residence).unwrap();
        driver.materialize(&residence).unwrap();
        let mut sessionless = residence.clone();
        sessionless.address_json = r#"{"project_root":"/tmp"}"#.into();
        let error = driver.health(&sessionless).unwrap_err();
        assert!(
            error.reason.contains("names no session"),
            "{}",
            error.reason
        );
    }

    #[tokio::test]
    async fn locate_returns_the_adopted_runner_and_current_residence_epoch() {
        let (runtime, backend, params, _dir) = fixture(ResidenceHarness::OpenCode2);
        let runtime = Arc::new(runtime);
        let agent_id = params["agent_id"].as_str().unwrap();
        let mut binding = prepared_binding();
        binding.agent_id = agent_id.into();
        binding.harness = "opencode2".into();
        binding.native_session = "ses_operator_chosen".into();
        backend.store.record_runner_head_plan(&binding, 2).unwrap();
        backend
            .store
            .mark_runner_head_adopted(agent_id, &binding.plan_identity, 3)
            .unwrap();
        assert_eq!(
            runtime
                .dispatch(OP_LOCATE, json!({"agent_id": agent_id}))
                .await
                .unwrap(),
            json!({"runner_module":"thalamus-harness", "harness":"opencode2",
                "session":"ses_operator_chosen", "residence_epoch":3})
        );

        let old = backend
            .store
            .get_agent_row(agent_id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        let moved = AgentResidence {
            address_json: r#"{"session":"ses_moved"}"#.into(),
            epoch: 4,
            ..old.clone()
        };
        backend
            .store
            .set_runner_head_residence(agent_id, Some(&old), &moved, 4)
            .unwrap();
        assert_eq!(
            runtime
                .dispatch(OP_LOCATE, json!({"agent_id":agent_id}))
                .await
                .unwrap_err()
                .code,
            "not_on_runner"
        );
        binding.native_session = "ses_moved".into();
        binding.runner_module = "replacement-runner".into();
        backend.store.record_runner_head_plan(&binding, 5).unwrap();
        backend
            .store
            .mark_runner_head_adopted(agent_id, &binding.plan_identity, 6)
            .unwrap();
        assert_eq!(
            runtime
                .dispatch(OP_LOCATE, json!({"agent_id":agent_id}))
                .await
                .unwrap(),
            json!({"runner_module":"replacement-runner", "harness":"opencode2",
                "session":"ses_moved", "residence_epoch":4})
        );
    }

    #[tokio::test]
    async fn locate_refuses_plugin_heads_and_unknown_agents() {
        let (runtime, backend, params, _dir) = fixture(ResidenceHarness::OpenCode);
        let runtime = Arc::new(runtime);
        assert_eq!(
            runtime
                .dispatch(OP_LOCATE, json!({"agent_id":params["agent_id"]}))
                .await
                .unwrap_err()
                .code,
            "not_on_runner"
        );
        assert_eq!(
            runtime
                .dispatch(OP_LOCATE, json!({"agent_id":"agent_missing"}))
                .await
                .unwrap_err()
                .code,
            "no_head"
        );
        let machine = backend.store.ensure_local_machine_binding().unwrap();
        let hiree = backend
            .store
            .create_agent_row(&CreateAgentRow {
                name: "Locate Hiree".into(),
                tag: "locate-hiree".into(),
                role: AgentRole::Hiree,
                project_id: Some("project-start".into()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: machine.machine_id,
                    harness: ResidenceHarness::OpenCode,
                    address_json: r#"{"server":"local","session":"ses_hiree","version":1}"#.into(),
                    epoch: 1,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap();
        // A hired head is a head: one living outside a runner is reported as
        // not on a runner, not as an unknown agent.
        assert_eq!(
            runtime
                .dispatch(OP_LOCATE, json!({"agent_id":hiree.agent_id}))
                .await
                .unwrap_err()
                .code,
            "not_on_runner"
        );
    }

    #[tokio::test]
    async fn fresh_runner_start_can_read_an_empty_board_before_any_turn() {
        for harness in ["opencode2", "claude-code", "broca"] {
            let (runtime, mut backend, mut params, _dir) = fixture(ResidenceHarness::OpenCode2);
            params["harness"] = json!(harness);
            if harness == "broca" {
                params["runner_module"] = json!("broca");
                backend.broca_describe = Some(
                    serde_json::from_slice::<Value>(include_bytes!(
                        "../../../../../test-vectors/broca-head-selection-v2/after/role.describe.json"
                    ))
                    .unwrap()["result"]
                        .clone(),
                );
            }
            let agent = params["agent_id"].as_str().unwrap().to_owned();
            let reply = runtime
                .runner_head_start_using(params, &backend)
                .await
                .unwrap();
            let owner = prefrontal_core::rooms::types::RoomIdentity::new(
                harness,
                reply["session"].as_str().unwrap(),
            );
            let (_, board) = backend
                .store
                .board_agent_state_with_change_seq(&agent, crate::clock::now_ms())
                .unwrap();
            assert_eq!(board.served_seq, 0, "{harness}");
            assert!(board.blocks.is_empty(), "{harness}");
            assert!(crate::agent_registry_ops::is_primary_board_session(
                &backend.store,
                Some(&owner.session_id),
            ));
        }
    }

    #[tokio::test]
    async fn runner_primary_board_survives_core_restart() {
        let (runtime, backend, params, dir) = fixture(ResidenceHarness::OpenCode2);
        let agent = params["agent_id"].as_str().unwrap().to_owned();
        let reply = runtime
            .runner_head_start_using(params, &backend)
            .await
            .unwrap();
        let session = reply["session"].as_str().unwrap();
        let owner = prefrontal_core::rooms::RoomIdentity::new("opencode2", session);
        let written = backend
            .store
            .board_owner_post(
                &owner,
                &serde_json::from_value(
                    json!({"lane":"status","kind":"status","blockId":"status.main","props":{"text":"Working"},"sendId":"restart"}),
                )
                .unwrap(),
            )
            .unwrap();
        drop(backend);
        drop(runtime);
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                "runner-head-start",
                dir.path().join("store.sqlite").to_string_lossy(),
            ))
            .unwrap();
        assert!(crate::agent_registry_ops::is_primary_board_session(
            &store,
            Some(session)
        ));
        let (_, board) = store
            .board_agent_state_with_change_seq(&agent, crate::clock::now_ms())
            .unwrap();
        assert_eq!(json!(board.served_seq), written["seq"]);
        assert_eq!(board.blocks[0].props["text"], "Working");
    }

    #[tokio::test]
    async fn start_mints_a_uuid_session_and_records_it_before_start_and_adopt_without_compaction() {
        let (runtime, backend, params, _dir) = fixture(ResidenceHarness::OpenCode);
        let id = params["agent_id"].as_str().unwrap();
        let before = backend
            .store
            .get_agent_row(id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        let reply = runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap();
        let session = reply["session"].as_str().unwrap();
        assert!(session.starts_with("ses_"));
        let uuid = &session[4..];
        assert_eq!(uuid.len(), 32);
        assert!(uuid.bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert_eq!(&uuid[12..13], "4");
        assert!(matches!(&uuid[16..17], "8" | "9" | "a" | "b"));
        assert_ne!(session, "ses_old");
        let residence = backend
            .store
            .get_agent_row(id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        assert_eq!(residence.epoch, before.epoch + 1);
        let binding = backend.store.runner_head_binding(id).unwrap().unwrap();
        assert_eq!(binding.native_session, session);
        assert!(binding.host_started_at_ms.is_some() && binding.adopted_at_ms.is_some());
        assert_eq!(reply["plan_identity"], "start-plan");
        let scope = backend.store.resolve_head_scope(session).unwrap();
        assert_eq!(reply["scope"]["scope_ref"], scope.scope_ref);
        assert_eq!(reply["scope"]["scope_epoch"], scope.scope_epoch);
        assert_eq!(backend.syncs.load(Ordering::SeqCst), 1);
        let calls = backend.calls.lock().unwrap();
        assert_eq!(
            calls.iter().map(|call| call.0.as_str()).collect::<Vec<_>>(),
            [OP_HOST_START, OP_SESSION_ADOPT]
        );
        assert_eq!(
            serde_json::to_vec(&calls[0].1["plan"]).unwrap(),
            serde_json::to_vec(&calls[1].1["plan"]).unwrap()
        );
        // A fresh start asks composition for compaction; the stand-in adds the
        // item whenever it is asked, so the started plan carries it.
        assert_eq!(
            calls[0].1["plan"]["compaction_item"],
            json!({"provider": "magic-context"})
        );
        assert_eq!(calls[0].1["model"], serde_json::to_value(model()).unwrap());
        assert!(calls[0].1.get("prompt").is_none());
    }

    fn assert_claude_code_binding(backend: &Backend, id: &str) {
        let binding = backend.store.runner_head_binding(id).unwrap().unwrap();
        assert!(crate::agent_registry_ops::is_primary_board_session(
            &backend.store,
            Some(&binding.native_session),
        ));
        assert_eq!(binding.harness, "claude-code");
        assert_eq!(binding.runner_module, "thalamus-harness");
        assert!(binding.host_started_at_ms.is_some());
        assert!(binding.adopted_at_ms.is_some());
        // Claude Code's (thalamus-harness, magic-context) pair is measured.
        assert_eq!(
            binding.plan["compaction_item"],
            json!({"provider": "magic-context", "preset": "head", "params": {}})
        );
        assert!(binding.plan["tool_items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["provider"] == "aft"));
        assert!(binding.plan["system_text_items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| {
                item["provider"] == prefrontal_core::MODULE_ID
                    && item["preset"] == "head"
                    && item["params"]["model"]
                        == json!({"provider":"anthropic", "id":"claude-opus-5-5", "variant":"high"})
            }));
        let calls = backend.calls.lock().unwrap();
        assert_eq!(
            calls.iter().map(|call| call.0.as_str()).collect::<Vec<_>>(),
            [OP_HOST_START, OP_SESSION_ADOPT]
        );
        for (_, request) in calls.iter() {
            assert_eq!(request["plan"], binding.plan);
        }
        assert_eq!(calls[0].1["model"], serde_json::to_value(model()).unwrap());
        assert!(calls[1].1.get("model").is_none());
        assert_eq!(backend.syncs.load(Ordering::SeqCst), 1);
        let scope = backend
            .store
            .resolve_head_scope(&binding.native_session)
            .unwrap();
        assert_eq!(scope.harness, "claude-code");
    }

    #[tokio::test]
    async fn claude_code_start_records_residence_scope_and_plain_plan_before_host_start_and_adopt()
    {
        let (runtime, backend, mut params, _dir) = fixture(ResidenceHarness::OpenCode);
        params["harness"] = json!("claude-code");
        let id = params["agent_id"].as_str().unwrap().to_owned();
        let reply = runtime
            .runner_head_start_using(params, &backend)
            .await
            .unwrap();
        let residence = backend
            .store
            .get_agent_row(&id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        assert_eq!(residence.harness, ResidenceHarness::ClaudeCode);
        assert_eq!(residence.epoch, 4);
        let scope = backend
            .store
            .resolve_head_scope(reply["session"].as_str().unwrap())
            .unwrap();
        assert_eq!(reply["scope"]["scope_epoch"], scope.scope_epoch);
        assert_claude_code_binding(&backend, &id);
        assert_eq!(
            backend
                .store
                .live_runner_head_subscription_bindings()
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn claude_code_adopt_preserves_residence_and_sends_plain_plan_with_tools() {
        let (runtime, backend, mut params, _dir) = fixture(ResidenceHarness::ClaudeCode);
        params["runner_module"] = json!("thalamus-harness");
        let id = params["agent_id"].as_str().unwrap().to_owned();
        let before = backend
            .store
            .get_agent_row(&id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        let reply = runtime
            .runner_head_adopt_using(params, &backend)
            .await
            .unwrap();
        assert_eq!(reply["native_session"], "ses_operator_chosen");
        assert_eq!(
            backend
                .store
                .get_agent_row(&id)
                .unwrap()
                .unwrap()
                .residence
                .unwrap(),
            before
        );
        assert!(reply["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool == "bash"));
        assert_claude_code_binding(&backend, &id);
    }

    #[tokio::test]
    async fn adopt_accepts_the_same_session_after_a_finished_harness_switch() {
        use prefrontal_core_store::runner_head::switch_harness::StartSwitch;

        let (runtime, backend, mut params, _dir) = fixture(ResidenceHarness::ClaudeCode);
        params["runner_module"] = json!("thalamus-harness");
        runtime
            .runner_head_adopt_using(params.clone(), &backend)
            .await
            .unwrap();
        let agent = params["agent_id"].as_str().unwrap();
        let store = &backend.store;
        let source = store.runner_head_binding(agent).unwrap().unwrap();
        let destination = prefrontal_core_store::runner_head::RunnerHeadBinding {
            harness: "opencode2".into(),
            native_session: "ses_000000000000000000000000000000af".into(),
            plan: json!({}),
            plan_identity: "destination-plan".into(),
            host_started_at_ms: None,
            adopted_at_ms: None,
            ..source.clone()
        };
        let switch = "adopt-after-switch";
        let now = crate::clock::now_ms();
        assert_eq!(
            store
                .start_app_runner_head_switch(
                    switch,
                    agent,
                    Some(&source),
                    &destination.harness,
                    &destination.model,
                    now,
                )
                .unwrap(),
            StartSwitch::Held
        );
        assert!(store.mark_runner_head_switch_drained(switch, now).unwrap());
        assert!(store
            .stage_runner_head_switch(switch, &destination, now)
            .unwrap());
        assert_eq!(
            store
                .enter_app_runner_head_switch_postpoint(switch, now)
                .unwrap(),
            prefrontal_core_store::runner_head::switch_harness::app::AppSwitchPostpoint::Entered
        );
        assert!(store.authorize_runner_head_switch_start(switch).unwrap());
        assert!(store
            .record_runner_head_switch_host_start(
                switch,
                &json!({"applied_plan_digest": destination.plan_identity}),
                now,
            )
            .unwrap());
        assert!(store
            .confirm_runner_head_switch_adopted(switch, now)
            .unwrap());
        assert!(store.finish_runner_head_switch(switch, now).unwrap());

        let adopted = runtime
            .runner_head_adopt_using(params, &backend)
            .await
            .unwrap();
        assert_eq!(adopted["native_session"], destination.native_session);
        assert_eq!(adopted["runner_module"], destination.runner_module);
    }

    #[tokio::test]
    async fn start_still_refuses_unknown_harness_without_calling_runner() {
        let (runtime, backend, mut params, _dir) = fixture(ResidenceHarness::OpenCode);
        params["harness"] = json!("unknown-runner");
        let error = runtime
            .runner_head_start_using(params, &backend)
            .await
            .unwrap_err();
        assert_eq!(error.code, "runner_head_unsupported_harness");
        assert!(backend.calls.lock().unwrap().is_empty());
        assert_eq!(backend.compositions.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn start_first_plan_keeps_app_server_and_session_grace_evidence() {
        let (runtime, backend, params, _dir) = fixture(ResidenceHarness::OpenCode);
        let id = params["agent_id"].as_str().unwrap().to_owned();
        runtime
            .runner_head_start_using(params, &backend)
            .await
            .unwrap();
        let calls = backend.calls.lock().unwrap();
        for (_, call) in calls.iter() {
            assert!(call["plan"]["readers"]
                .as_array()
                .unwrap()
                .contains(&json!("occipital")));
            assert_eq!(call["plan"]["senders"][0]["module"], "occipital");
        }
        assert_eq!(calls.len(), 2);
        let binding = backend.store.runner_head_binding(&id).unwrap().unwrap();
        let app: Value = backend
            .store
            .typed_runner_head_app_server(&binding)
            .unwrap()
            .unwrap();
        assert_eq!(app["module"], "occipital");
        assert_eq!(app["sender"]["succeeds"], "thalamus-harness");
    }

    #[tokio::test]
    async fn start_without_host_start_extension_refuses_locally_without_sending() {
        let (runtime, mut backend, params, _dir) = fixture(ResidenceHarness::OpenCode);
        let id = params["agent_id"].as_str().unwrap().to_owned();
        let mut description: cortexkit_role_llm_runner::describe::RoleDescribe =
            serde_json::from_value(describe(&["plans", "adopt"])).unwrap();
        description.extensions = None;
        backend.broca_describe = Some(json!(description));
        let error = runtime
            .runner_head_start_using(params, &backend)
            .await
            .unwrap_err();
        assert_eq!(error.code, "runner_head_host_start_unadvertised");
        assert!(error.message.contains("thalamus-harness"));
        assert!(backend.calls.lock().unwrap().is_empty());
        assert_eq!(backend.compositions.load(Ordering::SeqCst), 0);
        assert_eq!(backend.syncs.load(Ordering::SeqCst), 0);
        assert!(backend.store.runner_head_binding(&id).unwrap().is_none());
    }

    #[tokio::test]
    async fn start_with_host_start_extension_proceeds_and_ignores_unknown_extensions() {
        let (runtime, backend, params, _dir) = fixture(ResidenceHarness::OpenCode);
        runtime
            .runner_head_start_using(params, &backend)
            .await
            .unwrap();
        let calls = backend.calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].0, OP_HOST_START);
        assert_eq!(calls[1].0, OP_SESSION_ADOPT);
        let _: cortexkit_role_llm_runner::host_start::HostStartRequest =
            serde_json::from_value(calls[0].1.clone()).unwrap();
    }

    #[tokio::test]
    async fn runner_head_plan_refusal_logs_for_normal_start_and_adopt() {
        for adopt in [false, true] {
            for refused_op in [OP_HOST_START, OP_SESSION_ADOPT] {
                let (runtime, backend, mut params, _dir) = fixture(ResidenceHarness::OpenCode2);
                params["runner_module"] = json!("thalamus-harness");
                let agent = params["agent_id"].as_str().unwrap().to_owned();
                let mut refusal = ErrorBody::new("invalid_params", "private runner refusal text");
                refusal.detail = Some(json!({"field":"composition.providers"}));
                *backend.refusal_once.lock().unwrap() =
                    Some((refused_op, subc_client_rs::CallError::Module(refusal)));
                let logs = crate::log_capture::LogCapture::default();
                let capture = tracing::subscriber::set_default(logs.clone());
                let error = if adopt {
                    runtime
                        .runner_head_adopt_using(params, &backend)
                        .await
                        .unwrap_err()
                } else {
                    runtime
                        .runner_head_start_using(params, &backend)
                        .await
                        .unwrap_err()
                };
                drop(capture);
                assert_eq!(error.code, "invalid_params");
                assert_eq!(error.message, "private runner refusal text");
                assert!(!backend.store.runner_head_is_probe(&agent).unwrap());
                let entries = logs.entries();
                let lines: Vec<_> = entries
                    .iter()
                    .filter(|(_, line)| line.contains("Runner head start or adopt refused"))
                    .collect();
                assert_eq!(lines.len(), 1);
                for expected in [
                    &agent,
                    "thalamus-harness",
                    "invalid_params",
                    "composition.providers",
                    "composition_providers=",
                    "tool_items=",
                    "system_text_items=",
                    "compaction_item=",
                    "step_transform_items=",
                ] {
                    assert!(
                        lines[0].1.contains(expected),
                        "missing {expected}: {}",
                        lines[0].1
                    );
                }
                assert!(!lines[0].1.contains("private runner refusal text"));
            }
        }
    }

    async fn assert_refused_host_start_allows_new_model(
        refusal: ErrorBody,
        expected_message: &str,
    ) {
        let (runtime, backend, mut params, _dir) = fixture(ResidenceHarness::OpenCode);
        params["hold_notice_ms"] = json!(10_000);
        let id = params["agent_id"].as_str().unwrap().to_owned();
        let code = refusal.code.clone();
        let detail = refusal.detail.clone();
        *backend.refusal_once.lock().unwrap() =
            Some((OP_HOST_START, subc_client_rs::CallError::Module(refusal)));
        let error = runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(error.message, expected_message);
        assert_eq!(error.detail, detail);
        assert_eq!(backend.calls.lock().unwrap().len(), 1);
        assert!(backend.store.runner_head_binding(&id).unwrap().is_none());
        assert!(backend.store.typed_runner_head(&id).unwrap().is_none());
        assert_eq!(
            backend.store.runner_head_observation(&id).unwrap(),
            Default::default()
        );
        assert!(backend.store.inbox_dnd_layers_for(&id).unwrap().is_empty());
        let residence = backend.store.get_agent_row(&id).unwrap().unwrap().residence;
        let session = serde_json::from_str::<Value>(&residence.as_ref().unwrap().address_json)
            .unwrap()["session"]
            .as_str()
            .unwrap()
            .to_owned();
        let owner = prefrontal_core::rooms::types::RoomIdentity::new("opencode2", &session);
        assert!(backend.store.board_caller_is_primary(&owner).unwrap());

        params["model"]["model"] = json!("different-model");
        backend.plan_revision.store(1, Ordering::SeqCst);
        let reply = runtime
            .runner_head_start_using(params, &backend)
            .await
            .unwrap();
        assert_eq!(reply["plan_identity"], "start-plan-1");
        assert_eq!(backend.compositions.load(Ordering::SeqCst), 2);
        assert_eq!(
            backend.store.get_agent_row(&id).unwrap().unwrap().residence,
            residence
        );
        let binding = backend.store.runner_head_binding(&id).unwrap().unwrap();
        assert_eq!(binding.model["model"], "different-model");
        assert!(binding.adopted_at_ms.is_some());
        assert_eq!(binding.native_session, session);
        assert!(backend.store.board_caller_is_primary(&owner).unwrap());
        let calls = backend.calls.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert_eq!(calls[0].0, OP_HOST_START);
        assert_eq!(calls[1].0, OP_HOST_START);
        assert_ne!(calls[0].1["model"], calls[1].1["model"]);
        assert_ne!(calls[0].1["plan"], calls[1].1["plan"]);
        assert_eq!(calls[1].1["plan"], calls[2].1["plan"]);
    }

    #[tokio::test]
    async fn start_after_invalid_host_params_composes_a_fresh_plan_for_a_different_model() {
        assert_refused_host_start_allows_new_model(
            ErrorBody::new("invalid_params", "stand-in plan rejected before host start"),
            "stand-in plan rejected before host start",
        )
        .await;
    }

    #[tokio::test]
    async fn start_after_transient_host_refusal_accepts_a_different_model() {
        assert_refused_host_start_allows_new_model(
            ErrorBody::new(
                cortexkit_role_llm_runner::errors::TRANSIENT,
                "Sample transient",
            ),
            "Sample transient",
        )
        .await;
    }

    #[tokio::test]
    async fn start_after_host_unavailable_surfaces_host_error_and_accepts_a_different_model() {
        let sample: Value = serde_json::from_str(
            cortexkit_role_llm_runner::vectors::file("host-start.json").unwrap(),
        )
        .unwrap();
        let mut refusal = ErrorBody::new(
            sample["refusal"]["code"].as_str().unwrap(),
            "runner host failure",
        );
        refusal.detail = Some(sample["refusal"]["detail"].clone());
        assert_eq!(
            refusal.detail.as_ref().unwrap()["host_error"],
            "unsupported_version"
        );
        assert_refused_host_start_allows_new_model(
            refusal,
            crate::runner_head::HOST_UNAVAILABLE_MESSAGE,
        )
        .await;
    }

    #[tokio::test]
    async fn start_after_lost_host_reply_still_conflicts_with_a_different_model() {
        let (runtime, backend, mut params, _dir) = fixture(ResidenceHarness::OpenCode);
        *backend.refusal_once.lock().unwrap() = Some((
            OP_HOST_START,
            subc_client_rs::CallError::OutcomeUnknown("stand-in host reply timed out".into()),
        ));
        assert_eq!(
            runtime
                .runner_head_start_using(params.clone(), &backend)
                .await
                .unwrap_err()
                .code,
            "runner_head_outcome_unknown"
        );
        let id = params["agent_id"].as_str().unwrap().to_owned();
        let binding = backend.store.runner_head_binding(&id).unwrap().unwrap();
        let residence = backend.store.get_agent_row(&id).unwrap().unwrap().residence;
        params["model"]["model"] = json!("different-model");
        assert_eq!(
            runtime
                .runner_head_start_using(params.clone(), &backend)
                .await
                .unwrap_err()
                .code,
            "runner_head_start_conflict"
        );
        assert_eq!(
            backend.store.runner_head_binding(&id).unwrap().unwrap(),
            binding
        );
        assert_eq!(
            backend.store.get_agent_row(&id).unwrap().unwrap().residence,
            residence
        );
        assert_eq!(backend.compositions.load(Ordering::SeqCst), 1);
        assert_eq!(backend.calls.lock().unwrap().len(), 1);
        params["model"] = json!(model());
        runtime
            .runner_head_start_using(params, &backend)
            .await
            .unwrap();
        let calls = backend.calls.lock().unwrap();
        assert_eq!(calls[0], calls[1]);
    }

    #[tokio::test]
    async fn start_after_invalid_adopt_params_keeps_the_possibly_started_session() {
        let (runtime, backend, mut params, _dir) = fixture(ResidenceHarness::OpenCode);
        *backend.refusal_once.lock().unwrap() = Some((
            OP_SESSION_ADOPT,
            subc_client_rs::CallError::Module(ErrorBody::new(
                "invalid_params",
                "stand-in adopt rejected",
            )),
        ));
        assert_eq!(
            runtime
                .runner_head_start_using(params.clone(), &backend)
                .await
                .unwrap_err()
                .code,
            "invalid_params"
        );
        let id = params["agent_id"].as_str().unwrap().to_owned();
        let binding = backend.store.runner_head_binding(&id).unwrap().unwrap();
        params["model"]["model"] = json!("different-model");
        assert_eq!(
            runtime
                .runner_head_start_using(params, &backend)
                .await
                .unwrap_err()
                .code,
            "runner_head_start_conflict"
        );
        assert_eq!(
            backend.store.runner_head_binding(&id).unwrap().unwrap(),
            binding
        );
        assert_eq!(backend.compositions.load(Ordering::SeqCst), 1);
        assert_eq!(backend.calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn start_retry_after_lost_adopt_reply_reuses_the_session_binding_and_exact_requests() {
        let (runtime, backend, params, _dir) = fixture(ResidenceHarness::OpenCode);
        backend.fail_adopt_once.store(true, Ordering::SeqCst);
        assert_eq!(
            runtime
                .runner_head_start_using(params.clone(), &backend)
                .await
                .unwrap_err()
                .code,
            "runner_head_outcome_unknown"
        );
        let id = params["agent_id"].as_str().unwrap();
        let first = backend.store.runner_head_binding(id).unwrap().unwrap();
        let residence = backend
            .store
            .get_agent_row(id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        let reply = runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap();
        assert_eq!(reply["session"], first.native_session);
        assert_eq!(
            backend
                .store
                .get_agent_row(id)
                .unwrap()
                .unwrap()
                .residence
                .unwrap(),
            residence
        );
        assert_eq!(backend.compositions.load(Ordering::SeqCst), 1);
        let calls = backend.calls.lock().unwrap();
        assert_eq!(calls.len(), 4);
        assert_eq!(calls[0], calls[2]);
        assert_eq!(calls[1], calls[3]);
    }

    #[tokio::test]
    async fn start_uses_an_operator_created_opencode2_residence_without_rewriting_it() {
        let (runtime, backend, params, _dir) = fixture(ResidenceHarness::OpenCode2);
        let id = params["agent_id"].as_str().unwrap();
        let before = backend
            .store
            .get_agent_row(id)
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        assert!(backend.store.runner_head_binding(id).unwrap().is_none());
        let reply = runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap();
        assert_eq!(reply["session"], "ses_operator_chosen");
        assert_eq!(
            backend
                .store
                .get_agent_row(id)
                .unwrap()
                .unwrap()
                .residence
                .unwrap(),
            before
        );
    }

    #[tokio::test]
    async fn start_refuses_an_unknown_agent_and_an_already_adopted_head() {
        let (runtime, backend, params, _dir) = fixture(ResidenceHarness::OpenCode);
        let mut unknown = params.clone();
        unknown["agent_id"] = json!("unknown");
        assert_eq!(
            runtime
                .runner_head_start_using(unknown, &backend)
                .await
                .unwrap_err()
                .code,
            "runner_head_unknown_agent"
        );
        assert!(backend.calls.lock().unwrap().is_empty());
        runtime
            .runner_head_start_using(params.clone(), &backend)
            .await
            .unwrap();
        let id = params["agent_id"].as_str().unwrap();
        let before = backend.store.runner_head_binding(id).unwrap();
        assert_eq!(
            runtime
                .runner_head_start_using(params.clone(), &backend)
                .await
                .unwrap_err()
                .code,
            "runner_head_already_bound"
        );
        assert_eq!(backend.store.runner_head_binding(id).unwrap(), before);
        assert_eq!(backend.calls.lock().unwrap().len(), 2);
    }
}
#[test]
fn fork_answer_runner_head_group_decisions_are_unchanged() {
    use crate::llm_runner_consumer::broca_fork_answer_tests as samples;
    for (name, [before, after]) in samples::pairs() {
        for group in samples::existing_groups(&before) {
            assert_eq!(
                declares_group(&before, group),
                declares_group(&after, group),
                "{name} {group}"
            );
        }
        assert!(!declares_group(&before, "fork_answer"));
        assert!(declares_group(&after, "fork_answer"));
    }
}

#[test]
fn send_promote_runner_head_group_decisions_are_unchanged() {
    use crate::llm_runner_consumer::send_promote_describe_tests as samples;
    for (name, [before, after]) in samples::pairs() {
        for group in samples::existing_groups(&before) {
            assert_eq!(
                declares_group(&before, group),
                declares_group(&after, group),
                "{name} {group}"
            );
        }
        assert!(!declares_group(&before, "send_promote"));
        assert!(declares_group(&after, "send_promote"));
    }
}
