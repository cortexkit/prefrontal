use super::*;
use checks::{AgentWhere, StartReads};
use prefrontal_base::harness_move::sealed::HistoryRefusal;
use prefrontal_core_store::runner_head::switch_harness::app::{AppSwitchPostpoint, SwitchStopCode};
use std::sync::Mutex;

pub(crate) mod sealed;

pub(crate) const AGENT: &str = "switch-app-head";
pub(crate) const OLD: &str = "ses_switch_app_source";

pub(crate) fn seed_source(store: &AlfonsoCoreStore, harness: &str) {
    seed_source_at(store, harness, "/fixture");
}

pub(crate) fn seed_source_at(store: &AlfonsoCoreStore, harness: &str, root: &str) {
    let address = if harness == "pi" {
        // Pi's address has a form of its own, which the store checks.
        json!({
            "v": 1, "route": prefrontal_core_store::agent_registry::PI_RUNNER_ROUTE, "session": OLD,
            "registration_id": "runner:thalamus-harness:sample", "project_root": root,
            "connection_epoch": 1, "generation": 1,
        })
    } else {
        json!({"project_root": root, "session": OLD})
    };
    store.with_board_write_for_test(|connection| {
        connection.execute_batch("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state)
            VALUES('switch-test-machine','local','local') ON CONFLICT DO NOTHING")?;
        let machine: String = connection.query_row(
            "SELECT machine_id FROM machine_binding WHERE binding_kind='local'", [], |r| r.get(0),
        )?;
        connection.execute(
            "INSERT INTO agent (agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,
                residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
             VALUES (?1,'Switch App Head','switch-app-head','head','switch-app-project',?2,?3,?4,3,'live',1,1)",
            rusqlite::params![AGENT, machine, harness, address.to_string()],
        )?;
        connection.execute(
            r#"INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,
                model_json,plan_json,plan_identity,host_started_at_ms,adopted_at_ms,created_at_ms,updated_at_ms)
             VALUES (?1,?2,?3,?4,?5,'{"provider":"anthropic","model":"claude"}',
                '{}','source-plan',1,1,1,1)"#,
            rusqlite::params![AGENT, if harness == BROCA { BROCA } else { THALAMUS }, harness, OLD, root],
        )?;
        Ok(())
    }).unwrap();
    store.replace_agent_placement(&serde_json::from_value(json!({
        "watermark":"1", "last_success_ms":1, "lag_ms":0,
        "projects":[{"project_id":"switch-app-project", "workspace_id":null, "roots":[root]}],
    })).unwrap()).unwrap();
}

pub(crate) fn start_params(harness: &str) -> Value {
    json!({"agentId": AGENT, "harness": harness, "model":{"provider":"anthropic", "model":"claude"}})
}

pub(crate) fn owner_catalog() -> Value {
    json!({"generation": 1, "modules": [
        {"module_id": THALAMUS, "roles": [], "control_ops": [
            "harness_move.freeze", "harness_move.translate", "harness_move.list_page", "harness_move.abort", "harness_move.install_view"
        ]},
        {"module_id": MAGIC_CONTEXT, "roles": [], "control_ops": [
            "wrapup.start", "summarizer.read", "summarizer.watch", "move.check", "move.run"
        ]},
        {"module_id": BROCA, "roles": [], "control_ops": ["harness_move.list_page", "session.import"]},
        {"module_id": "aft", "roles": [], "control_ops": ["agent_data.copy_session"],
            "capabilities": {"provides": ["tool-provider/v1"]}}
    ]})
}

pub(crate) fn recorded_antigravity_describe() -> Value {
    serde_json::from_str(include_str!(
        "../../../../test-vectors/thalamus-harness-move-describe-v1/describe-antigravity.json"
    ))
    .unwrap()
}

pub(super) fn compatible_destination_describe(harness: Harness) -> Value {
    match harness {
        Harness::Opencode2 | Harness::ClaudeCode | Harness::Pi => json!({
            "capabilities": ["adopt", "plans"],
            "majors": [{"version": "llm-runner/v1", "ops": ["session.adopt", "session.baseline"]}],
            "extensions": ["harness.host_start"],
        }),
        Harness::Antigravity => {
            let mut describe = recorded_antigravity_describe();
            describe["capabilities"]
                .as_array_mut()
                .unwrap()
                .push(json!("adopt"));
            describe
        }
        Harness::Broca => panic!("a Broca move doesn't read a Thalamus destination"),
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Read {
    Where,
    Choices,
    Catalog,
    Describe,
    DestinationDescribe(&'static str),
    History,
}

pub(crate) type Choice = Result<SwitchHistory, HistoryRefusal>;

struct FakeReads {
    catalog: Value,
    /// Thalamus's `role.describe` answer; the default declares no
    /// `harness_move` member.
    describe: Value,
    antigravity_describe: Value,
    calls: Mutex<Vec<Read>>,
    error: Option<Read>,
    timeout: bool,
    location: AgentWhere,
    served: bool,
    history: Choice,
}

impl FakeReads {
    fn new() -> Self {
        Self {
            catalog: owner_catalog(),
            describe: json!({}),
            antigravity_describe: compatible_destination_describe(Harness::Antigravity),
            calls: Mutex::default(),
            error: None,
            timeout: false,
            location: AgentWhere::Ready,
            served: true,
            history: Ok(SwitchHistory::Copy),
        }
    }

    async fn attempt(&self, read: Read) -> Result<(), String> {
        self.calls.lock().unwrap().push(read);
        if self.error == Some(read) {
            if self.timeout {
                return std::future::pending().await;
            }
            return Err("test read failed".into());
        }
        Ok(())
    }
}

#[subc_client_rs::async_trait]
impl StartReads for FakeReads {
    async fn agent_where(&self, _: &str) -> Result<AgentWhere, String> {
        self.attempt(Read::Where).await?;
        Ok(self.location)
    }

    async fn head_choices(&self, _: Harness, _: &Model) -> Result<bool, String> {
        self.attempt(Read::Choices).await?;
        Ok(self.served)
    }

    async fn catalog(&self) -> Result<CatalogList, String> {
        self.attempt(Read::Catalog).await?;
        let modules = serde_json::from_value(self.catalog["modules"].clone()).map_err(|error| {
            eprintln!("fake daemon catalog could not be decoded: {error}");
            error.to_string()
        })?;
        Ok(CatalogList {
            generation: 1,
            modules,
            subc_ops: Vec::new(),
        })
    }

    async fn runner_describe(&self, source: &RunnerHeadBinding) -> Result<Value, String> {
        assert_eq!(source.runner_module, THALAMUS);
        self.attempt(Read::Describe).await?;
        Ok(self.describe.clone())
    }

    async fn destination_describe(&self, harness: Harness) -> Result<Value, String> {
        self.attempt(Read::DestinationDescribe(harness.name()))
            .await?;
        Ok(match harness {
            Harness::Antigravity => self.antigravity_describe.clone(),
            _ => compatible_destination_describe(harness),
        })
    }

    async fn history(&self, _: &RunnerHeadBinding, _: Harness) -> Result<Choice, String> {
        self.attempt(Read::History).await?;
        Ok(self.history)
    }
}

fn assert_no_switch_or_hold(store: &AlfonsoCoreStore) {
    use prefrontal_core_store::inbox::InboxTarget;
    assert!(store
        .open_runner_head_switch_for_agent(AGENT)
        .unwrap()
        .is_none());
    assert!(store
        .latest_app_runner_head_switch(AGENT)
        .unwrap()
        .is_none());
    assert!(!store
        .inbox_move_hold_active(&InboxTarget::Head(AGENT.into()))
        .unwrap());
}

/// Seed an open row with origin `'operator'`, as older stores and moves hold.
fn insert_open_operator_switch(
    store: &AlfonsoCoreStore,
    id: &str,
    source: &RunnerHeadBinding,
    harness: &str,
    model: &Value,
    now: i64,
) {
    store
        .with_board_write_for_test(|c| {
            c.execute(
                "INSERT INTO runner_head_harness_switch(switch_id,agent_id,source_binding_json,source_epoch,target_harness,target_model_json,origin,started_at_ms)
                 VALUES(?1,?2,?3,1,?4,?5,'operator',?6)",
                rusqlite::params![
                    id,
                    source.agent_id,
                    serde_json::to_string(source).unwrap(),
                    harness,
                    model.to_string(),
                    now
                ],
            )?;
            Ok(())
        })
        .unwrap();
}

fn remove_catalog_op(catalog: &mut Value, entry: usize, op: &str) {
    catalog["modules"][entry]["control_ops"]
        .as_array_mut()
        .unwrap()
        .retain(|value| value != op);
}

#[tokio::test]
async fn start_refuses_when_only_aft_copy_session_is_missing() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let store = &handler.state().unwrap().store;
    seed_source(store, "opencode2");
    let mut reads = FakeReads::new();
    remove_catalog_op(&mut reads.catalog, 3, "agent_data.copy_session");
    let ops = AppSwitchOps {
        store,
        signal_switch_driver: &|_| panic!("a refused start must not wake the driver"),
    };
    let refusal = ops
        .start(start_params("claude-code"), &reads)
        .await
        .unwrap_err();
    assert_eq!(refusal.0, "move_unavailable");
    let HandlerOutcome::ErrorWithDetail { detail, .. } = refusal.outcome() else {
        panic!("move_unavailable must name the missing operation");
    };
    assert_eq!(
        detail,
        json!({
            "missing": [{"module": "aft", "operation": "agent_data.copy_session"}],
            "module": {"id": "aft"},
            "retryable": false
        })
    );
    assert_no_switch_or_hold(store);
}

#[tokio::test]
async fn every_move_direction_requires_the_named_owners_operations() {
    for (source, target, owner, required) in [
        ("opencode2", "claude-code", 0, "harness_move.install_view"),
        ("claude-code", "opencode2", 1, "summarizer.watch"),
        ("opencode2", "broca", 2, "session.import"),
        ("opencode2", "broca", 0, "harness_move.list_page"),
    ] {
        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let state = handler.state().unwrap();
        seed_source(&state.store, source);
        let signals = Mutex::new(Vec::new());
        let ops = AppSwitchOps {
            store: &state.store,
            signal_switch_driver: &|id| signals.lock().unwrap().push(id.to_owned()),
        };
        for fake_role in ["absent", "tool", "capability", "another_owner"] {
            let mut reads = FakeReads::new();
            remove_catalog_op(&mut reads.catalog, owner, required);
            match fake_role {
                "tool" => {
                    reads.catalog["modules"][owner]["roles"] = json!([
                        {"role":"tool_provider", "identity_scope":[], "concurrency":"module_managed",
                         "emits_push":false, "sub_supervises":false, "tools":[
                            {"name":required, "description":"Move fixture", "execution_mode":"pure",
                             "schema":{"type":"object"}}
                        ]}
                    ])
                }
                "capability" => {
                    reads.catalog["modules"][owner]["capabilities"] =
                        json!({"provides":[required], "requires":[], "must_never_reach":[]})
                }
                "another_owner" => reads.catalog["modules"].as_array_mut().unwrap().push(
                    json!({"module_id":"unrelated-owner","roles":[],"control_ops":[required]}),
                ),
                _ => {}
            }
            assert_eq!(
                ops.start(start_params(target), &reads).await.unwrap_err().0,
                "move_unavailable",
                "{source} -> {target}: {fake_role}"
            );
            assert_eq!(
                *reads.calls.lock().unwrap(),
                [Read::Where, Read::Choices, Read::Catalog, Read::History]
            );
            assert_no_switch_or_hold(&state.store);
            assert!(signals.lock().unwrap().is_empty());
        }
        let mut reads = FakeReads::new();
        remove_catalog_op(&mut reads.catalog, owner, required);
        reads.catalog["modules"][owner]["roles"] = json!([
            {"role":"internal_service","service_id":"moves","transport":"bulk","agent_facing":false,"operations":[required]}
        ]);
        let started = ops.start(start_params(target), &reads).await.unwrap();
        let id = started["switchId"].as_str().unwrap();
        assert_eq!(*signals.lock().unwrap(), [id]);
        let record = status(&state.store, json!({"agentId": AGENT})).unwrap()["switch"].clone();
        assert_eq!(record["switchId"], id);
        assert_eq!(record["to"]["harness"], target);
        assert_eq!(
            record["steps"]
                .as_array()
                .unwrap()
                .iter()
                .any(|step| step["name"] == "import"),
            target == "broca"
        );
        assert!(record.get("stopped").is_none());
        assert!(record.get("endedAtMs").is_some_and(Value::is_null));
    }
}

#[tokio::test]
async fn move_unavailable_names_each_missing_module_and_operation() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    seed_source(&state.store, "opencode2");
    let signals = Mutex::new(Vec::new());
    let ops = AppSwitchOps {
        store: &state.store,
        signal_switch_driver: &|id| signals.lock().unwrap().push(id.to_owned()),
    };
    let mut reads = FakeReads::new();
    remove_catalog_op(&mut reads.catalog, 0, "harness_move.translate");
    remove_catalog_op(&mut reads.catalog, 1, "move.check");
    let refusal = ops
        .start(start_params("claude-code"), &reads)
        .await
        .unwrap_err();
    assert_eq!(refusal.0, "move_unavailable");
    match refusal.outcome() {
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => {
            assert_eq!(code, "move_unavailable");
            assert_eq!(
                message,
                "A module the move needs isn't running, so the move can't start."
            );
            assert_eq!(
                detail,
                json!({"missing": [
                    {"module": THALAMUS, "operation": "harness_move.translate"},
                    {"module": MAGIC_CONTEXT, "operation": "move.check"},
                ], "retryable": false}),
            );
        }
        _ => panic!("move_unavailable must carry its missing pairs as detail"),
    }
    assert_no_switch_or_hold(&state.store);
    assert!(signals.lock().unwrap().is_empty());

    let reads = FakeReads::new();
    let started = ops
        .start(start_params("claude-code"), &reads)
        .await
        .unwrap();
    assert!(started["switchId"].is_string());
}

#[tokio::test(start_paused = true)]
async fn start_read_failures_are_retryable_and_write_no_row_or_hold() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    seed_source(&state.store, "opencode2");
    let ops = AppSwitchOps {
        store: &state.store,
        signal_switch_driver: &|_| panic!("a refusal must not signal the driver"),
    };
    let order = [
        Read::Where,
        Read::Choices,
        Read::Catalog,
        Read::History,
        Read::Describe,
        Read::DestinationDescribe("claude-code"),
    ];
    for (index, failed) in order.into_iter().enumerate() {
        for timeout in [false, true] {
            let reads = FakeReads {
                error: Some(failed),
                timeout,
                ..FakeReads::new()
            };
            let refusal = ops
                .start(start_params("claude-code"), &reads)
                .await
                .unwrap_err();
            assert_eq!(refusal.0, "move_check_unavailable");
            assert!(
                matches!(refusal.outcome(), HandlerOutcome::ErrorWithDetail {detail,..} if detail["retryable"] == true)
            );
            assert_eq!(*reads.calls.lock().unwrap(), order[..=index]);
            assert_no_switch_or_hold(&state.store);
        }
    }
    let mut reads = FakeReads::new();
    reads.catalog["modules"][1]["control_ops"] = json!(17);
    assert_eq!(
        ops.start(start_params("claude-code"), &reads)
            .await
            .unwrap_err()
            .0,
        "move_check_unavailable"
    );
    assert_no_switch_or_hold(&state.store);

    state
        .store
        .with_board_write_for_test(|c| c.execute_batch("DROP TABLE runner_head_harness_switch"))
        .unwrap();
    let reads = FakeReads::new();
    let refusal = ops
        .start(start_params("claude-code"), &reads)
        .await
        .unwrap_err();
    assert_eq!(refusal.0, "store_unavailable");
    assert!(
        matches!(refusal.outcome(), HandlerOutcome::ErrorWithDetail {detail,..} if detail["retryable"] == true)
    );
    assert!(reads.calls.lock().unwrap().is_empty());
    assert!(!state
        .store
        .inbox_move_hold_active(&prefrontal_core_store::inbox::InboxTarget::Head(
            AGENT.into()
        ))
        .unwrap());
}

#[tokio::test]
async fn local_checks_precede_owner_reads_and_app_and_operator_ids_never_coalesce() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    seed_source(store, "opencode2");
    let signals = Mutex::new(Vec::new());
    let ops = AppSwitchOps {
        store,
        signal_switch_driver: &|id| signals.lock().unwrap().push(id.to_owned()),
    };
    let mut invalid = start_params("not-a-harness");
    invalid["agentId"] = json!("never-written");
    let reads = FakeReads::new();
    assert_eq!(
        ops.start(invalid, &reads).await.unwrap_err().0,
        "invalid_params"
    );
    let mut unknown = start_params("claude-code");
    unknown["agentId"] = json!("never-written");
    assert_eq!(
        ops.start(unknown, &reads).await.unwrap_err().0,
        "agent_unknown"
    );
    assert!(reads.calls.lock().unwrap().is_empty());

    for (location, error) in [
        (AgentWhere::Moving, "agent_moving"),
        (AgentWhere::Archived, "agent_archived"),
        (AgentWhere::Ready, "same_harness"),
    ] {
        let reads = FakeReads {
            location,
            ..FakeReads::new()
        };
        assert_eq!(
            ops.start(start_params("opencode2"), &reads)
                .await
                .unwrap_err()
                .0,
            error
        );
        assert_eq!(*reads.calls.lock().unwrap(), [Read::Where]);
    }
    // Which providers a harness can use is for routing to say: Claude Code also
    // runs through a company's gateway, whose provider has a name of its own.
    for provider in ["anthropic", "company-gateway"] {
        let mut params = start_params("claude-code");
        params["model"]["provider"] = json!(provider);
        let reads = FakeReads {
            served: false,
            ..FakeReads::new()
        };
        let refused = ops.start(params, &reads).await.unwrap_err();
        assert_eq!(refused.0, "model_not_served");
        assert_eq!(*reads.calls.lock().unwrap(), [Read::Where, Read::Choices]);
    }
    assert_no_switch_or_hold(store);

    let source = store.runner_head_binding(AGENT).unwrap().unwrap();
    let params = start_params("claude-code");
    let model = &params["model"];
    insert_open_operator_switch(store, "operator", &source, "claude-code", model, 1);
    let reads = FakeReads::new();
    assert_eq!(
        ops.start(params.clone(), &reads).await.unwrap_err().0,
        "switch_in_progress"
    );
    assert!(reads.calls.lock().unwrap().is_empty());
    let agent = json!({"agentId": AGENT});
    let cancel = json!({"switchId": "operator"});
    let seq = store.change_feed().current_seq();
    assert_eq!(
        status(store, agent.clone()).unwrap(),
        json!({"switch":null})
    );
    assert_eq!(
        ops.cancel(cancel.clone()).await.unwrap_err().0,
        "switch_unknown"
    );
    assert_eq!(store.change_feed().current_seq(), seq);
    assert!(store.abort_runner_head_switch("operator", 2).unwrap());
    let seq = store.change_feed().current_seq();
    assert_eq!(ops.cancel(cancel).await.unwrap_err().0, "switch_unknown");
    assert_eq!(store.change_feed().current_seq(), seq);

    let started = ops.start(params.clone(), &reads).await.unwrap();
    let id = started["switchId"].as_str().unwrap();
    let reads = FakeReads::new();
    assert_eq!(ops.start(params.clone(), &reads).await.unwrap(), started);
    assert!(store.mark_runner_head_switch_drained(id, 4).unwrap());
    assert_eq!(
        store.enter_app_runner_head_switch_postpoint(id, 5).unwrap(),
        AppSwitchPostpoint::Entered
    );
    assert_eq!(
        ops.cancel(json!({"switchId": id})).await.unwrap_err().0,
        "switch_not_cancellable"
    );
    assert!(store
        .mark_app_runner_head_switch_stuck(
            id,
            SwitchStopCode::MoveFailed,
            "The move to another harness stopped before it finished.",
            6
        )
        .unwrap());
    assert_eq!(ops.start(params, &reads).await.unwrap(), started);
    let row = store.app_runner_head_switch(id).unwrap().unwrap();
    let progress = row.app.unwrap();
    assert_eq!(row.state, SwitchState::Running);
    assert!(progress.recheck && !progress.cancellable && progress.stopped.is_none());
    assert!(progress.retry_deadline_ms.unwrap() > 5 + 3_600_000);
    assert!(reads.calls.lock().unwrap().is_empty());
    assert_eq!(*signals.lock().unwrap(), [id, id, id]);
}

#[tokio::test(start_paused = true)]
async fn cancel_waits_only_for_the_first_request_and_returns_the_stored_record() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    seed_source(store, "opencode2");
    let reads = FakeReads::new();
    let signal = Mutex::new(Vec::new());
    let ops = AppSwitchOps {
        store,
        signal_switch_driver: &|id| signal.lock().unwrap().push(id.to_string()),
    };
    let id = ops
        .start(start_params("claude-code"), &reads)
        .await
        .unwrap()["switchId"]
        .as_str()
        .unwrap()
        .to_string();
    let params = json!({"switchId":id});
    let start = tokio::time::Instant::now();
    let chain = ops.cancel(params.clone()).await.unwrap();
    assert!((CANCEL_WAIT..CANCEL_WAIT + Duration::from_secs(1)).contains(&start.elapsed()));
    let record = &chain["switch"];
    assert_eq!(record["state"], "running");
    assert_eq!(record["stopped"]["code"], "cancelled");
    assert_eq!(record["cancellable"], false);
    assert_eq!(record["steps"][0]["state"], "failed");
    let seq = store.change_feed().current_seq();
    let start = tokio::time::Instant::now();
    assert_eq!(ops.cancel(params.clone()).await.unwrap(), chain);
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(store.change_feed().current_seq(), seq);
    assert_eq!(*signal.lock().unwrap(), [id.as_str(), id.as_str()]);
    assert!(store.abort_runner_head_switch(&id, 100).unwrap());
    assert_eq!(
        ops.cancel(params).await.unwrap()["switch"]["state"],
        "aborted"
    );
}

/// One way a Fonso can stand before a move. `expected` is the list's verdict
/// per harness in `Harness::ALL` order without Pi, which a list of copy moves
/// never names: "" for offered, else the refusal code.
struct SourceCase {
    name: &'static str,
    seed: fn(&AlfonsoCoreStore),
    location: AgentWhere,
    catalog: fn() -> Value,
    describe: fn() -> Value,
    expected: [&'static str; 4],
}

fn without_broca() -> Value {
    let mut catalog = owner_catalog();
    catalog["modules"]
        .as_array_mut()
        .unwrap()
        .retain(|module| module["module_id"] != BROCA);
    catalog
}

/// A Thalamus `role.describe` answer whose `harness_move` member lists
/// `within` as the pairs Thalamus moves between its own harnesses.
fn declares_within(within: &[(&str, &str)]) -> Value {
    let within: Vec<Value> = within
        .iter()
        .map(|(from, to)| json!({"from": from, "to": to}))
        .collect();
    json!({"harness_move": {
        "format": "harness-move/v1", "exports": [], "imports": [], "within": within,
    }})
}

/// The pairs Thalamus declares once it moves heads onto Antigravity.
fn declares_antigravity() -> Value {
    declares_within(&[
        ("opencode2", "claude-code"),
        ("claude-code", "opencode2"),
        ("opencode2", "antigravity"),
        ("claude-code", "antigravity"),
    ])
}

fn source_cases() -> Vec<SourceCase> {
    fn ready(
        name: &'static str,
        seed: fn(&AlfonsoCoreStore),
        expected: [&'static str; 4],
    ) -> SourceCase {
        SourceCase {
            name,
            seed,
            location: AgentWhere::Ready,
            catalog: owner_catalog,
            describe: || json!({}),
            expected,
        }
    }
    fn refused(code: &'static str) -> [&'static str; 4] {
        [code; 4]
    }
    const NO: &str = "harness_unsupported";
    vec![
        ready(
            "thalamus opencode2",
            |store| seed_source(store, "opencode2"),
            ["same_harness", "", NO, ""],
        ),
        ready(
            "thalamus claude-code",
            |store| seed_source(store, "claude-code"),
            ["", "same_harness", NO, NO],
        ),
        SourceCase {
            describe: declares_antigravity,
            ..ready(
                "opencode2, Thalamus declares antigravity",
                |store| seed_source(store, "opencode2"),
                ["same_harness", "", "", ""],
            )
        },
        SourceCase {
            describe: declares_antigravity,
            ..ready(
                "claude-code, Thalamus declares antigravity",
                |store| seed_source(store, "claude-code"),
                ["", "same_harness", "", NO],
            )
        },
        SourceCase {
            // A declared member is the whole list: a pair it leaves out is
            // refused, even one an undeclared runner is assumed to move.
            describe: || declares_within(&[("opencode2", "antigravity")]),
            ..ready(
                "opencode2, only the antigravity pair",
                |store| seed_source(store, "opencode2"),
                ["same_harness", NO, "", ""],
            )
        },
        SourceCase {
            // The pair names the source's harness, not any harness.
            describe: || declares_within(&[("claude-code", "antigravity")]),
            ..ready(
                "opencode2, antigravity only from claude-code",
                |store| seed_source(store, "opencode2"),
                ["same_harness", NO, NO, ""],
            )
        },
        SourceCase {
            // Package imports don't admit a move within one runner.
            describe: || {
                let mut describe = declares_within(&[("opencode2", "claude-code")]);
                describe["harness_move"]["imports"] = json!(["antigravity"]);
                describe
            },
            ..ready(
                "opencode2, antigravity only imported",
                |store| seed_source(store, "opencode2"),
                ["same_harness", "", NO, ""],
            )
        },
        SourceCase {
            // A member in a format this module doesn't read counts as absent.
            describe: || {
                let mut describe = declares_antigravity();
                describe["harness_move"]["format"] = json!("harness-move/v2");
                describe
            },
            ..ready(
                "opencode2, another harness_move format",
                |store| seed_source(store, "opencode2"),
                ["same_harness", "", NO, ""],
            )
        },
        ready(
            "model runner",
            |store| seed_source(store, "broca"),
            [NO, NO, NO, "same_harness"],
        ),
        ready(
            "not yet adopted",
            |store| {
                seed_source(store, "opencode2");
                store
                    .with_board_write_for_test(|c| {
                        c.execute("UPDATE runner_head_binding SET adopted_at_ms=NULL", [])
                    })
                    .unwrap();
            },
            ["same_harness", NO, NO, NO],
        ),
        ready(
            "another switch open",
            |store| {
                seed_source(store, "opencode2");
                let source = store.runner_head_binding(AGENT).unwrap().unwrap();
                let model = json!({"provider": "anthropic", "model": "claude"});
                insert_open_operator_switch(store, "operator", &source, "claude-code", &model, 1);
            },
            refused("switch_in_progress"),
        ),
        SourceCase {
            location: AgentWhere::Moving,
            ..ready(
                "moving",
                |store| seed_source(store, "opencode2"),
                refused("agent_moving"),
            )
        },
        SourceCase {
            location: AgentWhere::Archived,
            ..ready(
                "archived",
                |store| seed_source(store, "claude-code"),
                refused("agent_archived"),
            )
        },
        SourceCase {
            catalog: without_broca,
            ..ready(
                "model runner owner missing",
                |store| seed_source(store, "opencode2"),
                ["same_harness", "", NO, "move_unavailable"],
            )
        },
        SourceCase {
            catalog: || json!({"modules": []}),
            ..ready(
                "no owners",
                |store| seed_source(store, "claude-code"),
                [
                    "move_unavailable",
                    "same_harness",
                    "move_unavailable",
                    "move_unavailable",
                ],
            )
        },
    ]
}

#[tokio::test]
async fn switch_targets_offer_exactly_the_harnesses_the_start_accepts() {
    for case in source_cases() {
        let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
        let store = &handler.state().unwrap().store;
        (case.seed)(store);
        let reads = FakeReads {
            catalog: (case.catalog)(),
            describe: (case.describe)(),
            location: case.location,
            ..FakeReads::new()
        };
        let list = targets(store, json!({"agentId": AGENT}), &reads)
            .await
            .unwrap();
        // Location, source describe and catalog reads are shared across targets.
        let calls = reads.calls.lock().unwrap().clone();
        let count = |kind: Read| calls.iter().filter(|read| **read == kind).count();
        assert!(
            count(Read::Where) <= 1
                && count(Read::Catalog) <= 1
                && count(Read::Describe) <= 1
                && !calls.contains(&Read::Choices),
            "{}: {calls:?}",
            case.name
        );
        let entries = list["targets"].as_array().unwrap();
        let listed = Harness::ALL
            .into_iter()
            .filter(|harness| !matches!(harness, Harness::Pi));
        assert_eq!(entries.len(), case.expected.len(), "{}", case.name);

        for ((entry, harness), expected) in entries.iter().zip(listed).zip(case.expected) {
            let what = format!("{} -> {}", case.name, harness.name());
            assert_eq!(entry["harness"], harness.name(), "{what}");
            assert_eq!(entry["runnerModule"], harness.runner_module(), "{what}");
            assert_eq!(entry["title"], harness.title(), "{what}");
            assert_eq!(
                entry.get("reason").and_then(Value::as_str).unwrap_or(""),
                expected,
                "{what}"
            );

            // Ask the real start, on an identical Fonso, with a model the
            // target serves.
            let (fresh, _) = crate::bind_identity_tests::initialized_handler_at();
            let fresh_store = &fresh.state().unwrap().store;
            (case.seed)(fresh_store);
            let reads = FakeReads {
                catalog: (case.catalog)(),
                describe: (case.describe)(),
                location: case.location,
                ..FakeReads::new()
            };
            let ops = AppSwitchOps {
                store: fresh_store,
                signal_switch_driver: &|_| {},
            };
            let started = ops.start(start_params(harness.name()), &reads).await;
            assert_eq!(entry["offered"], started.is_ok(), "{what}");
            if let Err(Refusal(code, detail)) = started {
                assert_eq!(entry["reason"], code, "{what}");
                // The start's own refusal also names the Fonso and the program. The list
                // doesn't: the app asked about this Fonso, and each entry is a program.
                let detail = detail.and_then(|mut detail| {
                    let facts = detail.as_object_mut()?;
                    facts.remove("fonso");
                    facts.remove("program");
                    (!facts.is_empty()).then_some(detail)
                });
                assert_eq!(entry.get("detail"), detail.as_ref(), "{what}");
            } else {
                assert!(entry.get("reason").is_none() && entry.get("detail").is_none());
                let record =
                    status(fresh_store, json!({"agentId": AGENT})).unwrap()["switch"].clone();
                assert_eq!(record["to"]["harness"], harness.name(), "{what}");
            }
        }
    }
}

#[tokio::test]
async fn switch_targets_gate_thalamus_destinations_on_its_declared_pairs() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let store = &handler.state().unwrap().store;
    seed_source(store, "opencode2");
    let offered = |list: Value| -> Vec<(String, Option<String>)> {
        list["targets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| {
                (
                    entry["harness"].as_str().unwrap().to_owned(),
                    entry["reason"].as_str().map(str::to_owned),
                )
            })
            .collect()
    };
    let unsupported = Some("harness_unsupported".to_owned());
    for (describe, antigravity, claude) in [
        // Thalamus lists the move: Antigravity is offered.
        (declares_antigravity(), None, None),
        // No member: today's pair only.
        (json!({}), unsupported.clone(), None),
        // A member that leaves Antigravity out refuses it.
        (
            declares_within(&[("opencode2", "claude-code")]),
            unsupported.clone(),
            None,
        ),
    ] {
        let reads = FakeReads {
            describe: describe.clone(),
            ..FakeReads::new()
        };
        let list = targets(store, json!({"agentId": AGENT}), &reads)
            .await
            .unwrap();
        assert_eq!(
            offered(list),
            [
                ("opencode2".to_owned(), Some("same_harness".to_owned())),
                ("claude-code".to_owned(), claude),
                ("antigravity".to_owned(), antigravity),
                ("broca".to_owned(), None),
            ],
            "{describe}"
        );
    }
}

#[tokio::test]
async fn unsupported_antigravity_destination_is_neither_offered_nor_started() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let store = &handler.state().unwrap().store;
    seed_source(store, "opencode2");
    let ops = AppSwitchOps {
        store,
        signal_switch_driver: &|_| panic!("a refused start must not wake the driver"),
    };
    let compatible = compatible_destination_describe(Harness::Antigravity);
    let cases = [
        (
            "recorded description without the adopt group",
            recorded_antigravity_describe(),
        ),
        ("missing adopt operation", {
            let mut describe = compatible.clone();
            describe["majors"][0]["ops"]
                .as_array_mut()
                .unwrap()
                .retain(|op| op != "session.adopt");
            describe
        }),
        ("missing plan capabilities", {
            let mut describe = compatible.clone();
            describe["capabilities"]
                .as_array_mut()
                .unwrap()
                .retain(|group| group != "plans");
            describe
        }),
        ("missing baseline operation", {
            let mut describe = compatible.clone();
            describe["majors"][0]["ops"]
                .as_array_mut()
                .unwrap()
                .retain(|op| op != "session.baseline");
            describe
        }),
        ("neither a declared pair nor the host-start extension", {
            let mut describe = compatible.clone();
            describe["extensions"] = json!([]);
            describe.as_object_mut().unwrap().remove("harness_move");
            describe
        }),
        ("destination only accepts a different pair", {
            let mut describe = compatible;
            describe["harness_move"] =
                declares_within(&[("claude-code", "antigravity")])["harness_move"].clone();
            describe
        }),
    ];
    let seq = store.change_feed().current_seq();
    for (case, antigravity_describe) in cases {
        let reads = FakeReads {
            describe: declares_antigravity(),
            antigravity_describe,
            ..FakeReads::new()
        };
        let list = targets(store, json!({"agentId": AGENT}), &reads)
            .await
            .unwrap();
        let entry = list["targets"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["harness"] == "antigravity")
            .unwrap();
        assert_eq!(entry["offered"], false, "{case}");
        assert_eq!(entry["reason"], "harness_unsupported", "{case}");
        assert_eq!(
            ops.start(start_params("antigravity"), &reads)
                .await
                .unwrap_err()
                .0,
            "harness_unsupported",
            "{case}"
        );
        assert_no_switch_or_hold(store);
        assert_eq!(store.change_feed().current_seq(), seq, "{case}");
    }
}

#[tokio::test]
async fn a_start_to_antigravity_records_the_target_without_an_import_step() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    seed_source(&state.store, "claude-code");
    let signals = Mutex::new(Vec::new());
    let ops = AppSwitchOps {
        store: &state.store,
        signal_switch_driver: &|id| signals.lock().unwrap().push(id.to_owned()),
    };
    let reads = FakeReads {
        describe: declares_antigravity(),
        ..FakeReads::new()
    };
    let mut params = start_params("antigravity");
    params["model"] = json!({"provider": "google", "model": "gemini"});
    let started = ops.start(params, &reads).await.unwrap();
    let id = started["switchId"].as_str().unwrap();
    assert_eq!(*signals.lock().unwrap(), [id]);
    assert_eq!(
        *reads.calls.lock().unwrap(),
        [
            Read::Where,
            Read::Choices,
            Read::Catalog,
            Read::History,
            Read::Describe,
            Read::DestinationDescribe("antigravity"),
        ]
    );
    let row = state.store.app_runner_head_switch(id).unwrap().unwrap();
    assert_eq!(row.target_harness, "antigravity");
    assert_eq!(row.source.harness, "claude-code");
    let record = status(&state.store, json!({"agentId": AGENT})).unwrap()["switch"].clone();
    assert_eq!(record["to"]["harness"], "antigravity");
    assert_eq!(
        record["to"]["model"],
        json!({"provider": "google", "model": "gemini"})
    );
    let steps: Vec<_> = record["steps"]
        .as_array()
        .unwrap()
        .iter()
        .map(|step| step["name"].clone())
        .collect();
    assert!(!steps.contains(&json!("import")), "{steps:?}");

    // Without the declaration the same start is refused before any row exists.
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let store = &handler.state().unwrap().store;
    seed_source(store, "claude-code");
    let ops = AppSwitchOps {
        store,
        signal_switch_driver: &|_| panic!("a refused start must not wake the driver"),
    };
    let reads = FakeReads::new();
    assert_eq!(
        ops.start(start_params("antigravity"), &reads)
            .await
            .unwrap_err()
            .0,
        "harness_unsupported"
    );
    assert_no_switch_or_hold(store);
}

#[tokio::test]
async fn switch_targets_fail_whole_when_a_read_fails_and_name_unknown_agents() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let store = &handler.state().unwrap().store;
    seed_source(store, "opencode2");
    for failed in [
        Read::Where,
        Read::Catalog,
        Read::Describe,
        Read::DestinationDescribe("claude-code"),
    ] {
        let reads = FakeReads {
            error: Some(failed),
            ..FakeReads::new()
        };
        let refusal = targets(store, json!({"agentId": AGENT}), &reads)
            .await
            .unwrap_err();
        assert_eq!(refusal.0, "move_check_unavailable", "{failed:?}");
    }
    let reads = FakeReads::new();
    for (params, code) in [
        (json!({"agentId": "never-written"}), "agent_unknown"),
        (
            json!({"agentId": AGENT, "harness": "broca"}),
            "invalid_params",
        ),
    ] {
        assert_eq!(targets(store, params, &reads).await.unwrap_err().0, code);
    }
    assert!(reads.calls.lock().unwrap().is_empty());
}

fn pinned_pair(case: &str) -> Value {
    // Published Striatum routing 0.7.11 samples, unchanged.
    let bytes = match case {
        "harness-narrowed" => {
            include_bytes!("tests/route_head_choices/harness-narrowed.json").as_slice()
        }
        "harness-runner-wide" => {
            include_bytes!("tests/route_head_choices/harness-runner-wide.json").as_slice()
        }
        "harness-unavailable" => {
            include_bytes!("tests/route_head_choices/harness-unavailable.json").as_slice()
        }
        "unknown-runner" => {
            include_bytes!("tests/route_head_choices/unknown-runner.json").as_slice()
        }
        _ => unreachable!(),
    };
    serde_json::from_slice(bytes).unwrap()
}

#[test]
fn pinned_routing_replies_distinguish_models_and_unhosted_harness() {
    use prefrontal_base::agent_hire::head_choices;
    let claude = prefrontal_base::runner_head::ModelRef {
        provider: "anthropic".into(),
        model: "claude".into(),
        variant: Some("high".into()),
        service_tier: None,
    };
    let openai = prefrontal_base::runner_head::ModelRef {
        provider: "openai".into(),
        model: "a-head".into(),
        variant: None,
        service_tier: None,
    };
    for (sample, expected) in [
        ("harness-narrowed", (true, false)),
        ("harness-runner-wide", (true, true)),
        ("unknown-runner", (false, false)),
    ] {
        let body = serde_json::to_vec(&pinned_pair(sample)["reply"]).unwrap();
        assert_eq!(
            (
                head_choices::model_served(&body, &claude).unwrap(),
                head_choices::model_served(&body, &openai).unwrap()
            ),
            expected
        );
    }
    let error =
        serde_json::from_value(pinned_pair("harness-unavailable")["refusal"].clone()).unwrap();
    assert!(head_choices::harness_unavailable(&error));
    assert!(!head_choices::harness_unavailable(
        &subc_protocol::ErrorBody::new("no_route", "no account")
    ));
    assert!(head_choices::model_served(br#"{"result":{}}"#, &claude).is_err());

    for (harness, runner, name) in [
        (Harness::ClaudeCode, THALAMUS, Some("claude-code")),
        (Harness::Opencode2, THALAMUS, Some("opencode2")),
        (Harness::Antigravity, THALAMUS, Some("antigravity")),
        (Harness::Broca, BROCA, None),
    ] {
        let request: Value = serde_json::from_slice(&head_choices::host_choices_request(
            harness.runner_module(),
            harness.name(),
        ))
        .unwrap();
        assert_eq!(request["method"], "route.head_choices");
        assert_eq!(request["params"]["runner_module"], runner);
        assert_eq!(
            request["params"].get("harness").and_then(Value::as_str),
            name
        );
    }
}

/// Third-Party Harnesses' own `role.describe` bodies for the card that moves
/// heads onto Antigravity, recorded from its describe functions
/// (`test-vectors/thalamus-harness-move-describe-v1`). Every body offers the
/// four moves it lists in `within` and no other, and still decodes as the
/// runner contract this module builds against.
#[test]
fn thalamus_recorded_describes_offer_exactly_their_within_pairs() {
    const DESCRIBES: [(&str, &str); 5] = [
        (
            "opencode2",
            include_str!("../../../../test-vectors/thalamus-harness-move-describe-v1/describe-opencode2.json"),
        ),
        (
            "claude-code",
            include_str!("../../../../test-vectors/thalamus-harness-move-describe-v1/describe-claude-code.json"),
        ),
        (
            "antigravity",
            include_str!("../../../../test-vectors/thalamus-harness-move-describe-v1/describe-antigravity.json"),
        ),
        (
            "pi",
            include_str!("../../../../test-vectors/thalamus-harness-move-describe-v1/describe-pi.json"),
        ),
        (
            "fallback",
            include_str!("../../../../test-vectors/thalamus-harness-move-describe-v1/describe-fallback.json"),
        ),
    ];
    let offered = [
        ("opencode2", "claude-code"),
        ("claude-code", "opencode2"),
        ("opencode2", "antigravity"),
        ("claude-code", "antigravity"),
    ];
    for (name, raw) in DESCRIBES {
        let describe: Value = serde_json::from_str(raw).unwrap();
        serde_json::from_value::<cortexkit_role_llm_runner::describe::RoleDescribe>(
            describe.clone(),
        )
        .unwrap_or_else(|error| panic!("{name}: {error}"));
        for from in ["opencode2", "claude-code", "antigravity", "pi"] {
            for to in [
                Harness::Opencode2,
                Harness::ClaudeCode,
                Harness::Antigravity,
            ] {
                assert_eq!(
                    thalamus_moves_within(&describe, from, to),
                    offered.contains(&(from, to.name())),
                    "{name}: {from} -> {}",
                    to.name()
                );
            }
        }
    }
}
