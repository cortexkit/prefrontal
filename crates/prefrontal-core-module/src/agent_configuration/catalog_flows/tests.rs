use std::collections::VecDeque;
use std::sync::Mutex;

use futures_util::{future::BoxFuture, poll};
use prefrontal_base::basal_core_client::BasalCoreDialer;
use prefrontal_base::flow_relay::{FlowCallFailure, FlowRoute};
use prefrontal_base::route_open::RouteOpenFailure;
use prefrontal_core_store::catalog_flow::State;
use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;
use prefrontal_test_support::ScratchDir;
use serde_json::Value;

use super::super::{test_support, tests::seed_head, Change, ChangeRequest, ReadRequest};
use super::*;

mod ability;
mod copy_vectors;
mod follower;
mod private_persona;

const PACKAGE: &str = "@example/flow-watch";

enum Reply {
    Result(Value),
    Error(&'static str),
    Superseded(i64),
    Lost,
}

#[derive(Default)]
struct Basal {
    replies: Mutex<VecDeque<Reply>>,
    calls: Mutex<Vec<Value>>,
}

impl Basal {
    fn reply(&self, reply: Reply) {
        self.replies.lock().unwrap().push_back(reply);
    }

    fn expect_calls(&self, agent: &str, expected: &[(&str, i64)]) {
        let expected: Vec<_> = expected
            .iter()
            .map(|(op, generation)| json!({
                "method": format!("flow.instance.{op}"),
                "params": {"agent_id": agent, "package": "example--flow-watch", "generation": generation},
            }))
            .collect();
        assert_eq!(*self.calls.lock().unwrap(), expected);
    }
}

struct Dialer(Arc<Basal>);

impl BasalCoreDialer for Dialer {
    fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
        Box::pin(async { Ok(Arc::clone(&self.0) as Arc<dyn FlowRoute>) })
    }
}

impl FlowRoute for Basal {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>> {
        Box::pin(async move {
            self.calls
                .lock()
                .unwrap()
                .push(serde_json::from_slice(&body).unwrap());
            let reply = self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected Basal call");
            match reply {
                Reply::Result(result) => {
                    Ok(serde_json::to_vec(&json!({"result": result})).unwrap())
                }
                Reply::Error(code) => {
                    Err(FlowCallFailure::Refused(ErrorBody::new(code, "fixture")))
                }
                Reply::Superseded(current) => Err(FlowCallFailure::Refused(
                    ErrorBody::new("generation_stale", "fixture")
                        .with_detail(json!({"current": current})),
                )),
                Reply::Lost => std::future::pending().await,
            }
        })
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        Box::pin(async {})
    }
}

fn open(root: &ScratchDir) -> ManagerRuntime {
    let path = root.path().join("db.sqlite");
    let descriptor = prefrontal_core_store::dev_descriptor("unlisted-flow", path.to_string_lossy());
    let store = prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap();
    ManagerRuntime::new_for_tests(
        Arc::new(store),
        root.path().join("conn.json"),
        path,
        root.path().into(),
    )
}

fn seed(runtime: &ManagerRuntime) -> String {
    let agent = seed_head(runtime);
    runtime
        .store
        .record_entorhinal_residence_with_move_state(
            &EntorhinalResidence {
                agent_id: agent.clone(),
                status: "held_here".into(),
                holder: None,
                holder_box: None,
                holder_name: None,
                epoch: 1,
                observed_at_ms: 1,
            },
            Some(false),
        )
        .unwrap();
    agent
}

fn apply_read(runtime: &ManagerRuntime) {
    runtime
        .store
        .reconcile_catalog_selections(Default::default(), 1)
        .unwrap();
}

fn turn_on(agent: &str, key: &str) -> ChangeRequest {
    serde_json::from_value(json!({
        "agentId": agent,
        "requestKey": key,
        "expectedRevision": 0,
        "changes": [{"kind": "flow", "id": PACKAGE, "checked": true}],
    }))
    .unwrap()
}

async fn sweep(runtime: &ManagerRuntime, agent: &str, basal: &BasalCoreClient) {
    runtime
        .advance_catalog_flows(agent, &mut Retries::new(), basal, None)
        .await
        .unwrap();
}

fn ensured(generation: i64) -> Reply {
    Reply::Result(json!({"flow_id": "copy", "generation": generation, "state": "ensured"}))
}

#[tokio::test(start_paused = true)]
async fn installed_unlisted_catalog_flow_is_visible_and_can_be_switched_on_and_off() {
    let _fixture = test_support::use_configuration_fixture(true);
    let root = ScratchDir::new("installed-unlisted-flow");
    let runtime = open(&root);
    let agent = seed(&runtime);
    test_support::publish_flow_fixture(&runtime, PACKAGE, Some("Sample fixture flow summary"))
        .await;
    apply_read(&runtime);

    let read = || async {
        let reply = runtime
            .read_agent_configuration(ReadRequest {
                agent_id: agent.clone(),
            })
            .await
            .unwrap();
        assert!(reply["flows"]
            .as_array()
            .unwrap()
            .iter()
            .all(|row| row["package"] != PACKAGE));
        let rows: Vec<_> = reply["other"]["flows"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|row| row["package"] == PACKAGE)
            .cloned()
            .collect();
        assert_eq!(
            rows.len(),
            1,
            "installed flow must appear once under other.flows"
        );
        rows.into_iter().next().unwrap()
    };
    let row = read().await;
    assert_eq!(row["checked"], false);
    assert_eq!(row["can_turn_on"], true);
    assert_eq!(row["can_turn_off"], false);
    assert_eq!(row["runs"], "automatic");
    assert_eq!(row["title"], "Sample fixture flow summary");
    assert_eq!(row["summary"], "Sample fixture flow summary");

    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));
    let mut on = Box::pin(runtime.configure_agent(turn_on(&agent, "on")));
    assert!(poll!(&mut on).is_pending());
    basal.reply(ensured(1));
    sweep(&runtime, &agent, &client).await;
    assert_eq!(on.await.unwrap().revision, 1);
    let row = read().await;
    assert_eq!(row["checked"], true);
    assert_eq!(row["can_turn_on"], false);
    assert_eq!(row["can_turn_off"], true);

    let off = serde_json::from_value(json!({
        "agentId": agent, "requestKey": "off", "expectedRevision": 1,
        "changes": [{"kind": "flow", "id": PACKAGE, "checked": false}],
    }))
    .unwrap();
    assert_eq!(runtime.configure_agent(off).await.unwrap().revision, 2);
    basal.reply(Reply::Result(
        json!({"flow_id": "copy", "generation": 2, "removed": true}),
    ));
    sweep(&runtime, &agent, &client).await;
    basal.expect_calls(&agent, &[("ensure", 1), ("remove", 2)]);
    assert_eq!(read().await["checked"], false);
}

#[tokio::test]
async fn installed_catalog_flow_does_not_duplicate_a_persona_or_template_row() {
    use super::super::{inventory::add_flows, model, PersonaLists};
    use prefrontal_core_store::catalog_flow::Need;
    use std::collections::BTreeSet;

    let root = ScratchDir::new("installed-flow-dedup");
    let runtime = open(&root);
    let installed =
        test_support::publish_flow_fixture(&runtime, PACKAGE, Some("Sample text")).await;

    let lists = PersonaLists {
        catalog_flows: vec![ListedFlow {
            package: PACKAGE.into(),
            need: Need::Recommended,
        }],
        ..Default::default()
    };
    let mut inventory = model::Inventory::default();
    inventory.add_installed_catalog_flows(&lists, &installed);
    let reply = inventory.read(&lists, &[]);
    assert_eq!(reply["flows"].as_array().unwrap().len(), 1);
    assert_eq!(reply["flows"][0]["package"], PACKAGE);
    assert_eq!(reply["flows"][0]["title"], "Sample text");
    assert_eq!(reply["flows"][0]["checked"], true);
    assert_eq!(reply["other"]["flows"], json!([]));

    let lists = PersonaLists::default();
    for template_name in [PACKAGE, "example--flow-watch"] {
        let mut inventory = model::Inventory::default();
        add_flows(
            &mut inventory,
            Some(
                serde_json::from_value(json!({"templates": [{
                    "name": template_name, "version": 2, "requires": {"modules": []},
                    "params": [{"name": "tone", "required": true}], "made_by": {"agents": true},
                }]}))
                .unwrap(),
            ),
            &lists,
            &BTreeSet::new(),
            &BTreeSet::new(),
            model::State::Served,
        );
        inventory.add_installed_catalog_flows(&lists, &installed);
        let reply = inventory.read(&lists, &[]);
        let rows: Vec<_> = [&reply["flows"], &reply["other"]["flows"]]
            .into_iter()
            .flat_map(|group| group.as_array().unwrap())
            .collect();
        assert_eq!(rows.len(), 1, "template {template_name}");
        assert_eq!(rows[0]["package"], template_name);
    }
}

#[tokio::test]
async fn catalog_flow_editions_use_recorded_supersession_and_keep_declared_rows() {
    use super::super::{inventory::add_flows, model, PersonaLists};
    use prefrontal_base::catalog_consumer::InstalledFlow;
    use prefrontal_core_store::catalog_flow::Need;
    use std::collections::BTreeSet;

    let root = ScratchDir::new("catalog-flow-editions");
    let runtime = open(&root);
    runtime
        .store
        .record_builtin_flow_supersede("board-tidy", "example--renamed")
        .unwrap();
    let clean_name = "@cortexkit/flow-board-tidy";
    let renamed = "@example/renamed";
    let installed = [clean_name, renamed]
        .into_iter()
        .map(|name| {
            (
                name.into(),
                InstalledFlow {
                    version: "1.0.0".into(),
                    title: Some("Sample title".into()),
                    summary: Some("Sample summary".into()),
                },
            )
        })
        .collect();
    let mut lists = PersonaLists {
        flows: serde_json::from_value(json!([{
            "package":"board-tidy", "version":7, "winning_tier":"registry", "need":"mandatory",
        }]))
        .unwrap(),
        ..Default::default()
    };
    let read =
        |lists: &PersonaLists| {
            let mut inventory = model::Inventory::default();
            add_flows(&mut inventory, Some(serde_json::from_value(json!({"templates":[{
            "name":"example--renamed", "version":1, "requires":{"modules":[]}, "params":[],
        }]})).unwrap()), lists, &BTreeSet::new(), &BTreeSet::new(), model::State::Served);
            inventory
                .hide_catalog_editions_of_persona_flows(&runtime.store, lists, &installed)
                .unwrap();
            inventory.add_installed_catalog_flows(lists, &installed);
            inventory.read(lists, &[])
        };
    let reply = read(&lists);
    assert_eq!(reply["flows"][0]["package"], "board-tidy");
    let extras = reply["other"]["flows"].as_array().unwrap();
    assert_eq!(extras.len(), 1);
    assert_eq!(extras[0]["package"], clean_name);
    assert_eq!(extras[0]["title"], "Sample title");

    lists.catalog_flows.push(ListedFlow {
        package: renamed.into(),
        need: Need::Recommended,
    });
    let declared = read(&lists);
    assert!(declared["flows"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row["package"] == renamed));
    assert_eq!(declared["other"]["flows"].as_array().unwrap(), extras);
}

#[tokio::test(start_paused = true)]
async fn unlisted_turn_on_recovers_both_crash_windows_and_replays_each_key_after_restart() {
    let _fixture = test_support::use_configuration_fixture(true);
    let root = ScratchDir::new("unlisted-flow-restart");
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));
    let runtime = open(&root);
    let agent = seed(&runtime);
    apply_read(&runtime);
    {
        let mut call = Box::pin(runtime.configure_agent(turn_on(&agent, "K1")));
        assert!(poll!(&mut call).is_pending());
        assert_eq!(
            runtime.store.catalog_flow_outcome(&agent, "K1").unwrap(),
            Some(TurnOnOutcome::Pending)
        );
        assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
        basal.expect_calls(&agent, &[]);
    }
    drop(runtime);

    // Nothing was sent before the restart. The follower must discover the
    // stored intent without a configure call waiting for the result.
    let runtime = open(&root);
    sweep(&runtime, &agent, &client).await;
    basal.expect_calls(&agent, &[]);
    apply_read(&runtime);
    basal.reply(Reply::Result(
        json!({"flow_id": "copy", "generation": 1, "state": "not_installed"}),
    ));
    sweep(&runtime, &agent, &client).await;
    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
    let k1 = runtime
        .configure_agent(turn_on(&agent, "K1"))
        .await
        .unwrap_err();
    assert_eq!(k1.code, "flow_not_installed");

    {
        let mut call = Box::pin(runtime.configure_agent(turn_on(&agent, "K2")));
        assert!(poll!(&mut call).is_pending());
    }
    let inputs = runtime.store.catalog_plan_inputs(&agent).unwrap();
    let send = runtime
        .store
        .claim_catalog_flow(
            &FlowSelection {
                agent: &agent,
                inputs: &inputs,
                projection: runtime.store.catalog_projection_version().1,
                listed: Some(&[]),
                fallback_persona: prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA,
            },
            &BTreeMap::new(),
        )
        .unwrap()
        .unwrap();
    basal.reply(ensured(2));
    assert_eq!(
        ManagerRuntime::send_catalog_flow(&client, &send).await,
        Some(Answer::State(State::Ensured, None, None))
    );
    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
    drop(runtime); // Basal answered, but the store never saw its answer.

    let runtime = open(&root);
    apply_read(&runtime);
    basal.reply(ensured(2));
    sweep(&runtime, &agent, &client).await;
    let saved = runtime.store.agent_configuration(&agent).unwrap().unwrap();
    assert_eq!(
        (saved.persona_id.as_str(), saved.revision),
        (
            prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA,
            1
        )
    );
    assert_eq!(saved.items.len(), 1);
    assert_eq!(saved.items[0].item_id, PACKAGE);
    assert!(saved.items[0].checked);
    drop(runtime);

    let runtime = open(&root);
    assert_eq!(
        runtime
            .configure_agent(turn_on(&agent, "K1"))
            .await
            .unwrap_err(),
        k1
    );
    assert_eq!(
        runtime
            .configure_agent(turn_on(&agent, "K2"))
            .await
            .unwrap()
            .revision,
        1
    );
    assert_eq!(
        runtime.store.agent_configuration(&agent).unwrap().unwrap(),
        saved
    );
    apply_read(&runtime);
    let mut already_on = turn_on(&agent, "already-on");
    already_on.expected_revision = 1;
    assert_eq!(
        runtime.configure_agent(already_on).await.unwrap().revision,
        2
    );
    sweep(&runtime, &agent, &client).await;
    basal.expect_calls(&agent, &[("ensure", 1), ("ensure", 2), ("ensure", 2)]);
}

#[tokio::test(start_paused = true)]
async fn unlisted_turn_on_guards_pending_package_but_settles_against_new_revision() {
    let _fixture = test_support::use_configuration_fixture(true);
    let root = ScratchDir::new("unlisted-flow-pending");
    let runtime = open(&root);
    let agent = seed(&runtime);
    apply_read(&runtime);
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));
    let mut batch = turn_on(&agent, "mixed");
    let unrelated = || {
        serde_json::from_value(
            json!({"kind": "capability", "id": "shell.exec/v1", "checked": true}),
        )
        .unwrap()
    };
    batch.changes.push(unrelated());
    assert_eq!(
        runtime.configure_agent(batch).await.unwrap_err().code,
        "flow_change_must_be_alone"
    );
    assert!(runtime
        .store
        .catalog_flow_outcome(&agent, "mixed")
        .unwrap()
        .is_none());
    assert!(runtime.store.catalog_flow_agents().unwrap().is_empty());

    let option = || {
        serde_json::from_value(
            json!({"kind": "option", "id": "reply_style", "value": "end_of_turn"}),
        )
        .unwrap()
    };
    let mut batch = turn_on(&agent, "mixed-option");
    batch.changes.push(option());
    assert_eq!(
        runtime.configure_agent(batch).await.unwrap_err().code,
        "flow_change_must_be_alone"
    );
    assert!(runtime.store.catalog_flow_agents().unwrap().is_empty());
    assert!(runtime
        .store
        .agent_persona_options(&agent)
        .unwrap()
        .is_empty());

    let mut call = Box::pin(runtime.configure_agent(turn_on(&agent, "on")));
    assert!(poll!(&mut call).is_pending());
    let mut replay = Box::pin(runtime.configure_agent(turn_on(&agent, "on")));
    let std::task::Poll::Ready(Err(unconfirmed)) = poll!(&mut replay) else {
        panic!("a same-key pending replay must return immediately");
    };
    assert_eq!(unconfirmed.code, "flow_change_unconfirmed");
    assert_eq!(unconfirmed.detail, Some(json!({"retryable": true})));
    let mut off = turn_on(&agent, "off");
    let Change::Local(change) = &mut off.changes[0] else {
        panic!("a flow change uses the local configuration request format");
    };
    change.checked = Some(false);
    assert_eq!(
        runtime.configure_agent(off).await.unwrap_err().code,
        "flow_change_pending"
    );
    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());

    let mut save = turn_on(&agent, "pending-option");
    save.changes = vec![option()];
    assert_eq!(runtime.configure_agent(save).await.unwrap().revision, 1);

    let mut edit = turn_on(&agent, "unrelated");
    edit.changes = vec![unrelated()];
    edit.expected_revision = 1;
    assert_eq!(runtime.configure_agent(edit).await.unwrap().revision, 2);
    basal.reply(Reply::Lost);
    sweep(&runtime, &agent, &client).await;
    assert_eq!(call.await.unwrap_err(), unconfirmed);
    assert_eq!(
        runtime.store.catalog_flow_outcome(&agent, "on").unwrap(),
        Some(TurnOnOutcome::Pending)
    );
    basal.reply(ensured(1));
    sweep(&runtime, &agent, &client).await;
    let (saved, options) = runtime
        .store
        .agent_configuration_with_options(&agent)
        .unwrap();
    let saved = saved.unwrap();
    assert_eq!(saved.revision, 3);
    assert_eq!(
        options.get("reply_style").map(String::as_str),
        Some("end_of_turn")
    );
    for id in [PACKAGE, "shell.exec/v1"] {
        assert!(
            saved
                .items
                .iter()
                .any(|item| item.item_id == id && item.checked),
            "missing {id}"
        );
    }
    basal.expect_calls(&agent, &[("ensure", 1), ("ensure", 1)]);
}

#[tokio::test(start_paused = true)]
async fn unlisted_turn_on_error_returns_basal_code_and_dispatches_remove() {
    let _fixture = test_support::use_configuration_fixture(true);
    let root = ScratchDir::new("unlisted-flow-refused");
    let runtime = open(&root);
    let agent = seed(&runtime);
    apply_read(&runtime);
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));
    let started = Instant::now();
    let mut call = Box::pin(runtime.configure_agent(turn_on(&agent, "on")));
    assert!(poll!(&mut call).is_pending());
    basal.reply(Reply::Error("version_revoked"));
    basal.reply(Reply::Result(
        json!({"flow_id": "copy", "generation": 2, "removed": true}),
    ));
    sweep(&runtime, &agent, &client).await;
    let refused = call.await.unwrap_err();
    assert!(
        started.elapsed() < SETTLEMENT_WAIT,
        "settlement commit must wake the caller"
    );
    assert_eq!(refused.code, "flow_change_refused");
    assert_eq!(refused.detail, Some(json!({"code": "version_revoked"})));
    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
    assert_eq!(
        runtime
            .configure_agent(turn_on(&agent, "on"))
            .await
            .unwrap_err(),
        refused
    );
    sweep(&runtime, &agent, &client).await;
    basal.expect_calls(&agent, &[("ensure", 1), ("remove", 2)]);
}

#[tokio::test(start_paused = true)]
async fn superseded_unlisted_turn_on_neither_resends_nor_removes() {
    let _fixture = test_support::use_configuration_fixture(true);
    let root = ScratchDir::new("unlisted-flow-superseded");
    let runtime = open(&root);
    let agent = seed(&runtime);
    apply_read(&runtime);
    let basal = Arc::new(Basal::default());
    let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));
    let mut first = Box::pin(runtime.configure_agent(turn_on(&agent, "first")));
    assert!(poll!(&mut first).is_pending());

    basal.reply(Reply::Superseded(7));
    sweep(&runtime, &agent, &client).await;
    let result = first.await.unwrap_err();
    assert_eq!(result.code, "flow_change_unconfirmed");
    assert_eq!(result.detail, Some(json!({"retryable": true})));
    assert_eq!(
        runtime.store.catalog_flow_outcome(&agent, "first").unwrap(),
        Some(TurnOnOutcome::Superseded),
    );
    assert!(runtime.store.agent_configuration(&agent).unwrap().is_none());
    sweep(&runtime, &agent, &client).await;
    basal.expect_calls(&agent, &[("ensure", 1)]);

    let mut next = Box::pin(runtime.configure_agent(turn_on(&agent, "next")));
    assert!(poll!(&mut next).is_pending());
    basal.reply(ensured(8));
    sweep(&runtime, &agent, &client).await;
    assert_eq!(next.await.unwrap().revision, 1);
    basal.expect_calls(&agent, &[("ensure", 1), ("ensure", 8)]);
}
