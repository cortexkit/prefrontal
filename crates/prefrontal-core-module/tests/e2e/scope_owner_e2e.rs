//! prefrontal-core registers its sessions as subc scopes on a real daemon.
//!
//! A head (an OpenCode head created with `agent.create`) and a worker it
//! launches are synced with `scope.sync`; a separate module then reads both
//! back with `scope.describe`: each is live at the epoch core persisted, the
//! head carries its agent with `delegates`, and the worker names the head as
//! its parent at the head's epoch. When the head's residence moves, the head
//! comes back at the next epoch and the worker names that new epoch, with the
//! daemon accepting every record. Cancelling the worker removes its scope.
//!
//! `#[ignore]` by default (builds subc-core in ../subconscious, binds loopback):
//!   cargo nextest run -p prefrontal-core-module --features fault-seams,test-support --test e2e --run-ignored all -E 'test(scope_owner)'

use crate::common;

use std::path::Path;
use std::time::Duration;

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{json, Value};
use subc_client_rs::{
    async_trait, HandlerOutcome, ModuleHandle, ModuleHandler, RequestCtx, ScopeDescribeReply,
};
use subc_protocol::manifest::{ModuleManifest, TrustTier};
use subc_protocol::scope::{ParentState, ScopeKind, ScopeParent, ScopeStatus};
use subc_protocol::{Flags, Frame, FrameType, Principal, Priority, PROTOCOL_VERSION};
use subc_transport::write_frame;

#[path = "scope_owner_e2e/agent_move.rs"]
mod agent_move;

const HEAD_SESSION: &str = "scope-owner-head-session";

struct Reader;

#[async_trait]
impl ModuleHandler for Reader {
    async fn handle(&self, _ctx: RequestCtx, _body: Vec<u8>) -> HandlerOutcome {
        HandlerOutcome::Response(Vec::new())
    }
}

/// A module that only reads scopes. The daemon answers `scope.describe` from
/// any registered module about any owner's scope (subc-client-rs documents
/// this on `ModuleHandle::scope_describe`), so it needs no grant.
pub(crate) async fn connect_reader(connection_file: &Path) -> ModuleHandle {
    let manifest = ModuleManifest::builder("scope-reader-stub".to_string(), "0.0.0".to_string())
        .trust_tier(Some(TrustTier::FirstParty))
        .protocol_ver(PROTOCOL_VERSION)
        .build();
    let (handle, serving) = subc_client_rs::serve_with_handle(connection_file, manifest, Reader)
        .await
        .expect("the scope reader registers");
    tokio::spawn(serving);
    handle
}

pub(crate) fn core_owner() -> Principal {
    Principal::Reserved {
        module_id: common::MODULE_ID.to_owned(),
    }
}

/// The stored `(scope ref, epoch, removed)` of the scope whose `column`
/// (`agent_id` for a head, `task_id` for a worker) equals `id`.
fn stored_scope(store: &Path, column: &str, id: &str) -> Option<(String, u64, bool)> {
    Connection::open(store)
        .unwrap()
        .query_row(
            &format!(
                "SELECT scope_ref, scope_epoch, removed_at IS NOT NULL FROM session_scope WHERE {column} = ?1"
            ),
            params![id],
            |row| Ok((row.get(0)?, row.get::<_, i64>(1)? as u64, row.get(2)?)),
        )
        .optional()
        .unwrap()
}

async fn wait_for_stored_scope(store: &Path, column: &str, id: &str) -> (String, u64) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if let Some((scope_ref, epoch, false)) = stored_scope(store, column, id) {
            return (scope_ref, epoch);
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "core never stored a live scope for {column} {id}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Describe the scope until `accept` returns true. Core syncs on its own
/// schedule, so the daemon may not have the change yet on the first read.
async fn describe_until(
    reader: &ModuleHandle,
    scope_ref: &str,
    what: &str,
    accept: impl Fn(&ScopeDescribeReply) -> bool,
) -> ScopeDescribeReply {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let reply = reader
            .scope_describe(core_owner(), scope_ref.to_owned())
            .await
            .expect("the daemon answers scope.describe");
        if accept(&reply) {
            return reply;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "{what} never showed up on the daemon; last answer {reply:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn adopted_runner_can_call_head_tools_but_not_raw_session_management() {
    let mut rig = common::host_rig::Rig::start(
        "runner-head-plan-admission",
        "runner-head-plan-admission",
        common::host_rig::HostState::default(),
    )
    .await;
    let session = "fixture-head-plan";
    let ask = rig
        .head_tool(session, "ask", json!({"action":"list"}))
        .await;
    assert_eq!(
        ask["isError"], false,
        "the composed head plan admits ask: {ask}"
    );

    let store = rig.core_store_path();
    let route =
        common::head_route_open(&mut rig.consumer, &store, 70_000, "opencode", session).await;
    for (corr, method, refusal) in [
        (70_001, "manager.launch", "caller_carrier_not_permitted"),
        (70_002, "rooms.create", "carrier_op_not_permitted"),
    ] {
        let error = common::try_raw_route_request(
            &mut rig.consumer,
            route,
            corr,
            json!({"method":method,"params":{}}),
        )
        .await
        .expect_err("a runner plan grants tools, not raw management operations");
        assert_eq!(error["code"], refusal, "{method}: {error}");
    }
}

#[tokio::test]
#[ignore = "builds subc-core in ../subconscious and binds loopback ports"]
async fn scope_owner_syncs_a_head_and_its_worker_and_describes_them_live() {
    use super::manager_llm_runner_substrate_e2e::{init_git_project_at, start_mason_rig};
    let wt_root = common::unique_temp_dir("scope-owner-worktrees");
    let (mut rig, _runner, _stop, _aft) =
        start_mason_rig("scope-owner-sync", false, Some(&wt_root), |root| {
            init_git_project_at(root);
        })
        .await;
    let store = rig.core_store_path();
    let machine_id: String = Connection::open(&store)
        .unwrap()
        .query_row(
            "SELECT machine_id FROM machine_binding WHERE binding_kind='local'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let created: Value = rig
        .register_head(
            "opencode",
            HEAD_SESSION,
            json!({
                "role": "assistant",
                "name": "Scope owner head",
                "tag": "scope-owner-e2e",
                "residence": {
                    "machine_id": machine_id,
                    "harness": "opencode",
                    "address_json": {
                        "version": 1,
                        "server": "scope-owner-server",
                        "session": HEAD_SESSION
                    }
                }
            }),
        )
        .await;
    let agent_id = created
        .pointer("/agent/agent_id")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("agent.create returns an agent id: {created}"))
        .to_owned();
    let launch_route =
        common::head_tool_route_open(&mut rig.consumer, &store, 70_000, "opencode", HEAD_SESSION)
            .await;
    let launched = common::head_tool_call(
        &mut rig.consumer,
        launch_route,
        70_001,
        "work",
        "scope-owner-launch",
        json!({"action":"run","prompt":"Do the work", "title":"Scope owner worker", "iq":50, "eq":50}),
    )
    .await;
    let launch = common::head_runner::WorkLaunch::from_tool_reply(launched);
    let worker_id = &launch.task_id;
    rig.launch_wait_running(worker_id).await;

    // Replacing a head epoch is permitted only after its old routes are idle.
    // Close the launch route, then wait for a control reply requested after its
    // GOODBYE so the daemon handles the close before the residence move below.
    let goodbye = Frame::build(
        FrameType::Goodbye,
        Flags::new(false, Priority::Passive, false),
        launch_route.channel,
        launch_route.epoch,
        0,
        Vec::new(),
    )
    .unwrap();
    write_frame(&mut rig.consumer, &goodbye).await.unwrap();
    common::catalog_list(&mut rig.consumer, 70_002).await;

    let (head_ref, head_epoch) = wait_for_stored_scope(&store, "agent_id", &agent_id).await;
    let (worker_ref, worker_epoch) = wait_for_stored_scope(&store, "task_id", worker_id).await;
    assert_eq!(head_epoch, 1);
    assert_eq!(worker_epoch, 1);

    let reader = connect_reader(&rig.daemon.connection_file).await;
    let head = describe_until(&reader, &head_ref, "the head scope", |reply| {
        reply.status == ScopeStatus::Live
    })
    .await;
    assert_eq!(head.scope_epoch, Some(head_epoch), "{head:?}");
    assert!(head.owner_synced && head.owner_configured, "{head:?}");
    let stamp = head.scope.expect("a live scope carries its stamp");
    assert_eq!(stamp.owner, core_owner());
    assert_eq!(stamp.kind, ScopeKind::Head);
    assert_eq!(
        stamp.attributes.agent_id.as_deref(),
        Some(agent_id.as_str())
    );
    assert!(
        stamp.attributes.delegates,
        "an OpenCode head acts as its agent"
    );
    assert!(stamp.owner_authorized, "core is a scope authority owner");

    let mut direct = common::json_route_open_with_identity("opencode", HEAD_SESSION);
    direct["scope"] = json!({"owner": core_owner(), "ref": head_ref, "scope_epoch": head_epoch});
    let refused = common::control_rpc(&mut rig.consumer, 70_003, direct).await;
    assert_eq!(refused.header.ty, FrameType::Error);
    let refused: Value = serde_json::from_slice(&refused.body).unwrap();
    assert_eq!(refused["code"], "scope_not_carrier", "{refused}");

    let worker = describe_until(&reader, &worker_ref, "the worker scope", |reply| {
        reply.status == ScopeStatus::Live
    })
    .await;
    assert_eq!(worker.scope_epoch, Some(worker_epoch), "{worker:?}");
    let stamp = worker.scope.expect("a live scope carries its stamp");
    assert_eq!(stamp.kind, ScopeKind::Worker);
    assert_eq!(
        stamp.parent,
        Some(ScopeParent::new(core_owner(), head_ref.clone(), head_epoch))
    );
    assert_eq!(stamp.parent_state, Some(ParentState::Linked));
    assert!(stamp.attributes.is_empty(), "a worker carries no agent");

    // The head's residence moves to a new session. The rig has no live
    // residence-flip driver, so the move is written straight into the agent
    // row, as the flip's completion would leave it; core's next sync pass
    // picks it up. The head comes back at epoch 2 under the same ref, and the
    // worker, still at its own epoch, names the head's new epoch.
    let mut connection = Connection::open(&store).unwrap();
    let moved_session = "scope-owner-head-session-moved";
    let mutation = connection.transaction().unwrap();
    mutation
        .execute(
            "UPDATE agent SET residence_address_json=?2 WHERE agent_id=?1",
            params![
                agent_id,
                json!({
                    "version": 1,
                    "server": "scope-owner-server",
                    "session": moved_session
                })
                .to_string()
            ],
        )
        .unwrap();
    mutation
        .execute(
            "UPDATE runner_head_binding SET native_session=?2 WHERE agent_id=?1",
            params![agent_id, moved_session],
        )
        .unwrap();
    mutation.commit().unwrap();
    let moved = describe_until(&reader, &head_ref, "the moved head", |reply| {
        reply.status == ScopeStatus::Live && reply.scope_epoch == Some(head_epoch + 1)
    })
    .await;
    assert_eq!(
        stored_scope(&store, "agent_id", &agent_id).map(|(_, epoch, _)| epoch),
        Some(head_epoch + 1)
    );
    assert!(moved
        .scope
        .is_some_and(|stamp| stamp.kind == ScopeKind::Head));
    let worker = describe_until(
        &reader,
        &worker_ref,
        "the worker under the moved head",
        |reply| {
            reply.status == ScopeStatus::Live
                && reply
                    .scope
                    .as_ref()
                    .and_then(|stamp| stamp.parent.as_ref())
                    .is_some_and(|parent| parent.scope_epoch == head_epoch + 1)
        },
    )
    .await;
    assert_eq!(
        worker.scope_epoch,
        Some(worker_epoch),
        "the worker keeps its epoch"
    );
    let stamp = worker.scope.expect("a live scope carries its stamp");
    assert_eq!(
        stamp.parent,
        Some(ScopeParent::new(
            core_owner(),
            head_ref.clone(),
            head_epoch + 1
        ))
    );
    assert_eq!(stamp.parent_state, Some(ParentState::Linked));
    assert!(
        !rig.daemon
            .module_stderr_log()
            .contains("scope.sync refused scope"),
        "the daemon accepted every record after the move"
    );

    // Cancelling the worker ends its scope; the head stays.
    rig.op("manager.cancel", json!({ "backgroundTaskId": worker_id }))
        .await;
    let ended = describe_until(&reader, &worker_ref, "the worker's removal", |reply| {
        reply.status != ScopeStatus::Live
    })
    .await;
    assert!(ended.owner_synced, "{ended:?}");
    assert!(
        matches!(ended.status, ScopeStatus::Ended | ScopeStatus::NotLive),
        "{ended:?}"
    );
    assert_eq!(
        stored_scope(&store, "task_id", worker_id).map(|(_, epoch, removed)| (epoch, removed)),
        Some((worker_epoch, true)),
        "the removal is stored with the epoch it ended"
    );
    let head = reader
        .scope_describe(core_owner(), head_ref.clone())
        .await
        .unwrap();
    assert_eq!(head.status, ScopeStatus::Live);
    assert!(
        rig.daemon
            .module_stderr_log()
            .contains("scope.sync accepted generation"),
        "core logs its first accepted sync"
    );
    let _ = std::fs::remove_dir_all(&wt_root);
}
