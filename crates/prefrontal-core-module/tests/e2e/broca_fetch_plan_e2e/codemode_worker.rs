use super::*;
use common::host_rig::{run_tool_role_manifest, spawn_run_tool_role_provider};
use std::path::Path;
use subc_protocol::{BindIdentity, Flags, Frame, FrameType, Priority, RouteTarget};

const BASAL_TOOLS: &[(&str, &[&str])] = &[("codemode", &["basal:codemode/v1"])];

/// Call core's management surface as Basal: codemode run scopes are opened and
/// closed only by Basal, so the route carries Basal's supervised launch identity.
async fn core_call(
    connection_file: &Path,
    nonce: &str,
    corr: u64,
    method: &str,
    params: Value,
) -> Value {
    let mut stream = common::connect_consumer(connection_file).await;
    let opened = common::control_rpc(
        &mut stream,
        corr,
        json!({
            "op": "route.open",
            "target": RouteTarget::ManagementSurface { module_id: common::MODULE_ID.into() },
            "identity": BindIdentity::new("basal", "worker-program"),
            "consumer_identity": {"module_id": "basal", "launch_nonce": nonce},
        }),
    )
    .await;
    let body: Value = serde_json::from_slice(&opened.body).unwrap();
    assert_eq!(opened.header.ty, FrameType::Response, "{body}");
    let route = common::TestRoute {
        channel: body["route_channel"].as_u64().unwrap() as u16,
        epoch: body["route_epoch"].as_u64().unwrap() as u32,
    };
    common::raw_route_request(
        &mut stream,
        route,
        corr + 1,
        json!({"method": method, "params": params}),
    )
    .await["result"]
        .clone()
}

#[tokio::test]
#[ignore = "requires the daemon worker-runs/v1 cut, builds subc-core and binds loopback ports"]
async fn a_mason_program_calls_aft_through_a_worker_parented_run_without_agent_authority() {
    let label = "mason-codemode-worker";
    let worktrees = unique_temp_dir("codemode-worker-worktrees");
    let (mut rig, identities) = Rig::start_with_projects_registry_and_stand_ins(
        label,
        "op-parent",
        HostState::default(),
        init_git_project_at,
        &[
            run_tool_role_manifest("basal", BASAL_TOOLS),
            common::host_rig::llm_runner_manifest(),
        ],
        None,
        Some(&worktrees),
    )
    .await;
    let nonce = &identities["basal"].nonce;
    let (basal_stop, _) = spawn_run_tool_role_provider(
        &rig.daemon.connection_file,
        "basal",
        BASAL_TOOLS,
        Some(nonce),
    )
    .await;
    let (aft_stop, aft_calls) =
        spawn_run_tool_role_provider(&rig.daemon.connection_file, "aft", AFT_TOOLS, None).await;
    let mut llm = planned();
    llm.optional_tools_capability = true;
    let llm = Arc::new(Mutex::new(llm));
    let llm_stop = spawn_llm_runner_provider_with_nonce(
        &rig.daemon.connection_file,
        llm,
        Some(identities["broca"].nonce.clone()),
    )
    .await;
    let _routing_stop =
        spawn_routing_provider_with_variant(&rig.daemon.connection_file, Some("xhigh")).await;
    wait_for_catalog(&mut rig.consumer, "basal", Duration::from_secs(5)).await;
    wait_for_catalog(&mut rig.consumer, "aft", Duration::from_secs(5)).await;
    let (project, _) = rig.register_single_root_project().await;
    let task_id = launch_mason(&mut rig, "Mason codemode worker").await;
    let task_id = task_id.as_str();
    rig.launch_wait_running(task_id).await;
    wait_for("admitted codemode grant", Duration::from_secs(15), || {
        (run_state(&rig, task_id)["plan"]["granted_capabilities"] == json!(["basal:codemode/v1"]))
            .then_some(())
    })
    .await;
    let (worker_ref, worker_epoch) = worker_scope(&rig, task_id);
    let db = Connection::open(rig.core_store_path()).unwrap();
    let head_agent: String = db.query_row(
        "SELECT h.agent_id FROM session_scope w JOIN session_scope h ON h.scope_ref=w.parent_ref WHERE w.task_id=?1 AND h.kind='head' AND h.removed_at IS NULL",
        [task_id], |row| row.get(0),
    ).unwrap();
    let raw: String = db
        .query_row(
            "SELECT worktree_json FROM manager_task WHERE background_task_id=?1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    let worker_session: String = db
        .query_row(
            "SELECT session_id FROM manager_task WHERE background_task_id=?1",
            [task_id],
            |row| row.get(0),
        )
        .unwrap();
    let checkout = serde_json::from_str::<Value>(&raw).unwrap()["path"]
        .as_str()
        .unwrap()
        .to_owned();
    let opened = core_call(&rig.daemon.connection_file, nonce, 70_000, "codemode.run_scope.open", json!({
        "invoking_scope":{"ref":worker_ref,"epoch":worker_epoch},
        "run_id":"mason-program-run", "expires_at_ms":chrono::Utc::now().timestamp_millis() + 60_000,
    })).await;
    assert!(
        opened["catalog"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["tool"] == "read" && tool["module"] == "aft"),
        "{opened}"
    );
    let stored: (Option<String>, Option<String>, String) = db.query_row(
        "SELECT agent_id,task_id,invoking_ref FROM codemode_run_scope WHERE run_id='mason-program-run'", [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap();
    assert_eq!(stored, (None, Some(task_id.into()), worker_ref.clone()));

    // Basal carries its program's run to AFT. Admission depends on core holding
    // the worker's parent route for the same checkout, scope reference and epoch.
    let mut wire = common::connect_consumer(&rig.daemon.connection_file).await;
    let route = common::control_rpc(&mut wire, 100, json!({
        "op":"route.open", "target":RouteTarget::ToolProvider { module_id:"aft".into() },
        "identity":prefrontal_core_module::llm_runner_consumer::bind_identity(Path::new(&checkout), &worker_session),
        "consumer_identity":{"module_id":"basal","launch_nonce":nonce},
        "scope":{"owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},"ref":opened["scope"]["ref"],"scope_epoch":opened["scope"]["epoch"]},
    })).await;
    assert_eq!(
        route.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&route.body)
    );
    let route: Value = serde_json::from_slice(&route.body).unwrap();
    let call = Frame::build(
        FrameType::Request,
        Flags::new(false, Priority::Interactive, false),
        route["route_channel"].as_u64().unwrap() as u16,
        route["route_epoch"].as_u64().unwrap() as u32,
        101,
        serde_json::to_vec(&json!({"name":"read","arguments":{"path":"src/lib.rs"}})).unwrap(),
    )
    .unwrap();
    subc_transport::write_frame(&mut wire, &call).await.unwrap();
    let reply = common::read_frame_timeout(&mut wire, "program read").await;
    assert_eq!(
        reply.header.ty,
        FrameType::Response,
        "{}",
        String::from_utf8_lossy(&reply.body)
    );
    let result: Value = serde_json::from_slice(&reply.body).unwrap();
    assert_eq!(result["isError"], false);
    let calls = aft_calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0]["request"]["name"], "read");
    let stamp = &calls[0]["bind"]["scope"];
    assert_eq!(stamp["ref"], opened["scope"]["ref"]);
    assert_eq!(stamp["kind"], "ephemeral");
    assert_eq!(stamp["parent"]["ref"], worker_ref);
    assert_eq!(stamp["parent"]["scope_epoch"], worker_epoch);
    assert!(stamp["attributes"].get("agent_id").is_none());
    assert_eq!(stamp["attributes"]["run_id"], "mason-program-run");
    assert_eq!(stamp["attributes"]["on_behalf_of_agent"], head_agent);
    assert_eq!(calls[0]["bind"]["call_mode"], "codemode");
    drop(calls);
    core_call(
        &rig.daemon.connection_file,
        nonce,
        70_010,
        "codemode.run_scope.close",
        json!({"run_id":"mason-program-run","epoch":1}),
    )
    .await;
    drop((basal_stop, aft_stop, llm_stop, project));
}
