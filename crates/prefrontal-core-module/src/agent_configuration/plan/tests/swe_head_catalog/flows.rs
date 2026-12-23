use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::Duration;

use prefrontal_core_store::flow_instance::instance_flow_id;
use prefrontal_core_store::persona_flow_binding::PersonaFlowBinding;
use subc_protocol::{ErrorBody, Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};

use super::{published_pins, unsaved_builtin_head, ManagerRuntime, HEAD, HEAD_MANIFEST};
use crate::agent_configuration::ReadRequest;
use crate::persona_selection_test_support::catalog_fixture;
use serde_json::{json, Value};

const BOARD: &str = "@cortexkit/flow-board-tidy";
const BOARD_SUMMARY: &str = "Sample board tidy catalog fixture summary";
const KEEPER: &str = "@cortexkit/flow-memory-keeper-list";
const KEEPER_SUMMARY: &str = "Sample catalog fixture summary";

async fn publish_fleet(runtime: &ManagerRuntime) -> Vec<String> {
    let root = runtime.data_dir().unwrap();
    let fixture = catalog_fixture(runtime, root);
    fixture.publish(3, &published_pins(root)).await;
    assert_eq!(
        fixture
            .consumer
            .installed_packages()
            .persona_pin(HEAD)
            .unwrap()
            .version,
        "1.2.1"
    );

    let manifest: Value = serde_json::from_slice(HEAD_MANIFEST).unwrap();
    let mut flows = manifest["requires"]["packages"]
        .as_object()
        .unwrap()
        .clone();
    flows.remove("@cortexkit/persona-base").unwrap();
    flows.insert(BOARD.into(), json!("=1.0.0"));
    flows.insert("@cortexkit/flow-remind-at".into(), json!("=1.0.0"));
    let packages: Vec<_> = flows
        .iter()
        .map(|(name, version)| {
            let title = match name.as_str() {
                BOARD | "@cortexkit/flow-docs-proposals" | KEEPER => None,
                _ => Some("Sample catalog fixture title"),
            };
            let summary = if name == BOARD {
                BOARD_SUMMARY
            } else {
                KEEPER_SUMMARY
            };
            json!({
                "name": name, "version": version.as_str().unwrap().trim_start_matches('='),
                "kind": "flow", "here": "active", "title": title, "summary": summary,
            })
        })
        .collect();
    fixture.publish_installed_flows(&packages).await;
    flows.into_iter().map(|(name, _)| name).collect()
}

pub(super) fn confirm_running_copies(runtime: &ManagerRuntime, agent: &str) -> String {
    let board_id = instance_flow_id("board-tidy", agent);
    runtime
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO flow_instance(flow_id, agent_id, package, declared_version,
                 confirmed_version, updated_at_ms) VALUES (?1, ?2, 'board-tidy', 9, 9, 1)",
                (&board_id, agent),
            )
        })
        .unwrap();
    let project = runtime
        .store
        .get_agent_row(agent)
        .unwrap()
        .unwrap()
        .project_id
        .unwrap();
    runtime
        .store
        .settle_persona_flow_binding(
            agent,
            &PersonaFlowBinding {
                package: "docs-proposals".into(),
                version: 3,
                params: [("project_id".into(), json!(project))].into(),
                project_id: project,
                flow_id: "fixture-docs-copy".into(),
                expires_at_ms: i64::MAX,
                owned: true,
            },
            1,
        )
        .unwrap();
    board_id
}

async fn serve_automations(runtime: &ManagerRuntime) -> Arc<AtomicBool> {
    let mut templates: Value = serde_json::from_str(include_str!(
        "../../../../../../../test-vectors/basal-flows-phone-v1.8/templates.json"
    ))
    .unwrap();
    let rows = templates["templates"].as_array_mut().unwrap();
    rows[0]["name"] = json!("board-tidy");
    rows[0]["version"] = json!(9);
    rows[0]["title"] = json!("Tidy this agent's board");
    rows[0]["requires"]["modules"] = json!(["prefrontal"]);
    rows[0]["made_by"] = json!({"personas":["swe-head"]});
    rows[1]["name"] = json!("docs-proposals");
    rows[1]["version"] = json!(3);
    rows[1]["title"] = json!("Docs proposals for one project");
    rows[1]["requires"]["modules"] = json!(["magic-context"]);
    rows[1]["params"] = json!([{"name":"project_id", "required":true}]);
    let mut old_ci = rows[1].clone();
    old_ci["name"] = json!("github-ci-watch");
    old_ci["version"] = json!(2);
    let mut mapped_board = rows[0].clone();
    mapped_board["name"] = json!("cortexkit--flow-board-tidy");
    let mut unrelated = rows[1].clone();
    unrelated["name"] = json!("fixture-unrelated");
    unrelated["requires"]["modules"] = json!([]);
    rows.push(old_ci);
    rows.push(mapped_board);
    rows.push(unrelated);

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .unwrap();
    let key = [7; 32];
    let daemon_id = [9; 16];
    let file = runtime.connection_file();
    std::fs::write(
        file,
        json!({
            "schema":1, "key":key, "daemon_id":daemon_id, "pid":std::process::id(),
            "daemon_ver":"0.46.0",
            "endpoints":[{"host":"127.0.0.1","port":listener.local_addr().unwrap().port()}]
        })
        .to_string(),
    )
    .unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let failing = Arc::new(AtomicBool::new(false));
    let refuse = failing.clone();
    tokio::spawn(async move {
        while let Ok((mut wire, _)) = listener.accept().await {
            let templates = templates.clone();
            let refuse = refuse.clone();
            tokio::spawn(async move {
                authenticate_server(&mut wire, &key, &daemon_id, "test", Duration::from_secs(5))
                    .await
                    .unwrap();
                while let Some(frame) = read_frame(&mut wire).await.unwrap() {
                    if frame.header.ty != FrameType::Request {
                        continue;
                    }
                    let request: Value = serde_json::from_slice(&frame.body).unwrap();
                    let (ty, reply) = match (request["op"].as_str(), request["method"].as_str()) {
                        (Some("catalog.list"), _) => (
                            FrameType::Response,
                            json!({
                                "op":"catalog.list", "generation":1, "subc_ops":["catalog.list"],
                                "modules":[{"module_id":"basal", "control_ops":[], "roles":[]}],
                            }),
                        ),
                        (Some("route.open"), _) => (
                            FrameType::Response,
                            json!({
                                "op":"route.open", "route_channel":7, "route_epoch":3,
                            }),
                        ),
                        (_, Some("flow.templates")) if !refuse.load(Ordering::Relaxed) => {
                            (FrameType::Response, json!({"result":templates}))
                        }
                        (_, Some("flow.templates")) => (
                            FrameType::Error,
                            json!(ErrorBody::new("not_permitted", "Sample text")),
                        ),
                        _ => (
                            FrameType::Error,
                            json!(ErrorBody::new("fixture_refused", "Sample text")),
                        ),
                    };
                    let response = Frame::build(
                        ty,
                        Flags::new(false, Priority::Passive, false),
                        frame.header.channel,
                        frame.header.epoch,
                        frame.header.corr,
                        serde_json::to_vec(&reply).unwrap(),
                    )
                    .unwrap();
                    write_frame(&mut wire, &response).await.unwrap();
                }
            });
        }
    });
    failing
}

fn row<'a>(rows: &'a Value, package: &str) -> &'a Value {
    rows.as_array()
        .unwrap()
        .iter()
        .find(|row| row["package"] == package)
        .unwrap_or_else(|| panic!("missing flow {package}: {rows}"))
}

#[tokio::test]
async fn catalog_flows_in_legacy_head_configuration() {
    let runtime = crate::manager_runtime::tests::runtime();
    let agent = unsaved_builtin_head(&runtime);
    let packages = publish_fleet(&runtime).await;
    assert_eq!(packages.len(), 11);
    confirm_running_copies(&runtime, &agent);
    let failing = serve_automations(&runtime).await;
    let read = || {
        runtime.read_agent_configuration(ReadRequest {
            agent_id: agent.clone(),
        })
    };
    let successful = read().await.unwrap();
    assert_eq!(
        row(&successful["other"]["flows"], "fixture-unrelated")["summary"],
        "A test flow."
    );
    failing.store(true, Ordering::Relaxed);
    let refused = read().await.unwrap();

    for (reply, state) in [
        (&successful, "needs_setup"),
        (&refused, "catalog_unavailable"),
    ] {
        assert_eq!(reply["persona"], json!({"id":HEAD,"version":"1.2.1"}));
        let board = row(&reply["flows"], BOARD);
        assert_ne!(
            board["flow_ids"],
            json!([instance_flow_id("board-tidy", &agent)])
        );
        assert_eq!(board["summary"], BOARD_SUMMARY);
        let keeper = row(&reply["flows"], KEEPER);
        assert_eq!(keeper["template_id"], "cortexkit--flow-memory-keeper-list");
        assert_eq!(keeper["state"], state);
        assert_eq!(keeper["checked"], false);
        assert_eq!(keeper["summary"], KEEPER_SUMMARY);
    }
}
