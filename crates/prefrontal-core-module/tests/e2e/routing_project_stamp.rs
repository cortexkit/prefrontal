#![forbid(unsafe_code)]

//! Physical project-bind proof for core's routing client.
//!
//! Run this gate alone from a checkout with the sibling daemon checkout:
//! ```sh
//! cargo nextest run --locked -p prefrontal-core-module --features fault-seams,test-support --test e2e --run-ignored all --success-output immediate -E 'test(=routing_project_stamp::project_routing_binds_share_process_store_and_trusted_stamp)'
//! ```
//! `CK_PREFRONTAL_ROUTING_BIN` may instead name an already-built routing binary.
//! A real supervised core receives launches from a head in project A, creates
//! the spending worker scopes, and selects for project B then project A under
//! those exact epochs.
//! Each JSON proof line reports routing's PID from the daemon's spawn log,
//! its real SQLite path, and the decision's project id.
//! Routing persists that id from the daemon's bind stamp, not from settings.

use crate::common;
#[path = "../support/routing/daemon_fixtures.rs"]
mod routing_fixtures;

use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
use subc_client_rs::{async_trait, HandlerOutcome, ModuleHandle, ModuleHandler, RequestCtx};
use subc_protocol::{
    manifest::{
        CapabilityDeclarations, Concurrency, ManagementOperation, ManagementOperationKind,
        ModuleManifest, ProviderRole, TrustTier,
    },
    FrameType,
};

const ROUTING: &str = "striatum";
const CONSUMER: &str = prefrontal_core::module_name!(".mason");
const PROJECT_A: &str = "pj-stamp-proof-A";
const PROJECT_B: &str = "pj-stamp-proof-B";

struct Projects {
    enumeration: Value,
    roots: Vec<(String, PathBuf, Value)>,
}
#[async_trait]
impl ModuleHandler for Projects {
    async fn handle(&self, _ctx: RequestCtx, body: Vec<u8>) -> HandlerOutcome {
        let request: Value = serde_json::from_slice(&body).unwrap();
        let answer = match request["method"].as_str() {
            Some("enumerate") => self.enumeration.clone(),
            Some(prefrontal_base::catalog_install::INSTALL_GENERATION_OP) => {
                common::host_rig::empty_install_generation(&request)
            }
            Some("resolve") => {
                let query = request["params"]["canonicalRoot"]
                    .as_str()
                    .expect("project resolve names canonicalRoot");
                if let Some((id, root, record)) = self
                    .roots
                    .iter()
                    .filter(|(_, root, _)| Path::new(query).starts_with(root))
                    .max_by_key(|(_, root, _)| root.components().count())
                {
                    let mut answer: Value = serde_json::from_str(include_str!(
                        "../fixtures/entorhinal-goldens/resolve-root.json"
                    ))
                    .unwrap();
                    let result = &mut answer["result"];
                    result["projectId"] = json!(id);
                    result["projectName"] = json!(id);
                    result["canonicalRoot"] = json!(query);
                    result["matchedRoot"] = json!(root);
                    result["rootRecords"] = json!([record]);
                    result["gone"] = json!(false);
                    result["via"] = json!(if Path::new(query) == root {
                        "root"
                    } else {
                        "walk"
                    });
                    if let Some(binding) = request["params"].get("executionBinding") {
                        let active = binding["root"] == json!(root)
                            && binding["incarnation"] == record["incarnation"]["value"]
                            && binding["registrationEpoch"] == record["registrationEpoch"];
                        result["bindingStatus"] = json!(if active { "active" } else { "retired" });
                    }
                    answer
                } else {
                    let mut answer: Value = serde_json::from_str(include_str!(
                        "../fixtures/entorhinal-goldens/resolve-implicit.json"
                    ))
                    .unwrap();
                    answer["result"]["canonicalRoot"] = json!(query);
                    answer["result"]["projectId"] =
                        json!(format!("pj-unmapped-{}", blake3::hash(query.as_bytes())));
                    answer
                }
            }
            _ => {
                return HandlerOutcome::Error {
                    code: "unsupported_by_stamp_fixture".into(),
                    message: request.to_string(),
                }
            }
        };
        HandlerOutcome::Response(serde_json::to_vec(&answer).unwrap())
    }
}
struct ProjectService {
    _handle: ModuleHandle,
    serving: tokio::task::JoinHandle<()>,
}
impl Drop for ProjectService {
    fn drop(&mut self) {
        self.serving.abort();
    }
}

async fn project_service(connection: &Path, roots: [(&str, &Path); 2]) -> ProjectService {
    let mut enumeration: Value = serde_json::from_str(include_str!(
        "../fixtures/entorhinal-goldens/enumerate.json"
    ))
    .unwrap();
    let template = enumeration["result"]["projects"][1].clone();
    let mut entries = Vec::new();
    let mut served = Vec::new();
    for (index, (id, root)) in roots.into_iter().enumerate() {
        let root = std::fs::canonicalize(root).unwrap();
        let mut entry = template.clone();
        let mut record = template["rootRecords"][1].clone();
        record["root"] = json!(root);
        record["remotes"] = json!([]);
        record["incarnation"]["value"] = json!(format!("{:064x}", index + 1));
        record["registrationEpoch"] = json!(format!("{:032x}", index + 1));
        std::fs::write(
            root.join(".git/cortexkit-root-incarnation"),
            format!("{}\n", record["incarnation"]["value"].as_str().unwrap()),
        )
        .unwrap();
        entry["projectId"] = json!(id);
        entry["name"] = json!(id);
        entry["roots"] = json!([root]);
        entry["rootRecords"] = json!([record]);
        entries.push(entry);
        served.push((id.to_owned(), root, record));
    }
    enumeration["result"]["projects"] = json!(entries);
    let operations = [
        "resolve",
        "enumerate",
        prefrontal_base::catalog_install::INSTALL_GENERATION_OP,
    ]
    .into_iter()
    .map(|name| ManagementOperation {
        name: name.into(),
        kind: ManagementOperationKind::Query,
        description: None,
    })
    .collect();
    let manifest = ModuleManifest::builder("entorhinal", "0.0.0")
        .trust_tier(Some(TrustTier::FirstParty))
        .protocol_ver(subc_protocol::PROTOCOL_VERSION)
        .capabilities(Some(CapabilityDeclarations {
            provides: vec!["project-identity/v1".into()],
            requires: Vec::new(),
            must_never_reach: Vec::new(),
        }))
        .provides(vec![ProviderRole::ManagementSurface {
            concurrency: Concurrency::ModuleManaged,
            operations,
            config_schema: json!({"type":"object"}),
            observability: Vec::new(),
            identity_scope: Vec::new(),
        }])
        .build();
    let (handle, serving) = subc_client_rs::serve_with_handle(
        connection,
        manifest,
        Projects {
            enumeration,
            roots: served,
        },
    )
    .await
    .expect("register project authority fixture");
    ProjectService {
        _handle: handle,
        serving: tokio::spawn(async move {
            serving.await.expect("serve project authority");
        }),
    }
}

fn served_catalog_pins() -> [String; 2] {
    let mut arguments = json!({"include_retired":true,"paged":true});
    let mut models = serde_json::Map::new();
    loop {
        let page = routing_fixtures::FusiformCatalog::reply(
            &json!({"name":"catalog.get","arguments":arguments}),
        );
        models.extend(
            page["result"]["models"]
                .as_object()
                .expect("served Fusiform catalog.get models")
                .clone(),
        );
        let Some(token) = page["result"]["next_page_token"].as_str() else {
            break;
        };
        arguments["page_token"] = json!(token);
    }
    // Read the exact public pages the stand-in serves. Unknown output ceilings
    // are valid catalog data, not a reason to discard otherwise usable pins.
    let routes: Vec<_> = models
        .iter()
        .filter(|(route, model)| {
            route.starts_with("anthropic/")
                && model["existence"] == "present"
                && model["limit.context"]
                    .as_u64()
                    .is_some_and(|window| window > 32_000)
                // Routing can place a pin only on a graded model.
                && model.get("quality.elo").is_some()
        })
        .map(|(route, _)| route.clone())
        .take(2)
        .collect();
    assert_eq!(routes.len(), 2, "the catalog.get pages served by routing_fixtures::FusiformCatalog must contain two present, graded Anthropic routes with a context window over 32,000; served keys: {:?}", models.keys().collect::<Vec<_>>());
    [routes[0].clone(), routes[1].clone()]
}

#[test]
fn project_stamp_pins_exist_in_the_served_fusiform_catalog() {
    let routes = served_catalog_pins();
    assert_ne!(routes[0], routes[1]);
}

async fn wait_for_routing(consumer: &mut tokio::net::TcpStream) {
    for module in ["entorhinal", "claustrum", "fusiform", ROUTING] {
        common::wait_for_catalog(consumer, module, common::SETUP_TIMEOUT).await;
    }
    let restarted = common::control_rpc(
        consumer,
        5900,
        json!({"op":"supervisor.restart","module_id":ROUTING}),
    )
    .await;
    assert_eq!(restarted.header.ty, FrameType::Response);
    let restarted: Value = serde_json::from_slice(&restarted.body).unwrap();
    assert_eq!(restarted["applied"], true);
    let deadline = tokio::time::Instant::now() + common::SETUP_TIMEOUT;
    loop {
        let frame = common::control_rpc(
            consumer,
            5901,
            json!({"op":"supervisor.health_probe","module_id":ROUTING}),
        )
        .await;
        let health: Value = serde_json::from_slice(&frame.body).unwrap();
        if routing_fixtures::routing_health_reached_fixtures(&health) {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "routing did not load its real fixture inputs: {health}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn routing_processes_from_log(log: &str) -> Vec<u32> {
    let ansi = regex::Regex::new(r"\x1b\[[0-9;]*m").unwrap();
    let plain = ansi.replace_all(log, "");
    let module = regex::Regex::new(r#"module_id=\"?striatum\"?(?:\s|$)"#).unwrap();
    let pid = regex::Regex::new(r"\bpid=(\d+)").unwrap();
    let mut processes = Vec::new();
    for line in plain
        .lines()
        .filter(|line| line.contains("module spawned") && module.is_match(line))
    {
        if let Some(pid) = pid
            .captures(line)
            .and_then(|capture| capture[1].parse::<u32>().ok())
        {
            if !processes.contains(&pid) {
                processes.push(pid);
            }
        }
    }
    processes
}

/// The routing module's processes in the daemon's live-children roster
/// (`<run dir>/live-children.json`), which the daemon rewrites at each spawn.
fn routing_processes_from_roster(roster: &str) -> Vec<u32> {
    let Ok(roster) = serde_json::from_str::<Value>(roster) else {
        return Vec::new();
    };
    let mut processes = Vec::new();
    for child in roster["children"].as_array().into_iter().flatten() {
        if child["module_id"] == ROUTING {
            if let Some(pid) = child["pid"]
                .as_u64()
                .and_then(|pid| u32::try_from(pid).ok())
            {
                if !processes.contains(&pid) {
                    processes.push(pid);
                }
            }
        }
    }
    processes
}

/// Routing's process ids as the daemon records them: its spawn log lines, which
/// newer daemons no longer write at the logged level, and its live-children
/// roster.
fn routing_processes(daemon: &common::host_rig::RealDaemon) -> Vec<u32> {
    let mut processes = routing_processes_from_log(&daemon.daemon_log());
    let roster = std::fs::read_to_string(
        daemon
            .rig_dir()
            .join("data/cortexkit/run/live-children.json"),
    )
    .unwrap_or_default();
    for pid in routing_processes_from_roster(&roster) {
        if !processes.contains(&pid) {
            processes.push(pid);
        }
    }
    processes
}

struct RoutingStderr<'a>(&'a common::host_rig::RealDaemon);
impl Drop for RoutingStderr<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let path = self
                .0
                .rig_dir()
                .join("data/cortexkit/run/logs/striatum.stderr.log");
            eprintln!(
                "routing module stderr ({}):\n{}",
                path.display(),
                std::fs::read_to_string(&path).unwrap_or_else(|error| format!(
                    "supervised routing stderr was not created: {error}"
                ))
            );
            eprintln!(
                "routing supervisor spawn evidence:\n{}",
                self.0.daemon_log()
            );
        }
    }
}
#[test]
fn stamp_process_evidence_uses_only_the_routing_modules_spawn_lines() {
    let log = "subc: module spawned module_id=prefrontal-core pid=11\nsubc: module spawned module_id=striatum pid=22\nsubc: supervised module exited abnormally (crash) module_id=striatum pid=22\nsubc: module spawned module_id=striatum pid=33\nsubc: module spawned module_id=striatum pid=33\n";
    assert_eq!(routing_processes_from_log(log), vec![22, 33]);
    assert_eq!(
        routing_processes_from_log(
            "\x1b[32mINFO\x1b[0m subc: module spawned module_id=\"striatum\" pid=44\n"
        ),
        vec![44]
    );
    assert!(
        routing_processes_from_log("subc: module spawned module_id=striatum-other pid=99\n")
            .is_empty()
    );
    assert_eq!(
        routing_processes_from_roster(
            r#"{"version":2,"children":[{"module_id":"striatum","pid":55},{"module_id":"prefrontal","pid":66},{"module_id":"striatum-other","pid":77}]}"#
        ),
        vec![55]
    );
    assert!(routing_processes_from_roster("").is_empty());
}

fn assert_proof(
    root: &Path,
    project: &str,
    decision: &str,
    store: &Path,
    daemon: &common::host_rig::RealDaemon,
    before: &[u32],
) {
    let pids = routing_processes(daemon);
    let row =
        rusqlite::Connection::open_with_flags(store, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .ok()
            .and_then(|db| {
                db.query_row(
                    "SELECT project_id, principal FROM routing_v1_decision WHERE decision_id=?1",
                    [decision],
                    |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, String>(1)?)),
                )
                .ok()
            });
    let trusted = row.as_ref().and_then(|row| row.0.as_deref());
    let alive = |pid: &u32| {
        std::process::Command::new("/bin/kill")
            .args(["-0", &pid.to_string()])
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status()
            .is_ok_and(|status| status.success())
    };
    let live: Vec<_> = pids.iter().copied().filter(|pid| alive(pid)).collect();
    let path = std::fs::canonicalize(store).unwrap_or_else(|_| store.to_path_buf());
    println!(
        "{}",
        json!({"proof":"routing_project_bind","bind_root":root,"decision_id":decision,
        "process_id":pids.last(),"all_observed_process_ids":pids,"live_process_ids":live,"store_path":path,
        "decision_found_in_store":row.is_some(),"trusted_project_id":trusted,
        "principal":row.as_ref().map(|row|row.1.as_str())})
    );
    assert!(!before.is_empty());
    assert!(before.iter().all(|pid| *pid > 0));
    assert_eq!(
        live,
        vec![*before.last().unwrap()],
        "the initial process was deliberately restarted; only the latest routing PID may be live"
    );
    assert_eq!(
        pids, before,
        "binding another project must not spawn a different routing process"
    );
    assert!(
        row.is_some(),
        "both binds must write into the same real routing store: {}",
        store.display()
    );
    assert_eq!(
        trusted,
        Some(project),
        "the persisted id comes from routing's daemon scope stamp, not settings.project_id"
    );
    assert_eq!(
        row.as_ref().map(|row| row.1.as_str()),
        Some(prefrontal_core::module_name!("reserved:", ""))
    );
}

#[tokio::test]
#[ignore = "requires sibling daemon checkout, real routing binary and loopback ports; run the documented single-gate command"]
async fn project_routing_binds_share_process_store_and_trusted_stamp() {
    let scratch = prefrontal_core_store::ScratchDir::new("routing-project-stamp");
    let root_a = scratch.path().join("A");
    let root_b = scratch.path().join("B");
    for root in [&root_a, &root_b] {
        std::fs::create_dir_all(root).unwrap();
        assert!(std::process::Command::new("git")
            .args(["init", "--quiet"])
            .arg(root)
            .status()
            .unwrap()
            .success());
        assert!(std::process::Command::new("git")
            .arg("-C")
            .arg(root)
            .args([
                "-c",
                "user.name=stamp-fixture",
                "-c",
                "user.email=stamp@example.invalid",
                "commit",
                "--quiet",
                "--allow-empty",
                "-m",
                "fixture root"
            ])
            .status()
            .unwrap()
            .success());
    }
    let root_a = std::fs::canonicalize(root_a).unwrap();
    let root_b = std::fs::canonicalize(root_b).unwrap();
    let routing_bin = common::routing_module_binary();
    // Routing selects only among runners it enrolled: a daemon-started Broca that
    // declares a routing/v1 runner slot and says which providers it serves.
    let broca_root = common::unique_temp_dir("routing-project-stamp-broca");
    let daemon = common::host_rig::start_reserved_core_daemon_with_projects_and_supervised_modules(
        "routing-project-stamp",
        json!({
            ROUTING: {"program": routing_bin, "args": [], "env": {}},
            "broca": common::host_rig::supervised_runner_config(&broca_root, "broca"),
        }),
        |store_path, _| {
            use prefrontal_core::manager::ManagerTaskStore;
            std::fs::create_dir_all(store_path.parent().unwrap()).unwrap();
            let store = prefrontal_core_store::open_migrated_for_tests(
                &prefrontal_core_store::dev_descriptor(
                    common::MODULE_ID,
                    store_path.to_string_lossy(),
                ),
            )
            .unwrap();
            store
                .save_module_config(
                    "substrates",
                    &json!({"workloads":{"mason":"broca"}}).to_string(),
                    1,
                )
                .unwrap();
        },
    )
    .await;
    let _routing_stderr = RoutingStderr(&daemon);
    let _projects = project_service(
        &daemon.connection_file,
        [(PROJECT_A, &root_a), (PROJECT_B, &root_b)],
    )
    .await;
    let _inputs = routing_fixtures::serve_routing_fixtures(&daemon.connection_file).await;
    let _broca = common::host_rig::spawn_named_llm_runner_provider_with_nonce(
        &daemon.connection_file,
        std::sync::Arc::new(std::sync::Mutex::new(
            common::host_rig::LlmRunnerState::default(),
        )),
        "broca",
        Some(common::host_rig::supervised_runner_nonce(&broca_root).await),
    )
    .await;
    let config_dir = daemon.rig_dir().join("config/cortexkit");
    let config_path = routing_fixtures::write_operator_routing_config(&routing_bin, &config_dir);
    let [route_a, route_b] = served_catalog_pins();
    let mut config: Value = serde_json::from_slice(&std::fs::read(&config_path).unwrap()).unwrap();
    config["consumers"][CONSUMER] =
        json!({"projects":{PROJECT_A:{"pin":route_a},PROJECT_B:{"pin":route_b}}});
    std::fs::write(&config_path, serde_json::to_vec_pretty(&config).unwrap()).unwrap();
    let mut control = common::connect_consumer(&daemon.connection_file).await;
    wait_for_routing(&mut control).await;
    common::wait_for_catalog(&mut control, common::MODULE_ID, common::SETUP_TIMEOUT).await;
    let before = routing_processes(&daemon);
    assert!(
        !before.is_empty(),
        "daemon must record routing's spawn PID: {}",
        daemon.daemon_log()
    );
    let store = daemon
        .rig_dir()
        .join("data/cortexkit")
        .join(ROUTING)
        .join("store.db");
    let core_store = common::rig_core_store(daemon.rig_dir());
    let head = "stamp-proof-head-in-A";
    common::head_runner::set_project_root(daemon.rig_dir(), &root_a);
    common::route_open(&mut control, &root_a, 6099).await;
    common::ensure_head(&core_store, "opencode", head);
    let route =
        common::head_tool_route_open(&mut control, &core_store, 6100, "opencode", head).await;
    let spoof = common::tool_call(&mut control, route, 6101, "work", "stamp-project-spoof",
        json!({"action":"run", "root":root_b, "prompt":"Do not change any files.", "iq":30, "project_id":PROJECT_A})).await;
    assert_eq!(
        spoof["isError"], true,
        "the head can't supply the routing project stamp: {spoof}"
    );
    for (index, (root, project, expected_route)) in [
        (&root_b, PROJECT_B, &route_b),
        (&root_a, PROJECT_A, &route_a),
    ]
    .into_iter()
    .enumerate()
    {
        let title = format!("Stamp proof {index}");
        // A worker runs in its launching head's project, so each project's worker
        // is launched by a head working in that project.
        common::head_runner::set_project_root(daemon.rig_dir(), root);
        let project_head = format!("stamp-proof-head-{project}");
        common::ensure_head(&core_store, "opencode", &project_head);
        let route = common::head_tool_route_open(
            &mut control,
            &core_store,
            6150 + index as u64 * 1000,
            "opencode",
            &project_head,
        )
        .await;
        let result = common::tool_call(&mut control, route, 6200 + index as u64 * 1000,
            "work", &format!("stamp-project-{index}"),
            json!({"action":"run", "root":root, "prompt":"Do not change any files.", "title":title, "iq":30, "eq":0})).await;
        let db = rusqlite::Connection::open_with_flags(
            &core_store,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        // Even when the worker cannot start, admission must have stored its routing decision.
        let (task, routing): (String, String) = db
            .query_row(
                "SELECT t.background_task_id,t.routing_json FROM manager_task t
                 JOIN work_item_executions e USING(background_task_id)
                 JOIN work_items w ON w.id=e.work_item_id WHERE w.title=?1",
                [&title],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap_or_else(|error| {
                panic!("real core did not persist worker routing: {result}; {error}")
            });
        let routing: Value = serde_json::from_str(&routing).unwrap();
        let decision = routing["decisionID"].as_str().unwrap_or_else(|| {
            panic!(
                "core did not select under its worker scope: launch={result:?} routing={routing}"
            )
        });
        let scope: (String, u64, String, Option<String>) = db.query_row(
            "SELECT w.scope_ref,w.scope_epoch,w.kind,h.agent_id FROM session_scope w LEFT JOIN session_scope h ON h.scope_ref=w.parent_ref WHERE w.task_id=?1", [&task],
            |row| Ok((row.get(0)?,u64::try_from(row.get::<_, i64>(1)?).unwrap(),row.get(2)?,row.get(3)?)),
        ).expect("real core registered this worker before selection");
        assert_eq!(scope.2, "worker");
        assert!(scope.3.as_deref().is_some_and(|agent| !agent.is_empty()));
        assert_eq!(routing["routing_scope"]["scope_ref"], scope.0);
        assert_eq!(routing["routing_scope"]["scope_epoch"], scope.1);
        assert_eq!(routing["project_id"], project);
        println!(
            "{}",
            json!({"proof":"routing_spending_worker_scope","task_id":task,"scope_ref":scope.0,
            "scope_epoch":scope.1,"kind":scope.2,"on_behalf_of_agent":scope.3,"launch_result":format!("{result:?}")})
        );
        assert_proof(root, project, decision, &store, &daemon, &before);
        assert_eq!(
            routing["routeKey"], *expected_route,
            "operator pin follows the spending worker's project"
        );
    }
    assert_eq!(routing_processes(&daemon), before);
}
