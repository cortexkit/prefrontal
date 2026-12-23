//! A moved head's activation runs while its residence is still `migrating`:
//! the residence turns `live` only once activation finishes, so until then no
//! live residence names the head's session. Every runner call activation makes
//! must therefore be checked against the session scope the move installed,
//! not against the live residence. These tests drive `agent_data.activate`
//! through the real `ManagerRuntime` receiver and a loopback daemon whose only
//! module is the head's runner.

use super::*;
use crate::manager_runtime::ManagerRuntime;
use prefrontal_base::flow_relay::FlowScopeDirectory;
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;
use subc_protocol::{Flags, Frame, FrameType, Priority};
use subc_transport::{authenticate_server, read_frame, write_frame};
use tokio::{net::TcpStream, task::JoinHandle};

const RUNNER: &str = "thalamus-harness";
const KEY: [u8; 32] = [0x6d; 32];
const DAEMON_ID: [u8; 16] = [0x4e; 16];
const LIMIT: Duration = Duration::from_secs(20);

type Calls = Arc<Mutex<Vec<(String, String, Value)>>>;

/// A loopback daemon that routes every module route to one fake runner, which
/// answers `role.describe` with `describe`. It records each call made on a
/// module route as (module, method, params).
struct RunnerDaemon {
    connection_file: PathBuf,
    calls: Calls,
    accept: JoinHandle<()>,
}

impl RunnerDaemon {
    async fn start(dir: &Path, describe: Value) -> Self {
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .unwrap();
        let connection_file = dir.join("runner-daemon-connection.json");
        prefrontal_base::private_state::write_private_file(
            &connection_file,
            &json!({
                "schema": 1,
                "endpoints": [{"host": "127.0.0.1", "port": listener.local_addr().unwrap().port()}],
                "key": KEY.to_vec(),
                "daemon_id": DAEMON_ID.to_vec(),
                "pid": std::process::id(),
                "daemon_ver": "0.50.32",
            })
            .to_string()
            .into_bytes(),
        )
        .unwrap();
        let calls = Calls::default();
        let served = Arc::clone(&calls);
        let describe = Arc::new(describe);
        let accept = tokio::spawn(async move {
            while let Ok((peer, _)) = listener.accept().await {
                tokio::spawn(serve(peer, Arc::clone(&served), Arc::clone(&describe)));
            }
        });
        Self {
            connection_file,
            calls,
            accept,
        }
    }

    /// The methods called on the runner's routes, in order.
    fn runner_methods(&self) -> Vec<String> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, _, _)| module == RUNNER)
            .map(|(_, method, _)| method.clone())
            .collect()
    }

    fn runner_params(&self, method: &str) -> Vec<Value> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(module, called, _)| module == RUNNER && called == method)
            .map(|(_, _, params)| params.clone())
            .collect()
    }
}

impl Drop for RunnerDaemon {
    fn drop(&mut self) {
        self.accept.abort();
    }
}

async fn serve(mut peer: TcpStream, calls: Calls, describe: Arc<Value>) {
    if authenticate_server(&mut peer, &KEY, &DAEMON_ID, "test", Duration::from_secs(5))
        .await
        .is_err()
    {
        return;
    }
    let mut routes = BTreeMap::<u16, String>::new();
    let mut next_channel = 1u16;
    while let Ok(Some(frame)) = read_frame(&mut peer).await {
        let header = frame.header;
        let (ty, body) = match header.ty {
            FrameType::Ping => (FrameType::Pong, Vec::new()),
            FrameType::Request => {
                let request: Value = serde_json::from_slice(&frame.body).unwrap_or(Value::Null);
                let reply = if header.channel == 0 {
                    control(&request, &mut routes, &mut next_channel)
                } else {
                    let module = routes.get(&header.channel).cloned().unwrap_or_default();
                    answer(&module, &request, &calls, &describe)
                };
                match reply {
                    Ok(body) => (FrameType::Response, serde_json::to_vec(&body).unwrap()),
                    Err(body) => (FrameType::Error, serde_json::to_vec(&body).unwrap()),
                }
            }
            _ => continue,
        };
        let reply = Frame::build_with_version(
            header.ver,
            ty,
            Flags::new(false, Priority::Interactive, false),
            header.channel,
            header.epoch,
            header.corr,
            body,
        )
        .unwrap();
        if write_frame(&mut peer, &reply).await.is_err() {
            break;
        }
    }
}

/// The daemon's own ops on channel 0: route opening and closing, and an empty
/// module catalog. Anything else is refused at once so no caller waits on it.
fn control(
    request: &Value,
    routes: &mut BTreeMap<u16, String>,
    next_channel: &mut u16,
) -> Result<Value, Value> {
    match request["op"].as_str() {
        Some("route.open") => {
            let channel = *next_channel;
            *next_channel += 1;
            let module = request["target"]["module_id"].as_str().unwrap_or_default();
            routes.insert(channel, module.to_owned());
            Ok(json!({"op": "route.open", "route_channel": channel, "route_epoch": 1}))
        }
        Some("route.close") => Ok(json!({"op": "route.close"})),
        Some("catalog.list") => Ok(json!({
            "op": "catalog.list", "generation": 1, "subc_ops": ["catalog.list"], "modules": [],
        })),
        _ => Err(json!({"code": "unknown_op", "message": "not served by this test daemon"})),
    }
}

/// The runner answers its description and applies whatever plan a host start
/// or an adoption names; every other module and method is refused at once.
fn answer(module: &str, request: &Value, calls: &Calls, describe: &Value) -> Result<Value, Value> {
    let method = request["method"].as_str().unwrap_or("unknown");
    let params = &request["params"];
    calls
        .lock()
        .unwrap()
        .push((module.to_owned(), method.to_owned(), params.clone()));
    match (module, method) {
        (RUNNER, "role.describe") => Ok(json!({"result": describe})),
        // Both requests carry the plan identity in their send id
        // (`host-start:<identity>` and `adopt:<identity>`).
        (RUNNER, "harness.host_start" | "session.adopt") => {
            let identity = params["send_id"]
                .as_str()
                .and_then(|id| id.split_once(':'))
                .map(|(_, identity)| identity)
                .unwrap_or_default();
            Ok(json!({"result": {"applied_plan_digest": identity}}))
        }
        _ => Err(json!({
            "code": "unknown_op",
            "message": format!("{module} does not serve {method} in this test"),
        })),
    }
}

/// Accepts every scope core publishes, so the head's installed scope is held.
struct AcceptScopes;

#[async_trait::async_trait]
impl crate::scope_owner::ScopeSyncPort for AcceptScopes {
    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<subc_protocol::scope::ScopeRecord>,
    ) -> Result<crate::scope_owner::AcceptedSync, subc_client_rs::ScopeCallError> {
        Ok(crate::scope_owner::AcceptedSync {
            generation,
            results: scopes
                .into_iter()
                .map(|scope| subc_protocol::scope::ScopeRecordResult {
                    scope_ref: scope.scope_ref,
                    scope_epoch: scope.scope_epoch,
                    outcome: subc_protocol::scope::ScopeRecordOutcome::Created,
                    code: None,
                    message: None,
                    version: Some(1),
                    parent_state: None,
                })
                .collect(),
            ended: vec![],
        })
    }
}

/// The real scope owner's sync loop over the destination store, unregistered
/// and stopped on drop.
struct SyncedScopes(Arc<dyn crate::scope_owner::RunScopeOwner>, JoinHandle<()>);

impl Drop for SyncedScopes {
    fn drop(&mut self) {
        self.1.abort();
        crate::scope_owner::clear_current_scope_owner(&self.0);
    }
}

fn sync_scopes(store: Arc<prefrontal_core_store::AlfonsoCoreStore>) -> SyncedScopes {
    let owner = Arc::new(crate::scope_owner::ScopeOwner::new(
        store,
        AcceptScopes,
        prefrontal_core::MODULE_ID,
    ));
    let registered: Arc<dyn crate::scope_owner::RunScopeOwner> = owner.clone();
    crate::scope_owner::set_current_scope_owner(registered.clone());
    let task = crate::scope_owner::spawn_sync_loop(owner, std::future::pending());
    SyncedScopes(registered, task)
}

/// Move a runner-hosted head to `b` and run one activation with the stand-in
/// receiver that installs the head, pins its composed plan (`plan-1`) and then
/// loses the runner's adoption reply. The head is left as a retried activation
/// finds it: installed, its session scope recorded, its residence `migrating`.
async fn installed_but_not_adopted() -> (Rig, Door) {
    let (a, b) = two_stores();
    a.sql("UPDATE runner_head_binding SET runner_module='thalamus-harness',
            model_json='{\"provider\":\"anthropic\",\"model\":\"claude\"}' WHERE agent_id='head';
        UPDATE agent_residence SET residence_address_json=json_set(residence_address_json,'$.route','runner','$.project_id','project-head') WHERE agent_id='head';");
    let (_, door) = export(&a, CUT).await;
    let receiver = Receiver::new(&b);
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    receiver.lose_adopt.store(true, SeqCst);
    assert_eq!(
        receive(&b, &door, &receiver, "agent_data.activate", CUT)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Busy
    );
    assert_eq!(*receiver.sent.lock().unwrap(), ["plan-1"]);
    let binding = b.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(binding.runner_module, RUNNER);
    assert_eq!(binding.plan_identity, "plan-1");
    assert!(binding.adopted_at_ms.is_none());
    assert_eq!(residence_state(&b), "migrating");
    (b, door)
}

/// A runner description that admits plans and adoption and lists the
/// `harness.host_start` extension, so activation starts the host, then adopts.
fn runner_describe() -> Value {
    json!({
        "implementation_version": "migrating-residence-fixture",
        "capabilities": ["plans", "adopt", "session_retention"],
        "majors": [{"version": "llm-runner/v1", "ops": ["session.baseline"]}],
        "extensions": ["harness.host_start"],
    })
}

fn residence_state(rig: &Rig) -> String {
    rig.conn()
        .query_row(
            "SELECT residence_state FROM agent_residence WHERE agent_id='head'",
            [],
            |row| row.get(0),
        )
        .unwrap()
}

fn destination_runtime(rig: &Rig, daemon: &RunnerDaemon) -> ManagerRuntime {
    ManagerRuntime::new_for_tests(
        rig.store.clone(),
        daemon.connection_file.clone(),
        rig.dir.join("store.db"),
        rig.dir.to_path_buf(),
    )
}

async fn activate(rig: &Rig, door: &Door, runtime: &ManagerRuntime) -> Result<Value, ErrorBody> {
    let files = rig.dir.join("files");
    let principal = Principal::Reserved {
        module_id: "entorhinal".into(),
    };
    let params = request(CUT);
    let activation = handle(
        rig.store.clone(),
        door,
        Some(runtime),
        &files,
        Some(&principal),
        "agent_data.activate",
        &params,
        60,
    );
    tokio::time::timeout(LIMIT, activation)
        .await
        .expect("activation did not finish")
}

/// Retry the activation of a head left installed but not adopted, through the
/// real receiver and a runner that describes itself as `describe`, and check
/// it finishes. Returns the runner methods called, in order.
async fn activate_while_migrating(describe: Value) -> Vec<String> {
    let (b, door) = installed_but_not_adopted().await;
    let scope = b.store.session_scope_for_agent(AGENT).unwrap().unwrap();
    assert!(scope.removed_at.is_none());
    assert_eq!(scope.bound_session.as_deref(), Some("pi:session"));
    // No live residence names the session yet: a runner route checked against
    // the live residence is refused before anything is sent.
    assert!(b.store.resolve_head_scope("session").is_err());

    let daemon = RunnerDaemon::start(&b.dir, describe).await;
    let _scopes = sync_scopes(b.store.clone());
    let runtime = destination_runtime(&b, &daemon);
    assert_eq!(activate(&b, &door, &runtime).await.unwrap(), json!({}));

    assert_eq!(
        daemon.runner_params("session.adopt")[0]["send_id"],
        "adopt:plan-1"
    );
    let adopted = b.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert!(adopted.adopted_at_ms.is_some());
    assert_eq!(residence_state(&b), "live");
    assert!(!b.store.agent_move_reserved(AGENT).unwrap());
    daemon.runner_methods()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn moved_head_activation_reaches_its_runner_while_migrating_and_starts_then_adopts() {
    assert_eq!(
        activate_while_migrating(runner_describe()).await,
        ["role.describe", "harness.host_start", "session.adopt"]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn moved_head_activation_without_its_installed_scope_sends_the_runner_nothing() {
    let (b, door) = installed_but_not_adopted().await;
    b.sql("UPDATE session_scope SET removed_at=55 WHERE agent_id='head'");

    let daemon = RunnerDaemon::start(&b.dir, runner_describe()).await;
    let _scopes = sync_scopes(b.store.clone());
    let runtime = destination_runtime(&b, &daemon);
    let refusal = activate(&b, &door, &runtime).await.unwrap_err();
    assert_eq!(refusal.code, RefusalCode::Busy);
    assert!(
        refusal
            .message
            .contains("the moved session scope has not been installed"),
        "{refusal:?}"
    );
    assert!(daemon.runner_methods().is_empty());
    assert!(b
        .store
        .runner_head_binding(AGENT)
        .unwrap()
        .unwrap()
        .adopted_at_ms
        .is_none());
    assert_eq!(residence_state(&b), "migrating");
}
