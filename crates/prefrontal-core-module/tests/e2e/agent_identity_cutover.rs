//! Rehearsals of a new store's first identity import, zero import and
//! adoption. The upstream is deliberately in-process;
//! these are not evidence of external deployment or live verifier readiness.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use prefrontal_core::rooms::types::RoomIdentity;
use prefrontal_core_module::agent_identity_consumer::{IdentityBinding, IdentityPull, PullError};
use prefrontal_core_module::agent_identity_relay::{
    remove_adopted_zero_import_file, IdentityRelay, RelayFailure,
};
use prefrontal_core_module::agent_registry_ops as ops;
use prefrontal_core_module::manager_runtime::{
    finish_agent_identity_zero_import, run_agent_identity_zero_import, ManagerRuntime,
};
use prefrontal_core_store::agent_identity_replica::{CutoverState, IdentitySnapshot};
use prefrontal_core_store::agent_registry::AgentRole;
use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};
use prefrontal_test_support::ScratchDir;
use rusqlite::Connection;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

const INC: &str = "0123456789abcdef";
struct Rig {
    dir: ScratchDir,
    descriptor: cortexkit_store_types::StorageDescriptor,
}
impl Rig {
    fn new() -> Self {
        let dir = ScratchDir::new("identity-cut-rehearsal");
        let descriptor = dev_descriptor(
            "identity-cut-rehearsal",
            dir.path().join("core.sqlite").to_string_lossy(),
        );
        Self { dir, descriptor }
    }
    fn cut(&self) -> AlfonsoCoreStore {
        prefrontal_core_store::open_cut_migrated_for_tests(&self.descriptor).unwrap()
    }
    fn operator(&self, s: &AlfonsoCoreStore) {
        s.seed_board_agent_for_tests(
            "agent_000000ff",
            &RoomIdentity::new("opencode", "operator"),
            AgentRole::Head,
        )
        .unwrap();
    }
    fn manager(&self, s: Arc<AlfonsoCoreStore>) -> Arc<ManagerRuntime> {
        Arc::new(ManagerRuntime::new_for_tests(
            s,
            self.dir.path().join("connection.json"),
            self.dir.path().join("core.sqlite"),
            self.dir.path().into(),
        ))
    }
}
#[derive(Default)]
struct Script {
    calls: Mutex<Vec<(String, Value)>>,
    replies: Mutex<VecDeque<Result<Value, RelayFailure>>>,
}
impl Script {
    fn new(replies: Vec<Result<Value, RelayFailure>>) -> Self {
        Self {
            calls: Mutex::new(vec![]),
            replies: Mutex::new(replies.into()),
        }
    }
    fn count(&self) -> usize {
        self.calls.lock().unwrap().len()
    }
}
#[async_trait::async_trait]
impl IdentityRelay for Script {
    async fn call(&self, op: &str, body: Value) -> Result<Value, RelayFailure> {
        self.calls.lock().unwrap().push((op.into(), body));
        self.replies
            .lock()
            .unwrap()
            .pop_front()
            .expect("unexpected upstream call")
    }
}
impl IdentityBinding for Script {
    fn call(
        &self,
        method: &'static str,
        params: Value,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, PullError>> + Send + '_>>
    {
        Box::pin(async move {
            IdentityRelay::call(self, method, params)
                .await
                .map_err(|e| match e {
                    RelayFailure::Refused(b) | RelayFailure::VerifiedEntorhinalRefusal(b) => {
                        PullError::Refused(b)
                    }
                    other => PullError::Transport(format!("{other:?}")),
                })
        })
    }
}
fn imported(n: i64, inc: &str) -> Value {
    json!({"agents_imported":n,"claims_imported":n,"incarnation":inc,"generation":7})
}
fn snapshot(id: &str, generation: i64, incarnation: &str) -> IdentitySnapshot {
    // Independent source fixture fields, not the replica's serializer.
    serde_json::from_value(json!({"incarnation":incarnation,"generation":generation,"agents":[{
        "agent_id":id,"name":"Ada","name_version":1,"name_normalization_version":1,"tag":"carried tag","labels":["kept"],"role":"assistant","project_id":null,"workspace_id":null,"avatar":null,"github_identity":null,"status":"live","merged_into":null,"supervisor_agent_id":null,"request_key":null,"created_at_ms":10,"updated_at_ms":11,"terminal_at_ms":null,"agent_generation":2
    }],"claims":[{"claim_id":1,"agent_id":id,"namespace_kind":"assistant","namespace_key":"global","normalized_name":"ada","name_normalization_version":1,"display_name":"Ada","claimed_at_ms":10,"released_at_ms":null}]})).unwrap()
}
fn publish(s: &AlfonsoCoreStore, snap: &IdentitySnapshot) {
    let epoch = s.begin_agent_identity_sync("rehearsal").unwrap();
    s.replace_agent_identity_snapshot(snap, epoch, 20).unwrap();
}
#[tokio::test]
async fn zero_import_key_file_and_recorded_result_survive_crash_windows() {
    let r = Rig::new();
    let cut = r.cut();
    // File creation without key commit is recovered by verification, not overwrite.
    let path = r.dir.path().join("agent-registry-zero-import.sqlite");
    let c = Connection::open(&path).unwrap();
    c.execute_batch("PRAGMA user_version=1").unwrap();
    drop(c);
    let before = std::fs::read(&path).unwrap();
    assert!(!before.is_empty());
    let intent = cut.prepare_agent_identity_zero_import(2).unwrap().unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), before);
    let key = intent.request_key;
    drop(cut);
    let cut = r.cut();
    assert_eq!(
        cut.prepare_agent_identity_zero_import(3)
            .unwrap()
            .unwrap()
            .request_key,
        key
    );
    let link = Script::new(vec![
        Err(RelayFailure::OutcomeUnknown(
            "reply lost after commit".into(),
        )),
        Ok(imported(0, "fedcba9876543210")),
    ]);
    assert_eq!(
        run_agent_identity_zero_import(&cut, &link)
            .await
            .unwrap_err()
            .code,
        "relay_outcome_unknown"
    );
    drop(cut);
    let cut = r.cut();
    run_agent_identity_zero_import(&cut, &link).await.unwrap();
    let calls = link.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].1, calls[1].1);
    assert_eq!(calls[0].1["request_key"], key);
    assert!(calls[0].1["snapshot_path"]
        .as_str()
        .unwrap()
        .ends_with("agent-registry-zero-import.sqlite"));
    drop(calls);
    assert_eq!(
        cut.agent_identity_import_enrollment().unwrap().unwrap()["outcome"]["agents_imported"],
        0
    );
    publish(
        &cut,
        &IdentitySnapshot {
            incarnation: "fedcba9876543210".into(),
            generation: 7,
            agents: vec![],
            claims: vec![],
        },
    );
    assert_eq!(
        cut.agent_identity_cutover_state().unwrap(),
        Some(CutoverState::ReplicaReady)
    );
    drop(cut);
    let cut = r.cut();
    cut.activate_agent_identity_replica(30).unwrap();
    drop(cut);
    let cut = r.cut();
    run_agent_identity_zero_import(&cut, &link).await.unwrap();
    assert_eq!(link.count(), 2);
    assert_eq!(
        cut.agent_identity_cutover_state().unwrap(),
        Some(CutoverState::Active)
    );
}

#[test]
fn fresh_store_auto_adopts_verified_entorhinal_once_and_bootstraps_feed() {
    const CHILD: &str = "PREFRONTAL_AUTO_ADOPT_LOG_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(prefrontal_test_support::current_test_exe().unwrap())
            .args(["--exact", "agent_identity_cutover::fresh_store_auto_adopts_verified_entorhinal_once_and_bootstraps_feed", "--nocapture"])
            .env(CHILD, "1")
            .output().unwrap();
        let stderr = String::from_utf8_lossy(&output.stderr);
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{stdout}\n{stderr}");
        assert!(
            stdout.contains("1 passed"),
            "child must run the rehearsal: {stdout}"
        );
        assert_eq!(
            stderr
                .matches("never_served_auto_adopt incarnation=0123456789abcdef generation=7 responder_verification=deployment_requirement(entorhinal.reserved=true)")
                .count(),
            1,
            "{stderr}"
        );
        return;
    }
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let r = Rig::new();
        let s = Arc::new(r.cut());
        let snap = snapshot("agent_00000001", 7, INC);
        let mut changed = serde_json::to_value(&snap.agents[0]).unwrap();
        changed["tag"] = json!("from changes");
        changed["agent_generation"] = json!(8);
        let link = Script::new(vec![
            Err(RelayFailure::VerifiedEntorhinalRefusal(ErrorBody::new("import_already_done", "identity log is cut"))),
            Ok(json!(snap)),
            Ok(json!(snap)),
            Ok(json!({"incarnation":INC,"generation":8,"cursor":8,"entries":[{"seq":8,"op":"agent.update_tag","agent_id":"agent_00000001","agent_generation":8,"row":changed,"claims":[],"old_display_name":null,"new_display_name":null,"status":null,"merged_into":null}]})),
        ]);
        run_agent_identity_zero_import(&s, &link).await.unwrap();
        assert_eq!(s.agent_identity_cutover_state().unwrap(), Some(CutoverState::ReplicaReady));
        let adopted = s.agent_identity_adoption().unwrap().unwrap();
        assert_eq!((adopted.incarnation.as_str(), adopted.generation), (INC, 7));
        assert!(s.agent_identity_import_enrollment().unwrap().is_none());
        remove_adopted_zero_import_file(&s).await;
        assert!(!r.dir.path().join("agent-registry-zero-import.sqlite").exists());

        let manager = r.manager(s.clone());
        let activate = manager.clone();
        let pull = IdentityPull::new(s.clone(), Arc::new(tokio::sync::Notify::new()), Arc::new(move || activate.activate_agent_identity_replica()));
        manager.activate_agent_identity_replica().unwrap();
        let epoch = s.begin_agent_identity_sync("process_start").unwrap();
        pull.snapshot(&link, epoch).await.unwrap();
        assert!(pull.page(&link, epoch).await.unwrap());
        let resolved = manager.dispatch_agent_registry("agent.resolve", json!({"agent_id":"agent_00000001"})).await.unwrap();
        assert_eq!(resolved["agent"]["agent_id"], "agent_00000001");
        assert_eq!(resolved["agent"]["tag"], "from changes");
        assert_eq!(s.agent_identity_adoption().unwrap().unwrap().generation, 7);
        assert_eq!(s.agent_identity_applied_pair().unwrap().unwrap().generation, 8);
        let calls = link.calls.lock().unwrap();
        assert_eq!(calls.iter().map(|c| c.0.as_str()).collect::<Vec<_>>(), ["agent.import", "agent.snapshot", "agent.snapshot", "agent.changes"]);
        assert_eq!(calls[3].1, json!({"incarnation":INC,"cursor":7,"limit":500,"wait":true}));
        drop(calls);
        drop(pull);
        drop(manager);
        drop(s);
        let reopened = r.cut();
        run_agent_identity_zero_import(&reopened, &link).await.unwrap();
        assert_eq!(link.count(), 4, "restart must not import or adopt again");
        assert_eq!(reopened.agent_identity_adoption().unwrap().unwrap().incarnation, INC);
        assert_eq!(reopened.agent_identity_cutover_state().unwrap(), Some(CutoverState::Active));
    });
}

#[tokio::test]
async fn auto_adopt_keeps_unverified_refusals_and_other_failures_closed() {
    for failure in [
        RelayFailure::Refused(ErrorBody::new(
            "import_already_done",
            "unverified responder",
        )),
        RelayFailure::VerifiedEntorhinalRefusal(ErrorBody::new("store_unavailable", "offline")),
        RelayFailure::VerifiedEntorhinalRefusal(ErrorBody::new(
            "direct_identity_write_not_admitted",
            "not admitted",
        )),
        RelayFailure::NotSent("unavailable route".into()),
        RelayFailure::OutcomeUnknown("timeout".into()),
    ] {
        let r = Rig::new();
        let s = prefrontal_core_store::open_cut_migrated_for_tests(&r.descriptor).unwrap();
        let link = Script::new(vec![Err(failure)]);
        run_agent_identity_zero_import(&s, &link).await.unwrap_err();
        assert_eq!(link.count(), 1);
        assert_eq!(
            s.agent_identity_cutover_state().unwrap(),
            Some(CutoverState::AwaitingImport)
        );
        assert!(s.agent_identity_adoption().unwrap().is_none());
        assert!(s.agent_identity_applied_pair().unwrap().is_none());
        assert!(s.read_agent_identity_model().unwrap().agents.is_empty());
        assert!(s.agent_identity_import_enrollment().unwrap().is_some());
        assert!(r
            .dir
            .path()
            .join("agent-registry-zero-import.sqlite")
            .exists());
    }
}

#[tokio::test]
async fn auto_adopt_snapshot_failure_survives_restart_without_consuming_adoption() {
    let r = Rig::new();
    let s = r.cut();
    let link = Script::new(vec![
        Err(RelayFailure::VerifiedEntorhinalRefusal(ErrorBody::new(
            "import_already_done",
            "cut",
        ))),
        Err(RelayFailure::OutcomeUnknown("snapshot timed out".into())),
        Err(RelayFailure::VerifiedEntorhinalRefusal(ErrorBody::new(
            "import_already_done",
            "cut",
        ))),
        Ok(json!({"incarnation":INC,"generation":0,"agents":[],"claims":[]})),
    ]);
    assert_eq!(
        run_agent_identity_zero_import(&s, &link)
            .await
            .unwrap_err()
            .code,
        "relay_outcome_unknown"
    );
    assert!(s.agent_identity_adoption().unwrap().is_none());
    assert!(s.agent_identity_applied_pair().unwrap().is_none());
    assert_eq!(
        s.agent_identity_cutover_state().unwrap(),
        Some(CutoverState::AwaitingImport)
    );
    let key = s.agent_identity_import_enrollment().unwrap().unwrap()["request_key"].clone();
    drop(s);
    let s = r.cut();
    run_agent_identity_zero_import(&s, &link).await.unwrap();
    assert_eq!(link.calls.lock().unwrap()[2].1["request_key"], key);
    assert_eq!(s.agent_identity_adoption().unwrap().unwrap().generation, 0);
    assert!(s.agent_identity_import_enrollment().unwrap().is_none());
    remove_adopted_zero_import_file(&s).await;
    assert!(!r
        .dir
        .path()
        .join("agent-registry-zero-import.sqlite")
        .exists());
}

/// A program can hold the used import file for as long as it likes. The identities
/// have arrived by then, so only the file's own removal waits for it.
#[tokio::test(start_paused = true)]
async fn an_import_file_that_cant_be_removed_doesnt_hold_up_the_identities() {
    let r = Rig::new();
    let s = Arc::new(r.cut());
    let link = Script::new(vec![
        Err(RelayFailure::VerifiedEntorhinalRefusal(ErrorBody::new(
            "import_already_done",
            "cut",
        ))),
        Ok(json!(snapshot("agent_00000001", 7, INC))),
    ]);
    run_agent_identity_zero_import(&s, &link).await.unwrap();
    // A folder in its place can't be removed as a file on any system.
    let path = r.dir.path().join("agent-registry-zero-import.sqlite");
    std::fs::remove_file(&path).unwrap();
    std::fs::create_dir(&path).unwrap();
    assert!(s.cleanup_adopted_agent_identity_zero_import().is_err());

    // The next start goes on to the identities.
    tokio::time::timeout(
        std::time::Duration::from_secs(60),
        finish_agent_identity_zero_import(&s, &link),
    )
    .await
    .expect("the import is done");
    let manager = r.manager(s.clone());
    manager.activate_agent_identity_replica().unwrap();
    assert_eq!(
        s.agent_identity_cutover_state().unwrap(),
        Some(CutoverState::Active)
    );

    let mut removal = Box::pin(remove_adopted_zero_import_file(&s));
    tokio::time::timeout(std::time::Duration::from_secs(60), &mut removal)
        .await
        .expect_err("the file is still held");
    std::fs::remove_dir(&path).unwrap();
    std::fs::write(&path, b"used").unwrap();
    removal.await;
    assert!(!path.exists());
}

/// Entorhinal answers before its own store is open. The import has to go on in
/// the same process, under the same key.
#[tokio::test(start_paused = true)]
async fn a_new_computer_imports_once_entorhinal_has_opened_its_store() {
    let r = Rig::new();
    let s = r.cut();
    let refused = |code: &str| {
        Err(RelayFailure::VerifiedEntorhinalRefusal(ErrorBody::new(
            code, "not yet",
        )))
    };
    let link = Script::new(vec![
        refused("storage_unavailable"),
        refused("store_unavailable"),
        refused("identity_log_enabling"),
        refused("identity_log_contended"),
        refused("hub_not_ready"),
        Err(RelayFailure::NotSent("no route".into())),
        Ok(imported(0, INC)),
    ]);
    finish_agent_identity_zero_import(&s, &link).await;
    assert_eq!(
        s.agent_identity_cutover_state().unwrap(),
        Some(CutoverState::ImportCommitted)
    );
    let calls = link.calls.lock().unwrap();
    assert_eq!(calls.len(), 7);
    assert!(calls.iter().all(|call| call.1 == calls[0].1));
}

#[tokio::test(start_paused = true)]
async fn a_permanent_import_refusal_ends_the_attempts_and_is_a_finding() {
    let findings = |store: &Arc<AlfonsoCoreStore>| {
        let reply = prefrontal_core_module::diagnostics_findings::reply(
            prefrontal_core_module::diagnostics_findings::Inputs {
                store,
                activity:
                    &prefrontal_core_module::session_activity::SessionActivityTracker::default(),
                report: &subc_client_rs::HealthReport::ok(),
                now: 1_000,
                unshipped_settled_work: &[],
            },
            json!({}),
        )
        .unwrap();
        reply["findings"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|finding| finding["check"] == "agents_not_imported")
            .cloned()
            .collect::<Vec<_>>()
    };
    let r = Rig::new();
    let s = Arc::new(r.cut());
    assert!(findings(&s).is_empty());
    let refusal = |code: &str, message: &str| {
        Err(RelayFailure::VerifiedEntorhinalRefusal(ErrorBody::new(
            code, message,
        )))
    };
    let link = Script::new(vec![refusal("store_unavailable", "opening")]);
    run_agent_identity_zero_import(&s, &link).await.unwrap_err();
    assert!(findings(&s).is_empty(), "this refusal passes by itself");

    let link = Script::new(vec![refusal(
        "import_invariant_failed",
        "two claims on one name",
    )]);
    finish_agent_identity_zero_import(&s, &link).await;
    assert_eq!(link.count(), 1);
    let found = findings(&s);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0]["severity"], "error");
    assert!(found[0]["summary"]
        .as_str()
        .unwrap()
        .contains("(import_invariant_failed)"));
    assert_eq!(found[0]["samples"][0]["detail"], "two claims on one name");
}

/// An earlier version could stop between creating the import file and filling it.
#[test]
fn an_empty_import_file_is_filled_instead_of_refused() {
    let r = Rig::new();
    let cut = r.cut();
    let path = r.dir.path().join("agent-registry-zero-import.sqlite");
    std::fs::File::create(&path).unwrap();
    std::fs::write(path.with_extension("sqlite.new"), b"half written").unwrap();
    assert!(cut.prepare_agent_identity_zero_import(2).unwrap().is_some());
    assert!(std::fs::read(&path)
        .unwrap()
        .starts_with(b"SQLite format 3"));
    assert!(!path.with_extension("sqlite.new").exists());
}

#[test]
fn zero_import_never_overwrites_a_file_with_tables() {
    let r = Rig::new();
    let cut = r.cut();
    let path = r.dir.path().join("agent-registry-zero-import.sqlite");
    let c = Connection::open(&path).unwrap();
    c.execute_batch("CREATE TABLE unrelated(id INTEGER)")
        .unwrap();
    drop(c);
    let before = std::fs::read(&path).unwrap();
    assert!(cut
        .prepare_agent_identity_zero_import(2)
        .unwrap_err()
        .message()
        .contains("never overwritten"));
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert!(cut.agent_identity_import_enrollment().unwrap().is_none());
}

#[test]
fn fault_seams_binary_refuses_non_scratch_startup() {
    let binary = super::common::core_module_binary();
    let output = std::process::Command::new(binary)
        .args(["--subc", "not-a-test-scratch-connection.json"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("fault_seams_binary"));
}

#[test]
fn fault_seams_binary_accepts_fenced_scratch_with_nested_tmpdir() {
    let r = Rig::new();
    let nested = r.dir.path().join("tmp");
    std::fs::create_dir(&nested).unwrap();
    let connection = r.dir.path().join("connection.json");
    std::fs::write(&connection, "{}").unwrap();
    let output = std::process::Command::new(super::common::core_module_binary())
        .arg("--subc")
        .arg(&connection)
        .env("TMPDIR", &nested)
        .output()
        .unwrap();
    assert!(
        !output.status.success(),
        "the deliberately invalid connection file must refuse"
    );
    let diagnostic = String::from_utf8_lossy(&output.stderr);
    assert!(
        !diagnostic.contains("fault_seams_binary"),
        "a fenced daemon fixture must reach connection decoding: {diagnostic}"
    );
    assert!(!diagnostic.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn awaiting_import_is_named_but_import_remains_reachable() {
    let r = Rig::new();
    let cut = Arc::new(r.cut());
    r.operator(&cut);
    let manager = r.manager(cut.clone());
    for (method, params) in [
        (ops::OP_RESOLVE, json!({"agent_id":"agent_00000001"})),
        (ops::OP_PEER_ROSTER, json!({"workspace_id":"ws"})),
    ] {
        let e = manager
            .dispatch_agent_registry(method, params)
            .await
            .unwrap_err();
        assert_eq!(e.code, "registry_not_activated");
        assert!(
            e.message.contains("awaiting_import"),
            "{method}: {}",
            e.message
        );
    }
    let fleet = manager.fleet_view().read(json!({})).await.unwrap_err();
    assert_eq!(fleet.code, "registry_not_activated");
    assert!(
        fleet.message.contains("awaiting_import"),
        "{}",
        fleet.message
    );
    let already = Script::new(vec![Err(RelayFailure::Refused(ErrorBody::new(
        "import_already_done",
        "upstream already cut",
    )))]);
    assert_eq!(
        run_agent_identity_zero_import(&cut, &already)
            .await
            .unwrap_err()
            .upstream_code
            .as_deref(),
        Some("import_already_done")
    );
}
