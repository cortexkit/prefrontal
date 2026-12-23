use std::path::PathBuf;
use std::sync::Arc;

use crate::scope_owner::{AcceptedApply, AcceptedSync, RunScopeChange, ScopeOwner, ScopeSyncPort};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Mutex;
use subc_client_rs::{async_trait, ScopeCallError};
use subc_protocol::scope::{
    ScopeEndOutcome, ScopeEndResult, ScopeRecord, ScopeRecordOutcome, ScopeRecordResult,
};

#[derive(Default)]
pub struct ScopeDaemon {
    pub records: Mutex<HashMap<String, ScopeRecord>>,
    pub calls: Mutex<Vec<RunScopeChange>>,
    pub refuse: std::sync::atomic::AtomicBool,
    pub pause_open: std::sync::atomic::AtomicBool,
    pub opened: tokio::sync::Notify,
    pub ended: tokio::sync::Notify,
}

fn accepted(record: &ScopeRecord) -> ScopeRecordResult {
    ScopeRecordResult {
        scope_ref: record.scope_ref.clone(),
        scope_epoch: record.scope_epoch,
        outcome: ScopeRecordOutcome::Created,
        code: None,
        message: None,
        version: Some(1),
        parent_state: record
            .parent
            .as_ref()
            .map(|_| subc_protocol::scope::ParentState::Linked),
    }
}

#[async_trait]
impl ScopeSyncPort for Arc<ScopeDaemon> {
    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<ScopeRecord>,
    ) -> Result<AcceptedSync, ScopeCallError> {
        let results = scopes.iter().map(accepted).collect();
        *self.records.lock().unwrap() = scopes
            .into_iter()
            .map(|record| (record.scope_ref.clone(), record))
            .collect();
        Ok(AcceptedSync {
            generation,
            results,
            ended: vec![],
        })
    }
    async fn scope_apply(
        &self,
        generation: u64,
        change: RunScopeChange,
    ) -> Result<AcceptedApply, ScopeCallError> {
        self.calls.lock().unwrap().push(change.clone());
        if self.refuse.load(std::sync::atomic::Ordering::SeqCst)
            && matches!(change, RunScopeChange::Open(_))
        {
            return Err(ScopeCallError::Refused {
                code: "test_refused".into(),
                message: "registration refused".into(),
                detail: None,
            });
        }
        let mut reply = AcceptedApply {
            generation,
            results: vec![],
            end_results: vec![],
            ended: vec![],
        };
        match change {
            RunScopeChange::Open(record) => {
                reply.results.push(accepted(&record));
                self.records
                    .lock()
                    .unwrap()
                    .insert(record.scope_ref.clone(), record);
                self.opened.notify_one();
                if self.pause_open.load(std::sync::atomic::Ordering::SeqCst) {
                    std::future::pending::<()>().await;
                }
            }
            RunScopeChange::End(end) => {
                self.records.lock().unwrap().remove(&end.scope_ref);
                reply.end_results.push(ScopeEndResult::new(
                    end.scope_ref,
                    end.scope_epoch,
                    ScopeEndOutcome::Ended,
                ));
                self.ended.notify_one();
            }
        }
        Ok(reply)
    }
}

pub async fn scope_owner(
    store: &Arc<AlfonsoCoreStore>,
    daemon: Arc<ScopeDaemon>,
) -> Arc<ScopeOwner<Arc<ScopeDaemon>>> {
    let owner = Arc::new(
        ScopeOwner::new(store.clone(), daemon, prefrontal_core::MODULE_ID)
            .with_scope_apply_supported(true)
            .with_flow_catalog_port(Arc::new(EmptyCatalog)),
    );
    assert!(matches!(
        owner.sync_once(crate::relay_custody::now_ms()).await,
        crate::scope_owner::SyncOutcome::Sent { .. }
    ));
    owner
}

struct EmptyCatalog;

#[async_trait]
impl crate::scope_owner::FlowCatalogPort for EmptyCatalog {
    async fn flow_catalog(&self) -> Result<Vec<serde_json::Value>, String> {
        Ok(vec![])
    }
}

const MACHINE: &str = "machine-flow-relay-test";
const WINDOW: i64 = crate::scope_owner::UNSETTLED_WORKER_SCOPE_IDLE_MS;

/// A migrated core store with helpers for creating live head scopes in tests.
pub struct Fixture {
    pub _scratch: ScratchDir,
    path: PathBuf,
    pub store: Arc<AlfonsoCoreStore>,
}

impl Fixture {
    pub fn new(label: &str) -> Self {
        let scratch = ScratchDir::new(&format!("prefrontal-flow-relay-{label}"));
        let path = scratch.path().join("core.sqlite");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor("flow-relay-test", path.to_string_lossy()))
                .unwrap(),
        );
        let fixture = Self {
            _scratch: scratch,
            path,
            store,
        };
        fixture.sql(
            "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
             VALUES (?1,'local','local')",
            &[MACHINE],
        );
        fixture
    }

    pub fn sql(&self, statement: &str, values: &[&str]) {
        rusqlite::Connection::open(&self.path)
            .unwrap()
            .execute(statement, rusqlite::params_from_iter(values.iter()))
            .unwrap();
    }

    fn address(session: &str) -> String {
        json!({"version": 1, "server": "srv", "session": session}).to_string()
    }

    pub fn add_head(&self, agent_id: &str, session: &str) {
        self.add_head_with_harness(agent_id, session, "opencode");
    }

    pub fn add_head_with_harness(&self, agent_id: &str, session: &str, harness: &str) {
        self.sql(
            "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,
               residence_harness,residence_address_json,residence_epoch,residence_state,
               created_at_ms,updated_at_ms)
             VALUES (?1,?1,'t','head',?1,?2,?3,?4,0,'live',1,1)",
            &[agent_id, MACHINE, harness, &Self::address(session)],
        );
    }

    pub fn move_head(&self, agent_id: &str, session: &str) {
        self.sql(
            "UPDATE agent SET residence_address_json=?2 WHERE agent_id=?1",
            &[agent_id, &Self::address(session)],
        );
    }

    /// Bring the scope records in line with the registry, as the scope sync
    /// loop does before every sync.
    pub fn reconcile(&self) {
        self.store.reconcile_session_scopes(5, WINDOW).unwrap();
    }

    pub fn launch_worker(&self, task_id: &str, parent_session: &str, session: &str) {
        self.store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    parent_session_id: Some(parent_session.into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
        let version = self.store.get_task(task_id).unwrap().unwrap().row_version;
        self.store
            .set_task_session(task_id, session, version, 20)
            .unwrap();
    }

    pub fn head_scope(&self, agent_id: &str) -> (String, u64) {
        let row = self
            .store
            .session_scope_for_agent(agent_id)
            .unwrap()
            .unwrap();
        (row.scope_ref, row.scope_epoch)
    }
}

/// Answer the SDK's optional `server.describe` request as an older daemon would,
/// keeping scripted fixtures on the legacy route contract without close-reason support.
pub async fn read_frame<S>(
    stream: &mut S,
) -> Result<Option<subc_protocol::Frame>, subc_transport::FrameIoError>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    loop {
        let Some(frame) = subc_transport::read_frame(stream).await? else {
            return Ok(None);
        };
        let Some(refusal) = advisory_probe_refusal(&frame) else {
            return Ok(Some(frame));
        };
        subc_transport::write_frame(stream, &refusal).await?;
    }
}

pub fn advisory_probe_refusal(frame: &subc_protocol::Frame) -> Option<subc_protocol::Frame> {
    let probe = frame.header.channel == 0
        && frame.header.ty == subc_protocol::FrameType::Request
        && serde_json::from_slice::<Value>(&frame.body)
            .ok()
            .is_some_and(|body| body["op"] == "server.describe");
    probe.then(|| subc_protocol::Frame::build_with_version(frame.header.ver,
        subc_protocol::FrameType::Error, frame.header.flags, 0, 0, frame.header.corr,
        br#"{"code":"unknown_op","message":"server.describe is not implemented by this fixture"}"#.to_vec()).unwrap())
}
