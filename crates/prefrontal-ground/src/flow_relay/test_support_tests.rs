use std::path::PathBuf;
use std::sync::Arc;

use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use serde_json::{json, Value};

const MACHINE: &str = "machine-flow-relay-test";
const WINDOW: i64 = crate::worktree::DEFAULT_REVIEW_GRACE_MS;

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
