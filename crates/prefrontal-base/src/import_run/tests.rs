use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};

use prefrontal_core_store::{
    agent_identity_replica::{IdentityAgent, IdentityClaim, IdentitySnapshot},
    agent_registry::AgentRole,
    dev_descriptor,
    import_run::{
        ImportAdvance, ImportChange, ImportChat, ImportFailure, ImportRole, ImportRowState,
        ImportRun, ImportRunState, ImportStep, NewImportRun,
    },
    open_migrated_for_tests, AlfonsoCoreStore,
};
use prefrontal_test_support::ScratchDir;
use serde_json::json;
use subc_protocol::ErrorBody;
use tokio::{
    sync::{Notify, Semaphore},
    time::Instant,
};

use super::*;
use crate::agent_identity_relay::{IdentityRelay, RelayFailure};

mod converting;
mod knowledge;
mod persona_install;
mod prepare;

const RUN: &str = "fixture";
const INCARNATION: &str = "0123456789abcdef";

struct FixedSources {
    start: Instant,
    next_byte: AtomicU8,
}

impl FixedSources {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            next_byte: AtomicU8::new(0xab),
        }
    }
}

impl Sources for FixedSources {
    fn now_ms(&self) -> i64 {
        1_000 + self.start.elapsed().as_millis() as i64
    }

    fn fill_random(&self, bytes: &mut [u8]) {
        bytes.fill(self.next_byte.fetch_add(1, Ordering::SeqCst));
    }
}

// Every fake takes and releases an independent, nonblocking SQLite writer
// reservation. It cannot succeed while the driver holds an import write transaction.
fn assert_writer_free(path: &Path) {
    let c = rusqlite::Connection::open(path).unwrap();
    c.busy_timeout(Duration::ZERO).unwrap();
    c.execute_batch("BEGIN IMMEDIATE; ROLLBACK;")
        .expect("owner call ran while the import held the writer");
}

struct RelayFake {
    store: Mutex<Weak<AlfonsoCoreStore>>,
    path: PathBuf,
    snapshot: Mutex<IdentitySnapshot>,
    responses: Mutex<HashMap<String, (Value, Value)>>,
    sends: Mutex<Vec<(String, Value)>>,
    project_workspaces: Mutex<HashMap<String, String>>,
    lose_create: AtomicBool,
    take_head_on_send: AtomicBool,
    catalog: persona_install::CatalogFake,
    lost: Notify,
}

impl RelayFake {
    fn store(&self) -> Arc<AlfonsoCoreStore> {
        self.store.lock().unwrap().upgrade().unwrap()
    }

    fn apply_snapshot(&self, snapshot: &IdentitySnapshot) {
        let store = self.store();
        let epoch = store.begin_agent_identity_sync("import test").unwrap();
        store
            .replace_agent_identity_snapshot(snapshot, epoch, snapshot.generation + 1)
            .unwrap();
    }

    fn add_existing_head(&self) -> String {
        let mut snapshot = self.snapshot.lock().unwrap();
        snapshot.generation += 1;
        let reply = self
            .commit_create(
                &json!({"role":"head", "name":"existing", "tag":"A", "project_id":"project-0"}),
                &mut snapshot,
                "other-source",
            )
            .unwrap();
        self.apply_snapshot(&snapshot);
        reply["agent"]["agent_id"].as_str().unwrap().into()
    }

    fn commit_create(
        &self,
        body: &Value,
        snapshot: &mut IdentitySnapshot,
        key: &str,
    ) -> Result<Value, ErrorBody> {
        let field = |key| body[key].as_str().map(str::to_owned);
        if matches!(body["role"].as_str(), Some("head" | "hiree"))
            && (field("project_id").is_none() || body.get("workspace_id").is_some())
        {
            return Err(ErrorBody::new(
                "invalid_role_shape",
                "role does not match project_id and workspace_id",
            ));
        }
        let generation = snapshot.generation;
        let agent_id = field("agent_id").unwrap_or_else(|| format!("agent_{generation:08x}"));
        let name = field("name").unwrap();
        let workspace_id = self
            .project_workspaces
            .lock()
            .unwrap()
            .get(&field("project_id").unwrap())
            .unwrap()
            .clone();
        let role = if body["role"] == "head" {
            AgentRole::Head
        } else {
            AgentRole::Hiree
        };
        snapshot.agents.push(IdentityAgent {
            agent_id: agent_id.clone(),
            name: name.clone(),
            name_version: 1,
            name_normalization_version: 1,
            tag: field("tag").unwrap(),
            labels: vec![],
            role,
            project_id: field("project_id"),
            workspace_id: Some(workspace_id.clone()),
            avatar: None,
            github_identity: None,
            status: "live".into(),
            merged_into: None,
            supervisor_agent_id: field("supervisor_agent_id"),
            request_key: Some(key.into()),
            created_at_ms: 1,
            updated_at_ms: 1,
            terminal_at_ms: None,
            agent_generation: 1,
        });
        snapshot.claims.push(IdentityClaim {
            claim_id: generation,
            agent_id: agent_id.clone(),
            namespace_kind: "workspace".into(),
            namespace_key: workspace_id.clone(),
            normalized_name: name.to_lowercase(),
            name_normalization_version: 1,
            display_name: name,
            claimed_at_ms: 1,
            released_at_ms: None,
        });
        Ok(json!({
            "agent": {"agent_id": agent_id, "name": body["name"], "name_version": 1,
                "tag": body["tag"], "role": body["role"], "project_id": body["project_id"],
                "workspace_id": workspace_id, "labels": [], "created_at": 1, "agent_generation": 1},
            "incarnation": INCARNATION, "generation": generation
        }))
    }
}

#[async_trait::async_trait]
impl IdentityRelay for RelayFake {
    async fn call(&self, op: &str, body: Value) -> Result<Value, RelayFailure> {
        assert_writer_free(&self.path);
        self.sends.lock().unwrap().push((op.into(), body.clone()));
        let key = body["request_key"].as_str().unwrap();
        if op == "catalog.hire_prepare" {
            return self.catalog.prepare(&body).await;
        }
        let run = self.store().import_run(RUN).unwrap().unwrap();
        if op == "agent.create" {
            if matches!(body["role"].as_str(), Some("head" | "hiree"))
                && (body["project_id"].as_str().is_none() || body.get("workspace_id").is_some())
            {
                return Err(RelayFailure::Refused(ErrorBody::new(
                    "invalid_role_shape",
                    "role does not match project_id and workspace_id",
                )));
            }
            self.catalog.refuse_creation()?;
            let project = run
                .projects
                .iter()
                .find(|p| body["project_id"] == p.project_id)
                .unwrap();
            assert_eq!(find_row(&run, &project.row_id).state, ImportRowState::Done);
            if body["role"] == "hiree" {
                let head_pick = project.head.as_ref().unwrap();
                let head = find_row(&run, &head_pick.row_id);
                assert_eq!(
                    body["supervisor_agent_id"],
                    head.agent_id
                        .as_deref()
                        .filter(|_| head.role == Some(ImportRole::Head))
                        .or(head.supervisor_agent_id.as_deref())
                        .unwrap()
                );
                if head.role == Some(ImportRole::Head) {
                    assert_ne!(head.step, ImportStep::Create);
                    if head_pick
                        .avatar
                        .as_ref()
                        .and_then(|avatar| avatar.version)
                        .is_some()
                    {
                        assert!(head.calls["agent.set_avatar"].reply.is_some());
                    }
                }
            }
            if body["role"] == "head" && self.take_head_on_send.swap(false, Ordering::SeqCst) {
                let id = self.add_existing_head();
                let mut refusal = ErrorBody::new("agent_project_taken", "head slot already taken");
                refusal.detail = Some(json!({"agent_id": id, "request_key": null}));
                return Err(RelayFailure::Refused(refusal));
            }
            if body["name"] == "taken" {
                let mut refusal = ErrorBody::new("name_conflict", "private owner text");
                refusal.detail = Some(json!({"holder": "agent_existing"}));
                return Err(RelayFailure::Refused(refusal));
            }
        }
        let mut responses = self.responses.lock().unwrap();
        if let Some((saved_body, reply)) = responses.get(key) {
            assert_eq!(
                saved_body, &body,
                "relay retry changed body under the same key"
            );
            return Ok(reply.clone());
        }
        let mut snapshot = self.snapshot.lock().unwrap();
        snapshot.generation += 1;
        let reply = match op {
            "agent.create" => {
                let mut reply = self
                    .commit_create(&body, &mut snapshot, key)
                    .map_err(RelayFailure::Refused)?;
                self.catalog.install(&body, &mut reply);
                reply
            }
            "agent.set_avatar" => {
                let row = run
                    .rows
                    .iter()
                    .find(|row| row.agent_id.as_deref() == body["agentId"].as_str())
                    .unwrap();
                assert_eq!(row.step, ImportStep::Create);
                assert!(row.calls["agent.create"].reply.is_some());
                assert!(row.calls["agent.set_avatar"].reply.is_none());
                json!({"avatar": {"genome": body["genome"], "type": body["type"], "version": body["version"]}, "applied": true,
                    "incarnation": INCARNATION, "generation": snapshot.generation})
            }
            _ => panic!("unexpected identity call {op}"),
        };
        self.apply_snapshot(&snapshot);
        responses.insert(key.into(), (body.clone(), reply.clone()));
        if op == "agent.create" && self.lose_create.swap(false, Ordering::SeqCst) {
            self.lost.notify_one();
            return Err(RelayFailure::OutcomeUnknown(
                "create committed; reply lost".into(),
            ));
        }
        Ok(reply)
    }
}

fn find_row<'a>(run: &'a ImportRun, id: &str) -> &'a ImportRow {
    run.rows.iter().find(|row| row.row_id == id).unwrap()
}

type Script = dyn Fn(&OwnerRequest<'_>) -> Option<OwnerOutcome> + Send + Sync;

struct OwnersFake {
    path: PathBuf,
    store: Mutex<Weak<AlfonsoCoreStore>>,
    script: Box<Script>,
    pause_knowledge: Option<Arc<Semaphore>>,
    history_reply_delay: Duration,
    calls: Mutex<Vec<(OwnerCall, String, String, bool)>>,
    discards: Mutex<Vec<String>>,
    discard_entered: Notify,
    discard_busy: AtomicBool,
    discard_owned: AtomicBool,
    entered: Semaphore,
}

#[async_trait::async_trait]
impl Owners for OwnersFake {
    async fn call(&self, req: OwnerRequest<'_>) -> OwnerOutcome {
        use OwnerCall::*;
        assert_writer_free(&self.path);
        let persisted = self
            .store
            .lock()
            .unwrap()
            .upgrade()
            .unwrap()
            .import_row(&req.row.import_id, &req.row.row_id)
            .unwrap()
            .unwrap();
        assert_eq!(&persisted, req.row);
        assert!(persisted.calls[req.call.as_str()].reply.is_none());
        self.calls.lock().unwrap().push((
            req.call,
            req.row.row_id.clone(),
            req.request_key.into(),
            req.is_resend,
        ));
        if req.call == Knowledge {
            self.entered.add_permits(1);
            if let Some(pause) = &self.pause_knowledge {
                pause.acquire().await.unwrap().forget();
            }
        }
        if req.call == History && !self.history_reply_delay.is_zero() {
            tokio::time::sleep(self.history_reply_delay).await;
        }
        if let Some(outcome) = (self.script)(&req) {
            return outcome;
        }
        let mut binding = None;
        let reply = match req.call {
            Prepare => json!({"prepared": {
                "prepare_id": format!("prepared-{}-{}", req.row.row_id, req.row.attempt),
                "expires_at_ms": 4_000_000
            }}),
            Install if req.row.binding.as_ref().unwrap().harness != "broca" => {
                json!({"session_id_new": format!("ses_{}", req.row.row_id), "native_session":"unusable-prefixed-id"})
            }
            Compose => {
                let mut next = req.row.binding.clone().unwrap();
                next.plan = json!({"senders": []});
                next.plan_identity = format!("plan-{}-{}", req.row.row_id, req.row.attempt);
                binding = Some(next);
                Value::Null
            }
            SyncBinding | HostStart | SessionAdopt | AwaitFirstSend | RegisterSession => {
                assert!(req.row.record_committed);
                if req.call != SyncBinding {
                    assert!(req.row.calls[SyncBinding.as_str()].reply.is_some());
                }
                Value::Null
            }
            ListSources => json!({"path": "selected source", "listing_attempt": req.row.attempt}),
            _ => Value::Null,
        };
        OwnerOutcome::Done { reply, binding }
    }

    async fn discard(&self, prepare_id: &str) -> OwnerOutcome {
        self.discards.lock().unwrap().push(prepare_id.into());
        self.discard_entered.notify_one();
        if self.discard_busy.swap(false, Ordering::SeqCst) {
            OwnerOutcome::Retry {
                code: "busy".into(),
                retry_after: None,
                progress: None,
            }
        } else {
            OwnerOutcome::Done {
                reply: json!({"discarded": !self.discard_owned.load(Ordering::SeqCst)}),
                binding: None,
            }
        }
    }
}

struct Fixture {
    _scratch: ScratchDir,
    path: PathBuf,
    store: Arc<AlfonsoCoreStore>,
    relay: Arc<RelayFake>,
    owners: Arc<OwnersFake>,
    clock: Arc<FixedSources>,
}

fn open_store(path: &Path) -> Arc<AlfonsoCoreStore> {
    Arc::new(
        open_migrated_for_tests(&dev_descriptor("import-driver", path.to_string_lossy())).unwrap(),
    )
}

impl Fixture {
    fn new(
        script: impl Fn(&OwnerRequest<'_>) -> Option<OwnerOutcome> + Send + Sync + 'static,
        pause_knowledge: Option<Arc<Semaphore>>,
    ) -> Self {
        let scratch = ScratchDir::new("import-driver");
        let path = scratch.join("store.db");
        let store = open_store(&path);
        let snapshot = IdentitySnapshot {
            incarnation: INCARNATION.into(),
            generation: 1,
            agents: vec![],
            claims: vec![],
        };
        let relay = Arc::new(RelayFake {
            store: Mutex::new(Arc::downgrade(&store)),
            path: path.clone(),
            snapshot: Mutex::new(snapshot.clone()),
            responses: Mutex::default(),
            sends: Mutex::default(),
            project_workspaces: Mutex::new(HashMap::from([("project-0".into(), "ws-test".into())])),
            lose_create: AtomicBool::new(false),
            take_head_on_send: AtomicBool::new(false),
            catalog: Default::default(),
            lost: Notify::new(),
        });
        relay.apply_snapshot(&snapshot);
        store.activate_agent_identity_replica(3).unwrap();
        let owners = Arc::new(OwnersFake {
            path: path.clone(),
            store: Mutex::new(Arc::downgrade(&store)),
            script: Box::new(script),
            pause_knowledge,
            history_reply_delay: Duration::ZERO,
            calls: Mutex::default(),
            discards: Mutex::default(),
            discard_entered: Notify::new(),
            discard_busy: AtomicBool::new(false),
            discard_owned: AtomicBool::new(false),
            entered: Semaphore::new(0),
        });
        Self {
            _scratch: scratch,
            path,
            store,
            relay,
            owners,
            clock: Arc::new(FixedSources::new()),
        }
    }

    fn project(&self, n: usize, harness: &str, with_hire: bool) -> FrozenProject {
        let root = self.path.parent().unwrap().to_str().unwrap();
        let pick = |who, harness: &str| FrozenPick {
            row_id: format!("{who}{n}"),
            name: format!("{who}{n}"),
            tag: "BATCH".into(),
            chat: ImportChat {
                harness: harness.into(),
                session: format!("old-{who}{n}"),
            },
            model: json!({"provider":"p","model":"m"}),
            persona: "alfonso".into(),
            avatar: None,
            folder: root.into(),
            project_root: root.into(),
        };
        FrozenProject {
            row_id: format!("project{n}"),
            project_id: format!("project-{n}"),
            workspace_id: "ws-test".into(),
            roots: vec![root.into()],
            old_projects: Vec::new(),
            head: Some(pick("head", harness)),
            hires: with_hire
                .then(|| pick("hire", "oh-my-pi"))
                .into_iter()
                .collect(),
        }
    }

    fn start(&self, projects: Vec<FrozenProject>) {
        *self.relay.project_workspaces.lock().unwrap() = projects
            .iter()
            .map(|project| (project.project_id.clone(), project.workspace_id.clone()))
            .collect();
        assert_eq!(
            self.store
                .start_import_run(&NewImportRun {
                    import_id: RUN.into(),
                    request_key: format!("start:{RUN}"),
                    body_digest: "digest".into(),
                    projects,
                    started_at_ms: self.clock.now_ms(),
                })
                .unwrap()
                .unwrap(),
            RUN
        );
    }

    fn driver(&self) -> Driver {
        Driver::new(
            self.store.clone(),
            self.relay.clone(),
            self.owners.clone(),
            self.clock.clone(),
        )
    }

    fn reopen(self) -> Self {
        let Self {
            _scratch,
            path,
            store,
            relay,
            owners,
            clock,
        } = self;
        drop(store);
        let store = Arc::new(
            AlfonsoCoreStore::open_cut_release(&dev_descriptor(
                "import-driver",
                path.to_string_lossy(),
            ))
            .unwrap(),
        );
        *relay.store.lock().unwrap() = Arc::downgrade(&store);
        *owners.store.lock().unwrap() = Arc::downgrade(&store);
        Self {
            _scratch,
            path,
            store,
            relay,
            owners,
            clock,
        }
    }

    fn run(&self) -> ImportRun {
        self.store.import_run(RUN).unwrap().unwrap()
    }

    fn calls(&self, row: &str) -> Vec<OwnerCall> {
        self.owners
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, id, _, _)| id == row)
            .map(|(call, _, _, _)| *call)
            .collect()
    }

    fn notice(&self, n: u32) -> Option<String> {
        self.store
            .get_user_notice_by_key("system", "system", &format!("import:{RUN}:end:{n}"))
            .unwrap()
            .map(|notice| {
                assert_eq!(notice.update_count, 1);
                format!("{} {}", notice.title, notice.body.unwrap())
            })
    }
}

#[tokio::test]
async fn driver_decodes_completed_chats_only_at_entry_and_terminal_check() {
    let fixture = Fixture::new(|_| None, None);
    fixture.start((0..25).map(|n| fixture.project(n, "pi", true)).collect());
    let binding = json!({
        "runner_module":"thalamus-harness", "harness":"pi", "native_session":"session",
        "project_root":"/project", "model":{}, "plan":{"tools":[{"description":"body".repeat(8000)}]},
        "plan_identity":"completed-plan"
    });
    let calls = json!({"record":{"attempted_at_ms":1,"reply":{"body":"reply".repeat(4000)}}});
    let conn = rusqlite::Connection::open(&fixture.path).unwrap();
    conn.execute(
        "UPDATE import_run_row SET state='done', waiting_on=NULL, revision=revision+1,
          binding_json=CASE WHEN role IS NULL THEN NULL ELSE ?1 END, calls_json=?2
          WHERE import_id=?3 AND project_id!='project-24'",
        rusqlite::params![binding.to_string(), calls.to_string(), RUN],
    )
    .unwrap();
    drop(conn);

    let completed = (0..24).flat_map(|n| [format!("head{n}"), format!("hire{n}")]);
    let count = AlfonsoCoreStore::import_body_decodes_for_test;
    let before: Vec<_> = completed.map(|row| (count(&row), row)).collect();
    assert_eq!(
        fixture.store.running_import_id().unwrap().as_deref(),
        Some(RUN)
    );
    fixture.driver().run(RUN).await.unwrap();
    // The test identity relay reads the whole run on each call to check
    // dependency ordering. Exclude those reads from the driver's count.
    let fake_relay_reads = fixture.relay.sends.lock().unwrap().len();
    assert_eq!(fake_relay_reads, 2);
    for (before, row) in before {
        assert_eq!(
            count(&row) - before,
            2 + fake_relay_reads,
            "checkpoint decodes for {row}"
        );
    }
    assert!(fixture.store.running_import_id().unwrap().is_none());
    let done = fixture.run();
    assert_eq!(done.state, ImportRunState::Done);
    assert_eq!(done.terminal_count, 1);
    assert_eq!(
        find_row(&done, "head0").binding.as_ref().unwrap().plan,
        binding["plan"]
    );
    assert_eq!(
        find_row(&done, "head0").calls["record"]
            .reply
            .as_ref()
            .unwrap(),
        &calls["record"]["reply"]
    );
    assert!(!fixture.calls("head24").is_empty());
    assert!(!fixture.calls("hire24").is_empty());
}

#[tokio::test]
async fn ordered_parallel_rows_wait_for_knowledge_and_head_avatar_with_writer_free() {
    use OwnerCall::*;
    let pause = Arc::new(Semaphore::new(0));
    let fixture = Fixture::new(|_| None, Some(pause.clone()));
    let mut project = fixture.project(0, "pi", true);
    project.head.as_mut().unwrap().avatar =
        Some(freeze_avatar(fixture.clock.as_ref(), "creature.classic", None, Some(2)).unwrap());
    assert_eq!(
        project
            .head
            .as_ref()
            .unwrap()
            .avatar
            .as_ref()
            .unwrap()
            .genome,
        "ab".repeat(1024)
    );
    fixture.start(vec![
        project,
        fixture.project(1, "opencode2", false),
        fixture.project(2, "pi", false),
        fixture.project(3, "opencode2", false),
    ]);
    let driver = fixture.driver();
    let drive = driver.run(RUN);
    tokio::pin!(drive);
    tokio::select! {
        permit = fixture.owners.entered.acquire_many(3) => permit.unwrap().forget(),
        result = &mut drive => panic!("driver ended before three owners entered: {result:?}"),
    }
    let run = fixture.run();
    assert_eq!(
        run.rows
            .iter()
            .filter(|row| row.state == ImportRowState::Running)
            .count(),
        3
    );
    assert_eq!(find_row(&run, "project3").state, ImportRowState::Pending);
    assert_eq!(
        find_row(&run, "hire0").waiting_on.as_deref(),
        Some("project0")
    );
    assert!(fixture.relay.sends.lock().unwrap().is_empty());

    pause.add_permits(4);
    drive.await.unwrap();
    let run = fixture.run();
    assert_eq!(run.state, ImportRunState::Done);
    assert!(run.rows.iter().all(|r| r.state == ImportRowState::Done));
    assert_eq!(
        fixture.calls("head0"),
        [
            Check,
            Prepare,
            Install,
            CodeHistory,
            History,
            FirstView,
            Compose,
            Record,
            SyncBinding,
            HostStart,
            SessionAdopt,
            RegisterSession
        ]
    );
    assert_eq!(
        fixture.calls("hire0"),
        [
            Check,
            ListSources,
            Install,
            CodeHistory,
            History,
            FirstView,
            Compose,
            Record,
            SyncBinding,
            AwaitFirstSend,
            RegisterSession
        ]
    );
    let head = find_row(&run, "head0");
    assert_eq!(
        head.binding.as_ref().unwrap().native_session.as_deref(),
        Some("ses_head0")
    );
    assert_eq!(
        head.calls["agent.create"].reply.as_ref().unwrap()["agent"]["residence"]["harness"],
        "pi"
    );
    let calls = fixture.relay.sends.lock().unwrap();
    let (_, avatar) = calls
        .iter()
        .find(|(op, _)| op == "agent.set_avatar")
        .unwrap();
    assert_eq!(
        avatar["request_key"],
        "import:fixture:head0:agent.set_avatar:0"
    );
    assert_eq!(avatar["genome"], "ab".repeat(1024));
    assert_eq!(avatar["agentId"], head.agent_id.as_deref().unwrap());
    assert_eq!(avatar["version"], 2);
    assert_eq!(
        fixture.notice(1).unwrap(),
        "All 5 chats are here. A long chat can take a few minutes to show all its messages."
    );
    assert!(fixture.notice(2).is_none());
}

#[tokio::test]
async fn import_relay_rejects_invalid_project_role_shapes() {
    let fixture = Fixture::new(|_| None, None);
    fixture.start(vec![fixture.project(0, "pi", false)]);
    for role in ["head", "hiree"] {
        for body in [
            json!({"role": role, "project_id": "project-0", "workspace_id": "ws-test", "request_key": "invalid"}),
            json!({"role": role, "request_key": "invalid"}),
        ] {
            match fixture.relay.call("agent.create", body).await {
                Err(RelayFailure::Refused(error)) => assert_eq!(error.code, "invalid_role_shape"),
                other => panic!("expected invalid_role_shape, got {other:?}"),
            }
        }
    }
}

#[tokio::test]
async fn import_create_head_and_hire_name_project_without_workspace() {
    let fixture = Fixture::new(|_| None, None);
    fixture.start(vec![fixture.project(0, "pi", true)]);
    fixture.driver().run(RUN).await.unwrap();
    assert_eq!(fixture.run().state, ImportRunState::Done);
    let sends = fixture.relay.sends.lock().unwrap();
    let creates: Vec<_> = sends
        .iter()
        .filter(|(op, _)| op == "agent.create")
        .collect();
    assert_eq!(creates.len(), 2);
    for role in ["head", "hiree"] {
        let body = &creates
            .iter()
            .find(|(_, body)| body["role"] == role)
            .unwrap()
            .1;
        assert_eq!(body["project_id"], "project-0");
        assert!(body.get("workspace_id").is_none(), "{role}: {body}");
    }
}

#[tokio::test(start_paused = true)]
async fn head_create_recovers_committed_identity_after_reply_loss_and_store_reopen() {
    let fixture = Fixture::new(|_| None, None);
    fixture.start(vec![fixture.project(0, "pi", false)]);
    fixture.relay.lose_create.store(true, Ordering::SeqCst);
    {
        let driver = fixture.driver();
        let drive = driver.run(RUN);
        tokio::pin!(drive);
        tokio::select! {
            biased;
            result = &mut drive => panic!("driver ended before the lost reply: {result:?}"),
            () = fixture.relay.lost.notified() => (),
        }
    }
    let run = fixture.run();
    let head = find_row(&run, "head0");
    assert!(head.calls["agent.create"].reply.is_none());
    assert_eq!(head.agent_id, None);
    let fixture = fixture.reopen();
    let committed = fixture
        .store
        .import_live_project_head("project-0")
        .unwrap()
        .unwrap();
    assert!(fixture
        .store
        .agent_identity_relay_intent("hire:import:fixture:head0:agent.create:0")
        .unwrap()
        .is_some());
    fixture.driver().run(RUN).await.unwrap();
    let run = fixture.run();
    assert_eq!(run.state, ImportRunState::Done);
    assert_eq!(
        find_row(&run, "head0").agent_id.as_deref(),
        Some(committed.as_str())
    );
    let sends = fixture.relay.sends.lock().unwrap();
    assert_eq!(sends.len(), 2);
    assert_eq!(sends[0], sends[1]);
    assert_eq!(fixture.relay.snapshot.lock().unwrap().agents.len(), 1);
}

#[tokio::test]
async fn import_into_an_existing_head_completes_both_chats_as_hires() {
    let fixture = Fixture::new(|_| None, None);
    let supervisor = fixture.relay.add_existing_head();
    fixture.start(vec![fixture.project(0, "opencode2", true)]);
    fixture.driver().run(RUN).await.unwrap();
    assert_imported_hires(&fixture, &supervisor);
}

#[tokio::test]
async fn head_create_replans_when_a_live_head_appears_after_start() {
    let fixture = Fixture::new(|_| None, None);
    fixture.start(vec![fixture.project(0, "opencode2", true)]);
    let supervisor = fixture.relay.add_existing_head();
    let (initial, mut watch) = fixture.store.watch_import_run(RUN).unwrap().unwrap();
    let head_row = initial
        .rows
        .iter()
        .find(|row| row.row_id == "head0")
        .unwrap();
    assert_eq!(head_row.role, Some(ImportRole::Head));
    fixture.driver().run(RUN).await.unwrap();
    assert_imported_hires(&fixture.reopen(), &supervisor);
    let mut replanned = Vec::new();
    loop {
        match watch.recv().await.unwrap().as_ref() {
            ImportChange::Row(row) if row.supervisor_agent_id.is_some() => {
                assert_eq!(row.role, Some(ImportRole::Hire));
                assert_eq!(
                    row.supervisor_agent_id.as_deref(),
                    Some(supervisor.as_str())
                );
                if !replanned.contains(&row.row_id) {
                    replanned.push(row.row_id.clone());
                }
            }
            ImportChange::Run(_) => break,
            _ => (),
        }
    }
    assert_eq!(replanned, ["head0", "hire0"]);
}

#[tokio::test(start_paused = true)]
async fn authority_head_slot_refusal_replans_with_a_fresh_create_key() {
    let fixture = Fixture::new(|_| None, None);
    fixture.start(vec![fixture.project(0, "opencode2", true)]);
    fixture
        .relay
        .take_head_on_send
        .store(true, Ordering::SeqCst);
    fixture.relay.lose_create.store(true, Ordering::SeqCst);
    {
        let driver = fixture.driver();
        let drive = driver.run(RUN);
        tokio::pin!(drive);
        tokio::select! {
            biased;
            result = &mut drive => panic!("driver ended before the lost reply: {result:?}"),
            () = fixture.relay.lost.notified() => (),
        }
    }
    let fixture = fixture.reopen();
    assert_eq!(find_row(&fixture.run(), "head0").attempt, 1);
    fixture.driver().run(RUN).await.unwrap();
    let run = fixture.run();
    assert_eq!(run.state, ImportRunState::Done);
    let sends = fixture.relay.sends.lock().unwrap();
    assert_eq!(
        sends
            .iter()
            .filter(|(_, body)| body["role"] == "head")
            .count(),
        1
    );
    let by_key = |key| {
        sends
            .iter()
            .find(|(_, body)| body["request_key"] == key)
            .unwrap()
            .1
            .clone()
    };
    assert_eq!(
        by_key("hire:import:fixture:head0:agent.create:0")["role"],
        "head"
    );
    for key in [
        "hire:import:fixture:head0:agent.create:1",
        "hire:import:fixture:hire0:agent.create:0",
    ] {
        let body = by_key(key);
        assert_eq!(body["role"], "hiree");
        assert_eq!(body["supervisor_agent_id"], "agent_00000002");
    }
    assert_eq!(find_row(&run, "head0").attempt, 1);
}

fn assert_imported_hires(fixture: &Fixture, supervisor: &str) {
    let run = fixture.run();
    assert_eq!(run.state, ImportRunState::Done);
    for id in ["head0", "hire0"] {
        let row = find_row(&run, id);
        assert_eq!(row.role, Some(ImportRole::Hire));
        assert_eq!(row.supervisor_agent_id.as_deref(), Some(supervisor));
        assert_ne!(row.agent_id.as_deref().unwrap(), supervisor);
        assert!(fixture.calls(id).contains(&OwnerCall::History));
    }
    let sends = fixture.relay.sends.lock().unwrap();
    assert_eq!(sends.len(), 2);
    for (op, body) in sends.iter() {
        assert_eq!(op, "agent.create");
        assert_eq!(body["role"], "hiree");
        assert_eq!(body["supervisor_agent_id"], supervisor);
    }
}

#[tokio::test]
async fn import_stops_when_its_frozen_supervisor_retires() {
    let fixture = Fixture::new(|_| None, None);
    let supervisor = fixture.relay.add_existing_head();
    fixture.start(vec![fixture.project(0, "opencode2", true)]);
    {
        let mut snapshot = fixture.relay.snapshot.lock().unwrap();
        snapshot.generation += 1;
        snapshot.agents[0].status = "retired".into();
        snapshot.agents[0].terminal_at_ms = Some(2);
        snapshot.claims[0].released_at_ms = Some(2);
        fixture.relay.apply_snapshot(&snapshot);
    }
    let replacement = fixture.relay.add_existing_head();
    assert_ne!(supervisor, replacement);
    fixture.driver().run(RUN).await.unwrap();
    let run = fixture.run();
    assert_eq!(run.state, ImportRunState::Stopped);
    for id in ["head0", "hire0"] {
        let row = find_row(&run, id);
        assert_eq!(row.role, Some(ImportRole::Hire));
        let failure = row.failure.as_ref().unwrap();
        assert_eq!(failure.code, "import_supervisor_gone");
        assert_eq!(failure.message, "This chat was going to join as a hire under the project's Fonso, but that Fonso was retired before the hire was created. Nothing was created for this chat. Import it again to place it under the project's current Fonso.");
        assert_eq!(failure.detail, json!({"agentId": supervisor}));
        assert!(!failure.retryable);
    }
    assert!(fixture.relay.sends.lock().unwrap().is_empty());
}

fn stop(code: &str, detail: Value) -> Option<OwnerOutcome> {
    Some(OwnerOutcome::Stop {
        code: code.into(),
        detail,
    })
}

fn running_history_fixture(retries: usize) -> Fixture {
    let replies = AtomicUsize::new(0);
    let mut fixture = Fixture::new(
        move |req| {
            if req.call == OwnerCall::History && replies.fetch_add(1, Ordering::SeqCst) < retries {
                return Some(OwnerOutcome::Retry {
                    code: "running".into(),
                    retry_after: Some(Duration::from_secs(2)),
                    progress: None,
                });
            }
            None
        },
        None,
    );
    Arc::get_mut(&mut fixture.owners)
        .unwrap()
        .history_reply_delay = Duration::from_millis(5_003);
    fixture.start(vec![fixture.project(0, "oh-my-pi", false)]);
    fixture
}

#[tokio::test(start_paused = true)]
async fn magic_context_running_retries_at_the_owner_delay_and_completes() {
    let fixture = running_history_fixture(2);
    fixture.driver().run(RUN).await.unwrap();
    let run = fixture.run();
    let head = find_row(&run, "head0");
    let history = &head.calls[OwnerCall::History.as_str()];
    assert_eq!(run.state, ImportRunState::Done);
    assert_eq!(run.ended_at_ms, Some(history.attempted_at_ms + 19_009));

    let calls = fixture.owners.calls.lock().unwrap();
    let history_calls: Vec<_> = calls
        .iter()
        .filter(|(call, _, _, _)| *call == OwnerCall::History)
        .collect();
    assert_eq!(history_calls.len(), 3);
    assert!(!history_calls[0].3);
    assert!(history_calls[1..]
        .iter()
        .all(|call| call.2 == history_calls[0].2 && call.3));
}

#[tokio::test(start_paused = true)]
async fn magic_context_still_running_at_the_deadline_records_what_happened() {
    let fixture = running_history_fixture(usize::MAX);
    fixture.driver().run(RUN).await.unwrap();
    let run = fixture.run();
    let head = find_row(&run, "head0");
    let failure = head.failure.as_ref().unwrap();
    assert_eq!(run.state, ImportRunState::Stopped);
    assert_eq!(failure.code, "owner_unavailable");
    assert!(failure.retry_keeps_attempt);
    assert_eq!(
        failure.detail,
        json!({"gave_up_after": {"calls": 129, "elapsed_ms": 900_000, "last_retry_code": "running"}})
    );
    assert_eq!(
        fixture
            .calls("head0")
            .into_iter()
            .filter(|call| *call == OwnerCall::History)
            .count(),
        129
    );
}

#[tokio::test(start_paused = true)]
async fn owner_unavailable_at_fifteen_minutes_keeps_listing_and_install_attempt_on_retry() {
    use OwnerCall::*;
    let recovering = Arc::new(AtomicBool::new(false));
    let owner = recovering.clone();
    let fixture = Fixture::new(
        move |req| {
            if req.call == Install && !owner.load(Ordering::SeqCst) {
                let code = if req.is_resend {
                    "busy"
                } else {
                    "connection_lost"
                };
                return Some(OwnerOutcome::Retry {
                    code: code.into(),
                    retry_after: None,
                    progress: None,
                });
            }
            None
        },
        None,
    );
    fixture.start(vec![fixture.project(0, "oh-my-pi", false)]);
    let driver = fixture.driver();
    driver.run(RUN).await.unwrap();
    let run = fixture.run();
    let head = find_row(&run, "head0");
    let mark = head.calls[Install.as_str()].attempted_at_ms;
    assert_eq!(run.ended_at_ms, Some(mark + 15 * 60 * 1000));
    assert_eq!(run.state, ImportRunState::Stopped);
    assert_eq!(head.failure.as_ref().unwrap().code, "owner_unavailable");
    assert!(head.failure.as_ref().unwrap().retry_keeps_attempt);
    assert_eq!(
        head.failure.as_ref().unwrap().detail,
        json!({"gave_up_after": {"calls": 8, "elapsed_ms": 900_000, "last_retry_code": "busy"}})
    );
    assert_eq!(
        fixture.notice(1).unwrap(),
        "The chat couldn’t be brought over. See in the import what stopped it, and try again."
    );
    let now = fixture.clock.now_ms();
    let pending = retry_row(&fixture.store, RUN, "head0", None, None, None, now)
        .unwrap()
        .unwrap();
    assert_eq!(pending.state, ImportRowState::Pending);
    assert_eq!(pending.calls[Install.as_str()].attempted_at_ms, now);
    assert_eq!(
        pending.calls[ListSources.as_str()],
        head.calls[ListSources.as_str()]
    );
    assert_eq!(pending.attempt, 0);
    assert_eq!(fixture.run().ended_at_ms, None);

    recovering.store(true, Ordering::SeqCst);
    driver.run(RUN).await.unwrap();
    driver.run(RUN).await.unwrap();
    assert_eq!(fixture.run().state, ImportRunState::Done);
    assert_eq!(
        fixture
            .calls("head0")
            .iter()
            .filter(|c| **c == ListSources)
            .count(),
        1
    );
    let calls = fixture.owners.calls.lock().unwrap();
    let installs: Vec<_> = calls
        .iter()
        .filter(|(call, _, _, _)| *call == Install)
        .collect();
    assert!(installs.len() > 2);
    assert!(installs.iter().all(|call| call.2 == installs[0].2));
    assert!(installs.last().unwrap().3);
    assert!(fixture.notice(2).unwrap().contains("The chat is here."));
    assert!(fixture.notice(3).is_none());
}

/// A chat whose folder is gone goes into another one, and an older version of its program
/// refuses the start there. The person has to hear that, not only the code.
#[tokio::test(start_paused = true)]
async fn a_program_that_never_learns_its_models_stops_the_import_after_minutes() {
    let f = Fixture::new(
        |req| {
            (req.call == OwnerCall::HostStart && req.row.attempt == 0).then(|| {
                OwnerOutcome::Retry {
                    code: "transient".into(),
                    retry_after: None,
                    progress: None,
                }
            })
        },
        None,
    );
    f.start(vec![f.project(0, "pi", false)]);
    let started = tokio::time::Instant::now();
    f.driver().run(RUN).await.unwrap();
    assert!(started.elapsed() < Duration::from_secs(6 * 60));
    let run = f.run();
    let head = find_row(&run, "head0");
    let failure = head.failure.as_ref().unwrap();
    assert_eq!(failure.code, "transient");
    assert!(failure.retryable);
    assert_eq!(
        failure.message,
        "The chat's program can't use the chat's model here."
    );
    assert!(policy::can_retry_with_model(&head.into()));

    retry_row(&f.store, RUN, "head0", None, None, None, f.clock.now_ms())
        .unwrap()
        .unwrap();
    f.driver().run(RUN).await.unwrap();
    assert_eq!(f.run().state, ImportRunState::Done);
}

#[test]
fn a_chat_that_looks_for_its_old_folder_says_so_and_can_be_tried_again() {
    for (call, names_folder) in [
        (OwnerCall::HostStart, true),
        (OwnerCall::SessionAdopt, false),
    ] {
        let stopped = ImportFailure {
            code: "session_moving".into(),
            message: "This chat's import stopped (session_moving).".into(),
            detail: Value::Null,
            retryable: true,
            failed_call: Some(call.as_str().into()),
            retry_keeps_attempt: false,
        };
        let (message, retryable) = policy::failure_view(&stopped);
        assert!(retryable);
        assert_eq!(
            message.contains("still looks for the old one"),
            names_folder,
            "{message}"
        );
    }
}

/// Version 0.1.0 counted every refusal of the memory step as final. Its stopped rows go on
/// after an update, too.
#[tokio::test]
async fn a_refused_memory_step_can_be_tried_again_with_the_same_request() {
    let view = |code: &str| {
        let stopped = ImportFailure {
            code: code.into(),
            message: format!("The import stopped ({code}) after this chat's Fonso was created. The Fonso stays, but this chat can't be imported again in this version."),
            detail: Value::Null,
            retryable: false,
            failed_call: Some(OwnerCall::History.as_str().into()),
            retry_keeps_attempt: false,
        };
        let (message, retryable) = policy::failure_view(&stopped);
        (message.to_owned(), retryable)
    };
    for code in [
        "list_mismatch",
        "invalid_params",
        "a_code_from_a_later_version",
    ] {
        let (message, retryable) = view(code);
        assert!(retryable, "{code}");
        assert!(message.contains("Try again continues from this step"));
    }
    for code in [
        "already_imported",
        "chat_retired",
        "target_exists",
        "checkpoint_mismatch",
    ] {
        let (message, retryable) = view(code);
        assert!(!retryable, "{code}");
        assert!(message.contains("retire that Fonso"), "{message}");
    }

    let asked = Arc::new(Mutex::new(Vec::new()));
    let seen = asked.clone();
    let fixture = Fixture::new(
        move |req| {
            if req.call != OwnerCall::History || req.row.row_id != "head0" {
                return None;
            }
            let mut asked = seen.lock().unwrap();
            asked.push((req.request_key.to_owned(), req.row.agent_id.clone()));
            (asked.len() == 1)
                .then(|| stop("list_mismatch", json!({"summary": 2003})))
                .flatten()
        },
        None,
    );
    fixture.start(vec![fixture.project(0, "opencode2", false)]);
    fixture.driver().run(RUN).await.unwrap();
    let stopped = find_row(&fixture.run(), "head0").clone();
    assert_eq!(stopped.step, ImportStep::History);
    let now = fixture.clock.now_ms();
    retry_row(&fixture.store, RUN, "head0", None, None, None, now)
        .unwrap()
        .unwrap();
    fixture.driver().run(RUN).await.unwrap();
    let done = find_row(&fixture.run(), "head0").clone();
    assert_eq!(done.state, ImportRowState::Done);
    assert_eq!(done.agent_id, stopped.agent_id);
    let asked = asked.lock().unwrap();
    assert_eq!(asked.len(), 2);
    assert_eq!(asked[0], asked[1]);
}

#[tokio::test(start_paused = true)]
async fn restored_history_retries_on_its_first_try_and_adopts_in_the_confirmed_folder() {
    let new_root = ScratchDir::new("restored-import-root");
    let root = new_root.path().to_str().unwrap().to_owned();
    let expected = root.clone();
    let mut fixture = Fixture::new(
        move |req| {
            if matches!(req.call, OwnerCall::Compose | OwnerCall::Record) {
                assert_eq!(req.row.binding.as_ref().unwrap().project_root, expected);
            }
            None
        },
        None,
    );
    Arc::get_mut(&mut fixture.owners)
        .unwrap()
        .history_reply_delay = Duration::from_secs(2);
    fixture.start(vec![fixture.project(0, "opencode2", false)]);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), fixture.driver().run(RUN))
            .await
            .is_err()
    );
    let interrupted = fixture.store.import_row(RUN, "head0").unwrap().unwrap();
    let history = &interrupted.calls[OwnerCall::History.as_str()];
    assert!(history.reply.is_none());
    assert_eq!(interrupted.step, ImportStep::History);

    tokio::time::advance(Duration::from_secs(16 * 60)).await;
    let now = fixture.clock.now_ms();
    fixture
        .store
        .put_to_rest(
            &prefrontal_core_store::restored::Restored {
                run: "restore-import",
                document_sha256: None,
                old_name: "Study",
                old_machine_id: "old-machine",
                copied_at_ms: 1,
                this_computer: true,
                here: None,
                gone_fonsos: &[],
                now,
            },
            &mut |_| {},
        )
        .unwrap();
    let restored = fixture.store.import_row(RUN, "head0").unwrap().unwrap();
    assert_eq!(
        restored.failure.unwrap().failed_call.as_deref(),
        Some(OwnerCall::History.as_str())
    );
    let folder = fixture
        .store
        .restored_head_folders()
        .unwrap()
        .into_iter()
        .find(|f| Some(&f.agent) == interrupted.agent_id.as_ref())
        .unwrap();
    assert!(fixture
        .store
        .bind_restored_head_folder(&folder, &root, now)
        .unwrap());

    retry_row(&fixture.store, RUN, "head0", None, None, None, now)
        .unwrap()
        .unwrap();
    fixture.driver().run(RUN).await.unwrap();
    let done = fixture.store.import_row(RUN, "head0").unwrap().unwrap();
    assert_eq!(done.state, ImportRowState::Done);
    assert_eq!(done.agent_id, interrupted.agent_id);
    let calls = fixture.owners.calls.lock().unwrap();
    let keys: Vec<_> = calls
        .iter()
        .filter(|(call, ..)| *call == OwnerCall::History)
        .map(|(_, _, key, _)| key)
        .collect();
    assert_eq!(keys, [history.request_key.as_ref().unwrap(); 2]);
}

#[test]
fn causes_baseline_import_stops() {
    use ImportStep::*;
    use OwnerCall as Call;

    let fixture = Fixture::new(|_| None, None);
    fixture.start(vec![fixture.project(0, "opencode2", false)]);
    let run = fixture.run();
    let mut row = find_row(&run, "head0").clone();
    let cases = [
        (Prepare, None, "unsupported", json!({"code":"unproven_version"}), false, true,
            "This chat comes from a version of its program that CortexKit can't read yet. Nothing was created for it. After an update of CortexKit, Try again checks it again."),
        (Prepare, None, "conversion_failed", json!({"owner_message":"The converter couldn't read this chat."}), false, true,
            "The converter couldn't read this chat."),
        (Prepare, None, "conversion_timed_out", json!({"owner_message":"The conversion took too long."}), false, true,
            "The conversion took too long."),
        (Prepare, None, "not_enough_space", json!({"owner_message":"Free some space first."}), false, true,
            "Free some space first."),
        (Prepare, None, "harness_not_installed", json!({"owner_message":"Install the program first."}), false, true,
            "Install the program first."),
        (Check, None, "unknown_check_error", Value::Null, false, true,
            "The import stopped before a Fonso was created. Nothing was created for this chat, and Try again checks it again."),
        (Install, None, "prepare_mismatch", Value::Null, true, false,
            "The chat didn't match the copy checked for this import, so the import stopped. Trying again won't help."),
        (Create, None, "import_supervisor_gone", Value::Null, false, false,
            "This chat was going to join as a hire under the project's Fonso, but that Fonso was retired before the hire was created. Nothing was created for this chat. Import it again to place it under the project's current Fonso."),
        (Create, None, "persona_install_failed", Value::Null, false, true,
            "This Fonso's persona couldn't be installed, so nothing was created for this chat yet. Use Try again. If it stops here once more, check the internet connection."),
        (Create, None, "persona_install_failed", json!({"reason":"publisher_trust_required"}), false, true,
            "This Fonso's persona brings skills from a publisher that you haven't confirmed yet, so nothing was created for this chat. Install the persona on the Catalog page, where you can look at them and confirm, then use Try again."),
        (Create, None, "persona_install_failed", json!({"reason":"pick_invalid"}), false, true,
            "This Fonso's persona asks you to choose options, which an import can't show, so nothing was created for this chat. Install the persona on the Catalog page first, then use Try again."),
        (Create, None, "persona_install_failed", json!({"reason":"other_refusal"}), false, true,
            "A part of CortexKit refused this Fonso's persona, so nothing was created for this chat yet. Use Try again. If it stops here once more, update CortexKit, or install the persona on the Catalog page, which says what is wrong with it."),
        (Adopt, Some(Call::HostStart), "persona_not_ready", Value::Null, true, true,
            "This Fonso's persona isn't installed on this computer. Install it on the Packages page, then use Try again. The Fonso and the chat stay as they are."),
        (Adopt, Some(Call::HostStart), "session_moving", Value::Null, true, true,
            "This chat can't start in its new folder yet, because the program it runs in still looks for the old one. The Fonso and the chat stay as they are. After an update of CortexKit, use Try again."),
        (Adopt, Some(Call::HostStart), "invalid_params", json!({"field":"model.variant", "reason":"unsupported_model"}), true, true,
            "The chat's program can't use the chat's model here."),
        (Adopt, Some(Call::HostStart), "invalid_params", json!({"field":"plan.model.service_tier", "reason":"unsupported_tier"}), true, true,
            "The chat's program can't use the chat's model here."),
        (Adopt, Some(Call::HostStart), "invalid_params", json!({"field":"plan.model"}), true, false,
            "The import stopped after this chat's Fonso was created. The Fonso stays. To bring this chat over again, retire that Fonso, then start a new import."),
        (CodeHistory, Some(Call::CodeHistory), "invalid_params", Value::Null, true, true,
            "The import stopped while copying this chat's undo history. The Fonso stays, and Try again continues from this step without creating another Fonso."),
        (History, Some(Call::History), "list_mismatch", json!({"summary":2003}), true, true,
            "The import stopped while copying this chat's summaries. The Fonso stays, and Try again continues from this step without creating another Fonso. If it stops here once more, try again after the next update of CortexKit."),
        (Install, Some(Call::Install), "invalid_params", Value::Null, true, false,
            "The import stopped after this chat's Fonso was created. The Fonso stays. To bring this chat over again, retire that Fonso, then start a new import."),
        (Install, None, "future_code", Value::Null, true, true,
            "This chat's import stopped (future_code)."),
    ];
    let causes = [
        "import_chat_too_new",
        "import_chat_unreadable",
        "import_chat_unreadable",
        "import_not_enough_space",
        "import_program_missing",
        "import_stopped_early",
        "import_copy_changed",
        "import_main_fonso_gone",
        "import_persona_not_installed",
        "import_publisher_unconfirmed",
        "import_persona_needs_choices",
        "import_persona_refused",
        "import_persona_missing",
        "import_old_folder",
        "import_model_not_usable",
        "import_model_not_usable",
        "import_stopped_for_good",
        "import_undo_history_stopped",
        "import_summaries_stopped",
        "import_stopped_for_good",
        "import_stopped",
    ];
    assert_eq!(cases.len(), causes.len());
    for ((step, call, code, detail, created, retryable, expected), cause) in
        cases.into_iter().zip(causes)
    {
        row.step = step;
        row.agent_id = created.then(|| "agent-imported".into());
        let call = call.map(|call| call.as_str());
        let stop = policy::failure(
            &row,
            call,
            code.into(),
            detail.clone(),
            policy::disposition(call, code),
            false,
        );
        assert_eq!(stop.code, code);
        assert_eq!(stop.detail, detail);
        let actual = policy::failure_cause(&(&row).into(), &stop);
        assert_eq!(actual.code, cause, "{step:?}: {code}");
        if code == "harness_not_installed" {
            let actual = serde_json::to_value(actual).unwrap();
            assert_eq!(actual["values"]["program"], json!({"id":"opencode2"}));
        }
        assert_eq!(
            policy::failure_view(&stop),
            (expected, retryable),
            "{step:?}: {code}"
        );
    }
}

#[test]
fn retry_tag_override_requires_a_create_name_or_tag_stop() {
    use ImportStep::{Create, Install};
    for (step, code, name, refusal) in [
        (Create, "name_conflict", Some("Ada"), None),
        (Create, "invalid_name", Some("Ada"), None),
        (Create, "invalid_tag", None, None),
        (Create, "invalid_tag", Some("Ada"), Some("name_not_allowed")),
        (Create, "owner_unavailable", None, Some("tag_not_allowed")),
        (Install, "invalid_tag", None, Some("tag_not_allowed")),
    ] {
        let fixture = Fixture::new(|_| None, None);
        fixture.start(vec![fixture.project(0, "opencode2", false)]);
        let run = fixture.run();
        let head = find_row(&run, "head0");
        let mut failed = head.clone();
        failed.step = step;
        failed.state = ImportRowState::Failed;
        failed.waiting_on = None;
        failed.failure = Some(policy::failure(
            &failed,
            None,
            code.into(),
            Value::Null,
            policy::disposition(None, code),
            false,
        ));
        let now = fixture.clock.now_ms();
        assert!(matches!(
            fixture
                .store
                .advance_import_row(head, &failed, now)
                .unwrap(),
            ImportAdvance::Applied
        ));

        let retry = retry_row(&fixture.store, RUN, "head0", name, Some("Ada"), None, now).unwrap();
        if let Some(refusal) = refusal {
            assert_eq!(retry.unwrap_err().code, refusal, "{step:?}: {code}");
        } else {
            let pending = retry.unwrap_or_else(|err| panic!("{step:?}: {code}: {err:?}"));
            assert_eq!(pending.state, ImportRowState::Pending);
            assert_eq!(pending.name_override.as_deref(), name);
            assert_eq!(pending.tag_override.as_deref(), Some("Ada"));
        }
    }
}

#[tokio::test]
async fn answered_name_conflict_waits_for_head_and_install_refusal_relists_on_bump() {
    use OwnerCall::*;
    let fixture = Fixture::new(
        |req| {
            if req.call == Install && req.row.row_id == "hire0" {
                let listing = req.row.calls[ListSources.as_str()].reply.as_ref().unwrap();
                assert_eq!(listing["listing_attempt"], req.row.attempt);
                if req.row.attempt == 0 {
                    return stop("digest_mismatch", json!({"digest": "old"}));
                }
            }
            None
        },
        None,
    );
    let mut project = fixture.project(0, "opencode2", true);
    project.head.as_mut().unwrap().name = "taken".into();
    fixture.start(vec![project, fixture.project(1, "opencode2", false)]);
    let driver = fixture.driver();
    driver.run(RUN).await.unwrap();
    let run = fixture.run();
    assert_eq!(run.state, ImportRunState::Stopped);
    let head = find_row(&run, "head0");
    assert_eq!(
        head.failure.as_ref().unwrap().detail,
        json!({"holder": "agent_existing", "owner_message": "private owner text"})
    );
    assert!(!head
        .failure
        .as_ref()
        .unwrap()
        .message
        .contains("private owner text"));
    assert_eq!(find_row(&run, "hire0").waiting_on.as_deref(), Some("head0"));
    assert_eq!(find_row(&run, "head1").state, ImportRowState::Done);
    let now = || fixture.clock.now_ms();
    let head = retry_row(&fixture.store, RUN, "head0", Some("Ada"), None, None, now())
        .unwrap()
        .unwrap();
    assert_eq!(head.step, ImportStep::Check);
    assert!(!head.calls.contains_key("agent.create"));
    assert_eq!(
        find_row(&fixture.run(), "hire0").state,
        ImportRowState::Waiting
    );

    driver.run(RUN).await.unwrap();
    let run = fixture.run();
    let failed = find_row(&run, "hire0");
    assert_eq!(failed.failure.as_ref().unwrap().code, "digest_mismatch");
    assert_eq!(
        failed.failure.as_ref().unwrap().detail,
        json!({"digest": "old"})
    );
    assert!(failed.calls[ListSources.as_str()].reply.is_some());
    let hire = retry_row(&fixture.store, RUN, "hire0", None, None, None, now())
        .unwrap()
        .unwrap();
    assert_eq!(hire.attempt, 1);
    assert!(!hire.calls.contains_key(ListSources.as_str()));
    assert!(!hire.calls.contains_key(Install.as_str()));
    assert!(hire.calls[Check.as_str()].reply.is_some());
    driver.run(RUN).await.unwrap();
    assert_eq!(fixture.run().state, ImportRunState::Done);
    assert_eq!(
        fixture
            .calls("hire0")
            .into_iter()
            .filter(|c| matches!(c, ListSources | Install))
            .collect::<Vec<_>>(),
        [ListSources, Install, ListSources, Install]
    );
    let sends = fixture.relay.sends.lock().unwrap();
    let head_keys: Vec<_> = sends
        .iter()
        .filter(|(_, body)| body["project_id"] == "project-0" && body["role"] == "head")
        .map(|(_, body)| body["request_key"].as_str().unwrap())
        .collect();
    assert_eq!(
        head_keys,
        [
            "hire:import:fixture:head0:agent.create:0",
            "hire:import:fixture:head0:agent.create:1"
        ]
    );
}

#[tokio::test]
async fn stale_adopt_plan_is_composed_recorded_and_synced_again_under_the_new_attempt() {
    use OwnerCall::*;
    let fixture = Fixture::new(
        |req| {
            if req.call == SessionAdopt && req.row.attempt <= 3 {
                return stop("plan_stale", Value::Null);
            }
            None
        },
        None,
    );
    fixture.start(vec![fixture.project(0, "opencode2", false)]);
    let driver = fixture.driver();
    driver.run(RUN).await.unwrap();
    let before = fixture.run();
    let head = find_row(&before, "head0");
    let agent = head.agent_id.as_deref().unwrap();
    assert_eq!(head.failure.as_ref().unwrap().code, "plan_stale");
    assert!(head.record_committed);
    let persisted = fixture.store.runner_head_binding(agent).unwrap().unwrap();
    assert_eq!(persisted.plan_identity, "plan-head0-3");
    assert!(persisted.host_started_at_ms.is_some());
    assert!(persisted.adopted_at_ms.is_none());

    let row = retry_row(
        &fixture.store,
        RUN,
        "head0",
        None,
        None,
        None,
        fixture.clock.now_ms(),
    )
    .unwrap()
    .unwrap();
    for call in [Compose, Record, SyncBinding, HostStart, SessionAdopt] {
        assert!(!row.calls.contains_key(call.as_str()));
    }
    assert!(row.calls[FirstView.as_str()].reply.is_some());
    assert_eq!(row.attempt, 4);
    driver.run(RUN).await.unwrap();
    let after = fixture.run();
    assert_eq!(after.state, ImportRunState::Done);
    let mut expected = vec![Check, Prepare, Install, CodeHistory, History, FirstView];
    for _ in 0..5 {
        expected.extend([Compose, Record, SyncBinding, HostStart, SessionAdopt]);
    }
    expected.push(RegisterSession);
    assert_eq!(fixture.calls("head0"), expected);
    let persisted = fixture.store.runner_head_binding(agent).unwrap().unwrap();
    assert_eq!(persisted.plan_identity, "plan-head0-4");
    assert!(persisted.adopted_at_ms.is_some());
}

#[tokio::test]
async fn a_plan_that_goes_stale_once_is_composed_again_without_the_person() {
    let fixture = Fixture::new(
        |req| {
            if req.call == OwnerCall::HostStart && req.row.attempt == 0 {
                return stop("plan_stale", Value::Null);
            }
            None
        },
        None,
    );
    fixture.start(vec![fixture.project(0, "opencode2", false)]);
    fixture.driver().run(RUN).await.unwrap();
    let run = fixture.run();
    assert_eq!(run.state, ImportRunState::Done);
    let head = find_row(&run, "head0");
    assert_eq!(head.attempt, 1);
    assert_eq!(head.binding.as_ref().unwrap().plan_identity, "plan-head0-1");
}

#[tokio::test]
async fn a_chat_from_an_unproven_version_says_why_it_cannot_come() {
    let fixture = Fixture::new(
        |req| {
            if req.call == OwnerCall::Prepare {
                return stop(
                    "unsupported",
                    json!({"code": "unproven_version", "entry": null}),
                );
            }
            None
        },
        None,
    );
    fixture.start(vec![fixture.project(0, "opencode2", false)]);
    fixture.driver().run(RUN).await.unwrap();
    let failure = find_row(&fixture.run(), "head0").failure.clone().unwrap();
    assert_eq!(failure.code, "unsupported");
    assert!(failure.retryable);
    assert_eq!(
        failure.message,
        "This chat comes from a version of its program that CortexKit can't read yet. Nothing was created for it. After an update of CortexKit, Try again checks it again."
    );
}

#[tokio::test(start_paused = true)]
async fn a_long_conversion_is_waited_for_and_its_refusal_is_shown_in_the_owners_words() {
    let asked = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = asked.clone();
    let fixture = Fixture::new(
        move |req| {
            if req.call != OwnerCall::Prepare {
                return None;
            }
            // 17 minutes of "running" are longer than the limit of every other step.
            if count.fetch_add(1, std::sync::atomic::Ordering::SeqCst) < 17 {
                return Some(OwnerOutcome::Retry {
                    code: "running".into(),
                    retry_after: Some(Duration::from_secs(60)),
                    progress: None,
                });
            }
            stop(
                "not_enough_space",
                json!({"needed_bytes": 9, "available_bytes": 1,
                    "owner_message": "This chat needs more free space on the disk."}),
            )
        },
        None,
    );
    fixture.start(vec![fixture.project(0, "opencode2", false)]);
    fixture.driver().run(RUN).await.unwrap();
    let failure = find_row(&fixture.run(), "head0").failure.clone().unwrap();
    assert_eq!(failure.code, "not_enough_space");
    assert!(failure.retryable);
    assert_eq!(
        failure.message,
        "This chat needs more free space on the disk."
    );
    assert_eq!(asked.load(std::sync::atomic::Ordering::SeqCst), 18);
}

#[tokio::test]
async fn magic_context_stop_is_final_and_keeps_owner_detail_separate_from_created_agent() {
    let fixture = Fixture::new(
        |req| {
            if req.call == OwnerCall::History && req.row.row_id == "head0" {
                return stop("checkpoint_mismatch", json!({"agentId": "agent_other"}));
            }
            None
        },
        None,
    );
    fixture.start(vec![fixture.project(0, "opencode2", false)]);
    fixture.driver().run(RUN).await.unwrap();
    let run = fixture.run();
    let head = find_row(&run, "head0");
    let failure = head.failure.as_ref().unwrap();
    assert_eq!(head.step, ImportStep::History);
    assert_ne!(head.agent_id.as_deref().unwrap(), "agent_other");
    assert_eq!(failure.detail, json!({"agentId": "agent_other"}));
    assert!(!failure.retryable);
    assert!(failure
        .message
        .contains("retire that Fonso, then start a new import"));
    assert_eq!(
        fixture.notice(1).unwrap(),
        "The chat couldn’t be brought over. See in the import what stopped it."
    );
    assert_eq!(
        retry_row(
            &fixture.store,
            RUN,
            "head0",
            None,
            None,
            None,
            fixture.clock.now_ms()
        )
        .unwrap()
        .unwrap_err()
        .code,
        "row_not_retryable"
    );
}

// A project whose knowledge import is refused for good blocks its chats. The
// end notice counts chats ("Ready" only counts chat rows), so one refused
// project with one chat is one chat that can't be imported, not two.
#[tokio::test]
async fn end_notice_counts_a_refused_project_row_as_a_chat() {
    let fixture = Fixture::new(
        |req| {
            if req.call == OwnerCall::Knowledge {
                return stop("not_found", Value::Null);
            }
            None
        },
        None,
    );
    fixture.start(vec![fixture.project(0, "opencode2", false)]);
    fixture.driver().run(RUN).await.unwrap();
    let run = fixture.run();
    assert_eq!(run.state, ImportRunState::Stopped);
    assert!(
        !find_row(&run, "project0")
            .failure
            .as_ref()
            .unwrap()
            .retryable
    );
    assert_eq!(
        run.rows.iter().filter(|row| row.role.is_some()).count(),
        1,
        "the import picked one chat"
    );
    assert_eq!(
        fixture.notice(1).unwrap(),
        "The chat couldn’t be brought over. See in the import what stopped it."
    );
}

// After Try again resumes a stopped import and it finishes, the first end
// notice ("Import stopped") no longer describes the import. It should not
// stay open beside the new one.
#[tokio::test]
async fn a_retried_import_leaves_its_first_end_notice_open() {
    let recovered = Arc::new(AtomicBool::new(false));
    let owner = recovered.clone();
    let fixture = Fixture::new(
        move |req| {
            if req.call == OwnerCall::Knowledge && !owner.load(Ordering::SeqCst) {
                return stop("store_unavailable", Value::Null);
            }
            None
        },
        None,
    );
    fixture.start(vec![fixture.project(0, "opencode2", false)]);
    let driver = fixture.driver();
    driver.run(RUN).await.unwrap();
    assert_eq!(fixture.run().state, ImportRunState::Stopped);
    assert_eq!(
        fixture.notice(1).unwrap(),
        "The chat couldn’t be brought over. See in the import what stopped it, and try again."
    );

    recovered.store(true, Ordering::SeqCst);
    retry_row(
        &fixture.store,
        RUN,
        "project0",
        None,
        None,
        None,
        fixture.clock.now_ms(),
    )
    .unwrap()
    .unwrap();
    driver.run(RUN).await.unwrap();
    assert_eq!(fixture.run().state, ImportRunState::Done);
    assert_eq!(
        fixture.notice(2).unwrap(),
        "The chat is here. A long chat can take a few minutes to show all its messages."
    );
    let first = fixture
        .store
        .get_user_notice_by_key("system", "system", &format!("import:{RUN}:end:1"))
        .unwrap()
        .unwrap();
    assert!(
        first.resolved_at.is_some(),
        "the first end notice is still {:?} and unresolved: {:?}",
        first.state,
        first.title
    );
}

// Retirement during host start prevents the import from recording the reply.
// Replaying that call after restart cannot revive the binding or free the slot.
#[tokio::test]
async fn a_head_deleted_during_host_start_leaves_the_import_running_undriven() {
    let relay_slot: Arc<Mutex<Option<Arc<RelayFake>>>> = Arc::default();
    let retired = Arc::new(AtomicBool::new(false));
    let (slot, once) = (relay_slot.clone(), retired.clone());
    let fixture = Fixture::new(
        move |req| {
            if req.call == OwnerCall::HostStart && !once.swap(true, Ordering::SeqCst) {
                let relay = slot.lock().unwrap().clone().unwrap();
                let agent_id = req.row.agent_id.clone().unwrap();
                let mut snapshot = relay.snapshot.lock().unwrap();
                snapshot.generation += 1;
                let agent = snapshot
                    .agents
                    .iter_mut()
                    .find(|agent| agent.agent_id == agent_id)
                    .unwrap();
                agent.status = "retired".into();
                agent.terminal_at_ms = Some(2);
                for claim in snapshot
                    .claims
                    .iter_mut()
                    .filter(|claim| claim.agent_id == agent_id)
                {
                    claim.released_at_ms = Some(2);
                }
                relay.apply_snapshot(&snapshot);
            }
            None
        },
        None,
    );
    *relay_slot.lock().unwrap() = Some(fixture.relay.clone());
    fixture.start(vec![fixture.project(0, "opencode2", false)]);
    let result = fixture.driver().run(RUN).await;
    assert!(retired.load(Ordering::SeqCst), "the host start was reached");
    // A module restart drives the running import again from its checkpoint.
    let after_restart = fixture.driver().run(RUN).await;
    let run = fixture.run();
    let head = find_row(&run, "head0");
    let retry = retry_row(
        &fixture.store,
        RUN,
        "head0",
        None,
        None,
        None,
        fixture.clock.now_ms(),
    )
    .unwrap()
    .err()
    .map(|refusal| refusal.code);
    assert_ne!(
        run.state,
        ImportRunState::Running,
        "driver returned {result:?}, then {after_restart:?} when driven again; head row is {:?} at {:?} with failure {:?}; Try again answers {retry:?}",
        head.state,
        head.step,
        head.failure,
    );
    result.unwrap();
    after_restart.unwrap();
    assert_eq!(run.state, ImportRunState::Stopped);
    assert_eq!(head.state, ImportRowState::Failed);
    assert_eq!(
        head.failure.as_ref().unwrap().code,
        "runner_head_binding_changed"
    );
    assert_eq!(retry.as_deref(), Some("row_not_retryable"));
}

#[tokio::test(start_paused = true)]
async fn a_store_error_saving_host_start_resumes_from_its_attempt_mark() {
    static DENIED: AtomicUsize = AtomicUsize::new(0);
    let store_slot = Arc::new(Mutex::new(Weak::<AlfonsoCoreStore>::new()));
    let started = Arc::new(Notify::new());
    let (slot, notify) = (store_slot.clone(), started.clone());
    let fixture = Fixture::new(
        move |req| {
            if req.call == OwnerCall::HostStart && !req.is_resend {
                slot.lock()
                    .unwrap()
                    .upgrade()
                    .unwrap()
                    .deny_sql_table_read("runner_head_binding", &DENIED);
                notify.notify_one();
            }
            None
        },
        None,
    );
    *store_slot.lock().unwrap() = Arc::downgrade(&fixture.store);
    fixture.start(vec![fixture.project(0, "opencode2", false)]);
    let driver = fixture.driver();
    let driving = driver.run(RUN);
    tokio::pin!(driving);
    tokio::select! {
        biased;
        result = &mut driving => panic!("the driver exited on a recoverable store error: {result:?}"),
        () = started.notified() => (),
    }
    assert!(
        DENIED.load(Ordering::SeqCst) > 0,
        "the store fault did not fire"
    );
    let interrupted = fixture.run();
    let head = find_row(&interrupted, "head0");
    assert_eq!(head.state, ImportRowState::Running);
    assert!(head.calls[OwnerCall::HostStart.as_str()].reply.is_none());

    fixture.store.clear_sql_fault();
    driving.await.unwrap();
    assert_eq!(fixture.run().state, ImportRunState::Done);
    let calls = fixture.owners.calls.lock().unwrap();
    let host_starts: Vec<_> = calls
        .iter()
        .filter(|(call, ..)| *call == OwnerCall::HostStart)
        .collect();
    assert_eq!(host_starts.len(), 2);
    assert_eq!(host_starts[0].2, host_starts[1].2);
    assert!(!host_starts[0].3);
    assert!(host_starts[1].3);
}
