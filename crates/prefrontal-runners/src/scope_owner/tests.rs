include!("../scope_owner_registration_tests.rs");
mod apply_baseline;
#[cfg(any(test, feature = "test-support"))]
#[cfg_attr(not(test), allow(dead_code, unused_imports))]
pub mod daemon_registration;
#[cfg(test)]
mod deploy_upgrades;
#[cfg(test)]
mod head_worker_records;
#[cfg(test)]
pub(crate) mod quick_sessions;
mod rich_ui_vectors;
#[cfg(test)]
mod switch_carriers;
#[cfg(test)]
mod sync_cost;
#[cfg(test)]
mod wait_boot;
#[cfg(test)]
mod workdir_cache;
use super::*;
use std::collections::VecDeque;
use std::path::PathBuf;

#[cfg(test)]
use prefrontal_core::manager::store::FinalizeDisposition;
use prefrontal_core::manager::store::ManagerTaskStore;
#[cfg(test)]
use prefrontal_core::manager::store::TaskStateUpdate;
use prefrontal_core::manager::task_record::RecordTaskInput;
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

/// The owner's logged-once marks follow the scopes and runs they are
/// about, so they don't grow with every scope that ever lived.
#[cfg(test)]
#[test]
fn logged_once_marks_are_forgotten_with_their_scope_or_run() {
    let mut state = OwnerState::default();
    state
        .logged_unbuildable_runs
        .extend(["run-a".to_owned(), "run-b".to_owned()]);
    state.forget_unbuildable_logs_except(&["run-b".to_owned()]);
    assert_eq!(
        state.logged_unbuildable_runs,
        HashSet::from(["run-b".to_owned()])
    );
    state.rich_ui_logged.extend([
        "runner:scope-a".to_owned(),
        "limit:scope-a".to_owned(),
        "limit:run:gone".to_owned(),
    ]);
    state.forget_rich_ui_logs_except(["scope-a"]);
    assert_eq!(
        state.rich_ui_logged,
        HashSet::from(["runner:scope-a".to_owned(), "limit:scope-a".to_owned()])
    );
}

/// A waiter starts the pass it needs and, if that one is deferred, exactly
/// one more; after that it waits for the loop's own interval while the
/// daemon keeps deferring, instead of starting passes back to back for
/// its whole bound.
#[cfg(test)]
#[tokio::test]
async fn a_waiter_stops_starting_passes_once_its_own_was_deferred() {
    let (sender, view) = watch::channel(SyncedView::default());
    let (waiter, pokes) = spawn_waiter(view);
    settle().await;
    assert_eq!(pokes.load(std::sync::atomic::Ordering::SeqCst), 1);
    // The pass running at the call, then the waiter's own, both deferred:
    // one poke for its own pass, one more for the single retry.
    for _ in 0..2 {
        complete_pass(&sender, LastSyncOutcome::Deferred);
        settle().await;
    }
    assert_eq!(pokes.load(std::sync::atomic::Ordering::SeqCst), 3);
    // The retry is deferred too; later passes come at the loop's
    // interval, and none is started.
    for _ in 0..5 {
        complete_pass(&sender, LastSyncOutcome::Deferred);
        settle().await;
    }
    assert_eq!(pokes.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert!(!waiter.is_finished());
    complete_pass(&sender, LastSyncOutcome::Accepted);
    waiter.await.unwrap().unwrap();
}

/// A one-off deferral of the waiter's own pass is rescued by the one
/// extra pass it starts, without waiting for the loop's interval.
#[cfg(test)]
#[tokio::test]
async fn a_waiter_whose_pass_was_deferred_once_completes_on_the_pass_it_starts() {
    let (sender, view) = watch::channel(SyncedView::default());
    let (waiter, pokes) = spawn_waiter(view);
    settle().await;
    complete_pass(&sender, LastSyncOutcome::Accepted);
    settle().await;
    // The waiter's own pass is deferred; it starts one more.
    complete_pass(&sender, LastSyncOutcome::Deferred);
    settle().await;
    assert_eq!(pokes.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert!(!waiter.is_finished());
    // The pass it started is accepted, and the wait completes.
    complete_pass(&sender, LastSyncOutcome::Accepted);
    tokio::time::timeout(std::time::Duration::from_secs(1), waiter)
        .await
        .expect("the wait completes on the extra pass")
        .unwrap()
        .unwrap();
    assert_eq!(pokes.load(std::sync::atomic::Ordering::SeqCst), 3);
}

#[cfg(test)]
fn spawn_waiter(
    view: watch::Receiver<SyncedView>,
) -> (
    tokio::task::JoinHandle<Result<(), ScopeWaitError>>,
    Arc<std::sync::atomic::AtomicUsize>,
) {
    let pokes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = pokes.clone();
    let waiter = tokio::spawn(wait_next_pass(view, move || {
        counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }));
    (waiter, pokes)
}

/// One sync pass completing with `outcome`, as the sync loop records it.
#[cfg(test)]
fn complete_pass(sender: &watch::Sender<SyncedView>, outcome: LastSyncOutcome) {
    sender.send_modify(|view| {
        view.passes += 1;
        view.last_sync_outcome = outcome;
    });
}

/// Let a spawned waiter react to the latest view change.
#[cfg(test)]
async fn settle() {
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
}
use serde_json::{json, Value};

pub const CORE: &str = prefrontal_core::MODULE_ID;
pub const WINDOW: i64 = UNSETTLED_WORKER_SCOPE_IDLE_MS;
const MACHINE: &str = "machine-scope-owner-test";

#[cfg(test)]
#[tokio::test]
async fn describe_agent_refuses_removed_heads() {
    let fixture = Fixture::new("describe-removed-head");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture
        .store()
        .reconcile_session_scopes(5, UNSETTLED_WORKER_SCOPE_IDLE_MS)
        .unwrap();
    fixture.sql(
        "UPDATE session_scope SET removed_at=99 WHERE agent_id=?1",
        &["agent_head"],
    );
    let error = describe_agent::describe_agent(fixture.store(), json!({"agent_id": "agent_head"}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "not_found");
}

#[derive(Default)]
pub struct FakePort {
    replies: Mutex<VecDeque<Result<AcceptedSync, ScopeCallError>>>,
    calls: Mutex<Vec<(u64, Vec<ScopeRecord>)>>,
    pub catalog: Mutex<Option<Result<Vec<Value>, String>>>,
}

impl FakePort {
    #[cfg(test)]
    fn reply(self, reply: Result<AcceptedSync, ScopeCallError>) -> Self {
        self.replies.lock().unwrap().push_back(reply);
        self
    }
    pub fn calls(&self) -> Vec<(u64, Vec<ScopeRecord>)> {
        self.calls.lock().unwrap().clone()
    }
}

fn accept_all(generation: u64, scopes: &[ScopeRecord]) -> AcceptedSync {
    AcceptedSync {
        generation,
        results: scopes
            .iter()
            .map(|scope| ScopeRecordResult {
                scope_ref: scope.scope_ref.clone(),
                scope_epoch: scope.scope_epoch,
                outcome: ScopeRecordOutcome::Created,
                code: None,
                message: None,
                version: Some(1),
                parent_state: None,
            })
            .collect(),
        ended: Vec::new(),
    }
}

#[cfg(test)]
#[tokio::test]
async fn ended_seat_permission_is_retired_in_the_scope_sync_that_observes_its_end() {
    use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};
    let fixture = Fixture::new("seat-permission-end");
    fixture.sql("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,attempt_session,bound_session,created_at,updated_at)
            VALUES('44444444444444444444444444444444','worker',1,'broca','ended-attempt','ended-attempt',1,1)",&[]);
    let input:RecordAskInput=serde_json::from_value(json!({"requestID":"acc_seat_sync","recipientKind":"parent_session","askerSessionID":"ended-attempt","parentSessionID":"head","question":"May the seat read?","blocking":true,"askedAt":1})).unwrap();
    let body=json!({"elicitation_id":"acc_seat_sync","purpose":"head_ask","asker":{"scope_ref":"44444444444444444444444444444444","scope_epoch":1}}).to_string();
    fixture
        .store()
        .record_tool_permission_notice(
            "acc_seat_sync",
            "head_ask",
            &body,
            Some(&input),
            None,
            &[("44444444444444444444444444444444", 1)],
            1,
        )
        .unwrap();
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);
    assert!(matches!(owner.sync_once(5).await, SyncOutcome::Sent { .. }));
    assert!(fixture
        .store()
        .session_scope_for_ref("44444444444444444444444444444444")
        .unwrap()
        .unwrap()
        .removed_at
        .is_some());
    assert!(AskStore::get(fixture.store().as_ref(), "acc_seat_sync")
        .unwrap()
        .unwrap()
        .canceled_at
        .is_some());
    assert_eq!(
        fixture
            .store()
            .pending_seat_permission_withdrawals()
            .unwrap(),
        vec!["acc_seat_sync"]
    );
    assert!(port.calls().iter().all(|(_, scopes)| scopes
        .iter()
        .all(|s| s.scope_ref != "44444444444444444444444444444444")));
}

#[async_trait]
impl ScopeSyncPort for Arc<FakePort> {
    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<ScopeRecord>,
    ) -> Result<AcceptedSync, ScopeCallError> {
        self.calls
            .lock()
            .unwrap()
            .push((generation, scopes.clone()));
        let queued = self.replies.lock().unwrap().pop_front();
        queued.unwrap_or_else(|| Ok(accept_all(generation, &scopes)))
    }
}

#[async_trait]
impl FlowCatalogPort for FakePort {
    async fn flow_catalog(&self) -> Result<Vec<Value>, String> {
        // An empty catalog names no extra carriers for session scopes.
        self.catalog
            .lock()
            .unwrap()
            .clone()
            .unwrap_or_else(|| Ok(Vec::new()))
    }
}

fn refused(code: &str) -> Result<AcceptedSync, ScopeCallError> {
    Err(ScopeCallError::Refused {
        code: code.to_owned(),
        message: "test".to_owned(),
        detail: None,
    })
}

pub struct Fixture {
    pub scratch: ScratchDir,
    store: Option<Arc<AlfonsoCoreStore>>,
    coordinator: Arc<PublicationCoordinator>,
}

impl Fixture {
    pub fn new(label: &str) -> Self {
        let mut fixture = Self {
            scratch: ScratchDir::new(&format!("prefrontal-scope-owner-{label}")),
            store: None,
            coordinator: Arc::new(PublicationCoordinator::default()),
        };
        fixture.reopen();
        fixture.sql(
            "INSERT OR IGNORE INTO machine_binding(machine_id,binding_kind,pairing_state)
                 VALUES (?1,'local','local')",
            &[MACHINE],
        );
        fixture
    }

    pub fn path(&self) -> PathBuf {
        self.scratch.path().join("core.sqlite")
    }

    /// Close and reopen the store file, as a core restart does.
    fn reopen(&mut self) {
        self.store = None;
        self.store = Some(Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                prefrontal_core::MODULE_ID,
                self.path().to_string_lossy(),
            ))
            .unwrap(),
        ));
    }

    pub fn store(&self) -> &Arc<AlfonsoCoreStore> {
        self.store.as_ref().unwrap()
    }

    fn sql(&self, statement: &str, values: &[&str]) {
        rusqlite::Connection::open(self.path())
            .unwrap()
            .execute(statement, rusqlite::params_from_iter(values.iter()))
            .unwrap();
    }

    pub fn add_head(&self, agent_id: &str, harness: &str, session: &str) {
        let address = match harness {
            "broca" => json!({"version": 1, "lineage": session}),
            _ => json!({"version": 1, "server": "srv", "session": session}),
        }
        .to_string();
        self.sql(
            "INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,
                   residence_harness,residence_address_json,residence_epoch,residence_state,
                   created_at_ms,updated_at_ms)
                 VALUES (?1,?1,'t','head',?1,?2,?3,?4,0,'live',1,1)",
            &[agent_id, MACHINE, harness, &address],
        );
    }

    #[cfg(test)]
    fn move_head(&self, agent_id: &str, session: &str) {
        let address = json!({"version": 1, "server": "srv", "session": session}).to_string();
        self.sql(
            "UPDATE agent SET residence_address_json=?2 WHERE agent_id=?1",
            &[agent_id, &address],
        );
    }

    pub fn launch(&self, task_id: &str, parent_session: &str, substrate: Option<&str>) {
        self.store()
            .record_task(
                &RecordTaskInput {
                    background_task_id: task_id.into(),
                    parent_session_id: Some(parent_session.into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    substrate: substrate.map(str::to_owned),
                    ..Default::default()
                },
                10,
            )
            .unwrap();
    }

    #[cfg(test)]
    fn terminalize(&self, task_id: &str, state: &str) {
        let version = self.store().get_task(task_id).unwrap().unwrap().row_version;
        self.store()
            .terminalize_with_intents(
                task_id,
                &TaskStateUpdate {
                    task_state: Some(state.into()),
                    status_snapshot: Some(state.into()),
                    ..Default::default()
                },
                version,
                &[],
                false,
                false,
                30,
            )
            .unwrap();
    }

    pub fn owner(&self, port: &Arc<FakePort>) -> ScopeOwner<Arc<FakePort>> {
        let mut owner = ScopeOwner::new(Arc::clone(self.store()), Arc::clone(port), CORE)
            .with_flow_catalog_port(port.clone());
        // Existing fixtures supply historical timestamps, not the wall clock.
        owner.clock = Arc::new(|timestamp| timestamp);
        owner.coordinator = self.coordinator.clone();
        owner
    }

    pub fn task_ref(&self, task_id: &str) -> String {
        self.store()
            .session_scope_for_task(task_id)
            .unwrap()
            .unwrap()
            .scope_ref
    }
}

pub fn logged(lines: &Arc<Mutex<Vec<String>>>) -> impl Fn(&str) + Send + Sync + 'static {
    let lines = Arc::clone(lines);
    move |line: &str| lines.lock().unwrap().push(line.to_owned())
}

#[cfg(test)]
fn sent_refs(records: &[ScopeRecord]) -> Vec<String> {
    records
        .iter()
        .map(|record| record.scope_ref.clone())
        .collect()
}

#[derive(Default)]
struct Pause {
    entered: Notify,
    resume: Notify,
}

impl Pause {
    async fn stop(&self) {
        self.entered.notify_one();
        self.resume.notified().await;
    }
    #[cfg(test)]
    async fn reached(&self) {
        tokio::time::timeout(Duration::from_secs(2), self.entered.notified())
            .await
            .unwrap();
    }
    #[cfg(test)]
    fn release(&self) {
        self.resume.notify_one();
    }
}

#[derive(Default)]
struct DaemonSet {
    generation: u64,
    scopes: HashMap<String, ScopeRecord>,
    results: Vec<ScopeRecordResult>,
}

struct CoexistingPort {
    coordinator: Arc<PublicationCoordinator>,
    daemon: Arc<Mutex<DaemonSet>>,
    syncs: Mutex<Vec<(u64, Vec<ScopeRecord>)>>,
    applies: Mutex<Vec<(u64, RunScopeChange)>>,
    sync_pause: Mutex<Option<Arc<Pause>>>,
    sync_reply_pause: Mutex<Option<Arc<Pause>>>,
    apply_pause: Mutex<Option<Arc<Pause>>>,
    apply_reply_pause: Mutex<Option<Arc<Pause>>>,
    apply_error: Mutex<Option<ScopeCallError>>,
    also_end_on_apply: Mutex<Option<ScopeEnded>>,
    /// Errors answered to the next applies, in order, one per call.
    apply_errors: Mutex<Vec<ScopeCallError>>,
    stale_syncs: std::sync::atomic::AtomicUsize,
    stale_apply: std::sync::atomic::AtomicBool,
    /// Like the daemon: refuse scope.apply with `scope_sync_required`
    /// until a full scope.sync has been accepted on this connection.
    require_sync_before_apply: std::sync::atomic::AtomicBool,
    sync_accepted: std::sync::atomic::AtomicBool,
}

impl CoexistingPort {
    #[cfg(test)]
    fn new(fixture: &Fixture) -> Arc<Self> {
        Arc::new(Self {
            coordinator: fixture.coordinator.clone(),
            daemon: Arc::new(Mutex::new(DaemonSet::default())),
            syncs: Mutex::new(Vec::new()),
            applies: Mutex::new(Vec::new()),
            sync_pause: Mutex::new(None),
            sync_reply_pause: Mutex::new(None),
            apply_pause: Mutex::new(None),
            apply_reply_pause: Mutex::new(None),
            apply_error: Mutex::new(None),
            also_end_on_apply: Mutex::new(None),
            apply_errors: Mutex::new(Vec::new()),
            stale_syncs: std::sync::atomic::AtomicUsize::new(0),
            stale_apply: std::sync::atomic::AtomicBool::new(false),
            require_sync_before_apply: std::sync::atomic::AtomicBool::new(false),
            sync_accepted: std::sync::atomic::AtomicBool::new(false),
        })
    }
    #[cfg(test)]
    fn owner(self: &Arc<Self>, fixture: &Fixture) -> ScopeOwner<Arc<Self>> {
        let mut owner = ScopeOwner::new(fixture.store().clone(), self.clone(), CORE)
            .with_scope_apply_supported(true);
        owner.coordinator = fixture.coordinator.clone();
        owner.clock = Arc::new(|timestamp| timestamp);
        owner
    }
}

#[async_trait]
impl ScopeSyncPort for Arc<CoexistingPort> {
    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<ScopeRecord>,
    ) -> Result<AcceptedSync, ScopeCallError> {
        assert!(
            self.coordinator.publication.try_lock().is_ok(),
            "sync RPC held the publication lock"
        );
        self.syncs
            .lock()
            .unwrap()
            .push((generation, scopes.clone()));
        let pause = self.sync_pause.lock().unwrap().take();
        if let Some(pause) = pause {
            pause.stop().await;
        }
        let reply = {
            let mut daemon = self.daemon.lock().unwrap();
            if generation <= daemon.generation {
                self.stale_syncs
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                return refused(SCOPE_SYNC_STALE);
            }
            let results: Vec<_> = scopes
                .iter()
                .map(|scope| ScopeRecordResult {
                    scope_ref: scope.scope_ref.clone(),
                    scope_epoch: scope.scope_epoch,
                    outcome: if daemon
                        .scopes
                        .get(&scope.scope_ref)
                        .is_some_and(|existing| existing != scope)
                    {
                        ScopeRecordOutcome::Updated
                    } else {
                        ScopeRecordOutcome::Created
                    },
                    code: None,
                    message: None,
                    version: Some(1),
                    parent_state: None,
                })
                .collect();
            daemon.generation = generation;
            daemon.scopes = scopes
                .iter()
                .map(|scope| (scope.scope_ref.clone(), scope.clone()))
                .collect();
            daemon.results = results.clone();
            self.sync_accepted
                .store(true, std::sync::atomic::Ordering::SeqCst);
            AcceptedSync {
                generation,
                results,
                ended: Vec::new(),
            }
        };
        let pause = self.sync_reply_pause.lock().unwrap().take();
        if let Some(pause) = pause {
            pause.stop().await;
        }
        Ok(reply)
    }

    async fn scope_apply(
        &self,
        generation: u64,
        change: RunScopeChange,
    ) -> Result<AcceptedApply, ScopeCallError> {
        assert!(
            self.coordinator.publication.try_lock().is_err(),
            "apply RPC lacked the publication lock"
        );
        self.applies
            .lock()
            .unwrap()
            .push((generation, change.clone()));
        let pause = self.apply_pause.lock().unwrap().take();
        if let Some(pause) = pause {
            pause.stop().await;
        }
        if let Some(error) = self.apply_error.lock().unwrap().take() {
            return Err(error);
        }
        {
            let mut queued = self.apply_errors.lock().unwrap();
            if !queued.is_empty() {
                return Err(queued.remove(0));
            }
        }
        if self
            .require_sync_before_apply
            .load(std::sync::atomic::Ordering::SeqCst)
            && !self.sync_accepted.load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(ScopeCallError::Refused {
                code: "scope_sync_required".into(),
                message: "scope.apply requires a full scope.sync on this authority connection"
                    .into(),
                detail: None,
            });
        }
        if self
            .stale_apply
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(ScopeCallError::Refused {
                code: SCOPE_SYNC_STALE.into(),
                message: "injected stale apply".into(),
                detail: None,
            });
        }
        let reply = {
            let mut daemon = self.daemon.lock().unwrap();
            if generation <= daemon.generation {
                return Err(ScopeCallError::Refused {
                    code: SCOPE_SYNC_STALE.into(),
                    message: "stale apply".into(),
                    detail: None,
                });
            }
            daemon.generation = generation;
            self.apply_to_daemon(&mut daemon, generation, change)
        };
        let pause = self.apply_reply_pause.lock().unwrap().take();
        if let Some(pause) = pause {
            pause.stop().await;
        }
        Ok(reply)
    }
}

#[cfg(test)]
struct PausedWithdrawal(Arc<Pause>);
#[cfg(test)]
#[async_trait]
impl crate::relay_custody::RelayWithdrawPort for PausedWithdrawal {
    async fn withdraw(
        &self,
        _: &prefrontal_core_store::relay_record::RelayRecord,
    ) -> Result<Value, subc_protocol::ErrorBody> {
        self.0.stop().await;
        Ok(json!({"answer":"unknown_call"}))
    }
}

#[cfg(test)]
fn pending_withdrawal(fixture: &Fixture) -> Arc<Pause> {
    fixture.store().begin_relay("plexus", "web_search",
            &prefrontal_core_store::relay_record::RelayContext {
                session: "ended-session".into(), harness: "opencode".into(),
                project_root: "/project".into(),
                project_id: None, facts: Value::Null, origin: None,
                scope: Some(json!({"owner":{"kind":"reserved","module_id":CORE},"ref":"ended","scope_epoch":1})),
            }, &json!({"name":"web_search","arguments":{"query":"q"}}), 1).unwrap();
    Arc::new(Pause::default())
}

#[cfg(test)]
fn insert_run(fixture: &Fixture, id: &str, expiry: i64) -> OwnedRunScope {
    use prefrontal_core_store::run_scope::NewOwnedRunScope;
    fixture
        .store()
        .reconcile_session_scopes(1_000, WINDOW)
        .unwrap();
    let head = fixture
        .store()
        .session_scope_for_agent("agent_head")
        .unwrap();
    fixture
        .store()
        .insert_owned_run_scope(&NewOwnedRunScope {
            run_id: id.into(),
            outer_call_key: None,
            owner: prefrontal_core_store::run_scope::RunScopeOwner::Head("agent_head".into()),
            invoking_ref: head
                .as_ref()
                .map_or_else(|| "ses_head".into(), |head| head.scope_ref.clone()),
            invoking_epoch: head.as_ref().map_or(1, |head| head.scope_epoch),
            expires_at_ms: expiry,
            catalog_json: json!([
                {"tool":"read","module":"reader-a","op":"read"},
                {"tool":"grep","module":"reader-a","op":"grep"},
                {"tool":"glob","module":"reader-b","op":"glob"}
            ])
            .to_string(),
        })
        .unwrap()
        .row
}

#[cfg(test)]
async fn open_run(owner: &ScopeOwner<Arc<CoexistingPort>>, run: &OwnedRunScope, now: i64) -> u64 {
    let _publication = owner.coordinator.lock().await;
    let generation = owner.next_generation(now);
    owner
        .apply_run_scope(
            generation,
            RunScopeChange::Open(run_scope_record(run).unwrap()),
        )
        .await
        .unwrap();
    assert!(owner.store.start_run_scope(&run.run_id).unwrap());
    generation
}

#[cfg(test)]
async fn end_run(owner: &ScopeOwner<Arc<CoexistingPort>>, run: &OwnedRunScope, now: i64) -> u64 {
    let _publication = owner.coordinator.lock().await;
    assert!(owner.store.end_run_scope(&run.run_id).unwrap());
    let generation = owner.next_generation(now);
    owner
        .apply_run_scope(
            generation,
            RunScopeChange::End(ScopeEnd::new(run.scope_ref.clone(), 1)),
        )
        .await
        .unwrap();
    owner.store.settle_run_scope_end(&run.run_id).unwrap();
    generation
}

#[cfg(test)]
#[tokio::test]
async fn a_corrupt_running_row_is_logged_once_and_exposed_without_stalling_sessions() {
    let fixture = Fixture::new("corrupt-run-isolated");
    fixture.add_head("agent_head", "opencode", "ses_head");
    let run = insert_run(&fixture, "bad-running-row", 331_000);
    fixture.sql(
        "UPDATE codemode_run_scope SET catalog_json='{}' WHERE run_id=?1",
        &[&run.run_id],
    );
    fixture.store().start_run_scope(&run.run_id).unwrap();
    let port = Arc::new(FakePort::default());
    let lines = Arc::new(Mutex::new(Vec::new()));
    let owner = fixture
        .owner(&port)
        .with_scope_apply_supported(true)
        .with_log(logged(&lines));
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { scopes: 1, .. }
    ));
    let records = port.calls()[0].1.clone();
    assert!(records
        .iter()
        .any(
            |record| record.attributes.agent_id.as_deref() == Some("agent_head")
                && record.attributes.flow_id.is_none()
        ));
    assert!(records
        .iter()
        .all(|record| record.attributes.run_id.is_none()));
    assert_eq!(
        owner.synced_view().borrow().unbuildable_runs,
        vec![run.run_id.clone()]
    );
    assert_eq!(owner.sync_once(1_001).await, SyncOutcome::Unchanged);
    let warnings: Vec<_> = lines
        .lock()
        .unwrap()
        .iter()
        .filter(|line| line.contains("skipped unbuildable running codemode run"))
        .cloned()
        .collect();
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].contains(&run.run_id));
    assert!(owner.synced_view().borrow().run_scopes_ready());
    assert_eq!(
        fixture
            .store()
            .owned_run_scope(&run.run_id)
            .unwrap()
            .unwrap()
            .lifecycle,
        prefrontal_core_store::run_scope::RunScopeLifecycle::Running
    );
    fixture.store().end_run_scope(&run.run_id).unwrap();
    // The daemon never accepted this corrupt scope, so it has no live
    // authorization record that requires an explicit end.
    fixture.store().settle_run_scope_end(&run.run_id).unwrap();
    assert_eq!(owner.sync_once(1_002).await, SyncOutcome::Unchanged);
    assert!(owner.synced_view().borrow().unbuildable_runs.is_empty());
}

#[cfg(test)]
#[tokio::test]
async fn external_stale_refusals_still_defer_after_the_retry_bound() {
    let fixture = Fixture::new("external-stale-bound");
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);
    owner.sync_once(1_000).await;
    fixture.add_head("agent_head", "opencode", "ses_head");
    port.replies
        .lock()
        .unwrap()
        .extend((0..4).map(|_| refused(SCOPE_SYNC_STALE)));
    assert!(
        matches!(owner.sync_once(1_001).await, SyncOutcome::Deferred(reason)
            if reason.contains("4 times"))
    );
    assert_eq!(port.calls().len(), 5);
    assert_eq!(
        owner.synced_view().borrow().last_sync_outcome,
        LastSyncOutcome::Deferred
    );
}

// Pin the unchanged session envelope and the protocol 0.33.2 identity
// additions to versioned flow records. The session still includes the AFT,
// Cerebellum and Entorhinal carriers for their Cingulate consent cards.
// Keep expected bytes independent of the serializer so run-only fields
// cannot silently leak onto either kind of scope.
#[cfg(test)]
#[tokio::test]
async fn head_bind_proof_hash_is_emitted_only_for_advertised_readers_and_logs_are_redacted() {
    for supported in [false, true] {
        let fixture = Fixture::new("bind-proof-readers");
        fixture.add_head("agent_head", "opencode", "ses_head");
        let seed_port = Arc::new(FakePort::default());
        fixture.owner(&seed_port).sync_once(10).await;
        fixture.sql(&format!("UPDATE session_scope SET scope_epoch=scope_epoch+1, bind_proof_sha256='{PROOF_SHA256}' WHERE agent_id='agent_head'"), &[]);
        let lines = Arc::new(Mutex::new(Vec::new()));
        let port = Arc::new(FakePort::default().reply(refused("invalid_scope")));
        let owner = fixture
            .owner(&port)
            .with_bind_proof_supported(supported)
            .with_replace_if_idle_supported(true)
            .with_log(logged(&lines));
        owner.sync_once(11).await;
        let calls = port.calls();
        let records = &calls.last().expect("scope.sync sent").1;
        let head = records
            .iter()
            .find(|r| r.attributes.agent_id.as_deref() == Some("agent_head"))
            .unwrap();
        assert_eq!(
            head.bind_proof_sha256.as_deref(),
            supported.then_some(PROOF_SHA256)
        );
        let captured = lines.lock().unwrap();
        assert!(
            !captured.is_empty(),
            "the refusal must exercise the log sink"
        );
        assert!(!captured.iter().any(|line| line.contains(PROOF_SHA256)));
    }
}

#[cfg(test)]
#[tokio::test]
async fn an_owner_without_advertised_scope_apply_never_syncs_run_records() {
    let fixture = Fixture::new("old-daemon-run-set");
    fixture.add_head("agent_head", "opencode", "ses_head");
    let run = insert_run(&fixture, "previous-owner-run", 331_000);
    fixture.store().start_run_scope(&run.run_id).unwrap();
    let running_before_sync = fixture
        .store()
        .owned_run_scope(&run.run_id)
        .unwrap()
        .unwrap();

    let supported_port = Arc::new(FakePort::default());
    let supported_owner = fixture
        .owner(&supported_port)
        .with_scope_apply_supported(true);
    assert!(matches!(
        supported_owner.sync_once(1_000).await,
        SyncOutcome::Sent { scopes: 2, .. }
    ));
    assert!(supported_port.calls()[0]
        .1
        .iter()
        .any(|record| record.attributes.run_id.is_some() && record.expires_at_ms.is_some()));

    let old_daemon_port = Arc::new(FakePort::default());
    let replacement = fixture.owner(&old_daemon_port);
    assert!(
        !replacement.scope_apply_supported,
        "a replacement must default to unknown support, not inherit true"
    );
    assert!(matches!(
        replacement.sync_once(1_002).await,
        SyncOutcome::Sent { scopes: 1, .. }
    ));
    let records = old_daemon_port.calls()[0].1.clone();
    let payload = subc_protocol::session::ModuleControlRequestFromModule::ScopeSync {
        generation: old_daemon_port.calls()[0].0,
        scopes: records,
    };
    let json = serde_json::to_value(&payload).unwrap();
    for record in json["scopes"].as_array().unwrap() {
        assert!(record.get("expires_at_ms").is_none());
        assert!(record["attributes"].get("run_id").is_none());
    }
    assert_eq!(
        fixture
            .store()
            .owned_run_scope(&run.run_id)
            .unwrap()
            .unwrap(),
        running_before_sync
    );
    assert_eq!(
        fixture
            .store()
            .running_owned_run_scopes(1_002)
            .unwrap()
            .len(),
        1
    );
    assert!(replacement.synced_view().borrow().run_scopes_ready());
    assert_eq!(replacement.unscoped_reason(), None);
}

#[cfg(test)]
#[tokio::test]
async fn restored_scopes_wait_for_their_own_fresh_residence_answer() {
    use prefrontal_core_store::entorhinal_residence::EntorhinalResidence;

    let mut fixture = Fixture::new("restored-scope-residence");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.add_head("agent_away", "opencode", "ses_away");
    fixture.add_head("agent_other", "opencode", "ses_other");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    fixture.launch("worker-here", "ses_head", Some("broca"));
    fixture.launch("worker-away", "ses_away", Some("broca"));
    let marker = json!({
        "run":"restored-scopes", "old_name":"Backup", "old_machine_id":"old",
        "copied_at_ms":3, "restored_at_ms":999, "this_computer":false,
        "done":[], "fonsos":["agent_head","agent_away"]
    });
    fixture.sql(
        "INSERT INTO module_config (key,value_json,updated_at) VALUES('restored',?1,999)",
        &[&marker.to_string()],
    );
    let record = |fixture: &Fixture, agent: &str, status: &str, at| {
        fixture
            .store()
            .record_entorhinal_residence(&EntorhinalResidence {
                agent_id: agent.into(),
                status: status.into(),
                holder: None,
                holder_box: None,
                holder_name: None,
                epoch: 1,
                observed_at_ms: at,
            })
            .unwrap();
    };
    record(&fixture, "agent_head", "held_here", 998);
    let before = fixture.store().list_live_session_scopes().unwrap();
    assert_eq!(before.len(), 5);
    let run = insert_run(&fixture, "restored-scope-run", 331_000);

    for now in [1_000, 1_001] {
        let port = Arc::new(FakePort::default());
        let owner = fixture.owner(&port).with_scope_apply_supported(true);
        assert!(matches!(
            owner.sync_once(now).await,
            SyncOutcome::Sent { scopes: 1, .. }
        ));
        assert_eq!(
            port.calls()[0].1[0].attributes.agent_id.as_deref(),
            Some("agent_other")
        );
        let change = RunScopeChange::Open(owner.run_record(&run).unwrap());
        let error = owner
            .apply_run_scope(owner.next_generation(now), change)
            .await
            .unwrap_err();
        assert_eq!(error.code(), Some("residence_pending"));
        assert_eq!(fixture.store().list_live_session_scopes().unwrap(), before);
        drop(owner);
        if now == 1_000 {
            fixture.reopen();
        }
    }

    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port).with_scope_apply_supported(true);
    owner.sync_once(1_002).await;
    record(&fixture, "agent_head", "held_here", 1_003);
    assert!(matches!(
        owner.sync_once(1_003).await,
        SyncOutcome::Sent { scopes: 3, .. }
    ));
    let records = port.calls().pop().unwrap().1;
    let head = before
        .iter()
        .find(|row| row.agent_id.as_deref() == Some("agent_head"))
        .unwrap();
    let worker = before
        .iter()
        .find(|row| row.task_id.as_deref() == Some("worker-here"))
        .unwrap();
    assert!(records
        .iter()
        .any(|r| r.scope_ref == head.scope_ref && r.scope_epoch == head.scope_epoch));
    assert!(records
        .iter()
        .any(|r| r.scope_ref == worker.scope_ref && r.scope_epoch == worker.scope_epoch));
    fixture.sql(
        "UPDATE entorhinal_residence SET moving=1 WHERE agent_id='agent_head'",
        &[],
    );
    let held = fixture.store().restored_scope_holds().unwrap().agents;
    assert_eq!(held.into_iter().collect::<Vec<_>>(), ["agent_away"]);
    record(&fixture, "agent_away", "held_elsewhere", 1_004);
    assert_eq!(owner.sync_once(1_004).await, SyncOutcome::Unchanged);
    assert_eq!(fixture.store().list_live_session_scopes().unwrap(), before);
}

#[cfg(test)]
#[tokio::test]
async fn head_scope_end_ends_its_runs_in_the_same_sync() {
    let fixture = Fixture::new("head-ends-runs");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.add_head("other_head", "opencode", "other_session");
    let port = CoexistingPort::new(&fixture);
    let owner = port.owner(&fixture);
    owner.sync_once(1_000).await;
    let run = insert_run(&fixture, "head-run", 331_000);
    open_run(&owner, &run, 1_000).await;
    let opening = insert_run(&fixture, "opening-run", 331_000);
    owner.sync_once(1_001).await;
    fixture.sql("UPDATE agent SET terminal_reason='deleted',terminal_at_ms=1002 WHERE agent_id='agent_head'", &[]);
    assert!(matches!(
        owner.sync_once(1_002).await,
        SyncOutcome::Sent { scopes: 1, .. }
    ));
    let daemon = port.daemon.lock().unwrap();
    assert!(!daemon.scopes.contains_key(&run.scope_ref));
    assert!(!daemon.scopes.contains_key(&run.invoking_ref));
    for run in [run, opening] {
        assert_eq!(
            fixture
                .store()
                .owned_run_scope(&run.run_id)
                .unwrap()
                .unwrap()
                .lifecycle,
            prefrontal_core_store::run_scope::RunScopeLifecycle::Terminal
        );
    }
}

#[cfg(test)]
#[tokio::test]
async fn head_epoch_repoint_and_reconnect_keep_run_alive() {
    let fixture = Fixture::new("head-repoints-runs");
    fixture.add_head("agent_head", "opencode", "ses_head");
    let port = CoexistingPort::new(&fixture);
    let owner = port.owner(&fixture);
    owner.sync_once(1_000).await;
    let run = insert_run(&fixture, "moving-run", 331_000);
    open_run(&owner, &run, 1_000).await;
    owner.sync_once(1_001).await;
    fixture.move_head("agent_head", "ses_new");
    assert!(matches!(
        owner.sync_once(1_002).await,
        SyncOutcome::Sent { scopes: 2, .. }
    ));
    let replacement = port.owner(&fixture);
    assert!(matches!(
        replacement.sync_once(1_003).await,
        SyncOutcome::Sent { scopes: 2, .. }
    ));
    for (_, records) in port.syncs.lock().unwrap().iter().rev().take(2) {
        let head = records
            .iter()
            .find(|r| r.scope_ref == run.invoking_ref)
            .unwrap();
        let running = records
            .iter()
            .find(|r| r.scope_ref == run.scope_ref)
            .unwrap();
        assert_eq!(head.scope_epoch, 2);
        assert_eq!(running.scope_epoch, 1);
        assert_eq!(
            running.parent,
            Some(ScopeParent::new(
                reserved(CORE),
                run.invoking_ref.clone(),
                2
            ))
        );
    }
    assert_eq!(
        fixture
            .store()
            .owned_run_scope(&run.run_id)
            .unwrap()
            .unwrap()
            .lifecycle,
        prefrontal_core_store::run_scope::RunScopeLifecycle::Running
    );
    assert!(port
        .applies
        .lock()
        .unwrap()
        .iter()
        .all(|(_, change)| matches!(change, RunScopeChange::Open(_))));
    assert!(port
        .daemon
        .lock()
        .unwrap()
        .scopes
        .contains_key(&run.scope_ref));
}

#[cfg(test)]
#[tokio::test]
async fn running_run_scopes_coexist_with_sessions() {
    let fixture = Fixture::new("run-set");
    fixture.add_head("agent_head", "opencode", "ses_head");
    let port = CoexistingPort::new(&fixture);
    let owner = port.owner(&fixture);
    owner.sync_once(1_000).await;
    let live = insert_run(&fixture, "live", 331_000);
    open_run(&owner, &live, 1_000).await;
    // Keep a full projection on the wire for the lifecycle assertions
    // below; the confirmed open itself no longer requires one.
    fixture.add_head("other_head", "opencode", "other_session");
    let expired = insert_run(&fixture, "expired", 1_000);
    fixture.store().start_run_scope(&expired.run_id).unwrap();
    insert_run(&fixture, "opening", 331_000);
    let ended = insert_run(&fixture, "terminal", 331_000);
    fixture.store().end_run_scope(&ended.run_id).unwrap();
    assert!(matches!(
        owner.sync_once(1_001).await,
        SyncOutcome::Sent { scopes: 3, .. }
    ));
    let records = port.syncs.lock().unwrap().last().unwrap().1.clone();
    let run = records
        .iter()
        .find(|record| record.scope_ref == "run:live")
        .unwrap();
    assert!(!run.attributes.delegates);
    assert!(run.attributes.flow_id.is_none());
    assert_eq!(
        serde_json::to_value(run).unwrap(),
        json!({
            "ref":"run:live", "scope_epoch":1, "kind":"ephemeral", "expires_at_ms":331000,
            "parent":{"owner":{"kind":"reserved","module_id":CORE},"ref":live.invoking_ref,"scope_epoch":1},
            "carriers":[{"principal":{"kind":"reserved","module_id":"basal"},"targets":["broca","striatum","reader-a","reader-b"]},{"principal":{"kind":"reserved","module_id":"broca"},"targets":["cingulate","striatum"]},{"principal":{"kind":"reserved","module_id":"reader-a"},"targets":[CORE]},{"principal":{"kind":"reserved","module_id":"reader-b"},"targets":[CORE]}],
            "attributes":{"agent_id":"agent_head","run_id":"live"}
        })
    );
    for record in records
        .iter()
        .filter(|record| record.scope_ref != "run:live")
    {
        let wire = serde_json::to_value(record).unwrap();
        assert!(wire.get("expires_at_ms").is_none());
        assert!(wire["attributes"].get("run_id").is_none());
    }
    end_run(&owner, &live, 1_002).await;
    assert_eq!(owner.sync_once(1_003).await, SyncOutcome::Unchanged);
    assert!(!port.daemon.lock().unwrap().scopes.contains_key("run:live"));
}

#[cfg(test)]
#[tokio::test]
async fn expiry_during_paused_withdrawal_is_omitted_by_the_locked_clock_sample() {
    use std::sync::atomic::{AtomicI64, Ordering};
    let fixture = Fixture::new("expiry-withdrawal");
    fixture.add_head("agent_head", "opencode", "ses_head");
    let port = CoexistingPort::new(&fixture);
    let clock = Arc::new(AtomicI64::new(1_000));
    let owner = port.owner(&fixture).with_clock({
        let clock = clock.clone();
        move || clock.load(Ordering::SeqCst)
    });
    owner.sync_once(1_000).await;
    let run = insert_run(&fixture, "expiring", 5_000);
    open_run(&owner, &run, 1_000).await;
    owner.sync_once(1_000).await;
    let pause = pending_withdrawal(&fixture);
    let owner = Arc::new(owner.with_withdraw_port(Arc::new(PausedWithdrawal(pause.clone()))));
    let syncing = tokio::spawn({
        let owner = owner.clone();
        async move { owner.sync_once(1_000).await }
    });
    pause.reached().await;
    clock.store(6_000, Ordering::SeqCst);
    pause.release();
    assert!(matches!(
        syncing.await.unwrap(),
        SyncOutcome::Sent { scopes: 1, .. }
    ));
    let records = port.syncs.lock().unwrap().last().unwrap().1.clone();
    assert_eq!(records.len(), 1);
    assert!(records
        .iter()
        .all(|record| record.attributes.run_id.is_none()));
    assert_eq!(
        owner.synced_view().borrow().last_sync_outcome,
        LastSyncOutcome::Accepted
    );
}

#[cfg(test)]
#[tokio::test]
async fn open_during_paused_withdrawal_prevents_a_preliminary_unchanged_result() {
    let fixture = Fixture::new("open-withdrawal");
    fixture.add_head("agent_head", "opencode", "ses_head");
    let port = CoexistingPort::new(&fixture);
    let owner = port.owner(&fixture);
    owner.sync_once(1_000).await;
    let pause = pending_withdrawal(&fixture);
    let owner = Arc::new(owner.with_withdraw_port(Arc::new(PausedWithdrawal(pause.clone()))));
    let syncing = tokio::spawn({
        let owner = owner.clone();
        async move { owner.sync_once(1_000).await }
    });
    pause.reached().await;
    let run = insert_run(&fixture, "opened", 331_000);
    open_run(&owner, &run, 1_000).await;
    let derivations_before_release = owner.state.lock().unwrap().derivations;
    pause.release();
    assert_eq!(syncing.await.unwrap(), SyncOutcome::Unchanged);
    assert!(
        owner.state.lock().unwrap().derivations > derivations_before_release,
        "the confirmed open must be re-derived before answering Unchanged"
    );
    assert!(port
        .daemon
        .lock()
        .unwrap()
        .scopes
        .contains_key("run:opened"));
}

#[cfg(test)]
#[tokio::test]
async fn sync_excludes_opening_and_waits_for_the_accepted_apply_before_allocating() {
    let fixture = Fixture::new("open-in-flight");
    fixture.add_head("agent_head", "opencode", "ses_head");
    let port = CoexistingPort::new(&fixture);
    let owner = Arc::new(port.owner(&fixture));
    owner.sync_once(1_000).await;
    let run = insert_run(&fixture, "opening", 331_000);
    assert_eq!(owner.sync_once(1_000).await, SyncOutcome::Unchanged);
    assert_eq!(port.syncs.lock().unwrap().len(), 1);
    let pause = Arc::new(Pause::default());
    *port.apply_pause.lock().unwrap() = Some(pause.clone());
    let opening = tokio::spawn({
        let owner = owner.clone();
        let run = run.clone();
        async move { open_run(&owner, &run, 1_000).await }
    });
    pause.reached().await;
    let mut syncing = tokio::spawn({
        let owner = owner.clone();
        async move { owner.sync_once(1_000).await }
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut syncing)
            .await
            .is_err()
    );
    assert_eq!(port.syncs.lock().unwrap().len(), 1);
    pause.release();
    opening.await.unwrap();
    assert_eq!(syncing.await.unwrap(), SyncOutcome::Unchanged);
    assert_eq!(port.syncs.lock().unwrap().len(), 1);
    assert_eq!(
        fixture
            .store()
            .owned_run_scope(&run.run_id)
            .unwrap()
            .unwrap()
            .lifecycle,
        prefrontal_core_store::run_scope::RunScopeLifecycle::Running
    );
}

#[cfg(test)]
#[tokio::test]
async fn end_during_a_paused_sync_rpc_completes_and_the_stale_snapshot_cannot_resurrect() {
    let fixture = Fixture::new("end-stale-sync");
    fixture.add_head("agent_head", "opencode", "ses_head");
    let port = CoexistingPort::new(&fixture);
    let owner = Arc::new(port.owner(&fixture).with_clock({
        let coordinator = fixture.coordinator.clone();
        move || {
            assert!(
                coordinator.publication.try_lock().is_err(),
                "snapshot clock sampled outside lock"
            );
            1_000
        }
    }));
    owner.sync_once(1_000).await;
    let run = insert_run(&fixture, "ending", 331_000);
    open_run(&owner, &run, 1_000).await;
    // Change the projection independently so the paused RPC still tests
    // that an end cannot be resurrected by an older snapshot.
    fixture.add_head("other_head", "opencode", "other_session");
    let pause = Arc::new(Pause::default());
    *port.sync_pause.lock().unwrap() = Some(pause.clone());
    let syncing = tokio::spawn({
        let owner = owner.clone();
        async move { owner.sync_once(1_000).await }
    });
    pause.reached().await;
    let snapshot_generation = port.syncs.lock().unwrap().last().unwrap().0;
    let end_generation = tokio::time::timeout(Duration::from_secs(1), end_run(&owner, &run, 1_000))
        .await
        .unwrap();
    assert!(end_generation > snapshot_generation);
    assert!(
        fixture
            .store()
            .owned_run_scope(&run.run_id)
            .unwrap()
            .unwrap()
            .end_settled
    );
    pause.release();
    assert!(
        matches!(syncing.await.unwrap(), SyncOutcome::Sent { generation, scopes: 2, .. } if generation > end_generation)
    );
    assert_eq!(
        port.stale_syncs.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert!(!port
        .daemon
        .lock()
        .unwrap()
        .scopes
        .contains_key(&run.scope_ref));
    let syncs = port.syncs.lock().unwrap();
    assert_eq!(syncs.len(), 3);
    assert_eq!(syncs[2].1.len(), 2, "only the two heads remain");
    assert!(syncs[1].1.iter().any(|r| r.scope_ref == "run:ending"));
    assert!(syncs[2].1.iter().all(|r| r.scope_ref != "run:ending"));
}

#[cfg(test)]
#[tokio::test]
async fn resume_image_orders_reverse_replies_and_ignores_an_overtaking_lost_apply() {
    for lose_apply_reply in [false, true] {
        let fixture = Fixture::new("resume-reversed-replies");
        fixture.add_head("agent_head", "opencode", "ses_head");
        let port = CoexistingPort::new(&fixture);
        let owner = Arc::new(port.owner(&fixture));
        owner.sync_once(1_000).await;
        let initial = owner.resume_image.records().unwrap();
        fixture.move_head("agent_head", "new_session");

        let pause = Arc::new(Pause::default());
        *port.sync_reply_pause.lock().unwrap() = Some(pause.clone());
        let syncing = tokio::spawn({
            let owner = owner.clone();
            async move { owner.sync_once(2_000).await }
        });
        pause.reached().await;
        let (generation, sent) = port.syncs.lock().unwrap().last().unwrap().clone();
        let mut expected: HashMap<_, _> = sent
            .into_iter()
            .map(|record| (record.scope_ref.clone(), record))
            .collect();
        assert_ne!(expected, initial, "the delayed sync changed the head");

        let run = insert_run(&fixture, "overtaking-run", 331_000);
        if lose_apply_reply {
            let apply_pause = Arc::new(Pause::default());
            *port.apply_reply_pause.lock().unwrap() = Some(apply_pause.clone());
            let applying = tokio::spawn({
                let owner = owner.clone();
                let run = run.clone();
                async move { open_run(&owner, &run, 2_000).await }
            });
            apply_pause.reached().await;
            applying.abort();
            assert!(applying.await.unwrap_err().is_cancelled());
        } else {
            let opened = open_run(&owner, &run, 2_000).await;
            assert!(opened > generation);
            expected.insert(run.scope_ref.clone(), run_scope_record(&run).unwrap());
        }
        assert!(port
            .daemon
            .lock()
            .unwrap()
            .scopes
            .contains_key(&run.scope_ref));

        pause.release();
        assert!(matches!(syncing.await.unwrap(), SyncOutcome::Sent { .. }));
        assert!(owner.state.lock().unwrap().last_accepted.is_none());
        assert_eq!(owner.resume_image.records().unwrap(), expected);
    }
}

#[cfg(test)]
#[tokio::test]
async fn unsupported_run_apply_never_disables_the_session_owner() {
    let fixture = Fixture::new("unsupported-apply");
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);
    owner.sync_once(1_000).await;
    let run = insert_run(&fixture, "unsupported", 331_000);
    let _publication = owner.coordinator.lock().await;
    for change in [
        RunScopeChange::Open(run_scope_record(&run).unwrap()),
        RunScopeChange::End(ScopeEnd::new(run.scope_ref, 1)),
    ] {
        let generation = owner.next_generation(1_000);
        assert!(matches!(
            owner.apply_run_scope(generation, change).await,
            Err(ScopeCallError::NotSupported { op: "scope.apply" })
        ));
    }
    assert_eq!(owner.unscoped_reason(), None);
    assert!(owner.synced_view().borrow().run_scopes_ready());
}

#[cfg(test)]
#[tokio::test]
async fn unchanged_after_a_deferred_read_sets_accepted_without_reading_the_failure_latch() {
    let fixture = Fixture::new("readiness-recovery");
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port).with_scope_apply_supported(true);
    assert_eq!(
        owner.synced_view().borrow().last_sync_outcome,
        LastSyncOutcome::Never
    );
    assert!(!owner.synced_view().borrow().run_scopes_ready());
    owner.sync_once(1_000).await;
    fixture.sql(
        "ALTER TABLE session_scope RENAME TO unavailable_session_scope",
        &[],
    );
    assert!(
        matches!(owner.sync_once(1_000).await, SyncOutcome::Deferred(reason) if reason.contains("session_scope"))
    );
    assert_eq!(
        owner.synced_view().borrow().last_sync_outcome,
        LastSyncOutcome::Deferred
    );
    assert!(!owner.synced_view().borrow().run_scopes_ready());
    fixture.sql(
        "ALTER TABLE unavailable_session_scope RENAME TO session_scope",
        &[],
    );
    assert_eq!(owner.sync_once(1_000).await, SyncOutcome::Unchanged);
    assert_eq!(
        owner.synced_view().borrow().last_sync_outcome,
        LastSyncOutcome::Accepted
    );
    assert!(owner.synced_view().borrow().run_scopes_ready());
    assert!(
        owner.state.lock().unwrap().failing,
        "unchanged recovery must not depend on the log-once latch"
    );
    assert_eq!(port.calls().len(), 1);
}

#[cfg(test)]
#[tokio::test]
async fn replacement_owner_waits_for_an_old_apply_and_ends_use_the_current_port() {
    let fixture = Fixture::new("replacement-publication");
    let port_a = CoexistingPort::new(&fixture);
    let mut port_b = CoexistingPort::new(&fixture);
    Arc::get_mut(&mut port_b).unwrap().daemon = port_a.daemon.clone();
    let owner_a = Arc::new(port_a.owner(&fixture));
    let owner_b = Arc::new(port_b.owner(&fixture));
    let current_a: Arc<dyn RunScopeOwner> = owner_a.clone();
    let current_b: Arc<dyn RunScopeOwner> = owner_b.clone();
    set_current_scope_owner(current_a.clone());
    owner_a.sync_once(1_000).await;
    let run = insert_run(&fixture, "reconnected", 331_000);
    let pause = Arc::new(Pause::default());
    *port_a.apply_pause.lock().unwrap() = Some(pause.clone());
    let opening = tokio::spawn({
        let owner = owner_a.clone();
        let run = run.clone();
        async move { open_run(&owner, &run, 1_000).await }
    });
    pause.reached().await;
    set_current_scope_owner(current_b.clone());
    assert!(!clear_current_scope_owner(&current_a));
    let mut syncing = tokio::spawn({
        let owner = owner_b.clone();
        async move { owner.sync_once(1_000).await }
    });
    assert!(
        tokio::time::timeout(Duration::from_millis(30), &mut syncing)
            .await
            .is_err()
    );
    assert!(port_b.syncs.lock().unwrap().is_empty());
    pause.release();
    let open_generation = opening.await.unwrap();
    let SyncOutcome::Sent {
        generation: sync_generation,
        ..
    } = syncing.await.unwrap()
    else {
        panic!("replacement did not sync");
    };
    assert!(sync_generation > open_generation);
    {
        let _publication = fixture.coordinator.lock().await;
        set_current_scope_owner(current_a.clone());
        port_a
            .stale_apply
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let first = current_scope_owner().unwrap().next_generation(1_000);
        let change = RunScopeChange::Open(run_scope_record(&run).unwrap());
        assert!(
            matches!(apply_current_run_scope(first, change.clone()).await,
                Err(RunScopeApplyError::Call(error)) if error.code() == Some(SCOPE_SYNC_STALE))
        );
        set_current_scope_owner(current_b.clone());
        let retry = current_scope_owner().unwrap().next_generation(1_000);
        assert!(retry > first && first > sync_generation);
        apply_current_run_scope(retry, change).await.unwrap();
        let generation = current_scope_owner().unwrap().next_generation(1_000);
        fixture.store().end_run_scope(&run.run_id).unwrap();
        apply_current_run_scope(
            generation,
            RunScopeChange::End(ScopeEnd::new(run.scope_ref.clone(), 1)),
        )
        .await
        .unwrap();
        assert!(generation > retry);
    }
    assert_eq!(port_a.applies.lock().unwrap().len(), 2);
    assert_eq!(port_b.applies.lock().unwrap().len(), 2);
    assert!(port_a
        .applies
        .lock()
        .unwrap()
        .iter()
        .all(|(_, change)| matches!(change, RunScopeChange::Open(_))));
    clear_scope_owner_on_closed(current_b.clone(), std::future::ready(())).await;
    assert!(current_scope_owner().is_none());
    assert!(matches!(
        apply_current_run_scope(0, RunScopeChange::End(ScopeEnd::new(run.scope_ref, 1))).await,
        Err(RunScopeApplyError::NoOwner)
    ));
    assert_eq!(port_b.applies.lock().unwrap().len(), 2);
}
#[cfg(test)]
#[tokio::test]
async fn a_stale_run_apply_uses_a_fresh_generation_without_changing_the_epoch() {
    let fixture = Fixture::new("stale-apply");
    let port = CoexistingPort::new(&fixture);
    let owner = port.owner(&fixture);
    owner.sync_once(1_000).await;
    let run = insert_run(&fixture, "retry", 331_000);
    let _publication = owner.coordinator.lock().await;
    port.stale_apply
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let change = RunScopeChange::Open(run_scope_record(&run).unwrap());
    let first = owner.next_generation(1_000);
    assert!(matches!(owner.apply_run_scope(first, change.clone()).await,
            Err(error) if error.code() == Some(SCOPE_SYNC_STALE)));
    let second = owner.next_generation(1_000);
    assert!(second > first);
    owner.apply_run_scope(second, change.clone()).await.unwrap();
    let applies = port.applies.lock().unwrap();
    assert_eq!(
        applies.as_slice(),
        &[(first, change.clone()), (second, change)]
    );
    assert!(port
        .syncs
        .lock()
        .unwrap()
        .iter()
        .all(|(generation, _)| *generation != first && *generation != second));
}

/// A daemon that refuses as stale every publication at or below the last
/// generation it accepted, as subc does.
#[derive(Default)]
struct HighWaterPort {
    accepted: AtomicU64,
    refused: Mutex<Vec<u64>>,
}

#[async_trait]
impl ScopeSyncPort for Arc<HighWaterPort> {
    async fn scope_sync(
        &self,
        generation: u64,
        scopes: Vec<ScopeRecord>,
    ) -> Result<AcceptedSync, ScopeCallError> {
        if generation <= self.accepted.load(Ordering::SeqCst) {
            self.refused.lock().unwrap().push(generation);
            return refused(SCOPE_SYNC_STALE);
        }
        self.accepted.store(generation, Ordering::SeqCst);
        Ok(accept_all(generation, &scopes))
    }
}

#[cfg(test)]
#[tokio::test]
async fn after_a_restart_generations_stay_above_the_floor_the_previous_process_recorded() {
    let mut fixture = Fixture::new("restart-floor");
    fixture.add_head("agent-a", "opencode", "ses-a");
    let daemon = Arc::new(HighWaterPort::default());
    // Each owner gets its own coordinator, as a separate process would.
    let owner_over = |fixture: &Fixture| {
        let mut owner = ScopeOwner::new(Arc::clone(fixture.store()), Arc::clone(&daemon), CORE);
        owner.clock = Arc::new(|timestamp| timestamp);
        owner.coordinator = Arc::new(PublicationCoordinator::default());
        owner
    };
    // Before the restart core published ahead of the clock it restarts
    // with (several allocations in one millisecond, or a clock that later
    // stepped back).
    let ahead: u64 = 9_000_000;
    let before = owner_over(&fixture);
    assert!(matches!(
        before.sync_once(ahead as i64).await,
        SyncOutcome::Sent { generation, .. } if generation == ahead
    ));
    drop(before);
    fixture.reopen();
    let store = fixture.store();
    let floor = store.scope_generation_floor(CORE).unwrap().unwrap();
    assert!(floor > ahead);
    // Another publisher reached the daemon after the restart, so core's
    // first attempt is refused as stale by a generation it did not send.
    let stale = floor + 1;
    daemon.accepted.store(stale, Ordering::SeqCst);
    let after = owner_over(&fixture);
    let outcome = after.sync_once(1_000).await;
    assert_eq!(daemon.refused.lock().unwrap().as_slice(), &[stale]);
    assert!(
        matches!(outcome, SyncOutcome::Sent { generation, .. } if generation == stale + 1),
        "{outcome:?}"
    );
    assert!(store
        .scope_generation_floor(CORE)
        .unwrap()
        .is_some_and(|floor| floor > stale));
}

#[cfg(test)]
#[tokio::test]
async fn default_owners_share_one_process_wide_generation_floor_and_publication_lock() {
    let fixture = Fixture::new("process-coordinator");
    let a = ScopeOwner::new(fixture.store().clone(), Arc::new(FakePort::default()), CORE);
    let b = ScopeOwner::new(fixture.store().clone(), Arc::new(FakePort::default()), CORE);
    assert!(Arc::ptr_eq(&a.coordinator, &b.coordinator));
    assert!(Arc::ptr_eq(&a.coordinator, &publication_coordinator()));
    let _publication = a.coordinator.lock().await;
    assert!(b.coordinator.publication.try_lock().is_err());
    let first = a.next_generation(1_000);
    let second = b.next_generation(1_000);
    assert_eq!(second, first + 1);
    a.state.lock().unwrap().last_generation = second + 10;
    assert_eq!(a.next_generation(1_000), second + 11);
    let future = second + 100;
    assert_eq!(b.next_generation(future as i64), future);
    assert_eq!(a.next_generation(0), future + 1);
}

#[cfg(test)]
#[tokio::test]
async fn run_scopes_keep_routing_and_inherit_catalog_providers_session_targets() {
    use prefrontal_core_store::run_scope::{OwnedRunScope, RunScopeLifecycle};
    let fixture = Fixture::new("run-carrier-targets");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    let head = fixture
        .store()
        .session_scope_for_agent("agent_head")
        .unwrap()
        .unwrap();
    let owner = fixture.owner(&Arc::new(FakePort::default()));
    // Basal reaches Broca and routing on the run scope. A catalog that
    // already names routing does not duplicate that target.
    for (catalog, extra_basal_targets, providers) in [
        (json!([]), vec![], vec![]),
        (
            json!([{"module": "striatum"}]),
            vec![],
            vec![targeted(ROUTING_MODULE_ID, &[PREFRONTAL_MODULE_ID])],
        ),
        (
            json!([{"module": "aft"}, {"module": "entorhinal"}]),
            vec!["aft", "entorhinal"],
            vec![
                targeted(
                    "aft",
                    &["plexus", PREFRONTAL_MODULE_ID, "cingulate", "claustrum"],
                ),
                targeted("entorhinal", &["cingulate", PREFRONTAL_MODULE_ID]),
            ],
        ),
    ] {
        let record = owner
            .run_record(&OwnedRunScope {
                run_id: "run-1".into(),
                outer_call_key: None,
                agent_id: Some("agent_head".into()),
                task_id: None,
                invoking_ref: head.scope_ref.clone(),
                invoking_epoch: head.scope_epoch,
                scope_ref: "run:run-1".into(),
                scope_epoch: 1,
                expires_at_ms: 10_000,
                catalog_json: catalog.to_string(),
                lifecycle: RunScopeLifecycle::Running,
                end_settled: false,
                program_hooks_json: None,
            })
            .unwrap();
        let mut expected = vec![
            targeted(
                "basal",
                &[vec!["broca", ROUTING_MODULE_ID], extra_basal_targets].concat(),
            ),
            // Broca uses the run's scope for consent cards and routing's
            // model account choice.
            targeted("broca", &[CINGULATE, ROUTING_MODULE_ID]),
        ];
        expected.extend(providers);
        assert_eq!(record.carriers, expected);
    }
}

#[cfg(test)]
#[tokio::test]
async fn worker_settle_withdraws_only_its_open_pf_calls_once_and_records_open_strings() {
    use crate::relay_custody::RelayWithdrawPort;
    use prefrontal_core_store::relay_record::{RelayContext, RelayRecord};
    #[derive(Default)]
    struct Withdraws(Mutex<Vec<Value>>);
    #[async_trait]
    impl RelayWithdrawPort for Withdraws {
        async fn withdraw(&self, record: &RelayRecord) -> Result<Value, subc_protocol::ErrorBody> {
            self.0.lock().unwrap().push(
                serde_json::from_slice(&crate::relay_custody::withdraw_frame(record)).unwrap(),
            );
            Ok(
                json!({"answer":"future_answer","outcome":"future_outcome","reason":"future_reason"}),
            )
        }
    }
    let fixture = Fixture::new("withdraw-settle");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    fixture.launch("bg_worker", "ses_head", Some("opencode"));
    let scope = fixture
        .store()
        .session_scope_for_task("bg_worker")
        .unwrap()
        .unwrap();
    let context = RelayContext {
        session: "worker".into(),
        harness: "opencode".into(),
        project_root: "/tmp/project".into(),
        project_id: None,
        facts: Value::Null,
        scope: Some(
            json!({"owner":{"kind":"reserved","module_id":CORE},"ref":scope.scope_ref,"scope_epoch":scope.scope_epoch}),
        ),
        origin: Some(
            json!({"carrier":{"kind":"reserved","module_id":"aft"},"call_key":"aft:upstream"}),
        ),
    };
    let (record, _) = fixture
        .store()
        .begin_relay(
            "cerebellum",
            "computer_use",
            &context,
            &json!({"name":"computer_use","arguments":{"action":"click"}}),
            10,
        )
        .unwrap();
    let withdraws = Arc::new(Withdraws::default());
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port).with_withdraw_port(withdraws.clone());
    owner.sync_once(20).await;
    assert!(
        withdraws.0.lock().unwrap().is_empty(),
        "live workers retain their calls"
    );
    fixture.terminalize("bg_worker", "completed");
    fixture
        .store()
        .mark_finalized_if_terminal("bg_worker", FinalizeDisposition::Accept, 50)
        .unwrap();
    owner.sync_once(60).await;
    owner.sync_once(61).await;
    assert_eq!(
        *withdraws.0.lock().unwrap(),
        vec![
            json!({"name":"tool.withdraw","arguments":{"call_key":record.call_key(),"carrier":prefrontal_core::module_name!("reserved:", "")}})
        ]
    );
    let saved = fixture.store().relay_record(&record.id).unwrap().unwrap();
    assert_eq!(
        saved.withdrawal,
        Some(json!({"answer":"future_answer","outcome":"future_outcome","reason":"future_reason"}))
    );
    // Reconnect/startup sweeps also read the durable answer rather than
    // withdrawing Broca's or AFT's originating key.
    fixture
        .owner(&port)
        .with_withdraw_port(withdraws.clone())
        .sync_once(100_000)
        .await;
    assert_eq!(withdraws.0.lock().unwrap().len(), 1);
    assert_eq!(saved.outcome, "outcome_unknown");
}

#[cfg(test)]
#[tokio::test]
async fn core_head_and_worker_sender_plans_use_unfrozen_plain_scopes() {
    use crate::fetch_plan::plan::{
        build_plan, head_persona_item, session_spec, worker_role_item, ContextProviderManifest,
        Manifests, PlanModel, RunnerCapabilities, SessionKind,
    };
    use cortexkit_role_llm_runner::scope_admission::{
        check_plan_senders, check_start, ScopeKind as RunnerScopeKind, StartDecision, StartPolicy,
    };

    let fixture = Fixture::new("plain-plan-senders");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    fixture.launch("bg_broca_worker", "ses_head", Some("broca"));
    let port = Arc::new(FakePort::default());
    fixture.owner(&port).sync_once(1_000).await;
    let (_, records) = port.calls().pop().unwrap();
    assert_eq!(records.len(), 2);
    for record in records {
        assert!(record.attributes.flow_id.is_none());
        assert!(record.attributes.run_id.is_none());
        let start = check_start(
            CORE,
            CORE,
            RunnerScopeKind::Plain,
            record.attributes.agent_id.as_deref(),
            StartPolicy::new(true, true),
        )
        .unwrap();
        assert!(matches!(start, StartDecision::Admit));
        let kind = match record.kind {
            ScopeKind::Head => SessionKind::Head,
            ScopeKind::Worker => SessionKind::Worker,
            other => panic!("unexpected session scope {other:?}"),
        };
        let core_text = if kind == SessionKind::Head {
            head_persona_item(&PlanModel {
                provider: "test".into(),
                id: "model".into(),
                variant: None,
            })
        } else {
            worker_role_item("mason")
        };
        let spec = session_spec(
            kind,
            core_text,
            &Manifests {
                context_provider: Some(ContextProviderManifest {
                    module: MAGIC_CONTEXT.into(),
                    tools: Vec::new(),
                }),
                context_provider_compacting: true,
                ..Default::default()
            },
            RunnerCapabilities {
                declares_compaction: true,
                declares_delivery_order: true,
                ..Default::default()
            },
        );
        let plan = build_plan(&spec).unwrap();
        let refresh = crate::runner_head_refresh::refresh_request(
            plan.value.as_object().unwrap().clone(),
            "immediately",
            1,
        );
        for wire_plan in [plan.value.as_object().unwrap(), &refresh.plan] {
            let senders: Vec<cortexkit_role_llm_runner::delivery_order::PlanSender> =
                serde_json::from_value(wire_plan["senders"].clone()).unwrap();
            assert!(senders.iter().any(|sender| sender.module != CORE));
            check_plan_senders(None, &senders).unwrap();
            assert_eq!(
                check_plan_senders(Some(CORE), &senders),
                Err("plan.senders")
            );
        }
    }
}

/// Basal refuses a program of a worker session whose scope names an agent, so a
/// sidekick a head started must be published the same way as a mason's program.
#[tokio::test]
async fn a_head_owned_sidekick_run_works_on_the_heads_behalf_on_apply_and_sync() {
    let fixture = Fixture::new("sidekick-run-owner");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    let head = fixture
        .store()
        .session_scope_for_agent("agent_head")
        .unwrap()
        .unwrap();
    let sidekick = fixture
        .store()
        .register_sidekick_session_scope(
            &prefrontal_core_store::session_scope::NewSidekickScope {
                session: "sidekick-1".into(),
                request_id: "sk_1".into(),
                task_position: 1,
                binding_root: "/project".into(),
                tools_json: r#"{"read":"aft"}"#.into(),
                parent_ref: Some(head.scope_ref.clone()),
                expires_at_ms: None,
            },
            6,
        )
        .unwrap()
        .unwrap();
    let run = fixture
        .store()
        .insert_owned_run_scope(&prefrontal_core_store::run_scope::NewOwnedRunScope {
            run_id: "sidekick-run".into(),
            outer_call_key: None,
            owner: prefrontal_core_store::run_scope::RunScopeOwner::Head("agent_head".into()),
            invoking_ref: sidekick.scope_ref.clone(),
            invoking_epoch: sidekick.scope_epoch,
            expires_at_ms: 100_000,
            catalog_json: json!([{"module": PREFRONTAL_MODULE_ID}]).to_string(),
        })
        .unwrap()
        .row;
    let port = Arc::new(FakePort::default());
    let owner = fixture
        .owner(&port)
        .with_scope_apply_supported(true)
        .with_worker_runs_supported(true);
    let applied = owner.run_record(&run).unwrap();
    assert_eq!(
        applied.parent.as_ref().unwrap().scope_ref,
        sidekick.scope_ref
    );
    let wire = serde_json::to_value(&applied).unwrap();
    assert_eq!(
        wire["attributes"],
        json!({"on_behalf_of_agent": "agent_head", "run_id": "sidekick-run"})
    );

    fixture.store().start_run_scope(&run.run_id).unwrap();
    owner.sync_once(1_000).await;
    let (_, records) = port.calls().pop().unwrap();
    assert_eq!(
        records
            .iter()
            .find(|record| record.scope_ref == run.scope_ref),
        Some(&applied)
    );
}

#[cfg(test)]
#[tokio::test]
async fn a_task_owned_run_keeps_its_worker_parent_and_head_attribution_on_apply_and_sync() {
    let fixture = Fixture::new("worker-run-owner");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    fixture.launch("worker-run-task", "ses_head", Some("broca"));
    let worker = fixture
        .store()
        .session_scope_for_task("worker-run-task")
        .unwrap()
        .unwrap();
    let run = fixture
        .store()
        .insert_owned_run_scope(&prefrontal_core_store::run_scope::NewOwnedRunScope {
            run_id: "worker-owned".into(),
            outer_call_key: None,
            owner: prefrontal_core_store::run_scope::RunScopeOwner::Worker(
                "worker-run-task".into(),
            ),
            invoking_ref: worker.scope_ref.clone(),
            invoking_epoch: worker.scope_epoch,
            expires_at_ms: 100_000,
            catalog_json: json!([{"module": "aft"}, {"module": "entorhinal"}]).to_string(),
        })
        .unwrap()
        .row;
    let port = Arc::new(FakePort::default());
    let owner = fixture
        .owner(&port)
        .with_scope_apply_supported(true)
        .with_worker_runs_supported(true);
    let applied = owner.run_record(&run).unwrap();
    assert_eq!(applied.parent.as_ref().unwrap().scope_ref, worker.scope_ref);
    assert_eq!(
        applied.parent.as_ref().unwrap().scope_epoch,
        worker.scope_epoch
    );
    let wire = serde_json::to_value(&applied).unwrap();
    assert_eq!(wire["attributes"]["on_behalf_of_agent"], "agent_head");
    assert_eq!(wire["attributes"]["run_id"], "worker-owned");
    assert!(wire["attributes"].get("agent_id").is_none());
    assert!(!applied.attributes.delegates);
    assert!(applied.attributes.flow_id.is_none());
    assert_eq!(
        applied.carriers,
        vec![
            targeted("basal", &["broca", ROUTING_MODULE_ID, "aft", "entorhinal"]),
            targeted("broca", &["cingulate", ROUTING_MODULE_ID]),
            targeted(
                "aft",
                &[
                    "plexus",
                    PREFRONTAL_MODULE_ID,
                    "cingulate",
                    "claustrum",
                    "broca"
                ]
            ),
            targeted("entorhinal", &[PREFRONTAL_MODULE_ID]),
        ]
    );
    for (delegates, flow_id) in [(true, None), (false, Some("flow".to_owned()))] {
        let mut invalid = applied.clone();
        invalid.attributes.delegates = delegates;
        invalid.attributes.flow_id = flow_id;
        let error = owner
            .apply_run_scope(1, RunScopeChange::Open(invalid))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Some("worker_run_attributes_invalid"));
    }
    fixture.store().start_run_scope(&run.run_id).unwrap();
    owner.sync_once(1_000).await;
    let (_, records) = port.calls().pop().unwrap();
    assert_eq!(
        records
            .iter()
            .find(|record| record.scope_ref == run.scope_ref),
        Some(&applied)
    );
    assert_eq!(
        fixture
            .store()
            .owned_run_scope(&run.run_id)
            .unwrap()
            .unwrap()
            .task_id
            .as_deref(),
        Some("worker-run-task")
    );
}

#[cfg(test)]
#[tokio::test]
async fn an_unadvertised_worker_run_is_never_applied_or_included_in_full_sync() {
    let fixture = Fixture::new("unsupported-worker-runs");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    fixture.launch("worker-task", "ses_head", Some("broca"));
    let worker = fixture
        .store()
        .session_scope_for_task("worker-task")
        .unwrap()
        .unwrap();
    let run = fixture
        .store()
        .insert_owned_run_scope(&prefrontal_core_store::run_scope::NewOwnedRunScope {
            run_id: "unsupported-worker-run".into(),
            outer_call_key: None,
            owner: prefrontal_core_store::run_scope::RunScopeOwner::Worker("worker-task".into()),
            invoking_ref: worker.scope_ref,
            invoking_epoch: worker.scope_epoch,
            expires_at_ms: 100_000,
            catalog_json: "[]".into(),
        })
        .unwrap()
        .row;
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port).with_scope_apply_supported(true);
    assert_eq!(
        owner.run_record(&run).unwrap_err(),
        "worker_runs_unsupported"
    );
    let mut record = run_scope_record(&run).unwrap();
    record.attributes.on_behalf_of_agent = Some("agent_head".into());
    let error = owner
        .apply_run_scope(1, RunScopeChange::Open(record))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some("worker_runs_unsupported"));
    assert!(port.calls().is_empty());
    fixture.store().start_run_scope(&run.run_id).unwrap();
    let records = owner.read_set(1_000).unwrap();
    assert!(records
        .iter()
        .all(|record| record.attributes.run_id.is_none()));
    assert_eq!(
        fixture
            .store()
            .owned_run_scope(&run.run_id)
            .unwrap()
            .unwrap()
            .lifecycle,
        prefrontal_core_store::run_scope::RunScopeLifecycle::Terminal
    );
}

#[cfg(test)]
#[tokio::test]
async fn scope_sync_omits_worker_attribution_without_the_advertised_capability() {
    let fixture = Fixture::new("unadvertised-worker-attribution");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    fixture.launch("bg_worker", "ses_head", Some("pi"));
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);

    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent { scopes: 2, .. }
    ));
    let records = port.calls().pop().unwrap().1;
    let worker = records
        .iter()
        .find(|record| record.kind == ScopeKind::Worker)
        .unwrap();
    let wire = serde_json::to_value(worker).unwrap();
    assert!(wire.get("attributes").is_none());
    assert!(wire["attributes"].get("agent_id").is_none());
    assert!(wire["attributes"].get("on_behalf_of_agent").is_none());
}

#[cfg(test)]
#[test]
fn a_sidekick_that_a_worker_asked_names_the_workers_agent() {
    let row =
        |reference: &str, kind, agent: Option<&str>, parent: Option<(&str, u64)>| SessionScopeRow {
            scope_ref: reference.into(),
            kind,
            scope_epoch: 1,
            harness: ScopeHarness::Broca,
            agent_id: agent.map(str::to_owned),
            task_id: None,
            bound_session: None,
            parent: parent.map(|(scope_ref, scope_epoch)| {
                prefrontal_core_store::session_scope::ScopeParentRef {
                    scope_ref: scope_ref.into(),
                    scope_epoch,
                }
            }),
            removed_at: None,
        };
    let rows = [
        row("head", SessionScopeKind::Head, Some("agent_head"), None),
        row("worker", SessionScopeKind::Worker, None, Some(("head", 1))),
        row("asked", SessionScopeKind::Worker, None, Some(("worker", 1))),
        row("ended", SessionScopeKind::Worker, None, Some(("worker", 0))),
    ];
    let agent = |index: usize| worker_parent_agent_id(&rows[index], &rows);
    assert_eq!(agent(1), Some("agent_head"));
    assert_eq!(agent(2), Some("agent_head"));
    assert_eq!(agent(3), None, "the worker's scope of that time is gone");
    assert_eq!(agent(0), None, "a head acts as itself");
}

#[cfg(test)]
#[test]
fn worker_without_parent_agent_has_no_on_behalf_attribution() {
    let worker = SessionScopeRow {
        scope_ref: "worker-ref".into(),
        kind: SessionScopeKind::Worker,
        scope_epoch: 1,
        harness: ScopeHarness::Pi,
        agent_id: None,
        task_id: Some("worker-task".into()),
        bound_session: None,
        parent: Some(prefrontal_core_store::session_scope::ScopeParentRef {
            scope_ref: "head-ref".into(),
            scope_epoch: 1,
        }),
        removed_at: None,
    };
    let head = SessionScopeRow {
        scope_ref: "head-ref".into(),
        kind: SessionScopeKind::Head,
        scope_epoch: 1,
        harness: ScopeHarness::Pi,
        agent_id: None,
        task_id: None,
        bound_session: Some("pi:head-session".into()),
        parent: None,
        removed_at: None,
    };
    let parent_agent = worker_parent_agent_id(&worker, std::slice::from_ref(&head));
    assert_eq!(parent_agent, None);
    let record = scope_record_with_parent_agent(&worker, CORE, parent_agent);
    let wire = serde_json::to_value(record).unwrap();
    assert!(wire["attributes"].get("agent_id").is_none());
    assert!(wire["attributes"].get("on_behalf_of_agent").is_none());
}

#[cfg(test)]
#[tokio::test]
async fn cutover_sync_once_sends_the_stored_head_and_worker_set_until_active() {
    let fixture = Fixture::new("cut-suspended");
    fixture.add_head("agent_00000001", "opencode", "ses_head");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    fixture.launch("worker-before", "ses_head", Some("pi"));
    let port = Arc::new(FakePort::default());
    fixture.owner(&port).sync_once(10).await;
    let stored = port.calls().last().unwrap().1.clone();
    assert_eq!(stored.len(), 2);
    // Put the store back to before its first identity import: the replica
    // holds no agents and has applied no snapshot.
    for sql in [
        "DELETE FROM agent_identity_replica_claim",
        "DELETE FROM agent_identity_replica_agent",
        "UPDATE agent_identity_replica_state
            SET incarnation=NULL, applied_generation=NULL, observed_generation=NULL",
    ] {
        fixture.sql(sql, &[]);
    }
    for state in ["awaiting_import", "import_committed", "replica_ready"] {
        fixture.sql("UPDATE agent_identity_cutover SET state=?1", &[state]);
        let current = Arc::new(FakePort::default());
        fixture.owner(&current).sync_once(12).await;
        assert_eq!(
            current.calls().last().unwrap().1,
            stored,
            "{state}: sync must send the stored session set"
        );
        let conn = rusqlite::Connection::open(fixture.path()).unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT count(*) FROM session_scope WHERE removed_at IS NOT NULL",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
    }
    fixture.launch("worker-during", "ses_head", Some("pi"));
    let version = fixture
        .store()
        .get_task("worker-during")
        .unwrap()
        .unwrap()
        .row_version;
    fixture
        .store()
        .set_task_session("worker-during", "ses_worker", version, 13)
        .unwrap();
    assert!(fixture
        .store()
        .session_scope_for_task("worker-during")
        .unwrap()
        .unwrap()
        .parent
        .is_none());
    let mut snapshot: prefrontal_core_store::agent_identity_replica::IdentitySnapshot =
        serde_json::from_value(
            serde_json::from_str::<Value>(include_str!(
                "../../../prefrontal-core-module/tests/fixtures/agent-identity/wire.json"
            ))
            .unwrap()["snapshot"]
                .clone(),
        )
        .unwrap();
    snapshot.agents[0].project_id = Some("agent_00000001".into());
    let epoch = fixture
        .store()
        .begin_agent_identity_sync("activation")
        .unwrap();
    fixture
        .store()
        .replace_agent_identity_snapshot(&snapshot, epoch, 14)
        .unwrap();
    fixture.store().activate_agent_identity_replica(15).unwrap();
    let worker = fixture
        .store()
        .session_scope_for_task("worker-during")
        .unwrap()
        .unwrap();
    assert_eq!(
        worker.parent.unwrap().scope_ref,
        fixture
            .store()
            .session_scope_for_agent("agent_00000001")
            .unwrap()
            .unwrap()
            .scope_ref
    );
}

#[cfg(test)]
#[tokio::test]
async fn binding_clearing_and_replacement_resend_existing_and_new_heads_without_widening_workers() {
    use crate::consent_client::{
        tests::{provider, FixtureTransport},
        ConsentClient,
    };
    let fixture = Fixture::new("consent-resync");
    for harness in ["opencode", "pi", "broca"] {
        fixture.add_head(
            &format!("head-{harness}"),
            harness,
            &format!("ses-{harness}"),
        );
        fixture.launch(
            &format!("worker-{harness}"),
            &format!("ses-{harness}"),
            Some(harness),
        );
    }
    let wire = Arc::new(FixtureTransport::default());
    let client = Arc::new(ConsentClient::new(fixture.store().clone(), wire.clone()).unwrap());
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port).with_consent_client(client.clone());
    assert!(matches!(
        owner.sync_once(1000).await,
        SyncOutcome::Sent { scopes: 6, .. }
    ));
    let original = port.calls().last().unwrap().1.clone();
    assert_session_carrier_wire_pins(&fixture, &original, None);
    *wire.catalog.lock().unwrap() = Ok(vec![provider("scratch-consent")]);
    assert!(matches!(
        owner.sync_once(1001).await,
        SyncOutcome::Sent { scopes: 6, .. }
    ));
    let bound = port.calls().last().unwrap().1.clone();
    assert_session_carrier_wire_pins(&fixture, &bound, Some("scratch-consent"));
    for (old, new) in original.iter().zip(&bound) {
        assert_eq!(old.scope_epoch, new.scope_epoch);
        if old.kind == ScopeKind::Worker {
            // Workers already carry Colliculus. Binding a head's consent
            // provider must not add a carrier or target to worker scopes.
            assert_eq!(old, new);
        }
    }
    for harness in ["opencode", "pi", "broca"] {
        fixture.add_head(
            &format!("new-{harness}"),
            harness,
            &format!("new-ses-{harness}"),
        );
    }
    assert!(matches!(
        owner.sync_once(1002).await,
        SyncOutcome::Sent { scopes: 9, .. }
    ));
    let new_bound = port.calls().last().unwrap().1.clone();
    assert_session_carrier_wire_pins(&fixture, &new_bound, Some("scratch-consent"));
    assert_eq!(
        new_bound
            .iter()
            .filter(|s| s.kind == ScopeKind::Head && s.attributes.flow_id.is_none())
            .count(),
        6
    );
    *wire.catalog.lock().unwrap() = Ok(vec![provider("replacement")]);
    assert!(matches!(
        owner.sync_once(1003).await,
        SyncOutcome::Sent { scopes: 9, .. }
    ));
    *wire.catalog.lock().unwrap() = Ok(vec![]);
    assert_session_carrier_wire_pins(
        &fixture,
        &port.calls().last().unwrap().1,
        Some("replacement"),
    );
    assert!(matches!(
        owner.sync_once(1004).await,
        SyncOutcome::Sent { scopes: 9, .. }
    ));
    let cleared = port.calls().last().unwrap().1.clone();
    assert_session_carrier_wire_pins(&fixture, &cleared, None);
    for original in &original {
        assert_eq!(
            Some(original),
            cleared.iter().find(|s| s.scope_ref == original.scope_ref)
        );
    }
    assert_eq!(owner.sync_once(1005).await, SyncOutcome::Unchanged);
}

#[cfg(test)]
fn assert_session_carrier_wire_pins(
    fixture: &Fixture,
    records: &[ScopeRecord],
    provider: Option<&str>,
) {
    let rows = fixture.store().list_live_session_scopes().unwrap();
    for row in &rows {
        let record = records
            .iter()
            .find(|s| s.scope_ref == row.scope_ref)
            .unwrap();
        let first = if row.harness == ScopeHarness::Broca {
            r#"{"principal":{"kind":"reserved","module_id":"broca"}},"#
        } else {
            ""
        };
        // AFT also reaches a runner-hosted session's own runner.
        let aft_targets = match row.harness {
            ScopeHarness::Broca => {
                r#"["plexus","prefrontal-core","cingulate","claustrum","broca"]"#
            }
            ScopeHarness::OpenCode => r#"["plexus","prefrontal-core","cingulate","claustrum"]"#,
            _ => r#"["plexus","prefrontal-core","cingulate","claustrum","thalamus-harness"]"#,
        };
        let media = r#"{"principal":{"kind":"reserved","module_id":"colliculus"},"targets":["striatum","prefrontal-core","cingulate"]}"#;
        let expected = match (row.kind, provider) {
            (SessionScopeKind::Head, Some(provider)) => {
                let (plexus_targets, cerebellum_targets) = if provider == CINGULATE {
                    (
                        r#"["prefrontal-core","cingulate","striatum"]"#.to_owned(),
                        r#"["cingulate"]"#.to_owned(),
                    )
                } else {
                    (
                        format!(r#"["prefrontal-core","cingulate","striatum","{provider}"]"#),
                        format!(r#"["cingulate","{provider}"]"#),
                    )
                };
                let entorhinal_targets = if provider == CINGULATE {
                    r#"["cingulate"]"#.to_owned()
                } else {
                    format!(r#"["cingulate","{provider}"]"#)
                };
                format!(
                    r#"[{first}{{"principal":{{"kind":"reserved","module_id":"aft"}},"targets":{aft_targets}}},{{"principal":{{"kind":"reserved","module_id":"plexus"}},"targets":{plexus_targets}}},{{"principal":{{"kind":"reserved","module_id":"cerebellum"}},"targets":{cerebellum_targets}}},{media},{{"principal":{{"kind":"reserved","module_id":"entorhinal"}},"targets":{entorhinal_targets}}},{{"principal":{{"kind":"reserved","module_id":"thalamus-harness"}},"targets":["magic-context"]}},{{"principal":{{"kind":"reserved","module_id":"basal"}},"targets":["aft"]}}]"#
                )
            }
            (SessionScopeKind::Head, None) => format!(
                r#"[{first}{{"principal":{{"kind":"reserved","module_id":"aft"}},"targets":{aft_targets}}},{{"principal":{{"kind":"reserved","module_id":"plexus"}},"targets":["prefrontal-core","cingulate","striatum"]}},{{"principal":{{"kind":"reserved","module_id":"cerebellum"}},"targets":["cingulate"]}},{media},{{"principal":{{"kind":"reserved","module_id":"entorhinal"}},"targets":["cingulate"]}},{{"principal":{{"kind":"reserved","module_id":"thalamus-harness"}},"targets":["magic-context"]}},{{"principal":{{"kind":"reserved","module_id":"basal"}},"targets":["aft"]}}]"#
            ),
            (SessionScopeKind::Worker, _) => format!(
                r#"[{first}{{"principal":{{"kind":"reserved","module_id":"aft"}},"targets":{aft_targets}}},{{"principal":{{"kind":"reserved","module_id":"plexus"}},"targets":["prefrontal-core","cingulate","striatum"]}},{{"principal":{{"kind":"reserved","module_id":"cerebellum"}},"targets":["cingulate"]}},{media}]"#
            ),
        };
        assert_eq!(
            serde_json::to_string(&record.carriers).unwrap(),
            expected.replace(
                prefrontal_core::LEGACY_MODULE_ID,
                prefrontal_core::MODULE_ID
            )
        );
    }
}

#[cfg(test)]
#[tokio::test]
async fn consent_calls_use_the_live_attested_head_epoch_and_never_worker_or_ended_scopes() {
    use crate::consent_client::{
        tests::{provider, FixtureTransport},
        ConsentClient,
    };
    let fixture = Fixture::new("consent-epoch");
    fixture.add_head("agent", "opencode", "session");
    fixture
        .store()
        .reconcile_session_scopes(10, WINDOW)
        .unwrap();
    let head = fixture
        .store()
        .session_scope_for_agent("agent")
        .unwrap()
        .unwrap();
    let stamp: subc_protocol::scope::ScopeStamp = serde_json::from_value(json!({
        "owner":reserved(CORE),"ref":head.scope_ref,"scope_epoch":head.scope_epoch,"kind":"head",
        "attributes":{"agent_id":"agent","delegates":true},"owner_authorized":true
    }))
    .unwrap();
    let wire = Arc::new(FixtureTransport::default());
    *wire.catalog.lock().unwrap() = Ok(vec![provider("scratch-consent")]);
    let client = ConsentClient::new(fixture.store().clone(), wire.clone()).unwrap();
    client
        .call(
            "consent.request",
            json!({"kind":"flow_install"}),
            Some(&stamp),
            20,
        )
        .await
        .unwrap();
    let calls = wire.calls.lock().unwrap().clone();
    assert_eq!(
        serde_json::to_value(calls[0].1.as_ref().unwrap()).unwrap(),
        serde_json::to_value(&stamp).unwrap()
    );
    let mut worker = stamp.clone();
    worker.kind = ScopeKind::Worker;
    assert_eq!(
        client
            .call(
                "consent.request",
                json!({"kind":"flow_install"}),
                Some(&worker),
                21
            )
            .await
            .unwrap_err()
            .code,
        "consent_worker_carriage"
    );
    fixture.move_head("agent", "new-session");
    fixture
        .store()
        .reconcile_session_scopes(22, WINDOW)
        .unwrap();
    assert_eq!(
        client
            .call(
                "consent.request",
                json!({"kind":"flow_install"}),
                Some(&stamp),
                23
            )
            .await
            .unwrap_err()
            .code,
        "flow_install_scope_ended"
    );
    assert_eq!(wire.calls.lock().unwrap().len(), 1);
}

#[cfg(test)]
#[tokio::test]
async fn a_refused_consent_scope_never_opens_an_unscoped_route() {
    use crate::consent_client::{
        tests::{provider, FixtureTransport},
        ConsentClient,
    };
    let fixture = Fixture::new("consent-scope-refused");
    fixture.add_head("agent", "opencode", "session");
    fixture
        .store()
        .reconcile_session_scopes(10, WINDOW)
        .unwrap();
    let head = fixture
        .store()
        .session_scope_for_agent("agent")
        .unwrap()
        .unwrap();
    let stamp: subc_protocol::scope::ScopeStamp = serde_json::from_value(json!({
        "owner":reserved(CORE),"ref":head.scope_ref,"scope_epoch":head.scope_epoch,"kind":"head",
        "attributes":{"agent_id":"agent","delegates":true},"owner_authorized":true
    }))
    .unwrap();
    let wire = Arc::new(FixtureTransport::default());
    *wire.catalog.lock().unwrap() = Ok(vec![provider("scratch-consent")]);
    *wire.reply.lock().unwrap() = Err(subc_protocol::ErrorBody::new(
        "consent_unavailable",
        "daemon refuses scoped carriage",
    )
    .with_detail(json!({"cause":"scope_unsupported"})));
    let client = ConsentClient::new(fixture.store().clone(), wire.clone()).unwrap();
    let error = client
        .call(
            "consent.request",
            json!({"kind":"flow_install"}),
            Some(&stamp),
            20,
        )
        .await
        .unwrap_err();
    assert_eq!(error.detail.unwrap()["cause"], "scope_unsupported");
    assert!(client
        .call("consent.get", json!({"elicitation_id":"card"}), None, 21)
        .await
        .is_err());
    let calls = wire.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert!(calls[0].1.is_some());
}

#[cfg(test)]
#[tokio::test]
async fn a_workers_parent_follows_its_head_and_is_dropped_when_the_head_ends() {
    let fixture = Fixture::new("parent-follows");
    fixture.add_head("agent_head", "opencode", "ses_one");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    fixture.launch("bg_worker", "ses_one", None);
    let worker_ref = fixture.task_ref("bg_worker");
    let head_ref = fixture
        .store()
        .session_scope_for_agent("agent_head")
        .unwrap()
        .unwrap()
        .scope_ref;
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);
    let worker_record = |port: &FakePort| {
        port.calls()
            .last()
            .unwrap()
            .1
            .iter()
            .find(|record| record.scope_ref == worker_ref)
            .cloned()
            .unwrap()
    };
    owner.sync_once(1_000).await;
    assert_eq!(
        worker_record(&port).parent.map(|parent| parent.scope_epoch),
        Some(1)
    );

    fixture.move_head("agent_head", "ses_two");
    assert!(matches!(
        owner.sync_once(1_001).await,
        SyncOutcome::Sent { .. }
    ));
    let moved = worker_record(&port);
    assert_eq!(
        moved.parent,
        Some(ScopeParent::new(reserved(CORE), head_ref.clone(), 2)),
        "the worker names the head's new epoch in the same sync"
    );
    assert_eq!(moved.scope_epoch, 1, "the worker keeps its own epoch");
    let head_epoch = port
        .calls()
        .last()
        .unwrap()
        .1
        .iter()
        .find(|record| record.scope_ref == head_ref)
        .map(|record| record.scope_epoch);
    assert_eq!(head_epoch, Some(2));

    fixture.sql(
        "UPDATE agent SET terminal_reason='deleted', terminal_at_ms=6 WHERE agent_id=?1",
        &["agent_head"],
    );
    owner.sync_once(1_002).await;
    let (_, sent) = port.calls().pop().unwrap();
    assert_eq!(sent.len(), 1, "the head is gone from the set");
    assert_eq!(sent[0].scope_ref, worker_ref);
    assert_eq!(sent[0].kind, ScopeKind::Worker);
    assert_eq!(sent[0].parent, None, "no dead parent epoch is ever sent");
}

#[cfg(test)]
#[tokio::test]
async fn an_idle_unsettled_worker_leaves_the_synced_set_after_the_review_window() {
    let fixture = Fixture::new("idle");
    fixture.launch("bg_idle", "ses_parent", None);
    fixture.terminalize("bg_idle", "completed");
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);
    owner.sync_once(30 + WINDOW - 1).await;
    assert_eq!(port.calls().last().unwrap().1.len(), 1);
    owner.sync_once(30 + WINDOW).await;
    assert!(
        port.calls().last().unwrap().1.is_empty(),
        "12 hours idle after completing removes the scope"
    );
}

#[cfg(test)]
#[test]
fn a_broca_head_is_carried_and_rendered_by_broca() {
    let row = SessionScopeRow {
        scope_ref: "0".repeat(32),
        kind: SessionScopeKind::Head,
        scope_epoch: 4,
        harness: ScopeHarness::Broca,
        agent_id: Some("agent_b".into()),
        task_id: None,
        bound_session: Some("broca:lineage".into()),
        parent: None,
        removed_at: None,
    };
    let record = scope_record(&row, CORE);
    assert_eq!(record.scope_epoch, 4);
    assert_eq!(record.carriers[0], bare(reserved("broca")));
    assert_eq!(rendering_carriers(&row), vec![reserved("broca")]);
}

#[cfg(test)]
#[test]
fn broca_renders_its_workers_role_text_and_plugin_sessions_list_no_renderer() {
    let row = |kind, harness| SessionScopeRow {
        scope_ref: "1".repeat(32),
        kind,
        scope_epoch: 1,
        harness,
        agent_id: None,
        task_id: None,
        bound_session: None,
        parent: None,
        removed_at: None,
    };
    assert_eq!(
        rendering_carriers(&row(SessionScopeKind::Worker, ScopeHarness::Broca)),
        vec![reserved("broca")]
    );
    for harness in [ScopeHarness::OpenCode, ScopeHarness::Pi] {
        for kind in [SessionScopeKind::Head, SessionScopeKind::Worker] {
            assert!(rendering_carriers(&row(kind, harness)).is_empty());
        }
    }
}

/// A plugin head's new epoch waits until its host has closed the old one's
/// routes; an OpenCode 2 head's new epoch, which follows a committed
/// residence move, replaces the old one and ends the old host's routes.
#[cfg(test)]
#[test]
fn only_plugin_head_epochs_wait_for_idle_routes() {
    let row = |kind, harness| SessionScopeRow {
        scope_ref: "1".repeat(32),
        kind,
        scope_epoch: 2,
        harness,
        agent_id: None,
        task_id: None,
        bound_session: None,
        parent: None,
        removed_at: None,
    };
    for harness in [ScopeHarness::OpenCode, ScopeHarness::Pi] {
        assert!(replaces_only_if_idle(&row(SessionScopeKind::Head, harness)));
    }
    for harness in [
        ScopeHarness::OpenCode2,
        ScopeHarness::ClaudeCode,
        ScopeHarness::Broca,
    ] {
        assert!(!replaces_only_if_idle(&row(
            SessionScopeKind::Head,
            harness
        )));
    }
    assert!(!replaces_only_if_idle(&row(
        SessionScopeKind::Worker,
        ScopeHarness::Broca
    )));
}

#[cfg(test)]
#[test]
fn thalamus_opencode_worker_lists_its_runner_not_the_direct_host() {
    let fixture = Fixture::new("thalamus-worker-carrier");
    fixture.add_head("parent", "opencode", "ses_parent");
    fixture.launch("bg_thalamus", "ses_parent", Some("thalamus-opencode"));
    fixture.launch("bg_broca", "ses_parent", Some("broca"));
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);
    let records = owner.read_set(100).unwrap();
    let row = fixture
        .store()
        .session_scope_for_task("bg_thalamus")
        .unwrap()
        .unwrap();
    assert_eq!(
        worker_runner_module(fixture.store(), &row)
            .unwrap()
            .as_deref(),
        Some("thalamus-harness")
    );
    let worker = records
        .iter()
        .find(|record| record.scope_ref == row.scope_ref)
        .unwrap();
    assert!(worker
        .carriers
        .iter()
        .any(|carrier| carrier.principal == reserved("thalamus-harness")
            && carrier.targets.is_none()));
    assert!(!worker
        .carriers
        .iter()
        .any(|carrier| carrier.principal == Principal::Direct
            || carrier.principal == reserved(BROCA)));
    let broca = records
        .iter()
        .find(|record| record.scope_ref == fixture.task_ref("bg_broca"))
        .unwrap();
    assert!(broca
        .carriers
        .iter()
        .any(|carrier| carrier.principal == reserved(BROCA)));
    assert!(!broca
        .carriers
        .iter()
        .any(|carrier| carrier.principal == reserved("thalamus-harness")));
}

#[cfg(test)]
#[test]
fn the_bound_worker_runner_takes_precedence_over_the_harness_name() {
    let runner = crate::llm_runner_consumer::THALAMUS_MODULE_ID;
    let carriers = scope_carriers_with_runner(
        SessionScopeKind::Worker,
        ScopeHarness::Broca,
        CORE,
        Some(runner),
    );
    let aft = carriers
        .iter()
        .find(|carrier| carrier.principal == reserved(AFT))
        .unwrap();
    let targets = aft.targets.as_ref().unwrap();
    assert!(targets.iter().any(|target| target == runner));
    assert!(!targets.iter().any(|target| target == BROCA));
    assert!(carriers
        .iter()
        .any(|carrier| carrier.principal == reserved(runner) && carrier.targets.is_none()));
    assert!(!carriers
        .iter()
        .any(|carrier| carrier.principal == reserved(BROCA)));
}

#[cfg(test)]
#[test]
fn an_adopted_head_lists_its_runner_as_renderer_and_its_workers_do_not() {
    let row = |kind| SessionScopeRow {
        scope_ref: "2".repeat(32),
        kind,
        scope_epoch: 1,
        harness: ScopeHarness::OpenCode,
        agent_id: Some("agent_canary".into()),
        task_id: None,
        bound_session: None,
        parent: None,
        removed_at: None,
    };
    let head = row(SessionScopeKind::Head);
    assert!(
        rendering_carriers_for_runner_head(&head, None).is_empty(),
        "an OpenCode head with no runner binding has no renderer"
    );
    assert_eq!(
        rendering_carriers_for_runner_head(&head, Some("thalamus-harness")),
        vec![reserved("thalamus-harness")]
    );
    assert!(
        rendering_carriers_for_runner_head(
            &row(SessionScopeKind::Worker),
            Some("thalamus-harness")
        )
        .is_empty(),
        "a head's runner binding never makes the runner a renderer of worker text"
    );
    let broca_head = SessionScopeRow {
        harness: ScopeHarness::Broca,
        ..row(SessionScopeKind::Head)
    };
    assert_eq!(
        rendering_carriers_for_runner_head(&broca_head, Some(BROCA)),
        vec![reserved(BROCA)],
        "a runner already on the list is not listed twice"
    );
}

#[cfg(test)]
#[tokio::test]
async fn a_restart_resends_the_same_epochs() {
    let mut fixture = Fixture::new("restart");
    fixture.add_head("agent_head", "opencode", "ses_one");
    fixture.store().reconcile_session_scopes(5, WINDOW).unwrap();
    fixture.move_head("agent_head", "ses_two");
    let port = Arc::new(FakePort::default());
    let before = fixture.owner(&port);
    before.sync_once(1_000).await;
    fixture.launch("bg_worker", "ses_two", None);
    before.sync_once(1_001).await;
    let (_, last_before_restart) = port.calls().pop().unwrap();
    drop(before);

    fixture.reopen();
    let after_port = Arc::new(FakePort::default());
    let after = fixture.owner(&after_port);
    assert!(matches!(
        after.sync_once(2_000).await,
        SyncOutcome::Sent { .. }
    ));
    let (_, first_after_restart) = after_port.calls().pop().unwrap();
    assert_eq!(
        first_after_restart, last_before_restart,
        "the restarted owner re-sends the same set"
    );
    let head = fixture
        .store()
        .session_scope_for_agent("agent_head")
        .unwrap()
        .unwrap();
    let worker = fixture
        .store()
        .session_scope_for_task("bg_worker")
        .unwrap()
        .unwrap();
    let epoch_of = |scope_ref: &str| {
        first_after_restart
            .iter()
            .find(|record| record.scope_ref == scope_ref)
            .map(|record| record.scope_epoch)
    };
    assert_eq!(head.scope_epoch, 2, "the head moved once");
    assert_eq!(
        epoch_of(&head.scope_ref),
        Some(2),
        "the persisted epoch, unchanged"
    );
    assert_eq!(epoch_of(&worker.scope_ref), Some(worker.scope_epoch));
}

#[cfg(test)]
#[tokio::test]
async fn rename_full_sync_preserves_every_live_ref_and_epoch() {
    let mut fixture = Fixture::new("rename-full-sync");
    fixture.add_head("agent_head", "opencode", "ses_head");
    fixture.launch("rename_worker", "ses_head", None);
    let run = insert_run(&fixture, "rename-run", 331_000);
    fixture.store().start_run_scope(&run.run_id).unwrap();

    let legacy_port = Arc::new(FakePort::default());
    let mut legacy = fixture.owner(&legacy_port).with_scope_apply_supported(true);
    legacy.core_module_id = prefrontal_core::LEGACY_MODULE_ID.into();
    assert!(matches!(
        legacy.sync_once(1_000).await,
        SyncOutcome::Sent { scopes: 3, .. }
    ));
    let before = legacy_port.calls()[0].1.clone();
    drop(legacy);
    fixture.reopen();

    let new_port = Arc::new(FakePort::default());
    let renamed = fixture.owner(&new_port).with_scope_apply_supported(true);
    assert_eq!(renamed.core_module_id, prefrontal_core::MODULE_ID);
    assert!(matches!(
        renamed.sync_once(1_001).await,
        SyncOutcome::Sent { scopes: 3, .. }
    ));
    let calls = new_port.calls();
    assert_eq!(
        calls.len(),
        1,
        "the first connection sends one full snapshot"
    );
    let identities = |records: &[ScopeRecord]| {
        records
            .iter()
            .map(|record| (record.scope_ref.clone(), record.scope_epoch))
            .collect::<std::collections::BTreeSet<_>>()
    };
    assert_eq!(identities(&calls[0].1), identities(&before));
    assert_eq!(
        legacy_port.calls().len(),
        1,
        "no empty sync is sent for the former owner"
    );
    let wire = serde_json::to_string(&calls[0].1).unwrap();
    assert!(!wire.contains(prefrontal_core::LEGACY_MODULE_ID));
    assert!(wire.contains(prefrontal_core::MODULE_ID));
    assert!(calls[0]
        .1
        .iter()
        .filter_map(|record| record.parent.as_ref())
        .all(|parent| parent.owner == reserved(prefrontal_core::MODULE_ID)));
}

#[cfg(test)]
#[test]
fn cerebellum_carries_every_head_and_worker_scope_to_cingulate_and_nowhere_else() {
    let cerebellum_targets = |carriers: &[ScopeCarrier]| -> Vec<Option<Vec<String>>> {
        carriers
            .iter()
            .filter(|carrier| carrier.principal == reserved("cerebellum"))
            .map(|carrier| carrier.targets.clone())
            .collect()
    };
    let only_cingulate = vec![Some(vec!["cingulate".to_owned()])];
    for harness in [
        ScopeHarness::OpenCode,
        ScopeHarness::Pi,
        ScopeHarness::Broca,
    ] {
        assert_eq!(
            cerebellum_targets(&scope_carriers(SessionScopeKind::Head, harness, CORE)),
            only_cingulate,
            "{harness:?}"
        );
        // Selecting Cingulate as the consent provider must not add a
        // second Cerebellum entry or a second Cingulate target.
        for kind in [SessionScopeKind::Head, SessionScopeKind::Worker] {
            for provider in [None, Some("cingulate")] {
                assert_eq!(
                    cerebellum_targets(&consent_scope_carriers(kind, harness, CORE, provider)),
                    only_cingulate,
                    "{harness:?} {kind:?} {provider:?}"
                );
            }
        }
    }
}

/// AFT sends background command completions into a runner-hosted session as
/// a plan sender, so it must be able to open a route to that session's
/// runner under the session's scope. Without the target the daemon refuses
/// the route `scope_not_carrier` and every completion is lost.
#[cfg(test)]
#[test]
fn aft_reaches_claustrum_and_the_sessions_own_runner() {
    let aft_targets = |carriers: &[ScopeCarrier]| -> Vec<Vec<String>> {
        carriers
            .iter()
            .filter(|carrier| carrier.principal == reserved(AFT))
            .map(|carrier| carrier.targets.clone().unwrap())
            .collect()
    };
    let with = |runner: Option<&str>| -> Vec<Vec<String>> {
        let mut targets = vec![
            PLEXUS.to_owned(),
            CORE.to_owned(),
            CINGULATE.to_owned(),
            CLAUSTRUM.to_owned(),
        ];
        targets.extend(runner.map(str::to_owned));
        vec![targets]
    };
    for (harness, runner) in [
        (ScopeHarness::Broca, Some(BROCA)),
        (ScopeHarness::OpenCode2, Some("thalamus-harness")),
        (ScopeHarness::ClaudeCode, Some("thalamus-harness")),
        (ScopeHarness::Pi, Some("thalamus-harness")),
        (ScopeHarness::OpenCode, None),
    ] {
        for kind in [SessionScopeKind::Head, SessionScopeKind::Worker] {
            assert!(
                aft_targets(&scope_carriers(kind, harness, CORE))[0]
                    .contains(&CLAUSTRUM.to_owned()),
                "{harness:?} {kind:?}"
            );
            assert_eq!(
                aft_targets(&scope_carriers(kind, harness, CORE)),
                with(runner),
                "{harness:?} {kind:?}"
            );
            assert_eq!(
                aft_targets(&consent_scope_carriers(
                    kind,
                    harness,
                    CORE,
                    Some("scratch-consent")
                )),
                with(runner),
                "a consent provider leaves AFT's targets alone: {harness:?} {kind:?}"
            );
        }
    }
}

#[cfg(test)]
#[test]
fn entorhinal_carries_only_head_scopes_to_cingulate() {
    let entorhinal_targets = |carriers: &[ScopeCarrier]| -> Vec<Option<Vec<String>>> {
        carriers
            .iter()
            .filter(|carrier| carrier.principal == reserved("entorhinal"))
            .map(|carrier| carrier.targets.clone())
            .collect()
    };
    let only_cingulate = vec![Some(vec![CINGULATE.to_owned()])];
    for harness in [
        ScopeHarness::OpenCode,
        ScopeHarness::Pi,
        ScopeHarness::Broca,
    ] {
        let head = scope_carriers(SessionScopeKind::Head, harness, CORE);
        assert_eq!(entorhinal_targets(&head), only_cingulate, "{harness:?}");
        let worker = scope_carriers(SessionScopeKind::Worker, harness, CORE);
        assert!(
            entorhinal_targets(&worker).is_empty(),
            "workers have no agent identity: {harness:?}"
        );

        for provider in [None, Some(CINGULATE), Some("scratch-consent")] {
            let bound_head =
                consent_scope_carriers(SessionScopeKind::Head, harness, CORE, provider);
            let entorhinal = entorhinal_targets(&bound_head);
            assert_eq!(entorhinal.len(), 1, "no duplicate carrier: {harness:?}");
            let targets = entorhinal[0].as_ref().unwrap();
            assert_eq!(targets[0], CINGULATE);
            if let Some(provider) = provider.filter(|provider| *provider != CINGULATE) {
                assert_eq!(targets, &[CINGULATE.to_owned(), provider.to_owned()]);
            } else {
                assert_eq!(targets, &[CINGULATE.to_owned()]);
            }

            let bound_worker =
                consent_scope_carriers(SessionScopeKind::Worker, harness, CORE, provider);
            assert!(
                entorhinal_targets(&bound_worker).is_empty(),
                "provider binding never gives workers this carrier: {harness:?}"
            );
        }
    }
}

#[cfg(test)]
#[test]
fn plexus_keeps_cingulate_when_consent_provider_is_selected() {
    for (provider, expected) in [
        (
            "scratch-consent",
            vec![CORE, CINGULATE, STRIATUM, "scratch-consent"],
        ),
        (CINGULATE, vec![CORE, CINGULATE, STRIATUM]),
    ] {
        let carriers = consent_scope_carriers(
            SessionScopeKind::Head,
            ScopeHarness::OpenCode,
            CORE,
            Some(provider),
        );
        let plexus = carriers
            .iter()
            .find(|carrier| carrier.principal == reserved(PLEXUS))
            .unwrap();
        let targets = plexus.targets.as_ref().unwrap();
        assert_eq!(targets, &expected);
        assert_eq!(
            targets.iter().collect::<HashSet<_>>().len(),
            targets.len(),
            "Plexus targets contain no duplicates for provider {provider}"
        );
    }
}

#[cfg(test)]
#[tokio::test]
async fn settle_cancel_and_reject_each_drop_the_worker_from_the_synced_set() {
    let fixture = Fixture::new("removal");
    for task in ["bg_settle", "bg_cancel", "bg_reject"] {
        fixture.launch(task, "ses_parent", None);
    }
    let port = Arc::new(FakePort::default());
    let owner = fixture.owner(&port);
    owner.sync_once(1_000).await;
    assert_eq!(port.calls().last().unwrap().1.len(), 3);

    let expect_dropped = |task: &str, label: &str| {
        let calls = port.calls();
        let (_, sent) = calls.last().unwrap();
        assert!(
            !sent_refs(sent).contains(&fixture.task_ref(task)),
            "{label} must leave the worker's scope out of the next sync"
        );
        sent.len()
    };

    fixture.terminalize("bg_cancel", "cancelled");
    owner.sync_once(1_001).await;
    assert_eq!(expect_dropped("bg_cancel", "cancel"), 2);

    fixture.terminalize("bg_reject", "completed");
    fixture
        .store()
        .mark_finalized_if_terminal(
            "bg_reject",
            FinalizeDisposition::Reject {
                notes: "no".into(),
                demand: None,
            },
            40,
        )
        .unwrap();
    owner.sync_once(1_002).await;
    assert_eq!(expect_dropped("bg_reject", "reject"), 1);

    fixture.terminalize("bg_settle", "completed");
    owner.sync_once(1_003).await;
    assert_eq!(
        port.calls().len(),
        3,
        "completing a run keeps the scope, so nothing changed to send"
    );
    fixture
        .store()
        .mark_finalized_if_terminal("bg_settle", FinalizeDisposition::Accept, 50)
        .unwrap();
    owner.sync_once(1_004).await;
    assert_eq!(expect_dropped("bg_settle", "settle"), 0);
}

#[cfg(test)]
#[tokio::test]
async fn a_stale_sync_is_reread_and_retried_with_a_fresh_generation() {
    let fixture = Fixture::new("stale");
    fixture.launch("bg_worker", "ses_parent", None);
    let port = Arc::new(FakePort::default().reply(refused(SCOPE_SYNC_STALE)));
    let owner = fixture.owner(&port);
    let outcome = owner.sync_once(1_000).await;
    let calls = port.calls();
    assert_eq!(calls.len(), 2, "one refused sync, one retry");
    assert!(
        calls[1].0 > calls[0].0,
        "the retry carries a fresh generation"
    );
    assert_eq!(calls[0].1, calls[1].1);
    assert_eq!(
        outcome,
        SyncOutcome::Sent {
            generation: calls[1].0,
            scopes: 1,
            refused: Vec::new()
        }
    );
}

#[cfg(test)]
#[tokio::test]
async fn not_authority_degrades_to_unscoped_with_one_unavailable_log_line() {
    let fixture = Fixture::new("authority");
    fixture.launch("bg_worker", "ses_parent", None);
    let port = Arc::new(FakePort::default().reply(refused(SCOPE_SYNC_NOT_AUTHORITY)));
    let lines = Arc::new(Mutex::new(Vec::new()));
    let owner = fixture.owner(&port).with_log(logged(&lines));
    assert_eq!(
        owner.sync_once(1_000).await,
        SyncOutcome::Unscoped(UnscopedReason::NotAuthority)
    );
    fixture.launch("bg_second", "ses_parent", None);
    assert_eq!(
        owner.sync_once(1_001).await,
        SyncOutcome::Unscoped(UnscopedReason::NotAuthority)
    );
    assert_eq!(port.calls().len(), 1, "nothing is sent once unscoped");
    let lines = lines.lock().unwrap();
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(lines[0].contains("cause=initial"), "{lines:?}");
    assert!(lines[1].contains("unscoped"), "{lines:?}");
}

#[cfg(test)]
#[tokio::test]
async fn an_old_daemon_degrades_to_unscoped_with_one_unavailable_log_line() {
    let fixture = Fixture::new("unsupported");
    fixture.launch("bg_worker", "ses_parent", None);
    let port =
        Arc::new(FakePort::default().reply(Err(ScopeCallError::NotSupported { op: "scope.sync" })));
    let lines = Arc::new(Mutex::new(Vec::new()));
    let owner = fixture.owner(&port).with_log(logged(&lines));
    assert_eq!(
        owner.sync_once(1_000).await,
        SyncOutcome::Unscoped(UnscopedReason::NotSupported)
    );
    assert_eq!(
        owner.sync_once(1_001).await,
        SyncOutcome::Unscoped(UnscopedReason::NotSupported)
    );
    assert_eq!(owner.unscoped_reason(), Some(UnscopedReason::NotSupported));
    assert_eq!(port.calls().len(), 1);
    let lines = lines.lock().unwrap();
    assert_eq!(lines.len(), 2, "{lines:?}");
    assert!(lines[0].contains("cause=initial"), "{lines:?}");
    assert!(lines[1].contains("scope.sync unavailable"), "{lines:?}");
}

#[cfg(test)]
#[tokio::test]
async fn a_refused_record_is_named_and_retried_before_the_set_can_be_unchanged() {
    let fixture = Fixture::new("unchanged");
    fixture.launch("bg_worker", "ses_parent", None);
    let worker_ref = fixture.task_ref("bg_worker");
    let port = Arc::new(FakePort::default().reply(Ok(AcceptedSync {
        generation: 1_000,
        results: vec![ScopeRecordResult {
            scope_ref: worker_ref.clone(),
            scope_epoch: 1,
            outcome: ScopeRecordOutcome::Refused,
            code: Some("scope_parent_not_permitted".into()),
            message: Some("test".into()),
            version: None,
            parent_state: None,
        }],
        ended: Vec::new(),
    })));
    let lines = Arc::new(Mutex::new(Vec::new()));
    let owner = fixture.owner(&port).with_log(logged(&lines));
    assert_eq!(
        owner.sync_once(1_000).await,
        SyncOutcome::Sent {
            generation: 1_000,
            scopes: 1,
            refused: vec![(worker_ref.clone(), "scope_parent_not_permitted".into())]
        }
    );
    assert!(lines
        .lock()
        .unwrap()
        .iter()
        .any(|line| line.contains(&worker_ref) && line.contains("scope_parent_not_permitted")));
    assert!(
        matches!(owner.sync_once(1_001).await, SyncOutcome::Sent { refused, .. } if refused.is_empty())
    );
    wait_until_synced(
        owner.synced_view(),
        &worker_ref,
        1,
        Duration::from_millis(10),
    )
    .await
    .unwrap();
    assert_eq!(owner.sync_once(1_002).await, SyncOutcome::Unchanged);
    assert_eq!(port.calls().len(), 2);
}

#[cfg(test)]
#[tokio::test]
async fn a_daemon_that_does_not_answer_is_retried_on_the_next_pass() {
    let fixture = Fixture::new("timeout");
    fixture.launch("bg_worker", "ses_parent", None);
    let port = Arc::new(
        FakePort::default()
            .reply(Err(ScopeCallError::Timeout))
            .reply(Err(ScopeCallError::ConnectionClosed)),
    );
    let lines = Arc::new(Mutex::new(Vec::new()));
    let owner = fixture.owner(&port).with_log(logged(&lines));
    assert!(matches!(
        owner.sync_once(1_000).await,
        SyncOutcome::Deferred(_)
    ));
    assert!(matches!(
        owner.sync_once(1_001).await,
        SyncOutcome::Deferred(_)
    ));
    assert!(matches!(
        owner.sync_once(1_002).await,
        SyncOutcome::Sent { .. }
    ));
    let lines = lines.lock().unwrap();
    assert_eq!(
        lines
            .iter()
            .filter(|line| line.contains("deferred"))
            .count(),
        1,
        "an outage is logged once: {lines:?}"
    );
}
