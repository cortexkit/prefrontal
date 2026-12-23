use super::*;
use crate::projects_consumer::{ProjectsConsumer, ProjectsResolveResult, SharedProjectsConsumer};
use std::future::Future;
use std::path::Path;
use std::pin::Pin;

fn same_directory(left: &str, right: &str) -> bool {
    prefrontal_process::paths_equal(Path::new(left), Path::new(right))
}

fn assert_workdir(actual: Option<&str>, expected: &str) {
    let actual = actual.expect("scope must have a workdir");
    assert!(
        same_directory(actual, expected),
        "workdir {actual:?} must identify {expected:?}"
    );
}

fn assert_queries(projects: &Entorhinal, expected: &str) {
    let queries = projects.queries.lock().unwrap();
    assert_eq!(queries.len(), 1, "{queries:?}");
    assert_workdir(Some(&queries[0]), expected);
}

struct Entorhinal {
    path: String,
    mode: Mutex<&'static str>,
    queries: Mutex<Vec<String>>,
}

impl ProjectsConsumer for Entorhinal {
    fn resolve<'a>(
        &'a self,
        path: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<ProjectsResolveResult>> + Send + 'a>> {
        Box::pin(async move {
            self.queries.lock().unwrap().push(path.into());
            let mode = *self.mode.lock().unwrap();
            if mode == "down" {
                return None;
            }
            Some(ProjectsResolveResult {
                project_id: if mode == "empty" {
                    ""
                } else if same_directory(path, &self.path) {
                    "project-for-workdir"
                } else {
                    "project-for-other-folder"
                }
                .into(),
                via: Some(
                    if mode == "implicit" {
                        "implicit"
                    } else {
                        "registered"
                    }
                    .into(),
                ),
                workspace_id: None,
                workspace_root: None,
                generation: None,
                implicit: None,
            })
        })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

struct LocationFixture {
    fixture: Fixture,
    port: Arc<DaemonPort>,
    projects: Arc<Entorhinal>,
    root: String,
    head: SessionScopeRow,
}

impl LocationFixture {
    async fn new(label: &str, harness: &str, mode: &'static str) -> Self {
        Self::build(label, harness, mode, true).await
    }

    /// An OpenCode head whose residence does not name a folder uses the single
    /// root recorded for its project in `agent_placement`.
    async fn plugin_head(label: &str) -> Self {
        let f = Self::build(label, "opencode", "registered", false).await;
        f.fixture.sql(
            "INSERT INTO agent_placement(project_id,roots_json) VALUES ('agent_head',json_array(?1))",
            &[&f.root],
        );
        f
    }

    async fn build(
        label: &str,
        harness: &str,
        mode: &'static str,
        root_on_residence: bool,
    ) -> Self {
        let fixture = Fixture::new(label);
        let root = std::fs::canonicalize(fixture.scratch.path())
            .unwrap()
            .to_string_lossy()
            .into_owned();
        fixture.add_head("agent_head", harness, "ses_head");
        let address = if harness == "pi" {
            json!({"v":1,"route":"pi_plugin","session":"ses_head","registration_id":"registration","project_root":root,"connection_epoch":1,"generation":1})
        } else {
            json!({"version":1,"server":"srv","session":"ses_head","project_root":root})
        };
        if root_on_residence {
            fixture.sql(
                "UPDATE agent SET residence_address_json=?1 WHERE agent_id='agent_head'",
                &[&address.to_string()],
            );
        }
        fixture
            .store()
            .reconcile_session_scopes(1_000, WINDOW)
            .unwrap();
        let head = fixture
            .store()
            .session_scope_for_agent("agent_head")
            .unwrap()
            .unwrap();
        let projects = Arc::new(Entorhinal {
            path: root.clone(),
            mode: Mutex::new(mode),
            queries: Mutex::new(vec![]),
        });
        let port = DaemonPort::new().await;
        assert!(port
            .capabilities
            .iter()
            .any(|cap| cap == subc_protocol::scope::SCOPE_WORKDIR_CAPABILITY));
        Self {
            fixture,
            port,
            projects,
            root,
            head,
        }
    }

    fn owner(&self, advertised: bool) -> ScopeOwner<Arc<DaemonPort>> {
        let mut owner = ScopeOwner::new(self.fixture.store().clone(), self.port.clone(), CORE)
            .with_scope_apply_supported(true)
            .with_scope_workdir(
                advertised,
                SharedProjectsConsumer::new(self.projects.clone()),
            );
        owner.coordinator = self.fixture.coordinator.clone();
        owner.clock = Arc::new(|now| now);
        owner
    }

    async fn stamp(&self, reference: &str) -> subc_protocol::scope::ScopeStamp {
        self.port
            .scope_metadata(reserved(CORE), reference.into())
            .await
            .unwrap()
            .unwrap()
    }

    fn worker(&self) -> SessionScopeRow {
        self.fixture.launch("worker", "ses_head", Some("pi"));
        self.fixture.sql("UPDATE manager_task SET worktree_json=?1,parent_directory=?2 WHERE background_task_id='worker'",
            &[&json!({"path":self.root,"projectIdHint":"wrong-launch-id","repoRoot":"/other-folder"}).to_string(), "/other-folder"]);
        self.fixture
            .store()
            .session_scope_for_task("worker")
            .unwrap()
            .unwrap()
    }

    async fn sync(&self, owner: &ScopeOwner<Arc<DaemonPort>>) {
        match owner.sync_once(1_000).await {
            SyncOutcome::Sent { refused, .. } => assert!(refused.is_empty(), "{refused:?}"),
            SyncOutcome::Unchanged => {}
            other => panic!("scope sync failed: {other:?}"),
        }
    }
}

#[tokio::test]
async fn rootless_head_scope_keeps_the_registered_project_id_and_private_workdir() {
    let f = LocationFixture::build("workdir-rootless-head", "opencode", "registered", false).await;
    f.fixture.sql(
        "INSERT INTO agent_placement(project_id,roots_json,rootless)
         SELECT project_id,'[]',1 FROM agent WHERE agent_id='agent_head'",
        &[],
    );
    let owner = f.owner(true);
    f.sync(&owner).await;
    let workspace = f.fixture.scratch.path().join("agents/agent_head/workspace");
    let stamp = f.stamp(&f.head.scope_ref).await;
    assert_workdir(stamp.workdir.as_deref(), workspace.to_str().unwrap());
    let agent = f
        .fixture
        .store()
        .get_agent_row("agent_head")
        .unwrap()
        .unwrap();
    assert_eq!(stamp.project_id, agent.project_id);
    assert!(f.projects.queries.lock().unwrap().is_empty());
}

#[tokio::test]
async fn workspace_head_scope_publishes_workspace_workdir_without_claiming_a_project() {
    let f = LocationFixture::new("workdir-workspace-head", "broca", "registered").await;
    f.fixture.sql(
        "UPDATE agent SET role='workspace_head', project_id=NULL, workspace_id='workspace-a',
            residence_address_json=?1
         WHERE agent_id='agent_head'",
        &[&json!({"session":"alfonso:head:agent_head","project_root":f.root}).to_string()],
    );
    assert_eq!(
        f.projects.resolve(&f.root).await.unwrap().project_id,
        "project-for-workdir"
    );
    f.projects.queries.lock().unwrap().clear();

    let owner = f.owner(true);
    f.sync(&owner).await;
    let stamp = f.stamp(&f.head.scope_ref).await;
    assert_workdir(stamp.workdir.as_deref(), &f.root);
    assert_eq!(stamp.project_id, None);
    assert!(f.projects.queries.lock().unwrap().is_empty());
}

#[tokio::test]
async fn advertised_worker_uses_entorhinal_answer_for_its_worktree() {
    let f = LocationFixture::new("workdir-worker", "opencode", "registered").await;
    let worker = f.worker();
    let owner = f.owner(true);
    f.sync(&owner).await;
    let stamp = f.stamp(&worker.scope_ref).await;
    assert_workdir(stamp.workdir.as_deref(), f.root.as_str());
    assert_eq!(stamp.project_id.as_deref(), Some("project-for-workdir"));
    assert_queries(&f.projects, &f.root);
    assert_eq!(
        f.projects
            .resolve("/other-folder")
            .await
            .unwrap()
            .project_id,
        "project-for-other-folder"
    );
}

#[tokio::test]
async fn advertised_codemode_inherits_parent_on_apply_and_sync() {
    let f = LocationFixture::new("workdir-codemode", "pi", "registered").await;
    let owner = f.owner(true);
    f.sync(&owner).await;
    let run = f
        .fixture
        .store()
        .insert_owned_run_scope(&prefrontal_core_store::run_scope::NewOwnedRunScope {
            run_id: "location-run".into(),
            outer_call_key: None,
            owner: prefrontal_core_store::run_scope::RunScopeOwner::Head("agent_head".into()),
            invoking_ref: f.head.scope_ref.clone(),
            invoking_epoch: f.head.scope_epoch,
            expires_at_ms: now_ms() + 60_000,
            catalog_json: "[]".into(),
        })
        .unwrap()
        .row;
    let record = run_scope_record(&run).unwrap();
    let generation = owner.next_generation(1_001);
    let reply = owner
        .apply_run_scope(generation, RunScopeChange::Open(record))
        .await
        .unwrap();
    assert_eq!(reply.results[0].outcome, ScopeRecordOutcome::Created);
    f.fixture.store().start_run_scope(&run.run_id).unwrap();
    let stamp = f.stamp(&run.scope_ref).await;
    assert_workdir(stamp.workdir.as_deref(), f.root.as_str());
    assert_eq!(stamp.project_id.as_deref(), Some("project-for-workdir"));
    f.sync(&owner).await;
    assert_eq!(f.stamp(&run.scope_ref).await, stamp);
    assert_queries(&f.projects, &f.root);
}

/// An OpenCode plugin head's own scope names no folder, but a codemode run it opens
/// must: Basal binds the run's tool routes without project fields, so a provider that
/// reads the folder from the scope (core among them) would otherwise see none and
/// refuse the route. The run takes the head's project folder.
#[tokio::test]
async fn codemode_run_under_an_opencode_head_carries_the_heads_project_folder() {
    let f = LocationFixture::plugin_head("workdir-codemode-opencode").await;
    let owner = f.owner(true);
    f.sync(&owner).await;
    assert_eq!(f.stamp(&f.head.scope_ref).await.workdir, None);
    let run = f
        .fixture
        .store()
        .insert_owned_run_scope(&prefrontal_core_store::run_scope::NewOwnedRunScope {
            run_id: "opencode-run".into(),
            outer_call_key: None,
            owner: prefrontal_core_store::run_scope::RunScopeOwner::Head("agent_head".into()),
            invoking_ref: f.head.scope_ref.clone(),
            invoking_epoch: f.head.scope_epoch,
            expires_at_ms: now_ms() + 60_000,
            catalog_json: "[]".into(),
        })
        .unwrap()
        .row;
    let record = run_scope_record(&run).unwrap();
    let generation = owner.next_generation(1_001);
    let reply = owner
        .apply_run_scope(generation, RunScopeChange::Open(record))
        .await
        .unwrap();
    assert_eq!(reply.results[0].outcome, ScopeRecordOutcome::Created);
    f.fixture.store().start_run_scope(&run.run_id).unwrap();
    let stamp = f.stamp(&run.scope_ref).await;
    assert_workdir(stamp.workdir.as_deref(), f.root.as_str());
    assert_eq!(stamp.project_id.as_deref(), Some("project-for-workdir"));
    f.sync(&owner).await;
    assert_eq!(f.stamp(&run.scope_ref).await, stamp);
}

/// A flow read lets Basal read a flow's files through AFT under its head. AFT reads
/// the folder from the scope, so a flow read under an OpenCode plugin head, whose own
/// scope names none, must carry the head's project folder too, on apply and on sync.
#[tokio::test]
async fn flow_read_under_an_opencode_head_carries_the_heads_project_folder() {
    use subc_protocol::scope::{ScopeCarrier, ScopeKind, ScopeParent};
    let f = LocationFixture::plugin_head("workdir-flow-read-opencode").await;
    let owner = f.owner(true);
    f.sync(&owner).await;
    assert_eq!(f.stamp(&f.head.scope_ref).await.workdir, None);
    let core = subc_protocol::Principal::Reserved {
        module_id: prefrontal_core::MODULE_ID.into(),
    };
    let record = ScopeRecord::new("flow-read/call-1", 1, ScopeKind::Ephemeral)
        .with_parent(Some(ScopeParent::new(
            core,
            f.head.scope_ref.clone(),
            f.head.scope_epoch,
        )))
        .with_expires_at_ms(Some(now_ms() as u64 + 60_000))
        .with_attributes(
            subc_protocol::scope::ScopeAttributes::new()
                .with_agent_id(Some("agent_head".into()))
                .with_delegates(true),
        )
        .with_carriers(vec![ScopeCarrier::new(
            subc_protocol::Principal::Reserved {
                module_id: "basal".into(),
            },
        )
        .with_targets(Some(vec!["aft".into()]))]);
    owner
        .coordinator()
        .flow_reads
        .lock()
        .unwrap()
        .insert(record.scope_ref.clone(), record.clone());
    let generation = owner.next_generation(1_001);
    let reply = owner
        .apply_run_scope(generation, RunScopeChange::Open(record.clone()))
        .await
        .unwrap();
    assert_eq!(reply.results[0].outcome, ScopeRecordOutcome::Created);
    let stamp = f.stamp(&record.scope_ref).await;
    assert_workdir(stamp.workdir.as_deref(), f.root.as_str());
    assert_eq!(stamp.project_id.as_deref(), Some("project-for-workdir"));
    f.sync(&owner).await;
    assert_eq!(f.stamp(&record.scope_ref).await, stamp);
}

#[tokio::test]
async fn unadvertised_scope_records_are_byte_identical() {
    let f = LocationFixture::new("workdir-legacy", "pi", "registered").await;
    let worker = f.worker();
    let run = f
        .fixture
        .store()
        .insert_owned_run_scope(&prefrontal_core_store::run_scope::NewOwnedRunScope {
            run_id: "legacy-run".into(),
            outer_call_key: None,
            owner: prefrontal_core_store::run_scope::RunScopeOwner::Head("agent_head".into()),
            invoking_ref: f.head.scope_ref.clone(),
            invoking_epoch: f.head.scope_epoch,
            expires_at_ms: now_ms() + 60_000,
            catalog_json: "[]".into(),
        })
        .unwrap()
        .row;
    f.fixture.store().start_run_scope(&run.run_id).unwrap();
    let owner = f.owner(false);
    let mut set = owner.read_set(1_000).unwrap();
    assert_eq!(set.len(), 3);
    for reference in [&f.head.scope_ref, &worker.scope_ref, &run.scope_ref] {
        assert!(set.iter().any(|record| &record.scope_ref == reference));
    }
    let before = serde_json::to_vec(&set).unwrap();
    owner.decorate_set(&mut set).await.unwrap();
    assert_eq!(serde_json::to_vec(&set).unwrap(), before);
    f.sync(&owner).await;
    for record in set {
        let stamp = f.stamp(&record.scope_ref).await;
        assert_eq!((stamp.workdir, stamp.project_id), (None, None));
    }
    assert!(f.projects.queries.lock().unwrap().is_empty());
}

#[tokio::test]
async fn admitted_launch_folder_is_not_the_parent_provider_directory() {
    let f = LocationFixture::new("workdir-admission", "opencode", "registered").await;
    f.fixture
        .store()
        .record_task(
            &RecordTaskInput {
                background_task_id: "admitted-worker".into(),
                scope_workdir: Some(f.root.clone()),
                parent_session_id: Some("ses_head".into()),
                parent_directory: Some("/other-folder".into()),
                substrate: Some("broca".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    let worker = f
        .fixture
        .store()
        .session_scope_for_task("admitted-worker")
        .unwrap()
        .unwrap();
    f.sync(&f.owner(true)).await;
    let stamp = f.stamp(&worker.scope_ref).await;
    assert_workdir(stamp.workdir.as_deref(), f.root.as_str());
    assert_eq!(stamp.project_id.as_deref(), Some("project-for-workdir"));
    assert_queries(&f.projects, &f.root);
}

/// A launch records the predicted checkout on the scope row; this folder stands
/// in for it. It exists so the daemon accepts it as a workdir when a test
/// publishes it.
fn predicted_checkout(f: &LocationFixture) -> String {
    let path = std::path::Path::new(&f.root).join("bg_predicted");
    std::fs::create_dir_all(&path).unwrap();
    path.to_string_lossy().into_owned()
}

#[tokio::test]
async fn pool_adopted_worker_stamps_its_pool_slot_not_the_predicted_checkout() {
    let f = LocationFixture::new("workdir-pool-slot", "opencode", "registered").await;
    let predicted = predicted_checkout(&f);
    f.fixture
        .store()
        .record_task(
            &RecordTaskInput {
                background_task_id: "pooled-worker".into(),
                scope_workdir: Some(predicted.clone()),
                parent_session_id: Some("ses_head".into()),
                substrate: Some("broca".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    // Pool adoption rewrote the task's checkout after launch stored the
    // predicted folder on the scope row.
    f.fixture.sql(
        "UPDATE manager_task SET worktree_json=?1 WHERE background_task_id='pooled-worker'",
        &[&json!({"path": f.root, "repoRoot": "/other-folder"}).to_string()],
    );
    let worker = f
        .fixture
        .store()
        .session_scope_for_task("pooled-worker")
        .unwrap()
        .unwrap();
    assert_eq!(
        f.fixture
            .store()
            .session_scope_workdir(&worker.scope_ref)
            .unwrap()
            .as_deref(),
        Some(predicted.as_str())
    );
    let owner = f.owner(true);
    let mut set = owner.read_set(1_000).unwrap();
    owner.decorate_set(&mut set).await.unwrap();
    let record = set
        .iter()
        .find(|record| record.scope_ref == worker.scope_ref)
        .unwrap();
    assert_workdir(record.workdir.as_deref(), f.root.as_str());
    f.sync(&owner).await;
    let stamp = f.stamp(&worker.scope_ref).await;
    assert_workdir(stamp.workdir.as_deref(), f.root.as_str());
    assert_eq!(stamp.project_id.as_deref(), Some("project-for-workdir"));
}

#[tokio::test]
async fn pool_adoption_after_publication_restamps_the_worker_at_the_next_epoch() {
    use prefrontal_core::manager::store::{WorktreePoolAdoptionOutcome, WorktreePoolState};
    let f = LocationFixture::new("workdir-pool-epoch", "opencode", "registered").await;
    let predicted = predicted_checkout(&f);
    let planned = json!({
        "path": predicted,
        "branch": "alfonso/task/queued-worker",
        "baseSha": "base",
        "repoRoot": "/repo",
        "projectId": "fixture-project",
        "projectIdProvisional": false,
        "projectIdProvisionalSince": null,
        "pendingCreate": true
    });
    let task = f
        .fixture
        .store()
        .record_task(
            &RecordTaskInput {
                background_task_id: "queued-worker".into(),
                scope_workdir: Some(predicted.clone()),
                parent_session_id: Some("ses_head".into()),
                substrate: Some("broca".into()),
                task_state: Some("starting".into()),
                status_snapshot: "starting".into(),
                worktree_json: Some(planned.to_string()),
                ..Default::default()
            },
            10,
        )
        .unwrap();
    let worker = f
        .fixture
        .store()
        .session_scope_for_task("queued-worker")
        .unwrap()
        .unwrap();
    let owner = f.owner(true);
    // The queued worker's scope is published before its checkout exists.
    f.sync(&owner).await;
    let before = f.stamp(&worker.scope_ref).await;
    assert_workdir(before.workdir.as_deref(), predicted.as_str());
    assert_eq!(
        before.project_id.as_deref(),
        Some("project-for-other-folder")
    );

    let store = f.fixture.store();
    let slot = store
        .reserve_worktree_pool_slot("/repo", "/pool/repo-key", "alfonso/pool/", "fill", 1000)
        .unwrap();
    store
        .transition_worktree_pool(
            slot.pool_id,
            slot.row_version,
            WorktreePoolState::Reserved,
            WorktreePoolState::Filling,
            1001,
        )
        .unwrap();
    store
        .publish_worktree_pool_ready(slot.pool_id, 2, "fill", "pool-sha", "digest", 1002)
        .unwrap();
    store
        .claim_worktree_pool_acquire(slot.pool_id, 3, "{}", 1003)
        .unwrap();
    let mut adopted = planned.clone();
    adopted["path"] = json!(f.root);
    adopted["pendingCreate"] = json!(false);
    assert!(matches!(
        store
            .adopt_worktree_pool_slot(
                "queued-worker",
                task.worktree_version,
                &predicted,
                &adopted.to_string(),
                slot.pool_id,
                4,
                1004,
            )
            .unwrap(),
        WorktreePoolAdoptionOutcome::Applied { .. }
    ));

    f.sync(&owner).await;
    let after = f.stamp(&worker.scope_ref).await;
    assert_eq!(after.scope_epoch, before.scope_epoch + 1);
    assert_workdir(after.workdir.as_deref(), f.root.as_str());
    assert_eq!(after.project_id.as_deref(), Some("project-for-workdir"));
}

async fn no_project(mode: &'static str) {
    let f = LocationFixture::new(mode, "opencode", mode).await;
    let worker = f.worker();
    f.sync(&f.owner(true)).await;
    let stamp = f.stamp(&worker.scope_ref).await;
    assert_workdir(stamp.workdir.as_deref(), f.root.as_str());
    assert_eq!(stamp.project_id, None);
    assert_queries(&f.projects, &f.root);
}

#[tokio::test]
async fn implicit_project_sends_only_workdir() {
    no_project("implicit").await;
}
#[tokio::test]
async fn empty_project_sends_only_workdir() {
    no_project("empty").await;
}
#[tokio::test]
async fn entorhinal_down_sends_only_workdir() {
    no_project("down").await;
}

#[tokio::test]
async fn opencode_head_never_guesses_a_folder_or_project() {
    let f = LocationFixture::new("workdir-opencode", "opencode", "registered").await;
    f.sync(&f.owner(true)).await;
    let stamp = f.stamp(&f.head.scope_ref).await;
    assert_eq!((stamp.workdir, stamp.project_id), (None, None));
    assert!(f.projects.queries.lock().unwrap().is_empty());
}

/// An OpenCode 2 head is written with its folder on the residence, and its
/// scope's first epoch is published then, before any runner binding exists.
/// That first epoch must already carry the folder: a runner refuses to create
/// the head's session under a scope that names none, and a live epoch's folder
/// can't be added later.
#[tokio::test]
async fn opencode2_head_publishes_its_residence_folder_on_the_first_epoch() {
    let f = LocationFixture::new("workdir-opencode2", "opencode2", "registered").await;
    f.fixture.sql(
        "UPDATE agent SET residence_address_json=?1 WHERE agent_id='agent_head'",
        &[&json!({"session":"ses_head","project_root":f.root}).to_string()],
    );
    f.sync(&f.owner(true)).await;
    let stamp = f.stamp(&f.head.scope_ref).await;
    assert_workdir(stamp.workdir.as_deref(), f.root.as_str());
    assert_eq!(stamp.project_id.as_deref(), Some("project-for-workdir"));
}

/// A Claude Code head is started by a runner the same way, so its first epoch
/// must carry the residence folder too. Without it the runner refuses
/// `harness.host_start` with `workdir_required`.
#[tokio::test]
async fn claude_code_head_publishes_its_residence_folder_on_the_first_epoch() {
    let f = LocationFixture::new("workdir-claude-code", "claude-code", "registered").await;
    f.fixture.sql(
        "UPDATE agent SET residence_address_json=?1 WHERE agent_id='agent_head'",
        &[&json!({"session":"ses_head","project_root":f.root}).to_string()],
    );
    f.sync(&f.owner(true)).await;
    let stamp = f.stamp(&f.head.scope_ref).await;
    assert_workdir(stamp.workdir.as_deref(), f.root.as_str());
    assert_eq!(stamp.project_id.as_deref(), Some("project-for-workdir"));
}

#[tokio::test]
async fn noncanonical_workdir_does_not_trigger_a_second_sync() {
    let f = LocationFixture::new("workdir-noncanonical", "claude-code", "registered").await;
    let ordinary = prefrontal_process::strip_windows_verbatim_prefix(Path::new(&f.root));
    let alias = ordinary.join(".");
    assert_ne!(alias.as_os_str(), ordinary.as_os_str());
    f.fixture.sql(
        "UPDATE agent SET residence_address_json=?1 WHERE agent_id='agent_head'",
        &[&json!({"session":"ses_head","project_root":alias}).to_string()],
    );

    let owner = f.owner(true);
    f.sync(&owner).await;
    let initial = f.stamp(&f.head.scope_ref).await;
    assert_workdir(initial.workdir.as_deref(), &f.root);
    assert_eq!(initial.project_id.as_deref(), Some("project-for-workdir"));
    assert_eq!(owner.sync_once(1_000).await, SyncOutcome::Unchanged);
    let published = f.port.syncs.lock().unwrap();
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].0[0].workdir, initial.workdir);
}

#[tokio::test]
async fn unresolved_workdir_is_left_for_the_daemon_to_refuse() {
    let f = LocationFixture::new("workdir-unresolved", "claude-code", "down").await;
    let invalid = format!("{}\0", f.root);
    f.fixture.sql(
        "UPDATE agent SET residence_address_json=?1 WHERE agent_id='agent_head'",
        &[&json!({"session":"ses_head","project_root":invalid}).to_string()],
    );

    let owner = f.owner(true);
    let SyncOutcome::Sent { refused, .. } = owner.sync_once(1_000).await else {
        panic!("expected a sync with a refusal");
    };
    assert_eq!(
        refused,
        [(f.head.scope_ref.clone(), "invalid_workdir".into())]
    );
    let published = f.port.syncs.lock().unwrap();
    assert_eq!(published[0].0[0].workdir.as_deref(), Some(invalid.as_str()));
}

#[tokio::test]
async fn late_residence_workdir_advances_a_folderless_head_once() {
    let f =
        LocationFixture::build("workdir-late-residence", "claude-code", "registered", false).await;
    f.fixture.sql(
        "UPDATE agent SET residence_address_json=?1 WHERE agent_id='agent_head'",
        &[&json!({"session":"ses_head"}).to_string()],
    );
    let worker = f.worker();
    let owner = f.owner(true);
    f.sync(&owner).await;
    let before = f.stamp(&f.head.scope_ref).await;
    assert_eq!(before.scope_epoch, 1);
    assert_eq!((before.workdir, before.project_id), (None, None));

    f.fixture.sql(
        "UPDATE agent SET residence_address_json=?1 WHERE agent_id='agent_head'",
        &[&json!({"session":"ses_head","project_root":f.root}).to_string()],
    );
    f.sync(&owner).await;
    let after = f.stamp(&f.head.scope_ref).await;
    assert_eq!(after.scope_epoch, 2);
    assert_workdir(after.workdir.as_deref(), &f.root);
    assert_eq!(after.project_id.as_deref(), Some("project-for-workdir"));
    let stored = f
        .fixture
        .store()
        .session_scope_for_agent("agent_head")
        .unwrap()
        .unwrap();
    assert_eq!(stored.scope_epoch, after.scope_epoch);
    assert_eq!(stored.harness, f.head.harness);
    assert_eq!(stored.bound_session, f.head.bound_session);
    assert_eq!(stored.parent, f.head.parent);
    let child = f.stamp(&worker.scope_ref).await;
    assert_eq!(child.scope_epoch, worker.scope_epoch);
    let published = f.port.syncs.lock().unwrap();
    let parent = published
        .last()
        .unwrap()
        .0
        .iter()
        .find(|record| record.scope_ref == worker.scope_ref)
        .unwrap()
        .parent
        .as_ref()
        .unwrap();
    assert_eq!(parent.scope_ref, f.head.scope_ref);
    assert_eq!(parent.scope_epoch, after.scope_epoch);
    drop(published);

    assert_eq!(owner.sync_once(1_000).await, SyncOutcome::Unchanged);
    assert_eq!(f.stamp(&f.head.scope_ref).await, after);
}

#[tokio::test]
async fn late_residence_workdir_does_not_move_a_foldered_head() {
    let f = LocationFixture::new("workdir-existing-residence", "claude-code", "down").await;
    f.fixture.sql(
        "UPDATE agent SET residence_address_json=?1 WHERE agent_id='agent_head'",
        &[&json!({"session":"ses_head","project_root":f.root}).to_string()],
    );
    let owner = f.owner(true);
    f.sync(&owner).await;
    let before = f.stamp(&f.head.scope_ref).await;
    assert_eq!(before.scope_epoch, 1);
    assert_workdir(before.workdir.as_deref(), &f.root);
    assert_eq!(before.project_id, None);

    let another = Path::new(&f.root).join("another-folder");
    std::fs::create_dir(&another).unwrap();
    *f.projects.mode.lock().unwrap() = "registered";
    f.fixture.sql(
        "UPDATE agent SET residence_address_json=?1 WHERE agent_id='agent_head'",
        &[&json!({"session":"ses_head","project_root":another}).to_string()],
    );
    assert_eq!(owner.sync_once(1_000).await, SyncOutcome::Unchanged);
    assert_eq!(f.stamp(&f.head.scope_ref).await, before);
}

/// A Broca head is also started by core with its folder on the residence and
/// no runner binding yet, so its first epoch must carry that folder and the
/// project it resolves to.
#[tokio::test]
async fn broca_head_publishes_its_residence_folder_on_the_first_epoch() {
    let f = LocationFixture::new("workdir-broca", "broca", "registered").await;
    f.fixture.sql(
        "UPDATE agent SET residence_address_json=?1 WHERE agent_id='agent_head'",
        &[&json!({"session":"alfonso:head:agent_head","project_root":f.root}).to_string()],
    );
    f.sync(&f.owner(true)).await;
    let stamp = f.stamp(&f.head.scope_ref).await;
    assert_workdir(stamp.workdir.as_deref(), f.root.as_str());
    assert_eq!(stamp.project_id.as_deref(), Some("project-for-workdir"));
}

#[tokio::test]
async fn late_project_waits_for_natural_epoch_change_even_after_owner_restart() {
    let f = LocationFixture::new("workdir-late", "pi", "down").await;
    f.sync(&f.owner(true)).await;
    let before = f.stamp(&f.head.scope_ref).await;
    assert_eq!(before.project_id, None);
    *f.projects.mode.lock().unwrap() = "registered";
    let owner = f.owner(true);
    f.sync(&owner).await;
    assert_eq!(f.stamp(&f.head.scope_ref).await, before);
    assert_eq!(f.projects.queries.lock().unwrap().len(), 1);
    f.fixture.sql(
        "UPDATE agent SET residence_address_json=?1 WHERE agent_id='agent_head'",
        &[&json!({"v":1,"route":"pi_plugin","session":"next-session","registration_id":"registration","project_root":f.root,"connection_epoch":1,"generation":1}).to_string()],
    );
    f.sync(&owner).await;
    let after = f.stamp(&f.head.scope_ref).await;
    assert_eq!(after.scope_epoch, before.scope_epoch + 1);
    assert_eq!(after.project_id.as_deref(), Some("project-for-workdir"));
}

/// A head adopted onto a runner gets the runner as a bare carrier, so the
/// runner can fetch the head's plan items under the head's scope. Before the
/// binding the harness module carries the head to Magic Context only; after
/// it, the same single entry reaches any module.
#[tokio::test]
async fn a_runner_bound_head_lists_its_runner_as_a_bare_carrier() {
    let f = LocationFixture::new("workdir-runner-carrier", "opencode", "registered").await;
    let owner = f.owner(true);
    let runner = |set: &[ScopeRecord]| {
        set.iter()
            .find(|record| record.scope_ref == f.head.scope_ref)
            .unwrap()
            .carriers
            .iter()
            .find(|carrier| carrier.principal == reserved("thalamus-harness"))
            .cloned()
    };
    let mut before = owner.read_set(1_000).unwrap();
    owner.decorate_set(&mut before).await.unwrap();
    assert_eq!(
        runner(&before).and_then(|carrier| carrier.targets),
        Some(vec![MAGIC_CONTEXT.to_owned()]),
        "an unbound head lets the harness module reach Magic Context only"
    );
    f.fixture
        .store()
        .record_runner_head_plan(
            &prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id: "agent_head".into(),
                runner_module: "thalamus-pi".into(),
                harness: "opencode".into(),
                native_session: "ses_head".into(),
                project_root: f.root.clone(),
                model: json!({"provider": "anthropic", "model": "claude"}),
                plan: json!({"identity": "plan-a"}),
                plan_identity: "plan-a".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            10,
        )
        .unwrap();
    f.sync(&owner).await;
    let original_stamp = f.stamp(&f.head.scope_ref).await;
    let mut binding = f
        .fixture
        .store()
        .runner_head_binding("agent_head")
        .unwrap()
        .unwrap();
    binding.runner_module = "thalamus-harness".into();
    f.fixture
        .store()
        .record_runner_head_plan(&binding, 11)
        .unwrap();
    let mut after = owner.read_set(1_000).unwrap();
    owner.decorate_set(&mut after).await.unwrap();
    assert_eq!(
        runner(&after),
        Some(bare(reserved("thalamus-harness"))),
        "the runner carries the head's scope to any module"
    );
    let head = after
        .iter()
        .find(|record| record.scope_ref == f.head.scope_ref)
        .unwrap();
    assert_eq!(
        head.carriers
            .iter()
            .filter(|carrier| carrier.principal == reserved("thalamus-harness"))
            .count(),
        1,
        "the runner is listed once"
    );
    assert!(!head
        .carriers
        .iter()
        .any(|carrier| carrier.principal == Principal::Direct));
    assert!(!head
        .carriers
        .iter()
        .any(|carrier| carrier.principal == reserved("thalamus-pi")));
    // The daemon accepts the widened carrier on the live scope.
    f.sync(&owner).await;
    let stamp = f.stamp(&f.head.scope_ref).await;
    assert_eq!(stamp.scope_epoch, original_stamp.scope_epoch);

    let reads = prefrontal_core_store::runner_head::binding_payload_reads_on_this_thread;
    let before = reads();
    assert_eq!(owner.sync_once(1_000).await, SyncOutcome::Unchanged);
    assert_eq!(
        reads() - before,
        0,
        "scope sync must not read the runner plan"
    );
}

/// A flow owned by a runner-hosted head is published as a Head-kind record
/// with that head's agent_id, but only Basal may carry it. A second carrier
/// would hold back every scope publication.
#[tokio::test]
async fn a_runner_bound_heads_flow_scope_keeps_basal_as_its_only_carrier() {
    let f = LocationFixture::new("workdir-runner-flow", "opencode", "registered").await;
    let owner = f.owner(true);
    f.fixture
        .store()
        .record_runner_head_plan(
            &prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id: "agent_head".into(),
                runner_module: "thalamus-harness".into(),
                harness: "opencode".into(),
                native_session: "ses_head".into(),
                project_root: f.root.clone(),
                model: json!({"provider": "anthropic", "model": "claude"}),
                plan: json!({"identity": "plan-a"}),
                plan_identity: "plan-a".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            10,
        )
        .unwrap();
    let mut set = vec![
        ScopeRecord::new("0123456789abcdef0123456789abcdef", 1, ScopeKind::Head)
            .with_carriers(vec![targeted("basal", &[CORE, "thalamus-harness"])])
            .with_attributes(
                ScopeAttributes::new()
                    .with_flow_id(Some("canary-probe".into()))
                    .with_agent_id(Some("agent_head".into())),
            ),
    ];
    owner.decorate_set(&mut set).await.unwrap();
    let carriers: Vec<_> = set[0]
        .carriers
        .iter()
        .map(|c| c.principal.clone())
        .collect();
    assert_eq!(carriers, vec![reserved("basal")]);
}

#[tokio::test]
async fn a_runner_bound_head_can_open_its_teaching_provider_route() {
    let f = LocationFixture::new("runner-teaching-route", "opencode", "registered").await;
    let provider_id = "replaceable-ui";
    f.fixture
        .store()
        .record_runner_head_plan(
            &prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id: "agent_head".into(),
                runner_module: "broca".into(),
                harness: "opencode".into(),
                native_session: "ses_head".into(),
                project_root: f.root.clone(),
                model: json!({}),
                plan: json!({"system_text_items": [
                    {"provider": provider_id, "preset": "head", "params": {}}
                ]}),
                plan_identity: "teaching-plan".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            10,
        )
        .unwrap();
    f.sync(&f.owner(true)).await;
    assert!(f
        .port
        .syncs
        .lock()
        .unwrap()
        .last()
        .unwrap()
        .0
        .iter()
        .find(|record| record.scope_ref == f.head.scope_ref)
        .unwrap()
        .carriers
        .contains(&bare(reserved("broca"))));

    let (provider, mut incoming) = context(90);
    let manifest = ModuleManifest::builder(provider_id, "0.0.0")
        .protocol_ver(PROTOCOL_VERSION)
        .provides(vec![ProviderRole::ToolProvider {
            tools: vec![],
            identity_scope: vec![IdentityScope::Project, IdentityScope::Session],
            concurrency: Concurrency::ModuleManaged,
            emits_push: false,
            sub_supervises: false,
        }])
        .build();
    f.port
        .handler
        .handle_control_frame(
            &provider,
            frame(
                FrameType::Hello,
                ModuleHelloBody {
                    module_capabilities: None,
                    resume_token: None,
                    manifest,
                    protocol_ver: PROTOCOL_VERSION,
                    control_ops: None,
                    launch_nonce: None,
                },
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        incoming.recv().await.unwrap().frame.header.ty,
        FrameType::HelloAck
    );

    let (runner, mut replies) = context(91);
    let request = json!({
        "op": "route.open", "target": {"kind": "tool_provider", "module_id": provider_id},
        "identity": {"project_root": f.root, "harness": "runner", "session": "ses_head"},
        "consumer_identity": {"module_id": "broca", "launch_nonce": "broca-nonce"},
        "scope": subc_protocol::scope::ScopeSelector::new(
            reserved(CORE), f.head.scope_ref.clone(), Some(f.head.scope_epoch)),
    });
    let handler = f.port.handler.clone();
    let task = tokio::spawn(async move {
        handler
            .handle_control_frame(&runner, frame(FrameType::Request, request))
            .await
            .unwrap()
    });
    let bind = tokio::time::timeout(Duration::from_secs(2), incoming.recv())
        .await
        .unwrap()
        .unwrap()
        .frame;
    let body: Value = serde_json::from_slice(&bind.body).unwrap();
    assert_eq!(body["op"], "route.bind");
    assert_eq!(
        body["principal"],
        serde_json::to_value(reserved("broca")).unwrap()
    );
    let stamp: subc_protocol::scope::ScopeStamp =
        serde_json::from_value(body["scope"].clone()).unwrap();
    assert_eq!(stamp.scope_ref, f.head.scope_ref);
    assert_eq!(stamp.kind, ScopeKind::Head);
    let ack = Frame::build(
        FrameType::Response,
        Flags::new(false, Priority::Passive, false),
        0,
        0,
        bind.header.corr,
        serde_json::to_vec(&subc_protocol::session::ModuleControlResponse::RouteBindAck {})
            .unwrap(),
    )
    .unwrap();
    f.port
        .handler
        .handle_control_frame(&provider, ack)
        .await
        .unwrap();
    assert!(task.await.unwrap().is_empty());
    let opened = tokio::time::timeout(Duration::from_secs(2), replies.recv())
        .await
        .unwrap()
        .unwrap()
        .frame;
    assert_eq!(opened.header.ty, FrameType::Response);
    crate::carrier_ops::check_runner_head_plan(
        Some(&reserved("broca")),
        "broca",
        &json!({}),
        "tool.catalog",
    )
    .unwrap();
}

#[tokio::test]
async fn planned_worker_workdir_keeps_its_path_but_resolves_project_at_the_source_repository() {
    let f = LocationFixture::new("routing-future-worktree", "opencode", "registered").await;
    let worker = f.worker();
    let future = std::path::Path::new(&f.root).join("not-created-yet");
    f.fixture.sql(
        "UPDATE manager_task SET worktree_json=?1 WHERE background_task_id='worker'",
        &[&json!({"path":future,"repoRoot":f.root}).to_string()],
    );
    f.sync(&f.owner(true)).await;
    let stamp = f.stamp(&worker.scope_ref).await;
    assert_workdir(stamp.workdir.as_deref(), future.to_str().unwrap());
    assert_eq!(stamp.project_id.as_deref(), Some("project-for-workdir"));
    assert_queries(&f.projects, &f.root);
}

#[tokio::test]
async fn routing_operation_scope_is_project_stamped_retained_by_sync_and_ended_once() {
    let f = LocationFixture::new("routing-ephemeral-operation", "pi", "registered").await;
    let owner = Arc::new(f.owner(true));
    f.sync(owner.as_ref()).await;
    let mut first = crate::routing_operation_scope::OperationScope::begin_with_owner(
        owner.clone(),
        std::path::Path::new(&f.root),
    )
    .await
    .unwrap();
    let first_ref = first.selector.scope_ref.clone();
    let stamp = f.stamp(&first_ref).await;
    assert_eq!(stamp.kind, ScopeKind::Ephemeral);
    assert_workdir(stamp.workdir.as_deref(), f.root.as_str());
    assert_eq!(stamp.project_id.as_deref(), Some("project-for-workdir"));
    assert!(stamp.attributes.agent_id.is_none());
    assert!(stamp.attributes.on_behalf_of_agent.is_none());
    let record = owner.coordinator.routing_operations.lock().unwrap()[&first_ref].clone();
    assert!(record.expires_at_ms.unwrap() <= now_ms().max(0) as u64 + 30_000);
    f.sync(owner.as_ref()).await;
    assert_eq!(f.stamp(&first_ref).await.project_id, stamp.project_id);
    first.finish().await;
    first.finish().await;
    assert!(!owner
        .coordinator
        .routing_operations
        .lock()
        .unwrap()
        .contains_key(&first_ref));
    assert!(f
        .port
        .scope_metadata(reserved(CORE), first_ref.clone())
        .await
        .unwrap()
        .is_none());
    let mut second = crate::routing_operation_scope::OperationScope::begin_with_owner(
        owner.clone(),
        std::path::Path::new(&f.root),
    )
    .await
    .unwrap();
    assert_ne!(second.selector.scope_ref, first_ref);
    second.finish().await;
}

#[tokio::test]
async fn routing_worker_followups_choose_the_existing_worker_ref_and_epoch() {
    let f = LocationFixture::new("routing-worker-followup", "opencode", "registered").await;
    let worker = f.worker();
    let owner = f.owner(true);
    f.sync(&owner).await;
    for _ in 0..2 {
        let selected = owner.routing_task_scope("worker").await.unwrap().unwrap();
        assert_eq!(selected.scope_ref, worker.scope_ref);
        assert_eq!(selected.scope_epoch, Some(worker.scope_epoch));
    }
    assert!(owner
        .coordinator
        .routing_operations
        .lock()
        .unwrap()
        .is_empty());
    assert!(owner
        .routing_task_scope("no-task-yet")
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn expired_terminal_worker_selection_uses_a_new_operation_scope_for_its_own_workdir() {
    let f = LocationFixture::new("routing-expired-worker", "pi", "registered").await;
    let head_dir = std::path::Path::new(&f.root).join("head-project-A");
    std::fs::create_dir_all(&head_dir).unwrap();
    let address = json!({"v":1,"route":"pi_plugin","session":"ses_head","registration_id":"registration","project_root":head_dir,"connection_epoch":1,"generation":1});
    f.fixture.sql(
        "UPDATE agent SET residence_address_json=?1 WHERE agent_id='agent_head'",
        &[&address.to_string()],
    );
    let worker = f.worker();
    let mut owner = f.owner(true);
    owner.idle_window_ms = 10;
    let owner = Arc::new(owner);
    f.sync(owner.as_ref()).await;
    assert_eq!(
        f.stamp(&f.head.scope_ref).await.project_id.as_deref(),
        Some("project-for-other-folder")
    );
    f.fixture.sql("UPDATE manager_task SET task_state='error',completed_at=1000,time_updated=1000 WHERE background_task_id='worker'", &[]);
    assert!(matches!(
        owner.sync_once(1_011).await,
        SyncOutcome::Sent { .. }
    ));
    assert!(f
        .fixture
        .store()
        .session_scope_for_task("worker")
        .unwrap()
        .unwrap()
        .removed_at
        .is_some());
    assert!(owner.routing_task_scope("worker").await.unwrap().is_none());
    let (workdir, project) = owner
        .routing_task_location("worker")
        .await
        .unwrap()
        .unwrap();
    assert_workdir(workdir.to_str(), &f.root);
    assert_eq!(project.as_deref(), Some("project-for-workdir"));
    let mut operation =
        crate::routing_operation_scope::OperationScope::begin_with_owner(owner.clone(), &workdir)
            .await
            .unwrap();
    assert_ne!(operation.selector.scope_ref, worker.scope_ref);
    let stamp = f.stamp(&operation.selector.scope_ref).await;
    assert_eq!(stamp.kind, ScopeKind::Ephemeral);
    assert_eq!(stamp.project_id.as_deref(), Some("project-for-workdir"));
    assert_workdir(stamp.workdir.as_deref(), f.root.as_str());
    operation.finish().await;
    let tombstone = f
        .fixture
        .store()
        .session_scope_for_task("worker")
        .unwrap()
        .unwrap();
    assert_eq!(tombstone.scope_epoch, worker.scope_epoch);
    assert!(
        tombstone.removed_at.is_some(),
        "selection must not revive or reuse the old worker epoch"
    );
}

#[tokio::test]
async fn consult_follow_up_stamp_uses_overlay_instead_of_callers_folder() {
    let f = LocationFixture::new("consult-follow-up-overlay", "pi", "registered").await;
    let overlay = std::path::Path::new(&f.root).join("evidence-overlay");
    std::fs::create_dir_all(&overlay).unwrap();
    let overlay = overlay.to_string_lossy().into_owned();
    f.fixture.sql("INSERT INTO consult
        (consult_id,consult_kind,consult_role,caller_kind,caller_session,caller_directory,prompt_json,
         resolved_scope_json,roster_json,selection_mode,available_models_json,exclude_route_keys_json,
         subscription_keys_json,caller_provider_id,phase,phase_epoch,round,created_at,updated_at,
         caller_origin_dir,caller_project_id,caller_project_id_provisional)
        VALUES('consult-read','verdict','standalone','primary','ses_head',?1,'{}','{}','[]','roster',
         '[]','[]','[]','provider-test','classify',0,-1,1,1,?1,'pj-consult',0)", &[&f.root]);
    let row = f
        .fixture
        .store()
        .register_consult_follow_up_scope_at("consult-read", &overlay, 1000)
        .unwrap()
        .unwrap();
    let again = f
        .fixture
        .store()
        .register_consult_follow_up_scope_at("consult-read", &overlay, 1001)
        .unwrap()
        .unwrap();
    assert_eq!(again.scope_ref, row.scope_ref);
    assert_ne!(row.scope_ref, f.head.scope_ref);
    let owner = f.owner(true);
    f.sync(&owner).await;
    let stamp = f.stamp(&row.scope_ref).await;
    assert_workdir(stamp.workdir.as_deref(), overlay.as_str());
    assert!(!same_directory(stamp.workdir.as_deref().unwrap(), &f.root));
    assert_eq!(stamp.project_id.as_deref(), Some("pj-consult"));
    assert_eq!(stamp.kind, ScopeKind::Worker);
    f.fixture.sql(
        "UPDATE consult SET phase='failed',updated_at=1100 WHERE consult_id='consult-read'",
        &[],
    );
    assert!(f
        .fixture
        .store()
        .session_scope_for_ref(&row.scope_ref)
        .unwrap()
        .unwrap()
        .removed_at
        .is_some());
}
