use crate::manager_runtime::ManagerRuntime;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::manager::task_record::{RecordTaskInput, SnapshotTaskResultInput};
use prefrontal_core::work_graph::store::WorkGraphStore;
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, AlfonsoCoreStore, CampaignRestampInput,
    CampaignRestampVerified, ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;

const CAMPAIGN: &str = "ct_squashed";
const OLD: i64 = 1_000_000;

fn git(repo: &Path, args: &[&str]) -> String {
    let mut command = crate::worktree::core_git_command(repo);
    command
        .args([
            "-c",
            "user.name=Campaign Test",
            "-c",
            "user.email=campaign@test",
        ])
        .args(args);
    let output = crate::worktree::run_core_git_command(command).unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).trim().to_owned()
}

struct Fixture {
    store: Arc<AlfonsoCoreStore>,
    runtime: Arc<ManagerRuntime>,
    repo: PathBuf,
    db: PathBuf,
    old_refs: [String; 2],
    release: String,
}

impl Fixture {
    fn new() -> Self {
        Self::build(true)
    }

    fn build(overlapping_paths: bool) -> Self {
        let scratch = ScratchDir::new("campaign-restamp");
        let repo = scratch.join("repo");
        let db = scratch.join("store.db");
        std::fs::create_dir_all(&repo).unwrap();
        git(&repo, &["init", "-q", "-b", "main"]);
        std::fs::write(repo.join("a.txt"), "base\n").unwrap();
        std::fs::write(repo.join("b[1].txt"), "base\n").unwrap();
        std::fs::write(repo.join("deleted.txt"), "base\n").unwrap();
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-qm", "base"]);
        let base = git(&repo, &["rev-parse", "HEAD"]);
        let (first, second, first_tip, second_tip) = if overlapping_paths {
            git(&repo, &["switch", "-qc", "campaign/stack"]);
            std::fs::write(repo.join("a.txt"), "first slice\n").unwrap();
            git(&repo, &["commit", "-qam", "slice one"]);
            let first = git(&repo, &["rev-parse", "HEAD"]);
            std::fs::write(repo.join("a.txt"), "second slice supersedes first\n").unwrap();
            write_second_slice(&repo);
            let second = git(&repo, &["rev-parse", "HEAD"]);
            (first.clone(), second, first, "f".repeat(40))
        } else {
            // Keep each delivery on its own branch so pruning can remove the
            // campaign merges without touching the actual deliveries.
            git(&repo, &["switch", "-qc", "slice-one", &base]);
            std::fs::write(repo.join("a.txt"), "first slice\n").unwrap();
            git(&repo, &["commit", "-qam", "slice one"]);
            let first_tip = git(&repo, &["rev-parse", "HEAD"]);
            git(&repo, &["switch", "-qc", "slice-two", &base]);
            write_second_slice(&repo);
            let second_tip = git(&repo, &["rev-parse", "HEAD"]);
            git(&repo, &["switch", "-qc", "campaign/stack", &base]);
            git(
                &repo,
                &["merge", "--no-ff", "-qm", "Merge slice one", &first_tip],
            );
            let first = git(&repo, &["rev-parse", "HEAD"]);
            git(
                &repo,
                &["merge", "--no-ff", "-qm", "Merge slice two", &second_tip],
            );
            let second = git(&repo, &["rev-parse", "HEAD"]);
            (first, second, first_tip, second_tip)
        };
        git(&repo, &["switch", "-q", "main"]);
        git(&repo, &["merge", "--squash", "campaign/stack"]);
        git(&repo, &["commit", "-qm", "squashed release"]);
        // Unrelated shipping changes must not widen the delivered-path comparison.
        std::fs::write(repo.join("unrelated.txt"), "shipping only\n").unwrap();
        git(&repo, &["add", "."]);
        git(&repo, &["commit", "-qm", "unrelated release change"]);
        let release = git(&repo, &["rev-parse", "HEAD"]);
        let descriptor = dev_descriptor("campaign-restamp-tests", db.to_string_lossy());
        let store = Arc::new(
            open_migrated_for_tests(&descriptor)
                .unwrap()
                .with_test_scratch(scratch),
        );
        let conn = Connection::open(&db).unwrap();
        conn.execute(
            "INSERT INTO consult (consult_id,consult_kind,caller_kind,caller_session,caller_directory,prompt_json,resolved_scope_json,phase,created_at,updated_at,caller_origin_dir,caller_project_id,caller_project_id_provisional)
             VALUES (?1,'spec','primary','owner',?2,'{}',json_object('root',?2),'done',?3,?3,?2,'fixture',0)",
            params![CAMPAIGN, repo.to_string_lossy(), OLD],
        ).unwrap();
        conn.execute("INSERT INTO campaign (campaign_id,phase,created_at,updated_at,integration_ref) VALUES (?1,'done',?2,?2,'campaign/stack')", params![CAMPAIGN, OLD]).unwrap();
        let mut second_paths = vec!["b[1].txt", "deleted.txt"];
        if overlapping_paths {
            second_paths.insert(0, "a.txt");
        }
        for (role, old, tip, paths) in [
            ("s1", &first, first_tip, vec!["a.txt"]),
            ("s2", &second, second_tip, second_paths),
        ] {
            conn.execute("INSERT INTO work_items (id,type,title,status,created_at,updated_at,campaign_id,campaign_revision,campaign_role) VALUES (?1,'task',?1,'open',?2,?2,?3,1,?1)", params![role, OLD, CAMPAIGN]).unwrap();
            let task = format!("bg_{role}");
            store
                .record_task(
                    &RecordTaskInput {
                        background_task_id: task.clone(),
                        parent_session_id: Some("owner".into()),
                        parent_directory: Some(repo.to_string_lossy().into_owned()),
                        task_state: Some("completing".into()),
                        status_snapshot: "completed".into(),
                        ..Default::default()
                    },
                    OLD,
                )
                .unwrap();
            store.link_execution(role, &task).unwrap();
            assert!(store
                .snapshot_result(&SnapshotTaskResultInput {
                    background_task_id: task.clone(),
                    source_session_id: "worker".into(),
                    snapshotted_at: OLD + 1,
                    result_text: Some(format!(
                        "<alfonso_background_result>{}</alfonso_background_result>",
                        json!({"changed_files": paths, "status": "completed"})
                    )),
                    ..Default::default()
                })
                .unwrap()
                .is_some());
            let partial = overlapping_paths && role == "s2";
            conn.execute(
                "INSERT INTO work_settlement_saga (operation_id,idempotency_key,item_id,expected_state_version,state_version,phase,outcome,resolved_merged_ref,provenance_ref,affected_items_json,created_at,updated_at,execution_worktree_json,left_out_json,merged_with_changes_json,execution_generation)
                 VALUES (?1,?1,?2,1,1,'store_completed','settled',?3,?4,json_array(?2),?5,?5,?6,?7,?8,?9)",
                params![format!("settle-{role}"), role, old, tip, OLD,
                    json!({"repoRoot": repo, "baseSha": base, "path": repo.with_file_name(format!("reclaimed-{role}")), "branch": role}).to_string(),
                    if partial { "[\"deleted.txt\"]" } else { "[]" },
                    if partial { "[\"b[1].txt\"]" } else { "[]" },
                    (!overlapping_paths).then_some(1)],
            ).unwrap();
            conn.execute("UPDATE work_items SET status='done' WHERE id=?1", [role])
                .unwrap();
            conn.execute(
                "UPDATE manager_task SET task_state='completed' WHERE background_task_id=?1",
                [&task],
            )
            .unwrap();
            conn.execute("INSERT INTO work_dispatch_intent (intent_id,item_id,campaign_id,campaign_revision,ordinal,bg_task_id,launch_payload_json,launch_payload_hash,state,created_at) VALUES (?1,?2,?3,1,1,?4,'{}','hash','settled',?5)", params![format!("dispatch-{role}"), role, CAMPAIGN, task, OLD]).unwrap();
        }
        conn.execute("INSERT INTO work_item_deps (id,from_id,to_id,type,created_at) VALUES ('dep','s1','s2','blocks',?1)", [OLD]).unwrap();
        for role in ["s3", "s4"] {
            conn.execute("INSERT INTO work_items (id,type,title,status,created_at,updated_at,campaign_id,campaign_revision,campaign_role) VALUES (?1,'task',?1,'cancelled',?2,?2,?3,1,?1)", params![role, OLD, CAMPAIGN]).unwrap();
        }
        let runtime = Arc::new(ManagerRuntime::new_for_tests(
            Arc::clone(&store),
            db.with_file_name("connection.json"),
            db.clone(),
            repo.clone(),
        ));
        Self {
            store,
            runtime,
            repo,
            db,
            old_refs: [first, second],
            release,
        }
    }

    async fn restamp(&self, caller: &str) -> Result<Value, crate::op_error::ManagerOpError> {
        self.restamp_with(caller, json!({})).await
    }

    async fn restamp_with(
        &self,
        caller: &str,
        options: Value,
    ) -> Result<Value, crate::op_error::ManagerOpError> {
        let mut args = json!({
            "id": CAMPAIGN, "merged_ref": self.release, "reason": "campaign squashed for release",
            "callerSessionID": caller, "idempotency_key": "campaign-repair",
        });
        args.as_object_mut()
            .unwrap()
            .extend(options.as_object().unwrap().clone());
        self.runtime.dispatch("work.restamp", args).await
    }

    async fn restamp_slice(
        &self,
        role: &str,
        merged: &str,
    ) -> Result<Value, crate::op_error::ManagerOpError> {
        self.runtime
            .shared_projects_consumer()
            .store(Arc::new(RegisteredRepo(
                self.repo
                    .canonicalize()
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
            )));
        self.restamp_with(
            "owner",
            json!({
                "id": role, "merged_ref": merged, "idempotency_key": format!("restamp-{role}"),
            }),
        )
        .await
    }

    fn advance_release(&self, changes: &[(&str, &str)]) -> String {
        for (path, content) in changes {
            std::fs::write(self.repo.join(path), content).unwrap();
        }
        git(&self.repo, &["commit", "-qam", "landing edits"]);
        git(&self.repo, &["rev-parse", "HEAD"])
    }

    fn delete_integration_branch(&self) {
        git(&self.repo, &["branch", "-D", "campaign/stack"]);
    }

    fn prune_integration_merges(&self) {
        git(&self.repo, &["reflog", "expire", "--expire=now", "--all"]);
        git(&self.repo, &["gc", "--prune=now"]);
        assert!(
            crate::worktree::repository_ref_sha(self.repo.to_str().unwrap(), &self.old_refs[1])
                .is_err(),
            "fixture must prune the last merge commit"
        );
    }

    fn squash_with_landing_changes(&mut self) {
        git(&self.repo, &["reset", "--soft", "HEAD~2"]);
        git(&self.repo, &["add", "."]);
        git(
            &self.repo,
            &["commit", "-qm", "squashed release with landing changes"],
        );
        self.release = git(&self.repo, &["rev-parse", "HEAD"]);
    }

    fn verified_release(&self) -> CampaignRestampVerified {
        CampaignRestampVerified {
            merged_ref: self.release.clone(),
            slice_paths: Default::default(),
        }
    }

    fn assert_unchanged(&self) {
        for role in ["s1", "s2", "s3", "s4"] {
            assert!(self.stamp(role).is_none());
            assert!(self
                .store
                .list_work_stamp_corrections(role)
                .unwrap()
                .is_empty());
        }
    }

    fn stamp(&self, role: &str) -> Option<String> {
        Connection::open(&self.db)
            .unwrap()
            .query_row(
                "SELECT merged_ref FROM work_items WHERE id=?1",
                [role],
                |row| row.get(0),
            )
            .unwrap()
    }

    fn version(&self, role: &str) -> i64 {
        self.store.settlement_context(role).unwrap().state_version
    }
}

fn write_second_slice(repo: &Path) {
    std::fs::write(repo.join("b[1].txt"), "second slice\n").unwrap();
    std::fs::remove_file(repo.join("deleted.txt")).unwrap();
    git(repo, &["commit", "-qam", "slice two"]);
}

fn comparison_id(message: &str) -> &str {
    let (_, retry) = message
        .split_once("comparison=\"")
        .unwrap_or_else(|| panic!("no comparison id: {message}"));
    retry.split('"').next().unwrap()
}

struct RegisteredRepo(String);

impl crate::projects_consumer::ProjectsConsumer for RegisteredRepo {
    fn resolve<'a>(
        &'a self,
        _: &'a str,
    ) -> std::pin::Pin<
        Box<
            dyn Future<Output = Option<crate::projects_consumer::ProjectsResolveResult>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async { None })
    }

    fn resolve_admission<'a>(
        &'a self,
        root: &'a str,
        _: Option<&'a crate::projects_consumer::ExecutionBinding>,
    ) -> std::pin::Pin<
        Box<dyn Future<Output = crate::projects_consumer::ProjectAdmission> + Send + 'a>,
    > {
        use crate::projects_consumer::{ProjectAdmission, ProjectResolveVia, ProjectScope};
        Box::pin(async move {
            assert_eq!(root, self.0);
            ProjectAdmission::Resolved {
                project_id: "fixture".into(),
                via: ProjectResolveVia::Registered,
                gone: Some(false),
                workspace_root: None,
                scope: ProjectScope {
                    roots: vec![self.0.clone()],
                    ..Default::default()
                },
            }
        })
    }

    fn enumerate<'a>(
        &'a self,
    ) -> std::pin::Pin<
        Box<
            dyn Future<
                    Output = Result<
                        crate::projects_consumer::ProjectsEnumerateResult,
                        crate::projects_consumer::UnavailableCause,
                    >,
                > + Send
                + 'a,
        >,
    > {
        use crate::projects_consumer::{EnumeratedProject, ProjectsEnumerateResult};
        Box::pin(async {
            Ok(ProjectsEnumerateResult {
                projects: vec![EnumeratedProject {
                    rootless: false,
                    project_id: "fixture".into(),
                    name: "fixture".into(),
                    workspace_id: None,
                    roots: vec![self.0.clone()],
                    root_records: None,
                    implicit: false,
                    ref_kind: "registered".into(),
                    device_fingerprint: None,
                    last_route_activity_ms: None,
                }],
                workspaces: Vec::new(),
                generation: 1,
            })
        })
    }

    fn is_connected(&self) -> bool {
        true
    }
}

fn seed_standalone_settlement(
    fixture: &Fixture,
    id: &str,
    repo: &Path,
    old_ref: &str,
    owner: &str,
) {
    use prefrontal_core::manager::task_record::RecordTaskEvaluationInput;

    let conn = Connection::open(&fixture.db).unwrap();
    conn.execute(
        "INSERT INTO work_items (id,type,title,status,created_at,updated_at)
         VALUES (?1,'task',?1,'open',?2,?2)",
        params![id, OLD],
    )
    .unwrap();
    let task = format!("bg_{id}");
    fixture
        .store
        .record_task(
            &RecordTaskInput {
                background_task_id: task.clone(),
                parent_session_id: Some(owner.into()),
                parent_directory: Some(repo.to_string_lossy().into_owned()),
                task_state: Some("completing".into()),
                status_snapshot: "completed".into(),
                ..Default::default()
            },
            OLD,
        )
        .unwrap();
    fixture.store.link_execution(id, &task).unwrap();
    fixture
        .store
        .record_evaluation(&RecordTaskEvaluationInput {
            background_task_id: task,
            evaluator_session_id: Some(owner.into()),
            outcome: "accepted".into(),
            work_quality: Some(89),
            created_at: OLD,
            ..Default::default()
        })
        .unwrap();
    conn.execute(
        "INSERT INTO work_settlement_saga (operation_id,idempotency_key,item_id,
            expected_state_version,state_version,phase,outcome,resolved_merged_ref,provenance_ref,
            affected_items_json,created_at,updated_at,execution_worktree_json)
         VALUES (?1,?1,?2,1,1,'store_completed','settled',?3,?3,json_array(?2),?4,?4,?5)",
        params![
            format!("settle-{id}"),
            id,
            old_ref,
            OLD,
            json!({"repoRoot": repo}).to_string()
        ],
    )
    .unwrap();
    conn.execute("UPDATE work_items SET status='done' WHERE id=?1", [id])
        .unwrap();
}

#[tokio::test]
async fn commit_map_restamp_requires_registration_of_the_exact_git_root() {
    let fixture = Fixture::new();
    let nested = fixture.repo.join("nested");
    std::fs::create_dir(&nested).unwrap();
    let unrelated = fixture.repo.with_file_name("unregistered-repo");
    std::fs::create_dir(&unrelated).unwrap();
    git(&unrelated, &["init", "-q", "-b", "main"]);
    let map = fixture.repo.join(".git").join("commit-map");
    std::fs::write(&map, "old new\n").unwrap();
    let projects = fixture.runtime.shared_projects_consumer();

    // A request must satisfy both tests: explicit registration and being the Git top level.
    for (registered, root) in [(&nested, &nested), (&fixture.repo, &unrelated)] {
        projects.store(Arc::new(RegisteredRepo(
            registered.to_str().unwrap().into(),
        )));
        let error = fixture
            .runtime
            .dispatch(
                "work.restamp",
                json!({"root": root, "commit_map": map, "notes": "release scrub", "callerSessionID": "owner"}),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code, "restamp_root_not_registered", "{root:?}");
    }
}

#[tokio::test]
async fn commit_map_restamp_leaves_ten_unnamed_settlements_untouched() {
    let fixture = Fixture::new();
    let repo = &fixture.repo;
    fixture
        .runtime
        .shared_projects_consumer()
        .store(Arc::new(RegisteredRepo(
            repo.to_string_lossy().into_owned(),
        )));
    seed_standalone_settlement(&fixture, "wi_named", repo, &fixture.release, "owner");
    let mut unnamed = vec!["s1".to_owned(), "s2".to_owned()];
    for index in 0..8 {
        let id = format!("wi_unnamed_{index}");
        seed_standalone_settlement(&fixture, &id, repo, &fixture.old_refs[0], "owner");
        unnamed.push(id);
    }
    let before: Vec<_> = unnamed
        .iter()
        .map(|id| {
            (
                fixture.store.latest_settlement(id).unwrap().unwrap(),
                fixture.version(id),
            )
        })
        .collect();
    git(repo, &["branch", "-D", "campaign/stack"]);
    git(repo, &["reset", "--hard", "HEAD~2"]);
    git(
        repo,
        &["commit", "--allow-empty", "-qm", "rewritten release"],
    );
    let new = git(repo, &["rev-parse", "HEAD"]);
    let path = repo.join(".git/commit-map");
    std::fs::write(&path, format!("old new\n{} {new}\n", fixture.release)).unwrap();

    let result = fixture
        .runtime
        .dispatch(
            "work.restamp",
            json!({"root": repo, "commit_map": path, "notes": "release scrub", "callerSessionID": "owner"}),
        )
        .await
        .unwrap();
    assert_eq!(fixture.stamp("wi_named").as_deref(), Some(new.as_str()));
    for (id, (previous, version)) in unnamed.iter().zip(before) {
        let settlement = fixture.store.latest_settlement(id).unwrap().unwrap();
        assert!(settlement.integrated, "{id} must stay integrated");
        assert_eq!(
            settlement.resolved_merged_ref, previous.resolved_merged_ref,
            "{id}"
        );
        assert_eq!(fixture.version(id), version, "{id}");
        assert!(
            fixture
                .store
                .list_work_stamp_corrections(id)
                .unwrap()
                .is_empty(),
            "{id}"
        );
    }
    assert_eq!(
        result["restamped"],
        json!({"count": 1, "ids": ["wi_named"]})
    );
    assert_eq!(result["notInMap"], json!({"count": 10, "ids": unnamed}));
}

#[tokio::test]
async fn commit_map_restamp_prefers_rewritten_main_over_retained_old_commits() {
    let fixture = Fixture::new();
    let repo = &fixture.repo;
    fixture
        .runtime
        .shared_projects_consumer()
        .store(Arc::new(RegisteredRepo(
            repo.to_string_lossy().into_owned(),
        )));
    let first = git(repo, &["rev-parse", "main~1"]);
    let settlements = [
        ("wi_first", first.as_str()),
        ("wi_second", fixture.release.as_str()),
    ];
    git(repo, &["branch", "-D", "campaign/stack"]);
    git(repo, &["branch", "cleanup-oc1", "main"]);
    for (id, old) in settlements {
        seed_standalone_settlement(&fixture, id, repo, old, "owner");
        let accepted_ref = format!("refs/alfonso/accepted/bg_{id}");
        git(repo, &["update-ref", &accepted_ref, old]);
    }

    git(repo, &["reset", "--hard", "main~2"]);
    let mut contents = String::from("old new\n");
    let rewritten = settlements.map(|(id, old)| {
        git(repo, &["cherry-pick", "--no-commit", old]);
        git(repo, &["commit", "-qm", &format!("rewritten {id}")]);
        let new = git(repo, &["rev-parse", "main"]);
        contents.push_str(&format!("{old} {new}\n"));
        (id, new)
    });
    let map = repo.join(".git/commit-map");
    std::fs::write(&map, contents).unwrap();
    let request = json!({
        "root": repo, "commit_map": map, "notes": "release scrub", "callerSessionID": "owner",
    });
    let result = fixture
        .runtime
        .dispatch("work.restamp", request.clone())
        .await
        .unwrap();
    assert_eq!(
        result["restamped"],
        json!({"count": 2, "ids": ["wi_first", "wi_second"]})
    );
    for (id, new) in &rewritten {
        assert_eq!(fixture.stamp(id).as_deref(), Some(new.as_str()));
    }

    let versions = settlements.map(|(id, _)| fixture.version(id));
    let retry = fixture
        .runtime
        .dispatch("work.restamp", request)
        .await
        .unwrap();
    assert_eq!(retry["restamped"]["count"], 0);
    assert_eq!(
        retry["alreadyCurrent"],
        json!({"count": 2, "ids": ["wi_first", "wi_second"]})
    );
    assert_eq!(settlements.map(|(id, _)| fixture.version(id)), versions);
}

#[tokio::test]
async fn commit_map_restamp_corrects_owned_settlements_without_delivery_checks() {
    use sha2::{Digest, Sha256};

    let fixture = Fixture::new();
    let repo = &fixture.repo;
    fixture
        .runtime
        .shared_projects_consumer()
        .store(Arc::new(RegisteredRepo(
            repo.to_string_lossy().into_owned(),
        )));
    seed_standalone_settlement(&fixture, "wi_owned", repo, &fixture.release, "owner");
    let unreachable_old = git(repo, &["rev-parse", "HEAD~1"]);
    let unchanged = git(repo, &["rev-parse", "HEAD~2"]);
    git(repo, &["reset", "--soft", "HEAD~2"]);
    git(repo, &["switch", "-qc", "cleanup-oc1"]);
    std::fs::write(repo.join("a.txt"), "scrubbed in the history rewrite\n").unwrap();
    git(repo, &["commit", "-qam", "rewritten release"]);
    let new = git(repo, &["rev-parse", "HEAD"]);
    std::fs::write(repo.join("a.txt"), "work shipped after the rewrite\n").unwrap();
    git(repo, &["commit", "-qam", "post-rewrite work"]);
    let post_rewrite = git(repo, &["rev-parse", "HEAD"]);
    seed_standalone_settlement(&fixture, "wi_post_rewrite", repo, &post_rewrite, "owner");
    let post_version = fixture.version("wi_post_rewrite");
    git(repo, &["switch", "-q", "campaign/stack"]);
    git(repo, &["reset", "--hard", &unchanged]);
    git(repo, &["tag", "archived-slice", &fixture.old_refs[1]]);
    git(
        repo,
        &[
            "update-ref",
            "refs/alfonso/accepted/bg_s2",
            &fixture.old_refs[1],
        ],
    );
    git(
        repo,
        &[
            "update-ref",
            "refs/remotes/origin/archived-slice",
            &fixture.old_refs[1],
        ],
    );
    let directory = repo.join(".git/filter-repo");
    std::fs::create_dir_all(&directory).unwrap();
    let path = directory.join("commit-map");

    let other = repo.with_file_name("unrelated-repo");
    std::fs::create_dir(&other).unwrap();
    git(&other, &["init", "-q", "-b", "main"]);
    for (id, root, stamp, owner) in [
        ("wi_foreign", repo, &fixture.release, "another-owner"),
        ("wi_unreachable", repo, &unreachable_old, "owner"),
        ("wi_missing", repo, &"f".repeat(40), "owner"),
        ("wi_identity", repo, &unchanged, "owner"),
        ("wi_outside", &other, &fixture.release, "owner"),
    ] {
        seed_standalone_settlement(&fixture, id, root, stamp, owner);
    }
    let receipt = fixture
        .store
        .completed_settlement("wi_owned", None)
        .unwrap()
        .unwrap();
    let score = fixture
        .store
        .get_evaluation("bg_wi_owned")
        .unwrap()
        .unwrap();
    let request = json!({
        "root": repo, "commit_map": path, "notes": "release scrub", "callerSessionID": "owner",
    });
    let contents = format!("old                                      new\n{} {new}\n{} {}\n{} {new}\n{unreachable_old} {}\n{unchanged} {unchanged}\n",
        fixture.old_refs[0], fixture.old_refs[1], "0".repeat(40), fixture.release, fixture.old_refs[1]);
    std::fs::write(&path, format!("{contents}invalid trailing row\n")).unwrap();
    assert!(fixture
        .runtime
        .dispatch("work.restamp", request.clone())
        .await
        .is_err());
    fixture.assert_unchanged();
    assert!(fixture
        .store
        .list_work_stamp_corrections("wi_owned")
        .unwrap()
        .is_empty());

    std::fs::write(&path, &contents).unwrap();
    let digest = format!("{:x}", Sha256::digest(contents));
    let result = fixture
        .runtime
        .dispatch("work.restamp", request.clone())
        .await
        .unwrap();
    assert_eq!(
        result,
        json!({
            "commitMapSha256": digest,
            "restamped": {"count": 2, "ids": ["s1", "wi_owned"]},
            "unintegrated": {
                "dropped": {"count": 1, "ids": ["s2"]},
                "unreachable": {"count": 1, "ids": ["wi_unreachable"]},
            },
            "skippedNotOwned": {"count": 1, "ids": ["wi_foreign"]},
            "alreadyCurrent": {"count": 2, "ids": ["wi_identity", "wi_post_rewrite"]},
            "notInMap": {"count": 1, "ids": ["wi_missing"]},
        })
    );
    let corrections = |id| fixture.store.list_work_stamp_corrections(id).unwrap();
    let history = format!("history rewrite, commit map sha256 {digest}: release scrub");
    for (id, old) in [("s1", &fixture.old_refs[0]), ("wi_owned", &fixture.release)] {
        let log = corrections(id);
        assert_eq!(log.len(), 1);
        assert_eq!(&log[0].old_ref, old);
        assert_eq!(log[0].reason, history);
        assert_eq!(log[0].corrected_by.as_deref(), Some("owner"));
        assert_eq!(fixture.stamp(id).as_deref(), Some(new.as_str()));
    }
    for (id, old, reason) in [
        ("s2", &fixture.old_refs[1], "dropped by history rewrite"),
        (
            "wi_unreachable",
            &unreachable_old,
            "new commit not reachable from any branch",
        ),
    ] {
        assert!(
            !fixture
                .store
                .completed_settlement(id, None)
                .unwrap()
                .unwrap()
                .integrated
        );
        let log = corrections(id);
        assert_eq!(log.len(), 1);
        assert_eq!(&log[0].old_ref, old);
        assert_eq!(log[0].new_ref, None);
        assert_eq!(log[0].reason, format!("{history}; unintegrated: {reason}"));
    }
    for untouched in [
        "wi_foreign",
        "wi_identity",
        "wi_missing",
        "wi_outside",
        "wi_post_rewrite",
    ] {
        assert!(corrections(untouched).is_empty());
    }
    let post_settlement = fixture
        .store
        .latest_settlement("wi_post_rewrite")
        .unwrap()
        .unwrap();
    assert!(post_settlement.integrated);
    assert_eq!(post_settlement.resolved_merged_ref, post_rewrite);
    assert_eq!(fixture.version("wi_post_rewrite"), post_version);
    assert_eq!(
        fixture
            .store
            .completed_settlement("wi_owned", None)
            .unwrap(),
        Some(receipt)
    );
    assert_eq!(
        fixture.store.get_evaluation("bg_wi_owned").unwrap(),
        Some(score)
    );

    let ids = [
        "s1",
        "s2",
        "wi_identity",
        "wi_owned",
        "wi_post_rewrite",
        "wi_unreachable",
    ];
    let versions = ids.map(|id| fixture.version(id));
    let retry = fixture
        .runtime
        .dispatch("work.restamp", request)
        .await
        .unwrap();
    assert_eq!(retry["alreadyCurrent"], json!({"count": 6, "ids": ids}));
    assert_eq!(
        retry["notInMap"],
        json!({"count": 1, "ids": ["wi_missing"]})
    );
    assert_eq!(retry["restamped"]["count"], 0);
    assert_eq!(retry["unintegrated"]["dropped"]["count"], 0);
    assert_eq!(retry["unintegrated"]["unreachable"]["count"], 0);
    assert_eq!(ids.map(|id| fixture.version(id)), versions);
}

#[tokio::test]
async fn campaign_restamp_repairs_dependent_squashed_slices_and_clears_diagnosis() {
    let fixture = Fixture::new();
    let state = crate::diagnostics_unshipped::State::default();
    let config = crate::core_config::AppliedSettings::new();
    let now = OLD + 13 * 60 * 60 * 1_000;
    state.refresh(&fixture.store, now, &config).unwrap();
    assert!(
        !state.findings().is_empty(),
        "squashed slice commits have not shipped by ancestry"
    );

    let result = fixture.restamp("owner").await.unwrap();
    assert_eq!(result["outcome"], "restamped");
    assert_eq!(result["affectedItemIds"], json!(["s1", "s2"]));
    assert_eq!(result["resolvedMergedRef"], fixture.release);
    for (index, role) in ["s1", "s2"].into_iter().enumerate() {
        assert_eq!(
            fixture.stamp(role).as_deref(),
            Some(fixture.release.as_str())
        );
        let corrections = fixture.store.list_work_stamp_corrections(role).unwrap();
        assert_eq!(corrections.len(), 1);
        assert_eq!(corrections[0].old_ref, fixture.old_refs[index]);
        assert_eq!(corrections[0].new_ref, Some(fixture.release.clone()));
        assert_eq!(corrections[0].reason, "campaign squashed for release");
    }
    for role in ["s3", "s4"] {
        assert!(fixture.stamp(role).is_none());
        assert!(fixture
            .store
            .list_work_stamp_corrections(role)
            .unwrap()
            .is_empty());
    }
    let partial = fixture
        .store
        .completed_settlement("s2", None)
        .unwrap()
        .unwrap();
    assert_eq!(partial.left_out, ["deleted.txt"]);
    assert_eq!(partial.merged_with_changes, ["b[1].txt"]);
    assert_eq!(partial.provenance_ref, "f".repeat(40));
    let versions = ["s1", "s2"].map(|role| fixture.version(role));
    let retry = fixture.restamp("owner").await.unwrap();
    assert_eq!(retry["corrections"], result["corrections"]);
    assert_eq!(versions, ["s1", "s2"].map(|role| fixture.version(role)));
    state.refresh(&fixture.store, now, &config).unwrap();
    assert!(
        state.findings().is_empty(),
        "corrected merged refs are shipped on the next scan"
    );
}

#[tokio::test]
async fn campaign_restamp_refuses_an_open_slice_without_writes() {
    let fixture = Fixture::new();
    Connection::open(&fixture.db)
        .unwrap()
        .execute("UPDATE work_items SET status='open' WHERE id='s4'", [])
        .unwrap();
    let error = fixture.restamp("owner").await.unwrap_err();
    assert_eq!(error.code, "restamp_refused");
    assert!(error.message.contains("s4 is still open"), "{error:?}");
    fixture.delete_integration_branch();
    let error = fixture
        .restamp_slice("s1", &fixture.release)
        .await
        .unwrap_err();
    assert_eq!(error.message, format!(
        "The campaign's integration branch campaign/stack no longer exists in {}, and these items are still open: s4. Set an existing branch with work(action=\"integrate\", id=\"{CAMPAIGN}\", integration_ref=\"…\"), then restamp.",
        fixture.repo.display()
    ));
    fixture.assert_unchanged();
}

#[tokio::test]
async fn campaign_restamp_refuses_a_slice_version_changed_during_verification() {
    let fixture = Fixture::new();
    let versions = ["s1", "s2"].map(|role| fixture.version(role));
    let connection = Connection::open(&fixture.db).unwrap();
    connection
        .busy_timeout(std::time::Duration::from_millis(100))
        .unwrap();
    let integrated = || {
        connection
            .query_row(
                "SELECT COUNT(*) FROM work_settlement_saga WHERE integrated=1",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap()
    };
    let integrated_before = integrated();
    let error = fixture
        .store
        .restamp_campaign(
            &CampaignRestampInput {
                campaign_id: CAMPAIGN.into(),
                caller_session_id: "owner".into(),
                idempotency_key: "version-race".into(),
                merged_ref: fixture.release.clone(),
                notes: "campaign squashed for release".into(),
                paths: Default::default(),
            },
            |_| {
                assert_eq!(
                    connection
                        .execute(
                            "UPDATE work_items SET state_version=state_version+1 WHERE id='s2'",
                            [],
                        )
                        .unwrap(),
                    1
                );
                Ok(fixture.verified_release())
            },
        )
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("the campaign changed while it was being verified; run the restamp again"),
        "{error}"
    );
    fixture.assert_unchanged();
    assert_eq!(fixture.version("s1"), versions[0]);
    assert_eq!(fixture.version("s2"), versions[1] + 1);
    assert_eq!(integrated(), integrated_before);
}

#[tokio::test]
async fn campaign_restamp_refuses_owner_slice_set_or_status_changed_during_verification() {
    for change in [
        "UPDATE consult SET caller_session='another-owner' WHERE consult_id=?1",
        "UPDATE work_items SET campaign_role='verifier' WHERE id='s4' AND campaign_id=?1",
        "UPDATE work_items SET status='open' WHERE id='s4' AND campaign_id=?1",
    ] {
        let fixture = Fixture::new();
        let connection = Connection::open(&fixture.db).unwrap();
        connection
            .busy_timeout(std::time::Duration::from_millis(100))
            .unwrap();
        let error = fixture
            .store
            .restamp_campaign(
                &CampaignRestampInput {
                    campaign_id: CAMPAIGN.into(),
                    caller_session_id: "owner".into(),
                    idempotency_key: "campaign-race".into(),
                    merged_ref: fixture.release.clone(),
                    notes: "campaign squashed for release".into(),
                    paths: Default::default(),
                },
                |_| {
                    assert_eq!(connection.execute(change, [CAMPAIGN]).unwrap(), 1);
                    Ok(fixture.verified_release())
                },
            )
            .unwrap_err();
        assert!(
            error.to_string().contains(
                "the campaign changed while it was being verified; run the restamp again"
            ),
            "{change}: {error}"
        );
        fixture.assert_unchanged();
    }
}

#[tokio::test]
async fn campaign_restamp_refuses_content_changes_and_names_literal_and_deleted_paths() {
    let mut fixture = Fixture::new();
    for path in ["a.txt", "b[1].txt", "deleted.txt"] {
        std::fs::write(fixture.repo.join(path), "not the integration tree\n").unwrap();
    }
    git(&fixture.repo, &["add", "."]);
    git(
        &fixture.repo,
        &["commit", "-qm", "incorrect shipping content"],
    );
    fixture.release = git(&fixture.repo, &["rev-parse", "HEAD"]);
    let error = fixture.restamp("owner").await.unwrap_err();
    assert!(error.message.contains("content differs"), "{error:?}");
    for path in ["a.txt", "b[1].txt", "deleted.txt"] {
        assert!(error.message.contains(path), "{error:?}");
    }
    fixture.assert_unchanged();
}

#[tokio::test]
async fn campaign_restamp_records_landing_changes_per_slice() {
    let mut fixture = Fixture::new();
    for path in ["a.txt", "b[1].txt"] {
        std::fs::write(fixture.repo.join(path), "hand-merged while landing\n").unwrap();
    }
    fixture.squash_with_landing_changes();

    let paths = json!({"merged_with_changes": ["a.txt", "b[1].txt"]});
    let result = fixture.restamp_with("owner", paths.clone()).await.unwrap();
    assert_eq!(result["resolvedMergedRef"], fixture.release);
    assert_eq!(result["affectedItemIds"], json!(["s1", "s2"]));
    for (slice, expected) in [("s1", vec!["a.txt"]), ("s2", vec!["a.txt", "b[1].txt"])] {
        let corrections = fixture.store.list_work_stamp_corrections(slice).unwrap();
        assert_eq!(corrections.len(), 1);
        assert_eq!(
            corrections[0].merged_with_changes.as_ref().unwrap(),
            &expected
        );
        assert_eq!(corrections[0].corrected_by.as_deref(), Some("owner"));
        assert_eq!(corrections[0].left_out, None);
    }
    let replay = fixture.restamp_with("owner", paths).await.unwrap();
    assert_eq!(replay["corrections"], result["corrections"]);
    let error = fixture
        .restamp_with(
            "owner",
            json!({
                "merged_with_changes": ["a.txt"], "left_out": ["b[1].txt"],
            }),
        )
        .await
        .unwrap_err();
    assert!(
        error.message.contains("idempotency key already belongs"),
        "{error:?}"
    );
}

#[tokio::test]
async fn campaign_restamp_names_unlisted_differences_and_refuses_unrelated_list_entries() {
    let mut fixture = Fixture::new();
    for path in ["a.txt", "b[1].txt"] {
        std::fs::write(fixture.repo.join(path), "hand-merged while landing\n").unwrap();
    }
    fixture.squash_with_landing_changes();

    let error = fixture
        .restamp_with("owner", json!({"merged_with_changes": ["a.txt"]}))
        .await
        .unwrap_err();
    assert_eq!(error.code, "restamp_refused");
    assert!(
        error.message.contains("Unlisted files: b[1].txt"),
        "{error:?}"
    );
    let error = fixture
        .restamp_with(
            "owner",
            json!({
                "merged_with_changes": ["a.txt", "b[1].txt", "unrelated.txt"],
            }),
        )
        .await
        .unwrap_err();
    assert!(error.message.contains("never changed"), "{error:?}");
    assert!(error.message.contains("unrelated.txt"), "{error:?}");
    fixture.assert_unchanged();
}

#[tokio::test]
async fn campaign_restamp_refusal_enables_one_retry_for_changed_and_missing_paths() {
    let mut fixture = Fixture::new();
    std::fs::write(fixture.repo.join("a.txt"), "hand-merged while landing\n").unwrap();
    std::fs::remove_file(fixture.repo.join("b[1].txt")).unwrap();
    fixture.squash_with_landing_changes();

    let error = fixture.restamp("owner").await.unwrap_err();
    assert!(error.message.contains("in 2 paths. Changed at the merged ref (merged_with_changes): [\"a.txt\"]. Missing at the merged ref (left_out): [\"b[1].txt\"]."), "{error:?}");
    fixture.assert_unchanged();
    let result = fixture
        .restamp_with(
            "owner",
            json!({
                "merged_with_changes": ["a.txt"], "left_out": ["b[1].txt"],
            }),
        )
        .await
        .unwrap();
    assert_eq!(result["resolvedMergedRef"], fixture.release);
}

#[tokio::test]
async fn campaign_restamp_partial_refusal_splits_all_remaining_paths() {
    let mut fixture = Fixture::new();
    std::fs::write(fixture.repo.join("a.txt"), "hand-merged\n").unwrap();
    std::fs::remove_file(fixture.repo.join("b[1].txt")).unwrap();
    std::fs::write(fixture.repo.join("deleted.txt"), "restored while landing\n").unwrap();
    fixture.squash_with_landing_changes();

    let error = fixture
        .restamp_with("owner", json!({"merged_with_changes": ["a.txt"]}))
        .await
        .unwrap_err();
    assert!(error.message.contains("in 2 paths. Changed at the merged ref (merged_with_changes): [\"deleted.txt\"]. Missing at the merged ref (left_out): [\"b[1].txt\"]."), "{error:?}");
    fixture.assert_unchanged();
    fixture
        .restamp_with(
            "owner",
            json!({
                "merged_with_changes": ["a.txt", "deleted.txt"], "left_out": ["b[1].txt"],
            }),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn campaign_restamp_requires_left_out_for_a_missing_slice_path() {
    let mut fixture = Fixture::new();
    std::fs::write(fixture.repo.join("a.txt"), "hand-merged while landing\n").unwrap();
    std::fs::remove_file(fixture.repo.join("b[1].txt")).unwrap();
    fixture.squash_with_landing_changes();

    let error = fixture
        .restamp_with("owner", json!({"merged_with_changes": ["a.txt"]}))
        .await
        .unwrap_err();
    assert!(
        error.message.contains("Unlisted files: b[1].txt"),
        "{error:?}"
    );
    let error = fixture
        .restamp_with(
            "owner",
            json!({"merged_with_changes": ["a.txt", "b[1].txt"]}),
        )
        .await
        .unwrap_err();
    assert!(
        error
            .message
            .contains("missing at merged_ref: b[1].txt; use left_out"),
        "{error:?}"
    );
    fixture.assert_unchanged();

    fixture
        .restamp_with(
            "owner",
            json!({
                "merged_with_changes": ["a.txt"], "left_out": ["b[1].txt"],
            }),
        )
        .await
        .unwrap();
    for (slice, expected) in [("s1", vec![]), ("s2", vec!["b[1].txt"])] {
        let corrections = fixture.store.list_work_stamp_corrections(slice).unwrap();
        assert_eq!(corrections[0].left_out.as_ref().unwrap(), &expected);
        let settlement = fixture
            .store
            .completed_settlement(slice, None)
            .unwrap()
            .unwrap();
        assert_eq!(settlement.left_out, expected);
    }
}

#[tokio::test]
async fn campaign_restamp_refuses_a_non_owner_even_on_replay() {
    let fixture = Fixture::new();
    let error = fixture.restamp("other-head").await.unwrap_err();
    assert_eq!(error.code, "restamp_refused");
    assert_eq!(error.message, "restamp_refused: The campaign can't be restamped: only the Fonso that owns the campaign can do it.\nReview work(action=\"show\", id=...) and correct the request or repository state before retrying restamp.");
    fixture.assert_unchanged();
    fixture.restamp("owner").await.unwrap();
    assert!(fixture
        .restamp("other-head")
        .await
        .unwrap_err()
        .message
        .contains("only the Fonso that owns the campaign"));
}

#[tokio::test]
async fn campaign_restamp_uses_last_settled_merge_after_the_branch_is_deleted() {
    let fixture = Fixture::new();
    fixture.delete_integration_branch();
    let changed = fixture.advance_release(&[("a.txt", "changed when shipping\n")]);
    let error = fixture
        .restamp_with("owner", json!({"merged_ref": changed}))
        .await
        .unwrap_err();
    assert!(
        error
            .message
            .contains(&format!("integration tip {}", fixture.old_refs[1])),
        "{error:?}"
    );
    assert!(error.message.contains("[\"a.txt\"]"), "{error:?}");
    assert!(comparison_id(&error.message).starts_with("cmp_"));
    fixture.assert_unchanged();
    let corrected = fixture.restamp("owner").await.unwrap();
    assert_eq!(corrected["affectedItemIds"], json!(["s1", "s2"]));
    assert_eq!(corrected["resolvedMergedRef"], fixture.release);

    fixture.prune_integration_merges();
    let error = fixture.restamp("owner").await.unwrap_err();
    assert_eq!(error.message, "The campaign can't be restamped: the integration branch campaign/stack no longer exists, and the deliveries of s1, s2 can't be read any more. Restamp these slices one by one, with notes and left_out or unintegrated: true.");
}

#[tokio::test]
async fn campaign_restamp_uses_each_delivery_after_the_last_merge_is_pruned() {
    let fixture = Fixture::build(false);
    fixture.delete_integration_branch();
    fixture.prune_integration_merges();
    let changed = fixture.advance_release(&[("b[1].txt", "changed when shipping\n")]);
    let error = fixture
        .restamp_with("owner", json!({"merged_ref": changed}))
        .await
        .unwrap_err();
    assert!(
        error.message.contains("the recorded slice deliveries"),
        "{error:?}"
    );
    assert!(error.message.contains("[\"b[1].txt\"]"), "{error:?}");
    fixture.assert_unchanged();
    let corrected = fixture
        .restamp_with(
            "owner",
            json!({
                "merged_ref": changed, "comparison": comparison_id(&error.message),
            }),
        )
        .await
        .unwrap();
    assert_eq!(corrected["affectedItemIds"], json!(["s1", "s2"]));
    assert_eq!(corrected["resolvedMergedRef"], changed);
    assert_eq!(
        fixture.store.list_work_stamp_corrections("s1").unwrap()[0].merged_with_changes,
        Some(vec![])
    );
    assert_eq!(
        fixture.store.list_work_stamp_corrections("s2").unwrap()[0].merged_with_changes,
        Some(vec!["b[1].txt".into()])
    );
}

#[tokio::test]
async fn campaign_restamp_each_slice_after_branch_deletion_allows_settled_but_not_running_followers(
) {
    let fixture = Fixture::build(false);
    let conn = Connection::open(&fixture.db).unwrap();
    conn.execute_batch(
        "UPDATE work_items SET status='in_progress' WHERE id='s2';
        UPDATE work_dispatch_intent SET state='launched' WHERE item_id='s2';",
    )
    .unwrap();
    let error = fixture
        .restamp_slice("s1", &fixture.old_refs[0])
        .await
        .unwrap_err();
    assert_eq!(error.code, "restamp_refused");
    assert_eq!(error.message, "Restamp refused: these items build on this one and are still open: s2. Restamp when they are finished. To move all slices of a finished campaign at once, call work(action=\"restamp\") with the campaign's id.");
    conn.execute_batch(
        "UPDATE work_items SET status='done' WHERE id='s2';
        UPDATE work_dispatch_intent SET state='settled' WHERE item_id='s2';",
    )
    .unwrap();
    fixture.delete_integration_branch();

    let changed =
        fixture.advance_release(&[("a.txt", "changed one\n"), ("b[1].txt", "changed two\n")]);
    for (role, path) in [("s1", "a.txt"), ("s2", "b[1].txt")] {
        let error = fixture.restamp_slice(role, &changed).await.unwrap_err();
        assert!(error.message.contains(path), "{error:?}");
        assert!(comparison_id(&error.message).starts_with("cmp_"));
    }
    fixture.assert_unchanged();
    let first = fixture.restamp_slice("s1", &fixture.release).await.unwrap();
    assert_eq!(first["affectedItemIds"], json!(["s1", "s2"]));
    let second = fixture.restamp_slice("s2", &fixture.release).await.unwrap();
    assert_eq!(second["affectedItemIds"], json!(["s2"]));
    for role in ["s1", "s2"] {
        assert_eq!(
            fixture.stamp(role).as_deref(),
            Some(fixture.release.as_str())
        );
    }
}

#[tokio::test]
async fn campaign_restamp_refuses_a_commit_outside_the_shipping_target() {
    let mut fixture = Fixture::new();
    fixture.release = fixture.old_refs[1].clone();
    let error = fixture.restamp("owner").await.unwrap_err();
    assert!(
        error.message.contains("not on integration target main"),
        "{error:?}"
    );
    fixture.assert_unchanged();
}

#[tokio::test]
async fn campaign_restamp_rolls_back_every_correction_when_a_later_write_fails() {
    let fixture = Fixture::new();
    Connection::open(&fixture.db).unwrap().execute_batch(
        "CREATE TRIGGER fail_second_stamp BEFORE UPDATE OF merged_ref ON work_items WHEN NEW.id='s2'
         BEGIN SELECT RAISE(ABORT, 'injected second-stamp failure'); END;",
    ).unwrap();
    let error = fixture.restamp("owner").await.unwrap_err();
    // The request was fine, so the reply doesn't tell the caller to correct it.
    assert_eq!(error.code, "store_error");
    assert!(
        error.message.ends_with("injected second-stamp failure"),
        "{error:?}"
    );
    fixture.assert_unchanged();
}

#[tokio::test]
async fn a_failed_score_correction_is_a_store_error_whatever_its_text_says() {
    let fixture = Fixture::new();
    seed_standalone_settlement(
        &fixture,
        "wi_scored",
        &fixture.repo,
        &fixture.release,
        "owner",
    );
    let conn = Connection::open(&fixture.db).unwrap();
    conn.execute(
        "UPDATE manager_task_evaluation SET outcome='finalized' WHERE background_task_id='bg_wi_scored'",
        [],
    )
    .unwrap();
    let rescore = |caller: &str| {
        fixture.runtime.dispatch(
            "work.rescore",
            json!({"id": "wi_scored", "idempotencyKey": "correct-score", "score": 62,
                "notes": "a defect turned up later", "callerSessionID": caller}),
        )
    };
    let refusal = rescore("other-head").await.unwrap_err();
    assert_eq!(refusal.code, "permission_denied");
    assert_eq!(
        refusal.message,
        "The score can't be corrected: only the Fonso that owns the item can do it."
    );

    conn.execute_batch(
        "CREATE TRIGGER fail_score_correction BEFORE INSERT ON work_score_correction
         BEGIN SELECT RAISE(ABORT, 'rescore_refused: not_owner'); END;",
    )
    .unwrap();
    let fault = rescore("owner").await.unwrap_err();
    assert_eq!(fault.code, "store_error", "{fault:?}");
    let score = || {
        let evaluation = fixture.store.get_evaluation("bg_wi_scored").unwrap();
        evaluation.unwrap().work_quality
    };
    assert_eq!(score(), Some(89));

    conn.execute_batch("DROP TRIGGER fail_score_correction")
        .unwrap();
    rescore("owner").await.unwrap();
    assert_eq!(score(), Some(62));
}

#[tokio::test]
async fn campaign_restamp_uses_the_recorded_branch_upstream_as_target() {
    let fixture = Fixture::new();
    git(&fixture.repo, &["branch", "shipping", &fixture.release]);
    git(
        &fixture.repo,
        &["branch", "--set-upstream-to=shipping", "campaign/stack"],
    );
    let base = git(&fixture.repo, &["rev-parse", "main~2"]);
    git(&fixture.repo, &["switch", "--detach", "-q"]);
    git(&fixture.repo, &["branch", "-f", "main", &base]);
    let result = fixture.restamp("owner").await.unwrap();
    assert_eq!(result["resolvedMergedRef"], fixture.release);
}

#[tokio::test]
async fn campaign_restamp_accepts_a_large_comparison_by_the_id_its_short_refusal_gives() {
    let mut fixture = Fixture::new();
    let folder = "crates/example-component-with-a-long-name/tests/fixtures/recorded-conversations";
    let paths = (0..600)
        .map(|index| format!("{folder}/different-{index:03}-with-a-descriptive-name.json"))
        .collect::<Vec<_>>();
    std::fs::create_dir_all(fixture.repo.join(folder)).unwrap();
    for path in &paths {
        std::fs::write(fixture.repo.join(path), "shipping difference\n").unwrap();
    }
    git(&fixture.repo, &["add", "."]);
    git(&fixture.repo, &["commit", "-qm", "many differences"]);
    fixture.release = git(&fixture.repo, &["rev-parse", "HEAD"]);
    Connection::open(&fixture.db)
        .unwrap()
        .execute(
            "UPDATE manager_task_result SET result_text=?1 WHERE background_task_id='bg_s2'",
            [format!(
                "<alfonso_background_result>{}</alfonso_background_result>",
                json!({"changed_files": paths, "status": "completed"})
            )],
        )
        .unwrap();
    let id = |message: &str| {
        let (_, rest) = message.split_once("comparison=\"").unwrap();
        rest.split('"').next().unwrap().to_owned()
    };
    let wrong_list = json!({"left_out": [paths[0]]});
    let mut ids = Vec::new();
    for options in [
        json!({}),
        wrong_list,
        json!({"comparison": "cmp_0123456789abcdef"}),
    ] {
        let error = fixture
            .restamp_with("owner", options.clone())
            .await
            .unwrap_err();
        assert!(
            error.message.len() < 2_048,
            "{} bytes for {options}: {error:?}",
            error.message.len()
        );
        assert!(
            error.message.contains("600 delivered files differ")
                && error.message.contains("600 are changed"),
            "{error:?}"
        );
        let report = error
            .message
            .split_whitespace()
            .map(|word| word.trim_end_matches('.'))
            .find(|word| word.contains("integration-comparisons"))
            .unwrap();
        let report: Value = serde_json::from_slice(&std::fs::read(report).unwrap()).unwrap();
        assert_eq!(
            report["detail"]["retry"],
            json!({"left_out": [], "merged_with_changes": paths})
        );
        ids.push(id(&error.message));
    }
    assert!(ids.iter().all(|id| *id == ids[0]), "{ids:?}");
    fixture.assert_unchanged();

    fixture
        .restamp_with("owner", json!({"comparison": ids[0]}))
        .await
        .unwrap();
    assert_eq!(fixture.stamp("s2"), Some(fixture.release.clone()));
    let corrections = fixture.store.list_work_stamp_corrections("s2").unwrap();
    assert_eq!(corrections[0].merged_with_changes.as_ref(), Some(&paths));
}
