    // Which slices of a campaign start together, included into spec.rs.

    use prefrontal_base::worktree::new_project::first_slice_wait;

    fn new_project_runtime() -> Arc<ManagerRuntime> {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.select_result.lock().unwrap() = Some(Ok(successful_mason_route()));
        runtime_with_cooldown_recorder(recorder)
    }

    fn commit_project_file(repo: &Path, path: &str) {
        std::fs::create_dir_all(repo.join(path).parent().unwrap()).unwrap();
        std::fs::write(repo.join(path), "content\n").unwrap();
        campaign_root_git(repo, &["add", "."]);
        campaign_root_git(repo, &["commit", "-qm", path]);
    }

    /// An existing project starts every independent slice at once, whatever its language
    /// and wherever its build files are.
    #[tokio::test]
    async fn an_existing_project_dispatches_every_independent_slice_in_one_pass() {
        let rt = new_project_runtime();
        for (id, file) in [
            ("ct_java_project", "src/main/java/app/App.java"),
            ("ct_nested_rust_project", "backend/server/Cargo.toml"),
            ("ct_python_project", "requirements.txt"),
        ] {
            let repo = rt.core_ctx.project_root.join(id);
            crate::runtime_tests::spec_campaign::gather_evidence::init_git_repo(&repo);
            commit_project_file(&repo, file);
            let slices = seed_spec_dispatch_campaign(&rt, id, &repo, 4);
            let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
            rt.campaign.spec.drive(&rt.owned_campaign_context(), &snapshot).await.unwrap();
            assert_eq!(claimed_slice_ids(&rt, &slices).len(), 4, "{file}");
            assert_eq!(first_slice_wait(id), None);
        }
    }

    /// The first slice of a new project runs alone until the branch the slices start
    /// from has a source file. What lies in the project's folder doesn't count, neither
    /// uncommitted nor on another branch.
    #[tokio::test]
    async fn a_new_project_runs_its_first_slice_alone_until_the_branch_has_source_files() {
        let rt = new_project_runtime();
        // Keep dispatch queued so the fixture exercises worktree planning without
        // requiring a real host session. Claim-only assertions cannot observe a
        // filesystem leak from the subsequent launch pass.
        let held_slot = crate::manager_runtime::tests::hold_fixture_project_pools(&rt);
        let id = "ct_new_project";
        let repo = rt.core_ctx.project_root.join("new-project-repo");
        crate::runtime_tests::spec_campaign::gather_evidence::init_git_repo(&repo);
        campaign_root_git(&repo, &["branch", "work/slices"]);
        let slices = seed_spec_dispatch_campaign(&rt, id, &repo, 3);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE campaign SET integration_ref='work/slices' WHERE campaign_id=?1", [id]).unwrap();
        drop(conn);
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let drive = || async { rt.campaign.spec.drive(&rt.owned_campaign_context(), &snapshot).await.unwrap() };

        assert!(drive().await, "the first slice of a new project is claimed");
        let first = claimed_slice_ids(&rt, &slices);
        assert_eq!(first, slices[..1]);
        std::fs::write(repo.join("Cargo.toml"), "[workspace]\n").unwrap();
        drive().await;
        assert_eq!(claimed_slice_ids(&rt, &slices), first);
        assert_eq!(first_slice_wait(id).as_deref(), Some("s1"));
        for waiting in &slices[1..] {
            let item = rt.store.get_item(waiting).unwrap().unwrap();
            assert!(!item.description.unwrap_or_default().contains("dispatch_check"), "a waiting slice isn't checked");
        }

        let landing = rt.core_ctx.project_root.join("landing-checkout");
        campaign_root_git(&repo, &["worktree", "add", "-q", &landing.to_string_lossy(), "work/slices"]);
        commit_project_file(&landing, "app/main.py");
        assert!(drive().await, "the other slices start once the branch has a source file");
        assert_eq!(claimed_slice_ids(&rt, &slices), slices);
        assert_eq!(first_slice_wait(id), None);

        let intent = rt.store.list_dispatch_attempts(&first[0], 1).unwrap().pop().unwrap();
        let task = rt.store.get_task(&intent.bg_task_id).unwrap().expect("first slice dispatch reaches a durable queued task");
        let planned = parse_worktree(&task).expect("queued slice has a planned worktree");
        assert!(Path::new(&planned.path).starts_with(&rt.core_ctx.project_root), "spec dispatch worktree escaped its fixture: {}", planned.path);
        let config = rt.core_ctx.worktrees.lock().unwrap().clone();
        let materialized = crate::worktree::materialize_task_worktree(&config, planned).unwrap();
        assert!(Path::new(&materialized.path).join(".git").is_file(), "the dispatch path must exercise actual worktree creation");
        drop(held_slot);
    }

    /// A project of documents never gets a source file. Once one slice has settled,
    /// nothing is left to lay out, and the others start together.
    #[tokio::test]
    async fn a_settled_slice_ends_the_wait_in_a_project_that_never_gets_source_files() {
        let rt = new_project_runtime();
        let id = "ct_document_project";
        let repo = rt.core_ctx.project_root.join("document-repo");
        crate::runtime_tests::spec_campaign::gather_evidence::init_git_repo(&repo);
        let slices = seed_spec_dispatch_campaign(&rt, id, &repo, 4);
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        rt.campaign.spec.drive(&rt.owned_campaign_context(), &snapshot).await.unwrap();
        assert_eq!(claimed_slice_ids(&rt, &slices).len(), 1);
        let tip = git_head_for_directory(&repo).unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE work_items SET status='done',claimed_by=NULL,merged_ref=?2 WHERE id=?1", rusqlite::params![slices[0], tip]).unwrap();
        conn.execute("UPDATE work_dispatch_intent SET state='settled',settled_at=?2 WHERE item_id=?1", rusqlite::params![slices[0], now_ms()]).unwrap();
        drop(conn);
        rt.campaign.spec.drive(&rt.owned_campaign_context(), &snapshot).await.unwrap();
        assert_eq!(claimed_slice_ids(&rt, &slices).len(), 4);
    }
