    // The branch of a campaign whose draft names none, included into spec.rs.

    type CampaignRootFixture = crate::task_lifecycle::launch_admission::tests::Fixture;

    fn campaign_branch_runtime(f: &CampaignRootFixture) -> Arc<ManagerRuntime> {
        let recorder = Arc::new(FakeRouteCooldownRecorder::default());
        *recorder.select_result.lock().unwrap() = Some(Ok(successful_mason_route()));
        campaign_root_runtime_from(runtime_with_cooldown_recorder(recorder), f)
    }

    async fn fire_at_second_root(
        rt: &Arc<ManagerRuntime>,
        f: &CampaignRootFixture,
        name: &str,
        front_matter: &str,
        body: &str,
    ) -> Result<Value, prefrontal_base::op_error::ManagerOpError> {
        let draft = campaign_root_draft(f, name, &format!("root: {}\n{front_matter}", f.second));
        let text = std::fs::read_to_string(&draft).unwrap();
        std::fs::write(&draft, text.replacen("Ship the bounded change.", &format!("Ship the bounded change. {body}"), 1)).unwrap();
        let params = campaign_root_fire_params(&f.home, &draft);
        rt.campaign.start_athena_request(rt.owned_campaign_ports(), params, "athena.consult").await
    }

    /// `main` is the default branch, and `feature/x` with work of its own is checked out.
    fn check_out_a_feature_branch(second: &Path) -> String {
        campaign_root_git(second, &["branch", "-M", "main"]);
        let main = git_head_for_directory(second).unwrap();
        campaign_root_git(second, &["checkout", "-qb", "feature/x"]);
        std::fs::write(second.join("src/lib.rs"), "// rewritten on the feature branch\n").unwrap();
        std::fs::create_dir_all(second.join("feature-only")).unwrap();
        for file in ["src/only_there.rs", "feature-only/notes.md", "src/planned.rs"] {
            std::fs::write(second.join(file), "only on the feature branch\n").unwrap();
        }
        campaign_root_git(second, &["add", "."]);
        campaign_root_git(second, &["commit", "-qm", "feature work"]);
        main
    }

    /// The panel reviews the code the slices start from: the default branch's, not
    /// what happens to be checked out. The campaign records the branch, so a default
    /// that changes later doesn't move it.
    #[tokio::test]
    async fn campaign_without_integration_ref_is_reviewed_and_built_on_the_default_branch() {
        let f = campaign_root_project();
        let rt = campaign_branch_runtime(&f);
        let second = Path::new(&f.second);
        let main = check_out_a_feature_branch(second);
        let receipt = fire_at_second_root(&rt, &f, "default.md", "", "").await.unwrap();
        assert_eq!(receipt["notice"], "Reviewed and built on `main`: its slices start from `main` and merge into it. `feature/x` is checked out; to build on that instead, cancel this campaign and fire it with `integration_ref: feature/x`.");
        let id = receipt["consultId"].as_str().unwrap().to_string();
        let consult = rt.store.get_consult(&id).unwrap().unwrap();
        assert_eq!(consult.evidence_head_sha.as_deref(), Some(main.as_str()));
        assert_eq!(consult.evidence_ref.as_deref(), Some("main"));
        let read_root = rt.campaign.evidence_read_root(rt.campaign_ports(), &consult).await.unwrap();
        assert_eq!(std::fs::read_to_string(read_root.join("src/lib.rs")).unwrap(), "// second root\n");

        campaign_root_git(second, &["update-ref", "refs/remotes/origin/develop", "feature/x"]);
        campaign_root_git(second, &["symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/develop"]);
        rt.campaign.consult_runtime_drive_consult(rt.owned_campaign_ports(), &id).await;
        let campaign = rt.store.get_campaign(&id).unwrap().expect("intake promotes the campaign");
        assert_eq!(campaign.integration_ref.as_deref(), Some("main"));
    }

    /// A campaign from before the fire recorded unnamed branches keeps running. Firing
    /// its draft again joins it, and doesn't claim a branch it wasn't reviewed on.
    #[tokio::test]
    async fn repeating_a_fire_joins_a_campaign_that_has_no_branch_recorded() {
        let f = campaign_root_project();
        let rt = campaign_branch_runtime(&f);
        check_out_a_feature_branch(Path::new(&f.second));
        let first = fire_at_second_root(&rt, &f, "repeated.md", "", "").await.unwrap();
        let again = fire_at_second_root(&rt, &f, "repeated.md", "", "").await.unwrap();
        assert_eq!((&again["consultId"], &again["adopted"]), (&first["consultId"], &json!(true)));
        assert_eq!(again["notice"], first["notice"]);

        let id = first["consultId"].as_str().unwrap();
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE consult SET evidence_ref=NULL,fire_identity_json=json_set(fire_identity_json,'$.evidence_ref',NULL) WHERE consult_id=?1", [id]).unwrap();
        let again = fire_at_second_root(&rt, &f, "repeated.md", "", "").await.unwrap();
        assert_eq!((&again["consultId"], &again["adopted"]), (&first["consultId"], &json!(true)));
        assert!(again["notice"].is_null(), "{again}");

        conn.execute("UPDATE consult SET fire_identity_json=json_set(fire_identity_json,'$.selection_mode','other') WHERE consult_id=?1", [id]).unwrap();
        let error = fire_at_second_root(&rt, &f, "repeated.md", "", "").await.unwrap_err();
        assert_eq!(error.code, "spec_fire_conflict");
    }

    #[tokio::test]
    async fn campaign_without_integration_ref_says_so_when_no_branch_is_checked_out() {
        let f = campaign_root_project();
        let rt = campaign_branch_runtime(&f);
        let second = Path::new(&f.second);
        campaign_root_git(second, &["branch", "-M", "main"]);
        let receipt = fire_at_second_root(&rt, &f, "on-default.md", "", "").await.unwrap();
        assert!(receipt["notice"].is_null(), "{receipt}");

        campaign_root_git(second, &["checkout", "-q", "--detach"]);
        let receipt = fire_at_second_root(&rt, &f, "detached.md", "", "Again.").await.unwrap();
        let notice = receipt["notice"].as_str().unwrap();
        assert!(notice.starts_with("Reviewed and built on `main`: its slices start from `main` and merge into it. No branch is checked out in "), "{notice}");
        assert!(notice.ends_with("to build on another one, cancel this campaign and fire it with `integration_ref: <branch>`."), "{notice}");
    }

    /// `origin/HEAD` keeps the old name in clones made before a repository renamed
    /// its default branch.
    fn rename_the_default_branch(second: &Path) {
        campaign_root_git(second, &["branch", "-M", "main"]);
        campaign_root_git(second, &["update-ref", "refs/remotes/origin/master", "HEAD"]);
        campaign_root_git(second, &["symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/master"]);
    }

    #[tokio::test]
    async fn campaign_without_a_buildable_repository_is_refused_before_its_rounds() {
        let f = campaign_root_project();
        let rt = campaign_branch_runtime(&f);
        let second = Path::new(&f.second);
        rename_the_default_branch(second);
        let before = consult_count(&rt);
        let error = fire_at_second_root(&rt, &f, "renamed.md", "", "").await.unwrap_err();
        assert_eq!((error.code, error.message.as_str()), ("integration_ref_not_found", "This repository's default branch `master` doesn't exist here, so no slice could start. Set `integration_ref` in the draft to an existing local branch, for example `main`, and fire again."));
        campaign_root_git(second, &["checkout", "-q", "--detach"]);
        let error = fire_at_second_root(&rt, &f, "renamed.md", "", "").await.unwrap_err();
        assert_eq!((error.code, error.message.as_str()), ("integration_ref_not_found", "This repository's default branch `master` doesn't exist here, so no slice could start. Set `integration_ref` in the draft to an existing local branch, and fire again."));

        rt.core_ctx.projects_consumer.store(Arc::new(crate::task_lifecycle::launch_admission::tests::SingleRootAuthority));
        let folder = f.dir.join("plain-folder");
        std::fs::create_dir_all(&folder).unwrap();
        let text = folder.to_string_lossy().into_owned();
        let draft = folder.join("spec.md");
        let body = crate::runtime_tests::spec_campaign::campaign_scaffolding::valid_spec_draft();
        let fire = || rt.campaign.start_athena_request(rt.owned_campaign_ports(), campaign_root_fire_params(&text, &draft), "athena.consult");
        std::fs::write(&draft, body).unwrap();
        let error = fire().await.unwrap_err();
        assert_eq!((error.code, error.message), ("not_a_git_repository", format!("A spec campaign builds in Git worktrees, and {text} isn't in a Git repository. Run `git init` there and make a first commit, then fire again.")));
        campaign_root_git(&folder, &["init", "-q"]);
        let error = fire().await.unwrap_err();
        assert_eq!((error.code, error.message), ("repository_has_no_commit", format!("A spec campaign builds in Git worktrees, and {text} has no commit yet. Make a first commit, then fire again.")));
        assert_eq!(consult_count(&rt), before, "a refused fire records no consult");

        // A validation-only draft is never cut into slices, so it needs no branch.
        std::fs::remove_dir_all(folder.join(".git")).unwrap();
        std::fs::write(&draft, body.replacen("---\ntitle:", "---\nvalidation_only: true\ntitle:", 1)).unwrap();
        fire().await.expect("a validation-only draft fires outside Git");
    }

    /// Only a path that the checked-out branch has and the default one hasn't shows
    /// that the spec is about the checked-out code.
    #[tokio::test]
    async fn a_spec_about_the_checked_out_branch_is_refused_with_both_branches_named() {
        let f = campaign_root_project();
        let rt = campaign_branch_runtime(&f);
        check_out_a_feature_branch(Path::new(&f.second));
        let text = "Change `src/only_there.rs` and feature-only/.";
        let error = fire_at_second_root(&rt, &f, "feature.md", "", text).await.unwrap_err();
        assert_eq!((error.code, error.message.as_str()), ("draft_invalid", "The spec names paths that exist on `feature/x`, which is checked out, but not on `main`, where this campaign would be reviewed and built: `feature-only`, `src/only_there.rs`. To build on `feature/x`, fire again with `integration_ref: feature/x`. To build on `main` anyway, fire again with `integration_ref: main`."));
        for front_matter in ["evidence: { include: [\"src/only_there.rs\"] }\n", "read_only: [src/only_there.rs]\n"] {
            let error = fire_at_second_root(&rt, &f, "named.md", front_matter, "").await.unwrap_err();
            assert!(error.message.starts_with("The spec names paths that exist on `feature/x`"), "{front_matter}: {}", error.message);
        }

        fire_at_second_root(&rt, &f, "main-anyway.md", "integration_ref: main\n", text).await.expect("a named branch is the owner's choice");
        let harmless = "Create `src/planned.rs`. The feature-only rule and src/lib.rs stay, and `src/nowhere.rs` too.";
        fire_at_second_root(&rt, &f, "harmless.md", "", harmless).await.expect("no path is only on the checked-out branch");

        // Evidence from the checked-out branch would be reviewed and never built.
        let draft = campaign_root_draft(&f, "evidence-ref.md", &format!("root: {}\n", f.second));
        let mut params = campaign_root_fire_params(&f.home, &draft);
        params.evidence = Some(AthenaEvidenceParams { revision: Some("feature/x".into()), include: Vec::new() });
        let error = rt.campaign.start_athena_request(rt.owned_campaign_ports(), params, "athena.consult").await.unwrap_err();
        assert_eq!((error.code, error.message.as_str()), ("invalid_request", "athena.consult evidence.ref `feature/x` conflicts with `main`, the default branch this campaign is reviewed and built on. Drop evidence.ref, or set `integration_ref: feature/x` in the draft to build on that branch."));
    }

    /// Nobody chose the default branch, so a stale one never refuses the campaign: it
    /// starts from the local commit and says why. A branch the owner named still
    /// refuses.
    #[tokio::test]
    async fn a_stale_default_branch_never_refuses_a_campaign() {
        let f = campaign_root_project();
        let rt = campaign_branch_runtime(&f);
        let second = Path::new(&f.second);
        campaign_root_git(second, &["branch", "-M", "main"]);
        let local = git_head_for_directory(second).unwrap();
        let upstream = f.dir.join("upstream.git");
        campaign_root_git(second, &["clone", "-q", "--bare", ".", &upstream.to_string_lossy()]);
        campaign_root_git(second, &["remote", "add", "origin", &upstream.to_string_lossy()]);
        campaign_root_git(second, &["fetch", "-q", "origin"]);
        campaign_root_git(second, &["branch", "-q", "--set-upstream-to=origin/main", "main"]);
        let expect_notice = |receipt: &Value, reason: &str, commit: &str| {
            let notice = receipt["notice"].as_str().unwrap_or_default();
            assert!(notice.starts_with("`main` couldn't be refreshed from its remote ("), "{receipt}");
            assert!(notice.contains(reason), "{receipt}");
            assert!(notice.ends_with(&format!("), so this campaign starts from the local commit {commit}.")), "{receipt}");
        };

        // The remote moves on while the checkout of main has changes of its own.
        let other = f.dir.join("other-clone");
        campaign_root_git(second, &["clone", "-q", &upstream.to_string_lossy(), &other.to_string_lossy()]);
        campaign_root_git(&other, &["commit", "-q", "--allow-empty", "-m", "remote work"]);
        campaign_root_git(&other, &["push", "-q", "origin", "HEAD:main"]);
        std::fs::write(second.join("src/lib.rs"), "// the person's own edit\n").unwrap();
        let receipt = fire_at_second_root(&rt, &f, "dirty.md", "", "First.").await.expect("a dirty checkout behind its remote");
        expect_notice(&receipt, "has uncommitted changes", &local);
        let refused = fire_at_second_root(&rt, &f, "dirty-named.md", "integration_ref: main\n", "First.").await.unwrap_err();
        assert_eq!(refused.code, "integration_ref_dirty_checkout");

        campaign_root_git(second, &["commit", "-qam", "local work"]);
        let diverged = git_head_for_directory(second).unwrap();
        let receipt = fire_at_second_root(&rt, &f, "diverged.md", "", "Second.").await.expect("a diverged branch");
        expect_notice(&receipt, "it has diverged from refs/remotes/origin/main: 1 commit(s) ahead, 1 behind", &diverged);
        let id = receipt["consultId"].as_str().unwrap();
        let consult = rt.store.get_consult(id).unwrap().unwrap();
        assert_eq!(consult.evidence_head_sha.as_deref(), Some(diverged.as_str()));

        std::fs::remove_dir_all(&upstream).unwrap();
        let receipt = fire_at_second_root(&rt, &f, "offline.md", "", "Third.").await.expect("an unreachable remote");
        expect_notice(&receipt, "fatal:", &diverged);
    }

    /// Drive one slice against a branch that is gone. Every "Try again" that found no
    /// branch is asked again, and a slice asked under the old options gets the new question.
    #[tokio::test]
    async fn a_slice_whose_branch_is_gone_asks_until_it_can_start() {
        let f = campaign_root_project();
        let rt = campaign_branch_runtime(&f);
        let second = Path::new(&f.second);
        campaign_root_git(second, &["branch", "-M", "main"]);
        campaign_root_git(second, &["branch", "work/slices"]);
        let id = "ct_branch_gone";
        let slices = seed_spec_dispatch_campaign(&rt, id, second, 1);
        let slice = &slices[0];
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE campaign SET integration_ref='work/slices' WHERE campaign_id=?1", [id]).unwrap();
        drop(conn);
        campaign_root_git(second, &["branch", "-D", "work/slices"]);
        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        let pending = || AskStore::list_pending_parent_asks_for_task(rt.store.as_ref(), slice).unwrap();
        let mut asked = BTreeSet::new();
        for answer in [Some("Try again"), Some("Dispatch anyway accepting the named drift"), None] {
            for _ in 0..2 {
                rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot).await.unwrap();
            }
            let open = pending();
            assert_eq!(open.len(), 1, "a held slice always has its question open");
            assert_eq!(open[0].question, format!("{slice} can't start: the branch `work/slices` doesn't exist any more. Create it again, or name another one with work(action=\"integrate\", id=\"{id}\", integration_ref=\"<branch>\"). Then choose \"Try again\"."));
            let options = open[0].options.iter().flatten().map(|option| option.label.as_str()).collect::<Vec<_>>();
            assert_eq!(options, ["Try again", "Cancel the slice"]);
            assert!(asked.insert(open[0].request_id.clone()), "an answered question isn't reused");
            if let Some(answer) = answer {
                AskStore::persist_answer(rt.store.as_ref(), &open[0].request_id, answer, now_ms()).unwrap();
            }
        }
        assert!(claimed_slice_ids(&rt, &slices).is_empty());

        campaign_root_git(second, &["branch", "work/slices"]);
        rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot).await.unwrap();
        assert_eq!(claimed_slice_ids(&rt, &slices).len(), 1, "the slice starts once its branch is back");
        assert!(pending().is_empty(), "the question is withdrawn");
    }

    /// Runs one action when a dispatch pass first asks for the registered projects.
    struct ActingRegistry(std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>);

    impl crate::projects_consumer::ProjectsConsumer for ActingRegistry {
        fn is_connected(&self) -> bool { true }
        fn resolve<'a>(&'a self, _: &'a str) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<crate::projects_consumer::ProjectsResolveResult>> + Send + 'a>> {
            Box::pin(async { None })
        }
        fn enumerate<'a>(&'a self) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<crate::projects_consumer::ProjectsEnumerateResult, crate::projects_consumer::UnavailableCause>> + Send + 'a>> {
            let act = self.0.lock().unwrap().take();
            Box::pin(async move {
                if let Some(act) = act {
                    act();
                }
                Err(crate::projects_consumer::UnavailableCause::TargetUnavailable)
            })
        }
    }

    /// `work integrate` can move a campaign to another branch while a dispatch pass is
    /// still composing a launch from the old one.
    #[tokio::test]
    async fn a_slice_starts_from_the_branch_that_integrate_set_during_its_pass() {
        let f = campaign_root_project();
        let rt = campaign_branch_runtime(&f);
        let second = Path::new(&f.second);
        campaign_root_git(second, &["branch", "-M", "main"]);
        campaign_root_git(second, &["branch", "work/old"]);
        campaign_root_git(second, &["checkout", "-qb", "work/new"]);
        campaign_root_git(second, &["commit", "-q", "--allow-empty", "-m", "new base"]);
        let new_base = git_head_for_directory(second).unwrap();
        let id = "ct_branch_moves";
        let slices = seed_spec_dispatch_campaign(&rt, id, second, 1);
        let conn = rusqlite::Connection::open(&rt.core_ctx.sqlite_path).unwrap();
        conn.execute("UPDATE campaign SET integration_ref='work/old' WHERE campaign_id=?1", [id]).unwrap();
        drop(conn);
        let (owner, caller) = (rt.clone(), f.second.clone());
        let integrate: Box<dyn FnOnce() + Send> = Box::new(move || {
            let params = json!({"id": id, "integration_ref": "work/new", "callerDirectory": caller});
            owner.campaign.work_integrate_op(owner.campaign_ports(), params).unwrap();
        });
        rt.core_ctx.projects_consumer.store(Arc::new(ActingRegistry(std::sync::Mutex::new(Some(integrate)))));

        let snapshot = rt.store.get_consult_snapshot(id).unwrap().unwrap();
        rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot).await.unwrap();
        assert_eq!(rt.store.get_campaign(id).unwrap().unwrap().integration_ref.as_deref(), Some("work/new"));
        assert!(claimed_slice_ids(&rt, &slices).is_empty(), "the pass composed its launch from the old branch");
        rt.campaign.spec_drive_dispatch_seam(rt.owned_campaign_ports(), &snapshot).await.unwrap();
        let attempts = rt.store.list_dispatch_attempts(&slices[0], 1).unwrap();
        assert_eq!(attempts.len(), 1);
        let launch: Value = serde_json::from_str(&attempts[0].launch_payload_json).unwrap();
        assert_eq!(launch["base"], new_base);
    }
