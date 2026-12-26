    /// What the fixture's failing install leaves in the worker's checkout.
    const PARTIAL: &str = "node_modules/partial/index.js";

    /// A main checkout whose packages the person installed, so it has no receipt, and a worker
    /// whose own install will fail.
    fn person_installed() -> (Fixture, TaskWorktree, PathBuf) {
        let fixture = fixture();
        std::fs::remove_file(admin(&fixture.primary).unwrap().join(RECEIPT)).unwrap();
        let worker = worker(&fixture, "bg_failed_install");
        let tool = prefrontal_test_support::write_fake_tool(
            fixture._root.path(),
            "failing-bun",
            "#!/bin/sh\nif test \"$1\" = --version; then echo 1.4.2; exit 0; fi\nmkdir -p node_modules/partial\necho partial > node_modules/partial/index.js\necho 'registry unavailable' >&2\nexit 42\n",
        )
        .unwrap();
        (fixture, worker, tool)
    }

    /// Hydrate with the failing install, and keep the outcome on the worker's record.
    fn hydrate_offline(
        (fixture, worker, tool): &mut (Fixture, TaskWorktree, PathBuf),
        existing: ExistingDependencies,
    ) -> Result<(), String> {
        worker.hydration_errors.clear();
        let mut notes = Vec::new();
        let result = hydrate_recorded(
            worker,
            &fixture.config,
            None,
            Some(tool),
            existing,
            &mut notes,
        );
        worker.hydration_errors = notes;
        if let Err(error) = &result {
            assert!(worker.hydration_errors.is_empty());
            super::super::record_node_hydration_failure(worker, error);
        }
        result.map(drop)
    }

    fn notice(worker: &TaskWorktree) -> String {
        let failure = super::super::node_hydration_failure(worker).unwrap();
        super::super::node_hydration_failure_notice(worker, failure)
    }

    fn link(target: &Path, link: &Path) {
        #[cfg(unix)]
        std::os::unix::fs::symlink(target, link).unwrap();
        #[cfg(windows)]
        std::os::windows::fs::symlink_dir(target, link).unwrap();
    }

    /// Every entry below a folder with its bytes or link target.
    fn tree(root: &Path) -> BTreeMap<PathBuf, String> {
        fn walk(root: &Path, directory: &Path, found: &mut BTreeMap<PathBuf, String>) {
            for entry in std::fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                let kind = std::fs::symlink_metadata(&path).unwrap().file_type();
                let contents = if kind.is_symlink() {
                    format!("link to {}", std::fs::read_link(&path).unwrap().display())
                } else if kind.is_dir() {
                    walk(root, &path, found);
                    "folder".into()
                } else {
                    std::fs::read_to_string(&path).unwrap()
                };
                found.insert(path.strip_prefix(root).unwrap().to_owned(), contents);
            }
        }
        let mut found = BTreeMap::new();
        walk(root, root, &mut found);
        found
    }

    #[test]
    fn a_failed_install_gets_a_copy_of_the_main_checkouts_packages() {
        for strategy in [
            super::super::HydrationStrategy::CopyOnWrite,
            super::super::HydrationStrategy::Copy,
        ] {
            let mut checkout = person_installed();
            checkout.0.config.hydrate_strategy = strategy;
            let main = checkout.0.primary.join("node_modules");
            let shared = checkout.0._root.path().join("shared-packages");
            std::fs::create_dir(&shared).unwrap();
            link(Path::new("../src"), &main.join("workspace-member"));
            link(&shared, &main.join("shared"));
            let expected = tree(&main);
            std::fs::create_dir(main.join(".cache")).unwrap();

            hydrate_offline(&mut checkout, ExistingDependencies::MayReplace).unwrap();
            let worker = &checkout.1;
            let root = Path::new(&worker.path);
            let copy = root.join("node_modules");
            assert_eq!(tree(&copy), expected, "{strategy:?}");
            assert!(std::fs::read_dir(root).unwrap().all(|entry| {
                !entry.unwrap().file_name().to_string_lossy().contains(".hydrating-")
            }));
            let notice = notice(worker);
            assert!(
                notice.starts_with("The install failed: ")
                    && notice.contains("exit 42")
                    && notice.contains("registry unavailable")
                    && notice.ends_with(". node_modules holds a copy of the main checkout's packages instead. The lockfile is the same, but the packages weren't checked against it. If one is missing or wrong, run `'bun' install --frozen-lockfile --ignore-scripts` in the worktree."),
                "{notice}"
            );
            assert!(!super::super::hydration_has_failures(worker));
            let receipt = admin(root).unwrap().join(RECEIPT);
            assert!(!receipt.exists());

            let package = ".bun/pkg@1.0.0/node_modules/pkg/index.js";
            std::fs::write(copy.join(package), "changed by the worker").unwrap();
            assert_eq!(
                std::fs::read_to_string(main.join(package)).unwrap(),
                "package"
            );

            // A later message keeps the tree, and doesn't turn it into a verified source.
            hydrate_offline(&mut checkout, ExistingDependencies::Keep).unwrap();
            assert!(checkout.1.hydration_errors.is_empty());
            assert_eq!(
                std::fs::read_to_string(copy.join(package)).unwrap(),
                "changed by the worker"
            );
            assert!(!receipt.exists());
        }
    }

    #[test]
    fn empty_setup_copies_main_packages_without_running_the_installer() {
        let mut checkout = person_installed();
        checkout.0.config.prepare = Some(Vec::new());
        checkout.2 = checkout.0.tool.clone();
        hydrate_offline(&mut checkout, ExistingDependencies::MayReplace).unwrap();
        let worker = &checkout.1;
        let root = Path::new(&worker.path);
        assert_eq!(std::fs::read_to_string(root.join("node_modules/pkg/index.js")).unwrap(), "package");
        assert!(install_trace(worker).is_none());
        assert!(!admin(root).unwrap().join(RECEIPT).exists());
        let preparation = super::super::prepare::run_for_launch(worker, &checkout.0.config).unwrap();
        assert_eq!(preparation.fact, "This project's settings run no setup commands, so prefrontal installed nothing. It copied the main checkout's installed packages instead, without checking that they match this branch.");
        assert!(install_trace(worker).is_none());
    }

    #[test]
    fn packages_that_may_be_wrong_or_lead_back_are_not_copied() {
        type Spoil = fn(&Path, &Path);
        let cases: [(&str, Spoil); 5] = [
            ("another lockfile", |main, _| {
                let lock = FIXTURE_LOCK.replace("sha512-fixture", "sha512-other");
                std::fs::write(main.join("bun.lock"), lock).unwrap();
            }),
            ("an incomplete store", |main, _| shorten_store(main)),
            ("an absolute link into the main checkout", |main, _| {
                link(&main.join("src"), &main.join("node_modules/linked"));
            }),
            ("a relative link into the main checkout", |main, worker| {
                let up = |path: &Path| path.canonicalize().unwrap().components().count();
                let depth = up(worker) - up(main.parent().unwrap()) + 1;
                let target = Path::new(&"../".repeat(depth)).join("primary/src");
                link(&target, &main.join("node_modules/linked"));
            }),
            ("a nested Git checkout", |main, _| {
                let nested = main.join("node_modules/.bun/pkg@1.0.0/node_modules/pkg/.git");
                std::fs::write(nested, "gitdir: elsewhere\n").unwrap();
            }),
        ];
        for (name, spoil) in cases {
            let mut checkout = person_installed();
            let root = PathBuf::from(&checkout.1.path);
            std::fs::create_dir(checkout.0.primary.join("src")).unwrap();
            spoil(&checkout.0.primary, &root);

            let error =
                hydrate_offline(&mut checkout, ExistingDependencies::MayReplace).unwrap_err();
            assert!(error.contains("exit 42"), "{name}: {error}");
            assert!(root.join(PARTIAL).is_file(), "{name}");
            assert_eq!(tree(&root.join("node_modules")).len(), 2, "{name}");
            let notice = notice(&checkout.1);
            assert!(
                notice.starts_with("Node dependencies were not installed: "),
                "{name}: {notice}"
            );
        }
    }

    #[test]
    fn own_commands_run_after_a_failed_install_and_never_stop_the_launch() {
        use super::super::prepare::run_for_launch;
        for copied in [true, false] {
            let mut checkout = person_installed();
            if !copied {
                std::fs::write(checkout.0.primary.join("bun.lock"), "{}").unwrap();
            }
            let hydrated = hydrate_offline(&mut checkout, ExistingDependencies::MayReplace);
            assert_eq!(hydrated.is_ok(), copied);
            let (fixture, worker, _) = &mut checkout;
            let root = PathBuf::from(&worker.path);
            let notice = notice(worker);

            // Without an own list, only a copy is prepared further, and never installed again.
            fixture.config.prepare = None;
            let detected = run_for_launch(worker, &fixture.config).unwrap().fact;
            if copied {
                let done = "Worktree prepared: no prerequisite commands (skipped)";
                assert_eq!(detected, format!("{notice}\n\n{done}"));
            } else {
                assert_eq!(detected, notice);
            }

            let mut own = vec![
                "touch first".to_owned(),
                "echo own step broke >&2; exit 7".into(),
                "touch last".into(),
            ];
            if copied {
                own.insert(0, "bun install --frozen-lockfile".into());
            }
            fixture.config.prepare = Some(own);
            let prepared = run_for_launch(worker, &fixture.config).unwrap();
            assert!(root.join("first").exists());
            assert!(!root.join("last").exists());
            let own_failure = prepared.fact.strip_prefix(&notice).unwrap();
            for expected in [
                "(echo) failed with exit code 7",
                "launch went ahead without it",
                "Not run after the failure: setup command",
                "\nown step broke\n",
            ] {
                assert!(own_failure.contains(expected), "{expected}: {own_failure}");
            }
            assert_eq!(
                own_failure.contains("setup command 1 (bun) left out"),
                copied,
                "{own_failure}"
            );
            assert!(prepared.build_failure.is_some());

            // A command that fails after a normal install still stops the launch.
            worker.hydration_errors.clear();
            fixture.config.prepare = Some(vec!["exit 7".into()]);
            let error = run_for_launch(worker, &fixture.config).unwrap_err();
            assert!(error.starts_with("worktree_prepare_failed: "), "{error}");
        }
    }
