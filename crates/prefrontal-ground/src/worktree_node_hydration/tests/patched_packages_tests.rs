    /// `bun.lock` stays the same when somebody edits a patch, so an install or a clone made
    /// with the old patch must not count as complete.
    #[test]
    fn an_edited_bun_patch_needs_a_new_install() {
        let fixture = fixture();
        let checkout = project_checkout(
            &fixture,
            "bg_bun_patch",
            &[
                ("package.json", r#"{"private":true,"packageManager":"bun@1.4.2","workspaces":[],"dependencies":{"pkg":"1.0.0"},"patchedDependencies":{"pkg@1.0.0":"pkg.patch"}}"#),
                ("bun.lock", FIXTURE_LOCK),
                ("pkg.patch", "old patch\n"),
            ],
            "1.4.2",
            "mkdir -p node_modules/.bun/pkg@1.0.0/node_modules/pkg\ncp pkg.patch node_modules/.bun/pkg@1.0.0/node_modules/pkg/index.js",
        );
        let install = || install_checkout(&fixture, &checkout, ExistingDependencies::MayReplace);
        install().unwrap();
        install().unwrap();
        assert_eq!(installs(&fixture, "bg_bun_patch"), 1);

        let root = Path::new(&checkout.0.path);
        std::fs::write(root.join("pkg.patch"), "new patch\n").unwrap();
        install().unwrap();
        assert_eq!(installs(&fixture, "bg_bun_patch"), 2);
        let installed = root.join("node_modules/.bun/pkg@1.0.0/node_modules/pkg/index.js");
        assert_eq!(std::fs::read_to_string(installed).unwrap(), "new patch\n");
    }
