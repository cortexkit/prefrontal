use super::*;

fn git(repo: &Path, args: &[&str]) -> String {
    let mut command = core_git_command(repo);
    command.args(args);
    let output = run_core_git_command(command).unwrap();
    assert!(output.status.success(), "{args:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

#[test]
fn retry_checks_attachments_at_its_checkout_commit() {
    let scratch = prefrontal_test_support::ScratchDir::new("attach-retry-commit");
    let root = scratch.path().join("repo");
    std::fs::create_dir(&root).unwrap();
    git(&root, &["init", "-q"]);
    git(&root, &["config", "user.name", "Test"]);
    git(&root, &["config", "user.email", "test@example.invalid"]);
    git(&root, &["commit", "--allow-empty", "-qm", "dispatch base"]);
    let base = git(&root, &["rev-parse", "HEAD"]);

    std::fs::create_dir(root.join("notes")).unwrap();
    std::fs::write(
        root.join("notes/.gitignore"),
        "/private*\n!/private-public.md\n",
    )
    .unwrap();
    git(&root, &["add", "notes/.gitignore"]);
    git(&root, &["commit", "-qm", "retry adds a nested ignore rule"]);
    let retry = git(&root, &["rev-parse", "HEAD"]);
    git(&root, &["reset", "--hard", &base]);

    std::fs::create_dir_all(root.join("notes")).unwrap();
    for path in [
        "notes/private.md",
        "notes/private-public.md",
        "local.md",
        "configured.md",
    ] {
        std::fs::write(root.join(path), "owner input").unwrap();
    }
    std::fs::write(root.join(".git/info/exclude"), "/local.md\n").unwrap();
    let configured = scratch.path().join("excludes");
    std::fs::write(&configured, "/configured.md\n").unwrap();
    git(
        &root,
        &[
            "config",
            "core.excludesFile",
            &git_path_str(configured.to_str().unwrap()),
        ],
    );
    let path = scratch.path().join("worker");
    let mut plan = TaskWorktree::new(
        path.to_string_lossy().into_owned(),
        "attachment-retry".into(),
        base,
        root.to_string_lossy().into_owned(),
        false,
        true,
        Vec::new(),
    );
    let preflight = |tree: &TaskWorktree, list: serde_json::Value| {
        super::super::preflight(tree, &list, None, None, &Default::default(), &mut None)
            .map(|(files, _)| files.len())
            .map_err(|error| error.code)
    };
    assert_eq!(
        preflight(&plan, serde_json::json!(["notes/private.md"])),
        Err("attach_would_commit")
    );
    plan.checkout_sha = Some(retry);
    assert_eq!(
        preflight(
            &plan,
            serde_json::json!(["notes/private.md", "local.md", "configured.md"])
        ),
        Ok(3)
    );
    assert_eq!(
        preflight(&plan, serde_json::json!(["notes/private-public.md"])),
        Err("attach_would_commit")
    );
    assert!(!path.exists());
    assert!(!git(&root, &["branch", "--list"]).contains("attachment-retry"));
}
