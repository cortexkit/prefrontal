use super::{empty_commit_sha_contract_decision, ContractCheck};
use crate::finalization_contract::{MasonResult, WorktreeObservation, DECLARED_UNCOMMITTED};
use crate::worktree::TaskWorktree;
use prefrontal_test_support::{current_test_exe, ScratchDir};
use std::path::Path;
use std::process::Command;

fn git(cwd: &Path, args: &[&str]) -> String {
    let output = Command::new("git")
        .current_dir(cwd)
        .args(args)
        .output()
        .unwrap();
    assert!(output.status.success(), "git {args:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn check_ignore_children(trace: &Path) -> usize {
    std::fs::read_to_string(trace)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|event| {
            event["event"] == "start"
                && event["argv"]
                    .as_array()
                    .is_some_and(|args| args.iter().any(|arg| arg == "check-ignore"))
        })
        .count()
}

#[tokio::test]
async fn empty_commit_contract_batches_ignore_checks_in_linked_checkout() {
    const CASE_ENV: &str = "PREFRONTAL_COMPLETION_IGNORE_TRACE_TEST";
    let Some(root) = std::env::var_os(CASE_ENV).map(std::path::PathBuf::from) else {
        // Give the child a private HOME without changing the environment for parallel tests.
        // Supervised Git commands drop GIT_TRACE2_EVENT, so configure tracing in .gitconfig.
        let scratch = ScratchDir::new("completion-ignore-trace");
        let root = scratch.path().canonicalize().unwrap();
        let test = concat!(
            module_path!(),
            "::empty_commit_contract_batches_ignore_checks_in_linked_checkout"
        )
        .split_once("::")
        .unwrap()
        .1;
        let output = Command::new(current_test_exe().unwrap())
            .args(["--exact", test, "--nocapture"])
            .env(CASE_ENV, &root)
            .env("HOME", &root)
            .env("XDG_CONFIG_HOME", &root)
            .env_remove("GIT_CONFIG_GLOBAL")
            .env_remove("GIT_TRACE2_EVENT")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed; 0 failed"),
            "{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    };

    let primary = root.join("primary");
    let checkout = root.join("checkout");
    std::fs::create_dir(&primary).unwrap();
    git(&primary, &["init", "-q"]);
    std::fs::write(primary.join("source.rs"), "// base\n").unwrap();
    git(&primary, &["add", "source.rs"]);
    git(
        &primary,
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-qm",
            "base",
        ],
    );
    git(
        &primary,
        &[
            "worktree",
            "add",
            "-qb",
            "worker",
            checkout.to_str().unwrap(),
        ],
    );
    let mut worktree = TaskWorktree::new(
        checkout.to_str().unwrap().into(),
        "worker".into(),
        git(&primary, &["rev-parse", "HEAD"]).trim().into(),
        primary.to_str().unwrap().into(),
        false,
        false,
        vec![],
    );

    let reports = ".cortexkit/internal-docs";
    std::fs::write(
        primary.join(".git/info/exclude"),
        format!("/{reports}/\n/source.rs\n"),
    )
    .unwrap();
    std::fs::create_dir_all(checkout.join(reports)).unwrap();
    let mut ignored = Vec::new();
    for name in ["one.md", "two\nlines.md", "three.md", "four.md"] {
        let path = format!("{reports}/{name}");
        std::fs::write(checkout.join(&path), "report\n").unwrap();
        ignored.push(path);
    }
    // The source is tracked, so it remains visible despite the exclude rule.
    std::fs::write(checkout.join("source.rs"), "// uncommitted\n").unwrap();
    let observation = WorktreeObservation {
        dirty_status: Some(git(&checkout, &["status", "--porcelain"])),
        head_sha: None,
        tracked_tree_paths: None,
        directory_missing: false,
    };
    let trace = root.join("git-trace.jsonl");
    git(
        &root,
        &[
            "config",
            "--global",
            "trace2.eventTarget",
            trace.to_str().unwrap(),
        ],
    );

    let mut parsed = MasonResult {
        status: "completed".into(),
        changed_files: ignored.clone(),
        commit_sha: None,
        mutation_evidence: None,
        confidence: None,
        least_confident: None,
        repair: None,
    };
    parsed.changed_files.insert(2, "source.rs".into());
    assert!(matches!(
        empty_commit_sha_contract_decision(Some(&parsed), Some(&worktree), &observation).await,
        Some(ContractCheck::Failed {
            kind: DECLARED_UNCOMMITTED,
            ..
        })
    ));
    let mixed_children = check_ignore_children(&trace);
    assert_eq!(mixed_children, 1, "mixed report Git children");

    parsed.changed_files = ignored;
    assert!(matches!(
        empty_commit_sha_contract_decision(Some(&parsed), Some(&worktree), &observation).await,
        Some(ContractCheck::Satisfied)
    ));
    let all_ignored_children = check_ignore_children(&trace);
    assert_eq!(
        all_ignored_children - mixed_children,
        1,
        "ignored-only report Git children"
    );

    let paths = std::mem::take(&mut parsed.changed_files);
    assert!(matches!(
        empty_commit_sha_contract_decision(Some(&parsed), Some(&worktree), &observation).await,
        Some(ContractCheck::Satisfied)
    ));
    assert_eq!(
        check_ignore_children(&trace),
        all_ignored_children,
        "empty report Git children"
    );

    parsed
        .changed_files
        .push(format!("{reports}/one.md\0{reports}/two\nlines.md"));
    assert!(matches!(
        empty_commit_sha_contract_decision(Some(&parsed), Some(&worktree), &observation).await,
        Some(ContractCheck::Unknown)
    ));

    parsed.changed_files = paths;
    worktree.path = root.to_str().unwrap().into();
    assert!(matches!(
        empty_commit_sha_contract_decision(Some(&parsed), Some(&worktree), &observation).await,
        Some(ContractCheck::Unknown)
    ));
}
