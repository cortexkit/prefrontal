use std::path::Path;

use prefrontal_campaign::consult::comparison::prepare;
use prefrontal_core::evidence::types::EvidencePayload;
use prefrontal_process::Command;
use prefrontal_test_support::ScratchDir;

fn git(root: &Path, args: &[&str]) -> Vec<u8> {
    let output = Command::git()
        .current_dir(root)
        .args([
            "-c",
            "user.name=Comparison Test",
            "-c",
            "user.email=comparison@example.invalid",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

fn commit(root: &Path, message: &str) -> String {
    git(root, &["add", "--all"]);
    git(root, &["commit", "--quiet", "-m", message]);
    String::from_utf8(git(root, &["rev-parse", "HEAD"]))
        .unwrap()
        .trim()
        .to_owned()
}

#[test]
fn comparison_small_patch_matches_git_bytes_and_honors_paths() {
    let scratch = ScratchDir::new("comparison-small-patch");
    let root = scratch.path();
    git(root, &["init", "--quiet"]);
    let included = "[source].txt";
    std::fs::write(root.join(included), "before\n").unwrap();
    let base = commit(root, "before");
    std::fs::write(root.join(included), b"caf\xc3\xa9\ninvalid byte: \xff\n").unwrap();
    std::fs::write(root.join("source.txt"), "not included\n").unwrap();
    let head = commit(root, "after");
    let prompt = format!("Audit {head} versus {base}");
    let diff = prepare(root, &prompt, &head, &[included.to_owned()], 2048)
        .unwrap()
        .unwrap();
    let EvidencePayload::GitFact(fact) = diff.payload else {
        panic!("expected Git patch evidence");
    };
    let patch = git(
        root,
        &[
            "--literal-pathspecs",
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            "--no-color",
            "--no-renames",
            "--unified=3",
            &base,
            &head,
            "--",
            included,
        ],
    );
    assert!(patch.starts_with(b"diff --git a/[source].txt b/[source].txt\n"));
    assert_eq!(
        fact.text,
        format!(
            "Comparison diff {base}..{head}\n{}",
            String::from_utf8_lossy(&patch)
        )
    );
}

#[test]
fn comparison_large_patch_keeps_clipped_excerpt_and_complete_inventory() {
    let scratch = ScratchDir::new("comparison-large-patch");
    let root = scratch.path();
    git(root, &["init", "--quiet"]);
    std::fs::write(root.join("large.txt"), "before\n").unwrap();
    let base = commit(root, "before");
    let long_line = "💡".repeat(400_000);
    std::fs::write(
        root.join("large.txt"),
        format!("{long_line}\n{long_line}\n"),
    )
    .unwrap();
    let omitted = format!("z{}.txt", "x".repeat(225));
    std::fs::write(root.join(&omitted), "no excerpt room\n").unwrap();
    let head = commit(root, "large changes");
    let prompt = format!("Audit {head} versus {base}");
    let max_tokens = 850;
    let diff = prepare(root, &prompt, &head, &[], max_tokens)
        .unwrap()
        .unwrap();
    let EvidencePayload::GitFact(fact) = diff.payload else {
        panic!("expected Git patch evidence");
    };
    assert!(fact.text.len() <= max_tokens * 3 - 1_024);
    let (excerpt, inventory) = fact
        .text
        .split_once("\nCOMPARISON DIFF TRUNCATED:")
        .unwrap();
    assert!(excerpt.contains(&format!("\n+{} [line clipped]\n", "💡".repeat(122))));
    assert!(!excerpt.contains(&omitted));
    assert!(inventory.ends_with(&format!("2\t1\tlarge.txt\n1\t0\t{omitted}\n")));

    let error = prepare(root, &prompt, &head, &[], 600).unwrap_err();
    assert_eq!(error, format!("comparison_diff_budget_unmeetable: {base}..{head} changed-file inventory leaves no room for patch evidence within 600 tokens"));
}
