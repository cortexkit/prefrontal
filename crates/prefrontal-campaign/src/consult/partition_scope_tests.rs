use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;

use prefrontal_core::consult::{
    MonolithicReasonV1, PartitionFileStatus, PartitionPlanningDecision, PartitionScope,
};
use serde_json::json;

use super::*;

/// A throwaway git repository under the system temp directory, removed on drop.
struct TempRepo {
    root: PathBuf,
}

impl TempRepo {
    fn new(label: &str) -> Self {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let root = prefrontal_core_store::scratch_root().join(format!(
            "partition-scope-{label}-{}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&root).unwrap();
        let repo = Self {
            root: root.canonicalize().unwrap(),
        };
        repo.git(&["init", "-q"]);
        repo
    }

    fn git(&self, args: &[&str]) -> String {
        let output = Command::new("git")
            .args([
                "-c",
                "user.name=Partition Test",
                "-c",
                "user.email=partition@example.invalid",
                "-c",
                "commit.gpgsign=false",
            ])
            .args(args)
            .current_dir(&self.root)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    }

    fn write(&self, path: &str, bytes: usize) {
        let absolute = self.root.join(path);
        std::fs::create_dir_all(absolute.parent().unwrap()).unwrap();
        std::fs::write(absolute, format!("// {path}\n{}\n", "x".repeat(bytes))).unwrap();
    }

    fn commit(&self, message: &str) -> String {
        self.git(&["add", "-A"]);
        self.git(&["commit", "-qm", message]);
        self.git(&["rev-parse", "HEAD"])
    }

    fn path(&self) -> &Path {
        &self.root
    }
}

impl Drop for TempRepo {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// Many unrelated files: issue templates, CI workflows and sources that sit in
/// the repository but are not what the consult asks about. Together they are
/// far over any budget used below.
fn seed_unrelated_files(repo: &TempRepo, count: usize) {
    for index in 0..count {
        let path = match index % 3 {
            0 => format!(".github/ISSUE_TEMPLATE/template{index}.md"),
            1 => format!(".github/workflows/ci{index}.yml"),
            _ => format!("packages/other/src/module{index}.ts"),
        };
        repo.write(&path, 20_000);
    }
}

/// Five files changed by the head commit in the partition-scope fixture.
const SPECIMEN_FILES: [&str; 5] = [
    "bun.lock",
    "package.json",
    "packages/opencode/src/tests/ws-pool.test.ts",
    "packages/opencode/src/tests/ws-tool-call-recovery.test.ts",
    "packages/opencode/src/ws.ts",
];

/// A large synthetic repository whose head commit changes exactly five files
/// on top of its base (one of them added).
fn specimen_repo() -> (TempRepo, String, String) {
    let repo = TempRepo::new("specimen");
    seed_unrelated_files(&repo, 60);
    repo.write("packages/opencode/src/ws.ts", 40_000);
    repo.write("packages/opencode/src/tests/ws-pool.test.ts", 100_000);
    repo.write("package.json", 800);
    repo.write("bun.lock", 6_000);
    let base = repo.commit("base");
    repo.write("packages/opencode/src/ws.ts", 42_000);
    repo.write("packages/opencode/src/tests/ws-pool.test.ts", 105_000);
    repo.write(
        "packages/opencode/src/tests/ws-tool-call-recovery.test.ts",
        12_000,
    );
    repo.write("package.json", 900);
    repo.write("bun.lock", 6_500);
    let head = repo.commit("head");
    (repo, base, head)
}

fn envelope(prompt: &str) -> String {
    json!({ "prompt": prompt }).to_string()
}

fn abbreviated_commit(sha: &str) -> &str {
    let width = sha
        .find(|ch: char| !ch.is_ascii_digit())
        .map_or(sha.len(), |index| 7.max(index + 1));
    &sha[..width]
}

fn source<'a>(
    prompt_json: &'a str,
    head: Option<&'a str>,
    includes_json: &'a str,
) -> ConsultScopeSource<'a> {
    ConsultScopeSource {
        prompt_json,
        evidence_head_sha: head,
        evidence_includes_json: includes_json,
    }
}

/// Every path a decision sized: the partitions' fences, or a monolithic list.
fn promoted_paths(decision: &PartitionPlanningDecision) -> BTreeSet<String> {
    match decision {
        PartitionPlanningDecision::Promoted { plan } => plan
            .partitions
            .iter()
            .flat_map(|partition| partition.file_fence.iter().cloned())
            .collect(),
        PartitionPlanningDecision::Monolithic { .. } => panic!("expected a promoted decision"),
    }
}

fn specimen_includes() -> String {
    json!([
        {"path": "packages/opencode/src/tests/ws-pool.test.ts", "sha256": "a", "bytes": 105_701},
        {"path": "packages/opencode/src/tests/ws-tool-call-recovery.test.ts", "sha256": "b", "bytes": 12_669},
        {"path": "packages/opencode/src/ws.ts", "sha256": "c", "bytes": 42_738}
    ])
    .to_string()
}

#[test]
fn specimen_prompt_names_its_commit_range() {
    let (repo, base, head) = specimen_repo();
    let prompt = envelope(&format!(
        "Audit the HEAD commit {} of this repository (base {}) before it is pushed. It changes packages/opencode/src/ws.ts.",
        &head[..7],
        abbreviated_commit(&base)
    ));
    let includes = specimen_includes();
    let scope = consult_review_scope(source(&prompt, Some(&head), &includes), repo.path());
    assert_eq!(
        scope,
        ConsultReviewScope::Range {
            base_sha: base.clone(),
            head_sha: head.clone()
        }
    );
}

#[test]
fn specimen_range_partitions_over_exactly_its_five_files() {
    let (repo, base, head) = specimen_repo();
    let prompt = envelope(&format!(
        "Audit the HEAD commit {} of this repository (base {}) before it is pushed.",
        &head[..7],
        abbreviated_commit(&base)
    ));
    let includes = specimen_includes();
    // The five files hold about 41k estimated tokens, over the 34k threshold of
    // a 40k budget, so the range splits, and only the range splits.
    let decision = plan_partition_decision(
        source(&prompt, Some(&head), &includes),
        repo.path(),
        40_000,
        4,
    )
    .unwrap();
    assert_eq!(
        promoted_paths(&decision),
        SPECIMEN_FILES.iter().map(|path| path.to_string()).collect()
    );
    let PartitionPlanningDecision::Promoted { plan } = &decision else {
        unreachable!()
    };
    assert_eq!(
        plan.scope,
        PartitionScope::GitRange {
            base_sha: base.clone(),
            head_sha: head.clone()
        }
    );
    let statuses = plan
        .partitions
        .iter()
        .flat_map(|partition| partition.what_changed.iter())
        .map(|change| (change.path.as_str(), change.status))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(
        statuses["packages/opencode/src/tests/ws-tool-call-recovery.test.ts"],
        PartitionFileStatus::Added
    );
    assert_eq!(
        statuses["packages/opencode/src/ws.ts"],
        PartitionFileStatus::Modified
    );
    assert_eq!(
        decision.scope_summary(),
        format!(
            "partitioned over {}..{}, 5 files, into {} partitions",
            &base[..7],
            &head[..7],
            plan.partitions.len()
        )
    );
}

#[test]
fn specimen_range_that_fits_one_package_does_not_split() {
    let (repo, base, head) = specimen_repo();
    let prompt = envelope(&format!(
        "Audit the HEAD commit {} of this repository (base {}).",
        &head[..7],
        abbreviated_commit(&base)
    ));
    let includes = specimen_includes();
    // The whole repository is about 340k estimated tokens and would split under
    // this budget; the five changed files fit.
    let decision = plan_partition_decision(
        source(&prompt, Some(&head), &includes),
        repo.path(),
        80_000,
        4,
    )
    .unwrap();
    let PartitionPlanningDecision::Monolithic { assessment } = &decision else {
        panic!("expected monolithic, got {decision:?}");
    };
    assert_eq!(assessment.reason, MonolithicReasonV1::BelowThreshold);
    assert_eq!(assessment.scope_file_count, Some(5));
    assert!(decision.scope_summary().starts_with(&format!(
        "not partitioned: {}..{}, 5 files fits",
        &base[..7],
        &head[..7]
    )));
}

#[test]
fn range_with_includes_counts_unattached_changes_as_patches() {
    let repo = TempRepo::new("patch-sized-range");
    let large = format!(
        "{}old\n{}",
        "context\n".repeat(800),
        "context\n".repeat(800)
    );
    for path in ["other.txt", "another.txt"] {
        std::fs::write(repo.path().join(path), &large).unwrap();
    }
    repo.write("included.txt", 1_000);
    repo.write("background.txt", 1_000);
    let base = repo.commit("base");
    for path in ["other.txt", "another.txt"] {
        std::fs::write(repo.path().join(path), large.replace("old\n", "new\n")).unwrap();
    }
    repo.write("included.txt", 1_050);
    let head = repo.commit("head");
    let prompt = envelope(&format!("Audit {base}..{head}"));
    let includes = json!([
        {"path": "included.txt", "sha256": "included", "bytes": 1_066},
        {"path": "background.txt", "sha256": "bg", "bytes": 1_018, "promptNamed": true},
        {"path": "binary.png", "sha256": "", "bytes": 100_000, "skipReason": "skipped"}
    ])
    .to_string();
    let plan = |includes| {
        plan_partition_decision(
            source(&prompt, Some(&head), includes),
            repo.path(),
            4_000,
            4,
        )
        .unwrap()
    };
    assert!(matches!(
        plan("[]"),
        PartitionPlanningDecision::Promoted { .. }
    ));
    let PartitionPlanningDecision::Monolithic { assessment } = plan(&includes) else {
        panic!("the two small patches and the two attachments should fit a single package");
    };
    assert_eq!(assessment.reason, MonolithicReasonV1::BelowThreshold);
    let shared_tokens = 1_018 / 4;
    let included_tokens = 1_066 / 4;
    let patch_tokens = ["another.txt", "other.txt"]
        .into_iter()
        .map(|path| {
            repo.git(&["diff", "--unified=3", &base, &head, "--", path])
                .len()
                + 1
        })
        .map(|bytes| bytes as u64 / 4)
        .sum::<u64>();
    assert_eq!(
        assessment.estimated_input_tokens,
        shared_tokens + included_tokens + patch_tokens
    );
    let no_room = plan_partition_decision(
        source(&prompt, Some(&head), &includes),
        repo.path(),
        shared_tokens,
        4,
    )
    .unwrap_err();
    assert!(no_room.contains("shared background leaves no room"));
}

#[test]
fn written_range_syntax_names_both_ends_and_real_statuses() {
    let repo = TempRepo::new("written-range");
    seed_unrelated_files(&repo, 9);
    repo.write("src/kept.rs", 100);
    repo.write("src/old_name.rs", 4_000);
    repo.write("src/gone.rs", 800);
    let base = repo.commit("base");
    repo.write("src/kept.rs", 200);
    std::fs::rename(
        repo.path().join("src/old_name.rs"),
        repo.path().join("src/new_name.rs"),
    )
    .unwrap();
    std::fs::remove_file(repo.path().join("src/gone.rs")).unwrap();
    repo.write("src/fresh.rs", 50);
    let head = repo.commit("head");
    // The evidence is pinned somewhere else entirely; the written range wins.
    let prompt = envelope(&format!("Review {}..{} please.", &base[..8], &head[..8]));
    let scope = consult_review_scope(source(&prompt, Some(&base), "[]"), repo.path());
    assert_eq!(
        scope,
        ConsultReviewScope::Range {
            base_sha: base.clone(),
            head_sha: head.clone()
        }
    );
    let (input, _) = prefrontal_core::consult::build_splitter_input_for_git_range(
        repo.path(),
        &base,
        &head,
        &[],
        false,
        100_000,
        4,
    )
    .unwrap();
    let statuses = input
        .files
        .iter()
        .map(|file| (file.path.as_str(), file.status, file.estimated_input_tokens))
        .collect::<Vec<_>>();
    assert_eq!(
        statuses,
        vec![
            ("src/fresh.rs", PartitionFileStatus::Added, 16),
            // A deleted file is sized at base: the reviewer reads what went.
            ("src/gone.rs", PartitionFileStatus::Deleted, 204),
            ("src/kept.rs", PartitionFileStatus::Modified, 54),
            ("src/new_name.rs", PartitionFileStatus::Renamed, 1_005),
        ]
    );
}

#[test]
fn base_word_without_a_commit_after_it_names_no_range() {
    let (repo, _base, head) = specimen_repo();
    let prompt = envelope("Audit the base layer since yesterday for races.");
    let scope = consult_review_scope(source(&prompt, Some(&head), "[]"), repo.path());
    assert_eq!(scope, ConsultReviewScope::Unscoped);
}

#[test]
fn a_number_in_prose_is_not_a_commit_range() {
    let repo = TempRepo::new("number");
    let mut n = 0;
    let (base, head) = loop {
        n += 1;
        repo.write(&format!("src/file{n}.rs"), 100);
        let id = repo.commit(&format!("commit {n}"));
        if id[..7].bytes().all(|byte| byte.is_ascii_digit()) {
            repo.write(&format!("src/head{n}.rs"), 100);
            let head = repo.commit("head");
            if resolve_commit(repo.path(), &id[..4]).as_deref() == Some(id.as_str()) {
                break (id, head);
            }
        }
        assert!(n < 512, "no commit id with a unique decimal prefix");
    };
    let number = &base[..4];
    let long_number = &base[..7];
    for prose in [
        format!("Audit the retry loop; it has been flaky since {number}."),
        format!("Audit the base {long_number} layout."),
        format!("Audit HEAD vs {long_number}."),
        format!("Audit {long_number} versus HEAD."),
    ] {
        let prompt = envelope(&prose);
        let scope = consult_review_scope(source(&prompt, Some(&head), "[]"), repo.path());
        assert_eq!(scope, ConsultReviewScope::Unscoped, "{prose:?}");
    }
    assert_eq!(
        prompt_commit_range(&format!("Audit {number}..HEAD."), repo.path(), None),
        Some((base.clone(), head.clone()))
    );
    repo.git(&["tag", number, &base]);
    assert_eq!(
        prompt_commit_range(&format!("Audit since {number}."), repo.path(), Some(&head)),
        Some((base, head))
    );
}

#[test]
fn prose_ranges_resolve_tags_branches_and_abbreviated_commits() {
    let repo = TempRepo::new("prose-refs");
    repo.git(&["symbolic-ref", "HEAD", "refs/heads/topic"]);
    let base = (0..32)
        .map(|n| {
            repo.write("src/file.rs", 100 + n);
            repo.commit("base candidate")
        })
        .find(|id| id[..6].bytes().any(|byte| !byte.is_ascii_digit()))
        .expect("a commit with a short non-decimal prefix");
    repo.write("src/head.rs", 100);
    let head = repo.commit("head");
    repo.git(&["tag", "-a", "v1.2", &base, "-m", "version 1.2"]);
    repo.git(&["branch", "main", &base]);
    for prose in [
        "since v1.2".into(),
        "base main".into(),
        format!("since {}", &base[..7]),
        format!("{head} vs main"),
    ] {
        assert_eq!(
            prompt_commit_range(&prose, repo.path(), Some(&head)),
            Some((base.clone(), head.clone())),
            "{prose:?}"
        );
    }
    let short = &base[..6];
    assert_eq!(
        resolve_commit(repo.path(), short).as_deref(),
        Some(base.as_str())
    );
    assert_eq!(
        prompt_commit_range(&format!("since {short}"), repo.path(), Some(&head)),
        None
    );
}

#[test]
fn named_files_audit_partitions_over_only_those_files() {
    let repo = TempRepo::new("named");
    seed_unrelated_files(&repo, 60);
    repo.write("src/alpha.rs", 30_000);
    repo.write("src/beta.rs", 30_000);
    repo.write("docs/gamma.md", 30_000);
    let head = repo.commit("tree");
    let prompt = json!({
        "prompt": "Audit src/alpha.rs, src/beta.rs and docs/gamma.md for unsafe unwraps.",
        "namedPaths": [
            {"path": "docs/gamma.md", "bytes": 30_012, "sha256": "g", "mode": "pointer"},
            {"path": "vendor/missing.rs", "bytes": 0, "mode": "not_in_repository"}
        ]
    })
    .to_string();
    let includes = json!([
        {"path": "src/alpha.rs", "sha256": "a", "bytes": 30_012},
        {"path": "src/beta.rs", "sha256": "b", "bytes": 30_012}
    ])
    .to_string();
    let decision = plan_partition_decision(
        source(&prompt, Some(&head), &includes),
        repo.path(),
        12_000,
        4,
    )
    .unwrap();
    assert_eq!(
        promoted_paths(&decision),
        ["docs/gamma.md", "src/alpha.rs", "src/beta.rs"]
            .into_iter()
            .map(str::to_string)
            .collect()
    );
    assert!(decision
        .scope_summary()
        .starts_with("partitioned over 3 listed files, into "));
}

#[test]
fn unscoped_audit_in_a_large_repository_stays_monolithic() {
    let repo = TempRepo::new("unscoped");
    seed_unrelated_files(&repo, 300);
    let head = repo.commit("tree");
    let prompt = envelope("Audit the repository for partition feasibility.");
    // About 1.5M estimated tokens of repository against a 10k budget would split
    // if the repository were sized; no scope is named, so nothing is sized.
    let decision =
        plan_partition_decision(source(&prompt, Some(&head), "[]"), repo.path(), 10_000, 4)
            .unwrap();
    let PartitionPlanningDecision::Monolithic { assessment } = &decision else {
        panic!("expected monolithic, got {decision:?}");
    };
    assert_eq!(assessment.reason, MonolithicReasonV1::NoScopeNamed);
    assert_eq!(assessment.estimated_input_tokens, 0);
    assert_eq!(
        decision.scope_summary(),
        "not partitioned: no scope named; the gatherer selects evidence"
    );
}

#[test]
fn athena_view_detail_shows_the_partition_scope() {
    let summary = "partitioned over 1111111..2222222, 5 files, into 2 partitions";
    let rendered = prefrontal_base::athena_render::render_view(&json!({
        "operation": "detail",
        "reply": { "consultId": "ct_partition_view", "partitionScope": summary },
        "nowMs": 0
    }))
    .unwrap();
    assert!(
        rendered.contains(&format!("partition: {summary}")),
        "{rendered}"
    );
}
