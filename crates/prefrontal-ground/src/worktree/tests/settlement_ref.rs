use super::*;

#[test]
fn settlement_reads_the_exact_delivery_diff_once() {
    if !isolated_git_identity_process(
        "worktree::tests::settlement_ref::settlement_reads_the_exact_delivery_diff_once",
    ) {
        return;
    }
    let repo = unique_tmp("wt-settlement-delivery-diff");
    init_repo(&repo);
    let base = fixture_commit(&repo, ".gitignore", ".cortexkit/\n");
    fixture_commit(&repo, "inherited.txt", "not part of this delivery\n");
    fixture_commit(&repo, "kept.txt", "deliver this\n");
    let tip = fixture_commit(&repo, "omitted.txt", "left out\n");
    let trace = repo.join("git-trace.json");
    fixture_git(
        &repo,
        &[
            "config",
            "--global",
            "trace2.eventTarget",
            prefrontal_process::git_path(&trace).to_str().unwrap(),
        ],
    );
    let assert_one_diff = |base: &str, tip: &str| {
        let expected = [
            "--name-only",
            "--no-renames",
            "--no-ext-diff",
            "--no-textconv",
            "-z",
            base,
            tip,
            "--",
        ];
        let commands = traced_git_commands(&trace);
        assert_eq!(
            commands
                .iter()
                .filter(|args| {
                    let args: Vec<_> = args.iter().map(String::as_str).collect();
                    args.contains(&"diff") && args.ends_with(&expected)
                })
                .count(),
            1,
            "one exact {base}..{tip} path diff: {commands:?}",
        );
    };
    let repo_path = repo.to_string_lossy();
    for (recorded, diff_base) in [(Some(base.as_str()), base.as_str()), (None, tip.as_str())] {
        std::fs::write(&trace, "").unwrap();
        verify_only_from_base(&repo_path, &tip, &tip, &tip, recorded).unwrap();
        assert_one_diff(diff_base, &tip);
    }

    fixture_git(&repo, &["checkout", "-qb", "partial", &base]);
    let partial = fixture_commit(&repo, "kept.txt", "deliver this\n");
    for recorded in [Some(base.as_str()), None] {
        std::fs::write(&trace, "").unwrap();
        verify_and_apply_git_effect_with_delivery_paths(
            VerifyAndApplyGitEffectInput {
                repo_path: &repo_path,
                merged_ref: &partial,
                expected_integration_head: &partial,
                git_effect_policy: GitEffectPolicy::Partial,
                left_out: &["omitted.txt".into()],
                merged_with_changes: &[],
                superseded_branch: None,
                idempotency_key: "settle-partial-diff",
                integration_ref: None,
                delivery_tip: Some(&tip),
                delivery_base: recorded,
            },
            Some(&["kept.txt".into(), "omitted.txt".into()]),
        )
        .unwrap();
        assert_one_diff(&base, &tip);
    }

    fixture_git(&repo, &["checkout", "-qb", "ignored", &tip]);
    std::fs::create_dir(repo.join(".cortexkit")).unwrap();
    std::fs::write(repo.join(".cortexkit/worker.txt"), "ignored\n").unwrap();
    fixture_git(&repo, &["add", "-f", ".cortexkit/worker.txt"]);
    fixture_git(&repo, &["commit", "-qm", "ignored delivery"]);
    let ignored = fixture_git(&repo, &["rev-parse", "HEAD"]);
    std::fs::write(&trace, "").unwrap();
    let refusal =
        verify_only_from_base(&repo_path, &ignored, &ignored, &ignored, Some(&base)).unwrap_err();
    assert_eq!(refusal.code, "ignored_cortexkit_path");
    assert!(
        refusal.message.contains("\".cortexkit/worker.txt\""),
        "{}",
        refusal.message
    );
    assert_one_diff(&base, &ignored);
    let _ = std::fs::remove_dir_all(&repo);
}

#[test]
fn settle_partial_ignores_overlisted_paths_but_unlisted_path_has_full_comparison() {
    let repo = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let repo = repo.path();
    let base = init_repo(repo);
    let contained: Vec<_> = (0..10).map(|i| format!("contained-{i:02}.txt")).collect();
    for path in contained
        .iter()
        .map(String::as_str)
        .chain(["changed.txt", "unlisted.txt"])
    {
        std::fs::write(repo.join(path), "delivered\n").unwrap();
    }
    fixture_git(repo, &["add", "-A"]);
    fixture_git(repo, &["commit", "-qm", "delivery"]);
    let tip = fixture_git(repo, &["rev-parse", "HEAD"]);
    std::fs::write(repo.join("changed.txt"), "integration edit\n").unwrap();
    std::fs::write(repo.join("unlisted.txt"), "integration edit\n").unwrap();
    fixture_git(repo, &["commit", "-qam", "integration edits"]);
    let target = fixture_git(repo, &["rev-parse", "HEAD"]);
    let mut listed = contained.clone();
    listed.push("changed.txt".into());
    let refusal = verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &repo.to_string_lossy(),
        merged_ref: &target,
        expected_integration_head: &target,
        git_effect_policy: GitEffectPolicy::Partial,
        left_out: &[],
        merged_with_changes: &listed,
        superseded_branch: None,
        idempotency_key: "settle-overlisted",
        integration_ref: None,
        delivery_tip: Some(&tip),
        delivery_base: Some(&base),
    })
    .unwrap_err();
    assert_eq!(refusal.code, "partial_left_out_mismatch");
    assert!(!refusal.message.contains("drop them"), "{refusal}");
    assert!(
        refusal.message.contains("Unlisted files: unlisted.txt"),
        "{refusal}"
    );
    let report_path = refusal
        .message
        .lines()
        .find_map(|line| line.strip_prefix("Full per-path comparison: "))
        .unwrap()
        .strip_suffix('.')
        .unwrap();
    let report: serde_json::Value =
        serde_json::from_slice(&std::fs::read(report_path).unwrap()).unwrap();
    let matching = report["matching_paths"].as_array().unwrap();
    for path in &contained {
        assert!(
            matching.iter().any(|entry| entry["path"] == *path),
            "{report}"
        );
    }
    assert!(
        report["differing_paths"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["path"] == "unlisted.txt"),
        "{report}"
    );
    std::fs::remove_file(report_path).unwrap();
}

#[test]
fn settle_path_refusal_omits_tip_warning_when_ref_contains_it() {
    let repo = unique_tmp("wt-settle-contained-tip-warning");
    let base = init_repo(&repo);
    let tip = fixture_commit(&repo, "delivered.txt", "delivered\n");
    let target = fixture_commit(&repo, "head-only.txt", "head edit\n");
    let refusal = verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
        repo_path: &repo.to_string_lossy(),
        merged_ref: &target,
        expected_integration_head: &target,
        git_effect_policy: GitEffectPolicy::Partial,
        left_out: &["delivered.txt".into()],
        merged_with_changes: &[],
        superseded_branch: None,
        idempotency_key: "settle-contained-tip-warning",
        integration_ref: None,
        delivery_tip: Some(&tip),
        delivery_base: Some(&base),
    })
    .unwrap_err();
    assert_eq!(refusal.code, "partial_left_out_mismatch");
    assert!(refusal
        .message
        .contains("already contains: delivered.txt; drop them."));
    assert!(refusal.message.contains(&target));
    let ref_description = refusal.message.lines().nth(1).unwrap();
    assert!(!ref_description.contains(&tip), "{refusal}");
    std::fs::remove_dir_all(repo).unwrap();
}

fn with_indirect_delivery_landing(
    edit_before_landing: bool,
    check: impl FnOnce(VerifyAndApplyGitEffectInput<'_>),
) {
    const PATHS: [&str; 3] = ["first.txt", "second.txt", "third.txt"];
    let repo = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let repo = repo.path();
    let base = init_repo(repo);
    fixture_git(repo, &["checkout", "-qb", "delivery"]);
    for path in PATHS {
        std::fs::write(repo.join(path), "delivered\n").unwrap();
    }
    fixture_git(repo, &["add", "--", "first.txt", "second.txt", "third.txt"]);
    fixture_git(repo, &["commit", "-qm", "delivery"]);
    let tip = fixture_git(repo, &["rev-parse", "HEAD"]);

    fixture_git(repo, &["checkout", "-qb", "review"]);
    let review = if edit_before_landing {
        fixture_commit(repo, "first.txt", "edited in review\n")
    } else {
        fixture_commit(repo, "review.txt", "review notes\n")
    };
    fixture_git(repo, &["checkout", "-q", "main"]);
    fixture_commit(repo, "main.txt", "main moved on\n");
    fixture_git(repo, &["merge", "--no-ff", "--no-edit", &review]);

    for path in PATHS {
        std::fs::write(repo.join(path), "edited after landing\n").unwrap();
    }
    fixture_git(repo, &["commit", "-qam", "edit delivered files"]);
    let merged = fixture_git(repo, &["rev-parse", "HEAD"]);
    fixture_git(repo, &["merge-base", "--is-ancestor", &tip, &merged]);
    check(VerifyAndApplyGitEffectInput {
        repo_path: &repo.to_string_lossy(),
        merged_ref: &merged,
        expected_integration_head: &merged,
        git_effect_policy: GitEffectPolicy::VerifyOnly,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: None,
        idempotency_key: "settle-indirect-landing",
        integration_ref: None,
        delivery_tip: Some(&tip),
        delivery_base: Some(&base),
    });
}

#[test]
fn settle_indirect_landing_records_later_edits() {
    with_indirect_delivery_landing(false, |input| {
        let verified = prepare_settlement_git_effect(input, None, Some(false)).unwrap();
        assert_eq!(
            verified.derived_merged_with_changes,
            DerivedMergedChanges::Ancestral(vec![
                "first.txt".into(),
                "second.txt".into(),
                "third.txt".into(),
            ])
        );
    });
}

#[test]
fn settle_ignores_unchanged_merged_with_changes_on_a_squash() {
    let repo = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let repo = repo.path();
    let base = init_repo(repo);
    fixture_git(repo, &["checkout", "-qb", "delivery"]);
    let tip = fixture_commit(repo, "delivered.txt", "delivered\n");
    fixture_git(repo, &["checkout", "-q", "main"]);
    fixture_git(repo, &["merge", "--squash", &tip]);
    fixture_git(repo, &["commit", "-qm", "squash delivery"]);
    let merged = fixture_git(repo, &["rev-parse", "HEAD"]);
    let repo_path = repo.to_string_lossy();
    assert!(!is_ancestor(&repo_path, &tip, &merged).unwrap());
    let input = verify_landed_delivery(&repo_path, &base, &tip, &merged);
    let unchanged = ["delivered.txt".into()];
    let unknown = ["not-delivered.txt".into()];
    let listed = |paths| VerifyAndApplyGitEffectInput {
        git_effect_policy: GitEffectPolicy::Partial,
        merged_with_changes: paths,
        ..input
    };
    let verified = prepare_settlement_git_effect(listed(&unchanged), None, Some(false)).unwrap();
    assert_eq!(
        verified.derived_merged_with_changes,
        DerivedMergedChanges::Explicit {
            paths: vec![],
            automatic: vec![],
        }
    );
    let error = prepare_settlement_git_effect(listed(&unknown), None, Some(false)).unwrap_err();
    assert_eq!(error.code, "partial_path_not_in_delivery");
}

#[test]
fn settle_ancestral_conflict_resolution_records_the_path_but_ours_and_drop_refuse() {
    let repo = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let repo = repo.path();
    init_repo(repo);
    let base = fixture_commit(repo, "shared.txt", "base\n");
    fixture_git(repo, &["checkout", "-qb", "delivery"]);
    let tip = fixture_commit(repo, "shared.txt", "delivery\n");
    let repo_path = repo.to_string_lossy();
    let settle = |merged: &str| {
        prepare_settlement_git_effect(
            verify_landed_delivery(&repo_path, &base, &tip, merged),
            None,
            Some(false),
        )
    };

    fixture_git(repo, &["checkout", "-qb", "ours-base", &base]);
    fixture_git(repo, &["merge", "--no-ff", "-s", "ours", "--no-edit", &tip]);
    assert_eq!(
        settle(&fixture_git(repo, &["rev-parse", "HEAD"]))
            .unwrap_err()
            .code,
        "not_integrated"
    );

    fixture_git(repo, &["checkout", "-qb", "ours-edited", &base]);
    let ours = fixture_commit(repo, "shared.txt", "integration\n");
    fixture_git(repo, &["merge", "--no-ff", "-s", "ours", "--no-edit", &tip]);
    assert_eq!(
        settle(&fixture_git(repo, &["rev-parse", "HEAD"]))
            .unwrap_err()
            .code,
        "not_integrated"
    );

    fixture_git(repo, &["checkout", "-qb", "resolved", &ours]);
    let merge = git_raw(
        &repo_path,
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t.t",
            "merge",
            "--no-ff",
            "--no-edit",
            &tip,
        ],
    )
    .unwrap();
    assert_eq!(merge.status.code(), Some(1), "{merge:?}");
    assert!(!fixture_git(repo, &["ls-files", "-u", "shared.txt"]).is_empty());
    let resolved = fixture_commit(repo, "shared.txt", "integration and delivery\n");
    assert_eq!(
        settle(&resolved).unwrap().derived_merged_with_changes,
        DerivedMergedChanges::Ancestral(vec!["shared.txt".into()])
    );

    fixture_git(repo, &["rm", "shared.txt"]);
    fixture_git(repo, &["commit", "-qm", "drop an integrated file"]);
    let dropped = fixture_git(repo, &["rev-parse", "HEAD"]);
    let refusal = settle(&dropped).unwrap_err();
    assert_eq!(refusal.code, "not_integrated");
    assert_eq!(
        refusal.detail.unwrap()["retry"]["left_out"],
        serde_json::json!(["shared.txt"])
    );
    let incorrect = prepare_settlement_git_effect(
        VerifyAndApplyGitEffectInput {
            git_effect_policy: GitEffectPolicy::Partial,
            merged_with_changes: &["shared.txt".into()],
            ..verify_landed_delivery(&repo_path, &base, &tip, &dropped)
        },
        None,
        Some(true),
    )
    .unwrap_err();
    assert_eq!(incorrect.code, "partial_path_untouched", "{incorrect}");
}

#[test]
fn settle_later_merge_uses_the_earlier_first_parent_landing() {
    let repo = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let repo = repo.path();
    let repo_path = repo.to_string_lossy();
    let base = init_repo(repo);
    fixture_git(repo, &["checkout", "-qb", "delivery"]);
    fixture_commit(repo, "first.txt", "delivered first\n");
    let tip = fixture_commit(repo, "second.txt", "delivered second\n");
    let review = fixture_commit(repo, "review.txt", "review notes\n");
    fixture_git(repo, &["checkout", "-q", "main"]);
    let before_landing = fixture_commit(repo, "main.txt", "main moved on\n");

    let settle = |merged_ref, expected_integration_head| {
        prepare_settlement_git_effect(
            VerifyAndApplyGitEffectInput {
                repo_path: &repo_path,
                merged_ref,
                expected_integration_head,
                git_effect_policy: GitEffectPolicy::VerifyOnly,
                left_out: &[],
                merged_with_changes: &[],
                superseded_branch: None,
                idempotency_key: "settle-through-later-merge",
                integration_ref: None,
                delivery_tip: Some(&tip),
                delivery_base: Some(&base),
            },
            None,
            Some(false),
        )
    };
    let refusal = settle(&before_landing, &before_landing).unwrap_err();
    assert_eq!(refusal.code, "not_integrated", "{refusal}");

    fixture_git(repo, &["merge", "--no-ff", "--no-edit", &review]);
    let landing = fixture_git(repo, &["rev-parse", "HEAD"]);
    fixture_git(repo, &["checkout", "-qb", "followup"]);
    let followup = fixture_commit(repo, "second.txt", "edited on the follow-up branch\n");
    fixture_git(repo, &["checkout", "-q", "main"]);
    fixture_commit(repo, "first.txt", "edited on main after landing\n");
    fixture_git(repo, &["merge", "--no-ff", "--no-edit", &followup]);
    let later_merge = fixture_git(repo, &["rev-parse", "HEAD"]);

    let at_landing = settle(&landing, &later_merge).unwrap();
    assert_eq!(at_landing.resolved_merged_ref, landing);
    assert_eq!(
        at_landing.derived_merged_with_changes,
        DerivedMergedChanges::None
    );
    assert_eq!(at_landing.integration_note, None);

    let at_later_merge = settle(&later_merge, &later_merge).unwrap();
    assert_eq!(at_later_merge.resolved_merged_ref, later_merge);
    // Both paths first differ from the delivery after the landing merge. Picking
    // an earlier commit (before delivery) or a later one (after the main edit)
    // would count at least one of these paths as already changed at landing.
    assert_eq!(
        at_later_merge.derived_merged_with_changes,
        DerivedMergedChanges::Ancestral(vec!["first.txt".into(), "second.txt".into()])
    );
    assert_eq!(at_later_merge.integration_note, at_landing.integration_note);
}

#[test]
fn settle_later_move_and_edits_suggest_an_accepted_partial_retry() {
    let repo = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let repo = repo.path();
    init_repo(repo);
    let base_text = |headline, footer| format!("{headline}\n1\n2\n3\n4\n5\n6\n7\n{footer}\n");
    fixture_commit(repo, "contained.txt", &base_text("base", "footer"));
    let base = fixture_commit(repo, "reverted.txt", "base version\n");
    fixture_git(repo, &["checkout", "-qb", "delivery"]);
    std::fs::create_dir(repo.join("before")).unwrap();
    let similar = "unique line kept in the moved version\n".repeat(10);
    fixture_commit(repo, "before/detected.txt", &similar);
    fixture_commit(repo, "before/rewritten.txt", "entirely original\n");
    fixture_commit(repo, "contained.txt", &base_text("delivered", "footer"));
    fixture_commit(repo, "reverted.txt", "delivered version\n");
    let tip = fixture_commit(repo, "later.txt", "delivered work\n");
    fixture_git(repo, &["checkout", "-q", "main"]);
    fixture_git(repo, &["merge", "--no-ff", "--no-edit", &tip]);

    fixture_git(repo, &["mv", "before", "after"]);
    std::fs::write(repo.join("after/detected.txt"), similar + "edited\n").unwrap();
    std::fs::write(repo.join("after/rewritten.txt"), "totally different\n").unwrap();
    std::fs::write(
        repo.join("contained.txt"),
        base_text("delivered", "later footer"),
    )
    .unwrap();
    std::fs::write(repo.join("reverted.txt"), "base version\n").unwrap();
    std::fs::write(repo.join("later.txt"), "later rewrite\n").unwrap();
    fixture_git(repo, &["commit", "-qam", "move and edit landed files"]);
    let merged = fixture_git(repo, &["rev-parse", "HEAD"]);
    let repo_path = repo.to_string_lossy();
    let input = verify_landed_delivery(&repo_path, &base, &tip, &merged);
    let refusal =
        prepare_settlement_git_effect(VerifyAndApplyGitEffectInput { ..input }, None, Some(false))
            .unwrap_err();
    assert_eq!(refusal.code, "not_integrated", "{refusal}");
    let retry = partial_retry_from_message(&refusal);
    let detail = refusal.detail.as_ref().unwrap();
    assert_eq!(
        detail["missing_at_merged_ref"],
        serde_json::json!(["before/rewritten.txt"])
    );
    assert_eq!(detail["changed_at_landing"], serde_json::json!([]));
    assert_eq!(
        detail["changed_later"],
        serde_json::json!(["before/detected.txt", "contained.txt", "later.txt"])
    );
    assert_eq!(
        detail["reverted_to_base"],
        serde_json::json!(["reverted.txt"])
    );
    assert_eq!(detail["retry"], retry);
    for group in [
        "Missing at the original path: 1 file\n- before/rewritten.txt",
        "Edited after the merge: 3 files\n- after/detected.txt (renamed from before/detected.txt)\n- contained.txt\n- later.txt",
        "Reverted to the starting version: 1 file\n- reverted.txt",
    ] {
        assert!(refusal.message.contains(group), "{refusal}");
    }
    assert_eq!(
        retry["left_out"],
        serde_json::json!(["before/rewritten.txt", "reverted.txt"])
    );
    assert_eq!(
        retry["merged_with_changes"],
        serde_json::json!(["after/detected.txt", "later.txt"])
    );
    let left_out: Vec<String> = serde_json::from_value(retry["left_out"].clone()).unwrap();
    let merged_with_changes: Vec<String> =
        serde_json::from_value(retry["merged_with_changes"].clone()).unwrap();
    prepare_settlement_git_effect(
        VerifyAndApplyGitEffectInput {
            git_effect_policy: GitEffectPolicy::Partial,
            left_out: &left_out,
            merged_with_changes: &merged_with_changes,
            ..input
        },
        None,
        None,
    )
    .unwrap();
}

fn verify_landed_delivery<'a>(
    repo_path: &'a str,
    base: &'a str,
    tip: &'a str,
    merged: &'a str,
) -> VerifyAndApplyGitEffectInput<'a> {
    VerifyAndApplyGitEffectInput {
        repo_path,
        merged_ref: merged,
        expected_integration_head: merged,
        git_effect_policy: GitEffectPolicy::VerifyOnly,
        left_out: &[],
        merged_with_changes: &[],
        superseded_branch: None,
        idempotency_key: "settle-landed-delivery",
        integration_ref: None,
        delivery_tip: Some(tip),
        delivery_base: Some(base),
    }
}

fn partial_retry_from_message(refusal: &Refusal) -> serde_json::Value {
    let retry = refusal
        .message
        .lines()
        .find_map(|line| {
            let json = &line[line.find('{')?..];
            serde_json::from_str(json).ok()
        })
        .unwrap_or_else(|| panic!("expected a copyable partial retry: {refusal}"));
    assert_tool_retry_fields(&retry);
    retry
}

fn assert_tool_retry_fields(retry: &serde_json::Value) {
    let fields = retry
        .as_object()
        .expect("partial retry should be an object");
    assert!(
        !fields.is_empty()
            && fields
                .keys()
                .all(|field| matches!(field.as_str(), "left_out" | "merged_with_changes")),
        "expected only work(settle) path fields, got {retry}"
    );
}

#[test]
fn settle_ancestor_refusal_keeps_the_complete_retry_in_the_comparison_report() {
    let repo = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let repo = repo.path();
    let base = init_repo(repo);
    let paths: Vec<_> = (0..11).map(|i| format!("delivered-{i:02}.txt")).collect();
    for path in &paths {
        std::fs::write(repo.join(path), "delivered\n").unwrap();
    }
    fixture_git(repo, &["add", "-A"]);
    fixture_git(repo, &["commit", "-qm", "delivery"]);
    let tip = fixture_git(repo, &["rev-parse", "HEAD"]);
    for path in &paths {
        std::fs::remove_file(repo.join(path)).unwrap();
    }
    fixture_git(repo, &["commit", "-qam", "remove delivered files"]);
    let merged = fixture_git(repo, &["rev-parse", "HEAD"]);
    let refusal = prepare_settlement_git_effect(
        verify_landed_delivery(&repo.to_string_lossy(), &base, &tip, &merged),
        None,
        Some(false),
    )
    .unwrap_err();
    assert_eq!(refusal.code, "not_integrated", "{refusal}");
    assert!(refusal.message.contains("detail.retry (11)"), "{refusal}");
    assert!(!refusal.message.contains(&paths[10]), "{refusal}");
    let report_path = refusal
        .message
        .lines()
        .find_map(|line| {
            line.strip_prefix("Full per-path comparison: ")?
                .strip_suffix('.')
        })
        .unwrap();
    let report: serde_json::Value =
        serde_json::from_slice(&std::fs::read(report_path).unwrap()).unwrap();
    assert_eq!(
        report["detail"]["missing_at_merged_ref"],
        serde_json::json!(paths)
    );
    assert_eq!(
        report["detail"]["retry"]["left_out"],
        serde_json::json!(paths)
    );
    assert_tool_retry_fields(&report["detail"]["retry"]);
    std::fs::remove_file(report_path).unwrap();
}

#[test]
fn settle_indirect_landing_records_edits_at_landing_or_later() {
    with_indirect_delivery_landing(true, |input| {
        let verified = prepare_settlement_git_effect(
            VerifyAndApplyGitEffectInput { ..input },
            None,
            Some(false),
        )
        .unwrap();
        assert_eq!(
            verified.derived_merged_with_changes,
            DerivedMergedChanges::Ancestral(vec![
                "first.txt".into(),
                "second.txt".into(),
                "third.txt".into()
            ])
        );
        let refusal =
            prepare_settlement_git_effect(VerifyAndApplyGitEffectInput { ..input }, None, None)
                .unwrap_err();
        assert_eq!(refusal.code, "not_integrated", "{refusal}");
        let detail = refusal.detail.as_ref().unwrap();
        assert_eq!(
            detail["changed_at_landing"],
            serde_json::json!(["first.txt"])
        );
        assert_eq!(
            detail["changed_later"],
            serde_json::json!(["second.txt", "third.txt"])
        );
        assert!(
            refusal.message.contains(
                "0 paths matching, 3 paths differing, 0 paths missing.\nFull per-path comparison: "
            ),
            "{refusal}"
        );
        assert!(
            !refusal.message.contains("Comparison still differs on:"),
            "{refusal}"
        );
        for path in ["first.txt", "second.txt", "third.txt"] {
            assert_eq!(
                refusal.message.matches(&format!("\n- {path}")).count(),
                1,
                "{refusal}"
            );
        }
        assert_eq!(
            partial_retry_from_message(&refusal)["merged_with_changes"],
            serde_json::json!(["first.txt", "second.txt", "third.txt"]),
        );

        let refusal = prepare_settlement_git_effect(
            VerifyAndApplyGitEffectInput {
                git_effect_policy: GitEffectPolicy::Partial,
                merged_with_changes: &["second.txt".into(), "third.txt".into()],
                ..input
            },
            None,
            None,
        )
        .unwrap_err();
        assert_eq!(refusal.code, "partial_left_out_mismatch", "{refusal}");
        assert!(refusal.message.contains("Unlisted files: first.txt (they differ at merged_ref; add each to merged_with_changes or left_out)."), "{refusal}");

        prepare_settlement_git_effect(
            VerifyAndApplyGitEffectInput {
                git_effect_policy: GitEffectPolicy::Partial,
                merged_with_changes: &["first.txt".into(), "second.txt".into(), "third.txt".into()],
                ..input
            },
            None,
            None,
        )
        .unwrap();
    });
}

#[test]
fn settle_conflict_resolution_records_the_path_changed_at_landing() {
    let repo = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let repo = repo.path();
    init_repo(repo);
    let path = "conflict.txt";
    let base = fixture_commit(repo, path, "base line\n");
    fixture_git(repo, &["checkout", "-qb", "delivery"]);
    let tip = fixture_commit(repo, path, "worker line\n");
    fixture_git(repo, &["checkout", "-q", "main"]);
    fixture_commit(repo, path, "main line\n");
    let repo_path = repo.to_string_lossy();
    let merge = git_raw(
        &repo_path,
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t.t",
            "merge",
            "--no-commit",
            &tip,
        ],
    )
    .unwrap();
    assert_eq!(merge.status.code(), Some(1), "{merge:?}");
    assert!(!fixture_git(repo, &["ls-files", "-u", path]).is_empty());
    let merged = fixture_commit(repo, path, "resolved line\n");
    let verified = prepare_settlement_git_effect(
        verify_landed_delivery(&repo_path, &base, &tip, &merged),
        None,
        Some(false),
    )
    .unwrap();
    assert_eq!(
        verified.derived_merged_with_changes,
        DerivedMergedChanges::Ancestral(vec![path.into()])
    );
}

/// The branch already had the delivery's change to one file, with more beside it, so
/// the merge kept the branch's version there. Another file was resolved by hand and
/// dropped. The offered retry has to name both, or settle refuses its own advice.
#[test]
fn settle_accepts_the_retry_it_offers_when_the_branch_already_had_a_file() {
    let repo = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let repo = repo.path();
    init_repo(repo);
    let lines = |first: &str, last: &str| format!("{first}\n2\n3\n4\n5\n6\n7\n8\n{last}\n");
    fixture_commit(repo, "shared.txt", &lines("one", "nine"));
    let base = fixture_commit(repo, "page.md", "base line\n");
    fixture_git(repo, &["checkout", "-qb", "delivery"]);
    fixture_commit(repo, "shared.txt", &lines("delivered", "nine"));
    let tip = fixture_commit(repo, "page.md", "worker line\n");
    fixture_git(repo, &["checkout", "-q", "main"]);
    fixture_commit(repo, "shared.txt", &lines("delivered", "sibling"));
    fixture_commit(repo, "page.md", "main line\n");
    let repo_path = repo.to_string_lossy();
    let merge = git_raw(
        &repo_path,
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t.t",
            "merge",
            "--no-commit",
            &tip,
        ],
    )
    .unwrap();
    assert_eq!(merge.status.code(), Some(1), "{merge:?}");
    let merged = fixture_commit(repo, "page.md", "main line\n");

    let refusal = prepare_settlement_git_effect(
        verify_landed_delivery(&repo_path, &base, &tip, &merged),
        None,
        Some(true),
    )
    .unwrap_err();
    assert_eq!(refusal.code, "not_integrated", "{refusal}");
    let retry = partial_retry_from_message(&refusal);
    assert_eq!(
        retry["merged_with_changes"],
        serde_json::json!(["page.md", "shared.txt"]),
        "{refusal}"
    );

    let offered: Vec<String> =
        serde_json::from_value(retry["merged_with_changes"].clone()).unwrap();
    prepare_settlement_git_effect(
        VerifyAndApplyGitEffectInput {
            git_effect_policy: GitEffectPolicy::Partial,
            merged_with_changes: &offered,
            ..verify_landed_delivery(&repo_path, &base, &tip, &merged)
        },
        None,
        Some(true),
    )
    .unwrap();
}

#[test]
fn settle_by_name_reads_linked_worktree_tip_despite_ambient_git_directory() {
    const BRANCH: &str = "batch-landing";

    fn settle(repo: &Path, merged_ref: &str, tip: &str) -> Result<Verified, Refusal> {
        let repo_path = repo.to_string_lossy();
        let base = current_repo_head(&repo_path)?;
        prepare_settlement_git_effect(
            VerifyAndApplyGitEffectInput {
                repo_path: &repo_path,
                merged_ref,
                expected_integration_head: &base,
                git_effect_policy: GitEffectPolicy::VerifyOnly,
                left_out: &[],
                merged_with_changes: &[],
                superseded_branch: None,
                idempotency_key: "settle-linked-worktree-tip",
                integration_ref: None,
                delivery_tip: Some(tip),
                delivery_base: Some(&base),
            },
            None,
            Some(false),
        )
    }

    // Set Git overrides in a child so parallel tests keep their own repository selection.
    if let Some(repo) = std::env::var_os("PREFRONTAL_SETTLE_LINKED_REPO") {
        let repo = Path::new(&repo);
        let tip = std::env::var("PREFRONTAL_SETTLE_LINKED_TIP").unwrap();
        let old = std::env::var("PREFRONTAL_SETTLE_LINKED_OLD").unwrap();
        assert_eq!(fixture_git(repo, &["rev-parse", BRANCH]), old);
        assert_eq!(
            settle(repo, &tip[..8], &tip).unwrap().resolved_merged_ref,
            tip
        );
        assert_eq!(settle(repo, BRANCH, &tip).unwrap().resolved_merged_ref, tip);
        return;
    }

    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let repo = root.path().join("repo");
    let landing = root.path().join("landing");
    let stale = root.path().join("stale");
    std::fs::create_dir(&repo).unwrap();
    init_repo(&repo);
    fixture_git(
        &repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            BRANCH,
            prefrontal_process::git_path(&landing).to_str().unwrap(),
        ],
    );
    let old = fixture_commit(&landing, "first.txt", "first delivered file\n");
    fixture_git(&repo, &["pack-refs", "--all"]);
    let tip = fixture_commit(&landing, "second.txt", "second delivered file\n");
    assert_eq!(fixture_git(&repo, &["rev-parse", BRANCH]), tip);
    assert_eq!(
        settle(&repo, BRANCH, &tip).unwrap().resolved_merged_ref,
        tip
    );

    fixture_git(&repo, &["branch", "old-landing", &old]);
    let refusal = settle(&repo, "old-landing", &tip).unwrap_err();
    assert_eq!(refusal.code, "partial_left_out_mismatch");
    assert!(refusal.message.contains("second.txt"), "{refusal}");
    assert!(
        refusal.message.contains(&format!(
            "merged_ref `old-landing` resolved to `refs/heads/old-landing` at {old}"
        )),
        "{refusal}"
    );

    // The alternate checkout can read the delivery objects by SHA, but its branch is stale.
    fixture_git(
        &repo,
        &[
            "clone",
            "-q",
            "--shared",
            "--single-branch",
            ".",
            prefrontal_process::git_path(&stale).to_str().unwrap(),
        ],
    );
    fixture_git(&stale, &["branch", BRANCH, &old]);
    fixture_git(&stale, &["branch", "received-delivery", &tip]);
    let git_dir = stale.join(".git");
    let test = concat!(
        module_path!(),
        "::settle_by_name_reads_linked_worktree_tip_despite_ambient_git_directory"
    );
    let exe = prefrontal_test_support::current_test_exe().unwrap();
    let output = prefrontal_process::Command::new(exe)
        .args(["--exact", test.split_once("::").unwrap().1, "--nocapture"])
        .env("PREFRONTAL_SETTLE_LINKED_REPO", &repo)
        .env("PREFRONTAL_SETTLE_LINKED_TIP", &tip)
        .env("PREFRONTAL_SETTLE_LINKED_OLD", &old)
        .env("GIT_DIR", &git_dir)
        .env("GIT_COMMON_DIR", &git_dir)
        .env("GIT_WORK_TREE", &stale)
        .env("GIT_INDEX_FILE", git_dir.join("index"))
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn settle_by_name_reads_the_fast_forwarded_local_branch() {
    let repo = unique_tmp("wt-settle-moving-branch");
    let base = init_repo(&repo);
    let repo_path = repo.to_string_lossy();
    let branch = "reviewed-delivery";
    let full_ref = "refs/heads/reviewed-delivery";
    fixture_git(&repo, &["branch", branch, &base]);
    fixture_git(&repo, &["tag", branch, &base]);
    fixture_git(
        &repo,
        &["update-ref", "refs/remotes/origin/reviewed-delivery", &base],
    );
    fixture_git(&repo, &["checkout", "-qb", "mason"]);
    std::fs::write(repo.join("README.md"), "delivered\n").unwrap();
    fixture_git(&repo, &["add", "README.md"]);
    fixture_git(&repo, &["commit", "-qm", "delivery"]);
    let tip = git(&repo_path, &["rev-parse", "HEAD"]).unwrap();

    let campaign_check = || {
        check_campaign_settlement(CampaignSettlementInput {
            repo_path: &repo_path,
            slice: "slice",
            delivery_tip: &tip,
            delivery_base: &base,
            merged_ref: branch,
            branch,
            partial_paths: None,
            check_requested_ancestry: false,
        })
        .unwrap()
    };
    let settle = |expected: &str| {
        verify_and_apply_git_effect(VerifyAndApplyGitEffectInput {
            repo_path: &repo_path,
            merged_ref: branch,
            expected_integration_head: expected,
            git_effect_policy: GitEffectPolicy::VerifyOnly,
            left_out: &[],
            merged_with_changes: &[],
            superseded_branch: None,
            idempotency_key: "settle-moving-branch",
            integration_ref: Some(full_ref),
            delivery_tip: Some(&tip),
            delivery_base: Some(&base),
        })
    };

    let CampaignLanding::NotFound(campaign_refusal) = campaign_check().landing else {
        panic!("campaign checked a branch tip that did not contain the delivery");
    };
    let refusal = settle(&base).unwrap_err();
    assert_eq!(refusal.code, "not_integrated");
    fixture_git(&repo, &["update-ref", full_ref, &tip, &base]);
    assert_eq!(fixture_git(&repo, &["rev-parse", branch]), base);
    assert_eq!(settle(&tip).unwrap().resolved_merged_ref, tip);
    let check = campaign_check();
    assert_eq!(check.branch_tip, tip);
    assert_eq!(check.merged_commit, tip);
    assert!(matches!(check.landing, CampaignLanding::AtMergedRef));

    let ref_read = format!(
        "merged_ref `{branch}` resolved to `{full_ref}` at {base} in repository {repo_path}"
    );
    assert!(refusal.message.contains(&ref_read), "{}", refusal.message);
    assert!(campaign_refusal.contains(&ref_read), "{campaign_refusal}");
    assert!(
        campaign_refusal.contains(&format!("the closest commit is {base}")),
        "{campaign_refusal}"
    );
    let _ = std::fs::remove_dir_all(repo);
}

#[test]
fn campaign_settlement_retry_follows_the_refusal_command_in_the_live_repository() {
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let repo = root.path().join(".cortexkit/prefrontal/repo");
    let old_repo = root.path().join(".cortexkit/alfonso/repo");
    std::fs::create_dir_all(&repo).unwrap();
    std::fs::create_dir_all(old_repo.parent().unwrap()).unwrap();
    let base = init_repo(&repo);
    let branch = "train/landing";
    let local_ref = "refs/heads/train/landing";
    let tracking_ref = "refs/remotes/origin/train/landing";
    fixture_git(&repo, &["branch", branch, &base]);
    let delivery = fixture_commit(&repo, "slice.txt", "delivery\n");
    fixture_git(&repo, &["update-ref", tracking_ref, &delivery]);
    fixture_git(&repo, &["pack-refs", "--all", "--prune"]);

    // Both paths are usable but have independent refs. A command in the old
    // clone can report success without updating the repository settle reads.
    fixture_git(
        root.path(),
        &[
            "clone",
            "-q",
            &prefrontal_process::git_path_str(&repo.to_string_lossy()),
            &prefrontal_process::git_path_str(&old_repo.to_string_lossy()),
        ],
    );
    fixture_git(&old_repo, &["branch", branch, &base]);
    fixture_git(&old_repo, &["update-ref", tracking_ref, &delivery]);

    let repo_path = old_repo.to_string_lossy();
    let settle = || {
        check_campaign_settlement(CampaignSettlementInput {
            repo_path: &repo_path,
            slice: "slice",
            delivery_tip: &delivery,
            delivery_base: &base,
            merged_ref: branch,
            branch,
            partial_paths: None,
            check_requested_ancestry: false,
        })
    };
    let refusal = settle()
        .err()
        .expect("local branch still needs the delivery");
    assert_eq!(refusal.code, "merged_ref_local_remote_differ");
    let (_, ambiguity) = refusal
        .message
        .split_once("ambiguous in repository ")
        .unwrap();
    let (reported_repo, refs) = ambiguity.split_once(": local ").unwrap();
    assert!(
        prefrontal_process::paths_equal(Path::new(reported_repo), &repo),
        "{refusal}"
    );
    assert!(
        refs.starts_with(&format!(
            "{branch} {} (does not contain the delivery); origin/{branch} {} (contains the delivery).",
            &base[..12],
            &delivery[..12],
        )),
        "{refusal}",
    );

    let repair_path = refusal
        .message
        .split('`')
        .find_map(|part| {
            part.strip_prefix("git -C '")?
                .strip_suffix("' branch -f 'train/landing' 'origin/train/landing'")
        })
        .unwrap_or_else(|| panic!("missing branch repair command: {refusal}"))
        .replace("'\\''", "'");
    assert!(
        prefrontal_process::paths_equal(Path::new(&repair_path), &repo),
        "{refusal}"
    );
    fixture_git(
        root.path(),
        &[
            "-C",
            &repair_path,
            "branch",
            "-f",
            branch,
            "origin/train/landing",
        ],
    );
    assert_eq!(
        fixture_git(root.path(), &["-C", &repair_path, "rev-parse", local_ref]),
        delivery,
    );
    let checked = settle().unwrap();
    assert_eq!(checked.merged_commit, delivery);
    assert!(matches!(checked.landing, CampaignLanding::AtMergedRef));
    assert_eq!(fixture_git(&old_repo, &["rev-parse", local_ref]), base);
}

/// Git reports a rename/delete conflict for a file that both sides removed when the
/// other side also added a similar one.
#[test]
fn settle_counts_a_file_that_both_sides_deleted_as_merged() {
    if !isolated_git_identity_process(
        "worktree::tests::settlement_ref::settle_counts_a_file_that_both_sides_deleted_as_merged",
    ) {
        return;
    }
    let repo = unique_tmp("wt-settlement-both-deleted");
    init_repo(&repo);
    let samples = |last: &str| {
        let mut text: String = (0..40)
            .map(|line| format!("sample line {line}\n"))
            .collect();
        text.push_str(last);
        text
    };
    fixture_commit(&repo, "old_samples.rs", &samples("old\n"));
    let base = fixture_commit(&repo, "notes.txt", "before\n");

    fixture_git(&repo, &["checkout", "-qb", "delivery"]);
    fixture_git(&repo, &["rm", "-q", "old_samples.rs"]);
    let tip = fixture_commit(&repo, "notes.txt", "after\n");

    fixture_git(&repo, &["checkout", "-qb", "merged", &base]);
    fixture_git(&repo, &["mv", "old_samples.rs", "new_samples.rs"]);
    fixture_commit(&repo, "new_samples.rs", &samples("new\n"));
    let merged = fixture_commit(&repo, "notes.txt", "after\n");

    let repo_path = repo.to_string_lossy();
    let compared = compare_delivery_tree(&repo_path, &tip, &merged, Some(&base)).unwrap();
    assert_eq!(compared.remaining, Vec::<String>::new());
    assert!(compared.conflicts.is_empty());
    verify_only_from_base(&repo_path, &merged, &merged, &tip, Some(&base)).unwrap();

    // One side that still has the file owes the deletion.
    let kept = fixture_commit(&repo, "old_samples.rs", &samples("old\n"));
    let compared = compare_delivery_tree(&repo_path, &tip, &kept, Some(&base)).unwrap();
    assert_eq!(compared.remaining, ["old_samples.rs"]);
}

#[test]
fn settlement_refuses_file_relocated_by_directory_conflict() {
    let repo = unique_tmp("wt-settle-file-directory-conflict");
    let base = init_repo(&repo);
    fixture_git(&repo, &["checkout", "-qb", "delivery"]);
    fixture_commit(&repo, "config", "delivered file\n");
    let tip = fixture_git(&repo, &["rev-parse", "HEAD"]);

    fixture_git(&repo, &["checkout", "-q", "main"]);
    std::fs::create_dir(repo.join("config")).unwrap();
    fixture_commit(&repo, "config/other.toml", "unrelated main file\n");
    let target = fixture_git(&repo, &["rev-parse", "HEAD"]);
    let result = verify_and_apply_git_effect_with_delivery_paths(
        VerifyAndApplyGitEffectInput {
            repo_path: &repo.to_string_lossy(),
            merged_ref: &target,
            expected_integration_head: &target,
            git_effect_policy: GitEffectPolicy::VerifyOnly,
            left_out: &[],
            merged_with_changes: &[],
            superseded_branch: None,
            idempotency_key: "settle-file-directory-conflict",
            integration_ref: None,
            delivery_tip: Some(&tip),
            delivery_base: Some(&base),
        },
        Some(&["config".to_owned()]),
    );
    let refusal = result.expect_err("accepted a delivery missing from main");
    assert_eq!(refusal.code, "not_integrated");
    assert!(
        refusal
            .message
            .contains("Comparison still differs on: 1 file\n- config\n"),
        "{refusal:?}"
    );
    assert!(!refusal.message.contains("config~"), "{refusal:?}");
    std::fs::remove_file(comparison_report_path(&refusal.message)).unwrap();
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn settlement_refuses_substantive_manifest_conflict_despite_patch_evidence() {
    let repo = unique_tmp("wt-settle-substantive-manifest-conflict");
    init_repo(&repo);
    let manifest = |version: &str, dependency: &str| {
        format!(
        "[package]\nname = \"fixture\"\nversion = \"{version}\"\n\n[dependencies]\nlibc = \"{dependency}\"\n"
    )
    };
    let base = fixture_commit(&repo, "Cargo.toml", &manifest("0.1.0", "0.2.0"));
    fixture_git(&repo, &["checkout", "-qb", "delivery"]);
    let tip = fixture_commit(&repo, "Cargo.toml", &manifest("0.1.1", "0.2.1"));
    fixture_git(&repo, &["checkout", "-q", "main"]);
    fixture_commit(&repo, "other.txt", "independent main edit\n");
    fixture_git(&repo, &["cherry-pick", &tip]);
    let target = fixture_commit(&repo, "Cargo.toml", &manifest("0.1.2", "0.2.2"));
    let repo_path = repo.to_string_lossy();
    assert!(
        patch_integration_evidence(&repo_path, &tip, &target, Some(&base))
            .unwrap()
            .is_some()
    );

    let refusal = verify_only_from_base(&repo_path, &target, &target, &tip, Some(&base))
        .expect_err("historical patch evidence hid a substantive manifest conflict");
    assert_eq!(refusal.code, "not_integrated");
    assert!(
        refusal
            .message
            .contains("Comparison still differs on: 1 file\n- Cargo.toml\n"),
        "{refusal:?}"
    );
    std::fs::remove_file(comparison_report_path(&refusal.message)).unwrap();
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn settle_cutoff_lists_only_paths_needed_for_partial_settlement() {
    let repo = unique_tmp("wt-settle-cutoff-delivery-paths");
    init_repo(&repo);
    let delivered = ["work-a.txt", "work-b.txt"].map(str::to_owned);
    let work_file =
        |first: &str, last: &str| format!("{first}\n{}{last}\n", "unchanged\n".repeat(12));
    for path in &delivered {
        fixture_commit(&repo, path, &work_file("base first", "base last"));
    }
    let base = fixture_git(&repo, &["rev-parse", "HEAD"]);

    // The worker branch inherits files added to main after the recorded dispatch base.
    let inherited: Vec<_> = (0..24)
        .map(|index| format!("main-{index:02}.txt"))
        .collect();
    for path in &inherited {
        std::fs::write(repo.join(path), "inherited\n").unwrap();
    }
    fixture_git(&repo, &["add", "-A"]);
    fixture_git(&repo, &["commit", "-qm", "main after dispatch"]);
    fixture_git(&repo, &["checkout", "-qb", "delivery"]);
    for path in &delivered {
        std::fs::write(repo.join(path), work_file("worker version", "base last")).unwrap();
    }
    fixture_git(&repo, &["add", "-A"]);
    fixture_git(&repo, &["commit", "-qm", "delivery"]);
    let tip = fixture_git(&repo, &["rev-parse", "HEAD"]);

    fixture_git(&repo, &["checkout", "-q", "main"]);
    for path in &inherited {
        std::fs::write(repo.join(path), "new main version\n").unwrap();
    }
    fixture_git(&repo, &["add", "-A"]);
    fixture_git(&repo, &["commit", "-qm", "main changes its own files"]);
    // Independent edits leave the delivery uncontained without a conflict, so
    // verification still reaches its bounded patch search.
    fixture_commit(&repo, "work-b.txt", &work_file("base first", "main edit b"));
    for index in 0..70 {
        fixture_commit(
            &repo,
            "work-a.txt",
            &work_file("base first", &format!("main edit a {index}")),
        );
    }
    let target = fixture_git(&repo, &["rev-parse", "HEAD"]);

    let settle = |policy, merged_with_changes: &[String]| {
        verify_and_apply_git_effect_with_delivery_paths(
            VerifyAndApplyGitEffectInput {
                repo_path: &repo.to_string_lossy(),
                merged_ref: &target,
                expected_integration_head: &target,
                git_effect_policy: policy,
                left_out: &[],
                merged_with_changes,
                superseded_branch: None,
                idempotency_key: "settle-cutoff-delivery-paths",
                integration_ref: None,
                delivery_tip: Some(&tip),
                delivery_base: Some(&base),
            },
            Some(&delivered),
        )
    };
    let refusal = settle(GitEffectPolicy::VerifyOnly, &[]).unwrap_err();
    assert_eq!(refusal.code, "line_equivalence_search_cut_off");
    assert!(
        refusal
            .message
            .contains("after 64 git diffs; files that still differ: 2 files"),
        "{refusal}"
    );
    let listed: Vec<_> = refusal
        .message
        .lines()
        .filter_map(|line| line.strip_prefix("- "))
        .collect();
    assert_eq!(listed, ["work-a.txt", "work-b.txt"], "{refusal}");

    let refusal = settle(GitEffectPolicy::Partial, &delivered[..1]).unwrap_err();
    assert_eq!(refusal.code, "partial_left_out_mismatch");
    assert!(
        refusal.message.contains("Unlisted files: work-b.txt"),
        "{refusal}"
    );
    // work-a.txt is listed correctly, so only the complete retry lists name it.
    let (corrections, lists) = refusal.message.split_once("\nComplete lists for").unwrap();
    assert!(!corrections.contains("work-a.txt"), "{refusal}");
    assert!(
        lists
            .lines()
            .next()
            .unwrap()
            .ends_with(r#"{"merged_with_changes":["work-a.txt","work-b.txt"]}"#),
        "{lists}"
    );
    let verified = settle(GitEffectPolicy::Partial, &delivered).unwrap();
    assert_eq!(verified.resolved_merged_ref, target);
    std::fs::remove_dir_all(repo).unwrap();
}
