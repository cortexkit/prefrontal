use super::*;

fn legacy_contains(repo: &str, delivery: &str, tips: &[(String, String)], base: &str) -> bool {
    worktree::is_ancestor_of_any(repo, delivery, tips).unwrap()
        || worktree::is_patch_equivalent_to_any(repo, delivery, Some(base), tips).unwrap()
}

fn add_and_remove_gitlink(path: &Path) -> String {
    git(path, &["switch", "-q", "main"]);
    let head = git(path, &["rev-parse", "HEAD"]);
    git(
        path,
        &[
            "update-index",
            "--add",
            "--cacheinfo",
            &format!("160000,{head},retired-module"),
        ],
    );
    git(path, &["commit", "-qm", "add old gitlink"]);
    let tree = git(path, &["rev-parse", "HEAD^{tree}"]);
    git(path, &["update-index", "--force-remove", "retired-module"]);
    git(path, &["commit", "-qm", "remove old gitlink"]);
    tree
}

#[test]
fn forty_unshipped_deliveries_do_not_repeat_proofs_per_moved_ref() {
    const ROWS: usize = 40;
    const TRACKING_BRANCHES: usize = 24;
    let fixture = Fixture::new("unshipped-many-moved-refs");
    let repo = fixture.repo.to_str().unwrap();
    git(&fixture.repo, &["remote", "add", "origin", "."]);
    add_and_remove_gitlink(&fixture.repo);
    let base = git(&fixture.repo, &["rev-parse", "main"]);
    let tree = git(&fixture.repo, &["rev-parse", "main^{tree}"]);
    let conn = Connection::open(&fixture.db).unwrap();
    let deliveries: Vec<_> = (0..ROWS)
        .map(|index| {
            let id = format!("wi_unshipped_{index:02}");
            fixture.seed(&id, None, OLD, true);
            git(
                &fixture.repo,
                &["switch", "-qc", &format!("d{index}"), &base],
            );
            let delivery = fixture.commit_file(&format!("d{index}.txt"), "not shipped\n");
            conn.execute(
                "UPDATE work_items SET merged_ref=?2 WHERE id=?1",
                params![id, delivery],
            )
            .unwrap();
            fixture.dispatch_base(&id, &base);
            delivery
        })
        .collect();
    git(&fixture.repo, &["switch", "-q", "main"]);
    let move_ref = |name: &str, previous: &str, message: &str| {
        let next = git(
            &fixture.repo,
            &["commit-tree", &tree, "-p", previous, "-m", message],
        );
        git(&fixture.repo, &["update-ref", name, &next]);
        next
    };
    let mut tips: Vec<_> = (0..TRACKING_BRANCHES)
        .map(|index| {
            let name = format!("refs/remotes/origin/b{index}");
            let tip = move_ref(&name, &base, &format!("branch {index}"));
            (name, tip)
        })
        .collect();

    let count = || worktree::git_spawn_count_at_for_test(repo);
    let state = State::default();
    let measure = || {
        let before = count();
        fixture.refresh(&state, NOW);
        assert_eq!(state.containment.lock().unwrap().len(), ROWS);
        assert_eq!(state.findings().len(), 1);
        count() - before
    };
    let cold = measure();
    let unchanged = measure();
    move_ref("refs/heads/main", &base, "main moved");
    let main_moved = measure();
    for (name, tip) in &mut tips {
        *tip = move_ref(name, tip, &format!("{name} fetched"));
    }
    let all_moved = measure();
    assert_eq!(
        fixture.patch_checks(),
        0,
        "no shipping patch touches a delivery path"
    );

    // Replay the former discovery and exact row-by-ref checks against the same moved tips.
    let before = count();
    worktree::campaign_branch(repo, None).unwrap();
    worktree::configured_remotes(repo).unwrap();
    worktree::branch_tips(repo).unwrap();
    for delivery in &deliveries {
        assert!(!legacy_contains(repo, delivery, &tips, &base));
    }
    let legacy_moved = count() - before;
    eprintln!(
        "Git children: cold={cold}, unchanged={unchanged}, main moved={main_moved}, \
               all tracking branches moved={all_moved} (was {legacy_moved})"
    );
    assert_eq!(legacy_moved, (4 + ROWS * (2 + TRACKING_BRANCHES)) as u64);
    // Both landing proofs share a base read; they add one history walk each,
    // plus the squash diff/patch-id batch, per repository rather than per row.
    assert!(cold <= (8 + 2 * ROWS + TRACKING_BRANCHES) as u64, "{cold}");
    assert_eq!(unchanged, 2);
    assert!(main_moved <= 7, "{main_moved}");
    assert!(all_moved <= (2 + TRACKING_BRANCHES) as u64, "{all_moved}");
}

#[test]
fn a_failed_shipping_seed_retries_without_hiding_uncertain_or_cherry_picked_work() {
    let fixture = Fixture::new("unshipped-seed-retry");
    let path = &fixture.repo;
    let repo = path.to_str().unwrap();
    git(path, &["remote", "add", "origin", "."]);
    let old_tree = add_and_remove_gitlink(path);
    let base = git(path, &["rev-parse", "main"]);
    let record = |id: &str, file: &str| {
        git(path, &["switch", "-qc", id, &base]);
        let delivery = fixture.commit_file(file, "delivery\n");
        fixture.seed(id, None, OLD, true);
        Connection::open(&fixture.db)
            .unwrap()
            .execute(
                "UPDATE work_items SET merged_ref=?2 WHERE id=?1",
                params![id, delivery],
            )
            .unwrap();
        fixture.dispatch_base(id, &base);
        delivery
    };
    record("wi_ordinary", "ordinary.txt");
    git(path, &["switch", "-q", "main"]);
    let tracking = ["refs/remotes/origin/one", "refs/remotes/origin/two"];
    for name in tracking {
        git(path, &["update-ref", name, &base]);
    }
    let move_refs = |message: &str| {
        for name in ["refs/heads/main", tracking[0], tracking[1]] {
            let parent = git(path, &["rev-parse", name]);
            let tree = git(path, &["rev-parse", &format!("{parent}^{{tree}}")]);
            let tip = git(
                path,
                &[
                    "commit-tree",
                    &tree,
                    "-p",
                    &parent,
                    "-m",
                    &format!("{name} {message}"),
                ],
            );
            git(path, &["update-ref", name, &tip]);
        }
    };
    move_refs("before seed failure");

    let state = State::default();
    let refresh = |expected: &[&str]| {
        fixture.refresh(&state, NOW);
        let findings = state.findings();
        assert_eq!(findings.len(), 1, "{findings:?}");
        let samples: BTreeSet<_> = findings[0]["samples"]
            .as_array()
            .unwrap()
            .iter()
            .map(|sample| sample["work_item_id"].as_str().unwrap())
            .collect();
        assert_eq!(samples, expected.iter().copied().collect());
    };
    let count = |subcommand| worktree::git_command_count_for_test(repo, subcommand);

    // Only the all-history log needs the old tree. Ancestry and the exact
    // comparison of the post-base patches can still run successfully.
    let (fanout, name) = old_tree.split_at(2);
    let object = path.join(".git/objects").join(fanout).join(name);
    let saved = object.with_extension("saved");
    std::fs::rename(&object, &saved).unwrap();
    refresh(&["wi_ordinary"]);
    assert_eq!(
        count("log"),
        5,
        "delivery headers, the failed seed, dispatch times, squash history, and subject history"
    );
    assert_eq!(
        count("rev-list"),
        2,
        "the default probe reads one range and the two tracking checks share one"
    );
    assert_eq!(fixture.patch_checks(), 3);

    std::fs::rename(saved, object).unwrap();
    move_refs("during seed backoff");
    refresh(&["wi_ordinary"]);
    assert_eq!(
        count("log"),
        7,
        "both landing histories refresh, but no seed retry during backoff"
    );
    assert_eq!(fixture.patch_checks(), 6);

    state
        .proofs
        .lock()
        .unwrap()
        .get_mut(repo)
        .unwrap()
        .expire_seed_backoff_for_test();
    record("wi_uncertain", "retired-module");
    let picked = record("wi_picked", "picked.txt");
    git(path, &["switch", "-q", "main"]);
    git(path, &["cherry-pick", &picked]);
    assert_ne!(git(path, &["rev-parse", "HEAD"]), picked);
    move_refs("after seed backoff");
    let before_indexing = count("log");
    refresh(&["wi_ordinary", "wi_uncertain"]);
    assert!(
        count("log") > before_indexing + 3,
        "retry the seed as well as reading both new deliveries and first-parent history"
    );

    let before = fixture.patch_checks();
    let before_ranges = count("rev-list");
    move_refs("after indexing");
    refresh(&["wi_ordinary", "wi_uncertain"]);
    assert_eq!(
        fixture.patch_checks() - before,
        3,
        "only the uncertain path needs exact checks"
    );
    assert_eq!(count("rev-list") - before_ranges, 2);
}

#[test]
fn a_page_snapshots_only_its_repositories_but_keeps_off_page_findings() {
    let fixture = Fixture::new("unshipped-page-repositories");
    fixture.seed_sweep(PASS_LIMIT + 1);
    let older_repo = fixture.repo.with_file_name("older-repo");
    let older_repo = older_repo.to_str().unwrap();
    Connection::open(&fixture.db)
        .unwrap()
        .execute(
            "UPDATE work_settlement_saga SET execution_worktree_json=
                json_set(execution_worktree_json, '$.repoRoot', ?1) WHERE item_id='wi_sweep_000'",
            [older_repo],
        )
        .unwrap();
    let state = State::default();
    let refresh = |expected: &str| {
        let mut read = Vec::new();
        state
            .refresh_with(
                &fixture.store,
                NOW,
                |repo| {
                    read.push(repo.to_owned());
                    Ok(ShippingTips::from(("main".into(), "tip".into(), None)))
                },
                |_, _, _, _| Ok(false),
            )
            .unwrap();
        assert_eq!(read, [expected]);
    };
    refresh(fixture.repo.to_str().unwrap());
    assert_eq!(state.findings().len(), 1);
    refresh(older_repo);
    assert_eq!(state.findings().len(), 2);
    refresh(fixture.repo.to_str().unwrap());
    assert_eq!(state.findings().len(), 2);
}

#[test]
fn bulk_proofs_match_legacy_on_advanced_and_force_pushed_tips() {
    let fixture = Fixture::new("unshipped-proof-equivalence");
    let path = &fixture.repo;
    let repo = path.to_str().unwrap();
    git(path, &["switch", "-q", "main"]);
    let base = fixture.commit_file("conflict.txt", "base\n");
    git(path, &["switch", "-qc", "delivery"]);
    let conflict = fixture.commit_file("conflict.txt", "the delivery's edit\n");
    std::fs::write(path.join("binary"), b"\x00\x01\xff\xfe").unwrap();
    git(path, &["add", "binary"]);
    git(path, &["commit", "-qm", "binary patch"]);
    let binary = git(path, &["rev-parse", "HEAD"]);
    git(path, &["commit", "--allow-empty", "-qm", "empty patch"]);
    let empty = git(path, &["rev-parse", "HEAD"]);
    let whitespace_path = fixture.commit_file("space here.txt", "same contents\n");

    let deliveries = [
        (&conflict, &base, false),
        (&binary, &conflict, true),
        (&empty, &binary, true),
        (&conflict, &conflict, false), // No non-merge commits in this range.
        (&whitespace_path, &empty, true),
    ];
    let shipping = "refs/remotes/origin/train";
    let mut index = ShippingProofs::default();
    let mut compare = |tip: &str, has_shipped: bool| {
        git(path, &["update-ref", shipping, tip]);
        let tips = [(shipping.to_owned(), git(path, &["rev-parse", shipping]))];
        for (delivery, base, expected_when_advanced) in deliveries {
            let actual = index.contains(repo, delivery, &tips, Some(base)).unwrap();
            let expected = legacy_contains(repo, delivery, &tips, base);
            assert_eq!(
                expected,
                has_shipped && expected_when_advanced,
                "legacy: {delivery} at {tip}"
            );
            assert_eq!(actual, expected, "indexed: {delivery} at {tip}");
        }
    };
    compare(&base, false);

    git(path, &["switch", "-q", "main"]);
    fixture.commit_file("conflict.txt", "a different edit on the train\n");
    let pick = prefrontal_test_support::snapshot_git_command(path)
        .args([
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.invalid",
            "cherry-pick",
            &conflict,
        ])
        .output()
        .unwrap();
    assert!(!pick.status.success());
    assert!(!git(path, &["ls-files", "-u"]).is_empty());
    fixture.commit_file("conflict.txt", "resolved differently\n");
    git(path, &["cherry-pick", &binary]);
    git(path, &["cherry-pick", "--allow-empty", &empty]);
    let advanced = fixture.commit_file("spacehere.txt", "same contents\n");
    compare(&advanced, true);

    // Rewrite the shipping branch to history that no longer carries any patch.
    git(path, &["switch", "-qc", "rewrite", &base]);
    let rewritten = fixture.commit_file("unrelated.txt", "new train history\n");
    compare(&rewritten, false);
}

#[test]
fn packed_replacement_refs_bypass_the_header_index() {
    let fixture = Fixture::new("unshipped-replacement-graph");
    let path = &fixture.repo;
    let repo = path.to_str().unwrap();
    let base = git(path, &["rev-parse", "main"]);
    fixture.seed("wi_replaced", None, OLD, true);
    fixture.dispatch_base("wi_replaced", &base);
    let state = State::default();
    fixture.refresh(&state, NOW);
    assert_eq!(state.findings().len(), 1);
    assert_eq!(fixture.patch_checks(), 0);

    git(path, &["switch", "-q", "main"]);
    let advanced = fixture.commit_file("unrelated.txt", "no delivery patch\n");
    let replacement = git(
        path,
        &[
            "commit-tree",
            &format!("{advanced}^{{tree}}"),
            "-p",
            &base,
            "-m",
            "replace the tip",
        ],
    );
    git(path, &["replace", &advanced, &replacement]);
    git(path, &["pack-refs", "--all"]);

    let indexed = worktree::git_command_count_for_test(repo, "log");
    let snapshots = worktree::git_command_count_for_test(repo, "for-each-ref");
    fixture.refresh(&state, NOW);
    assert_eq!(state.findings().len(), 1);
    assert_eq!(
        fixture.patch_checks(),
        1,
        "use Git's exact comparison for a remapped graph"
    );
    assert_eq!(worktree::git_command_count_for_test(repo, "log"), indexed);
    assert_eq!(
        worktree::git_command_count_for_test(repo, "for-each-ref") - snapshots,
        1
    );
}
