/// Once the worker checkout is gone before settle, the files its delivery listed without
/// bytes are named as lost; captured files, settled deliveries and live checkouts add nothing.
#[test]
fn lost_uncaptured_internal_docs_are_named_only_when_the_checkout_is_gone_before_settle() {
    let frozen = serde_json::json!([
            {"path": ".cortexkit/internal-docs/r.md", "size": 6, "content_base64": "cmVwb3J0"},
            {"path": ".cortexkit/internal-docs/big/trace.log", "size": 9_000_000, "skipped": crate::internal_docs::TOTAL_CAP_REASON},
        ])
        .to_string();
    let shown = super::append_lost_uncaptured_internal_docs(String::new(), &frozen, false, true);
    assert!(
        shown.contains("Internal docs lost:")
            && shown.contains("1 files")
            && shown.contains(".cortexkit/internal-docs/big/trace.log"),
        "{shown}"
    );
    assert!(!shown.contains("r.md"), "{shown}");
    assert!(
        super::append_lost_uncaptured_internal_docs(String::new(), &frozen, true, true).is_empty()
    );
    assert!(
        super::append_lost_uncaptured_internal_docs(String::new(), &frozen, false, false)
            .is_empty()
    );
    let captured_only = serde_json::json!([
        {"path": ".cortexkit/internal-docs/r.md", "size": 6, "content_base64": "cmVwb3J0"},
    ])
    .to_string();
    assert!(super::append_lost_uncaptured_internal_docs(
        String::new(),
        &captured_only,
        false,
        true
    )
    .is_empty());
}

#[test]
fn review_batches_candidate_blobs_once_and_keeps_test_regions() {
    let repo = budget_fixture_repo("batch-blobs");
    let root = Path::new(&repo);
    std::fs::write(root.join("deleted.rs"), "fn gone() {}\n").unwrap();
    std::fs::write(root.join("old.rs"), "fn renamed() {}\n").unwrap();
    let base = budget_fixture_commit(&repo, "base");
    let source = "fn logic() {}\n#[cfg(test)]\nmod tests {\n    fn check() {}\n}\n";
    for path in ["a.rs", "b.rs", "élan space.rs"] {
        std::fs::write(root.join(path), source).unwrap();
    }
    std::fs::remove_file(root.join("deleted.rs")).unwrap();
    std::fs::rename(root.join("old.rs"), root.join("renamed.rs")).unwrap();
    std::fs::write(root.join("readme.md"), "not Rust\n").unwrap();
    let candidate = budget_fixture_commit(&repo, "candidate");
    let worktree = budget_fixture_worktree(&repo, base.clone());
    // The checkout is not the candidate: test regions must come from the frozen object.
    std::fs::write(root.join("a.rs"), "fn live_only() {}\n").unwrap();
    let calls = std::cell::RefCell::new(Vec::new());
    let review = git_review_for_range_with_git(
        Some(&worktree),
        Some(&format!("{base}..{candidate}")),
        |repo, args, input| {
            calls
                .borrow_mut()
                .push(args.iter().map(|arg| arg.to_string()).collect::<Vec<_>>());
            git_bytes_with_input(repo, args, input)
        },
    )
    .unwrap();
    assert_eq!(
        calls
            .borrow()
            .iter()
            .filter(|args| args[0] == "cat-file")
            .count(),
        1
    );
    assert_eq!(
        calls
            .borrow()
            .iter()
            .filter(|args| args[0] == "show")
            .count(),
        0
    );
    for path in ["a.rs", "b.rs", "élan space.rs"] {
        let file = review.files.iter().find(|file| file.path == path).unwrap();
        assert_eq!(file.cfg_test_regions, vec![LineRange { start: 2, end: 5 }]);
    }
    let deleted = review
        .files
        .iter()
        .find(|file| file.path == "deleted.rs")
        .unwrap();
    assert!(deleted.cfg_test_regions.is_empty());
    assert!(review
        .files
        .iter()
        .any(|file| file.path == "renamed.rs" && file.rename_from.as_deref() == Some("old.rs")));
}

#[test]
fn git_batch_drains_output_while_sending_many_requests() {
    let repo = budget_fixture_repo("batch-pipes");
    std::fs::write(Path::new(&repo).join("blob.rs"), "x".repeat(4096)).unwrap();
    let candidate = budget_fixture_commit(&repo, "blob");
    let request = format!("{candidate}:blob.rs\0");
    let output = git_bytes_with_input(
        &repo,
        &["cat-file", "--batch", "-Z"],
        request.repeat(4096).as_bytes(),
    )
    .unwrap();
    assert_eq!(output.iter().filter(|byte| **byte == 0).count(), 8192);
    assert_eq!(
        output.iter().filter(|byte| **byte == b'x').count(),
        4096 * 4096
    );
}

use super::{files_inventory::render_files_mode, *};

#[test]
fn package_manifest_walk_probes_each_directory_once_per_review() {
    let mut cache = HashMap::new();
    let mut probes = Vec::new();
    for _ in 0..1000 {
        for (file, expected) in [
            ("packages/a/src/one.ts", Some("/repo/packages/a")),
            ("packages/a/src/two.ts", Some("/repo/packages/a")),
            ("packages/b/src/three.ts", None),
            ("packages/b/test/four.ts", None),
        ] {
            let found = nearest_package_json_with("/repo", &mut cache, file, |directory| {
                probes.push(directory.to_path_buf());
                directory == Path::new("/repo/packages/a")
            });
            assert_eq!(found, expected.map(PathBuf::from));
        }
    }
    assert_eq!(probes.len(), 7, "ancestor probes: {probes:?}");
    let unique: std::collections::HashSet<_> = probes.iter().collect();
    assert_eq!(unique.len(), probes.len());
}

#[test]
fn package_manifest_cache_refreshes_between_reviews_and_separates_packages() {
    let scratch = prefrontal_test_support::ScratchDir::new("review-manifest-cache");
    let root = scratch.path();
    std::fs::create_dir_all(root.join("packages/a/src")).unwrap();
    std::fs::create_dir_all(root.join("packages/b/src")).unwrap();
    let repo = root.to_str().unwrap();
    let targets = OnceCell::new();
    let compare = |cache: &mut HashMap<_, _>| {
        same_manifest_target(
            Some(repo),
            &targets,
            cache,
            "packages/a/src/a.ts",
            "packages/b/src/b.ts",
        )
    };
    assert!(!compare(&mut HashMap::new()));
    std::fs::write(root.join("package.json"), "{}").unwrap();
    assert!(
        compare(&mut HashMap::new()),
        "new review sees added root manifest"
    );
    std::fs::write(root.join("packages/a/package.json"), "{}").unwrap();
    assert!(
        !compare(&mut HashMap::new()),
        "nested package is a different target"
    );
    std::fs::remove_file(root.join("packages/a/package.json")).unwrap();
    assert!(
        compare(&mut HashMap::new()),
        "new review sees removed nested manifest"
    );
    std::fs::remove_file(root.join("package.json")).unwrap();
    assert!(
        !compare(&mut HashMap::new()),
        "new review sees removed root manifest"
    );
}

#[test]
fn frozen_internal_doc_review_respects_budget_selection_and_named_refusals() {
    use base64::Engine;
    let content = "frozen unicode é\n".repeat(50_000);
    let frozen = json!([
            {"path":".cortexkit/internal-docs/audits/r.md", "size":content.len(), "content_base64":base64::engine::general_purpose::STANDARD.encode(content)},
            {"path":".cortexkit/internal-docs/audits/large.md", "size":1048577, "refusal":"internal_doc_file_cap (1 MiB)"},
            {"path":".cortexkit/internal-docs/audits/excess.md", "size":1048576, "skipped":"internal_doc_total_cap (8 MiB)"},
            {"path":".cortexkit/internal-docs/audits/link", "size":0, "refusal":"non_regular"}
        ]).to_string();
    let review = append_internal_docs(
        "Git review\n".repeat(30_000),
        &frozen,
        &json!({"delivery":"full"}),
        None,
    );
    assert!(review.len() <= review_byte_budget(review_budget()));
    assert!(review.contains("frozen unicode é"));
    assert!(review.contains("… 49800 more lines, open .cortexkit/internal-docs/audits/r.md"));
    assert!(!review.contains("not carried: file over 1 MiB"), "{review}");
    assert!(
        review.contains("large.md · 1048577 bytes · not stored with the delivery"),
        "{review}"
    );
    assert!(
        review.contains("settle copies it from the worktree while the worktree exists"),
        "{review}"
    );
    assert!(!review.contains(".cortexkit/internal-docs/audits/ · 1 files · 1048576 bytes · delivery total reached 8 MiB"), "{review}");
    assert!(
        review.contains("excess.md · 1048576 bytes · not stored with the delivery"),
        "{review}"
    );
    assert!(
        !review.contains("excess.md · 1048576 bytes · not carried:"),
        "{review}"
    );
    assert!(review.contains("link · 0 bytes · not carried: non_regular"));
    assert!(!review.contains("REFUSED: internal_doc_"));
    let files = append_internal_docs(
        String::new(),
        &frozen,
        &json!({"delivery":"files", "files":[".cortexkit/internal-docs/audits/r.md"]}),
        None,
    );
    assert!(files.contains("audits/r.md"));
    assert!(!files.contains("audits/large.md"));
    assert!(!files.contains("frozen unicode"));
}

#[test]
fn full_internal_doc_view_inlines_only_bounded_markdown_reports() {
    use base64::Engine;

    let encode =
        |content: &str| base64::engine::general_purpose::STANDARD.encode(content.as_bytes());
    let mut log = b"UNIQUE_LOG_PAYLOAD\n".to_vec();
    log.resize(19 * 1024, b'x');
    let log = String::from_utf8(log).unwrap();
    let mut docs = vec![json!({
        "path":".cortexkit/internal-docs/logs/failure.log",
        "size":log.len(),
        "content_base64":base64::engine::general_purpose::STANDARD.encode(&log),
    })];
    for extension in ["json", "txt", "xml", "sh"] {
        let content = format!("UNIQUE_{extension}_PAYLOAD");
        docs.push(json!({
            "path":format!(".cortexkit/internal-docs/artifacts/result.{extension}"),
            "size":content.len(),
            "content_base64":encode(&content),
        }));
    }
    for report in ["a", "b", "c"] {
        let content = (0..600)
            .map(|line| format!("report-{report} line {line:03}\n"))
            .collect::<String>();
        docs.push(json!({
            "path":format!(".cortexkit/internal-docs/reports/{report}.md"),
            "size":content.len(),
            "content_base64":encode(&content),
        }));
    }
    let frozen = Value::Array(docs).to_string();

    let full = append_internal_docs(String::new(), &frozen, &json!({"delivery":"full"}), None);
    assert!(full.contains(".cortexkit/internal-docs/logs/failure.log · 19456 bytes"));
    assert!(!full.contains("UNIQUE_LOG_PAYLOAD"));
    assert!(!full.contains("UNIQUE_json_PAYLOAD"));
    assert!(!full.contains("UNIQUE_txt_PAYLOAD"));
    assert!(!full.contains("UNIQUE_xml_PAYLOAD"));
    assert!(!full.contains("UNIQUE_sh_PAYLOAD"));
    assert!(full.contains("report-a line 000"));
    assert!(full.contains("report-a line 199"));
    assert!(!full.contains("report-a line 200"));
    assert!(full.contains("… 400 more lines, open .cortexkit/internal-docs/reports/a.md"));
    assert!(full.contains("… 600 more lines, open .cortexkit/internal-docs/reports/c.md"));
    let inlined_lines = full
        .lines()
        .filter(|line| line.starts_with("report-") && line.contains(" line "))
        .count();
    assert_eq!(inlined_lines, INTERNAL_DOC_INLINE_TOTAL_LINE_CAP, "{full}");
    assert!(!full.contains("report-c line 000"));

    let default = append_internal_docs(String::new(), &frozen, &json!({}), None);
    assert!(default.contains("internal docs: 8 files"), "{default}");
    assert_eq!(
        default.split('\n').filter(|line| !line.is_empty()).count(),
        1,
        "{default}"
    );
    assert!(!default.contains("INTERNAL DOCS ("));
    assert!(!default.contains("UNIQUE_LOG_PAYLOAD"));
}

#[test]
fn internal_doc_directory_rollup_keeps_top_level_files_in_files_and_full_modes() {
    let mut docs = vec![
        json!({"path":".cortexkit/internal-docs/readme.md", "size":3, "content_base64":"YWJj"}),
        json!({"path":".cortexkit/internal-docs/guide.md", "size":5, "content_base64":"Z3VpZGU="}),
    ];
    docs.extend((0..215).map(|index| {
        json!({
            "path":format!(".cortexkit/internal-docs/archive/file-{index:03}.dat"),
            "size":2,
            "content_base64":"YWI=",
        })
    }));
    let frozen = Value::Array(docs).to_string();

    for mode in ["files", "full"] {
        let rendered = append_internal_docs(
            String::new(),
            &frozen,
            &serde_json::json!({"delivery":mode}),
            None,
        );
        assert!(
            rendered.contains(".cortexkit/internal-docs/archive/ · 215 files · 430 bytes"),
            "delivery={mode}: {rendered}"
        );
        let inventory_rows = rendered
            .lines()
            .filter(|line| line.starts_with("  .cortexkit/internal-docs/"))
            .count();
        assert_eq!(inventory_rows, 3, "delivery={mode}: {rendered}");
        assert!(rendered.contains(".cortexkit/internal-docs/readme.md · 3 bytes"));
        assert!(rendered.contains(".cortexkit/internal-docs/guide.md · 5 bytes"));
        assert!(rendered.contains("Pass paths: [\"<dir>/\"] or an exact file path to narrow them"));
    }
}

#[test]
fn internal_doc_directory_rollup_keeps_collisions_visible_and_paths_drill_down() {
    let collision_path = ".cortexkit/internal-docs/archive/file-117.dat";
    let incoming_path = ".cortexkit/internal-docs/archive/file-117-wi_review.dat";
    let docs = (0..215)
        .map(|index| {
            json!({
                "path":format!(".cortexkit/internal-docs/archive/file-{index:03}.dat"),
                "size":2,
                "content_base64":"YWI=",
            })
        })
        .collect::<Vec<_>>();
    let frozen = Value::Array(docs).to_string();
    let notes =
        format!("kept both: {collision_path} unchanged; incoming written to {incoming_path}");
    let summary = append_internal_docs(
        String::new(),
        &frozen,
        &serde_json::json!({"delivery":"files"}),
        Some(&notes),
    );
    assert!(
        summary.contains(".cortexkit/internal-docs/archive/ · 215 files · 430 bytes"),
        "{summary}"
    );
    assert!(
        summary.contains(&format!(
            "{collision_path} · 2 bytes · COLLISION: incoming written to {incoming_path}"
        )),
        "{summary}"
    );

    let drilled = append_internal_docs(
        String::new(),
        &frozen,
        &serde_json::json!({
            "delivery":"files",
            "files":[".cortexkit/internal-docs/archive/"]
        }),
        Some(&notes),
    );
    assert!(!drilled.contains("archive/ · 215 files"), "{drilled}");
    assert_eq!(
        drilled
            .lines()
            .filter(|line| line.starts_with("  .cortexkit/internal-docs/archive/file-"))
            .count(),
        20,
        "{drilled}"
    );
    assert!(drilled.contains("… and 195 more"), "{drilled}");
    let selected = append_internal_docs(
        String::new(),
        &frozen,
        &json!({"files": [collision_path]}),
        Some(&notes),
    );
    assert!(
        selected.contains(&format!(
            "{collision_path} · 2 bytes · COLLISION: incoming written to {incoming_path}"
        )),
        "{selected}"
    );
    assert!(drilled.contains("Pass paths: [\"<dir>/\"] or an exact file path to narrow them"));
}

#[test]
fn internal_doc_inventory_names_cap_skips_and_refusals_in_script_tree() {
    let mut docs = (0..11)
        .map(|index| {
            json!({
                "path":format!(".cortexkit/scripts/archive/file-{index:02}.sh"),
                "size":4,
                "content_base64":"MTIzNA==",
            })
        })
        .collect::<Vec<_>>();
    docs[2]["skipped"] = json!("internal_doc_file_cap (1 MiB)");
    docs[7]["refusal"] = json!("non_regular");
    docs[7]["content_base64"] = json!("MTIzNA==");
    let rendered = append_internal_docs(
        String::new(),
        &Value::Array(docs).to_string(),
        &serde_json::json!({"delivery":"files"}),
        None,
    );

    assert!(
        !rendered.contains(
            ".cortexkit/scripts/archive/ · 11 files · 44 bytes · 1 skipped · 1 not carried"
        ),
        "{rendered}"
    );
    assert!(
        rendered.contains("file-02.sh · 4 bytes · not stored with the delivery"),
        "{rendered}"
    );
    assert!(
        !rendered.contains("file-02.sh · 4 bytes · not carried:"),
        "{rendered}"
    );
    assert!(
        rendered.contains("file-07.sh · 4 bytes · REFUSED: non_regular"),
        "{rendered}"
    );
}

#[test]
fn internal_doc_inventory_names_cap_skips_and_paths_drill_down() {
    use base64::Engine;

    let content = base64::engine::general_purpose::STANDARD.encode(vec![b'a'; 13_000]);
    let mut docs = (0..1700)
        .map(|index| {
            let mut doc = json!({
                "path":format!(".cortexkit/internal-docs/cache/common-auth/member-{index:04}.dat"),
                "size":13000,
            });
            if index >= 700 {
                doc["content_base64"] = json!(content.clone());
            }
            doc
        })
        .collect::<Vec<_>>();
    for doc in docs.iter_mut().take(700) {
        doc["skipped"] = json!("internal_doc_total_cap (8 MiB)");
    }
    docs[1699]["refusal"] = json!("non_regular");
    docs.extend((0..12).map(|index| {
        json!({
            "path":format!(".cortexkit/internal-docs/cache/drill/member-{index:02}.dat"),
            "size":13,
            "content_base64":base64::engine::general_purpose::STANDARD.encode([0_u8; 13]),
        })
    }));

    let frozen = Value::Array(docs).to_string();
    for mode in ["files", "full"] {
        let rendered = append_internal_docs(
            String::new(),
            &frozen,
            &serde_json::json!({"delivery":mode}),
            None,
        );
        assert!(rendered.contains(".cortexkit/internal-docs/cache/common-auth/member-0000.dat · 13000 bytes · not stored with the delivery"), "delivery={mode}: {rendered}");
        assert!(
            !rendered.contains("member-0000.dat · 13000 bytes · not carried:"),
            "delivery={mode}: {rendered}"
        );
        assert!(
            rendered.contains("… and 681 more"),
            "delivery={mode}: {rendered}"
        );
        assert!(
            rendered.contains("work show delivery=\"files\" paths="),
            "delivery={mode}: {rendered}"
        );
        assert!(
            !rendered.contains("common-auth/ · 700 files"),
            "delivery={mode}: {rendered}"
        );
        assert!(rendered.contains(
                ".cortexkit/internal-docs/cache/common-auth/member-1699.dat · 13000 bytes · REFUSED: non_regular"
            ));
        assert!(rendered.lines().count() < 30, "delivery={mode}: {rendered}");
    }

    let drilled = append_internal_docs(
        String::new(),
        &frozen,
        &serde_json::json!({
            "delivery":"files",
            "files":[".cortexkit/internal-docs/cache/drill/"]
        }),
        None,
    );
    assert!(!drilled.contains("drill/ · 12 files"), "{drilled}");
    assert_eq!(
        drilled
            .lines()
            .filter(|line| line.starts_with("  .cortexkit/internal-docs/cache/drill/member-"))
            .count(),
        12,
        "{drilled}"
    );
}

#[test]
fn default_internal_doc_view_summarizes_inventory_and_lists_blockers() {
    use base64::Engine;

    let content = base64::engine::general_purpose::STANDARD.encode(vec![b'a'; 13_000]);
    let mut docs = (0..1700)
        .map(|index| {
            let mut doc = json!({
                "path":format!(".cortexkit/internal-docs/cache/common-auth/member-{index:04}.dat"),
                "size":13_000,
            });
            if index >= 700 {
                doc["content_base64"] = json!(content.clone());
            }
            doc
        })
        .collect::<Vec<_>>();
    for doc in docs.iter_mut().take(700) {
        doc["skipped"] = json!("internal_doc_total_cap (8 MiB)");
    }
    docs.push(json!({
        "path":"../outside.md",
        "size":1,
        "content_base64":"YQ==",
    }));
    let frozen = Value::Array(docs).to_string();
    let collision_path = ".cortexkit/internal-docs/cache/common-auth/member-1699.dat";
    let incoming_path = ".cortexkit/internal-docs/cache/common-auth/member-1699-wi_review.dat";
    let notes =
        format!("kept both: {collision_path} unchanged; incoming written to {incoming_path}");

    let default = append_internal_docs(String::new(), &frozen, &json!({}), Some(&notes));
    assert!(
        default.contains(
            "internal docs: 1701 files · 22.1 MB · 1000 carried · 700 copied from the worktree at settle · 1 not carried · 2 blocking."
        ),
        "{default}"
    );
    assert!(default.contains(&format!(
        "{collision_path} · 13000 bytes · COLLISION: incoming written to {incoming_path}"
    )));
    assert!(default.contains("../outside.md · 1 bytes · REFUSED:"));
    assert!(!default.contains("member-0000.dat"), "{default}");
    assert!(!default.contains("INTERNAL DOCS ("), "{default}");
    assert!(!default.contains("IGNORED FILES NOT CARRIED"), "{default}");

    let drilled = append_internal_docs(
        String::new(),
        &frozen,
        &json!({"files":[".cortexkit/internal-docs/cache/common-auth/"]}),
        Some(&notes),
    );
    assert!(!drilled.contains("internal docs:"), "{drilled}");
    assert!(
        drilled.contains("member-0000.dat · 13000 bytes"),
        "{drilled}"
    );
    assert!(!drilled.contains("(captured)"), "{drilled}");

    let files = append_internal_docs(
        String::new(),
        &frozen,
        &json!({"delivery":"files"}),
        Some(&notes),
    );
    assert!(
        files.contains("member-0000.dat · 13000 bytes · not stored with the delivery"),
        "{files}"
    );
    assert!(
        !files.contains("member-0000.dat · 13000 bytes · not carried:"),
        "{files}"
    );
    assert!(files.contains("… and 682 more"), "{files}");
    assert!(
        files.contains("work show delivery=\"files\" paths="),
        "{files}"
    );
    assert!(
        files.contains("member-1699.dat · 13000 bytes · COLLISION:"),
        "{files}"
    );
}

#[test]
fn ignored_worktree_files_roll_up_by_default_and_drill_down_by_directory() {
    let docs = (0..300)
        .map(|index| {
            json!({
                "path":format!(".cortexkit/cache/private/member-{index:03}.dat"),
                "size":1,
                "skipped":"ignored file outside carried roots",
                "uncarried":true,
            })
        })
        .collect::<Vec<_>>();
    let frozen = Value::Array(docs).to_string();

    let default = append_internal_docs(String::new(), &frozen, &json!({}), None);
    assert!(
            default.contains(
                "ignored files not carried: 300 files · 300 bytes · in 1 directory · deleted with the worktree"
            ),
            "{default}"
        );
    let default_lines = default
        .lines()
        .filter(|line| !line.is_empty())
        .collect::<Vec<_>>();
    assert_eq!(default_lines.len(), 3, "{default}");
    assert_eq!(
            default_lines[0],
            "internal docs: 300 files · 300 bytes · 0 carried · 300 not carried · 0 blocking. Use delivery=\"files\" or paths=[\"<dir>/\"] to list"
        );
    assert_eq!(
            default_lines[1],
            "ignored files not carried: 300 files · 300 bytes · in 1 directory · deleted with the worktree. Use delivery=\"files\" or paths=[\"<dir>/\"] to list"
        );
    assert_eq!(
        default_lines[2],
        "  .cortexkit/cache/private/ · 300 files · 300 bytes · ignored file outside carried roots"
    );
    assert!(!default.contains("member-000.dat"), "{default}");

    let files = append_internal_docs(String::new(), &frozen, &json!({"delivery":"files"}), None);
    assert!(files.contains("300 files · 300 bytes"), "{files}");
    assert!(
        files.contains("will be deleted with the worktree"),
        "{files}"
    );
    assert_eq!(
        files
            .lines()
            .filter(|line| line.starts_with("  .cortexkit/"))
            .count(),
        1,
        "{files}"
    );

    let drilled = append_internal_docs(
        String::new(),
        &frozen,
        &json!({"files":[".cortexkit/cache/private/"]}),
        None,
    );
    // A drill-down is capped like every other list, with the rest counted.
    assert_eq!(
        drilled
            .lines()
            .filter(|line| line.starts_with("  .cortexkit/cache/private/member-"))
            .count(),
        20,
        "{drilled}"
    );
    assert!(drilled.contains("… and 280 more"), "{drilled}");
}

#[test]
fn ignored_file_settlement_rollup_stays_small_for_fifty_thousand_files() {
    let paths = (0..50_000)
        .map(|index| format!(".cortexkit/cache/member-{index:05}.dat"))
        .collect::<Vec<_>>();
    let entries = paths
        .iter()
        .map(|path| (path.as_str(), 1, "ignored file outside carried roots"))
        .collect::<Vec<_>>();

    let rollup = settlement_file_rollup(&entries);
    let encoded = serde_json::to_vec(&rollup).unwrap();
    assert!(encoded.len() < 64 * 1024, "{} bytes", encoded.len());
    assert_eq!(rollup["fileCount"], 50_000);
    assert_eq!(rollup["bytes"], 50_000);
    assert_eq!(rollup["directories"][0]["path"], ".cortexkit/cache/");
    assert_eq!(rollup["directories"][0]["fileCount"], 50_000);
    assert_eq!(rollup["directories"][0]["bytes"], 50_000);

    let many_directories = (0..25)
        .map(|index| {
            let path = format!(".cortexkit/cache-{index:02}/member.dat");
            (path, 3, "ignored file outside carried roots")
        })
        .collect::<Vec<_>>();
    let entries = many_directories
        .iter()
        .map(|(path, bytes, reason)| (path.as_str(), *bytes, *reason))
        .collect::<Vec<_>>();
    let rollup = settlement_file_rollup(&entries);
    assert_eq!(rollup["directories"].as_array().unwrap().len(), 21);
    assert_eq!(
        rollup["directories"][20]["path"],
        "+5 more directories, 5 files, 15 bytes"
    );
}

#[test]
fn settle_reply_hides_only_outside_roots_ignored_rows() {
    let ignored = (0..7)
        .map(|index| format!(".cortexkit/sidekick-answers/answer-{index}.md"))
        .collect::<Vec<_>>();
    let mut entries = ignored
        .iter()
        .map(|path| (path.as_str(), 1, "ignored file outside carried roots"))
        .collect::<Vec<_>>();
    let rollup = settlement_reply_file_rollup(&entries);
    let notes =
        render_settlement_internal_docs_notes("", &json!({"itemId":"wi_test", "skipped":rollup}));
    assert_eq!(notes, "Internal docs: 0 carried · 0 bytes · 7 not carried · 7 bytes (ignored file outside carried roots)\nwork show id=wi_test paths=[\".cortexkit/sidekick-answers/\"] drills in.");
    let mut shown_docs = ignored.iter().map(|path| json!({
            "path": path, "size": 1, "skipped": "ignored file outside carried roots", "uncarried": true
        })).collect::<Vec<_>>();
    let show = |docs: &[Value]| {
        append_internal_docs(
            String::new(),
            &Value::Array(docs.to_vec()).to_string(),
            &json!({}),
            None,
        )
    };
    let ignored_show = "\n\ninternal docs: 7 files · 7 bytes · 0 carried · 7 not carried · 0 blocking. Use delivery=\"files\" or paths=[\"<dir>/\"] to list\nignored files not carried: 7 files · 7 bytes · in 1 directory · deleted with the worktree. Use delivery=\"files\" or paths=[\"<dir>/\"] to list\n  .cortexkit/sidekick-answers/ · 7 files · 7 bytes · ignored file outside carried roots";
    assert_eq!(show(&shown_docs), ignored_show);

    entries.push((
        ".cortexkit/internal-docs/report.md",
        12,
        crate::internal_docs::FILE_CAP_REASON,
    ));
    let rollup = settlement_reply_file_rollup(&entries);
    let notes =
        render_settlement_internal_docs_notes("", &json!({"itemId":"wi_test", "skipped":rollup}));
    assert_eq!(notes, "Internal docs: 0 carried · 0 bytes · 8 not carried · 19 bytes (ignored file outside carried roots: 7 files · 7 bytes; file over 1 MiB: 1 file · 12 bytes)\n  .cortexkit/internal-docs/report.md · 12 bytes · not carried: file over 1 MiB\nwork show id=wi_test paths=[\".cortexkit/sidekick-answers/\"] drills in.");
    shown_docs.push(json!({"path":".cortexkit/internal-docs/report.md", "size":12, "skipped":crate::internal_docs::FILE_CAP_REASON}));
    assert_eq!(
        show(&shown_docs),
        ignored_show.replacen(
            "7 files · 7 bytes · 0 carried · 7 not carried",
            "8 files · 19 bytes · 0 carried · 1 copied from the worktree at settle · 7 not carried",
            1
        )
    );

    entries.push((".cortexkit/sidekick-answers/unreadable.md", 2, "unreadable"));
    let rollup = settlement_reply_file_rollup(&entries);
    let notes =
        render_settlement_internal_docs_notes("", &json!({"itemId":"wi_test", "skipped":rollup}));
    assert!(
        notes.contains(".cortexkit/sidekick-answers/ · 1 files · 2 bytes · unreadable"),
        "{notes}"
    );
    assert!(
        notes.contains("unreadable.md · 2 bytes · not carried: unreadable"),
        "{notes}"
    );
    assert!(!notes.contains("answer-0.md"), "{notes}");
}

#[test]
fn internal_doc_cap_skips_precede_scratch_rollups_and_count_omitted_files() {
    let paths = (0..23)
        .map(|index| format!(".cortexkit/internal-docs/evidence/log-{index:02}.dat"))
        .collect::<Vec<_>>();
    let mut entries = paths
        .iter()
        .map(|path| {
            (
                path.as_str(),
                16_777_216,
                crate::internal_docs::FILE_CAP_REASON,
            )
        })
        .collect::<Vec<_>>();
    entries.push((".cortexkit/internal-docs/target/output.dat", 10, "scratch"));
    entries.push((
        ".cortexkit/cache/output.dat",
        10,
        "ignored file outside carried roots",
    ));
    let rollup = settlement_file_rollup(&entries);
    assert_eq!(rollup["fileCount"], 25);
    assert_eq!(rollup["capFiles"].as_array().unwrap().len(), 20);
    assert_eq!(rollup["omittedCapFileCount"], 3);
    assert_eq!(rollup["directories"].as_array().unwrap().len(), 2);
    let notes =
        render_settlement_internal_docs_notes("", &json!({"itemId":"wi_caps", "skipped":rollup}));
    assert!(
        notes.contains("log-00.dat · 16777216 bytes · not carried: file over 1 MiB"),
        "{notes}"
    );
    assert!(notes.contains("… and 3 more"), "{notes}");
    assert!(
        notes.contains("work show delivery=\"files\" paths="),
        "{notes}"
    );
    assert!(
        notes.find("log-00.dat").unwrap() < notes.find("target/").unwrap(),
        "{notes}"
    );
    assert!(!notes.contains("evidence/ · 23 files"), "{notes}");

    let frozen = Value::Array(paths.iter().map(|path| json!({"path":path, "size":16_777_216, "skipped":crate::internal_docs::FILE_CAP_REASON})).collect()).to_string();
    for mode in ["files", "full"] {
        let shown = append_internal_docs(String::new(), &frozen, &json!({"delivery":mode}), None);
        assert!(
            shown.contains("log-00.dat · 16777216 bytes · not stored with the delivery"),
            "{shown}"
        );
        assert!(
            !shown.contains("log-00.dat · 16777216 bytes · not carried:"),
            "{shown}"
        );
        assert!(shown.contains("… and 3 more"), "{shown}");
        assert!(
            shown.contains("work show delivery=\"files\" paths="),
            "{shown}"
        );
        assert!(shown.lines().count() < 30, "{shown}");
    }
    let rows = paths
        .iter()
        .take(3)
        .map(|path| format!("  {path} · 16777216 bytes · not stored with the delivery (file over 1 MiB); settle copies it from the worktree while the worktree exists"))
        .collect::<Vec<_>>();
    let mut limited = String::new();
    append_internal_doc_rows(&mut limited, &rows, rows[0].len() + 161, "unused", 3);
    assert!(limited.contains("log-00.dat"), "{limited}");
    assert!(limited.contains("… and 2 more"), "{limited}");
    assert!(
        limited.contains("work show delivery=\"files\" paths="),
        "{limited}"
    );
}

#[test]
fn tool_replies_are_capped_and_name_truncated_fields() {
    let value = serde_json::json!({
        "outcome": "settled",
        "notes": "n".repeat(2 * 1024 * 1024),
        "absentManifestNoise": (0..1_000).map(|index| format!("manifest-{index}.json")).collect::<Vec<_>>(),
    });
    let capped = cap_tool_reply(value);
    let encoded = serde_json::to_vec(&capped).unwrap();
    assert!(
        encoded.len() <= TOOL_REPLY_BYTE_LIMIT,
        "{} bytes",
        encoded.len()
    );
    assert_eq!(capped["outcome"], "settled");
    assert_eq!(capped["absentManifestNoise"].as_array().unwrap().len(), 100);
    assert!(capped["replyTruncation"]["fields"].get("notes").is_some());
    assert!(capped["replyTruncation"]["fields"]
        .get("absentManifestNoise")
        .is_some());

    let text = cap_tool_reply_text("x".repeat(TOOL_REPLY_BYTE_LIMIT + 1));
    assert!(text.len() <= TOOL_REPLY_BYTE_LIMIT, "{} bytes", text.len());
    assert!(text.contains("work.show reply truncated at 1 MiB"));
}

#[test]
fn default_ignored_file_summary_names_authored_reports_and_caps_samples() {
    let report = json!({
        "path":".cortexkit/prefrontal/reports/worker-summary.md",
        "size":12,
        "skipped":"ignored file outside carried roots",
        "uncarried":true,
    });
    let single = append_internal_docs(
        String::new(),
        &json!([report]).to_string(),
        &json!({}),
        None,
    );
    assert!(
        single.contains(".cortexkit/prefrontal/reports/worker-summary.md"),
        "{single}"
    );

    let script = json!({
        "path":".cortexkit/prefrontal/scripts/cleanup.sh",
        "size":12,
        "skipped":"ignored file outside carried roots",
        "uncarried":true,
    });
    let script_view = append_internal_docs(
        String::new(),
        &json!([script]).to_string(),
        &json!({}),
        None,
    );
    assert!(
        script_view.contains(".cortexkit/prefrontal/scripts/cleanup.sh"),
        "{script_view}"
    );

    let reports = (0..7)
        .map(|index| {
            json!({
                "path":format!(".cortexkit/prefrontal/reports/report-{index}.md"),
                "size":12,
                "skipped":"ignored file outside carried roots",
                "uncarried":true,
            })
        })
        .collect::<Vec<_>>();
    let rendered = append_internal_docs(
        String::new(),
        &Value::Array(reports).to_string(),
        &json!({}),
        None,
    );
    assert_eq!(
        rendered
            .lines()
            .filter(
                |line| line.contains(".cortexkit/prefrontal/reports/report-")
                    && line.contains(" bytes")
            )
            .count(),
        5,
        "{rendered}"
    );
    assert!(
        rendered.contains("+2 more authored report or script files"),
        "{rendered}"
    );
}

#[test]
fn default_internal_doc_summary_caps_blocking_rows() {
    let mut docs = (0..6)
        .map(|index| {
            json!({
                "path":format!(".cortexkit/internal-docs/zz-bad-{index}/../outside.md"),
                "size":1,
                "content_base64":"YQ==",
            })
        })
        .collect::<Vec<_>>();
    docs.push(json!({
        "path":".cortexkit/internal-docs/cache/common-auth/file.md",
        "size":1,
        "content_base64":"YQ==",
    }));
    let collision_path = ".cortexkit/internal-docs/cache/common-auth/file.md";
    let notes = format!(
        "kept both: {collision_path} unchanged; incoming written to {collision_path}-incoming"
    );

    let rendered = append_internal_docs(
        String::new(),
        &Value::Array(docs).to_string(),
        &json!({}),
        Some(&notes),
    );
    assert!(rendered.contains("7 files · 7 bytes · 1 carried · 6 not carried · 7 blocking."));
    assert!(
        rendered.contains("file.md · 1 bytes · COLLISION:"),
        "{rendered}"
    );
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.contains("REFUSED:") || line.contains("COLLISION:"))
            .count(),
        5,
        "{rendered}"
    );
    assert!(rendered.contains("+2 more blocking rows"), "{rendered}");
}

#[test]
fn internal_doc_rollup_keeps_top_level_report_skips_individual() {
    let docs = (0..11)
        .map(|index| {
            json!({
                "path":format!(".cortexkit/internal-docs/reports/report-{index:02}.md"),
                "size":4,
                "skipped":"internal_doc_total_cap (8 MiB)",
            })
        })
        .collect::<Vec<_>>();
    let rendered = append_internal_docs(
        String::new(),
        &Value::Array(docs).to_string(),
        &serde_json::json!({"delivery":"files"}),
        None,
    );

    assert!(
            !rendered.contains(
                ".cortexkit/internal-docs/reports/ · 11 files · 44 bytes · delivery total reached 8 MiB"
            ),
            "{rendered}"
        );
    for index in 0..11 {
        assert!(
            rendered.contains(&format!("reports/report-{index:02}.md · 4 bytes")),
            "{rendered}"
        );
    }
}

#[test]
fn carried_top_level_reviews_remain_named_in_files_mode() {
    let docs = (0..11)
        .map(|index| {
            json!({
                "path":format!(".cortexkit/internal-docs/reviews/report-{index:02}.md"),
                "size":4,
                "content_base64":"YWFhYQ==",
            })
        })
        .collect::<Vec<_>>();
    let rendered = append_internal_docs(
        String::new(),
        &Value::Array(docs).to_string(),
        &serde_json::json!({"delivery":"files"}),
        None,
    );

    assert!(
        rendered.contains(".cortexkit/internal-docs/reviews/ · 11 files · 44 bytes"),
        "{rendered}"
    );
    for index in 0..5 {
        assert!(
            rendered.contains(&format!("reviews/report-{index:02}.md · 4 bytes")),
            "{rendered}"
        );
    }
    for index in 5..11 {
        assert!(
            !rendered.contains(&format!("reviews/report-{index:02}.md · 4 bytes")),
            "{rendered}"
        );
    }
}

fn git_success(repo: &str, args: &[&str]) -> bool {
    Command::new("git")
        .args(args)
        .current_dir(repo)
        .output()
        .is_ok_and(|output| output.status.success())
}
use serde_json::json;

fn file(path: &str, hunks: String) -> DiffFile {
    DiffFile {
        path: path.to_string(),
        rename_from: None,
        insertions: hunks.lines().filter(|line| line.starts_with('+')).count() as u64,
        deletions: hunks.lines().filter(|line| line.starts_with('-')).count() as u64,
        hunks,
        cfg_test_regions: Vec::new(),
    }
}

fn review(files: Vec<DiffFile>) -> GitReview {
    let insertions = files.iter().map(|file| file.insertions).sum();
    let deletions = files.iter().map(|file| file.deletions).sum();
    let diff_bytes = files.iter().map(|file| file.hunks.len()).sum();
    GitReview {
        repo: ".".to_string(),
        candidate: "abcdef1234567890".to_string(),
        base: "123456abcdef7890".to_string(),
        base_source: "recorded dispatch base".to_string(),
        tree_state: "clean".to_string(),
        uncommitted_work: None,
        files,
        insertions,
        deletions,
        diff_bytes,
    }
}

#[test]
fn path_glob_table_pins_review_tiers_and_test_labels_cannot_demote_assertions() {
    let tier_one = [
        "tests/root.rs",
        "crates/core/tests/assertions.rs",
        "crates/prefrontal-core-module/src/task_lifecycle/tests.rs",
        "crates/prefrontal-core-module/src/campaign/scaffolding_tests.rs",
        "src/widget.test.ts",
        "src/widget_test.rs",
        "ci/gates/s01.py",
        "scripts/census/paths.py",
        "pkg/fixtures/case.json",
    ];
    let tier_two = [
        "db/migrations/001.sql",
        "src/wire.rs",
        "src/schema_v2.rs",
        "src/permission_catalog.rs",
        "src/auth_handler.rs",
        "src/runtime-config.ts",
        "assets/tool.schema.json",
    ];
    for path in tier_one {
        assert_eq!(
            classify_path(path, None),
            ReviewTier::Verification,
            "{path}"
        );
    }
    for path in tier_two {
        assert_eq!(
            classify_path(path, None),
            ReviewTier::TrustBoundary,
            "{path}"
        );
    }
    assert_eq!(
        classify_path("src/logic.rs", None),
        ReviewTier::ChangedLogic
    );

    let worker_label = "scaffolding";
    let test_assertion = file(
        "src/compressor.test.ts",
        format!("@@ -1 +1 @@\n-assert(old)\n+assert(new) // {worker_label}"),
    );
    let rendered = render_git_review("wi_test", &json!({}), &review(vec![test_assertion]), 30_000);
    let tier_one_offset = rendered.find("src/compressor.test.ts").unwrap();
    let tier_three_offset = rendered.find("[3 CHANGED LOGIC]").unwrap();
    assert!(
        tier_one_offset < tier_three_offset,
        "a worker label must never move a test assertion out of tier 1"
    );
}

// A test directory keeps its files in tier 1 even when the file name also
// matches a trust-boundary glob, and a hunk adding #[test] is verification
// content even on such a path.
#[test]
fn approval_tests_permission_renders_in_verification_not_trust_boundary() {
    let path = "src/panes/ask_dialog/approval_tests/permission.rs";
    assert_eq!(
        classify_path(path, None),
        ReviewTier::Verification,
        "{path}"
    );
    let rendered = render_git_review(
        "wi_approval_tests",
        &json!({}),
        &review(vec![file(
            path,
            "@@ -1,0 +1,5 @@\n+#[test]\n+fn permission_allows_viewer() {\n+    assert!(true);\n+}\n+fn production() {}".to_string(),
        )]),
        30_000,
    );
    let verification = rendered
        .split("[1 VERIFICATION CODE]")
        .nth(1)
        .unwrap()
        .split("[2 TRUST BOUNDARY]")
        .next()
        .unwrap();
    let boundary = rendered
        .split("[2 TRUST BOUNDARY]")
        .nth(1)
        .unwrap()
        .split("[3 CHANGED LOGIC]")
        .next()
        .unwrap();
    assert!(
        verification.contains(path),
        "test file must list under tier 1: {rendered}"
    );
    assert!(
        verification.contains("#[test]"),
        "test hunk must render in tier 1: {rendered}"
    );
    assert!(
        !boundary.contains(path),
        "test file must not list under tier 2: {rendered}"
    );
}

#[test]
fn over_budget_abbreviates_only_tier_three_while_tiers_one_and_two_stay_complete() {
    let verification = file(
        "tests/compressor.rs",
        "@@ -1 +1 @@\n-old test\n+FIRST TEST HUNK\n@@ -20 +20 @@\n-old tail\n+TIER1_COMPLETE_TAIL"
            .to_string(),
    );
    let trust = file(
        "src/auth_config.rs",
        "@@ -1 +1 @@\n-old auth\n+FIRST TRUST HUNK\n@@ -20 +20 @@\n-old tail\n+TIER2_COMPLETE_TAIL"
            .to_string(),
    );
    let padding =
        "+padding padding padding padding padding padding padding padding\n".repeat(2_500);
    // The padding is a middle hunk of its own, so the first hunk stays small: a first hunk
    // past the per-file limit renders as a stat line, which is a different property.
    let logic = file(
            "src/compressor.rs",
            format!(
                "@@ -1 +1 @@\n-old logic\n+TIER3_FIRST_HUNK\n@@ -100 +100,2500 @@\n{padding}@@ -9000 +9000 @@\n-old secret\n+TIER3_ABBREVIATED_TAIL"
            ),
        );
    let rendered = render_git_review(
        "wi_budget",
        &json!({"verified": []}),
        &review(vec![verification, trust, logic]),
        30_000,
    );
    assert!(rendered.contains("abbreviated: over the 64 KiB reply budget"));
    assert!(rendered.contains("TIER1_COMPLETE_TAIL"));
    assert!(rendered.contains("TIER2_COMPLETE_TAIL"));
    assert!(rendered.contains("TIER3_FIRST_HUNK"));
    assert!(!rendered.contains("TIER3_ABBREVIATED_TAIL"));
    assert!(rendered.contains("remaining hunks: read it with paths: [\"src/compressor.rs\"]"));
}

/// A new file's first hunk is the whole file, so the shortened view caps it and points at
/// the rest; a modified file's first hunk, the in-budget view, and a file the caller named
/// keep rendering every line.
#[test]
fn shortened_view_caps_a_new_file_first_hunk_and_leaves_modified_files_whole() {
    let new_body = (1..=200)
        .map(|index| format!("+new line {index:03}"))
        .collect::<Vec<_>>()
        .join("\n");
    let new_file = || file("src/new_logic.rs", format!("@@ -0,0 +1,200 @@\n{new_body}"));
    let modified_body = (1..=120)
        .map(|index| format!("+modified line {index:03}"))
        .collect::<Vec<_>>()
        .join("\n");
    let modified = file(
            "src/modified_logic.rs",
            format!("@@ -1 +1,120 @@\n-old line\n{modified_body}\n@@ -500 +619 @@\n-old tail\n+MODIFIED_TAIL"),
        );

    // A budget of one token forces the shortened (first-hunk) view of tier 3.
    let shortened = render_git_review(
        "wi_new_file",
        &json!({}),
        &review(vec![new_file(), modified]),
        1,
    );
    assert!(
        shortened.contains("abbreviated: over the 64 KiB reply budget"),
        "{shortened}"
    );
    let section = shortened
        .split("  src/new_logic.rs  +200/-0\n")
        .nth(1)
        .expect("the new file renders under its stat line");
    let mut section_lines = section.lines();
    assert_eq!(section_lines.next(), Some("    @@ -0,0 +1,200 @@"));
    let shown = section_lines
        .by_ref()
        .take_while(|line| line.starts_with("    +"))
        .collect::<Vec<_>>();
    assert_eq!(shown.len(), 40, "{section}");
    assert_eq!(shown.first(), Some(&"    +new line 001"));
    assert_eq!(shown.last(), Some(&"    +new line 040"));
    assert!(!shortened.contains("+new line 041"), "{shortened}");
    let pointer = section
        .lines()
        .nth(41)
        .expect("pointer follows the capped lines");
    assert_eq!(
            pointer,
            "    ... 160 more lines of this new file not shown; read it whole with paths: [\"src/new_logic.rs\"] (optionally with the same range), or read src/new_logic.rs at the delivery commit in the worktree"
        );

    // The modified file's first hunk renders every line, exactly as before the cap.
    assert!(shortened.contains(&format!(
            "  src/modified_logic.rs  +121/-2\n    @@ -1 +1,120 @@\n    -old line\n{}\n    remaining hunks: read it with paths: [\"src/modified_logic.rs\"]",
            modified_body
                .lines()
                .map(|line| format!("    {line}"))
                .collect::<Vec<_>>()
                .join("\n")
        )), "{shortened}");
    assert!(!shortened.contains("MODIFIED_TAIL"));

    // Under budget the new file still renders whole.
    let full = render_git_review("wi_new_file", &json!({}), &review(vec![new_file()]), 30_000);
    assert!(full.contains("rendered in full"), "{full}");
    assert!(full.contains("+new line 200"), "{full}");
    assert!(
        !full.contains("more lines of this new file not shown"),
        "{full}"
    );

    // Naming the file is how the pointer says to read the rest, so a named file is not capped
    // even when the selection is over budget.
    let named = render_git_review_mode(
        "wi_new_file",
        &json!({}),
        &review(vec![new_file()]),
        1,
        false,
        true,
    );
    assert!(
        named.contains("abbreviated: over the 64 KiB reply budget"),
        "{named}"
    );
    assert!(named.contains("+new line 200"), "{named}");
    assert!(
        !named.contains("more lines of this new file not shown"),
        "{named}"
    );
}

#[test]
fn parity_declared_delivery_uses_move_mode_and_never_dumps_changed_logic() {
    let verification = file(
        "tests/parity_test.rs",
        "@@ -1 +1 @@\n-old\n+PARITY TEST COMPLETE".to_string(),
    );
    let logic = file(
        "src/relocated.rs",
        "@@ -1 +1 @@\n-old\n+MILLION_TOKEN_DIFF_BODY".to_string(),
    );
    let claims = json!({
        "notes": ["Relocation slice with PARITY CENSUS and SHA-pin abcdef"],
        "verified": ["parity census abcdef - passed"]
    });
    let rendered = render_git_review(
        "wi_move",
        &claims,
        &review(vec![verification, logic]),
        30_000,
    );
    assert!(rendered.contains("MOVE MODE: reviewed by parity pin, not by diff"));
    assert!(rendered.contains("PARITY TEST COMPLETE"));
    assert!(rendered.contains("src/relocated.rs  +1/-1"));
    assert!(!rendered.contains("MILLION_TOKEN_DIFF_BODY"));
    assert!(rendered.contains("parity census abcdef - passed"));
}

#[test]
fn relocation_summary_enters_move_mode_only_past_the_diff_token_threshold() {
    // The fallback arm (no parity marker, a relocation summary, a huge diff)
    // was the one arm no fixture exercised: the parity test short-circuits
    // on its marker and the large-body test carries no relocation summary,
    // so the threshold comparison could be inverted unseen.
    let claims = json!({
        "summary": "Physical relocation of the consult domain, byte-identical.",
        "notes": [],
        "verified": []
    });
    let logic = file(
        "src/relocated.rs",
        "@@ -1 +1 @@\n-old\n+RELOCATED_BODY".to_string(),
    );
    let mut large = review(vec![logic.clone()]);
    large.diff_bytes = MOVE_MODE_DIFF_BYTE_THRESHOLD + 1;
    let rendered = render_git_review("wi_big_move", &claims, &large, 30_000);
    assert!(rendered.contains("MOVE MODE: reviewed by parity pin, not by diff"));
    assert!(!rendered.contains("RELOCATED_BODY"));

    let mut small = review(vec![logic]);
    small.diff_bytes = MOVE_MODE_DIFF_BYTE_THRESHOLD;
    let rendered = render_git_review("wi_small_move", &claims, &small, 30_000);
    assert!(!rendered.contains("MOVE MODE"));
    assert!(rendered.contains("RELOCATED_BODY"));
}

#[test]
fn review_package_reads_candidate_and_hunks_from_git_instead_of_worker_file_claims() {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let repo = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-delivery-review-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(repo.join("tests")).unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    };
    git(&["init", "-q"]);
    git(&["config", "user.email", "review@example.invalid"]);
    git(&["config", "user.name", "Review Fixture"]);
    git(&["config", "commit.gpgsign", "false"]);
    std::fs::write(repo.join("tests/compressor.rs"), "assert_eq!(1 + 1, 2);\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "base"]);
    let base = git(&["rev-parse", "HEAD"]);
    std::fs::write(repo.join("tests/compressor.rs"), "assert_eq!(2 + 2, 4);\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "candidate"]);
    let candidate = git(&["rev-parse", "HEAD"]);
    let path = repo.to_string_lossy().into_owned();
    let worktree = linked_review_fixture(&path, base.clone(), "unused-live-worktree-branch");
    let result_text = "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"changed_files\":[\"worker-invented.rs\"],\"notes\":[\"done\"]}</alfonso_background_result>";
    let rendered = render_review_package_with_budget(
        "wi_git_truth",
        Some(result_text),
        Some(&worktree),
        30_000,
    );
    assert!(rendered.contains(&format!("candidate {}", short_sha(&candidate))));
    assert!(rendered.contains("tree clean"));
    assert!(rendered.contains(&format!(
        "base {} (recorded dispatch base; ancestor of delivery)",
        short_sha(&base)
    )));
    assert!(rendered.contains("tests/compressor.rs  +1/-1"));
    assert!(rendered.contains("+assert_eq!(2 + 2, 4);"));
    assert!(!rendered.contains("worker-invented.rs  +"));
    std::fs::remove_dir_all(repo).unwrap();
}

fn large_delivery_fixture() -> (TaskWorktree, String) {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let repo = prefrontal_test_support::scratch_root()
        .join(format!("review-selection-{}-{nonce}", std::process::id()));
    std::fs::create_dir_all(repo.join("research/probe")).unwrap();
    std::fs::create_dir_all(repo.join("tests")).unwrap();
    let path = repo.to_string_lossy().into_owned();
    let git = |args: &[&str]| git_text(&path, args).unwrap();
    git(&["init", "-q"]);
    git(&["config", "user.email", "review@example.invalid"]);
    git(&["config", "user.name", "Review Fixture"]);
    git(&["config", "commit.gpgsign", "false"]);
    git(&["commit", "--allow-empty", "-qm", "base"]);
    let base = git(&["rev-parse", "HEAD"]);
    for index in 0..145 {
        // Four files of ~8.75k rendered tokens each: every one is under the per-file
        // limit, so none is reduced to a stat line, yet together they sum past the
        // emission ceiling and the whole delivery must refuse.
        std::fs::write(
            repo.join(format!("tests/file-{index}.txt")),
            if index < 4 {
                "padding verification evidence\n".repeat(1000)
            } else {
                "small evidence\n".to_string()
            },
        )
        .unwrap();
    }
    git(&["add", "."]);
    git(&["commit", "-qm", "parent evidence"]);
    let midpoint = git(&["rev-parse", "HEAD"]);
    for name in [
        "run.mjs",
        "index.js",
        "gemini.mjs",
        "run-docker.sh",
        "REPORT.md",
    ] {
        std::fs::write(
            repo.join("research/probe").join(name),
            format!("selected {name}\n"),
        )
        .unwrap();
    }
    git(&["add", "."]);
    git(&["commit", "-qm", "probe"]);
    (linked_review_fixture(&path, base, "unused"), midpoint)
}

#[test]
fn large_delivery_file_selection_precedes_ceiling_for_full_and_files() {
    let (worktree, _) = large_delivery_fixture();
    assert!(
        render_review_package("wi_large", None, Some(&worktree)).contains("PACKAGE NOT RENDERED")
    );
    for mode in ["full", "files"] {
        let rendered = render_selected_review_package(
            "wi_large",
            None,
            Some(&worktree),
            &json!({
                "delivery": mode,
                "files": ["research/probe/run.mjs", "index.js", format!("{}/research/probe/gemini.mjs", worktree.path), "run-docker.sh", "REPORT.md"]
            }),
        );
        assert!(rendered.contains("5 files · +5/-0"), "{rendered}");
        assert!(!rendered.contains("PACKAGE NOT RENDERED"));
        assert!(!rendered.contains("tests/file-"));
        for name in [
            "run.mjs",
            "index.js",
            "gemini.mjs",
            "run-docker.sh",
            "REPORT.md",
        ] {
            assert!(rendered.contains(name));
            if mode == "full" {
                assert!(rendered.contains(&format!("+selected {name}")));
            } else {
                assert!(rendered.contains("file list only"), "{rendered}");
                assert!(!rendered.contains("+selected"), "{rendered}");
                assert!(!rendered.contains("@@"), "{rendered}");
            }
        }
    }
    std::fs::remove_dir_all(&worktree.path).unwrap();
}

#[test]
fn explicit_range_renders_only_its_commits_and_refuses_unresolved_endpoints() {
    let (mut worktree, midpoint) = large_delivery_fixture();
    for mode in ["full", "files", "range"] {
        let rendered = render_selected_review_package(
            "wi_range",
            None,
            Some(&worktree),
            &json!({"delivery": mode, "range": format!("{midpoint}..HEAD")}),
        );
        assert!(rendered.contains("5 files · +5/-0"));
        if mode == "files" {
            assert!(rendered.contains("run.mjs"));
            assert!(
                !rendered.contains("+selected run.mjs"),
                "files mode must not contain hunk lines"
            );
        } else {
            assert!(rendered.contains("+selected run.mjs"));
        }
        assert!(!rendered.contains("tests/file-"));
    }
    let rendered = render_selected_review_package(
        "wi_range",
        None,
        Some(&worktree),
        &json!({"range": format!("{}..{midpoint}", worktree.base_sha), "files": ["run.mjs"]}),
    );
    assert!(rendered.contains("missing: run.mjs"));
    assert!(rendered.contains("0 files · +0/-0"));
    for range in ["missing-endpoint..HEAD", "HEAD..missing-endpoint"] {
        let rendered = render_selected_review_package(
            "wi_range",
            None,
            Some(&worktree),
            &json!({"range": range}),
        );
        assert!(rendered.contains("endpoint \"missing-endpoint\" does not resolve"));
        assert!(!rendered.contains("+selected"));
    }
    let triple = render_selected_review_package(
        "wi_range",
        None,
        Some(&worktree),
        &json!({"range": format!("{midpoint}...HEAD")}),
    );
    assert!(triple.contains("5 files · +5/-0"));
    // An empty range says so instead of rendering an empty package plus every worker claim.
    let claims = "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"commit_sha\":\"abc\",\"changed_files\":[\"run.mjs\"],\"verified\":[\"npm test - passed\"],\"notes\":[\"whole delivery note\"]}</alfonso_background_result>";
    for range in ["HEAD..HEAD".to_string(), format!("{midpoint}..{midpoint}")] {
        let empty = render_selected_review_package(
            "wi_range",
            Some(claims),
            Some(&worktree),
            &json!({"delivery": "range", "range": range}),
        );
        assert!(
            empty.starts_with(&format!("DELIVERY wi_range · range {range} has no changes")),
            "{empty}"
        );
        assert!(!empty.contains("WORKER CLAIMS"), "{empty}");
        assert!(!empty.contains("whole delivery note"), "{empty}");
    }
    let repo = worktree.path.clone();
    let candidate = git_text(&worktree.path, &["rev-parse", "HEAD"]).unwrap();
    worktree.path = format!("{}/reclaimed", worktree.repo_root);
    worktree.branch = "missing-branch".into();
    worktree.base_sha = "missing-base".into();
    let reclaimed = render_selected_review_package(
        "wi_range",
        None,
        Some(&worktree),
        &json!({"range": format!("{midpoint}..{candidate}")}),
    );
    assert!(reclaimed.contains("5 files · +5/-0"));
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn delivery_review_refuses_option_looking_ranges_and_recorded_refs_by_name() {
    let (mut worktree, _) = large_delivery_fixture();
    let output = Path::new(&worktree.path).join("injected-output");
    let injected = format!("--output={}", output.display());
    for range in [injected.clone(), "HEAD..-HEAD".into()] {
        let error = git_review_for_range(Some(&worktree), Some(&range)).unwrap_err();
        assert!(error.contains("refused") && error.contains('-'), "{error}");
        assert!(!output.exists());
    }
    worktree.base_sha = injected;
    let error = git_review_for_range(Some(&worktree), None).unwrap_err();
    assert!(error.contains("dispatch base ref refused"), "{error}");
    assert!(!output.exists());
    std::fs::remove_dir_all(worktree.path).unwrap();
}

#[test]
fn oversized_refusal_caps_suggested_invocations_and_each_renders_one_file() {
    let (worktree, _) = large_delivery_fixture();
    let refusal = render_review_package("wi_large", None, Some(&worktree));
    assert!(refusal.contains("PACKAGE NOT RENDERED"));
    let calls = refusal
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect::<Vec<_>>();
    assert_eq!(calls.len(), 15);
    assert!(refusal.contains("and 134 more files"));
    assert!(refusal.contains("1 files under research/probe/ (other)"));
    assert!(refusal.ends_with("Complete inventory (opt-in): work show with delivery: \"files\".\n"));
    for call in calls {
        assert_eq!(call["action"], "show");
        let path = call["paths"][0]
            .as_str()
            .expect("narrowing call needs paths");
        assert!(call.get("files").is_none());
        // The public work tool forwards paths as files to the delivery renderer.
        let params = json!({"delivery": call["delivery"], "range": call["range"], "files": [path]});
        let rendered = render_selected_review_package("wi_large", None, Some(&worktree), &params);
        assert!(!rendered.contains("PACKAGE NOT RENDERED"));
        assert!(rendered.contains("1 files ·"));
        assert!(rendered.contains(path));
        assert!(rendered.contains("    +"));
    }
    std::fs::remove_dir_all(&worktree.path).unwrap();
}

#[test]
fn oversized_research_fallback_size_is_bounded_and_source_first() {
    // Artifact paths arrive before reviewable code, and include vendored
    // auth/config sources that would otherwise match the boundary tier.
    let mut files = (0..28)
        .map(|index| {
            file(
                &format!("research/runs/run_{index}/results.json"),
                String::new(),
            )
        })
        .chain((0..10).map(|index| file(&format!("research/logs/run_{index}.log"), String::new())))
        .chain((0..10).map(|index| {
            file(
                &format!("research/vendor/lib/auth_{index}.js"),
                String::new(),
            )
        }))
        .chain((0..6).map(|index| {
            file(
                &format!("research/archives/run_{index}.tar.gz"),
                String::new(),
            )
        }))
        .chain((0..2).map(|index| {
            file(
                &format!("research/generated/table_{index}.rs"),
                String::new(),
            )
        }))
        .chain([file(
            "npm-shrinkwrap.json",
            format!("@@ -0,0 +1,4000 @@\n{}", "+lock entry\n".repeat(4000)),
        )])
        .collect::<Vec<_>>();
    files.extend((0..4).map(|index| {
        file(
            &format!("tests/review_{index}.rs"),
            format!(
                "@@ -0,0 +1,1000 @@\n{}",
                "+assert_eq!(value, expected);\n".repeat(1000)
            ),
        )
    }));
    for path in ["src/auth.rs", "src/wire.rs", "assets/tool.schema.json"] {
        files.push(file(path, "@@ -1 +1 @@\n-old\n+boundary\n".to_string()));
    }
    files.extend((0..13).map(|index| {
        file(
            &format!("research/probe/source_{index:02}.py"),
            "@@ -1 +1 @@\n-old\n+source\n".to_string(),
        )
    }));
    assert_eq!(files.len(), 77);
    let review = review(files);
    let rendered = render_git_review_mode("wi_research", &json!({}), &review, 30_000, true, false);
    assert!(rendered.contains("PACKAGE NOT RENDERED"));
    // Keep this assertion independent of the renderer's budget constant so
    // a regression to one call per artifact cannot silently raise the bound.
    assert!(
        estimated_tokens(rendered.len()) < 2_000,
        "fallback size: {} tokens",
        estimated_tokens(rendered.len())
    );
    let calls = rendered
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect::<Vec<_>>();
    assert_eq!(calls.len(), 15);
    let expected = [
        "tests/review_0.rs",
        "tests/review_1.rs",
        "tests/review_2.rs",
        "tests/review_3.rs",
        "src/auth.rs",
        "src/wire.rs",
        "assets/tool.schema.json",
        "research/probe/source_00.py",
        "research/probe/source_01.py",
        "research/probe/source_02.py",
        "research/probe/source_03.py",
        "research/probe/source_04.py",
        "research/probe/source_05.py",
        "research/probe/source_06.py",
        "research/probe/source_07.py",
    ];
    for (call, path) in calls.iter().zip(expected) {
        assert_eq!(call["action"], "show");
        assert_eq!(call["delivery"], "full");
        assert_eq!(call["id"], "wi_research");
        assert_eq!(
            call["range"],
            format!("{}..{}", review.base, review.candidate)
        );
        assert_eq!(call["paths"], json!([path]));
    }
    assert!(rendered.contains("and 5 more files"));
    for row in [
            "28 files under research/runs/ (data); narrow with paths: [\"research/runs/\"]",
            "10 files under research/logs/ (log); narrow with paths: [\"research/logs/\"]",
            "10 files under research/vendor/ (vendored); narrow with paths: [\"research/vendor/\"]",
            "6 files under research/archives/ (archive); narrow with paths: [\"research/archives/\"]",
            "2 files under research/generated/ (generated); narrow with paths: [\"research/generated/\"]",
            "1 lockfile",
        ] {
            assert!(rendered.contains(row), "missing rollup {row}: {rendered}");
        }
    assert!(
        rendered.find("source_07.py").unwrap()
            < rendered.find("Artifact/directory rollups").unwrap()
    );
    assert!(
        rendered.ends_with("Complete inventory (opt-in): work show with delivery: \"files\".\n")
    );
}

#[test]
fn small_oversized_source_delivery_lists_all_six_calls() {
    let files = (0..6)
        .map(|index| {
            file(
                &format!("src/source_{index}.rs"),
                format!(
                    "@@ -1,1000 +1,1000 @@\n{}",
                    "+let value = previous + delta;\n".repeat(1000)
                ),
            )
        })
        .collect::<Vec<_>>();
    let rendered =
        render_git_review_mode("wi_six", &json!({}), &review(files), 30_000, true, false);
    assert!(rendered.contains("PACKAGE NOT RENDERED"));
    assert!(estimated_tokens(rendered.len()) < 2_000);
    let calls = rendered
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .collect::<Vec<_>>();
    assert_eq!(calls.len(), 6);
    for (index, call) in calls.iter().enumerate() {
        assert_eq!(call["paths"], json!([format!("src/source_{index}.rs")]));
    }
    assert!(!rendered.contains("more files"));
    assert!(!rendered.contains("Artifact/directory rollups"));
    assert!(
        rendered.ends_with("Complete inventory (opt-in): work show with delivery: \"files\".\n")
    );
}

#[test]
fn oversized_fallback_bounds_long_metadata_paths_and_worker_claims() {
    let long = "long_component".repeat(1000);
    let files = (0..100)
        .map(|index| file(&format!("{long}{index}.rs"), String::new()))
        .chain((0..100).map(|index| file(&format!("{index}/{long}results.json"), String::new())))
        .collect::<Vec<_>>();
    let rendered = render_over_ceiling(
        &long,
        &review(files),
        &format!("{}\n{}", long, "claim\n".repeat(10_000)),
        ReviewOverflow::Rendered(1_000_000),
    );
    assert!(estimated_tokens(rendered.len()) < 2_000);
    assert!(rendered.contains("PACKAGE NOT RENDERED"));
    assert!(rendered.contains("and 100 more files"));
    assert!(rendered.contains("more artifact/directory rows in the inventory"));
    assert!(rendered.contains("worker-claim lines omitted"));
    assert!(
        rendered.ends_with("Complete inventory (opt-in): work show with delivery: \"files\".\n")
    );
}

#[test]
fn file_selection_exact_paths_win_and_ambiguous_suffixes_are_named() {
    let mut exact = review(vec![
        file("one/index.js", "@@ -0,0 +1 @@\n+one".into()),
        file("two/index.js", "@@ -0,0 +1 @@\n+two".into()),
        file("index.js", "@@ -0,0 +1 @@\n+root".into()),
    ]);
    assert!(select_review_files(&mut exact, Some(&vec![json!("index.js")]), None, None).is_empty());
    assert_eq!(exact.files[0].path, "index.js");
    let mut ambiguous = review(vec![
        file("one/index.js", String::new()),
        file("two/index.js", String::new()),
    ]);
    let notices = select_review_files(
        &mut ambiguous,
        Some(&vec![json!("index.js"), json!("missing.js")]),
        None,
        None,
    );
    assert_eq!(
        notices,
        [
            "ambiguous: index.js (one/index.js, two/index.js)",
            "missing: missing.js"
        ]
    );
    assert!(ambiguous.files.is_empty());
}

#[tokio::test]
async fn work_show_selects_carried_ignored_files_without_reporting_them_missing() {
    use crate::task_lifecycle::show_read::{DeliveryRead, ShowReads};

    let repo = budget_fixture_repo("carried-file-selection");
    std::fs::write(Path::new(&repo).join("tracked.rs"), "fn before() {}\n").unwrap();
    let base = budget_fixture_commit(&repo, "base");
    std::fs::write(Path::new(&repo).join("tracked.rs"), "fn after() {}\n").unwrap();
    budget_fixture_commit(&repo, "candidate");
    let worktree = budget_fixture_worktree(&repo, base);

    let directory = ".cortexkit/internal-docs/investigations/cards/";
    let carried = format!("{directory}video-light.png");
    let script = ".cortexkit/scripts/fetch-cards.sh";
    let unselected = ".cortexkit/internal-docs/investigations/other.png";
    let uncarried = ".cortexkit/local-only.png";
    let frozen = json!([
        {"path": carried, "size": 3, "content_base64": "cG5n"},
        {"path": script, "size": 3, "content_base64": "c2gK"},
        {"path": unselected, "size": 3, "content_base64": "cG5n"},
        {"path": uncarried, "size": 3, "uncarried": true}
    ])
    .to_string();
    let mut read = DeliveryRead {
        item_id: "wi_carried".into(),
        background_task_id: "bg_carried".into(),
        result_text: None,
        path_history: DeliveryPathHistory::default(),
        worktree: Some(worktree),
        worktree_reclaimed_at_ms: None,
        params: json!({"delivery": "files", "files": [carried, directory, script, "tracked.rs", "absent.rs", uncarried]}),
        internal_docs_json: frozen,
        settlement_notes: None,
        settled: false,
        terminal: false,
        header: None,
    };
    let worktree = read.worktree.as_ref();
    let inventory = ShowReads::default()
        .inventory(&read, resolve_review_range(worktree, None), None, false)
        .await;
    read.params["delivery"] = json!("full");
    let full = append_internal_docs(
        render_selected_review_package_with_checkout_and_internal_docs(
            &read.item_id,
            None,
            worktree,
            &read.params,
            &read.background_task_id,
            None,
            read.settled,
            &read.internal_docs_json,
            Some(&read.path_history),
            None,
            None,
            None,
            None,
            None,
        ),
        &read.internal_docs_json,
        &read.params,
        None,
    );
    std::fs::remove_dir_all(repo).unwrap();

    for shown in [inventory, full] {
        for path in [carried.as_str(), directory, script] {
            assert!(!shown.contains(&format!("missing: {path}")), "{shown}");
        }
        assert!(
            shown.contains("FILE SELECTION: missing: absent.rs"),
            "{shown}"
        );
        assert!(shown.contains(&format!("missing: {uncarried}")), "{shown}");
        assert!(shown.contains("tracked.rs"), "{shown}");
        assert!(!shown.contains(unselected), "{shown}");
        assert!(
            shown.contains("INTERNAL DOCS (ignored; copied to the main checkout at settle)"),
            "{shown}"
        );
        for path in [carried.as_str(), script] {
            assert_eq!(shown.matches(path).count(), 1, "{shown}");
            assert!(shown.contains(&format!("{path} · 3 bytes")), "{shown}");
        }
    }
}

#[test]
fn directory_file_selection_matches_descendants_not_neighbor_prefixes() {
    let mut selected = review(vec![
        file("research/artifacts/one.json", "@@ -0,0 +1 @@\n+one".into()),
        file(
            "research/artifacts/nested/two.json",
            "@@ -0,0 +1 @@\n+two".into(),
        ),
        file("research/artifacts-other/three.json", String::new()),
        file("research/README.md", String::new()),
    ]);
    let notices = select_review_files(
        &mut selected,
        Some(&vec![
            json!("./research\\artifacts\\"),
            json!("research/artifacts/one.json"),
            json!("missing/"),
        ]),
        None,
        None,
    );
    assert_eq!(notices, ["missing: missing/"]);
    assert_eq!(selected.files.len(), 2);
    assert_eq!(selected.files[0].path, "research/artifacts/one.json");
    assert_eq!(selected.files[1].path, "research/artifacts/nested/two.json");
    assert_eq!((selected.insertions, selected.deletions), (2, 0));
}

#[test]
fn worker_claims_render_confidence_least_confident_and_claimed_no_output() {
    let claims = json!({
        "notes": ["implemented review package"],
        "verified": ["cargo test - passed"],
        "mutation_evidence": [{"control":"glob table", "expected_red":"classification test", "captured_output":""}],
        "confidence": 87,
        "least_confident": [{"path":"src/delivery_review.rs", "hunk_or_symbol":"parse_numstat", "why":"rename grammar"}]
    });
    let rendered = render_worker_claims(&claims);
    let least_confident = rendered.find("least_confident[1]").unwrap();
    let confidence = rendered.find("confidence: 87").unwrap();
    assert!(least_confident < confidence);
    assert!(rendered
        .contains("least_confident[1]: src/delivery_review.rs · parse_numstat · rename grammar"));
    assert!(rendered.contains("captured_output: CLAIMED-NO-OUTPUT"));
    assert!(rendered.contains("disclosed break policy: check whether it invalidates"));
    let legacy = render_worker_claims(&json!({"notes": []}));
    assert!(legacy.contains("confidence: absent"));
    assert!(legacy.contains("least_confident: absent"));
}

#[test]
fn empty_tier_names_every_classification_mechanism() {
    let logic = file(
        "src/logic.rs",
        "@@ -1 +1 @@\n-old logic\n+new logic".to_string(),
    );
    let rendered = render_tier(
        &[logic],
        ReviewTier::Verification,
        TierRenderMode::Full,
        FileLimits::UNNAMED,
    );
    assert_eq!(
            rendered,
            "  none matched (path globs: tests/**, **/tests/**, *.test.*, *.spec.ts, *_test.*, **/__tests__/**, **/*Tests/**, *Tests.swift, *Test.swift, **/test/**, **/src/androidTest/**, *Test.kt, *Test.java, tests.rs, *_tests.rs, ci/gates/**, scripts/census/**, **/fixtures/** · content: 0 hunks inside #[cfg(test)]/#[cfg(any(test,...))] items, 0 hunks adding #[test])"
        );
    assert!(!rendered.lines().any(|line| line.trim() == "none matched"));

    let attribute = file(
        "src/async_check.rs",
        "@@ -1,0 +1,2 @@\n+#[tokio::test]\n+async fn verifies() {}".to_string(),
    );
    let rendered = render_tier(
        &[attribute],
        ReviewTier::Verification,
        TierRenderMode::Full,
        FileLimits::UNNAMED,
    );
    assert!(rendered.contains("#[tokio::test]"));
}

#[test]
fn rust_cfg_test_hunks_split_from_sibling_logic_hunks() {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let repo = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-delivery-review-content-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(repo.join("src")).unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    };
    git(&["init", "-q"]);
    git(&["config", "user.email", "review@example.invalid"]);
    git(&["config", "user.name", "Review Fixture"]);
    git(&["config", "commit.gpgsign", "false"]);
    let base_source = r#"fn production() -> usize {
    1
}

// keep the production and test-only item edits in separate diff hunks



#[cfg(any(test, feature = "fixture"))]
fn state_and_attempt() -> usize {
    7
}




#[cfg(test)]
mod tests {
    const STRING_BRACE: &str = "}";
    /* a comment brace must not close the module: } */
    #[test]
    fn unit_behavior() {
        assert_eq!(1 + 1, 2);
    }
}
"#;
    let candidate_source = base_source
        .replacen("    1\n", "    2\n", 1)
        .replace("    7\n", "    8\n")
        .replace("assert_eq!(1 + 1, 2);", "assert_eq!(2 + 2, 4);");
    std::fs::write(repo.join("src/mixed.rs"), base_source).unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "base"]);
    let base = git(&["rev-parse", "HEAD"]);
    std::fs::write(repo.join("src/mixed.rs"), candidate_source).unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "candidate"]);
    let path = repo.to_string_lossy().into_owned();
    let worktree = linked_review_fixture(&path, base, "unused-live-worktree-branch");
    let rendered =
        render_review_package_with_budget("wi_content_axis", None, Some(&worktree), 30_000);
    let verification = rendered
        .split("[1 VERIFICATION CODE]")
        .nth(1)
        .unwrap()
        .split("[2 TRUST BOUNDARY]")
        .next()
        .unwrap();
    let changed_logic = rendered.split("[3 CHANGED LOGIC]").nth(1).unwrap();
    assert!(verification.contains("+        assert_eq!(2 + 2, 4);"));
    assert!(verification.contains("+    8"));
    assert!(!verification.contains("+    2"));
    assert!(changed_logic.contains("+    2"));
    assert!(!changed_logic.contains("+    8"));
    assert!(!changed_logic.contains("+        assert_eq!(2 + 2, 4);"));
    std::fs::remove_dir_all(repo).unwrap();
}

/// Both directions, because declared paths are not a proven subset of the
/// diff: a worker can declare a file it did not change, and the review base
/// can pull in files it never touched. Reporting only one direction would
/// describe the second case and silently miss the first.
#[test]
fn diff_declaration_divergence_counts_both_directions_and_stays_neutral() {
    let files = vec![
        DiffFile {
            path: "src/worker.rs".to_string(),
            rename_from: None,
            insertions: 10,
            deletions: 1,
            hunks: String::new(),
            cfg_test_regions: vec![],
        },
        DiffFile {
            path: "src/parent_fixture.rs".to_string(),
            rename_from: None,
            insertions: 500,
            deletions: 0,
            hunks: String::new(),
            cfg_test_regions: vec![],
        },
    ];
    let claims = json!({
        "status": "completed",
        "changed_files": ["src/worker.rs", "./src/declared_but_absent.rs"]
    });
    let line = diff_declaration_divergence(&claims, &files).expect("divergence reported");
    assert!(
        line.contains("1 diff-only paths, 1 declaration-only paths"),
        "both directions must be counted: {line}"
    );
    // Neutral: the cause is genuinely unresolved and the header must not
    // pick one. Example filenames may themselves contain words like parent.
    for forbidden in ["parent", "unauthorized", "out-of-fence", "noise"] {
        assert!(
            !line
                .lines()
                .next()
                .unwrap()
                .to_lowercase()
                .contains(forbidden),
            "wording must not attribute a cause ({forbidden}): {line}"
        );
    }
    assert!(
        line.contains("All diff paths retained"),
        "the line must say nothing was filtered: {line}"
    );
}

#[test]
fn report_only_carried_internal_docs_do_not_create_false_coverage_warnings() {
    let declared = [
            ".cortexkit/internal-docs/investigations/ga-packed-dispatch/diagnose-packed-dispatch.ts",
            ".cortexkit/internal-docs/investigations/ga-packed-dispatch/report.json",
            ".cortexkit/internal-docs/investigations/ga-packed-dispatch/report.md",
            ".cortexkit/internal-docs/investigations/ga-packed-dispatch/logs/aft-stream-paths.txt",
            ".cortexkit/internal-docs/investigations/ga-packed-dispatch/logs/ignored-script-sync-failure.stderr.txt",
            ".cortexkit/internal-docs/investigations/ga-packed-dispatch/logs/manifest-selection-failure.stderr.txt",
            ".cortexkit/internal-docs/investigations/ga-packed-dispatch/logs/manifest-selection-failure.stdout.txt",
            ".cortexkit/internal-docs/investigations/ga-packed-dispatch/logs/pack.stdout.receipt.txt",
            ".cortexkit/internal-docs/investigations/ga-packed-dispatch/logs/prepared-worktree-receipt.txt",
            ".cortexkit/internal-docs/investigations/ga-packed-dispatch/logs/repack-diagnostic.stderr.txt",
            ".cortexkit/internal-docs/investigations/ga-packed-dispatch/logs/repack-diagnostic.stdout.txt",
            ".cortexkit/internal-docs/investigations/ga-packed-dispatch/logs/root-build.stderr.txt",
            ".cortexkit/internal-docs/investigations/ga-packed-dispatch/logs/root-build.stdout.txt",
        ]
        .map(str::to_string);
    let docs = declared
        .iter()
        .map(|path| {
            json!({
                "path": path,
                "size": 1,
                "content_base64": "eA==",
                "uncarried": false
            })
        })
        .collect::<Vec<_>>();
    let frozen = serde_json::to_string(&docs).unwrap();

    let repo = budget_fixture_repo("report-only-carried-docs");
    git_text(&repo, &["commit", "--allow-empty", "-qm", "pinned base"]).unwrap();
    let base = git_text(&repo, &["rev-parse", "HEAD"]).unwrap();
    git_text(
        &repo,
        &[
            "commit",
            "--allow-empty",
            "-qm",
            "empty report-only provenance",
        ],
    )
    .unwrap();
    let provenance = git_text(&repo, &["rev-parse", "HEAD"]).unwrap();
    let base_tree = git_text(&repo, &["rev-parse", &format!("{base}^{{tree}}")]).unwrap();
    let provenance_tree =
        git_text(&repo, &["rev-parse", &format!("{provenance}^{{tree}}")]).unwrap();
    assert_eq!(base_tree, provenance_tree);
    let worktree = budget_fixture_worktree(&repo, base);
    let render = |changed_files: &[String], internal_docs_json: &str| {
        let result = format!(
            "<alfonso_background_result>{}</alfonso_background_result>",
            json!({
                "status": "completed",
                "changed_files": changed_files,
                "commit_sha": provenance,
                "verified": ["Report-only delivery; no tracked source was modified."]
            })
        );
        let params = json!({"delivery": "full"});
        let review = render_selected_review_package_with_checkout_and_internal_docs(
            "wi_report_only",
            Some(&result),
            Some(&worktree),
            &params,
            "bg_report_only",
            None,
            false,
            internal_docs_json,
            None,
            None,
            None,
            None,
            None,
            None,
        );
        append_internal_docs(review, internal_docs_json, &params, None)
    };

    let rendered = render(&declared, &frozen);
    assert!(rendered.contains("INTERNAL DOCS (ignored; copied to the main checkout at settle)"));
    assert!(
        !rendered.contains("DIFF/DECLARATION COVERAGE DIFFERS"),
        "the empty-tree report-only delivery has no unexplained Git paths: {rendered}"
    );

    let mut with_unexplained = declared.to_vec();
    with_unexplained.push("src/unexplained.rs".to_string());
    let rendered = render(&with_unexplained, &frozen);
    assert!(
        rendered.contains("0 diff-only paths, 1 declaration-only paths"),
        "an unexplained declaration must still be reported: {rendered}"
    );
    assert!(rendered.contains("src/unexplained.rs"));

    let uncarried_path = ".cortexkit/ignored/notes.txt";
    let mut with_uncarried = declared.to_vec();
    with_uncarried.push(uncarried_path.to_string());
    let mut snapshot = docs;
    snapshot.push(json!({
        "path": uncarried_path,
        "size": 0,
        "uncarried": true
    }));
    let frozen_with_uncarried = serde_json::to_string(&snapshot).unwrap();
    let rendered = render(&with_uncarried, &frozen_with_uncarried);
    assert!(
        rendered.contains(
            "ignored declaration-only paths not carried (will be deleted with the worktree)"
        ),
        "a frozen ignored path that will not be copied remains explained in coverage: {rendered}"
    );
    assert!(rendered.contains(uncarried_path));

    let mut scripts = snapshot;
    scripts.push(json!({
        "path": ".cortexkit/scripts/review-helper.sh",
        "size": 1,
        "content_base64": "eA==",
        "uncarried": false
    }));
    let script_paths =
        std::collections::BTreeSet::from([".cortexkit/scripts/review-helper.sh".to_string()]);
    let script_snapshot = serde_json::to_string(&scripts).unwrap();
    let (carried_paths, _) = frozen_internal_doc_paths(Some(&script_snapshot));
    assert!(carried_paths.is_superset(&script_paths));
    assert!(diff_declaration_divergence_with_internal_docs(
        &json!({"changed_files": [".cortexkit/scripts/review-helper.sh"]}),
        &[],
        Some(&script_snapshot),
    )
    .is_none());
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn coverage_gap_reports_counts_and_at_most_ten_examples_per_side() {
    let files = (0..1253)
        .map(|index| file(&format!("src/diff_{index:04}.rs"), String::new()))
        .collect::<Vec<_>>();
    let declared = (0..12)
        .map(|index| format!("src/declared_{index:02}.rs"))
        .collect::<Vec<_>>();
    let coverage =
        diff_declaration_divergence(&json!({"changed_files": declared}), &files).unwrap();
    assert!(coverage.contains("1253 diff-only paths, 12 declaration-only paths"));
    assert!(coverage.contains("diff-only examples (10 of 1253):"));
    assert!(coverage.contains("declaration-only examples (10 of 12):"));
    assert_eq!(
        coverage
            .lines()
            .filter(|line| line.starts_with("    src/diff_"))
            .count(),
        10
    );
    assert_eq!(
        coverage
            .lines()
            .filter(|line| line.starts_with("    src/declared_"))
            .count(),
        10
    );
    assert!(coverage.contains("src/diff_0000.rs"));
    assert!(coverage.contains("src/diff_0009.rs"));
    assert!(!coverage.contains("src/diff_0010.rs"));
    assert!(!coverage.contains("src/declared_10.rs"));
    assert!(coverage.contains("paths: [\"dir/\"]"));
}

/// Zero divergence does not establish correct attribution - a declaration can
/// be written to match whatever the worker saw, base error included. So the
/// line is absent rather than reassuring, and the base provenance in the
/// header is what stays unconditional.
#[test]
fn matching_paths_report_nothing_rather_than_asserting_the_base_is_right() {
    let files = vec![DiffFile {
        path: "src/worker.rs".to_string(),
        rename_from: None,
        insertions: 10,
        deletions: 1,
        hunks: String::new(),
        cfg_test_regions: vec![],
    }];
    let claims = json!({
        "status": "completed",
        "changed_files": ["src/worker.rs"]
    });
    assert!(diff_declaration_divergence(&claims, &files).is_none());
    // And an undeclared delivery cannot be compared at all.
    let no_claim = json!({ "status": "completed" });
    assert!(diff_declaration_divergence(&no_claim, &files).is_none());
}

/// Tiers 1 and 2 render complete by doctrine and the per-file limit only
/// reduces files that are individually large, so many moderately large
/// verification files can still sum past what one reply carries. The
/// transport would then cut the reply at an arbitrary byte and leave the
/// reviewer unable to tell which files were dropped. Refuse and name them
/// instead.
#[test]
fn a_package_past_the_emission_ceiling_names_its_files_instead_of_being_truncated() {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let repo = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-delivery-review-ceiling-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(&repo).unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    };
    git(&["init", "-q"]);
    git(&["config", "user.email", "review@example.invalid"]);
    git(&["config", "user.name", "Review Fixture"]);
    git(&["config", "commit.gpgsign", "false"]);
    std::fs::write(repo.join("seed.txt"), "seed\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "base"]);
    let base = git(&["rev-parse", "HEAD"]);

    // VERIFICATION-tier files (tests/**), each under the per-file limit so none
    // is reduced to a stat line, that together exceed the ceiling: no tier-3
    // abbreviation can help, and this is the shape the ceiling exists for.
    std::fs::create_dir_all(repo.join("tests")).unwrap();
    for suite in 0..5 {
        let bulk: String = (0..800)
            .map(|line| format!("assert_eq!(suite_{suite}_value_{line}, {line});\n"))
            .collect();
        std::fs::write(repo.join(format!("tests/huge_suite_{suite}.rs")), bulk).unwrap();
    }
    std::fs::write(repo.join("logic.rs"), "changed\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "candidate"]);

    let path = repo.to_string_lossy().into_owned();
    let worktree = linked_review_fixture(&path, base, "unused-live-worktree-branch");

    let rendered = render_review_package_with_budget("wi_ceiling", None, Some(&worktree), 30_000);

    assert!(
        rendered.contains("PACKAGE NOT RENDERED"),
        "a package past the ceiling must refuse: {}",
        &rendered[..rendered.len().min(400)]
    );
    // Refusing is only useful if it says WHAT it refused to render.
    assert!(
        rendered.contains("tests/huge_suite_4.rs"),
        "the refusal must name the verification file it could not carry"
    );
    assert!(
        rendered.contains("logic.rs"),
        "the refusal must name the changed-logic file too"
    );
    assert!(
        rendered
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .any(|call| call["action"] == "show"
                && call["delivery"] == "full"
                && call["range"].is_string()
                && call["paths"].is_array()),
        "the refusal must say how to read the delivery in pieces"
    );
    // The body itself must be gone, not merely prefixed with a warning.
    assert!(
        !rendered.contains("assert_eq!(suite_4_value_799"),
        "the refusal must not carry the body it declined to render"
    );
    assert!(
        rendered.len() <= DELIVERY_REVIEW_BYTE_BUDGET,
        "the refusal itself must fit under the budget: ~{} KiB",
        rendered.len() / 1024
    );
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn uncommitted_header_reports_staged_content_and_disappears_when_clean() {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let repo = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-delivery-review-dirty-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(&repo).unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    };
    git(&["init", "-q"]);
    git(&["config", "user.email", "review@example.invalid"]);
    git(&["config", "user.name", "Review Fixture"]);
    git(&["config", "commit.gpgsign", "false"]);
    std::fs::write(repo.join("logic.rs"), "base\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "base"]);
    let base = git(&["rev-parse", "HEAD"]);
    std::fs::write(repo.join("logic.rs"), "candidate\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "candidate"]);
    let candidate = git(&["rev-parse", "HEAD"]);
    let path = repo.to_string_lossy().into_owned();
    let worktree = linked_review_fixture(&path, base, "unused-live-worktree-branch");

    let clean = render_review_package_with_budget("wi_clean", None, Some(&worktree), 30_000);
    assert!(!clean.contains("UNCOMMITTED WORK IN WORKTREE"));
    assert!(clean.contains("· tree clean"), "{clean}");
    let worker = Path::new(&worktree.path);
    std::fs::write(worker.join("logic.rs"), "staged\n").unwrap();
    git_text(&worktree.path, &["add", "logic.rs"]).unwrap();
    let dirty = render_review_package_with_budget("wi_dirty", None, Some(&worktree), 30_000);
    assert!(dirty.contains(&format!(
            "UNCOMMITTED WORK IN WORKTREE: 1 files (+1/-1) not in candidate {} - prompt the worker to commit before judging the diff",
            short_sha(&candidate)
        )));
    git_text(&worktree.path, &["reset", "--hard", "-q", "HEAD"]).unwrap();
    let restored = render_review_package_with_budget("wi_restored", None, Some(&worktree), 30_000);
    assert!(!restored.contains("UNCOMMITTED WORK IN WORKTREE"));
    // After settlement the worktree is reclaimed; the deletions a show catches mid-reclaim
    // are not worker work and must never ask the reviewer to prompt the worker to commit.
    std::fs::remove_file(worker.join("logic.rs")).unwrap();
    for params in [
        json!({}),
        json!({"range": format!("{}..HEAD", worktree.base_sha)}),
    ] {
        let unsettled =
            render_selected_review_package("wi_reclaim", None, Some(&worktree), &params);
        assert!(
            unsettled.contains("prompt the worker to commit"),
            "{unsettled}"
        );
        let settled = render_settled_review_package("wi_reclaim", None, Some(&worktree), &params);
        assert!(
            !settled.contains("UNCOMMITTED WORK IN WORKTREE"),
            "{settled}"
        );
        assert!(
            !settled.contains("prompt the worker to commit"),
            "{settled}"
        );
        assert!(!settled.contains("tree dirty"), "{settled}");
        assert!(
            settled.contains(
                "tree being reclaimed after settlement (working-tree changes are not worker work)"
            ),
            "{settled}"
        );
        assert!(settled.contains("1 files · +1/-1"), "{settled}");
    }
    git_text(&worktree.path, &["reset", "--hard", "-q", "HEAD"]).unwrap();
    let settled_clean =
        render_settled_review_package("wi_reclaim", None, Some(&worktree), &json!({}));
    assert!(settled_clean.contains("· tree clean"), "{settled_clean}");
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn failure_saved_work_names_only_a_resolvable_ref() {
    let worktree = delivery_history_fixture("failure-saved-ref", "main");
    let tip = commit_worker_change(&worktree);
    let task_id = "bg_failure_saved_ref";
    let task = prefrontal_core::manager::ManagerTaskRecord {
        background_task_id: task_id.into(),
        task_state: Some("error".into()),
        worktree_json: Some(serde_json::to_string(&worktree).unwrap()),
        ..Default::default()
    };
    git_text(&worktree.path, &["checkout", "--detach"]).unwrap();
    git_text(&worktree.repo_root, &["branch", "-D", &worktree.branch]).unwrap();
    assert!(task_record_branch_commits(&task).is_none());
    assert!(execution_failure(&task).unwrap()["branchCommits"].is_null());

    let reference =
        crate::worktree::preserve_reclaimed_delivery(&worktree.repo_root, task_id, &tip).unwrap();
    for checkout_exists in [true, false] {
        if !checkout_exists {
            git_text(&worktree.repo_root, &["worktree", "remove", &worktree.path]).unwrap();
        }
        let failure = execution_failure(&task).unwrap();
        assert_eq!(failure["branchCommits"]["branch"], reference);
        assert_eq!(failure["branchCommits"]["tip"], tip);
        assert_eq!(
            git_text(
                &worktree.repo_root,
                &[
                    "rev-parse",
                    "--verify",
                    failure["branchCommits"]["branch"].as_str().unwrap(),
                ]
            )
            .unwrap(),
            tip
        );
    }
    git_text(&worktree.repo_root, &["update-ref", "-d", &reference]).unwrap();
    assert!(task_record_branch_commits(&task).is_none());
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}

#[test]
fn reclaimed_checkout_header_names_timestamp_branch_sha_and_preserved_ref() {
    let mut worktree = delivery_history_fixture("reclaimed-header", "main");
    let candidate = commit_worker_change(&worktree);
    let task_id = "bg_checkout_reclaimed";
    let reclaimed_ref = crate::worktree::reclaimed_delivery_ref(task_id);
    git_text(
        &worktree.repo_root,
        &["update-ref", &reclaimed_ref, &candidate],
    )
    .unwrap();
    worktree.path = format!("{}/missing-checkout", worktree.repo_root);

    let rendered = render_selected_review_package_with_checkout(
        "wi_reclaimed",
        None,
        Some(&worktree),
        &serde_json::json!({}),
        task_id,
        Some(0),
        false,
    );

    assert!(
            rendered.contains(&format!(
                "checkout reclaimed at 1970-01-01T00:00:00Z; delivery kept on branch worker at {}; review from the branch; preserved ref {reclaimed_ref}",
                short_sha(&candidate),
            )),
            "{rendered}"
        );
    assert!(!rendered.contains("tree clean"), "{rendered}");
    assert!(!rendered.contains("tree dirty"), "{rendered}");
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}

#[test]
fn missing_checkout_without_reclaim_stamp_is_not_reported_clean() {
    let mut worktree = delivery_history_fixture("missing-header", "main");
    let candidate = commit_worker_change(&worktree);
    worktree.path = format!("{}/missing-checkout", worktree.repo_root);

    let rendered = render_selected_review_package_with_checkout(
        "wi_missing",
        None,
        Some(&worktree),
        &serde_json::json!({}),
        "bg_missing_checkout",
        None,
        false,
    );

    assert!(
        rendered.contains(&format!(
            "checkout missing; delivery kept on branch worker at {}; review from the branch",
            short_sha(&candidate),
        )),
        "{rendered}"
    );
    assert!(!rendered.contains("tree clean"), "{rendered}");
    assert!(!rendered.contains("tree dirty"), "{rendered}");
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}

#[test]
fn reclaimed_missing_branch_files_mode_omits_worktree_commands() {
    let worktree = delivery_history_fixture("reclaimed-omit", "main");
    let _candidate = commit_worker_change(&worktree);
    let worktree_path = worktree.path.clone();
    git_text(&worktree.repo_root, &["worktree", "remove", &worktree_path]).unwrap();
    git_text(&worktree.repo_root, &["branch", "-D", "worker"]).unwrap();
    let rendered = render_selected_review_package(
        "wi_reclaimed_omit",
        None,
        Some(&worktree),
        &json!({"delivery": "files"}),
    );
    assert!(
        !rendered.contains(&format!("git -C '{}'", worktree_path)),
        "{rendered}"
    );
    assert!(!rendered.contains("fatal"), "{rendered}");
    assert!(!rendered.contains("Needed a single revision"), "{rendered}");
    assert!(
        rendered.contains("the worktree was reclaimed"),
        "{rendered}"
    );
    assert!(rendered.contains("no longer exists"), "{rendered}");
    let whole = render_review_package("wi_reclaimed_omit", None, Some(&worktree));
    assert!(!whole.contains("fatal"), "{whole}");
    assert!(!whole.contains("Needed a single revision"), "{whole}");
    assert!(whole.contains("the worktree was reclaimed"), "{whole}");
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}

#[test]
fn reclaimed_files_mode_names_accepted_ref() {
    let worktree = delivery_history_fixture("reclaimed-accepted", "main");
    let candidate = commit_worker_change(&worktree);
    let task_id = "bg_reclaimed_accepted_show";
    let accepted = crate::worktree::accepted_delivery_ref(task_id);
    git_text(&worktree.repo_root, &["update-ref", &accepted, &candidate]).unwrap();
    git_text(&worktree.repo_root, &["worktree", "remove", &worktree.path]).unwrap();
    git_text(&worktree.repo_root, &["branch", "-D", "worker"]).unwrap();
    let rendered = render_selected_review_package_with_checkout(
        "wi_reclaimed_accepted",
        None,
        Some(&worktree),
        &json!({"delivery": "files"}),
        task_id,
        Some(0),
        false,
    );
    assert!(
        !rendered.contains(&format!("git -C '{}'", worktree.path)),
        "{rendered}"
    );
    assert!(!rendered.contains("fatal"), "{rendered}");
    assert!(rendered.contains(&accepted), "{rendered}");
    assert!(
        rendered.contains("the worktree was reclaimed"),
        "{rendered}"
    );
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}

#[test]
fn live_worktree_keeps_recovery_commands() {
    let worktree = delivery_history_fixture("live-commands", "main");
    let _candidate = commit_worker_change(&worktree);
    let rendered = render_selected_review_package(
        "wi_live_commands",
        None,
        Some(&worktree),
        &json!({"delivery": "files", "range": "missing-endpoint..HEAD"}),
    );
    assert!(
        rendered.contains(&format!("git -C '{}'", worktree.path)),
        "{rendered}"
    );
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}
#[test]
fn stray_dirty_paths_render_alongside_uncommitted_work_in_the_show_header() {
    let claims = json!({
        "status": "completed",
        "stray_dirty_paths": ["ARCHITECTURE.md", "STRUCTURE.md"]
    });
    assert_eq!(
        stray_dirty_paths_claim(&claims).as_deref(),
        Some("ARCHITECTURE.md, STRUCTURE.md")
    );
    let result = format!(
        "<alfonso_background_result>{}</alfonso_background_result>",
        claims
    );
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let repo = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-delivery-review-stray-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(&repo).unwrap();
    let git = |args: &[&str]| {
        let output = Command::new("git")
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(output.status.success());
        String::from_utf8_lossy(&output.stdout).trim().to_string()
    };
    git(&["init", "-q"]);
    git(&["config", "user.email", "review@example.invalid"]);
    git(&["config", "user.name", "Review Fixture"]);
    git(&["config", "commit.gpgsign", "false"]);
    std::fs::write(repo.join("logic.rs"), "base\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "base"]);
    let base = git(&["rev-parse", "HEAD"]);
    std::fs::write(repo.join("logic.rs"), "candidate\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "candidate"]);
    let path = repo.to_string_lossy().into_owned();
    let worktree = linked_review_fixture(&path, base, "unused");
    let rendered =
        render_review_package_with_budget("wi_stray", Some(&result), Some(&worktree), 30_000);
    assert!(
            rendered.contains(
                "STRAY DIRTY PATHS: ARCHITECTURE.md, STRUCTURE.md - not in declared changed_files; harvest proceeded with this caveat"
            ),
            "dropping the stray-dirty header line reddens work(show) review of a harvested leftover"
        );
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn settlement_view_carries_accepted_provenance_and_optional_ref() {
    for (integrated, left_out, accepted_ref, policy) in [
        (true, vec![], None, "integrated"),
        (
            true,
            vec!["omitted.rs"],
            Some("refs/alfonso/accepted/bg_settled"),
            "partial",
        ),
        (
            false,
            vec![],
            Some("refs/alfonso/accepted/bg_settled"),
            "accept_unintegrated",
        ),
    ] {
        let outcome = serde_json::from_value(json!({
            "operationId": "wso_settled", "outcome": "settled", "phase": "p2", "newStateVersion": 2,
            "resolvedMergedRef": "integration-commit", "provenanceRef": "accepted-delivery-commit",
            "affectedItemIds": ["wi_settled"], "integrated": integrated,
            "acceptedRef": accepted_ref, "leftOut": left_out
        }))
        .unwrap();
        let view = settled_delivery_view(&outcome, Some(0), Some(65), None, false);
        assert_eq!(view["provenanceRef"], "accepted-delivery-commit");
        assert_eq!(view["settledDelivery"], "accepted-delivery-commit");
        assert_eq!(view["acceptedRef"], json!(accepted_ref));
        assert_eq!(view["policy"], policy);
    }
}

#[test]
fn stored_inline_bun_failures_match_the_full_expected_names() {
    let claims: Value = serde_json::from_str(include_str!(
            "../../../prefrontal-core-module/tests/fixtures/delivery-review/prairie-mutation-evidence.json"
        ))
        .unwrap();
    for entry in claims["mutation_evidence"].as_array().unwrap() {
        let output = entry["captured_output"].as_str().unwrap();
        let expected = entry["expected_red"].as_str().unwrap();
        assert!(expected_test_failed(output, expected), "{output}");
        assert_eq!(
            named_test_lines(output).failed_names().collect::<Vec<_>>(),
            [expected]
        );
    }
    let rendered = render_worker_claims(&claims);
    assert!(
        !rendered.contains("expected test name not found"),
        "{rendered}"
    );
    assert!(
        !rendered.contains("expected test failure not found"),
        "{rendered}"
    );
    assert!(!rendered.contains("INVALID MUTATION"), "{rendered}");
}

#[test]
fn piped_runner_detection_respects_shell_words_and_top_level_operators() {
    for command in [
            "bun test -t 'observation fences .*|crash-forward'; exit code 0",
            "cargo nextest run -E 'test(/one/) | test(/two/)' - passed",
            "cargo nextest run -E \"test(/one/) | test(/two/)\" - passed",
            "bun test -t one\\|two - passed",
            "bun test -t \"one\\\"|two\" - passed",
            "bun test -t 'one\\|two' - passed",
            "cargo test || echo 'status 0'",
            "cargo test||true; exit code 0",
            "out=$(cargo test | grep failed); code=$?; exit code $code",
            "echo $(printf '%s' \"$(cargo test | grep failed)\"); exit code 0",
            "echo `cargo test | grep failed`; exit code 0",
            "(cargo test | grep failed); exit code 0",
            "python3 <<'PY'\nsubprocess.run(['bun', 'test', '-t', 'one|two'])\n# cargo test | grep; passed\nPY\nexit code 0",
            "bash <<-EOF\n\tcargo test | grep; passed\n\tEOF\nexit code 0",
            "python3 <<A <<'B'\ncargo test | grep; passed\nA\nbun test | grep; passed\nB\nexit code 0",
            "cargo test # | grep; passed",
            "echo 'cargo test' | grep; exit code 0",
        ] {
            assert!(!piped_exit_unsound(command), "false pipeline: {command}");
        }
    for command in [
        "cargo test | grep failure; exit code 0",
        "cargo test|grep failure; exit code 0",
        "env CARGO_TERM_COLOR=never cargo test -t 'one|two' | grep; exit code 0",
        "bun test -t \"one|two\" |& grep; passed",
        "echo $(printf '%s' 'nested | value'); cargo test | grep; exit code 0",
        "python3 <<'PY' | grep failure; exit code 0\nprint('one|two')\nPY",
        "cat <<EOF\ncargo test | grep; passed\nEOF\ncargo test | grep; exit code 0",
        "cat <<< 'cargo test | grep'; cargo test | grep; passed",
    ] {
        assert!(piped_exit_unsound(command), "missed pipeline: {command}");
    }
}

#[test]
fn bun_failure_names_are_literal_and_not_neighbor_prefixes() {
    let expected = "accepts [a-z]+ (one|two)? > literal.* $value: exactly";
    for output in [
        format!("(fail) {expected} [0.10ms]"),
        format!("(fail) describe > {expected} [0.10ms]"),
        format!("Expected false, Received true. (fail) describe > {expected}. 0 pass, 1 fail"),
    ] {
        assert!(expected_test_failed(&output, expected), "{output}");
        assert!(
            !expected_test_failed(&output, "literal.* $value"),
            "{output}"
        );
    }
    for output in [
        format!("(fail) {expected} neighbor [0.10ms]"),
        format!("(fail) describe > {expected} neighbor. 0 pass, 1 fail"),
        format!("(pass) describe > {expected} [0.10ms]"),
    ] {
        assert!(!expected_test_failed(&output, expected), "{output}");
    }
    assert!(expected_test_failed("(fail) describe > name.", "name."));
    assert!(!expected_test_failed("(fail) describe > name.", "name"));
}

#[test]
fn named_red_tests_match_runner_formats_and_module_suffixes() {
    let applied = "src/classifier.rs | 2 +-; git diff --stat against index: non-empty during mutation; git diff --stat against index empty after restore";
    for (expected, output) in [
            ("expected_test", "FAIL [   0.010s] core_module tests::expected_test"),
            ("tests::expected_test", "FAIL [   0.010s] (14/86) core_module tests::expected_test"),
            ("expected_test", "test tests::expected_test ... FAILED"),
            ("test_old_garden_beds_are_absent", "test_old_garden_beds_are_absent ... FAIL; test_garden_reload_does_not_add_planned_beds ... ok"),
            ("expected_test", "(fail) expected_test [0.10ms]"),
            (
                "leaves saved garden notes and plant photos untouched before title or color handling",
                "(fail) hook bodies > leaves saved garden notes and plant photos untouched before title or color handling [4.23ms]",
            ),
            (
                "hook bodies > leaves saved garden notes and plant photos untouched before title or color handling",
                "(fail) hook bodies > leaves saved garden notes and plant photos untouched before title or color handling [4.23ms]",
            ),
            (
                "tests::path::expected_test",
                "FAIL [ t ] (14/86) crate::binary tests::path::expected_test",
            ),
            (
                "path::expected_test",
                "TIMEOUT [ t ] (14/86) crate::binary tests::path::expected_test",
            ),
            ("tests::path::expected_test", "test tests::path::expected_test ... FAILED"),
            ("expected_test", "FAIL expected_test"),
            ("tests::expected_test", "FAIL expected_test"),
            ("cli.prewrite_stale", "PASS cli.current_positive; PASS cli.current_named_negative; FAIL cli.prewrite_stale: expected CLI exit 2, got 0; COMMAND garden-runtime: exit 1; PASS runtime.garden.imports; 1 assertions, 0 failed."),
            ("expected_test", "tests::expected_test --- FAILED"),
            ("expected_test", "runner summary: FAILED to reproduce expected_test"),
        ] {
            let rendered = render_worker_claims(&json!({
                "mutation_evidence": [{
                    "control": "disable classifier", "expected_red": expected,
                    "captured_output": output, "applied_evidence": applied
                }]
            }));
            assert!(rendered.contains("outcome: reddened (inferred)"), "{rendered}");
            assert!(!rendered.contains("expected test name not found"), "{rendered}");
            assert!(!rendered.contains("expected test failure not found"), "{rendered}");
            assert!(!rendered.contains("INVALID MUTATION"), "{rendered}");
        }
}

#[test]
fn failure_name_fallback_requires_a_failure_line_and_does_not_override_parsed_names() {
    for (expected, output) in [
        ("expected_test", "(pass) suite > expected_test [4.23ms]"),
        ("expected_test", "test another_test ... FAILED"),
    ] {
        assert!(!expected_test_failed(output, expected), "{output}");
        let rendered = render_worker_claims(&json!({
            "mutation_evidence": [{
                "control": "disable classifier", "expected_red": expected,
                "captured_output": output,
                "applied_evidence": "src/classifier.rs | 2 +-; git diff --stat against index: non-empty during mutation; git diff --stat against index empty after restore"
            }]
        }));
        assert!(
            !rendered.contains("outcome: reddened (inferred)"),
            "{rendered}"
        );
        assert!(
            rendered.contains("expected test failure not found in captured output")
                || rendered.contains("expected test name not found in captured output"),
            "{rendered}"
        );
    }
    for output in [
        "runner summary: FAILED to reproduce expected_test",
        "failure transcript FAIL: expected_test was recorded",
        "failure transcript FAILED: expected_test was recorded",
        "failure transcript (fail): expected_test was recorded",
    ] {
        assert!(expected_test_failed(output, "expected_test"), "{output}");
    }
}

#[test]
fn unknown_output_format_reports_unrecognized_placeholder() {
    let output = "output mentions expected_test without a failure";
    assert!(!expected_test_failed(output, "expected_test"));
    assert!(named_test_lines(output).names.is_empty());
    let rendered = render_worker_claims(&json!({
        "mutation_evidence": [{
            "control": "disable classifier", "expected_red": "expected_test",
            "captured_output": output,
            "applied_evidence": "src/classifier.rs | 2 +-; git diff --stat against index: non-empty during mutation; git diff --stat against index empty after restore"
        }]
    }));
    assert!(
        rendered.contains("unrecognized test output format"),
        "{rendered}"
    );
    assert!(
        !rendered.contains("expected test name not found in captured output"),
        "{rendered}"
    );
    assert!(
        !rendered.contains("expected test failure not found in captured output"),
        "{rendered}"
    );
}

#[test]
fn shell_script_evidence_is_unreadable_despite_a_parsed_status_line() {
    let diagnostic = "REFUSING HELPER: …/pim [arm64] Info.plist: NSContactsUsageDescription must \
                      match approved wording 'Browser and Computer Use reads contacts in the \
                      groups or accounts you choose for your Alfonsos.' (exit 1)";
    let mixed = format!("PASS bundle.signature\n{diagnostic}");
    assert_eq!(
        named_test_lines(&mixed).names,
        [("bundle.signature".to_owned(), false)]
    );
    for output in [mixed.as_str(), diagnostic] {
        let (rendered, summary) = render_worker_claims_at(
            &json!({"mutation_evidence": [{
                "expected_red": "bash scripts/release/check-helper-image.test.sh (initial signed PIM Info.plist check)",
                "captured_output": output, "outcome": "reddened",
                "applied_evidence": "src/helper.rs | 2 +-"
            }]}),
            None,
            None,
        );
        assert!(
            rendered.contains("output format not readable"),
            "{rendered}"
        );
        assert!(rendered.contains("PASS/FAIL/TIMEOUT <name>"), "{rendered}");
        assert!(rendered.contains("Bun (pass)/(fail) <name>"), "{rendered}");
        assert!(
            !rendered.contains("expected test name not found"),
            "{rendered}"
        );
        assert_eq!(
            (summary.controls, summary.reddened, summary.unverified),
            (1, 0, 1)
        );
    }
}

#[test]
fn readable_test_output_still_reports_an_absent_name() {
    for (expected, output) in [
        (
            "tests::contacts_usage_description",
            "test tests::signature ... FAILED",
        ),
        (
            "Suite/testContacts",
            "Test Case '-[Suite testSignature]' failed.",
        ),
        ("check-helper", "(fail) other-helper"),
    ] {
        let rendered = render_worker_claims(&json!({"mutation_evidence": [{
            "expected_red": expected, "captured_output": output, "outcome": "reddened",
            "applied_evidence": "src/helper.rs | 2 +-"
        }]}));
        assert!(
            rendered.contains("expected test name not found in captured output"),
            "{rendered}"
        );
        assert!(
            !rendered.contains("output format not readable"),
            "{rendered}"
        );
    }
}

#[test]
fn failure_prose_does_not_verify_an_unmatched_script_or_command() {
    for expected in [
        "check-helper.sh",
        "scripts/check-helper",
        "make check-helper",
        "check-helper --strict",
    ] {
        let output = format!("PASS bundle.signature\nFAILED: {expected} (exit 1)");
        let (rendered, summary) = render_worker_claims_at(
            &json!({"mutation_evidence": [{
                "expected_red": expected, "captured_output": output, "outcome": "reddened",
                "applied_evidence": "src/helper.rs | 2 +-"
            }]}),
            None,
            None,
        );
        assert!(
            rendered.contains("output format not readable"),
            "{rendered}"
        );
        assert_eq!((summary.reddened, summary.unverified), (0, 1), "{rendered}");
    }
}

#[test]
fn parsed_test_name_can_look_like_a_script_path() {
    let (rendered, summary) = render_worker_claims_at(
        &json!({"mutation_evidence": [{
            "expected_red": "scripts/check-helper.sh",
            "captured_output": "(fail) scripts/check-helper.sh",
            "outcome": "reddened",
            "applied_evidence": "src/helper.rs | 2 +-"
        }]}),
        None,
        None,
    );
    assert!(
        !rendered.contains("output format not readable"),
        "{rendered}"
    );
    assert_eq!((summary.reddened, summary.unverified), (1, 0), "{rendered}");
}

#[test]
fn different_red_test_names_are_not_substring_matches() {
    for (expected, output) in [
        (
            "tests::expected_test",
            "FAIL [   0.010s] core_module tests::different_test",
        ),
        ("tests::expected_test", "(fail) expected_test_neighbor"),
        ("tests::expected_test", "test not_expected_test ... FAIL"),
        ("tests::expected_test", "FAIL other::expected_test"),
        ("expected_test", "not_expected_test ... FAIL"),
        ("expected_test", "(fail) expected_test_neighbor"),
        (
            "expected_test",
            "FAIL [ 0.01s] core tests::expected_test_neighbor",
        ),
        ("tests::expected", "FAIL tests::expected_test"),
    ] {
        let rendered = render_worker_claims(&json!({
            "mutation_evidence": [{
                "control": "disable classifier", "expected_red": expected,
                "captured_output": output, "outcome": "reddened"
            }]
        }));
        assert!(
            rendered.contains("expected test name not found in captured output"),
            "{rendered}"
        );
        assert!(
            !rendered.contains("RED BUT NOT THE NAMED TEST"),
            "{rendered}"
        );
    }
}

#[test]
fn mutation_labels_describe_missing_structured_facts_not_absent_proof() {
    // Unreadable evidence gets format guidance, not the mark for absent proof.
    for applied in [
        "git diff --stat against index: non-empty during mutation",
        "src/classifier.rs",
    ] {
        let rendered = render_worker_claims(&json!({
            "mutation_evidence": [{
                "control": "disable classifier", "expected_red": "cli.prewrite_stale",
                "captured_output": "FAIL cli.prewrite_stale: expected CLI exit 2, got 0",
                "applied_evidence": applied, "outcome": "reddened"
            }]
        }));
        assert!(
            rendered.contains("applied evidence doesn't name a delivered file and line as `<path>:<line>` or `<path>:<line>: <code>`"),
            "{rendered}"
        );
        assert!(
            !rendered.contains("no mutation-applied evidence"),
            "{rendered}"
        );
        assert!(!rendered.contains("restore not recorded"), "{rendered}");
        assert!(!rendered.contains("UNPROVEN"), "{rendered}");
        assert!(
            !rendered.contains("RED BUT NOT THE NAMED TEST"),
            "{rendered}"
        );
        assert!(
            !rendered.contains("expected test name not found"),
            "{rendered}"
        );
    }
    let passed = render_worker_claims(&json!({
        "mutation_evidence": [{
            "expected_red": "expected_test", "captured_output": "test expected_test ... ok",
            "outcome": "reddened"
        }]
    }));
    assert!(
        passed.contains("expected test failure not found in captured output"),
        "{passed}"
    );
    assert!(!passed.contains("expected test name not found"), "{passed}");
}

#[test]
fn worker_claims_omit_unreported_mutation_evidence() {
    for claims in [
        json!({}),
        json!({"mutation_evidence": []}),
        json!({"mutationEvidence": []}),
    ] {
        let rendered = render_worker_claims(&claims);
        assert!(!rendered.contains("mutation_evidence"), "{rendered}");
        assert!(!rendered.contains("MUTATION"), "{rendered}");
    }
}

#[test]
fn skipped_mutation_verification_does_not_claim_evidence() {
    let specimen = "skipped: worker lint/build/print/mutation reruns were explicitly left out; the head's own garden checklist supplies verification.";
    let rendered = render_worker_claims(&json!({"verified": [specimen]}));
    assert!(
        rendered.contains(&format!("verified[1]: {specimen}")),
        "{rendered}"
    );
    assert!(
        !rendered.contains("MUTATION CLAIM WITHOUT EVIDENCE"),
        "{rendered}"
    );

    let research = "Invoked the unmodified `gardenDelayedWateringMutation` on the printed planner — returned `Error: Missing or ambiguous actual watering-time label`; a separate search of the source found 2 candidates, including the default-bed `gardenHelpers` watering and a separate `createGardenTimer` watering.";
    let rendered = render_worker_claims(&json!({"verified": [research]}));
    assert!(
        rendered.contains(&format!("verified[1]: {research}")),
        "{rendered}"
    );
    assert!(
        !rendered.contains("MUTATION CLAIM WITHOUT EVIDENCE"),
        "a research report about a helper is not a claim that a mutant was run: {rendered}"
    );
}

#[test]
fn current_form_applied_evidence_must_name_a_file_of_the_delivered_commit() {
    let dir = prefrontal_test_support::ScratchDir::new("applied-evidence-path");
    let checkout = dir.path().join("checkout with spaces");
    let repo = checkout.to_str().unwrap();
    let source = checkout.join("src").join("classifier.rs");
    std::fs::create_dir_all(source.parent().unwrap()).unwrap();
    let git = |args: &[&str]| {
        let status = std::process::Command::new("git")
            .current_dir(repo)
            .args(args)
            .status()
            .unwrap();
        assert!(status.success(), "git {args:?}");
    };
    git(&["init", "-q"]);
    std::fs::write(&source, "fn classify() {}\n").unwrap();
    git(&["add", "src/classifier.rs"]);
    git(&[
        "-c",
        "user.name=t",
        "-c",
        "user.email=t@example.org",
        "commit",
        "-qm",
        "base",
    ]);
    let head = git_text(repo, &["rev-parse", "HEAD"]).unwrap();
    let printed = |path: &str| format!("{path}: fn classify() {{ return; }} // NON-VACUITY BREAK");
    let mut committed = MutationPaths::new(Some(repo), Some(&head));
    assert!(committed.recorded(&printed("src/classifier.rs")));
    assert!(committed.recorded("src/classifier.rs:1: fn classify() { return; }"));
    assert!(committed.recorded(&printed(&format!("{repo}/src/classifier.rs"))));
    assert!(committed.recorded(&printed(source.to_str().unwrap())));
    assert!(committed.recorded(&printed(source.canonicalize().unwrap().to_str().unwrap())));
    assert!(!committed.recorded(&printed("src/missing.rs")));
    let mut live = MutationPaths::new(Some(repo), None);
    assert!(live.recorded(&printed("src/classifier.rs")));
    assert!(live.recorded(&printed(source.to_str().unwrap())));
    assert!(!live.recorded(&printed("src/missing.rs")));

    let untracked = source.with_file_name("untracked.rs");
    std::fs::write(&untracked, "fn untracked() {}\n").unwrap();
    assert!(live.recorded(&printed(untracked.to_str().unwrap())));
    assert!(!committed.recorded(&printed(untracked.to_str().unwrap())));
    let outside = dir.path().join("checkout with spaces-other").join("src");
    std::fs::create_dir_all(&outside).unwrap();
    let outside_source = outside.join("classifier.rs");
    std::fs::write(&outside_source, "fn outside() {}\n").unwrap();
    for rejected in [
        printed(outside_source.to_str().unwrap()),
        printed(&format!("{repo}/src/../src/classifier.rs")),
        format!("{}:1: fn classify() {{ return; }}", source.display()),
    ] {
        assert!(!live.recorded(&rejected), "{rejected}");
        assert!(!committed.recorded(&rejected), "{rejected}");
    }

    let source_dir = source.parent().unwrap();
    std::fs::remove_dir_all(source_dir).unwrap();
    assert!(committed.recorded(&printed(source.to_str().unwrap())));
    assert!(!live.recorded(&printed(source.to_str().unwrap())));

    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside, source_dir).unwrap();
    #[cfg(windows)]
    {
        let output = std::process::Command::new("cmd.exe")
            .args(["/D", "/C", "mklink", "/J"])
            .arg(source_dir)
            .arg(&outside)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    assert!(
        source.is_file(),
        "the link leads to a real file outside the checkout"
    );
    assert!(!live.recorded(&printed(source.to_str().unwrap())));
    assert!(!committed.recorded(&printed(source.to_str().unwrap())));

    // The older index-diff pair still counts wherever it is checked.
    assert!(committed.recorded(
            "git diff --stat against index: non-empty during mutation; git diff --stat against index empty after restore",
        ));
}

#[test]
fn mutation_claims_and_evidence_verdicts_are_pinned() {
    let unsupported = render_worker_claims(&json!({
        "verified": ["mutation checks - passed"]
    }));
    assert!(unsupported
        .contains("verified[1]: mutation checks - passed · MUTATION CLAIM WITHOUT EVIDENCE"));

    let applied = "mutating the matcher reddened matcher_rejects_a_bad_path";
    let unsupported = render_worker_claims(&json!({"verified": [applied]}));
    assert!(
        unsupported.contains("MUTATION CLAIM WITHOUT EVIDENCE"),
        "an explicit unsupported mutation claim must remain visible: {unsupported}"
    );

    let positive_break = "verified: break turned classifier red";
    let without_evidence = render_worker_claims(&json!({"verified": [positive_break]}));
    assert!(without_evidence.contains("MUTATION CLAIM WITHOUT EVIDENCE"));
    let with_evidence = render_worker_claims(&json!({
        "verified": [positive_break],
        "mutation_evidence": [{
            "control": "disable classifier",
            "expected_red": "classifier_contract",
            "captured_output": "test classifier_contract ... FAILED",
            "applied_evidence": "src/classifier.rs | 2 +-",
            "outcome": "reddened"
        }]
    }));
    assert!(
        !with_evidence.contains("MUTATION CLAIM WITHOUT EVIDENCE"),
        "{with_evidence}"
    );

    let red_output = "running 1 test\ntest expected_test ... FAILED\ntest result: FAILED. 0 passed; 1 failed; 0 ignored";
    let half = render_worker_claims(&json!({
        "mutation_evidence": [{
            "control": "disable classifier",
            "expected_red": "expected_test",
            "captured_output": red_output,
            "outcome": "reddened"
        }]
    }));
    assert!(half.contains("HALF-PROVEN: no mutation-applied evidence"));

    let applied = "src/classifier.rs | 2 +-; git diff --stat against index: non-empty during mutation; git diff --stat against index empty after restore";
    let wrong_test = render_worker_claims(&json!({
        "mutation_evidence": [{
            "control": "disable classifier",
            "expected_red": "expected_test",
            "captured_output": "running 1 test\ntest different_test ... FAILED\ntest result: FAILED. 0 passed; 1 failed; 0 ignored",
            "applied_evidence": applied,
            "outcome": "reddened"
        }]
    }));
    assert!(wrong_test.contains("expected test name not found in captured output"));

    let collateral = render_worker_claims(&json!({
        "mutation_evidence": [{
            "control": "disable classifier",
            "expected_red": "expected_test",
            "captured_output": "running 2 tests\ntest expected_test ... FAILED\ntest bookkeeping_test ... FAILED\ntest result: FAILED. 0 passed; 2 failed; 0 ignored",
            "applied_evidence": applied,
            "outcome": "reddened"
        }]
    }));
    assert!(collateral.contains("INVALID MUTATION: collateral failures, re-run with a mutation that perturbs only the property under test"));
    assert!(!collateral.contains("COLLATERAL RED"));

    let zero_match = render_worker_claims(&json!({
        "mutation_evidence": [{
            "control": "disable classifier",
            "expected_red": "expected_test",
            "captured_output": "running 0 tests\ntest result: ok. 0 passed; 0 failed; 0 ignored",
            "applied_evidence": applied
        }]
    }));
    assert!(zero_match.contains("FILTER MATCHED NOTHING"));
    assert!(zero_match.contains("UNSTATED OUTCOME"));

    let complete = render_worker_claims(&json!({
        "mutation_evidence": [{
            "control": "disable classifier",
            "expected_red": "expected_test",
            "captured_output": red_output,
            "applied_evidence": applied
        }]
    }));
    assert!(complete.contains("outcome: reddened (inferred)"));
    for mark in [
        "HALF-PROVEN",
        "expected test name not found in captured output",
        "INVALID MUTATION",
        "FILTER MATCHED NOTHING",
        "applied evidence doesn't name a delivered file",
        "UNSTATED OUTCOME",
    ] {
        assert!(!complete.contains(mark), "unexpected mark: {mark}");
    }
    // The current form: the mutated path and the mutated line as the run printed it.
    let printed = "src/classifier.rs: if !classified { return Ok(()); } // NON-VACUITY BREAK";
    let current = render_worker_claims(&json!({
        "mutation_evidence": [{
            "control": "disable classifier",
            "expected_red": "expected_test",
            "captured_output": red_output,
            "applied_evidence": printed,
            "outcome": "reddened"
        }]
    }));
    assert!(current.contains("outcome: reddened"), "{current}");
    for mark in [
        "HALF-PROVEN",
        "applied evidence doesn't name a delivered file",
        "restore not recorded",
    ] {
        assert!(!current.contains(mark), "unexpected mark {mark}: {current}");
    }

    let restore_missing = render_worker_claims(&json!({
        "mutation_evidence": [{
            "control": "disable classifier",
            "expected_red": "expected_test",
            "captured_output": red_output,
            "applied_evidence": "git diff --stat against index: non-empty during mutation",
            "outcome": "reddened"
        }]
    }));
    assert!(restore_missing.contains("applied evidence doesn't name a delivered file"));
    assert!(!restore_missing.contains("UNPROVEN"));

    for (outcome, rendered_outcome) in [
        (
            "undefended",
            "UNDEFENDED: mutation applied, nothing reddened",
        ),
        ("not_reached", "INCONCLUSIVE: mutation not reached"),
        ("hung", "INCONCLUSIVE: suite hung"),
    ] {
        let rendered = render_worker_claims(&json!({
            "mutation_evidence": [{
                "control": "disable classifier",
                "expected_red": "expected_test",
                "captured_output": "",
                "applied_evidence": applied,
                "outcome": outcome
            }]
        }));
        assert!(rendered.contains(rendered_outcome));
        if outcome == "undefended" {
            assert!(rendered.contains("UNFALSIFIED: no reddened control reached src/classifier.rs"));
        }
    }
    let falsified_instrument = render_worker_claims(&json!({
        "mutation_evidence": [
            {
                "control": "disable classifier",
                "expected_red": "expected_test",
                "captured_output": red_output,
                "applied_evidence": applied,
                "outcome": "reddened"
            },
            {
                "control": "remove adjacent guard",
                "expected_red": "adjacent_test",
                "captured_output": "running 1 test\ntest adjacent_test ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored",
                "applied_evidence": applied,
                "outcome": "undefended"
            }
        ]
    }));
    assert!(!falsified_instrument.contains("UNFALSIFIED: no reddened control reached"));
    // The same holds for the current form: an undefended entry alone is unfalsified, and
    // a reddened control at the same path falsifies it.
    let undefended = json!({
        "control": "remove adjacent guard",
        "expected_red": "adjacent_test",
        "captured_output": "running 1 test\ntest adjacent_test ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored",
        "applied_evidence": "src/classifier.rs: let adjacent = true; // NON-VACUITY BREAK",
        "outcome": "undefended"
    });
    let alone = render_worker_claims(&json!({"mutation_evidence": [undefended.clone()]}));
    assert!(
        alone.contains("UNFALSIFIED: no reddened control reached src/classifier.rs"),
        "{alone}"
    );
    let with_control = render_worker_claims(&json!({"mutation_evidence": [{
            "control": "disable classifier",
            "expected_red": "expected_test",
            "captured_output": red_output,
            "applied_evidence": printed,
            "outcome": "reddened"
        }, undefended]}));
    assert!(
        !with_control.contains("UNFALSIFIED: no reddened control reached"),
        "{with_control}"
    );

    let unsound = render_worker_claims(&json!({
        "verified": ["cargo test expected_test | tail -5; exit code 0"]
    }));
    assert!(unsound.contains("EXIT CODE UNSOUND: piped runner"));
    let sound = render_worker_claims(&json!({
        "verified": ["out=$(cargo test expected_test); code=$?; echo \"$out\" | tail -5; exit code $code"]
    }));
    assert!(!sound.contains("EXIT CODE UNSOUND: piped runner"));
    let pipefail = render_worker_claims(&json!({
        "verified": ["set -o pipefail; cargo test expected_test | tail -5; exit code 0"]
    }));
    assert!(!pipefail.contains("EXIT CODE UNSOUND: piped runner"));
}

#[test]
fn delivery_review_ignores_the_gates_claim_alias() {
    let rendered = render_worker_claims(&json!({
        "gates": ["retired claim alias"]
    }));
    assert!(!rendered.contains("gates["), "{rendered}");
    assert!(!rendered.contains("retired claim alias"), "{rendered}");
}

#[test]
fn worker_claims_render_each_mutation_control_once() {
    let rendered = render_worker_claims(&json!({
        "mutation_evidence": [
            {"control": "only-once control alpha", "outcome": "reddened"},
            {"control": "only-once control beta", "outcome": "undefended"}
        ]
    }));
    assert!(
        rendered.contains("[4 WORKER CLAIMS]  (unverified until reconciled against 1-3)"),
        "{rendered}"
    );
    for control in ["only-once control alpha", "only-once control beta"] {
        assert_eq!(rendered.matches(control).count(), 1, "{rendered}");
    }
}

/// Target membership is a fact about the tree AS IT IS NOW. It used to be
/// remembered process-wide against the repository directory, with no manifest
/// identity or observation time beside it, so a file that moved from a library
/// into its own binary kept its old membership for the life of the daemon and
/// an unrelated library control went on certifying it as reached. A reviewer
/// cannot ask how old a remembered topology is, so it does not keep one
/// .
#[test]
fn target_membership_follows_a_manifest_change_within_one_process() {
    let repo = prefrontal_test_support::scratch_root().join(format!(
        "r142-manifest-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(repo.join("src")).unwrap();
    let manifest =
            "[package]\nname = \"r142-fixture\"\nversion = \"0.1.0\"\nedition = \"2021\"\n[workspace]\n";
    std::fs::write(repo.join("Cargo.toml"), manifest).unwrap();
    std::fs::write(
        repo.join("src/lib.rs"),
        "mod second;\npub fn control() {}\n",
    )
    .unwrap();
    std::fs::write(repo.join("src/second.rs"), "pub fn probe() {}\n").unwrap();
    // macOS temp_dir is a /var symlink to /private/var. resolve_cargo_target
    // canonicalizes the candidate, so a fixture rooted at the symlinked form
    // would never match cargo's reported src_path.
    let repo = std::fs::canonicalize(&repo).unwrap();
    let root = repo.to_str().unwrap().to_string();
    let claims = json!({"mutation_evidence": [
        {"control": "library control", "expected_red": "library_control",
         "captured_output": "test library_control ... FAILED",
         "applied_evidence": "src/lib.rs | 2 +-; git diff --stat against index: non-empty during mutation; git diff --stat against index empty after restore",
         "outcome": "reddened"},
        {"control": "second probe", "expected_red": "second_control",
         "captured_output": "test second_control ... ok",
         "applied_evidence": "src/second.rs | 2 +-; git diff --stat against index: non-empty during mutation; git diff --stat against index empty after restore",
         "outcome": "undefended"}
    ]});

    // While both files are one library target, the red control genuinely
    // reaches the probe and the warning must stay off.
    let together = render_worker_claims_with_repo(&claims, Some(&root));
    assert!(
        !together.contains("UNFALSIFIED"),
        "a same-target red control reaches the probe: {together}"
    );

    // The probe becomes its own binary. Nothing else changes.
    std::fs::write(
        repo.join("Cargo.toml"),
        format!("{manifest}\n[[bin]]\nname = \"separate\"\npath = \"src/second.rs\"\n"),
    )
    .unwrap();
    std::fs::write(repo.join("src/lib.rs"), "pub fn control() {}\n").unwrap();
    std::fs::write(repo.join("src/second.rs"), "fn main() {}\n").unwrap();

    let split = render_worker_claims_with_repo(&claims, Some(&root));
    let _ = std::fs::remove_dir_all(&repo);
    assert!(
        split.contains("UNFALSIFIED: no reddened control reached src/second.rs"),
        "a library red control must not certify a target it no longer shares: {split}"
    );
}

#[test]
fn undefended_controls_are_scoped_to_the_cargo_target_they_reached() {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let repo = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-delivery-review-targets-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(repo.join("src")).unwrap();
    std::fs::write(
            repo.join("Cargo.toml"),
            "[package]\nname = \"review-target-fixture\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[lib]\npath = \"src/lib.rs\"\n\n[[bin]]\nname = \"review-target-fixture\"\npath = \"src/main.rs\"\n",
        )
        .unwrap();
    for path in ["lib.rs", "store.rs", "other.rs", "main.rs"] {
        std::fs::write(repo.join("src").join(path), "").unwrap();
    }
    let applied = |path: &str| {
        format!(
                "{path} | 2 +-; git diff --stat against index: non-empty during mutation; git diff --stat against index empty after restore"
            )
    };
    let red = |path: &str| {
        json!({
            "control": "red control",
            "expected_red": "lib_guard",
            "captured_output": "running 1 test\ntest lib_guard ... FAILED\ntest result: FAILED. 0 passed; 1 failed; 0 ignored",
            "applied_evidence": applied(path),
            "outcome": "reddened"
        })
    };
    let undefended = |path: &str| {
        json!({
            "control": "undefended probe",
            "expected_red": "candidate_guard",
            "captured_output": "running 1 test\ntest candidate_guard ... ok\ntest result: ok. 1 passed; 0 failed; 0 ignored",
            "applied_evidence": applied(path),
            "outcome": "undefended"
        })
    };
    let repo_path = repo.to_string_lossy();
    CARGO_TARGET_LOADS.with(|count| count.set(0));

    let different_target = render_worker_claims_with_repo(
        &json!({"mutation_evidence": [red("src/store.rs"), undefended("src/main.rs")]}),
        Some(&repo_path),
    );
    assert!(different_target.contains("UNFALSIFIED: no reddened control reached src/main.rs"));
    assert_eq!(CARGO_TARGET_LOADS.with(std::cell::Cell::get), 1);

    let same_lib_target = render_worker_claims_with_repo(
        &json!({"mutation_evidence": [red("src/store.rs"), undefended("src/other.rs")]}),
        Some(&repo_path),
    );
    assert!(!same_lib_target.contains("UNFALSIFIED: no reddened control reached"));
    assert_eq!(CARGO_TARGET_LOADS.with(std::cell::Cell::get), 2);
    std::fs::remove_dir_all(repo).unwrap();
}

fn multi_file_delivery_fixture() -> (TaskWorktree, String) {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let repo = prefrontal_test_support::scratch_root()
        .join(format!("review-multifile-{}-{nonce}", std::process::id()));
    std::fs::create_dir_all(repo.join("tests")).unwrap();
    std::fs::create_dir_all(repo.join("assets")).unwrap();
    std::fs::create_dir_all(repo.join("src")).unwrap();
    let path = repo.to_string_lossy().into_owned();
    let git = |args: &[&str]| git_text(&path, args).unwrap();
    git(&["init", "-q"]);
    git(&["config", "user.email", "review@example.invalid"]);
    git(&["config", "user.name", "Review Fixture"]);
    git(&["config", "commit.gpgsign", "false"]);
    git(&["commit", "--allow-empty", "-qm", "base"]);
    let base = git(&["rev-parse", "HEAD"]);
    std::fs::write(
        repo.join("tests/probe_test.rs"),
        "fn test_one() { assert!(true); }\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("assets/settings.schema.json"),
        "{\"type\": \"object\"}\n",
    )
    .unwrap();
    std::fs::write(
        repo.join("src/main.rs"),
        "fn main() { println!(\"hello\"); }\n",
    )
    .unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "deliver multi-file feature"]);
    (
        linked_review_fixture(&path, base.clone(), "task-branch"),
        base,
    )
}

#[test]
fn narrowed_delivery_keeps_every_declared_completion_artifact_pointer() {
    let (worktree, _) = multi_file_delivery_fixture();
    let artifact_dir = prefrontal_test_support::scratch_root().join(format!(
        "completion-artifacts-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&artifact_dir).unwrap();
    let report_path = artifact_dir.join("report.md");
    let stderr_path = artifact_dir.join("stderr.log");
    let stdout_path = artifact_dir.join("stdout.log");
    std::fs::write(&report_path, b"report").unwrap();
    std::fs::write(&stderr_path, b"stderr-data").unwrap();
    std::fs::write(&stdout_path, b"out").unwrap();
    let result = format!(
        "{MASON_RESULT_OPEN}{}{MASON_RESULT_CLOSE}",
        json!({
            "status": "completed",
            "artifacts": {
                "evidence_report_relative_path": "./report.md",
                "evidence_report_absolute_path": report_path,
                "raw_log_session_directory": artifact_dir,
                "raw_stderr_absolute_path": stderr_path,
                "raw_stdout_absolute_path": stdout_path,
            },
            "notes": ["Retained artifacts contain the earlier failure details."],
        })
    );

    let rendered = render_selected_review_package(
        "wi_narrow_artifact_pointers",
        Some(&result),
        Some(&worktree),
        &json!({"delivery":"full", "files":["src/main.rs"]}),
    );
    assert!(rendered.contains("1 files · +1/-0"), "{rendered}");
    assert!(rendered.contains("src/main.rs"), "{rendered}");
    assert!(!rendered.contains("tests/probe_test.rs  +"), "{rendered}");
    assert!(
        rendered.contains("kind: evidence report · 6 bytes"),
        "{rendered}"
    );
    assert!(
        rendered.contains("kind: raw stderr · 11 bytes"),
        "{rendered}"
    );
    assert!(
        rendered.contains("kind: raw stdout · 3 bytes"),
        "{rendered}"
    );
    assert!(
        rendered.contains(report_path.to_str().unwrap()),
        "{rendered}"
    );
    assert!(
        rendered.contains(stderr_path.to_str().unwrap()),
        "{rendered}"
    );
    assert!(
        rendered.contains(stdout_path.to_str().unwrap()),
        "{rendered}"
    );
    assert!(
        !rendered.contains("kind: raw log session directory"),
        "{rendered}"
    );
    assert!(!rendered.contains("report mentions artifacts, none recorded"));

    std::fs::remove_dir_all(&artifact_dir).unwrap();
    std::fs::remove_dir_all(&worktree.path).unwrap();
}

#[test]
fn artifact_mention_without_a_recorded_pointer_is_explicit() {
    let result = "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"completed\",\"notes\":[\"The retained artifacts contain the original failure.\"]}</alfonso_background_result>";
    let rendered =
        render_selected_review_package("wi_missing_artifacts", Some(result), None, &json!({}));
    assert!(
        rendered.contains("report mentions artifacts, none recorded"),
        "{rendered}"
    );
}

#[test]
fn vanished_artifacts_are_never_listed_as_present() {
    let dir = prefrontal_test_support::scratch_root().join(format!(
        "vanished-artifacts-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let cache = dir.join("worktree/node_modules/.cache");
    std::fs::create_dir_all(&cache).unwrap();
    let present = dir.join("present.log");
    std::fs::write(&present, b"here").unwrap();
    let vanished = cache.join("vanished.log");
    let huge = cache.join("huge.log");
    std::fs::write(&huge, vec![0_u8; 128]).unwrap();
    let task_id = format!("bg_vanished_artifacts_{}", std::process::id());
    // The over-cap artifact is refused by the preservation pass, then removed with the cache.
    crate::artifact_preservation::preserve_declared_artifacts_with_cap(
        &crate::artifact_preservation::preserved_artifacts_root(),
        &task_id,
        &dir.join("worktree"),
        &[("node_modules/.cache".to_string(), cache.clone())],
        &[huge.to_string_lossy().into_owned()],
        1,
        64,
    );
    std::fs::remove_dir_all(&cache).unwrap();
    let result = format!(
        "{MASON_RESULT_OPEN}{}{MASON_RESULT_CLOSE}",
        json!({
            "status": "completed",
            "artifacts": {
                "present_log_absolute_path": present,
                "vanished_log_absolute_path": vanished,
                "huge_log_absolute_path": huge,
            },
        })
    );

    let rendered = render_selected_review_package_with_checkout(
        "wi_vanished",
        Some(&result),
        None,
        &json!({}),
        &task_id,
        None,
        false,
    );

    let line = |path: &Path| {
        rendered
            .lines()
            .find(|line| line.contains(path.to_str().unwrap()))
            .unwrap_or_else(|| panic!("{} missing: {rendered}", path.display()))
            .to_string()
    };
    assert_eq!(
        line(&present),
        format!("  kind: present log · 4 bytes · {}", present.display())
    );
    assert_eq!(
        line(&vanished),
        format!(
            "  kind: vanished log · byte size unavailable · {} · removed, not preserved",
            vanished.display()
        )
    );
    let huge_line = line(&huge);
    assert!(
        huge_line.contains("removed, not preserved (artifact_preservation_over_cap: "),
        "{huge_line}"
    );
    assert!(!rendered.contains("preserved at"), "{rendered}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn files_mode_on_multi_file_delivery_lists_all_paths_without_diff_hunks() {
    let (worktree, _) = multi_file_delivery_fixture();
    let claims_json = r#"<alfonso_background_result>{"mutation_evidence":[],"confidence":null,"least_confident":[],"status":"completed","commit_sha":"c1","changed_files":["tests/probe_test.rs","assets/settings.schema.json","src/main.rs"],"notes":["implemented multi-file feature"],"verified":[]}</alfonso_background_result>"#;

    let rendered_files = render_selected_review_package(
        "wi_multi",
        Some(claims_json),
        Some(&worktree),
        &json!({"delivery": "files"}),
    );

    // One show reply contains the rendered package once (count a unique header line)
    assert_eq!(
        rendered_files.matches("DELIVERY wi_multi").count(),
        1,
        "delivery header must appear exactly once in show reply: {rendered_files}"
    );

    // Header elements
    assert!(rendered_files.contains("candidate"));
    assert!(rendered_files.contains("base"));
    assert!(rendered_files.contains("tree clean"));
    assert!(rendered_files.contains("summary: implemented multi-file feature"));
    assert!(rendered_files.contains("3 files ·"));
    assert!(rendered_files.contains("file list only"));

    // `files` on a multi-file delivery contains every changed path
    assert!(
        rendered_files.contains("tests/probe_test.rs"),
        "must contain verification path: {rendered_files}"
    );
    assert!(
        rendered_files.contains("assets/settings.schema.json"),
        "must contain trust boundary path: {rendered_files}"
    );
    assert!(
        rendered_files.contains("src/main.rs"),
        "must contain changed logic path: {rendered_files}"
    );

    // Per-file +/- counts and tiers
    assert!(rendered_files.contains("[1 VERIFICATION CODE]"));
    assert!(rendered_files.contains("[2 TRUST BOUNDARY]"));
    assert!(rendered_files.contains("[3 CHANGED LOGIC]"));
    assert!(rendered_files.contains("+1/-0"));

    // No diff hunk lines
    assert!(
        !rendered_files.contains("@@"),
        "must not contain @@ hunk header: {rendered_files}"
    );
    assert!(
        !rendered_files.contains("+fn test_one()"),
        "must not contain added test line: {rendered_files}"
    );
    assert!(
        !rendered_files.contains("+\"type\": \"object\""),
        "must not contain added schema line: {rendered_files}"
    );
    assert!(
        !rendered_files.contains("+fn main()"),
        "must not contain added main line: {rendered_files}"
    );
    assert!(
        !rendered_files.contains("    +"),
        "must not contain any indented hunk addition: {rendered_files}"
    );

    // `full` on the same delivery still contains the hunks
    let rendered_full = render_selected_review_package(
        "wi_multi",
        Some(claims_json),
        Some(&worktree),
        &json!({"delivery": "full"}),
    );
    assert_eq!(
        rendered_full.matches("DELIVERY wi_multi").count(),
        1,
        "delivery header must appear exactly once in full reply: {rendered_full}"
    );
    assert!(
        rendered_full.contains("+fn test_one()"),
        "full mode must contain test hunk lines: {rendered_full}"
    );
    assert!(
        rendered_full.contains("+{\"type\": \"object\"}"),
        "full mode must contain schema hunk lines: {rendered_full}"
    );
    assert!(
        rendered_full.contains("+fn main()"),
        "full mode must contain main hunk lines: {rendered_full}"
    );

    std::fs::remove_dir_all(&worktree.path).unwrap();
}

#[test]
fn files_mode_expands_declared_directory_into_delivery_files() {
    let paths = ["fixtures/vectors/a.json", "fixtures/vectors/nested/b.json"];
    for directory in ["fixtures/vectors/", "fixtures/vectors"] {
        let files = paths.iter().map(|path| file(path, String::new())).collect();
        let claims = json!({"changed_files": [directory, "unchanged/"]});
        let rendered = render_files_mode(
            "wi_declared_directory",
            &claims,
            &review(files),
            true,
            false,
            true,
        );
        let (delivery, diff_only) = rendered.split_once("[DIFF-ONLY PATHS]").unwrap();
        assert!(delivery.contains("2 files · +0/-0"), "{rendered}");
        for path in paths {
            assert!(delivery.contains(path), "{rendered}");
            assert!(!diff_only.contains(path), "{rendered}");
        }
        assert!(diff_only.contains("  none"), "{rendered}");
        assert!(
            !rendered.contains("declared; not in branch diff"),
            "{rendered}"
        );
        assert!(!rendered.contains("COVERAGE DIFFERS"), "{rendered}");
        assert!(!rendered.contains("unchanged/"), "{rendered}");
    }
}

#[test]
fn files_mode_separates_declared_delivery_from_diff_only_paths() {
    let delivery_files = ["src/kept.rs", "tests/kept_test.rs"];
    let diff_only_files = [
        "src/shared_a.rs",
        "src/shared_b.rs",
        "tests/helper_test.rs",
        "tests/helper_fixture.rs",
        "assets/shared.json",
        "docs/shared.md",
    ];
    let files = delivery_files
        .iter()
        .chain(diff_only_files.iter())
        .map(|path| file(path, String::new()))
        .collect();
    let claims = json!({"changed_files": delivery_files});
    let rendered = render_files_mode(
        "wi_declared_paths",
        &claims,
        &review(files),
        true,
        false,
        true,
    );
    let delivery = rendered
        .split("[DELIVERY FILES]\n")
        .nth(1)
        .unwrap()
        .split("\n\n[IN THE BRANCH DIFF BUT NOT IN THIS DELIVERY")
        .next()
        .unwrap();
    let diff_only = rendered
        .split("[IN THE BRANCH DIFF BUT NOT IN THIS DELIVERY (not settled; no left_out needed)]\n")
        .nth(1)
        .unwrap()
        .split(&format!("\n\n{FILE_LIST_NARROW_HINT}"))
        .next()
        .unwrap();

    assert!(rendered.contains("2 files · +0/-0"), "{rendered}");
    assert!(
        rendered.contains("6 branch-diff-only paths are not settled"),
        "{rendered}"
    );
    for path in delivery_files {
        assert!(delivery.contains(path), "{delivery}");
        assert!(!diff_only.contains(path), "{diff_only}");
    }
    for path in diff_only_files {
        assert!(!delivery.contains(path), "{delivery}");
        assert!(diff_only.contains(path), "{diff_only}");
    }
}

fn folder_rename_fixture(count: usize) -> TaskWorktree {
    let repo = budget_fixture_repo("folder-rename");
    std::fs::create_dir(format!("{repo}/samples-v2")).unwrap();
    for index in 0..count {
        std::fs::write(
            format!("{repo}/samples-v2/sample-{index:02}.json"),
            format!("{{\"sample\":{index}}}\n"),
        )
        .unwrap();
    }
    let base = budget_fixture_commit(&repo, "add sample folder");
    std::fs::rename(format!("{repo}/samples-v2"), format!("{repo}/samples-v3")).unwrap();
    budget_fixture_commit(&repo, "rename sample folder");
    budget_fixture_worktree(&repo, base)
}

fn show_rename(worktree: &TaskWorktree, declared: &[&str], mode: &str) -> String {
    let result = format!(
        "<alfonso_background_result>{}</alfonso_background_result>",
        json!({"status": "completed", "changed_files": declared}),
    );
    render_selected_review_package(
        "wi_rename",
        Some(&result),
        Some(worktree),
        &json!({"delivery": mode}),
    )
}

#[test]
fn files_mode_covers_pure_renames_declared_by_destination_folder() {
    let worktree = folder_rename_fixture(93);
    let rendered = show_rename(&worktree, &["samples-v3/"], "files");
    assert!(rendered.contains("93 files · +0/-0"), "{rendered}");
    assert!(
        rendered.contains("samples-v2/sample-00.json -> samples-v3/sample-00.json"),
        "{rendered}"
    );
    assert!(!rendered.contains("COVERAGE DIFFERS"), "{rendered}");
    assert!(!rendered.contains("[DECLARED DELIVERY PATHS NOT IN BRANCH DIFF]"));
    assert!(rendered.contains("[DIFF-ONLY PATHS]\n  none"), "{rendered}");

    let full = show_rename(&worktree, &["samples-v3/"], "full");
    assert!(!full.contains("COVERAGE DIFFERS"), "{full}");
    std::fs::remove_dir_all(worktree.path).unwrap();
}

#[test]
fn files_mode_rolls_up_uncovered_renames_by_directory_pair() {
    let worktree = folder_rename_fixture(93);
    let rendered = show_rename(&worktree, &[], "files");
    assert!(rendered.contains("93 branch-diff-only paths"), "{rendered}");
    let (_, diff_only) = rendered.split_once("[DIFF-ONLY PATHS]").unwrap();
    let row = "  samples-v2/ -> samples-v3/ · 93 files renamed, 0 lines changed";
    assert_eq!(diff_only.matches("v3/").count(), 1, "{rendered}");
    assert!(diff_only.contains(row), "{rendered}");
    std::fs::remove_dir_all(worktree.path).unwrap();
}

#[test]
fn files_mode_rolls_up_many_scattered_uncovered_files_by_top_folder() {
    let repo = budget_fixture_repo("scattered-scratch");
    std::fs::write(format!("{repo}/README.md"), "base\n").unwrap();
    let base = budget_fixture_commit(&repo, "add readme");
    // The full folder keeps `scratch/` from becoming a row of its own, so its
    // one-file neighbours would each get a line.
    std::fs::create_dir_all(format!("{repo}/scratch/full")).unwrap();
    for index in 0..=FILE_LIST_DIRECTORY_THRESHOLD {
        std::fs::write(format!("{repo}/scratch/full/{index:03}.txt"), "a\n").unwrap();
    }
    for index in 0..150 {
        let folder = format!("{repo}/scratch/case-{index:03}");
        std::fs::create_dir_all(&folder).unwrap();
        std::fs::write(format!("{folder}/out.txt"), "a\nb\n").unwrap();
    }
    std::fs::write(format!("{repo}/worker.txt"), "delivered\n").unwrap();
    std::fs::write(format!("{repo}/stray.txt"), "stray\n").unwrap();
    budget_fixture_commit(&repo, "deliver one file beside scratch output");
    let worktree = budget_fixture_worktree(&repo, base);

    let rendered = show_rename(&worktree, &["worker.txt"], "files");
    assert!(rendered.contains("  worker.txt  +1/-0"), "{rendered}");
    let (_, diff_only) = rendered.split_once("[DIFF-ONLY PATHS]\n").unwrap();
    let full = FILE_LIST_DIRECTORY_THRESHOLD + 1;
    let expected = format!(
        "  (top level)  1 files  +1/-0\n  scratch/  {} files  +{}/-0\n",
        150 + full,
        300 + full
    );
    assert!(diff_only.starts_with(&expected), "{rendered}");
    assert!(!rendered.contains("case-000"), "{rendered}");

    let result = r#"<alfonso_background_result>{"status":"completed","changed_files":["worker.txt"]}</alfonso_background_result>"#;
    let selected = render_selected_review_package(
        "wi_rename",
        Some(result),
        Some(&worktree),
        &json!({"delivery": "files", "files": ["scratch/"]}),
    );
    for index in [0, 75, 149] {
        assert!(
            selected.contains(&format!("scratch/case-{index:03}/out.txt")),
            "{selected}"
        );
    }
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn files_mode_preserves_per_file_counts_for_an_edited_rename() {
    assert_files_mode_edited_rename("old [source] é.txt");
}

#[cfg(unix)]
#[test]
fn files_mode_preserves_per_file_counts_for_an_edited_rename_with_arrow_in_name() {
    assert_files_mode_edited_rename("old -> source.txt");
}

fn assert_files_mode_edited_rename(source: &str) {
    let repo = budget_fixture_repo("edited-rename");
    let context = "unchanged context\n".repeat(20);
    std::fs::write(Path::new(&repo).join(source), format!("{context}old\n")).unwrap();
    let base = budget_fixture_commit(&repo, "add source");
    git_text(&repo, &["mv", source, "new.txt"]).unwrap();
    std::fs::write(format!("{repo}/new.txt"), format!("{context}new\nextra\n")).unwrap();
    budget_fixture_commit(&repo, "rename and edit source");
    let worktree = budget_fixture_worktree(&repo, base);

    let row = format!("  {source} -> new.txt  +2/-1");
    let rendered = show_rename(&worktree, &["new.txt"], "files");
    assert!(rendered.contains(&row), "{rendered}");
    assert!(!rendered.contains("COVERAGE DIFFERS"), "{rendered}");

    let uncovered = show_rename(&worktree, &[], "files");
    let (_, diff_only) = uncovered.split_once("[DIFF-ONLY PATHS]").unwrap();
    assert!(diff_only.contains(&row), "{uncovered}");
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn files_mode_with_range_and_paths_is_always_an_inventory() {
    let (worktree, base) = multi_file_delivery_fixture();
    for params in [
        json!({"delivery": "files", "files": ["src/main.rs"]}),
        json!({"delivery": "files", "range": format!("{base}..HEAD")}),
        json!({"delivery": "files", "range": format!("{base}..HEAD"), "files": ["src/"]}),
        json!({"delivery": "files", "range": format!("{base}..HEAD"), "files": []}),
    ] {
        for settled in [false, true] {
            let rendered = render_selected_review_package_for(
                "wi_inventory",
                None,
                Some(&worktree),
                &params,
                settled,
                None,
                None,
            );
            assert!(!rendered.contains("println!"), "{params}: {rendered}");
            assert!(!rendered.contains("assert!(true)"), "{params}: {rendered}");
            assert!(
                !rendered.contains("\"type\": \"object\""),
                "{params}: {rendered}"
            );
            assert!(!rendered.contains("@@"), "{params}: {rendered}");
            assert!(
                rendered.contains("src/main.rs  +1/-0"),
                "{params}: {rendered}"
            );
            assert!(rendered.contains("file list only"), "{params}: {rendered}");
            assert!(
                !rendered.contains("rendered in full"),
                "{params}: {rendered}"
            );
            if params["files"]
                .as_array()
                .is_some_and(|files| !files.is_empty())
            {
                assert!(rendered.contains("1 files · +1/-0"), "{params}: {rendered}");
                assert!(
                    !rendered.contains("tests/probe_test.rs"),
                    "{params}: {rendered}"
                );
            } else {
                assert!(rendered.contains("3 files · +3/-0"), "{params}: {rendered}");
            }
        }
    }
    let full = render_selected_review_package(
        "wi_inventory",
        None,
        Some(&worktree),
        &json!({"delivery": "full", "range": format!("{base}..HEAD"), "files": ["src/"]}),
    );
    assert!(
        full.contains("+fn main() { println!(\"hello\"); }"),
        "{full}"
    );
    std::fs::remove_dir_all(&worktree.path).unwrap();
}

#[test]
fn files_mode_large_artifact_delivery_is_compact_and_preserves_review_tiers() {
    let mut files = (0..30)
        .map(|index| file(&format!("tests/review_{index:02}.rs"), String::new()))
        .chain((0..20).map(|index| file(&format!("src/auth_{index:02}.rs"), String::new())))
        .chain((0..19).map(|index| file(&format!("src/logic_{index:02}.rs"), String::new())))
        .chain([file("research/README.md", String::new())])
        .collect::<Vec<_>>();
    for index in 0..1200 {
        let mut artifact = file(
            &format!(
                "research/artifacts/batch_{:02}/measurements_{index:04}.json",
                index % 12
            ),
            String::new(),
        );
        (artifact.insertions, artifact.deletions) = match index {
            0 => (100, 0),
            1 => (1, 150),
            2 => (120, 0),
            _ => (50, 2),
        };
        files.push(artifact);
    }
    // The worker reports only the first 17 paths as changed files. Keep the other Git-changed
    // helper and artifact paths visible separately instead of hiding them from the review.
    let mut declared = files[..17]
        .iter()
        .map(|file| file.path.clone())
        .collect::<Vec<_>>();
    declared.extend(["absent/one.rs".to_string(), "absent/two.rs".to_string()]);
    let rendered = render_files_mode(
        "wi_artifacts",
        &json!({"changed_files": declared}),
        &review(files),
        true,
        false,
        true,
    );
    // Compactness is a stronger bound than the emergency emission ceiling:
    // an uncollapsed list still wastes review context even if it barely fits.
    assert!(
        estimated_tokens(rendered.len()) < 4_000,
        "artifact file list must be compact, got ~{} tokens",
        estimated_tokens(rendered.len())
    );
    assert!(rendered.len() <= DELIVERY_REVIEW_BYTE_BUDGET);
    assert!(rendered.contains("19 files ·"));
    let artifact_row = rendered
        .lines()
        .find(|line| line.starts_with("  research/artifacts/  "))
        .expect("artifact directory must render as one row");
    assert!(
        artifact_row.contains("1200 files  +60071/-2544"),
        "{artifact_row}"
    );
    assert_eq!(artifact_row.matches("measurements_").count(), 3);
    let largest_one = artifact_row
        .find("measurements_0001.json (+1/-150)")
        .unwrap();
    let largest_two = artifact_row
        .find("measurements_0002.json (+120/-0)")
        .unwrap();
    let largest_three = artifact_row
        .find("measurements_0000.json (+100/-0)")
        .unwrap();
    assert!(largest_one < largest_two && largest_two < largest_three);
    assert!(rendered.contains("research/README.md  +0/-0"));
    for index in 0..30 {
        assert!(rendered.contains(&format!("  tests/review_{index:02}.rs  +0/-0")));
    }
    for index in 0..20 {
        assert!(rendered.contains(&format!("  src/auth_{index:02}.rs  +0/-0")));
    }
    assert!(
        rendered.find("tests/review_00.rs").unwrap() < rendered.find("[2 TRUST BOUNDARY]").unwrap()
    );
    assert!(rendered.find("src/auth_00.rs").unwrap() > rendered.find("[DIFF-ONLY PATHS]").unwrap());
    assert!(rendered.contains("1253 branch-diff-only paths are not settled"));
    assert!(rendered.contains("2 declared paths are not in the branch diff"));
    assert!(!rendered.contains("FILES MODE CUT"));
    assert!(rendered.ends_with(FILE_LIST_NARROW_HINT));
}

#[test]
fn files_mode_priority_tiers_list_forty_files_each_then_count_the_rest() {
    let files = (0..45)
        .map(|index| {
            file(
                &format!("tests/check_{index:02}.rs"),
                "@@ -0,0 +1 @@\n+test".into(),
            )
        })
        .chain((0..45).map(|index| {
            file(
                &format!("src/auth_{index:02}.rs"),
                "@@ -0,0 +1 @@\n+auth".into(),
            )
        }))
        .collect();
    let rendered = render_files_mode("wi_priority", &json!({}), &review(files), true, false, true);
    assert_eq!(
        rendered
            .matches("5 more files not listed (40-file tier limit)  +5/-0")
            .count(),
        2
    );
    for index in 0..40 {
        assert!(rendered.contains(&format!("tests/check_{index:02}.rs")));
        assert!(rendered.contains(&format!("src/auth_{index:02}.rs")));
    }
    assert!(!rendered.contains("check_40.rs"));
    assert!(!rendered.contains("auth_40.rs"));
    assert!(!rendered.contains("largest:"));
}

#[test]
fn files_mode_eighty_files_still_lists_every_path() {
    let files = (0..69)
        .map(|index| file(&format!("tests/check_{index:02}.rs"), String::new()))
        .chain((0..11).map(|index| file(&format!("artifacts/data_{index:02}.json"), String::new())))
        .collect();
    let rendered = render_files_mode("wi_eighty", &json!({}), &review(files), true, false, true);
    assert!(rendered.contains("80 files ·"));
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.starts_with("  tests/check_"))
            .count(),
        69
    );
    assert_eq!(
        rendered
            .lines()
            .filter(|line| line.starts_with("  artifacts/data_"))
            .count(),
        11
    );
    assert!(!rendered.contains("largest:"));
    assert!(!rendered.contains("more files not listed"));
}

#[test]
fn files_mode_ceiling_bounds_header_and_rows_and_names_what_was_cut() {
    // Root files cannot be collapsed; long paths and a long summary must
    // still fit, with a complete trailer rather than a transport truncation.
    let files = (0..200)
        .map(|index| {
            file(
                &format!("logic_{index:04}_{}.rs", "x".repeat(1000)),
                String::new(),
            )
        })
        .collect();
    let rendered = render_files_mode(
        "wi_long_list",
        &json!({"summary": "é".repeat(100_000)}),
        &review(files),
        true,
        false,
        true,
    );
    assert!(rendered.len() <= DELIVERY_REVIEW_BYTE_BUDGET);
    assert!(rendered.contains("200 files ·"));
    assert!(rendered.contains("FILES MODE CUT:"));
    assert!(rendered.contains("delivery header (summary/coverage/dirty paths): 1 lines"));
    assert!(rendered.contains("[3 CHANGED LOGIC]:"));
    assert!(rendered.contains("file/directory rows omitted to respect the 64 KiB reply budget"));
    assert!(rendered.ends_with(FILE_LIST_NARROW_HINT));
}

/// A scratch git repository with an identity configured, for fixtures that
/// need real commits and ranges.
fn budget_fixture_repo(label: &str) -> String {
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let repo = prefrontal_test_support::scratch_root().join(format!(
        "prefrontal-delivery-review-{label}-{}-{nonce}",
        std::process::id()
    ));
    std::fs::create_dir_all(&repo).unwrap();
    let path = repo.to_string_lossy().into_owned();
    for args in [
        &["init", "-q"][..],
        &["config", "user.email", "review@example.invalid"],
        &["config", "user.name", "Review Fixture"],
        &["config", "commit.gpgsign", "false"],
    ] {
        git_text(&path, args).unwrap();
    }
    path
}

fn budget_fixture_commit(repo: &str, message: &str) -> String {
    git_text(repo, &["add", "."]).unwrap();
    git_text(repo, &["commit", "-qm", message]).unwrap();
    git_text(repo, &["rev-parse", "HEAD"]).unwrap()
}

fn budget_fixture_worktree(repo: &str, base: String) -> TaskWorktree {
    linked_review_fixture(repo, base, "unused")
}

/// Keep both linked checkouts under the scratch repository so one cleanup removes them.
fn linked_review_fixture(repo: &str, base: String, branch: &str) -> TaskWorktree {
    let integration = format!("{repo}/.git/review-target");
    git_text(
        repo,
        &[
            "worktree",
            "add",
            "-q",
            "-b",
            "review-target",
            &integration,
            &base,
        ],
    )
    .unwrap();
    let path = format!("{repo}/.git/review-worker");
    git_text(repo, &["worktree", "add", "-qb", branch, &path, "HEAD"]).unwrap();
    let mut worker =
        TaskWorktree::new(path, branch.into(), base, integration, false, false, vec![]);
    worker.bind_git_and_protect().unwrap();
    worker
}

fn delivery_history_fixture(label: &str, target: &str) -> TaskWorktree {
    let repo = budget_fixture_repo(label);
    git_text(
        &repo,
        &["symbolic-ref", "HEAD", &format!("refs/heads/{target}")],
    )
    .unwrap();
    std::fs::create_dir_all(format!("{repo}/src")).unwrap();
    std::fs::write(format!("{repo}/src/worker.rs"), "fn worker() -> u8 { 0 }\n").unwrap();
    let base = budget_fixture_commit(&repo, "dispatch base");
    let path = format!("{repo}/.git/worker-checkout");
    git_text(&repo, &["worktree", "add", "-q", "-b", "worker", &path]).unwrap();
    TaskWorktree {
        path,
        repo_root: repo,
        branch: "worker".into(),
        base_sha: base,
        hydrated_paths: vec![],
        hydration_errors: vec![],
        launch_hydration_omissions: Vec::new(),
        hydration_pending: false,
        pending_create: false,
        project_id_hint: None,
        execution_binding: None,
        uncommitted_parent_entries: vec![],
        build_output_removed: None,
        checkout_sha: None,
        git_admin_id: None,
    }
}

fn commit_worker_change(worktree: &TaskWorktree) -> String {
    std::fs::write(
        format!("{}/src/worker.rs", worktree.path),
        "fn worker() -> u8 { 1 }\n",
    )
    .unwrap();
    budget_fixture_commit(&worktree.path, "worker change")
}

#[test]
fn normal_delivery_keeps_the_recorded_dispatch_base() {
    let worktree = delivery_history_fixture("normal-history", "main");
    let candidate = commit_worker_change(&worktree);
    // Main may advance after dispatch without changing a worker that did not rebase.
    std::fs::write(format!("{}/upstream.txt", worktree.repo_root), "upstream\n").unwrap();
    budget_fixture_commit(&worktree.repo_root, "main advanced independently");
    let review = git_review(Some(&worktree)).unwrap();
    assert_eq!(review.base, worktree.base_sha);
    assert_eq!(review.candidate, candidate);
    let rendered = render_review_package("wi_normal", None, Some(&worktree));
    assert!(rendered.contains(&format!(
        "base {} (recorded dispatch base; ancestor of delivery)",
        short_sha(&worktree.base_sha)
    )));
    assert!(rendered.contains("1 files · +1/-1"));
    assert!(rendered.contains("+fn worker() -> u8 { 1 }"));
    assert!(!rendered.contains("upstream.txt"));
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}

#[test]
fn detached_integration_checkout_reviews_live_and_reclaimed_delivery_from_dispatch_base() {
    let worktree = delivery_history_fixture("detached-history", "v2");
    let candidate = commit_worker_change(&worktree);
    git_text(&worktree.repo_root, &["checkout", "--detach", "-q"]).unwrap();
    for reclaimed in [false, true] {
        if reclaimed {
            git_text(&worktree.repo_root, &["worktree", "remove", &worktree.path]).unwrap();
        }
        let review = git_review(Some(&worktree)).unwrap();
        assert_eq!(review.base, worktree.base_sha);
        assert_eq!(review.candidate, candidate);
        assert_eq!(
            review.base_source,
            "recorded dispatch base; no integration branch checked out"
        );
        let rendered = render_review_package("wi_detached", None, Some(&worktree));
        assert!(
            rendered.contains("recorded dispatch base; no integration branch checked out"),
            "{rendered}"
        );
        assert!(rendered.contains("+fn worker() -> u8 { 1 }"), "{rendered}");
        assert!(!rendered.contains("DIFF UNAVAILABLE"), "{rendered}");
    }
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}

#[test]
fn ancestor_dispatch_parent_excludes_inherited_files_even_ahead_of_integration() {
    let mut worktree = delivery_history_fixture("ancestor-dispatch", "main");
    std::fs::create_dir_all(format!("{}/research", worktree.path)).unwrap();
    std::fs::write(
        format!("{}/research/inherited.md", worktree.path),
        "INHERITED_RESEARCH_BODY\n".repeat(15000),
    )
    .unwrap();
    worktree.base_sha = budget_fixture_commit(&worktree.path, "inherited dispatch history");
    std::fs::write(
        format!("{}/research/spec.md", worktree.path),
        "OWN_SPEC_BODY\n",
    )
    .unwrap();
    std::fs::write(
        format!("{}/research/evidence.md", worktree.path),
        "OWN_EVIDENCE_BODY\n",
    )
    .unwrap();
    let candidate = budget_fixture_commit(&worktree.path, "worker's two documents");
    assert_eq!(
        git_text(&worktree.path, &["rev-parse", "HEAD^1"]).unwrap(),
        worktree.base_sha
    );
    assert!(git_success(
        &worktree.path,
        &[
            "merge-base",
            "--is-ancestor",
            &worktree.base_sha,
            &candidate
        ]
    ));
    assert_ne!(
        git_text(&worktree.path, &["merge-base", "main", &candidate]).unwrap(),
        worktree.base_sha
    );
    let header = format!(
        "base {} (recorded dispatch base; ancestor of delivery)",
        short_sha(&worktree.base_sha)
    );
    for retained in [false, true] {
        if retained {
            git_text(&worktree.repo_root, &["worktree", "remove", &worktree.path]).unwrap();
            worktree.path = format!("{}/reclaimed", worktree.repo_root);
        }
        let rendered = render_selected_review_package(
            "wi_ancestor",
            None,
            Some(&worktree),
            &json!({"delivery": "full"}),
        );
        assert!(rendered.contains("2 files · +2/-0"), "{rendered}");
        assert!(rendered.contains(&header), "{rendered}");
        assert!(
            rendered.contains("+OWN_SPEC_BODY") && rendered.contains("+OWN_EVIDENCE_BODY"),
            "{rendered}"
        );
        assert!(
            !rendered.contains("inherited.md") && !rendered.contains("INHERITED_RESEARCH_BODY"),
            "{rendered}"
        );
        assert!(!rendered.contains("PACKAGE NOT RENDERED"), "{rendered}");
    }
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}

#[test]
fn integrated_delivery_keeps_worker_changes_and_labels_recorded_base() {
    for rebase in [false, true] {
        let worktree = delivery_history_fixture("integrated-history", "main");
        commit_worker_change(&worktree);
        std::fs::write(format!("{}/upstream.txt", worktree.repo_root), "upstream\n").unwrap();
        budget_fixture_commit(&worktree.repo_root, "main advanced");
        if rebase {
            git_text(&worktree.path, &["rebase", "main"]).unwrap();
        }
        let candidate = git_text(&worktree.path, &["rev-parse", "HEAD"]).unwrap();
        git_text(
            &worktree.repo_root,
            &[
                "merge",
                "--no-ff",
                "-qm",
                "integrate worker before settlement",
                "worker",
            ],
        )
        .unwrap();
        assert_eq!(
            git_text(&worktree.repo_root, &["merge-base", &candidate, "main"]).unwrap(),
            candidate
        );
        let header = format!(
            "base {} (recorded dispatch base; the delivery is already in main)",
            short_sha(&worktree.base_sha)
        );
        for params in [
            json!({"delivery": "full"}),
            json!({"delivery": "files"}),
            json!({"delivery": "full", "files": ["src/worker.rs"]}),
        ] {
            let rendered =
                render_selected_review_package("wi_integrated", None, Some(&worktree), &params);
            assert!(
                    rendered.contains("src/worker.rs"),
                    "integrated worker change must stay reviewable (rebase={rebase}, {params}): {rendered}"
                );
            assert!(rendered.contains(&header), "{rendered}");
            if params["delivery"] == "full" {
                assert!(rendered.contains("+fn worker() -> u8 { 1 }"), "{rendered}");
            }
        }
        std::fs::remove_dir_all(&worktree.repo_root).unwrap();
    }
}

#[test]
fn delivery_without_shared_history_is_reviewed_from_its_recorded_base() {
    let worktree = delivery_history_fixture("rewritten-main-history", "main");
    commit_worker_change(&worktree);
    // Main starts over with a new first commit, as after a history rewrite.
    let tree = git_text(&worktree.repo_root, &["rev-parse", "main^{tree}"]).unwrap();
    let new_root = git_text(
        &worktree.repo_root,
        &[
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t.t",
            "commit-tree",
            &tree,
            "-m",
            "new first commit",
        ],
    )
    .unwrap();
    git_text(&worktree.repo_root, &["reset", "--hard", "-q", &new_root]).unwrap();
    let header = format!(
        "base {} (recorded base; this branch and main share no history)",
        short_sha(&worktree.base_sha)
    );
    // The branch stays reviewable after its checkout is reclaimed too.
    for reclaimed in [false, true] {
        if reclaimed {
            git_text(&worktree.repo_root, &["worktree", "remove", &worktree.path]).unwrap();
        }
        for mode in ["files", "full"] {
            let rendered = render_selected_review_package(
                "wi_rewritten",
                None,
                Some(&worktree),
                &json!({"delivery": mode}),
            );
            assert_eq!(rendered.matches(&header).count(), 1, "{mode}: {rendered}");
            assert!(rendered.contains("src/worker.rs"), "{mode}: {rendered}");
            assert!(rendered.contains("1 files · +1/-1"), "{mode}: {rendered}");
            assert!(!rendered.contains("unavailable"), "{mode}: {rendered}");
        }
    }
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}

#[test]
fn integrated_delivery_without_usable_recorded_base_uses_first_parent() {
    for recorded_state in ["missing", "nonancestor", "empty"] {
        let mut worktree = delivery_history_fixture("integrated-parent-history", "main");
        let first_parent = worktree.base_sha.clone();
        commit_worker_change(&worktree);
        worktree.base_sha = match recorded_state {
            "nonancestor" => {
                std::fs::write(
                    format!("{}/dispatch-only.txt", worktree.repo_root),
                    "old dispatch history\n",
                )
                .unwrap();
                let recorded = budget_fixture_commit(&worktree.repo_root, "old dispatch");
                git_text(&worktree.repo_root, &["reset", "--hard", &first_parent]).unwrap();
                recorded
            }
            "empty" => String::new(),
            _ => "missing-recorded-base".to_string(),
        };
        git_text(
            &worktree.repo_root,
            &[
                "merge",
                "--no-ff",
                "-qm",
                "integrate worker before settlement",
                "worker",
            ],
        )
        .unwrap();
        let rendered = render_review_package("wi_integrated_parent", None, Some(&worktree));
        if recorded_state != "nonancestor" {
            assert!(rendered.contains("the worker checkout's uncommitted state could not be read, so only the committed diff is shown: worker Git needs a recorded base commit for attributes"), "{recorded_state}: {rendered}");
        }
        assert!(
            rendered.contains("1 files · +1/-1"),
            "{recorded_state}: {rendered}"
        );
        assert!(
            rendered.contains("+fn worker() -> u8 { 1 }"),
            "{recorded_state}: {rendered}"
        );
        assert!(rendered.contains(&format!(
                "base {} (candidate's first parent on worker branch; the delivery is already in main;",
                short_sha(&first_parent)
            )), "{recorded_state}: {rendered}");
        let reason = match recorded_state {
            "nonancestor" => "is not an ancestor",
            "empty" => "no recorded dispatch base",
            _ => "is unavailable",
        };
        assert!(rendered.contains(reason), "{recorded_state}: {rendered}");
        assert!(
            !rendered.contains("dispatch-only.txt"),
            "{recorded_state}: {rendered}"
        );
        std::fs::remove_dir_all(&worktree.repo_root).unwrap();
    }
}

#[test]
fn equal_dispatch_base_has_no_commits_even_ahead_of_integration() {
    let mut worktree = delivery_history_fixture("equal-dispatch-base", "main");
    // The dispatch branch was already ahead of main; none of that history
    // belongs to the worker, whose only new work is uncommitted.
    worktree.base_sha = commit_worker_change(&worktree);
    std::fs::write(format!("{}/new.txt", worktree.path), "worker dirt\n").unwrap();
    let (base, source, dispatch_base_is_not_ancestor) = delivery_review_base_with_ancestry(
        &worktree.path,
        &worktree,
        &worktree.base_sha,
        |_, _, _| panic!("equal commits do not need an ancestry probe"),
    )
    .unwrap();
    assert!(!dispatch_base_is_not_ancestor);
    assert_eq!(base, worktree.base_sha);
    assert_eq!(
        source,
        format!("no commits beyond the dispatch base {}", worktree.base_sha)
    );
    let rendered = render_review_package("wi_equal", None, Some(&worktree));
    assert!(
        rendered.contains(&format!(
            "no commits beyond the dispatch base {}",
            worktree.base_sha
        )),
        "{rendered}"
    );
    assert!(rendered.contains("0 files · +0/-0"), "{rendered}");
    assert!(!rendered.contains("rebased"), "{rendered}");
    assert!(
        rendered.contains("UNCOMMITTED WORK IN WORKTREE: 1 files"),
        "{rendered}"
    );
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}

#[test]
fn zero_commit_blocked_delivery_never_diffs_its_integrated_dispatch_base() {
    let mut worktree = delivery_history_fixture("zero-commit-report", "main");
    for index in 0..4 {
        std::fs::write(
            format!("{}/src/inherited-{index}.rs", worktree.repo_root),
            "pub type Inherited = u32;\n",
        )
        .unwrap();
    }
    worktree.base_sha = budget_fixture_commit(&worktree.repo_root, "old typing changes");
    git_text(&worktree.path, &["reset", "--hard", &worktree.base_sha]).unwrap();
    let claims = "<alfonso_background_result>{\"mutation_evidence\":[],\"confidence\":null,\"least_confident\":[],\"status\":\"blocked\",\"commit_sha\":\"\",\"changed_files\":[]}</alfonso_background_result>";
    // The same empty delivery must stay empty when only its branch remains.
    for reclaimed in [false, true] {
        if reclaimed {
            git_text(&worktree.repo_root, &["worktree", "remove", &worktree.path]).unwrap();
        }
        let review = git_review(Some(&worktree)).unwrap();
        assert_eq!(review.base, worktree.base_sha);
        assert_eq!(review.candidate, worktree.base_sha);
        assert!(review.files.is_empty());
        assert_eq!(review.diff_bytes, 0);
        for mode in ["full", "files"] {
            let rendered = render_selected_review_package(
                "wi_zero",
                Some(claims),
                Some(&worktree),
                &serde_json::json!({"delivery":mode}),
            );
            assert!(
                rendered.contains(&format!(
                    "no commits beyond the dispatch base {}",
                    worktree.base_sha
                )),
                "{rendered}"
            );
            assert!(rendered.contains("0 files · +0/-0"), "{rendered}");
            assert!(
                !rendered.contains("src/inherited-")
                    && !rendered.contains("+pub type Inherited")
                    && !rendered.contains("@@"),
                "{rendered}"
            );
            assert!(
                !rendered.contains("first parent") && !rendered.contains("DIFF UNAVAILABLE"),
                "{rendered}"
            );
        }
    }
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}

#[test]
fn failed_dispatch_ancestry_probe_is_unknown_not_rebased() {
    let worktree = delivery_history_fixture("unknown-dispatch-ancestry", "main");
    let candidate = commit_worker_change(&worktree);
    // Exercise both an unintegrated delivery and the first-parent fallback
    // after integration, with the same failed and timed-out probe outcomes.
    for integrated in [false, true] {
        if integrated {
            git_text(
                &worktree.repo_root,
                &["merge", "--no-ff", "-qm", "integrate", "worker"],
            )
            .unwrap();
        }
        for reason in [
            "git ancestry probe failed",
            "command exceeded wall-clock deadline",
        ] {
            let (_, source, dispatch_base_is_not_ancestor) = delivery_review_base_with_ancestry(
                &worktree.path,
                &worktree,
                &candidate,
                |_, _, _| Err(reason.into()),
            )
            .unwrap();
            assert!(!dispatch_base_is_not_ancestor);
            assert!(
                source.contains(&format!("ancestry unknown ({reason})")),
                "{source}"
            );
            assert!(!source.contains("not an ancestor"), "{source}");
            assert!(!source.contains("rebased"), "{source}");
        }
    }
    assert!(git_ancestry(&worktree.path, "missing-commit", &candidate).is_err());
    assert_eq!(
        git_ancestry(&worktree.path, &worktree.base_sha, &candidate),
        Ok(true)
    );
    assert_eq!(
        git_ancestry(&worktree.path, &candidate, &worktree.base_sha),
        Ok(false)
    );
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}

#[test]
fn rebased_delivery_renders_only_worker_commits_and_budgets_the_corrected_diff() {
    let mut worktree = delivery_history_fixture("rebased-history", "main");
    std::fs::write(
        format!("{}/dispatch-only.txt", worktree.path),
        "old dispatch history\n",
    )
    .unwrap();
    worktree.base_sha = budget_fixture_commit(&worktree.path, "dispatch branch ahead of main");
    commit_worker_change(&worktree);
    std::fs::create_dir_all(format!("{}/tests", worktree.repo_root)).unwrap();
    // These upstream files would overflow the review ceiling if the dispatch base
    // were still used. They are deliberately ordinary verification, not generated data.
    for index in 0..5 {
        std::fs::write(
            format!("{}/tests/upstream-{index}.txt", worktree.repo_root),
            "upstream verification evidence\n".repeat(1000),
        )
        .unwrap();
    }
    let newer_main = budget_fixture_commit(&worktree.repo_root, "main advanced");
    // Rebase only the delivery commits, excluding the old dispatch history. A rebase
    // that retains the dispatch base as an ancestor must still use that recorded base.
    git_text(
        &worktree.path,
        &["rebase", "--onto", "main", &worktree.base_sha],
    )
    .unwrap();
    let candidate = git_text(&worktree.path, &["rev-parse", "HEAD"]).unwrap();
    let corrected_diff_bytes = git_bytes(
        &worktree.path,
        &[
            "diff",
            "--no-ext-diff",
            "--no-color",
            "--find-renames",
            "--unified=3",
            &format!("{newer_main}..{candidate}"),
            "--",
        ],
    )
    .unwrap()
    .len();
    let review = git_review(Some(&worktree)).unwrap();
    assert_eq!(
        review.files.len(),
        1,
        "upstream changes must not belong to the delivery"
    );
    assert_eq!(review.base, newer_main);
    assert_eq!(review.diff_bytes, corrected_diff_bytes);
    let header = format!(
            "base {} (merge base with main; recorded dispatch base {} is not an ancestor (rebased delivery))",
            short_sha(&newer_main),
            short_sha(&worktree.base_sha)
        );
    // The public paths selector is mapped to files by the work tool. The range
    // selector retains explicit endpoints; an implicit range uses the delivery base.
    for params in [
        json!({"delivery": "full"}),
        json!({"delivery": "files"}),
        json!({"delivery": "range"}),
        json!({"delivery": "full", "files": ["src/"]}),
        json!({"delivery": "files", "files": ["src/worker.rs"]}),
    ] {
        let rendered = render_selected_review_package("wi_rebased", None, Some(&worktree), &params);
        assert!(rendered.contains(&header), "{params}: {rendered}");
        assert!(rendered.contains("1 files · +1/-1"), "{params}: {rendered}");
        assert!(!rendered.contains("upstream-"), "{params}: {rendered}");
        assert!(
            !rendered.contains("PACKAGE NOT RENDERED"),
            "{params}: {rendered}"
        );
        assert!(!rendered.contains("over budget"), "{params}: {rendered}");
    }
    let budgeted = render_review_package_with_budget("wi_rebased", None, Some(&worktree), 1_000);
    assert!(budgeted.contains("rendered in full"), "{budgeted}");
    let ranged = render_selected_review_package(
        "wi_rebased",
        None,
        Some(&worktree),
        &json!({"delivery": "full", "range": "main..worker", "files": ["src/"]}),
    );
    assert!(ranged.contains("explicit range main..worker"), "{ranged}");
    assert!(ranged.contains("1 files · +1/-1"), "{ranged}");
    assert!(!ranged.contains("upstream-"), "{ranged}");
    // The same branch must remain reviewable after the worker checkout is reclaimed.
    git_text(&worktree.repo_root, &["worktree", "remove", &worktree.path]).unwrap();
    worktree.path = format!("{}/reclaimed", worktree.repo_root);
    let retained = render_review_package("wi_rebased", None, Some(&worktree));
    assert!(retained.contains(&header), "{retained}");
    assert!(retained.contains("1 files · +1/-1"), "{retained}");
    std::fs::remove_dir_all(&worktree.repo_root).unwrap();
}

/// A range or files selection has the same changed-logic budget as the whole
/// delivery; without one, a wide selection fills the reviewer's context.
#[test]
fn legacy_range_selection_over_budget_renders_stats_and_first_hunks_with_the_over_budget_header() {
    let repo = budget_fixture_repo("range-budget");
    std::fs::create_dir_all(format!("{repo}/src")).unwrap();
    for index in 0..6 {
        let base: String = (0..1000)
            .map(|line| format!("let line_{line} = {line};\n"))
            .collect();
        std::fs::write(format!("{repo}/src/logic_{index}.rs"), base).unwrap();
    }
    let base = budget_fixture_commit(&repo, "base");
    // Each file gets a one-line first hunk and a 300-line tail hunk: ~6k tokens per file
    // in full, ~36k across the six, so only the budget keeps the selection under it.
    for index in 0..6 {
        let candidate: String = (0..1000)
            .map(|line| match line {
                0 => format!("let FIRST_HUNK_MARKER_{index} = 0;\n"),
                400..=699 => {
                    format!("let TAIL_MARKER_{index}_{line} = padding_padding_padding_{line};\n")
                }
                _ => format!("let line_{line} = {line};\n"),
            })
            .collect();
        std::fs::write(format!("{repo}/src/logic_{index}.rs"), candidate).unwrap();
    }
    budget_fixture_commit(&repo, "candidate");
    let worktree = budget_fixture_worktree(&repo, base.clone());
    let all_files = (0..6)
        .map(|index| format!("src/logic_{index}.rs"))
        .collect::<Vec<_>>();
    for params in [
        json!({"delivery": "range", "range": format!("{base}..HEAD")}),
        json!({"delivery": "range", "files": all_files}),
    ] {
        let rendered =
            render_selected_review_package("wi_range_budget", None, Some(&worktree), &params);
        assert!(
            rendered.contains("6 files · +1806/-1806")
                && rendered.contains("abbreviated: over the 64 KiB reply budget"),
            "{params}: {}",
            &rendered[..rendered.len().min(600)]
        );
        for index in 0..6 {
            assert!(rendered.contains(&format!("src/logic_{index}.rs  +301/-301")));
            assert!(rendered.contains(&format!("+let FIRST_HUNK_MARKER_{index} = 0;")));
            assert!(rendered.contains(&format!(
                "remaining hunks: read it with paths: [\"src/logic_{index}.rs\"]"
            )));
        }
        assert!(!rendered.contains("TAIL_MARKER"));
        assert!(rendered.len() <= DELIVERY_REVIEW_BYTE_BUDGET);
    }
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn work_show_selected_delivery_budgets_the_selected_diff_and_one_tool_copy() {
    let repo = budget_fixture_repo("selected-tool-budget");
    std::fs::create_dir_all(format!("{repo}/src")).unwrap();
    let paths = (0..18)
        .map(|index| format!("src/logic_{index:02}.rs"))
        .collect::<Vec<_>>();
    let original = (0..180)
        .map(|line| format!("// line {line:03}\n"))
        .collect::<String>();
    for path in &paths {
        std::fs::write(format!("{repo}/{path}"), &original).unwrap();
    }
    let base = budget_fixture_commit(&repo, "base");
    for (index, path) in paths.iter().enumerate() {
        let changed = (0..180)
            .map(|line| match line {
                0 => format!("// first hunk {index:02}\n"),
                60..=142 => format!("// tail {index:02} {line:03} {}\n", "x".repeat(30)),
                _ => format!("// line {line:03}\n"),
            })
            .collect::<String>();
        std::fs::write(format!("{repo}/{path}"), changed).unwrap();
    }
    budget_fixture_commit(&repo, "candidate");
    let mut args = vec!["diff", "--no-color", "--no-ext-diff", &base, "HEAD", "--"];
    args.extend(paths[..6].iter().map(String::as_str));
    let raw_bytes = git_bytes(&repo, &args).unwrap().len();
    assert!((31_000..33_000).contains(&raw_bytes), "{raw_bytes} bytes");

    let worktree = budget_fixture_worktree(&repo, base);
    let render = |params| {
        let fallback = OnceCell::new();
        render_selected_review_package_for(
            "wi_path_budget",
            None,
            Some(&worktree),
            &params,
            false,
            None,
            Some(ReviewDeliveryContext {
                internal_docs_json: "[]",
                path_history: None,
                tool_fallback: Some(&fallback),
                evidence_summary: None,
                claims_source: None,
                full_review: None,
                next_offset: None,
                whole_files: false,
            }),
        )
    };
    let whole = render(json!({"delivery": "full"}));
    assert!(whole.contains("18 files · +1512/-1512"));
    let wide = render(json!({"delivery": "full", "files": paths[..12]}));
    assert!(wide.contains("12 files · +1008/-1008"));
    for (partial, file_count) in [(&whole, 18), (&wide, 12)] {
        let shown = (0..file_count)
            .take_while(|index| partial.contains(&format!("+// tail {index:02} 142")))
            .count();
        assert!(shown > 0 && shown < file_count);
        assert!(partial.contains(&format!("{shown} of {file_count} files shown")));
        for index in shown..file_count {
            assert!(!partial.contains(&format!("+// first hunk {index:02}")));
            assert!(!partial.contains(&format!("+// tail {index:02}")));
        }
        let calls: Vec<_> = partial
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .collect();
        assert_eq!(calls.len(), file_count - shown);
        for (call, path) in calls.iter().zip(&paths[shown..file_count]) {
            assert_eq!(call["paths"], json!([path]));
        }
        assert!(partial.len() <= DELIVERY_REVIEW_BYTE_BUDGET);
    }

    let narrow = render(json!({"delivery": "full", "files": paths[..6]}));
    std::fs::remove_dir_all(repo).unwrap();
    assert!(narrow.contains("6 files · +504/-504"));
    assert!(
        narrow.contains("rendered in full"),
        "{}",
        narrow.lines().nth(1).unwrap()
    );
    for index in 0..6 {
        assert!(narrow.contains(&format!("+// tail {index:02} 142")));
    }
    assert!(!narrow.contains("src/logic_06.rs"));
    assert!(narrow.len() <= DELIVERY_REVIEW_BYTE_BUDGET);
    for rendered in [&narrow, &wide] {
        let summary = rendered.lines().nth(1).unwrap();
        let kib = rendered.len() / 1024;
        assert!(
            summary.contains(&format!("~{kib} KiB rendered")),
            "{summary}"
        );
    }
}

#[test]
fn work_show_full_review_groups_a_many_file_pin_move() {
    let repo = budget_fixture_repo("pin-move");
    let paths: Vec<_> = (0..48).map(|i| format!("pins/fixture-{i:02}.rs")).collect();
    let odd = "pins/odd.rs";
    std::fs::create_dir(Path::new(&repo).join("pins")).unwrap();
    let write = |path, pin| std::fs::write(Path::new(&repo).join(path), pin).unwrap();
    for path in &paths {
        write(path.as_str(), "const PIN: &str = \"/old/shared\";\n");
    }
    write(odd, "const LIMIT: usize = 1;\n");
    let base = budget_fixture_commit(&repo, "base");
    for path in &paths {
        write(path.as_str(), "const PIN: &str = \"/new/shared\";\n");
    }
    write(odd, "const LIMIT: usize = 2;\n");
    budget_fixture_commit(&repo, "candidate");
    let worktree = budget_fixture_worktree(&repo, base);
    let slot = std::cell::RefCell::new(None);
    render_selected_review_package_for(
        "wi_pin_move",
        None,
        Some(&worktree),
        &json!({"delivery":"full"}),
        false,
        None,
        Some(ReviewDeliveryContext {
            internal_docs_json: "[]",
            path_history: None,
            tool_fallback: None,
            evidence_summary: None,
            claims_source: None,
            full_review: Some(&slot),
            next_offset: None,
            whole_files: true,
        }),
    );
    std::fs::remove_dir_all(repo).unwrap();
    let plan = slot.into_inner().unwrap();
    // The full-review plan gets the budget left after the work-show envelope.
    let budget = 6 * 1024;
    let output = plan
        .render(
            budget,
            crate::tool_result_pages::MAX_MODEL_VISIBLE_LINES - 1,
        )
        .unwrap_or_else(|| plan.fallback());
    assert!(output.contains("rendered in full"), "{output}");
    assert_eq!(output.matches("+const PIN:").count(), 1, "{output}");
    assert_eq!(output.matches("-const PIN:").count(), 1, "{output}");
    let group = output
        .lines()
        .find(|line| line.contains(&paths[0]))
        .unwrap();
    for path in paths {
        assert!(group.contains(&path), "missing {path} in group: {group}");
    }
    assert!(output.contains("pins/odd.rs  +1/-1"), "{output}");
    assert!(output.contains("-const LIMIT: usize = 1;"), "{output}");
    assert!(output.contains("+const LIMIT: usize = 2;"), "{output}");
    assert!(encoded_text_bytes(&output) - 2 <= budget);
    assert!(output.len() <= DELIVERY_REVIEW_BYTE_BUDGET);
}

#[test]
fn work_show_full_review_groups_bodies_without_crossing_tiers() {
    let shared = "-old pin\n+new pin";
    let review = review(vec![
        file("tests/a.rs", format!("@@ -2 +2 @@ test_one\n{shared}")),
        file("tests/b.rs", format!("@@ -4 +4 @@ test_two\n{shared}")),
        file("src/auth-a.rs", format!("@@ -1 +1 @@\n{shared}")),
        file("src/auth-b.rs", format!("@@ -1 +1 @@\n{shared}")),
        file(
            "src/a.rs",
            format!("@@ -1 +1 @@\n{shared}\n@@ -12 +12 @@\n-old logic\n+new logic"),
        ),
        file("src/b.rs", format!("@@ -3 +3 @@ logic\n{shared}")),
        file("src/whitespace.rs", format!("@@ -3 +3 @@\n{shared} ")),
    ]);
    let output = full_review_fixture_plan(&review, String::new())
        .render(usize::MAX, usize::MAX)
        .unwrap();
    let (_, body) = output.split_once("[1 VERIFICATION CODE]").unwrap();
    let (verification, body) = body.split_once("[2 TRUST BOUNDARY]").unwrap();
    let (boundary, logic) = body.split_once("[3 CHANGED LOGIC]").unwrap();
    for (tier, paths) in [
        (verification, ["tests/a.rs", "tests/b.rs"]),
        (boundary, ["src/auth-a.rs", "src/auth-b.rs"]),
        (logic, ["src/a.rs", "src/b.rs"]),
    ] {
        let group = tier.lines().find(|line| line.contains(paths[1])).unwrap();
        assert!(group.contains(paths[0]), "{tier}");
        assert_eq!(
            tier.lines().filter(|line| *line == "    +new pin").count(),
            1
        );
    }
    assert!(logic.contains("  src/a.rs  +1/-1\n    @@ -12 +12 @@\n    -old logic\n    +new logic"));
    assert!(
        logic.contains("  src/whitespace.rs  +1/-1\n    @@ -3 +3 @@\n    -old pin\n    +new pin ")
    );
    assert!(!output.contains("test_one") && !output.contains("test_two"));

    let move_verification = render_tier(
        &review.files,
        ReviewTier::Verification,
        TierRenderMode::GroupedFull,
        FileLimits::UNNAMED,
    );
    assert_eq!(move_verification.matches("+new pin").count(), 1);
    assert!(move_verification
        .lines()
        .any(|line| line.contains("tests/a.rs, tests/b.rs")));
}

fn full_review_fixture_plan(review: &GitReview, claims: String) -> FullReviewPlan {
    let id = "wi_full";
    FullReviewPlan::new(
        id,
        review,
        format!("DELIVERY {id}\n~"),
        claims,
        claims_page::ClaimsSource { id, range: None },
        false,
        DELIVERY_REVIEW_BYTE_BUDGET,
    )
}

#[test]
fn work_show_full_review_caps_the_group_path_list_with_an_exact_count() {
    let paths: Vec<_> = (0..48)
        .map(|i| format!("tests/{i:02}-{}/pin.rs", "x".repeat(180)))
        .collect();
    let review = review(
        paths
            .iter()
            .map(|path| file(path, "@@ -1 +1 @@\n-old pin\n+new pin".into()))
            .collect(),
    );
    let output = full_review_fixture_plan(&review, String::new())
        .render(usize::MAX, usize::MAX)
        .unwrap();
    let group = output
        .lines()
        .find(|line| line.contains(&paths[0]))
        .unwrap();
    let shown = paths
        .iter()
        .filter(|path| group.contains(path.as_str()))
        .count();
    assert!(shown > 1 && shown < paths.len());
    assert!(group.ends_with(&format!("… (+{})", paths.len() - shown)));
    assert_eq!(output.matches("+new pin").count(), 1);
    assert!(output.len() <= DELIVERY_REVIEW_BYTE_BUDGET);
}

#[test]
fn work_show_full_review_can_defer_path_calls_without_losing_claims_paging() {
    let review = review(
        (0..49)
            .map(|i| {
                file(
                    &format!("src/unique-{i:02}.rs"),
                    format!("@@ -1 +1 @@\n-const PIN: &str = \"/old/pin-{i:02}\";\n+const PIN: &str = \"/new/pin-{i:02}\";"),
                )
            })
            .collect(),
    );
    let plan = full_review_fixture_plan(&review, "Claimed a verification result.\n".repeat(400));
    let budget = 5 * 1024;
    let page = plan.render_page(budget, 150).unwrap();
    assert!(page.text.contains("partial:"), "{}", page.text);
    assert!(page.text.contains("+const PIN: &str = \"/new/pin-00\";"));
    assert!(!page.text.contains("+const PIN: &str = \"/new/pin-48\";"));
    let inventory = page
        .text
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|call| call["delivery"] == "files")
        .unwrap();
    assert_eq!(
        inventory["range"],
        format!("{}..{}", review.base, review.candidate)
    );
    assert!(page.next_offset.is_some());
    assert!(encoded_text_bytes(&page.text) - 2 <= budget);
    assert!(page.text.bytes().filter(|&b| b == b'\n').count() <= 150);
}

#[test]
fn work_show_full_review_uses_whole_files_even_when_hunks_span_tiers() {
    let bulk = format!(
        "@@ -0,0 +1,3000 @@\n{}",
        "+bulk content occupying a long line\n".repeat(3000)
    );
    let review = review(vec![
        file("src/bulk.rs", bulk.clone()),
        file("src/auth.rs", "@@ -1 +1 @@\n-old\n+boundary change".into()),
        file("src/mixed.rs", "@@ -1 +1 @@\n-old\n+mixed production\n@@ -12 +12 @@\n-old\n+#[test]\n+fn mixed_test() {}".into()),
        file("tests/quick.rs", "@@ -1 +1 @@\n-old\n+test change".into()),
        file("src/after.rs", "@@ -1 +1 @@\n-old\n+later logic change".into()),
    ]);
    let claims = json!({"verified": ["one unique claim"]});
    let output = render_git_review_mode_with_internal_docs(
        "wi_full",
        &claims,
        &review,
        30_000,
        true,
        false,
        Some(ReviewDeliveryContext {
            internal_docs_json: "[]",
            path_history: None,
            tool_fallback: None,
            evidence_summary: None,
            claims_source: None,
            full_review: None,
            next_offset: None,
            whole_files: true,
        }),
    );
    assert!(output.contains("3 of 5 files shown"));
    let (_, body) = output.split_once("[1 VERIFICATION CODE]").unwrap();
    let (verification, body) = body.split_once("[2 TRUST BOUNDARY]").unwrap();
    let (boundary, logic) = body.split_once("[3 CHANGED LOGIC]").unwrap();
    assert!(verification.contains("+fn mixed_test() {}") && verification.contains("+test change"));
    assert!(boundary.contains("+boundary change"));
    assert!(logic.contains("+mixed production"));
    assert!(!output.contains("+bulk content") && !output.contains("+later logic change"));
    assert!(output.contains(&format!("{} bytes of diff\n", bulk.len())));
    assert_eq!(output.matches("one unique claim").count(), 1);
    let calls: Vec<Value> = output
        .lines()
        .filter_map(|line| serde_json::from_str(line).ok())
        .collect();
    assert_eq!(calls.len(), 2);
    for (call, path) in calls.iter().zip(["src/bulk.rs", "src/after.rs"]) {
        assert_eq!(
            *call,
            json!({"action":"show", "id":"wi_full", "delivery":"full", "range":format!("{}..{}", review.base, review.candidate), "paths":[path]})
        );
    }
}

#[test]
fn work_show_unselected_single_file_too_large_to_fit_reports_the_reason() {
    let repo = budget_fixture_repo("whole-file-too-large");
    std::fs::write(format!("{repo}/base.txt"), "base\n").unwrap();
    let base = budget_fixture_commit(&repo, "base");
    std::fs::write(
        format!("{repo}/oversized.rs"),
        "// oversized file body\n".repeat(4_000),
    )
    .unwrap();
    budget_fixture_commit(&repo, "candidate");
    let worktree = budget_fixture_worktree(&repo, base);
    let output = render_selected_review_package(
        "wi_full",
        None,
        Some(&worktree),
        &json!({"delivery":"full"}),
    );
    std::fs::remove_dir_all(repo).unwrap();
    assert!(
        output.contains("PACKAGE NOT RENDERED:") && output.contains("not even one whole file fits"),
        "{output}"
    );
    assert!(!output.contains("+// oversized file body"));
    assert!(output.contains(r#""paths":["oversized.rs"]"#));
}

/// Generated results are not verification code even under tests/, and a few
/// long ones would fill most of a reply. They render as a stat line that says how to read them, unless named.
#[test]
fn generated_json_under_tests_renders_as_a_stat_line_unless_named_in_files() {
    let repo = budget_fixture_repo("generated-data");
    std::fs::create_dir_all(format!("{repo}/tests/fixtures")).unwrap();
    std::fs::create_dir_all(format!("{repo}/src")).unwrap();
    std::fs::write(format!("{repo}/src/lib.rs"), "fn before() {}\n").unwrap();
    let base = budget_fixture_commit(&repo, "base");
    let recorded: String = (0..3000).map(|n| format!("{{\"n\":{n}}}\n")).collect();
    std::fs::write(format!("{repo}/tests/recorded_run.json"), recorded).unwrap();
    let small: String = (0..20).map(|n| format!("{{\"case\":{n}}}\n")).collect();
    std::fs::write(format!("{repo}/tests/fixtures/small.json"), small).unwrap();
    std::fs::write(format!("{repo}/src/lib.rs"), "fn after() {}\n").unwrap();
    budget_fixture_commit(&repo, "candidate");
    let worktree = budget_fixture_worktree(&repo, base.clone());

    let stat_line = "    not rendered: generated data, 3000 lines; narrow with paths: [\"tests/recorded_run.json\"] to read it";
    for rendered in [
        render_review_package_with_budget("wi_generated", None, Some(&worktree), 30_000),
        render_selected_review_package(
            "wi_generated",
            None,
            Some(&worktree),
            &json!({"range": format!("{base}..HEAD")}),
        ),
    ] {
        assert!(
            rendered.contains("tests/recorded_run.json  +3000/-0"),
            "{rendered}"
        );
        assert!(rendered.contains(stat_line), "{rendered}");
        assert!(!rendered.contains("+{\"n\":2999}"));
        assert!(rendered.contains("1 files abbreviated to stat lines (generated data"));
        assert!(
            rendered.contains("[1 VERIFICATION CODE]  (complete except files marked not rendered)")
        );
        // Small data and the logic change still render; the generated file is a stat line.
        assert!(rendered.contains("+{\"case\":19}"));
        assert!(rendered.contains("+fn after() {}"));
        assert!(
            rendered.contains("partial: 1 files abbreviated to stat lines"),
            "{rendered}"
        );
        assert!(!rendered.contains("rendered in full"), "{rendered}");
    }

    let named = render_selected_review_package(
        "wi_generated",
        None,
        Some(&worktree),
        &json!({"range": format!("{base}..HEAD"), "files": ["tests/recorded_run.json"]}),
    );
    assert!(named.contains("1 files · +3000/-0"), "{named}");
    assert!(named.contains("+{\"n\":0}") && named.contains("+{\"n\":2999}"));
    assert!(!named.contains("not rendered"));
    assert!(named.contains("[1 VERIFICATION CODE]  (always complete)"));
    assert!(named.len() <= DELIVERY_REVIEW_BYTE_BUDGET);
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn generated_data_needs_size_and_a_data_extension_or_output_directory() {
    let sized = |path: &str, lines: u64| DiffFile {
        path: path.to_string(),
        rename_from: None,
        insertions: lines,
        deletions: 0,
        hunks: String::new(),
        cfg_test_regions: vec![],
    };
    assert!(is_generated_data(&sized("tests/recorded.json", 301)));
    assert!(is_generated_data(&sized("bench/out.CSV", 5_000)));
    assert!(is_generated_data(&sized("research/results/run.txt", 400)));
    assert!(is_generated_data(&DiffFile {
        rename_from: Some("old.json".into()),
        ..sized("artifacts/new.jsonl", 400)
    }));
    assert!(!is_generated_data(&sized("tests/recorded.json", 300)));
    assert!(!is_generated_data(&sized("assets/tool.schema.json", 5_000)));
    assert!(!is_generated_data(&sized("src/artifacts/store.rs", 5_000)));
    assert!(!is_generated_data(&sized("tests/big_suite.rs", 5_000)));
}

/// Every show reply stays under the ceiling, whatever it contains: one
/// huge verification file, the same file named on its own, or many files
/// that each fit but together do not.
#[test]
fn no_show_reply_exceeds_the_emission_ceiling() {
    let huge_suite = file(
        "tests/huge_suite.rs",
        format!(
            "@@ -0,0 +1,60000 @@\n{}",
            (0..60_000)
                .map(|line| format!("+assert_eq!(value_{line}, {line});"))
                .collect::<Vec<_>>()
                .join("\n")
        ),
    );
    let logic = file("src/logic.rs", "@@ -1 +1 @@\n-old\n+LOGIC_BODY".to_string());
    let moderate = (0..6)
        .map(|index| {
            file(
                &format!("tests/moderate_{index}.rs"),
                format!(
                    "@@ -0,0 +1,800 @@\n{}",
                    (0..800)
                        .map(|line| format!("+assert_eq!(moderate_{index}_{line}, {line});"))
                        .collect::<Vec<_>>()
                        .join("\n")
                ),
            )
        })
        .collect::<Vec<_>>();
    let claims = json!({});
    let whole = render_git_review_mode(
        "wi_ceiling",
        &claims,
        &review(vec![huge_suite.clone(), logic.clone()]),
        30_000,
        true,
        false,
    );
    assert!(whole.contains("tests/huge_suite.rs  +60000/-0\n    not rendered: 60000 lines; narrow with paths: [\"tests/huge_suite.rs\"] to read it"), "{whole}");
    assert!(whole.contains("+LOGIC_BODY"));
    assert!(!whole.contains("value_59999"));
    let named_alone = render_git_review_mode(
        "wi_ceiling",
        &claims,
        &review(vec![huge_suite]),
        30_000,
        false,
        true,
    );
    assert!(
        named_alone
            .contains("not rendered: 60000 lines exceeds the 64 KiB reply budget on its own"),
        "{named_alone}"
    );
    let summed = render_git_review_mode(
        "wi_ceiling",
        &claims,
        &review(moderate.into_iter().chain([logic]).collect()),
        30_000,
        false,
        false,
    );
    assert!(summed.contains("PACKAGE NOT RENDERED"), "{summed}");
    let capped_refusal = cap_tool_reply(json!({ "deliveryReview": summed.clone() }));
    assert_eq!(capped_refusal["deliveryReview"], summed);
    assert!(capped_refusal.get("replyTruncation").is_none());
    for reply in [whole, named_alone, summed] {
        assert!(
            reply.len() <= DELIVERY_REVIEW_BYTE_BUDGET,
            "~{} bytes",
            reply.len()
        );
    }
}

/// Regression: `delivery="full"` with five named test files once printed
/// "rendered in full" (~30 KiB) and then cut the third file mid-line
/// ("... [truncated; use a narrower work.show selection]"), forcing
/// one-file reads. The header and the cap now share one byte budget, so
/// "in full" always survives the cap intact.
#[test]
fn in_full_header_survives_the_reply_cap() {
    // ~6 KiB per file, ~28 KiB total: past the old 16 KiB string cap and
    // under the 64 KiB delivery budget. The budget is spelled literally
    // (rather than naming the shared constant) so this test also compiles
    // on the pre-fix code it guards against.
    let files = (0..5)
        .map(|index| {
            let body = (0..150)
                .map(|line| format!("+assert_eq!(watch_{index}_{line}, {line});"))
                .collect::<Vec<_>>()
                .join("\n");
            file(
                &format!("tests/watch_support_{index}.rs"),
                format!("@@ -0,0 +1,150 @@\n{body}"),
            )
        })
        .collect::<Vec<_>>();
    let rendered = render_git_review_mode(
        "wi_cap_parity",
        &json!({}),
        &review(files),
        30_000,
        false,
        true,
    );
    assert!(rendered.contains("rendered in full"), "{rendered}");
    assert!(!rendered.contains("not rendered"), "{rendered}");
    assert!(
        rendered.len() > 16 * 1024 && rendered.len() <= 64 * 1024,
        "reproduces the 16-64 KiB window the cap used to cut: {} bytes",
        rendered.len()
    );
    let capped = cap_tool_reply(json!({ "deliveryReview": rendered.clone() }));
    assert!(
        capped.get("replyTruncation").is_none(),
        "in-full reply must survive the cap: {capped}"
    );
    let kept = capped["deliveryReview"]
        .as_str()
        .expect("deliveryReview stays a string");
    assert_eq!(kept, rendered, "cap must not cut an in-full header");
    assert!(!kept.contains("[truncated;"), "{kept}");
}

#[test]
fn quote_heavy_full_delivery_fits_the_serialized_tool_reply() {
    let files = (0..5)
        .map(|index| {
            let line = format!("+const S: &str = \"{}\";\n", r#"\""#.repeat(19));
            file(
                &format!("tests/quoted_{index}.rs"),
                format!("@@ -0,0 +1,200 @@\n{}", line.repeat(200)),
            )
        })
        .collect();
    let review = review(files);
    let full_body = render_doctrine_sections(
        &review.files,
        true,
        FileLimits::UNNAMED,
        FileLimits::UNNAMED,
    );
    assert!((60 * 1024..63 * 1024).contains(&full_body.len()));
    assert!(serde_json::to_string(&full_body).unwrap().len() > 65_536);

    let fallback = std::cell::OnceCell::new();
    let shown = render_git_review_mode_with_internal_docs(
        "wi_quoted",
        &json!({}),
        &review,
        30_000,
        true,
        false,
        Some(ReviewDeliveryContext {
            internal_docs_json: "[]",
            path_history: None,
            tool_fallback: Some(&fallback),
            evidence_summary: None,
            claims_source: None,
            full_review: None,
            next_offset: None,
            whole_files: false,
        }),
    );
    let result = crate::tool_result_pages::result(
        format!("Work item wi_quoted\n{shown}"),
        None,
        Some(cap_tool_reply(json!({ "deliveryReview": shown }))),
    );
    let bytes = serde_json::to_vec(&result).unwrap().len();
    assert!(
        bytes < 65_536,
        "serialized delivery reply was {bytes} bytes"
    );
    let text = result["content"][0]["text"].as_str().unwrap();
    assert!(!text.contains("rendered in full"), "{text}");
    assert!(text.contains(r#""paths":["tests/quoted_0.rs"]"#), "{text}");
    assert!(text.contains(r#""paths":["tests/quoted_4.rs"]"#), "{text}");
    assert!(text.ends_with("Complete inventory (opt-in): work show with delivery: \"files\".\n"));

    let selected_fallback = std::cell::OnceCell::new();
    let selected = render_git_review_mode_with_internal_docs(
        "wi_quoted",
        &json!({}),
        &review,
        30_000,
        false,
        true,
        Some(ReviewDeliveryContext {
            internal_docs_json: "[]",
            path_history: None,
            tool_fallback: Some(&selected_fallback),
            evidence_summary: None,
            claims_source: None,
            full_review: None,
            next_offset: None,
            whole_files: false,
        }),
    );
    let notice = selected
        .lines()
        .find(|line| line.starts_with("PACKAGE NOT RENDERED:"))
        .unwrap();
    let (_, measured) = notice.split_once("encoded review is ").unwrap();
    let bytes = measured
        .split_whitespace()
        .next()
        .unwrap()
        .parse::<usize>()
        .unwrap();
    assert!(bytes > 64 * 1024, "{notice}");
    assert!(
        notice.contains(&format!(
            "over its {}-byte limit",
            crate::tool_result_pages::PAGE_BYTES
        )),
        "{notice}"
    );
}

#[cfg(unix)]
mod diff_patch_tests;
mod rebased_delivery_tests;

#[test]
fn mutation_evidence_paths_accept_every_source_language() {
    for path in [
        "Sources/App/Classifier.swift",
        "app/src/main/Classifier.kt",
        "crates/core/src/classifier.rs",
    ] {
        assert_eq!(
            evidence_path(&format!(
                "{path} | 2 +-; git diff --stat against index: non-empty"
            )),
            Some(path.to_string())
        );
    }
    assert_eq!(evidence_path("docs/notes.md | 2 +-"), None);
    assert_eq!(evidence_path("a:1"), Some("a".to_owned()));
}
