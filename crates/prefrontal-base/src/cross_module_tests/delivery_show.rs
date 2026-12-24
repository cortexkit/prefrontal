use crate::delivery_review::fixture::{
    budget_fixture_commit, budget_fixture_repo, budget_fixture_worktree,
};
use crate::delivery_review::git::git_text;
use crate::delivery_review::path_history::DeliveryPathHistory;
use crate::delivery_review::*;
use serde_json::json;
use std::cell::OnceCell;
use std::path::Path;

#[test]
fn work_show_full_uses_checkout_backed_evidence_summary() {
    let path = "crates/cerebellum-computer/src/app_state/picture_text/contract.rs";
    let missing_path = "crates/cerebellum-computer/src/app_state/picture_text/uncommitted.rs";
    let parent = "crates/cerebellum-computer/src/app_state/picture_text";
    let dir = prefrontal_test_support::ScratchDir::new("mutation-review-summary");
    let repo = dir.path().to_str().unwrap();
    git_text(repo, &["init", "-q"]).unwrap();
    std::fs::create_dir_all(dir.path().join(parent)).unwrap();
    std::fs::write(
        dir.path().join(path),
        format!("{}    let outlines = cached_outlines;\n", "\n".repeat(75)),
    )
    .unwrap();
    git_text(repo, &["add", path]).unwrap();
    git_text(
        repo,
        &[
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.org",
            "commit",
            "-qm",
            "delivery",
        ],
    )
    .unwrap();
    let candidate = git_text(repo, &["rev-parse", "HEAD"]).unwrap();
    std::fs::write(dir.path().join(missing_path), "fn candidate() {}\n").unwrap();
    let evidence = [
        "crates/cerebellum-computer/src/app_state/picture_text/contract.rs:76: let outlines = passes.outlines(bgra, width, height);".to_owned(),
        format!("{path}:76"),
        format!("{missing_path}:76: let outlines = passes.outlines(bgra, width, height);"),
        format!("{path}:0: let outlines = passes.outlines(bgra, width, height);"),
        format!("{path}:-76: let outlines = passes.outlines(bgra, width, height);"),
        format!("{parent}:76"),
        format!("{path}: let outlines = passes.outlines(bgra, width, height);"),
    ].map(|applied| {
        json!({
            "control": "mutate outlines",
            "expected_red": "guard",
            "captured_output": "test guard ... FAILED",
            "applied_evidence": applied,
            "outcome": "reddened",
        })
    });
    let summary = OnceCell::new();
    let claims = render_git_review_with_internal_docs(
        "wi_evidence",
        &json!({"mutation_evidence": evidence}),
        &GitReview {
            repo: repo.into(),
            base: candidate.clone(),
            candidate,
            base_source: "test base".into(),
            tree_state: "clean".into(),
            uncommitted_work: None,
            files: vec![],
            insertions: 0,
            deletions: 0,
            diff_bytes: 0,
        },
        review_budget(),
        Some(ReviewDeliveryContext {
            internal_docs_json: "[]",
            path_history: None,
            tool_fallback: None,
            evidence_summary: Some(&summary),
            claims_source: None,
            full_review: None,
            next_offset: None,
            whole_files: false,
        }),
    );
    let input = json!({"value": {
        "item": {"id": "wi_evidence", "status": "in_progress"},
        "delivery": {"mutationEvidence": evidence},
        "deliveryReview": claims,
    }, "delivery": "full", "now_ms": 0});
    let shown =
        crate::work_view_render::render_show(&input, Some(*summary.get().unwrap())).unwrap();
    let shown = shown["rendered_text"].as_str().unwrap();
    let control = |index| {
        let prefix = format!("  mutation_evidence[{index}]:");
        shown
            .lines()
            .find(|line| line.starts_with(&prefix))
            .unwrap()
    };
    for index in [1, 2, 7] {
        assert!(control(index).ends_with("outcome: reddened"), "{shown}");
    }
    for index in 3..=6 {
        assert!(
            control(index).contains("applied evidence doesn't name a delivered file"),
            "{shown}"
        );
    }
    assert!(shown.contains("EVIDENCE: 7 controls; 3 reddened; 4 claimed but not verified · full controls under WORKER CLAIMS"), "{shown}");
}

#[test]
fn delivery_review_long_claims_leave_room_for_three_small_diffs() {
    let repo = budget_fixture_repo("long-claims");
    let paths = ["alpha.rs", "beta.rs", "gamma.rs"];
    for path in paths {
        std::fs::write(format!("{repo}/{path}"), "fn before() {}\n").unwrap();
    }
    let base = budget_fixture_commit(&repo, "base");
    for path in paths {
        let name = path.strip_suffix(".rs").unwrap();
        std::fs::write(format!("{repo}/{path}"), format!("fn {name}() {{}}\n")).unwrap();
    }
    budget_fixture_commit(&repo, "candidate");
    let worktree = budget_fixture_worktree(&repo, base);
    let checks = (0..100)
        .map(|index| format!("check {index:02} passed {}", "é".repeat(400)))
        .collect::<Vec<_>>();
    let claims = format!(
        "<alfonso_background_result>{}</alfonso_background_result>",
        json!({"changed_files": paths, "notes": ["checked three files"], "verified": checks})
    );
    assert!(claims.len() > 64 * 1024);
    let render = |params| {
        render_selected_review_package_with_checkout_and_internal_docs(
            "wi_long_claims",
            Some(&claims),
            Some(&worktree),
            &params,
            "bg_long_claims",
            None,
            false,
            "[]",
            None,
            Some(&std::cell::OnceCell::new()),
            None,
            None,
            None,
            None,
        )
    };
    let targeted = render(json!({"delivery": "full", "files": paths}));
    let full = render(json!({"delivery": "full"}));
    for (label, text) in [("selected", &targeted), ("unfiltered", &full)] {
        assert!(!text.contains("PACKAGE NOT RENDERED"), "{label}");
        for hunk in ["+fn alpha()", "+fn beta()", "+fn gamma()"] {
            assert!(text.contains(hunk), "{label}: missing {hunk}");
        }
    }
    let expected = render_worker_claims(&delivery_claims(Some(&claims)));
    assert!(!targeted.contains("Worker claims shortened:"));
    assert!(targeted
        .contains(r#"{"action":"show","delivery":"full","id":"bg_long_claims","offset":0}"#));

    let claims_start = full.find("[4 WORKER CLAIMS]").unwrap();
    let (prefix, notice) = full[claims_start..]
        .split_once("\nWorker claims shortened: ")
        .unwrap();
    assert!(expected.starts_with(prefix));
    assert!(!prefix.is_empty());
    let mut offset = prefix.len();
    let mut recovered = prefix.to_owned();
    assert!(notice.starts_with(&format!(
        "{} bytes left out; read the rest with offset {offset}",
        expected.len() - offset
    )));
    for _ in 0..10 {
        let page = render(json!({"delivery": "full", "offset": offset}));
        let shown = crate::work_view_render::dispatch(
            "work.render_show",
            &json!({
                "delivery": "full", "offset": offset, "now_ms": 0,
                "value": {"item": {"title": "Review work"}, "deliveryReview": page},
            }),
        )
        .unwrap();
        assert!(
            shown["rendered_text"].as_str() == Some(page.as_str()),
            "render.show added content to the claims page"
        );
        assert!(!page.contains("[3 CHANGED LOGIC]"));
        let (excerpt, next) = page
            .split_once("\nWorker claims shortened: ")
            .unwrap_or((&page, ""));
        assert!(!excerpt.is_empty());
        recovered.push_str(excerpt);
        offset += excerpt.len();
        if next.is_empty() {
            break;
        }
        assert!(next.starts_with(&format!(
            "{} bytes left out; read the rest with offset {offset}",
            expected.len() - offset
        )));
    }
    std::fs::remove_dir_all(&repo).unwrap();
    assert!(
        recovered == expected,
        "claims did not round-trip: recovered {} of {} bytes",
        recovered.len(),
        expected.len()
    );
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
