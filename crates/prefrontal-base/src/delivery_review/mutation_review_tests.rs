use super::*;
use serde_json::json;

#[test]
fn mutation_render_skips_cargo_for_reddened_rows_and_exact_paths() {
    let dir = prefrontal_test_support::ScratchDir::new("mutation-review-paths");
    let repo = dir.path().to_str().unwrap();
    git_text(repo, &["init", "-q"]).unwrap();
    std::fs::create_dir(dir.path().join("src")).unwrap();
    for path in ["src/first.rs", "src/second.rs"] {
        std::fs::write(dir.path().join(path), "fn candidate() {}\n").unwrap();
    }
    git_text(repo, &["add", "src"]).unwrap();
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
    let row = |path, outcome, status| {
        json!({
            "control": "mutation control",
            "expected_red": "guard",
            "captured_output": format!("test guard ... {status}"),
            "applied_evidence": format!("{path}: fn candidate() {{ return; }}"),
            "outcome": outcome,
        })
    };
    let mut evidence = vec![
        row("src/first.rs", "reddened", "FAILED"),
        row("src/second.rs", "reddened", "FAILED"),
    ];
    let render_and_check = |evidence: &[Value]| {
        MUTATION_GIT_LOOKUPS.with(|count| count.set(0));
        CARGO_TARGET_LOADS.with(|count| count.set(0));
        let (rendered, _) = render_worker_claims_at(
            &json!({"mutation_evidence": evidence}),
            Some(repo),
            Some(&candidate),
        );
        assert!(!rendered.contains("applied evidence doesn't name a delivered file"));
        assert!(!rendered.contains("UNFALSIFIED"));
        assert_eq!(CARGO_TARGET_LOADS.with(std::cell::Cell::get), 0);
        assert_eq!(MUTATION_GIT_LOOKUPS.with(std::cell::Cell::get), 2);
    };
    render_and_check(&evidence);

    // The earlier red control on src/first.rs must not trigger Cargo when the
    // undefended probe exactly matches the red control on src/second.rs.
    evidence.push(row("src/second.rs", "undefended", "ok"));
    render_and_check(&evidence);
}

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
