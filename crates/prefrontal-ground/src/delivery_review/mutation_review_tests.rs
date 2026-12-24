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
