use super::*;

const VANISHING: &str = "scratch/moving.md";
const KEPT: &str = "named/nested/kept.md";

fn disappear_after_listing(repo: &Repo) -> std::sync::Arc<std::sync::OnceLock<Vec<u8>>> {
    repo.write(VANISHING, "Scratch prose.\n");
    let path = repo.path().join(VANISHING);
    let listing = std::sync::Arc::new(std::sync::OnceLock::new());
    let captured_listing = listing.clone();
    changed_text::after_untracked_listing(repo.path(), move |entries| {
        std::fs::remove_file(path).unwrap();
        captured_listing.set(entries.to_vec()).unwrap();
    });
    listing
}

fn contains_path(entries: &[u8], path: &str) -> bool {
    entries
        .split(|byte| *byte == 0)
        .any(|p| p == path.as_bytes())
}

fn reviewer() -> Backend {
    Backend {
        reply: Some(r#"{"flags":[],"notes":[]}"#.into()),
        ..Backend::default()
    }
}

#[tokio::test]
async fn named_review_does_not_list_unrelated_untracked_file_that_disappears() {
    let repo = Repo::new();
    repo.write(KEPT, "Named prose.\n");
    repo.write("seed.rs", "// Outside the named directory.\nfn seed() {}\n");
    let listing = disappear_after_listing(&repo);
    let backend = reviewer();
    let result = review(&repo, &backend, "uncommitted", &["named/"], limits()).await;
    assert!(result.answered, "{}", result.text);
    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
    let listing = listing.get().expect("capture ran the untracked listing");
    assert!(contains_path(listing, KEPT));
    assert!(!contains_path(listing, VANISHING));
    let [entry] = result.report.coverage.as_slice() else {
        panic!("unexpected coverage: {:?}", result.report.coverage);
    };
    assert_eq!(entry.path, KEPT);
    assert!(!result.text.contains(VANISHING), "{}", result.text);
}

#[tokio::test]
async fn unnamed_review_reports_untracked_file_that_disappears_as_skipped() {
    let repo = Repo::new();
    repo.write(KEPT, "Remaining prose.\n");
    let listing = disappear_after_listing(&repo);
    let backend = reviewer();
    let result = review(&repo, &backend, "uncommitted", &[], limits()).await;
    assert!(contains_path(listing.get().unwrap(), VANISHING));
    assert!(result.answered, "{}", result.text);
    assert!(
        result
            .text
            .contains("Skipped untracked files that disappeared")
            && result.text.contains(VANISHING),
        "{}",
        result.text
    );
    assert!(result.report.coverage.iter().all(|e| e.path != VANISHING));
    assert!(backend
        .messages
        .lock()
        .unwrap()
        .iter()
        .all(|p| !p.contains(VANISHING)));
}

#[tokio::test]
async fn named_review_fails_clearly_if_a_listed_file_disappears() {
    let repo = Repo::new();
    let listing = disappear_after_listing(&repo);
    let backend = Backend::default();
    let result = review(&repo, &backend, "uncommitted", &[VANISHING], limits()).await;
    assert!(contains_path(listing.get().unwrap(), VANISHING));
    assert!(!result.answered);
    assert!(
        result.text.contains("review_capture_failed"),
        "{}",
        result.text
    );
    assert!(
        result.text.contains("was named for review but disappeared")
            && result.text.contains(VANISHING)
            && result.text.contains("disappeared"),
        "{}",
        result.text
    );
    assert_eq!(backend.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn named_review_treats_rename_from_outside_scope_as_an_addition() {
    let repo = Repo::new();
    repo.write("original.md", "Prose being moved into scope.\n");
    repo.git(&["add", "original.md"]);
    repo.git(&["commit", "-qm", "add original prose"]);
    repo.git(&["mv", "original.md", "selected.md"]);
    let backend = reviewer();
    let result = review(&repo, &backend, "uncommitted", &["selected.md"], limits()).await;
    assert!(result.answered, "{}", result.text);
    let [entry] = result.report.coverage.as_slice() else {
        panic!("unexpected coverage: {:?}", result.report.coverage);
    };
    assert_eq!(entry.path, "selected.md");
    assert_eq!(entry.state, CoverageState::Reviewed);
    let messages = backend.messages.lock().unwrap();
    assert!(messages[0].contains("Prose being moved into scope."));
    assert!(!messages[0].contains("original.md"));
}
