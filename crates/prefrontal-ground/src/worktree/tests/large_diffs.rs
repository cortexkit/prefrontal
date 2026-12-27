//! Containment checks against a target whose commits change a great deal beside the
//! delivery, such as the one commit that a new public repository starts with.

use super::*;

const CAP: usize = 256 * 1024;

/// The delivery edits the first line and the target the last one, in one commit with `file`.
/// The two merge cleanly, so only the patch search can say that the delivery is missing.
fn history(file: &str, contents: &[u8]) -> (PathBuf, String, String) {
    let repo = unique_tmp("wt-large-diff");
    std::fs::create_dir_all(&repo).unwrap();
    fixture_git(&repo, &["init", "-q", "-b", "main"]);
    let text = |first: &str, last: &str| format!("{first}\n{}{last}\n", "unchanged\n".repeat(12));
    fixture_commit(&repo, "delivery.txt", &text("first", "last"));
    fixture_git(&repo, &["checkout", "-qb", "delivery"]);
    let delivery = fixture_commit(&repo, "delivery.txt", &text("delivered", "last"));
    fixture_git(&repo, &["checkout", "-q", "main"]);
    std::fs::write(repo.join(file), contents).unwrap();
    fixture_git(&repo, &["add", file]);
    let target = fixture_commit(&repo, "delivery.txt", &text("first", "changed"));
    (repo, delivery, target)
}

fn refusal(repo: &Path, delivery: &str, target: &str) -> Refusal {
    TEST_GIT_STDOUT_CAP.set(Some(CAP));
    let refusal = verify_only(&repo.to_string_lossy(), target, target, delivery).unwrap_err();
    TEST_GIT_STDOUT_CAP.set(None);
    refusal
}

#[test]
fn a_picture_beside_the_delivery_does_not_stop_the_comparison() {
    // Hash output, because Git would compress anything regular below the cap.
    let picture: Vec<u8> = (0..CAP as u64 / 16)
        .flat_map(|index| sha2::Sha256::digest(index.to_le_bytes()))
        .collect();
    let (repo, delivery, target) = history("picture.png", &picture);
    let refusal = refusal(&repo, &delivery, &target);
    assert_eq!(refusal.code, "not_integrated", "{refusal}");
    std::fs::remove_dir_all(repo).unwrap();
}

#[test]
fn a_diff_too_large_to_compare_lists_the_files_like_a_search_that_was_cut_off() {
    let (repo, delivery, target) = history("generated.txt", "one line\n".repeat(CAP).as_bytes());
    let refusal = refusal(&repo, &delivery, &target);
    assert_eq!(refusal.code, "line_equivalence_search_cut_off", "{refusal}");
    assert!(
        refusal.message.contains("too large to compare"),
        "{refusal}"
    );
    assert!(
        refusal
            .message
            .contains("files that still differ: 1 file\n- delivery.txt"),
        "{refusal}"
    );
    assert!(refusal.message.contains("merged_with_changes or left_out"));
    std::fs::remove_dir_all(repo).unwrap();
}
