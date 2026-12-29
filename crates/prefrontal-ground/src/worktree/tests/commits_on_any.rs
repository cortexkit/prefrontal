use super::*;
use std::collections::HashSet;

#[test]
fn names_exactly_the_commits_that_a_tip_contains() {
    let repo = unique_tmp("wt-commits-on-any");
    std::fs::create_dir_all(&repo).unwrap();
    fixture_git(&repo, &["init", "-q", "-b", "main"]);
    let first = fixture_commit(&repo, "a.txt", "one");
    fixture_git(&repo, &["checkout", "-qb", "side"]);
    let side = fixture_commit(&repo, "b.txt", "side");
    fixture_git(&repo, &["checkout", "-q", "main"]);
    let second = fixture_commit(&repo, "a.txt", "two");
    // Still in the repository, but on no branch.
    fixture_git(&repo, &["checkout", "-q", "--detach"]);
    let loose = fixture_commit(&repo, "c.txt", "loose");
    let tree = fixture_git(&repo, &["rev-parse", "main^{tree}"]);
    let missing = "0123456789abcdef0123456789abcdef01234567";
    let path = repo.to_str().unwrap();
    let tips = [("main", &second), ("side", &side)].map(|(name, tip)| (name.into(), tip.clone()));
    let asked: [&str; 7] = [&first, &side, &second, &loose, &tree, missing, "main"];
    let found = commits_on_any(path, asked, &tips).unwrap();
    assert_eq!(found, HashSet::from([first.clone(), side.clone(), second]));
    let found = commits_on_any(path, [&first as &str, &side], &tips[..1]).unwrap();
    assert_eq!(found, HashSet::from([first.clone()]));
    assert!(commits_on_any(path, [&first as &str], &[])
        .unwrap()
        .is_empty());
    std::fs::remove_dir_all(repo).unwrap();
}
