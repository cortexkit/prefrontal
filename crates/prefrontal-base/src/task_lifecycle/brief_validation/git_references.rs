use super::{commit_resolves, git_output};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    path::Path,
};

#[derive(Default)]
pub(super) struct ReferenceUses {
    pub commit_only: MissingReference,
    pub allows_fingerprint: MissingReference,
}

#[derive(Default)]
pub(super) struct MissingReference {
    pub warn: bool,
    pub refuse: bool,
}

pub(super) fn find_commits<'word, 'repo>(
    repositories: impl IntoIterator<Item = &'repo Path>,
    mut remaining: HashSet<&'word str>,
) -> HashMap<&'word str, &'repo Path> {
    let mut found = HashMap::new();
    for repo in repositories {
        if remaining.is_empty() {
            break;
        }
        let hex: Vec<_> = remaining
            .iter()
            .copied()
            .filter(|reference| crate::revision_token::is_commit_id(reference))
            .collect();
        if !hex.is_empty() {
            let mut input = Vec::new();
            for reference in &hex {
                input.extend_from_slice(reference.as_bytes());
                input.extend_from_slice(b"^{commit}\n");
            }
            if let Some(output) = git_output(
                repo,
                &["cat-file", "--batch-check=%(objecttype)"],
                Some(&input),
            ) {
                for (reference, kind) in hex.into_iter().zip(output.split(|&byte| byte == b'\n')) {
                    if kind == b"commit" {
                        remaining.remove(reference);
                        found.insert(reference, repo);
                    }
                }
            }
        }
        // Keep the existing single-expression check for symbolic refs and other
        // Git revision syntax outside the hexadecimal batch protocol.
        remaining.retain(|&reference| {
            if !crate::revision_token::is_commit_id(reference) && commit_resolves(repo, reference) {
                found.insert(reference, repo);
                false
            } else {
                true
            }
        });
    }
    found
}

pub(super) fn find_fingerprints<'word>(
    root: &Path,
    base: &str,
    candidates: impl Iterator<Item = &'word str>,
) -> HashSet<&'word str> {
    let mut remaining = HashMap::new();
    let mut input = Vec::new();
    for word in candidates.filter(|word| crate::revision_token::classify(word).is_some()) {
        remaining.insert(word.as_bytes(), word);
        input.extend_from_slice(word.as_bytes());
        input.push(b'\n');
    }
    let mut found = HashSet::new();
    if input.is_empty() {
        return found;
    }
    // Include binary blobs just as quiet grep does. Keep whole matching lines:
    // grep's only-matching output drops shorter and overlapping fingerprints.
    if let Some(output) = git_output(
        root,
        &[
            "grep",
            "-F",
            "-a",
            "-h",
            "--no-color",
            "--no-line-number",
            "--no-column",
            "--no-textconv",
            "-f",
            "-",
            base,
            "--",
            ".",
        ],
        Some(&input),
    ) {
        let lengths: BTreeSet<_> = remaining.keys().map(|word| word.len()).collect();
        for run in output.split(|byte| !byte.is_ascii_hexdigit()) {
            for &length in lengths.range(..=run.len()) {
                for window in run.windows(length) {
                    if let Some(word) = remaining.remove(window) {
                        found.insert(word);
                    }
                }
            }
            if remaining.is_empty() {
                break;
            }
        }
    }
    found
}
