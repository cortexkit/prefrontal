//! What two commits differ in, reduced to what a comparison of deliveries needs.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, OnceLock};

use sha2::{Digest, Sha256};

use super::*;

/// Stands in for a sequence of lines that is only ever compared with another one:
/// a whole diff can take tens of megabytes. Equal digests mean the same lines in
/// the same order, because each line is hashed with its length in front.
#[derive(Default, Clone, Debug, PartialEq, Eq)]
pub(super) struct LinesDigest {
    pub(super) lines: usize,
    sha256: [u8; 32],
}

impl<'a> FromIterator<&'a [u8]> for LinesDigest {
    fn from_iter<T: IntoIterator<Item = &'a [u8]>>(lines: T) -> Self {
        let (mut count, mut hash) = (0, Sha256::new());
        for line in lines {
            count += 1;
            hash.update((line.len() as u64).to_le_bytes());
            hash.update(line);
        }
        if count == 0 {
            return Self::default();
        }
        Self {
            lines: count,
            sha256: hash.finalize().into(),
        }
    }
}

#[derive(Default, Clone)]
pub(super) struct ChangedLines {
    pub(super) exact: LinesDigest,
    pub(super) substantive: LinesDigest,
    /// The `Cargo.toml` and `package.json` files that `substantive` changes.
    pub(super) substantive_manifests: BTreeSet<String>,
    pub(super) noise: Vec<ManifestNoise>,
}

/// A change that says nothing about what was delivered: a package's own version
/// number, or the contents of a lockfile.
#[derive(Clone)]
pub(super) struct ManifestNoise {
    /// The changed file, or none for a lockfile whose diff has no hunks.
    pub(super) path: Option<String>,
    pub(super) edits: LinesDigest,
    pub(super) description: String,
}

impl ManifestNoise {
    fn new(path: Option<&str>, edits: LinesDigest, description: String) -> Self {
        Self {
            path: path.map(str::to_owned),
            edits,
            description,
        }
    }

    pub(super) fn same_edits(&self, other: &Self) -> bool {
        self.path == other.path && self.edits == other.edits
    }
}

/// Keep byte-exact ordered edits and file metadata, but not textual blob IDs or
/// hunk coordinates. Binary blob IDs remain exact: binary changes have no lines.
pub(super) fn changed_lines(
    repo_path: &str,
    base: &str,
    tip: &str,
) -> Result<Arc<ChangedLines>, Refusal> {
    #[cfg(test)]
    LINE_EQUIVALENCE_DIFF_CALLS.with(|calls| calls.set(calls.get() + 1));
    static CACHE: OnceLock<Mutex<CommitKeyedCache<Arc<ChangedLines>>>> = OnceLock::new();
    let key = commit_cache_key(repo_path, &[base, tip]);
    if let Some(key) = &key {
        if let Some(lines) = CommitKeyedCache::get(&CACHE, key) {
            return Ok(lines);
        }
    }
    let lines = Arc::new(changed_lines_uncached(repo_path, base, tip)?);
    if let Some(key) = key {
        let noise = lines.noise.iter().map(|noise| {
            std::mem::size_of::<ManifestNoise>()
                + noise.path.as_ref().map_or(0, String::len)
                + noise.description.len()
        });
        let manifests = lines.substantive_manifests.iter().map(String::len);
        let bytes = std::mem::size_of::<ChangedLines>() + noise.chain(manifests).sum::<usize>();
        CommitKeyedCache::put(&CACHE, key, lines.clone(), bytes);
    }
    Ok(lines)
}

fn changed_lines_uncached(repo_path: &str, base: &str, tip: &str) -> Result<ChangedLines, Refusal> {
    #[cfg(test)]
    LINE_EQUIVALENCE_GIT_READS.with(|reads| reads.set(reads.get() + 1));
    let output = git_raw(
        repo_path,
        &[
            "-c",
            "diff.noprefix=false",
            "-c",
            "core.quotePath=true",
            "diff",
            "--no-ext-diff",
            "--no-textconv",
            // Names the content of a binary file, whose bytes the diff leaves out.
            "--full-index",
            "--no-color",
            "--unified=0",
            "--inter-hunk-context=0",
            "--diff-algorithm=myers",
            "--no-indent-heuristic",
            "--find-renames=50%",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            base,
            tip,
            "--",
        ],
    )
    .map_err(|error| {
        if error.message.ends_with(&git_output_too_large()) {
            // Two commits always give the same diff, so trying again doesn't help.
            return Refusal::new(
                "line_equivalence_search_cut_off",
                format!(
                    "containment unproven by patch search; the changes from {base} to {tip} are too large to compare"
                ),
            );
        }
        error
    })?;
    if !output.status.success() {
        return Err(Refusal::new(
            "patch_equivalence_check_failed",
            git_failure(&output),
        ));
    }
    if output.stdout.is_empty() {
        return Ok(ChangedLines::default());
    }
    let lines: Vec<&[u8]> = output.stdout.split(|byte| *byte == b'\n').collect();
    let (retained, noise) = strip_manifest_noise(repo_path, base, tip, &lines)?;
    Ok(ChangedLines {
        exact: normalized_digest(&lines),
        substantive: normalized_digest(&retained),
        substantive_manifests: diff_blocks(&retained)
            .filter_map(diff_block_path)
            .filter(|path| is_manifest(path))
            .map(str::to_owned)
            .collect(),
        noise,
    })
}

fn is_manifest(path: &str) -> bool {
    matches!(path.rsplit('/').next(), Some("Cargo.toml" | "package.json"))
}

/// The lines of a diff file by file.
fn diff_blocks<'a, 'b>(lines: &'b [&'a [u8]]) -> impl Iterator<Item = &'b [&'a [u8]]> {
    lines.chunk_by(|_, next| !next.starts_with(b"diff --git "))
}

pub(super) fn normalized_digest(lines: &[&[u8]]) -> LinesDigest {
    diff_blocks(lines)
        .flat_map(|block| {
            // Edited lines start with + or -, so only Git's own line matches.
            let binary = block.iter().any(|line| line.starts_with(b"Binary files "));
            block.iter().filter_map(move |line| {
                if line.is_empty()
                    || line.starts_with(b"@@")
                    || line.starts_with(b"similarity index ")
                {
                    None
                } else if line.starts_with(b"index ") && !binary {
                    // The optional mode on an index line matters even when unchanged.
                    let mode = line.rsplit(|byte| *byte == b' ').next();
                    Some(
                        mode.filter(|part| !part.contains(&b'.'))
                            .unwrap_or_default(),
                    )
                } else {
                    Some(*line)
                }
            })
        })
        .collect()
}

/// Strip only version-only own-package hunks and lockfile contents. File modes,
/// renames and binary metadata stay strict even for a manifest.
fn strip_manifest_noise<'a>(
    repo: &str,
    base: &str,
    tip: &str,
    lines: &[&'a [u8]],
) -> Result<(Vec<&'a [u8]>, Vec<ManifestNoise>), Refusal> {
    let mut manifests = BTreeSet::new();
    for block in lines.split(|line| line.starts_with(b"diff --git ")) {
        if let Some(path) = diff_block_path(block) {
            if is_manifest(path) {
                manifests.insert(path);
            }
        }
    }
    let manifests: Vec<_> = manifests.into_iter().collect();
    let old_manifests = show_files_at_revision(repo, base, &manifests)?;
    let new_manifests = show_files_at_revision(repo, tip, &manifests)?;
    let mut retained = Vec::new();
    let mut noise = Vec::new();
    let mut start = 0;
    while start < lines.len() {
        let end = (start + 1..lines.len())
            .find(|i| lines[*i].starts_with(b"diff --git "))
            .unwrap_or(lines.len());
        let block = &lines[start..end];
        let path = diff_block_path(block);
        let name = path.and_then(|p| p.rsplit('/').next()).unwrap_or("");
        if matches!(
            name,
            "Cargo.lock" | "bun.lock" | "package-lock.json" | "yarn.lock" | "pnpm-lock.yaml"
        ) {
            let hunks: Vec<_> = block
                .iter()
                .enumerate()
                .filter_map(|(i, l)| l.starts_with(b"@@").then_some(i))
                .collect();
            if hunks.is_empty() {
                noise.push(ManifestNoise::new(
                    None,
                    normalized_digest(block),
                    format!(
                        "{}: {}",
                        path.unwrap(),
                        block
                            .iter()
                            .map(|l| String::from_utf8_lossy(l).into_owned())
                            .collect::<Vec<_>>()
                            .join("\n")
                    ),
                ));
            } else {
                for (index, h) in hunks.iter().enumerate() {
                    let next = hunks.get(index + 1).copied().unwrap_or(block.len());
                    let edits = block[h + 1..next].iter().filter(|l| !l.is_empty());
                    noise.push(ManifestNoise::new(
                        path,
                        edits.copied().collect(),
                        format!(
                            "{}: {}",
                            path.unwrap(),
                            block[*h..next]
                                .iter()
                                .filter(|l| !l.is_empty())
                                .map(|l| String::from_utf8_lossy(l).into_owned())
                                .collect::<Vec<_>>()
                                .join("\n")
                        ),
                    ));
                }
            }
            start = end;
            continue;
        }
        let first_hunk = block.iter().position(|l| l.starts_with(b"@@"));
        let mut body = Vec::new();
        if let (Some(path), Some(first)) = (path, first_hunk) {
            let mut h = first;
            while h < block.len() {
                let next = (h + 1..block.len())
                    .find(|i| block[*i].starts_with(b"@@"))
                    .unwrap_or(block.len());
                let header = String::from_utf8_lossy(block[h]);
                let coordinates: Vec<_> = header.split_whitespace().collect();
                let old = coordinates
                    .get(1)
                    .and_then(|s| {
                        s.trim_start_matches('-')
                            .split(',')
                            .next()?
                            .parse::<usize>()
                            .ok()
                    })
                    .unwrap_or(0);
                let new = coordinates
                    .get(2)
                    .and_then(|s| {
                        s.trim_start_matches('+')
                            .split(',')
                            .next()?
                            .parse::<usize>()
                            .ok()
                    })
                    .unwrap_or(0);
                let edits: Vec<_> = block[h + 1..next]
                    .iter()
                    .filter(|l| l.starts_with(b"+") || l.starts_with(b"-"))
                    .collect();
                let version_only = edits.len() == 2
                    && edits[0].starts_with(b"-")
                    && edits[1].starts_with(b"+")
                    && own_version_line(
                        old_manifests.get(path).map(String::as_str),
                        old,
                        name,
                        &edits[0][1..],
                    )
                    && own_version_line(
                        new_manifests.get(path).map(String::as_str),
                        new,
                        name,
                        &edits[1][1..],
                    );
                if version_only {
                    noise.push(ManifestNoise::new(
                        Some(path),
                        edits.iter().map(|l| **l).collect(),
                        format!(
                            "{path}: {header}\n{}",
                            edits
                                .iter()
                                .map(|l| String::from_utf8_lossy(l).into_owned())
                                .collect::<Vec<_>>()
                                .join("\n")
                        ),
                    ));
                } else {
                    body.extend_from_slice(&block[h..next]);
                }
                h = next;
            }
            let metadata_change = block[..first].iter().any(|l| {
                l.starts_with(b"old mode")
                    || l.starts_with(b"new mode")
                    || l.starts_with(b"new file")
                    || l.starts_with(b"deleted file")
                    || l.starts_with(b"rename ")
            });
            if !body.is_empty() || metadata_change {
                retained.extend_from_slice(&block[..first]);
                retained.extend(body);
            }
        } else {
            retained.extend_from_slice(block);
        }
        start = end;
    }
    Ok((retained, noise))
}

pub(super) fn diff_block_path<'a>(block: &[&'a [u8]]) -> Option<&'a str> {
    block
        .iter()
        .find_map(|line| {
            line.strip_prefix(b"+++ b/")
                .or_else(|| line.strip_prefix(b"--- a/"))
        })
        .or_else(|| {
            block
                .first()?
                .strip_prefix(b"diff --git ")?
                .windows(3)
                .position(|w| w == b" b/")
                .map(|i| &block[0][11 + i + 3..])
        })
        .and_then(|path| std::str::from_utf8(path).ok())
}
