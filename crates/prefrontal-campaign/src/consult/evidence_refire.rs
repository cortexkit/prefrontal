//! Which files a refire reads when it adds entries to the evidence list of its
//! source. Everything frozen for the inherited entries stays as it was frozen, a
//! folder's files included; only what the added entries select on top is read.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};

use prefrontal_process::{git_relative_key, path_starts_with, paths_equal};

use super::evidence_intake_items::evidence_range_suffix;
use super::service_items::{EvidenceIncludeRecord, FrozenEvidenceInclude};

const READ_AGAIN_NOTE: &str = "read again because this refire selects more of it";

/// Whether two spellings declare the same entry. A folder may be written with or
/// without its closing slash.
pub(crate) fn same_entry(left: &str, right: &str) -> bool {
    left.trim_end_matches('/') == right.trim_end_matches('/')
}

/// Joining an absolute path replaces the root.
fn absolute(repo_root: &Path, spelling: &str) -> PathBuf {
    repo_root.join(spelling)
}

fn original_path(repo_root: &Path, record: &EvidenceIncludeRecord) -> PathBuf {
    match &record.foreign {
        Some(source) => PathBuf::from(&source.original_path),
        None => repo_root.join(&record.path),
    }
}

/// The lines a record holds, or `None` when it holds the whole file.
fn excerpt_ranges(record: &EvidenceIncludeRecord) -> Option<&[(u32, u32)]> {
    record
        .selection
        .as_ref()
        .filter(|selection| selection.excerpt)
        .map(|selection| selection.ranges.as_slice())
}

/// The entries to freeze for the `added` ones. An entry whose lines are all frozen
/// already is left out. An added range brings the ranges already selected of the same
/// file with it, so that one read supplies all of its lines and no reader sees two
/// versions of the file.
pub(crate) fn entries_to_read(
    repo_root: &Path,
    kept: &[String],
    added: &[String],
    frozen: &[EvidenceIncludeRecord],
) -> Vec<String> {
    let find = |path: &Path| {
        let named = |path: &Path| {
            frozen
                .iter()
                .find(|record| paths_equal(&original_path(repo_root, record), path))
        };
        // An untracked file is recorded under the path its symlinks lead to.
        named(path).or_else(|| named(&path.canonicalize().ok()?))
    };
    let mut entries = Vec::new();
    for entry in added {
        let literal = absolute(repo_root, entry);
        let (path, range) = match evidence_range_suffix(entry) {
            Some((base, range)) if find(&literal).is_none() => {
                (absolute(repo_root, base), Some(range))
            }
            _ => (literal, None),
        };
        if let Some(record) = find(&path).filter(|record| record.is_frozen()) {
            let Some(selected) = excerpt_ranges(record) else {
                continue;
            };
            if let Some((start, end)) = range {
                if selected
                    .iter()
                    .any(|(first, last)| *first <= start && end <= *last)
                {
                    continue;
                }
                entries.extend(
                    selected
                        .iter()
                        .map(|(first, last)| format!("{}:{first}-{last}", path.display())),
                );
                // The recorded ranges end where the file ended when it was frozen. The
                // declared ones may reach further into the file as it is now.
                entries.extend(
                    kept.iter()
                        .filter(|kept| {
                            evidence_range_suffix(kept).is_some_and(|(base, _)| {
                                paths_equal(&absolute(repo_root, base), &path)
                            })
                        })
                        .cloned(),
                );
            }
        }
        entries.push(entry.clone());
    }
    entries
}

/// Reconcile files read for added entries with the ones already frozen, so that no
/// path is in both lists. A file frozen whole stays, even when an added folder holds
/// it too. A file frozen in part gives way to the new read, which holds all of its
/// selected lines.
pub(crate) fn settle_fresh_reads(
    frozen: &mut Vec<FrozenEvidenceInclude>,
    fresh: &mut Vec<FrozenEvidenceInclude>,
) {
    let positions = frozen
        .iter()
        .enumerate()
        .map(|(index, include)| (git_relative_key(&include.record.path).into_owned(), index))
        .collect::<HashMap<_, _>>();
    let mut replaced = HashSet::new();
    fresh.retain_mut(|include| {
        let Some(&index) = positions.get(&*git_relative_key(&include.record.path)) else {
            return true;
        };
        // A file the prompt merely mentions selects nothing.
        if include.record.prompt_named || !include.record.is_frozen() {
            return false;
        }
        let earlier = &frozen[index].record;
        if earlier.is_frozen() {
            if excerpt_ranges(earlier).is_none() {
                return false;
            }
            if let Some(selection) = &mut include.record.selection {
                selection.notes.push(READ_AGAIN_NOTE.to_string());
            }
        }
        replaced.insert(index);
        true
    });
    let mut index = 0;
    frozen.retain(|_| {
        index += 1;
        !replaced.contains(&(index - 1))
    });
}

/// The other repositories that files frozen for `entries` came from, each with one of
/// those files.
pub(crate) fn frozen_repositories<'a>(
    entries: &[PathBuf],
    frozen: &'a [EvidenceIncludeRecord],
) -> Vec<(&'a str, &'a str)> {
    let named = entries
        .iter()
        .flat_map(|entry| {
            let spelling = entry.to_string_lossy();
            let base = evidence_range_suffix(&spelling).map(|(base, _)| PathBuf::from(base));
            std::iter::once(entry.clone()).chain(base)
        })
        .flat_map(|path| path.canonicalize().ok().into_iter().chain([path]))
        .collect::<Vec<_>>();
    let mut repositories = Vec::<(&str, &str)>::new();
    for source in frozen
        .iter()
        .filter(|record| !record.prompt_named)
        .filter_map(|record| record.foreign.as_ref())
    {
        if !repositories
            .iter()
            .any(|(repository, _)| *repository == source.repository)
            && named
                .iter()
                .any(|path| path_starts_with(Path::new(&source.original_path), path))
        {
            repositories.push((source.repository.as_str(), source.original_path.as_str()));
        }
    }
    repositories
}
