//! Size-bounded ignore planning without changing any worktree payload.
#[cfg(windows)]
use super::hydration_fs;
use super::{hydration_metadata_fingerprint, push_protection, HydrationManifest};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::Path;

#[derive(Default)]
pub(super) struct Plan {
    pub leaves: BTreeSet<String>,
    pub directories: BTreeSet<String>,
    pub fallback_ignored_directories: BTreeSet<String>,
    pub fallback_hidden_files: BTreeSet<String>,
}

/// Collapse pristine subtrees first. If mixed leaf rules still overflow, ignore
/// the largest hydrated directories and inventory their non-pristine leaves.
/// The caller records those directory and authored-file paths in the manifest
/// before applying the ignores, so preservation can still find the hidden work.
pub(super) fn plan(
    root: &Path,
    manifest: &HydrationManifest,
    budget: usize,
) -> Result<Plan, String> {
    #[cfg(windows)]
    let fingerprint_root = hydration_fs::Root::open(root).map_err(|error| error.to_string())?;
    let mut plan = Plan::default();
    let mut roots = manifest.roots.clone();
    for leaf in manifest.files.keys().chain(manifest.ignored_leaves.iter()) {
        // Validate even missing manifest entries, rather than following an
        // unsafe ancestor while searching for a collapsible directory.
        push_protection::hydration_exclude_rule(leaf, false)?;
        if let Some((parent, _)) = leaf.rsplit_once('/') {
            roots.insert(parent.to_string());
        } else {
            let path = root.join(leaf);
            match std::fs::symlink_metadata(&path) {
                Ok(metadata) => {
                    if unchanged(
                        &path,
                        leaf,
                        &metadata,
                        manifest,
                        #[cfg(windows)]
                        &fingerprint_root,
                    )? {
                        plan.leaves.insert(leaf.clone());
                    }
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error.to_string()),
            }
        }
    }
    for path in &roots {
        push_protection::hydration_exclude_rule(path, true)?;
    }
    // node_modules provenance records a completed package-manager installation,
    // whose entire dependency tree is disposable rather than worker-authored.
    if manifest.node_modules.is_some() {
        plan.directories.insert("node_modules".into());
        roots.retain(|path| path != "node_modules" && !under(path, "node_modules"));
    }
    let mut forest = BTreeSet::new();
    for path in roots {
        if !ancestors(&path).any(|parent| forest.contains(parent)) {
            forest.insert(path);
        }
    }
    let mut authored = BTreeSet::new();
    let mut actual_directories = BTreeSet::new();
    for relative in forest {
        // A manifest may predate symlink replacement of an ancestor. Never
        // inspect leaves through such a link, even if their names are safe.
        if ancestors(&relative).any(|parent| {
            std::fs::symlink_metadata(root.join(parent))
                .is_ok_and(|metadata| metadata.file_type().is_symlink())
        }) {
            continue;
        }
        scan(
            root,
            &relative,
            manifest,
            &mut plan,
            &mut authored,
            &mut actual_directories,
            #[cfg(windows)]
            &fingerprint_root,
        )?;
    }
    remove_covered_leaves(&mut plan);

    let mut bytes = rule_bytes(&plan)?;
    if bytes <= budget {
        return Ok(plan);
    }
    // Sum rendered bytes bottom-up, including escaping and directory rules.
    // This avoids rescanning every leaf for every possible fallback directory.
    let mut covered_bytes = BTreeMap::<String, usize>::new();
    for (paths, directory) in [(&plan.leaves, false), (&plan.directories, true)] {
        for path in paths {
            let size = push_protection::hydration_exclude_rule(path, directory)?.len();
            for parent in ancestors(path) {
                if actual_directories.contains(parent) {
                    *covered_bytes.entry(parent.to_string()).or_default() += size;
                }
            }
        }
    }
    let mut candidates = Vec::new();
    for (directory, covered) in covered_bytes {
        let size = push_protection::hydration_exclude_rule(&directory, true)?.len();
        if covered > size {
            candidates.push((covered - size, directory));
        }
    }
    candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    for (_, directory) in candidates {
        if ancestors(&directory).any(|parent| plan.directories.contains(parent)) {
            continue;
        }
        // An earlier fallback may already cover part of this candidate.
        let before = rule_bytes(&plan)?;
        plan.leaves.retain(|leaf| !under(leaf, &directory));
        plan.directories.retain(|dir| !under(dir, &directory));
        plan.directories.insert(directory.clone());
        plan.fallback_ignored_directories
            .retain(|dir| !under(dir, &directory));
        plan.fallback_ignored_directories.insert(directory);
        bytes = bytes.saturating_sub(before.saturating_sub(rule_bytes(&plan)?));
        if bytes <= budget {
            break;
        }
    }
    for path in authored {
        if ancestors(&path).any(|parent| plan.fallback_ignored_directories.contains(parent)) {
            plan.fallback_hidden_files.insert(path);
        }
    }
    // The budget is soft only when no directory can reduce the remainder (for
    // example root-level files or an oversized user prefix). Do not invent a
    // repository-wide ignore or refuse revival solely to meet a metadata cap.
    Ok(plan)
}

fn under(path: &str, directory: &str) -> bool {
    path.strip_prefix(directory)
        .is_some_and(|rest| rest.starts_with('/'))
}

fn ancestors(path: &str) -> impl Iterator<Item = &str> {
    std::iter::successors(path.rsplit_once('/').map(|(parent, _)| parent), |parent| {
        parent.rsplit_once('/').map(|(parent, _)| parent)
    })
}

fn remove_covered_leaves(plan: &mut Plan) {
    plan.leaves
        .retain(|path| !ancestors(path).any(|parent| plan.directories.contains(parent)));
}

fn rule_bytes(plan: &Plan) -> Result<usize, String> {
    let mut bytes = 0;
    for (paths, directory) in [(&plan.leaves, false), (&plan.directories, true)] {
        for path in paths {
            bytes += push_protection::hydration_exclude_rule(path, directory)?.len();
        }
    }
    Ok(bytes)
}

/// Recursion never follows directory symlinks. A directory can collapse only
/// when it contains at least one hydrated leaf and no unproven descendant.
fn scan(
    root: &Path,
    relative: &str,
    manifest: &HydrationManifest,
    plan: &mut Plan,
    authored: &mut BTreeSet<String>,
    actual_directories: &mut BTreeSet<String>,
    #[cfg(windows)] fingerprint_root: &hydration_fs::Root,
) -> Result<bool, String> {
    let path = root.join(relative);
    let metadata = match std::fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(format!("inspect hydration exclude {relative}: {error}")),
    };
    if !metadata.is_dir() {
        if unchanged(
            &path,
            relative,
            &metadata,
            manifest,
            #[cfg(windows)]
            fingerprint_root,
        )? {
            plan.leaves.insert(relative.to_string());
            return Ok(true);
        }
        authored.insert(relative.to_string());
        return Ok(false);
    }
    actual_directories.insert(relative.to_string());
    let mut all = true;
    let mut nonempty = false;
    for entry in std::fs::read_dir(&path).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        let name = entry.file_name();
        let name = name
            .to_str()
            .ok_or_else(|| format!("non-UTF-8 hydration path in {relative}"))?;
        nonempty = true;
        all &= scan(
            root,
            &format!("{relative}/{name}"),
            manifest,
            plan,
            authored,
            actual_directories,
            #[cfg(windows)]
            fingerprint_root,
        )?;
    }
    // Keep `.cortexkit` out of normal subtree collapse so repository ignore rules
    // can re-include worker files; budget fallback still uses safe directory rules.
    if all && nonempty && relative != ".cortexkit" {
        plan.directories.retain(|dir| !under(dir, relative));
        plan.directories.insert(relative.to_string());
        return Ok(true);
    }
    Ok(false)
}

fn unchanged(
    path: &Path,
    relative: &str,
    metadata: &std::fs::Metadata,
    manifest: &HydrationManifest,
    #[cfg(windows)] fingerprint_root: &hydration_fs::Root,
) -> Result<bool, String> {
    if manifest.ignored_leaves.contains(relative) {
        return Ok(true);
    }
    let Some(expected) = manifest.files.get(relative) else {
        return Ok(false);
    };
    #[cfg(windows)]
    if expected.starts_with("windows-metadata-v1:") {
        // Compare with the same rooted file identity that hydration recorded.
        return Ok(
            hydration_fs::leaf_fingerprint(fingerprint_root, path).as_ref() == Some(expected),
        );
    }
    if expected.starts_with("metadata-v1:") {
        return Ok(hydration_metadata_fingerprint(metadata).as_ref() == Some(expected));
    }
    // Old full-copy worktrees recorded content hashes. Compare them solely for
    // ignore planning; never upgrade those hashes into reclaim's metadata
    // authority. Stream files so legacy caches cannot require huge allocations.
    let actual = if metadata.is_file() && expected.starts_with("file:") {
        let mut file = match std::fs::File::open(path) {
            Ok(file) => file,
            Err(_) => return Ok(false),
        };
        let mut hasher = Sha256::new();
        let mut buffer = [0; 64 * 1024];
        loop {
            let count = match file.read(&mut buffer) {
                Ok(count) => count,
                Err(_) => return Ok(false),
            };
            if count == 0 {
                break;
            }
            hasher.update(&buffer[..count]);
        }
        format!("file:{:x}", hasher.finalize())
    } else if metadata.file_type().is_symlink() && expected.starts_with("symlink:") {
        let target = std::fs::read_link(path).map_err(|e| e.to_string())?;
        format!(
            "symlink:{:x}",
            Sha256::digest(target.to_string_lossy().as_bytes())
        )
    } else {
        return Ok(false);
    };
    Ok(&actual == expected)
}
