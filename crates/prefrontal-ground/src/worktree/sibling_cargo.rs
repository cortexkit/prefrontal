//! Find Cargo manifests that may declare dependencies on sibling checkouts.

use super::{is_within, launch_memo, normalize_lexical};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

const MAX_CHECKOUTS: usize = 32;
const MAX_WITNESSES: usize = 4096;

#[derive(Default)]
struct Listing {
    manifests: Vec<PathBuf>,
    witnesses: Vec<(PathBuf, Option<launch_memo::Stamp>)>,
}
prefrontal_core::held_bytes!(Listing {
    manifests,
    witnesses
});

impl Listing {
    fn watch(&mut self, path: &Path, allow_missing: bool) -> bool {
        if self.witnesses.len() == MAX_WITNESSES {
            return false;
        }
        let stamp = path_stamp(path);
        let complete = stamp.is_some() || allow_missing;
        self.witnesses.push((path.to_owned(), stamp));
        complete
    }
}

static LISTINGS: LazyLock<Mutex<HashMap<PathBuf, Arc<Listing>>>> =
    LazyLock::new(|| prefrontal_core::held_memory::lazy("worktree.cargo_listings", &LISTINGS));

fn path_stamp(path: &Path) -> Option<launch_memo::Stamp> {
    launch_memo::note_work("cargo_scan_stat");
    launch_memo::stamp(path)
}

/// Cache only the shallow manifest paths, not their contents or dependencies.
/// A directory stamp detects added and removed entries, including a new
/// manifest inside an existing crate directory. Dirty manifest edits and
/// explicit workspace globs are always read live, even at the same commit.
fn shallow_manifests(root: &Path) -> Vec<PathBuf> {
    let known = LISTINGS.lock().unwrap().get(root).cloned();
    if let Some(listing) = known {
        if listing
            .witnesses
            .iter()
            .all(|(path, seen)| path_stamp(path).as_ref() == seen.as_ref())
        {
            return listing.manifests.clone();
        }
    }
    let mut listing = Listing::default();
    if !find_cargo_manifests(root, 3, &mut listing) {
        return listing.manifests;
    }
    let manifests = listing.manifests.clone();
    let mut cache = LISTINGS.lock().unwrap();
    if cache.len() >= MAX_CHECKOUTS && !cache.contains_key(root) {
        cache.clear();
    }
    cache.insert(root.to_owned(), Arc::new(listing));
    manifests
}

/// Recursively collect manifest paths up to `depth` levels deep. Explicit
/// workspace members are handled separately, even in otherwise skipped trees.
fn find_cargo_manifests(dir: &Path, depth: u32, listing: &mut Listing) -> bool {
    // Take the stamp before looking at entries so an edit during the scan
    // invalidates this listing on its next use.
    let mut complete = listing.watch(dir, false);
    launch_memo::note_work("cargo_scan_stat");
    let manifest = dir.join("Cargo.toml");
    match manifest.symlink_metadata() {
        Ok(meta) if meta.is_file() => listing.manifests.push(manifest),
        Ok(meta) if meta.is_symlink() => {
            // The target may appear or change without touching this directory.
            complete &= listing.watch(&manifest, true);
            launch_memo::note_work("cargo_scan_stat");
            if manifest.is_file() {
                listing.manifests.push(manifest);
            }
        }
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => complete = false,
        _ => {}
    }
    if depth == 0 {
        return complete;
    }
    launch_memo::note_work("cargo_scan_read_dir");
    let Ok(entries) = std::fs::read_dir(dir) else {
        return false;
    };
    for entry in entries {
        let Ok(entry) = entry else {
            complete = false;
            continue;
        };
        let name = entry.file_name();
        if name == "target" || name == "node_modules" || name.to_string_lossy().starts_with('.') {
            continue;
        }
        match entry.file_type() {
            Ok(kind) if kind.is_dir() => {
                complete &= find_cargo_manifests(&entry.path(), depth - 1, listing);
            }
            Ok(kind) if kind.is_symlink() => {
                // A Cargo path dependency need not be a workspace member. It
                // may itself be a symlink with further sibling dependencies.
                let path = entry.path();
                complete &= listing.watch(&path, true);
                launch_memo::note_work("cargo_scan_stat");
                if path.is_dir() {
                    complete &= find_cargo_manifests(&path, depth - 1, listing);
                }
            }
            Err(_) => {
                complete = false;
                launch_memo::note_work("cargo_scan_stat");
                let path = entry.path();
                if path.is_dir() {
                    find_cargo_manifests(&path, depth - 1, listing);
                }
            }
            _ => {}
        }
    }
    complete
}

/// Include explicitly declared workspace members even when they are deeper than
/// the shallow manifest scan. Cargo permits glob patterns in the member list.
pub(super) fn sibling_cargo_manifests(repo_root: &Path) -> Vec<PathBuf> {
    let mut manifests = shallow_manifests(repo_root);
    if let Ok(content) = std::fs::read_to_string(repo_root.join("Cargo.toml")) {
        if let Ok(manifest) = toml::from_str::<toml::Value>(&content) {
            if let Some(members) = manifest
                .get("workspace")
                .and_then(|workspace| workspace.get("members"))
                .and_then(toml::Value::as_array)
            {
                // Escaping the question mark in a verbatim Windows prefix breaks its drive path.
                let glob_root = prefrontal_process::strip_windows_verbatim_prefix(repo_root);
                for member in members.iter().filter_map(toml::Value::as_str) {
                    let pattern = Path::new(&glob::Pattern::escape(&glob_root.to_string_lossy()))
                        .join(member)
                        .join("Cargo.toml");
                    if let Ok(paths) = glob::glob(&pattern.to_string_lossy()) {
                        manifests.extend(paths.flatten().filter_map(|path| {
                            if !path.is_file() || !is_within(&glob_root, &normalize_lexical(&path))
                            {
                                return None;
                            }
                            if glob_root.as_ref() == repo_root {
                                Some(path)
                            } else {
                                // Retain the same root spelling as the shallow scan.
                                path.strip_prefix(glob_root.as_ref())
                                    .ok()
                                    .map(|member| repo_root.join(member))
                            }
                        }));
                    }
                }
            }
        }
    }
    manifests.sort();
    manifests.dedup();
    manifests
}

#[cfg(test)]
pub(crate) fn take_cargo_scan_counts() -> (usize, usize) {
    (
        launch_memo::take_work("cargo_scan_stat"),
        launch_memo::take_work("cargo_scan_read_dir"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shallow_scan_omits_output_but_keeps_explicit_workspace_members() {
        let scratch = prefrontal_test_support::ScratchDir::new("cargo-sibling-outputs");
        let root = scratch.path();
        let manifest = root.join("Cargo.toml");
        let package = root.join("node_modules/member/Cargo.toml");
        for path in [&package, &root.join("target/stray/Cargo.toml")] {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, "[package]\n").unwrap();
        }
        std::fs::write(&manifest, "[workspace]\n").unwrap();
        assert_eq!(sibling_cargo_manifests(root), vec![manifest.clone()]);

        std::fs::write(&manifest, "[workspace]\nmembers = ['node_modules/*']\n").unwrap();
        assert_eq!(sibling_cargo_manifests(root), vec![manifest, package]);
    }

    #[cfg(unix)]
    #[test]
    fn a_path_dependency_can_be_a_symlinked_directory() {
        let scratch = prefrontal_test_support::ScratchDir::new("cargo-sibling-link");
        let root = scratch.path();
        let repo = root.join("repo");
        let target = repo.join(".hidden/inner");
        std::fs::create_dir_all(repo.join("vendor")).unwrap();
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(
            repo.join("Cargo.toml"),
            "[dependencies]\ninner = { path = 'vendor/inner' }\n",
        )
        .unwrap();
        std::os::unix::fs::symlink(&target, repo.join("vendor/inner")).unwrap();
        assert!(super::super::resolved_siblings(&repo.to_string_lossy()).is_empty());

        let sibling = root.join("sibling");
        std::fs::create_dir_all(&sibling).unwrap();
        std::fs::create_dir_all(&target).unwrap();
        std::fs::write(
            target.join("Cargo.toml"),
            "[dependencies]\nsibling = { path = '../../../sibling' }\n",
        )
        .unwrap();
        assert_eq!(
            super::super::resolved_siblings(&repo.to_string_lossy()),
            vec![sibling
                .canonicalize()
                .unwrap()
                .to_string_lossy()
                .into_owned()]
        );
    }
}
