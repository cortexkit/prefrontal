use super::{unwanted_name, TreeFacts};
use crate::tracked_io;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[cfg(target_os = "macos")]
#[path = "directory_walk.rs"]
mod directory_walk;
#[cfg(target_os = "macos")]
use directory_walk::clean_tree_walk;

/// Inspect directory names, never package contents or symlink targets. If a
/// tree contains leftovers or an embedded checkout, choose install instead of
/// cloning them and deleting them afterwards.
pub(super) fn clean_tree(path: &Path) -> Result<bool, String> {
    super::super::launch_memo::note_work("clean_tree_walk");
    clean_tree_walk(path, &mut None)
}

/// Count a clean tree's logical payload during the same directory traversal.
/// A dirty or unreadable tree cannot seed a clone or be recorded as a verified install.
pub(super) fn clean_tree_payload(path: &Path) -> Result<Option<u64>, String> {
    super::super::launch_memo::note_work("clean_tree_walk");
    #[cfg(any(test, feature = "test-support"))]
    tracked_io::observe_hydration_walk(path);
    #[cfg(unix)]
    let mut payload = Some(0);
    #[cfg(windows)]
    let mut payload = tracked_io::payload_metadata(path)
        .is_some_and(|meta| meta.is_dir())
        .then_some(0);
    if clean_tree_walk(path, &mut payload)? {
        Ok(Some(payload.unwrap_or(0)))
    } else {
        Ok(None)
    }
}

#[cfg(not(target_os = "macos"))]
fn clean_tree_walk(path: &Path, payload: &mut Option<u64>) -> Result<bool, String> {
    if unwanted_name(path) || super::super::hydration_context::excluded_directory(path) {
        return Ok(false);
    }
    for entry in std::fs::read_dir(path).map_err(|e| e.to_string())? {
        let entry = entry.map_err(|e| e.to_string())?;
        if unwanted_name(Path::new(&entry.file_name())) {
            return Ok(false);
        }
        let kind = entry.file_type().map_err(|e| e.to_string())?;
        if kind.is_dir() {
            let path = entry.path();
            // Validate every directory as before, but don't count bytes inside
            // Windows reparse points, even when reported as directories.
            #[cfg(windows)]
            let payload = if payload.is_some()
                && !tracked_io::payload_metadata(&path).is_some_and(|meta| meta.is_dir())
            {
                &mut None
            } else {
                &mut *payload
            };
            if !clean_tree_walk(&path, payload)? {
                return Ok(false);
            }
        } else if kind.is_file() {
            if let Some(bytes) = payload {
                #[cfg(unix)]
                let metadata = entry.metadata().ok();
                #[cfg(windows)]
                let metadata = tracked_io::payload_metadata(&entry.path());
                if let Some(meta) = metadata.filter(|meta| meta.is_file()) {
                    *bytes = bytes.saturating_add(meta.len());
                }
            }
        }
    }
    Ok(true)
}

pub(super) fn installed_facts(
    root: &Path,
    directories: &[PathBuf],
) -> (BTreeMap<PathBuf, TreeFacts>, Result<(), String>) {
    let mut facts = BTreeMap::new();
    let mut clean = Ok(());
    for path in directories {
        let directory = root.join(path);
        let result = clean_tree_payload(&directory);
        let clean_tree = matches!(&result, Ok(Some(_)));
        let payload_bytes = match result {
            Ok(Some(bytes)) => bytes,
            other => {
                clean = clean.and_then(|()| {
                    other?;
                    Err("worktree_node_install_incomplete: frozen install left excluded caches or nested worktrees".into())
                });
                // Still credit the bytes written by an install that cannot be
                // recorded. This path is only for invalid/unreadable trees.
                tracked_io::tree_payload(&directory)
            }
        };
        facts.insert(
            path.clone(),
            TreeFacts {
                payload_bytes: Some(payload_bytes),
                clean_tree,
            },
        );
    }
    tracked_io::credit(
        prefrontal_core::write_ledger::Domain::NodeModulesInstall,
        "",
        facts.values().filter_map(|facts| facts.payload_bytes).sum(),
        0,
    );
    (facts, clean)
}

#[cfg(all(test, unix))]
#[path = "clean_tree_tests.rs"]
mod tests;
