use super::{tree_stamp, unwanted_name, TreeFacts};
use crate::tracked_io;
use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};

type AbsoluteLink<'a> = Option<&'a mut dyn FnMut(&Path, &Path, bool) -> Result<(), String>>;
type EntryStamp<'a> = Option<&'a mut dyn FnMut(&Path, tree_stamp::Digest) -> io::Result<()>>;

pub(super) struct Walk<'a> {
    links: AbsoluteLink<'a>,
    stamp: EntryStamp<'a>,
}

#[cfg(target_os = "macos")]
#[path = "directory_walk.rs"]
mod directory_walk;
#[cfg(target_os = "macos")]
use directory_walk::clean_tree_walk;

/// Count logical bytes and stamp metadata during the same no-follow walk.
/// Dirty or unreadable trees cannot be handed to another checkout.
pub(super) fn tree_payload<'a>(
    root: &Path,
    relative: &Path,
    links: AbsoluteLink<'a>,
    stamp: EntryStamp<'a>,
) -> Result<Option<u64>, String> {
    let path = root.join(relative);
    super::super::launch_memo::note_work("clean_tree_walk");
    #[cfg(any(test, feature = "test-support"))]
    tracked_io::observe_hydration_walk(&path);
    let mut payload = 0;
    let mut walk = Walk { links, stamp };
    if clean_tree_walk(root, &path, &mut payload, &mut walk)? {
        Ok(Some(payload))
    } else {
        Ok(None)
    }
}

pub(super) fn stamp_tree(
    root: &Path,
    paths: &[PathBuf],
    stamp: &mut tree_stamp::Stamp,
) -> Result<BTreeMap<PathBuf, TreeFacts>, String> {
    paths.iter().map(|path| {
        let payload_bytes = tree_payload(root, path, None, Some(&mut |path, digest| stamp.entry(path, digest)))?
            .ok_or("worktree_node_install_incomplete: excluded caches or embedded worktrees prevent source reuse")?;
        Ok((path.clone(), TreeFacts { payload_bytes: Some(payload_bytes), clean_tree: true }))
    }).collect()
}

pub(super) fn check_stamp(
    expected: tree_stamp::Digest,
    actual: tree_stamp::Digest,
    root: &Path,
    sidecar_directory: &Path,
    paths: &[PathBuf],
) -> Result<(), String> {
    if expected == actual {
        return Ok(());
    }
    let first = (|| {
        let mut diff = tree_stamp::Difference::open(sidecar_directory)?;
        for path in paths {
            tree_payload(
                root,
                path,
                None,
                Some(&mut |path, digest| diff.entry(path, digest)),
            )
            .ok()??;
        }
        diff.finish(expected)
    })();
    Err(match first {
        Some(path) => format!(
            "TODO-TEXT(package tree metadata changed; first differing path: {})",
            path.display()
        ),
        None => "TODO-TEXT(package tree metadata changed; first differing path unknown)".into(),
    })
}

#[cfg(not(target_os = "macos"))]
fn clean_tree_walk(
    root: &Path,
    path: &Path,
    payload: &mut u64,
    walk: &mut Walk<'_>,
) -> Result<bool, String> {
    if unwanted_name(path) || super::super::hydration_context::excluded_directory(path) {
        return Ok(false);
    }
    let mut entries = std::fs::read_dir(path)
        .and_then(|entries| entries.collect::<io::Result<Vec<_>>>())
        .map_err(|e| e.to_string())?;
    entries.sort_by_cached_key(|entry| entry.file_name());
    for entry in entries {
        if unwanted_name(Path::new(&entry.file_name())) {
            return Ok(false);
        }
        let path = entry.path();
        let meta = entry.metadata().map_err(|e| e.to_string())?;
        #[cfg(windows)]
        let (is_link, is_directory_link) = {
            use std::os::windows::fs::MetadataExt;
            use windows_sys::Win32::Storage::FileSystem::{
                FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT,
            };
            let attributes = meta.file_attributes();
            (
                attributes & FILE_ATTRIBUTE_REPARSE_POINT != 0,
                attributes & FILE_ATTRIBUTE_DIRECTORY != 0,
            )
        };
        #[cfg(unix)]
        let (is_link, is_directory_link) = (meta.is_symlink(), false);
        let target = if is_link && (walk.stamp.is_some() || walk.links.is_some()) {
            Some(std::fs::read_link(&path).map_err(|e| e.to_string())?)
        } else {
            None
        };
        if let (Some(link), Some(target)) = (walk.links.as_deref_mut(), target.as_deref()) {
            if matches!(
                target.components().next(),
                Some(std::path::Component::Prefix(_) | std::path::Component::RootDir)
            ) {
                link(&path, target, is_directory_link)?;
            }
        }
        let kind = if is_link {
            if is_directory_link {
                b'j'
            } else {
                b'l'
            }
        } else if meta.is_dir() {
            b'd'
        } else if meta.is_file() {
            b'f'
        } else {
            b'o'
        };
        if let Some(stamp) = walk.stamp.as_deref_mut() {
            let time = meta.modified().map_err(|e| e.to_string())?;
            let ns = match time.duration_since(std::time::UNIX_EPOCH) {
                Ok(duration) => duration.as_nanos() as i128,
                Err(error) => -(error.duration().as_nanos() as i128),
            };
            stamp(
                path.strip_prefix(root).unwrap(),
                tree_stamp::metadata_digest(kind, meta.len(), ns, target.as_deref()),
            )
            .map_err(|e| e.to_string())?;
        }
        if kind == b'd' && !clean_tree_walk(root, &path, payload, walk)? {
            return Ok(false);
        }
        if kind == b'f' {
            *payload = payload.saturating_add(meta.len());
        }
    }
    Ok(true)
}

pub(super) fn installed_facts(
    root: &Path,
    directories: &[PathBuf],
    mut stamp: Option<&mut tree_stamp::Stamp>,
) -> (BTreeMap<PathBuf, TreeFacts>, Result<(), String>) {
    let mut facts = BTreeMap::new();
    let mut clean = Ok(());
    for path in directories {
        let directory = root.join(path);
        let result = match stamp.as_deref_mut() {
            Some(stamp) => tree_payload(
                root,
                path,
                None,
                Some(&mut |path, digest| stamp.entry(path, digest)),
            ),
            None => tree_payload(root, path, None, None),
        };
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
