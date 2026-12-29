//! Declared verification evidence that a worker kept inside regenerable build output.
//!
//! Core drops regenerable build output (`target`, `dist`, `node_modules/.cache`, ...) after a
//! delivery, when a checkout sits idle, when hydration replaces a partial cache before a revival,
//! and when a worktree is reclaimed. A worker that kept the evidence it declared in its
//! completion under one of those directories would otherwise lose it while `work show` still
//! listed it. Before any such removal, the declared artifacts inside the doomed directory are
//! copied to a per-task directory under core's data home, and a manifest there records where
//! each one went. Only declared artifacts are copied; everything else in the directory is still
//! dropped.

use crate::private_state::{create_private_dir, open_private_file};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::io;
use std::path::{Component, Path, PathBuf};

/// Directory under core's data home that holds one subdirectory per task.
pub const PRESERVED_ARTIFACTS_DIRECTORY: &str = "preserved-artifacts";

/// Upper bound on the bytes kept for one task. Declared evidence is logs, reports and captured
/// output, which in practice is kilobytes to a few megabytes; 64 MiB leaves ample room for that
/// while stopping a worker that declares a whole build cache from copying gigabytes into core's
/// data home on every drop. An artifact that would cross the cap is refused with
/// `OVER_CAP_NOTICE` rather than copied in part.
pub const PRESERVED_ARTIFACT_CAP_BYTES: u64 = 64 * 1024 * 1024;

/// Named notice for an artifact refused because it would push the task past the cap.
pub const OVER_CAP_NOTICE: &str = "artifact_preservation_over_cap";

const MANIFEST_FILE: &str = "manifest.json";
const FILES_DIRECTORY: &str = "files";

/// Where one declared artifact went when the build output holding it was removed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreservedArtifact {
    /// The absolute path the worker declared.
    pub original_path: String,
    /// The same path relative to the worktree root, kept under the task's `files/` directory.
    pub relative_path: String,
    /// The regenerable directory, relative to the worktree root, whose removal triggered this.
    pub removed_with: String,
    /// The copy's absolute path. None when the artifact was not preserved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preserved_path: Option<String>,
    pub bytes: u64,
    pub recorded_at: i64,
    /// Why the artifact was not preserved (for example `OVER_CAP_NOTICE`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notice: Option<String>,
}

/// The durable record for one task, stored as `manifest.json` in the task's directory.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PreservedArtifactManifest {
    pub task_id: String,
    pub worktree_path: String,
    /// Keyed by the declared absolute path.
    pub artifacts: BTreeMap<String, PreservedArtifact>,
}

/// What one preservation pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct PreservationOutcome {
    /// Declared paths copied in this pass.
    pub preserved: Vec<String>,
    /// One line per artifact that was not preserved, naming the reason.
    pub notices: Vec<String>,
    /// Regenerable directories (relative names) whose declared artifacts could not be copied
    /// because of an I/O failure. The caller keeps these directories rather than delete
    /// evidence it failed to save; a later pass retries.
    pub retain: HashSet<String>,
}

/// Core's preserved-artifact root: `<data home>/cortexkit/prefrontal/preserved-artifacts`.
/// Tests resolve it under their scratch fence instead of the operator's data home.
pub fn preserved_artifacts_root() -> PathBuf {
    if let Some(path) = crate::test_paths::scratch_path(PRESERVED_ARTIFACTS_DIRECTORY) {
        return path;
    }
    artifacts_root_under(crate::data_home::resolve(crate::data_home::WORKTREE))
}

pub(crate) fn artifacts_root_under(home: Option<PathBuf>) -> PathBuf {
    crate::worktree::data_home_or_legacy_default(home)
        .join(prefrontal_core::DATA_DIRECTORY)
        .join(PRESERVED_ARTIFACTS_DIRECTORY)
}

/// A task id becomes one path component; anything that could escape the root is refused.
fn task_directory(root: &Path, task_id: &str) -> Option<PathBuf> {
    let safe = !task_id.is_empty()
        && task_id.len() <= 200
        && task_id
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '.'))
        && task_id != "."
        && task_id != "..";
    safe.then(|| root.join(task_id))
}

/// Read the task's manifest, or None when nothing was ever preserved for it.
pub fn read_manifest(root: &Path, task_id: &str) -> Option<PreservedArtifactManifest> {
    let path = task_directory(root, task_id)?.join(MANIFEST_FILE);
    let text = std::fs::read_to_string(path).ok()?;
    serde_json::from_str(&text).ok()
}

/// Every artifact path the task declared in any of its completion declarations: the same set
/// `work show` lists under COMPLETION ARTIFACTS. Every declaration is read, not just the newest,
/// so a revival that declares again cannot orphan evidence an earlier run declared.
pub fn declared_artifacts_for_task(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    task_id: &str,
) -> Result<Vec<String>, prefrontal_core::manager::store::ManagerStoreError> {
    let results = store.list_task_result_declarations(task_id)?;
    let mut paths = results
        .iter()
        .filter_map(|result| result.result_text.as_deref())
        .flat_map(|text| crate::delivery_review::declared_completion_artifact_paths(Some(text)))
        .collect::<Vec<_>>();
    paths.sort();
    paths.dedup();
    Ok(paths)
}

/// Read the task's declarations and preserve the declared artifacts inside the directories about
/// to be removed. `removing` pairs each directory's name relative to the worktree root with its
/// absolute path. Failures are logged; the returned outcome names directories to retain.
pub fn preserve_for_task_before_removal(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    task_id: &str,
    worktree_path: &str,
    removing: &[(String, PathBuf)],
    now: i64,
) -> PreservationOutcome {
    if removing.is_empty() {
        return PreservationOutcome::default();
    }
    let declared = match declared_artifacts_for_task(store, task_id) {
        Ok(paths) => paths,
        Err(error) => {
            let outcome = PreservationOutcome {
                retain: removing.iter().map(|(name, _)| name.clone()).collect(),
                notices: vec![format!("read declared artifacts: {error}")],
                ..Default::default()
            };
            log_outcome(task_id, &outcome);
            return outcome;
        }
    };
    let outcome = preserve_declared_artifacts(
        &preserved_artifacts_root(),
        task_id,
        Path::new(worktree_path),
        removing,
        &declared,
        now,
    );
    log_outcome(task_id, &outcome);
    outcome
}

pub fn log_outcome(task_id: &str, outcome: &PreservationOutcome) {
    for path in &outcome.preserved {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] INFO: declared artifact preserved before build output removal task_id={task_id} path={path}"
        );
    }
    for notice in &outcome.notices {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: declared artifact not preserved task_id={task_id}: {notice}"
        );
    }
}

/// Copy each declared artifact that lies inside one of the `removing` directories to
/// `<root>/<task_id>/files/<path relative to the worktree root>`, owner-only, and record it in
/// the task's manifest. Undeclared files are never copied.
pub fn preserve_declared_artifacts(
    root: &Path,
    task_id: &str,
    worktree_root: &Path,
    removing: &[(String, PathBuf)],
    declared: &[String],
    now: i64,
) -> PreservationOutcome {
    preserve_declared_artifacts_with_cap(
        root,
        task_id,
        worktree_root,
        removing,
        declared,
        now,
        PRESERVED_ARTIFACT_CAP_BYTES,
    )
}

pub fn preserve_declared_artifacts_with_cap(
    root: &Path,
    task_id: &str,
    worktree_root: &Path,
    removing: &[(String, PathBuf)],
    declared: &[String],
    now: i64,
    cap_bytes: u64,
) -> PreservationOutcome {
    let mut outcome = PreservationOutcome::default();
    let declared = declared
        .iter()
        .map(|path| {
            prefrontal_core::stored_path::resolve_stored_path(path)
                .to_string_lossy()
                .into_owned()
        })
        .collect::<Vec<_>>();
    // Pair each declared artifact with the directory about to take it. Sorting puts a declared
    // directory ahead of the declared files inside it, so those files are recorded against the
    // directory's copy instead of being copied (and counted) twice.
    let mut doomed = declared
        .iter()
        .filter_map(|path| {
            removing.iter().find_map(|(name, directory)| {
                let inside = path_inside(Path::new(path), directory)?;
                Some((path.clone(), name.clone(), Path::new(name).join(inside)))
            })
        })
        .collect::<Vec<_>>();
    if doomed.is_empty() {
        return outcome;
    }
    doomed.sort();
    let Some(task_dir) = task_directory(root, task_id) else {
        outcome.notices.push(format!(
            "task id {task_id:?} cannot name a preservation directory"
        ));
        outcome
            .retain
            .extend(doomed.into_iter().map(|(_, name, _)| name));
        return outcome;
    };
    let files_dir = task_dir.join(FILES_DIRECTORY);
    let mut manifest = read_manifest(root, task_id).unwrap_or_else(|| PreservedArtifactManifest {
        task_id: task_id.to_string(),
        ..Default::default()
    });
    manifest.artifacts = manifest
        .artifacts
        .into_iter()
        .map(|(path, mut entry)| {
            let path = prefrontal_core::stored_path::resolve_stored_path(path)
                .to_string_lossy()
                .into_owned();
            entry.original_path =
                prefrontal_core::stored_path::resolve_stored_path(entry.original_path)
                    .to_string_lossy()
                    .into_owned();
            (path, entry)
        })
        .collect();
    manifest.worktree_path = worktree_root.to_string_lossy().into_owned();
    let mut retained = manifest
        .artifacts
        .values()
        .filter_map(|entry| {
            let path = Path::new(entry.preserved_path.as_deref()?);
            Some((path.to_path_buf(), entry.bytes))
        })
        .collect::<Vec<_>>();
    // A retained directory copy already includes the bytes of its separately declared children.
    // Sort by path components so each copy root comes before all rows it covers.
    retained.sort_unstable_by(|(left, lb), (right, rb)| left.cmp(right).then_with(|| rb.cmp(lb)));
    let mut total = 0_u64;
    let mut kept = BTreeMap::<PathBuf, u64>::new();
    for (path, bytes) in retained {
        if !kept
            .last_key_value()
            .is_some_and(|(root, _)| path.starts_with(root))
        {
            total = total.saturating_add(bytes);
            kept.insert(path, bytes);
        }
    }
    let mut copied_roots: Vec<(PathBuf, PathBuf)> = Vec::new();
    for (original, removed_with, relative) in doomed {
        let source = Path::new(&original);
        let destination = files_dir.join(&relative);
        let mut entry = PreservedArtifact {
            original_path: original.clone(),
            relative_path: relative.to_string_lossy().into_owned(),
            removed_with: removed_with.clone(),
            preserved_path: None,
            bytes: 0,
            recorded_at: now,
            notice: None,
        };
        // A file inside a directory this pass already copied is already at its place.
        if let Some((_, copied)) = copied_roots
            .iter()
            .find(|(copied_source, _)| source.starts_with(copied_source))
        {
            if destination.starts_with(copied) && destination.exists() {
                entry.bytes = regular_bytes(&destination).unwrap_or(0);
                entry.preserved_path = Some(destination.to_string_lossy().into_owned());
                manifest.artifacts.insert(original.clone(), entry);
                outcome.preserved.push(original);
                continue;
            }
        }
        let metadata = match std::fs::symlink_metadata(source) {
            Ok(metadata) => metadata,
            // Already gone: there is nothing to save, and nothing to record as saved.
            Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
            Err(error) => {
                outcome
                    .notices
                    .push(format!("{original}: inspect before preservation: {error}"));
                outcome.retain.insert(removed_with);
                continue;
            }
        };
        if metadata.file_type().is_symlink() {
            let notice = "declared artifact is a symbolic link; only regular files and directories are preserved".to_string();
            outcome.notices.push(format!("{original}: {notice}"));
            manifest.artifacts.entry(original).or_insert(entry).notice = Some(notice);
            continue;
        }
        let bytes = match regular_bytes(source) {
            Ok(bytes) => bytes,
            Err(error) => {
                outcome
                    .notices
                    .push(format!("{original}: measure before preservation: {error}"));
                outcome.retain.insert(removed_with);
                continue;
            }
        };
        entry.bytes = bytes;
        // Only a successful copy replaces bytes already charged to this task. A missing source
        // or a refusal leaves its old copy charged, even when the cache directory was recreated.
        let parent_copy = destination
            .ancestors()
            .skip(1)
            .find(|parent| kept.contains_key(*parent));
        let replaced_bytes = if parent_copy.is_some() {
            match regular_bytes(&destination) {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
                Err(error) => {
                    outcome
                        .notices
                        .push(format!("{original}: measure previous copy: {error}"));
                    outcome.retain.insert(removed_with);
                    continue;
                }
            }
        } else {
            kept.range(destination.clone()..)
                .take_while(|(path, _)| path.starts_with(&destination))
                .fold(0_u64, |total, (_, bytes)| total.saturating_add(*bytes))
        };
        let projected = total.saturating_sub(replaced_bytes).saturating_add(bytes);
        if projected > cap_bytes {
            let notice = format!(
                "{OVER_CAP_NOTICE}: {bytes} bytes would bring this task's preserved artifacts to {projected} bytes, above the {cap_bytes}-byte cap; not preserved"
            );
            outcome.notices.push(format!("{original}: {notice}"));
            manifest.artifacts.entry(original).or_insert(entry).notice = Some(notice);
            continue;
        }
        let copied = (|| {
            if destination.exists() {
                remove_path(&destination)?;
            }
            if let Some(parent) = destination.parent() {
                create_private_dir(parent)?;
            }
            copy_private(source, &destination)
        })();
        match copied {
            Ok(()) => {
                total = projected;
                if let Some(parent) = parent_copy {
                    if let Some(size) = kept.get_mut(parent) {
                        *size = size.saturating_sub(replaced_bytes).saturating_add(bytes);
                    }
                    if let Some(parent_entry) = manifest
                        .artifacts
                        .values_mut()
                        .find(|row| row.preserved_path.as_deref().map(Path::new) == Some(parent))
                    {
                        parent_entry.bytes = kept[parent];
                    }
                } else {
                    kept.retain(|path, _| !path.starts_with(&destination));
                    kept.insert(destination.clone(), bytes);
                }
                prefrontal_core::write_ledger::credit(
                    prefrontal_core::write_ledger::Domain::Artifacts,
                    task_id,
                    bytes,
                    0,
                );
                entry.preserved_path = Some(destination.to_string_lossy().into_owned());
                if metadata.is_dir() {
                    copied_roots.push((source.to_path_buf(), destination.clone()));
                }
                manifest.artifacts.insert(original.clone(), entry);
                outcome.preserved.push(original);
            }
            Err(error) => {
                outcome.notices.push(format!(
                    "{original}: copy to {}: {error}",
                    destination.display()
                ));
                outcome.retain.insert(removed_with);
            }
        }
    }
    if let Err(error) = serde_json::to_vec_pretty(&manifest)
        .map_err(io::Error::other)
        .and_then(|bytes| {
            crate::private_state::write_private_atomic_attributed(
                prefrontal_core::write_ledger::Domain::Artifacts,
                task_id,
                &task_dir.join(MANIFEST_FILE),
                &bytes,
            )
        })
    {
        // Without the manifest `work show` cannot point at the copies, so keep the originals.
        outcome
            .notices
            .push(format!("record preserved artifacts for {task_id}: {error}"));
        outcome
            .retain
            .extend(removing.iter().map(|(name, _)| name.clone()));
    }
    outcome
}

/// `path` relative to `directory` when it lies inside it, or an empty path when they are equal.
/// Paths with `..` components
/// are refused outright; a path spelled through a symlinked ancestor (such as macOS `/var` and
/// `/private/var`) is compared after resolving its parent.
fn path_inside(path: &Path, directory: &Path) -> Option<PathBuf> {
    if !path.is_absolute()
        || path
            .components()
            .any(|component| matches!(component, Component::ParentDir))
    {
        return None;
    }
    if let Ok(relative) = path.strip_prefix(directory) {
        return Some(relative.to_path_buf());
    }
    let directory = std::fs::canonicalize(directory).ok()?;
    let name = path.file_name()?;
    let parent = std::fs::canonicalize(path.parent()?).ok()?;
    parent
        .join(name)
        .strip_prefix(&directory)
        .ok()
        .map(Path::to_path_buf)
}

/// Sum of regular-file lengths under `path`, never following symlinks.
fn regular_bytes(path: &Path) -> io::Result<u64> {
    let metadata = std::fs::symlink_metadata(path)?;
    if metadata.is_file() {
        return Ok(metadata.len());
    }
    if !metadata.is_dir() {
        return Ok(0);
    }
    let mut bytes = 0_u64;
    for entry in std::fs::read_dir(path)? {
        bytes = bytes.saturating_add(regular_bytes(&entry?.path())?);
    }
    Ok(bytes)
}

/// Copy a regular file or a directory tree with owner-only modes. Symlinks and special files
/// inside a declared directory are skipped: they are not evidence bytes, and following them could
/// copy something outside the worktree.
fn copy_private(source: &Path, destination: &Path) -> io::Result<()> {
    let metadata = std::fs::symlink_metadata(source)?;
    if metadata.is_dir() {
        create_private_dir(destination)?;
        for entry in std::fs::read_dir(source)? {
            let entry = entry?;
            let kind = entry.file_type()?;
            if kind.is_dir() || kind.is_file() {
                copy_private(&entry.path(), &destination.join(entry.file_name()))?;
            }
        }
        return Ok(());
    }
    if !metadata.is_file() {
        return Ok(());
    }
    let mut input = std::fs::File::open(source)?;
    let mut output = open_private_file(destination)?;
    output.set_len(0)?;
    io::copy(&mut input, &mut output)?;
    output.sync_all()
}

fn remove_path(path: &Path) -> io::Result<()> {
    let metadata = std::fs::symlink_metadata(path)?;
    if metadata.is_dir() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn scratch(label: &str) -> PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let root = prefrontal_core_store::scratch_root().join(format!(
            "artifact-preservation-{label}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&root).unwrap();
        root
    }

    #[test]
    fn declared_removal_root_is_preserved() {
        let base = scratch("declared-root");
        let worktree = base.join("worktree");
        let cache = worktree.join("node_modules");
        let large = worktree.join(".next");
        std::fs::create_dir_all(&cache).unwrap();
        std::fs::create_dir_all(&large).unwrap();
        std::fs::write(cache.join("receipt.log"), b"evidence").unwrap();
        std::fs::write(large.join("oversized.log"), [0; 65]).unwrap();
        let root = base.join("preserved");
        let declared = [cache.display().to_string(), large.display().to_string()];

        let outcome = preserve_declared_artifacts_with_cap(
            &root,
            "bg_declared_root",
            &worktree,
            &[
                ("node_modules".into(), cache.clone()),
                (".next".into(), large),
            ],
            &declared,
            1,
            64,
        );

        assert_eq!(outcome.preserved, [declared[0].clone()]);
        assert!(outcome.retain.is_empty());
        assert_eq!(outcome.notices.len(), 1);
        assert!(outcome.notices[0].starts_with(&format!("{}: {OVER_CAP_NOTICE}", declared[1])));
        assert!(!root.join("bg_declared_root/files/.next").exists());
        std::fs::remove_dir_all(cache).unwrap();
        let saved = root.join("bg_declared_root/files/node_modules/receipt.log");
        assert_eq!(std::fs::read(saved).unwrap(), b"evidence");
        std::fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn nested_manifest_rows_do_not_spend_cap_twice() {
        let base = scratch("nested-cap");
        let worktree = base.join("worktree");
        let first = worktree.join("node_modules");
        let bundle = first.join("bundle");
        let child = bundle.join("receipt.log");
        let second = worktree.join("pkg/node_modules");
        let summary = second.join("summary.log");
        std::fs::create_dir_all(&bundle).unwrap();
        std::fs::create_dir_all(&second).unwrap();
        std::fs::write(&child, [b'a'; 40]).unwrap();
        std::fs::write(&summary, [b'b'; 20]).unwrap();
        let root = base.join("preserved");
        let declared = [bundle, child, summary].map(|path| path.display().to_string());
        let outcome = preserve_declared_artifacts_with_cap(
            &root,
            "bg_nested_cap",
            &worktree,
            &[("node_modules".into(), first.clone())],
            &declared,
            1,
            64,
        );
        assert_eq!(outcome.preserved, declared[..2]);
        std::fs::remove_dir_all(first).unwrap();

        let outcome = preserve_declared_artifacts_with_cap(
            &root,
            "bg_nested_cap",
            &worktree,
            &[("pkg/node_modules".into(), second.clone())],
            &declared,
            2,
            64,
        );
        assert_eq!(outcome.preserved, declared[2..], "{outcome:?}");
        std::fs::remove_dir_all(second).unwrap();
        let manifest = read_manifest(&root, "bg_nested_cap").unwrap();
        let saved = declared
            .each_ref()
            .map(|path| Path::new(manifest.artifacts[path].preserved_path.as_deref().unwrap()));
        assert_eq!(saved[1].parent(), Some(saved[0]));
        assert_eq!(std::fs::read(saved[1]).unwrap(), [b'a'; 40]);
        assert_eq!(std::fs::read(saved[2]).unwrap(), [b'b'; 20]);
        std::fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn recreating_a_cache_does_not_reset_the_tasks_artifact_cap() {
        let base = scratch("recreated-cache-cap");
        let worktree = base.join("worktree");
        let cache = worktree.join("node_modules/.cache");
        let (first, second) = (cache.join("first.log"), cache.join("second.log"));
        let root = base.join("preserved");
        let declared = [&first, &second].map(|path| path.display().to_string());
        let purge = |now| {
            preserve_declared_artifacts_with_cap(
                &root,
                "bg_recreated",
                &worktree,
                &[("node_modules/.cache".into(), cache.clone())],
                &declared,
                now,
                64,
            )
        };
        std::fs::create_dir_all(&cache).unwrap();
        std::fs::write(&first, [b'a'; 40]).unwrap();
        assert_eq!(purge(1).preserved, declared[..1]);
        std::fs::remove_dir_all(&cache).unwrap();
        std::fs::create_dir_all(&cache).unwrap();
        std::fs::write(&second, [b'b'; 25]).unwrap();

        let outcome = purge(2);
        assert!(
            outcome
                .notices
                .iter()
                .any(|notice| notice.contains(OVER_CAP_NOTICE)),
            "{outcome:?}"
        );
        assert_eq!(
            std::fs::read(root.join("bg_recreated/files/node_modules/.cache/first.log")).unwrap(),
            [b'a'; 40]
        );
        assert!(!root
            .join("bg_recreated/files/node_modules/.cache/second.log")
            .exists());
        std::fs::remove_dir_all(base).unwrap();
    }

    #[test]
    fn over_cap_artifact_gets_the_named_notice_and_no_partial_copy() {
        let base = scratch("over-cap");
        let worktree = base.join("worktree");
        let cache = worktree.join("node_modules/.cache");
        std::fs::create_dir_all(cache.join("evidence")).unwrap();
        let small = cache.join("evidence/small.log");
        let large = cache.join("evidence/large.log");
        std::fs::write(&small, vec![1_u8; 40]).unwrap();
        std::fs::write(&large, vec![2_u8; 100]).unwrap();
        let root = base.join("preserved");
        let declared = [
            large.to_string_lossy().into_owned(),
            small.to_string_lossy().into_owned(),
        ];

        let outcome = preserve_declared_artifacts_with_cap(
            &root,
            "bg_over_cap",
            &worktree,
            &[("node_modules/.cache".to_string(), cache.clone())],
            &declared,
            7,
            64,
        );

        assert_eq!(
            outcome.preserved,
            vec![small.to_string_lossy().into_owned()]
        );
        assert_eq!(outcome.notices.len(), 1, "{:?}", outcome.notices);
        assert!(
            outcome.notices[0].contains(OVER_CAP_NOTICE),
            "{:?}",
            outcome.notices
        );
        assert!(
            outcome.retain.is_empty(),
            "the cap refuses the copy, not the drop"
        );
        let manifest = read_manifest(&root, "bg_over_cap").expect("manifest recorded");
        let refused = &manifest.artifacts[large.to_str().unwrap()];
        assert!(refused.preserved_path.is_none());
        assert!(refused
            .notice
            .as_deref()
            .unwrap()
            .starts_with(OVER_CAP_NOTICE));
        assert!(
            !root
                .join("bg_over_cap/files/node_modules/.cache/evidence/large.log")
                .exists(),
            "an over-cap artifact is refused whole, never truncated"
        );
        let kept = &manifest.artifacts[small.to_str().unwrap()];
        assert_eq!(
            std::fs::read(kept.preserved_path.as_deref().unwrap()).unwrap(),
            vec![1_u8; 40]
        );
        let _ = std::fs::remove_dir_all(base);
    }

    #[test]
    fn artifacts_outside_the_removed_directory_and_undeclared_files_are_left_alone() {
        let base = scratch("scope");
        let worktree = base.join("worktree");
        let cache = worktree.join("node_modules/.cache");
        std::fs::create_dir_all(&cache).unwrap();
        std::fs::write(cache.join("undeclared.bin"), b"cache").unwrap();
        std::fs::write(worktree.join("report.md"), b"report").unwrap();
        let root = base.join("preserved");
        let outcome = preserve_declared_artifacts(
            &root,
            "bg_scope",
            &worktree,
            &[("node_modules/.cache".to_string(), cache.clone())],
            &[worktree.join("report.md").to_string_lossy().into_owned()],
            1,
        );
        assert_eq!(outcome, PreservationOutcome::default());
        assert!(
            !root.join("bg_scope").exists(),
            "nothing declared was at risk"
        );
        let _ = std::fs::remove_dir_all(base);
    }

    #[cfg(unix)]
    #[test]
    fn declared_artifacts_are_preserved_through_a_relocated_target_link() {
        let base = scratch("relocated-target");
        let worktree = base.join("bg_relocated");
        let destination = base.join("external").join("bg_relocated");
        std::fs::create_dir_all(&worktree).unwrap();
        std::fs::create_dir_all(destination.join("evidence")).unwrap();
        std::fs::write(
            destination.join("CACHEDIR.TAG"),
            b"Signature: 8a477f597d28d172789f06886806bc55\n",
        )
        .unwrap();
        std::fs::write(
            destination.join("evidence/through-link.log"),
            b"linked evidence",
        )
        .unwrap();
        std::fs::write(
            destination.join("evidence/resolved.log"),
            b"resolved evidence",
        )
        .unwrap();
        std::os::unix::fs::symlink(&destination, worktree.join("target")).unwrap();
        let declared = [
            worktree
                .join("target/evidence/through-link.log")
                .to_string_lossy()
                .into_owned(),
            destination
                .join("evidence/resolved.log")
                .to_string_lossy()
                .into_owned(),
        ];
        let root = base.join("preserved");
        let outcome = preserve_declared_artifacts(
            &root,
            "bg_relocated",
            &worktree,
            &[("target".into(), worktree.join("target"))],
            &declared,
            1,
        );
        assert_eq!(outcome.preserved.len(), 2, "{outcome:?}");
        assert!(outcome.retain.is_empty());
        assert!(outcome.notices.is_empty(), "{outcome:?}");
        std::fs::remove_file(worktree.join("target")).unwrap();
        std::fs::remove_dir_all(destination).unwrap();
        let manifest = read_manifest(&root, "bg_relocated").unwrap();
        for (original, expected) in declared.iter().zip([
            b"linked evidence".as_slice(),
            b"resolved evidence".as_slice(),
        ]) {
            let saved = manifest.artifacts[original]
                .preserved_path
                .as_ref()
                .unwrap();
            assert_eq!(std::fs::read(saved).unwrap(), expected);
        }
        let _ = std::fs::remove_dir_all(base);
    }

    #[cfg(unix)]
    #[test]
    fn preserved_directory_tree_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let base = scratch("modes");
        let worktree = base.join("worktree");
        let evidence = worktree.join("target/evidence");
        std::fs::create_dir_all(evidence.join("nested")).unwrap();
        std::fs::write(evidence.join("nested/out.txt"), b"out").unwrap();
        let root = base.join("preserved");
        let declared = [
            evidence.to_string_lossy().into_owned(),
            evidence
                .join("nested/out.txt")
                .to_string_lossy()
                .into_owned(),
        ];
        let outcome = preserve_declared_artifacts(
            &root,
            "bg_modes",
            &worktree,
            &[("target".to_string(), worktree.join("target"))],
            &declared,
            1,
        );
        assert_eq!(outcome.preserved.len(), 2, "{outcome:?}");
        let task = root.join("bg_modes");
        let mut pending = vec![task.clone()];
        while let Some(path) = pending.pop() {
            let metadata = std::fs::symlink_metadata(&path).unwrap();
            let mode = metadata.permissions().mode() & 0o777;
            if metadata.is_dir() {
                assert_eq!(mode, 0o700, "{}", path.display());
                pending.extend(std::fs::read_dir(&path).unwrap().map(|e| e.unwrap().path()));
            } else {
                assert_eq!(mode, 0o600, "{}", path.display());
            }
        }
        let manifest = read_manifest(&root, "bg_modes").unwrap();
        let nested = &manifest.artifacts[evidence.join("nested/out.txt").to_str().unwrap()];
        assert_eq!(
            nested.preserved_path.as_deref(),
            Some(
                task.join("files/target/evidence/nested/out.txt")
                    .to_str()
                    .unwrap()
            )
        );
        let _ = std::fs::remove_dir_all(base);
    }
}
