//! Removal of checkout-local build entries.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};

pub fn is_dependency_cache(relative: &str) -> bool {
    Path::new(relative)
        .components()
        .any(|part| part.as_os_str() == "node_modules")
}

pub(super) fn parse_wholly_ignored_directories(stdout: &[u8]) -> Vec<String> {
    let mut entries = stdout
        .split(|byte| *byte == 0)
        .filter(|entry| !entry.is_empty())
        .collect::<Vec<_>>();
    entries.sort_unstable();
    let mut directories = Vec::new();
    for (index, entry) in entries.iter().enumerate() {
        let directory = entry.strip_suffix(b"/").unwrap_or(entry);
        // Git also lists a directory that is not ignored itself when everything inside it is,
        // and then lists those contents as well. In sorted order they follow the directory
        // directly. A directory git folded as wholly ignored has nothing listed beneath it.
        if entries
            .get(index + 1)
            .is_some_and(|next| next.starts_with(entry))
        {
            continue;
        }
        if let Ok(directory) = std::str::from_utf8(directory) {
            directories.push(directory.to_string());
        }
    }
    directories
}

/// A revival can rebuild Cargo output and replace `node_modules`. It cannot restore package
/// `dist` directories, tool caches or package-manager stores outside `node_modules`.
pub fn revival_restored_build_output(
    worktree_path: &str,
    directories: Vec<(String, PathBuf)>,
) -> Vec<(String, PathBuf)> {
    let root = Path::new(worktree_path);
    directories
        .into_iter()
        .filter(|(name, path)| {
            super::owned_cargo_target(root, path)
                || Path::new(name)
                    .file_name()
                    .is_some_and(|part| part == "node_modules")
        })
        .collect()
}

/// A revival can reuse a Rust seed even when its dependencies never needed rehydration.
pub fn has_missing_purged_cargo_output(worktree: &super::TaskWorktree, run_anchor: i64) -> bool {
    let root = Path::new(&worktree.path);
    worktree
        .build_output_removed
        .as_ref()
        .is_some_and(|removal| {
            removal.removed_at >= run_anchor
                && removal.entries.iter().any(|entry| {
                    let relative = Path::new(&entry.path);
                    let path = root.join(relative);
                    relative
                        .components()
                        .all(|part| matches!(part, std::path::Component::Normal(_)))
                        && !is_dependency_cache(&entry.path)
                        && path
                            .symlink_metadata()
                            .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
                        && super::owned_cargo_target(root, &path)
                })
        })
}

#[path = "worktree_background_qos.rs"]
mod background_qos;
pub(super) use background_qos::BackgroundQos;

/// Remove a build entry without following links inside it. Core does not create or track an
/// external build-output root, so it can unlink a cache symlink but cannot delete its destination.
pub(super) fn remove(worktree: &Path, path: &Path) -> io::Result<bool> {
    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.file_type().is_symlink() {
        return (if metadata.is_dir() {
            std::fs::remove_dir_all(path)
        } else {
            std::fs::remove_file(path)
        })
        .map(|()| true);
    }

    let link = std::fs::read_link(path)?;
    let destination = path.parent().unwrap_or(worktree).join(link);
    unlink(path, &metadata)?;
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] INFO: removed the build output link {} but left its destination {} in place: prefrontal deletes build output only inside a checkout, so delete that folder by hand if nothing else uses it",
        path.display(),
        destination.display(),
    );
    Ok(true)
}

fn unlink(path: &Path, _metadata: &std::fs::Metadata) -> io::Result<()> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileTypeExt;
        if _metadata.file_type().is_symlink_dir() {
            return std::fs::remove_dir(path);
        }
    }
    std::fs::remove_file(path)
}

/// Inspect a possible build link only after ruling out linked ancestors below the checkout.
pub(super) fn is_local_link(worktree: &Path, relative: &Path) -> bool {
    let mut current = worktree.to_path_buf();
    let mut components = relative.components().peekable();
    while let Some(component) = components.next() {
        if !matches!(component, std::path::Component::Normal(_)) {
            return false;
        }
        current.push(component);
        let Ok(metadata) = std::fs::symlink_metadata(&current) else {
            return false;
        };
        if components.peek().is_none() {
            return metadata.file_type().is_symlink();
        }
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            return false;
        }
    }
    false
}

/// Unlink build entries before Git or recursive checkout removal so cleanup can report the
/// destinations it leaves behind. Do not scan inside caches or nested checkouts.
pub(super) fn remove_links_before_reclaim(worktree: &Path) -> io::Result<()> {
    if !std::fs::symlink_metadata(worktree)
        .is_ok_and(|metadata| metadata.is_dir() && !metadata.file_type().is_symlink())
    {
        return Ok(());
    }
    let mut pending = vec![worktree.to_path_buf()];
    let mut cargo_targets = HashMap::new();
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(&directory)? {
            let entry = entry?;
            if entry.file_name() == ".git" {
                continue;
            }
            let kind = entry.file_type()?;
            if !kind.is_symlink() && !kind.is_dir() {
                continue;
            }
            let path = entry.path();
            let build_output = path.file_name().is_some_and(|name| name == "target")
                || super::is_build_output_directory(worktree, path.strip_prefix(worktree).unwrap())
                || path
                    .ancestors()
                    .skip(1)
                    .take_while(|owner| owner.starts_with(worktree))
                    .any(|owner| {
                        cargo_targets
                            .entry(owner.to_path_buf())
                            .or_insert_with(|| configured_cargo_targets(owner))
                            .iter()
                            .any(|target| target == &path)
                    });
            if kind.is_symlink() {
                if build_output {
                    remove(worktree, &path)?;
                    // A configured output can itself be the link to the owner's manifest.
                    if path.file_name().is_some_and(|name| name == "Cargo.toml") {
                        cargo_targets.insert(directory.clone(), Vec::new());
                    }
                }
            } else if !build_output && path.join(".git").symlink_metadata().is_err() {
                pending.push(path);
            }
        }
    }
    Ok(())
}

/// Cargo's checkout-local target directory is regenerable too. Absolute paths qualify only inside
/// this checkout; shared output directories and paths escaping the checkout are not owned caches.
pub fn configured_local_build_directory(root: &Path) -> Option<String> {
    if !root.join("Cargo.toml").is_file() {
        return None;
    }
    cargo_build_directory(root, &read_local_cargo_config(root)?)
}

/// Read the worker checkout's Cargo environment, not the core process's unrelated target setting.
/// Cargo's `relative = true` values are relative to the directory containing `.cargo`.
pub fn configured_local_cargo_env_directory(root: &Path) -> Option<String> {
    if !root.join("Cargo.toml").is_file() {
        return None;
    }
    ambient_cargo_target(root)
        .or_else(|| cargo_env_directory(root, &read_local_cargo_config(root)?))
}

fn configured_cargo_targets(root: &Path) -> Vec<PathBuf> {
    if !root.join("Cargo.toml").is_file() {
        return Vec::new();
    }
    let config = read_local_cargo_config(root);
    let build = config
        .as_ref()
        .and_then(|value| cargo_build_directory(root, value));
    let env = ambient_cargo_target(root).or_else(|| {
        config
            .as_ref()
            .and_then(|value| cargo_env_directory(root, value))
    });
    [build, env]
        .into_iter()
        .flatten()
        .map(|directory| root.join(directory))
        .collect()
}

fn read_local_cargo_config(root: &Path) -> Option<toml::Value> {
    let cargo = root.join(".cargo");
    if !std::fs::symlink_metadata(&cargo).is_ok_and(|m| m.is_dir() && !m.file_type().is_symlink()) {
        return None;
    }
    for name in ["config.toml", "config"] {
        let config = cargo.join(name);
        if !std::fs::symlink_metadata(&config)
            .is_ok_and(|m| m.is_file() && !m.file_type().is_symlink())
        {
            continue;
        }
        #[cfg(test)]
        CARGO_CONFIG_READS.with(|reads| reads.set(reads.get() + 1));
        return toml::from_str(&std::fs::read_to_string(config).ok()?).ok();
    }
    None
}

#[cfg(test)]
thread_local! {
    static CARGO_CONFIG_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn cargo_build_directory(root: &Path, value: &toml::Value) -> Option<String> {
    let directory = value.get("build")?.get("target-dir")?.as_str()?;
    checkout_relative_build_directory(root, directory)
}

fn ambient_cargo_target(root: &Path) -> Option<String> {
    // Relative ambient settings belong to the core's cwd, not to a worker's checkout.
    let directory = std::env::var_os("CARGO_TARGET_DIR")?;
    if !Path::new(&directory).is_absolute() {
        return None;
    }
    checkout_relative_build_directory(root, directory.to_str()?)
}

fn cargo_env_directory(root: &Path, value: &toml::Value) -> Option<String> {
    let setting = value.get("env")?.get("CARGO_TARGET_DIR")?;
    let directory = setting
        .as_str()
        .or_else(|| setting.get("value")?.as_str())?;
    checkout_relative_build_directory(root, directory)
}

fn checkout_relative_build_directory(root: &Path, directory: &str) -> Option<String> {
    let path = Path::new(directory);
    let local = if path.is_absolute() {
        path.strip_prefix(root).ok()?.to_str()?
    } else {
        directory
    };
    super::is_safe_relative_path(local).then(|| super::git_relative_key(local).into_owned())
}

#[cfg(all(test, unix))]
#[path = "worktree_build_output_tests.rs"]
mod tests;
