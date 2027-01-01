//! When a lockfile-based install fails or is disabled, use a copy of the main checkout's
//! packages if its lockfile and manifests are the same, or report that nothing was
//! installed. Nobody checked the copy against the lockfile, so it gets no install receipt
//! and never becomes a source for other checkouts.
use super::super::{hydration_fs, HydrationStrategy};
use super::*;
use std::path::Component;

/// Marks a checkout whose packages are such a copy.
const COPY_MARK: &str = "alfonso-node-unverified-copy.json";
/// Enough of a copy error for the log. A full disk fails every file of a large tree.
const MAX_REASON_CHARS: usize = 600;

/// The reason in one line, and the command that repeats the install.
fn recovery(root: &Path, error: &str) -> (String, String) {
    // Rendering the recovery command must not probe the tool that just failed.
    let package: serde_json::Value = read_bounded(&root.join("package.json"))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok())
        .unwrap_or_default();
    let manager = manager_and_lock(root, &package).map(|(manager, _)| manager);
    let version = package["packageManager"]
        .as_str()
        .and_then(|value| value.split_once('@').map(|(_, version)| version))
        .unwrap_or_else(|| {
            if root.join(".yarnrc.yml").exists() {
                "unknown"
            } else {
                "1.unknown"
            }
        });
    let command = manager
        .map(|manager| install_command(manager, version, manager, false))
        .unwrap_or_else(|| "npm install --ignore-scripts".into());
    let reason = error
        .strip_prefix("worktree_node_hydration_failed:")
        .unwrap_or(error)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    (reason, command)
}

pub(in crate::worktree) fn failure_notice(root: &Path, error: &str) -> String {
    let (reason, command) = recovery(root, error);
    format!("Node dependencies were not installed: {reason}; if needed, run `{command}` in the worktree.")
}

pub(in crate::worktree) fn copy_notice(root: &Path, error: &str) -> String {
    let (reason, command) = recovery(root, error);
    let reason = reason.trim_end_matches('.');
    format!("The install failed: {reason}. node_modules holds a copy of the main checkout's packages instead. The lockfile is the same, but the packages weren't checked against it. If one is missing or wrong, run `{command}` in the worktree.")
}

pub(super) fn holds_copy(root: &Path) -> Result<bool, String> {
    Ok(admin(root)?.join(COPY_MARK).exists())
}

/// An install receipt replaces the mark.
pub(super) fn forget_copy(admin: &Path) -> Result<(), String> {
    remove_state(&admin.join(COPY_MARK))
}

fn remove_state(path: &Path) -> Result<(), String> {
    match std::fs::remove_file(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => {
            Err(format!("{}: {error}", path.display()))
        }
        _ => Ok(()),
    }
}

/// Put a copy of `source`'s packages in place of an install. `source` is
/// the main checkout, or `None` if its lockfile or manifests differ. If no copy can be made,
/// keep the original reason the packages were not installed.
pub(super) fn copy_instead(
    root: &Path,
    source: Option<&Path>,
    temp: &Path,
    config: &WorktreesConfig,
    expected: &TreeFingerprint,
    install_error: String,
    notes: &mut Vec<String>,
    before_remove: Option<HydrationRemovalHook<'_>>,
) -> Result<(), String> {
    let install_was_off = super::super::node_record::node_install_is_off(&install_error);
    let copied = source
        .ok_or_else(|| "its lockfile or manifests differ, or it is this checkout".to_owned())
        .and_then(|source| copy(root, source, temp, config, expected, before_remove));
    if let Err(reason) = copied {
        if !install_was_off {
            let reason: String = reason.chars().take(MAX_REASON_CHARS).collect();
            eprintln!(
                "[{PREFRONTAL_MODULE_ID}] node_modules hydration: {}: the install failed, and the main checkout's packages were not copied: {reason}",
                root.display()
            );
        }
        return Err(install_error);
    }
    if !install_was_off {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] node_modules hydration: {}: the install failed; copied the main checkout's packages without checking them",
            root.display()
        );
    }
    notes.push(super::super::node_record::copy_note(&install_error));
    Ok(())
}

fn copy(
    root: &Path,
    source: &Path,
    temp: &Path,
    config: &WorktreesConfig,
    expected: &TreeFingerprint,
    before_remove: Option<HydrationRemovalHook<'_>>,
) -> Result<(), String> {
    let _source_lease = tree_lease(source, false)?;
    if uses_plug_and_play(source, &expected.manager) {
        return Err("its packages aren't in node_modules".into());
    }
    // The main checkout can hold untracked packages that this checkout doesn't have.
    let packages = workspace_packages(root)?;
    let mut directories = module_directories(source)?;
    directories.retain(|path| {
        path.parent()
            .is_some_and(|package| packages.contains(package) && root.join(package).is_dir())
    });
    if !directories
        .iter()
        .any(|path| path == Path::new("node_modules"))
    {
        return Err("it has no node_modules folder of its own".into());
    }
    refuse_incomplete_store(root, source, expected)?;

    let links = Links::new(root, source)?;
    for path in &directories {
        super::super::refuse_tracked_hydration_directory(root, path)?;
        stage(root, source, path, temp, config.hydrate_strategy)?;
        inspect(&temp.join(path), path, &links)?;
    }
    // A package manager may have changed the main checkout during the copy.
    refuse_incomplete_store(root, temp, expected)?;

    // The mark comes first: a crash from here on must not leave an unmarked copy.
    let admin = admin(root)?;
    atomic_state(&admin.join(COPY_MARK), &true)?;
    remove_state(&admin.join(RECEIPT))?;
    super::tree_stamp::remove(&admin).map_err(|error| error.to_string())?;
    // When no install ran, save any task-declared artifacts under node_modules before removal.
    remove_module_directories(root, before_remove)?;
    let published = publish(root, temp, &directories);
    if published.is_err() {
        // Some folders may be in place already. No packages are better than half of them.
        remove_module_directories(root, None)?;
    }
    published
}

fn refuse_incomplete_store(
    root: &Path,
    store_root: &Path,
    expected: &TreeFingerprint,
) -> Result<(), String> {
    match store_check(root, store_root, expected) {
        check @ StoreCheck::Missing(_) => Err(check.to_string()),
        _ => Ok(()),
    }
}

fn publish(root: &Path, temp: &Path, directories: &[PathBuf]) -> Result<(), String> {
    for path in directories {
        super::super::refuse_tracked_hydration_directory(root, path)?;
        std::fs::rename(temp.join(path), root.join(path))
            .map_err(|error| format!("{}: {error}", path.display()))?;
    }
    Ok(())
}

/// Copy one node_modules folder below `temp`, without the caches and leftovers directly in it.
/// Nothing is hard-linked, so a change in the copy never reaches the main checkout.
fn stage(
    root: &Path,
    source: &Path,
    path: &Path,
    temp: &Path,
    strategy: HydrationStrategy,
) -> Result<(), String> {
    let from = source.join(path);
    let staged = temp.join(path);
    let parent = staged.parent().ok_or("the copy has no parent folder")?;
    std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    if strategy == HydrationStrategy::CopyOnWrite && clone_tree(&from, &staged)? {
        for name in entry_names(&staged)? {
            if unwanted_name(Path::new(&name)) {
                remove_entry(&staged.join(name)).map_err(|error| error.to_string())?;
            }
        }
        crate::tracked_io::credit(
            prefrontal_core::write_ledger::Domain::NodeModulesClone,
            "",
            crate::tracked_io::tree_payload(&staged),
            0,
        );
        return Ok(());
    }
    let open = |path: &Path| {
        hydration_fs::Root::open(path)
            .map(|root| root.with_pinned_parents(true))
            .map_err(|error| error.to_string())
    };
    let (source_root, destination_root) = (open(source)?, open(root)?);
    std::fs::create_dir(&staged).map_err(|error| error.to_string())?;
    let mut omissions = Vec::new();
    for name in entry_names(&from)? {
        if unwanted_name(Path::new(&name)) {
            continue;
        }
        hydration_fs::copy_whole(
            &source_root,
            &from.join(&name),
            &destination_root,
            &staged.join(&name),
            strategy,
            &mut omissions,
        )
        .map_err(|error| error.to_string())?;
        if let Some(omission) = omissions.first() {
            return Err(format!("{}: {}", omission.path, omission.reason));
        }
    }
    Ok(())
}

fn entry_names(directory: &Path) -> Result<Vec<OsString>, String> {
    std::fs::read_dir(directory)
        .and_then(|entries| {
            entries
                .map(|entry| entry.map(|entry| entry.file_name()))
                .collect()
        })
        .map_err(|error| format!("{}: {error}", directory.display()))
}

fn remove_entry(path: &Path) -> io::Result<()> {
    if std::fs::symlink_metadata(path)?.is_dir() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    }
}

/// Refuse a staged tree that would lead back into the main checkout: through a link, or
/// through a nested Git checkout, whose `.git` can name a folder in the main repository.
/// `place` is the folder's path in the checkout once the copy is published.
fn inspect(staged: &Path, place: &Path, links: &Links) -> Result<(), String> {
    let failed = |error: io::Error| format!("{}: {error}", staged.display());
    for entry in std::fs::read_dir(staged).map_err(failed)? {
        let entry = entry.map_err(failed)?;
        if entry.file_name() == ".git" {
            return Err(format!("{} is a Git checkout", place.display()));
        }
        let kind = entry.file_type().map_err(failed)?;
        if kind.is_symlink() {
            let target = std::fs::read_link(entry.path()).map_err(failed)?;
            links.check(place, &target).map_err(|reason| {
                format!(
                    "the link {} to {} {reason}",
                    place.join(entry.file_name()).display(),
                    target.display()
                )
            })?;
        } else if kind.is_dir() {
            inspect(&entry.path(), &place.join(entry.file_name()), links)?;
        }
    }
    Ok(())
}

struct Links {
    /// The worker's checkout, resolved.
    root: PathBuf,
    /// The main checkout, as recorded and resolved.
    main: [PathBuf; 2],
}

impl Links {
    fn new(root: &Path, main: &Path) -> Result<Self, String> {
        Ok(Self {
            root: resolved(root).map_err(|error| error.to_string())?,
            main: [
                plain(main),
                resolved(main).map_err(|error| error.to_string())?,
            ],
        })
    }

    /// Whether a link in the checkout's folder `place` may stay as it is. A relative link
    /// that stays inside the checkout may, and so may one to a shared folder elsewhere, such
    /// as a package store. One into the main checkout may not.
    fn check(&self, place: &Path, target: &Path) -> Result<(), String> {
        const UNCLEAR: &str = "can't be followed safely";
        let mut path = self.root.join(place);
        let mut outside = target.is_absolute() || target.has_root();
        if outside {
            path = target.to_path_buf();
        } else {
            let mut depth = place.components().count();
            let mut descended = false;
            for component in target.components() {
                match component {
                    Component::CurDir => {}
                    Component::Normal(name) => {
                        descended = true;
                        path.push(name);
                    }
                    // After a name, `..` can leave through another link.
                    Component::ParentDir if !descended => {
                        path.pop();
                        outside |= depth == 0;
                        depth = depth.saturating_sub(1);
                    }
                    _ => return Err(UNCLEAR.into()),
                }
            }
        }
        if !outside {
            return Ok(());
        }
        let into_main = |path: &Path| {
            !path.starts_with(&self.root) && self.main.iter().any(|main| path.starts_with(main))
        };
        if into_main(&plain(&path)) {
            return Err("leads into the main checkout".into());
        }
        match resolved(&path) {
            Ok(path) if into_main(&path) => Err("leads into the main checkout".into()),
            Ok(_) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(format!("{UNCLEAR}: {error}")),
        }
    }
}

/// Windows spells a resolved path with a prefix that a link's own text usually lacks.
fn plain(path: &Path) -> PathBuf {
    prefrontal_process::strip_windows_verbatim_prefix(path).into_owned()
}

fn resolved(path: &Path) -> io::Result<PathBuf> {
    path.canonicalize().map(|path| plain(&path))
}
