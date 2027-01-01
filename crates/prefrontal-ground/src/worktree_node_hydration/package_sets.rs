//! Move complete, disposable package trees between sibling checkouts.
use super::{
    admin, atomic_state, bun_store_snapshots, clean_tree, clone_tree, holds_root_modules,
    inputs_with_paths, installed_directory_identity, installed_receipt_with_manifests,
    module_directories, read_state, record_with_directories, remove_module_directories,
    store_check, tree_stamp, uses_plug_and_play, verify_bun_clone, HydrationRemovalHook, InputRoot,
    InstallReceipt, RemovalLease, StoreCheck, TreeFacts, TreeFingerprint,
};
use crate::clock::now_ms;
use crate::private_state::{create_private_dir, open_private_file};
use crate::worktree::{
    next_hydrate_nonce, refuse_tracked_hydration_directory, rust_seed::checkout_container,
    HydrationStrategy, WorktreesConfig, PREFRONTAL_MODULE_ID,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io;
use std::path::{Component, Path, PathBuf};

#[path = "package_links.rs"]
mod links;
use links::LinkRewrite;

const SHELF: &str = ".package-sets";
const RECEIPT: &str = "receipt.json";
const SET_LIMIT: usize = 2;
const IDLE_MS: i64 = 3 * 24 * 60 * 60 * 1000;
const MIN_FREE_BYTES: u64 = 60_000_000_000;
const SWEEP_BUDGET: usize = 4;

pub(in crate::worktree) fn enabled(repo: &str, config: &WorktreesConfig) -> bool {
    config.hydrate_enabled_for(repo) && config.hydrate_strategy != HydrationStrategy::None
}

fn log(path: &Path, event: &str) {
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] node_modules hydration: package shelf {event}: {}",
        path.display()
    );
}

fn free_space(path: &Path) -> Option<u64> {
    #[cfg(test)]
    if let Some(bytes) = tests::free_space_override() {
        return Some(bytes);
    }
    #[cfg(unix)]
    return crate::worktree::filesystem_free_bytes(path);
    #[cfg(windows)]
    {
        use std::os::windows::ffi::OsStrExt;
        let wide = path
            .as_os_str()
            .encode_wide()
            .chain([0])
            .collect::<Vec<_>>();
        let mut available = 0;
        // SAFETY: wide is NUL-terminated and available is a valid output pointer.
        let ok = unsafe {
            windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW(
                wide.as_ptr(),
                &mut available,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
            )
        };
        (ok != 0).then_some(available)
    }
}

struct Shelf {
    path: PathBuf,
    _lock: File,
}

fn real_directory(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|metadata| {
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
            if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                return false;
            }
        }
        metadata.is_dir() && !metadata.file_type().is_symlink()
    })
}

fn shelf_path(primary: &Path, checkout: &Path) -> Result<PathBuf, String> {
    let container = checkout_container(checkout)?
        .canonicalize()
        .map_err(|e| e.to_string())?;
    let primary = primary.canonicalize().map_err(|e| e.to_string())?;
    Ok(container
        .join(SHELF)
        .join(crate::worktree::sha256_hex16(&primary.to_string_lossy())))
}

impl Shelf {
    fn lock(path: PathBuf, wait: bool) -> Result<Self, String> {
        if !real_directory(&path) || !path.parent().is_some_and(real_directory) {
            return Err("not a real shelf directory".into());
        }
        let lock = open_private_file(&path.join(".lock")).map_err(|e| e.to_string())?;
        if wait {
            lock.lock().map_err(|e| e.to_string())?;
        } else {
            lock.try_lock().map_err(|e| e.to_string())?;
        }
        Ok(Self { path, _lock: lock })
    }

    fn entries(&self) -> impl Iterator<Item = PathBuf> {
        fs::read_dir(&self.path)
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|entry| {
                let path = entry.path();
                real_directory(&path).then_some(path)
            })
    }

    fn sets(&self) -> Vec<Set> {
        let mut sets = self.entries().filter_map(Set::read).collect::<Vec<_>>();
        sets.sort_unstable_by(|a, b| {
            (&a.receipt.used_at, &a.path).cmp(&(&b.receipt.used_at, &b.path))
        });
        sets
    }

    fn retire(&self, path: &Path) -> io::Result<PathBuf> {
        let retired = self.path.join(unique_name("retired"));
        fs::rename(path, &retired)?;
        Ok(retired)
    }
}

fn unique_name(prefix: &str) -> String {
    format!(
        "{prefix}-{}-{}-{}",
        now_ms(),
        std::process::id(),
        next_hydrate_nonce()
    )
}

#[derive(Serialize, Deserialize)]
struct SetReceipt {
    used_at: i64,
    installed_at: PathBuf,
    #[serde(flatten)]
    install: InstallReceipt,
}

struct Set {
    path: PathBuf,
    receipt: SetReceipt,
}

impl Set {
    fn read(path: PathBuf) -> Option<Self> {
        if !path.file_name()?.to_str()?.starts_with("set-") {
            return None;
        }
        let receipt_path = path.join(RECEIPT);
        let kind = fs::symlink_metadata(&receipt_path).ok()?.file_type();
        if !kind.is_file() || kind.is_symlink() {
            return None;
        }
        let receipt: SetReceipt = read_state(&receipt_path)?;
        (receipt.installed_at.is_absolute() && holds_root_modules(&receipt.install.directories))
            .then_some(Self { path, receipt })
    }
}

/// Stage by rename under both the checkout's removal lease and the shelf lock.
/// A failed or interrupted put has no published name; its residue is swept later.
pub(in crate::worktree) fn park(
    root: &Path,
    primary: &Path,
    lease: &RemovalLease,
    admit: impl FnOnce(&[PathBuf]) -> Result<(), String>,
) -> Vec<PathBuf> {
    let Some(offer) = Offer::inspect(root, primary, lease) else {
        return Vec::new();
    };
    let result = admit(&offer.paths).and_then(|()| lease.invalidate_receipt());
    if let Err(reason) = result {
        log(root, &format!("put refused ({reason})"));
        return Vec::new();
    }
    offer.park(root)
}

pub(in crate::worktree) struct Offer {
    shelf_path: PathBuf,
    installed_at: PathBuf,
    install: InstallReceipt,
    sidecar: Option<File>,
    pub paths: Vec<PathBuf>,
}

impl Offer {
    pub(in crate::worktree) fn inspect(
        root: &Path,
        primary: &Path,
        lease: &RemovalLease,
    ) -> Option<Self> {
        if !lease.receipt.is_file() {
            return None;
        }
        match Self::inspect_inner(root, primary) {
            Ok(offer) => Some(offer),
            Err(reason) => {
                log(root, &format!("put refused ({reason})"));
                None
            }
        }
    }

    fn inspect_inner(root: &Path, primary: &Path) -> Result<Self, String> {
        let path = shelf_path(primary, root)?;
        let directory = path.parent().unwrap();
        if !free_space(directory.parent().unwrap()).is_some_and(|bytes| bytes >= MIN_FREE_BYTES) {
            return Err("less than 60 GB free or free space unavailable".into());
        }
        let (expected, _, inputs) = inputs_with_paths(root, None, InputRoot::Task)?;
        let install = installed_receipt_with_manifests(root, &expected, Some(&inputs.manifests))
            .ok_or("install receipt no longer describes the checkout")?;
        if !holds_root_modules(&install.directories)
            || uses_plug_and_play(root, &install.fingerprint.manager)
        {
            return Err("not a node_modules install".into());
        }
        let mut paths = install
            .directories
            .iter()
            .map(|directory| directory.path.clone())
            .collect::<Vec<_>>();
        paths.sort_unstable();
        if paths != module_directories(root)? {
            return Err("the checkout's package roots changed".into());
        }
        let expected = required_stamp(&install)?;
        let admin = admin(root)?;
        let mut stamp = tree_stamp::Stamp::default();
        clean_tree::stamp_tree(root, &paths, &mut stamp)?;
        clean_tree::check_stamp(expected, stamp.digest(), root, &admin, &paths)?;
        Ok(Self {
            shelf_path: path,
            installed_at: root.canonicalize().map_err(|e| e.to_string())?,
            install,
            // The removal lease invalidates the checkout receipt before moving the roots.
            sidecar: tree_stamp::open(&admin),
            paths,
        })
    }

    pub(in crate::worktree) fn park(self, root: &Path) -> Vec<PathBuf> {
        match self.park_inner(root) {
            Ok(paths) => paths,
            Err(reason) => {
                log(root, &format!("put refused ({reason})"));
                Vec::new()
            }
        }
    }

    fn park_inner(self, root: &Path) -> Result<Vec<PathBuf>, String> {
        let Self {
            shelf_path,
            installed_at,
            mut install,
            sidecar,
            paths,
        } = self;
        let directory = shelf_path.parent().unwrap();
        if !free_space(directory.parent().unwrap()).is_some_and(|bytes| bytes >= MIN_FREE_BYTES) {
            return Err("less than 60 GB free or free space unavailable".into());
        }
        create_private_dir(directory)
            .and_then(|()| create_private_dir(&shelf_path))
            .map_err(|e| e.to_string())?;
        let shelf = Shelf::lock(shelf_path, false)?;
        let incoming = shelf.path.join(unique_name("incoming"));
        fs::create_dir(&incoming).map_err(|error| error.to_string())?;
        for directory in &install.directories {
            let source = root.join(&directory.path);
            if !directory
                .path
                .ancestors()
                .all(|relative| real_directory(&root.join(relative)))
                || installed_directory_identity(&source).as_ref()
                    != Some(&directory.directory_identity)
            {
                return Err("recorded package directory changed before move".into());
            }
            let staged = incoming.join(&directory.path);
            fs::create_dir_all(staged.parent().unwrap()).map_err(|error| error.to_string())?;
        }
        let mut moved = Vec::new();
        for directory in &mut install.directories {
            let staged = incoming.join(&directory.path);
            if let Err(error) = fs::rename(root.join(&directory.path), &staged) {
                for path in moved.into_iter().rev() {
                    if let Err(error) = fs::rename(incoming.join(path), root.join(path)) {
                        log(root, &format!("could not undo partial put ({error})"));
                    }
                }
                return Err(format!("rename: {error}"));
            }
            moved.push(&directory.path);
            // Rename changes ctime on Unix. Attest the shelf's own tree identity.
            directory.directory_identity =
                installed_directory_identity(&staged).ok_or("moved tree is unreadable")?;
        }
        if let Some(sidecar) = sidecar {
            tree_stamp::copy(sidecar, &incoming).map_err(|e| e.to_string())?;
        }
        atomic_state(
            &incoming.join(RECEIPT),
            &SetReceipt {
                used_at: now_ms(),
                installed_at,
                install,
            },
        )?;
        let sets = shelf.sets();
        let overflow = (sets.len() + 1).saturating_sub(SET_LIMIT);
        for oldest in sets.into_iter().take(overflow) {
            shelf
                .retire(&oldest.path)
                .map_err(|e| format!("retire oldest set: {e}"))?;
        }
        let published = shelf.path.join(unique_name("set"));
        fs::rename(incoming, &published).map_err(|e| format!("publish: {e}"))?;
        log(&published, &format!("put from {}", root.display()));
        Ok(paths)
    }
}

/// Count active preparations, not shelf users: a second worker might still be reading inputs
/// while the first is choosing whether to take the last matching set.
pub(super) struct Preparation(Option<PathBuf>);

#[cfg(target_os = "macos")]
static PREPARING: std::sync::Mutex<BTreeMap<PathBuf, usize>> =
    std::sync::Mutex::new(BTreeMap::new());

impl Preparation {
    pub(super) fn begin(primary: &Path, root: &Path, config: &WorktreesConfig) -> Self {
        let path = (root != primary
            && enabled(&primary.to_string_lossy(), config)
            && checkout_container(root)
                .is_ok_and(|container| real_directory(&container.join(SHELF))))
        .then(|| shelf_path(primary, root).ok())
        .flatten()
        .filter(|path| real_directory(path));
        #[cfg(target_os = "macos")]
        if let Some(path) = &path {
            *PREPARING
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entry(path.clone())
                .or_default() += 1;
        }
        Self(path)
    }

    fn another_worker(&self) -> bool {
        #[cfg(target_os = "macos")]
        if let Some(path) = &self.0 {
            return PREPARING
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(path)
                .copied()
                .unwrap_or(0)
                > 1;
        }
        false
    }
    fn finish(&mut self) {
        let path = self.0.take();
        #[cfg(not(target_os = "macos"))]
        let _ = path;
        #[cfg(target_os = "macos")]
        if let Some(path) = path {
            let mut active = PREPARING.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(count) = active.get_mut(&path) {
                *count -= 1;
                if *count == 0 {
                    active.remove(&path);
                }
            }
        }
    }
}

impl Drop for Preparation {
    fn drop(&mut self) {
        self.finish();
    }
}

struct Validated {
    facts: BTreeMap<PathBuf, TreeFacts>,
    rewrites: Vec<LinkRewrite>,
}

pub(super) fn required_stamp(install: &InstallReceipt) -> Result<tree_stamp::Digest, String> {
    install
        .tree_stamp
        .ok_or_else(|| "its install left no record of the package files, so a later change to them would go unnoticed".into())
}

fn validate(
    set: &Set,
    root: &Path,
    expected: &TreeFingerprint,
    stamp: &mut tree_stamp::Stamp,
) -> Result<Validated, String> {
    let expected_stamp = required_stamp(&set.receipt.install)?;
    let directories = &set.receipt.install.directories;
    let packages = super::workspace_packages(root)?;
    let mut allowed = BTreeMap::<PathBuf, BTreeSet<_>>::new();
    allowed
        .entry(PathBuf::new())
        .or_default()
        .extend([RECEIPT.into(), tree_stamp::SIDECAR.into()]);
    let mut seen = BTreeSet::new();
    for directory in directories {
        let path = &directory.path;
        if path.file_name().is_none_or(|name| name != "node_modules")
            || !seen.insert(path)
            || !path
                .parent()
                .is_some_and(|parent| packages.contains(parent))
        {
            return Err("receipt names a foreign package directory".into());
        }
        refuse_tracked_hydration_directory(root, path)?;
        let mut relative = PathBuf::new();
        for component in path.components() {
            let Component::Normal(name) = component else {
                return Err("receipt names a path outside the shelf".into());
            };
            if (name == "node_modules" && relative.join(name) != *path)
                || super::unwanted_name(Path::new(name))
            {
                return Err("receipt names an excluded package directory".into());
            }
            allowed
                .entry(relative.clone())
                .or_default()
                .insert(name.to_owned());
            relative.push(name);
            if !real_directory(&set.path.join(&relative)) {
                return Err("receipt names a missing or linked package directory".into());
            }
        }
        if installed_directory_identity(&set.path.join(path)).as_ref()
            != Some(&directory.directory_identity)
        {
            return Err("recorded package directory changed".into());
        }
    }
    for (parent, children) in allowed {
        for entry in fs::read_dir(set.path.join(parent)).map_err(|e| e.to_string())? {
            if !children.contains(&entry.map_err(|e| e.to_string())?.file_name()) {
                return Err("set contains a foreign directory or file".into());
            }
        }
    }
    match store_check(root, &set.path, expected) {
        StoreCheck::Complete { .. } | StoreCheck::NotApplicable => {}
        check => return Err(check.to_string()),
    }
    bun_store_snapshots(&set.path, directories)?;
    let destination = root.canonicalize().map_err(|e| e.to_string())?;
    let mut rewrites = Vec::new();
    let mut facts = BTreeMap::new();
    let paths = seen.into_iter().cloned().collect::<Vec<_>>();
    for path in &paths {
        let bytes = clean_tree::tree_payload(
            &set.path,
            path,
            Some(&mut |link, target, is_dir| {
                rewrites.push(LinkRewrite::plan(set, &destination, link, target, is_dir)?);
                Ok(())
            }),
            Some(&mut |path, digest| stamp.entry(path, digest)),
        )?
        .ok_or("set contains excluded caches, leftovers or embedded checkouts")?;
        facts.insert(
            path.clone(),
            TreeFacts {
                payload_bytes: Some(bytes),
                clean_tree: true,
            },
        );
    }
    clean_tree::check_stamp(expected_stamp, stamp.digest(), &set.path, &set.path, &paths)?;
    Ok(Validated { facts, rewrites })
}

fn validate_or_retire(
    shelf: &Shelf,
    set: &Set,
    root: &Path,
    expected: &TreeFingerprint,
    stamp: &mut tree_stamp::Stamp,
) -> Option<Validated> {
    match validate(set, root, expected, stamp) {
        Ok(validated) => Some(validated),
        Err(reason) => {
            log(&set.path, &format!("take refused ({reason})"));
            if let Err(error) = shelf.retire(&set.path) {
                log(&set.path, &format!("retirement refused ({error})"));
            }
            None
        }
    }
}

/// Publish only after staging a complete set. If a rename is refused, undo any prior renames
/// before falling back; the old receipt must not certify a partially published directory tree.
fn publish(
    root: &Path,
    temp: &Path,
    paths: &[PathBuf],
    before_remove: Option<HydrationRemovalHook<'_>>,
) -> Result<bool, String> {
    remove_module_directories(root, before_remove)?;
    super::check_workspace_destinations(root)?;
    let mut moved = Vec::new();
    for path in paths {
        if let Err(error) = fs::rename(temp.join(path), root.join(path)) {
            for path in moved.into_iter().rev() {
                if let Err(error) = fs::rename(root.join(path), temp.join(path)) {
                    log(
                        root,
                        &format!("could not undo partial package publication ({error})"),
                    );
                }
            }
            log(root, &format!("take refused (publish rename: {error})"));
            return Ok(false);
        }
        moved.push(path);
    }
    Ok(true)
}

fn discard_stage(shelf: &Shelf, root: &Path, temp: &Path) -> Result<(), String> {
    if shelf.retire(temp).is_err() && temp.exists() {
        // A refused rename must not leave the private workspace in the path used by
        // the subsequent clone/install fallback.
        refuse_tracked_hydration_directory(root, temp.strip_prefix(root).unwrap())?;
        crate::worktree::clear_partial_hydration_temp(temp)?;
    }
    Ok(())
}

pub(super) fn take(
    preparation: &mut Preparation,
    root: &Path,
    temp: &Path,
    expected: &TreeFingerprint,
    before_remove: Option<HydrationRemovalHook<'_>>,
) -> Result<bool, String> {
    let Some(path) = &preparation.0 else {
        return Ok(false);
    };
    let shelf = match Shelf::lock(path.clone(), true) {
        Ok(shelf) => shelf,
        Err(reason) => {
            log(path, &format!("take refused ({reason})"));
            return Ok(false);
        }
    };
    let mut sets = shelf
        .sets()
        .into_iter()
        .filter(|set| {
            if set.receipt.install.fingerprint != *expected {
                log(&set.path, "take refused (fingerprint mismatch)");
                return false;
            }
            now_ms().saturating_sub(set.receipt.used_at) < IDLE_MS
        })
        .peekable();
    while let Some(mut set) = sets.next() {
        let admin = admin(root)?;
        let mut stamp = tree_stamp::Stamp::writing(&admin).map_err(|e| e.to_string())?;
        let Some(Validated { facts, rewrites }) =
            validate_or_retire(&shelf, &set, root, expected, &mut stamp)
        else {
            continue;
        };
        let paths = facts.keys().cloned().collect::<Vec<_>>();
        // Check the destinations again before publishing into them.
        super::check_workspace_destinations(root)?;
        for path in &paths {
            fs::create_dir_all(root.join(path).parent().unwrap()).map_err(|e| e.to_string())?;
        }
        let cloned = if preparation.another_worker() {
            // A damaged set with a matching receipt is not a second source for the other worker.
            while let Some(other) = sets.peek() {
                if validate_or_retire(
                    &shelf,
                    other,
                    root,
                    expected,
                    &mut tree_stamp::Stamp::default(),
                )
                .is_some()
                {
                    break;
                }
                sets.next();
            }
            sets.peek().is_none()
        } else {
            false
        };
        if cloned {
            let clone = || -> Result<(), String> {
                let directories = &set.receipt.install.directories;
                let stores = bun_store_snapshots(&set.path, directories)?;
                for path in &paths {
                    let destination = temp.join(path);
                    fs::create_dir_all(destination.parent().unwrap()).map_err(|e| e.to_string())?;
                    if !clone_tree(&set.path.join(path), &destination)? {
                        return Err("directory CoW clone unavailable".into());
                    }
                }
                verify_bun_clone(&stores, temp, directories)
            };
            if let Err(reason) = clone() {
                log(&set.path, &format!("clone refused ({reason})"));
                discard_stage(&shelf, root, temp)?;
                return Ok(false);
            }
        } else if let Err(error) = move_to_temp(&set.path, temp) {
            log(&set.path, &format!("take refused (rename: {error})"));
            continue;
        }
        let relocated = !rewrites.is_empty();
        for rewrite in rewrites {
            if let Err(error) = rewrite.apply(temp) {
                log(
                    &set.path,
                    &format!("take refused (relocating absolute link: {error})"),
                );
                discard_stage(&shelf, root, temp)?;
                return Ok(false);
            }
        }
        // APFS clonefile resets directory mtimes; recreating absolute links also
        // changes their metadata and the metadata of their parent directories.
        if cloned || relocated {
            stamp = tree_stamp::Stamp::writing(&admin).map_err(|e| e.to_string())?;
            if let Err(reason) = clean_tree::stamp_tree(temp, &paths, &mut stamp) {
                log(&set.path, &format!("take refused ({reason})"));
                discard_stage(&shelf, root, temp)?;
                return Ok(false);
            }
        }
        if !publish(root, temp, &paths, before_remove)? {
            discard_stage(&shelf, root, temp)?;
            return Ok(false);
        }
        if cloned {
            set.receipt.used_at = now_ms();
            if let Err(error) = atomic_state(&set.path.join(RECEIPT), &set.receipt) {
                log(&set.path, &format!("could not record access ({error})"));
            }
            crate::tracked_io::credit(
                prefrontal_core::write_ledger::Domain::NodeModulesClone,
                "",
                facts.values().filter_map(|facts| facts.payload_bytes).sum(),
                0,
            );
        }
        record_with_directories(root, expected.clone(), None, &facts, Some(stamp))?;
        preparation.finish();
        let method = if cloned { "cloned" } else { "moved" };
        log(
            &set.path,
            &format!("taken ({method}) into {}", root.display()),
        );
        return Ok(true);
    }
    Ok(false)
}

fn move_to_temp(source: &Path, temp: &Path) -> io::Result<()> {
    #[cfg(test)]
    tests::before_take_rename()?;
    fs::rename(source, temp)
}

pub(super) struct HydrationTemp<'a> {
    root: &'a Path,
    path: PathBuf,
}

impl<'a> HydrationTemp<'a> {
    pub(super) fn new(root: &'a Path) -> Result<Self, String> {
        let name = format!(
            ".node_modules.hydrating-{}-{}",
            std::process::id(),
            next_hydrate_nonce()
        );
        refuse_tracked_hydration_directory(root, Path::new(&name))?;
        Ok(Self {
            root,
            path: root.join(name),
        })
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for HydrationTemp<'_> {
    fn drop(&mut self) {
        if refuse_tracked_hydration_directory(self.root, self.path.strip_prefix(self.root).unwrap())
            .is_ok()
        {
            let _ = fs::remove_dir_all(&self.path);
        }
    }
}

/// Sweep names that can no longer be taken. Release the package lock before recursive deletion
/// so new workers never wait for the filesystem to unlink a retired tree.
pub fn sweep(containers: &[(PathBuf, PathBuf)], now: i64) {
    let mut budget = SWEEP_BUDGET;
    let directories = containers
        .iter()
        .map(|(_, physical)| physical.join(SHELF))
        .collect::<BTreeSet<_>>();
    for directory in directories
        .into_iter()
        .filter(|directory| real_directory(directory))
    {
        let low_space = free_space(&directory).is_some_and(|bytes| bytes < MIN_FREE_BYTES);
        for path in fs::read_dir(&directory)
            .into_iter()
            .flatten()
            .flatten()
            .map(|entry| entry.path())
        {
            if budget == 0 {
                return;
            }
            let exists = path
                .file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| {
                    name.len() == 16 && name.bytes().all(|byte| byte.is_ascii_hexdigit())
                });
            if !exists || !real_directory(&path) {
                continue;
            }
            // Separate sweep lock: a second janitor can neither delete the same path nor
            // block hydration on the time it takes to delete one.
            let Ok(sweep_lock) = open_private_file(&path.join(".sweep.lock")) else {
                continue;
            };
            if sweep_lock.try_lock().is_err() {
                continue;
            }
            let Ok(shelf) = Shelf::lock(path, false) else {
                continue;
            };
            let mut doomed = Vec::new();
            for entry in shelf.entries().collect::<Vec<_>>() {
                if doomed.len() == budget {
                    break;
                }
                let reason = match Set::read(entry.clone()) {
                    None => "unpublished, invalid receipt or retired",
                    Some(_) if low_space => "less than 60 GB free",
                    Some(set) if now.saturating_sub(set.receipt.used_at) >= IDLE_MS => {
                        "unused for three days"
                    }
                    Some(_) => continue,
                };
                // Anything non-published is already ineligible, even after a crash.
                if entry
                    .file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with("set-")
                {
                    match shelf.retire(&entry) {
                        Ok(retired) => doomed.push((retired, reason)),
                        Err(error) => log(&entry, &format!("sweep refused (rename: {error})")),
                    }
                } else {
                    doomed.push((entry, reason));
                }
            }
            drop(shelf);
            budget -= doomed.len();
            for (entry, reason) in doomed {
                // Use the same permission repair and mount-boundary checks as checkout removal.
                let removed = crate::worktree::removal::prepare_checkout_removal(&entry)
                    .and_then(|()| fs::remove_dir_all(&entry).map_err(|error| error.to_string()));
                match removed {
                    Ok(()) => log(&entry, &format!("removed by sweep ({reason})")),
                    Err(error) => log(&entry, &format!("sweep refused ({error})")),
                }
            }
            drop(sweep_lock);
        }
    }
}

#[cfg(test)]
#[path = "package_sets_tests.rs"]
mod tests;
