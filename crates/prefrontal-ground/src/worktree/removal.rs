//! Git removal and filesystem preparation for a checkout whose removal has already been admitted.

use super::{
    checkout_lock::CheckoutOperation, git, local_branch_ref_exists, local_branch_ref_is_missing,
    node_hydration, package_sets, pool_cleanup_git, registered_worktree_for_path, KeptCheckout,
    WorktreeError, WorktreesConfig,
};
use crate::git_policy::worker::CheckoutSealCleanup;
use prefrontal_core_store::AlfonsoCoreStore;
use std::path::{Path, PathBuf};

pub(super) fn lease_for_checkout(
    path: &Path,
    kept: bool,
) -> Result<Option<node_hydration::RemovalLease>, String> {
    if kept {
        node_hydration::lock_for_removal(path)
    } else {
        node_hydration::invalidate_for_removal(path)
    }
}

pub(super) fn park_before_git_removal(
    root: &Path,
    repo: &str,
    config: &WorktreesConfig,
    lease: Option<&node_hydration::RemovalLease>,
) -> Result<(), String> {
    if let Some(lease) = lease {
        if package_sets::enabled(repo, config) {
            package_sets::park(root, Path::new(repo), lease, |_| Ok(()));
        }
        lease.invalidate_receipt()?;
    }
    Ok(())
}

/// Remove the checkout of a pool slot whose row is about to go. After a backup is put back, the
/// slot's row can name a folder that a worker has taken over since. So a folder that isn't
/// provably the slot's own and unused stays, and the caller drops the row alone.
pub fn remove_pool_worktree(
    store: &AlfonsoCoreStore,
    config: &WorktreesConfig,
    repo_root: &str,
    path: &str,
    branch: &str,
    now: i64,
) -> Result<(), WorktreeError> {
    #[cfg(any(test, feature = "test-support"))]
    super::increment_pool_counter(&super::REMOVE_POOL_WORKTREE_CALLS, repo_root);
    #[cfg(any(test, feature = "test-support"))]
    if super::REMOVE_POOL_WORKTREE_FORCE_ERR_ROOTS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .contains(repo_root)
    {
        return Err(WorktreeError::Io(
            "injected pool worktree removal failure".to_string(),
        ));
    }
    // Skip Git and the branch probe when the directory and the local ref are already
    // gone so a clean slot does not launch git.
    let _unused = if Path::new(path).exists() {
        match super::orphan_pool::claim_unused(store, repo_root, path, branch, 1, now) {
            Ok((unused, lease)) => {
                park_before_git_removal(Path::new(path), repo_root, config, lease.as_ref())
                    .map_err(WorktreeError::Io)?;
                Some((unused, lease))
            }
            Err(reason) => {
                eprintln!(
                    "[{}] the pool gives up its slot at {path} and leaves the folder in place: {reason}",
                    prefrontal_core::MODULE_ID
                );
                return Ok(());
            }
        }
    } else {
        None
    };
    remove_slot(repo_root, path, branch)
}

/// Remove a pool checkout that this process has just made or switched to `branch` itself, together
/// with the changes that its unfinished preparation left there.
pub fn discard_pool_worktree(
    repo_root: &str,
    path: &str,
    branch: &str,
) -> Result<(), WorktreeError> {
    let _node_lease = if Path::new(path).exists() {
        let registered =
            registered_worktree_for_path(repo_root, path).map_err(WorktreeError::Git)?;
        if registered.and_then(|checkout| checkout.branch).as_deref() != Some(branch) {
            return Err(WorktreeError::InvalidExistingPath(format!(
                "pool path {path} is not registered on {branch}"
            )));
        }
        node_hydration::invalidate_for_removal(Path::new(path)).map_err(WorktreeError::Io)?
    } else {
        None
    };
    remove_slot(repo_root, path, branch)
}

fn remove_slot(repo_root: &str, path: &str, branch: &str) -> Result<(), WorktreeError> {
    if Path::new(path).exists() {
        let seal = CheckoutSealCleanup::capture(Path::new(path));
        pool_cleanup_git(
            repo_root,
            &[
                "worktree",
                "remove",
                "--force",
                &prefrontal_process::git_path_str(path),
            ],
        )
        .map_err(WorktreeError::Git)?;
        seal.forget();
    }
    if crate::worktree_reclaim::path_entry_is_absent(Path::new(path)) {
        super::remove_hydration_manifest(path);
    }
    if local_branch_ref_exists(repo_root, branch) {
        // Git refuses to delete a branch while a checkout of it is registered, even if somebody
        // deleted the checkout's folder.
        forget_missing_checkout(repo_root, path).map_err(WorktreeError::Git)?;
        pool_cleanup_git(repo_root, &["branch", "-D", branch]).map_err(WorktreeError::Git)?;
        super::prepare::forget_kept_changes(repo_root, branch);
    }
    Ok(())
}

/// Delete the branch of a checkout of ours, and with it the file versions that preparation kept
/// for that checkout.
pub(super) fn delete_branch(repo: &str, branch: &str) -> Result<String, String> {
    let deleted = git(repo, &["branch", "-D", branch]);
    if deleted.is_ok() || local_branch_ref_is_missing(repo, branch) {
        super::prepare::forget_kept_changes(repo, branch);
    }
    deleted
}

/// Drop Git's registration of one checkout of ours whose folder is gone. Never use
/// `git worktree prune` for that: it drops the registration of every missing checkout of the
/// repository. The person's own one, on a disk that isn't connected right now, would lose what is
/// staged there and stop being a checkout.
pub(super) fn forget_missing_checkout(repo: &str, path: &str) -> Result<(), String> {
    if !super::task_checkout_is_missing(path) || registered_worktree_for_path(repo, path)?.is_none()
    {
        return Ok(());
    }
    git(
        repo,
        &[
            "worktree",
            "remove",
            "--force",
            "--",
            &prefrontal_process::git_path_str(path),
        ],
    )
    .map(|_| ())
    .map_err(|error| format!("drop the registration of the missing checkout {path}: {error}"))
}

pub(super) fn remove_registered_checkout(
    operation: &CheckoutOperation,
    repo: &str,
    path: &str,
    branch: Option<&str>,
    kept: Option<&KeptCheckout<'_>>,
    lease: Option<&node_hydration::RemovalLease>,
) -> Result<(bool, Vec<String>), String> {
    if operation.is_initializing(repo)? {
        // An absent task checkout did not pass the on-disk ownership checks. Verify that its
        // registration still belongs to this task before changing Git's lock.
        if !Path::new(path)
            .try_exists()
            .map_err(|error| format!("inspect worktree path {path}: {error}"))?
            && registered_worktree_for_path(repo, path)?
                .and_then(|registration| registration.branch)
                .as_deref()
                != branch
        {
            return Err(format!(
                "initializing registration at {path} does not match the recorded branch"
            ));
        }
        operation.unlock_initializing(repo, path)?;
    }
    // A worker's checkout can gain a file until the last moment, so it is never deleted unseen.
    // The force below is for the registration of a missing one, and for core's own copies.
    if let Some(kept) = kept.filter(|_| !super::task_checkout_is_missing(path)) {
        return Ok(match kept.remove(repo, lease) {
            Ok(()) => (true, Vec::new()),
            Err(error) => (false, vec![error]),
        });
    }
    let mut errors = match git(
        repo,
        &[
            "worktree",
            "remove",
            "--force",
            &prefrontal_process::git_path_str(path),
        ],
    ) {
        Ok(_) => return Ok((true, Vec::new())),
        Err(error) => vec![error],
    };
    operation.is_initializing(repo)?;
    if kept.is_some() {
        // Only an already absent task directory admits dropping a stale registration.
        match Path::new(path).try_exists() {
            Ok(false) => match forget_missing_checkout(repo, path)
                .and_then(|()| registered_worktree_for_path(repo, path))
            {
                Ok(None) => return Ok((true, errors)),
                Ok(Some(_)) => {}
                Err(error) => errors.push(error),
            },
            Ok(true) => {}
            Err(error) => errors.push(format!(
                "cannot inspect worktree path after removal failure: {error}"
            )),
        }
    }
    Ok((false, errors))
}

/// Clear permissions that would block deletion. Call only after retaining the work that must
/// survive and checking that this checkout is authorized for removal.
pub fn prepare_checkout_removal(path: &Path) -> Result<(), String> {
    prepare_checkout_removal_except(path, &[])
}

pub(super) fn prepare_checkout_removal_except(
    path: &Path,
    excluded: &[PathBuf],
) -> Result<(), String> {
    let excluded = excluded
        .iter()
        .map(PathBuf::as_path)
        .collect::<std::collections::BTreeSet<_>>();
    let skip = |entry: &Path| {
        let excluded = !excluded.is_empty()
            && entry
                .strip_prefix(path)
                .is_ok_and(|relative| excluded.contains(relative));
        #[cfg(test)]
        if !excluded {
            PREPARE_ENTRY.with(|probe| probe.get().map_or(Ok(()), |probe| probe(entry)))?;
        }
        Ok(excluded)
    };
    #[cfg(unix)]
    {
        unix::prepare(path, &skip)
            .map_err(|error| format!("prepare removal of {}: {error}", path.display()))
    }
    #[cfg(windows)]
    {
        windows::prepare(path, &skip).map_err(|error| {
            let path = prefrontal_process::strip_windows_verbatim_prefix(path);
            format!("prepare removal of {}: {error}", path.display())
        })
    }
}

#[cfg(test)]
thread_local! {
    pub(in crate::worktree) static PREPARE_ENTRY: std::cell::Cell<Option<fn(&Path) -> std::io::Result<()>>> = const { std::cell::Cell::new(None) };
}

#[cfg(windows)]
mod windows {
    use std::fs::{self, File, OpenOptions};
    use std::io;
    use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
    use std::os::windows::io::AsRawHandle;
    use std::path::Path;
    use windows_sys::Win32::Storage::FileSystem::{
        FileBasicInfo, SetFileInformationByHandle, FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_NORMAL,
        FILE_ATTRIBUTE_READONLY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_BASIC_INFO,
        FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES,
        FILE_SHARE_READ, FILE_SHARE_WRITE, FILE_WRITE_ATTRIBUTES,
    };

    fn open(path: &Path, access: u32) -> io::Result<File> {
        // With no delete sharing, a checked directory cannot be moved or replaced during descent.
        OpenOptions::new()
            .access_mode(access)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(path)
    }

    pub(super) fn prepare(
        path: &Path,
        skip: &impl Fn(&Path) -> io::Result<bool>,
    ) -> io::Result<()> {
        let root = match open(path, FILE_READ_ATTRIBUTES) {
            Ok(root) => root,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        let attributes = root.metadata()?.file_attributes();
        if attributes & FILE_ATTRIBUTE_DIRECTORY == 0
            || attributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
        {
            return Err(io::Error::other(format!(
                "refusing to delete {}: it is not a plain folder (it is a file, a link or a junction)",
                path.display()
            )));
        }
        visit(path, root, skip)
    }

    fn visit(
        path: &Path,
        _directory: File,
        skip: &impl Fn(&Path) -> io::Result<bool>,
    ) -> io::Result<()> {
        for entry in fs::read_dir(path)? {
            let path = entry?.path();
            if skip(&path)? {
                continue;
            }
            let entry = match open(&path, FILE_READ_ATTRIBUTES) {
                Ok(entry) => entry,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            let metadata = entry.metadata()?;
            let attributes = metadata.file_attributes();
            let is_directory = attributes & FILE_ATTRIBUTE_DIRECTORY != 0;
            if attributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                // Remove the link itself before Git's recursive removal can see it.
                drop(entry);
                let removed = if is_directory {
                    fs::remove_dir(&path)
                } else {
                    fs::remove_file(&path)
                };
                match removed {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            } else if is_directory {
                visit(&path, entry, skip)?;
            } else if metadata.is_file() && attributes & FILE_ATTRIBUTE_READONLY != 0 {
                let writable = open(&path, FILE_WRITE_ATTRIBUTES)?;
                clear_readonly(&writable, attributes)?;
            }
        }
        Ok(())
    }

    fn clear_readonly(file: &File, attributes: u32) -> io::Result<()> {
        let attributes = attributes & !FILE_ATTRIBUTE_READONLY;
        let info = FILE_BASIC_INFO {
            FileAttributes: if attributes == 0 {
                FILE_ATTRIBUTE_NORMAL
            } else {
                attributes
            },
            ..Default::default()
        };
        // Zero times leave the original timestamps intact.
        if unsafe {
            SetFileInformationByHandle(
                file.as_raw_handle(),
                FileBasicInfo,
                (&info as *const FILE_BASIC_INFO).cast(),
                size_of::<FILE_BASIC_INFO>() as u32,
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

#[cfg(all(test, windows))]
mod windows_tests {
    use super::*;
    use std::fs;

    #[test]
    fn windows_removal_clears_a_nested_readonly_file_without_following_a_junction() {
        let scratch = prefrontal_test_support::ScratchDir::new("removal-junction");
        let checkout = scratch.path().join("checkout");
        let outside = scratch.path().join("outside");
        fs::create_dir_all(checkout.join("nested")).unwrap();
        fs::create_dir(&outside).unwrap();
        let nested = checkout.join("nested/file");
        let preserve = outside.join("preserve");
        fs::write(&nested, "delete").unwrap();
        fs::write(&preserve, "keep").unwrap();
        for file in [&nested, &preserve] {
            let mut permissions = fs::metadata(file).unwrap().permissions();
            permissions.set_readonly(true);
            fs::set_permissions(file, permissions).unwrap();
        }
        let junction = checkout.join("junction");
        let output = std::process::Command::new("cmd.exe")
            .args(["/D", "/C", "mklink", "/J"])
            .arg(&junction)
            .arg(&outside)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(junction.join("preserve").exists());

        prepare_checkout_removal(&checkout).unwrap();
        assert!(!fs::metadata(&nested).unwrap().permissions().readonly());
        assert!(fs::symlink_metadata(&junction).is_err());
        fs::remove_dir_all(checkout).unwrap();
        assert_eq!(fs::read_to_string(&preserve).unwrap(), "keep");
        assert!(fs::metadata(&preserve).unwrap().permissions().readonly());
        prepare_checkout_removal(&outside).unwrap();
    }
}

#[cfg(unix)]
mod unix {
    use std::ffi::{CStr, CString};
    use std::fs::File;
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::MetadataExt;
    use std::path::Path;

    struct Entries(*mut libc::DIR);
    impl Drop for Entries {
        fn drop(&mut self) {
            unsafe { libc::closedir(self.0) };
        }
    }

    fn at_path(path: &Path, error: io::Error) -> io::Error {
        io::Error::new(error.kind(), format!("{}: {error}", path.display()))
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    struct Filesystem {
        device: u64,
        #[cfg(target_os = "linux")]
        mount: u64,
    }

    fn filesystem(_directory: &File, device: u64) -> io::Result<Filesystem> {
        #[cfg(target_os = "linux")]
        let mount = {
            let mut stat = std::mem::MaybeUninit::<libc::statx>::uninit();
            if unsafe {
                libc::statx(
                    _directory.as_raw_fd(),
                    c"".as_ptr(),
                    libc::AT_EMPTY_PATH,
                    libc::STATX_MNT_ID,
                    stat.as_mut_ptr(),
                )
            } != 0
            {
                return Err(io::Error::last_os_error());
            }
            let stat = unsafe { stat.assume_init() };
            if stat.stx_mask & libc::STATX_MNT_ID == 0 {
                return Err(io::Error::other(
                    "kernel cannot establish the removal mount boundary",
                ));
            }
            stat.stx_mnt_id
        };
        Ok(Filesystem {
            device,
            #[cfg(target_os = "linux")]
            mount,
        })
    }

    pub(super) fn prepare(
        path: &Path,
        skip: &impl Fn(&Path) -> io::Result<bool>,
    ) -> io::Result<()> {
        let name = CString::new(path.as_os_str().as_bytes())?;
        let fd = unsafe {
            libc::open(
                name.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if fd < 0 {
            let error = io::Error::last_os_error();
            return if error.kind() == io::ErrorKind::NotFound {
                Ok(())
            } else {
                Err(at_path(path, error))
            };
        }
        visit(unsafe { File::from_raw_fd(fd) }, path, None, skip)
    }

    fn is_directory_at(directory: &File, name: &CStr) -> io::Result<bool> {
        let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
        #[cfg(test)]
        tests::record_fstatat();
        if unsafe {
            libc::fstatat(
                directory.as_raw_fd(),
                name.as_ptr(),
                stat.as_mut_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        } != 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(unsafe { stat.assume_init() }.st_mode & libc::S_IFMT == libc::S_IFDIR)
    }

    fn visit(
        directory: File,
        path: &Path,
        boundary: Option<Filesystem>,
        skip: &impl Fn(&Path) -> io::Result<bool>,
    ) -> io::Result<()> {
        #[cfg(test)]
        tests::record_directory_metadata();
        let metadata = directory.metadata().map_err(|error| at_path(path, error))?;
        let current =
            filesystem(&directory, metadata.dev()).map_err(|error| at_path(path, error))?;
        let boundary = boundary.unwrap_or(current);
        if current != boundary {
            return Err(io::Error::other(format!(
                "{}: refusing to cross a filesystem boundary",
                path.display()
            )));
        }
        if metadata.mode() & 0o700 != 0o700
            && unsafe {
                libc::fchmod(
                    directory.as_raw_fd(),
                    (metadata.mode() | 0o700) as libc::mode_t,
                )
            } != 0
        {
            return Err(at_path(path, io::Error::last_os_error()));
        }
        let copy = unsafe { libc::dup(directory.as_raw_fd()) };
        if copy < 0 {
            return Err(at_path(path, io::Error::last_os_error()));
        }
        let stream = unsafe { libc::fdopendir(copy) };
        if stream.is_null() {
            let error = io::Error::last_os_error();
            unsafe { libc::close(copy) };
            return Err(at_path(path, error));
        }
        let entries = Entries(stream);
        loop {
            // readdir uses errno to distinguish the end of a directory from an I/O failure.
            #[cfg(target_os = "macos")]
            let errno = unsafe { libc::__error() };
            #[cfg(not(target_os = "macos"))]
            let errno = unsafe { libc::__errno_location() };
            unsafe { *errno = 0 };
            let entry = unsafe { libc::readdir(entries.0) };
            if entry.is_null() {
                if unsafe { *errno } != 0 {
                    return Err(at_path(path, io::Error::last_os_error()));
                }
                break;
            }
            let name = unsafe { CStr::from_ptr((*entry).d_name.as_ptr()) };
            if name.to_bytes() == b"." || name.to_bytes() == b".." {
                continue;
            }
            let child = std::ffi::OsStr::from_bytes(name.to_bytes());
            let entry_type = unsafe { (*entry).d_type };
            #[cfg(test)]
            let entry_type = tests::dirent_type(name, entry_type);
            let is_directory = match entry_type {
                libc::DT_DIR => true,
                libc::DT_UNKNOWN => is_directory_at(&directory, name)
                    .map_err(|error| at_path(&path.join(child), error))?,
                _ => false,
            };
            if !is_directory {
                continue;
            }
            let child_path = path.join(child);
            if skip(&child_path)? {
                continue;
            }
            let fd = unsafe {
                libc::openat(
                    directory.as_raw_fd(),
                    name.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if fd < 0 {
                return Err(at_path(&child_path, io::Error::last_os_error()));
            }
            visit(
                unsafe { File::from_raw_fd(fd) },
                &child_path,
                Some(boundary),
                skip,
            )?;
        }
        Ok(())
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::cell::Cell;
        use std::fs::{self, Permissions};
        use std::os::unix::fs::{symlink, PermissionsExt};

        #[derive(Clone, Copy, Default)]
        struct WalkProbe {
            force_unknown: bool,
            directory_metadata_calls: usize,
            fstatat_calls: usize,
        }

        thread_local! {
            static PROBE: Cell<Option<WalkProbe>> = const { Cell::new(None) };
        }

        fn record(update: impl FnOnce(&mut WalkProbe)) {
            if let Some(mut probe) = PROBE.get() {
                update(&mut probe);
                PROBE.set(Some(probe));
            }
        }

        pub(super) fn record_directory_metadata() {
            record(|probe| probe.directory_metadata_calls += 1);
        }

        pub(super) fn record_fstatat() {
            record(|probe| probe.fstatat_calls += 1);
        }

        pub(super) fn dirent_type(name: &CStr, reported: u8) -> u8 {
            match PROBE.get() {
                Some(probe) if probe.force_unknown => libc::DT_UNKNOWN,
                // Supply the fixture's types when the scratch filesystem does not report them.
                Some(_) if reported == libc::DT_UNKNOWN => match name.to_bytes() {
                    b"readonly" | b"no-search" => libc::DT_DIR,
                    b"outside-link" => libc::DT_LNK,
                    b"file" => libc::DT_REG,
                    _ => panic!("unexpected fixture entry {name:?}"),
                },
                _ => reported,
            }
        }

        fn check_permission_walk(force_unknown: bool, expected_fstatat_calls: usize) {
            let scratch = prefrontal_test_support::ScratchDir::new("removal-permission-walk");
            let checkout = scratch.path().join("checkout");
            let readonly = checkout.join("readonly");
            let no_search = readonly.join("no-search");
            let outside = scratch.path().join("outside");
            let link = checkout.join("outside-link");
            let file = no_search.join("file");
            fs::create_dir_all(&no_search).unwrap();
            fs::create_dir(&outside).unwrap();
            symlink(&outside, &link).unwrap();
            fs::write(&file, "keep mode").unwrap();
            for (path, mode) in [
                (&file, 0o444),
                (&no_search, 0o440),
                (&readonly, 0o555),
                (&checkout, 0o550),
                (&outside, 0o555),
            ] {
                fs::set_permissions(path, Permissions::from_mode(mode)).unwrap();
            }

            PROBE.set(Some(WalkProbe {
                force_unknown,
                ..WalkProbe::default()
            }));
            let result = super::super::prepare_checkout_removal(&checkout);
            let probe = PROBE.take().unwrap();
            result.unwrap();

            assert_eq!(probe.fstatat_calls, expected_fstatat_calls);
            assert_eq!(probe.directory_metadata_calls, 3);
            for (path, expected) in [
                (&checkout, 0o750),
                (&readonly, 0o755),
                (&no_search, 0o740),
                (&file, 0o444),
                (&outside, 0o555),
            ] {
                assert_eq!(
                    fs::metadata(path).unwrap().mode() & 0o777,
                    expected,
                    "{path:?}"
                );
            }
            assert_eq!(fs::read_link(link).unwrap(), outside);
        }

        #[test]
        fn worktree_removal_known_types_skip_fstatat_and_repair_directories() {
            check_permission_walk(false, 0);
        }

        #[test]
        fn worktree_removal_unknown_types_stat_each_entry_without_following_symlinks() {
            check_permission_walk(true, 4);
        }

        #[test]
        fn worktree_removal_refuses_foreign_filesystem_before_chmod() {
            let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
            let path = scratch.path();
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o555)).unwrap();
            let directory = File::open(path).unwrap();
            let mut boundary = filesystem(&directory, directory.metadata().unwrap().dev()).unwrap();
            boundary.device = boundary.device.wrapping_add(1);
            let error = visit(directory, path, Some(boundary), &|_| Ok(false)).unwrap_err();
            let mode = std::fs::metadata(path).unwrap().mode() & 0o777;
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755)).unwrap();
            assert!(error.to_string().contains("filesystem boundary"));
            assert_eq!(mode, 0o555);
        }

        #[cfg(target_os = "linux")]
        #[test]
        fn worktree_removal_refuses_same_device_foreign_mount_before_chmod() {
            let scratch = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
            let directory = File::open(scratch.path()).unwrap();
            let mut boundary = filesystem(&directory, directory.metadata().unwrap().dev()).unwrap();
            boundary.mount = boundary.mount.wrapping_add(1);
            assert!(
                visit(directory, scratch.path(), Some(boundary), &|_| Ok(false))
                    .unwrap_err()
                    .to_string()
                    .contains("filesystem boundary")
            );
        }
    }
}
