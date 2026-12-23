use super::*;
use std::{fs::File, io};

/// The settlement repo/ref lock: an exclusive kernel lock on a file in the repository's common
/// git directory. The kernel releases it when the file is closed, which happens when this value is
/// dropped and also when the owning process dies, so a settlement that crashes or is killed
/// never leaves the repository locked. The file stays on disk on purpose: unlinking it would let
/// a later settler lock a new file while an earlier settler still holds the old one.
pub(super) struct RepoRefLock {
    _file: std::fs::File,
}

/// The lock file's name under the common git directory. Older builds locked by creating a directory
/// named `alfonso-settle.lock` and removed it only on a clean exit, so a crashed settlement could
/// leave that directory behind; a different name keeps such a leftover from blocking this lock.
const SETTLEMENT_LOCK_FILE: &str = "alfonso-settle.flock";

pub(super) fn acquire_repo_ref_lock(repo_path: &str) -> Result<RepoRefLock, Refusal> {
    // The lock guards the integration ref, and refs are shared by every worktree of a
    // repository, so the file lives in the common git directory. `--git-path` would give a
    // linked worktree its own private directory for this name, and settlements through two
    // checkouts of one repository would not exclude each other.
    let common = git(repo_path, &["rev-parse", "--git-common-dir"])
        .map_err(|error| Refusal::new("repo_lock_unavailable", error))?;
    let path = Path::new(repo_path).join(common).join(SETTLEMENT_LOCK_FILE);
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .map_err(|error| {
            Refusal::new(
                "repo_lock_unavailable",
                format!(
                    "could not open settlement repo/ref lock {}: {error}",
                    path.display()
                ),
            )
        })?;
    // Non-blocking: a held lock refuses at once rather than queueing behind another settlement.
    if let Err(error) = try_lock_exclusive(&file) {
        return Err(Refusal::new(
            "repo_lock_busy",
            format!("could not acquire settlement repo/ref lock: {error}"),
        ));
    }
    Ok(RepoRefLock { _file: file })
}

pub(super) fn clear_stale_retry_index_lock(
    path: &Path,
    worktree: &Path,
    boot_at: Option<i64>,
) -> Result<(), RetryIndexLockError> {
    for _ in 0..3 {
        let file = match open_retry_index_lock(path) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(_) => return Err(RetryIndexLockError::Present(path.to_path_buf())),
        };
        // Serialize recovery attempts and recheck the file identity before removing the lock.
        if try_lock_exclusive(&file).is_err() {
            return Err(RetryIndexLockError::Present(path.to_path_buf()));
        }
        let Ok(metadata) = file.metadata() else {
            return Err(RetryIndexLockError::Present(path.to_path_buf()));
        };
        let current = match path_identity(path) {
            Ok(current) => current,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(_) => return Err(RetryIndexLockError::Present(path.to_path_buf())),
        };
        if current.is_none() || open_file_identity(&file, &metadata).ok() != current {
            continue;
        }
        let Ok(modified) = metadata.modified() else {
            return Err(RetryIndexLockError::Present(path.to_path_buf()));
        };
        let mut contents = Vec::new();
        if read_locked(&file, &mut contents).is_err() {
            return Err(RetryIndexLockError::Present(path.to_path_buf()));
        }
        let owner: serde_json::Value = serde_json::from_slice(&contents).unwrap_or_default();
        let now = std::time::SystemTime::now();
        if !retry_index_lock_is_stale(modified, now, boot_at, worktree, &owner) {
            return Err(RetryIndexLockError::Present(path.to_path_buf()));
        }
        remove_locked(path, &file).map_err(|_| RetryIndexLockError::Present(path.to_path_buf()))?;
        let age_ms = now.duration_since(modified).unwrap_or_default().as_millis();
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] removed stale git index.lock path={} age_ms={age_ms}",
            path.display()
        );
        return Ok(());
    }
    Err(RetryIndexLockError::Present(path.to_path_buf()))
}

/// One reading of a teardown marker: the open file's identity and its body.
/// `None` when the marker is missing or unreadable.
pub(super) fn read_teardown_marker(marker: &Path) -> Option<(FileIdentity, String)> {
    let file = std::fs::File::open(marker).ok()?;
    let metadata = file.metadata().ok()?;
    let mut body = String::new();
    (&file).read_to_string(&mut body).ok()?;
    Some((open_file_identity(&file, &metadata).ok()?, body))
}

#[cfg(unix)]
pub(crate) fn try_lock_exclusive(file: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(windows)]
pub(crate) fn try_lock_exclusive(file: &File) -> io::Result<()> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        LockFileEx, LOCKFILE_EXCLUSIVE_LOCK, LOCKFILE_FAIL_IMMEDIATELY,
    };
    let mut range = windows_sys::Win32::System::IO::OVERLAPPED::default();
    if unsafe {
        LockFileEx(
            file.as_raw_handle(),
            LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY,
            0,
            u32::MAX,
            u32::MAX,
            &mut range,
        )
    } == 0
    {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(unix)]
pub(crate) type FileIdentity = (u64, u64);

#[cfg(windows)]
pub(crate) type FileIdentity = WindowsFileIdentity;

#[cfg(windows)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WindowsFileIdentity {
    pub(crate) volume: u64,
    pub(crate) id: [u8; 16],
}

#[cfg(unix)]
pub(crate) fn open_file_identity(
    _: &File,
    metadata: &std::fs::Metadata,
) -> io::Result<FileIdentity> {
    use std::os::unix::fs::MetadataExt;
    Ok((metadata.dev(), metadata.ino()))
}

#[cfg(windows)]
pub(crate) fn open_file_identity(file: &File, _: &std::fs::Metadata) -> io::Result<FileIdentity> {
    windows_file_identity(file)
}

#[cfg(windows)]
pub(crate) fn windows_file_identity(file: &File) -> io::Result<WindowsFileIdentity> {
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::Storage::FileSystem::{
        FileIdInfo, GetFileInformationByHandleEx, FILE_ID_INFO,
    };
    let mut info = FILE_ID_INFO::default();
    if unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FileIdInfo,
            (&mut info as *mut FILE_ID_INFO).cast(),
            std::mem::size_of_val(&info) as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(WindowsFileIdentity {
        volume: info.VolumeSerialNumber,
        id: info.FileId.Identifier,
    })
}

#[cfg(windows)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct WindowsFileStamp {
    pub(crate) identity: WindowsFileIdentity,
    pub(crate) written: i64,
    pub(crate) changed: i64,
    pub(crate) attributes: u32,
}

#[cfg(windows)]
pub(crate) fn windows_file_stamp(path: &Path) -> io::Result<(WindowsFileStamp, std::fs::Metadata)> {
    use std::os::windows::{fs::OpenOptionsExt, io::AsRawHandle};
    use windows_sys::Win32::Storage::FileSystem::{
        FileBasicInfo, GetFileInformationByHandleEx, FILE_BASIC_INFO, FILE_FLAG_BACKUP_SEMANTICS,
        FILE_READ_ATTRIBUTES,
    };
    let file = std::fs::OpenOptions::new()
        .access_mode(FILE_READ_ATTRIBUTES)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)?;
    let mut info = FILE_BASIC_INFO::default();
    if unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            FileBasicInfo,
            (&mut info as *mut FILE_BASIC_INFO).cast(),
            std::mem::size_of_val(&info) as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok((
        WindowsFileStamp {
            identity: windows_file_identity(&file)?,
            written: info.LastWriteTime,
            changed: info.ChangeTime,
            attributes: info.FileAttributes,
        },
        file.metadata()?,
    ))
}

#[cfg(unix)]
fn path_identity(path: &Path) -> io::Result<Option<FileIdentity>> {
    use std::os::unix::fs::MetadataExt;
    let metadata = std::fs::symlink_metadata(path)?;
    Ok((!metadata.file_type().is_symlink()).then(|| (metadata.dev(), metadata.ino())))
}

#[cfg(windows)]
fn path_identity(path: &Path) -> io::Result<Option<FileIdentity>> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{
        FILE_FLAG_OPEN_REPARSE_POINT, FILE_READ_ATTRIBUTES,
    };
    let file = std::fs::OpenOptions::new()
        .access_mode(FILE_READ_ATTRIBUTES)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    if is_reparse(&file)? {
        return Ok(None);
    }
    windows_file_identity(&file).map(Some)
}

#[cfg(windows)]
fn is_reparse(file: &File) -> io::Result<bool> {
    use std::os::windows::fs::MetadataExt;
    use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
    Ok(file.metadata()?.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0)
}

#[cfg(unix)]
fn open_retry_index_lock(path: &Path) -> io::Result<File> {
    File::open(path)
}

#[cfg(windows)]
fn open_retry_index_lock(path: &Path) -> io::Result<File> {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::{
        Foundation::GENERIC_READ,
        Storage::FileSystem::{DELETE, FILE_FLAG_OPEN_REPARSE_POINT},
    };
    let file = std::fs::OpenOptions::new()
        .access_mode(GENERIC_READ | DELETE)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    if is_reparse(&file)? {
        return Err(io::Error::other(
            "refused: the retry index lock is a link or reparse point, not a regular file",
        ));
    }
    Ok(file)
}

#[cfg(unix)]
fn read_locked(file: &File, contents: &mut Vec<u8>) -> io::Result<usize> {
    file.try_clone()
        .and_then(|mut file| file.read_to_end(contents))
}

#[cfg(windows)]
fn read_locked(mut file: &File, contents: &mut Vec<u8>) -> io::Result<usize> {
    file.read_to_end(contents)
}

#[cfg(unix)]
fn remove_locked(path: &Path, _: &File) -> io::Result<()> {
    std::fs::remove_file(path)
}

#[cfg(windows)]
fn remove_locked(_: &Path, file: &File) -> io::Result<()> {
    super::hydration_fs::delete_open_windows_entry(file)
}

#[cfg(unix)]
pub(super) fn path_bytes(path: &OsStr) -> io::Result<&[u8]> {
    use std::os::unix::ffi::OsStrExt;
    Ok(path.as_bytes())
}

#[cfg(windows)]
pub(super) fn path_bytes(path: &OsStr) -> io::Result<&[u8]> {
    path.to_str().map(str::as_bytes).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "the path is not valid Unicode, so Git cannot name it",
        )
    })
}

#[cfg(unix)]
pub(crate) fn git_path(bytes: &[u8]) -> io::Result<&OsStr> {
    use std::os::unix::ffi::OsStrExt;
    Ok(OsStr::from_bytes(bytes))
}

#[cfg(windows)]
pub(crate) fn git_path(bytes: &[u8]) -> io::Result<&OsStr> {
    std::str::from_utf8(bytes).map(OsStr::new).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "Git returned a path that is not valid UTF-8",
        )
    })
}

pub(super) fn create_ignore_rules_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new().mode(0o700).create(path)
    }
    #[cfg(windows)]
    {
        std::fs::create_dir(path)?;
        if let Err(error) = crate::private_state::create_private_dir(path) {
            let _ = std::fs::remove_dir(path);
            return Err(error);
        }
        Ok(())
    }
}

pub(super) fn not_a_directory(error: &io::Error) -> bool {
    #[cfg(unix)]
    return error.raw_os_error() == Some(libc::ENOTDIR);
    #[cfg(windows)]
    return error.kind() == io::ErrorKind::NotADirectory;
}

pub(super) fn restore_index_mtime(path: &Path, modified: std::time::SystemTime) -> io::Result<()> {
    #[cfg(unix)]
    let file = File::open(path)?;
    #[cfg(windows)]
    let file = {
        // Updating timestamps on Windows requires attribute write access.
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::FILE_WRITE_ATTRIBUTES;
        std::fs::OpenOptions::new()
            .access_mode(FILE_WRITE_ATTRIBUTES)
            .open(path)?
    };
    file.set_modified(modified)
}

#[cfg(any(test, feature = "test-support"))]
pub(super) fn fixture_git_config_path(path: &Path) -> String {
    let path = prefrontal_process::strip_windows_verbatim_prefix(path);
    // Git config interprets backslashes as escapes, even inside includeIf patterns.
    #[cfg(windows)]
    return path.to_string_lossy().replace('\\', "/");
    #[cfg(unix)]
    return path.to_string_lossy().into_owned();
}

#[cfg(all(test, windows))]
#[test]
fn worktree_windows_lock_file_is_exclusive_across_handles() {
    use windows_sys::Win32::Foundation::ERROR_LOCK_VIOLATION;
    let (_scratch, scratch) = canonical_hydration_scratch("windows-worktree-lock");
    let path = scratch.join("lock");
    let first = File::create(&path).unwrap();
    let second = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    try_lock_exclusive(&first).unwrap();
    assert_eq!(
        try_lock_exclusive(&second).unwrap_err().raw_os_error(),
        Some(ERROR_LOCK_VIOLATION as i32)
    );
    drop(first);
    try_lock_exclusive(&second).unwrap();
}
