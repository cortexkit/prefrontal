use std::{fs::File, io, path::Path};

#[cfg(unix)]
use std::{ffi::CString, os::unix::ffi::OsStrExt};

#[cfg(windows)]
mod windows;

/// Try to clone an open file into a fresh name in a private directory. When
/// unavailable, leave that name empty for the caller's byte-copy fallback.
pub fn clone_private_file(source: &File, destination: &Path) -> io::Result<bool> {
    #[cfg(target_os = "linux")]
    {
        use std::{
            fs::{self, OpenOptions},
            os::unix::fs::OpenOptionsExt,
        };
        let output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(destination)?;
        if let Err(error) = crate::linux_reflink::clone_extents(source, &output) {
            drop(output);
            fs::remove_file(destination)?;
            return clone_fallback(error);
        }
        Ok(true)
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::fd::AsRawFd;
        let path = unix_path(destination)?;
        const CLONE_NOOWNERCOPY: u32 = 0x0002;
        // SAFETY: the source descriptor and NUL-terminated destination remain live.
        let rc = unsafe {
            libc::fclonefileat(
                source.as_raw_fd(),
                libc::AT_FDCWD,
                path.as_ptr(),
                CLONE_NOOWNERCOPY,
            )
        };
        if rc == 0 {
            Ok(true)
        } else {
            clone_fallback(io::Error::last_os_error())
        }
    }
    #[cfg(windows)]
    return windows::clone_private_file(source, destination);
    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    {
        let _ = (source, destination);
        Ok(false)
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn clone_fallback(error: io::Error) -> io::Result<bool> {
    match error.raw_os_error() {
        Some(libc::EXDEV | libc::EOPNOTSUPP | libc::ENOTTY | libc::EINVAL | libc::ENOSYS) => {
            Ok(false)
        }
        _ => Err(error),
    }
}

#[cfg(unix)]
fn unix_path(path: &Path) -> io::Result<CString> {
    CString::new(path.as_os_str().as_bytes())
        .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))
}

/// A conservative, read-only estimate: report support only on the same volume
/// and on a filesystem that enables cloning by default.
pub fn clone_supported_between(source: &Path, directory: &Path) -> bool {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use std::os::unix::fs::MetadataExt;
        let (Ok(source), Ok(dir), Ok(path)) = (
            source.metadata(),
            directory.metadata(),
            unix_path(directory),
        ) else {
            return false;
        };
        if source.dev() != dir.dev() {
            return false;
        }
        let mut info = std::mem::MaybeUninit::<libc::statfs>::uninit();
        // SAFETY: statfs writes this struct on success; path is NUL terminated.
        let info = unsafe {
            if libc::statfs(path.as_ptr(), info.as_mut_ptr()) != 0 {
                return false;
            }
            info.assume_init()
        };
        #[cfg(target_os = "linux")]
        return info.f_type as u32 == 0x9123_683e; // BTRFS_SUPER_MAGIC
        #[cfg(target_os = "macos")]
        // SAFETY: Darwin's statfs returns a terminated filesystem name.
        return unsafe { std::ffi::CStr::from_ptr(info.f_fstypename.as_ptr()) }.to_bytes()
            == b"apfs";
    }
    #[cfg(windows)]
    return windows::clone_supported_between(source, directory);
    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    {
        let _ = (source, directory);
        false
    }
}

/// Rename without replacing an existing entry, with write-through semantics
/// where directory handles cannot be synced (Windows).
pub fn rename_for_restore(from: &Path, to: &Path) -> io::Result<()> {
    #[cfg(windows)]
    return windows::rename(from, to);
    #[cfg(any(target_os = "macos", target_os = "linux"))]
    {
        let from = unix_path(from)?;
        let to = unix_path(to)?;
        // SAFETY: both paths are NUL-terminated and kept alive across the call.
        #[cfg(target_os = "macos")]
        let rc = unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL) };
        #[cfg(target_os = "linux")]
        let rc = unsafe {
            libc::renameat2(
                libc::AT_FDCWD,
                from.as_ptr(),
                libc::AT_FDCWD,
                to.as_ptr(),
                libc::RENAME_NOREPLACE,
            )
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
    #[cfg(not(any(target_os = "macos", target_os = "linux", windows)))]
    {
        let _ = (from, to);
        Err(io::Error::from(io::ErrorKind::Unsupported))
    }
}
