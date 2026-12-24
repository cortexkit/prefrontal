//! Publish only the named budget files, relative to the already-open Cargo directory.

use std::ffi::OsStr;
use std::fs::File;
use std::io::{self, Write};

pub(super) fn update(
    dir: &File,
    name: &str,
    expected: Option<&str>,
    desired: Option<&str>,
) -> Result<(), String> {
    if let Some(text) = desired {
        write_file(dir, name, expected, text, false)?;
    } else {
        check_contents(dir, name, expected)?;
        remove_file(dir, name.as_ref()).map_err(|error| error.to_string())?;
    }
    Ok(())
}

pub(super) fn check_contents(dir: &File, name: &str, expected: Option<&str>) -> Result<(), String> {
    if super::read(dir, name)?.as_deref() != expected {
        return Err(format!(
            "worktree Cargo budget changed while preparing: {name}"
        ));
    }
    Ok(())
}

pub(super) fn create_intent(dir: &File, text: &str) -> Result<File, String> {
    write_file(dir, super::intent::NAME, None, text, true)
}

fn write_file(
    dir: &File,
    name: &str,
    expected: Option<&str>,
    text: &str,
    lock: bool,
) -> Result<File, String> {
    let temporary = format!(
        ".{name}.tmp-{}-{}",
        std::process::id(),
        super::super::next_hydrate_nonce()
    );
    let temporary = OsStr::new(&temporary);
    let mut staged = create_file(dir, temporary, lock || name == super::MARKER)
        .map_err(|error| error.to_string())?;
    let published = (|| {
        staged
            .write_all(text.as_bytes())
            .map_err(|error| error.to_string())?;
        if lock {
            // Hold the lock from publication through retirement so another
            // process cannot mistake an active update for a crashed writer.
            staged.try_lock().map_err(|error| error.to_string())?;
            staged.sync_all().map_err(|error| error.to_string())?;
        }
        check_contents(dir, name, expected)?;
        publish(dir, &staged, temporary, name.as_ref(), expected.is_some())
            .map_err(|error| error.to_string())?;
        let len = text.len() as u64;
        let domain = prefrontal_core::write_ledger::Domain::WorktreeHydration;
        if name == super::MARKER {
            prefrontal_core::write_ledger::credit(domain, "", len, len);
        } else {
            crate::tracked_io::credit(domain, "", len, len);
        }
        Ok(())
    })();
    if let Err(error) = published {
        drop(staged);
        let _ = remove_file(dir, temporary);
        return Err(error);
    }
    // On Unix, create-new publishes by linking. The file stays locked through
    // its published name after dropping the temporary name. Windows renames it.
    #[cfg(unix)]
    let _ = remove_file(dir, temporary);
    Ok(staged)
}

pub(super) fn open_intent(dir: &File) -> io::Result<File> {
    let name = OsStr::new(super::intent::NAME);
    #[cfg(windows)]
    let file = rooted::open_for_rename(dir, name)?;
    #[cfg(unix)]
    let file = super::inspect_child(dir, name)?;
    let metadata = file.metadata()?;
    #[cfg(unix)]
    let private = {
        use std::os::unix::fs::MetadataExt;
        metadata.mode() & 0o077 == 0
    };
    #[cfg(windows)]
    let private = true;
    if !metadata.is_file() || !private {
        return Err(io::Error::other("unsafe worktree Cargo budget intent"));
    }
    Ok(file)
}

pub(super) fn verify_intent(dir: &File, file: &File) -> Result<(), String> {
    use super::super::platform::open_file_identity;
    let identity = |file: &File| open_file_identity(file, &file.metadata()?);
    let named = super::inspect_child(dir, super::intent::NAME.as_ref())
        .map_err(|error| error.to_string())?;
    if identity(file).map_err(|error| error.to_string())?
        != identity(&named).map_err(|error| error.to_string())?
    {
        return Err("worktree Cargo budget intent changed while preparing".into());
    }
    Ok(())
}

pub(super) fn retire_intent(dir: &File, file: &File) -> Result<(), String> {
    verify_intent(dir, file)?;
    #[cfg(unix)]
    let removed = remove_file(dir, super::intent::NAME.as_ref());
    #[cfg(windows)]
    let removed = rooted::delete_open_windows_entry(file);
    removed.map_err(|error| error.to_string())
}

#[cfg(unix)]
mod unix {
    use super::*;
    use std::ffi::CString;
    use std::os::fd::{AsRawFd, FromRawFd};
    use std::os::unix::ffi::OsStrExt;

    fn name(value: &OsStr) -> io::Result<CString> {
        CString::new(value.as_bytes()).map_err(io::Error::other)
    }

    fn status(result: libc::c_int) -> io::Result<()> {
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    pub(in super::super) fn mkdir(dir: &File, entry: &OsStr) -> io::Result<()> {
        let entry = name(entry)?;
        let result = status(unsafe { libc::mkdirat(dir.as_raw_fd(), entry.as_ptr(), 0o700) });
        match result {
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
            result => result,
        }
    }

    pub(super) fn create_file(dir: &File, temporary: &OsStr, private: bool) -> io::Result<File> {
        let temporary = name(temporary)?;
        let mode = if private { 0o600 } else { 0o644 };
        let fd = unsafe {
            libc::openat(
                dir.as_raw_fd(),
                temporary.as_ptr(),
                libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                mode,
            )
        };
        if fd < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(unsafe { File::from_raw_fd(fd) })
        }
    }

    pub(super) fn publish(
        dir: &File,
        _: &File,
        temporary: &OsStr,
        entry: &OsStr,
        replace: bool,
    ) -> io::Result<()> {
        let temporary = name(temporary)?;
        let entry = name(entry)?;
        let fd = dir.as_raw_fd();
        status(unsafe {
            if replace {
                libc::renameat(fd, temporary.as_ptr(), fd, entry.as_ptr())
            } else {
                libc::linkat(fd, temporary.as_ptr(), fd, entry.as_ptr(), 0)
            }
        })
    }

    pub(super) fn remove_file(dir: &File, entry: &OsStr) -> io::Result<()> {
        let entry = name(entry)?;
        status(unsafe { libc::unlinkat(dir.as_raw_fd(), entry.as_ptr(), 0) })
    }
}

#[cfg(unix)]
pub(super) use unix::mkdir;
#[cfg(unix)]
use unix::{create_file, publish, remove_file};

#[cfg(windows)]
use crate::worktree::hydration_fs::windows as rooted;
#[cfg(windows)]
pub(super) use rooted::mkdir;

#[cfg(windows)]
fn create_file(dir: &File, temporary: &OsStr, private: bool) -> io::Result<File> {
    if private {
        rooted::create_private_regular(dir, temporary)
    } else {
        rooted::create_regular(dir, temporary)
    }
}

#[cfg(windows)]
fn publish(dir: &File, staged: &File, _: &OsStr, entry: &OsStr, replace: bool) -> io::Result<()> {
    rooted::publish(staged, dir, entry, replace)
}

#[cfg(windows)]
fn remove_file(dir: &File, entry: &OsStr) -> io::Result<()> {
    let file = rooted::open_for_rename(dir, entry)?;
    rooted::delete_open_windows_entry(&file)
}
