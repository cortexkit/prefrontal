use super::*;
pub(super) use crate::internal_docs::names;
use crate::internal_docs::open_at;
use std::ffi::CString;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};

pub(super) fn open_root(path: &Path) -> io::Result<File> {
    // Checkout roots are trusted configuration. Resolve their aliases
    // once, then hold the directory so only paths below it are untrusted.
    let canonical = std::fs::canonicalize(path)
        .map_err(|error| io::Error::new(error.kind(), format!("{}: {error}", path.display())))?;
    std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(canonical)
        .map_err(|error| at_error(path, error))
}

pub(super) fn ancestor(parent: &File, name: &OsStr) -> io::Result<File> {
    open_at(parent, name, libc::O_RDONLY | libc::O_DIRECTORY)
}

pub(super) fn read_file(parent: &File, name: &OsStr, path: &Path) -> io::Result<File> {
    regular_file(parent, name, path, libc::O_RDONLY)
}

pub(super) fn sentinel_file(parent: &File, name: &OsStr, path: &Path) -> io::Result<File> {
    regular_file(parent, name, path, libc::O_WRONLY | libc::O_CREAT)
}

pub(super) fn copy_symlink(
    src: &File,
    name: &OsStr,
    source: &Path,
    dst: &File,
    destination_name: &OsStr,
    destination: &Path,
) -> io::Result<LinkCopy> {
    let target = c_name(&link_target(src, name).map_err(|error| at_error(source, error))?)?;
    if entry_kind(dst, destination_name, destination)?.is_some() {
        return Ok(LinkCopy::Existing);
    }
    let name = c_name(destination_name)?;
    if unsafe { libc::symlinkat(target.as_ptr(), dst.as_raw_fd(), name.as_ptr()) } == 0 {
        Ok(LinkCopy::Copied)
    } else {
        Err(at_error(destination, io::Error::last_os_error()))
    }
}

pub(super) fn populate_directory(
    dst: &File,
    temp: &OsStr,
    destination_name: &OsStr,
    destination: &Path,
    populate: impl FnOnce(&File) -> io::Result<()>,
) -> io::Result<()> {
    let temp_c = c_name(temp)?;
    let temp_path = destination.with_file_name(temp);
    // Do not reuse or delete a colliding temporary owned by another pass.
    if unsafe { libc::mkdirat(dst.as_raw_fd(), temp_c.as_ptr(), 0o755) } != 0 {
        return Err(at_error(&temp_path, io::Error::last_os_error()));
    }
    let result = (|| {
        let output = directory(dst, temp, &temp_path)?;
        populate(&output)?;
        publish_directory(dst, temp, destination_name).map_err(|error| at_error(destination, error))
    })();
    if result.is_err() {
        let _ = remove_at(dst, temp, &temp_path);
    }
    result
}

pub(super) fn remove_directory(parent: &File, name: &OsStr, path: &Path) -> io::Result<()> {
    remove_directory_if(parent, name, path, |_| Ok(true)).map(drop)
}

pub(super) fn remove_directory_if(
    parent: &File,
    name: &OsStr,
    path: &Path,
    eligible: impl FnOnce(&File) -> io::Result<bool>,
) -> io::Result<bool> {
    let child = directory(parent, name, path)?;
    if !eligible(&child)? {
        return Ok(false);
    }
    remove_children(&child, path)?;
    unlink(parent, name, true).map_err(|error| at_error(path, error))?;
    Ok(true)
}

pub(super) struct EntryInfo(libc::stat);

impl EntryInfo {
    pub(super) fn kind(&self) -> Option<Kind> {
        match self.0.st_mode & libc::S_IFMT {
            libc::S_IFDIR => Some(Kind::Directory),
            libc::S_IFREG => Some(Kind::File),
            libc::S_IFLNK => Some(Kind::Symlink),
            _ => None,
        }
    }

    pub(super) fn size(&self) -> io::Result<u64> {
        Ok(self.0.st_size as u64)
    }

    pub(super) fn fingerprint(&self, kind: &str) -> io::Result<String> {
        let info = &self.0;
        Ok(format!(
            "metadata-v1:{kind}:{}:{}:{}:{}:{}:{}:{}:{}",
            info.st_dev,
            info.st_ino,
            info.st_size,
            info.st_mtime,
            info.st_mtime_nsec,
            info.st_ctime,
            info.st_ctime_nsec,
            info.st_mode
        ))
    }

    pub(super) fn stamp(&self, symlink: bool) -> io::Result<HydrationStamp> {
        Ok(HydrationStamp {
            size: self.0.st_size as u64,
            seconds: self.0.st_mtime,
            nanos: self.0.st_mtime_nsec as u32,
            symlink,
        })
    }
}

/// Whether the owner could execute a regular file when `EntryInfo::fingerprint` described it.
pub(crate) fn recorded_owner_execute(fingerprint: &str) -> Option<bool> {
    let fields: Vec<_> = fingerprint.split(':').collect();
    let ["metadata-v1", "file", _, _, _, _, _, _, _, mode] = fields[..] else {
        return None;
    };
    Some(mode.parse::<u32>().ok()? & 0o100 != 0)
}

fn c_name(name: &OsStr) -> io::Result<CString> {
    Ok(CString::new(name.as_bytes())?)
}

pub(super) fn stat(parent: &File, name: &OsStr) -> io::Result<Option<EntryInfo>> {
    let name = c_name(name)?;
    let mut stat = std::mem::MaybeUninit::<libc::stat>::uninit();
    if unsafe {
        libc::fstatat(
            parent.as_raw_fd(),
            name.as_ptr(),
            stat.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } == 0
    {
        Ok(Some(EntryInfo(unsafe { stat.assume_init() })))
    } else {
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::NotFound {
            Ok(None)
        } else {
            Err(error)
        }
    }
}

pub(super) fn mkdir(parent: &File, name: &OsStr) -> io::Result<()> {
    let name = c_name(name)?;
    if unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), 0o755) } == 0 {
        Ok(())
    } else {
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::AlreadyExists {
            Ok(())
        } else {
            Err(error)
        }
    }
}

pub(super) fn directory(parent: &File, name: &OsStr, path: &Path) -> io::Result<File> {
    open_at(parent, name, libc::O_RDONLY | libc::O_DIRECTORY).map_err(|error| {
        at_error(
            path,
            format!("refusing unsafe hydration directory: {error}"),
        )
    })
}

pub(super) fn link_target(parent: &File, name: &OsStr) -> io::Result<OsString> {
    let name = c_name(name)?;
    let mut bytes = vec![0u8; 256];
    loop {
        #[cfg(test)]
        provenance_tests::LINK_READS.with(|count| count.set(count.get() + 1));
        let len = unsafe {
            libc::readlinkat(
                parent.as_raw_fd(),
                name.as_ptr(),
                bytes.as_mut_ptr().cast(),
                bytes.len(),
            )
        };
        if len < 0 {
            return Err(io::Error::last_os_error());
        }
        if (len as usize) < bytes.len() {
            bytes.truncate(len as usize);
            return Ok(OsString::from_vec(bytes));
        }
        bytes.resize(bytes.len() * 2, 0);
    }
}

pub(super) fn unlink(parent: &File, name: &OsStr, directory: bool) -> io::Result<()> {
    let name = c_name(name)?;
    if unsafe {
        libc::unlinkat(
            parent.as_raw_fd(),
            name.as_ptr(),
            if directory { libc::AT_REMOVEDIR } else { 0 },
        )
    } == 0
    {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

// New inputs publish only into a free name. Refreshing an existing input
// also requires its recorded bytes to match after the temporary is ready.
fn publish_file(
    parent: &File,
    temp: &OsStr,
    name: &OsStr,
    path: &Path,
    mode: FileCopy<'_>,
) -> io::Result<bool> {
    if let Some((expected, size)) = mode.refresh() {
        // Recheck after populating the temporary: a worker may have edited
        // the old file while the source was being copied.
        let current = regular_file(parent, name, path, libc::O_RDONLY)
            .ok()
            .and_then(|file| file_digest(file, size));
        if current.as_deref() != Some(expected) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                FOLLOW_UP_INPUT_CHANGED,
            ));
        }
    }
    if mode.replace() {
        let temp = c_name(temp)?;
        let name = c_name(name)?;
        if unsafe {
            libc::renameat(
                parent.as_raw_fd(),
                temp.as_ptr(),
                parent.as_raw_fd(),
                name.as_ptr(),
            )
        } != 0
        {
            return Err(at_error(path, io::Error::last_os_error()));
        }
        return Ok(true);
    }
    let temp = c_name(temp)?;
    let name_c = c_name(name)?;
    if unsafe {
        libc::linkat(
            parent.as_raw_fd(),
            temp.as_ptr(),
            parent.as_raw_fd(),
            name_c.as_ptr(),
            0,
        )
    } == 0
    {
        return Ok(true);
    }
    let error = io::Error::last_os_error();
    if error.kind() == io::ErrorKind::AlreadyExists
        && entry_kind(parent, name, path)? == Some(Kind::File)
    {
        Ok(false)
    } else {
        Err(at_error(path, error))
    }
}

fn publish_directory(parent: &File, temp: &OsStr, name: &OsStr) -> io::Result<()> {
    let temp = c_name(temp)?;
    let name = c_name(name)?;
    #[cfg(target_os = "linux")]
    let result = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            parent.as_raw_fd(),
            temp.as_ptr(),
            parent.as_raw_fd(),
            name.as_ptr(),
            libc::RENAME_NOREPLACE,
        )
    };
    #[cfg(target_os = "macos")]
    let result = unsafe {
        libc::renameatx_np(
            parent.as_raw_fd(),
            temp.as_ptr(),
            parent.as_raw_fd(),
            name.as_ptr(),
            libc::RENAME_EXCL,
        )
    };
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    return Err(io::Error::other(
        "atomic no-replace hydration rename is unavailable",
    ));
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if result == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

fn regular_file(parent: &File, name: &OsStr, path: &Path, flags: i32) -> io::Result<File> {
    // O_NONBLOCK prevents a swapped FIFO from hanging before fstat rejects it.
    let file =
        open_at(parent, name, flags | libc::O_NONBLOCK).map_err(|error| at_error(path, error))?;
    if !file.metadata()?.is_file() {
        return Err(at_error(path, "refusing non-regular hydration file"));
    }
    Ok(file)
}

#[cfg(target_os = "macos")]
fn macos_clone_file(input: &File, dst: &File, name: &OsStr) -> io::Result<bool> {
    // Darwin's <sys/clonefile.h> defines this flag; libc exposes the syscall
    // but does not currently expose its flag constants.
    const CLONE_NOFOLLOW: u32 = 0x0001;
    #[cfg(test)]
    if let Some(errno) = MACOS_CLONE_ERRNO.with(|error| error.take()) {
        return macos_clone_fallback(io::Error::from_raw_os_error(errno));
    }
    let name = c_name(name)?;
    // The source is already a no-follow regular-file descriptor, and the
    // clone creates a new name relative to the held destination directory.
    if unsafe {
        libc::fclonefileat(
            input.as_raw_fd(),
            dst.as_raw_fd(),
            name.as_ptr(),
            CLONE_NOFOLLOW,
        )
    } == 0
    {
        Ok(true)
    } else {
        macos_clone_fallback(io::Error::last_os_error())
    }
}

#[cfg(target_os = "macos")]
fn macos_clone_fallback(error: io::Error) -> io::Result<bool> {
    match error.raw_os_error() {
        Some(libc::ENOTSUP) | Some(libc::EXDEV) => Ok(false),
        // Disk, permission and collision errors must not silently turn a
        // failed clone into an expensive or unsafe byte-copy attempt.
        _ => Err(error),
    }
}

#[cfg(all(test, target_os = "macos"))]
thread_local! {
    pub(in crate::worktree) static MACOS_CLONE_ERRNO: std::cell::Cell<Option<i32>> = const { std::cell::Cell::new(None) };
}

pub(in crate::worktree) fn copy_file(
    src: &File,
    name: &OsStr,
    source: &Path,
    dst: &File,
    destination_name: &OsStr,
    destination: &Path,
    strategy: HydrationStrategy,
    mode: FileCopy<'_>,
) -> io::Result<bool> {
    let mut input = read_file(src, name, source)?;
    mode.check_input_size(&input)?;
    match entry_kind(dst, destination_name, destination)? {
        Some(Kind::File) if !mode.replace() => return Ok(false),
        Some(Kind::File) => {}
        Some(_) => {
            return Err(at_error(
                destination,
                "refusing non-regular merge destination",
            ));
        }
        None => {}
    }
    let temp = temp_name(destination_name);
    #[cfg(target_os = "macos")]
    let cloned = strategy == HydrationStrategy::CopyOnWrite
        && macos_clone_file(&input, dst, &temp)
            .map_err(|error| at_error(destination, format!("clone hydration file: {error}")))?;
    #[cfg(target_os = "linux")]
    let mut cloned = false;
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    let cloned = false;
    #[cfg(target_os = "macos")]
    let output_flags = if cloned {
        // A clone inherits its source mode, which may be read-only. No byte
        // writes are needed; metadata can be preserved through a read fd.
        libc::O_RDONLY
    } else {
        libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL
    };
    #[cfg(not(target_os = "macos"))]
    let output_flags = libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL;
    let mut output = regular_file(dst, &temp, &destination.with_file_name(&temp), output_flags)
        .map_err(|error| {
            #[cfg(target_os = "macos")]
            if cloned {
                let _ = unlink(dst, &temp, false);
            }
            error
        })?;
    let result = (|| {
        #[cfg(target_os = "linux")]
        if strategy == HydrationStrategy::CopyOnWrite {
            // Linux copy-on-write cloning uses open file descriptors.
            cloned = unsafe {
                libc::ioctl(
                    output.as_raw_fd(),
                    0x40049409 as libc::c_ulong,
                    input.as_raw_fd(),
                )
            } == 0;
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let _ = strategy;
        let bytes = if cloned {
            let size = output.metadata()?.len();
            mode.check_size(size)?;
            size
        } else {
            #[cfg(test)]
            HYDRATION_PLAIN_FILE_COPIES.with(|count| *count.borrow_mut() += 1);
            mode.copy_bytes(&mut input, &mut output)?
        };
        output.set_permissions(std::fs::Permissions::from_mode(input.metadata()?.mode()))?;
        crate::tracked_io::credit(
            crate::tracked_io::hydration_domain(destination),
            "",
            bytes,
            0,
        );
        publish_file(dst, &temp, destination_name, destination, mode)
    })();
    let cleanup = if mode.replace() && result.is_ok() {
        Ok(())
    } else {
        unlink(dst, &temp, false)
    };
    result
        .and_then(|copied| cleanup.map(|()| copied))
        .map_err(|error| file_copy_error(destination, error))
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::*;

    #[test]
    fn hydration_macos_clone_keeps_colliding_temporary_symlinks() {
        let (_scratch, scratch) = canonical_hydration_scratch("hydration-clone-collision");
        let source = scratch.join("source");
        let outside = scratch.join("outside");
        let temp = scratch.join("occupied");
        std::fs::write(&source, b"source bytes").unwrap();
        std::fs::write(&outside, b"protected bytes").unwrap();
        std::os::unix::fs::symlink(&outside, &temp).unwrap();
        let root = Root::open(&scratch).unwrap();
        let (src, source_name) = root.parent(&source, false).unwrap();
        let input = regular_file(&src, &source_name, &source, libc::O_RDONLY).unwrap();
        let (dst, temp_name) = root.parent(&temp, false).unwrap();
        let error = macos_clone_file(&input, &dst, &temp_name).unwrap_err();
        assert_eq!(error.raw_os_error(), Some(libc::EEXIST));
        assert_eq!(std::fs::read_link(&temp).unwrap(), outside);
        assert_eq!(
            std::fs::read(scratch.join("outside")).unwrap(),
            b"protected bytes"
        );
    }
}
