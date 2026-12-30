use super::{unwanted_name, AbsoluteLink};
use std::ffi::{CStr, CString, OsStr};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

// On macOS, std's DirEntry::metadata resolves a full path. Keep each directory open so the
// kernel resolves only a single name for each stat and for each child directory opened.
pub(super) fn clean_tree_walk(
    path: &Path,
    payload: &mut Option<u64>,
    links: &mut AbsoluteLink<'_>,
) -> Result<bool, String> {
    if unwanted_name(path) || super::super::super::hydration_context::excluded_directory(path) {
        return Ok(false);
    }
    let c_path = CString::new(path.as_os_str().as_bytes()).map_err(|e| e.to_string())?;
    let mut dir = Directory::open(libc::AT_FDCWD, &c_path).map_err(|e| e.to_string())?;
    dir.walk(path, payload, links).map_err(|e| e.to_string())
}

struct Directory(*mut libc::DIR);

impl Directory {
    fn open(parent: libc::c_int, name: &CStr) -> io::Result<Self> {
        // SAFETY: parent is an open directory or AT_FDCWD; name is a live C string.
        let fd = unsafe {
            libc::openat(
                parent,
                name.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: fd is exclusively owned and fdopendir takes ownership on success.
        let stream = unsafe { libc::fdopendir(fd) };
        if stream.is_null() {
            let error = io::Error::last_os_error();
            // SAFETY: fdopendir did not take ownership.
            unsafe { libc::close(fd) };
            return Err(error);
        }
        Ok(Self(stream))
    }

    fn walk(
        &mut self,
        path: &Path,
        payload: &mut Option<u64>,
        links: &mut AbsoluteLink<'_>,
    ) -> io::Result<bool> {
        // SAFETY: this stream is open and owns its descriptor throughout this walk.
        let fd = unsafe { libc::dirfd(self.0) };
        loop {
            // SAFETY: readdir returns a pointer valid until this stream advances. The caller
            // owns the stream; recursion uses a different stream. errno is thread-local.
            let (entry, name) = unsafe {
                let errno = libc::__error();
                *errno = 0;
                let entry = libc::readdir(self.0);
                if entry.is_null() {
                    return if *errno == 0 {
                        Ok(true)
                    } else {
                        Err(io::Error::last_os_error())
                    };
                }
                ((*entry).d_type, CStr::from_ptr((*entry).d_name.as_ptr()))
            };
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            if unwanted_name(Path::new(OsStr::from_bytes(name.to_bytes()))) {
                return Ok(false);
            }
            let unknown = if entry == libc::DT_UNKNOWN {
                Some(stat_at(fd, name)?)
            } else {
                None
            };
            let kind = unknown.as_ref().map(|stat| stat.st_mode & libc::S_IFMT);
            if entry == libc::DT_DIR || kind == Some(libc::S_IFDIR) {
                let mut child = Self::open(fd, name)?;
                // Check this before walking the contents, as for the root.
                let child_path = links
                    .is_some()
                    .then(|| path.join(OsStr::from_bytes(name.to_bytes())));
                if child.has_git_entry()
                    || !child.walk(child_path.as_deref().unwrap_or(path), payload, links)?
                {
                    return Ok(false);
                }
            } else if entry == libc::DT_LNK || kind == Some(libc::S_IFLNK) {
                if let Some(link) = links.as_deref_mut() {
                    // A stored Darwin symlink target is at most PATH_MAX bytes.
                    let mut target = [0u8; libc::PATH_MAX as usize + 1];
                    // SAFETY: fd and name are live and target is a writable buffer.
                    let len = unsafe {
                        libc::readlinkat(
                            fd,
                            name.as_ptr(),
                            target.as_mut_ptr().cast(),
                            target.len(),
                        )
                    };
                    let len = usize::try_from(len).map_err(|_| io::Error::last_os_error())?;
                    if len == target.len() {
                        return Err(io::Error::other("package link target was truncated"));
                    }
                    if target[0] == b'/' {
                        link(
                            &path.join(OsStr::from_bytes(name.to_bytes())),
                            Path::new(OsStr::from_bytes(&target[..len])),
                            false,
                        )
                        .map_err(io::Error::other)?;
                    }
                }
            } else if entry == libc::DT_REG || kind == Some(libc::S_IFREG) {
                if let Some(bytes) = payload {
                    // A file that disappears during accounting contributes no bytes.
                    if let Some(stat) = unknown.or_else(|| stat_at(fd, name).ok()) {
                        if stat.st_mode & libc::S_IFMT == libc::S_IFREG {
                            *bytes = bytes.saturating_add(stat.st_size as u64);
                        }
                    }
                }
            }
        }
    }

    fn has_git_entry(&self) -> bool {
        // SAFETY: this stream is open and owns its descriptor.
        let fd = unsafe { libc::dirfd(self.0) };
        stat_at(fd, c".git").is_ok()
    }
}

impl Drop for Directory {
    fn drop(&mut self) {
        // SAFETY: the stream is exclusively owned and closed exactly once.
        unsafe { libc::closedir(self.0) };
    }
}

fn stat_at(dir: libc::c_int, name: &CStr) -> io::Result<libc::stat> {
    let mut stat = std::mem::MaybeUninit::uninit();
    // SAFETY: the directory is open, name is a live C string, and stat is writable.
    if unsafe {
        libc::fstatat(
            dir,
            name.as_ptr(),
            stat.as_mut_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    } != 0
    {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: fstatat reported success and initialized the stat buffer.
    Ok(unsafe { stat.assume_init() })
}
