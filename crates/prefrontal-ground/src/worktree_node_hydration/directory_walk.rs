use super::{tree_stamp, unwanted_name, Walk};
use std::ffi::{CStr, CString, OsStr};
use std::io;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

// On macOS, std's DirEntry::metadata resolves a full path. Keep each directory open so the
// kernel resolves only a single name for each stat and for each child directory opened.
pub(super) fn clean_tree_walk(
    root: &Path,
    path: &Path,
    payload: &mut u64,
    walk: &mut Walk<'_>,
) -> Result<bool, String> {
    if unwanted_name(path) || super::super::super::hydration_context::excluded_directory(path) {
        return Ok(false);
    }
    let c_path = CString::new(path.as_os_str().as_bytes()).map_err(|e| e.to_string())?;
    let mut dir = Directory::open(libc::AT_FDCWD, &c_path).map_err(|e| e.to_string())?;
    dir.walk(root, path, payload, walk)
        .map_err(|e| e.to_string())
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
        root: &Path,
        path: &Path,
        payload: &mut u64,
        walk: &mut Walk<'_>,
    ) -> io::Result<bool> {
        // SAFETY: this stream is open and owns its descriptor throughout this walk.
        let fd = unsafe { libc::dirfd(self.0) };
        let mut entries = Vec::new();
        loop {
            // SAFETY: readdir returns a pointer valid until this stream advances. The caller
            // owns the stream; recursion uses a different stream. errno is thread-local.
            let (entry, name) = unsafe {
                let errno = libc::__error();
                *errno = 0;
                let entry = libc::readdir(self.0);
                if entry.is_null() {
                    if *errno == 0 {
                        break;
                    }
                    return Err(io::Error::last_os_error());
                }
                ((*entry).d_type, CStr::from_ptr((*entry).d_name.as_ptr()))
            };
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            if unwanted_name(Path::new(OsStr::from_bytes(name.to_bytes()))) {
                return Ok(false);
            }
            entries.push((name.to_owned(), entry));
        }
        entries.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        for (name, entry) in entries {
            let name = name.as_c_str();
            let stat = if walk.stamp.is_some() || matches!(entry, libc::DT_UNKNOWN | libc::DT_REG) {
                Some(stat_at(fd, name)?)
            } else {
                None
            };
            let kind = match stat.as_ref().map(|stat| stat.st_mode & libc::S_IFMT) {
                Some(libc::S_IFDIR) => b'd',
                Some(libc::S_IFLNK) => b'l',
                Some(libc::S_IFREG) => b'f',
                Some(_) => b'o',
                None if entry == libc::DT_DIR => b'd',
                None if entry == libc::DT_LNK => b'l',
                None => b'o',
            };
            let child_path = path.join(OsStr::from_bytes(name.to_bytes()));
            let mut target = [0u8; libc::PATH_MAX as usize + 1];
            let target = if kind == b'l' && (walk.stamp.is_some() || walk.links.is_some()) {
                Some(read_link(fd, name, &mut target)?)
            } else {
                None
            };
            if let (Some(link), Some(target)) = (walk.links.as_deref_mut(), target) {
                if target.is_absolute() {
                    link(&child_path, target, false).map_err(io::Error::other)?;
                }
            }
            if let (Some(stamp), Some(stat)) = (walk.stamp.as_deref_mut(), stat.as_ref()) {
                let ns = i128::from(stat.st_mtime) * 1_000_000_000 + i128::from(stat.st_mtime_nsec);
                stamp(
                    child_path.strip_prefix(root).unwrap(),
                    tree_stamp::metadata_digest(kind, stat.st_size as u64, ns, target),
                )?;
            }
            if kind == b'd' {
                let mut child = Self::open(fd, name)?;
                if child.has_git_entry() || !child.walk(root, &child_path, payload, walk)? {
                    return Ok(false);
                }
            }
            if kind == b'f' {
                *payload = payload.saturating_add(stat.unwrap().st_size as u64);
            }
        }
        Ok(true)
    }

    fn has_git_entry(&self) -> bool {
        // SAFETY: this stream is open and owns its descriptor.
        let fd = unsafe { libc::dirfd(self.0) };
        stat_at(fd, c".git").is_ok()
    }
}

fn read_link<'a>(fd: libc::c_int, name: &CStr, target: &'a mut [u8]) -> io::Result<&'a Path> {
    // SAFETY: fd and name are live and target is a writable buffer.
    let len =
        unsafe { libc::readlinkat(fd, name.as_ptr(), target.as_mut_ptr().cast(), target.len()) };
    let len = usize::try_from(len).map_err(|_| io::Error::last_os_error())?;
    if len == target.len() {
        return Err(io::Error::other("package link target was truncated"));
    }
    Ok(Path::new(OsStr::from_bytes(&target[..len])))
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
