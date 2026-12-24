//! Read-only Darwin process paths. No subprocess, descriptor sweep, or filesystem walk.
//! A process can exit or become inaccessible between samples; those paths are unknown.

#[cfg(any(test, feature = "test-support"))]
use std::ffi::CString;
use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
#[cfg(any(test, feature = "test-support"))]
use std::path::Path;
use std::path::PathBuf;

// Darwin's sys/proc_info.h ABI: vnode_info is 152 bytes (vinfo_stat + type/pad/fsid),
// proc_fileinfo is 24 bytes. Keep the opaque fields aligned like their uint64_t members.
#[repr(C)]
struct VnodePath {
    info: [u64; 19],
    path: [u8; 1024],
}

#[repr(C)]
struct CwdInfo {
    cwd: VnodePath,
    root: VnodePath,
}

#[repr(C)]
struct FdInfo {
    file: [u64; 3],
    vnode: VnodePath,
}

#[link(name = "proc")]
extern "C" {
    fn proc_pidinfo(pid: i32, flavor: i32, arg: u64, buffer: *mut libc::c_void, size: i32) -> i32;
    fn proc_pidfdinfo(pid: i32, fd: i32, flavor: i32, buffer: *mut libc::c_void, size: i32) -> i32;
    #[cfg(any(test, feature = "test-support"))]
    fn proc_listpidspath(
        kind: u32,
        info: u32,
        path: *const libc::c_char,
        flags: u32,
        buffer: *mut libc::c_void,
        size: i32,
    ) -> i32;
}

fn path(bytes: &[u8]) -> Option<PathBuf> {
    let end = bytes.iter().position(|byte| *byte == 0)?;
    (end > 0).then(|| PathBuf::from(OsStr::from_bytes(&bytes[..end])))
}

pub(crate) fn cwd(pid: u32) -> Option<PathBuf> {
    let pid = i32::try_from(pid).ok()?;
    // SAFETY: these ABI records contain only integers/bytes, for which zero is valid.
    // The kernel writes at most the supplied size; only an exact-sized result is read.
    let mut info: CwdInfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<CwdInfo>() as i32;
    let read = unsafe { proc_pidinfo(pid, 9, 0, (&mut info as *mut CwdInfo).cast(), size) };
    (read == size).then(|| path(&info.cwd.path)).flatten()
}

pub fn fd_path(pid: u32, fd: i32) -> Option<PathBuf> {
    let pid = i32::try_from(pid).ok()?;
    // SAFETY: initialized, correctly aligned Darwin vnode_fdinfowithpath record.
    // PROC_PIDFDVNODEPATHINFO rejects pipes/sockets; it cannot fabricate a file path.
    let mut info: FdInfo = unsafe { std::mem::zeroed() };
    let size = std::mem::size_of::<FdInfo>() as i32;
    let read = unsafe { proc_pidfdinfo(pid, fd, 2, (&mut info as *mut FdInfo).cast(), size) };
    (read == size).then(|| path(&info.vnode.path)).flatten()
}

/// Processes referencing this exact lock file. The kernel supplies identities without
/// opening every process's descriptors. Empty lock files cannot supply owner/waiter PIDs.
#[cfg(any(test, feature = "test-support"))]
pub fn file_pids(file: &Path) -> Option<Vec<u32>> {
    let file = CString::new(file.as_os_str().as_bytes()).ok()?;
    // Size discovery races process creation. Retry with headroom, refusing a truncated list.
    let mut capacity = 1024;
    for _ in 0..4 {
        let mut pids = vec![0_i32; capacity];
        let size = (pids.len() * std::mem::size_of::<i32>()) as i32;
        // SAFETY: nul-terminated path and an initialized writable pid array of `size` bytes.
        let read =
            unsafe { proc_listpidspath(1, 0, file.as_ptr(), 0, pids.as_mut_ptr().cast(), size) };
        if read < 0 {
            return None;
        }
        if read < size {
            pids.truncate(read as usize / std::mem::size_of::<i32>());
            return Some(
                pids.into_iter()
                    .filter_map(|pid| u32::try_from(pid).ok())
                    .filter(|pid| *pid > 0)
                    .collect(),
            );
        }
        capacity *= 2;
    }
    None
}

/// Vnode descriptors of a known compiler supervisor, not a whole-machine file scan.
pub fn fd_paths(pid: u32) -> Option<Vec<PathBuf>> {
    #[repr(C)]
    #[derive(Clone, Copy)]
    struct Descriptor {
        fd: i32,
        kind: u32,
    }
    let pid_i32 = i32::try_from(pid).ok()?;
    let mut capacity = 32;
    for _ in 0..8 {
        let mut fds = vec![Descriptor { fd: 0, kind: 0 }; capacity];
        let size = (fds.len() * std::mem::size_of::<Descriptor>()) as i32;
        // SAFETY: initialized Darwin proc_fdinfo array, with its exact writable byte size.
        let read = unsafe { proc_pidinfo(pid_i32, 1, 0, fds.as_mut_ptr().cast(), size) };
        if read <= 0 {
            return if read == 0
                || std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)
            {
                Some(Vec::new())
            } else {
                None
            };
        }
        if read < size {
            fds.truncate(read as usize / std::mem::size_of::<Descriptor>());
            return Some(
                fds.into_iter()
                    .filter(|fd| fd.kind == 1)
                    .filter_map(|fd| fd_path(pid, fd.fd))
                    .collect(),
            );
        }
        capacity *= 2;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_paths_match_self_and_reject_dead_pids_and_pipes() {
        assert_eq!(std::mem::size_of::<CwdInfo>(), 2352);
        assert_eq!(std::mem::size_of::<FdInfo>(), 1200);
        assert_eq!(cwd(std::process::id()), std::env::current_dir().ok());
        assert!(cwd(u32::MAX).is_none());
        assert!(fd_path(u32::MAX, 1).is_none());
        use std::os::fd::AsRawFd;
        let scratch = prefrontal_test_support::ScratchDir::new("native-process-fd");
        let file = std::fs::File::create(scratch.path().join("output")).unwrap();
        let expected = scratch.path().join("output").canonicalize().unwrap();
        assert_eq!(
            fd_path(std::process::id(), file.as_raw_fd()),
            Some(expected.clone())
        );
        assert!(file_pids(&expected).unwrap().contains(&std::process::id()));
        assert!(fd_paths(std::process::id()).unwrap().contains(&expected));
        let (socket, _) = std::os::unix::net::UnixStream::pair().unwrap();
        assert!(fd_path(std::process::id(), socket.as_raw_fd()).is_none());
    }
}
