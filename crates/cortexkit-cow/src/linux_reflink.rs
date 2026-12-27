//! Linux FICLONE-based copy-on-write tree materialisation.
//!
//! This backend recursively builds a writable directory tree at `merged` from
//! `lower`. Directories and symlinks are recreated, while regular files are
//! cloned with the Linux `FICLONE` ioctl so filesystems such as btrfs, XFS,
//! OCFS2, and bcachefs can share extents until either side is modified. There
//! is no mount or kernel state to undo, so [`stop`](IsolationBackend::stop) is
//! a recursive remove.

use std::path::Path;

#[cfg(not(target_os = "linux"))]
use crate::IsoError;
use crate::{BackendKind, IsoResult, IsolationBackend, ProbeResult};

#[cfg(target_os = "linux")]
pub(crate) use imp::clone_extents;

pub struct LinuxReflinkBackend;

pub fn backend() -> &'static dyn IsolationBackend {
    &LinuxReflinkBackend
}

impl IsolationBackend for LinuxReflinkBackend {
    fn kind(&self) -> BackendKind {
        BackendKind::LinuxReflink
    }

    fn probe(&self) -> ProbeResult {
        #[cfg(target_os = "linux")]
        {
            ProbeResult::available()
        }
        #[cfg(not(target_os = "linux"))]
        {
            ProbeResult::unavailable("Linux FICLONE reflink isolation is only available on Linux")
        }
    }

    fn start(&self, lower: &Path, merged: &Path) -> IsoResult<()> {
        #[cfg(target_os = "linux")]
        {
            imp::start(lower, merged)
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (lower, merged);
            Err(IsoError::unavailable(
                "Linux FICLONE reflink isolation is only available on Linux",
            ))
        }
    }

    fn stop(&self, merged: &Path) -> IsoResult<()> {
        #[cfg(target_os = "linux")]
        {
            imp::stop(merged)
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = merged;
            Ok(())
        }
    }
}

#[cfg(target_os = "linux")]
mod imp {
    use std::{
        ffi::CString,
        fs::{self, File, OpenOptions},
        os::{
            fd::AsRawFd,
            unix::{
                ffi::OsStrExt,
                fs::{MetadataExt, PermissionsExt},
            },
        },
        path::Path,
    };

    use crate::{IsoError, IsoResult};

    const FICLONE: libc::c_ulong = 0x4004_9409;

    pub fn start(lower: &Path, merged: &Path) -> IsoResult<()> {
        let lower = crate::canonical_existing_dir(lower, "reflink")?;
        prepare_destination(merged)?;

        if let Err(error) = recursive_reflink(&lower, merged) {
            return match cleanup_partial_tree(merged) {
                Ok(()) => Err(error),
                Err(cleanup_error) => Err(IsoError::other(format!(
                    "{error}; cleanup of partial reflink tree {} also failed: {cleanup_error}",
                    merged.display()
                ))),
            };
        }
        Ok(())
    }

    pub fn stop(merged: &Path) -> IsoResult<()> {
        match fs::remove_dir_all(merged) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(err) => Err(IsoError::other(format!(
                "unable to remove reflink tree {}: {err}",
                merged.display()
            ))),
        }
    }

    fn prepare_destination(merged: &Path) -> IsoResult<()> {
        if let Some(parent) = merged.parent() {
            fs::create_dir_all(parent).map_err(|err| {
                IsoError::other(format!("create parent of {}: {err}", merged.display()))
            })?;
        }
        match fs::symlink_metadata(merged) {
            Ok(meta) if meta.is_dir() => fs::remove_dir_all(merged).map_err(|err| {
                IsoError::other(format!(
                    "unable to clear {} before reflink clone: {err}",
                    merged.display()
                ))
            })?,
            Ok(_) => fs::remove_file(merged).map_err(|err| {
                IsoError::other(format!(
                    "unable to clear {} before reflink clone: {err}",
                    merged.display()
                ))
            })?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(IsoError::other(format!(
                    "unable to inspect {} before reflink clone: {err}",
                    merged.display()
                )));
            }
        }
        Ok(())
    }

    fn cleanup_partial_tree(root: &Path) -> std::io::Result<()> {
        let permission_error = make_directories_writable(root).err();
        match fs::remove_dir_all(root) {
            Ok(()) => Ok(()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(remove_error) => match permission_error {
                Some(permission_error) => Err(std::io::Error::new(
                    remove_error.kind(),
                    format!(
                        "could not make partial directories writable ({permission_error}); removal also failed ({remove_error})"
                    ),
                )),
                None => Err(remove_error),
            },
        }
    }

    fn make_directories_writable(root: &Path) -> std::io::Result<()> {
        let metadata = fs::symlink_metadata(root)?;
        if !metadata.is_dir() {
            return Ok(());
        }

        let mut first_error = None;
        make_owner_accessible(root, &metadata, &mut first_error);
        let entries = match fs::read_dir(root) {
            Ok(entries) => entries,
            Err(err) => return Err(first_error.unwrap_or(err)),
        };

        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(err) => {
                    first_error.get_or_insert(err);
                    continue;
                }
            };
            let path = entry.path();
            let metadata = match fs::symlink_metadata(&path) {
                Ok(metadata) => metadata,
                Err(err) => {
                    first_error.get_or_insert(err);
                    continue;
                }
            };
            if metadata.is_dir() {
                if let Err(err) = make_directories_writable(&path) {
                    first_error.get_or_insert(err);
                }
            }
        }

        first_error.map_or(Ok(()), Err)
    }

    fn make_owner_accessible(
        path: &Path,
        metadata: &fs::Metadata,
        first_error: &mut Option<std::io::Error>,
    ) {
        let mode = metadata.permissions().mode();
        if mode & 0o700 != 0o700 {
            if let Err(err) = fs::set_permissions(path, fs::Permissions::from_mode(mode | 0o700)) {
                first_error.get_or_insert(err);
            }
        }
    }

    fn recursive_reflink(src: &Path, dst: &Path) -> IsoResult<()> {
        let meta = fs::symlink_metadata(src)
            .map_err(|err| IsoError::other(format!("symlink_metadata {}: {err}", src.display())))?;
        fs::create_dir(dst)
            .map_err(|err| IsoError::other(format!("create {}: {err}", dst.display())))?;

        let entries = fs::read_dir(src)
            .map_err(|err| IsoError::other(format!("read_dir {}: {err}", src.display())))?;
        for entry in entries {
            let entry = entry
                .map_err(|err| IsoError::other(format!("dir entry in {}: {err}", src.display())))?;
            let file_type = entry.file_type().map_err(|err| {
                IsoError::other(format!("file_type {}: {err}", entry.path().display()))
            })?;
            let src_path = entry.path();
            let dst_path = dst.join(entry.file_name());
            if file_type.is_symlink() {
                clone_symlink(&src_path, &dst_path)?;
            } else if file_type.is_dir() {
                recursive_reflink(&src_path, &dst_path)?;
            } else if file_type.is_file() {
                clone_file(&src_path, &dst_path)?;
            } else {
                return Err(IsoError::other(format!(
                    "unsupported file type in reflink source: {}",
                    src_path.display()
                )));
            }
        }

        preserve_permissions(dst, &meta)?;
        let _ = set_times_nofollow(dst, &meta);
        Ok(())
    }

    fn clone_symlink(src: &Path, dst: &Path) -> IsoResult<()> {
        let target = fs::read_link(src)
            .map_err(|err| IsoError::other(format!("read_link {}: {err}", src.display())))?;
        std::os::unix::fs::symlink(target, dst)
            .map_err(|err| IsoError::other(format!("symlink {}: {err}", dst.display())))?;
        if let Ok(meta) = fs::symlink_metadata(src) {
            let _ = set_times_nofollow(dst, &meta);
        }
        Ok(())
    }

    fn clone_file(src: &Path, dst: &Path) -> IsoResult<()> {
        let meta = fs::symlink_metadata(src)
            .map_err(|err| IsoError::other(format!("symlink_metadata {}: {err}", src.display())))?;
        let src_file = File::open(src)
            .map_err(|err| IsoError::other(format!("open {}: {err}", src.display())))?;
        let dst_file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(dst)
            .map_err(|err| IsoError::other(format!("create {}: {err}", dst.display())))?;

        if let Err(err) = clone_extents(&src_file, &dst_file) {
            let _ = fs::remove_file(dst);
            return Err(map_clone_error(src, dst, err));
        }

        preserve_permissions(dst, &meta)?;
        let _ = set_times_nofollow(dst, &meta);
        Ok(())
    }

    pub(crate) fn clone_extents(src: &File, dst: &File) -> std::io::Result<()> {
        // SAFETY: both descriptors stay valid for the call, which does not retain them.
        let rc = unsafe { libc::ioctl(dst.as_raw_fd(), FICLONE, src.as_raw_fd()) };
        if rc == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }

    fn map_clone_error(src: &Path, dst: &Path, err: std::io::Error) -> IsoError {
        if matches!(
            err.raw_os_error(),
            Some(code)
                if matches!(
                    code,
                    libc::EXDEV | libc::EOPNOTSUPP | libc::ENOTTY | libc::EINVAL | libc::ENOSYS
                )
        ) {
            return IsoError::unavailable(format!(
                "FICLONE unsupported for {} -> {}: {err}",
                src.display(),
                dst.display()
            ));
        }
        IsoError::other(format!(
            "FICLONE {} -> {}: {err}",
            src.display(),
            dst.display()
        ))
    }

    fn preserve_permissions(path: &Path, meta: &fs::Metadata) -> IsoResult<()> {
        let mode = meta.permissions().mode();
        fs::set_permissions(path, fs::Permissions::from_mode(mode))
            .map_err(|err| IsoError::other(format!("set permissions on {}: {err}", path.display())))
    }

    fn set_times_nofollow(path: &Path, meta: &fs::Metadata) -> std::io::Result<()> {
        let times = [
            libc::timespec {
                tv_sec: meta.atime() as libc::time_t,
                tv_nsec: meta.atime_nsec() as libc::c_long,
            },
            libc::timespec {
                tv_sec: meta.mtime() as libc::time_t,
                tv_nsec: meta.mtime_nsec() as libc::c_long,
            },
        ];
        let c_path = CString::new(path.as_os_str().as_bytes())?;
        // SAFETY: `c_path` and `times` live until the syscall returns; the
        // kernel does not retain either pointer. AT_SYMLINK_NOFOLLOW preserves
        // symlink timestamps instead of mutating the link target.
        let rc = unsafe {
            libc::utimensat(
                libc::AT_FDCWD,
                c_path.as_ptr(),
                times.as_ptr(),
                libc::AT_SYMLINK_NOFOLLOW,
            )
        };
        if rc == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
    }

    #[cfg(test)]
    mod tests {
        use std::{
            fs,
            os::unix::{
                fs::{FileTypeExt, PermissionsExt},
                net::UnixListener,
            },
        };

        use super::*;

        // Linux-only: reflink cleanup must restore Unix owner permission bits.
        #[test]
        fn cleanup_makes_read_only_partial_directories_writable() {
            let scratch = prefrontal_test_support::ScratchDir::new("cow-cleanup");
            let partial = scratch.path().join("partial");
            let nested = partial.join("read-only");
            fs::create_dir_all(&nested).unwrap();
            std::os::unix::fs::symlink("missing-target", nested.join("link")).unwrap();
            fs::set_permissions(&nested, fs::Permissions::from_mode(0o555)).unwrap();
            fs::set_permissions(&partial, fs::Permissions::from_mode(0o555)).unwrap();

            make_directories_writable(&partial).unwrap();

            let was_repaired = [&partial, &nested]
                .map(|path| fs::metadata(path).unwrap().permissions().mode() & 0o700 == 0o700);
            for path in [&nested, &partial] {
                let mode = fs::metadata(path).unwrap().permissions().mode();
                fs::set_permissions(path, fs::Permissions::from_mode(mode | 0o700)).unwrap();
            }
            assert!(
                was_repaired.into_iter().all(|repaired| repaired),
                "cleanup must restore owner access on read-only directories"
            );
        }

        // Linux-only: the reflink walk must reject Unix socket entries after
        // visiting directories with read-only Unix modes.
        #[test]
        fn failed_clone_reports_unsupported_source_types() {
            let scratch = prefrontal_test_support::ScratchDir::new("cow");
            let lower = scratch.path().join("lower");
            let merged = scratch.path().join("merged");
            fs::create_dir(&lower).unwrap();
            let mut listeners = Vec::new();
            let nested_dirs = (0..16)
                .map(|index| lower.join(format!("d{index}")))
                .collect::<Vec<_>>();
            for nested in &nested_dirs {
                fs::create_dir(nested).unwrap();
                std::os::unix::fs::symlink("missing-target", nested.join("link")).unwrap();
            }
            for index in 0..16 {
                listeners.push(UnixListener::bind(lower.join(format!("s{index}"))).unwrap());
            }
            for nested in &nested_dirs {
                fs::set_permissions(nested, fs::Permissions::from_mode(0o555)).unwrap();
            }

            let entries = fs::read_dir(&lower)
                .unwrap()
                .map(|entry| entry.unwrap())
                .collect::<Vec<_>>();
            let first_socket = entries
                .iter()
                .position(|entry| entry.file_type().unwrap().is_socket())
                .expect("fixture contains a socket");
            let read_only_dir_precedes_failure = entries[..first_socket]
                .iter()
                .any(|entry| entry.file_type().unwrap().is_dir());
            if !read_only_dir_precedes_failure {
                for nested in &nested_dirs {
                    fs::set_permissions(nested, fs::Permissions::from_mode(0o755)).unwrap();
                }
                panic!("fixture must visit a read-only directory before the failing socket");
            }

            let error = start(&lower, &merged).unwrap_err();
            if merged.exists() {
                for entry in fs::read_dir(&merged).unwrap() {
                    let path = entry.unwrap().path();
                    if path.is_dir() {
                        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
                    }
                }
                fs::set_permissions(&merged, fs::Permissions::from_mode(0o755)).unwrap();
                fs::remove_dir_all(&merged).unwrap();
            }
            for nested in &nested_dirs {
                fs::set_permissions(nested, fs::Permissions::from_mode(0o755)).unwrap();
            }
            drop(listeners);

            assert!(error.to_string().contains("unsupported file type"));
        }
    }
}
