//! Retarget absolute links while a taken set is still private to hydration.
use super::Set;
use std::fs;
use std::io;
use std::path::{Component, Path, PathBuf};

pub(super) struct LinkRewrite {
    relative_link: PathBuf,
    new_target: PathBuf,
    directory: bool,
}

/// A former checkout (and its package paths) may no longer exist. Resolve the existing ancestors
/// to the same spelling used for the old checkout root, then append only normal path components.
fn canonical_target(target: &Path) -> Option<PathBuf> {
    if !target.is_absolute()
        || target
            .components()
            .any(|part| matches!(part, Component::ParentDir))
    {
        return None;
    }
    for ancestor in target.ancestors() {
        match ancestor.canonicalize() {
            Ok(canonical) => {
                let suffix = target.strip_prefix(ancestor).ok()?;
                if suffix
                    .components()
                    .all(|part| matches!(part, Component::Normal(_)))
                {
                    return Some(canonical.join(suffix));
                }
                return None;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => return None,
        }
    }
    None
}

impl LinkRewrite {
    pub(super) fn plan(
        set: &Set,
        destination: &Path,
        link: &Path,
        target: &Path,
        directory: bool,
    ) -> Result<Self, String> {
        let invalid = || {
            format!(
                "absolute package link {} has no relocatable target",
                link.display()
            )
        };
        let target = canonical_target(target).ok_or_else(invalid)?;
        let relative = target
            .strip_prefix(&set.receipt.installed_at)
            .map_err(|_| invalid())?;
        let in_packages = set
            .receipt
            .install
            .directories
            .iter()
            .any(|dir| relative.starts_with(&dir.path));
        if in_packages {
            // The target may be a link in its own right. Don't follow it here: that link
            // is checked on its own during the same traversal.
            fs::symlink_metadata(set.path.join(relative)).map_err(|_| invalid())?;
        } else if !destination
            .join(relative)
            .canonicalize()
            .is_ok_and(|new| new.starts_with(destination) && new.is_dir())
        {
            return Err(invalid());
        }
        Ok(Self {
            relative_link: link
                .strip_prefix(&set.path)
                .map_err(|_| invalid())?
                .to_path_buf(),
            new_target: destination.join(relative),
            directory,
        })
    }

    pub(super) fn apply(self, stage: &Path) -> io::Result<()> {
        let link = stage.join(self.relative_link);
        #[cfg(unix)]
        {
            let _ = self.directory;
            fs::remove_file(&link)?;
            std::os::unix::fs::symlink(self.new_target, link)
        }
        #[cfg(windows)]
        if self.directory {
            fs::remove_dir(&link)?;
            junction(&link, &self.new_target)
        } else {
            fs::remove_file(&link)?;
            std::os::windows::fs::symlink_file(self.new_target, link)
        }
    }
}

/// A Windows package manager can create junctions without the symlink privilege. Recreate
/// directory links the same way, without shell parsing or a subprocess per package.
#[cfg(windows)]
fn junction(link: &Path, target: &Path) -> io::Result<()> {
    use std::os::windows::{ffi::OsStrExt, fs::OpenOptionsExt, io::AsRawHandle};
    use windows_sys::Win32::{
        Storage::FileSystem::{FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT},
        System::{
            Ioctl::FSCTL_SET_REPARSE_POINT, SystemServices::IO_REPARSE_TAG_MOUNT_POINT,
            IO::DeviceIoControl,
        },
    };

    let target: Vec<_> = target.as_os_str().encode_wide().collect();
    let suffix = target
        .strip_prefix(&[92, 92, 63, 92])
        .ok_or_else(|| io::Error::other("junction target is not a canonical Windows path"))?;
    let substitute = "\\??\\"
        .encode_utf16()
        .chain(suffix.iter().copied())
        .collect::<Vec<_>>();
    let substitute_len = u16::try_from(substitute.len() * 2).map_err(io::Error::other)?;
    let print_len = u16::try_from(target.len() * 2).map_err(io::Error::other)?;
    let data_len = u16::try_from(u32::from(substitute_len) + u32::from(print_len) + 12)
        .map_err(io::Error::other)?;
    let mut buffer = Vec::new();
    buffer.extend(IO_REPARSE_TAG_MOUNT_POINT.to_le_bytes());
    // REPARSE_DATA_BUFFER header and mount point offsets, all in bytes.
    for field in [
        data_len,
        0,
        0,
        substitute_len,
        substitute_len + 2,
        print_len,
    ] {
        buffer.extend(field.to_le_bytes());
    }
    for unit in substitute.into_iter().chain([0]).chain(target).chain([0]) {
        buffer.extend(unit.to_le_bytes());
    }

    fs::create_dir(link)?;
    let handle = fs::OpenOptions::new()
        .write(true)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(link)?;
    let mut returned = 0;
    // SAFETY: the handle and input buffer live through the synchronous call and returned is writable.
    let ok = unsafe {
        DeviceIoControl(
            handle.as_raw_handle(),
            FSCTL_SET_REPARSE_POINT,
            buffer.as_ptr().cast(),
            buffer.len() as u32,
            std::ptr::null_mut(),
            0,
            &mut returned,
            std::ptr::null_mut(),
        )
    };
    if ok == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}
