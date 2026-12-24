use std::io;
use std::path::{Path, PathBuf};

#[cfg(target_os = "linux")]
#[path = "mounts_linux.rs"]
mod platform;
#[cfg(target_os = "macos")]
#[path = "mounts_macos.rs"]
mod platform;
#[cfg(windows)]
#[path = "mounts_windows.rs"]
mod platform;

pub(super) struct Mounts(Vec<Mount>);

pub(super) struct Mount {
    root: PathBuf,
    local: bool,
    starting_place: bool,
    #[cfg(target_os = "linux")]
    device: Option<(u32, u32)>,
}

impl Mounts {
    pub(super) fn read(home: &Path) -> io::Result<Self> {
        let mut mounts = platform::read(home)?;
        mounts.sort_by(|a, b| a.root.cmp(&b.root));
        Ok(Self(mounts))
    }

    pub(super) fn is_local(&self, path: &Path) -> bool {
        let mut found = false;
        for mount in self
            .0
            .iter()
            .filter(|mount| same_or_under(path, &mount.root))
        {
            if !mount.local {
                return false;
            }
            found = true;
        }
        found
    }

    #[cfg(not(windows))]
    pub(super) fn drive_root<'a>(&self, path: &'a Path) -> Option<&'a Path> {
        path.ancestors()
            .find(|ancestor| self.0.iter().any(|mount| mount.root == *ancestor))
    }

    #[cfg(windows)]
    pub(super) fn drive_root<'a>(&self, path: &'a Path) -> Option<&'a Path> {
        // Keep the prefix spelling of the canonical path on its breadcrumb trail.
        path.ancestors().last().filter(|root| self.is_local(root))
    }

    pub(super) fn name(&self, path: &Path) -> String {
        let fallback = || {
            path.file_name()
                .unwrap_or(path.as_os_str())
                .to_string_lossy()
                .into_owned()
        };
        if self.drive_root(path) == Some(path) {
            #[cfg(target_os = "linux")]
            let label = platform::label(
                path,
                self.0
                    .iter()
                    .find(|mount| mount.root == path)
                    .and_then(|mount| mount.device),
            );
            #[cfg(not(target_os = "linux"))]
            let label = platform::label(path);
            return label.unwrap_or_else(fallback);
        }
        fallback()
    }

    pub(super) fn starting_roots(&self) -> impl Iterator<Item = &Path> {
        self.0
            .iter()
            .filter(|mount| mount.local && mount.starting_place)
            .map(|mount| mount.root.as_path())
    }

    #[cfg(all(test, unix))]
    pub(super) fn fixture(root: PathBuf, remote: Option<PathBuf>) -> Self {
        let mount = |root, local, starting_place| Mount {
            root,
            local,
            starting_place,
            #[cfg(target_os = "linux")]
            device: None,
        };
        let mut mounts = vec![
            mount(PathBuf::from("/"), true, false),
            mount(root, true, true),
        ];
        if let Some(root) = remote {
            mounts.push(mount(root, false, false));
        }
        Self(mounts)
    }
}

#[cfg(not(windows))]
fn same_or_under(path: &Path, root: &Path) -> bool {
    path.starts_with(root)
}

#[cfg(windows)]
fn same_or_under(path: &Path, root: &Path) -> bool {
    platform::drive_letter(path).is_some_and(|drive| Some(drive) == platform::drive_letter(root))
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
mod platform {
    use super::*;

    pub(super) fn read(_: &Path) -> io::Result<Vec<Mount>> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "mount discovery is not available",
        ))
    }

    pub(super) fn label(_: &Path) -> Option<String> {
        None
    }
}
