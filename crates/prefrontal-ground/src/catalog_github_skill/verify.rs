use super::placement::{entry_metadata, read_limited_with_metadata, read_marker, CACHE_BYTES};
use super::{content_hash, Entry, File, Marker, Sources};
use crate::catalog_blob::BlobCache;
#[cfg(any(test, not(unix)))]
use std::collections::BTreeMap;
use std::fs::{self, Metadata};
use std::path::Path;

#[cfg(test)]
mod tests;

/// Files that a file manager adds to a folder someone only looks at.
const FILE_MANAGER_FILES: [&str; 3] = [".DS_Store", "Thumbs.db", "desktop.ini"];
/// The folder Python adds beside a script it ran.
const PYTHON_CACHE: &str = "__pycache__";

impl Entry {
    /// Verify a marker without modifying the installation. The caller must
    /// already have access to the shared skill folder. Pass the exact reference
    /// for a qualified lookup, or `None` to discover the marker's reference.
    ///
    /// Unix reads the mode from each installed file. Other hosts require the
    /// matching checked receipt from `cache` for modes only, never for content.
    pub fn verify_installed(
        root: &Path,
        expected_reference: Option<&str>,
        cache: Option<&BlobCache>,
    ) -> Option<Self> {
        match Marker::verify_installed(root, expected_reference, cache)? {
            Marker::Github(entry) => Some(entry),
            Marker::Package(_) => None,
        }
    }
}

impl Marker {
    /// The same check for a folder of either kind. The expected name is a GitHub
    /// reference or a package name.
    pub fn verify_installed(
        root: &Path,
        expected: Option<&str>,
        cache: Option<&BlobCache>,
    ) -> Option<Self> {
        let marker = read_marker(root)?;
        if root.file_name()?.to_str()? != marker.folder()
            || expected.is_some_and(|name| name != marker.name())
        {
            return None;
        }

        #[cfg(unix)]
        let modes = {
            let _ = cache;
            Modes::Permissions
        };
        #[cfg(not(unix))]
        let modes = Modes::from_receipt(&cache?.github_skills(), &marker)?;

        verify_content(root, &marker, modes, |_, _| false)?;
        Some(marker)
    }
}

impl Sources {
    /// Whether `root` still holds what Prefrontal placed for `marker`, so that
    /// replacing or removing it loses nothing of anyone's. The folder may
    /// already lie under a temporary name.
    pub(super) fn still_placed(&self, root: &Path, marker: &Marker) -> bool {
        if read_marker(root).as_ref() != Some(marker) {
            return false;
        }
        // A skill can bring such files itself. Then its content hash covers them.
        let shipped = self
            .read_receipt(marker)
            .map(|receipt| receipt.paths)
            .unwrap_or_default();
        let added_by_a_program = |path: &str, metadata: &Metadata| {
            let name = path.rsplit('/').next().unwrap_or(path);
            if metadata.is_dir() {
                let inside = format!("{path}/");
                name == PYTHON_CACHE && !shipped.iter().any(|(file, _)| file.starts_with(&inside))
            } else {
                metadata.is_file()
                    && FILE_MANAGER_FILES.contains(&name)
                    && !shipped.iter().any(|(file, _)| file == path)
            }
        };

        #[cfg(unix)]
        let modes = Modes::Permissions;
        #[cfg(not(unix))]
        let modes = Modes::from_receipt(self, marker).unwrap_or(Modes::Unknown);

        verify_content(root, marker, modes, added_by_a_program).is_some()
    }
}

enum Modes {
    #[cfg(unix)]
    Permissions,
    #[cfg(any(test, not(unix)))]
    Receipt(BTreeMap<String, String>),
    /// Compares the bytes only, treating every file as not executable. The
    /// marker has a single hash over bytes and modes, so a skill with an
    /// executable file doesn't match.
    #[cfg(any(test, not(unix)))]
    Unknown,
}

impl Modes {
    #[cfg(any(test, not(unix)))]
    fn from_receipt(sources: &Sources, marker: &Marker) -> Option<Self> {
        let paths = sources.read_receipt(marker)?.paths;
        let count = paths.len();
        let modes: BTreeMap<_, _> = paths.into_iter().collect();
        (modes.len() == count).then_some(Self::Receipt(modes))
    }

    fn take(&mut self, _path: &str, _metadata: &Metadata) -> Option<String> {
        match self {
            #[cfg(unix)]
            Self::Permissions => {
                use std::os::unix::fs::PermissionsExt;
                Some(if _metadata.permissions().mode() & 0o100 != 0 {
                    "100755".into()
                } else {
                    "100644".into()
                })
            }
            #[cfg(any(test, not(unix)))]
            Self::Receipt(modes) => modes.remove(_path),
            #[cfg(any(test, not(unix)))]
            Self::Unknown => Some("100644".into()),
        }
    }

    fn complete(&self) -> bool {
        match self {
            #[cfg(unix)]
            Self::Permissions => true,
            #[cfg(any(test, not(unix)))]
            Self::Receipt(modes) => modes.is_empty(),
            #[cfg(any(test, not(unix)))]
            Self::Unknown => true,
        }
    }
}

/// `ignored` gets each entry's path in the skill and its metadata.
fn verify_content(
    root: &Path,
    marker: &Marker,
    mut modes: Modes,
    ignored: impl Fn(&str, &Metadata) -> bool,
) -> Option<()> {
    let mut directories = vec![(root.to_path_buf(), String::new())];
    let mut files = Vec::new();
    let mut remaining = CACHE_BYTES;
    let mut marker_present = false;
    while let Some((directory, prefix)) = directories.pop() {
        if !entry_metadata(&directory).ok()?.is_dir() {
            return None;
        }
        let mut has_payload = false;
        for entry in fs::read_dir(directory).ok()? {
            let entry = entry.ok()?;
            let filename = entry.file_name();
            let name = filename.to_str()?;
            let disk = entry.path();
            let metadata = entry_metadata(&disk).ok()?;
            if prefix.is_empty() && name == marker.file_name() {
                if !metadata.is_file() {
                    return None;
                }
                marker_present = true;
                continue;
            }
            let path = format!("{prefix}{name}");
            if ignored(&path, &metadata) {
                continue;
            }
            has_payload = true;
            if metadata.is_dir() {
                directories.push((disk, format!("{path}/")));
            } else if metadata.is_file() {
                let (bytes, opened) = read_limited_with_metadata(&disk, remaining).ok()?;
                remaining -= bytes.len() as u64;
                let mode = modes.take(&path, &opened)?;
                files.push(File { path, mode, bytes });
            } else {
                return None;
            }
        }
        // Every directory in the installed bundle must lead to a hashed file.
        if !has_payload {
            return None;
        }
    }
    (marker_present
        && modes.complete()
        && files.iter().any(|file| file.path == "SKILL.md")
        && content_hash(&files).ok()? == marker.content_sha256())
    .then_some(())
}
