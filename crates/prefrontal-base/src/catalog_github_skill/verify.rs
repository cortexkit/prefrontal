use super::placement::{entry_metadata, read_limited_with_metadata, read_marker, CACHE_BYTES};
use super::{content_hash, Entry, File, Marker};
use crate::catalog_blob::BlobCache;
#[cfg(any(test, not(unix)))]
use std::collections::BTreeMap;
use std::fs::{self, Metadata};
use std::path::Path;

#[cfg(test)]
mod tests;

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
        let modes = Modes::from_receipt(cache?, &marker)?;

        verify_content(root, &marker, modes)?;
        Some(marker)
    }
}

enum Modes {
    #[cfg(unix)]
    Permissions,
    #[cfg(any(test, not(unix)))]
    Receipt(BTreeMap<String, String>),
}

impl Modes {
    #[cfg(any(test, not(unix)))]
    fn from_receipt(cache: &BlobCache, marker: &Marker) -> Option<Self> {
        let paths = cache.github_skills().read_receipt(marker)?.paths;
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
        }
    }

    fn complete(&self) -> bool {
        match self {
            #[cfg(unix)]
            Self::Permissions => true,
            #[cfg(any(test, not(unix)))]
            Self::Receipt(modes) => modes.is_empty(),
        }
    }
}

fn verify_content(root: &Path, marker: &Marker, mut modes: Modes) -> Option<()> {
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
            has_payload = true;
            let path = format!("{prefix}{name}");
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
