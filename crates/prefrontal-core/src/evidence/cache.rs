//! Content-addressed Evidence package cache helpers.
//!
//! This module owns cache-key generation and disk read/write helpers only; eviction and gather
//! execution are handled elsewhere in the codebase.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub fn cache_key(
    request: &str,
    scope: &str,
    git_head: &str,
    catalog_version: &str,
    max_package_tokens: u32,
    max_steps: u32,
) -> String {
    let mut hasher = Sha256::new();
    for input in [
        request.as_bytes(),
        scope.as_bytes(),
        git_head.as_bytes(),
        catalog_version.as_bytes(),
    ] {
        hasher.update((input.len() as u64).to_le_bytes());
        hasher.update(input);
    }
    hasher.update(max_package_tokens.to_le_bytes());
    hasher.update(max_steps.to_le_bytes());
    hex(&hasher.finalize())
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SourceContentManifest {
    pub package_sha256: String,
    pub sources: BTreeMap<String, String>,
}

impl SourceContentManifest {
    pub fn capture<'a>(
        project_root: &Path,
        relative_paths: impl IntoIterator<Item = &'a str>,
        package: &str,
    ) -> io::Result<Self> {
        let translated = crate::stored_path::resolve_stored_path(project_root);
        let project_root = translated.as_path();
        let canonical_root = project_root.canonicalize()?;
        let mut sources = BTreeMap::new();
        for relative_path in relative_paths {
            let canonical =
                crate::stored_path::resolve_stored_path(project_root.join(relative_path))
                    .canonicalize()?;
            if !canonical.starts_with(&canonical_root) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("manifest source escapes project root: {relative_path}"),
                ));
            }
            sources.insert(relative_path.to_string(), sha256(&fs::read(canonical)?));
        }
        Ok(Self {
            package_sha256: sha256(package.as_bytes()),
            sources,
        })
    }

    pub fn is_current(&self, project_root: &Path, package: &str) -> bool {
        let translated = crate::stored_path::resolve_stored_path(project_root);
        let project_root = translated.as_path();
        if self.package_sha256 != sha256(package.as_bytes()) {
            return false;
        }
        let Ok(canonical_root) = project_root.canonicalize() else {
            return false;
        };
        self.sources.iter().all(|(relative_path, expected)| {
            let Ok(canonical) =
                crate::stored_path::resolve_stored_path(project_root.join(relative_path))
                    .canonicalize()
            else {
                return false;
            };
            canonical.starts_with(&canonical_root)
                && fs::read(canonical).is_ok_and(|bytes| sha256(&bytes) == *expected)
        })
    }
}

#[derive(Debug, Clone)]
pub struct EvidenceCache {
    root: PathBuf,
}

impl EvidenceCache {
    pub fn for_project(project_root: impl AsRef<Path>) -> Self {
        Self {
            root: crate::stored_path::resolve_stored_path(
                project_root
                    .as_ref()
                    .join(".cortexkit")
                    .join("prefrontal")
                    .join("context"),
            ),
        }
    }

    pub fn at(root: impl Into<PathBuf>) -> Self {
        Self {
            root: crate::stored_path::resolve_stored_path(root.into()),
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn package_path(&self, key: &str) -> io::Result<PathBuf> {
        validate_segment(key, "cache key")?;
        Ok(self.root.join(format!("{key}.md")))
    }

    pub fn gather_log_path(&self, gather_id: &str) -> io::Result<PathBuf> {
        validate_segment(gather_id, "gather id")?;
        Ok(self.root.join(format!("{gather_id}.gather-log.json")))
    }

    pub fn read_package(&self, key: &str) -> io::Result<Option<String>> {
        read_optional_string(self.package_path(key)?)
    }

    pub fn write_package(&self, key: &str, markdown: &str) -> io::Result<PathBuf> {
        let path = self.package_path(key)?;
        fs::create_dir_all(&self.root)?;
        write_atomic(&path, markdown.as_bytes())?;
        Ok(path)
    }

    pub fn write_gather_log<T: Serialize>(&self, gather_id: &str, log: &T) -> io::Result<PathBuf> {
        let path = self.gather_log_path(gather_id)?;
        fs::create_dir_all(&self.root)?;
        let bytes = serde_json::to_vec_pretty(log)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        write_atomic(&path, &bytes)?;
        Ok(path)
    }
}

fn read_optional_string(path: PathBuf) -> io::Result<Option<String>> {
    match fs::read_to_string(path) {
        Ok(contents) => Ok(Some(contents)),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp = tmp_path_for(path);
    fs::write(&tmp, bytes)?;
    match fs::rename(&tmp, path) {
        Ok(()) => Ok(()),
        Err(error) => {
            let _ = fs::remove_file(&tmp);
            Err(error)
        }
    }
}

fn tmp_path_for(path: &Path) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed) as u128;
    let pid = std::process::id() as u128;
    let mut value = nanos ^ (counter << 64) ^ (pid << 32);
    value &= !(0xf_u128 << 76);
    value |= 0x4_u128 << 76;
    value &= !(0b11_u128 << 62);
    value |= 0b10_u128 << 62;
    let uuid = format!(
        "{:#010x}-{:#06x}-{:#06x}-{:#06x}-{:#014x}",
        (value >> 96) as u32,
        ((value >> 80) & 0xffff) as u16,
        ((value >> 64) & 0xffff) as u16,
        ((value >> 48) & 0xffff) as u16,
        value & 0xffff_ffff_ffff
    )
    .replace("0x", "");
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("cache-entry");
    path.with_file_name(format!("{file_name}.tmp-{uuid}"))
}

fn validate_segment(segment: &str, label: &str) -> io::Result<()> {
    let safe = !segment.is_empty()
        && segment
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_');
    if safe {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{label} must be a non-empty path segment using only ASCII letters, digits, '-' or '_'"),
        ))
    }
}

fn sha256(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex(&hasher.finalize())
}

fn hex(bytes: &[u8]) -> String {
    const TABLE: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(TABLE[(byte >> 4) as usize] as char);
        out.push(TABLE[(byte & 0x0f) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renamed_cache_and_stored_source_manifest_open_only_new_folder() {
        let scratch = prefrontal_test_support::ScratchDir::new("renamed-evidence-cache");
        let root = scratch.path();
        let new = root.join(".cortexkit/prefrontal/input.md");
        fs::create_dir_all(new.parent().unwrap()).unwrap();
        fs::write(&new, "source").unwrap();
        let manifest =
            SourceContentManifest::capture(root, [".cortexkit/alfonso/input.md"], "package")
                .unwrap();
        assert!(manifest.is_current(root, "package"));
        let cache = EvidenceCache::for_project(root);
        assert_eq!(cache.root(), root.join(".cortexkit/prefrontal/context"));
        cache.write_package("key", "package").unwrap();
        let recorded_cache = EvidenceCache::at(root.join(".cortexkit/alfonso/context"));
        assert_eq!(
            recorded_cache.read_package("key").unwrap().as_deref(),
            Some("package")
        );
        fs::remove_file(new).unwrap();
        assert!(!manifest.is_current(root, "package"));
    }

    #[test]
    fn cache_key_is_stable_and_hashes_the_effective_request_bytes() {
        let spaced = cache_key(
            "  Explain   Parser\nFlow ",
            "[\"crates/app\"]",
            "abc123",
            "catalog-v1",
            8_000,
            40,
        );
        let plain = cache_key(
            "Explain Parser Flow",
            "[\"crates/app\"]",
            "abc123",
            "catalog-v1",
            8_000,
            40,
        );

        assert_ne!(
            spaced, plain,
            "the model receives the original request bytes"
        );
        assert_eq!(
            plain,
            cache_key(
                "Explain Parser Flow",
                "[\"crates/app\"]",
                "abc123",
                "catalog-v1",
                8_000,
                40,
            )
        );
        assert_ne!(
            plain,
            cache_key(
                "explain parser flow",
                "[\"crates/app\"]",
                "abc123",
                "catalog-v1",
                8_000,
                40,
            )
        );
        assert_ne!(
            plain,
            cache_key(
                "Explain Parser Flow",
                "[\"other\",\"crates/app\"]",
                "abc123",
                "catalog-v1",
                8_000,
                40,
            )
        );
        assert_ne!(
            plain,
            cache_key(
                "Explain Parser Flow",
                "[\"crates/app\"]",
                "def456",
                "catalog-v1",
                8_000,
                40,
            )
        );
        assert_ne!(
            plain,
            cache_key(
                "Explain Parser Flow",
                "[\"crates/app\"]",
                "abc123",
                "catalog-v1",
                4_000,
                40,
            )
        );
        assert_ne!(
            plain,
            cache_key(
                "Explain Parser Flow",
                "[\"crates/app\"]",
                "abc123",
                "catalog-v1",
                8_000,
                20,
            )
        );
        assert_eq!(plain.len(), 64);
    }

    #[test]
    fn source_manifest_invalidates_same_key_when_source_content_changes() {
        let root = prefrontal_test_support::scratch_root().join(format!(
            "alfonso-cache-manifest-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(root.join("generated")).unwrap();
        std::fs::write(root.join("generated/output.rs"), "old bytes").unwrap();
        let package = "cached package";
        let manifest =
            SourceContentManifest::capture(&root, ["generated/output.rs"], package).unwrap();
        assert!(manifest.is_current(&root, package));

        std::fs::write(root.join("generated/output.rs"), "new bytes").unwrap();
        assert!(!manifest.is_current(&root, package));
        let _ = std::fs::remove_dir_all(root);
    }

    #[test]
    fn package_and_gather_log_writes_leave_only_atomic_destination() {
        let root = prefrontal_test_support::scratch_root().join(format!(
            "alfonso-cache-test-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let cache = EvidenceCache::at(&root);
        let package_path = cache.write_package("abc123", "one").unwrap();
        assert_eq!(std::fs::read_to_string(&package_path).unwrap(), "one");
        cache.write_package("abc123", "two").unwrap();
        assert_eq!(std::fs::read_to_string(&package_path).unwrap(), "two");

        let log_path = cache
            .write_gather_log("gather-1", &serde_json::json!({ "ok": true }))
            .unwrap();
        let log: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&log_path).unwrap()).unwrap();
        assert_eq!(log["ok"], true);

        let leftovers: Vec<_> = std::fs::read_dir(&root)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().to_string())
            .filter(|name| name.contains(".tmp-"))
            .collect();
        assert!(
            leftovers.is_empty(),
            "temporary files leaked: {leftovers:?}"
        );
        assert!(package_path.exists());
        assert!(log_path.exists());
        let _ = std::fs::remove_dir_all(root);
    }
}
