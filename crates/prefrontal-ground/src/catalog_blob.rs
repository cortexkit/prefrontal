//! Durable, digest-addressed bytes received from Entorhinal, never shared paths.

use crate::catalog_generation::{decode_result, CatalogRefusal};
use base64::{engine::general_purpose::STANDARD, Engine};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};

pub const MAX_BLOB_BYTES: usize = 10 * 1024 * 1024;
pub const CHUNK_BYTES: usize = 1024 * 1024;

#[cfg(any(test, feature = "test-support"))]
std::thread_local! {
    pub static CACHE_READ_ATTEMPTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[async_trait::async_trait]
pub trait CatalogWire: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, CatalogRefusal>;

    /// A new binding can serve operations the previous one did not know.
    fn connection_epoch(&self) -> u64 {
        0
    }
}

pub fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn valid_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[derive(Clone)]
pub struct BlobCache {
    root: PathBuf,
    github_failed: std::sync::Arc<crate::catalog_github_skill::FailedChecks>,
    #[cfg(any(test, feature = "test-support"))]
    github_override: Option<crate::catalog_github_skill::Sources>,
}

impl BlobCache {
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            github_failed: Default::default(),
            #[cfg(any(test, feature = "test-support"))]
            github_override: None,
        }
    }

    pub fn for_database(sqlite_path: &std::path::Path) -> Self {
        Self::new(sqlite_path.with_extension("catalog-blobs"))
    }

    pub fn github_skills(&self) -> crate::catalog_github_skill::Sources {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(sources) = &self.github_override {
            return sources.clone();
        }
        crate::catalog_github_skill::Sources::new(
            self.root.with_extension("github-skills"),
            std::sync::Arc::clone(&self.github_failed),
        )
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_github_skills(mut self, sources: crate::catalog_github_skill::Sources) -> Self {
        self.github_override = Some(sources);
        self
    }

    fn path(&self, sha256: &str) -> Result<PathBuf, CatalogRefusal> {
        if !valid_digest(sha256) {
            return Err(CatalogRefusal::named(
                "catalog_digest_invalid",
                json!({"sha256": sha256}),
            ));
        }
        Ok(self.root.join(sha256))
    }

    pub fn read(&self, sha256: &str) -> Result<Option<Vec<u8>>, CatalogRefusal> {
        #[cfg(any(test, feature = "test-support"))]
        CACHE_READ_ATTEMPTS.set(CACHE_READ_ATTEMPTS.get() + 1);
        let path = self.path(sha256)?;
        let bytes = match std::fs::read(&path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(_) => {
                return Err(CatalogRefusal::named(
                    "catalog_cache_io",
                    json!({"sha256": sha256}),
                ))
            }
        };
        if bytes.len() > MAX_BLOB_BYTES || digest(&bytes) != sha256 {
            return Err(CatalogRefusal::named(
                "catalog_cache_corrupt",
                json!({"sha256": sha256}),
            ));
        }
        Ok(Some(bytes))
    }

    /// Fetch an object only if it isn't in the cache, without reading it.
    pub async fn ensure(&self, wire: &dyn CatalogWire, sha256: &str) -> Result<(), CatalogRefusal> {
        if !self.path(sha256)?.is_file() {
            self.fetch(wire, sha256).await?;
        }
        Ok(())
    }

    pub async fn fetch(
        &self,
        wire: &dyn CatalogWire,
        sha256: &str,
    ) -> Result<Vec<u8>, CatalogRefusal> {
        if let Some(bytes) = self.read(sha256)? {
            return Ok(bytes);
        }
        let bytes = fetch_blob(wire, sha256).await?;
        self.store(sha256, &bytes)?;
        Ok(bytes)
    }

    pub fn store(&self, sha256: &str, bytes: &[u8]) -> Result<(), CatalogRefusal> {
        let path = self.path(sha256)?;
        if bytes.len() > MAX_BLOB_BYTES || digest(bytes) != sha256 {
            return Err(CatalogRefusal::named(
                "catalog_blob_corrupt",
                json!({"sha256": sha256}),
            ));
        }
        let save = || -> std::io::Result<()> {
            std::fs::create_dir_all(&self.root)?;
            private_directory(&self.root)?;
            // A unique temporary file keeps simultaneous prefetches from exposing
            // partial bytes to a session's cache reader.
            static NEXT_TEMP: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let temporary = self.root.join(format!(
                ".{}-{}-{}",
                sha256,
                std::process::id(),
                NEXT_TEMP.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            ));
            use std::io::Write;
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                options.mode(0o600);
            }
            let mut file = options.open(&temporary)?;
            let result = (|| {
                file.write_all(bytes)?;
                file.sync_all()?;
                drop(file);
                std::fs::rename(&temporary, &path)?;
                // Windows cannot flush a directory through File::sync_all. The
                // file bytes are synced before publication and verified on read.
                #[cfg(unix)]
                std::fs::File::open(&self.root)?.sync_all()?;
                Ok(())
            })();
            if result.is_err() {
                let _ = std::fs::remove_file(&temporary);
            }
            result
        };
        save().map_err(|_| CatalogRefusal::named("catalog_cache_io", json!({"sha256": sha256})))
    }

    pub fn remove(&self, sha256: &str) -> Result<(), CatalogRefusal> {
        match std::fs::remove_file(self.path(sha256)?) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(_) => Err(CatalogRefusal::named(
                "catalog_cache_io",
                json!({"sha256": sha256}),
            )),
        }
    }
}

fn private_directory(path: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
        Ok(())
    }
    #[cfg(windows)]
    crate::private_state::create_private_dir(path)
}

async fn fetch_blob(wire: &dyn CatalogWire, sha256: &str) -> Result<Vec<u8>, CatalogRefusal> {
    fetch_blob_loop(wire, sha256, |_| CHUNK_BYTES, Vec::new()).await
}

async fn fetch_blob_loop(
    wire: &dyn CatalogWire,
    sha256: &str,
    chunk_length: impl Fn(usize) -> usize,
    mut bytes: Vec<u8>,
) -> Result<Vec<u8>, CatalogRefusal> {
    if !valid_digest(sha256) {
        return Err(CatalogRefusal::named(
            "catalog_digest_invalid",
            json!({"sha256": sha256}),
        ));
    }
    #[derive(Deserialize)]
    struct Chunk {
        bytes: String,
        offset: usize,
        total: usize,
    }
    let invalid = || CatalogRefusal::named("catalog_blob_corrupt", json!({"sha256": sha256}));
    let mut total = None;
    loop {
        let length = chunk_length(bytes.len());
        if !(1..=CHUNK_BYTES).contains(&length) {
            return Err(invalid());
        }
        let reply = wire
            .call(
                "catalog.read_blob",
                json!({"sha256": sha256, "offset": bytes.len(), "length": length}),
            )
            .await?;
        let chunk: Chunk = decode_result(&reply)?;
        if chunk.offset != bytes.len()
            || chunk.total > MAX_BLOB_BYTES
            || total.is_some_and(|total| total != chunk.total)
        {
            return Err(invalid());
        }
        total = Some(chunk.total);
        let decoded = STANDARD.decode(chunk.bytes).map_err(|_| invalid())?;
        if decoded.len() > length
            || bytes.len() + decoded.len() > chunk.total
            || (decoded.is_empty() && bytes.len() != chunk.total)
        {
            return Err(invalid());
        }
        bytes.extend(decoded);
        if bytes.len() == chunk.total {
            break;
        }
    }
    if digest(&bytes) != sha256 {
        return Err(invalid());
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };

    // Synthetic large payloads test chunk assembly and disk-cache corruption.
    // Producer-captured transport replies are exercised separately below.
    struct BlobWire {
        bytes: Vec<u8>,
        calls: Arc<AtomicUsize>,
        bad_offset: bool,
    }
    #[async_trait::async_trait]
    impl CatalogWire for BlobWire {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, CatalogRefusal> {
            assert_eq!(method, "catalog.read_blob");
            self.calls.fetch_add(1, Ordering::SeqCst);
            let offset = params["offset"].as_u64().unwrap() as usize;
            let end = self.bytes.len().min(offset + CHUNK_BYTES);
            Ok(serde_json::to_vec(&json!({"result": {"bytes": STANDARD.encode(&self.bytes[offset..end]), "offset": offset + usize::from(self.bad_offset), "total": self.bytes.len()}})).unwrap())
        }
    }

    #[tokio::test]
    async fn blob_fetches_chunks_once_and_verifies_every_cached_read() {
        let dir = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
        let cache = BlobCache::new(dir.path().join("blobs"));
        let bytes = vec![b'x'; CHUNK_BYTES + 1];
        let sha256 = digest(&bytes);
        let calls = Arc::new(AtomicUsize::new(0));
        let wire = BlobWire {
            bytes: bytes.clone(),
            calls: calls.clone(),
            bad_offset: false,
        };
        assert_eq!(cache.fetch(&wire, &sha256).await.unwrap(), bytes);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(cache.fetch(&wire, &sha256).await.unwrap(), bytes);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        std::fs::write(cache.path(&sha256).unwrap(), b"flipped byte").unwrap();
        assert_eq!(
            cache.fetch(&wire, &sha256).await.unwrap_err().code,
            "catalog_cache_corrupt"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn blob_rejects_wrong_digest_and_chunk_offset() {
        let calls = Arc::new(AtomicUsize::new(0));
        let wire = BlobWire {
            bytes: b"skill".to_vec(),
            calls: calls.clone(),
            bad_offset: false,
        };
        assert_eq!(
            fetch_blob(&wire, &"0".repeat(64)).await.unwrap_err().code,
            "catalog_blob_corrupt"
        );
        let wire = BlobWire {
            bad_offset: true,
            ..wire
        };
        assert_eq!(
            fetch_blob(&wire, &digest(b"skill")).await.unwrap_err().code,
            "catalog_blob_corrupt"
        );
    }
}

#[cfg(test)]
const PRODUCER_BLOB_VECTORS: &[u8] =
    include_bytes!("../../../test-vectors/catalog-generation-v1/records.json");

#[cfg(test)]
#[tokio::test]
async fn producer_blob_vectors_replay_captured_chunks_and_refusal() {
    let records: Vec<Value> = serde_json::from_slice(PRODUCER_BLOB_VECTORS).unwrap();
    let mut cases = 0;
    for record in records.iter().filter(|record| {
        record["case"]
            .as_str()
            .is_some_and(|case| case.starts_with("blob_"))
    }) {
        replay_producer_blob_vector(record).await;
        cases += 1;
    }
    assert_eq!(cases, 5);
}

#[cfg(test)]
async fn replay_producer_blob_vector(record: &Value) {
    struct CapturedWire {
        record: Value,
    }
    #[async_trait::async_trait]
    impl CatalogWire for CapturedWire {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, CatalogRefusal> {
            let records: Vec<Value> = serde_json::from_slice(PRODUCER_BLOB_VECTORS).unwrap();
            let offset = params["offset"].as_u64().unwrap();
            let record = if self.record["case"] == "blob_unknown" {
                &self.record
            } else {
                let case = match offset {
                    0 => "blob_first_chunk",
                    7 => "blob_middle_chunk",
                    15 => "blob_final_chunk",
                    21 => "blob_eof_empty",
                    _ => panic!("unexpected captured offset {offset}"),
                };
                records
                    .iter()
                    .find(|record| record["case"] == case)
                    .unwrap()
            };
            let expected: Value =
                serde_json::from_str(record["request_bytes"].as_str().unwrap()).unwrap();
            assert_eq!(json!({"method":method,"params":params}), expected);
            let bytes = record["reply_bytes"].as_str().unwrap().as_bytes().to_vec();
            if record["outcome"] == "error" {
                Err(serde_json::from_slice(&bytes).unwrap())
            } else {
                Ok(bytes)
            }
        }
    }
    let request: Value = serde_json::from_str(record["request_bytes"].as_str().unwrap()).unwrap();
    let sha256 = request["params"]["sha256"].as_str().unwrap();
    let offset = request["params"]["offset"].as_u64().unwrap() as usize;
    // Starting a captured middle, final or EOF read requires the preceding
    // bytes. Seed that prefix from the producer's b"catalog package bytes"
    // fixture; the loop then checks the captured chunk and the complete digest.
    let fixture = b"catalog package bytes";
    let wire = CapturedWire {
        record: record.clone(),
    };
    let length = |offset| match offset {
        0 if record["case"] == "blob_unknown" => 1,
        0 => 7,
        7 => 8,
        15 => 10,
        21 => 1,
        _ => panic!("unexpected blob offset {offset}"),
    };
    let result = fetch_blob_loop(&wire, sha256, length, fixture[..offset].to_vec()).await;
    match record["case"].as_str().unwrap() {
        "blob_first_chunk" | "blob_middle_chunk" | "blob_final_chunk" | "blob_eof_empty" => {
            assert_eq!(result.unwrap(), fixture)
        }
        "blob_unknown" => assert_eq!(result.unwrap_err().code, "blob_unknown"),
        unknown => panic!("unknown producer blob vector: {unknown}"),
    }
}
