//! Sealed HTML page bundles: which manifest artifact core sealed for a page a
//! session collected, the digest of that page's file set, and when the phone
//! last asked for it. The bytes live in sealed artifacts; this table only
//! records their identity so an unchanged page is reused and an unused one is
//! deleted after its retention window.

use rusqlite::{params, Connection, OptionalExtension};

use crate::artifact::{add_blob_reference, cache_blob_sha256_in, ImageDimensions};
use crate::{AlfonsoCoreStore, CoreStoreError};

/// A bundle and the identities of the artifacts it will publish.
#[derive(Debug, Clone)]
pub struct NewPageBundle {
    /// The manifest artifact's id, which is also the bundle's id.
    pub bundle_id: String,
    pub harness: String,
    pub session: String,
    pub entry: String,
    pub agent_id: String,
    pub file_set_digest: String,
    pub created_at_ms: i64,
    /// Each collected path with the sealed artifact holding its bytes.
    pub files: Vec<(String, String)>,
}

pub struct PageBundleArtifact {
    pub artifact_id: String,
    pub title: String,
    pub mime: String,
    pub digest: String,
    pub sha256: String,
    pub byte_count: i64,
    pub image_dimensions: Option<ImageDimensions>,
}

/// Whether recording created the bundle or found an identical one first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PageBundleRecorded {
    Created,
    /// A concurrent request recorded the same file set first; the caller's
    /// artifacts are unused and the existing bundle is returned instead.
    Existing(String),
}

// An artifact another record still points at (a review round, an ask) is not
// ours to delete, and the review pin trigger would abort the transaction.
const UNPINNED: &str = "NOT EXISTS (SELECT 1 FROM review_round WHERE snapshot_artifact_id=artifact.artifact_id)
     AND NOT EXISTS (SELECT 1 FROM ask_artifact WHERE ask_artifact.artifact_id=artifact.artifact_id)";

fn reuse_in(
    conn: &Connection,
    harness: &str,
    session: &str,
    entry: &str,
    digest: &str,
    now_ms: i64,
) -> rusqlite::Result<Option<String>> {
    let found: Option<String> = conn
        .query_row(
            "SELECT bundle_id FROM page_bundle
              WHERE harness=?1 AND session=?2 AND entry=?3 AND file_set_digest=?4
                AND EXISTS (SELECT 1 FROM artifact WHERE artifact_id=page_bundle.bundle_id)
              ORDER BY created_at_ms DESC, bundle_id DESC LIMIT 1",
            params![harness, session, entry, digest],
            |row| row.get(0),
        )
        .optional()?;
    if let Some(id) = &found {
        conn.execute(
            "UPDATE page_bundle SET last_returned_at_ms=MAX(last_returned_at_ms, ?2)
              WHERE bundle_id=?1",
            params![id, now_ms],
        )?;
    }
    Ok(found)
}

impl AlfonsoCoreStore {
    /// The newest bundle of this session's entry with exactly this file set,
    /// marked as returned at `now_ms`.
    pub fn page_bundle_reuse(
        &self,
        harness: &str,
        session: &str,
        entry: &str,
        file_set_digest: &str,
        now_ms: i64,
    ) -> Result<Option<String>, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            let found = reuse_in(&tx, harness, session, entry, file_set_digest, now_ms)?;
            tx.commit()?;
            Ok(found)
        })
    }

    /// Before publishing bytes, register their digests for collection if the
    /// bundle never commits. The caller holds the blob lifecycle lock from
    /// this call through the bundle commit, so collection cannot race publication.
    pub fn queue_page_bundle_blobs(
        &self,
        artifacts: &[PageBundleArtifact],
    ) -> Result<(), CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            {
                let mut queue = tx.prepare_cached(
                    "INSERT OR IGNORE INTO artifact_blob_garbage(digest)
                     SELECT ?1 WHERE NOT EXISTS (SELECT 1 FROM artifact_blob WHERE digest=?1)",
                )?;
                for artifact in artifacts {
                    if !crate::artifact::valid_artifact_digest(&artifact.digest) {
                        return Err(rusqlite::Error::InvalidQuery);
                    }
                    queue.execute([&artifact.digest])?;
                }
            }
            tx.commit()
        })
    }

    /// Publish the artifacts and their temporary membership together. If a
    /// racing request won, reuse its bundle without publishing another set.
    pub fn page_bundle_record(
        &self,
        bundle: &NewPageBundle,
        artifacts: &[PageBundleArtifact],
    ) -> Result<PageBundleRecorded, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            if let Some(existing) = reuse_in(
                &tx,
                &bundle.harness,
                &bundle.session,
                &bundle.entry,
                &bundle.file_set_digest,
                bundle.created_at_ms,
            )? {
                tx.commit()?;
                return Ok(PageBundleRecorded::Existing(existing));
            }
            crate::agent_move::refuse_released(&tx, &bundle.agent_id)?;
            if crate::agent_move::frozen(&tx, &bundle.agent_id)? {
                return Err(crate::StoreRefusal::AgentMoveFrozen.error());
            }
            {
                let mut insert = tx.prepare_cached(
                    "INSERT INTO artifact(artifact_id,owner_agent_id,title,mime,kind,sealed,
                                          digest,byte_count,created_at,sealed_at,image_width,image_height)
                     VALUES(?1,?2,?3,?4,'file',1,?5,?6,?7,?7,?8,?9)",
                )?;
                for artifact in artifacts {
                    add_blob_reference(&tx, &artifact.digest, artifact.byte_count, bundle.created_at_ms)?;
                    cache_blob_sha256_in(&tx, &artifact.digest, &artifact.sha256)?;
                    insert.execute(params![artifact.artifact_id,bundle.agent_id,artifact.title,
                        artifact.mime,artifact.digest,artifact.byte_count,bundle.created_at_ms,
                        artifact.image_dimensions.map(|size| size.width),
                        artifact.image_dimensions.map(|size| size.height)])?;
                }
            }
            tx.execute(
                "INSERT INTO page_bundle(bundle_id, harness, session, entry, agent_id,
                     file_set_digest, created_at_ms, last_returned_at_ms)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, ?7)",
                params![
                    bundle.bundle_id,
                    bundle.harness,
                    bundle.session,
                    bundle.entry,
                    bundle.agent_id,
                    bundle.file_set_digest,
                    bundle.created_at_ms
                ],
            )?;
            for (path, artifact_id) in &bundle.files {
                tx.execute(
                    "INSERT INTO page_bundle_file(bundle_id, path, artifact_id) VALUES(?1, ?2, ?3)",
                    params![bundle.bundle_id, path, artifact_id],
                )?;
            }
            tx.commit()?;
            Ok(PageBundleRecorded::Created)
        })
    }

    /// Delete up to `limit` bundles not returned since `cutoff_ms`, oldest first,
    /// with their manifest and file artifacts. Deleting an artifact releases its
    /// blob reference; the caller then frees blob files that reached zero
    /// references.
    pub fn page_bundle_expire(
        &self,
        cutoff_ms: i64,
        limit: usize,
    ) -> Result<usize, CoreStoreError> {
        self.with_conn(|conn| {
            let tx = conn.unchecked_transaction()?;
            tx.execute(
                "CREATE TEMP TABLE IF NOT EXISTS page_bundle_expiring (bundle_id TEXT PRIMARY KEY)",
                [],
            )?;
            tx.execute("DELETE FROM temp.page_bundle_expiring", [])?;
            let expired = tx.execute(
                "INSERT INTO temp.page_bundle_expiring(bundle_id)
                 SELECT bundle_id FROM page_bundle WHERE last_returned_at_ms < ?1
                  ORDER BY last_returned_at_ms, bundle_id LIMIT ?2",
                params![cutoff_ms, i64::try_from(limit).unwrap_or(i64::MAX)],
            )?;
            if expired > 0 {
                tx.execute(
                    &format!(
                        "DELETE FROM artifact WHERE artifact_id IN (
                             SELECT artifact_id FROM page_bundle_file
                              WHERE bundle_id IN (SELECT bundle_id FROM temp.page_bundle_expiring)
                             UNION SELECT bundle_id FROM temp.page_bundle_expiring)
                           AND {UNPINNED}"
                    ),
                    [],
                )?;
                tx.execute(
                    "DELETE FROM page_bundle_file
                      WHERE bundle_id IN (SELECT bundle_id FROM temp.page_bundle_expiring)",
                    [],
                )?;
                tx.execute(
                    "DELETE FROM page_bundle
                      WHERE bundle_id IN (SELECT bundle_id FROM temp.page_bundle_expiring)",
                    [],
                )?;
            }
            tx.execute("DELETE FROM temp.page_bundle_expiring", [])?;
            tx.commit()?;
            Ok(expired)
        })
    }

    /// A bundle's collected paths and their artifact ids, ordered by path.
    pub fn page_bundle_files(
        &self,
        bundle_id: &str,
    ) -> Result<Vec<(String, String)>, CoreStoreError> {
        self.with_read(|conn| {
            conn.prepare(
                "SELECT path, artifact_id FROM page_bundle_file WHERE bundle_id=?1 ORDER BY path",
            )?
            .query_map([bundle_id], |row| Ok((row.get(0)?, row.get(1)?)))?
            .collect()
        })
        .map_err(CoreStoreError::from)
    }

    /// When the phone last received this bundle, or `None` if it is gone.
    pub fn page_bundle_last_returned(
        &self,
        bundle_id: &str,
    ) -> Result<Option<i64>, CoreStoreError> {
        self.with_read(|conn| {
            conn.query_row(
                "SELECT last_returned_at_ms FROM page_bundle WHERE bundle_id=?1",
                [bundle_id],
                |row| row.get(0),
            )
            .optional()
        })
        .map_err(CoreStoreError::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::artifact::{ArtifactKind, CreateArtifact};

    fn store(label: &str) -> (crate::ScratchDir, AlfonsoCoreStore) {
        let dir = crate::ScratchDir::new(label);
        let store = crate::open_migrated_for_tests(&crate::dev_descriptor(
            label,
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        store
            .register_inbox_test_head("agent", "opencode", "ses")
            .unwrap();
        (dir, store)
    }

    fn artifact(store: &AlfonsoCoreStore, digest: char) -> String {
        let digest = digest.to_string().repeat(64);
        store
            .create_artifact(&CreateArtifact {
                owner_agent_id: "agent".into(),
                project_id: None,
                title: "page.html".into(),
                mime: "text/html".into(),
                kind: ArtifactKind::File,
                sealed: true,
                digest: Some(digest),
                byte_count: Some(4),
                url: None,
                staged_from: None,
                source_path: None,
                declared_size: None,
                created_at: 1,
                sealed_at: Some(1),
            })
            .unwrap()
            .artifact_id
    }

    fn bundle(id: &str, files: Vec<(String, String)>, at: i64) -> NewPageBundle {
        NewPageBundle {
            bundle_id: id.into(),
            harness: "opencode".into(),
            session: "ses".into(),
            entry: "index.html".into(),
            agent_id: "agent".into(),
            file_set_digest: "digest".into(),
            created_at_ms: at,
            files,
        }
    }

    #[test]
    fn a_failed_bundle_commit_leaves_no_visible_artifact_and_keeps_blob_cleanup() {
        let (_dir, store) = store("atomic-page-bundle");
        let staged = |id: &str, byte: char| PageBundleArtifact {
            artifact_id: id.into(),
            digest: byte.to_string().repeat(64),
            sha256: "a".repeat(64),
            title: "page.html".into(),
            mime: "text/html".into(),
            byte_count: 4,
            image_dimensions: None,
        };
        let manifest = staged("art_0000000000000001", '1');
        let file = staged("art_0000000000000002", '2');
        let contents = [manifest, file];
        let [manifest, file] = &contents;
        store.queue_page_bundle_blobs(&contents).unwrap();
        let path = "index.html".to_string();
        let file = (path, file.artifact_id.clone());
        let mut page = bundle(&manifest.artifact_id, vec![file.clone(), file], 1);
        assert!(store.page_bundle_record(&page, &contents).is_err());
        for item in &contents {
            assert!(store.artifact(&item.artifact_id).unwrap().is_none());
        }
        assert_eq!(store.artifact_blob_garbage().unwrap().len(), 2);

        page.files.pop();
        assert_eq!(
            store.page_bundle_record(&page, &contents).unwrap(),
            PageBundleRecorded::Created
        );
        assert!(store.artifact_blob_garbage().unwrap().is_empty());
    }

    #[test]
    fn identical_file_set_is_reused_and_expiry_deletes_bundle_and_artifacts() {
        let (_dir, store) = store("page-bundle-store");
        let manifest = artifact(&store, '1');
        let file = artifact(&store, '2');
        assert_eq!(
            store
                .page_bundle_record(
                    &bundle(&manifest, vec![("index.html".into(), file.clone())], 10),
                    &[]
                )
                .unwrap(),
            PageBundleRecorded::Created
        );
        assert_eq!(
            store
                .page_bundle_reuse("opencode", "ses", "index.html", "other", 20)
                .unwrap(),
            None
        );
        assert_eq!(
            store
                .page_bundle_reuse("opencode", "ses", "index.html", "digest", 20)
                .unwrap(),
            Some(manifest.clone())
        );
        assert_eq!(
            store.page_bundle_last_returned(&manifest).unwrap(),
            Some(20)
        );
        // A racing attempt with the same file set sees the first bundle.
        let late = "art_0000000000000003";
        assert_eq!(
            store
                .page_bundle_record(&bundle(late, Vec::new(), 30), &[])
                .unwrap(),
            PageBundleRecorded::Existing(manifest.clone())
        );
        assert!(store.artifact(late).unwrap().is_none());
        assert!(
            store.artifact(&file).unwrap().is_some(),
            "recorded file kept"
        );
        // Another artifact shares the file's bytes; its blob reference survives.
        let other = artifact(&store, '2');
        assert_eq!(store.page_bundle_expire(30, 10).unwrap(), 0);
        assert_eq!(store.page_bundle_expire(31, 10).unwrap(), 1);
        assert!(store.artifact(&manifest).unwrap().is_none());
        assert!(store.artifact(&file).unwrap().is_none());
        assert!(store.artifact(&other).unwrap().is_some());
        assert!(store.page_bundle_files(&manifest).unwrap().is_empty());
        assert_eq!(store.page_bundle_last_returned(&manifest).unwrap(), None);
        let garbage = store.artifact_blob_garbage().unwrap();
        assert!(garbage.contains(&"1".repeat(64)), "{garbage:?}");
        assert!(!garbage.contains(&"2".repeat(64)), "{garbage:?}");
    }
}
