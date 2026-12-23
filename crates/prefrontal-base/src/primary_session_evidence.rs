//! Primary-session evidence carries the session's directory and project identity.
//!
//! The store's `primary_session_evidence` table refuses identity-less writes once the
//! directory-to-project cutover is committed: the INSERT arm of the upsert
//! passes the identity trigger before conflict resolution, so even a touch of
//! an existing row needs stamped identity columns. Every producer of a
//! candidate row goes through this one resolver so no site can regress to the
//! identity-less upsert, which would leave the asker outside its own project's
//! answer scope.

use std::path::Path;

use prefrontal_core_store::{AlfonsoCoreStore, ProjectIdentitySnapshot};

/// Why a candidate row could not be written.
#[derive(Debug)]
pub enum PrimarySessionEvidenceError {
    /// The directory cannot be canonicalized, so no provisional identity can be
    /// derived for it.
    Uncanonicalizable,
    Store(String),
}

impl std::fmt::Display for PrimarySessionEvidenceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Uncanonicalizable => f.write_str("uncanonicalizable directory"),
            Self::Store(error) => f.write_str(error),
        }
    }
}

/// Upsert the candidate row for `session_id` under `directory`, resolving the
/// project identity from the store's newest stamped evidence for the directory
/// and falling back to the shared provisional derivation for unregistered origins.
pub fn upsert_with_resolved_identity(
    store: &AlfonsoCoreStore,
    session_id: &str,
    directory: &str,
    activity_ms: i64,
) -> Result<(), PrimarySessionEvidenceError> {
    let identity = match store.latest_project_identity_for_origin(directory) {
        Ok(Some(identity)) => identity,
        Ok(None) => {
            let Ok(canonical_query) =
                crate::disk_truth::canonical_project_query(Path::new(directory))
            else {
                return Err(PrimarySessionEvidenceError::Uncanonicalizable);
            };
            ProjectIdentitySnapshot {
                origin_dir: directory.to_string(),
                project_id: crate::disk_truth::derive_project_id(&canonical_query),
                provisional: true,
                provisional_since: Some(activity_ms),
            }
        }
        Err(error) => return Err(PrimarySessionEvidenceError::Store(error.to_string())),
    };
    store
        .upsert_primary_session_evidence_with_project_identity(
            session_id,
            directory,
            &identity,
            activity_ms,
        )
        .map(|_| ())
        .map_err(|error| PrimarySessionEvidenceError::Store(error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::manager::store::ManagerTaskStore;

    fn post_cutover_store() -> AlfonsoCoreStore {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = prefrontal_test_support::scratch_root().join(format!(
            "nodark-candidate-{}-{nonce}.sqlite",
            std::process::id()
        ));
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                &format!("nodark-candidate-test-{}-{nonce}", std::process::id()),
                path.to_string_lossy().to_string(),
            ))
            .unwrap();
        store
    }

    #[test]
    fn unreadable_cutover_or_identity_state_never_selects_a_default_write_path() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let store = post_cutover_store();
        let directory = prefrontal_test_support::scratch_root()
            .join(format!("nodark-candidate-fault-dir-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let directory = directory.to_string_lossy().into_owned();

        let identity_reads: &'static AtomicUsize = Box::leak(Box::new(AtomicUsize::new(0)));
        store.deny_sql_table_read("primary_session_evidence", identity_reads);
        assert!(matches!(
            upsert_with_resolved_identity(&store, "ses-identity-fault", &directory, 11),
            Err(PrimarySessionEvidenceError::Store(_))
        ));
        store.clear_sql_fault();
        assert!(identity_reads.load(Ordering::SeqCst) > 0);
        let _ = std::fs::remove_dir_all(directory);
    }

    /// Post-cutover, a session with no prior row (an ask filed from a fresh
    /// session) gets its candidate row through the resolver, while the plain
    /// upsert the ask site used to call is refused by the identity trigger.
    #[test]
    fn resolver_writes_the_row_the_plain_upsert_cannot() {
        let store = post_cutover_store();
        let directory = prefrontal_test_support::scratch_root()
            .join(format!("nodark-candidate-dir-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let directory = directory.to_string_lossy().into_owned();

        let plain = store.upsert_primary_session_evidence("ses_fresh", &directory, 10);
        assert!(
            plain
                .unwrap_err()
                .to_string()
                .contains("identity-integrity"),
            "control: the plain upsert is refused post-cutover"
        );

        upsert_with_resolved_identity(&store, "ses_fresh", &directory, 10).unwrap();
        let rows = store.list_primary_session_evidence().unwrap();
        let row = rows
            .iter()
            .find(|row| row.session_id == "ses_fresh")
            .expect("row written");
        assert_eq!(row.directory, directory);
        assert_eq!(row.last_activity_ms, 10);

        upsert_with_resolved_identity(&store, "ses_fresh", &directory, 20).unwrap();
        let rows = store.list_primary_session_evidence().unwrap();
        let row = rows
            .iter()
            .find(|row| row.session_id == "ses_fresh")
            .unwrap();
        assert_eq!(row.last_activity_ms, 20, "a later touch advances activity");
    }
}
