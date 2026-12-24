//! Good revision domain types and store trait for catalog roles.
//!
//! Good rows are keyed `(role id, resolution scope, composed source revision hash)`
//! with a newest-good pointer per `(role id, resolution scope)`. Each row holds
//! the composed source revision hash, contributing tier hashes, contract hash,
//! rendered digest, and an immutable composed-source snapshot taken from the one
//! captured source set.

use serde::{Deserialize, Serialize};

/// Refresh unchanged publications hourly so retired-role fallback can compare
/// their last serve times across scopes.
pub const GOOD_REVISION_SERVED_AT_REFRESH_MS: i64 = 60 * 60 * 1000;

/// Record of an accepted good revision stored durably.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoleGoodRevisionRecord {
    pub role_id: String,
    pub resolution_scope: String,
    pub source_revision_hash: String,
    /// Contributing tier hashes, e.g. [("base", "hash..."), ("project", "hash...")]
    pub tier_hashes: Vec<(String, String)>,
    pub contract_hash: String,
    pub rendered_digest: String,
    /// Composed source snapshot JSON representing the captured source set.
    pub composed_source_snapshot: String,
    pub served_at: i64,
}
crate::held_bytes!(serialized: RoleGoodRevisionRecord);

/// Store operations for role good revisions and newest-good pointers.
pub trait RoleGoodRevisionStore {
    /// Persist a good revision and update the newest-good pointer for (role_id, resolution_scope).
    fn persist_role_good_revision(&self, record: &RoleGoodRevisionRecord) -> Result<(), String>;

    /// Fetch a specific good revision by its full primary key tuple.
    fn get_role_good_revision(
        &self,
        role_id: &str,
        resolution_scope: &str,
        source_revision_hash: &str,
    ) -> Result<Option<RoleGoodRevisionRecord>, String>;

    /// List all good revisions for a scope ordered newest-serve-first.
    fn list_role_good_revisions(
        &self,
        role_id: &str,
        resolution_scope: &str,
    ) -> Result<Vec<RoleGoodRevisionRecord>, String>;

    /// The newest good revision of a role in any scope. Serves a role the catalog
    /// has retired to a caller (an older host bundle) that still asks for it from
    /// a scope that never captured one, such as a fresh worktree.
    fn newest_role_good_any_scope(
        &self,
        role_id: &str,
    ) -> Result<Option<RoleGoodRevisionRecord>, String>;

    /// Get the newest good revision for (role_id, resolution_scope) via the newest-good pointer.
    fn get_newest_role_good(
        &self,
        role_id: &str,
        resolution_scope: &str,
    ) -> Result<Option<RoleGoodRevisionRecord>, String>;

    /// Evict oldest-serve-first revisions exceeding `cap` for that scope only.
    /// Returns the list of evicted source revision hashes. The newest-good pointer
    /// remains valid.
    fn evict_oldest_good_revisions(
        &self,
        role_id: &str,
        resolution_scope: &str,
        cap: usize,
    ) -> Result<Vec<String>, String>;

    /// Clear all good revisions and pointers (for test reset).
    fn clear_role_good_revisions(&self) -> Result<(), String>;
}
