//! Validated durable project identity snapshots.

use serde::{Deserialize, Serialize};
use std::fmt;

/// The retained origin plus the complete durable project-identity state.
///
/// `origin_dir` is deliberately not used for lookup after this boundary.  It is
/// retained for diagnostics and for the explicit revalidation boundary only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectIdentitySnapshot {
    pub origin_dir: String,
    pub project_id: String,
    pub provisional: bool,
    pub provisional_since: Option<i64>,
}

impl ProjectIdentitySnapshot {
    /// Build a validated four-field persistence snapshot.
    pub fn new(
        origin_dir: impl Into<String>,
        project_id: impl Into<String>,
        provisional: bool,
        provisional_since: Option<i64>,
    ) -> Result<Self, IdentityIntegrityError> {
        let snapshot = Self {
            origin_dir: origin_dir.into(),
            project_id: project_id.into(),
            provisional,
            provisional_since,
        };
        snapshot.validate()?;
        Ok(snapshot)
    }

    /// Reject malformed durable identity before SQLite's trigger is the only
    /// diagnostic.  Project ids are opaque: only non-emptiness is checked.
    pub fn validate(&self) -> Result<(), IdentityIntegrityError> {
        if self.origin_dir.is_empty() || self.project_id.is_empty() {
            return Err(IdentityIntegrityError);
        }
        match (self.provisional, self.provisional_since) {
            (false, None) => Ok(()),
            (true, Some(timestamp)) if timestamp >= 0 => Ok(()),
            _ => Err(IdentityIntegrityError),
        }
    }
}

/// An invalid four-field snapshot or malformed migration origin.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdentityIntegrityError;

impl fmt::Display for IdentityIntegrityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("identity-integrity")
    }
}

impl std::error::Error for IdentityIntegrityError {}
