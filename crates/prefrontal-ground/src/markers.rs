//! Closed marker domain for project-identity transitions.
//!
//! Project ids remain opaque throughout this module.  A marker can name a role
//! or route binding, but it cannot carry an origin path or a path-derived key.

#[cfg(test)]
use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};
#[cfg(test)]
use serde_json::Value;

use crate::projects_consumer::UnavailableCause;

/// Durable identity roles that can enter provisional state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DurableIdentityKind {
    PeerRoster,
    PeerOwner,
    PeerMessageRecipient,
    ManagerTaskParent,
    ConsultCaller,
    PrimarySessionEvidence,
    TaskWorktree,
}

/// The two ownership domains of project-identity markers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectIdentitySubjectKind {
    DurableRole,
    RouteBinding,
}

/// Stable marker subject.  A durable subject identifies a persisted row and a
/// binding subject identifies a record only for the lifetime of its connection.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProjectIdentityMarkerSubject {
    DurableRole {
        role: DurableIdentityKind,
        record_id: String,
    },
    RouteBinding {
        connection_id: String,
        binding_id: String,
    },
}

impl ProjectIdentityMarkerSubject {
    pub fn durable(
        role: DurableIdentityKind,
        record_id: impl Into<String>,
    ) -> Result<Self, MarkerDomainError> {
        let subject = Self::DurableRole {
            role,
            record_id: record_id.into(),
        };
        subject.validate()?;
        Ok(subject)
    }

    pub fn binding(
        connection_id: impl Into<String>,
        binding_id: impl Into<String>,
    ) -> Result<Self, MarkerDomainError> {
        let subject = Self::RouteBinding {
            connection_id: connection_id.into(),
            binding_id: binding_id.into(),
        };
        subject.validate()?;
        Ok(subject)
    }

    pub fn kind(&self) -> ProjectIdentitySubjectKind {
        match self {
            Self::DurableRole { .. } => ProjectIdentitySubjectKind::DurableRole,
            Self::RouteBinding { .. } => ProjectIdentitySubjectKind::RouteBinding,
        }
    }

    pub fn is_durable(&self) -> bool {
        self.kind() == ProjectIdentitySubjectKind::DurableRole
    }

    pub fn connection_id(&self) -> Option<&str> {
        match self {
            Self::RouteBinding { connection_id, .. } => Some(connection_id),
            Self::DurableRole { .. } => None,
        }
    }

    pub fn validate(&self) -> Result<(), MarkerDomainError> {
        match self {
            Self::DurableRole { record_id, .. } if !record_id.is_empty() => Ok(()),
            Self::RouteBinding {
                connection_id,
                binding_id,
            } if !connection_id.is_empty() && !binding_id.is_empty() => Ok(()),
            _ => Err(MarkerDomainError::InvalidSubject),
        }
    }
}

/// Names admitted to the project-identity marker domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectIdentityMarkerKind {
    ProjectIdProvisionalMint,
    ProjectIdRegistryUnavailable,
    ProjectIdRegistryRestored,
    ProjectIdRevalidationMismatch,
    ProjectIdProvisionalStuck,
    ProjectIdOriginGone,
    ProjectIdNoOrigin,
}

/// One marker in the closed project-identity domain.
///
/// Serde rejects unknown marker variants and causes.  Construction validates the
/// remaining coupling rules so an invalid marker cannot become persistence input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "name", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProjectIdentityMarker {
    ProjectIdProvisionalMint {
        subject: ProjectIdentityMarkerSubject,
        project_id: String,
        provisional_since: i64,
    },
    ProjectIdRegistryUnavailable {
        subject: ProjectIdentityMarkerSubject,
        cause: UnavailableCause,
    },
    ProjectIdRegistryRestored {
        subject: ProjectIdentityMarkerSubject,
    },
    ProjectIdRevalidationMismatch {
        subject: ProjectIdentityMarkerSubject,
        stored_project_id: String,
        returned_project_id: String,
    },
    ProjectIdProvisionalStuck {
        subject: ProjectIdentityMarkerSubject,
        project_id: String,
        provisional_since: i64,
    },
    /// Revalidation found the row's origin directory gone, so the provisional
    /// id stays provisional. Recorded once per provisional snapshot.
    ProjectIdOriginGone {
        subject: ProjectIdentityMarkerSubject,
        project_id: String,
        provisional_since: i64,
    },
    /// Revalidation had no usable origin directory for the row, so the
    /// provisional id cannot be re-checked. Recorded once per snapshot.
    ProjectIdNoOrigin {
        subject: ProjectIdentityMarkerSubject,
        project_id: String,
        provisional_since: i64,
    },
}

impl ProjectIdentityMarker {
    /// Decode untrusted marker data into the closed domain. All malformed or
    /// unknown marker names, kinds, and causes become the single marker-domain
    /// refusal instead of introducing an open fallback representation.
    #[cfg(test)]
    pub fn from_value(value: Value) -> Result<Self, MarkerDomainError> {
        let marker: Self =
            serde_json::from_value(value).map_err(|_| MarkerDomainError::InvalidMarker)?;
        marker.validate()?;
        Ok(marker)
    }

    pub fn provisional_mint(
        subject: ProjectIdentityMarkerSubject,
        project_id: impl Into<String>,
        provisional_since: i64,
    ) -> Result<Self, MarkerDomainError> {
        let marker = Self::ProjectIdProvisionalMint {
            subject,
            project_id: project_id.into(),
            provisional_since,
        };
        marker.validate()?;
        Ok(marker)
    }

    pub fn registry_unavailable(
        subject: ProjectIdentityMarkerSubject,
        cause: UnavailableCause,
    ) -> Result<Self, MarkerDomainError> {
        let marker = Self::ProjectIdRegistryUnavailable { subject, cause };
        marker.validate()?;
        Ok(marker)
    }

    pub fn registry_restored(
        subject: ProjectIdentityMarkerSubject,
    ) -> Result<Self, MarkerDomainError> {
        let marker = Self::ProjectIdRegistryRestored { subject };
        marker.validate()?;
        Ok(marker)
    }

    pub fn revalidation_mismatch(
        subject: ProjectIdentityMarkerSubject,
        stored_project_id: impl Into<String>,
        returned_project_id: impl Into<String>,
    ) -> Result<Self, MarkerDomainError> {
        let marker = Self::ProjectIdRevalidationMismatch {
            subject,
            stored_project_id: stored_project_id.into(),
            returned_project_id: returned_project_id.into(),
        };
        marker.validate()?;
        Ok(marker)
    }

    pub fn provisional_stuck(
        subject: ProjectIdentityMarkerSubject,
        project_id: impl Into<String>,
        provisional_since: i64,
    ) -> Result<Self, MarkerDomainError> {
        let marker = Self::ProjectIdProvisionalStuck {
            subject,
            project_id: project_id.into(),
            provisional_since,
        };
        marker.validate()?;
        Ok(marker)
    }

    pub fn origin_gone(
        subject: ProjectIdentityMarkerSubject,
        project_id: impl Into<String>,
        provisional_since: i64,
    ) -> Result<Self, MarkerDomainError> {
        let marker = Self::ProjectIdOriginGone {
            subject,
            project_id: project_id.into(),
            provisional_since,
        };
        marker.validate()?;
        Ok(marker)
    }

    pub fn no_origin(
        subject: ProjectIdentityMarkerSubject,
        project_id: impl Into<String>,
        provisional_since: i64,
    ) -> Result<Self, MarkerDomainError> {
        let marker = Self::ProjectIdNoOrigin {
            subject,
            project_id: project_id.into(),
            provisional_since,
        };
        marker.validate()?;
        Ok(marker)
    }

    pub fn kind(&self) -> ProjectIdentityMarkerKind {
        match self {
            Self::ProjectIdProvisionalMint { .. } => {
                ProjectIdentityMarkerKind::ProjectIdProvisionalMint
            }
            Self::ProjectIdRegistryUnavailable { .. } => {
                ProjectIdentityMarkerKind::ProjectIdRegistryUnavailable
            }
            Self::ProjectIdRegistryRestored { .. } => {
                ProjectIdentityMarkerKind::ProjectIdRegistryRestored
            }
            Self::ProjectIdRevalidationMismatch { .. } => {
                ProjectIdentityMarkerKind::ProjectIdRevalidationMismatch
            }
            Self::ProjectIdProvisionalStuck { .. } => {
                ProjectIdentityMarkerKind::ProjectIdProvisionalStuck
            }
            Self::ProjectIdOriginGone { .. } => ProjectIdentityMarkerKind::ProjectIdOriginGone,
            Self::ProjectIdNoOrigin { .. } => ProjectIdentityMarkerKind::ProjectIdNoOrigin,
        }
    }

    pub fn subject(&self) -> &ProjectIdentityMarkerSubject {
        match self {
            Self::ProjectIdProvisionalMint { subject, .. }
            | Self::ProjectIdRegistryUnavailable { subject, .. }
            | Self::ProjectIdRegistryRestored { subject }
            | Self::ProjectIdRevalidationMismatch { subject, .. }
            | Self::ProjectIdProvisionalStuck { subject, .. }
            | Self::ProjectIdOriginGone { subject, .. }
            | Self::ProjectIdNoOrigin { subject, .. } => subject,
        }
    }

    /// The complete immutable marker identity used for idempotent persistence.
    /// Dynamic report values are deliberately excluded so a recurring stuck
    /// report cannot turn its changing age into duplicate evidence.
    pub fn deduplication_key(&self) -> MarkerDeduplicationKey {
        match self {
            Self::ProjectIdProvisionalMint {
                subject,
                project_id,
                provisional_since,
            }
            | Self::ProjectIdProvisionalStuck {
                subject,
                project_id,
                provisional_since,
            }
            | Self::ProjectIdOriginGone {
                subject,
                project_id,
                provisional_since,
            }
            | Self::ProjectIdNoOrigin {
                subject,
                project_id,
                provisional_since,
            } => MarkerDeduplicationKey {
                kind: self.kind(),
                subject: subject.clone(),
                stored_project_id: Some(project_id.clone()),
                returned_project_id: None,
                cause: None,
                provisional_since: Some(*provisional_since),
            },
            Self::ProjectIdRegistryUnavailable { subject, cause } => MarkerDeduplicationKey {
                kind: self.kind(),
                subject: subject.clone(),
                stored_project_id: None,
                returned_project_id: None,
                cause: Some(unavailable_cause_token(*cause).to_string()),
                provisional_since: None,
            },
            Self::ProjectIdRegistryRestored { subject } => MarkerDeduplicationKey {
                kind: self.kind(),
                subject: subject.clone(),
                stored_project_id: None,
                returned_project_id: None,
                cause: None,
                provisional_since: None,
            },
            Self::ProjectIdRevalidationMismatch {
                subject,
                stored_project_id,
                returned_project_id,
            } => MarkerDeduplicationKey {
                kind: self.kind(),
                subject: subject.clone(),
                stored_project_id: Some(stored_project_id.clone()),
                returned_project_id: Some(returned_project_id.clone()),
                cause: None,
                provisional_since: None,
            },
        }
    }

    pub fn validate(&self) -> Result<(), MarkerDomainError> {
        self.subject().validate()?;
        match self {
            Self::ProjectIdProvisionalMint {
                project_id,
                provisional_since,
                ..
            }
            | Self::ProjectIdProvisionalStuck {
                project_id,
                provisional_since,
                ..
            }
            | Self::ProjectIdOriginGone {
                project_id,
                provisional_since,
                ..
            }
            | Self::ProjectIdNoOrigin {
                project_id,
                provisional_since,
                ..
            } if !project_id.is_empty() && *provisional_since >= 0 => Ok(()),
            Self::ProjectIdRegistryUnavailable { .. } | Self::ProjectIdRegistryRestored { .. } => {
                Ok(())
            }
            Self::ProjectIdRevalidationMismatch {
                stored_project_id,
                returned_project_id,
                ..
            } if !stored_project_id.is_empty()
                && !returned_project_id.is_empty()
                && stored_project_id != returned_project_id =>
            {
                Ok(())
            }
            _ => Err(MarkerDomainError::InvalidMarker),
        }
    }
}

/// The durable key for a project-identity marker.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MarkerDeduplicationKey {
    pub kind: ProjectIdentityMarkerKind,
    pub subject: ProjectIdentityMarkerSubject,
    pub stored_project_id: Option<String>,
    pub returned_project_id: Option<String>,
    pub cause: Option<String>,
    pub provisional_since: Option<i64>,
}

fn unavailable_cause_token(cause: UnavailableCause) -> &'static str {
    match cause {
        UnavailableCause::UnknownModule => "unknown_module",
        UnavailableCause::TargetUnavailable => "target_unavailable",
        UnavailableCause::ModuleTimeout => "module_timeout",
        UnavailableCause::Transport => "transport",
        UnavailableCause::Decode => "decode",
        UnavailableCause::Deadline => "deadline",
        UnavailableCause::AuthorityError => "authority_error",
    }
}

/// A persistence boundary for deduplicated marker emission.
///
/// Durable role callers must back this operation with a unique durable key.
/// Binding callers use a connection-local implementation; the key's binding
/// subject includes the connection id so a reconnect has fresh local evidence.
pub trait MarkerSink {
    type Error;

    /// Returns `true` exactly when this call inserted a new marker.
    fn record_once(
        &mut self,
        key: MarkerDeduplicationKey,
        marker: ProjectIdentityMarker,
    ) -> Result<bool, Self::Error>;
}

/// A deterministic in-memory sink for direct marker and scheduler tests.
#[cfg(test)]
#[derive(Debug, Default)]
pub struct MemoryMarkerSink {
    markers: BTreeMap<MarkerDeduplicationKey, ProjectIdentityMarker>,
}

#[cfg(test)]
impl MemoryMarkerSink {
    pub fn markers(&self) -> impl Iterator<Item = &ProjectIdentityMarker> {
        self.markers.values()
    }

    pub fn len(&self) -> usize {
        self.markers.len()
    }

    pub fn is_empty(&self) -> bool {
        self.markers.is_empty()
    }
}

#[cfg(test)]
impl MarkerSink for MemoryMarkerSink {
    type Error = std::convert::Infallible;

    fn record_once(
        &mut self,
        key: MarkerDeduplicationKey,
        marker: ProjectIdentityMarker,
    ) -> Result<bool, Self::Error> {
        Ok(self.markers.insert(key, marker).is_none())
    }
}

/// A marker did not belong to the closed project-identity domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MarkerDomainError {
    InvalidSubject,
    InvalidMarker,
}

impl fmt::Display for MarkerDomainError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("marker-domain")
    }
}

impl std::error::Error for MarkerDomainError {}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn marker_domain_is_closed_and_rejects_invalid_identity_values() {
        let unknown_name = ProjectIdentityMarker::from_value(json!({
            "name": "unknown_project_marker",
            "subject": { "kind": "durable_role", "role": "peer_roster", "record_id": "peer" }
        }));
        assert_eq!(unknown_name, Err(MarkerDomainError::InvalidMarker));

        let unknown_cause = ProjectIdentityMarker::from_value(json!({
            "name": "project_id_registry_unavailable",
            "subject": { "kind": "durable_role", "role": "peer_roster", "record_id": "peer" },
            "cause": "future_cause"
        }));
        assert_eq!(unknown_cause, Err(MarkerDomainError::InvalidMarker));

        let subject =
            ProjectIdentityMarkerSubject::durable(DurableIdentityKind::PeerRoster, "peer").unwrap();
        assert_eq!(
            ProjectIdentityMarker::revalidation_mismatch(subject, "same", "same"),
            Err(MarkerDomainError::InvalidMarker)
        );
    }

    #[test]
    fn full_key_keeps_both_mismatch_ids_and_deduplicates_exactly() {
        let subject = ProjectIdentityMarkerSubject::binding("connection", "binding").unwrap();
        let first =
            ProjectIdentityMarker::revalidation_mismatch(subject.clone(), "stored", "authority")
                .unwrap();
        let changed_return =
            ProjectIdentityMarker::revalidation_mismatch(subject, "stored", "authority-2").unwrap();
        assert_ne!(
            first.deduplication_key(),
            changed_return.deduplication_key()
        );

        let mut sink = MemoryMarkerSink::default();
        assert!(sink
            .record_once(first.deduplication_key(), first.clone())
            .unwrap());
        assert!(!sink.record_once(first.deduplication_key(), first).unwrap());
        assert_eq!(sink.len(), 1);
    }
}
