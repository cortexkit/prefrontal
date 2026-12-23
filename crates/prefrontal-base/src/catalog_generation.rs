//! Entorhinal's catalog generation wire records and core's status projection.

use serde::{Deserialize, Serialize};
use serde_json::Value;

mod pin_wire;
pub use crate::catalog_github_skill::{
    package_marker, Entry as GithubSkillEntry, Marker as SkillMarker,
};

pub const CATALOG_CONSUMER_SERVICE_ID: &str = "catalog-consumer";
pub const SKILL_CAPABILITY: &str = "ck-catalog-consumer-skill/v1";
pub const PERSONA_CAPABILITY: &str = "ck-catalog-consumer-persona/v1";
pub const ROLE_CAPABILITY: &str = "ck-catalog-consumer-role/v1";
pub const CONSUMER_CAPABILITIES: [&str; 3] =
    [SKILL_CAPABILITY, PERSONA_CAPABILITY, ROLE_CAPABILITY];
pub const ACK_ACTIVATION_OP: &str = "catalog.ack_activation";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum PackageKind {
    Skill,
    Persona,
    Role,
    Flow,
    MemoryProfile,
    Ability,
    /// A kind added to the catalog after this build. The install set is shared
    /// by every consumer, so prefrontal reads past entries it doesn't own
    /// instead of failing the whole generation.
    #[serde(other)]
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogPin {
    pub name: String,
    pub version: String,
    /// Absent on legacy per-agent generations and on check/prefetch inputs.
    pub incarnation: Option<String>,
    pub kind: PackageKind,
    pub manifest_sha256: String,
    pub archive_sha256: String,
    pub publisher_fingerprint: String,
    pub publisher: Option<Publisher>,
    pub root: bool,
    pub github: Option<GithubSkillEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Publisher {
    pub fingerprint: String,
    pub scope: String,
    pub first_party: bool,
}

impl CatalogPin {
    pub(crate) fn install_card_line(&self, kind: &str, summary: &str) -> String {
        let summary = summary.split_whitespace().collect::<Vec<_>>().join(" ");
        format!("{kind} {} {}: {summary}", self.name, self.version)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PinState {
    Available,
    Withdrawn,
    Revoked,
    Tombstoned,
}

impl PinState {
    pub fn blocked(&self) -> bool {
        matches!(self, Self::Revoked | Self::Tombstoned)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinnedStatus {
    pub name: String,
    pub version: String,
    pub state: PinState,
    pub reason: Option<String>,
    /// Present only while Entorhinal has not confirmed this pin's status for
    /// 15 minutes; names when the last confirmation was due. `state` is still
    /// the last verified registry state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale_since_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GenerationError {
    pub code: String,
    pub name: String,
    pub version: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GenerationState {
    Installed,
    Approved,
    Ready,
    Active,
    Degraded,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CatalogRefusal {
    pub code: String,
    pub message: String,
    #[serde(default)]
    pub detail: Value,
}

impl CatalogRefusal {
    pub fn named(code: &str, detail: Value) -> Self {
        Self {
            code: code.into(),
            message: code.into(),
            detail,
        }
    }
}

pub fn decode_result<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, CatalogRefusal> {
    #[derive(Deserialize)]
    struct Envelope<T> {
        result: T,
    }
    serde_json::from_slice::<Envelope<T>>(bytes)
        .map(|reply| reply.result)
        .map_err(|_| CatalogRefusal::named("catalog_decode", Value::Null))
}

pub(crate) fn pin_status(
    pin: &CatalogPin,
    pinned_status: &[PinnedStatus],
    error: Option<&GenerationError>,
) -> Option<PinnedStatus> {
    let status = pinned_status
        .iter()
        .find(|status| {
            status.name == pin.name && status.version == pin.version && status.state.blocked()
        })
        .or_else(|| {
            pinned_status
                .iter()
                .find(|status| status.name == pin.name && status.version == pin.version)
        });
    if let Some(status) = status.filter(|status| status.state.blocked()) {
        return Some(status.clone());
    }
    // A pinned_revoked or pinned_tombstoned error blocks its named pin even
    // when the optional per-pin status list is absent or less restrictive.
    error
        .and_then(|error| {
            if error.name != pin.name || error.version != pin.version {
                return None;
            }
            let state = match error.code.as_str() {
                "pinned_revoked" => PinState::Revoked,
                "pinned_tombstoned" => PinState::Tombstoned,
                _ => return None,
            };
            Some(PinnedStatus {
                name: pin.name.clone(),
                version: pin.version.clone(),
                state,
                reason: Some(error.reason.clone()),
                stale_since_ms: None,
            })
        })
        .or_else(|| status.cloned())
}
