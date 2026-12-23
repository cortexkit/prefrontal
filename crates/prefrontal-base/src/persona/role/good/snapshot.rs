//! Serializable composed-source snapshots for good revision records.
//!
//! An immutable snapshot of the composed template source is taken strictly from
//! the one captured source set at resolution time, without post-capture filesystem reads.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::super::capture::{CapturedLayer, CapturedSourceSet};
use super::super::embedded_base;
use super::super::roots::{RoleLayerRoot, RoleTier};

/// Serializable snapshot of a single captured layer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SnapshotLayer {
    pub tier: RoleTier,
    pub origin: String,
    #[serde(flatten)]
    root: SnapshotRoot,
    pub persona_md_bytes: Vec<u8>,
    pub fragments: BTreeMap<String, Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "root_type", rename_all = "snake_case")]
enum SnapshotRoot {
    Embedded {
        root_path: Option<String>,
    },
    Filesystem {
        root_path: Option<String>,
    },
    Catalog {
        package: String,
        version: String,
        manifest_sha256: String,
    },
}

/// Serializable composed-source snapshot representing a complete `CapturedSourceSet`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ComposedSourceSnapshot {
    pub role: String,
    pub layers: Vec<SnapshotLayer>,
    /// Marks a split capture and binds the SHA-256 of its section template source.
    /// Captures with no hash render their stored body without appending a section.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section_source_hash: Option<String>,
}

impl ComposedSourceSnapshot {
    /// Take an immutable snapshot strictly from a `CapturedSourceSet`.
    pub fn from_capture(capture: &CapturedSourceSet) -> Self {
        let layers = capture
            .layers
            .iter()
            .map(|l| {
                let root = match &l.root {
                    RoleLayerRoot::Embedded { .. } => SnapshotRoot::Embedded { root_path: None },
                    RoleLayerRoot::Filesystem(path) => SnapshotRoot::Filesystem {
                        root_path: Some(path.to_string_lossy().into_owned()),
                    },
                    RoleLayerRoot::Catalog {
                        package,
                        version,
                        manifest_sha256,
                    } => SnapshotRoot::Catalog {
                        package: package.clone(),
                        version: version.clone(),
                        manifest_sha256: manifest_sha256.clone(),
                    },
                };
                SnapshotLayer {
                    tier: l.tier,
                    origin: l.origin.clone(),
                    root,
                    persona_md_bytes: l.persona_md_bytes.clone(),
                    fragments: l.fragments.clone(),
                }
            })
            .collect();
        Self {
            role: capture.role.clone(),
            layers,
            section_source_hash: capture.section_source_hash.clone(),
        }
    }

    /// Reconstruct `CapturedSourceSet` strictly from in-memory snapshot bytes.
    pub fn to_captured_source_set(&self) -> CapturedSourceSet {
        let layers = self
            .layers
            .iter()
            .map(|l| {
                let root = match &l.root {
                    SnapshotRoot::Embedded { .. } => RoleLayerRoot::Embedded {
                        role: self.role.clone(),
                        persona_md: embedded_base::find(&self.role).unwrap_or(""),
                    },
                    SnapshotRoot::Filesystem { root_path } => RoleLayerRoot::Filesystem(
                        PathBuf::from(root_path.as_deref().unwrap_or(".")),
                    ),
                    SnapshotRoot::Catalog {
                        package,
                        version,
                        manifest_sha256,
                    } => RoleLayerRoot::Catalog {
                        package: package.clone(),
                        version: version.clone(),
                        manifest_sha256: manifest_sha256.clone(),
                    },
                };
                CapturedLayer {
                    tier: l.tier,
                    origin: l.origin.clone(),
                    root,
                    persona_md_bytes: l.persona_md_bytes.clone(),
                    fragments: l.fragments.clone(),
                }
            })
            .collect();
        CapturedSourceSet {
            role: self.role.clone(),
            layers,
            section_source_hash: self.section_source_hash.clone(),
        }
    }

    /// Only embedded base material can be replayed by built-in history.
    pub fn is_embedded_only(&self) -> bool {
        !self.layers.is_empty()
            && self.layers.iter().all(|layer| {
                layer.tier == RoleTier::Base && matches!(layer.root, SnapshotRoot::Embedded { .. })
            })
    }

    /// Filesystem roots and their historical tiers both identify retired material.
    pub fn has_disk_layer(&self) -> bool {
        self.layers.iter().any(|layer| {
            matches!(
                layer.tier,
                RoleTier::Global | RoleTier::Workspace | RoleTier::Project
            ) || matches!(layer.root, SnapshotRoot::Filesystem { .. })
        })
    }

    /// Serialize snapshot to JSON.
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("serialize ComposedSourceSnapshot")
    }

    /// Deserialize snapshot from JSON.
    pub fn from_json(raw: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(raw)
    }
}
