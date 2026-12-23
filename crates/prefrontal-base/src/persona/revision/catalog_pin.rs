use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::{CatalogTier, RevisionFailure, SourceLayerDigest, SourceLayerKind};
use crate::catalog_generation::CatalogPin;

/// The four checksum-bound fields of a catalog pin. Publisher metadata and pin
/// status are not part of a persona revision's source identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogPackageDigest {
    pub name: String,
    pub version: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub manifest_sha256: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub archive_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content_sha256: Option<String>,
}

impl From<&CatalogPin> for CatalogPackageDigest {
    fn from(pin: &CatalogPin) -> Self {
        Self {
            name: pin.name.clone(),
            version: pin.version.clone(),
            manifest_sha256: pin.manifest_sha256.clone(),
            archive_sha256: pin.archive_sha256.clone(),
            content_sha256: pin
                .github
                .as_ref()
                .map(|entry| entry.content_sha256().into()),
        }
    }
}

/// The embedded base's role and compiler-computed Registry layer digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogBuiltinDigest {
    pub role: String,
    pub sha256: String,
}

/// Effective capability tokens, sorted and unique within each list. A token
/// required by any layer cannot also be optional.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogRevisionCapabilities {
    pub required: Vec<String>,
    pub optional: Vec<String>,
}

impl CatalogRevisionCapabilities {
    /// Canonicalizes the union of the chain's required and optional tokens.
    pub fn new(mut required: Vec<String>, mut optional: Vec<String>) -> Self {
        required.sort_unstable();
        required.dedup();
        optional.sort_unstable();
        optional.dedup();
        optional.retain(|token| required.binary_search(token).is_err());
        Self { required, optional }
    }
}

/// The `catalog_pin` object in the canonical source payload. The persona chain
/// preserves inheritance order; bound dependencies are independent of closure order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogRevisionPin {
    pub head: CatalogPackageDigest,
    /// Catalog bases in bottom-up order, excluding both the built-in base and head.
    pub chain: Vec<CatalogPackageDigest>,
    /// Older catalog revisions may have an embedded base.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub builtin: Option<CatalogBuiltinDigest>,
    pub skills: Vec<CatalogPackageDigest>,
    /// Old applied revisions carry versioned flow pins. New install material does not bind them.
    #[serde(default)]
    pub flows: Vec<CatalogPackageDigest>,
    pub capabilities: CatalogRevisionCapabilities,
    /// The effective pack name, encoded as JSON null when the chain names none.
    pub memory_profile: Option<String>,
}

impl CatalogRevisionPin {
    pub fn material_key(&self) -> String {
        let bytes = serde_json::to_vec(&(&self.head, &self.chain, &self.skills))
            .expect("catalog material digests serialize");
        crate::catalog_blob::digest(&bytes)
    }

    /// Builds canonical revision metadata from an already validated chain and
    /// the skill and flow pins it binds. Skills and flows are deduplicated and sorted
    /// by name. Two distinct pins for the same dependency name are rejected.
    pub fn new<'a>(
        head: &CatalogPin,
        chain: impl IntoIterator<Item = &'a CatalogPin>,
        builtin: Option<CatalogBuiltinDigest>,
        skills: impl IntoIterator<Item = &'a CatalogPin>,
        flows: impl IntoIterator<Item = &'a CatalogPin>,
        capabilities: CatalogRevisionCapabilities,
        memory_profile: Option<String>,
    ) -> Result<Self, RevisionFailure> {
        Ok(Self {
            head: head.into(),
            chain: chain.into_iter().map(CatalogPackageDigest::from).collect(),
            builtin,
            skills: bound_digests(skills)?,
            flows: bound_digests(flows)?,
            capabilities,
            memory_profile,
        })
    }

    /// Catalog layers are bottom-up, starting at Registry unless a legacy
    /// revision supplied an embedded Registry layer.
    pub fn layer_digests(
        &self,
        embedded_registry_layer: Option<SourceLayerDigest>,
    ) -> Result<Vec<SourceLayerDigest>, RevisionFailure> {
        let valid_base = match (&self.builtin, &embedded_registry_layer) {
            (None, None) => true,
            (Some(builtin), Some(layer)) => {
                layer.tier == CatalogTier::Registry.as_str()
                    && layer.source_kind == Some(SourceLayerKind::Embedded)
                    && layer.sha256 == builtin.sha256
            }
            _ => false,
        };
        if !valid_base {
            return Err(RevisionFailure::new(
                "catalog source revision requires the matching embedded Registry layer",
            ));
        }
        let offset = usize::from(embedded_registry_layer.is_some());
        let tiers = &CatalogTier::ORDERED[offset..];
        if self.chain.len() >= 4 {
            return Err(RevisionFailure::new(
                "catalog source revision exceeds the available catalog tiers",
            ));
        }
        let catalog = self
            .chain
            .iter()
            .chain(std::iter::once(&self.head))
            .zip(tiers)
            .map(|(pin, tier)| SourceLayerDigest {
                tier: tier.as_str().into(),
                logical_path: pin.name.clone(),
                sha256: pin.archive_sha256.clone(),
                source_kind: Some(SourceLayerKind::Catalog),
            });
        Ok(embedded_registry_layer.into_iter().chain(catalog).collect())
    }
}

fn bound_digests<'a>(
    pins: impl IntoIterator<Item = &'a CatalogPin>,
) -> Result<Vec<CatalogPackageDigest>, RevisionFailure> {
    let mut by_name = BTreeMap::new();
    for pin in pins {
        let digest = CatalogPackageDigest::from(pin);
        match by_name.entry(pin.name.as_str()) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(digest);
            }
            std::collections::btree_map::Entry::Occupied(entry) if entry.get() != &digest => {
                return Err(RevisionFailure::new(format!(
                    "conflicting catalog dependency pins for {}",
                    pin.name
                )));
            }
            std::collections::btree_map::Entry::Occupied(_) => {}
        }
    }
    Ok(by_name.into_values().collect())
}
