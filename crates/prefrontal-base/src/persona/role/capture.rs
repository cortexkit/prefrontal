//! Captured source set for role resolution.
//!
//! One captured source set per resolution: composition, validate_references,
//! composed source revision hash, contributing tier hashes, render, rendered digest,
//! and the retained snapshot all read this one capture, with no post-capture
//! filesystem re-read.

use serde_json::json;
use std::collections::BTreeMap;

use super::id::is_valid_role_id;
use super::roots::{
    resolve_role_layers, RoleLayerRoot, RoleRootInputs, RoleTier, REJECTED_CHARACTER,
};
use crate::persona::catalog::CatalogFailure;
use crate::persona::manifest::failure_class;
use crate::persona::template::{codes as template_codes, SOURCE_BYTES_LIMIT};

/// A single captured layer's raw source bytes and metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedLayer<Tier = RoleTier, Root = RoleLayerRoot> {
    pub tier: Tier,
    pub origin: String,
    pub root: Root,
    pub persona_md_bytes: Vec<u8>,
    pub fragments: BTreeMap<String, Vec<u8>>,
}

/// The immutable captured source set for one role resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CapturedSourceSet<Tier = RoleTier, Root = RoleLayerRoot> {
    pub role: String,
    pub layers: Vec<CapturedLayer<Tier, Root>>,
    /// The code-owned section used with these split body bytes; absent on legacy captures.
    pub section_source_hash: Option<String>,
}

/// Capture the built-in source for composition, rendering and revision hashing.
pub fn capture_role_sources(
    inputs: &RoleRootInputs,
    role: &str,
) -> Result<Option<CapturedSourceSet>, CatalogFailure> {
    if !is_valid_role_id(role) {
        return Err(CatalogFailure {
            code: template_codes::PARSE_FAILURE,
            message: format!("invalid catalog role `{role}`"),
            details: json!({ "failure_class": failure_class::PERSONA_ID_INVALID }),
        });
    }

    let roots = resolve_role_layers(inputs, role).map_err(|error| CatalogFailure {
        code: template_codes::PARSE_FAILURE,
        message: error.to_string(),
        details: json!({ "failure_class": failure_class::PERSONA_ID_INVALID }),
    })?;

    if roots.is_empty() {
        return Ok(None);
    }

    let mut layers = Vec::with_capacity(roots.len());

    for layer in roots {
        let RoleLayerRoot::Embedded { persona_md, .. } = &layer.root else {
            unreachable!("built-in resolution yields embedded roots only")
        };
        let bytes = persona_md.as_bytes().to_vec();

        if bytes.len() > SOURCE_BYTES_LIMIT {
            return Err(CatalogFailure {
                code: template_codes::TEMPLATE_LIMIT,
                message: format!(
                    "{} PERSONA.md is {} bytes; limit is {SOURCE_BYTES_LIMIT}",
                    layer.origin,
                    bytes.len()
                ),
                details: json!({ "limit": "source_bytes" }),
            });
        }

        if persona_md.contains(REJECTED_CHARACTER) {
            return Err(CatalogFailure {
                code: template_codes::TEXT_FORBIDDEN_CHAR,
                message: format!("{} PERSONA.md contains forbidden U+2014", layer.origin),
                details: json!({}),
            });
        }

        layers.push(CapturedLayer {
            tier: layer.tier,
            origin: layer.origin,
            root: layer.root,
            persona_md_bytes: bytes,
            fragments: BTreeMap::new(),
        });
    }

    Ok(Some(CapturedSourceSet {
        role: role.to_string(),
        layers,
        section_source_hash: super::contract::sections::ContractSection::for_role(role)
            .map(|section| section.source_hash()),
    }))
}
