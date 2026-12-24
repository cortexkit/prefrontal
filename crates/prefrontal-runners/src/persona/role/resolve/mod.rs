//! Role resolution, composition, and dispatch-unit short-circuit.
//!
//! Composition, reference validation, revision preparation, and rendering all
//! consume the captured source set without re-reading the filesystem.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};

use serde_json::{json, Value};

use super::capture::{capture_role_sources, CapturedSourceSet};
use super::roots::{
    role_layer_logical_path, ResolvedRoleLayer, RoleLayerRoot, RoleRootInputs, RoleTier,
};
use crate::persona::catalog::{CatalogFailure, LoadedCatalogRole};
use crate::persona::manifest::{
    compose_catalog_manifest, failure_class, parse_catalog_manifest_layer, split_frontmatter,
    CatalogManifest, CatalogManifestLayer, CatalogTier, ToolCatalog,
};
use crate::persona::revision::{
    LayerSourcePayload, PreparedSourceRevision, RevisionFailure, SourceLayerDigest,
    SourceLayerKind, SourceRevisionPayload,
};
use crate::persona::template::{codes as template_codes, TemplateBundle};
use crate::persona::wire::PersonaCorrelation;

static SERVED_DISPATCH_CACHE: OnceLock<Mutex<HashMap<(String, String), Value>>> = OnceLock::new();

/// Derive the dispatch-unit key from wire correlation.
///
/// Only session_id (or invocation_id) identifies the unit; turn_id is strictly
/// excluded from the key and short-circuit.
pub fn dispatch_unit_key(correlation: &PersonaCorrelation) -> String {
    super::pin::RolePinKey::from_correlation(correlation).as_key_str()
}

pub fn get_served_dispatch_material(unit_key: &str, role: &str) -> Option<Value> {
    prefrontal_core::held_memory::once("persona.served_dispatches", &SERVED_DISPATCH_CACHE)
        .lock()
        .ok()?
        .get(&(unit_key.to_string(), role.to_string()))
        .cloned()
}

pub fn record_served_dispatch_material(unit_key: &str, role: &str, response: Value) {
    if let Ok(mut cache) =
        prefrontal_core::held_memory::once("persona.served_dispatches", &SERVED_DISPATCH_CACHE)
            .lock()
    {
        cache.insert((unit_key.to_string(), role.to_string()), response);
    }
}

/// Drop every served entry for one dispatch unit; the unit's frame has ended.
pub fn forget_served_dispatch_unit(unit_key: &str) {
    if let Ok(mut cache) =
        prefrontal_core::held_memory::once("persona.served_dispatches", &SERVED_DISPATCH_CACHE)
            .lock()
    {
        cache.retain(|(key, _), _| key != unit_key);
    }
}

pub fn clear_served_dispatch_cache() {
    if let Ok(mut cache) =
        prefrontal_core::held_memory::once("persona.served_dispatches", &SERVED_DISPATCH_CACHE)
            .lock()
    {
        cache.clear();
    }
}

/// A loaded role composed from its captured source set.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedRole {
    pub role: String,
    pub manifest: CatalogManifest,
    pub templates: TemplateBundle,
    pub layer_origins: Vec<String>,
    pub capture: CapturedSourceSet,
}

impl LoadedRole {
    pub(super) fn contract_section(&self) -> Option<super::contract::sections::ContractSection> {
        self.capture.section_source_hash.as_ref()?;
        super::contract::sections::ContractSection::for_role(&self.role)
    }

    /// Render the role body and its code-owned section as separate templates.
    pub fn render_material(
        &self,
        context: &serde_json::Value,
    ) -> Result<String, crate::persona::template::TemplateFailure> {
        let Some(section) = self.contract_section() else {
            return self.templates.render(context);
        };
        let body = self.templates.render(context).map_err(|error| {
            if error.code == template_codes::TEMPLATE_LIMIT
                && error.details["limit"] == "rendered_bytes"
            {
                super::contract::sections::material_too_large()
            } else {
                error
            }
        })?;
        section.render_joined(body, &self.templates.context_version, context)
    }
}

impl From<LoadedRole> for LoadedCatalogRole {
    fn from(loaded: LoadedRole) -> Self {
        Self {
            role: loaded.role,
            manifest: loaded.manifest,
            templates: loaded.templates,
            layer_origins: loaded.layer_origins,
            skills: Vec::new(),
            capture: crate::persona::role::capture::CapturedSourceSet {
                role: loaded.capture.role,
                section_source_hash: loaded.capture.section_source_hash,
                layers: loaded
                    .capture
                    .layers
                    .into_iter()
                    .map(|layer| crate::persona::role::capture::CapturedLayer {
                        tier: CatalogTier::Registry,
                        origin: layer.origin,
                        root: match layer.root {
                            RoleLayerRoot::Embedded { role, persona_md } => {
                                crate::persona::catalog::CatalogLayerRoot::Embedded {
                                    role,
                                    persona_md,
                                }
                            }
                            _ => unreachable!("built-in composition accepts only embedded roots"),
                        },
                        persona_md_bytes: layer.persona_md_bytes,
                        fragments: layer.fragments,
                    })
                    .collect(),
            },
        }
    }
}

struct LayerDocument {
    tier: RoleTier,
    origin: String,
    body: String,
    manifest: CatalogManifestLayer,
}

/// Load a built-in role into a `LoadedRole`.
pub fn load_role(
    inputs: &RoleRootInputs,
    role: &str,
    tool_catalog: Option<&ToolCatalog>,
) -> Result<Option<LoadedRole>, CatalogFailure> {
    let capture = capture_role_sources(inputs, role)?;
    match capture {
        Some(capture) => compose_role(capture, tool_catalog).map(Some),
        None => Ok(None),
    }
}

/// Compose a built-in role strictly from its captured source set.
pub fn compose_role(
    capture: CapturedSourceSet,
    tool_catalog: Option<&ToolCatalog>,
) -> Result<LoadedRole, CatalogFailure> {
    let mut documents = Vec::with_capacity(capture.layers.len());

    for (index, layer) in capture.layers.iter().enumerate() {
        if layer.tier != RoleTier::Base || !matches!(layer.root, RoleLayerRoot::Embedded { .. }) {
            return Err(CatalogFailure {
                code: template_codes::PARSE_FAILURE,
                message: "This captured role source isn't prefrontal's built-in base, so the built-in role composer can't render it.".to_string(),
                details: json!({ "tier": layer.tier }),
            });
        }
        let raw = std::str::from_utf8(&layer.persona_md_bytes).map_err(|error| CatalogFailure {
            code: template_codes::PARSE_FAILURE,
            message: format!("{} PERSONA.md is not valid UTF-8: {error}", layer.origin),
            details: json!({ "failure_class": failure_class::MANIFEST_UNREADABLE }),
        })?;

        let (frontmatter, body) = split_frontmatter(raw).map_err(|f| CatalogFailure {
            code: template_codes::PARSE_FAILURE,
            message: f.message,
            details: json!({ "failure_class": f.failure_class }),
        })?;

        let manifest = parse_catalog_manifest_layer(
            &frontmatter,
            &capture.role,
            tool_catalog,
            CatalogTier::Registry,
            index == 0,
        )
        .map_err(|f| CatalogFailure {
            code: template_codes::PARSE_FAILURE,
            message: f.message,
            details: json!({ "failure_class": f.failure_class }),
        })?;

        if index == 0 && body.trim().is_empty() {
            return Err(CatalogFailure {
                code: template_codes::PARSE_FAILURE,
                message: "lowest catalog layer must contain a template body".to_string(),
                details: json!({ "failure_class": failure_class::EMPTY_PROMPT }),
            });
        }

        documents.push(LayerDocument {
            tier: layer.tier,
            origin: layer.origin.clone(),
            body,
            manifest,
        });
    }

    let layers_manifests = documents
        .iter()
        .map(|document| document.manifest.clone())
        .collect::<Vec<_>>();
    let manifest =
        compose_catalog_manifest(&capture.role, &layers_manifests).map_err(|f| CatalogFailure {
            code: template_codes::PARSE_FAILURE,
            message: f.message,
            details: json!({ "failure_class": f.failure_class }),
        })?;

    let mut templates = compose_role_templates(&capture.role, &manifest, &documents, &capture)?;
    templates.contract_presence_in_section =
        capture.section_source_hash.is_some() && capture.role == "athena.panel_member";

    Ok(LoadedRole {
        role: capture.role.clone(),
        manifest,
        templates,
        layer_origins: documents
            .iter()
            .map(|document| document.origin.clone())
            .collect(),
        capture,
    })
}

fn compose_role_templates(
    role: &str,
    manifest: &CatalogManifest,
    documents: &[LayerDocument],
    capture: &CapturedSourceSet,
) -> Result<TemplateBundle, CatalogFailure> {
    let mut bundle = TemplateBundle::new(String::new());
    let mut previous: Option<String> = None;

    for document in documents {
        if document.body.trim().is_empty() {
            continue;
        }
        let name = format!("_layer:{}", document.tier.as_str());
        let parent = document.manifest.extends.as_ref().map(|extends| {
            documents.iter().find(|candidate| extends.tier == CatalogTier::Registry && !candidate.body.trim().is_empty())
                .map(|candidate| format!("_layer:{}", candidate.tier.as_str()))
                .ok_or_else(|| CatalogFailure {
                    code: template_codes::PARSE_FAILURE,
                    message: format!("declared extends tier `{}` has no template body in scope", extends.tier.as_str()),
                    details: json!({ "failure_class": failure_class::PERSONA_MANIFEST_INCLUDE_INVALID }),
                })
        }).transpose()?
        // Undeclared inheritance retains the existing immediate-parent default.
        .or_else(|| previous.clone());
        let body = crate::persona::template::bind_extends(&document.body, role, parent.as_deref())
            .map_err(|failure| CatalogFailure {
                code: failure.code,
                message: failure.message,
                details: failure.details,
            })?;
        if let Some(parent) = parent {
            bundle.allowed_extends.insert(parent);
        }
        bundle.add_source(name.clone(), body);
        previous = Some(name);
    }

    let entry = previous.ok_or_else(|| CatalogFailure {
        code: template_codes::PARSE_FAILURE,
        message: "composed catalog has no template body".to_string(),
        details: json!({ "failure_class": failure_class::EMPTY_PROMPT }),
    })?;
    bundle.entry = entry.clone();

    // Compose fragments from captured layers (no filesystem reads)
    for fragment in &manifest.fragments {
        let mut found = None;
        for layer in capture.layers.iter().rev() {
            if let Some(frag_bytes) = layer.fragments.get(fragment) {
                let text = std::str::from_utf8(frag_bytes).map_err(|error| CatalogFailure {
                    code: template_codes::PARSE_FAILURE,
                    message: format!("fragment `{fragment}` is not valid UTF-8: {error}"),
                    details: json!({ "failure_class": failure_class::MANIFEST_UNREADABLE }),
                })?;
                found = Some(text.to_string());
                break;
            }
        }
        let Some(source) = found else {
            return Err(CatalogFailure {
                code: template_codes::PARSE_FAILURE,
                message: format!("declared fragment `{fragment}` has no source file"),
                details: json!({ "failure_class": failure_class::PERSONA_MANIFEST_INCLUDE_INVALID }),
            });
        };
        bundle.allowed_includes.insert(fragment.clone());
        bundle.add_source(fragment.clone(), source);
    }

    if !manifest.disabled_blocks.is_empty() {
        let source = bundle
            .sources
            .get_mut(&entry)
            .expect("entry source was inserted");
        for block in &manifest.disabled_blocks {
            source.push_str(&format!("\n{{% block {block} %}}{{% endblock %}}"));
        }
    }

    Ok(bundle)
}

/// Prepare a loaded role into its canonical source revision payload and hash.
///
/// CRITICAL: All layer file digests and source payloads are computed strictly
/// from `loaded.capture` in memory, with NO post-capture filesystem re-read.
pub fn prepare_role_revision(
    inputs: &RoleRootInputs,
    loaded: &LoadedRole,
) -> Result<PreparedSourceRevision, RevisionFailure> {
    if loaded.capture.layers.is_empty() {
        return Err(RevisionFailure::new("loaded role has no source layers"));
    }

    let templates = loaded.templates.clone();
    templates
        .validate()
        .map_err(|failure| RevisionFailure::new(failure.message))?;

    let mut files_by_layer = loaded
        .capture
        .layers
        .iter()
        .map(|layer| vec![("PERSONA.md".to_string(), layer.persona_md_bytes.clone())])
        .collect::<Vec<_>>();
    let closure = templates
        .source_closure()
        .map_err(|failure| RevisionFailure::new(failure.message))?;
    for fragment in loaded
        .manifest
        .fragments
        .iter()
        .filter(|fragment| closure.contains(*fragment))
    {
        let (owner, bytes) = loaded
            .capture
            .layers
            .iter()
            .enumerate()
            .rev()
            .find_map(|(index, layer)| {
                layer
                    .fragments
                    .get(fragment)
                    .map(|bytes| (index, bytes.clone()))
            })
            .ok_or_else(|| {
                RevisionFailure::new(format!(
                    "declared fragment `{fragment}` has no captured source file"
                ))
            })?;
        files_by_layer[owner].push((format!("fragments/{fragment}.md"), bytes));
    }

    let mut layers = Vec::with_capacity(loaded.capture.layers.len());
    for (captured_layer, files) in loaded.capture.layers.iter().zip(files_by_layer) {
        let resolved_ref = ResolvedRoleLayer {
            tier: captured_layer.tier,
            origin: captured_layer.origin.clone(),
            root: captured_layer.root.clone(),
        };
        let logical_path = role_layer_logical_path(inputs, &loaded.role, &resolved_ref);
        let layer_payload =
            LayerSourcePayload::from_files(CatalogTier::Registry, logical_path.clone(), files)?;

        layers.push(SourceLayerDigest {
            tier: captured_layer.tier.as_str().to_string(),
            logical_path,
            sha256: layer_payload.sha256(),
            source_kind: Some(SourceLayerKind::Embedded),
        });
    }

    let payload = SourceRevisionPayload::new(
        loaded.role.clone(),
        layers,
        &loaded.manifest,
        Vec::new(),
        Vec::new(),
    )?;

    let source_revision_hash = payload.source_revision_hash();
    Ok(PreparedSourceRevision {
        payload,
        source_revision_hash,
        templates,
    })
}
