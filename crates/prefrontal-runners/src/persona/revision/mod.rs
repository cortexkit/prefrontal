//! Canonical persona source, layer, and material identities.
//!
//! Each payload has a published JSON framing. Hashes are taken over RFC 8785
//! bytes so callers never invent separators or rely on filesystem path spelling.

mod catalog_pin;

pub use catalog_pin::{
    CatalogBuiltinDigest, CatalogPackageDigest, CatalogRevisionCapabilities, CatalogRevisionPin,
};

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex, OnceLock};

use prefrontal_core::rfc8785::{canonical_json, sha256_hex_utf8};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::catalog::{CatalogFailure, CatalogRootInputs, LoadedCatalogRole, ResolvedCatalogLayer};
use super::manifest::{CatalogManifest, CatalogTier, ManifestFailure};
use super::template::TemplateBundle;
use crate::knowhow;

pub const PERSONA_SOURCE_REVISION_V1: &str = "persona-source-revision/v1";
pub const PERSONA_LAYER_SOURCE_V1: &str = "persona-layer-source/v1";
pub const PERSONA_MATERIAL_V1: &str = "persona-material/v1";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LayerFileDigest {
    pub logical_path: String,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LayerSourcePayload {
    pub schema: String,
    pub tier: String,
    pub logical_path: String,
    pub files: Vec<LayerFileDigest>,
}

impl LayerSourcePayload {
    pub fn from_files(
        tier: CatalogTier,
        logical_path: impl Into<String>,
        files: impl IntoIterator<Item = (String, Vec<u8>)>,
    ) -> Result<Self, RevisionFailure> {
        let logical_path = logical_path.into();
        validate_logical_path(&logical_path)?;
        let mut files = files
            .into_iter()
            .map(|(logical_path, bytes)| {
                validate_logical_path(&logical_path)?;
                Ok(LayerFileDigest {
                    logical_path,
                    sha256: sha256_hex_bytes(&bytes),
                })
            })
            .collect::<Result<Vec<_>, RevisionFailure>>()?;
        files.sort_by(|left, right| left.logical_path.cmp(&right.logical_path));
        if files.is_empty()
            || files
                .windows(2)
                .any(|pair| pair[0].logical_path == pair[1].logical_path)
        {
            return Err(RevisionFailure::new(
                "layer files must be a non-empty set of unique logical paths",
            ));
        }
        Ok(Self {
            schema: PERSONA_LAYER_SOURCE_V1.to_string(),
            tier: tier.as_str().to_string(),
            logical_path,
            files,
        })
    }

    pub fn canonical_json(&self) -> String {
        canonical_value(self)
    }

    pub fn sha256(&self) -> String {
        sha256_hex_utf8(&self.canonical_json())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceLayerKind {
    Embedded,
    Filesystem,
    /// A package from the catalog, never an input to boot activation.
    Catalog,
    /// An approved, immutable package kept in the agent's workspace.
    LocalPackage,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceLayerDigest {
    pub tier: String,
    pub logical_path: String,
    pub sha256: String,
    /// Older revisions did not distinguish a binary base from a fetched
    /// registry bundle. Missing provenance must never authorize boot activation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_kind: Option<SourceLayerKind>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResolvedSkillDigest {
    pub name: String,
    pub version: String,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceRevisionPayload {
    pub schema: String,
    pub role: String,
    pub layers: Vec<SourceLayerDigest>,
    pub manifest: Value,
    pub extends: Vec<String>,
    pub skills: Vec<ResolvedSkillDigest>,
    /// Catalog provenance, omitted entirely for built-in and filesystem revisions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub catalog_pin: Option<CatalogRevisionPin>,
}

impl SourceRevisionPayload {
    pub fn new(
        role: impl Into<String>,
        layers: Vec<SourceLayerDigest>,
        manifest: &CatalogManifest,
        extends: Vec<String>,
        skills: Vec<ResolvedSkillDigest>,
    ) -> Result<Self, RevisionFailure> {
        let role = role.into();
        if !super::manifest::is_valid_persona_id(&role) || layers.is_empty() {
            return Err(RevisionFailure::new(
                "source revision requires a valid role and at least one layer",
            ));
        }
        let expected_order = layers
            .iter()
            .filter_map(|layer| tier_rank(&layer.tier))
            .collect::<Vec<_>>();
        if expected_order.len() != layers.len()
            || expected_order.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(RevisionFailure::new(
                "source revision layers must follow registry-to-agent resolution order",
            ));
        }
        Ok(Self {
            schema: PERSONA_SOURCE_REVISION_V1.to_string(),
            role,
            layers,
            manifest: manifest.canonical_value(),
            extends,
            skills,
            catalog_pin: None,
        })
    }

    /// Builds a source revision from a canonical catalog pin. The chain lives
    /// in `catalog_pin`, so payload `extends` stays empty.
    pub fn new_catalog(
        role: impl Into<String>,
        embedded_registry_layer: Option<SourceLayerDigest>,
        manifest: &CatalogManifest,
        mut builtin_skills: Vec<ResolvedSkillDigest>,
        catalog_pin: CatalogRevisionPin,
    ) -> Result<Self, RevisionFailure> {
        let layers = catalog_pin.layer_digests(embedded_registry_layer)?;
        builtin_skills.extend(catalog_pin.skills.iter().map(|pin| {
            ResolvedSkillDigest {
                name: pin.name.clone(),
                version: pin.version.clone(),
                sha256: pin
                    .content_sha256
                    .as_ref()
                    .unwrap_or(&pin.archive_sha256)
                    .clone(),
            }
        }));
        let mut payload = Self::new(role, layers, manifest, Vec::new(), builtin_skills)?;
        payload.catalog_pin = Some(catalog_pin);
        Ok(payload)
    }

    pub fn canonical_json(&self) -> String {
        canonical_value(self)
    }

    pub fn source_revision_hash(&self) -> String {
        sha256_hex_utf8(&self.canonical_json())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaterialPayload {
    pub schema: String,
    pub source_revision_hash: String,
    pub context_hash: String,
    pub bytes_utf8: String,
}

impl MaterialPayload {
    pub fn new(
        source_revision_hash: impl Into<String>,
        context_hash: impl Into<String>,
        bytes_utf8: impl Into<String>,
    ) -> Self {
        Self {
            schema: PERSONA_MATERIAL_V1.to_string(),
            source_revision_hash: source_revision_hash.into(),
            context_hash: context_hash.into(),
            bytes_utf8: bytes_utf8.into(),
        }
    }

    pub fn canonical_json(&self) -> String {
        canonical_value(self)
    }

    pub fn material_hash(&self) -> String {
        sha256_hex_utf8(&self.canonical_json())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredTemplateBundle {
    pub entry: String,
    pub sources: BTreeMap<String, String>,
    pub allowed_includes: BTreeSet<String>,
    pub allowed_extends: BTreeSet<String>,
}

impl From<&TemplateBundle> for StoredTemplateBundle {
    fn from(bundle: &TemplateBundle) -> Self {
        Self {
            entry: bundle.entry.clone(),
            sources: bundle.sources.clone(),
            allowed_includes: bundle.allowed_includes.clone(),
            allowed_extends: bundle.allowed_extends.clone(),
        }
    }
}

impl From<StoredTemplateBundle> for TemplateBundle {
    fn from(bundle: StoredTemplateBundle) -> Self {
        Self {
            entry: bundle.entry,
            sources: bundle.sources,
            allowed_includes: bundle.allowed_includes,
            allowed_extends: bundle.allowed_extends,
            ..Self::default()
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedSourceRevision {
    pub payload: SourceRevisionPayload,
    pub source_revision_hash: String,
    pub templates: TemplateBundle,
}

impl PreparedSourceRevision {
    pub fn template_bundle_json(&self) -> String {
        canonical_value(&StoredTemplateBundle::from(&self.templates))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevisionFailure {
    pub message: String,
}

impl RevisionFailure {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl std::fmt::Display for RevisionFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for RevisionFailure {}

impl From<CatalogFailure> for RevisionFailure {
    fn from(failure: CatalogFailure) -> Self {
        Self::new(failure.message)
    }
}

impl From<ManifestFailure> for RevisionFailure {
    fn from(failure: ManifestFailure) -> Self {
        Self::new(failure.message)
    }
}

pub fn prepare_loaded_revision(
    inputs: &CatalogRootInputs,
    loaded: &LoadedCatalogRole,
) -> Result<PreparedSourceRevision, RevisionFailure> {
    let roots = &loaded.capture.layers;
    if roots.is_empty() {
        return Err(RevisionFailure::new(
            "loaded catalog role has no source layers",
        ));
    }
    let templates = loaded.templates.clone();
    let skills = loaded.skills.clone();
    templates
        .validate()
        .map_err(|failure| RevisionFailure::new(failure.message))?;

    let closure = templates
        .source_closure()
        .map_err(|failure| RevisionFailure::new(failure.message))?;
    let mut layers = Vec::with_capacity(roots.len());
    for root in roots.iter() {
        let mut files = vec![("PERSONA.md".to_string(), root.persona_md_bytes.clone())];
        for (fragment, bytes) in &root.fragments {
            if closure.contains(fragment) {
                files.push((format!("fragments/{fragment}.md"), bytes.clone()));
            }
        }
        let resolved = ResolvedCatalogLayer {
            tier: root.tier,
            origin: root.origin.clone(),
            root: root.root.clone(),
        };
        let logical_path = layer_logical_path(inputs, &loaded.role, &resolved);
        let layer = LayerSourcePayload::from_files(root.tier, logical_path.clone(), files)?;
        layers.push(SourceLayerDigest {
            tier: root.tier.as_str().to_string(),
            logical_path,
            sha256: layer.sha256(),
            source_kind: Some(match root.root {
                super::catalog::CatalogLayerRoot::Embedded { .. } => SourceLayerKind::Embedded,
                super::catalog::CatalogLayerRoot::Filesystem(_) => SourceLayerKind::Filesystem,
            }),
        });
    }
    let payload = SourceRevisionPayload::new(
        loaded.role.clone(),
        layers,
        &loaded.manifest,
        Vec::new(),
        skills,
    )?;
    let source_revision_hash = payload.source_revision_hash();
    Ok(PreparedSourceRevision {
        payload,
        source_revision_hash,
        templates,
    })
}

pub fn resolve_skill_includes(
    project_root: Option<&Path>,
    manifest: &CatalogManifest,
    templates: &mut TemplateBundle,
) -> Result<Vec<ResolvedSkillDigest>, RevisionFailure> {
    let closure = templates
        .source_closure()
        .map_err(|failure| RevisionFailure::new(failure.message))?;
    let mut skills = Vec::new();
    for skill_ref in &manifest.skills {
        let logical_id = format!("skill:{}", skill_ref.id);
        if !closure.contains(&logical_id) {
            continue;
        }
        let skill = knowhow::find_skill(project_root, &skill_ref.id).ok_or_else(|| {
            RevisionFailure::new(format!(
                "resolved skill include `{logical_id}` was not found"
            ))
        })?;
        let source_path = skill.root.join("SKILL.md");
        let source_bytes = std::fs::read(&source_path).map_err(|error| {
            RevisionFailure::new(format!("cannot read {}: {error}", source_path.display()))
        })?;
        let source_text = String::from_utf8(source_bytes.clone())
            .map_err(|_| RevisionFailure::new(format!("{} is not UTF-8", source_path.display())))?;
        let version = skill_version(&source_text).ok_or_else(|| {
            RevisionFailure::new(format!(
                "resolved skill include `{logical_id}` is missing a version"
            ))
        })?;
        templates.allowed_includes.insert(logical_id.clone());
        let (_, body) = super::manifest::split_frontmatter(&source_text)?;
        templates.add_source(logical_id, body);
        skills.push(ResolvedSkillDigest {
            name: skill.id,
            version,
            sha256: sha256_hex_bytes(&source_bytes),
        });
    }
    Ok(skills)
}

fn skill_version(source: &str) -> Option<String> {
    let mut lines = source.lines();
    if lines.next()?.trim() != "---" {
        return None;
    }
    for line in lines {
        if line.trim() == "---" {
            break;
        }
        if let Some(value) = line.trim().strip_prefix("version:") {
            let value = value.trim().trim_matches(['\'', '"']);
            if !value.is_empty() {
                return Some(value.to_string());
            }
        }
    }
    None
}

fn layer_logical_path(
    inputs: &CatalogRootInputs,
    role: &str,
    layer: &ResolvedCatalogLayer,
) -> String {
    match layer.tier {
        CatalogTier::Registry => format!("personas/registry/{role}"),
        CatalogTier::Global => format!("personas/global/{role}"),
        CatalogTier::Workspace => format!(
            "workspaces/{}/personas/{role}",
            inputs.workspace_id.as_deref().unwrap_or("unknown")
        ),
        CatalogTier::Project => format!("projects/current/personas/{role}"),
        CatalogTier::Agent => format!(
            "agents/{}/personas/{role}",
            inputs.agent_id.as_deref().unwrap_or("unknown")
        ),
    }
}

fn validate_logical_path(path: &str) -> Result<(), RevisionFailure> {
    if path.is_empty()
        || path.starts_with('/')
        || path.ends_with('/')
        || path
            .split('/')
            .any(|segment| segment.is_empty() || matches!(segment, "." | ".."))
    {
        return Err(RevisionFailure::new(format!(
            "`{path}` is not a canonical logical path"
        )));
    }
    Ok(())
}

fn tier_rank(tier: &str) -> Option<usize> {
    match tier {
        "base" | "registry" => Some(0),
        "global" => Some(1),
        "workspace" => Some(2),
        "project" => Some(3),
        "agent" => Some(4),
        _ => None,
    }
}

pub fn sha256_hex_bytes(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn canonical_value(value: &impl Serialize) -> String {
    canonical_json(&serde_json::to_value(value).expect("payload serialization is infallible"))
        .expect("persona payloads contain only canonical JSON values")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedMaterial {
    pub bytes_utf8: String,
    pub material_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderCacheError(pub String);

type CacheCell = OnceLock<Result<Arc<RenderedMaterial>, RenderCacheError>>;
type CacheKey = (String, String, String);

/// Number of rendered `(revision, context, contract)` entries one `RenderCache`
/// keeps. Each flush, first serve, or boot activation writes its renders to the
/// persona ledger, so the cache only saves re-rendering unchanged source and
/// collapses concurrent renders of one key. Every superseded catalog revision
/// would otherwise stay in memory for the life of the process.
pub const RENDER_CACHE_CAPACITY: usize = 256;

#[derive(Debug)]
struct CacheEntry {
    cell: Arc<CacheCell>,
    last_used: u64,
}

#[derive(Debug, Default)]
struct CacheEntries {
    map: BTreeMap<CacheKey, CacheEntry>,
    clock: u64,
}

impl prefrontal_core::held_memory::HeldBytes for CacheEntries {
    fn held_bytes(&self, meter: &mut prefrontal_core::held_memory::Meter) -> usize {
        let pair = std::mem::size_of::<(CacheKey, CacheEntry)>();
        let content = |(key, entry): (&CacheKey, &CacheEntry)| {
            let material = match entry.cell.get() {
                Some(Ok(material)) => {
                    material.bytes_utf8.held_bytes(meter) + material.material_hash.held_bytes(meter)
                }
                Some(Err(RenderCacheError(error))) => error.held_bytes(meter),
                None => 0,
            };
            key.held_bytes(meter) + material
        };
        prefrontal_core::held_memory::btree_nodes(self.map.len(), pair)
            + self.map.iter().map(content).sum::<usize>()
    }
}

impl prefrontal_core::held_memory::Collection for CacheEntries {
    fn entries(&self) -> usize {
        self.map.len()
    }
}

/// Process-local single-flight for the exact durable cache key. The API accepts no
/// skill bytes or other input: all source material identity is already represented
/// by `source_revision_hash`.
///
/// The cache evicts least recently used entries to stay within `capacity`. It
/// cannot ask the ledger which revisions are still active or pinned, and it does
/// not need to: an evicted key simply renders again from the same source,
/// producing the same bytes. An entry some caller still holds (it is rendering
/// or reading it) is never evicted, so concurrent callers of one key still share
/// a single render; if every entry is held, the map can briefly exceed the cap
/// and shrinks on a later insert.
#[derive(Debug)]
pub struct RenderCache {
    entries: Mutex<CacheEntries>,
    capacity: usize,
}

impl RenderCache {
    pub fn held_memory(&self, report: &mut prefrontal_core::held_memory::HeldReport) {
        report.collection("persona.renders", &self.entries);
    }
}

impl Default for RenderCache {
    fn default() -> Self {
        Self::with_capacity(RENDER_CACHE_CAPACITY)
    }
}

impl RenderCache {
    /// A capacity of zero is treated as one, so a lookup always has an entry
    /// to single-flight on.
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            entries: Mutex::new(CacheEntries::default()),
            capacity: capacity.max(1),
        }
    }

    pub fn get_or_render(
        &self,
        source_revision_hash: &str,
        context_hash: &str,
        render: impl FnOnce() -> Result<String, RenderCacheError>,
    ) -> Result<Arc<RenderedMaterial>, RenderCacheError> {
        self.get_or_render_with_contract(source_revision_hash, context_hash, "", render)
    }

    pub fn get_or_render_with_contract(
        &self,
        source_revision_hash: &str,
        context_hash: &str,
        contract_hash: &str,
        render: impl FnOnce() -> Result<String, RenderCacheError>,
    ) -> Result<Arc<RenderedMaterial>, RenderCacheError> {
        let key = (
            source_revision_hash.to_string(),
            context_hash.to_string(),
            contract_hash.to_string(),
        );
        let cell = self.cell_for(key.clone());
        let result = cell
            .get_or_init(|| {
                let bytes_utf8 = render()?;
                let material_hash = if contract_hash.is_empty() {
                    MaterialPayload::new(source_revision_hash, context_hash, bytes_utf8.clone())
                        .material_hash()
                } else {
                    crate::persona::role::cache_identity::role_material_hash(
                        source_revision_hash,
                        context_hash,
                        contract_hash,
                        &bytes_utf8,
                    )
                };
                Ok(Arc::new(RenderedMaterial {
                    bytes_utf8,
                    material_hash,
                }))
            })
            .clone();
        if result.is_err() {
            self.forget_failed(&key, &cell);
        }
        result
    }

    /// A failed render is not cached: the render closure can fail for reasons
    /// the cache key does not capture. Once the failed cell is removed, a later
    /// lookup of the key renders again instead of replaying the old error;
    /// callers that reached the failed cell before its removal still receive
    /// its error. The entry is removed only if it is still the failed cell, so
    /// a fresh cell another caller created after an earlier removal is left
    /// alone.
    fn forget_failed(&self, key: &CacheKey, cell: &Arc<CacheCell>) {
        let mut entries = self.entries.lock().expect("render cache poisoned");
        if entries
            .map
            .get(key)
            .is_some_and(|entry| Arc::ptr_eq(&entry.cell, cell))
        {
            entries.map.remove(key);
        }
    }

    pub fn len(&self) -> usize {
        self.entries
            .lock()
            .expect("render cache poisoned")
            .map
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the shared cell for `key`, marking it most recently used, then
    /// evicts least recently used entries that nobody else holds while the map
    /// is over capacity. If every entry is held it stays over capacity.
    fn cell_for(&self, key: CacheKey) -> Arc<CacheCell> {
        let mut entries = self.entries.lock().expect("render cache poisoned");
        entries.clock += 1;
        let now = entries.clock;
        let entry = entries.map.entry(key).or_insert_with(|| CacheEntry {
            cell: Arc::new(OnceLock::new()),
            last_used: now,
        });
        entry.last_used = now;
        // The clone keeps the returned cell's count above one, so the loop
        // below can never evict the entry this call is about to use.
        let cell = Arc::clone(&entry.cell);
        while entries.map.len() > self.capacity {
            // A count above one means some caller still holds the cell, for
            // example while it renders. Evicting it would let the next lookup
            // of that key create a second cell and render a second time.
            let victim = entries
                .map
                .iter()
                .filter(|(_, entry)| Arc::strong_count(&entry.cell) == 1)
                .min_by_key(|(_, entry)| entry.last_used)
                .map(|(key, _)| key.clone());
            match victim {
                Some(victim) => {
                    entries.map.remove(&victim);
                }
                None => break,
            }
        }
        cell
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    use super::*;
    use crate::catalog_generation::{CatalogPin, PackageKind};
    use crate::persona::manifest::{
        ActivationContext, ActivationTarget, CatalogFlowRef, Lifecycle, ModelRecommendations,
        PersonaActivation, PersonaIdentity, PersonaIdentitySource, Routing,
    };

    fn manifest() -> CatalogManifest {
        CatalogManifest {
            name: "mason".into(),
            version: 1,
            display_name: "Mason".into(),
            lifecycle: Lifecycle::Both,
            routing: Routing { iq: 70, eq: 60 },
            tools: vec!["read".into()],
            options: vec![],
            model_recommendations: Some(ModelRecommendations {
                models: vec!["openai/gpt-5.6".into()],
                providers: Vec::new(),
                families: Vec::new(),
            }),
            skills: Vec::new(),
            skill_settings: Vec::new(),
            resolved_skills: Vec::new(),
            capabilities: Vec::new(),
            embedded_capability_defaults: Default::default(),
            identity: PersonaIdentity {
                source: PersonaIdentitySource::Registry,
            },
            fragments: Vec::new(),
            activation: PersonaActivation {
                target: ActivationTarget::Role,
                contexts: vec![ActivationContext {
                    model_family: "gpt".into(),
                    harness: "opencode".into(),
                }],
                name: None,
            },
            requires: Vec::new(),
            extends: None,
            release: Some("1.0.0".into()),
            disabled_blocks: Vec::new(),
            flows: Vec::new(),
        }
    }

    #[test]
    fn published_payload_fixtures_pin_exact_canonical_bytes() {
        let layer = LayerSourcePayload::from_files(
            CatalogTier::Registry,
            "personas/registry/mason",
            [
                ("PERSONA.md".to_string(), b"persona\n".to_vec()),
                ("fragments/work.md".to_string(), b"work\n".to_vec()),
            ],
        )
        .unwrap();
        assert_eq!(
            layer.canonical_json(),
            include_str!("../../../../prefrontal-core-module/src/persona/revision/fixtures/persona-layer-source-v1.json").trim_end()
        );
        let source = SourceRevisionPayload::new(
            "mason",
            vec![
                SourceLayerDigest {
                    tier: "registry".into(),
                    logical_path: "personas/registry/mason".into(),
                    sha256: layer.sha256(),
                    source_kind: None,
                },
                SourceLayerDigest {
                    tier: "global".into(),
                    logical_path: "personas/global/mason".into(),
                    sha256: "2".repeat(64),
                    source_kind: None,
                },
            ],
            &manifest(),
            Vec::new(),
            vec![ResolvedSkillDigest {
                name: "rust-test-gate".into(),
                version: "1".into(),
                sha256: "1".repeat(64),
            }],
        )
        .unwrap();
        assert_eq!(
            source.canonical_json(),
            include_str!("../../../../prefrontal-core-module/src/persona/revision/fixtures/persona-source-revision-v1.json").trim_end()
        );
        let decoded: SourceRevisionPayload =
            serde_json::from_str(&source.canonical_json()).unwrap();
        assert_eq!(decoded, source);
        // Published before flow references existed: empty flows must not change
        // either the canonical framing or its source identity.
        assert_eq!(
            source.source_revision_hash(),
            "07baae704ecb4ca99b6abeb600f5bf958f0ec15a531432c964011db953d82fae"
        );
        let material = MaterialPayload::new("a".repeat(64), "b".repeat(64), "rendered\n");
        assert_eq!(
            material.canonical_json(),
            include_str!("../../../../prefrontal-core-module/src/persona/revision/fixtures/persona-material-v1.json").trim_end()
        );
    }

    #[test]
    fn catalog_pin_fixture_and_source_bytes_are_independent_of_closure_order() {
        let pin = |name: &str, kind, manifest: &str, archive: &str| CatalogPin {
            incarnation: None,
            name: format!("@test/{name}"),
            version: "1.0.0".into(),
            kind,
            manifest_sha256: manifest.repeat(64),
            archive_sha256: archive.repeat(64),
            github: None,
            publisher_fingerprint: "not in the revision".into(),
            publisher: None,
            root: false,
        };
        let mut closure = [
            pin("base-z", PackageKind::Persona, "0", "a"),
            pin("flow-z", PackageKind::Flow, "1", "b"),
            pin("skill-z", PackageKind::Skill, "2", "c"),
            pin("base-a", PackageKind::Persona, "3", "d"),
            pin("head", PackageKind::Persona, "4", "e"),
            pin("skill-a", PackageKind::Skill, "5", "f"),
            pin("flow-a", PackageKind::Flow, "6", "0"),
            pin("base-m", PackageKind::Persona, "7", "1"),
        ];
        let builtin = SourceLayerDigest {
            tier: "registry".into(),
            logical_path: "personas/registry/alfonso".into(),
            sha256: "9".repeat(64),
            source_kind: Some(SourceLayerKind::Embedded),
        };
        let make_pin = |closure: &[CatalogPin], chain: &[&str]| {
            let find = |name: &str| closure.iter().find(|pin| pin.name == name).unwrap();
            CatalogRevisionPin::new(
                find("@test/head"),
                chain.iter().map(|name| find(name)),
                Some(CatalogBuiltinDigest {
                    role: "alfonso".into(),
                    sha256: builtin.sha256.clone(),
                }),
                closure
                    .iter()
                    .filter(|pin| pin.kind == PackageKind::Skill)
                    .chain([find("@test/skill-z")]),
                closure.iter().filter(|pin| pin.kind == PackageKind::Flow),
                CatalogRevisionCapabilities::new(
                    ["cap/z@1", "cap/a@1", "cap/z@1"].map(str::to_owned).into(),
                    ["cap/y@1", "cap/a@1", "cap/b@1", "cap/y@1"]
                        .map(str::to_owned)
                        .into(),
                ),
                None,
            )
            .unwrap()
        };
        let chain = ["@test/base-z", "@test/base-a", "@test/base-m"];
        let mut manifest = manifest();
        manifest.name = "test.head".into();
        let make_payload = |closure: &[CatalogPin]| {
            SourceRevisionPayload::new_catalog(
                "test.head",
                Some(builtin.clone()),
                &manifest,
                Vec::new(),
                make_pin(closure, &chain),
            )
            .unwrap()
        };
        let payload = make_payload(&closure);
        closure.reverse();
        let reversed = make_payload(&closure);
        let bytes = payload.canonical_json();
        assert_eq!(reversed.canonical_json(), bytes);
        let decoded: SourceRevisionPayload = serde_json::from_str(&bytes).unwrap();
        assert_eq!(decoded, payload);
        let serialized: Value = serde_json::from_str(&bytes).unwrap();
        assert_eq!(
            canonical_value(&serialized["catalog_pin"]),
            include_str!("fixtures/catalog-pin.json").trim_end()
        );
        assert_eq!(serialized["extends"], serde_json::json!([]));
        assert_eq!(payload.layers[0], builtin);
        for (layer, (tier, package, checksum)) in payload.layers[1..].iter().zip([
            ("global", "@test/base-z", "a"),
            ("workspace", "@test/base-a", "d"),
            ("project", "@test/base-m", "1"),
            ("agent", "@test/head", "e"),
        ]) {
            assert_eq!(layer.tier, tier);
            assert_eq!(layer.logical_path, package);
            assert_eq!(layer.sha256, checksum.repeat(64));
            assert_eq!(layer.source_kind, Some(SourceLayerKind::Catalog));
        }
        assert_eq!(payload.layers.len(), 5);
        assert_eq!(serialized["layers"][1]["source_kind"], "catalog");
        assert_eq!(
            payload.skills,
            [("@test/skill-a", "f"), ("@test/skill-z", "c")].map(|(name, archive)| {
                ResolvedSkillDigest {
                    name: name.into(),
                    version: "1.0.0".into(),
                    sha256: archive.repeat(64),
                }
            })
        );

        let direct = make_pin(&closure, &[])
            .layer_digests(Some(builtin.clone()))
            .unwrap();
        assert_eq!(direct.len(), 2);
        assert_eq!(direct[1].tier, "global");
        assert_eq!(direct[1].logical_path, "@test/head");
        assert!(
            make_pin(&closure, &[chain[0], chain[1], chain[2], chain[0]])
                .layer_digests(Some(builtin))
                .is_err()
        );
    }

    #[test]
    fn layer_resolution_order_is_part_of_the_source_revision_bytes() {
        let one = SourceLayerDigest {
            tier: "registry".into(),
            logical_path: "personas/registry/mason".into(),
            sha256: "a".repeat(64),
            source_kind: None,
        };
        let two = SourceLayerDigest {
            tier: "global".into(),
            logical_path: "personas/global/mason".into(),
            sha256: "b".repeat(64),
            source_kind: None,
        };
        let ordered = SourceRevisionPayload::new(
            "mason",
            vec![one.clone(), two.clone()],
            &manifest(),
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        assert!(SourceRevisionPayload::new(
            "mason",
            vec![two, one],
            &manifest(),
            Vec::new(),
            Vec::new(),
        )
        .is_err());
        assert!(ordered.canonical_json().contains("registry"));
    }

    #[test]
    fn resolved_skill_digest_moves_source_identity_not_the_cache_key_shape() {
        let layer = SourceLayerDigest {
            tier: "registry".into(),
            logical_path: "personas/registry/mason".into(),
            sha256: "a".repeat(64),
            source_kind: None,
        };
        let payload = |skill_hash: String| {
            SourceRevisionPayload::new(
                "mason",
                vec![layer.clone()],
                &manifest(),
                Vec::new(),
                vec![ResolvedSkillDigest {
                    name: "rust-test-gate".into(),
                    version: "1".into(),
                    sha256: skill_hash,
                }],
            )
            .unwrap()
        };
        assert_ne!(
            payload("1".repeat(64)).source_revision_hash(),
            payload("2".repeat(64)).source_revision_hash()
        );
    }

    fn source_with_manifest(manifest: &CatalogManifest) -> SourceRevisionPayload {
        // Keep layer digests fixed to prove the composed manifest itself binds
        // flow references, independently of changes to source-file bytes.
        SourceRevisionPayload::new(
            "mason",
            vec![SourceLayerDigest {
                tier: "registry".into(),
                logical_path: "personas/registry/mason".into(),
                sha256: "a".repeat(64),
                source_kind: None,
            }],
            manifest,
            Vec::new(),
            Vec::new(),
        )
        .unwrap()
    }

    #[test]
    fn flow_package_and_version_change_source_revision_hash() {
        let mut manifest = manifest();
        let no_flows = source_with_manifest(&manifest);
        manifest.flows.push(CatalogFlowRef {
            package: "dark-wake".into(),
            version: 4,
            winning_tier: CatalogTier::Registry,
            instance: None,
            need: crate::persona::manifest::PersonaNeed::Mandatory,
        });
        let declared = source_with_manifest(&manifest);
        assert_eq!(
            declared.manifest["flows"],
            serde_json::json!([
                {"package": "dark-wake", "version": 4, "winning_tier": "registry"},
            ])
        );
        assert_ne!(
            no_flows.source_revision_hash(),
            declared.source_revision_hash()
        );
        manifest.flows[0].version = 5;
        let upgraded = source_with_manifest(&manifest);
        assert_ne!(
            declared.source_revision_hash(),
            upgraded.source_revision_hash()
        );
        manifest.flows[0].package = "ci-watch".into();
        assert_ne!(
            upgraded.source_revision_hash(),
            source_with_manifest(&manifest).source_revision_hash()
        );
    }

    #[test]
    fn flow_winning_tier_alone_changes_source_revision_hash() {
        let mut manifest = manifest();
        manifest.flows.push(CatalogFlowRef {
            package: "dark-wake".into(),
            version: 4,
            winning_tier: CatalogTier::Registry,
            instance: None,
            need: crate::persona::manifest::PersonaNeed::Mandatory,
        });
        let embedded = source_with_manifest(&manifest);
        manifest.flows[0].winning_tier = CatalogTier::Project;
        let project = source_with_manifest(&manifest);
        assert_eq!(embedded.layers, project.layers);
        assert_eq!(project.manifest["flows"][0]["winning_tier"], "project");
        assert_ne!(
            embedded.source_revision_hash(),
            project.source_revision_hash()
        );
    }

    #[test]
    fn flow_inherit_remove_and_readd_bind_composed_source_revision() {
        use crate::persona::manifest::{compose_catalog_manifest, parse_catalog_manifest_layer};
        let parse = |tier, source: &str, full| {
            parse_catalog_manifest_layer(
                &source.lines().map(str::to_string).collect::<Vec<_>>(),
                "mason",
                None,
                tier,
                full,
            )
            .unwrap()
        };
        let base = parse(CatalogTier::Registry, "name: mason\nversion: 1\ndisplay_name: Mason\nlifecycle: both\nrouting: {iq: 70, eq: 60}\ntools: []\nidentity: {source: registry}\nactivation:\n  target: role\n  contexts:\n    - model_family: gpt\n      harness: opencode\nflows: [{package: dark-wake, version: 4}]\n", true);
        let inherited = parse(CatalogTier::Global, "name: mason\n", false);
        let empty = parse(CatalogTier::Workspace, "flows: []\n", false);
        let remove = parse(CatalogTier::Project, "flows_remove: [dark-wake]\n", false);
        let readd = parse(
            CatalogTier::Agent,
            "flows: [{package: dark-wake, version: 4}]\n",
            false,
        );
        let composed = |layers: &[crate::persona::manifest::CatalogManifestLayer]| {
            source_with_manifest(&compose_catalog_manifest("mason", layers).unwrap())
        };
        let declared = composed(&[base.clone()]);
        let unchanged = composed(&[base.clone(), inherited, empty]);
        assert_eq!(
            declared.source_revision_hash(),
            unchanged.source_revision_hash()
        );
        let removed = composed(&[base.clone(), remove.clone()]);
        assert!(removed.manifest.get("flows").is_none());
        assert_ne!(
            declared.source_revision_hash(),
            removed.source_revision_hash()
        );
        let readded = composed(&[base, remove, readd]);
        assert_eq!(
            readded.manifest["flows"][0],
            serde_json::json!({"package": "dark-wake", "version": 4, "winning_tier": "agent"})
        );
        assert_ne!(
            removed.source_revision_hash(),
            readded.source_revision_hash()
        );
        assert_ne!(
            declared.source_revision_hash(),
            readded.source_revision_hash()
        );
    }

    #[test]
    fn render_cache_key_is_exactly_revision_and_context_and_single_flighted() {
        let cache = Arc::new(RenderCache::default());
        let calls = Arc::new(AtomicUsize::new(0));
        let mut threads = Vec::new();
        for _ in 0..16 {
            let cache = Arc::clone(&cache);
            let calls = Arc::clone(&calls);
            threads.push(thread::spawn(move || {
                cache
                    .get_or_render(&"a".repeat(64), &"b".repeat(64), || {
                        calls.fetch_add(1, Ordering::SeqCst);
                        thread::sleep(std::time::Duration::from_millis(5));
                        Ok("rendered".to_string())
                    })
                    .unwrap()
            }));
        }
        let values = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(values.iter().all(|value| value.bytes_utf8 == "rendered"));
        assert_eq!(cache.len(), 1);

        // The renderer supplies skill content, but the cache key contains only the
        // source revision and context hashes.
        let mut external_skill_bytes = "changed after flush";
        let first = cache
            .get_or_render(&"a".repeat(64), &"b".repeat(64), || {
                Ok(external_skill_bytes.to_string())
            })
            .unwrap();
        external_skill_bytes = "changed again";
        let second = cache
            .get_or_render(&"a".repeat(64), &"b".repeat(64), || {
                Ok(external_skill_bytes.to_string())
            })
            .unwrap();
        assert_eq!(first, second);
        assert_eq!(first.bytes_utf8, "rendered");
    }

    #[test]
    fn render_cache_stays_within_capacity_by_evicting_least_recently_used() {
        let cache = RenderCache::with_capacity(2);
        let calls = AtomicUsize::new(0);
        let render = |revision: &str| {
            cache
                .get_or_render(revision, &"c".repeat(64), || {
                    calls.fetch_add(1, Ordering::SeqCst);
                    Ok(format!("rendered {revision}"))
                })
                .unwrap()
        };
        let first = render("r1");
        render("r2");
        // Touch r1 so r2 is the least recently used entry when r3 arrives.
        assert_eq!(render("r1"), first);
        render("r3");
        assert_eq!(cache.len(), 2);
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // r1 survived, so it is served without rendering again.
        assert_eq!(render("r1"), first);
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // r2 was evicted and renders again, to the same bytes and hash.
        let again = render("r2");
        assert_eq!(calls.load(Ordering::SeqCst), 4);
        assert_eq!(again.bytes_utf8, "rendered r2");
        assert_eq!(
            again.material_hash,
            MaterialPayload::new("r2", &"c".repeat(64), "rendered r2".to_string()).material_hash()
        );
        assert_eq!(cache.len(), 2);

        for index in 0..32 {
            render(&format!("churn-{index}"));
        }
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn render_cache_does_not_keep_a_failed_render() {
        let cache = RenderCache::default();
        let calls = AtomicUsize::new(0);
        let failed = cache.get_or_render("rev", "ctx", || {
            calls.fetch_add(1, Ordering::SeqCst);
            Err(RenderCacheError("render failed".to_string()))
        });
        assert_eq!(failed, Err(RenderCacheError("render failed".to_string())));
        assert!(cache.is_empty());

        let rendered = cache
            .get_or_render("rev", "ctx", || {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok("recovered".to_string())
            })
            .unwrap();
        assert_eq!(rendered.bytes_utf8, "recovered");
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(cache.len(), 1);
    }

    #[test]
    fn render_cache_never_evicts_an_entry_that_is_still_rendering() {
        let cache = Arc::new(RenderCache::with_capacity(1));
        let calls = Arc::new(AtomicUsize::new(0));
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let slow = {
            let cache = Arc::clone(&cache);
            let calls = Arc::clone(&calls);
            thread::spawn(move || {
                cache
                    .get_or_render("slow", "ctx", || {
                        calls.fetch_add(1, Ordering::SeqCst);
                        started_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                        Ok("slow bytes".to_string())
                    })
                    .unwrap()
            })
        };
        started_rx.recv().unwrap();
        // Another key arrives while "slow" renders; the in-flight entry stays.
        cache
            .get_or_render("other", "ctx", || Ok("other bytes".to_string()))
            .unwrap();
        let waiter = {
            let cache = Arc::clone(&cache);
            let calls = Arc::clone(&calls);
            thread::spawn(move || {
                cache
                    .get_or_render("slow", "ctx", || {
                        calls.fetch_add(1, Ordering::SeqCst);
                        Ok("second render".to_string())
                    })
                    .unwrap()
            })
        };
        release_tx.send(()).unwrap();
        let first = slow.join().unwrap();
        let second = waiter.join().unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(first, second);
        assert_eq!(first.bytes_utf8, "slow bytes");
    }
}
