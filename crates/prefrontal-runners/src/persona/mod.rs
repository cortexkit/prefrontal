//! Persona substrate v1: layered on-disk persona bundles.
//!
//! A persona is a directory named by its id under one of three repository
//! layers, holding a `PERSONA.md` (closed YAML-subset frontmatter + base
//! prompt body) and optional typed prompt sidecars. The repository is read
//! fresh on every load request: no caching, no restart to pick up changes.
//!
//! - [`repository`]: three-layer discovery, winning-layer id reservation,
//!   per-persona failure isolation, and the load report.
//! - [`manifest`]: the closed manifest grammar, validation rules, and named
//!   failure classes.
//! - [`prompt`]: typed model/provider/family/generic prompt selectors and
//!   deterministic variant resolution.
//! - [`catalog`]: the host-supplied versioned permission catalog wire shape
//!   and its grouped effective-tool mapping (no handwritten fallback).
//! - [`skill_material`]: deterministic skill-injection material (levels
//!   0/1/2) resolved through the existing knowhow precedence.
//! - [`seat_material`]: invitation-time reference snapshotting,
//!   `persona_revision`, and the immutable seat-material builder.
//! - [`wire`]: the persona wire request/response schemas, the authenticated
//!   dispatch context, the common error envelope, and the stable v1 codes.
//! - [`ops`]: authenticated catalog-management and retained seat-operation dispatch,
//!   including artifact authorization for snapshotted seat references.
//! - [`workspace_prompt`]: the workspace system prompt (`<workspace root>/.cortexkit/
//!   WORKSPACE.md`) appended to served material for its declared audiences.

pub mod authz;
pub mod catalog;
pub mod context;
pub mod discovery;
pub mod ledger;
pub mod manifest;
pub mod ops;
pub mod private;
pub mod prompt;
pub mod quick_session;
pub mod repository;
pub mod revision;
pub mod role;
pub mod skill_material;
pub mod template;
pub mod tool_names;
pub mod tool_surface;
pub mod wire;
pub mod workspace_prompt;

#[cfg(any(test, feature = "test-support"))]
pub mod test_support {
    #![allow(dead_code)]
    use crate as module;
    include!("../../../prefrontal-core-module/tests/support/persona_plane_four.rs");
}

pub use catalog::{
    parse_permission_catalog, CatalogDiagnostic, CatalogFailure, CatalogLayerRoot,
    CatalogParseError, CatalogRootInputs, LoadedCatalogRole, PermissionCatalog, PersonaCheckReport,
    ResolvedCatalogLayer, PREFLIGHT_DEFERRED,
};
pub use context::{
    ContextFailure, ContextTargetKind, PersonaContext, PERSONA_CONTEXT_V1,
    PERSONA_CONTEXT_V1_SCHEMA,
};
pub use manifest::{
    compose_catalog_manifest, failure_class, is_valid_persona_id, parse_catalog_manifest_layer,
    ActivationContext, ActivationTarget, CatalogManifest, CatalogManifestLayer, CatalogTier,
    Lifecycle, ManifestFailure, ModelRecommendations, PersonaActivation, PersonaExtends,
    PersonaIdentity, PersonaIdentitySource, PersonaManifest, PersonaRequirement, PersonaSkillRef,
    Routing, ToolCatalog,
};
pub use prompt::{
    parse_prompt_filename, select_prompt, PromptSelector, SeatedModelIdentity, SelectedPrompt,
};
pub use repository::{
    load_personas, PersonaBundle, PersonaLayer, PersonaLoadError, PersonaLoadReport,
};
pub use revision::{
    LayerFileDigest, LayerSourcePayload, MaterialPayload, PreparedSourceRevision, RenderCache,
    RenderCacheError, RenderedMaterial, ResolvedSkillDigest, SourceLayerDigest, SourceLayerKind,
    SourceRevisionPayload, StoredTemplateBundle, PERSONA_LAYER_SOURCE_V1, PERSONA_MATERIAL_V1,
    PERSONA_SOURCE_REVISION_V1,
};
pub use skill_material::{
    knowhow_allowed, resolve_skill_material, ResolvedSkill, SkillMaterial, KNOWHOW_PERMISSION,
};
pub use template::{TemplateBundle, TemplateFailure};
pub use wire::{
    AuthenticatedActor, CatalogSelector, ExpectedActiveRequest, FlushRequest, PersonaCheckRequest,
    PersonaCorrelation, PersonaMaterialRequest, PersonaRenderRequest, PersonaRenderSelector,
    PersonaTarget, RollbackRequest, RollbackRevision, WireError, OP_CHECK, OP_FLUSH, OP_MATERIAL,
    OP_RENDER, OP_ROLLBACK,
};

pub mod tool_gate;
