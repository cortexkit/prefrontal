//! Resolve the package bytes named by an activated persona, without loading the
//! staged persona catalog. Package identities are global; source conflicts and
//! read failures belong to a single reference, never to the shared approval.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use prefrontal_core_store::flow_install::code_hash;
use prefrontal_core_store::flow_package::{FlowPackageRow, PackageApprovalState};
use prefrontal_core_store::{AlfonsoCoreStore, PersonaActivationTarget};
use serde_json::Value;

use crate::basal_core_client::{
    BasalCoreClient, BasalCoreError, FlowPersona, FlowPersonaSource, PackageRegisterParams,
};
use crate::catalog_skill::mapped_id;
use crate::persona::catalog::CatalogRootInputs;
use crate::persona::ledger::roots_for_target;
use crate::persona::manifest::{CatalogFlowRef, CatalogTier};
use crate::persona::revision::{CatalogPackageDigest, SourceLayerKind, SourceRevisionPayload};

pub mod embedded;

pub(crate) const WAITING_FOR_BASAL_APPROVALS: &str = "waiting_for_basal_approvals";
pub(crate) const NO_FLOWS_ROOT: &str = "no_flows_root";
pub(crate) const PERSONA_SOURCE: FlowPersonaSource = FlowPersonaSource {
    kind: "module",
    module: Some("prefrontal"),
};

/// An unregistered reference has a reason and no usable registration, even if
/// another agent successfully registered and approved the same package version.
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedPackageReference {
    pub reference: CatalogFlowRef,
    pub(crate) persona: Option<FlowPersona>,
    pub flows_root: Option<PathBuf>,
    pub code_hash: Option<String>,
    pub registration: Option<FlowPackageRow>,
    pub(crate) catalog_template: Option<CatalogTemplate>,
    pub reason: Option<String>,
    pub detail: Option<String>,
    pub conflicted: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CatalogTemplate {
    pub package: String,
    pub manifest: Value,
}

impl ResolvedPackageReference {
    pub(crate) fn waits_for_basal_approvals(&self) -> bool {
        self.reason.as_deref() == Some(WAITING_FOR_BASAL_APPROVALS)
    }

    /// A registered manifest with parameters describes a template, which heads
    /// instantiate with params instead of running for the persona's agent.
    pub fn is_template(&self) -> bool {
        self.catalog_template.is_some()
            || self
                .registration
                .as_ref()
                .is_some_and(|row| row.is_template())
    }

    pub(crate) fn is_embedded_fixed_with_pending_approval(&self) -> bool {
        let reference = &self.reference;
        let Some(row) = &self.registration else {
            return false;
        };
        if reference.winning_tier != CatalogTier::Registry
            || reference.instance.is_some()
            || row.is_template()
            || row.approval_state != PackageApprovalState::Pending
            || row.needs_registration
        {
            return false;
        }
        embedded::PACKAGES.iter().any(|package| {
            package.id == reference.package
                && package.version == reference.version
                && row.code_hash == code_hash(package.script, package.manifest)
        })
    }
}

pub fn instance_lifetime<'a>(
    reference: &CatalogFlowRef,
    manifest: &'a Value,
) -> Result<&'a str, String> {
    let invalid = |detail: &str| {
        format!(
            "flow {} version {}: {detail}",
            reference.package, reference.version
        )
    };
    let params = manifest["params"]
        .as_object()
        .ok_or_else(|| invalid("`instance` requires a parameterized template"))?;
    if let Some(instance) = &reference.instance {
        for key in instance.params.keys() {
            if !params.contains_key(key) {
                return Err(invalid(&format!(
                    "`instance.params` names undeclared parameter `{key}`"
                )));
            }
        }
    }
    manifest["template"]["max_lifetime"]
        .as_str()
        .ok_or_else(|| invalid("`instance` requires a template `max_lifetime`"))
}

/// Ledger/store failures are distinct from per-reference source or basal
/// failures. The latter are returned in the summary, not propagated to flush.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackageResolutionError(pub String);

impl std::fmt::Display for PackageResolutionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PackageResolutionError {}

fn store_error(error: impl std::fmt::Display) -> PackageResolutionError {
    PackageResolutionError(error.to_string())
}

/// Called by reconcile, recovery and checks with the authoritative registry
/// target. The only persona bytes read here are the stored active revision.
/// This function makes no instance mutations on Basal. It can supersede an
/// embedded template when Basal confirms its catalog replacement is installed.
/// It persists reference conflicts so restart cannot reopen authority
/// when the conflicting source subsequently becomes unreadable.
pub async fn resolve_active_packages(
    store: &Arc<AlfonsoCoreStore>,
    basal: &BasalCoreClient,
    target: &PersonaActivationTarget,
    now: i64,
    basal_owns_approvals: bool,
) -> Result<Vec<ResolvedPackageReference>, PackageResolutionError> {
    resolve_active_packages_with_embedded_root(
        store,
        basal,
        target,
        now,
        None,
        basal_owns_approvals,
    )
    .await
}

async fn resolve_active_packages_with_embedded_root(
    store: &Arc<AlfonsoCoreStore>,
    basal: &BasalCoreClient,
    target: &PersonaActivationTarget,
    now: i64,
    embedded_root: Option<&Path>,
    basal_owns_approvals: bool,
) -> Result<Vec<ResolvedPackageReference>, PackageResolutionError> {
    // Production reads the flows compiled into the program. They have no folder on
    // this computer, so diagnostics get a label instead of a path.
    let compiled = embedded_root.is_none();
    let embedded_root = embedded_root.unwrap_or(Path::new("embedded flows"));
    let payload = active_source(store, &target.target)?;
    let persona = payload
        .as_ref()
        .filter(|_| compiled && basal_owns_approvals)
        .and_then(embedded_flow_persona);
    let catalog_pairs = store
        .catalog_flow_pairs(target.agent_id.as_deref())
        .map_err(store_error)?;
    let replaced_swe_head_flows = target
        .agent_id
        .as_deref()
        .map(|agent| store.has_covered_swe_head_rollout(agent))
        .transpose()
        .map_err(store_error)?
        .unwrap_or(false);
    let mut references = payload
        .as_ref()
        .map(source_references)
        .transpose()?
        .unwrap_or_default();
    references.retain(|reference| {
        !catalog_pairs.contains(&reference.package)
            && !(replaced_swe_head_flows
                && prefrontal_core_store::catalog_reconcile::is_replaced_swe_head_builtin_flow(
                    &reference.package,
                ))
    });
    let roots = roots_for_target(store, target);
    let instances = match target.agent_id.as_deref() {
        Some(agent) => store.flow_instances(Some(agent)).map_err(store_error)?,
        None => Vec::new(),
    };

    // A newly activated revision can drop the package or move it to another
    // tier. A version change alone does not erase a conflict from the same tier.
    for instance in &instances {
        if catalog_pairs.contains(&instance.package) {
            continue;
        }
        if let Some(conflict) = instance.recorded_conflict.as_deref() {
            if !references.iter().any(|reference| {
                reference.package == instance.package
                    && conflict_from_tier(conflict, reference.winning_tier)
            }) {
                let version = references
                    .iter()
                    .find(|reference| reference.package == instance.package)
                    .and_then(|reference| i64::try_from(reference.version).ok());
                store
                    .upsert_flow_instance(&instance.package, &instance.agent_id, version, None, now)
                    .map_err(store_error)?;
            }
        }
    }

    let mut results = Vec::with_capacity(references.len());
    for reference in references {
        let prior_conflict = instances.iter().any(|instance| {
            instance.package == reference.package
                && instance
                    .recorded_conflict
                    .as_deref()
                    .is_some_and(|conflict| conflict_from_tier(conflict, reference.winning_tier))
        });
        let registry_root = (!compiled
            || (payload.as_ref().is_some_and(|payload| {
                embedded_registry_layer(payload).is_some()
                    || payload
                        .layers
                        .iter()
                        .any(|layer| layer.source_kind == Some(SourceLayerKind::LocalPackage))
            }) && embedded::read(&reference.package, reference.version, "manifest.json")
                .is_ok()))
        .then_some(embedded_root);
        let root = flows_root(&reference, &roots, registry_root);
        let use_embedded_source =
            compiled && reference.winning_tier == CatalogTier::Registry && root.is_some();
        let mut result = ResolvedPackageReference {
            reference,
            persona: persona.as_ref().filter(|_| use_embedded_source).cloned(),
            flows_root: root,
            code_hash: None,
            registration: None,
            catalog_template: None,
            reason: None,
            detail: None,
            conflicted: prior_conflict,
        };
        resolve_reference(
            store,
            basal,
            &mut result,
            now,
            use_embedded_source,
            basal_owns_approvals,
        )
        .await;
        if let Some(agent) = target.agent_id.as_deref() {
            if result.reference.instance.is_none()
                && !result.is_template()
                && !result.waits_for_basal_approvals()
                && (result.conflicted || prior_conflict)
            {
                let conflict = result.conflicted.then(|| {
                    format!(
                        "package_version_conflict:{}",
                        result.reference.winning_tier.as_str()
                    )
                });
                store
                    .upsert_flow_instance(
                        &result.reference.package,
                        agent,
                        i64::try_from(result.reference.version).ok(),
                        conflict.as_deref(),
                        now,
                    )
                    .map_err(store_error)?;
            }
        }
        results.push(result);
    }
    Ok(results)
}

fn conflict_from_tier(conflict: &str, tier: CatalogTier) -> bool {
    // A conflict without source metadata must also fail closed; only a
    // matching read or removal of the reference can safely clear it.
    conflict == "package_version_conflict"
        || conflict == format!("package_version_conflict:{}", tier.as_str())
}

pub fn active_references(
    store: &AlfonsoCoreStore,
    target: &str,
) -> Result<Vec<CatalogFlowRef>, PackageResolutionError> {
    active_source(store, target)?
        .as_ref()
        .map(source_references)
        .transpose()
        .map(Option::unwrap_or_default)
}

pub(crate) fn active_references_for_preview(
    store: &AlfonsoCoreStore,
    target: &str,
) -> Result<(Vec<CatalogFlowRef>, bool), PackageResolutionError> {
    let Some(payload) = active_source(store, target)? else {
        return Ok((Vec::new(), false));
    };
    let embedded_base = embedded_registry_layer(&payload).is_some()
        || payload
            .layers
            .iter()
            .any(|layer| layer.source_kind == Some(SourceLayerKind::LocalPackage));
    Ok((source_references(&payload)?, embedded_base))
}

fn active_source(
    store: &AlfonsoCoreStore,
    target: &str,
) -> Result<Option<SourceRevisionPayload>, PackageResolutionError> {
    let Some(hash) = store.active_persona_revision(target).map_err(store_error)? else {
        return Ok(None);
    };
    let revision = store
        .persona_revision(&hash)
        .map_err(store_error)?
        .ok_or_else(|| PackageResolutionError("active persona revision is missing".into()))?;
    serde_json::from_str(&revision.payload_json)
        .map(Some)
        .map_err(store_error)
}

fn source_references(
    payload: &SourceRevisionPayload,
) -> Result<Vec<CatalogFlowRef>, PackageResolutionError> {
    let Some(flows) = payload.manifest.get("flows") else {
        return Ok(Vec::new());
    };
    let references: Vec<CatalogFlowRef> =
        serde_json::from_value(flows.clone()).map_err(store_error)?;
    let staged = payload.manifest["catalog_flows"].as_array();
    Ok(references
        .into_iter()
        .filter(|reference| {
            let catalog = staged.is_some_and(|flows| {
                flows.iter().any(|flow| {
                    flow["package"]
                        .as_str()
                        .and_then(|name| mapped_id(name).ok())
                        .as_deref()
                        == Some(reference.package.as_str())
                })
            });
            !catalog && catalog_flow_pin(payload, reference).is_none()
        })
        .collect())
}

fn catalog_flow_pin<'a>(
    payload: &'a SourceRevisionPayload,
    reference: &CatalogFlowRef,
) -> Option<&'a CatalogPackageDigest> {
    let catalog = payload.catalog_pin.as_ref()?;
    // Older catalog revisions used Registry for their embedded base. In catalog
    // persona v2 revisions it is the first catalog package, so use its flow pins.
    if catalog.builtin.is_some() && reference.winning_tier == CatalogTier::Registry {
        return None;
    }
    catalog
        .flows
        .iter()
        .find(|pin| mapped_id(&pin.name).is_ok_and(|id| id == reference.package))
}

fn embedded_registry_layer(
    payload: &SourceRevisionPayload,
) -> Option<&crate::persona::revision::SourceLayerDigest> {
    // A fetched registry layer has the same tier as the embedded one, but is
    // not entitled to claim module provenance on the wire.
    payload.layers.iter().find(|layer| {
        layer.tier == CatalogTier::Registry.as_str()
            && layer.source_kind == Some(SourceLayerKind::Embedded)
    })
}

#[cfg(test)]
pub(crate) fn embedded_swe_head_test_layer() -> crate::persona::revision::SourceLayerDigest {
    crate::persona::revision::SourceLayerDigest {
        tier: CatalogTier::Registry.as_str().into(),
        logical_path: "personas/swe-head".into(),
        sha256: "19".repeat(32),
        source_kind: Some(SourceLayerKind::Embedded),
    }
}

// Old Basal flows were registered with the digest of the bundled SWE head
// source, not the digest of its composed layer. Keep their binding until the
// head applies its catalog plan. Remove this once no applied plan carries
// embedded SWE head provenance.
const LEGACY_SWE_HEAD_WIRE_DIGEST: &str =
    "4194896d64ef4f692056b77fbbf85546947f4efb25a93b9c98ad8a13d704985d";

fn embedded_flow_persona(payload: &SourceRevisionPayload) -> Option<FlowPersona> {
    if payload.role != "swe-head" || payload.catalog_pin.is_some() {
        return None;
    }
    embedded_registry_layer(payload)?;
    // The title is the composed persona display name, so workspace and project
    // overrides rename the persona on Basal without changing its binding. A
    // revision without a display name, or one Basal would refuse, sends none.
    let title = payload
        .manifest
        .get("display_name")
        .and_then(Value::as_str)
        .and_then(crate::basal_core_client::basal_persona_title);
    Some(FlowPersona {
        id: payload.role.clone(),
        digest: LEGACY_SWE_HEAD_WIRE_DIGEST.into(),
        source: PERSONA_SOURCE,
        title,
    })
}

fn flows_root(
    reference: &CatalogFlowRef,
    roots: &Result<Option<CatalogRootInputs>, crate::persona::wire::WireError>,
    registry_root: Option<&Path>,
) -> Option<PathBuf> {
    match reference.winning_tier {
        CatalogTier::Registry => registry_root.map(Path::to_path_buf),
        tier @ (CatalogTier::Global | CatalogTier::Workspace | CatalogTier::Project) => roots
            .as_ref()
            .ok()
            .and_then(Option::as_ref)
            .and_then(|inputs| inputs.local_scope_root(tier))
            .map(|root| root.join("flows")),
        _ => None,
    }
}

impl ResolvedPackageReference {
    fn refuse(&mut self, reason: impl Into<String>, detail: impl Into<String>) {
        self.registration = None;
        self.reason = Some(reason.into());
        self.detail = Some(detail.into());
    }
}

async fn resolve_reference(
    store: &Arc<AlfonsoCoreStore>,
    basal: &BasalCoreClient,
    result: &mut ResolvedPackageReference,
    now: i64,
    use_embedded_source: bool,
    basal_owns_approvals: bool,
) {
    let reference = &result.reference;
    // Stored revisions are trusted catalog output, but never let malformed
    // identities escape the package directory when reading source bytes.
    if reference.package.is_empty()
        || reference.package.len() > 46
        || !reference.package.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'-')
        })
        || reference.version == 0
        || i64::try_from(reference.version).is_err()
    {
        result.refuse("package_reference_invalid", "invalid package or version");
        return;
    }
    let Some(root) = result.flows_root.as_ref() else {
        result.refuse(NO_FLOWS_ROOT, "the winning tier has no physical flows root");
        return;
    };
    let directory = root
        .join(&reference.package)
        .join(reference.version.to_string());
    let read = |name| {
        if use_embedded_source {
            embedded::read(&reference.package, reference.version, name).map(str::to_owned)
        } else {
            std::fs::read_to_string(directory.join(name))
        }
    };
    // Read both files on every resolution, even for an approved registered row.
    let (script, manifest) = (read("script.js"), read("manifest.json"));
    let (script, manifest) = match (script, manifest) {
        (Ok(script), Ok(manifest)) => (script, manifest),
        (Err(error), _) | (_, Err(error)) => {
            let reason = if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) {
                "package_source_missing"
            } else {
                "package_source_unreadable"
            };
            result.refuse(reason, format!("{}: {error}", directory.display()));
            return;
        }
    };
    let hash = code_hash(&script, &manifest);
    result.code_hash = Some(hash.clone());
    let version = reference.version as i64;
    let row = match store.flow_package(&reference.package, version) {
        Ok(row) => row,
        Err(error) => {
            result.refuse("package_store_failure", error.to_string());
            return;
        }
    };
    let replacement = if use_embedded_source && basal_owns_approvals {
        match basal
            .supersede_probes
            .replacement(store, basal, &reference.package, now)
            .await
        {
            Ok(replacement) => replacement,
            // The probe only decides whether to move to the catalog copy. A
            // version the store already registered keeps resolving through that
            // registration until a later probe gets Basal's answer.
            Err(_) if row.is_some() => None,
            Err(error) => {
                result.refuse("package_supersede_failed", error);
                return;
            }
        }
    } else {
        None
    };
    if let Some(row) = row.as_ref().filter(|_| replacement.is_none()) {
        if row.code_hash != hash {
            result.conflicted = true;
            result.refuse(
                "package_version_conflict",
                "source hash differs from registered bytes",
            );
            return;
        }
        // Only an actual read of matching bytes may clear a recorded conflict.
        result.conflicted = false;
    }
    let identity: Value = match serde_json::from_str(&manifest) {
        Ok(identity) => identity,
        Err(error) => {
            result.refuse("package_manifest_invalid", error.to_string());
            return;
        }
    };
    if identity["id"].as_str() != Some(&reference.package)
        || identity["version"].as_u64() != Some(reference.version)
    {
        result.refuse(
            "package_manifest_mismatch",
            "manifest id or version differs from reference",
        );
        return;
    }
    if let Some(package) = replacement {
        // The embedded manifest still defines the persona's requested lifetime.
        // Basal chooses the installed version and validates the instance parameters.
        result.catalog_template = Some(CatalogTemplate {
            package,
            manifest: identity,
        });
        result.conflicted = false;
        return;
    }
    if reference.instance.is_some() {
        match store.persona_flow_version_refusal(&reference.package, version) {
            Ok(Some(code)) => {
                result.refuse(
                    code,
                    "Basal won't run this template version: its approval card was declined, expired or revoked. It stays off until a newer version is registered.",
                );
                return;
            }
            Ok(None) => {}
            Err(error) => {
                result.refuse("package_store_failure", error.to_string());
                return;
            }
        }
    }
    // Basal raises the approvals for flows a built-in persona ships, once it
    // advertises flow approvals. Until then, hold any version prefrontal hasn't
    // approved: raise no card here. Earlier approvals, and cards prefrontal has
    // already raised, stay as they are.
    if use_embedded_source
        && !basal_owns_approvals
        && row
            .as_ref()
            .is_none_or(|row| row.approval_state != PackageApprovalState::Approved)
    {
        result.refuse(
            WAITING_FOR_BASAL_APPROVALS,
            "this flow ships with the persona and needs no approval card; it starts once Basal handles flow approvals",
        );
        return;
    }
    if let Some(row) = row.as_ref().filter(|row| {
        !row.needs_registration
            && result
                .persona
                .as_ref()
                .is_none_or(|persona| basal.has_persona_registration(&hash, persona))
    }) {
        result.registration = Some(row.clone());
        return;
    }
    let reply = match basal
        .package_register_with_persona(
            &PackageRegisterParams {
                script,
                manifest: manifest.clone(),
            },
            result.persona.as_ref(),
            now,
        )
        .await
    {
        Ok(reply) => reply,
        Err(error) => {
            let reason = match &error {
                BasalCoreError::Refused(error) => error.code.as_str(),
                _ => "package_register_failed",
            };
            if reason == "package_version_conflict" {
                result.conflicted = true;
            }
            result.refuse(reason, error.to_string());
            return;
        }
    };
    let mismatch = if reply.package != reference.package {
        Some("package_register_id_mismatch")
    } else if reply.version != reference.version {
        Some("package_register_version_mismatch")
    } else if reply.code_hash != hash {
        Some("package_register_hash_mismatch")
    } else {
        None
    };
    if let Some(reason) = mismatch {
        result.refuse(
            reason,
            "basal registration reply differs from resolved bytes",
        );
        return;
    }
    match store.register_flow_package(&reference.package, version, &hash, &manifest, now) {
        Ok(mut registered) => {
            if registered.needs_registration {
                if let Err(error) =
                    store.set_flow_package_registration_needed(&reference.package, version, false)
                {
                    result.refuse("package_store_failure", error.to_string());
                    return;
                }
                registered.needs_registration = false;
            }
            result.conflicted = false;
            result.registration = Some(registered);
        }
        Err(error) => {
            // Another reference may have registered while this call was in
            // flight. Never overwrite that identity or its approval.
            let conflict = store
                .flow_package(&reference.package, version)
                .ok()
                .flatten()
                .is_some_and(|row| row.code_hash != hash);
            result.conflicted |= conflict;
            result.refuse(
                if conflict {
                    "package_version_conflict"
                } else {
                    "package_registration_invalid"
                },
                error.to_string(),
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use prefrontal_core_store::flow_instance::{InstanceOp, InstanceReply};
    use prefrontal_core_store::{
        dev_descriptor, open_migrated_for_tests, PersonaActivationInput, PersonaPointerWrite,
        PersonaRevisionWrite, ScratchDir,
    };
    use serde_json::json;
    use subc_protocol::ErrorBody;

    use crate::basal_core_client::stand_in::{Basal, Dialer};
    use crate::basal_core_client::{BasalCoreDialer, InstanceEnsureParams};
    use crate::flow_relay::{FlowCallFailure, FlowRoute};
    use crate::route_open::RouteOpenFailure;
    use crate::BoxFuture;

    // Copied verbatim from test-vectors/flow-packages-v1/packages.md, not
    // derived from core's hash function or the stand-in's registration reply.
    const SCRIPT: &str = "// package script bytes\n";
    const MANIFEST: &str = r#"{"format":1,"id":"dark-wake","version":4,"purpose":"Nudge this agent when its session goes quiet.","trigger":{"schedule":{"interval":"15m"}},"sinks":[{"agent":"$self","digest_max":"wake"}],"status":["$self"],"facts":{"targets":["$self"]}}"#;
    const HASH: &str = "443a9c90ca55ba548bfb2fc5b496916ac46e96605be0b2be9469de40bd09743c";

    struct Fixture {
        store: Arc<AlfonsoCoreStore>,
        db: PathBuf,
        basal: Arc<Basal>,
        client: BasalCoreClient,
        embedded: PathBuf,
        scratch: ScratchDir,
    }

    impl Fixture {
        fn new() -> Self {
            let scratch = ScratchDir::new("flow-package-resolve");
            let db = scratch.path().join("core.sqlite");
            let store = open_migrated_for_tests(&dev_descriptor(
                "flow-package-resolve",
                db.to_string_lossy(),
            ))
            .unwrap();
            let basal = Arc::new(Basal::default());
            let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));
            let embedded = scratch.path().join("embedded/flows");
            Self {
                store: Arc::new(store),
                db,
                basal,
                client,
                embedded,
                scratch,
            }
        }

        fn project(&self, name: &str) -> PathBuf {
            let root = self.scratch.path().join(name);
            std::fs::create_dir_all(&root).unwrap();
            std::fs::canonicalize(root).unwrap()
        }

        fn agent(&self, name: &str, root: &Path) -> PersonaActivationTarget {
            let binding = self.store.ensure_local_machine_binding().unwrap();
            let project_id = format!("pj-{name}");
            let row = self
                .store
                .create_agent_row(&CreateAgentRow {
                    name: format!("Head-{name}"),
                    tag: "head".into(),
                    role: AgentRole::Head,
                    project_id: Some(project_id.clone()),
                    workspace_id: None,
                    persona_ref: None,
                    residence: AgentResidence {
                        machine_id: binding.machine_id,
                        harness: ResidenceHarness::Pi,
                        address_json: json!({"v":1,"route":"pi_plugin","session":name,
                        "registration_id":format!("reg-{name}"),"project_root":root,
                        "project_id":project_id,"connection_epoch":1,"generation":1})
                        .to_string(),
                        epoch: 1,
                        state: ResidenceState::Live,
                    },
                    created_at_ms: 1,
                })
                .unwrap();
            self.basal.agent(&row.agent_id);
            self.store
                .persona_target(&format!("agent:{}", row.agent_id))
                .unwrap()
                .unwrap()
        }

        fn activate(&self, target: &PersonaActivationTarget, flows: Value) {
            let payload = SourceRevisionPayload {
                schema: "persona-source-revision/v1".into(),
                role: target.role.clone(),
                layers: (target.role == "swe-head")
                    .then(embedded_swe_head_test_layer)
                    .into_iter()
                    .collect(),
                manifest: json!({"flows": flows}),
                extends: Vec::new(),
                skills: Vec::new(),
                catalog_pin: None,
            };
            self.activate_payload(target, &payload);
        }

        fn activate_payload(
            &self,
            target: &PersonaActivationTarget,
            payload: &SourceRevisionPayload,
        ) {
            let hash = payload.source_revision_hash();
            self.store
                .commit_persona_activation(&PersonaActivationInput {
                    actor_subject: "operator".into(),
                    actor_id: "operator".into(),
                    selector: target.target.clone(),
                    reason: "activate package reference".into(),
                    created_at: 1,
                    changes: vec![PersonaPointerWrite {
                        target: target.target.clone(),
                        role: payload.role.clone(),
                        source_revision_hash: hash.clone(),
                    }],
                    expected_active: None,
                    revisions: vec![PersonaRevisionWrite {
                        source_revision_hash: hash,
                        role: payload.role.clone(),
                        payload_json: payload.canonical_json(),
                        template_bundle_json: "{}".into(),
                        created_at: 1,
                    }],
                    renders: Vec::new(),
                    fail_after_pointer_writes: None,
                })
                .unwrap();
        }

        async fn resolve(&self, target: &PersonaActivationTarget) -> Vec<ResolvedPackageReference> {
            resolve_active_packages_with_embedded_root(
                &self.store,
                &self.client,
                target,
                2,
                Some(&self.embedded),
                true,
            )
            .await
            .unwrap()
        }

        fn reopen(self) -> Self {
            let Self {
                store,
                db,
                basal,
                client,
                embedded,
                scratch,
            } = self;
            drop(store);
            let store = open_migrated_for_tests(&dev_descriptor(
                "flow-package-resolve",
                db.to_string_lossy(),
            ))
            .unwrap();
            Self {
                store: Arc::new(store),
                db,
                basal,
                client,
                embedded,
                scratch,
            }
        }

        fn approve(&self) -> FlowPackageRow {
            self.store
                .set_flow_package_approval("dark-wake", 4, PackageApprovalState::Approved, 3)
                .unwrap();
            self.store.flow_package("dark-wake", 4).unwrap().unwrap()
        }

        fn confirmed(&self, target: &PersonaActivationTarget) {
            let agent = target.agent_id.as_deref().unwrap();
            let instance = self
                .store
                .upsert_flow_instance("dark-wake", agent, Some(4), None, 3)
                .unwrap();
            let marker = self
                .store
                .commit_flow_instance_marker(
                    &instance.flow_id,
                    InstanceOp::Ensure { version: 4 },
                    4,
                )
                .unwrap();
            self.store
                .record_flow_instance_reply(
                    &instance.flow_id,
                    marker.generation,
                    InstanceReply::Applied,
                    5,
                )
                .unwrap();
        }
    }

    fn flow(tier: &str) -> Value {
        json!({"package":"dark-wake","version":4,"winning_tier":tier})
    }

    fn source(root: &Path, script: &str, manifest: &str) -> PathBuf {
        let identity: Value = serde_json::from_str(manifest).unwrap();
        let dir = root
            .join(identity["id"].as_str().unwrap())
            .join(identity["version"].to_string());
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("script.js"), script).unwrap();
        std::fs::write(dir.join("manifest.json"), manifest).unwrap();
        dir
    }

    fn unregistered(result: &ResolvedPackageReference, reason: &str, conflict: bool) {
        assert!(result.registration.is_none(), "{result:?}");
        assert_eq!(result.reason.as_deref(), Some(reason));
        assert_eq!(result.conflicted, conflict);
    }

    fn combined_trigger_manifest() -> Value {
        // The resolver and the stand-in must handle combined triggers even when
        // none of the bundled packages use one.
        json!({
            "format": 1,
            "id": "combined-trigger",
            "version": 1,
            "trigger": {
                "schedule": {"interval": "15m", "missed": "once"},
                "events": [{"module": "$params.module", "name": "updated", "version": 1}]
            },
            "ops": [
                {"module": "$params.module", "op": "events_get"},
                {"module": "$params.module", "op": "snapshot_get"}
            ],
            "params": {"module": {"type": "enum", "values": ["publisher"]}},
            "template": {"max_per_agent": 1, "max_lifetime": "1d"}
        })
    }

    fn combined_trigger_catalog(
    ) -> std::collections::HashMap<String, crate::basal_core_client::stand_in::FlowModule> {
        use crate::basal_core_client::stand_in::FlowModule;
        std::collections::HashMap::from([
            (
                "publisher".into(),
                FlowModule {
                    events: [(("updated".into(), 1), "events_get".into())].into(),
                    queries: ["events_get".into(), "snapshot_get".into()].into(),
                    flow_ops: ["events_get".into(), "snapshot_get".into()].into(),
                },
            ),
            (
                "no-events-publisher".into(),
                FlowModule {
                    flow_ops: ["events_get".into(), "snapshot_get".into()].into(),
                    ..Default::default()
                },
            ),
        ])
    }

    #[tokio::test]
    async fn registry_flow_registers_combined_trigger_against_strict_basal() {
        let f = Fixture::new();
        let manifest = combined_trigger_manifest().to_string();
        source(&f.embedded, "return;", &manifest);
        f.basal.flow_catalog(combined_trigger_catalog());
        let target = f.agent("combined-trigger", &f.project("combined-trigger"));
        f.activate(
            &target,
            json!([{"package":"combined-trigger","version":1,"winning_tier":"registry"}]),
        );
        let resolved = f.resolve(&target).await;
        assert_eq!(resolved.len(), 1);
        let registration = resolved[0].registration.as_ref().unwrap();
        assert!(resolved[0].reason.is_none(), "{:?}", resolved[0]);
        assert_eq!(registration.manifest_json, manifest);
        let sends = f.basal.sends.lock().unwrap();
        assert_eq!(sends.len(), 1);
        assert_eq!(sends[0]["method"], "package.register");
        assert_eq!(sends[0]["params"]["script"], "return;");
    }

    #[test]
    fn combined_trigger_stand_in_enforces_each_enum_choice_and_matching_grants() {
        let original = combined_trigger_manifest();
        let register = |manifest: &Value, catalog| {
            let basal = Basal::default();
            basal.flow_catalog(catalog);
            basal.apply(json!({"method":"package.register","params":{
                "manifest":manifest.to_string(),"script":"return;"
            }}))
        };
        for (pointer, value, code) in [
            (
                "/trigger/schedule/at",
                json!("2030-01-01T00:00:00Z"),
                "trigger_combined_at",
            ),
            (
                "/params/module/type",
                json!("string"),
                "module_enum_required",
            ),
            (
                "/params/module/values",
                json!(["publisher", "no-events-publisher"]),
                "event_not_declared",
            ),
            ("/trigger/events/0/version", json!(2), "event_not_declared"),
            ("/ops/0/module", json!("publisher"), "event_grant_missing"),
            ("/ops/1/op", json!("unserved"), "op_not_served_to_flows"),
        ] {
            let mut manifest = original.clone();
            if pointer == "/trigger/schedule/at" {
                manifest["trigger"]["schedule"]["at"] = value;
            } else {
                *manifest.pointer_mut(pointer).unwrap() = value;
            }
            assert_eq!(
                register(&manifest, combined_trigger_catalog())
                    .unwrap_err()
                    .code,
                code,
                "{pointer}"
            );
        }
        let mut catalog = combined_trigger_catalog();
        catalog
            .get_mut("publisher")
            .unwrap()
            .queries
            .remove("events_get");
        assert_eq!(
            register(&original, catalog).unwrap_err().code,
            "event_resolver_not_query"
        );
        for missed in ["once", "skip", "each"] {
            let mut manifest = original.clone();
            manifest["trigger"]["schedule"]["missed"] = json!(missed);
            if missed == "each" {
                manifest["trigger"]["schedule"]["each_cap"] = json!(3);
            }
            assert!(register(&manifest, combined_trigger_catalog()).is_ok());
        }
    }

    fn stored_registry_flow_refs() -> Value {
        json!([
            {"package":"board-tidy","version":9,"winning_tier":"registry"},
            {"package":"remind-at","version":6,"winning_tier":"registry"},
            {"package":"watch-file","version":5,"winning_tier":"registry"},
            {"package":"watch-git","version":5,"winning_tier":"registry"},
            {"package":"watch-github","version":7,"winning_tier":"registry"},
            {"package":"github-repo-events","version":2,"winning_tier":"registry"},
            {"package":"review-findings","version":2,"winning_tier":"registry"},
            {"package":"docs-proposals","version":3,"winning_tier":"registry"},
            {"package":"github-ci-watch","version":3,"winning_tier":"registry"},
            {"package":"github-commit-ci","version":2,"winning_tier":"registry"}
        ])
    }

    #[tokio::test]
    async fn stored_swe_head_registry_registers_first_party_packages_with_exact_embedded_bytes() {
        let f = Fixture::new();
        let project = f.project("first-party");
        let mut target = f.agent("first-party", &project);
        target.role = "swe-head".into();
        f.activate(&target, stored_registry_flow_refs());

        let held = resolve_active_packages(&f.store, &f.client, &target, 1, false)
            .await
            .unwrap();
        assert_eq!(held.len(), 10);
        assert!(held
            .iter()
            .all(ResolvedPackageReference::waits_for_basal_approvals));
        assert!(f.basal.sends.lock().unwrap().is_empty());
        assert!(f.store.flow_package("board-tidy", 9).unwrap().is_none());

        let resolved = resolve_active_packages(&f.store, &f.client, &target, 2, true)
            .await
            .unwrap();
        assert_eq!(resolved.len(), 10);
        let sends = f.basal.sends.lock().unwrap().clone();
        assert_eq!(sends.len(), 10);
        // The binary also embeds older versions for instances created from them,
        // so check every version the persona declares against its embedded bytes.
        for reference in &resolved {
            let package = embedded::PACKAGES
                .iter()
                .find(|package| {
                    package.id == reference.reference.package
                        && package.version == reference.reference.version
                })
                .unwrap_or_else(|| panic!("{reference:?} is not embedded"));
            assert_eq!(reference.reference.winning_tier, CatalogTier::Registry);
            assert_eq!(
                reference.is_template(),
                package.id != "board-tidy",
                "{reference:?}"
            );
            assert!(reference.reason.is_none(), "{reference:?}");
            assert!(!reference.conflicted);
            let registered = reference.registration.as_ref().unwrap();
            assert_eq!(registered.manifest_json, package.manifest);
            assert_eq!(
                registered.code_hash,
                prefrontal_core_store::flow_install::code_hash(package.script, package.manifest)
            );
            assert_eq!(registered.approval_state, PackageApprovalState::Pending);
            assert!(sends.iter().any(|call| call["method"] == "package.register"
                && call["params"]["script"] == package.script
                && call["params"]["manifest"] == package.manifest
                && call["params"]["persona"]["digest"] == LEGACY_SWE_HEAD_WIRE_DIGEST));
        }
        resolve_active_packages(&f.store, &f.client, &target, 3, true)
            .await
            .unwrap();
        assert_eq!(f.basal.sends.lock().unwrap().len(), 10);

        let pending = f.store.flow_package("board-tidy", 9).unwrap().unwrap();
        f.store
            .set_flow_package_approval("github-repo-events", 2, PackageApprovalState::Approved, 4)
            .unwrap();
        let legacy = resolve_active_packages(&f.store, &f.client, &target, 5, false)
            .await
            .unwrap();
        for r in legacy {
            if r.reference.package == "github-repo-events" {
                assert_eq!(
                    r.registration.unwrap().approval_state,
                    PackageApprovalState::Approved
                );
            } else {
                assert!(r.waits_for_basal_approvals(), "{r:?}");
            }
        }
        assert_eq!(
            f.store.flow_package("board-tidy", 9).unwrap(),
            Some(pending)
        );
        assert_eq!(f.basal.sends.lock().unwrap().len(), 10);
    }

    #[tokio::test]
    async fn swe_head_registers_embedded_pins_but_not_unshipped_bare_refs() {
        let f = Fixture::new();
        let project = f.project("exact-versions");
        let mut target = f.agent("exact-versions", &project);
        target.role = "swe-head".into();
        f.activate(&target, stored_registry_flow_refs());
        let resolved = resolve_active_packages(&f.store, &f.client, &target, 2, true)
            .await
            .unwrap();
        assert_eq!(resolved.len(), 10);
        for r in resolved {
            assert!(r.registration.is_some(), "{r:?}");
            assert_eq!(r.is_template(), r.reference.package != "board-tidy");
        }

        f.activate(
            &target,
            json!([
                {"package":"module-self-diagnosis","version":6,"winning_tier":"registry"},
                {"package":"board-tidy","version":99,"winning_tier":"registry"},
            ]),
        );
        let unshipped = resolve_active_packages(&f.store, &f.client, &target, 3, true)
            .await
            .unwrap();
        assert_eq!(unshipped.len(), 2);
        for r in unshipped {
            unregistered(&r, NO_FLOWS_ROOT, false);
        }
        assert_eq!(f.basal.sends.lock().unwrap().len(), 10);
    }

    #[tokio::test]
    async fn self_code_hash_matches_vendored_packages_vector_and_registers_literal_grants() {
        let f = Fixture::new();
        let target = f.agent("vector", &f.project("project"));
        f.activate(&target, json!([flow("registry")]));
        source(&f.embedded, SCRIPT, MANIFEST);
        let resolved = f.resolve(&target).await;
        assert_eq!(resolved[0].code_hash.as_deref(), Some(HASH));
        assert_eq!(resolved[0].registration.as_ref().unwrap().code_hash, HASH);
        let sends = f.basal.sends.lock().unwrap();
        assert_eq!(
            sends.as_slice(),
            &[json!({"method":"package.register","params":{"script":SCRIPT,"manifest":MANIFEST}})]
        );
        let grants = f.store.flow_package_grants("dark-wake", 4).unwrap();
        assert_eq!(grants.len(), 3);
        assert!(grants.iter().all(|grant| grant.agent_id == "$self"));
    }

    #[test]
    fn global_and_workspace_flow_roots_use_catalog_inputs() {
        let home = Path::new("/test-home");
        let roots = Ok(Some(CatalogRootInputs {
            folders: Some(crate::core_config::paths::PersonFolders::under_home(home)),
            project_root: Some(PathBuf::from("/project")),
            workspace_id: Some("ws-selected".into()),
            agent_id: Some("agent-selected".into()),
        }));
        for (tier, expected) in [
            (
                CatalogTier::Global,
                Some(home.join(".config/cortexkit/flows")),
            ),
            (
                CatalogTier::Workspace,
                Some(home.join(".config/cortexkit/workspaces/ws-selected/flows")),
            ),
            (CatalogTier::Agent, None),
        ] {
            let reference = CatalogFlowRef {
                package: "dark-wake".into(),
                version: 4,
                winning_tier: tier,
                instance: None,
                need: crate::persona::manifest::PersonaNeed::Mandatory,
            };
            assert_eq!(
                flows_root(&reference, &roots, Some(Path::new("/embedded"))),
                expected,
                "tier: {tier:?}"
            );
        }
    }

    #[tokio::test]
    async fn two_catalog_roots_read_only_the_activated_winning_root_and_same_hash_skips_basal() {
        let f = Fixture::new();
        let project = f.project("project");
        let target = f.agent("winning-root", &project);
        source(&f.embedded, "// losing root", MANIFEST);
        source(&project.join(".cortexkit/flows"), SCRIPT, MANIFEST);
        f.activate(&target, json!([flow("project")]));
        let first = f.resolve(&target).await.remove(0);
        assert_eq!(first.flows_root, Some(project.join(".cortexkit/flows")));
        assert_eq!(first.code_hash.as_deref(), Some(HASH));
        assert!(first.registration.is_some());
        let approved = f.approve();
        let second = f.resolve(&target).await.remove(0);
        assert_eq!(second.registration, Some(approved));
        assert_eq!(f.basal.sends.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn unflushed_project_persona_edit_cannot_replace_embedded_reference_even_after_restart() {
        let mut f = Fixture::new();
        let project = f.project("project");
        let target = f.agent("unflushed", &project);
        source(&f.embedded, SCRIPT, MANIFEST);
        f.activate(&target, json!([flow("registry")]));
        assert_eq!(f.resolve(&target).await[0].code_hash.as_deref(), Some(HASH));
        source(
            &project.join(".cortexkit/flows"),
            "// unapproved project bytes",
            MANIFEST,
        );
        let persona = project.join(".cortexkit/personas/swe-head");
        std::fs::create_dir_all(&persona).unwrap();
        std::fs::write(
            persona.join("PERSONA.md"),
            "---\nflows: [{package: dark-wake, version: 4}]\n---\nProject persona\n",
        )
        .unwrap();
        for restart in [false, true] {
            if restart {
                f = f.reopen();
            }
            let resolved = f.resolve(&target).await.remove(0);
            assert_eq!(resolved.reference.winning_tier, CatalogTier::Registry);
            assert_eq!(resolved.flows_root, Some(f.embedded.clone()));
            assert_eq!(resolved.code_hash.as_deref(), Some(HASH));
            assert!(resolved.registration.is_some());
        }
        assert_eq!(f.basal.sends.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn root_b_conflict_is_isolated_from_approved_root_a_and_unreadable_source_stays_closed() {
        let mut f = Fixture::new();
        let a_root = f.project("a");
        let b_root = f.project("b");
        let a = f.agent("a", &a_root);
        let b = f.agent("b", &b_root);
        let c = f.agent("c", &b_root);
        source(&a_root.join(".cortexkit/flows"), SCRIPT, MANIFEST);
        let b_dir = source(
            &b_root.join(".cortexkit/flows"),
            "// conflicting B",
            MANIFEST,
        );
        for target in [&a, &b, &c] {
            f.activate(target, json!([flow("project")]));
        }
        f.resolve(&a).await;
        let approved = f.approve();
        f.confirmed(&a);
        let a_before = f.store.flow_instances(a.agent_id.as_deref()).unwrap();
        unregistered(&f.resolve(&b).await[0], "package_version_conflict", true);
        unregistered(&f.resolve(&c).await[0], "package_version_conflict", true);
        assert_eq!(
            f.store.flow_package("dark-wake", 4).unwrap(),
            Some(approved.clone())
        );
        assert_eq!(
            f.store.flow_instances(a.agent_id.as_deref()).unwrap(),
            a_before
        );
        std::fs::remove_file(b_dir.join("script.js")).unwrap();
        f = f.reopen();
        unregistered(&f.resolve(&b).await[0], "package_source_missing", true);
        std::fs::write(b_dir.join("script.js"), [0xff]).unwrap();
        unregistered(&f.resolve(&b).await[0], "package_source_unreadable", true);
        std::fs::remove_dir_all(&b_dir).unwrap();
        unregistered(&f.resolve(&b).await[0], "package_source_missing", true);
        let mut no_root = b.clone();
        no_root.project_id = None;
        unregistered(&f.resolve(&no_root).await[0], "no_flows_root", true);
        let b_instance = f
            .store
            .flow_instances(b.agent_id.as_deref())
            .unwrap()
            .remove(0);
        assert_eq!(
            b_instance.recorded_conflict.as_deref(),
            Some("package_version_conflict:project")
        );
        assert!(b_instance.confirmed_version.is_none());
        assert!(b_instance.admitted_versions.is_empty());
        assert_eq!(f.resolve(&a).await[0].registration, Some(approved));
        assert_eq!(
            f.store.flow_instances(a.agent_id.as_deref()).unwrap(),
            a_before
        );
        assert_eq!(f.basal.sends.lock().unwrap().len(), 1);
        source(&b_root.join(".cortexkit/flows"), SCRIPT, MANIFEST);
        assert!(!f.resolve(&b).await[0].conflicted);
        assert!(f.store.flow_instances(b.agent_id.as_deref()).unwrap()[0]
            .recorded_conflict
            .is_none());
        // Repairing B does not erase another reference's durable conflict.
        assert!(f.store.flow_instances(c.agent_id.as_deref()).unwrap()[0]
            .recorded_conflict
            .is_some());
    }

    #[tokio::test]
    async fn only_matching_read_or_activation_without_the_conflicted_tier_clears_conflict() {
        let f = Fixture::new();
        let project = f.project("project");
        let target = f.agent("clear-conflict", &project);
        source(&f.embedded, SCRIPT, MANIFEST);
        f.activate(&target, json!([flow("registry")]));
        f.resolve(&target).await;
        let dir = source(&project.join(".cortexkit/flows"), "// conflict", MANIFEST);
        f.activate(&target, json!([flow("project")]));
        unregistered(
            &f.resolve(&target).await[0],
            "package_version_conflict",
            true,
        );
        std::fs::remove_dir_all(dir).unwrap();
        f.activate(
            &target,
            json!([{"package":"dark-wake","version":5,"winning_tier":"project"}]),
        );
        unregistered(&f.resolve(&target).await[0], "package_source_missing", true);
        // A tier change is a new reference even when the new tier has no root.
        f.activate(&target, json!([flow("agent")]));
        unregistered(&f.resolve(&target).await[0], "no_flows_root", false);
        assert!(
            f.store.flow_instances(target.agent_id.as_deref()).unwrap()[0]
                .recorded_conflict
                .is_none()
        );
        source(&project.join(".cortexkit/flows"), "// conflict", MANIFEST);
        f.activate(&target, json!([flow("project")]));
        unregistered(
            &f.resolve(&target).await[0],
            "package_version_conflict",
            true,
        );
        f.activate(&target, json!([]));
        assert!(f.resolve(&target).await.is_empty());
        let instance = f
            .store
            .flow_instances(target.agent_id.as_deref())
            .unwrap()
            .remove(0);
        assert!(instance.recorded_conflict.is_none());
        assert_eq!(instance.declared_version, None);
    }

    async fn lost_basal(
        f: &Fixture,
        target: &PersonaActivationTarget,
    ) -> (Arc<Basal>, BasalCoreClient) {
        let basal = Arc::new(Basal::default());
        let client = BasalCoreClient::new(Arc::new(Dialer(basal.clone())));
        let agent = target.agent_id.as_deref().unwrap();
        let instance = f
            .store
            .upsert_flow_instance("dark-wake", agent, Some(4), None, 3)
            .unwrap();
        let marker = f
            .store
            .commit_flow_instance_marker(&instance.flow_id, InstanceOp::Ensure { version: 4 }, 4)
            .unwrap();
        let failure = client
            .instance_ensure(&InstanceEnsureParams {
                package: "dark-wake".into(),
                version: 4,
                agent_id: agent.into(),
                generation: marker.generation as u64,
            })
            .await
            .unwrap_err();
        assert!(
            matches!(failure, BasalCoreError::Refused(error) if error.code == "package_unknown")
        );
        f.store
            .record_flow_instance_reply(
                &instance.flow_id,
                marker.generation,
                InstanceReply::DefinitiveRefusal {
                    reason: "package_unknown".into(),
                },
                5,
            )
            .unwrap();
        assert!(
            f.store
                .flow_package("dark-wake", 4)
                .unwrap()
                .unwrap()
                .needs_registration
        );
        (basal, client)
    }

    #[tokio::test]
    async fn package_unknown_reregisters_matching_bytes_keeps_approval_and_raises_no_card() {
        let f = Fixture::new();
        let target = f.agent("reregister", &f.project("project"));
        source(&f.embedded, SCRIPT, MANIFEST);
        f.activate(&target, json!([flow("registry")]));
        f.resolve(&target).await;
        let approved = f.approve();
        let (basal, client) = lost_basal(&f, &target).await;
        let result = resolve_active_packages_with_embedded_root(
            &f.store,
            &client,
            &target,
            9,
            Some(&f.embedded),
            true,
        )
        .await
        .unwrap()
        .remove(0);
        assert_eq!(result.registration, Some(approved.clone()));
        assert_eq!(
            f.store.flow_package("dark-wake", 4).unwrap(),
            Some(approved)
        );
        assert_eq!(
            basal.sends.lock().unwrap()[1],
            json!({"method":"package.register","params":{"script":SCRIPT,"manifest":MANIFEST}})
        );
        resolve_active_packages_with_embedded_root(
            &f.store,
            &client,
            &target,
            10,
            Some(&f.embedded),
            true,
        )
        .await
        .unwrap();
        assert_eq!(basal.sends.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn altered_or_missing_reregistration_source_keeps_flag_and_approval_without_basal_call() {
        let f = Fixture::new();
        let target = f.agent("altered", &f.project("project"));
        let dir = source(&f.embedded, SCRIPT, MANIFEST);
        f.activate(&target, json!([flow("registry")]));
        f.resolve(&target).await;
        let approved = f.approve();
        let (basal, client) = lost_basal(&f, &target).await;
        std::fs::write(dir.join("script.js"), "// altered").unwrap();
        let resolve = || {
            resolve_active_packages_with_embedded_root(
                &f.store,
                &client,
                &target,
                9,
                Some(&f.embedded),
                true,
            )
        };
        unregistered(
            &resolve().await.unwrap()[0],
            "package_version_conflict",
            true,
        );
        std::fs::remove_file(dir.join("manifest.json")).unwrap();
        unregistered(&resolve().await.unwrap()[0], "package_source_missing", true);
        let row = f.store.flow_package("dark-wake", 4).unwrap().unwrap();
        assert!(row.needs_registration);
        assert_eq!(row.approval_state, PackageApprovalState::Approved);
        assert_eq!(row.code_hash, approved.code_hash);
        assert_eq!(row.approved_at_ms, approved.approved_at_ms);
        assert_eq!(basal.sends.lock().unwrap().len(), 1);
    }

    struct ReplyDialer {
        basal: Arc<Basal>,
        mutation: &'static str,
    }

    impl BasalCoreDialer for ReplyDialer {
        fn open_core(&self) -> BoxFuture<'_, Result<Arc<dyn FlowRoute>, RouteOpenFailure>> {
            let route = Self {
                basal: self.basal.clone(),
                mutation: self.mutation,
            };
            Box::pin(async move { Ok(Arc::new(route) as Arc<dyn FlowRoute>) })
        }
    }

    impl FlowRoute for ReplyDialer {
        fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>> {
            Box::pin(async move {
                let request: Value = serde_json::from_slice(&body).unwrap();
                let mut reply = self
                    .basal
                    .apply(request.clone())
                    .map_err(FlowCallFailure::Refused)?;
                if request["method"] == "package.register" && reply["package"] == "dark-wake" {
                    match self.mutation {
                        "package" => reply["package"] = json!("wrong-id"),
                        "version" => reply["version"] = json!(5),
                        "code_hash" => reply["code_hash"] = json!("wrong-hash"),
                        code => {
                            return Err(FlowCallFailure::Refused(ErrorBody::new(
                                code,
                                "stand-in refusal",
                            )))
                        }
                    }
                }
                Ok(serde_json::to_vec(&json!({"result":reply})).unwrap())
            })
        }
        fn close(&self) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    #[tokio::test]
    async fn reply_identity_hash_mismatches_and_refusals_only_unregister_the_affected_reference() {
        for (mutation, reason) in [
            ("package", "package_register_id_mismatch"),
            ("version", "package_register_version_mismatch"),
            ("code_hash", "package_register_hash_mismatch"),
            ("not_permitted", "not_permitted"),
            ("package_version_conflict", "package_version_conflict"),
        ] {
            let f = Fixture::new();
            let target = f.agent("reply", &f.project("project"));
            source(&f.embedded, SCRIPT, MANIFEST);
            source(
                &f.embedded,
                SCRIPT,
                &MANIFEST.replace("dark-wake", "ci-watch"),
            );
            f.activate(&target, json!([flow("registry"), {"package":"ci-watch","version":4,"winning_tier":"registry"}]));
            let client = BasalCoreClient::new(Arc::new(ReplyDialer {
                basal: f.basal.clone(),
                mutation,
            }));
            let resolved = resolve_active_packages_with_embedded_root(
                &f.store,
                &client,
                &target,
                9,
                Some(&f.embedded),
                true,
            )
            .await
            .unwrap();
            unregistered(&resolved[0], reason, mutation == "package_version_conflict");
            assert!(resolved[1].registration.is_some());
            assert!(f.store.flow_package("dark-wake", 4).unwrap().is_none());

            // The same failed reply during forced registration must not clear
            // the flag, alter an existing approval, or create a consent card.
            f.store
                .register_flow_package("dark-wake", 4, HASH, MANIFEST, 1)
                .unwrap();
            let approved = f.approve();
            f.store
                .set_flow_package_registration_needed("dark-wake", 4, true)
                .unwrap();
            let retry = resolve_active_packages_with_embedded_root(
                &f.store,
                &client,
                &target,
                10,
                Some(&f.embedded),
                true,
            )
            .await
            .unwrap();
            unregistered(&retry[0], reason, mutation == "package_version_conflict");
            let mut expected = approved;
            expected.needs_registration = true;
            assert_eq!(
                f.store.flow_package("dark-wake", 4).unwrap(),
                Some(expected)
            );
        }
    }

    #[tokio::test]
    async fn registered_reference_still_reads_manifest_and_missing_sources_do_not_abort_other_packages(
    ) {
        let f = Fixture::new();
        let target = f.agent("missing", &f.project("project"));
        let dir = source(&f.embedded, SCRIPT, MANIFEST);
        source(
            &f.embedded,
            SCRIPT,
            &MANIFEST.replace("dark-wake", "ci-watch"),
        );
        f.activate(
            &target,
            json!([flow("registry"), {"package":"ci-watch","version":4,"winning_tier":"registry"}]),
        );
        assert!(f
            .resolve(&target)
            .await
            .iter()
            .all(|r| r.registration.is_some()));
        let registered = f.store.flow_package("dark-wake", 4).unwrap();
        std::fs::remove_file(dir.join("manifest.json")).unwrap();
        let resolved = f.resolve(&target).await;
        unregistered(&resolved[0], "package_source_missing", false);
        assert!(resolved[1].registration.is_some());
        assert_eq!(f.store.flow_package("dark-wake", 4).unwrap(), registered);
        assert_eq!(f.basal.sends.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn stored_embedded_flow_persona_sends_the_legacy_digest_but_catalog_personas_do_not() {
        fn payload(role: &str, manifest: Value) -> SourceRevisionPayload {
            SourceRevisionPayload {
                schema: "persona-source-revision/v1".into(),
                role: role.into(),
                layers: vec![crate::persona::revision::SourceLayerDigest {
                    tier: CatalogTier::Registry.as_str().into(),
                    logical_path: format!("personas/{role}"),
                    sha256: "abc".into(),
                    source_kind: Some(SourceLayerKind::Embedded),
                }],
                manifest,
                extends: Vec::new(),
                skills: Vec::new(),
                catalog_pin: None,
            }
        }
        let digest = "4194896d64ef4f692056b77fbbf85546947f4efb25a93b9c98ad8a13d704985d";
        let persona =
            embedded_flow_persona(&payload("swe-head", json!({"display_name": "Alfonso"})))
                .expect("stored SWE head provenance resolves");
        assert_eq!(persona.id, "swe-head");
        assert_eq!(persona.digest, digest);
        assert_eq!(persona.source, PERSONA_SOURCE);
        assert_eq!(persona.title.as_deref(), Some("Alfonso"));
        let installed = crate::catalog_install::InstalledPackages::from_test_head_manifest(
            "---\nname: cortexkit.persona-swe-head\nversion: 1\ndisplay_name: Fixture\nlifecycle: both\nrouting: {iq: 0, eq: 0}\ntools: []\nidentity: {source: registry}\nactivation:\n  target: agent\n  contexts:\n    - {model_family: any, harness: any}\n---\nInstalled test persona.\n",
        );
        let mut catalog = payload("swe-head", json!({"display_name": "Alfonso"}));
        catalog.catalog_pin = installed
            .persona(crate::persona::catalog::loader::DEFAULT_HEAD_PERSONA)
            .unwrap()
            .revision()
            .payload
            .catalog_pin
            .clone();
        assert_eq!(
            embedded_flow_persona(&catalog),
            None,
            "a catalog pin takes precedence even with historical embedded provenance"
        );
        let version = embedded::latest_version("board-tidy").unwrap();
        for (mut revision, expected) in [
            (payload("swe-head", json!({})), Some(digest)),
            (catalog, None),
        ] {
            let f = Fixture::new();
            let target = f.agent("legacy-binding", &f.project("project"));
            revision.manifest["flows"] =
                json!([{"package":"board-tidy","version":version,"winning_tier":"registry"}]);
            f.activate_payload(&target, &revision);
            resolve_active_packages(&f.store, &f.client, &target, 2, true)
                .await
                .unwrap();
            let calls = f.basal.sends.lock().unwrap();
            let register = calls
                .iter()
                .find(|call| call["method"] == "package.register")
                .expect("sent package registration");
            assert_eq!(register["params"]["persona"]["digest"].as_str(), expected);
        }
        // A revision without a display name, or one Basal would refuse, sends
        // none; the id and digest still identify the binding.
        for manifest in [
            json!({}),
            json!({"display_name": " Alfonso"}),
            json!({"display_name": ""}),
        ] {
            let persona = embedded_flow_persona(&payload("swe-head", manifest))
                .expect("built-in persona resolves");
            assert_eq!(persona.title, None);
            assert_eq!(persona.digest, digest);
        }
        assert_eq!(
            embedded_flow_persona(&payload("mason", json!({"display_name": "Mason"}))),
            None,
            "only built-in head personas claim module provenance"
        );
    }
}
