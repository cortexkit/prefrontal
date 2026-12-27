//! Persona activation orchestration.
//!
//! Validation and rendering happen before the store call. The store then inserts
//! revisions, render rows, every pointer, and one activation event in one SQLite
//! transaction, so staged files are never partially published.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, OnceLock};

use prefrontal_core_store::agent_registry::ResolveSessionAgent;
use prefrontal_core_store::{
    AlfonsoCoreStore, ExpectedPersonaActive, PersonaActivationInput, PersonaActivationRecord,
    PersonaActivationTarget, PersonaLedgerError, PersonaLedgerScope, PersonaPointerWrite,
    PersonaRenderWrite, PersonaRevisionWrite, PersonaRollbackInput, PersonaRollbackRevision,
};
use serde_json::{json, Value};

use crate::flow_reconcile::{self, FlowReconciler};

use super::catalog::{load_catalog_role, resolve_catalog_layers, CatalogRootInputs};
use super::context::{ContextTargetKind, PersonaContext};
use super::manifest::{ActivationContext, ActivationTarget, ToolCatalog};
use super::revision::{prepare_loaded_revision, RenderCache};
use super::wire::{
    codes, AuthenticatedActor, CatalogSelector, FlushRequest, PersonaKind, RollbackRequest,
    RollbackRevision, WireError,
};
use serde::{Deserialize, Serialize};

pub mod local_upgrade;

static RENDER_CACHE: OnceLock<RenderCache> = OnceLock::new();

#[cfg(test)]
std::thread_local! {
    pub(crate) static BEFORE_FLUSH_COMMIT: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        std::cell::RefCell::new(None);
}

pub fn expand_selected_targets(
    store: &AlfonsoCoreStore,
    scope: &PersonaLedgerScope,
) -> Result<prefrontal_core_store::PersonaTargetExpansion, WireError> {
    let mut expansion = store
        .expand_persona_targets_with_report(scope)
        .map_err(ledger_error)?;
    for target in &mut expansion.targets {
        if target.agent_id.is_some() {
            target.role = super::catalog::loader::head_persona_role(target.persona_ref.as_deref());
        }
    }
    Ok(expansion)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PersonaActor {
    pub subject: &'static str,
    pub id: String,
}

pub fn authorize_check(
    actor: &AuthenticatedActor,
    selector: Option<&CatalogSelector>,
    store: &AlfonsoCoreStore,
) -> Result<PersonaActor, WireError> {
    let actor = classify_actor(actor, store, "persona.check")?;
    if actor.subject == "agent_self" && matches!(selector, Some(CatalogSelector::Role(_))) {
        let agent = store.get_agent_row(&actor.id).map_err(|error| {
            WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()).retryable()
        })?;
        if let Some(agent) = agent.filter(|agent| {
            agent.role == prefrontal_core_store::agent_registry::AgentRole::Hiree
                && agent.terminal.is_none()
        }) {
            let workspace = store.agent_placement_workspace(&agent).map_err(|error| {
                WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()).retryable()
            })?;
            if workspace.is_some() {
                return Ok(actor);
            }
        }
    }
    authorize_selector(&actor, selector, "persona.check")?;
    Ok(actor)
}

/// Registry targets own their project roots; a caller's directory is never a fallback.
pub fn roots_for_target(
    store: &AlfonsoCoreStore,
    target: &PersonaActivationTarget,
) -> Result<Option<CatalogRootInputs>, WireError> {
    Ok(match resolve_target_roots(store, target)? {
        RootResolution::Resolved(inputs) => Some(inputs),
        RootResolution::Unresolved(_) => None,
    })
}

enum RootResolution<T> {
    Resolved(T),
    Unresolved(&'static str),
}

fn resolve_target_roots(
    store: &AlfonsoCoreStore,
    target: &PersonaActivationTarget,
) -> Result<RootResolution<CatalogRootInputs>, WireError> {
    let project_id = target.project_id.as_deref();
    let stamped_root = match target.agent_id.as_deref().zip(project_id) {
        Some((agent_id, project_id)) => residence_project_root(store, agent_id, project_id)?,
        None if project_id.is_none() => residence_workspace_head_root(store, target)?,
        None => None,
    };
    let root = match (stamped_root, project_id) {
        (Some(root), _) => root,
        (None, None) => return Ok(RootResolution::Unresolved("project_directory_absent")),
        (None, Some(project_id)) => {
            match replica_project_root(store, target.agent_id.as_deref(), project_id)? {
                RootResolution::Resolved(root) => root,
                RootResolution::Unresolved(code) => return Ok(RootResolution::Unresolved(code)),
            }
        }
    };
    if !project_directory_present(Path::new(&root))? {
        return Ok(RootResolution::Unresolved("project_directory_absent"));
    }
    let mut inputs = CatalogRootInputs::from_environment(Some(Path::new(&root)));
    inputs.agent_id = target.agent_id.clone();
    inputs.workspace_id = target.workspace_id.clone();
    Ok(RootResolution::Resolved(inputs))
}

fn residence_workspace_head_root(
    store: &AlfonsoCoreStore,
    target: &PersonaActivationTarget,
) -> Result<Option<String>, WireError> {
    use prefrontal_core_store::agent_registry::{AgentRole, ResidenceState};

    let Some((agent_id, workspace_id)) = target
        .agent_id
        .as_deref()
        .zip(target.workspace_id.as_deref())
    else {
        return Ok(None);
    };
    let read_error =
        |error: String| WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()).retryable();
    let row = store
        .get_agent_row(agent_id)
        .map_err(|error| read_error(error.to_string()))?;
    let residence = row
        .as_ref()
        .filter(|row| {
            row.role == AgentRole::WorkspaceHead
                && row.terminal.is_none()
                && row.project_id.is_none()
                && row.workspace_id.as_deref() == Some(workspace_id)
        })
        .and_then(|row| row.residence.as_ref())
        .filter(|residence| {
            residence.state == ResidenceState::Live
                && crate::residence::is_runner_written_head_harness(residence.harness)
        });
    let Some(root) = residence.and_then(|residence| {
        let address: Value = serde_json::from_str(&residence.address_json).ok()?;
        address["project_root"].as_str().map(str::to_owned)
    }) else {
        return Ok(None);
    };
    if !Path::new(&root).is_absolute() || !project_directory_present(Path::new(&root))? {
        return Ok(None);
    }
    canonical_residence_root(&root).map(Some)
}

/// Placement outlives a host connection. A disconnected Pi head still needs to
/// participate in a flush, without borrowing the operator's project directory.
fn replica_project_root(
    store: &AlfonsoCoreStore,
    agent_id: Option<&str>,
    project_id: &str,
) -> Result<RootResolution<String>, WireError> {
    let store_failure = |error: prefrontal_core_store::CoreStoreError| {
        WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()).retryable()
    };
    let absent = RootResolution::Unresolved("project_directory_absent");
    let roots = if let Some(agent_id) = agent_id {
        let Some((id, _, roots, working_root)) = store
            .agent_project_information(agent_id)
            .map_err(store_failure)?
        else {
            return Ok(absent);
        };
        if id != project_id {
            return Ok(absent);
        }
        if let Some(root) = working_root {
            return Ok(RootResolution::Resolved(root));
        }
        roots
    } else {
        let Some(placement) = store.project_placement(project_id).map_err(store_failure)? else {
            return Ok(absent);
        };
        placement.roots
    };
    Ok(
        match crate::project_information::working_or_single_root(&roots, None) {
            Some(root) if project_directory_present(Path::new(root))? => {
                let canonical = std::fs::canonicalize(root).map_err(|error| {
                    WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()).retryable()
                })?;
                RootResolution::Resolved(canonical.to_string_lossy().into_owned())
            }
            None if roots.len() > 1 => RootResolution::Unresolved("persona_project_root_ambiguous"),
            _ => absent,
        },
    )
}

/// A head's live residence can carry the project root even when no host-side
/// session-addressing row exists. Never use a caller directory as an activation
/// root: the stamped address and agent row must agree on the same project.
fn residence_project_root(
    store: &AlfonsoCoreStore,
    agent_id: &str,
    project_id: &str,
) -> Result<Option<String>, WireError> {
    let row = store
        .get_agent_row(agent_id)
        .map_err(|error| {
            WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()).retryable()
        })?
        .ok_or_else(|| {
            WireError::new(
                "persona_residence_missing",
                "registered persona agent no longer exists",
            )
        })?;
    if row.project_id.as_deref() == Some(project_id) {
        if let Some(workspace) = crate::head_workspace::for_rootless_fonso(store, &row)
            .map_err(super::ops::private_workspace_read_error)?
        {
            return Ok(Some(workspace.path));
        }
    }
    let Some(residence) = row.residence.as_ref() else {
        return Ok(None);
    };
    let address: serde_json::Value =
        serde_json::from_str(&residence.address_json).map_err(|_| {
            WireError::new(
                "persona_residence_root_invalid",
                "agent residence address is malformed",
            )
        })?;
    let Some(root) = address
        .get("project_root")
        .and_then(serde_json::Value::as_str)
        .filter(|root| !root.is_empty())
    else {
        return Ok(None);
    };
    if residence.state != prefrontal_core_store::agent_registry::ResidenceState::Live {
        return Err(WireError::new(
            "persona_residence_not_live",
            "registered persona residence is not live",
        ));
    }
    // A Pi plugin reports its own folder and project, so both must name the
    // agent's project. Runner-head addresses have no project id field: core
    // writes them through agent.create or runner_head.start, so the agent
    // row's project is the whole check.
    let address_project_matches =
        if crate::residence::is_runner_written_head_harness(residence.harness) {
            true
        } else {
            address
                .get("project_id")
                .and_then(serde_json::Value::as_str)
                == Some(project_id)
        };
    if row.project_id.as_deref() != Some(project_id) || !address_project_matches {
        return Err(WireError::new(
            "persona_residence_project_mismatch",
            "agent residence root belongs to a different project",
        ));
    }
    canonical_residence_root(root).map(Some)
}

fn canonical_residence_root(root: &str) -> Result<String, WireError> {
    let root_path = Path::new(root);
    let canonical = std::fs::canonicalize(root_path).map_err(|_| {
        WireError::new(
            "persona_residence_root_invalid",
            "agent residence root cannot be read",
        )
    })?;
    if canonical != root_path {
        return Err(WireError::new(
            "persona_residence_root_invalid",
            "agent residence root is not canonical",
        ));
    }
    Ok(root.to_owned())
}

fn project_directory_present(root: &Path) -> Result<bool, WireError> {
    match std::fs::metadata(root) {
        Ok(metadata) => Ok(metadata.is_dir()),
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
            ) =>
        {
            Ok(false)
        }
        Err(error) => {
            Err(WireError::new("project_directory_unreadable", error.to_string()).retryable())
        }
    }
}

pub fn require_revision_association(
    store: &AlfonsoCoreStore,
    hash: &str,
    target: &str,
) -> Result<(), WireError> {
    if !store
        .persona_revision_belongs_to_target(hash, target)
        .map_err(ledger_error)?
    {
        return Err(WireError::new(
            codes::PERSONA_UNKNOWN_REVISION,
            "persona revision is not associated with the requested target",
        ));
    }
    Ok(())
}

pub fn flush(
    actor: &AuthenticatedActor,
    request: FlushRequest,
    store: &AlfonsoCoreStore,
    tool_catalog: Option<&ToolCatalog>,
) -> Result<Value, WireError> {
    flush_impl(actor, request, store, tool_catalog, None)
}

/// The runtime supplies its shared reconciler so activation can queue flow work
/// without waiting for package registration or any basal instance call.
pub fn flush_with_reconciler(
    actor: &AuthenticatedActor,
    request: FlushRequest,
    store: &AlfonsoCoreStore,
    tool_catalog: Option<&ToolCatalog>,
    reconciler: &Arc<FlowReconciler>,
) -> Result<Value, WireError> {
    flush_impl(actor, request, store, tool_catalog, Some(reconciler))
}

fn flush_impl(
    actor: &AuthenticatedActor,
    request: FlushRequest,
    store: &AlfonsoCoreStore,
    tool_catalog: Option<&ToolCatalog>,
    reconciler: Option<&Arc<FlowReconciler>>,
) -> Result<Value, WireError> {
    let persona_actor = classify_actor(actor, store, "persona.flush")?;
    authorize_selector(&persona_actor, Some(&request.selector), "persona.flush")?;
    let expansion = expand_selected_targets(store, &scope(&request.selector))?;
    let targets = expansion.targets;
    let excluded_hirees = expansion.excluded_hirees;
    if targets.is_empty() && matches!(request.selector, CatalogSelector::Global) {
        validate_expected_targets(request.expected_active.as_deref(), &targets)?;
        let mut response = json!({
            "selector": request.selector.as_str(),
            "reason": request.reason,
            "activated": 0,
            "changes": [],
            "resolved": [], "skipped": [], "failed": [],
            "message": "persona.flush found no registered agents with catalog-backed personas to activate",
            "excluded": flush_exclusion_report(excluded_hirees),
        });
        if reconciler.is_some() {
            response["flows"] = json!({});
        }
        return Ok(response);
    }
    require_nonempty_targets(&targets)?;
    validate_expected_targets(request.expected_active.as_deref(), &targets)?;

    let now = now_ms();
    let mut revisions = BTreeMap::new();
    let mut renders = BTreeMap::new();
    let mut changes = Vec::with_capacity(targets.len());
    let mut skipped = Vec::new();
    let mut resolved = Vec::new();
    let mut failed = Vec::new();
    for target in &targets {
        if let Some(agent_id) = &target.agent_id {
            // The computer an agent lives on holds its persona. A pointer written
            // here would refuse the agent's move to this computer, and the ledger
            // rolls the whole flush back for an agent that moved away.
            if !store
                .agent_held_here(agent_id)
                .map_err(|error| ledger_error(PersonaLedgerError::Store(error.to_string())))?
            {
                skipped.push(json!({"target": target.target, "code": "agent_held_elsewhere"}));
                continue;
            }
            let _commit = crate::catalog_package_persona::activation::commit_lock();
            if catalog_owns_pointer(store, agent_id)? {
                skipped.push(json!({"target": target.target, "code": "catalog_persona_owned"}));
                continue;
            }
        }
        let inputs = match resolve_target_roots(store, target) {
            Ok(RootResolution::Resolved(inputs)) => inputs,
            Ok(RootResolution::Unresolved(code)) => {
                skipped.push(json!({"target": target.target, "code": code}));
                continue;
            }
            Err(error) => {
                failed.push(json!({"target": target.target, "code": error.code, "message": error.message, "retryable": error.retryable}));
                continue;
            }
        };
        let attempt = prepare_target_activation(
            store,
            target,
            &inputs,
            matches!(request.selector, CatalogSelector::Global),
            tool_catalog,
            now,
        );
        match attempt {
            Ok((target_revisions, target_renders, change)) => {
                resolved.push(target.target.clone());
                revisions.extend(target_revisions);
                renders.extend(target_renders);
                changes.push(change);
            }
            Err(error) if error.code == "project_directory_absent" => skipped.push(json!({"target": target.target, "code": error.code})),
            Err(error) => failed.push(
                json!({"target": target.target, "code": error.code, "message": error.message, "retryable": error.retryable}),
            ),
        }
    }

    #[cfg(test)]
    if let Some(hook) = BEFORE_FLUSH_COMMIT.take() {
        hook();
    }
    let commit_guard = crate::catalog_package_persona::activation::commit_lock();
    let mut catalog_owned = BTreeSet::new();
    for change in &changes {
        if let Some(agent_id) = change.target.strip_prefix("agent:") {
            if catalog_owns_pointer(store, agent_id)? {
                catalog_owned.insert(change.target.clone());
                skipped.push(json!({"target": change.target, "code": "catalog_persona_owned"}));
            }
        }
    }
    if !catalog_owned.is_empty() {
        changes.retain(|change| !catalog_owned.contains(&change.target));
        resolved.retain(|target| !catalog_owned.contains(target));
        let hashes: BTreeSet<_> = changes
            .iter()
            .map(|change| &change.source_revision_hash)
            .collect();
        revisions.retain(|hash, _| hashes.contains(hash));
        renders.retain(|(hash, _), _| hashes.contains(hash));
    }
    if changes.is_empty() {
        let mut response = json!({"selector": request.selector.as_str(), "reason": request.reason, "activated": 0, "changes": [], "resolved": resolved, "skipped": skipped, "failed": failed, "excluded": flush_exclusion_report(excluded_hirees)});
        if reconciler.is_some() {
            response["flows"] = json!({});
        }
        return Ok(response);
    }
    let event = store
        .commit_persona_activation(&PersonaActivationInput {
            actor_subject: persona_actor.subject.to_string(),
            actor_id: persona_actor.id,
            selector: request.selector.as_str(),
            reason: request.reason,
            created_at: now,
            changes,
            expected_active: request.expected_active.map(|entries| {
                entries
                    .into_iter()
                    .filter(|entry| resolved.contains(&entry.target))
                    .map(|entry| ExpectedPersonaActive {
                        target: entry.target,
                        source_revision_hash: entry.source_revision_hash,
                    })
                    .collect()
            }),
            revisions: revisions.into_values().collect(),
            renders: renders.into_values().collect(),
            fail_after_pointer_writes: None,
        })
        .map_err(|cause| {
            let mut error = ledger_error(cause);
            error.details["resolved"] = json!([]);
            error.details["rolled_back"] = json!(resolved
                .iter()
                .map(|target| json!({"target": target, "status": "rolled_back"}))
                .collect::<Vec<_>>());
            error.details["skipped"] = json!(skipped);
            error.details["failed"] = json!(failed);
            error.details["excluded"] = flush_exclusion_report(excluded_hirees);
            error
        })?;
    drop(commit_guard);
    let mut response = event_json(&event);
    let mut flows = BTreeMap::new();
    let mut flow_errors = BTreeMap::new();
    if let Some(reconciler) = reconciler {
        // Use the committed event, not the expansion: failed or skipped targets
        // did not activate. A queue failure must not hide the successful commit
        // or prevent other changed agents from being queued; recovery repairs it.
        for target in targets.iter().filter(|target| {
            event
                .changes
                .iter()
                .any(|change| change.target == target.target)
        }) {
            match flow_reconcile::activation(reconciler, std::slice::from_ref(target)) {
                Ok(summary) => flows.extend(summary),
                Err(error) => {
                    flow_errors.insert(target.target.clone(), error);
                }
            }
        }
        response["flows"] = json!(flows);
    }
    if !flow_errors.is_empty() {
        response["flow_errors"] = json!(flow_errors);
    }
    response["excluded"] = flush_exclusion_report(excluded_hirees);
    response["resolved"] = json!(resolved);
    response["skipped"] = json!(skipped);
    response["failed"] = json!(failed);
    Ok(response)
}

type PreparedActivation = (
    BTreeMap<String, PersonaRevisionWrite>,
    BTreeMap<(String, String), PersonaRenderWrite>,
    PersonaPointerWrite,
);

/// Load, validate, and render one activation target. `allow_registry_tier`
/// is true for the global selector; an agent-addressed operator flush may not activate a bundle
/// that has no authored layer of its own.
fn prepare_target_activation(
    store: &AlfonsoCoreStore,
    target: &PersonaActivationTarget,
    inputs: &CatalogRootInputs,
    allow_registry_tier: bool,
    tool_catalog: Option<&ToolCatalog>,
    now: i64,
) -> Result<PreparedActivation, WireError> {
    let project_root = inputs.project_root.as_deref();
    let loaded = load_catalog_role(&inputs, &target.role, tool_catalog)
        .map_err(|failure| {
            WireError::new(failure.code, failure.message).with_details(failure.details)
        })?
        .ok_or_else(|| {
            WireError::new(
                codes::PERSONA_UNKNOWN_ROLE,
                format!("catalog role `{}` was not found", target.role),
            )
        })?;
    let roots = resolve_catalog_layers(&inputs, &target.role);
    if !allow_registry_tier
        && roots
            .iter()
            .all(|layer| layer.tier == super::manifest::CatalogTier::Registry)
    {
        return Err(WireError::new(
            codes::INVALID_REQUEST,
            "registry-tier bundles activate only through the global selector",
        )
        .with_details(json!({ "failure_class": "persona_registry_activation_scope" })));
    }
    let prepared = prepare_loaded_revision(&inputs, &loaded)
        .map_err(|error| WireError::new(codes::PERSONA_PARSE_FAILURE, error.to_string()))?;
    let activation = prepare_loaded_activation(store, target, &loaded, prepared, now)?;
    // Do not publish a base-only capture if its bound project vanished during preparation.
    if !project_directory_present(project_root.expect("bound project root"))? {
        return Err(WireError::new(
            "project_directory_absent",
            "project directory disappeared during preparation",
        ));
    }
    Ok(activation)
}

/// Validate and render the captured composition before handing immutable rows
/// to the ledger transaction.
fn prepare_loaded_activation(
    store: &AlfonsoCoreStore,
    target: &PersonaActivationTarget,
    loaded: &super::catalog::LoadedCatalogRole,
    prepared: super::revision::PreparedSourceRevision,
    now: i64,
) -> Result<PreparedActivation, WireError> {
    let mut revisions = BTreeMap::new();
    let mut renders = BTreeMap::new();
    let expected_kind = if target.agent_id.is_some() {
        ActivationTarget::Agent
    } else {
        ActivationTarget::Role
    };
    if loaded.manifest.activation.target != expected_kind {
        return Err(WireError::new(
            codes::INVALID_REQUEST,
            format!(
                "catalog role `{}` cannot activate target `{}`",
                target.role, target.target
            ),
        ));
    }
    if !loaded.manifest.requires.is_empty() {
        return Err(WireError::new(
            codes::PERSONA_REQUIRES_UNSUPPORTED,
            "persona.flush cannot activate requires until host preflight is available",
        ));
    }
    let saved_options = target
        .agent_id
        .as_deref()
        .map(|agent_id| store.agent_persona_options(agent_id))
        .transpose()
        .map_err(|error| WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()))?;
    for declared in &loaded.manifest.activation.contexts {
        let mut context = declared_context(&loaded, target, declared);
        context.options =
            super::manifest::effective_options(&loaded.manifest.options, saved_options.as_ref());
        if target.agent_id.is_some() {
            context.user = Some(
                store
                    .user_profile_context(target.project_id.as_deref())
                    .map_err(|error| {
                        WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string())
                    })?,
            );
        }
        let context_hash = context.context_hash();
        let cache = RENDER_CACHE.get_or_init(|| {
            prefrontal_core::held_memory::register(|report| {
                if let Some(cache) = RENDER_CACHE.get() {
                    cache.held_memory(report);
                }
            });
            RenderCache::default()
        });
        let material = cache
            .get_or_render(&prepared.source_revision_hash, &context_hash, || {
                prepared
                    .templates
                    .render(&context.canonical_value())
                    .map_err(|failure| super::revision::RenderCacheError(failure.message))
            })
            .map_err(|error| WireError::new(codes::PERSONA_RENDER_FAILURE, error.0))?;
        renders.insert(
            (prepared.source_revision_hash.clone(), context_hash.clone()),
            PersonaRenderWrite {
                source_revision_hash: prepared.source_revision_hash.clone(),
                context_hash,
                material_hash: material.material_hash.clone(),
                bytes_utf8: material.bytes_utf8.clone(),
                created_at: now,
            },
        );
    }
    revisions.insert(
        prepared.source_revision_hash.clone(),
        PersonaRevisionWrite {
            source_revision_hash: prepared.source_revision_hash.clone(),
            role: target.role.clone(),
            payload_json: prepared.payload.canonical_json(),
            template_bundle_json: prepared.template_bundle_json(),
            created_at: now,
        },
    );
    let change = PersonaPointerWrite {
        target: target.target.clone(),
        role: target.role.clone(),
        source_revision_hash: prepared.source_revision_hash,
    };
    Ok((revisions, renders, change))
}

/// A pending persona choice does not change the revision the runner is using.
/// Older plans may identify that revision only in their system-text options.
pub fn applied_head_revision(
    store: &AlfonsoCoreStore,
    agent_id: &str,
) -> Result<Option<String>, WireError> {
    let active = store
        .active_persona_revision(&format!("agent:{agent_id}"))
        .map_err(ledger_error)?;
    let store_error = |error: prefrontal_core_store::CoreStoreError| {
        WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string())
    };
    if store
        .applied_catalog_plan(agent_id)
        .map_err(store_error)?
        .is_some()
        || store
            .agent_has_local_persona(agent_id)
            .map_err(store_error)?
    {
        return Ok(active);
    }
    let Some(binding) = store.runner_head_binding(agent_id).map_err(store_error)? else {
        return Ok(None);
    };
    // Archiving forgets the applied catalog plan. The runner reads the persona of the kept
    // plan before it takes the chat back.
    if binding.adopted_at_ms.is_none()
        && !store
            .resumes_archived_plan(agent_id, &binding.plan_identity)
            .map_err(store_error)?
    {
        return Ok(None);
    }
    let plan = crate::fetch_plan::head_selection::applied_head_plan(store, &binding)
        .map_err(store_error)?;
    let stamped = plan["system_text_items"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|item| {
            item["provider"]
                .as_str()
                .is_some_and(prefrontal_core::is_self)
        })
        .and_then(|item| {
            item["params"][crate::forwarding_provider::system_text::OPTIONS_REVISION_PARAM].as_str()
        });
    match (stamped, active) {
        (Some(hash), Some(active)) if hash == active => Ok(Some(active)),
        (None, Some(active)) => {
            // Before plans recorded a revision, the stored active pointer
            // supplied SWE head material. Keep using it for an adopted plan.
            let role = store.persona_revision_role(&active).map_err(ledger_error)?;
            Ok((role.as_deref() == Some("swe-head")).then_some(active))
        }
        _ => Ok(None),
    }
}

fn catalog_owns_pointer(store: &AlfonsoCoreStore, agent: &str) -> Result<bool, WireError> {
    if store
        .agent_has_local_persona(agent)
        .map_err(|error| ledger_error(PersonaLedgerError::Store(error.to_string())))?
    {
        return Ok(true);
    }
    let read_error = |error: prefrontal_core_store::CoreStoreError| {
        ledger_error(PersonaLedgerError::Store(error.to_string()))
    };
    if store
        .catalog_hire_persona(agent)
        .map_err(read_error)?
        .is_some()
        || store
            .agent_has_catalog_configuration(agent)
            .map_err(read_error)?
        || store
            .applied_catalog_plan(agent)
            .map_err(read_error)?
            .is_some_and(|signature| signature.persona.starts_with('@'))
    {
        return Ok(true);
    }
    Ok(false)
}

pub fn rollback(
    actor: &AuthenticatedActor,
    request: RollbackRequest,
    store: &AlfonsoCoreStore,
) -> Result<Value, WireError> {
    let persona_actor = classify_actor(actor, store, "persona.rollback")?;
    authorize_targets(&persona_actor, &request.targets, "persona.rollback")?;
    let _commit = crate::catalog_package_persona::activation::commit_lock();
    let mut catalog_targets = Vec::new();
    for agent in request
        .targets
        .iter()
        .filter_map(|target| target.strip_prefix("agent:"))
    {
        if catalog_owns_pointer(store, agent)? {
            catalog_targets.push(agent);
        }
    }
    if !catalog_targets.is_empty() {
        return Err(WireError::new(
            "catalog_persona_owned",
            crate::catalog_package_persona::activation::ROLLBACK_OWNED,
        )
        .with_details(json!({"agents": catalog_targets})));
    }
    let revision = match request.revision {
        RollbackRevision::ActivationId(id) => PersonaRollbackRevision::ActivationId(id),
        RollbackRevision::SourceRevisionHash(hash) => {
            if persona_actor.subject == "agent_self" {
                for target in &request.targets {
                    require_revision_association(store, &hash, target)?;
                }
            }
            PersonaRollbackRevision::SourceRevisionHash(hash)
        }
    };
    let event = store
        .rollback_persona_activation(&PersonaRollbackInput {
            actor_subject: persona_actor.subject.to_string(),
            actor_id: persona_actor.id,
            targets: request.targets,
            revision,
            expected_active: request
                .expected_active
                .into_iter()
                .map(|entry| ExpectedPersonaActive {
                    target: entry.target,
                    source_revision_hash: entry.source_revision_hash,
                })
                .collect(),
            reason: request.reason,
            created_at: now_ms(),
            fail_after_pointer_writes: None,
        })
        .map_err(ledger_error)?;
    Ok(event_json(&event))
}

pub(super) fn authorize_person(
    actor: &AuthenticatedActor,
    store: &AlfonsoCoreStore,
    action: &'static str,
) -> Result<(), WireError> {
    let actor = classify_actor(actor, store, action)?;
    if actor.subject == "operator" {
        Ok(())
    } else {
        Err(unauthorized(actor.subject, action))
    }
}

fn classify_actor(
    actor: &AuthenticatedActor,
    store: &AlfonsoCoreStore,
    action: &'static str,
) -> Result<PersonaActor, WireError> {
    if actor.person {
        return Ok(PersonaActor {
            subject: "operator",
            id: actor.session_id.clone(),
        });
    }
    match store
        .resolve_live_agent_id_by_session_id(&actor.session_id)
        .map_err(|error| WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()))?
    {
        ResolveSessionAgent::Live(agent_id) => Ok(PersonaActor {
            subject: "agent_self",
            id: agent_id,
        }),
        ResolveSessionAgent::Ambiguous | ResolveSessionAgent::NotFound => {
            Err(unauthorized("unknown", action))
        }
    }
}

fn authorize_selector(
    actor: &PersonaActor,
    selector: Option<&CatalogSelector>,
    action: &'static str,
) -> Result<(), WireError> {
    if actor.subject == "operator" {
        return Ok(());
    }
    if matches!(selector, Some(CatalogSelector::Agent(agent_id)) if agent_id == &actor.id) {
        Ok(())
    } else {
        Err(unauthorized(actor.subject, action))
    }
}

fn authorize_targets(
    actor: &PersonaActor,
    targets: &[String],
    action: &'static str,
) -> Result<(), WireError> {
    if actor.subject == "operator"
        || (targets.len() == 1 && targets[0] == format!("agent:{}", actor.id))
    {
        Ok(())
    } else {
        Err(unauthorized(actor.subject, action))
    }
}

fn unauthorized(subject: &str, action: &str) -> WireError {
    WireError::new(
        codes::PERSONA_UNAUTHORIZED,
        format!("{subject} is not authorized for {action}"),
    )
    .with_details(json!({ "subject_class": subject, "action": action }))
}

fn require_nonempty_targets(targets: &[PersonaActivationTarget]) -> Result<(), WireError> {
    if targets.is_empty() {
        Err(WireError::new(
            codes::PERSONA_FLUSH_EMPTY_SCOPE,
            "persona.flush selector expands to no activation targets",
        ))
    } else {
        Ok(())
    }
}

fn validate_expected_targets(
    expected: Option<&[super::wire::ExpectedActiveRequest]>,
    targets: &[PersonaActivationTarget],
) -> Result<(), WireError> {
    let Some(expected) = expected else {
        return Ok(());
    };
    if expected.len() != targets.len()
        || expected
            .iter()
            .zip(targets)
            .any(|(expected, target)| expected.target != target.target)
    {
        return Err(WireError::new(
            codes::INVALID_REQUEST,
            "expected_active must name the exact expanded target set in CR-14 order",
        ));
    }
    Ok(())
}

fn scope(selector: &CatalogSelector) -> PersonaLedgerScope {
    match selector {
        CatalogSelector::Agent(id) => PersonaLedgerScope::Agent(id.clone()),
        CatalogSelector::Project(id) => PersonaLedgerScope::Project(id.clone()),
        CatalogSelector::Workspace(id) => PersonaLedgerScope::Workspace(id.clone()),
        CatalogSelector::Global => PersonaLedgerScope::Global,
        CatalogSelector::Role(role) => PersonaLedgerScope::Role(role.clone()),
    }
}

fn declared_context(
    loaded: &super::catalog::LoadedCatalogRole,
    target: &PersonaActivationTarget,
    declared: &ActivationContext,
) -> PersonaContext {
    let (kind, name, agent_id) = match loaded.manifest.activation.target {
        ActivationTarget::Agent => (
            ContextTargetKind::Agent,
            target
                .agent_name
                .clone()
                .map(Value::String)
                .unwrap_or_else(|| Value::String(loaded.manifest.display_name.clone())),
            target
                .agent_id
                .clone()
                .map(Value::String)
                .unwrap_or(Value::Null),
        ),
        ActivationTarget::Role => (ContextTargetKind::Role, Value::Null, Value::Null),
    };
    let tools = loaded
        .manifest
        .tools
        .iter()
        .map(|tool| (tool.clone(), Value::Bool(true)))
        .collect::<serde_json::Map<_, _>>();
    let value = json!({
        "agent": {
            "name": name,
            "agent_id": agent_id,
            "project": target.project_id,
            "workspace": target.workspace_id,
            "role": loaded.role,
        },
        "model": {
            "provider": "unknown", "id": "unknown",
            "family": declared.model_family, "variant": "unknown",
        },
        "harness": {
            "id": declared.harness,
            "capabilities": { "enqueue_native": false, "steer_native": false },
        },
        "tools": tools,
        "mcp": {},
        "demand": { "iq": loaded.manifest.routing.iq, "eq": loaded.manifest.routing.eq },
        "config": {
            "tools": { "mode": "unknown" },
            "board": { "enabled": false },
            "athena": { "enabled": false },
            "status_line": { "gh": false },
            "substrates": { "default": "unknown", "workloads": {} },
        },
        "env": { "os": "unknown", "timezone": "UTC", "locale": "en-US" },
    });
    PersonaContext::parse(&value, kind).expect("declared context follows persona-context/v1")
}

fn event_json(event: &PersonaActivationRecord) -> Value {
    serde_json::to_value(event).expect("activation record serialization is infallible")
}

fn flush_exclusion_report(excluded_hirees: usize) -> Value {
    json!({
        "count": excluded_hirees,
        "reason": "no persona targets excluded",
    })
}

fn ledger_error(error: PersonaLedgerError) -> WireError {
    match error {
        PersonaLedgerError::Invalid(message) => WireError::new(codes::INVALID_REQUEST, message),
        PersonaLedgerError::StaleFence => WireError::new(
            codes::PERSONA_UNAUTHORIZED,
            "expected_active does not match the active revision set",
        ),
        PersonaLedgerError::UnknownRevision => WireError::new(
            codes::PERSONA_UNKNOWN_REVISION,
            "the requested persona revision is unavailable",
        ),
        PersonaLedgerError::Store(message) => {
            WireError::new(codes::PERSONA_STORE_FAILURE, message).retryable()
        }
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

pub const PERSISTED_LEG_FIELD_NAMES: [&str; 7] = [
    "source_revision_hash",
    "top_tier",
    "context_hash",
    "contract_hash",
    "rendered_digest",
    "persona_kind",
    "role_id",
];

pub const ATTEMPTED_RESOLUTION_FIELD_NAMES: [&str; 9] = [
    "role_id",
    "persona_kind",
    "resolution_scope",
    "failure_stage",
    "source_revision_hash",
    "top_tier",
    "context_hash",
    "contract_hash",
    "rendered_digest",
];

pub const ROLE_TOP_TIERS: [&str; 4] = ["base", "global", "workspace", "project"];
pub const AGENT_TOP_TIERS: [&str; 5] = ["registry", "global", "workspace", "project", "agent"];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureStage {
    TransportUnavailable,
    ContextParse,
    BaseRender,
}

impl FailureStage {
    pub const ALL: [Self; 3] = [
        Self::TransportUnavailable,
        Self::ContextParse,
        Self::BaseRender,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::TransportUnavailable => "transport_unavailable",
            Self::ContextParse => "context_parse",
            Self::BaseRender => "base_render",
        }
    }
}

/// The seven persisted leg identity fields recorded in llm_attempt, manager_task,
/// and the sidekick decision ledger. All identity fields are non-null; contract_hash
/// is written as the empty string when no derived contract exists.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LegIdentity {
    pub source_revision_hash: String,
    pub top_tier: String,
    pub context_hash: String,
    pub contract_hash: String,
    pub rendered_digest: String,
    pub persona_kind: PersonaKind,
    pub role_id: String,
}

impl LegIdentity {
    pub fn new(
        source_revision_hash: impl Into<String>,
        top_tier: impl Into<String>,
        context_hash: impl Into<String>,
        contract_hash: Option<String>,
        rendered_digest: impl Into<String>,
        persona_kind: PersonaKind,
        role_id: impl Into<String>,
    ) -> Self {
        Self {
            source_revision_hash: source_revision_hash.into(),
            top_tier: top_tier.into(),
            context_hash: context_hash.into(),
            contract_hash: contract_hash.unwrap_or_default(),
            rendered_digest: rendered_digest.into(),
            persona_kind,
            role_id: role_id.into(),
        }
    }
}

/// Failed closed dispatch record with exactly nine field names.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptedResolution {
    pub role_id: String,
    pub persona_kind: PersonaKind,
    pub resolution_scope: String,
    pub failure_stage: FailureStage,
    pub source_revision_hash: Option<String>,
    pub top_tier: Option<String>,
    pub context_hash: Option<String>,
    pub contract_hash: Option<String>,
    pub rendered_digest: Option<String>,
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::basal_core_client::stand_in::{Basal, Control, Dialer, Pause};
    use crate::basal_core_client::BasalCoreClient;
    use prefrontal_core_store::agent_registry::AgentRole;
    use prefrontal_core_store::flow_instance::{instance_flow_id, FlowInstanceRow};
    use prefrontal_core_store::flow_package::PackageApprovalState;
    use prefrontal_core_store::ScratchDir;
    use std::time::Duration;

    const STAGED_TEST_ROLE: &str = "cortexkit.persona-swe-head";

    fn staged_path(root: &Path) -> std::path::PathBuf {
        root.join(".cortexkit/personas")
            .join(STAGED_TEST_ROLE)
            .join("PERSONA.md")
    }

    fn write_staged_persona(root: &Path, references: &str, prompt: &str) {
        let path = staged_path(root);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, format!(
            "---\nname: {STAGED_TEST_ROLE}\nversion: 1\ndisplay_name: Fixture\nlifecycle: both\nrouting: {{iq: 0, eq: 0}}\ntools: []\nidentity: {{source: registry}}\nactivation:\n  target: agent\n  contexts:\n    - {{model_family: any, harness: any}}\nflows: [{references}]\n---\n{prompt}\n"
        )).unwrap();
    }

    /// Both activation and terminal-operation tests use catalog files and the
    /// generation-enforcing basal stand-in, rather than bypassing their triggers.
    pub struct FlowFixture {
        pub store: Arc<AlfonsoCoreStore>,
        pub reconciler: Arc<FlowReconciler>,
        pub basal: Arc<Basal>,
        scratch: ScratchDir,
    }

    impl FlowFixture {
        pub fn new(packages: &[&str]) -> Self {
            let scratch = ScratchDir::new("persona-flow-lifecycle");
            let store = Arc::new(
                prefrontal_core_store::open_migrated_for_tests(
                    &prefrontal_core_store::dev_descriptor(
                        "persona-flow-lifecycle",
                        scratch.join("store.db").to_string_lossy(),
                    ),
                )
                .unwrap(),
            );
            store
                .seed_board_boot_agent_for_tests("agent_operator", "operator", AgentRole::Head)
                .unwrap();
            let basal = Arc::new(Basal::default());
            let client = Arc::new(BasalCoreClient::new(Arc::new(Dialer(basal.clone()))));
            let catalog = Arc::new(crate::flow_reconcile::MutableFlowCatalog(
                std::sync::Mutex::new(Ok(
                    crate::flow_reconcile::FixedFlowCatalog::basal_approvals().0,
                )),
            ));
            let reconciler = FlowReconciler::new(store.clone(), client, catalog.clone());
            for package in packages {
                let root = scratch.join(format!(".cortexkit/flows/{package}/1"));
                std::fs::create_dir_all(&root).unwrap();
                std::fs::write(root.join("script.js"), "// package script bytes\n").unwrap();
                std::fs::write(
                    root.join("manifest.json"),
                    json!({
                        "format": 1, "id": package, "version": 1, "purpose": "Nudge this agent",
                        "trigger": {"schedule": {"interval": "15m"}},
                        "sinks": [{"agent": "$self", "digest_max": "wake"}], "status": ["$self"]
                    })
                    .to_string(),
                )
                .unwrap();
            }
            let fixture = Self {
                store,
                reconciler,
                basal,
                scratch,
            };
            fixture.set_flows(packages);
            fixture
        }

        pub fn set_flows(&self, packages: &[&str]) {
            let references = packages
                .iter()
                .map(|package| format!("{{package: {package}, version: 1}}"))
                .collect::<Vec<_>>()
                .join(", ");
            write_staged_persona(self.scratch.path(), &references, "Flow lifecycle fixture");
        }

        pub fn agent(&self, name: &str) -> String {
            self.agent_with_persona(name, None)
        }

        fn agent_with_persona(&self, name: &str, persona: Option<&str>) -> String {
            use prefrontal_core_store::agent_registry::{
                AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
            };
            let root = std::fs::canonicalize(self.scratch.path()).unwrap();
            let project_id = format!("pj-{name}");
            let row = self
                .store
                .claim_for_create(
                    &CreateAgentRow {
                        name: format!("Alfonso-{name}"),
                        tag: "head".into(),
                        role: AgentRole::Head,
                        project_id: Some(project_id.clone()),
                        workspace_id: None,
                        persona_ref: persona.map(str::to_owned),
                        residence: AgentResidence {
                            machine_id: self
                                .store
                                .ensure_local_machine_binding()
                                .unwrap()
                                .machine_id,
                            harness: ResidenceHarness::Pi,
                            address_json: json!({"v":1,"route":"pi_plugin","session":name,
                        "registration_id":format!("reg-{name}"),"project_root":root,
                        "project_id":project_id,"connection_epoch":1,"generation":1})
                            .to_string(),
                            epoch: 1,
                            state: ResidenceState::Live,
                        },
                        created_at_ms: 1,
                    },
                    Some("ws-persona"),
                )
                .unwrap();
            self.basal.agent(&row.agent_id);
            row.agent_id
        }

        pub fn flush(&self) -> Value {
            flush_with_reconciler(
                &AuthenticatedActor {
                    session_id: "operator".into(),
                    person: true,
                },
                FlushRequest::parse(&json!({"selector": "global", "reason": "flow lifecycle"}))
                    .unwrap(),
                &self.store,
                None,
                &self.reconciler,
            )
            .unwrap()
        }

        pub async fn idle(&self) {
            tokio::time::timeout(Duration::from_secs(10), async {
                while Arc::strong_count(&self.reconciler) > 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("lifecycle reconciliation did not complete");
        }

        pub async fn approve(&self, packages: &[&str]) {
            // Seed stored approval for assertions about local package state.
            for package in packages {
                self.store
                    .set_flow_package_approval(package, 1, PackageApprovalState::Approved, now_ms())
                    .unwrap();
                flow_reconcile::approval_changed(&self.reconciler, package, 1).unwrap();
            }
            self.idle().await;
        }

        pub fn calls(&self, method: &str) -> Vec<Value> {
            self.basal
                .sends
                .lock()
                .unwrap()
                .iter()
                .filter(|call| call["method"] == method)
                .cloned()
                .collect()
        }

        fn calls_for_package(&self, method: &str, package: &str) -> Vec<Value> {
            self.calls(method)
                .into_iter()
                .filter(|call| call["params"]["package"] == package)
                .collect()
        }

        pub fn row(&self, package: &str, agent: &str) -> FlowInstanceRow {
            self.store
                .flow_instance(&instance_flow_id(package, agent))
                .unwrap()
                .unwrap()
        }

        pub fn assert_active(&self, package: &str, agent: &str) {
            let row = self.row(package, agent);
            // The confirmed version is whatever the persona declares; Basal must hold the same.
            let (version, removed) = self.basal.instance(package, agent).unwrap();
            assert!(!removed);
            assert_eq!(row.confirmed_version, Some(version as i64));
            assert!(row.marker.is_none());
            assert!(row.removed_at_ms.is_none());
            assert!(self
                .store
                .flow_instance_scope(&row.flow_id)
                .unwrap()
                .is_none());
        }

        pub fn assert_removed(&self, package: &str, agent: &str) {
            let row = self.row(package, agent);
            assert!(row.confirmed_version.is_none());
            assert!(row.marker.is_none());
            assert!(row.removed_at_ms.is_some());
            assert!(row.admitted_versions.is_empty());
            assert!(self
                .store
                .flow_instance_scope(&row.flow_id)
                .unwrap()
                .is_none());
            assert_eq!(
                self.basal
                    .instance(package, agent)
                    .map(|(_, removed)| removed),
                Some(true)
            );
        }
    }

    #[tokio::test]
    async fn flush_reports_queued_flows_for_each_committed_agent_without_waiting_on_basal() {
        let f = FlowFixture::new(&["dark-wake"]);
        let a = f.agent("alpha");
        let b = f.agent("beta");
        let root = std::fs::canonicalize(f.scratch.path()).unwrap();
        let failed = head_with_residence(
            &f.store,
            "wrong-project",
            prefrontal_core_store::agent_registry::ResidenceHarness::Pi,
            &root,
            Some("pj-other"),
        );
        let pause = Arc::new(Pause::default());
        f.basal.control(Control::PauseBefore(pause.clone()));
        let reply = f.flush();
        assert_eq!(reply["changes"].as_array().unwrap().len(), 2);
        assert_eq!(
            reply["failed"][0]["target"],
            format!("agent:{}", failed.agent_id)
        );
        assert_eq!(reply["flows"].as_object().unwrap().len(), 2);
        for agent in [&a, &b] {
            assert_eq!(
                reply["flows"][agent],
                json!([{"package":"dark-wake", "action":"pending", "reason":"unregistered", "state":"queued"}])
            );
            assert!(f
                .store
                .active_persona_revision(&format!("agent:{agent}"))
                .unwrap()
                .is_some());
        }
        tokio::time::timeout(Duration::from_secs(10), pause.entered.notified())
            .await
            .unwrap();
        pause.release.notify_one();
        f.idle().await;
        assert!(f
            .store
            .flow_instances(Some(&failed.agent_id))
            .unwrap()
            .is_empty());
        assert!(f.calls("package.get").is_empty());
        let registrations = f.calls("package.register");
        assert!(registrations.iter().any(|call| {
            serde_json::from_str::<Value>(call["params"]["manifest"].as_str().unwrap()).unwrap()
                ["id"]
                == "dark-wake"
        }));
        for agent in [&a, &b] {
            let row = f.row("dark-wake", agent);
            assert_eq!(row.confirmed_version, Some(1));
            assert!(row.marker.is_none());
        }
    }

    /// Neither a Fonso known only from the shared registry nor one that moved
    /// away keeps the others from getting their persona.
    #[tokio::test]
    async fn flush_skips_agents_that_live_on_another_computer() {
        let f = FlowFixture::new(&[]);
        let [here, elsewhere, left] = ["alpha", "beta", "gamma"].map(|name| f.agent(name));
        f.store
            .record_entorhinal_residence(
                &prefrontal_core_store::entorhinal_residence::EntorhinalResidence {
                    agent_id: elsewhere.clone(),
                    status: "held_elsewhere".into(),
                    holder: None,
                    holder_box: Some("b".repeat(32)),
                    holder_name: None,
                    epoch: 1,
                    observed_at_ms: 1,
                },
            )
            .unwrap();
        let conn = rusqlite::Connection::open(f.scratch.join("store.db")).unwrap();
        for sql in [
            "INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
             VALUES('cut',?1,'[]','exported',1)",
            "INSERT INTO agent_move_tombstone(agent_id,cut_id,destination_machine_id)
             VALUES(?1,'cut','other-computer')",
        ] {
            conn.execute(sql, [&left]).unwrap();
        }
        let reply = f.flush();
        f.idle().await;
        assert_eq!(reply["resolved"], json!([format!("agent:{here}")]));
        let mut skipped = [&elsewhere, &left].map(
            |agent| json!({"target": format!("agent:{agent}"), "code": "agent_held_elsewhere"}),
        );
        skipped.sort_by_key(|skip| skip["target"].as_str().map(str::to_owned));
        // The fixture's operator is skipped too: its project has no directory.
        let elsewhere_skips: Vec<_> = reply["skipped"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|skip| skip["code"] == "agent_held_elsewhere")
            .collect();
        assert_eq!(json!(elsewhere_skips), json!(skipped));
        for (agent, active) in [(&here, true), (&elsewhere, false), (&left, false)] {
            let pointer = f
                .store
                .active_persona_revision(&format!("agent:{agent}"))
                .unwrap();
            assert_eq!(pointer.is_some(), active, "{agent}");
        }
    }

    #[test]
    fn flush_with_reconciler_reports_empty_flows_when_no_target_commits() {
        let f = FlowFixture::new(&["dark-wake"]);
        assert_eq!(f.flush()["flows"], json!({}));
        let root = std::fs::canonicalize(f.scratch.path()).unwrap();
        head_with_residence(
            &f.store,
            "wrong-project",
            prefrontal_core_store::agent_registry::ResidenceHarness::Pi,
            &root,
            Some("pj-other"),
        );
        let reply = f.flush();
        assert_eq!(reply["flows"], json!({}));
        assert_eq!(reply["changes"], json!([]));
        assert_eq!(reply["failed"].as_array().unwrap().len(), 1);
        assert!(f.basal.sends.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn later_agent_flush_reuses_registered_package_without_a_local_card() {
        let f = FlowFixture::new(&["dark-wake"]);
        let a = f.agent("alpha");
        let b = f.agent("beta");
        f.flush();
        f.idle().await;
        let card = f
            .store
            .flow_package("dark-wake", 1)
            .unwrap()
            .unwrap()
            .elicitation_id;
        assert!(card.is_none());
        f.approve(&["dark-wake"]).await;
        for agent in [&a, &b] {
            f.assert_active("dark-wake", agent);
        }
        assert_eq!(
            f.calls_for_package("flow.instance.ensure", "dark-wake")
                .len(),
            2
        );

        let c = f.agent("gamma");
        assert!(f
            .store
            .active_persona_revision(&format!("agent:{c}"))
            .unwrap()
            .is_none());
        assert_eq!(f.flush()["failed"], json!([]));
        assert!(f
            .store
            .active_persona_revision(&format!("agent:{c}"))
            .unwrap()
            .is_some());
        f.idle().await;
        f.assert_active("dark-wake", &c);
        let ensures = f.calls_for_package("flow.instance.ensure", "dark-wake");
        assert_eq!(ensures.len(), 3);
        assert_eq!(
            ensures
                .iter()
                .map(|call| call["params"]["agent_id"].as_str().unwrap())
                .collect::<std::collections::BTreeSet<_>>(),
            std::collections::BTreeSet::from([a.as_str(), b.as_str(), c.as_str()])
        );
        assert!(f.calls("package.get").is_empty());
        assert_eq!(
            f.store
                .flow_package("dark-wake", 1)
                .unwrap()
                .unwrap()
                .elicitation_id,
            card
        );
    }

    #[tokio::test]
    async fn dropping_and_readding_package_removes_then_ensures_the_same_instance_ids() {
        let f = FlowFixture::new(&["dark-wake"]);
        let agents = [f.agent("alpha"), f.agent("beta")];
        f.flush();
        f.idle().await;
        f.approve(&["dark-wake"]).await;
        let before = agents
            .iter()
            .map(|agent| f.row("dark-wake", agent))
            .collect::<Vec<_>>();
        for agent in &agents {
            f.assert_active("dark-wake", agent);
        }

        f.set_flows(&[]);
        let reply = f.flush();
        for agent in &agents {
            let removed = reply["flows"][agent]
                .as_array()
                .unwrap()
                .iter()
                .find(|flow| flow["package"] == "dark-wake")
                .unwrap();
            assert_eq!(removed["action"], "remove");
            assert_eq!(removed["state"], "queued");
        }
        // Runtime authority must revoke at the activation commit by observing
        // its revision, before this queued work runs. This lifecycle test checks
        // removal-marker completion separately, without waiting in the flush.
        f.idle().await;
        assert_eq!(
            f.calls_for_package("flow.instance.remove", "dark-wake")
                .len(),
            2
        );
        for agent in &agents {
            f.assert_removed("dark-wake", agent);
        }

        f.set_flows(&["dark-wake"]);
        let reply = f.flush();
        for agent in &agents {
            let restored = reply["flows"][agent]
                .as_array()
                .unwrap()
                .iter()
                .find(|flow| flow["package"] == "dark-wake")
                .unwrap();
            assert_eq!(restored["action"], "ensure");
            assert_eq!(restored["state"], "queued");
        }
        f.idle().await;
        assert_eq!(
            f.calls_for_package("flow.instance.ensure", "dark-wake")
                .len(),
            4
        );
        assert_eq!(
            f.store
                .flow_instances(None)
                .unwrap()
                .iter()
                .filter(|row| row.package == "dark-wake")
                .count(),
            2,
            "re-adding the fixture package reuses its rows"
        );
        for (agent, previous) in agents.iter().zip(before) {
            f.assert_active("dark-wake", agent);
            let current = f.row("dark-wake", agent);
            assert_eq!(current.flow_id, previous.flow_id);
            assert_eq!(current.generation, previous.generation + 2);
        }
        assert!(f.calls("package.get").is_empty());
    }

    fn fresh_store_with_path(label: &str) -> (AlfonsoCoreStore, std::path::PathBuf) {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = prefrontal_test_support::scratch_root()
            .join(format!("persona-flush-{label}-{nonce}.db"));
        let store =
            prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
                &format!("persona-flush-{label}-{nonce}"),
                path.to_string_lossy(),
            ))
            .unwrap();
        (store, path)
    }

    fn fresh_store(label: &str) -> AlfonsoCoreStore {
        fresh_store_with_path(label).0
    }

    fn head_with_residence(
        store: &AlfonsoCoreStore,
        session: &str,
        harness: prefrontal_core_store::agent_registry::ResidenceHarness,
        root: &Path,
        stamped_project_id: Option<&str>,
    ) -> prefrontal_core_store::agent_registry::AgentRow {
        head_in_project(
            store,
            session,
            harness,
            root,
            "pj-persona",
            stamped_project_id,
        )
    }

    fn head_in_project(
        store: &AlfonsoCoreStore,
        session: &str,
        harness: prefrontal_core_store::agent_registry::ResidenceHarness,
        root: &Path,
        project_id: &str,
        stamped_project_id: Option<&str>,
    ) -> prefrontal_core_store::agent_registry::AgentRow {
        use prefrontal_core_store::agent_registry::{
            AgentResidence, AgentRole, CreateAgentRow, ResidenceState,
        };
        if !staged_path(root).exists() {
            write_staged_persona(root, "", "Placement fixture prompt");
        }
        let binding = store.ensure_local_machine_binding().unwrap();
        let address = match harness {
            prefrontal_core_store::agent_registry::ResidenceHarness::Pi => json!({
                "v":1,"route":"pi_plugin","session":session,"registration_id":format!("reg-{session}"),
                "project_root":root.to_string_lossy(),"project_id":stamped_project_id,
                "connection_epoch":1,"generation":1
            }),
            prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode => json!({
                "server":"localhost","session":session,"version":1
            }),
            prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode2
            | prefrontal_core_store::agent_registry::ResidenceHarness::ClaudeCode
            | prefrontal_core_store::agent_registry::ResidenceHarness::Antigravity
            | prefrontal_core_store::agent_registry::ResidenceHarness::Broca => json!({
                "session":session,"project_root":root.to_string_lossy()
            }),
        };
        store
            .create_agent_row(&CreateAgentRow {
                name: format!("Alfonso-{session}"),
                tag: "head".into(),
                role: AgentRole::Head,
                project_id: Some(project_id.into()),
                workspace_id: None,
                persona_ref: None,
                residence: AgentResidence {
                    machine_id: binding.machine_id,
                    harness,
                    address_json: address.to_string(),
                    epoch: 1,
                    state: ResidenceState::Live,
                },
                created_at_ms: 1,
            })
            .unwrap()
    }

    #[test]
    fn pi_head_uses_its_stamped_project_root() {
        let (store, path) = fresh_store_with_path("pi-stamped-root");
        let root = path.with_extension("project");
        std::fs::create_dir_all(&root).unwrap();
        let root = std::fs::canonicalize(&root).unwrap();
        let agent = head_with_residence(
            &store,
            "pi-head",
            prefrontal_core_store::agent_registry::ResidenceHarness::Pi,
            &root,
            Some("pj-persona"),
        );
        assert_eq!(
            residence_project_root(&store, &agent.agent_id, "pj-persona")
                .unwrap()
                .as_deref(),
            root.to_str()
        );
    }

    #[test]
    fn pi_residence_project_mismatch_refuses_the_project_root() {
        let (store, path) = fresh_store_with_path("pi-stamped-mismatch");
        let root = path.with_extension("project");
        std::fs::create_dir_all(&root).unwrap();
        let root = std::fs::canonicalize(&root).unwrap();
        let agent = head_with_residence(
            &store,
            "pi-head",
            prefrontal_core_store::agent_registry::ResidenceHarness::Pi,
            &root,
            Some("pj-other"),
        );
        let error = residence_project_root(&store, &agent.agent_id, "pj-persona").unwrap_err();
        assert_eq!(error.code, "persona_residence_project_mismatch");
        assert!(store
            .active_persona_revision(&format!("agent:{}", agent.agent_id))
            .unwrap()
            .is_none());
    }

    /// A runner-head residence names its folder but no project id. The agent
    /// row establishes which project owns that folder.
    #[test]
    fn runner_residence_supplies_root_without_a_stamped_project_id() {
        for (label, harness) in [
            (
                "opencode2",
                prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode2,
            ),
            (
                "claude-code",
                prefrontal_core_store::agent_registry::ResidenceHarness::ClaudeCode,
            ),
            (
                "broca",
                prefrontal_core_store::agent_registry::ResidenceHarness::Broca,
            ),
        ] {
            let (store, path) = fresh_store_with_path(&format!("{label}-root"));
            let root = path.with_extension("project");
            std::fs::create_dir_all(&root).unwrap();
            let root = std::fs::canonicalize(&root).unwrap();
            let agent = head_with_residence(&store, "ses_runner", harness, &root, None);
            assert_eq!(
                residence_project_root(&store, &agent.agent_id, "pj-persona")
                    .unwrap()
                    .as_deref(),
                root.to_str(),
                "{label}"
            );
            assert_eq!(
                residence_project_root(&store, &agent.agent_id, "pj-other")
                    .unwrap_err()
                    .code,
                "persona_residence_project_mismatch"
            );
        }
    }

    #[test]
    fn runner_head_without_working_root_uses_the_replica_root() {
        let (store, path) = fresh_store_with_path("opencode-root-fallback");
        let root = path.with_extension("project");
        std::fs::create_dir_all(&root).unwrap();
        let root = std::fs::canonicalize(&root).unwrap();
        let agent = head_with_residence(
            &store,
            "ses_oc",
            prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode2,
            &root,
            None,
        );
        let connection = rusqlite::Connection::open(path).unwrap();
        connection.execute(
            r#"UPDATE agent SET residence_address_json='{"session":"ses_oc"}' WHERE agent_id=?1"#,
            [&agent.agent_id],
        ).unwrap();
        connection
            .execute(
                "INSERT INTO agent_placement(project_id,roots_json) VALUES ('pj-persona', ?1)",
                [json!([root]).to_string()],
            )
            .unwrap();
        let target = store
            .expand_persona_targets_with_report(&prefrontal_core_store::PersonaLedgerScope::Agent(
                agent.agent_id,
            ))
            .unwrap()
            .targets
            .remove(0);
        assert_eq!(
            roots_for_target(&store, &target)
                .unwrap()
                .unwrap()
                .project_root
                .as_deref(),
            Some(root.as_path())
        );
    }

    #[test]
    fn runner_head_binding_takes_precedence_over_the_replica_root() {
        use prefrontal_core_store::agent_identity_replica::{Placement, PlacementSnapshot};
        use prefrontal_core_store::runner_head::RunnerHeadBinding;
        let (store, path) = fresh_store_with_path("runner-binding-root");
        let root = path.with_extension("project");
        let working = root.join("working");
        let registered = root.join("registered");
        for directory in [&working, &registered] {
            std::fs::create_dir_all(directory).unwrap();
        }
        let working = std::fs::canonicalize(working).unwrap();
        let agent = head_with_residence(
            &store,
            "ses_runner_head",
            prefrontal_core_store::agent_registry::ResidenceHarness::OpenCode2,
            &working,
            None,
        );
        let connection = rusqlite::Connection::open(path).unwrap();
        connection.execute(
            r#"UPDATE agent SET residence_address_json='{"session":"ses_runner_head"}' WHERE agent_id=?1"#,
            [&agent.agent_id],
        ).unwrap();
        store
            .record_runner_head_plan(
                &RunnerHeadBinding {
                    agent_id: agent.agent_id.clone(),
                    runner_module: "thalamus-harness".into(),
                    harness: "opencode2".into(),
                    native_session: "ses_runner_head".into(),
                    project_root: working.to_string_lossy().into_owned(),
                    model: json!({"provider":"anthropic","model":"claude"}),
                    plan: json!({"identity":"plan-a"}),
                    plan_identity: "plan-a".into(),
                    host_started_at_ms: None,
                    adopted_at_ms: None,
                },
                2,
            )
            .unwrap();
        store
            .replace_agent_placement(&PlacementSnapshot {
                watermark: "1".into(),
                last_success_ms: 1,
                lag_ms: 0,
                projects: vec![Placement {
                    rootless: false,
                    project_id: "pj-persona".into(),
                    workspace_id: None,
                    roots: vec![registered.to_string_lossy().into_owned()],
                }],
            })
            .unwrap();
        let target = store
            .expand_persona_targets(&PersonaLedgerScope::Agent(agent.agent_id))
            .unwrap()
            .remove(0);
        assert_eq!(
            roots_for_target(&store, &target)
                .unwrap()
                .unwrap()
                .project_root
                .as_deref(),
            Some(working.as_path())
        );
    }

    #[test]
    fn global_flush_with_no_registered_head_activates_nothing() {
        let store = fresh_store("empty-global");
        let result = flush(
            &AuthenticatedActor {
                session_id: "operator".into(),
                person: true,
            },
            FlushRequest::parse(&json!({
                "selector": "global",
                "reason": "fresh install"
            }))
            .unwrap(),
            &store,
            None,
        )
        .unwrap();

        assert_eq!(result["activated"], 0);
        assert_eq!(
            store.persona_ledger_counts().unwrap()["persona_activation_event"],
            0
        );
    }

    #[test]
    fn global_flush_activates_a_hiree_with_a_known_project_folder() {
        let (store, path) = fresh_store_with_path("hiree-expansion");
        let root = path.with_extension("project");
        write_staged_persona(&root, "", "Project fixture prompt");
        let root = root.to_str().unwrap();
        store
            .seed_board_boot_agent_for_tests("agent_operator", "operator", AgentRole::Head)
            .unwrap();
        let connection = rusqlite::Connection::open(path).unwrap();
        connection
            .execute(
                "INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms) VALUES ('agent-head','Head','head','head','project-one',1,1)",
                [],
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms) VALUES ('agent-hiree','Hiree','hire','hiree','project-one',1,1)",
                [],
            )
            .unwrap();

        connection.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES ('flush-machine','remote','never_paired')", []).unwrap();
        connection.execute("UPDATE agent SET residence_address_json = '{\"server\":\"localhost\",\"session\":\"head-session\",\"version\":1}', residence_machine_id = 'flush-machine', residence_harness = 'opencode', residence_epoch = 1, residence_state = 'live' WHERE agent_id = 'agent-head'", []).unwrap();
        connection.execute("INSERT INTO primary_session_evidence(session_id, directory, last_activity_ms, origin_dir, project_id, project_id_provisional, project_id_provisional_since) VALUES ('head-session', ?1, 1, ?1, 'fixture-project', 0, NULL)", [root]).unwrap();
        connection
            .execute(
                "INSERT INTO agent_placement(project_id,roots_json) VALUES ('project-one',?1)",
                [serde_json::json!([root]).to_string()],
            )
            .unwrap();
        connection.execute("INSERT INTO agent_placement_state(singleton,watermark,last_success_ms,lag_ms) VALUES (1,'test',1,0)", []).unwrap();
        let result = flush(
            &AuthenticatedActor {
                session_id: "operator".into(),
                person: true,
            },
            FlushRequest::parse(&json!({
                "selector": "global",
                "reason": "activate catalog-backed fleet"
            }))
            .unwrap(),
            &store,
            None,
        )
        .unwrap();

        assert_eq!(result["changes"].as_array().unwrap().len(), 2);
        assert_eq!(result["changes"][0]["target"], "agent:agent-head");
        assert_eq!(result["changes"][1]["target"], "agent:agent-hiree");
        assert_eq!(result["excluded"]["count"], 0);
        assert!(store
            .active_persona_revision("agent:agent-hiree")
            .unwrap()
            .is_some());
    }

    #[test]
    fn persona_flush_refreshes_project_user_context_and_hash() {
        let (store, path) = fresh_store_with_path("user-profile-flush");
        let root = path.with_extension("project");
        std::fs::create_dir_all(&root).unwrap();
        let root = root.canonicalize().unwrap();
        let agent = head_in_project(
            &store,
            "profile-head",
            prefrontal_core_store::agent_registry::ResidenceHarness::Pi,
            &root,
            "pj-profile",
            Some("pj-profile"),
        );
        store
            .seed_board_boot_agent_for_tests("agent_operator", "operator", AgentRole::Head)
            .unwrap();
        write_staged_persona(&root, "", "Address the user as {{ user.address_as }}.\nIn this project, they describe their expertise in their own words as: \"{{ user.effective_expertise.text }}\"");
        let target = expand_selected_targets(&store, &PersonaLedgerScope::Agent(agent.agent_id))
            .unwrap()
            .targets
            .remove(0);
        let inputs = roots_for_target(&store, &target).unwrap().unwrap();
        let loaded = load_catalog_role(&inputs, STAGED_TEST_ROLE, None)
            .unwrap()
            .unwrap();
        let mut hashes = Vec::new();
        for name in ["Mira", "Updated Mira"] {
            let user = json!({"address_as":name, "effective_expertise":{"text":"Learning Rust", "from":{"kind":"project", "id":"pj-profile"}}});
            store.cache_user_profile("pj-profile", &json!({"token":name, "user":{"address_as":name}, "effective_expertise":user["effective_expertise"]})).unwrap();
            store
                .cache_user_profile(
                    "",
                    &json!({"token":"global", "user":{"name":"Wrong context"}}),
                )
                .unwrap();
            let result = flush(
                &AuthenticatedActor {
                    session_id: "operator".into(),
                    person: true,
                },
                FlushRequest::parse(&json!({"selector":"global", "reason":"refresh profile"}))
                    .unwrap(),
                &store,
                None,
            )
            .unwrap();
            assert_eq!(result["failed"], json!([]), "{result}");
            assert_eq!(result["changes"].as_array().unwrap().len(), 1);
            let revision = store
                .active_persona_revision(&target.target)
                .unwrap()
                .unwrap();
            let mut context =
                declared_context(&loaded, &target, &loaded.manifest.activation.contexts[0]);
            context.user = Some(user);
            let hash = context.context_hash();
            let rendered = store
                .persona_render(&revision, &hash)
                .unwrap()
                .expect("flush must cache the current profile context");
            assert!(rendered
                .bytes_utf8
                .contains(&format!("Address the user as {name}.")));
            assert!(rendered.bytes_utf8.contains("In this project, they describe their expertise in their own words as: \"Learning Rust\""));
            assert!(!rendered.bytes_utf8.contains("Wrong context"));
            hashes.push(hash);
        }
        assert_ne!(
            hashes[0], hashes[1],
            "user participates in the persona context hash"
        );
    }

    #[test]
    fn empty_expansion_refuses_flush() {
        let error = require_nonempty_targets(&[]).unwrap_err();
        assert_eq!(error.code, codes::PERSONA_FLUSH_EMPTY_SCOPE);
    }

    #[test]
    fn agent_self_authorization_is_exactly_its_own_agent_scope() {
        let actor = PersonaActor {
            subject: "agent_self",
            id: "agent-own".into(),
        };
        assert!(authorize_selector(
            &actor,
            Some(&CatalogSelector::Agent("agent-own".into())),
            "persona.flush"
        )
        .is_ok());
        let denied = authorize_selector(
            &actor,
            Some(&CatalogSelector::Agent("agent-other".into())),
            "persona.flush",
        )
        .unwrap_err();
        let absent = authorize_selector(
            &actor,
            Some(&CatalogSelector::Agent("agent-absent".into())),
            "persona.flush",
        )
        .unwrap_err();
        assert_eq!(denied.code, codes::PERSONA_UNAUTHORIZED);
        assert_eq!(denied.details["subject_class"], "agent_self");
        assert_eq!(denied.envelope(), absent.envelope());
    }
}
