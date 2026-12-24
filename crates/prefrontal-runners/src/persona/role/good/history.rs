//! History walk across good revisions with re-render verification.
//!
//! Stored good revisions are walked newest-to-oldest:
//! last good -> next older good -> embedded base.
//!
//! A stored good revision is re-rendered against the current context and current
//! contract before serving a new dispatch unit and is discarded in favour of the
//! next older row when it fails.
//! When all good revisions fail or none exist, resolution falls through to the
//! embedded base.
//! If the embedded base itself cannot render, dispatch fails closed with typed
//! `persona_role_unresolved` carrying `FailureStage::BaseRender`.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::{Mutex, OnceLock};

use prefrontal_core::store::role_good_revision::{RoleGoodRevisionRecord, RoleGoodRevisionStore};
use prefrontal_core_store::AlfonsoCoreStore;

use super::super::attempted_resolution::{record_base_render, AttemptedResolution};
use super::super::capture::{CapturedLayer, CapturedSourceSet};
use super::super::check::validate_captured_role;
use super::super::contract::sections::ContractSection;
use super::super::contract::verifier::verify_verbatim_contiguous_delivery;
use super::super::contract::{derive_contract, is_frozen_prose_role};
use super::super::embedded_base;
use super::super::resolve::{compose_role, prepare_role_revision};
use super::super::roots::{RoleLayerRoot, RoleRootInputs, RoleTier};
use super::super::waiver::find_contract_frozen_waiver;
use super::snapshot::ComposedSourceSnapshot;
use crate::persona::context::v2::inject_contract;
use crate::persona::context::PersonaContext;
use crate::persona::manifest::ToolCatalog;

static IN_MEMORY_GOOD_HISTORY: OnceLock<
    Mutex<HashMap<(String, String), VecDeque<RoleGoodRevisionRecord>>>,
> = OnceLock::new();

/// Clear in-memory good history (for test isolation).
pub fn clear_good_history_memory() {
    super::super::retention::clear_published_memory();
    if let Ok(mut hist) =
        prefrontal_core::held_memory::once("persona.good_history", &IN_MEMORY_GOOD_HISTORY).lock()
    {
        hist.clear();
    }
}

/// Record a good revision in memory.
pub fn record_good_revision_in_memory(record: RoleGoodRevisionRecord) {
    if let Ok(mut hist) =
        prefrontal_core::held_memory::once("persona.good_history", &IN_MEMORY_GOOD_HISTORY).lock()
    {
        let queue = hist
            .entry((record.role_id.clone(), record.resolution_scope.clone()))
            .or_default();
        if let Some(pos) = queue
            .iter()
            .position(|r| r.source_revision_hash == record.source_revision_hash)
        {
            queue.remove(pos);
        }
        queue.push_back(record);
    }
}

/// Apply the store's eviction policy while excluding concurrent memory publication.
/// Reconcile against retained rows too: a delayed publisher may arrive after its
/// row was evicted by an earlier call. Pins own their snapshots independently.
pub fn retain_good_revision_memory(
    store: &AlfonsoCoreStore,
    role_id: &str,
    resolution_scope: &str,
    cap: usize,
) -> Result<Vec<String>, String> {
    let mut history =
        prefrontal_core::held_memory::once("persona.good_history", &IN_MEMORY_GOOD_HISTORY)
            .lock()
            .map_err(|_| "good history memory lock poisoned".to_string())?;
    let evicted = store.evict_oldest_good_revisions(role_id, resolution_scope, cap)?;
    let retained = store.list_role_good_revisions(role_id, resolution_scope)?;
    if let Some(queue) = history.get_mut(&(role_id.to_string(), resolution_scope.to_string())) {
        queue.retain(|record| {
            retained
                .iter()
                .any(|row| row.source_revision_hash == record.source_revision_hash)
        });
        queue.make_contiguous().sort_by_key(|record| {
            std::cmp::Reverse(
                retained
                    .iter()
                    .position(|row| row.source_revision_hash == record.source_revision_hash)
                    .unwrap(),
            )
        });
    }
    Ok(evicted)
}

/// Fetch good revisions for (role_id, resolution_scope) ordered newest first.
pub fn fetch_good_revisions(
    store: Option<&AlfonsoCoreStore>,
    role_id: &str,
    resolution_scope: &str,
) -> Result<Vec<RoleGoodRevisionRecord>, String> {
    if let Some(store) = store {
        match store.list_role_good_revisions(role_id, resolution_scope) {
            Ok(rows) if !rows.is_empty() => return Ok(rows),
            Err(error) if error.contains("missing persona source digest") => return Err(error),
            _ => {}
        }
    }

    // Fall back to in-memory history if store has no rows:
    Ok(
        prefrontal_core::held_memory::once("persona.good_history", &IN_MEMORY_GOOD_HISTORY)
            .lock()
            .ok()
            .and_then(|h| {
                h.get(&(role_id.to_string(), resolution_scope.to_string()))
                    .map(|q| q.iter().rev().cloned().collect())
            })
            .unwrap_or_default(),
    )
}

/// The hop in the history walk that successfully rendered and served.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalkHop {
    LastGood,
    OlderGood(usize),
    EmbeddedBase,
}

/// Result of a successful history walk and re-render.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalkResult {
    pub source_revision_hash: String,
    pub top_tier: String,
    pub context_hash: String,
    pub contract_hash: String,
    pub rendered_digest: String,
    pub bytes_utf8: String,
    pub served_hop: WalkHop,
    pub source_capture_json: String,
}

#[derive(Debug)]
pub enum HistoryWalkError {
    Resolution(Option<AttemptedResolution>),
    Store(String),
}

/// Re-render a captured source set against the given context and contract,
/// verifying verbatim-contiguous delivery for non-waived derived roles.
fn try_render_capture(
    inputs: &RoleRootInputs,
    role_id: &str,
    capture: CapturedSourceSet,
    context: &PersonaContext,
    context_version: &str,
    tool_catalog: Option<&ToolCatalog>,
    contract_text: Option<&str>,
) -> Result<(String, String, String), String> {
    let mut loaded = compose_role(capture, tool_catalog)
        .map_err(|e| format!("compose failed: {}", e.message))?;

    crate::persona::ops::require_role_admissible(&loaded, context)
        .map_err(|error| error.code.to_string())?;
    validate_captured_role(&mut loaded, context_version, tool_catalog)
        .map_err(|error| format!("role validation failed: {}", error.message))?;

    let prepared =
        prepare_role_revision(inputs, &loaded).map_err(|e| format!("revision prep failed: {e}"))?;

    let context_val = inject_contract(context, contract_text);
    let rendered_bytes = loaded
        .render_material(&context_val)
        .map_err(|e| format!("render failed: {}", e.message))?;

    // Contract delivery verifier check (Acceptance Criterion 7)
    if context_version == crate::persona::context::v2::PERSONA_CONTEXT_V2
        && !is_frozen_prose_role(role_id)
        && find_contract_frozen_waiver(role_id).is_none()
    {
        if let Some(ct) = contract_text {
            verify_verbatim_contiguous_delivery(&rendered_bytes, ct)
                .map_err(|e| format!("contract delivery verification failed: {e}"))?;
        }
    }

    let rendered_digest = crate::persona::revision::sha256_hex_bytes(rendered_bytes.as_bytes());

    Ok((
        prepared.source_revision_hash,
        rendered_digest,
        rendered_bytes,
    ))
}

/// Walk good history and re-render:
/// last good -> next older good -> embedded base.
///
/// If embedded base also fails to render, returns typed `AttemptedResolution`
/// with `failure_stage = BaseRender`.
pub fn walk_good_history_and_render(
    store: Option<&AlfonsoCoreStore>,
    inputs: &RoleRootInputs,
    role_id: &str,
    resolution_scope: &str,
    context: &PersonaContext,
    context_version: &str,
    tool_catalog: Option<&ToolCatalog>,
) -> Result<WalkResult, AttemptedResolution> {
    walk_good_history_and_render_admitted(
        store,
        inputs,
        role_id,
        resolution_scope,
        context,
        context_version,
        tool_catalog,
    )
    .map_err(|error| {
        let attempted = match error {
            HistoryWalkError::Resolution(attempted) => attempted,
            HistoryWalkError::Store(error) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] ERROR: role history source unavailable: {error}"
                );
                None
            }
        };
        attempted.unwrap_or_else(|| {
            record_base_render(
                role_id,
                resolution_scope,
                None,
                Some(context.context_hash()),
                None,
            )
        })
    })
}

/// Try retained built-in sources in order, then the current embedded base.
pub fn walk_good_history_and_render_admitted(
    store: Option<&AlfonsoCoreStore>,
    inputs: &RoleRootInputs,
    role_id: &str,
    resolution_scope: &str,
    context: &PersonaContext,
    context_version: &str,
    tool_catalog: Option<&ToolCatalog>,
) -> Result<WalkResult, HistoryWalkError> {
    let derived_contract = derive_contract(role_id);
    let contract_hash = derived_contract
        .as_ref()
        .map(|c| c.contract_hash.clone())
        .unwrap_or_default();
    let contract_text = derived_contract.as_ref().map(|c| c.rendered.as_str());
    let context_hash = context.context_hash();

    let good_revisions =
        fetch_good_revisions(store, role_id, resolution_scope).map_err(HistoryWalkError::Store)?;

    // 1. Walk stored good revisions from newest to oldest
    for (index, record) in good_revisions.into_iter().enumerate() {
        let mut snapshot = match ComposedSourceSnapshot::from_json(&record.composed_source_snapshot)
        {
            Ok(s) if s.role == role_id && s.is_embedded_only() => s,
            _ => continue,
        };
        let capture = snapshot.to_captured_source_set();

        match try_render_capture(
            inputs,
            role_id,
            capture,
            context,
            context_version,
            tool_catalog,
            contract_text,
        ) {
            Ok((source_rev_hash, rendered_digest, bytes_utf8)) => {
                // A pin minted from the history walk must name the section just
                // rendered, not the one recorded with the historical bytes.
                if let (Some(hash), Some(section)) = (
                    snapshot.section_source_hash.as_mut(),
                    ContractSection::for_role(&snapshot.role),
                ) {
                    *hash = section.source_hash();
                }
                let served_hop = if index == 0 {
                    WalkHop::LastGood
                } else {
                    WalkHop::OlderGood(index)
                };
                let top_tier = record
                    .tier_hashes
                    .last()
                    .map(|t| t.0.clone())
                    .unwrap_or_else(|| "base".to_string());
                return Ok(WalkResult {
                    source_revision_hash: source_rev_hash,
                    top_tier,
                    context_hash,
                    contract_hash,
                    rendered_digest,
                    bytes_utf8,
                    served_hop,
                    source_capture_json: snapshot.to_json(),
                });
            }
            Err(_) => continue,
        }
    }

    // 2. Fall through to embedded base layer
    let base_persona_md = match embedded_base::find(role_id) {
        Some(bytes) => bytes,
        None => {
            // The catalog retired this role. A caller still asking for it is an
            // older host bundle that has not restarted; it must keep getting the
            // bytes it last got, from whichever scope captured them, or every
            // fresh worktree fails closed until the restart.
            let retained = match store.map(|s| s.newest_role_good_any_scope(role_id)) {
                Some(Err(error)) if error.contains("missing persona source digest") => {
                    return Err(HistoryWalkError::Store(error));
                }
                Some(Ok(record)) => record,
                _ => None,
            };
            if let Some(record) = retained {
                if let Some(snapshot) =
                    ComposedSourceSnapshot::from_json(&record.composed_source_snapshot)
                        .ok()
                        .filter(|capture| capture.role == role_id && capture.is_embedded_only())
                {
                    if let Ok((source_rev_hash, rendered_digest, bytes_utf8)) = try_render_capture(
                        inputs,
                        role_id,
                        snapshot.to_captured_source_set(),
                        context,
                        context_version,
                        tool_catalog,
                        contract_text,
                    ) {
                        let top_tier = record
                            .tier_hashes
                            .last()
                            .map(|t| t.0.clone())
                            .unwrap_or_else(|| "project".to_string());
                        return Ok(WalkResult {
                            source_revision_hash: source_rev_hash,
                            top_tier,
                            context_hash,
                            contract_hash,
                            rendered_digest,
                            bytes_utf8,
                            served_hop: WalkHop::LastGood,
                            source_capture_json: snapshot.to_json(),
                        });
                    }
                }
            }
            return Err(HistoryWalkError::Resolution(Some(record_base_render(
                role_id,
                resolution_scope,
                None,
                Some(context_hash),
                Some(contract_hash),
            ))));
        }
    };

    let base_layer = CapturedLayer {
        tier: RoleTier::Base,
        origin: "base".to_string(),
        root: RoleLayerRoot::Embedded {
            role: role_id.to_string(),
            persona_md: base_persona_md,
        },
        persona_md_bytes: base_persona_md.as_bytes().to_vec(),
        fragments: BTreeMap::new(),
    };
    let base_capture = CapturedSourceSet {
        role: role_id.to_string(),
        layers: vec![base_layer],
        section_source_hash: crate::persona::role::contract::sections::ContractSection::for_role(
            role_id,
        )
        .map(|section| section.source_hash()),
    };

    let source_capture_json = ComposedSourceSnapshot::from_capture(&base_capture).to_json();
    match try_render_capture(
        inputs,
        role_id,
        base_capture,
        context,
        context_version,
        tool_catalog,
        contract_text,
    ) {
        Ok((source_rev_hash, rendered_digest, bytes_utf8)) => Ok(WalkResult {
            source_revision_hash: source_rev_hash,
            top_tier: "base".to_string(),
            context_hash,
            contract_hash,
            rendered_digest,
            bytes_utf8,
            served_hop: WalkHop::EmbeddedBase,
            source_capture_json,
        }),
        Err(error) => {
            if error == crate::persona::wire::codes::PERSONA_CONTEXT_NOT_ADMISSIBLE {
                return Err(HistoryWalkError::Resolution(None));
            }
            // Embedded base itself failed to render: fail closed!
            Err(HistoryWalkError::Resolution(Some(record_base_render(
                role_id,
                resolution_scope,
                None,
                Some(context_hash),
                Some(contract_hash),
            ))))
        }
    }
}
