//! The records core publishes for its session scopes, and the modules each scope may reach.

use prefrontal_core_store::session_scope::{ScopeHarness, SessionScopeKind, SessionScopeRow};
use subc_protocol::scope::{ScopeAttributes, ScopeCarrier, ScopeKind, ScopeParent, ScopeRecord};
use subc_protocol::Principal;

pub const BROCA: &str = "broca";
pub const AFT: &str = "aft";
pub const PLEXUS: &str = "plexus";
pub const CEREBELLUM: &str = "cerebellum";
pub const CINGULATE: &str = "cingulate";
pub const CLAUSTRUM: &str = "claustrum";
pub const STRIATUM: &str = "striatum";
pub const MAGIC_CONTEXT: &str = "magic-context";
pub const BASAL: &str = "basal";

pub fn reserved(module_id: &str) -> Principal {
    Principal::Reserved {
        module_id: module_id.to_owned(),
    }
}

/// The reserved prefrontal-core and prefrontal principals identify the same owner.
pub fn same_principal(left: &Principal, right: &Principal) -> bool {
    match (left, right) {
        (Principal::Reserved { module_id: left }, Principal::Reserved { module_id: right }) => {
            prefrontal_core::identity::same_module(left, right)
        }
        _ => left == right,
    }
}

/// The module id core runs as when the daemon names none.
pub const DEFAULT_CORE_MODULE_ID: &str = prefrontal_core::MODULE_ID;

/// The module id this process serves as: the daemon's `SUBC_MODULE_ID` when
/// it set one, otherwise [`DEFAULT_CORE_MODULE_ID`]. The daemon records the
/// publishing module as the owner of every scope core syncs, so code that
/// names one of core's scopes outside the [`ScopeOwner`] takes the owner
/// from here.
pub fn own_module_id() -> String {
    std::env::var(subc_protocol::SUBC_MODULE_ID_ENV)
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_CORE_MODULE_ID.to_owned())
}

pub fn bare(principal: Principal) -> ScopeCarrier {
    ScopeCarrier::new(principal)
}

pub fn targeted(module_id: &str, targets: &[&str]) -> ScopeCarrier {
    ScopeCarrier::new(reserved(module_id)).with_targets(Some(
        targets.iter().map(|target| (*target).to_owned()).collect(),
    ))
}

/// Modules allowed to open routes under a session's scope. Broca can target
/// any module by default. Other runners gain the same access only when sync
/// reads a binding for the session.
/// Targeted carriers can reach only their listed modules:
/// - AFT forwards GitHub calls to Plexus, background work and verification to
///   core, and tool-permission asks to Cingulate with the asking session's scope,
///   and sends background command completions into a runner-hosted session
///   through that session's runner (Broca or the Thalamus harness). It also
///   opens Claustrum, the credential vault, when a command names a stored
///   secret, so the vault can judge the asking session itself: a head by its
///   agent's grants, a worker by its own card or by a head grant the person
///   extended to that head's workers (the vault reads the worker's `parent`);
/// - Plexus can ask core for consent on behalf of the session, and files its
///   approval cards with Cingulate under the scope of the call it holds;
/// - Cerebellum sends browser and computer consent cards straight to Cingulate
///   on both scopes, without waiting for provider selection. A worker's card
///   is answered at its parent head;
/// - Colliculus routes image requests through Striatum on both scopes and
///   publishes the result to core for a head only;
/// - Entorhinal opens Cingulate routes while handling an agent-initiated hire
///   under that agent's head scope. It is not a worker carrier because workers
///   have no agent identity to name on the consent card;
/// - the external harness module relays Magic Context steps for an OpenCode
///   session that the operator enrolled with it, opening routes to Magic
///   Context under that head's own scope. It is on every head because the
///   module, not core, decides which sessions are enrolled, and it reaches
///   Magic Context only;
/// - Basal serves the `flow` tool to heads directly. When a head installs or
///   updates a flow, Basal reads the script and manifest files the head named
///   through AFT under that head's own scope, so AFT applies the head's own
///   file permissions. It is on heads only, because workers have no `flow`
///   tool, and it reaches AFT only.
///
/// Other provider-owned consent routes are added separately, on heads only and
/// only after a provider is selected ([`consent_scope_carriers`]). Rendering
/// rights are a separate list.
///
/// The list is derived on every sync, never stored, so a change here reaches
/// live sessions under their persisted epochs. When a record at the same
/// epoch only adds a carrier or a target, the daemon changes the live scope
/// in place (its sync reply says `updated`) and closes no open route;
/// removing a carrier or target closes that carrier's affected routes.
pub fn scope_carriers(
    kind: SessionScopeKind,
    harness: ScopeHarness,
    core_module_id: &str,
) -> Vec<ScopeCarrier> {
    scope_carriers_with_runner(kind, harness, core_module_id, None)
}

pub fn scope_carriers_with_runner(
    kind: SessionScopeKind,
    harness: ScopeHarness,
    core_module_id: &str,
    worker_runner: Option<&str>,
) -> Vec<ScopeCarrier> {
    let mut carriers = vec![
        targeted(AFT, &[PLEXUS, core_module_id, CINGULATE, CLAUSTRUM]),
        // Plexus asks routing to choose a search provider under the searching
        // session's scope, so the search's cost lands on that session.
        targeted(PLEXUS, &[core_module_id, CINGULATE, STRIATUM]),
        targeted(CEREBELLUM, &[CINGULATE]),
        // Voice and Media generates images for the session's Alfonso: it asks
        // routing for the image model's account, stores each image as the
        // Alfonso's artifact here, and files the Locked-level spend card with
        // Cingulate, all under this scope so each names the Alfonso.
        targeted("colliculus", &[STRIATUM, core_module_id, CINGULATE]),
    ];
    // AFT's background command completion goes to the bound runner. Only
    // heads and older worker rows without a runner need a harness-based default.
    if let Some(runner) = worker_runner.or_else(|| default_session_runner(harness)) {
        add_carrier_target(&mut carriers, AFT, runner);
    }
    if worker_runner == Some(BROCA) || (worker_runner.is_none() && harness == ScopeHarness::Broca) {
        carriers.insert(0, bare(reserved(BROCA)));
    }
    if kind == SessionScopeKind::Head {
        carriers.push(targeted("entorhinal", &[CINGULATE]));
        carriers.push(targeted(
            crate::flow_relay::HARNESS_MODULE_ID,
            &[MAGIC_CONTEXT],
        ));
        carriers.push(targeted(BASAL, &[AFT]));
    }
    if let Some(runner) = worker_runner.filter(|runner| *runner != BROCA) {
        carriers.push(bare(reserved(runner)));
    }
    carriers
}

/// AFT's runner target when no explicit worker runner is recorded.
pub fn default_session_runner(harness: ScopeHarness) -> Option<&'static str> {
    match harness {
        ScopeHarness::Broca => Some(BROCA),
        ScopeHarness::OpenCode2
        | ScopeHarness::ClaudeCode
        | ScopeHarness::Antigravity
        | ScopeHarness::Pi => Some(crate::runner_bind_identity::THALAMUS_MODULE_ID),
        _ => None,
    }
}

/// Add `target` to the targets of the carrier whose principal is
/// `reserved:<module_id>`, found by principal rather than by its place in the
/// list. A target already listed is not repeated, and a carrier without a
/// target list already reaches every module, so it is left unchanged. Answers
/// whether the list has such a carrier.
pub fn add_carrier_target(carriers: &mut [ScopeCarrier], module_id: &str, target: &str) -> bool {
    let principal = reserved(module_id);
    let Some(carrier) = carriers
        .iter_mut()
        .find(|carrier| carrier.principal == principal)
    else {
        return false;
    };
    if let Some(targets) = carrier.targets.as_mut() {
        if !targets.iter().any(|listed| listed == target) {
            targets.push(target.to_owned());
        }
    }
    true
}

/// One stored scope as the record `scope.sync` sends. The epoch is the
/// persisted one, unchanged.
pub fn scope_record(row: &SessionScopeRow, core_module_id: &str) -> ScopeRecord {
    scope_record_with_parent_agent(row, core_module_id, None)
}

pub fn scope_record_with_parent_agent(
    row: &SessionScopeRow,
    core_module_id: &str,
    parent_head_agent_id: Option<&str>,
) -> ScopeRecord {
    let (kind, parent, child_owners, attributes) = match row.kind {
        // A head lists Magic Context as a child owner for its historian,
        // dreamer and `verify` children, and carries its agent. Every head core
        // manages acts as its agent (bot speech needs `delegates`).
        SessionScopeKind::Head => (
            ScopeKind::Head,
            None,
            vec![reserved(MAGIC_CONTEXT)],
            ScopeAttributes::new()
                .with_agent_id(row.agent_id.clone())
                .with_delegates(row.agent_id.is_some()),
        ),
        // A worker names its head at the head's current epoch (no parent while
        // the head's scope is removed). Its attribution is descriptive only;
        // it never gives the worker the head's live agent authority.
        SessionScopeKind::Worker => (
            ScopeKind::Worker,
            row.parent.as_ref().map(|parent| {
                ScopeParent::new(
                    reserved(core_module_id),
                    parent.scope_ref.clone(),
                    parent.scope_epoch,
                )
            }),
            Vec::new(),
            ScopeAttributes::new().with_on_behalf_of_agent(parent_head_agent_id.map(str::to_owned)),
        ),
    };
    ScopeRecord::new(row.scope_ref.clone(), row.scope_epoch, kind)
        .with_parent(parent)
        .with_child_owners(child_owners)
        .with_carriers(scope_carriers(row.kind, row.harness, core_module_id))
        .with_attributes(attributes)
}
