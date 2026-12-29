//! Idempotent identity creation and persona setup for agent.hire.

use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;

use prefrontal_core_store::agent_configuration::{ConfigurationChange, InitialAgentConfiguration};
use prefrontal_core_store::agent_purpose::normalize_purpose;
use prefrontal_core_store::hire_request::{
    hire_create_relay_key, CatalogHireMarker, HireFailure, HireLaunch, HirePlacement, HireReply,
    HireRequest, HireStep, RegisterHireRequest, FOLDER_NOT_ON_THIS_COMPUTER, INVALID_START_FOLDER,
};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::agent_identity_relay::{
    dispatch_hire_avatar, dispatch_hire_create, resume_hire_create, IdentityRelay, RelayFailure,
};
use crate::agent_registry_ops::{RegistryCaller, RegistryOpError};
use crate::agent_supervisor::SupervisorChange;
use crate::clock::now_ms;
use crate::heap_future::heap_future;
use crate::import_run::{AvatarInput, SystemSources};
use crate::runner_head::ModelRef;

pub const OP: &str = "agent.hire";

pub mod catalog;
pub mod folder;
pub mod head_choices;
pub mod persona;
pub mod start_status;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HireHarness {
    OpenCode2,
    ClaudeCode,
    Broca,
}

impl HireHarness {
    pub fn parse(harness: &str) -> Option<Self> {
        match harness {
            "opencode2" => Some(Self::OpenCode2),
            "claude-code" => Some(Self::ClaudeCode),
            "broca" => Some(Self::Broca),
            _ => None,
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::OpenCode2 => "opencode2",
            Self::ClaudeCode => "claude-code",
            Self::Broca => "broca",
        }
    }

    pub fn runner_module(self) -> &'static str {
        match self {
            Self::OpenCode2 | Self::ClaudeCode => "thalamus-harness",
            Self::Broca => "broca",
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Params {
    #[serde(rename = "request_key")]
    _request_key: String,
    name: String,
    tag: String,
    placement: Value,
    #[serde(default, deserialize_with = "persona::selection_or_default")]
    persona: persona::Selection,
    persona_digest: Option<String>,
    installed_persona_version: Option<String>,
    catalog_review: Option<catalog::ApprovedReview>,
    catalog_already: Option<catalog::Already>,
    purpose: Option<String>,
    harness: String,
    model: ModelRef,
    proposal: Option<String>,
    configuration: Option<Vec<ConfigurationChange>>,
    avatar: Option<AvatarInput>,
    start_folder: Option<String>,
}

pub fn parse_placement(value: &Value) -> Option<(HirePlacement, Option<&str>)> {
    let fields = value.as_object()?;
    let id = |key| {
        fields
            .get(key)?
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
    };
    match fields.len() {
        1 => Some((HirePlacement::Head(id("project_id")?), None)),
        2 if value["hire"] == true => Some((HirePlacement::Hiree(id("project_id")?), None)),
        len if value["role"] == "workspace_head"
            && len == 2 + usize::from(fields.contains_key("reports_to")) =>
        {
            let reports_to = match fields.get("reports_to") {
                None | Some(Value::Null) => None,
                Some(id) => Some(id.as_str()?).filter(|id| !id.is_empty()),
            };
            Some((
                HirePlacement::WorkspaceHead(id("workspace_id")?),
                reports_to,
            ))
        }
        _ => None,
    }
}

pub const HIERARCHY_UNAVAILABLE: &str = "workspace_head_hierarchy_unavailable";

#[derive(Debug, Clone, Copy)]
pub enum HireCheckFailure {
    Refused(&'static str),
    Unavailable,
}

#[async_trait::async_trait]
pub trait HireChecks: Sync {
    async fn model_offered(&self, harness: HireHarness, model: &ModelRef) -> Result<bool, String>;
    async fn require_project_folder_approval(
        &self,
        project: &str,
        root: &str,
    ) -> Result<(), HireCheckFailure>;
    async fn approved_workspace_root(&self, workspace: &str) -> Result<String, HireCheckFailure>;

    /// Bring the stored copy of the projects up to date.
    async fn read_projects(&self) -> Result<(), HireCheckFailure> {
        Ok(())
    }

    fn activate_persona(
        &self,
        agent_id: &str,
        operator: Option<&str>,
    ) -> Result<(), subc_protocol::ErrorBody>;

    async fn fresh_hire_install_read(
        &self,
        _wait: std::time::Duration,
    ) -> Result<Arc<crate::catalog_install::InstallTarget>, subc_protocol::ErrorBody> {
        Err(subc_protocol::ErrorBody::new(
            "catalog_read_pending",
            "The catalog install list is still loading. Try the hire again in a few seconds.",
        ))
    }

    fn request_hire_install_read(&self) {}

    fn installed_packages(&self) -> Arc<crate::catalog_install::InstalledPackages> {
        Arc::default()
    }

    async fn initial_catalog_configuration(
        &self,
        _package: &str,
        _version: &str,
        _launch: &HireLaunch,
        _changes: &[ConfigurationChange],
    ) -> Result<InitialAgentConfiguration, &'static str> {
        Err("persona_not_ready")
    }

    async fn initial_catalog_review_configuration(
        &self,
        _review: &catalog::Review,
        _launch: &HireLaunch,
        _changes: &[ConfigurationChange],
    ) -> Result<Option<InitialAgentConfiguration>, &'static str> {
        Ok(None)
    }

    async fn initial_local_configuration(
        &self,
        _id: &str,
        _version: &str,
        _source: &crate::persona::revision::SourceRevisionPayload,
        _launch: &HireLaunch,
        _changes: &[ConfigurationChange],
    ) -> Result<InitialAgentConfiguration, &'static str> {
        Err("store_error")
    }
}

type KeyLockTable = Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>;
static KEY_LOCKS: LazyLock<KeyLockTable> = LazyLock::new(Default::default);

fn request_mutex(key: &str) -> Arc<tokio::sync::Mutex<()>> {
    let mut table = KEY_LOCKS.lock().expect("hire key locks poisoned");
    table.retain(|_, lock| Arc::strong_count(lock) > 1);
    Arc::clone(table.entry(key.to_owned()).or_default())
}

/// Holds the app's per-request lock while the approval runner checks and resumes a hire.
pub struct HireRequestLock<'a> {
    key: &'a str,
    _guard: tokio::sync::OwnedMutexGuard<()>,
}

/// Skip work still owned by an app request without making other approvals wait for it.
pub fn try_lock_hire_request(key: &str) -> Option<HireRequestLock<'_>> {
    let guard = request_mutex(key).try_lock_owned().ok()?;
    Some(HireRequestLock { key, _guard: guard })
}

impl HireRequestLock<'_> {
    /// Take up a person's hire again after its own call ended. The approval
    /// runner does one hire after the other, so it waits only briefly for the
    /// list of installed packages; the hire is tried again later.
    pub async fn run_operator<F, Fut>(
        self,
        store: &AlfonsoCoreStore,
        relay: &dyn IdentityRelay,
        checks: &dyn HireChecks,
        operator: &str,
        raw: Value,
        continue_hire: F,
    ) -> HireReply
    where
        F: FnOnce(HireRequest) -> Fut,
        Fut: Future<Output = HireReply>,
    {
        if raw.get("request_key").and_then(Value::as_str) != Some(self.key) || self.key.is_empty() {
            return HireReply::refused("invalid_params");
        }
        if self.key.starts_with("hire-ask:") {
            return HireReply::refused("request_key_reserved");
        }
        heap_future(|| {
            run_hire_locked(
                store,
                relay,
                checks,
                Some(operator),
                None,
                catalog::INSTALL_WAIT,
                &raw,
                continue_hire,
            )
        })
        .await
    }
}

/// Run the operator path through identity and persona setup. The continuation
/// receives the last durable checkpoint with the request-key lock still held.
pub async fn run_operator<F, Fut>(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    checks: &dyn HireChecks,
    operator: Option<&str>,
    raw: Value,
    continue_hire: F,
) -> HireReply
where
    F: FnOnce(HireRequest) -> Fut,
    Fut: Future<Output = HireReply>,
{
    let Some(operator) = operator else {
        return HireReply::refused("caller_not_admitted");
    };
    run_hire(
        store,
        relay,
        checks,
        Some(operator),
        None,
        catalog::PERSON_INSTALL_WAIT,
        raw,
        continue_hire,
    )
    .await
}

pub async fn run_approved<F, Fut>(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    checks: &dyn HireChecks,
    authority: &crate::agent_registry_ops::ApprovedHire,
    continue_hire: F,
) -> HireReply
where
    F: FnOnce(HireRequest) -> Fut,
    Fut: Future<Output = HireReply>,
{
    use prefrontal_core_store::hire_request::HireDecisionAction;
    let decision = match store.active_approved_hire(authority.ask_id()) {
        Ok(Some(decision)) => decision,
        Ok(None) => return HireReply::refused("caller_not_admitted"),
        Err(error) => return store_refusal(error),
    };
    let key = decision.request_key();
    let HireDecisionAction::Hire { mut params } = decision.action else {
        return HireReply::refused("caller_not_admitted");
    };
    params["request_key"] = json!(key);
    run_hire(
        store,
        relay,
        checks,
        None,
        Some((authority, &decision.proposer)),
        catalog::INSTALL_WAIT,
        params,
        continue_hire,
    )
    .await
}

async fn run_hire<F, Fut>(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    checks: &dyn HireChecks,
    operator: Option<&str>,
    approval: Option<(&crate::agent_registry_ops::ApprovedHire, &str)>,
    install_wait: std::time::Duration,
    raw: Value,
    continue_hire: F,
) -> HireReply
where
    F: FnOnce(HireRequest) -> Fut,
    Fut: Future<Output = HireReply>,
{
    let Some(key) = raw
        .get("request_key")
        .and_then(Value::as_str)
        .filter(|key| !key.is_empty())
    else {
        return HireReply::refused("invalid_params");
    };
    if approval.is_none() && key.starts_with("hire-ask:") {
        return HireReply::refused("request_key_reserved");
    }
    let _guard = request_mutex(key).lock_owned().await;
    // Build the hire future off the caller's stack: it includes identity,
    // configuration, and runner-start state. The request lock still covers it.
    heap_future(|| {
        run_hire_locked(
            store,
            relay,
            checks,
            operator,
            approval,
            install_wait,
            &raw,
            continue_hire,
        )
    })
    .await
}

async fn run_hire_locked<F, Fut>(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    checks: &dyn HireChecks,
    operator: Option<&str>,
    approval: Option<(&crate::agent_registry_ops::ApprovedHire, &str)>,
    install_wait: std::time::Duration,
    raw: &Value,
    continue_hire: F,
) -> HireReply
where
    F: FnOnce(HireRequest) -> Fut,
    Fut: Future<Output = HireReply>,
{
    match store.active_computer_replacement() {
        Ok(Some(replacement)) => {
            return HireReply::Refused {
                code: prefrontal_core_store::replaced_computer::CODE.into(),
                detail: Some(replacement.refusal()),
                dependency: None,
                private_persona: Default::default(),
                placement_holder: None,
            }
        }
        Ok(None) => (),
        Err(error) => return store_refusal(error),
    }
    // Apps copy a proposal card's configuration back into `agent.hire`, including
    // its display-only `title` members. Drop them before replay comparison,
    // parameter freezing and validation so titles never affect the hire.
    let cleaned = without_configuration_titles(raw);
    let raw = &cleaned;
    let key = raw["request_key"]
        .as_str()
        .expect("validated hire request key");
    if let Some((authority, _)) = approval {
        match store.active_approved_hire(authority.ask_id()) {
            Ok(Some(_)) => (),
            Ok(None) => return HireReply::refused("caller_not_admitted"),
            Err(error) => return store_refusal(error),
        }
    }
    let prior = match store.hire_request(key) {
        Ok(Some(request)) if &request.params != raw => {
            return HireReply::refused("request_key_conflict")
        }
        Ok(Some(request)) => {
            if let Some(reply) = request.terminal_reply() {
                return reply.clone();
            }
            Some(request)
        }
        Ok(None) => match store.exchanged_hire_reply(key) {
            Ok(Some(reply)) => return reply,
            Ok(None) => None,
            Err(error) => return store_refusal(error),
        },
        Err(error) => return store_refusal(error),
    };
    let Ok(input) = serde_json::from_value::<Params>(raw.clone()) else {
        return HireReply::refused("invalid_params");
    };
    if approval.is_some() && input.avatar.is_some() {
        return HireReply::refused("invalid_params");
    }
    let avatar = match (prior.as_ref(), input.avatar.as_ref()) {
        (None, Some(avatar)) => {
            let Ok(frozen) = avatar.freeze(&SystemSources) else {
                return HireReply::refused("invalid_params");
            };
            Some(frozen)
        }
        // A retry uses the avatar already stored with the original request.
        _ => None,
    };
    let Some((placement, reports_to)) = parse_placement(&input.placement) else {
        return HireReply::refused("invalid_params");
    };
    if reports_to.is_some()
        && prior
            .as_ref()
            .is_none_or(|request| request.last_completed_step == Some(HireStep::A))
        && !relay.supervisor_advertised().await
    {
        return HireReply::Refused {
            code: HIERARCHY_UNAVAILABLE.into(),
            detail: Some("A Fonso that reports to another one needs a newer version of CortexKit on this computer. Hire it without Reports to, or update CortexKit and try again.".into()),
            dependency: None,
            private_persona: Default::default(),
            placement_holder: None,
        };
    }
    let installed_snapshot = checks.installed_packages();
    let reference = matches!(input.persona, persona::Selection::Reference(_));
    if input.installed_persona_version.is_some() && (!reference || approval.is_none()) {
        return HireReply::refused("invalid_params");
    }
    let approved_persona_changed = || {
        let message = "The installed version of this persona changed after the hire was proposed, so the hire didn't start. Propose it again to show the new version.";
        HireReply::Refused {
            code: "hire_persona_changed".into(),
            detail: Some(message.into()),
            dependency: None,
            private_persona: Default::default(),
            placement_holder: None,
        }
    };
    let selected = match persona::resolve(
        store,
        &input.persona,
        input.persona_digest.as_deref(),
        &installed_snapshot,
    ) {
        Ok(persona) => persona,
        Err(error)
            if error.code == "persona_not_ready" && input.installed_persona_version.is_some() =>
        {
            return approved_persona_changed();
        }
        Err(error) => return hire_refusal(error),
    };
    if let persona::Resolved::Local { package, .. } = &selected {
        if let Err(error) =
            crate::persona::private::verify_dependencies(package, &checks.installed_packages())
        {
            return hire_refusal(error);
        }
    }
    let catalog_install = matches!(selected, persona::Resolved::Catalog(_))
        && uses_catalog_install(&placement, &input);
    let workspace_catalog = match &selected {
        persona::Resolved::Catalog(package) if !catalog_install => Some(package),
        _ => None,
    };
    if let Some(expected) = &input.installed_persona_version {
        if workspace_catalog.and_then(|package| package.version.as_ref()) != Some(expected) {
            return approved_persona_changed();
        }
    }
    let person_can_install = !reference && operator.is_some() && approval.is_none();
    if catalog_install {
        if (input.catalog_review.is_some() && input.catalog_already.is_some())
            || (approval.is_some()
                != (input.catalog_review.is_some() || input.catalog_already.is_some()))
        {
            return HireReply::refused("caller_not_admitted");
        }
    } else if input.catalog_review.is_some() || input.catalog_already.is_some() {
        return HireReply::refused("invalid_params");
    }
    let human_admitted = operator.is_some() || approval.is_some();
    if let (
        Some((authority, _)),
        persona::Selection::Compose(_),
        persona::Resolved::Local { package, .. },
    ) = (approval, &input.persona, &selected)
    {
        let digest = prefrontal_core_store::local_persona::digest(package.prompt.as_bytes());
        match store.hire_persona_attachment_matches(authority.ask_id(), &digest) {
            Ok(true) if input.persona_digest.is_some() => (),
            Ok(_) => return HireReply::Refused {
                code: "hire_persona_attachment_mismatch".into(),
                detail: Some(
                    "the persona file on the approved card doesn't match the prompt being saved"
                        .into(),
                ),
                dependency: None,
                private_persona: Default::default(),
                placement_holder: None,
            },
            Err(error) => return store_refusal(error),
        }
    }
    let mut initial = None;
    let mut request = match prior {
        Some(request) => request,
        None => {
            let edited = if let Some(id) = input.proposal.as_deref() {
                match store.open_edited_hire_params(id) {
                    Ok(Some(params)) => Some(params),
                    Ok(None) => return proposal_not_open(),
                    Err(error) => return store_refusal(error),
                }
            } else {
                None
            };
            if let Some((_, proposer)) = approval {
                match store.hire_action_placement_allowed(proposer, raw) {
                    Ok(true) => (),
                    Ok(false) => return HireReply::refused("placement_not_allowed"),
                    Err(error) => return store_refusal(error),
                }
            }
            let installed = match workspace_catalog {
                Some(package) if reference => {
                    installed_snapshot.persona_pin(&package.package).cloned()
                }
                Some(package) => {
                    let target = match checks.fresh_hire_install_read(install_wait).await {
                        Ok(target) => target,
                        Err(error) => return hire_refusal(error),
                    };
                    match catalog::workspace_persona(&target, package) {
                        Ok(pin) => Some(pin.clone()),
                        Err(error)
                            if person_can_install
                                && error.code == catalog::WORKSPACE_PERSONA_NOT_INSTALLED =>
                        {
                            None
                        }
                        Err(error) => return hire_refusal(error),
                    }
                }
                None => None,
            };
            let inherited = edited.as_ref().and_then(|params| {
                let (original, _) = parse_placement(&params["placement"])?;
                (placement.project_id().is_some()
                    && placement.project_id() == original.project_id())
                .then(|| params["start_folder"].as_str())
                .flatten()
            });
            let start_folder = input.start_folder.as_deref().or(inherited);
            let frozen =
                approval.is_some() || (input.start_folder.is_none() && inherited.is_some());
            let start_folder = start_folder.map(|folder| (folder, frozen));
            let mut launch = check_launch(store, checks, &input, &placement, start_folder).await;
            if let Err(HireCheckFailure::Refused(INVALID_START_FOLDER)) = launch {
                return HireReply::refused(INVALID_START_FOLDER);
            }
            if let Err(HireCheckFailure::Refused(folder::PROJECT_UNKNOWN)) = launch {
                // Not stored, so the same key can be sent again.
                return HireReply::Refused {
                    code: folder::PROJECT_UNKNOWN.into(),
                    detail: Some("This computer doesn't know the project of this hire yet. If you have just made it, try again in a moment.".into()),
                    dependency: None,
                    private_persona: Default::default(),
                    placement_holder: None,
                };
            }
            if let Err(HireCheckFailure::Refused(FOLDER_NOT_ON_THIS_COMPUTER)) = launch {
                let detail = match start_folder {
                    Some((folder, _)) => format!("{folder} isn't one of this project's folders on this computer. Pick a folder of the project on this computer, or choose the computer that has this folder as the hire's computer."),
                    None => format!(
                        "Project {} has no folder on this computer. Add one of its folders on this computer first, or choose a computer that has one as the hire's computer.",
                        placement.project_id().unwrap_or_default()
                    ),
                };
                return HireReply::Refused {
                    code: FOLDER_NOT_ON_THIS_COMPUTER.into(),
                    detail: Some(detail),
                    dependency: None,
                    private_persona: Default::default(),
                    placement_holder: None,
                };
            }
            if let Ok(placement_launch) = &launch {
                let configuration = if let Some(pin) = installed {
                    workspace_catalog_configuration(checks, pin, placement_launch, &input)
                        .await
                        .map(Some)
                } else {
                    initial_configuration(
                        checks,
                        &input,
                        placement_launch,
                        &selected,
                        human_admitted,
                    )
                    .await
                };
                match configuration {
                    Ok(configuration) => initial = configuration,
                    Err(code) => launch = Err(HireCheckFailure::Refused(code)),
                }
            }
            let validation = match &launch {
                Ok(launch) => Ok(launch),
                Err(HireCheckFailure::Refused("project_folder_changing")) => {
                    return HireReply::refused("project_folder_changing");
                }
                Err(HireCheckFailure::Refused(code)) => Err(*code),
                Err(HireCheckFailure::Unavailable) => return HireReply::refused("store_error"),
            };
            match store.register_hire_with_configuration(
                key,
                raw,
                &placement,
                validation,
                now_ms(),
                approval.map(|(_, proposer)| proposer),
                input.proposal.as_deref().zip(operator),
                avatar.as_ref(),
                initial.as_ref(),
            ) {
                Ok(RegisterHireRequest::Present(request)) => request,
                Ok(RegisterHireRequest::AcceptedBefore(reply)) => return reply,
                Ok(RegisterHireRequest::Conflict) => {
                    return HireReply::refused("request_key_conflict")
                }
                Ok(RegisterHireRequest::ProposalNotOpen) => return proposal_not_open(),
                Ok(RegisterHireRequest::PlacementNotAllowed) => {
                    return HireReply::refused("placement_not_allowed")
                }
                Err(error)
                    if error.refusal()
                        == Some(prefrontal_core_store::StoreRefusal::ProjectFolderChanging) =>
                {
                    return HireReply::refused("project_folder_changing");
                }
                Err(error) => return store_refusal(error),
            }
        }
    };
    if let Some(reply) = request.terminal_reply() {
        return reply.clone();
    }
    if let Some(reply) = retired(store, &request) {
        return reply;
    }
    if matches!(request.last_completed_step, Some(HireStep::A | HireStep::B))
        && !catalog_install
        && initial.is_none()
    {
        initial = match store.frozen_hire_configuration(key) {
            Ok(initial) => initial,
            Err(error) => return store_refusal(error),
        };
    }
    if matches!(request.last_completed_step, Some(HireStep::A | HireStep::B))
        && workspace_catalog.is_some()
        && initial.is_none()
        && !person_can_install
        && !reference
    {
        return HireReply::refused("store_error");
    }
    if matches!(request.last_completed_step, Some(HireStep::A | HireStep::B))
        && !matches!(selected, persona::Resolved::Catalog(_))
        && initial.is_none()
        && input.configuration.is_some()
    {
        let Some(launch) = &request.launch else {
            return HireReply::refused("store_error");
        };
        if request.last_completed_step == Some(HireStep::B) {
            let mut dropped = Vec::new();
            let mut frozen = InitialAgentConfiguration {
                persona_id: crate::persona::catalog::loader::DEFAULT_HEAD_PERSONA.into(),
                persona_incarnation: None,
                persona_version: None,
                changes: vec![],
            };
            for change in input.configuration.as_deref().unwrap_or_default() {
                match validate_configuration(
                    checks,
                    std::slice::from_ref(change),
                    launch,
                    &selected,
                )
                .await
                {
                    Ok(valid) => {
                        frozen.persona_id = valid.persona_id;
                        frozen.changes.extend(valid.changes);
                    }
                    Err("store_error") => return HireReply::refused("store_error"),
                    Err(_) => dropped.push(change.id.clone()),
                }
            }
            if let space @ persona::Resolved::Local { .. } = &selected {
                if frozen.changes.is_empty() {
                    if let Ok(valid) = validate_configuration(checks, &[], launch, space).await {
                        frozen.persona_id = valid.persona_id;
                    }
                }
            }
            if let Err(error) = store.freeze_legacy_hire_configuration(key, &frozen, &dropped) {
                return store_refusal(error);
            }
            initial = Some(frozen);
        } else {
            match initial_configuration(checks, &input, launch, &selected, human_admitted).await {
                Ok(configuration) => initial = configuration,
                Err(code) => {
                    let reply = HireReply::refused(code);
                    return match store.record_hire_reply(key, &reply, now_ms()) {
                        Ok(()) => reply,
                        Err(error) => store_refusal(error),
                    };
                }
            }
        }
    }
    // A workspace persona already installed at registration has a frozen
    // local configuration. Otherwise the person must install it through an
    // Entorhinal install review.
    let catalog_install =
        catalog_install || (workspace_catalog.is_some() && person_can_install && initial.is_none());
    if request.last_completed_step == Some(HireStep::A) {
        match create_identity(
            store,
            relay,
            checks,
            &request,
            &input,
            &selected,
            approval,
            catalog_install,
            install_wait,
        )
        .await
        {
            Ok(checkpoint) => request = checkpoint,
            Err(reply) => return reply,
        }
    }
    if request.last_completed_step == Some(HireStep::B) {
        if let Some(reply) = retired(store, &request) {
            return reply;
        }
        // A pre-catalog hire may have already created its identity without a
        // catalog configuration checkpoint. Resolve it without a second create.
        if reference
            && initial
                .as_ref()
                .is_none_or(|configuration| configuration.persona_version.is_none())
        {
            let Some(pin) = workspace_catalog
                .and_then(|package| installed_snapshot.persona_pin(&package.package))
            else {
                return HireReply::refused("persona_not_ready");
            };
            let Some(launch) = request.launch.as_ref() else {
                return HireReply::refused("store_error");
            };
            initial =
                match workspace_catalog_configuration(checks, pin.clone(), launch, &input).await {
                    Ok(configuration) => Some(configuration),
                    Err(code) => return HireReply::refused(code),
                };
        }
        if let Some(supervisor) = reports_to.filter(|_| !request.supervisor_linked) {
            match set_hire_supervisor(store, relay, &request, supervisor).await {
                Ok(checkpoint) => request = checkpoint,
                Err(reply) => return reply,
            }
        }
        match setup_persona(
            store,
            checks,
            &request,
            &input,
            &selected,
            operator,
            initial.as_ref(),
            catalog_install,
        )
        .await
        {
            Ok(checkpoint) => request = checkpoint,
            Err(reply) => return reply,
        }
    }
    if matches!(selected, persona::Resolved::Catalog(_))
        && request.last_completed_step == Some(HireStep::C)
    {
        let Some(agent) = request.agent_id.as_deref() else {
            return HireReply::refused("store_error");
        };
        if let Err(error) = wait_for_catalog_hire_activation(store, checks, agent).await {
            return store_refusal(error);
        }
    }
    continue_hire(request).await
}

fn without_configuration_titles(raw: &Value) -> Value {
    let mut cleaned = raw.clone();
    if let Some(changes) = cleaned
        .get_mut("configuration")
        .and_then(Value::as_array_mut)
    {
        for change in changes {
            if let Some(object) = change.as_object_mut() {
                object.remove("title");
            }
        }
    }
    cleaned
}

async fn wait_for_catalog_hire_activation(
    store: &AlfonsoCoreStore,
    checks: &dyn HireChecks,
    agent: &str,
) -> Result<(), CoreStoreError> {
    const ACTIVATION_WAIT: Duration = Duration::from_secs(30);
    // A qualifying install read releases the hire fence. Subscribe before
    // checking so a release between the check and the wait still wakes us.
    let changes = store
        .change_feed()
        .subscribe(Some(&["agent_catalog_hire_fence"]));
    let wake = Arc::new(tokio::sync::Notify::new());
    let notify = Arc::clone(&wake);
    changes.set_waker(Arc::new(move || notify.notify_one()));
    checks.request_hire_install_read();
    match tokio::time::timeout(ACTIVATION_WAIT, async {
        while store.agent_hire_in_progress(agent)? {
            wake.notified().await;
        }
        Ok(())
    })
    .await
    {
        Ok(result) => result,
        // The continuation can defer the start if the fence is still present.
        Err(_) => Ok(()),
    }
}

async fn set_hire_supervisor(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    request: &HireRequest,
    supervisor: &str,
) -> Result<HireRequest, HireReply> {
    let pending = || {
        failed(
            store,
            request,
            HireStep::C,
            "supervisor_pending",
            request.agent_id.clone(),
        )
    };
    let change = SupervisorChange {
        agent_id: request.agent_id.as_deref().ok_or_else(pending)?,
        supervisor_agent_id: Some(supervisor),
        request_key: &request.request_key,
    };
    match change.relay(relay).await {
        Ok(_) => store
            .checkpoint_hire_supervisor(&request.request_key, now_ms())
            .map_err(|error| {
                tracing::warn!(%error, "could not checkpoint the hire's supervisor");
                pending()
            }),
        Err(RelayFailure::Refused(error) | RelayFailure::VerifiedEntorhinalRefusal(error)) => {
            match store.record_hire_post_create_refusal(
                &request.request_key,
                error.code,
                "Who the new Fonso reports to couldn't be set. Change Reports to on its details page.".into(),
                now_ms(),
            ) {
                Ok(reply) => Err(reply),
                Err(error) => {
                    tracing::warn!(%error, "could not checkpoint the hire's supervisor refusal");
                    Err(pending())
                }
            }
        }
        Err(RelayFailure::NotSent(error) | RelayFailure::OutcomeUnknown(error)) => {
            tracing::debug!(%error, "hire supervisor change is pending");
            Err(pending())
        }
    }
}

async fn initial_configuration(
    checks: &dyn HireChecks,
    input: &Params,
    launch: &HireLaunch,
    selected: &persona::Resolved,
    human_admitted: bool,
) -> Result<Option<InitialAgentConfiguration>, &'static str> {
    if matches!(selected, persona::Resolved::Catalog(_)) {
        return Ok(None);
    }
    let Some(changes) = &input.configuration else {
        return Ok(None);
    };
    if !human_admitted {
        return Err("caller_not_admitted");
    }
    validate_configuration(checks, changes, launch, selected)
        .await
        .map(Some)
}

async fn workspace_catalog_configuration(
    checks: &dyn HireChecks,
    pin: crate::catalog_generation::CatalogPin,
    launch: &HireLaunch,
    input: &Params,
) -> Result<InitialAgentConfiguration, &'static str> {
    let changes = input.configuration.as_deref().unwrap_or_default();
    let mut initial = if changes.is_empty() {
        InitialAgentConfiguration {
            persona_id: pin.name,
            persona_incarnation: None,
            persona_version: None,
            changes: vec![],
        }
    } else {
        checks
            .initial_catalog_configuration(&pin.name, &pin.version, launch, changes)
            .await?
    };
    initial.persona_version = Some(pin.version);
    initial.persona_incarnation = pin.incarnation;
    Ok(initial)
}

async fn validate_configuration(
    checks: &dyn HireChecks,
    changes: &[ConfigurationChange],
    launch: &HireLaunch,
    selected: &persona::Resolved,
) -> Result<InitialAgentConfiguration, &'static str> {
    match selected {
        persona::Resolved::Local {
            version, package, ..
        } => {
            let source = selected
                .local_payload()
                .map_err(|_| "hire_compose_refused")?
                .ok_or("store_error")?;
            checks
                .initial_local_configuration(
                    &package.name,
                    &version.digest,
                    &source.payload,
                    launch,
                    changes,
                )
                .await
        }
        persona::Resolved::Catalog(_) => unreachable!("handled above"),
    }
}

fn store_refusal(error: impl std::fmt::Display) -> HireReply {
    tracing::warn!(%error, "could not read or register hire request");
    HireReply::refused("store_error")
}

fn proposal_not_open() -> HireReply {
    HireReply::Refused {
        code: "proposal_not_open".into(),
        detail: Some(
            "This proposal is no longer open. It was already answered or cancelled, or it proposes a retire, which can't be edited into a hire."
                .into(),
        ),
        dependency: None,
        private_persona: Default::default(),
        placement_holder: None,
    }
}

async fn check_launch(
    store: &AlfonsoCoreStore,
    checks: &dyn HireChecks,
    input: &Params,
    placement: &HirePlacement,
    start_folder: Option<(&str, bool)>,
) -> Result<HireLaunch, HireCheckFailure> {
    use HireCheckFailure::{Refused, Unavailable};
    let harness = HireHarness::parse(&input.harness).ok_or(Refused("harness_not_supported"))?;
    if !input.model.is_valid()
        || !checks
            .model_offered(harness, &input.model)
            .await
            .map_err(|error| {
                tracing::warn!(%error, "could not check model offer for hire");
                Unavailable
            })?
    {
        return Err(Refused("model_not_offered"));
    }
    let purpose =
        normalize_purpose(input.purpose.as_deref()).map_err(|_| Refused("purpose_too_long"))?;
    if purpose.is_none() && matches!(placement, HirePlacement::Hiree(_)) {
        return Err(Refused("purpose_required"));
    }
    let bound_folder = match placement {
        HirePlacement::WorkspaceHead(workspace) => {
            if start_folder.is_some() {
                return Err(Refused(INVALID_START_FOLDER));
            }
            checks.approved_workspace_root(workspace).await?
        }
        HirePlacement::Head(project) | HirePlacement::Hiree(project) => {
            let (selected, frozen) =
                start_folder.map_or((None, false), |(root, frozen)| (Some(root), frozen));
            folder::know_project(store, checks, project).await?;
            let root = folder::project_folder(store, placement, selected, frozen)?;
            if !root.is_empty() {
                let path = Path::new(&root);
                if !path.is_absolute() || !path.is_dir() {
                    return Err(Refused("folder_missing"));
                }
                checks
                    .require_project_folder_approval(project, &root)
                    .await?;
            }
            root
        }
    };
    Ok(HireLaunch {
        runner_module: harness.runner_module().into(),
        harness: harness.name().into(),
        // runner_head.start stores the serialized request model, not selection(),
        // which would add a default service tier missing from the binding.
        model: json!(input.model),
        bound_folder,
    })
}

fn retired(store: &AlfonsoCoreStore, request: &HireRequest) -> Option<HireReply> {
    let (step, code) = match request.last_completed_step {
        Some(HireStep::A) => (HireStep::B, "identity_pending"),
        Some(HireStep::B) => (HireStep::C, "persona_failed"),
        // The continuation handles retirement at its own checkpoints.
        _ => return None,
    };
    match store.abandon_retired_hire_request(&request.request_key, now_ms()) {
        Ok(reply) => reply,
        Err(error) => {
            tracing::warn!(%error, "could not read hire's retirement state");
            Some(failed(store, request, step, code, request.agent_id.clone()))
        }
    }
}

fn uses_catalog_install(placement: &HirePlacement, input: &Params) -> bool {
    matches!(&input.persona, persona::Selection::Package(package) if !package.package.starts_with("local:"))
        && (placement.project_id().is_some()
            || input.catalog_review.is_some()
            || input.catalog_already.is_some())
}

async fn create_identity(
    store: &AlfonsoCoreStore,
    relay: &dyn IdentityRelay,
    checks: &dyn HireChecks,
    request: &HireRequest,
    input: &Params,
    selected: &persona::Resolved,
    approval: Option<(&crate::agent_registry_ops::ApprovedHire, &str)>,
    catalog_install: bool,
    install_wait: std::time::Duration,
) -> Result<HireRequest, HireReply> {
    let caller = approval.map_or(RegistryCaller::Operator, |(authority, _)| {
        RegistryCaller::ApprovedHire(authority.clone())
    });
    let is_catalog = matches!(selected, persona::Resolved::Catalog(_))
        && matches!(input.persona, persona::Selection::Package(_));
    let pending_code = if is_catalog {
        "hire_catalog_identity_pending"
    } else {
        "identity_pending"
    };
    let pending = |agent_id| failed(store, request, HireStep::B, pending_code, agent_id);
    let machine = store.ensure_local_machine_binding().map_err(|error| {
        tracing::warn!(%error, "could not bind hire to the local machine");
        pending(request.agent_id.clone())
    })?;
    let launch = request
        .launch
        .as_ref()
        .ok_or_else(|| pending(request.agent_id.clone()))?;
    let mut create = create_body(request, input, launch, &machine.machine_id);
    let rootless_hire = request.placement.project_id().is_some() && launch.bound_folder.is_empty();
    let relay_key = hire_create_relay_key(&request.request_key);
    let existing = store
        .agent_identity_relay_intent(&relay_key)
        .map_err(|_| pending(None))?;
    let result = if let Some(intent) =
        existing.filter(|_| matches!(selected, persona::Resolved::Catalog(_)))
    {
        // The authority may have committed even though we lost the reply. The
        // original intent (including legacy install syntax) is the replay body.
        resume_hire_create(store, relay, intent).await
    } else if let (persona::Resolved::Catalog(package), true) = (selected, catalog_install) {
        let refuse = |reply| record_create_refusal(store, request, reply, pending_code);
        let changes = input.configuration.as_deref().unwrap_or_default();
        let prepare_error = |error: subc_protocol::ErrorBody| {
            if error.code == catalog::PREPARE_PENDING {
                pending(None)
            } else {
                refuse(hire_refusal(error))
            }
        };
        let key = format!("{}:prepare", request.request_key);
        let app_prepared = if approval.is_none() {
            Some(
                catalog::prepare_app(relay, package, &request.placement, &key)
                    .await
                    .map_err(prepare_error)?,
            )
        } else {
            None
        };
        let mut approved_review = None;
        let (version, already_installed) = match (
            &input.catalog_review,
            &input.catalog_already,
            approval,
            &app_prepared,
        ) {
            (Some(review), None, Some((_, proposer)), None) => {
                let version = package
                    .version
                    .as_deref()
                    .filter(|version| !version.is_empty())
                    .ok_or_else(|| refuse(HireReply::refused("invalid_params")))?;
                let refreshed = review
                    .prepare_again(relay, package, &request.placement, &key, proposer)
                    .await
                    .map_err(prepare_error)?;
                review
                    .bind_create(&mut create, proposer, &refreshed)
                    .map_err(|error| refuse(hire_refusal(error)))?;
                approved_review = Some(refreshed);
                (version, false)
            }
            (None, Some(already), Some(_), None)
            | (None, None, None, Some(catalog::Prepared::Already(already))) => {
                already.bind_create(&mut create);
                (already.persona.version.as_str(), true)
            }
            (None, None, None, Some(catalog::Prepared::Review(review))) => {
                review.bind_app_create(&mut create);
                (review.version(), false)
            }
            _ => return Err(refuse(HireReply::refused("caller_not_admitted"))),
        };
        let mut configuration = InitialAgentConfiguration {
            persona_id: package.package.clone(),
            persona_incarnation: None,
            persona_version: None,
            changes: vec![],
        };
        if already_installed {
            let target = checks
                .fresh_hire_install_read(install_wait)
                .await
                .map_err(|_| pending(None))?;
            if !changes.is_empty() {
                configuration = checks
                    .initial_catalog_configuration(&package.package, version, launch, changes)
                    .await
                    .map_err(|code| refuse(hire_refusal(catalog::configuration_refused(code))))?;
            }
            configuration.persona_incarnation = target
                .locked
                .iter()
                .find(|pin| pin.name == package.package)
                .map(|pin| pin.incarnation.clone());
        } else if matches!(&app_prepared, Some(catalog::Prepared::Review(review)) if review.picks.is_some())
        {
            return Err(refuse(hire_refusal(subc_protocol::ErrorBody::new(
                "hire_catalog_pick_required",
                "This persona's catalog install asks the person to choose options, and this hire request can't carry the choices. Install the persona from the catalog first, then hire it.",
            ))));
        } else if !changes.is_empty() {
            let review = match (&approved_review, &app_prepared) {
                (Some(review), _) | (_, Some(catalog::Prepared::Review(review))) => review,
                _ => return Err(refuse(HireReply::refused("caller_not_admitted"))),
            };
            configuration = checks
                .initial_catalog_review_configuration(review, launch, changes)
                .await
                .map_err(|code| refuse(hire_refusal(catalog::configuration_refused(code))))?
                .ok_or_else(|| {
                    if approval.is_some() {
                        pending(None)
                    } else {
                        refuse(hire_refusal(catalog::checked_persona_missing()))
                    }
                })?;
        }
        let agent_id = create["agent_id"]
            .as_str()
            .ok_or_else(|| pending(None))?
            .to_owned();
        let marker = CatalogHireMarker {
            request_key: &request.request_key,
            agent_id: &agent_id,
            version,
            configuration: &configuration,
        };
        dispatch_hire_create(
            store,
            relay,
            create,
            &caller,
            approved_review.as_ref(),
            Some(&marker),
            rootless_hire,
        )
        .await
    } else {
        dispatch_hire_create(store, relay, create, &caller, None, None, rootless_hire).await
    };
    match result {
        Ok(reply) => {
            let agent_id = reply
                .pointer("/agent/agent_id")
                .and_then(Value::as_str)
                .ok_or_else(|| pending(request.agent_id.clone()))?;
            let mut skipped_avatar = false;
            if let Some(avatar) = &request.avatar {
                if let Some(version) = avatar.version {
                    if let Err(error) = dispatch_hire_avatar(
                        store,
                        relay,
                        &request.request_key,
                        agent_id,
                        avatar,
                        version,
                    )
                    .await
                    {
                        if error.upstream_code.as_deref() != Some("invalid_request") {
                            tracing::debug!(code = error.code, "hire avatar is pending");
                            return Err(pending(Some(agent_id.into())));
                        }
                        // The relay already journaled the refusal. The created Alfonso
                        // can start with Entorhinal's seeded avatar.
                        tracing::warn!(agent_id, message = %error.message, "Entorhinal refused the picked hire avatar; keeping the seeded avatar");
                    }
                } else {
                    skipped_avatar = true;
                }
            }
            let completed = store
                .checkpoint_hire_step(&request.request_key, HireStep::B, agent_id, now_ms())
                .map_err(|error| {
                    tracing::warn!(%error, "could not checkpoint the hire's committed identity");
                    pending(Some(agent_id.into()))
                })?;
            if skipped_avatar {
                tracing::info!(agent_id, "skipped picked hire avatar: missing version");
            }
            Ok(completed)
        }
        Err(error) => {
            if let Some(reply) = terminal_create_refusal(&error, is_catalog) {
                Err(record_create_refusal(store, request, reply, pending_code))
            } else {
                tracing::debug!(code = error.code, message = %error.message, "hire identity is pending");
                let id = (error.code == "relay_committed_local_pending")
                    .then(|| {
                        error
                            .detail
                            .as_ref()?
                            .get("agent_id")?
                            .as_str()
                            .map(str::to_owned)
                    })
                    .flatten()
                    .or_else(|| request.agent_id.clone());
                Err(pending(id))
            }
        }
    }
}

fn hire_refusal(error: subc_protocol::ErrorBody) -> HireReply {
    let (dependency, private_persona) = match error.code.as_str() {
        "persona_dependency_missing" => (
            error
                .detail
                .and_then(|detail| serde_json::from_value(detail).ok()),
            Default::default(),
        ),
        "private_persona_missing" | "hire_local_persona_ambiguous" => (
            None,
            error
                .detail
                .and_then(|detail| serde_json::from_value(detail).ok())
                .unwrap_or_default(),
        ),
        _ => (None, Default::default()),
    };
    HireReply::Refused {
        code: error.code,
        detail: Some(error.message),
        dependency,
        private_persona,
        placement_holder: None,
    }
}

fn record_create_refusal(
    store: &AlfonsoCoreStore,
    request: &HireRequest,
    reply: HireReply,
    pending_code: &str,
) -> HireReply {
    match store.record_hire_reply(&request.request_key, &reply, now_ms()) {
        Ok(()) => reply,
        Err(error) => {
            tracing::warn!(%error, "could not checkpoint hire's identity refusal");
            failed(
                store,
                request,
                HireStep::B,
                pending_code,
                request.agent_id.clone(),
            )
        }
    }
}

fn create_body(request: &HireRequest, input: &Params, launch: &HireLaunch, machine: &str) -> Value {
    build_create_body(CreateIdentity {
        relay_key: &hire_create_relay_key(&request.request_key),
        role: request.placement.role(),
        name: &input.name,
        tag: &input.tag,
        persona_ref: crate::persona::catalog::loader::DEFAULT_HEAD_PERSONA,
        harness: &launch.harness,
        bound_folder: &launch.bound_folder,
        machine,
        project: request.placement.project_id(),
        workspace: request.placement.workspace_id(),
        supervisor: request.supervisor_agent_id.as_deref(),
    })
}

pub(crate) struct CreateIdentity<'a> {
    pub relay_key: &'a str,
    pub role: &'a str,
    pub name: &'a str,
    pub tag: &'a str,
    pub persona_ref: &'a str,
    pub harness: &'a str,
    pub bound_folder: &'a str,
    pub machine: &'a str,
    pub project: Option<&'a str>,
    pub workspace: Option<&'a str>,
    pub supervisor: Option<&'a str>,
}

pub(crate) fn build_create_body(parts: CreateIdentity<'_>) -> Value {
    let mut create = json!({
        "request_key": parts.relay_key,
        "role": parts.role,
        "name": parts.name,
        "tag": parts.tag,
        "persona_ref": parts.persona_ref,
        "residence": {
            "machine_id": parts.machine,
            "harness": parts.harness,
            "address_json": {"project_root": parts.bound_folder},
        },
    });
    if parts.bound_folder.is_empty() && matches!(parts.role, "head" | "hiree") {
        create
            .as_object_mut()
            .expect("create body is an object")
            .remove("residence");
    }
    for (field, value) in [
        ("project_id", parts.project),
        ("workspace_id", parts.workspace),
        ("supervisor_agent_id", parts.supervisor),
    ] {
        if let Some(value) = value {
            create[field] = json!(value);
        }
    }
    create
}

pub(crate) fn matches_approved_create(
    store: &AlfonsoCoreStore,
    key: &str,
    mut frozen: Value,
    create: &Value,
    proposer: &str,
    approved_review: Option<&catalog::Review>,
) -> Result<bool, RegistryOpError> {
    frozen["request_key"] = json!(key);
    let Some(request) = store
        .hire_request(key)
        .map_err(|e| RegistryOpError::storage(e.to_string()))?
    else {
        return Ok(false);
    };
    if request.params != frozen
        || request.last_completed_step != Some(HireStep::A)
        || request.terminal_reply().is_some()
    {
        return Ok(false);
    }
    let Some(launch) = &request.launch else {
        return Ok(false);
    };
    let Some(machine) = store
        .get_local_machine_binding()
        .map_err(|e| RegistryOpError::storage(e.to_string()))?
    else {
        return Ok(false);
    };
    let input: Params =
        serde_json::from_value(frozen).map_err(|e| RegistryOpError::storage(e.to_string()))?;
    let mut expected = create_body(&request, &input, launch, &machine.machine_id);
    if uses_catalog_install(&request.placement, &input) {
        match (
            &input.catalog_review,
            &input.catalog_already,
            approved_review,
        ) {
            (Some(review), None, Some(refreshed))
                if review
                    .bind_create(&mut expected, proposer, refreshed)
                    .is_ok() =>
            {
                ()
            }
            (None, Some(already), None) => already.bind_create(&mut expected),
            _ => return Ok(false),
        }
    }
    Ok(*create == expected)
}

fn terminal_create_refusal(error: &RegistryOpError, catalog: bool) -> Option<HireReply> {
    if error.code == "request_key_reused_across_ops" {
        return Some(HireReply::refused("identity_key_conflict"));
    }
    if catalog {
        return error
            .upstream_code
            .as_deref()
            .and_then(|code| catalog::refusal(code, None))
            .map(hire_refusal);
    }
    error
        .upstream_code
        .as_ref()
        .map(|detail| HireReply::Refused {
            code: "identity_refused".into(),
            detail: Some(detail.clone()),
            dependency: None,
            private_persona: Default::default(),
            placement_holder: None,
        })
}

async fn setup_persona(
    store: &AlfonsoCoreStore,
    checks: &dyn HireChecks,
    request: &HireRequest,
    input: &Params,
    selected: &persona::Resolved,
    operator: Option<&str>,
    initial: Option<&InitialAgentConfiguration>,
    catalog_install: bool,
) -> Result<HireRequest, HireReply> {
    let catalog = matches!(selected, persona::Resolved::Catalog(_));
    let fail = || {
        failed(
            store,
            request,
            HireStep::C,
            if catalog {
                "hire_catalog_activation_pending"
            } else {
                "persona_failed"
            },
            request.agent_id.clone(),
        )
    };
    let agent_id = request.agent_id.as_deref().ok_or_else(fail)?;
    let _guard = crate::runner_head_refresh::head_lock(agent_id).await;
    if let (persona::Resolved::Catalog(package), true) = (selected, catalog_install) {
        let intent = store
            .agent_identity_relay_intent(&hire_create_relay_key(&request.request_key))
            .map_err(|_| fail())?
            .ok_or_else(fail)?;
        let reply = intent.outcome.ok_or_else(fail)?;
        let installed: catalog::Installed =
            serde_json::from_value(reply["install"].clone()).map_err(|_| fail())?;
        let frozen_version = intent
            .body
            .pointer("/install/persona/version")
            .and_then(Value::as_str);
        if installed.state != "installed"
            || installed.package != package.package
            || frozen_version
                .or(package.version.as_deref())
                .is_some_and(|version| version != installed.version)
        {
            tracing::warn!(
                agent_id,
                "catalog hire create result does not match the approved persona"
            );
            return Err(fail());
        }
        let legacy = intent.body.pointer("/install/approval/ask_id").is_some()
            && reply
                .pointer("/install/generation")
                .is_some_and(Value::is_string);
        let generation = if legacy {
            None
        } else {
            Some(reply["generation"].as_u64().ok_or_else(fail)?)
        };
        store
            .set_agent_purpose(agent_id, input.purpose.as_deref())
            .map_err(|_| fail())?;
        let request = store
            .checkpoint_catalog_hire(
                &request.request_key,
                agent_id,
                &installed.package,
                &installed.version,
                generation,
                now_ms(),
            )
            .map_err(|error| {
                tracing::warn!(%error, agent_id, "could not checkpoint catalog hire configuration");
                fail()
            })?;
        return Ok(request);
    } else if !catalog {
        if let persona::Resolved::Local { package, .. } = selected {
            crate::persona::private::verify_dependencies(package, &checks.installed_packages())
                .map_err(hire_refusal)?;
        }
        persona::activate(store, agent_id, selected, operator, now_ms()).map_err(|error| {
            tracing::warn!(code = %error.code, "could not activate the local hire persona");
            if error.code == "store_error" {
                fail()
            } else {
                hire_refusal(error)
            }
        })?;
        checks
            .activate_persona(agent_id, operator)
            .map_err(|error| {
                tracing::warn!(code = %error.code, "could not activate hire's selected persona");
                fail()
            })?;
    }
    store
        .set_agent_purpose(agent_id, input.purpose.as_deref())
        .map_err(|error| {
            tracing::warn!(?error, "could not save hire's metadata");
            fail()
        })?;
    if let Some(initial) = initial {
        return store.checkpoint_hire_configuration(&request.request_key, agent_id, now_ms(), initial)
            .map_err(|error| {
                let code = error.configuration_code();
                if code == "catalog_read_pending" {
                    checks.request_hire_install_read();
                    return fail();
                }
                if code == "hire_persona_changed" {
                    return store.record_hire_post_create_refusal(
                        &request.request_key,
                        code.into(),
                        "The installed persona changed while creating this workspace head. Hire it again to use the current version.".into(),
                        now_ms(),
                    ).unwrap_or_else(store_refusal);
                }
                if code == "store_error" {
                    tracing::warn!(%error, "could not checkpoint the hire configuration");
                    return fail();
                }
                let reply = match error {
                    prefrontal_core_store::agent_configuration::AgentConfigurationError::StaleRevision { current_revision } => HireReply::Refused {
                        code: code.into(),
                        detail: Some(json!({"currentRevision": current_revision}).to_string()),
                        dependency: None,
                        private_persona: Default::default(),
                        placement_holder: None,
                    },
                    _ => HireReply::refused(code),
                };
                match store.record_hire_reply(&request.request_key, &reply, now_ms()) {
                    Ok(()) => reply,
                    Err(error) => store_refusal(error),
                }
            });
    }
    store
        .checkpoint_hire_step(&request.request_key, HireStep::C, agent_id, now_ms())
        .map_err(|error| {
            tracing::warn!(%error, "could not checkpoint hire's selected persona");
            fail()
        })
}

/// Record a resumable failure without losing the last completed step.
pub fn failed(
    store: &AlfonsoCoreStore,
    request: &HireRequest,
    step: HireStep,
    failure: impl Into<HireFailure>,
    agent_id: Option<String>,
) -> HireReply {
    let reply = HireReply::failed(step, failure, agent_id);
    if let Err(error) = store.record_hire_reply(&request.request_key, &reply, now_ms()) {
        tracing::warn!(%error, "could not record resumable hire failure");
    }
    reply
}

#[cfg(test)]
mod tests;
