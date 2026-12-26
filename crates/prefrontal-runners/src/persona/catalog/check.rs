//! Read-only `persona.check` validation over staged catalog sources.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use prefrontal_core_store::flow_install::code_hash;
use prefrontal_core_store::flow_instance::{FlowInstanceRow, InstanceMarker};
use prefrontal_core_store::flow_package::PackageApprovalState;
use prefrontal_core_store::{
    AlfonsoCoreStore, CoreStoreError, PersonaActivationTarget, PersonaLedgerScope,
};
use serde::Serialize;
use serde_json::{json, Value};

use crate::flow_package_resolve::embedded;

use super::super::context::{ContextTargetKind, PersonaContext};
use super::super::manifest::{
    ActivationContext, ActivationTarget, CatalogFlowRef, CatalogTier, ToolCatalog,
};
use super::super::wire::{codes, CatalogSelector, PersonaCheckRequest, WireError};
use super::loader::{
    discover_staged_roles, load_catalog_role, CatalogFailure, CatalogLayerRoot, CatalogRootInputs,
    LoadedCatalogRole,
};

pub const PREFLIGHT_DEFERRED: &str = "preflight_deferred";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CatalogDiagnostic {
    pub role: String,
    pub code: String,
    pub message: String,
    pub details: Value,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct PersonaCheckReport {
    pub ok: bool,
    pub diagnostics: Vec<CatalogDiagnostic>,
}

impl PersonaCheckReport {
    pub fn check(
        inputs: &CatalogRootInputs,
        role: Option<&str>,
        tool_catalog: Option<&ToolCatalog>,
    ) -> Self {
        let roles = role
            .map(|role| [role.to_string()].into_iter().collect())
            .unwrap_or_else(|| discover_staged_roles(inputs));
        let mut diagnostics = Vec::new();
        for role in roles {
            match load_catalog_role(inputs, &role, tool_catalog) {
                Ok(Some(bundle)) => check_loaded_role(&bundle, &mut diagnostics),
                Ok(None) => diagnostics.push(CatalogDiagnostic {
                    role: role.clone(),
                    code: "persona_unknown_role".to_string(),
                    message: format!("catalog role `{role}` was not found"),
                    details: json!({}),
                }),
                Err(failure) => diagnostics.push(from_catalog_failure(&role, failure)),
            }
        }
        let ok = diagnostics
            .iter()
            .all(|diagnostic| diagnostic.code == PREFLIGHT_DEFERRED);
        Self { ok, diagnostics }
    }
}

pub fn check_loaded_role(bundle: &LoadedCatalogRole, diagnostics: &mut Vec<CatalogDiagnostic>) {
    check_loaded_role_for_target(bundle, None, diagnostics);
}

pub fn check_loaded_role_for_target(
    bundle: &LoadedCatalogRole,
    target: Option<&PersonaActivationTarget>,
    diagnostics: &mut Vec<CatalogDiagnostic>,
) {
    if let Err(failure) = bundle.templates.validate() {
        diagnostics.push(CatalogDiagnostic {
            role: bundle.role.clone(),
            code: failure.code.to_string(),
            message: failure.message,
            details: failure.details,
        });
        return;
    }
    for declared in &bundle.manifest.activation.contexts {
        let context = declared_context(bundle, target, declared);
        if let Err(failure) = bundle.templates.render(&context.canonical_value()) {
            diagnostics.push(CatalogDiagnostic {
                role: bundle.role.clone(),
                code: failure.code.to_string(),
                message: failure.message,
                details: failure.details,
            });
            return;
        }
    }
    if !bundle.manifest.requires.is_empty() {
        diagnostics.push(CatalogDiagnostic {
            role: bundle.role.clone(),
            code: PREFLIGHT_DEFERRED.to_string(),
            message: "requires grammar is valid; host preflight is deferred".to_string(),
            details: json!({ "requires": bundle.manifest.requires.len() }),
        });
    }
}

fn declared_context(
    bundle: &LoadedCatalogRole,
    activation_target: Option<&PersonaActivationTarget>,
    declared: &ActivationContext,
) -> PersonaContext {
    let (target_kind, name, agent_id) = match bundle.manifest.activation.target {
        ActivationTarget::Agent => (
            ContextTargetKind::Agent,
            activation_target
                .and_then(|target| target.agent_name.clone())
                .map(Value::String)
                .unwrap_or_else(|| Value::String(bundle.manifest.display_name.clone())),
            activation_target
                .and_then(|target| target.agent_id.clone())
                .map(Value::String)
                .unwrap_or_else(|| Value::String(bundle.role.clone())),
        ),
        ActivationTarget::Role => (ContextTargetKind::Role, Value::Null, Value::Null),
    };
    let project_id = activation_target.and_then(|target| target.project_id.clone());
    let workspace_id = activation_target.and_then(|target| target.workspace_id.clone());
    let tools = bundle
        .manifest
        .tools
        .iter()
        .map(|tool| (tool.clone(), Value::Bool(true)))
        .collect::<serde_json::Map<_, _>>();
    let value = json!({
        "agent": {
            "name": name,
            "agent_id": agent_id,
            "project": project_id,
            "workspace": workspace_id,
            "role": bundle.role,
        },
        "model": {
            "provider": "unknown",
            "id": "unknown",
            "family": declared.model_family,
            "variant": "unknown",
        },
        "harness": {
            "id": declared.harness,
            "capabilities": { "enqueue_native": false, "steer_native": false },
        },
        "tools": tools,
        "mcp": {},
        "demand": { "iq": bundle.manifest.routing.iq, "eq": bundle.manifest.routing.eq },
        "config": {
            "tools": { "mode": "unknown" },
            "board": { "enabled": false },
            "athena": { "enabled": false },
            "status_line": { "gh": false },
            "substrates": { "default": "unknown", "workloads": {} },
        },
        "env": { "os": "unknown", "timezone": "UTC", "locale": "en-US" },
    });
    let mut context = PersonaContext::parse(&value, target_kind)
        .expect("declared context construction follows v1 schema");
    context.options = bundle
        .manifest
        .options
        .iter()
        .map(|option| (option.id.clone(), option.default.clone()))
        .collect();
    context
}

pub fn from_catalog_failure(role: &str, failure: CatalogFailure) -> CatalogDiagnostic {
    CatalogDiagnostic {
        role: role.to_string(),
        code: failure.code.to_string(),
        message: failure.message,
        details: failure.details,
    }
}

/// Flow observations do not contribute to catalog validity. A missing or pending
/// package is useful to report, but must not prevent checking a staged persona.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PersonaFlowCheckReport {
    pub flows: Vec<PackageCheckState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub flow_instances: Option<Vec<InstanceCheckState>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PackageCheckState {
    pub package: String,
    pub version: u64,
    pub winning_tier: String,
    pub flows_root: Option<PathBuf>,
    pub package_directory: Option<PathBuf>,
    pub registration_state: String,
    pub approval_state: Option<PackageApprovalState>,
    pub code_hash: Option<String>,
    pub source_code_hash: Option<String>,
    pub elicitation_id: Option<String>,
    pub last_card_outcome: Option<String>,
    pub last_error: Option<String>,
    pub needs_registration: bool,
    pub approved_versions: Vec<i64>,
    pub flags: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InstanceCheckState {
    pub flow_id: String,
    pub package: String,
    pub agent_id: String,
    pub declared_version: Option<i64>,
    pub effective_version: Option<i64>,
    pub confirmed_version: Option<i64>,
    pub admitted_versions: Vec<i64>,
    pub pin_version: Option<i64>,
    pub disabled: bool,
    pub removed: bool,
    pub removed_at_ms: Option<i64>,
    pub recorded_conflict: Option<String>,
    pub marker: Option<InstanceMarker>,
    pub last_error: Option<String>,
    pub generation: i64,
}

/// Observe staged package sources and durable state without registering packages,
/// raising cards, resolving conflicts, or making any basal calls. Instance state
/// comes from the store, not from unactivated edits in the staged manifest.
pub fn check_flows(
    bundle: &LoadedCatalogRole,
    store: &AlfonsoCoreStore,
    agent_id: Option<&str>,
) -> Result<PersonaFlowCheckReport, CoreStoreError> {
    let instances = store.flow_instances(agent_id)?;
    let mut flows = Vec::with_capacity(bundle.manifest.flows.len());
    for reference in &bundle.manifest.flows {
        flows.push(check_package(
            bundle,
            reference,
            store,
            &instances,
            agent_id.is_some(),
        )?);
    }
    let flow_instances = agent_id
        .map(|_| {
            instances
                .iter()
                .map(|instance| check_instance(store, instance))
                .collect::<Result<Vec<_>, _>>()
        })
        .transpose()?;
    Ok(PersonaFlowCheckReport {
        flows,
        flow_instances,
    })
}

fn is_embedded_flow(bundle: &LoadedCatalogRole, reference: &CatalogFlowRef) -> bool {
    bundle
        .capture
        .layers
        .iter()
        .find(|layer| layer.tier == reference.winning_tier)
        .is_some_and(|layer| matches!(layer.root, CatalogLayerRoot::Embedded { .. }))
}

fn staged_flows_root(bundle: &LoadedCatalogRole, reference: &CatalogFlowRef) -> Option<PathBuf> {
    let layer = bundle
        .capture
        .layers
        .iter()
        .find(|layer| layer.tier == reference.winning_tier)?;
    match (&layer.root, layer.tier) {
        // Local flows sit next to the personas directory for the winning scope.
        (
            CatalogLayerRoot::Filesystem(root),
            CatalogTier::Global | CatalogTier::Workspace | CatalogTier::Project,
        ) => root.parent()?.parent().map(|root| root.join("flows")),
        _ => None,
    }
}

fn check_package(
    bundle: &LoadedCatalogRole,
    reference: &CatalogFlowRef,
    store: &AlfonsoCoreStore,
    instances: &[FlowInstanceRow],
    include_recorded_conflict: bool,
) -> Result<PackageCheckState, CoreStoreError> {
    let version = i64::try_from(reference.version).ok();
    let row = version
        .map(|version| store.flow_package(&reference.package, version))
        .transpose()?
        .flatten();
    let flows_root = staged_flows_root(bundle, reference);
    let package_directory = flows_root.as_ref().map(|root| {
        root.join(&reference.package)
            .join(reference.version.to_string())
    });
    let mut flags = BTreeSet::new();
    // Flows compiled into the program have no folder on this computer.
    let from_program = is_embedded_flow(bundle, reference);
    let read = |name: &str| {
        if from_program {
            return Some(
                embedded::read(&reference.package, reference.version, name).map(str::to_owned),
            );
        }
        let directory = package_directory.as_ref()?;
        Some(std::fs::read_to_string(directory.join(name)))
    };
    let (source_code_hash, source_error) = match read("script.js").zip(read("manifest.json")) {
        None => (None, Some("no_flows_root")),
        Some(source) => match source {
            (Ok(script), Ok(manifest)) => {
                let hash = code_hash(&script, &manifest);
                let identity: Option<Value> = serde_json::from_str(&manifest).ok();
                let error = if row.as_ref().is_some_and(|row| row.code_hash != hash) {
                    Some("package_version_conflict")
                } else if identity.is_none() {
                    Some("package_manifest_invalid")
                } else if identity.as_ref().is_some_and(|identity| {
                    identity["id"].as_str() != Some(&reference.package)
                        || identity["version"].as_u64() != Some(reference.version)
                }) {
                    Some("package_manifest_mismatch")
                } else {
                    None
                };
                (Some(hash), error)
            }
            (Err(error), _) | (_, Err(error)) => (
                None,
                Some(
                    if matches!(
                        error.kind(),
                        std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
                    ) {
                        "package_source_missing"
                    } else {
                        "package_source_unreadable"
                    },
                ),
            ),
        },
    };
    if let Some(reason) = source_error {
        flags.insert(reason.to_string());
    }
    if version.is_none() {
        flags.insert("package_reference_invalid".to_string());
    }
    let related: Vec<_> = instances
        .iter()
        .filter(|instance| instance.package == reference.package)
        .collect();
    if include_recorded_conflict
        && related.iter().any(|instance| {
            instance.recorded_conflict.as_deref().is_some_and(|reason| {
                reason == "package_version_conflict"
                    || reason
                        == format!(
                            "package_version_conflict:{}",
                            reference.winning_tier.as_str()
                        )
            })
        })
    {
        flags.insert("package_version_conflict".to_string());
    }
    let needs_registration = row.as_ref().is_some_and(|row| row.needs_registration);
    if needs_registration {
        flags.insert("pending_reregistration".to_string());
    }
    if let Some(error) = row.as_ref().and_then(|row| row.last_error.as_ref()) {
        flags.insert(error.clone());
    }
    if !row
        .as_ref()
        .is_some_and(|row| row.approval_state == PackageApprovalState::Approved)
    {
        flags.insert("pinned_version_not_approved".to_string());
    }
    // Only approvals relevant to an instance are listed. An unreferenced approval
    // changes no running behavior and is not enumerable through the package API.
    let mut candidates = BTreeSet::new();
    for instance in related {
        candidates.extend(instance.declared_version);
        candidates.extend(instance.pin_version);
        candidates.extend(instance.confirmed_version);
        candidates.extend(instance.admitted_versions.iter().copied());
    }
    let mut approved_versions = Vec::new();
    for candidate in candidates {
        if store
            .flow_package(&reference.package, candidate)?
            .is_some_and(|row| row.approval_state == PackageApprovalState::Approved)
        {
            approved_versions.push(candidate);
        }
    }
    if approved_versions
        .iter()
        .any(|approved| Some(*approved) != version)
    {
        flags.insert("approved_version_differs_from_pinned".to_string());
    }
    let registered = row.is_some()
        && version.is_some()
        && source_error.is_none()
        && !needs_registration
        && !flags.contains("package_version_conflict");
    Ok(PackageCheckState {
        package: reference.package.clone(),
        version: reference.version,
        winning_tier: reference.winning_tier.as_str().to_string(),
        flows_root,
        package_directory,
        registration_state: if registered {
            "registered"
        } else {
            "unregistered"
        }
        .to_string(),
        approval_state: row.as_ref().map(|row| row.approval_state),
        code_hash: row.as_ref().map(|row| row.code_hash.clone()),
        source_code_hash,
        elicitation_id: row.as_ref().and_then(|row| row.elicitation_id.clone()),
        last_card_outcome: row.as_ref().and_then(|row| row.last_card_outcome.clone()),
        last_error: row
            .as_ref()
            .and_then(|row| row.last_error.clone())
            .or_else(|| source_error.map(str::to_string)),
        needs_registration,
        approved_versions,
        flags: flags.into_iter().collect(),
    })
}

fn check_instance(
    store: &AlfonsoCoreStore,
    instance: &FlowInstanceRow,
) -> Result<InstanceCheckState, CoreStoreError> {
    let approved_pin = instance
        .pin_version
        .map(|version| {
            store.flow_package(&instance.package, version).map(|row| {
                row.is_some_and(|row| row.approval_state == PackageApprovalState::Approved)
            })
        })
        .transpose()?
        .unwrap_or(false);
    Ok(InstanceCheckState {
        flow_id: instance.flow_id.clone(),
        package: instance.package.clone(),
        agent_id: instance.agent_id.clone(),
        declared_version: instance.declared_version,
        effective_version: if approved_pin {
            instance.pin_version
        } else {
            instance.declared_version
        },
        confirmed_version: instance.confirmed_version,
        admitted_versions: instance.admitted_versions.clone(),
        pin_version: instance.pin_version,
        disabled: instance.disabled,
        removed: instance.removed_at_ms.is_some(),
        removed_at_ms: instance.removed_at_ms,
        recorded_conflict: instance.recorded_conflict.clone(),
        marker: instance.marker.clone(),
        last_error: instance.last_error.clone(),
        generation: instance.generation,
    })
}

/// Enrich a successful, already-authorized persona.check reply at the runtime
/// boundary. Error envelopes are untouched, and flow warnings never change
/// ok/all_valid, status, or catalog diagnostics. Registry targets use their own
/// project roots; the caller's directory is only for unbound staged personas.
pub fn enrich_check_reply(
    store: &AlfonsoCoreStore,
    project_root: Option<&Path>,
    tool_catalog: Option<&ToolCatalog>,
    params: &Value,
    reply: &mut Value,
) -> Result<(), WireError> {
    let Some(reports) = reply.get_mut("roles").and_then(Value::as_array_mut) else {
        return Ok(());
    };
    let request = PersonaCheckRequest::parse(params)?;
    let agent_filter = matches!(request.selector, Some(CatalogSelector::Agent(_)));
    for report in reports {
        if report["persona_kind"] != "agent" {
            continue;
        }
        let Some(role) = report["role"].as_str() else {
            continue;
        };
        let agent_id = report["agent_id"].as_str();
        let inputs = if let Some(agent) = agent_id {
            let targets = store
                .expand_persona_targets(&PersonaLedgerScope::Agent(agent.to_string()))
                .map_err(flow_store_error)?;
            let Some(target) = targets.first() else {
                continue;
            };
            let Some(inputs) = super::super::ledger::roots_for_target(store, target)? else {
                continue;
            };
            inputs
        } else {
            let mut inputs = CatalogRootInputs::from_environment(project_root);
            inputs.agent_id = Some(role.to_string());
            inputs
        };
        match load_catalog_role(&inputs, role, tool_catalog) {
            Ok(Some(bundle)) => {
                let observation =
                    check_flows(&bundle, store, agent_filter.then_some(agent_id).flatten())
                        .map_err(flow_store_error)?;
                report["flows"] = json!(observation.flows);
                if let Some(instances) = observation.flow_instances {
                    report["flow_instances"] = json!(instances);
                }
            }
            // Staged files may change between catalog validation and observation.
            // Preserve the original validation and report that observation failed.
            Ok(None) => report["flows_last_error"] = json!("persona_unknown_role"),
            Err(failure) => report["flows_last_error"] = json!(failure.code),
        }
    }
    Ok(())
}

fn flow_store_error(error: impl std::fmt::Display) -> WireError {
    WireError::new(codes::PERSONA_STORE_FAILURE, error.to_string()).retryable()
}

#[cfg(test)]
mod tests {
    use super::super::PersonFolders;
    use super::*;
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use prefrontal_core_store::flow_instance::{InstanceOp, InstanceReply};
    use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};

    struct Fixture {
        scratch: ScratchDir,
        store: AlfonsoCoreStore,
        inputs: CatalogRootInputs,
    }

    impl Fixture {
        fn new() -> Self {
            let scratch = ScratchDir::new("persona-check-flows");
            let store = open_migrated_for_tests(&dev_descriptor(
                "persona-check-flows",
                scratch.join("store.db").to_string_lossy(),
            ))
            .unwrap();
            let inputs = CatalogRootInputs {
                folders: Some(PersonFolders::under_home(&scratch.join("home"))),
                project_root: Some(scratch.path().to_path_buf()),
                workspace_id: None,
                agent_id: None,
            };
            let fixture = Self {
                scratch,
                store,
                inputs,
            };
            fixture.persona(4);
            fixture
        }

        fn folders(&self) -> &PersonFolders {
            self.inputs.folders.as_ref().unwrap()
        }

        fn persona(&self, version: u64) {
            let root = self.scratch.join(".cortexkit/personas/checkable");
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join("PERSONA.md"), format!(
                "---\nname: checkable\nversion: 1\ndisplay_name: Checkable\nlifecycle: both\nrouting:\n  iq: 70\n  eq: 60\ntools: []\nidentity:\n  source: registry\nactivation:\n  target: agent\n  contexts:\n    - model_family: claude\n      harness: opencode\nflows: [{{package: dark-wake, version: {version}}}]\n---\nHello {{{{ agent.name }}}}.\n"
            )).unwrap();
        }

        fn bundle(&self) -> LoadedCatalogRole {
            load_catalog_role(&self.inputs, "checkable", None)
                .unwrap()
                .unwrap()
        }

        fn source(&self, version: i64, script: &str) -> String {
            Self::source_in(&self.scratch.join(".cortexkit/flows"), version, script)
        }

        fn source_in(flows_root: &Path, version: i64, script: &str) -> String {
            let manifest = json!({"format":1,"id":"dark-wake","version":version,
                "purpose":"Nudge this agent", "trigger":{"schedule":{"interval":"15m"}},
                "sinks":[{"agent":"$self","digest_max":"wake"}],"status":["$self"]})
            .to_string();
            let root = flows_root.join(format!("dark-wake/{version}"));
            std::fs::create_dir_all(&root).unwrap();
            std::fs::write(root.join("script.js"), script).unwrap();
            std::fs::write(root.join("manifest.json"), &manifest).unwrap();
            manifest
        }

        fn register(&self, version: i64, approved: bool) {
            self.register_in(&self.scratch.join(".cortexkit/flows"), version, approved);
        }

        fn register_in(&self, flows_root: &Path, version: i64, approved: bool) {
            let manifest = Self::source_in(flows_root, version, "// script\n");
            self.store
                .register_flow_package(
                    "dark-wake",
                    version,
                    &code_hash("// script\n", &manifest),
                    &manifest,
                    1,
                )
                .unwrap();
            if approved {
                // These tests observe the approval state that an older store kept.
                self.store
                    .set_flow_package_approval(
                        "dark-wake",
                        version,
                        PackageApprovalState::Approved,
                        2,
                    )
                    .unwrap();
            }
        }

        fn agent(&self, name: &str) -> String {
            let binding = self.store.ensure_local_machine_binding().unwrap();
            let root = std::fs::canonicalize(self.scratch.path()).unwrap();
            self.store.claim_for_create(&CreateAgentRow {
                name: name.into(), tag: "checkable".into(), role: AgentRole::Head,
                project_id: Some(format!("pj-{name}")), workspace_id: None, persona_ref: Some("checkable".into()),
                residence: AgentResidence { machine_id: binding.machine_id, harness: ResidenceHarness::Pi,
                    address_json: json!({"v":1,"route":"pi_plugin","session":name,"registration_id":format!("reg-{name}"),
                        "project_root":root,"project_id":format!("pj-{name}"),"connection_epoch":1,"generation":1}).to_string(),
                    epoch: 1, state: ResidenceState::Live }, created_at_ms: 1,
            }, Some("ws-check")).unwrap().agent_id
        }

        fn instance(&self, agent: &str, declared: i64) -> FlowInstanceRow {
            self.store
                .upsert_flow_instance("dark-wake", agent, Some(declared), None, 3)
                .unwrap()
        }

        fn observe(&self, agent: Option<&str>) -> PersonaFlowCheckReport {
            check_flows(&self.bundle(), &self.store, agent).unwrap()
        }
    }

    #[test]
    fn missing_package_directory_is_reported_without_failing_check() {
        let fixture = Fixture::new();
        let check = PersonaCheckReport::check(&fixture.inputs, Some("checkable"), None);
        assert!(check.ok, "{:?}", check.diagnostics);
        let report = fixture.observe(None);
        assert_eq!(report.flows.len(), 1);
        let flow = &report.flows[0];
        assert_eq!(flow.package, "dark-wake");
        assert_eq!(flow.version, 4);
        assert_eq!(flow.winning_tier, "project");
        assert_eq!(
            flow.flows_root,
            Some(fixture.scratch.join(".cortexkit/flows"))
        );
        assert_eq!(
            flow.package_directory,
            Some(fixture.scratch.join(".cortexkit/flows/dark-wake/4"))
        );
        assert_eq!(flow.registration_state, "unregistered");
        assert_eq!(flow.approval_state, None);
        assert_eq!(flow.last_error.as_deref(), Some("package_source_missing"));
        assert_eq!(
            flow.flags,
            ["package_source_missing", "pinned_version_not_approved"]
        );
        assert!(report.flow_instances.is_none());
        assert!(fixture
            .store
            .flow_package("dark-wake", 4)
            .unwrap()
            .is_none());
        assert!(fixture.store.flow_instances(None).unwrap().is_empty());
    }

    #[test]
    fn a_flow_compiled_into_the_program_is_read_from_there_and_names_no_folder() {
        let fixture = Fixture::new();
        let mut bundle = fixture.bundle();
        bundle.capture.layers[0].tier = CatalogTier::Registry;
        bundle.capture.layers[0].root = CatalogLayerRoot::Embedded {
            role: "checkable".into(),
            persona_md: "",
        };
        let reference = &mut bundle.manifest.flows[0];
        reference.package = "remind-at".into();
        reference.version = 6;
        reference.winning_tier = CatalogTier::Registry;
        let flow = &check_flows(&bundle, &fixture.store, None).unwrap().flows[0];
        assert_eq!(flow.flows_root, None);
        assert_eq!(flow.package_directory, None);
        assert_eq!(flow.last_error, None);
        // Basal's own code hash for this version of the flow.
        assert_eq!(
            flow.source_code_hash.as_deref(),
            Some("2e1c36e3fdcd315c75f1abff7274876dc404dc1be22ea98e4fe739b5d804e774")
        );
        assert_eq!(flow.flags, ["pinned_version_not_approved"]);
    }

    #[test]
    fn package_state_reports_mismatch_reregistration_and_card_outcome_without_mutation() {
        let fixture = Fixture::new();
        fixture.register(4, false);
        fixture
            .store
            .set_pending_flow_package_error(
                "dark-wake",
                4,
                &fixture
                    .store
                    .flow_package("dark-wake", 4)
                    .unwrap()
                    .unwrap()
                    .code_hash,
                Some("package_get_mismatch"),
            )
            .unwrap();
        fixture
            .store
            .set_flow_package_registration_needed("dark-wake", 4, true)
            .unwrap();
        // Seed an already-recorded outcome; card settlement has its own tests.
        rusqlite::Connection::open(fixture.scratch.join("store.db"))
            .unwrap()
            .execute("UPDATE flow_package SET last_card_outcome='expired' WHERE package='dark-wake' AND version=4", [])
            .unwrap();
        let before = fixture.store.flow_package("dark-wake", 4).unwrap().unwrap();
        let flow = &fixture.observe(None).flows[0];
        assert_eq!(flow.approval_state, Some(PackageApprovalState::Pending));
        assert_eq!(flow.registration_state, "unregistered");
        assert!(flow.needs_registration);
        assert_eq!(flow.last_error.as_deref(), Some("package_get_mismatch"));
        assert_eq!(flow.last_card_outcome.as_deref(), Some("expired"));
        assert_eq!(flow.elicitation_id, None);
        assert_eq!(
            flow.flags,
            [
                "package_get_mismatch",
                "pending_reregistration",
                "pinned_version_not_approved"
            ]
        );
        assert_eq!(
            fixture.store.flow_package("dark-wake", 4).unwrap().unwrap(),
            before
        );
    }

    #[test]
    fn winning_project_source_conflict_does_not_change_shared_approval() {
        let fixture = Fixture::new();
        fixture.register(4, true);
        let before = fixture.store.flow_package("dark-wake", 4).unwrap().unwrap();
        fixture.source(4, "// different bytes\n");
        let flow = &fixture.observe(None).flows[0];
        assert_eq!(flow.registration_state, "unregistered");
        assert_eq!(flow.approval_state, Some(PackageApprovalState::Approved));
        assert_eq!(flow.last_error.as_deref(), Some("package_version_conflict"));
        assert_eq!(flow.flags, ["package_version_conflict"]);
        assert_eq!(
            fixture.store.flow_package("dark-wake", 4).unwrap().unwrap(),
            before
        );
    }

    #[test]
    fn instance_state_after_convergence_uses_durable_versions_not_staged_edits() {
        let fixture = Fixture::new();
        fixture.register(4, true);
        fixture.register(5, true);
        let agent = fixture.agent("converged");
        let row = fixture.instance(&agent, 4);
        let first = fixture
            .store
            .commit_flow_instance_marker(&row.flow_id, InstanceOp::Ensure { version: 4 }, 4)
            .unwrap();
        fixture
            .store
            .record_flow_instance_reply(&row.flow_id, first.generation, InstanceReply::Applied, 5)
            .unwrap();
        fixture.instance(&agent, 5);
        let second = fixture
            .store
            .commit_flow_instance_marker(&row.flow_id, InstanceOp::Ensure { version: 5 }, 6)
            .unwrap();
        fixture
            .store
            .record_flow_instance_reply(&row.flow_id, second.generation, InstanceReply::Applied, 7)
            .unwrap();
        fixture.persona(6); // Unflushed source edits must not rewrite the observed instance.
        fixture.source(6, "// script\n");
        let report = fixture.observe(Some(&agent));
        let instance = &report.flow_instances.unwrap()[0];
        assert_eq!(instance.flow_id, row.flow_id);
        assert_eq!(instance.agent_id, agent);
        assert_eq!(instance.declared_version, Some(5));
        assert_eq!(instance.effective_version, Some(5));
        assert_eq!(instance.confirmed_version, Some(5));
        assert_eq!(instance.admitted_versions, [4, 5]);
        assert_eq!(instance.generation, 2);
        assert_eq!(instance.marker, None);
        assert_eq!(instance.last_error, None);
        assert_eq!(instance.recorded_conflict, None);
        assert!(!instance.removed);
        assert_eq!(report.flows[0].version, 6);
        assert_eq!(report.flows[0].approved_versions, [4, 5]);
        assert_eq!(
            report.flows[0].flags,
            [
                "approved_version_differs_from_pinned",
                "pinned_version_not_approved"
            ]
        );
    }

    #[test]
    fn filtered_instances_include_markers_errors_conflicts_and_removal_tombstones() {
        let fixture = Fixture::new();
        fixture.register(4, true);
        fixture.register(5, true);
        let agent = fixture.agent("pending");
        let other = fixture.agent("other");
        fixture.instance(&other, 4);
        let row = fixture.instance(&agent, 4);
        // Nothing sets a pin any more, but an older store can still hold one.
        fixture
            .store
            .with_board_write_for_test(|conn| {
                conn.execute(
                    "UPDATE flow_instance SET pin_version=5 WHERE flow_id=?1",
                    [&row.flow_id],
                )
            })
            .unwrap();
        let marker = fixture
            .store
            .commit_flow_instance_marker(&row.flow_id, InstanceOp::Ensure { version: 5 }, 5)
            .unwrap();
        fixture
            .store
            .record_flow_instance_reply(
                &row.flow_id,
                marker.generation,
                InstanceReply::TransportError {
                    reason: "disconnected".into(),
                },
                6,
            )
            .unwrap();
        let report = fixture.observe(Some(&agent));
        let instances = report.flow_instances.unwrap();
        assert_eq!(instances.len(), 1);
        let instance = &instances[0];
        assert_eq!(instance.effective_version, Some(5));
        assert_eq!(instance.confirmed_version, None);
        assert_eq!(instance.marker, Some(marker));
        assert_eq!(instance.last_error.as_deref(), Some("disconnected"));
        assert_eq!(instance.admitted_versions, [5]);
        assert_eq!(
            report.flows[0].flags,
            ["approved_version_differs_from_pinned"]
        );
        fixture
            .store
            .upsert_flow_instance(
                "dark-wake",
                &agent,
                Some(4),
                Some("package_version_conflict:project"),
                7,
            )
            .unwrap();
        let remove = fixture
            .store
            .commit_flow_instance_marker(&row.flow_id, InstanceOp::Remove, 8)
            .unwrap();
        let before = fixture.store.flow_instance(&row.flow_id).unwrap().unwrap();
        let report = fixture.observe(Some(&agent));
        let instance = &report.flow_instances.unwrap()[0];
        assert!(instance.removed);
        assert_eq!(instance.removed_at_ms, Some(8));
        assert_eq!(instance.marker, Some(remove));
        assert_eq!(
            instance.recorded_conflict.as_deref(),
            Some("package_version_conflict:project")
        );
        assert!(instance.admitted_versions.is_empty());
        assert!(report.flows[0]
            .flags
            .contains(&"package_version_conflict".into()));
        assert_eq!(
            fixture.store.flow_instance(&row.flow_id).unwrap().unwrap(),
            before
        );
        fixture
            .store
            .set_flow_package_approval("dark-wake", 5, PackageApprovalState::Revoked, 9)
            .unwrap();
        assert_eq!(
            fixture.observe(Some(&agent)).flow_instances.unwrap()[0].effective_version,
            Some(4)
        );
    }

    #[test]
    fn enrichment_adds_flow_fields_without_changing_validation_and_leaves_errors_alone() {
        let fixture = Fixture::new();
        let agent = fixture.agent("wire");
        fixture.instance(&agent, 4);
        let mut reply = json!({"ok":true,"all_valid":true,"diagnostics":[],"roles":[{
            "role":"checkable","persona_kind":"agent","agent_id":agent,"status":"valid","diagnostics":[]
        }, {"role":"plain-role","persona_kind":"role","status":"valid"}]});
        enrich_check_reply(
            &fixture.store,
            Some(Path::new("/not-the-agents-project")),
            None,
            &json!({"selector":format!("agent:{agent}")}),
            &mut reply,
        )
        .unwrap();
        assert_eq!(reply["ok"], true);
        assert_eq!(reply["all_valid"], true);
        assert_eq!(reply["diagnostics"], json!([]));
        assert_eq!(reply["roles"][0]["status"], "valid");
        assert_eq!(
            reply["roles"][0]["flows"][0]["flags"],
            json!(["package_source_missing", "pinned_version_not_approved"])
        );
        assert_eq!(reply["roles"][0]["flow_instances"][0]["agent_id"], agent);
        assert!(reply["roles"][1].get("flows").is_none());
        let mut error = json!({"error":{"code":"persona_unauthorized"}});
        let before = error.clone();
        enrich_check_reply(
            &fixture.store,
            None,
            None,
            &json!({"bad":"selector"}),
            &mut error,
        )
        .unwrap();
        assert_eq!(error, before);
    }

    fn write_composed_pin(fixture: &Fixture, scope_root: &Path) {
        let registry = fixture
            .folders()
            .data_home
            .join(prefrontal_core::DATA_DIRECTORY)
            .join("personas/registry/checkable");
        std::fs::create_dir_all(&registry).unwrap();
        std::fs::rename(
            fixture
                .scratch
                .join(".cortexkit/personas/checkable/PERSONA.md"),
            registry.join("PERSONA.md"),
        )
        .unwrap();
        let persona_root = scope_root.join("personas/checkable");
        std::fs::create_dir_all(&persona_root).unwrap();
        std::fs::write(
            persona_root.join("PERSONA.md"),
            "---\nflows: [{package: dark-wake, version: 5}]\n---\n",
        )
        .unwrap();
    }

    fn assert_composed_flow_root(fixture: &Fixture, scope_root: &Path, tier: &str) {
        write_composed_pin(fixture, scope_root);
        let flows_root = scope_root.join("flows");
        fixture.register_in(&flows_root, 5, true);
        let bundle = fixture.bundle();
        assert_eq!(bundle.capture.layers.len(), 2);
        let flow = &check_flows(&bundle, &fixture.store, None).unwrap().flows[0];
        assert_eq!(flow.version, 5);
        assert_eq!(flow.winning_tier, tier);
        assert_eq!(flow.flows_root, Some(flows_root));
        assert_eq!(flow.registration_state, "registered");
        assert_eq!(flow.source_code_hash, flow.code_hash);
        assert!(flow.flags.is_empty());
    }

    #[test]
    fn composed_winning_layer_selects_project_flows_root() {
        let fixture = Fixture::new();
        assert_composed_flow_root(&fixture, &fixture.scratch.join(".cortexkit"), "project");
    }

    #[test]
    fn composed_winning_layer_selects_workspace_flows_root() {
        let mut fixture = Fixture::new();
        fixture.inputs.workspace_id = Some("ws-check".into());
        let workspace = fixture.folders().settings.join("workspaces/ws-check");
        assert_composed_flow_root(&fixture, &workspace, "workspace");
    }

    #[test]
    fn composed_winning_layer_selects_global_flows_root() {
        let fixture = Fixture::new();
        let global = fixture.folders().settings.clone();
        assert_composed_flow_root(&fixture, &global, "global");
    }

    #[test]
    fn no_flows_root_and_empty_personas_are_observations_not_requirements() {
        let mut fixture = Fixture::new();
        fixture.inputs.agent_id = Some("check-agent".into());
        let agent = fixture.folders().settings.join("agents/check-agent");
        write_composed_pin(&fixture, &agent);
        let mut bundle = fixture.bundle();
        let report = check_flows(&bundle, &fixture.store, None).unwrap();
        assert_eq!(report.flows[0].winning_tier, "agent");
        assert_eq!(report.flows[0].flows_root, None);
        assert_eq!(report.flows[0].last_error.as_deref(), Some("no_flows_root"));
        bundle.manifest.flows.clear();
        let report = check_flows(&bundle, &fixture.store, None).unwrap();
        assert!(report.flows.is_empty());
        assert!(report.flow_instances.is_none());
    }
}
