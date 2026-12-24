//! Agent-local reads and overrides of persona flows.
//! Runtime wiring supplies the route-bound actor and the shared reconciler;
//! request fields never establish the caller's authority.

use std::collections::BTreeSet;
use std::sync::Arc;

use prefrontal_core_store::agent_registry::AgentRow;
use prefrontal_core_store::catalog_flow::mapped_id;
use prefrontal_core_store::flow_instance::{instance_flow_id, InstanceOverride};
use prefrontal_core_store::{AlfonsoCoreStore, CoreStoreError};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};
use subc_protocol::ErrorBody;

use crate::flow_reconcile::{self, FlowReconciler};
use crate::persona::authz::{classify_subject, PersonaSubject};
use crate::persona::wire::AuthenticatedActor;

mod list;
pub use list::{confirmed_binding, is_bare_template, PersonaFlowCopy};

pub const OP_LIST: &str = "persona.flows.list";
pub const OP_OVERRIDE: &str = "persona.flows.override";
pub const OPERATIONS: [(&str, ManagementOperationKind); 2] = [
    (OP_LIST, ManagementOperationKind::Query),
    (OP_OVERRIDE, ManagementOperationKind::Mutate),
];

pub fn handles(method: &str) -> bool {
    OPERATIONS.iter().any(|(name, _)| *name == method)
}

pub fn operations() -> Vec<ManagementOperation> {
    OPERATIONS
        .iter()
        .map(|(name, kind)| ManagementOperation {
            name: (*name).into(),
            kind: kind.clone(),
            description: None,
        })
        .collect()
}

/// The flows of the persona a Fonso is configured with.
#[derive(Default)]
pub struct ConfiguredFlows {
    pub mandatory: BTreeSet<String>,
    pub catalog: Vec<CatalogFlow>,
}

/// One flow package that the configured persona lists by its Catalog name,
/// with the switches `agent.configuration` offers for it. The person's saved
/// choice and Automations' last answer decide it; it has no flow instance row.
pub struct CatalogFlow {
    pub package: String,
    /// The version active on this computer, while the package is installed.
    pub package_version: Option<String>,
    /// The persona, the person's choice or an ability wants a copy to run.
    pub wanted: bool,
    pub can_turn_on: bool,
    pub can_turn_off: bool,
    pub flow_ids: Vec<String>,
    /// Automations' last answer about the copy.
    pub answer: Option<String>,
    pub error: Option<String>,
    pub template: bool,
}

/// An override of a Catalog flow. `agent.configure` holds that choice, so the
/// caller makes the change there instead of in a flow instance row.
#[derive(Debug)]
pub struct CatalogFlowOverride {
    pub agent_id: String,
    /// The package as the request named it, for the reply.
    pub requested: String,
    pub package: String,
    pub mandatory: bool,
    pub value: InstanceOverride,
}

impl CatalogFlowOverride {
    /// The reply of an override whose change `agent.configure` has stored.
    pub fn reply(&self) -> Value {
        let mapped = mapped_id(&self.package).unwrap_or_else(|| self.package.clone());
        let action = if matches!(self.value, InstanceOverride::Disabled) {
            "remove"
        } else {
            "ensure"
        };
        json!({
            "agent": self.agent_id,
            "package": self.requested,
            "flow_id": instance_flow_id(&mapped, &self.agent_id),
            "flows": [{"action": action, "package": self.requested, "reason": null, "state": "queued"}],
        })
    }
}

#[derive(Debug)]
pub enum Served {
    Reply(Value),
    CatalogOverride(CatalogFlowOverride),
}

pub fn flow_mandatory() -> ErrorBody {
    ErrorBody::new(
        "flow_mandatory",
        "This flow is mandatory for this Fonso's persona, so it can't be turned off. Nothing was changed.",
    )
}

fn invalid(message: impl Into<String>) -> ErrorBody {
    ErrorBody::new("invalid_request", message)
}

fn store_error(error: CoreStoreError) -> ErrorBody {
    // Store refusals originate inside the mutation transaction, including the
    // approval recheck for a pin. Preserve those codes instead of turning a
    // raced revocation into an infrastructure error.
    let message = error.to_string();
    let code = [
        "pin_version_not_approved",
        "flow_instance_unknown",
        "package_unknown",
    ]
    .into_iter()
    .find(|code| message.contains(code))
    .unwrap_or("persona_flows_store_failed");
    ErrorBody::new(code, message)
}

pub enum Caller<'a> {
    AttestedOperator,
    Session(Option<&'a AuthenticatedActor>),
}

enum TargetAuthority {
    Operator,
    Owner(String),
}

fn subject(store: &AlfonsoCoreStore, caller: Caller<'_>) -> Result<TargetAuthority, ErrorBody> {
    // A caller without a session gets the same refusal as one whose session
    // belongs to no Fonso.
    let subject = match caller {
        Caller::AttestedOperator => return Ok(TargetAuthority::Operator),
        Caller::Session(actor) => actor
            .map(|actor| classify_subject(actor, store))
            .transpose()
            .map_err(|e| ErrorBody::new(e.code, e.message))?,
    };
    match subject {
        Some(PersonaSubject::Operator { .. }) => Ok(TargetAuthority::Operator),
        Some(PersonaSubject::AgentSelf { agent_id }) => Ok(TargetAuthority::Owner(agent_id)),
        _ => Err(ErrorBody::new(
            "unauthorized",
            "an operator or owning agent is required",
        )),
    }
}

fn resolve_agent(
    store: &AlfonsoCoreStore,
    caller: TargetAuthority,
    reference: &str,
) -> Result<AgentRow, ErrorBody> {
    let get_row = |id: &str| {
        store
            .get_agent_row(id)
            .map_err(|e| ErrorBody::new("persona_flows_store_failed", e.to_string()))
    };
    let unknown = || ErrorBody::new("agent_unknown", "agent must resolve to one agent");
    // Stable ids also address terminal agents; display names address live agents only.
    let agent = match get_row(reference)? {
        Some(row) => row,
        None => {
            let id = store
                .flow_install_resolve_agent(reference)
                .map_err(|_| unknown())?;
            get_row(&id)?.ok_or_else(unknown)?
        }
    };
    if let TargetAuthority::Owner(agent_id) = caller {
        if agent_id != agent.agent_id {
            return Err(ErrorBody::new(
                "instance_override_not_owner",
                "agents may change only their own instances",
            ));
        }
    }
    Ok(agent)
}

fn validate_package(package: &str) -> Result<(), ErrorBody> {
    if mapped_id(package).is_some() {
        return Ok(());
    }
    if package.is_empty()
        || package.len() > 46
        || !package
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(invalid(
            "package must use the flow-id alphabet and be at most 46 bytes",
        ));
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OverrideRequest {
    agent: String,
    package: String,
    pin_version: Option<i64>,
    disabled: Option<bool>,
    clear: Option<bool>,
}

impl OverrideRequest {
    fn decode(params: Value) -> Result<(Self, InstanceOverride), ErrorBody> {
        let count = ["pin_version", "disabled", "clear"]
            .into_iter()
            .filter(|key| params.get(*key).is_some())
            .count();
        let request: Self = serde_json::from_value(params).map_err(|e| invalid(e.to_string()))?;
        if count != 1 {
            return Err(invalid(
                "supply exactly one of pin_version, disabled, clear",
            ));
        }
        let value = match (request.pin_version, request.disabled, request.clear) {
            (Some(version), None, None) if version > 0 => InstanceOverride::PinVersion(version),
            (None, Some(true), None) => InstanceOverride::Disabled,
            (None, None, Some(true)) => InstanceOverride::Clear,
            _ => {
                return Err(invalid(
                    "pin_version must be positive; disabled and clear must be true",
                ))
            }
        };
        validate_package(&request.package)?;
        Ok((request, value))
    }
}

/// Change an existing instance. Agent names resolve to stable ids before the
/// ownership comparison, so a display name cannot bypass or defeat ownership.
/// This reply reports queued work; persona.flows.list reads the resulting state.
fn override_instance<'a>(
    store: &AlfonsoCoreStore,
    require_reconciler: impl FnOnce() -> Result<&'a Arc<FlowReconciler>, ErrorBody>,
    configured_flows: impl FnOnce(&AgentRow) -> Result<ConfiguredFlows, ErrorBody>,
    caller: Caller<'_>,
    params: Value,
    now: i64,
) -> Result<Served, ErrorBody> {
    let caller = subject(store, caller)?;
    let (request, value) = OverrideRequest::decode(params)?;
    let agent = resolve_agent(store, caller, &request.agent)?;
    let configured = configured_flows(&agent);
    let catalog = if mapped_id(&request.package).is_some() {
        Some(request.package.clone())
    } else {
        // A list row also names a Catalog flow by the id Automations knows it
        // under. A row written for that id would change nothing.
        configured.as_ref().ok().and_then(|flows| {
            flows
                .catalog
                .iter()
                .find(|flow| mapped_id(&flow.package).as_deref() == Some(&request.package))
                .map(|flow| flow.package.clone())
        })
    };
    if let Some(package) = catalog {
        return Ok(Served::CatalogOverride(CatalogFlowOverride {
            mandatory: configured.is_ok_and(|flows| flows.mandatory.contains(&package)),
            agent_id: agent.agent_id,
            requested: request.package,
            package,
            value,
        }));
    }
    if matches!(value, InstanceOverride::Disabled)
        && configured?.mandatory.contains(&request.package)
    {
        return Err(flow_mandatory());
    }
    let reconciler = require_reconciler()?;
    let agent = agent.agent_id;
    let flow_id = instance_flow_id(&request.package, &agent);
    store
        .set_flow_instance_override(&flow_id, value, now)
        .map_err(store_error)?;
    let flows = flow_reconcile::override_changed(reconciler, &agent)?;
    Ok(Served::Reply(
        json!({"agent":agent,"package":request.package,"flow_id":flow_id,"flows":flows}),
    ))
}

pub fn dispatch<'a>(
    store: &AlfonsoCoreStore,
    require_reconciler: impl FnOnce() -> Result<&'a Arc<FlowReconciler>, ErrorBody>,
    configured_flows: impl FnOnce(&AgentRow) -> Result<ConfiguredFlows, ErrorBody>,
    caller: Caller<'_>,
    method: &str,
    params: Value,
    now: i64,
) -> Result<Served, ErrorBody> {
    match method {
        OP_LIST => list::list(store, configured_flows, caller, params, now).map(Served::Reply),
        OP_OVERRIDE => override_instance(
            store,
            require_reconciler,
            configured_flows,
            caller,
            params,
            now,
        ),
        _ => Err(ErrorBody::new("unknown_operation", method)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::basal_core_client::stand_in::{Basal, Dialer};
    use crate::basal_core_client::BasalCoreClient;
    use crate::flow_reconcile::PackageCardTrigger;
    use crate::persona::revision::SourceRevisionPayload;
    use prefrontal_core_store::agent_registry::{
        AgentResidence, AgentRole, CreateAgentRow, ResidenceHarness, ResidenceState,
    };
    use prefrontal_core_store::flow_instance::FlowInstanceRow;
    use prefrontal_core_store::flow_package::PackageApprovalState;
    use prefrontal_core_store::{
        dev_descriptor, open_migrated_for_tests, PersonaActivationInput, PersonaLedgerScope,
        PersonaPointerWrite, PersonaRevisionWrite, ScratchDir,
    };
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    fn now() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
    }

    fn reply(served: Served) -> Value {
        match served {
            Served::Reply(reply) => reply,
            Served::CatalogOverride(change) => panic!("not a plain flow: {change:?}"),
        }
    }

    struct Fixture {
        store: Arc<AlfonsoCoreStore>,
        r: Arc<FlowReconciler>,
        basal: Arc<Basal>,
        scratch: ScratchDir,
    }

    impl Fixture {
        fn new() -> Self {
            let scratch = ScratchDir::new("persona-flows-ops");
            let store = Arc::new(
                open_migrated_for_tests(&dev_descriptor(
                    "persona-flows-ops",
                    scratch.join("store.db").to_string_lossy(),
                ))
                .unwrap(),
            );
            store
                .seed_board_boot_agent_for_tests("agent_operator", "operator", AgentRole::Head)
                .unwrap();
            let basal = Arc::new(Basal::default());
            let client = Arc::new(BasalCoreClient::new(Arc::new(Dialer(basal.clone()))));
            let r = FlowReconciler::new(
                store.clone(),
                client,
                Arc::new(crate::flow_reconcile::FixedFlowCatalog::basal_approvals()),
            );
            for version in 1..=2 {
                let root = scratch.join(format!(".cortexkit/flows/dark-wake/{version}"));
                std::fs::create_dir_all(&root).unwrap();
                std::fs::write(root.join("script.js"), "// package script bytes\n").unwrap();
                let module = if version == 1 { "broca" } else { "cerebellum" };
                std::fs::write(
                    root.join("manifest.json"),
                    json!({
                        "format":1,"id":"dark-wake","version":version,
                        "purpose":"Nudge this agent", "trigger":{"schedule":{"interval":"15m"}},
                        "sinks":[{"agent":"$self","digest_max":"wake"}],"status":["$self"],
                        "ops":[{"module":module,"op":"inspect"}]
                    })
                    .to_string(),
                )
                .unwrap();
            }
            Self {
                store,
                r,
                basal,
                scratch,
            }
        }

        fn agent(&self, name: &str, version: i64) -> String {
            let binding = self.store.ensure_local_machine_binding().unwrap();
            let row = self.store.claim_for_create(&CreateAgentRow {
                name:name.into(), tag:"head".into(), role:AgentRole::Head,
                project_id:Some(format!("pj-{name}")), workspace_id:None, persona_ref:None,
                residence:AgentResidence {
                    machine_id:binding.machine_id, harness:ResidenceHarness::Pi,
                    address_json:json!({"v":1,"route":"pi_plugin","session":name,"registration_id":format!("reg-{name}"),
                        "project_root":std::fs::canonicalize(self.scratch.path()).unwrap(),"project_id":format!("pj-{name}"),
                        "connection_epoch":1,"generation":1}).to_string(),
                    epoch:1, state:ResidenceState::Live,
                }, created_at_ms:now(),
            }, Some("ws-persona-flows")).unwrap();
            self.basal.agent(&row.agent_id);
            self.activate(&row.agent_id, version);
            row.agent_id
        }

        fn make_managed(&self, session: &str) {
            // A managed Head has persona material but cannot act as the operator.
            self.store.with_board_write_for_test(|conn| conn.execute(
                "INSERT INTO manager_task(background_task_id,session_id,status_snapshot,time_created,time_updated)
                 VALUES ('bg_persona_flow', ?1, 'running', 1, 1)", [session],
            )).unwrap();
        }

        fn activate(&self, agent: &str, version: i64) {
            self.activate_flows(
                agent,
                json!([{"package":"dark-wake","version":version,"winning_tier":"project","need":"optional"}]),
            );
        }

        fn activate_flows(&self, agent: &str, flows: Value) {
            let target = self
                .store
                .expand_persona_targets(&PersonaLedgerScope::Global)
                .unwrap()
                .into_iter()
                .find(|t| t.agent_id.as_deref() == Some(agent))
                .unwrap();
            let payload = SourceRevisionPayload {
                schema: "persona-source-revision/v1".into(),
                role: target.role.clone(),
                layers: Vec::new(),
                manifest: json!({"id":"sample-persona", "flows":flows}),
                extends: Vec::new(),
                skills: Vec::new(),
                catalog_pin: None,
            };
            let hash = payload.source_revision_hash();
            self.store
                .commit_persona_activation(&PersonaActivationInput {
                    actor_subject: "operator".into(),
                    actor_id: "operator".into(),
                    selector: target.target.clone(),
                    reason: "activate flow reference".into(),
                    created_at: now(),
                    changes: vec![PersonaPointerWrite {
                        target: target.target,
                        role: target.role.clone(),
                        source_revision_hash: hash.clone(),
                    }],
                    expected_active: None,
                    revisions: vec![PersonaRevisionWrite {
                        source_revision_hash: hash,
                        role: target.role,
                        payload_json: payload.canonical_json(),
                        template_bundle_json: "{}".into(),
                        created_at: now(),
                    }],
                    renders: Vec::new(),
                    fail_after_pointer_writes: None,
                })
                .unwrap();
        }

        fn row(&self, agent: &str) -> FlowInstanceRow {
            self.store
                .flow_instance(&instance_flow_id("dark-wake", agent))
                .unwrap()
                .unwrap()
        }

        fn call(
            &self,
            session: Option<&str>,
            method: &str,
            params: Value,
        ) -> Result<Value, ErrorBody> {
            let actor = AuthenticatedActor::from_route_session(session);
            dispatch(
                &self.store,
                || Ok(&self.r),
                |agent| {
                    let Some(hash) = self
                        .store
                        .active_persona_revision(&format!("agent:{}", agent.agent_id))
                        .unwrap()
                    else {
                        return Ok(ConfiguredFlows::default());
                    };
                    let revision = self.store.persona_revision(&hash).unwrap().unwrap();
                    let payload: SourceRevisionPayload =
                        serde_json::from_str(&revision.payload_json).unwrap();
                    let flows: Vec<crate::persona::manifest::CatalogFlowRef> =
                        serde_json::from_value(
                            payload
                                .manifest
                                .get("flows")
                                .cloned()
                                .unwrap_or_else(|| json!([])),
                        )
                        .unwrap();
                    Ok(ConfiguredFlows {
                        mandatory: flows
                            .into_iter()
                            .filter(|flow| {
                                flow.need == crate::persona::manifest::PersonaNeed::Mandatory
                            })
                            .map(|flow| flow.package)
                            .collect(),
                        catalog: Vec::new(),
                    })
                },
                Caller::Session(actor.as_ref()),
                method,
                params,
                now(),
            )
            .map(reply)
        }

        fn override_as(
            &self,
            session: &str,
            agent: &str,
            action: Value,
        ) -> Result<Value, ErrorBody> {
            let mut params = json!({"agent":agent,"package":"dark-wake"});
            params
                .as_object_mut()
                .unwrap()
                .extend(action.as_object().unwrap().clone());
            self.call(Some(session), OP_OVERRIDE, params)
        }

        async fn idle(&self) {
            tokio::time::timeout(Duration::from_secs(10), async {
                while Arc::strong_count(&self.r) > 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("reconciliation did not complete");
        }

        async fn flush(&self, agent: &str) {
            self.r
                .queue_agent(agent, PackageCardTrigger::Flush)
                .unwrap();
            self.idle().await;
        }

        fn approve(&self, version: i64) {
            // Seed stored approval for the override's pin check.
            self.store
                .set_flow_package_approval(
                    "dark-wake",
                    version,
                    PackageApprovalState::Approved,
                    now(),
                )
                .unwrap();
            flow_reconcile::approval_changed(&self.r, "dark-wake", version).unwrap();
        }

        async fn installed(&self, agent: &str, version: i64) {
            self.flush(agent).await;
            self.approve(version);
            self.idle().await;
            assert_eq!(self.row(agent).confirmed_version, Some(version));
        }

        fn calls(&self, method: &str) -> Vec<Value> {
            self.basal
                .sends
                .lock()
                .unwrap()
                .iter()
                .filter(|v| v["method"] == method)
                .cloned()
                .collect()
        }

        fn status(&self, agent: &str, version: i64) -> String {
            let id = instance_flow_id("dark-wake", agent);
            let row = self.store.flow_instance(&id).unwrap().unwrap();
            if row.admitted_versions.contains(&version)
                && !row.disabled
                && row.removed_at_ms.is_none()
            {
                "active".into()
            } else {
                "revoked".into()
            }
        }
    }

    #[test]
    fn operations_expose_list_as_query_and_override_as_mutation() {
        let ops = operations();
        assert_eq!(ops.len(), 2);
        for (name, kind) in [
            (OP_LIST, ManagementOperationKind::Query),
            (OP_OVERRIDE, ManagementOperationKind::Mutate),
        ] {
            assert_eq!(ops.iter().find(|op| op.name == name).unwrap().kind, kind);
            assert!(handles(name));
        }
        assert!(!handles("flow.revoke"));
    }

    #[tokio::test]
    async fn list_reports_current_declarations_without_creating_rows() {
        let f = Fixture::new();
        let a = f.agent("alpha", 1);
        let list = || {
            f.call(Some("operator"), OP_LIST, json!({"agent":"alpha"}))
                .unwrap()
        };
        let revision = f
            .store
            .active_persona_revision(&format!("agent:{a}"))
            .unwrap()
            .unwrap();
        // A tombstone that is not part of this persona must not appear.
        f.store
            .upsert_flow_instance("retired", &a, None, None, now())
            .unwrap();
        let before = f.store.flow_instances(Some(&a)).unwrap();
        assert_eq!(
            list(),
            json!({
                "agent_id": a,
                "persona": {"id":"sample-persona", "sha256":revision},
                "flows": [{"package":"dark-wake", "declared_version":1, "kind":"instance",
                           "off":false, "pinned_version":null, "state":"pending", "reason":"unregistered",
                           "need":"optional", "can_turn_on":false, "can_turn_off":false, "flow_ids":[]}]
            })
        );
        assert_eq!(f.store.flow_instances(Some(&a)).unwrap(), before);

        f.installed(&a, 1).await;
        assert_eq!(list()["flows"][0]["state"], "on");
        assert_eq!(list()["flows"][0]["can_turn_off"], true);
        let id = instance_flow_id("dark-wake", &a);
        assert_eq!(list()["flows"][0]["flow_ids"], json!([id]));
        f.store
            .upsert_flow_instance(
                "dark-wake",
                &a,
                Some(1),
                Some("package_version_conflict:project"),
                now(),
            )
            .unwrap();
        let conflict = list();
        assert_eq!(conflict["flows"][0]["state"], "error");
        assert_eq!(conflict["flows"][0]["flow_ids"], json!([id]));
        assert_eq!(
            conflict["flows"][0]["reason"],
            "package_version_conflict:project"
        );
    }

    #[test]
    fn list_uses_the_same_agent_admission_as_override() {
        let f = Fixture::new();
        let a = f.agent("alpha", 1);
        f.make_managed("alpha");
        let b = f.agent("beta", 1);
        for target in [&a, "alpha"] {
            assert_eq!(
                f.call(Some("alpha"), OP_LIST, json!({"agent":target}))
                    .unwrap()["agent_id"],
                a
            );
        }
        for target in [&b, "beta"] {
            assert_eq!(
                f.call(Some("alpha"), OP_LIST, json!({"agent":target}))
                    .unwrap_err()
                    .code,
                "instance_override_not_owner"
            );
        }
        assert_eq!(
            f.call(Some("foreign"), OP_LIST, json!({"agent":a}))
                .unwrap_err()
                .code,
            "unauthorized"
        );
        assert_eq!(
            f.call(Some("operator"), OP_LIST, json!({"agent":"agent_operator"}))
                .unwrap(),
            json!({"agent_id":"agent_operator", "persona":null, "flows":[]})
        );
    }

    #[test]
    fn list_distinguishes_template_registration_from_a_bound_instance() {
        use prefrontal_core_store::persona_flow_binding::PersonaFlowBinding;

        let f = Fixture::new();
        let a = f.agent("alpha", 1);
        f.activate_flows(
            &a,
            json!([
                {"package":"bare-template","version":1,"winning_tier":"project"},
                {"package":"a-bound","version":1,"winning_tier":"project",
                 "instance":{"params":{"project_id":"$project_id"}}},
                {"package":"c-bound","version":1,"winning_tier":"project",
                 "instance":{"params":{"project_id":"$project_id"}}}
            ]),
        );
        f.store
            .register_flow_package(
                "bare-template",
                1,
                &"a".repeat(64),
                &json!({
                    "id":"bare-template", "version":1,"params":{"project_id":{"type":"string"}}
                })
                .to_string(),
                now(),
            )
            .unwrap();
        f.store
            .set_flow_package_approval("bare-template", 1, PackageApprovalState::Approved, now())
            .unwrap();
        let list = || {
            f.call(Some("operator"), OP_LIST, json!({"agent":a}))
                .unwrap()["flows"]
                .clone()
        };
        assert_eq!(list()[0]["state"], "pending");
        assert_eq!(list()[0]["flow_ids"], json!([]));
        let settle = |binding: &PersonaFlowBinding| {
            f.store
                .settle_persona_flow_binding(&a, binding, now())
                .unwrap();
        };
        let mut binding = PersonaFlowBinding {
            package: "a-bound".into(),
            version: 1,
            project_id: "pj-alpha".into(),
            params: [("project_id".into(), json!("pj-alpha"))].into(),
            flow_id: "synthetic-unowned".into(),
            expires_at_ms: i64::MAX,
            owned: false,
        };
        settle(&binding);
        assert_eq!(list()[0]["state"], "on");
        assert_eq!(list()[0]["flow_ids"], json!([]));

        binding.flow_id = "synthetic-bound".into();
        binding.owned = true;
        binding.expires_at_ms = 1;
        settle(&binding);
        assert_eq!(list()[0]["flow_ids"], json!([]));
        binding.expires_at_ms = i64::MAX;
        binding
            .params
            .insert("project_id".into(), json!("pj-other"));
        settle(&binding);
        assert_eq!(list()[0]["flow_ids"], json!([]));
        binding
            .params
            .insert("project_id".into(), json!("pj-alpha"));
        settle(&binding);
        f.store
            .record_persona_flow_binding_refusal(&a, "c-bound", 1, "param_invalid")
            .unwrap();
        assert_eq!(
            list(),
            json!([
                {"package":"a-bound","need":"mandatory","declared_version":1,"kind":"instance","off":false,
                 "pinned_version":null,"state":"on","reason":null,"can_turn_on":false,"can_turn_off":false,
                 "flow_ids":["synthetic-bound"]},
                {"package":"bare-template","need":"mandatory","declared_version":1,"kind":"template","off":false,
                 "pinned_version":null,"state":"on","reason":null,"can_turn_on":false,"can_turn_off":false},
                {"package":"c-bound","need":"mandatory","declared_version":1,"kind":"instance","off":false,
                 "pinned_version":null,"state":"error","reason":"param_invalid","can_turn_on":false,"can_turn_off":false,
                 "flow_ids":[]}
            ])
        );
        f.store
            .set_flow_package_registration_needed("bare-template", 1, true)
            .unwrap();
        assert_eq!(list()[1]["state"], "error");
        assert_eq!(list()[1]["reason"], "package_needs_registration");
        f.store
            .record_persona_flow_binding_refusal(&a, "a-bound", 1, "param_invalid")
            .unwrap();
        assert_eq!(list()[0]["state"], "error");
        assert_eq!(list()[0]["flow_ids"], json!(["synthetic-bound"]));
    }

    #[test]
    fn list_recognizes_an_embedded_template_before_registration() {
        let f = Fixture::new();
        let a = f.agent("alpha", 1);
        f.activate_flows(
            &a,
            json!([
                {"package":"watch-file", "version":4, "winning_tier":"registry"}
            ]),
        );
        assert_eq!(
            f.call(Some("operator"), OP_LIST, json!({"agent":a}))
                .unwrap()["flows"],
            json!([
                {"package":"watch-file","need":"mandatory","declared_version":4,"kind":"template","off":false,
                 "pinned_version":null,"state":"error","reason":"unregistered","can_turn_on":false,"can_turn_off":false}
            ])
        );
    }

    #[tokio::test]
    async fn list_can_turn_off_mirrors_disable_override() {
        use prefrontal_core_store::flow_instance::{instance_flow_id, InstanceOp, InstanceReply};
        use prefrontal_core_store::persona_flow_binding::PersonaFlowBinding;

        let f = Fixture::new();
        let a = f.agent("alpha", 1);
        f.activate_flows(
            &a,
            json!([
                {"package":"dark-wake","version":1,"winning_tier":"project","need":"optional"},
                {"package":"bare-template","version":1,"winning_tier":"project","need":"optional"},
                {"package":"a-bound","version":1,"winning_tier":"project","need":"optional",
                 "instance":{"params":{"project_id":"$project_id"}}}
            ]),
        );
        // Register the packages without running reconciliation, so the bare
        // template and the bound instance never gain a per-agent instance row.
        // A flush would upsert and then retire a template row here, which
        // production skips, so seed the confirmed instance row directly.
        f.store
            .register_flow_package(
                "dark-wake",
                1,
                &"a".repeat(64),
                &json!({"format":1,"id":"dark-wake","version":1}).to_string(),
                now(),
            )
            .unwrap();
        f.store
            .upsert_flow_instance("dark-wake", &a, Some(1), None, now())
            .unwrap();
        f.store
            .register_flow_package(
                "bare-template",
                1,
                &"a".repeat(64),
                &json!({
                    "id":"bare-template", "version":1,"params":{"project_id":{"type":"string"}}
                })
                .to_string(),
                now(),
            )
            .unwrap();
        f.store
            .set_flow_package_approval("bare-template", 1, PackageApprovalState::Approved, now())
            .unwrap();
        f.store
            .set_flow_package_approval("dark-wake", 1, PackageApprovalState::Approved, now())
            .unwrap();
        let dark_id = instance_flow_id("dark-wake", &a);
        let marker = f
            .store
            .commit_flow_instance_marker(&dark_id, InstanceOp::Ensure { version: 1 }, now())
            .unwrap();
        f.store
            .record_flow_instance_reply(&dark_id, marker.generation, InstanceReply::Applied, now())
            .unwrap();
        f.store
            .settle_persona_flow_binding(
                &a,
                &PersonaFlowBinding {
                    package: "a-bound".into(),
                    version: 1,
                    project_id: "pj-alpha".into(),
                    params: [("project_id".into(), json!("pj-alpha"))].into(),
                    flow_id: "synthetic-bound".into(),
                    expires_at_ms: i64::MAX,
                    owned: false,
                },
                now(),
            )
            .unwrap();
        let flows = f
            .call(Some("operator"), OP_LIST, json!({"agent":a}))
            .unwrap()["flows"]
            .clone();
        assert_eq!(flows.as_array().unwrap().len(), 3);
        // Rows sort by package: the bound explicit-`instance` template, the
        // bare template, then the per-agent instance the override accepts.
        assert_eq!(flows[0]["package"], "a-bound");
        assert_eq!(flows[0]["kind"], "instance");
        assert_eq!(flows[0]["can_turn_off"], false);
        assert_eq!(flows[1]["package"], "bare-template");
        assert_eq!(flows[1]["kind"], "template");
        assert_eq!(flows[1]["can_turn_off"], false);
        assert_eq!(flows[2]["package"], "dark-wake");
        assert_eq!(flows[2]["kind"], "instance");
        assert_eq!(flows[2]["can_turn_off"], true);

        // The reply must agree with the real override, not a copy of its rule.
        for flow in flows.as_array().unwrap() {
            let package = flow["package"].as_str().unwrap();
            let can_turn_off = flow["can_turn_off"].as_bool().unwrap();
            let result = f.call(
                Some("operator"),
                OP_OVERRIDE,
                json!({"agent":a,"package":package,"disabled":true}),
            );
            assert_eq!(result.is_ok(), can_turn_off, "{package}");
            if !can_turn_off {
                assert_eq!(
                    result.unwrap_err().code,
                    "flow_instance_unknown",
                    "{package}"
                );
            }
        }
        f.idle().await;

        // A second disable is accepted as a no-op rewrite, but an off row
        // offers only turning on.
        let again = f
            .call(Some("operator"), OP_LIST, json!({"agent":a}))
            .unwrap()["flows"]
            .clone();
        let dark = again
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["package"] == "dark-wake")
            .unwrap();
        assert_eq!(dark["off"], true);
        assert_eq!(dark["can_turn_on"], true);
        assert_eq!(dark["can_turn_off"], false);
        f.call(
            Some("operator"),
            OP_OVERRIDE,
            json!({"agent":a,"package":"dark-wake","disabled":true}),
        )
        .unwrap();
    }

    #[tokio::test]
    async fn cross_agent_override_is_refused_but_owner_names_and_operator_are_allowed() {
        let f = Fixture::new();
        let a = f.agent("alpha", 1);
        f.make_managed("alpha");
        let b = f.agent("beta", 1);
        f.installed(&a, 1).await;
        f.flush(&b).await;
        let before = f.row(&b);
        for target in [&b, "beta"] {
            assert_eq!(
                f.override_as("alpha", target, json!({"disabled":true}))
                    .unwrap_err()
                    .code,
                "instance_override_not_owner"
            );
        }
        assert_eq!(f.row(&b), before);
        assert!(f.calls("flow.instance.remove").is_empty());
        for session in [None, Some("foreign")] {
            assert_eq!(
                f.call(
                    session,
                    OP_OVERRIDE,
                    json!({"agent":a,"package":"dark-wake","disabled":true})
                )
                .unwrap_err()
                .code,
                "unauthorized"
            );
        }
        f.override_as("alpha", "alpha", json!({"disabled":true}))
            .unwrap();
        f.idle().await;
        assert!(f.row(&a).disabled);
        assert_eq!(f.status(&a, 1), "revoked");
        f.override_as("operator", &b, json!({"disabled":true}))
            .unwrap();
        f.idle().await;
        assert!(f.row(&b).disabled);
        assert_eq!(f.calls("flow.instance.remove").len(), 2);
    }

    #[tokio::test]
    async fn pin_requires_approval_and_disable_survives_flush_until_clear_reconciles_declared_version(
    ) {
        let f = Fixture::new();
        let a = f.agent("alpha", 1);
        let b = f.agent("beta", 2);
        f.installed(&a, 1).await;
        f.flush(&b).await;
        for version in [2, 99] {
            let before = f.row(&a);
            assert_eq!(
                f.override_as("alpha", &a, json!({"pin_version":version}))
                    .unwrap_err()
                    .code,
                "pin_version_not_approved"
            );
            assert_eq!(f.row(&a), before);
        }
        f.approve(2);
        f.idle().await;
        let reply = f
            .override_as("alpha", &a, json!({"pin_version":2}))
            .unwrap();
        assert_eq!(reply["flows"][0]["state"], "queued");
        f.idle().await;
        assert_eq!(
            (
                f.row(&a).declared_version,
                f.row(&a).confirmed_version,
                f.row(&a).pin_version
            ),
            (Some(1), Some(2), Some(2))
        );
        let list = || f.call(Some("alpha"), OP_LIST, json!({"agent":a})).unwrap();
        assert_eq!(list()["flows"][0]["state"], "on");
        assert_eq!(list()["flows"][0]["pinned_version"], 2);
        assert_eq!(list()["flows"][0]["declared_version"], 1);
        f.override_as("alpha", &a, json!({"clear":true})).unwrap();
        f.idle().await;
        assert_eq!(f.row(&a).confirmed_version, Some(1));
        assert!(f.row(&a).pin_version.is_none());
        f.override_as("alpha", &a, json!({"pin_version":2}))
            .unwrap();
        f.idle().await;
        assert_eq!(f.row(&a).confirmed_version, Some(2));
        f.override_as("alpha", &a, json!({"disabled":true}))
            .unwrap();
        f.idle().await;
        assert!(f.row(&a).removed_at_ms.is_some());
        assert!(f.row(&a).pin_version.is_none());
        assert_eq!(list()["flows"][0]["state"], "off");
        assert_eq!(list()["flows"][0]["off"], true);
        let calls = f.calls("flow.instance.ensure").len();
        f.flush(&a).await;
        assert_eq!(f.calls("flow.instance.ensure").len(), calls);
        f.override_as("alpha", &a, json!({"clear":true})).unwrap();
        f.idle().await;
        assert_eq!(f.row(&a).confirmed_version, Some(1));
        assert!(f.row(&a).pin_version.is_none());
        assert!(!f.row(&a).disabled);
        assert_eq!(list()["flows"][0]["state"], "on");
        assert_eq!(list()["flows"][0]["off"], false);
        assert_eq!(f.calls("flow.instance.ensure").len(), calls + 1);
        f.store
            .set_flow_package_approval(
                "dark-wake",
                2,
                prefrontal_core_store::flow_package::PackageApprovalState::Revoked,
                now(),
            )
            .unwrap();
        assert_eq!(
            f.override_as("alpha", &a, json!({"pin_version":2}))
                .unwrap_err()
                .code,
            "pin_version_not_approved"
        );
    }

    #[tokio::test]
    async fn flows_override_refuses_mandatory_and_preserves_existing_disabled_copy() {
        let f = Fixture::new();
        let a = f.agent("alpha", 1);
        f.installed(&a, 1).await;
        f.override_as("alpha", &a, json!({"disabled":true}))
            .unwrap();
        f.idle().await;
        f.activate_flows(&a, json!([{"package":"dark-wake","version":1,"winning_tier":"project","need":"mandatory"}]));
        assert!(f.row(&a).disabled);
        assert_eq!(
            f.override_as("alpha", &a, json!({"disabled":true}))
                .unwrap_err()
                .code,
            "flow_mandatory"
        );
        assert!(f.row(&a).disabled);
        f.override_as("alpha", &a, json!({"clear":true})).unwrap();
        f.idle().await;
        assert!(!f.row(&a).disabled);
        assert_eq!(
            f.override_as("alpha", &a, json!({"disabled":true}))
                .unwrap_err()
                .code,
            "flow_mandatory"
        );
        assert!(!f.row(&a).disabled);
    }

    #[tokio::test]
    async fn flows_override_disables_optional_and_recommended() {
        for need in ["optional", "recommended"] {
            let f = Fixture::new();
            let a = f.agent("alpha", 1);
            f.activate_flows(
                &a,
                json!([{"package":"dark-wake","version":1,"winning_tier":"project","need":need}]),
            );
            f.installed(&a, 1).await;
            f.override_as("alpha", &a, json!({"disabled":true}))
                .unwrap();
            f.idle().await;
            assert!(f.row(&a).disabled, "{need}");
        }
    }

    #[tokio::test]
    async fn flows_override_uses_configured_persona_and_list_fails_closed() {
        let f = Fixture::new();
        let a = f.agent("alpha", 1);
        f.installed(&a, 1).await;
        let actor = AuthenticatedActor::from_route_session(Some("alpha"));
        let call =
            |method, resolver: fn(&AgentRow) -> Result<ConfiguredFlows, ErrorBody>, params| {
                dispatch(
                    &f.store,
                    || Ok(&f.r),
                    resolver,
                    Caller::Session(actor.as_ref()),
                    method,
                    params,
                    now(),
                )
                .map(reply)
            };
        // The applied persona is optional, but the configured persona has changed.
        let configured = |_: &AgentRow| {
            Ok(ConfiguredFlows {
                mandatory: BTreeSet::from(["dark-wake".to_owned()]),
                catalog: Vec::new(),
            })
        };
        let error = call(
            OP_OVERRIDE,
            configured,
            json!({"agent":a,"package":"dark-wake","disabled":true}),
        )
        .unwrap_err();
        assert_eq!(error.code, "flow_mandatory");
        assert!(!f.row(&a).disabled);
        let listed = call(OP_LIST, configured, json!({"agent":a})).unwrap();
        assert_eq!(listed["flows"][0]["can_turn_off"], false);
        let unavailable = |_: &AgentRow| Err(ErrorBody::new("persona_unavailable", "unavailable"));
        let listed = call(OP_LIST, unavailable, json!({"agent":a})).unwrap();
        assert_eq!(listed["flows"][0]["can_turn_off"], false);
        assert_eq!(
            call(
                OP_OVERRIDE,
                unavailable,
                json!({"agent":a,"package":"dark-wake","disabled":true})
            )
            .unwrap_err()
            .code,
            "persona_unavailable"
        );
    }

    #[tokio::test]
    async fn override_requests_are_closed_and_require_one_valid_action() {
        let f = Fixture::new();
        let a = f.agent("alpha", 1);
        f.installed(&a, 1).await;
        let before = f.row(&a);
        for action in [
            json!({}),
            json!({"disabled":false}),
            json!({"clear":false}),
            json!({"clear":null}),
            json!({"pin_version":0}),
            json!({"pin_version":-1}),
            json!({"pin_version":1.5}),
            json!({"pin_version":"1"}),
            json!({"pin_version":1,"clear":true}),
            json!({"pin_version":null,"disabled":true}),
            json!({"disabled":true,"clear":true}),
            json!({"clear":true,"callerSession":"operator"}),
        ] {
            assert_eq!(
                f.override_as("alpha", &a, action.clone()).unwrap_err().code,
                "invalid_request",
                "{action}"
            );
        }
        assert_eq!(f.row(&a), before);
    }
}
