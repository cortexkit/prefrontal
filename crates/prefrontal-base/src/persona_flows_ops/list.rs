use prefrontal_core_store::catalog_flow::mapped_id;
use prefrontal_core_store::flow_instance::{can_apply_disable, instance_flow_id, FlowInstanceRow};
use prefrontal_core_store::flow_package::{FlowPackageRow, PackageApprovalState};
use prefrontal_core_store::persona_flow_binding::PersonaFlowBinding;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::flow_package_resolve::embedded;
use crate::flow_reconcile::template_instances::binding_params;
use crate::persona::manifest::{CatalogFlowRef, CatalogTier, PersonaFlowInstance};
use crate::persona::revision::SourceRevisionPayload;

use super::{invalid, resolve_agent, subject, Caller};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListRequest {
    agent: String,
}

#[derive(Serialize)]
struct ListedFlow {
    need: &'static str,
    can_turn_on: bool,
    can_turn_off: bool,
    package: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    template_id: Option<String>,
    declared_version: u64,
    kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    flow_ids: Option<Vec<String>>,
    off: bool,
    pinned_version: Option<i64>,
    state: &'static str,
    reason: Option<String>,
}

fn store_failure(_: impl std::fmt::Display) -> ErrorBody {
    ErrorBody::new(
        "persona_flows_store_failed",
        "could not read this agent's persona flows; try again",
    )
}

pub(super) fn list(
    store: &AlfonsoCoreStore,
    mandatory_flows: impl FnOnce(
        &prefrontal_core_store::agent_registry::AgentRow,
    ) -> Result<std::collections::BTreeSet<String>, ErrorBody>,
    caller: Caller<'_>,
    params: Value,
    now: i64,
) -> Result<Value, ErrorBody> {
    let caller = subject(store, caller)?;
    let request: ListRequest = serde_json::from_value(params).map_err(|_| {
        invalid("persona.flows.list takes exactly one field, agent: an agent id or live name")
    })?;
    let agent = resolve_agent(store, caller, &request.agent)?;
    let Some(hash) = store
        .active_persona_revision(&format!("agent:{}", agent.agent_id))
        .map_err(store_failure)?
    else {
        return Ok(json!({"agent_id":agent.agent_id,"persona":null,"flows":[]}));
    };
    let revision = store
        .persona_revision(&hash)
        .map_err(store_failure)?
        .ok_or_else(|| store_failure("active persona revision missing"))?;
    let payload: SourceRevisionPayload =
        serde_json::from_str(&revision.payload_json).map_err(store_failure)?;
    let id = payload.manifest["id"].as_str().unwrap_or(&payload.role);
    let mut references: Vec<CatalogFlowRef> = payload
        .manifest
        .get("flows")
        .map(|flows| serde_json::from_value(flows.clone()))
        .transpose()
        .map_err(store_failure)?
        .unwrap_or_default();
    references.sort_by(|a, b| a.package.cmp(&b.package));

    let bindings = if references
        .iter()
        .any(|reference| reference.instance.is_some())
    {
        store
            .persona_flow_bindings(&agent.agent_id)
            .map_err(store_failure)?
    } else {
        Vec::new()
    };
    let mut flows = Vec::with_capacity(references.len());
    let mandatory = mandatory_flows(&agent).map_err(|error| {
        tracing::warn!(agent_id = %agent.agent_id, code = %error.code, "could not resolve configured persona flows");
    }).ok();
    for reference in references {
        let version = i64::try_from(reference.version).map_err(store_failure)?;
        let registration = store
            .flow_package(&reference.package, version)
            .map_err(store_failure)?;
        let bare_template = is_bare_template(
            &reference,
            registration.as_ref(),
            payload.catalog_pin.is_none(),
        );
        let mut flow = ListedFlow {
            need: "optional",
            can_turn_on: false,
            can_turn_off: false,
            template_id: mapped_id(&reference.package),
            package: reference.package,
            declared_version: reference.version,
            kind: "instance",
            flow_ids: None,
            off: false,
            pinned_version: None,
            state: "pending",
            reason: None,
        };
        (flow.state, flow.reason) = if let Some(declaration) = reference.instance {
            // Bound template instances have no per-agent instance row, so the
            // disable override refuses them with `flow_instance_unknown`. Read
            // the row through the shared predicate so the reply mirrors the
            // override exactly instead of re-stating the rule.
            let instance = store
                .flow_instance(&instance_flow_id(&flow.package, &agent.agent_id))
                .map_err(store_failure)?;
            flow.can_turn_off = can_apply_disable(instance.as_ref());
            let refusal = store
                .persona_flow_binding_refusal(&agent.agent_id, &flow.package, version)
                .map_err(store_failure)?;
            let binding = confirmed_binding(
                &bindings,
                &flow.package,
                version,
                agent.project_id.as_deref(),
                &declaration,
                now,
            );
            flow.flow_ids = Some(PersonaFlowCopy::Bound(binding).flow_ids());
            if refusal.is_some() {
                ("error", refusal)
            } else if binding.is_some() {
                ("on", None)
            } else {
                (
                    "pending",
                    Some(pending_reason(registration.as_ref()).into()),
                )
            }
        } else if bare_template {
            flow.kind = "template";
            // Bare templates report registration, not a running instance, so the
            // disable override refuses them. Mirror the override through the
            // shared predicate.
            let instance = store
                .flow_instance(&instance_flow_id(&flow.package, &agent.agent_id))
                .map_err(store_failure)?;
            flow.can_turn_off = can_apply_disable(instance.as_ref());
            registration
                .as_ref()
                .map_or_else(|| ("error", Some("unregistered".into())), template_state)
        } else {
            let row = store
                .flow_instance(&instance_flow_id(&flow.package, &agent.agent_id))
                .map_err(store_failure)?;
            flow.flow_ids = Some(PersonaFlowCopy::Plain(row.as_ref()).flow_ids());
            flow.can_turn_off = can_apply_disable(row.as_ref());
            flow.off = row.as_ref().is_some_and(|row| row.disabled);
            flow.can_turn_on = flow.off;
            flow.pinned_version = row.as_ref().and_then(|row| row.pin_version);
            let effective = flow.pinned_version.unwrap_or(version);
            let registration = if effective == version {
                registration
            } else {
                store
                    .flow_package(&flow.package, effective)
                    .map_err(store_failure)?
            };
            instance_state(row.as_ref(), effective, registration.as_ref())
        };
        let is_mandatory = mandatory
            .as_ref()
            .is_none_or(|mandatory| mandatory.contains(&flow.package));
        flow.need = if is_mandatory {
            "mandatory"
        } else {
            "optional"
        };
        flow.can_turn_off &= !is_mandatory && !flow.off;
        flows.push(flow);
    }
    Ok(json!({"agent_id":agent.agent_id,"persona":{"id":id,"sha256":hash},"flows":flows}))
}

pub fn is_bare_template(
    reference: &CatalogFlowRef,
    registration: Option<&FlowPackageRow>,
    use_embedded: bool,
) -> bool {
    reference.instance.is_none()
        && registration.map_or_else(
            || {
                // An embedded package's kind is known before Basal registers it.
                // Do not guess the kind of unregistered catalog or local packages.
                use_embedded
                    && reference.winning_tier == CatalogTier::Registry
                    && embedded::read(&reference.package, reference.version, "manifest.json")
                        .is_ok_and(FlowPackageRow::manifest_is_template)
            },
            FlowPackageRow::is_template,
        )
}

pub fn confirmed_binding<'a>(
    bindings: &'a [PersonaFlowBinding],
    package: &str,
    version: i64,
    project: Option<&str>,
    declaration: &PersonaFlowInstance,
    now: i64,
) -> Option<&'a PersonaFlowBinding> {
    let params = binding_params(declaration, project?);
    bindings.iter().find(|binding| {
        binding.package == package
            && binding.version == version
            && binding.params == params
            && binding.expires_at_ms > now
    })
}

pub enum PersonaFlowCopy<'a> {
    Plain(Option<&'a FlowInstanceRow>),
    Bound(Option<&'a PersonaFlowBinding>),
    Catalog {
        mapped_package: &'a str,
        agent_id: &'a str,
        ensured: bool,
    },
}

impl PersonaFlowCopy<'_> {
    /// Copy IDs are based on receipts, not on the setup's current display state.
    pub fn flow_ids(self) -> Vec<String> {
        let id = match self {
            Self::Plain(row) => row
                .filter(|row| row.confirmed_version.is_some() && row.removed_at_ms.is_none())
                .map(|row| row.flow_id.clone()),
            Self::Bound(binding) => binding
                .filter(|binding| binding.owned)
                .map(|binding| binding.flow_id.clone()),
            Self::Catalog {
                mapped_package,
                agent_id,
                ensured,
            } => ensured.then(|| instance_flow_id(mapped_package, agent_id)),
        };
        id.into_iter().collect()
    }
}

fn pending_reason(registration: Option<&FlowPackageRow>) -> &str {
    registration.map_or("unregistered", |row| {
        row.last_error.as_deref().unwrap_or_else(|| {
            if row.needs_registration {
                "package_needs_registration"
            } else if row.approval_state == PackageApprovalState::Approved {
                "awaiting_confirmation"
            } else {
                row.approval_state.as_str()
            }
        })
    })
}

fn template_state(row: &FlowPackageRow) -> (&'static str, Option<String>) {
    if row.needs_registration
        || matches!(
            row.approval_state,
            PackageApprovalState::Declined | PackageApprovalState::Revoked
        )
        || row.last_error.is_some()
    {
        ("error", Some(pending_reason(Some(row)).into()))
    } else if row.approval_state == PackageApprovalState::Approved {
        ("on", None)
    } else {
        ("pending", Some(pending_reason(Some(row)).into()))
    }
}

fn instance_state(
    row: Option<&FlowInstanceRow>,
    version: i64,
    registration: Option<&FlowPackageRow>,
) -> (&'static str, Option<String>) {
    if let Some(row) = row {
        if row.disabled {
            return ("off", None);
        }
        if let Some(conflict) = &row.recorded_conflict {
            return ("error", Some(conflict.clone()));
        }
        // An outstanding marker distinguishes a retry from a definitive refusal.
        // A generation conflict is parked with its marker still in place.
        if row.marker.is_some() && row.last_error.as_deref() != Some("generation_conflict") {
            return (
                "pending",
                row.last_error
                    .clone()
                    .or_else(|| Some("outstanding_call".into())),
            );
        }
        if let Some(refusal) = &row.last_error {
            return ("error", Some(refusal.clone()));
        }
        if row.confirmed_version == Some(version) && row.removed_at_ms.is_none() {
            return ("on", None);
        }
    }
    ("pending", Some(pending_reason(registration).into()))
}
