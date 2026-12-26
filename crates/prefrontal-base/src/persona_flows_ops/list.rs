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

use super::{invalid, resolve_agent, subject, Caller, CatalogFlow, ConfiguredFlows};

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
    /// 0 for a Catalog flow: its version is a string, in `package_version`.
    /// Installed Desktop versions refuse a row without a number here.
    declared_version: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    package_version: Option<String>,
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
    configured_flows: impl FnOnce(
        &prefrontal_core_store::agent_registry::AgentRow,
    ) -> Result<ConfiguredFlows, ErrorBody>,
    caller: Caller<'_>,
    params: Value,
    now: i64,
) -> Result<Value, ErrorBody> {
    let caller = subject(store, caller)?;
    let request: ListRequest = serde_json::from_value(params).map_err(|_| {
        invalid("persona.flows.list takes exactly one field, agent: an agent id or live name")
    })?;
    let agent = resolve_agent(store, caller, &request.agent)?;
    let active = store
        .active_persona_revision(&format!("agent:{}", agent.agent_id))
        .map_err(store_failure)?
        .map(|hash| -> Result<_, ErrorBody> {
            let revision = store
                .persona_revision(&hash)
                .map_err(store_failure)?
                .ok_or_else(|| store_failure("active persona revision missing"))?;
            let payload: SourceRevisionPayload =
                serde_json::from_str(&revision.payload_json).map_err(store_failure)?;
            Ok((hash, payload))
        })
        .transpose()?;
    let configured = configured_flows(&agent).map_err(|error| {
        tracing::warn!(agent_id = %agent.agent_id, code = %error.code, "could not resolve configured persona flows");
    }).ok();
    let (mandatory, catalog) = match configured {
        Some(ConfiguredFlows { mandatory, catalog }) => (Some(mandatory), catalog),
        None => (
            None,
            active
                .as_ref()
                .map(|(_, payload)| unresolved_catalog_flows(store, &agent.agent_id, payload))
                .transpose()?
                .unwrap_or_default(),
        ),
    };
    let is_mandatory = |package: &str| {
        mandatory
            .as_ref()
            .is_none_or(|mandatory| mandatory.contains(package))
    };
    let mut flows: Vec<_> = catalog
        .into_iter()
        .map(|flow| {
            let mandatory = is_mandatory(&flow.package);
            catalog_row(flow, mandatory)
        })
        .collect();
    let Some((hash, payload)) = active else {
        flows.sort_by(|a, b| a.package.cmp(&b.package));
        return Ok(json!({"agent_id":agent.agent_id,"persona":null,"flows":flows}));
    };
    let id = payload.manifest["id"].as_str().unwrap_or(&payload.role);
    let references: Vec<CatalogFlowRef> = payload
        .manifest
        .get("flows")
        .map(|flows| serde_json::from_value(flows.clone()))
        .transpose()
        .map_err(store_failure)?
        .unwrap_or_default();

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
            package_version: None,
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
        let mandatory = is_mandatory(&flow.package);
        flow.need = need(mandatory);
        flow.can_turn_off &= !mandatory && !flow.off;
        flows.push(flow);
    }
    flows.sort_by(|a, b| a.package.cmp(&b.package));
    Ok(json!({"agent_id":agent.agent_id,"persona":{"id":id,"sha256":hash},"flows":flows}))
}

fn need(mandatory: bool) -> &'static str {
    if mandatory {
        "mandatory"
    } else {
        "optional"
    }
}

/// The Catalog flows of the active revision while the configured persona can't
/// be resolved, for instance before the Catalog was read after a start. Their
/// state is still known, but nothing says which switches are allowed.
fn unresolved_catalog_flows(
    store: &AlfonsoCoreStore,
    agent_id: &str,
    payload: &SourceRevisionPayload,
) -> Result<Vec<CatalogFlow>, ErrorBody> {
    use prefrontal_core_store::agent_configuration::ConfigurationItemKind;
    use prefrontal_core_store::catalog_flow::{ListedFlow, Need};

    let listed: Vec<ListedFlow> = payload
        .manifest
        .get("catalog_flows")
        .map(|flows| serde_json::from_value(flows.clone()))
        .transpose()
        .map_err(store_failure)?
        .unwrap_or_default();
    if listed.is_empty() {
        return Ok(Vec::new());
    }
    let status = store.catalog_flow_status(agent_id).map_err(store_failure)?;
    let saved = store.agent_configuration(agent_id).map_err(store_failure)?;
    Ok(listed
        .into_iter()
        .map(|flow| {
            let choice = saved.as_ref().and_then(|row| {
                row.items
                    .iter()
                    .find(|item| {
                        item.kind == ConfigurationItemKind::Flow && item.item_id == flow.package
                    })
                    .map(|item| item.checked)
            });
            let mapped = mapped_id(&flow.package).unwrap_or_default();
            let copy = status.get(&flow.package);
            CatalogFlow {
                wanted: flow.need == Need::Mandatory
                    || choice.unwrap_or(flow.need == Need::Recommended),
                package_version: None,
                can_turn_on: false,
                can_turn_off: false,
                flow_ids: PersonaFlowCopy::Catalog {
                    mapped_package: &mapped,
                    agent_id,
                    ensured: status.copy_is_ensured(&flow.package, &mapped),
                }
                .flow_ids(),
                answer: copy.and_then(|copy| copy.state.clone()),
                error: copy.and_then(|copy| copy.error.clone()),
                template: copy.is_some_and(|copy| copy.template),
                package: flow.package,
            }
        })
        .collect())
}

fn catalog_row(flow: CatalogFlow, mandatory: bool) -> ListedFlow {
    let (state, reason) = catalog_state(&flow);
    ListedFlow {
        need: need(mandatory),
        can_turn_on: flow.can_turn_on,
        can_turn_off: flow.can_turn_off,
        template_id: mapped_id(&flow.package),
        package: flow.package,
        declared_version: 0,
        package_version: flow.package_version,
        kind: if flow.template {
            "template"
        } else {
            "instance"
        },
        flow_ids: (!flow.template).then_some(flow.flow_ids),
        off: !flow.wanted,
        pinned_version: None,
        state,
        reason,
    }
}

/// The state words of `agent.configuration` for this flow, in the words this
/// list has always used.
fn catalog_state(flow: &CatalogFlow) -> (&'static str, Option<String>) {
    // Also for a flow that isn't wanted any more: its copy may still run.
    if let Some(error) = &flow.error {
        return ("error", Some(error.clone()));
    }
    if !flow.wanted {
        return ("off", None);
    }
    match flow.answer.as_deref() {
        Some("ensured") => ("on", None),
        Some("pending") => ("pending", Some("pending".into())),
        Some(refused) => ("error", Some(refused.into())),
        // Automations offers the flow as a template, which is all it does until
        // the Fonso starts a copy itself.
        None if flow.template => ("on", None),
        None => ("pending", Some("awaiting_confirmation".into())),
    }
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
