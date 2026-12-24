use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core::manager::ManagerTaskStore;
use prefrontal_core::work_graph::WorkGraphStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::time::{timeout_at, Instant};

use super::work_service::WorkService;
use crate::catalog_consumer::{install_roles_unread, LOAD_BUDGET};
use crate::fetch_plan::plan::{PlanModel, PlanSpec};
use crate::op_error::ManagerOpError;
use crate::persona::role::contract::workers::{worker_contract, ResultChannel, WorkerContract};
use crate::persona::role::launch::{CatalogRoleLaunch, WorkerRoleChoice, WorkerRoleSource};
use crate::persona::role::RoleMaterial;
use crate::persona::wire::WireError;
use crate::persona_service::PersonaService;

#[derive(Clone)]
pub(super) struct MasonRoleAdmission {
    pub choice: WorkerRoleChoice,
    pub reselected: bool,
}

pub(crate) fn mason_contract() -> &'static WorkerContract {
    worker_contract("prefrontal/worker.swe@1").expect("Mason is a registered worker contract")
}

impl WorkService {
    pub(super) async fn admit_mason_role(
        &self,
        parent_session: &str,
        item: Option<&str>,
        continued: Option<&str>,
    ) -> Result<Result<MasonRoleAdmission, WireError>, ManagerOpError> {
        let store = &self.ctx.store;
        let campaign_owner = item
            .map(|item| store.work_item_campaign(item))
            .transpose()
            .map_err(ManagerOpError::store)?
            .flatten()
            .map(|(campaign, _, _)| store.work_owner_agent("consult", &campaign))
            .transpose()
            .map_err(ManagerOpError::store)?
            .flatten();
        let agent = match campaign_owner {
            Some(agent) => Some(agent),
            None => match store
                .resolve_live_agent_id_by_session_id(parent_session)
                .map_err(ManagerOpError::store)?
            {
                prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => {
                    Some(agent)
                }
                prefrontal_core_store::agent_registry::ResolveSessionAgent::NotFound => None,
                prefrontal_core_store::agent_registry::ResolveSessionAgent::Ambiguous => {
                    return Err(ManagerOpError::invalid(
                        "This session belongs to more than one live Fonso, so prefrontal can't tell whose worker roles to use. Launch the worker from the Fonso's own session.",
                    ));
                }
            },
        };
        let prior = match (continued, item) {
            (Some(id), _) => Some(id.to_owned()),
            (None, Some(item)) => store.executions(item).map_err(ManagerOpError::store)?.pop(),
            _ => None,
        };
        let recorded = prior
            .map(|id| store.get_task(&id))
            .transpose()
            .map_err(ManagerOpError::store)?
            .flatten()
            .and_then(|task| task.worker_role);
        Ok(self
            .wait_and_select_mason_role(agent.as_deref(), recorded.as_ref())
            .await)
    }

    async fn wait_and_select_mason_role(
        &self,
        agent: Option<&str>,
        recorded: Option<&WorkerRoleChoice>,
    ) -> Result<MasonRoleAdmission, WireError> {
        // Isolated runtime tests that do not exercise catalog reads have no
        // catalog service. Catalog tests attach their own consumer explicitly.
        #[cfg(any(test, feature = "test-support"))]
        if crate::test_mode::active() && self.persona.catalog_consumer().is_none() {
            return Ok(MasonRoleAdmission {
                choice: WorkerRoleChoice {
                    id: mason_contract().builtin_choice_id.into(),
                    digest: None,
                    source: WorkerRoleSource::Builtin,
                    agent_id: None,
                },
                reselected: false,
            });
        }

        let deadline = Instant::now() + LOAD_BUDGET;
        let catalog = timeout_at(deadline, self.persona.wait_for_catalog_consumer())
            .await
            .map_err(|_| install_roles_unread())?;
        let original = recorded.and_then(|choice| choice.agent_id.as_deref());
        let contract = mason_contract();
        let installed = catalog
            .wait_for_worker_roles_until(contract, agent, original, deadline)
            .await?;
        let selection = catalog.select_worker_role(contract, &installed, agent, recorded)?;
        Ok(MasonRoleAdmission {
            choice: selection.choice,
            reselected: selection.reselected,
        })
    }
}

pub(crate) fn catalog_mason_launch(
    persona: &PersonaService,
    task: &ManagerTaskRecord,
) -> Result<Option<CatalogRoleLaunch>, WireError> {
    let Some(role) = &task.worker_role else {
        return Ok(None);
    };
    if role.source == WorkerRoleSource::Builtin {
        return Ok(None);
    }
    let catalog = persona
        .catalog_consumer()
        .ok_or_else(install_roles_unread)?;
    catalog
        .admitted_catalog_role(mason_contract(), role)
        .map(Some)
}

/// Plan-scoped facts the system-text fetch cannot infer from tool names. No
/// prompt bytes travel in the plan; core renders from the task's recorded role.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogMasonText {
    model: Value,
    submit_tool: bool,
    remote_runs: bool,
}

pub(crate) const TEXT_PARAM: &str = "catalog_mason";

fn render_text<'a>(
    task: &ManagerTaskRecord,
    role: &CatalogRoleLaunch,
    text: &CatalogMasonText,
    tools: impl Iterator<Item = &'a str>,
) -> Result<RoleMaterial, WireError> {
    let routing = task
        .routing_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .unwrap_or_default();
    let demand = |key: &str, default| {
        routing["requirements"][key]
            .as_u64()
            .unwrap_or(default)
            .min(100)
    };
    let channel = if text.submit_tool {
        ResultChannel::Tool("submit_result")
    } else {
        ResultChannel::Text
    };
    let facts = json!({
        "model": text.model,
        "agent": {"role": "mason"},
        "harness": {"id": task.worker_placement().harness, "capabilities": {"remote_runs": text.remote_runs}},
        "demand": {"iq": demand("iq", 70), "eq": demand("eq", 30)},
        "env": {"os": std::env::consts::OS},
    });
    role.render_granted(
        "mason",
        channel,
        &facts,
        None,
        tools
            .filter(|name| !matches!(*name, "submit" | "submit_result"))
            .chain(text.submit_tool.then_some("submit_result")),
    )
    .map(|(material, _)| material)
}

pub(crate) fn preflight_catalog_mason_text(
    task: &ManagerTaskRecord,
    role: &CatalogRoleLaunch,
    model: Option<&PlanModel>,
    submit_tool: bool,
    spec: &mut PlanSpec,
) -> Result<RoleMaterial, WireError> {
    let mut model = model.map(PlanModel::to_value).unwrap_or_default();
    if model.is_object() && model["variant"].is_null() {
        if let Some(variant) = task
            .model_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
            .and_then(|model| model["variant"].as_str().map(str::to_owned))
        {
            model["variant"] = json!(variant);
        }
    }
    let text = CatalogMasonText {
        model,
        submit_tool,
        remote_runs: spec.shell_takes_runon,
    };
    let tools = spec
        .tool_items
        .iter()
        .flat_map(|item| item.tools.iter().map(|tool| tool.name.as_str()));
    let material = render_text(task, role, &text, tools)?;
    spec.system_text_items[0]
        .params
        .insert(TEXT_PARAM.into(), json!(text));
    Ok(material)
}

impl WorkService {
    /// Run real Mason plan composition and prompt preflight against a scripted provider.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn compose_catalog_mason_for_test<P: crate::fetch_plan::preflight::PreflightPort>(
        &self,
        task: &ManagerTaskRecord,
        preflighter: &crate::fetch_plan::preflight::Preflighter<P>,
        modules: &[Value],
        root: &std::path::Path,
        submit_tool: bool,
    ) -> Result<PlanSpec, super::worker_plan_admission::MasonPlanUnavailable> {
        use super::worker_plan_admission::MasonPlanUnavailable;
        let role = catalog_mason_launch(&self.persona, task)
            .map_err(MasonPlanUnavailable::CatalogRole)?
            .expect("the test task must have an admitted catalog role");
        let mut spec = crate::fetch_plan::catalog_mason::compose(
            preflighter,
            modules,
            root,
            &Default::default(),
            Default::default(),
            &role,
            false,
        )
        .await?;
        let model = crate::fetch_plan::system_text_facts::worker_model(
            task.model_json.as_deref(),
            &Value::Null,
        );
        preflight_catalog_mason_text(task, &role, model.as_ref(), submit_tool, &mut spec)
            .map_err(MasonPlanUnavailable::CatalogRole)?;
        Ok(spec)
    }

    /// Compose the plan of a worker or reader that the Fonso in `head_session`
    /// launches, or refresh its `accepted` plan, against scripted providers.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn compose_inheriting_worker_for_test<
        P: crate::fetch_plan::preflight::PreflightPort,
    >(
        &self,
        head_session: &str,
        accepted: Option<&Value>,
        preflighter: crate::fetch_plan::preflight::Preflighter<P>,
        modules: &[Value],
        root: &std::path::Path,
        kind: crate::fetch_plan::plan::SessionKind,
        capabilities: crate::fetch_plan::plan::RunnerCapabilities,
    ) -> Result<PlanSpec, super::worker_plan_admission::MasonPlanUnavailable> {
        let inherited = super::inherited_capabilities::Inherited::read(
            &self.ctx.store,
            &self.persona,
            None,
            head_session,
            accepted,
        )?;
        let preflighter = preflighter.with_required_capabilities(inherited.without_tools(modules));
        Ok(crate::fetch_plan::production::compose_session(
            "broca",
            &preflighter,
            modules,
            root,
            kind,
            crate::fetch_plan::plan::worker_role_item("mason"),
            capabilities,
            accepted.is_some(),
        )
        .await?)
    }

    /// Resolve catalog material for the runner's already-authorized worker scope.
    pub fn task_catalog_mason_text(
        &self,
        task: &ManagerTaskRecord,
        role_id: &str,
        text: Option<&CatalogMasonText>,
        composed_tools: &[String],
    ) -> Result<Option<RoleMaterial>, WireError> {
        let Some(role) = catalog_mason_launch(&self.persona, task)? else {
            return Ok(None);
        };
        let recorded = task
            .worker_role
            .as_ref()
            .expect("catalog choice is recorded");
        let text = text.filter(|_| role_id == "mason").ok_or_else(|| {
            crate::persona::role::launch::choice_template_invalid(
                recorded,
                "catalog_mason_text_params",
            )
        })?;
        render_text(task, &role, text, composed_tools.iter().map(String::as_str)).map(Some)
    }
}

pub(crate) fn role_refusal(error: WireError) -> Value {
    let mut reply = json!({
        "ok": false, "state": "error", "code": error.code, "error": error.message,
        "retryable": error.retryable, "detail": error.details,
    });
    if let Some(after) = reply["detail"]["retry_after_ms"].as_u64() {
        reply["retry_after_ms"] = json!(after);
    }
    reply
}

pub(super) fn attach_reselection_notice(reply: &mut Value) {
    reply["workerRoleReselectionNotice"] = json!("The worker role the earlier run used changed or was removed, so this run uses the role installed now.");
}
