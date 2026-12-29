//! What a Mason's launch reads from its catalog role, the text core renders from that
//! role, and why a Mason's plan could not be composed.

use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::catalog_consumer::install_roles_unread;
use crate::fetch_plan::plan::{PlanModel, PlanSpec};
use crate::persona::role::contract::workers::{worker_contract, ResultChannel, WorkerContract};
use crate::persona::role::launch::{CatalogRoleLaunch, WorkerRoleSource};
use crate::persona::role::RoleMaterial;
use crate::persona::wire::WireError;
use crate::persona_service::PersonaService;

/// Why a Broca mason's first send has no fetch plan. `cause` reads `<code>: <message>` (a
/// refused preflight's own text already names its module and code).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MasonPlanUnavailable {
    CatalogRole(crate::persona::wire::WireError),
    /// Broca or a provider did not answer in time: a later attempt may compose.
    Transient {
        cause: String,
    },
    /// The daemon has not accepted the worker or its head yet; wait for scope sync.
    ScopeSyncPending {
        cause: String,
    },
    /// Broca never answered `role.describe` during launch admission.
    RunnerUnavailable {
        cause: String,
    },
    /// Composition cannot produce a plan; retrying this launch will not change that.
    Failed {
        cause: String,
    },
    ParamRefused {
        message: String,
        detail: Value,
    },
    HeadScopeUnavailable {
        cause: String,
    },
    /// The worker's Fonso needs a module's hooks that this plan can't have.
    CapabilityUnserved(crate::fetch_plan::required::Unserved),
}

impl MasonPlanUnavailable {
    /// Core could not reach Broca to ask whether it admits plans.
    pub fn broca_unreachable(message: &str) -> Self {
        Self::Transient {
            cause: format!("broca_unreachable: {message}"),
        }
    }

    /// A readable role description did not declare `plans`; unreadable descriptions are
    /// retried and reported separately as `runner_unavailable`.
    pub fn plans_unadvertised() -> Self {
        Self::Failed {
            cause: "plans_unadvertised: Broca's role.describe does not declare the plans group"
                .into(),
        }
    }

    pub fn runner_unavailable(message: &str) -> Self {
        Self::RunnerUnavailable {
            cause: message.to_owned(),
        }
    }
}

impl From<crate::fetch_plan::production::ComposeError> for MasonPlanUnavailable {
    fn from(error: crate::fetch_plan::production::ComposeError) -> Self {
        use crate::fetch_plan::preflight::PreflightError;
        use crate::fetch_plan::production::ComposeError;
        match &error {
            // The code tools leave the catalog for some seconds whenever their module or the
            // service restarts, and the catalog doesn't tell that from a missing module.
            ComposeError::NoRepositoryProvider => Self::Transient {
                cause: format!("no_repository_provider: {error}"),
            },
            ComposeError::PersonaCapabilityUnserved { .. } => Self::Failed {
                cause: error.to_string(),
            },
            ComposeError::RequiredCapabilityUnserved(unserved) => {
                Self::CapabilityUnserved(unserved.clone())
            }
            ComposeError::Preflight(preflight @ PreflightError::Timeout { .. }) => {
                Self::Transient {
                    cause: format!("{}: {error}", preflight.code()),
                }
            }
            ComposeError::Preflight(PreflightError::PlanParamRefused {
                message, detail, ..
            }) => Self::ParamRefused {
                message: message.clone(),
                detail: detail.clone(),
            },
            ComposeError::Preflight(PreflightError::Refused { .. }) => Self::Failed {
                cause: error.to_string(),
            },
            ComposeError::Preflight(preflight @ PreflightError::Transport { .. })
                if preflight.is_retryable() =>
            {
                Self::Transient {
                    cause: format!("{}: {error}", preflight.code()),
                }
            }
            ComposeError::Preflight(PreflightError::Transport { .. }) => Self::Failed {
                cause: error.to_string(),
            },
            ComposeError::Preflight(PreflightError::RetryExhausted { .. }) => Self::Failed {
                cause: error.to_string(),
            },
            ComposeError::Preflight(preflight @ PreflightError::Malformed { .. }) => Self::Failed {
                cause: format!("{}: {error}", preflight.code()),
            },
        }
    }
}

/// The admitted worker's own scope, once the daemon has applied it, in the form
/// plan preflights take. Composing a worker's plan under it means each provider
/// sees the folder and project the daemon stamps on routes opened under that
/// scope. An unscoped route tells a provider its folder only through the
/// `project_root` the opener sends when it opens the route, and a provider that
/// declares `bind-no-project/v1` no longer receives that field, so an unscoped
/// preflight would reach it with no project at all.
pub async fn worker_preflight_scope(
    store: &AlfonsoCoreStore,
    task: &ManagerTaskRecord,
    project_root: &std::path::Path,
) -> Result<crate::flow_relay::HeadScope, MasonPlanUnavailable> {
    let task_id = &task.background_task_id;
    let row = crate::scope_owner::synced_task_scope(store, task_id)
        .await
        .map_err(|cause| MasonPlanUnavailable::ScopeSyncPending { cause })?;
    let session = row
        .bound_session
        .as_deref()
        .ok_or_else(|| MasonPlanUnavailable::Transient {
            cause: format!("task {task_id} worker scope has no bound session"),
        })?;
    let identity = crate::llm_runner_consumer::worker_bind_identity(
        &task.worker_placement(),
        project_root,
        session,
    );
    Ok(crate::flow_relay::HeadScope {
        agent_id: String::new(),
        session_id: identity.session,
        harness: crate::llm_runner_consumer::tool_route_harness(&identity.harness).into(),
        scope_ref: row.scope_ref.clone(),
        scope_epoch: row.scope_epoch,
        attributes: crate::scope_owner::scope_record(&row, prefrontal_core::MODULE_ID).attributes,
    })
}

pub fn mason_contract() -> &'static WorkerContract {
    worker_contract("prefrontal/worker.swe@1").expect("Mason is a registered worker contract")
}

pub fn catalog_mason_launch(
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

pub const TEXT_PARAM: &str = "catalog_mason";

pub fn render_text<'a>(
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

pub fn preflight_catalog_mason_text(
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
