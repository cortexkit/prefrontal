use prefrontal_core::manager::task_record::ManagerTaskRecord;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;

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
            ComposeError::NoRepositoryProvider => Self::Failed {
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
