use prefrontal_base::agent_hire::{
    head_choices, run_operator, HireCheckFailure, HireChecks, HireHarness,
};
use prefrontal_base::runner_head::ModelRef;
use prefrontal_core_module::manager_runtime::ManagerRuntime;
use prefrontal_core_store::hire_request::{HireReply, HireRequest};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use crate::operator_app_authority::{operator_desktop, operator_route, LOCAL_DESKTOP_OPERATOR};
use crate::{result_outcome, HandlerOutcome, RouteContext};

mod approval;
#[cfg(test)]
use prefrontal_base::agent_hire::OP;
#[cfg(test)]
pub(crate) mod samples;
pub(crate) use approval::run_approval_runner;

pub(crate) async fn dispatch(
    store: &AlfonsoCoreStore,
    manager: &ManagerRuntime,
    route: Option<&RouteContext>,
    params: Value,
) -> HandlerOutcome {
    let checks = LiveChecks(manager);
    dispatch_using(store, manager, route, params, &checks, |request| {
        manager.finish_hire(request, &checks, None)
    })
    .await
}

async fn dispatch_using<F, Fut>(
    store: &AlfonsoCoreStore,
    manager: &ManagerRuntime,
    route: Option<&RouteContext>,
    params: Value,
    checks: &dyn HireChecks,
    continue_hire: F,
) -> HandlerOutcome
where
    F: FnOnce(HireRequest) -> Fut,
    Fut: std::future::Future<Output = HireReply>,
{
    let operator = route.filter(|_| operator_route(route)).map(|route| {
        if operator_desktop(route) {
            LOCAL_DESKTOP_OPERATOR
        } else {
            route.session.as_str()
        }
    });
    let operator = if params
        .get("configuration")
        .is_some_and(|value| !value.is_null())
        && !crate::app_operation::agent_configuration_app::admitted(route)
    {
        None
    } else {
        operator
    };
    let relay = manager.assertion_identity_relay();
    let request_key = params
        .get("proposal")
        .and_then(Value::as_str)
        .and_then(|_| params["request_key"].as_str())
        .map(str::to_owned);
    let app_params = crate::operator_app_authority::operator_app(route).then(|| params.clone());
    let reply = run_operator(
        store,
        relay.as_ref(),
        checks,
        operator,
        params,
        continue_hire,
    )
    .await;
    if operator.is_some() {
        if let Some(key) = request_key.as_deref() {
            approval::finish_edited_hires(store, manager, Some(key));
        }
    }
    let mut value = json!(reply);
    if let Some(params) = app_params {
        match value["code"].as_str() {
            Some("model_not_offered") => {
                if let Some(model) = params["model"]["model"].as_str() {
                    value["model"] = json!({"id": model});
                }
            }
            Some(
                "harness_not_supported"
                | "runner_unavailable"
                | "runner_busy"
                | "runner_unsupported",
            ) => {
                if let Some(program) = params["harness"].as_str() {
                    value["program"] = json!({"id": program});
                }
            }
            Some(
                "review_changed"
                | "review_expired"
                | "review_incomplete"
                | "review_replaced"
                | "hire_catalog_prepare_pending"
                | "hire_persona_changed"
                | "hire_persona_attachment_mismatch",
            ) => {
                if let Some(proposer) = params["proposal"]
                    .as_str()
                    .and_then(|ask| store.hire_ask_proposer(ask).ok().flatten())
                {
                    let name = store
                        .get_agent_row(&proposer)
                        .ok()
                        .flatten()
                        .map(|agent| agent.name);
                    value["by"] = match name {
                        Some(name) => json!({"id": proposer, "name": name}),
                        None => json!({"id": proposer}),
                    };
                }
            }
            Some("purpose_too_long") => {
                value["most"] = json!(prefrontal_core_store::agent_purpose::MAX_PURPOSE_SCALARS);
            }
            Some(
                "folder_missing"
                | "folder_not_approved"
                | "folder_not_on_this_computer"
                | "invalid_start_folder",
            ) => {
                if let Some(folder) = params["start_folder"]
                    .as_str()
                    .and_then(|path| std::path::Path::new(path).file_name())
                    .and_then(|name| name.to_str())
                {
                    value["folder"] = json!(folder);
                }
            }
            Some("persona_dependency_missing") => {
                if let Some(part) = value["dependency"]["package"].as_str() {
                    value["part"] = json!(part);
                }
            }
            _ => {}
        }
        if let HireReply::Refused {
            placement_holder: Some(holder),
            ..
        } = &reply
        {
            if let Some(id) = &holder.agent_id {
                value["holder_unfinished"] = json!(holder.unfinished);
                value["fonso"] = json!({"id": id, "name": holder.name});
            }
        }
    }
    result_outcome(value)
}

pub(crate) struct LiveChecks<'a>(pub &'a ManagerRuntime);

#[subc_client_rs::async_trait]
impl HireChecks for LiveChecks<'_> {
    async fn model_offered(&self, harness: HireHarness, model: &ModelRef) -> Result<bool, String> {
        head_choices::offered(
            self.0.connection_file(),
            &self.0.catalog_consumer(),
            harness,
            model,
        )
        .await
    }

    async fn require_project_folder_approval(
        &self,
        project: &str,
        root: &str,
    ) -> Result<(), HireCheckFailure> {
        use prefrontal_base::task_lifecycle::launch_admission::{
            manager_error, require_folder_approval,
        };
        require_folder_approval(
            &self.0.shared_projects_consumer(),
            root,
            Some(project),
            true,
        )
        .await
        .map(|_| ())
        .map_err(|error| match manager_error(error).code {
            "project_identity_unavailable" => HireCheckFailure::Unavailable,
            "project_folder_changing" => HireCheckFailure::Refused("project_folder_changing"),
            _ if !std::path::Path::new(root).is_dir() => {
                HireCheckFailure::Refused("folder_missing")
            }
            _ => HireCheckFailure::Refused("folder_not_approved"),
        })
    }

    async fn read_projects(&self) -> Result<(), HireCheckFailure> {
        prefrontal_base::projects_consumer::refresh_agent_placement(
            &self.0.store,
            &self.0.shared_projects_consumer(),
        )
        .await
        .map_err(|error| {
            tracing::warn!(%error, "could not read the projects for a hire");
            HireCheckFailure::Unavailable
        })
    }

    async fn approved_workspace_root(&self, workspace: &str) -> Result<String, HireCheckFailure> {
        self.0
            .approved_workspace_start_root(workspace, None)
            .await
            .map_err(|error| match error.code.as_str() {
                "workspace_root_unset" => HireCheckFailure::Refused("workspace_root_unset"),
                "workspace_root_not_approved" => {
                    HireCheckFailure::Refused("workspace_root_not_approved")
                }
                "workspace_root_not_on_this_computer" => {
                    HireCheckFailure::Refused("workspace_root_not_on_this_computer")
                }
                _ => HireCheckFailure::Unavailable,
            })
    }

    fn activate_persona(&self, agent_id: &str, operator: Option<&str>) -> Result<(), ErrorBody> {
        self.0
            .activate_selected_head_persona(agent_id, operator)
            .map(|_| ())
    }

    async fn fresh_hire_install_read(
        &self,
        wait: std::time::Duration,
    ) -> Result<std::sync::Arc<prefrontal_base::catalog_install::InstallTarget>, ErrorBody> {
        prefrontal_base::agent_hire::catalog::fresh_install(self.0.persona.catalog_consumer(), wait)
            .await
    }

    fn request_hire_install_read(&self) {
        if let Some(catalog) = self.0.persona.catalog_consumer() {
            catalog.request_hire_install_read();
        }
    }

    fn installed_packages(
        &self,
    ) -> std::sync::Arc<prefrontal_base::catalog_install::InstalledPackages> {
        self.0.installed_packages()
    }

    async fn initial_catalog_configuration(
        &self,
        package: &str,
        version: &str,
        launch: &prefrontal_core_store::hire_request::HireLaunch,
        changes: &[prefrontal_core_store::agent_configuration::ConfigurationChange],
    ) -> Result<prefrontal_core_store::agent_configuration::InitialAgentConfiguration, &'static str>
    {
        self.0
            .initial_catalog_hire_configuration(package, version, launch, changes)
            .await
    }

    async fn initial_catalog_review_configuration(
        &self,
        review: &prefrontal_base::agent_hire::catalog::Review,
        launch: &prefrontal_core_store::hire_request::HireLaunch,
        changes: &[prefrontal_core_store::agent_configuration::ConfigurationChange],
    ) -> Result<
        Option<prefrontal_core_store::agent_configuration::InitialAgentConfiguration>,
        &'static str,
    > {
        self.0
            .reviewed_catalog_hire_configuration(
                review,
                (!launch.bound_folder.is_empty()).then_some(launch.bound_folder.as_str()),
                changes,
            )
            .await
            .map(|configuration| configuration.map(|configuration| configuration.initial))
    }

    async fn initial_local_configuration(
        &self,
        id: &str,
        version: &str,
        source: &prefrontal_base::persona::revision::SourceRevisionPayload,
        launch: &prefrontal_core_store::hire_request::HireLaunch,
        changes: &[prefrontal_core_store::agent_configuration::ConfigurationChange],
    ) -> Result<prefrontal_core_store::agent_configuration::InitialAgentConfiguration, &'static str>
    {
        self.0
            .initial_local_agent_configuration(id, version, source, launch, changes)
            .await
    }
}
