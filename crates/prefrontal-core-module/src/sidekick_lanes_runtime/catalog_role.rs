use super::*;
use crate::persona::role::contract::workers::ResultChannel;
use crate::persona::role::launch::CatalogRoleLaunch;
use crate::persona::role::RoleMaterial;
use crate::persona::wire::WireError;

pub(super) fn refusal(error: WireError) -> StageError {
    let mut detail = error.details;
    detail["retryable"] = json!(error.retryable);
    StageError {
        code: error.code.into(),
        message: error.message,
        detail: Some(detail),
        transient: None,
    }
}

type OpenedRole = (
    Vec<Value>,
    crate::entorhinal_sessions::Network,
    Option<session_scope::SessionScope>,
    Option<lane_plan::ComposedLane>,
    Option<RoleMaterial>,
);

impl BrocaLanesBackend {
    pub(super) async fn open_catalog_role(
        &self,
        kind: SessionKind,
        route: &RouteChoice,
        root: &Path,
        session_id: &str,
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
        consumer: &crate::llm_runner_consumer::LlmRunnerConsumer,
        role: &CatalogRoleLaunch,
        runner_submit: bool,
        allowed: Option<&crate::fetch_plan::module_hooks::policy::AllowedInChats>,
    ) -> Result<OpenedRole, StageError> {
        let shared = &self.shared;
        let scope = self
            .session_scope(session_id, kind, root, &[], placement)
            .await?;
        let (package, version) = role.package();
        prefrontal_base::session_description::note_sidekick_role(
            &scope.selector.scope_ref,
            package,
            version,
        );
        let setup = |message| StageError {
            code: "lane_plan_unavailable".into(),
            message,
            detail: None,
            transient: None,
        };
        let channel = match (kind.slot.lane, runner_submit) {
            (Lane::Review, _) => ResultChannel::Text,
            (_, true) => ResultChannel::Tool("submit_result"),
            (_, false) => ResultChannel::Tool("submit"),
        };
        let facts = self.catalog_role_facts(kind, route, &placement.harness);
        let (draft, material) = shared
            .wait("tools_timeout", session_id, SETUP_TIMEOUT, async {
                let modules = self
                    .lane_modules()
                    .await
                    .map_err(|error| setup(error.message))?;
                let runner = crate::fetch_plan::plan::RunnerCapabilities {
                    declares_user_commands: consumer
                        .mode3_feature_advertised(
                            cortexkit_role_llm_runner::capabilities::USER_COMMANDS,
                        )
                        .await,
                    declares_delivery_order: consumer
                        .mode3_feature_advertised(
                            cortexkit_role_llm_runner::capabilities::DELIVERY_ORDER,
                        )
                        .await,
                    declares_app_readers: consumer.app_readers_advertised().await,
                    declares_template_datetime: consumer
                        .mode3_feature_advertised(
                            cortexkit_role_llm_runner::capabilities::TEMPLATE_DATETIME,
                        )
                        .await,
                    ..allowed_modules::hook_capabilities(consumer).await
                };
                let lane = kind.slot.lane;
                match &shared.modules {
                    ToolModules::Daemon => {
                        lane_plan::catalog::compose(
                            &self.lane_preflighter(&scope, None).await.map_err(setup)?,
                            &modules,
                            root,
                            lane,
                            runner,
                            role,
                            channel,
                            &facts,
                        )
                        .await
                    }
                    #[cfg(any(test, feature = "test-support"))]
                    ToolModules::Fixed(_) => {
                        lane_plan::catalog::compose(
                            &crate::test_runtime::sidekick_lanes::lane_catalog_preflighter(),
                            &modules,
                            root,
                            lane,
                            runner,
                            role,
                            channel,
                            &facts,
                        )
                        .await
                    }
                }
                .map_err(refusal)
            })
            .await??;
        let plan = self
            .build_lane(draft, consumer, allowed, Some(&scope), session_id, root)
            .await?;
        let network = crate::entorhinal_sessions::network_for_plan(Some(&plan.plan.value));
        Ok((Vec::new(), network, Some(scope), Some(plan), Some(material)))
    }

    fn catalog_role_facts(&self, kind: SessionKind, route: &RouteChoice, harness: &str) -> Value {
        let project_id = self
            .shared
            .module
            .as_ref()
            .map(|module| module.project_id.as_str());
        let mut facts = crate::persona::context::dispatch_context(
            crate::persona::context::DispatchContextInputs {
                role: kind.role(),
                workload: kind.workload(),
                provider: Some(&route.model.provider),
                model_id: Some(&route.model.model),
                variant: route.model.variant.as_deref(),
                model_family: route.family.as_deref(),
                tools: &[],
                mcp: &[],
                project_id,
                workspace_id: None,
                iq: kind.slot.lane.iq(),
                eq: 0,
                harness_override: Some("broca"),
                substrate_project_id: project_id,
            },
        );
        facts["agent"]["agent_id"] = json!(self.shared.initiating_agent);
        facts["harness"]["id"] = json!(harness);
        facts
    }
}
