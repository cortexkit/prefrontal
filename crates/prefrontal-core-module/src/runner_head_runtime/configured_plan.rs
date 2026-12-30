use super::*;

use crate::fetch_plan::{
    plan::{build_plan, check_broca_forwarding, check_broca_head_forwarding, FetchPlan, PlanSpec},
    preflight::{PreflightPort, Preflighter},
};

impl ManagerRuntime {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn finish_configured_head_plan<P: PreflightPort>(
        &self,
        mut spec: PlanSpec,
        preflighter: &Preflighter<P>,
        modules: &[Value],
        root: &Path,
        scope: &HeadScope,
        runner_module: &str,
        describe: &Value,
        model: &crate::runner_head::ModelRef,
        probe: bool,
        confined: bool,
        mut input: Option<crate::agent_configuration::HeadPlanInput>,
        ability_delivery: Option<prefrontal_core_store::agent_configuration::ConfigurationDelivery>,
    ) -> Result<FetchPlan, ErrorBody> {
        if !probe && !confined {
            if ability_delivery.is_some() {
                use crate::fetch_plan::provider::ProviderObservation;
                use crate::runner_head_tools::{cerebellum_head_observation, ABILITY_USE};
                spec.provider_observations.insert(
                    cerebellum_head_observation(ABILITY_USE),
                    ProviderObservation::Available,
                );
            }
            if let Some(input) = &mut input {
                self.configure_head_plan_from(input, &mut spec, preflighter, modules, root)
                    .await?;
                self.configure_plugin_pins(&scope.agent_id, input, &mut spec, scope, root)
                    .await?;
            }
            if let Some(delivery) = ability_delivery {
                crate::fetch_plan::production::add_ability_head_tool(
                    preflighter,
                    &mut spec,
                    modules,
                    root,
                    delivery,
                )
                .await?;
            }
            let assigned = self
                .store
                .mail_tool_modules(&scope.agent_id)
                .map_err(|error| refuse("runner_head_store", error.to_string()))?;
            crate::fetch_plan::mail::add_to_plan(&mut spec, preflighter, modules, root, &assigned)
                .await?;
        }
        // Decided on the finished tool list: configuration and the persona's
        // options above may have removed `say`.
        spec.turn_end_word = crate::fetch_plan::plan::say_turn_end_word(&spec);
        spec.answer_check = crate::fetch_plan::plan::head_answer_check(&spec);
        spec.reply_method = crate::fetch_plan::plan::head_reply_method(&spec);
        let checked = if runner_module == crate::session_ref::BROCA_RUNNER {
            if confined {
                check_broca_forwarding(&spec)
            } else {
                check_broca_head_forwarding(&spec)
            }
        } else {
            Ok(())
        };
        let mut plan = checked
            .and_then(|()| build_plan(&spec))
            .map_err(|error| refuse(error.code(), error.to_string()))?;
        let plugins_listed_at = input.as_ref().and_then(|input| input.plugins_listed_at);
        // Scenario confinement changes tools, not ownership of the persona
        // revision served with this plan.
        plan.catalog_guard = input.map(|input| input.guard);
        crate::runner_head::select_plan_model(&mut plan, describe, model)?;
        spec.system_text_facts
            .set_harness(runner_module, &scope.harness, describe)
            .and_then(|()| {
                spec.system_text_facts
                    .decorate(&mut plan, Some(&model.plan_model()))
            })
            .map_err(|error| refuse(error.code(), error.to_string()))?;
        self.project_head_plan_cache(&mut plan, root, describe, probe)
            .await?;
        self.ensure_plugins_unchanged(&scope.agent_id, plugins_listed_at)?;
        Ok(plan)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agent_configuration::test_support::use_plugin_fixture;
    use crate::fetch_plan::{
        plan::{ComposedTool, PlanItem, ToolItem},
        preflight::ManifestCache,
        production::SubcPreflightPort,
    };

    #[tokio::test]
    async fn configured_plan_is_unchanged_by_a_plugin_grant() {
        const AGENT: &str = "agent_plugin_fixture";
        const PACKAGE: &str = "@cortexkit/plugin-notion";
        const TAG: &str = "plugin:cortexkit.notion/v1";
        let runtime = crate::manager_runtime::tests::runtime();
        let root = runtime.data_dir().unwrap();
        let mut port = SubcPreflightPort::new("unused");
        port.test_call = Some(Box::new(|_, _, _| {
            panic!("the plan must not request plugin tools")
        }));
        let preflighter = Preflighter::new(Arc::new(ManifestCache::new()), port, "test");
        let modules =
            [json!({"module_id":"plexus","capabilities":{"provides":["tool-provider/v1"]}})];
        let scope = HeadScope {
            agent_id: AGENT.into(),
            session_id: "head-session".into(),
            harness: "opencode".into(),
            scope_ref: "head-scope".into(),
            scope_epoch: 1,
            attributes: Default::default(),
        };
        let spec = PlanSpec {
            tool_items: vec![ToolItem {
                item: PlanItem::new("plexus", "head", json!({"tools":["code_search"]})),
                tools: vec![ComposedTool::new("code_search", &["code.search.public/v1"])],
            }],
            ..Default::default()
        };
        let expected = build_plan(&spec).unwrap();
        let _grant = use_plugin_fixture(|request| {
            assert_eq!(request["params"]["agent_id"], AGENT);
            match request["method"].as_str() {
                Some("plugin_access.list") => Ok(json!({"result":{"plugins":[
                    {"package":PACKAGE,"state":"granted","tag":TAG}
                ]}})),
                Some("plugin_access.get") => Ok(json!({"result":{"state":"granted"}})),
                _ => panic!("unexpected plugin access request: {request}"),
            }
        });
        let plan = runtime
            .finish_configured_head_plan(
                spec,
                &preflighter,
                &modules,
                root,
                &scope,
                "runner",
                &json!({}),
                &crate::runner_head::ModelRef {
                    provider: "provider".into(),
                    model: "model".into(),
                    variant: None,
                    service_tier: None,
                },
                false,
                false,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(plan.value, expected.value);
        assert_eq!(plan.identity, expected.identity);
    }
}
