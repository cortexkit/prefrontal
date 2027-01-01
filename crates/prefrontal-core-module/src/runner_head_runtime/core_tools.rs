use std::path::Path;

use serde_json::Value;
use subc_protocol::ErrorBody;

use super::{refuse, HeadPersonaOptions};
use crate::fetch_plan::plan::PlanSpec;
use crate::flow_relay::HeadScope;
use crate::forwarding_provider::ServedTools;
use crate::manager_runtime::ManagerRuntime;
use crate::runner_head_tools::{OMIT_HEAD_TOOLS_PARAM, WORKSPACE};

impl ManagerRuntime {
    // The runner does not load core's OpenCode plugin, so core's tool item
    // serves the head's core tools directly.
    pub(crate) async fn compose_runner_core_tools(
        &self,
        spec: &mut PlanSpec,
        modules: &[Value],
        root: &Path,
        agent: &str,
        probe: bool,
        relay_web_search: bool,
        capabilities: &Value,
        persona: &HeadPersonaOptions,
    ) -> Result<ServedTools, ErrorBody> {
        let served = self
            .runner_core_tools(self.runner_head_catalog_cache.served(modules), root)
            .await?;
        let mut omitted = self.runner_head_tool_omissions(agent, probe)?;
        for tool in persona.tool_groups.omitted_tools(persona.has_reply_option) {
            if !omitted.contains(&tool) {
                omitted.push(tool);
            }
        }
        if ["ask", "board", "work"]
            .iter()
            .all(|tool| omitted.contains(tool))
        {
            // A person may choose a persona without them, but a persona package that forgot to
            // name them looks the same from the outside: the head just never asks or delegates.
            tracing::info!(
                agent_id = agent,
                "this Fonso's persona names none of the tools for questions, its board and delegated work, so it gets none of them"
            );
        }
        crate::runner_head_tools::use_runner_head_tools_with_selection(
            spec,
            &served,
            relay_web_search,
            Some(persona.message_tool.as_str()),
            persona.message_tools_by_tag(),
            Some((&self.runner_head_catalog_cache, capabilities)),
            &omitted,
            persona.tool_groups.meetings(),
        )
        .map_err(|error| refuse("runner_head_plan_unavailable", error.to_string()))?;
        Ok(served)
    }

    fn runner_head_tool_omissions(
        &self,
        agent: &str,
        probe: bool,
    ) -> Result<Vec<&'static str>, ErrorBody> {
        let mut omitted = Vec::new();
        if probe
            || !self
                .store
                .hire_tool_allowed(agent)
                .map_err(|error| refuse("runner_head_plan_unavailable", error.to_string()))?
        {
            omitted.push("hire");
        }
        if !self
            .store
            .workspace_tool_allowed(agent)
            .map_err(workspace_catalog_error)?
        {
            omitted.push(WORKSPACE);
        }
        Ok(omitted)
    }

    /// Old or altered plan parameters cannot restore tools the head may not use.
    fn scope_runner_head_catalog(
        &self,
        request: &mut Value,
        agent: Option<&str>,
    ) -> Result<(), ErrorBody> {
        let ineligible = match agent {
            Some(agent) => {
                let probe = self
                    .store
                    .runner_head_is_probe(agent)
                    .map_err(|error| refuse("runner_head_plan_unavailable", error.to_string()))?;
                self.runner_head_tool_omissions(agent, probe)?
            }
            None => vec!["hire", WORKSPACE],
        };
        if ineligible.is_empty() {
            return Ok(());
        }
        if let Some(request) = request.as_object_mut() {
            let params = request
                .entry("params")
                .or_insert_with(|| serde_json::json!({}));
            if let Some(params) = params.as_object_mut() {
                let omitted = params
                    .entry(OMIT_HEAD_TOOLS_PARAM)
                    .or_insert_with(|| serde_json::json!([]));
                if let Some(names) = omitted.as_array_mut() {
                    for tool in ineligible {
                        if !names.iter().any(|name| name == tool) {
                            names.push(Value::from(tool));
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Answer a runner-head catalog request for the head's own runner, under
    /// the head's scope.
    pub(super) async fn runner_head_core_catalog(
        &self,
        head: &HeadScope,
        root: &Path,
        mut request: Value,
        runner_capabilities: &Value,
    ) -> Result<Value, ErrorBody> {
        use crate::forwarding_provider::{
            self,
            system_text::{TextFetch, TextRoute},
        };
        use subc_protocol::scope::{ScopeKind, ScopeStamp};
        let owner = subc_protocol::Principal::Reserved {
            module_id: crate::fetch_plan::plan::CORE_PROVIDER.into(),
        };
        let stamp = ScopeStamp::new(
            owner.clone(),
            head.scope_ref.clone(),
            head.scope_epoch,
            ScopeKind::Head,
        )
        .with_attributes(head.attributes.clone())
        .with_owner_authorized(true);
        let modules = self
            .daemon_catalog_modules()
            .await
            .map_err(|error| refuse(&error.code, error.message))?;
        let mut served = self.runner_head_catalog_cache.served(&modules);
        if request["preset"] == crate::runner_head_tools::PRESET {
            served = self.runner_core_tools(served, root).await?;
            self.scope_runner_head_catalog(&mut request, head.attributes.agent_id.as_deref())?;
        }
        let scope = |scope_ref: &str| {
            self.store
                .session_scope_for_ref(scope_ref)
                .map_err(|error| error.to_string())
        };
        let fetch = TextFetch {
            route: TextRoute {
                carrier: Some(&owner),
                stamp: Some(&stamp),
            },
            core_module_id: crate::fetch_plan::plan::CORE_PROVIDER,
            scope: &scope,
            rendering_carriers: &|_| Vec::new(),
            source: &CorePlanText(self),
        };
        // Core owns this head's scope. Use the same authorization, persona
        // resolution, catalog shaping and digest as the runner's tool route.
        let answer = || {
            forwarding_provider::answer_catalog_offering_cached(
                &request,
                &served,
                Some(&fetch),
                true,
                Some((&self.runner_head_catalog_cache, runner_capabilities)),
            )
        };
        if tokio::runtime::Handle::current().runtime_flavor()
            == tokio::runtime::RuntimeFlavor::MultiThread
        {
            tokio::task::block_in_place(answer)
        } else {
            answer()
        }
    }

    /// Apply project settings and head eligibility on the runner's tool route.
    pub fn runner_head_route_tools(
        &self,
        served: &ServedTools,
        request: &mut Value,
        agent: &str,
        root: &Path,
    ) -> Result<ServedTools, ErrorBody> {
        self.scope_runner_head_catalog(request, Some(agent))?;
        let settings = self.core_config_files();
        let config = settings
            .latest(Some(root))
            .map_err(|refusal| ErrorBody::new(refusal.token(), refusal.message()))?;
        Ok(served
            .clone()
            .with_runner_head_remote_tools(settings.allows_remote_tools(&config))
            .with_runner_head_config(config))
    }

    pub(super) async fn runner_core_tools(
        &self,
        served: ServedTools,
        root: &Path,
    ) -> Result<ServedTools, ErrorBody> {
        let settings = self.core_config_files();
        let config = settings.wire_effective_for_root(root).await?;
        Ok(served
            .with_runner_head_remote_tools(settings.allows_remote_tools(&config))
            .with_runner_head_config(config))
    }
}

struct CorePlanText<'a>(&'a ManagerRuntime);

impl crate::forwarding_provider::system_text::SystemTextSource for CorePlanText<'_> {
    fn resolve(
        &self,
        subject: &crate::forwarding_provider::system_text::TextSubject,
        composed_tools: &[String],
    ) -> Result<crate::forwarding_provider::system_text::ResolvedText, ErrorBody> {
        use crate::forwarding_provider::system_text::{ResolvedText, TextSubject};

        if let TextSubject::Head {
            agent_id,
            row,
            model,
            selection,
            options,
            ..
        } = subject
        {
            // These options come from core's plan, not from a runner's request.
            self.0
                .head_persona_system_text_from_plan(
                    agent_id,
                    row,
                    model,
                    composed_tools,
                    selection.as_ref(),
                    options.as_ref(),
                )
                .map(|(text, source)| ResolvedText { text, source })
                .map_err(|error| ErrorBody::new(error.code, error.message))
        } else {
            crate::forwarding_provider::system_text::SystemTextSource::resolve(
                self.0,
                subject,
                composed_tools,
            )
        }
    }
}

pub(super) fn stamp_persona_options(spec: &mut PlanSpec, persona: &HeadPersonaOptions) {
    if let Some(item) = spec
        .system_text_items
        .iter_mut()
        .find(|item| prefrontal_core::is_self(&item.provider))
    {
        use crate::forwarding_provider::system_text::{MESSAGE_TOOL_PARAM, OPTIONS_PARAM};
        item.params
            .insert(OPTIONS_PARAM.into(), serde_json::json!(persona.values));
        if !persona.message_tools_by_tag() {
            item.params.insert(
                MESSAGE_TOOL_PARAM.into(),
                serde_json::json!(persona.message_tool),
            );
        }
    }
}

fn workspace_catalog_error(error: prefrontal_core_store::CoreStoreError) -> ErrorBody {
    tracing::warn!(%error, "workspace tool catalog eligibility read failed");
    refuse(
        "runner_head_plan_unavailable",
        "Prefrontal couldn't check whether this head may see the workspace tool, so it can't list its tools now. Try again in a minute.",
    )
}

#[cfg(test)]
mod persona_option_tests {
    use super::*;
    use crate::fetch_plan::plan::{build_plan, FetchPlan, PlanItem, CORE_PROVIDER};
    use crate::forwarding_provider::system_text::{
        SystemTextSource, TextModel, TextSubject, MESSAGE_TOOL_PARAM, OPTIONS_PARAM,
    };
    use prefrontal_core_store::{
        agent_configuration::{ApplyAgentConfiguration, ConfigurationActor},
        runner_head::RunnerHeadBinding,
        PersonaActivationInput, PersonaPointerWrite,
    };
    use serde_json::json;

    async fn compose(
        runtime: &ManagerRuntime,
        agent: &str,
        root: &Path,
        options: &HeadPersonaOptions,
        probe: bool,
    ) -> FetchPlan {
        let mut spec = PlanSpec {
            system_text_items: vec![PlanItem::new(CORE_PROVIDER, "head", json!({}))],
            ..Default::default()
        };
        super::super::option_delivery::stamp(&mut spec, options);
        runtime
            .compose_runner_core_tools(
                &mut spec,
                &[],
                root,
                agent,
                probe,
                false,
                &json!([]),
                options,
            )
            .await
            .unwrap();
        if probe {
            crate::scenario::confine_plan(&mut spec);
        }
        build_plan(&spec).unwrap()
    }

    fn assert_style(plan: &FetchPlan, style: &str, tool: &str, excluded: &str) {
        assert_eq!(
            plan.value["system_text_items"][0]["params"][OPTIONS_PARAM],
            json!({"reply_style": style})
        );
        assert_eq!(
            plan.value["system_text_items"][0]["params"][MESSAGE_TOOL_PARAM],
            tool
        );
        assert_eq!(
            plan.value["tool_items"][0]["params"][MESSAGE_TOOL_PARAM].as_str(),
            (tool == "say").then_some("say")
        );
        assert!(
            plan.tool_names.contains(&tool.to_owned()),
            "{:?}",
            plan.tool_names
        );
        assert!(
            !plan.tool_names.contains(&excluded.to_owned()),
            "{:?}",
            plan.tool_names
        );
    }

    #[tokio::test]
    async fn saved_reply_style_changes_probe_tool_and_render_cache_without_mutating_the_captured_plan(
    ) {
        use crate::persona_selection_test_support::{package_pin, publish_catalog};
        use prefrontal_base::persona::catalog::loader::DEFAULT_HEAD_PERSONA;

        let runtime = crate::manager_runtime::tests::runtime();
        let agent = super::super::persona_option_test_head(&runtime);
        let store = &runtime.store;
        let root = runtime.data_dir().unwrap();
        let pin = package_pin(root, json!({
            "schema":"ck-package/v1", "name":DEFAULT_HEAD_PERSONA, "version":"1.0.0", "kind":"persona",
            "summary":"Test reply styles", "license":"MIT", "source":"https://example.test/personas",
            "requires":{"capabilities":[],"packages":{}},
            "body":{"prompt":"prompt.jinja","capabilities":[],"skills":[],"flows":[],"options":[{
                "id":"reply_style", "title":"Replies", "default":"while_working", "values":[
                    {"id":"while_working", "title":"While working", "message_tool":"say"},
                    {"id":"end_of_turn", "title":"At the end", "message_tool":"notify"}
                ]
            }]}
        }), None, "{% if options.reply_style == 'while_working' %}Fixture speaks now.{% else %}Fixture waits.{% endif %}", true);
        publish_catalog(&runtime, root, &[pin]).await;
        let (input, captured) = runtime
            .capture_runner_head_persona(&agent, root, false)
            .unwrap();
        let revision = input.unwrap().guard.persona.unwrap();
        let target = format!("agent:{agent}");
        store
            .commit_persona_activation(&PersonaActivationInput {
                actor_subject: "operator".into(),
                actor_id: "test".into(),
                selector: target.clone(),
                reason: "activate the first plan's revision".into(),
                created_at: 2,
                changes: vec![PersonaPointerWrite {
                    target,
                    role: revision.role.clone(),
                    source_revision_hash: revision.source_revision_hash.clone(),
                }],
                expected_active: None,
                revisions: vec![revision.clone()],
                renders: vec![],
                fail_after_pointer_writes: None,
            })
            .unwrap();
        assert!(runtime.head_message_tool(&agent, false).unwrap().is_none());
        store
            .apply_agent_configuration_with_options(
                ApplyAgentConfiguration {
                    agent_id: &agent,
                    persona_id: DEFAULT_HEAD_PERSONA,
                    persona_incarnation: runtime
                        .installed_packages()
                        .persona_pin(DEFAULT_HEAD_PERSONA)
                        .unwrap()
                        .incarnation
                        .as_deref(),
                    expected_revision: 0,
                    updated_at_ms: 3,
                    updated_by: ConfigurationActor::Person,
                    request_key: "save-style",
                    changes: &[],
                },
                &[("reply_style".into(), "end_of_turn".into())].into(),
                &|| Ok(()),
            )
            .unwrap();
        runtime.check_configured_head_ready(&agent).unwrap();

        let first = compose(&runtime, &agent, root, &captured, false).await;
        assert_style(&first, "while_working", "say", "notify");
        let (configuration, probe) = runtime
            .capture_runner_head_persona(&agent, root, true)
            .unwrap();
        assert_eq!(
            configuration
                .unwrap()
                .guard
                .persona
                .unwrap()
                .source_revision_hash,
            revision.source_revision_hash
        );
        let second = compose(&runtime, &agent, root, &probe, true).await;
        assert_style(&second, "end_of_turn", "notify", "say");

        let bind = |plan: &FetchPlan| {
            store
                .record_runner_head_plan(
                    &RunnerHeadBinding {
                        agent_id: agent.clone(),
                        runner_module: "thalamus-harness".into(),
                        harness: "opencode2".into(),
                        native_session: "ses_options".into(),
                        project_root: root.display().to_string(),
                        model: json!({"provider":"openai", "model":"gpt-5"}),
                        plan: plan.value.clone(),
                        plan_identity: plan.identity.clone(),
                        host_started_at_ms: Some(4),
                        adopted_at_ms: Some(4),
                    },
                    4,
                )
                .unwrap();
            store
                .mark_runner_head_adopted(&agent, &plan.identity, 4)
                .unwrap();
        };
        bind(&first);
        store.register_head_session_scope(&agent, 4).unwrap();
        let subject = TextSubject::Head {
            agent_id: agent.clone(),
            row: store.session_scope_for_agent(&agent).unwrap().unwrap(),
            model: TextModel {
                provider: "openai".into(),
                id: "gpt-5".into(),
                variant: None,
            },
            selection: None,
            options: Some(captured.values.clone()),
            revision: None,
        };
        // Keep all other render inputs identical; only options should split the cache.
        let before = runtime.resolve(&subject, &[]).unwrap();
        assert!(before.text.contains("Fixture speaks now."));
        let mut candidate = subject.clone();
        if let TextSubject::Head { options, .. } = &mut candidate {
            *options = Some(probe.values.clone());
        }
        let proposed = CorePlanText(&runtime).resolve(&candidate, &[]).unwrap();
        assert!(proposed.text.contains("Fixture waits."));
        assert_eq!(runtime.resolve(&subject, &[]).unwrap(), before);

        bind(&second);
        // An external fetch echoing the previous style still uses the bound plan.
        let after = runtime.resolve(&subject, &[]).unwrap();
        assert_eq!(after, proposed);
        assert_eq!(runtime.resolve(&subject, &[]).unwrap(), after);
        assert_eq!(
            before.source["source_revision_hash"],
            after.source["source_revision_hash"]
        );
        assert_ne!(before.source["context_hash"], after.source["context_hash"]);
        for material in [before, after] {
            let cached = store
                .persona_render(
                    &revision.source_revision_hash,
                    material.source["context_hash"].as_str().unwrap(),
                )
                .unwrap()
                .unwrap();
            assert_eq!(cached.bytes_utf8, material.text);
        }
    }
}
