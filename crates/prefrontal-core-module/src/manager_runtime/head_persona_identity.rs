use prefrontal_core_store::{agent_registry::AgentRow, session_scope::ScopeHarness};
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

use super::{ManagerOpError, ManagerRuntime};
use crate::forwarding_provider::system_text::TextModel;
use crate::persona::context::{DispatchContextInputs, HeadPersonaAgent};

pub fn head_persona_context_inputs<'a>(
    role: &'a str,
    model: &'a TextModel,
    tools: &'a [&'a str],
    project_id: Option<&'a str>,
    workspace_id: Option<&'a str>,
    harness: ScopeHarness,
) -> DispatchContextInputs<'a> {
    let harness_id = match harness {
        ScopeHarness::Broca => "broca",
        ScopeHarness::Pi => "pi",
        _ => "opencode",
    };
    DispatchContextInputs {
        role,
        workload: "alfonso",
        provider: Some(&model.provider),
        model_id: Some(&model.id),
        variant: model.variant.as_deref(),
        model_family: None,
        tools,
        mcp: &[],
        project_id,
        workspace_id,
        iq: 100,
        eq: 90,
        harness_override: Some(harness_id),
        substrate_project_id: None,
    }
}

impl ManagerRuntime {
    pub(crate) fn persona_preview_context(&self, agent: &AgentRow) -> Result<Value, ErrorBody> {
        use crate::fetch_plan::head_selection::{applied_head_plan, HeadSelection};
        use crate::persona::context::{dispatch_context, ContextTargetKind, PersonaContext};
        use crate::persona::{ops::hydrate_head_context, tool_names::is_frozen_tool};

        let unavailable = |error: &dyn std::fmt::Debug| {
            tracing::debug!(?error, "could not read head preview context");
            ErrorBody::new(
                "persona_unavailable",
                "This Fonso's context can't be read right now. Try again.",
            )
        };
        let id = &agent.agent_id;
        let binding = self
            .store
            .runner_head_binding(id)
            .map_err(|error| unavailable(&error))?;
        let plan = binding
            .as_ref()
            .map(|binding| applied_head_plan(&self.store, binding))
            .transpose()
            .map_err(|error| unavailable(&error))?;
        let scope = self
            .store
            .session_scope_for_agent(id)
            .map_err(|error| unavailable(&error))?;
        let harness = scope
            .filter(|scope| scope.removed_at.is_none())
            .map(|scope| scope.harness)
            .unwrap_or_else(|| {
                match binding
                    .as_ref()
                    .map(|binding| binding.harness.as_str())
                    .or_else(|| {
                        agent
                            .residence
                            .as_ref()
                            .map(|residence| residence.harness.as_str())
                    }) {
                    Some("broca") => ScopeHarness::Broca,
                    Some("pi") => ScopeHarness::Pi,
                    _ => ScopeHarness::OpenCode,
                }
            });
        // A runner can report a model change without replacing its tool plan.
        let model = self
            .store
            .head_model(id)
            .map_err(|error| unavailable(&error))?
            .map(|record| TextModel {
                provider: record.model.provider,
                id: record.model.model_id,
                variant: record.model.variant,
            })
            .or_else(|| model_from_selection(&plan.as_deref()?["model"]))
            .or_else(|| model_from_selection(&binding.as_ref()?.model))
            .unwrap_or_else(|| TextModel {
                provider: "unknown".into(),
                id: "unknown".into(),
                variant: None,
            });
        let plan_tools = plan
            .as_deref()
            .map(prefrontal_base::rich_ui_carrier::plan_tools)
            .unwrap_or_default();
        let tools: Vec<&str> = plan_tools
            .iter()
            .map(|tool| tool.name.as_str())
            .filter(|name| *name == "say" || is_frozen_tool(name))
            .collect();
        let workspace = self
            .store
            .agent_placement_workspace(agent)
            .map_err(|error| unavailable(&error))?;
        let role = crate::persona::catalog::loader::head_persona_role(agent.persona_ref.as_deref());
        let mut raw = dispatch_context(head_persona_context_inputs(
            &role,
            &model,
            &tools,
            agent.project_id.as_deref(),
            workspace.as_deref(),
            harness,
        ));
        raw["agent"]["name"] = json!(agent.name);
        raw["agent"]["agent_id"] = json!(id);
        let mut context = PersonaContext::parse(&raw, ContextTargetKind::Agent)
            .map_err(|error| unavailable(&error))?;
        let mut facts = self.resolve_persona_runtime_facts(&json!({"context":raw}), None);
        if let Some(plan) = plan.as_deref() {
            facts.capabilities = HeadSelection::from_plan(plan)
                .map_err(|error| unavailable(&error))?
                .map(|selection| selection.render_capabilities());
        }
        hydrate_head_context(
            &mut context,
            &self.store,
            Some(&facts),
            Some(
                self.head_persona_identity(agent)
                    .map_err(|error| unavailable(&error))?,
            ),
        )
        .map_err(|error| unavailable(&error))?;
        Ok(context.canonical_value())
    }

    pub(super) fn head_persona_identity(
        &self,
        agent: &AgentRow,
    ) -> Result<HeadPersonaAgent, ManagerOpError> {
        fn store_error(error: impl std::fmt::Display) -> ManagerOpError {
            ManagerOpError {
                code: "store_error",
                message: error.to_string(),
            }
        }

        let metadata = self
            .store
            .agent_hire_metadata(&agent.agent_id)
            .map_err(store_error)?;
        let supervisor_name = match metadata.supervisor_agent_id {
            Some(supervisor) => self
                .store
                .get_agent_row(&supervisor)
                .map_err(store_error)?
                // Nobody answers for a retired Fonso, so its reports don't name it.
                .filter(|row| row.terminal.is_none())
                .map(|row| row.name),
            None => None,
        };
        Ok(HeadPersonaAgent {
            role: agent.role,
            workspace_name: match (agent.role, agent.workspace_id.as_deref()) {
                (prefrontal_core_store::agent_registry::AgentRole::WorkspaceHead, Some(id)) => {
                    self.store.workspace_name(id).map_err(store_error)?
                }
                _ => None,
            },
            purpose: metadata.purpose,
            supervisor_name,
        })
    }
}

fn model_from_selection(selection: &Value) -> Option<TextModel> {
    Some(TextModel {
        provider: selection["provider"].as_str()?.into(),
        id: selection["model"].as_str()?.into(),
        variant: selection["variant"].as_str().map(str::to_owned),
    })
}
