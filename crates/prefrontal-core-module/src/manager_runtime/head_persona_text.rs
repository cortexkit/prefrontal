use super::*;
use crate::runner_head_runtime::option_store_error;
#[cfg(any(test, feature = "test-support"))]
use crate::runner_head_runtime::HeadPersonaOptions;
use prefrontal_core_store::agent_configuration::PersonaOptionValues;

impl ManagerRuntime {
    pub(crate) fn persona_cutover_unavailable(
        agent: &str,
        error: impl std::fmt::Debug,
    ) -> subc_protocol::ErrorBody {
        tracing::warn!(agent, ?error, "head persona cutover is not ready");
        subc_protocol::ErrorBody::new(
            "persona_unavailable",
            "Prefrontal can't serve this Alfonso's persona right now, so nothing was sent. Try again in a minute. If it keeps failing, set the Alfonso's persona again.",
        )
    }

    pub(crate) fn gate_head_persona_cutover(
        &self,
        agent: &str,
        activate: bool,
    ) -> Result<bool, subc_protocol::ErrorBody> {
        use crate::persona::ledger::local_upgrade::{
            check_local_persona_available, head_has_retired_direct_revision,
        };
        let unavailable = |error| Self::persona_cutover_unavailable(agent, error);
        check_local_persona_available(&self.store, agent).map_err(unavailable)?;
        if !head_has_retired_direct_revision(&self.store, agent).map_err(unavailable)? {
            return Ok(true);
        }
        if !activate {
            return Ok(false);
        }
        Err(Self::persona_cutover_unavailable(
            agent,
            "active revision is retired",
        ))
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn head_message_tool(
        &self,
        agent_id: &str,
        activate_if_needed: bool,
    ) -> Result<Option<String>, subc_protocol::ErrorBody> {
        let Some(revision) = self.head_message_revision(agent_id, activate_if_needed)? else {
            return Ok(None);
        };
        let saved = self
            .store
            .agent_persona_options(agent_id)
            .map_err(option_store_error)?;
        let options = HeadPersonaOptions::resolve(Some(&revision.payload_json), &saved)?;
        Ok(Some(options.message_tool.as_str().to_owned()))
    }

    pub(crate) fn head_message_revision(
        &self,
        agent_id: &str,
        activate_if_needed: bool,
    ) -> Result<Option<prefrontal_core_store::PersonaRevisionRecord>, subc_protocol::ErrorBody>
    {
        if !self.gate_head_persona_cutover(agent_id, activate_if_needed)? {
            return Ok(None);
        }
        let revision = crate::persona::ledger::applied_head_revision(&self.store, agent_id)
            .map_err(|error| subc_protocol::ErrorBody::new(error.code, error.message))?;
        let Some(hash) = revision else {
            return if activate_if_needed {
                Err(subc_protocol::ErrorBody::new(
                    "persona_not_ready",
                    "This Fonso's persona isn't applied to its plan yet. It's served with the plan once the Fonso starts.",
                ))
            } else {
                Ok(None)
            };
        };
        self.store
            .persona_revision(&hash)
            .map_err(option_store_error)
    }

    /// Serve the authenticated head's active persona text to `tool.catalog`,
    /// rendered for the model and tool choices named in its plan.
    ///
    /// Every fetch renders afresh, so the turn-start `digest_only` check sees a
    /// persona edit. The serve is recorded under a correlation naming the
    /// scope, its epoch, the model and the material hash: a fetch that serves the bytes
    /// already recorded for this scope writes nothing, so an unchanged persona
    /// costs no store write per turn start. Returns the text and the
    /// resolution's identity (`source_revision_hash`, `context_hash`) plus
    /// digests for workspace guidance and the system appendix when present.
    pub fn head_persona_system_text(
        &self,
        agent_id: &str,
        scope: &prefrontal_core_store::session_scope::SessionScopeRow,
        model: &crate::forwarding_provider::system_text::TextModel,
        composed_tools: &[String],
        selection: Option<&crate::fetch_plan::head_selection::HeadSelection>,
    ) -> Result<(String, Value), ManagerOpError> {
        self.head_persona_system_text_from_plan(
            agent_id,
            scope,
            model,
            composed_tools,
            selection,
            None,
        )
    }

    pub(crate) fn head_persona_system_text_from_plan(
        &self,
        agent_id: &str,
        scope: &prefrontal_core_store::session_scope::SessionScopeRow,
        model: &crate::forwarding_provider::system_text::TextModel,
        composed_tools: &[String],
        selection: Option<&crate::fetch_plan::head_selection::HeadSelection>,
        plan_options: Option<&PersonaOptionValues>,
    ) -> Result<(String, Value), ManagerOpError> {
        // A head can change models mid-scope, so record the rendered model too.
        let model_label = match &model.variant {
            Some(variant) => format!("{}/{}/{variant}", model.provider, model.id),
            None => format!("{}/{}", model.provider, model.id),
        };
        let serve_key = format!(
            "system-text:{}:{}:{model_label}",
            scope.scope_ref, scope.scope_epoch
        );

        let agent = self
            .store
            .get_agent_row(agent_id)
            .map_err(|error| ManagerOpError {
                code: "store_error",
                message: error.to_string(),
            })?
            .ok_or_else(|| ManagerOpError {
                code: "persona_role_unresolved",
                message: format!("agent {agent_id} is not registered"),
            })?;
        let candidate = crate::runner_head_refresh::candidate_persona(agent_id);
        if candidate.is_none() {
            self.gate_head_persona_cutover(agent_id, true)
                .map_err(|error| ManagerOpError {
                    code: "persona_unavailable",
                    message: error.message,
                })?;
        }
        let revision = match &candidate {
            Some(revision) => Some(revision.role.clone()),
            None => self
                .head_message_revision(agent_id, true)
                .map_err(|error| ManagerOpError {
                    code: "persona_not_ready",
                    message: error.message,
                })?
                .map(|revision| revision.role),
        };
        let role = revision.as_deref().ok_or_else(|| ManagerOpError {
            code: "persona_not_ready",
            message: "This Fonso's persona isn't applied to its plan yet. It's served with the plan once the Fonso starts.".into(),
        })?;
        // Only names in the persona tool vocabulary enter the context, as on
        // a Broca worker's role (`role_persona_tools`).
        let tools: Vec<&str> = composed_tools
            .iter()
            .map(String::as_str)
            .filter(|name| *name == "say" || crate::persona::tool_names::is_frozen_tool(name))
            .collect();
        // Workspace persona layers follow the project's placement, not the
        // agent row's stored workspace_id (often the project id).
        let placed_workspace = self
            .store
            .agent_placement_workspace(&agent)
            .map_err(|error| ManagerOpError {
                code: "store_error",
                message: error.to_string(),
            })?;
        let mut context = crate::persona::context::dispatch_context(
            head_persona_identity::head_persona_context_inputs(
                role,
                model,
                &tools,
                agent.project_id.as_deref(),
                placed_workspace.as_deref(),
                scope.harness,
            ),
        );
        context["agent"]["name"] = json!(agent.name);
        context["agent"]["agent_id"] = json!(agent_id);
        let params = json!({
            "context_version": crate::persona::context::v2::PERSONA_CONTEXT_V2,
            "kind": "agent",
            "target": { "kind": "agent", "role": role, "agent_id": agent_id },
            "context": context,
            // Parsing needs a correlation; the serve itself is recorded under
            // `serve_key` plus the material hash (see above).
            "correlation": { "invocation_id": serve_key },
        });
        let mut facts = self.resolve_persona_runtime_facts(&params, None);
        facts.capabilities = selection.map(|selection| selection.render_capabilities());
        let identity = self.head_persona_identity(&agent)?;
        let response = if let Some(revision) = &candidate {
            crate::persona::ops::render_candidate_head_material(
                &params,
                &self.store,
                Some(&facts),
                identity,
                revision,
                plan_options,
            )
        } else {
            crate::persona::ops::scoped_head_material(
                agent_id,
                &params,
                &self.store,
                Some(&facts),
                Some(identity),
                plan_options,
                |material_hash| format!("{serve_key}:{material_hash}"),
            )
        }
        .map_err(|error| ManagerOpError {
            code: error.code,
            message: error.message,
        })?;
        let mut text = response["bytes_utf8"]
            .as_str()
            .ok_or_else(|| ManagerOpError {
                code: "persona_role_unresolved",
                message: "persona material carried no text".to_string(),
            })?
            .to_string();
        let mut source = json!({
            "source_revision_hash": response["source_revision_hash"],
            "context_hash": response["context_hash"],
        });
        if let Some(document) = agent.project_id.as_deref().and_then(|project_id| {
            use crate::persona::workspace_prompt::{current_document, workspace_root_for_project};
            current_document(workspace_root_for_project(project_id))
        }) {
            if document.addresses(crate::persona::workspace_prompt::WorkspaceAudience::Head) {
                text.push_str(&document.section());
                source["workspace_prompt_sha256"] = json!(document.digest);
            }
        }
        if let Some(appendix) = self
            .store
            .runner_head_system_append(agent_id)
            .map_err(|error| ManagerOpError {
                code: "store_error",
                message: error.to_string(),
            })?
        {
            text.push_str("\n\n");
            text.push_str(&appendix);
            // The source feeds the preflight digest, which names every input
            // of this text. The appendix is one of them, so a changed rule
            // must change the digest.
            source["system_append_sha256"] = json!(crate::persona::revision::sha256_hex_bytes(
                appendix.as_bytes()
            ));
        }
        if let Some(selection) = selection {
            selection.append_pins_with_tools(&mut text, |tool| {
                composed_tools.iter().any(|name| name == tool)
            });
        }
        Ok((text, source))
    }
}
