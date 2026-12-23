use super::*;

impl ManagerRuntime {
    pub(crate) fn frozen_sidekick_program_tools(
        &self,
        session: &str,
    ) -> Option<Vec<crate::codemode_scope::sidekick_run::FrozenTool>> {
        let tools = self.sidekick_tools.get(session)?;
        let fetch = tools
            .plan_fetch
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        fetch.as_ref()?.program_tools.clone()
    }

    /// Serve a tool call that a sidekick session's codemode program sent
    /// through Basal, when `stamp` is such a program's run scope. `None` for
    /// any other call, which core's tool route then serves as usual.
    pub async fn sidekick_program_tool_call(
        &self,
        route: crate::codemode_scope::sidekick_run::Route<'_>,
        name: &str,
        arguments: &Value,
        schema_pin: &Value,
        keepalive: Option<Arc<dyn crate::call_keepalive::Keepalive>>,
    ) -> Option<Result<Value, subc_protocol::ErrorBody>> {
        self.core_ctx
            .head_tools
            .sidekick_program_tool_call(route, name, arguments, schema_pin, now_ms(), keepalive)
            .await
    }

    #[cfg(feature = "test-support")]
    pub fn register_sidekick_reader_for_test(&self, session: &str, root: PathBuf) -> impl Drop {
        let (binding, tools) = self.sidekick_tools.bind(
            session.to_string(),
            root,
            None,
            Lane::Map,
            "catalog-test".into(),
            0,
            crate::sidekick::lanes::default_map_inline_tokens(&[]),
        );
        *tools.plan_fetch.lock().unwrap() = Some(lane_plan::LanePlanFetch {
            role: "sidekick.map".into(),
            core_params: serde_json::Map::new(),
            catalog_tools: crate::forwarding_provider::reader_tools::NAMES
                .iter()
                .map(|name| {
                    use cortexkit_role_tool_provider::catalog::{schema_digest, CatalogTool};
                    let declaration = crate::forwarding_provider::reader_tools::descriptor(name);
                    let schema = declaration["schema"].clone();
                    serde_json::to_value(CatalogTool::new(
                        *name,
                        schema_digest(&schema).unwrap(),
                        crate::forwarding_provider::TOOL_SEMANTICS,
                        schema,
                    ))
                    .unwrap()
                })
                .collect(),
            role_text: "Frozen sidekick reader instructions".into(),
            role_source: json!({"source_revision_hash":"frozen-reader"}),
            program_tools: None,
        });
        binding
    }

    /// A registered reader keeps its admitted checkout even on a folderless route.
    pub fn sidekick_reader_root(&self, route_session: &str) -> Option<PathBuf> {
        let session = crate::llm_runner_consumer::unwrap_broca_session(route_session);
        self.sidekick_tools
            .get(session)
            .map(|tools| tools.root.clone())
    }

    /// Run core reader tools with history bound to the same admitted directory
    /// as the sidekick session's file tools, not its caller's project route.
    pub async fn reader_tool_call(
        &self,
        route_session: &str,
        route_root: &Path,
        name: String,
        arguments: Value,
    ) -> Result<ReaderOutcome, ReaderOutcome> {
        self.reader_tool_call_with_keepalive(route_session, route_root, name, arguments, None)
            .await
    }

    pub async fn reader_tool_call_with_keepalive(
        &self,
        route_session: &str,
        route_root: &Path,
        name: String,
        arguments: Value,
        keepalive: Option<Arc<dyn crate::call_keepalive::Keepalive>>,
    ) -> Result<ReaderOutcome, ReaderOutcome> {
        use crate::forwarding_provider::reader_tools::ReaderScope;
        let binding = if crate::forwarding_provider::reader_tools::NAMES.contains(&name.as_str()) {
            let session = crate::llm_runner_consumer::unwrap_broca_session(route_session);
            match self.sidekick_tools.get(session) {
                Some(tools) if tools.launch_granted => {
                    Some((tools.root.clone(), ReaderScope::LaunchGrant))
                }
                Some(tools) => Some((tools.root.clone(), ReaderScope::Bound)),
                None if session.starts_with("sidekick-") => {
                    return Err(format!(
                        "{name} can't tell which checkout this session reads, so it read nothing. It would otherwise read {}. This is a core defect; report it.",
                        route_root.display()
                    ).into());
                }
                None => None,
            }
        } else {
            None
        };
        let (root, scope) =
            binding.unwrap_or_else(|| (route_root.to_path_buf(), ReaderScope::Route));
        crate::forwarding_provider::reader_tools::execute_tool_call(
            self.store.clone(),
            root,
            name,
            arguments,
            scope,
            keepalive,
        )
        .await
    }

    /// Serve one `changed_text` call from the Broca session `route_session`.
    /// Returns a typed presentation, separate from the original structured data.
    pub async fn sidekick_changed_text_call(
        &self,
        route_session: &str,
        arguments: Value,
        keepalive: Option<Arc<dyn crate::call_keepalive::Keepalive>>,
    ) -> Result<ReaderOutcome, ReaderOutcome> {
        let session = crate::llm_runner_consumer::unwrap_broca_session(route_session);
        let tools = self.sidekick_tools.get(session);
        let Some((tools, attempt)) = tools.as_ref().and_then(|tools| {
            tools
                .attempt
                .as_ref()
                .map(|attempt| (tools, attempt.clone()))
        }) else {
            return Err(format!(
                "changed_text is served only to sidekick sessions with capture state core opens; session {session} is not one"
            ).into());
        };
        if let Some(result) = attempt.continue_result(&arguments) {
            return result;
        }
        let args = arguments.clone();
        let calling_attempt = attempt.clone();
        use crate::call_keepalive::blocking::{self, Failure};
        let result = match blocking::run(CHANGED_TEXT_CALL_DEADLINE, keepalive, move || {
            calling_attempt.call_json(args)
        })
        .await
        {
            Ok(result) => result,
            Err(Failure::Join(error)) => return Err(format!("changed_text failed: {error}").into()),
            Err(Failure::Deadline) => {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] sidekick changed_text_timeout session={session} elapsed_ms={}",
                    CHANGED_TEXT_CALL_DEADLINE.as_millis()
                );
                Err(crate::changed_text::Refusal::new(
                "changed_text_timeout",
                format!(
                    "changed_text did not finish within {} s; Git may be blocked on this checkout. Retry once; if it fails again, tell the caller the changes could not be read",
                    CHANGED_TEXT_CALL_DEADLINE.as_secs()
                ),
            ))
            }
        };
        tools.record(&arguments, &result);
        match result {
            Ok(reply) => attempt.render_result(&reply).map_err(Into::into),
            Err(refusal) => Err(attempt.render_error(&refusal)?),
        }
    }
}
