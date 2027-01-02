use super::*;

impl ManagerRuntime {
    pub async fn stop_runner_head_session(
        &self,
        agent: &str,
        runner: &str,
        harness: &str,
        session: &str,
        params: cortexkit_role_llm_runner::stop_all::StopAllRequest,
    ) -> Result<cortexkit_role_llm_runner::stop_all::StopAllReply, CallError> {
        let params = serde_json::to_value(params).expect("stop request serializes");
        self.call_runner_head_session(agent, runner, harness, session, "session.stop_all", params)
            .await
    }

    /// Calls the runner of an agent's current chat under the chat's own scope. Refuses when the
    /// agent's chat is another one by now.
    pub async fn call_runner_head_session<T: serde::de::DeserializeOwned>(
        &self,
        agent: &str,
        runner: &str,
        harness: &str,
        session: &str,
        method: &str,
        params: Value,
    ) -> Result<T, CallError> {
        let binding = self
            .store
            .runner_head_route(agent)
            .map_err(|error| CallError::NotSent(error.into()))?
            .filter(|binding| {
                binding.runner_module == runner
                    && binding.harness == harness
                    && binding.native_session == session
            })
            .ok_or_else(|| {
                CallError::Module(refuse(
                    "runner_head_residence_changed",
                    "The agent's current chat changed.",
                ))
            })?;
        let not_sent = |error: ErrorBody| CallError::NotSent(error.message.into());
        let (port, _) = self
            .runner_head_port(
                agent,
                harness,
                session,
                Path::new(&binding.project_root),
                runner,
            )
            .await
            .map_err(not_sent)?;
        let options = CallOptions {
            timeout: Duration::from_secs(20),
            ..Default::default()
        };
        let handle = port
            .open_with_options(method, options.clone())
            .await
            .map_err(not_sent)?;
        let body = crate::message_marks::wire_body(method, params)
            .map_err(|error| CallError::NotSent(error.into()))?;
        let reply = port
            .consumer
            .request(&handle, body, options)
            .await
            .inspect_err(|error| {
                if !matches!(error, CallError::Module(_)) {
                    port.forget_connection();
                }
            })?;
        cortexkit_role_llm_runner::wire::read_reply(&reply)
            .map_err(|error| CallError::OutcomeUnknown(error.to_string().into()))
    }

    pub(super) async fn runner_head_port_for_scope(
        &self,
        head_scope: HeadScope,
        harness: &str,
        root: &Path,
        module: &str,
        shared: bool,
    ) -> Result<SubcRunnerHeadPort, ErrorBody> {
        let agent_id = head_scope.agent_id.as_str();
        let native_session = head_scope.session_id.as_str();
        crate::scope_owner::wait_scope_held(
            &head_scope.scope_ref,
            head_scope.scope_epoch,
            crate::scope_owner::SCOPE_SYNC_WAIT,
        )
        .await
        .map_err(|error| refuse(crate::scope_owner::SEND_SCOPE_NOT_SYNCED, error.to_string()))?;
        let selector = crate::outbound_scope::core_scope_selector(
            &head_scope.scope_ref,
            head_scope.scope_epoch,
            &head_scope.attributes,
            module,
        )
        .map_err(|error| error.error_body())?;
        let connect = || async {
            CatalogConsumer::connect(self.connection_file(), Default::default())
                .await
                .map_err(|error| {
                    refuse(
                        "runner_head_not_sent",
                        format!("connect to the daemon: {error}"),
                    )
                })
        };
        let (consumer, cached) = if shared {
            let key = RunnerHeadPortKey {
                agent_id: agent_id.to_owned(),
                scope_ref: head_scope.scope_ref.clone(),
                scope_epoch: head_scope.scope_epoch,
                module: module.to_owned(),
            };
            let connection = self.runner_head_ports.connection(&key, connect).await?;
            (Arc::clone(&connection.consumer), Some((key, connection)))
        } else {
            (Arc::new(connect().await?), None)
        };
        let port = SubcRunnerHeadPort {
            switching: false,
            manager: self.clone(),
            read_access: self.subscription_hub().runner_head_read_access(
                agent_id,
                module,
                harness,
                native_session,
                &root.to_string_lossy(),
            ),
            consumer,
            cached,
            module: module.to_owned(),
            identity: BindIdentity::new(harness.to_owned(), native_session.to_owned()),
            selector,
            refresh_relaunch: false,
            plan_notes: false,
            capabilities: None,
            service_tiers: Value::Null,
            text_port: crate::fetch_plan::production::SubcPreflightPort::new(
                self.connection_file(),
            )
            .with_head_scope(head_scope.clone()),
            head_scope: head_scope.clone(),
            root: root.to_path_buf(),
        };
        Ok(port)
    }
}

impl SubcRunnerHeadPort {
    pub(super) async fn open(
        &self,
        method: &str,
    ) -> Result<(subc_client_rs::RouteHandle, CallOptions), ErrorBody> {
        let options = CallOptions {
            timeout: RUNNER_HEAD_CALL_TIMEOUT,
            ..CallOptions::default()
        };
        let handle = self.open_with_options(method, options.clone()).await?;
        Ok((handle, options))
    }

    async fn open_with_options(
        &self,
        method: &str,
        options: CallOptions,
    ) -> Result<subc_client_rs::RouteHandle, ErrorBody> {
        self.check_current_scope()?;
        crate::outbound_scope::open_core_route_scoped_raw(
            &self.consumer,
            RouteTarget::ManagementSurface {
                module_id: self.module.clone(),
            },
            &self.module,
            self.identity.clone(),
            self.selector.clone(),
            &subc_protocol::scope::ScopeAttributes::default(),
            options,
        )
        .await
        .map_err(|error| call_error(method, error))
    }

    // History calls keep their existing wire decoder, including its distinction
    // between a module error and a transport failure.
    pub(crate) async fn request_staged_history(
        &self,
        method: &str,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError> {
        let handle = self
            .open_with_options(method, options.clone())
            .await
            .map_err(|error| {
                self.forget_connection();
                CallError::NotSent(error.message.into())
            })?;
        // History frames are large and carry no plan, so only these are read.
        if matches!(
            method,
            crate::runner_head::OP_HOST_START
                | crate::runner_head::OP_SESSION_ADOPT
                | crate::runner_head::OP_SESSION_SEND
                | "session.refresh"
        ) {
            let request: Value = serde_json::from_slice(&body)
                .map_err(|error| CallError::NotSent(error.to_string().into()))?;
            self.describe_plan(&request["params"])
                .map_err(|error| CallError::NotSent(error.to_string().into()))?;
        }
        let reply = self.consumer.request(&handle, body, options).await;
        if reply
            .as_ref()
            .is_err_and(|error| !matches!(error, CallError::Module(_)))
        {
            self.forget_connection();
        }
        reply
    }

    /// Write down what the plan in a request says about the Fonso's session,
    /// before the runner can get it. Every request of this port to the runner
    /// passes here, so the plan is the one the runner receives.
    pub(super) fn describe_plan(
        &self,
        params: &Value,
    ) -> Result<(), prefrontal_core_store::CoreStoreError> {
        let Some(plan) = params.get("plan").filter(|plan| plan.is_object()) else {
            return Ok(());
        };
        prefrontal_base::session_description::record_plan(
            &self.manager.store,
            &self.head_scope.scope_ref,
            Some(self.head_scope.scope_epoch),
            plan,
            crate::clock::now_ms(),
            |agent_id| Ok(self.manager.head_role_package(agent_id)?.known_now()),
        )
        .map(|_| ())
    }

    fn check_current_scope(&self) -> Result<(), ErrorBody> {
        let store = &self.manager.store;
        let scope = &self.head_scope;
        if self.switching {
            // Before adoption the head scope is staged on the destination,
            // but the source is still the canonical runner binding.
            if store
                .session_scope_for_agent(&scope.agent_id)
                .ok()
                .flatten()
                .is_some_and(|row| {
                    row.removed_at.is_none()
                        && row.scope_ref == scope.scope_ref
                        && row.scope_epoch == scope.scope_epoch
                        && row.bound_session.as_deref()
                            == Some(&format!(
                                "{}:{}",
                                self.identity.harness, self.identity.session
                            ))
                })
            {
                return Ok(());
            }
            return Err(refuse("runner_head_switch_scope_changed", "The destination session no longer holds the switch's staged scope. Abort the switch and start again."));
        }
        let current = store.resolve_head_scope(&self.identity.session).map_err(|_| refuse(
            "runner_head_residence_changed",
            "This runner route names a session the head no longer lives in; core sends nothing on it.",
        ))?;
        if current.agent_id != scope.agent_id
            || current.scope_ref != scope.scope_ref
            || current.scope_epoch != scope.scope_epoch
        {
            return Err(refuse(
                "runner_head_residence_changed",
                "This runner route was opened for an older epoch of the head's scope; core sends nothing on it.",
            ));
        }
        Ok(())
    }
}
