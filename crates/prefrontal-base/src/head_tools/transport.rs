use super::route_log::{CloseReason, RouteKey, RouteLog};
use super::*;
use crate::catalog_follower::{CatalogConsumer, CatalogSlot};
use crate::fetch_plan::preflight::PreflightPort;
use crate::scope_owner::upgrade_readiness::{self, is_upgrade_call_refusal, is_upgrade_refusal};
use crate::upgrade_readiness::ReadinessOwner;
use subc_client_rs::{CallError, CallOptions, ConsumerOptions, RouteEndReason, RouteHandle};
use subc_protocol::{BindIdentity, RouteTarget};
use tokio::sync::Mutex as AsyncMutex;

fn tool_result_v1_route_options(options: CallOptions) -> Result<CallOptions, CallFailure> {
    // tool-result/v1 asks a provider to return standard text/image content parts.
    // Head-tool result calls and late-result pulls need those parts; withdrawals
    // and other unprojected calls do not. Start with fresh options: the builder
    // state is shared by clones, and capability lists form route cache keys.
    // held-reply/v1 beside tool-result/v1 lets a provider answer a call whose
    // result comes later with a held reply; the head relay then pulls that
    // result from the provider's late_results feed and wakes the head with it.
    options
        .with_consumer_capability(cortexkit_role_tool_provider::TOOL_RESULT_V1_CAPABILITY)
        .and_then(|options| {
            options.with_consumer_capability(cortexkit_role_tool_provider::HELD_REPLY_V1)
        })
        .map_err(|error| CallFailure::NotSent(error.to_string()))
}

type PluginGrants = dyn for<'a> Fn(
        &'a Path,
        &'a CatalogSlot,
        &'a str,
    ) -> BoxFuture<'a, Result<BTreeSet<String>, String>>
    + Send
    + Sync;

pub struct SubcPort {
    connection_file: PathBuf,
    catalog: crate::fetch_plan::production::SubcPreflightPort,
    consumer: Arc<AsyncMutex<Option<Arc<CatalogConsumer>>>>,
    plugin_grants: Option<Box<PluginGrants>>,
    pub route_log: RouteLog,
    #[cfg(any(test, feature = "test-support"))]
    launch_nonce_override: Option<String>,
}

fn worker_run_refusal(module: &str, context: &RelayContext, mut refusal: ErrorBody) -> ErrorBody {
    if refusal.code == "target_agent_run_unsupported" {
        let worker = context.scope.as_ref().is_some_and(|scope| {
            scope["kind"] == "worker"
                || scope["attributes"]["on_behalf_of_agent"].as_str().is_some()
        });
        let capability = if worker {
            crate::scope_owner::WORKER_RUNS_CAPABILITY
        } else {
            crate::codemode_scope::CAPABILITY
        };
        let kind = if worker { "worker" } else { "agent" };
        refusal.message = format!(
            "provider {module} does not support {kind} codemode runs ({capability}): {}",
            refusal.message,
        );
        let detail = refusal.detail.get_or_insert_with(|| json!({}));
        if let Some(detail) = detail.as_object_mut() {
            detail.insert("provider".into(), json!(module));
            detail.insert("required_capability".into(), json!(capability));
        }
    }
    refusal
}

fn route_open_failure(
    module: &str,
    context: &RelayContext,
    refusal: ErrorBody,
) -> Result<Value, CallFailure> {
    if refusal.code == "target_agent_run_unsupported" {
        Ok(json!({"outcome":"provider_error","error":worker_run_refusal(module, context, refusal)}))
    } else {
        Err(CallFailure::NotSent(format!(
            "{}: {}",
            refusal.code, refusal.message
        )))
    }
}

impl SubcPort {
    pub fn new(connection_file: PathBuf) -> Self {
        Self {
            catalog: crate::fetch_plan::production::SubcPreflightPort::new(connection_file.clone()),
            connection_file,
            consumer: Arc::new(AsyncMutex::new(None)),
            plugin_grants: None,
            route_log: RouteLog::default(),
            #[cfg(any(test, feature = "test-support"))]
            launch_nonce_override: None,
        }
    }

    pub fn consumer_slot(&self) -> Arc<AsyncMutex<Option<Arc<CatalogConsumer>>>> {
        Arc::clone(&self.consumer)
    }

    pub fn with_plugin_grants(
        mut self,
        read: impl for<'a> Fn(
                &'a Path,
                &'a CatalogSlot,
                &'a str,
            ) -> BoxFuture<'a, Result<BTreeSet<String>, String>>
            + Send
            + Sync
            + 'static,
    ) -> Self {
        self.plugin_grants = Some(Box::new(read));
        self
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn with_launch_nonce(mut self, nonce: &str) -> Self {
        self.launch_nonce_override = Some(nonce.into());
        self
    }

    /// Remove the shared consumer `dead` from the slot after an error on the
    /// route `failed` names that needs a fresh connection, unless another
    /// call already replaced it; later calls then connect a new consumer.
    /// Calls in flight and route leases may still hold `dead` for a while.
    /// `reason` is why that route itself ended.
    async fn forget(&self, dead: &Arc<CatalogConsumer>, failed: &RouteKey, reason: CloseReason) {
        let mut slot = self.consumer.lock().await;
        if slot
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, dead))
        {
            *slot = None;
            self.route_log.dropped(dead, failed, reason);
        }
    }
}

impl Port for SubcPort {
    fn ensure_head_route<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
    ) -> BoxFuture<'a, Result<RouteLease, ErrorBody>> {
        Box::pin(async move {
            // Projected, like the head's direct `provider.tool_call`: the
            // tool-result/v1 capability is part of the client's route cache key, so
            // this reuses (or becomes) the exact route a direct call takes.
            let (consumer, _route) = self
                .open_route(module, context, true)
                .await
                .map_err(|error| worker_run_refusal(module, context, error))?;
            Ok(Box::new(consumer) as RouteLease)
        })
    }
    fn modules(&self) -> BoxFuture<'_, Result<Vec<Value>, String>> {
        Box::pin(async {
            crate::catalog_follower::read_daemon_catalog_modules(
                &self.connection_file,
                &self.consumer,
            )
            .await
            .map_err(|e| e.message)
        })
    }
    fn granted_plugin_tags<'a>(
        &'a self,
        agent: &'a str,
    ) -> BoxFuture<'a, Result<BTreeSet<String>, String>> {
        match &self.plugin_grants {
            Some(read) => read(&self.connection_file, &self.consumer, agent),
            None => Box::pin(async { Ok(BTreeSet::new()) }),
        }
    }
    fn catalog<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        request: Value,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            self.catalog
                .catalog(module, root, request)
                .await
                .map_err(|e| e.to_string())
        })
    }
    fn describe<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            self.catalog
                .describe(module, root)
                .await
                .map_err(|e| e.to_string())
        })
    }
    fn scoped_catalog<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        request: Value,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            self.catalog
                .scoped_catalog(module, root, request, scope)
                .await
                .map_err(|e| e.to_string())
        })
    }
    fn scoped_run_catalog<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        request: Value,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, ErrorBody>> {
        Box::pin(async move {
            self.catalog
                .scoped_run_catalog(module, root, request, scope)
                .await
                .map_err(|error| ErrorBody::new(error.code(), &error.to_string()))
        })
    }
    fn scoped_describe<'a>(
        &'a self,
        module: &'a str,
        root: &'a Path,
        scope: &'a crate::flow_relay::HeadScope,
    ) -> BoxFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            self.catalog
                .scoped_describe(module, root, scope)
                .await
                .map_err(|e| e.to_string())
        })
    }
    fn call<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        Box::pin(
            self.call_with_result_capability(module, context, frame, sent, false, None, DEADLINE),
        )
    }

    fn call_projected<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        Box::pin(
            self.call_with_result_capability(module, context, frame, sent, true, None, DEADLINE),
        )
    }

    fn call_cancellable<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
        projected: bool,
        control: Arc<super::RelayCallControl>,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        Box::pin(self.call_with_result_capability(
            module,
            context,
            frame,
            sent,
            projected,
            Some(control),
            DEADLINE,
        ))
    }

    fn call_bounded<'a>(
        &'a self,
        module: &'a str,
        context: &'a RelayContext,
        frame: Vec<u8>,
        sent: &'a AtomicBool,
        projected: bool,
        control: Option<Arc<super::RelayCallControl>>,
        wait: Duration,
    ) -> BoxFuture<'a, Result<Value, CallFailure>> {
        Box::pin(
            self.call_with_result_capability(
                module, context, frame, sent, projected, control, wait,
            ),
        )
    }
}

/// Whether a failed route open or head call removes the shared consumer from
/// its slot, so later calls connect a new one.
///
/// Every head's provider routes share that one connection, including the
/// parent routes a live codemode run holds, and a route owns what the provider
/// attached to it (a Cerebellum tab claim, for one). Once the old consumer is
/// released (calls in flight and route leases can hold it a while longer) all
/// of those routes close, and a reopened route starts without those
/// attachments. So only an untyped failure removes it: a lost connection, a
/// deadline, or a route that ended under a pending call, which core cannot
/// tell from a dead connection. A typed answer, a route open the daemon or
/// provider refused, a provider error or an SDK route-death verdict, says the
/// connection works and leaves every other route alone.
fn drops_shared_connection(error: &CallError) -> bool {
    crate::route_open::refusal_body(&error).is_none()
        && !error.is_route_dead()
        && !matches!(error, CallError::Module(_))
        && !matches!(error, CallError::NotSent(cause) if cause.is::<crate::scope_owner::upgrade_readiness::HoldError>())
}

impl SubcPort {
    async fn open_route(
        &self,
        module: &str,
        context: &RelayContext,
        projected: bool,
    ) -> Result<(Arc<CatalogConsumer>, RouteHandle), ErrorBody> {
        let open = Self::scoped_open(module, context, projected)?;
        let owner = upgrade_readiness::current_readiness_owner();
        let readiness = owner.as_deref().and_then(ReadinessOwner::upgrade_readiness);
        let deadline = upgrade_readiness::deadline(open.options().timeout);
        let mut resending = false;
        loop {
            let mut turn = open
                .turn(owner.as_deref(), deadline)
                .await
                .map_err(|e| error("provider_not_sent", e.to_string()))?;
            turn.set_resending(resending);
            let refusal = match self
                .open_binding(module, context, projected, &open, &mut turn)
                .await
            {
                Ok((consumer, bound)) => return Ok((consumer, bound.handle)),
                Err(refusal) => refusal,
            };
            let attempt = turn.last_attempt();
            drop(turn);
            if !is_upgrade_refusal(&refusal)
                || !upgrade_readiness::wait_to_resend(
                    readiness,
                    attempt,
                    Some(open.selector()),
                    deadline,
                )
                .await
                .map_err(|e| error("provider_not_sent", e.to_string()))?
            {
                return Err(refusal);
            }
            resending = true;
        }
    }

    fn scoped_open(
        module: &str,
        context: &RelayContext,
        projected: bool,
    ) -> Result<crate::outbound_scope::ScopedOpen, ErrorBody> {
        let selector = crate::relay_custody::selector(context, module)?
            .ok_or_else(|| error("provider_not_sent", "a head scope is required"))?;
        let attributes = crate::outbound_scope::check_relay_context(context, module)?;
        let not_sent = |failure| match failure {
            CallFailure::NotSent(message) | CallFailure::Unknown(message) => {
                error("provider_not_sent", message)
            }
        };

        let options = crate::tool_provider_route::v1(CallOptions {
            timeout: Duration::from_secs(30),
            ..CallOptions::default()
        });
        let options = if projected {
            tool_result_v1_route_options(options).map_err(not_sent)?
        } else {
            options
        };
        crate::outbound_scope::ScopedOpen::new(
            RouteTarget::ToolProvider {
                module_id: module.into(),
            },
            module,
            BindIdentity::new(
                crate::llm_runner_consumer::tool_route_harness(&context.harness),
                &context.session,
            ),
            selector,
            &attributes,
            options,
        )
        .map_err(|e| match e {
            CallError::Module(body) => body,
            other => error("provider_not_sent", other.to_string()),
        })
    }

    async fn open_binding(
        &self,
        module: &str,
        context: &RelayContext,
        projected: bool,
        open: &crate::outbound_scope::ScopedOpen,
        turn: &mut crate::scope_owner::upgrade_readiness::Turn<'_>,
    ) -> Result<(Arc<CatalogConsumer>, crate::outbound_scope::ScopedHandle), ErrorBody> {
        turn.ready(Some(open.selector()))
            .await
            .map_err(|e| error("provider_not_sent", CallError::from(e).to_string()))?;
        let consumer = {
            let mut slot = self.consumer.lock().await;
            if slot.is_none() {
                *slot = Some(Arc::new(
                    CatalogConsumer::connect(&self.connection_file, ConsumerOptions::default())
                        .await
                        .map_err(|e| error("provider_not_sent", e.to_string()))?,
                ));
            }
            slot.as_ref().unwrap().clone()
        };
        let route = open.bind(&consumer, turn, None).await;
        let key = RouteKey::new(context, module, projected);
        let route = match route {
            Ok(route) => route,
            Err(error) => {
                if drops_shared_connection(&error) {
                    self.forget(&consumer, &key, CloseReason::TransportFailure)
                        .await;
                }
                if let Some(refusal) = crate::route_open::refusal_body(&error) {
                    return Err(refusal.clone());
                }
                return Err(match error {
                    CallError::Module(body) => body,
                    CallError::RouteDead(body) if is_upgrade_refusal(&body) => *body,
                    other => super::error("provider_not_sent", other.to_string()),
                });
            }
        };
        self.route_log.opened(key, &consumer, route.handle);
        Ok((consumer, route))
    }

    async fn call_with_result_capability(
        &self,
        module: &str,
        context: &RelayContext,
        frame: Vec<u8>,
        sent: &AtomicBool,
        projected: bool,
        control: Option<Arc<super::RelayCallControl>>,
        wait: Duration,
    ) -> Result<Value, CallFailure> {
        use upgrade_readiness::{deadline, start_background, wait_to_resend, RunScopeReadiness};
        let deadline = deadline(wait);
        let open = match Self::scoped_open(module, context, projected) {
            Ok(open) => open,
            Err(error) => return route_open_failure(module, context, error),
        };
        let owner = upgrade_readiness::current_readiness_owner();
        let readiness = owner.as_deref().and_then(ReadinessOwner::upgrade_readiness);
        let can_resend = readiness
            .and_then(RunScopeReadiness::resend_generation)
            .is_some();
        let retry = |attempt| {
            let selector = open.selector();
            wait_before_send(control.as_deref(), async move {
                wait_to_resend(readiness, attempt, Some(selector), deadline)
                    .await
                    .map_err(|error| CallFailure::NotSent(error.to_string()))
            })
        };
        let options = CallOptions {
            // The outer relay owns the caller's deadline and named error. Keep
            // this cleanup bound later so an SDK timeout cannot win that race.
            timeout: wait.saturating_add(Duration::from_secs(1)),
            ..CallOptions::default()
        };
        let mut resending = false;
        let (consumer, route, reply) = loop {
            let mut turn = wait_before_send(control.as_deref(), async {
                open.turn(owner.as_deref(), deadline)
                    .await
                    .map_err(|error| CallFailure::NotSent(error.to_string()))
            })
            .await?;
            turn.set_resending(resending);
            let opened = wait_before_send(control.as_deref(), async {
                Ok(self
                    .open_binding(module, context, projected, &open, &mut turn)
                    .await)
            })
            .await?;
            let (consumer, bound) = match opened {
                Ok(opened) => opened,
                Err(error) => {
                    let attempt = turn.last_attempt();
                    drop(turn);
                    if is_upgrade_refusal(&error) && retry(attempt).await? {
                        resending = true;
                        continue;
                    }
                    return route_open_failure(module, context, error);
                }
            };
            let route = bound.handle;
            let frame = frame.clone();
            let options = turn.options(options.clone());
            let reply = turn
                .start(bound.generation, true, async {
                    if control.as_ref().is_some_and(|control| control.is_stopped()) {
                        return Err(CallFailure::NotSent(
                            "the request was withdrawn before sending".into(),
                        ));
                    }
                    sent.store(true, Ordering::SeqCst);
                    let Some(control) = control.clone() else {
                        return Ok(consumer.request(&route, frame, options).await);
                    };
                    let consumer = Arc::clone(&consumer);
                    let background = control.background();
                    // Keep the original reply registered after the head stops waiting;
                    // dropping its future alone does not send a wire Cancel.
                    match start_background(async move {
                        let _background = background;
                        let (cancel, reply) = consumer.request_cancellable(&route, frame, options);
                        tokio::pin!(reply);
                        let result = tokio::select! {
                            biased;
                            result = &mut reply => result,
                            () = control.cancelled() => {
                                let outcome = cancel.cancel().await;
                                control.record_cancel(outcome);
                                let result = reply.await;
                                if outcome == subc_client_rs::CancelOutcome::Requested {
                                    control.record_cancel(cancel.cancel().await);
                                }
                                result
                            }
                        };
                        use super::call_control::RouteCallFailure;
                        let recorded = match &result {
                            Ok(body) => Ok(body.clone()),
                            Err(error) if can_resend && is_upgrade_call_refusal(error) => {
                                Err(RouteCallFailure::NotSent(error.to_string()))
                            }
                            Err(CallError::Module(error)) => {
                                Err(RouteCallFailure::Provider(error.clone()))
                            }
                            Err(
                                error @ (CallError::NotSent(_) | CallError::StaleRouteHandle(_)),
                            ) => Err(RouteCallFailure::NotSent(error.to_string())),
                            Err(error) => Err(RouteCallFailure::OutcomeUnknown(error.to_string())),
                        };
                        control.record_result(&recorded);
                        result
                    })
                    .await
                    {
                        Ok(result) => Ok(result),
                        Err(task) => task
                            .await
                            .map_err(|error| CallFailure::Unknown(error.to_string())),
                    }
                })
                .await;
            if let Some(reply) = reply {
                let reply = reply?;
                let attempt = turn.last_attempt();
                drop(turn);
                if attempt.is_some() && reply.as_ref().is_err_and(is_upgrade_call_refusal) {
                    sent.store(false, Ordering::SeqCst);
                    if retry(attempt).await? {
                        resending = true;
                        continue;
                    }
                }
                break (consumer, route, reply);
            }
        };
        // Concurrent calls for the same head identity can share the client
        // route. The daemon closes it when that head's scope ends; finishing
        // one call must not close it for the others. Transport loss resets the
        // cache for future calls, never resending the possibly executed action.
        if reply.as_ref().is_err_and(CallError::is_route_dead) {
            // request() uses an explicit handle, so retire just that handle
            // for future calls. Route death is not proof the tool did not run.
            let _ = consumer
                .close_handle(&route, subc_client_rs::CloseRouteOptions::default())
                .await;
        } else if let Some(error) = reply
            .as_ref()
            .err()
            .filter(|error| drops_shared_connection(error))
        {
            // A route subc or the provider closed under a pending call is
            // still a failure core cannot tell from a dead connection, so the
            // consumer leaves the slot; the log line keeps the route's own
            // close reason.
            let reason = if matches!(
                error.close_reason(),
                Some(RouteEndReason::Daemon(_) | RouteEndReason::ClosedByCaller)
            ) {
                CloseReason::ExplicitClose
            } else {
                CloseReason::TransportFailure
            };
            self.forget(
                &consumer,
                &RouteKey::new(context, module, projected),
                reason,
            )
            .await;
        }
        match reply {
            Ok(bytes) => String::from_utf8(bytes)
                .map(|reply| json!({"outcome":"reply","replyJson":reply}))
                .map_err(|e| CallFailure::Unknown(e.to_string())),
            Err(CallError::Module(body)) => Ok(
                json!({"outcome":"provider_error","error":worker_run_refusal(module, context, body)}),
            ),
            Err(reason @ (CallError::NotSent(_) | CallError::StaleRouteHandle(_))) => {
                Err(CallFailure::NotSent(reason.to_string()))
            }
            Err(other) => Err(CallFailure::Unknown(other.to_string())),
        }
    }
}

async fn wait_before_send<T>(
    control: Option<&super::RelayCallControl>,
    operation: impl std::future::Future<Output = Result<T, CallFailure>>,
) -> Result<T, CallFailure> {
    if let Some(control) = control {
        tokio::select! {
            biased;
            () = control.cancelled() => Err(CallFailure::NotSent("the request was withdrawn before sending".into())),
            result = operation => result,
        }
    } else {
        operation.await
    }
}

#[cfg(test)]
mod worker_run_tests {
    use super::*;

    #[test]
    fn an_unsupported_worker_run_refusal_names_its_provider_and_preserves_the_cause() {
        for scope in [
            json!({"kind":"worker"}),
            json!({"kind":"ephemeral","attributes":{"run_id":"run","on_behalf_of_agent":"agent_head"}}),
        ] {
            let context = RelayContext {
                session: "worker".into(),
                harness: "runner".into(),
                project_root: "/project".into(),
                project_id: None,
                facts: json!({}),
                scope: Some(scope),
                origin: None,
            };
            let response = route_open_failure(
                "aft",
                &context,
                ErrorBody::new(
                    "target_agent_run_unsupported",
                    "target did not declare the required capability",
                )
                .with_detail(json!({"daemon_reason":"missing capability"})),
            )
            .unwrap_or_else(|_| panic!("unsupported target must be a terminal provider refusal"));
            assert_eq!(response["outcome"], "provider_error");
            let refusal = &response["error"];
            assert_eq!(refusal["code"], "target_agent_run_unsupported");
            let message = refusal["message"].as_str().unwrap();
            assert!(message.contains("provider aft"));
            assert!(message.contains("worker-runs/v1"));
            assert!(message.contains("target did not declare the required capability"));
            let detail = &refusal["detail"];
            assert_eq!(detail["provider"], "aft");
            assert_eq!(detail["required_capability"], "worker-runs/v1");
            assert_eq!(detail["daemon_reason"], "missing capability");
        }
    }

    #[test]
    fn an_agent_run_refusal_does_not_claim_the_worker_capability_is_required() {
        let context = RelayContext {
            session: "head".into(),
            harness: "opencode".into(),
            project_root: "/project".into(),
            project_id: None,
            facts: json!({}),
            scope: Some(json!({"kind":"head","attributes":{"on_behalf_of_agent":null}})),
            origin: None,
        };
        let response = route_open_failure(
            "aft",
            &context,
            ErrorBody::new("target_agent_run_unsupported", "not supported"),
        )
        .unwrap_or_else(|_| panic!("unsupported target must be a terminal provider refusal"));
        assert_eq!(
            response["error"]["detail"]["required_capability"],
            crate::codemode_scope::CAPABILITY
        );
        assert!(matches!(
            route_open_failure("aft", &context, ErrorBody::new("route_busy", "retry later")),
            Err(CallFailure::NotSent(_))
        ));
    }
}
