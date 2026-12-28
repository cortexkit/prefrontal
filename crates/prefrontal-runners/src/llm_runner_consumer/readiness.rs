use super::*;
use crate::outbound_scope::ScopedOpen;
use crate::scope_owner::upgrade_readiness;
use crate::scope_owner::upgrade_readiness::{
    current_readiness_owner, is_upgrade_call_refusal, wait_to_resend, RunScopeReadiness,
};
use crate::upgrade_readiness::ReadinessOwner;
use std::sync::OnceLock;

type Attempt<'a> = Option<(&'a str, &'a OnceLock<bool>, bool)>;

impl LlmRunnerConsumer {
    /// [`Self::call_typed`] on a route opened under `scope` when there is
    /// one, through the scoped [`Self::send_call`] path.
    pub(super) async fn call_typed_in<T: serde::de::DeserializeOwned>(
        &self,
        project_root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        method: &str,
        params: Value,
    ) -> Result<T, LlmRunnerConsumerError> {
        self.call_typed_in_after_journal(project_root, session, scope, method, params, false)
            .await
    }

    pub(super) async fn call_typed_in_after_journal<T: serde::de::DeserializeOwned>(
        &self,
        project_root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        method: &str,
        mut params: Value,
        mut newly_journaled: bool,
    ) -> Result<T, LlmRunnerConsumerError> {
        let Some(scope) = scope else {
            return self.call_typed(project_root, session, method, params).await;
        };
        let input = params.clone();
        let send_id = params
            .get("send_id")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        if method == OP_SESSION_SEND {
            let durable = self
                .worker_store
                .as_ref()
                .map(|store| store.pending_attempt_broca_request(session, &send_id))
                .transpose()
                .map_err(|error| msg(error.to_string()))?
                .flatten()
                .and_then(|raw| serde_json::from_str::<RecordedSend>(&raw).ok());
            let cached = self
                .raw_send_requests
                .lock()
                .await
                .get(&(project_root.to_owned(), session.to_owned()))
                .and_then(|sends| sends.get(&send_id))
                .filter(|recorded| recorded.input == input)
                .cloned();
            if let Some(recorded) = durable {
                params = Arc::unwrap_or_clone(recorded.request);
            } else if let Some(recorded) = cached {
                params = recorded.wire;
            } else {
                let description = self.role_description(self.connection_epoch()).await;
                service_tier::project(&mut params, description.as_deref());
                account_routing::project(&mut params, description.as_deref());
                self.raw_send_requests
                    .lock()
                    .await
                    .entry((project_root.to_owned(), session.to_owned()))
                    .or_default()
                    .insert(
                        send_id.clone(),
                        RawSendRequest {
                            input: input.clone(),
                            wire: params.clone(),
                        },
                    );
                if let Some(store) = &self.worker_store {
                    let recorded = RecordedSend {
                        send_id: send_id.clone(),
                        request: params.clone().into(),
                        project_root: Some(project_root.to_owned()),
                        scope: Some(RecordedScope::capture(scope)),
                    };
                    newly_journaled |= store
                        .record_attempt_pending_broca_request(
                            session,
                            &send_id,
                            &serde_json::to_string(&recorded).expect("recorded send serializes"),
                        )
                        .map_err(|error| msg(error.to_string()))?;
                }
            }
        }
        let (sent, result) = service_tier::send_with_fallback(params, |params| {
            // Box the scoped retry to keep it off the awaiting caller's stack.
            crate::heap_future::heap_future(|| {
                self.send_call_inner(
                    project_root,
                    session,
                    Some(scope),
                    method,
                    params,
                    true,
                    newly_journaled,
                )
            })
        })
        .await;
        if method == OP_SESSION_SEND && sent != input {
            self.raw_send_requests
                .lock()
                .await
                .entry((project_root.to_owned(), session.to_owned()))
                .or_default()
                .insert(
                    send_id.clone(),
                    RawSendRequest {
                        input,
                        wire: sent.clone(),
                    },
                );
            if let Some(store) = self.worker_store.as_ref() {
                let recorded = RecordedSend {
                    send_id: send_id.clone(),
                    request: sent.into(),
                    project_root: Some(project_root.to_owned()),
                    scope: Some(RecordedScope::capture(scope)),
                };
                store
                    .record_attempt_pending_broca_request(
                        session,
                        &recorded.send_id,
                        &serde_json::to_string(&recorded).expect("recorded send serializes"),
                    )
                    .map_err(|error| msg(error.to_string()))?;
            }
        }
        if method == OP_SESSION_SEND {
            // A known receipt or refusal needs no replay of the cached wire request.
            // Keep it for ambiguous outcomes, when an older runner may need a resend.
            let resolved = match &result {
                Ok(bytes) => self
                    .decode_live_reply::<LlmRunnerSendResponse>(method, bytes)
                    .await
                    .is_ok_and(|response| {
                        !matches!(response, LlmRunnerSendResponse::Pending { .. })
                    }),
                Err(
                    CallError::Module(_) | CallError::NotSent(_) | CallError::StaleRouteHandle(_),
                ) => true,
                Err(_) => false,
            };
            if resolved {
                self.forget_raw_send(project_root, session, &send_id).await;
            }
        }
        let bytes = result.map_err(|error| mapped_read_call_error(method, error))?;
        self.decode_live_reply(method, &bytes).await
    }

    pub(super) fn managed_call(
        &self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> impl std::future::Future<Output = Result<Vec<u8>, CallError>> + Send + '_ {
        // Management dispatch can await an llm.oneshot inline. Build the
        // runner's transport and resend future outside that shared stack frame.
        crate::heap_future::heap_future(move || {
            self.managed_call_with_resend(target, identity, body, options)
        })
    }

    async fn managed_call_with_resend(
        &self,
        target: RouteTarget,
        identity: BindIdentity,
        body: Vec<u8>,
        options: CallOptions,
    ) -> Result<Vec<u8>, CallError> {
        let owner = current_readiness_owner();
        let readiness = owner.as_deref().and_then(ReadinessOwner::upgrade_readiness);
        let deadline = upgrade_readiness::deadline(options.timeout);
        let mut resend: Option<upgrade_readiness::Turn<'_>> = None;
        loop {
            let call = |options| async {
                match &self.connections {
                    ConsumerConnections::Connected { consumer, .. } => {
                        crate::route_open::call(
                            consumer,
                            target.clone(),
                            identity.clone(),
                            body.clone(),
                            options,
                        )
                        .await
                    }
                    #[cfg(any(test, feature = "test-support"))]
                    ConsumerConnections::RawCallTest(transport) => {
                        transport
                            .call(target.clone(), identity.clone(), body.clone(), options)
                            .await
                    }
                }
            };
            let (attempt, result) = if let Some(turn) = resend.as_mut() {
                let generation = turn.ready(None).await?;
                let options = turn.options(options.clone());
                let Some(result) = turn.start(generation, true, call(options)).await else {
                    continue;
                };
                (turn.last_attempt(), result)
            } else {
                let attempt = readiness.and_then(RunScopeReadiness::resend_generation);
                (attempt, call(options.clone()).await)
            };
            if !result.as_ref().is_err_and(is_upgrade_call_refusal)
                || !wait_to_resend(readiness, attempt, None, deadline).await?
            {
                self.observe_outage(&result);
                return result;
            }
            resend =
                readiness.map(|owner| upgrade_readiness::Turn::unscoped_resend(owner, deadline));
        }
    }

    /// Call `method` on a route opened under the session's scope (`scope`),
    /// as the scope's owner. Broca freezes the scope it is stamped with on the
    /// session's first send and from then on accepts sends only on routes
    /// stamped with that scope. The scope must already be synced to the
    /// daemon (see `crate::scope_owner::wait_scope_held`).
    pub async fn scoped_raw_call(
        &self,
        project_root: &Path,
        session: &str,
        scope: &subc_client_rs::ScopeSelector,
        method: &str,
        params: Value,
    ) -> Result<Vec<u8>, CallError> {
        self.scoped_raw_call_with_evidence(
            project_root,
            session,
            scope,
            method,
            params,
            upgrade_readiness::deadline(super::send_restart::timeout_for_send(
                method == OP_SESSION_SEND,
            )),
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn scoped_raw_call_with_evidence(
        &self,
        project_root: &Path,
        session: &str,
        scope: &subc_client_rs::ScopeSelector,
        method: &str,
        mut params: Value,
        deadline: tokio::time::Instant,
        attempt: Attempt<'_>,
    ) -> Result<Vec<u8>, CallError> {
        if method == OP_SESSION_SEND {
            self.apply_session_mason_contract(session, &mut params)
                .map_err(|error| CallError::NotSent(Box::new(error)))?;
            crate::structured_output::strip_legacy_mason_hint(&mut params);
            // A strict runner refuses unknown send params, so the Thalamus
            // substrate sends contract fields only (see prepared_raw_call).
            self.apply_marked_wire_send_policy(project_root, session, Some(scope), &mut params)
                .await?;
        }
        let call_started = (method == OP_SESSION_SEND).then(Instant::now);
        if let Some(body) = self.session_open_refusal(session) {
            return Err(CallError::Module(body));
        }
        let plan_network = send_plan_network(method, &params);
        let sent_plan = (method == OP_SESSION_SEND)
            .then(|| params.get("plan").filter(|plan| !plan.is_null()).cloned())
            .flatten();
        let body = session_call_body(method, params.clone())?;

        let opts = CallOptions {
            timeout: super::send_restart::timeout_for_send(method == OP_SESSION_SEND),
            ..CallOptions::default()
        };
        let identity = self.route_identity(project_root, session).await;
        if method == OP_SESSION_SEND {
            self.session_registrations
                .before_send(
                    self.worker_store.as_deref(),
                    &identity,
                    project_root,
                    plan_network,
                )
                .await;
        }
        // Every request of this call that carries a plan is described before it
        // goes out; a retry without a refused field may carry another plan.
        let described = std::sync::Mutex::new(None);
        let route_open_elapsed =
            (method == OP_SESSION_SEND).then(|| Arc::new(std::sync::Mutex::new(None)));
        self.note_read_call(session, method);
        let call = |body: Vec<u8>| {
            let route_open_elapsed = route_open_elapsed.as_ref().map(Arc::clone);
            let target = self.target.clone();
            let identity = identity.clone();
            let scope = scope.clone();
            let options = opts.clone();
            let body = body.clone();
            // Box the call so every wrapper above it (backoff, fallback, retries and
            // the wait for the send's receipt) holds a pointer instead of this
            // call's whole state.
            crate::heap_future::heap_future(move || async move {
                if method == OP_SESSION_SEND {
                    service_items::ShortSendFence::check_before_send()?;
                }
                let open = ScopedOpen::new(
                    target,
                    &self.runner_name(),
                    identity,
                    scope,
                    &subc_protocol::scope::ScopeAttributes::default(),
                    options.clone(),
                )?;
                let owner = current_readiness_owner();
                let readiness = owner.as_deref().and_then(ReadinessOwner::upgrade_readiness);
                let mut resending = false;
                loop {
                    let mut turn = open.turn(owner.as_deref(), deadline).await?;
                    turn.set_resending(resending);
                    let result = crate::heap_future::heap_future(|| async {
                        #[cfg(any(test, feature = "test-support"))]
                        if let ConsumerConnections::RawCallTest(transport) = &self.connections {
                            loop {
                                let generation = turn.ready(Some(open.selector())).await?;
                                let guard = self.evidence_guard(attempt).await;
                                let options = turn.options(options.clone());
                                let call = async {
                                    self.mark_scoped_attempt(
                                        project_root,
                                        session,
                                        method,
                                        attempt,
                                        guard,
                                    )?;
                                    transport
                                        .call_scoped(
                                            open.target().clone(),
                                            open.identity().clone(),
                                            Some(open.selector()),
                                            body.clone(),
                                            options,
                                        )
                                        .await
                                };
                                if let Some(result) = turn.start(generation, true, call).await {
                                    return result;
                                }
                            }
                        }
                        let consumer = self.consumer();
                        // The selected scope contains only core's head and worker sessions. Core's
                        // scope registry records both without a flow ID, and the shared transport
                        // checks that the scope carries no flow ID when it opens the route.
                        let open_started = Instant::now();
                        loop {
                            let bound = crate::heap_future::heap_future(|| {
                                open.bind(consumer, &mut turn, None)
                            })
                            .await;
                            if let Some(mut elapsed) = route_open_elapsed
                                .as_ref()
                                .and_then(|elapsed| elapsed.lock().ok())
                            {
                                *elapsed = Some(open_started.elapsed());
                            }
                            let bound = match bound {
                                Ok(bound) => bound,
                                Err(error) => break Err(error),
                            };
                            let guard = self.evidence_guard(attempt).await;
                            let options = turn.options(options.clone());
                            let generation = bound.generation;
                            let bound = &bound;
                            let started = crate::heap_future::heap_future(|| {
                                turn.start(generation, true, async {
                                    self.mark_scoped_attempt(
                                        project_root,
                                        session,
                                        method,
                                        attempt,
                                        guard,
                                    )?;
                                    consumer.request(&bound.handle, body.clone(), options).await
                                })
                            })
                            .await;
                            if let Some(result) = started {
                                break result;
                            }
                        }
                    })
                    .await;
                    let generation = turn.last_attempt();
                    drop(turn);
                    if !result.as_ref().is_err_and(is_upgrade_call_refusal)
                        || !wait_to_resend(readiness, generation, Some(open.selector()), deadline)
                            .await?
                    {
                        self.observe_outage(&result);
                        return result;
                    }
                    resending = true;
                }
            })
        };
        let result = if method == OP_SESSION_SEND {
            crate::message_marks::send_with_fallback(
                &format!(
                    "llm_runner_consumer.scoped_raw_call/{}/{session}",
                    self.runner_name()
                ),
                params,
                |error| match error {
                    CallError::Module(body) => crate::message_marks::refused_field(body),
                    _ => None,
                },
                |first, retry| match (first, retry) {
                    (CallError::Module(first), CallError::Module(retry)) => {
                        CallError::Module(crate::message_marks::both_refused(first, retry))
                    }
                    (_, retry) => retry,
                },
                |params| async {
                    self.describe_sent_plan(scope, &params, &described)?;
                    let body = session_call_body(method, params)?;
                    call_with_scope_backoff(|| call(body.clone())).await
                },
            )
            .await
        } else {
            self.describe_sent_plan(scope, &params, &described)?;
            call(body).await
        };
        if result.is_ok() {
            self.sent_plan_applied(scope, &described);
        }
        if let Some(call_started) = call_started {
            let error = result.as_ref().err().map(ToString::to_string);
            let route_open_elapsed = route_open_elapsed
                .as_ref()
                .and_then(|route_open_elapsed| route_open_elapsed.lock().ok())
                .and_then(|elapsed| *elapsed);
            crate::runtime_lag::report_outbound_call(
                "session.send",
                call_started.elapsed(),
                route_open_elapsed,
                error.as_deref(),
            );
        }
        let result = result.map_err(normalize_scope_call_error);
        // Remember the accepted plan so the scope owner can grant its tool
        // providers access to render results for this session. A session
        // without a persisted task has no other source for those providers.
        // A lost send reply does not justify the grant; a confirmed resend does.
        if let (Ok(_), Some(plan)) = (&result, &sent_plan) {
            crate::rich_ui_carrier::remember_sent_plan(&scope.scope_ref, plan);
        }
        self.note_call_result(session, method, &result);
        if let Err(error) = &result {
            self.record_open_error(session, error);
        }
        result
    }

    /// Write down what the plan in `params` says about the session, before the
    /// runner can get it. A plan without a record must not leave: a module that
    /// asks about the plan would get no answer and refuse the session's calls.
    fn describe_sent_plan(
        &self,
        scope: &subc_client_rs::ScopeSelector,
        params: &Value,
        described: &std::sync::Mutex<Option<String>>,
    ) -> Result<(), CallError> {
        let Some(store) = self.worker_store.as_deref() else {
            return Ok(());
        };
        let Some(plan) = params.get("plan").filter(|plan| plan.is_object()) else {
            return Ok(());
        };
        let plan_id = crate::session_description::record_plan(
            store,
            &scope.scope_ref,
            scope.scope_epoch,
            plan,
            crate::clock::now_ms(),
            // Fonsos' plans are sent on their own route, not here.
            |_| Ok(Default::default()),
        )
        .map_err(|error| CallError::NotSent(error.to_string().into()))?;
        *described
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = plan_id;
        Ok(())
    }

    fn sent_plan_applied(
        &self,
        scope: &subc_client_rs::ScopeSelector,
        described: &std::sync::Mutex<Option<String>>,
    ) {
        let plan_id = described
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        let (Some(store), Some(plan_id)) = (self.worker_store.as_deref(), plan_id) else {
            return;
        };
        if let Err(error) = store.mark_session_description_applied(
            &scope.scope_ref,
            &plan_id,
            crate::clock::now_ms(),
        ) {
            tracing::warn!(%error, plan_id, "could not note that the runner took a plan");
        }
    }

    async fn evidence_guard(
        &self,
        attempt: Attempt<'_>,
    ) -> Option<tokio::sync::MutexGuard<'_, BTreeMap<(PathBuf, String, String), Option<Value>>>>
    {
        if attempt.is_some_and(|(_, prior, _)| prior.get().is_none()) {
            Some(self.send_evidence.lock().await)
        } else {
            None
        }
    }

    fn mark_scoped_attempt(
        &self,
        project_root: &Path,
        session: &str,
        method: &str,
        attempt: Attempt<'_>,
        guard: Option<
            tokio::sync::MutexGuard<'_, BTreeMap<(PathBuf, String, String), Option<Value>>>,
        >,
    ) -> Result<(), CallError> {
        if method == OP_SESSION_SEND {
            service_items::ShortSendFence::check_before_send()?;
        }
        if let (Some((send_id, prior, newly_journaled)), Some(mut guard)) = (attempt, guard) {
            let accepted = self.begin_send_evidence_locked(
                project_root,
                session,
                send_id,
                &mut guard,
                newly_journaled,
            )?;
            let _ = prior.set(accepted);
        }
        Ok(())
    }

    /// Send the worker's already-journaled request. Preserve its selected fields
    /// unless the runner explicitly refuses a capability-gated field after a restart.
    pub async fn send_call(
        &self,
        project_root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        method: &str,
        params: Value,
    ) -> Result<Vec<u8>, CallError> {
        self.send_call_inner(project_root, session, scope, method, params, false, false)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn send_call_inner(
        &self,
        project_root: &Path,
        session: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
        method: &str,
        params: Value,
        owner_waits_for_outage: bool,
        newly_journaled: bool,
    ) -> Result<Vec<u8>, CallError> {
        let send_id = params["send_id"].as_str().unwrap_or_default().to_owned();
        let prior = OnceLock::new();
        let attempt =
            (method == OP_SESSION_SEND).then_some((send_id.as_str(), &prior, newly_journaled));
        let deadline = upgrade_readiness::deadline(super::send_restart::timeout_for_send(
            method == OP_SESSION_SEND,
        ));
        let call = |params: Value| {
            // Boxed for the same reason as the scoped call: the retry and follow
            // wrappers above keep only a pointer to it.
            crate::heap_future::heap_future(move || async move {
                match scope {
                    Some(scope) => {
                        self.scoped_raw_call_with_evidence(
                            project_root,
                            session,
                            scope,
                            method,
                            params,
                            deadline,
                            attempt,
                        )
                        .await
                    }
                    None => {
                        self.prepared_raw_call(project_root, session, method, params)
                            .await
                    }
                }
            })
        };
        if method != OP_SESSION_SEND {
            return call(params).await;
        }
        let description = self.role_describe_cache.cached(self.connection_epoch());
        if scope.is_none() {
            let accepted = self
                .begin_send_evidence(project_root, session, &send_id)
                .await?;
            let _ = prior.set(accepted);
        }
        let mut result = send_restart::retry_keyed_send(
            PLAN_ADMISSION_RETRY_BUDGET,
            PLAN_ADMISSION_RETRY_BACKOFF,
            owner_waits_for_outage,
            || call(params.clone()),
        )
        .await;
        if let Err(CallError::Module(refusal)) = &result {
            if let Some(retry) = self
                .refresh_refused_send(project_root, session, scope, &params, description, refusal)
                .await
            {
                result = call(retry).await;
            }
        }
        if let Some(&may_have_accepted) = prior.get() {
            self.finish_send_evidence(project_root, session, &send_id, may_have_accepted, &result)
                .await?;
        }
        if let Ok(bytes) = &result {
            if let Ok(response) = self
                .decode_live_reply::<LlmRunnerSendResponse>(OP_SESSION_SEND, bytes)
                .await
            {
                self.note_opened_send(project_root, session, &response);
            }
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scope_owner::upgrade_readiness::{
        tests::{selector, upgrade_refusal, Owner, Registered},
        Publication, Readiness, ResendGeneration, UPGRADE_RESEND_BACKOFF,
    };
    use crate::test_support::runner::ScriptedBroca;

    #[tokio::test(start_paused = true)]
    async fn scoped_runner_resends_same_wire_bytes_only_after_the_recorded_fence() {
        let owner = Arc::new(Owner::new(Readiness::Ready(0)));
        let _registration = Registered::install(owner.clone());
        owner.set_resend(ResendGeneration::Retiring {
            current: 0,
            target: 1,
        });
        let invocations = Arc::new(std::sync::Mutex::new(Vec::new()));
        let wire = ScriptedBroca::new({
            let invocations = Arc::clone(&invocations);
            Arc::new(move |_, request| {
                let mut calls = invocations.lock().unwrap();
                calls.push((tokio::time::Instant::now(), request));
                let result = if calls.len() <= 2 {
                    Err(serde_json::to_value(upgrade_refusal()).unwrap())
                } else {
                    Ok(json!({"state":"active"}))
                };
                Box::pin(std::future::ready(result))
            })
        });
        let runner = wire.consumer();
        let scope = selector();
        let mut send = Box::pin(runner.send_call(
            Path::new("/"),
            "scoped",
            Some(&scope),
            OP_SESSION_SEND,
            json!({"send_id":"stable","prompt":"hello","delivery":"steer"}),
        ));
        assert!(futures_util::poll!(&mut send).is_pending());
        assert_eq!(invocations.lock().unwrap().len(), 1);
        tokio::time::advance(UPGRADE_RESEND_BACKOFF).await;
        assert!(futures_util::poll!(&mut send).is_pending());
        assert_eq!(
            invocations.lock().unwrap().len(),
            1,
            "the old fence must not get a second attempt"
        );
        owner.set_resend(ResendGeneration::Starting(1));
        assert!(futures_util::poll!(&mut send).is_pending());
        owner.set_resend(ResendGeneration::Ready(1));
        let ready = tokio::time::Instant::now();
        assert!(futures_util::poll!(&mut send).is_pending());
        assert_eq!(
            invocations.lock().unwrap().len(),
            2,
            "send immediately when the target is ready"
        );
        assert_eq!(invocations.lock().unwrap()[1].0, ready);
        tokio::time::advance(UPGRADE_RESEND_BACKOFF - Duration::from_millis(1)).await;
        assert!(futures_util::poll!(&mut send).is_pending());
        assert_eq!(invocations.lock().unwrap().len(), 2);
        send.await.unwrap();
        let calls = invocations.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert!(calls[2].0 - calls[1].0 >= UPGRADE_RESEND_BACKOFF);
        assert!(calls.iter().all(|(_, request)| request == &calls[0].1));
        assert_eq!(calls[0].1["params"]["send_id"], "stable");
        assert_eq!(calls[0].1["params"]["delivery"], "steer");
    }

    #[tokio::test(start_paused = true)]
    async fn a_starting_generation_retries_on_its_own_ready_but_not_past_the_deadline() {
        let owner = Arc::new(Owner::new(Readiness::Waiting));
        let _registration = Registered::install(owner.clone());
        owner.set_resend(ResendGeneration::Starting(7));
        let wire = ScriptedBroca::new(Arc::new(|_, _| {
            Box::pin(std::future::ready(Err(serde_json::to_value(
                upgrade_refusal(),
            )
            .unwrap())))
        }));
        let runner = wire.consumer();
        let start = tokio::time::Instant::now();
        let mut call = Box::pin(runner.managed_call(
            runner.target.clone(),
            BindIdentity::new("core", "oneshot"),
            br#"{"method":"llm.oneshot","params":{}}"#.to_vec(),
            CallOptions {
                timeout: Duration::from_millis(1100),
                ..CallOptions::default()
            },
        ));
        assert!(futures_util::poll!(&mut call).is_pending());
        assert_eq!(wire.calls.lock().unwrap().len(), 1);
        tokio::time::advance(Duration::from_millis(200)).await;
        assert!(futures_util::poll!(&mut call).is_pending());
        assert_eq!(wire.calls.lock().unwrap().len(), 1);
        owner.set_resend(ResendGeneration::Ready(7));
        assert!(futures_util::poll!(&mut call).is_pending());
        assert_eq!(wire.calls.lock().unwrap().len(), 2);
        assert!(
            matches!(call.await, Err(CallError::NotSent(cause)) if cause.is::<upgrade_readiness::HoldError>())
        );
        assert_eq!(
            tokio::time::Instant::now() - start,
            Duration::from_millis(1100)
        );
        assert_eq!(wire.calls.lock().unwrap().len(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn scoped_runner_hold_does_not_write_evidence_and_unscoped_send_is_unchanged() {
        let owner = Arc::new(Owner::new(Readiness::Waiting));
        let _registration = Registered::install(owner.clone());
        let wire = ScriptedBroca::new(Arc::new(|_, _| Box::pin(async { Ok(json!({})) })));
        let runner = wire.consumer();
        let root = Path::new("/");
        let selector = selector();
        let scoped_key = (root.to_path_buf(), "scoped".to_owned(), "one".to_owned());
        let plain_key = (root.to_path_buf(), "plain".to_owned(), "two".to_owned());
        let params = json!({"send_id":"one","prompt":"scoped"});
        let mut held = Box::pin(runner.send_call(
            root,
            "scoped",
            Some(&selector),
            OP_SESSION_SEND,
            params.clone(),
        ));
        assert!(futures_util::poll!(&mut held).is_pending());
        assert!(!runner.send_evidence.lock().await.contains_key(&scoped_key));
        assert!(wire.scoped_calls.lock().unwrap().is_empty());

        runner
            .send_call(
                root,
                "plain",
                None,
                OP_SESSION_SEND,
                json!({"send_id":"two","prompt":"unscoped"}),
            )
            .await
            .unwrap();
        assert_eq!(
            runner.send_evidence.lock().await.get(&plain_key),
            Some(&None)
        );
        let unscoped = wire
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, _, body)| body["method"] == OP_SESSION_SEND)
            .map(|(_, _, body)| body["params"].clone())
            .collect::<Vec<_>>();
        assert_eq!(
            unscoped,
            [json!({
                "send_id":"two",
                "prompt":"unscoped",
                "conversation_key":"core-session:a116c9ed46d6207734a43317d30fd88f52ac8634c37d904bbf4e41d865f90475"
            })]
        );

        owner.set(Readiness::Ready(1), Publication::Pending);
        assert!(futures_util::poll!(&mut held).is_pending());
        assert!(!runner.send_evidence.lock().await.contains_key(&scoped_key));
        owner.set(Readiness::Ready(1), Publication::Current);
        held.await.unwrap();
        assert_eq!(
            runner.send_evidence.lock().await.get(&scoped_key),
            Some(&None)
        );
        assert_eq!(
            wire.scoped_calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, body, _)| body["method"] == OP_SESSION_SEND)
                .count(),
            1
        );

        owner.set(Readiness::Waiting, Publication::Current);
        let unsent = runner
            .send_call(
                root,
                "scoped",
                Some(&selector),
                OP_SESSION_SEND,
                json!({"send_id":"three"}),
            )
            .await;
        assert!(matches!(unsent, Err(CallError::NotSent(_))));
        assert!(!runner.send_evidence.lock().await.contains_key(&(
            root.to_path_buf(),
            "scoped".into(),
            "three".into()
        )));
    }
}
