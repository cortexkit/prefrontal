//! Operator-app leases for the catalog's head-session reader.

use crate::{
    manager_runtime::ManagerRuntime,
    runner_head_refresh::{readers_plan, voice_sender},
    runner_head_runtime::RunnerHeadPlanTarget,
};
use prefrontal_core_store::head_reader::{AppRoute, Lease, Purpose};
use serde::Deserialize;
use serde_json::{json, Value};
use subc_protocol::ErrorBody;

pub const GRANT: &str = "head_reader.grant";
pub const END: &str = "head_reader.end";
pub const LIST: &str = "head_reader.list";
pub const BOARD: &str = "head_reader.board";
pub const CAPABILITY: &str = "head-session-read/v1";
pub const VOICE_FRONT_CAPABILITY: &str = "head-session-voice-front/v1";
pub(crate) static CHANGED: tokio::sync::Notify = tokio::sync::Notify::const_new();

pub fn handles(op: &str) -> bool {
    matches!(op, GRANT | END | LIST | BOARD)
}

mod board;
fn refuse(code: &str) -> ErrorBody {
    ErrorBody::new(code, refusal_text(code))
}

/// The apps show their own sentence for these codes; this text is for anyone
/// reading the raw reply.
pub(crate) fn refusal_text(code: &str) -> &'static str {
    match code {
        "head_reader_operator_required" => {
            "Only the Alfonso phone or desktop app can grant, end or list chat-read leases."
        }
        "invalid_params" => {
            "Send only agent_id, naming the agent. head_reader.list also accepts no agent_id, to list every agent's leases."
        }
        "head_reader_store" => "Core couldn't read or write its lease records. Try again.",
        "head_reader_call_ended" => "That call's lease has already ended (a newer call replaced it, it was ended, or it expired), so it can't be renewed. Start a new call to grant again.",
        "head_reader_catalog_unavailable" => {
            "Core couldn't read the module list to find the chat reader. Try again."
        }
        "head_reader_unavailable" => {
            "No running module offers to read agent chats (capability head-session-read/v1), so there is nothing to admit."
        }
        "head_reader_ambiguous" => {
            "More than one running module offers to read agent chats (capability head-session-read/v1), so core can't tell which one to admit."
        }
        "head_reader_unknown_head" => "No agent has this id.",
        "head_reader_head_retired" => "This agent is retired.",
        "head_reader_head_moving" => {
            "This agent is moving or its host is restarting. Grant the lease again once it has settled."
        }
        "head_reader_not_on_runner" => {
            "This agent isn't hosted on a runner, so its chat can't be shared this way."
        }
        "head_reader_app_readers_unsupported" => {
            "This agent's runner can't admit another reader into a running chat."
        }
        "head_reader_head_changed" => {
            "The agent moved or restarted while the lease was being granted. Grant it again."
        }
        "head_reader_lease_owner_required" => {
            "A module may only end a voice lease it holds itself, and this agent has no voice lease for it. Leases granted by the apps are ended by the apps."
        }
        _ => "Unknown head_reader operation.",
    }
}
/// The request fields a lease log line names, read before the request is
/// consumed. Missing fields log as "-" so a malformed request still leaves a
/// trace of who asked; a grant without `purpose` is a plain read lease.
fn request_summary(params: &Value) -> [String; 3] {
    let field = |key: &str| params[key].as_str().unwrap_or("-").to_owned();
    [field("agent_id"), field("purpose"), field("call_id")]
}

/// One line per grant or end, granted or refused. Without it a refused call
/// from an app leaves no trace here, because the refusal goes back to the app
/// alone.
fn log_outcome(
    method: &str,
    [agent, purpose, call]: &[String; 3],
    caller: Option<String>,
    result: &Result<Value, ErrorBody>,
) {
    let caller = caller.unwrap_or_else(|| "-".to_owned());
    match result {
        Ok(reply) => {
            let outcome = reply
                .get("outcome")
                .or_else(|| reply.pointer("/refresh/outcome"))
                .and_then(Value::as_str)
                .unwrap_or("-");
            let lease = reply
                .pointer("/lease/lease_id")
                .map_or_else(|| "-".to_owned(), Value::to_string);
            tracing::info!(
                method,
                agent_id = %agent,
                purpose = %purpose,
                call_id = %call,
                caller = %caller,
                lease_id = %lease,
                outcome,
                "head reader lease call answered"
            );
        }
        Err(error) => tracing::warn!(
            method,
            agent_id = %agent,
            purpose = %purpose,
            call_id = %call,
            caller = %caller,
            code = %error.code,
            "head reader lease call refused"
        ),
    }
}

fn store_error(_: impl std::fmt::Display) -> ErrorBody {
    refuse("head_reader_store")
}

pub(crate) fn compose_readers(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    agent: &str,
    spec: &mut crate::fetch_plan::plan::PlanSpec,
    supported: bool,
    now: i64,
) -> Result<(), ErrorBody> {
    if supported {
        for lease in store
            .head_reader_active_leases(agent, now)
            .map_err(store_error)?
        {
            let reader = lease.reader_module;
            if !spec.readers.contains(&reader) {
                spec.readers.push(reader.clone());
            }
            if lease.purpose == Purpose::VoiceFront && spec.runner_capabilities.declares_fork_answer
            {
                spec.senders.retain(|sender| sender.module != reader);
                spec.senders.push(voice_sender(
                    &reader,
                    spec.runner_capabilities.declares_notice_yield,
                ));
                if !spec.fork_callers.contains(&reader) {
                    spec.fork_callers.push(reader);
                }
            }
        }
    }
    Ok(())
}

pub fn resolve_reader(modules: &[Value]) -> Result<String, ErrorBody> {
    resolve_module(modules, Purpose::Read)
}

fn voice_unavailable(reason: &str) -> ErrorBody {
    let message = match reason {
        "fork_answer_missing" => {
            "This agent's runner can't answer quick side questions about a running chat (capability fork_answer), so a live call can't use it."
        }
        "delivery_order_missing" => {
            "This agent's runner can't take turns started by another module (capability delivery_order), so a live call can't use it."
        }
        "app_readers_missing" => {
            "This agent's runner can't admit another module into a running chat (capability app_readers), so a live call can't use it."
        }
        "say_unavailable" => "This agent doesn't use the say tool, so it can't answer a live call. Calls work only with agents whose active persona uses say.",
        "module_missing" => {
            "No running module offers live calls (capability head-session-voice-front/v1), so there is nothing to admit."
        }
        "module_ambiguous" => {
            "More than one running module offers live calls (capability head-session-voice-front/v1), so core can't tell which one to admit."
        }
        _ => "This agent can't take a live call right now.",
    };
    let mut error = ErrorBody::new("voice_front_unavailable", message);
    error.detail = Some(json!({"reason":reason}));
    error
}

pub(crate) fn resolve_module(modules: &[Value], purpose: Purpose) -> Result<String, ErrorBody> {
    let capability = if purpose == Purpose::VoiceFront {
        VOICE_FRONT_CAPABILITY
    } else {
        CAPABILITY
    };
    let mut readers = std::collections::BTreeSet::new();
    for module in modules {
        if module
            .pointer("/capabilities/provides")
            .and_then(Value::as_array)
            .is_some_and(|items| items.iter().any(|item| item.as_str() == Some(capability)))
        {
            if let Some(id) = module["module_id"].as_str() {
                readers.insert(id.to_owned());
            }
        }
    }
    match readers.len() {
        0 if purpose == Purpose::VoiceFront => Err(voice_unavailable("module_missing")),
        2.. if purpose == Purpose::VoiceFront => Err(voice_unavailable("module_ambiguous")),
        0 => Err(refuse("head_reader_unavailable")),
        1 => Ok(readers.pop_first().unwrap()),
        _ => Err(refuse("head_reader_ambiguous")),
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AgentRequest {
    agent_id: String,
    #[serde(default)]
    purpose: Purpose,
    call_id: Option<String>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ListRequest {
    agent_id: Option<String>,
}

pub(crate) async fn refresh_readers(
    store: &prefrontal_core_store::AlfonsoCoreStore,
    binding: &prefrontal_core_store::runner_head::RunnerHeadBinding,
    target: &RunnerHeadPlanTarget,
    leases: &[Lease],
    active: &[Lease],
    modules: &[Value],
    now: i64,
) -> Result<Value, ErrorBody> {
    let plan = readers_plan(
        &binding.plan,
        leases,
        active,
        modules,
        Some(target.runner_capabilities.declares_notice_yield),
    );
    if plan == binding.plan {
        store
            .head_reader_cleanup_complete(binding, leases)
            .map_err(store_error)?;
        return Ok(
            json!({"generation":null,"outcome":"unchanged","policy":null,"applies_from_next_run":false}),
        );
    }
    // The shared refresh path sends admission-only edits immediately, but keeps
    // an already pending prompt change deferred while admitting the new readers.
    // An end that returns the plan to the one the runner applied goes at
    // on_prefix_rebuild: the runner holds one pending generation, so accepting
    // it drops the pending grant before that grant ever applies.
    let outcome = crate::runner_head_refresh::refresh(
        store,
        binding,
        target.port.as_ref(),
        &plan,
        None,
        false,
        now,
    )
    .await?;
    let status = outcome.status;
    // A refresh can leave the accepted plan unchanged without sending the
    // proposed removal. Only release the rows if the binding has the new plan.
    if accepted_status(&status)
        && store
            .runner_head_binding(&binding.agent_id)
            .map_err(store_error)?
            .is_some_and(|current| {
                current.runner_module == binding.runner_module
                    && current.native_session == binding.native_session
                    && readers_plan(&current.plan, leases, active, modules, None) == current.plan
            })
    {
        store
            .head_reader_cleanup_complete(binding, leases)
            .map_err(store_error)?;
    }
    Ok(
        json!({"generation":status["generation"],"outcome":status["outcome"],"policy":status["policy"],"applies_from_next_run":status["reply"]["applies_from_next_run"]}),
    )
}

impl ManagerRuntime {
    pub async fn head_reader_op(
        &self,
        method: &str,
        params: Value,
        route: Option<AppRoute>,
    ) -> Result<Value, ErrorBody> {
        if method == BOARD {
            return self.head_reader_board(params, None).await;
        }
        let summary = (method != LIST).then(|| request_summary(&params));
        let result = self.head_reader_op_inner(method, params, route).await;
        if let Some(summary) = summary {
            log_outcome(
                method,
                &summary,
                route.map(|route| route.as_str().to_owned()),
                &result,
            );
        }
        result
    }

    async fn head_reader_op_inner(
        &self,
        method: &str,
        params: Value,
        route: Option<AppRoute>,
    ) -> Result<Value, ErrorBody> {
        if route.is_none() {
            return Err(refuse("head_reader_operator_required"));
        }
        let modules = if method == LIST {
            vec![]
        } else {
            match self.daemon_catalog_modules().await {
                Ok(modules) => modules,
                Err(_) if method == END => vec![],
                Err(_) => return Err(refuse("head_reader_catalog_unavailable")),
            }
        };
        self.head_reader_op_with_clock(
            method,
            params,
            route,
            None,
            &modules,
            &crate::clock::now_ms,
            self,
        )
        .await
    }

    /// The dispatcher supplies a daemon-attested, unscoped module principal.
    /// Request fields never select the module whose lease can be ended.
    pub async fn head_reader_end_from_module(
        &self,
        params: Value,
        module: &str,
    ) -> Result<Value, ErrorBody> {
        let summary = request_summary(&params);
        let modules = self.daemon_catalog_modules().await.unwrap_or_default();
        let result = self
            .head_reader_op_with_clock(
                END,
                params,
                None,
                Some(module),
                &modules,
                &crate::clock::now_ms,
                self,
            )
            .await;
        log_outcome(END, &summary, Some(format!("module {module}")), &result);
        result
    }

    #[cfg(test)]
    pub(crate) async fn head_reader_op_using(
        &self,
        method: &str,
        params: Value,
        route: Option<AppRoute>,
        modules: &[Value],
        now: i64,
        backend: &dyn crate::runner_head_runtime::RunnerHeadStartBackend,
    ) -> Result<Value, ErrorBody> {
        self.head_reader_op_with_clock(method, params, route, None, modules, &(|| now), backend)
            .await
    }

    async fn head_reader_op_with_clock(
        &self,
        method: &str,
        params: Value,
        route: Option<AppRoute>,
        caller_module: Option<&str>,
        modules: &[Value],
        clock: &(dyn Fn() -> i64 + Sync),
        backend: &dyn crate::runner_head_runtime::RunnerHeadStartBackend,
    ) -> Result<Value, ErrorBody> {
        if route.is_none() && !(method == END && caller_module.is_some()) {
            return Err(refuse("head_reader_operator_required"));
        }
        if method == LIST {
            let request: ListRequest =
                serde_json::from_value(params).map_err(|_| refuse("invalid_params"))?;
            return Ok(
                json!({"leases":self.store.head_reader_list(request.agent_id.as_deref()).map_err(store_error)?}),
            );
        }
        let request: AgentRequest =
            serde_json::from_value(params).map_err(|_| refuse("invalid_params"))?;
        if request.agent_id.trim().is_empty() {
            return Err(refuse("invalid_params"));
        }
        if request.call_id.as_ref().is_some_and(|call_id| {
            call_id.is_empty()
                || call_id.len() > 128
                || !call_id.bytes().all(|byte| (b'!'..=b'~').contains(&byte))
        }) {
            return Err(ErrorBody::new("invalid_params", "call_id must be 1 to 128 visible ASCII characters, with no spaces or control characters."));
        }
        if caller_module.is_some() && request.purpose != Purpose::VoiceFront {
            return Err(refuse("head_reader_lease_owner_required"));
        }
        let _guard = crate::runner_head_refresh::head_lock(&request.agent_id).await;
        let now = clock();
        if let (Some(module), Some(call_id)) = (caller_module, request.call_id.as_deref()) {
            let current = self.store.head_reader_open().map_err(store_error)?;
            if !current.iter().any(|lease| {
                lease.agent_id == request.agent_id
                    && lease.purpose == request.purpose
                    && lease.reader_module == module
                    && lease.call_id.as_deref() == Some(call_id)
                    && lease.expires_at > now
            }) {
                return Ok(json!({"outcome":"not_current_call"}));
            }
        }
        let target = self
            .head_reader_target_using(&request.agent_id, now, backend)
            .await;
        let now = clock();
        let mut leases: Vec<Lease> = self
            .store
            .head_reader_open()
            .map_err(store_error)?
            .into_iter()
            .filter(|lease| lease.agent_id == request.agent_id)
            .collect();
        if method == GRANT {
            let (binding, target) = target.map_err(|error| {
                if request.purpose == Purpose::VoiceFront
                    && error.code == "head_reader_app_readers_unsupported"
                {
                    voice_unavailable("app_readers_missing")
                } else {
                    error
                }
            })?;
            if request.purpose == Purpose::VoiceFront {
                if !crate::runner_head::declares_group(
                    &target.describe,
                    cortexkit_role_llm_runner::capabilities::FORK_ANSWER,
                ) {
                    return Err(voice_unavailable("fork_answer_missing"));
                }
                if !crate::runner_head::declares_group(
                    &target.describe,
                    cortexkit_role_llm_runner::capabilities::DELIVERY_ORDER,
                ) {
                    return Err(voice_unavailable("delivery_order_missing"));
                }
            }
            let reader = resolve_module(modules, request.purpose)?;
            if request.purpose == Purpose::VoiceFront && !self.bound_head_uses_say(&binding)? {
                return Err(voice_unavailable("say_unavailable"));
            }
            let location = self
                .store
                .locate_runner_head(&request.agent_id)
                .map_err(store_error)?;
            let prefrontal_core_store::runner_head::RunnerHeadLookup::Located(location) = location
            else {
                return Err(refuse("head_reader_not_on_runner"));
            };
            let lease = self
                .store
                .head_reader_grant_for(
                    &request.agent_id,
                    &reader,
                    request.purpose,
                    request.call_id.as_deref(),
                    route.unwrap(),
                    now,
                    &binding.runner_module,
                    &binding.native_session,
                    location.residence_epoch,
                )
                .map_err(|error| {
                    if error.kind()
                        == prefrontal_core_store::CoreStoreErrorKind::Refused(
                            prefrontal_core_store::StoreRefusal::HeadReaderCallEnded,
                        )
                    {
                        refuse("head_reader_call_ended")
                    } else {
                        store_error(error)
                    }
                })?
                .ok_or_else(|| refuse("head_reader_head_changed"))?;
            if !leases.iter().any(|old| old.lease_id == lease.lease_id) {
                leases.push(lease.clone());
            }
            CHANGED.notify_one();
            let active = self
                .store
                .head_reader_active_leases(&request.agent_id, now)
                .map_err(store_error)?;
            let refresh = refresh_readers(
                &self.store,
                &binding,
                &target,
                &leases,
                &active,
                modules,
                now,
            )
            .await
            .map_err(placeholder)?;
            return Ok(json!({"lease":lease,"refresh":refresh}));
        }
        if method != END {
            return Err(refuse("unknown_method"));
        }
        let ending: Vec<_> = leases
            .iter()
            .filter(|lease| {
                lease.purpose == request.purpose
                    && caller_module.is_none_or(|module| lease.reader_module == module)
                    && caller_module.is_none_or(|_| {
                        request.call_id.as_deref().is_none_or(|call_id| {
                            lease.call_id.as_deref() == Some(call_id) && lease.expires_at > now
                        })
                    })
            })
            .collect();
        if caller_module.is_some() && ending.is_empty() {
            if request.call_id.is_some() {
                return Ok(json!({"outcome":"not_current_call"}));
            }
            return Err(refuse("head_reader_lease_owner_required"));
        }
        let active: Vec<_> = self
            .store
            .head_reader_active_leases(&request.agent_id, now)
            .map_err(store_error)?
            .into_iter()
            .filter(|lease| !ending.iter().any(|ended| ended.lease_id == lease.lease_id))
            .collect();
        let result = match target {
            Ok((binding, target)) => {
                refresh_readers(
                    &self.store,
                    &binding,
                    &target,
                    &leases,
                    &active,
                    modules,
                    now,
                )
                .await
            }
            Err(error) => Err(error),
        };
        let revoked = accepted(&result);
        for lease in &ending {
            self.store
                .head_reader_close(
                    lease.lease_id,
                    if lease.expires_at <= now {
                        "expired"
                    } else {
                        "ended"
                    },
                    (lease.expires_at > now).then_some(route).flatten(),
                    now,
                    revoked,
                )
                .map_err(store_error)?;
        }
        CHANGED.notify_one();
        Ok(json!({"ended":ending.len(),"refresh":result.map_err(placeholder)?}))
    }

    async fn head_reader_target_using(
        &self,
        agent: &str,
        now: i64,
        backend: &dyn crate::runner_head_runtime::RunnerHeadStartBackend,
    ) -> Result<
        (
            prefrontal_core_store::runner_head::RunnerHeadBinding,
            crate::runner_head_runtime::RunnerHeadPlanTarget,
        ),
        ErrorBody,
    > {
        let row = self
            .store
            .get_agent_row(agent)
            .map_err(store_error)?
            .ok_or_else(|| refuse("head_reader_unknown_head"))?;
        if row.terminal.is_some() {
            return Err(refuse("head_reader_head_retired"));
        }
        if self
            .store
            .head_reader_move_held(agent, now)
            .map_err(store_error)?
        {
            return Err(refuse("head_reader_head_moving"));
        }
        let prefrontal_core_store::runner_head::RunnerHeadLookup::Located(_) =
            self.store.locate_runner_head(agent).map_err(store_error)?
        else {
            return Err(refuse("head_reader_not_on_runner"));
        };
        let binding = self
            .store
            .runner_head_binding(agent)
            .map_err(store_error)?
            .ok_or_else(|| refuse("head_reader_not_on_runner"))?;
        let target = backend
            .target(&crate::runner_head::AdoptRequest {
                agent_id: agent.to_owned(),
                runner_module: binding.runner_module.clone(),
                project_root: binding.project_root.clone(),
                model: crate::runner_head::binding_model(&binding).map_err(placeholder)?,
            })
            .await
            .map_err(placeholder)?;
        if !crate::fetch_plan::admission::describe_advertises_app_readers(&target.describe) {
            return Err(refuse("head_reader_app_readers_unsupported"));
        }
        Ok((binding, target))
    }

    /// Lifecycle changes must still work during runner outages. Record whether
    /// the runner accepted the removal before the transaction closes the lease.
    pub(crate) async fn revoke_head_reader_before_transition(&self, agent: &str) {
        // Most moves and holds involve an agent with no lease; they must not
        // wait behind a running plan refresh for the lock.
        if self
            .store
            .head_reader_open()
            .is_ok_and(|rows| !rows.iter().any(|row| row.agent_id == agent))
        {
            return;
        }
        let _guard = crate::runner_head_refresh::head_lock(agent).await;
        self.revoke_head_reader_before_transition_locked(agent)
            .await;
    }

    pub(crate) async fn revoke_head_reader_before_transition_locked(&self, agent: &str) {
        if self
            .store
            .head_reader_open()
            .ok()
            .is_some_and(|rows| !rows.iter().any(|row| row.agent_id == agent))
        {
            return;
        }
        let modules = match self.daemon_catalog_modules().await {
            Ok(modules) => modules,
            Err(_) => vec![],
        };
        self.revoke_head_reader_using(agent, &modules, crate::clock::now_ms(), self)
            .await;
    }

    pub(crate) async fn revoke_head_reader_using(
        &self,
        agent: &str,
        modules: &[Value],
        now: i64,
        backend: &dyn crate::runner_head_runtime::RunnerHeadStartBackend,
    ) {
        let leases: Vec<_> = match self.store.head_reader_open() {
            Ok(rows) => rows
                .into_iter()
                .filter(|row| row.agent_id == agent)
                .collect(),
            Err(error) => {
                tracing::warn!(agent,%error,"Cannot read head reader leases before transition");
                return;
            }
        };
        if leases.is_empty() {
            return;
        }
        let result = async {
            let (binding, target) = self.head_reader_target_using(agent, now, backend).await?;
            refresh_readers(&self.store, &binding, &target, &leases, &[], modules, now).await
        }
        .await;
        if !accepted(&result) {
            for lease in &leases {
                tracing::warn!(agent,reader=%lease.reader_module,error=?result,"Head reader revocation was not confirmed before transition");
            }
        }
        if let Err(error) = self
            .store
            .head_reader_mark_revoked(agent, accepted(&result))
        {
            tracing::warn!(agent,%error,"Cannot record head reader revocation");
        }
    }

    pub(crate) async fn expire_head_readers(&self, now: i64) {
        if self
            .store
            .head_reader_deadline()
            .ok()
            .flatten()
            .is_none_or(|at| at > now)
        {
            return;
        }
        let modules = match self.daemon_catalog_modules().await {
            Ok(modules) => modules,
            Err(error) => {
                tracing::warn!(error=?error,"Cannot read catalog to revoke head readers");
                vec![]
            }
        };
        self.expire_head_readers_using(now, &modules, self).await;
    }

    pub(crate) async fn reconcile_head_reader_permissions(&self, now: i64) {
        let leases = match self.store.head_reader_reconcile_leases() {
            Ok(rows) => rows,
            Err(error) => {
                tracing::warn!(%error,"Cannot reconcile head reader permissions");
                return;
            }
        };
        if leases.is_empty() {
            return;
        }
        let modules = match self.daemon_catalog_modules().await {
            Ok(modules) => modules,
            Err(error) => {
                tracing::warn!(error=?error,"Cannot reconcile head readers without the catalog");
                return;
            }
        };
        self.reconcile_head_reader_permissions_using(now, &modules, self, &leases)
            .await;
    }

    pub(crate) async fn reconcile_head_reader_permissions_using(
        &self,
        now: i64,
        modules: &[Value],
        backend: &dyn crate::runner_head_runtime::RunnerHeadStartBackend,
        leases: &[Lease],
    ) {
        use crate::runner_head_refresh::scope_parking;
        let agents: std::collections::BTreeSet<_> =
            leases.iter().map(|lease| lease.agent_id.as_str()).collect();
        for agent in agents {
            let _guard = crate::runner_head_refresh::head_lock(agent).await;
            let rows: Vec<_> = leases
                .iter()
                .filter(|lease| lease.agent_id == agent)
                .cloned()
                .collect();
            let result = async {
                if scope_parking::parked(&self.store, agent)? {
                    return Ok(Value::Null);
                }
                let Some(binding) = self.store.runner_head_binding(agent).map_err(store_error)?
                else {
                    return Ok(Value::Null);
                };
                let active = self
                    .store
                    .head_reader_active_leases(agent, now)
                    .map_err(store_error)?;
                if readers_plan(&binding.plan, &rows, &active, modules, None) == binding.plan {
                    self.store
                        .head_reader_cleanup_complete(&binding, &rows)
                        .map_err(store_error)?;
                    return Ok(Value::Null);
                }
                let (binding, target) = self.head_reader_target_using(agent, now, backend).await?;
                refresh_readers(&self.store, &binding, &target, &rows, &active, modules, now).await
            }
            .await;
            if let Err(error) = result {
                if !scope_parking::is_scope_fetch_refusal(&error) {
                    tracing::warn!(agent,error=?error,"Head reader permission reconciliation failed");
                }
            }
        }
    }

    pub(crate) async fn expire_head_readers_using(
        &self,
        now: i64,
        modules: &[Value],
        backend: &dyn crate::runner_head_runtime::RunnerHeadStartBackend,
    ) {
        let expired_agents: std::collections::BTreeSet<String> = match self.store.head_reader_open()
        {
            Ok(leases) => leases
                .into_iter()
                .filter(|lease| lease.expires_at <= now)
                .map(|lease| lease.agent_id)
                .collect(),
            Err(error) => {
                tracing::warn!(%error,"Cannot list expiring head readers");
                return;
            }
        };
        for agent in expired_agents {
            // Leases are read again under the head's lock: one may have been
            // replaced or ended while an earlier head was being handled.
            let _guard = crate::runner_head_refresh::head_lock(&agent).await;
            let leases = match self.store.head_reader_open() {
                Ok(leases) => leases,
                Err(error) => {
                    tracing::warn!(%error,"Cannot list expiring head readers");
                    return;
                }
            };
            for lease in leases
                .into_iter()
                .filter(|lease| lease.agent_id == agent && lease.expires_at <= now)
            {
                self.expire_head_reader_lease(lease, now, modules, backend)
                    .await;
            }
        }
    }

    async fn expire_head_reader_lease(
        &self,
        lease: Lease,
        now: i64,
        modules: &[Value],
        backend: &dyn crate::runner_head_runtime::RunnerHeadStartBackend,
    ) {
        use crate::runner_head_refresh::scope_parking;
        let result = scope_parking::run_automatic(&self.store, &lease.agent_id, async {
            let (binding, target) = self
                .head_reader_target_using(&lease.agent_id, now, backend)
                .await?;
            let active = self
                .store
                .head_reader_active_leases(&lease.agent_id, now)
                .map_err(store_error)?;
            refresh_readers(
                &self.store,
                &binding,
                &target,
                std::slice::from_ref(&lease),
                &active,
                modules,
                now,
            )
            .await
        })
        .await;
        let revoked = result
            .as_ref()
            .is_ok_and(|status| status.as_ref().is_some_and(accepted_status));
        if !revoked
            && !matches!(&result, Ok(None))
            && !result
                .as_ref()
                .is_err_and(|error| scope_parking::is_scope_fetch_refusal(error))
        {
            tracing::warn!(agent=%lease.agent_id,reader=%lease.reader_module,error=?result,"Expired head reader removal was not confirmed");
        }
        if let Err(error) =
            self.store
                .head_reader_close(lease.lease_id, "expired", None, now, revoked)
        {
            tracing::warn!(%error,agent=%lease.agent_id,"Cannot close expired head reader");
        }
    }

    pub async fn dispatch_operator_dnd(
        &self,
        method: &str,
        params: Value,
        operator: bool,
        owner: Option<prefrontal_core_store::inbox::MoveHoldOwner>,
    ) -> Result<Value, crate::op_error::ManagerOpError> {
        if operator && method == "dnd.set" {
            if let Some(agent) = owner.and_then(|owner| {
                crate::inbox::phone::move_hold_target(&params, crate::clock::now_ms(), owner)
            }) {
                self.revoke_head_reader_before_transition(&agent).await;
            }
        }
        let sleep = (operator
            && owner == Some(prefrontal_core_store::inbox::MoveHoldOwner::Person)
            && (method != "dnd.set" || self.sets_session_holds()))
        .then(|| crate::inbox::phone::person_sleep_target(method, &params))
        .flatten();
        let store = self.store.clone();
        let method = method.to_owned();
        let reply = tokio::task::spawn_blocking(move || {
            crate::inbox::phone::dispatch_operator(
                &method,
                params,
                &store,
                operator,
                owner,
                crate::clock::now_ms(),
            )
        })
        .await
        .map_err(|error| {
            tracing::warn!(%error,"DND operator dispatch failed");
            crate::op_error::ManagerOpError {
                code: "executor_error",
                message: format!("Core failed to run this request: {error}"),
            }
        })??;
        if let Some(agent) = sleep {
            // Commit first. The runner can be away, but the committed claim still counts.
            let manager = self.clone();
            let reconcile =
                tokio::spawn(async move { manager.reconcile_session_hold(&agent).await });
            let _ = tokio::time::timeout(std::time::Duration::from_secs(3), reconcile).await;
        }
        Ok(reply)
    }
}

fn accepted(result: &Result<Value, ErrorBody>) -> bool {
    result.as_ref().is_ok_and(accepted_status)
}

fn accepted_status(value: &Value) -> bool {
    matches!(
        value["outcome"].as_str(),
        Some("applied" | "unchanged" | "accepted")
    )
}
/// Errors from the runner or the agent's binding keep their own code and reason.
fn placeholder(mut error: ErrorBody) -> ErrorBody {
    error.message = format!(
        "Core couldn't change who may read this agent's chat: {}",
        error.message
    );
    error
}

#[cfg(test)]
mod tests;
