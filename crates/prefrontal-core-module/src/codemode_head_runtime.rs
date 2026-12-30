use super::*;
use prefrontal_core_module::{codemode_head, head_directory::HeadDirectory};
use subc_protocol::{
    scope::{ScopeAttributes, ScopeKind, ScopeStamp},
    ErrorBody, Principal,
};

mod sidekick_list;

fn head_stamp(route: &RouteContext) -> Option<&ScopeStamp> {
    route.scope.as_ref().filter(|stamp| {
        stamp.kind == ScopeKind::Head
            && matches!(&stamp.owner, Principal::Reserved { module_id }
                if prefrontal_core::identity::same_module(module_id, prefrontal_core::MODULE_ID))
    })
}

fn live_head_agent(
    store: &SharedStore,
    route: &RouteContext,
    stamp: &ScopeStamp,
) -> Result<Option<String>, ErrorBody> {
    use prefrontal_core_store::session_scope::SessionScopeKind;

    let bound = format!("{}:{}", route.harness, route.session);
    Ok(store
        .session_scope_for_ref(&stamp.scope_ref)
        .map_err(storage)?
        .filter(|scope| {
            scope.kind == SessionScopeKind::Head
                && scope.removed_at.is_none()
                && scope.scope_epoch == stamp.scope_epoch
                && scope.bound_session.as_deref() == Some(bound.as_str())
                && scope.agent_id == stamp.attributes.agent_id
        })
        .and_then(|scope| scope.agent_id))
}

fn storage(error: impl std::fmt::Display) -> ErrorBody {
    ErrorBody::new("store_error", error.to_string())
}

pub(super) fn head_route(
    store: &SharedStore,
    run_route: &RouteContext,
    provider: &str,
    name: &str,
    now: i64,
) -> Result<(RouteContext, Option<String>), ErrorBody> {
    let (head, outer_call_key) = codemode_head::resolve_head(
        store,
        run_route.scope.as_ref().expect("run stamp"),
        run_route.carrier.as_ref(),
        provider,
        name,
        now,
    )?;
    let mut route = route_as_head(store, run_route, head, name, "codemode_head_not_live", None)?;
    if name == "ask" {
        // The run's owner and live head were checked against core's records.
        // Let ask resolve that owner across sessions without authorizing other tools.
        if let Some(scope) = route.scope.as_mut() {
            scope.owner_authorized = true;
        }
    }
    if prefrontal_core_module::runner_head_tools::is_plexus_head_search(name)
        || prefrontal_core_module::runner_head_tools::is_cerebellum_head_tool(name)
    {
        let agent = route
            .scope
            .as_ref()
            .and_then(|scope| scope.attributes.agent_id.as_deref());
        if let Some(agent) = agent {
            let plan = prefrontal_core_module::codemode_scope::head_run_plan(
                store,
                agent,
                &route.harness,
                &route.session,
            )?;
            if plan
                .as_ref()
                .is_some_and(prefrontal_core_module::fetch_plan::plan::has_runner_head_core_item)
            {
                // A stale program cannot relay a direct owner tool through core.
                return Err(ErrorBody::new("codemode_tool_not_granted", name));
            }
        }
    }
    Ok((route, outer_call_key))
}

/// The route a runner-hosted head's call runs on: the runner's route under
/// the head's scope, re-pointed at the head's live residence session (the
/// binding's native session) and its recorded project directory, exactly as
/// a program call borrows its head. The scope row is read from core's own
/// store, never from the call.
pub(super) fn runner_head_route(
    store: &SharedStore,
    route: &RouteContext,
    binding: &prefrontal_core_store::runner_head::RunnerHeadSubscriptionBinding,
    name: &str,
) -> Result<RouteContext, ErrorBody> {
    const NOT_LIVE: &str = "runner_head_not_live";
    let stamp = route
        .scope
        .as_ref()
        .filter(|stamp| stamp.kind == ScopeKind::Head)
        .ok_or_else(|| ErrorBody::new(NOT_LIVE, "a head scope is required"))?;
    let head = store
        .session_scope_for_ref(&stamp.scope_ref)
        .map_err(storage)?
        .filter(|head| {
            head.kind == prefrontal_core_store::session_scope::SessionScopeKind::Head
                && head.removed_at.is_none()
                && head.scope_epoch == stamp.scope_epoch
                && head.agent_id.as_deref() == Some(binding.agent_id.as_str())
                && head.bound_session.is_some()
        })
        .ok_or_else(|| {
            ErrorBody::new(
                NOT_LIVE,
                "the runner head's scope is no longer live at this epoch",
            )
        })?;
    // The head's recorded project directory, else the root it was adopted with.
    let mut routed = route_as_head(
        store,
        route,
        head,
        name,
        NOT_LIVE,
        Some(binding.project_root.as_str()),
    )?;
    if routed.session != binding.native_session {
        return Err(ErrorBody::new(
            NOT_LIVE,
            "the head's residence is no longer the session its runner hosts",
        ));
    }
    // Copy owner authorization only from the daemon's stamp for the same owner.
    if let Some(head) = routed.scope.as_mut() {
        head.owner_authorized = stamp.owner == head.owner && stamp.owner_authorized;
    }
    Ok(routed)
}

/// `base` re-pointed at the live head `head` names: its residence harness and
/// session, its recorded project directory and a core-owned head stamp
/// naming its agent. `not_live` is the refusal code when the head has moved;
/// `fallback_root` is the project directory to use when none is recorded.
fn route_as_head(
    store: &SharedStore,
    base: &RouteContext,
    head: prefrontal_core_store::session_scope::SessionScopeRow,
    name: &str,
    not_live: &str,
    fallback_root: Option<&str>,
) -> Result<RouteContext, ErrorBody> {
    let agent = store
        .get_agent_row(head.agent_id.as_deref().expect("head agent"))
        .map_err(storage)?
        .ok_or_else(|| ErrorBody::new(not_live, "head agent is missing"))?;
    // The route runs as the head's live residence. The session is read through
    // the shared Live-required extractor, so a mid-move head refuses here
    // with `not_live` instead of resolving a stale session.
    let (harness, session) =
        prefrontal_core_module::agent_registry_ops::live_residence_owner(&agent)
            .ok_or_else(|| ErrorBody::new(not_live, "head has no live residence"))?;
    let caller = store
        .resolve_head(&session)
        .map_err(|e| ErrorBody::new(e.code(), e.message(name)))?;
    if caller.agent_id != agent.agent_id
        || head.bound_session.as_deref() != Some(format!("{harness}:{session}").as_str())
    {
        return Err(ErrorBody::new(not_live, "head residence changed"));
    }
    // Head calls run from the head's recorded project directory, not its live working directory.
    let root = prefrontal_core_module::codemode_scope::project_key(store, &agent, &head)
        .or_else(|| fallback_root.map(str::to_owned))
        .ok_or_else(|| ErrorBody::new(not_live, "head project directory is unavailable"))?;
    // The synthetic head stamp below names no folder, so these stored values
    // are what the caller accessor reports for these calls.
    let mut route = base.clone();
    route.route_origin_path = root.into();
    route.classified_project_id = agent.project_id;
    route.provisional = false;
    route.provisional_since = None;
    route.harness = harness.into();
    route.session = session;
    route.fed_operator = false;
    route.principal = Some(prefrontal_core::module_name!("reserved:", "").into());
    route.carrier = Some(Principal::Reserved {
        module_id: prefrontal_core::MODULE_ID.into(),
    });
    route.scope = Some(
        ScopeStamp::new(
            Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            head.scope_ref,
            head.scope_epoch,
            ScopeKind::Head,
        )
        .with_attributes(ScopeAttributes::new().with_agent_id(Some(caller.agent_id))),
    );
    Ok(route)
}

pub(super) fn text(reply: Value) -> Result<String, ErrorBody> {
    reply["rendered_text"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| ErrorBody::new("invalid_tool_result", "renderer returned no text"))
}

/// A program call's text plus the machine data it was rendered from.
///
/// The text is what the program reads; the structured value is what its await
/// resolves to beside the text. Only tools with a natural structured result
/// carry one (peer rosters, inbox pages, work views, knowhow hits). Prose-only
/// replies leave it out and the program gets the text.
#[derive(Debug)]
pub(super) struct ProgramReply {
    pub text: String,
    pub structured: Option<Value>,
    pub attachment: Option<AttachmentBody>,
}

#[derive(Debug)]
pub(super) enum AttachmentBody {
    Text,
    /// `tool-result/v1` refuses a picture without its size, and with it the whole reply.
    Image {
        mime: String,
        bytes: Vec<u8>,
        width: u32,
        height: u32,
    },
}

impl ProgramReply {
    pub(super) fn error_code(&self) -> Option<&'static str> {
        self.text
            .starts_with("Error:")
            .then_some("tool_execution_failed")
    }

    pub(super) fn text(text: String) -> Self {
        Self {
            text,
            structured: None,
            attachment: None,
        }
    }

    pub(super) fn structured(text: String, structured: Value) -> Self {
        Self {
            text,
            structured: Some(structured),
            attachment: None,
        }
    }

    /// Keep the rendered value as data only when it is an object, as
    /// `tool-result/v1` requires `structuredContent` to be one. Anything else
    /// stays prose-only so the reply still validates.
    pub(super) fn rendered(text: String, value: Value) -> Self {
        if value.is_object() {
            Self::structured(text, value)
        } else {
            Self::text(text)
        }
    }

    pub(super) fn page_read(mut self, args: &Value) -> Result<Self, ErrorBody> {
        use prefrontal_base::tool_result_pages as pages;
        let offset =
            pages::offset(args).map_err(|error| ErrorBody::new("invalid_request", error))?;
        if offset == 0 && pages::fits(&self.text, pages::MAX_MODEL_VISIBLE_BYTES) {
            return Ok(self);
        }
        let page = pages::page(
            &self.text,
            offset,
            &[],
            pages::MAX_MODEL_VISIBLE_BYTES,
            |end| {
                let mut next = args.clone();
                next["offset"] = json!(end);
                next
            },
        )
        .map_err(|error| ErrorBody::new("invalid_request", error))?;
        self.text = pages::page_text(&page);
        if self.structured.as_ref().is_some_and(|value| {
            value.to_string().len() + serde_json::to_string(&self.text).unwrap().len()
                > 64 * 1024 - 2048
        }) {
            self.structured = None;
        }
        Ok(self)
    }
}

/// A codemode refusal as a `tool-result/v1` error reply, never an Error frame.
///
/// Basal unwraps the reply only when the catalog declares the format, so every
/// refusal on this path must carry `isError: true` with a stable snake_case
/// `errorCode`. If the message already begins with the refusal's code followed
/// by `: ` or a space, pass it through so the model sees the code only once.
pub(super) fn refusal(error: ErrorBody) -> HandlerOutcome {
    let (text, structured) = refusal_parts(&error);
    tool_error_json(&error.code, text, structured)
}

pub(super) fn refusal_payload(error: &ErrorBody) -> Value {
    let (text, structured) = refusal_parts(error);
    prefrontal_core_module::tool_result_pages::result(text, Some(&error.code), Some(structured))
}

fn refusal_parts(error: &ErrorBody) -> (String, Value) {
    let text = if error.message.is_empty() {
        error.code.clone()
    } else if error
        .message
        .strip_prefix(error.code.as_str())
        .is_some_and(|rest| rest.starts_with(": ") || rest.starts_with(' '))
    {
        error.message.clone()
    } else {
        format!("{}: {}", error.code, error.message)
    };
    let mut structured = json!({"code": error.code, "message": error.message});
    if let Some(detail) = &error.detail {
        structured["detail"] = detail.clone();
    }
    (text, structured)
}

pub(super) fn program_result(outcome: HandlerOutcome) -> HandlerOutcome {
    outcome
}

pub(super) fn bound_unpaged_result(outcome: HandlerOutcome) -> HandlerOutcome {
    let HandlerOutcome::Response(body) = outcome else {
        return outcome;
    };
    use prefrontal_base::tool_result_pages as pages;
    if serde_json::from_slice::<Value>(&body)
        .is_ok_and(|value| !pages::fits_result(&value, pages::MAX_MODEL_VISIBLE_BYTES))
    {
        return tool_error_result(
            "result_too_large",
            "The result is too large to return, and this call can't be paged. Narrow the request.",
        );
    }
    HandlerOutcome::Response(body)
}

pub(super) fn pin_refusal(name: &str, mut error: ErrorBody) -> HandlerOutcome {
    if name == "ask" {
        error.detail = None;
        refusal(error)
    } else {
        error_body_outcome(error)
    }
}

async fn peer_list_with_outside_count<F, Fut>(
    params: Value,
    mut list: F,
) -> Result<Value, ErrorBody>
where
    F: FnMut(Value) -> Fut,
    Fut: std::future::Future<Output = Result<Value, ErrorBody>>,
{
    let mut reply = list(params.clone()).await?;
    let workspace = matches!(
        params.get("scope").and_then(Value::as_str),
        None | Some("workspace")
    );
    let has_query = params
        .get("query")
        .and_then(Value::as_str)
        .is_some_and(|q| !q.trim().is_empty());
    let no_matches = reply
        .get("peers")
        .and_then(Value::as_array)
        .is_some_and(Vec::is_empty);
    if workspace && has_query && no_matches && reply.get("rosterUnavailable").is_none() {
        let mut outside_params = params;
        outside_params["scope"] = json!("outside");
        if let Ok(outside) = list(outside_params).await {
            if outside.get("rosterUnavailable").is_none() {
                if let Some(count) = outside
                    .get("peers")
                    .and_then(Value::as_array)
                    .map(Vec::len)
                    .filter(|count| *count > 0)
                {
                    reply["outsideMatchCount"] = json!(count);
                }
            }
        }
    }
    Ok(reply)
}

pub(super) async fn op(
    state: &CoreState,
    route: &RouteContext,
    operation: crate::operations::Op,
    params: Value,
) -> Result<Value, ErrorBody> {
    op_with_attestation(state, route, operation, params, &[], None).await
}

pub(super) async fn op_with_attestation(
    state: &CoreState,
    route: &RouteContext,
    op: crate::operations::Op,
    mut params: Value,
    verified: &[prefrontal_core::attestation::VerifiedWords],
    observed: Option<&crate::work_tool_runtime::ask_wake::ObservedAskWake>,
) -> Result<Value, ErrorBody> {
    use crate::operations::Op;
    let method = op.row().name;
    let filing_head = if op == Op::AskRecord {
        Some(crate::stamp_plain_ask_head(&mut params, Some(route), state).await)
    } else {
        None
    };
    if op == Op::BoardRender {
        return crate::fleet_share::board::render(state, route, params)
            .await
            .map_err(|error| ErrorBody::new(error.code, error.message));
    }
    if let Some(result) =
        crate::dispatch::dispatch_workspace_peer(state, route, op, &params, verified).await
    {
        return result.map_err(|error| ErrorBody::new(error.code, error.message));
    }
    let binding = route.binding_snapshot();
    let roster = if op == Op::PeerListPeers {
        let scope = agent_registry_ops::PeerListScope::parse(&params)
            .map_err(|e| ErrorBody::new(e.code, e.message))?;
        let projects = state.projects_consumer.load();
        Some(
            agent_registry_ops::peer_list_roster_for_project(
                state.store.as_ref(),
                projects.as_ref(),
                route
                    .caller_project_from_stamp_or_unstamped_route()
                    .project_id
                    .unwrap_or(""),
                scope,
            )
            .await
            .map(|mut roster| {
                roster.record_session_activity(|session| {
                    state.manager.session_activity_reading(session)
                });
                roster
            }),
        )
    } else {
        None
    };
    let root = route.caller_project_from_stamp_or_unstamped_route().folder;
    if op == Op::WorkCampaignView {
        return crate::dispatch::work_graph::checked_campaign_view(&params, &state.manager, root)
            .await
            .map_err(|error| ErrorBody::new(error.code, error.message));
    }
    let ask_settings = crate::managed_settings::ask_settings(
        state,
        method,
        &params,
        binding
            .as_ref()
            .map(|binding| binding.origin_path.as_path())
            .or(root),
    )
    .await;
    if matches!(op, Op::AskRecord | Op::AskUpdateUserAsk) {
        crate::tool_call_dispatch::ask_pre_record::begin_recording()?;
    }
    let ask_caller_head =
        crate::ask_route_identity::ask_owner_on_route(method, Some(route), state).await;
    let ask = Some(crate::dispatch::ask::AskDispatchContext {
        observed,
        caller_head_agent: ask_caller_head.as_deref(),
        filing_head: filing_head.as_ref(),
        settings: ask_settings.as_ref(),
    });
    use crate::management_request::store::{call, StoreContext};
    let result = call(
        op,
        params,
        &state.store,
        StoreContext {
            route_project_root: root,
            principal: Some(&route.session),
            route_binding: binding.as_ref(),
            workspace_roster: roster.as_ref(),
            verified,
            ask,
            asker_dismiss_tool: op == Op::AskResolveUserAsk,
            manager: Some(&state.manager),
            ..StoreContext::default()
        },
    )
    .map_err(|e| ErrorBody::new(e.code, e.message));
    if result.is_ok() {
        // The head whose tool made the mutation: its runner may deliver its
        // queued sends as soon as this tool returns.
        let caller_head = route
            .scope
            .as_ref()
            .and_then(|stamp| stamp.attributes.agent_id.clone());
        state
            .manager
            .recheck_queued_notices_after_mutation(method, caller_head.as_deref())
            .await;
    }
    result
}

fn nonblank(value: &Value) -> Option<&str> {
    value.as_str().map(str::trim).filter(|s| !s.is_empty())
}

async fn board_waits_on_me(
    state: &CoreState,
    route: &RouteContext,
    args: &Value,
    now: i64,
) -> Result<ProgramReply, ErrorBody> {
    if args["verb"] != "show" || args.get("lane").is_some() || args.get("digest").is_some() {
        return Err(ErrorBody::new(
            "invalid_request",
            "waits_on_me works only with verb \"show\", and not with lane or digest.",
        ));
    }
    let agent = route
        .scope
        .as_ref()
        .filter(|stamp| stamp.kind == ScopeKind::Head)
        .and_then(|stamp| stamp.attributes.agent_id.as_deref())
        .filter(|id| !id.is_empty())
        .ok_or_else(|| ErrorBody::new(
                "board_waits_on_me_agent_required",
                "waits_on_me reads the waits on an agent, and this session has no agent of its own.",
            ))?;
    // Request every match at once so the whole view comes from one snapshot.
    let rows = state
        .store
        .flow_board_waits_on_agent(agent, None, usize::MAX, now)
        .map_err(|error| storage(error.message()))?;
    let mut items = rows
        .into_iter()
        .filter_map(|(key, item)| {
            (key[0] != agent && state.store.agent_held_here(&key[0]).ok() == Some(true))
                .then_some(item)
        })
        .collect::<Vec<_>>();
    let client = &state.manager.fleet_share;
    let mut missing = Vec::new();
    match client.paired().await {
        Ok(peers) => {
            let replies = futures_util::future::join_all(
                peers.iter().map(|peer| client.waits_on(peer, agent)),
            )
            .await;
            for (peer, reply) in peers.into_iter().zip(replies) {
                match reply {
                    Ok(waits) => items.extend(waits.into_iter().filter(|row| row["agent_id"].as_str().is_some_and(|id| id != agent))),
                    Err(reason) => missing.push(json!({"fingerprint":peer.fingerprint,"box_id":peer.box_id,"name":peer.name,"reason":reason})),
                }
            }
        }
        Err(reason) => {
            missing.push(json!({"reason":reason}));
        }
    }
    let mut seen = std::collections::BTreeSet::new();
    items.retain(|row| {
        row["agent_id"]
            .as_str()
            .zip(row["item_id"].as_str())
            .is_some_and(|(owner, id)| seen.insert((owner.to_owned(), id.to_owned())))
    });
    let mut text = prefrontal_core_module::board_render::render_waits_on_me(&items);
    if missing.is_empty() {
        Ok(ProgramReply::text(text))
    } else {
        use std::fmt::Write as _;
        if items.is_empty() {
            text = "No waits on you from the computers that answered.".into();
        }
        // Keep the traditional text view usable by clients without structured results.
        let _ = write!(
            text,
            "\nNot included, because these computers couldn't be read: {}",
            json!(missing)
        );
        Ok(ProgramReply::structured(
            text,
            json!({"missing_computers":missing}),
        ))
    }
}

#[cfg(test)]
pub(super) async fn execute(
    state: &Arc<CoreState>,
    route: &RouteContext,
    name: &str,
    args: &Value,
    key: &str,
    now: i64,
) -> Result<ProgramReply, ErrorBody> {
    execute_with_attestation(state, route, name, args, key, now, &[]).await
}

pub(super) async fn execute_with_attestation(
    state: &Arc<CoreState>,
    route: &RouteContext,
    name: &str,
    args: &Value,
    key: &str,
    now: i64,
    verified: &[prefrontal_core::attestation::VerifiedWords],
) -> Result<ProgramReply, ErrorBody> {
    match name {
        "board" => {
            if args["waits_on_me"].as_bool() == Some(true) {
                return prefrontal_base::heap_future::heap_future(|| {
                    board_waits_on_me(state, route, args, now)
                })
                .await?
                .page_read(args);
            }
            let mut request = args.clone();
            if let Some(ops) = request["ops"].as_array_mut() {
                let mut used = std::collections::HashSet::new();
                for (i, operation) in ops.iter_mut().enumerate() {
                    if matches!(
                        prefrontal_core_store::board_op_name(operation),
                        Some("post" | "retire" | "item")
                    ) {
                        let mut id = nonblank(&operation["sendId"])
                            .map(str::to_owned)
                            .unwrap_or_else(|| format!("{key}:board:{i}"));
                        if !used.insert(id.clone()) {
                            id = format!("{key}:board:{i}:duplicate");
                            used.insert(id.clone());
                        }
                        operation["sendId"] = json!(id);
                    }
                }
            }
            let read = request["verb"] != "update"
                && request["ops"]
                    .as_array()
                    .is_none_or(|ops| ops.iter().all(|op| op["op"] == "detail"));
            if !read && args.get("offset").is_some() {
                return Err(ErrorBody::new(
                    "invalid_request",
                    "offset works only with board show.",
                ));
            }
            if let Some(object) = request.as_object_mut() {
                object.remove("offset");
            }
            let reply = ProgramReply::text(text(op(state, route, crate::operations::Op::BoardRender, json!({"harness":route.harness,"session":route.session,"callerDirectory":route.caller_project_from_stamp_or_unstamped_route().folder,"args":request,"nowMs":now})).await?)?);
            if read {
                reply.page_read(args)
            } else {
                Ok(reply)
            }
        }
        "peer_send" => peer_send(state, route, args, key, now, verified).await,
        "peer_list" => {
            let mut params = json!({"addedBySessionID":route.session,"callerHarness":route.harness,"callerDirectory":route.caller_project_from_stamp_or_unstamped_route().folder});
            for field in ["scope", "query"] {
                if let Some(value) = nonblank(&args[field]) {
                    params[field] = json!(value);
                }
            }
            let mut reply = peer_list_with_outside_count(params, |params| {
                op(state, route, crate::operations::Op::PeerListPeers, params)
            })
            .await?;
            reply["operation"] = json!("peer_list");
            for field in ["scope", "query"] {
                if let Some(value) = nonblank(&args[field]) {
                    reply[field] = json!(value);
                }
            }
            // The roster is what the program needs as data: the same object the
            // text was rendered from, so the await resolves to agents, not prose.
            let structured = reply.clone();
            let rendered = op(state, route, crate::operations::Op::PeerRender, reply).await?;
            Ok(ProgramReply::rendered(text(rendered)?, structured))
        }
        "peer_inbox" => {
            crate::runner_head_rooms::peer_inbox(
                state,
                route,
                args,
                crate::runner_head_rooms::external::ConversationMode::Program,
                now,
            )
            .await
        }
        "room" | "meeting" => {
            crate::runner_head_rooms::room_tool_routed(state, route, name, args, key, now, verified)
                .await
        }
        "work" => crate::work_tool_runtime::execute(state, route, args, key, now).await,
        name if codemode_head::TOOLS.contains(&name) => {
            crate::runner_head_tool_runtime::execute(state, route, name, args, now).await
        }
        _ => Err(ErrorBody::new("unknown_tool", name)),
    }
}

/// Detached research uses the transport caller, including for calls made inside
/// the work tool.
pub(super) fn gather_op(
    state: &CoreState,
    route: Option<&RouteContext>,
    method: &str,
    mut params: Value,
) -> Result<Value, ErrorBody> {
    let route = route.ok_or_else(|| {
        ErrorBody::new(
            "invalid_request",
            format!("{method} requires a bound route identity"),
        )
    })?;
    if let Some(object) = params.as_object_mut() {
        stamp_transport_caller_identity(object, Some(route), &["callerSession"]);
    }
    let request_id = resolve_sidekick_request_id(&params)
        .ok()
        .flatten()
        .ok_or_else(|| {
            ErrorBody::new(
                "invalid_request",
                if method == OP_GATHER_WAIT_STATUS {
                    "gather.wait_status requires a valid requestId"
                } else {
                    "gather.cancel requires a valid sidekick research handle"
                },
            )
        })?;
    let id = params["id"]
        .as_str()
        .ok_or_else(|| ErrorBody::new("invalid_request", format!("{method} requires id")))?;
    let caller = params.get("callerSession").and_then(Value::as_str);
    let result = match method {
        OP_GATHER_WAIT_STATUS => state.manager.sidekick_result_status(
            &request_id,
            id,
            caller,
            params.get("show").and_then(Value::as_bool).unwrap_or(false),
        ),
        OP_GATHER_CANCEL => state
            .manager
            .cancel_detached_sidekick(&request_id, id, caller),
        _ => {
            return Err(ErrorBody::new(
                "unknown_method",
                format!("unknown method '{method}'"),
            ))
        }
    };
    result.map_err(|error| ErrorBody::new(error.code, error.message))
}

/// Some models send every member of a tool's schema. An empty selector such as `paths: []`
/// selects nothing, so it must not turn the call into another kind of read.
fn filled_selectors(args: &Value) -> Value {
    let mut args = args.clone();
    if let Some(members) = args.as_object_mut() {
        members.retain(|name, value| {
            name == "id"
                || !(value.is_null()
                    || value.as_str().is_some_and(|text| text.trim().is_empty())
                    || value.as_array().is_some_and(Vec::is_empty))
        });
    }
    args
}

/// `work show` and `work list`, shared by programs and runner-hosted heads.
pub(super) async fn work(
    state: &CoreState,
    route: &RouteContext,
    args: &Value,
    now: i64,
    program: bool,
) -> Result<ProgramReply, ErrorBody> {
    let args = &filled_selectors(args);
    let action = args["action"].as_str().unwrap_or("");
    let id = nonblank(&args["id"]);
    if args["id"].is_array() {
        return Err(ErrorBody::new(
            "invalid_request",
            "work show/list does not accept an array id",
        ));
    }
    if action == "show" && id.is_none() {
        return Err(ErrorBody::new("invalid_request", "work show requires id"));
    }
    let has_filter = args.get("transcript_filter").is_some();
    if has_filter
        && (action != "show"
            || args.get("transcript_message").is_some()
            || id.is_some_and(|id| {
                id.starts_with("ct_") || crate::work_tool_runtime::is_research_handle(id)
            }))
    {
        return Err(ErrorBody::new(
            "invalid_request",
            "transcript_filter works only with work show on a work item or execution, and not with transcript_message.",
        ));
    }
    if args.get("transcript_message").is_some()
        && ["transcript", "delivery", "range", "paths"]
            .iter()
            .any(|key| args.get(*key).is_some())
    {
        return Ok(ProgramReply::text(
            "Error: transcript_message cannot be combined with transcript or delivery selectors."
                .into(),
        ));
    }
    let full_campaign_show = action == "show" && args["delivery"] == "full";
    if id.is_some_and(|id| id.starts_with("ct_")) && args.get("transcript_message").is_some() {
        return Ok(ProgramReply::text(
            "Error: campaigns have no worker transcript; show a worker item instead.".into(),
        ));
    }
    let mut params = json!({"callerSessionID":route.session,"callerSession":route.session,"callerDirectory":route.caller_project_from_stamp_or_unstamped_route().folder});
    if let Some(id) = id {
        params["id"] = json!(id);
    }
    if action == "show" && id.is_some_and(crate::work_tool_runtime::is_research_handle) {
        let id = id.unwrap();
        if id.starts_with("wi_sk_bg_") {
            return Err(ErrorBody::new("codemode_action_unavailable", "legacy worker research output is not available in programs; show the worker item id"));
        }
        if args["transcript"].as_u64().is_some_and(|n| n > 0)
            || args.get("transcript_message").is_some()
        {
            return Ok(ProgramReply::text("Error: detached research has no worker transcript; use work(show, id=...) to read the answer.".into()));
        }
        let request_id = resolve_sidekick_request_id(&json!({"id":id}))
            .map_err(|e| ErrorBody::new("invalid_request", e))?;
        let visible = core_op(
            state,
            route,
            crate::operations::Op::GatherWaitStatus,
            json!({"requestId":request_id,"id":id,"callerSession":route.session,"show":true}),
        )
        .await?;
        return Ok(ProgramReply::text(text(core_op(state, route, crate::operations::Op::WorkRenderWait, json!({"task_ids":[id],"visible":[visible],"offset":args.get("offset").cloned().unwrap_or(json!(0)),"timeout_ms":0,"wait_started_at_ms":now,"now_ms":now})).await?)?));
    }
    if let Some(id) = id.filter(|id| action == "show" && id.starts_with("ct_")) {
        if !crate::authority::can_read_consult(state, route, id)? {
            // What `work.campaign_view` answers for an id that doesn't exist.
            return Err(ErrorBody::new("not_found", format!("no campaign {id}")));
        }
        let value = core_op(
            state,
            route,
            crate::operations::Op::WorkCampaignView,
            params,
        )
        .await?;
        let structured = value.clone();
        let mut rendered = text(
            core_op(
                state,
                route,
                crate::operations::Op::WorkRenderShow,
                json!({"value":value,"now_ms":now}),
            )
            .await?,
        )?;
        if full_campaign_show {
            use prefrontal_core::campaign::CampaignStore;
            let offset = prefrontal_core_module::tool_result_pages::offset(args)
                .map_err(|error| ErrorBody::new("invalid_request", error))?;
            let rounds = state.store.list_spec_rounds(id).map_err(storage)?;
            // Findings are rendered as a page, not copied into the structured campaign view.
            rendered = prefrontal_core_module::work_view_render::page_spec_campaign_show(
                rendered, id, &rounds, offset,
            )
            .map_err(|error| ErrorBody::new(error.code, error.message))?;
        }
        let reply = ProgramReply::rendered(rendered, structured);
        return if full_campaign_show {
            Ok(reply)
        } else {
            page_work_show_text(reply, args)
        };
    }
    if action == "list" {
        if let Some(id) = id {
            if !id.starts_with("ct_") {
                return Ok(ProgramReply::text(format!(
                    "Error: work list takes a campaign id (ct_…), got {id}. Use work show for a single item."
                )));
            }
            params["campaignID"] = json!(id);
        }
        for field in ["waiting", "all", "after"] {
            if let Some(value) = args.get(field) {
                params[field] = value.clone();
            }
        }
        let mut value =
            core_op(state, route, crate::operations::Op::WorkListScoped, params).await?;
        if id.is_none() && args["waiting"] != true && args.get("after").is_none() {
            if let Some(stamp) = head_stamp(route) {
                let manager = state.manager.clone();
                let store = state.store.clone();
                let route = route.clone();
                let stamp = stamp.clone();
                let section = tokio::task::spawn_blocking(move || {
                    let Some(agent) = live_head_agent(&store, &route, &stamp)? else {
                        return Ok(None);
                    };
                    manager
                        .campaign()
                        .work_list_campaigns_in_review(manager.campaign_ports(), &agent)
                        .map_err(|error| ErrorBody::new(error.code, error.message))
                })
                .await
                .map_err(storage)??;
                if let Some(section) = section {
                    value["campaignsInReview"] = section;
                }
            }
            if args["all"] == true {
                if let Some(sidekicks) = sidekick_list::recent(state, route, now).await? {
                    value["recentSidekicks"] = sidekicks;
                }
            }
        }
        let structured = value.clone();
        // "Nothing to list" would hide whether the campaign is unknown here or
        // only hasn't got its work items yet.
        let whole = ["waiting", "all"].iter().all(|field| args[*field] != true)
            && args.get("after").is_none();
        if let Some(id) =
            id.filter(|_| whole && value["entries"].as_array().is_none_or(Vec::is_empty))
        {
            if !crate::authority::can_read_consult(state, route, id)? {
                return Err(ErrorBody::new("not_found", format!("no campaign {id}")));
            }
            return Ok(ProgramReply::rendered(
                format!("Campaign {id} has no work items yet. They are created once its spec is accepted. work(action=\"show\", id=\"{id}\") says where it stands."),
                structured,
            ));
        }
        return ProgramReply::rendered(
            text(
                core_op(
                    state,
                    route,
                    crate::operations::Op::WorkRenderScopedList,
                    json!({"value":value,"now_ms":now}),
                )
                .await?,
            )?,
            structured,
        )
        .page_read(args);
    }
    if args.get("range").is_some() && args.get("delivery").is_none() {
        return Ok(ProgramReply::text("Error: range requires delivery.".into()));
    }
    for field in ["delivery", "range"] {
        if let Some(value) = args.get(field) {
            params[field] = value.clone();
        }
    }
    if let Some(paths) = args.get("paths") {
        params["files"] = paths.clone();
    }
    let claims_page = prefrontal_base::delivery_review::is_claims_page_request(args, "paths");
    if claims_page
        || (args.get("offset").is_some()
            && args["delivery"] == "full"
            && args
                .get("paths")
                .and_then(Value::as_array)
                .is_some_and(|paths| paths.len() == 1))
    {
        params["offset"] = args["offset"].clone();
    }
    use prefrontal_base::delivery_review::TOOL_REVIEW_FALLBACK_FIELD;
    let full_delivery = args["delivery"] == "full";
    if full_delivery {
        params[TOOL_REVIEW_FALLBACK_FIELD] = json!(true);
    }
    let mut render = json!({"now_ms":now});
    let structured_review = program && matches!(args["delivery"].as_str(), Some("full" | "files"));
    if structured_review {
        render["structured_delivery_review"] = json!(true);
    }
    for field in [
        "delivery",
        "range",
        "paths",
        "transcript",
        "transcript_filter",
        "transcript_message",
        "offset",
    ] {
        if let Some(value) = args.get(field).filter(|_| field != "offset" || !has_filter) {
            render[field] = value.clone();
        }
    }
    let (mut structured, mut rendered, delivery_fallback) = state
        .manager
        .tool_work_show(params, render)
        .await
        .map_err(|error| ErrorBody::new(error.code, error.message))?;
    prefrontal_core_module::work_view_render::omit_targeted_work_show_brief(&mut structured, args);
    name_declared_file_count(&mut structured);
    for field in ["transcript", "transcript_omitted", "transcript_message"] {
        if let Some(value) = rendered
            .as_object_mut()
            .and_then(|object| object.remove(field))
        {
            structured[field] = value;
        }
    }
    if structured_review {
        let review_start = if claims_page {
            Some(0)
        } else {
            rendered["delivery_review_start"]
                .as_u64()
                .map(|start| start as usize)
        };
        let next_offset = rendered.get("delivery_review_next_offset").cloned();
        let text = text(rendered)?;
        let reply = ProgramReply::rendered(text, structured);
        if args["delivery"] == "files" {
            return page_program_delivery_files(reply, args, review_start);
        }
        return Ok(program_full_delivery_reply(
            reply,
            delivery_fallback,
            review_start,
            next_offset,
        ));
    }
    if claims_page {
        return Ok(ProgramReply::text(text(rendered)?));
    }
    let offset_consumed = rendered["offset_consumed"] == true;
    let reply = ProgramReply::rendered(text(rendered)?, structured);
    if full_delivery {
        Ok(bound_full_delivery_reply(reply, delivery_fallback))
    } else if args.get("transcript_message").is_some() || offset_consumed {
        Ok(reply)
    } else {
        page_work_show_text(reply, args)
    }
}

/// The delivery's file count is the length of the list that the worker declared. A program
/// would compare it with the review, which counts the files of the whole diff.
fn name_declared_file_count(work: &mut Value) {
    if let Some(delivery) = work.get_mut("delivery").and_then(Value::as_object_mut) {
        if let Some(count) = delivery.remove("changedFileCount") {
            delivery.insert("declaredFileCount".into(), count);
        }
    }
}

fn page_work_show_text(reply: ProgramReply, args: &Value) -> Result<ProgramReply, ErrorBody> {
    use prefrontal_base::tool_result_pages as pages;
    let offset = pages::offset(args).map_err(|error| ErrorBody::new("invalid_request", error))?;
    if offset != 0 && pages::fits(&reply.text, pages::MAX_MODEL_VISIBLE_BYTES) {
        return Err(ErrorBody::new(
            "invalid_request",
            "This reply fits on one page, so leave out offset.",
        ));
    }
    reply.page_read(args)
}

fn delivery_reply_fits(reply: &ProgramReply) -> bool {
    use prefrontal_base::delivery_review::serialized_reply_bytes;
    use prefrontal_base::tool_result_pages::{result, MAX_MODEL_VISIBLE_LINES, PAGE_BYTES};

    let review = reply
        .structured
        .as_ref()
        .and_then(|value| value["deliveryReview"].as_str());
    let lines = reply.text.bytes().filter(|&b| b == b'\n').count()
        + review.map_or(0, |text| text.bytes().filter(|&b| b == b'\n').count())
        + 1;
    lines <= MAX_MODEL_VISIBLE_LINES
        && serialized_reply_bytes(&result(
            reply.text.clone(),
            reply.error_code(),
            reply.structured.clone(),
        ))
        .is_ok_and(|bytes| bytes <= PAGE_BYTES)
}

fn program_full_delivery_reply(
    mut reply: ProgramReply,
    fallback: Option<Value>,
    review_start: Option<usize>,
    next_offset: Option<Value>,
) -> ProgramReply {
    use prefrontal_base::delivery_review::{omit_redundant_delivery_claims, FILE_LIST_NARROW_HINT};

    let mut moved_review = false;
    let compacted = reply.structured.as_ref().is_some_and(|value| {
        value
            .pointer("/replyTruncation/fields/deliveryReview")
            .is_some()
    });
    if let Some((value, start)) = reply.structured.as_mut().zip(review_start) {
        if let Some(review) = value["deliveryReview"].as_str().filter(|review| {
            !review.is_empty()
                && reply
                    .text
                    .get(start..)
                    .is_some_and(|tail| tail.starts_with(review))
        }) {
            reply.text.replace_range(start..start + review.len(), "");
            let review = value["deliveryReview"].take();
            if fallback.is_some()
                || review
                    .as_str()
                    .is_some_and(|text| text.contains("[4 WORKER CLAIMS]"))
            {
                omit_redundant_delivery_claims(value);
            }
            value["deliveryReview"] = review;
            if let Some(offset) = &next_offset {
                value["next_offset"] = offset.clone();
            }
            moved_review = true;
        }
    }
    if (fallback.is_none() || (moved_review && !compacted)) && delivery_reply_fits(&reply) {
        return reply;
    }
    let review = fallback.or_else(|| {
        reply
            .structured
            .and_then(|mut value| value.as_object_mut()?.remove("deliveryReview"))
    });
    if let Some(review) = review {
        let mut value = json!({"deliveryReview": review});
        if let Some(offset) = next_offset {
            value["next_offset"] = offset;
        }
        let compact = ProgramReply::structured(String::new(), value);
        if delivery_reply_fits(&compact) {
            return compact;
        }
    }
    ProgramReply::structured(
        String::new(),
        json!({"deliveryReview": FILE_LIST_NARROW_HINT}),
    )
}

fn page_program_delivery_files(
    mut reply: ProgramReply,
    args: &Value,
    review_start: Option<usize>,
) -> Result<ProgramReply, ErrorBody> {
    use prefrontal_base::tool_result_pages as pages;

    let Some(start) = review_start else {
        return reply.page_read(args);
    };
    let Some(mut metadata) = reply.structured.take() else {
        return reply.page_read(args);
    };
    let Some(review) = metadata
        .as_object_mut()
        .and_then(|fields| fields.remove("deliveryReview"))
    else {
        return ProgramReply::rendered(reply.text, metadata).page_read(args);
    };
    let Some(review) = review.as_str().filter(|review| {
        reply
            .text
            .get(start..)
            .is_some_and(|tail| tail.starts_with(review))
    }) else {
        metadata["deliveryReview"] = review;
        return ProgramReply::rendered(reply.text, metadata).page_read(args);
    };
    let review_end = start + review.len();
    let offset = pages::offset(args).map_err(|error| ErrorBody::new("invalid_request", error))?;
    // File-list offsets count bytes in the original presentation, including its
    // header. Move only the part of the list that intersects the requested page.
    let make_reply = |page: &Value, mut structured: Value| {
        let chunk = page["text"].as_str().unwrap_or_default();
        let end = offset + chunk.len();
        let mut presentation = pages::page_text(page);
        let from = offset.max(start);
        let to = end.min(review_end);
        if from < to {
            structured["deliveryReview"] = json!(&reply.text[from..to]);
            presentation.replace_range(from - offset..to - offset, "");
        } else {
            structured["deliveryReview"] = json!("");
        }
        if !page["next_offset"].is_null() {
            structured["next_offset"] = page["next_offset"].clone();
        }
        ProgramReply::structured(presentation, structured)
    };
    let next = |end: usize| {
        let mut next = args.clone();
        next["offset"] = json!(end);
        next
    };
    let read = |metadata: &Value| {
        pages::page_fitting(&reply.text, offset, &[], Value::Null, next, |page| {
            delivery_reply_fits(&make_reply(page, metadata.clone()))
        })
    };
    let (page, metadata) = match read(&metadata) {
        Ok(page) => (page, metadata),
        Err(_) => {
            let compact = json!({});
            let page = read(&compact).map_err(|error| ErrorBody::new("invalid_request", error))?;
            (page, compact)
        }
    };
    Ok(make_reply(&page, metadata))
}

fn bound_full_delivery_reply(mut reply: ProgramReply, fallback: Option<Value>) -> ProgramReply {
    use prefrontal_base::delivery_review::{
        omit_redundant_delivery_claims, serialized_reply_bytes, FILE_LIST_NARROW_HINT,
    };
    use prefrontal_core_module::tool_result_pages::{result, PAGE_BYTES};

    let reply_bytes = |reply: &ProgramReply| {
        let payload = result(
            reply.text.clone(),
            reply.error_code(),
            reply.structured.clone(),
        );
        serialized_reply_bytes(&payload).unwrap_or(usize::MAX)
    };
    let review_compacted = fallback.is_some()
        && reply.structured.as_ref().is_none_or(|value| {
            value.get("deliveryReview").is_none()
                || value
                    .pointer("/replyTruncation/fields/deliveryReview")
                    .is_some()
        });
    if let Some(value) = reply.structured.as_mut() {
        if let Some(review) = value
            .get("deliveryReview")
            .and_then(Value::as_str)
            .filter(|review| !review.is_empty() && reply.text.contains(review))
        {
            if fallback.is_some() || review.contains("[4 WORKER CLAIMS]") {
                omit_redundant_delivery_claims(value);
            } else if let Some(fields) = value.as_object_mut() {
                // Empty ranges and execution-failure summaries do not render claims.
                fields.remove("deliveryReview");
            }
        }
    }
    let fits = |candidate: &ProgramReply| {
        prefrontal_base::tool_result_pages::fits(
            &candidate.text,
            prefrontal_base::tool_result_pages::MAX_MODEL_VISIBLE_BYTES,
        ) && reply_bytes(candidate) <= PAGE_BYTES
    };
    if !review_compacted && fits(&reply) {
        return reply;
    }
    if let Some(Value::String(fallback)) = fallback {
        let bytes = reply_bytes(&reply);
        let mut compact = ProgramReply::text(fallback);
        if bytes > PAGE_BYTES {
            compact.text.push_str(&format!(
                "\nThe encoded reply was {bytes} bytes, over the {PAGE_BYTES}-byte limit, so this shorter view is shown."
            ));
        }
        if fits(&compact) {
            return compact;
        }
    }
    ProgramReply::text(FILE_LIST_NARROW_HINT.into())
}

async fn peer_send(
    state: &CoreState,
    route: &RouteContext,
    args: &Value,
    key: &str,
    now: i64,
    verified: &[prefrontal_core::attestation::VerifiedWords],
) -> Result<ProgramReply, ErrorBody> {
    use sha2::{Digest, Sha256};

    let mut args = args.clone();
    if let Some(fields) = args.as_object_mut() {
        fields.remove("send_id");
    }
    let message = nonblank(&args["message"]).unwrap_or("").to_owned();
    let urgency = nonblank(&args["urgency"]).unwrap_or("medium").to_owned();
    let failure = peer_argument_failure(&args);
    if let Some((kind, value)) = failure {
        prefrontal_core_module::forwarding_provider::tool_display::note_error("invalid_argument");
        return Ok(ProgramReply::text(text(
            op(
                state,
                route,
                crate::operations::Op::PeerRender,
                json!({"operation":"tool_error","kind":kind,"value":value}),
            )
            .await?,
        )?));
    }
    args["message"] = json!(message);
    args["urgency"] = json!(urgency);
    // A reply to an external direct message goes to its chat, not to an agent.
    if let Some(reply) =
        crate::runner_head_rooms::external::dm_reply(state, route, &args, key, now).await
    {
        return reply.map(|mut reply| {
            crate::work_id_notice::append_peer_send_notice(
                state.store.as_ref(),
                &args,
                &mut reply.text,
            );
            reply
        });
    }
    let mut render = json!({"operation":"peer_send","args":args,"sender_session_id":route.session,"created_at_ms":now,"directory":route.caller_project_from_stamp_or_unstamped_route().folder});
    let prepared = op(
        state,
        route,
        crate::operations::Op::PeerRender,
        render.clone(),
    )
    .await?;
    let send_id = if key.is_empty() {
        prepared["state_after"]["send_id"]
            .as_str()
            .unwrap_or("")
            .to_owned()
    } else {
        format!("call:{:x}", Sha256::digest(key.as_bytes()))
    };
    let mut send = json!({"fromName":prepared["sender_name"],"fromSessionID":route.session,"fromHarness":route.harness,"body":message,"urgency":urgency,"toDirectory":route.caller_project_from_stamp_or_unstamped_route().folder,"createdAt":now,
        "sendID":send_id});
    for field in ["agent", "agent_id", "session_id", "reply_to_pmid"] {
        if let Some(value) = nonblank(&args[field]) {
            send[field] = json!(value);
        }
    }
    if let Some(external) = args.get("external") {
        send["external"] = external.clone();
    }
    if let Some(refs) = args.get("attest") {
        send["attest"] = refs.clone();
    }
    render["outcome"] = op_with_attestation(
        state,
        route,
        crate::operations::Op::PeerEnqueueMessage,
        send,
        verified,
        None,
    )
    .await?;
    let sent = matches!(
        render["outcome"]["outcome"].as_str(),
        Some("delivered" | "queued")
    );
    if render["outcome"]["outcome"] == "refused" {
        prefrontal_core_module::forwarding_provider::tool_display::note_error("refused");
    }
    let mut rendered = text(op(state, route, crate::operations::Op::PeerRender, render).await?)?;
    if sent {
        crate::work_id_notice::append_peer_send_notice(state.store.as_ref(), &args, &mut rendered);
    }
    Ok(ProgramReply::text(rendered))
}

pub(super) fn peer_argument_failure(args: &Value) -> Option<(&'static str, Value)> {
    let message = nonblank(&args["message"]).unwrap_or("");
    let urgency = nonblank(&args["urgency"]).unwrap_or("medium");
    if message.is_empty() {
        Some(("message_required", Value::Null))
    } else if !["agent", "agent_id", "session_id", "reply_to_pmid"]
        .iter()
        .any(|k| nonblank(&args[*k]).is_some())
        && !args["external"].is_object()
    {
        Some(("no_recipient", Value::Null))
    } else if !matches!(urgency, "high" | "medium" | "low") {
        Some(("invalid_urgency", args["urgency"].clone()))
    } else {
        None
    }
}

pub(super) async fn peer_inbox(
    state: &CoreState,
    route: &RouteContext,
    args: &Value,
    now: i64,
) -> Result<ProgramReply, ErrorBody> {
    let action = args["action"].as_str().unwrap_or("");
    let base = json!({"toSessionID":route.session,"callerDirectory":route.caller_project_from_stamp_or_unstamped_route().folder,"callerHarness":route.harness});
    let mut params = base.clone();
    let mut render = match action {
        "list" => {
            let offset = args["offset"].as_f64().unwrap_or(0.0).floor().max(0.0);
            params["limit"] = json!(args["limit"]
                .as_f64()
                .unwrap_or(20.0)
                .floor()
                .clamp(1.0, 100.0) as u64);
            params["offset"] = json!(offset as u64);
            params["state"] = json!(args["state"].as_str().unwrap_or("unread"));
            params["withScopeDiagnostics"] = json!(true);
            let mut inbox = op(
                state,
                route,
                crate::operations::Op::PeerListInbox,
                params.clone(),
            )
            .await?;
            for message in inbox["messages"].as_array_mut().into_iter().flatten() {
                *message = message_for_render(message);
                if let Some(id) = message["id"].as_str() {
                    if !inbox_verified_words(state, id)?.is_empty() {
                        message["attested"] = json!(true);
                    }
                }
            }
            let total = op(
                state,
                route,
                crate::operations::Op::PeerCountInbox,
                params.clone(),
            )
            .await?;
            let omitted = if params["state"] == "unread" {
                params["state"] = json!("read");
                op(state, route, crate::operations::Op::PeerCountInbox, params).await?
            } else {
                json!(0)
            };
            json!({"operation":"inbox_list","messages":inbox["messages"],"total":total,"state":args["state"].as_str().unwrap_or("unread"),"omittedReadCount":omitted,"offset":offset as u64,"otherScopeCount":inbox["otherScopeCount"],"otherScopes":inbox["otherScopes"],"now_ms":now})
        }
        "read" => {
            let Some(pmid) = nonblank(&args["pmid"]) else {
                return Ok(ProgramReply::text(text(
                    op(
                        state,
                        route,
                        crate::operations::Op::PeerRender,
                        json!({"operation":"tool_error","kind":"pmid_required","action":action}),
                    )
                    .await?,
                )?));
            };
            params["id"] = json!(pmid);
            let message = op(
                state,
                route,
                crate::operations::Op::PeerGetInboxMessage,
                params.clone(),
            )
            .await?;
            if message.is_null() {
                json!({"operation":"tool_error","kind":"inbox_missing","pmid":pmid})
            } else {
                let offset = prefrontal_base::tool_result_pages::offset(args)
                    .map_err(|error| ErrorBody::new("invalid_request", error))?;
                let marked = if offset == 0 {
                    params["readAt"] = json!(now);
                    op(state, route, crate::operations::Op::PeerMarkRead, params).await?["changed"]
                        .clone()
                } else {
                    json!(false)
                };
                let mut message = message_for_render(&message);
                let words = inbox_verified_words(state, pmid)?;
                if !words.is_empty() {
                    message["attestation"] = json!(
                        prefrontal_core::attestation::render_peer_attestation(pmid, &words)
                    );
                }
                json!({"operation":"inbox_read","message":message,"marked_read":marked,"now_ms":now})
            }
        }
        _ => {
            return Err(ErrorBody::new(
                "invalid_request",
                format!("peer_inbox has no action {action:?}. Use list, read or discard."),
            ))
        }
    };
    // The inbox page is what the program needs as data: the same object the
    // text was rendered from, so messages survive without parsing prose.
    let shown = loop {
        let shown = text(
            op(
                state,
                route,
                crate::operations::Op::PeerRender,
                render.clone(),
            )
            .await?,
        )?;
        use prefrontal_base::tool_result_pages as pages;
        if action != "list" || pages::fits(&shown, pages::MAX_MODEL_VISIBLE_BYTES) {
            break shown;
        }
        let messages = render["messages"]
            .as_array_mut()
            .expect("inbox_list messages");
        if messages.len() <= 1 {
            return Err(ErrorBody::new(
                "result_too_large",
                "One peer message is too large to list. Narrow the list with limit and offset.",
            ));
        }
        messages.pop();
    };
    let structured = render;
    if action == "list" {
        // Leave delivery notices pending if the list shows only a body excerpt
        // or an attestation flag.
        let full_ids = structured["messages"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|message| {
                message["attested"] != true
                    && message["body"].as_str().is_some_and(
                        prefrontal_core_module::peer_render::inbox_list_shows_full_body,
                    )
            })
            .filter_map(|message| message["id"].as_str())
            .collect::<Vec<_>>();
        state
            .store
            .retire_listed_peer_wakes(&route.session, &full_ids, now)
            .map_err(|error| ErrorBody::new("store_error", error.to_string()))?;
    }
    let reply = ProgramReply::rendered(shown, structured);
    if action == "read"
        && reply
            .structured
            .as_ref()
            .is_some_and(|s| s["operation"] == "inbox_read")
    {
        return page_peer_read(reply, args);
    }
    Ok(reply)
}

fn inbox_verified_words(
    state: &CoreState,
    id: &str,
) -> Result<Vec<prefrontal_core::attestation::VerifiedWords>, ErrorBody> {
    state
        .store
        .peer_verified_words(id)
        .map_err(|_| prefrontal_core_module::attestation::refusal("attest_store_unavailable"))
}

fn page_peer_read(mut reply: ProgramReply, args: &Value) -> Result<ProgramReply, ErrorBody> {
    use prefrontal_base::tool_result_pages as pages;
    let offset = pages::offset(args).map_err(|error| ErrorBody::new("invalid_request", error))?;
    let attestation = reply
        .structured
        .as_ref()
        .and_then(|value| value["message"]["attestation"].as_str())
        .unwrap_or_default();
    if offset == 0 {
        let plain_len = reply.text.len();
        reply.text.push_str(attestation);
        if pages::fits(&reply.text, pages::MAX_MODEL_VISIBLE_BYTES) {
            return Ok(reply);
        }
        reply.text.truncate(plain_len);
    }
    // Keep the attestation whole on the first page. Offsets refer only to the
    // body and footer, not the attestation or the changing age and read status.
    let (header, body) = reply.text.split_once("\n\n").unwrap_or(("", &reply.text));
    let mut header = if offset == 0 && !header.is_empty() {
        format!("{header}\n\n")
    } else {
        String::new()
    };
    let page_with_header = |header: &str| {
        pages::page_with_budget(
            body,
            offset,
            &[],
            (
                pages::MAX_MODEL_VISIBLE_BYTES.saturating_sub(header.len()),
                pages::MAX_MODEL_VISIBLE_LINES.saturating_sub(pages::text_lines(header)),
            ),
            Value::Null,
            |end| json!({"action":"read", "pmid":args["pmid"], "offset":end}),
        )
    };
    let page = if offset == 0 && !attestation.is_empty() {
        let with_attestation = format!("{header}{attestation}\n\n");
        match page_with_header(&with_attestation) {
            Ok(page) => {
                header = with_attestation;
                Ok(page)
            }
            Err(_) => {
                // A quote can fit the attestation's byte cap but use too many
                // lines. Leave the whole block in the structured read result.
                header.push_str("The user's verified words are too long to show here; they are whole in the structured result's message.attestation.\n\n");
                page_with_header(&header)
            }
        }
    } else {
        page_with_header(&header)
    }
    .map_err(|error| ErrorBody::new("invalid_request", error))?;
    reply.text = format!("{header}{}", pages::page_text(&page));
    Ok(reply)
}

fn message_for_render(message: &Value) -> Value {
    let mut rendered = json!({});
    // Keep the head adapter's projection, including its omission of oneWay.
    for key in [
        "id",
        "fromName",
        "fromRegistryName",
        "fromAgentID",
        "fromSessionID",
        "body",
        "urgency",
        "createdAt",
        "readAt",
        "scopeMismatch",
    ] {
        if let Some(value) = message.get(key).filter(|v| !v.is_null()) {
            rendered[key] = value.clone();
        }
    }
    rendered
}

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use tests::bind_program_for_head;
