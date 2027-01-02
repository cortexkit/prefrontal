//! Session-bound controls derive their session identity from the route context.
use super::*;
use cortexkit_role_tool_provider::scope::ScopeIdentity;
use prefrontal_core_store::{runner_head::RunnerHeadSubscriptionBinding, SessionStopTargets};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use subc_protocol::scope::ScopeKind;
use tokio::sync::watch;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct SessionKey {
    pub principal: String,
    pub harness: String,
    pub session: String,
}

impl SessionKey {
    fn from_route(route: &RouteContext) -> Option<Self> {
        Some(Self {
            principal: route_principal_label(route.carrier.as_ref())?,
            harness: route.harness.clone(),
            session: route.session.clone(),
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Signal {
    Running,
    Yield,
    Stop,
    /// This program is about to stop.
    Restart,
}

struct OpenCall {
    call_key: Option<String>,
    waiting: bool,
    session: SessionKey,
    scope: String,
    name: String,
    yieldable: bool,
    tx: watch::Sender<Signal>,
    finished: watch::Sender<bool>,
    prompt_proof: Option<(ScopeIdentity, Arc<AtomicBool>)>,
}

#[derive(Default)]
pub(super) struct Controls {
    calls: Arc<std::sync::Mutex<BTreeMap<u64, OpenCall>>>,
    next_id: std::sync::atomic::AtomicU64,
    pub stops: tokio::sync::Mutex<()>,
}

pub(super) struct Open {
    calls: Arc<std::sync::Mutex<BTreeMap<u64, OpenCall>>>,
    key: u64,
    pub rx: watch::Receiver<Signal>,
    finished: watch::Sender<bool>,
    pub prompt_proof: Option<Arc<AtomicBool>>,
}

impl Open {
    pub(super) fn stopped(&self) -> bool {
        *self.rx.borrow() == Signal::Stop
    }

    /// Returns when somebody asks this call to hand back or to stop.
    pub(super) async fn signalled(&self) {
        let mut rx = self.rx.clone();
        if rx
            .wait_for(|signal| *signal != Signal::Running)
            .await
            .is_err()
        {
            std::future::pending::<()>().await;
        }
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.calls.lock().unwrap().remove(&self.key);
        let _ = self.finished.send(true);
    }
}

fn scope(route: &RouteContext) -> String {
    serde_json::to_string(&route.scope).expect("route scope serializes")
}

fn prompt_scope(route: &RouteContext) -> Option<ScopeIdentity> {
    let stamp = route
        .scope
        .as_ref()
        .filter(|stamp| stamp.kind == ScopeKind::Head)?;
    Some(ScopeIdentity {
        owner: route_principal_label(Some(&stamp.owner))?,
        scope_ref: stamp.scope_ref.clone(),
        scope_epoch: stamp.scope_epoch,
    })
}

impl Controls {
    /// A control on this exact scoped call makes a concurrent delivery read
    /// insufficient to prove what the model saw before dispatching the call.
    pub(super) fn invalidate_prompt_proof(&self, route: &RouteContext, key: &str) {
        let (Some(session), Some(scope)) = (SessionKey::from_route(route), prompt_scope(route))
        else {
            return;
        };
        for call in self
            .calls
            .lock()
            .unwrap()
            .values()
            .filter(|call| call.call_key.as_deref() == Some(key) && call.session == session)
        {
            if let Some((admitted_scope, proof)) = &call.prompt_proof {
                if *admitted_scope == scope {
                    proof.store(false, Ordering::Release);
                }
            }
        }
    }

    pub(super) fn relay_target(&self, route: &RouteContext, key: &str) -> Option<String> {
        let session = SessionKey::from_route(route)?;
        self.calls
            .lock()
            .unwrap()
            .values()
            .find(|call| {
                call.call_key.as_deref() == Some(key)
                    && call.session == session
                    && call.scope == scope(route)
            })
            .filter(|call| {
                call.session == session
                    && call.scope == scope(route)
                    && *call.tx.borrow() == Signal::Running
            })
            .filter(|call| {
                matches!(
                    call.name.as_str(),
                    "browser_use" | "computer_use" | "web_search"
                )
            })
            .map(|call| call.name.clone())
    }

    fn mark_relay_yield(&self, route: &RouteContext, key: &str) -> bool {
        let Some(session) = SessionKey::from_route(route) else {
            return false;
        };
        let calls = self.calls.lock().unwrap();
        calls
            .values()
            .find(|call| {
                call.call_key.as_deref() == Some(key)
                    && call.session == session
                    && call.scope == scope(route)
            })
            .filter(|call| {
                call.session == session
                    && call.scope == scope(route)
                    && *call.tx.borrow() == Signal::Running
            })
            .is_some_and(|call| call.tx.send(Signal::Yield).is_ok())
    }

    /// Write a Fonso's call down when it comes in. It can be held behind an earlier call
    /// of the same message, and a hand-back or a stop has to find it there, too.
    pub(super) fn arrive(&self, route: &RouteContext, call: &ToolCallEnvelope) -> Option<Open> {
        let head = route.scope.as_ref()?.kind == ScopeKind::Head;
        (head && prefrontal_core_module::runner_head_tools::is_core_tool(&call.name))
            .then(|| self.begin(route, call))?
    }

    pub fn begin(&self, route: &RouteContext, call: &ToolCallEnvelope) -> Option<Open> {
        let session = SessionKey::from_route(route)?;
        let key = self
            .next_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let waiting = matches!(call.name.as_str(), "room_wait" | "meeting_wait")
            || (call.name == "work" && call.arguments["action"] == "wait")
            || (call.name == "sidekick" && call.arguments["background"] != true);
        let (tx, rx) = watch::channel(Signal::Running);
        let (finished, _) = watch::channel(false);
        let prompt_proof = if call.name == "work"
            && call.arguments["action"] == "prompt"
            && call.call_key.is_some()
        {
            prompt_scope(route).map(|scope| (scope, Arc::new(AtomicBool::new(true))))
        } else {
            None
        };
        let proof_flag = prompt_proof.as_ref().map(|(_, flag)| flag.clone());
        self.calls.lock().unwrap().insert(
            key,
            OpenCall {
                call_key: call.call_key.clone(),
                waiting,
                session,
                scope: scope(route),
                name: call.name.clone(),
                yieldable: waiting
                    && call.call_key.is_some()
                    && route.call_yield_v1
                    && matches!(
                        call.name.as_str(),
                        "sidekick" | "work" | "room_wait" | "meeting_wait"
                    ),
                tx,
                finished: finished.clone(),
                prompt_proof,
            },
        );
        Some(Open {
            calls: Arc::clone(&self.calls),
            key,
            rx,
            finished,
            prompt_proof: proof_flag,
        })
    }

    /// Every hand-back request is logged with its answer: a runner that sees no
    /// hand-backs needs to tell "core was never asked" from "core said no".
    pub async fn yield_call(&self, route: &RouteContext, key: &str) -> Value {
        let answer = self.yield_call_inner(route, key).await;
        tracing::info!(
            call_key = %key,
            answer = %answer["answer"].as_str().unwrap_or("error"),
            reason = %answer["reason"].as_str().unwrap_or(""),
            "tool.yield answered"
        );
        answer
    }

    async fn yield_call_inner(&self, route: &RouteContext, key: &str) -> Value {
        let mut finished = match self.request_yield(route, key) {
            Ok(finished) => finished,
            Err(answer) => return answer,
        };
        // Sidekick records that its answer must arrive as a later notice before
        // ending the foreground wait. Accept only after the original handler has
        // produced its final reply, even on a slow store.
        if !*finished.borrow_and_update() {
            if tokio::time::timeout(
                std::time::Duration::from_millis(
                    cortexkit_role_tool_provider::CALL_YIELD_DEADLINE_MS - 1_000,
                ),
                finished.changed(),
            )
            .await
            .is_err()
            {
                return json!({"answer":"not_yieldable","reason":"The call couldn't hand back before the deadline, so it keeps waiting."});
            }
        }
        json!({"answer":"accepted"})
    }

    fn request_yield(
        &self,
        route: &RouteContext,
        key: &str,
    ) -> Result<watch::Receiver<bool>, Value> {
        let Some(session) = SessionKey::from_route(route) else {
            return Err(json!({"answer":"unknown_call"}));
        };
        let mut calls = self.calls.lock().unwrap();
        let Some(call) = calls.values_mut().find(|call| {
            call.call_key.as_deref() == Some(key)
                && call.session == session
                && call.scope == scope(route)
        }) else {
            return Err(json!({"answer":"unknown_call"}));
        };
        if call.session != session
            || call.scope != scope(route)
            || *call.tx.borrow() != Signal::Running
        {
            return Err(json!({"answer":"unknown_call"}));
        }
        if !call.yieldable {
            return Err(
                json!({"answer":"not_yieldable", "reason":"This call doesn't wait on anything, so there is nothing to hand back."}),
            );
        }
        if call.tx.send(Signal::Yield).is_err() {
            return Err(json!({"answer":"unknown_call"}));
        }
        Ok(call.finished.subscribe())
    }

    /// End every call that only waits. A sidekick request goes to the background instead.
    fn hand_back_waits(&self) {
        for call in self.calls.lock().unwrap().values() {
            if call.waiting && call.name != "sidekick" && *call.tx.borrow() == Signal::Running {
                let _ = call.tx.send(Signal::Restart);
            }
        }
    }

    /// The calls of a session that wait for something, each with its call key.
    fn waiting_calls(&self, session: &SessionKey) -> Vec<(u64, Option<String>)> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, call)| call.session == *session && call.waiting)
            .map(|(id, call)| (*id, call.call_key.clone()))
            .collect()
    }

    fn stop_waits(&self, ids: &[u64]) -> Vec<cortexkit_role_tool_provider::stop_session::StopItem> {
        use cortexkit_role_tool_provider::stop_session::StopItem;
        let calls = self.calls.lock().unwrap();
        ids.iter()
            .filter_map(|id| calls.get(id))
            .filter_map(|call| {
                let outcome = if call.tx.send(Signal::Stop).is_ok() {
                    "stopped"
                } else {
                    "already_finished"
                };
                let label = format!("Waiting {} call", call.name);
                let mut item = StopItem::new("call", &label, outcome);
                if let Some(id) = &call.call_key {
                    item = item.with_id(id);
                }
                Some(item)
            })
            .collect()
    }
}

/// The daemon asks this program to finish before it stops it. A call that waits for
/// minutes would use up all the time given, hold up an update that long and then be
/// lost, so answer it now. Repeated, because a call can arrive just before the request
/// and begin to wait after it.
pub(super) fn hand_back_before_exit(state: Option<Arc<CoreState>>, deadline: SystemTime) {
    let Some(state) = state else {
        return;
    };
    tokio::spawn(async move {
        while SystemTime::now() < deadline {
            state.tool_control.hand_back_waits();
            state.manager.hand_back_sidekicks().await;
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    });
}

pub(super) async fn signal(rx: &mut watch::Receiver<Signal>, wanted: Signal) {
    loop {
        if *rx.borrow_and_update() == wanted {
            return;
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

pub(super) async fn serve(
    state: &Arc<CoreState>,
    route: &RouteContext,
    call: &ToolCallEnvelope,
) -> HandlerOutcome {
    use cortexkit_role_tool_provider::call::ToolCallRequest;
    let mut request = ToolCallRequest::new(&call.name, call.arguments.clone());
    request.call_key = call.call_key.clone();
    if call.name == "tool.yield" {
        return match prefrontal_core_module::tool_provider_wire::yield_arguments(&request) {
            Ok(args) => {
                state
                    .tool_control
                    .invalidate_prompt_proof(route, &args.call_key);
                if let Some(name) = state.tool_control.relay_target(route, &args.call_key) {
                    return bounded_relay_yield(yield_relay(
                        state,
                        route,
                        &name,
                        &args.call_key,
                        &args.reason,
                    ))
                    .await;
                }
                json_response(state.tool_control.yield_call(route, &args.call_key).await)
            }
            Err(mut error) => {
                error.message = "This isn't a valid tool.yield request: it needs the call_key of a running call and a reason.".into();
                error_body_outcome(error)
            }
        };
    }
    stop_session(state, route, &request).await
}

pub(super) async fn bounded_relay_yield(
    reply: impl std::future::Future<Output = HandlerOutcome>,
) -> HandlerOutcome {
    tokio::time::timeout(std::time::Duration::from_millis(cortexkit_role_tool_provider::CALL_YIELD_DEADLINE_MS - 1_000), reply).await.unwrap_or_else(|_| {
        json_response(json!({"answer":"not_yieldable","reason":"The tool's provider didn't answer the hand-back request in time, so the call keeps running."}))
    })
}

async fn yield_relay(
    state: &CoreState,
    route: &RouteContext,
    name: &str,
    key: &str,
    reason: &str,
) -> HandlerOutcome {
    use prefrontal_core_module::forwarding_provider::ForwardingTool;
    let declared = match forwarding_tools_now(state).await {
        Ok(tools) => ForwardingTool::from_name(name)
            .and_then(|tool| tools.get(tool))
            .is_some_and(|tool| tool.call_yield),
        Err(_) => {
            return json_response(
                json!({"answer":"not_yieldable","reason":"Core couldn't confirm that the tool's provider supports hand-back, so the call keeps running."}),
            )
        }
    };
    if !route.call_yield_v1 || !declared {
        return json_response(
            json!({"answer":"not_yieldable","reason":"The tool's provider doesn't support hand-back, so the call keeps running."}),
        );
    }
    if !state.tool_control.mark_relay_yield(route, key) {
        return json_response(json!({"answer":"unknown_call"}));
    }
    let context = prefrontal_core_store::relay_record::RelayContext {
        session: route.session.clone(),
        harness: route.harness.clone(),
        project_root: route.route_origin_path.to_string_lossy().into_owned(),
        project_id: None,
        facts: Value::Null,
        scope: route
            .scope
            .as_ref()
            .map(|scope| serde_json::to_value(scope).expect("scope serializes")),
        origin: route
            .carrier
            .as_ref()
            .map(|carrier| json!({"carrier":carrier,"call_key":key})),
    };
    match state.manager.yield_forwarded_call(&context, reason).await {
        Ok(answer) => json_response(answer),
        Err(error) => error_body_outcome(error),
    }
}

pub(super) fn empty_feed(call: &ToolCallEnvelope) -> HandlerOutcome {
    use cortexkit_role_tool_provider::late_results::*;
    static INCARNATION: OnceLock<String> = OnceLock::new();
    let incarnation = INCARNATION.get_or_init(|| format!("core-head-{}", now_ms()));
    let cursor = match call.name.as_str() {
        "late_results" => {
            match serde_json::from_value::<LateResultsRequest>(call.arguments.clone()) {
                Ok(request) => request.since,
                Err(_) => {
                    return error_outcome(
                        "invalid_request",
                        "This isn't a valid late_results request.",
                    )
                }
            }
        }
        _ => match serde_json::from_value::<AckRequest>(call.arguments.clone()) {
            Ok(request) => Some(request.through),
            Err(_) => {
                return error_outcome(
                    "invalid_request",
                    "This isn't a valid late_results.ack request.",
                )
            }
        },
    };
    if let Err(error) = check_since(incarnation, 0, cursor.as_ref()) {
        return error_body_outcome(subc_protocol::ErrorBody {
            code: error.code,
            message: error.message,
            detail: error.detail,
        });
    }
    if call.name == "late_results.ack" {
        json_response(json!({}))
    } else {
        json_response(
            json!({"entries":[],"cursor":{"provider_incarnation":incarnation,"seq":0},"more":false}),
        )
    }
}

fn storage(error: impl std::fmt::Display) -> subc_protocol::ErrorBody {
    tracing::error!(%error, "session tool control storage failed");
    subc_protocol::ErrorBody::new(
        "store_error",
        "Core couldn't read or save its record of this stop request. Send it again with the same request_id.",
    )
}

/// Whether `hosted` is the chat that a runner's tool route names. Model Runner opens its tool
/// routes under a harness name of its own, while the binding holds the chat's.
fn hosts(hosted: &RunnerHeadSubscriptionBinding, key: &SessionKey) -> bool {
    use prefrontal_core_module::llm_runner_consumer::{tool_route_harness, unwrap_broca_session};
    (key.harness == hosted.harness || key.harness == tool_route_harness(&hosted.harness))
        && unwrap_broca_session(&key.session) == unwrap_broca_session(&hosted.native_session)
}

async fn stop_session(
    state: &Arc<CoreState>,
    route: &RouteContext,
    request: &cortexkit_role_tool_provider::call::ToolCallRequest,
) -> HandlerOutcome {
    use cortexkit_role_tool_provider::stop_session::{self, StopItem, StopSessionReply};
    let key = SessionKey::from_route(route)
        .filter(|key| !key.harness.is_empty() && !key.session.is_empty());
    let wire_key = key
        .as_ref()
        .map(|key| stop_session::SessionKey::new(&key.principal, &key.harness, &key.session));
    let args = match prefrontal_core_module::tool_provider_wire::stop_arguments(
        request,
        wire_key.as_ref(),
    ) {
        Ok(args) => args,
        Err(mut error) => {
            error.message =
                "This isn't a valid tool.stop_session request: it needs a request_id.".into();
            return error_body_outcome(error);
        }
    };
    let key = key.unwrap();
    // Wait for another stop before checking who may stop this session: its agent
    // can move to another runner during that wait.
    let _serial = state.tool_control.stops.lock().await;
    // The current binding proves which runner owns the native session. A scope
    // owner or another runner cannot borrow that authority by naming its pair.
    let hosted = match route_runner_head(state, route) {
        Ok(Some(binding)) if hosts(&binding, &key) => binding,
        _ => {
            return error_outcome(
                "stop_session_not_permitted",
                "Only the runner hosting this session may stop its work.",
            )
        }
    };
    match state.store.tool_stop_session_receipt(
        &key.principal,
        &key.harness,
        &key.session,
        &args.request_id,
    ) {
        Ok(Some(reply)) => return HandlerOutcome::Response(reply.into_bytes()),
        Ok(None) => {}
        Err(error) => return error_body_outcome(storage(error)),
    }
    let mut waiting = state.tool_control.waiting_calls(&key);
    let found = match running_work(state, &key, &hosted, &waiting) {
        Ok(found) => found,
        Err(error) => return error_body_outcome(error),
    };
    let (targets, first) = match state.store.fix_session_stop_targets(
        &key.principal,
        &key.harness,
        &key.session,
        &args.request_id,
        &found,
    ) {
        Ok(fixed) => fixed,
        Err(error) => return error_body_outcome(storage(error)),
    };
    if !first {
        // Asked again: what this session started since the first time goes on.
        waiting.retain(|(_, call)| {
            call.as_ref()
                .is_some_and(|call| targets.calls.contains(call))
        });
    }
    let waiting: Vec<u64> = waiting.into_iter().map(|(id, _)| id).collect();
    let mut items = state.tool_control.stop_waits(&waiting);
    for (id, outcome) in state.manager.stop_research(targets.research) {
        let item = StopItem::new("sidekick", "Sidekick research", outcome).with_id(id);
        items.push(if outcome == "could_not_stop" {
            item.with_reason(
                "Core couldn't confirm the research was cancelled, so it may still be running.",
            )
        } else {
            item
        });
    }
    let running: std::collections::BTreeSet<String> =
        found.consults.iter().map(|(id, _)| id.clone()).collect();
    let mut asked = Vec::new();
    // A campaign starts new workers, so it takes its turn before the workers do.
    for (id, kind) in targets.consults {
        // Verdict targets are Athena consults; the remaining targets are spec
        // campaigns, the multi-slice build runs started by `work(spec)`.
        let (kind, label) = if kind == "verdict" {
            ("consult", "Athena consult")
        } else {
            ("campaign", "Spec campaign")
        };
        if !running.contains(&id) {
            items.push(StopItem::new(kind, label, "already_finished").with_id(&id));
            continue;
        }
        let task = pause_consult(state.clone(), hosted.native_session.clone(), id.clone());
        asked.push((kind, label, id, tokio::spawn(task)));
    }
    for worker in targets.workers {
        let task = pause_worker(state.clone(), hosted.native_session.clone(), worker.clone());
        asked.push(("worker", "Worker", worker, tokio::spawn(task)));
    }
    items.extend(pause_outcomes(asked).await);
    items.sort_by(|a, b| (&a.kind, &a.id).cmp(&(&b.kind, &b.id)));
    let more = items.len().saturating_sub(stop_session::MAX_ITEMS);
    items.truncate(stop_session::MAX_ITEMS);
    let mut reply = StopSessionReply::new(items);
    if more > 0 {
        reply = reply.with_more(more as u64);
    }
    let bytes = serde_json::to_string(&reply).expect("stop reply serializes");
    match state.store.record_tool_stop_session_receipt(
        &key.principal,
        &key.harness,
        &key.session,
        &args.request_id,
        &bytes,
    ) {
        Ok(bytes) => HandlerOutcome::Response(bytes.into_bytes()),
        Err(error) => error_body_outcome(storage(error)),
    }
}

/// The work of a session that may be running now.
fn running_work(
    state: &CoreState,
    key: &SessionKey,
    hosted: &RunnerHeadSubscriptionBinding,
    waiting: &[(u64, Option<String>)],
) -> Result<SessionStopTargets, subc_protocol::ErrorBody> {
    let session = &hosted.native_session;
    // A record holds the harness of the route it came in on, or that of the chat.
    let mut harnesses = vec![&key.harness, &hosted.harness];
    harnesses.dedup();
    let (mut research, mut consults) = (Vec::new(), Vec::new());
    for harness in harnesses {
        research.extend(
            state
                .manager
                .session_research(harness, session)
                .map_err(storage)?,
        );
        consults.extend(
            state
                .store
                .session_consult_stop_items(harness, session)
                .map_err(storage)?
                .into_iter()
                .map(|(id, kind, _)| (id, kind)),
        );
    }
    research.sort();
    research.dedup();
    consults.sort();
    consults.dedup();
    Ok(SessionStopTargets {
        calls: waiting
            .iter()
            .filter_map(|(_, call)| call.clone())
            .collect(),
        research,
        // Only the session's live workers: a long-lived head has thousands of
        // finished ones, and this read uses a reader connection, not the writer.
        workers: state
            .store
            .list_nonterminal_children(session)
            .map_err(storage)?
            .into_iter()
            .map(|task| task.background_task_id)
            .collect(),
        consults,
    })
}

type PauseOutcome = (&'static str, Option<&'static str>);

/// How long the answer waits for the pauses. The runner gives all providers together 15
/// seconds, and ends the session's own turn in that time, too.
const PAUSE_ANSWER_MS: u64 = 8_000;
/// Each pause asks the runner and writes to the store, so a Fonso's many workers take turns.
static PAUSES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(16);

/// Collect what the pauses came to. A pause that isn't confirmed when the answer has to go
/// out is named so and goes on: everything that the person wanted to stop is asked to.
async fn pause_outcomes(
    asked: Vec<(
        &'static str,
        &'static str,
        String,
        tokio::task::JoinHandle<PauseOutcome>,
    )>,
) -> Vec<cortexkit_role_tool_provider::stop_session::StopItem> {
    use cortexkit_role_tool_provider::stop_session::StopItem;
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(PAUSE_ANSWER_MS);
    let mut items = Vec::new();
    for (kind, label, id, task) in asked {
        let (outcome, reason) = match tokio::time::timeout_at(deadline, task).await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(error)) => {
                tracing::error!(%error, kind, %id, "a pause for a stopped session failed");
                (
                    "could_not_stop",
                    Some("The pause couldn't be confirmed, so it may still be running."),
                )
            }
            Err(_) => (
                "could_not_stop",
                Some("It is being paused, but hasn't confirmed that yet, so it may still be running."),
            ),
        };
        let item = StopItem::new(kind, label, outcome).with_id(&id);
        items.push(match reason {
            Some(reason) => item.with_reason(reason),
            None => item,
        });
    }
    items
}

async fn pause_worker(state: Arc<CoreState>, session: String, worker: String) -> PauseOutcome {
    let _turn = PAUSES.acquire().await;
    let manager = &state.manager;
    let pause = manager.work.pause_worker_op(
        manager.work_context(),
        json!({
            "backgroundTaskId": worker,
            "callerSessionID": session,
            "reason": "The user stopped this agent's work.",
            "personStopped": true,
        }),
    );
    match pause.await {
        Ok(reply) if reply["paused"] == true && reply["stopOutcomeUnknown"] != true => {
            ("paused", None)
        }
        // Listed as live, then finished before the pause reached it.
        Err(error)
            if matches!(
                error.code,
                "pause_task_not_live" | "pause_run_already_finished"
            ) =>
        {
            ("already_finished", None)
        }
        Err(error) if error.code == "pause_unsupported_harness" => (
            "could_not_stop",
            Some("This worker's host can't pause at a safe point, so the worker keeps running."),
        ),
        other => {
            let error = other.err().map(|error| error.message);
            tracing::warn!(%worker, ?error, "a worker of a stopped session has no confirmed pause");
            (
                "could_not_stop",
                Some("The pause couldn't be confirmed, so this worker may still be running."),
            )
        }
    }
}

async fn pause_consult(state: Arc<CoreState>, session: String, id: String) -> PauseOutcome {
    let _turn = PAUSES.acquire().await;
    let manager = &state.manager;
    let pause = manager.campaign().pause_consult_op(
        manager.owned_campaign_ports(),
        json!({"consultId": id, "callerSessionID": session, "reason": "Paused by Stop everything"}),
    );
    match pause.await {
        Ok(reply) if reply["paused"] == true && reply["stopOutcomeUnknown"] != true => {
            ("paused", None)
        }
        other => {
            let error = other.err().map(|error| error.message);
            tracing::warn!(%id, ?error, "a review of a stopped session has no confirmed pause");
            (
                "could_not_stop",
                Some("The pause couldn't be confirmed, so part of it may still be running."),
            )
        }
    }
}
