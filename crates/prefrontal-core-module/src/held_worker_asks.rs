//! Core's provider side of held worker asks; Broca pulls and acknowledges their results.
use super::*;
use cortexkit_role_tool_provider::{
    call::ToolCallRequest,
    late_results::{check_since, AckRequest, LateResultsRequest},
    result::{ContentPart, HeldReply, ToolResult},
    scope::ScopeIdentity,
    withdraw::{check_record_scope, parse_withdraw_request, resolve_carrier, WithdrawAnswer},
};
use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use prefrontal_core_store::held_worker_ask::{HeldWorkerAsk, BROCA};

pub(super) fn negotiated(route: &RouteContext) -> bool {
    route.held_reply_v1 && is_broca(route)
}

/// Whether core's catalog and role answers declare held asks (`late_results`)
/// to this caller. Broca freezes a provider's declaration into a worker's plan
/// when it fetches the plan, on a route other than the ones its calls later
/// arrive on, and sends a `call_key` only when that frozen declaration says
/// `late_results`. So every Broca route sees the declaration. Holding a call
/// still requires the call's own route to negotiate held-reply/v1, carry a
/// scope stamp and send a call_key (see [`hold`]).
pub(super) fn advertised(route: &RouteContext) -> bool {
    is_broca(route)
}

fn is_broca(route: &RouteContext) -> bool {
    matches!(&route.carrier, Some(subc_protocol::Principal::Reserved {module_id}) if module_id == "broca")
}

fn scope(route: &RouteContext) -> Option<ScopeIdentity> {
    route.scope.as_ref().map(|stamp| ScopeIdentity {
        owner: route_principal_label(Some(&stamp.owner)).expect("scope owner has a principal"),
        scope_ref: stamp.scope_ref.clone(),
        scope_epoch: stamp.scope_epoch,
    })
}

pub(super) fn hold<'a>(
    route: &RouteContext,
    key: Option<&'a str>,
) -> Result<Option<HeldWorkerAsk<'a>>, HandlerOutcome> {
    if !negotiated(route) {
        return Ok(None);
    }
    // A held result is kept under the call's scope and call_key, so a call
    // missing either cannot be held. Such an ask takes the ordinary path,
    // waiting within the call, instead of being refused and leaving the worker
    // unable to ask at all. Broca dispatches some calls without a call_key
    // (sessions frozen before core declared held asks) and opens a route
    // without a scope when the run's send carried none.
    let (Some(scope), Some(key)) = (scope(route), key) else {
        return Ok(None);
    };
    cortexkit_role_tool_provider::call::validate_call_key(key)
        .map_err(|e| error_outcome("invalid_request", e.to_string()))?;
    Ok(Some(HeldWorkerAsk {
        call_key: key,
        scope,
    }))
}

pub(super) fn reply() -> HandlerOutcome {
    let result = ToolResult::new(vec![ContentPart::text("Waiting for your parent's answer.")])
        .with_held(HeldReply::new("running"));
    json_response(serde_json::to_value(result).expect("held reply serializes"))
}

pub(super) fn handles(name: &str) -> bool {
    matches!(name, "late_results" | "late_results.ack" | "tool.withdraw")
}

fn incarnation() -> &'static str {
    static INCARNATION: OnceLock<String> = OnceLock::new();
    INCARNATION.get_or_init(|| {
        format!(
            "core-worker-asks-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("clock after epoch")
                .as_nanos()
        )
    })
}

pub(super) fn serve(
    state: &CoreState,
    route: &RouteContext,
    call: &ToolCallEnvelope,
) -> HandlerOutcome {
    if call.name == "tool.withdraw" {
        let mut request = ToolCallRequest::new(&call.name, call.arguments.clone());
        request.call_key = call.call_key.clone();
        if let Ok(args) = parse_withdraw_request(&request) {
            let names_scope = args
                .scope
                .as_ref()
                .is_none_or(|named| scope(route).as_ref() == Some(named));
            let names_carrier = args.carrier.as_deref().is_none_or(|named| {
                route_principal_label(route.carrier.as_ref()).as_deref() == Some(named)
            });
            if names_scope && names_carrier {
                state
                    .tool_control
                    .invalidate_prompt_proof(route, &args.call_key);
            }
        }
    }
    if !is_broca(route) {
        if matches!(call.name.as_str(), "late_results" | "late_results.ack") {
            return session_tool_control::empty_feed(&call);
        }
        return error_outcome(
            "broca_required",
            format!("{} is served only to reserved:broca", call.name),
        );
    }
    let result: Result<Value, subc_protocol::ErrorBody> = (|| {
        let invalid =
            |e: serde_json::Error| subc_protocol::ErrorBody::new("invalid_request", e.to_string());
        let storage = |e: prefrontal_core_store::CoreStoreError| {
            subc_protocol::ErrorBody::new("store_error", e.to_string())
        };
        match call.name.as_str() {
            "late_results" => {
                let request: LateResultsRequest =
                    serde_json::from_value(call.arguments.clone()).map_err(invalid)?;
                let (head, reply) = state
                    .store
                    .held_worker_ask_results(
                        incarnation(),
                        request.since.as_ref().map_or(0, |c| c.seq),
                        request.limit.unwrap_or(100),
                        now_ms() as i64,
                    )
                    .map_err(storage)?;
                check_since(incarnation(), head, request.since.as_ref()).map_err(|e| {
                    subc_protocol::ErrorBody {
                        code: e.code,
                        message: e.message,
                        detail: e.detail,
                    }
                })?;
                Ok(serde_json::to_value(reply).expect("late results serialize"))
            }
            "late_results.ack" => {
                let request: AckRequest =
                    serde_json::from_value(call.arguments.clone()).map_err(invalid)?;
                let (head, _) = state
                    .store
                    .held_worker_ask_results(incarnation(), 0, 1, now_ms() as i64)
                    .map_err(storage)?;
                check_since(incarnation(), head, Some(&request.through)).map_err(|e| {
                    subc_protocol::ErrorBody {
                        code: e.code,
                        message: e.message,
                        detail: e.detail,
                    }
                })?;
                let acked = state
                    .store
                    .ack_held_worker_ask_results(request.through.seq)
                    .map_err(storage)?;
                // The acknowledged rows are deleted, so this line is the only
                // record of which acknowledgement covered which call.
                if !acked.is_empty() {
                    eprintln!(
                        "[{PREFRONTAL_MODULE_ID}] held asks acknowledged by broca: incarnation={} through={} calls={}",
                        incarnation(),
                        request.through.seq,
                        acked.join(",")
                    );
                }
                Ok(json!({}))
            }
            "tool.withdraw" => {
                let mut request = ToolCallRequest::new(&call.name, call.arguments.clone());
                request.call_key = call.call_key.clone();
                let args =
                    parse_withdraw_request(&request).map_err(|e| subc_protocol::ErrorBody {
                        code: e.code,
                        message: e.message,
                        detail: e.detail,
                    })?;
                let stamp = scope(route);
                resolve_carrier(BROCA, stamp.as_ref(), &args).map_err(|e| {
                    let e = e.error();
                    subc_protocol::ErrorBody {
                        code: e.code,
                        message: e.message,
                        detail: e.detail,
                    }
                })?;
                let Some(record) = state
                    .store
                    .held_worker_ask_scope(&args.call_key)
                    .map_err(storage)?
                else {
                    return Ok(WithdrawAnswer::UnknownCall.encode());
                };
                check_record_scope(Some(&record), stamp.as_ref()).map_err(|e| {
                    let e = e.error();
                    subc_protocol::ErrorBody {
                        code: e.code,
                        message: e.message,
                        detail: e.detail,
                    }
                })?;
                let answer = state
                    .store
                    .withdraw_held_worker_ask(&args.call_key, now_ms() as i64)
                    .map_err(storage)?;
                Ok(answer.encode())
            }
            _ => unreachable!(),
        }
    })();
    match result {
        Ok(value) => json_response(value),
        Err(error) => error_body_outcome(error),
    }
}

pub(super) fn role_describe() -> Value {
    let mut description = prefrontal_core_module::forwarding_provider::role_describe();
    description["majors"][0]["ops"]
        .as_array_mut()
        .expect("major ops")
        .extend([json!("tool.withdraw")]);
    description
}
