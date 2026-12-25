//! `inbox.post` and `inbox.withdraw` for other modules: the `agent-inbox/v1`
//! capability (`cortexkit-role-agent-inbox`, whose CONTRACT.md is the
//! authority). A module such as AFT posts a notice into the inbox of the head
//! or worker whose scope it serves.
//!
//! Only the ordinary scope path is served. The caller is the module the daemon
//! verified on the route (`reserved:<module>`), never a request field. Each
//! post runs in the contract's order: authenticate, look up the idempotency
//! receipt (an identical retry answers its first acceptance), authorise the
//! scope (core's own record of it, then the daemon's `scope.served_by`),
//! validate, then the store checks size and the sender's pending cap.
//!
//! The flow path (`notice.target_agent` under a flow scope) and Basal's
//! reserved owner-notice path (top-level `flow_id`) are refused
//! `unsupported_path`. Core's existing flow handlers (`sink.digest`,
//! `flow.owner_notice`) take their own structured requests, not a contract
//! notice, so neither can carry this request.

use std::sync::Arc;

use cortexkit_role_agent_inbox::errors::{Code, Refusal};
use cortexkit_role_agent_inbox::ops::{INBOX_POST, INBOX_WITHDRAW};
use cortexkit_role_agent_inbox::post::{PostRequest, Scope};
use cortexkit_role_agent_inbox::withdraw::{WithdrawReply, WithdrawRequest, WithdrawState};
use prefrontal_core_store::inbox::{InboxContext, InboxTarget, InboxTemplate};
use prefrontal_core_store::session_scope::{SessionScopeKind, SessionScopeRow};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;
use subc_client_rs::{async_trait, ModuleHandle, ScopeCallError, ScopeServedByAnswer};
use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};
use subc_protocol::scope::ScopeStamp;
use subc_protocol::Principal;

/// Refused when a request takes a path core does not serve: a flow post or
/// Basal's reserved owner notice.
pub const UNSUPPORTED_PATH: &str = "unsupported_path";
/// Refused when the scope is a codemode run's, which has no posting authority.
pub const SCOPE_NOT_POSTABLE: &str = "scope_not_postable";
/// Refused when core could not ask the daemon whether the caller serves the
/// scope (a timeout or a closed connection). It says nothing about the scope.
pub const SCOPE_CHECK_UNAVAILABLE: &str = "scope_check_unavailable";
/// Refused when the route is not a daemon-verified module route.
pub const NOT_PERMITTED: &str = "not_permitted";

/// The templates a module may select, each naming the `reserved:<module>`
/// principals allowed to use it. None is registered yet, so a module posts
/// text only. Core's own templates are never listed here.
const MODULE_TEMPLATES: &[InboxTemplate<'static>] = &[];

pub fn handles(method: &str) -> bool {
    matches!(method, INBOX_POST | INBOX_WITHDRAW)
}

pub fn operations() -> Vec<ManagementOperation> {
    [INBOX_POST, INBOX_WITHDRAW]
        .into_iter()
        .map(|name| ManagementOperation {
            name: name.into(),
            kind: ManagementOperationKind::Mutate,
            description: None,
        })
        .collect()
}

/// The daemon's answer to `scope.served_by`. An answer core does not know is
/// `Unknown`: only `Served` admits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServedBy {
    Served,
    NotServed,
    Unknown,
}

/// Where core asks the daemon whether a module served one of core's scopes at
/// one epoch: the daemon connection in production, a double in tests.
#[async_trait]
pub trait ServedByPort: Send + Sync {
    async fn served_by(
        &self,
        scope_ref: &str,
        epoch: u64,
        module_id: &str,
    ) -> Result<ServedBy, ScopeCallError>;
}

#[async_trait]
impl ServedByPort for ModuleHandle {
    async fn served_by(
        &self,
        scope_ref: &str,
        epoch: u64,
        module_id: &str,
    ) -> Result<ServedBy, ScopeCallError> {
        let reply = self
            .scope_served_by(scope_ref.to_owned(), epoch, module_id.to_owned())
            .await?;
        Ok(match reply.answer {
            ScopeServedByAnswer::Served => ServedBy::Served,
            ScopeServedByAnswer::NotServed => ServedBy::NotServed,
            _ => ServedBy::Unknown,
        })
    }
}

/// What the daemon verified about the calling route.
#[derive(Clone, Copy)]
pub struct Caller<'a> {
    pub principal: Option<&'a Principal>,
    /// The scope the route was opened under, if any. A withdraw uses it to
    /// name its target when it is one of core's head or worker scopes.
    pub route_scope: Option<&'a ScopeStamp>,
}

/// Everything a request needs besides its params.
pub struct Services<'a> {
    pub store: Arc<AlfonsoCoreStore>,
    /// `None` while core has no daemon connection to ask.
    pub served_by: Option<&'a dyn ServedByPort>,
    /// Core's own module id: the owner of every head and worker scope.
    pub core_module_id: &'a str,
    pub now_ms: i64,
}

fn refusal(code: Code, message: impl Into<String>) -> Refusal {
    Refusal::new(code, message)
}

fn other(code: &str, message: impl Into<String>) -> Refusal {
    refusal(Code::Other(code.to_owned()), message)
}

fn storage(error: impl std::fmt::Display) -> Refusal {
    let message = error.to_string();
    if prefrontal_core_store::CoreStoreError::is_move_frozen_message(&message) {
        return other(
            "agent_move_frozen",
            prefrontal_core_store::agent_move::FROZEN_REFUSAL,
        );
    }
    if let Some(holder) = prefrontal_core_store::CoreStoreError::move_released_detail(&message) {
        return other(
            "agent_move_released",
            prefrontal_core_store::agent_move::released_refusal(holder),
        );
    }
    other("storage_error", message)
}

fn encode(value: impl serde::Serialize) -> Result<Value, Refusal> {
    serde_json::to_value(value).map_err(storage)
}

async fn blocking<T: Send + 'static>(
    store: &Arc<AlfonsoCoreStore>,
    work: impl FnOnce(&AlfonsoCoreStore) -> Result<T, Refusal> + Send + 'static,
) -> Result<T, Refusal> {
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || work(&store))
        .await
        .map_err(|error| other("executor_error", error.to_string()))?
}

pub async fn dispatch(
    method: &str,
    params: Value,
    caller: Caller<'_>,
    services: Services<'_>,
) -> Result<Value, Refusal> {
    // The module id is the daemon's attestation of the route, never a field
    // of the request; an unverified or direct route has no sender to name.
    let Some(Principal::Reserved { module_id }) = caller.principal else {
        return Err(other(
            NOT_PERMITTED,
            format!("{method} is served only on a daemon-verified module route"),
        ));
    };
    match method {
        INBOX_POST => {
            // The sender only sees the reply, so record every refusal here too:
            // a module that clears its outbox on a permanent refusal leaves no
            // other trace of why a notice never arrived.
            let request: PostRequest = match serde_json::from_value(params) {
                Ok(request) => request,
                Err(error) => {
                    // The decoder's own text can quote the notice.
                    let place = prefrontal_core::json_error_place(&error);
                    tracing::warn!(module = %module_id, %place, "inbox.post could not be decoded");
                    return Err(refusal(Code::InvalidParams, error.to_string()));
                }
            };
            let scope = request.scope.clone();
            let result = post(request, module_id, &services).await;
            if let Err(refused) = &result {
                tracing::warn!(module = %module_id, scope = ?scope, refusal = ?refused, "inbox.post refused");
            }
            result
        }
        INBOX_WITHDRAW => withdraw(params, module_id, caller.route_scope, &services).await,
        _ => Err(refusal(Code::InvalidParams, "unknown inbox operation")),
    }
}

/// One of core's scopes, as core's store records it.
enum Resolved {
    /// A head or worker scope: its row and the inbox it posts to.
    Session(SessionScopeRow, InboxTarget),
    /// A codemode run's scope.
    Run,
    /// Not a scope core can post under.
    Unknown,
}

fn resolve(store: &AlfonsoCoreStore, scope_ref: &str) -> Result<Resolved, Refusal> {
    if let Some(row) = store.session_scope_for_ref(scope_ref).map_err(storage)? {
        // A head's inbox is its stable agent; a worker's is its task, which
        // keeps the same id across follow-up runs and revivals.
        let target = match row.kind {
            SessionScopeKind::Head => row.agent_id.clone().map(InboxTarget::Head),
            SessionScopeKind::Worker => row.task_id.clone().map(InboxTarget::Worker),
        };
        return Ok(match target {
            Some(target) => Resolved::Session(row, target),
            None => Resolved::Unknown,
        });
    }
    if let Some(run_id) = scope_ref.strip_prefix("run:") {
        if store.owned_run_scope(run_id).map_err(storage)?.is_some() {
            return Ok(Resolved::Run);
        }
    }
    Ok(Resolved::Unknown)
}

async fn post(
    request: PostRequest,
    module_id: &str,
    services: &Services<'_>,
) -> Result<Value, Refusal> {
    let scope: Scope = match (&request.scope, &request.flow_id) {
        (Some(scope), None) => scope.clone(),
        // Only Basal holds the reserved owner-notice authority; any other
        // module adding `flow_id` is making a malformed request.
        // An owner notice may never choose its target.
        (None, Some(_)) if request.notice.target_agent.is_some() => {
            return Err(refusal(
                Code::InvalidParams,
                "an owner notice cannot choose target_agent",
            ))
        }
        (None, Some(_)) if module_id == "basal" => return Err(other(
            UNSUPPORTED_PATH,
            "core does not serve Basal's owner notices through inbox.post; use flow.owner_notice",
        )),
        (None, Some(_)) => {
            return Err(refusal(
                Code::InvalidParams,
                "flow_id is reserved for Basal's owner notices",
            ))
        }
        _ => {
            return Err(refusal(
                Code::InvalidParams,
                "exactly one of scope or flow_id is required",
            ))
        }
    };
    let scope_ref = scope.scope_ref.clone();
    let resolved = blocking(&services.store, move |store| resolve(store, &scope_ref)).await?;
    let (row, target) = match resolved {
        Resolved::Session(row, target) => (row, target),
        Resolved::Run => {
            return Err(other(
                SCOPE_NOT_POSTABLE,
                "a codemode run scope has no posting authority",
            ))
        }
        // A flow post names its target under a flow scope, which is not a
        // head or worker scope; core does not serve that path.
        Resolved::Unknown if request.notice.target_agent.is_some() => {
            return Err(other(
                UNSUPPORTED_PATH,
                "core does not serve flow posts through inbox.post; use sink.digest",
            ))
        }
        Resolved::Unknown => {
            return Err(refusal(
                Code::ScopeUnknown,
                "core has no head or worker scope with this ref",
            ))
        }
    };
    if request.notice.target_agent.is_some() {
        return Err(refusal(
            Code::InvalidParams,
            "target_agent is only for flow posts; a head or worker scope names its own inbox",
        ));
    }

    let context = InboxContext::module(module_id);
    // An earlier acceptance answers before any fresh check, so a retry
    // succeeds even after the scope ended or the module stopped serving it.
    let receipt = {
        let (context, target, notice) = (context.clone(), target.clone(), request.notice.clone());
        blocking(&services.store, move |store| {
            store
                .inbox_post_receipt(&context, &target, &notice)
                .map_err(storage)
        })
        .await?
    };
    if let Some(receipt) = receipt {
        return encode(receipt?);
    }

    authorise(&scope, &row, module_id, services).await?;
    request.validate()?;
    let now = services.now_ms;
    let reply = blocking(&services.store, move |store| {
        store
            .inbox_post(&context, &target, &request, MODULE_TEMPLATES, now)
            .map_err(storage)?
    })
    .await?;
    encode(reply)
}

/// Fresh-post authority over one of core's head or worker scopes: the epoch
/// must be the scope's live one, and the daemon must say this module served it.
async fn authorise(
    scope: &Scope,
    row: &SessionScopeRow,
    module_id: &str,
    services: &Services<'_>,
) -> Result<(), Refusal> {
    // Core owns these scopes, so core knows when one ended; the daemon keeps
    // no history for an ended epoch and would only answer `unknown`.
    if row.removed_at.is_some() || scope.epoch < row.scope_epoch {
        return Err(refusal(Code::ScopeEnded, "this scope epoch has ended"));
    }
    if scope.epoch > row.scope_epoch {
        return Err(refusal(
            Code::ScopeUnknown,
            "core has not registered this scope epoch",
        ));
    }
    let Some(port) = services.served_by else {
        return Err(other(
            SCOPE_CHECK_UNAVAILABLE,
            "core has no daemon connection to ask scope.served_by",
        ));
    };
    match port
        .served_by(&scope.scope_ref, scope.epoch, module_id)
        .await
    {
        Ok(ServedBy::Served) => Ok(()),
        Ok(ServedBy::NotServed) => Err(refusal(
            Code::ScopeNotYours,
            "the daemon says this module did not serve this scope epoch",
        )),
        Ok(ServedBy::Unknown) | Err(ScopeCallError::NotSupported { .. }) => Err(refusal(
            Code::ScopeUnknown,
            "the daemon has no record of this module serving this scope epoch",
        )),
        Err(error) => Err(other(
            SCOPE_CHECK_UNAVAILABLE,
            format!("scope.served_by failed: {error:?}"),
        )),
    }
}

async fn withdraw(
    params: Value,
    module_id: &str,
    route_scope: Option<&ScopeStamp>,
    services: &Services<'_>,
) -> Result<Value, Refusal> {
    let request: WithdrawRequest = serde_json::from_value(params)
        .map_err(|error| refusal(Code::InvalidParams, error.to_string()))?;
    let context = InboxContext::module(module_id);
    // A route opened under one of core's head or worker scopes names its
    // target. Otherwise the module's own items say which target holds the key.
    let route_scope_ref = route_scope
        .filter(|scope| {
            matches!(&scope.owner, Principal::Reserved { module_id }
                if module_id == services.core_module_id)
        })
        .map(|scope| scope.scope_ref.clone());
    let now = services.now_ms;
    let reply = blocking(&services.store, move |store| {
        let routed = match route_scope_ref {
            Some(scope_ref) => match resolve(store, &scope_ref)? {
                Resolved::Session(_, target) => Some(target),
                Resolved::Run | Resolved::Unknown => None,
            },
            None => None,
        };
        let target = match routed {
            Some(target) => target,
            None => {
                let mut targets = store
                    .inbox_withdraw_targets(&context, &request)
                    .map_err(storage)?;
                match targets.len() {
                    0 => return Ok(WithdrawReply::new(WithdrawState::NotFound)),
                    1 => targets.remove(0),
                    // Never pick one: the module must say which agent it means.
                    _ => {
                        return Err(refusal(
                            Code::InvalidParams,
                            "this key is used for several agents; withdraw over a route \
                             scoped to the one you mean",
                        ))
                    }
                }
            }
        };
        store
            .inbox_withdraw(&context, &target, &request, now)
            .map_err(storage)
    })
    .await?;
    encode(reply)
}
