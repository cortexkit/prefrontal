//! Core may carry head and worker scopes, but never a flow's scope. A flow
//! must use Basal's narrow module grants, not core's broader provider grants.

use subc_client_rs::{CallError, CallOptions, RouteHandle, ScopeSelector, SubcConsumer};
use subc_protocol::scope::{ScopeAttributes, ScopeStamp};
use subc_protocol::{BindIdentity, ErrorBody, Principal, RouteTarget};

use crate::route_open::RouteOpenFailure;
use crate::scope_owner::upgrade_readiness::{outgoing_key, Turn};
use crate::scope_owner::RunScopeOwner;
use tokio::time::Instant;

pub const FLOW_SCOPE_NOT_CARRIED_BY_CORE: &str = "flow_scope_not_carried_by_core";

/// A local refusal: neither the route open nor the provider call was sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlowScopeRefusal {
    pub target_module: String,
    pub flow_id: String,
}

impl FlowScopeRefusal {
    pub fn message(&self) -> String {
        format!(
            "prefrontal-core cannot carry flow {:?} to module {:?}; Basal must carry flow scopes; nothing was sent",
            self.flow_id, self.target_module
        )
    }

    pub fn error_body(&self) -> ErrorBody {
        ErrorBody::new(FLOW_SCOPE_NOT_CARRIED_BY_CORE, self.message()).with_detail(
            serde_json::json!({
                "target_module": self.target_module,
                "flow_id": self.flow_id,
                "sent": false,
            }),
        )
    }

    pub fn route_open_failure(&self) -> RouteOpenFailure {
        RouteOpenFailure::TargetRejected {
            code: FLOW_SCOPE_NOT_CARRIED_BY_CORE,
            message: self.message(),
        }
    }
}

/// Check presence, not truthiness: even an empty flow id must not acquire
/// core's module grants. Use this for both incoming stamps and stored scopes.
pub fn check_attributes(
    attributes: &ScopeAttributes,
    target_module: &str,
) -> Result<(), FlowScopeRefusal> {
    if let Some(flow_id) = &attributes.flow_id {
        return Err(FlowScopeRefusal {
            target_module: target_module.to_owned(),
            flow_id: flow_id.clone(),
        });
    }
    Ok(())
}

pub fn check_stamp(
    scope: Option<&ScopeStamp>,
    target_module: &str,
) -> Result<(), FlowScopeRefusal> {
    if let Some(scope) = scope {
        check_attributes(&scope.attributes, target_module)?;
    }
    Ok(())
}

/// Build an outbound selector only after inspecting the attributes of the
/// scope it names. Core's stored scope and the incoming stamp are independent
/// authorities, and neither is allowed to name a flow.
pub fn core_scope_selector(
    scope_ref: &str,
    scope_epoch: u64,
    attributes: &ScopeAttributes,
    target_module: &str,
) -> Result<ScopeSelector, FlowScopeRefusal> {
    check_attributes(attributes, target_module)?;
    Ok(ScopeSelector::new(
        Principal::Reserved {
            module_id: prefrontal_core::MODULE_ID.to_owned(),
        },
        scope_ref.to_owned(),
        Some(scope_epoch),
    ))
}

/// Custody contexts built from session_scope name only core's heads/workers:
/// that table has no flow id and scope_owner emits them with flow_id=None.
/// Keep their existing JSON shape so durable call-key replays still match.
/// Explicit saved attributes must also pass the guard, never be discarded on
/// a decoding failure and silently fall back to core's broader grants.
pub fn check_relay_context(
    context: &prefrontal_core_store::relay_record::RelayContext,
    target_module: &str,
) -> Result<ScopeAttributes, ErrorBody> {
    let attributes = match context
        .scope
        .as_ref()
        .and_then(|scope| scope.get("attributes"))
    {
        Some(value) => serde_json::from_value(value.clone()).map_err(|error| {
            ErrorBody::new(
                "invalid_relay_scope",
                format!("invalid saved scope attributes: {error}; nothing was sent"),
            )
        })?,
        None => ScopeAttributes::default(),
    };
    check_attributes(&attributes, target_module).map_err(|error| error.error_body())?;
    Ok(attributes)
}

pub fn relay_scope_selector(
    context: &prefrontal_core_store::relay_record::RelayContext,
    target_module: &str,
) -> Result<Option<ScopeSelector>, ErrorBody> {
    check_relay_context(context, target_module)?;
    let Some(scope) = &context.scope else {
        return Ok(None);
    };
    // Preserve the legacy treatment of incomplete selectors as unscoped.
    let (Ok(owner), Some(scope_ref), Some(scope_epoch)) = (
        serde_json::from_value(scope["owner"].clone()),
        scope["ref"].as_str(),
        scope["scope_epoch"].as_u64(),
    ) else {
        return Ok(None);
    };
    Ok(Some(ScopeSelector::new(
        current_owner(owner),
        scope_ref.to_owned(),
        Some(scope_epoch),
    )))
}

/// A context saved before the module rename names this module's old id as the
/// scope owner. The rename re-registered every live scope under the current id
/// with the same ref and epoch, so the old owner names the same scope; sent
/// as-is, the daemon refuses the route because the opener no longer owns it.
fn current_owner(owner: Principal) -> Principal {
    match owner {
        Principal::Reserved { module_id } if module_id == prefrontal_core::LEGACY_MODULE_ID => {
            Principal::Reserved {
                module_id: prefrontal_core::MODULE_ID.to_owned(),
            }
        }
        owner => owner,
    }
}

/// Guard the shared Plexus adapter before it can connect, reuse a route or
/// mark a request possibly sent. The adapter still owns the durable send proof.
pub async fn core_plexus_call_scoped<P: crate::web_search_relay::PlexusToolCall + ?Sized>(
    plexus: &P,
    frame: Vec<u8>,
    context: &prefrontal_core_store::relay_record::RelayContext,
    may_have_sent: Option<&std::sync::atomic::AtomicBool>,
) -> Result<serde_json::Value, crate::web_search_relay::PlexusCallFailure> {
    check_relay_context(context, "plexus")
        .map_err(crate::web_search_relay::PlexusCallFailure::not_sent_refusal)?;
    match may_have_sent {
        Some(progress) => {
            plexus
                .call_scoped_with_progress(frame, context, progress)
                .await
        }
        None => plexus.call_scoped(frame, context).await,
    }
}

/// The sole scoped route-open transport in core. Retain the client's original error
/// body so Broca's admission refusals keep the details used by recovery and retry policy.
/// Checking immediately before the client call prevents core from carrying a flow scope.
pub async fn open_core_route_scoped_raw(
    consumer: &SubcConsumer,
    target: RouteTarget,
    target_module: &str,
    identity: BindIdentity,
    selector: ScopeSelector,
    attributes: &ScopeAttributes,
    options: CallOptions,
) -> Result<RouteHandle, CallError> {
    let deadline = crate::scope_owner::upgrade_readiness::deadline(options.timeout);
    let open = ScopedOpen::new(
        target,
        target_module,
        identity,
        selector,
        attributes,
        options,
    )?;
    let owner = crate::scope_owner::upgrade_readiness::current_readiness_owner();
    let mut turn = open.turn(owner.as_deref(), deadline).await?;
    Ok(open.bind(consumer, &mut turn, None).await?.handle)
}

/// The binding inputs outlive a route handle, but the handle itself belongs to
/// the connection on which it was opened.
pub(crate) struct ScopedOpen {
    target: RouteTarget,
    identity: BindIdentity,
    selector: ScopeSelector,
    options: CallOptions,
}

#[derive(Clone, Copy)]
pub(crate) struct ScopedHandle {
    pub(crate) handle: RouteHandle,
    pub(crate) generation: u64,
}

impl ScopedOpen {
    pub(crate) fn new(
        target: RouteTarget,
        target_module: &str,
        identity: BindIdentity,
        selector: ScopeSelector,
        attributes: &ScopeAttributes,
        options: CallOptions,
    ) -> Result<Self, CallError> {
        check_attributes(attributes, target_module)
            .map_err(|error| CallError::Module(error.error_body()))?;
        Ok(Self {
            target,
            identity,
            selector,
            options,
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn target(&self) -> &RouteTarget {
        &self.target
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn identity(&self) -> &BindIdentity {
        &self.identity
    }

    pub(crate) fn selector(&self) -> &ScopeSelector {
        &self.selector
    }

    pub(crate) fn options(&self) -> &CallOptions {
        &self.options
    }

    pub(crate) async fn wire_open(
        &self,
        consumer: &SubcConsumer,
        options: CallOptions,
    ) -> Result<RouteHandle, CallError> {
        crate::route_open::open_route_scoped(
            consumer,
            self.target.clone(),
            self.identity.clone(),
            self.selector.clone(),
            options,
        )
        .await
    }

    pub(crate) async fn turn<'a>(
        &self,
        owner: Option<&'a dyn RunScopeOwner>,
        deadline: Instant,
    ) -> Result<Turn<'a>, CallError> {
        Ok(Turn::acquire(
            owner.and_then(RunScopeOwner::upgrade_readiness),
            outgoing_key(&self.target, &self.identity, &self.selector),
            Some(deadline),
        )
        .await?)
    }

    pub(crate) async fn bind(
        &self,
        consumer: &SubcConsumer,
        turn: &mut Turn<'_>,
        cached: Option<ScopedHandle>,
    ) -> Result<ScopedHandle, CallError> {
        // Cloning options is safe across retries because the SDK installs the
        // handlers for provider-initiated requests on each new handle and routes
        // each reply back through the handle that received the request.
        loop {
            let generation = turn.ready(Some(&self.selector)).await?;
            if let Some(cached) = cached.filter(|cached| cached.generation == generation) {
                return Ok(cached);
            }
            let options = turn.options(self.options.clone());
            // Build the route open inside the boxed turn, not in this frame:
            // every scoped send binds here.
            let started = crate::heap_future::heap_future(|| {
                turn.start(generation, false, self.wire_open(consumer, options))
            })
            .await;
            if let Some(result) = started {
                // A route open can finish while the connection is being replaced.
                // Its handle never authorizes a send on the replacement.
                if turn.ready(Some(&self.selector)).await? == generation {
                    return result.map(|handle| ScopedHandle { handle, generation });
                }
            }
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
pub fn test_stamp(flow_id: Option<&str>) -> ScopeStamp {
    serde_json::from_value(serde_json::json!({
        "owner": {"kind": "reserved", "module_id": "basal"},
        "ref": "0123456789abcdef0123456789abcdef",
        "scope_epoch": 1,
        "kind": "head",
        "attributes": {"agent_id": "agent-1", "delegates": true, "flow_id": flow_id},
        "owner_authorized": true,
    }))
    .expect("a wire scope stamp must retain flow_id")
}

#[cfg(test)]
mod tests;
