//! Validate registration of an existing head scope.

use crate::scope_bind_proof::{BindProofSupport, RegisterRequest};
use prefrontal_core_store::session_scope::{
    HeadRegistrationAuthority, ScopeHarness, SessionScopeKind,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use subc_protocol::{ErrorBody, Principal};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HarnessKind {
    Opencode,
    Pi,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeIdentity {
    pub owner: Principal,
    #[serde(rename = "ref")]
    pub scope_ref: String,
    pub scope_epoch: u64,
}

pub type RegistrationCaller<'a> = (&'a str, &'a str, Option<&'a Principal>);

#[derive(Debug)]
pub struct ValidatedRegistration {
    pub(crate) scope_ref: String,
    pub(crate) scope_epoch: u64,
    pub(crate) support: Option<BindProofSupport>,
    pub(crate) authority: HeadRegistrationAuthority,
}

/// Resolve the live head and check the daemon-attested opener before staging a
/// replacement. Host labels alone do not identify the runner that owns a head.
pub fn validate_register(
    store: &AlfonsoCoreStore,
    params: Value,
    caller: Option<RegistrationCaller<'_>>,
) -> Result<ValidatedRegistration, ErrorBody> {
    let request: RegisterRequest = serde_json::from_value(params)
        .map_err(|_| ErrorBody::new("invalid_request", "invalid session.scope_register request"))?;
    let harness = match request.harness {
        HarnessKind::Opencode => ScopeHarness::OpenCode,
        HarnessKind::Pi => ScopeHarness::Pi,
    };
    // The bind must name the specific host session being registered.
    let Some((_, _, Some(principal))) = caller.filter(|(label, session, _)| {
        *label == harness.as_str() && *session == request.session && !session.trim().is_empty()
    }) else {
        return Err(ErrorBody::new(
            "scope_register_not_permitted",
            "head scope registration must name the calling host session",
        ));
    };
    let row = store
        .session_scope_for_host_session(harness, &request.session)
        .map_err(|_| ErrorBody::new("store_error", "head scope lookup failed"))?;
    let Some(row) = row.filter(|row| row.kind == SessionScopeKind::Head) else {
        return Err(ErrorBody::new(
            "scope_register_not_permitted",
            "the calling session has no registered head scope",
        ));
    };
    let binding = row
        .agent_id
        .as_deref()
        .map(|agent| store.runner_head_binding(agent))
        .transpose()
        .map_err(|_| ErrorBody::new("store_error", "could not read this head's runner binding to check who may register its scope; try again"))?
        .flatten();
    let authority = match (binding, principal) {
        (Some(binding), Principal::Reserved { module_id })
            if *module_id == binding.runner_module
                && binding.harness == harness.as_str()
                && binding.native_session == request.session
                && (harness != ScopeHarness::Pi || binding.adopted_at_ms.is_some()) =>
        {
            HeadRegistrationAuthority::Runner(module_id.clone())
        }
        _ => {
            return Err(ErrorBody::new(
                "scope_register_not_permitted",
                "only the runner that hosts this head may register its scope; this caller isn't that runner",
            ))
        }
    };
    Ok(ValidatedRegistration {
        scope_ref: row.scope_ref,
        scope_epoch: row.scope_epoch,
        support: request.bind_proof,
        authority,
    })
}
#[cfg(all(test, unix))]
mod tests;
