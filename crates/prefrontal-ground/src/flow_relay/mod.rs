//! Head scope lookup and the route types used by the Basal management client.

pub mod subc_route;

#[cfg(any(test, feature = "test-support"))]
#[path = "test_support_tests.rs"]
pub mod test_support;

use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::session_scope::SessionScopeKind;
use prefrontal_core_store::AlfonsoCoreStore;
use subc_protocol::ErrorBody;

use crate::head_directory::{CallerRefusal, HeadDirectory};
use crate::BoxFuture;

/// The module that runs flows.
pub const BASAL_MODULE_ID: &str = "basal";
/// Canonical daemon-authenticated identity on the internal string-label routes.
pub const BASAL_PRINCIPAL: &str = "reserved:basal";
pub const HARNESS_MODULE_ID: &str = "thalamus-harness";
/// The tool name on a head's surface.
pub const FLOW_TOOL_NAME: &str = "flow";

/// Maximum additional route attempts by the Basal management client.
pub const RESENDS_AFTER_ROUTE_LOSS: usize = 1;

/// A head admitted to the relay, with the live scope its call is sent under.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadScope {
    pub agent_id: String,
    pub session_id: String,
    pub harness: String,
    pub scope_ref: String,
    pub scope_epoch: u64,
    pub attributes: subc_protocol::scope::ScopeAttributes,
}

/// Why a caller is not admitted. Every refusal happens before any route is
/// opened, so nothing reaches basal on an unscoped route.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FlowCallerRefusal {
    /// The session runs a worker launched by core, not a head.
    WorkerSession { session_id: String },
    /// The session is not a registered agent's live residence (see
    /// [`CallerRefusal`]).
    Caller(CallerRefusal),
    /// The agent lives in the session but core holds no live head scope for
    /// it bound to this session.
    NoScope {
        session_id: String,
        agent_id: String,
        detail: String,
    },
}

impl FlowCallerRefusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::WorkerSession { .. } => "flow_caller_not_head",
            Self::Caller(refusal) => match refusal {
                CallerRefusal::NotRegistered { .. } => "flow_caller_not_registered",
                CallerRefusal::Ambiguous { .. } => "flow_caller_ambiguous",
                CallerRefusal::ResidenceNotLive { .. } => "flow_caller_residence_not_live",
                CallerRefusal::NotHead { .. } => "flow_caller_not_head",
                CallerRefusal::Unresolved { .. } => "flow_caller_unresolved",
            },
            Self::NoScope { .. } => "flow_caller_no_scope",
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::WorkerSession { session_id } => format!(
                "{FLOW_TOOL_NAME} is for heads: session {session_id} is a worker session"
            ),
            Self::Caller(refusal) => refusal.message(FLOW_TOOL_NAME),
            Self::NoScope {
                session_id,
                agent_id,
                detail,
            } => format!(
                "{FLOW_TOOL_NAME} needs a live session scope: agent {agent_id} in session {session_id} has none ({detail}); nothing was sent"
            ),
        }
    }
}

/// Core's scope records, as the relay reads them.
pub trait FlowScopeDirectory: Send + Sync {
    /// The live head scope of the agent living in `session_id`.
    fn resolve_head_scope(&self, session_id: &str) -> Result<HeadScope, FlowCallerRefusal>;
}

impl FlowScopeDirectory for AlfonsoCoreStore {
    fn resolve_head_scope(&self, session_id: &str) -> Result<HeadScope, FlowCallerRefusal> {
        let unresolved = |detail: String| {
            FlowCallerRefusal::Caller(CallerRefusal::Unresolved {
                session_id: session_id.to_string(),
                detail,
            })
        };
        // A worker session always has a task row bound to it; a head's never
        // does. Checked first so a worker is refused as a worker, whatever
        // the registry says about its session.
        match self.get_task_by_session(session_id) {
            Ok(None) => {}
            Ok(Some(_)) => {
                return Err(FlowCallerRefusal::WorkerSession {
                    session_id: session_id.to_string(),
                })
            }
            Err(error) => return Err(unresolved(error.to_string())),
        }
        let head =
            HeadDirectory::resolve_head(self, session_id).map_err(FlowCallerRefusal::Caller)?;
        let no_scope = |detail: &str| FlowCallerRefusal::NoScope {
            session_id: session_id.to_string(),
            agent_id: head.agent_id.clone(),
            detail: detail.to_string(),
        };
        let row = self
            .session_scope_for_agent(&head.agent_id)
            .map_err(|error| unresolved(error.to_string()))?
            .ok_or_else(|| no_scope("core has not registered one yet"))?;
        if row.removed_at.is_some() {
            return Err(no_scope("its scope has ended"));
        }
        if row.kind != SessionScopeKind::Head {
            return Err(no_scope("its scope is not a head scope"));
        }
        // The scope follows the agent's residence; until core reconciles a
        // move, the stored scope still names the previous session, and a
        // route under it would be stamped for that session.
        let expected = format!("{}:{session_id}", head.harness);
        if row.bound_session.as_deref() != Some(expected.as_str()) {
            return Err(no_scope("its scope is not yet bound to this session"));
        }
        Ok(HeadScope {
            agent_id: head.agent_id,
            session_id: head.session_id,
            harness: head.harness,
            attributes: crate::scope_record::scope_record(&row, prefrontal_core::MODULE_ID)
                .attributes,
            scope_ref: row.scope_ref,
            scope_epoch: row.scope_epoch,
        })
    }
}

/// How a call on a route to basal failed.
#[derive(Debug, Clone, PartialEq)]
pub enum FlowCallFailure {
    /// Basal answered with an Error frame: its refusal, relayed unchanged.
    Refused(ErrorBody),
    /// The transport proves that the request never left core.
    NotSent(String),
    /// The route or answer was lost after the request may have left core.
    RouteLost(String),
}

pub trait FlowRoute: Send + Sync {
    fn call(&self, body: Vec<u8>) -> BoxFuture<'_, Result<Vec<u8>, FlowCallFailure>>;
    fn close(&self) -> BoxFuture<'_, ()>;
}
