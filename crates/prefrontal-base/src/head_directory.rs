//! Resolve a caller or delivery destination to a live head residence.

use prefrontal_core_store::agent_registry::{ResidenceHarness, ResolveSessionAgent};
use prefrontal_core_store::{residence_session_when_live, AlfonsoCoreStore};

/// A caller admitted as a head: the registered agent and the session it lives in.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeadCaller {
    pub agent_id: String,
    pub session_id: String,
    pub harness: String,
}

/// Why a session cannot be resolved as a live head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallerRefusal {
    /// No live registered agent resides in the session.
    NotRegistered { session_id: String },
    /// More than one live agent claims the session, so none is chosen.
    Ambiguous { session_id: String },
    /// The agent's residence is not live in this session (moving, or elsewhere).
    ResidenceNotLive {
        session_id: String,
        agent_id: String,
    },
    /// The session is a managed worker session, not a head.
    NotHead {
        session_id: String,
        agent_id: String,
    },
    /// The registry or task store could not be read; refused rather than guessed.
    Unresolved { session_id: String, detail: String },
}

impl CallerRefusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotRegistered { .. } => "browser_caller_not_registered",
            Self::Ambiguous { .. } => "browser_caller_ambiguous",
            Self::ResidenceNotLive { .. } => "browser_caller_residence_not_live",
            Self::NotHead { .. } => "browser_caller_not_head",
            Self::Unresolved { .. } => "browser_caller_unresolved",
        }
    }

    /// The refusal in words, naming the tool the caller called.
    pub fn message(&self, tool: &str) -> String {
        match self {
            Self::NotRegistered { session_id } => format!(
                "{tool} is for heads: session {session_id} is not the live residence of a registered agent"
            ),
            Self::Ambiguous { session_id } => format!(
                "{tool} is for heads: more than one registered agent claims session {session_id}"
            ),
            Self::ResidenceNotLive { session_id, agent_id } => format!(
                "{tool} is for heads: agent {agent_id} does not live in session {session_id} right now"
            ),
            Self::NotHead { session_id, agent_id } => format!(
                "{tool} is for heads: session {session_id} of agent {agent_id} is a worker session"
            ),
            Self::Unresolved { session_id, detail } => format!(
                "{tool} could not resolve the caller of session {session_id}: {detail}"
            ),
        }
    }
}

/// Resolves a session to the head that lives in it.
pub trait HeadDirectory: Send + Sync {
    fn resolve_head(&self, session_id: &str) -> Result<HeadCaller, CallerRefusal>;

    /// The agent's registry name, the name the person knows it by. `None` when
    /// it cannot be read.
    fn agent_name(&self, _agent_id: &str) -> Option<String> {
        None
    }
}

impl HeadDirectory for AlfonsoCoreStore {
    fn agent_name(&self, agent_id: &str) -> Option<String> {
        self.get_agent_row(agent_id)
            .ok()
            .flatten()
            .map(|row| row.name)
    }

    fn resolve_head(&self, session_id: &str) -> Result<HeadCaller, CallerRefusal> {
        let unresolved = |detail: String| CallerRefusal::Unresolved {
            session_id: session_id.to_string(),
            detail,
        };
        let agent_id = match self
            .resolve_live_agent_id_by_session_id(session_id)
            .map_err(|error| unresolved(error.to_string()))?
        {
            ResolveSessionAgent::Live(agent_id) => agent_id,
            ResolveSessionAgent::NotFound => {
                return Err(CallerRefusal::NotRegistered {
                    session_id: session_id.to_string(),
                })
            }
            ResolveSessionAgent::Ambiguous => {
                return Err(CallerRefusal::Ambiguous {
                    session_id: session_id.to_string(),
                })
            }
        };
        let row = self
            .get_agent_row(&agent_id)
            .map_err(|error| unresolved(error.to_string()))?
            .ok_or_else(|| CallerRefusal::NotRegistered {
                session_id: session_id.to_string(),
            })?;
        let residence = row
            .residence
            .as_ref()
            .filter(|residence| {
                // Admission is delivery: the residence must be Live and name
                // this session through the shared Live-required extractor, so
                // a blank stored session never matches (not even an empty
                // lookup) and a non-Live residence is not admitted.
                row.terminal.is_none()
                    && residence_session_when_live(residence).as_deref() == Some(session_id)
            })
            .ok_or_else(|| CallerRefusal::ResidenceNotLive {
                session_id: session_id.to_string(),
                agent_id: agent_id.clone(),
            })?;
        // A managed worker session always has a task row bound to it; a head's
        // session never does. Any row counts, terminal ones included.
        match self.has_task_session(session_id) {
            Ok(false) => {}
            Ok(true) => {
                return Err(CallerRefusal::NotHead {
                    session_id: session_id.to_string(),
                    agent_id,
                })
            }
            Err(error) => return Err(unresolved(error.to_string())),
        }
        Ok(HeadCaller {
            agent_id,
            session_id: session_id.to_string(),
            harness: harness_name(residence.harness).to_string(),
        })
    }
}

fn harness_name(harness: ResidenceHarness) -> &'static str {
    harness.as_str()
}
