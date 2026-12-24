//! Dispatch-unit pin keys.
//!
//! Pin keys are per dispatch unit and no new wire correlation member is introduced:
//! - Campaign: campaign id (persisted)
//! - Spawn: OpenCode spawn session_id from shipped correlation, with turn_id
//!   strictly excluded from both the pin key and the served-material short-circuit
//! - Call: caller-supplied call id (caller-held)
//! - Lane: sidekick background task id (bg_*), resolved once at launch in module
//!   and carried on task row (caller-held under background task id)

use crate::persona::role::inventory::DispatchUnit;
use crate::persona::wire::PersonaCorrelation;

/// The four dispatch unit pin keys.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum RolePinKey {
    Campaign(String),
    Spawn(String),
    Call(String),
    Lane(String),
}

impl RolePinKey {
    pub fn dispatch_unit(&self) -> DispatchUnit {
        match self {
            Self::Campaign(_) => DispatchUnit::Campaign,
            Self::Spawn(_) => DispatchUnit::Spawn,
            Self::Call(_) => DispatchUnit::Call,
            Self::Lane(_) => DispatchUnit::Spawn,
        }
    }

    pub fn as_key_str(&self) -> String {
        match self {
            Self::Campaign(id) => format!("campaign:{id}"),
            Self::Spawn(id) => format!("session:{id}"),
            Self::Call(id) => format!("call:{id}"),
            Self::Lane(id) => format!("lane:{id}"),
        }
    }

    /// Derive pin key from wire correlation.
    ///
    /// CRITICAL: `turn_id` is strictly excluded from both the pin key and the
    /// served-material short-circuit! Only `session_id` identifies the unit.
    pub fn from_correlation(correlation: &PersonaCorrelation) -> Self {
        match correlation {
            PersonaCorrelation::Session { session_id, .. } => Self::Spawn(session_id.clone()),
            PersonaCorrelation::Invocation { invocation_id } => {
                if invocation_id.starts_with("bg_") {
                    Self::Lane(invocation_id.clone())
                } else if let Some(stripped) = invocation_id.strip_prefix("lane:") {
                    Self::Lane(stripped.to_string())
                } else if let Some(stripped) = invocation_id.strip_prefix("call:") {
                    Self::Call(stripped.to_string())
                } else if invocation_id.starts_with("call_") {
                    Self::Call(invocation_id.clone())
                } else if let Some(stripped) = invocation_id.strip_prefix("campaign:") {
                    Self::Campaign(stripped.to_string())
                } else if invocation_id.starts_with("ct_") {
                    Self::Campaign(invocation_id.clone())
                } else {
                    Self::Spawn(invocation_id.clone())
                }
            }
        }
    }
}
