//! Closed routing and capability discovery for the canonical harness controls.
//!
//! The table lists the execution routes already implemented by the OpenCode host bridge
//! and Broca consumer. Capability reports are derived from those routes so an emulated
//! implementation cannot claim native support independently.

use prefrontal_core::consult::store::ConsultStore;
use prefrontal_core::harness::{
    CapabilityReport, ControlCapabilities, ControlSupport, ControlVerb, EmulationStrategy,
};
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;

use subc_protocol::manifest::{ManagementOperation, ManagementOperationKind};

pub const OP_CAPABILITIES: &str = "harness.capabilities";
pub const OP_SUBSCRIBE: &str = "session.subscribe";
pub const OPERATIONS: [(&str, ManagementOperationKind); 2] = [
    (OP_CAPABILITIES, ManagementOperationKind::Query),
    (OP_SUBSCRIBE, ManagementOperationKind::Query),
];

/// Harness spellings follow the worker-substrate vocabulary stored by the manager.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HarnessKind {
    Opencode,
    Broca,
    Runner,
    Pi,
}

impl HarnessKind {
    pub const ALL: [Self; 3] = [Self::Opencode, Self::Broca, Self::Pi];
}

/// Existing OpenCode host-effect kinds used by canonical controls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostEffect {
    AbortSession,
    /// OpenCode prompt bodies carry provider/model and implement native prompt
    /// and active-turn append semantics.
    PromptSession,
}

impl HostEffect {
    pub const fn effect_type(self) -> &'static str {
        match self {
            Self::AbortSession => "abort_session",
            Self::PromptSession => "prompt_session",
        }
    }
}

/// Existing Broca operations reached by canonical controls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunnerOperation {
    /// The abort effect retracts queued submissions before canceling active
    /// runs, and treats already-settled responses as idempotent no-ops.
    AbortSessionIdempotent,
    SessionSend,
}

impl RunnerOperation {
    pub const fn effect_type(self) -> &'static str {
        match self {
            Self::AbortSessionIdempotent => "abort_session",
            Self::SessionSend => "prompt_session",
        }
    }

    pub const fn wire_ops(self) -> &'static [&'static str] {
        match self {
            Self::AbortSessionIdempotent => &["session.retract", "run.cancel"],
            Self::SessionSend => &["session.send"],
        }
    }
}

/// The one execution route selected for a harness/control pair.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlRoute {
    HostEffect(HostEffect),
    RunnerOp(RunnerOperation),
    /// The Pi adapter handles the original `ControlVerb` directly, without
    /// translating it into a `HostEffect` or `RunnerOperation`.
    PiNative(ControlVerb),
    EmulatedSteer {
        default: EmulationStrategy,
    },
    EmulatedEnqueue {
        strategy: &'static str,
    },
    Unsupported,
}

/// Every supported control is listed so tests can verify the complete set. The
/// exhaustive [`route`] match separately forces newly added verbs to be assigned
/// an execution route.
pub const CONTROL_VERBS: [ControlVerb; 5] = [
    ControlVerb::Abort,
    ControlVerb::ModelSwitch,
    ControlVerb::Enqueue,
    ControlVerb::Steer,
    ControlVerb::Prompt,
];

/// Return the single execution seam for one harness/control pair.
pub const fn route(harness: HarnessKind, control: ControlVerb) -> ControlRoute {
    match (harness, control) {
        (HarnessKind::Opencode, ControlVerb::Abort) => {
            ControlRoute::HostEffect(HostEffect::AbortSession)
        }
        (HarnessKind::Opencode, ControlVerb::ModelSwitch) => {
            ControlRoute::HostEffect(HostEffect::PromptSession)
        }
        (HarnessKind::Opencode, ControlVerb::Enqueue) => ControlRoute::EmulatedEnqueue {
            strategy: "turn_end_trigger",
        },
        (HarnessKind::Opencode, ControlVerb::Steer) => {
            ControlRoute::HostEffect(HostEffect::PromptSession)
        }
        (HarnessKind::Opencode, ControlVerb::Prompt) => {
            ControlRoute::HostEffect(HostEffect::PromptSession)
        }
        (HarnessKind::Broca | HarnessKind::Runner, ControlVerb::Abort) => {
            ControlRoute::RunnerOp(RunnerOperation::AbortSessionIdempotent)
        }
        (HarnessKind::Broca | HarnessKind::Runner, ControlVerb::ModelSwitch) => {
            ControlRoute::RunnerOp(RunnerOperation::SessionSend)
        }
        (HarnessKind::Broca | HarnessKind::Runner, ControlVerb::Enqueue) => {
            ControlRoute::RunnerOp(RunnerOperation::SessionSend)
        }
        (HarnessKind::Broca | HarnessKind::Runner, ControlVerb::Steer) => {
            ControlRoute::EmulatedSteer {
                default: EmulationStrategy::EnqueueNextTurn,
            }
        }
        (HarnessKind::Broca | HarnessKind::Runner, ControlVerb::Prompt) => {
            ControlRoute::RunnerOp(RunnerOperation::SessionSend)
        }
        (HarnessKind::Pi, ControlVerb::Abort)
        | (HarnessKind::Pi, ControlVerb::ModelSwitch)
        | (HarnessKind::Pi, ControlVerb::Prompt)
        | (HarnessKind::Pi, ControlVerb::Enqueue)
        | (HarnessKind::Pi, ControlVerb::Steer) => ControlRoute::PiNative(control),
    }
}

fn support_for_route(route: ControlRoute) -> ControlSupport {
    match route {
        ControlRoute::HostEffect(_) | ControlRoute::RunnerOp(_) | ControlRoute::PiNative(_) => {
            ControlSupport::Native
        }
        ControlRoute::EmulatedSteer { default } => ControlSupport::Emulated { strategy: default },
        ControlRoute::EmulatedEnqueue { .. } => ControlSupport::Emulated {
            // The capability schema describes all enqueue emulation as next-turn
            // delivery; each route chooses its own mechanism for holding the message.
            strategy: EmulationStrategy::EnqueueNextTurn,
        },
        ControlRoute::Unsupported => ControlSupport::Unsupported,
    }
}

/// Build each capability from the table so support is advertised only when
/// the harness has a corresponding execution route.
pub fn control_capabilities(harness: HarnessKind) -> ControlCapabilities {
    ControlCapabilities {
        abort: support_for_route(route(harness, ControlVerb::Abort)),
        model_switch: support_for_route(route(harness, ControlVerb::ModelSwitch)),
        enqueue: support_for_route(route(harness, ControlVerb::Enqueue)),
        steer: support_for_route(route(harness, ControlVerb::Steer)),
        prompt: support_for_route(route(harness, ControlVerb::Prompt)),
    }
}

pub fn capability_report(session_id: impl Into<String>, harness: HarnessKind) -> CapabilityReport {
    CapabilityReport {
        session_id: session_id.into(),
        controls: control_capabilities(harness),
        part_delta: ControlSupport::Unsupported,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HarnessControlError {
    pub code: &'static str,
    pub message: String,
}

impl HarnessControlError {
    fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

pub fn operations() -> Vec<ManagementOperation> {
    OPERATIONS
        .iter()
        .map(|(name, kind)| ManagementOperation {
            name: (*name).to_owned(),
            kind: kind.clone(),
            // subc-protocol 0.12.x: optional operator-facing description; None until
            // somebody writes real ones: no description is better than a made-up one.
            description: None,
        })
        .collect()
}

pub fn handles(method: &str) -> bool {
    method == OP_CAPABILITIES
}

pub fn session_id(params: &Value) -> Result<&str, HarnessControlError> {
    params
        .get("session_id")
        .and_then(Value::as_str)
        .filter(|session_id| !session_id.is_empty())
        .ok_or_else(|| {
            HarnessControlError::new(
                "invalid_request",
                "harness.capabilities requires non-empty string 'session_id'",
            )
        })
}

fn resolve_harness_kind(
    store: &AlfonsoCoreStore,
    session_id: &str,
) -> Result<HarnessKind, HarnessControlError> {
    let lookup_session = crate::runner_bind_identity::unwrap_broca_session(session_id);
    let task = match store
        .get_task_by_session(lookup_session)
        .map_err(|error| HarnessControlError::new("store_error", error.to_string()))?
    {
        Some(task) => Some(task),
        None if lookup_session != session_id => store
            .get_task_by_session(session_id)
            .map_err(|error| HarnessControlError::new("store_error", error.to_string()))?,
        None => None,
    };
    if let Some(task) = task {
        return match task.substrate.as_deref() {
            None | Some("broca" | "thalamus-opencode") => {
                Ok(runner_controls(&task.worker_placement()))
            }
            Some("opencode") => Ok(HarnessKind::Opencode),
            Some("pi") => Err(HarnessControlError::new(
                "substrate_unsupported",
                "Pi worker hosts are retired; routing picks each worker's runner.",
            )),
            Some(_) => Err(HarnessControlError::new(
                "harness_unknown",
                format!("session '{session_id}' does not have a classifiable harness record"),
            )),
        };
    }

    let runner_attempt = match store
        .get_llm_attempt_by_session(lookup_session)
        .map_err(|error| HarnessControlError::new("store_error", error.to_string()))?
    {
        Some(attempt) => Some(attempt),
        None if lookup_session != session_id => store
            .get_llm_attempt_by_session(session_id)
            .map_err(|error| HarnessControlError::new("store_error", error.to_string()))?,
        None => None,
    };
    if runner_attempt.is_some() {
        let placement = store
            .transient_worker_placement(lookup_session)
            .map_err(|error| HarnessControlError::new("store_error", error.to_string()))?
            .unwrap_or_default();
        return Ok(runner_controls(&placement));
    }

    let runner_oneshot = match store
        .observe_run("oneshot", lookup_session)
        .map_err(|error| HarnessControlError::new("store_error", error.to_string()))?
    {
        Some(run) => Some(run),
        None if lookup_session != session_id => store
            .observe_run("oneshot", session_id)
            .map_err(|error| HarnessControlError::new("store_error", error.to_string()))?,
        None => None,
    };
    if runner_oneshot.is_some() {
        return Ok(HarnessKind::Broca);
    }

    let is_opencode_session = store
        .list_primary_session_evidence()
        .map_err(|error| HarnessControlError::new("store_error", error.to_string()))?
        .iter()
        .any(|candidate| {
            candidate.session_id == lookup_session || candidate.session_id == session_id
        });
    if is_opencode_session {
        return Ok(HarnessKind::Opencode);
    }

    Err(HarnessControlError::new(
        "harness_unknown",
        format!("session '{session_id}' does not have a classifiable harness record"),
    ))
}

fn runner_controls(
    placement: &prefrontal_core::manager::substrate::WorkerPlacement,
) -> HarnessKind {
    if placement.module == "broca" {
        HarnessKind::Broca
    } else {
        HarnessKind::Runner
    }
}

/// Report the controls supported by the session's stored runner or harness.
pub fn dispatch(
    method: &str,
    params: Value,
    store: &AlfonsoCoreStore,
) -> Result<Value, HarnessControlError> {
    if method != OP_CAPABILITIES {
        return Err(HarnessControlError::new(
            "unknown_method",
            format!("unknown method '{method}'"),
        ));
    }
    let session_id = session_id(&params)?;
    let harness = resolve_harness_kind(store, session_id)?;
    serde_json::to_value(capability_report(session_id, harness))
        .map_err(|error| HarnessControlError::new("encode_failed", error.to_string()))
}
