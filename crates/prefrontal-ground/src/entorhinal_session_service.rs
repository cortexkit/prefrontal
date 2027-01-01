//! The operations core asks of the module that records where sessions live, and their replies.

use cortexkit_agent_identity::{
    AgentWhereParams, AgentWhereReply, Outcome, Presence, Request, WhereStatus,
};
use prefrontal_core_store::entorhinal_residence::LivenessResidence;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use subc_client_rs::CallError;
use subc_protocol::ErrorBody;

pub const WHERE: &str = "agent.where";

pub const WHERE_MANY: &str = "agent.where_many";

pub const END: &str = "agent.end_session";

/// The runner module hosting a session of `harness`, named in Entorhinal as
/// `runner` so a reader can fetch the session from that module. Only Broca's
/// own harness implies its runner. Every other harness can run on more than
/// one runner, so its registration takes the runner from the head's
/// runner-head binding, or at creation from the daemon catalog.
pub fn hosting_runner(harness: &str) -> Option<&'static str> {
    match harness {
        "broca" => Some("broca"),
        _ => None,
    }
}

/// `agent.end_session` params: `{harness, session, runner?}`.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct EndSession {
    pub harness: String,
    pub session: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub runner: Option<String>,
}

impl EndSession {
    pub fn placed(
        placement: &prefrontal_core::manager::substrate::WorkerPlacement,
        session: &str,
    ) -> Self {
        Self {
            harness: placement.harness.clone(),
            runner: Some(placement.module.clone()),
            session: session.into(),
        }
    }
    pub fn new(harness: &str, session: &str) -> Self {
        Self {
            harness: harness.into(),
            session: session.into(),
            runner: hosting_runner(harness).map(Into::into),
        }
    }

    pub fn params(&self) -> Value {
        serde_json::to_value(self).expect("end-session fields serialize")
    }
}

/// The settled answers shared by ordinary and runnerless-only ends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EndOutcome {
    /// `{found: true, ended_at_ms}`. A repeat answers the same first end time.
    Ended { ended_at_ms: i64 },
    /// `{found: false}`: Entorhinal has no binding for this session.
    NotFound,
    /// The binding is recorded under another runner, named in the refusal.
    RunnerMismatch { recorded_runner: Option<String> },
}

#[derive(Deserialize)]
struct EndReply {
    found: bool,
    #[serde(default)]
    ended_at_ms: Option<i64>,
}

pub async fn end_session(
    service: &dyn SessionService,
    request: &EndSession,
) -> Result<EndOutcome, ErrorBody> {
    end_session_with_params(service, request.params()).await
}

/// End only if Entorhinal still has no runner recorded for the binding.
/// `Ok(None)` means a runner holds it and the binding was left untouched.
pub async fn end_session_if_runnerless(
    service: &dyn SessionService,
    harness: &str,
    session: &str,
) -> Result<Option<EndOutcome>, ErrorBody> {
    let params = json!({"harness": harness, "session": session, "if_runnerless": true});
    match end_session_with_params(service, params).await {
        Err(error) if error.code == "runner_present" => Ok(None),
        outcome => outcome.map(Some),
    }
}

async fn end_session_with_params(
    service: &dyn SessionService,
    params: Value,
) -> Result<EndOutcome, ErrorBody> {
    let bytes = match service.call(END, params).await {
        Ok(bytes) => bytes,
        Err(error) if error.code == "runner_mismatch" => {
            let recorded_runner = error
                .detail
                .as_ref()
                .and_then(|detail| detail["runner"].as_str())
                .map(str::to_owned);
            return Ok(EndOutcome::RunnerMismatch { recorded_runner });
        }
        Err(error) => return Err(error),
    };
    let reply = serde_json::from_slice::<Envelope<EndReply>>(&bytes)
        .map_err(|e| ErrorBody::new("invalid_reply", e.to_string()))?
        .result;
    match (reply.found, reply.ended_at_ms) {
        (true, Some(ended_at_ms)) => Ok(EndOutcome::Ended { ended_at_ms }),
        (false, None) => Ok(EndOutcome::NotFound),
        _ => Err(ErrorBody::new(
            "invalid_reply",
            "Entorhinal end_session reply pairs found with a missing or unexpected end time",
        )),
    }
}

pub fn request_bytes(method: &str, params: Value) -> Vec<u8> {
    serde_json::to_vec(&json!({"method":method,"params":params})).expect("request serializes")
}

#[async_trait::async_trait]
pub trait SessionService: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody>;

    async fn runner_head(
        &self,
        _runner: &str,
        _harness: &str,
        _session: &str,
    ) -> Result<Value, ErrorBody> {
        Err(ErrorBody::new(
            "status_unreadable",
            "Runner head status unavailable",
        ))
    }

    /// Only `Ok(false)` is a confirmed absence; a failed read cannot clear a binding.
    async fn runner_head_held(
        &self,
        _runner: &str,
        _harness: &str,
        _session: &str,
    ) -> Result<bool, ErrorBody> {
        Err(ErrorBody::new(
            "status_unreadable",
            "Runner head status unavailable",
        ))
    }

    async fn end_session_advertised(&self) -> bool {
        false
    }

    async fn user_time_zone_advertised(&self) -> bool {
        false
    }

    /// A binding must not end while its source log can still change. Services
    /// without a readable Broca index fail closed and let the sync retry.
    async fn broca_session_finished(
        &self,
        _root: &str,
        _session: &str,
    ) -> Result<BrocaSessionEndState, ErrorBody> {
        Err(ErrorBody::new(
            "status_unreadable",
            "Broca status unavailable",
        ))
    }

    async fn worker_session_finished(
        &self,
        root: &str,
        request: &EndSession,
    ) -> Result<BrocaSessionEndState, ErrorBody> {
        if request.runner.as_deref() == Some("broca") && request.harness == "broca" {
            self.broca_session_finished(root, &request.session).await
        } else {
            Err(ErrorBody::new(
                "status_unreadable",
                "the worker session's status couldn't be read from its runner",
            ))
        }
    }

    /// Entorhinal 0.1.44 first accepts the open-only session list filter.
    /// An unreadable version is not permission to send the new request field.
    async fn open_sessions_advertised(&self) -> bool {
        false
    }

    /// Whether this Entorhinal accepts `network` on registrations and serves
    /// `agent.set_session_network`. A service that cannot read the daemon
    /// catalog answers false, so it sends nothing new.
    async fn network_advertised(&self) -> bool {
        false
    }

    async fn session_role_advertised(&self) -> bool {
        false
    }

    async fn registration_revision_advertised(&self) -> bool {
        false
    }

    /// Whether this Entorhinal serves `agent.set_data_refs`. A service that
    /// can't read the daemon catalog answers false, so nothing is sent.
    async fn data_refs_advertised(&self) -> bool {
        false
    }
}

pub fn call_error_variant(error: &CallError) -> &'static str {
    match error {
        CallError::DaemonTooOld { .. } => "CallError::DaemonTooOld",
        CallError::NotSent(_) => "CallError::NotSent",
        CallError::OutcomeUnknown(_) => "CallError::OutcomeUnknown",
        CallError::Module(_) => "CallError::Module",
        CallError::RouteDead(_) => "CallError::RouteDead",
        CallError::SubscriptionBackpressure(_) => "CallError::SubscriptionBackpressure",
        CallError::StaleRouteHandle(_) => "CallError::StaleRouteHandle",
        CallError::CapabilityUnprovided { .. } => "CallError::CapabilityUnprovided",
        CallError::CapabilityAmbiguous { .. } => "CallError::CapabilityAmbiguous",
        CallError::InvalidCapabilityIdentifier { .. } => "CallError::InvalidCapabilityIdentifier",
    }
}

/// A terminal last run also proves Broca has no queued send: the queue drains
/// immediately behind the running run. Active, paused, unknown and malformed
/// heads are not proof that the source log is frozen. An absent last run means
/// Broca has no run to wait for; failed index reads arrive as errors, not empty heads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BrocaSessionEndState {
    Finished,
    NoRun,
}

pub(crate) fn is_archived(status: &WhereStatus) -> bool {
    String::from(status.clone()) == "archived"
}

#[derive(Deserialize)]
pub struct Envelope<T> {
    pub result: T,
}

pub fn refused(agent_id: &str, method: &str, error: ErrorBody) -> ErrorBody {
    ErrorBody {
        code: "agent_claim_unavailable".into(),
        message: format!(
            "{method} for agent:{agent_id} failed: {}: {}",
            error.code, error.message
        ),
        detail: Some(
            json!({"agent_id":agent_id,"cause":error.code,"upstream_detail":error.detail}),
        ),
    }
}

pub(crate) async fn where_agent(
    service: &dyn SessionService,
    agent_id: &str,
) -> Result<AgentWhereReply, ErrorBody> {
    let request = Request::new(WHERE, AgentWhereParams::new(agent_id.to_owned()));
    let bytes = service
        .call(
            &request.method,
            serde_json::to_value(request.params).expect("agent.where params serialize"),
        )
        .await
        .map_err(|e| refused(agent_id, WHERE, e))?;
    let view = match serde_json::from_slice::<Outcome<AgentWhereReply>>(&bytes).map_err(|e| {
        refused(
            agent_id,
            WHERE,
            ErrorBody::new("invalid_reply", e.to_string()),
        )
    })? {
        Outcome::Success(reply) => reply.result,
        Outcome::Refusal(error) => {
            return Err(refused(
                agent_id,
                WHERE,
                ErrorBody {
                    code: String::from(error.code),
                    message: error.message,
                    detail: error.detail,
                },
            ));
        }
        _ => {
            return Err(refused(
                agent_id,
                WHERE,
                ErrorBody::new("invalid_reply", "unknown outcome"),
            ))
        }
    };
    // Epochs were unsigned in core's reader. A negative observation must not
    // become permission to flip a residence just because the shared type is signed.
    if view.epoch < 0 {
        return Err(refused(
            agent_id,
            WHERE,
            ErrorBody::new("invalid_reply", "negative claim epoch"),
        ));
    }
    Ok(view)
}

pub async fn check_not_moving(
    service: &dyn SessionService,
    agent_id: &str,
) -> Result<(), ErrorBody> {
    let view = where_agent(service, agent_id).await?;
    if let Presence::Present(moving) = view.moving {
        let side = String::from(moving.side);
        let step = String::from(moving.step);
        return Err(ErrorBody {
            code: "agent_moving".into(),
            message: format!("agent {agent_id} is moving: side={}, step={}", side, step),
            detail: Some(json!({"agent_id":agent_id,"moving":{
                "side":side,"step":step
            }})),
        });
    }
    if view.known && view.epoch > 0 && view.holder.is_none() && is_archived(&view.status) {
        return Err(archived_refusal());
    }
    Ok(())
}

pub async fn read_liveness_residence(
    service: &dyn SessionService,
    agent: &str,
) -> Result<LivenessResidence, ErrorBody> {
    let view = where_agent(service, agent).await?;
    if !view.known || view.stale {
        return Err(ErrorBody::new(
            "claim_unknown",
            "nobody confirms now where this Fonso lives",
        ));
    }
    if matches!(view.moving, Presence::Present(_)) {
        return Ok(LivenessResidence::Handover);
    }
    Ok(
        if matches!(view.status, WhereStatus::HeldHere)
            && view.epoch > 0
            && view
                .holder
                .as_ref()
                .is_some_and(|holder| !holder.is_empty())
        {
            LivenessResidence::Here
        } else {
            LivenessResidence::Away
        },
    )
}

pub fn archived_refusal() -> ErrorBody {
    ErrorBody::new(
        "agent_archived",
        "This Fonso is archived, so it runs on no computer. Restore it before starting its session.",
    )
}

pub async fn check_claim(service: &dyn SessionService, agent_id: &str) -> Result<(), ErrorBody> {
    let view = where_agent(service, agent_id).await?;
    if !view.known {
        return Err(refused(
            agent_id,
            WHERE,
            ErrorBody::new(
                "claim_unknown",
                "Entorhinal has not read a verified claim for this agent",
            ),
        ));
    }
    // Entorhinal distinguishes a verified absence from a claim it has never read.
    // Its last verified view remains usable offline: a failed refresh alone
    // must not revoke an already verified local claim.
    if view.known {
        if view.epoch > 0 && view.holder.is_none() && is_archived(&view.status) {
            return Err(archived_refusal());
        }
        match view.status {
            WhereStatus::Unclaimed if view.epoch == 0 && view.holder.is_none() => return Ok(()),
            WhereStatus::HeldHere
                if view.epoch >= 1 && view.holder.as_ref().is_some_and(|h| !h.is_empty()) =>
            {
                return Ok(())
            }
            WhereStatus::HeldElsewhere
                if view.epoch >= 1 && view.holder.as_ref().is_some_and(|h| !h.is_empty()) =>
            {
                return Err(ErrorBody {
                    code: "agent_held_elsewhere".into(),
                    message: format!("agent {agent_id} is held elsewhere at epoch {}", view.epoch),
                    detail: Some(json!({"holder":view.holder,"epoch":view.epoch})),
                });
            }
            _ => {}
        }
    }
    Err(refused(
        agent_id,
        WHERE,
        ErrorBody::new("invalid_reply", "unknown or inconsistent ownership verdict"),
    ))
}

#[cfg(any(test, feature = "test-support"))]
#[path = "entorhinal_session_service/hub_samples_tests.rs"]
pub mod hub_samples;
