//! Sending to a Broca head with a plan: the library a Broca head driver
//! calls. Core has no Broca head driver yet (Broca residences are not
//! delivered to), so nothing in production calls this; it fixes the rules
//! that driver must follow, and its tests hold them:
//!
//! - every send goes under the head's scope, after that scope's sync
//!   completed (the port's `scope_ready`);
//! - an episode's first send carries the plan, and no later send does;
//! - the plan model rule is checked before every send of the episode: the
//!   head persona item's `params.model` names the model the send carries.
//!   A mismatch is a bug, and nothing is sent;
//! - a send with a different model starts a new episode with a new plan,
//!   never the new model under the old plan;
//! - `plan_stale` re-preflights once and retries; a second one fails by name;
//! - the baseline comes from the admission reply, or from `session.baseline`
//!   when the reply carried none;
//! - the resend after an auth pause repeats the episode's first send byte for
//!   byte.

use std::sync::Mutex;

use async_trait::async_trait;
use serde_json::{json, Value};

use super::admission::{
    attach_plan, baseline_from_baseline_reply, baseline_from_send_reply, check_send,
    BaselineAnswer, PLAN_MODEL_MISMATCH, PLAN_STALE, PLAN_STALE_AFTER_RETRY,
};
use super::plan::{FetchPlan, PlanModel};
use crate::forwarding_provider::system_text::check_plan_model;

/// A refusal or failure from the runner or the transport.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendFailure {
    pub code: String,
    pub message: String,
}

/// What a head send needs from the outside world.
#[async_trait]
pub trait HeadSendPort: Send + Sync {
    /// Wait until the head's scope is synced to the daemon; refuse by name
    /// when it is not within the bound.
    async fn scope_ready(&self) -> Result<(), SendFailure>;
    /// Build the episode's plan for `model`. `refresh` skips cached
    /// manifests, as after a `plan_stale`.
    async fn build_plan(&self, model: &PlanModel, refresh: bool) -> Result<FetchPlan, SendFailure>;
    /// Send one `session.send` request on the head's scoped route for
    /// `episode`, returning the reply.
    async fn send(&self, episode: u64, request: Value) -> Result<Value, SendFailure>;
    /// Read `session.baseline` for `episode`.
    async fn baseline(&self, episode: u64) -> Result<Value, SendFailure>;
}

#[cfg(any(test, feature = "test-support"))]
#[async_trait]
impl<T: HeadSendPort> HeadSendPort for std::sync::Arc<T> {
    async fn scope_ready(&self) -> Result<(), SendFailure> {
        self.as_ref().scope_ready().await
    }
    async fn build_plan(&self, model: &PlanModel, refresh: bool) -> Result<FetchPlan, SendFailure> {
        self.as_ref().build_plan(model, refresh).await
    }
    async fn send(&self, episode: u64, request: Value) -> Result<Value, SendFailure> {
        self.as_ref().send(episode, request).await
    }
    async fn baseline(&self, episode: u64) -> Result<Value, SendFailure> {
        self.as_ref().baseline(episode).await
    }
}

/// One episode: the model and plan it froze, its first send and baseline.
#[derive(Debug, Clone, PartialEq)]
pub struct HeadEpisode {
    pub episode: u64,
    pub model: PlanModel,
    pub plan: FetchPlan,
    /// The first send exactly as it went out, once it was sent.
    pub first_send: Option<Value>,
    pub baseline: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HeadSendError {
    /// The scope was not synced, or another failure before anything left.
    NotSent(SendFailure),
    /// The send's model and the plan's disagree. Core's bug: nothing left.
    PlanModelMismatch(String),
    /// The runner refused the plan as stale twice.
    PlanStaleAfterRetry(SendFailure),
    /// The runner refused the send.
    Refused(SendFailure),
}

impl HeadSendError {
    pub fn code(&self) -> &str {
        match self {
            Self::NotSent(failure) | Self::Refused(failure) => &failure.code,
            Self::PlanModelMismatch(_) => PLAN_MODEL_MISMATCH,
            Self::PlanStaleAfterRetry(_) => PLAN_STALE_AFTER_RETRY,
        }
    }
}

/// Sends to one Broca head, episode by episode.
pub struct HeadSender<P> {
    port: P,
    episode: Mutex<Option<HeadEpisode>>,
    next_episode: Mutex<u64>,
}

impl<P: HeadSendPort> HeadSender<P> {
    pub fn new(port: P) -> Self {
        Self {
            port,
            episode: Mutex::new(None),
            next_episode: Mutex::new(1),
        }
    }

    pub fn port(&self) -> &P {
        &self.port
    }

    pub fn episode(&self) -> Option<HeadEpisode> {
        self.episode.lock().expect("head episode poisoned").clone()
    }

    async fn new_episode(&self, model: &PlanModel) -> Result<HeadEpisode, HeadSendError> {
        let plan = self
            .port
            .build_plan(model, false)
            .await
            .map_err(HeadSendError::NotSent)?;
        let episode = {
            let mut next = self
                .next_episode
                .lock()
                .expect("head episode counter poisoned");
            let episode = *next;
            *next += 1;
            episode
        };
        Ok(HeadEpisode {
            episode,
            model: model.clone(),
            plan,
            first_send: None,
            baseline: None,
        })
    }

    async fn read_baseline(&self, episode: u64) -> Option<Value> {
        let reply = self.port.baseline(episode).await.ok()?;
        match baseline_from_baseline_reply(&reply) {
            Ok(BaselineAnswer::Ready(baseline)) => Some(baseline),
            _ => None,
        }
    }

    /// Send `prompt` with `model` under `send_id`.
    pub async fn send(
        &self,
        send_id: &str,
        prompt: &str,
        model: &PlanModel,
    ) -> Result<Value, HeadSendError> {
        self.port
            .scope_ready()
            .await
            .map_err(HeadSendError::NotSent)?;
        let current = self.episode();
        let mut episode = match current {
            Some(episode) if &episode.model == model => episode,
            // No episode yet, or the model changed: a new episode, a new plan.
            _ => self.new_episode(model).await?,
        };
        let base = json!({"prompt": prompt, "send_id": send_id, "model": model.send_value()});
        // The rule holds for every send of the episode, the ones without a
        // plan on them included.
        check_plan_model(&episode.plan.value, &base["model"])
            .map_err(|mismatch| HeadSendError::PlanModelMismatch(format!("{mismatch:?}")))?;

        if episode.first_send.is_some() {
            let reply = self
                .port
                .send(episode.episode, base)
                .await
                .map_err(HeadSendError::Refused)?;
            *self.episode.lock().expect("head episode poisoned") = Some(episode);
            return Ok(reply);
        }

        let mut retried = false;
        loop {
            let mut request = base.clone();
            attach_plan(&mut request, &episode.plan.value)
                .map_err(|mismatch| HeadSendError::PlanModelMismatch(format!("{mismatch:?}")))?;
            match self.port.send(episode.episode, request.clone()).await {
                Ok(reply) => {
                    episode.first_send = Some(request);
                    episode.baseline = match baseline_from_send_reply(&reply) {
                        Some(baseline) => Some(baseline),
                        None => self.read_baseline(episode.episode).await,
                    };
                    *self.episode.lock().expect("head episode poisoned") = Some(episode);
                    return Ok(reply);
                }
                Err(failure) if failure.code == PLAN_STALE && !retried => {
                    retried = true;
                    episode.plan = self
                        .port
                        .build_plan(model, true)
                        .await
                        .map_err(HeadSendError::NotSent)?;
                }
                Err(failure) if failure.code == PLAN_STALE => {
                    return Err(HeadSendError::PlanStaleAfterRetry(failure))
                }
                Err(failure) => return Err(HeadSendError::Refused(failure)),
            }
        }
    }

    /// Repeat the episode's first send byte for byte, as after an auth pause.
    pub async fn resend_first(&self) -> Result<Value, HeadSendError> {
        let episode = self.episode().ok_or_else(|| {
            HeadSendError::NotSent(SendFailure {
                code: "no_episode".into(),
                message: "the head has sent nothing to repeat".into(),
            })
        })?;
        let request = episode.first_send.clone().ok_or_else(|| {
            HeadSendError::NotSent(SendFailure {
                code: "no_first_send".into(),
                message: "the episode's first send never left".into(),
            })
        })?;
        check_send(&request)
            .map_err(|mismatch| HeadSendError::PlanModelMismatch(format!("{mismatch:?}")))?;
        self.port
            .scope_ready()
            .await
            .map_err(HeadSendError::NotSent)?;
        self.port
            .send(episode.episode, request)
            .await
            .map_err(HeadSendError::Refused)
    }
}
