use serde::{Deserialize, Serialize};

use super::evidence::turn_run;
use super::{
    CatalogBlock, CatalogCause, CatalogProof, CatalogSend, CatalogTrust, CatalogTrustCheck,
};
use crate::llm_runner_consumer::LlmRunnerSendReply;

const DELAYS_MS: [i64; 6] = [30_000, 60_000, 120_000, 240_000, 480_000, 900_000];

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CatalogHoldKind {
    Input,
    Continuation { stopped_run_id: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogHoldState {
    Waiting,
    Released,
    Episode,
}

/// Durable policy fields. The owning record carries the request and its
/// ordinal, and compares the hold ID, revision and state before persisting a
/// transition. An unresolved receipt never constructs a hold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogHold {
    pub id: String,
    pub(super) kind: CatalogHoldKind,
    pub(super) state: CatalogHoldState,
    pub(super) block: CatalogBlock,
    pub(super) active_send: Option<CatalogSend>,
    pub(super) withdrawn_id: Option<String>,
    /// The verified trust that last released this hold.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) released_id: Option<String>,
    pub(super) backoff_step: u8,
    pub(super) next_check_at_ms: Option<i64>,
    pub(super) immediate_check_used: bool,
    pub(super) waiting_since_ms: i64,
    pub(super) revision: u64,
}

impl CatalogHold {
    pub fn new(id: String, block: CatalogBlock, now_ms: i64) -> Self {
        let kind = kind_for(&block);
        let mut hold = Self {
            id,
            kind,
            state: CatalogHoldState::Waiting,
            block,
            active_send: None,
            withdrawn_id: None,
            released_id: None,
            backoff_step: 0,
            next_check_at_ms: None,
            immediate_check_used: false,
            waiting_since_ms: now_ms,
            revision: 0,
        };
        hold.wait(now_ms);
        hold
    }

    pub fn kind(&self) -> &CatalogHoldKind {
        &self.kind
    }
    pub fn state(&self) -> CatalogHoldState {
        self.state
    }
    pub fn block(&self) -> &CatalogBlock {
        &self.block
    }
    pub fn active_send(&self) -> Option<&CatalogSend> {
        self.active_send.as_ref()
    }
    pub fn withdrawn_id(&self) -> Option<&str> {
        self.withdrawn_id.as_deref()
    }
    pub fn backoff_step(&self) -> u8 {
        self.backoff_step
    }
    pub fn next_check_at_ms(&self) -> Option<i64> {
        self.next_check_at_ms
    }
    pub fn immediate_check_used(&self) -> bool {
        self.immediate_check_used
    }
    pub fn waiting_since_ms(&self) -> i64 {
        self.waiting_since_ms
    }
    pub fn revision(&self) -> u64 {
        self.revision
    }

    /// Bind one release to its recorded request in the claim transaction.
    pub fn bind_release_send(&mut self, send: CatalogSend) -> bool {
        if self.state != CatalogHoldState::Released
            || self.active_send.is_some()
            || self.block.send.session_id != send.session_id
            || send.send_id.is_empty()
            || self.block.proof.spends_send_id() && self.block.send.send_id == send.send_id
        {
            return false;
        }
        self.active_send = Some(send);
        self.bump();
        true
    }

    /// Unbind only when the owning claim is abandoned before dispatch.
    pub fn abandon_unsent_claim(&mut self, send: &CatalogSend) -> bool {
        if self.state != CatalogHoldState::Released || !self.is_active(send) {
            return false;
        }
        self.active_send = None;
        self.bump();
        true
    }

    /// Delivery as a turn preserves the episode on that run. A send delivered
    /// as a step, or a terminal `unknown` reply, does not carry an episode forward.
    pub fn record_delivered_turn(
        &mut self,
        status_for: &CatalogSend,
        reply: &LlmRunnerSendReply,
    ) -> bool {
        let Some(active) = self.active_send.as_mut() else {
            return false;
        };
        if self.state != CatalogHoldState::Released || !active.matches_reply(status_for, reply) {
            return false;
        }
        let Some(run_id) = turn_run(reply) else {
            return false;
        };
        if active.run_id.as_deref().is_some_and(|id| id != run_id) {
            return false;
        }
        active.run_id = Some(run_id.to_owned());
        if let Some(submission_id) = &reply.correlation.submission_id {
            active.submission_id = Some(submission_id.clone());
        }
        self.state = CatalogHoldState::Episode;
        self.bump();
        true
    }

    /// Record the original call's receipt while a refused same-ID repeat is
    /// waiting. The owner must still have the original attempt bound to the row;
    /// a waiting hold by itself is not evidence that an earlier call is open.
    pub fn record_delayed_original_turn(
        &mut self,
        unresolved_original: &CatalogSend,
        reply: &LlmRunnerSendReply,
    ) -> bool {
        if self.state != CatalogHoldState::Waiting
            || self.active_send.is_some()
            || !matches!(self.block.proof, CatalogProof::Direct { .. })
            || !self.block.send.is_same_send(unresolved_original)
            || !unresolved_original.matches_reply(unresolved_original, reply)
        {
            return false;
        }
        let Some(run_id) = turn_run(reply) else {
            return false;
        };
        if [
            self.block.send.run_id.as_deref(),
            unresolved_original.run_id.as_deref(),
        ]
        .into_iter()
        .flatten()
        .any(|id| id != run_id)
        {
            return false;
        }
        let mut active = unresolved_original.clone();
        active.run_id = Some(run_id.to_owned());
        active.submission_id = reply
            .correlation
            .submission_id
            .clone()
            .or(active.submission_id);
        self.active_send = Some(active);
        self.state = CatalogHoldState::Episode;
        self.next_check_at_ms = None;
        self.bump();
        true
    }

    /// Reblock only the bound successor, never an old callback or an unrelated
    /// attempt. If the run made progress, the caller provides a new hold ID.
    pub fn reblock(
        &mut self,
        mut block: CatalogBlock,
        new_episode_id: String,
        now_ms: i64,
    ) -> bool {
        if !self.is_active(&block.send) {
            return false;
        }
        match (&self.state, &block.proof) {
            (
                CatalogHoldState::Released,
                CatalogProof::Direct { .. } | CatalogProof::Queued { .. },
            ) => {
                // Refused continuations stay continuations of the original run.
                self.advance();
            }
            (
                CatalogHoldState::Released | CatalogHoldState::Episode,
                CatalogProof::StartedTurn { delivered_ref, .. },
            ) => {
                if self.state == CatalogHoldState::Episode
                    && self
                        .active_send
                        .as_ref()
                        .and_then(|active| active.run_id.as_deref())
                        != Some(delivered_ref)
                {
                    return false;
                }
                if block.completed_steps.is_some_and(|steps| steps > 0) {
                    *self = Self::new(new_episode_id, block, now_ms);
                    return true;
                }
                // The successor did start a turn. A continuation now belongs
                // to that run, not the run it was trying to resume.
                self.kind = kind_for(&block);
                self.advance();
            }
            _ => return false,
        }
        if block.send.run_id.is_none() {
            block.send.run_id = self
                .active_send
                .as_ref()
                .and_then(|send| send.run_id.clone());
        }
        self.block = block;
        self.active_send = None;
        self.state = CatalogHoldState::Waiting;
        self.wait(now_ms);
        self.bump();
        true
    }

    fn is_active(&self, send: &CatalogSend) -> bool {
        self.active_send
            .as_ref()
            .is_some_and(|active| active.is_same_send(send))
    }

    pub(super) fn apply_check(&mut self, check: &CatalogTrustCheck, text_ready: bool) -> bool {
        let Some(due) = self
            .next_check_at_ms
            .filter(|_| self.state == CatalogHoldState::Waiting)
        else {
            return false;
        };
        let scheduled = check.started_at_ms >= due;
        if !check.covers(self) {
            return false;
        }
        match &check.answer {
            CatalogTrust::Verified { id }
                if !id.is_empty()
                    && self.withdrawn_id.as_ref() != Some(id)
                    && (text_ready || self.kind == CatalogHoldKind::Input) =>
            {
                if self.released_id.as_ref() != Some(id) {
                    // The runner may learn of new trust a moment after core does
                    // and refuse once more. The long waits of the withdrawal
                    // before it say nothing about how soon that ends.
                    self.released_id = Some(id.clone());
                    self.backoff_step = 0;
                }
                self.release();
                return true;
            }
            // Nothing will ever say that the catalog is trusted again, so the
            // work goes back to its ordinary handling, which sends it once more.
            CatalogTrust::Absent if text_ready || self.kind == CatalogHoldKind::Input => {
                self.release();
                return true;
            }
            CatalogTrust::Withdrawn { id }
                if !id.is_empty() && self.withdrawn_id.as_ref() != Some(id) =>
            {
                self.withdrawn_id = Some(id.clone());
            }
            _ if !scheduled => return false,
            _ => {}
        }
        if scheduled {
            self.advance();
            self.schedule(check.finished_at_ms.max(check.started_at_ms));
        }
        self.bump();
        true
    }

    fn release(&mut self) {
        self.state = CatalogHoldState::Released;
        self.next_check_at_ms = None;
        self.bump();
    }

    fn wait(&mut self, now_ms: i64) {
        self.waiting_since_ms = now_ms;
        if !self.immediate_check_used && self.block.cause == CatalogCause::ModelListReplaced {
            self.immediate_check_used = true;
            self.next_check_at_ms = Some(now_ms);
        } else {
            self.schedule(now_ms);
        }
    }

    fn schedule(&mut self, now_ms: i64) {
        self.next_check_at_ms =
            Some(now_ms.saturating_add(DELAYS_MS[usize::from(self.backoff_step)]));
    }

    fn advance(&mut self) {
        self.backoff_step = self
            .backoff_step
            .saturating_add(1)
            .min(DELAYS_MS.len() as u8 - 1);
    }

    fn bump(&mut self) {
        self.revision = self.revision.saturating_add(1);
    }
}

fn kind_for(block: &CatalogBlock) -> CatalogHoldKind {
    match &block.proof {
        CatalogProof::StartedTurn { delivered_ref, .. } => CatalogHoldKind::Continuation {
            stopped_run_id: delivered_ref.clone(),
        },
        _ => CatalogHoldKind::Input,
    }
}
