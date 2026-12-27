use cortexkit_role_llm_runner::{
    awaits::{AwaitParty, RunAwaits},
    run::RunReason,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::Path;

use super::{
    msg, now_ms, output_cut, run_state_has_ended, LlmRunnerConsumer, LlmRunnerConsumerError,
    LlmRunnerLineageRunState, LlmRunnerRunResult, LlmRunnerStatusSnapshot, OP_RUN_RESULT,
};

const ACCOUNT_LIMIT_WAKE_GRACE_MS: u64 = 10 * 60_000;
/// How long after its time a scheduled retry still counts as one.
pub const RETRY_GRACE_MS: u64 = 10 * 60_000;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmRunnerRunAwaits {
    pub party: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub since_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<u64>,
}

impl LlmRunnerRunAwaits {
    /// Interpret the fields already read by the lenient status decoder with
    /// the runner contract's open enums.
    pub fn contract_fields(&self) -> RunAwaits {
        let mut wait = RunAwaits::new(AwaitParty::from(self.party.clone()), self.since_ms);
        wait.reason = self.reason.clone().map(RunReason::from);
        wait.next_ms = self.next_ms;
        wait.deadline_ms = self.deadline_ms;
        wait
    }
}

/// A full `run.result` read, with `awaits` kept separately from
/// the established result projection.
#[derive(Debug, Clone, PartialEq)]
pub struct LlmRunnerRunResultWithAwaits {
    pub result: LlmRunnerRunResult,
    pub awaits: Option<LlmRunnerRunAwaits>,
}

pub(super) fn decode_run_result(
    answer: Value,
) -> Result<LlmRunnerRunResultWithAwaits, LlmRunnerConsumerError> {
    let finish_member = output_cut::result_finish_member(&answer);
    let awaits = answer
        .get("awaits")
        .and_then(|value| LlmRunnerRunAwaits::deserialize(value).ok());
    let mut result: LlmRunnerRunResult = serde_json::from_value(answer)
        .map_err(|error| msg(format!("{OP_RUN_RESULT}: unusable reply: {error}")))?;
    result.finish_member = finish_member;
    let mut state = Some(result.state);
    super::provider_message::scope_end_as_interruption(
        &mut state,
        &mut result.reason,
        &mut result.error,
    );
    result.state = state.unwrap_or(result.state);
    Ok(LlmRunnerRunResultWithAwaits { result, awaits })
}

impl LlmRunnerConsumer {
    /// Read the full result without discarding `awaits`. Short observations
    /// such as session heads must not stand in for this read.
    pub async fn run_result_with_awaits_in(
        &self,
        project_root: &Path,
        session: &str,
        run_id: &str,
        scope: Option<&subc_client_rs::ScopeSelector>,
    ) -> Result<LlmRunnerRunResultWithAwaits, LlmRunnerConsumerError> {
        let answer: Value = self
            .call_typed_in(
                project_root,
                session,
                scope,
                OP_RUN_RESULT,
                json!({ "run_id": run_id }),
            )
            .await?;
        decode_run_result(answer)
    }
}

impl LlmRunnerStatusSnapshot {
    /// When Broca will try the same paused run again, not when the provider's
    /// original quota window resets.
    pub fn account_limit_resume_ms(&self) -> Option<i64> {
        if !self.is_account_limit_pause() {
            return None;
        }
        let resume = self
            .runner_owned_awaits()
            .and_then(|awaits| awaits.next_ms)
            .or(self.resume_not_before_ms)?;
        Some(i64::try_from(resume).unwrap_or(i64::MAX))
    }

    fn account_limit_grace_until(&self) -> Option<u64> {
        self.account_limit_resume_ms().map(|wake| {
            u64::try_from(wake)
                .unwrap_or(0)
                .saturating_add(ACCOUNT_LIMIT_WAKE_GRACE_MS)
        })
    }

    pub fn account_limit_wait_at(&self, now: i64) -> bool {
        self.account_limit_grace_until()
            .is_some_and(|until| i128::from(now) < i128::from(until))
    }

    /// Runner-owned waits suppress host watchdogs until their deadline, if any.
    pub fn runner_wait(&self) -> bool {
        self.runner_wait_at(now_ms())
    }

    pub fn runner_wait_at(&self, now: i64) -> bool {
        // A terminal run cannot own a live provider call. Stale additive wait
        // metadata must not hide the authoritative end state from consumers.
        if run_state_has_ended(self.state) || self.state == Some(LlmRunnerLineageRunState::Idle) {
            return false;
        }
        if !self.held_calls.is_empty() {
            return true;
        }
        self.runner_wait_without_held_calls_at(now)
    }

    pub fn non_tool_runner_wait_at(&self, now: i64) -> bool {
        self.is_spend_limit_pause()
            || self.account_limit_wait_at(now)
            || (self.runner_wait_reason() != Some("tool_held")
                && self.runner_wait_without_held_calls_at(now))
    }

    /// Whether the status says when the runner's current wait is over: a deadline,
    /// the reset of an account limit or a scheduled retry. A retry time that
    /// passed counts a while longer, because a status may be some minutes old.
    pub fn runner_wait_end_known_at(&self, now: i64) -> bool {
        let before = |at: u64| i128::from(now) < i128::from(at);
        self.account_limit_wait_at(now)
            || self.runner_wait_deadline().is_some_and(before)
            || self
                .runner_owned_awaits()
                .and_then(|awaits| awaits.next_ms)
                .is_some_and(|at| before(at.saturating_add(RETRY_GRACE_MS)))
    }

    /// The runner's own word for why it waits.
    pub fn runner_wait_reason(&self) -> Option<&str> {
        if self.is_sleep_wait() {
            return Some(super::send_wait::AGENT_ASLEEP);
        }
        self.runner_owned_awaits()
            .and_then(|awaits| awaits.reason.as_deref())
            .or(self.reason.as_deref())
    }

    fn runner_wait_without_held_calls_at(&self, now: i64) -> bool {
        if self.is_sleep_wait() {
            return true;
        }
        // A deadline or reset is not proof of resumption: only the runner can clear these pauses.
        if self.is_spend_limit_pause() || self.is_spending_wait_pause() {
            return true;
        }
        let deadline = self.runner_wait_deadline();
        let before_deadline = |at| i128::from(now) < i128::from(at);
        if let Some(until) = self.account_limit_grace_until() {
            return before_deadline(until) && deadline.is_none_or(before_deadline);
        }
        if self.runner_owned_awaits().is_some() {
            return deadline.is_none_or(before_deadline);
        }
        self.account_limit_wait_at(now) || deadline.is_some_and(before_deadline)
    }

    fn runner_owned_awaits(&self) -> Option<&LlmRunnerRunAwaits> {
        self.awaits
            .as_ref()
            .filter(|awaits| awaits.party == "runner")
    }

    pub fn is_sleep_wait(&self) -> bool {
        !run_state_has_ended(self.state)
            && self.state != Some(LlmRunnerLineageRunState::Idle)
            && self.awaits.as_ref().is_some_and(|wait| {
                wait.party == "person"
                    && wait.reason.as_deref() == Some(super::send_wait::AGENT_ASLEEP)
            })
    }

    fn runner_wait_deadline(&self) -> Option<u64> {
        if let Some(deadline) = self
            .runner_owned_awaits()
            .and_then(|awaits| awaits.deadline_ms)
        {
            return Some(deadline);
        }
        let state = match self.state {
            Some(LlmRunnerLineageRunState::Active) => "active",
            Some(LlmRunnerLineageRunState::Paused) => "paused",
            _ => "",
        };
        let mut status = cortexkit_role_llm_runner::run::RunStatus::new(state);
        status.deadline_ms = self.deadline_ms;
        status.runner_wait_until()
    }

    /// Earliest reported wait boundary still ahead of the caller's clock.
    pub fn runner_wait_next_check_at(&self, now: i64) -> Option<i64> {
        [
            self.runner_owned_awaits().and_then(|awaits| awaits.next_ms),
            self.runner_wait_deadline(),
            self.account_limit_grace_until(),
        ]
        .into_iter()
        .flatten()
        .map(|at| i64::try_from(at).unwrap_or(i64::MAX))
        .chain(self.account_limit_resume_ms())
        .filter(|at| *at > now)
        .min()
    }

    /// Boundaries at which an orphan's liveness proof must be read again.
    /// Active runs and held provider calls need a status retry because their
    /// remote completion does not necessarily publish a local table change.
    pub fn orphan_live_run_hold(&self, now: i64) -> (bool, Option<i64>) {
        let active = self.state == Some(LlmRunnerLineageRunState::Active)
            && !self.error.as_ref().is_some_and(|error| !error.is_null());
        if !active && !self.runner_wait_at(now) {
            return (false, None);
        }
        let deadline = self.runner_wait_deadline();
        let account = self
            .account_limit_grace_until()
            .map(|at| i64::try_from(at).unwrap_or(i64::MAX));
        let retry = if active {
            Some(now.saturating_add(1_000))
        } else if !self.held_calls.is_empty()
            || self.is_spend_limit_pause()
            || self.is_spending_wait_pause()
        {
            Some(now.saturating_add(30_000))
        } else {
            None
        };
        let next_check = self
            .runner_owned_awaits()
            .filter(|_| deadline.is_none_or(|at| i128::from(now) < i128::from(at)))
            .and_then(|awaits| i64::try_from(awaits.next_ms?).ok());
        (
            true,
            deadline
                .and_then(|at| i64::try_from(at).ok())
                .into_iter()
                .chain(account)
                .chain(retry)
                .chain(next_check)
                .filter(|at| *at > now)
                .min(),
        )
    }
}
