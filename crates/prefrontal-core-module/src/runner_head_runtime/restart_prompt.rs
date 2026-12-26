//! Lets a head go on after a restart cut its turn off.
//!
//! A runner ends a turn for good when a restart catches a tool call whose result
//! nobody recorded, because it does not repeat such a call. Nothing would wake the
//! head then, so core sends it one prompt. The store decides when the prompt is
//! due whether something else already starts the head's next turn.

use super::RunnerHeadSubscription;
use crate::llm_runner_consumer::{LlmRunnerLineageRunState, LlmRunnerRunResult};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use cortexkit_role_llm_runner::{
    read::HeadMeta,
    run::{interrupt_reasons, states},
};
use prefrontal_core_store::{
    inbox::{
        restart_cut::{key, FAMILY, MAX_AGE_MS, PROMPT_LIMIT},
        InboxContext, InboxTarget,
    },
    runner_head::{RunnerHeadObservation, RunnerHeadRestartCut},
};
use serde_json::{json, Value};

/// The head reads this as its next turn.
const PROMPT: &str = "Your last turn was cut off by a restart. If a tool call was running, it may still have taken effect: check before you repeat it. Then go on with what you were doing.";

/// Leaves a runner that is coming back time to report what it still holds.
const PROMPT_DELAY_MS: i64 = 10_000;

/// Why a runner or its harness host going away ended a turn. A stop by a person
/// or an agent ends as `cancelled`, or as `interrupted` with a reason not listed
/// here. The recovery of background workers matches only the first four, which are
/// the ones the runner contract (`cortexkit-role-llm-runner`) defines, and
/// only from a runner that declares them, so its list cannot serve heads.
const RESTART_REASONS: [&str; 8] = [
    interrupt_reasons::RUNNER_SHUTDOWN,
    interrupt_reasons::RUNNER_CRASH,
    interrupt_reasons::HOST_EXITED,
    interrupt_reasons::HOST_INTERRUPTED,
    "host_gone_at_start",
    "outcome_unknown",
    // The runner paused the turn for a restart and came back too late to resume it.
    "restart_resume_expired",
    // The runner restarted several times within one step and stopped resuming it.
    // `PROMPT_LIMIT` keeps a turn that brings the runner down from starting forever.
    "restart_loop",
];

/// The error a person sees once core stops prompting the head.
const CUT_TURN_ERROR: &str = "a restart cut the turn off";

pub(super) struct RestartCut {
    run: String,
    reason: &'static str,
    /// The session's last activity, or `None` when the runner did not say.
    active_at_ms: Option<i64>,
}

/// Runners name the cause of an interrupted run in `reason`. A provider code on
/// the run's error is read as well, for a runner that reports it there.
fn restart_reason(reason: Option<&str>, error: Option<&Value>) -> Option<&'static str> {
    let code = error.and_then(|error| error["provider_code"].as_str());
    RESTART_REASONS
        .into_iter()
        .find(|known| reason == Some(known) || code == Some(known))
}

/// The cut turn a head read reports, if `run` is the head's last one and a
/// restart ended it.
pub(super) fn cut_in_head(head: &HeadMeta, run: &str) -> Option<RestartCut> {
    let last = head
        .last_run_state
        .as_ref()
        .filter(|last| last.run_id == run && last.state == states::INTERRUPTED)?;
    let error = head
        .last_run_error
        .as_ref()
        .and_then(|error| serde_json::to_value(error).ok());
    Some(RestartCut {
        run: run.to_owned(),
        reason: restart_reason(last.reason.as_deref(), error.as_ref())?,
        active_at_ms: head.updated_at.and_then(|at| i64::try_from(at).ok()),
    })
}

impl RunnerHeadSubscription {
    /// The head started another turn, so a prompt still waiting for an earlier
    /// one has nothing left to do.
    pub(super) fn retire_restart_prompt(
        &self,
        reading: &mut RunnerHeadObservation,
        started_run: &str,
    ) -> Result<(), String> {
        let Some(cuts) = &mut reading.restart_cuts else {
            return Ok(());
        };
        if let Some(cut) = cuts.prompted.last().filter(|cut| cut.run_id != started_run) {
            let unread = self
                .store
                .inbox_withdraw_restart_prompt(
                    &self.binding.agent_id,
                    &self.binding.native_session,
                    &cut.run_id,
                    crate::clock::now_ms(),
                )
                .map_err(|error| error.to_string())?;
            if unread {
                cuts.prompted.pop();
            }
        }
        Ok(())
    }

    /// A completed turn shows that the head gets through its work, so the
    /// prompts it had before no longer count.
    pub(super) fn restart_cut_streak_ended(&self, reading: &mut RunnerHeadObservation, run: &str) {
        let latest = reading.latest_started_run.as_deref();
        if let Some(cuts) = &mut reading.restart_cuts {
            // A late report of an older turn must not drop the prompt that
            // waits for the head's last one.
            if latest == Some(run) || latest != cuts.last_run.as_deref() {
                cuts.prompted.clear();
            }
        }
    }

    pub(super) async fn stream_turn_end_after_restart(
        &self,
        reading: &mut RunnerHeadObservation,
        result: &LlmRunnerRunResult,
        now: i64,
    ) -> Result<(), String> {
        match result.state {
            LlmRunnerLineageRunState::Completed => {
                self.restart_cut_streak_ended(reading, &result.run_id);
            }
            LlmRunnerLineageRunState::Interrupted
                if restart_reason(result.reason.as_deref(), result.error.as_ref()).is_some() =>
            {
                // A stream can replay old turns and does not date them. The head
                // says whether this is still its last turn, and how old it is.
                let head = self.port.head().await?.meta;
                if let Some(mut cut) = cut_in_head(&head, &result.run_id) {
                    // `run.result` is the fuller record of the two.
                    cut.reason = restart_reason(result.reason.as_deref(), result.error.as_ref())
                        .unwrap_or(cut.reason);
                    self.restart_cut_ended(reading, cut, now)?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Send the head its prompt for `cut`, once. The stream and a head read can
    /// both report the same turn, and either can report it again.
    pub(super) fn restart_cut_ended(
        &self,
        reading: &mut RunnerHeadObservation,
        cut: RestartCut,
        now: i64,
    ) -> Result<(), String> {
        if self.is_window_canary()?
            || reading
                .latest_started_run
                .as_deref()
                .is_some_and(|started| started != cut.run)
        {
            return Ok(());
        }
        let cuts = reading.restart_cuts.get_or_insert_default();
        if cuts.last_run.as_deref() != Some(&cut.run) {
            let since = self
                .store
                .restart_prompts_since_ms()
                .map_err(|error| error.to_string())?;
            let Some(active_at_ms) = cut
                .active_at_ms
                .filter(|at| *at >= since && now.saturating_sub(*at) <= MAX_AGE_MS)
            else {
                cuts.last_run = Some(cut.run);
                return Ok(());
            };
            if cuts.prompted.len() >= PROMPT_LIMIT {
                // The prompts did not help, so the person has to hear about it.
                // The alert opens at the third failed turn in a row, and after
                // this one no further turn starts: count the prompted ones too.
                for earlier in &cuts.prompted {
                    self.count_cut_turn(
                        &earlier.run_id,
                        &earlier.reason,
                        CUT_TURN_ERROR,
                        earlier.due_at_ms - PROMPT_DELAY_MS,
                    )?;
                }
                self.count_cut_turn(&cut.run, cut.reason, CUT_TURN_ERROR, now)?;
                cuts.last_run = Some(cut.run);
                return Ok(());
            }
            cuts.last_run = Some(cut.run.clone());
            cuts.prompted.push(RunnerHeadRestartCut {
                run_id: cut.run.clone(),
                reason: cut.reason.to_owned(),
                active_at_ms,
                due_at_ms: now.saturating_add(PROMPT_DELAY_MS),
            });
        }
        let Some(cut) = reading
            .restart_cuts
            .as_ref()
            .and_then(|cuts| cuts.prompted.last())
            .filter(|prompted| prompted.run_id == cut.run)
        else {
            return Ok(());
        };
        // Reserve before posting: after a crash in between, the same turn end
        // posts the identical notice, which the inbox accepts only once. The save
        // also refuses a head that was retired, is moving, or no longer lives in
        // this session, so such a head gets no prompt. A refused save leaves the
        // reservation in memory, so it is saved here even if it was made before.
        self.save_observation(reading.clone(), true)?;
        let context = InboxContext::core(FAMILY, Attention::Wake).with_source(
            json!({
                "run_id": cut.run_id, "reason": cut.reason,
                "active_at_ms": cut.active_at_ms, "due_at_ms": cut.due_at_ms,
                "harness": self.binding.harness, "native_session": self.binding.native_session,
            }),
            false,
        );
        let mut notice = Notice::new(
            key(&self.binding.native_session, &cut.run_id),
            Content::text(PROMPT),
            Attention::Wake,
        );
        notice.deliver_after_ms = Some(cut.due_at_ms.max(0) as u64);
        self.store
            .inbox_insert(
                &context,
                &InboxTarget::Head(self.binding.agent_id.clone()),
                &notice,
                &[],
                now,
            )
            .map_err(|error| error.to_string())?
            .map_err(|error| format!("restart prompt inbox post refused: {error:?}"))?;
        Ok(())
    }
}
