use super::{observation_port::HeadReading, restart_prompt, RunnerHeadSubscription};
use cortexkit_role_llm_runner::{
    awaits::RunAwaits, live::LiveEvent, read::HeadMeta, run::states, subscribe::SubscribeEvent,
};
use prefrontal_base::llm_runner_consumer::{run_state_has_ended, LlmRunnerLineageRunState};
use prefrontal_base::subscription_hub::SubscriptionRetries;
use prefrontal_core_store::runner_head::{RunnerHeadObservation, RunnerHeadPause};
use serde::{de::value::StrDeserializer, Deserialize};
use serde_json::Value;

impl RunnerHeadSubscription {
    pub(super) fn has_paused_run(&self) -> bool {
        self.observation
            .lock()
            .expect("runner head observation poisoned")
            .latest
            .paused_run
            .is_some()
    }

    /// Whether a control says that the known pause changed or ended, so that the head
    /// has to be read again.
    pub(super) fn pause_may_have_changed(
        &self,
        reading: &RunnerHeadObservation,
        frame: &SubscribeEvent,
        event: Option<&LiveEvent>,
        frame_run: Option<&str>,
        activity: bool,
    ) -> bool {
        let Some(pause) = &reading.paused_run else {
            return false;
        };
        let Some(paused_run) = pause.paused_run_id() else {
            // A wait can end when the person's message starts a run.
            return matches!(
                event,
                Some(LiveEvent::RunStarted(_) | LiveEvent::RunFinished(_))
            ) || (activity && self.claim_activity_reconcile());
        };
        match event {
            Some(LiveEvent::RunStatus(_)) => frame_run.is_none_or(|run| run == paused_run),
            // The start of the paused run may be a live-attach replay.
            Some(LiveEvent::RunStarted(started)) => started.run_id == paused_run,
            // The head may still be waiting for a send after the paused run ends.
            Some(LiveEvent::RunFinished(ended)) => ended.run_id == paused_run,
            // The hosted harnesses put a changed wait on the frame, with no event in it.
            None if frame.body.get("event").is_none() => {
                frame.body.get("runner_event").and_then(Value::as_str) == Some("run_status")
                    && frame_run.is_none_or(|run| run == paused_run)
            }
            // They announce no resume either: its first sign is a message or a tool call.
            _ => activity && self.claim_activity_reconcile(),
        }
    }

    pub(super) async fn refresh_paused_head(&self) {
        if !self.eligible.load(std::sync::atomic::Ordering::Acquire) {
            return;
        }
        let was_paused = self.has_paused_run();
        if let Ok(reading) = self.reconcile_activity().await {
            if was_paused
                && reading.paused_run.is_none()
                && self.is_window_canary().ok() == Some(false)
            {
                if let Ok(runtime) = self.runtime() {
                    runtime
                        .inbox
                        .runner_head_inbox_boundary(&self.binding.agent_id);
                }
            }
        }
    }

    /// The head can already report a run whose first frame is queued behind
    /// older frames. Once its first frame arrives, stream order takes over.
    pub(super) fn reconciled_active_run_pending(&self, frame_run: Option<&str>) -> bool {
        let mut pending = self
            .reconciled_active_run
            .lock()
            .expect("runner head active run poisoned");
        if frame_run.is_some() && pending.as_deref() == frame_run {
            *pending = None;
        }
        pending.is_some()
    }

    pub(super) async fn reconcile_activity(&self) -> Result<RunnerHeadObservation, String> {
        let head = self.port.head().await?;
        let busy = head_busy(&head.meta);
        self.observe_activity_head(head, busy).await
    }

    pub(super) async fn reconcile_conflicting_start(
        &self,
    ) -> Result<RunnerHeadObservation, String> {
        // A different run's start might be stale or might be a newer start
        // published before the reconciled run's delayed finish. The head read
        // happens after the start was published and can distinguish the two.
        let mut retries = SubscriptionRetries::default();
        loop {
            if let Ok(head) = self.port.head().await {
                let busy = head_busy(&head.meta);
                if busy.is_some()
                    && head
                        .meta
                        .last_run_state
                        .as_ref()
                        .is_some_and(|run| !run.run_id.is_empty())
                {
                    return self.observe_activity_head(head, busy).await;
                }
            }
            // A live subscription has no resume cursor until its first accepted
            // control. Reopening it now could drop the held start and later frames.
            tokio::time::sleep(retries.next_frame_retry_delay()).await;
            if !self.eligible.load(std::sync::atomic::Ordering::Acquire)
                || self.runtime.strong_count() == 0
            {
                return Err(
                    "the head's runner subscription ended while its activity was being reconciled"
                        .into(),
                );
            }
        }
    }

    async fn observe_activity_head(
        &self,
        HeadReading {
            meta: head,
            position,
        }: HeadReading,
        busy: Option<bool>,
    ) -> Result<RunnerHeadObservation, String> {
        let runtime = self.runtime()?;
        let mut reading = self
            .observation
            .lock()
            .expect("runner head observation poisoned")
            .latest
            .clone();
        let active = head.last_run_state.as_ref().filter(|_| busy == Some(true));
        let terminal = head.last_run_state.as_ref().filter(|_| busy == Some(false));
        let current_run = active.map(|run| run.run_id.clone());
        let now = crate::clock::now_ms();
        let pause = active
            .filter(|run| run.state == states::PAUSED)
            .map(|run| {
                pause_reading(
                    &reading,
                    &run.run_id,
                    run.reason.as_deref(),
                    run.awaits.as_ref(),
                    run.resume_not_before_ms,
                    now,
                )
            })
            .or_else(|| {
                head.waiting_send.as_ref().map(|waiting| {
                    let mut pause =
                        pause_reading(&reading, "", None, Some(&waiting.awaits), None, now);
                    pause.waiting_send = Some(waiting.send_id.clone());
                    pause.since_ms = i64::try_from(waiting.since_ms).unwrap_or(now);
                    pause
                })
            });
        reading.observe_pause(pause, now);
        if let Some(run) = &current_run {
            self.observe_catalog_start(&mut reading, run, crate::clock::now_ms())
                .await?;
            self.retire_account_wait(&mut reading, run)?;
            self.retire_restart_prompt(&mut reading, run)?;
            self.retire_safety_note(&mut reading, run)?;
            reading.latest_started_run = Some(run.clone());
        } else if let Some(run) = terminal {
            let error = head
                .last_run_error
                .as_ref()
                .map(serde_json::to_value)
                .transpose()
                .map_err(|error| error.to_string())?;
            self.observe_catalog_start(&mut reading, &run.run_id, now)
                .await?;
            self.retire_account_wait(&mut reading, &run.run_id)?;
            self.retire_restart_prompt(&mut reading, &run.run_id)?;
            self.retire_safety_note(&mut reading, &run.run_id)?;
            reading.latest_started_run = Some(run.run_id.clone());
            self.observe_head_turn_end(
                &mut reading,
                &run.run_id,
                &run.state,
                error.as_ref(),
                position,
                now,
            )
            .await?;
            if run.state == states::COMPLETED {
                self.restart_cut_streak_ended(&mut reading, &run.run_id);
            }
            if let Some(cut) = restart_prompt::cut_in_head(&head, &run.run_id) {
                self.restart_cut_ended(&mut reading, cut, now)?;
            }
        }
        if reading.current_run != current_run
            || reading.busy != busy
            || reading.observed_at_ms.is_none()
        {
            reading.observed_at_ms = busy.map(|_| crate::clock::now_ms());
        }
        reading.busy = busy;
        if busy == Some(false) && reading.current_run.is_some() {
            reading.last_turn_end_ms = reading.observed_at_ms;
        }
        reading.current_run = current_run.clone();
        // Keep the stream's reading in sync with the durable head read.
        self.save_observation(reading.clone(), true)?;
        *self
            .reconciled_active_run
            .lock()
            .expect("runner head active run poisoned") = current_run;
        // A queued terminal run's start is stale, but its finish still needs effects.
        *self
            .reconciled_terminal_run
            .lock()
            .expect("runner head terminal run poisoned") = terminal.map(|run| run.run_id.clone());
        if let (Some(busy), Some(at)) = (reading.busy, reading.observed_at_ms) {
            runtime.observe_runner_head_activity(&self.binding.native_session, busy, at);
        }
        Ok(reading)
    }
}

/// Whether a live event shows that a run works on something.
pub(super) fn is_activity(kind: &str) -> bool {
    kind.starts_with("message_")
        || (kind.starts_with("tool_") && kind != "tool_changed")
        || matches!(kind, "text_delta" | "reasoning_delta")
}

pub(super) fn pause_reading(
    reading: &RunnerHeadObservation,
    run_id: &str,
    reason: Option<&str>,
    awaits: Option<&RunAwaits>,
    resume_not_before_ms: Option<u64>,
    now: i64,
) -> RunnerHeadPause {
    let wait_reason = awaits
        .and_then(|wait| wait.reason.clone())
        .map(String::from);
    let asleep = awaits.is_some_and(|wait| {
        wait.party == cortexkit_role_llm_runner::awaits::AwaitParty::Person
            && wait_reason.as_deref() == Some(crate::llm_runner_consumer::AGENT_ASLEEP)
    });
    let reason = if asleep {
        wait_reason.as_deref()
    } else {
        reason.or(wait_reason.as_deref())
    };
    let previous = reading
        .paused_run
        .as_ref()
        .filter(|pause| pause.paused_run_id() == Some(run_id));
    let reason = reason
        .or_else(|| previous.map(|pause| pause.reason.as_str()))
        .unwrap_or_default();
    RunnerHeadPause {
        run_id: run_id.to_owned(),
        waiting_send: None,
        reason: reason.to_owned(),
        since_ms: awaits
            .and_then(|wait| i64::try_from(wait.since_ms).ok())
            .or_else(|| {
                previous
                    .filter(|pause| pause.reason == reason)
                    .map(|pause| pause.since_ms)
            })
            .unwrap_or(now),
        next_ms: (!asleep)
            .then(|| {
                awaits
                    .and_then(|wait| wait.next_ms)
                    .or(resume_not_before_ms)
                    .and_then(|next| i64::try_from(next).ok())
            })
            .flatten(),
    }
}

pub(super) fn head_busy(head: &HeadMeta) -> Option<bool> {
    let Some(run) = &head.last_run_state else {
        return Some(false);
    };
    let state = LlmRunnerLineageRunState::deserialize(
        StrDeserializer::<serde::de::value::Error>::new(&run.state),
    )
    .ok();
    match state {
        // A paused run remains current even after its scheduled retry time.
        Some(LlmRunnerLineageRunState::Active | LlmRunnerLineageRunState::Paused) => Some(true),
        state if run_state_has_ended(state) => Some(false),
        _ => None,
    }
}
