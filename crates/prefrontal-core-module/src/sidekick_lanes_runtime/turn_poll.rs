use super::*;

#[derive(Default)]
pub(super) struct TurnPolls {
    warned: HashSet<&'static str>,
    active_status_logged: bool,
    pub(super) ended_at: Option<tokio::time::Instant>,
    /// What the runner said when the run ended, for the refusal the caller reads.
    pub(super) ended_observation: String,
    /// The same for a log line, without the reply that a run's status can carry.
    pub(super) ended_log: String,
}

/// The state, step count and last event of a run's status. The whole status can carry the
/// structured value the model answered with, which must not reach the log.
fn status_log(
    status: &crate::llm_runner_consumer::LlmRunnerStatusSnapshot,
    wire: Option<&str>,
) -> String {
    let wire = wire.and_then(|wire| serde_json::from_str::<Value>(wire).ok());
    let wire = wire.as_ref().map(|wire| wire.get("result").unwrap_or(wire));
    // Log the runner's own state string, so a state this code doesn't recognise
    // still shows in the warning instead of an empty value.
    let state = wire
        .and_then(|wire| wire.get("state"))
        .cloned()
        .unwrap_or_else(|| json!(status.state));
    json!({
        "state": state,
        "steps": wire.and_then(|wire| wire.get("steps").or_else(|| wire.get("usage")?.get("steps"))),
        "last_event": wire.and_then(|wire| wire.get("last_event")),
    })
    .to_string()
}

impl TurnPolls {
    pub(super) fn status_unsettled(
        &mut self,
        session: &str,
        send: &str,
        status: &crate::llm_runner_consumer::LlmRunnerStatusSnapshot,
        wire: Option<&str>,
    ) {
        let observation = status_log(status, wire);
        // Active runs normally need more than one observation to finish. An
        // ended run that still cannot settle remains a warning, even if an
        // earlier active observation was logged at debug level.
        if status.state == Some(LlmRunnerLineageRunState::Active) && self.ended_at.is_none() {
            if !std::mem::replace(&mut self.active_status_logged, true) {
                tracing::debug!(session, send, path = "status_unsettled", %observation,
                    "sidekick turn observation did not settle the turn");
            }
        } else {
            self.warn_once(session, send, "status_unsettled", &observation);
        }
    }

    pub(super) fn consumer_failed(
        &mut self,
        consumer: &crate::llm_runner_consumer::LlmRunnerConsumer,
        abandon: &mut AbandonedSendGuard,
        session: &str,
        send: &str,
        code: &'static str,
        error: crate::llm_runner_consumer::LlmRunnerConsumerError,
    ) -> Result<(), StageError> {
        self.warn_once(session, send, code, &error.to_string());
        match consumer.recovery_for(&error) {
            Some(RunnerRecovery::Gone) => {
                abandon.disarm();
                Err(outage::runner_gone())
            }
            Some(RunnerRecovery::ExpectedBack) => Ok(()),
            None if crate::llm_runner_consumer::runner_read_unavailable(&error) => Ok(()),
            None => Err(consumer_stage_error(code, error)),
        }
    }

    pub(super) fn warn_once(&mut self, session: &str, send: &str, path: &'static str, saw: &str) {
        if self.warned.insert(path) {
            tracing::warn!(
                session,
                send,
                path,
                observation = bounded_runner_observation(saw),
                "sidekick turn observation did not settle the turn"
            );
        }
    }

    pub(super) fn ended(&mut self, observation: String) {
        self.ended_at.get_or_insert_with(tokio::time::Instant::now);
        self.ended_log.clone_from(&observation);
        self.ended_observation = observation;
    }

    pub(super) fn ended_status(
        &mut self,
        status: &crate::llm_runner_consumer::LlmRunnerStatusSnapshot,
        wire: Option<&str>,
    ) {
        self.ended(format!(
            "run.status: {}",
            wire.unwrap_or(&format!("{status:?}"))
        ));
        self.ended_log = format!("run.status: {}", status_log(status, wire));
    }

    pub(super) fn failed(
        &mut self,
        session: &str,
        send: &str,
        code: &'static str,
        status: &crate::llm_runner_consumer::LlmRunnerStatusSnapshot,
        wire: Option<&str>,
    ) -> StageError {
        self.warn_once(session, send, code, &status_log(status, wire));
        StageError {
            detail: None,
            code: code.into(),
            message: wire.map_or_else(|| format!("{status:?}"), str::to_owned),
            transient: None,
        }
    }

    pub(super) fn poll_deadline(&self) -> tokio::time::Instant {
        let deadline = tokio::time::Instant::now() + TURN_POLL_TIMEOUT;
        self.ended_at
            .map_or(deadline, |at| deadline.min(at + ENDED_RUN_GRACE))
    }

    pub(super) fn check(&self) -> Result<(), StageError> {
        if self
            .ended_at
            .is_some_and(|at| at.elapsed() >= ENDED_RUN_GRACE)
        {
            return Err(StageError { detail: None, code: "ended_run_unsettled".into(),
            message: format!(
                "The runner reported an ended run but the turn did not settle within {} seconds: {}",
                ENDED_RUN_GRACE.as_secs(),
                self.ended_observation
            ),
            transient: None, });
        }
        Ok(())
    }
}

impl BrocaSession {
    pub(super) fn record_runner_wait(
        &mut self,
        turn: usize,
        response: &LlmRunnerSendResponse,
        fresh: bool,
    ) -> Result<(), StageError> {
        let next = response.runner_wait().map(|_| response);
        let saved = &mut self.journal.turns[turn];
        let ended_loss = fresh && saved.spending_status_missing_since_ms.take().is_some();
        if saved.runner_wait_receipt.as_ref() != next || ended_loss {
            saved.runner_wait_receipt = next.cloned();
            self.save_journal(false)?;
        }
        Ok(())
    }

    pub(super) fn note_missing_spending_status(&mut self, turn: usize) -> Result<(), StageError> {
        let since = &mut self.journal.turns[turn].spending_status_missing_since_ms;
        if since.is_none() {
            *since = Some(now_ms());
            self.save_journal(false)?;
        }
        Ok(())
    }
}
