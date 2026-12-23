use super::*;
use crate::llm_runner_consumer::LlmRunnerConsumerError;

fn admission_refusal(code: &str, message: &str, detail: &Value) -> Option<StageError> {
    if code != "account_selection_refused" || detail["class"] != "transient" {
        return None;
    }
    let mut transient = transient_failure(detail, now_ms())?;
    transient.admission_refused = true;
    Some(StageError {
        code: code.into(),
        message: message.into(),
        detail: Some(detail.clone()),
        transient: Some(transient),
    })
}

pub(super) fn direct_admission_refusal(error: &LlmRunnerConsumerError) -> Option<StageError> {
    match error {
        LlmRunnerConsumerError::Module {
            method,
            code,
            message,
            detail: Some(detail),
        } if method == cortexkit_role_llm_runner::ops::SESSION_SEND => {
            admission_refusal(code, message, detail)
        }
        _ => None,
    }
}

pub(super) fn ordered_admission_refusal(status: &LlmRunnerStatusSnapshot) -> Option<StageError> {
    // An ordered send can have a terminal, run-shaped receipt even though
    // admission never started a model call.
    if status.state != Some(LlmRunnerLineageRunState::Error)
        || status.usage.as_ref()?.get("steps")?.as_u64() != Some(0)
    {
        return None;
    }
    let error = status.error.as_ref()?;
    let code = error["provider_code"].as_str()?;
    admission_refusal(code, error["message"].as_str().unwrap_or(code), error)
}

#[async_trait]
impl LaneSession for BrocaSession {
    fn take_provider_retry_route(&mut self) -> Option<RouteChoice> {
        let last = (self.turns.load(Ordering::SeqCst) as usize).checked_sub(1)?;
        self.journal
            .turns
            .get_mut(last)?
            .provider_retry_route
            .take()
    }

    fn allow_silent_reroute(&mut self, allowed: bool) {
        self.silent_reroute_allowed = allowed;
    }

    fn take_silent_run_route(&mut self) -> Option<RouteChoice> {
        let last = (self.turns.load(Ordering::SeqCst) as usize).checked_sub(1)?;
        self.journal.turns.get_mut(last)?.silent_run_route.take()
    }

    fn uses_submit_tool(&self) -> bool {
        self.submit_contract.is_some()
    }

    async fn citation_reads(&mut self) -> Option<Vec<SourceRead>> {
        if !self.uses_submit_tool() {
            return None;
        }
        // Check the same evidence as the provider tool: this session's reads,
        // plus the task's relay reads, but not transcripts from other attempts.
        let manager = &self.shared.manager;
        let Some(tools) = manager.sidekick_tools.get(&self.session_id) else {
            return Some(Vec::new());
        };
        Some(
            manager
                .sidekick_explore_reads(&tools, &self.session_id)
                .await,
        )
    }

    fn progress(&self) -> SessionProgress {
        self.progress.clone()
    }

    fn note_admission_wait(&mut self, retry_at_ms: i64, reason: &str) {
        super::super::sidekick_task_progress::record_admission_wait(
            &self.shared.manager,
            &self.shared.request_id,
            &self.session_id,
            retry_at_ms,
            reason,
        );
    }

    async fn send(&mut self, message: String) -> Result<String, StageError> {
        let turn = self.turns.load(Ordering::SeqCst) as usize;
        if let Some(reply) = self
            .journal
            .turns
            .get(turn)
            .and_then(|turn| turn.reply.clone())
        {
            self.turns.fetch_add(1, Ordering::SeqCst);
            return reply;
        }
        let shared = self.shared.clone();
        let session = self.session_id.clone();
        let mut end = StageEnd {
            progress: &shared.progress,
            stage: "task_turn_returned",
            session: &session,
            scope: "request".into(),
            result: "cancelled or dropped",
            error: None,
        };
        // The turn owns nested send and observation futures; keep its layout out
        // of the async-trait adapter and its caller's dispatch future.
        let result = Box::pin(self.turn(message)).await;
        if self.catalog.deferred {
            end.result = "held for the model catalog";
            return self.end_held().await;
        }
        let submitted = shared
            .manager
            .sidekick_tools
            .get(&session)
            .and_then(|tools| tools.take_submitted());
        if let (Some(_), Err(error)) = (&submitted, &result) {
            shared.progress.failed_stage(
                "task_turn_ended_after_submit",
                &session,
                "request",
                &stage_failure(error),
            );
        }
        let result = turn_reply(result, submitted);
        if !shared.suspension.load(Ordering::SeqCst)
            && result.as_ref().is_err_and(|error| {
                error
                    .transient
                    .as_ref()
                    .is_some_and(|transient| transient.admission_refused)
            })
        {
            // The runner refused the send before starting a run, so the turn
            // never happened. Forget it: the lane waits and sends the same
            // message on this session again, and that send repeats this turn,
            // as the session's opening send when it was the first.
            self.turns.store(turn as u64, Ordering::SeqCst);
            if !self.keep_refused_release(turn)? {
                self.journal.turns.truncate(turn);
                self.admission_resends += 1;
            }
            if let Err(error) = self.save_journal(false) {
                end.error = Some(error.clone());
                return Err(error);
            }
        } else {
            if let Err(error) = &result {
                shared.held.note_failure(self.slot, error);
            }
            let switched_route = self
                .journal
                .turns
                .get(turn)
                .is_some_and(lane_resume::Turn::rerouted);
            if switched_route || !shared.suspension.load(Ordering::SeqCst) {
                if let Some(receipt) = self.journal.turns.get_mut(turn) {
                    receipt.reply = Some(result.clone());
                    if let Err(error) = self.save_journal(true) {
                        end.error = Some(error.clone());
                        return Err(error);
                    }
                    self.journal.submitted = None;
                }
            }
        }
        self.finish(match &result {
            Ok(_) => "answered".into(),
            Err(error) => format!("failed ({}): {}", error.code, error.message),
        });
        match &result {
            Ok(_) => end.result = "ok",
            Err(error) => end.error = Some(error.clone()),
        }
        result
    }
}
