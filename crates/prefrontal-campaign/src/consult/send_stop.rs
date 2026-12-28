use std::{path::Path, time::Duration};

use prefrontal_base::llm_runner_consumer::{
    LlmRunnerConsumer, LlmRunnerConsumerError, LlmRunnerRetractOutcome, LlmRunnerSendResponse,
    RecordedScope, SendStopTarget,
};
use prefrontal_core::consult::LlmAttemptRecord;
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::Value;

use super::{repository_session, runtime::consult_active_turn_marker};

pub(super) struct ConsultSendStop<'a> {
    pub(super) consumer: &'a LlmRunnerConsumer,
    pub(super) store: &'a AlfonsoCoreStore,
    pub(super) root: &'a Path,
    pub(super) attempt: &'a LlmAttemptRecord,
    pub(super) read_as: &'static str,
}

pub(super) fn turn_identity(attempt: &LlmAttemptRecord) -> (Option<&'static str>, String) {
    let marker = consult_active_turn_marker(attempt);
    let send_id = marker
        .as_ref()
        .and_then(|(_, marker)| marker["sendId"].as_str())
        .unwrap_or(&attempt.send_id)
        .to_owned();
    (marker.map(|(key, _)| key), send_id)
}

pub(super) fn unresolved() -> LlmRunnerConsumerError {
    LlmRunnerConsumerError::Message("the runner has not yet confirmed that this review seat's send stopped; prefrontal checks the send status again and retries the stop".into())
}

impl ConsultSendStop<'_> {
    pub(super) fn current(&self) -> Result<Option<LlmAttemptRecord>, LlmRunnerConsumerError> {
        Ok(self
            .store
            .get_llm_attempt_lean(&self.attempt.attempt_id)
            .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?
            .filter(|current| {
                current.state == self.attempt.state
                    && turn_identity(current) == turn_identity(self.attempt)
            }))
    }

    pub(super) fn checkpoint(&self, target: &SendStopTarget) -> Result<(), LlmRunnerConsumerError> {
        let current = self.current()?.ok_or_else(unresolved)?;
        self.save(&current, target)
    }

    fn save(
        &self,
        current: &LlmAttemptRecord,
        target: &SendStopTarget,
    ) -> Result<(), LlmRunnerConsumerError> {
        let (_, send_id) = turn_identity(current);
        let value = serde_json::to_value(target).expect("send stop target serializes");
        if self
            .store
            .checkpoint_consult_send_stop(current, &send_id, &value)
            .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?
        {
            Ok(())
        } else {
            Err(unresolved())
        }
    }

    pub(super) async fn observe(
        &self,
        refresh: bool,
    ) -> Result<SendStopTarget, LlmRunnerConsumerError> {
        let current = self.current()?.ok_or_else(unresolved)?;
        let (key, send_id) = turn_identity(&current);
        if !refresh {
            let context: Value = current
                .registry_context_json
                .as_deref()
                .and_then(|raw| serde_json::from_str(raw).ok())
                .unwrap_or_default();
            let checkpoint = &context["sendStop"];
            if checkpoint["sendId"] == send_id {
                if let Ok(target) = serde_json::from_value(checkpoint["target"].clone()) {
                    return Ok(target);
                }
            }
            let receipt = &context[key.unwrap_or("brocaSend")];
            if receipt["sendId"] == send_id {
                if let Some(target) =
                    serde_json::from_value::<LlmRunnerSendResponse>(receipt["receipt"].clone())
                        .ok()
                        .and_then(SendStopTarget::from_response)
                {
                    return Ok(target);
                }
                if key.is_none() && !receipt["refusal"].is_null() {
                    return Ok(SendStopTarget::Settled);
                }
            }
        }
        let scope = self.scope(&current)?.as_ref().map(RecordedScope::capture);
        let observed = prefrontal_base::bus::broca_run_events::read_as(
            self.read_as,
            self.consumer.read_settled_send_stop_target(
                self.root,
                &current.session_id,
                scope.as_ref(),
                &send_id,
            ),
        )
        .await?;
        let target = observed.ok_or_else(unresolved)?;
        self.save(&current, &target)?;
        Ok(target)
    }

    pub(super) fn scope(
        &self,
        attempt: &LlmAttemptRecord,
    ) -> Result<Option<subc_client_rs::ScopeSelector>, LlmRunnerConsumerError> {
        let scope = repository_session::stored_selector(self.store, &attempt.session_id)?;
        if repository_session::needs_scope(attempt)
            && scope.is_none()
            && self
                .store
                .attempt_has_scope_owner(&attempt.attempt_id)
                .map_err(|error| LlmRunnerConsumerError::Message(error.to_string()))?
        {
            return Err(unresolved());
        }
        Ok(scope)
    }

    pub(super) async fn stop_queue(&self) -> Result<SendStopTarget, LlmRunnerConsumerError> {
        let target = self.observe(false).await?;
        let SendStopTarget::Pending(submission) = target else {
            return Ok(target);
        };
        if !self.consumer.mode3_feature_advertised("retract").await {
            return Err(unresolved());
        }
        let (_, send_id) = turn_identity(self.attempt);
        if self.current()?.is_none() {
            return Err(unresolved());
        }
        let scope = self.scope(self.attempt)?;
        let retract = tokio::time::timeout(
            Duration::from_secs(10),
            self.consumer.retract_in(
                self.root,
                &self.attempt.session_id,
                &submission,
                Some(&send_id),
                scope.as_ref(),
            ),
        )
        .await
        .map_err(|_| unresolved())?;
        match retract {
            Ok(LlmRunnerRetractOutcome::Retracted | LlmRunnerRetractOutcome::Expired) => {
                self.checkpoint(&SendStopTarget::Settled)?;
                Ok(SendStopTarget::Settled)
            }
            Ok(LlmRunnerRetractOutcome::AlreadyStarted | LlmRunnerRetractOutcome::NotPending) => {
                match self.observe(true).await? {
                    SendStopTarget::Pending(_) => Err(unresolved()),
                    target => Ok(target),
                }
            }
            Err(error) => Err(error),
        }
    }
}
