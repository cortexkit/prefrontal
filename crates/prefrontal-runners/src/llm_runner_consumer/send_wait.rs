use super::*;

pub const AGENT_ASLEEP: &str = "agent_asleep";

/// A pending submission whose start is blocked by the runner, not the model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerSendWait {
    pub party: String,
    pub reason: String,
    pub since_ms: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub deadline_ms: Option<i64>,
}

impl RunnerSendWait {
    pub fn from_pending(value: &Value) -> Option<Self> {
        if value["state"] != "pending" {
            return None;
        }
        let wait: Self = serde_json::from_value(value["send_awaits"].clone()).ok()?;
        (wait.is_sleep() || (wait.party == "runner" && wait.deadline_ms.is_some())).then_some(wait)
    }

    pub fn is_sleep(&self) -> bool {
        self.party == "person" && self.reason == AGENT_ASLEEP
    }

    pub fn spending_wait(&self) -> Option<SpendingWait> {
        (self.party == "runner")
            .then(|| SpendingWait::from_reason(&self.reason))
            .flatten()
    }

    pub fn is_spending_wait(&self) -> bool {
        self.spending_wait().is_some()
    }

    pub fn expires_at_ms(&self) -> i64 {
        // Allow a status poll just after the runner's advertised deadline.
        self.deadline_ms
            .map_or(i64::MAX, |deadline| deadline.saturating_add(2_000))
    }

    pub fn monotonic_deadline(&self) -> Option<tokio::time::Instant> {
        let remaining = self
            .deadline_ms?
            .saturating_add(2_000)
            .saturating_sub(crate::clock::now_ms());
        tokio::time::Instant::now().checked_add(Duration::from_millis(remaining.max(0) as u64))
    }

    pub fn progress(&self) -> String {
        let Some(deadline) = self.deadline_ms.map(crate::clock::iso) else {
            return self.reason.clone();
        };
        if let Some(wait) = self.spending_wait() {
            return match wait {
                SpendingWait::CheckUnavailable => format!("spending limits can't be checked right now, so the message can't start yet; waiting until {deadline}"),
                SpendingWait::Unsettled => format!("earlier spending is still being added up, so the message can't start yet; waiting until {deadline}"),
            };
        }
        match self.reason.as_str() {
            "runner_restart" => format!("the model runner is restarting; waiting until {deadline}"),
            super::refusal_rule::CREDENTIAL_VAULT_UNAVAILABLE => format!(
                "the Credential Vault is restarting, so the message can't start yet; waiting until {deadline}"
            ),
            reason => format!("the model runner is holding the message ({reason}); waiting until {deadline}"),
        }
    }

    pub fn not_started(&self) -> String {
        format!(
            "The send did not start by the runner's deadline ({})",
            self.deadline_ms.map(crate::clock::iso).unwrap_or_default()
        )
    }

    pub fn not_started_error(&self) -> LlmRunnerConsumerError {
        LlmRunnerConsumerError::Module {
            method: cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS.into(),
            code: "runner_unavailable".into(),
            message: self.not_started(),
            detail: Some(json!({"send_awaits": self, "send_outcome": "not_started"})),
        }
    }
}

/// What following one send by its send id found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LlmRunnerSendFollow {
    /// Broca answered; the reply as the send decoder reads it.
    Reply(LlmRunnerSendReply),
    /// Broca holds no record of the send id (`unknown_send`).
    UnknownSend,
    /// No read answered within the 5-second follow-up deadline. This is not a
    /// reply: the send may still be queued, running or delivered.
    TimedOut,
}

impl LlmRunnerSendResponse {
    /// A plain pending reply or unknown outcome cannot replace a recorded runner wait.
    pub fn updates_runner_owned_send(&self) -> bool {
        match self {
            Self::Unknown => false,
            Self::Pending { send_awaits, .. } => send_awaits.is_some(),
            _ => true,
        }
    }
}

impl LlmRunnerConsumer {
    /// Ask Broca once, with `session.send_status` by send id, where one send went. This is
    /// read-only: it never falls back to repeating `session.send` and never names a
    /// run. `Ok(None)` means the runner does not advertise `session.send_status`, so there is
    /// nothing safe to ask.
    pub async fn read_send_status_once(
        &self,
        root: &Path,
        session: &str,
        scope: Option<&RecordedScope>,
        send_id: &str,
    ) -> Result<Option<LlmRunnerSendFollow>, LlmRunnerConsumerError> {
        if !self
            .mode3_feature_advertised(cortexkit_role_llm_runner::capabilities::SEND_STATUS)
            .await
        {
            return Ok(None);
        }
        let scope = scope.map(|scope| {
            subc_client_rs::ScopeSelector::new(
                subc_protocol::Principal::Reserved {
                    module_id: CORE_MODULE_ID.to_owned(),
                },
                scope.scope_ref.clone(),
                Some(scope.scope_epoch),
            )
        });
        let method = cortexkit_role_llm_runner::ops::SESSION_SEND_STATUS;
        let params = serde_json::to_value(
            cortexkit_role_llm_runner::send_status::SendStatusRequest::new(send_id),
        )
        .expect("send status serializes");
        match self
            .send_call(root, session, scope.as_ref(), method, params)
            .await
        {
            Ok(bytes) => {
                let reply: LlmRunnerSendReply = self.decode_live_reply(method, &bytes).await?;
                self.resolve_send_evidence(root, session, send_id, &reply.response)
                    .await;
                self.record_spend_refusal_receipt(session, send_id, &reply)?;
                if reply.delivered.is_some() {
                    self.clear_owned_send_receipt(session, send_id);
                }
                Ok(Some(LlmRunnerSendFollow::Reply(reply)))
            }
            Err(CallError::Module(body)) if body.code == "unknown_send" => {
                Ok(Some(LlmRunnerSendFollow::UnknownSend))
            }
            Err(error) => Err(mapped_read_call_error(method, error)),
        }
    }

    /// Once the runner says it stored a send, only status for that send can
    /// update the receipt. An event for the session might belong to another send.
    pub async fn follow_runner_owned_send(
        &self,
        root: &Path,
        session: &str,
        send_id: &str,
        scope: Option<&RecordedScope>,
    ) -> Result<LlmRunnerSendResponse, LlmRunnerConsumerError> {
        self.follow_runner_owned_send_with_receipt(root, session, send_id, scope)
            .await
            .map(|reply| reply.response)
    }

    pub async fn follow_runner_owned_send_with_receipt(
        &self,
        root: &Path,
        session: &str,
        send_id: &str,
        scope: Option<&RecordedScope>,
    ) -> Result<LlmRunnerSendReply, LlmRunnerConsumerError> {
        self.follow_runner_owned_send_status(root, session, send_id, scope, None)
            .await
    }

    pub async fn follow_runner_owned_send_status(
        &self,
        root: &Path,
        session: &str,
        send_id: &str,
        scope: Option<&RecordedScope>,
        saved_wait: Option<&RunnerSendWait>,
    ) -> Result<LlmRunnerSendReply, LlmRunnerConsumerError> {
        let mut reply = match self
            .read_send_status_once(root, session, scope, send_id)
            .await?
        {
            Some(LlmRunnerSendFollow::Reply(reply)) => reply,
            _ => return Err(msg("no status reply for the runner's stored send")),
        };
        // A bare pending response confirms the send still exists, but does not
        // prove the spending check ended. Keep following the same send by status.
        if let LlmRunnerSendResponse::Pending { send_awaits, .. } = &mut reply.response {
            if send_awaits.is_none() {
                *send_awaits = saved_wait.filter(|wait| wait.is_spending_wait()).cloned();
            }
        }
        if !reply.response.updates_runner_owned_send() {
            return Err(msg("no status reply for the runner's stored send"));
        }
        self.note_opened_send(root, session, &reply.response);
        if !matches!(
            reply.response,
            LlmRunnerSendResponse::Pending { .. } | LlmRunnerSendResponse::Paused { .. }
        ) {
            self.forget_raw_send(root, session, send_id).await;
        }
        Ok(reply)
    }
}

impl LlmRunnerSendResponse {
    pub fn spending_wait_not_delivered(&self) -> Option<SpendingWait> {
        match self {
            Self::NotDelivered { reason } => SpendingWait::from_code(reason),
            _ => None,
        }
    }

    pub fn runner_wait(&self) -> Option<&RunnerSendWait> {
        match self {
            Self::Pending { send_awaits, .. } => send_awaits.as_ref(),
            _ => None,
        }
    }

    pub fn run_id(&self) -> Option<&str> {
        match self {
            Self::Active { run_id }
            | Self::Paused { run_id, .. }
            | Self::Finished { run_id, .. } => Some(run_id),
            Self::Pending { .. }
            | Self::NotDelivered { .. }
            | Self::DeliveredStepWithoutRun
            | Self::Unknown => None,
        }
    }

    pub fn queued(&self) -> bool {
        matches!(self, Self::Pending { .. })
    }

    pub fn paused(&self) -> bool {
        matches!(self, Self::Paused { .. })
    }
}
