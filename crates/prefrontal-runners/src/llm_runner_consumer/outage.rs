use super::*;
use crate::runner_outage::{RunnerOutage, RunnerRecovery};

fn module_recovery(body: &subc_protocol::ErrorBody) -> Option<RunnerRecovery> {
    use subc_protocol::error_codes::{
        is_retryable_route_open_refusal, MODULE_RELOADING, MODULE_WARMING, TARGET_UNAVAILABLE,
        UNKNOWN_MODULE,
    };
    match body.code.as_str() {
        // A refused scope bind says nothing about whether the runner is installed.
        MODULE_RELOADING | MODULE_WARMING | TARGET_UNAVAILABLE | UNKNOWN_MODULE => {
            Some(if is_retryable_route_open_refusal(body) {
                RunnerRecovery::ExpectedBack
            } else {
                RunnerRecovery::Gone
            })
        }
        _ => None,
    }
}

fn call_recovery(error: &CallError) -> Option<RunnerRecovery> {
    use subc_client_rs::{RouteCloseDisposition, RouteEndReason};
    if let Some(terminal) = error.terminal() {
        return Some(if terminal {
            RunnerRecovery::Gone
        } else {
            RunnerRecovery::ExpectedBack
        });
    }
    if matches!(error.close_reason(), Some(RouteEndReason::Daemon(reason))
        if reason.disposition() == RouteCloseDisposition::MayReopen)
    {
        return Some(RunnerRecovery::ExpectedBack);
    }
    refusal_rule::daemon_call_refusal(error).and_then(module_recovery)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_state_recorded_route_refusal_keeps_launch_in_expected_back() {
        use crate::catalog_follower::raw_probe_fixture::WARMING_ERROR;

        let reply: subc_protocol::ErrorBody = serde_json::from_slice(WARMING_ERROR).unwrap();
        let error = mapped_read_call_error("route.open", CallError::Module(reply));
        assert_eq!(error.daemon_recovery(), Some(RunnerRecovery::ExpectedBack));
    }

    #[test]
    fn runner_outage_follows_the_daemon_verdict_not_route_admission_policy() {
        let verdict = |code, detail| {
            let mut error = subc_protocol::ErrorBody::new(code, "");
            error.detail = detail;
            call_recovery(&CallError::Module(error))
        };
        for code in ["module_reloading", "module_warming", "target_unavailable"] {
            assert_eq!(verdict(code, None), Some(RunnerRecovery::ExpectedBack));
        }
        assert_eq!(
            verdict("target_unavailable", Some(json!({"expected_back":true}))),
            Some(RunnerRecovery::ExpectedBack)
        );
        assert_eq!(
            verdict("target_unavailable", Some(json!({"expected_back":false}))),
            Some(RunnerRecovery::Gone)
        );
        assert_eq!(verdict("unknown_module", None), Some(RunnerRecovery::Gone));
        assert_eq!(verdict("scope_bind_proof_mismatch", None), None);
    }
}

impl LlmRunnerConsumerError {
    pub fn is_daemon_refusal(&self) -> bool {
        matches!(self, Self::Module { method, code, .. }
            if refusal_rule::daemon_route_refusal(method, code))
    }

    pub fn daemon_recovery(&self) -> Option<RunnerRecovery> {
        match self {
            Self::Module { code, detail, .. } if self.is_daemon_refusal() => {
                let mut body = subc_protocol::ErrorBody::new(code, "");
                body.detail = detail.clone();
                module_recovery(&body)
            }
            _ => None,
        }
    }
}

/// Capability discovery can fail before the send reaches the runner. Keep the
/// discovery error without mistaking it for a reply to the send.
#[derive(Debug)]
struct DescribeBeforeSend(LlmRunnerConsumerError);

impl std::fmt::Display for DescribeBeforeSend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, f)
    }
}

impl std::error::Error for DescribeBeforeSend {}

pub(super) fn local_send_failure(error: CallError) -> Result<LlmRunnerConsumerError, CallError> {
    let error = match super::spend_limit::map_send_group_error(error) {
        Ok(cause) => return Ok(cause),
        Err(error) => error,
    };
    match error {
        CallError::NotSent(reason) => reason
            .downcast::<DescribeBeforeSend>()
            .map(|error| error.0)
            .map_err(CallError::NotSent),
        other => Err(other),
    }
}

pub fn mapped_read_call_error(method: &str, error: CallError) -> LlmRunnerConsumerError {
    let error = match local_send_failure(error) {
        Ok(cause) => return cause,
        Err(error) => error,
    };
    if let Some(body) = crate::route_open::refusal_body(&error) {
        return mapped_module_error("route.open", body.clone());
    }
    match error {
        CallError::Module(body) => mapped_module_error(method, body),
        other => LlmRunnerConsumerError::Unavailable(format!("{method}: {other}")),
    }
}

pub(super) fn short_send_preparation_error(error: CallError) -> LlmRunnerConsumerError {
    let error = match local_send_failure(error) {
        Ok(cause) => return cause,
        Err(error) => error,
    };
    if refusal_rule::daemon_call_refusal(&error).is_some() {
        return mapped_read_call_error(OP_SESSION_SEND, error);
    }
    msg(format!("{OP_SESSION_SEND}: {error}"))
}

impl LlmRunnerConsumer {
    pub(super) async fn describe_for_send_admission(&self) -> Result<Arc<Value>, CallError> {
        self.role_description_typed(self.connection_epoch())
            .await
            .map_err(|error| {
                let cause = if refusal_rule::daemon_call_refusal(&error).is_some() {
                    mapped_read_call_error("role.describe", error)
                } else {
                    LlmRunnerConsumerError::Unavailable(format!("role.describe: {error}"))
                };
                CallError::NotSent(Box::new(DescribeBeforeSend(cause)))
            })
    }

    /// A runner that answers without advertising plans does not support them.
    pub async fn require_plans_admission(&self) -> Result<(), PlansAdmissionError> {
        self.require_plans_admission_with_budget(
            PLAN_ADMISSION_RETRY_BUDGET,
            PLAN_ADMISSION_RETRY_BACKOFF,
        )
        .await
    }

    pub async fn require_plans_admission_for_worker(&self) -> Result<(), PlansAdmissionError> {
        self.plans_admission(
            PLAN_ADMISSION_RETRY_BUDGET,
            PLAN_ADMISSION_RETRY_BACKOFF,
            true,
        )
        .await
    }

    pub async fn require_plans_admission_with_budget(
        &self,
        budget: Duration,
        backoff: Duration,
    ) -> Result<(), PlansAdmissionError> {
        self.plans_admission(budget, backoff, false).await
    }

    async fn plans_admission(
        &self,
        budget: Duration,
        backoff: Duration,
        owner_waits: bool,
    ) -> Result<(), PlansAdmissionError> {
        let deadline = tokio::time::Instant::now() + budget;
        let mut last_error =
            "role.describe did not answer before the admission deadline".to_owned();
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let read = self.plan_feature_advertisement(
                &self.plan_gate,
                crate::fetch_plan::admission::describe_advertises_plans,
            );
            match tokio::time::timeout(remaining, read).await {
                Ok(Ok(true)) => return Ok(()),
                Ok(Ok(false)) => return Err(PlansAdmissionError::NotAdvertised),
                Ok(Err(error)) => {
                    last_error = error;
                    // Mason launch and campaign attempts retry this refusal from their durable rows.
                    if self
                        .runner_outage()
                        .is_some_and(|outage| owner_waits || outage.is_gone())
                    {
                        break;
                    }
                }
                Err(_) => {
                    last_error = format!("role.describe timed out at the launch admission deadline; last read error: {last_error}");
                    break;
                }
            }
            tokio::time::sleep(
                backoff.min(deadline.saturating_duration_since(tokio::time::Instant::now())),
            )
            .await;
        }
        Err(PlansAdmissionError::runner_unavailable(&last_error))
    }

    pub fn runner_outage(&self) -> Option<RunnerOutage> {
        self.outage_tracker.current(&self.runner_name())
    }

    /// Prefer a verdict on this call over the latest observation from a sibling call.
    pub fn recovery_for(&self, error: &LlmRunnerConsumerError) -> Option<RunnerRecovery> {
        error.daemon_recovery().or_else(|| {
            matches!(error, LlmRunnerConsumerError::Unavailable(_))
                .then(|| self.runner_outage().map(|outage| outage.recovery))
                .flatten()
        })
    }

    pub(super) fn observe_outage(&self, result: &Result<Vec<u8>, CallError>) {
        match result {
            Ok(_) => self.outage_tracker.observe(&self.runner_name(), None),
            Err(error) => {
                if let Some(recovery) = call_recovery(error) {
                    let runner = self.runner_name();
                    if self.runner_outage().is_none() {
                        // Name the answer that starts an outage: a later "waiting for the
                        // runner" state is otherwise impossible to trace back to its call.
                        eprintln!("[{runner}] runner outage started ({recovery:?}): {error}");
                    }
                    self.outage_tracker.observe(&runner, Some(recovery));
                } else if matches!(error, CallError::Module(_))
                    && refusal_rule::daemon_call_refusal(error).is_none()
                {
                    self.outage_tracker.observe(&self.runner_name(), None);
                }
            }
        }
    }

    pub(super) async fn role_description_typed(&self, epoch: u64) -> Result<Arc<Value>, CallError> {
        self.role_describe_cache
            .description_typed(epoch, || {
                self.read_role_description_at(self.describe_bind())
            })
            .await
    }

    pub(super) fn describe_bind(&self) -> BindIdentity {
        match &self.placement {
            Some(placement) if placement.module != MODULE_ID => BindIdentity::new(
                placement.harness.clone(),
                self.describe_identity.session.clone(),
            ),
            _ => self.describe_identity.clone(),
        }
    }

    pub(super) fn read_role_description_at(
        &self,
        identity: BindIdentity,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Value, CallError>> + Send + '_>>
    {
        Box::pin(async move {
            let body = br#"{"method":"role.describe","params":{}}"#.to_vec();
            let options = CallOptions {
                timeout: ROLE_DESCRIBE_TIMEOUT,
                ..CallOptions::default()
            };
            let result = match tokio::time::timeout(
                ROLE_DESCRIBE_TIMEOUT,
                self.managed_call(self.target.clone(), identity, body, options),
            )
            .await
            {
                Ok(Ok(bytes)) => match parse_envelope::<Value>("role.describe", &bytes) {
                    Ok(reply) => return Ok(reply),
                    Err(LlmRunnerConsumerError::Module { code, .. })
                        if code == "unknown_method" =>
                    {
                        return Ok(json!({"majors": [], "capabilities": []}));
                    }
                    Err(error) => Err(CallError::NotSent(
                        format!("role.describe reply could not be read: {error}").into(),
                    )),
                },
                // An older runner can answer without advertising optional groups; an
                // unavailable runner has made no such statement.
                Ok(Err(CallError::Module(body))) if body.code == "unknown_method" => {
                    return Ok(json!({"majors": [], "capabilities": []}));
                }
                Ok(Err(error)) => Err(error),
                Err(_) => Err(CallError::NotSent(
                    format!(
                        "role.describe timed out after {} ms",
                        ROLE_DESCRIBE_TIMEOUT.as_millis()
                    )
                    .into(),
                )),
            };
            if let Err(error) = &result {
                eprintln!("[Broca] role.describe: {error}");
            }
            result
        })
    }
}
