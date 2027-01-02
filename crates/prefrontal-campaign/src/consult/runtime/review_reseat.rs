//! Same-round recovery of a review seat whose model never began work.

use super::*;
use prefrontal_base::llm_runner_consumer::{self as runner, LlmRunnerConsumerError};
use prefrontal_base::routing_wait;

const RESEAT_LIMIT: usize = 2;
/// How long the same model is left alone after each failed send in a row, while the
/// failures say that nothing was written and the send may be repeated. A failure
/// after the last wait is handled like any other refusal.
const ASK_AGAIN_WAITS_MS: [i64; 5] = [5_000, 15_000, 30_000, 60_000, 60_000];
/// Context of an attempt that repeats a failed send: its own id and when it is due.
const ASK_AGAIN: &str = "askAgain";
pub(super) const RESEAT_ATTEMPT: &str = "preStartSeatReseatAttempt";
const REFUSAL: &str = "preStartSeatRefusal";
const NOT_SENT: &str = "pinAdmissionRefused";

fn spending_wait_ended(attempt: &LlmAttemptRecord) -> bool {
    attempt
        .error_json
        .as_deref()
        .and_then(|raw| serde_json::from_str::<Value>(raw).ok())
        .and_then(|error| runner::SpendingWait::from_run_error(&error))
        .is_some()
}

#[derive(Clone, Copy)]
pub(crate) enum PreStartSeatRefusal {
    /// A service was away for a moment. The same model is asked again after a wait.
    AskAgain,
    SameModel,
    ReplaceModel,
    PinAdmission,
}

impl PreStartSeatRefusal {
    pub(super) fn record(self, error: &mut Value) {
        error[REFUSAL] = json!(match self {
            Self::AskAgain => ASK_AGAIN,
            Self::SameModel => "sameModel",
            Self::ReplaceModel => "replaceModel",
            Self::PinAdmission => NOT_SENT,
        });
    }

    pub(crate) fn of(attempt: &LlmAttemptRecord) -> Option<Self> {
        if attempt.state != LlmAttemptState::Failed {
            return None;
        }
        let error: Value = serde_json::from_str(attempt.error_json.as_deref()?).ok()?;
        match error[REFUSAL].as_str()? {
            ASK_AGAIN => Some(Self::AskAgain),
            "sameModel" => Some(Self::SameModel),
            "replaceModel" => Some(Self::ReplaceModel),
            NOT_SENT => Some(Self::PinAdmission),
            _ => None,
        }
    }
}

pub(super) fn review_seat(attempt: &LlmAttemptRecord) -> bool {
    attempt.phase == ConsultPhase::Fanout && member_slot(&attempt.subject_key).is_some()
}

pub(super) fn send_refusal(error: &LlmRunnerConsumerError) -> Option<PreStartSeatRefusal> {
    if runner::refusal_rule::spending_placement_consumer_error(error) {
        return None;
    }
    let LlmRunnerConsumerError::Module {
        method,
        code,
        detail,
        ..
    } = error
    else {
        return None;
    };
    if runner::refusal_rule::daemon_route_refusal(method, code)
        || runner::refusal_rule::routing_gave_no_answer(code, detail.as_ref())
        || matches!(
            code.as_str(),
            "host_refused"
                | "routing_unavailable"
                | "transport"
                | "unknown_send"
                | "concurrency_full"
        )
        || detail.as_ref().is_some_and(has_account_wait_hint)
    {
        return None;
    }
    if account_refusal(code) || code == "no_route" || detail.as_ref().is_some_and(account_error) {
        Some(PreStartSeatRefusal::SameModel)
    } else if runner::is_permanent_send_refusal(error) {
        Some(PreStartSeatRefusal::ReplaceModel)
    } else {
        None
    }
}

pub(super) fn timed_send_route_wait(
    code: &str,
    detail: Option<&Value>,
    now: i64,
    deadline: i64,
    probes: i64,
) -> Option<routing_wait::RoutingWait> {
    use cortexkit_role_routing::errors::{Refusal, RefusalCode};
    let detail = detail?;
    let detail = match code {
        "no_route" => detail,
        "account_selection_refused" if detail["routing_code"] == "no_route" => {
            detail.get("routing_detail").unwrap_or(detail)
        }
        _ => return None,
    };
    let refusal = Refusal::with(RefusalCode::NoRoute, "", detail);
    routing_wait::RoutingWait::select_after(
        &prefrontal_base::routing_cooldown::v1_select_refusal_error(&refusal),
        now,
        deadline,
        probes,
    )
}

/// Whether a run that did no work ended with a refusal that allows the same send
/// again. A refused account keeps its own recovery, even inside such an error.
fn asks_for_a_resend(error: &Value) -> bool {
    runner::refusal_rule::admission_run_refusal(error).is_some_and(|refusal| {
        runner::refusal_rule::retryable_refusal_code(&refusal.code)
            && !runner::refusal_rule::wait_refusal_code(&refusal.code)
    }) && !account_error(error)
}

/// `repeatable` is false when the attempt already took an earlier turn in its
/// session, or when the error was recorded as a rate limit or quota wall.
pub(super) fn run_refusal(error: Option<&Value>, repeatable: bool) -> Option<PreStartSeatRefusal> {
    if let Some(error) = error {
        if runner::refusal_rule::spending_placement_run_error(error) {
            return None;
        }
        if repeatable && asks_for_a_resend(error) {
            return Some(PreStartSeatRefusal::AskAgain);
        }
        if has_account_wait_hint(error)
            || error_codes(error).any(|code| matches!(code, "host_refused" | "concurrency_full"))
            || matches!(
                error["class"].as_str(),
                Some("handover_failed" | "transport")
            )
            || prefrontal_core::manager::error_classifier::is_transient_connection_error(
                error["provider_code"]
                    .as_str()
                    .or(error["code"].as_str())
                    .unwrap_or_default(),
                error["message"].as_str().unwrap_or_default(),
            )
        {
            return None;
        }
        if account_error(error) {
            return Some(PreStartSeatRefusal::SameModel);
        }
    }
    Some(PreStartSeatRefusal::ReplaceModel)
}

/// The same rule for the spec work that isn't a review seat: a round merge, a
/// mint-only merge, a ruling application or a targeted evidence gather. Every other
/// refusal of theirs stays with their phase driver.
pub(super) fn spec_leg_refusal(
    attempt: &LlmAttemptRecord,
    error: Option<&Value>,
    repeatable: bool,
) -> Option<PreStartSeatRefusal> {
    (repeatable
        && matches!(attempt.phase, ConsultPhase::Fanout | ConsultPhase::Merge)
        && error.is_some_and(asks_for_a_resend))
    .then_some(PreStartSeatRefusal::AskAgain)
}

/// When the model of this failed attempt is asked again. `None` if its failure
/// doesn't allow a repeat, or if every wait in a row has been used.
///
/// Both the count and the time come from stored attempts, listed oldest first, so
/// a restart changes neither. Any other outcome of the same model ends the row.
pub(crate) fn ask_again_at<'a>(
    attempts: impl DoubleEndedIterator<Item = &'a LlmAttemptRecord>,
    failed: &LlmAttemptRecord,
) -> Option<i64> {
    let asks_again = |attempt: &LlmAttemptRecord| {
        matches!(
            PreStartSeatRefusal::of(attempt),
            Some(PreStartSeatRefusal::AskAgain)
        )
    };
    if !asks_again(failed) {
        return None;
    }
    let failures = attempts
        .rev()
        .skip_while(|attempt| attempt.attempt_id != failed.attempt_id)
        .filter(|attempt| {
            attempt.phase == failed.phase
                && attempt.round == failed.round
                && attempt.subject_key == failed.subject_key
                // An unsent attempt replaced for its changed tools was never refused.
                && attempt.state != LlmAttemptState::Superseded
        })
        .take_while(|attempt| asks_again(attempt))
        .count();
    let index = failures.checked_sub(1)?;
    let wait = if spending_wait_ended(failed) {
        ASK_AGAIN_WAITS_MS[index.min(ASK_AGAIN_WAITS_MS.len() - 1)]
    } else {
        *ASK_AGAIN_WAITS_MS.get(index)?
    };
    Some(
        failed
            .settled_at
            .unwrap_or(failed.next_action_at)
            .saturating_add(wait),
    )
}

/// When this attempt could first be sent. One that repeats a failed send waits
/// after it is created, and that wait must not use up the time its setup gets.
pub(super) fn first_send_at(attempt: &LlmAttemptRecord) -> i64 {
    let marker = &repository_session::context(attempt)[ASK_AGAIN];
    marker["dueAt"]
        .as_i64()
        .filter(|_| marker["attemptId"] == attempt.attempt_id)
        .map_or(attempt.created_at, |due| due.max(attempt.created_at))
}

/// Forget the refused send, so that dispatch gets a new account decision from
/// routing and makes a new send instead of following the old one.
fn forget_send(context: &mut Value) {
    if let Some(context) = context.as_object_mut() {
        for key in [
            "decisionId",
            "decisionID",
            "decisionSurface",
            "project_id",
            "brocaSend",
            "routingWaitBudget",
            ASK_AGAIN,
        ] {
            context.remove(key);
        }
    }
}

fn error_codes(error: &Value) -> impl Iterator<Item = &str> {
    ["code", "provider_code", "providerCode", "routing_code"]
        .into_iter()
        .filter_map(|field| error[field].as_str())
}

fn account_error(error: &Value) -> bool {
    account_login_error(error)
        || error_codes(error).any(account_refusal)
        || error
            .get("detail")
            .is_some_and(|detail| error_codes(detail).any(account_refusal))
}

fn account_login_error(error: &Value) -> bool {
    error_codes(error).any(account_login_refusal)
        || runner::credential_refusal::credential_refusal_kind(error).is_some()
        || error
            .get("detail")
            .is_some_and(|detail| error_codes(detail).any(account_login_refusal))
}

fn account_refusal(code: &str) -> bool {
    routing_wait::account_refusal_code(code)
        || runner::refusal_rule::account_wait_code(code)
        || code == "quota_exhausted"
}

pub(super) fn account_login_refusal(code: &str) -> bool {
    runner::is_billing_wall_code(code)
        || matches!(
            code,
            "account_unservable"
                | "account_not_authorized"
                | "credential_billing_exhausted"
                | "credential_unentitled"
                | "credentials_unavailable"
                | "credential_unavailable"
                | "invalid_api_key"
                | "authentication_error"
                | "access_terminated_error"
                | "credit_insufficient"
        )
}

pub(super) fn account_send_refusal(error: &LlmRunnerConsumerError) -> Option<Value> {
    if runner::refusal_rule::spending_placement_consumer_error(error) {
        return None;
    }
    let LlmRunnerConsumerError::Module { method, detail, .. } = error else {
        return None;
    };
    if method != runner::OP_SESSION_SEND || !runner::is_permanent_send_refusal(error) {
        return None;
    }
    let mut evidence = llm_runner_error_value(error);
    if let Some(detail) = detail {
        evidence["detail"] = detail.clone();
    }
    (!has_account_wait_hint(&evidence) && account_login_error(&evidence)).then_some(evidence)
}

fn has_account_wait_hint(error: &Value) -> bool {
    [
        "reset_at_ms",
        "resets_at_ms",
        "retry_after_s",
        "retry_after_secs",
        "retry_after_ms",
    ]
    .into_iter()
    .any(|field| error[field].as_f64().is_some_and(|time| time > 0.0))
        || error["reason"] == routing_wait::CONCURRENCY_FULL
        || ["routing_detail", "detail"]
            .into_iter()
            .any(|field| error.get(field).is_some_and(has_account_wait_hint))
}

/// A send or run refused its account, with no reset time to wait for. Broca's
/// final account-selection wrapper is not enough on its own: the nested routing
/// code must identify an account failure, not a model or request refusal.
pub(crate) fn account_refused_attempt(error_json: Option<&str>) -> bool {
    let Some(error) = error_json.and_then(|raw| serde_json::from_str::<Value>(raw).ok()) else {
        return false;
    };
    let provider = error
        .get("provider")
        .filter(|provider| provider.is_object())
        .unwrap_or(&error);
    if error["code"] == runner::refusal_rule::SPENDING_PLACEMENT_CHANGED
        || runner::refusal_rule::spending_placement_run_error(provider)
    {
        return false;
    }
    !has_account_wait_hint(provider) && account_login_error(provider)
}

fn same_round_reseat(attempt: &LlmAttemptRecord) -> bool {
    repository_session::context(attempt)[RESEAT_ATTEMPT] == attempt.attempt_id
}

impl CampaignService {
    pub(crate) async fn reseat_review_seat(
        &self,
        ports: Arc<dyn CampaignPorts>,
        preparation: &mut SeatPreparation<'_>,
        members: &[Option<PanelMember>],
        slot: usize,
        attempts: &[&LlmAttemptRecord],
        refused: &LlmAttemptRecord,
        refusal: PreStartSeatRefusal,
    ) -> Result<bool, ManagerOpError> {
        let snapshot = preparation.snapshot;
        if let Some(at) = ask_again_at(attempts.iter().copied(), refused) {
            if spending_wait_ended(refused) {
                self.repeat_spending_wait_attempt(ports.as_ref(), &snapshot.consult, refused, at)?;
            } else {
                self.prepare_same_model_review_reseat(ports.as_ref(), refused, Some(at))?;
            }
            return Ok(true);
        }
        // Count re-seats from the stored attempts. If routing refused the same
        // model before dispatch, selecting a replacement uses that same allowance.
        // A send repeated after a short gap has its own allowance: only the last
        // attempt of such a row counts here.
        let used = attempts
            .iter()
            .filter(|attempt| {
                same_round_reseat(attempt)
                    && !matches!(
                        PreStartSeatRefusal::of(attempt),
                        Some(PreStartSeatRefusal::PinAdmission)
                    )
                    && ask_again_at(attempts.iter().copied(), attempt).is_none()
            })
            .count();
        if used >= RESEAT_LIMIT {
            return Ok(false);
        }
        if matches!(refusal, PreStartSeatRefusal::SameModel) {
            self.prepare_same_model_review_reseat(ports.as_ref(), refused, None)?;
            return Ok(true);
        }
        let panel = crate::consult::panel_seating::input(
            &snapshot.consult.consult_id,
            snapshot
                .panel_round
                .as_ref()
                .ok_or_else(|| ManagerOpError::corrupt("fanout has no panel"))?,
        );
        let families = members
            .iter()
            .enumerate()
            .filter(|(other, _)| *other != slot)
            .filter_map(|(_, other)| other.as_ref()?.family.clone())
            .collect();
        let (replacement, _, _) = self
            .select_member_replacement(
                ports.as_ref(),
                snapshot,
                &panel,
                slot,
                members,
                &families,
                (snapshot.consult.kind == ConsultKind::Verdict).then_some(preparation.panel_rounds),
                &preparation.replacements,
            )
            .await?;
        let member = members[slot].as_ref().expect("called for an occupied seat");
        let Some(mut spare) = replacement.filter(|spare| spare.route_key != member.route_key)
        else {
            return Ok(false);
        };
        spare.temperature = member.temperature;
        let submit_tool = snapshot.consult.kind == ConsultKind::Spec
            || self.panel_runner_supports_submit(&spare).await;
        self.prepare_member_attempt_in_visit(
            ports,
            preparation,
            slot,
            &spare,
            Some(&refused.subject_key),
            1,
            submit_tool,
        )
        .await?;
        Ok(true)
    }

    fn repeat_spending_wait_attempt(
        &self,
        ports: &dyn CampaignPorts,
        consult: &prefrontal_core::consult::ConsultRecord,
        failed: &LlmAttemptRecord,
        at: i64,
    ) -> Result<(), ManagerOpError> {
        let mut predecessor = failed.clone();
        let mut context = repository_session::context(failed);
        forget_send(&mut context);
        context[ASK_AGAIN] =
            json!({"attemptId": next_replacement_attempt_id(&failed.attempt_id), "dueAt": at});
        predecessor.registry_context_json = Some(context.to_string());
        self.create_same_strike_replacement(
            ports,
            consult,
            &predecessor,
            "{}",
            now_ms(),
            Some(at),
        )?;
        ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait);
        self.kick_consult(ports, failed.consult_id.clone());
        Ok(())
    }

    /// `ask_again_at` is set when the refused send is only repeated after a wait.
    fn prepare_same_model_review_reseat(
        &self,
        ports: &dyn CampaignPorts,
        refused: &LlmAttemptRecord,
        ask_again_at: Option<i64>,
    ) -> Result<(), ManagerOpError> {
        let frozen = ports
            .store()
            .get_llm_attempt_payload(&refused.attempt_id)
            .map_err(ManagerOpError::store)?
            .ok_or_else(|| {
                ManagerOpError::corrupt(format!(
                    "frozen payload is missing for attempt {}",
                    refused.attempt_id
                ))
            })?;
        let mut payload: Value = serde_json::from_str(&frozen)
            .map_err(|error| ManagerOpError::corrupt(error.to_string()))?;
        let mut context = repository_session::context(refused);
        // Keep the session's prompt and tools, but not the credential.
        forget_send(&mut context);
        context[repository_session::SESSION_SCOPE] = if repository_session::needs_scope(refused) {
            json!("continued")
        } else {
            json!(false)
        };
        if let Some(payload) = payload.as_object_mut() {
            payload.remove("auth");
        }
        if let Some(model) = payload["model"].as_object_mut() {
            model.remove("auth");
            if let Some(runner) = model.get_mut("runner").and_then(Value::as_object_mut) {
                runner.remove("auth");
            }
        }
        let attempt_id = next_replacement_attempt_id(&refused.attempt_id);
        let send_id = format!("send-{attempt_id}");
        match ask_again_at {
            // Repeating a send isn't a re-seat, but it can repeat the send of one.
            Some(at) => {
                context[ASK_AGAIN] = json!({"attemptId": attempt_id, "dueAt": at});
                if same_round_reseat(refused) {
                    context[RESEAT_ATTEMPT] = json!(attempt_id);
                }
            }
            None => context[RESEAT_ATTEMPT] = json!(attempt_id),
        }
        payload["send_id"] = json!(send_id);
        let send_payload_json = payload.to_string();
        let now = now_ms();
        let input = PrepareLlmAttemptInput {
            attempt_id,
            consult_id: refused.consult_id.clone(),
            phase: refused.phase,
            round: refused.round,
            subject_key: refused.subject_key.clone(),
            attempt_n: refused.attempt_n,
            input_evidence_watermark: refused.input_evidence_watermark,
            payload_digest: payload_digest(&send_payload_json)
                .map_err(|error| ManagerOpError::corrupt(error.to_string()))?,
            send_payload_json,
            registry_context_json: Some(context.to_string()),
            session_id: refused.session_id.clone(),
            send_id,
            next_action_at: ask_again_at.unwrap_or(now),
        };
        ports
            .store()
            .retry_failed_provider_attempt(&refused.attempt_id, &input, now)
            .map_err(ManagerOpError::store)?;
        if ask_again_at.is_some() {
            ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait);
        }
        self.kick_consult(ports, refused.consult_id.clone());
        Ok(())
    }

    /// Repeat the last failed send of a spec phase's work that isn't a review seat,
    /// at the same attempt number and on the same model. Returns whether the phase
    /// has to wait for it.
    pub(crate) fn ask_spec_leg_again(
        &self,
        ports: &dyn CampaignPorts,
        snapshot: &ConsultSnapshot,
        phase: ConsultPhase,
    ) -> Result<bool, ManagerOpError> {
        let consult = &snapshot.consult;
        let Some(failed) = snapshot.attempts.iter().rev().find(|attempt| {
            attempt.phase == phase
                && attempt.round == consult.round
                && attempt.phase_epoch == consult.phase_epoch
                && !review_seat(attempt)
        }) else {
            return Ok(false);
        };
        let Some(at) = ask_again_at(snapshot.attempts.iter(), failed) else {
            return Ok(false);
        };
        let mut context = repository_session::context(failed);
        forget_send(&mut context);
        context[ASK_AGAIN] =
            json!({"attemptId": next_replacement_attempt_id(&failed.attempt_id), "dueAt": at});
        let mut predecessor = failed.clone();
        predecessor.registry_context_json = Some(context.to_string());
        self.create_same_strike_replacement(
            ports,
            consult,
            &predecessor,
            "{}",
            now_ms(),
            Some(at),
        )?;
        ports.rearm_recovery(RecoveryRearmSite::ConsultRoutingWait);
        Ok(true)
    }
}
