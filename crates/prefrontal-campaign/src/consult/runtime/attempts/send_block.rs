use super::*;
use std::collections::BTreeSet;

const MAX_SAME_SEND_BLOCKS: u32 = 8;

#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, serde::Deserialize, serde::Serialize)]
struct Cause {
    code: String,
    detail: String,
}

impl Cause {
    fn same_blocker(&self, other: &Self) -> bool {
        // Runner errors can name a different request channel on each retry.
        self.code == other.code
            && (self.code == "runner_unavailable" || self.detail == other.detail)
    }
}

#[derive(serde::Deserialize, serde::Serialize)]
struct SendBlock {
    attempt_id: String,
    cause: Cause,
    count: u32,
    retry_at: i64,
    probe: i64,
    warned: BTreeSet<Cause>,
    exhausted_at: Option<i64>,
}

impl SendBlock {
    fn read(attempt: &LlmAttemptRecord) -> Option<Self> {
        let context: Value =
            serde_json::from_str(attempt.registry_context_json.as_deref()?).ok()?;
        let block: Self = serde_json::from_value(context["preparedSendBlock"].clone()).ok()?;
        // A successor may inherit the context, but never its predecessor's retry history.
        (block.attempt_id == attempt.attempt_id).then_some(block)
    }
}

pub(super) fn exhausted_send_block_in_cancellation(attempt: &LlmAttemptRecord) -> bool {
    SendBlock::read(attempt)
        .and_then(|block| block.exhausted_at)
        .is_some_and(|at| attempt.cancel_requested_at == Some(at))
}

impl CampaignService {
    pub(in crate::consult::runtime) fn defer_blocked_prepared_send(
        &self,
        ports: &dyn CampaignPorts,
        attempt: &LlmAttemptRecord,
        code: &str,
        detail: String,
        now: i64,
    ) {
        let previous = SendBlock::read(attempt);
        let cause = Cause {
            code: code.into(),
            detail,
        };
        // A different cause or a reschedule by another retry path breaks the streak.
        let prior_count = previous.as_ref().map_or(0, |block| {
            if block.cause.same_blocker(&cause)
                && block.probe == attempt.probe_attempts
                && block.retry_at == attempt.next_action_at
            {
                block.count
            } else {
                0
            }
        });
        let count = prior_count.saturating_add(1);
        let exhausted = count >= MAX_SAME_SEND_BLOCKS;
        // Even when stopping immediately, leave a backoff in case the terminal write fails.
        let retry_at = now.saturating_add(1_000_i64 << prior_count.min(6));
        let mut warned = previous.map(|block| block.warned).unwrap_or_default();
        let first_for_cause = !warned.iter().any(|known| known.same_blocker(&cause));
        if first_for_cause {
            warned.insert(cause.clone());
        }
        let block = SendBlock {
            attempt_id: attempt.attempt_id.clone(),
            cause,
            count,
            retry_at,
            probe: attempt.probe_attempts.saturating_add(1),
            warned,
            exhausted_at: exhausted.then_some(now),
        };
        let write = ports.store().defer_prepared_attempt_for_send_block(
            attempt,
            &serde_json::to_string(&block).expect("send block serializes"),
            retry_at,
        );
        let recorded = matches!(write, Ok(true));
        attempt_write_applied(&attempt.attempt_id, "record prepared send block", write);
        if !recorded {
            return;
        }
        if first_for_cause {
            log_prepared_attempt_deferred(attempt, retry_at, &block.cause.detail);
        }
        if !exhausted {
            return;
        }

        let current = match ports.store().get_llm_attempt_lean(&attempt.attempt_id) {
            Ok(Some(current)) if current.state == LlmAttemptState::Prepared => current,
            Ok(_) => return,
            Err(error) => {
                report_unknown_consult_read("send block exhaustion", &attempt.consult_id, &error);
                return;
            }
        };
        // A journaled send may still produce an answer even if it can't be dispatched again.
        let (action, outcome) = if runner_outage::unsent(&current) {
            let error = json!({"code": block.cause.code, "detail": block.cause.detail});
            (
                "fail blocked prepared send",
                ports
                    .store()
                    .fail_llm_attempt_send(&attempt.attempt_id, &error.to_string(), now),
            )
        } else {
            (
                "cancel blocked prepared send",
                ports.store().begin_canceling(&current, now),
            )
        };
        let settled = matches!(outcome, Ok(FenceOutcome::Applied(_)));
        attempt_write_applied(&attempt.attempt_id, action, outcome);
        if settled {
            self.kick_consult(ports, attempt.consult_id.clone());
        }
    }
}
