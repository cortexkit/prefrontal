//! The real reconcile `HostProbe`: REDRIVE-FIRST. When an intent is uncertain
//! (`outcome_unknown`), the cheapest, most authoritative probe is to re-issue the
//! SAME `effect_id` to the host. The plugin's durable Model-B dedup returns the
//! stored `done`/`terminal` result WITHOUT re-running the host I/O, so a redrive of
//! a landed effect resolves it, and a redrive of one that genuinely never ran is
//! still uncertain (keep probing on the bounded schedule).
//!
//! This is the GENERIC redrive that completes the bounded-reconcile loop for every
//! effect type. The create_session-specific FALLBACK is separate, because it depends on
//! that effect's payload: when a redrive is still uncertain because the plugin RESTARTED
//! and left its dedup row `executing`, the module enumerates `session.list` and matches
//! the title token (`create_reconcile_read`).
//!
//! Outcome mapping (host `DispatchOutcome` → `ReconcileProbe`):
//! - Result → Resolved(Completed): the dedup served the stored success.
//! - Terminal → Resolved(Terminal): the dedup served the stored rejection.
//! - OutcomeUnknown → Unresolved: still ambiguous (dedup row `executing` on a
//!   dead process, or a transient) → keep probing.
//! - NotSent → Unresolved: the redrive couldn't reach right now; the ORIGINAL
//!   effect's fate is unchanged, so this probe learned nothing → keep probing.
//!
//! One exception to the last rule: when the HOST itself answers `not_sent` for a wake
//! (a prompt that puts text in front of a session), the plugin has proven the wake never
//! landed (its stranded-claim probe read the transcript and found no copy) and has cleared
//! its dedup claim. Re-sending is then safe, and the probe re-sends once, immediately,
//! instead of letting the wake wait out the backoff and possibly the attempt cap. A
//! `not_sent` from the transport (the call never reached the host) proves nothing new and
//! is not re-sent here; creates are never re-sent (a lost-ack create cannot be told apart
//! from one that was never made).

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;

use prefrontal_core::effects::types::{EffectIntent, IntentOutcome};
use prefrontal_core::effects::{is_wake_effect_type, DispatchOutcome, ReconcileProbe};

use crate::reconcile_driver::ReconcileDriverError;

/// One host call of a redrive: the host's outcome, and whether the host itself produced it
/// (as opposed to the transport reporting that the call never reached the host).
pub struct RedriveReply {
    pub outcome: DispatchOutcome,
    pub answered_by_host: bool,
}

/// Issues one redrive call for an intent. Split from the host-backed probe so the re-send rule in
/// [`redrive_resending_proven_absent`] is tested against a scripted host.
pub trait RedriveCall {
    fn redrive(
        &mut self,
        intent: &EffectIntent,
    ) -> impl std::future::Future<Output = Result<RedriveReply, ReconcileDriverError>> + Send;
}

/// Whether a redrive reply proves a wake never landed, so it is sent again at once (see the
/// module doc).
pub fn resend_after_redrive(
    effect_type: &str,
    reply_outcome: &DispatchOutcome,
    answered_by_host: bool,
) -> bool {
    answered_by_host
        && matches!(reply_outcome, DispatchOutcome::NotSent)
        && is_wake_effect_type(effect_type)
}

/// Redrive an intent, re-sending a wake exactly once when the first reply proves it never
/// landed. The re-send is an ordinary dispatch of the same effect id: the plugin cleared its
/// claim, so it claims afresh and sends. Whatever the re-send returns is the probe result; a
/// second `not_sent` is not re-sent again here and waits for the next reconcile pass.
pub async fn redrive_resending_proven_absent<C: RedriveCall>(
    call: &mut C,
    intent: &EffectIntent,
) -> Result<DispatchOutcome, ReconcileDriverError> {
    let first = call.redrive(intent).await?;
    if !resend_after_redrive(&intent.effect_type, &first.outcome, first.answered_by_host) {
        return Ok(first.outcome);
    }
    eprintln!(
        "[{PREFRONTAL_MODULE_ID}] wake {} ({}) proven undelivered by its host; re-sending once",
        intent.effect_id, intent.effect_type
    );
    Ok(call.redrive(intent).await?.outcome)
}

/// Pure mapping of a redrive `DispatchOutcome` onto a `ReconcileProbe` (see the
/// module doc). Split out so the mapping is unit-tested without a wire.
pub fn map_redrive_outcome(outcome: DispatchOutcome) -> ReconcileProbe {
    if crate::effect_dispatch::answer_delivery_pending(&outcome) {
        return ReconcileProbe::Unresolved;
    }
    match outcome {
        DispatchOutcome::WaitingOnRun { run_id } => {
            ReconcileProbe::Resolved(IntentOutcome::WaitingOnRun { run_id })
        }
        DispatchOutcome::Result { result_json } => {
            ReconcileProbe::Resolved(IntentOutcome::Completed { result_json })
        }
        DispatchOutcome::Terminal {
            error_code,
            error_json,
        } => ReconcileProbe::Resolved(IntentOutcome::Terminal {
            error_code,
            error_json,
        }),
        // Both ambiguous-after-redrive cases keep the intent on the bounded schedule;
        // the driver terminalizes it on deadline/attempt exhaustion so it never strands.
        DispatchOutcome::OutcomeUnknown
        | DispatchOutcome::NotSent
        | DispatchOutcome::RunnerNotSent
        | DispatchOutcome::SteerTransportNotSent
        | DispatchOutcome::Deferred { .. } => ReconcileProbe::Unresolved,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_redriven_result_resolves_to_completed() {
        let p = map_redrive_outcome(DispatchOutcome::Result {
            result_json: "{\"sessionId\":\"s\"}".into(),
        });
        assert_eq!(
            p,
            ReconcileProbe::Resolved(IntentOutcome::Completed {
                result_json: "{\"sessionId\":\"s\"}".into()
            })
        );
    }

    #[test]
    fn a_redriven_terminal_resolves_to_terminal() {
        let p = map_redrive_outcome(DispatchOutcome::Terminal {
            error_code: Some("attachment_missing".into()),
            error_json: Some("{\"message\":\"ENOENT att_deadbeef\"}".into()),
        });
        assert_eq!(
            p,
            ReconcileProbe::Resolved(IntentOutcome::Terminal {
                error_code: Some("attachment_missing".into()),
                error_json: Some("{\"message\":\"ENOENT att_deadbeef\"}".into())
            })
        );
    }

    #[test]
    fn an_ambiguous_redrive_stays_unresolved() {
        assert_eq!(
            map_redrive_outcome(DispatchOutcome::OutcomeUnknown),
            ReconcileProbe::Unresolved
        );
    }

    /// A host that answers each redrive from a script and counts the calls.
    struct ScriptedHost {
        replies: std::collections::VecDeque<RedriveReply>,
        calls: usize,
    }

    impl ScriptedHost {
        fn new(replies: Vec<(DispatchOutcome, bool)>) -> Self {
            Self {
                replies: replies
                    .into_iter()
                    .map(|(outcome, answered_by_host)| RedriveReply {
                        outcome,
                        answered_by_host,
                    })
                    .collect(),
                calls: 0,
            }
        }
    }

    impl RedriveCall for ScriptedHost {
        async fn redrive(
            &mut self,
            _intent: &EffectIntent,
        ) -> Result<RedriveReply, ReconcileDriverError> {
            self.calls += 1;
            self.replies
                .pop_front()
                .ok_or_else(|| ReconcileDriverError::Probe("script exhausted".into()))
        }
    }

    fn intent(effect_type: &str) -> EffectIntent {
        EffectIntent {
            effect_id: "e1".into(),
            task_id: None,
            effect_type: effect_type.into(),
            target_session: Some("ses_target".into()),
            owner_provider: "p1".into(),
            intent_epoch: 1,
            transport: None,
            payload_json: "{}".into(),
            status: prefrontal_core::effects::types::EffectStatus::OutcomeUnknown,
            result_json: None,
            error_code: None,
            error_json: None,
            reconcile_attempts: 3,
            next_reconcile_at: None,
            reconcile_deadline: None,
            terminal_reason: None,
            created_at: 0,
            settled_at: None,
        }
    }

    fn delivered() -> DispatchOutcome {
        DispatchOutcome::Result {
            result_json: "{}".into(),
        }
    }

    #[tokio::test]
    async fn a_wake_proven_absent_by_its_host_is_re_sent_once_and_settles_on_the_re_send() {
        for effect_type in ["prompt_session", "notify_parent", "renudge_parent"] {
            let mut host =
                ScriptedHost::new(vec![(DispatchOutcome::NotSent, true), (delivered(), true)]);
            let outcome = redrive_resending_proven_absent(&mut host, &intent(effect_type))
                .await
                .unwrap();
            assert_eq!(
                host.calls, 2,
                "{effect_type}: one probe plus exactly one re-send"
            );
            assert_eq!(
                map_redrive_outcome(outcome),
                ReconcileProbe::Resolved(IntentOutcome::Completed {
                    result_json: "{}".into()
                })
            );
        }
    }

    #[tokio::test]
    async fn a_wake_found_delivered_is_not_re_sent() {
        let mut host = ScriptedHost::new(vec![(delivered(), true), (delivered(), true)]);
        let outcome = redrive_resending_proven_absent(&mut host, &intent("prompt_session"))
            .await
            .unwrap();
        assert_eq!(host.calls, 1);
        assert_eq!(outcome, delivered());
    }

    #[tokio::test]
    async fn a_wake_still_ambiguous_is_not_re_sent() {
        let mut host = ScriptedHost::new(vec![
            (DispatchOutcome::OutcomeUnknown, true),
            (delivered(), true),
        ]);
        let outcome = redrive_resending_proven_absent(&mut host, &intent("prompt_session"))
            .await
            .unwrap();
        assert_eq!(host.calls, 1);
        assert_eq!(map_redrive_outcome(outcome), ReconcileProbe::Unresolved);
    }

    #[tokio::test]
    async fn a_transport_not_sent_is_not_proof_of_absence() {
        let mut host =
            ScriptedHost::new(vec![(DispatchOutcome::NotSent, false), (delivered(), true)]);
        redrive_resending_proven_absent(&mut host, &intent("notify_parent"))
            .await
            .unwrap();
        assert_eq!(host.calls, 1);
    }

    #[tokio::test]
    async fn a_create_answered_not_sent_is_never_re_sent() {
        let mut host =
            ScriptedHost::new(vec![(DispatchOutcome::NotSent, true), (delivered(), true)]);
        redrive_resending_proven_absent(&mut host, &intent("create_session"))
            .await
            .unwrap();
        assert_eq!(host.calls, 1);
    }

    #[tokio::test]
    async fn a_re_send_answered_not_sent_again_is_not_re_sent_a_second_time() {
        let mut host = ScriptedHost::new(vec![
            (DispatchOutcome::NotSent, true),
            (DispatchOutcome::NotSent, true),
            (delivered(), true),
        ]);
        let outcome = redrive_resending_proven_absent(&mut host, &intent("prompt_session"))
            .await
            .unwrap();
        assert_eq!(host.calls, 2);
        assert_eq!(map_redrive_outcome(outcome), ReconcileProbe::Unresolved);
    }

    #[test]
    fn a_not_sent_redrive_learned_nothing_and_stays_unresolved() {
        // The original effect's fate is unchanged by a redrive that couldn't reach.
        assert_eq!(
            map_redrive_outcome(DispatchOutcome::NotSent),
            ReconcileProbe::Unresolved
        );
    }
}
