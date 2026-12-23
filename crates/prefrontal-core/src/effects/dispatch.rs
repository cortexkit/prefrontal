//! Decisions for settling runner effects, kept separate from transport and
//! storage so they can be evaluated without I/O.

use super::types::IntentOutcome;

/// A delayed reply from a previous connection cannot roll back the observed
/// provider epoch after the dispatcher has started sweeping older intents.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct EpochMirror {
    current: i64,
}

impl EpochMirror {
    pub fn new() -> Self {
        EpochMirror { current: 0 }
    }

    pub fn current(self) -> i64 {
        self.current
    }

    /// Non-consuming read of the current mirrored epoch (for a restart-before-seed comparison).
    pub fn current_epoch(&self) -> i64 {
        self.current
    }

    /// Fold in an observed epoch. Returns whether the mirror INCREASED (which is the
    /// signal to run the reconnect sweep over `sent_pending` intents below the new
    /// epoch). A stale lower observation is absorbed with no increase.
    pub fn observe(&mut self, observed_epoch: i64) -> bool {
        if observed_epoch > self.current {
            self.current = observed_epoch;
            true
        } else {
            false
        }
    }
}

/// Host/transport outcomes plus core-owned admission and pre-dispatch waits.
/// WaitingOnRun and Deferred are not HostEffectOutcome wire variants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DispatchOutcome {
    /// The host effect ran and returned a result body.
    Result { result_json: String },
    /// The host rejected the effect cleanly (it provably did not take effect).
    Terminal {
        error_code: Option<String>,
        error_json: Option<String>,
    },
    /// The effect MAY have run but the result was lost (an ambiguous failure, or the
    /// module's own call() returned outcome_unknown). Reconcile against host state.
    OutcomeUnknown,
    /// A steer was accepted into a named run; delivery waits for that run's accounting.
    WaitingOnRun { run_id: String },
    /// The effect was not sent. Retry preparation without spending the
    /// bounded budget for confirming a possibly delivered effect.
    Deferred { retry_at: i64 },
    /// The effect provably did NOT run (an unreachable live_server listener, or the
    /// transport's call never left the module). Safe to re-dispatch.
    NotSent,
    /// The daemon refused to route the effect to its runner. The owning workflow can wait.
    RunnerNotSent,
    /// A prompt to a running worker never reached the runner and was not queued for later delivery.
    SteerTransportNotSent,
}

impl DispatchOutcome {
    /// A stable label for the outcome class (observability / status surfaces).
    pub fn status_str(&self) -> &'static str {
        match self {
            DispatchOutcome::Result { .. } => "result",
            DispatchOutcome::Terminal { .. } => "terminal",
            DispatchOutcome::OutcomeUnknown => "outcome_unknown",
            DispatchOutcome::WaitingOnRun { .. } => "waiting_on_run",
            DispatchOutcome::Deferred { .. } => "deferred",
            DispatchOutcome::NotSent
            | DispatchOutcome::RunnerNotSent
            | DispatchOutcome::SteerTransportNotSent => "not_sent",
        }
    }
}

/// What the dispatcher does to the intent after `execute_effect` returns. Pure; the
/// caller performs the store mutation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettleDecision {
    /// CAS-settle the intent to this outcome (at the intent's stamped epoch).
    Settle(IntentOutcome),
    /// The effect provably did not run → retire this intent (`superseded`) so a fresh
    /// dispatch (a re-route to a serverUrl peer, a retry) starts clean. The module
    /// re-decides the effect; it does NOT silently auto-retry in place here.
    RetireForRedispatch,
    /// Keep the unsettled intent and retry preparation without counting an
    /// ambiguous delivery attempt.
    Defer { retry_at: i64 },
}

/// Map an `execute_effect` outcome onto the intent settle decision. `Result` and
/// `Terminal` and `OutcomeUnknown` are recorded against the intent (the last two
/// drive bounded reconcile); `NotSent` retires the intent for a clean re-dispatch.
/// `Deferred` only schedules another preparation attempt; no delivery is yet uncertain.
pub fn decide_settle(outcome: &DispatchOutcome) -> SettleDecision {
    match outcome {
        DispatchOutcome::Result { result_json } => {
            SettleDecision::Settle(IntentOutcome::Completed {
                result_json: result_json.clone(),
            })
        }
        DispatchOutcome::Terminal {
            error_code,
            error_json,
        } => SettleDecision::Settle(IntentOutcome::Terminal {
            error_code: error_code.clone(),
            error_json: error_json.clone(),
        }),
        DispatchOutcome::OutcomeUnknown => SettleDecision::Settle(IntentOutcome::OutcomeUnknown),
        DispatchOutcome::WaitingOnRun { run_id } => {
            SettleDecision::Settle(IntentOutcome::WaitingOnRun {
                run_id: run_id.clone(),
            })
        }
        DispatchOutcome::NotSent
        | DispatchOutcome::RunnerNotSent
        | DispatchOutcome::SteerTransportNotSent => SettleDecision::RetireForRedispatch,
        DispatchOutcome::Deferred { retry_at } => SettleDecision::Defer {
            retry_at: *retry_at,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_pre_dispatch_wait_does_not_settle_an_ambiguous_delivery() {
        assert_eq!(
            decide_settle(&DispatchOutcome::Deferred { retry_at: 1234 }),
            SettleDecision::Defer { retry_at: 1234 }
        );
    }
    #[test]
    fn a_confirmed_run_admission_is_not_an_unknown_transport_outcome() {
        assert_eq!(
            decide_settle(&DispatchOutcome::WaitingOnRun {
                run_id: "run-held".into()
            }),
            SettleDecision::Settle(IntentOutcome::WaitingOnRun {
                run_id: "run-held".into()
            })
        );
    }

    #[test]
    fn mirror_takes_max_and_a_stale_lower_observation_does_not_increase() {
        let mut m = EpochMirror::new();
        assert!(m.observe(5));
        // A response crossing the module's own reconnect delivers a lower epoch late.
        assert!(
            !m.observe(3),
            "a lower epoch is absorbed, no increase, no regression"
        );
        assert_eq!(m.current(), 5);
        // An equal epoch is not an increase.
        assert!(!m.observe(5));
        // A genuine reconnect raises it → sweep trigger.
        assert!(m.observe(6));
        assert_eq!(m.current(), 6);
    }

    #[test]
    fn result_settles_completed() {
        let d = decide_settle(&DispatchOutcome::Result {
            result_json: "{\"sessionId\":\"s\"}".into(),
        });
        assert_eq!(
            d,
            SettleDecision::Settle(IntentOutcome::Completed {
                result_json: "{\"sessionId\":\"s\"}".into()
            })
        );
    }

    #[test]
    fn terminal_settles_terminal_with_code() {
        let d = decide_settle(&DispatchOutcome::Terminal {
            error_code: Some("invalid_request".into()),
            error_json: None,
        });
        assert_eq!(
            d,
            SettleDecision::Settle(IntentOutcome::Terminal {
                error_code: Some("invalid_request".into()),
                error_json: None
            })
        );
    }

    #[test]
    fn outcome_unknown_settles_outcome_unknown_for_bounded_reconcile() {
        assert_eq!(
            decide_settle(&DispatchOutcome::OutcomeUnknown),
            SettleDecision::Settle(IntentOutcome::OutcomeUnknown)
        );
    }

    #[test]
    fn not_sent_retires_the_intent_for_a_clean_redispatch() {
        assert_eq!(
            decide_settle(&DispatchOutcome::NotSent),
            SettleDecision::RetireForRedispatch
        );
    }
}
