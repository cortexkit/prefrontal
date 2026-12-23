//! The bounded-reconcile decision logic (pure). When an effect's outcome is
//! uncertain (a `sent_pending` intent on a superseded connection, or an
//! `outcome_unknown` settle), the module reconciles it against real host state on a
//! bounded schedule instead of blindly re-running. This module is the DECISION half:
//! given a due intent and the result of a host-state probe, decide whether to settle
//! it, reschedule another probe, or terminalize it (so no intent is left
//! waiting forever). The host probe itself (session.list / transcript
//! read) is performed elsewhere; here we only decide.

use super::types::{EffectIntent, IntentOutcome};

/// Capped exponential backoff for reconcile re-probes, matching the shape used by
/// the transport reconnect backoff. Both `max_attempts` and an explicit
/// `reconcile_deadline` are hard bounds; reaching either closes the intent honestly.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconcileBackoff {
    pub base_ms: i64,
    pub cap_ms: i64,
    pub max_attempts: i64,
}

impl Default for ReconcileBackoff {
    fn default() -> Self {
        // ~1s, 2s, 4s, ... capped at 30s; up to 8 attempts before attempts-based stop.
        ReconcileBackoff {
            base_ms: 1_000,
            cap_ms: 30_000,
            max_attempts: 8,
        }
    }
}

impl ReconcileBackoff {
    /// The delay before the next probe given how many have already run. Capped
    /// exponential: base * 2^attempts, clamped to cap.
    pub fn delay_ms(&self, attempts: i64) -> i64 {
        if attempts <= 0 {
            return self.base_ms.min(self.cap_ms);
        }
        // Saturating shift; cap the exponent so 2^n cannot overflow i64.
        let shift = attempts.min(40) as u32;
        let scaled = self
            .base_ms
            .saturating_mul(1i64.checked_shl(shift).unwrap_or(i64::MAX));
        scaled.min(self.cap_ms)
    }
}

/// What a host-state probe learned about an uncertain effect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconcileProbe {
    /// The host state determines the outcome (e.g. create_session found exactly one
    /// validated matching session → Completed; a wake's transcript shows it landed).
    Resolved(IntentOutcome),
    /// The host state is ambiguous so far (e.g. 0 matching sessions yet): keep
    /// probing until the deadline.
    Unresolved,
    /// The host state is in genuine CONFLICT (e.g. >1 matching session, or the
    /// module mapping disagrees with the provider record): a deterministic
    /// terminal, never resolved by more probing (`dispatch_indeterminate`).
    Conflict { reason: String },
}

/// The decided next action for a reconciling intent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconcileAction {
    /// Known admission is owned by the run-status observer. No probe, retry or attempt budget.
    WaitOnRun,
    /// Settle the intent to a known outcome (CAS in the store).
    Settle(IntentOutcome),
    /// Probe again later; schedule the next attempt at this absolute timestamp.
    Reschedule { next_reconcile_at: i64 },
    /// Give up reconciling and terminalize with this reason. For a create this is
    /// `create_indeterminate` (the parent relaunches a NEW task: the module never
    /// auto-re-creates); for others it is `reconcile_exhausted`.
    Terminalize { reason: String },
}

/// The terminal reason for a create whose existence could not be confirmed within
/// the bound. The parent relaunches a NEW task; the module NEVER auto-re-creates (a
/// lost-ack create that was since renamed/deleted is indistinguishable from
/// never-created, so a re-create could duplicate).
pub const CREATE_INDETERMINATE: &str = "create_indeterminate";
/// The terminal reason for a non-create whose outcome could not be resolved in time.
pub const RECONCILE_EXHAUSTED: &str = "reconcile_exhausted";
/// The terminal reason for a wake (a notify or prompt that puts text in front of a session)
/// whose delivery could not be confirmed within the bound. It names the consequence rather
/// than only the mechanism, so every reader of the row (health, the sentinel, the retention
/// guard) can tell that nobody saw the wake.
pub const UNDELIVERED_RECONCILE_EXHAUSTED: &str = "undelivered_reconcile_exhausted";

/// Effect types whose success means text reached a session. A `terminal` row of one of
/// these types settled without delivery: nobody saw its content.
pub const WAKE_EFFECT_TYPES: [&str; 3] = ["notify_parent", "renudge_parent", "prompt_session"];

/// Whether an effect type is a wake (see [`WAKE_EFFECT_TYPES`]).
pub fn is_wake_effect_type(effect_type: &str) -> bool {
    WAKE_EFFECT_TYPES.contains(&effect_type)
}

fn exhausted_reason(effect_type: &str) -> String {
    if effect_type == "create_session" {
        CREATE_INDETERMINATE.to_string()
    } else if is_wake_effect_type(effect_type) {
        UNDELIVERED_RECONCILE_EXHAUSTED.to_string()
    } else {
        RECONCILE_EXHAUSTED.to_string()
    }
}

/// Decide what to do with a due intent given the probe result and the current time.
/// Pure: the caller performs the resulting store mutation (settle / bump / terminalize).
pub fn decide_reconcile(
    intent: &EffectIntent,
    probe: &ReconcileProbe,
    now: i64,
    backoff: &ReconcileBackoff,
) -> ReconcileAction {
    match probe {
        // Host state determined the outcome → settle, regardless of the deadline.
        ReconcileProbe::Resolved(outcome) => ReconcileAction::Settle(outcome.clone()),
        // A genuine conflict is terminal immediately; more probing cannot resolve it.
        ReconcileProbe::Conflict { reason } => ReconcileAction::Terminalize {
            reason: reason.clone(),
        },
        ReconcileProbe::Unresolved => {
            if intent.status == super::types::EffectStatus::WaitingOnRun {
                return ReconcileAction::WaitOnRun;
            }
            // An unreachable provider must not hold domain health degraded forever. The deadline
            // limits wall-clock age while the attempt cap remains authoritative even when a caller
            // supplied a distant deadline; reaching either bound closes the intent.
            let give_up = intent.reconcile_attempts >= backoff.max_attempts
                || intent
                    .reconcile_deadline
                    .is_some_and(|deadline| now >= deadline);
            if give_up {
                ReconcileAction::Terminalize {
                    reason: exhausted_reason(&intent.effect_type),
                }
            } else {
                ReconcileAction::Reschedule {
                    next_reconcile_at: now + backoff.delay_ms(intent.reconcile_attempts),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::effects::types::EffectStatus;

    fn intent(effect_type: &str, attempts: i64, deadline: Option<i64>) -> EffectIntent {
        EffectIntent {
            effect_id: "e1".into(),
            task_id: None,
            effect_type: effect_type.into(),
            target_session: None,
            owner_provider: "p1".into(),
            intent_epoch: 1,
            transport: None,
            payload_json: "{}".into(),
            status: EffectStatus::OutcomeUnknown,
            result_json: None,
            error_code: None,
            error_json: None,
            reconcile_attempts: attempts,
            next_reconcile_at: None,
            reconcile_deadline: deadline,
            terminal_reason: None,
            created_at: 0,
            settled_at: None,
        }
    }

    #[test]
    fn resolved_probe_settles_regardless_of_deadline() {
        // Even past the deadline, a resolved outcome wins (we learned the truth).
        let i = intent("create_session", 99, Some(10));
        let out = IntentOutcome::Completed {
            result_json: "{\"sessionId\":\"s\"}".into(),
        };
        let action = decide_reconcile(
            &i,
            &ReconcileProbe::Resolved(out.clone()),
            1_000,
            &ReconcileBackoff::default(),
        );
        assert_eq!(action, ReconcileAction::Settle(out));
    }

    #[test]
    fn a_run_owned_admission_never_exhausts_delivery_reconciliation() {
        let mut held = intent("prompt_session", 99, Some(1));
        held.status = EffectStatus::WaitingOnRun;
        assert_eq!(
            decide_reconcile(
                &held,
                &ReconcileProbe::Unresolved,
                600_000,
                &ReconcileBackoff::default()
            ),
            ReconcileAction::WaitOnRun
        );
        let done = IntentOutcome::Completed {
            result_json: "{}".into(),
        };
        assert_eq!(
            decide_reconcile(
                &held,
                &ReconcileProbe::Resolved(done.clone()),
                600_000,
                &ReconcileBackoff::default()
            ),
            ReconcileAction::Settle(done)
        );
    }

    #[test]
    fn conflict_terminalizes_immediately_with_its_reason() {
        let i = intent("create_session", 0, Some(10_000));
        let action = decide_reconcile(
            &i,
            &ReconcileProbe::Conflict {
                reason: "dispatch_indeterminate".into(),
            },
            1_000,
            &ReconcileBackoff::default(),
        );
        assert_eq!(
            action,
            ReconcileAction::Terminalize {
                reason: "dispatch_indeterminate".into()
            }
        );
    }

    #[test]
    fn unresolved_before_deadline_reschedules_with_backoff() {
        let i = intent("prompt_session", 2, Some(1_000_000));
        let backoff = ReconcileBackoff::default();
        let action = decide_reconcile(&i, &ReconcileProbe::Unresolved, 5_000, &backoff);
        // 2 attempts so far → delay = base*2^2 = 4000.
        assert_eq!(
            action,
            ReconcileAction::Reschedule {
                next_reconcile_at: 5_000 + 4_000
            }
        );
    }

    #[test]
    fn unresolved_past_deadline_terminalizes_create_as_create_indeterminate() {
        let i = intent("create_session", 1, Some(4_000));
        let action = decide_reconcile(
            &i,
            &ReconcileProbe::Unresolved,
            5_000,
            &ReconcileBackoff::default(),
        );
        assert_eq!(
            action,
            ReconcileAction::Terminalize {
                reason: CREATE_INDETERMINATE.into()
            }
        );
    }

    #[test]
    fn unresolved_past_deadline_terminalizes_noncreate_as_reconcile_exhausted() {
        let i = intent("abort_session", 1, Some(4_000));
        let action = decide_reconcile(
            &i,
            &ReconcileProbe::Unresolved,
            5_000,
            &ReconcileBackoff::default(),
        );
        assert_eq!(
            action,
            ReconcileAction::Terminalize {
                reason: RECONCILE_EXHAUSTED.into()
            }
        );
    }

    #[test]
    fn unresolved_past_deadline_terminalizes_a_wake_as_undelivered() {
        for effect_type in WAKE_EFFECT_TYPES {
            let i = intent(effect_type, 1, Some(4_000));
            let action = decide_reconcile(
                &i,
                &ReconcileProbe::Unresolved,
                5_000,
                &ReconcileBackoff::default(),
            );
            assert_eq!(
                action,
                ReconcileAction::Terminalize {
                    reason: UNDELIVERED_RECONCILE_EXHAUSTED.into()
                },
                "{effect_type} gave up without delivery and its reason must say so"
            );
        }
    }

    #[test]
    fn finalization_side_effects_terminalize_at_the_reconcile_cap() {
        for effect_type in ["abort_session", "discover_orphan"] {
            let intent = intent(effect_type, ReconcileBackoff::default().max_attempts, None);
            let action = decide_reconcile(
                &intent,
                &ReconcileProbe::Unresolved,
                5_000_000,
                &ReconcileBackoff::default(),
            );
            assert_eq!(
                action,
                ReconcileAction::Terminalize {
                    reason: RECONCILE_EXHAUSTED.into()
                },
                "{effect_type} must close honestly when its bounded reconciliation is exhausted"
            );
        }
    }

    #[test]
    fn unresolved_terminalizes_on_attempt_exhaustion_even_without_a_deadline() {
        // No deadline set, but attempts hit the cap → still terminates (no strand).
        let i = intent("prompt_session", 8, None);
        let action = decide_reconcile(
            &i,
            &ReconcileProbe::Unresolved,
            5_000,
            &ReconcileBackoff::default(),
        );
        assert_eq!(
            action,
            ReconcileAction::Terminalize {
                reason: UNDELIVERED_RECONCILE_EXHAUSTED.into()
            }
        );
    }

    #[test]
    fn backoff_is_capped() {
        let b = ReconcileBackoff {
            base_ms: 1_000,
            cap_ms: 30_000,
            max_attempts: 100,
        };
        assert_eq!(b.delay_ms(0), 1_000);
        assert_eq!(b.delay_ms(1), 2_000);
        assert_eq!(b.delay_ms(5), 30_000); // 32000 capped to 30000
        assert_eq!(b.delay_ms(50), 30_000); // no overflow
    }
}
