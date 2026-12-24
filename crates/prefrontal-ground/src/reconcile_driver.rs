//! Shared host probing and store transitions for effect reconciliation.
//!
//! The runtime owns the per-provider reconcile loop and applies its decisions
//! through `apply_action`. A bounded pass is compiled only for unit tests, where
//! scripted probes exercise the pure decision with real store transitions.
//!
//! The PROBE is a redrive first: re-issue the same effect_id to the plugin, whose
//! durable dedup returns the stored `done`/`terminal` result without re-running the
//! host I/O. A host-state read (session.list / transcript) is only the fallback for
//! the plugin-RESTARTED case, where the dedup row was left `executing` by the dead
//! process. Both are modelled behind `HostProbe`.

use prefrontal_core::effects::store::{EffectStore, SettleOutcome};
use prefrontal_core::effects::types::{EffectIntent, EffectStatus, IntentOutcome};
#[cfg(test)]
use prefrontal_core::effects::{decide_reconcile, ReconcileBackoff};
use prefrontal_core::effects::{ReconcileAction, ReconcileProbe};

/// Probes the host for the true outcome of an uncertain effect. The real impl
/// redrives through the reconnected `HostConsumer` (dedup serves the stored result)
/// and falls back to a host-state read; faked in tests.
pub trait HostProbe {
    fn probe(
        &mut self,
        intent: &EffectIntent,
    ) -> impl std::future::Future<Output = Result<ReconcileProbe, ReconcileDriverError>> + Send;
}

#[derive(Debug)]
pub enum ReconcileDriverError {
    Store(String),
    Probe(String),
}

impl std::fmt::Display for ReconcileDriverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReconcileDriverError::Store(m) => write!(f, "reconcile store: {m}"),
            ReconcileDriverError::Probe(m) => write!(f, "reconcile probe: {m}"),
        }
    }
}

impl std::error::Error for ReconcileDriverError {}

/// What one reconcile pass did to one intent (for the loop's bookkeeping + tests).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReconcileStep {
    WaitingOnRun,
    /// Resolved to a terminal outcome (or terminalized with a give-up reason).
    Resolved,
    /// Rescheduled for a later probe.
    Rescheduled,
    /// The store CAS was lost to a concurrent pass; left for that pass to finish.
    Lost,
}

/// Unit-test harness for probing and applying decisions over due intents.
/// The runtime owns its per-provider reconcile loop and uses `apply_action` directly.
#[cfg(test)]
async fn run_reconcile_pass<S, P>(
    store: &S,
    probe: &mut P,
    backoff: &ReconcileBackoff,
    now: i64,
    limit: i64,
) -> Result<Vec<(String, ReconcileStep)>, ReconcileDriverError>
where
    S: EffectStore,
    P: HostProbe,
{
    let due = store
        .list_intents_due_for_reconcile(now, limit)
        .map_err(|e| ReconcileDriverError::Store(e.to_string()))?;

    let mut steps = Vec::with_capacity(due.len());
    for intent in due {
        if intent.status == EffectStatus::WaitingOnRun {
            steps.push((intent.effect_id, ReconcileStep::WaitingOnRun));
            continue;
        }
        let probed = probe.probe(&intent).await?;
        let action = decide_reconcile(&intent, &probed, now, backoff);
        let step = apply_action(store, &intent, action, now)?;
        steps.push((intent.effect_id, step));
    }
    Ok(steps)
}

/// Apply a reconcile action to the store (settle / reschedule / terminalize). Public so
/// the runtime's per-provider reconcile tick reuses the exact same store transitions.
///
/// SETTLES BY THE INTENT'S CURRENT STATUS (the durable-finalization fix), because the due-query returns BOTH
/// `sent_pending` and `outcome_unknown` rows, and the two have DIFFERENT settle CAS paths:
/// - `sent_pending` (a finalization intent born in `terminalize_with_intents`, or any intent
///   never settled by an eager dispatch) settles via `settle_intent`, whose CAS fires from
///   `sent_pending` at the stamped epoch. Using `resolve_reconciled_intent` here would LOSE
///   (its CAS requires `outcome_unknown`) and the row would hot-loop on every pass.
/// - `outcome_unknown` (an ambiguous dispatch that the eager path already moved on) settles
///   via `resolve_reconciled_intent`, whose CAS fires from `outcome_unknown`.
///
/// Terminalize likewise: a `sent_pending` give-up settles to `Terminal` via `settle_intent`;
/// an `outcome_unknown` give-up uses `terminalize_reconciled_intent`.
pub fn apply_action<S: EffectStore>(
    store: &S,
    intent: &EffectIntent,
    action: ReconcileAction,
    now: i64,
) -> Result<ReconcileStep, ReconcileDriverError> {
    let from_sent_pending = intent.status == EffectStatus::SentPending;
    match action {
        ReconcileAction::WaitOnRun => Ok(ReconcileStep::WaitingOnRun),
        ReconcileAction::Settle(outcome) => {
            let res = if from_sent_pending {
                // CAS from sent_pending at the stamped epoch (the eager dispatch never ran or
                // never settled this row: true for every finalization intent until redriven).
                store
                    .settle_intent(&intent.effect_id, intent.intent_epoch, &outcome, now)
                    .map_err(|e| ReconcileDriverError::Store(e.to_string()))?
            } else {
                // CAS from outcome_unknown (the eager dispatch already parked it ambiguous).
                store
                    .resolve_reconciled_intent(&intent.effect_id, &outcome, now)
                    .map_err(|e| ReconcileDriverError::Store(e.to_string()))?
            };
            Ok(settle_step(res))
        }
        ReconcileAction::Reschedule { next_reconcile_at } => {
            store
                .bump_reconcile(&intent.effect_id, next_reconcile_at)
                .map_err(|e| ReconcileDriverError::Store(e.to_string()))?;
            Ok(ReconcileStep::Rescheduled)
        }
        ReconcileAction::Terminalize { reason } => {
            let res = if from_sent_pending {
                // Give up on a still-sent_pending intent → settle it Terminal (CAS from
                // sent_pending), recording the give-up reason as the error code.
                store
                    .settle_intent(
                        &intent.effect_id,
                        intent.intent_epoch,
                        &IntentOutcome::Terminal {
                            error_code: Some(reason),
                            error_json: None,
                        },
                        now,
                    )
                    .map_err(|e| ReconcileDriverError::Store(e.to_string()))?
            } else {
                store
                    .terminalize_reconciled_intent(&intent.effect_id, &reason, now)
                    .map_err(|e| ReconcileDriverError::Store(e.to_string()))?
            };
            Ok(settle_step(res))
        }
    }
}

/// Settle an intent from the status it has in the store now.
///
/// For callers that hold only the effect id, or an intent read before the work that decided
/// its outcome. `resolve_reconciled_intent` alone loses against a row still `sent_pending`,
/// which is where a deferred dispatch leaves it, so the outcome would vanish without an error.
pub fn settle_open_intent<S: EffectStore>(
    store: &S,
    effect_id: &str,
    outcome: IntentOutcome,
    now: i64,
) -> Result<ReconcileStep, ReconcileDriverError> {
    let intent = store
        .get_intent(effect_id)
        .map_err(|e| ReconcileDriverError::Store(e.to_string()))?;
    match intent {
        Some(intent) => apply_action(store, &intent, ReconcileAction::Settle(outcome), now),
        None => Ok(ReconcileStep::Lost),
    }
}

fn settle_step(res: SettleOutcome) -> ReconcileStep {
    match res {
        SettleOutcome::Applied => ReconcileStep::Resolved,
        SettleOutcome::Lost => ReconcileStep::Lost,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::effects::types::{EffectStatus, IntentOutcome, RecordIntentInput};
    use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};

    // A probe scripted to return a fixed result for any intent.
    struct ScriptedProbe {
        result: ReconcileProbe,
        calls: usize,
    }
    impl HostProbe for ScriptedProbe {
        async fn probe(
            &mut self,
            _intent: &EffectIntent,
        ) -> Result<ReconcileProbe, ReconcileDriverError> {
            self.calls += 1;
            Ok(self.result.clone())
        }
    }

    fn store() -> AlfonsoCoreStore {
        let dir = prefrontal_test_support::scratch_root().join(format!("alfonso-recon-{}", uniq()));
        std::fs::create_dir_all(&dir).unwrap();
        let desc = dev_descriptor(
            "alfonso-recon-test",
            dir.join("store.db").to_string_lossy().to_string(),
        );
        prefrontal_core_store::open_migrated_for_tests(&desc).expect("open store")
    }
    fn uniq() -> String {
        use std::time::{SystemTime, UNIX_EPOCH};
        format!(
            "{}-{}-{:?}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            std::thread::current().id()
        )
    }

    // Record an intent already parked as outcome_unknown, due for reconcile at `due`.
    fn park_unknown(
        s: &AlfonsoCoreStore,
        effect_id: &str,
        effect_type: &str,
        attempts: i64,
        deadline: Option<i64>,
        due: i64,
    ) {
        s.record_intent(
            &RecordIntentInput {
                effect_id: effect_id.into(),
                task_id: None,
                effect_type: effect_type.into(),
                target_session: None,
                owner_provider: "p1".into(),
                intent_epoch: 1,
                transport: None,
                payload_json: "{}".into(),
                reconcile_deadline: deadline,
            },
            0,
        )
        .unwrap();
        // sent_pending -> outcome_unknown (schedules next_reconcile_at = now).
        s.settle_intent(effect_id, 1, &IntentOutcome::OutcomeUnknown, due)
            .unwrap();
        for _ in 0..attempts {
            s.bump_reconcile(effect_id, due).unwrap();
        }
    }

    #[tokio::test]
    async fn a_resolved_probe_settles_the_intent_completed() {
        let s = store();
        park_unknown(&s, "e1", "prompt_session", 0, Some(1_000_000), 100);
        let mut probe = ScriptedProbe {
            result: ReconcileProbe::Resolved(IntentOutcome::Completed {
                result_json: "{\"ok\":true}".into(),
            }),
            calls: 0,
        };
        let steps = run_reconcile_pass(&s, &mut probe, &ReconcileBackoff::default(), 100, 10)
            .await
            .unwrap();
        assert_eq!(steps, vec![("e1".to_string(), ReconcileStep::Resolved)]);
        let got = s.get_intent("e1").unwrap().unwrap();
        assert_eq!(got.status, EffectStatus::Completed);
        assert_eq!(got.result_json.as_deref(), Some("{\"ok\":true}"));
        assert_eq!(
            got.next_reconcile_at, None,
            "a resolved intent is no longer scheduled"
        );
    }

    #[tokio::test]
    async fn an_unresolved_probe_before_the_deadline_reschedules() {
        let s = store();
        park_unknown(&s, "e1", "prompt_session", 1, Some(1_000_000), 100);
        let mut probe = ScriptedProbe {
            result: ReconcileProbe::Unresolved,
            calls: 0,
        };
        let steps = run_reconcile_pass(&s, &mut probe, &ReconcileBackoff::default(), 200, 10)
            .await
            .unwrap();
        assert_eq!(steps, vec![("e1".to_string(), ReconcileStep::Rescheduled)]);
        let got = s.get_intent("e1").unwrap().unwrap();
        assert_eq!(
            got.status,
            EffectStatus::OutcomeUnknown,
            "still uncertain, kept for another probe"
        );
        assert!(
            got.next_reconcile_at.unwrap() > 200,
            "next attempt pushed into the future"
        );
    }

    #[tokio::test]
    async fn an_unresolved_probe_past_the_deadline_terminalizes_a_create_as_indeterminate() {
        let s = store();
        // deadline 150, probe at 200 -> past deadline -> terminalize.
        park_unknown(&s, "e1", "create_session", 0, Some(150), 100);
        let mut probe = ScriptedProbe {
            result: ReconcileProbe::Unresolved,
            calls: 0,
        };
        let steps = run_reconcile_pass(&s, &mut probe, &ReconcileBackoff::default(), 200, 10)
            .await
            .unwrap();
        assert_eq!(steps, vec![("e1".to_string(), ReconcileStep::Resolved)]);
        let got = s.get_intent("e1").unwrap().unwrap();
        assert_eq!(got.status, EffectStatus::Terminal);
        assert_eq!(got.terminal_reason.as_deref(), Some("create_indeterminate"));
    }

    #[tokio::test]
    async fn a_conflict_probe_terminalizes_immediately_with_its_reason() {
        let s = store();
        park_unknown(&s, "e1", "create_session", 0, Some(1_000_000), 100);
        let mut probe = ScriptedProbe {
            result: ReconcileProbe::Conflict {
                reason: "dispatch_indeterminate".into(),
            },
            calls: 0,
        };
        let steps = run_reconcile_pass(&s, &mut probe, &ReconcileBackoff::default(), 200, 10)
            .await
            .unwrap();
        assert_eq!(steps, vec![("e1".to_string(), ReconcileStep::Resolved)]);
        let got = s.get_intent("e1").unwrap().unwrap();
        assert_eq!(got.status, EffectStatus::Terminal);
        assert_eq!(
            got.terminal_reason.as_deref(),
            Some("dispatch_indeterminate")
        );
    }

    // Record a finalization-style intent left SENT_PENDING (as terminalize_with_intents
    // does) and make it due via bump_reconcile: WITHOUT settling it to outcome_unknown.
    // This is the row the old apply_action could not settle (it hot-looped).
    fn park_sent_pending(
        s: &AlfonsoCoreStore,
        effect_id: &str,
        effect_type: &str,
        epoch: i64,
        deadline: Option<i64>,
        due: i64,
    ) {
        s.record_intent(
            &RecordIntentInput {
                effect_id: effect_id.into(),
                task_id: Some("bg_x".into()),
                effect_type: effect_type.into(),
                target_session: Some("ses_p".into()),
                owner_provider: "p1".into(),
                intent_epoch: epoch,
                transport: Some("in_process".into()),
                payload_json: "{}".into(),
                reconcile_deadline: deadline,
            },
            0,
        )
        .unwrap();
        s.bump_reconcile(effect_id, due).unwrap(); // schedule it due; status stays sent_pending
    }

    #[tokio::test]
    async fn a_resolved_probe_settles_a_sent_pending_finalization_intent() {
        // The durable-finalization regression: a notify/abort intent born sent_pending (terminalize_with_intents)
        // must settle via settle_intent (CAS from sent_pending), NOT resolve_reconciled_intent
        // (which CAS's from outcome_unknown and would LOSE → hot-loop forever).
        let s = store();
        park_sent_pending(&s, "notify-bg_x", "notify_parent", 5, Some(1_000_000), 100);
        assert_eq!(
            s.get_intent("notify-bg_x").unwrap().unwrap().status,
            EffectStatus::SentPending
        );
        let mut probe = ScriptedProbe {
            result: ReconcileProbe::Resolved(IntentOutcome::Completed {
                result_json: "{\"woke\":true}".into(),
            }),
            calls: 0,
        };
        let steps = run_reconcile_pass(&s, &mut probe, &ReconcileBackoff::default(), 100, 10)
            .await
            .unwrap();
        assert_eq!(
            steps,
            vec![("notify-bg_x".to_string(), ReconcileStep::Resolved)]
        );
        let got = s.get_intent("notify-bg_x").unwrap().unwrap();
        assert_eq!(
            got.status,
            EffectStatus::Completed,
            "settled from sent_pending, not hot-looping"
        );
        assert_eq!(got.next_reconcile_at, None);
    }

    #[tokio::test]
    async fn an_exhausted_finalization_side_effect_terminalizes_honestly() {
        let s = store();
        park_sent_pending(&s, "abort-bg_x", "abort_session", 99, Some(150), 100);
        let mut probe = ScriptedProbe {
            result: ReconcileProbe::Unresolved,
            calls: 0,
        };
        let steps = run_reconcile_pass(&s, &mut probe, &ReconcileBackoff::default(), 5_000, 10)
            .await
            .unwrap();
        assert_eq!(
            steps,
            vec![("abort-bg_x".to_string(), ReconcileStep::Resolved)]
        );
        let got = s.get_intent("abort-bg_x").unwrap().unwrap();
        assert_eq!(got.status, EffectStatus::Terminal);
        assert_eq!(got.terminal_reason.as_deref(), Some("reconcile_exhausted"));
        assert_eq!(got.settled_at, Some(5_000));
        assert_eq!(got.next_reconcile_at, None);
    }

    #[tokio::test]
    async fn a_pass_with_no_due_intents_is_a_no_op() {
        let s = store();
        let mut probe = ScriptedProbe {
            result: ReconcileProbe::Unresolved,
            calls: 0,
        };
        let steps = run_reconcile_pass(&s, &mut probe, &ReconcileBackoff::default(), 100, 10)
            .await
            .unwrap();
        assert!(steps.is_empty());
        assert_eq!(probe.calls, 0, "no probe when nothing is due");
    }
}
