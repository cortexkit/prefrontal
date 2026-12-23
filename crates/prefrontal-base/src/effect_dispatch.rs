//! Record a durable intent before contacting the runner so a reconnect sweep
//! can recover an effect even if its reply never arrives.
//!
//! The lock discipline (the load-bearing part, settled with the transport owner):
//!
//!   dispatch:  lock → epoch = mirror.current() → record_intent(epoch) → UNLOCK
//!              → await execute_effect → observe(reply_epoch) → settle CAS @ epoch
//!   sweep:     lock → epoch = mirror.current() → list sent_pending < epoch → UNLOCK
//!              → move each to outcome_unknown (CAS @ its epoch) for bounded reconcile
//!   observe:   lock → mirror.observe(reply_epoch) → (increased? run sweep)
//!
//! The per-provider lock guards ONLY the synchronous epoch-read + store stamp/scan,
//! never an await (so a slow effect never blocks another dispatch or the sweep).
//! Because the stamp and the sweep-scan serialize on the same lock, an intent recorded by
//! THIS dispatch path at epoch N is committed-and-visible before any observe that bumps the
//! mirror past N can run its sweep, so a reconnect can never strand it, and a stale late
//! reply loses its settle CAS to the sweep that already moved it.
//!
//! NOTE: this strict stamp/sweep ordering holds for `dispatch_one` (read epoch + record_intent
//! share one lock critical section). FINALIZATION intents are stamped differently; they read
//! `mirror.current()`, release the lock, and insert later in a separate `terminalize_with_intents`
//! transaction, so they rely on the reconcile/sweep backstop (born reconciler-due) rather than
//! this same-lock guarantee. That is intentional and crash-safe, not a violation of the above.

use prefrontal_core::MODULE_ID as PREFRONTAL_MODULE_ID;
use std::sync::Mutex;

use prefrontal_core::effects::store::{EffectStore, RecordOutcome};
use prefrontal_core::effects::types::{
    EffectIntent, EffectStatus, IntentOutcome, RecordIntentInput,
};
use prefrontal_core::effects::{decide_settle, DispatchOutcome, EpochMirror, SettleDecision};

/// A retry serves the known outcome from the intent rather than contacting the runner again.
fn stored_outcome(intent: &EffectIntent) -> DispatchOutcome {
    match intent.status {
        EffectStatus::Completed => DispatchOutcome::Result {
            result_json: intent
                .result_json
                .clone()
                .unwrap_or_else(|| "{}".to_string()),
        },
        EffectStatus::Terminal => DispatchOutcome::Terminal {
            error_code: intent.error_code.clone(),
            error_json: intent.error_json.clone(),
        },
        EffectStatus::WaitingOnRun => match intent.waiting_run_id() {
            Some(run_id) => DispatchOutcome::WaitingOnRun { run_id },
            None => DispatchOutcome::OutcomeUnknown,
        },
        // record_intent only returns AlreadySettled for completed/terminal; any other status
        // here is unexpected, treat as outcome-unknown (the reconciler resolves it).
        _ => DispatchOutcome::OutcomeUnknown,
    }
}

/// Executes an effect; production uses the runner effect executor. A returned
/// connection epoch can trigger a reconnect sweep. `None` leaves the mirror
/// unchanged.
pub trait EffectExecutor {
    fn execute_effect(
        &self,
        effect_id: &str,
        effect_type: &str,
        payload: serde_json::Value,
        transport: Option<&str>,
    ) -> impl std::future::Future<Output = Result<(DispatchOutcome, Option<i64>), DispatchError>> + Send;
}

#[derive(Debug)]
pub enum DispatchError {
    Store(String),
    Executor(String),
}

pub(crate) mod call_commit;

impl std::fmt::Display for DispatchError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DispatchError::Store(m) => write!(f, "dispatch store: {m}"),
            DispatchError::Executor(m) => write!(f, "dispatch executor: {m}"),
        }
    }
}

impl std::error::Error for DispatchError {}

/// Keep generated parent notices distinct from user messages by requiring the
/// system reminder envelope on every text part, including on retries.
pub fn require_notify_parent_envelopes(
    effect_type: &str,
    payload: &serde_json::Value,
) -> Result<(), DispatchError> {
    if effect_type == "notify_parent" {
        if let Some(parts) = payload.get("parts").and_then(serde_json::Value::as_array) {
            for (index, part) in parts.iter().enumerate() {
                if part.get("type").and_then(serde_json::Value::as_str) == Some("text") {
                    let text = part
                        .get("text")
                        .and_then(serde_json::Value::as_str)
                        .unwrap_or("");
                    if let Err(error) = crate::system_reminder::require_system_reminder(text) {
                        let message = format!(
                            "notify_parent refused: text part {index}: {}",
                            error.message
                        );
                        eprintln!("[{PREFRONTAL_MODULE_ID}] {message}");
                        return Err(DispatchError::Executor(message));
                    }
                }
            }
        }
    }
    Ok(())
}

/// Retries reuse `effect_id` to address the same durable intent.
pub struct EffectDispatchInput {
    pub effect_id: String,
    pub task_id: Option<String>,
    pub effect_type: String,
    pub target_session: Option<String>,
    pub owner_provider: String,
    pub transport: Option<String>,
    pub payload: serde_json::Value,
    pub reconcile_deadline: Option<i64>,
}

/// The result of dispatching one effect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DispatchResult {
    pub outcome: DispatchOutcome,
    /// True if the reply's epoch bumped the mirror: the caller should run
    /// `sweep_provider` to reconcile any intents stranded on the prior connection.
    pub sweep_triggered: bool,
    /// False if a concurrent sweep already settled this intent (the CAS lost), so
    /// the dispatch's own settle was correctly dropped in favour of the sweep's.
    pub settle_applied: bool,
    /// True if the host EXECUTOR call errored (now mapped to an `OutcomeUnknown` outcome rather
    /// than a propagated `Err`, so a post-arm create can't be misread as a clean pre-send
    /// failure). The caller uses this to falsify the `provider_connected` health signal that the
    /// old `Err` propagation used to drive (a later successful poll re-sets it true).
    pub executor_errored: bool,
}

/// Broca has accepted the answer into its queue, not into the worker transcript.
/// Keep the intent sent-pending so recovery can repeat the same send id safely.
pub fn answer_delivery_pending(outcome: &DispatchOutcome) -> bool {
    matches!(outcome, DispatchOutcome::Result { result_json }
        if serde_json::from_str::<serde_json::Value>(result_json).ok()
            .is_some_and(|receipt| receipt["answer_delivery"] == "pending"))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArmEffectOutcome {
    Armed { intent_epoch: i64 },
    AlreadySettled { outcome: DispatchOutcome },
    InFlight,
}

/// Atomically arm an effect at the current provider epoch without executing it. Splitting this
/// step from dispatch lets callers durably order related state behind the intent while preserving
/// `record_intent`'s single-winner guarantee.
pub fn arm_effect<S: EffectStore>(
    store: &S,
    mirror: &Mutex<EpochMirror>,
    input: &EffectDispatchInput,
    now: i64,
) -> Result<ArmEffectOutcome, DispatchError> {
    require_notify_parent_envelopes(&input.effect_type, &input.payload)?;
    let guard = mirror.lock().expect("epoch mirror poisoned");
    let epoch = guard.current();
    let record = call_commit::record(&input.effect_id, || {
        store
            .record_intent(
                &RecordIntentInput {
                    effect_id: input.effect_id.clone(),
                    task_id: input.task_id.clone(),
                    effect_type: input.effect_type.clone(),
                    target_session: input.target_session.clone(),
                    owner_provider: input.owner_provider.clone(),
                    intent_epoch: epoch,
                    transport: input.transport.clone(),
                    payload_json: input.payload.to_string(),
                    reconcile_deadline: input.reconcile_deadline,
                },
                now,
            )
            .map_err(|e| DispatchError::Store(e.to_string()))
    })
    .map_err(|_| {
        DispatchError::Executor(
            "The tool call was cancelled before the action was recorded. Nothing was done.".into(),
        )
    })??;
    match record {
        RecordOutcome::Armed(_) => Ok(ArmEffectOutcome::Armed {
            intent_epoch: epoch,
        }),
        RecordOutcome::AlreadySettled(intent) => Ok(ArmEffectOutcome::AlreadySettled {
            outcome: stored_outcome(&intent),
        }),
        RecordOutcome::InFlight(intent) if intent.status == EffectStatus::WaitingOnRun => {
            Ok(ArmEffectOutcome::AlreadySettled {
                outcome: stored_outcome(&intent),
            })
        }
        RecordOutcome::InFlight(_) => Ok(ArmEffectOutcome::InFlight),
    }
}

pub async fn dispatch_one<S, E>(
    store: &S,
    executor: &E,
    mirror: &Mutex<EpochMirror>,
    input: &EffectDispatchInput,
    now: i64,
) -> Result<DispatchResult, DispatchError>
where
    S: EffectStore,
    E: EffectExecutor,
{
    match arm_effect(store, mirror, input, now)? {
        ArmEffectOutcome::Armed { intent_epoch } => {
            crate::heap_future::heap_future(|| {
                dispatch_armed(store, executor, mirror, input, intent_epoch, now)
            })
            .await
        }
        ArmEffectOutcome::AlreadySettled { outcome } => Ok(DispatchResult {
            outcome,
            sweep_triggered: false,
            settle_applied: true,
            executor_errored: false,
        }),
        ArmEffectOutcome::InFlight => Ok(DispatchResult {
            outcome: DispatchOutcome::OutcomeUnknown,
            sweep_triggered: false,
            settle_applied: false,
            executor_errored: false,
        }),
    }
}

/// Execute and settle an effect for the caller that received `ArmEffectOutcome::Armed`.
/// Other callers must not use this path: an `InFlight` arm result means the existing owner or
/// reconciler is responsible for execution.
pub async fn dispatch_armed<S, E>(
    store: &S,
    executor: &E,
    mirror: &Mutex<EpochMirror>,
    input: &EffectDispatchInput,
    intent_epoch: i64,
    now: i64,
) -> Result<DispatchResult, DispatchError>
where
    S: EffectStore,
    E: EffectExecutor,
{
    require_notify_parent_envelopes(&input.effect_type, &input.payload)?;
    // Past the arm boundary, the intent is `sent_pending` and the host effect MAY HAVE RUN. A
    // host/store error must therefore remain reconcile-owned rather than look like a clean
    // pre-send failure.
    // The executor's future is large in unoptimized builds and a worker's send
    // runs beneath it; keep it out of this frame.
    let exec = crate::heap_future::heap_future(|| {
        executor.execute_effect(
            &input.effect_id,
            &input.effect_type,
            input.payload.clone(),
            input.transport.as_deref(),
        )
    })
    .await;
    let (outcome, reply_epoch) = match exec {
        Ok(v) => v,
        Err(error) => {
            let error_json = serde_json::json!({
                "stage": "host_effect_dispatch",
                "effect_id": input.effect_id,
                "task_id": input.task_id,
                "error": error.to_string(),
            })
            .to_string();
            eprintln!("[{PREFRONTAL_MODULE_ID}] host effect dispatch failed: {error_json}");
            // The failure does not prove whether the host ran the effect. Keep its
            // existing reconcile ownership, but retain the cause across epoch sweeps.
            if let Err(store_error) =
                store.record_dispatch_error(&input.effect_id, intent_epoch, &error_json)
            {
                eprintln!(
                    "[{PREFRONTAL_MODULE_ID}] could not retain dispatch error for {}: {store_error}",
                    input.effect_id
                );
            }
            return Ok(DispatchResult {
                outcome: DispatchOutcome::OutcomeUnknown,
                sweep_triggered: false,
                settle_applied: false,
                executor_errored: true,
            });
        }
    };

    if answer_delivery_pending(&outcome) {
        return Ok(DispatchResult {
            outcome,
            sweep_triggered: false,
            settle_applied: false,
            executor_errored: false,
        });
    }

    // An admission refusal already stored an absolute retry on this intent.
    // Settling OutcomeUnknown here would replace that clock with `now`.
    if matches!(outcome, DispatchOutcome::OutcomeUnknown)
        && store
            .get_intent(&input.effect_id)
            .map_err(|e| DispatchError::Store(e.to_string()))?
            .is_some_and(|intent| {
                crate::routing_wait::RoutingWait::from_error_json(intent.error_json.as_deref())
                    .is_some()
            })
    {
        return Ok(DispatchResult {
            outcome,
            sweep_triggered: false,
            settle_applied: false,
            executor_errored: false,
        });
    }

    // Fold the reply epoch; an increase is the reconnect-sweep trigger. A transport-class outcome
    // has no reply epoch, but the settle below still retires or reconciles its intent.
    let sweep_triggered = match reply_epoch {
        Some(epoch) => {
            let mut guard = mirror.lock().expect("epoch mirror poisoned");
            guard.observe(epoch)
        }
        None => false,
    };

    // A post-send store error cannot propagate as a clean failure because the effect may have run.
    let settle_applied = match decide_settle(&outcome) {
        SettleDecision::Defer { retry_at } => {
            store
                .reschedule_reconcile(&input.effect_id, retry_at)
                .map_err(|error| DispatchError::Store(error.to_string()))?;
            false
        }
        SettleDecision::Settle(o) => {
            match store.settle_intent(&input.effect_id, intent_epoch, &o, now) {
                Ok(res) => matches!(res, prefrontal_core::effects::SettleOutcome::Applied),
                Err(_) => {
                    return Ok(DispatchResult {
                        outcome: DispatchOutcome::OutcomeUnknown,
                        sweep_triggered,
                        settle_applied: false,
                        executor_errored: false,
                    })
                }
            }
        }
        SettleDecision::RetireForRedispatch => {
            // `not_sent` proves the effect did not run. Retire the intent so the same stable id can
            // re-arm on a later attempt. A lost retire CAS means reconciliation already owns it.
            match store.supersede_intent_with_reason(&input.effect_id, "effect_not_sent", now) {
                Ok(applied) => {
                    if applied {
                        eprintln!(
                            "[effects] superseded {}: effect_not_sent (retired for redispatch)",
                            input.effect_id
                        );
                    }
                    applied
                }
                Err(_) => {
                    return Ok(DispatchResult {
                        outcome: DispatchOutcome::OutcomeUnknown,
                        sweep_triggered,
                        settle_applied: false,
                        executor_errored: false,
                    })
                }
            }
        }
    };

    Ok(DispatchResult {
        outcome,
        sweep_triggered,
        settle_applied,
        executor_errored: false,
    })
}

/// The reconnect sweep: move every `sent_pending` intent for this provider stamped
/// below the current epoch to `outcome_unknown`, so the bounded-reconcile loop
/// probes host state for it. Each move is a CAS at the intent's own epoch, so a
/// dispatch that settled in the meantime is not clobbered. Returns the number swept.
pub fn sweep_provider<S: EffectStore>(
    store: &S,
    mirror: &Mutex<EpochMirror>,
    owner_provider: &str,
    now: i64,
) -> Result<usize, DispatchError> {
    let stranded = {
        let guard = mirror.lock().expect("epoch mirror poisoned");
        store
            .list_intents_to_resweep(owner_provider, guard.current())
            .map_err(|e| DispatchError::Store(e.to_string()))?
    };
    let mut swept = 0;
    for intent in stranded {
        let res = store
            .settle_intent(
                &intent.effect_id,
                intent.intent_epoch,
                &IntentOutcome::OutcomeUnknown,
                now,
            )
            .map_err(|e| DispatchError::Store(e.to_string()))?;
        if matches!(res, prefrontal_core::effects::SettleOutcome::Applied) {
            swept += 1;
        }
    }
    Ok(swept)
}

/// Run the reconnect sweep and log a refused one instead of discarding it. A refused sweep
/// strands nothing, it only delays: an unheld sent_pending intent keeps the reconcile due time
/// it was recorded with, so the ordinary reconcile query still picks it up, and a
/// quiet-window-held one is picked up by the held-row query after its hold recheck.
pub fn sweep_provider_or_warn<S: EffectStore>(
    store: &S,
    mirror: &Mutex<EpochMirror>,
    owner_provider: &str,
    now: i64,
) {
    if let Err(error) = sweep_provider(store, mirror, owner_provider, now) {
        eprintln!(
            "[{PREFRONTAL_MODULE_ID}] WARN: reconnect sweep for provider {owner_provider} failed; its older sent_pending intents wait for the reconcile pass instead: {error}"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prefrontal_core::effects::types::EffectStatus;
    use prefrontal_core_store::{dev_descriptor, AlfonsoCoreStore};

    // A fake executor scripted with a fixed outcome + the epoch it stamps on the
    // reply (None models a transport-class outcome with no reply body). Records the
    // effect_ids it was asked to run (to prove dedup-free calls).
    struct FakeExecutor {
        outcome: DispatchOutcome,
        reply_epoch: Option<i64>,
        calls: Mutex<Vec<String>>,
    }

    impl FakeExecutor {
        fn new(outcome: DispatchOutcome, reply_epoch: Option<i64>) -> Self {
            FakeExecutor {
                outcome,
                reply_epoch,
                calls: Mutex::new(vec![]),
            }
        }
        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }

    // &self: the recorded calls are interior-mutable so concurrent dispatch is allowed.
    impl EffectExecutor for FakeExecutor {
        async fn execute_effect(
            &self,
            effect_id: &str,
            _effect_type: &str,
            _payload: serde_json::Value,
            _transport: Option<&str>,
        ) -> Result<(DispatchOutcome, Option<i64>), DispatchError> {
            self.calls.lock().unwrap().push(effect_id.to_string());
            Ok((self.outcome.clone(), self.reply_epoch))
        }
    }

    fn store() -> AlfonsoCoreStore {
        let dir =
            prefrontal_test_support::scratch_root().join(format!("alfonso-dispatch-{}", uuid()));
        std::fs::create_dir_all(&dir).unwrap();
        let desc = dev_descriptor(
            "alfonso-dispatch-test",
            dir.join("store.db").to_string_lossy().to_string(),
        );
        prefrontal_core_store::open_migrated_for_tests(&desc).expect("open store")
    }

    fn uuid() -> String {
        use std::time::{SystemTime, UNIX_EPOCH};
        let n = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        format!(
            "{}-{n}-{:?}",
            std::process::id(),
            std::thread::current().id()
        )
    }

    fn input(effect_id: &str) -> EffectDispatchInput {
        EffectDispatchInput {
            effect_id: effect_id.into(),
            task_id: Some("t1".into()),
            effect_type: "prompt_session".into(),
            target_session: Some("ses_1".into()),
            owner_provider: "p1".into(),
            transport: Some("in_process".into()),
            payload: serde_json::json!({ "a": 1 }),
            reconcile_deadline: Some(1_000_000),
        }
    }

    #[tokio::test]
    async fn pre_dispatch_wait_schedules_exact_retry_without_settling_or_spending_attempts() {
        let store = store();
        let mirror = Mutex::new(EpochMirror::new());
        let retry_at = 50_000;
        let outcome = DispatchOutcome::Deferred { retry_at };
        let executor = FakeExecutor::new(outcome.clone(), None);
        let input = input("deferred-pre-wire");
        let result = dispatch_one(&store, &executor, &mirror, &input, 1_000)
            .await
            .unwrap();
        assert_eq!(result.outcome, outcome);
        assert!(!result.settle_applied);
        let intent = store.get_intent(&input.effect_id).unwrap().unwrap();
        assert_eq!(intent.status, EffectStatus::SentPending);
        assert_eq!(intent.next_reconcile_at, Some(retry_at));
        assert_eq!(intent.reconcile_attempts, 0);
        assert_eq!(executor.calls(), vec![input.effect_id]);
    }

    #[tokio::test]
    async fn executor_error_retains_cause_without_settling_and_sweep_preserves_it() {
        struct FailingExecutor;
        impl EffectExecutor for FailingExecutor {
            async fn execute_effect(
                &self,
                _: &str,
                _: &str,
                _: serde_json::Value,
                _: Option<&str>,
            ) -> Result<(DispatchOutcome, Option<i64>), DispatchError> {
                Err(DispatchError::Executor(
                    "host handler rejected the request".into(),
                ))
            }
        }

        let store = store();
        let mirror = Mutex::new(EpochMirror::new());
        let input = input("failed-dispatch");
        let result = dispatch_one(&store, &FailingExecutor, &mirror, &input, 100)
            .await
            .unwrap();
        assert_eq!(result.outcome, DispatchOutcome::OutcomeUnknown);
        assert!(result.executor_errored);
        assert!(!result.settle_applied);
        let intent = store.get_intent(&input.effect_id).unwrap().unwrap();
        assert_eq!(intent.status, EffectStatus::SentPending);
        assert_eq!(intent.settled_at, None);
        assert_eq!(intent.reconcile_attempts, 0);
        assert_eq!(intent.next_reconcile_at, Some(30_100));
        let error_json = intent.error_json.unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&error_json).unwrap(),
            serde_json::json!({
                "stage": "host_effect_dispatch",
                "effect_id": "failed-dispatch",
                "task_id": "t1",
                "error": "dispatch executor: host handler rejected the request",
            })
        );

        store
            .settle_intent(
                &input.effect_id,
                intent.intent_epoch,
                &IntentOutcome::OutcomeUnknown,
                200,
            )
            .unwrap();
        let swept = store.get_intent(&input.effect_id).unwrap().unwrap();
        assert_eq!(swept.status, EffectStatus::OutcomeUnknown);
        assert_eq!(swept.error_json.as_deref(), Some(error_json.as_str()));
    }

    #[tokio::test]
    async fn notify_parent_dispatch_enforces_reminders_before_recording_or_executing() {
        let store = store();
        let mirror = Mutex::new(EpochMirror::new());
        let executor = FakeExecutor::new(
            DispatchOutcome::Result {
                result_json: "{}".into(),
            },
            Some(1),
        );
        let mut notice = input("notify-envelope");
        notice.effect_type = "notify_parent".into();
        notice.payload = serde_json::json!({"parts":[
            {"type":"text","text":"<system-reminder>first</system-reminder>"},
            {"type":"file","url":"file:///context"},
            {"type":"text","text":"bare second part"}
        ]});
        let error = dispatch_one(&store, &executor, &mirror, &notice, 100)
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("notify_parent refused: text part 2"),
            "{error}"
        );
        assert!(executor.calls().is_empty());
        assert!(store.get_intent("notify-envelope").unwrap().is_none());
        notice.payload["parts"][2]["text"] =
            serde_json::json!("<system-reminder>second</system-reminder>");
        let delivered = dispatch_one(&store, &executor, &mirror, &notice, 101)
            .await
            .unwrap();
        assert!(matches!(delivered.outcome, DispatchOutcome::Result { .. }));
        assert_eq!(executor.calls(), ["notify-envelope"]);
    }

    #[tokio::test]
    async fn split_arm_preserves_single_winner_dispatch() {
        let s = store();
        let mirror = Mutex::new(EpochMirror::new());
        mirror.lock().unwrap().observe(3);
        let input = input("split-e1");
        let epoch = match arm_effect(&s, &mirror, &input, 100).unwrap() {
            ArmEffectOutcome::Armed { intent_epoch } => intent_epoch,
            other => panic!("first arm must win, got {other:?}"),
        };
        assert_eq!(
            arm_effect(&s, &mirror, &input, 100).unwrap(),
            ArmEffectOutcome::InFlight
        );

        let exec = FakeExecutor::new(
            DispatchOutcome::Result {
                result_json: "{}".into(),
            },
            Some(3),
        );
        dispatch_armed(&s, &exec, &mirror, &input, epoch, 101)
            .await
            .unwrap();
        assert_eq!(exec.calls(), vec!["split-e1".to_string()]);
        assert!(matches!(
            arm_effect(&s, &mirror, &input, 102).unwrap(),
            ArmEffectOutcome::AlreadySettled { .. }
        ));
    }

    #[tokio::test]
    async fn a_successful_dispatch_records_then_settles_completed_at_the_stamped_epoch() {
        let s = store();
        let mirror = Mutex::new(EpochMirror::new());
        // Seed the mirror to epoch 3 (a connected provider).
        mirror.lock().unwrap().observe(3);
        let exec = FakeExecutor::new(
            DispatchOutcome::Result {
                result_json: "{\"sessionId\":\"s\"}".into(),
            },
            Some(3),
        );
        let res = dispatch_one(&s, &exec, &mirror, &input("e1"), 100)
            .await
            .unwrap();
        assert!(res.settle_applied);
        assert!(
            !res.sweep_triggered,
            "same epoch on reply → no mirror increase"
        );
        assert_eq!(exec.calls(), vec!["e1".to_string()]);
        let stored = s.get_intent("e1").unwrap().unwrap();
        assert_eq!(stored.status, EffectStatus::Completed);
        assert_eq!(stored.intent_epoch, 3);
    }

    #[tokio::test(start_paused = true)]
    async fn prompt_dispatch_cancel_stops_before_record_but_not_after_record_or_handoff() {
        let s = store();
        let mirror = Mutex::new(EpochMirror::new());
        let executor = FakeExecutor::new(
            DispatchOutcome::Result {
                result_json: "{}".into(),
            },
            None,
        );

        let before = input("cancel-before-record");
        let (fence, cancel) = call_commit::CommitFence::new(before.effect_id.clone());
        let mut task = Box::pin(fence.dispatch(async {
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            dispatch_one(&s, &executor, &mirror, &before, 100).await
        }));
        assert!(futures_util::poll!(&mut task).is_pending());
        drop(cancel);
        assert!(task.await.is_err());
        assert!(s.get_intent(&before.effect_id).unwrap().is_none());
        assert!(executor.calls().is_empty());

        let after = input("cancel-after-record");
        let (fence, cancel) = call_commit::CommitFence::new(after.effect_id.clone());
        let mut task = Box::pin(fence.dispatch(async {
            let ArmEffectOutcome::Armed { intent_epoch } =
                arm_effect(&s, &mirror, &after, 100).unwrap()
            else {
                panic!("intent not armed")
            };
            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
            dispatch_armed(&s, &executor, &mirror, &after, intent_epoch, 100).await
        }));
        assert!(futures_util::poll!(&mut task).is_pending());
        assert!(s.get_intent(&after.effect_id).unwrap().is_some());
        drop(cancel);
        task.await.unwrap().unwrap();

        let handed = input("handed-off-before-record");
        let (fence, mut cancel) = call_commit::CommitFence::new(handed.effect_id.clone());
        cancel.hand_off();
        drop(cancel);
        fence
            .dispatch(dispatch_one(&s, &executor, &mirror, &handed, 100))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            executor.calls(),
            ["cancel-after-record", "handed-off-before-record"]
        );
    }

    #[tokio::test]
    async fn a_reply_with_a_higher_epoch_triggers_the_sweep() {
        let s = store();
        let mirror = Mutex::new(EpochMirror::new());
        mirror.lock().unwrap().observe(2);
        let exec = FakeExecutor::new(
            DispatchOutcome::Result {
                result_json: "{}".into(),
            },
            Some(5), // the connection reconnected during the call
        );
        let res = dispatch_one(&s, &exec, &mirror, &input("e1"), 100)
            .await
            .unwrap();
        assert!(
            res.sweep_triggered,
            "a higher reply epoch bumps the mirror → sweep"
        );
        assert_eq!(mirror.lock().unwrap().current(), 5);
    }

    #[tokio::test]
    async fn missing_abort_target_settles_terminal_without_retry() {
        let s = store();
        let mirror = Mutex::new(EpochMirror::new());
        mirror.lock().unwrap().observe(1);
        let exec = FakeExecutor::new(
            DispatchOutcome::Terminal {
                error_code: Some("target_session_missing".into()),
                error_json: Some("{\"status\":404}".into()),
            },
            Some(1),
        );
        let mut abort = input("abort-gone");
        abort.effect_type = "abort_session".into();
        abort.target_session = Some("ses_gone".into());

        let first = dispatch_one(&s, &exec, &mirror, &abort, 100).await.unwrap();
        assert!(first.settle_applied);
        let repeated = dispatch_one(&s, &exec, &mirror, &abort, 101).await.unwrap();
        assert!(matches!(repeated.outcome, DispatchOutcome::Terminal { .. }));
        assert_eq!(exec.calls(), vec!["abort-gone".to_string()]);
        assert_eq!(
            s.get_intent("abort-gone").unwrap().unwrap().status,
            EffectStatus::Terminal
        );
    }

    #[tokio::test]
    async fn a_not_sent_outcome_retires_the_intent_as_superseded() {
        let s = store();
        let mirror = Mutex::new(EpochMirror::new());
        mirror.lock().unwrap().observe(1);
        let exec = FakeExecutor::new(DispatchOutcome::NotSent, None);
        let res = dispatch_one(&s, &exec, &mirror, &input("e1"), 100)
            .await
            .unwrap();
        assert!(res.settle_applied);
        let stored = s.get_intent("e1").unwrap().unwrap();
        assert_eq!(stored.status, EffectStatus::Superseded);
        assert_eq!(stored.terminal_reason.as_deref(), Some("effect_not_sent"));

        let retried = dispatch_one(&s, &exec, &mirror, &input("e1"), 101)
            .await
            .unwrap();
        assert_eq!(retried.outcome, DispatchOutcome::NotSent);
        assert_eq!(exec.calls(), vec!["e1".to_string(), "e1".to_string()]);
    }

    #[tokio::test]
    async fn the_sweep_moves_a_stranded_lower_epoch_intent_to_outcome_unknown() {
        let s = store();
        let mirror = Mutex::new(EpochMirror::new());
        // Record an intent stamped at epoch 2 directly (as if dispatched then the
        // owner was still awaiting when the connection reconnected to epoch 4).
        mirror.lock().unwrap().observe(2);
        s.record_intent(
            &RecordIntentInput {
                effect_id: "stranded".into(),
                task_id: None,
                effect_type: "prompt_session".into(),
                target_session: Some("ses_x".into()),
                owner_provider: "p1".into(),
                intent_epoch: 2,
                transport: None,
                payload_json: "{}".into(),
                reconcile_deadline: Some(1_000_000),
            },
            10,
        )
        .unwrap();
        // The connection reconnects → mirror advances to 4.
        mirror.lock().unwrap().observe(4);
        let swept = sweep_provider(&s, &mirror, "p1", 200).unwrap();
        assert_eq!(swept, 1);
        let stored = s.get_intent("stranded").unwrap().unwrap();
        assert_eq!(stored.status, EffectStatus::OutcomeUnknown);
    }

    #[tokio::test]
    async fn a_dispatch_settle_loses_to_a_sweep_that_already_moved_the_intent() {
        // Models the race: the connection reconnects WHILE an effect call is in
        // flight, the sweep moves the in-flight intent to outcome_unknown, and then
        // the (now-stale) reply arrives. The dispatch's settle CAS must LOSE so it
        // does not clobber the reconcile state with a possibly-stale success.
        let s = store();
        let mirror = Mutex::new(EpochMirror::new());
        mirror.lock().unwrap().observe(2);
        // Record the intent at epoch 2 (as dispatch_one's locked section would).
        s.record_intent(
            &RecordIntentInput {
                effect_id: "raced".into(),
                task_id: None,
                effect_type: "prompt_session".into(),
                target_session: None,
                owner_provider: "p1".into(),
                intent_epoch: 2,
                transport: None,
                payload_json: "{}".into(),
                reconcile_deadline: Some(1_000_000),
            },
            10,
        )
        .unwrap();
        // The connection reconnects to epoch 5 and the sweep runs first.
        mirror.lock().unwrap().observe(5);
        assert_eq!(sweep_provider(&s, &mirror, "p1", 20).unwrap(), 1);
        // Now the stale reply's settle attempt (CAS at the old epoch 2) must lose.
        let res = s
            .settle_intent(
                "raced",
                2,
                &IntentOutcome::Completed {
                    result_json: "{}".into(),
                },
                30,
            )
            .unwrap();
        assert!(matches!(res, prefrontal_core::effects::SettleOutcome::Lost));
        // The intent stays outcome_unknown for reconcile, not overwritten to completed.
        assert_eq!(
            s.get_intent("raced").unwrap().unwrap().status,
            EffectStatus::OutcomeUnknown
        );
    }

    #[tokio::test]
    async fn the_sweep_leaves_a_current_epoch_intent_alone() {
        let s = store();
        let mirror = Mutex::new(EpochMirror::new());
        mirror.lock().unwrap().observe(4);
        // An intent stamped at the CURRENT epoch is in-flight on the live connection,
        // not stranded: the sweep must not touch it.
        s.record_intent(
            &RecordIntentInput {
                effect_id: "live".into(),
                task_id: None,
                effect_type: "prompt_session".into(),
                target_session: None,
                owner_provider: "p1".into(),
                intent_epoch: 4,
                transport: None,
                payload_json: "{}".into(),
                reconcile_deadline: None,
            },
            10,
        )
        .unwrap();
        let swept = sweep_provider(&s, &mirror, "p1", 200).unwrap();
        assert_eq!(swept, 0);
        assert_eq!(
            s.get_intent("live").unwrap().unwrap().status,
            EffectStatus::SentPending
        );
    }
}
