use super::*;
use prefrontal_base::agent_identity_relay::{new_intent, RelayFailure};
use prefrontal_core_module::agent_identity_consumer::{IdentityBinding, IdentityPull, PullError};
use prefrontal_core_store::agent_identity_replica::{IdentityEntry, IdentityPage};
use std::{collections::VecDeque, future::Future, pin::Pin, sync::Mutex};
use subc_protocol::ErrorBody;

const INCARNATION: &str = "0123456789abcdef";
type Step = (&'static str, Result<Value, RelayFailure>);

struct ScriptedRelay {
    key: String,
    steps: Mutex<VecDeque<Step>>,
}

impl ScriptedRelay {
    fn new(ask: &AskRequest, steps: impl IntoIterator<Item = Step>) -> Self {
        Self {
            key: format!("hire-ask:{}", ask.request_id),
            steps: Mutex::new(steps.into_iter().collect()),
        }
    }

    fn assert_consumed(&self) {
        assert!(self.steps.lock().unwrap().is_empty(), "missed relay calls");
    }
}

#[subc_client_rs::async_trait]
impl IdentityRelay for ScriptedRelay {
    async fn call(&self, op: &str, body: Value) -> Result<Value, RelayFailure> {
        let (expected, reply) = self.steps.lock().unwrap().pop_front().expect(op);
        assert_eq!(op, expected);
        assert_eq!(
            body,
            if op == OP_DISPOSE {
                json!({"agent_id": HIREE, "request_key": self.key})
            } else {
                json!({"agent_id": HIREE})
            }
        );
        reply
    }
}

fn retire_approval(store: &AlfonsoCoreStore, choice: &str) -> AskRequest {
    let ask = record(
        store,
        HEAD,
        &HireDecisionAction::Retire {
            agent_id: HIREE.into(),
        },
    )
    .unwrap();
    answer(store, &ask, choice);
    ask
}

fn dropped() -> Step {
    (
        OP_DISPOSE,
        Err(RelayFailure::OutcomeUnknown(
            "test lost dispose reply".into(),
        )),
    )
}

fn refused() -> Step {
    (
        OP_DISPOSE,
        Err(RelayFailure::VerifiedEntorhinalRefusal(ErrorBody::new(
            "unauthorized",
            "requires app authority",
        ))),
    )
}

fn live() -> Step {
    (OP_RESOLVE, Ok(json!({"agent": {"agent_id": HIREE}})))
}

fn deleted() -> Step {
    (
        OP_RESOLVE,
        Ok(json!({"gone": {"reason": "deleted", "at": AT}})),
    )
}

fn merged() -> Step {
    (
        OP_RESOLVE,
        Ok(json!({"gone": {"reason": "merged", "at": AT, "into_agent_id": HEAD}})),
    )
}

fn unreadable() -> Step {
    (
        OP_RESOLVE,
        Err(RelayFailure::NotSent("test authority unavailable".into())),
    )
}

fn runtime(
    dir: &ScratchDir,
    store: AlfonsoCoreStore,
) -> (Arc<ManagerRuntime>, Arc<AlfonsoCoreStore>) {
    let store = Arc::new(store);
    let rt = Arc::new(ManagerRuntime::new_for_tests(
        store.clone(),
        dir.path().join("connection.json"),
        dir.path().join("core.db"),
        dir.path().to_path_buf(),
    ));
    (rt, store)
}

async fn run_once(
    store: &AlfonsoCoreStore,
    relay: &ScriptedRelay,
    now: i64,
) -> Option<&'static str> {
    let decision = due(store, now);
    let approval = ApprovedHire::from_recorded_approval(store, &decision.ask_id)
        .unwrap()
        .unwrap();
    drive_retire(store, relay, &decision, &approval, HIREE, || now)
        .await
        .unwrap()
}

fn list_row(store: &AlfonsoCoreStore) -> Value {
    store
        .hire_decision_list(HEAD)
        .unwrap()
        .into_iter()
        .find(|row| row["agent_id"] == HIREE)
        .unwrap()
}

fn assert_finished(store: &AlfonsoCoreStore, ask: &AskRequest, code: &str) {
    assert_eq!(wire(store, ask)["resolution"], code);
    assert_eq!(list_row(store)["code"], code);
    let recorded = notices(store, "hire_outcome");
    assert_eq!(recorded.len(), 1);
    let source: Value = serde_json::from_str(&recorded[0]).unwrap();
    assert_eq!(source["outcome"], code);
    assert_eq!(source["ask_id"], ask.request_id);
    assert!(notices(store, "user_answer").is_empty());
    assert!(store.due_hire_decisions(i64::MAX).unwrap().is_empty());
}

#[tokio::test]
async fn retire_dropped_reply_recovers_deleted_without_primary_session() {
    let (dir, store) = fixture();
    let ask = retire_approval(&store, "Approve");
    let decision = due(&store, AT);
    let relay = Arc::new(ScriptedRelay::new(&ask, [dropped(), deleted()]));
    let (rt, store) = runtime(&dir, store);
    rt.set_identity_relay(relay.clone());
    drive(&store, &rt, &decision, &Notify::new()).await.unwrap();
    relay.assert_consumed();
    assert_finished(&store, &ask, "retired");
    assert_eq!(list_row(&store)["state"], "retired");
    assert!(store
        .get_agent_row(HIREE)
        .unwrap()
        .unwrap()
        .terminal
        .is_none());
    assert!(store.locally_retired_hire_targets().unwrap().is_empty());
}

#[tokio::test]
async fn retire_decline_sends_nothing() {
    let (dir, store) = fixture();
    let ask = retire_approval(&store, "Decline");
    let decision = due(&store, AT);
    let relay = Arc::new(ScriptedRelay::new(&ask, []));
    let (rt, store) = runtime(&dir, store);
    rt.set_identity_relay(relay);
    drive(&store, &rt, &decision, &Notify::new()).await.unwrap();
    assert_finished(&store, &ask, "declined");
    assert!(store
        .agent_identity_relay_intent(&decision.request_key())
        .unwrap()
        .is_none());
}

const BACKOFF: [i64; 10] = [
    30_000, 60_000, 120_000, 240_000, 480_000, 960_000, 1_920_000, 3_600_000, 3_600_000, 3_600_000,
];

async fn exhaust_retire(read: fn() -> Step, first_refused: bool, code: &str) {
    let (dir, mut store) = fixture();
    let ask = retire_approval(&store, "Approve");
    let steps = (0..10).flat_map(|i| {
        [
            (!first_refused || i == 0).then(|| if first_refused { refused() } else { dropped() }),
            Some(read()),
        ]
        .into_iter()
        .flatten()
    });
    let relay = ScriptedRelay::new(&ask, steps);
    let mut now = AT;
    for (i, delay) in BACKOFF.into_iter().enumerate() {
        let decision = due(&store, now);
        assert_eq!(decision.attempts, i as u32);
        let result = run_once(&store, &relay, now).await;
        if i < 9 {
            assert_eq!(result, None);
            assert_eq!(list_row(&store)["state"], "retire_pending");
            assert!(list_row(&store)["code"].is_null());
            assert!(notices(&store, "hire_outcome").is_empty());
            assert!(store
                .due_hire_decisions(now + delay - 1)
                .unwrap()
                .is_empty());
            now += delay;
            if i == 4 {
                drop(store);
                store = open(&dir);
            }
        } else {
            assert_eq!(result, Some(code));
            assert!(store
                .finish_hire_decision(&decision, code, Some(HIREE), false, now)
                .unwrap());
        }
    }
    relay.assert_consumed();
    assert_finished(&store, &ask, code);
}

#[tokio::test]
async fn retire_dropped_reply_with_continuous_read_failure_ends_unknown() {
    exhaust_retire(unreadable, false, "retire_outcome_unknown").await;
}

#[tokio::test]
async fn retire_dropped_reply_with_live_reads_ends_incomplete() {
    exhaust_retire(live, false, "retire_incomplete").await;
}

#[tokio::test]
async fn retire_refused_with_continuous_read_failure_retries_only_the_read() {
    exhaust_retire(unreadable, true, "retire_outcome_unknown").await;
}

#[tokio::test]
async fn retire_refusal_reconciles_every_definite_state() {
    for (read, expected) in [
        (live(), "retire_needs_app"),
        (deleted(), "retired"),
        (merged(), "retire_target_merged"),
    ] {
        let (dir, store) = fixture();
        let ask = retire_approval(&store, "Approve");
        let decision = due(&store, AT);
        let relay = Arc::new(ScriptedRelay::new(&ask, [refused(), read]));
        let (rt, store) = runtime(&dir, store);
        rt.set_identity_relay(relay.clone());
        drive(&store, &rt, &decision, &Notify::new()).await.unwrap();
        relay.assert_consumed();
        assert_finished(&store, &ask, expected);
        assert_eq!(cleanup_pending(&store, &ask), expected == "retired");
    }
}

#[tokio::test]
async fn retire_restart_after_last_dispatch_reads_without_resending() {
    let (dir, store) = fixture();
    let ask = retire_approval(&store, "Approve");
    let mut now = AT;
    let relayed = ScriptedRelay::new(
        &ask,
        (0..9).flat_map(|_| [dropped(), live()]).chain([dropped()]),
    );
    for delay in BACKOFF.into_iter().take(9) {
        assert_eq!(run_once(&store, &relayed, now).await, None);
        now += delay;
    }
    let decision = due(&store, now);
    assert_eq!(decision.attempts, 9);
    let approval = ApprovedHire::from_recorded_approval(&store, &ask.request_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        store.begin_hire_retire_attempt(&decision, now).unwrap(),
        Ok(true)
    );
    let error = dispatch_hire_retire(
        &store,
        &relayed,
        json!({"agent_id": HIREE, "request_key": decision.request_key()}),
        &approval,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, "relay_outcome_unknown");
    relayed.assert_consumed();
    drop(store);
    now += BACKOFF[9];
    let store = open(&dir);
    assert_eq!(due(&store, now).attempts, 10);
    let relay = ScriptedRelay::new(&ask, [deleted()]);
    assert_eq!(run_once(&store, &relay, now).await, Some("retired"));
    relay.assert_consumed();
}

#[tokio::test]
async fn retire_first_attempt_refuses_a_preexisting_dispose_key() {
    let (dir, store) = fixture();
    let ask = retire_approval(&store, "Approve");
    let decision = due(&store, AT);
    let intent = new_intent(
        OP_DISPOSE,
        json!({"agent_id": HEAD}),
        Some(decision.request_key()),
    );
    store
        .freeze_agent_identity_relay(&intent, None, None, None, AT)
        .unwrap();
    assert_eq!(
        store.begin_hire_retire_attempt(&decision, AT).unwrap(),
        Err("request_key_conflict")
    );
    assert_eq!(due(&store, AT).attempts, 0);
    let (rt, store) = runtime(&dir, store);
    rt.set_identity_relay(Arc::new(ScriptedRelay::new(&ask, [])));
    drive(&store, &rt, &decision, &Notify::new()).await.unwrap();
    assert_finished(&store, &ask, "request_key_conflict");
    assert!(!cleanup_pending(&store, &ask));
}

fn cleanup_pending(store: &AlfonsoCoreStore, ask: &AskRequest) -> bool {
    store
        .with_board_write_for_test(|conn| {
            conn.query_row(
                "SELECT retire_cleanup_pending FROM hire_decisions WHERE ask_id=?1",
                [&ask.request_id],
                |row| row.get(0),
            )
        })
        .unwrap()
}

fn terminal_page(merge: bool) -> IdentityPage {
    let mut row = identity(HIREE, AgentRole::Hiree);
    row.status = if merge { "merged" } else { "retired" }.into();
    row.merged_into = merge.then(|| HEAD.into());
    row.terminal_at_ms = Some(AT + 1);
    row.updated_at_ms = AT + 1;
    row.agent_generation = 2;
    IdentityPage {
        incarnation: INCARNATION.into(),
        generation: 2,
        cursor: 2,
        entries: vec![IdentityEntry {
            seq: 2,
            op: if merge { "agent.merge" } else { OP_DISPOSE }.into(),
            agent_id: HIREE.into(),
            agent_generation: 2,
            merged_into: row.merged_into.clone(),
            row,
            claims: vec![],
            old_display_name: None,
            new_display_name: None,
            status: None,
        }],
    }
}

struct ChangePage(IdentityPage);

impl IdentityBinding for ChangePage {
    fn call(
        &self,
        method: &'static str,
        _: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, PullError>> + Send + '_>> {
        assert_eq!(method, "agent.changes");
        Box::pin(async { Ok(json!(self.0)) })
    }
}

#[tokio::test]
async fn retire_merged_local_target_does_not_dispatch_or_cleanup() {
    let (dir, store) = fixture();
    let ask = retire_approval(&store, "Approve");
    let decision = due(&store, AT);
    let epoch = store
        .begin_agent_identity_sync("test merged receipt")
        .unwrap();
    store
        .apply_agent_identity_page(&terminal_page(true), epoch, AT + 1)
        .unwrap();
    let (rt, store) = runtime(&dir, store);
    rt.set_identity_relay(Arc::new(ScriptedRelay::new(&ask, [])));
    drive(&store, &rt, &decision, &Notify::new()).await.unwrap();
    assert_finished(&store, &ask, "retire_target_merged");
    assert!(!cleanup_pending(&store, &ask));
    assert!(store.retired_agents_for_cleanup().unwrap().is_empty());
}

#[tokio::test]
async fn retire_delayed_receipt_defers_post_dispose_steps_across_restart() {
    let (dir, store) = fixture();
    let key = "unfinished-hire";
    let raw = params();
    assert!(matches!(
        store
            .register_hire_request_for(
                key,
                &raw,
                &HirePlacement::Hiree(PROJECT.into()),
                Ok(&launch(&dir, &raw)),
                AT,
                Some(HEAD),
                None,
                None,
            )
            .unwrap(),
        RegisterHireRequest::Present(_)
    ));
    store
        .checkpoint_hire_step(key, HireStep::B, HIREE, AT)
        .unwrap();
    let unfinished = |store: &AlfonsoCoreStore| store.hire_request(key).unwrap().unwrap().reply;
    let ask = retire_approval(&store, "Approve");
    let decision = due(&store, AT);
    let relay = Arc::new(ScriptedRelay::new(&ask, [refused(), deleted()]));
    let (rt, store) = runtime(&dir, store);
    rt.set_identity_relay(relay.clone());
    let wake = Notify::new();
    drive(&store, &rt, &decision, &wake).await.unwrap();
    relay.assert_consumed();
    tokio::time::timeout(Duration::from_secs(1), wake.notified())
        .await
        .unwrap();
    assert_finished(&store, &ask, "retired");
    store.prepare_deferred_migration_indexes().unwrap();
    {
        let drivers = prefrontal_core_module::harness_move_clients::registry(&rt);
        let cleanup = rt.run_retired_agent_cleanup(&wake, &drivers);
        tokio::pin!(cleanup);
        assert!(futures_util::poll!(cleanup.as_mut()).is_pending());
    }
    assert!(cleanup_pending(&store, &ask));
    assert!(unfinished(&store).is_none());
    drop(rt);
    drop(store);

    let (rt, store) = runtime(&dir, open(&dir));
    let wake = Arc::new(Notify::new());
    let drivers = prefrontal_core_module::harness_move_clients::registry(&rt);
    let cleanup = rt.run_retired_agent_cleanup(&wake, &drivers);
    tokio::pin!(cleanup);
    assert!(futures_util::poll!(cleanup.as_mut()).is_pending());
    assert!(cleanup_pending(&store, &ask));
    assert!(unfinished(&store).is_none());
    let epoch = store
        .begin_agent_identity_sync("test delayed receipt")
        .unwrap();
    let pull = IdentityPull::new(store.clone(), Arc::new(Notify::new()), Arc::new(|| Ok(())))
        .with_retirement_wake(wake.clone());
    assert!(pull
        .page(&ChangePage(terminal_page(false)), epoch)
        .await
        .unwrap());
    assert_eq!(store.locally_retired_hire_targets().unwrap(), [HIREE]);
    assert!(futures_util::poll!(cleanup.as_mut()).is_pending());
    assert!(!cleanup_pending(&store, &ask));
    assert!(
        matches!(unfinished(&store), Some(HireReply::Abandoned { code, agent_id }) if code == "hire_abandoned" && agent_id == HIREE)
    );
    assert_finished(&store, &ask, "retired");
}

#[tokio::test]
async fn retire_restart_reconciles_interrupted_attempt_before_spending_another() {
    let (dir, store) = fixture();
    let ask = retire_approval(&store, "Approve");
    let decision = due(&store, AT);
    let relay = ScriptedRelay::new(&ask, [dropped()]);
    let approval = ApprovedHire::from_recorded_approval(&store, &ask.request_id)
        .unwrap()
        .unwrap();
    assert_eq!(
        store.begin_hire_retire_attempt(&decision, AT).unwrap(),
        Ok(true)
    );
    assert!(dispatch_hire_retire(
        &store,
        &relay,
        json!({"agent_id": HIREE, "request_key": decision.request_key()}),
        &approval
    )
    .await
    .is_err());
    relay.assert_consumed();
    drop(store);

    let store = open(&dir);
    let now = AT + BACKOFF[0];
    let relay = ScriptedRelay::new(&ask, [deleted()]);
    assert_eq!(run_once(&store, &relay, now).await, Some("retired"));
    assert_eq!(due(&store, now).attempts, 1);
    relay.assert_consumed();
}
