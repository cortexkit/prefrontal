//! Activation on a destination runner that already holds the moved head, as
//! Model Runner does after its own half of the move: it serves neither
//! `harness.host_start` nor an adoption under another plan, and admits writes
//! only under the scope the session froze on the source computer.

use super::*;
use crate::runner_head::RunnerHeadPort;

const FROZEN_REF: &str = "f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0";
const FROZEN_EPOCH: u64 = 9;
/// The moved session arrives with the generations it accepted on the source
/// computer, far above anything the destination's own journal has reserved.
const ACCEPTED_GENERATION: u64 = 319;

fn core_owner() -> &'static str {
    prefrontal_core::module_name!("reserved:", "")
}

/// A runner holding the moved head under `owner`'s frozen scope. The route
/// stamp it checks is the agent's head scope row in the destination store,
/// which is what core stamps the route with.
pub(super) struct ModelRunner {
    store: Arc<AlfonsoCoreStore>,
    owner: &'static str,
    calls: Mutex<Vec<String>>,
    pending: Mutex<Option<Value>>,
    accepted: Mutex<u64>,
    /// How many plans the runner refuses because a module changed its part.
    stale_plans: AtomicUsize,
}

impl ModelRunner {
    fn new(rig: &Rig, owner: &'static str) -> Arc<Self> {
        Arc::new(Self {
            store: rig.store.clone(),
            owner,
            calls: Mutex::default(),
            pending: Mutex::default(),
            accepted: Mutex::new(ACCEPTED_GENERATION),
            stale_plans: AtomicUsize::new(0),
        })
    }
}

#[async_trait::async_trait]
impl RunnerHeadPort for ModelRunner {
    async fn call(&self, method: &str, params: Value) -> Result<Value, subc_protocol::ErrorBody> {
        self.calls.lock().unwrap().push(method.into());
        let stamped = self
            .store
            .session_scope_for_agent(AGENT)
            .unwrap()
            .expect("the move installed a head scope");
        let accepted = *self.accepted.lock().unwrap();
        match method {
            // Recorded from Model Runner: it compares with the first plan of the chat.
            "session.adopt" => Err(serde_json::from_str(include_str!(
                "../../../../../../test-vectors/broca-adopt-import-v1/session.adopt.05-plan-exists.error.json"
            ))
            .unwrap()),
            "session.baseline" => Ok(json!({"state":"ready","baseline":{
                "accepted_generation":accepted,"applied_generation":ACCEPTED_GENERATION}})),
            "session.refresh" => {
                if self.owner != core_owner()
                    || stamped.scope_ref != FROZEN_REF
                    || stamped.scope_epoch <= FROZEN_EPOCH
                {
                    // The detail Model Runner sends with a scoped
                    // `scope_owner_mismatch` (its `ScopeOwnerMismatchDetail::Scoped`).
                    return Err(subc_protocol::ErrorBody::new(
                        "scope_owner_mismatch",
                        "this session is scoped to another owner or ref",
                    )
                    .with_detail(json!({
                        "kind":"scoped","owner":self.owner,"ref":FROZEN_REF,"scope_epoch":FROZEN_EPOCH,
                        "presented_principal":core_owner(),
                        "presented_scope":{"owner":core_owner(),"ref":stamped.scope_ref,"scope_epoch":stamped.scope_epoch},
                    })));
                }
                let stale = self.stale_plans.load(SeqCst);
                if stale > 0 {
                    self.stale_plans.store(stale - 1, SeqCst);
                    return Err(subc_protocol::ErrorBody::new(
                        "plan_stale",
                        "a module changed its tools",
                    ));
                }
                let generation = params["generation"].as_u64().unwrap();
                // Model Runner refuses a change at or below the generation it
                // already accepted, and writes nothing.
                if generation <= accepted {
                    return Err(subc_protocol::ErrorBody::new(
                        "generation_stale",
                        "a later generation was already accepted",
                    )
                    .with_detail(json!({"accepted":accepted})));
                }
                *self.accepted.lock().unwrap() = generation;
                *self.pending.lock().unwrap() = Some(params.clone());
                Ok(json!({"accepted_generation":generation,
                    "pending":{"generation":generation,"policy":params["policy"]},
                    "run_in_progress":false,
                    "applies_from_next_run":params["policy"] == "immediately"}))
            }
            _ => Err(subc_protocol::ErrorBody::new(
                "unknown_method",
                format!("{method} is not served for a session this runner already holds"),
            )),
        }
    }
}

fn residence_state(rig: &Rig) -> String {
    rig.conn()
        .query_row(
            "SELECT residence_state FROM agent_residence WHERE agent_id='head'",
            [],
            |r| r.get(0),
        )
        .unwrap()
}

#[tokio::test]
async fn model_runner_move_takes_the_frozen_scope_and_sends_the_plan_as_pending() {
    let (a, b) = two_stores();
    let (_, door) = export(&a, CUT).await;
    let receiver = Receiver::new(&b);
    let runner = ModelRunner::new(&b, core_owner());
    *receiver.model_runner.lock().unwrap() = Some(runner.clone());
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap();

    let scope = b.store.session_scope_for_agent(AGENT).unwrap().unwrap();
    assert_eq!(scope.scope_ref, FROZEN_REF);
    assert!(scope.scope_epoch > FROZEN_EPOCH);
    assert_eq!(
        b.store.session_scope_epoch_floor(FROZEN_REF).unwrap(),
        Some(scope.scope_epoch)
    );
    assert_eq!(receiver.scope_changes.load(SeqCst), 1);
    let binding = b.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert!(binding.adopted_at_ms.is_some());
    assert_eq!(binding.plan_identity, "plan-1");
    let pending = runner
        .pending
        .lock()
        .unwrap()
        .clone()
        .expect("the pinned plan reached the runner as a pending change");
    assert_eq!(pending["plan"], binding.plan);
    assert_eq!(pending["generation"], ACCEPTED_GENERATION + 1);
    assert_eq!(pending["policy"], "immediately");
    // Neither an adoption nor a host start was sent: the runner refused the
    // first refresh under the minted ref and took it under the frozen one.
    assert_eq!(
        *runner.calls.lock().unwrap(),
        [
            "session.baseline",
            "session.refresh",
            "session.baseline",
            "session.refresh"
        ]
    );
    assert!(receiver.sent.lock().unwrap().is_empty());
    assert_eq!(residence_state(&b), "live");
    assert!(!b.store.agent_move_reserved(AGENT).unwrap());
}

/// The runner keeps the chat under the scope that opened it and runs the
/// person's own messages under it too, before core has sent anything. So the
/// scope has to be the chat's from its first publishing here on.
#[tokio::test]
async fn a_moved_head_arrives_with_the_scope_its_chat_was_opened_under() {
    let (a, b) = two_stores();
    a.store.register_head_session_scope(AGENT, 10).unwrap();
    a.sql(&format!(
        "UPDATE session_scope SET scope_ref='{FROZEN_REF}',scope_epoch={FROZEN_EPOCH},epoch_floor={FROZEN_EPOCH}
          WHERE agent_id='{AGENT}'"
    ));
    let (_, door) = export(&a, CUT).await;
    let receiver = Receiver::new(&b);
    let runner = ModelRunner::new(&b, core_owner());
    *receiver.model_runner.lock().unwrap() = Some(runner.clone());
    for op in ["agent_data.import", "agent_data.activate"] {
        receive(&b, &door, &receiver, op, CUT).await.unwrap();
    }

    let scope = b.store.session_scope_for_agent(AGENT).unwrap().unwrap();
    assert_eq!(scope.scope_ref, FROZEN_REF);
    assert!(scope.scope_epoch > FROZEN_EPOCH);
    assert_eq!(
        *runner.calls.lock().unwrap(),
        ["session.baseline", "session.refresh"],
        "the runner had nothing to refuse"
    );
    assert_eq!(receiver.scope_changes.load(SeqCst), 0);
}

#[tokio::test]
async fn model_runner_gives_an_archived_chat_back_whose_first_plan_was_another() {
    use super::super::archive;

    let rig = Rig::new();
    let (_, door) = export(&rig, CUT).await;
    archive::archived(&rig);
    archive::release(&rig, &door).await;
    door.restore(OTHER_CUT, Some(CUT));
    let receiver = Receiver::new(&rig);
    let runner = ModelRunner::new(&rig, core_owner());
    *receiver.model_runner.lock().unwrap() = Some(runner.clone());
    archive::import(&rig, &door, &receiver).await;
    receive(&rig, &door, &receiver, "agent_data.activate", OTHER_CUT)
        .await
        .unwrap();

    let binding = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(binding.native_session, "session", "no second, empty chat");
    assert!(binding.adopted_at_ms.is_some());
    assert_eq!(runner.calls.lock().unwrap()[0], "session.adopt");
    let pending = runner.pending.lock().unwrap().clone().unwrap();
    assert_eq!(pending["generation"], ACCEPTED_GENERATION + 1);
}

#[tokio::test]
async fn model_runner_gets_a_new_plan_after_it_refused_a_stale_one() {
    let (a, b) = two_stores();
    let (_, door) = export(&a, CUT).await;
    let receiver = Receiver::new(&b);
    let runner = ModelRunner::new(&b, core_owner());
    runner.stale_plans.store(1, SeqCst);
    *receiver.model_runner.lock().unwrap() = Some(runner.clone());
    for op in ["agent_data.import", "agent_data.activate"] {
        receive(&b, &door, &receiver, op, CUT).await.unwrap();
    }
    let binding = b.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(binding.plan_identity, "plan-2");
    let pending = runner.pending.lock().unwrap().clone().unwrap();
    assert_eq!(pending["plan"], binding.plan);
    assert_eq!(pending["generation"], ACCEPTED_GENERATION + 1);
}

/// The moved session's generations come from the source computer. The first
/// ordinary plan refresh on this computer must go out above the one the move
/// sent, or the runner refuses it as stale and the change never lands.
#[tokio::test]
async fn a_plan_refresh_after_the_move_goes_above_the_moved_plans_generation() {
    use crate::runner_head_refresh::{refresh, RefreshAction};
    let (a, b) = two_stores();
    let (_, door) = export(&a, CUT).await;
    let receiver = Receiver::new(&b);
    let runner = ModelRunner::new(&b, core_owner());
    *receiver.model_runner.lock().unwrap() = Some(runner.clone());
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap();
    assert_eq!(*runner.accepted.lock().unwrap(), ACCEPTED_GENERATION + 1);

    let binding = b.store.runner_head_binding(AGENT).unwrap().unwrap();
    let next = json!({"plan":"changed after the move"});
    let outcome = refresh(&b.store, &binding, runner.as_ref(), &next, None, false, 60)
        .await
        .expect("the runner took the refresh");
    assert_eq!(outcome.action, RefreshAction::Sent);
    assert_eq!(outcome.status["outcome"], "accepted");
    assert_eq!(outcome.status["generation"], ACCEPTED_GENERATION + 2);
    let pending = runner.pending.lock().unwrap().clone().unwrap();
    assert_eq!(pending["plan"], next);
    assert_eq!(pending["generation"], ACCEPTED_GENERATION + 2);
    assert_eq!(
        b.store.runner_head_binding(AGENT).unwrap().unwrap().plan,
        next
    );
}

#[tokio::test]
async fn a_scope_frozen_by_another_owner_is_left_alone_and_activation_waits() {
    let (a, b) = two_stores();
    let (_, door) = export(&a, CUT).await;
    let receiver = Receiver::new(&b);
    let runner = ModelRunner::new(&b, "reserved:basal");
    *receiver.model_runner.lock().unwrap() = Some(runner.clone());
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    let error = receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::Busy);

    let scope = b.store.session_scope_for_agent(AGENT).unwrap().unwrap();
    assert_ne!(scope.scope_ref, FROZEN_REF);
    assert!(b
        .store
        .session_scope_epoch_floor(FROZEN_REF)
        .unwrap()
        .is_none());
    assert_eq!(receiver.scope_changes.load(SeqCst), 0);
    assert!(runner.pending.lock().unwrap().is_none());
    assert!(b
        .store
        .runner_head_binding(AGENT)
        .unwrap()
        .unwrap()
        .adopted_at_ms
        .is_none());
    assert_eq!(residence_state(&b), "migrating");
    assert_eq!(
        b.store.agent_move_incoming(CUT).unwrap().unwrap().step,
        IncomingStep::Adopting
    );
}

/// A runner that starts a program, with a chat that came back from its archive and
/// holds another plan than the one that is sent now.
struct ReopenedChat {
    calls: Mutex<Vec<(String, Value)>>,
}

#[async_trait::async_trait]
impl RunnerHeadPort for ReopenedChat {
    async fn call(&self, method: &str, params: Value) -> Result<Value, subc_protocol::ErrorBody> {
        self.calls
            .lock()
            .unwrap()
            .push((method.into(), params.clone()));
        Ok(match method {
            "harness.host_start" => json!({"applied_plan_digest":"new"}),
            "session.adopt" => {
                return Err(subc_protocol::ErrorBody::new(
                    "plan_drift",
                    "the chat has another plan",
                )
                .with_detail(json!({"frozen":"accepted-last","sent":"new"})))
            }
            "session.baseline" => json!({"state":"ready","baseline":{"accepted_generation":4}}),
            "session.refresh" => json!({"accepted_generation":params["generation"]}),
            other => panic!("{other} has no place in bringing a chat back"),
        })
    }
}

#[tokio::test]
async fn a_reopened_chat_with_another_plan_gets_the_new_one_as_a_change() {
    let chat = ReopenedChat {
        calls: Mutex::default(),
    };
    let binding = RunnerHeadBinding {
        agent_id: AGENT.into(),
        runner_module: "thalamus-harness".into(),
        harness: "opencode2".into(),
        native_session: "ses_reopened".into(),
        project_root: "/work".into(),
        model: json!({"provider":"example","model":"example"}),
        plan: json!({"plan":"new"}),
        plan_identity: "new".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    let model = serde_json::from_value(binding.model.clone()).unwrap();
    let taken = crate::runner_head_runtime::start_moved_host(
        &chat,
        &json!({"capabilities":["adopt"]}),
        &binding,
        &model,
    )
    .await
    .unwrap();
    assert_eq!(taken, MoveAdoption::Pending { generation: 5 });
    let calls = chat.calls.lock().unwrap();
    let methods: Vec<_> = calls.iter().map(|(method, _)| method.as_str()).collect();
    assert_eq!(
        methods,
        [
            "harness.host_start",
            "session.adopt",
            "session.baseline",
            "session.refresh"
        ]
    );
    assert_eq!(calls[3].1["plan"], binding.plan);
}
