use super::*;
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core_store::inbox::{
    ActivityObservation, BytesCommit, BytesReply, ClaimReply, ClaimTrigger, InboxClaim,
    InboxContext, InboxTarget, ReceiptOutcome, RenderedMember,
};
use prefrontal_core_store::runner_head::switch_harness::app::{
    AppSwitchPostpoint, NewestMessage, PartEnd, SealedFreezeReply, SealedHistory, SealedPart,
    SwitchCall,
};
use prefrontal_core_store::runner_head::switch_harness::StartSwitch;
use prefrontal_test_support::ScratchDir;
use rusqlite::{params, Connection};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

mod every_fonso;
mod reverse_samples;
mod sealed_commit;

const AGENT: &str = "switch-head";
const OLD: &str = "ses_switch_source";
const NEW: &str = "ses_switch_destination";
const SEALED: &str = "sealed";

struct Rig {
    dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
}

impl Rig {
    fn new(harness: &str) -> Self {
        let dir = ScratchDir::new("runner-head-switch");
        prefrontal_core_store::enable_test_ambient_root();
        let store = Arc::new(
            prefrontal_core_store::open_cut_migrated_for_tests(&Self::descriptor(&dir)).unwrap(),
        );
        let rig = Self { dir, store };
        let c = rig.conn();
        c.execute_batch("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('local-machine','local','local')").unwrap();
        c.execute("INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,created_at_ms,updated_at_ms,generation,row_json)
            VALUES(?1,'Switch Head',1,1,'switch-head','[]','head','project-head',1,1,1,'{}')", [AGENT]).unwrap();
        c.execute("INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,updated_at_ms)
            VALUES(?1,'local-machine',?2,?3,3,'live',1)", params![AGENT,harness,json!({"project_root":"/fixture","session":OLD}).to_string()]).unwrap();
        c.execute("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,host_started_at_ms,adopted_at_ms,created_at_ms,updated_at_ms)
            VALUES(?1,?2,?3,?4,'/fixture','{}','{}','source-plan',1,1,1,1)", params![AGENT,RUNNER,harness,OLD]).unwrap();
        rig
    }

    fn descriptor(dir: &ScratchDir) -> cortexkit_store_types::StorageDescriptor {
        prefrontal_core_store::dev_descriptor(
            "runner-head-switch",
            dir.join("store.db").to_string_lossy(),
        )
    }

    fn open(dir: &ScratchDir) -> Arc<AlfonsoCoreStore> {
        Arc::new(prefrontal_core_store::open_migrated_for_tests(&Self::descriptor(dir)).unwrap())
    }

    fn conn(&self) -> Connection {
        Connection::open(self.dir.join("store.db")).unwrap()
    }

    fn restart(self) -> Self {
        let Self { dir, store } = self;
        drop(store);
        let store = Self::open(&dir);
        Self { dir, store }
    }

    fn held(&self) -> bool {
        self.store.inbox_move_hold_active(&target()).unwrap()
    }

    fn item(&self) -> String {
        self.store
            .inbox_insert(
                &InboxContext::core("ordinary", Attention::Wake),
                &target(),
                &Notice::new(
                    "switch-test",
                    Content::text("queued notice"),
                    Attention::Wake,
                ),
                &[],
                10,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    }

    fn claim(&self, item: &str, epoch: i64) -> ClaimReply {
        self.store
            .inbox_claim(&InboxClaim {
                target: target(),
                candidate_ids: vec![item.into()],
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: epoch,
                observation: ActivityObservation {
                    boot_id: "test".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: now(),
            })
            .unwrap()
    }

    fn sending(&self, epoch: i64, session: &str) -> (String, String) {
        let item = self.item();
        let attempt = self.send_item(&item, epoch, session);
        (attempt, item)
    }

    fn send_item(&self, item: &str, epoch: i64, session: &str) -> String {
        let ClaimReply::Claimed(claim) = self.claim(item, epoch) else {
            panic!("expected a runnable delivery")
        };
        assert_eq!(claim.attempt.address["session"], session);
        let id = claim.attempt.attempt_id;
        assert_eq!(
            self.store
                .inbox_commit_bytes(&BytesCommit {
                    attempt_id: id.clone(),
                    members: vec![RenderedMember {
                        item_id: item.into(),
                        kept: true,
                        render_failed: false,
                        counted_only: false,
                    }],
                    bytes: b"notice".to_vec(),
                    bytes_hash: "notice-hash".into(),
                    wire_request: json!({}),
                    named_unconfirmed: vec![],
                    ride_only_ids: vec![],
                    now_ms: now(),
                })
                .unwrap(),
            BytesReply::Ready
        );
        assert!(self.store.inbox_mark_sending(&id, now()).unwrap());
        id
    }
}

fn target() -> InboxTarget {
    InboxTarget::Head(AGENT.into())
}

struct Fake<'a> {
    rig: &'a Rig,
    calls: Mutex<Vec<(&'static str, String)>>,
    refuse_compose_once: AtomicBool,
    /// The plan composed now names a compaction provider.
    plan_compacts: AtomicBool,
    refuse_adopt_once: AtomicBool,
    /// A runner failure the next host start answers with, as decoded from the wire.
    start_failure: Mutex<Option<StartFailure>>,
    /// How many host starts find that a module changed its part of the plan.
    stale_starts: AtomicUsize,
    new_session: &'static str,
    source_epoch: i64,
    /// The hold is gone once the runner took the chat over.
    lose_hold_after_adopt: bool,
}

impl<'a> Fake<'a> {
    fn new(rig: &'a Rig) -> Self {
        Self {
            rig,
            calls: Mutex::default(),
            refuse_compose_once: AtomicBool::new(false),
            plan_compacts: AtomicBool::new(false),
            refuse_adopt_once: AtomicBool::new(false),
            start_failure: Mutex::default(),
            stale_starts: AtomicUsize::new(0),
            new_session: NEW,
            source_epoch: 3,
            lose_hold_after_adopt: false,
        }
    }

    fn record(&self, call: &'static str, binding: &RunnerHeadBinding) {
        assert!(self.rig.held(), "the hold must outlast {call}");
        self.calls
            .lock()
            .unwrap()
            .push((call, binding.native_session.clone()));
    }

    fn assert_calls(&self, expected: &[(&str, &str)]) {
        let calls = self.calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .map(|(op, session)| (*op, session.as_str()))
                .collect::<Vec<_>>(),
            expected
        );
    }
}

fn switch_model() -> Value {
    json!({"provider":"anthropic","model":"synthetic-model"})
}

fn start_app_copy(rig: &Rig, id: &str, harness: &str, model: &Value) {
    let source = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(
        rig.store
            .start_app_runner_head_switch(id, AGENT, Some(&source), harness, model, now())
            .unwrap(),
        StartSwitch::Held
    );
}

fn stage_and_enter_postpoint(rig: &Rig, id: &str, session: &str, model: &Value) {
    assert!(rig
        .store
        .mark_runner_head_switch_drained(id, now())
        .unwrap());
    let row = rig.store.runner_head_switch(id).unwrap().unwrap();
    let destination = RunnerHeadBinding {
        harness: row.target_harness,
        native_session: session.into(),
        model: model.clone(),
        plan: Value::Null,
        plan_identity: String::new(),
        host_started_at_ms: None,
        adopted_at_ms: None,
        ..row.source
    };
    assert!(rig
        .store
        .stage_runner_head_switch(id, &destination, now())
        .unwrap());
    assert_eq!(
        rig.store
            .enter_app_runner_head_switch_postpoint(id, now())
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
}

fn app_past_postpoint(rig: &Rig, id: &str, harness: &str, session: &str, model: &Value) {
    start_app_copy(rig, id, harness, model);
    stage_and_enter_postpoint(rig, id, session, model);
}

/// Open a sealed switch to `harness` and take it past its check, with the
/// answer its import got.
fn sealed_past_the_check(rig: &Rig, harness: &str, import: &Value) -> SealedHistory {
    let source = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    let model = json!({"provider":"anthropic","model":"synthetic-model"});
    assert_eq!(
        rig.store
            .start_sealed_runner_head_switch(SEALED, AGENT, Some(&source), harness, &model, 1)
            .unwrap(),
        StartSwitch::Sealing
    );
    attempt(rig, SwitchCall::Freeze);
    let sealed = SealedHistory {
        parts: vec![SealedPart {
            store: RUNNER.into(),
            locator: "chat".into(),
            incarnation: "one".into(),
            position: "at-5".into(),
            first: 1,
            tag_before: 0,
            through: PartEnd {
                ordinal: 5,
                mid: "m5".into(),
                tag_checkpoint: 5,
            },
        }],
        fits: true,
        size: None,
        through: NewestMessage {
            mid: "m8".into(),
            source_entry: 8,
        },
    };
    assert!(rig
        .store
        .record_sealed_freeze_reply(SEALED, SealedFreezeReply::Frozen(Some(&sealed)), 3)
        .unwrap());
    attempt(rig, SwitchCall::Import);
    assert!(rig
        .store
        .record_app_runner_head_switch_call_reply(SEALED, SwitchCall::Import, import, 3)
        .unwrap());
    assert!(rig
        .store
        .mark_runner_head_switch_drained(SEALED, 4)
        .unwrap());
    assert_eq!(
        rig.store
            .enter_app_runner_head_switch_postpoint(SEALED, 5)
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
    sealed
}

fn attempt(rig: &Rig, call: SwitchCall) {
    assert!(rig
        .store
        .mark_app_runner_head_switch_call_attempted(SEALED, call, 2)
        .unwrap());
}

/// A chat that was imported without a move list starts without a compaction
/// provider or not at all. Antigravity takes such a chat too, although any other
/// one needs the head compaction preset there.
#[tokio::test]
async fn a_chat_without_a_list_never_starts_with_a_compaction_provider() {
    for harness in ["claude-code", "antigravity"] {
        let rig = Rig::new("opencode2");
        let import = json!({"session_id_new":"new", "session_ref_new":"ref"});
        sealed_past_the_check(&rig, harness, &import);
        let fake = Fake::new(&rig);
        fake.plan_compacts.store(true, Ordering::SeqCst);
        let refused = commit(&rig.store, &fake, SEALED, NEW).await.unwrap_err();
        assert_eq!(refused.code, MEMORY_LEFT_BEHIND, "{harness}");
        fake.assert_calls(&[("compose", NEW)]);
        let row = rig.store.runner_head_switch(SEALED).unwrap().unwrap();
        assert_eq!(row.destination.unwrap().plan_identity, "");
        assert!(!row.host_start_requested && rig.held());

        fake.plan_compacts.store(false, Ordering::SeqCst);
        fake.calls.lock().unwrap().clear();
        commit(&rig.store, &fake, SEALED, NEW).await.unwrap();
        fake.assert_calls(COMMIT_CALLS);
    }
}

/// The old session of a sealed switch must be closed before the switch counts as
/// committed, and only the driver closes it.
#[tokio::test]
async fn the_commit_of_a_sealed_switch_leaves_the_finish_to_its_driver() {
    let rig = Rig::new("opencode2");
    let id = SEALED;
    let import = json!({"session_id_new":"new", "session_ref_new":"ref",
        "list":{"id":"list","messages":1,"bytes":1,"sha256":"sum"}});
    let sealed = sealed_past_the_check(&rig, "claude-code", &import);
    let fake = Fake::new(&rig);
    // The driver repeats a commit whose reply it didn't get.
    for _ in 0..2 {
        commit(&rig.store, &fake, id, NEW).await.unwrap();
        let row = rig.store.runner_head_switch(id).unwrap().unwrap();
        assert_eq!(row.phase, SwitchPhase::Open);
        assert!(row.destination.unwrap().adopted_at_ms.is_some());
        assert!(rig.held());
    }
    attempt(&rig, SwitchCall::Leave);
    assert!(rig
        .store
        .record_app_runner_head_switch_call_reply(id, SwitchCall::Leave, &json!(true), 6)
        .unwrap());
    assert!(rig.store.finish_runner_head_switch(id, 7).unwrap());
    assert!(!rig.held());
    assert_eq!(
        rig.store.runner_head_sealed_parts(AGENT).unwrap(),
        Some(sealed.parts)
    );
}

#[async_trait]
impl SwitchRunner for Fake<'_> {
    async fn compose(
        &self,
        binding: &mut RunnerHeadBinding,
    ) -> Result<Option<prefrontal_core_store::runner_head_typed::RouteProjection>, ErrorBody> {
        self.record("compose", binding);
        if self.refuse_compose_once.swap(false, Ordering::SeqCst) {
            return Err(refuse("fixture", ""));
        }
        assert_eq!(binding.model["provider"], "anthropic");
        assert_eq!(
            self.rig
                .store
                .session_scope_for_agent(AGENT)
                .unwrap()
                .unwrap()
                .bound_session,
            Some(format!("{}:{}", binding.harness, self.new_session))
        );
        // Antigravity resumes a moved chat only with the head compaction preset.
        binding.plan = json!({"harness":binding.harness});
        if self.plan_compacts.load(Ordering::SeqCst) {
            binding.plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
        }
        binding.plan_identity = "destination-plan".into();
        Ok(None)
    }

    async fn host_start(&self, binding: &RunnerHeadBinding) -> Result<Value, StartFailure> {
        self.record("host_start", binding);
        if let Some(failure) = self.start_failure.lock().unwrap().take() {
            return Err(failure);
        }
        let stale = self.stale_starts.load(Ordering::SeqCst);
        if stale > 0 {
            self.stale_starts.store(stale - 1, Ordering::SeqCst);
            return Err(StartFailure {
                error: refuse("plan_stale", "a module changed its tools"),
                host_start_refused: true,
            });
        }
        Ok(json!({"applied_plan_digest":binding.plan_identity}))
    }

    async fn adopt(&self, binding: &RunnerHeadBinding) -> Result<(), ErrorBody> {
        self.record("adopt", binding);
        assert_eq!(binding.plan_identity, "destination-plan");
        if self.refuse_adopt_once.swap(false, Ordering::SeqCst) {
            return Err(refuse("fixture", ""));
        }
        if self.lose_hold_after_adopt {
            let c = self.rig.conn();
            c.execute_batch(
                "DELETE FROM inbox_move_hold_claim; DELETE FROM inbox_dnd_layer WHERE layer='move_hold'",
            )
            .unwrap();
        }
        Ok(())
    }

    async fn register(&self, binding: &RunnerHeadBinding) -> Result<(), ErrorBody> {
        self.record("register", binding);
        let residence = self
            .rig
            .store
            .get_agent_row(AGENT)
            .unwrap()
            .unwrap()
            .residence
            .unwrap();
        assert_eq!(residence.harness.as_str(), binding.harness);
        assert_eq!(
            serde_json::from_str::<Value>(&residence.address_json).unwrap()["session"],
            self.new_session
        );
        Ok(())
    }

    async fn end_binding(&self, source: &RunnerHeadBinding, epoch: i64) -> Result<(), ErrorBody> {
        self.record("end_binding", source);
        assert_eq!(epoch, self.source_epoch);
        assert_eq!(
            self.rig.store.runner_head_binding(AGENT).unwrap().unwrap(),
            *source
        );
        Ok(())
    }
}

const COMMIT_CALLS: &[(&str, &str)] = &[
    ("compose", NEW),
    ("host_start", NEW),
    ("adopt", NEW),
    ("register", NEW),
    ("end_binding", OLD),
];

#[tokio::test]
async fn switches_in_both_directions_without_releasing_source() {
    for (source, destination) in [("opencode2", "claude-code"), ("claude-code", "opencode2")] {
        let rig = Rig::new(source);
        app_past_postpoint(&rig, "app-switch", destination, NEW, &switch_model());
        let runner = Fake::new(&rig);
        assert!(rig.held());
        assert_eq!(
            rig.store
                .runner_head_binding(AGENT)
                .unwrap()
                .unwrap()
                .native_session,
            OLD
        );
        commit(&rig.store, &runner, "app-switch", NEW)
            .await
            .unwrap();
        commit(&rig.store, &runner, "app-switch", NEW)
            .await
            .unwrap();
        let binding = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
        assert_eq!(
            (&*binding.harness, &*binding.native_session),
            (destination, NEW)
        );
        assert!(binding.adopted_at_ms.is_some());
        assert!(!rig.held());
        runner.assert_calls(COMMIT_CALLS);
    }
}

#[tokio::test]
async fn restart_keeps_switch_and_the_held_item_reaches_the_new_session() {
    let rig = Rig::new("opencode2");
    start_app_copy(&rig, "app-switch", "claude-code", &switch_model());
    let item = rig.item();
    let rig = rig.restart();
    assert!(rig.held());
    assert_eq!(rig.claim(&item, 3), ClaimReply::NothingClaimable);
    stage_and_enter_postpoint(&rig, "app-switch", NEW, &switch_model());
    let runner = Fake::new(&rig);
    commit(&rig.store, &runner, "app-switch", NEW)
        .await
        .unwrap();
    let sent = rig.send_item(&item, 4, NEW);
    rig.store
        .inbox_receipt(&sent, &ReceiptOutcome::Landed, now())
        .unwrap();
    assert_eq!(
        rig.store.inbox_get(&item).unwrap().unwrap().state,
        ItemState::Landed
    );
    runner.assert_calls(COMMIT_CALLS);
}

#[tokio::test]
async fn adopt_failure_keeps_the_hold_and_a_retry_resumes_adopt() {
    let rig = Rig::new("opencode2");
    app_past_postpoint(&rig, "app-switch", "claude-code", NEW, &switch_model());
    let runner = Fake {
        refuse_adopt_once: AtomicBool::new(true),
        ..Fake::new(&rig)
    };
    assert_eq!(
        commit(&rig.store, &runner, "app-switch", NEW)
            .await
            .unwrap_err()
            .code,
        "fixture"
    );
    assert!(rig.held());
    runner.assert_calls(&[("compose", NEW), ("host_start", NEW), ("adopt", NEW)]);
    let scope_before = rig.store.session_scope_for_agent(AGENT).unwrap().unwrap();
    drop(runner);
    let rig = rig.restart();
    let runner = Fake::new(&rig);
    commit(&rig.store, &runner, "app-switch", NEW)
        .await
        .unwrap();
    runner.assert_calls(&[("adopt", NEW), ("register", NEW), ("end_binding", OLD)]);
    let scope_after = rig.store.session_scope_for_agent(AGENT).unwrap().unwrap();
    assert_eq!(scope_after.scope_epoch, scope_before.scope_epoch);
    assert_eq!(
        scope_after.bound_session,
        Some(format!("claude-code:{NEW}"))
    );
    assert!(!rig.held());
}

#[tokio::test]
async fn app_commit_ignores_late_landing_and_preserves_scope_across_start_failures() {
    let rig = Rig::new("opencode2");
    let (attempt, _) = rig.sending(3, OLD);
    rig.store.inbox_mark_send_returned(&attempt, now()).unwrap();
    let id = "app-irrevocable";
    let source = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    let model = json!({"provider":"anthropic","model":"synthetic-model"});
    assert_eq!(
        rig.store
            .start_app_runner_head_switch(id, AGENT, Some(&source), "claude-code", &model, now())
            .unwrap(),
        StartSwitch::Held
    );
    assert!(rig
        .store
        .mark_runner_head_switch_drained(id, now())
        .unwrap());
    let mut destination = source.clone();
    destination.harness = "claude-code".into();
    destination.native_session = NEW.into();
    destination.model = model;
    destination.plan = Value::Null;
    destination.plan_identity.clear();
    destination.host_started_at_ms = None;
    destination.adopted_at_ms = None;
    assert!(rig
        .store
        .stage_runner_head_switch(id, &destination, now())
        .unwrap());
    assert_eq!(
        rig.store
            .enter_app_runner_head_switch_postpoint(id, now())
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
    rig.store
        .inbox_receipt(&attempt, &ReceiptOutcome::Landed, now() + 1)
        .unwrap();
    assert!(load(&rig.store, id).unwrap().source_received);

    let owner_refusal = "invalid_params";
    let runner = Fake {
        refuse_compose_once: AtomicBool::new(true),
        start_failure: Mutex::new(Some(StartFailure {
            error: refuse(owner_refusal, ""),
            host_start_refused: true,
        })),
        ..Fake::new(&rig)
    };
    for code in ["runner_head_switch_plan_failed", owner_refusal] {
        assert_eq!(
            commit(&rig.store, &runner, id, NEW).await.unwrap_err().code,
            code
        );
        assert!(rig.held());
        assert!(load(&rig.store, id).unwrap().scope_staged);
        assert_eq!(
            rig.store
                .session_scope_for_agent(AGENT)
                .unwrap()
                .unwrap()
                .bound_session,
            Some(format!("claude-code:{NEW}"))
        );
    }
    assert!(commit(&rig.store, &runner, id, NEW).await.is_ok());
    assert_eq!(load(&rig.store, id).unwrap().phase, SwitchPhase::Committed);
    assert!(!rig.held());
    let calls = runner.calls.lock().unwrap();
    assert_eq!(calls.iter().filter(|(op, _)| *op == "adopt").count(), 1);
}

#[tokio::test]
async fn agent_move_and_harness_switch_exclude_each_other() {
    use prefrontal_core_store::agent_move::PrepareSource;
    let rig = Rig::new("opencode2");
    let cut = "11111111111111111111111111111111";
    let request = json!({"cutId":cut,"refs":[{"ref_kind":"agent","ref":AGENT}]});
    let begin = || {
        rig.store
            .begin_agent_move(AGENT, cut, &request["refs"], &request, now())
            .unwrap()
    };
    start_app_copy(&rig, "app-switch", "claude-code", &switch_model());
    assert!(matches!(begin(), PrepareSource::Busy("harness_switch")));

    let rig = Rig::new("opencode2");
    rig.conn().execute("INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms) VALUES(?1,'held_here',1,1)", [AGENT]).unwrap();
    let move_result = rig
        .store
        .begin_agent_move(AGENT, cut, &request["refs"], &request, now())
        .unwrap();
    assert!(
        matches!(move_result, PrepareSource::Frozen(_)),
        "{move_result:?}"
    );
    let source = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(
        rig.store
            .start_app_runner_head_switch(
                "app-switch",
                AGENT,
                Some(&source),
                "claude-code",
                &switch_model(),
                now()
            )
            .unwrap(),
        StartSwitch::Busy(None)
    );
}
