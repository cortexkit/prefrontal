use super::*;
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core_store::inbox::{
    ActivityObservation, BytesCommit, BytesReply, ClaimReply, ClaimTrigger, DndLayerKey,
    InboxClaim, InboxContext, InboxTarget, MoveHoldOwner, ReceiptOutcome, RenderedMember,
};
use prefrontal_core_store::runner_head::switch_harness::app::{
    AppSwitchPostpoint, NewestMessage, PartEnd, SealedFreezeReply, SealedHistory, SealedPart,
    SwitchCall,
};
use prefrontal_test_support::ScratchDir;
use rusqlite::{params, Connection};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

mod every_fonso;
mod reverse_samples;
mod sealed_commit;
mod stall_notices;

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
    refuse_start_once: AtomicBool,
    start_not_sent: bool,
    refuse_adopt_once: AtomicBool,
    abort_error: Option<&'static str>,
    land_during_compose: Option<String>,
    /// A runner refusal the next host start answers with, as decoded from the wire.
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
            refuse_start_once: AtomicBool::new(false),
            start_not_sent: false,
            refuse_adopt_once: AtomicBool::new(false),
            abort_error: None,
            land_during_compose: None,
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

    async fn call(&self, params: Value) -> Result<Value, ErrorBody> {
        switch_harness(&self.rig.store, self, params, true).await
    }

    async fn prepare(&self, harness: &str) -> String {
        self.call(prepare_params(harness, "anthropic"))
            .await
            .unwrap()["switch_id"]
            .as_str()
            .unwrap()
            .into()
    }

    async fn commit(&self, id: &str) -> Result<Value, ErrorBody> {
        self.call(json!({"action":"commit","switch_id":id,"session_id":self.new_session}))
            .await
    }

    async fn abort(&self, id: &str) -> Result<Value, ErrorBody> {
        self.call(json!({"action":"abort","switch_id":id})).await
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

fn prepare_params(harness: &str, provider: &str) -> Value {
    json!({"action":"prepare","agent_id":AGENT,"harness":harness,"model":{"provider":provider,"model":"synthetic-model"}})
}

#[tokio::test]
async fn operator_commit_and_abort_do_not_touch_an_app_switch_after_move_memory() {
    let rig = Rig::new("opencode2");
    let source = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    let model = json!({"provider":"anthropic","model":"synthetic-model"});
    assert_eq!(
        rig.store
            .start_app_runner_head_switch(
                "app-owned",
                AGENT,
                Some(&source),
                "claude-code",
                &model,
                1
            )
            .unwrap(),
        StartSwitch::Held
    );
    assert!(rig
        .store
        .mark_runner_head_switch_drained("app-owned", 2)
        .unwrap());
    assert_eq!(
        rig.store
            .enter_app_runner_head_switch_postpoint("app-owned", 3)
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
    let fake = Fake::new(&rig);
    let changes = rig
        .store
        .change_feed()
        .subscribe(Some(&["runner_head_harness_switch"]));
    assert_eq!(
        fake.commit("app-owned").await.unwrap_err().code,
        "runner_head_switch_app_owned"
    );
    assert_eq!(
        fake.abort("app-owned").await.unwrap_err().code,
        "runner_head_switch_app_owned"
    );
    fake.assert_calls(&[]);
    assert!(changes.take().is_none());
    assert!(rig.held());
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
        if let Some(attempt) = &self.land_during_compose {
            self.rig
                .store
                .inbox_receipt(attempt, &ReceiptOutcome::Landed, now())
                .unwrap();
        }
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
        if self.refuse_start_once.swap(false, Ordering::SeqCst) {
            if self.start_not_sent {
                return Err(host_start_not_sent(()));
            }
            return Err(StartFailure {
                error: refuse("fixture", ""),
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

    async fn abort_translation(&self, source: &RunnerHeadBinding) -> Result<(), ErrorBody> {
        self.record("abort_translation", source);
        assert_eq!(
            self.rig.store.runner_head_binding(AGENT).unwrap().unwrap(),
            *source
        );
        self.abort_error
            .map_or(Ok(()), |code| Err(refuse(code, "")))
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
        let runner = Fake::new(&rig);
        let id = runner.prepare(destination).await;
        assert!(rig.held());
        assert_eq!(
            rig.store
                .runner_head_binding(AGENT)
                .unwrap()
                .unwrap()
                .native_session,
            OLD
        );
        runner.commit(&id).await.unwrap();
        runner.commit(&id).await.unwrap();
        assert_eq!(
            runner.abort(&id).await.unwrap_err().code,
            "runner_head_switch_committed"
        );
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
async fn commit_refuses_a_session_name_the_destination_harness_cannot_use() {
    let rig = Rig::new("claude-code");
    let runner = Fake::new(&rig);
    let id = runner.prepare("opencode2").await;
    let refusal = runner
        .call(json!({"action":"commit","switch_id":id,"session_id":"fa4e0000-0000-4000-8000-000000000015"}))
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "invalid_params");
    assert!(refusal.message.contains("opencode2"), "{}", refusal.message);
    assert!(rig.held());
    runner.assert_calls(&[]);
}

#[tokio::test]
async fn identical_prepare_after_restart_returns_existing_switch_and_hold() {
    let rig = Rig::new("opencode2");
    let id = Fake::new(&rig).prepare("claude-code").await;
    let rig = rig.restart();
    let runner = Fake::new(&rig);

    assert_eq!(runner.prepare("claude-code").await, id);
    assert!(rig.held());
    let (switches, holds): (i64, i64) = rig
        .conn()
        .query_row(
            "SELECT (SELECT COUNT(*) FROM runner_head_harness_switch WHERE agent_id=?1),
                    (SELECT COUNT(*) FROM inbox_move_hold_claim WHERE agent_id=?1)",
            [AGENT],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!((switches, holds), (1, 1));
    runner.abort(&id).await.unwrap();
    assert!(!rig.held());
}

#[tokio::test]
async fn prepare_with_different_target_returns_busy_with_open_switch_id() {
    let rig = Rig::new("opencode2");
    let runner = Fake::new(&rig);
    let id = runner.prepare("claude-code").await;
    let mut different_model = prepare_params("claude-code", "anthropic");
    different_model["model"]["model"] = json!("other-model");

    for request in [different_model, prepare_params("opencode2", "anthropic")] {
        let error = runner.call(request).await.unwrap_err();
        assert_eq!(error.code, "runner_head_switch_busy");
        assert_eq!(error.detail, Some(json!({"switch_id":id})));
    }
    assert!(rig.held());
}

#[tokio::test]
async fn restart_keeps_switch_and_the_held_item_reaches_the_new_session() {
    let rig = Rig::new("opencode2");
    let id = Fake::new(&rig).prepare("claude-code").await;
    let item = rig.item();
    let rig = rig.restart();
    assert!(rig.held());
    assert_eq!(rig.claim(&item, 3), ClaimReply::NothingClaimable);
    let runner = Fake::new(&rig);
    runner.commit(&id).await.unwrap();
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
async fn abort_calls_thalamus_before_clearing_only_the_switch_claim() {
    let rig = Rig::new("opencode2");
    let original = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    let key = DndLayerKey::MoveHold(AGENT.into());
    for owner in [MoveHoldOwner::Person, MoveHoldOwner::Restart] {
        let at = now();
        rig.store
            .inbox_dnd_set_for(&key, Some(at + 60_000), at, owner)
            .unwrap()
            .unwrap();
    }
    let runner = Fake::new(&rig);
    let id = runner.prepare("claude-code").await;
    runner.abort(&id).await.unwrap();
    assert_eq!(
        rig.store.runner_head_binding(AGENT).unwrap(),
        Some(original)
    );
    assert!(rig.held());
    assert!(
        rig.store
            .inbox_dnd_clear_for(&key, now(), MoveHoldOwner::Restart)
            .unwrap()
            .cleared
    );
    assert!(rig.held());
    assert!(
        rig.store
            .inbox_dnd_clear_for(&key, now(), MoveHoldOwner::Person)
            .unwrap()
            .cleared
    );
    assert!(!rig.held());
    runner.assert_calls(&[("abort_translation", OLD)]);
}

#[tokio::test]
async fn abort_refusal_from_thalamus_keeps_the_hold_and_binding() {
    let rig = Rig::new("opencode2");
    let runner = Fake::new(&rig);
    let id = runner.prepare("claude-code").await;
    for (wire, code) in [
        ("transport_failure", "runner_head_switch_abort_failed"),
        ("harness_move_committed", "runner_head_switch_committed"),
    ] {
        let failure = Fake {
            abort_error: Some(wire),
            ..Fake::new(&rig)
        };
        assert_eq!(failure.abort(&id).await.unwrap_err().code, code);
        assert!(rig.held());
        failure.assert_calls(&[("abort_translation", OLD)]);
    }
    runner.abort(&id).await.unwrap();
    assert!(!rig.held());
}

#[tokio::test]
async fn refused_host_start_restores_source_scope() {
    for start_not_sent in [false, true] {
        let rig = Rig::new("opencode2");
        let runner = Fake {
            start_not_sent,
            refuse_start_once: AtomicBool::new(true),
            ..Fake::new(&rig)
        };
        let id = runner.prepare("claude-code").await;
        assert_eq!(
            runner.commit(&id).await.unwrap_err().code,
            "runner_head_switch_host_start_failed"
        );
        let scope = rig.store.session_scope_for_agent(AGENT).unwrap().unwrap();
        assert_eq!(scope.bound_session, Some(format!("opencode2:{OLD}")));
        runner.abort(&id).await.unwrap();
        assert!(!rig.held());
        runner.assert_calls(&[
            ("compose", NEW),
            ("host_start", NEW),
            ("abort_translation", OLD),
        ]);
    }
}

#[tokio::test]
async fn host_started_adopt_failure_refuses_abort_and_retry_resumes_adopt() {
    let rig = Rig::new("opencode2");
    let runner = Fake::new(&rig);
    let id = runner.prepare("claude-code").await;
    runner.refuse_adopt_once.store(true, Ordering::SeqCst);
    assert_eq!(
        runner.commit(&id).await.unwrap_err().code,
        "runner_head_switch_adopt_failed"
    );
    runner.assert_calls(&[("compose", NEW), ("host_start", NEW), ("adopt", NEW)]);
    let scope_before = rig.store.session_scope_for_agent(AGENT).unwrap().unwrap();
    let rig = rig.restart();
    let runner = Fake::new(&rig);
    assert_eq!(
        runner.abort(&id).await.unwrap_err().code,
        "runner_head_switch_committed"
    );
    assert!(rig.held());
    runner.commit(&id).await.unwrap();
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
async fn refuses_commit_when_delivery_reached_old_session_after_hold() {
    let rig = Rig::new("opencode2");
    let (attempt, _) = rig.sending(3, OLD);
    let runner = Fake::new(&rig);
    let preparing = runner.prepare("claude-code");
    tokio::pin!(preparing);
    tokio::select! {
        _ = &mut preparing => panic!("prepare answered while send was in progress"),
        _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
    }
    assert!(rig.held());
    rig.store.inbox_mark_send_returned(&attempt, now()).unwrap();
    let id = tokio::time::timeout(std::time::Duration::from_secs(5), &mut preparing)
        .await
        .unwrap();
    rig.store
        .inbox_receipt(&attempt, &ReceiptOutcome::Landed, now() + 1)
        .unwrap();
    assert_eq!(
        runner.commit(&id).await.unwrap_err().code,
        "runner_head_switch_source_received"
    );
    assert!(rig.held());
    runner.assert_calls(&[]);
}

#[tokio::test]
async fn commit_lands_the_drain_mark_once_the_old_send_has_returned() {
    let rig = Rig::new("opencode2");
    let (attempt, _) = rig.sending(3, OLD);
    let source = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    let model = json!({"provider":"anthropic","model":"synthetic-model"});
    // The state an operator prepare answers with when its drain wait ends
    // while this send is still running: held, but never marked drained.
    assert_eq!(
        rig.store
            .start_runner_head_switch(
                "undrained",
                AGENT,
                Some(&source),
                "claude-code",
                &model,
                now()
            )
            .unwrap(),
        StartSwitch::Held
    );
    assert!(!rig
        .store
        .mark_runner_head_switch_drained("undrained", now())
        .unwrap());
    // The old send then returns without landing; its item goes back behind the hold.
    rig.store.inbox_mark_send_returned(&attempt, now()).unwrap();
    rig.store
        .inbox_receipt(
            &attempt,
            &ReceiptOutcome::Unsent(prefrontal_core_store::inbox::ReturnCause::Backoff),
            now(),
        )
        .unwrap();
    let runner = Fake::new(&rig);
    // Nothing is sending to the old session any more, so the commit the
    // refusal asks for goes ahead on the first try.
    runner.commit("undrained").await.unwrap();
    runner.commit("undrained").await.unwrap();
    runner.assert_calls(COMMIT_CALLS);
}

#[tokio::test]
async fn commit_succeeds_after_a_manual_drain_mark() {
    let rig = Rig::new("opencode2");
    let (attempt, _) = rig.sending(3, OLD);
    let source = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    let model = json!({"provider":"anthropic","model":"synthetic-model"});
    assert_eq!(
        rig.store
            .start_runner_head_switch(
                "undrained",
                AGENT,
                Some(&source),
                "claude-code",
                &model,
                now()
            )
            .unwrap(),
        StartSwitch::Held
    );
    rig.store.inbox_mark_send_returned(&attempt, now()).unwrap();
    rig.store
        .inbox_receipt(
            &attempt,
            &ReceiptOutcome::Unsent(prefrontal_core_store::inbox::ReturnCause::Backoff),
            now(),
        )
        .unwrap();
    // Landing the drain mark by hand is still enough for commit to run.
    assert!(rig
        .store
        .mark_runner_head_switch_drained("undrained", now())
        .unwrap());
    let runner = Fake::new(&rig);
    runner.commit("undrained").await.unwrap();
    runner.assert_calls(COMMIT_CALLS);
}

#[tokio::test]
async fn commit_refuses_while_the_old_send_is_still_in_flight() {
    let rig = Rig::new("opencode2");
    let (attempt, _) = rig.sending(3, OLD);
    let source = rig.store.runner_head_binding(AGENT).unwrap().unwrap();
    let model = json!({"provider":"anthropic","model":"synthetic-model"});
    assert_eq!(
        rig.store
            .start_runner_head_switch(
                "undrained",
                AGENT,
                Some(&source),
                "claude-code",
                &model,
                now()
            )
            .unwrap(),
        StartSwitch::Held
    );
    let runner = Fake::new(&rig);
    // A send is genuinely still running, so the single drain attempt in commit
    // cannot land and the operator is asked to retry.
    assert_eq!(
        runner.commit("undrained").await.unwrap_err().code,
        "runner_head_switch_draining"
    );
    assert!(rig.held());
    runner.assert_calls(&[]);
    // Once that send returns, the retry the refusal asks for goes ahead.
    rig.store.inbox_mark_send_returned(&attempt, now()).unwrap();
    rig.store
        .inbox_receipt(
            &attempt,
            &ReceiptOutcome::Unsent(prefrontal_core_store::inbox::ReturnCause::Backoff),
            now(),
        )
        .unwrap();
    runner.commit("undrained").await.unwrap();
    runner.assert_calls(COMMIT_CALLS);
}

#[tokio::test]
async fn refuses_host_start_when_delivery_lands_during_plan_composition() {
    let rig = Rig::new("opencode2");
    let (attempt, _) = rig.sending(3, OLD);
    rig.store.inbox_mark_send_returned(&attempt, now()).unwrap();
    let runner = Fake {
        land_during_compose: Some(attempt),
        ..Fake::new(&rig)
    };
    let id = runner.prepare("claude-code").await;
    assert_eq!(
        runner.commit(&id).await.unwrap_err().code,
        "runner_head_switch_source_received"
    );
    runner.assert_calls(&[("compose", NEW)]);
    assert!(rig.held());
    let scope = rig.store.session_scope_for_agent(AGENT).unwrap().unwrap();
    assert_eq!(scope.bound_session, Some(format!("opencode2:{OLD}")));
}

#[tokio::test]
async fn app_commit_ignores_late_landing_and_preserves_scope_across_start_failures() {
    use prefrontal_core_store::runner_head::switch_harness::app::AppSwitchPostpoint;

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
async fn refuses_invalid_source_model_and_unprivileged_requests() {
    let rig = Rig::new("opencode2");
    let runner = Fake::new(&rig);
    for (harness, provider, code) in [
        ("claude-code", "other", "runner_head_switch_model_provider"),
        ("opencode2", "anthropic", "runner_head_switch_no_source"),
    ] {
        assert_eq!(
            runner
                .call(prepare_params(harness, provider))
                .await
                .unwrap_err()
                .code,
            code
        );
    }
    let unauthorized = switch_harness(
        &rig.store,
        &runner,
        prepare_params("claude-code", "anthropic"),
        false,
    )
    .await;
    assert_eq!(unauthorized.unwrap_err().code, "operator_required");
    assert!(!rig.held());
    runner.assert_calls(&[]);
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
    let runner = Fake::new(&rig);
    runner.prepare("claude-code").await;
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
    let runner = Fake::new(&rig);
    let error = runner
        .call(prepare_params("claude-code", "anthropic"))
        .await
        .unwrap_err();
    assert_eq!(error.code, "runner_head_switch_busy");
    assert_eq!(error.detail, None);
    runner.assert_calls(&[]);
}
