use super::carried_content::{destination, export, file, persona_inputs};
use super::release::{release_request, BOX_A, BOX_B};
use super::*;
use crate::agent_move::incoming::MoveAdoption;
use crate::agent_move::MoveReceiver;
use prefrontal_core_store::{
    agent_move::{IncomingStep, MoveCheckoutPlan, MoveContent, MoveHeader},
    runner_head::RunnerHeadBinding,
};
use std::{
    collections::BTreeSet,
    path::PathBuf,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
};

mod configuration;
mod known_here;
mod leftover;
pub(super) mod local_persona;
mod migrating_residence;
mod missing_tools;
mod model_runner;

pub(super) struct Receiver {
    path: PathBuf,
    root: PathBuf,
    refusal: Mutex<Option<(&'static str, RefusalCode)>>,
    unavailable: AtomicBool,
    pub(super) lose_adopt: AtomicBool,
    session_missing: AtomicBool,
    /// How many adoptions find that a module changed its part of the plan.
    pub(super) stale_plans: AtomicUsize,
    compose_calls: AtomicUsize,
    sent: Mutex<Vec<String>>,
    hosts: Mutex<BTreeSet<String>>,
    pub(super) resume_error: Mutex<Option<subc_protocol::ErrorBody>>,
    pub(super) archive_calls: Mutex<Vec<(String, String, String)>>,
    catalog: Option<Vec<Value>>,
    /// When set, adoption goes to this runner the way it goes to a runner
    /// without `harness.host_start`.
    model_runner: Mutex<Option<Arc<model_runner::ModelRunner>>>,
    scope_changes: AtomicUsize,
    /// When set, this runtime finds the folder, as in the running module.
    pub(super) folders: Option<Arc<crate::manager_runtime::ManagerRuntime>>,
}

impl Receiver {
    pub(super) fn new(rig: &Rig) -> Self {
        let root = rig.dir.join("checkout");
        std::fs::create_dir_all(&root).unwrap();
        Self {
            path: rig.dir.join("prepared.json"),
            root,
            refusal: Mutex::default(),
            unavailable: AtomicBool::new(false),
            lose_adopt: AtomicBool::new(false),
            session_missing: AtomicBool::new(false),
            stale_plans: AtomicUsize::new(0),
            compose_calls: AtomicUsize::new(0),
            sent: Mutex::default(),
            hosts: Mutex::default(),
            resume_error: Mutex::default(),
            archive_calls: Mutex::default(),
            catalog: None,
            model_runner: Mutex::default(),
            scope_changes: AtomicUsize::new(0),
            folders: None,
        }
    }

    fn archive_call(&self, op: &str, binding: &RunnerHeadBinding) {
        self.archive_calls.lock().unwrap().push((
            op.into(),
            binding.native_session.clone(),
            binding.plan_identity.clone(),
        ));
    }
    fn check(&self, step: &'static str) -> Result<(), ErrorBody> {
        if let Some((_, code)) = self
            .refusal
            .lock()
            .unwrap()
            .as_ref()
            .filter(|(at, _)| *at == step)
        {
            return Err(ErrorBody::new(
                code.clone(),
                format!("{step} refused for project-head"),
            ));
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl MoveReceiver for Receiver {
    fn prepared_plan(&self, _: &str) -> Result<PathBuf, ErrorBody> {
        Ok(self.path.clone())
    }
    async fn checkout(&self, header: &MoveHeader) -> Result<String, ErrorBody> {
        self.check("checkout")?;
        if let Some(runtime) = &self.folders {
            return runtime.checkout(header).await;
        }
        Ok(self.root.to_str().unwrap().into())
    }
    async fn preflight(
        &self,
        header: &MoveHeader,
        _: &MoveContent,
        root: &str,
    ) -> Result<MoveCheckoutPlan, ErrorBody> {
        self.check("compose")?;
        let missing_tool_providers = match &self.catalog {
            Some(catalog) => crate::runner_head_runtime::check_move_providers(header, catalog)?,
            None => Default::default(),
        };
        Ok(MoveCheckoutPlan {
            catalog_guard: None,
            missing_tool_providers,
            route_projection: None,
            project_root: root.into(),
            plan: Value::Null,
            identity: String::new(),
        })
    }
    async fn compose(&self, binding: &RunnerHeadBinding) -> Result<MoveCheckoutPlan, ErrorBody> {
        if self.unavailable.load(SeqCst) {
            return Err(ErrorBody::new(
                RefusalCode::Unavailable,
                "runner not present yet",
            ));
        }
        let n = self.compose_calls.fetch_add(1, SeqCst) + 1;
        if let Some(catalog) = &self.catalog {
            return Ok(missing_tools::compose(binding, catalog).await);
        }
        Ok(MoveCheckoutPlan {
            catalog_guard: None,
            missing_tool_providers: Default::default(),
            route_projection: Some(move_route_projection()),
            project_root: binding.project_root.clone(),
            plan: json!({"plan":n}),
            identity: format!("plan-{n}"),
        })
    }
    async fn adopt(&self, binding: &RunnerHeadBinding) -> Result<MoveAdoption, ErrorBody> {
        if self.session_missing.load(SeqCst) {
            return Ok(MoveAdoption::SessionMissing("session_unknown".into()));
        }
        let model_runner = self.model_runner.lock().unwrap().clone();
        if let Some(runner) = model_runner {
            return crate::runner_head_runtime::send_moved_plan(runner.as_ref(), binding).await;
        }
        self.archive_call("start_and_adopt", binding);
        self.sent
            .lock()
            .unwrap()
            .push(binding.plan_identity.clone());
        let stale = self.stale_plans.load(SeqCst);
        if stale > 0 {
            self.stale_plans.store(stale - 1, SeqCst);
            return Ok(MoveAdoption::PlanStale("a module changed its tools".into()));
        }
        self.hosts
            .lock()
            .unwrap()
            .insert(binding.plan_identity.clone());
        if self.lose_adopt.swap(false, SeqCst) {
            return Err(ErrorBody::new(
                RefusalCode::Unavailable,
                "runner reply lost after adoption",
            ));
        }
        Ok(MoveAdoption::Taken)
    }

    fn scope_changed(&self) {
        self.scope_changes.fetch_add(1, SeqCst);
    }

    async fn resume(&self, binding: &RunnerHeadBinding) -> Result<bool, ErrorBody> {
        self.archive_call("resume", binding);
        let model_runner = self.model_runner.lock().unwrap().clone();
        if let Some(runner) = model_runner {
            return crate::runner_head_runtime::find_archived_chat(runner.as_ref(), binding, false)
                .await;
        }
        match self.resume_error.lock().unwrap().take() {
            Some(error) if crate::agent_move::incoming::archived_session_gone(&error) => Ok(false),
            Some(error) => Err(ErrorBody::new(RefusalCode::Unavailable, error.message)),
            None => Ok(true),
        }
    }

    async fn refreshed_after_restore(&self, binding: &RunnerHeadBinding) {
        self.archive_call("refresh", binding);
    }
}

fn move_route_projection() -> prefrontal_core_store::runner_head_typed::RouteProjection {
    prefrontal_core_store::runner_head_typed::RouteProjection {
        selected_groups: ["prefrontal:board/v1".into()].into(),
        head_program_tools: true,
        ..Default::default()
    }
}

pub(super) async fn receive(
    rig: &Rig,
    door: &Door,
    receiver: &Receiver,
    op: &str,
    cut: &str,
) -> Result<Value, ErrorBody> {
    receive_request(rig, door, receiver, op, &request(cut)).await
}

pub(super) async fn receive_request(
    rig: &Rig,
    door: &Door,
    receiver: &Receiver,
    op: &str,
    request: &Value,
) -> Result<Value, ErrorBody> {
    handle_with_scope_sync(
        rig.store.clone(),
        door,
        Some(receiver),
        &rig.dir.join("files"),
        Some(&Principal::Reserved {
            module_id: "entorhinal".into(),
        }),
        op,
        request,
        50,
        &source_scope::ScopeAck { holds: true },
    )
    .await
}

#[tokio::test]
async fn incoming_shared_publication_survives_one_of_two_staged_cuts_aborting() {
    let (a, b) = two_stores();
    for rig in [&a, &b] {
        rig.sql("INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,created_at_ms,updated_at_ms,generation,row_json)
            VALUES ('second','Second',1,1,'second','[]','head','project-second',1,1,18,'{}');");
    }
    a.sql("INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,updated_at_ms)
        SELECT 'second',residence_machine_id,residence_harness,json_set(residence_address_json,'$.session','second-session'),residence_epoch,residence_state,updated_at_ms
        FROM agent_residence WHERE agent_id='head';
        INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms) VALUES('second','held_here',42,1);
        INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
        VALUES('second','runner','pi','second-session','/fixture','{}','{}','plan',1,1,1);");
    let digest = file(
        &a,
        "art_0000000000000031",
        AGENT,
        b"overlapping publication",
    );
    assert_eq!(
        file(
            &a,
            "art_0000000000000032",
            "second",
            b"overlapping publication"
        ),
        digest
    );
    let receiver = Receiver::new(&b);
    let (_, door) = export(&a, CUT).await;
    let other = Door::default();
    let call = json!({"cutId":OTHER_CUT,"refs":[{"ref_kind":"agent","ref":"second"}]});
    a.call(&other, "agent_data.prepare", &call).await.unwrap();
    a.call(&other, "agent_data.export", &call).await.unwrap();
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    refcounts(&a, &b);
    receive_request(&b, &other, &receiver, "agent_data.import", &call)
        .await
        .unwrap();
    refcounts(&a, &b);
    b.sql("CREATE TRIGGER injected_failure BEFORE INSERT ON agent_move_incoming_fence BEGIN SELECT RAISE(ABORT,'before either commit'); END;");
    assert_eq!(
        receive(&b, &door, &receiver, "agent_data.activate", CUT)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Unavailable
    );
    refcounts(&a, &b);
    assert_eq!(
        receive_request(&b, &other, &receiver, "agent_data.activate", &call)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Unavailable
    );
    refcounts(&a, &b);
    receive(&b, &door, &receiver, "agent_data.abort", CUT)
        .await
        .unwrap();
    let path = crate::artifacts_v2::cas_path(&b.dir.join("files"), &digest);
    assert_eq!(std::fs::read(&path).unwrap(), b"overlapping publication");
    refcounts(&a, &b);
    b.sql("DROP TRIGGER injected_failure;");
    receive_request(&b, &other, &receiver, "agent_data.activate", &call)
        .await
        .unwrap();
    assert_eq!(std::fs::read(path).unwrap(), b"overlapping publication");
    refcounts(&a, &b);
}

/// The runner refuses a stale plan every time, so each activation composes a new
/// one instead of offering the refused one again.
#[tokio::test]
async fn a_move_whose_plan_went_stale_is_activated_with_a_new_plan() {
    let (a, b) = two_stores();
    let (_, door) = export(&a, CUT).await;
    let receiver = Receiver::new(&b);
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    receiver.stale_plans.store(3, SeqCst);
    let error = receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap_err();
    assert_eq!(error.code, RefusalCode::Busy);
    assert!(error.message.contains("a module changed its tools"));
    assert_eq!(*receiver.sent.lock().unwrap(), ["plan-1", "plan-2"]);

    receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap();
    assert_eq!(
        *receiver.sent.lock().unwrap(),
        ["plan-1", "plan-2", "plan-3", "plan-4"]
    );
    let binding = b.store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(binding.plan_identity, "plan-4");
    assert_eq!(binding.plan, json!({"plan": 4}));
    assert!(binding.adopted_at_ms.is_some());
    assert!(!b.store.agent_move_reserved(AGENT).unwrap());
    refcounts(&a, &b);
}

fn refcounts(a: &Rig, b: &Rig) {
    a.refcounts();
    b.refcounts();
}

fn put_elsewhere(rig: &Rig) {
    rig.sql("UPDATE entorhinal_residence SET status='held_elsewhere',holder_box='aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',observed_at_ms=500 WHERE agent_id='head'");
}

fn candidates(rig: &Rig) -> Vec<String> {
    rig.store
        .fed_candidates(0, 100_000)
        .unwrap()
        .into_iter()
        .map(|candidate| candidate.item.item_id)
        .collect()
}

pub(super) fn two_stores() -> (Rig, Rig) {
    let a = Rig::with_machine("source-machine");
    let b = destination();
    for rig in [&a, &b] {
        file(
            rig,
            "art_00000000000000ff",
            "other",
            b"other agent's attachment",
        );
        rig.sql("INSERT INTO review(review_id,agent_id,opened_by_kind,subject_kind,subject_json,created_at_ms,updated_at_ms)
            VALUES ('other-review','other','user','file','{}',3,3);
            INSERT INTO review_event(review_id,kind,body_json,at_ms) VALUES ('other-review','created','{}',3);");
    }
    (a, b)
}

#[tokio::test]
async fn accepted_peer_delivery_replays_its_original_receipt_after_a_move() {
    use prefrontal_core_store::agent_registry::BeginDelivery;

    let (a, b) = two_stores();
    let hash = "a".repeat(64);
    let body = br#"{"kind":"peer_message","from_agent":"Other","content":"original"}"#;
    let conn = a.conn();
    prefrontal_core_store::bus_peer::register_functions(&conn).unwrap();
    conn.execute("INSERT INTO agent_delivery(agent_id,delivery_id,canonical_request_hash,
           canonical_body_bytes,urgency,state,accepted_disposition,committed_order,sender_agent_id)
           VALUES('head','already-accepted',?1,?2,'normal','accepted_delivered','delivered',7,'other')",
        rusqlite::params![hash, body.as_slice()]).unwrap();
    conn.execute("INSERT INTO agent_delivery(agent_id,delivery_id,canonical_request_hash,
           canonical_body_bytes,urgency,state,accepted_disposition,committed_order,queued_at_ms,expires_at_ms)
           VALUES('head','still-queued',?1,?2,'normal','accepted_queued','queued',8,3,4000000000000)",
        rusqlite::params![hash, body.as_slice()]).unwrap();
    let (_, door) = export(&a, CUT).await;
    let receiver = Receiver::new(&b);
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap();
    a.call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();
    b.store.set_entorhinal_residence_current(true);
    b.sql("UPDATE entorhinal_residence SET status='held_here',holder_box=NULL,epoch=42 WHERE agent_id='head'");

    assert_eq!(
        b.store
            .queue_agent_delivery(
                AGENT,
                Some("already-accepted"),
                &hash,
                body,
                "normal",
                None,
                Some("other"),
                None,
                false
            )
            .unwrap(),
        BeginDelivery::Recorded {
            disposition: "delivered".into(),
            committed_order: 7
        },
        "a resend must not be accepted as a new delivery"
    );
    assert!(a
        .store
        .get_agent_delivery(AGENT, "already-accepted")
        .unwrap()
        .is_none());
    assert_eq!(
        b.store
            .get_agent_delivery(AGENT, "already-accepted")
            .unwrap()
            .unwrap()
            .canonical_body_bytes
            .as_slice(),
        body
    );
    let announcements = |rig: &Rig| {
        rig.conn().query_row("SELECT count(*) FROM bus_outbox WHERE family='peer' AND object_key='head' AND object_key2='still-queued'", [], |row| row.get::<_, i64>(0)).unwrap()
    };
    assert_eq!(announcements(&a), 0);
    assert_eq!(announcements(&b), 1);
    let inbox_items = |rig: &Rig| {
        rig.conn().query_row("SELECT count(*) FROM inbox_peer_message WHERE recipient_agent_id='head' AND message_id='still-queued'", [], |row| row.get::<_, i64>(0)).unwrap()
    };
    assert_eq!(
        inbox_items(&b),
        1,
        "move installs a legacy delivery and its item together"
    );

    let (_, back) = export(&b, OTHER_CUT).await;
    let receiver = Receiver::new(&a);
    receive(&a, &back, &receiver, "agent_data.import", OTHER_CUT)
        .await
        .unwrap();
    receive(&a, &back, &receiver, "agent_data.activate", OTHER_CUT)
        .await
        .unwrap();
    assert_eq!(announcements(&a), 1);
    assert_eq!(
        inbox_items(&a),
        1,
        "moving the item again does not duplicate it"
    );
}

#[tokio::test]
async fn incoming_accepts_legacy_agent_move_format() {
    let (a, b) = two_stores();
    configuration::seed(&a);
    a.freeze_in("prefrontal-agent/2");
    let (header, door) = export(&a, CUT).await;
    assert_eq!(header.format, "prefrontal-agent/2");
    let hex = |format: &str| {
        format
            .bytes()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    {
        let mut bytes = door.0.lock().unwrap();
        *bytes = bytes.replacen(&hex("prefrontal-agent/2"), &hex("prefrontal-agent/1"), 1);
    }
    let receiver = Receiver::new(&b);
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap();
    assert_eq!(
        b.store.agent_move_header(CUT).unwrap().unwrap().format,
        "prefrontal-agent/1"
    );
    configuration::assert_empty(&b);
}

/// Consults don't travel with a moving head. They wait on the computer that ran
/// them, under the session the head had when it left.
#[tokio::test]
async fn a_head_that_changed_session_elsewhere_gets_its_consults_back_with_it() {
    let (a, b) = two_stores();
    super::results::finished_consult(&a, "left-behind", "session");
    b.sql(&format!("UPDATE entorhinal_residence SET status='held_elsewhere',holder_box='{BOX_A}' WHERE agent_id='head'"));
    let (_, door) = export(&a, CUT).await;
    let runner_b = Receiver::new(&b);
    for op in ["agent_data.import", "agent_data.activate"] {
        receive(&b, &door, &runner_b, op, CUT).await.unwrap();
    }
    a.call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();
    b.sql("UPDATE runner_head_binding SET native_session='elsewhere-session' WHERE agent_id='head';
        UPDATE agent_residence SET residence_address_json=json_set(residence_address_json,'$.session','elsewhere-session') WHERE agent_id='head';");

    let (_, back) = export(&b, OTHER_CUT).await;
    let runner_a = Receiver::new(&a);
    let caller = || {
        a.store
            .get_consult("left-behind")
            .unwrap()
            .unwrap()
            .caller_session
    };
    receive(&a, &back, &runner_a, "agent_data.import", OTHER_CUT)
        .await
        .unwrap();
    assert_eq!(caller().as_deref(), Some("session"));
    receive(&a, &back, &runner_a, "agent_data.activate", OTHER_CUT)
        .await
        .unwrap();
    assert_eq!(caller().as_deref(), Some("elsewhere-session"));
}

#[tokio::test]
async fn released_agent_moves_back_and_origin_hands_off_new_admissions_once() {
    use prefrontal_core_store::fed_handoff::{Custody, CustodyOutcome, Frame, Receive};
    let (a, b) = two_stores();
    let shared_id = "art_00000000000000a1";
    let digest = file(&a, shared_id, AGENT, b"shared round-trip attachment");
    a.conn()
        .execute(
            "INSERT INTO ask_artifact(request_id,ordinal,artifact_id) VALUES('other-ask',0,?1)",
            [shared_id],
        )
        .unwrap();
    b.sql(&format!("UPDATE entorhinal_residence SET status='held_elsewhere',holder_box='{BOX_A}' WHERE agent_id='head'"));
    let (_, door) = export(&a, CUT).await;
    let runner_b = Receiver::new(&b);
    receive(&b, &door, &runner_b, "agent_data.import", CUT)
        .await
        .unwrap();
    refcounts(&a, &b);
    receive(&b, &door, &runner_b, "agent_data.activate", CUT)
        .await
        .unwrap();
    refcounts(&a, &b);
    a.call(&door, "agent_data.release", &release_request(CUT, BOX_B))
        .await
        .unwrap();
    let a = a.restart();
    assert!(a.store.live_runner_head_bindings().unwrap().is_empty());
    assert!(a.store.artifact(shared_id).unwrap().is_some());
    refcounts(&a, &b);

    let (_, back) = export(&b, OTHER_CUT).await;
    let above = super::carried_content::inbox(&b, "ordinary", "above cutoff", json!({}));
    let runner_a = Receiver::new(&a);
    receive(&a, &back, &runner_a, "agent_data.import", OTHER_CUT)
        .await
        .unwrap();
    receive(&a, &back, &runner_a, "agent_data.activate", OTHER_CUT)
        .await
        .unwrap();
    assert_eq!(a.store.agent_move_destination(AGENT).unwrap(), None);
    assert_eq!(
        a.store
            .artifact(shared_id)
            .unwrap()
            .unwrap()
            .digest
            .as_deref(),
        Some(digest.as_str())
    );
    assert_eq!(runner_a.sent.lock().unwrap().len(), 1);
    refcounts(&a, &b);
    b.call(
        &back,
        "agent_data.release",
        &release_request(OTHER_CUT, BOX_A),
    )
    .await
    .unwrap();
    assert!(b.store.artifact(shared_id).unwrap().is_none());
    let after = super::carried_content::inbox(
        &b,
        "ordinary",
        "after release",
        json!({"local_only":"discarded"}),
    );
    let b = b.restart();
    a.store.set_entorhinal_residence_current(true);
    a.sql("UPDATE entorhinal_residence SET status='held_here',epoch=42 WHERE agent_id='head'");
    let account_b = format!("box_{BOX_B}");
    let account_a = format!("box_{BOX_A}");
    prefrontal_base::bus::handoff::pass(b.store.clone(), &account_b, 0, 100).unwrap();
    prefrontal_base::bus::handoff::pass(b.store.clone(), &account_b, 0, 101).unwrap();
    for (item, text) in [(&above, "above cutoff"), (&after, "after release")] {
        let wire: String = b
            .conn()
            .query_row(
                "SELECT frame_json FROM fed_handoff WHERE item_id=?1",
                [item],
                |r| r.get(0),
            )
            .unwrap();
        let frame: Frame = serde_json::from_str(&wire).unwrap();
        assert_eq!(frame.item.text, text);
        assert!(!wire.contains("local_only"));
        for _ in 0..2 {
            assert_eq!(
                a.store.fed_receive(&account_a, BOX_B, &frame, 102).unwrap(),
                Receive::Ack
            );
            let body: String = a.conn().query_row("SELECT payload_json FROM bus_outbox WHERE object_kind='custody' AND object_key=?1", [&frame.delivery_id], |r| r.get(0)).unwrap();
            let answer: Custody = serde_json::from_str(&body).unwrap();
            assert_eq!(answer.outcome, CustodyOutcome::Accepted);
            b.store
                .fed_custody(&account_b, BOX_A, &answer, 102)
                .unwrap();
        }
        assert_eq!(
            a.conn()
                .query_row(
                    "SELECT COUNT(*) FROM inbox_item WHERE idempotency_key=?1",
                    [&frame.delivery_id],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            1
        );
        assert_eq!(
            b.conn()
                .query_row(
                    "SELECT state FROM inbox_item WHERE item_id=?1",
                    [item],
                    |r| r.get::<_, String>(0)
                )
                .unwrap(),
            "delivered_remote"
        );
    }
    refcounts(&a, &b);
}

#[tokio::test]
async fn incoming_move_checkpoints_before_host_start_and_reuses_pinned_plan() {
    use prefrontal_core_store::runner_head_typed::{PlanRoutes, RouteProjection};
    let (a, b) = two_stores();
    let receiver = Receiver::new(&b);
    b.sql("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('old-machine','remote','paired');
        UPDATE agent_residence SET residence_machine_id='old-machine',residence_harness='pi',residence_address_json='{\"session\":\"old\"}',residence_epoch=70,residence_state='live' WHERE agent_id='head';");
    put_elsewhere(&b);
    a.sql("UPDATE runner_head_binding SET runner_module='thalamus-harness' WHERE agent_id='head';
        UPDATE agent_residence SET residence_address_json=json_set(residence_address_json,'$.route','runner','$.project_id','project-head') WHERE agent_id='head';");
    let item = a.post_for(AGENT, "move-this", json!({})).unwrap();
    let digest = file(&a, "art_0000000000000011", AGENT, b"attachment");
    file(&b, "art_0000000000000012", "other", b"attachment");
    persona_inputs(&a);
    a.sql("INSERT INTO persona_active_revision VALUES ('agent:head','head','fixture-persona','fixture-activation',10);
        INSERT INTO runner_head_observation(agent_id,observation_json) VALUES ('head','{\"primary_registered\":true,\"last_finished_run\":\"ran\",\"recent_finished_runs\":[\"ran\"],\"cursor\":14}');");
    let (_, door) = export(&a, CUT).await;
    refcounts(&a, &b);
    let imported = receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    assert_eq!(
        imported["items"][0]["sessionRef"].as_str(),
        door.1.lock().unwrap().as_deref()
    );
    assert!(b.store.agent_move_reserved(AGENT).unwrap());
    assert!(b.store.runner_head_binding(AGENT).unwrap().is_none());
    refcounts(&a, &b);

    let rt = crate::manager_runtime::ManagerRuntime::new_for_tests(
        b.store.clone(),
        b.dir.join("no-connection"),
        b.dir.join("store.db"),
        b.dir.to_path_buf(),
    );
    let prepare = rt
        .runner_head_prepare(json!({"agent_id":AGENT}))
        .await
        .unwrap_err();
    assert_eq!(prepare.code, "agent_move_frozen");
    assert_eq!(prepare.detail.unwrap()["retryable"], true);
    drop(rt);

    receiver.unavailable.store(true, SeqCst);
    assert_eq!(
        receive(&b, &door, &receiver, "agent_data.activate", CUT)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Busy
    );
    assert_eq!(
        b.store.agent_move_incoming(CUT).unwrap().unwrap().step,
        IncomingStep::Adopting
    );
    assert!(receiver.sent.lock().unwrap().is_empty());
    assert!(!candidates(&b).contains(&item));
    let b = b.restart();
    assert!(b.store.live_runner_head_bindings().unwrap().is_empty());
    assert!(b
        .store
        .live_runner_head_subscription_bindings()
        .unwrap()
        .is_empty());
    assert!(b.store.agent_move_reserved(AGENT).unwrap());
    assert_eq!(
        receive(&b, &door, &receiver, "agent_data.abort", CUT)
            .await
            .unwrap_err()
            .code,
        RefusalCode::InvalidState
    );
    assert!(!candidates(&b).contains(&item));
    refcounts(&a, &b);

    let mut competing = b.store.runner_head_binding(AGENT).unwrap().unwrap();
    competing.native_session = "wrong-head".into();
    assert!(b.store.record_runner_head_plan(&competing, 51).is_err());
    assert_eq!(
        b.store
            .runner_head_binding(AGENT)
            .unwrap()
            .unwrap()
            .native_session,
        "session"
    );
    receiver.unavailable.store(false, SeqCst);
    receiver.lose_adopt.store(true, SeqCst);
    // A host-started head takes this computer's ref from the route that
    // starts it here; activation must never re-key it.
    let installed_scope = b.store.session_scope_for_agent(AGENT).unwrap().unwrap();
    assert_eq!(
        receive(&b, &door, &receiver, "agent_data.activate", CUT)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Busy
    );
    refcounts(&a, &b);
    assert_eq!(
        receive(&b, &door, &receiver, "agent_data.activate", CUT)
            .await
            .unwrap(),
        json!({})
    );
    assert_eq!(*receiver.sent.lock().unwrap(), ["plan-1", "plan-1"]);
    assert_eq!(receiver.hosts.lock().unwrap().len(), 1);
    assert_eq!(receiver.compose_calls.load(SeqCst), 1);
    assert!(!b.store.agent_move_reserved(AGENT).unwrap());
    let activated_scope = b.store.session_scope_for_agent(AGENT).unwrap().unwrap();
    assert_eq!(activated_scope.scope_ref, installed_scope.scope_ref);
    assert_eq!(receiver.scope_changes.load(SeqCst), 0);
    assert!(!candidates(&b).contains(&item));
    let (machine,epoch,state,address):(String,i64,String,String) = b.conn().query_row("SELECT residence_machine_id,residence_epoch,residence_state,residence_address_json FROM agent_residence WHERE agent_id='head'",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).unwrap();
    assert_eq!(
        (machine.as_str(), epoch, state.as_str()),
        ("local-machine", 4, "live")
    );
    assert!(!address.contains("/fixture"));
    let checkout = receiver.root.to_str().unwrap();
    let adopted = b.store.runner_head_binding(AGENT).unwrap().unwrap();
    let protected = RouteProjection {
        protected: true,
        ..Default::default()
    };
    let shared_body = b
        .store
        .record_rechecked_runner_head_plan_mode(
            &RunnerHeadBinding {
                agent_id: "already-local".into(),
                native_session: "already-local-session".into(),
                ..adopted.clone()
            },
            false,
            1,
            None,
            Some(protected.clone()),
        )
        .unwrap();
    assert_eq!(
        b.store.applied_head_route_plan(&adopted).unwrap(),
        (
            adopted.plan.clone(),
            PlanRoutes::Projected(Some(move_route_projection()))
        )
    );
    assert_eq!(
        b.store.applied_head_route_plan(&shared_body).unwrap(),
        (adopted.plan, PlanRoutes::Protected(Some(protected)))
    );
    assert_eq!(
        b.store
            .agent_project_information(AGENT)
            .unwrap()
            .unwrap()
            .3
            .as_deref(),
        Some(checkout)
    );
    assert_eq!(
        b.store
            .runner_head_binding(AGENT)
            .unwrap()
            .unwrap()
            .project_root,
        checkout
    );
    assert_eq!(
        b.conn()
            .query_row(
                "SELECT observation_json FROM runner_head_observation WHERE agent_id='head'",
                [],
                |r| r.get::<_, String>(0)
            )
            .map(|s| serde_json::from_str::<Value>(&s).unwrap())
            .unwrap(),
        json!({"primary_registered":true,"last_finished_run":"ran","recent_finished_runs":["ran"]})
    );
    assert_eq!(
        std::fs::read(crate::artifacts_v2::cas_path(&b.dir.join("files"), &digest)).unwrap(),
        b"attachment"
    );
    assert_eq!(b.conn().query_row("SELECT count(*) FROM persona_source_revision WHERE source_revision_hash='fixture-persona'",[],|r|r.get::<_,i64>(0)).unwrap(),1);
    assert_eq!(
        receive(&b, &door, &receiver, "agent_data.import", CUT)
            .await
            .unwrap(),
        imported
    );
    assert_eq!(
        receive(&b, &door, &receiver, "agent_data.activate", CUT)
            .await
            .unwrap(),
        json!({})
    );

    let (_, return_door) = export(&b, OTHER_CUT).await;
    receive(&b, &return_door, &receiver, "agent_data.abort", OTHER_CUT)
        .await
        .unwrap();
    let b = b.restart();
    assert!(!candidates(&b).contains(&item));
    b.sql("UPDATE entorhinal_residence SET status='held_here',observed_at_ms=600 WHERE agent_id='head'");
    use crate::runtime_tests::others::inbox_runner_head_queue::CapturedSender;
    let rt = Arc::new(crate::manager_runtime::ManagerRuntime::new_for_tests(
        b.store.clone(),
        b.dir.join("no-connection"),
        b.dir.join("store.db"),
        b.dir.to_path_buf(),
    ));
    rt.recover_inbox_on_boot();
    let mut sent = CapturedSender::capture_adopted(&rt, "session");
    CapturedSender::elapse_quiet_window(&rt);
    rt.run_inbox_scheduler_pass().await;
    let sent = tokio::time::timeout(std::time::Duration::from_secs(3), sent.recv())
        .await
        .expect("the activated head's scheduler dispatched its carried item")
        .unwrap();
    assert!(sent.text.contains("move-this"));
    assert_eq!(sent.session_id, "session");
    CapturedSender::observe(&rt, "session", false);
    assert!(b
        .store
        .runner_head_observation(AGENT)
        .unwrap()
        .current_run
        .is_some());
    refcounts(&a, &b);
}

#[tokio::test]
async fn incoming_identity_checkout_and_composition_refusals_are_classified() {
    let (a, b) = two_stores();
    let receiver = Receiver::new(&b);
    let (_, door) = export(&a, CUT).await;
    b.sql("DELETE FROM agent_identity_replica_agent WHERE agent_id='head'");
    assert_eq!(
        receive(&b, &door, &receiver, "agent_data.import", CUT)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Busy
    );
    b.sql("INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,created_at_ms,updated_at_ms,generation,row_json)
        VALUES('head','Head',1,1,'head','[]','head','project-head',1,1,16,'{}');");
    assert_eq!(
        receive(&b, &door, &receiver, "agent_data.import", CUT)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Busy
    );
    b.sql("UPDATE agent_identity_replica_agent SET generation=17 WHERE agent_id='head'");
    *receiver.refusal.lock().unwrap() = Some(("checkout", RefusalCode::Unavailable));
    assert_eq!(
        receive(&b, &door, &receiver, "agent_data.import", CUT)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Unavailable
    );
    *receiver.refusal.lock().unwrap() = Some(("compose", RefusalCode::Busy));
    assert_eq!(
        receive(&b, &door, &receiver, "agent_data.import", CUT)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Busy
    );
    std::fs::write(&receiver.path, b"another operation owns this file").unwrap();
    let prepared = receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap_err();
    assert_eq!(prepared.code, RefusalCode::ParticipantFailed);
    assert!(prepared.message.contains(receiver.path.to_str().unwrap()));
    std::fs::remove_file(&receiver.path).unwrap();
    *receiver.refusal.lock().unwrap() = None;
    assert_eq!(
        receive(&b, &door, &receiver, "agent_data.import", CUT)
            .await
            .unwrap_err()
            .message,
        prepared.message
    );
    assert!(!b.store.agent_move_reserved(AGENT).unwrap());
    a.call(&door, "agent_data.abort", &request(CUT))
        .await
        .unwrap();
    refcounts(&a, &b);

    for (index, reason) in ["checkout", "compose", "terminal", "project"]
        .into_iter()
        .enumerate()
    {
        let cut = format!("{:032x}", index + 10);
        let (_, door) = export(&a, &cut).await;
        match reason {
            "terminal" => b.sql("UPDATE agent_identity_replica_agent SET terminal_reason='deleted',terminal_at_ms=3 WHERE agent_id='head'"),
            "project" => b.sql("UPDATE agent_identity_replica_agent SET terminal_reason=NULL,terminal_at_ms=NULL,project_id='other-project' WHERE agent_id='head'"),
            _ => *receiver.refusal.lock().unwrap() = Some((reason, RefusalCode::ParticipantFailed)),
        }
        assert_eq!(
            receive(&b, &door, &receiver, "agent_data.import", &cut)
                .await
                .unwrap_err()
                .code,
            RefusalCode::ParticipantFailed
        );
        assert!(!b.store.agent_move_reserved(AGENT).unwrap());
        a.call(&door, "agent_data.abort", &request(&cut))
            .await
            .unwrap();
        refcounts(&a, &b);
        *receiver.refusal.lock().unwrap() = None;
    }
}

#[tokio::test]
async fn incoming_collision_checks_leave_rows_intact_and_ignore_tombstone_and_runtime() {
    let (a, b) = two_stores();
    let receiver = Receiver::new(&b);
    for (index, conflict) in ["ask", "residence", "binding", "kept"]
        .into_iter()
        .enumerate()
    {
        let cut = format!("{:032x}", index + 20);
        let (_, door) = export(&a, &cut).await;
        match conflict {
            "ask" => b.sql("INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,asked_at) VALUES('head-ask','user','other-session','other','local',1)"),
            "residence" => b.sql("UPDATE agent_residence SET residence_machine_id='local-machine',residence_harness='pi',residence_address_json='{\"session\":\"local\"}',residence_epoch=22,residence_state='live' WHERE agent_id='head'"),
            "binding" => b.sql("INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms) VALUES('head','runner','pi','local','/local','{}','{}','local',1,1)"),
            "kept" => b.sql("INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms) VALUES('past','head','[]','exported',1);
                INSERT INTO agent_move_tombstone(agent_id,cut_id,destination_machine_id) VALUES('head','past','old-machine');
                INSERT INTO agent_move_kept VALUES('past','ask_requests','[\"kept-ask\"]');
                INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,asked_at) VALUES('kept-ask','user','other-session','head','changed',1)"),
            _ => unreachable!(),
        }
        let refusal = receive(&b, &door, &receiver, "agent_data.import", &cut)
            .await
            .unwrap_err();
        assert_eq!(
            refusal.code,
            RefusalCode::LocalAdvanced,
            "{conflict}: {refusal:?}"
        );
        if conflict == "kept" {
            assert!(refusal.message.contains("kept-ask"));
        }
        assert!(!b.store.agent_move_reserved(AGENT).unwrap());
        a.call(&door, "agent_data.abort", &request(&cut))
            .await
            .unwrap();
        match conflict {
            "ask" => b.sql("DELETE FROM ask_requests WHERE request_id='head-ask'"),
            "residence" => b.sql("UPDATE agent_residence SET residence_machine_id=NULL,residence_harness=NULL,residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL WHERE agent_id='head'"),
            "binding" => b.sql("DELETE FROM runner_head_binding WHERE agent_id='head'"),
            "kept" => b.sql("DELETE FROM ask_requests WHERE request_id='kept-ask'"),
            _ => unreachable!(),
        }
        refcounts(&a, &b);
    }
    let (_, door) = export(&a, CUT).await;
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    assert!(b.store.agent_move_reserved(AGENT).unwrap());
    receive(&b, &door, &receiver, "agent_data.abort", CUT)
        .await
        .unwrap();
    assert!(!b.store.agent_move_reserved(AGENT).unwrap());
    assert!(b.store.runner_head_binding(AGENT).unwrap().is_none());
    refcounts(&a, &b);
}

#[tokio::test]
async fn moving_a_head_omits_temporary_page_files_but_keeps_published_artifacts() {
    let (a, b) = two_stores();
    let receiver = Receiver::new(&b);
    let manifest = "art_0000000000000031";
    let member = "art_0000000000000032";
    let published = "art_0000000000000033";
    let pinned = "art_0000000000000034";
    file(&a, manifest, AGENT, b"page manifest");
    file(&a, member, AGENT, b"page bytes");
    file(&a, published, AGENT, b"published bytes");
    file(&a, pinned, AGENT, b"page bytes also attached to an ask");
    a.sql(&format!(
        "INSERT INTO page_bundle VALUES ('{manifest}','broca','session','page.html','{AGENT}','file-set',1,1);
         INSERT INTO page_bundle_file VALUES ('{manifest}','page.html','{member}'),
                                             ('{manifest}','notes.txt','{pinned}');
         INSERT INTO ask_artifact(request_id,ordinal,current_ordinal,artifact_id)
         VALUES ('head-ask',0,0,'{pinned}');"
    ));
    let (_, door) = export(&a, CUT).await;
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    receive(&b, &door, &receiver, "agent_data.activate", CUT)
        .await
        .unwrap();
    assert!(b.store.artifact(manifest).unwrap().is_none());
    assert!(b.store.artifact(member).unwrap().is_none());
    assert!(b.store.artifact(published).unwrap().is_some());
    assert!(b.store.artifact(pinned).unwrap().is_some());
    assert_eq!(a.store.page_bundle_expire(2, 1).unwrap(), 1);
    assert!(a.store.artifact(member).unwrap().is_none());
    assert!(a.store.artifact(pinned).unwrap().is_some());
}

#[tokio::test]
async fn sweep_collects_an_unregistered_cut_spool_but_keeps_the_staged_import() {
    let (a, b) = two_stores();
    let receiver = Receiver::new(&b);
    let (_, door) = export(&a, CUT).await;
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    let root = b.dir.join("files");
    let spools = root.join(".agent-moves");
    let live_name = b
        .store
        .agent_move_incoming(CUT)
        .unwrap()
        .unwrap()
        .staged_name;
    let live = spools.join(live_name);
    let original = std::fs::read(&live).unwrap();
    // Publication finished, but the process died before registering either name.
    let orphan = spools.join("cut-aBc123");
    let ready_orphan = spools.join("cut-zYx456.ready");
    let unrelated = spools.join("cut-not-a-managed-file");
    for path in [&orphan, &ready_orphan, &unrelated] {
        std::fs::write(path, b"spool").unwrap();
    }
    drop(receiver);
    let b = b.restart();
    crate::agent_move::sweep(&b.store, &root, 51);
    assert!(!orphan.exists());
    assert!(!ready_orphan.exists());
    assert!(unrelated.exists());
    assert_eq!(std::fs::read(live).unwrap(), original);
}

#[tokio::test]
async fn incoming_failed_install_preserves_other_blob_references_and_allows_abort() {
    let (a, b) = two_stores();
    let receiver = Receiver::new(&b);
    let new_blob = file(&a, "art_0000000000000021", AGENT, b"new bytes");
    let shared = file(&a, "art_0000000000000022", AGENT, b"shared bytes");
    file(&b, "art_0000000000000023", "other", b"shared bytes");
    let (_, door) = export(&a, CUT).await;
    receive(&b, &door, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    refcounts(&a, &b);
    b.sql("CREATE TRIGGER injected_failure BEFORE INSERT ON agent_move_incoming_fence BEGIN SELECT RAISE(ABORT,'before step 1 commit'); END;");
    assert_eq!(
        receive(&b, &door, &receiver, "agent_data.activate", CUT)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Unavailable
    );
    assert!(b.store.runner_head_binding(AGENT).unwrap().is_none());
    assert_eq!(
        b.store.agent_move_incoming(CUT).unwrap().unwrap().step,
        IncomingStep::Staged
    );
    assert!(receiver.sent.lock().unwrap().is_empty());
    refcounts(&a, &b);
    let root = b.dir.join("files");
    let new_path = crate::artifacts_v2::cas_path(&root, &new_blob);
    assert!(new_path.exists());
    assert!(b.store.artifact_blob_garbage().unwrap().is_empty());
    receive(&b, &door, &receiver, "agent_data.abort", CUT)
        .await
        .unwrap();
    assert!(!new_path.exists());
    assert_eq!(
        std::fs::read(crate::artifacts_v2::cas_path(&root, &shared)).unwrap(),
        b"shared bytes"
    );
    assert_eq!(
        b.store.agent_move_stage_garbage().unwrap(),
        Vec::<String>::new()
    );
    refcounts(&a, &b);
}

#[tokio::test]
async fn incoming_rechecks_terminal_identity_and_locator_is_distinct_per_cut() {
    let (a, b) = two_stores();
    let receiver = Receiver::new(&b);
    let (_, first) = export(&a, CUT).await;
    let imported = receive(&b, &first, &receiver, "agent_data.import", CUT)
        .await
        .unwrap();
    assert_eq!(
        imported["items"][0]["sessionRef"].as_str(),
        first.1.lock().unwrap().as_deref()
    );
    b.sql("UPDATE agent_identity_replica_agent SET terminal_reason='deleted',terminal_at_ms=3 WHERE agent_id='head'");
    assert_eq!(
        receive(&b, &first, &receiver, "agent_data.activate", CUT)
            .await
            .unwrap_err()
            .code,
        RefusalCode::ParticipantFailed
    );
    assert_eq!(
        b.store.agent_move_incoming(CUT).unwrap().unwrap().step,
        IncomingStep::Staged
    );
    assert!(receiver.sent.lock().unwrap().is_empty());
    refcounts(&a, &b);
    receive(&b, &first, &receiver, "agent_data.abort", CUT)
        .await
        .unwrap();
    a.call(&first, "agent_data.abort", &request(CUT))
        .await
        .unwrap();
    let (_, second) = export(&a, OTHER_CUT).await;
    assert_ne!(*first.1.lock().unwrap(), *second.1.lock().unwrap());
    refcounts(&a, &b);
}
