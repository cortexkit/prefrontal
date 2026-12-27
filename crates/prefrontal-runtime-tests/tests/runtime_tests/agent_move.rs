use std::sync::{Arc, Mutex};

use cortexkit_role_agent_data::errors::{ErrorBody, RefusalCode};
use cortexkit_role_agent_inbox::post::{Attention, Content, Notice};
use prefrontal_core::consult::store::ConsultStore as _;
use prefrontal_core_store::{
    agent_move::PrepareSource,
    dev_descriptor,
    inbox::{ActivityObservation, ClaimReply, ClaimTrigger, InboxClaim, InboxContext, InboxTarget},
    AdoptCommittedAttachment, AlfonsoCoreStore, ArtifactAssociation, ArtifactKind, CreateArtifact,
    CreateAttachmentUpload, ScratchDir, StoreRefusal,
};
use rusqlite::Connection;
use serde_json::{json, Value};
use subc_protocol::Principal;

use crate::agent_move::{handle, handle_with_scope_sync, MoveDoor, MoveScopeSync};

mod archive;
mod archive_vectors;
mod board;
mod carried_alerts;
mod carried_content;
mod delegated_work;
mod every_fonso;
mod harness_switch;
mod incoming;
mod notice_mutes;
mod proposals;
mod release;
mod results;
mod retire;
mod reviews;
mod sealed_history;
mod shared_rooms;
mod sleep_refusals;
mod source_scope;
mod taken_back;
mod vectors;

const CUT: &str = "11111111111111111111111111111111";
const OTHER_CUT: &str = "22222222222222222222222222222222";
const AGENT: &str = "head";

struct Rig {
    dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
}

impl Rig {
    fn new() -> Self {
        Self::with_machine("local-machine")
    }

    fn with_machine(machine: &str) -> Self {
        let dir = ScratchDir::new("agent-move-source");
        prefrontal_core_store::enable_test_ambient_root();
        let store = Arc::new(
            prefrontal_core_store::open_cut_migrated_for_tests(&Self::descriptor(&dir)).unwrap(),
        );
        let rig = Self { dir, store };
        rig.sql(&"INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('local-machine','local','local');
            INSERT INTO agent_identity_replica_agent(agent_id,name,name_version,name_normalization_version,tag,labels_json,role,project_id,created_at_ms,updated_at_ms,generation,row_json)
            VALUES('head','Head',1,1,'head','[]','head','project-head',1,1,17,'{}'),('other','Other',1,1,'other','[]','head','project-other',1,1,2,'{}');
            INSERT INTO agent_residence(agent_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,updated_at_ms)
            VALUES('head','local-machine','pi','{\"connection_epoch\":1,\"generation\":7,\"project_root\":\"/fixture\",\"registration_id\":\"fixture-registration\",\"route\":\"pi_plugin\",\"session\":\"session\",\"v\":1}',3,'live',1),
                  ('other','local-machine','pi','{\"connection_epoch\":1,\"generation\":1,\"project_root\":\"/fixture\",\"registration_id\":\"other-registration\",\"route\":\"pi_plugin\",\"session\":\"other-session\",\"v\":1}',4,'live',1);
            INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms) VALUES('head','held_here',41,1);
            INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms)
            VALUES('head','runner','pi','session','/fixture','{}','{}','plan',1,1,1);
            INSERT INTO ask_requests(request_id,recipient_kind,asker_session_id,asker_agent_id,question,asked_at)
            VALUES('head-ask','user','session','head','Carried?',1),('other-ask','user','other-session','other','Stays',1);".replace("local-machine", machine));
        rig.post_for("other", "other-item", json!({})).unwrap();
        rig
    }

    fn descriptor(dir: &ScratchDir) -> cortexkit_store_types::StorageDescriptor {
        dev_descriptor("agent-move-source", dir.join("store.db").to_string_lossy())
    }

    fn open(dir: &ScratchDir) -> Arc<AlfonsoCoreStore> {
        Arc::new(AlfonsoCoreStore::open(&Self::descriptor(dir)).unwrap())
    }

    fn restart(self) -> Self {
        let Rig { dir, store } = self;
        drop(store);
        let store = Self::open(&dir);
        Self { dir, store }
    }

    fn conn(&self) -> Connection {
        Connection::open(self.dir.join("store.db")).unwrap()
    }
    fn sql(&self, sql: &str) {
        self.conn()
            .execute_batch(sql)
            .unwrap_or_else(|err| panic!("fixture SQL failed: {err}: {sql}"));
    }

    fn post_for(
        &self,
        agent: &str,
        key: &str,
        source: Value,
    ) -> Result<String, prefrontal_core_store::CoreStoreError> {
        self.store
            .inbox_insert(
                &InboxContext::core("ordinary", Attention::Wake).with_source(source, false),
                &InboxTarget::Head(agent.into()),
                &Notice::new(key, Content::text(key), Attention::Wake).with_replace_key("edition"),
                &[],
                10,
            )
            .map(|result| result.unwrap().item_id.unwrap())
    }

    fn freeze(&self) -> Box<prefrontal_core_store::agent_move::MoveHeader> {
        let call = request(CUT);
        let PrepareSource::Frozen(header) = self
            .store
            .begin_agent_move(AGENT, CUT, &call["refs"], &call, 20)
            .unwrap()
        else {
            panic!("expected freeze")
        };
        header
    }

    fn freeze_in(&self, format: &'static str) {
        let call = request(CUT);
        assert!(matches!(
            self.store
                .begin_agent_move_in_older_format(AGENT, CUT, &call["refs"], &call, 20, format)
                .unwrap(),
            PrepareSource::Frozen(_)
        ));
    }

    async fn call(
        &self,
        door: &dyn MoveDoor,
        op: &str,
        params: &Value,
    ) -> Result<Value, ErrorBody> {
        self.call_with_scope_sync(door, op, params, &source_scope::ScopeAck { holds: true })
            .await
    }

    async fn call_with_scope_sync(
        &self,
        door: &dyn MoveDoor,
        op: &str,
        params: &Value,
        scope_sync: &dyn MoveScopeSync,
    ) -> Result<Value, ErrorBody> {
        handle_with_scope_sync(
            self.store.clone(),
            door,
            None,
            &self.dir.join("files"),
            Some(&Principal::Reserved {
                module_id: "entorhinal".into(),
            }),
            op,
            params,
            30,
            scope_sync,
        )
        .await
    }

    fn refcounts(&self) {
        let bad: i64 = self
            .conn()
            .query_row(
                "SELECT count(*) FROM artifact_blob b
            WHERE refcount<>(SELECT count(*) FROM artifact a WHERE a.digest=b.digest)",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(bad, 0);
    }
}

fn request(cut: &str) -> Value {
    json!({"cutId":cut,"refs":[{"ref_kind":"agent","ref":AGENT}]})
}

fn artifact(kind: ArtifactKind) -> CreateArtifact {
    CreateArtifact {
        owner_agent_id: AGENT.into(),
        project_id: Some("project-head".into()),
        title: "fixture".into(),
        mime: "text/plain".into(),
        kind,
        sealed: kind == ArtifactKind::Link,
        digest: None,
        byte_count: (kind == ArtifactKind::File).then_some(0),
        url: (kind == ArtifactKind::Link).then(|| "https://example.test/fixture".into()),
        source_path: None,
        staged_from: None,
        declared_size: None,
        created_at: 11,
        sealed_at: None,
    }
}

#[derive(Default)]
struct Door(
    Mutex<String>,
    Mutex<Option<String>>,
    Mutex<Option<RestoredCut>>,
);

struct RestoredCut {
    cut: &'static str,
    source: Option<&'static str>,
}

impl Door {
    fn restore(&self, cut: &'static str, source: Option<&'static str>) {
        *self.2.lock().unwrap() = Some(RestoredCut { cut, source });
    }
}

#[async_trait::async_trait]
impl MoveDoor for Door {
    async fn read_sealed(
        &self,
        params: Value,
    ) -> Result<Value, crate::agent_move::SealedReadError> {
        let cut_item_missing = self
            .1
            .lock()
            .unwrap()
            .as_deref()
            .is_some_and(|session| params["sessionRef"].as_str() != Some(session));
        self.call("session.read", params).await.map_err(|error| {
            crate::agent_move::SealedReadError {
                error,
                cut_item_missing,
            }
        })
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        let mut bytes = self.0.lock().unwrap();
        let offset = params["fromOffset"].as_u64().unwrap_or(0) as usize;
        let mut session = self.1.lock().unwrap();
        let restored = self.2.lock().unwrap();
        if method == "session.read" && !params["cutId"].is_null() {
            if let Some(restored) = restored.as_ref() {
                assert_eq!(params["cutId"], restored.cut);
            }
        }
        if let Some(recorded) = session.as_ref() {
            if method == "session.read"
                && !params["cutId"].is_null()
                && params["sessionRef"].as_str() != Some(recorded.as_str())
            {
                return Err(ErrorBody::new(
                    RefusalCode::ParticipantFailed,
                    "fixture cut item missing",
                ));
            }
            assert_eq!(params["sessionRef"].as_str(), Some(recorded.as_str()));
        } else {
            *session = Some(params["sessionRef"].as_str().unwrap().into());
        }
        match method {
            "session.admit" if offset * 2 == bytes.len() => {
                bytes.push_str(params["bytes"].as_str().unwrap());
                Ok(json!({"durableOffset":bytes.len()/2}))
            }
            "session.admit" => Err(ErrorBody::new(RefusalCode::Unavailable, "existing data")),
            "session.read" if !params["cutId"].is_null() => {
                use sha2::Digest;
                assert_eq!(params["stream"], "reserved:prefrontal");
                let raw: Vec<_> = (0..bytes.len())
                    .step_by(2)
                    .map(|i| u8::from_str_radix(&bytes[i..i + 2], 16).unwrap())
                    .collect();
                let end = raw
                    .len()
                    .min(offset + params["limit"].as_u64().unwrap() as usize);
                let digest = format!("{:x}", sha2::Sha256::digest(&raw));
                let mut reply = json!({"bytes":&bytes[offset*2..end*2],"fromOffset":offset,"endOffset":end,"streamEnd":raw.len(),"digest":digest});
                if let Some(source) = restored.as_ref().and_then(|cut| cut.source) {
                    reply["sourceCutId"] = json!(source);
                }
                Ok(reply)
            }
            "session.read" => Ok(
                json!({"bytes": &bytes[offset*2..offset*2+2*params["limit"].as_u64().unwrap() as usize]}),
            ),
            // `session.cover` too: it reports a cloud copy, which a computer without
            // a cloud backup never gets, so a move must not ask for one.
            _ => panic!("unexpected session-door method {method}"),
        }
    }
}

#[tokio::test]
async fn prepare_resumes_recorded_project_and_membership_and_replies_before_cut_checks() {
    let rig = Rig::new();
    let carried = rig.post_for(AGENT, "first", json!({})).unwrap();
    let carried_artifact = rig
        .store
        .create_artifact(&artifact(ArtifactKind::Link))
        .unwrap();
    let digest = blake3::hash(b"data").to_hex().to_string();
    let path = crate::artifacts_v2::cas_path(&rig.dir.join("files"), &digest);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, b"data").unwrap();
    use sha2::Digest;
    let upload = rig
        .store
        .create_attachment_upload(&CreateAttachmentUpload {
            sha256: format!("{:x}", sha2::Sha256::digest(b"data")),
            size: 4,
            mime: "text/plain".into(),
            chunk_bytes: 4,
            created_at: 11,
            expires_at: 100,
        })
        .unwrap();
    rig.store
        .mark_attachment_committed(&upload.attachment_id, 12)
        .unwrap();
    let header = rig.freeze();
    assert_eq!(
        (header.generation, header.project_id.as_deref()),
        (17, Some("project-head"))
    );
    assert_eq!(header.counts["inbox_item"], 1);
    rig.sql("UPDATE agent_identity_replica_agent SET generation=18,project_id='reassigned' WHERE agent_id='head'");
    let worker_ask = serde_json::from_value(json!({"recipientKind":"parent_session","askerSessionID":"worker-session",
        "taskID":"worker-task","parentSessionID":"session","question":"Stay on the origin?","askedAt":21})).unwrap();
    let (worker, artifacts) = rig
        .store
        .record_with_attachments_and_associations(
            &worker_ask,
            &[],
            &[
                ArtifactAssociation::Existing(carried_artifact.artifact_id.clone()),
                ArtifactAssociation::AdoptCommitted(AdoptCommittedAttachment {
                    attachment_id: upload.attachment_id,
                    expected_sha256: upload.sha256,
                    owner_agent_id: AGENT.into(),
                    project_id: Some("project-head".into()),
                    title: "worker upload".into(),
                    mime: "text/plain".into(),
                    digest,
                    byte_count: 4,
                    image_dimensions: None,
                    created_at: 22,
                }),
            ],
            262_144,
        )
        .unwrap();
    let wake: String = rig.conn().query_row("SELECT item_id FROM inbox_item WHERE target_id='head' AND family='ask_wake' AND json_extract(source_json,'$.key')=?1",
        [&worker.request_id], |r| r.get(0)).unwrap();
    let post = rig
        .store
        .inbox_insert(
            &InboxContext::core("new_family", Attention::Wake),
            &InboxTarget::Head(AGENT.into()),
            &Notice::new("after", Content::text("new"), Attention::Wake),
            &[],
            22,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let rig = rig.restart();
    assert_eq!(
        rig.post_for(AGENT, "replacement", json!({}))
            .unwrap_err()
            .refusal(),
        Some(StoreRefusal::AgentMoveFrozen)
    );
    assert!(rig
        .conn()
        .execute(
            "UPDATE ask_requests SET question='oops' WHERE request_id='head-ask'",
            []
        )
        .is_err());
    assert!(rig.conn().execute("INSERT INTO policy_parked_ask(ask_id,domain,gate_id,subject_agent_id,project_root,created_at_ms)
        VALUES('head-ask','d','g','head','/fixture',22)", []).is_err());
    assert!(rig
        .conn()
        .execute(
            "UPDATE runner_head_binding SET adopted_at_ms=NULL WHERE agent_id='head'",
            []
        )
        .is_err());
    assert_eq!(
        rig.call(&Door::default(), "agent_data.abort", &request(OTHER_CUT))
            .await
            .unwrap_err()
            .code,
        RefusalCode::InvalidState
    );

    let snapshot = rig.store.agent_move_snapshot(&header).unwrap().unwrap();
    assert!(snapshot
        .records
        .iter()
        .any(|r| r.table == "inbox_item" && r.key.contains(&carried)));
    assert!(snapshot
        .records
        .iter()
        .any(|r| r.table == "artifact" && r.key.contains(&carried_artifact.artifact_id)));
    assert!(!snapshot
        .records
        .iter()
        .any(|r| r.key.contains(&worker.request_id)
            || r.key.contains(&post)
            || r.key.contains(&artifacts[1])
            || r.key.contains(&wake)));
    let repeat = rig.store.agent_move_header(CUT).unwrap().unwrap();
    assert_eq!(
        (
            repeat.inbox_cutoff,
            repeat.generation,
            repeat.project_id.as_deref()
        ),
        (header.inbox_cutoff, 17, Some("project-head"))
    );
    let door = Door::default();
    let data = request(CUT);
    let prepared = rig.call(&door, "agent_data.prepare", &data).await.unwrap();
    assert_eq!(prepared["items"][0]["format"], "prefrontal-agent/4");
    assert_eq!(
        rig.call(&door, "agent_data.status", &data).await.unwrap(),
        json!({"step":"prepared"})
    );
    let exported = rig.call(&door, "agent_data.export", &data).await.unwrap();
    assert_eq!(
        exported["items"][0]["endOffset"],
        prepared["items"][0]["endOffset"]
    );
    assert_eq!(
        rig.call(&door, "agent_data.abort", &data).await.unwrap(),
        json!({})
    );
    rig.store
        .persist_answer_by(&worker.request_id, "continue", 31, Some("session"))
        .unwrap();
    let _new = rig
        .call(&Door::default(), "agent_data.prepare", &request(OTHER_CUT))
        .await
        .unwrap();
    assert_eq!(
        rig.call(&door, "agent_data.prepare", &data).await.unwrap(),
        prepared
    );
    assert_eq!(
        rig.call(&door, "agent_data.export", &data).await.unwrap(),
        exported
    );
    assert_eq!(
        rig.call(&door, "agent_data.abort", &data).await.unwrap(),
        json!({})
    );
    assert!(rig.store.inbox_get(&post).unwrap().is_some());
    assert!(rig.store.inbox_get(&wake).unwrap().is_some());
    assert!(rig.store.artifact(&artifacts[1]).unwrap().is_some());
    rig.refcounts();
}

#[tokio::test]
async fn prepare_reports_retryable_and_permanent_eligibility_without_installing_a_freeze() {
    let rig = Rig::new();
    let door = Door::default();
    let data = request(CUT);
    let described = rig
        .call(&door, "agent_data.describe", &json!({}))
        .await
        .unwrap();
    assert_eq!(described["ref_kinds"], json!(["agent"]));
    assert_eq!(
        rig.call(&door, "agent_data.status", &data).await.unwrap(),
        json!({"step":"none"})
    );
    assert_eq!(
        rig.call(&door, "agent_data.diverged", &data).await.unwrap(),
        json!({"refs":[{"state":"advanced","reason":"This Fonso is still running on this computer."}]})
    );
    let cases = [
        ("DELETE FROM runner_head_binding WHERE agent_id='head'", "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,adopted_at_ms,created_at_ms,updated_at_ms) VALUES('head','runner','pi','session','/fixture','{}','{}','plan',1,1,1)", RefusalCode::NotExportable),
        ("UPDATE agent_residence SET residence_machine_id=NULL,residence_harness=NULL,residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL WHERE agent_id='head'", "UPDATE agent_residence SET residence_machine_id='local-machine',residence_harness='pi',residence_address_json='{\"session\":\"session\"}',residence_epoch=3,residence_state='live' WHERE agent_id='head'", RefusalCode::NotExportable),
        ("UPDATE runner_head_binding SET native_session='different'", "UPDATE runner_head_binding SET native_session='session'", RefusalCode::NotExportable),
        ("UPDATE agent_identity_replica_agent SET project_id=NULL WHERE agent_id='head'", "UPDATE agent_identity_replica_agent SET project_id='project-head' WHERE agent_id='head'", RefusalCode::NotExportable),
        ("UPDATE runner_head_binding SET adopted_at_ms=NULL", "UPDATE runner_head_binding SET adopted_at_ms=1", RefusalCode::Busy),
        ("DELETE FROM entorhinal_residence WHERE agent_id='head'", "INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms) VALUES('head','held_here',41,1)", RefusalCode::Busy),
        ("UPDATE agent_residence SET residence_state='migrating' WHERE agent_id='head'", "UPDATE agent_residence SET residence_state='live' WHERE agent_id='head'", RefusalCode::Busy),
        ("INSERT INTO ask_tool_completion(request_id,runner_json,call_key,schema_pin,original_options_json,state) VALUES('head-ask','{}','key','pin','[]','answered')", "DELETE FROM ask_tool_completion", RefusalCode::Busy),
        ("INSERT INTO residence_flip(agent_id,flip_id,canonical_input_hash,starting_epoch,source_machine_id,source_harness,source_address_json,destination_machine_id,destination_harness,destination_address_json,mode,phase,started_at_ms,updated_at_ms) VALUES('head','flip',printf('%064d',0),3,'local-machine','opencode','{}','local-machine','opencode','{}','graceful','prepared',1,1)", "DELETE FROM residence_flip", RefusalCode::Busy),
    ];
    for (change, undo, expected) in cases {
        rig.sql(change);
        assert_eq!(
            rig.call(&door, "agent_data.prepare", &data)
                .await
                .unwrap_err()
                .code,
            expected,
            "{change}"
        );
        assert!(!rig
            .store
            .inbox_move_hold_active(&InboxTarget::Head(AGENT.into()))
            .unwrap());
        rig.sql(undo);
    }
    let answer = rig.store.begin_move_sensitive_answer("head-ask").unwrap();
    assert_eq!(
        rig.call(&door, "agent_data.prepare", &data)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Busy
    );
    drop(answer);
    rig.call(&door, "agent_data.prepare", &data).await.unwrap();
    let busy = rig
        .call(&Door::default(), "agent_data.prepare", &request(OTHER_CUT))
        .await
        .unwrap_err();
    assert_eq!(busy.code, RefusalCode::Busy);
    assert!(rig
        .store
        .inbox_move_hold_active(&InboxTarget::Head(AGENT.into()))
        .unwrap());
    rig.refcounts();
}

#[tokio::test]
async fn prepare_refuses_store_and_session_ref_kinds() {
    let rig = Rig::new();
    let door = Door::default();
    for kind in ["prefrontal-agent", "opencode-session"] {
        let data = json!({"cutId":CUT,"refs":[{"ref_kind":kind,"ref":AGENT}]});
        let refusal = rig
            .call(&door, "agent_data.prepare", &data)
            .await
            .unwrap_err();
        assert_eq!(refusal.code, RefusalCode::UnknownRef, "{kind}");
        assert!(!rig
            .store
            .inbox_move_hold_active(&InboxTarget::Head(AGENT.into()))
            .unwrap());
    }
}

#[tokio::test]
async fn prepare_never_claims_a_head_send_on_both_sides_of_the_marker() {
    let rig = Rig::new();
    let address = prefrontal_core::rfc8785::canonical_json(
        &json!({"version":1,"server":"fixture","session":"session"}),
    )
    .unwrap();
    rig.conn().execute("UPDATE agent_residence SET residence_harness='opencode',residence_address_json=?1 WHERE agent_id='head'", [address]).unwrap();
    rig.sql("DELETE FROM runner_head_binding WHERE agent_id='head'");
    rig.store
        .record_runner_head_plan(
            &prefrontal_core_store::runner_head::RunnerHeadBinding {
                agent_id: AGENT.into(),
                runner_module: "thalamus-harness".into(),
                harness: "opencode".into(),
                native_session: "session".into(),
                project_root: "/fixture".into(),
                model: json!({"provider":"test","model":"test"}),
                plan: json!({"items":[]}),
                plan_identity: "test-plan".into(),
                host_started_at_ms: None,
                adopted_at_ms: None,
            },
            1,
        )
        .unwrap();
    assert!(rig
        .store
        .mark_runner_head_host_started(AGENT, "test-plan", 1)
        .unwrap());
    assert!(rig
        .store
        .mark_runner_head_adopted(AGENT, "test-plan", 1)
        .unwrap());
    let item = rig.post_for(AGENT, "send-race", json!({})).unwrap();
    let door = Door::default();
    let call = request(CUT);
    let mut claim = InboxClaim {
        target: InboxTarget::Head(AGENT.into()),
        candidate_ids: vec![item],
        trigger: ClaimTrigger::UserInput,
        expected_residence_epoch: 3,
        observation: ActivityObservation {
            boot_id: "boot".into(),
            sequence: 1,
            idle: true,
            capabilities: json!({}),
        },
        ride_only_ids: vec![],
        now_ms: 100_000,
    };
    let first = rig.store.inbox_claim(&claim).unwrap();
    let ClaimReply::Claimed(first) = first else {
        panic!("unfrozen candidate: {first:?}");
    };
    assert_eq!(
        rig.call(&door, "agent_data.prepare", &call)
            .await
            .unwrap_err()
            .code,
        RefusalCode::Busy
    );
    assert!(rig
        .store
        .inbox_abandon(&first.attempt.attempt_id, 100_001)
        .unwrap());
    claim.now_ms = 100_002;
    for phase in ["ready", "sending"] {
        rig.conn().execute("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,delivery_mode,phase,created_at_ms)
            VALUES('inbox-attempt','send','head','head','wake','runner','{}',3,'queue',?1,1)", [phase]).unwrap();
        assert_eq!(
            rig.call(&door, "agent_data.prepare", &call)
                .await
                .unwrap_err()
                .code,
            RefusalCode::Busy,
            "{phase}"
        );
        rig.sql("DELETE FROM inbox_attempt WHERE attempt_id='inbox-attempt'");
    }
    rig.freeze();
    assert!(matches!(
        rig.store.inbox_claim(&claim).unwrap(),
        ClaimReply::NothingClaimable
    ));
    rig.call(&door, "agent_data.abort", &call).await.unwrap();
    assert!(matches!(
        rig.store.inbox_claim(&claim).unwrap(),
        ClaimReply::Claimed(_)
    ));
}

#[tokio::test]
async fn prepare_leaves_existing_staying_worker_wake_with_its_answer() {
    let rig = Rig::new();
    rig.sql("INSERT INTO manager_task(background_task_id,session_id,substrate,task_state,status_snapshot,time_created,time_updated)
        VALUES('worker','worker-session','broca','running','running',1,1)");
    let input = serde_json::from_value(
        json!({"recipientKind":"parent_session","askerSessionID":"worker-session",
        "taskID":"worker","parentSessionID":"session","question":"May I continue?","askedAt":11}),
    )
    .unwrap();
    let request = rig
        .store
        .record_with_attachments_and_artifacts(&input, &[], &[], 262_144)
        .unwrap();
    let wake: String = rig.conn().query_row("SELECT item_id FROM inbox_item WHERE target_id='head' AND family='ask_wake' AND json_extract(source_json,'$.key')=?1", [&request.request_id], |r| r.get(0)).unwrap();
    // Keep the queued wake while the question is between parent sessions.
    rig.conn()
        .execute(
            "UPDATE ask_requests SET parent_session_id=NULL WHERE request_id=?1",
            [&request.request_id],
        )
        .unwrap();
    let header = rig.freeze();
    let carried = rig.store.agent_move_snapshot(&header).unwrap().unwrap();
    assert!(!carried
        .records
        .iter()
        .any(|row| row.key.contains(&wake) || row.key.contains(&request.request_id)));
    rig.conn()
        .execute(
            "UPDATE ask_requests SET parent_session_id='session' WHERE request_id=?1",
            [&request.request_id],
        )
        .unwrap();
    rig.store
        .persist_answer_by(&request.request_id, "continue", 22, Some("session"))
        .unwrap();
    assert_eq!(
        rig.store.inbox_get(&wake).unwrap().unwrap().state,
        cortexkit_role_agent_inbox::read::ItemState::Retired
    );
    rig.refcounts();
}

#[tokio::test]
async fn prepare_refuses_carried_unsealed_files_and_freezes_unreferenced_uploads() {
    let rig = Rig::new();
    let unsealed = rig
        .store
        .create_artifact(&artifact(ArtifactKind::File))
        .unwrap();
    let file_source = json!({"file_parts":[{"artifact_id":unsealed.artifact_id}]});
    let item = rig.post_for(AGENT, "file", file_source.clone()).unwrap();
    let door = Door::default();
    assert_eq!(
        rig.call(&door, "agent_data.prepare", &request(CUT))
            .await
            .unwrap_err()
            .code,
        RefusalCode::Busy
    );
    rig.conn().execute("UPDATE inbox_item SET state='retired',retired_reason='withdrawn',terminal_at_ms=11 WHERE item_id=?1", [&item]).unwrap();
    let paused = rig
        .store
        .create_artifact(&artifact(ArtifactKind::File))
        .unwrap();
    let staying = rig
        .store
        .create_artifact(&artifact(ArtifactKind::File))
        .unwrap();
    rig.conn()
        .execute(
            "INSERT INTO ask_artifact(request_id,ordinal,artifact_id) VALUES('other-ask',0,?1)",
            [&staying.artifact_id],
        )
        .unwrap();
    rig.freeze();
    let rig = rig.restart();
    assert_eq!(
        rig.store
            .record_artifact_chunk(&paused.artifact_id, 0, 1)
            .unwrap_err()
            .refusal(),
        Some(StoreRefusal::AgentMoveFrozen)
    );
    assert_eq!(
        rig.store
            .record_artifact_chunk(&staying.artifact_id, 0, 1)
            .unwrap()
            .byte_count,
        Some(1)
    );
    assert_eq!(
        rig.post_for(AGENT, "with-files", file_source)
            .unwrap_err()
            .refusal(),
        Some(StoreRefusal::AgentMoveFrozen)
    );
    rig.call(&door, "agent_data.abort", &request(CUT))
        .await
        .unwrap();
    assert_eq!(
        rig.store
            .record_artifact_chunk(&paused.artifact_id, 0, 1)
            .unwrap()
            .byte_count,
        Some(1)
    );
    rig.refcounts();
}

#[derive(Default)]
struct CountingDoor(std::sync::atomic::AtomicU64);

#[async_trait::async_trait]
impl MoveDoor for CountingDoor {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        use std::sync::atomic::Ordering::Relaxed;
        match method {
            "session.admit" => {
                let size = params["bytes"].as_str().unwrap().len() as u64 / 2;
                let offset = self.0.fetch_add(size, Relaxed);
                assert_eq!(params["fromOffset"], offset);
                Ok(json!({"durableOffset":offset+size}))
            }
            _ => panic!("unexpected door request: {method}"),
        }
    }
}

#[tokio::test]
async fn export_counts_framing_and_refuses_only_above_256_mib() {
    const CAP: u64 = 256 * 1024 * 1024;
    for expected in [CAP, CAP + 1] {
        let rig = Rig::new();
        let mut upload = artifact(ArtifactKind::File);
        upload.sealed = true;
        upload.sealed_at = Some(11);
        upload.byte_count = Some(250_000_000);
        upload.digest = Some("0".repeat(64));
        let sizing = rig.store.create_artifact(&upload).unwrap();
        let header = rig.freeze();
        let rows = rig
            .store
            .agent_move_snapshot(&header)
            .unwrap()
            .unwrap()
            .records;
        // One eight-byte length for each JSON frame, and one for the raw blob.
        // The decimal size stays nine digits and its digest stays 64 characters.
        let framing = (8 + serde_json::to_vec(&header).unwrap().len())
            + rows.iter().map(|row| 8 + row.json.len()).sum::<usize>()
            + 8
            + r#"{"digest":""}"#.len()
            + 64
            + 8;
        let size = expected - framing as u64;
        let door = CountingDoor::default();
        rig.call(&door, "agent_data.abort", &request(CUT))
            .await
            .unwrap();
        assert!(rig
            .store
            .release_unattached_artifact(&sizing.artifact_id)
            .unwrap());
        let mut remaining = size;
        let mut hash = blake3::Hasher::new();
        let zeros = vec![0_u8; 1024 * 1024];
        while remaining > 0 {
            let count = remaining.min(zeros.len() as u64);
            hash.update(&zeros[..count as usize]);
            remaining -= count;
        }
        let digest = hash.finalize().to_hex().to_string();
        let path = crate::artifacts_v2::cas_path(&rig.dir.join("files"), &digest);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::File::create(path).unwrap().set_len(size).unwrap();
        upload.digest = Some(digest);
        upload.byte_count = Some(size as i64);
        rig.store.create_artifact(&upload).unwrap();
        let params = request(OTHER_CUT);
        let prepared = rig
            .call(&door, "agent_data.prepare", &params)
            .await
            .unwrap();
        let exported = rig.call(&door, "agent_data.export", &params).await;
        if expected == CAP {
            assert_eq!(prepared["items"][0]["endOffset"], CAP);
            assert_eq!(exported.unwrap()["items"][0]["endOffset"], CAP);
        } else {
            let error = exported.unwrap_err();
            assert_eq!(error.code, RefusalCode::ParticipantFailed);
            assert!(
                error.message.contains(&CAP.to_string())
                    && error.message.contains(&expected.to_string())
            );
            assert_eq!(door.0.load(std::sync::atomic::Ordering::Relaxed), 0);
        }
        rig.call(&door, "agent_data.abort", &params).await.unwrap();
        assert!(!rig
            .store
            .inbox_move_hold_active(&InboxTarget::Head(AGENT.into()))
            .unwrap());
        rig.refcounts();
    }
}

#[derive(Default)]
struct PausedDoor {
    door: Door,
    entered: tokio::sync::Notify,
    proceed: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl MoveDoor for PausedDoor {
    async fn call(&self, method: &str, params: Value) -> Result<Value, ErrorBody> {
        if method == "session.admit" {
            self.entered.notify_one();
            self.proceed.notified().await;
        }
        self.door.call(method, params).await
    }
}

#[tokio::test]
async fn abort_during_door_io_prevents_a_late_prepare_from_reinstating_membership() {
    let rig = Rig::new();
    let params = request(CUT);
    let door = PausedDoor::default();
    let prepare = rig.call(&door, "agent_data.prepare", &params);
    tokio::pin!(prepare);
    tokio::select! {
        _ = door.entered.notified() => {},
        result = &mut prepare => panic!("prepare finished before door I/O: {result:?}"),
    }
    rig.call(&door, "agent_data.abort", &params).await.unwrap();
    door.proceed.notify_one();
    assert_eq!(prepare.await.unwrap_err().code, RefusalCode::InvalidState);
    assert_eq!(
        rig.call(&door, "agent_data.status", &params).await.unwrap(),
        json!({"step":"aborted"})
    );
    let count: i64 = rig
        .conn()
        .query_row("SELECT count(*) FROM agent_move_member", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(count, 0);
    assert!(rig
        .store
        .agent_move_reply(CUT, "agent_data.prepare")
        .unwrap()
        .is_none());
}
