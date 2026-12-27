use super::*;
use crate::bus::session_liveness::{Handle, Kv, RECONCILED_KEY};
use crate::entorhinal_session_service::{END, WHERE};
use crate::projects_consumer::{SessionLivenessEntry, SessionLivenessState};
use prefrontal_core::manager::ManagerTaskStore as _;
use prefrontal_core_store::agent_identity_replica::{IdentityAgent, IdentitySnapshot};
use prefrontal_core_store::agent_registry::{
    AgentResidence, AgentRole, MachineBindingRow, NewResidenceFlip,
};
use prefrontal_core_store::entorhinal_head_registration::HeadRegistration;
use prefrontal_core_store::runner_head::RunnerHeadBinding;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Mutex;
use tokio::sync::Notify;

const AGENT: &str = "agent_0000000000000041";
const SESSION: &str = "ses_old";
const KEY: &str = "broca.7365735f6f6c64";
const OWN_BOX: &str = "11111111111111111111111111111111";
const REMOTE_BOX: &str = "22222222222222222222222222222222";
const OTHER: &str = "agent_0000000000000108";
const NOTICE_KEY: &str = "remote-head-retirement:breaker";

#[tokio::test]
async fn restored_residence_retires_each_of_two_heads_after_its_own_confirmation() {
    struct Moved(Mutex<Vec<String>>);
    #[async_trait::async_trait]
    impl SessionService for Moved {
        async fn end_session_advertised(&self) -> bool {
            true
        }

        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
            let reply = match method {
                MANY => {
                    let mut other = claim("held_elsewhere", 10);
                    other["agent_id"] = json!(OTHER);
                    json!({"result":{"agents":[claim("held_elsewhere", 10), other]}})
                }
                WHERE => {
                    let agent = params["agent_id"].as_str().unwrap();
                    self.0.lock().unwrap().push(agent.to_owned());
                    let mut current = claim("held_elsewhere", 10);
                    current.as_object_mut().unwrap().remove("agent_id");
                    json!({"result":current})
                }
                END => {
                    let session = params["session"].as_str().unwrap();
                    let agent = match session {
                        SESSION => AGENT,
                        "ses_other" => OTHER,
                        _ => panic!("{session}"),
                    };
                    assert!(
                        self.0.lock().unwrap().contains(&agent.to_owned()),
                        "no fresh read for {agent}"
                    );
                    return ended();
                }
                _ => panic!("{method}"),
            };
            Ok(serde_json::to_vec(&reply).unwrap())
        }
    }
    let (_root, mut follower, _) = fixture_with_box(Some(OWN_BOX), true);
    follower
        .store
        .save_module_config(
            "restored",
            &json!({"run":"restore-test","old_name":"Old",
        "old_machine_id":REMOTE_BOX,"copied_at_ms":1,"restored_at_ms":2,"this_computer":false,
        "done":["machine","folders","chats"],"fonsos":[AGENT,OTHER]})
            .to_string(),
            2,
        )
        .unwrap();
    let service = Moved(Mutex::default());
    follower.snapshot(&service).await.unwrap();
    for agent in [AGENT, OTHER] {
        assert!(follower
            .store
            .get_agent_row(agent)
            .unwrap()
            .unwrap()
            .residence
            .is_none());
    }
    assert_eq!(service.0.lock().unwrap().len(), 2);
    assert!(follower
        .store
        .restored_marker()
        .unwrap()
        .unwrap()
        .is_finished());
}

#[tokio::test]
async fn fresh_restore_residence_finishes_even_if_the_old_session_cannot_end() {
    let (_root, mut follower, _) = fixture_with_box(Some(OWN_BOX), false);
    follower
        .store
        .save_module_config(
            "restored",
            &json!({
                "run":"restore-test","old_name":"Old","old_machine_id":REMOTE_BOX,"copied_at_ms":1,
                "restored_at_ms":2,"this_computer":false,"done":["machine"],"fonsos":[AGENT],
            })
            .to_string(),
            2,
        )
        .unwrap();
    let service = Service::new(
        vec![claim("held_elsewhere", 10)],
        vec![Err(ErrorBody::new("busy", ""))],
    );
    follower.snapshot(&service).await.unwrap();
    service.assert_ends(1);
    assert!(!follower.store.remote_head_retirements().unwrap().is_empty());
    assert!(follower
        .store
        .restored_marker()
        .unwrap()
        .unwrap()
        .is_done(RestoreStep::Residence));
}

#[tokio::test]
async fn confirmed_deletion_is_remembered_before_the_identity_mirror_catches_up() {
    struct Deleted;
    #[async_trait::async_trait]
    impl SessionService for Deleted {
        async fn call(&self, method: &str, _: Value) -> Result<Vec<u8>, ErrorBody> {
            assert_eq!(method, MANY);
            Ok(br#"{"code":"gone","message":"deleted","detail":{"reason":"deleted"}}"#.to_vec())
        }
    }
    let (_root, mut follower, _) = fixture_with_box(Some(OWN_BOX), false);
    follower
        .store
        .save_module_config(
            "restored",
            &json!({
                "run":"restore-test","old_name":"Old","old_machine_id":REMOTE_BOX,"copied_at_ms":1,
                "restored_at_ms":2,"this_computer":false,"done":["machine"],"fonsos":[AGENT],
            })
            .to_string(),
            2,
        )
        .unwrap();
    follower.snapshot(&Deleted).await.unwrap();
    assert!(follower
        .store
        .get_agent_row(AGENT)
        .unwrap()
        .unwrap()
        .terminal
        .is_none());
    assert_eq!(
        follower.store.fonso_wait(AGENT).unwrap(),
        Some(prefrontal_core_store::fonso_admission::FonsoWait::NotHere)
    );
}

type EndReply = Result<Vec<u8>, ErrorBody>;

struct Service {
    claims: Mutex<Vec<Value>>,
    confirmation: Option<Value>,
    recorded_confirmation: Option<hub_samples::WhereCase<'static>>,
    ends: Mutex<VecDeque<EndReply>>,
    calls: Mutex<Vec<Value>>,
}

impl Service {
    fn new(claims: Vec<Value>, ends: Vec<EndReply>) -> Self {
        Self {
            confirmation: claims.first().cloned(),
            recorded_confirmation: None,
            claims: Mutex::new(claims),
            ends: Mutex::new(ends.into()),
            calls: Mutex::default(),
        }
    }

    fn assert_ends(&self, count: usize) {
        let params = json!({"harness":"broca","session":SESSION,"runner":"broca"});
        assert_eq!(*self.calls.lock().unwrap(), vec![params; count]);
    }
}

#[async_trait::async_trait]
impl SessionService for Service {
    async fn end_session_advertised(&self) -> bool {
        true
    }

    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
        match method {
            MANY => {
                let claims = self.claims.lock().unwrap();
                assert!(claims.iter().all(|claim| params["agentIds"]
                    .as_array()
                    .unwrap()
                    .contains(&claim["agent_id"])));
                Ok(serde_json::to_vec(&json!({"result":{"agents": *claims}})).unwrap())
            }
            WHERE => {
                assert_eq!(params, json!({"agent_id": AGENT}));
                if let Some(recorded) = &self.recorded_confirmation {
                    return recorded.call(method, params).await;
                }
                let mut result = self.confirmation.clone().expect("unexpected confirmation");
                result.as_object_mut().unwrap().remove("agent_id");
                Ok(serde_json::to_vec(&json!({"result":result})).unwrap())
            }
            END => {
                self.calls.lock().unwrap().push(params);
                self.ends
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("unexpected end")
            }
            _ => panic!("unexpected method: {method}"),
        }
    }
}

#[derive(Default)]
struct MemoryKv {
    entries: Mutex<BTreeMap<String, Vec<u8>>>,
    changed: Notify,
}

impl MemoryKv {
    async fn wait_for(&self, expected: Option<&str>) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let changed = self.changed.notified();
                let ready = {
                    let entries = self.entries.lock().unwrap();
                    let state = entries.get(KEY).map(|bytes| {
                        serde_json::from_slice::<Value>(bytes).unwrap()["state"].clone()
                    });
                    entries.contains_key(RECONCILED_KEY)
                        && state.as_ref().and_then(Value::as_str) == expected
                };
                if ready {
                    break;
                }
                changed.await;
            }
        })
        .await
        .expect("expected reconciled session liveness");
    }
}

#[async_trait::async_trait]
impl Kv for MemoryKv {
    async fn keys(&self) -> Result<Vec<String>, String> {
        Ok(self.entries.lock().unwrap().keys().cloned().collect())
    }

    async fn put(&self, key: &str, value: Vec<u8>) -> Result<(), String> {
        self.entries.lock().unwrap().insert(key.into(), value);
        self.changed.notify_one();
        Ok(())
    }

    async fn delete(&self, key: &str) -> Result<(), String> {
        self.entries.lock().unwrap().remove(key);
        self.changed.notify_one();
        Ok(())
    }
}

async fn kv(follower: &Follower) -> (Handle, Arc<MemoryKv>) {
    let kv = Arc::new(MemoryKv::default());
    let handle = Handle::spawn(follower.store.clone(), follower.changed.clone());
    handle.connect(
        kv.clone(),
        vec![SessionLivenessEntry {
            session_id: SESSION.into(),
            harness: "broca".into(),
            project_id_hint: None,
            canonical_root: "/project".into(),
            state: SessionLivenessState::Idle,
            last_activity_ms: 1,
        }],
    );
    kv.wait_for(Some("idle")).await;
    (handle, kv)
}

fn fixture() -> (tempfile::TempDir, Follower, AgentResidence) {
    fixture_with_box(Some(OWN_BOX), false)
}

fn fixture_with_box(
    own_box: Option<&str>,
    extra_head: bool,
) -> (tempfile::TempDir, Follower, AgentResidence) {
    fixture_for_agent(AGENT, own_box, extra_head)
}

fn fixture_for_agent(
    agent: &str,
    own_box: Option<&str>,
    extra_head: bool,
) -> (tempfile::TempDir, Follower, AgentResidence) {
    let (root, follower) = follower_with_heads(&[]);
    let s = &follower.store;
    s.register_inbox_test_head(agent, "broca", SESSION).unwrap();
    if extra_head {
        s.register_inbox_test_head(OTHER, "broca", "ses_other")
            .unwrap();
    }
    if let Some(own_box) = own_box {
        s.adopt_daemon_machine_id(own_box, 1).unwrap();
    }
    let residence = s.get_agent_row(agent).unwrap().unwrap().residence.unwrap();
    let agents = [agent, OTHER]
        .into_iter()
        .take(if extra_head { 2 } else { 1 })
        .map(|id| {
            let head = s.get_agent_row(id).unwrap().unwrap();
            IdentityAgent {
                agent_id: id.into(),
                name: head.name,
                tag: head.tag,
                name_version: 1,
                name_normalization_version: 1,
                labels: vec![],
                role: AgentRole::Head,
                project_id: head.project_id,
                workspace_id: None,
                avatar: None,
                github_identity: None,
                status: "live".into(),
                merged_into: None,
                supervisor_agent_id: None,
                request_key: None,
                created_at_ms: 1,
                updated_at_ms: 2,
                terminal_at_ms: None,
                agent_generation: 10,
            }
        })
        .collect();
    let sync = s.begin_agent_identity_sync("residence-retirement").unwrap();
    s.replace_agent_identity_snapshot(
        &IdentitySnapshot {
            incarnation: "0123456789abcdef".into(),
            generation: 10,
            claims: vec![],
            agents,
        },
        sync,
        3,
    )
    .unwrap();
    s.activate_agent_identity_replica(4).unwrap();
    s.record_runner_head_plan(
        &RunnerHeadBinding {
            agent_id: agent.into(),
            runner_module: "broca".into(),
            harness: "broca".into(),
            native_session: SESSION.into(),
            project_root: "/project".into(),
            model: json!({}),
            plan: json!({}),
            plan_identity: "plan-id".into(),
            host_started_at_ms: None,
            adopted_at_ms: None,
        },
        5,
    )
    .unwrap();
    s.mark_runner_head_adopted(agent, "plan-id", 6).unwrap();
    s.record_entorhinal_head_registration(
        &HeadRegistration {
            agent_id: agent.into(),
            harness: "broca".into(),
            native_session: SESSION.into(),
            project_root: "/project".into(),
            runner: Some("broca".into()),
            residence_epoch: residence.epoch,
            attempts: 0,
        },
        7,
        None,
    )
    .unwrap();
    s.reconcile_session_scopes(8, 60_000).unwrap();
    assert_eq!(s.live_runner_head_bindings().unwrap().len(), 1);
    (root, follower, residence)
}

fn claim(status: &str, epoch: i64) -> Value {
    json!({"agent_id":AGENT,"cut_id":null,"epoch":epoch,"holder":
        if status == "held_here" { "1111111111111111" } else { "2222222222222222" },
        "holder_box": if status == "held_here" { OWN_BOX } else { REMOTE_BOX },
        "known":true,"read_at_ms":700,"stale":false,"status":status})
}

async fn settle() {
    tokio::time::advance(Duration::from_secs(300)).await;
}

#[derive(Deserialize)]
struct ArchivedSample<'a> {
    request: Value,
    #[serde(borrow)]
    reply: &'a serde_json::value::RawValue,
}

const ARCHIVED_UNARY: &str =
    include_str!("../../../../../test-vectors/agent-sessions-v1.18/where-archived.json");
const ARCHIVED_BATCH: &str =
    include_str!("../../../../../test-vectors/agent-sessions-v1.18/where-many-archived.json");

#[tokio::test]
async fn archived_batch_defers_room_wakes_without_misclassifying_the_held_agents() {
    let [batch]: [ArchivedSample<'_>; 1] = serde_json::from_str(ARCHIVED_BATCH).unwrap();
    let agents: Vec<String> = serde_json::from_value(batch.request["agentIds"].clone()).unwrap();
    let (_root, follower) = follower_with_heads(&[]);
    let readings = room_wake_readings(
        &follower.store,
        &super::Service(Ok(batch.reply.get().as_bytes().to_vec())),
        &agents,
    )
    .await
    .unwrap();
    assert!(matches!(readings[0].1, HubWakeResidence::Unclaimed));
    for (reading, holder) in readings[1..].iter().zip([
        "fedcba9876543210fedcba9876543210",
        "0123456789abcdef0123456789abcdef",
    ]) {
        assert!(
            matches!(&reading.1, HubWakeResidence::Held { holder_box, generation: 1 } if holder_box == holder)
        );
    }
}

struct ArchiveRetirementService<'a> {
    unary: ArchivedSample<'a>,
    archive: Value,
    confirmed_ends: Mutex<usize>,
}

#[async_trait::async_trait]
impl SessionService for ArchiveRetirementService<'_> {
    async fn end_session_advertised(&self) -> bool {
        true
    }

    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
        match method {
            MANY => {
                assert_eq!(params, json!({"agentIds":[self.archive["agent_id"]]}));
                Ok(serde_json::to_vec(&json!({"result":{"agents":[self.archive]}})).unwrap())
            }
            WHERE => {
                assert_eq!(params, self.unary.request);
                Ok(self.unary.reply.get().as_bytes().to_vec())
            }
            END => {
                assert_eq!(
                    params,
                    json!({"harness":"broca","session":SESSION,"runner":"broca"})
                );
                *self.confirmed_ends.lock().unwrap() += 1;
                ended()
            }
            _ => panic!("unexpected method: {method}"),
        }
    }
}

#[tokio::test(start_paused = true)]
async fn archived_watch_retires_local_residence_without_touching_runner_session() {
    let [unary]: [ArchivedSample<'_>; 1] = serde_json::from_str(ARCHIVED_UNARY).unwrap();
    let [batch]: [ArchivedSample<'_>; 1] = serde_json::from_str(ARCHIVED_BATCH).unwrap();
    let result: Value = serde_json::from_str(batch.reply.get()).unwrap();
    let service = ArchiveRetirementService {
        unary,
        archive: result["result"]["agents"][0].clone(),
        confirmed_ends: Mutex::default(),
    };
    let agent = service.unary.request["agent_id"].as_str().unwrap();
    let error = crate::entorhinal_session_service::check_not_moving(&service, agent)
        .await
        .unwrap_err();
    assert_eq!(error.code, "agent_archived");
    let (_root, mut follower, old) = fixture_for_agent(agent, Some(OWN_BOX), false);
    let store = follower.store.clone();
    let runner_binding = store.runner_head_binding(agent).unwrap().unwrap();
    let (_handle, kv) = kv(&follower).await;
    let notice = json!({"kind":"changes","where":[service.archive]}).to_string();
    settle().await;
    for _ in 0..2 {
        follower.notice(notice.as_bytes(), &service).await.unwrap();
    }
    assert_eq!(*service.confirmed_ends.lock().unwrap(), 1);
    let location = store.entorhinal_residence(agent).unwrap().unwrap();
    assert_eq!((location.status.as_str(), location.epoch), ("archived", 2));
    assert!(location.holder.is_none() && location.holder_box.is_none());
    assert!(store
        .get_agent_row(agent)
        .unwrap()
        .unwrap()
        .residence
        .is_none());
    assert!(store.released_here(agent).unwrap().is_none());
    assert_eq!(
        store.runner_head_binding(agent).unwrap(),
        Some(runner_binding)
    );
    kv.wait_for(None).await;

    let mut held_here = claim("held_here", 3);
    held_here["agent_id"] = json!(agent);
    follower
        .snapshot(&super::Service(Ok(serde_json::to_vec(
            &json!({"result":{"agents":[held_here]}}),
        )
        .unwrap())))
        .await
        .unwrap();
    let restored = AgentResidence { epoch: 0, ..old };
    store
        .set_runner_head_residence(agent, None, &restored, 901)
        .unwrap();
    assert_eq!(
        store.get_agent_row(agent).unwrap().unwrap().residence,
        Some(restored)
    );
    kv.wait_for(Some("idle")).await;
}

#[tokio::test(start_paused = true)]
async fn own_holder_box_never_retires() {
    let (_root, mut follower, old) = fixture();
    settle().await;
    let mut recorded = claim("held_elsewhere", 10);
    recorded["holder_box"] = json!(OWN_BOX);
    let service = Service::new(vec![recorded], vec![ended()]);
    follower.snapshot(&service).await.unwrap();
    service.assert_ends(0);
    assert_eq!(residence(&follower), Some(old));
}

#[tokio::test(start_paused = true)]
async fn own_holder_overrides_elsewhere_even_with_a_different_holder_box() {
    let (_root, mut follower, old) = fixture();
    settle().await;
    let mut recorded = claim("held_elsewhere", 10);
    recorded["holder"] = json!(OWN_BOX);
    let service = Service::new(vec![recorded], vec![ended()]);
    follower.snapshot(&service).await.unwrap();
    assert!(!follower.store.entorhinal_held_elsewhere(AGENT).unwrap());
    service.assert_ends(0);
    assert_eq!(residence(&follower), Some(old));
}

#[tokio::test(start_paused = true)]
async fn stale_hub_startup_answer_never_records_elsewhere_or_retires() {
    let own_box = concat!("853ecdb6", "00000000", "00000000", "00000000");
    let (_root, mut follower, old) = fixture_with_box(Some(own_box), false);
    settle().await;
    let recorded = json!({"agent_id":AGENT,"cut_id":null,"epoch":1,"holder":own_box,
        "holder_box":null,"holder_name":null,"known":true,"read_at_ms":700,
        "stale":true,"status":"held_elsewhere"});
    let service = Service::new(vec![recorded], vec![ended()]);
    follower.snapshot(&service).await.unwrap();
    assert_eq!(follower.store.entorhinal_residence(AGENT).unwrap(), None);
    assert!(service.calls.lock().unwrap().is_empty());
    assert_eq!(residence(&follower), Some(old));
}

#[tokio::test(start_paused = true)]
async fn unknown_own_box_never_retires() {
    let (_root, mut follower, old) = fixture_with_box(None, false);
    settle().await;
    let service = Service::new(vec![claim("held_elsewhere", 10)], vec![ended()]);
    follower.snapshot(&service).await.unwrap();
    assert!(service.calls.lock().unwrap().is_empty());
    assert_eq!(residence(&follower), Some(old));
}

#[tokio::test(start_paused = true)]
async fn disagreeing_direct_read_skips_retirement_without_recording_an_end() {
    let (root, mut follower, old) = fixture();
    let db = rusqlite::Connection::open(root.path().join("store.db")).unwrap();
    let end_records = || {
        db.prepare("SELECT attempts, outcome, last_attempt_at_ms FROM entorhinal_head_session_end WHERE agent_id=?1")
            .unwrap()
            .query_map([AGENT], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, Option<i64>>(2)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    let before = end_records();
    settle().await;
    let mut service = Service::new(vec![claim("held_elsewhere", 10)], vec![ended()]);
    let mut changed_holder = claim("held_elsewhere", 10);
    changed_holder["holder_box"] = json!("33333333333333333333333333333333");
    let mut stale = claim("held_elsewhere", 10);
    stale["stale"] = json!(true);
    let mut unknown = claim("held_elsewhere", 10);
    unknown["known"] = json!(false);
    for reply in [
        changed_holder,
        stale,
        unknown,
        claim("held_here", 10),
        claim("held_elsewhere", 11),
    ] {
        service.confirmation = Some(reply);
        follower.snapshot(&service).await.unwrap();
        service.assert_ends(0);
        assert_eq!(residence(&follower), Some(old.clone()));
    }
    assert_eq!(end_records(), before);
    assert_eq!(
        follower
            .store
            .entorhinal_residence(AGENT)
            .unwrap()
            .unwrap()
            .epoch,
        10
    );
}

#[tokio::test(start_paused = true)]
async fn two_candidates_trip_once_and_later_single_candidate_stays_protected() {
    let (root, mut follower, _) = fixture_with_box(Some(OWN_BOX), true);
    settle().await;
    let mut other = claim("held_elsewhere", 10);
    other["agent_id"] = json!(OTHER);
    let service = Service::new(
        vec![claim("held_elsewhere", 10), other],
        vec![ended(), ended()],
    );
    follower.snapshot(&service).await.unwrap();
    assert!(service.calls.lock().unwrap().is_empty());
    assert!(residence(&follower).is_some());
    for agent in [AGENT, OTHER] {
        assert!(follower.store.released_here(agent).unwrap().is_none());
    }
    assert!(follower
        .store
        .get_agent_row(OTHER)
        .unwrap()
        .unwrap()
        .residence
        .is_some());
    let count_notices = || {
        let db = rusqlite::Connection::open(root.path().join("store.db")).unwrap();
        db.query_row("SELECT count(*) FROM user_notice WHERE sender_kind='system' AND key=?1 AND update_count=1 AND title='Several Fonsos of this computer were reported on another one at once.'", [NOTICE_KEY], |row| row.get::<_, i64>(0)).unwrap()
    };
    assert_eq!(count_notices(), 1);

    let mut other = claim("held_here", 11);
    other["agent_id"] = json!(OTHER);
    *service.claims.lock().unwrap() = vec![other];
    follower.snapshot(&service).await.unwrap();
    assert!(service.calls.lock().unwrap().is_empty());
    assert!(residence(&follower).is_some());
    assert_eq!(count_notices(), 1);
}

#[tokio::test(start_paused = true)]
async fn replaced_computer_retires_both_heads_only_after_kept_and_fresh_reads() {
    use prefrontal_core_store::replaced_computer::{Replacement, ReplacementState};

    struct WhereStandIn {
        service: Service,
        confirmed: Mutex<Vec<String>>,
        available: bool,
    }
    #[async_trait::async_trait]
    impl SessionService for WhereStandIn {
        async fn end_session_advertised(&self) -> bool {
            true
        }

        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
            if method == WHERE {
                let agent = params["agent_id"].as_str().unwrap();
                self.confirmed.lock().unwrap().push(agent.into());
                if !self.available {
                    return Err(ErrorBody::new("transport_failure", "No answer"));
                }
                let mut row = self
                    .service
                    .claims
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|row| row["agent_id"] == agent)
                    .unwrap()
                    .clone();
                row.as_object_mut().unwrap().remove("agent_id");
                return Ok(serde_json::to_vec(&json!({"result":row})).unwrap());
            }
            self.service.call(method, params).await
        }
    }

    let (root, mut follower, _) = fixture_with_box(Some(OWN_BOX), true);
    let mut other = claim("held_elsewhere", 10);
    other["agent_id"] = json!(OTHER);
    let mut service = WhereStandIn {
        service: Service::new(
            vec![claim("held_elsewhere", 10), other],
            vec![ended(), ended()],
        ),
        confirmed: Mutex::default(),
        available: false,
    };
    let mut replacement = Replacement {
        id: "10".repeat(16),
        by: Some("Studio".into()),
        at_ms: 10,
        state: ReplacementState::Replaced,
    };
    follower
        .store
        .observe_computer_replacement(replacement.clone(), 20)
        .unwrap();
    settle().await;
    follower.snapshot(&service).await.unwrap();
    assert!(service.confirmed.lock().unwrap().is_empty());
    assert!(service.service.calls.lock().unwrap().is_empty());
    let db = rusqlite::Connection::open(root.path().join("store.db")).unwrap();
    let warning_count = || {
        db.query_row(
            "SELECT count(*) FROM user_notice WHERE key=?1",
            [NOTICE_KEY],
            |row| row.get::<_, i64>(0),
        )
        .unwrap()
    };
    assert_eq!(warning_count(), 0);

    replacement.state = ReplacementState::Kept;
    follower
        .store
        .observe_computer_replacement(replacement, 30)
        .unwrap();
    follower.snapshot(&service).await.unwrap();
    assert!(
        service.service.calls.lock().unwrap().is_empty(),
        "a missing fresh answer must not end either session"
    );
    let mut attempted = std::mem::take(&mut *service.confirmed.lock().unwrap());
    attempted.sort();
    let mut agents = [AGENT, OTHER];
    agents.sort();
    assert_eq!(attempted, agents);

    service.available = true;
    follower.snapshot(&service).await.unwrap();
    let mut confirmed = std::mem::take(&mut *service.confirmed.lock().unwrap());
    confirmed.sort();
    assert_eq!(confirmed, agents);
    assert_eq!(service.service.calls.lock().unwrap().len(), 2);
    for agent in agents {
        assert!(follower
            .store
            .get_agent_row(agent)
            .unwrap()
            .unwrap()
            .residence
            .is_none());
    }
    assert_eq!(warning_count(), 0);
}

#[tokio::test(start_paused = true)]
async fn startup_settling_defers_retirement_until_five_minutes() {
    let (_root, mut follower, old) = fixture();
    let [hub, _] = hub_samples::cases();
    let entry = serde_json::from_str(&hub.entry()).unwrap();
    let mut service = Service::new(vec![entry], vec![ended()]);
    service.recorded_confirmation = Some(hub);
    tokio::time::advance(Duration::from_secs(299)).await;
    follower.snapshot(&service).await.unwrap();
    service.assert_ends(0);
    assert_eq!(residence(&follower), Some(old));

    tokio::time::advance(Duration::from_secs(1)).await;
    follower.snapshot(&service).await.unwrap();
    service.assert_ends(1);
    assert_eq!(residence(&follower), None);
}

#[tokio::test(start_paused = true)]
async fn watch_resync_restarts_retirement_settling() {
    let (_root, mut follower, old) = fixture();
    settle().await;
    let service = Service::new(vec![claim("held_elsewhere", 10)], vec![ended()]);
    follower
        .notice(br#"{"kind":"resync"}"#, &service)
        .await
        .unwrap();
    service.assert_ends(0);
    assert_eq!(residence(&follower), Some(old.clone()));
    tokio::time::advance(Duration::from_secs(299)).await;
    follower.snapshot(&service).await.unwrap();
    service.assert_ends(0);
    assert_eq!(residence(&follower), Some(old));

    tokio::time::advance(Duration::from_secs(1)).await;
    follower.snapshot(&service).await.unwrap();
    service.assert_ends(1);
    assert_eq!(residence(&follower), None);
}

fn ended() -> EndReply {
    Ok(br#"{"result":{"found":true,"ended_at_ms":900}}"#.to_vec())
}

fn residence(follower: &Follower) -> Option<AgentResidence> {
    follower
        .store
        .get_agent_row(AGENT)
        .unwrap()
        .unwrap()
        .residence
}

#[tokio::test(start_paused = true)]
async fn first_pass_retires_cached_remote_head_once_and_allows_readoption() {
    let (root, mut follower, old) = fixture();
    let (_handle, kv) = kv(&follower).await;
    let scope = follower
        .store
        .session_scope_for_agent(AGENT)
        .unwrap()
        .unwrap();
    assert!(scope.removed_at.is_none());
    follower
        .store
        .record_entorhinal_residence(&EntorhinalResidence {
            agent_id: AGENT.into(),
            status: "held_elsewhere".into(),
            holder: Some("2222222222222222".into()),
            holder_box: Some(REMOTE_BOX.into()),
            holder_name: None,
            epoch: 10,
            observed_at_ms: 12,
        })
        .unwrap();

    // An explicit unknown entry keeps the cached claim so the follower can
    // confirm the remote location with `agent.where` before retiring the head.
    let unread = json!({"agent_id":AGENT,"status":"unknown","epoch":0,"holder":null,"cut_id":null,
        "known":false,"read_at_ms":700,"stale":false});
    let mut service = Service::new(vec![unread], vec![ended()]);
    service.confirmation = Some(claim("held_elsewhere", 10));
    settle().await;
    follower.snapshot(&service).await.unwrap();
    service.assert_ends(1);
    kv.wait_for(None).await;
    assert_eq!(residence(&follower), None);
    assert!(follower
        .store
        .live_runner_head_bindings()
        .unwrap()
        .is_empty());
    assert!(follower
        .store
        .runner_head_binding(AGENT)
        .unwrap()
        .unwrap()
        .adopted_at_ms
        .is_some());
    assert!(follower
        .store
        .session_scope_for_agent(AGENT)
        .unwrap()
        .unwrap()
        .removed_at
        .is_some());

    // Even a new follower uses the stored outcome rather than calling again.
    let mut follower = Follower {
        warned: HashSet::new(),
        ..follower
    };
    follower.snapshot(&service).await.unwrap();
    service.assert_ends(1);
    let db = rusqlite::Connection::open(root.path().join("store.db")).unwrap();
    let (outcome, ended_at): (String, i64) = db.query_row(
        "SELECT outcome,ended_at_ms FROM entorhinal_head_session_end WHERE agent_id=?1 AND residence_epoch=?2",
        rusqlite::params![AGENT, old.epoch], |row| Ok((row.get(0)?, row.get(1)?)),
    ).unwrap();
    assert_eq!((outcome.as_str(), ended_at), ("ended", 900));
    let release = json!(follower.store.released_here(AGENT).unwrap().unwrap());
    assert_eq!(release["reason"], "held_elsewhere");
    assert_eq!(release["detail"], json!({"holderBox":REMOTE_BOX}));
    assert_eq!(release["endConfirmed"], true);

    *service.claims.lock().unwrap() = vec![claim("held_here", 11)];
    follower.snapshot(&service).await.unwrap();
    assert!(!follower.store.entorhinal_held_elsewhere(AGENT).unwrap());
    assert_eq!(
        residence(&follower),
        None,
        "the follower does not adopt sessions"
    );
    let destination = AgentResidence { epoch: 0, ..old };
    follower
        .store
        .set_runner_head_residence(AGENT, None, &destination, 901)
        .unwrap();
    assert_eq!(residence(&follower), Some(destination));
    assert!(follower.store.released_here(AGENT).unwrap().is_none());
    assert_eq!(follower.store.live_runner_head_bindings().unwrap().len(), 1);
    let restored = follower
        .store
        .session_scope_for_agent(AGENT)
        .unwrap()
        .unwrap();
    assert!(restored.removed_at.is_none());
    assert!(restored.scope_epoch > scope.scope_epoch);
    kv.wait_for(Some("idle")).await;
    service.assert_ends(1);
}

#[tokio::test(start_paused = true)]
async fn in_flight_move_keeps_session_and_residence() {
    let (_root, mut follower, old) = fixture();
    let (_handle, kv) = kv(&follower).await;
    let mut destination = old.clone();
    destination.address_json = json!({"session":"ses_destination"}).to_string();
    follower
        .store
        .begin_residence_flip(&NewResidenceFlip {
            agent_id: AGENT.into(),
            flip_id: "move".into(),
            canonical_input_hash: "a".repeat(64),
            expected_residence_epoch: old.epoch,
            expected_machine_id: Some(old.machine_id),
            expected_harness: Some(old.harness),
            destination,
            mode: "graceful".into(),
            started_at_ms: 10,
        })
        .unwrap();
    let before = residence(&follower).unwrap();
    let service = Service::new(vec![claim("held_elsewhere", 10)], vec![]);
    settle().await;
    follower.snapshot(&service).await.unwrap();
    service.assert_ends(0);
    kv.wait_for(Some("active")).await;
    assert_eq!(residence(&follower), Some(before));
    assert!(follower.store.entorhinal_held_elsewhere(AGENT).unwrap());
}

#[test]
fn residence_move_release_distinguishes_commit_from_provider_end() {
    use prefrontal_core_store::entorhinal_session_sync::EntorhinalSyncOutcome;

    let (_root, follower, old) = fixture();
    let store = &follower.store;
    store
        .insert_machine_binding_fixture(&MachineBindingRow {
            machine_id: REMOTE_BOX.into(),
            binding_kind: "remote".into(),
            pairing_state: "paired".into(),
            callo_peer_id: Some("remote-peer".into()),
            binding_version: Some(1),
            transport_binding_digest: None,
            source_locator: Some("callo://remote".into()),
            observed_at_ms: Some(10),
            rebind_generation: 1,
        })
        .unwrap();
    let mut destination = old.clone();
    destination.machine_id = REMOTE_BOX.into();
    destination.address_json = json!({"session":"ses_destination"}).to_string();
    store
        .begin_residence_flip(&NewResidenceFlip {
            agent_id: AGENT.into(),
            flip_id: "move-away".into(),
            canonical_input_hash: "a".repeat(64),
            expected_residence_epoch: old.epoch,
            expected_machine_id: Some(old.machine_id),
            expected_harness: Some(old.harness),
            destination,
            mode: "graceful".into(),
            started_at_ms: 11,
        })
        .unwrap();
    for (from, to, at) in [
        ("prepared", "source_drained", 12),
        ("source_drained", "source_revoked", 13),
    ] {
        store
            .advance_residence_flip(AGENT, "move-away", from, to, at)
            .unwrap();
    }
    assert!(store.released_here(AGENT).unwrap().is_none());
    store.mint_flip_destination(AGENT, "move-away", 14).unwrap();
    let release = || json!(store.released_here(AGENT).unwrap().unwrap());
    assert_eq!(
        release(),
        json!({"atMs":14,"reason":"moved","endConfirmed":false})
    );
    let pending = store
        .entorhinal_head_end_candidates(15, Some(AGENT), 1)
        .unwrap();
    assert_eq!(pending[0].native_session, SESSION);
    store
        .record_entorhinal_head_end(
            &pending[0],
            16,
            Some(&EntorhinalSyncOutcome::Ended { ended_at_ms: 15 }),
            None,
        )
        .unwrap();
    assert_eq!(
        release(),
        json!({"atMs":14,"reason":"moved","endConfirmed":true})
    );
}

#[tokio::test(start_paused = true)]
async fn end_failure_retries_on_next_pass_and_already_ended_settles() {
    let (_root, mut follower, old) = fixture();
    let service = Service::new(
        vec![claim("held_elsewhere", 10)],
        vec![
            Err(ErrorBody::new("transport_failure", "offline")),
            Err(ErrorBody::new("already_ended", "ended")),
        ],
    );
    settle().await;
    follower.snapshot(&service).await.unwrap();
    service.assert_ends(1);
    assert_eq!(residence(&follower), Some(old));

    // An unrelated change frame still retries any pending retirement.
    follower
        .notice(br#"{"kind":"changes","where":[]}"#, &service)
        .await
        .unwrap();
    service.assert_ends(2);
    assert_eq!(residence(&follower), None);
    follower.snapshot(&service).await.unwrap();
    service.assert_ends(2);
}
