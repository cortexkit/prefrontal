use super::*;
use crate::entorhinal_sessions::hub_samples::{self, BOX_HOLDER, LEGACY_HOLDER};
use cortexkit_role_agent_inbox::post::Attention;
use prefrontal_core_store::fed_handoff::{Family, Frame, PortableItem, Receive};
use serde_json::Value;
use sha2::{Digest, Sha256};
use subc_protocol::ErrorBody;

mod retirement;

const HUB_BATCH_BYTES: &[u8] =
    include_bytes!("../../../../test-vectors/agent-sessions-v1/where-many-hub.json");
const RESYNC_BYTES: &[u8] =
    include_bytes!("../../../../test-vectors/entorhinal-residence-v1/where-resync.json");
const WAITING_BATCH_BYTES: &[u8] =
    include_bytes!("../../../../test-vectors/entorhinal-residence-v1/where-many-waiting-v2.json");

#[derive(Deserialize)]
struct BatchCase<'a> {
    request: AgentWhereManyParams,
    #[serde(borrow)]
    reply: &'a serde_json::value::RawValue,
}

struct Service(Result<Vec<u8>, ErrorBody>);
#[async_trait::async_trait]
impl SessionService for Service {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
        assert_eq!(method, MANY);
        assert!(params["agentIds"].as_array().unwrap().len() <= 64);
        self.0.clone()
    }
}

async fn read_waiting_reply(bytes: &[u8], agents: &[String]) -> (Vec<WhereEntry>, Vec<String>) {
    read_where_many(&Service(Ok(bytes.to_vec())), agents)
        .await
        .map_err(|error| match error {
            WhereManyError::Other(error) | WhereManyError::Refusal { error, .. } => error,
        })
        .unwrap()
}

pub(crate) async fn snapshot_for_test(store: Arc<AlfonsoCoreStore>, service: &dyn SessionService) {
    Follower::new(store, Arc::default())
        .snapshot(service)
        .await
        .unwrap();
}

fn local_hub_snapshot(hub: &hub_samples::WhereCase<'_>) -> Service {
    let entry = hub_samples::local_variant(&hub.entry());
    Service(Ok(
        format!(r#"{{"result":{{"agents":[{entry}]}}}}"#).into_bytes()
    ))
}

fn follower_with_heads(heads: &[(&str, &str)]) -> (tempfile::TempDir, Follower) {
    let root = tempfile::tempdir_in(prefrontal_test_support::scratch_root()).unwrap();
    let store = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&prefrontal_core_store::dev_descriptor(
            "residence-follow",
            root.path().join("store.db").to_string_lossy(),
        ))
        .unwrap(),
    );
    for &(id, session) in heads {
        store
            .register_inbox_test_head(id, "opencode", session)
            .unwrap();
    }
    (root, Follower::new(store, Arc::default()))
}

#[tokio::test]
async fn fleet_status_where_many_reads_waiting_modules_and_accepts_older_replies() {
    use crate::{fleet_status::FleetView, session_activity::SessionActivityTracker};

    let agent = "agent_0000000000000042";
    let (_root, mut follower) = follower_with_heads(&[(agent, "local")]);
    let store = follower.store.clone();
    store.replace_agent_placement(&serde_json::from_value(json!({
        "watermark":"1", "last_success_ms":1, "lag_ms":0,
        "projects":[{"project_id":format!("project-{agent}"), "workspace_id":null, "roots":["/p1"]}]
    })).unwrap()).unwrap();
    let view =
        FleetView::new_manual_for_test(store.clone(), Arc::new(SessionActivityTracker::default()));
    let mut entry = json!({
        "agent_id": agent, "cut_id": null, "epoch": 1,
        "holder":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "holder_box":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "holder_name":"Computer A", "known":true, "read_at_ms":700, "stale":false,
        "status":"held_here", "waiting_modules":[
            {"module":"browser", "since_ms":702, "reason":"format_unreadable"},
            {"module":"automations", "since_ms":701, "reason":"not_installed"}
        ]
    });
    let reply = |entry: &Value| {
        Service(Ok(json!({"result":{"agents":[entry]}})
            .to_string()
            .into_bytes()))
    };
    follower.snapshot(&reply(&entry)).await.unwrap();
    view.refresh_now().await;
    let first = view.snapshot();
    assert_eq!(first.full_rows()[0]["waitingModulesKnown"], true);
    assert_eq!(
        first.full_rows()[0]["waitingModules"],
        json!([
            {"module":"automations", "sinceMs":701, "reason":"not_installed"},
            {"module":"browser", "sinceMs":702, "reason":"format_unreadable"}
        ])
    );

    // A caller that records only the claim has not observed that waiting ended.
    let claim = store.entorhinal_residence(agent).unwrap().unwrap();
    store.record_entorhinal_residence(&claim).unwrap();
    view.refresh_now().await;
    assert_eq!(view.snapshot().version(), first.version());

    let failed = Service(Err(ErrorBody::new("transport_failure", "offline")));
    assert!(follower.snapshot(&failed).await.is_err());
    view.refresh_now().await;
    let unknown = view.snapshot();
    assert_eq!(unknown.full_rows()[0]["waitingModulesKnown"], false);
    assert!(unknown.full_rows()[0].get("waitingModules").is_none());
    assert_eq!(
        unknown.changes_since(first.version()).unwrap(),
        [json!({"agentId":agent, "waitingModules":null, "waitingModulesKnown":false})]
    );

    follower.snapshot(&reply(&entry)).await.unwrap();
    view.refresh_now().await;
    let recovered = view.snapshot();
    assert_eq!(recovered.full_rows(), first.full_rows());

    entry.as_object_mut().unwrap().remove("waiting_modules");
    follower.snapshot(&reply(&entry)).await.unwrap();
    view.refresh_now().await;
    assert!(view.snapshot().full_rows()[0]
        .get("waitingModules")
        .is_none());
    assert_eq!(view.snapshot().full_rows()[0]["waitingModulesKnown"], true);
    assert_eq!(
        view.snapshot().changes_since(recovered.version()).unwrap(),
        [json!({"agentId":agent, "waitingModules":null})]
    );

    entry["waiting_modules"] = json!([
        {"module":"browser", "since_ms":702, "reason":"format_unreadable"}
    ]);
    entry["status"] = json!("held_elsewhere");
    entry["epoch"] = json!(2);
    follower.snapshot(&reply(&entry)).await.unwrap();
    view.refresh_now().await;
    assert!(view.snapshot().full_rows()[0]
        .get("waitingModules")
        .is_none());
    let remote = view.snapshot();
    assert_eq!(remote.full_rows()[0]["waitingModulesKnown"], true);
    assert!(follower.snapshot(&failed).await.is_err());
    view.refresh_now().await;
    assert_eq!(
        view.snapshot().changes_since(remote.version()).unwrap(),
        [json!({"agentId":agent, "waitingModules":null, "waitingModulesKnown":false})]
    );
}

#[tokio::test]
async fn where_many_passes_through_unknown_waiting_reasons_and_skips_malformed_entries() {
    let a = "agent_0000000000000042".to_owned();
    let b = "agent_0000000000000099".to_owned();
    let entry = |agent: &str, modules: Value| {
        json!({
            "agent_id":agent, "epoch":1, "holder":BOX_HOLDER, "holder_box":BOX_HOLDER,
            "known":true, "read_at_ms":700, "stale":false, "status":"held_here",
            "waiting_modules":modules
        })
    };
    let reply = json!({"result":{"agents":[
        entry(&a, json!([
            {"module":"future", "since_ms":701, "reason":"future_reason"},
            {"since_ms":702, "reason":"not_installed"},
            {"module":"missing-reason", "since_ms":703},
            {"module":"bad-time", "since_ms":"704", "reason":"not_installed"},
            {"module":"bad-detail", "since_ms":705, "reason":"import_failed", "detail":{"message":"No code"}},
            {"module":"no-detail", "since_ms":706, "reason":"import_failed"},
            {"module":"with-detail", "since_ms":707, "reason":"not_installed", "detail":{"code":"checking"}}
        ])),
        entry(&b, json!([
            {"module":"browser", "since_ms":708, "reason":"import_failed", "detail":{"code":"refused", "message":"Import was refused"}}
        ]))
    ]}});
    let (entries, omitted) = read_waiting_reply(reply.to_string().as_bytes(), &[a, b]).await;
    assert!(omitted.is_empty());
    assert_eq!(entries.len(), 2);
    assert_eq!(
        json!(entries[0].waiting_modules),
        json!([
            {"module":"future", "sinceMs":701, "reason":"future_reason"},
            {"module":"no-detail", "sinceMs":706, "reason":"import_failed"},
            {"module":"with-detail", "sinceMs":707, "reason":"not_installed", "detail":{"code":"checking"}}
        ])
    );
    assert_eq!(
        json!(entries[1].waiting_modules),
        json!([
            {"module":"browser", "sinceMs":708, "reason":"import_failed", "detail":{"code":"refused", "message":"Import was refused"}}
        ])
    );
}

#[tokio::test]
async fn where_many_decodes_entorhinals_published_waiting_entries() {
    assert_eq!(
        format!("{:x}", Sha256::digest(WAITING_BATCH_BYTES)),
        "cb6598191c4de6252dbced5ff7c1ce51e9be3642b93a38d157948aca22abd992"
    );
    let cases: [BatchCase<'_>; 5] = serde_json::from_slice(WAITING_BATCH_BYTES).unwrap();
    let automations = json!({"module":"automations", "sinceMs":690, "reason":"not_installed"});
    let expected = [
        json!([automations, {"module":"browser", "sinceMs":690, "reason":"not_installed"}]),
        json!([automations, {"module":"browser", "sinceMs":690, "reason":"format_unreadable"}]),
        json!([automations, {
            "module":"browser", "sinceMs":690, "reason":"import_failed",
            "detail":{"code":"digest_unindexed", "message":"Cannot verify the carried stream"}
        }]),
        json!([automations]),
        json!([]),
    ];
    for (case, expected) in cases.into_iter().zip(expected) {
        let (entries, omitted) =
            read_waiting_reply(case.reply.get().as_bytes(), &case.request.agent_ids).await;
        assert_eq!(omitted, ["agent_0000000000000099"]);
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].entry.agent_id, "agent_0000000000000042");
        assert_eq!(json!(entries[0].waiting_modules), expected);
    }
}

#[tokio::test]
async fn backstop_snapshot_commits_once_per_claim_chunk_and_refreshes_every_head() {
    struct HeldHeads;
    #[async_trait::async_trait]
    impl SessionService for HeldHeads {
        async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
            assert_eq!(method, MANY);
            let ids = params["agentIds"].as_array().unwrap();
            assert!(ids.len() <= BATCH_SIZE);
            let agents: Vec<_> = ids.iter().map(|id| {
                json!({"agent_id": id, "epoch": 2, "holder": BOX_HOLDER, "holder_box": BOX_HOLDER,
                    "known": true, "read_at_ms": 700, "stale": false, "status": "held_here"})
            }).collect();
            Ok(serde_json::to_vec(&json!({"result":{"agents":agents}})).unwrap())
        }
    }

    for head_count in [45, BATCH_SIZE + 1] {
        let heads: Vec<_> = (0..head_count)
            .map(|n| (format!("agent_{n:016x}"), format!("session-{n}")))
            .collect();
        let roster: Vec<_> = heads
            .iter()
            .map(|(id, session)| (id.as_str(), session.as_str()))
            .collect();
        let (_root, mut follower) = follower_with_heads(&roster);
        let store = follower.store.clone();
        let claims: Vec<_> = heads
            .iter()
            .map(|(id, _)| EntorhinalResidence {
                agent_id: id.clone(),
                status: "held_here".into(),
                holder: Some(BOX_HOLDER.into()),
                holder_box: Some(BOX_HOLDER.into()),
                holder_name: None,
                epoch: 2,
                observed_at_ms: 1,
            })
            .collect();
        for claim in &claims {
            assert!(store
                .record_entorhinal_residence_with_move_state(claim, Some(false))
                .unwrap());
        }

        let writers = store.writer_access_call_count();
        let commits = store.change_feed().current_seq();
        // The residence watcher calls snapshot to refresh all heads every five minutes.
        follower.snapshot(&HeldHeads).await.unwrap();
        let expected = head_count.div_ceil(BATCH_SIZE);
        assert_eq!(store.writer_access_call_count() - writers, expected);
        assert_eq!(store.change_feed().current_seq() - commits, expected as u64);
        for claim in claims {
            let mut stored = store
                .entorhinal_residence(&claim.agent_id)
                .unwrap()
                .unwrap();
            assert!(stored.observed_at_ms > claim.observed_at_ms);
            stored.observed_at_ms = claim.observed_at_ms;
            assert_eq!(stored, claim);
        }
    }
}

#[tokio::test]
async fn source_move_sweep_waits_for_entorhinal_to_clear_moving() {
    let [hub, _] = hub_samples::cases();
    let agent = hub.agent_id();
    let (root, mut follower) = follower_with_heads(&[(agent, "local")]);
    let db = rusqlite::Connection::open(root.path().join("store.db")).unwrap();
    db.execute(
        "INSERT INTO agent_move_cut(cut_id,agent_id,refs_json,step,last_request_at_ms)
        VALUES('fixture-cut',?1,'[]','exported',1)",
        [agent],
    )
    .unwrap();
    db.execute(
        "INSERT INTO agent_move_freeze(agent_id,cut_id,inbox_cutoff,entorhinal_epoch)
        VALUES(?1,'fixture-cut',0,1)",
        [agent],
    )
    .unwrap();
    // The export recorded that this head had no live scope, so lifting the
    // freeze waits only on Entorhinal, not on a replacement scope.
    db.execute(
        "INSERT INTO agent_move_source_scope(cut_id,owner_module_id) VALUES('fixture-cut','prefrontal')",
        [],
    )
    .unwrap();

    let mut entry: Value = serde_json::from_str(&hub_samples::local_variant(&hub.entry())).unwrap();
    entry["moving"] =
        json!({"cut_id":"fixture-cut","peer":"destination","side":"source","step":"staged"});
    for in_progress in [true, false] {
        if !in_progress {
            entry.as_object_mut().unwrap().remove("moving");
        }
        let response = json!({"result":{"agents":[&entry]}});
        follower
            .snapshot(&Service(Ok(serde_json::to_vec(&response).unwrap())))
            .await
            .unwrap();
        let claim = follower.store.entorhinal_residence(agent).unwrap().unwrap();
        assert_eq!((claim.status.as_str(), claim.epoch), ("held_here", 1));
        let lifted = follower
            .store
            .sweep_abandoned_agent_moves(claim.observed_at_ms)
            .unwrap();
        if in_progress {
            assert!(
                lifted.is_empty(),
                "the source remains frozen while Entorhinal reports a move"
            );
            assert_eq!(
                follower
                    .store
                    .agent_move_cut("fixture-cut")
                    .unwrap()
                    .unwrap()
                    .step,
                "exported"
            );
        } else {
            assert_eq!(lifted, [("fixture-cut".into(), agent.into())]);
        }
    }
}

#[tokio::test]
async fn resync_records_local_claim_for_idle_head_without_a_session() {
    let [hub, _] = hub_samples::cases();
    let agent = hub.agent_id();
    let (root, mut follower) = follower_with_heads(&[]);
    rusqlite::Connection::open(root.path().join("store.db"))
        .unwrap()
        .execute(
            "INSERT INTO agent(agent_id,name,tag,role,project_id,created_at_ms,updated_at_ms)
             VALUES(?1,'Idle head','fixture','head','project',1,1)",
            [agent],
        )
        .unwrap();
    follower
        .notice(br#"{"kind":"resync"}"#, &local_hub_snapshot(&hub))
        .await
        .unwrap();
    let claim = follower.store.entorhinal_residence(agent).unwrap();
    assert_eq!(
        claim.as_ref().map(|row| row.status.as_str()),
        Some("held_here")
    );
    assert_eq!(claim.unwrap().epoch, 1);
}

#[tokio::test]
async fn failed_full_read_invalidates_cached_claim_until_resync_succeeds() {
    let [hub, _] = hub_samples::cases();
    let (root, mut follower) = follower_with_heads(&[(hub.agent_id(), "local")]);
    let good = local_hub_snapshot(&hub);
    let bad = Service(Err(ErrorBody::new("transport_failure", "offline")));
    let resync = br#"{"kind":"resync"}"#;
    let frame = handoff(hub.agent_id(), "handoff_test", 1);
    let store = follower.store.clone();
    let receive = || receive_handoff(&store, &frame);
    assert_eq!(receive(), Receive::Delay);
    follower.notice(resync, &good).await.unwrap();
    assert!(follower.notice(resync, &bad).await.is_err());
    assert!(store
        .entorhinal_residence(&frame.agent_id)
        .unwrap()
        .is_some());
    assert_eq!(receive(), Receive::Delay);
    follower.notice(resync, &good).await.unwrap();
    assert_eq!(receive(), Receive::Ack);
    let db = rusqlite::Connection::open(root.path().join("store.db")).unwrap();
    assert_eq!(
        db.query_row("SELECT delivery_id FROM fed_handoff_received", [], |row| {
            row.get::<_, String>(0)
        })
        .unwrap(),
        frame.delivery_id
    );
}

fn handoff(agent: &str, delivery_id: &str, epoch: i64) -> Frame {
    Frame {
        v: 1,
        delivery_id: delivery_id.into(),
        agent_id: agent.into(),
        gen: epoch,
        family: Family::Wake,
        sender: None,
        peer_messages: None,
        supervisor_ask: None,
        chat_message: None,
        item: PortableItem {
            kind: "worker_completion".into(),
            attention: Attention::Wake,
            title: None,
            text: "Finished".into(),
            created_at_ms: 1,
        },
    }
}

fn receive_handoff(store: &AlfonsoCoreStore, frame: &Frame) -> Receive {
    store
        .fed_receive(
            "box_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            frame,
            1,
        )
        .unwrap()
}

#[tokio::test]
async fn omitted_location_revokes_only_that_agents_handoff_admission() {
    let [hub, legacy] = hub_samples::cases();
    let batch = [hub.agent_id().to_owned(), legacy.agent_id().to_owned()];
    let (_root, mut follower) =
        follower_with_heads(&[(hub.agent_id(), "hub"), (legacy.agent_id(), "legacy")]);
    let complete = Service(Ok(format!(
        r#"{{"result":{{"agents":[{},{}]}}}}"#,
        hub_samples::local_variant(&hub.entry()),
        legacy.entry()
    )
    .into_bytes()));
    follower.snapshot(&complete).await.unwrap();
    let stored = follower.store.entorhinal_residence(hub.agent_id()).unwrap();
    assert_eq!(stored.unwrap().status, "held_here");

    let mut other: Value = serde_json::from_str(&legacy.entry()).unwrap();
    other["status"] = json!("held_here");
    other["holder_box"] = json!(BOX_HOLDER);
    let omitted = Service(Ok(serde_json::to_vec(
        &json!({"result":{"agents":[other]}}),
    )
    .unwrap()));
    follower.snapshot(&omitted).await.unwrap();
    assert_eq!(
        receive_handoff(&follower.store, &handoff(hub.agent_id(), "omitted", 1)),
        Receive::Delay,
        "a completed snapshot must not admit a hand-off to an omitted holder"
    );
    assert_eq!(
        receive_handoff(&follower.store, &handoff(legacy.agent_id(), "present", 5)),
        Receive::Ack,
        "omission must not make the entire snapshot stale"
    );
    assert_eq!(
        follower.store.entorhinal_residence(hub.agent_id()).unwrap(),
        None
    );
    let readings = room_wake_readings(&follower.store, &omitted, &batch)
        .await
        .unwrap();
    assert_eq!(
        readings[0].1,
        HubWakeResidence::Unknown,
        "room wakes must wait for a fresh observation, not the cached holder"
    );
    assert_eq!(
        readings[1].1,
        HubWakeResidence::Held {
            holder_box: BOX_HOLDER.into(),
            generation: 5
        },
        "an omitted agent doesn't block a fresh reading for another member"
    );
    assert_eq!(
        room_wake_readings(&follower.store, &complete, &batch)
            .await
            .unwrap()[0]
            .1,
        HubWakeResidence::Held {
            holder_box: BOX_HOLDER.into(),
            generation: 1
        }
    );
}

struct RefusedAgent<'a> {
    id: &'a str,
    detail: Option<Value>,
    other: Service,
}

#[async_trait::async_trait]
impl SessionService for RefusedAgent<'_> {
    async fn call(&self, method: &str, params: Value) -> Result<Vec<u8>, ErrorBody> {
        assert_eq!(method, MANY);
        if params["agentIds"]
            .as_array()
            .unwrap()
            .iter()
            .any(|id| id == self.id)
        {
            let mut refusal = json!({"code":"gone","message":"gone"});
            if let Some(detail) = &self.detail {
                refusal["detail"] = detail.clone();
            }
            Ok(serde_json::to_vec(&refusal).unwrap())
        } else {
            self.other.call(method, params).await
        }
    }
}

#[tokio::test]
async fn full_read_clears_the_gone_agents_claim_and_keeps_other_locations() {
    let [hub, legacy] = hub_samples::cases();
    let (_root, mut follower) =
        follower_with_heads(&[(hub.agent_id(), "hub"), (legacy.agent_id(), "legacy")]);
    follower.snapshot(&local_hub_snapshot(&hub)).await.unwrap();
    assert!(follower
        .store
        .entorhinal_residence(hub.agent_id())
        .unwrap()
        .is_some());

    let other = Service(Ok(format!(
        r#"{{"result":{{"agents":[{}]}}}}"#,
        legacy.entry()
    )
    .into_bytes()));
    let service = RefusedAgent {
        id: hub.agent_id(),
        detail: Some(json!({"reason":"deleted"})),
        other,
    };
    follower
        .snapshot(&service)
        .await
        .expect("isolating a gone agent completes the full read");
    assert!(follower
        .store
        .entorhinal_residence(hub.agent_id())
        .unwrap()
        .is_none());
    assert_eq!(
        follower
            .store
            .entorhinal_residence(legacy.agent_id())
            .unwrap()
            .unwrap()
            .epoch,
        5
    );
}

#[tokio::test]
async fn non_deleted_gone_keeps_the_claim_and_leaves_residence_incomplete() {
    let [hub, legacy] = hub_samples::cases();
    let (_root, mut follower) =
        follower_with_heads(&[(hub.agent_id(), "hub"), (legacy.agent_id(), "legacy")]);
    follower.snapshot(&local_hub_snapshot(&hub)).await.unwrap();
    let stored = follower.store.entorhinal_residence(hub.agent_id()).unwrap();
    assert_eq!(stored.as_ref().unwrap().status, "held_here");
    for detail in [None, Some(json!({"reason":"merged"}))] {
        let other = Service(Ok(format!(
            r#"{{"result":{{"agents":[{}]}}}}"#,
            hub_samples::local_variant(&legacy.entry()),
        )
        .into_bytes()));
        let service = RefusedAgent {
            id: hub.agent_id(),
            detail,
            other,
        };
        assert!(
            follower.snapshot(&service).await.is_err(),
            "refusal without a deletion does not complete the snapshot"
        );
        assert_eq!(
            follower.store.entorhinal_residence(hub.agent_id()).unwrap(),
            stored
        );
        assert_eq!(
            receive_handoff(&follower.store, &handoff(legacy.agent_id(), "partial", 5)),
            Receive::Delay,
            "even a returned holder cannot admit hand-offs while the snapshot is incomplete"
        );
        let readings = room_wake_readings(
            &follower.store,
            &service,
            &[hub.agent_id().into(), legacy.agent_id().into()],
        )
        .await
        .unwrap();
        assert_eq!(readings[0].1, HubWakeResidence::Unknown);
    }
}

async fn check_hub_residence_verdicts(via_watch: bool) {
    use hub_samples::{cases, local_variant};

    let [hub, legacy] = cases();
    let (_root, mut follower) =
        follower_with_heads(&[(hub.agent_id(), "hub"), (legacy.agent_id(), "legacy")]);
    let remote_hub_entry = hub.entry();
    let local_hub_entry = local_variant(&remote_hub_entry);
    let legacy_entry = legacy.entry();

    for (entry, status, remote) in [
        (&remote_hub_entry, "held_elsewhere", true),
        (&local_hub_entry, "held_here", false),
    ] {
        let claims = format!("[{entry},{legacy_entry}]");
        let reply = format!(r#"{{"result":{{"agents":{claims}}}}}"#);
        if via_watch {
            let notice = format!(r#"{{"kind":"changes","where":{claims}}}"#);
            follower
                .notice(notice.as_bytes(), &Service(Ok(reply.into_bytes())))
                .await
                .unwrap();
        } else {
            follower
                .snapshot(&Service(Ok(reply.into_bytes())))
                .await
                .unwrap();
        }

        for (agent, holder, epoch, status, remote) in [
            (hub.agent_id(), BOX_HOLDER, 1, status, remote),
            (legacy.agent_id(), LEGACY_HOLDER, 5, "held_elsewhere", true),
        ] {
            let claim = follower.store.entorhinal_residence(agent).unwrap().unwrap();
            assert_eq!(claim.status, status, "{agent}");
            assert_eq!(claim.holder.as_deref(), Some(holder), "{agent}");
            assert_eq!(claim.epoch, epoch, "{agent}");
            assert_eq!(
                follower.store.entorhinal_held_elsewhere(agent).unwrap(),
                remote,
                "{agent}"
            );
        }
    }
}

#[tokio::test]
async fn where_many_accepts_hub_and_pre_switch_holders_and_follows_status() {
    check_hub_residence_verdicts(false).await;
}

#[tokio::test]
async fn where_watch_accepts_hub_and_pre_switch_holders_and_follows_status() {
    check_hub_residence_verdicts(true).await;
}

#[tokio::test]
async fn where_watch_rereads_remote_room_member_with_no_local_head() {
    let [hub, _] = hub_samples::cases();
    let agent = hub.agent_id();
    let (root, mut follower) = follower_with_heads(&[]);
    let db = rusqlite::Connection::open(root.path().join("store.db")).unwrap();
    db.execute_batch(
        "INSERT INTO rooms(room_id,mode,title,created_by_harness,created_by_session_id,
        state,min_quorum,start_deadline_at,entry_grace_ms,stage_timeout_ms,adjourn_deadline_ms,
        max_meeting_lifetime_ms,start_policy,created_at,updated_at,state_changed_at,hub_mode)
        VALUES('shared','channel','Shared','pi','author','active',1,0,0,0,0,0,'auto',1,1,1,'hub');",
    )
    .unwrap();
    db.execute("INSERT INTO room_members(room_id,member_key,harness,session_id,role,rsvp,created_at,updated_at,agent_id)
        VALUES ('shared',?1,'pi','remote','member','pending',1,1,?2)",
        rusqlite::params![prefrontal_core::rooms::framed_room_effect_id("agent", &[agent]), agent],
    ).unwrap();
    let old: Value = serde_json::from_str(&hub.entry()).unwrap();
    let mut fresh = old.clone();
    fresh["epoch"] = json!(9);
    let notice = json!({"kind":"changes","where":[old]});
    let reply = json!({"result":{"agents":[fresh]}});
    follower
        .notice(
            &serde_json::to_vec(&notice).unwrap(),
            &Service(Ok(serde_json::to_vec(&reply).unwrap())),
        )
        .await
        .unwrap();
    let claim = follower.store.entorhinal_residence(agent).unwrap().unwrap();
    assert_eq!(claim.epoch, 9, "the watch payload is not the fresh reading");
    assert_eq!(claim.holder_box.as_deref(), Some(BOX_HOLDER));
}

#[tokio::test]
async fn entorhinal_batch_stores_optional_holder_box_separately_from_author() {
    let [hub, legacy] = hub_samples::cases();
    let (_root, mut follower) =
        follower_with_heads(&[(hub.agent_id(), "hub"), (legacy.agent_id(), "legacy")]);
    let mut hub_entry: Value = serde_json::from_str(&hub.entry()).unwrap();
    let legacy_entry: Value = serde_json::from_str(&legacy.entry()).unwrap();
    // Distinguish the fields so swapping them in the reader cannot pass.
    hub_entry["holder"] = json!(LEGACY_HOLDER);
    let reply = json!({"result":{"agents":[hub_entry, legacy_entry]}});
    follower
        .snapshot(&Service(Ok(serde_json::to_vec(&reply).unwrap())))
        .await
        .unwrap();
    let remote = follower
        .store
        .entorhinal_residence(hub.agent_id())
        .unwrap()
        .unwrap();
    assert_eq!(remote.holder.as_deref(), Some(LEGACY_HOLDER));
    assert_eq!(remote.holder_box.as_deref(), Some(BOX_HOLDER));
    let legacy_claim = follower
        .store
        .entorhinal_residence(legacy.agent_id())
        .unwrap()
        .unwrap();
    assert_eq!(legacy_claim.holder_box, None);
}

#[tokio::test]
async fn entorhinal_pinned_batch_and_stream_samples_decode_and_apply() {
    for (bytes, hash) in [
        (
            HUB_BATCH_BYTES,
            "18bff155968f2841db33c54e82f158b4f7761285fad14faec48bc2900aeceefb",
        ),
        (
            RESYNC_BYTES,
            "11d3cdfe1a89a057b01c9ad6e09fa4d95e21c9a757099fae846be957195663fb",
        ),
    ] {
        assert_eq!(format!("{:x}", Sha256::digest(bytes)), hash);
    }
    let [batch]: [BatchCase<'_>; 1] = serde_json::from_slice(HUB_BATCH_BYTES).unwrap();
    let [hub, legacy] = hub_samples::cases();
    assert_eq!(batch.request.agent_ids, [hub.agent_id(), legacy.agent_id()]);
    let (_root, mut follower) =
        follower_with_heads(&[(hub.agent_id(), "hub"), (legacy.agent_id(), "legacy")]);
    let service = Service(Ok(batch.reply.get().as_bytes().to_vec()));
    follower.snapshot(&service).await.unwrap();
    assert!(follower
        .store
        .entorhinal_held_elsewhere(hub.agent_id())
        .unwrap());
    let records: Value = serde_json::from_slice(RESYNC_BYTES).unwrap();
    let frame = &records[0]["frames"][0];
    assert_eq!(frame["type"], "StreamData");
    follower
        .notice(
            &serde_json::to_vec(&frame["body"]).unwrap(),
            &local_hub_snapshot(&hub),
        )
        .await
        .unwrap();
    let claim = follower
        .store
        .entorhinal_residence(hub.agent_id())
        .unwrap()
        .unwrap();
    assert_eq!(claim.status, "held_here");
    assert_eq!(claim.epoch, 1);
}

#[tokio::test]
async fn entorhinal_unreadable_and_unknown_observations_preserve_remote_hold() {
    let [hub, _] = hub_samples::cases();
    let agent = hub.agent_id();
    let (_root, mut follower) = follower_with_heads(&[(agent, "hub")]);
    let mut entry: Value = serde_json::from_str(&hub.entry()).unwrap();
    let reply = json!({"result":{"agents":[entry]}});
    follower
        .snapshot(&Service(Ok(serde_json::to_vec(&reply).unwrap())))
        .await
        .unwrap();
    let before = follower.store.entorhinal_residence(agent).unwrap();
    assert_eq!(before.as_ref().unwrap().status, "held_elsewhere");
    for response in [
        Err(ErrorBody::new("transport_failure", "offline")),
        Ok(b"not json".to_vec()),
        Ok(br#"{"error":{"code":"unavailable","message":"offline"}}"#.to_vec()),
    ] {
        let _ = follower.snapshot(&Service(response)).await;
        assert_eq!(follower.store.entorhinal_residence(agent).unwrap(), before);
    }
    entry["status"] = "future_status".into();
    entry["epoch"] = 9.into();
    for _ in 0..2 {
        follower
            .apply(vec![serde_json::from_value(entry.clone()).unwrap()])
            .unwrap();
    }
    assert_eq!(follower.warned.len(), 1);
    assert_eq!(follower.store.entorhinal_residence(agent).unwrap(), before);
    entry["status"] = "unclaimed".into();
    entry["epoch"] = 0.into();
    entry["holder"] = Value::Null;
    entry["holder_box"] = Value::Null;
    for _ in 0..2 {
        follower
            .apply(vec![serde_json::from_value(entry.clone()).unwrap()])
            .unwrap();
    }
    assert_eq!(follower.warned.len(), 2);
    assert_eq!(follower.store.entorhinal_residence(agent).unwrap(), before);
    entry["status"] = "held_here".into();
    entry["epoch"] = 2.into();
    entry["holder"] = BOX_HOLDER.into();
    entry["holder_box"] = BOX_HOLDER.into();
    follower
        .apply(vec![serde_json::from_value(entry).unwrap()])
        .unwrap();
    assert!(!follower.store.entorhinal_held_elsewhere(agent).unwrap());
}
