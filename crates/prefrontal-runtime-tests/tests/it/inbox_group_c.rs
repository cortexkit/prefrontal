//! Preserve the peer readiness rules and rendered text across inbox delivery.
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core_module::inbox::{
    family_a::CoreTemplates,
    family_c,
    render::{RenderMode, TemplateCatalog},
    scheduler::*,
};
use prefrontal_core_store::{
    dev_descriptor, inbox::*, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::Connection;
use serde_json::json;
use std::sync::Arc;

struct Fixture {
    _dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    conn: Connection,
}
impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("inbox-group-c");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "inbox-group-c",
                dir.join("store.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        store
            .register_inbox_test_head("head", "pi", "session")
            .unwrap();
        let conn = Connection::open(dir.join("store.sqlite")).unwrap();
        prefrontal_core_store::bus_peer::register_functions(&conn).unwrap();
        Self {
            _dir: dir,
            store,
            conn,
        }
    }
    fn queue(&self, id: &str, urgency: &str, body: &str) -> InboxItem {
        let envelope = json!({"kind":"peer_message","from_agent":"SENDER","from_session_id":"sender-session","from_harness":"opencode","content":body});
        self.store
            .queue_agent_delivery(
                "head",
                Some(id),
                &"a".repeat(64),
                envelope.to_string().as_bytes(),
                urgency,
                None,
                None,
                None,
                false,
            )
            .unwrap();
        self.items()
            .into_iter()
            .find(|item| {
                item.source["message_ids"]
                    .as_array()
                    .unwrap()
                    .contains(&json!(id))
            })
            .unwrap()
    }
    fn items(&self) -> Vec<InboxItem> {
        self.conn
            .prepare(
                "SELECT item_id FROM inbox_item WHERE family='peer_message' ORDER BY insert_seq",
            )
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|id| self.store.inbox_get(&id.unwrap()).unwrap().unwrap())
            .collect()
    }
    fn claim(&self, item: &InboxItem) -> ClaimedInbox {
        match self
            .store
            .inbox_claim(&InboxClaim {
                target: item.target.clone(),
                candidate_ids: vec![item.item_id.clone()],
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: ActivityObservation {
                    boot_id: "boot".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: item.created_at_ms + 1,
            })
            .unwrap()
        {
            ClaimReply::Claimed(c) => c,
            other => panic!("{other:?}"),
        }
    }
    fn sending(&self, item: &InboxItem) -> String {
        let claim = self.claim(item);
        assert_eq!(
            self.store
                .inbox_commit_bytes(&BytesCommit {
                    attempt_id: claim.attempt.attempt_id.clone(),
                    members: vec![RenderedMember {
                        item_id: item.item_id.clone(),
                        kept: true,
                        render_failed: false,
                        counted_only: false
                    }],
                    bytes: b"frozen bytes".to_vec(),
                    bytes_hash: "hash".into(),
                    wire_request: json!({}),
                    named_unconfirmed: vec![],
                    ride_only_ids: vec![],
                    now_ms: item.created_at_ms + 2
                })
                .unwrap(),
            BytesReply::Ready
        );
        assert!(self
            .store
            .inbox_mark_sending(&claim.attempt.attempt_id, item.created_at_ms + 3)
            .unwrap());
        claim.attempt.attempt_id
    }
}

#[test]
fn pre_move_readiness_literals_preserve_quiet_and_the_hard_bound() {
    // These values are intentionally literals, not imports from the producer.
    assert!(!family_c::peer_ready("low", 0, None, 3_599_999));
    assert!(family_c::peer_ready("low", 0, None, 3_600_000));
    assert!(!family_c::peer_ready("low", 0, Some(10), 60_009));
    assert!(family_c::peer_ready("low", 0, Some(10), 60_010));
    for urgency in ["medium", "high"] {
        assert!(family_c::peer_ready(urgency, 0, None, 1));
    }
    let f = Fixture::new();
    let item = f.queue("low", "low", "quiet please");
    assert_eq!(item.notice.deliver_after_ms, None);
    let tracker =
        Arc::new(prefrontal_core_module::session_activity::SessionActivityTracker::default());
    let rules = family_c::PeerReadiness::new(Arc::clone(&f.store), tracker);
    assert_eq!(
        rules.readiness(&item, item.created_at_ms + 3_599_999),
        Readiness::NotReadyUntil(item.created_at_ms + 3_600_000)
    );
    assert_eq!(
        rules.readiness(&item, item.created_at_ms + 3_600_000),
        Readiness::Ready
    );
}

#[test]
fn pre_move_busy_and_idle_goldens_for_each_urgency_are_literals() {
    // These expected strings do not read the manifest or the legacy renderer.
    let catalog = CoreTemplates::without_store();
    for urgency in ["low", "medium", "high"] {
        let slots=json!({"messages":[{"sender":"SENDER","pmid":"pm_gold","body":"first line\nsecond line","urgency":urgency,"one_way":false}]}).as_object().unwrap().clone();
        let id = format!("peer_message.{urgency}.v1");
        let idle = if urgency == "high" {
            "## Peer messages\nSENDER (pm_gold, urgent): first line\n  second line\nReply: peer_send(reply_to_pmid=<id>, message=\"…\").\n"
        } else {
            "## Peer messages\nSENDER (pm_gold): first line\n  second line\nReply: peer_send(reply_to_pmid=<id>, message=\"…\").\n"
        };
        let busy = if urgency == "high" {
            idle
        } else {
            "## Peer messages\nSENDER (pm_gold): first line second line\nReply: peer_send(reply_to_pmid=<id>, message=\"…\").\n"
        };
        assert_eq!(
            catalog.render(&id, &slots, RenderMode::Idle).as_deref(),
            Some(idle)
        );
        assert_eq!(
            catalog.render(&id, &slots, RenderMode::Busy).as_deref(),
            Some(busy)
        );
    }
}

#[test]
fn acceptance_and_bus_replay_make_one_item_and_no_legacy_peer_fire() {
    let f = Fixture::new();
    let item = f.queue("atomic", "high", "hello");
    f.queue("atomic", "high", "hello");
    f.store.bus_produce_peer("head", "atomic").unwrap();
    f.store.bus_produce_peer("head", "atomic").unwrap();
    assert_eq!(f.items().len(), 1);
    assert_eq!(f.items()[0].item_id, item.item_id);
    assert!(f
        .store
        .list_wake_fires_for_test("head", None)
        .unwrap()
        .is_empty());
    assert_eq!(item.principal, "external-peer");
}

#[test]
fn late_and_repeated_landing_settles_the_mirror_once_without_a_bounce() {
    let f = Fixture::new();
    let item = f.queue("late", "high", "full body");
    let attempt = f.sending(&item);
    f.store
        .inbox_receipt(&attempt, &ReceiptOutcome::Unknown, item.created_at_ms + 4)
        .unwrap();
    assert!(f
        .store
        .expire_agent_deliveries(item.created_at_ms + PEER_TTL_MS + 1)
        .unwrap()
        .is_empty());
    for now in [
        item.created_at_ms + PEER_TTL_MS + 2,
        item.created_at_ms + PEER_TTL_MS + 3,
    ] {
        f.store
            .inbox_receipt(&attempt, &ReceiptOutcome::Landed, now)
            .unwrap();
    }
    assert_eq!(
        f.store
            .get_agent_delivery("head", "late")
            .unwrap()
            .unwrap()
            .state,
        "accepted_delivered"
    );
    assert_eq!(f.items()[0].state, ItemState::Landed);
    assert_eq!(f.conn.query_row::<i64,_,_>("SELECT count(*) FROM peer_messages WHERE id='late' AND delivered_at IS NOT NULL AND read_at IS NOT NULL",[],|r|r.get(0)).unwrap(),1);
    assert!(f
        .store
        .expire_agent_deliveries(item.created_at_ms + PEER_TTL_MS + 4)
        .unwrap()
        .is_empty());
}

#[test]
fn an_accepted_peer_delivery_missing_its_item_is_recovered_once() {
    let f = Fixture::new();
    f.queue("repair", "high", "accepted before item recovery");
    f.conn.execute("DELETE FROM inbox_receipt", []).unwrap();
    f.conn.execute("DELETE FROM inbox_item", []).unwrap();
    assert_eq!(f.store.inbox_adopt_group_c(1_000_001).unwrap().adopted, 1);
    assert_eq!(f.store.inbox_adopt_group_c(1_000_002).unwrap().adopted, 0);
    assert_eq!(f.items().len(), 1);
    assert_eq!(f.items()[0].state, ItemState::Pending);
}

#[test]
fn direct_recovery_skips_a_peer_message_already_delivered_by_its_wake_fire() {
    let f = Fixture::new();
    f.conn
        .execute_batch(
            "INSERT INTO peer_messages(id,from_name,to_name,body,created_at,recipient_agent_id)
         VALUES ('fired','Sender','Head','old notice',1,'head'),
                ('unfiled','Sender','Head','new notice',2,'head');
         INSERT INTO wake_fire(fire_id,agent_id,source_kind,input_key,user_prose,machine_value_json,
              delivery_action,due_at,created_at,delivered_at,acked_at,effect_id,payload_hash)
         VALUES ('wf_0000000000000001','head','peer_message','fired','','{}','wake',1,1,2,2,
                 'old-peer-send',lower(hex(zeroblob(32))));",
        )
        .unwrap();
    assert_eq!(f.store.inbox_adopt_group_c(1_000_003).unwrap().adopted, 1);
    assert_eq!(f.items()[0].source["message_ids"], json!(["unfiled"]));
}

#[test]
fn peer_currentness_is_rechecked_at_bytes_commit() {
    let f = Fixture::new();
    let item = f.queue("obsolete", "high", "hello");
    let claim = f.claim(&item);
    f.conn
        .execute(
            "UPDATE peer_messages SET discarded_at=?1 WHERE id='obsolete'",
            [item.created_at_ms + 1],
        )
        .unwrap();
    let reply = f
        .store
        .inbox_commit_bytes(&BytesCommit {
            attempt_id: claim.attempt.attempt_id.clone(),
            members: vec![RenderedMember {
                item_id: item.item_id.clone(),
                kept: true,
                render_failed: false,
                counted_only: false,
            }],
            bytes: b"must not send".to_vec(),
            bytes_hash: "hash".into(),
            wire_request: json!({}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: item.created_at_ms + 2,
        })
        .unwrap();
    assert!(matches!(
        reply,
        BytesReply::MembershipChanged(_) | BytesReply::Abandoned
    ));
    assert!(!f
        .store
        .inbox_mark_sending(&claim.attempt.attempt_id, item.created_at_ms + 3)
        .unwrap());
    assert_eq!(f.items()[0].retired_reason.as_deref(), Some("obsolete"));
}

struct Busy;
impl InboxObserver for Busy {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        Some(TargetActivity {
            idle: false,
            boot_id: "boot".into(),
            sequence: 1,
            capabilities: json!({}),
        })
    }
}
struct ClaimOnly;
impl InboxAdapter for ClaimOnly {
    fn wire_request(&self, _: &InboxAttempt, _: &[u8]) -> serde_json::Value {
        panic!("claim must not render")
    }
    fn send(&self, _: &InboxAttempt) {
        panic!("claim must not send")
    }
}
#[test]
fn a_policy_unready_peer_cannot_ride_an_unrelated_wake_or_user_input() {
    for user_input in [false, true] {
        let f = Fixture::new();
        let low = f.queue("low", "low", "wait for quiet");
        let high = f.queue("anchor", "high", "deliver now");
        let rules = family_c::PeerReadiness::new(Arc::clone(&f.store), Arc::default());
        let scheduler = InboxScheduler::new(
            Arc::clone(&f.store),
            Arc::new(Busy),
            Arc::new(CoreTemplates::without_store()),
            Arc::new(rules),
        )
        .with_adapter(TargetKind::Head, "pi", Arc::new(ClaimOnly));
        let delivery = scheduler
            .claim_target(&low.target, user_input, high.created_at_ms + 1)
            .unwrap()
            .unwrap();
        assert_eq!(delivery.claimed.items.len(), 1);
        assert_eq!(delivery.claimed.items[0].item_id, high.item_id);
        assert_eq!(
            f.store.inbox_get(&low.item_id).unwrap().unwrap().state,
            ItemState::Pending
        );
    }
}

#[test]
fn a_large_peer_unit_is_bounded_but_its_original_body_stays_pull_readable() {
    let f = Fixture::new();
    let body = "full source line\n".repeat(2_000);
    let item = f.queue("large", "high", &body);
    cortexkit_role_agent_inbox::post::check_notice_len(&item.notice).unwrap();
    let view = prefrontal_core_module::inbox::family_b::read_view(&item);
    let cortexkit_role_agent_inbox::post::Content::Text(text) = &view.notice.content else {
        panic!("full peer source is text")
    };
    assert!(text.text.contains(&body));
    let attempt = f.sending(&item);
    f.store
        .inbox_receipt(&attempt, &ReceiptOutcome::Landed, item.created_at_ms + 4)
        .unwrap();
    assert_eq!(
        f.conn
            .query_row::<Option<i64>, _, _>(
                "SELECT read_at FROM peer_messages WHERE id='large'",
                [],
                |r| r.get(0)
            )
            .unwrap(),
        None,
        "an excerpt receipt never marks the full source read"
    );
}

#[tokio::test]
async fn peer_admission_uses_opencode_pi_and_broca_receipts() {
    super::inbox_head::deliver_group_c_peer_on_both_heads().await;
    super::inbox_broca::deliver_group_c_peer_to_a_broca_worker().await;
}

/// Claim `fire` into legacy effect `effect` the way the legacy wake path did:
/// `claim_wake_delivery` stamps the fire delivered and acked together and
/// records the effect as `sent_pending`.
fn plan(conn: &Connection, sql: &str) -> Vec<String> {
    let mut statement = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
    let nulls = vec![rusqlite::types::Null; statement.parameter_count()];
    statement
        .query_map(rusqlite::params_from_iter(nulls), |row| {
            row.get::<_, String>(3)
        })
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap()
}

#[test]
fn peer_lookup_and_adoption_queries_use_indexes() {
    let f = Fixture::new();
    for (name, sql, indexes) in [
        ("existing", PEER_EXISTING_SQL, &["inbox_peer_message"][..]),
        (
            "direct",
            PEER_DIRECT_SQL,
            &["peer_messages_undelivered"][..],
        ),
        // The count-specific index also bounds adoption to queued, unbounced rows.
        (
            "queued",
            PEER_QUEUED_SQL,
            &[
                "idx_agent_delivery_recovery",
                "agent_delivery_queued_unbounced_agent_idx",
            ][..],
        ),
    ] {
        let lines = plan(&f.conn, sql);
        eprintln!("plan {name}: {lines:?}");
        assert!(
            lines
                .iter()
                .any(|line| indexes.iter().any(|index| line.contains(*index))),
            "{name} must use one of {indexes:?}: {lines:?}"
        );
        for line in &lines {
            // A scan is acceptable only over a partial index that holds just
            // the open work, never over a table or a whole-history index.
            assert!(
                !line.starts_with("SCAN")
                    || [
                        "peer_messages_undelivered",
                        "idx_agent_delivery_recovery",
                        "agent_delivery_queued_unbounced_agent_idx"
                    ]
                    .iter()
                    .any(|partial| line.ends_with(&format!("USING INDEX {partial}"))),
                "{name} scans more than the open work: {lines:?}"
            );
            assert!(
                !line.contains("VIRTUAL TABLE"),
                "{name} expands JSON per row: {lines:?}"
            );
        }
    }
    let existing = plan(&f.conn, PEER_EXISTING_SQL);
    assert!(
        existing.iter().all(|line| line.starts_with("SEARCH")),
        "the hot-path lookup is a seek: {existing:?}"
    );
}

#[test]
fn agent_deliver_peer_waits_without_bouncing_during_person_sleep() {
    use prefrontal_core_module::agent_registry_ops::{
        dispatch_with_authorities, AuthorityAgreement, AuthorityAgreementState,
        DisabledWorkspaceAuthority,
    };
    struct Activated;
    impl AuthorityAgreement for Activated {
        fn evaluate(&self) -> AuthorityAgreementState {
            AuthorityAgreementState::RegistryActive
        }
    }
    let f = Fixture::new();
    f.conn
        .execute(
            "INSERT INTO agent_registry_activation_marker(marker_id,activated_at_ms) VALUES(1,1)",
            [],
        )
        .unwrap();
    let key = DndLayerKey::MoveHold("head".into());
    f.store
        .inbox_dnd_set_for(&key, None, 100, MoveHoldOwner::Person)
        .unwrap()
        .unwrap();
    let reply = dispatch_with_authorities(
        "agent.deliver",
        json!({"agent_id":"head","delivery_id":"held-peer","urgency":"high",
            "body":{"kind":"peer_message","from_agent":"SENDER","from_session_id":"sender-session",
            "from_harness":"opencode","content":"wait for wake"}}),
        &f.store,
        &DisabledWorkspaceAuthority,
        &Activated,
    )
    .unwrap();
    assert_eq!(reply["disposition"], "queued");
    let item = f.items().pop().unwrap();
    let delivery = f
        .store
        .get_agent_delivery("head", "held-peer")
        .unwrap()
        .unwrap();
    let expires = delivery.expires_at_ms.unwrap();
    let wake = expires + 60_000;
    assert!(f
        .store
        .expire_agent_deliveries(wake - 1)
        .unwrap()
        .is_empty());
    let mut claim = InboxClaim {
        target: item.target.clone(),
        candidate_ids: vec![item.item_id.clone()],
        trigger: ClaimTrigger::Wake,
        expected_residence_epoch: 1,
        observation: ActivityObservation {
            boot_id: "boot".into(),
            sequence: 1,
            idle: true,
            capabilities: json!({}),
        },
        ride_only_ids: vec![],
        now_ms: wake - 1,
    };
    assert!(matches!(
        f.store.inbox_claim(&claim).unwrap(),
        ClaimReply::NothingClaimable
    ));
    assert!(
        f.store
            .inbox_dnd_clear_for(&key, wake, MoveHoldOwner::Person)
            .unwrap()
            .cleared
    );
    let delivery = f
        .store
        .get_agent_delivery("head", "held-peer")
        .unwrap()
        .unwrap();
    assert_eq!(delivery.expires_at_ms, Some(wake + PEER_TTL_MS));
    assert!(delivery.bounced_at_ms.is_none());
    let release = f.store.inbox_open_releases().unwrap().pop();
    if let Some(release) = release {
        assert_eq!(release.members, [item.item_id]);
        assert!(matches!(
            f.store
                .inbox_release_claim(&ReleaseClaim {
                    release_id: release.release_id,
                    expected_residence_epoch: 1,
                    observation: claim.observation,
                    now_ms: wake,
                })
                .unwrap(),
            ReleaseClaimReply::Claimed(_)
        ));
    } else {
        claim.now_ms = wake;
        assert!(matches!(
            f.store.inbox_claim(&claim).unwrap(),
            ClaimReply::Claimed(_)
        ));
    }
}

#[test]
fn a_prepared_generic_delivery_is_admitted_only_after_acceptance() {
    let f = Fixture::new();
    let bytes = br#"{"value":1}"#;
    let hash = "a".repeat(64);
    f.store
        .seed_prepared_delivery_for_test("head", "prepared", &hash, bytes)
        .unwrap();
    f.store.bus_produce_peer("head", "prepared").unwrap();
    assert!(f.items().is_empty());
    f.store
        .queue_agent_delivery(
            "head",
            Some("prepared"),
            &hash,
            bytes,
            "normal",
            None,
            None,
            None,
            false,
        )
        .unwrap();
    for _ in 0..2 {
        f.store.bus_produce_peer("head", "prepared").unwrap();
    }
    let items = f.items();
    assert_eq!(items.len(), 1);
    let cortexkit_role_agent_inbox::post::Content::Template(content) = &items[0].notice.content
    else {
        panic!("peer template")
    };
    assert_eq!(
        content.template.slots["messages"][0]["body"],
        "{\"value\":1}"
    );
    assert!(f.store.list_pending_wake_fires("head").unwrap().is_empty());
}
