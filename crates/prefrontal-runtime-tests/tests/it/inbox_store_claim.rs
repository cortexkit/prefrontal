use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
};
use prefrontal_core_store::{
    inbox::*, open_migrated_for_tests, production_descriptor, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};

struct Fixture {
    store: AlfonsoCoreStore,
    conn: Connection,
    dir: ScratchDir,
}
impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("inbox-store-claim");
        let path = dir.join("store.sqlite");
        let store =
            open_migrated_for_tests(&production_descriptor(path.to_string_lossy())).unwrap();
        let conn = Connection::open(path).unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        conn.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('test-machine','local','local')", []).unwrap();
        conn.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
            VALUES('head-a','Head','fixture','head','project-fixture','test-machine','pi','{\"connection_epoch\":1,\"generation\":1,\"project_root\":\"/tmp/fixture\",\"registration_id\":\"runner:thalamus-harness:session-a\",\"route\":\"runner\",\"session\":\"session-a\",\"v\":1}',1,'live',1,1)", []).unwrap();
        Self { store, conn, dir }
    }
    fn post(&self, key: &str, attention: Attention) -> String {
        self.post_source(key, attention, json!({}), false, None, None)
    }
    fn post_source(
        &self,
        key: &str,
        attention: Attention,
        source: Value,
        exempt: bool,
        due: Option<i64>,
        expiry: Option<i64>,
    ) -> String {
        let mut notice = Notice::new(key, Content::text(key), attention);
        notice.deliver_after_ms = due.map(|v| v as u64);
        notice.expires_at_ms = expiry.map(|v| v as u64);
        self.store
            .inbox_insert(
                &InboxContext::core("test", Attention::Wake).with_source(source, exempt),
                &head(),
                &notice,
                &[],
                1,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    }
    fn request(&self, ids: &[String], now: i64) -> InboxClaim {
        InboxClaim {
            target: head(),
            candidate_ids: ids.to_vec(),
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: 1,
            observation: ActivityObservation {
                boot_id: "boot-a".into(),
                sequence: 1,
                idle: true,
                capabilities: json!({}),
            },
            ride_only_ids: vec![],
            now_ms: now,
        }
    }
    fn claim(&self, ids: &[String], now: i64) -> ClaimedInbox {
        match self.store.inbox_claim(&self.request(ids, now)).unwrap() {
            ClaimReply::Claimed(c) => c,
            other => panic!("expected claim, got {other:?}"),
        }
    }
    fn bytes(&self, claim: &ClaimedInbox, kept: &[String], now: i64) -> BytesCommit {
        BytesCommit {
            attempt_id: claim.attempt.attempt_id.clone(),
            members: kept
                .iter()
                .map(|id| RenderedMember {
                    item_id: id.clone(),
                    kept: true,
                    render_failed: false,
                    counted_only: false,
                })
                .collect(),
            bytes: b"immutable bytes".to_vec(),
            bytes_hash: "hash".into(),
            wire_request: json!({"payload":"immutable bytes"}),
            named_unconfirmed: vec![],
            ride_only_ids: vec![],
            now_ms: now,
        }
    }
    fn send(&self, ids: &[String], now: i64) -> ClaimedInbox {
        let c = self.claim(ids, now);
        assert_eq!(
            self.store
                .inbox_commit_bytes(&self.bytes(&c, ids, now))
                .unwrap(),
            BytesReply::Ready
        );
        assert!(self
            .store
            .inbox_mark_sending(&c.attempt.attempt_id, now)
            .unwrap());
        c
    }
    fn item(&self, id: &str) -> InboxItem {
        self.store.inbox_get(id).unwrap().unwrap()
    }
    fn reopen(self) -> Self {
        let Self { store, conn, dir } = self;
        drop(store);
        let store = open_migrated_for_tests(&production_descriptor(
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        Self { store, conn, dir }
    }
}
fn head() -> InboxTarget {
    InboxTarget::Head("head-a".into())
}

#[test]
fn held_result_copies_clear_after_landing_without_losing_bundle_or_dedupe() {
    use prefrontal_core_store::relay_record::{
        LateApply, RelayContext, RELAY_RESULT_REPLAY_WINDOW_MS,
    };
    let f = Fixture::new();
    let now: i64 = f
        .conn
        .query_row("SELECT started_at FROM relay_result_retention", [], |r| {
            r.get(0)
        })
        .unwrap();
    let context = RelayContext {
        session: "session-a".into(),
        harness: "pi".into(),
        project_root: "/project".into(),
        project_id: None,
        facts: json!({"agentProjectId":"head-a"}),
        scope: Some(json!({"ref":"head-a","scope_epoch":1})),
        origin: None,
    };
    let (record, _) = f
        .store
        .begin_relay("cerebellum", "computer_use", &context, &json!({}), now)
        .unwrap();
    f.store
        .finish_relay(&record.id, "held", &json!({"held":true}), true)
        .unwrap();
    let result = json!({"outcome":"provider_error","error":{"code":"screen_unavailable","message":"private-screen-text"},"content":[{"type":"text","text":"private-screen-text"},{"type":"image","data":"private-image-bytes"}]});
    let reply = serde_json::from_value(json!({"entries":[{
        "kind":"result","owner":prefrontal_core::module_name!("reserved:", ""),"ref":"head-a","scope_epoch":1,
        "custodian":prefrontal_core::module_name!("reserved:", ""),"call_key":record.call_key(),
        "event_id":"screen-1","settled_at":now,"reduced":false,"result":result
    }],"cursor":{"provider_incarnation":"screen-inc","seq":7},"more":false}))
    .unwrap();
    assert_eq!(
        f.store
            .apply_late_results("cerebellum", &reply, now)
            .unwrap(),
        vec![LateApply::Woken]
    );
    let held = f
        .store
        .inbox_pending_items(&head())
        .unwrap()
        .into_iter()
        .find(|i| i.family == "external_event")
        .unwrap();
    let original_source = held.source.clone();
    let original_notice = held.notice.clone();
    let entry_before: String = f
        .conn
        .query_row("SELECT entry_json FROM relay_late_intake", [], |r| r.get(0))
        .unwrap();
    // Adding a result to the inbox does not deliver it: even an arbitrarily
    // old pending result is held until the head receives it or it is retired.
    f.store
        .sweep_relay_results(now + 2 * RELAY_RESULT_REPLAY_WINDOW_MS)
        .unwrap();
    assert_eq!(f.item(&held.item_id).source, original_source);
    assert_eq!(f.item(&held.item_id).notice, original_notice);
    assert_eq!(
        f.conn
            .query_row("SELECT entry_json FROM relay_late_intake", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        entry_before
    );

    let other = f.post("unrelated notice", Attention::Ride);
    let ids = vec![held.item_id.clone(), other.clone()];
    let landed_at = now + 3 * RELAY_RESULT_REPLAY_WINDOW_MS;
    let claim = f.claim(&ids, landed_at);
    let attempt_id = &claim.attempt.attempt_id;
    let mut commit = f.bytes(&claim, &ids, landed_at);
    let text = "private-screen-text and unrelated notice";
    commit.bytes = text.as_bytes().to_vec();
    let payload = json!({"parts":[{"type":"text","text":text}]});
    commit.wire_request = head_wire_request(
        &HeadEffectRoute {
            target_session: "session-a".into(),
            owner_provider: "pi-plugin:fixture".into(),
            transport: "pi_plugin".into(),
            intent_epoch: 0,
        },
        payload.clone(),
    );
    assert_eq!(
        f.store.inbox_commit_bytes(&commit).unwrap(),
        BytesReply::Ready
    );
    assert!(f.store.inbox_mark_sending(attempt_id, landed_at).unwrap());
    f.store
        .seed_legacy_pi_delivery_generation(attempt_id, 17)
        .unwrap();
    let frozen = json!({"payload":payload,"delivery_id":attempt_id}).to_string();
    f.conn
        .execute(
            "UPDATE effect_intent SET host_effect_params_json=?2,
                body_stub_json=json_set(body_stub_json,'$.host_original_bytes',?3) WHERE effect_id=?1",
            rusqlite::params![attempt_id, frozen, i64::try_from(frozen.len()).unwrap()],
        )
        .unwrap();
    let callback: prefrontal_core_store::harness_delivery::Callback = serde_json::from_value(json!({
        "sequence":1,"recipient":{"recipient":"core","effect_id":attempt_id},
        "receipt":{"request":{"delivery_id":attempt_id,"session":"session-a","class":"steer",
            "origin":"system_notice","text":text,"caller":{"caller":"core"},"hold_limit":60000},
            "state":{"state":"landed","via":"native","evidence":{"evidence":"host_history","message_id":"landed-screen"}},
            "accepted_at":landed_at,"hold_deadline":landed_at+60000,"updated_at":landed_at},"resolution":false
    })).unwrap();
    f.store
        .settle_harness_delivery(callback.clone(), landed_at)
        .unwrap();
    let checkpoint: String = f
        .conn
        .query_row(
            "SELECT harness_callback_checkpoint FROM effect_intent WHERE effect_id=?1",
            [attempt_id],
            |r| r.get(0),
        )
        .unwrap();
    f.store
        .inbox_receipt(
            &claim.attempt.attempt_id,
            &ReceiptOutcome::Landed,
            landed_at,
        )
        .unwrap();
    assert_eq!(f.item(&held.item_id).state, ItemState::Landed);
    assert_eq!(
        f.store
            .sweep_relay_results(landed_at + RELAY_RESULT_REPLAY_WINDOW_MS - 1)
            .unwrap(),
        0
    );
    f.store
        .sweep_relay_results(landed_at + RELAY_RESULT_REPLAY_WINDOW_MS)
        .unwrap();
    let cleared = f.item(&held.item_id);
    assert!(
        cleared.body_cleared,
        "landed held-result body must be cleared at the boundary"
    );
    assert_eq!(
        cleared.source["result"]["error"]["code"],
        "result_no_longer_held"
    );
    assert_eq!(cleared.insert_seq, held.insert_seq);
    assert_eq!(cleared.notice.idempotency_key, held.notice.idempotency_key);
    assert_eq!(cleared.source["relay_record_id"], record.id);
    let attempt = f.store.inbox_attempt(attempt_id).unwrap().unwrap();
    assert!(attempt.body_cleared);
    assert!(attempt.bytes.is_none());
    assert!(attempt.wire_request.is_none());
    assert_eq!(attempt.bytes_hash, Some("hash".into()));
    assert_eq!(attempt.send_id, claim.attempt.send_id);
    assert!(f.store.effect_body_cleared(attempt_id).unwrap());
    let (effect, host, kept_checkpoint): (String, Option<String>, String) = f.conn.query_row(
        "SELECT payload_json,host_effect_params_json,harness_callback_checkpoint FROM effect_intent WHERE effect_id=?1", [attempt_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    assert!(!effect.contains("private-screen-text"));
    let effect: Value = serde_json::from_str(&effect).unwrap();
    assert_eq!(effect["body_cleared"], true);
    assert_eq!(effect["outcome"], "completed");
    assert_eq!(effect["plugin_delivery_generation"], 17);
    assert_eq!(effect["host_original_bytes"], frozen.len());
    assert!(host.is_none());
    assert_eq!(kept_checkpoint, checkpoint);
    f.store
        .settle_harness_delivery(callback.clone(), landed_at + RELAY_RESULT_REPLAY_WINDOW_MS)
        .unwrap();
    assert!(f
        .store
        .host_effect_params(attempt_id)
        .unwrap_err()
        .contains("result_no_longer_held"));
    assert!(!f.store.inbox_mark_sending(attempt_id, landed_at).unwrap());
    assert_eq!(
        f.store.inbox_commit_bytes(&commit).unwrap(),
        BytesReply::Refused
    );
    assert!(f
        .store
        .inbox_recover_attempts(landed_at + RELAY_RESULT_REPLAY_WINDOW_MS)
        .unwrap()
        .is_empty());
    use prefrontal_core::effects::{
        store::{EffectStore, RecordOutcome},
        types::RecordIntentInput,
    };
    let repeated = RecordIntentInput {
        effect_id: attempt_id.clone(),
        task_id: None,
        effect_type: "prompt_session".into(),
        target_session: Some("session-a".into()),
        owner_provider: "pi-plugin:fixture".into(),
        intent_epoch: 0,
        transport: Some("pi_plugin".into()),
        payload_json: payload.to_string(),
        reconcile_deadline: None,
    };
    assert!(matches!(
        f.store.record_intent(&repeated, landed_at).unwrap(),
        RecordOutcome::AlreadySettled(intent) if intent.status == prefrontal_core::effects::types::EffectStatus::Terminal
            && intent.error_code.as_deref() == Some("result_no_longer_held")
    ));
    let intent = f.store.get_intent(attempt_id).unwrap().unwrap();
    assert_eq!(
        intent.status,
        prefrontal_core::effects::types::EffectStatus::Completed
    );
    assert_eq!(
        serde_json::from_str::<Value>(&intent.payload_json).unwrap()["error"]["code"],
        "result_no_longer_held"
    );
    f.conn
        .execute(
            "UPDATE effect_intent SET harness_callback_checkpoint=NULL WHERE effect_id=?1",
            [attempt_id],
        )
        .unwrap();
    assert_eq!(
        f.store
            .settle_harness_delivery(callback.clone(), landed_at)
            .unwrap_err()
            .code,
        "result_no_longer_held"
    );
    f.conn
        .execute(
            "UPDATE effect_intent SET harness_callback_checkpoint=?2 WHERE effect_id=?1",
            params![attempt_id, checkpoint],
        )
        .unwrap();
    let (entry, source, notice): (String, String, String) = f.conn.query_row(
        "SELECT l.entry_json,i.source_json,i.notice_json FROM relay_late_intake l JOIN inbox_item i ON i.item_id=l.inbox_item_id", [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
    for body in [&entry, &source, &notice] {
        assert!(!body.contains("private-screen-text"));
        assert!(!body.contains("private-image-bytes"));
    }
    let entry: Value = serde_json::from_str(&entry).unwrap();
    assert_eq!(entry["call_key"], record.call_key());
    assert_eq!(entry["event_id"], "screen-1");
    assert_eq!(entry["settled_at"], now);
    assert_eq!(entry["outcome"], "provider_error");
    assert_eq!(entry["error_code"], "screen_unavailable");
    assert_eq!(entry["original_bytes"], entry_before.len());
    assert_eq!(entry["body_cleared"], true);
    assert_eq!(
        f.store
            .apply_late_results(
                "cerebellum",
                &reply,
                landed_at + RELAY_RESULT_REPLAY_WINDOW_MS
            )
            .unwrap(),
        vec![LateApply::Duplicate]
    );
    f.store
        .mark_late_results_acked("cerebellum", &reply.cursor)
        .unwrap();
    assert!(!f.store.late_result_cursor("cerebellum").unwrap().unwrap().1);
    assert!(!f.item(&other).body_cleared);
    assert_eq!(
        f.item(&other).notice.content,
        Content::text("unrelated notice")
    );
    assert_eq!(
        f.store
            .inbox_read_item(
                "head-a",
                &held.item_id,
                landed_at + RELAY_RESULT_REPLAY_WINDOW_MS
            )
            .unwrap(),
        InboxReadOutcome::Read {
            item: f.item(&held.item_id),
            fold: None
        }
    );
    // Pruning the linked effect must not remove the attempt's record that
    // prevents the same effect from being accepted for execution again.
    f.conn
        .execute("DELETE FROM effect_intent WHERE effect_id=?1", [attempt_id])
        .unwrap();
    assert!(f.store.effect_body_cleared(attempt_id).unwrap());
    assert!(f
        .store
        .record_intent(&repeated, landed_at)
        .unwrap_err()
        .to_string()
        .contains("result_no_longer_held"));
    f.store
        .settle_harness_delivery(callback, landed_at + RELAY_RESULT_REPLAY_WINDOW_MS)
        .unwrap();
}

/// A `sending` compare-and-set that loses to an existing intent abandons the
/// attempt at once, instead of leaving it `ready` until the 60-second sweep.
#[test]
fn a_lost_sending_compare_and_set_abandons_the_attempt_at_once() {
    let f = Fixture::new();
    let id = f.post("lost sending", Attention::Wake);
    let claim = f.claim(std::slice::from_ref(&id), 10);
    let mut commit = f.bytes(&claim, std::slice::from_ref(&id), 10);
    commit.wire_request = head_wire_request(
        &HeadEffectRoute {
            target_session: "session-a".into(),
            owner_provider: "pi-plugin:fixture".into(),
            transport: "pi_plugin".into(),
            intent_epoch: 0,
        },
        json!({"parts":[{"type":"text","text":"lost sending"}]}),
    );
    assert_eq!(
        f.store.inbox_commit_bytes(&commit).unwrap(),
        BytesReply::Ready
    );
    let attempt = &claim.attempt.attempt_id;
    f.conn
        .execute(
            "INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,
                intent_epoch,transport,payload_json,status,next_reconcile_at,reconcile_deadline,created_at)
             VALUES(?1,NULL,'prompt_session','session-a','pi-plugin:fixture',0,'pi_plugin','{}',
                'sent_pending',0,NULL,1)",
            [attempt],
        )
        .unwrap();
    assert!(!f.store.inbox_mark_sending(attempt, 11).unwrap());
    assert_eq!(
        f.store.inbox_attempt(attempt).unwrap().unwrap().phase,
        AttemptPhase::Abandoned
    );
    assert_eq!(f.item(&id).state, ItemState::Pending);
}

#[test]
fn two_claims_cannot_take_the_same_item() {
    let f = Fixture::new();
    let id = f.post("one", Attention::Wake);
    let c = f.claim(std::slice::from_ref(&id), 10);
    assert_eq!(
        f.store
            .inbox_claim(&f.request(std::slice::from_ref(&id), 10))
            .unwrap(),
        ClaimReply::NothingClaimable
    );
    assert_eq!(f.item(&id).attempt_id, Some(c.attempt.attempt_id));
    assert_eq!(
        f.conn
            .query_row("SELECT count(*) FROM inbox_attempt", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[test]
fn concurrent_claimers_admit_exactly_one_owner() {
    let f = Fixture::new();
    let id = f.post("race", Attention::Wake);
    let req = f.request(std::slice::from_ref(&id), 10);
    let store = &f.store;
    let barrier = std::sync::Barrier::new(2);
    let (a, b) = std::thread::scope(|scope| {
        let a = scope.spawn(|| {
            barrier.wait();
            store.inbox_claim(&req).unwrap()
        });
        let b = scope.spawn(|| {
            barrier.wait();
            store.inbox_claim(&req).unwrap()
        });
        (a.join().unwrap(), b.join().unwrap())
    });
    assert_eq!(
        [&a, &b]
            .iter()
            .filter(|r| matches!(r, ClaimReply::Claimed(_)))
            .count(),
        1
    );
    assert_eq!(
        [&a, &b]
            .iter()
            .filter(|r| matches!(r, ClaimReply::NothingClaimable))
            .count(),
        1
    );
}

#[test]
fn stale_epoch_refused_and_overdue_expiry_commits_before_refusal() {
    let f = Fixture::new();
    let id = f.post("one", Attention::Wake);
    f.conn
        .execute(
            "INSERT INTO inbox_dnd_layer VALUES('agent_self','head-a',100,1,1)",
            [],
        )
        .unwrap();
    let mut req = f.request(std::slice::from_ref(&id), 100);
    req.expected_residence_epoch = 0;
    assert_eq!(
        f.store.inbox_claim(&req).unwrap(),
        ClaimReply::EpochMismatch
    );
    assert_eq!(
        f.conn
            .query_row("SELECT count(*) FROM inbox_dnd_layer", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(f.item(&id).state, ItemState::Pending);
}

#[test]
fn revalidation_filters_due_expired_held_release_and_policy_candidates_and_orders_delivery() {
    let f = Fixture::new();
    let ride = f.post_source("ride", Attention::Ride, json!({}), true, Some(3), None);
    let wake = f.post_source("wake", Attention::Wake, json!({}), true, Some(8), None);
    let early = f.post_source("early", Attention::Wake, json!({}), true, Some(20), None);
    let expired = f.post_source("expired", Attention::Wake, json!({}), true, None, Some(9));
    let held = f.post("held", Attention::Wake);
    let not_policy = f.post("not-policy", Attention::Wake);
    let reserved = f.post_source("release", Attention::Wake, json!({}), true, None, None);
    f.conn.execute("INSERT INTO inbox_dnd_interval(episode_id,agent_id,started_at_ms,ended_at_ms) VALUES(1,'head-a',1,2)",[]).unwrap();
    f.conn.execute("INSERT INTO inbox_release(release_id,agent_id,episode_id,episode_end_ms,state,created_at_ms) VALUES('r','head-a',1,2,'pending',2)",[]).unwrap();
    f.conn
        .execute(
            "INSERT INTO inbox_release_member VALUES('r',?1)",
            [&reserved],
        )
        .unwrap();
    f.conn
        .execute(
            "INSERT INTO inbox_dnd_layer VALUES('agent_self','head-a',100,1,1)",
            [],
        )
        .unwrap();
    let ids = vec![
        ride.clone(),
        early.clone(),
        held.clone(),
        expired.clone(),
        reserved.clone(),
        wake.clone(),
        wake.clone(),
    ];
    let mut req = f.request(&ids, 10);
    req.trigger = ClaimTrigger::UserInput;
    let ClaimReply::Claimed(c) = f.store.inbox_claim(&req).unwrap() else {
        panic!("no claim")
    };
    assert_eq!(
        c.items
            .iter()
            .map(|i| i.item_id.clone())
            .collect::<Vec<_>>(),
        vec![wake, ride]
    );
    assert!(c.attempt.attempt_id.starts_with("inbox-"));
    assert_eq!(f.item(&expired).retired_reason.as_deref(), Some("expired"));
    for id in [early, held, not_policy, reserved] {
        assert_eq!(f.item(&id).state, ItemState::Pending);
    }
}

#[test]
fn abandoned_renderer_and_ready_sweep_are_fenced_and_wire_bytes_are_immutable() {
    let f = Fixture::new();
    let id = f.post("one", Attention::Wake);
    let c = f.claim(std::slice::from_ref(&id), 10);
    let bytes = f.bytes(&c, std::slice::from_ref(&id), 11);
    assert_eq!(f.store.inbox_sweep_attempts(60_009).unwrap(), 0);
    assert_eq!(f.store.inbox_sweep_attempts(60_010).unwrap(), 1);
    assert_eq!(
        f.store.inbox_commit_bytes(&bytes).unwrap(),
        BytesReply::Refused
    );
    assert!(!f
        .store
        .inbox_mark_sending(&c.attempt.attempt_id, 60_011)
        .unwrap());
    let c = f.claim(std::slice::from_ref(&id), 60_020);
    let bytes = f.bytes(&c, std::slice::from_ref(&id), 60_021);
    assert_eq!(
        f.store.inbox_commit_bytes(&bytes).unwrap(),
        BytesReply::Ready
    );
    assert_eq!(
        f.store.inbox_commit_bytes(&bytes).unwrap(),
        BytesReply::Refused
    );
    let saved = f
        .store
        .inbox_attempt(&c.attempt.attempt_id)
        .unwrap()
        .unwrap();
    assert_eq!(saved.bytes, Some(bytes.bytes));
    assert_eq!(saved.bytes_hash, Some(bytes.bytes_hash));
    assert_eq!(saved.wire_request, Some(bytes.wire_request));
    assert_eq!(f.store.inbox_sweep_attempts(120_020).unwrap(), 1);
    assert_eq!(f.item(&id).state, ItemState::Pending);
}

#[test]
fn trim_render_failure_membership_shrink_and_anchor_loss_use_same_rows() {
    let f = Fixture::new();
    let anchor = f.post("anchor", Attention::Wake);
    let bad = f.post("bad", Attention::Ride);
    let trim = f.post("trim", Attention::Silent);
    let c = f.claim(&[anchor.clone(), bad.clone(), trim.clone()], 10);
    let mut bytes = f.bytes(&c, &[anchor.clone(), bad.clone()], 11);
    bytes.members[1].render_failed = true;
    assert_eq!(
        f.store.inbox_commit_bytes(&bytes).unwrap(),
        BytesReply::MembershipChanged(vec![anchor.clone()])
    );
    assert_eq!(
        f.item(&bad).retired_reason.as_deref(),
        Some("undeliverable")
    );
    assert_eq!(f.item(&trim).state, ItemState::Pending);
    assert_eq!(
        f.store
            .inbox_commit_bytes(&f.bytes(&c, std::slice::from_ref(&anchor), 12))
            .unwrap(),
        BytesReply::Ready
    );
    assert!(f.store.inbox_abandon(&c.attempt.attempt_id, 13).unwrap());
    let c = f.claim(&[anchor.clone(), trim.clone()], 14);
    assert_eq!(
        f.store
            .inbox_commit_bytes(&f.bytes(&c, std::slice::from_ref(&trim), 15))
            .unwrap(),
        BytesReply::Abandoned
    );
    assert_eq!(f.item(&anchor).state, ItemState::Pending);
    assert_eq!(f.item(&trim).state, ItemState::Pending);
}

#[test]
fn stale_landings_fence_newer_ready_but_not_newer_sending_and_never_land_trimmed() {
    for newer in [
        AttemptPhase::Claimed,
        AttemptPhase::Ready,
        AttemptPhase::Sending,
    ] {
        let f = Fixture::new();
        let id = f.post("one", Attention::Wake);
        let sibling = f.post("sibling", Attention::Wake);
        let trimmed = f.post("trimmed", Attention::Ride);
        let old = f.claim(&[id.clone(), trimmed.clone()], 10);
        assert_eq!(
            f.store
                .inbox_commit_bytes(&f.bytes(&old, std::slice::from_ref(&id), 11))
                .unwrap(),
            BytesReply::Ready
        );
        assert!(f
            .store
            .inbox_mark_sending(&old.attempt.attempt_id, 12)
            .unwrap());
        let returned = f
            .store
            .inbox_receipt(
                &old.attempt.attempt_id,
                &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
                13,
            )
            .unwrap();
        assert_eq!(returned.stale_alarms, 0);
        let new = f.claim(&[id.clone(), sibling.clone()], 14);
        match newer {
            AttemptPhase::Claimed => {}
            AttemptPhase::Ready => {
                assert_eq!(
                    f.store
                        .inbox_commit_bytes(&f.bytes(&new, &[id.clone(), sibling.clone()], 15))
                        .unwrap(),
                    BytesReply::Ready
                );
            }
            AttemptPhase::Sending => {
                assert_eq!(
                    f.store
                        .inbox_commit_bytes(&f.bytes(&new, &[id.clone(), sibling.clone()], 15))
                        .unwrap(),
                    BytesReply::Ready
                );
                assert!(f
                    .store
                    .inbox_mark_sending(&new.attempt.attempt_id, 16)
                    .unwrap());
            }
            AttemptPhase::Settled | AttemptPhase::Abandoned => unreachable!(),
        }
        let r = f
            .store
            .inbox_receipt(&old.attempt.attempt_id, &ReceiptOutcome::Landed, 17)
            .unwrap();
        // The old kept member changed owners, so its late receipt is stale.
        // The trimmed member was deliberately deferred before sending and is
        // not part of either receipt; it must not produce a stale alarm.
        assert_eq!(r.stale_alarms, 1);
        assert_eq!(f.item(&trimmed).state, ItemState::Pending);
        match newer {
            AttemptPhase::Claimed => {
                assert_eq!(f.item(&id).state, ItemState::Landed);
                assert_eq!(
                    f.store
                        .inbox_commit_bytes(&f.bytes(&new, &[id.clone(), sibling.clone()], 18))
                        .unwrap(),
                    BytesReply::MembershipChanged(vec![sibling])
                );
            }
            AttemptPhase::Ready => {
                assert_eq!(f.item(&id).state, ItemState::Landed);
                assert_eq!(f.item(&sibling).state, ItemState::Pending);
                assert!(!f
                    .store
                    .inbox_mark_sending(&new.attempt.attempt_id, 18)
                    .unwrap());
            }
            AttemptPhase::Sending => {
                assert_eq!(f.item(&id).state, ItemState::InFlight);
                assert_eq!(f.item(&id).attempt_id, Some(new.attempt.attempt_id));
            }
            AttemptPhase::Settled | AttemptPhase::Abandoned => unreachable!(),
        }
    }
}

#[test]
fn stored_currentness_is_rechecked_at_claim_and_bytes_commit() {
    let f = Fixture::new();
    let source = json!({"fixture_revocable":true});
    let a = f.post_source("flow-a", Attention::Wake, source.clone(), false, None, None);
    let b = f.post("sibling", Attention::Wake);
    let c = f.claim(&[a.clone(), b.clone()], 10);
    f.conn
        .execute(
            "UPDATE inbox_item SET source_json=json_set(source_json,'$.currentness',json_object('kind','retired_fixture')) WHERE json_extract(source_json,'$.fixture_revocable')=1",
            [],
        )
        .unwrap();
    assert_eq!(
        f.store
            .inbox_commit_bytes(&f.bytes(&c, &[a.clone(), b.clone()], 12))
            .unwrap(),
        BytesReply::MembershipChanged(vec![b.clone()])
    );
    assert_eq!(f.item(&a).retired_reason.as_deref(), Some("obsolete"));
    assert_eq!(
        f.store.inbox_commit_bytes(&f.bytes(&c, &[b], 13)).unwrap(),
        BytesReply::Ready
    );
    let bad = f.post_source(
        "flow-b",
        Attention::Wake,
        json!({"currentness":{"kind":"retired_fixture"}}),
        false,
        None,
        None,
    );
    assert_eq!(
        f.store
            .inbox_claim(&f.request(std::slice::from_ref(&bad), 14))
            .unwrap(),
        ClaimReply::NothingClaimable
    );
    assert_eq!(f.item(&bad).retired_reason.as_deref(), Some("obsolete"));
}

#[test]
fn claim_blocks_survive_reopen_and_clear_only_on_their_own_conditions() {
    for cause in [
        ReturnCause::Busy {
            boot_id: "boot-a".into(),
            activity_seq: 1,
        },
        ReturnCause::Capability {
            residence_epoch: 1,
            capabilities: json!({}),
        },
        ReturnCause::SessionMissing { residence_epoch: 1 },
        ReturnCause::Backoff,
        ReturnCause::RetryAt {
            retry_at_ms: 20_011,
        },
    ] {
        let mut f = Fixture::new();
        let id = f.post("blocked", Attention::Wake);
        let c = f.send(std::slice::from_ref(&id), 10);
        f.store
            .inbox_receipt(
                &c.attempt.attempt_id,
                &ReceiptOutcome::Unsent(cause.clone()),
                11,
            )
            .unwrap();
        f = f.reopen();
        let mut req = f.request(std::slice::from_ref(&id), 12);
        assert_eq!(
            f.store.inbox_claim(&req).unwrap(),
            ClaimReply::NothingClaimable
        );
        match cause {
            ReturnCause::Busy { .. } => {
                req.observation.sequence = 2;
                req.observation.idle = false;
                assert_eq!(
                    f.store.inbox_claim(&req).unwrap(),
                    ClaimReply::NothingClaimable
                );
                req.observation.boot_id = "boot-new".into();
                req.observation.sequence = 0;
                req.observation.idle = true;
            }
            ReturnCause::Capability { .. } => {
                req.observation.capabilities = json!({"steer":true});
            }
            ReturnCause::SessionMissing { .. } => {
                f.conn
                    .execute("UPDATE agent SET residence_epoch=2", [])
                    .unwrap();
                req.expected_residence_epoch = 2;
            }
            ReturnCause::Backoff => {
                req.now_ms = 5011;
            }
            // An account retry time holds the item past the ordinary 5 s backoff.
            ReturnCause::RetryAt { retry_at_ms } => {
                req.now_ms = 5011;
                assert_eq!(
                    f.store.inbox_claim(&req).unwrap(),
                    ClaimReply::NothingClaimable
                );
                req.now_ms = retry_at_ms;
            }
            ReturnCause::Unblocked | ReturnCause::SpendingPlacementChanged => unreachable!(),
        }
        assert!(matches!(
            f.store.inbox_claim(&req).unwrap(),
            ClaimReply::Claimed(_)
        ));
    }
}

#[test]
fn backoff_doubles_to_five_minutes_without_resetting_on_claim_or_restart() {
    let mut f = Fixture::new();
    let id = f.post("retry", Attention::Wake);
    let mut now = 10;
    for delay in [5000, 10000, 20000, 40000, 80000, 160000, 300000, 300000] {
        let c = f.send(std::slice::from_ref(&id), now);
        f.store
            .inbox_receipt(
                &c.attempt.attempt_id,
                &ReceiptOutcome::Unsent(ReturnCause::Backoff),
                now,
            )
            .unwrap();
        f = f.reopen();
        let retry = f
            .conn
            .query_row(
                "SELECT retry_at_ms FROM inbox_claim_block WHERE item_id=?1",
                [&id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap();
        assert_eq!(retry, now + delay);
        assert_eq!(
            f.store
                .inbox_claim(&f.request(std::slice::from_ref(&id), retry - 1))
                .unwrap(),
            ClaimReply::NothingClaimable
        );
        now = retry;
    }
}

#[test]
fn unsent_guard_prefers_terminal_then_any_newer_edition_even_if_already_landed() {
    let f = Fixture::new();
    let mut notice = Notice::new("old", Content::text("old"), Attention::Wake);
    notice.replace_key = Some("same".into());
    let ctx = InboxContext::core("test", Attention::Wake);
    let old = f
        .store
        .inbox_insert(&ctx, &head(), &notice, &[], 1)
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let c = f.send(std::slice::from_ref(&old), 10);
    notice.idempotency_key = "new".into();
    let new = f
        .store
        .inbox_insert(&ctx, &head(), &notice, &[], 11)
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let newc = f.send(std::slice::from_ref(&new), 12);
    f.store
        .inbox_receipt(&newc.attempt.attempt_id, &ReceiptOutcome::Landed, 13)
        .unwrap();
    f.store
        .inbox_receipt(
            &c.attempt.attempt_id,
            &ReceiptOutcome::Unsent(ReturnCause::Backoff),
            14,
        )
        .unwrap();
    assert_eq!(f.item(&old).retired_reason.as_deref(), Some("replaced"));
    assert_eq!(f.item(&new).state, ItemState::Landed);
    f.conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,task_state,status_snapshot,terminal_reason,finalized_at,time_created,time_updated)
        VALUES('terminal','parent','/test','test','cancelled','cancelled','user_cancelled',1,1,1)",[]).unwrap();
    notice.idempotency_key = "old-terminal".into();
    notice.replace_key = Some("terminal-edition".into());
    let old = f
        .store
        .inbox_insert(&ctx, &head(), &notice, &[], 15)
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let c = f.send(std::slice::from_ref(&old), 16);
    notice.idempotency_key = "new-terminal".into();
    let new = f
        .store
        .inbox_insert(&ctx, &head(), &notice, &[], 17)
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    f.conn.execute("UPDATE inbox_item SET target_kind='worker',target_id='terminal' WHERE item_id IN (?1,?2)",params![old,new]).unwrap();
    f.store
        .inbox_receipt(
            &c.attempt.attempt_id,
            &ReceiptOutcome::Unsent(ReturnCause::Backoff),
            18,
        )
        .unwrap();
    assert_eq!(
        f.item(&old).retired_reason.as_deref(),
        Some("target_terminal")
    );
}

#[test]
fn unknown_counted_members_land_as_unread_summary_and_never_return_unsent() {
    let f = Fixture::new();
    let id = f.post("counted", Attention::Wake);
    let c = f.send(std::slice::from_ref(&id), 10);
    f.conn
        .execute(
            "UPDATE inbox_attempt_member SET classification='counted_only' WHERE attempt_id=?1",
            [&c.attempt.attempt_id],
        )
        .unwrap();
    f.store
        .inbox_receipt(&c.attempt.attempt_id, &ReceiptOutcome::Unknown, 11)
        .unwrap();
    let unknown = f.item(&id);
    assert_eq!(unknown.state, ItemState::Unconfirmed);
    f.store
        .inbox_receipt(
            &c.attempt.attempt_id,
            &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
            12,
        )
        .unwrap();
    assert_eq!(f.item(&id), unknown);
    f.store
        .inbox_receipt(&c.attempt.attempt_id, &ReceiptOutcome::Landed, 13)
        .unwrap();
    assert_eq!(f.item(&id).landing_kind.as_deref(), Some("summary"));
    assert_eq!(f.item(&id).read_at_ms, None);
    assert_eq!(
        f.store.inbox_claim(&f.request(&[id], 14)).unwrap(),
        ClaimReply::NothingClaimable
    );
}

#[test]
fn progress_stamp_moves_at_most_once_per_interval_and_skips_the_writer_otherwise() {
    use prefrontal_core_store::inbox::PROGRESS_STAMP_INTERVAL_MS;
    let f = Fixture::new();
    let ids = [f.post("one", Attention::Wake)];
    let c = f.send(&ids, 10);
    let id = c.attempt.attempt_id.as_str();
    let stamp = |f: &Fixture| f.store.inbox_attempt(id).unwrap().unwrap().last_report_ms;
    let before = stamp(&f);
    // A check right after sending, and every check inside the interval, leaves
    // the row and the writer alone, so it cannot wake the scheduler again.
    let writers = f.store.writer_access_call_count();
    for now in [11, 10 + PROGRESS_STAMP_INTERVAL_MS - 1] {
        assert!(!f.store.inbox_report_progress(id, now).unwrap());
    }
    assert_eq!(f.store.writer_access_call_count(), writers);
    assert_eq!(stamp(&f), before);
    let later = 10 + PROGRESS_STAMP_INTERVAL_MS;
    assert!(f.store.inbox_report_progress(id, later).unwrap());
    assert_eq!(stamp(&f), Some(later));
    assert!(!f.store.inbox_report_progress(id, later + 1).unwrap());
    assert_eq!(stamp(&f), Some(later));
}

#[test]
fn repeated_landed_receipt_is_quiet_and_does_not_take_the_writer() {
    let f = Fixture::new();
    let ids = [
        f.post("one", Attention::Wake),
        f.post("two", Attention::Ride),
    ];
    let c = f.send(&ids, 10);
    let first = f
        .store
        .inbox_receipt(&c.attempt.attempt_id, &ReceiptOutcome::Landed, 11)
        .unwrap();
    assert_eq!(first.changed_items, 2);
    assert_eq!(first.stale_alarms, 0);
    let landed = ids.iter().map(|id| f.item(id)).collect::<Vec<_>>();
    assert!(landed.iter().all(|item| item.state == ItemState::Landed));
    let writers = f.store.writer_access_call_count();
    assert_eq!(
        f.store
            .inbox_receipt(&c.attempt.attempt_id, &ReceiptOutcome::Landed, 12)
            .unwrap(),
        ReceiptReport::default()
    );
    assert_eq!(f.store.writer_access_call_count(), writers);
    assert_eq!(ids.iter().map(|id| f.item(id)).collect::<Vec<_>>(), landed);
    assert_eq!(
        f.conn
            .query_row("SELECT count(*) FROM inbox_alarm", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        f.store
            .inbox_attempt(&c.attempt.attempt_id)
            .unwrap()
            .unwrap()
            .phase,
        AttemptPhase::Settled
    );
}

#[test]
fn different_outcome_after_landing_still_raises_stale_receipt_alarm() {
    let f = Fixture::new();
    let id = f.post("one", Attention::Wake);
    let c = f.send(std::slice::from_ref(&id), 10);
    f.store
        .inbox_receipt(&c.attempt.attempt_id, &ReceiptOutcome::Landed, 11)
        .unwrap();
    let landed = f.item(&id);
    for (index, outcome) in [
        ReceiptOutcome::Unknown,
        ReceiptOutcome::Unsent(ReturnCause::Backoff),
    ]
    .iter()
    .enumerate()
    {
        assert_eq!(
            f.store
                .inbox_receipt(&c.attempt.attempt_id, outcome, 12 + index as i64)
                .unwrap(),
            ReceiptReport {
                changed_items: 0,
                stale_alarms: 1,
            }
        );
        assert_eq!(f.item(&id), landed);
    }
    assert_eq!(
        f.conn
            .query_row(
                "SELECT count(*) FROM inbox_alarm WHERE attempt_id=?1 AND item_id=?2 AND kind='stale_receipt'",
                params![c.attempt.attempt_id, id],
                |r| r.get::<_, i64>(0),
            )
            .unwrap(),
        2
    );
}

#[test]
fn prewire_and_trimmed_receipts_are_noops_and_every_stale_receipt_is_an_alarm() {
    let f = Fixture::new();
    let id = f.post("prewire", Attention::Wake);
    let c = f.claim(std::slice::from_ref(&id), 10);
    assert!(f.store.inbox_abandon(&c.attempt.attempt_id, 11).unwrap());
    for outcome in [
        ReceiptOutcome::Landed,
        ReceiptOutcome::Unknown,
        ReceiptOutcome::Unsent(ReturnCause::Backoff),
    ] {
        let before = f.item(&id);
        assert_eq!(
            f.store
                .inbox_receipt(&c.attempt.attempt_id, &outcome, 12)
                .unwrap(),
            ReceiptReport {
                changed_items: 0,
                stale_alarms: 1
            }
        );
        assert_eq!(f.item(&id), before);
    }
    assert_eq!(
        f.conn
            .query_row(
                "SELECT count(*) FROM inbox_alarm WHERE kind='stale_receipt'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        3
    );
}

#[test]
fn item_state_event_table_is_total_without_wildcards() {
    #[derive(Clone, Copy, Debug)]
    enum Event {
        Claim,
        Land,
        Unsent,
        Unknown,
        Withdraw,
        Expire,
        Replace,
        Obsolete,
        Residence,
        TargetTerminal,
        AdoptLand,
        AdoptUnsent,
        AdoptOther,
    }
    let events = [
        Event::Claim,
        Event::Land,
        Event::Unsent,
        Event::Unknown,
        Event::Withdraw,
        Event::Expire,
        Event::Replace,
        Event::Obsolete,
        Event::Residence,
        Event::TargetTerminal,
        Event::AdoptLand,
        Event::AdoptUnsent,
        Event::AdoptOther,
    ];
    // Rows are pending, in-flight, attempt-unconfirmed, legacy-unconfirmed,
    // landed(body), landed(summary), and retired. Columns follow Event above.
    let expected = [
        [
            "in_flight",
            "landed",
            "pending",
            "pending",
            "retired:withdrawn",
            "retired:expired",
            "retired:replaced",
            "retired:obsolete",
            "pending",
            "retired:target_terminal",
            "pending",
            "pending",
            "pending",
        ],
        [
            "in_flight",
            "landed",
            "pending",
            "unconfirmed",
            "in_flight",
            "in_flight",
            "in_flight",
            "retired:obsolete",
            "in_flight",
            "in_flight",
            "in_flight",
            "in_flight",
            "in_flight",
        ],
        [
            "unconfirmed",
            "landed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
        ],
        [
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "unconfirmed",
            "landed",
            "pending",
            "unconfirmed",
        ],
        [
            "landed", "landed", "landed", "landed", "landed", "landed", "landed", "landed",
            "landed", "landed", "landed", "landed", "landed",
        ],
        [
            "landed:summary",
            "landed:summary",
            "landed:summary",
            "landed:summary",
            "landed:summary",
            "landed:summary",
            "landed:summary",
            "landed:summary",
            "landed:summary",
            "landed:summary",
            "landed:summary",
            "landed:summary",
            "landed:summary",
        ],
        [
            "retired:withdrawn",
            "retired:withdrawn",
            "retired:withdrawn",
            "retired:withdrawn",
            "retired:withdrawn",
            "retired:withdrawn",
            "retired:withdrawn",
            "retired:withdrawn",
            "retired:withdrawn",
            "retired:withdrawn",
            "retired:withdrawn",
            "retired:withdrawn",
            "retired:withdrawn",
        ],
    ];
    let f = Fixture::new();
    let ctx = InboxContext::core("test", Attention::Wake);
    f.conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,task_state,status_snapshot,terminal_reason,finalized_at,time_created,time_updated)
        VALUES('terminal','parent','/test','test','cancelled','cancelled','user_cancelled',1,1,1)",[]).unwrap();
    let mut cells = 0;
    for (row, state) in [
        "pending",
        "in_flight",
        "unconfirmed",
        "unconfirmed",
        "landed",
        "landed",
        "retired",
    ]
    .iter()
    .enumerate()
    {
        for (col, event) in events.iter().enumerate() {
            let key = format!("cell-{row}-{col}");
            let mut notice = Notice::new(&key, Content::text("body"), Attention::Wake);
            notice.replace_key = Some(key.clone());
            let id = f
                .store
                .inbox_insert(&ctx, &head(), &notice, &[], 1)
                .unwrap()
                .unwrap()
                .item_id
                .unwrap();
            let claim = f.send(std::slice::from_ref(&id), 10);
            let attempt = &claim.attempt.attempt_id;
            f.conn.execute("UPDATE inbox_item SET state=?2,landing_kind=?3,retired_reason=?4,legacy_effect_id=?5,attempt_id=?6,terminal_at_ms=?7 WHERE item_id=?1",
                params![id,state,if row==5 {Some("summary")}else if row==4 {Some("body")}else{None},
                    (row==6).then_some("withdrawn"),(row==3).then_some(key.as_str()),if row==3 {None}else{Some(attempt.as_str())},(row>=4).then_some(10)]).unwrap();
            if matches!(event, Event::Expire) {
                f.conn.execute("UPDATE inbox_item SET expires_at_ms=20,notice_json=json_set(notice_json,'$.expires_at_ms',20) WHERE item_id=?1",[&id]).unwrap();
            }
            if matches!(event, Event::Obsolete) {
                f.conn.execute("UPDATE inbox_item SET source_json=?2 WHERE item_id=?1",params![id,json!({"currentness":{"kind":"flow","flow_id":"missing","flow_version":1,"code_hash":"0".repeat(64)}}).to_string()]).unwrap();
                if row == 1 {
                    f.conn.execute("UPDATE inbox_attempt SET phase='claimed',sending_at_ms=NULL WHERE attempt_id=?1",[attempt]).unwrap();
                }
            }
            if matches!(event, Event::TargetTerminal) {
                f.conn.execute("UPDATE inbox_item SET target_kind='worker',target_id='terminal' WHERE item_id=?1",[&id]).unwrap();
            }
            let before = f.item(&id);
            match event {
                Event::Claim => {
                    f.store
                        .inbox_claim(&f.request(std::slice::from_ref(&id), 30))
                        .unwrap();
                }
                Event::Land => {
                    f.store
                        .inbox_receipt(attempt, &ReceiptOutcome::Landed, 30)
                        .unwrap();
                }
                Event::Unsent => {
                    f.store
                        .inbox_receipt(attempt, &ReceiptOutcome::Unsent(ReturnCause::Unblocked), 30)
                        .unwrap();
                }
                Event::Unknown => {
                    f.store
                        .inbox_receipt(attempt, &ReceiptOutcome::Unknown, 30)
                        .unwrap();
                }
                Event::Withdraw => {
                    f.store
                        .inbox_withdraw(
                            &ctx,
                            &head(),
                            &cortexkit_role_agent_inbox::withdraw::WithdrawRequest::idempotency(
                                &key,
                            ),
                            30,
                        )
                        .unwrap();
                }
                Event::Expire => {
                    f.store
                        .inbox_claim(&f.request(std::slice::from_ref(&id), 30))
                        .unwrap();
                }
                Event::Replace => {
                    notice.idempotency_key = format!("new-{key}");
                    f.store
                        .inbox_insert(&ctx, &head(), &notice, &[], 30)
                        .unwrap()
                        .unwrap();
                }
                Event::Obsolete => {
                    if row == 1 {
                        f.store
                            .inbox_commit_bytes(&f.bytes(&claim, std::slice::from_ref(&id), 30))
                            .unwrap();
                    } else {
                        f.store
                            .inbox_claim(&f.request(std::slice::from_ref(&id), 30))
                            .unwrap();
                    }
                }
                Event::Residence => {
                    f.conn
                        .execute("UPDATE agent SET residence_epoch=residence_epoch+1", [])
                        .unwrap();
                }
                Event::TargetTerminal => {
                    f.store
                        .inbox_retire_target(&InboxTarget::Worker("terminal".into()), 30)
                        .unwrap();
                }
                Event::AdoptLand => {
                    f.store
                        .inbox_settle_adoption(&key, AdoptionOutcome::Delivered, 30)
                        .unwrap();
                }
                Event::AdoptUnsent => {
                    f.store
                        .inbox_settle_adoption(
                            &key,
                            AdoptionOutcome::RetiredWithoutPresentation,
                            30,
                        )
                        .unwrap();
                }
                Event::AdoptOther => {
                    f.store
                        .inbox_settle_adoption(&key, AdoptionOutcome::Other, 30)
                        .unwrap();
                }
            }
            let after = f.item(&id);
            let describe = |item: &InboxItem| {
                if let Some(reason) = &item.retired_reason {
                    format!("retired:{reason}")
                } else if item.landing_kind.as_deref() == Some("summary") {
                    "landed:summary".into()
                } else {
                    item.state.as_str().to_string()
                }
            };
            assert_eq!(
                describe(&after),
                expected[row][col],
                "row {row}, event {event:?}"
            );
            if describe(&before) == expected[row][col] {
                assert_eq!(after, before, "no-op cell row {row}, event {event:?}");
            }
            f.conn
                .execute("UPDATE agent SET residence_epoch=1", [])
                .unwrap();
            cells += 1;
        }
    }
    assert_eq!(cells, 91);
}

#[test]
fn every_attempt_phase_has_explicit_cas_and_recovery_expectations() {
    for phase in [
        AttemptPhase::Claimed,
        AttemptPhase::Ready,
        AttemptPhase::Sending,
        AttemptPhase::Settled,
        AttemptPhase::Abandoned,
    ] {
        let mut f = Fixture::new();
        let id = f.post("phase", Attention::Wake);
        let c = f.claim(std::slice::from_ref(&id), 10);
        let bytes = f.bytes(&c, std::slice::from_ref(&id), 11);
        match phase {
            AttemptPhase::Claimed => {}
            AttemptPhase::Ready => {
                assert_eq!(
                    f.store.inbox_commit_bytes(&bytes).unwrap(),
                    BytesReply::Ready
                );
            }
            AttemptPhase::Sending => {
                assert_eq!(
                    f.store.inbox_commit_bytes(&bytes).unwrap(),
                    BytesReply::Ready
                );
                assert!(f
                    .store
                    .inbox_mark_sending(&c.attempt.attempt_id, 12)
                    .unwrap());
            }
            AttemptPhase::Settled => {
                assert_eq!(
                    f.store.inbox_commit_bytes(&bytes).unwrap(),
                    BytesReply::Ready
                );
                assert!(f
                    .store
                    .inbox_mark_sending(&c.attempt.attempt_id, 12)
                    .unwrap());
                f.store
                    .inbox_receipt(&c.attempt.attempt_id, &ReceiptOutcome::Landed, 13)
                    .unwrap();
            }
            AttemptPhase::Abandoned => {
                assert!(f.store.inbox_abandon(&c.attempt.attempt_id, 12).unwrap());
            }
        }
        f = f.reopen();
        let recovered = f.store.inbox_recover_attempts(14).unwrap();
        match phase {
            AttemptPhase::Claimed | AttemptPhase::Ready => {
                assert!(recovered.is_empty());
                assert_eq!(f.item(&id).state, ItemState::Pending);
                assert_eq!(
                    f.store.inbox_commit_bytes(&bytes).unwrap(),
                    BytesReply::Refused
                );
                assert!(!f
                    .store
                    .inbox_mark_sending(&c.attempt.attempt_id, 15)
                    .unwrap());
            }
            AttemptPhase::Sending => {
                assert_eq!(recovered.len(), 1);
                assert_eq!(recovered[0].bytes.as_ref(), Some(&bytes.bytes));
                assert_eq!(recovered[0].sending_at_ms, Some(12));
                assert_eq!(
                    f.store.inbox_commit_bytes(&bytes).unwrap(),
                    BytesReply::Refused
                );
                assert!(!f.store.inbox_abandon(&c.attempt.attempt_id, 15).unwrap());
            }
            AttemptPhase::Settled => {
                assert!(recovered.is_empty());
                assert_eq!(f.item(&id).state, ItemState::Landed);
                assert!(!f.store.inbox_abandon(&c.attempt.attempt_id, 15).unwrap());
            }
            AttemptPhase::Abandoned => {
                assert!(recovered.is_empty());
                assert_eq!(f.item(&id).state, ItemState::Pending);
                assert!(!f
                    .store
                    .inbox_mark_sending(&c.attempt.attempt_id, 15)
                    .unwrap());
            }
        }
    }
}

fn room_member(f: &Fixture) {
    f.conn.execute("INSERT INTO room_members(room_id,harness,session_id,agent_id,role,rsvp,created_at,updated_at,member_key)
        VALUES('room-a','pi','session-a','head-a','member','accepted',1,1,'agent:6:head-a')",[]).unwrap();
}
fn room_post(f: &Fixture, seq: i64, text: &str) {
    f.conn
        .execute(
            "INSERT INTO room_events(room_id,seq,kind,author_kind,body_json,created_at)
        VALUES('room-a',?1,'post','agent',?2,1)",
            params![seq, json!({"text":text}).to_string()],
        )
        .unwrap();
}
fn fold_source() -> Value {
    json!({"room_fold":{"room_id":"room-a","agent_id":"head-a","generation":7}})
}

fn room_delivery(f: &Fixture) -> (i64, i64, Option<String>) {
    f.conn
        .query_row(
            "SELECT inbox_delivered_seq,inbox_claimed_through_seq,inbox_claimed_attempt_id
        FROM room_members WHERE room_id='room-a' AND agent_id='head-a'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap()
}

#[test]
fn fold_claim_freezes_unread_bodies_and_reserves_the_member_interval_once() {
    let f = Fixture::new();
    room_member(&f);
    room_post(&f, 1, "original");
    room_post(&f, 2, "also original");
    let id = f.post_source("fold", Attention::Wake, fold_source(), false, None, None);
    let c = f.claim(std::slice::from_ref(&id), 10);
    assert_eq!(c.folds[0].fold.generation, 7);
    assert_eq!(c.folds[0].posts.len(), 2);
    assert_eq!(
        room_delivery(&f),
        (0, 2, Some(c.attempt.attempt_id.clone()))
    );
    room_post(&f, 3, "later");
    f.conn
        .execute("UPDATE room_members SET ack_cursor=3", [])
        .unwrap();
    let stored: String = f
        .conn
        .query_row(
            "SELECT fold_snapshot_json FROM inbox_attempt_member WHERE attempt_id=?1",
            [&c.attempt.attempt_id],
            |r| r.get(0),
        )
        .unwrap();
    let stored: FoldSnapshot = serde_json::from_str(&stored).unwrap();
    assert_eq!(stored, c.folds[0]);
    assert_eq!(stored.posts[0].body, json!({"text":"original"}));
    assert_eq!(
        f.store
            .inbox_commit_bytes(&f.bytes(&c, std::slice::from_ref(&id), 11))
            .unwrap(),
        BytesReply::Ready
    );
    assert!(f
        .store
        .inbox_mark_sending(&c.attempt.attempt_id, 12)
        .unwrap());
    f.store
        .inbox_receipt(&c.attempt.attempt_id, &ReceiptOutcome::Landed, 13)
        .unwrap();
    assert_eq!(
        f.conn
            .query_row("SELECT count(*) FROM inbox_fold_post", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0,
        "interval reservations do not allocate per-post rows"
    );
    assert_eq!(room_delivery(&f), (2, 0, None));
    assert_eq!(
        f.conn
            .query_row("SELECT ack_cursor FROM room_members", [], |row| row
                .get::<_, i64>(0))
            .unwrap(),
        3
    );
}

#[test]
fn fold_outcomes_settle_hold_or_release_the_reserved_interval() {
    #[derive(Clone, Copy, Debug)]
    enum Outcome {
        Landed,
        Unknown,
        Unsent,
        Obsolete,
        Undeliverable,
        Abandoned,
    }
    for outcome in [
        Outcome::Landed,
        Outcome::Unknown,
        Outcome::Unsent,
        Outcome::Obsolete,
        Outcome::Undeliverable,
        Outcome::Abandoned,
    ] {
        let f = Fixture::new();
        room_member(&f);
        for seq in 1..=3 {
            room_post(&f, seq, &"x".repeat(9 * 1024));
        }
        let id = f.post_source("fold", Attention::Wake, fold_source(), false, None, None);
        let c = f.claim(std::slice::from_ref(&id), 10);
        assert_eq!(c.folds[0].posts.len(), 1);
        assert_eq!(c.folds[0].posts[0].seq, 3);
        assert_eq!(c.folds[0].covered_through_seq, 3);
        assert_eq!(c.folds[0].omitted_from_seq, 1);
        assert_eq!(c.folds[0].omitted_through_seq, 2);
        assert_eq!(
            room_delivery(&f),
            (0, 3, Some(c.attempt.attempt_id.clone()))
        );
        let mut bytes = f.bytes(&c, std::slice::from_ref(&id), 11);
        match outcome {
            Outcome::Landed => {
                assert_eq!(
                    f.store.inbox_commit_bytes(&bytes).unwrap(),
                    BytesReply::Ready
                );
                assert!(f
                    .store
                    .inbox_mark_sending(&c.attempt.attempt_id, 12)
                    .unwrap());
                f.store
                    .inbox_receipt(&c.attempt.attempt_id, &ReceiptOutcome::Landed, 13)
                    .unwrap();
            }
            Outcome::Unknown => {
                assert_eq!(
                    f.store.inbox_commit_bytes(&bytes).unwrap(),
                    BytesReply::Ready
                );
                assert!(f
                    .store
                    .inbox_mark_sending(&c.attempt.attempt_id, 12)
                    .unwrap());
                f.store
                    .inbox_receipt(&c.attempt.attempt_id, &ReceiptOutcome::Unknown, 13)
                    .unwrap();
            }
            Outcome::Unsent => {
                assert_eq!(
                    f.store.inbox_commit_bytes(&bytes).unwrap(),
                    BytesReply::Ready
                );
                assert!(f
                    .store
                    .inbox_mark_sending(&c.attempt.attempt_id, 12)
                    .unwrap());
                f.store
                    .inbox_receipt(
                        &c.attempt.attempt_id,
                        &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
                        13,
                    )
                    .unwrap();
            }
            Outcome::Obsolete => {
                f.conn.execute("DELETE FROM room_members", []).unwrap();
                assert_eq!(
                    f.store.inbox_commit_bytes(&bytes).unwrap(),
                    BytesReply::Abandoned
                );
            }
            Outcome::Undeliverable => {
                bytes.members[0].render_failed = true;
                assert_eq!(
                    f.store.inbox_commit_bytes(&bytes).unwrap(),
                    BytesReply::Abandoned
                );
            }
            Outcome::Abandoned => {
                assert!(f.store.inbox_abandon(&c.attempt.attempt_id, 13).unwrap());
            }
        }
        assert_eq!(
            f.conn
                .query_row("SELECT count(*) FROM inbox_fold_post", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0,
            "{outcome:?}"
        );
        if matches!(outcome, Outcome::Obsolete) {
            continue;
        }
        let pending: Vec<String> = f
            .conn
            .prepare("SELECT item_id FROM inbox_item WHERE state='pending'")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        match outcome {
            Outcome::Landed => {
                assert_eq!(room_delivery(&f), (3, 0, None));
                assert!(
                    pending.is_empty(),
                    "landing must not mint a summarized-history remainder"
                );
            }
            Outcome::Unknown => {
                assert_eq!(
                    room_delivery(&f),
                    (0, 3, Some(c.attempt.attempt_id.clone()))
                );
                assert!(pending.is_empty());
                room_post(&f, 4, "Sample later post");
                let later =
                    f.post_source("later", Attention::Wake, fold_source(), false, None, None);
                assert_eq!(
                    f.store.inbox_claim(&f.request(&[later], 20)).unwrap(),
                    ClaimReply::NothingClaimable
                );
                f.store
                    .inbox_receipt(&c.attempt.attempt_id, &ReceiptOutcome::Landed, 21)
                    .unwrap();
                assert_eq!(
                    room_delivery(&f),
                    (3, 0, None),
                    "a late landing settles only the original interval"
                );
            }
            Outcome::Unsent | Outcome::Abandoned => {
                assert_eq!(room_delivery(&f), (0, 0, None));
                assert_eq!(pending, vec![id.clone()]);
                let retry = f.send(std::slice::from_ref(&id), 20);
                assert_eq!(
                    retry.folds, c.folds,
                    "an unsent interval is retryable without losing its history"
                );
                f.store
                    .inbox_receipt(&retry.attempt.attempt_id, &ReceiptOutcome::Landed, 21)
                    .unwrap();
                assert_eq!(room_delivery(&f), (3, 0, None));
            }
            Outcome::Undeliverable => {
                assert_eq!(room_delivery(&f), (0, 0, None));
                assert!(
                    pending.is_empty(),
                    "a failed renderer does not mint another broken notice"
                );
                room_post(&f, 4, "Sample later post");
                let later =
                    f.post_source("later", Attention::Wake, fold_source(), false, None, None);
                let retry = f.send(&[later], 20);
                assert_eq!(
                    retry.folds[0].covered_from_seq, 1,
                    "failed rendering must not advance delivery"
                );
                assert_eq!(retry.folds[0].covered_through_seq, 4);
                f.store
                    .inbox_receipt(&retry.attempt.attempt_id, &ReceiptOutcome::Landed, 21)
                    .unwrap();
                assert_eq!(room_delivery(&f), (4, 0, None));
            }
            Outcome::Obsolete => unreachable!(),
        }
    }
}

#[test]
fn oversize_latest_fold_post_is_alone_and_late_landing_settles_original_interval() {
    let f = Fixture::new();
    room_member(&f);
    room_post(&f, 1, "Sample older ordinary post");
    let oversized = "x".repeat(17 * 1024);
    room_post(&f, 2, &oversized);
    let id = f.post_source("fold", Attention::Wake, fold_source(), false, None, None);
    let c = f.send(std::slice::from_ref(&id), 10);
    assert_eq!(c.folds[0].posts.len(), 1);
    assert_eq!(c.folds[0].posts[0].seq, 2);
    assert_eq!(c.folds[0].posts[0].body["text"], oversized);
    assert_eq!(c.folds[0].omitted_from_seq, 1);
    assert_eq!(c.folds[0].omitted_through_seq, 1);
    f.store
        .inbox_receipt(
            &c.attempt.attempt_id,
            &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
            11,
        )
        .unwrap();
    assert_eq!(room_delivery(&f), (0, 0, None));
    room_post(&f, 3, "Sample newer post");
    f.store
        .inbox_receipt(&c.attempt.attempt_id, &ReceiptOutcome::Landed, 12)
        .unwrap();
    assert_eq!(room_delivery(&f), (2, 0, None));
    let pending = f.store.inbox_pending_items(&head()).unwrap();
    assert_eq!(
        pending.len(),
        1,
        "only the genuinely newer post needs a remainder"
    );
    assert_ne!(pending[0].item_id, id);
    assert_eq!(pending[0].source["room_fold"]["generation"], 3);
    let newer = f.send(&[pending[0].item_id.clone()], 13);
    assert_eq!(
        newer.folds[0]
            .posts
            .iter()
            .map(|post| post.seq)
            .collect::<Vec<_>>(),
        vec![3]
    );
    f.store
        .inbox_receipt(&c.attempt.attempt_id, &ReceiptOutcome::Landed, 14)
        .unwrap();
    assert_eq!(
        room_delivery(&f),
        (2, 3, Some(newer.attempt.attempt_id.clone()))
    );
    f.store
        .inbox_receipt(&newer.attempt.attempt_id, &ReceiptOutcome::Landed, 15)
        .unwrap();
    assert_eq!(room_delivery(&f), (3, 0, None));
    assert_eq!(
        f.conn
            .query_row(
                "SELECT count(*) FROM inbox_item WHERE state='pending'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
}

#[test]
fn stale_fold_landing_frees_the_newer_snapshot_before_posting_its_remainder() {
    for ready in [false, true] {
        let f = Fixture::new();
        room_member(&f);
        room_post(&f, 1, "old");
        let id = f.post_source("fold", Attention::Wake, fold_source(), false, None, None);
        let old = f.send(std::slice::from_ref(&id), 10);
        f.store
            .inbox_receipt(
                &old.attempt.attempt_id,
                &ReceiptOutcome::Unsent(ReturnCause::Unblocked),
                11,
            )
            .unwrap();
        room_post(&f, 2, "new");
        let new = f.claim(std::slice::from_ref(&id), 12);
        assert_eq!(new.folds[0].posts.len(), 2);
        if ready {
            assert_eq!(
                f.store
                    .inbox_commit_bytes(&f.bytes(&new, std::slice::from_ref(&id), 13))
                    .unwrap(),
                BytesReply::Ready
            );
        }
        f.store
            .inbox_receipt(&old.attempt.attempt_id, &ReceiptOutcome::Landed, 14)
            .unwrap();
        assert_eq!(
            f.conn
                .query_row(
                    "SELECT count(*) FROM inbox_fold_post WHERE state='reserved'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            0
        );
        let pending: Vec<String> = f
            .conn
            .prepare("SELECT item_id FROM inbox_item WHERE state='pending'")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(pending.len(), 1);
        let remainder = f.claim(&pending, 15);
        assert_eq!(
            remainder.folds[0]
                .posts
                .iter()
                .map(|p| p.seq)
                .collect::<Vec<_>>(),
            vec![2]
        );
    }
}

#[test]
fn running_worker_uses_persisted_binding_epoch_and_never_observes_head_dnd() {
    let f = Fixture::new();
    f.conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,task_state,status_snapshot,session_id,time_created,time_updated)
        VALUES('worker','parent','/test','test','running','running','worker-session',1,1)",[]).unwrap();
    f.conn.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,created_at,updated_at)
        VALUES('0123456789abcdef0123456789abcdef','worker',7,'broca','worker','worker-session',1,1)",[]).unwrap();
    f.conn
        .execute(
            "INSERT INTO inbox_dnd_layer VALUES('user_fleet','',1000,1,1)",
            [],
        )
        .unwrap();
    let target = InboxTarget::Worker("worker".into());
    let id = f
        .store
        .inbox_insert(
            &InboxContext::core("test", Attention::Wake),
            &target,
            &Notice::new("worker", Content::text("work"), Attention::Wake),
            &[],
            1,
        )
        .unwrap()
        .unwrap()
        .item_id
        .unwrap();
    let mut request = f.request(std::slice::from_ref(&id), 10);
    request.target = target;
    request.expected_residence_epoch = 6;
    request.observation.idle = false;
    request.observation.capabilities = json!({"steer":true});
    assert_eq!(
        f.store.inbox_claim(&request).unwrap(),
        ClaimReply::EpochMismatch
    );
    request.expected_residence_epoch = 7;
    request.observation.capabilities = json!({});
    assert_eq!(
        f.store.inbox_claim(&request).unwrap(),
        ClaimReply::Unavailable
    );
    assert_eq!(f.item(&id).state, ItemState::Pending);
    request.observation.capabilities = json!({"steer":true});
    let ClaimReply::Claimed(c) = f.store.inbox_claim(&request).unwrap() else {
        panic!("worker held by head DND")
    };
    assert_eq!(c.attempt.residence_epoch, 7);
    assert_eq!(c.attempt.address["session"], "worker-session");
    assert_eq!(c.items.len(), 1);
}

#[test]
fn unsupported_modes_and_unanchored_claims_create_no_attempt() {
    let f = Fixture::new();
    let wake = f.post("wake", Attention::Wake);
    let ride = f.post("ride", Attention::Ride);
    let silent = f.post("silent", Attention::Silent);
    assert_eq!(
        f.store
            .inbox_claim(&f.request(&[ride.clone(), silent], 10))
            .unwrap(),
        ClaimReply::NothingClaimable
    );
    let mut req = f.request(std::slice::from_ref(&wake), 10);
    f.conn
        .execute("UPDATE agent SET residence_harness='broca'", [])
        .unwrap();
    assert_eq!(f.store.inbox_claim(&req).unwrap(), ClaimReply::Unavailable);
    f.conn
        .execute("UPDATE agent SET residence_harness='opencode'", [])
        .unwrap();
    req.observation.idle = false;
    assert_eq!(f.store.inbox_claim(&req).unwrap(), ClaimReply::Unavailable);
    f.conn
        .execute("UPDATE agent SET residence_harness='pi'", [])
        .unwrap();
    req.trigger = ClaimTrigger::Ride;
    req.observation.idle = true;
    req.candidate_ids = vec![ride];
    assert_eq!(f.store.inbox_claim(&req).unwrap(), ClaimReply::Unavailable);
    assert_eq!(
        f.conn
            .query_row("SELECT count(*) FROM inbox_attempt", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn overlapping_fold_editions_choose_the_delivery_order_anchor_and_do_not_double_reserve() {
    let f = Fixture::new();
    room_member(&f);
    room_post(&f, 1, "one post");
    let ride = f.post_source(
        "older-fold",
        Attention::Ride,
        fold_source(),
        false,
        None,
        None,
    );
    let wake = f.post_source(
        "newer-fold",
        Attention::Wake,
        fold_source(),
        false,
        None,
        None,
    );
    let c = f.claim(&[ride.clone(), wake.clone()], 10);
    assert_eq!(
        c.items
            .iter()
            .map(|i| i.item_id.clone())
            .collect::<Vec<_>>(),
        vec![wake]
    );
    assert_eq!(c.folds.len(), 1);
    assert_eq!(c.folds[0].posts.len(), 1);
    assert_eq!(f.item(&ride).state, ItemState::Pending);
    assert_eq!(
        f.store.inbox_claim(&f.request(&[ride], 11)).unwrap(),
        ClaimReply::NothingClaimable
    );
}

#[test]
fn room_fold_reserved_elsewhere_is_not_retired_as_read_in_room() {
    let f = Fixture::new();
    room_member(&f);
    room_post(&f, 1, "still unread");
    let first = f.post_source(
        "first-fold",
        Attention::Wake,
        fold_source(),
        false,
        None,
        None,
    );
    let held = f.claim(&[first], 10);
    let waiting = f.post_source(
        "waiting-fold",
        Attention::Wake,
        fold_source(),
        false,
        None,
        None,
    );
    f.conn
        .execute(
            "UPDATE inbox_item SET family='room_post' WHERE item_id=?1",
            [&waiting],
        )
        .unwrap();
    f.store.inbox_sweep_stranded(11).unwrap();
    assert_eq!(f.item(&waiting).state, ItemState::Pending);
    assert_eq!(
        f.store
            .inbox_claim(&f.request(std::slice::from_ref(&waiting), 11))
            .unwrap(),
        ClaimReply::NothingClaimable
    );
    assert_eq!(f.item(&waiting).state, ItemState::Pending);
    assert!(f.store.inbox_abandon(&held.attempt.attempt_id, 12).unwrap());
    let claimed = f.claim(&[waiting], 13);
    assert_eq!(
        claimed.folds[0]
            .posts
            .iter()
            .map(|p| p.seq)
            .collect::<Vec<_>>(),
        vec![1]
    );
}
