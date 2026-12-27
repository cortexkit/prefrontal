//! Flow digests, owner notices, expiry, external results and schedules file inbox items.

use cortexkit_role_agent_inbox::{post::Attention, read::ItemState};
use prefrontal_core_store::{
    dev_descriptor,
    inbox::*,
    open_migrated_for_tests,
    wake_delivery::CreateWakeFireInput,
    wake_policy::{UrgencyAction, WakeSourceKind},
    AlfonsoCoreStore, ScratchDir,
};
use rusqlite::Connection;
use serde_json::json;
use std::sync::Arc;

const NOW: i64 = 1_000_000;

struct Fixture {
    _dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    conn: Connection,
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("inbox-group-e");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "inbox-group-e",
                dir.join("store.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        let conn = Connection::open(dir.join("store.sqlite")).unwrap();
        prefrontal_core_store::bus_peer::register_functions(&conn).unwrap();
        Self {
            _dir: dir,
            store,
            conn,
        }
    }

    fn head(&self, agent: &str, harness: &str, session: &str) {
        self.store
            .register_inbox_test_head(agent, harness, session)
            .unwrap();
    }

    fn items(&self, family: &str) -> Vec<InboxItem> {
        self.conn
            .prepare("SELECT item_id FROM inbox_item WHERE family=?1 ORDER BY insert_seq")
            .unwrap()
            .query_map([family], |r| r.get::<_, String>(0))
            .unwrap()
            .map(|id| self.store.inbox_get(&id.unwrap()).unwrap().unwrap())
            .collect()
    }

    fn pending(&self, family: &str) -> Vec<InboxItem> {
        self.items(family)
            .into_iter()
            .filter(|item| item.state == ItemState::Pending)
            .collect()
    }

    fn claim(&self, target: InboxTarget, ids: Vec<String>, now: i64) -> ClaimedInbox {
        match self
            .store
            .inbox_claim(&InboxClaim {
                target,
                candidate_ids: ids,
                trigger: ClaimTrigger::Wake,
                expected_residence_epoch: 1,
                observation: ActivityObservation {
                    boot_id: "boot".into(),
                    sequence: 1,
                    idle: true,
                    capabilities: json!({}),
                },
                ride_only_ids: vec![],
                now_ms: now,
            })
            .unwrap()
        {
            ClaimReply::Claimed(claimed) => claimed,
            other => panic!("expected a claim, got {other:?}"),
        }
    }
}

#[test]
fn manifest_rows_for_e_have_moved() {
    use prefrontal_core_module::inbox::manifest::{self, Status};
    let rows = manifest::rows();
    for family in [
        "flow_digest",
        "flow_owner_notice",
        "flow_template_expiry",
        "external_event",
        "schedule",
        "runner_head_refresh",
    ] {
        let row = rows.iter().find(|r| r.family == family).unwrap();
        assert_eq!(row.status, Status::Moved, "{family}");
    }
}
impl Fixture {
    /// Commit a sink digest through the real producer op.
    fn digest(
        &self,
        flow: &str,
        version: i64,
        run: &str,
        position: u64,
        agent: &str,
        action: &str,
        title: &str,
        body: &str,
        replace_key: Option<&str>,
        due_at: i64,
    ) -> Result<serde_json::Value, prefrontal_core_module::flow_sinks::SinkError> {
        let mut request = json!({
            "flow_id": flow, "flow_version": version, "run_id": run,
            "call_position": position, "agent": agent, "action": action,
            "due_at": due_at, "created_at": due_at,
            "item": {"title": title, "body": body, "data": {}, "links": []},
        });
        if let Some(key) = replace_key {
            request["replace_key"] = json!(key);
        }
        let holder = prefrontal_core_module::status_line::StatusLineHolder::default();
        prefrontal_core_module::flow_sinks::dispatch_test(
            &self.store,
            &holder,
            Some("reserved:basal"),
            "sink.digest",
            request,
            due_at.max(0) as u64,
        )
    }
}

/// The notice body, whether the item carries text or a template that renders
/// stored text.
fn notice_text(item: &InboxItem) -> String {
    use cortexkit_role_agent_inbox::post::Content;
    match &item.notice.content {
        Content::Text(text) => text.text.clone(),
        Content::Template(content) => content
            .template
            .slots
            .get("text")
            .and_then(|text| text.as_str())
            .unwrap_or("")
            .to_owned(),
    }
}
#[test]
fn digest_filed_in_the_sink_commit_with_the_flow_as_delegated_source() {
    let f = Fixture::new();
    f.head("owner", "opencode", "session-owner");
    let reply = f
        .digest(
            "flow-a",
            1,
            "run-1",
            0,
            "owner",
            "wake",
            "Board",
            "nudge",
            Some("board-nudge"),
            NOW,
        )
        .unwrap();
    assert_eq!(reply["disposition"], "stored");
    let items = f.pending("flow_digest");
    assert_eq!(items.len(), 1);
    let item = &items[0];
    assert_eq!(item.delegated_source, "flow-a");
    assert_eq!(item.principal, "reserved:basal");
    assert_eq!(
        item.notice.idempotency_key,
        "flow_digest:flow-a:flow-a:run-1:0"
    );
    assert_eq!(item.notice.replace_key.as_deref(), Some("board-nudge"));
    assert!(notice_text(item).starts_with("Board\n"));
    // A second digest under a different flow with the same replace key is
    // a different namespace: one flow cannot replace another flow's item.
    f.digest(
        "flow-b",
        1,
        "run-9",
        0,
        "owner",
        "wake",
        "Other",
        "x",
        Some("board-nudge"),
        NOW,
    )
    .unwrap();
    assert_eq!(f.pending("flow_digest").len(), 2);
    // A newer edition under the same flow and replace key retires the older
    // pending one, keeping the stronger attention.
    f.digest(
        "flow-a",
        1,
        "run-2",
        1,
        "owner",
        "wake",
        "Board",
        "nudge2",
        Some("board-nudge"),
        NOW,
    )
    .unwrap();
    let pending = f.pending("flow_digest");
    assert_eq!(pending.len(), 2);
    assert!(pending.iter().any(|i| i.delegated_source == "flow-b"));
    let flow_a: Vec<_> = pending
        .iter()
        .filter(|i| i.delegated_source == "flow-a")
        .collect();
    assert_eq!(flow_a.len(), 1);
    assert!(notice_text(&flow_a[0]).contains("nudge2"));
}
#[test]
fn owner_health_notice_filed_in_its_commit_with_replace() {
    use prefrontal_core_store::flow_owner_notice::OwnerNoticeTarget;
    let f = Fixture::new();
    f.head("owner", "opencode", "session-owner");
    f.conn.execute_batch("INSERT INTO flow_template_instance(flow_id,template,version,agent_id,expires_at,seq,state) VALUES('flow-a','fixture',1,'owner',9999999999999,1,'live')").unwrap();
    let notice_id = "flow-a:ep1:failing";
    let input = |body: &str| CreateWakeFireInput {
        agent_id: "owner".into(),
        source_kind: WakeSourceKind::Flow,
        origin_flow_id: Some("flow-a".into()),
        origin_flow_version: Some(1),
        claimed_kind: None,
        requested_action: Some(UrgencyAction::Wake),
        action_cap: Some(UrgencyAction::Wake),
        source_key: "flow:flow-a".into(),
        input_key: json!(["flow.owner_notice", notice_id]).to_string(),
        episode_key: None,
        user_prose: String::new(),
        machine_value: json!({"title": "Flow health", "body": body, "data": {}, "links": []}),
        delivery_directory: None,
        delivery_action: UrgencyAction::Wake,
        due_at: NOW,
        created_at: NOW,
    };
    assert_eq!(
        f.store
            .commit_flow_owner_notice(notice_id, &input("flow-a v1 has failed"), None, NOW)
            .unwrap(),
        OwnerNoticeTarget::Accepted
    );
    let items = f.pending("flow_owner_notice");
    assert_eq!(items.len(), 1);
    let item = &items[0];
    assert_eq!(
        item.notice.replace_key.as_deref(),
        Some("flow_health:flow-a")
    );
    assert_eq!(
        item.notice.idempotency_key,
        "flow_owner_notice:flow-a:ep1:failing"
    );
    assert!(notice_text(item).contains("flow-a v1 has failed"));
    // A newer health edition replaces the pending one.
    let notice_id2 = "flow-a:ep2:failing";
    let input2 = CreateWakeFireInput {
        input_key: json!(["flow.owner_notice", notice_id2]).to_string(),
        machine_value: json!({"title": "Flow health", "body": "flow-a v1 recovered", "data": {}, "links": []}),
        ..input("unused")
    };
    assert_eq!(
        f.store
            .commit_flow_owner_notice(notice_id2, &input2, None, NOW + 1)
            .unwrap(),
        OwnerNoticeTarget::Accepted
    );
    let items = f.pending("flow_owner_notice");
    assert_eq!(items.len(), 1);
    assert!(notice_text(&items[0]).contains("recovered"));
}
#[test]
fn template_expiry_filed_when_the_watch_expires() {
    use prefrontal_core_store::flow_templates::{InstanceEvent, InstanceRecord};
    let f = Fixture::new();
    f.head("owner", "opencode", "session-owner");
    let applied = f
        .store
        .flow_template_apply_event(
            InstanceEvent::Expired,
            &InstanceRecord {
                flow_id: "watch-1".into(),
                template: "nightly".into(),
                version: 1,
                agent_id: "owner".into(),
                expires_at: Some(NOW - 1),
                seq: 3,
                params: None,
                next_fire_at_ms: None,
                fire_is_due: false,
            },
            NOW,
        )
        .unwrap();
    assert!(applied);
    let items = f.pending("flow_template_expiry");
    assert_eq!(items.len(), 1);
    let item = &items[0];
    assert_eq!(
        item.notice.idempotency_key,
        "flow_template_expiry:watch-1:3"
    );
    assert!(notice_text(item).contains("nightly"));
    assert!(notice_text(item).contains("expired without firing"));
    assert_eq!(item.notice.attention, Attention::Ride);
}
#[test]
fn late_result_filed_when_its_relay_record_closes() {
    use cortexkit_role_tool_provider::late_results::LateResultsReply;
    let f = Fixture::new();
    f.head("head", "opencode", "session-head");
    f.conn
        .execute(
            "INSERT INTO relay_record(id,provider,tool,context_json,request_json,outcome,open,created_at) VALUES('rec1','prov','browser_use',?1,'{}','held',1,1)",
            [json!({
                "session": "session-head", "harness": "opencode",
                "project_root": "/proj",
                "facts": {"agentProjectId": "head"},
            })
            .to_string()],
        )
        .unwrap();
    let reply: LateResultsReply = serde_json::from_value(json!({
        "entries": [{
            "kind": "result", "owner": "o", "ref": "r", "scope_epoch": 0,
            "custodian": prefrontal_core::module_name!("reserved:", ""), "call_key": "pf:rec1",
            "event_id": "e1", "settled_at": 2,
            "result": {"outcome": "reply", "replyJson": "{}"},
        }],
        "cursor": {"provider_incarnation": "test-inc", "seq": 1},
        "more": false,
    }))
    .unwrap();
    let applied = f.store.apply_late_results("prov", &reply, NOW).unwrap();
    assert_eq!(applied.len(), 1);
    let items = f.pending("external_event");
    assert_eq!(items.len(), 1);
    let item = &items[0];
    assert_eq!(item.notice.idempotency_key, "external_event:rec1:e1");
    assert_eq!(item.delegated_source, "external_event");
    // A replayed provider delivery replays the first item instead of filing.
    let applied = f.store.apply_late_results("prov", &reply, NOW + 1).unwrap();
    assert_eq!(f.pending("external_event").len(), 1);
    let _ = applied;
}
#[test]
fn schedule_occurrence_filed_and_stamped_in_one_commit() {
    use prefrontal_core_store::wake_delivery::WakeScheduleFireOutcome;
    let f = Fixture::new();
    f.head("head", "opencode", "session-head");
    f.conn
        .execute(
            "INSERT INTO wake_schedule(schedule_id,scope_kind,scope_key,when_kind,when_expr,payload_kind,payload_json,created_by_kind,one_shot,created_by,created_at,updated_at,next_fire_at) VALUES('ws_0123456789abcdef','agent','head','instant','now','wake_prompt','{\"prompt\":\"stretch\"}','agent',1,'agent:head',1,1,100)",
            [],
        )
        .unwrap();
    let input = CreateWakeFireInput {
        agent_id: "head".into(),
        source_kind: WakeSourceKind::Schedule,
        origin_flow_id: None,
        origin_flow_version: None,
        claimed_kind: None,
        requested_action: None,
        action_cap: None,
        source_key: "ws_0123456789abcdef".into(),
        input_key: "ws_0123456789abcdef:100:cedition".into(),
        episode_key: None,
        user_prose: "stretch".into(),
        machine_value: json!({"prompt": "stretch"}),
        delivery_directory: Some("/proj".into()),
        delivery_action: UrgencyAction::Wake,
        due_at: 100,
        created_at: 100,
    };
    let outcome = f
        .store
        .enqueue_due_wake_schedule_fire("ws_0123456789abcdef", 100, 100, Some(200), &input)
        .unwrap();
    let item_id = match outcome {
        WakeScheduleFireOutcome::Fired(item_id) => item_id,
        WakeScheduleFireOutcome::NotDue => panic!("the due occurrence fires"),
    };
    assert!(!item_id.is_empty());
    let item = f.store.inbox_get(&item_id).unwrap().unwrap();
    assert_eq!(item.family, "schedule");
    assert_eq!(item.principal, "head");
    assert_eq!(item.delegated_source, "schedule");
    assert_eq!(
        item.notice.idempotency_key,
        "schedule:ws_0123456789abcdef:100:cedition"
    );
    assert_eq!(
        item.notice.replace_key.as_deref(),
        Some("schedule:ws_0123456789abcdef:100")
    );
    // The occurrence is stamped fired in the same commit.
    let stamped: Option<i64> = f
        .conn
        .query_row(
            "SELECT next_fire_at FROM wake_schedule WHERE schedule_id='ws_0123456789abcdef'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stamped, Some(200));
    // A retry of the same occurrence is not due again.
    let retry = f
        .store
        .enqueue_due_wake_schedule_fire("ws_0123456789abcdef", 100, 100, Some(200), &input)
        .unwrap();
    assert!(matches!(
        retry,
        prefrontal_core_store::wake_delivery::WakeScheduleFireOutcome::NotDue
    ));
}
#[test]
fn refusals_follow_the_core_internal_rules() {
    let f = Fixture::new();
    f.head("owner", "opencode", "session-owner");
    // The flow digest carries a non-core principal: the 65th pending item
    // from one flow to one target fails the commit, and the flow retries.
    for run in 0..64 {
        f.digest(
            "flow-a",
            1,
            &format!("run-{run}"),
            0,
            "owner",
            "wake",
            "t",
            "b",
            None,
            NOW,
        )
        .unwrap();
    }
    assert_eq!(f.pending("flow_digest").len(), 64);
    let refused = f.digest(
        "flow-a", 1, "run-over", 0, "owner", "wake", "t", "b", None, NOW,
    );
    assert!(refused.is_err(), "the 65th pending digest fails its commit");
    assert_eq!(f.pending("flow_digest").len(), 64);
    // The refusal is retryable: after one item is claimed, the same digest
    // commits and nothing was lost.
    let head = InboxTarget::Head("owner".into());
    let ids: Vec<String> = f
        .pending("flow_digest")
        .into_iter()
        .take(1)
        .map(|item| item.item_id)
        .collect();
    f.claim(head, ids, NOW + 1);
    f.digest(
        "flow-a", 1, "run-over", 0, "owner", "wake", "t", "b", None, NOW,
    )
    .unwrap();
    assert_eq!(f.pending("flow_digest").len(), 64);
}
#[test]
fn core_over_limit_alarms_and_files_while_long_text_is_bounded() {
    let f = Fixture::new();
    f.head("head", "opencode", "session-head");
    // Core notices still file over the limit. The transition at 65 is the
    // alarm, rather than one duplicate alarm for every subsequent item.
    for n in 0..68 {
        f.store
            .insert_owner_direct_notice_for_session(
                "session-head",
                format!("owner-{n}"),
                "Watch installed.".into(),
                "flow watch".into(),
                json!({"notice": n}),
                NOW,
            )
            .unwrap();
    }
    assert_eq!(f.pending("flow_owner_notice").len(), 68);
    let alarms = || {
        f.conn.query_row(
        "SELECT count(*) FROM inbox_alarm WHERE kind='flow_owner_notice_pending_over_limit'",
        [],
        |r| r.get::<_, i64>(0),
    ).unwrap()
    };
    assert_eq!(alarms(), 1, "the backlog has one alarm per crossing");
    f.claim(
        InboxTarget::Head("head".into()),
        f.pending("flow_owner_notice")
            .into_iter()
            .take(4)
            .map(|item| item.item_id)
            .collect(),
        NOW + 1,
    );
    assert_eq!(f.pending("flow_owner_notice").len(), 64);
    f.store
        .insert_owner_direct_notice_for_session(
            "session-head",
            "owner-next-crossing".into(),
            "Watch installed.".into(),
            "flow watch".into(),
            json!({"notice": "next"}),
            NOW + 2,
        )
        .unwrap();
    assert_eq!(alarms(), 2, "crossing the limit again raises a fresh alarm");
    // A schedule prompt that exceeds the cap is filed as a bounded
    // excerpt that names where to read the full source; the pull path
    // still reads the whole prompt.
    f.conn
        .execute(
            "INSERT INTO wake_schedule(schedule_id,scope_kind,scope_key,when_kind,when_expr,payload_kind,payload_json,created_by_kind,one_shot,created_by,created_at,updated_at,next_fire_at) VALUES('ws_ffffffffffffffff','agent','head','instant','now','wake_prompt','{}','agent',1,'agent:head',1,1,200)",
            [],
        )
        .unwrap();
    let big_prompt = "y".repeat(20_000);
    let big_input = CreateWakeFireInput {
        agent_id: "head".into(),
        source_kind: WakeSourceKind::Schedule,
        origin_flow_id: None,
        origin_flow_version: None,
        claimed_kind: None,
        requested_action: None,
        action_cap: None,
        source_key: "ws_ffffffffffffffff".into(),
        input_key: "ws_ffffffffffffffff:200:cbig".into(),
        episode_key: None,
        user_prose: big_prompt.clone(),
        machine_value: json!({"prompt": "big"}),
        delivery_directory: None,
        delivery_action: UrgencyAction::Wake,
        due_at: 200,
        created_at: 200,
    };
    f.store
        .enqueue_due_wake_schedule_fire("ws_ffffffffffffffff", 200, 200, None, &big_input)
        .unwrap();
    let item = f.pending("schedule").pop().unwrap();
    assert!(notice_text(&item).len() < big_prompt.len());
    assert!(notice_text(&item).contains("the schedule ws_ffffffffffffffff"));
    assert!(item.source["full_text"]
        .as_str()
        .unwrap()
        .contains(&big_prompt));
}

#[test]
fn native_digests_are_claimed_on_both_head_harnesses() {
    let f = Fixture::new();
    for harness in ["opencode", "pi"] {
        let agent = format!("head-{harness}");
        let session = format!("session-{harness}");
        let run = format!("run-{harness}");
        f.head(&agent, harness, &session);
        f.digest(
            "flow-a",
            1,
            &run,
            0,
            &agent,
            "wake",
            "New",
            "new",
            None,
            NOW + 10,
        )
        .unwrap();
        let items: Vec<_> = f
            .pending(FLOW_DIGEST)
            .into_iter()
            .filter(|item| item.target == InboxTarget::Head(agent.clone()))
            .collect();
        assert_eq!(items.len(), 1, "{agent}");
        let claim = f.claim(
            InboxTarget::Head(agent),
            vec![items[0].item_id.clone()],
            NOW + 11,
        );
        assert_eq!(claim.items.len(), 1);
        assert!(claim.items[0].source["input_key"]
            .as_str()
            .unwrap()
            .contains(&run));
    }
}

#[test]
fn digest_withdraw_and_replace_scope_to_their_flow() {
    use prefrontal_core_store::wake_delivery::FlowSinkCommitTiming;
    let f = Fixture::new();
    f.head("owner", "opencode", "session-owner");
    f.digest(
        "flow-a",
        1,
        "run-1",
        0,
        "owner",
        "wake",
        "A",
        "a",
        Some("shared-key"),
        NOW,
    )
    .unwrap();
    f.digest(
        "flow-b",
        1,
        "run-1",
        0,
        "owner",
        "wake",
        "B",
        "b",
        Some("shared-key"),
        NOW,
    )
    .unwrap();
    let mut timing = FlowSinkCommitTiming::default();
    // Withdrawing flow-a's key leaves flow-b's item alone.
    let authority = prefrontal_core_store::flow_install::FlowSinkAuthority::Basal {
        agent_id: Some("owner"),
        code_hash: None,
        basal_owned_scope: true,
    };
    let (reply, _) = f
        .store
        .withdraw_flow_digest_with_authority(
            "flow-a",
            1,
            "owner",
            "sink.digest:flow-a:run-1:0",
            "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
            "shared-key",
            NOW + 1,
            || Ok::<_, prefrontal_core_store::CoreStoreError>(json!({"disposition": "x"})),
            &mut timing,
            authority,
        )
        .unwrap();
    assert_eq!(reply["disposition"], "withdrawn");
    let remaining = f.pending("flow_digest");
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].delegated_source, "flow-b");
    // Withdrawing again reports not found; withdrawing a landed item reports
    // already delivered. A fresh request key avoids replaying the first
    // withdrawal's receipt.
    let (reply, _) = f
        .store
        .withdraw_flow_digest_with_authority(
            "flow-a",
            1,
            "owner",
            "sink.digest:flow-a:run-9:9",
            "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
            "shared-key",
            NOW + 2,
            || Ok::<_, prefrontal_core_store::CoreStoreError>(json!({"disposition": "x"})),
            &mut timing,
            authority,
        )
        .unwrap();
    assert_eq!(reply["disposition"], "not_found");
    let mut timing = FlowSinkCommitTiming::default();
    let (reply, _) = f
        .store
        .withdraw_flow_digest_with_authority(
            "flow-b",
            1,
            "owner",
            "sink.digest:flow-b:run-1:0",
            "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
            "no-such-key",
            NOW + 2,
            || Ok::<_, prefrontal_core_store::CoreStoreError>(json!({"disposition": "x"})),
            &mut timing,
            authority,
        )
        .unwrap();
    assert_eq!(reply["disposition"], "not_found");
}
