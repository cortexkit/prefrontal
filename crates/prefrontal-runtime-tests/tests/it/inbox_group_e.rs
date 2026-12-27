//! Group (e) of the move to the inbox: flow digests, flow owner notices,
//! flow-template expiry, external events (late results), and schedules.
//! New items are filed inside each producer's own
//! transaction with run- or attempt-scoped keys; refusals follow the
//! core-internal rules; adoption covers every (e) legacy source exactly once
//! per unit, with custody units adopted as unconfirmed and settled through
//! the adoption-settlement event; and the legacy planner no longer composes
//! (e)'s kinds.

use cortexkit_role_agent_inbox::{post::Attention, read::ItemState};
use prefrontal_core_store::{
    dev_descriptor,
    inbox::*,
    open_migrated_for_tests,
    wake_delivery::{ClaimWakeDeliveryInput, CreateWakeFireInput},
    wake_policy::{UrgencyAction, WakeSourceKind},
    AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};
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

    /// A legacy wake fire of an (e) kind, as the legacy producers wrote it.
    #[allow(clippy::too_many_arguments)]
    fn fire(
        &self,
        agent: &str,
        kind: &str,
        source_key: &str,
        input_key: &str,
        machine: serde_json::Value,
        origin_flow: Option<(&str, i64)>,
        replace_key: Option<&str>,
        prose: &str,
    ) -> String {
        let (origin_id, origin_version): (Option<String>, Option<i64>) = match origin_flow {
            Some((id, version)) => (Some(id.into()), Some(version)),
            None => (None, None),
        };
        let kind_parsed: WakeSourceKind = match kind {
            "flow" => WakeSourceKind::Flow,
            "external_event" => WakeSourceKind::ExternalEvent,
            "schedule" => WakeSourceKind::Schedule,
            other => panic!("unknown (e) kind {other}"),
        };
        // Legacy flow rows always carry their version and action clamp.
        let (origin_version, requested_action, action_cap) = match kind {
            "flow" => (
                Some(origin_version.unwrap_or(1)),
                Some(UrgencyAction::Wake),
                Some(UrgencyAction::Wake),
            ),
            _ => (origin_version, None, None),
        };
        let input = CreateWakeFireInput {
            agent_id: agent.into(),
            source_kind: kind_parsed,
            origin_flow_id: origin_id,
            origin_flow_version: origin_version,
            claimed_kind: None,
            requested_action,
            action_cap,
            source_key: source_key.into(),
            input_key: input_key.into(),
            episode_key: None,
            user_prose: prose.into(),
            machine_value: machine,
            delivery_directory: None,
            delivery_action: UrgencyAction::Wake,
            due_at: NOW,
            created_at: NOW,
        };
        let fire = self.store.enqueue_wake_fire(&input).unwrap();
        if let Some(replace_key) = replace_key {
            self.conn
                .execute(
                    "UPDATE wake_fire SET replace_key=?2 WHERE fire_id=?1",
                    params![fire.fire_id, replace_key],
                )
                .unwrap();
        }
        fire.fire_id
    }

    /// Claim `fire` into legacy effect `effect` the way the legacy wake path
    /// did: the fire is stamped delivered and acked together and the effect
    /// is recorded as `sent_pending`.
    fn legacy_claim(&self, fire: &str, effect: &str, session: &str) {
        super::inbox_group_f::legacy_claim(
            &self.conn,
            &ClaimWakeDeliveryInput {
                fire_ids: vec![fire.into()],
                effect_id: effect.into(),
                payload_hash: "a".repeat(64),
                target_session: session.into(),
                owner_provider: "pi-plugin:session".into(),
                intent_epoch: 0,
                transport: "pi_plugin_session".into(),
                payload_json: json!({"parts":[{"type":"text","text":"legacy prompt"}]}).to_string(),
                claimed_at: NOW,
            },
        );
    }

    fn superseded(&self, fire: &str) -> bool {
        self.conn
            .query_row(
                "SELECT superseded_at IS NOT NULL FROM wake_fire WHERE fire_id=?1",
                [fire],
                |r| r.get(0),
            )
            .unwrap()
    }

    fn set_intent(&self, effect: &str, status: &str) {
        self.conn
            .execute(
                "UPDATE effect_intent SET status=?2, settled_at=CASE WHEN ?2 IN ('completed','superseded','terminal') THEN ?3 ELSE NULL END WHERE effect_id=?1",
                params![effect, status, NOW + 1],
            )
            .unwrap();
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
fn adoption_discards_legacy_digests_and_health_notices_but_keeps_other_units() {
    let f = Fixture::new();
    f.head("head", "opencode", "session-head");
    let digest_machine = json!({"title": "Board", "body": "nudge", "data": {}, "links": []});
    // One unclaimed fire per kind: each becomes one pending item.
    let unclaimed = [
        f.fire(
            "head", "flow", "flow:flow-a", "flow-a:run-1:0", digest_machine,
            Some(("flow-a", 1)), None, "",
        ),
        f.fire(
            "head", "flow", "flow:flow-a",
            &json!(["flow.owner_notice", "flow-a:ep1:failing"]).to_string(),
            json!({"title": "Flow health", "body": "flow-a v1 failing"}),
            Some(("flow-a", 1)), Some("flow-health:abc"), "",
        ),
        f.fire(
            "head", "flow", "flow:watch-1", "template-expiry:watch-1:3",
            json!({"title": "Your tpl watch expired without firing: x", "body": ""}),
            Some(("watch-1", 1)), None, "",
        ),
        f.fire(
            "head", "external_event", "tool-provider:prov",
            &json!(["prov", prefrontal_core::module_name!("reserved:", ""), "pf:rec9", "e9"]).to_string(),
            json!({"provider": "prov", "tool": "t", "call_key": "pf:rec9", "event_id": "e9", "kind": "result", "result": {}}),
            None, None, "a late result",
        ),
        f.fire(
            "head", "schedule", "sched-1", "sched-1:100:chash",
            json!({"prompt": "stretch"}), None, None, "stretch",
        ),
    ];
    // One claimed unit whose intent never sent: adopted pending at once.
    let claimed = f.fire(
        "head",
        "flow",
        "flow:flow-a",
        "flow-a:run-2:0",
        json!({"title": "B", "body": "b", "data": {}, "links": []}),
        Some(("flow-a", 1)),
        None,
        "",
    );
    f.legacy_claim(&claimed, "legacy-not-sent", "session-head");
    f.set_intent("legacy-not-sent", "not_sent");
    // One claimed unit already in custody: adopted unconfirmed, fires kept.
    let custody = f.fire(
        "head",
        "schedule",
        "sched-1",
        "sched-1:200:chash",
        json!({"prompt": "later"}),
        None,
        None,
        "later",
    );
    f.legacy_claim(&custody, "legacy-custody", "session-head");
    let report = f.store.inbox_adopt_group_e(NOW + 1).unwrap();
    assert_eq!(report.adopted, 4);
    assert_eq!(report.unresolved, 0);
    assert!(f.pending("flow_digest").is_empty());
    assert!(f.pending("flow_owner_notice").is_empty());
    for family in ["flow_template_expiry", "external_event", "schedule"] {
        assert_eq!(f.pending(family).len(), 1, "{family}");
    }
    // The custody unit is unconfirmed and still owns its delivery.
    let custody_items: Vec<_> = f
        .items("schedule")
        .into_iter()
        .filter(|item| item.state == ItemState::Unconfirmed)
        .collect();
    assert_eq!(custody_items.len(), 1);
    assert_eq!(
        custody_items[0].legacy_effect_id.as_deref(),
        Some("legacy-custody")
    );
    assert!(
        !f.superseded(&custody),
        "custody fires stay for the legacy path"
    );
    // Every other fire is superseded; a second boot adopts nothing.
    for fire in unclaimed.iter().chain([&claimed]) {
        assert!(f.superseded(fire), "{fire}");
    }
    let report = f.store.inbox_adopt_group_e(NOW + 2).unwrap();
    assert_eq!(report.adopted, 0);
}
#[test]
fn heads_claim_adopted_e_items_on_both_harnesses() {
    let f = Fixture::new();
    f.head("head-op", "opencode", "session-op");
    f.head("head-pi", "pi", "session-pi");
    // Legacy fires in the old shape adopt into inbox items (the production
    // planner no longer composes them; see the planner unit test).
    let external_machine = json!({"provider": "prov", "tool": "t", "call_key": "pf:rec9", "event_id": "e9", "kind": "result", "result": {}});
    for (agent, kind, key, input_key, machine, origin) in [
        (
            "head-op",
            "schedule",
            "sched-op",
            "sched-op:100:chash",
            json!({"prompt":"op"}),
            None,
        ),
        (
            "head-pi",
            "schedule",
            "sched-1",
            "sched-1:100:chash",
            json!({"prompt": "p"}),
            None,
        ),
        (
            "head-pi",
            "external_event",
            "tool-provider:prov",
            "[\"prov\",\"reserved:prefrontal-core\",\"pf:rec9\",\"e9\"]",
            external_machine,
            None,
        ),
    ] {
        f.fire(agent, kind, key, input_key, machine, origin, None, "old");
    }
    // The inbox has one pending item per unit, claimed by each head.
    f.store.inbox_adopt_group_e(NOW + 1).unwrap();
    for agent in ["head-op", "head-pi"] {
        let ids: Vec<String> = f
            .conn
            .prepare(
                "SELECT item_id FROM inbox_item WHERE target_id=?1 AND state='pending' ORDER BY insert_seq",
            )
            .unwrap()
            .query_map([agent], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        let expected = if agent == "head-op" { 1 } else { 2 };
        assert_eq!(ids.len(), expected, "{agent}");
        let claim = f.claim(InboxTarget::Head(agent.into()), ids, NOW + 2);
        assert_eq!(claim.items.len(), expected, "{agent}");
    }
}
#[test]
fn unsettled_legacy_consent_intents_adopt_once_and_still_settle() {
    let f = Fixture::new();
    f.head("owner", "opencode", "session-owner");
    // An unsettled direct consent intent adopts unconfirmed.
    f.conn
        .execute(
            "INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,payload_json,status,created_at) VALUES('consent-install-notice-k1','prompt_session','session-owner','prov',0,?1,'sent_pending',1)",
            [json!({"parts": [{"type": "text", "text": "<system-reminder>\nhello\n</system-reminder>"}]}).to_string()],
        )
        .unwrap();
    let report = f.store.inbox_adopt_group_e(NOW + 1).unwrap();
    assert_eq!(report.adopted, 1);
    assert!(f.pending("flow_owner_notice").is_empty());
    let unconfirmed: Vec<_> = f
        .items("flow_owner_notice")
        .into_iter()
        .filter(|item| item.state == ItemState::Unconfirmed)
        .collect();
    assert_eq!(unconfirmed.len(), 1);
    assert_eq!(
        unconfirmed[0].legacy_effect_id.as_deref(),
        Some("consent-install-notice-k1")
    );
    let report = f.store.inbox_adopt_group_e(NOW + 2).unwrap();
    assert_eq!(report.adopted, 0);
    // The adopted intent settles through the adoption-settlement event.
    f.set_intent("consent-install-notice-k1", "completed");
    let changed = f.store.inbox_reconcile_adopted_group_e(NOW + 3).unwrap();
    assert_eq!(changed, 1);
    let landed: Vec<_> = f
        .items("flow_owner_notice")
        .into_iter()
        .filter(|item| item.state == ItemState::Landed)
        .collect();
    assert_eq!(landed.len(), 1);
}
#[test]
fn first_delivery_after_boot_carries_only_post_cutover_items_for_a_lagging_target() {
    // A target whose legacy bookkeeping lags far behind must never receive items
    // the legacy path had already delivered, or anything created before the
    // cutover. Adoption retires the finished work instead of adopting it, so
    // the first delivery after boot carries only post-cutover items.
    let f = Fixture::new();
    f.head("lagging", "opencode", "session-lagging");
    f.head("clean", "opencode", "session-clean");
    // Ancient bookkeeping: the legacy path finished this work at the epoch,
    // long before the cutover.
    let stale = 1;
    let mut stale_fires = Vec::new();
    // One delivered fire per kind, each settled by its own legacy intent.
    let digest = f.fire(
        "lagging",
        "flow",
        "flow:flow-a",
        "flow-a:old-run:0",
        json!({"title": "Old", "body": "old", "data": {}, "links": []}),
        Some(("flow-a", 1)),
        None,
        "old digest",
    );
    f.legacy_claim(&digest, "legacy-digest-done", "session-lagging");
    f.set_intent("legacy-digest-done", "completed");
    let health = f.fire(
        "lagging",
        "flow",
        "flow:flow-a",
        &json!(["flow.owner_notice", "flow-a:old-ep:failing"]).to_string(),
        json!({"title": "Flow health", "body": "old failing"}),
        Some(("flow-a", 1)),
        Some("flow-health:old"),
        "old health",
    );
    f.legacy_claim(&health, "legacy-health-done", "session-lagging");
    f.set_intent("legacy-health-done", "completed");
    let expiry = f.fire(
        "lagging",
        "flow",
        "flow:watch-old",
        "template-expiry:watch-old:1",
        json!({"title": "Your tpl watch expired without firing: old", "body": ""}),
        Some(("watch-old", 1)),
        None,
        "old expiry",
    );
    f.legacy_claim(&expiry, "legacy-expiry-done", "session-lagging");
    f.set_intent("legacy-expiry-done", "completed");
    let external = f.fire(
        "lagging", "external_event", "tool-provider:prov",
        &json!(["prov", prefrontal_core::module_name!("reserved:", ""), "pf:rec-old", "e-old"]).to_string(),
        json!({"provider": "prov", "tool": "t", "call_key": "pf:rec-old", "event_id": "e-old", "kind": "result", "result": {}}),
        None, None, "old result",
    );
    f.legacy_claim(&external, "legacy-external-done", "session-lagging");
    f.set_intent("legacy-external-done", "completed");
    let schedule = f.fire(
        "lagging",
        "schedule",
        "sched-old",
        "sched-old:100:cold",
        json!({"prompt": "old"}),
        None,
        None,
        "old schedule",
    );
    f.legacy_claim(&schedule, "legacy-schedule-done", "session-lagging");
    f.set_intent("legacy-schedule-done", "completed");
    // A delivered fire whose intent retention already pruned: nothing settles
    // it, and adoption must not resurrect it either.
    let pruned = f.fire(
        "lagging",
        "flow",
        "flow:flow-a",
        "flow-a:pruned-run:0",
        json!({"title": "Pruned", "body": "p", "data": {}, "links": []}),
        Some(("flow-a", 1)),
        None,
        "pruned digest",
    );
    f.legacy_claim(&pruned, "legacy-pruned", "session-lagging");
    f.conn
        .execute(
            "DELETE FROM effect_intent WHERE effect_id='legacy-pruned'",
            [],
        )
        .unwrap();
    stale_fires.extend([digest, health, expiry, external, schedule, pruned]);
    f.conn
        .execute(
            "INSERT INTO effect_intent(effect_id,effect_type,target_session,owner_provider,intent_epoch,payload_json,status,settled_at,created_at) VALUES('consent-install-notice-old','prompt_session','session-lagging','prov',0,'{}','completed',2,1)",
            [],
        )
        .unwrap();
    // Age all of the legacy bookkeeping far behind the cutover.
    f.conn
        .execute(
            "UPDATE wake_fire SET created_at=?1, delivered_at=?1, acked_at=?1 WHERE superseded_at IS NULL",
            [stale],
        )
        .unwrap();
    // Adoption adopts nothing: every legacy unit is finished.
    let report = f.store.inbox_adopt_group_e(NOW).unwrap();
    assert_eq!(report.adopted, 0, "finished legacy work is never adopted");
    for fire in &stale_fires {
        assert!(f.superseded(fire), "{fire}: finished fires retire");
    }
    // Post-cutover inserts file items for both heads.
    f.digest(
        "flow-a",
        1,
        "run-new-lagging",
        0,
        "lagging",
        "wake",
        "New",
        "new",
        None,
        NOW + 10,
    )
    .unwrap();
    f.digest(
        "flow-b",
        1,
        "run-new-clean",
        0,
        "clean",
        "wake",
        "New",
        "new",
        None,
        NOW + 10,
    )
    .unwrap();
    // The first delivery carries only the post-cutover items.
    for agent in ["lagging", "clean"] {
        let ids: Vec<String> = f
            .conn
            .prepare(
                "SELECT item_id FROM inbox_item WHERE target_id=?1 AND state='pending' ORDER BY insert_seq",
            )
            .unwrap()
            .query_map([agent], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        assert_eq!(ids.len(), 1, "{agent}");
        let claim = f.claim(InboxTarget::Head(agent.into()), ids, NOW + 11);
        assert_eq!(claim.items.len(), 1, "{agent}");
        let source = &claim.items[0].source;
        let key = source
            .get("input_key")
            .and_then(|key| key.as_str())
            .unwrap_or("");
        assert!(
            key.contains("run-new"),
            "{agent}: first delivery carries only post-cutover items, got {key}"
        );
    }
}

#[test]
fn first_delivery_after_boot_adopts_only_undelivered_legacy_units() {
    // A target with many delivered, acked and superseded legacy fires and a few
    // undelivered ones adopts only the undelivered ones, and the first claim
    // carries only those. Finished units are retired, never adopted, no matter
    // how old they are.
    let f = Fixture::new();
    f.head("lagging", "opencode", "session-lagging");
    let stale = 1;
    let mut finished: Vec<String> = Vec::new();
    // Three delivered units per subfamily, each settled by its own completed
    // legacy intent.
    for i in 0..3 {
        let digest = f.fire(
            "lagging",
            "flow",
            "flow:flow-a",
            &format!("flow-a:delivered-digest-{i}:0"),
            json!({"title": "Old", "body": "old", "data": {}, "links": []}),
            Some(("flow-a", 1)),
            None,
            "old digest",
        );
        f.legacy_claim(
            &digest,
            &format!("legacy-digest-done-{i}"),
            "session-lagging",
        );
        f.set_intent(&format!("legacy-digest-done-{i}"), "completed");
        finished.push(digest);
        let health = f.fire(
            "lagging",
            "flow",
            "flow:flow-a",
            &json!(["flow.owner_notice", format!("flow-a:delivered-owner-{i}")]).to_string(),
            json!({"title": "Flow health", "body": "old failing"}),
            Some(("flow-a", 1)),
            Some("flow-health:old"),
            "old health",
        );
        f.legacy_claim(
            &health,
            &format!("legacy-health-done-{i}"),
            "session-lagging",
        );
        f.set_intent(&format!("legacy-health-done-{i}"), "completed");
        finished.push(health);
        let expiry = f.fire(
            "lagging",
            "flow",
            "flow:watch-old",
            &format!("template-expiry:watch-old:{i}"),
            json!({"title": "Your tpl watch expired without firing: old", "body": ""}),
            Some(("watch-old", 1)),
            None,
            "old expiry",
        );
        f.legacy_claim(
            &expiry,
            &format!("legacy-expiry-done-{i}"),
            "session-lagging",
        );
        f.set_intent(&format!("legacy-expiry-done-{i}"), "completed");
        finished.push(expiry);
        let external = f.fire(
            "lagging", "external_event", "tool-provider:prov",
            &json!(["prov", prefrontal_core::module_name!("reserved:", ""), format!("pf:rec-delivered-{i}"), format!("delivered-old-{i}")]).to_string(),
            json!({"provider": "prov", "tool": "t", "call_key": format!("pf:rec-delivered-{i}"), "event_id": format!("delivered-old-{i}"), "kind": "result", "result": {}}),
            None, None, "old result",
        );
        f.legacy_claim(
            &external,
            &format!("legacy-external-done-{i}"),
            "session-lagging",
        );
        f.set_intent(&format!("legacy-external-done-{i}"), "completed");
        finished.push(external);
        let schedule = f.fire(
            "lagging",
            "schedule",
            &format!("sched-delivered-{i}"),
            &format!("sched-delivered-{i}:100:cold"),
            json!({"prompt": "old"}),
            None,
            None,
            "old schedule",
        );
        f.legacy_claim(
            &schedule,
            &format!("legacy-schedule-done-{i}"),
            "session-lagging",
        );
        f.set_intent(&format!("legacy-schedule-done-{i}"), "completed");
        finished.push(schedule);
    }
    // One acked-only fire per subfamily: acked without delivered and without
    // a legacy intent (the wake-fire CHECK keeps delivered_at and effect_id
    // null together). The retire predicate treats acked like delivered.
    let mut acked: Vec<String> = Vec::new();
    for (kind, key, input, machine, origin) in [
        (
            "flow",
            "flow:flow-a",
            "flow-a:acked-digest:0".to_string(),
            json!({"title": "Old", "body": "old", "data": {}, "links": []}),
            Some(("flow-a", 1)),
        ),
        (
            "flow",
            "flow:flow-a",
            json!(["flow.owner_notice", "flow-a:acked-owner"]).to_string(),
            json!({"title": "Flow health", "body": "old"}),
            Some(("flow-a", 1)),
        ),
        (
            "flow",
            "flow:watch-old",
            "template-expiry:watch-old:99".to_string(),
            json!({"title": "Your tpl watch expired without firing: old", "body": ""}),
            Some(("watch-old", 1)),
        ),
        (
            "external_event",
            "tool-provider:prov",
            json!([
                "prov",
                prefrontal_core::module_name!("reserved:", ""),
                "pf:rec-acked",
                "acked-old"
            ])
            .to_string(),
            json!({"provider": "prov", "tool": "t", "call_key": "pf:rec-acked", "event_id": "acked-old", "kind": "result", "result": {}}),
            None,
        ),
        (
            "schedule",
            "sched-acked",
            "sched-acked:100:cold".to_string(),
            json!({"prompt": "old"}),
            None,
        ),
    ] {
        let fire = f.fire("lagging", kind, key, &input, machine, origin, None, "old");
        f.conn
            .execute(
                "UPDATE wake_fire SET acked_at=?2 WHERE fire_id=?1",
                params![fire, NOW],
            )
            .unwrap();
        acked.push(fire);
    }
    // One already-superseded fire per subfamily: never read by adoption.
    let mut superseded: Vec<String> = Vec::new();
    for (kind, key, input, machine, origin) in [
        (
            "flow",
            "flow:flow-a",
            "flow-a:superseded-digest:0".to_string(),
            json!({"title": "Old", "body": "old", "data": {}, "links": []}),
            Some(("flow-a", 1)),
        ),
        (
            "flow",
            "flow:flow-a",
            json!(["flow.owner_notice", "flow-a:superseded-owner"]).to_string(),
            json!({"title": "Flow health", "body": "old"}),
            Some(("flow-a", 1)),
        ),
        (
            "flow",
            "flow:watch-old",
            "template-expiry:watch-old:100".to_string(),
            json!({"title": "Your tpl watch expired without firing: old", "body": ""}),
            Some(("watch-old", 1)),
        ),
        (
            "external_event",
            "tool-provider:prov",
            json!([
                "prov",
                prefrontal_core::module_name!("reserved:", ""),
                "pf:rec-superseded",
                "superseded-old"
            ])
            .to_string(),
            json!({"provider": "prov", "tool": "t", "call_key": "pf:rec-superseded", "event_id": "superseded-old", "kind": "result", "result": {}}),
            None,
        ),
        (
            "schedule",
            "sched-superseded",
            "sched-superseded:100:cold".to_string(),
            json!({"prompt": "old"}),
            None,
        ),
    ] {
        let fire = f.fire("lagging", kind, key, &input, machine, origin, None, "old");
        f.conn
            .execute(
                "UPDATE wake_fire SET superseded_at=?2 WHERE fire_id=?1",
                params![fire, NOW],
            )
            .unwrap();
        superseded.push(fire);
    }
    // Age all finished work far behind the cutover; age must not resurrect it.
    for fire in finished.iter().chain(acked.iter()) {
        f.conn
            .execute(
                "UPDATE wake_fire SET created_at=?2 WHERE fire_id=?1",
                params![fire, stale],
            )
            .unwrap();
    }
    f.conn
        .execute(
            "UPDATE wake_fire SET created_at=?1 WHERE superseded_at IS NOT NULL",
            [stale],
        )
        .unwrap();
    f.conn.execute("UPDATE wake_fire SET delivered_at=?1, acked_at=?1 WHERE superseded_at IS NULL AND delivered_at IS NOT NULL", [stale]).unwrap();
    f.conn
        .execute(
            "UPDATE wake_fire SET acked_at=?1 WHERE delivered_at IS NULL AND acked_at IS NOT NULL",
            [stale],
        )
        .unwrap();
    // A few undelivered fires, current: one per subfamily, each adopted once.
    let undelivered_digest = f.fire(
        "lagging",
        "flow",
        "flow:flow-a",
        "flow-a:undelivered-digest:0",
        json!({"title": "New", "body": "new", "data": {}, "links": []}),
        Some(("flow-a", 1)),
        None,
        "",
    );
    let undelivered_owner = f.fire(
        "lagging",
        "flow",
        "flow:flow-a",
        &json!(["flow.owner_notice", "flow-a:undelivered-owner"]).to_string(),
        json!({"title": "Flow health", "body": "new failing"}),
        Some(("flow-a", 1)),
        Some("flow-health:new"),
        "",
    );
    let undelivered_expiry = f.fire(
        "lagging",
        "flow",
        "flow:watch-new",
        "template-expiry:watch-new:1",
        json!({"title": "Your new watch expired without firing: x", "body": ""}),
        Some(("watch-new", 1)),
        None,
        "",
    );
    let undelivered_external = f.fire(
        "lagging", "external_event", "tool-provider:prov",
        &json!(["prov", prefrontal_core::module_name!("reserved:", ""), "pf:rec-new", "undelivered"]).to_string(),
        json!({"provider": "prov", "tool": "t", "call_key": "pf:rec-new", "event_id": "undelivered", "kind": "result", "result": {}}),
        None, None, "a new late result",
    );
    let undelivered_schedule = f.fire(
        "lagging",
        "schedule",
        "sched-new",
        "sched-new:200:cnew",
        json!({"prompt": "stretch"}),
        None,
        None,
        "stretch",
    );
    // Adoption takes only the undelivered units.
    let report = f.store.inbox_adopt_group_e(NOW).unwrap();
    assert_eq!(
        report.adopted, 3,
        "only the undelivered expiry, external event and schedule are adopted"
    );
    assert_eq!(report.unresolved, 0);
    for fire in finished.iter().chain(acked.iter()).chain(superseded.iter()) {
        assert!(
            f.superseded(fire),
            "{fire}: finished work retires, never adopted"
        );
    }
    assert!(f.pending("flow_digest").is_empty());
    assert!(f.pending("flow_owner_notice").is_empty());
    for fire in [
        undelivered_digest,
        undelivered_owner,
        undelivered_expiry,
        undelivered_external,
        undelivered_schedule,
    ] {
        assert!(f.superseded(&fire), "{fire}");
    }
    assert_eq!(f.pending("flow_template_expiry").len(), 1);
    assert_eq!(f.pending("external_event").len(), 1);
    assert_eq!(f.pending("schedule").len(), 1);
    // The first claim carries only the undelivered units: each family's
    // adopted item names its undelivered key, never a finished one.
    let ids: Vec<String> = f.conn.prepare("SELECT item_id FROM inbox_item WHERE target_id='lagging' AND state='pending' ORDER BY insert_seq").unwrap().query_map([], |r| r.get(0)).unwrap().collect::<Result<_, _>>().unwrap();
    assert_eq!(ids.len(), 3);
    let claim = f.claim(InboxTarget::Head("lagging".into()), ids, NOW + 1);
    assert_eq!(claim.items.len(), 3);
    let by_family = |family: &str| {
        claim
            .items
            .iter()
            .find(|i| i.family == family)
            .unwrap_or_else(|| panic!("missing {family}"))
    };
    assert_eq!(
        by_family("flow_template_expiry").source["instance_id"],
        json!("watch-new")
    );
    assert_eq!(
        by_family("external_event").source["entry_id"],
        json!("undelivered")
    );
    assert_eq!(
        by_family("schedule").source["input_key"],
        json!("sched-new:200:cnew")
    );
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
fn adoption_queries_use_the_group_e_index() {
    let f = Fixture::new();
    for (name, sql) in [
        ("fire groups", GROUP_E_FIRE_GROUPS_SQL),
        ("group fires", GROUP_E_GROUP_FIRES_SQL),
        ("retire delivered", GROUP_E_RETIRE_DELIVERED_SQL),
    ] {
        let lines = plan(&f.conn, sql);
        assert!(
            lines
                .iter()
                .any(|line| line.contains("wake_fire_group_e_open")),
            "{name} must use wake_fire_group_e_open: {lines:?}"
        );
        for line in &lines {
            // A scan is acceptable only over a partial index that holds just
            // the open work, never over a table or a whole-history index.
            assert!(
                !line.starts_with("SCAN")
                    || line == "SCAN CONSTANT ROW"
                    || line.ends_with("USING INDEX wake_fire_group_e_open"),
                "{name} scans more than the open work: {lines:?}"
            );
        }
    }
}
