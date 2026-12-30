//! Store-level DND for the inbox: the three layers, the head-only gate, the
//! attested exemption, expiry ordering, the per-head episode intervals and the
//! effective-age helper. Layers are set through the store's own DND calls.

use cortexkit_role_agent_inbox::{
    post::{Attention, Content, Notice},
    read::ItemState,
};
use prefrontal_core_store::{
    dev_descriptor, flow_install::FlowBoardStamp, inbox::*, open_migrated_for_tests,
    AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::{json, Value};

const HOUR_MS: i64 = 60 * 60 * 1000;

struct Fixture {
    store: AlfonsoCoreStore,
    conn: Connection,
    dir: ScratchDir,
}

impl Fixture {
    fn new() -> Self {
        let dir = ScratchDir::new("inbox-dnd");
        let path = dir.join("store.sqlite");
        let store =
            open_migrated_for_tests(&dev_descriptor("inbox-dnd", path.to_string_lossy())).unwrap();
        let conn = Connection::open(path).unwrap();
        conn.pragma_update(None, "foreign_keys", "ON").unwrap();
        conn.execute("INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('test-machine','local','local')", []).unwrap();
        let f = Self { store, conn, dir };
        f.add_head("head-a", "project-a");
        f.add_head("head-b", "project-b");
        f.conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,task_state,status_snapshot,session_id,time_created,time_updated)
            VALUES('worker','parent','/test','test','running','running','worker-session',1,1)",[]).unwrap();
        f.conn.execute("INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,task_id,bound_session,created_at,updated_at)
            VALUES('0123456789abcdef0123456789abcdef','worker',7,'broca','worker','worker-session',1,1)",[]).unwrap();
        f
    }

    fn add_head(&self, id: &str, project: &str) {
        self.conn.execute("INSERT INTO agent(agent_id,name,tag,role,project_id,residence_machine_id,residence_harness,residence_address_json,residence_epoch,residence_state,created_at_ms,updated_at_ms)
            VALUES(?1,?1,'fixture','head',?2,'test-machine','pi','{\"connection_epoch\":1,\"generation\":1,\"project_root\":\"/tmp/fixture\",\"registration_id\":\"runner:thalamus-harness:session\",\"route\":\"runner\",\"session\":\"session\",\"v\":1}',1,'live',1,1)", params![id, project]).unwrap();
    }

    fn reopen(self) -> Self {
        let Self { store, conn, dir } = self;
        drop(store);
        let store = open_migrated_for_tests(&dev_descriptor(
            "inbox-dnd",
            dir.join("store.sqlite").to_string_lossy(),
        ))
        .unwrap();
        Self { store, conn, dir }
    }

    fn post_with(
        &self,
        context: InboxContext,
        target: &InboxTarget,
        key: &str,
        due: Option<i64>,
        data: Option<Value>,
    ) -> String {
        let mut notice = Notice::new(key, Content::text(key), Attention::Wake);
        notice.deliver_after_ms = due.map(|v| v as u64);
        notice.data = data.map(|value| {
            value
                .as_object()
                .cloned()
                .expect("notice data is an object")
        });
        self.store
            .inbox_insert(&context, target, &notice, &[], 1)
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    }

    fn post(&self, family: &str, key: &str) -> String {
        self.post_with(core(family), &head(), key, None, None)
    }

    fn request(&self, target: InboxTarget, ids: &[String], now: i64) -> InboxClaim {
        let worker = matches!(target, InboxTarget::Worker(_));
        InboxClaim {
            target,
            candidate_ids: ids.to_vec(),
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: if worker { 7 } else { 1 },
            observation: ActivityObservation {
                boot_id: "boot".into(),
                sequence: 1,
                idle: !worker,
                capabilities: if worker {
                    json!({"steer": true})
                } else {
                    json!({})
                },
            },
            ride_only_ids: vec![],
            now_ms: now,
        }
    }

    fn claim(&self, target: InboxTarget, ids: &[String], now: i64) -> ClaimReply {
        self.store
            .inbox_claim(&self.request(target, ids, now))
            .unwrap()
    }

    fn claimed_ids(&self, target: InboxTarget, ids: &[String], now: i64) -> Vec<String> {
        match self.claim(target, ids, now) {
            ClaimReply::Claimed(c) => {
                let mut ids = c.items.into_iter().map(|i| i.item_id).collect::<Vec<_>>();
                ids.sort();
                ids
            }
            other => panic!("expected a claim, got {other:?}"),
        }
    }

    fn set(&self, key: &DndLayerKey, until: i64, now: i64) -> DndSetReply {
        self.store.inbox_dnd_set(key, until, now).unwrap().unwrap()
    }

    fn bytes(&self, attempt_id: &str, ids: &[String], now: i64) -> BytesReply {
        self.store
            .inbox_commit_bytes(&BytesCommit {
                attempt_id: attempt_id.into(),
                members: ids
                    .iter()
                    .map(|id| RenderedMember {
                        item_id: id.clone(),
                        kept: true,
                        render_failed: false,
                        counted_only: false,
                    })
                    .collect(),
                bytes: b"bytes".to_vec(),
                bytes_hash: "hash".into(),
                wire_request: json!({"payload": "bytes"}),
                named_unconfirmed: vec![],
                ride_only_ids: vec![],
                now_ms: now,
            })
            .unwrap()
    }

    fn state(&self, id: &str) -> ItemState {
        self.store.inbox_get(id).unwrap().unwrap().state
    }

    fn releases(&self, agent: &str) -> Vec<(String, String, i64, Vec<String>)> {
        let rows = self
            .conn
            .prepare("SELECT release_id,state,episode_end_ms FROM inbox_release WHERE agent_id=?1 ORDER BY created_at_ms,release_id")
            .unwrap()
            .query_map([agent], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?, r.get::<_, i64>(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        rows.into_iter()
            .map(|(id, state, end)| {
                let members = self
                    .conn
                    .prepare("SELECT item_id FROM inbox_release_member WHERE release_id=?1 ORDER BY item_id")
                    .unwrap()
                    .query_map([&id], |r| r.get::<_, String>(0))
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<_>>>()
                    .unwrap();
                (id, state, end, members)
            })
            .collect()
    }

    fn spans(&self, agent: &str) -> Vec<(i64, Option<i64>)> {
        self.store
            .inbox_dnd_intervals(agent)
            .unwrap()
            .into_iter()
            .map(|i| (i.started_at_ms, i.ended_at_ms))
            .collect()
    }
}

fn head() -> InboxTarget {
    InboxTarget::Head("head-a".into())
}

fn worker() -> InboxTarget {
    InboxTarget::Worker("worker".into())
}

fn core(family: &str) -> InboxContext {
    InboxContext::core(family, Attention::Wake)
}

fn layers() -> [DndLayerKey; 3] {
    [
        DndLayerKey::UserFleet,
        DndLayerKey::UserAgent("head-a".into()),
        DndLayerKey::AgentSelf("head-a".into()),
    ]
}

fn assert_family_delivery_under_dnd(family: &str, passes: impl Fn(&DndLayerKey) -> bool) {
    for layer in layers() {
        let f = Fixture::new();
        let passes = passes(&layer);
        f.set(&layer, 1_000, 100);
        let id = if family == "flow_digest" {
            f.post_with(
                InboxContext::flow_sink(
                    "reserved:basal",
                    &FlowBoardStamp {
                        flow_id: "flow-a".into(),
                        flow_version: 1,
                        code_hash: "0".repeat(64),
                    },
                    Attention::Wake,
                )
                .with_source(json!({"currentness":{"kind":"basal_flow_digest"}}), false),
                &head(),
                family,
                None,
                None,
            )
        } else {
            f.post(family, family)
        };
        let listing = f.store.inbox_listing("head-a", 199).unwrap();
        let entry = listing
            .entries
            .iter()
            .find(|entry| entry.item.item_id == id)
            .unwrap();
        assert_eq!(entry.held, !passes, "{layer:?} {family}");
        let reply = f.claim(head(), &[id.clone()], 200);
        if passes {
            let ClaimReply::Claimed(claimed) = reply else {
                panic!("{family} must pass {layer:?}, got {reply:?}");
            };
            assert_eq!(claimed.items.len(), 1);
            assert_eq!(claimed.items[0].item_id, id);
            let attempt = &claimed.attempt.attempt_id;
            assert_eq!(
                f.bytes(attempt, std::slice::from_ref(&id), 201),
                BytesReply::Ready
            );
            assert!(f.store.inbox_mark_sending(attempt, 202).unwrap());
            f.store
                .inbox_receipt(attempt, &ReceiptOutcome::Landed, 203)
                .unwrap();
            assert_eq!(f.state(&id), ItemState::Landed);
        } else {
            assert!(
                matches!(reply, ClaimReply::NothingClaimable),
                "{family} must stay held by {layer:?}, got {reply:?}"
            );
            assert_eq!(f.state(&id), ItemState::Pending);
        }
        // Check the push first: a successful pull now satisfies this notice.
        let read = f.store.inbox_read_item("head-a", &id, 204).unwrap();
        if passes || matches!(layer, DndLayerKey::AgentSelf(_)) {
            assert!(
                matches!(read, InboxReadOutcome::Read { .. }),
                "{layer:?} {family}"
            );
        } else {
            assert_eq!(read, InboxReadOutcome::HeldByUserDnd, "{layer:?} {family}");
        }
    }
}

#[test]
fn worker_completion_from_earlier_work_only_passes_agent_dnd() {
    assert_family_delivery_under_dnd("worker_completion", |layer| {
        matches!(layer, DndLayerKey::AgentSelf(_))
    });
}

#[test]
fn sidekick_answer_from_earlier_work_only_passes_agent_dnd() {
    assert_family_delivery_under_dnd("sidekick_answer", |layer| {
        matches!(layer, DndLayerKey::AgentSelf(_))
    });
}

#[test]
fn the_persons_review_notes_pass_the_persons_dnd() {
    assert_family_delivery_under_dnd("review", |layer| {
        !matches!(layer, DndLayerKey::AgentSelf(_))
    });
}

#[test]
fn a_replacement_uses_its_own_delegation_start() {
    let f = Fixture::new();
    let layer = DndLayerKey::UserAgent("head-a".into());
    f.set(&layer, 1_000, 100);
    f.conn.execute(
        "INSERT INTO manager_task(background_task_id,task_state,status_snapshot,time_created,time_updated)
         VALUES('new-worker','running','running',105,105)", [],
    ).unwrap();
    let post = |task: &str, now: i64| {
        f.store
            .inbox_insert(
                &core("worker_completion").with_source(json!({"task_id":task}), false),
                &head(),
                &Notice::new(
                    format!("{task}-{now}"),
                    Content::text(task),
                    Attention::Wake,
                )
                .with_replace_key("report"),
                &[],
                now,
            )
            .unwrap()
            .unwrap()
            .item_id
            .unwrap()
    };
    let old = post("worker", 110);
    assert_eq!(
        f.claim(head(), std::slice::from_ref(&old), 111),
        ClaimReply::NothingClaimable
    );
    let new = post("new-worker", 120);
    assert_eq!(f.state(&old), ItemState::Retired);
    assert!(f.store.inbox_get(&new).unwrap().unwrap().dnd_exempt);
    let replacement = post("worker", 130);
    assert_eq!(f.state(&new), ItemState::Retired);
    assert_eq!(f.state(&replacement), ItemState::Pending);
    assert!(!f.store.inbox_get(&replacement).unwrap().unwrap().dnd_exempt);
    assert_eq!(
        f.claim(head(), std::slice::from_ref(&replacement), 131),
        ClaimReply::NothingClaimable
    );
}

#[test]
fn peer_message_stays_held_under_each_dnd_layer() {
    assert_family_delivery_under_dnd("peer_message", |_| false);
}

#[test]
fn flow_digest_stays_held_under_each_dnd_layer() {
    assert_family_delivery_under_dnd("flow_digest", |_| false);
}

#[test]
fn permission_unanswerable_stays_held_under_each_dnd_layer() {
    for layer in layers() {
        let f = Fixture::new();
        f.set(&layer, 1_000, 100);
        let id = f.post_with(
            core("ask_wake").with_source(json!({"permission_unanswerable": true}), false),
            &head(),
            "permission_unanswerable",
            None,
            None,
        );
        assert!(!f
            .store
            .inbox_get(&id)
            .unwrap()
            .unwrap()
            .passes_dnd(prefrontal_core_store::inbox::DndHold::AgentSelf));
        assert_eq!(
            f.claim(head(), std::slice::from_ref(&id), 200),
            ClaimReply::NothingClaimable,
            "{layer:?}"
        );
        f.store.inbox_dnd_clear(&layer, 300).unwrap();
        assert_eq!(f.releases("head-a")[0].3, vec![id]);
    }
}

#[test]
fn manifest_and_store_agree_on_family_dnd_exemptions() {
    use prefrontal_core_module::inbox::manifest::{self, Dnd};
    use std::collections::BTreeSet;

    let declared = manifest::rows()
        .into_iter()
        .filter(|row| {
            matches!(
                row.dnd,
                Dnd::ExemptBlockingQuestion | Dnd::ExemptDelegatedWork
            )
        })
        .map(|row| row.family)
        .collect::<BTreeSet<_>>();
    let enforced = DND_PASSING_FAMILIES
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    assert_eq!(declared, enforced);
    let delegated = manifest::rows()
        .into_iter()
        .filter(|row| row.dnd == Dnd::ExemptDelegatedWork)
        .map(|row| row.family)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        delegated,
        BTreeSet::from([
            "awaited_work_result",
            "worker_queue",
            "worker_scope_stop",
            "worker_completion",
            "delegated_worker_control",
            "records_set_back",
            "consult_completion",
            "campaign_notice",
            "sidekick_answer",
            "worker_stall_notice",
            "owned_execution_stall",
            "revival_notice",
            "launch_refusal_notice",
            "worktree_include_copy_notice",
            "broca_worker_notice",
            "follow_up_preflight_failure",
            "worker_notice",
            "sidekick_spend_pause",
        ])
    );
}

#[test]
fn unrelated_manifest_families_remain_dnd_held_by_name() {
    use prefrontal_core_module::inbox::manifest::{self, Dnd};
    use std::collections::BTreeSet;

    let held = manifest::rows()
        .into_iter()
        .filter(|row| row.dnd == Dnd::Held)
        .map(|row| row.family)
        .collect::<BTreeSet<_>>();
    assert_eq!(
        held,
        BTreeSet::from([
            // An ask the head agent itself put to the user, closing on silence
            // or a timeout, isn't delegated work, so it waits like other notices.
            "ask_auto_resolved",
            "peer_message",
            "room_post",
            "room_lifecycle",
            "flow_digest",
            "mail_notice",
            "flow_owner_notice",
            "flow_template_expiry",
            "runner_head_refresh",
            "external_event",
            "schedule",
            "parent_question_reminder",
            "undelivered_notice_followup",
            "board_correction_nudge",
            "reasoning_stop_nudge",
            "worktree_retention_notice",
            "spec_caller_notice",
            "spend_limit_reached",
            // Both tell what stopped on this computer; nothing waits for an answer.
            "computer_replacement_summary",
            "computer_restored",
            // Work that never reached a release was finished half a day ago or more.
            "unshipped_work",
            "room_board_proposal",
            // A message from a chat app is held like other notices.
            "chat_message",
        ])
    );
}

#[test]
fn each_of_three_layers_needs_a_future_until_ms_holds_the_head_and_is_replaced_by_a_reset() {
    for key in layers() {
        let f = Fixture::new();
        assert_eq!(
            f.store.inbox_dnd_set(&key, 10, 10).unwrap(),
            Err(DndRefusal::UntilNotInFuture),
            "{key:?}"
        );
        assert!(f.store.inbox_dnd_layers().unwrap().is_empty());
        let item = f.post("completion", "held");
        let first = f.set(&key, 1_000, 10);
        assert_eq!(first.replaced_until_ms, None);
        assert!(f.store.inbox_dnd_hold(&head()).unwrap().is_active());
        assert_eq!(
            f.claim(head(), std::slice::from_ref(&item), 20),
            ClaimReply::NothingClaimable,
            "{key:?} holds the head"
        );
        let again = f.set(&key, 2_000, 30);
        assert_eq!(again.replaced_until_ms, Some(1_000));
        assert!(again.started.is_empty(), "a reset opens no new episode");
        let stored = f.store.inbox_dnd_layers().unwrap();
        assert_eq!(stored.len(), 1);
        assert_eq!(
            (stored[0].key.clone(), stored[0].until_ms),
            (key.clone(), Some(2_000))
        );
        // The replaced deadline no longer ends the layer.
        f.store.inbox_dnd_commit_expiries(1_500).unwrap();
        assert!(
            f.store.inbox_dnd_hold(&head()).unwrap().is_active(),
            "{key:?}"
        );
        let cleared = f.store.inbox_dnd_clear(&key, 1_600).unwrap();
        assert!(cleared.cleared);
        assert!(!f.store.inbox_dnd_hold(&head()).unwrap().is_active());
        assert!(!f.store.inbox_dnd_clear(&key, 1_700).unwrap().cleared);
        // The held item is now a release member, so it waits for the release
        // claim rather than an ordinary one.
        let releases = f.releases("head-a");
        assert_eq!(releases.len(), 1);
        assert_eq!((releases[0].2, releases[0].3.clone()), (1_600, vec![item]));
    }
}

#[test]
fn effective_dnd_is_any_active_layer_and_ends_only_when_none_remains() {
    let f = Fixture::new();
    let [fleet, user, own] = layers();
    f.set(&fleet, 10_000, 10);
    f.set(&user, 10_000, 20);
    f.set(&own, 3_000, 30);
    assert_eq!(f.store.inbox_dnd_layers_for("head-a").unwrap().len(), 3);
    assert_eq!(f.store.inbox_dnd_layers_for("head-b").unwrap().len(), 1);
    for (key, now) in [(&fleet, 100), (&own, 200)] {
        let change = f.store.inbox_dnd_clear(key, now).unwrap();
        assert!(change.cleared);
        assert!(f.store.inbox_dnd_hold(&head()).unwrap().is_active());
    }
    assert_eq!(f.spans("head-a"), vec![(10, None)]);
    assert_eq!(f.spans("head-b"), vec![(10, Some(100))]);
    let change = f.store.inbox_dnd_clear(&user, 300).unwrap();
    assert_eq!(
        change
            .ended
            .iter()
            .map(|i| (i.agent_id.as_str(), i.ended_at_ms))
            .collect::<Vec<_>>(),
        vec![("head-a", Some(300))]
    );
    assert!(!f.store.inbox_dnd_hold(&head()).unwrap().is_active());
}

#[test]
fn attested_input_always_passes_and_earlier_delegated_work_waits_for_the_person() {
    for key in layers() {
        let f = Fixture::new();
        f.set(&key, 10_000, 5);
        let stamp = FlowBoardStamp {
            flow_id: "flow-a".into(),
            flow_version: 1,
            code_hash: "0".repeat(64),
        };
        let mut held = vec![
            f.post("peer_message", "peer"),
            f.post_with(
                InboxContext::flow_sink("reserved:basal", &stamp, Attention::Wake)
                    .with_source(json!({"currentness":{"kind":"basal_flow_digest"}}), false),
                &head(),
                "digest",
                None,
                None,
            ),
            f.post("self_reminder", "reminder"),
            f.post_with(
                core("legacy_wake").with_source(json!({"break_through": true}), false),
                &head(),
                "break-through",
                None,
                None,
            ),
            // Notice fields cannot claim an exemption: only the trusted context can.
            f.post_with(
                core("peer_message"),
                &head(),
                "claims-exemption",
                None,
                Some(json!({"dnd_exempt": true, "principal": "user", "via": "phone"})),
            ),
        ];
        let mut exempt = vec![
            f.post_with(
                core("user_phone").with_source(json!({"principal": "user", "via": "phone"}), true),
                &head(),
                "phone",
                None,
                None,
            ),
            f.post_with(
                core("ask_answer").with_source(json!({"ask_id": "ask-1", "owner": "head-a"}), true),
                &head(),
                "answer",
                None,
                None,
            ),
        ];
        let delegated = [
            f.post("worker_completion", "completion"),
            f.post("ask_wake", "question"),
            f.post("sidekick_answer", "sidekick"),
        ];
        if matches!(key, DndLayerKey::AgentSelf(_)) {
            exempt.extend(delegated);
        } else {
            held.extend(delegated);
        }
        exempt.sort();
        let all = held.iter().chain(&exempt).cloned().collect::<Vec<_>>();
        assert_eq!(f.claimed_ids(head(), &all, 10), exempt, "{key:?}");
        for id in &held {
            assert_eq!(f.state(id), ItemState::Pending, "{key:?} {id}");
        }
        f.store.inbox_dnd_clear(&key, 20).unwrap();
        // After the episode every held item is a release member, which proves the
        // DND gate, not currentness or due-ness, kept it back.
        let releases = f.releases("head-a");
        assert_eq!(releases.len(), 1, "{key:?}");
        let mut expected = held.clone();
        expected.sort();
        assert_eq!(releases[0].3, expected, "{key:?}");
    }
}

#[test]
fn fleet_dnd_does_not_hold_a_worker_but_holds_its_earlier_completion_to_the_head() {
    let f = Fixture::new();
    f.set(&DndLayerKey::UserFleet, 10_000, 5);
    assert!(!f.store.inbox_dnd_hold(&worker()).unwrap().is_active());
    let mut to_worker = vec![
        f.post_with(core("parent_answer"), &worker(), "answer", None, None),
        f.post_with(core("parent_steer"), &worker(), "steer", None, None),
    ];
    to_worker.sort();
    assert_eq!(f.claimed_ids(worker(), &to_worker, 10), to_worker);
    let completion = f.post("worker_completion", "completion");
    assert_eq!(
        f.claim(head(), std::slice::from_ref(&completion), 10),
        ClaimReply::NothingClaimable
    );
    assert_eq!(f.state(&completion), ItemState::Pending);
}

#[test]
fn items_in_flight_when_dnd_starts_still_land() {
    for key in layers() {
        let f = Fixture::new();
        let sending = f.post("completion", "sending");
        let ClaimReply::Claimed(first) = f.claim(head(), std::slice::from_ref(&sending), 10) else {
            panic!("claim")
        };
        let first = first.attempt.attempt_id;
        assert_eq!(
            f.bytes(&first, std::slice::from_ref(&sending), 10),
            BytesReply::Ready
        );
        assert!(f.store.inbox_mark_sending(&first, 10).unwrap());
        let claimed = f.post("completion", "claimed");
        let ClaimReply::Claimed(second) = f.claim(head(), std::slice::from_ref(&claimed), 11)
        else {
            panic!("claim")
        };
        let second = second.attempt.attempt_id;

        f.set(&key, 10_000, 20);

        f.store
            .inbox_receipt(&first, &ReceiptOutcome::Landed, 30)
            .unwrap();
        assert_eq!(f.state(&sending), ItemState::Landed, "{key:?}");
        assert_eq!(
            f.bytes(&second, std::slice::from_ref(&claimed), 30),
            BytesReply::Ready
        );
        assert!(f.store.inbox_mark_sending(&second, 30).unwrap());
        f.store
            .inbox_receipt(&second, &ReceiptOutcome::Landed, 40)
            .unwrap();
        assert_eq!(f.state(&claimed), ItemState::Landed, "{key:?}");
    }
}

#[test]
fn expiry_write_commits_at_until_ms_and_a_late_write_still_ends_the_episode_there() {
    let f = Fixture::new();
    let key = DndLayerKey::AgentSelf("head-a".into());
    f.set(&key, 100, 10);
    assert_eq!(f.store.inbox_dnd_next_expiry().unwrap(), Some(100));
    assert!(f
        .store
        .inbox_dnd_commit_expiries(99)
        .unwrap()
        .ended
        .is_empty());
    assert!(f.store.inbox_dnd_hold(&head()).unwrap().is_active());
    let change = f.store.inbox_dnd_commit_expiries(100).unwrap();
    assert_eq!(change.ended.len(), 1);
    assert!(!f.store.inbox_dnd_hold(&head()).unwrap().is_active());
    assert_eq!(f.store.inbox_dnd_next_expiry().unwrap(), None);

    f.set(&key, 200, 120);
    let change = f.store.inbox_dnd_commit_expiries(5_000).unwrap();
    assert_eq!(change.ended[0].ended_at_ms, Some(200));
    assert_eq!(f.spans("head-a"), vec![(10, Some(100)), (120, Some(200))]);
    // A clear of a layer whose expiry is already overdue ends at its until_ms.
    f.set(&key, 5_300, 5_100);
    let change = f.store.inbox_dnd_clear(&key, 6_000).unwrap();
    assert!(!change.cleared);
    assert_eq!(change.ended[0].ended_at_ms, Some(5_300));
}

/// Layers ending at 100 and 200 with a held item due at 150. If expiry ran in
/// layer-name or row order rather than `until_ms` order, the `agent_self` layer
/// at 200 would be removed first and the episode would end at 100, leaving the
/// item out of the release.
#[test]
fn claims_and_recovery_commit_overdue_expiries_in_until_ms_order_regardless_of_row_order() {
    let user = DndLayerKey::UserAgent("head-a".into());
    let own = DndLayerKey::AgentSelf("head-a".into());
    for (first, second) in [
        ((&user, 100), (&own, 200)),
        ((&own, 200), (&user, 100)),
        ((&own, 100), (&user, 200)),
        ((&user, 200), (&own, 100)),
    ] {
        for via_claim in [true, false] {
            let f = Fixture::new();
            f.set(first.0, first.1, 10);
            f.set(second.0, second.1, 11);
            let item = f.post_with(core("completion"), &head(), "held", Some(150), None);
            if via_claim {
                assert_eq!(
                    f.claim(head(), std::slice::from_ref(&item), 300),
                    ClaimReply::NothingClaimable
                );
            } else {
                f.store.inbox_recover_attempts(300).unwrap();
            }
            let case = format!("{first:?} {second:?} claim={via_claim}");
            assert!(f.store.inbox_dnd_layers().unwrap().is_empty(), "{case}");
            assert_eq!(f.spans("head-a"), vec![(10, Some(200))], "{case}");
            let releases = f.releases("head-a");
            assert_eq!(releases.len(), 1, "{case}");
            assert_eq!(
                (releases[0].2, releases[0].3.clone()),
                (200, vec![item.clone()]),
                "{case}"
            );
            assert_eq!(f.state(&item), ItemState::Pending, "{case}");
        }
    }
}

#[test]
fn agent_layer_more_than_an_hour_ahead_is_refused_at_the_store_and_changes_nothing() {
    let f = Fixture::new();
    let own = DndLayerKey::AgentSelf("head-a".into());
    let now = 1_000;
    assert_eq!(
        f.store.inbox_dnd_set(&own, now + HOUR_MS + 1, now).unwrap(),
        Err(DndRefusal::AgentLayerTooLong {
            max_until_ms: now + HOUR_MS
        })
    );
    assert!(f.store.inbox_dnd_layers().unwrap().is_empty());
    assert!(f.spans("head-a").is_empty());
    f.set(&own, now + HOUR_MS, now);
    // A later reset is measured from its own commit time.
    assert_eq!(
        f.store
            .inbox_dnd_set(&own, now + 10 + HOUR_MS + 1, now + 10)
            .unwrap(),
        Err(DndRefusal::AgentLayerTooLong {
            max_until_ms: now + 10 + HOUR_MS
        })
    );
    assert_eq!(
        f.store.inbox_dnd_layers().unwrap()[0].until_ms,
        Some(now + HOUR_MS)
    );
    // The cap is the agent's own; the user's layers are not limited by it.
    for key in [
        DndLayerKey::UserFleet,
        DndLayerKey::UserAgent("head-a".into()),
    ] {
        assert!(f
            .store
            .inbox_dnd_set(&key, now + 24 * HOUR_MS, now)
            .unwrap()
            .is_ok());
    }
    assert_eq!(
        f.store
            .inbox_dnd_set(&DndLayerKey::UserAgent("nobody".into()), now + 10, now)
            .unwrap(),
        Err(DndRefusal::UnknownHead)
    );
    assert_eq!(f.store.inbox_dnd_layers().unwrap().len(), 3);
}

#[test]
fn intervals_are_persisted_per_head_and_effective_age_subtracts_their_overlap() {
    let f = Fixture::new();
    let user = DndLayerKey::UserAgent("head-a".into());
    let own = DndLayerKey::AgentSelf("head-a".into());
    assert_eq!(
        f.set(&user, 10_000, 100).started,
        vec!["head-a".to_string()]
    );
    assert!(f.set(&own, 5_000, 150).started.is_empty());
    assert!(f
        .store
        .inbox_dnd_clear(&user, 200)
        .unwrap()
        .ended
        .is_empty());
    assert_eq!(f.store.inbox_dnd_clear(&own, 300).unwrap().ended.len(), 1);
    assert_eq!(
        f.set(&DndLayerKey::UserFleet, 600, 400).started,
        vec!["head-a".to_string(), "head-b".to_string()]
    );
    assert_eq!(
        f.store.inbox_dnd_commit_expiries(900).unwrap().ended.len(),
        2
    );
    let f = f.reopen();
    assert_eq!(f.spans("head-a"), vec![(100, Some(300)), (400, Some(600))]);
    assert_eq!(f.spans("head-b"), vec![(400, Some(600))]);
    let age = |agent: &str, since, now| f.store.inbox_dnd_effective_age(agent, since, now).unwrap();
    assert_eq!(age("head-a", 0, 1_000), 1_000 - 200 - 200);
    assert_eq!(age("head-b", 0, 1_000), 1_000 - 200);
    assert_eq!(age("head-a", 250, 500), 250 - 50 - 100);
    assert_eq!(age("head-a", 700, 1_000), 300);
    assert_eq!(age("worker", 0, 1_000), 1_000);
    // An open episode counts up to now; an overdue one stops at its until_ms,
    // because the helper commits the expiry write first.
    f.set(&own, 1_500, 1_000);
    assert_eq!(age("head-a", 1_000, 1_200), 0);
    assert_eq!(age("head-a", 1_000, 2_000), 500);
    assert_eq!(f.spans("head-a").last(), Some(&(1_000, Some(1_500))));
}

#[test]
fn a_head_registered_under_an_active_fleet_layer_gets_its_episode_at_the_next_dnd_commit() {
    let f = Fixture::new();
    f.set(&DndLayerKey::UserFleet, 4_000, 3_000);
    f.add_head("head-c", "project-c");
    assert!(f
        .store
        .inbox_dnd_hold(&InboxTarget::Head("head-c".into()))
        .unwrap()
        .is_active());
    assert_eq!(
        f.store.inbox_dnd_commit_expiries(3_200).unwrap().started,
        vec!["head-c".to_string()]
    );
    f.store.inbox_dnd_commit_expiries(4_000).unwrap();
    assert_eq!(f.spans("head-c"), vec![(3_200, Some(4_000))]);
}

fn stage_release_attempt(f: &Fixture, release: &str, item: &str, phase: &str) -> String {
    let attempt = format!("inbox-release-{phase}");
    f.conn.execute("INSERT INTO inbox_attempt(attempt_id,send_id,target_kind,target_id,trigger,adapter,address_json,residence_epoch,delivery_mode,phase,release_id,created_at_ms,sending_at_ms)
        VALUES(?1,?1,'head','head-a','release','pi','{}',1,'now',?2,?3,40,CASE WHEN ?2='sending' THEN 40 END)", params![attempt, phase, release]).unwrap();
    f.conn
        .execute(
            "INSERT INTO inbox_attempt_member(attempt_id,item_id,ordinal) VALUES(?1,?2,0)",
            params![attempt, item],
        )
        .unwrap();
    f.conn
        .execute(
            "UPDATE inbox_item SET state='in_flight',attempt_id=?2 WHERE item_id=?1",
            params![item, attempt],
        )
        .unwrap();
    f.conn
        .execute(
            "UPDATE inbox_release SET state='in_flight',attempt_id=?2 WHERE release_id=?1",
            params![release, attempt],
        )
        .unwrap();
    attempt
}

fn release_state(f: &Fixture, release: &str) -> String {
    f.conn
        .query_row(
            "SELECT state FROM inbox_release WHERE release_id=?1",
            [release],
            |r| r.get(0),
        )
        .unwrap()
}

#[test]
fn layer_set_cancels_open_and_pre_sending_release_records_and_leaves_a_sending_one() {
    let own = DndLayerKey::AgentSelf("head-a".into());
    // An open record is cancelled, its member freed, and the next episode end
    // makes a new record with it.
    let f = Fixture::new();
    f.set(&own, 1_000, 10);
    let item = f.post("completion", "held");
    f.store.inbox_dnd_clear(&own, 50).unwrap();
    let open = f.releases("head-a")[0].0.clone();
    assert_eq!(
        f.set(&own, 1_000, 60).cancelled_releases,
        vec![open.clone()]
    );
    assert_eq!(release_state(&f, &open), "cancelled");
    f.store.inbox_dnd_clear(&own, 70).unwrap();
    let releases = f.releases("head-a");
    assert_eq!(releases.len(), 2);
    assert_eq!(
        (releases[1].1.as_str(), releases[1].3.clone()),
        ("pending", vec![item])
    );

    for (phase, cancels) in [("claimed", true), ("ready", true), ("sending", false)] {
        let f = Fixture::new();
        f.set(&own, 1_000, 10);
        let item = f.post("completion", "held");
        f.store.inbox_dnd_clear(&own, 30).unwrap();
        let release = f.releases("head-a")[0].0.clone();
        let attempt = stage_release_attempt(&f, &release, &item, phase);
        let reply = f.set(&DndLayerKey::UserFleet, 1_000, 50);
        let phase_after = f.store.inbox_attempt(&attempt).unwrap().unwrap().phase;
        if cancels {
            assert_eq!(reply.cancelled_releases, vec![release.clone()], "{phase}");
            assert_eq!(release_state(&f, &release), "cancelled");
            assert_eq!(phase_after, AttemptPhase::Abandoned);
            assert_eq!(f.state(&item), ItemState::Pending);
            // The abandoned attempt is fenced: it can no longer reach the wire.
            assert!(!f.store.inbox_mark_sending(&attempt, 60).unwrap());
        } else {
            assert!(reply.cancelled_releases.is_empty(), "{phase}");
            assert_eq!(release_state(&f, &release), "in_flight");
            assert_eq!(phase_after, AttemptPhase::Sending);
            assert_eq!(f.state(&item), ItemState::InFlight);
        }
    }
}
