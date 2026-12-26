//! Undelivered items that no claim reaches must still end. Completion notices
//! can stay `unconfirmed` after a legacy delivery ended without proof, and peer
//! messages can stay `pending` after their expiry passes. Each test drives the
//! scheduler's ordinary pass.

use std::sync::Arc;

use cortexkit_role_agent_inbox::{post::Attention, read::ItemState};
use prefrontal_core_module::inbox::render::EmptyTemplateCatalog;
use prefrontal_core_module::inbox::scheduler::{
    InboxObserver, InboxScheduler, NoFamilyRules, TargetActivity,
};
use prefrontal_core_store::{
    dev_descriptor, inbox::*, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::{params, Connection};
use serde_json::json;

const T0: i64 = 1_000_000;
const HOUR: i64 = 60 * 60_000;

struct Idle;

impl InboxObserver for Idle {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        Some(TargetActivity {
            idle: true,
            boot_id: "boot".into(),
            sequence: 1,
            capabilities: json!({}),
        })
    }
}

struct Fixture {
    _dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    conn: Connection,
}

impl Fixture {
    fn new(label: &str) -> Self {
        let dir = ScratchDir::new(label);
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                label,
                dir.join("store.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        let conn = Connection::open(dir.join("store.sqlite")).unwrap();
        store
            .register_inbox_test_head("agent_9000000000000102", "opencode", "ses-head")
            .unwrap();
        Self {
            _dir: dir,
            store,
            conn,
        }
    }

    /// One scheduler pass with no delivery adapter: nothing can be claimed, so
    /// whatever changes is the pass's own sweep.
    fn pass(&self, now: i64) {
        InboxScheduler::new(
            Arc::clone(&self.store),
            Arc::new(Idle),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(NoFamilyRules),
        )
        .run_pass(now)
        .unwrap();
    }

    fn item(&self, id: &str) -> InboxItem {
        self.store.inbox_get(id).unwrap().unwrap()
    }

    /// A finished worker whose legacy completion intent an older core left
    /// unsettled, adopted as the inbox moved in: an `unconfirmed` item with no
    /// attempt and the intent as its delivery key.
    fn adopted_completion(&self, task: &str) -> (String, String) {
        self.conn
            .execute(
                "INSERT INTO manager_task(background_task_id,parent_session_id,parent_directory,description,
                   substrate,task_state,status_snapshot,recovery_state,session_id,started_at,row_version,
                   time_created,time_updated)
                 VALUES(?1,'ses-head','/test','test','broca','running','running','active',?2,100,1,1,1)",
                params![task, format!("ses-{task}")],
            )
            .unwrap();
        let effect_id = format!("notify-{task}-r100");
        let payload = json!({"source_task_id": task, "parts": [{"type": "text",
            "text": format!("<system-reminder>\nBackground task {task} finished (completed).\n</system-reminder>")}]});
        self.conn
            .execute(
                "INSERT INTO effect_intent(effect_id,task_id,effect_type,target_session,owner_provider,
                   intent_epoch,transport,payload_json,status,created_at)
                 VALUES(?1,?2,'notify_parent','ses-head','provider',0,'live_server',?3,'sent_pending',1)",
                params![effect_id, task, payload.to_string()],
            )
            .unwrap();
        self.store.inbox_adopt_group_a(T0).unwrap();
        let item_id: String = self
            .conn
            .query_row(
                "SELECT item_id FROM inbox_item WHERE legacy_effect_id=?1",
                [&effect_id],
                |r| r.get(0),
            )
            .unwrap();
        // Marked named: the head has already been told about it in a notice line.
        self.conn
            .execute(
                "UPDATE inbox_item SET notice_state='named' WHERE item_id=?1",
                [&item_id],
            )
            .unwrap();
        (item_id, effect_id)
    }
}

/// The legacy intent behind an adopted completion ends without proving delivery
/// (the effect path's bounded redrive exhausted), or completes and is later
/// pruned so only its tombstone remains. Before, both stayed `unconfirmed`
/// forever. The pass lands the pruned one from its tombstone at once, and retires
/// the unproven one `undeliverable` once the bound has passed, never sooner.
#[test]
fn an_adopted_unconfirmed_completion_always_reaches_an_end() {
    let f = Fixture::new("inbox-unconfirmed-bound");
    let (exhausted, exhausted_effect) = f.adopted_completion("bg_0000000000000041");
    let (pruned, pruned_effect) = f.adopted_completion("bg_0000000000000042");
    assert_eq!(f.item(&exhausted).state, ItemState::Unconfirmed);
    f.conn
        .execute(
            "UPDATE effect_intent SET status='terminal',error_code='undelivered_reconcile_exhausted',
               terminal_reason='undelivered_reconcile_exhausted',settled_at=?2 WHERE effect_id=?1",
            params![exhausted_effect, T0 + 10],
        )
        .unwrap();
    f.conn
        .execute(
            "UPDATE effect_intent SET status='completed',settled_at=?2 WHERE effect_id=?1",
            params![pruned_effect, T0 + 10],
        )
        .unwrap();
    // The retention prune removes the delivered intent and leaves its tombstone,
    // without the adoption reconcile having seen it complete.
    f.conn
        .execute(
            "DELETE FROM effect_intent WHERE effect_id=?1",
            [&pruned_effect],
        )
        .unwrap();

    f.pass(T0 + 20);
    let landed = f.item(&pruned);
    assert_eq!(
        (landed.state, landed.landing_kind.as_deref()),
        (ItemState::Landed, Some("body")),
        "the tombstone of a completed intent proves delivery"
    );
    assert_eq!(
        f.item(&exhausted).state,
        ItemState::Unconfirmed,
        "inside the bound an unproven delivery is still left to its owner"
    );

    f.pass(T0 + HOUR + 1);
    let retired = f.item(&exhausted);
    assert_eq!(
        (retired.state, retired.retired_reason.as_deref()),
        (ItemState::Retired, Some("undeliverable")),
        "an unproven delivery never stays unconfirmed past the bound"
    );
    let alarms: i64 = f
        .conn
        .query_row(
            "SELECT count(*) FROM inbox_alarm WHERE kind='undeliverable' AND item_id=?1",
            [&exhausted],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(alarms, 1);
    assert_eq!(
        f.item(&pruned).state,
        ItemState::Landed,
        "a landing is final"
    );
}

/// A peer message adopted for a live head after its expiry had already passed.
/// The scheduler only claims for an unexpired item, and expiry was only judged
/// inside a claim, so the message sat `pending` for good. The pass retires it as
/// `expired`, which is the reason a claim would have given it, and leaves a
/// message that has not expired alone.
#[test]
fn an_expired_peer_message_to_a_live_head_retires_as_expired() {
    let f = Fixture::new("inbox-expired-peer");
    let head = InboxTarget::Head("agent_9000000000000102".into());
    let notice = |key: &str| CoreNotice {
        family: "peer_message",
        idempotency_key: key.into(),
        text: "ALF → Gardener: a room invite".into(),
        read_more: "the room".into(),
        source: json!({}),
        template: None,
        slots: Default::default(),
        replace_key: None,
        attention: Attention::Wake,
    };
    let mut ids = Vec::new();
    for (key, expires) in [("stale", T0 - 1), ("fresh", T0 + HOUR)] {
        let CoreNoticeOutcome::Inserted { item_id, .. } = f
            .store
            .inbox_insert_core_notice(&head, &notice(key), T0 - 10)
            .unwrap()
        else {
            panic!("the notice is admitted");
        };
        f.conn
            .execute(
                "UPDATE inbox_item SET expires_at_ms=?2,
                   notice_json=json_set(notice_json,'$.expires_at_ms',?2) WHERE item_id=?1",
                params![item_id, expires],
            )
            .unwrap();
        ids.push(item_id);
    }
    assert_eq!(f.item(&ids[0]).notice.expires_at_ms, Some((T0 - 1) as _));
    f.pass(T0);
    let stale = f.item(&ids[0]);
    assert_eq!(
        (stale.state, stale.retired_reason.as_deref()),
        (ItemState::Retired, Some("expired"))
    );
    assert_eq!(f.item(&ids[1]).state, ItemState::Pending);
}
