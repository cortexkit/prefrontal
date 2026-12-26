//! Shared inbox contracts delivered to adopted Pi runner heads.

use super::runner_head_fixture::{adopt, flush, Runner};
use cortexkit_role_agent_inbox::read::ItemState;
use prefrontal_core_module::inbox::render::EmptyTemplateCatalog;
use prefrontal_core_module::inbox::runner_head::RunnerHeadAdapter;
use prefrontal_core_module::inbox::scheduler::{
    InboxAdapter, InboxObserver, InboxScheduler, NoFamilyRules, TargetActivity, TargetKind,
};
use prefrontal_core_store::{
    dev_descriptor, inbox::*, open_migrated_for_tests, AlfonsoCoreStore, ScratchDir,
};
use rusqlite::Connection;
use serde_json::json;
use std::sync::Arc;

const HEAD: &str = "head-a";
const SESSION: &str = "session-a";
const T0: i64 = 1_000_000;

fn head() -> InboxTarget {
    InboxTarget::Head(HEAD.into())
}

struct Observer;
impl InboxObserver for Observer {
    fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
        None
    }
}

struct Fixture {
    _dir: ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    conn: Connection,
    observer: Arc<Observer>,
    runner: Arc<Runner>,
    adapter: Arc<RunnerHeadAdapter>,
    read_sends: std::sync::Mutex<usize>,
}
impl Fixture {
    fn new(_: &str) -> Self {
        let dir = ScratchDir::new("inbox-head");
        let store = Arc::new(
            open_migrated_for_tests(&dev_descriptor(
                "inbox-head",
                dir.join("store.sqlite").to_string_lossy(),
            ))
            .unwrap(),
        );
        let conn = Connection::open(dir.join("store.sqlite")).unwrap();
        adopt(&store, HEAD, SESSION, dir.path().to_str().unwrap());
        let runner = Arc::new(Runner::default());
        let adapter = Arc::new(RunnerHeadAdapter::new(store.clone(), runner.clone()));
        Self {
            _dir: dir,
            store,
            conn,
            observer: Arc::new(Observer),
            runner,
            adapter,
            read_sends: Default::default(),
        }
    }
    fn scheduler(&self) -> InboxScheduler {
        InboxScheduler::new(
            self.store.clone(),
            self.observer.clone(),
            Arc::new(EmptyTemplateCatalog),
            Arc::new(NoFamilyRules),
        )
        .with_adapter(TargetKind::Head, RUNNER_HEAD_ADAPTER, self.adapter.clone())
    }
    async fn pass(&self, now: i64) {
        self.scheduler().run_pass(now).unwrap();
        flush(&self.store, &self.attempt_ids()).await;
    }
    fn item(&self, id: &str) -> InboxItem {
        self.store.inbox_get(id).unwrap().unwrap()
    }
    fn attempt_ids(&self) -> Vec<String> {
        self.conn
            .prepare("SELECT attempt_id FROM inbox_attempt ORDER BY created_at_ms,rowid")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    }
    fn sends(&self) -> Vec<serde_json::Value> {
        self.runner
            .sends
            .lock()
            .unwrap()
            .iter()
            .map(|(_, request)| request.clone())
            .collect()
    }
    fn pulled(&self, _: i64) -> Vec<serde_json::Value> {
        let sends = self.sends();
        let mut read = self.read_sends.lock().unwrap();
        let new = sends[*read..].to_vec();
        *read = sends.len();
        new
    }
    fn text(&self, attempt: &str) -> String {
        String::from_utf8(
            self.store
                .inbox_attempt(attempt)
                .unwrap()
                .unwrap()
                .bytes
                .unwrap(),
        )
        .unwrap()
    }
    fn land(&self, attempt: &str, now: i64) {
        self.store
            .inbox_receipt(attempt, &ReceiptOutcome::Landed, now)
            .unwrap();
    }
}
#[tokio::test]
async fn answered_head_ask_after_harness_switch_reaches_current_chat() {
    use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};

    const OLD: &str = "session-before-switch";
    let f = Fixture::new(RUNNER_HEAD_ADAPTER);
    let destination: String = f
        .conn
        .query_row(
            "SELECT residence_address_json FROM agent WHERE agent_id=?1",
            [HEAD],
            |r| r.get(0),
        )
        .unwrap();
    f.conn.execute(
        "UPDATE agent SET residence_harness='opencode',residence_address_json=?2,residence_epoch=1 WHERE agent_id=?1",
        rusqlite::params![HEAD, json!({"session":OLD,"server":"srv","version":1}).to_string()],
    ).unwrap();
    let input: RecordAskInput = serde_json::from_value(json!({"requestID":"switched-answer", "recipientKind":"user", "askerSessionID":OLD, "question":"Choose A or B", "askedAt":T0})).unwrap();
    f.store.record(&input).unwrap();
    f.store
        .bind_ask_head_agent("switched-answer", HEAD)
        .unwrap();
    f.conn.execute(
        "UPDATE agent SET residence_harness='pi',residence_address_json=?2,residence_epoch=2 WHERE agent_id=?1",
        rusqlite::params![HEAD, destination],
    ).unwrap();
    f.store
        .persist_answer_by("switched-answer", "Use A", T0 + 2, None)
        .unwrap();
    let item: String = f.conn.query_row(
        "SELECT item_id FROM inbox_item WHERE family='user_answer' AND json_extract(source_json,'$.key')='switched-answer'",
        [], |r| r.get(0),
    ).unwrap();
    assert_eq!(f.item(&item).target, head());
    let residence = f.store.inbox_target_residence(&head()).unwrap().unwrap();
    assert_eq!(residence.address["session"], SESSION);
    assert_ne!(residence.address["session"], OLD);
    f.pass(T0 + 3).await;
    let attempts = f.attempt_ids();
    assert_eq!(attempts.len(), 1);
    assert_eq!(
        f.store
            .inbox_attempt(&attempts[0])
            .unwrap()
            .unwrap()
            .residence_epoch,
        residence.epoch
    );
    assert!(f.text(&attempts[0]).contains("Use A"));
    assert_eq!(f.runner.sends.lock().unwrap()[0].0, HEAD);
    f.land(&attempts[0], T0 + 4);
    assert_eq!(f.item(&item).state, ItemState::Landed);
}

/// Shared runner fixture for the ask-family producer tests.
pub(super) async fn deliver_group_b_answer_on_both_heads() {
    use prefrontal_core::ask::{store::AskStore, types::RecordAskInput};
    for harness in [RUNNER_HEAD_ADAPTER] {
        let f = Fixture::new(harness);
        let input: RecordAskInput =
            serde_json::from_value(json!({"requestID":"own-ask","recipientKind":"user",
            "askerSessionID":SESSION,"question":"Choose A or B","askedAt":T0}))
            .unwrap();
        f.store.record(&input).unwrap();
        f.store
            .inbox_dnd_set(&DndLayerKey::UserFleet, T0 + 100_000, T0)
            .unwrap()
            .unwrap();
        f.store
            .persist_answer_by("own-ask", "Use A", T0 + 2, None)
            .unwrap();
        let item: String = f
            .conn
            .query_row(
                "SELECT item_id FROM inbox_item WHERE family='user_answer'",
                [],
                |r| r.get(0),
            )
            .unwrap();

        f.pass(T0 + 3).await;
        let attempt = f.attempt_ids().pop().unwrap();
        {
            let pulled = f.pulled(T0 + 4);
            assert_eq!(pulled.len(), 1);
            assert!(f.text(&attempt).contains("Use A"));
            f.land(&attempt, T0 + 5);
        }
        assert_eq!(f.item(&item).state, ItemState::Landed);
        assert!(f
            .store
            .get("own-ask")
            .unwrap()
            .unwrap()
            .consumed_at
            .is_some());
        f.pass(T0 + 6).await;
        assert_eq!(f.attempt_ids().len(), 1);
    }
}

/// Exercise peer admission through the runner adapter and its real receipt path.
pub(super) async fn deliver_group_c_peer_on_both_heads() {
    for harness in [RUNNER_HEAD_ADAPTER] {
        let f = Fixture::new(harness);
        let envelope = json!({"kind":"peer_message","from_agent":"SENDER","from_session_id":"sender-session","from_harness":"opencode","content":"peer wire body"});
        f.store
            .queue_agent_delivery(
                "head-a",
                Some("pm_wire"),
                &"a".repeat(64),
                envelope.to_string().as_bytes(),
                "high",
                None,
                None,
                None,
                false,
            )
            .unwrap();
        let item = f.store.inbox_pending_items(&head()).unwrap().pop().unwrap();
        let now = item.created_at_ms + 1;
        let adapter: Arc<dyn InboxAdapter> = f.adapter.clone();
        let scheduler = InboxScheduler::new(
            Arc::clone(&f.store),
            f.observer.clone(),
            Arc::new(prefrontal_core_module::inbox::family_a::CoreTemplates::new(
                Arc::clone(&f.store),
            )),
            Arc::new(prefrontal_core_module::inbox::family_c::PeerReadiness::new(
                Arc::clone(&f.store),
                Arc::default(),
            )),
        )
        .with_adapter(TargetKind::Head, harness, adapter);
        scheduler.run_pass(now).unwrap();
        f.pass(now).await;
        let attempt = f.attempt_ids().pop().unwrap();
        {
            assert_eq!(f.pulled(now + 1).len(), 1);
            assert!(f.text(&attempt).contains("peer wire body"));
            f.land(&attempt, now + 2);
        }
        assert_eq!(f.item(&item.item_id).state, ItemState::Landed);
        scheduler.run_pass(now + 3).unwrap();
        f.pass(now + 3).await;
        assert_eq!(f.attempt_ids().len(), 1);
        assert_eq!(
            f.store
                .get_agent_delivery("head-a", "pm_wire")
                .unwrap()
                .unwrap()
                .state,
            "accepted_delivered"
        );
    }
}

/// Operational notices use the runner adapter. A newer head turn
/// invalidates corrections, but does not discard a worker's stall notice.
pub(super) async fn deliver_group_f_notices_on_both_heads() {
    use prefrontal_core_module::inbox::{family_a::CoreTemplates, family_f};
    for harness in [RUNNER_HEAD_ADAPTER] {
        for family in [
            "board_correction_nudge",
            "reasoning_stop_nudge",
            "worker_stall_notice",
        ] {
            for newer_turn in [false, true] {
                let f = Fixture::new(harness);
                if family == "worker_stall_notice" {
                    f.conn.execute("INSERT INTO manager_task(background_task_id,parent_session_id,description,substrate,task_state,status_snapshot,recovery_state,session_id,started_at,row_version,time_created,time_updated) VALUES('stall-worker',?1,'test','broca','running','running','active','stall-session',100,1,1,1)",[SESSION]).unwrap();
                }
                let outcome=f.store.inbox_group_f_notice(family,"source-attempt",(family=="worker_stall_notice").then_some("stall-worker"),SESSION,&json!({"message_id":"assistant-1","parts":[{"type":"text","text":"operational notice body"}]}),T0).unwrap();
                let CoreNoticeOutcome::Inserted { item_id, .. } = outcome else {
                    panic!("post failed");
                };
                if newer_turn {
                    let tracker =
                        prefrontal_core_module::session_activity::SessionActivityTracker::default();
                    let event = serde_json::from_value(
                        json!({"type":"session_activity","sessionID":SESSION}),
                    )
                    .unwrap();
                    family_f::observe_activity(f.store.as_ref(), &tracker, &event, T0 + 10);
                    let version = f
                        .conn
                        .query_row::<i64, _, _>("PRAGMA data_version", [], |r| r.get(0))
                        .unwrap();
                    family_f::observe_activity(f.store.as_ref(), &tracker, &event, T0 + 20);
                    assert_eq!(
                        f.conn
                            .query_row::<i64, _, _>("PRAGMA data_version", [], |r| r.get(0))
                            .unwrap(),
                        version,
                        "streaming within a turn performs no store write"
                    );
                }

                let adapter: Arc<dyn InboxAdapter> = f.adapter.clone();
                let scheduler = InboxScheduler::new(
                    Arc::clone(&f.store),
                    f.observer.clone(),
                    Arc::new(CoreTemplates::new(Arc::clone(&f.store))),
                    Arc::new(NoFamilyRules),
                )
                .with_adapter(TargetKind::Head, harness, adapter);
                scheduler.run_pass(T0 + 30).unwrap();
                f.pass(T0 + 30).await;
                if newer_turn && family != "worker_stall_notice" {
                    assert_eq!(f.item(&item_id).state, ItemState::Retired);
                    assert_eq!(f.item(&item_id).retired_reason.as_deref(), Some("obsolete"));
                    assert!(f.attempt_ids().is_empty());
                } else {
                    let attempt = f.attempt_ids().pop().expect("correction claims");
                    {
                        assert_eq!(f.pulled(T0 + 31).len(), 1);
                        f.land(&attempt, T0 + 32);
                    }
                    assert_eq!(f.item(&item_id).state, ItemState::Landed);
                }
            }
        }
    }
}
