use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use cortexkit_role_agent_inbox::{post::Content, read::ItemState};
use cortexkit_role_agent_orchestrator::params::{
    FinishParams, OpenParams, Outcome, ProgressParams, SyncParams,
};
use prefrontal_core_store::inbox::*;
use prefrontal_core_store::runner_head::{RunnerHeadBinding, RunnerHeadObservation};
use prefrontal_core_store::{dev_descriptor, open_migrated_for_tests, ScratchDir};
use subc_protocol::ErrorBody;

use super::*;
use crate::inbox::{
    family_a::CoreTemplates, family_b::PauseAwareReadiness, render, runner_head, scheduler,
};
use scheduler::FamilyReadiness;

mod idle_worker;

const MODULE: &str = "aft";
const KEY: &str = "shared/key";
const HEAD_SCOPE: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const WORKER_SCOPE: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const SESSION: &str = "old-worker-session";
const TASK: &str = "worker-task";

struct Rig {
    _dir: ScratchDir,
    db: PathBuf,
}

impl Rig {
    fn new() -> Self {
        let dir = ScratchDir::new("awaited-work-delivery");
        let db = dir.join("core.sqlite");
        Self { _dir: dir, db }
    }

    fn restart(&self) -> Arc<AlfonsoCoreStore> {
        Arc::new(
            open_migrated_for_tests(&dev_descriptor("prefrontal", self.db.to_string_lossy()))
                .unwrap(),
        )
    }

    fn sql(&self, sql: &str) {
        rusqlite::Connection::open(&self.db)
            .unwrap()
            .execute_batch(sql)
            .unwrap();
    }

    fn head(&self, store: &AlfonsoCoreStore) {
        store
            .register_inbox_test_head("head", "opencode", "head-session")
            .unwrap();
        store
            .work_status_test_insert_head_scope(HEAD_SCOPE, 1, "head", "head-session")
            .unwrap();
        store
            .record_runner_head_plan(
                &RunnerHeadBinding {
                    agent_id: "head".into(),
                    runner_module: "thalamus-harness".into(),
                    harness: "opencode".into(),
                    native_session: "head-session".into(),
                    project_root: "/project".into(),
                    model: json!({"provider":"test", "model":"test"}),
                    plan: json!({"items":[]}),
                    plan_identity: "plan".into(),
                    host_started_at_ms: Some(1),
                    adopted_at_ms: Some(1),
                },
                1,
            )
            .unwrap();
        assert!(store
            .mark_runner_head_host_started("head", "plan", 1)
            .unwrap());
        assert!(store.mark_runner_head_adopted("head", "plan", 1).unwrap());
        let binding = store.runner_head_binding("head").unwrap().unwrap();
        assert!(store
            .record_runner_head_observation(
                &binding,
                &RunnerHeadObservation {
                    busy: Some(true),
                    current_run: Some("running-turn".into()),
                    observed_at_ms: Some(2),
                    ..Default::default()
                }
            )
            .unwrap());
    }

    fn worker(&self, store: &AlfonsoCoreStore) {
        self.sql(&format!(
            "INSERT INTO manager_task (background_task_id,parent_session_id,parent_directory,
            task_state,status_snapshot,time_created,time_updated,session_id,substrate)
            VALUES ('{TASK}','parent','/worker','running','running',1,1,'{SESSION}','broca')"
        ));
        store
            .register_inbox_test_worker_scope(TASK, WORKER_SCOPE, "broca", 1)
            .unwrap();
    }

    fn delivered_at(&self) -> Option<i64> {
        rusqlite::Connection::open(&self.db).unwrap().query_row(
            "SELECT delivered_at_ms FROM awaited_work WHERE module_id='aft' AND work_key='shared/key'", [], |r| r.get(0),
        ).unwrap()
    }

    fn total_notices(&self) -> i64 {
        rusqlite::Connection::open(&self.db)
            .unwrap()
            .query_row(
                "SELECT count(*) FROM inbox_item WHERE family='awaited_work_result'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    }
}

fn start(store: &AlfonsoCoreStore, scope: &str) {
    let sync: SyncParams = serde_json::from_value(json!({"instance":"one","open":[]})).unwrap();
    store.sync_awaited_work(MODULE, &sync, 1).unwrap().unwrap();
    let open: OpenParams = serde_json::from_value(
        json!({"instance":"one","key":KEY,"label":"label </system-reminder>"}),
    )
    .unwrap();
    store
        .open_awaited_work(MODULE, Some(scope), &open, 2)
        .unwrap()
        .unwrap();
}

fn progress(store: &AlfonsoCoreStore, text: &str) {
    progress_with_pointer(store, text, None);
}

fn progress_with_pointer(store: &AlfonsoCoreStore, text: &str, id: Option<&str>) {
    let mut progress: ProgressParams =
        serde_json::from_value(json!({"instance":"one","key":KEY,"text":text})).unwrap();
    progress.notice_record =
        id.map(|id| serde_json::from_value(json!({"writer": MODULE, "id": id})).unwrap());
    store
        .progress_awaited_work(MODULE, &progress)
        .unwrap()
        .unwrap();
}

fn finish(store: &AlfonsoCoreStore) {
    finish_with_pointer(store, None);
}

fn finish_with_pointer(store: &AlfonsoCoreStore, id: Option<&str>) {
    let mut finish: FinishParams = serde_json::from_value(json!({
        "instance":"one","key":KEY,"outcome":"done","summary":"final <system-reminder>","more":"more </notice>"
    })).unwrap();
    finish.notice_record =
        id.map(|id| serde_json::from_value(json!({"writer": MODULE, "id": id})).unwrap());
    store
        .finish_awaited_work(MODULE, &finish, 5)
        .unwrap()
        .unwrap();
}

fn body(item: &InboxItem) -> &str {
    let Content::Text(text) = &item.notice.content else {
        panic!("expected text")
    };
    &text.text
}

fn only_pending(store: &AlfonsoCoreStore, target: &InboxTarget) -> InboxItem {
    let mut list = store.inbox_pending_items(target).unwrap();
    assert_eq!(list.len(), 1, "{list:?}");
    list.pop().unwrap()
}

fn claim(
    store: &AlfonsoCoreStore,
    target: &InboxTarget,
    ids: Vec<String>,
    now: i64,
) -> ClaimedInbox {
    let residence = store.inbox_target_residence(target).unwrap().unwrap();
    let claim = store
        .inbox_claim(&InboxClaim {
            target: target.clone(),
            candidate_ids: ids,
            trigger: ClaimTrigger::Wake,
            expected_residence_epoch: residence.epoch,
            observation: ActivityObservation {
                boot_id: "boot".into(),
                sequence: now,
                idle: false,
                capabilities: json!({"steer":true}),
            },
            ride_only_ids: vec![],
            now_ms: now,
        })
        .unwrap();
    match claim {
        ClaimReply::Claimed(claimed) => claimed,
        _ => panic!("did not claim {claim:?}"),
    }
}

fn freeze(store: &AlfonsoCoreStore, item: &InboxItem, now: i64) -> InboxAttempt {
    let ids = store
        .inbox_pending_items(&item.target)
        .unwrap()
        .into_iter()
        .map(|i| i.item_id)
        .collect();
    let claimed = claim(store, &item.target, ids, now);
    assert_eq!(claimed.items.len(), 1);
    assert_eq!(claimed.items[0].item_id, item.item_id);
    let templates = CoreTemplates::without_store();
    let prepared = render::prepare_items(
        store,
        &claimed.items,
        &claimed.folds,
        render::RenderMode::Busy,
        &templates,
    )
    .unwrap();
    let parts = [prepared[&item.item_id].as_ref().unwrap()];
    let bytes = render::assemble_delivery(&parts, render::RenderMode::Busy, &templates, None, None);
    let request = BytesCommit {
        attempt_id: claimed.attempt.attempt_id.clone(),
        members: vec![RenderedMember {
            item_id: item.item_id.clone(),
            kept: true,
            render_failed: false,
            counted_only: false,
        }],
        wire_request: json!({"send_id":claimed.attempt.send_id,"prompt":String::from_utf8_lossy(&bytes),
            "_core_inbox_delivery": runner_delivery::group(&item.family, &item.source, item.notice.attention).unwrap().marker()}),
        bytes,
        bytes_hash: "test".into(),
        named_unconfirmed: vec![],
        ride_only_ids: vec![],
        now_ms: now,
    };
    let wake = crate::inbox::wake::freeze(
        store,
        &claimed.attempt,
        &request,
        &claimed.items,
        &prepared,
        &claimed.folds,
    );
    assert_eq!(
        store
            .inbox_commit_bytes_with_wake(&request, wake.as_deref())
            .unwrap(),
        BytesReply::Ready
    );
    store.inbox_attempt(&request.attempt_id).unwrap().unwrap()
}

fn land(store: &AlfonsoCoreStore, item: &InboxItem, now: i64) {
    let attempt = freeze(store, item, now);
    assert!(store.inbox_mark_sending(&attempt.attempt_id, now).unwrap());
    assert_eq!(
        store
            .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Landed, now)
            .unwrap()
            .changed_items,
        1
    );
}

fn head() -> InboxTarget {
    InboxTarget::Head("head".into())
}
fn worker() -> InboxTarget {
    InboxTarget::Worker(TASK.into())
}

fn wake(store: &AlfonsoCoreStore, attempt: &InboxAttempt) -> serde_json::Value {
    serde_json::from_slice(
        &store
            .inbox_wake_record(&attempt.attempt_id)
            .unwrap()
            .unwrap(),
    )
    .unwrap()
}

#[test]
fn progress_notice_keeps_its_handed_card_when_next_progress_clears_the_item() {
    let rig = Rig::new();
    let store = rig.restart();
    rig.head(&store);
    start(&store, HEAD_SCOPE);
    store
        .progress_awaited_work(
            MODULE,
            &ProgressParams::new("one", KEY, "waiting for approval").with_card_id("card!7~"),
        )
        .unwrap()
        .unwrap();
    let pending = store
        .awaited_work_pending_admissions()
        .unwrap()
        .pop()
        .unwrap();
    let handed = store
        .hand_off_awaited_work_notice(&pending, None, 3)
        .unwrap()
        .unwrap();
    assert_eq!(handed.card_id.as_deref(), Some("card!7~"));

    progress(&store, "no longer waiting for approval");
    drop(store);
    let store = rig.restart();
    admit_pending(&store, 4).unwrap();
    let waiting = only_pending(&store, &head());
    assert_eq!(waiting.notice.data.as_ref().unwrap()["card_id"], "card!7~");
    assert!(body(&waiting).contains("Approval card: card!7~"));
    land(&store, &waiting, 5);

    admit_pending(&store, 6).unwrap();
    let cleared = only_pending(&store, &head());
    assert!(cleared.notice.data.is_none());
    assert!(body(&cleared).contains("no longer waiting for approval"));
    assert!(!body(&cleared).contains("Approval card:"));
    land(&store, &cleared, 7);

    store
        .progress_awaited_work(
            MODULE,
            &ProgressParams::new("one", KEY, "another update").with_card_id("last-card"),
        )
        .unwrap()
        .unwrap();
    store
        .finish_awaited_work(
            MODULE,
            &FinishParams::new("one", KEY, Outcome::Done, "finished"),
            8,
        )
        .unwrap()
        .unwrap();
    admit_pending(&store, 9).unwrap();
    let finished = only_pending(&store, &head());
    assert!(finished.notice.data.is_none());
    assert!(body(&finished).contains("finished"));
    assert!(!body(&finished).contains("Approval card:"));
}

#[test]
fn awaited_work_reopened_after_prune_gets_a_new_inbox_result() {
    use prefrontal_core_store::awaited_work::ITEM_RETENTION_MS;

    let rig = Rig::new();
    let store = rig.restart();
    rig.head(&store);
    start(&store, HEAD_SCOPE);
    finish(&store);
    let prune_at = 5 + ITEM_RETENTION_MS;
    admit_pending(&store, prune_at - 2).unwrap();
    let old = only_pending(&store, &head());
    land(&store, &old, prune_at - 1);
    assert_eq!(rig.delivered_at(), Some(prune_at - 1));
    assert_eq!(store.prune_inbox_receipts(prune_at).unwrap(), 0);
    assert_eq!(store.prune_awaited_work(prune_at, 32).unwrap().deleted, 1);

    let open =
        serde_json::from_value(json!({"instance":"one","key":KEY,"label":"next job"})).unwrap();
    store
        .open_awaited_work(MODULE, Some(HEAD_SCOPE), &open, prune_at + 1)
        .unwrap()
        .unwrap();
    let new_result = serde_json::from_value(json!({
        "instance":"one","key":KEY,"outcome":"done","summary":"new result"
    }))
    .unwrap();
    store
        .finish_awaited_work(MODULE, &new_result, prune_at + 2)
        .unwrap()
        .unwrap();
    admit_pending(&store, prune_at + 3).unwrap();
    let pending = store.inbox_pending_items(&head()).unwrap();
    assert_eq!(
        pending.len(),
        1,
        "the accepted new job must get a result notice"
    );
    assert_ne!(pending[0].item_id, old.item_id);
    assert!(body(&pending[0]).contains("new result"));
}

#[test]
fn sidekick_wait_competes_with_inbox_sending_for_a_queued_result() {
    use prefrontal_core_store::awaited_work::sidekick::SidekickRead;

    let rig = Rig::new();
    let store = rig.restart();
    rig.head(&store);
    for notice_first in [false, true] {
        let key = if notice_first {
            "sk_notice_first"
        } else {
            "sk_wait_first"
        };
        store
            .open_sidekick_item(key, "head-session", None, 3)
            .unwrap()
            .unwrap();
        assert!(store
            .finish_sidekick_item(
                &FinishParams::new("prefrontal", key, Outcome::Done, "the sidekick answer"),
                !notice_first,
                notice_first,
                4
            )
            .unwrap()
            .unwrap());
        admit_pending(&store, 5).unwrap();
        let notice = only_pending(&store, &head());
        let text = body(&notice);
        assert_eq!(
            text.contains(&format!("work(action=\"show\", id=\"{key}\")")),
            !notice_first
        );
        assert_eq!(
            text.contains("The rest of this result was too long to keep."),
            notice_first
        );
        let attempt = freeze(&store, &notice, 6);
        if notice_first {
            assert!(store.inbox_mark_sending(&attempt.attempt_id, 7).unwrap());
        }
        let (SidekickRead::Owned(row), claimed) = store
            .read_sidekick_item(key, "head-session", Some(8))
            .unwrap()
        else {
            panic!("the head owns this item");
        };
        if notice_first {
            assert!(!claimed);
            assert_eq!(
                row.delivered_at_ms, None,
                "sending is not a delivery receipt"
            );
            store
                .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Landed, 9)
                .unwrap();
            let (SidekickRead::Owned(row), false) = store
                .read_sidekick_item(key, "head-session", Some(10))
                .unwrap()
            else {
                panic!("the landed notice owns delivery");
            };
            assert_eq!(row.delivered_at_ms, Some(9));
            assert!(!row.inline);
        } else {
            assert!(claimed && row.inline);
            assert_eq!(row.delivered_at_ms, Some(8));
            assert!(!store.inbox_mark_sending(&attempt.attempt_id, 9).unwrap());
            assert!(store.inbox_pending_items(&head()).unwrap().is_empty());
        }
    }
}

#[test]
fn staged_progress_is_replaced_and_finish_or_loss_drops_it_before_delivery() {
    for lost in [false, true] {
        let rig = Rig::new();
        let store = rig.restart();
        rig.head(&store);
        start(&store, HEAD_SCOPE);
        progress(&store, "old staged text");
        progress(&store, "new staged text");
        if lost {
            let sync = serde_json::from_value(json!({"instance":"two","open":[]})).unwrap();
            store.sync_awaited_work(MODULE, &sync, 5).unwrap().unwrap();
        } else {
            finish(&store);
        }
        assert_eq!(rig.total_notices(), 0);
        assert_eq!(rig.delivered_at(), None);
        drop(store);

        let store = rig.restart();
        admit_pending(&store, 8).unwrap();
        let item = only_pending(&store, &head());
        assert!(!body(&item).contains("staged text"));
        assert!(body(&item).contains(if lost { "\nlost\n" } else { "\ndone\n" }));
        assert_eq!(rig.total_notices(), 1);
        land(&store, &item, 10);
        admit_pending(&store, 11).unwrap();
        assert_eq!(rig.total_notices(), 1);
        assert_eq!(rig.delivered_at(), Some(10));
    }
}

#[test]
fn crash_after_handoff_before_inbox_admission_preserves_original_then_result() {
    let rig = Rig::new();
    let store = rig.restart();
    rig.head(&store);
    start(&store, HEAD_SCOPE);
    progress_with_pointer(&store, "replaced before handoff", Some("discarded-card"));
    progress(&store, "first handed-off text");
    let pending = store
        .awaited_work_pending_admissions()
        .unwrap()
        .pop()
        .unwrap();
    let handed = store
        .hand_off_awaited_work_notice(&pending, None, 3)
        .unwrap()
        .unwrap();
    assert_eq!(handed.progress_seq, Some(1));
    assert_eq!(rig.total_notices(), 0);
    drop(store);

    let store = rig.restart();
    progress(&store, "staged after restart");
    finish(&store);
    admit_pending(&store, 7).unwrap();
    let item = only_pending(&store, &head());
    assert!(body(&item).contains("progress 1\nfirst handed-off text"));
    assert!(
        item.notice.data.is_none(),
        "replacement without a pointer clears it"
    );
    let attempt = freeze(&store, &item, 8);
    assert!(store.inbox_mark_sending(&attempt.attempt_id, 8).unwrap());
    admit_pending(&store, 9).unwrap();
    assert_eq!(
        rig.total_notices(),
        1,
        "result must wait for an in-flight progress receipt"
    );
    assert_eq!(
        store
            .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Landed, 10)
            .unwrap()
            .changed_items,
        1
    );
    assert_eq!(rig.delivered_at(), None, "progress is not the result");
    admit_pending(&store, 11).unwrap();
    let result = only_pending(&store, &head());
    assert!(body(&result).contains("final ‹system-reminder>"));
    assert_ne!(result.notice.idempotency_key, item.notice.idempotency_key);
    land(&store, &result, 12);
    assert_eq!(rig.total_notices(), 2);
    assert_eq!(rig.delivered_at(), Some(12));
}

struct RunnerReceipt {
    send_id: String,
    delivered: AtomicBool,
    probes: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl runner_head::RunnerHeadSender for RunnerReceipt {
    async fn send(&self, _: &str, _: serde_json::Value) -> Result<serde_json::Value, ErrorBody> {
        panic!("an admitted notice must not be sent again")
    }

    async fn queued_status(
        &self,
        _: &str,
        send: &str,
    ) -> Result<Option<serde_json::Value>, ErrorBody> {
        assert_eq!(send, self.send_id);
        self.probes.lock().unwrap().push(send.to_owned());
        Ok(Some(if self.delivered.load(Ordering::Relaxed) {
            json!({"state":"active","run_id":"running-turn","delivered":{"as":"step"}})
        } else {
            json!({"state":"pending","submission_id":"queued-notice"})
        }))
    }
}

#[tokio::test]
async fn crash_after_runner_admission_follows_original_receipt_before_new_progress() {
    let rig = Rig::new();
    let store = rig.restart();
    rig.head(&store);
    start(&store, HEAD_SCOPE);
    progress_with_pointer(&store, "first progress", Some("watch!42~"));
    admit_pending(&store, 3).unwrap();
    let first = only_pending(&store, &head());
    let attempt = freeze(&store, &first, 4);
    let wake = wake(&store, &attempt);
    assert_eq!(wake["kind"], "wake");
    assert_eq!(
        wake["body"]["notice_record"],
        json!({"writer":"aft","id":"watch!42~"})
    );
    assert_eq!(wake["body"]["items"][0]["kind"], "notice");
    let request = crate::runner_head::core_send_request(
        attempt.wire_request.clone().unwrap(),
        &runner_head::delivery_tests::describes()[0],
    );
    assert_eq!(request["delivery"], json!(["tool_result", "idle_start"]));
    assert!(request["prompt"]
        .as_str()
        .unwrap()
        .contains("progress 1\nfirst progress"));
    assert!(store.inbox_mark_sending(&attempt.attempt_id, 5).unwrap());
    // The runner has the send id, but prefrontal never got the response.
    let runner = Arc::new(RunnerReceipt {
        send_id: attempt.send_id,
        delivered: AtomicBool::new(true),
        probes: Mutex::default(),
    });
    drop(store);

    let store = rig.restart();
    progress(&store, "second progress");
    admit_pending(&store, 6).unwrap();
    assert_eq!(rig.total_notices(), 1);
    assert!(store.inbox_pending_items(&head()).unwrap().is_empty());
    let adapter = runner_head::RunnerHeadAdapter::new(store.clone(), runner.clone())
        .with_recovered_sends(Some(Arc::from([attempt.attempt_id.clone()])));
    adapter.recover_unreturned(7).await.unwrap();
    assert!(!runner.probes.lock().unwrap().is_empty());
    assert_eq!(
        store.inbox_get(&first.item_id).unwrap().unwrap().state,
        ItemState::Landed
    );
    assert_eq!(rig.delivered_at(), None);

    admit_pending(&store, 8).unwrap();
    let second = only_pending(&store, &head());
    assert!(body(&second).contains("progress 2\nsecond progress"));
    assert_ne!(first.notice.idempotency_key, second.notice.idempotency_key);
    land(&store, &second, 9);
    assert_eq!(rig.total_notices(), 2);
}

#[tokio::test]
async fn result_already_queued_before_restart_is_stamped_only_after_landing() {
    use sha2::{Digest, Sha256};

    let rig = Rig::new();
    let store = rig.restart();
    rig.head(&store);
    start(&store, HEAD_SCOPE);
    finish(&store);
    let pending = store
        .awaited_work_pending_admissions()
        .unwrap()
        .pop()
        .unwrap();
    let handed = store
        .hand_off_awaited_work_notice(&pending, None, 6)
        .unwrap()
        .unwrap();
    let mut notice = core_notice(&handed);
    // A restart can pick up an in-flight result posted before the inbox key included the opening.
    let legacy_tuple = json!([MODULE, KEY, "result"]).to_string();
    notice.idempotency_key = format!("{AWAITED_WORK_RESULT}:{:x}", Sha256::digest(legacy_tuple));
    store
        .admit_awaited_work_notice(&pending, &handed, None, &notice, 6)
        .unwrap()
        .unwrap();
    let result = only_pending(&store, &head());
    let attempt = freeze(&store, &result, 7);
    assert!(store.inbox_mark_sending(&attempt.attempt_id, 7).unwrap());
    let runner = Arc::new(RunnerReceipt {
        send_id: attempt.send_id,
        delivered: AtomicBool::new(false),
        probes: Mutex::default(),
    });
    drop(store);

    let store = rig.restart();
    let adapter = runner_head::RunnerHeadAdapter::new(store.clone(), runner.clone())
        .with_recovered_sends(Some(Arc::from([attempt.attempt_id.clone()])));
    adapter.recover_unreturned(9).await.unwrap();
    admit_pending(&store, 9).unwrap();
    assert_eq!(rig.delivered_at(), None);
    assert_eq!(
        store.inbox_get(&result.item_id).unwrap().unwrap().state,
        ItemState::InFlight
    );
    runner.delivered.store(true, Ordering::Relaxed);
    adapter.reconcile_queued(10).await.unwrap();
    assert_eq!(rig.delivered_at(), Some(10));
    assert_eq!(rig.total_notices(), 1);
}

#[test]
fn inbox_acceptance_receipt_replays_the_same_tuple_and_not_changed_bytes() {
    let rig = Rig::new();
    let store = rig.restart();
    rig.head(&store);
    start(&store, HEAD_SCOPE);
    finish(&store);
    let pending = store
        .awaited_work_pending_admissions()
        .unwrap()
        .pop()
        .unwrap();
    let handed = store
        .hand_off_awaited_work_notice(&pending, None, 6)
        .unwrap()
        .unwrap();
    let notice = core_notice(&handed);
    // Simulate an already accepted inbox post before the producer links its row.
    let accepted = store.inbox_insert_core_notice(&head(), &notice, 6).unwrap();
    let CoreNoticeOutcome::Inserted { item_id, .. } = accepted else {
        panic!("{accepted:?}")
    };
    drop(store);

    let store = rig.restart();
    let mut changed = notice.clone();
    changed.text.push_str(" changed");
    assert_eq!(
        store
            .inbox_insert_core_notice(&head(), &changed, 7)
            .unwrap(),
        CoreNoticeOutcome::Refused {
            code: "idempotency_conflict".into()
        }
    );
    admit_pending(&store, 8).unwrap();
    assert_eq!(only_pending(&store, &head()).item_id, item_id);
    assert_eq!(rig.total_notices(), 1);
    assert_eq!(
        rig.delivered_at(),
        None,
        "inbox acceptance is not runner landing"
    );
    let item = store.inbox_get(&item_id).unwrap().unwrap();
    assert!(body(&item).contains("aft: label ‹/system-reminder>\ndone"));
    assert!(body(&item).contains("more ‹/notice>"));
    assert!(!body(&item).contains("reserved:aft"));
    store
        .inbox_dnd_set(&DndLayerKey::AgentSelf("head".into()), 100, 8)
        .unwrap()
        .unwrap();
    let attempt = freeze(&store, &item, 9);
    assert!(wake(&store, &attempt)["body"]
        .get("notice_record")
        .is_none());
    assert!(store.inbox_mark_sending(&attempt.attempt_id, 9).unwrap());
    store
        .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Landed, 10)
        .unwrap();
    assert_eq!(rig.delivered_at(), Some(10));
    assert_eq!(
        store
            .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Landed, 11)
            .unwrap()
            .changed_items,
        0
    );
    assert_eq!(rig.delivered_at(), Some(10));
}

#[test]
fn paused_worker_holds_admission_and_ready_attempt_until_resume() {
    let rig = Rig::new();
    let store = rig.restart();
    rig.worker(&store);
    start(&store, WORKER_SCOPE);
    finish(&store);
    assert!(store
        .record_task_pause(TASK, "parent", "test", None, 6)
        .unwrap());
    admit_pending(&store, 7).unwrap();
    assert_eq!(rig.total_notices(), 0);
    assert_eq!(rig.delivered_at(), None);
    rig.sql("UPDATE manager_task_pause SET resumed_at=8");
    admit_pending(&store, 9).unwrap();
    let item = only_pending(&store, &worker());
    let attempt = freeze(&store, &item, 10);
    assert!(store
        .record_task_pause(TASK, "parent", "test", None, 11)
        .unwrap());
    assert_eq!(
        PauseAwareReadiness::new(store.clone()).readiness(&item, 12),
        scheduler::Readiness::NotReady
    );
    assert!(!store.inbox_mark_sending(&attempt.attempt_id, 12).unwrap());
    assert_eq!(rig.delivered_at(), None);
    assert!(store.awaited_work_holds_reminders(TASK, 14).unwrap());
    rig.sql("UPDATE manager_task_pause SET resumed_at=13 WHERE resumed_at IS NULL");
    land(&store, &only_pending(&store, &worker()), 14);
    assert_eq!(rig.delivered_at(), Some(14));
    assert!(!store.awaited_work_holds_reminders(TASK, 14).unwrap());
    assert_eq!(rig.total_notices(), 1);
}

#[test]
fn admitted_result_waits_through_temporary_error_and_follows_current_worker_session() {
    let rig = Rig::new();
    let store = rig.restart();
    rig.worker(&store);
    start(&store, WORKER_SCOPE);
    finish(&store);
    admit_pending(&store, 6).unwrap();
    let item = only_pending(&store, &worker());
    rig.sql("UPDATE manager_task SET task_state='error',status_snapshot='error'");
    assert_eq!(store.inbox_sweep_stranded(7).unwrap().total(), 0);
    assert_eq!(
        PauseAwareReadiness::new(store.clone()).readiness(&item, 7),
        scheduler::Readiness::NotReady
    );
    assert_eq!(rig.delivered_at(), None);
    rig.sql("UPDATE manager_task SET task_state='running',status_snapshot='running',session_id='new-worker-session';
             UPDATE session_scope SET scope_epoch=2,bound_session='new-worker-session' WHERE kind='worker';");
    let attempt = freeze(&store, &item, 8);
    assert_eq!(attempt.address["session"], "new-worker-session");
    assert!(store.inbox_mark_sending(&attempt.attempt_id, 8).unwrap());
    store
        .inbox_receipt(&attempt.attempt_id, &ReceiptOutcome::Landed, 9)
        .unwrap();
    assert_eq!(rig.delivered_at(), Some(9));
    assert_eq!(rig.total_notices(), 1);
}

#[test]
fn finish_pointer_participates_in_replay_compare_and_is_copied_to_wake() {
    let rig = Rig::new();
    let store = rig.restart();
    rig.head(&store);
    start(&store, HEAD_SCOPE);
    finish_with_pointer(&store, Some("result!42~/opaque"));
    // An already-ended item answers its current state without changing bytes.
    finish_with_pointer(&store, Some("changed-retry"));
    let pending = store
        .awaited_work_pending_admissions()
        .unwrap()
        .pop()
        .unwrap();
    let handed = store
        .hand_off_awaited_work_notice(&pending, None, 6)
        .unwrap()
        .unwrap();
    let notice = core_notice(&handed);
    let accepted = store.inbox_insert_core_notice(&head(), &notice, 7).unwrap();
    assert_eq!(
        store.inbox_insert_core_notice(&head(), &notice, 8).unwrap(),
        accepted
    );
    let mut changed = notice;
    changed.source["notice_record"]["id"] = json!("different-id");
    assert_eq!(
        store
            .inbox_insert_core_notice(&head(), &changed, 9)
            .unwrap(),
        CoreNoticeOutcome::Refused {
            code: "idempotency_conflict".into()
        }
    );
    drop(store);

    let store = rig.restart();
    admit_pending(&store, 10).unwrap();
    let item = only_pending(&store, &head());
    let mut sibling = changed.clone();
    sibling.family = "consult_completion";
    sibling.idempotency_key = "sibling".into();
    sibling.source = json!({});
    store
        .inbox_insert_core_notice(&head(), &sibling, 10)
        .unwrap();
    let attempt = freeze(&store, &item, 11);
    let record = wake(&store, &attempt);
    assert_eq!(record["kind"], "wake");
    assert_eq!(
        record["body"]["notice_record"],
        json!({"writer":"aft","id":"result!42~/opaque"})
    );
    assert_eq!(record["body"]["items"][0]["kind"], "notice");
    assert_eq!(rig.total_notices(), 1);
}

fn freeze_two_results(second_card: Option<&str>) -> serde_json::Value {
    let rig = Rig::new();
    let store = rig.restart();
    rig.head(&store);
    start(&store, HEAD_SCOPE);
    finish_with_pointer(&store, Some("first-card"));

    let open = OpenParams::new("one", "second/key", "Second result");
    store
        .open_awaited_work(MODULE, Some(HEAD_SCOPE), &open, 6)
        .unwrap()
        .unwrap();
    let finish: FinishParams = serde_json::from_value(json!({
        "instance":"one", "key":open.key, "outcome":"done", "summary":"second completed",
        "notice_record":second_card.map(|id| json!({"writer":MODULE,"id":id})),
    }))
    .unwrap();
    store
        .finish_awaited_work(MODULE, &finish, 7)
        .unwrap()
        .unwrap();
    admit_pending(&store, 8).unwrap();
    let mut items = store.inbox_pending_items(&head()).unwrap();
    assert_eq!(items.len(), 2);
    items.sort_by_key(|item| item.source["work_key"] != KEY);
    assert_eq!(items[0].source["work_key"], KEY);
    assert_eq!(items[1].source["work_key"], open.key);

    // Normal claim selection isolates pointer-bearing notices. Supply both
    // kept results directly to the builder to exercise its fallback policy.
    let claimed = claim(&store, &head(), vec![items[0].item_id.clone()], 9);
    let templates = CoreTemplates::without_store();
    let prepared =
        render::prepare_items(&store, &items, &[], render::RenderMode::Busy, &templates).unwrap();
    let parts = items
        .iter()
        .map(|item| prepared[&item.item_id].as_ref().unwrap())
        .collect::<Vec<_>>();
    let bytes = render::assemble_delivery(&parts, render::RenderMode::Busy, &templates, None, None);
    let commit = BytesCommit {
        attempt_id: claimed.attempt.attempt_id.clone(),
        members: items
            .iter()
            .map(|item| RenderedMember {
                item_id: item.item_id.clone(),
                kept: true,
                render_failed: false,
                counted_only: false,
            })
            .collect(),
        bytes,
        bytes_hash: "test".into(),
        wire_request: json!({"send_id":claimed.attempt.send_id}),
        named_unconfirmed: vec![],
        ride_only_ids: vec![],
        now_ms: 9,
    };
    let wake =
        crate::inbox::wake::freeze(&store, &claimed.attempt, &commit, &items, &prepared, &[])
            .expect("the builder should keep both fallback items");
    let wake: serde_json::Value = serde_json::from_slice(&wake).unwrap();
    assert_eq!(wake["kind"], "wake");
    let body = wake["body"].clone();
    let items = body["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert!(items.iter().all(|item| item["kind"] == "notice"));
    body
}

#[test]
fn wake_with_two_result_pointers_keeps_only_the_fallback_items() {
    let body = freeze_two_results(Some("second-card"));
    assert!(body.get("notice_record").is_none(), "{body}");
}

/// The apps would draw the card in place of both items and hide the second,
/// so a pointer stands for a wake only when its notice is the wake's one item.
#[test]
fn wake_with_one_result_pointer_and_a_second_item_keeps_only_the_fallback_items() {
    let body = freeze_two_results(None);
    assert!(body.get("notice_record").is_none(), "{body}");
}
