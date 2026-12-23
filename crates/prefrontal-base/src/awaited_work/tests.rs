use std::path::PathBuf;

use cortexkit_role_agent_orchestrator::{
    errors::CODES,
    replies::{Item, ItemReply, ItemState, ListReply, SyncReply},
    vectors,
};
use prefrontal_core_store::{
    dev_descriptor, open_migrated_for_tests, session_scope::NewSidekickScope, ScratchDir,
};
use serde::de::DeserializeOwned;
use serde_json::{json, Value};

use super::*;

mod codemode;
mod visibility_tests;

const CORE: &str = "prefrontal";
const PROVIDER: &str = "aft";
const A: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const B: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
const W: &str = "cccccccccccccccccccccccccccccccc";
const TASK: &str = "worker-task";
const NOW: i64 = 10_000;

struct Rig {
    store: Arc<AlfonsoCoreStore>,
    db: PathBuf,
    _scratch: ScratchDir,
}

impl Rig {
    fn new() -> Self {
        let scratch = ScratchDir::new("awaited-work-route");
        let db = scratch.path().join("core.sqlite");
        let store = open_migrated_for_tests(&dev_descriptor(CORE, db.to_string_lossy())).unwrap();
        for (reference, agent) in [(A, "head-a"), (B, "head-b")] {
            store
                .work_status_test_insert_head_scope(
                    reference,
                    1,
                    agent,
                    &format!("session-{agent}"),
                )
                .unwrap();
        }
        Self {
            store: Arc::new(store),
            db,
            _scratch: scratch,
        }
    }

    fn db(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(&self.db).unwrap()
    }

    fn add_worker(&self) {
        self.db()
            .execute_batch(&format!(
                "INSERT INTO manager_task (background_task_id,parent_session_id,parent_directory,
                task_state,status_snapshot,time_created,time_updated,session_id,substrate)
             VALUES ('{TASK}','parent','/worker','running','running',1,1,'not-the-task-id','broca');
             INSERT INTO session_scope (scope_ref,kind,harness,scope_epoch,task_id,
                bound_session,created_at,updated_at)
             VALUES ('{W}','worker','broca',1,'{TASK}','not-the-task-id',1,1);"
            ))
            .unwrap();
    }

    fn retire_a(&self) {
        self.db()
            .execute(
                "UPDATE session_scope SET removed_at = ?2 WHERE scope_ref = ?1",
                (A, NOW),
            )
            .unwrap();
    }

    async fn as_caller(
        &self,
        principal: Option<&Principal>,
        scope: Option<&ScopeStamp>,
        request: Value,
    ) -> HandlerOutcome {
        serve(
            request.get("method").and_then(Value::as_str),
            &serde_json::to_vec(&request).unwrap(),
            Route {
                principal,
                scope,
                module_id: CORE,
            },
            &self.store,
            NOW,
        )
        .await
        .unwrap_or_else(|| panic!("request did not reach the handler: {request}"))
    }

    async fn call(&self, scope: Option<&ScopeStamp>, request: Value) -> HandlerOutcome {
        self.as_caller(Some(&reserved(PROVIDER)), scope, request)
            .await
    }

    async fn sync(&self, instance: &str, keys: &[&str]) -> SyncReply {
        response(
            self.call(
                None,
                request(
                    ops::AWAITED_WORK_SYNC,
                    json!({"instance": instance, "open": keys}),
                ),
            )
            .await,
        )
    }

    async fn open(&self, scope: &ScopeStamp, key: &str) -> Item {
        response::<ItemReply>(self.call(Some(scope), open(key, "original")).await).item
    }
}

#[tokio::test]
async fn terminal_worker_results_wait_for_revival_and_overflow_successor_first_send() {
    for (state, overflow) in [("error", false), ("interrupt", false), ("error", true)] {
        let rig = Rig::new();
        rig.add_worker();
        rig.sync("one", &[]).await;
        let worker = ScopeStamp::new(reserved(CORE), W.to_owned(), 1, ScopeKind::Worker);
        rig.open(&worker, "result").await;
        let kept = rig.open(&worker, "open-during-terminal").await;
        let previous_session = "not-the-task-id";
        let db = rig.db();
        let stop = overflow.then(|| {
            json!({"brocaContextOverflowRevival": {
                "overflowedSession": previous_session, "runId": "overflowed-run",
                "handoff": "saved work", "cause": "overflowed"
            }})
            .to_string()
        });
        db.execute("UPDATE manager_task SET task_state=?2,status_snapshot=?2,progress_json=?3 WHERE background_task_id=?1", (TASK, state, stop)).unwrap();
        response::<ItemReply>(rig.call(None, request(ops::AWAITED_WORK_FINISH, json!({
            "instance":"one", "key":"result", "outcome":"failed", "summary":"retryable failure"
        }))).await);
        assert_eq!(worker_delivery_session(&rig.store, TASK), None);
        assert_eq!(worker_delivery_admission_session(&rig.store, TASK), None);
        assert_eq!(rig.store.list_awaited_work(PROVIDER).unwrap().items, [kept]);

        if overflow {
            db.execute(
                "UPDATE manager_task SET task_state='running' WHERE background_task_id=?1",
                [TASK],
            )
            .unwrap();
            assert_eq!(worker_delivery_admission_session(&rig.store, TASK), None);
        }

        let successor = if overflow {
            "fresh-session"
        } else {
            previous_session
        };
        let revival = overflow.then(|| {
            json!({"brocaContextOverflowRevival": {
                "oldSession": previous_session, "newSession": successor, "runId": "overflowed-run",
                "effectId": "first-send", "handoff": "saved work", "deliveryPending": true,
                "cause": {"kind": "context_overflow_owner_prompt", "evidence": "owner asked"}
            }})
            .to_string()
        });
        db.execute("UPDATE manager_task SET task_state='running',status_snapshot='running',session_id=?2,progress_json=?3 WHERE background_task_id=?1", (TASK, successor, revival)).unwrap();
        if overflow {
            assert_eq!(worker_delivery_session(&rig.store, TASK), None);
            assert_eq!(worker_delivery_admission_session(&rig.store, TASK), None);
            db.execute("UPDATE manager_task SET progress_json=json_set(progress_json,'$.brocaContextOverflowRevival.deliveryPending',json('false')) WHERE background_task_id=?1", [TASK]).unwrap();
            db.execute(
                "UPDATE manager_task SET session_id=?2 WHERE background_task_id=?1",
                (TASK, previous_session),
            )
            .unwrap();
            assert_eq!(worker_delivery_admission_session(&rig.store, TASK), None);
            db.execute(
                "UPDATE manager_task SET session_id=?2 WHERE background_task_id=?1",
                (TASK, successor),
            )
            .unwrap();
        }
        assert_eq!(
            worker_delivery_session(&rig.store, TASK).as_deref(),
            Some(successor)
        );
        assert_eq!(
            worker_delivery_admission_session(&rig.store, TASK).as_deref(),
            Some(successor)
        );
        let pending: bool = db.query_row("SELECT delivered_at_ms IS NULL AND result_dropped_at_ms IS NULL FROM awaited_work WHERE work_key='result'", [], |r| r.get(0)).unwrap();
        assert!(pending, "readiness must not consume or stamp a result");
        assert!(rig
            .store
            .record_task_pause(TASK, "parent", "review", None, NOW + 1)
            .unwrap());
        assert_eq!(worker_delivery_session(&rig.store, TASK), None);
        assert_eq!(worker_delivery_admission_session(&rig.store, TASK), None);
    }
}

#[tokio::test]
async fn worker_notice_admission_does_not_hydrate_retained_runs() {
    let rig = Rig::new();
    rig.add_worker();
    let run = json!({"run_sends": {"prior": {"request": "x".repeat(16_384)}}}).to_string();
    rig.db()
        .execute(
            "UPDATE manager_task SET substrate_run_json=?2 WHERE background_task_id=?1",
            (TASK, run),
        )
        .unwrap();
    rig.sync("one", &[]).await;
    let worker = ScopeStamp::new(reserved(CORE), W.to_owned(), 1, ScopeKind::Worker);
    for key in ["first", "second"] {
        rig.open(&worker, key).await;
        response::<ItemReply>(
            rig.call(
                None,
                request(
                    ops::AWAITED_WORK_FINISH,
                    json!({
                        "instance":"one", "key":key, "outcome":"failed", "summary":"answer"
                    }),
                ),
            )
            .await,
        );
    }
    let parses = prefrontal_core_store::task_run_heartbeat::run_parses_on_this_thread;
    let before_full_read = parses();
    assert_eq!(
        worker_delivery_session(&rig.store, TASK).as_deref(),
        Some("not-the-task-id")
    );
    assert!(parses() > before_full_read);
    let before = parses();
    delivery::admit_pending(&rig.store, NOW).unwrap();
    assert_eq!(parses() - before, 0);
    for key in ["first", "second"] {
        assert!(
            rig.store
                .inbox_core_item_by_source(
                    prefrontal_core_store::awaited_work::delivery::AWAITED_WORK_RESULT,
                    "work_key",
                    key,
                )
                .unwrap()
                .is_some(),
            "missing admitted notice: {key}"
        );
    }
}

#[test]
fn turn_evidence_excludes_newer_non_worker_messages() {
    let m = |role: &str, at: i64, notice: bool, compaction: bool| CanonicalMessage {
        role: role.into(),
        notice,
        parts: vec![],
        created_at: at,
        completed_at: None,
        seq: None,
        message_id: None,
        is_compaction: compaction,
        error: None,
    };
    assert_eq!(
        worker_turn_watermark(&[
            m("assistant", 3, false, false),
            m("user", 4, true, false),
            m("assistant", 5, false, true),
            m("tool", 6, false, false),
            m("user", 7, false, false),
        ]),
        Some(3)
    );
}

#[test]
fn an_awaited_work_read_error_holds_stall_reminders() {
    let rig = Rig::new();
    rig.add_worker();
    assert!(!holds_stall_reminders(&rig.store, TASK, 10));
    rig.db().execute_batch("DROP TABLE awaited_work").unwrap();
    assert!(holds_stall_reminders(&rig.store, TASK, 10));
}

fn reserved(module_id: &str) -> Principal {
    Principal::Reserved {
        module_id: module_id.into(),
    }
}

fn head(scope_ref: &str) -> ScopeStamp {
    ScopeStamp::new(reserved(CORE), scope_ref.to_owned(), 1, ScopeKind::Head)
}

fn request(method: &str, params: Value) -> Value {
    json!({"method": method, "params": params})
}

fn open(key: &str, label: &str) -> Value {
    request(
        ops::AWAITED_WORK_OPEN,
        json!({"instance": "one", "key": key, "label": label}),
    )
}

fn list() -> Value {
    request(ops::AWAITED_WORK_LIST, json!({}))
}

fn finish(instance: &str, key: &str, outcome: &str) -> Value {
    request(
        ops::AWAITED_WORK_FINISH,
        json!({"instance": instance, "key": key, "outcome": outcome, "summary": "result"}),
    )
}

fn progress(instance: &str, key: &str) -> Value {
    request(
        ops::AWAITED_WORK_PROGRESS,
        json!({"instance": instance, "key": key, "text": "update"}),
    )
}

fn cancel(instance: &str, key: &str) -> Value {
    request(
        ops::AWAITED_WORK_CANCEL,
        json!({"instance": instance, "key": key}),
    )
}

fn response<T: DeserializeOwned>(outcome: HandlerOutcome) -> T {
    match outcome {
        HandlerOutcome::Response(bytes) => serde_json::from_slice(&bytes).unwrap(),
        HandlerOutcome::Error { code, message }
        | HandlerOutcome::ErrorWithDetail { code, message, .. } => {
            panic!("expected response, got {code}: {message}")
        }
        _ => panic!("expected response"),
    }
}

fn refusal(outcome: HandlerOutcome, expected: &str) -> String {
    let (code, message, detail) = match outcome {
        HandlerOutcome::Error { code, message } => (code, message, None),
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => (code, message, Some(detail)),
        HandlerOutcome::Response(bytes) => panic!(
            "expected {expected}, got {}",
            String::from_utf8_lossy(&bytes)
        ),
        _ => panic!("expected {expected}"),
    };
    let mut error = json!({"code": code, "message": message});
    if let Some(detail) = detail {
        error["detail"] = detail;
    }
    let error: Refusal = serde_json::from_value(error).unwrap();
    assert!(CODES.contains(&error.code.as_str()));
    assert_eq!(error.code.as_str(), expected, "{}", error.message);
    error.message
}

fn vector(name: &str) -> Value {
    serde_json::from_str(vectors::file(name).unwrap()).unwrap()
}

fn valid_request(vectors: &Value, method: &str) -> Value {
    vectors["valid"]
        .as_array()
        .unwrap()
        .iter()
        .find(|vector| vector["method"] == method)
        .unwrap()
        .clone()
}

#[tokio::test]
async fn valid_envelopes_reach_all_six_handlers() {
    let rig = Rig::new();
    let vectors = vector("requests.json");
    assert_eq!(
        vectors["valid"].as_array().unwrap().len(),
        REQUIRED_OPS.len()
    );
    let call = |method| valid_request(&vectors, method);

    let sync: SyncReply = response(rig.call(None, call(ops::AWAITED_WORK_SYNC)).await);
    assert!(sync.lost.is_empty());
    assert_eq!(sync.unknown, ["work!42~", "work!43~"]);
    let opened: ItemReply = response(rig.call(Some(&head(A)), call(ops::AWAITED_WORK_OPEN)).await);
    assert_eq!(opened.item.key, "work!42~");
    assert_eq!(opened.item.state, ItemState::Open);
    let listed: ListReply = response(rig.call(None, call(ops::AWAITED_WORK_LIST)).await);
    assert_eq!(listed.items, [opened.item.clone()]);
    let progressed: ItemReply = response(rig.call(None, call(ops::AWAITED_WORK_PROGRESS)).await);
    assert_eq!(progressed, opened);
    let finished: ItemReply = response(rig.call(None, call(ops::AWAITED_WORK_FINISH)).await);
    assert_eq!(finished.item.state, ItemState::Done);
    for replay in [call(ops::AWAITED_WORK_CANCEL), vectors["null_more"].clone()] {
        assert_eq!(
            response::<ItemReply>(rig.call(None, replay).await),
            finished
        );
    }
}

#[tokio::test]
async fn published_card_vectors_set_the_card_on_open_and_progress() {
    let rig = Rig::new();
    let requests = vector("requests.json");
    let _: SyncReply = response(
        rig.call(None, valid_request(&requests, ops::AWAITED_WORK_SYNC))
            .await,
    );
    let opened: Value = response(
        rig.call(Some(&head(A)), requests["open_card_id"].clone())
            .await,
    );
    let replies = vector("replies.json");
    let mut expected = replies["item"]
        .as_array()
        .unwrap()
        .iter()
        .find(|reply| reply["item"].get("card_id").is_some())
        .unwrap()
        .clone();
    expected["item"]["opened_at_ms"] = json!(NOW);
    assert_eq!(opened, expected);

    let bounds = vector("bounds.json");
    let minimum = bounds
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["name"] == "card_id minimum")
        .unwrap();
    let replay: Value = response(rig.call(Some(&head(A)), minimum["request"].clone()).await);
    assert_eq!(
        replay, opened,
        "reopening does not change the original card"
    );

    let mut progress = requests["progress_card_id"].clone();
    progress["params"]["card_id"] = json!("replacement-card");
    let updated: Value = response(rig.call(None, progress).await);
    assert_eq!(updated["item"]["card_id"], "replacement-card");
    let listed: Value = response(rig.call(None, list()).await);
    assert_eq!(listed["items"], json!([updated["item"]]));
}

#[tokio::test]
async fn published_card_vectors_clear_the_card_on_progress_without_one() {
    let rig = Rig::new();
    let requests = vector("requests.json");
    let call = |method| valid_request(&requests, method);
    let _: SyncReply = response(rig.call(None, call(ops::AWAITED_WORK_SYNC)).await);
    let _: ItemReply = response(rig.call(Some(&head(A)), call(ops::AWAITED_WORK_OPEN)).await);
    let set: Value = response(rig.call(None, requests["progress_card_id"].clone()).await);
    let cleared: Value = response(rig.call(None, call(ops::AWAITED_WORK_PROGRESS)).await);
    let listed: Value = response(rig.call(None, list()).await);
    assert_eq!(
        (
            set["item"]["card_id"].as_str(),
            cleared["item"].get("card_id")
        ),
        (Some("card!7~"), None)
    );
    assert_eq!(listed["items"], json!([cleared["item"]]));
}

#[tokio::test]
async fn published_card_vectors_clear_the_last_card_on_finish() {
    let rig = Rig::new();
    let requests = vector("requests.json");
    let call = |method| valid_request(&requests, method);
    let _: SyncReply = response(rig.call(None, call(ops::AWAITED_WORK_SYNC)).await);
    let _: ItemReply = response(rig.call(Some(&head(A)), call(ops::AWAITED_WORK_OPEN)).await);
    let updated: Value = response(rig.call(None, requests["progress_card_id"].clone()).await);
    assert_eq!(updated["item"]["card_id"], "card!7~");
    let finished: Value = response(rig.call(None, call(ops::AWAITED_WORK_FINISH)).await);
    assert_eq!(finished["item"]["state"], "done");
    assert!(finished["item"].get("card_id").is_none());
}

#[tokio::test]
async fn cancel_sync_loss_and_owner_end_clear_the_card() {
    let rig = Rig::new();
    rig.sync("one", &[]).await;
    for (scope, key) in [(A, "cancelled"), (A, "lost"), (B, "owner-ended")] {
        let mut request = open(key, "Waiting for approval");
        request["params"]["card_id"] = json!("card!7~");
        let opened: Value = response(rig.call(Some(&head(scope)), request).await);
        assert_eq!(opened["item"]["card_id"], "card!7~");
    }
    let cancelled: Value = response(rig.call(None, cancel("one", "cancelled")).await);
    assert_eq!(cancelled["item"]["state"], "cancelled");
    assert!(cancelled["item"].get("card_id").is_none());

    assert_eq!(rig.sync("two", &["owner-ended"]).await.lost, ["lost"]);
    rig.db()
        .execute(
            "UPDATE session_scope SET removed_at = ?2 WHERE scope_ref = ?1",
            (B, NOW),
        )
        .unwrap();
    for (key, state) in [("lost", "lost"), ("owner-ended", "session_ended")] {
        let ended: Value = response(rig.call(None, finish("two", key, "done")).await);
        assert_eq!(ended["item"]["state"], state);
        assert!(ended["item"].get("card_id").is_none(), "{ended}");
    }
}

#[tokio::test]
async fn malformed_envelopes_and_invalid_bounds_use_the_contract_error_form() {
    let rig = Rig::new();
    for case in vector("requests.json")["malformed"].as_array().unwrap() {
        let message = refusal(
            rig.call(Some(&head(A)), case["request"].clone()).await,
            "invalid_params",
        );
        assert!(
            message.starts_with("request: "),
            "{}: {message}",
            case["name"]
        );
    }
    for case in vector("bounds.json").as_array().unwrap() {
        let Some(field) = case["invalid_field"].as_str() else {
            continue;
        };
        let message = refusal(
            rig.call(Some(&head(A)), case["request"].clone()).await,
            "invalid_params",
        );
        assert!(
            message.starts_with(&format!("{field}: ")),
            "{}: {message}",
            case["name"]
        );
    }
}

#[tokio::test]
async fn caller_not_module_precedes_a_malformed_request() {
    let rig = Rig::new();
    let bad = json!({"method": "awaited_work.open"});
    for principal in [None, Some(&Principal::Direct), Some(&Principal::Unverified)] {
        refusal(
            rig.as_caller(principal, None, bad.clone()).await,
            "caller_not_module",
        );
    }
}

#[tokio::test]
async fn invalid_params_precedes_sync_required() {
    let rig = Rig::new();
    let message = refusal(rig.call(None, open("key", "")).await, "invalid_params");
    assert!(message.starts_with("label: "));
}

#[tokio::test]
async fn sync_required_precedes_scope_lookup() {
    let rig = Rig::new();
    refusal(
        rig.call(None, open("first", "label")).await,
        "sync_required",
    );
}

#[tokio::test]
async fn a_foreign_stamp_cannot_name_a_local_ended_scope() {
    let rig = Rig::new();
    rig.sync("one", &[]).await;
    rig.retire_a();
    let foreign = ScopeStamp::new(reserved("other"), A.to_owned(), 1, ScopeKind::Head);
    refusal(
        rig.call(Some(&foreign), open("first", "label")).await,
        "not_orchestrator_session",
    );
}

#[tokio::test]
async fn unscoped_unregistered_and_sidekick_opens_are_refused() {
    let rig = Rig::new();
    rig.sync("one", &[]).await;
    let sidekick = rig
        .store
        .register_sidekick_session_scope(
            &NewSidekickScope {
                session: "sidekick-session".into(),
                request_id: "sidekick-request".into(),
                task_position: 1,
                binding_root: "/fixture".into(),
                tools_json: "{}".into(),
                parent_ref: Some(A.into()),
                expires_at_ms: None,
            },
            NOW,
        )
        .unwrap()
        .unwrap();
    let sidekick = ScopeStamp::new(
        reserved(CORE),
        sidekick.scope_ref,
        sidekick.scope_epoch,
        ScopeKind::Worker,
    );
    for scope in [
        None,
        Some(&head("dddddddddddddddddddddddddddddddd")),
        Some(&sidekick),
    ] {
        refusal(
            rig.call(scope, open("first", "label")).await,
            "not_orchestrator_session",
        );
    }
    assert!(response::<ListReply>(rig.call(None, list()).await)
        .items
        .is_empty());
}

#[tokio::test]
async fn session_ended_precedes_reopening_the_same_open_key() {
    let rig = Rig::new();
    rig.sync("one", &[]).await;
    rig.open(&head(A), "first").await;
    // Mark only the scope ended to exercise the collision with an open row.
    rig.retire_a();
    refusal(
        rig.call(Some(&head(A)), open("first", "reopen")).await,
        "session_ended",
    );
}

#[tokio::test]
async fn session_ended_precedes_key_reused_for_its_tombstone() {
    let rig = Rig::new();
    rig.sync("one", &[]).await;
    rig.open(&head(A), "first").await;
    rig.retire_a();
    refusal(
        rig.call(Some(&head(A)), open("first", "reopen")).await,
        "session_ended",
    );
    let ended: ItemReply = response(rig.call(None, finish("one", "first", "done")).await);
    assert_eq!(ended.item.state, ItemState::SessionEnded);
    assert_eq!(ended.item.ended_at_ms, Some(NOW as u64));
}

async fn fill_head_a(rig: &Rig) -> Item {
    rig.sync("one", &[]).await;
    let original = rig.open(&head(A), "first").await;
    for i in 1..32 {
        rig.open(&head(A), &format!("item-{i}")).await;
    }
    original
}

#[tokio::test]
async fn reopening_the_same_item_precedes_the_open_cap() {
    let rig = Rig::new();
    let original = fill_head_a(&rig).await;
    let replay: ItemReply = response(rig.call(Some(&head(A)), open("first", "replacement")).await);
    assert_eq!(replay.item, original);
    refusal(
        rig.call(Some(&head(A)), open("overflow", "new key")).await,
        "too_many_open",
    );
}

#[tokio::test]
async fn key_reused_precedes_the_open_cap() {
    let rig = Rig::new();
    fill_head_a(&rig).await;
    rig.open(&head(B), "taken").await;
    refusal(
        rig.call(Some(&head(A)), open("taken", "new label")).await,
        "key_reused",
    );
}

#[tokio::test]
async fn mutating_another_modules_ended_item_returns_unknown_key_not_the_item() {
    let rig = Rig::new();
    rig.sync("one", &[]).await;
    rig.open(&head(A), "first").await;
    response::<ItemReply>(rig.call(None, cancel("one", "first")).await);
    let other = reserved("other");
    response::<SyncReply>(
        rig.as_caller(
            Some(&other),
            None,
            request(ops::AWAITED_WORK_SYNC, json!({"instance":"one", "open":[]})),
        )
        .await,
    );
    for key in ["first", "missing"] {
        for mutation in [
            finish("one", key, "done"),
            progress("one", key),
            cancel("one", key),
        ] {
            refusal(
                rig.as_caller(Some(&other), Some(&head(A)), mutation).await,
                "unknown_key",
            );
        }
    }
}

#[tokio::test]
async fn list_has_no_instance_and_stale_mutations_leave_items_unchanged() {
    let rig = Rig::new();
    assert!(response::<ListReply>(rig.call(None, list()).await)
        .items
        .is_empty());
    rig.sync("one", &[]).await;
    let first = rig.open(&head(A), "first").await;
    let second = rig.open(&head(B), "second").await;
    rig.open(&head(A), "omitted").await;
    let other = reserved("other");
    response::<SyncReply>(
        rig.as_caller(
            Some(&other),
            None,
            request(ops::AWAITED_WORK_SYNC, json!({"instance":"one", "open":[]})),
        )
        .await,
    );
    response::<ItemReply>(
        rig.as_caller(
            Some(&other),
            Some(&head(A)),
            open("foreign", "other module's work"),
        )
        .await,
    );
    let sync = rig.sync("two", &["first", "second", "absent"]).await;
    assert_eq!(sync.lost, ["omitted"]);
    assert_eq!(sync.unknown, ["absent"]);
    for key in ["first", "omitted", "absent"] {
        for mutation in [
            finish("one", key, "done"),
            progress("one", key),
            cancel("one", key),
        ] {
            refusal(rig.call(None, mutation).await, "sync_required");
        }
    }
    refusal(
        rig.call(Some(&head(A)), open("stale-open", "old instance"))
            .await,
        "sync_required",
    );
    assert_eq!(
        response::<ListReply>(rig.call(Some(&head(B)), list()).await).items,
        [first, second]
    );
    let lost: ItemReply = response(rig.call(None, cancel("two", "omitted")).await);
    assert_eq!(lost.item.state, ItemState::Lost);
    let progress: Option<String> = rig
        .db()
        .query_row(
            "SELECT progress_text FROM awaited_work WHERE work_key = 'first'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(progress, None);
}

#[tokio::test]
async fn mutations_ignore_route_scope_and_use_plain_module_and_stored_task_owner() {
    let rig = Rig::new();
    rig.add_worker();
    rig.sync("one", &[]).await;
    let worker = ScopeStamp::new(reserved(CORE), W.to_owned(), 1, ScopeKind::Worker);
    let other_session = head(B);
    for (i, mutation_scope) in [None, Some(&other_session)].into_iter().enumerate() {
        let failed_key = format!("failure-{i}");
        let cancelled_key = format!("cancel-{i}");
        let opened = rig.open(&worker, &failed_key).await;
        rig.open(&worker, &cancelled_key).await;
        let progressed: ItemReply =
            response(rig.call(mutation_scope, progress("one", &failed_key)).await);
        assert_eq!(progressed.item, opened);
        let row: (String, String, String, String) = rig.db().query_row(
            "SELECT module_id, owner_kind, owner_id, progress_text FROM awaited_work WHERE work_key = ?1",
            [&failed_key], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        ).unwrap();
        assert_eq!(
            row,
            (
                PROVIDER.into(),
                "worker".into(),
                TASK.into(),
                "update".into()
            )
        );
        let failed: ItemReply = response(
            rig.call(mutation_scope, finish("one", &failed_key, "failed"))
                .await,
        );
        assert_eq!(failed.item.state, ItemState::Failed);
        let cancelled: ItemReply = response(
            rig.call(mutation_scope, cancel("one", &cancelled_key))
                .await,
        );
        assert_eq!(cancelled.item.state, ItemState::Cancelled);
        assert_eq!(cancelled.item.ended_at_ms, Some(NOW as u64));
        for mutation in [
            finish("one", &failed_key, "done"),
            progress("one", &failed_key),
            cancel("one", &failed_key),
        ] {
            assert_eq!(
                response::<ItemReply>(rig.call(mutation_scope, mutation).await),
                failed
            );
        }
    }
}

#[tokio::test]
async fn published_notice_record_vectors_require_the_authenticated_writer() {
    let rig = Rig::new();
    let vectors = vector("requests.json");
    let progress = vectors["progress_notice_record"].clone();
    let finish = vectors["finish_notice_record"].clone();
    let writer = reserved(
        progress["params"]["notice_record"]["writer"]
            .as_str()
            .unwrap(),
    );
    let instance = progress["params"]["instance"].as_str().unwrap();
    let key = progress["params"]["key"].as_str().unwrap();
    let scope = head(A);
    let message = refusal(
        rig.call(Some(&scope), progress.clone()).await,
        "invalid_params",
    );
    assert!(message.starts_with("notice_record.writer: "));
    let message = refusal(rig.call(None, finish.clone()).await, "invalid_params");
    assert!(message.starts_with("notice_record.writer: "));

    let _: SyncReply = response(
        rig.as_caller(
            Some(&writer),
            None,
            request(
                ops::AWAITED_WORK_SYNC,
                json!({"instance":instance,"open":[]}),
            ),
        )
        .await,
    );
    let _: ItemReply = response(
        rig.as_caller(
            Some(&writer),
            Some(&scope),
            request(
                ops::AWAITED_WORK_OPEN,
                json!({"instance":instance,"key":key,"label":"pointer"}),
            ),
        )
        .await,
    );
    let progressed: ItemReply = response(rig.as_caller(Some(&writer), None, progress).await);
    assert_eq!(progressed.item.state, ItemState::Open);
    let finished: ItemReply = response(rig.as_caller(Some(&writer), None, finish.clone()).await);
    assert_eq!(finished.item.state, ItemState::Done);
    assert_eq!(
        response::<ItemReply>(rig.as_caller(Some(&writer), None, finish).await),
        finished
    );
}
