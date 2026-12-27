use super::*;
use prefrontal_core::manager::{store::ManagerTaskStore, RecordTaskInput};
use prefrontal_core_store::inbox::InboxTarget;

const HEAD_REF: &str = "0123456789abcdef0123456789abcdef";
const OTHER_HEAD_REF: &str = "fedcba9876543210fedcba9876543210";

struct Fixture {
    scratch: prefrontal_core_store::ScratchDir,
    store: Arc<AlfonsoCoreStore>,
    worker: ScopeStamp,
    head: ScopeStamp,
}

fn stamp(scope_ref: &str, kind: &str, agent: Option<&str>) -> ScopeStamp {
    let mut attributes = json!({});
    if let Some(agent) = agent {
        attributes["agent_id"] = json!(agent);
    }
    serde_json::from_value(json!({
        "owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},
        "ref":scope_ref,"scope_epoch":1,"kind":kind,"owner_authorized":true,"attributes":attributes
    }))
    .unwrap()
}

impl Fixture {
    fn new() -> Self {
        let scratch = prefrontal_core_store::ScratchDir::new("worker-escape");
        let descriptor = prefrontal_core_store::dev_descriptor(
            "worker-escape",
            scratch.join("store.db").to_string_lossy(),
        );
        let store = Arc::new(prefrontal_core_store::open_migrated_for_tests(&descriptor).unwrap());
        let fixture = Self {
            worker: stamp(HEAD_REF, "worker", None),
            head: stamp(HEAD_REF, "head", Some("head-a")),
            scratch,
            store,
        };
        fixture.sql(
            "INSERT INTO session_scope(scope_ref,kind,scope_epoch,harness,agent_id,bound_session,created_at,updated_at)
             VALUES (?1,'head',1,'opencode','head-a','opencode:head-session',0,0)",
            [HEAD_REF],
        );
        fixture
            .store
            .register_inbox_test_head("head-a", "opencode", "head-session")
            .unwrap();
        let worker = fixture.add_worker("bg_escape", "Fix the release build");
        Self { worker, ..fixture }
    }

    /// A running worker execution of head-a with its own live worker scope.
    fn add_worker(&self, task: &str, title: &str) -> ScopeStamp {
        self.store
            .record_task(
                &RecordTaskInput {
                    background_task_id: task.into(),
                    description: Some(title.into()),
                    parent_session_id: Some("head-session".into()),
                    task_state: Some("running".into()),
                    status_snapshot: "running".into(),
                    ..Default::default()
                },
                0,
            )
            .unwrap();
        self.sql(
            "UPDATE session_scope SET scope_epoch=1,harness='broca',bound_session='broca:'||task_id,parent_ref=?1
             WHERE task_id=?2",
            [HEAD_REF, task],
        );
        let scope_ref: String = self
            .conn()
            .query_row(
                "SELECT scope_ref FROM session_scope WHERE task_id=?1",
                [task],
                |row| row.get(0),
            )
            .unwrap();
        stamp(&scope_ref, "worker", None)
    }

    fn conn(&self) -> rusqlite::Connection {
        rusqlite::Connection::open(self.scratch.join("store.db")).unwrap()
    }

    fn sql<P: rusqlite::Params>(&self, sql: &str, params: P) {
        self.conn().execute(sql, params).unwrap();
    }

    async fn call_as(
        &self,
        module: &str,
        scope: Option<&ScopeStamp>,
        method: &str,
        params: Value,
    ) -> Result<Value, (String, String, Value)> {
        let principal = Principal::Reserved {
            module_id: module.into(),
        };
        let body = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
        outcome(
            serve(
                Some(method),
                &body,
                Route {
                    principal: Some(&principal),
                    scope,
                },
                &self.store,
                crate::clock::now_ms,
            )
            .await
            .expect("worker escape ops are served here"),
        )
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value, (String, String, Value)> {
        self.call_as("aft", Some(&self.worker), method, params)
            .await
    }

    async fn request(&self, key: &str) -> Value {
        self.call(REQUEST_OP, request_params(key)).await.unwrap()
    }

    async fn wait(&self, id: &str, budget_ms: u64) -> Value {
        self.call(WAIT_OP, json!({"request_id": id, "budget_ms": budget_ms}))
            .await
            .unwrap()
    }

    fn answer(&self, id: &str, prompt: &str) -> String {
        head::answer(
            &self.store,
            Some("head-a"),
            id,
            prompt,
            crate::clock::now_ms(),
        )
        .unwrap()
    }

    fn question(&self, id: &str) -> prefrontal_core_store::inbox::InboxItem {
        let row = self.store.worker_escape(id).unwrap().unwrap();
        self.store
            .inbox_get(row.inbox_item_id.as_deref().expect("a question was filed"))
            .unwrap()
            .unwrap()
    }

    fn head_items(&self) -> usize {
        self.store
            .inbox_pending_items(&InboxTarget::Head("head-a".into()))
            .unwrap()
            .into_iter()
            .filter(|item| item.family == prefrontal_core_store::worker_escape::INBOX_FAMILY)
            .count()
    }
}

fn outcome(outcome: HandlerOutcome) -> Result<Value, (String, String, Value)> {
    match outcome {
        HandlerOutcome::Response(bytes) => Ok(serde_json::from_slice(&bytes).unwrap()),
        HandlerOutcome::Error { code, message } => Err((code, message, Value::Null)),
        HandlerOutcome::ErrorWithDetail {
            code,
            message,
            detail,
        } => Err((code, message, detail)),
        other => panic!("unexpected outcome {other:?}"),
    }
}

fn request_params(key: &str) -> Value {
    json!({
        "request_key": key,
        "command": "cargo publish --dry-run",
        "folder": "/work/release",
        "reason": "The sandbox blocks the registry.",
        "shell": "bash",
        "tool_call_id": "call-1",
    })
}

fn id(reply: &Value) -> String {
    reply["request_id"].as_str().expect("request_id").to_owned()
}

#[tokio::test]
async fn only_the_shell_provider_on_a_worker_scope_is_admitted() {
    let f = Fixture::new();
    let params = request_params("admit");
    let pending = f.call(REQUEST_OP, params.clone()).await.unwrap();
    assert_eq!(pending["state"], "pending");

    let mut foreign = f.worker.clone();
    foreign.owner = Principal::Reserved {
        module_id: "other".into(),
    };
    for (module, scope) in [
        ("aft", Some(&f.head)),
        ("aft", None),
        ("aft", Some(&foreign)),
        ("broca", Some(&f.worker)),
    ] {
        for method in [REQUEST_OP, WAIT_OP, CANCEL_OP] {
            let (code, _, _) = f
                .call_as(module, scope, method, json!({"request_id": id(&pending)}))
                .await
                .unwrap_err();
            assert_eq!(code, NOT_PERMITTED, "{module} {method}");
        }
    }
    let body = serde_json::to_vec(&json!({"method": REQUEST_OP, "params": params})).unwrap();
    let unscoped = serve(
        Some(REQUEST_OP),
        &body,
        Route {
            principal: None,
            scope: Some(&f.worker),
        },
        &f.store,
        crate::clock::now_ms,
    )
    .await
    .unwrap();
    assert_eq!(outcome(unscoped).unwrap_err().0, NOT_PERMITTED);
    assert!(serve(
        Some("awaited_work.open"),
        b"{}",
        Route {
            principal: None,
            scope: None
        },
        &f.store,
        crate::clock::now_ms
    )
    .await
    .is_none());
}

#[tokio::test]
async fn invalid_params_name_the_field_and_record_nothing() {
    let f = Fixture::new();
    let long = |n: usize| json!("x".repeat(n));
    for (field, value) in [
        ("shell", json!("zsh")),
        ("shell", Value::Null),
        ("folder", json!("relative/dir")),
        (
            "folder",
            json!(format!("/{}", "d".repeat(FOLDER_MAX_BYTES))),
        ),
        ("command", long(COMMAND_MAX_BYTES + 1)),
        ("command", json!("  ")),
        ("reason", long(REASON_MAX_BYTES + 1)),
        ("request_key", json!(7)),
        ("tool_call_id", json!(false)),
    ] {
        let mut params = request_params("bad");
        params[field] = value;
        let (code, message, detail) = f.call(REQUEST_OP, params).await.unwrap_err();
        assert_eq!(code, INVALID_PARAMS, "{field}");
        assert_eq!(detail["field"], field, "{message}");
        assert!(message.starts_with(&format!("{field}: ")), "{message}");
    }
    let mut params = request_params("bad");
    params["extra"] = json!(1);
    assert_eq!(
        f.call(REQUEST_OP, params).await.unwrap_err().0,
        INVALID_PARAMS
    );
    for folder in ["C:\\work", "\\\\server\\share", "/"] {
        let mut params = request_params(folder);
        params["folder"] = json!(folder);
        params["shell"] = json!("powershell");
        assert_eq!(
            f.call(REQUEST_OP, params).await.unwrap()["state"],
            "pending"
        );
    }
    let (code, _, detail) = f
        .call(WAIT_OP, json!({"request_id": "bg_1", "budget_ms": 0}))
        .await
        .unwrap_err();
    assert_eq!(
        (code.as_str(), &detail["field"]),
        (INVALID_PARAMS, &json!("request_id"))
    );
    assert!(f
        .store
        .worker_escape_by_key(&f.worker.scope_ref, "bad")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn a_pending_request_files_one_question_and_retries_return_it() {
    let f = Fixture::new();
    let first = f.request("retry").await;
    assert_eq!(first["state"], "pending");
    assert!(id(&first).starts_with("esc_"));
    let again = f.request("retry").await;
    assert_eq!(again, first);
    assert_eq!(f.head_items(), 1);

    let item = f.question(&id(&first));
    assert_eq!(item.target, InboxTarget::Head("head-a".into()));
    assert!(item.passes_dnd(prefrontal_core_store::inbox::DndHold::AgentSelf));
    let cortexkit_role_agent_inbox::post::Content::Text(text) = &item.notice.content else {
        panic!("question is text")
    };
    for expected in [
        "cargo publish --dry-run",
        "/work/release",
        "The sandbox blocks the registry.",
        "Shell: bash",
        "\"Fix the release build\"",
        &format!("id=\"{}\"", id(&first)),
    ] {
        assert!(text.text.contains(expected), "{expected}: {}", text.text);
    }

    assert!(f
        .answer(&id(&first), "run: published")
        .contains(&id(&first)));
    let answered = f.request("retry").await;
    assert_eq!(answered, json!({"decision": "ran", "output": "published"}));
}

#[tokio::test]
async fn each_head_answer_reaches_the_waiting_worker() {
    let f = Fixture::new();
    for (key, prompt, expected) in [
        (
            "ran",
            "run:\nok\n",
            json!({"decision": "ran", "output": "ok"}),
        ),
        (
            "declined",
            "Decline: not on main",
            json!({"decision": "declined", "note": "not on main"}),
        ),
        ("declined-bare", "decline", json!({"decision": "declined"})),
        ("forward", " forward ", json!({"decision": "forward"})),
    ] {
        let id = id(&f.request(key).await);
        assert_eq!(f.wait(&id, 0).await, json!({"state": "pending"}));
        let item = f.question(&id).item_id;
        let reply = f.answer(&id, prompt);
        assert!(!reply.starts_with("Error:"), "{reply}");
        assert_eq!(f.wait(&id, 0).await, expected, "{key}");
        let item = f.store.inbox_get(&item).unwrap().unwrap();
        assert_eq!(item.retired_reason.as_deref(), Some("withdrawn"), "{key}");
        let late = f.answer(&id, "forward");
        assert!(
            late.starts_with("Error:") && late.contains("already closed"),
            "{late}"
        );
        assert_eq!(
            f.wait(&id, 0).await,
            expected,
            "{key} keeps its first answer"
        );
    }
}

#[tokio::test]
async fn a_long_wait_wakes_on_the_answer() {
    let f = Arc::new(Fixture::new());
    let id = id(&f.request("wake").await);
    let waiter = tokio::spawn({
        let f = Arc::clone(&f);
        let id = id.clone();
        async move { f.wait(&id, WAIT_MAX_MS * 5).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished());
    let started = std::time::Instant::now();
    f.answer(&id, "decline");
    let reply = tokio::time::timeout(Duration::from_secs(10), waiter)
        .await
        .expect("the answer wakes the wait")
        .unwrap();
    assert_eq!(reply, json!({"decision": "declined"}));
    assert!(started.elapsed() < Duration::from_secs(10));
}

#[tokio::test]
async fn the_wait_budget_is_capped() {
    let f = Fixture::new();
    let id = id(&f.request("cap").await);
    tokio::time::pause();
    let started = tokio::time::Instant::now();
    assert_eq!(f.wait(&id, u64::MAX).await, json!({"state": "pending"}));
    let waited = started.elapsed();
    assert!(
        waited >= Duration::from_millis(WAIT_MAX_MS)
            && waited < Duration::from_millis(WAIT_MAX_MS + 1_000),
        "{waited:?}"
    );
}

#[tokio::test]
async fn a_bad_answer_records_nothing_and_another_head_cannot_answer() {
    let f = Fixture::new();
    let id = id(&f.request("bad-answer").await);
    for prompt in ["yes", "run it", "", "approve: go ahead"] {
        let reply = f.answer(&id, prompt);
        assert!(
            reply.starts_with("Error:") && reply.contains("run: <output>"),
            "{reply}"
        );
    }
    for head in [Some("head-b"), None] {
        let reply = head::answer(&f.store, head, &id, "run: x", crate::clock::now_ms()).unwrap();
        assert!(reply.starts_with("Error:"), "{reply}");
    }
    assert_eq!(f.wait(&id, 0).await, json!({"state": "pending"}));
    assert_eq!(f.head_items(), 1);
}

#[tokio::test]
async fn output_is_cut_to_the_bound_with_a_marker() {
    let f = Fixture::new();
    let id = id(&f.request("long").await);
    let output = "é".repeat(OUTPUT_MAX_BYTES);
    f.answer(&id, &format!("run: {output}"));
    let reply = f.wait(&id, 0).await;
    let text = reply["output"].as_str().unwrap();
    assert!(text.len() <= OUTPUT_MAX_BYTES, "{}", text.len());
    assert!(text.len() > OUTPUT_MAX_BYTES - 200);
    assert!(text.ends_with(&format!(
        "the Fonso's full reply was {} bytes.]",
        output.len()
    )));
    assert!(text.starts_with("éé"));
    assert_eq!(head::bound("short", OUTPUT_MAX_BYTES), "short");
}

#[tokio::test]
async fn cancel_withdraws_a_pending_question_and_repeats_harmlessly() {
    let f = Fixture::new();
    let id = id(&f.request("cancel").await);
    let item = f.question(&id).item_id;
    for _ in 0..2 {
        assert_eq!(
            f.call(CANCEL_OP, json!({"request_id": id})).await.unwrap(),
            json!({"cancelled": true})
        );
    }
    assert_eq!(
        f.store
            .inbox_get(&item)
            .unwrap()
            .unwrap()
            .retired_reason
            .as_deref(),
        Some("withdrawn")
    );
    assert_eq!(f.head_items(), 0);
    assert_eq!(f.wait(&id, 0).await, json!({"state": "cancelled"}));
    assert!(f.answer(&id, "run: late").contains("already closed"));
    assert_eq!(
        f.call(CANCEL_OP, json!({"request_id": "esc_00000000000000ff"}))
            .await
            .unwrap(),
        json!({"cancelled": true}),
        "an unknown id"
    );
}

#[tokio::test]
async fn cancel_after_an_answer_keeps_and_returns_that_answer() {
    let f = Fixture::new();
    for (key, prompt, expected) in [
        (
            "ran",
            "run: done",
            json!({"cancelled": false, "decision": "ran", "output": "done"}),
        ),
        (
            "declined",
            "decline: no",
            json!({"cancelled": false, "decision": "declined", "note": "no"}),
        ),
        (
            "declined-bare",
            "decline",
            json!({"cancelled": false, "decision": "declined"}),
        ),
        (
            "forward",
            "forward",
            json!({"cancelled": false, "decision": "forward"}),
        ),
    ] {
        let id = id(&f.request(key).await);
        f.answer(&id, prompt);
        let before = f.wait(&id, 0).await;
        for _ in 0..2 {
            assert_eq!(
                f.call(CANCEL_OP, json!({"request_id": id})).await.unwrap(),
                expected,
                "{key}"
            );
        }
        assert_eq!(f.wait(&id, 0).await, before, "{key} keeps its answer");
    }
    // A head that went away forwards the request; cancel reports that answer.
    let id = id(&f.request("head-gone").await);
    f.sql(
        "UPDATE session_scope SET removed_at=5 WHERE scope_ref=?1",
        [HEAD_REF],
    );
    assert_eq!(
        f.call(CANCEL_OP, json!({"request_id": id})).await.unwrap(),
        json!({"cancelled": false, "decision": "forward"})
    );
}

#[tokio::test]
async fn cancel_by_key_withdraws_a_pending_question_and_refuses_a_retry() {
    let f = Fixture::new();
    let id = id(&f.request("withdraw-pending").await);
    for _ in 0..2 {
        assert_eq!(
            f.call(CANCEL_OP, json!({"request_key": "withdraw-pending"}))
                .await,
            Ok(json!({"cancelled": true}))
        );
    }
    assert_eq!(f.wait(&id, 0).await, json!({"state": "cancelled"}));
    assert_eq!(f.question(&id).retired_reason.as_deref(), Some("withdrawn"));
    assert_eq!(f.head_items(), 0);
    let (code, _, _) = f
        .call(REQUEST_OP, request_params("withdraw-pending"))
        .await
        .unwrap_err();
    assert_eq!(code, "request_withdrawn");
}

#[tokio::test]
async fn cancel_by_key_tombstones_an_unseen_key_without_filing_a_question() {
    let f = Fixture::new();
    for _ in 0..2 {
        assert_eq!(
            f.call(CANCEL_OP, json!({"request_key": "withdraw-unseen"}))
                .await,
            Ok(json!({"cancelled": true}))
        );
        let (code, _, _) = f
            .call(REQUEST_OP, request_params("withdraw-unseen"))
            .await
            .unwrap_err();
        assert_eq!(code, "request_withdrawn");
    }
    let row = f
        .store
        .worker_escape_by_key(&f.worker.scope_ref, "withdraw-unseen")
        .unwrap()
        .unwrap();
    assert_eq!(row.state, EscapeState::Cancelled);
    assert!(row.command.is_empty());
    assert!(row.inbox_item_id.is_none());
    assert_eq!(f.head_items(), 0);
}

#[tokio::test]
async fn cancel_by_key_after_an_answer_keeps_and_returns_that_answer() {
    let f = Fixture::new();
    let id = id(&f.request("withdraw-answered").await);
    f.answer(&id, "decline: use the checklist");
    for _ in 0..2 {
        assert_eq!(
            f.call(CANCEL_OP, json!({"request_key": "withdraw-answered"}))
                .await,
            Ok(json!({"cancelled": false, "decision": "declined", "note": "use the checklist"}))
        );
    }
    let decision = json!({"decision": "declined", "note": "use the checklist"});
    assert_eq!(f.wait(&id, 0).await, decision);
    assert_eq!(f.request("withdraw-answered").await, decision);
}

#[tokio::test]
async fn cancel_by_key_requires_exactly_one_selector_without_changing_the_request() {
    let f = Fixture::new();
    let id = id(&f.request("cancel-selector").await);
    for params in [
        json!({"request_id": id, "request_key": "cancel-selector"}),
        json!({"request_id": id, "request_key": null}),
        json!({"request_id": null, "request_key": "cancel-selector"}),
        json!({}),
    ] {
        let (code, message, _) = f.call(CANCEL_OP, params).await.unwrap_err();
        assert_eq!(code, INVALID_PARAMS);
        assert!(
            message.contains("exactly one of request_id and request_key"),
            "{message}"
        );
    }
    assert_eq!(f.wait(&id, 0).await, json!({"state": "pending"}));
    assert_eq!(f.head_items(), 1);
}

#[tokio::test]
async fn cancel_by_key_does_not_match_another_workers_key() {
    let f = Fixture::new();
    let id = id(&f.request("withdraw-mine").await);
    let other = f.add_worker("bg_other", "Other work");
    assert_eq!(
        f.call_as(
            "aft",
            Some(&other),
            CANCEL_OP,
            json!({"request_key": "withdraw-mine"})
        )
        .await,
        Ok(json!({"cancelled": true}))
    );
    assert_eq!(f.wait(&id, 0).await, json!({"state": "pending"}));
    let (code, _, _) = f
        .call_as(
            "aft",
            Some(&other),
            REQUEST_OP,
            request_params("withdraw-mine"),
        )
        .await
        .unwrap_err();
    assert_eq!(code, "request_withdrawn");
    assert_eq!(f.head_items(), 1);
}

#[test]
fn cancel_by_key_outlives_closed_request_retention_until_the_worker_scope_ends() {
    let f = Fixture::new();
    let now = crate::clock::now_ms();
    let later = now + 8 * 24 * 60 * 60 * 1000;
    let ordinary = id(&request(&f.store, &f.worker, request_params("ordinary"), now).unwrap());
    cancel(&f.store, &f.worker, json!({"request_id": ordinary}), now).unwrap();
    assert_eq!(
        cancel(
            &f.store,
            &f.worker,
            json!({"request_key": "withdraw-retained"}),
            now
        )
        .map_err(|error| error.code),
        Ok(json!({"cancelled": true}))
    );

    let other = f.add_worker("bg_other", "Other work");
    request(&f.store, &other, request_params("prune-live"), later).unwrap();
    assert!(f.store.worker_escape(&ordinary).unwrap().is_none());
    assert_eq!(
        request(
            &f.store,
            &f.worker,
            request_params("withdraw-retained"),
            later
        )
        .unwrap_err()
        .code,
        "request_withdrawn"
    );

    f.sql(
        "UPDATE session_scope SET removed_at=?2 WHERE scope_ref=?1",
        rusqlite::params![f.worker.scope_ref, later],
    );
    request(&f.store, &other, request_params("prune-ended"), later).unwrap();
    assert!(f
        .store
        .worker_escape_by_key(&f.worker.scope_ref, "withdraw-retained")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn another_worker_cannot_wait_on_or_cancel_the_request() {
    let f = Fixture::new();
    let id = id(&f.request("mine").await);
    let other = f.add_worker("bg_other", "Other work");
    let (code, _, _) = f
        .call_as(
            "aft",
            Some(&other),
            WAIT_OP,
            json!({"request_id": id, "budget_ms": 0}),
        )
        .await
        .unwrap_err();
    assert_eq!(code, NOT_FOUND);
    // Cancel answers as for an unknown id and leaves the request alone.
    assert_eq!(
        f.call_as("aft", Some(&other), CANCEL_OP, json!({"request_id": id}))
            .await
            .unwrap(),
        json!({"cancelled": true})
    );
    assert_eq!(f.wait(&id, 0).await, json!({"state": "pending"}));
    assert_eq!(f.head_items(), 1);
    // The same request key from another worker is a separate request.
    let theirs = f
        .call_as("aft", Some(&other), REQUEST_OP, request_params("mine"))
        .await
        .unwrap();
    assert_ne!(self::id(&theirs), id);
}

#[tokio::test]
async fn the_workers_end_cancels_its_open_requests() {
    let f = Fixture::new();
    let waited = id(&f.request("ended-wait").await);
    let item = f.question(&waited).item_id;
    f.sql(
        "UPDATE manager_task SET task_state='completed',status_snapshot='completed' WHERE background_task_id='bg_escape'",
        [],
    );
    assert_eq!(f.wait(&waited, 0).await, json!({"state": "cancelled"}));
    assert_eq!(
        f.store
            .inbox_get(&item)
            .unwrap()
            .unwrap()
            .retired_reason
            .as_deref(),
        Some("withdrawn")
    );

    let g = Fixture::new();
    let open = id(&g.request("ended-hook").await);
    assert_eq!(
        g.store
            .worker_escape_cancel_for_task("bg_escape", "task_ended", crate::clock::now_ms())
            .unwrap(),
        1
    );
    assert_eq!(g.head_items(), 0);
    let row = g.store.worker_escape(&open).unwrap().unwrap();
    assert_eq!(
        (row.state, row.resolution.as_deref()),
        (EscapeState::Cancelled, Some("task_ended"))
    );
}

#[tokio::test]
async fn a_head_whose_chat_ended_resolves_a_pending_request_to_forward() {
    let f = Fixture::new();
    let id = id(&f.request("head-gone").await);
    let item = f.question(&id).item_id;
    // The schema trigger forwards it as the head's scope ends, without a waiter.
    f.sql(
        "UPDATE session_scope SET removed_at=5 WHERE scope_ref=?1",
        [HEAD_REF],
    );
    let row = f.store.worker_escape(&id).unwrap().unwrap();
    assert_eq!(
        (row.state, row.resolution.as_deref()),
        (EscapeState::Forward, Some("head_gone"))
    );
    assert_eq!(f.wait(&id, 0).await, json!({"decision": "forward"}));
    assert_eq!(
        f.store
            .inbox_get(&item)
            .unwrap()
            .unwrap()
            .retired_reason
            .as_deref(),
        Some("withdrawn")
    );

    // A head that moves away while a worker waits wakes that wait: the
    // residence change is a store commit the wait observes.
    let g = Arc::new(Fixture::new());
    let id = self::id(&g.request("head-moved").await);
    let waiter = tokio::spawn({
        let g = Arc::clone(&g);
        let id = id.clone();
        async move { g.wait(&id, WAIT_MAX_MS).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!waiter.is_finished());
    g.store.inbox_test_mark_not_live("head-a").unwrap();
    let reply = tokio::time::timeout(Duration::from_secs(10), waiter)
        .await
        .expect("a commit wakes the wait")
        .unwrap();
    assert_eq!(reply, json!({"decision": "forward"}));
    assert_eq!(
        g.store
            .worker_escape(&id)
            .unwrap()
            .unwrap()
            .resolution
            .as_deref(),
        Some("head_gone")
    );
}

#[tokio::test]
async fn no_reachable_head_forwards_at_once_and_files_nothing() {
    type Breaker = fn(&Fixture) -> Option<ScopeStamp>;
    let cases: &[(&str, Breaker)] = &[
        ("not a worker scope", |_| {
            Some(stamp(OTHER_HEAD_REF, "worker", None))
        }),
        ("stale worker epoch", |f| {
            let mut worker = f.worker.clone();
            worker.scope_epoch = 2;
            Some(worker)
        }),
        ("head scope released", |f| {
            f.sql(
                "UPDATE session_scope SET removed_at=5 WHERE scope_ref=?1",
                [HEAD_REF],
            );
            None
        }),
        ("head retired", |f| {
            f.sql(
                "UPDATE agent SET terminal_reason='deleted',terminal_at_ms=1 WHERE agent_id='head-a'",
                [],
            );
            None
        }),
        ("head moving", |f| {
            f.store.inbox_test_mark_not_live("head-a").unwrap();
            None
        }),
        ("head held elsewhere", |f| {
            f.sql(
                "INSERT INTO entorhinal_residence(agent_id,status,epoch,observed_at_ms) VALUES('head-a','held_elsewhere',1,1)",
                [],
            );
            None
        }),
        ("head asleep", |f| {
            use prefrontal_core_store::inbox::{DndLayerKey, MoveHoldOwner};
            f.store
                .inbox_dnd_set_for(
                    &DndLayerKey::MoveHold("head-a".into()),
                    None,
                    crate::clock::now_ms(),
                    MoveHoldOwner::Person,
                )
                .unwrap()
                .unwrap();
            None
        }),
        ("worker execution ended", |f| {
            f.sql(
                "UPDATE manager_task SET task_state='cancelled',status_snapshot='cancelled' WHERE background_task_id='bg_escape'",
                [],
            );
            None
        }),
    ];
    for (case, breaker) in cases {
        let f = Fixture::new();
        let scope = breaker(&f).unwrap_or_else(|| f.worker.clone());
        let reply = f
            .call_as("aft", Some(&scope), REQUEST_OP, request_params("forward"))
            .await
            .unwrap();
        assert_eq!(reply, json!({"decision": "forward"}), "{case}");
        assert_eq!(f.head_items(), 0, "{case}");
        // A retry gets the same answer from the recorded request.
        let again = f
            .call_as("aft", Some(&scope), REQUEST_OP, request_params("forward"))
            .await
            .unwrap();
        assert_eq!(again, reply, "{case}");
    }
}

#[tokio::test]
async fn a_request_too_large_for_one_notice_goes_to_the_person() {
    let f = Fixture::new();
    let mut params = request_params("large");
    params["command"] = json!("echo '\"'".repeat(COMMAND_MAX_BYTES / 9));
    params["reason"] = json!("r".repeat(REASON_MAX_BYTES));
    let reply = f.call(REQUEST_OP, params).await.unwrap();
    assert_eq!(reply, json!({"decision": "forward"}));
    assert_eq!(f.head_items(), 0);
    let row = f
        .store
        .worker_escape_by_key(&f.worker.scope_ref, "large")
        .unwrap()
        .unwrap();
    assert_eq!(row.resolution.as_deref(), Some("too_large"));
}

#[test]
fn answers_parse_three_forms_and_fences_hold_backticks() {
    assert_eq!(
        head::parse_answer("run: a: b"),
        Some(head::Answer::Ran("a: b"))
    );
    assert_eq!(head::parse_answer("RUN:"), Some(head::Answer::Ran("")));
    assert_eq!(head::parse_answer("run"), None);
    assert_eq!(
        head::parse_answer("decline:  "),
        Some(head::Answer::Declined(None))
    );
    assert_eq!(
        head::parse_answer("forward: ask them"),
        Some(head::Answer::Forward)
    );
    assert_eq!(head::parse_answer("approve"), None);
    let new = NewEscape {
        worker_scope_ref: HEAD_REF,
        request_key: "k",
        shell: "bash",
        command: "echo ```` done",
        folder: "/w",
        reason: "",
        tool_call_id: None,
    };
    let text = head::question("Title \"x\"\n<y>", "wi_1", "esc_1", &new);
    assert!(text.contains("`````\necho ```` done\n`````"), "{text}");
    assert!(text.contains("\"Title 'x' \u{2039}y>\""), "{text}");
}
