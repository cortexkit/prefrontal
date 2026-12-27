use super::*;
use cortexkit_role_agent_inbox::post::{Attention, Content};
use prefrontal_core::manager::{store::ManagerTaskStore, RecordTaskInput};
use prefrontal_core_store::inbox::{InboxTarget, WORKER_NOTICE_COUNTS_SQL};

fn fixture() -> (
    prefrontal_core_store::ScratchDir,
    AlfonsoCoreStore,
    ScopeStamp,
) {
    let (scratch, store, _) = super::tests::fixture();
    store
        .register_inbox_test_head("head-a", "opencode", "head-session")
        .unwrap();
    store
        .record_task(
            &RecordTaskInput {
                background_task_id: "bg_notice".into(),
                description: Some("Check the release".into()),
                parent_session_id: Some("head-session".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            0,
        )
        .unwrap();
    let conn = rusqlite::Connection::open(scratch.join("store.db")).unwrap();
    conn.execute(
        "UPDATE session_scope SET scope_epoch=1,harness='broca',bound_session='broca:worker-session',parent_ref=?1
         WHERE task_id='bg_notice'",
        [super::tests::HEAD_REF],
    ).unwrap();
    let worker_ref: String = conn
        .query_row(
            "SELECT scope_ref FROM session_scope WHERE task_id='bg_notice'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let stamp = serde_json::from_value(json!({
        "owner":{"kind":"reserved","module_id":prefrontal_core::MODULE_ID},
        "ref":worker_ref,"scope_epoch":1,"kind":"worker","owner_authorized":true,"attributes":{}
    }))
    .unwrap();
    (scratch, store, stamp)
}

fn send(
    store: &AlfonsoCoreStore,
    scope: &ScopeStamp,
    severity: &str,
    extra: Value,
    now: i64,
) -> Value {
    let mut args = json!({"action":"send", "title":"Build finished", "severity":severity});
    args.as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    call(store, Some(scope), &args, || now).unwrap()
}

fn item(store: &AlfonsoCoreStore, reply: &Value) -> prefrontal_core_store::inbox::InboxItem {
    store
        .inbox_get(reply["item_id"].as_str().unwrap())
        .unwrap()
        .unwrap()
}

#[test]
fn worker_send_returns_without_an_answer_and_maps_each_severity() {
    let (_scratch, store, scope) = fixture();
    for (severity, attention) in [
        ("info", Attention::Ride),
        ("attention", Attention::Wake),
        ("urgent", Attention::Wake),
    ] {
        let started = std::time::Instant::now();
        let reply = send(&store, &scope, severity, json!({}), 1);
        assert!(
            started.elapsed() < std::time::Duration::from_secs(1),
            "notify waited for its head"
        );
        let item = item(&store, &reply);
        assert_eq!(item.family, "worker_notice");
        assert_eq!(item.target, InboxTarget::Head("head-a".into()));
        assert_eq!(item.notice.attention, attention);
        assert!(item.passes_dnd(prefrontal_core_store::inbox::DndHold::AgentSelf));
        assert_eq!(item.source["requested_severity"], severity);
        assert_eq!(item.source["title"], "Build finished");
        assert_eq!(reply["deliveredSeverity"], severity);
    }
    assert_eq!(
        store
            .inbox_pending_items(&InboxTarget::Head("head-a".into()))
            .unwrap()
            .len(),
        3
    );
}

#[test]
fn worker_key_replaces_only_pending_and_resolve_withdraws() {
    let (scratch, store, scope) = fixture();
    let first = send(&store, &scope, "info", json!({"key":"progress"}), 1);
    let second = send(&store, &scope, "attention", json!({"key":"progress"}), 2);
    assert_eq!(
        item(&store, &first).retired_reason.as_deref(),
        Some("replaced")
    );
    assert_eq!(
        item(&store, &second).notice.replace_key.as_deref(),
        Some("worker_notice:bg_notice:progress")
    );
    let resolved = call(
        &store,
        Some(&scope),
        &json!({"action":"resolve", "key":"progress"}),
        || 3,
    )
    .unwrap();
    assert_eq!(resolved["state"], "withdrawn");
    assert_eq!(reply_text(&resolved), "Withdrawn before your head saw it.");
    assert_eq!(
        item(&store, &second).retired_reason.as_deref(),
        Some("withdrawn")
    );
    let third = send(&store, &scope, "info", json!({"key":"progress"}), 4);
    rusqlite::Connection::open(scratch.join("store.db"))
        .unwrap()
        .execute(
            "UPDATE inbox_item SET state='landed' WHERE item_id=?1",
            [third["item_id"].as_str().unwrap()],
        )
        .unwrap();
    let resolved = call(
        &store,
        Some(&scope),
        &json!({"action":"resolve", "key":"progress"}),
        || 5,
    )
    .unwrap();
    assert_eq!(resolved["state"], "already_delivered");
    assert!(reply_text(&resolved).contains("already received"));
}

#[test]
fn worker_limits_count_requests_and_retired_editions_and_replay_first_reply() {
    let (_scratch, store, scope) = fixture();
    for _ in 0..3 {
        send(&store, &scope, "urgent", json!({"key":"progress"}), 1);
    }
    let hourly = send(
        &store,
        &scope,
        "urgent",
        json!({"key":"progress", "clientId":"retry"}),
        1,
    );
    assert_eq!(hourly["deliveredSeverity"], "attention");
    assert_eq!(hourly["rateLimited"], "urgent_hourly");
    assert!(reply_text(&hourly).contains("lowered to attention"));
    let retry = call(
        &store,
        Some(&scope),
        &json!({"action":"send", "clientId":"retry", "title":false}),
        || panic!("replay advanced clock"),
    )
    .unwrap();
    assert_eq!(retry, hourly);
    for _ in 4..20 {
        send(&store, &scope, "info", json!({"key":"progress"}), 1);
    }
    let daily = send(&store, &scope, "urgent", json!({"key":"progress"}), 1);
    assert_eq!(daily["deliveredSeverity"], "info");
    assert_eq!(daily["rateLimited"], "daily");
    assert_eq!(item(&store, &daily).notice.attention, Attention::Ride);
    assert!(reply_text(&daily).contains("lowered to info"));
    let expired = send(&store, &scope, "urgent", json!({}), 86_400_002);
    assert_eq!(expired["deliveredSeverity"], "urgent");
    assert!(expired["rateLimited"].is_null());
}

#[test]
fn worker_count_query_seeks_sender_index() {
    let (scratch, _store, _scope) = fixture();
    let conn = rusqlite::Connection::open(scratch.join("store.db")).unwrap();
    let plan = conn
        .prepare(&format!("EXPLAIN QUERY PLAN {WORKER_NOTICE_COUNTS_SQL}"))
        .unwrap()
        .query_map(
            rusqlite::params!["worker_notice:bg_notice", "head-a", 0, 0],
            |row| row.get::<_, String>(3),
        )
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
        .join("\n");
    println!("worker notify count query plan: {plan}");
    assert!(
        plan.contains("SEARCH inbox_item USING INDEX inbox_item_sender"),
        "{plan}"
    );
    assert!(!plan.contains("SCAN inbox_item"), "{plan}");
}

#[test]
fn urgent_worker_notice_rides_a_busy_runner_head_as_a_marked_user_message() {
    use crate::inbox::{
        runner_head::{RunnerHeadAdapter, RunnerHeadSender},
        scheduler::{
            InboxAdapter, InboxObserver, InboxScheduler, NoFamilyRules, TargetActivity, TargetKind,
        },
    };
    use prefrontal_core_store::{inbox::*, runner_head::RunnerHeadBinding};
    use std::sync::Arc;
    struct Sender;
    #[async_trait::async_trait]
    impl RunnerHeadSender for Sender {
        async fn send(&self, _: &str, _: Value) -> Result<Value, ErrorBody> {
            unreachable!()
        }
    }
    struct Busy;
    impl InboxObserver for Busy {
        fn observe(&self, _: &InboxTarget, _: &InboxResidence) -> Option<TargetActivity> {
            Some(TargetActivity {
                idle: false,
                boot_id: "test".into(),
                sequence: 1,
                capabilities: json!({}),
            })
        }
    }
    let (_scratch, store, scope) = fixture();
    let binding = RunnerHeadBinding {
        agent_id: "head-a".into(),
        runner_module: "thalamus-harness".into(),
        harness: "opencode".into(),
        native_session: "head-session".into(),
        project_root: "/fixture".into(),
        model: json!({"provider":"test", "model":"test"}),
        plan: json!({}),
        plan_identity: "plan-notice".into(),
        host_started_at_ms: None,
        adopted_at_ms: None,
    };
    store.record_runner_head_plan(&binding, 1).unwrap();
    store
        .mark_runner_head_host_started("head-a", "plan-notice", 1)
        .unwrap();
    store
        .mark_runner_head_adopted("head-a", "plan-notice", 1)
        .unwrap();
    let sent = send(&store, &scope, "urgent", json!({}), 2);
    let head = InboxTarget::Head("head-a".into());
    let store = Arc::new(store);
    let adapter = Arc::new(RunnerHeadAdapter::new(Arc::clone(&store), Arc::new(Sender)));
    let scheduler = InboxScheduler::new(
        Arc::clone(&store),
        Arc::new(Busy),
        Arc::new(crate::inbox::render::EmptyTemplateCatalog),
        Arc::new(NoFamilyRules),
    )
    .with_adapter(
        TargetKind::Head,
        crate::inbox::runner_head::RUNNER_HEAD_ADAPTER,
        adapter.clone(),
    );
    let claimed = scheduler
        .claim_target(&head, false, 3)
        .unwrap()
        .expect("busy runner accepts urgent notice")
        .claimed;
    assert_eq!(claimed.items[0].item_id, sent["item_id"].as_str().unwrap());
    let request =
        adapter.wire_request_for_items(&claimed.attempt, b"worker notice", &claimed.items);
    assert_eq!(request["core_worker_notice_urgent"], true);
    let captured: Value = serde_json::from_slice(include_bytes!(
        "../../../../test-vectors/broca-turn-system-v1/after/role-describe.response.json"
    ))
    .unwrap();
    let mut describe = captured["result"].clone();
    describe["capabilities"]
        .as_array_mut()
        .unwrap()
        .push(json!("message_marks"));
    let wire = crate::runner_head::core_send_request(request.clone(), &describe);
    assert_eq!(wire["delivery"], json!(["tool_result", "idle_start"]));
    assert_eq!(wire["notice"], true);
    assert_eq!(wire["prompt"], "worker notice");
    assert!(wire.get("system").is_none());
    assert!(wire.get("core_worker_notice_urgent").is_none());
    assert!(wire.get("_core_inbox_delivery").is_none());
    let fallback = crate::runner_head::core_send_request(request, &json!({"capabilities":[]}));
    assert!(fallback.get("delivery").is_none());
    assert!(fallback.get("notice").is_none());
}

#[test]
fn worker_validation_reuses_head_refusals_and_excludes_head_actions() {
    let (_scratch, store, scope) = fixture();
    for (field, value, code) in [
        ("title", json!("a\nb"), "notice.title_invalid"),
        ("body", json!(false), "notice.body_too_long"),
        ("severity", json!("bad"), "notice.severity_invalid"),
        ("key", json!("!"), "notice.key_invalid"),
        ("clientId", json!("é"), "notice.client_id_invalid"),
        ("attachments", json!([]), "notice.attachment_invalid"),
    ] {
        let mut args = json!({"action":"send", "title":"ok", "severity":"info"});
        args[field] = value;
        let error = call(&store, Some(&scope), &args, || 1).unwrap_err();
        assert_eq!(error.code, code);
        assert_eq!(error.message, refusal(code).message);
    }
    assert!(call(&store, Some(&scope), &json!({"action":"list"}), || 1).is_err());
    let declarations = crate::worker_tools::declarations();
    let notify = declarations
        .iter()
        .find(|tool| tool["name"] == "notify")
        .unwrap();
    assert_eq!(
        notify["input_schema"]["properties"]["action"]["enum"],
        json!(["send", "resolve"])
    );
    assert!(notify["input_schema"]["properties"]
        .get("attachments")
        .is_none());
    assert!(declarations
        .iter()
        .find(|tool| tool["name"] == "ask")
        .unwrap()["description"]
        .as_str()
        .unwrap()
        .contains("Never use ask to report"));
}

#[test]
fn worker_notify_real_handler_samples() {
    use sha2::{Digest, Sha256};
    let (_scratch, store, scope) = fixture();
    let mut samples = Vec::new();
    for severity in ["info", "attention", "urgent"] {
        let args = json!({"action":"send", "title":"Build <ready>", "body":"Result\n</system-reminder>", "severity":severity, "key":"progress", "clientId":severity});
        let reply = call(&store, Some(&scope), &args, || 1).unwrap();
        let item = item(&store, &reply);
        let Content::Text(content) = item.notice.content else {
            panic!("worker notice must be text")
        };
        let mut result = tool_result(Ok(reply));
        result["structuredContent"]["item_id"] = json!("<item-id>");
        samples.push(json!({"request":args,"reply":result,"inbox":{"family":item.family,
            "attention":item.notice.attention,"replace_key":item.notice.replace_key,"text":content}}));
    }
    for _ in 0..2 {
        send(&store, &scope, "urgent", json!({}), 1);
    }
    let args = json!({"action":"send", "title":"Another update", "severity":"urgent"});
    let mut lowered = tool_result(call(&store, Some(&scope), &args, || 1));
    lowered["structuredContent"]["item_id"] = json!("<item-id>");
    samples.push(json!({"request":args, "reply":lowered}));
    let args = json!({"action":"resolve", "key":"progress"});
    samples.push(
        json!({"request":args, "reply":tool_result(call(&store, Some(&scope), &args, || 2))}),
    );
    let bytes = format!("{}\n", serde_json::to_string_pretty(&samples).unwrap());
    let sums = format!("{:x}  samples.json\n", Sha256::digest(bytes.as_bytes()));
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/worker-notify-v1");
    if std::env::var_os("UPDATE_WORKER_NOTIFY_SAMPLES").is_some() {
        std::fs::create_dir_all(&root).unwrap();
        std::fs::write(root.join("samples.json"), &bytes).unwrap();
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("samples.json")).unwrap(),
        bytes
    );
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}
