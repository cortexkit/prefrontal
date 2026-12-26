use super::*;
use prefrontal_core::ask::{AskRecipientKind, RecordAskInput};
use prefrontal_core_module::callosum_consumer::{
    PushDeviceReadResult, PushTarget, PushTargetsLookup, PushTargetsLookupFuture,
};
use std::sync::Mutex;
use tokio::sync::{oneshot, Notify};

struct PausedLookup {
    started: Arc<Notify>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
}

impl PushTargetsLookup for PausedLookup {
    fn read(&self) -> PushTargetsLookupFuture<'_> {
        Box::pin(async move {
            let release = self.release.lock().unwrap().take();
            if let Some(release) = release {
                self.started.notify_one();
                release.await.unwrap();
            }
            Ok(vec![PushTarget {
                fingerprint: "test-fingerprint".into(),
                name: "test-phone".into(),
                target_x25519_pubkey_hex: "test-key".into(),
                push: PushDeviceReadResult::NoRoute,
            }])
        })
    }
}

#[tokio::test]
async fn ask_persist_answer_reply_precedes_pending_push_and_records_delivery() {
    let root = prefrontal_test_support::scratch_root().join(format!(
        "ask-push-reply-{}-{}",
        std::process::id(),
        now_ms()
    ));
    std::fs::create_dir_all(&root).unwrap();
    let sqlite_path = root.join("store.sqlite");
    let store: SharedStore = Arc::new(
        prefrontal_core_store::open_migrated_for_tests(&dev_descriptor(
            "ask-push-reply",
            sqlite_path.to_string_lossy(),
        ))
        .unwrap(),
    );
    let ask = store
        .record_with_attachments(
            &RecordAskInput {
                request_id: Some("ask_push_reply".into()),
                recipient_kind: AskRecipientKind::User,
                asker_session_id: "ses_asker".into(),
                task_id: None,
                parent_session_id: None,
                owner_instance_id: None,
                question: "Continue?".into(),
                context: None,
                why_it_matters: None,
                reversibility: None,
                scope: None,
                material_damage: None,
                refs: None,
                default_decision: None,
                silence_policy: None,
                options: None,
                answer_kind: None,
                urgency: None,
                blocking: Some(true),
                asked_at: Some(1),
            },
            &[],
            ASK_ATTACHMENT_TOTAL_BYTES,
        )
        .unwrap();
    store
        .record_ask_push_delivery(&prefrontal_core_store::AskPushDelivery {
            ask_id: ask.request_id.clone(),
            device: "test-phone".into(),
            sent_at: 1,
            kind: "delivery".into(),
            apns_status: "200".into(),
            ..Default::default()
        })
        .unwrap();
    let answered = store
        .persist_answer_by(&ask.request_id, "yes", 2, None)
        .unwrap();
    let request = store.get(&ask.request_id).unwrap().unwrap();
    assert!(
        request.answered_at.is_some(),
        "persisted answer: {answered:?}"
    );

    let started = Arc::new(Notify::new());
    let (release, receiver) = oneshot::channel();
    let lookup = Arc::new(PausedLookup {
        started: Arc::clone(&started),
        release: Mutex::new(Some(receiver)),
    });
    let mut manager = ManagerRuntime::new_for_tests(
        Arc::clone(&store),
        root.join("subc.json"),
        sqlite_path.clone(),
        root.clone(),
    );
    manager.configure_push_sender_for_test(lookup);
    let manager = Arc::new(manager);
    let state = Arc::new(CoreState {
        tool_control: Default::default(),
        catalog: None,
        store: Arc::clone(&store),
        projects_consumer: manager.shared_projects_consumer(),
        manager,
        harness_switch_drivers: Default::default(),
        breaker: Default::default(),
        _background_tasks: BackgroundTasks::default(),
        bus_health: Arc::new(std::sync::Mutex::new(
            prefrontal_core_module::bus::health::BusHealth::default(),
        )),
        route_contexts: Arc::new(std::sync::Mutex::new(RouteBindings::default())),
    });
    let result = json!({"ok": true, "request": request});
    let reply = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        maybe_push_ask_transition(&state, "ask.persist_answer", &Value::Null, &result);
        result_outcome(result)
    })
    .await
    .expect("reply must not wait for a pending push");
    assert!(matches!(reply, HandlerOutcome::Response(_)));
    tokio::time::timeout(std::time::Duration::from_secs(2), started.notified())
        .await
        .expect("push lookup started after reply");
    let connection = rusqlite::Connection::open(sqlite_path).unwrap();
    let delivery_count = || -> i64 {
        connection.query_row(
            "SELECT count(*) FROM ask_push_delivery WHERE ask_id = ?1 AND kind = 'no_route_wait'",
            [&ask.request_id],
            |row| row.get(0),
        ).unwrap()
    };
    assert_eq!(delivery_count(), 0);
    release.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if delivery_count() == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("push accounting follows released lookup");
}
