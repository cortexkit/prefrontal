use super::*;

use cortexkit_bus_naming::AccountNames;
use cortexkit_bus_trait::{
    BusResult, ContentDigest, Headers, Message, StreamCursor, StreamDelivery,
};
use prefrontal_base::bus::{
    broca_run_events::{consume_routed, event_key, BrocaRunEvents},
    event_readers::EventCursor,
};

struct Delivery {
    message: Option<Message>,
    at_ms: i64,
    acked: bool,
}

#[subc_client_rs::async_trait]
impl StreamCursor for Delivery {
    async fn next(&mut self) -> BusResult<Option<StreamDelivery>> {
        Ok(self.message.take().map(|message| StreamDelivery {
            message,
            stream_seq: 1,
            delivery_count: 1,
        }))
    }
    async fn ack(&mut self) -> BusResult<()> {
        self.acked = true;
        Ok(())
    }
    async fn nak(&mut self, _: Duration) -> BusResult<()> {
        panic!("a run event isn't asked for again")
    }
    async fn term(&mut self, reason: Option<&str>) -> BusResult<()> {
        panic!("a fixture event was refused: {reason:?}")
    }
    async fn in_progress(&mut self) -> BusResult<()> {
        panic!("a run event doesn't extend its bound")
    }
}
impl EventCursor for Delivery {
    fn published_at_ms(&self) -> Option<i64> {
        Some(self.at_ms)
    }
}

fn account() -> AccountNames {
    AccountNames::derive("box_test").unwrap()
}

/// Read one event as core's bus consumer does.
pub(super) async fn deliver(events: &BrocaRunEvents, message: &Message, at_ms: i64) {
    let mut cursor = Delivery {
        message: Some(message.clone()),
        at_ms,
        acked: false,
    };
    consume_routed(&mut cursor, events, None, None, &account())
        .await
        .unwrap();
    assert!(cursor.acked);
}

/// An event of Model Runner for the chat `session`.
pub(super) fn broca_event(session: &str, kind: &str, epoch: &str, seq: u64) -> Message {
    broca_event_of(session, kind, epoch, seq, "run-example")
}

pub(super) fn broca_event_of(
    session: &str,
    kind: &str,
    epoch: &str,
    seq: u64,
    run: &str,
) -> Message {
    let subject = account().event_subject("broca", kind, 1).unwrap();
    let mut headers = Headers::from([
        ("kind".into(), kind.into()),
        ("epoch".into(), epoch.into()),
        ("seq".into(), seq.to_string()),
        (
            "session_ref".into(),
            prefrontal_base::session_ref::hosted("broca", "broca", session),
        ),
    ]);
    let id = if kind == "run.skipped" {
        format!("{:x}", Sha256::digest(seq.to_string()))
    } else {
        headers.insert("run_id".into(), run.into());
        event_key(epoch, run, seq, &subject, None)
    };
    Message {
        subject,
        id,
        digest: ContentDigest::of_bytes(b""),
        headers,
    }
}

/// An event of Third-Party Harnesses for the OpenCode chat `session`.
pub(super) fn turn_event(session: &str, name: &str, seq: u64) -> Message {
    let reference = prefrontal_base::session_ref::hosted("thalamus-harness", "opencode2", session);
    Message {
        subject: account()
            .event_subject("thalamus-harness", name, 1)
            .unwrap(),
        id: format!("{reference}:{name}:{seq}"),
        digest: ContentDigest::of_bytes(b""),
        headers: Headers::from([("session_ref".into(), reference)]),
    }
}

pub(super) struct Rig {
    pub(super) state: Arc<CoreState>,
    catalog: Arc<CatalogConsumer>,
    service: Arc<Service>,
    events: BrocaRunEvents,
    fixture: Fixture,
}

impl Rig {
    pub(super) async fn new() -> Self {
        let (handler, root) = initialized_handler_at();
        let state = handler.state().unwrap();
        let catalog = install_session_catalog(&state, &root).await;
        let service = Arc::clone(service(&state));
        let events = BrocaRunEvents::default();
        service.listen_for_runs(&events, None);
        Self {
            state,
            catalog,
            service,
            events,
            fixture: Fixture::default(),
        }
    }

    pub(super) async fn open(&self, persona: &str) -> Reply {
        self.service
            .open(open(persona), &self.fixture, Some(&self.catalog))
            .await
    }

    /// Each listed session's id, activity and last activity, in list order.
    fn listed(&self) -> Value {
        listed(&self.service, &self.fixture)
    }
}

fn listed(service: &Service, fixture: &Fixture) -> Value {
    service.list(json!({}), fixture).unwrap()["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            json!([
                row["id"],
                row.get("activity"),
                row.get("last_activity_at_ms")
            ])
        })
        .collect()
}

fn notices(changes: &mut tokio::sync::broadcast::Receiver<SessionChange>) -> Vec<Value> {
    std::iter::from_fn(|| changes.try_recv().ok())
        .map(watch::notice)
        .collect()
}

#[tokio::test]
async fn a_run_changes_its_row_and_sends_one_notice_at_its_start_and_at_its_end() {
    let rig = Rig::new().await;
    rig.open(SESSION_CHAT).await.unwrap();
    rig.open(SESSION_WEB).await.unwrap();
    let (_, mut changes) = rig.service.subscribe().unwrap();
    assert_eq!(
        rig.listed(),
        json!([["qs_code_web", null, null], ["qs_chat", null, null]])
    );

    let chat = "quick-session-chat";
    let started = broca_event(chat, "run.started", "epoch", 3);
    deliver(&rig.events, &started, 1_000).await;
    assert_eq!(
        notices(&mut changes),
        [json!({"version":3,"changed":["qs_chat"]})]
    );
    // The session that moved last stays where it was in the list.
    assert_eq!(
        rig.listed(),
        json!([["qs_code_web", null, null], ["qs_chat", "working", 1_000]])
    );
    for (kind, seq) in [
        ("run.paused", 4),
        ("run.steer_consumed", 5),
        ("run.progress", 6),
    ] {
        deliver(&rig.events, &broca_event(chat, kind, "epoch", seq), 1_500).await;
    }
    assert_eq!(notices(&mut changes), [] as [Value; 0]);

    let ended = broca_event(chat, "run.ended", "epoch", 7);
    deliver(&rig.events, &ended, 2_000).await;
    assert_eq!(
        notices(&mut changes),
        [json!({"version":4,"changed":["qs_chat"]})]
    );
    let after_chat = json!([["qs_code_web", null, null], ["qs_chat", "idle", 2_000]]);
    assert_eq!(rig.listed(), after_chat);
    // The same events again, the older one last.
    deliver(&rig.events, &ended, 3_000).await;
    deliver(&rig.events, &started, 3_000).await;
    assert_eq!(notices(&mut changes), [] as [Value; 0]);
    assert_eq!(rig.state.store.quick_session_version().unwrap(), 4);
    assert_eq!(rig.listed(), after_chat);

    let web = "quick-session-code_web";
    let started = turn_event(web, "turn_started", 4_096);
    let ended = turn_event(web, "turn_ended", 12_289);
    deliver(&rig.events, &started, 4_000).await;
    assert_eq!(rig.listed()[0], json!(["qs_code_web", "working", 4_000]));
    deliver(&rig.events, &ended, 5_000).await;
    deliver(&rig.events, &started, 6_000).await;
    deliver(&rig.events, &ended, 6_000).await;
    assert_eq!(
        notices(&mut changes),
        [
            json!({"version":5,"changed":["qs_code_web"]}),
            json!({"version":6,"changed":["qs_code_web"]}),
        ]
    );
    assert_eq!(
        rig.listed(),
        json!([["qs_code_web", "idle", 5_000], ["qs_chat", "idle", 2_000]])
    );
}

#[tokio::test]
async fn a_restart_keeps_the_last_activity_and_forgets_whether_the_session_works() {
    let rig = Rig::new().await;
    rig.open(SESSION_CHAT).await.unwrap();
    let chat = "quick-session-chat";
    let started = broca_event(chat, "run.started", "epoch", 3);
    deliver(&rig.events, &started, 1_000).await;
    assert_eq!(rig.listed(), json!([["qs_chat", "working", 1_000]]));

    let service = Arc::new(Service::new(Arc::clone(&rig.state.store)));
    let events = BrocaRunEvents::default();
    service.listen_for_runs(&events, None);
    let (_, mut changes) = service.subscribe().unwrap();
    let unknown = json!([["qs_chat", null, 1_000]]);
    assert_eq!(listed(&service, &rig.fixture), unknown);
    // The new process has never seen the event, but the row has.
    deliver(&events, &started, 1_000).await;
    assert_eq!(listed(&service, &rig.fixture), unknown);
    assert_eq!(notices(&mut changes), [] as [Value; 0]);
    deliver(&events, &broca_event(chat, "run.ended", "epoch", 5), 2_000).await;
    assert_eq!(
        listed(&service, &rig.fixture),
        json!([["qs_chat", "idle", 2_000]])
    );
    assert_eq!(notices(&mut changes).len(), 1);
}

#[tokio::test]
async fn an_event_of_an_unknown_or_deleted_session_does_nothing() {
    let rig = Rig::new().await;
    rig.open(SESSION_CHAT).await.unwrap();
    let chat = "quick-session-chat";
    let event = |name, kind, seq| broca_event(name, kind, "epoch", seq);
    deliver(&rig.events, &event(chat, "run.started", 3), 1_000).await;
    deliver(&rig.events, &event("another-chat", "run.started", 3), 1_000).await;
    assert_eq!(rig.listed(), json!([["qs_chat", "working", 1_000]]));
    assert_eq!(rig.state.store.quick_session_version().unwrap(), 2);

    rig.fixture
        .erase_samples
        .lock()
        .unwrap()
        .push_back(EraseSample(ERASED));
    rig.service
        .delete(
            json!({"request_key":"delete-chat","id":"qs_chat"}),
            &rig.fixture,
        )
        .await
        .unwrap();
    let (_, mut changes) = rig.service.subscribe().unwrap();
    // The row stays until its cleanup is done, but no list shows it.
    deliver(&rig.events, &event(chat, "run.ended", 5), 2_000).await;
    let row = rig.state.store.quick_session("qs_chat").unwrap().unwrap();
    assert_eq!(row.last_activity_at_ms, Some(1_000));
    rig.service.cleanup_delete("qs_chat", &rig.fixture).await;
    deliver(&rig.events, &event(chat, "run.started", 6), 3_000).await;
    assert!(rig.state.store.quick_session("qs_chat").unwrap().is_none());
    assert_eq!(rig.listed(), json!([]));
    assert_eq!(notices(&mut changes), [] as [Value; 0]);
    assert_eq!(rig.state.store.quick_session_version().unwrap(), 3);
    assert!(rig.service.working().is_empty());
}

#[tokio::test]
async fn a_run_that_starts_before_the_open_is_answered_shows_in_the_reply() {
    let rig = Rig::new().await;
    rig.fixture
        .lose_first_reply
        .store(true, std::sync::atomic::Ordering::Relaxed);
    let (_, mut changes) = rig.service.subscribe().unwrap();
    assert!(rig.open(SESSION_CHAT).await.is_err());
    let chat = "quick-session-chat";
    let started = broca_event(chat, "run.started", "epoch", 3);
    deliver(&rig.events, &started, 1_000).await;
    // No list shows the session yet, so there is nothing to read again.
    assert_eq!(notices(&mut changes), [] as [Value; 0]);
    let opened = rig.open(SESSION_CHAT).await.unwrap();
    assert_eq!(opened["session"]["activity"], "working");
    assert_eq!(opened["session"]["last_activity_at_ms"], 1_000);
    assert_eq!(
        notices(&mut changes),
        [json!({"version":1,"changed":["qs_chat"]})]
    );
    deliver(
        &rig.events,
        &broca_event(chat, "run.ended", "epoch", 5),
        2_000,
    )
    .await;
    // The reply to a repeated request tells what is so now.
    let repeated = rig.open(SESSION_CHAT).await.unwrap();
    assert_eq!(repeated["session"]["activity"], "idle");
    assert_eq!(repeated["session"]["last_activity_at_ms"], 2_000);
}

#[tokio::test]
async fn lost_events_take_back_whether_the_session_works() {
    let rig = Rig::new().await;
    rig.open(SESSION_CHAT).await.unwrap();
    let chat = "quick-session-chat";
    let skipped = broca_event(chat, "run.skipped", "epoch", 6);
    let (_, mut changes) = rig.service.subscribe().unwrap();
    deliver(
        &rig.events,
        &broca_event(chat, "run.skipped", "epoch", 2),
        500,
    )
    .await;
    // The start from before the loss comes late: its end may be among what was lost.
    deliver(
        &rig.events,
        &broca_event(chat, "run.started", "epoch", 1),
        600,
    )
    .await;
    assert_eq!(rig.listed(), json!([["qs_chat", null, null]]));
    assert_eq!(notices(&mut changes), [] as [Value; 0]);
    deliver(
        &rig.events,
        &broca_event(chat, "run.started", "epoch", 3),
        1_000,
    )
    .await;
    deliver(&rig.events, &skipped, 2_000).await;
    // The time stays that of the last start or end Prefrontal saw.
    assert_eq!(rig.listed(), json!([["qs_chat", null, 1_000]]));
    assert_eq!(notices(&mut changes).len(), 2);
    deliver(
        &rig.events,
        &broca_event(chat, "run.started", "epoch", 7),
        3_000,
    )
    .await;
    deliver(&rig.events, &skipped, 4_000).await;
    assert_eq!(rig.listed(), json!([["qs_chat", "working", 3_000]]));
    assert_eq!(notices(&mut changes).len(), 1);
}

#[tokio::test]
async fn a_new_epoch_counts_from_the_start_and_an_older_one_is_late() {
    let rig = Rig::new().await;
    rig.open(SESSION_CHAT).await.unwrap();
    let chat = "quick-session-chat";
    let ended = broca_event(chat, "run.ended", "first", 40);
    deliver(&rig.events, &ended, 1_000).await;
    deliver(
        &rig.events,
        &broca_event(chat, "run.started", "second", 2),
        2_000,
    )
    .await;
    assert_eq!(rig.listed(), json!([["qs_chat", "working", 2_000]]));
    deliver(&rig.events, &ended, 1_000).await;
    assert_eq!(rig.listed(), json!([["qs_chat", "working", 2_000]]));
}

#[tokio::test]
async fn a_started_prefrontal_hears_of_runs_before_any_app_asks() {
    let scratch = prefrontal_test_support::ScratchDir::new("quick-session-startup-runs");
    let path = scratch.path().join("core.sqlite");
    let handler = crate::CoreHandler::new(
        prefrontal_core::MODULE_ID.to_owned(),
        scratch.path().join("missing-connection.json"),
        crate::RequestLedger::new(),
        crate::ProjectsRegistryConfig::default(),
    );
    let prepared = handler
        .prepare_startup(
            &prefrontal_core_store::dev_descriptor("quick-session-runs", path.to_string_lossy()),
            path,
            &crate::BootDecision::Normal,
            None,
        )
        .unwrap();
    let state = tokio::task::spawn_blocking(move || handler.initialize(prepared, None, None))
        .await
        .unwrap()
        .unwrap();
    let fixture = Fixture::default();
    let row = fixture
        .resolve_open(
            &state.store,
            "startup",
            &serde_json::from_value(without_project("startup")).unwrap(),
        )
        .await
        .unwrap();
    let reference = prefrontal_base::persona::quick_session::runner_ref(&row);
    assert!(state.store.reserve_quick_session(&row, &reference).unwrap());
    state
        .store
        .finish_quick_session_open("startup", &row, "{}", NOW)
        .unwrap();
    let started = broca_event(&row.session, "run.started", "epoch", 3);
    deliver(
        prefrontal_core_module::bus::run_events(&state.manager),
        &started,
        1_000,
    )
    .await;
    assert_eq!(
        listed(service(&state), &fixture),
        json!([["qs_startup", "working", 1_000]])
    );
    state._background_tasks.abort_all();
}
