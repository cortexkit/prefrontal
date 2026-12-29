include!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/src/runtime_tests/others/board_app_watches.rs"
));
include!("../runtime_tests/others/board_wire_samples.rs");

use prefrontal_core_store::work_graph_fixtures::spec_test::SeedSpecCampaign as _;
#[test]
fn store_busy_is_transient() {
    assert!(super::is_transient_code("store_busy"));
    assert!(super::is_transient_code("store_error"));
    assert!(!super::is_transient_code("invalid_request"));
}

use super::*;
use crate::bind_identity_tests::{initialized_handler_at, session_state_fixture};
use crate::ManagementOperationKind;
use prefrontal_core::ask::store::AskStore;
use prefrontal_core::manager::store::ManagerTaskStore;
use prefrontal_core::rooms::types::RoomIdentity;
use std::collections::VecDeque;
use std::path::PathBuf;
use subc_client_rs::test_support::{FrameType, ModuleHarness};
use subc_client_rs::{ModuleHandler, RouteBindRequest};
use subc_protocol::{BindIdentity, Principal, RouteTarget};

/// How long a test waits for a frame it expects.
const FRAME_WAIT: Duration = Duration::from_secs(20);
include!("../notice_watch_tests.rs");
include!("../room_verified_words_tests.rs");
include!("../app_read_watch_tests.rs");
include!("../ask_thread_deliver_vectors_tests.rs");
mod awaited_work_approvals;
pub(crate) mod shared_room_app_reads {
    include!("../shared_room_app_reads_tests.rs");
}

/// One decoded frame of a request.
#[derive(Debug)]
enum Reply {
    Notice(Value, Vec<u8>),
    Response(Value),
    Error(String),
    End,
}

impl Reply {
    fn notice(self) -> Value {
        match self {
            Reply::Notice(value, _) => value,
            other => panic!("expected a notice, got {other:?}"),
        }
    }

    fn error(self) -> String {
        match self {
            Reply::Error(code) => code,
            other => panic!("expected an error, got {other:?}"),
        }
    }
}

/// The real handler under the in-process stand-in daemon, with frames of
/// every request buffered until the test asks for them.
struct Rig {
    handler: CoreHandler,
    root: PathBuf,
    module: ModuleHarness,
    buffered: VecDeque<subc_protocol::Frame>,
}

impl Rig {
    async fn start(handler: CoreHandler, root: PathBuf) -> Self {
        let served = handler.clone();
        let module = ModuleHarness::start(|_| served, std::iter::empty()).await;
        Self {
            handler,
            root,
            module,
            buffered: VecDeque::new(),
        }
    }

    async fn new() -> Self {
        let (handler, root) = initialized_handler_at();
        Self::start(handler, root).await
    }

    fn state(&self) -> Arc<CoreState> {
        self.handler.state().unwrap()
    }

    async fn bind(
        &mut self,
        channel: u16,
        harness: &str,
        session: &str,
        principal: Principal,
        scope: Option<subc_protocol::scope::ScopeStamp>,
    ) -> RouteHandle {
        let mut request = RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            BindIdentity::new(harness, session),
        )
        .with_principal(principal);
        if let Some(scope) = scope {
            request = request.with_scope(scope);
        }
        self.module.bind_route(request).await
    }

    /// The user's phone: Callosum's attested route with a phone-class harness.
    async fn phone(&mut self, channel: u16) -> RouteHandle {
        self.bind(
            channel,
            "fed-phone:00f1e2d3c4b5a697",
            "ckios-install",
            Principal::Reserved {
                module_id: "callosum".into(),
            },
            None,
        )
        .await
    }

    async fn desktop(&mut self, channel: u16) -> RouteHandle {
        crate::desktop_operator_vectors::bind(&mut self.module, channel, Principal::Direct).await
    }

    /// A `fed-phone:` harness without Callosum's attestation.
    async fn spoofed_phone(&mut self, channel: u16) -> RouteHandle {
        self.bind(
            channel,
            "fed-phone:00f1e2d3c4b5a697",
            "ckios-install",
            Principal::Direct,
            None,
        )
        .await
    }

    /// A verified module that is no app of the person.
    async fn other_module(&mut self, channel: u16) -> RouteHandle {
        self.bind(
            channel,
            "opencode",
            "ses_unscoped",
            Principal::Reserved {
                module_id: "basal".into(),
            },
            None,
        )
        .await
    }

    /// A route with neither a session scope nor an attested identity.
    async fn unauthenticated(&mut self, channel: u16) -> RouteHandle {
        self.bind(
            channel,
            "opencode",
            "ses_unscoped",
            Principal::Unverified,
            None,
        )
        .await
    }

    async fn send(&mut self, route: RouteHandle, method: &str, params: Value) -> u64 {
        let body = encode(&json!({"method": method, "params": params}));
        self.module.send_request(route, body).await
    }

    async fn next(&mut self, route: RouteHandle, corr: u64) -> Reply {
        self.next_within(route, corr, FRAME_WAIT)
            .await
            .unwrap_or_else(|| panic!("no frame for request {corr} within {FRAME_WAIT:?}"))
    }

    async fn next_within(
        &mut self,
        route: RouteHandle,
        corr: u64,
        wait: Duration,
    ) -> Option<Reply> {
        let frame = self.next_frame_within(route, corr, wait).await?;
        Some(match frame.header.ty {
            FrameType::StreamData => Reply::Notice(
                serde_json::from_slice(&frame.body).unwrap(),
                frame.body.to_vec(),
            ),
            FrameType::Response => {
                let body: Value = serde_json::from_slice(&frame.body).unwrap();
                Reply::Response(body["result"].clone())
            }
            FrameType::Error => {
                let body: Value = serde_json::from_slice(&frame.body).unwrap();
                Reply::Error(body["code"].as_str().unwrap_or_default().to_string())
            }
            FrameType::StreamEnd => Reply::End,
            other => panic!("unexpected frame type {other:?}"),
        })
    }

    async fn next_frame_within(
        &mut self,
        route: RouteHandle,
        corr: u64,
        wait: Duration,
    ) -> Option<subc_protocol::Frame> {
        let matches = |frame: &subc_protocol::Frame| {
            frame.header.channel == route.channel && frame.header.corr == corr
        };
        if let Some(index) = self.buffered.iter().position(matches) {
            return self.buffered.remove(index);
        }
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let frame = tokio::time::timeout_at(deadline, self.module.next_frame())
                .await
                .ok()?
                .expect("the module connection stays open");
            if matches(&frame) {
                return Some(frame);
            }
            self.buffered.push_back(frame);
        }
    }

    /// No frame for the request arrives within `wait`.
    async fn quiet(&mut self, route: RouteHandle, corr: u64, wait: Duration) {
        if let Some(reply) = self.next_within(route, corr, wait).await {
            panic!("expected no frame, got {reply:?}");
        }
    }

    async fn read(
        &mut self,
        route: RouteHandle,
        method: &str,
        params: Value,
    ) -> Result<Value, String> {
        let corr = self.send(route, method, params).await;
        match self.next(route, corr).await {
            Reply::Response(value) => Ok(value),
            Reply::Error(code) => Err(code),
            other => panic!("unexpected reply to {method}: {other:?}"),
        }
    }

    async fn cancel(&mut self, route: RouteHandle, corr: u64) {
        self.module.cancel_request(route, corr).await;
    }
}

fn record_user_ask(state: &CoreState, id: &str, session: &str) {
    crate::dispatch::dispatch(
        "ask.record",
        json!({"requestID": id, "recipientKind": "user", "askerSessionID": session, "question": format!("Proceed with {id}?"), "askedAt": 1000}),
        &state.store,
        None,
    )
    .unwrap();
}

fn changed_ids(notice: &Value) -> Vec<String> {
    notice["changed"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            SnapshotKind::Asks
                .id_of(&entry["row"])
                .or_else(|| SnapshotKind::Rooms.id_of(&entry["row"]))
                .unwrap()
        })
        .collect()
}

fn cursor_seq(notice: &Value) -> u64 {
    notice["cursor"]["seq"].as_u64().unwrap()
}

#[tokio::test]
async fn snapshot_versions_exceed_feed_cursors_and_keep_advancing_without_commits() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let _subscription = state.store.change_feed().subscribe(None);
    // Unowned work changes the replay position without changing any fleet row.
    raw_sql(&rig, "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated) VALUES('watch-clock','running',1,1);");
    for at in 2..12 {
        state
            .store
            .set_task_substrate_run_json("watch-clock", Some(&format!("{{\"at\":{at}}}")), at)
            .unwrap();
    }
    let cursor = state.store.change_feed().current_seq();
    assert!(cursor > 1);
    let mut clock = 0;
    let first = snapshot_version(&mut clock, &state.store)["seq"]
        .as_u64()
        .unwrap();
    assert!(
        first > cursor,
        "observation version {first} must exceed feed cursor {cursor}"
    );
    let second = snapshot_version(&mut clock, &state.store)["seq"]
        .as_u64()
        .unwrap();
    assert!(
        second > first,
        "activity-only observations must still advance"
    );
    rig.module.shutdown().await;
}

fn served_row(row: &Value) -> Value {
    let mut row = row.clone();
    row.as_object_mut().unwrap().remove("asOf");
    row
}

#[test]
fn the_manifest_declares_every_watch_as_a_subscribable_stream() {
    let manifest = crate::manifest(
        prefrontal_core::MODULE_ID,
        &prefrontal_core_module::projects_consumer::ProjectsRegistryConfig::default(),
    );
    for op in WatchOp::ALL {
        assert!(manifest.is_watch_operation(op.method()), "{op:?}");
    }
    let kinds = crate::printed_manifest::printed_operation_kinds();
    for op in WatchOp::ALL {
        let printed = kinds
            .iter()
            .filter(|kind| kind.name == op.method())
            .collect::<Vec<_>>();
        assert_eq!(printed.len(), 1, "{op:?}");
        assert_eq!(printed[0].kind, "stream", "{op:?}");
    }
    // Quick sessions' watch is served on the same delivery table but isn't a phone watch op.
    assert!(manifest.is_watch_operation(crate::app_operation::quick_sessions::WATCH));
    let served = crate::served_operations();
    for op in WatchOp::ALL {
        let entry = served
            .iter()
            .find(|entry| entry.name == op.method())
            .unwrap();
        assert_eq!(entry.kind, ManagementOperationKind::Query);
    }
}

// ----- vectors -----------------------------------------------------------

/// Placeholder for every timestamp in a captured vector.
const PLACEHOLDER_TIME: i64 = 1_700_000_000_000;
/// Placeholder for the process incarnation in a captured vector.
const PLACEHOLDER_INCARNATION: &str = "00000000000000000000000000000000";

fn is_time_key(key: &str) -> bool {
    key.ends_with("At") || key.ends_with("AtMs") || key.ends_with("Ms") || key == "timestamp"
}

/// Replace the incarnation and every timestamp with fixed values, so a
/// vector does not change from run to run.
fn placeholders(value: &mut Value) {
    placeholders_inner(value, false);
}

fn placeholders_inner(value: &mut Value, keep_created_at_ms: bool) {
    match value {
        Value::Object(object) => {
            for (key, value) in object.iter_mut() {
                if key == "incarnation" && value.is_string() {
                    *value = json!(PLACEHOLDER_INCARNATION);
                } else if key == "cursor" && value.is_string() {
                    let (_, version) = value.as_str().unwrap().rsplit_once(':').unwrap();
                    *value = json!(format!("{PLACEHOLDER_INCARNATION}:{version}"));
                } else if keep_created_at_ms && key == "createdAtMs" && value.is_number() {
                    continue;
                } else if is_time_key(key) && value.is_number() {
                    *value = json!(PLACEHOLDER_TIME);
                } else if is_time_key(key) && value.is_string() {
                    *value = json!("2023-11-14T22:13:20.000Z");
                } else {
                    placeholders_inner(value, keep_created_at_ms);
                }
            }
        }
        Value::Array(items) => items
            .iter_mut()
            .for_each(|value| placeholders_inner(value, keep_created_at_ms)),
        _ => {}
    }
}

/// Also neutralise counter values, which depend on how many commits a
/// test made, and the registry's random agent ids, for comparing a fresh
/// capture with the committed vector.
fn counters_neutral(value: &mut Value) {
    let random_agent_id = |text: &str| {
        text.strip_prefix("agent_")
            .is_some_and(|rest| !rest.is_empty() && rest.chars().all(|c| c.is_ascii_hexdigit()))
    };
    if value.as_str().is_some_and(random_agent_id) {
        *value = json!("agent_*");
        return;
    }
    match value {
        Value::Object(object) => {
            for (key, value) in object.iter_mut() {
                if (key == "cursor" && value.is_string())
                    || (matches!(key.as_str(), "seq" | "version" | "scope") && !value.is_object())
                {
                    *value = Value::Null;
                } else {
                    counters_neutral(value);
                }
            }
        }
        Value::Array(items) => items.iter_mut().for_each(counters_neutral),
        _ => {}
    }
}

fn vectors_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/phone-watch-v1")
}

/// Check a notice captured from the handler against
/// `test-vectors/phone-watch-v1/<op>/<case>.json`. With
/// `PHONE_WATCH_PRINT_VECTORS=1` the capture is printed as one
/// `PHONE_WATCH_VECTOR <op>/<case> <json>` line instead, for writing to
/// that path.
fn vector(op: WatchOp, case: &str, notice: &Value) {
    let mut captured = notice.clone();
    placeholders(&mut captured);
    let path = vectors_root()
        .join(op.method())
        .join(format!("{case}.json"));
    if std::env::var_os("UPDATE_PROJECT_INFORMATION_VECTORS").is_some() {
        std::fs::write(
            &path,
            format!("{}\n", serde_json::to_string_pretty(&captured).unwrap()),
        )
        .unwrap();
        return;
    }
    if std::env::var("PHONE_WATCH_PRINT_VECTORS").as_deref() == Ok("1") {
        // Captured on a build server, the vectors come back through output.
        println!(
            "PHONE_WATCH_VECTOR {}/{case} {}",
            op.method(),
            String::from_utf8(encode(&captured)).unwrap()
        );
        return;
    }
    let stored: Value = serde_json::from_slice(
        &std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display())),
    )
    .unwrap();
    let (mut stored, mut captured) = (stored, captured);
    counters_neutral(&mut stored);
    counters_neutral(&mut captured);
    assert_eq!(
        captured,
        stored,
        "{} drifted from the handler",
        path.display()
    );
}

include!("../phone_watch_vector_cases.rs");

#[test]
fn the_phone_watch_vectors_are_complete_and_their_checksums_verify() {
    use sha2::{Digest, Sha256};
    let root = vectors_root();
    let sums = std::fs::read_to_string(root.join("SHA256SUMS")).unwrap();
    let mut listed = BTreeMap::new();
    for line in sums.lines() {
        let (digest, path) = line.split_once("  ").expect("sha256sum format");
        listed.insert(path.to_string(), digest.to_string());
    }
    let mut required = BTreeSet::new();
    for (op, cases) in REQUIRED_VECTORS {
        for case in *cases {
            required.insert(format!("{op}/{case}.json"));
        }
    }
    assert_eq!(listed.keys().cloned().collect::<BTreeSet<_>>(), required);
    for (path, digest) in listed {
        let body = std::fs::read(root.join(&path)).unwrap();
        assert_eq!(format!("{:x}", Sha256::digest(&body)), digest, "{path}");
        let sample: Value = serde_json::from_slice(&body).unwrap();
        let notices: Vec<&Value> = if let Some(chain) = sample.as_array() {
            assert!(
                path.ends_with("-chain.json") || path == "fleet.status_watch/split.json",
                "unexpected chain: {path}"
            );
            assert!(
                chain.len() >= 2,
                "chain must contain multiple notices: {path}"
            );
            chain.iter().collect()
        } else {
            assert!(
                !path.ends_with("-chain.json"),
                "chain sample is not an array: {path}"
            );
            vec![&sample]
        };
        for notice in notices {
            assert!(notice.is_object(), "{path}");
            assert!(encode(notice).len() <= NOTICE_BOUND, "{path}");
        }
    }
}

mod keep_for_later_tests;

#[tokio::test]
async fn ask_reminder_sweeps_are_quiet_but_served_changes_emit_once() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    record_user_ask(&state, "ask-reminder", "ses_a");
    let phone = rig.phone(181).await;
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    let first = rig.next(phone, corr).await.notice();
    let before = rig
        .read(phone, "ask.list_pending_for_user", json!({}))
        .await
        .unwrap();
    let seq = state.store.change_feed().current_seq();
    raw_sql(
        &rig,
        "UPDATE ask_requests SET reminder_count = 1, last_reminded_at = 9000,
           renudge_attempts = 1, last_renudged_at = 9000 WHERE request_id = 'ask-reminder';",
    );
    // A second connection's commit doesn't reach the feed, so commit once through the store.
    state.store.clear_auto_proceeded("ask-reminder").unwrap();
    assert!(state.store.change_feed().current_seq() > seq);
    let after = rig
        .read(phone, "ask.list_pending_for_user", json!({}))
        .await
        .unwrap();
    assert_eq!(served_row(&before[0]), served_row(&after[0]));
    rig.quiet(phone, corr, Duration::from_millis(2200)).await;

    state
        .store
        .persist_answer("ask-reminder", "yes", 10000)
        .unwrap();
    let changed = rig.next(phone, corr).await.notice();
    assert_eq!(changed_ids(&changed), vec!["ask-reminder"]);
    assert_eq!(changed["ids"], json!([]));
    assert_eq!(
        changed["asOf"]["incarnation"],
        before[0]["asOf"]["incarnation"]
    );
    assert!(
        changed["changed"][0]["version"].as_u64().unwrap()
            > after[0]["asOf"]["seq"].as_u64().unwrap()
    );
    assert!(after[0]["asOf"]["seq"].as_u64().unwrap() > first["asOf"]["seq"].as_u64().unwrap());
    rig.quiet(phone, corr, Duration::from_millis(2200)).await;
    rig.module.shutdown().await;
}

#[tokio::test]
async fn pending_ask_watch_keeps_agent_after_residence_ends() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let root = head.route_origin_path.clone();
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    let agent = board_agent(&state);
    state
        .store
        .replace_agent_placement(
            &serde_json::from_value(json!({
                "watermark":"1", "last_success_ms":1, "lag_ms":0, "projects":[]
            }))
            .unwrap(),
        )
        .unwrap();
    let phone = rig.phone(12).await;
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");
    record_user_ask(&state, "ask-unresident", "ses_caller");
    state.store.with_board_write_for_test(|conn| {
        conn.execute("UPDATE agent SET residence_machine_id=NULL,residence_harness=NULL,
            residence_address_json=NULL,residence_epoch=NULL,residence_state=NULL WHERE agent_id=?1", [&agent])
    }).unwrap();
    state.manager.fleet_view().refresh_now().await;
    let notice = rig.next(phone, corr).await.notice();
    assert_eq!(notice["changed"][0]["row"]["askerAgentID"], agent);
    let read = rig
        .read(phone, "ask.list_pending_for_user", json!({}))
        .await
        .unwrap();
    let get = rig
        .read(phone, "ask.get", json!({"requestID":"ask-unresident"}))
        .await
        .unwrap();
    assert_eq!(read[0]["askerAgentID"], agent);
    assert_eq!(get["askerAgentID"], agent);
    vector(WatchOp::PendingAsks, "without-residence", &notice);
    let fleet_corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let fleet = rig.next(phone, fleet_corr).await.notice();
    let row = fleet["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["agentId"] == agent)
        .unwrap();
    assert!(row["residence"].is_null());
    assert_eq!(row["pendingAskCount"], 1);
    vector(
        WatchOp::FleetStatus,
        "pending-ask-without-residence",
        &fleet,
    );
    rig.module.shutdown().await;
}

#[tokio::test]
async fn pending_ask_watch_exposes_desktop_delivery() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    state
        .store
        .set_presence_router(Arc::new(|_, _| "desktop".into()))
        .unwrap();
    let phone = rig.phone(13).await;
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");
    record_user_ask(&state, "ask-desktop", "ses_a");
    let notice = rig.next(phone, corr).await.notice();
    assert_eq!(notice["kind"], "changes", "{notice}");
    assert_eq!(notice["changed"][0]["row"]["requestID"], "ask-desktop");
    assert_eq!(notice["changed"][0]["row"]["deliver"], "desktop");
    let list = rig
        .read(phone, "ask.list_pending_for_user", json!({}))
        .await
        .unwrap();
    let get = rig
        .read(phone, "ask.get", json!({"requestID":"ask-desktop"}))
        .await
        .unwrap();
    assert_eq!(list[0]["deliver"], "desktop");
    assert_eq!(get["deliver"], "desktop");
    vector(WatchOp::PendingAsks, "desktop-delivery", &notice);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn pending_ask_watch_projects_stored_picture_dimensions() {
    use prefrontal_core_store::{ArtifactKind, CreateArtifact, ImageDimensions};

    let mut rig = Rig::new().await;
    let state = rig.state();
    record_user_ask(&state, "ask-picture", "ses_a");
    let phone = rig.phone(14).await;
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");

    let picture = state
        .store
        .create_artifact_with_sha256(
            &CreateArtifact {
                owner_agent_id: "head".into(),
                project_id: None,
                title: "screenshot.png".into(),
                mime: "image/png".into(),
                kind: ArtifactKind::File,
                sealed: true,
                digest: Some("a".repeat(64)),
                byte_count: Some(200),
                url: None,
                staged_from: None,
                source_path: None,
                declared_size: None,
                created_at: 1000,
                sealed_at: Some(1000),
            },
            &"b".repeat(64),
            Some(ImageDimensions {
                width: 800,
                height: 600,
            }),
        )
        .unwrap();
    state
        .store
        .append_ask_context_with_artifacts(
            "ask-picture",
            "Evidence",
            &[],
            &[picture.artifact_id],
            262_144,
            2000,
        )
        .unwrap();
    let notice = rig.next(phone, corr).await.notice();
    assert_eq!(notice["kind"], "changes", "{notice}");
    let attachment = &notice["changed"][0]["row"]["attachments"][0];
    assert_eq!(attachment["width"], 800, "{notice}");
    assert_eq!(attachment["height"], 600, "{notice}");
    rig.module.shutdown().await;
}

#[tokio::test]
async fn ask_review_news_updates_the_pending_watch_and_both_reads() {
    use prefrontal_core_store::reviews::{CreateReviewInput, NoteInput, RespondInput, ReviewParty};

    let mut rig = Rig::new().await;
    let state = rig.state();
    let ask = "ask-reviewed";
    let at = crate::now_ms() as i64;
    record_user_ask(&state, ask, "ses_a");
    let phone = rig.phone(14).await;
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");

    state
        .store
        .review_create(&CreateReviewInput {
            review_id: Some("review-watch".into()),
            agent_id: "head".into(),
            opened_by: ReviewParty::user(),
            subject_kind: "file".into(),
            subject: json!({}),
            file_computer: None,
            file_path: None,
            attachment_source: None,
            version: "first".into(),
            snapshot: None,
            send: None,
            ask_request_id: Some(ask.into()),
            notify_agent: false,
            now: at,
            notes: vec![NoteInput {
                client_note_id: None,
                kind: "comment".into(),
                anchor: None,
                text: "How about a shorter example?".into(),
                replacement: None,
                severity: None,
                attachments: vec![],
            }],
        })
        .unwrap()
        .unwrap();
    let opened = rig.next(phone, corr).await.notice();
    assert_eq!(
        opened["changed"][0]["row"]["reviews"][0]["openNotes"], 1,
        "{opened}"
    );

    // Keep the timestamp the same so a token using only review.updated_at_ms
    // cannot mistake the reply for the row it already sent.
    state
        .store
        .review_respond(&RespondInput {
            review_id: "review-watch".into(),
            note_id: "n1".into(),
            author: ReviewParty::agent("head"),
            text: "Yes; I can do that.".into(),
            send: None,
            notify_agent: false,
            now: at,
        })
        .unwrap()
        .unwrap();
    let replied = rig.next(phone, corr).await.notice();
    let summary = &replied["changed"][0]["row"]["reviews"];
    assert_eq!(summary[0]["agentReplies"], 1, "{replied}");
    let list = rig
        .read(phone, "ask.list_pending_for_user", json!({}))
        .await
        .unwrap();
    let detail = rig
        .read(phone, "ask.get", json!({"requestID":ask}))
        .await
        .unwrap();
    assert_eq!(summary, &list[0]["reviews"]);
    assert_eq!(summary, &detail["reviews"]);

    let at = state.store.next_ask_review_news().unwrap().unwrap().due_ms;
    state
        .manager
        .drive_ask_review_news_for_test(at)
        .await
        .unwrap();
    let told = rig.next(phone, corr).await.notice();
    assert_eq!(
        told["changed"][0]["row"]["reviewNotice"]["seq"], 1,
        "{told}"
    );
    rig.module.shutdown().await;
}

#[tokio::test]
async fn pending_ask_watch_attachment_lineage_samples_match_list_and_get() {
    use prefrontal_core_store::{ArtifactKind, CreateArtifact, UpdateUserAskInput};
    let design = prefrontal_test_support::test_absolute_path!("/project/design.md");
    let other = prefrontal_test_support::test_absolute_path!("/project/other.md");

    for (case, mixed, retitle) in [
        ("attachment-revised-twice", false, false),
        ("attachment-partially-revised", true, false),
        ("attachment-byte-change-then-retitle", false, true),
    ] {
        let mut rig = Rig::new().await;
        let state = rig.state();
        let file = |digest: char, path: &str, title: &str| {
            state
                .store
                .create_artifact_with_sha256(
                    &CreateArtifact {
                        owner_agent_id: "head".into(),
                        project_id: None,
                        title: title.into(),
                        mime: "text/markdown".into(),
                        kind: ArtifactKind::File,
                        sealed: true,
                        digest: Some(digest.to_string().repeat(64)),
                        byte_count: Some(10),
                        url: None,
                        staged_from: None,
                        source_path: Some(path.into()),
                        declared_size: None,
                        created_at: 1000,
                        sealed_at: Some(1000),
                    },
                    &digest.to_string().repeat(64),
                    None,
                )
                .unwrap()
                .artifact_id
        };
        let files = [
            file('a', design, "design.md"),
            file('b', design, "design.md"),
            file(
                if retitle { 'b' } else { 'c' },
                design,
                if retitle {
                    "Design (revision 2)"
                } else {
                    "design.md"
                },
            ),
            file('d', other, "design.md"),
        ];
        record_user_ask(&state, "ask-lineage", "ses_a");
        let update = |i: usize| {
            let mut ids = vec![files[i].clone()];
            if mixed {
                ids.push(files[3].clone());
            }
            state
                .store
                .update_user_ask(
                    &UpdateUserAskInput {
                        request_id: "ask-lineage".into(),
                        asker_session_id: "ses_a".into(),
                        question: "Proceed with ask-lineage?".into(),
                        context: None,
                        why_it_matters: None,
                        reversibility: None,
                        scope: None,
                        material_damage: None,
                        default_decision: None,
                        options: None,
                        answer_kind: None,
                        urgency: None,
                        silence_policy: None,
                        attachments: None,
                        artifact_ids: Some(ids),
                        at: 2000 + i as i64 * 1000,
                    },
                    prefrontal_core_store::ASK_ATTACHMENTS_MAX_BYTES,
                )
                .unwrap();
        };
        let last = if mixed { 1 } else { 2 };
        for i in 0..last {
            update(i);
        }
        let phone = rig.phone(14).await;
        let corr = rig
            .send(phone, "ask.watch_pending_for_user", json!({}))
            .await;
        assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");
        update(last);
        let notice = rig.next(phone, corr).await.notice();
        assert_eq!(notice["kind"], "changes", "{notice}");
        let list = rig
            .read(phone, "ask.list_pending_for_user", json!({}))
            .await
            .unwrap();
        let get = rig
            .read(phone, "ask.get", json!({"requestID":"ask-lineage"}))
            .await
            .unwrap();
        let attachments = &notice["changed"][0]["row"]["attachments"];
        assert_eq!(&list[0]["attachments"], attachments);
        assert_eq!(&get["attachments"], attachments);
        assert_eq!(attachments[0]["sourcePath"], design);
        let earlier = attachments[0]["earlier"].as_array().unwrap();
        assert_eq!(earlier.len(), if mixed || retitle { 1 } else { 2 });
        assert_eq!(earlier[0]["artifactId"], files[0]);
        assert_eq!(earlier[0]["attachedAtMs"], 2000);
        assert_eq!(attachments[0]["artifactId"], files[last]);
        assert_eq!(
            attachments[0]["sha256"],
            if mixed || retitle {
                "b".repeat(64)
            } else {
                "c".repeat(64)
            }
        );
        assert_eq!(
            attachments[0]["attachedAtMs"],
            if mixed || retitle { 3000 } else { 4000 }
        );
        if mixed {
            assert!(attachments[1].get("earlier").is_none());
            assert_eq!(attachments[1]["sourcePath"], other);
        } else if retitle {
            assert_eq!(attachments[0]["title"], "Design (revision 2)");
        } else {
            assert_eq!(earlier[1]["artifactId"], files[1]);
            assert_eq!(earlier[1]["attachedAtMs"], 3000);
        }
        let mut normalized = serde_json::to_string(&notice).unwrap();
        for (i, id) in files.iter().enumerate() {
            normalized = normalized.replace(id, &format!("art_{:016x}", i + 1));
        }
        normalized = normalized
            .replace(design, "/project/design.md")
            .replace(other, "/project/other.md");
        vector(
            WatchOp::PendingAsks,
            case,
            &serde_json::from_str(&normalized).unwrap(),
        );
        state
            .store
            .with_board_write_for_test(|c| {
                c.execute(
                    "UPDATE artifact_blob SET sha256=NULL WHERE digest=?1",
                    ["a".repeat(64)],
                )
            })
            .unwrap();
        let unknown = rig.next(phone, corr).await.notice();
        assert!(unknown["changed"][0]["row"]["attachments"][0]["earlier"][0]
            .get("sha256")
            .is_none());
        state
            .store
            .cache_artifact_blob_sha256(&"a".repeat(64), &"a".repeat(64))
            .unwrap();
        let hydrated = rig.next(phone, corr).await.notice();
        assert_eq!(&hydrated["changed"][0]["row"]["attachments"], attachments);
        rig.module.shutdown().await;
    }
}

#[tokio::test]
async fn pending_asks_watch_resyncs_then_sends_changes_terminal_records_and_replays() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let phone = rig.phone(11).await;
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    let resync = rig.next(phone, corr).await.notice();
    assert_eq!(resync["kind"], "resync", "{resync}");
    let incarnation = state.store.change_feed().incarnation().to_string();
    assert_eq!(resync["cursor"]["incarnation"], json!(incarnation));
    assert_eq!(resync["cursor"]["incarnation"].as_str().unwrap().len(), 32);
    vector(WatchOp::PendingAsks, "resync", &resync);

    record_user_ask(&state, "ask-one", "ses_a");
    let changes = rig.next(phone, corr).await.notice();
    assert_eq!(changes["kind"], "changes", "{changes}");
    assert_eq!(changed_ids(&changes), vec!["ask-one".to_string()]);
    let pending_version = changes["changed"][0]["version"].as_u64().unwrap();
    assert!(pending_version > resync["asOf"]["seq"].as_u64().unwrap());
    assert!(cursor_seq(&changes) > cursor_seq(&resync));
    assert_eq!(changes["ids"], json!(["ask-one"]));
    assert_eq!(changes["changed"][0]["row"]["answerPhotos"], true);
    // The served data matches; the later read has a newer observation stamp.
    let read = rig
        .read(phone, "ask.list_pending_for_user", json!({}))
        .await
        .unwrap();
    assert_eq!(served_row(&read[0]), changes["changed"][0]["row"]);
    assert_eq!(
        read[0]["asOf"]["incarnation"],
        changes["asOf"]["incarnation"]
    );
    assert!(read[0]["asOf"]["seq"].as_u64().unwrap() > pending_version);
    vector(WatchOp::PendingAsks, "changes", &changes);

    // Answering without editing sends the terminal record once.
    state.store.persist_answer("ask-one", "yes", 2000).unwrap();
    let terminal = rig.next(phone, corr).await.notice();
    assert_eq!(changed_ids(&terminal), vec!["ask-one".to_string()]);
    assert_eq!(terminal["ids"], json!([]));
    assert_eq!(terminal["changed"][0]["row"]["answerPhotos"], true);
    let terminal_version = terminal["changed"][0]["version"].as_u64().unwrap();
    assert!(terminal_version > pending_version);
    let ask = state.store.get("ask-one").unwrap().unwrap();
    let mut projected = state.store.ask_wire_projection(&ask).unwrap();
    assert!(projected.get("renudgeAttempts").is_some());
    projected.as_object_mut().unwrap().remove("renudgeAttempts");
    projected.as_object_mut().unwrap().remove("lastRenudgedAt");
    assert_eq!(encode(&projected), encode(&terminal["changed"][0]["row"]));
    vector(WatchOp::PendingAsks, "terminal", &terminal);

    // Reopening the ask re-pends it at a higher version.
    reopen_ask(&rig, "ask-one");
    let repended = rig.next(phone, corr).await.notice();
    assert_eq!(changed_ids(&repended), vec!["ask-one".to_string()]);
    assert!(repended["changed"][0]["version"].as_u64().unwrap() > terminal_version);
    let cursor = repended["cursor"].clone();

    // Closed, then resumed with the last cursor: the first notice replays.
    rig.cancel(phone, corr).await;
    assert!(matches!(rig.next(phone, corr).await, Reply::End));
    record_user_ask(&state, "ask-two", "ses_b");
    let corr = rig
        .send(
            phone,
            "ask.watch_pending_for_user",
            json!({"cursor": cursor}),
        )
        .await;
    let replay = rig.next(phone, corr).await.notice();
    assert_eq!(replay["kind"], "changes", "{replay}");
    let replayed = changed_ids(&replay);
    assert!(replayed.contains(&"ask-two".to_string()), "{replay}");
    let mut ids: Vec<String> = serde_json::from_value(replay["ids"].clone()).unwrap();
    ids.sort();
    assert_eq!(ids, vec!["ask-one".to_string(), "ask-two".to_string()]);

    // A burst of changes larger than one notice becomes a resync.
    let big = "q".repeat(20_000);
    for index in 0..12 {
        // The store's own record path: the wire's question length limit is
        // not what this checks.
        let input: prefrontal_core::ask::types::RecordAskInput = serde_json::from_value(
            json!({"requestID": format!("ask-big-{index:02}"), "recipientKind": "user", "askerSessionID": "ses_c", "question": big, "askedAt": 1000}),
        )
        .unwrap();
        state.store.record(&input).unwrap();
    }
    let mut notice = rig.next(phone, corr).await.notice();
    // The first evaluation may have caught the burst part-way.
    while notice["kind"] == "changes" {
        notice = rig.next(phone, corr).await.notice();
    }
    assert_eq!(notice["kind"], "resync", "{notice}");
    vector(WatchOp::PendingAsks, "oversize-resync", &notice);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn a_cursor_from_another_incarnation_scope_or_ahead_of_the_counter_resyncs() {
    let mut rig = Rig::new().await;
    let phone = rig.phone(12).await;
    let corr = rig.send(phone, "rooms.watch_for_user", json!({})).await;
    let first = rig.next(phone, corr).await.notice();
    let good = first["cursor"].clone();
    rig.cancel(phone, corr).await;
    rig.next(phone, corr).await;
    let mut other_incarnation = good.clone();
    other_incarnation["incarnation"] = json!("ffffffffffffffffffffffffffffffff");
    let mut ahead = good.clone();
    ahead["seq"] = json!(good["seq"].as_u64().unwrap() + 1000);
    for (params, label) in [
        (json!({}), "no cursor"),
        (json!({"cursor": other_incarnation}), "other incarnation"),
        (json!({"cursor": ahead}), "ahead"),
        (json!({"cursor": good, "kind": "board"}), "other scope"),
    ] {
        let corr = rig.send(phone, "rooms.watch_for_user", params).await;
        let notice = rig.next(phone, corr).await.notice();
        assert_eq!(notice["kind"], "resync", "{label}: {notice}");
        rig.cancel(phone, corr).await;
        rig.next(phone, corr).await;
    }
    rig.module.shutdown().await;
}

#[tokio::test]
async fn head_tool_lists_are_bounded_but_phone_reads_and_head_watches_stay_full() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut rig = Rig::start(handler, head.route_origin_path.clone()).await;
    let state = rig.state();
    let context = "🦀".repeat(10_000);
    for i in 0..30 {
        crate::dispatch::dispatch(
            "ask.record",
            json!({"requestID":format!("ask-{i:03}"), "recipientKind":"user", "askerSessionID":"ses_caller", "question":"Approve?", "context":context, "askedAt":1000+i}),
            &state.store,
            None,
        ).unwrap();
    }
    let route = rig
        .bind(
            22,
            "opencode",
            "ses_caller",
            Principal::Direct,
            head.scope.clone(),
        )
        .await;
    for params in [json!({}), json!({"state":"all"})] {
        let listed = rig
            .read(route, "ask.list_pending_for_user", params)
            .await
            .unwrap();
        assert_eq!(listed.as_array().unwrap().len(), 25);
        assert_eq!(listed[0]["requestID"], "ask-029");
        assert_eq!(listed[24]["requestID"], "ask-005");
        assert_eq!(listed[0]["context"], "🦀".repeat(256));
    }
    let full = rig
        .read(route, "ask.get", json!({"requestID":"ask-029"}))
        .await
        .unwrap();
    assert_eq!(full["context"], context);
    let phone = rig.phone(23).await;
    let listed = rig
        .read(phone, "ask.list_pending_for_user", json!({}))
        .await
        .unwrap();
    assert_eq!(listed.as_array().unwrap().len(), 30);
    assert_eq!(listed[0]["requestID"], "ask-000");
    assert_eq!(listed[29]["requestID"], "ask-029");
    assert_eq!(listed[0]["context"], context);
    let corr = rig
        .send(route, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(route, corr).await.notice()["kind"], "resync");
    crate::dispatch::dispatch(
        "ask.record",
        json!({"requestID":"ask-030", "recipientKind":"user", "askerSessionID":"ses_caller", "question":"Approve?", "context":context, "askedAt":2000}),
        &state.store,
        None,
    ).unwrap();
    let notice = rig.next(route, corr).await.notice();
    assert_eq!(notice["ids"].as_array().unwrap().len(), 31);
    assert_eq!(notice["ids"][0], "ask-000");
    assert_eq!(notice["ids"][30], "ask-030");
    assert_eq!(changed_ids(&notice), ["ask-030"]);
    assert_eq!(notice["changed"][0]["row"]["context"], context);
    rig.cancel(route, corr).await;
    rig.next(route, corr).await;
    rig.module.shutdown().await;
}

#[tokio::test]
async fn a_head_route_watches_only_its_own_asks_and_cannot_widen_its_filter() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let root = head.route_origin_path.clone();
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    record_user_ask(&state, "ask-own", "ses_caller");
    record_user_ask(&state, "ask-other", "ses_other");
    // A journal cannot replay from before its first baseline. Establish
    // that baseline before the commits whose cursor we reconnect with,
    // rather than relying on when its background thread first runs.
    let journal = state.store.watch_journal(JournalOp::PendingAsks);
    let floor = journal
        .evaluate_now(|evaluation| evaluation.floor().unwrap())
        .unwrap();
    let route = rig
        .bind(
            21,
            "opencode",
            "ses_caller",
            Principal::Direct,
            head.scope.clone(),
        )
        .await;
    let corr = rig
        .send(route, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(route, corr).await.notice()["kind"], "resync");
    let read = rig
        .read(route, "ask.list_pending_for_user", json!({}))
        .await
        .unwrap();
    assert_eq!(read.as_array().unwrap().len(), 1);
    assert_eq!(read[0]["requestID"], "ask-own");
    record_user_ask(&state, "ask-own-2", "ses_caller");
    record_user_ask(&state, "ask-other-2", "ses_other");
    let notice = rig.next(route, corr).await.notice();
    assert_eq!(changed_ids(&notice), vec!["ask-own-2".to_string()]);
    assert_eq!(notice["ids"], json!(["ask-own", "ask-own-2"]));
    assert!(cursor_seq(&notice) >= floor, "{notice}");
    let cursor = notice["cursor"].clone();
    rig.cancel(route, corr).await;
    rig.next(route, corr).await;
    // A foreign askerSessionID is refused exactly as the read refuses it.
    let corr = rig
        .send(
            route,
            "ask.watch_pending_for_user",
            json!({"askerSessionID": "ses_other"}),
        )
        .await;
    assert_eq!(
        rig.next(route, corr).await.error(),
        "session_scope_mismatch"
    );
    // Reconnecting with its cursor replays instead of resyncing.
    record_user_ask(&state, "ask-own-3", "ses_caller");
    let corr = rig
        .send(
            route,
            "ask.watch_pending_for_user",
            json!({"cursor": cursor}),
        )
        .await;
    let replay = rig.next(route, corr).await.notice();
    assert_eq!(replay["kind"], "changes", "{replay}");
    // A change labelled at the cursor's own seq may be sent again; the
    // phone's merge rule makes that harmless. Nothing foreign is replayed.
    let replayed = changed_ids(&replay);
    assert!(replayed.contains(&"ask-own-3".to_string()), "{replay}");
    assert!(
        replayed.iter().all(|id| id.starts_with("ask-own")),
        "{replay}"
    );
    assert_eq!(replay["ids"], json!(["ask-own", "ask-own-2", "ask-own-3"]));
    // Below-floor cursors legitimately resync; the replacement read must
    // keep the same head scope rather than exposing the journal's superset.
    let mut expired = cursor;
    expired["seq"] = json!(0);
    let corr = rig
        .send(
            route,
            "ask.watch_pending_for_user",
            json!({"cursor": expired}),
        )
        .await;
    assert_eq!(rig.next(route, corr).await.notice()["kind"], "resync");
    let read = rig
        .read(route, "ask.list_pending_for_user", json!({}))
        .await
        .unwrap();
    assert_eq!(
        read_pending(&read).keys().cloned().collect::<Vec<_>>(),
        vec!["ask-own", "ask-own-2", "ask-own-3"]
    );
    rig.module.shutdown().await;
}

// ----- rooms helpers -----------------------------------------------------

fn host() -> RoomIdentity {
    RoomIdentity::new("opencode", "ses_room_host")
}

fn seed_room(state: &CoreState, id: &str) {
    use prefrontal_core::rooms::types::CreateRoomInput;
    let mut input = CreateRoomInput::meeting("Watched room", vec![]);
    input.room_id = Some(id.into());
    input.mode = RoomKind::Channel;
    input.chair_display_name = Some("Host".into());
    input.now = Some(1_800_000_000_000);
    state
        .store
        .create_room_with_events(&host(), &input)
        .unwrap();
}

fn post(state: &CoreState, id: &str, text: &str) {
    // Channel posts are rate limited per author; space them a minute apart.
    static NOW: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(1_800_000_060_000);
    let now = NOW.fetch_add(60_000, std::sync::atomic::Ordering::SeqCst);
    state
        .store
        .post_with_events(
            id,
            &host(),
            &serde_json::from_value(json!({"text": text, "now": now})).unwrap(),
        )
        .unwrap();
}

/// Run SQL on the store file from a second connection. The change feed
/// observes only the store's writer, so a test that needs a wake also
/// writes through the store afterwards.
fn raw_sql(rig: &Rig, sql: &str) {
    let conn = rusqlite::Connection::open(rig.root.join("store.sqlite")).unwrap();
    conn.busy_timeout(Duration::from_secs(5)).unwrap();
    conn.execute_batch(sql).unwrap();
}

/// Take an ask's answer away. The store call after the update wakes the watches.
fn reopen_ask(rig: &Rig, id: &str) {
    raw_sql(
        rig,
        &format!(
            "UPDATE ask_requests SET answer = NULL, answered_at = NULL, answered_by = NULL
             WHERE request_id = '{id}';"
        ),
    );
    rig.state().store.clear_auto_proceeded(id).unwrap();
}

fn delete_room(rig: &Rig, id: &str) {
    raw_sql(
        rig,
        &format!(
            "DELETE FROM room_events WHERE room_id = '{id}';
             DELETE FROM room_members WHERE room_id = '{id}';
             DELETE FROM rooms WHERE room_id = '{id}';"
        ),
    );
}

// ----- op 6 --------------------------------------------------------------

#[tokio::test]
async fn room_list_watch_updates_unread_and_mention_counts_on_post_and_mark_read() {
    use prefrontal_core::rooms::RoomStore;
    let mut rig = Rig::new().await;
    let state = rig.state();
    let id = "rm_watch_read_position";
    seed_room(&state, id);
    let phone = rig.phone(39).await;
    let corr = rig.send(phone, "rooms.watch_for_user", json!({})).await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");

    post(&state, id, "Your decision @operator");
    let seq = state.store.get_room(id).unwrap().unwrap().head_seq;
    let changed = rig.next(phone, corr).await.notice();
    assert_eq!(changed["kind"], "changes", "{changed}");
    assert_eq!(changed_ids(&changed), vec![id.to_string()]);
    assert_eq!(changed["changed"][0]["row"]["unreadCount"], 1);
    assert_eq!(changed["changed"][0]["row"]["mentionCount"], 1);

    // Marking read changes no room event or member cursor. The read-position
    // table alone must wake the live watch and clear both counters.
    let mark = rig
        .read(
            phone,
            "rooms.mark_read",
            json!({"roomId": id, "throughSeq": seq}),
        )
        .await
        .unwrap();
    assert_eq!(mark["moved"], true, "{mark}");
    let changed = rig.next(phone, corr).await.notice();
    assert_eq!(changed["kind"], "changes", "{changed}");
    assert_eq!(changed_ids(&changed), vec![id.to_string()]);
    assert_eq!(changed["changed"][0]["row"]["unreadCount"], 0);
    assert_eq!(changed["changed"][0]["row"]["mentionCount"], 0);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn room_list_watch_sends_new_and_removed_rooms_and_replays_a_cursor() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let phone = rig.phone(31).await;
    let corr = rig.send(phone, "rooms.watch_for_user", json!({})).await;
    let resync = rig.next(phone, corr).await.notice();
    assert_eq!(resync["kind"], "resync");
    vector(WatchOp::RoomList, "resync", &resync);

    seed_room(&state, "rm_watch_one");
    let changes = rig.next(phone, corr).await.notice();
    assert_eq!(changed_ids(&changes), vec!["rm_watch_one".to_string()]);
    assert_eq!(changes["removed"], json!([]));
    assert!(changes["changed"][0]["version"].as_u64().unwrap() > cursor_seq(&resync));
    let read = rig
        .read(phone, "rooms.list_for_user", json!({}))
        .await
        .unwrap();
    let row = read["rooms"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["room"]["roomId"] == "rm_watch_one")
        .unwrap();
    assert_eq!(encode(row), encode(&changes["changed"][0]["row"]));
    vector(WatchOp::RoomList, "changes", &changes);

    // Deleting a room removes it.
    delete_room(&rig, "rm_watch_one");
    seed_room(&state, "rm_watch_two");
    let mut notice = rig.next(phone, corr).await.notice();
    while notice["removed"].as_array().unwrap().is_empty() {
        notice = rig.next(phone, corr).await.notice();
    }
    assert_eq!(notice["removed"][0]["roomId"], "rm_watch_one", "{notice}");
    assert!(!notice["ids"]
        .as_array()
        .unwrap()
        .contains(&json!("rm_watch_one")));
    vector(WatchOp::RoomList, "removed", &notice);
    let cursor = notice["cursor"].clone();

    // Closed, a room changes, then the cursor replays it.
    rig.cancel(phone, corr).await;
    rig.next(phone, corr).await;
    post(&state, "rm_watch_two", "while away");
    let corr = rig
        .send(phone, "rooms.watch_for_user", json!({"cursor": cursor}))
        .await;
    let replay = rig.next(phone, corr).await.notice();
    assert_eq!(replay["kind"], "changes", "{replay}");
    assert!(changed_ids(&replay).contains(&"rm_watch_two".to_string()));

    // Many new rooms in one evaluation do not fit one notice.
    rig.cancel(phone, corr).await;
    rig.next(phone, corr).await;
    let corr = rig.send(phone, "rooms.watch_for_user", json!({})).await;
    rig.next(phone, corr).await.notice();
    for index in 0..400 {
        seed_room(&state, &format!("rm_bulk_{index:03}_{}", "x".repeat(200)));
    }
    let mut notice = rig.next(phone, corr).await.notice();
    while notice["kind"] == "changes" {
        notice = rig.next(phone, corr).await.notice();
    }
    assert_eq!(notice["kind"], "resync");
    vector(WatchOp::RoomList, "oversize-resync", &notice);
    rig.module.shutdown().await;
}

// ----- op 3 --------------------------------------------------------------

fn board_agent(state: &CoreState) -> String {
    state
        .store
        .find_live_agent_id_by_residence_session("opencode", "ses_caller")
        .unwrap()
        .expect("the session fixture registers a head")
}

#[tokio::test]
async fn board_versions_watch_only_reads_for_board_inputs_and_coalesces_bursts() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut rig = Rig::start(handler, head.route_origin_path).await;
    let state = rig.state();
    let store = &state.store;
    let agent = board_agent(&state);
    // A newly created board conservatively bumps its generation on every
    // board-input write until its dependencies have been collected.
    store.rebuild_dirty_board_subscriptions().unwrap();
    let phone = rig.phone(50).await;
    store.set_store_timing_enabled_for_test(true);
    let calls = || store.store_timing_call_count_for_test("board.versions_watch");
    let corr = rig
        .send(phone, "board.versions_watch", json!({"agentIds": [agent]}))
        .await;
    let full = rig.next(phone, corr).await.notice();
    let initial = calls();
    assert!(initial > 0, "the counter must see the initial watch read");

    rig.quiet(phone, corr, Duration::from_millis(2200)).await;
    let quiet = calls() - initial;

    // Spread the unrelated commits over 2.4 seconds. They're for a session
    // without a board, so none of them needs a board read.
    for index in 0..6 {
        record_user_ask(&state, &format!("ask-other-{index}"), "ses_other");
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    rig.quiet(phone, corr, Duration::from_millis(1200)).await;
    let unrelated = calls() - initial - quiet;

    let before_burst = calls();
    let post = |index| {
        store
            .board_owner_post(
                &RoomIdentity::new("opencode", "ses_caller"),
                &serde_json::from_value(json!({
                    "lane": "status", "text": format!("Status {index}"),
                    "sendId": format!("watch-burst-{index}")
                }))
                .unwrap(),
            )
            .unwrap();
    };
    // Make the four committed changes before yielding to the watch.
    for index in 0..4 {
        post(index);
    }
    let hint = rig.next(phone, corr).await.notice();
    let extra_hint = rig
        .next_within(phone, corr, Duration::from_millis(2200))
        .await;
    let relevant = calls() - before_burst;
    assert_eq!(
        (quiet, unrelated),
        (0, 0),
        "unchanged boards need no watch reads"
    );
    assert!(
        relevant > 0 && relevant <= 6,
        "one changed-board evaluation took {relevant} store calls"
    );
    assert!(
        extra_hint.is_none(),
        "one hint for the burst, got {extra_hint:?}"
    );
    let read = rig
        .read(phone, "board.versions", json!({"agentIds": [agent]}))
        .await
        .unwrap();
    assert_ne!(hint["boards"][0]["version"], full["boards"][0]["version"]);
    assert_eq!(hint["boards"][0]["version"], read["boards"][0]["version"]);
    rig.module.shutdown().await;
}

mod board_watch_tests;
#[tokio::test]
async fn board_versions_watch_sends_a_full_set_then_hints_and_refuses_bad_requests() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let root = head.route_origin_path.clone();
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    let agent = board_agent(&state);
    let phone = rig.phone(51).await;
    let corr = rig
        .send(
            phone,
            "board.versions_watch",
            json!({"agentIds": [agent, "agt_unknown"]}),
        )
        .await;
    let full = rig.next(phone, corr).await.notice();
    assert_eq!(full["full"], true, "{full}");
    let read = rig
        .read(phone, "board.versions", json!({"agentIds": [agent]}))
        .await
        .unwrap();
    assert_eq!(full["boards"][0]["agentId"], json!(agent));
    assert!(full["boards"][0].get("session").is_none());
    assert_eq!(full["boards"][0]["version"], read["boards"][0]["version"]);
    assert_eq!(full["boards"][1]["agentId"], "agt_unknown");
    assert_eq!(full["boards"][1]["error"]["code"], "not_found");
    assert!(full["boards"][1].get("session").is_none());

    // An unchanged board sends nothing; a changed one sends its hint.
    rig.quiet(phone, corr, Duration::from_millis(1500)).await;
    state
        .store
        .board_owner_post(
            &RoomIdentity::new("opencode", "ses_caller"),
            &serde_json::from_value(
                json!({"lane": "status", "text": "Working", "sendId": "watch-status"}),
            )
            .unwrap(),
        )
        .unwrap();
    let hint = rig.next(phone, corr).await.notice();
    assert!(hint.get("full").is_none(), "{hint}");
    assert_eq!(hint["boards"].as_array().unwrap().len(), 1, "{hint}");
    assert_ne!(hint["boards"][0]["version"], full["boards"][0]["version"]);
    let read = rig
        .read(phone, "board.versions", json!({"agentIds": [agent]}))
        .await
        .unwrap();
    assert_eq!(hint["boards"][0]["version"], read["boards"][0]["version"]);
    assert_eq!(hint["boards"][0]["agentId"], agent);
    assert!(hint["boards"][0].get("session").is_none());
    rig.cancel(phone, corr).await;
    rig.next(phone, corr).await;

    // Under {} the operator watches every listed board.
    let corr = rig.send(phone, "board.versions_watch", json!({})).await;
    let all = rig.next(phone, corr).await.notice();
    assert_eq!(all["boards"][0]["agentId"], json!(agent), "{all}");
    rig.cancel(phone, corr).await;
    rig.next(phone, corr).await;

    // Bad agentIds end before any notice.
    let many: Vec<String> = (0..65).map(|index| format!("agt_{index}")).collect();
    for params in [
        json!({"agentIds": many}),
        json!({"agentIds": ["a".repeat(257)]}),
    ] {
        let corr = rig.send(phone, "board.versions_watch", params).await;
        assert_eq!(rig.next(phone, corr).await.error(), "invalid_request");
    }
    // 64 unknown ids of 256 bytes fit one notice.
    let unknown: Vec<String> = (0..64).map(|index| format!("{index:0>256}")).collect();
    let corr = rig
        .send(phone, "board.versions_watch", json!({"agentIds": unknown}))
        .await;
    match rig.next(phone, corr).await {
        Reply::Notice(notice, body) => {
            assert!(body.len() <= NOTICE_BOUND);
            assert_eq!(notice["boards"].as_array().unwrap().len(), 64);
        }
        other => panic!("{other:?}"),
    }
    rig.cancel(phone, corr).await;
    rig.next(phone, corr).await;

    // A non-operator route: {} is refused; named agents are admitted and
    // the boards it may not read are refused entries.
    let unscoped = rig.other_module(52).await;
    let corr = rig.send(unscoped, "board.versions_watch", json!({})).await;
    assert_eq!(
        rig.next(unscoped, corr).await.error(),
        "observer_carrier_required"
    );
    let corr = rig
        .send(
            unscoped,
            "board.versions_watch",
            json!({"agentIds": [agent]}),
        )
        .await;
    let refused = rig.next(unscoped, corr).await.notice();
    assert!(
        refused["boards"][0]["error"]["code"].is_string(),
        "{refused}"
    );
    let read = rig
        .read(unscoped, "board.versions", json!({"agentIds": [agent]}))
        .await
        .unwrap();
    assert_eq!(
        refused["boards"][0]["error"]["code"],
        read["boards"][0]["error"]["code"]
    );

    rig.module.shutdown().await;
}

#[test]
fn board_entry_messages_are_cut_to_a_kilobyte_of_json() {
    let long = "\u{1}é".repeat(2000);
    let cut = board::truncate_message(&long);
    assert!(encode(&json!(cut)).len() <= board::MAX_ENTRY_MESSAGE_BYTES);
    assert!(long.starts_with(&cut));
    assert_eq!(board::truncate_message("short"), "short");
}

// ----- gating ------------------------------------------------------------

/// The admission outcome of a subscribe: admitted, or the error code.
async fn watch_outcome(rig: &mut Rig, route: RouteHandle, method: &str, params: Value) -> String {
    let corr = rig.send(route, method, params).await;
    let outcome = match rig
        .next_within(route, corr, Duration::from_millis(1500))
        .await
    {
        Some(Reply::Notice(..)) | None => "admitted".to_string(),
        Some(Reply::Error(code)) => code,
        other => panic!("{method}: {other:?}"),
    };
    rig.cancel(route, corr).await;
    let _ = rig
        .next_within(route, corr, Duration::from_millis(500))
        .await;
    outcome
}

async fn read_outcome(rig: &mut Rig, route: RouteHandle, method: &str, params: Value) -> String {
    match rig.read(route, method, params).await {
        // A transcript claim refusal is a reply carrying `error`.
        Ok(reply) => reply["error"]["code"]
            .as_str()
            .map_or_else(|| "admitted".to_string(), str::to_string),
        Err(code) => code,
    }
}

#[tokio::test]
async fn every_watch_admits_exactly_the_callers_its_read_admits() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let root = head.route_origin_path.clone();
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    let placement: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    state
        .store
        .replace_agent_placement(&serde_json::from_value(placement["placement"].clone()).unwrap())
        .unwrap();
    state.manager.fleet_view().refresh_now().await;
    let agent = board_agent(&state);
    seed_room(&state, "rm_gate");
    let cases = [
        (
            "ask.watch_pending_for_user",
            json!({}),
            "ask.list_pending_for_user",
            json!({}),
        ),
        ("fleet.status_watch", json!({}), "fleet.status", json!({})),
        (
            "board.versions_watch",
            json!({"agentIds": [agent]}),
            "board.versions",
            json!({"agentIds": [agent]}),
        ),
        (
            "rooms.watch_for_user",
            json!({}),
            "rooms.list_for_user",
            json!({}),
        ),
        (
            "rooms.posts_watch",
            json!({"roomId": "rm_gate", "sinceSeq": 0}),
            "rooms.read_for_user",
            json!({"roomId": "rm_gate", "sinceSeq": 0}),
        ),
    ];
    let phone = rig.phone(61).await;
    let spoofed = rig.spoofed_phone(62).await;
    let scoped = rig
        .bind(
            63,
            "opencode",
            "ses_caller",
            Principal::Direct,
            head.scope.clone(),
        )
        .await;
    let unscoped = rig.unauthenticated(64).await;
    for (class, route) in [
        ("operator", phone),
        ("spoofed", spoofed),
        ("head", scoped),
        ("unauthenticated", unscoped),
    ] {
        for (watch, watch_params, read, read_params) in &cases {
            let expected = read_outcome(&mut rig, route, read, read_params.clone()).await;
            let actual = watch_outcome(&mut rig, route, watch, watch_params.clone()).await;
            assert_eq!(actual, expected, "{class} {watch}");
        }
    }
    let desktop = rig.desktop(65).await;
    let plugin = rig
        .bind(
            66,
            "alfonso",
            prefrontal_core::MODULE_ID,
            Principal::Direct,
            None,
        )
        .await;
    for route in [phone, desktop, plugin] {
        assert_eq!(
            read_outcome(&mut rig, route, "fleet.status", json!({})).await,
            "admitted"
        );
        assert_eq!(
            watch_outcome(&mut rig, route, "fleet.status_watch", json!({})).await,
            "admitted"
        );
    }
    assert_eq!(
        read_outcome(&mut rig, scoped, "fleet.status", json!({})).await,
        "carrier_op_not_permitted"
    );
    assert_eq!(
        watch_outcome(&mut rig, scoped, "fleet.status_watch", json!({})).await,
        "carrier_op_not_permitted"
    );
    // The fixed rows.
    assert_eq!(
        watch_outcome(&mut rig, scoped, "rooms.watch_for_user", json!({})).await,
        "observer_carrier_required"
    );
    assert_eq!(
        watch_outcome(
            &mut rig,
            scoped,
            "rooms.posts_watch",
            json!({"roomId": "rm_gate", "sinceSeq": 0})
        )
        .await,
        "observer_carrier_required"
    );
    rig.module.shutdown().await;
}

#[tokio::test]
async fn paired_desktop_reads_and_watches_require_attestation_and_fingerprint() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut rig = Rig::start(handler, head.route_origin_path.clone()).await;
    let state = rig.state();
    let agent = board_agent(&state);
    record_user_ask(&state, "ask-paired-watch", "ses_caller");
    state.store.board_owner_post(&RoomIdentity::new("opencode", "ses_caller"), &serde_json::from_value(json!({"lane":"status","kind":"status","blockId":"status.main","props":{"text":"Ready"},"sendId":"paired-watch"})).unwrap()).unwrap();
    let placement: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    state
        .store
        .replace_agent_placement(&serde_json::from_value(placement["placement"].clone()).unwrap())
        .unwrap();
    state.manager.fleet_view().refresh_now().await;
    use prefrontal_core_store::work_graph_fixtures as graph;
    graph::seed_live_consult(&state.store).unwrap();

    let callosum = || Principal::Reserved {
        module_id: "callosum".into(),
    };
    for (channel, harness, principal, admitted) in [
        (67, "fed-app:fp", callosum(), true),
        (68, "fed-app:fp", Principal::Direct, false),
        (69, "fed-app:", callosum(), false),
    ] {
        // The Direct route is refused before the session and observer checks.
        let plain = principal == Principal::Direct;
        let (ask_refusal, board_watch_refusal) = if plain {
            ("operator_carrier_required", "operator_carrier_required")
        } else {
            ("session_scope_required", "observer_carrier_required")
        };
        let route = rig
            .bind(channel, harness, "ckdesk-paired", principal, None)
            .await;
        let board = rig
            .read(route, "board.versions", json!({"agentIds":[agent]}))
            .await;
        if admitted {
            let board = board.unwrap();
            assert!(!board["boards"][0]["version"].is_null(), "{board}");
        } else if plain {
            assert_eq!(board.unwrap_err(), "operator_carrier_required", "{harness}");
        } else {
            let board = board.unwrap();
            assert_eq!(
                board["boards"][0]["error"]["code"], "session_scope_required",
                "{board}"
            );
        }

        let asks = rig
            .read(route, "ask.list_pending_for_user", json!({}))
            .await;
        let fleet = rig.read(route, "fleet.status", json!({})).await;
        if admitted {
            assert_eq!(asks.unwrap()[0]["requestID"], "ask-paired-watch");
            assert!(fleet.unwrap()["agents"].is_array());
        } else {
            assert_eq!(asks.unwrap_err(), ask_refusal, "{harness}");
            assert_eq!(fleet.unwrap_err(), "operator_carrier_required", "{harness}");
        }

        for (method, params, refusal) in [
            ("board.versions_watch", json!({}), board_watch_refusal),
            ("ask.watch_pending_for_user", json!({}), ask_refusal),
            ("fleet.status_watch", json!({}), "operator_carrier_required"),
            (
                "work.graph_watch",
                json!({"id":graph::LIVE_CONSULT}),
                "operator_carrier_required",
            ),
        ] {
            let corr = rig.send(route, method, params).await;
            let first = rig.next(route, corr).await;
            if admitted {
                let snapshot = first.notice();
                match method {
                    "board.versions_watch" => {
                        assert_eq!(snapshot["full"], true, "{snapshot}");
                        assert!(
                            snapshot["boards"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .any(|entry| entry["agentId"] == agent
                                    && !entry["version"].is_null()),
                            "{snapshot}"
                        );
                    }
                    "ask.watch_pending_for_user" => {
                        assert_eq!(snapshot["kind"], "resync", "{snapshot}");
                        record_user_ask(&state, "ask-paired-watch-next", "ses_caller");
                        let changes = rig.next(route, corr).await.notice();
                        assert_eq!(changes["kind"], "changes", "{changes}");
                        assert!(
                            changes["ids"]
                                .as_array()
                                .unwrap()
                                .contains(&json!("ask-paired-watch-next")),
                            "{changes}"
                        );
                    }
                    "fleet.status_watch" => {
                        assert!(snapshot["agents"].is_array(), "{snapshot}")
                    }
                    "work.graph_watch" => {
                        assert_eq!(snapshot["body"]["id"], graph::LIVE_CONSULT, "{snapshot}")
                    }
                    _ => unreachable!(),
                }
                rig.cancel(route, corr).await;
            } else {
                assert!(
                    matches!(&first, Reply::Error(code) if code == refusal),
                    "{harness} {method}: {first:?}"
                );
            }
        }
    }
    rig.module.shutdown().await;
}

// ----- capacity, shutdown, retry -----------------------------------------

#[tokio::test]
async fn the_thirty_third_watch_is_refused_and_slots_free_when_watches_end() {
    let mut rig = Rig::new().await;
    let first = rig.phone(71).await;
    let second = rig.phone(72).await;
    let mut open = Vec::new();
    for index in 0..MAX_OPEN_WATCHES {
        let route = if index % 2 == 0 { first } else { second };
        let corr = rig.send(route, "rooms.watch_for_user", json!({})).await;
        assert_eq!(rig.next(route, corr).await.notice()["kind"], "resync");
        open.push((route, corr));
    }
    assert_eq!(
        rig.handler.inner.phone_watches.open_count(),
        MAX_OPEN_WATCHES
    );
    let corr = rig
        .send(first, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(first, corr).await.error(), "watch_capacity");
    // Cancelling one frees its slot.
    let (route, corr) = open.pop().unwrap();
    rig.cancel(route, corr).await;
    assert!(matches!(rig.next(route, corr).await, Reply::End));
    let corr = rig
        .send(first, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(first, corr).await.notice()["kind"], "resync");
    open.push((first, corr));
    // A route going away ends its watches and frees all of them.
    rig.handler.on_route_gone(&second).await;
    for (route, corr) in open.iter().filter(|(route, _)| *route == second) {
        assert!(matches!(rig.next(*route, *corr).await, Reply::End));
    }
    let freed = open.iter().filter(|(route, _)| *route == second).count();
    let third = rig.phone(73).await;
    for _ in 0..freed {
        let corr = rig.send(third, "rooms.watch_for_user", json!({})).await;
        assert_eq!(rig.next(third, corr).await.notice()["kind"], "resync");
    }
    rig.module.shutdown().await;
}

#[tokio::test]
async fn module_shutdown_ends_every_open_watch_with_stream_end() {
    let mut rig = Rig::new().await;
    let phone = rig.phone(81).await;
    let mut open = Vec::new();
    for method in ["rooms.watch_for_user", "ask.watch_pending_for_user"] {
        let corr = rig.send(phone, method, json!({})).await;
        rig.next(phone, corr).await.notice();
        open.push(corr);
    }
    // Health stays ok with watches open: they are not in-flight requests.
    assert!(rig
        .state()
        .manager
        .request_liveness()
        .oldest_overdue()
        .is_none());
    rig.handler
        .on_draining(
            subc_client_rs::RouteCloseReason::Restart,
            std::time::SystemTime::now(),
        )
        .await;
    for corr in open {
        assert!(matches!(rig.next(phone, corr).await, Reply::End));
    }
    assert_eq!(rig.handler.inner.phone_watches.open_count(), 0);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn a_failed_evaluation_is_retried_without_another_commit() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let phone = rig.phone(91).await;
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    rig.next(phone, corr).await.notice();
    FAIL_NEXT_EVALUATIONS.store(1, std::sync::atomic::Ordering::SeqCst);
    let started = std::time::Instant::now();
    record_user_ask(&state, "ask-retried", "ses_a");
    let notice = rig.next(phone, corr).await.notice();
    assert_eq!(changed_ids(&notice), vec!["ask-retried".to_string()]);
    assert!(
        started.elapsed() < Duration::from_secs(7),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        FAIL_NEXT_EVALUATIONS.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    rig.module.shutdown().await;
}

#[tokio::test]
async fn a_thousand_commits_within_a_second_cause_at_most_two_notices() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let phone = rig.phone(92).await;
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    rig.next(phone, corr).await.notice();
    let started = std::time::Instant::now();
    for index in 0..1000 {
        record_user_ask(&state, &format!("ask-burst-{index:04}"), "ses_a");
        if started.elapsed() > Duration::from_millis(900) {
            break;
        }
    }
    let mut notices = 0;
    while rig
        .next_within(phone, corr, Duration::from_millis(2500))
        .await
        .is_some()
    {
        notices += 1;
    }
    assert!((1..=2).contains(&notices), "{notices} notices");
    rig.module.shutdown().await;
}

// ----- op 2 --------------------------------------------------------------

#[tokio::test]
async fn fleet_watch_follows_rows_removals_and_the_registry_state() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let root = head.route_origin_path.clone();
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    let phone = rig.phone(95).await;
    let vector_fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    state
        .store
        .replace_agent_placement(
            &serde_json::from_value(vector_fixture["placement"].clone()).unwrap(),
        )
        .unwrap();
    let read = rig
        .read(phone, "fleet.status", json!({}))
        .await
        .expect("the fleet read answers once placement is committed");
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let resync = rig.next(phone, corr).await.notice();
    assert_eq!(resync["kind"], "resync");
    vector(WatchOp::FleetStatus, "resync", &resync);
    let agent = read["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["residence"]["session"] == "ses_caller")
        .unwrap_or_else(|| panic!("the caller's agent is listed: {read}"))["agentId"]
        .as_str()
        .unwrap()
        .to_string();

    // A derived change (a board status) changes the agent's row.
    state
        .store
        .board_owner_post(
            &RoomIdentity::new("opencode", "ses_caller"),
            &serde_json::from_value(json!({"lane": "status", "kind": "status", "props": {"text": "Watching", "state": "focused"}, "blockId": "fleet-status", "sendId": "fleet-watch-status"})).unwrap(),
        )
        .unwrap();
    let changes = rig.next(phone, corr).await.notice();
    let read = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    let row = read["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["agentId"] == json!(agent))
        .unwrap();
    let sent = changes["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["agentId"] == json!(agent))
        .unwrap();
    assert_eq!(
        sent,
        &json!({"agentId": agent, "board": row["board"], "latestActivityMs": row["latestActivityMs"]})
    );
    assert_eq!(changes["kind"], "changes");
    assert_eq!(changes["final"], true);
    assert_eq!(changes["cursor"], read["token"]);
    vector(WatchOp::FleetStatus, "changes", &changes);

    let resumed = rig
        .send(
            phone,
            "fleet.status_watch",
            json!({"cursor": resync["cursor"]}),
        )
        .await;
    assert_eq!(rig.next(phone, resumed).await.notice(), changes);
    rig.cancel(phone, resumed).await;
    let foreign = rig
        .send(
            phone,
            "fleet.status_watch",
            json!({"cursor":"other-process:1"}),
        )
        .await;
    let restarted = rig.next(phone, foreign).await.notice();
    assert_eq!(restarted["kind"], "resync");
    assert_eq!(restarted["agents"], read["agents"]);
    rig.cancel(phone, foreign).await;

    // An agent that leaves core's list is removed.
    raw_sql(
        &rig,
        &format!("DELETE FROM agent WHERE agent_id = '{agent}';"),
    );
    record_user_ask(&state, "ask-fleet-wake", "ses_caller");
    let removed = rig.next(phone, corr).await.notice();
    assert_eq!(
        removed["agents"],
        json!([{"agentId": agent, "removed": true}]),
        "{removed}"
    );
    vector(WatchOp::FleetStatus, "removed", &removed);

    // 800 new agents at once do not fit one notice.
    let mut sql = String::new();
    // Rows and ids together pass the bound; ids alone (about 92 KB) fit.
    for index in 0..800 {
        sql.push_str(&format!(
            "INSERT INTO agent (agent_id, name, tag, role, created_at_ms, updated_at_ms) VALUES ('agt_bulk_{index:04}_{pad}', 'bulk {index}', 'bulk', 'assistant', 1, 1);\n",
            pad = "p".repeat(100)
        ));
    }
    raw_sql(&rig, &sql);
    record_user_ask(&state, "ask-fleet-wake-2", "ses_caller");
    let mut parts = Vec::new();
    loop {
        let notice = rig.next(phone, corr).await.notice();
        assert_eq!(notice["kind"], "changes");
        let last = notice["final"] == true;
        parts.push(notice);
        if last {
            break;
        }
    }
    assert!(parts.len() > 1);
    assert_eq!(
        parts
            .iter()
            .map(|part| part["agents"].as_array().unwrap().len())
            .sum::<usize>(),
        800
    );
    for (index, part) in parts.iter().enumerate() {
        assert_eq!(part["cursor"], parts[0]["cursor"]);
        assert_eq!(part["final"], index == parts.len() - 1);
        assert!(encode(part).len() <= NOTICE_BOUND);
    }
    vector(WatchOp::FleetStatus, "split", &json!(parts));
    rig.module.shutdown().await;
}

fn fleet_status_vector(case: &str, value: &Value) {
    let mut captured = value.clone();
    placeholders(&mut captured);
    counters_neutral(&mut captured);
    captured["token"] = json!("opaque-view-token");
    if std::env::var("PHONE_WATCH_PRINT_VECTORS").as_deref() == Ok("1") {
        println!(
            "FLEET_STATUS_VECTOR {case} {}",
            serde_json::to_string(&captured).unwrap()
        );
        return;
    }
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join(format!("../../test-vectors/fleet-status-v1/{case}.json"));
    if std::env::var_os("UPDATE_PROJECT_INFORMATION_VECTORS").is_some() {
        std::fs::write(
            &path,
            format!("{}\n", serde_json::to_string_pretty(&captured).unwrap()),
        )
        .unwrap();
        return;
    }
    let stored: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(
        captured,
        stored,
        "{} drifted from the handler",
        path.display()
    );
}

mod fleet_watch_vector_tests;
mod harness_switch_tests;
mod read_input_contract;
use read_input_contract::reads_outside;

async fn ingest(rig: &Rig, event: Value) {
    use prefrontal_core_module::manager_runtime::HarnessIngressSource::LlmRunner;
    let (event, state) = (serde_json::from_value(event).unwrap(), rig.state());
    let ingested = state.manager.ingest_canonical_event(event, LlmRunner);
    ingested.await.expect("core ingests the runner observation");
}

// ----- event wakes -------------------------------------------------------

#[tokio::test]
async fn manager_progress_is_quiet_but_served_fleet_changes_emit_once() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut rig = Rig::start(handler, head.route_origin_path.clone()).await;
    let state = rig.state();
    let placement: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    state
        .store
        .replace_agent_placement(&serde_json::from_value(placement["placement"].clone()).unwrap())
        .unwrap();
    raw_sql(&rig, "INSERT INTO manager_task(background_task_id,status_snapshot,time_created,time_updated) VALUES('watch-progress','running',1,1);");
    let phone = rig.phone(182).await;
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");
    let before = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    let seq = state.store.change_feed().current_seq();
    state
        .store
        .set_task_substrate_run_json("watch-progress", Some("{\"last_active_status_at\":10}"), 10)
        .unwrap();
    assert!(state.store.change_feed().current_seq() > seq);
    let after = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    assert_eq!(before["agents"], after["agents"]);
    rig.quiet(phone, corr, Duration::from_millis(2200)).await;

    record_user_ask(&state, "ask-visible-to-fleet", "ses_caller");
    let changed = rig.next(phone, corr).await.notice();
    assert_eq!(changed["agents"].as_array().unwrap().len(), 1, "{changed}");
    let patch = &changed["agents"][0];
    assert_eq!(
        patch
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["agentId", "pendingAskCount", "latestActivityMs"])
    );
    let fresh = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    assert_eq!(fresh["token"], changed["cursor"]);
    assert_ne!(changed["cursor"], after["token"]);
    rig.quiet(phone, corr, Duration::from_millis(2200)).await;
    rig.module.shutdown().await;
}

#[tokio::test]
async fn fleet_watch_emits_lane_state_and_running_work_changes() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut rig = Rig::start(handler, head.route_origin_path.clone()).await;
    let state = rig.state();
    let placement: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    state
        .store
        .replace_agent_placement(&serde_json::from_value(placement["placement"].clone()).unwrap())
        .unwrap();
    let owner = RoomIdentity::new("opencode", "ses_caller");
    let result = state.store.board_owner_update(&owner, &serde_json::from_value(json!({
        "ops":[{"op":"lane","lane":{"title":"Fleet watch","status":"Working","items":[{"text":"Ship","state":"active"}]}}],"now":2000
    })).unwrap()).unwrap();
    assert_eq!(result.refused_count, 0);
    let phone = rig.phone(184).await;
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let first = rig.next(phone, corr).await.notice();
    assert_eq!(first["kind"], "resync");
    let result = state
        .store
        .board_owner_update(
            &owner,
            &serde_json::from_value(json!({
                "ops":[{"op":"item","lane":"Fleet watch","item":"Ship","state":"done"}],"now":3000
            }))
            .unwrap(),
        )
        .unwrap();
    assert_eq!(result.refused_count, 0);
    let changed = rig.next(phone, corr).await.notice();
    assert_eq!(changed["kind"], "changes");
    assert_eq!(changed["agents"].as_array().unwrap().len(), 1);
    let row = &changed["agents"][0];
    assert_eq!(
        row.as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["agentId", "board"])
    );
    assert_eq!(row["board"]["lanes"][0]["active"], 0);
    assert_eq!(row["board"]["lanes"][0]["done"], 1);
    let agent = row["agentId"].as_str().unwrap();
    state
        .store
        .record_agent_sidekick_request("fleet-watch-sidekick", agent, "Read", None, "Read", 4000)
        .unwrap();
    let started = rig.next(phone, corr).await.notice();
    assert_eq!(started["agents"][0]["agentId"], agent);
    assert_eq!(started["agents"][0]["work"]["sidekicks"], 1);
    assert_eq!(started["agents"][0].as_object().unwrap().len(), 2);
    state
        .store
        .finish_agent_sidekick_work("fleet-watch-sidekick", "answered", 5000)
        .unwrap();
    let ended = rig.next(phone, corr).await.notice();
    assert_eq!(ended["agents"][0]["work"]["sidekicks"], 0);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn fleet_watch_wakes_on_a_session_activity_change_without_a_store_commit() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let root = head.route_origin_path.clone();
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    let placement: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    state
        .store
        .replace_agent_placement(&serde_json::from_value(placement["placement"].clone()).unwrap())
        .unwrap();
    let phone = rig.phone(133).await;
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let first = rig.next(phone, corr).await.notice();
    assert_eq!(first["kind"], "resync");
    rig.quiet(phone, corr, Duration::from_millis(2500)).await;
    let seq = state.store.change_feed().current_seq();
    // The resident session reports a turn starting.
    ingest(
        &rig,
        json!({"type": "session_activity", "sessionID": "ses_caller"}),
    )
    .await;
    let notice = rig.next(phone, corr).await.notice();
    let row = &notice["agents"][0];
    assert_eq!(row["activity"], "busy", "{notice}");
    assert_eq!(
        row.as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["agentId", "activity", "activityAtMs"])
    );
    // Activity changes reached the watch without any store commit.
    assert_eq!(state.store.change_feed().current_seq(), seq);
    assert_ne!(notice["cursor"], first["cursor"]);
    let read = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    assert_eq!(read["token"], notice["cursor"]);
    ingest(
        &rig,
        json!({"type":"turn_ended", "sessionID":"ses_caller", "stop_reason":"stop"}),
    )
    .await;
    let idle = rig.next(phone, corr).await.notice();
    assert_eq!(idle["agents"][0]["agentId"], row["agentId"]);
    assert_eq!(idle["agents"][0]["activity"], "idle");
    assert_ne!(idle["cursor"], read["token"]);
    assert_eq!(state.store.change_feed().current_seq(), seq);
    rig.module.shutdown().await;
}

fn dnd_status_vector(value: &Value, deadlines: &[i64]) {
    let mut captured = value.clone();
    placeholders(&mut captured);
    dnd_deadlines(&mut captured, deadlines);
    captured["token"] = json!("opaque-view-token");
    counters_neutral(&mut captured);
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/fleet-status-v1/response.dnd-three-layers-active.json");
    if std::env::var("DND_PHONE_WRITE_VECTORS").as_deref() == Ok("1") {
        std::fs::write(
            path,
            format!("{}\n", serde_json::to_string(&captured).unwrap()),
        )
        .unwrap();
    } else {
        let stored: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(
            captured,
            stored,
            "{} drifted from the handler",
            path.display()
        );
    }
}

mod move_hold_vectors;
use move_hold_vectors::dnd_deadlines;

#[tokio::test]
async fn dnd_phone_user_controls_and_committed_partial_and_full_expiry_wake_the_fleet() {
    use prefrontal_core_store::inbox::DndLayerKey;
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut rig = Rig::start(handler, head.route_origin_path).await;
    let state = rig.state();
    let placement: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    state
        .store
        .replace_agent_placement(&serde_json::from_value(placement["placement"].clone()).unwrap())
        .unwrap();
    let phone = rig.phone(185).await;
    let initial = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    let agent = initial["agents"][0]["agentId"].as_str().unwrap().to_owned();
    let spoofed = rig.spoofed_phone(186).await;
    let unauthenticated = rig.unauthenticated(187).await;
    let head_route = rig
        .bind(
            188,
            "opencode",
            "ses_caller",
            Principal::Direct,
            head.scope.clone(),
        )
        .await;
    let now = now_ms();
    let deadlines = [now + 60_000, now + 120_000, now + 180_000];
    for route in [spoofed, unauthenticated, head_route] {
        for (method, params) in [
            (
                "dnd.set",
                json!({"scope":{"kind":"fleet"},"until_ms":deadlines[0]}),
            ),
            ("dnd.clear", json!({"scope":{"kind":"fleet"}})),
        ] {
            let code = rig.read(route, method, params).await.unwrap_err();
            assert!(
                matches!(
                    code.as_str(),
                    "operator_required" | "carrier_op_not_permitted" | "operator_carrier_required"
                ),
                "{code}"
            );
        }
    }
    assert!(state.store.inbox_dnd_layers().unwrap().is_empty());
    for method in ["dnd.set", "dnd.clear"] {
        assert!(crate::served_operations()
            .iter()
            .any(|op| op.name == method && op.kind == ManagementOperationKind::Mutate));
    }
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let first = rig.next(phone, corr).await.notice();
    assert_eq!(first["kind"], "resync");
    assert!(first["agents"][0].get("dnd_layers").is_none());
    let agent_params = json!({"scope":{"kind":"agent","agent_id":agent},"until_ms":deadlines[1]});
    assert_eq!(
        rig.read(phone, "dnd.set", agent_params).await.unwrap()["ok"],
        true
    );
    let set = rig.next(phone, corr).await.notice();
    assert_eq!(set["kind"], "changes");
    assert_eq!(
        set["agents"],
        json!([{"agentId":agent,"dnd_until_ms":deadlines[1],"dnd_layers":[{"layer":"user_agent","until_ms":deadlines[1]}]}])
    );
    let mut sample = set.clone();
    dnd_deadlines(&mut sample, &deadlines);
    vector(WatchOp::FleetStatus, "dnd-set", &sample);
    rig.read(
        phone,
        "dnd.clear",
        json!({"scope":{"kind":"agent","agent_id":agent}}),
    )
    .await
    .unwrap();
    let cleared = rig.next(phone, corr).await.notice();
    assert_eq!(
        cleared["agents"],
        json!([{"agentId":agent,"dnd_layers":null,"dnd_until_ms":null}])
    );
    vector(WatchOp::FleetStatus, "dnd-clear", &cleared);
    rig.read(
        phone,
        "dnd.set",
        json!({"scope":{"kind":"agent","agent_id":agent},"until_ms":deadlines[1]}),
    )
    .await
    .unwrap();
    rig.next(phone, corr).await.notice();
    rig.read(
        phone,
        "dnd.set",
        json!({"scope":{"kind":"fleet"},"until_ms":deadlines[0]}),
    )
    .await
    .unwrap();
    rig.next(phone, corr).await.notice();
    state
        .store
        .inbox_dnd_set(&DndLayerKey::AgentSelf(agent.clone()), deadlines[2], now)
        .unwrap()
        .unwrap();
    let three = rig.next(phone, corr).await.notice();
    assert_eq!(
        three["agents"][0]["dnd_layers"].as_array().unwrap().len(),
        3
    );
    let full = rig
        .read(phone, "fleet.status", json!({"token":initial["token"]}))
        .await
        .unwrap();
    assert_ne!(full["token"], initial["token"]);
    assert_eq!(full["agents"][0]["dnd_until_ms"], deadlines[2]);
    assert_eq!(full["agents"][0]["dnd_layers"].as_array().unwrap().len(), 3);
    assert!(full["agents"][0].get("snoozed_until_ms").is_none());
    assert!(full["agents"][0].get("snooze_remaining_ms").is_none());
    dnd_status_vector(&full, &deadlines);
    // Only the committed expiry changes the row. A partial expiry must
    // publish a patch even when the latest deadline is unchanged.
    state.store.inbox_dnd_commit_expiries(deadlines[0]).unwrap();
    let partial = rig.next(phone, corr).await.notice();
    assert_eq!(
        partial["agents"],
        json!([{"agentId":agent,"dnd_layers":[
            {"layer":"user_agent","until_ms":deadlines[1]},
            {"layer":"agent_self","until_ms":deadlines[2]}
        ]}])
    );
    let mut sample = partial.clone();
    dnd_deadlines(&mut sample, &deadlines);
    vector(WatchOp::FleetStatus, "dnd-partial-expiry", &sample);
    let partial_read = rig
        .read(phone, "fleet.status", json!({"token":full["token"]}))
        .await
        .unwrap();
    assert_ne!(partial_read["token"], full["token"]);
    rig.read(
        phone,
        "dnd.clear",
        json!({"scope":{"kind":"agent","agent_id":agent}}),
    )
    .await
    .unwrap();
    let remaining = rig.next(phone, corr).await.notice();
    assert_eq!(
        remaining["agents"],
        json!([{"agentId":agent,"dnd_layers":[{"layer":"agent_self","until_ms":deadlines[2]}]}])
    );
    state.store.inbox_dnd_commit_expiries(deadlines[2]).unwrap();
    let expired = rig.next(phone, corr).await.notice();
    assert_eq!(
        expired["agents"],
        json!([{"agentId":agent,"dnd_layers":null,"dnd_until_ms":null}])
    );
    vector(WatchOp::FleetStatus, "dnd-full-expiry", &expired);
    let ended = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    assert!(ended["agents"][0].get("dnd_layers").is_none());
    assert!(ended["agents"][0].get("dnd_until_ms").is_none());
    let move_until = now_ms() + 60_000;
    let move_scope = json!({"kind":"agent_move","agent_id":agent});
    assert_eq!(
        rig.read(
            phone,
            "dnd.set",
            json!({"scope":move_scope,"until_ms":move_until}),
        )
        .await
        .unwrap()["ok"],
        true
    );
    let moving = rig.next(phone, corr).await.notice();
    assert_eq!(moving["kind"], "changes");
    assert_eq!(
        moving["agents"],
        json!([{"agentId":agent,"dnd_until_ms":move_until,"dnd_layers":[{"layer":"move_hold","until_ms":move_until,
            "held_by":[{"claim":"person","until_ms":move_until}]}]}])
    );
    let mut sample = moving.clone();
    dnd_deadlines(&mut sample, &[move_until]);
    vector(WatchOp::FleetStatus, "dnd-move-hold-set", &sample);
    assert_eq!(
        rig.read(phone, "dnd.clear", json!({"scope":move_scope}))
            .await
            .unwrap()["cleared"],
        true
    );
    let moved = rig.next(phone, corr).await.notice();
    assert_eq!(moved["kind"], "changes");
    assert_ne!(moved["cursor"], moving["cursor"]);
    assert_eq!(
        moved["agents"],
        json!([{"agentId":agent,"dnd_layers":null,"dnd_until_ms":null}])
    );
    vector(WatchOp::FleetStatus, "dnd-move-hold-clear", &moved);
    rig.module.shutdown().await;
}

// ----- slow consumer and health ------------------------------------------

#[tokio::test]
async fn a_slow_fleet_reader_receives_one_merged_patch() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let mut rig = Rig::start(handler, head.route_origin_path.clone()).await;
    let state = rig.state();
    let placement: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    state
        .store
        .replace_agent_placement(&serde_json::from_value(placement["placement"].clone()).unwrap())
        .unwrap();
    state.manager.fleet_view().refresh_now().await;
    let phone = rig.phone(143).await;
    let release = stall_emits(phone.channel);
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    rig.quiet(phone, corr, Duration::from_millis(300)).await;
    for index in 0..3 {
        record_user_ask(&state, &format!("ask-fleet-slow-{index}"), "ses_caller");
        state.manager.fleet_view().refresh_now().await;
    }
    let _ = release.send(true);
    let baseline = rig.next(phone, corr).await.notice();
    assert_eq!(baseline["kind"], "resync");
    assert_eq!(baseline["agents"][0]["pendingAskCount"], 0);
    let merged = rig.next(phone, corr).await.notice();
    assert_eq!(merged["kind"], "changes");
    assert_eq!(merged["agents"].as_array().unwrap().len(), 1);
    assert_eq!(merged["agents"][0]["pendingAskCount"], 3);
    assert!(merged["agents"][0].get("board").is_none());
    assert_eq!(
        merged["cursor"],
        state.manager.fleet_view().snapshot().token()
    );
    rig.quiet(phone, corr, Duration::from_millis(700)).await;
    rig.module.shutdown().await;
}

#[tokio::test]
async fn a_stalled_watch_parks_only_itself_and_resyncs_when_it_resumes() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let stalled = rig.phone(141).await;
    let fast = rig.phone(142).await;
    let stalled_corr = rig
        .send(stalled, "ask.watch_pending_for_user", json!({}))
        .await;
    rig.next(stalled, stalled_corr).await.notice();
    let fast_corr = rig
        .send(fast, "ask.watch_pending_for_user", json!({}))
        .await;
    rig.next(fast, fast_corr).await.notice();
    let release = stall_emits(stalled.channel);
    let emit_started = Arc::clone(
        &STALLED_CHANNELS
            .lock()
            .unwrap()
            .get(&stalled.channel)
            .unwrap()
            .started,
    );
    // One changed row plus its id fits; the next changed row plus both
    // ids exceeds NOTICE_BOUND. Two commits suffice to force a resync,
    // while the ids alone remain within NOTICE_BOUND. They also keep the
    // fast watch's notice over 128 KiB after the stalled watch is cancelled.
    let request_ids = ["a", "b"].map(|letter| letter.repeat(NOTICE_BOUND / 3));
    let feed = state.store.change_feed();
    let mut committed_in = Duration::ZERO;
    for (index, request_id) in request_ids.iter().enumerate() {
        if index == 1 {
            // Observe the emit actually parking before the second write.
            // Acquiring the writer while it is parked proves the emit
            // does not retain the store lock; only this guard releases it.
            emit_started.notified().await;
            let writer = state
                .store
                .hold_writer_for_test("phone_watch.stalled_emit_writer_probe");
            drop(writer);
        }
        let input: prefrontal_core::ask::types::RecordAskInput = serde_json::from_value(json!({
            "requestID": request_id, "recipientKind": "user",
            "askerSessionID": "ses_a", "question": "Proceed?", "askedAt": 1000
        }))
        .unwrap();
        let seq = feed.current_seq();
        let started = std::time::Instant::now();
        state.store.record(&input).unwrap();
        committed_in += started.elapsed();
        assert_eq!(feed.current_seq() - seq, 1, "one commit per ask");
    }
    assert!(
        !*release.borrow(),
        "commits must finish before releasing emit"
    );
    assert_eq!(release.receiver_count(), 2, "the emit must remain parked");
    eprintln!(
        "{} ask commits with a stalled watch took {committed_in:?}",
        request_ids.len()
    );
    // The fast watch keeps receiving, ordinary reads answer, health is ok.
    rig.next(fast, fast_corr).await.notice();
    assert!(rig
        .read(fast, "rooms.list_for_user", json!({}))
        .await
        .is_ok());
    assert_eq!(
        state.manager.domain_health().status,
        subc_client_rs::HealthStatus::Ok,
        "{:?}",
        state.manager.domain_health().detail
    );
    // The fast watch has proved it can make progress independently. Drain
    // it through StreamEnd before checking silence: next_within's timeout
    // can otherwise discard a partially read fast-watch frame, leaving the
    // stand-in daemon in the middle of its body on the next read.
    rig.cancel(fast, fast_corr).await;
    assert!(matches!(rig.next(fast, fast_corr).await, Reply::End));
    rig.quiet(stalled, stalled_corr, Duration::from_millis(1500))
        .await;
    // Resumed: the notice that was stalled, then a resync, because the
    // changes since outgrew one notice and were discarded rather than kept.
    let _ = release.send(true);
    let first = rig.next(stalled, stalled_corr).await.notice();
    assert_eq!(first["kind"], "changes", "the first ask fits one notice");
    let mut next = first;
    if next["kind"] == "changes" {
        next = rig.next(stalled, stalled_corr).await.notice();
    }
    assert_eq!(next["kind"], "resync", "{next}");
    // Observe the post-cancel write on another live watch too, but read its
    // large ids-bearing notice to completion rather than timing it out.
    let fast_corr = rig
        .send(fast, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(fast, fast_corr).await.notice()["kind"], "resync");
    // After cancel, no further emit starts.
    rig.cancel(stalled, stalled_corr).await;
    assert!(matches!(rig.next(stalled, stalled_corr).await, Reply::End));
    state
        .store
        .record(
            &serde_json::from_value(json!({
                "requestID": "ask-after-cancel", "recipientKind": "user",
                "askerSessionID": "ses_a", "question": "Proceed?", "askedAt": 1000
            }))
            .unwrap(),
        )
        .unwrap();
    let after_cancel = rig.next(fast, fast_corr).await.notice();
    assert_eq!(changed_ids(&after_cancel), vec!["ask-after-cancel"]);
    assert!(encode(&after_cancel).len() > 128 * 1024);
    rig.cancel(fast, fast_corr).await;
    assert!(matches!(rig.next(fast, fast_corr).await, Reply::End));
    assert!(rig
        .next_within(stalled, stalled_corr, Duration::from_millis(2500))
        .await
        .is_none());
    STALLED_CHANNELS.lock().unwrap().clear();
    rig.module.shutdown().await;
}

#[tokio::test]
async fn a_stalled_posts_watch_holds_only_its_cursor_and_then_delivers_every_event_in_order() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let phone = rig.phone(143).await;
    seed_room(&state, "rm_stalled_posts");
    let start = rig
        .read(
            phone,
            "rooms.read_for_user",
            json!({"roomId": "rm_stalled_posts", "sinceSeq": 0}),
        )
        .await
        .unwrap()["servedSeq"]
        .as_i64()
        .unwrap();
    post(&state, "rm_stalled_posts", "first");
    let corr = rig
        .send(
            phone,
            "rooms.posts_watch",
            json!({"roomId": "rm_stalled_posts", "sinceSeq": start}),
        )
        .await;
    assert_eq!(
        rig.next(phone, corr).await.notice()["events"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let release = stall_emits(phone.channel);
    post(&state, "rm_stalled_posts", "while stalled 0");
    // 9,999 more posts in one writer transaction, copied from the one just
    // made, so the backlog builds quickly; the feed reports the commit.
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "WITH RECURSIVE n(k) AS (SELECT 1 UNION ALL SELECT k + 1 FROM n WHERE k < 9999)
                 INSERT INTO room_events (room_id, seq, kind, author_kind, author_harness,
                     author_session_id, body_json, created_at)
                 SELECT e.room_id, e.seq + n.k, e.kind, e.author_kind, e.author_harness,
                     e.author_session_id, json_set(e.body_json, '$.text', 'while stalled ' || n.k),
                     e.created_at + n.k
                 FROM room_events e, n
                 WHERE e.room_id = 'rm_stalled_posts'
                   AND e.seq = (SELECT MAX(seq) FROM room_events WHERE room_id = 'rm_stalled_posts')",
                [],
            )
        })
        .unwrap();
    rig.quiet(phone, corr, Duration::from_millis(1000)).await;
    let _ = release.send(true);
    let mut delivered = Vec::new();
    while delivered.len() < 10_000 {
        let notice = rig.next(phone, corr).await.notice();
        for event in notice["events"].as_array().unwrap() {
            delivered.push(event["seq"].as_i64().unwrap());
        }
    }
    assert_eq!(delivered.len(), 10_000);
    assert!(
        delivered.windows(2).all(|pair| pair[1] == pair[0] + 1),
        "in order, no gap or repeat"
    );
    STALLED_CHANNELS.lock().unwrap().clear();
    rig.module.shutdown().await;
}

#[tokio::test]
async fn health_stays_ok_with_thirty_two_watches_open_past_the_wedged_threshold() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let first = rig.phone(151).await;
    let second = rig.phone(152).await;
    let stalled_corr = rig.send(second, "rooms.watch_for_user", json!({})).await;
    rig.next(second, stalled_corr).await.notice();
    let _release = stall_emits(second.channel);
    for _ in 1..MAX_OPEN_WATCHES {
        let corr = rig.send(first, "rooms.watch_for_user", json!({})).await;
        rig.next(first, corr).await.notice();
    }
    // One watch is now stalled in its emit.
    seed_room(&state, "rm_health");
    let allowance = prefrontal_core_module::request_liveness::DEFAULT_STUCK_ALLOWANCE_MS;
    state
        .manager
        .request_liveness()
        .backdate_all_for_test(allowance + 2_000);
    assert_eq!(
        rig.handler.inner.phone_watches.open_count(),
        MAX_OPEN_WATCHES
    );
    assert!(state.manager.request_liveness().oldest_overdue().is_none());
    let report = state.manager.domain_health();
    assert_eq!(
        report.status,
        subc_client_rs::HealthStatus::Ok,
        "{:?}",
        report.detail
    );
    STALLED_CHANNELS.lock().unwrap().clear();
    rig.module.shutdown().await;
}

// ----- merge rule --------------------------------------------------------

mod pending_ask_window_tests;
mod room_posts_cost_tests;
mod room_watch_open_tests;
mod snapshot_replay_tests;

/// The phone's side of the snapshot envelope, as the merge rule states it:
/// rows keep the higher version per id, a resync with a new incarnation
/// discards everything of the old one. The notice's `ids` field drops absent
/// held ids only when their version is below the notice's `asOf` sequence.
#[derive(Default)]
struct PhoneModel {
    incarnation: Option<String>,
    cursor: Value,
    rows: BTreeMap<String, (Value, u64)>,
}

impl PhoneModel {
    fn keep(&mut self, id: String, row: Value, version: u64) {
        match self.rows.get(&id) {
            Some((_, held)) if *held >= version => {}
            _ => {
                self.rows.insert(id, (row, version));
            }
        }
    }

    /// A resync notice followed by the phone's one full read.
    fn resync(&mut self, notice: &Value, full_read: &Value) {
        let incarnation = notice["cursor"]["incarnation"]
            .as_str()
            .unwrap()
            .to_string();
        if self.incarnation.as_deref() != Some(incarnation.as_str()) {
            self.rows.clear();
            self.incarnation = Some(incarnation);
        }
        self.cursor = notice["cursor"].clone();
        let seq = notice["asOf"]["seq"].as_u64().unwrap();
        let mut listed = BTreeSet::new();
        for row in full_read.as_array().unwrap() {
            let id = SnapshotKind::Asks.id_of(row).unwrap();
            listed.insert(id.clone());
            self.keep(id, served_row(row), row["asOf"]["seq"].as_u64().unwrap());
        }
        self.rows
            .retain(|id, (_, version)| listed.contains(id) || *version >= seq);
    }

    fn changes(&mut self, notice: &Value) {
        assert_eq!(
            notice["cursor"]["incarnation"].as_str(),
            self.incarnation.as_deref()
        );
        for entry in notice["changed"].as_array().unwrap() {
            let id = SnapshotKind::Asks.id_of(&entry["row"]).unwrap();
            self.keep(id, entry["row"].clone(), entry["version"].as_u64().unwrap());
        }
        self.cursor = notice["cursor"].clone();
        let seq = notice["asOf"]["seq"].as_u64().unwrap();
        let ids: BTreeSet<String> = serde_json::from_value(notice["ids"].clone()).unwrap();
        self.rows
            .retain(|id, (_, version)| ids.contains(id) || *version >= seq);
    }

    /// The pending asks the phone shows: held rows not yet resolved.
    fn pending(&self) -> BTreeMap<String, Vec<u8>> {
        self.rows
            .iter()
            .filter(|(_, (row, _))| {
                ["answeredAt", "canceledAt", "autoProceededAt"]
                    .iter()
                    .all(|field| row.get(*field).is_none_or(Value::is_null))
            })
            .map(|(id, (row, _))| (id.clone(), encode(row)))
            .collect()
    }
}

fn read_pending(read: &Value) -> BTreeMap<String, Vec<u8>> {
    read.as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                SnapshotKind::Asks.id_of(row).unwrap(),
                encode(&served_row(row)),
            )
        })
        .collect()
}

async fn apply(rig: &mut Rig, route: RouteHandle, model: &mut PhoneModel, notice: &Value) {
    if notice["kind"] == "resync" {
        let read = rig
            .read(route, "ask.list_pending_for_user", json!({}))
            .await
            .unwrap();
        model.resync(notice, &read);
    } else {
        model.changes(notice);
    }
}

#[tokio::test]
async fn a_phone_applying_the_merge_rule_through_random_commits_matches_a_fresh_read() {
    let mut rig = Rig::new().await;
    let state = rig.state();
    let phone = rig.phone(161).await;
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    let mut model = PhoneModel::default();
    let first = rig.next(phone, corr).await.notice();
    apply(&mut rig, phone, &mut model, &first).await;
    // A small deterministic generator: record, answer, clear or cancel.
    let mut seed: u64 = 0x5eed;
    let mut next = move |bound: u64| {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed % bound
    };
    let mut recorded = 0u64;
    for step in 0..250 {
        match next(4) {
            0 | 1 => {
                record_user_ask(&state, &format!("ask-random-{recorded:04}"), "ses_a");
                recorded += 1;
            }
            2 if recorded > 0 => {
                let id = format!("ask-random-{:04}", next(recorded));
                let _ = state.store.persist_answer(&id, "yes", 2000 + step);
            }
            _ if recorded > 0 => {
                let id = format!("ask-random-{:04}", next(recorded));
                reopen_ask(&rig, &id);
            }
            _ => {}
        }
        // Spread the commits over several evaluations.
        tokio::time::sleep(Duration::from_millis(3)).await;
    }
    // The phone applies the notices in arrival order. They are read once
    // the commits are done: the stand-in daemon's frame reader is not safe
    // to cancel mid-frame, so polling it with a short timeout while frames
    // stream could cut one in half. Once quiet, the phone's model equals a
    // fresh full read.
    while let Some(reply) = rig
        .next_within(phone, corr, Duration::from_millis(2500))
        .await
    {
        if let Reply::Notice(notice, _) = reply {
            apply(&mut rig, phone, &mut model, &notice).await;
        }
    }
    let read = rig
        .read(phone, "ask.list_pending_for_user", json!({}))
        .await
        .unwrap();
    assert_eq!(model.pending(), read_pending(&read));
    rig.module.shutdown().await;
}

#[tokio::test]
async fn after_a_restart_the_phone_discards_old_versions_and_shows_the_new_state_at_once() {
    // Before the restart: the phone holds rows at high versions.
    let mut before = Rig::new().await;
    let state = before.state();
    let phone = before.phone(171).await;
    let corr = before
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    let mut model = PhoneModel::default();
    let first = before.next(phone, corr).await.notice();
    apply(&mut before, phone, &mut model, &first).await;
    record_user_ask(&state, "ask-restart", "ses_a");
    for index in 0..50 {
        record_user_ask(&state, &format!("ask-filler-{index:03}"), "ses_b");
    }
    while let Some(reply) = before
        .next_within(phone, corr, Duration::from_millis(2500))
        .await
    {
        if let Reply::Notice(notice, _) = reply {
            apply(&mut before, phone, &mut model, &notice).await;
        }
    }
    // Observation versions are independent of the number of store commits.
    // Advance the read clock to exercise a genuinely high pre-restart version.
    for _ in 0..50 {
        before
            .read(phone, "ask.list_pending_for_user", json!({}))
            .await
            .unwrap();
    }
    reopen_ask(&before, "ask-restart");
    state
        .store
        .persist_answer("ask-restart", "before restart", 8000)
        .unwrap();
    let high = before.next(phone, corr).await.notice();
    apply(&mut before, phone, &mut model, &high).await;
    let held_version = model.rows["ask-restart"].1;
    assert!(held_version >= 50, "{held_version}");
    let old_cursor = model.cursor.clone();
    assert!(cursor_seq(&json!({"cursor": old_cursor})) >= 50);
    before.module.shutdown().await;

    // The restarted core: a new incarnation whose counter starts again.
    let mut after = Rig::new().await;
    let state = after.state();
    record_user_ask(&state, "ask-restart", "ses_a");
    let phone = after.phone(172).await;
    let corr = after
        .send(
            phone,
            "ask.watch_pending_for_user",
            json!({"cursor": old_cursor}),
        )
        .await;
    let resync = after.next(phone, corr).await.notice();
    assert_eq!(resync["kind"], "resync", "{resync}");
    assert_ne!(
        resync["cursor"]["incarnation"].as_str(),
        model.incarnation.as_deref()
    );
    apply(&mut after, phone, &mut model, &resync).await;
    // A change at a low version shows at once, despite the old high version.
    state
        .store
        .persist_answer("ask-restart", "after restart", 9000)
        .unwrap();
    let terminal = after.next(phone, corr).await.notice();
    assert!(terminal["changed"][0]["version"].as_u64().unwrap() < held_version);
    apply(&mut after, phone, &mut model, &terminal).await;
    assert!(model.pending().is_empty(), "{:?}", model.pending().keys());
    let read = after
        .read(phone, "ask.list_pending_for_user", json!({}))
        .await
        .unwrap();
    assert_eq!(model.pending(), read_pending(&read));
    after.module.shutdown().await;
}

// ----- residence rotation and the owner-answer path ---------------------

#[tokio::test]
async fn rotating_an_agents_residence_keeps_its_board_watch_key() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let root = head.route_origin_path.clone();
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    let agent = board_agent(&state);
    let post = |caller: &RoomIdentity, text: &str, send_id: &str| {
        let status = json!({"lane":"status","kind":"status","blockId":"status.main","props":{"text":text},"sendId":send_id});
        let block = serde_json::from_value(status).unwrap();
        state.store.board_owner_post(caller, &block).unwrap();
    };
    post(
        &RoomIdentity::new("opencode", "ses_caller"),
        "Before the move",
        "before-rotation",
    );
    let phone = rig.phone(181).await;
    let boards = rig
        .send(phone, "board.versions_watch", json!({"agentIds": [agent]}))
        .await;
    let full = rig.next(phone, boards).await.notice();
    assert_eq!(full["boards"][0]["agentId"], agent, "{full}");
    assert!(full["boards"][0].get("session").is_none(), "{full}");
    // Moving the residence changes owner authority, not the board key.
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent SET residence_address_json =
                     json_set(residence_address_json, '$.session', 'ses_rotated')
                 WHERE agent_id = ?1",
                [&agent],
            )
        })
        .unwrap();
    let previous = RoomIdentity::new("opencode", "ses_caller");
    let current = RoomIdentity::new("opencode", "ses_rotated");
    assert!(!state.store.board_caller_is_primary(&previous).unwrap());
    assert!(state.store.board_caller_is_primary(&current).unwrap());
    let board = rig
        .read(phone, "board.state", json!({"agentId":agent}))
        .await
        .unwrap();
    assert_eq!(board["blocks"][0]["props"]["text"], "Before the move");
    assert_eq!(board["version"], full["boards"][0]["version"]);
    rig.quiet(phone, boards, Duration::from_millis(2200)).await;
    post(&current, "After the move", "after-rotation");
    let hint = rig.next(phone, boards).await.notice();
    assert_eq!(hint["boards"][0]["agentId"], json!(agent), "{hint}");
    assert!(hint["boards"][0].get("session").is_none(), "{hint}");
    assert_ne!(hint["boards"][0]["version"], board["version"]);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn an_answer_through_the_spec_owner_answer_path_sends_the_terminal_record() {
    use prefrontal_core_store::{
        InsertSpecDecisionInput, SpecDecisionKind, OWNER_LOOP_ANSWER_RULING_SOURCE,
    };
    let mut rig = Rig::new().await;
    let state = rig.state();
    let phone = rig.phone(191).await;
    record_user_ask(&state, "ask-owner-loop", "ses_a");
    // A spec decision belongs to a campaign row.
    {
        state
            .store
            .seed_spec_campaign(
                &prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
                    campaign_id: "ct_owner_loop".to_string(),
                    caller_kind: "task".to_string(),
                    caller_session: Some("parent".to_string()),
                    caller_directory: "/tmp/project".to_string(),
                    prompt_json: "{}".to_string(),
                    resolved_scope_json: "{}".to_string(),
                    roster_json: "[]".to_string(),
                    selection_mode: "roster".to_string(),
                    effective_config_json: None,
                    available_models_json: "[]".to_string(),
                    exclude_route_keys_json: "[]".to_string(),
                    subscription_keys_json: "[]".to_string(),
                    caller_provider_id: "provider".to_string(),
                    panel_context: None,
                    caller_harness: None,
                    caller_identity: Some(prefrontal_core_store::ProjectIdentitySnapshot {
                        origin_dir: "/tmp/project".to_string(),
                        project_id: "fixture-project".into(),
                        provisional: false,
                        provisional_since: None,
                    }),
                },
                1_800_000_000_000,
            )
            .unwrap();
    }
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");
    state
        .store
        .consume_spec_owner_answer_with_ruling(
            &InsertSpecDecisionInput {
                campaign_id: "ct_owner_loop".into(),
                round_index: 0,
                kind: SpecDecisionKind::OwnerAnswer,
                verdict: None,
                trigger: None,
                trajectory_json: "[]".into(),
                novelty_rate: None,
                chair_supply_ids_json: "[]".into(),
                section_citations_json: "[]".into(),
                payload_text: "Proceed".into(),
                actor: "owner".into(),
                created_at_ms: 1_800_000_005_000,
            },
            "ask-owner-loop",
            "Proceed",
            Some("owner"),
            1_800_000_005_000,
            None,
            OWNER_LOOP_ANSWER_RULING_SOURCE,
        )
        .unwrap();
    let terminal = rig.next(phone, corr).await.notice();
    assert_eq!(changed_ids(&terminal), vec!["ask-owner-loop".to_string()]);
    assert_eq!(
        terminal["changed"][0]["row"]["answer"], "Proceed",
        "{terminal}"
    );
    assert_eq!(terminal["ids"], json!([]));
    let ask = state.store.get("ask-owner-loop").unwrap().unwrap();
    let mut projected = state.store.ask_wire_projection(&ask).unwrap();
    projected.as_object_mut().unwrap().remove("renudgeAttempts");
    projected.as_object_mut().unwrap().remove("lastRenudgedAt");
    assert_eq!(encode(&projected), encode(&terminal["changed"][0]["row"]));
    rig.module.shutdown().await;
}

#[tokio::test]
async fn stopping_an_agents_residence_sends_its_row_with_no_residence() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let root = head.route_origin_path.clone();
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    let placement: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    state
        .store
        .replace_agent_placement(&serde_json::from_value(placement["placement"].clone()).unwrap())
        .unwrap();
    let phone = rig.phone(201).await;
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let resync = rig.next(phone, corr).await.notice();
    let read = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    let agent = read["agents"][0]["agentId"].as_str().unwrap().to_string();
    assert!(read["agents"][0]["residence"].is_object());
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent SET residence_machine_id = NULL, residence_harness = NULL,
                     residence_address_json = NULL, residence_epoch = NULL, residence_state = NULL
                 WHERE agent_id = ?1",
                [&agent],
            )
        })
        .unwrap();
    let stopped = rig.next(phone, corr).await.notice();
    let entry = &stopped["agents"][0];
    assert_eq!(entry["agentId"], json!(agent), "{stopped}");
    assert!(entry.as_object().unwrap().contains_key("residence"));
    assert!(entry["residence"].is_null(), "{stopped}");
    assert_ne!(stopped["cursor"], resync["cursor"]);
    rig.module.shutdown().await;
}

// ----- registry activation ------------------------------------------------

#[tokio::test]
async fn fleet_watch_waits_out_an_unactivated_registry_and_then_delivers_the_next_change() {
    use prefrontal_core_store::agent_identity_replica::IdentitySnapshot;
    let (handler, head) = session_state_fixture("opencode", true).await;
    let root = head.route_origin_path.clone();
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    let placement: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/agent-registry/fleet-join.json"
    ))
    .unwrap();
    state
        .store
        .replace_agent_placement(&serde_json::from_value(placement["placement"].clone()).unwrap())
        .unwrap();
    let phone = rig.phone(211).await;
    let read = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    let agent = read["agents"][0]["agentId"].as_str().unwrap().to_string();
    // File under the registered bound session, as scoped callers do. That
    // durable binding remains available while the registry is unactivated.
    let session = state
        .store
        .session_scope_for_agent(&agent)
        .unwrap()
        .unwrap()
        .bound_session
        .unwrap();
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    assert_eq!(rig.next(phone, corr).await.notice()["kind"], "resync");

    // The store is cut to the replicated registry, which is not activated yet.
    prefrontal_core_module::identity_test_support::await_first_identity_import(&state.store);
    state.manager.fleet_view().refresh_now().await;
    assert_eq!(
        rig.read(phone, "fleet.status", json!({}))
            .await
            .unwrap_err(),
        "registry_not_activated"
    );
    // Both new and existing watches wait until the view can be served.
    let waiting = rig.send(phone, "fleet.status_watch", json!({})).await;
    rig.quiet(phone, waiting, Duration::from_millis(600)).await;
    record_user_ask(&state, "ask-registry-wake", &session);
    rig.quiet(phone, corr, Duration::from_millis(2500)).await;

    // Activation, as the identity replica's import does it.
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE agent_identity_cutover SET state='import_committed'",
                [],
            )
        })
        .unwrap();
    let snapshot: IdentitySnapshot = serde_json::from_value(json!({
        "incarnation": "0123456789abcdef", "generation": 17, "claims": [],
        "agents": [{
            "agent_id": agent, "name": "Caller", "name_version": 1,
            "name_normalization_version": 1, "tag": "caller", "labels": [], "role": "head",
            "project_id": "pj-caller", "workspace_id": null, "avatar": null,
            "github_identity": null, "status": "live", "merged_into": null,
            "supervisor_agent_id": null, "request_key": null, "created_at_ms": 1,
            "updated_at_ms": 1, "terminal_at_ms": null, "agent_generation": 1
        }],
    }))
    .unwrap();
    let epoch = state.store.begin_agent_identity_sync("fixture").unwrap();
    state
        .store
        .replace_agent_identity_snapshot(&snapshot, epoch, 9000)
        .unwrap();
    state.manager.fleet_view().refresh_now().await;
    assert!(rig.read(phone, "fleet.status", json!({})).await.is_ok());
    assert_eq!(rig.next(phone, waiting).await.notice()["kind"], "resync");
    let activated = rig.next(phone, corr).await.notice();
    assert_eq!(activated["kind"], "changes", "{activated}");
    // The next change is delivered.
    record_user_ask(&state, "ask-registry-active", &session);
    let next = rig.next(phone, corr).await.notice();
    assert_eq!(next["kind"], "changes", "{next}");
    assert_eq!(next["agents"][0]["pendingAskCount"], 2);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn project_information_rows_carry_replica_and_workspace_omits_project() {
    use prefrontal_core_store::agent_identity_replica::IdentitySnapshot;
    use sha2::{Digest, Sha256};
    let mut rig = Rig::new().await;
    let state = rig.state();
    let scratch = prefrontal_core_store::ScratchDir::new("project-information");
    let home = scratch.path().join("z-home");
    let gitlab = scratch.path().join("gitlab");
    let no_remote = scratch.path().join("no-remote");
    let other = scratch.path().join("a-other");
    for (root, origin) in [
        (
            &home,
            Some("https://user:secret@GitHub.COM/example-org/example-project.git"),
        ),
        (
            &gitlab,
            Some("ssh://git@gitlab.example.com:2222/group/subgroup/project.git"),
        ),
        (&no_remote, None),
        (&other, Some("https://github.com/wrong/secondary.git")),
    ] {
        std::fs::create_dir_all(root).unwrap();
        assert!(prefrontal_process::Command::new("git")
            .args(["init", "--quiet"])
            .arg(root)
            .status()
            .unwrap()
            .success());
        if let Some(origin) = origin {
            assert!(prefrontal_process::Command::new("git")
                .arg("-C")
                .arg(root)
                .args(["config", "remote.origin.url", origin])
                .status()
                .unwrap()
                .success());
        }
    }
    let cases = [
        "github",
        "subgroup",
        "no-remote",
        "multi-root",
        "workspace",
        "id-only",
    ];
    let mut agents = Vec::new();
    for index in 0..40 {
        let id = format!("agent_project_{index:02}");
        let project = match index {
            4 => None,
            6 | 7 => Some("pj-multi-root".to_owned()),
            0 | 8.. => Some("pj-github".to_owned()),
            _ => Some(format!("pj-{}", cases[index])),
        };
        raw_sql(&rig, &format!("INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms) VALUES('{id}','Project agent','test','assistant',1,1);"));
        agents.push(json!({
            "agent_id":id,"name":"Project agent","name_version":1,"name_normalization_version":1,
            "tag":"test","labels":[],"role":if index == 4 { "workspace_head" } else if index >= 6 { "hiree" } else { "head" },"project_id":project,"workspace_id":if index == 4 { Some("ws-project-information") } else { None },
            "avatar":null,"github_identity":null,"status":"live","merged_into":null,
            "supervisor_agent_id":if index == 6 || index == 7 { Some("agent_project_03") } else if index >= 8 { Some("agent_project_00") } else { None },"request_key":null,"created_at_ms":1,"updated_at_ms":1,
            "terminal_at_ms":null,"agent_generation":1
        }));
    }
    raw_sql(&rig, "INSERT INTO machine_binding(machine_id,binding_kind,pairing_state) VALUES('project-machine','local','local');");
    for index in 0..=6 {
        let mut address = json!({"session":format!("ses_project_{index:02}")});
        if index == 6 {
            address["project_root"] = json!(home);
        }
        state.store.with_board_write_for_test(|c| c.execute(
            "UPDATE agent SET residence_machine_id='project-machine',residence_harness='broca',residence_state='live',residence_epoch=0,residence_address_json=?1 WHERE agent_id=?2",
            [address.to_string(), format!("agent_project_{index:02}")],
        )).unwrap();
    }
    prefrontal_core_module::identity_test_support::await_first_identity_import(&state.store);
    state
        .store
        .with_board_write_for_test(|c| {
            c.execute(
                "UPDATE agent_identity_cutover SET state='import_committed'",
                [],
            )
        })
        .unwrap();
    let snapshot: IdentitySnapshot = serde_json::from_value(json!({
        "incarnation":"0123456789abcdef","generation":17,"claims":[],"agents":agents
    }))
    .unwrap();
    let epoch = state
        .store
        .begin_agent_identity_sync("project-information")
        .unwrap();
    state
        .store
        .replace_agent_identity_snapshot(&snapshot, epoch, 9000)
        .unwrap();
    let placement = serde_json::from_value(json!({
        "watermark":"17","last_success_ms":9000,"lag_ms":0,"projects":[
            {"project_id":"pj-github","workspace_id":null,"roots":[home]},
            {"project_id":"pj-subgroup","workspace_id":null,"roots":[gitlab]},
            {"project_id":"pj-no-remote","workspace_id":null,"roots":[no_remote]},
            {"project_id":"pj-multi-root","workspace_id":null,"roots":[other,home]}
        ]
    }))
    .unwrap();
    let names = std::collections::BTreeMap::from([
        ("pj-github".into(), "example-project".into()),
        ("pj-subgroup".into(), "Subgroup project".into()),
        ("pj-no-remote".into(), "Local project".into()),
        ("pj-multi-root".into(), "Multi-root project".into()),
    ]);
    state
        .store
        .replace_agent_placement_with_names(&placement, &names)
        .unwrap();
    state.store.with_board_write_for_test(|c| c.execute(
        "INSERT INTO runner_head_binding(agent_id,runner_module,harness,native_session,project_root,model_json,plan_json,plan_identity,created_at_ms,updated_at_ms) VALUES('agent_project_03','runner','opencode','ses_project_03',?1,?2,'{}','plan',1,1)",
        [home.to_string_lossy().as_ref(), r#"{"provider":"example","model":"example"}"#],
    )).unwrap();
    let local_computer = "0123456789abcdef0123456789abcdef";
    let remote_computer = "fedcba9876543210fedcba9876543210";
    for (index, id, name, status) in [
        (0, local_computer, "example-laptop", "held_here"),
        (4, remote_computer, "vm-scratch", "held_elsewhere"),
    ] {
        state
            .store
            .record_entorhinal_residence(
                &prefrontal_core_store::entorhinal_residence::EntorhinalResidence {
                    agent_id: format!("agent_project_{index:02}"),
                    status: status.into(),
                    holder: Some(id.into()),
                    holder_box: Some(id.into()),
                    holder_name: Some(name.into()),
                    epoch: 1,
                    observed_at_ms: 9000,
                },
            )
            .unwrap();
    }
    let view = state.manager.fleet_view();
    let cold = std::time::Instant::now();
    view.refresh_now().await;
    let cold_rebuild = cold.elapsed();
    let phone = rig.phone(241).await;
    let read_start = std::time::Instant::now();
    let fleet = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    let cold_read = read_start.elapsed();
    let warm = std::time::Instant::now();
    view.refresh_now().await;
    let warm_rebuild = warm.elapsed();
    let read_start = std::time::Instant::now();
    let warm_fleet = rig.read(phone, "fleet.status", json!({})).await.unwrap();
    let warm_read = read_start.elapsed();
    assert_eq!(warm_fleet, fleet);
    println!("PROJECT_INFORMATION_TIMING agents=40 cold_rebuild_us={} warm_rebuild_us={} cold_read_us={} warm_read_us={}",
        cold_rebuild.as_micros(), warm_rebuild.as_micros(), cold_read.as_micros(), warm_read.as_micros());
    assert_eq!(fleet["agents"].as_array().unwrap().len(), 40);
    let unbound = &fleet["agents"][7]["project"];
    assert!(unbound.get("repository").is_none());
    let corr = rig.send(phone, "fleet.status_watch", json!({})).await;
    let watch = rig.next(phone, corr).await.notice();
    assert_eq!(watch["kind"], "resync");
    assert_eq!(watch["agents"], fleet["agents"]);
    let mut vectors = std::collections::BTreeMap::new();
    for (index, case) in cases.iter().enumerate() {
        let row = &fleet["agents"][index];
        let id = format!("agent_project_{index:02}");
        assert_eq!(row["agentId"], id);
        let details = rig
            .read(phone, "agent.details", json!({"agentId":id}))
            .await
            .unwrap_or_else(|code| {
                panic!(
                    "agent.details for {id}: {code}; builder: {:?}",
                    prefrontal_core_module::agent_details::build(
                        &state.store,
                        json!({"agentId":id}),
                        1,
                        &Default::default(),
                        &state.manager.installed_packages(),
                    )
                )
            });
        assert_eq!(details.get("project"), row.get("project"));
        let computer = match index {
            0 => Some(json!({"id":local_computer,"name":"example-laptop"})),
            4 => Some(json!({"id":remote_computer,"name":"vm-scratch"})),
            _ => None,
        };
        assert_eq!(row.get("computer"), computer.as_ref(), "fleet: {id}");
        assert_eq!(details.get("computer"), computer.as_ref(), "details: {id}");
        match index {
            4 => assert!(
                row.get("project").is_none(),
                "workspace agent must omit project"
            ),
            5 => assert_eq!(row["project"], json!({"id":"pj-id-only"})),
            _ => {
                assert_eq!(
                    row["project"]["name"],
                    names[row["project"]["id"].as_str().unwrap()]
                );
                assert!(row["project"]["roots"].as_array().unwrap().len() >= 1);
            }
        }
        if index == 0 || index == 3 {
            assert_eq!(
                row["project"]["repository"],
                json!({"host":"github.com","owner":"example-org","name":"example-project"})
            );
        }
        if index == 1 {
            assert_eq!(
                row["project"]["repository"],
                json!({"host":"gitlab.example.com","owner":"group/subgroup","name":"project"})
            );
        }
        if index == 2 {
            assert!(row["project"].get("repository").is_none());
        }
        if index == 3 {
            assert_eq!(row["project"]["roots"], json!([other, home]));
            assert_eq!(row["project"]["working_root"], json!(home), "{case}");
        } else {
            assert!(row["project"].get("working_root").is_none(), "{case}");
        }
        let mut vector =
            json!({"agentId":id,"fleet":row,"details":details,"watch":watch["agents"][index]});
        normalize_project_information_vector_roots(&mut vector, scratch.path().to_str().unwrap());
        assert!(!vector.to_string().contains("secret"));
        vectors.insert(format!("{case}.json"), vector);
    }
    let from_residence = &fleet["agents"][6]["project"];
    assert_eq!(from_residence["repository"]["name"], "example-project");
    assert_eq!(from_residence["working_root"], json!(home));
    state
        .store
        .clear_entorhinal_residence_claims(std::iter::once("agent_project_00"))
        .unwrap();
    let update = rig.next(phone, corr).await.notice();
    assert_eq!(update["kind"], "changes");
    assert_eq!(
        update["agents"],
        json!([{"agentId":"agent_project_00","computer":null}])
    );
    rig.cancel(phone, corr).await;
    rig.module.shutdown().await;
    let update = std::env::var_os("UPDATE_PROJECT_INFORMATION_VECTORS").is_some();
    // A read-only checkout records into PROJECT_INFORMATION_VECTORS_OUTPUT_DIR.
    let root = update
        .then(|| std::env::var_os("PROJECT_INFORMATION_VECTORS_OUTPUT_DIR"))
        .flatten()
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/project-information-v1")
        });
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, value) in vectors {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
        if update {
            std::fs::write(root.join(&name), &bytes).unwrap();
        }
        assert_eq!(
            std::fs::read_to_string(root.join(&name)).unwrap(),
            bytes,
            "{name}"
        );
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())));
    }
    if update {
        std::fs::write(root.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(root.join("SHA256SUMS")).unwrap(),
        sums
    );
}

// ----- op 3 hints from work, task and trigger writes -----------------------

async fn board_watch(rig: &mut Rig, channel: u16, agent: &str) -> (RouteHandle, u64, Value) {
    let phone = rig.phone(channel).await;
    let corr = rig
        .send(phone, "board.versions_watch", json!({"agentIds": [agent]}))
        .await;
    let full = rig.next(phone, corr).await.notice();
    assert_eq!(full["full"], true, "{full}");
    rig.quiet(phone, corr, Duration::from_millis(1500)).await;
    (phone, corr, full)
}

#[tokio::test]
async fn board_versions_watch_hints_a_board_changed_only_through_the_work_table() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let root = head.route_origin_path.clone();
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    let agent = board_agent(&state);
    let (phone, corr, full) = board_watch(&mut rig, 221, &agent).await;
    // Work the board owner claimed: only work_items changes. The feed does
    // not observe work_items; the board-generation trigger on it bumps the
    // owner's counter in the same commit, and that wakes the watch.
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO work_items(id,type,title,status,claimed_by,created_by,created_at,updated_at)
                 VALUES ('wi_board_hint','task','Board-visible work','in_progress','ses_caller','ses_caller',1000,1000)",
                [],
            )
        })
        .unwrap();
    let hint = rig.next(phone, corr).await.notice();
    assert_eq!(hint["boards"][0]["agentId"], json!(agent), "{hint}");
    assert_ne!(hint["boards"][0]["version"], full["boards"][0]["version"]);
    let read = rig
        .read(phone, "board.versions", json!({"agentIds": [agent]}))
        .await
        .unwrap();
    assert_eq!(hint["boards"][0]["version"], read["boards"][0]["version"]);
    rig.module.shutdown().await;
}

#[tokio::test]
async fn board_versions_watch_hints_an_ask_the_answer_delivery_trigger_consumes() {
    let (handler, head) = session_state_fixture("opencode", true).await;
    let root = head.route_origin_path.clone();
    let mut rig = Rig::start(handler, root).await;
    let state = rig.state();
    let agent = board_agent(&state);
    // A user ask from the board owner's session, answered, still undelivered.
    record_user_ask(&state, "ask-board-visible", "ses_caller");
    state
        .store
        .persist_answer("ask-board-visible", "yes", 2000)
        .unwrap();
    let (phone, corr, full) = board_watch(&mut rig, 222, &agent).await;
    // The effect that delivers the answer completes; migration 309's
    // trigger marks the ask consumed. Nothing else is written.
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "INSERT INTO effect_intent (effect_id, effect_type, owner_provider, intent_epoch,
                     payload_json, status, created_at)
                 VALUES ('ask-answer-ask-board-visible', 'ask_answer', 'opencode:provider', 1,
                     '{}', 'sent_pending', 2000)",
                [],
            )
        })
        .unwrap();
    rig.quiet(phone, corr, Duration::from_millis(1500)).await;
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE effect_intent SET status = 'completed', settled_at = 3000, result_json = '{}'
                 WHERE effect_id = 'ask-answer-ask-board-visible'",
                [],
            )
        })
        .unwrap();
    assert_eq!(
        state
            .store
            .get("ask-board-visible")
            .unwrap()
            .unwrap()
            .consumed_at,
        Some(3000),
        "the trigger consumed the ask"
    );
    let hint = rig.next(phone, corr).await.notice();
    assert_ne!(
        hint["boards"][0]["version"], full["boards"][0]["version"],
        "{hint}"
    );
    rig.module.shutdown().await;
}

// ----- a permission revoked with no new event ------------------------------

// ----- writers outside the ask store ----------------------------------------

/// Open the operator's pending-ask watch and let it go quiet; returns the
/// route, request and the counter value it is quiet at.
async fn quiet_ask_watch(rig: &mut Rig, channel: u16) -> (RouteHandle, u64) {
    let phone = rig.phone(channel).await;
    let corr = rig
        .send(phone, "ask.watch_pending_for_user", json!({}))
        .await;
    rig.next(phone, corr).await.notice();
    while rig
        .next_within(phone, corr, Duration::from_millis(1500))
        .await
        .is_some()
    {}
    (phone, corr)
}

fn campaign_fixture(state: &CoreState, campaign_id: &str) {
    state
        .store
        .seed_spec_campaign(
            &prefrontal_core_store::work_graph_fixtures::spec_test::SpecCampaignFixture {
                campaign_id: campaign_id.to_string(),
                caller_kind: "task".to_string(),
                caller_session: Some("parent".to_string()),
                caller_directory: "/tmp/project".to_string(),
                prompt_json: "{}".to_string(),
                resolved_scope_json: "{}".to_string(),
                roster_json: "[]".to_string(),
                selection_mode: "roster".to_string(),
                effective_config_json: None,
                available_models_json: "[]".to_string(),
                exclude_route_keys_json: "[]".to_string(),
                subscription_keys_json: "[]".to_string(),
                caller_provider_id: "provider".to_string(),
                panel_context: None,
                caller_harness: None,
                caller_identity: Some(prefrontal_core_store::ProjectIdentitySnapshot {
                    origin_dir: "/tmp/project".to_string(),
                    project_id: "fixture-project".into(),
                    provisional: false,
                    provisional_since: None,
                }),
            },
            1_800_000_000_000,
        )
        .unwrap();
}

#[tokio::test]
async fn a_campaign_clarification_consumption_without_a_pending_change_is_quiet() {
    use prefrontal_core::campaign::store::CampaignStore;
    use prefrontal_core::campaign::types::{
        RecordClarificationAnswerInput, RecordClarificationAskInput,
    };
    let mut rig = Rig::new().await;
    let state = rig.state();
    campaign_fixture(&state, "ct_clarify_watch");
    // A spec campaign in its clarify phase, as the spec driver leaves it.
    state
        .store
        .with_board_write_for_test(|conn| {
            conn.execute(
                "UPDATE consult SET consult_kind = 'spec', phase = 'clarify', phase_epoch = 7
                 WHERE consult_id = 'ct_clarify_watch'",
                [],
            )?;
            conn.execute(
                "UPDATE campaign SET phase = 'clarify', phase_epoch = 7, clarify_ask_cap = 3
                 WHERE campaign_id = 'ct_clarify_watch'",
                [],
            )
        })
        .unwrap();
    let asked = state
        .store
        .record_clarification_ask(
            &RecordClarificationAskInput {
                campaign_id: "ct_clarify_watch".into(),
                ask_id: "ask-clarify-watch".into(),
                question: "Which scope?".into(),
                context: "clarify".into(),
                parent_session_id: "ses_parent".into(),
                asked_at: 1_800_000_000_100,
            },
            3,
        )
        .unwrap();
    assert_eq!(
        format!("{asked:?}"),
        "Applied",
        "the clarification ask was filed"
    );
    state
        .store
        .persist_answer("ask-clarify-watch", "the narrow one", 1_800_000_000_200)
        .unwrap();
    let (phone, corr) = quiet_ask_watch(&mut rig, 251).await;
    let seq = state.store.change_feed().current_seq();
    let answered = state
        .store
        .record_clarification_answer(&RecordClarificationAnswerInput {
            campaign_id: "ct_clarify_watch".into(),
            ask_id: "ask-clarify-watch".into(),
            answer: "the narrow one".into(),
            now: 1_800_000_000_300,
        })
        .unwrap();
    assert_eq!(format!("{answered:?}"), "Applied");
    assert!(state
        .store
        .get("ask-clarify-watch")
        .unwrap()
        .unwrap()
        .consumed_at
        .is_some());
    assert!(state.store.change_feed().current_seq() > seq);
    // The answered ask was already absent from the pending list before consumption.
    rig.quiet(phone, corr, Duration::from_millis(2200)).await;
    rig.module.shutdown().await;
}

#[tokio::test]
async fn a_paused_worker_consuming_an_answer_without_a_pending_change_is_quiet() {
    use prefrontal_core::ask::store::AskStore;
    use prefrontal_core::manager::store::ManagerTaskStore;
    let mut rig = Rig::new().await;
    let state = rig.state();
    state
        .store
        .record_task(
            &prefrontal_core::manager::task_record::RecordTaskInput {
                background_task_id: "bg_paused_watch".into(),
                parent_session_id: Some("ses_head".into()),
                task_state: Some("running".into()),
                status_snapshot: "running".into(),
                ..Default::default()
            },
            now_ms(),
        )
        .unwrap();
    assert!(state
        .store
        .record_task_pause(
            "bg_paused_watch",
            "ses_head",
            "operator pause",
            None,
            now_ms()
        )
        .unwrap());
    let input: prefrontal_core::ask::types::RecordAskInput = serde_json::from_value(json!({
        "requestID": "ask-paused-worker", "recipientKind": "parent_session",
        "askerSessionID": "ses_worker", "taskID": "bg_paused_watch",
        "parentSessionID": "ses_head", "question": "Continue?", "askedAt": 1000
    }))
    .unwrap();
    state.store.record(&input).unwrap();
    state
        .store
        .persist_answer("ask-paused-worker", "yes", 2000)
        .unwrap();
    state
        .store
        .prepare_task_resume(
            "bg_paused_watch",
            "carry on",
            "send-resume",
            "[\"ask-paused-worker\"]",
        )
        .unwrap();
    let (phone, corr) = quiet_ask_watch(&mut rig, 252).await;
    let seq = state.store.change_feed().current_seq();
    state
        .store
        .complete_task_resume("bg_paused_watch", now_ms())
        .unwrap();
    assert!(state
        .store
        .get("ask-paused-worker")
        .unwrap()
        .unwrap()
        .consumed_at
        .is_some());
    assert!(state.store.change_feed().current_seq() > seq);
    // The answered ask was already absent from the pending list before consumption.
    rig.quiet(phone, corr, Duration::from_millis(2200)).await;
    rig.module.shutdown().await;
}
