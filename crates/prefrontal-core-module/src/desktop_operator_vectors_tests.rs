//! Samples in `test-vectors/desktop-operator-v1/`: the requests the desktop app
//! sends over a daemon-stamped operator-app route and core's replies, captured through the real
//! serving path: route bind, admission on core's management surface, dispatch
//! and the store. One sample is the same post from a module principal, so a
//! client can tell a gate refusal from an op's own failure.
//!
//! Regenerate with `UPDATE_DESKTOP_OPERATOR_VECTORS=1` locally, or print the files
//! from a remote run with `PRINT_DESKTOP_OPERATOR_VECTORS=1` (see the README).

use super::*;
use base64::Engine;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use subc_client_rs::test_support::{FrameType, ModuleHarness};

const HARNESS: &str = "ck-desktop";
const SESSION: &str = "ckdesk-install";
const ROOM: &str = "rm_desktop_channel";

pub(super) async fn bind(
    module: &mut ModuleHarness,
    channel: u16,
    principal: subc_protocol::Principal,
) -> RouteHandle {
    let peer = if principal == subc_protocol::Principal::Direct {
        operator_app_authority::desktop_operator_peer()
    } else {
        Default::default()
    };
    module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(channel, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                subc_protocol::BindIdentity::new(HARNESS, SESSION),
            )
            .with_principal(principal)
            .with_peer(peer),
        )
        .await
}

/// One request and the reply frame as the client receives it.
pub(super) async fn exchange(
    module: &mut ModuleHarness,
    route: RouteHandle,
    route_label: &Value,
    method: &str,
    params: Value,
) -> Value {
    let corr = module
        .send_request(
            route,
            serde_json::to_vec(&json!({"method": method, "params": params})).unwrap(),
        )
        .await;
    let reply = tokio::time::timeout(
        std::time::Duration::from_secs(30),
        module.read_reply(route, corr),
    )
    .await
    .unwrap();
    let frame = match reply.header.ty {
        FrameType::Response => "response",
        FrameType::Error => "error",
        other => panic!("{method}: unexpected frame {other:?}"),
    };
    json!({
        "request": {"method": method, "params": params},
        "route": route_label,
        "frame": frame,
        "reply": serde_json::from_slice::<Value>(&reply.body).unwrap(),
    })
}

/// Server time in `[from, to]` becomes a marker.
fn mark_times(value: &mut Value, from: i64, to: i64) {
    if value
        .as_i64()
        .is_some_and(|time| (from..=to).contains(&time))
    {
        *value = json!("<served-at>");
        return;
    }
    match value {
        Value::Array(items) => items.iter_mut().for_each(|item| mark_times(item, from, to)),
        Value::Object(fields) => fields
            .values_mut()
            .for_each(|field| mark_times(field, from, to)),
        _ => {}
    }
}

fn record_user_ask(state: &CoreState, id: &str, question: &str, options: Option<Value>) {
    let mut params = json!({"requestID": id, "recipientKind": "user",
        "askerSessionID": "ses_head", "question": question, "askedAt": 1_000});
    if let Some(options) = options {
        params["options"] = options;
    }
    crate::dispatch::dispatch("ask.record", params, &state.store, None).unwrap();
}

fn seed(state: &CoreState) {
    use prefrontal_core::rooms::types::{CreateRoomInput, RoomKind};
    record_user_ask(
        state,
        "ask-desk-choice",
        "Deploy the release now?",
        Some(json!([{"label": "Deploy"}, {"label": "Hold"}])),
    );
    record_user_ask(
        state,
        "ask-desk-typed",
        "Which cluster should it use?",
        None,
    );
    record_user_ask(
        state,
        "ask-desk-clarify",
        "Proceed with the migration?",
        None,
    );
    record_user_ask(state, "ask-desk-dismiss", "Should I retry the build?", None);
    state
        .store
        .record_presence_delivery("ask", "ask-desk-choice", "", "desktop", 1_000, None)
        .unwrap();
    let mut input = CreateRoomInput::meeting("Desktop channel", vec![]);
    input.room_id = Some(ROOM.into());
    input.mode = RoomKind::Channel;
    input.chair_display_name = Some("Host".into());
    input.now = Some(1_800_000_000_000);
    state
        .store
        .create_room_with_events(&RoomIdentity::new("opencode", "ses_room_host"), &input)
        .unwrap();
}

#[tokio::test]
async fn desktop_trust_required_for_app_read_watch_and_write() {
    use prefrontal_core_store::work_graph_fixtures as graph_fx;
    use subc_protocol::Principal;

    let (handler, _root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    prefrontal_core_store::agent_details_fixtures::seed(&state.store).unwrap();
    state
        .manager
        .set_work_view_clock_for_tests(graph_fx::T + 1_000);
    graph_fx::seed_wide_consult(&state.store, "ct_trust", 1).unwrap();
    record_user_ask(&state, "ask-trust-desktop", "Proceed?", None);

    let mut module = ModuleHarness::start(|_| handler.clone(), []).await;
    let binding = |channel, harness, session| {
        RouteBindRequest::new(
            RouteHandle::detached(channel, 1),
            RouteTarget::ManagementSurface {
                module_id: prefrontal_core::MODULE_ID.into(),
            },
            subc_protocol::BindIdentity::new(harness, session),
        )
    };
    let plain = module
        .bind_route(binding(951, HARNESS, SESSION).with_principal(Principal::Direct))
        .await;
    let plain_route =
        json!({"principal":"direct","harness":HARNESS,"session":SESSION,"scope":null});
    let board = json!({"agentId":"agent_aaaaaaaa"});
    let watch = json!({"id":"ct_trust"});
    let answer = |id| json!({"requestID":id,"answer":"Yes","answeredAt":2_000});
    let mut files = BTreeMap::new();
    for (name, method, params) in [
        ("refused-read.json", "board.state", board.clone()),
        ("refused-watch.json", "work.graph_watch", watch.clone()),
        (
            "refused-write.json",
            "ask.persist_answer",
            answer("ask-trust-desktop"),
        ),
    ] {
        let sample = exchange(&mut module, plain, &plain_route, method, params).await;
        assert_eq!(sample["frame"], "error", "{sample}");
        assert_eq!(
            sample["reply"]["code"], "operator_carrier_required",
            "{sample}"
        );
        assert_eq!(
            sample["reply"]["message"],
            // A watch is admitted under the name of the read it replaces.
            format!(
                "{} is admitted only for the desktop app the daemon trusts; trust this build with `ck app trust`",
                method.strip_suffix("_watch").unwrap_or(method)
            ),
            "{sample}"
        );
        files.insert(
            name,
            format!("{}\n", serde_json::to_string_pretty(&sample).unwrap()),
        );
    }
    assert!(state
        .store
        .get("ask-trust-desktop")
        .unwrap()
        .unwrap()
        .answer
        .is_none());
    record_desktop_trust_required_vectors(files);

    let desktop = bind(&mut module, 952, Principal::Direct).await;
    for (channel, harness, id) in [
        (952, HARNESS, "ask-trust-desktop"),
        (953, "fed-phone:trust", "ask-trust-phone"),
        (954, "fed-app:trust", "ask-trust-paired"),
    ] {
        let route = if channel == 952 {
            desktop
        } else {
            record_user_ask(&state, id, "Proceed?", None);
            module
                .bind_route(binding(channel, harness, SESSION).with_principal(
                    Principal::Reserved {
                        module_id: "callosum".into(),
                    },
                ))
                .await
        };
        let label = json!({"harness":harness});
        let reply = exchange(&mut module, route, &label, "board.state", board.clone()).await;
        assert_eq!(reply["frame"], "response", "{reply}");

        let corr = module
            .send_request(
                route,
                serde_json::to_vec(&json!({
                    "method":"work.graph_watch","params":watch,
                }))
                .unwrap(),
            )
            .await;
        let frame = read_watch_frame(&mut module, route, corr).await;
        assert_eq!(
            frame.header.ty,
            FrameType::StreamData,
            "{harness}: {}",
            String::from_utf8_lossy(&frame.body)
        );
        let snapshot: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(snapshot["frame"], "snapshot", "{snapshot}");
        module.cancel_request(route, corr).await;
        let end = read_watch_frame(&mut module, route, corr).await;
        assert_eq!(end.header.ty, FrameType::StreamEnd);

        let reply = exchange(&mut module, route, &label, "ask.persist_answer", answer(id)).await;
        assert_eq!(reply["reply"]["result"]["ok"], true, "{reply}");
        assert_eq!(
            state.store.get(id).unwrap().unwrap().answer.as_deref(),
            Some("Yes")
        );
    }
    module.shutdown().await;
}

async fn read_watch_frame(
    module: &mut ModuleHarness,
    route: RouteHandle,
    corr: u64,
) -> subc_protocol::Frame {
    tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            let frame = module.next_frame().await.expect("module connection open");
            if frame.header.channel == route.channel && frame.header.corr == corr {
                break frame;
            }
        }
    })
    .await
    .expect("watch frame did not arrive")
}

fn record_desktop_trust_required_vectors(mut files: BTreeMap<&str, String>) {
    let sums = files
        .iter()
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes.as_bytes())))
        .collect::<String>();
    files.insert("SHA256SUMS", sums);
    let pinned = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/desktop-trust-required-v1");
    if let Some(output) = std::env::var_os("DESKTOP_TRUST_REQUIRED_VECTOR_OUTPUT") {
        let output = PathBuf::from(output);
        std::fs::create_dir_all(&output).unwrap();
        for (name, bytes) in files {
            std::fs::write(output.join(name), bytes).unwrap();
        }
    } else {
        for (name, bytes) in files {
            assert_eq!(
                std::fs::read_to_string(pinned.join(name)).unwrap(),
                bytes,
                "served sample drifted: {name}"
            );
        }
    }
}

#[tokio::test]
async fn desktop_operator_vectors_match_real_serving_handler() {
    let (handler, root) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    seed(&state);
    let from = now_ms() as i64;
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = bind(&mut module, 941, subc_protocol::Principal::Direct).await;
    let basal = bind(
        &mut module,
        942,
        subc_protocol::Principal::Reserved {
            module_id: "basal".into(),
        },
    )
    .await;
    let direct_route =
        json!({"principal": "direct", "harness": HARNESS, "session": SESSION, "scope": null});
    let basal_route = json!({"principal": "reserved:basal", "harness": HARNESS, "session": SESSION, "scope": null});
    let post = json!({"roomId": ROOM, "text": "From the desktop", "sendId": "desk-post-1",
        "now": 1_800_000_000_500_i64});

    let mut vectors: BTreeMap<&str, Value> = BTreeMap::new();
    let samples = [
        (
            "ask-list-pending-for-user.json",
            "ask.list_pending_for_user",
            json!({}),
        ),
        (
            "ask-persist-answer-single-choice.json",
            "ask.persist_answer",
            json!({"requestID": "ask-desk-choice", "answer": "Deploy", "answeredAt": 2_000}),
        ),
        (
            "ask-persist-answer-typed.json",
            "ask.persist_answer",
            json!({"requestID": "ask-desk-typed", "answer": "Use the staging cluster.", "answeredAt": 2_000}),
        ),
        (
            "ask-request-clarification.json",
            "ask.request_clarification",
            json!({"requestID": "ask-desk-clarify", "requestText": "Which tables does it touch?", "atMs": 2_000}),
        ),
        (
            "ask-resolve-user-ask.json",
            "ask.resolve_user_ask",
            json!({"requestID": "ask-desk-dismiss", "resolution": "settled in chat", "at": 2_000}),
        ),
        ("rooms-list-for-user.json", "rooms.list_for_user", json!({})),
        ("rooms-post-as-person.json", "rooms.post", post.clone()),
    ];
    for (file, method, params) in samples {
        let sample = exchange(&mut module, desktop, &direct_route, method, params).await;
        assert_eq!(sample["frame"], "response", "{file}: {sample}");
        vectors.insert(file, sample);
    }
    // The same post from a module principal is refused by the gate.
    let refused = exchange(&mut module, basal, &basal_route, "rooms.post", post).await;
    assert_eq!(refused["frame"], "error", "{refused}");
    vectors.insert("refused-module-principal-rooms-post.json", refused);
    let readers = state.store.exhaust_read_pool_for_test();
    let busy = exchange(
        &mut module,
        desktop,
        &direct_route,
        "ask.list_pending_for_user",
        json!({}),
    )
    .await;
    assert_eq!(busy["frame"], "error", "{busy}");
    assert_eq!(busy["reply"]["code"], "store_busy", "{busy}");
    assert_eq!(busy["reply"]["detail"]["retry_after_ms"], 2000);
    vectors.insert("refused-store-busy.json", busy);
    drop(readers);
    state
        .store
        .cache_user_profile(
            "",
            &json!({"token":"fixture", "user":{"name":"Robin Example"}}),
        )
        .unwrap();
    let _clock = prefrontal_core_store::InjectedClock::set(1_800_000_004_000);
    let sample = exchange(
        &mut module,
        desktop,
        &direct_route,
        "rooms.post",
        json!({"roomId":ROOM,"text":"From Robin Example on the desktop","sendId":"desk-post-stored-name"}),
    )
    .await;
    assert_eq!(sample["frame"], "response", "{sample}");
    let read = exchange(
        &mut module,
        desktop,
        &direct_route,
        "rooms.read_for_user",
        json!({"roomId":ROOM,"sinceSeq":0}),
    )
    .await;
    let read = &read["reply"]["result"];
    let receipt = &sample["reply"]["result"];
    assert_eq!(receipt["state"], "committed");
    assert!(read["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|event| event["kind"] == "post" && event["eventId"] == receipt["eventId"]));
    let human = read["snapshot"]["members"]
        .as_array()
        .unwrap()
        .iter()
        .find(|member| member["role"] == "human")
        .unwrap();
    assert_eq!(human["displayName"], "Robin Example");
    vectors.insert("rooms-post-as-person-stored-name.json", sample);
    state.store.ensure_local_machine_binding().unwrap();
    rusqlite::Connection::open(root.join("store.sqlite"))
        .unwrap()
        .execute(
            "INSERT INTO agent(agent_id,name,tag,role,created_at_ms,updated_at_ms)
         VALUES('agent_desktop_unresident','Unresident','head','assistant',1,1)",
            [],
        )
        .unwrap();
    state
        .store
        .record_entorhinal_head_registration(
            &prefrontal_core_store::entorhinal_head_registration::HeadRegistration {
                agent_id: "agent_desktop_unresident".into(),
                harness: "pi".into(),
                native_session: "ses_desk_unresident".into(),
                project_root: root.to_string_lossy().into(),
                runner: None,
                residence_epoch: 0,
                attempts: 0,
            },
            1,
            None,
        )
        .unwrap();
    crate::dispatch::dispatch("ask.record", json!({
        "requestID":"ask-desk-unresident", "recipientKind":"user",
        "askerSessionID":"ses_desk_unresident", "question":"Resume the pending work?", "askedAt":1001
    }), &state.store, None).unwrap();
    state.manager.fleet_view().refresh_now().await;
    for (name, method, params) in [
        (
            "ask-get-without-residence.json",
            "ask.get",
            json!({"requestID":"ask-desk-unresident"}),
        ),
        (
            "ask-list-without-residence.json",
            "ask.list_pending_for_user",
            json!({"askerSessionID":"ses_desk_unresident"}),
        ),
        (
            "fleet-status-with-pending-ask-without-residence.json",
            "fleet.status",
            json!({}),
        ),
    ] {
        vectors.insert(
            name,
            exchange(&mut module, desktop, &direct_route, method, params).await,
        );
    }
    assert_eq!(
        vectors["ask-get-without-residence.json"]["reply"]["result"]["askerAgentID"],
        "agent_desktop_unresident"
    );
    assert_eq!(
        vectors["ask-list-without-residence.json"]["reply"]["result"][0]["askerAgentID"],
        "agent_desktop_unresident"
    );
    let fleet = &vectors["fleet-status-with-pending-ask-without-residence.json"]["reply"]["result"]
        ["agents"][0];
    assert!(fleet["residence"].is_null());
    assert_eq!(fleet["pendingAskCount"], 1);
    vectors
        .get_mut("fleet-status-with-pending-ask-without-residence.json")
        .unwrap()["reply"]["result"]["token"] = json!("<token>");
    for (id, kind, recommended) in [
        ("ask-desk-form-single-own", "single", json!("a")),
        ("ask-desk-form-multi-own", "multi", json!(["a"])),
    ] {
        crate::dispatch::dispatch(
            "ask.record",
            json!({"requestID":id,"recipientKind":"user","askerSessionID":"ses_head",
                "title":"Release plan","askedAt":1_000,"reversibility":0.5,
                "questions":[{"id":"pick","kind":kind,"title":"Which platforms ship first?",
                    "options":[{"id":"a","label":"A"},{"id":"b","label":"B"}],
                    "recommended":recommended}]}),
            &state.store,
            None,
        )
        .unwrap();
    }
    for (file, id, value, reason) in [
        (
            "refused-form-own-answer-empty.json",
            "ask-desk-form-single-own",
            json!({"own":" \n\t "}),
            "own_answer_empty",
        ),
        (
            "refused-form-own-answer-too-long.json",
            "ask-desk-form-single-own",
            json!({"own":"x".repeat(201)}),
            "own_answer_too_long",
        ),
        (
            "refused-form-own-answer-repeated.json",
            "ask-desk-form-multi-own",
            json!([{"own":"first"}, "a", {"own":"second"}]),
            "own_answer_repeated",
        ),
        (
            "refused-form-own-answer-extra-key.json",
            "ask-desk-form-single-own",
            json!({"own":"text","extra":true}),
            "wrong_type",
        ),
        (
            "refused-form-own-answer-non-string.json",
            "ask-desk-form-single-own",
            json!({"own":42}),
            "wrong_type",
        ),
    ] {
        let sample = exchange(&mut module, desktop, &direct_route, "ask.persist_answer",
            json!({"requestID":id,"expectedRevision":1,"answers":{"pick":value},"answeredAt":2_000})).await;
        assert_eq!(sample["frame"], "response", "{file}: {sample}");
        assert_eq!(
            sample["reply"]["result"]["code"], "invalid_answers",
            "{file}: {sample}"
        );
        assert_eq!(
            sample["reply"]["result"]["errors"],
            json!([{"question_id":"pick","reason":reason}]),
            "{file}: {sample}"
        );
        vectors.insert(file, sample);
    }
    for (file, id, value) in [
        (
            "ask-persist-answer-form-single-own.json",
            "ask-desk-form-single-own",
            json!({"own":" Ship the web build alone this week "}),
        ),
        (
            "ask-persist-answer-form-multi-own.json",
            "ask-desk-form-multi-own",
            json!(["b", {"own":" Only the internal beta group "}, "a"]),
        ),
    ] {
        let sample = exchange(&mut module, desktop, &direct_route, "ask.persist_answer",
            json!({"requestID":id,"expectedRevision":1,"answers":{"pick":value},"answeredAt":2_000})).await;
        assert_eq!(sample["reply"]["result"]["ok"], true, "{file}: {sample}");
        vectors.insert(file, sample);
    }
    module.shutdown().await;
    use crate::phone_watch::shared_room_app_reads::{
        room_dismiss_rejected_samples, shared_room_app_vectors,
    };
    vectors.extend(shared_room_app_vectors().await);
    vectors.extend(room_dismiss_rejected_samples(true).await);
    let to = now_ms() as i64;

    // What the samples claim, checked against the store as well as the replies.
    assert_eq!(
        vectors["ask-list-pending-for-user.json"]["reply"]["result"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["requestID"] == "ask-desk-choice")
            .unwrap()["deliver"],
        "desktop"
    );
    assert_eq!(
        vectors["ask-list-pending-for-user.json"]["reply"]["result"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    for (file, id) in [
        ("ask-persist-answer-single-choice.json", "ask-desk-choice"),
        ("ask-persist-answer-typed.json", "ask-desk-typed"),
    ] {
        assert_eq!(vectors[file]["reply"]["result"]["ok"], true, "{file}");
        let ask = state.store.get(id).unwrap().unwrap();
        assert_eq!(
            ask.answered_by.as_deref(),
            Some(crate::operator_app_authority::LOCAL_DESKTOP_OPERATOR)
        );
    }
    let posted = &vectors["rooms-post-as-person.json"]["reply"]["result"];
    assert_eq!(posted["state"], "committed");
    let event = read["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|event| event["eventId"] == posted["eventId"])
        .expect("the desktop post receipt names its event");
    assert_eq!(
        event["author"],
        serde_json::to_value(prefrontal_core::rooms::types::RoomEventAuthor::member(
            &prefrontal_core_store::operator_identity()
        ))
        .unwrap()
    );
    assert_eq!(
        event["body"]["operatorDevice"]["harness"],
        crate::operator_app_authority::LOCAL_DESKTOP_OPERATOR
    );

    let mut replacements = vec![
        (
            state.store.change_feed().incarnation().to_string(),
            "<incarnation>".to_string(),
        ),
        (root.to_string_lossy().into_owned(), "<root>".to_string()),
    ];
    replacements.sort_by_key(|(value, _)| std::cmp::Reverse(value.len()));
    let files: BTreeMap<String, Vec<u8>> = vectors
        .into_iter()
        .map(|(name, mut value)| {
            mark_times(&mut value, from, to);
            let mut text = serde_json::to_string_pretty(&value).unwrap();
            for (value, marker) in &replacements {
                text = text.replace(value.as_str(), marker);
            }
            (name.to_string(), format!("{text}\n").into_bytes())
        })
        .collect();
    let dir = std::env::var_os("DESKTOP_OPERATOR_VECTOR_OUTPUT")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../test-vectors/desktop-operator-v1")
        });
    if std::env::var_os("PRINT_DESKTOP_OPERATOR_VECTORS").is_some() {
        println!(
            "DESKTOP_OPERATOR_VECTORS={}",
            base64::engine::general_purpose::STANDARD.encode(
                serde_json::to_vec(
                    &files
                        .iter()
                        .map(|(name, bytes)| (name, String::from_utf8_lossy(bytes)))
                        .collect::<BTreeMap<_, _>>()
                )
                .unwrap()
            )
        );
        return;
    }
    let update = std::env::var_os("UPDATE_DESKTOP_OPERATOR_VECTORS").is_some();
    if update {
        std::fs::create_dir_all(&dir).unwrap();
    }
    let mut sums = String::new();
    for (name, bytes) in &files {
        if update {
            std::fs::write(dir.join(name), bytes).unwrap();
        }
        assert_eq!(
            std::fs::read(dir.join(name)).unwrap_or_default(),
            *bytes,
            "served sample drifted: {name}; regenerate with UPDATE_DESKTOP_OPERATOR_VECTORS=1"
        );
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(bytes)));
    }
    if update {
        std::fs::write(dir.join("SHA256SUMS"), &sums).unwrap();
    }
    assert_eq!(
        std::fs::read_to_string(dir.join("SHA256SUMS")).unwrap_or_default(),
        sums
    );
}

#[tokio::test]
async fn non_transient_store_failure_remains_store_error() {
    let (handler, _) = crate::bind_identity_tests::initialized_handler_at();
    let state = handler.state().unwrap();
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = bind(&mut module, 944, subc_protocol::Principal::Direct).await;
    static HITS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    HITS.store(0, std::sync::atomic::Ordering::SeqCst);
    state.store.deny_sql_table_read("ask_requests", &HITS);
    let reply = exchange(
        &mut module,
        desktop,
        &json!({}),
        "ask.list_pending_for_user",
        json!({}),
    )
    .await;
    assert_eq!(reply["frame"], "error", "{reply}");
    assert_eq!(reply["reply"]["code"], "store_error", "{reply}");
    assert!(reply["reply"].get("detail").is_none(), "{reply}");
    assert!(HITS.load(std::sync::atomic::Ordering::SeqCst) > 0);
    state.store.clear_sql_fault();
    module.shutdown().await;
}

#[tokio::test]
async fn committed_review_response_then_pool_exhaustion_remains_store_error() {
    let (handler, head_route) =
        crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let head = match state
        .store
        .resolve_live_agent_id_by_session_id(&head_route.session)
        .unwrap()
    {
        prefrontal_core_store::agent_registry::ResolveSessionAgent::Live(agent) => agent,
        other => panic!("fixture head did not resolve: {other:?}"),
    };
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let desktop = bind(&mut module, 945, subc_protocol::Principal::Direct).await;
    let created = exchange(&mut module, desktop, &json!({}), "review.create", json!({
        "agent": head, "sendId": "busy-review-create",
        "subject": {"kind": "file", "path": head_route.route_origin_path.join("plan.md"), "sha256": "a".repeat(64)},
        "notes": [{"kind": "comment", "text": "Keep the reply", "clientNoteId": "c1"}]
    })).await;
    assert_eq!(created["frame"], "response", "{created}");
    let review = created["reply"]["result"]["review"]["id"].as_str().unwrap();
    let readers = state.store.exhaust_read_pool_for_test();
    let refused = exchange(&mut module, desktop, &json!({}), "review.respond", json!({
        "review": review, "note": "n1", "text": "Already committed", "sendId": "busy-review-respond"
    })).await;
    assert_eq!(refused["frame"], "error", "{refused}");
    assert_eq!(refused["reply"]["code"], "store_error", "{refused}");
    assert!(refused["reply"]["message"]
        .as_str()
        .unwrap()
        .contains("sqlite read pool exhausted"));
    assert!(refused["reply"].get("detail").is_none());
    drop(readers);
    let stored = exchange(
        &mut module,
        desktop,
        &json!({}),
        "review.get",
        json!({"review": review}),
    )
    .await;
    assert_eq!(stored["frame"], "response", "{stored}");
    let replies = stored["reply"]["result"]["notes"][0]["replies"]
        .as_array()
        .unwrap();
    assert_eq!(replies.len(), 1, "{stored}");
    assert_eq!(replies[0]["text"], "Already committed");
    module.shutdown().await;
}
