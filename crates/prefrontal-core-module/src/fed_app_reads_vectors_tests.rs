use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD, Engine};
use prefrontal_core_store::{agent_registry::ResolveSessionAgent, work_graph_fixtures as work};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use subc_client_rs::test_support::ModuleHarness;
use subc_protocol::{BindIdentity, FrameType, Principal};

use crate::{dispatch, now_ms, RouteBindRequest, RouteHandle, RouteTarget};

const APP: &str = "fed-app:1010101010101010";
const PHONE: &str = "fed-phone:2020202020202020";
const COMPUTER: &str = "fed-computer:3030303030303030";
const ASK: &str = "ask-release-status";
const HTML: &[u8] = b"<!doctype html><p>Release status</p>\n";
// Values that change between runs are recorded as fixed numbers where the
// real reply has a number, so readers decode the samples unchanged.
const SERVED_AT_MS: u64 = 1_800_000_000_000;
const AGE_AT_READ_MS: u64 = 60_000;
const DIFF_SIZE_BYTES: u64 = 4_096;

type Samples = BTreeMap<String, Value>;

async fn bind(module: &mut ModuleHarness, channel: u16, harness: &str) -> RouteHandle {
    // Callosum's attested provider bind carries no local operator-app stamp.
    module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(channel, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new(harness, format!("fixture-install-{channel}")),
            )
            .with_principal(Principal::Reserved {
                module_id: "callosum".into(),
            }),
        )
        .await
}

struct Capture {
    module: ModuleHarness,
    route: RouteHandle,
    from_ms: u64,
    replacements: Vec<(String, &'static str)>,
    samples: Samples,
}

impl Capture {
    async fn call(&mut self, route: RouteHandle, request: &Value) -> (FrameType, Value) {
        let corr = self
            .module
            .send_request(route, serde_json::to_vec(request).unwrap())
            .await;
        let frame = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                let frame = self.module.next_frame().await.expect("module connection");
                if frame.header.channel == route.channel && frame.header.corr == corr {
                    break frame;
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no reply to {request}"));
        let reply = if request["method"] == "artifact.read_range"
            && frame.header.ty == FrameType::Response
        {
            assert!(frame.header.flags.is_binary());
            assert_eq!(frame.body.as_slice(), HTML);
            json!({"bodyBase64": STANDARD.encode(&frame.body)})
        } else {
            serde_json::from_slice(&frame.body).unwrap()
        };
        if frame.header.ty == FrameType::StreamData {
            self.module.cancel_request(route, corr).await;
        }
        (frame.header.ty, reply)
    }

    async fn capture(&mut self, method: &str, params: Value) -> Value {
        let request = json!({"method":method,"params":params});
        let (kind, reply) = self.call(self.route, &request).await;
        let label = if method.ends_with("_watch") || method == "ask.watch_pending_for_user" {
            assert_eq!(kind, FrameType::StreamData, "{method}: {reply}");
            if method == "ask.watch_pending_for_user" {
                assert_eq!(reply["kind"], "resync", "{reply}");
                self.replace(&reply["cursor"]["incarnation"], "<store-incarnation>");
                self.replace(&reply["cursor"]["scope"], "<watch-scope>");
            } else {
                assert_eq!(reply["frame"], "snapshot", "{reply}");
                let digest = Sha256::digest(serde_json::to_vec(&reply["body"]).unwrap());
                assert_eq!(reply["digest"], format!("{digest:x}"));
                self.replace(&reply["digest"], "<snapshot-digest>");
            }
            "stream_data"
        } else {
            assert_eq!(kind, FrameType::Response, "{method}: {reply}");
            assert_ne!(reply["result"]["ok"], false, "{method}: {reply}");
            "response"
        };
        assert!(self
            .samples
            .insert(
                format!("{method}.json"),
                json!({
                    "request":request,"frame":label,"reply":reply
                })
            )
            .is_none());
        reply
    }

    fn replace(&mut self, value: &Value, marker: &'static str) {
        self.replacements
            .push((value.as_str().unwrap().into(), marker));
    }

    fn normalize(&self, mut value: Value) -> Value {
        fn visit(
            value: &mut Value,
            replacements: &[(String, &'static str)],
            clocks: &std::ops::RangeInclusive<u64>,
        ) {
            match value {
                Value::String(text) => {
                    for (from, to) in replacements {
                        if text.contains(from) {
                            *text = text.replace(from, to);
                        }
                    }
                }
                Value::Number(number) if number.as_u64().is_some_and(|ms| clocks.contains(&ms)) => {
                    *value = json!(SERVED_AT_MS);
                }
                Value::Array(values) => values
                    .iter_mut()
                    .for_each(|v| visit(v, replacements, clocks)),
                Value::Object(object) => object
                    .values_mut()
                    .for_each(|v| visit(v, replacements, clocks)),
                _ => {}
            }
        }
        visit(&mut value, &self.replacements, &(self.from_ms..=now_ms()));
        value
    }
}

async fn capture_asks(capture: &mut Capture, harness: &str, store: &crate::SharedStore) {
    for (id, question) in [
        (ASK, "Publish the release notes?"),
        ("ask-clarify", "Pick a release window."),
        ("ask-resolve", "Do the release notes need another review?"),
        ("ask-keep", "Should this wait for the next release?"),
    ] {
        dispatch::dispatch(
            "ask.record",
            json!({"requestID":id,"recipientKind":"user","askerSessionID":"ses_caller",
                   "question":question,"askedAt":1000}),
            store,
            None,
        )
        .unwrap();
    }
    capture
        .capture("ask.list_pending_for_user", json!({}))
        .await;
    capture
        .capture("ask.watch_pending_for_user", json!({}))
        .await;
    capture.capture("ask.get", json!({"requestID":ASK})).await;

    let answer = json!({"requestID":ASK,"answer":"Yes, publish them.","answeredAt":2000});
    let first = capture.capture("ask.persist_answer", answer.clone()).await;
    assert_eq!(first["result"]["ok"], true);
    assert_eq!(first["result"]["alreadyAnswered"], false);

    // The provider sees the same ask key and body after the link reopens,
    // not the Callosum request key used on the peer link.
    let reconnected = bind(&mut capture.module, 2, harness).await;
    let (kind, replay) = capture
        .call(
            reconnected,
            &json!({"method":"ask.persist_answer","params":answer}),
        )
        .await;
    assert_eq!(kind, FrameType::Response);
    assert_eq!(replay["result"]["ok"], true);
    assert_eq!(replay["result"]["alreadyAnswered"], true);
    assert_eq!(replay["result"]["request"], first["result"]["request"]);
    capture.samples.get_mut("ask.persist_answer.json").unwrap()["retryReply"] = replay;

    capture
        .capture(
            "ask.request_clarification",
            json!({
                "requestID":"ask-clarify","requestText":"Which time zone?","atMs":2100
            }),
        )
        .await;
    capture
        .capture(
            "ask.resolve_user_ask",
            json!({
                "requestID":"ask-resolve","resolution":"We settled this in chat.","at":2200
            }),
        )
        .await;
    capture
        .capture(
            "ask.keep_for_later",
            json!({"id":"ask-keep","note":"Wait for QA."}),
        )
        .await;
}

async fn capture_artifact(capture: &mut Capture, artifact: &str) {
    capture.capture("artifact.list_for_user", json!({})).await;
    capture
        .capture("artifact.list_for_user_watch", json!({}))
        .await;
    capture
        .capture("artifact.stat", json!({"artifactId":artifact}))
        .await;
    capture
        .capture(
            "artifact.read_range",
            json!({"artifactId":artifact,"offset":0,"length":HTML.len()}),
        )
        .await;
    capture
        .capture("artifact.get", json!({"artifact_id":artifact}))
        .await;
    let bundle = capture
        .capture("page.bundle", json!({"artifact":artifact}))
        .await;
    capture.replace(&bundle["result"]["bundle"], "<bundle-id>");
}

async fn capture_reviews(capture: &mut Capture, agent: &str, repo: &Path) {
    let (base, head) = crate::review_vectors::fixture_repository(repo);
    let create = capture.capture("review.create", json!({
        "agent":agent,"sendId":"create-review",
        "subject":{"kind":"diff","repository":repo,"base":base,"head":head},
        "notes":[{"clientNoteId":"opening-note","kind":"comment","text":"Check this change before shipping."}]
    })).await;
    let review = &create["result"]["review"];
    let id = review["id"]
        .as_str()
        .unwrap_or_else(|| panic!("review id missing: {create}"));
    capture.replace(&json!(id), "<review-id>");
    let snapshot = &review["rounds"][0]["snapshot"];
    capture.replace(&snapshot["artifactId"], "<diff-artifact>");
    capture.replace(&snapshot["sha256"], "<diff-sha256>");
    let diff_size = &snapshot["sizeBytes"];

    capture.capture("review.list_for_user", json!({})).await;
    capture
        .capture("review.list_for_user_watch", json!({}))
        .await;
    capture.capture("review.get", json!({"review":id})).await;
    capture.capture("review.round", json!({
        "review":id,"sendId":"follow-up-round","version":head,
        "notes":[{"clientNoteId":"follow-up-note","kind":"comment","text":"Ready for the release."}]
    })).await;
    capture
        .capture("review.diff", json!({"review":id,"round":1}))
        .await;

    // A diff snapshot contains the repository's scratch path, so its digest
    // and length vary even though the commits and diff hunks are constant.
    fn normalize_diff_size(value: &mut Value, diff_size: &Value) {
        match value {
            Value::Object(object) => {
                if object.get("sizeBytes") == Some(diff_size) && object.get("sha256").is_some() {
                    object.insert("sizeBytes".into(), json!(DIFF_SIZE_BYTES));
                }
                object
                    .values_mut()
                    .for_each(|v| normalize_diff_size(v, diff_size));
            }
            Value::Array(values) => values
                .iter_mut()
                .for_each(|v| normalize_diff_size(v, diff_size)),
            _ => {}
        }
    }
    for sample in capture.samples.values_mut() {
        normalize_diff_size(sample, diff_size);
    }
}

fn normalize_review_repository(name: &str, sample: &mut Value, repo: &Path) {
    let fields: &[&str] = match name {
        "review.create.json" => &[
            "/request/params/subject/repository",
            "/reply/result/review/subject/repository",
        ],
        "review.round.json" => &["/reply/result/review/subject/repository"],
        "review.get.json" => &["/reply/result/subject/repository"],
        "review.list_for_user.json" => &["/reply/result/reviews/0/subject/repository"],
        "review.list_for_user_watch.json" => &["/reply/body/reviews/0/subject/repository"],
        "review.diff.json" => &["/reply/result/repository"],
        _ => return,
    };
    let native = json!(repo);
    for field in fields {
        let value = sample
            .pointer_mut(field)
            .unwrap_or_else(|| panic!("{name}: missing {field}"));
        assert_eq!(*value, native, "{name}: {field}");
        *value = json!("<scratch>/repo");
    }
}

async fn capture_route(harness: &str) -> Samples {
    let from_ms = now_ms();
    let (handler, head) = crate::bind_identity_tests::session_state_fixture_with_manager(
        "opencode",
        true,
        |manager| manager.set_work_view_clock_for_tests(work::T + 100_000),
    )
    .await;
    let state = handler.state().unwrap();
    let store = &state.store;
    let ResolveSessionAgent::Live(agent) = store
        .resolve_live_agent_id_by_session_id(&head.session)
        .unwrap()
    else {
        panic!("head not registered");
    };
    let machine = store.ensure_local_machine_binding().unwrap();
    work::seed_live_consult(store).unwrap();
    let artifact = prefrontal_core_module::artifacts_v2::store_core_file(
        store,
        &agent,
        "release.html",
        "text/html",
        HTML,
    )
    .unwrap();

    let scratch = prefrontal_test_support::ScratchDir::new("fed-app-reads");
    let repo = scratch.path().join("repo");
    let mut module = ModuleHarness::start(|_| handler.clone(), std::iter::empty()).await;
    let route = bind(&mut module, 1, harness).await;
    let mut capture = Capture {
        module,
        route,
        from_ms,
        samples: BTreeMap::new(),
        replacements: vec![
            (agent.clone(), "<agent-id>"),
            (machine.machine_id, "<machine-id>"),
            (artifact.clone(), "<artifact-id>"),
            (
                head.route_origin_path.to_string_lossy().into_owned(),
                "<head-root>",
            ),
        ],
    };

    capture_asks(&mut capture, harness, store).await;
    capture_artifact(&mut capture, &artifact).await;
    capture_reviews(&mut capture, &agent, &repo).await;
    let board = capture
        .capture("board.state", json!({"agentId":agent}))
        .await;
    capture.replace(&board["result"]["version"], "<board-version>");
    let blocks = capture.samples.get_mut("board.state.json").unwrap()["reply"]["result"]["blocks"]
        .as_array_mut()
        .unwrap();
    assert_eq!(blocks.len(), 3);
    for block in blocks {
        let props = &mut block["props"];
        let at = props["ageMs"].as_u64().unwrap() + props["askedAt"].as_u64().unwrap();
        assert!((from_ms..=now_ms()).contains(&at));
        props["ageMs"] = json!(AGE_AT_READ_MS);
    }
    capture
        .capture("agent.details", json!({"agentId":agent}))
        .await;
    capture
        .capture("work.graph", json!({"id":work::LIVE_CONSULT}))
        .await;

    if harness == APP {
        let computer = bind(&mut capture.module, 3, COMPUTER).await;
        let mut sample = Value::Null;
        // Even operations like ask.get and board.state that normally admit
        // both operator apps and session callers must refuse a paired computer.
        for (name, entry) in &capture.samples.clone() {
            let request = &entry["request"];
            let (kind, reply) = capture.call(computer, request).await;
            assert_eq!(kind, FrameType::Error, "{name}: {reply}");
            assert_eq!(reply["code"], "operator_carrier_required", "{name}");
            if name == "ask.get.json" {
                sample = json!({"route":{"principal":"reserved:callosum","harness":COMPUTER},
                    "request":request,"frame":"error","reply":reply});
            }
        }
        assert!(sample.is_object());
        capture
            .samples
            .insert("refused-computer.json".into(), sample);
    }
    let samples = capture
        .samples
        .iter()
        .map(|(name, sample)| {
            let mut sample = sample.clone();
            normalize_review_repository(name, &mut sample, &repo);
            (name.clone(), capture.normalize(sample))
        })
        .collect();
    capture.module.shutdown().await;
    samples
}

#[tokio::test]
async fn fed_app_reads_vectors_match_real_handler_and_phone() {
    let mut app = capture_route(APP).await;
    let refusal = app.remove("refused-computer.json").unwrap();
    let phone = capture_route(PHONE).await;
    assert_eq!(app.len(), 22);
    assert_eq!(
        app.keys().collect::<Vec<_>>(),
        phone.keys().collect::<Vec<_>>()
    );
    let mut differences = Vec::new();
    for (name, sample) in &mut app {
        if *sample != phone[name] {
            eprintln!("{name}:\napp: {sample}\nphone: {}", phone[name]);
            differences.push(name.clone());
        }
        sample["route"] = json!({"principal":"reserved:callosum","harness":APP});
    }
    assert!(
        differences.is_empty(),
        "different app and phone samples: {differences:?}"
    );
    app.insert("refused-computer.json".into(), refusal);

    let update = std::env::var_os("UPDATE_FED_APP_READS_VECTORS").is_some();
    let root = update
        .then(|| std::env::var_os("FED_APP_READS_VECTORS_OUTPUT"))
        .flatten()
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../test-vectors/fed-app-reads-v1")
        });
    if update {
        std::fs::create_dir_all(&root).unwrap();
    }
    let mut sums = String::new();
    for (name, sample) in app {
        let bytes = format!("{}\n", serde_json::to_string_pretty(&sample).unwrap());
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

#[tokio::test]
async fn paired_routes_send_supervisor_confirm_to_serving_daemon() {
    use subc_client_rs::test_support::{OperatorAnswer, OperatorRefusal};

    let (handler, head) = crate::bind_identity_tests::session_state_fixture("opencode", true).await;
    let state = handler.state().unwrap();
    let ResolveSessionAgent::Live(agent) = state
        .store
        .resolve_live_agent_id_by_session_id(&head.session)
        .unwrap()
    else {
        panic!("head not registered");
    };
    let mut module = ModuleHarness::start(
        |handle| {
            assert!(handler.inner.confirm_handle.set(handle).is_ok());
            handler.clone()
        },
        [APP, PHONE].map(|_| OperatorAnswer::Refused {
            refusal: OperatorRefusal::Declined,
            reason: "declined".into(),
        }),
    )
    .await;
    let app = bind(&mut module, 1, APP).await;
    let phone = bind(&mut module, 2, PHONE).await;
    let request = json!({"method":"agent.set_supervisor","params":{
        "agent_id":agent,"supervisor_agent_id":null,"request_key":"supervisor-change"
    }});
    for route in [app, phone] {
        let corr = module
            .send_request(route, serde_json::to_vec(&request).unwrap())
            .await;
        let frame = tokio::time::timeout(Duration::from_secs(15), module.read_reply(route, corr))
            .await
            .unwrap();
        assert_eq!(frame.header.ty, FrameType::Error);
        let reply: Value = serde_json::from_slice(&frame.body).unwrap();
        assert_eq!(reply["code"], "operator_declined", "{reply}");
    }
    let requests: Vec<_> = module
        .confirm_requests()
        .map(|(_, request)| request)
        .collect();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].summary, requests[1].summary);
    for (request, route) in requests.iter().zip([app, phone]) {
        assert_eq!(request.route_channel, route.channel);
        assert_eq!(request.route_epoch, route.epoch);
    }
    module.shutdown().await;
}
