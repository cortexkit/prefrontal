use super::*;
use crate::runtime_tests::runner::llm_runner_consumer_ephemeral_route::EventBroca;
use crate::sidekick_module_stop::{dispatch, ManagementCarrier, STOPPED_ERROR, STOPPED_SECTION};
use subc_protocol::{scope::ScopeKind, ErrorBody, Principal, RouteTarget};

const LIST: &str = "sidekick.module_requests";
const STOP: &str = "sidekick.module_stop";
const MODULE: &str = "fixture-module";

struct Fixture {
    repo: LaneRepo,
    manager: Arc<ManagerRuntime>,
    runner: Arc<EventBroca>,
    routing: Arc<BackendRouting>,
}

impl Fixture {
    fn new(retry_workload: Option<&'static str>) -> Self {
        let repo = LaneRepo::new("module-stop");
        repo.write("a.rs", "/// Changed comment\nfn a() {}\n");
        repo.git(&["add", "a.rs"]);
        let runner = sidekick_event_runner(
            Duration::ZERO,
            Duration::from_secs(3_600),
            r#"{"flags":[]}"#,
        );
        let mut description = plans_description();
        description["majors"][0]["ops"]
            .as_array_mut()
            .unwrap()
            .push(json!("run.cancel"));
        description["capabilities"]
            .as_array_mut()
            .unwrap()
            .push(json!("run_cancel"));
        *runner.description.lock().unwrap() = description;
        *runner.terminal_usage.lock().unwrap() =
            Some(json!({"input_tokens": 13, "cached_input_tokens": 0}));
        let routing = Arc::new(BackendRouting {
            retry_workload,
            ..Default::default()
        });
        let manager = routed_manager(&runner, routing.clone());
        manager
            .shared_projects_consumer()
            .store(Arc::new(LaneProjects(vec![(
                repo.root(),
                "primary",
                "workspace",
            )])));
        Self {
            repo,
            manager,
            runner,
            routing,
        }
    }

    fn start(&self, tasks: Vec<Value>) -> tokio::task::JoinHandle<Value> {
        let manager = self.manager.clone();
        let caller = caller(&self.repo.root(), Some("primary"));
        tokio::spawn(async move {
            manager
                .serve_sidekick_tool(
                    json!({"title":"Synthetic stop request","tasks":tasks}),
                    caller,
                    pending(),
                )
                .await
                .to_tool_result()
        })
    }

    fn list(&self) -> Value {
        manage(&self.manager, MODULE, None, LIST, json!({})).unwrap()
    }

    fn stop(&self, id: &str, tasks: Option<&[usize]>) -> Value {
        let mut params = json!({"request_id": id});
        if let Some(tasks) = tasks {
            params["tasks"] = json!(tasks);
        }
        manage(&self.manager, MODULE, None, STOP, params).unwrap()
    }

    fn session(&self, request: &str, task: u32) -> Option<String> {
        let (_, sessions) = self
            .manager
            .store
            .sidekick_progress_sessions(request)
            .unwrap();
        sessions
            .into_iter()
            .find(|session| session.task_position == task)
            .map(|session| session.identity.session_id)
    }

    fn send_binding(&self, session: &str) -> Option<(RouteTarget, subc_protocol::BindIdentity)> {
        use crate::llm_runner_consumer::unwrap_broca_session as unwrap;
        self.runner
            .bindings
            .lock()
            .unwrap()
            .iter()
            .find(|(_, identity, method)| {
                method == "session.send" && unwrap(&identity.session) == unwrap(session)
            })
            .map(|(target, identity, _)| (target.clone(), identity.clone()))
    }

    fn finish_reader(&self, session: &str) {
        use crate::bus::broca_run_events::{RunEventKind, RunEventNotice};
        let (target, identity) = self.send_binding(session).unwrap();
        self.runner.finish_session(&identity.session);
        let RouteTarget::ManagementSurface { module_id } = target else {
            panic!("runner route target");
        };
        self.manager
            .core_ctx
            .broca_run_events
            .apply(&RunEventNotice {
                kind: RunEventKind::Ended,
                run_id: "run-1".into(),
                session_ref: crate::session_ref::hosted(
                    &module_id,
                    &identity.harness,
                    &identity.session,
                ),
                epoch: "lineage-1".into(),
                seq: 2,
                event_key: format!("{session}-end"),
            });
    }

    /// Waits until the runner has admitted every reader. Its status isn't read
    /// while run events arrive, so a status read can't be the signal.
    async fn running(&self, tasks: usize) -> Value {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(open) = self.admitted(tasks) {
                return open;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "readers were not admitted: {}, runner calls: {:?}",
                self.list(),
                self.runner
                    .bindings
                    .lock()
                    .unwrap()
                    .iter()
                    .map(|(_, bind, method)| format!("{method} {}", bind.session))
                    .collect::<Vec<_>>()
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// The open request, once every reader has a run and is listed as running.
    fn admitted(&self, tasks: usize) -> Option<Value> {
        let open = self.list()["requests"][0].clone();
        let id = open["request_id"].as_str()?;
        let admitted = self
            .manager
            .store
            .sidekick_lane_journals(id)
            .unwrap()
            .iter()
            .filter(|(_, raw)| {
                let journal: lane_resume::Journal = serde_json::from_str(raw).unwrap();
                // The admitted id replaces the one saved before sending.
                journal.turns.iter().any(|turn| turn.run_id == "run-1")
            })
            .count();
        let running = open["tasks"]
            .as_array()?
            .iter()
            .enumerate()
            .all(|(i, task)| {
                task["state"] == "running" && self.session(id, i as u32 + 1).is_some()
            });
        (admitted == tasks && running).then_some(open)
    }

    /// Cancellations carry no scope: they must work after the send's scope has
    /// ended. The route they arrive on names the reader's session.
    async fn only_these_readers_are_cancelled(&self, expected: &[String]) {
        use crate::llm_runner_consumer::unwrap_broca_session as unwrap;
        // The reply doesn't wait for the runner to answer the cancellation.
        eventually(|| (self.runner.count("run.cancel") >= expected.len()).then_some(())).await;
        let bindings = self.runner.bindings.lock().unwrap();
        let mut cancelled: Vec<_> = bindings
            .iter()
            .filter(|(_, _, method)| method == "run.cancel")
            .map(|(_, identity, _)| unwrap(&identity.session).to_owned())
            .collect();
        cancelled.sort();
        let mut expected: Vec<_> = expected
            .iter()
            .map(|session| unwrap(session).to_owned())
            .collect();
        expected.sort();
        assert_eq!(cancelled, expected);
    }
}

fn manage(
    manager: &ManagerRuntime,
    module: &str,
    scope: Option<&ScopeKind>,
    method: &str,
    params: Value,
) -> Result<Value, ErrorBody> {
    let principal = Principal::Reserved {
        module_id: module.into(),
    };
    dispatch(
        manager,
        Some(ManagementCarrier {
            principal: Some(&principal),
            scope,
        }),
        method,
        params,
    )
}

async fn eventually<T>(mut ready: impl FnMut() -> Option<T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(value) = ready() {
                break value;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("expected interleaving did not occur")
}

fn tasks(count: usize) -> Vec<Value> {
    vec![json!({"review":"staged"}); count]
}

fn snapshot_id(snapshot: &Value) -> &str {
    snapshot["request_id"].as_str().unwrap()
}

fn sample(name: &str, mut value: Value) {
    let normalize = |request: &mut Value| {
        request["request_id"] = json!("sk_fixture_request");
        request["started_at_ms"] = json!(1_000);
        for task in request["tasks"].as_array_mut().unwrap() {
            if task.get("model").is_some() {
                task["model"] = json!("openai/fixture-model");
            }
            if task.get("last_progress_at_ms").is_some() {
                task["last_progress_at_ms"] = json!(2_000);
            }
        }
    };
    // Indexing a missing member would add it to the sample.
    if let Some(result) = value.get_mut("result") {
        match result.get_mut("requests").and_then(Value::as_array_mut) {
            Some(requests) => requests.iter_mut().for_each(normalize),
            None => normalize(result),
        }
    }
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../test-vectors/sidekick-module-stop-v1")
        .join(name);
    let bytes = serde_json::to_string_pretty(&value).unwrap() + "\n";
    if std::env::var_os("SIDEKICK_STOP_UPDATE_VECTORS").is_some() {
        std::fs::write(path, bytes).unwrap();
    } else {
        assert_eq!(std::fs::read_to_string(path).unwrap(), bytes, "{name}");
    }
}

#[tokio::test]
async fn stops_one_running_reader_and_keeps_its_siblings() {
    let f = Fixture::new(None);
    let answer = f.start(tasks(3));
    let open = f.running(3).await;
    let id = snapshot_id(&open);
    for (index, task) in open["tasks"].as_array().unwrap().iter().enumerate() {
        assert_eq!(task["task"], index + 1);
        assert_eq!(task["state"], "running");
        assert!(task["model"].as_str().unwrap().starts_with("openai/"));
        assert!(!task.as_object().unwrap().contains_key("steps"));
        assert!(!task.as_object().unwrap().contains_key("input_tokens"));
    }
    let session = open["caller_session"].as_str().unwrap();
    let list = |session| {
        manage(
            &f.manager,
            MODULE,
            None,
            LIST,
            json!({"caller_session":session}),
        )
        .unwrap()
    };
    assert_eq!(list(session), json!({"requests":[open]}));
    assert_eq!(list("unrelated-session"), json!({"requests":[]}));
    sample("list.json", json!({"result":list(session)}));
    let stopped = f.stop(id, Some(&[2]));
    assert_eq!(stopped["tasks"][0]["state"], "running");
    assert_eq!(stopped["tasks"][1]["state"], "stopped");
    assert_eq!(stopped["tasks"][2]["state"], "running");
    sample("stop-one.json", json!({"result":stopped}));
    eventually(|| (f.runner.count("run.cancel") == 1).then_some(())).await;
    assert!(!answer.is_finished());
    f.finish_reader(&f.session(id, 1).unwrap());
    f.finish_reader(&f.session(id, 3).unwrap());
    let reply = tokio::time::timeout(Duration::from_secs(10), answer)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply["isError"], false, "{reply}");
    let text = reply["content"][0]["text"].as_str().unwrap();
    assert_eq!(text.matches(STOPPED_SECTION).count(), 1, "{text}");
    assert!(
        text.contains(&format!("## 2. review\n\n{STOPPED_SECTION}")),
        "{text}"
    );
    assert_eq!(f.runner.count("session.send"), 3);
    f.only_these_readers_are_cancelled(&[f.session(id, 2).unwrap()])
        .await;
    assert_eq!(
        reply["structuredContent"]["usage"]["models"]
            .as_array()
            .unwrap()
            .iter()
            .map(|model| model["runs"].as_u64().unwrap())
            .sum::<u64>(),
        3
    );
    assert_eq!(f.list(), json!({"requests":[]}));
    assert_eq!(
        f.stop(id, None)["tasks"]
            .as_array()
            .unwrap()
            .iter()
            .map(|task| task["state"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["answered", "stopped", "answered"]
    );
}

#[tokio::test]
async fn answer_and_stop_arbitrate_in_both_orders_and_the_final_reply_expires() {
    let f = Fixture::new(None);
    let answer = f.start(tasks(2));
    let open = f.running(2).await;
    let id = snapshot_id(&open);
    // Let reader 1 publish its answer before the stop. Reader 2 does not
    // publish a terminal runner event until after the stop has returned.
    f.finish_reader(&f.session(id, 1).unwrap());
    eventually(|| (f.list()["requests"][0]["tasks"][0]["state"] == "answered").then_some(())).await;
    let stopped = f.stop(id, None);
    assert_eq!(stopped["tasks"][0]["state"], "answered");
    assert_eq!(stopped["tasks"][0]["input_tokens"], 13);
    assert_eq!(stopped["tasks"][0]["cached_input_tokens"], 0);
    assert_eq!(stopped["tasks"][1]["state"], "stopped");
    f.finish_reader(&f.session(id, 2).unwrap());
    let reply = tokio::time::timeout(Duration::from_secs(10), answer)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply["isError"], false, "{reply}");
    let text = reply["content"][0]["text"].as_str().unwrap();
    assert!(
        !text
            .split_once("## 2. review")
            .unwrap()
            .0
            .contains(STOPPED_SECTION),
        "{text}"
    );
    assert!(text.ends_with(STOPPED_SECTION), "{text}");
    assert!(f
        .manager
        .store
        .sidekick_lane_answer(id, 2)
        .unwrap()
        .is_none());
    sample("stop-all.json", json!({"result":stopped}));
    let repeat = f.stop(id, None);
    assert_eq!(repeat, stopped);
    sample("repeat-after-end.json", json!({"result":repeat}));
    assert_eq!(f.list(), json!({"requests":[]}));

    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(10 * 60)).await;
    let expired = manage(&f.manager, MODULE, None, STOP, json!({"request_id":id})).unwrap_err();
    let missing = manage(
        &f.manager,
        MODULE,
        None,
        STOP,
        json!({"request_id":"sk_unknown"}),
    )
    .unwrap_err();
    assert_eq!(
        serde_json::to_vec(&expired).unwrap(),
        serde_json::to_vec(&missing).unwrap()
    );
    sample("expired.json", json!({"error":expired}));
}

#[tokio::test]
async fn stops_every_reader_before_any_answer_and_refuses_other_callers() {
    let f = Fixture::new(None);
    let answer = f.start(tasks(2));
    let open = f.running(2).await;
    let id = snapshot_id(&open);
    let args = json!({"request_id":id});
    let wrong = manage(&f.manager, "other-module", None, STOP, args.clone()).unwrap_err();
    let missing = manage(
        &f.manager,
        MODULE,
        None,
        STOP,
        json!({"request_id":"sk_unknown"}),
    )
    .unwrap_err();
    assert_eq!(wrong.code, "not_found");
    assert_eq!(
        serde_json::to_vec(&wrong).unwrap(),
        serde_json::to_vec(&missing).unwrap()
    );
    sample("wrong-module.json", json!({"error":wrong}));
    sample("unknown.json", json!({"error":missing}));
    assert_eq!(
        manage(&f.manager, "other-module", None, LIST, json!({})).unwrap(),
        json!({"requests":[]})
    );
    for (name, module, scope) in [
        (
            "fonso-refused.json",
            prefrontal_core::MODULE_ID,
            ScopeKind::Head,
        ),
        (
            "worker-refused.json",
            prefrontal_core::MODULE_ID,
            ScopeKind::Worker,
        ),
        ("scoped-module-refused.json", MODULE, ScopeKind::Head),
    ] {
        let error = manage(&f.manager, module, Some(&scope), STOP, args.clone()).unwrap_err();
        assert_eq!(error.code, "not_permitted");
        assert_eq!(
            manage(&f.manager, module, Some(&scope), LIST, json!({}))
                .unwrap_err()
                .code,
            "not_permitted"
        );
        sample(name, json!({"error":error}));
    }
    // A paired client's scope can be cleared before management dispatch.
    let app = manage(&f.manager, "callosum", None, STOP, args).unwrap_err();
    assert_eq!(app.code, "not_permitted");
    assert_eq!(
        manage(&f.manager, "callosum", None, LIST, json!({}))
            .unwrap_err()
            .code,
        "not_permitted"
    );
    sample("app-refused.json", json!({"error":app}));
    for (name, selection) in [
        ("empty-tasks.json", json!([])),
        ("repeated-task.json", json!([1, 1])),
        ("out-of-range-task.json", json!([1, 3])),
    ] {
        let error = manage(
            &f.manager,
            MODULE,
            None,
            STOP,
            json!({"request_id":id,"tasks":selection}),
        )
        .unwrap_err();
        assert_eq!(error.code, "invalid_request");
        sample(name, json!({"error":error}));
    }
    assert_eq!(
        f.list()["requests"][0],
        open,
        "invalid or unauthorized stops must change nothing"
    );
    f.stop(id, None);
    let reply = tokio::time::timeout(Duration::from_secs(10), answer)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply["errorCode"], "sidekick_stopped");
    assert_eq!(reply["content"][0]["text"], STOPPED_ERROR);
    f.only_these_readers_are_cancelled(&[f.session(id, 1).unwrap(), f.session(id, 2).unwrap()])
        .await;
    assert_eq!(f.runner.count("session.send"), 2);
}

#[tokio::test]
async fn queued_and_retrying_readers_never_send_after_they_are_stopped() {
    let f = Fixture::new(Some("sidekick.map"));
    let session = caller(&f.repo.root(), Some("primary")).session;
    let gate = f.manager.sidekick_inflight.module_session_gate(&session);
    let turn = gate.lock().await;
    let answer = f.start(tasks(1));
    let queued = eventually(|| f.list()["requests"][0].as_object().cloned()).await;
    let id = queued["request_id"].as_str().unwrap();
    assert_eq!(queued["tasks"][0]["state"], "queued");
    let dropped = f.start(tasks(1));
    let both = eventually(|| {
        let listed = f.list();
        (listed["requests"].as_array().unwrap().len() == 2).then_some(listed)
    })
    .await;
    assert_eq!(snapshot_id(&both["requests"][0]), id);
    let dropped_id = snapshot_id(&both["requests"][1]);
    dropped.abort();
    assert!(dropped.await.unwrap_err().is_cancelled());
    assert_eq!(f.list()["requests"].as_array().unwrap().len(), 1);
    assert_eq!(f.stop(dropped_id, None)["tasks"][0]["state"], "failed");
    assert_eq!(f.stop(id, None)["tasks"][0]["state"], "stopped");
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), answer)
            .await
            .unwrap()
            .unwrap()["errorCode"],
        "sidekick_stopped"
    );
    assert_eq!(f.runner.count("session.send"), 0);
    assert_eq!(f.runner.count("run.cancel"), 0);
    drop(turn);

    let answer = f.start(vec![json!({"map":"Find the reader code"})]);
    eventually(|| (!f.routing.inputs.lock().unwrap().is_empty()).then_some(())).await;
    let picks_before_stop = f.routing.inputs.lock().unwrap().len();
    let open = f.list()["requests"][0].clone();
    f.stop(snapshot_id(&open), None);
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(10), answer)
            .await
            .unwrap()
            .unwrap()["errorCode"],
        "sidekick_stopped"
    );
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(f.routing.inputs.lock().unwrap().len(), picks_before_stop);
    assert_eq!(f.runner.count("session.send"), 0);
    assert_eq!(f.runner.count("run.cancel"), 0);
}
