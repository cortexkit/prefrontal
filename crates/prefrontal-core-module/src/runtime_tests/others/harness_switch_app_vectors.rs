use super::{
    checks, status, AppSwitchOps, Harness, Model, Reply, CANCEL, CANCELLED, START, STATUS, WATCH,
};
use crate::bind_identity_tests::initialized_handler_at;
use crate::harness_switch_app::tests::{compatible_destination_describe, seed_source, AGENT};
use crate::HandlerOutcome;
use checks::{AgentWhere, StartReads};
use prefrontal_base::harness_move::sealed::HistoryRefusal;
use prefrontal_core_store::runner_head::switch_harness::{
    app::{
        AppSwitchCancel, AppSwitchPostpoint, FreezeBlocker, FreezeReceipt, SwitchCall, SwitchStep,
        SwitchStepState, SwitchStopCode,
    },
    StartSwitch, SwitchHistory,
};
use prefrontal_core_store::AlfonsoCoreStore;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::Path, sync::Mutex, time::Duration};
use subc_client_rs::test_support::{FrameType, ModuleHarness};
use subc_client_rs::{CatalogList, RouteBindRequest, RouteHandle};
use subc_protocol::{BindIdentity, Principal, RouteTarget};

/// The stop message recorded when a move to another harness gets stuck.
const STOPPED: &str = "The move to another harness stopped before it finished.";

const AT: i64 = 1_700_000_000_000;
const ID: &str = "00000000000000000000000000000001";
const DESTINATION: &str = "ses_00000000000000000000000000000042";

#[derive(Default)]
struct Samples(BTreeMap<String, String>);

impl Samples {
    fn add(&mut self, case: &str, method: &str, params: Value, replies: Vec<Value>) {
        let value = json!({
            "consumers": ["desktop", "phone"],
            "request": {"method": method, "params": params},
            "replies": replies,
        });
        let bytes = format!("{}\n", serde_json::to_string_pretty(&value).unwrap());
        assert!(self.0.insert(format!("{case}.json"), bytes).is_none());
    }

    fn status(&mut self, case: &str, store: &AlfonsoCoreStore) {
        self.add(case, STATUS, agent_params(), vec![read_status(store)]);
    }

    fn refusal(&mut self, method: &str, params: Value, reply: Reply<Value>, code: &str) {
        let error = match crate::management_request::refusal_causes::add(
            method,
            reply.unwrap_err().outcome(),
        ) {
            HandlerOutcome::Error { code, message } => json!({"code": code, "message": message}),
            HandlerOutcome::ErrorWithDetail {
                code,
                message,
                detail,
            } => {
                json!({"code": code, "message": message, "detail": detail})
            }
            _ => panic!("a switch refusal must be a wire error"),
        };
        assert_eq!(error["code"], code);
        let cause = &error["detail"]["causes"][0];
        let values = &cause["values"];
        match code {
            "same_harness" => {
                assert_eq!(cause["code"], "program_already_used");
                assert_eq!(values["fonso"]["id"], params["agentId"]);
                assert_eq!(values["program"]["id"], params["harness"]);
            }
            "agent_archived" | "agent_moving" | "switch_in_progress" | "move_check_unavailable" => {
                assert_eq!(values["fonso"]["id"], params["agentId"], "{code}: {error}");
            }
            "harness_unsupported" => assert_eq!(values["program"]["id"], params["harness"]),
            "model_not_served" => assert_eq!(values["model"]["id"], params["model"]["model"]),
            _ => {}
        }
        let op = if method == START { "start" } else { "cancel" };
        self.add(
            &format!("{op}-{}", code.replace('_', "-")),
            method,
            params,
            vec![error],
        );
    }

    /// Keep the earlier set's switch states, including samples replaced by a
    /// newer set. Only current refusal facts are recorded here.
    fn check_older_set(&self, set: &str, replaced: &[&str]) {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors")
            .join(set);
        let sums = fs::read_to_string(root.join("SHA256SUMS")).unwrap();
        let output =
            std::env::var_os("RECORD_HARNESS_SWITCH_SAMPLES").map(std::path::PathBuf::from);
        if let Some(output) = &output {
            fs::create_dir_all(output).unwrap();
        }
        let mut names = Vec::new();
        for line in sums.lines() {
            let (sum, name) = line.split_once("  ").unwrap();
            let bytes = fs::read_to_string(root.join(name)).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(&bytes)), sum, "{name}");
            if name == "README.md" {
                continue;
            }
            if !replaced.contains(&name) {
                let mut reply: Value = serde_json::from_str(&self.0[name]).unwrap();
                for frame in reply["replies"].as_array_mut().unwrap() {
                    // This set was captured before switch stops carried causes.
                    if let Some(stop) = frame
                        .get_mut("switch")
                        .and_then(|row| row.get_mut("stopped"))
                        .and_then(Value::as_object_mut)
                    {
                        stop.remove("causes");
                    }
                }
                let recorded = format!("{}\n", serde_json::to_string_pretty(&reply).unwrap());
                if let Some(output) = &output {
                    fs::write(output.join(name), recorded).unwrap();
                } else {
                    assert_eq!(recorded, bytes, "{name}");
                }
            }
            names.push(name);
        }
        assert!(replaced.iter().all(|name| names.contains(name)));
        assert!(self.0.keys().all(|name| names.contains(&name.as_str())));
    }

    fn check_or_record(mut self, set: &str, record_var: &str) {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../test-vectors")
            .join(set);
        let readme = fs::read_to_string(root.join("README.md")).unwrap();
        let sums: String = self
            .0
            .iter()
            .map(|(name, bytes)| (name.as_str(), bytes.as_str()))
            .chain([("README.md", readme.as_str())])
            .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
            .collect();
        self.0.insert("SHA256SUMS".into(), sums);
        if let Some(output) = std::env::var_os(record_var) {
            let output = if output == "1" { root } else { output.into() };
            fs::create_dir_all(&output).unwrap();
            for (name, bytes) in self.0 {
                fs::write(output.join(name), bytes).unwrap();
            }
        } else {
            for (name, bytes) in &self.0 {
                assert_eq!(
                    &fs::read_to_string(root.join(name)).unwrap(),
                    bytes,
                    "{name}"
                );
            }
            let json_count = fs::read_dir(root)
                .unwrap()
                .filter(|entry| {
                    entry
                        .as_ref()
                        .unwrap()
                        .path()
                        .extension()
                        .is_some_and(|ext| ext == "json")
                })
                .count();
            assert_eq!(json_count, self.0.len() - 1, "unexpected JSON sample");
        }
    }
}

fn agent_params() -> Value {
    json!({"agentId": AGENT})
}

fn start_params(harness: &str) -> Value {
    json!({"agentId": AGENT, "harness": harness, "model": {"provider": "anthropic", "model": "claude"}})
}

fn read_status(store: &AlfonsoCoreStore) -> Value {
    status(store, agent_params()).unwrap()
}

struct Reads {
    location: Result<AgentWhere, String>,
    model_served: bool,
    owners_served: bool,
    history: SwitchHistory,
}

impl Default for Reads {
    fn default() -> Self {
        Self {
            location: Ok(AgentWhere::Ready),
            model_served: true,
            owners_served: true,
            history: SwitchHistory::Sealed,
        }
    }
}

#[subc_client_rs::async_trait]
impl StartReads for Reads {
    async fn agent_where(&self, _: &str) -> Result<AgentWhere, String> {
        self.location.clone()
    }

    async fn head_choices(&self, _: Harness, _: &Model) -> Result<bool, String> {
        Ok(self.model_served)
    }

    async fn catalog(&self) -> Result<CatalogList, String> {
        let modules = if self.owners_served {
            serde_json::from_value(json!([
                {"module_id": "thalamus-harness", "roles": [], "control_ops": [
                    "harness_move.freeze", "harness_move.translate", "harness_move.list_page",
                    "harness_move.abort", "harness_move.install_view"
                ]},
                {"module_id": "magic-context", "roles": [], "control_ops": [
                    "wrapup.start", "summarizer.read", "summarizer.watch", "move.check", "move.run"
                ]},
                {"module_id": "broca", "roles": [], "control_ops": [
                    "harness_move.list_page", "session.import"
                ]},
                {"module_id": "aft", "roles": [], "control_ops": ["agent_data.copy_session"]}
            ]))
            .unwrap()
        } else {
            Vec::new()
        };
        Ok(CatalogList {
            generation: 1,
            modules,
            subc_ops: Vec::new(),
        })
    }

    /// The sample runner declares the sealed move from OpenCode 2 to Claude Code.
    async fn runner_describe(
        &self,
        _: &prefrontal_core_store::runner_head::RunnerHeadBinding,
    ) -> Result<Value, String> {
        Ok(json!({"harness_move":{"format":"harness-move/v1","within":[
            {"from":"opencode2","to":"claude-code"}
        ]}}))
    }

    async fn destination_describe(&self, harness: Harness) -> Result<Value, String> {
        Ok(compatible_destination_describe(harness))
    }

    async fn history(
        &self,
        _: &prefrontal_core_store::runner_head::RunnerHeadBinding,
        _: Harness,
    ) -> Result<Result<SwitchHistory, HistoryRefusal>, String> {
        Ok(Ok(self.history))
    }
}

async fn capture_start(samples: &mut Samples) {
    let (handler, _) = initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    seed_source(store, "opencode2");
    let never_signal = |_: &str| panic!("a refused start must not wake the driver");
    let ops = AppSwitchOps {
        store,
        signal_switch_driver: &never_signal,
    };
    let ready = Reads::default();
    let params = start_params("claude-code");
    let mut unknown = params.clone();
    unknown["agentId"] = json!("missing-head");
    for (code, request, reads) in [
        (
            "invalid_params",
            start_params("not-a-harness"),
            Reads::default(),
        ),
        ("agent_unknown", unknown, Reads::default()),
        (
            "agent_moving",
            params.clone(),
            Reads {
                location: Ok(AgentWhere::Moving),
                ..Reads::default()
            },
        ),
        (
            "agent_archived",
            params.clone(),
            Reads {
                location: Ok(AgentWhere::Archived),
                ..Reads::default()
            },
        ),
        ("same_harness", start_params("opencode2"), Reads::default()),
        (
            "model_not_served",
            params.clone(),
            Reads {
                model_served: false,
                ..Reads::default()
            },
        ),
        (
            "move_unavailable",
            params.clone(),
            Reads {
                owners_served: false,
                ..Reads::default()
            },
        ),
        (
            "move_check_unavailable",
            params.clone(),
            Reads {
                location: Err("test owner did not answer".into()),
                ..Reads::default()
            },
        ),
    ] {
        let reply = ops.start(request.clone(), &reads).await;
        samples.refusal(START, request, reply, code);
    }
    assert!(store
        .latest_app_runner_head_switch(AGENT)
        .unwrap()
        .is_none());

    let (unsupported, _) = initialized_handler_at();
    let unsupported_state = unsupported.state().unwrap();
    seed_source(&unsupported_state.store, "broca");
    let unsupported_ops = AppSwitchOps {
        store: &unsupported_state.store,
        signal_switch_driver: &never_signal,
    };
    samples.refusal(
        START,
        params.clone(),
        unsupported_ops.start(params.clone(), &ready).await,
        "harness_unsupported",
    );

    let signals = Mutex::new(Vec::new());
    let start = AppSwitchOps {
        store,
        signal_switch_driver: &|id| signals.lock().unwrap().push(id.to_owned()),
    };
    // Keep the accepted reply for a request without a notice: this chat has
    // already moved with sealed parts, so the first-move notice is not needed.
    crate::harness_switch_app::tests::sealed::commit_sealed_switch(store);
    let mut reply = start.start(params.clone(), &ready).await.unwrap();
    let row = store.latest_app_runner_head_switch(AGENT).unwrap().unwrap();
    assert_eq!(reply["switchId"], row.id);
    assert_eq!(*signals.lock().unwrap(), [row.id]);
    reply["switchId"] = json!(ID);
    samples.add("start", START, params.clone(), vec![reply]);

    let different = start_params("broca");
    samples.refusal(
        START,
        different.clone(),
        ops.start(different, &ready).await,
        "switch_in_progress",
    );

    // Break the fixture's table only to exercise the handler's real store error path.
    store
        .with_board_write_for_test(|c| c.execute_batch("DROP TABLE runner_head_harness_switch"))
        .unwrap();
    samples.refusal(
        START,
        params.clone(),
        ops.start(params, &ready).await,
        "store_unavailable",
    );
}

fn begin(store: &AlfonsoCoreStore, target: &str) {
    let source = store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(
        store
            .start_app_runner_head_switch(ID, AGENT, Some(&source), target, &source.model, AT)
            .unwrap(),
        StartSwitch::Held
    );
}

fn advance(store: &AlfonsoCoreStore, from: SwitchStep, to: SwitchStep) {
    assert!(store
        .set_app_runner_head_switch_step(ID, from, to, SwitchStepState::Running, None, AT + 1)
        .unwrap());
}

fn reach_wrap_up(store: &AlfonsoCoreStore) {
    assert!(store.mark_runner_head_switch_drained(ID, AT + 1).unwrap());
    advance(store, SwitchStep::Hold, SwitchStep::WrapUp);
}

fn wait_on_wrap_up(store: &AlfonsoCoreStore) -> Value {
    let until = AT + 60_000;
    let progress = json!({
        "state": "waiting", "on": "account", "until_ms": until,
        "wrapup": {"started_ms": AT + 1, "total_messages": 20, "done_messages": 8, "runs_done": 1}
    });
    assert!(store
        .record_app_runner_head_switch_progress(
            ID,
            &progress,
            SwitchStepState::Waiting,
            Some(until),
            AT + 2
        )
        .unwrap());
    progress
}

fn enter_postpoint(store: &AlfonsoCoreStore) {
    assert_eq!(
        store
            .enter_app_runner_head_switch_postpoint(ID, AT + 3)
            .unwrap(),
        AppSwitchPostpoint::Entered
    );
}

async fn capture_steps(samples: &mut Samples) {
    use SwitchStep::*;

    let (handler, _) = initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    seed_source(store, "opencode2");
    begin(store, "broca");
    samples.status("status-pending", store);
    advance(store, Hold, Hold);
    samples.status("status-hold-running", store);
    assert!(store
        .set_app_runner_head_switch_step(ID, Hold, Hold, SwitchStepState::Waiting, None, AT + 1)
        .unwrap());
    samples.status("status-hold-waiting", store);
    assert!(store
        .mark_app_runner_head_switch_call_attempted(ID, SwitchCall::Freeze, AT + 1)
        .unwrap());
    let blocker = FreezeBlocker {
        code: "tool_call_in_flight".into(),
        text: "the session has a held or in-flight tool call".into(),
        run_id: Some("run-busy".into()),
        call_id: Some("call-running".into()),
        tool: Some("peer_send".into()),
        since_ms: Some(AT - 1000),
    };
    assert!(store
        .record_app_runner_head_switch_freeze_reply(ID, FreezeReceipt::Busy, Some(&blocker), AT + 1)
        .unwrap());
    let blocked = read_status(store);
    assert_eq!(
        blocked["switch"]["steps"][0],
        json!({
            "name": "hold", "state": "waiting",
            "blocker": {
                "code": "tool_call_in_flight",
                "text": "the session has a held or in-flight tool call",
                "tool": "peer_send",
                "since_ms": AT - 1000,
            },
        })
    );
    samples.add("status-hold-blocked", STATUS, agent_params(), vec![blocked]);
    assert!(store
        .record_app_runner_head_switch_freeze_reply(ID, FreezeReceipt::Frozen, None, AT + 1)
        .unwrap());
    assert!(read_status(store)["switch"]["steps"][0]
        .get("blocker")
        .is_none());
    reach_wrap_up(store);
    wait_on_wrap_up(store);
    samples.status("status-wrap-up-waiting", store);
    let finished = json!({
        "state": "idle",
        "wrapup": {
            "started_ms": AT + 1, "total_messages": 20, "done_messages": 20,
            "runs_done": 2, "ended": "finished", "through_message_id": "mid-finished"
        }
    });
    assert!(store
        .record_app_runner_head_switch_progress(ID, &finished, SwitchStepState::Done, None, AT + 3)
        .unwrap());
    advance(store, WrapUp, Translate);
    samples.status("status-translate", store);
    advance(store, Translate, Import);
    samples.status("status-import", store);

    let mut destination = store.runner_head_binding(AGENT).unwrap().unwrap();
    destination.harness = "broca".into();
    destination.runner_module = "broca".into();
    destination.native_session = DESTINATION.into();
    destination.plan_identity.clear();
    destination.adopted_at_ms = None;
    destination.host_started_at_ms = None;
    assert!(store
        .pin_app_runner_head_switch_destination_name(ID, DESTINATION, AT + 2)
        .unwrap());
    assert!(store
        .stage_runner_head_switch(ID, &destination, AT + 2)
        .unwrap());

    advance(store, Import, Check);
    samples.status("status-check", store);
    enter_postpoint(store);
    samples.status("status-code-history", store);
    advance(store, CodeHistory, MoveMemory);
    samples.status("status-move-memory", store);
    let ops = AppSwitchOps {
        store,
        signal_switch_driver: &|_| panic!("a refused cancel must not wake the driver"),
    };
    let params = json!({"switchId": ID});
    samples.refusal(
        CANCEL,
        params.clone(),
        ops.cancel(params).await,
        "switch_not_cancellable",
    );

    advance(store, MoveMemory, FirstView);
    samples.status("status-first-view", store);
    samples.add(
        "status-unknown-step",
        STATUS,
        agent_params(),
        vec![rename_step_for_app_reader_test(read_status(store))],
    );
    advance(store, FirstView, Start);
    samples.status("status-start", store);

    destination.plan_identity = "destination-plan".into();
    assert!(store.pin_runner_head_switch_plan(ID, &destination).unwrap());
    assert!(store
        .mark_app_runner_head_switch_call_attempted(ID, SwitchCall::FirstSend, AT + 4)
        .unwrap());
    assert!(store
        .record_app_runner_head_switch_accepted_first_send(
            ID,
            &json!({"state": "active", "run_id": "run-first"}),
            AT + 5
        )
        .unwrap());
    assert!(store
        .confirm_runner_head_switch_adopted(ID, AT + 6)
        .unwrap());
    assert!(store.finish_runner_head_switch(ID, AT + 7).unwrap());
    samples.status("status-done", store);
}

fn rename_step_for_app_reader_test(mut reply: Value) -> Value {
    // The store enums are closed. Change only the captured step name to model a
    // newer server without teaching this server to accept an unknown step.
    let record = &mut reply["switch"];
    let previous = record["step"].take();
    let future = json!("future_step");
    let steps = record["steps"].as_array_mut().unwrap();
    let current = steps
        .iter_mut()
        .find(|step| step["name"] == previous)
        .unwrap();
    current["name"] = future.clone();
    record["step"] = future;
    reply
}

async fn capture_cancel(samples: &mut Samples, confirm: bool) {
    let (handler, _) = initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    seed_source(store, "opencode2");
    begin(store, "claude-code");
    reach_wrap_up(store);
    wait_on_wrap_up(store);

    let signals = Mutex::new(Vec::new());
    let fake_driver = |id: &str| {
        signals.lock().unwrap().push(id.to_owned());
        if confirm {
            assert!(store.abort_runner_head_switch(id, AT + 3).unwrap());
        }
    };
    let ops = AppSwitchOps {
        store,
        signal_switch_driver: &fake_driver,
    };
    let params = json!({"switchId": ID});
    let started = tokio::time::Instant::now();
    let reply = ops.cancel(params.clone()).await.unwrap();
    assert_eq!(*signals.lock().unwrap(), [ID]);
    assert_eq!(reply, read_status(store));
    let record = &reply["switch"];
    assert_eq!(record["step"], "wrap_up");
    assert_eq!(record["steps"][1]["state"], "failed");
    assert_eq!(record["stopped"]["code"], "cancelled");
    assert_eq!(record["cancellable"], false);

    let case = if confirm {
        assert_eq!(record["state"], "aborted");
        samples.status("status-aborted-cancelled", store);
        "cancel-before-point-of-no-return"
    } else {
        assert!(started.elapsed() >= super::CANCEL_WAIT);
        assert_eq!(record["state"], "running");
        assert!(record["endedAtMs"].is_null());
        "cancel-chain-started"
    };
    samples.add(case, CANCEL, params, vec![reply]);
}

fn capture_stopped(samples: &mut Samples) {
    for (case, stopped) in [
        ("status-aborted-check-failed", SwitchStopCode::CheckFailed),
        ("status-stuck-timed-out", SwitchStopCode::TimedOut),
        (
            "status-stuck-abort-unconfirmed",
            SwitchStopCode::AbortUnconfirmed,
        ),
        ("status-stuck-move-failed", SwitchStopCode::MoveFailed),
        (
            "status-stuck-source-advanced",
            SwitchStopCode::SourceAdvanced,
        ),
    ] {
        let (handler, _) = initialized_handler_at();
        let state = handler.state().unwrap();
        let store = &state.store;
        seed_source(store, "opencode2");
        begin(store, "claude-code");
        reach_wrap_up(store);
        advance(store, SwitchStep::WrapUp, SwitchStep::Translate);
        advance(store, SwitchStep::Translate, SwitchStep::Check);

        match stopped {
            SwitchStopCode::CheckFailed => {
                assert!(store
                    .begin_app_runner_head_switch_check_abort(
                        ID,
                        STOPPED,
                        &json!({"obstacles":[
                            {"code":"history_changed","count":1},
                            {"code":"history_changed","count":2}
                        ]}),
                        AT + 2
                    )
                    .unwrap());
                assert!(store.abort_runner_head_switch(ID, AT + 3).unwrap());
            }
            SwitchStopCode::AbortUnconfirmed => {
                assert_eq!(
                    store
                        .cancel_app_runner_head_switch(ID, CANCELLED, AT + 2)
                        .unwrap(),
                    AppSwitchCancel::Started
                );
                assert!(store
                    .mark_app_runner_head_switch_stuck(ID, stopped, STOPPED, AT + 2 + 3_600_000)
                    .unwrap());
            }
            _ => {
                enter_postpoint(store);
                advance(store, SwitchStep::CodeHistory, SwitchStep::MoveMemory);
                let at = if stopped == SwitchStopCode::TimedOut {
                    AT + 3 + 3_600_000
                } else {
                    AT + 4
                };
                assert!(store
                    .mark_app_runner_head_switch_stuck(ID, stopped, STOPPED, at)
                    .unwrap());
            }
        }
        let expected_detail = (stopped == SwitchStopCode::CheckFailed).then(|| json!({
            "obstacles":[{"code":"history_changed","count":1},{"code":"history_changed","count":2}]
        }));
        // Magic Context's own check of the moved memory stopped this one.
        let cause = if stopped == SwitchStopCode::CheckFailed {
            json!({"code":"switch_part_refused", "group":"other",
                "values":{"module":{"id":"magic-context"}}})
        } else {
            json!({"code":"switch_stopped", "group":"other"})
        };
        let mut expected = json!({"code":stopped.as_str(), "message":STOPPED, "causes":[cause]});
        if let Some(detail) = expected_detail {
            expected["detail"] = detail;
        }
        assert_eq!(read_status(store)["switch"]["stopped"], expected);
        samples.status(case, store);
    }
}

fn capture_stalled_wrap_up(samples: &mut Samples) {
    let (handler, _) = initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    seed_source(store, "opencode2");
    begin(store, "claude-code");
    reach_wrap_up(store);
    assert!(store
        .record_app_runner_head_switch_progress(
            ID,
            &json!({"state":"waiting", "wrapup":{"done_messages":0, "total_messages":2}}),
            SwitchStepState::Waiting,
            None,
            AT + 1,
        )
        .unwrap());
    let stalled_at = AT + 1 + 3_600_000;
    assert!(store.begin_app_runner_head_switch_wrap_up_abort(
        ID,
        SwitchStopCode::WrapUpStalled,
        "Magic Context's summary of this chat's history made no progress for an hour. Nothing moved; try again later.",
        &json!({"reason":"no_progress"}),
        stalled_at,
    ).unwrap());
    assert!(store.abort_runner_head_switch(ID, stalled_at + 1).unwrap());
    samples.status("status-aborted-wrap-up-stalled", store);
}

/// The chat needed a summary first, and a spending limit kept it from being written.
fn capture_spend_limit(samples: &mut Samples) {
    let (handler, _) = initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    seed_source(store, "opencode2");
    begin(store, "claude-code");
    reach_wrap_up(store);
    assert!(store
        .begin_app_runner_head_switch_wrap_up_abort(
            ID,
            SwitchStopCode::WrapUpFailed,
            "This chat needs a summary before it can move, but a spending limit is reached. Nothing moved; raise the limit, or try again when it starts anew.",
            &json!({"reason":"spend_limit", "resets_at_ms":AT + 7_200_000}),
            AT + 1,
        )
        .unwrap());
    assert!(store.abort_runner_head_switch(ID, AT + 2).unwrap());
    assert_eq!(
        read_status(store)["switch"]["stopped"]["causes"],
        json!([{"code":"switch_summary_spend_limit", "group":"limit",
            "values":{"resets":AT + 7_200_000}}])
    );
    samples.status("status-aborted-spend-limit", store);
}

fn capture_stalled_check(samples: &mut Samples) {
    let (handler, _) = initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    seed_source(store, "opencode2");
    begin(store, "claude-code");
    reach_wrap_up(store);
    advance(store, SwitchStep::WrapUp, SwitchStep::Translate);
    advance(store, SwitchStep::Translate, SwitchStep::Check);
    let stalled_at = AT + 1 + 3_600_000;
    assert!(store.begin_app_runner_head_switch_check_stalled(
        ID,
        "Magic Context didn't finish checking this chat's memory move within an hour. Nothing moved; try again later.",
        stalled_at,
    ).unwrap());
    assert!(store.abort_runner_head_switch(ID, stalled_at + 1).unwrap());
    samples.status("status-aborted-check-stalled", store);
}

async fn request(
    module: &mut ModuleHarness,
    route: RouteHandle,
    method: &str,
    params: Value,
) -> u64 {
    let bytes = serde_json::to_vec(&json!({"method": method, "params": params})).unwrap();
    module.send_request(route, bytes).await
}

async fn notice(module: &mut ModuleHarness, route: RouteHandle, corr: u64) -> Value {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let frame = module
                .next_frame()
                .await
                .expect("the handler stays connected");
            if frame.header.channel == route.channel && frame.header.corr == corr {
                assert_eq!(frame.header.ty, FrameType::StreamData);
                break serde_json::from_slice(&frame.body).unwrap();
            }
        }
    })
    .await
    .expect("watch did not send the next frame")
}

fn fleet_row(fleet: &Value) -> &Value {
    fleet["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["agentId"] == AGENT)
        .unwrap_or_else(|| panic!("fleet reply omitted the sample agent: {fleet}"))
}

fn replace_fleet_token(frame: &mut Value, key: &str, seq: u64) {
    assert!(
        frame[key].is_string(),
        "fleet reply omitted its {key}: {frame}"
    );
    frame[key] = json!(format!("00000000000000000000000000000000:{seq}"));
}

async fn capture_watches(samples: &mut Samples) {
    let (handler, _) = initialized_handler_at();
    let state = handler.state().unwrap();
    let store = &state.store;
    seed_source(store, "opencode2");
    let mut module = ModuleHarness::start(|_| handler, std::iter::empty()).await;
    let route = module
        .bind_route(
            RouteBindRequest::new(
                RouteHandle::detached(197, 1),
                RouteTarget::ManagementSurface {
                    module_id: prefrontal_core::MODULE_ID.into(),
                },
                BindIdentity::new("fed-phone:00f1e2d3c4b5a697", "ckios-install"),
            )
            .with_principal(Principal::Reserved {
                module_id: "callosum".into(),
            }),
        )
        .await;

    let corr = request(&mut module, route, WATCH, agent_params()).await;
    let initial = notice(&mut module, route, corr).await;
    assert_eq!(initial, json!({"kind": "resync", "switch": null}));
    begin(store, "claude-code");
    let begun = notice(&mut module, route, corr).await;
    assert_eq!(begun["kind"], "changes");
    assert_eq!(begun["switch"], read_status(store)["switch"]);
    reach_wrap_up(store);
    let wrap_up = notice(&mut module, route, corr).await;
    assert_eq!(wrap_up["switch"]["step"], "wrap_up");
    let progress = wait_on_wrap_up(store);
    let waiting = notice(&mut module, route, corr).await;
    assert_eq!(waiting["kind"], "changes");
    assert_eq!(waiting["switch"]["steps"][1]["progress"], progress);
    samples.add(
        "switch-status-watch",
        WATCH,
        agent_params(),
        vec![initial, begun, wrap_up, waiting],
    );
    module.cancel_request(route, corr).await;

    let summary = json!({"switchId": ID, "state": "running", "to": {"harness": "claude-code"}});
    let corr = request(&mut module, route, "fleet.status", json!({})).await;
    let reply = module.read_reply(route, corr).await;
    assert_eq!(reply.header.ty, FrameType::Response);
    let mut result = serde_json::from_slice::<Value>(&reply.body).unwrap()["result"].take();
    assert_eq!(fleet_row(&result)["switch"], summary);
    replace_fleet_token(&mut result, "token", 1);
    samples.add("fleet-status", "fleet.status", json!({}), vec![result]);

    let corr = request(&mut module, route, "fleet.status_watch", json!({})).await;
    let mut initial = notice(&mut module, route, corr).await;
    assert_eq!(initial["kind"], "resync");
    assert_eq!(fleet_row(&initial)["switch"], summary);
    assert_eq!(
        store
            .cancel_app_runner_head_switch(ID, CANCELLED, AT + 3)
            .unwrap(),
        AppSwitchCancel::Started
    );
    assert!(store.abort_runner_head_switch(ID, AT + 4).unwrap());
    let mut removal = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let frame = notice(&mut module, route, corr).await;
            assert_eq!(frame["kind"], "changes");
            if frame["agents"]
                .as_array()
                .unwrap()
                .iter()
                .any(|row| row["agentId"] == AGENT && row.get("switch") == Some(&Value::Null))
            {
                break frame;
            }
        }
    })
    .await
    .expect("fleet watch did not send an explicit switch removal");
    replace_fleet_token(&mut initial, "cursor", 1);
    replace_fleet_token(&mut removal, "cursor", 2);
    samples.add(
        "fleet-status-watch",
        "fleet.status_watch",
        json!({}),
        vec![initial, removal],
    );
    module.shutdown().await;
}

#[path = "harness_switch_sealed_vectors.rs"]
mod harness_switch_sealed_vectors;
#[path = "harness_switch_targets_vectors.rs"]
mod harness_switch_targets_vectors;
#[path = "plan_change_fleet_vectors.rs"]
mod plan_change_fleet_vectors;

/// Samples in `harness-switch-app-v1` that list the copy of the undo history as
/// a step. Apps aren't told about that step any more, so `harness-switch-app-v2`
/// has the same samples without it.
const LISTED_UNDO_HISTORY: &[&str] = &[
    "cancel-before-point-of-no-return.json",
    "cancel-chain-started.json",
    "status-aborted-cancelled.json",
    "status-aborted-check-failed.json",
    "status-aborted-check-stalled.json",
    "status-aborted-wrap-up-stalled.json",
    "status-check.json",
    "status-code-history.json",
    "status-done.json",
    "status-first-view.json",
    "status-hold-blocked.json",
    "status-hold-running.json",
    "status-hold-waiting.json",
    "status-import.json",
    "status-move-memory.json",
    "status-pending.json",
    "status-start.json",
    "status-stuck-abort-unconfirmed.json",
    "status-stuck-move-failed.json",
    "status-stuck-source-advanced.json",
    "status-stuck-timed-out.json",
    "status-translate.json",
    "status-unknown-step.json",
    "status-wrap-up-waiting.json",
    "switch-status-watch.json",
];

/// A module refused a step. The sentences are the driver's
/// (`harness_move/driver/owner.rs`), whose tests hold them as well.
fn capture_refused_step(samples: &mut Samples) {
    for undone in [true, false] {
        let (handler, _) = initialized_handler_at();
        let state = handler.state().unwrap();
        let store = &state.store;
        seed_source(store, "opencode2");
        begin(store, "claude-code");
        reach_wrap_up(store);
        advance(store, SwitchStep::WrapUp, SwitchStep::Translate);
        let refused = SwitchStopCode::OwnerRefused;
        if undone {
            assert!(store
                .begin_app_runner_head_switch_owner_abort(
                    ID,
                    SwitchStep::Translate,
                    refused,
                    "Third-Party Harnesses refused a step of the move, so nothing moved. The Fonso goes on where it was.",
                    &json!({"module": "thalamus-harness", "call": SwitchCall::Translate,
                        "code": "invalid_params", "message": "no such model"}),
                    Some(SwitchCall::Translate),
                    false,
                    AT + 2,
                )
                .unwrap());
            assert!(store.abort_runner_head_switch(ID, AT + 3).unwrap());
            samples.status("status-aborted-step-refused", store);
        } else {
            advance(store, SwitchStep::Translate, SwitchStep::Check);
            enter_postpoint(store);
            advance(store, SwitchStep::CodeHistory, SwitchStep::MoveMemory);
            assert!(store
                .mark_app_runner_head_switch_stuck_with_detail(
                    ID,
                    refused,
                    "Magic Context refused a step of the move, so the move couldn't finish.",
                    Some(
                        &json!({"module": "magic-context", "call": SwitchCall::MoveRun,
                        "code": "history_changed", "message": "the old chat has newer messages"})
                    ),
                    AT + 4,
                )
                .unwrap());
            samples.status("status-stuck-step-refused", store);
        }
    }
}

async fn capture_app_replies() -> Samples {
    let mut samples = Samples::default();
    capture_start(&mut samples).await;
    capture_steps(&mut samples).await;
    capture_stopped(&mut samples);
    capture_stalled_wrap_up(&mut samples);
    capture_stalled_check(&mut samples);
    capture_cancel(&mut samples, true).await;
    tokio::time::pause();
    capture_cancel(&mut samples, false).await;
    tokio::time::resume();
    capture_watches(&mut samples).await;
    samples
}

#[tokio::test]
async fn harness_switch_app_real_handler_samples() {
    // The old sample of this start asked for a move to Pi, which was no harness then.
    let replaced = [&["start-invalid-params.json"][..], LISTED_UNDO_HISTORY].concat();
    capture_app_replies()
        .await
        .check_older_set("harness-switch-app-v1", &replaced);
}
