//! Whole switches that leave a chat's closed messages in sealed parts, over a
//! daemon that records every request, its route and its scope.

use std::collections::BTreeMap;

use cortexkit_role_llm_runner::{
    capabilities::{self, SEALED_HISTORY},
    ops, vectors,
};
use prefrontal_base::harness_move::start::NewSwitch;
use prefrontal_core_module::harness_move_clients;
use prefrontal_core_store::runner_head::switch_harness::SwitchHistory;
use tokio::sync::{mpsc, oneshot};

use super::{owners::Reply, *};

const ID: &str = "sealed-round";
/// The session that a read of a harness's own description names.
const DESCRIBE: &str = "prefrontal-switch-describe";
const PAIRS: [(&str, &str); 3] = [
    ("opencode2", "claude-code"),
    ("opencode2", BROCA),
    (BROCA, "opencode2"),
];

fn recorded(name: &str) -> Value {
    let (_, contents) = vectors::sealed_history::FILES
        .iter()
        .find(|(file, _)| *file == name)
        .unwrap();
    serde_json::from_str(contents).unwrap()
}

fn runner(harness: &str) -> &'static str {
    if harness == BROCA {
        BROCA
    } else {
        THALAMUS
    }
}

/// A freeze sample as a runner answers it that names the chat's formats.
fn frozen(sample: &str) -> Value {
    let mut answer = recorded(sample);
    answer["sealed"]["formats"] = recorded("head-sealed-formats.json")["sealed_formats"].take();
    answer
}

/// Both runners answer with the contract's samples, and each reads the other's
/// parts.
fn answer(call: &Call) -> Option<Reply> {
    if !matches!(call.owner.as_str(), THALAMUS | BROCA) {
        return None;
    }
    let result = match call.method.as_str() {
        "role.describe" if call.route["identity"]["session"] == DESCRIBE => {
            let mut describe = sealing_describe(&call.owner, &[&call.owner, "maple", "cedar"]);
            let mut formats = recorded("head-sealed-formats.json")["sealed_formats"].take();
            formats[&call.owner] = json!(["record/v1"]);
            describe["sealed_history"]["formats"] = formats;
            describe
        }
        ops::HARNESS_MOVE_FREEZE => frozen("freeze-does-not-fit.json"),
        ops::HARNESS_MOVE_EXPORT => recorded("export-answer.json"),
        // The id of the new session is the harness's own, not the name.
        ops::HARNESS_MOVE_IMPORT => recorded("import-answer.json"),
        ops::HARNESS_MOVE_ABORT | ops::HARNESS_MOVE_RELEASE_PACKAGE | ops::SEALED_HISTORY_LEAVE => {
            json!({})
        }
        "session.install_view" => json!({"version":1, "checksum":"moved-view"}),
        _ => return None,
    };
    Some(Reply::Answer(Ok(json!({ "result": result }))))
}

/// What a sealed switch sends to anyone, in order, without the reads that a
/// start on Third-Party Harnesses makes for its plan.
fn switch_calls(calls: &[Call]) -> Vec<Call> {
    calls
        .iter()
        .filter(|call| {
            call.method.starts_with("harness_move.")
                || call.method.starts_with("sealed_history.")
                || matches!(
                    call.method.as_str(),
                    "wrapup.start"
                        | "move.check"
                        | "move.run"
                        | "agent_data.copy_session"
                        | "session.install_view"
                        | "session.import"
                        | "session.release"
                        | "harness.host_start"
                        | "session.adopt"
                        | "session.send"
                        | "agent.register_session"
                        | "agent.end_session"
                )
        })
        .cloned()
        .collect()
}

fn open(rig: &Rig, target: &str) {
    let store = &rig.state.store;
    let source = store.runner_head_binding(AGENT).unwrap().unwrap();
    assert_eq!(
        store
            .start_sealed_runner_head_switch(
                ID,
                AGENT,
                Some(&source),
                target,
                &source.model,
                now_ms() as i64,
            )
            .unwrap(),
        StartSwitch::Sealing
    );
}

/// One run of this module: its own runtime, connections and driver over the
/// store that outlives it. Stopping it drops every call under way.
struct Run {
    stop: oneshot::Sender<()>,
    thread: JoinHandle<()>,
}

impl Run {
    fn start(rig: &Rig) -> Self {
        let (stop, stopped) = oneshot::channel();
        let (store, root) = (rig.state.store.clone(), rig.root.clone());
        let thread = tokio::task::spawn_blocking(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    use prefrontal_core_module::persona_selection_test_support::{
                        default_persona_pin, publish_catalog,
                    };
                    let mut manager = ManagerRuntime::new_for_tests(
                        store,
                        root.join("subc.json"),
                        root.join("store.sqlite"),
                        root.clone(),
                    );
                    manager.use_route_cooldown_recorder_for_test(Arc::new(model_list::Loaded));
                    publish_catalog(&manager, &root, &[default_persona_pin(&root)]).await;
                    let registry = harness_move_clients::registry(&manager);
                    registry.start_existing().unwrap();
                    let _ = stopped.await;
                });
        });
        Self { stop, thread }
    }

    async fn stop(self) {
        let _ = self.stop.send(());
        self.thread.await.unwrap();
    }
}

fn expected_calls(from: &str, to: &str) -> Vec<(&'static str, &'static str)> {
    let (source, destination) = (runner(from), runner(to));
    let mut expected = vec![
        (source, "harness_move.freeze"),
        (CONTEXT, "wrapup.start"),
        // The source seals up to the new summary only when it is asked again.
        (source, "harness_move.freeze"),
        (source, "harness_move.export"),
        (destination, "harness_move.import"),
    ];
    expected.extend_from_slice(MEMORY);
    expected.push((destination, "session.install_view"));
    if to == BROCA {
        expected.push((BROCA, "session.send"));
    } else {
        expected.extend([
            (THALAMUS, "harness.host_start"),
            (THALAMUS, "session.adopt"),
        ]);
    }
    expected.extend_from_slice(ENTORHINAL_CUTOVER);
    expected.extend([
        (source, "harness_move.release_package"),
        (source, "sealed_history.leave"),
    ]);
    expected
}

fn assert_requests(rig: &Rig, from: &str, to: &str, calls: &[Call]) {
    let name = rig.row(ID).destination.unwrap().native_session;
    assert!(name.starts_with("ses_") && name.len() == 36, "{name}");
    let find = |method: &str| {
        calls
            .iter()
            .find(|call| call.method == method)
            .unwrap_or_else(|| panic!("{method} was not sent"))
    };
    let model = json!({"provider":"anthropic", "model":"claude"});
    let parts = recorded("parts.json");
    for (method, params) in [
        (
            "harness_move.freeze",
            // Nobody knows this model's limit here, so none is sent.
            json!({"move_id":ID, "request_key":format!("{ID}:freeze"),
                "sealed":{"to":{"harness":to, "model":model}}}),
        ),
        (
            "harness_move.export",
            json!({"move_id":ID, "request_key":format!("{ID}:export"), "through_mid":"msg-1651",
                "reader":runner(to), "sealed":true}),
        ),
        (
            "harness_move.import",
            json!({"move_id":ID, "request_key":format!("{ID}:import"), "to":to, "model":model,
                "session_name":name, "sealed":{"parts":parts},
                "package":{"runner_module":runner(from), "package_id":"package-one", "bytes":1082,
                    "sha256":recorded("export-answer.json")["sha256"]}}),
        ),
        (
            "session.install_view",
            json!({"view":{"checkpoint":"moved"}, "tag_checkpoint":1}),
        ),
        (
            "harness_move.release_package",
            json!({"package_id":"package-one"}),
        ),
        (
            "sealed_history.leave",
            json!({"move_id":ID, "request_key":format!("{ID}:leave")}),
        ),
    ] {
        assert_eq!(find(method).params, params, "{from} -> {to}: {method}");
    }
    // The freeze after the summary differs from the first one only in its key.
    let freezes: Vec<_> = calls
        .iter()
        .filter(|call| call.method == ops::HARNESS_MOVE_FREEZE)
        .collect();
    assert_eq!(freezes.len(), 2, "{from} -> {to}");
    let mut repeated = freezes[0].params.clone();
    repeated["request_key"] = json!(format!("{ID}:freeze_again"));
    assert_eq!(freezes[1].params, repeated, "{from} -> {to}");
    for member in ["target", "identity", "scope"] {
        assert_eq!(freezes[1].route[member], freezes[0].route[member]);
    }
    let mut list = recorded("import-answer.json")["list"].clone();
    list["served_by"] = json!("destination");
    let memory = json!({
        "switch_id": ID,
        "source": {"harness":from, "session":app::tests::OLD, "runner":runner(from)},
        "destination": {"harness":to, "session":name, "runner":runner(to)},
        "list": list,
    });
    assert_eq!(find("move.check").params, memory);
    assert_eq!(find("move.run").params, memory);

    // The old chat's calls go to its own route, without the head's scope, which
    // is already staged on the new one. The new session's calls carry the scope.
    for (method, harness, session, scoped) in [
        ("harness_move.freeze", from, app::tests::OLD, false),
        ("harness_move.export", from, app::tests::OLD, false),
        ("harness_move.release_package", from, app::tests::OLD, false),
        ("sealed_history.leave", from, app::tests::OLD, false),
        ("harness_move.import", to, name.as_str(), true),
        ("session.install_view", to, name.as_str(), true),
    ] {
        let route = &find(method).route;
        assert_eq!(
            route["target"],
            json!(RouteTarget::ManagementSurface {
                module_id: runner(harness).into()
            }),
            "{method}"
        );
        assert_eq!(
            route["identity"],
            json!(BindIdentity::new(harness, session)),
            "{method}"
        );
        assert_eq!(!route["scope"].is_null(), scoped, "{method}");
        if scoped {
            assert_eq!(
                route["scope"]["owner"],
                json!(Principal::Reserved {
                    module_id: PREFRONTAL_MODULE_ID.into()
                }),
                "{method}"
            );
        }
    }
}

#[tokio::test]
async fn a_round_sends_the_contracts_requests_on_the_right_routes_for_each_kind_of_pair() {
    for (from, to) in PAIRS {
        let rig = Rig::new(from, false).await;
        let mut sealing = 1;
        rig.owners.script(move |call| {
            if call.method == ops::HARNESS_MOVE_FREEZE && sealing > 0 {
                sealing -= 1;
                return Some(Reply::Answer(Ok(recorded("freeze-sealing.json"))));
            }
            answer(call)
        });
        open(&rig, to);
        let run = Run::start(&rig);
        rig.done(ID).await;
        rig.assert_cutover(ID, to);
        let mut calls = switch_calls(&rig.owners.calls());
        // The freeze is polled with the same request until the chat is frozen.
        let first = calls.remove(0);
        assert_eq!(first.body, calls[0].body);
        assert_eq!(names(&calls), expected_calls(from, to), "{from} -> {to}");
        assert_requests(&rig, from, to, &calls);
        run.stop().await;
        rig.close().await;
    }
}

/// Nothing of the old chat was ever summarized, so nothing of it is closed.
fn answer_without_parts(call: &Call) -> Option<Reply> {
    let result = match call.method.as_str() {
        ops::HARNESS_MOVE_FREEZE => {
            let mut frozen = recorded("freeze-does-not-fit.json");
            frozen["sealed"]["parts"] = json!([]);
            frozen
        }
        "wrapup.start" => json!({"outcome":"nothing_to_do", "through_message_id":null}),
        _ => return answer(call),
    };
    Some(Reply::Answer(Ok(json!({ "result": result }))))
}

#[tokio::test]
async fn a_round_of_a_chat_without_a_summary_sends_an_empty_list_and_leaves_it_free() {
    for (from, to) in PAIRS.into_iter().chain([("opencode2", "pi")]) {
        let rig = Rig::new(from, false).await;
        rig.owners.script(answer_without_parts);
        open(&rig, to);
        let run = Run::start(&rig);
        rig.done(ID).await;
        rig.assert_cutover(ID, to);
        let calls = switch_calls(&rig.owners.calls());
        assert_eq!(names(&calls), expected_calls(from, to), "{from} -> {to}");
        let import = calls
            .iter()
            .find(|call| call.method == ops::HARNESS_MOVE_IMPORT)
            .unwrap();
        assert_eq!(import.params["sealed"], json!({"parts":[]}));
        let store = &rig.state.store;
        assert_eq!(store.runner_head_sealed_parts(AGENT).unwrap(), Some(vec![]));
        assert!(!store
            .agent_move_leaves_messages_behind(AGENT, false)
            .unwrap());
        run.stop().await;
        rig.close().await;
    }
}

/// The old session has no compaction provider, and its messages in use fit.
fn answer_without_list(call: &Call) -> Option<Reply> {
    let result = match call.method.as_str() {
        ops::HARNESS_MOVE_FREEZE => frozen("freeze-fits.json"),
        ops::HARNESS_MOVE_IMPORT => recorded("import-answer-no-list.json"),
        _ => return answer(call),
    };
    Some(Reply::Answer(Ok(json!({ "result": result }))))
}

#[tokio::test]
async fn a_round_without_a_list_sends_nothing_to_magic_context_and_installs_no_view() {
    for (from, to) in PAIRS.into_iter().chain([("opencode2", "antigravity")]) {
        let rig = Rig::new(from, false).await;
        rig.owners.script(answer_without_list);
        open(&rig, to);
        let run = Run::start(&rig);
        rig.done(ID).await;
        rig.assert_cutover(ID, to);
        let calls = rig.owners.calls();
        assert!(
            calls.iter().all(|call| call.owner != CONTEXT),
            "{from} -> {to}: {:?}",
            names(&calls)
        );
        let mut expected = expected_calls(from, to);
        expected.retain(|(owner, method)| *owner != CONTEXT && *method != "session.install_view");
        // The messages in use fit, so no summary runs and nothing is frozen again.
        assert_eq!(expected.remove(1), (runner(from), "harness_move.freeze"));
        assert_eq!(names(&switch_calls(&calls)), expected, "{from} -> {to}");
        let plan = rig.row(ID).destination.unwrap().plan;
        assert!(plan.is_object() && plan["compaction_item"].is_null());
        run.stop().await;
        rig.close().await;
    }
}

/// The real composition names Magic Context here, for both kinds of runner.
#[tokio::test]
async fn a_missing_list_stops_when_the_composed_plan_names_magic_context() {
    for to in ["claude-code", BROCA] {
        let rig = Rig::new("opencode2", false).await;
        rig.owners
            .compacts
            .store(true, std::sync::atomic::Ordering::SeqCst);
        rig.owners.script(answer_without_list);
        open(&rig, to);
        let run = Run::start(&rig);
        rig.wait("the switch did not stop", || {
            rig.row(ID).state == SwitchState::Aborted
        })
        .await;
        let stopped = rig.row(ID).app.unwrap().stopped.unwrap();
        assert_eq!(stopped.code, SwitchStopCode::CheckFailed, "{stopped:?}");
        assert_eq!(stopped.detail, Some(json!({"reason":"move_list_missing"})));
        assert!(!rig.held());
        assert_eq!(
            names(&switch_calls(&rig.owners.calls())),
            [
                (THALAMUS, "harness_move.freeze"),
                (THALAMUS, "harness_move.export"),
                (runner(to), "harness_move.import"),
                (runner(to), "harness_move.abort"),
                (THALAMUS, "harness_move.abort"),
            ],
            "{to}"
        );
        run.stop().await;
        rig.close().await;
    }
}

/// Stop this module while the daemon has a call it never answered, at every call
/// of a switch in turn. The next run must repeat that call byte for byte, on the
/// same route, and send each other one only once.
async fn restart_at_every_call(from: &str, to: &str) {
    let expected = expected_calls(from, to);
    for at in 0..expected.len() {
        let rig = Rig::new(from, false).await;
        let (silent, mut stopped) = mpsc::unbounded_channel();
        let mut seen = 0;
        rig.owners.script(move |call| {
            if !switch_calls(std::slice::from_ref(call)).is_empty() {
                seen += 1;
                if seen == at + 1 {
                    let _ = silent.send(());
                    return Some(Reply::Silence);
                }
            }
            answer(call)
        });
        open(&rig, to);
        let run = Run::start(&rig);
        tokio::time::timeout(LIMIT, stopped.recv())
            .await
            .unwrap_or_else(|_| panic!("{from} -> {to}: call {at} was never made"));
        run.stop().await;
        let run = Run::start(&rig);
        rig.done(ID).await;
        rig.assert_cutover(ID, to);

        let mut calls = switch_calls(&rig.owners.calls());
        let what = format!("{from} -> {to}: {:?}", expected[at]);
        let repeated = calls
            .iter()
            .skip(at + 1)
            .position(|call| call.method == calls[at].method)
            .map(|offset| calls.remove(at + 1 + offset))
            .unwrap_or_else(|| panic!("{what} was not repeated"));
        assert_eq!(
            String::from_utf8_lossy(&repeated.body),
            String::from_utf8_lossy(&calls[at].body),
            "{what}"
        );
        for member in ["target", "identity", "scope"] {
            assert_eq!(repeated.route[member], calls[at].route[member], "{what}");
        }
        assert_requests(&rig, from, to, &calls);
        // Every other keyed call went out once.
        let mut keyed = BTreeMap::new();
        for call in calls.iter().filter(|call| {
            (call.method.starts_with("harness_move.") || call.method.starts_with("sealed_history."))
                // It has no key. A run that has to leave again drops it again.
                && call.method != ops::HARNESS_MOVE_RELEASE_PACKAGE
        }) {
            let key = call.params["request_key"].as_str().unwrap();
            *keyed.entry(key).or_insert(0) += 1;
        }
        assert!(
            keyed.len() == 5 && keyed.values().all(|sent| *sent == 1),
            "{what}: {keyed:?}"
        );
        run.stop().await;
        rig.close().await;
    }
}

#[tokio::test]
async fn a_restart_at_any_call_inside_one_module_sends_the_same_bytes() {
    restart_at_every_call("opencode2", "claude-code").await;
}

#[tokio::test]
async fn a_restart_at_any_call_to_model_runner_sends_the_same_bytes() {
    restart_at_every_call("opencode2", BROCA).await;
}

#[tokio::test]
async fn a_restart_at_any_call_from_model_runner_sends_the_same_bytes() {
    restart_at_every_call(BROCA, "opencode2").await;
}

/// A final refusal ends the switch before anything moved: the new session is
/// dropped, the old chat thawed, each on its own route.
#[tokio::test]
async fn a_refused_import_drops_the_new_session_and_thaws_the_old_chat() {
    let rig = Rig::new("opencode2", false).await;
    rig.owners.script(|call| {
        if call.method == ops::HARNESS_MOVE_IMPORT {
            return Some(Reply::Answer(Err(json!({
                "code":"harness_move_package_invalid", "message":"other parts",
                "detail":{"reason":"sealed_mismatch"},
            }))));
        }
        answer(call)
    });
    open(&rig, BROCA);
    let run = Run::start(&rig);
    rig.wait("the switch did not stop", || {
        rig.row(ID).state == SwitchState::Aborted
    })
    .await;
    let stopped = rig.row(ID).app.unwrap().stopped.unwrap();
    assert_eq!(stopped.code, SwitchStopCode::OwnerRefused);
    let detail = stopped.detail.unwrap();
    assert_eq!(detail["code"], "harness_move_package_invalid");
    assert_eq!(detail["module"], BROCA);
    assert!(!rig.held());

    let calls = rig.owners.calls();
    assert!(calls
        .iter()
        .all(|call| call.method != ops::HARNESS_MOVE_RELEASE_PACKAGE));
    let import = calls
        .iter()
        .find(|call| call.method == ops::HARNESS_MOVE_IMPORT)
        .unwrap();
    let aborts: Vec<_> = calls
        .iter()
        .filter(|call| call.method == ops::HARNESS_MOVE_ABORT)
        .map(|call| {
            assert!(call.route["scope"].is_null());
            (
                call.owner.as_str(),
                call.route["identity"].clone(),
                call.params.clone(),
            )
        })
        .collect();
    assert_eq!(
        aborts,
        [
            (
                BROCA,
                import.route["identity"].clone(),
                json!({"move_id":ID, "request_key":format!("{ID}:abort_destination")})
            ),
            (
                THALAMUS,
                json!(BindIdentity::new("opencode2", app::tests::OLD)),
                json!({"move_id":ID, "request_key":format!("{ID}:abort_source")})
            ),
        ]
    );
    run.stop().await;
    rig.close().await;
}

/// A description that declares the group, as small as the contract allows.
fn sealing_describe(store: &str, reads: &[&str]) -> Value {
    let mut served = cortexkit_role_llm_runner::REQUIRED_OPS.to_vec();
    served.extend([ops::SEALED_HISTORY_LEAVE, ops::SEALED_HISTORY_RELEASE_PART]);
    json!({
        "majors": [{"version":"llm-runner/v1", "ops":served, "stability":"alpha"}],
        "implementation_version": "test",
        "capabilities": [SEALED_HISTORY],
        "session_capabilities_from": "baseline",
        "sealed_history": {"store":store, "reads":reads},
    })
}

/// The choice reads each side where it declares itself: the runner for the
/// harness in question, Magic Context in the catalog. A side that declares
/// nothing means today's copy, and then no new member and no new call goes out.
#[tokio::test]
async fn only_a_switch_where_everyone_declares_the_group_uses_the_new_calls() {
    for undeclared in [None, Some("source"), Some("destination"), Some(CONTEXT)] {
        let rig = Rig::new("opencode2", false).await;
        for (side, harness) in [("source", "opencode2"), ("destination", "claude-code")] {
            if undeclared != Some(side) {
                rig.owners
                    .describe_thalamus(harness, sealing_describe(THALAMUS, &[THALAMUS, BROCA]));
            }
        }
        rig.owners.follows_sealed_history.store(
            undeclared != Some(CONTEXT),
            std::sync::atomic::Ordering::SeqCst,
        );
        if undeclared.is_none() {
            // Stay at the first call: what a whole round sends is tested above.
            rig.owners.script(|call| {
                (call.method == ops::HARNESS_MOVE_FREEZE)
                    .then(|| Reply::Answer(Ok(recorded("freeze-sealing.json"))))
            });
        }
        let source = rig.state.store.runner_head_binding(AGENT).unwrap().unwrap();
        let started = harness_move_clients::registry(&rig.state.manager)
            .start_switch(NewSwitch {
                id: ID,
                source: &source,
                harness: "claude-code",
                model: &source.model,
            })
            .await
            .unwrap();
        let history = rig.row(ID).history;
        if undeclared.is_none() {
            assert_eq!(
                (started, history),
                (StartSwitch::Sealing, SwitchHistory::Sealed)
            );
            rig.wait("the source was not asked to seal", || {
                rig.owners
                    .calls()
                    .iter()
                    .any(|call| call.method == ops::HARNESS_MOVE_FREEZE)
            })
            .await;
            assert!(!rig.held());
        } else {
            assert_eq!(
                (started, history),
                (StartSwitch::Held, SwitchHistory::Copy),
                "{undeclared:?}"
            );
            // Its describe declares no adoption, so this copy may stop later.
            rig.wait("the copy did not reach Magic Context's check", || {
                rig.owners
                    .calls()
                    .iter()
                    .any(|call| call.method == "move.check")
            })
            .await;
            for call in rig.owners.calls() {
                assert!(
                    !call.method.starts_with("sealed_history.")
                        && call.method != ops::HARNESS_MOVE_EXPORT
                        && call.method != ops::HARNESS_MOVE_IMPORT,
                    "{undeclared:?}: {call:?}"
                );
                if call.method == ops::HARNESS_MOVE_FREEZE {
                    assert_eq!(call.params, json!({}), "{undeclared:?}");
                }
                assert!(call.params.get("sealed").is_none(), "{call:?}");
            }
        }
        // Each side was asked for the harness it runs in this switch.
        let asked: Vec<_> = rig
            .owners
            .calls()
            .into_iter()
            .filter(|call| {
                call.method == "role.describe" && call.route["identity"]["session"] == DESCRIBE
            })
            .map(|call| call.route["identity"]["harness"].clone())
            .collect();
        assert!(
            asked.contains(&json!("opencode2")) && asked.contains(&json!("claude-code")),
            "{asked:?}"
        );
        rig.close().await;
    }
}

/// A chat on Model Runner, and Third-Party Harnesses as recorded. The head names
/// `needed` for the chat, or fails with `needed`.
async fn listed_from_model_runner(needed: Result<Value, Value>) -> (Rig, Value) {
    let mut rig = Rig::new(BROCA, false).await;
    let describe: Value = serde_json::from_str(include_str!(
        "../../../../../../test-vectors/thalamus-sealed-history-describe-v5.5/with-sealed-history.json"
    ))
    .unwrap();
    for harness in ["opencode2", "claude-code", "antigravity", "pi"] {
        rig.owners.describe_thalamus(harness, describe.clone());
    }
    rig.owners
        .follows_sealed_history
        .store(true, std::sync::atomic::Ordering::SeqCst);
    rig.owners.script(move |call| {
        let answer = match (call.owner.as_str(), call.method.as_str()) {
            (BROCA, "role.describe") => {
                let mut describe = sealing_describe(BROCA, &[BROCA, THALAMUS]);
                let moves = capabilities::HARNESS_MOVE;
                describe["capabilities"] = json!([SEALED_HISTORY, moves]);
                let served = describe["majors"][0]["ops"].as_array_mut().unwrap();
                served.extend(
                    capabilities::group_ops(moves)
                        .unwrap()
                        .iter()
                        .map(|op| json!(op)),
                );
                describe["harness_move"] = json!({
                    "format":"harness-move/v1", "exports":[BROCA], "imports":[BROCA], "within":[],
                });
                Ok(json!({ "result": describe }))
            }
            (BROCA, "session.head") => needed.clone().map(|formats| {
                let mut head = recorded("head-sealed-formats.json");
                head["sealed_formats"] = formats;
                json!({ "result": head })
            }),
            _ => return None,
        };
        Some(Reply::Answer(answer))
    });
    let list = rig.request(app::TARGETS, json!({"agentId": AGENT})).await;
    (rig, list["targets"].clone())
}

/// The old chat is asked once per list, on its own route, and what it needs is
/// compared with what each harness describes.
#[tokio::test]
async fn a_list_reads_the_head_once_and_offers_what_can_read_the_chat() {
    let known = json!({"broca": ["record-fields/v18", "session-storage/v1"]});
    let newer = json!({"broca": ["record-fields/v18", "record-fields/v9999"]});
    for (needed, offered) in [
        (Ok(known), Some(true)),
        (Ok(newer), Some(false)),
        (
            Err(json!({"code":"module_restarting", "message":"restarting"})),
            None,
        ),
    ] {
        let (rig, list) = listed_from_model_runner(needed).await;
        let entry = |harness: &str| {
            let entries = list.as_array().unwrap();
            entries.iter().find(|entry| entry["harness"] == harness)
        };
        for harness in ["opencode2", "claude-code", "antigravity"] {
            let entry = entry(harness);
            assert_eq!(
                entry.is_some(),
                offered.is_some(),
                "{:?}",
                rig.logs.entries()
            );
            match offered {
                None => {}
                Some(true) => assert_eq!(entry.unwrap()["history"], "sealed", "{list}"),
                Some(false) => {
                    assert_eq!(entry.unwrap()["offered"], false, "{list}");
                    assert_eq!(
                        entry.unwrap()["reason"],
                        "sealed_history_destination_unsupported"
                    );
                }
            }
        }
        let calls = rig.owners.calls();
        let heads: Vec<_> = calls
            .iter()
            .filter(|call| call.method == "session.head")
            .collect();
        assert_eq!(heads.len(), 1);
        assert_eq!(heads[0].params, json!({}));
        assert_eq!(
            heads[0].route["identity"],
            json!(BindIdentity::new(BROCA, app::tests::OLD))
        );
        let named = rig
            .logs
            .entries()
            .iter()
            .any(|entry| format!("{entry:?}").contains("record-fields/v9999"));
        assert_eq!(named, offered == Some(false));
        rig.close().await;
    }
}

/// The old runner may refuse to drop the package, or be away just then. The
/// switch still leaves the old session and finishes.
#[tokio::test]
async fn a_package_that_is_not_dropped_still_ends_in_a_finished_switch() {
    for code in ["harness_move_not_permitted", "module_restarting"] {
        let rig = Rig::new("opencode2", false).await;
        rig.owners.script(move |call| {
            if call.method == ops::HARNESS_MOVE_RELEASE_PACKAGE {
                return Some(Reply::Answer(Err(
                    json!({"code":code, "message":"not dropped"}),
                )));
            }
            answer(call)
        });
        open(&rig, BROCA);
        let run = Run::start(&rig);
        rig.done(ID).await;
        rig.assert_cutover(ID, BROCA);
        let calls = switch_calls(&rig.owners.calls());
        assert_eq!(names(&calls), expected_calls("opencode2", BROCA), "{code}");
        run.stop().await;
        rig.close().await;
    }
}
